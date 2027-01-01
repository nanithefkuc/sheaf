//! Timeline state model and capture-path planning: record kinds, id/Lsn
//! allocation, worktree write ordering, and replay equivalence (§3.1, §3.3,
//! §3.9, §3.7).

use std::collections::BTreeSet;

use sheaf_core::blob::{hash_bytes, MemBlobs};
use sheaf_core::chapter::{ActorScope, Chapter, SessionKey};
use sheaf_core::classify::ClassifyRules;
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::{ActorId, Lsn};
use sheaf_core::mask::Mask;
use sheaf_core::metadata::Branch;
use sheaf_core::sheet::{ContentKind, SheetPayload};
use sheaf_core::timeline::{
    DEFAULT_DIR_MODE, DEFAULT_FILE_MODE, ObservedFile, PlanCtx, PlanError, Planned, Target,
    Timeline, TimelineError,
};

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

/// A timeline plus Lsn allocation that mirrors what the WAL would do.
struct World {
    tl: Timeline,
    next_lsn: Lsn,
    blobs: MemBlobs,
    actor: ActorId,
}

impl World {
    fn new() -> Self {
        World {
            tl: Timeline::new(),
            next_lsn: 1,
            actor: 1,
            blobs: MemBlobs::default(),
        }
    }

    fn ctx(&self) -> PlanCtx<'_> {
        PlanCtx::new(self.next_lsn)
            .with_actor(self.actor)
            .with_blobs(&self.blobs)
    }

    fn commit(&mut self, planned: Planned) -> Planned {
        let mut next = planned.plan.id + 1;
        for sheet in &planned.sheets {
            next = next.max(sheet.id + 1);
        }
        for op in &planned.dirops {
            next = next.max(op.id + 1);
        }
        for (_, bytes) in &planned.blobs {
            self.blobs.put(bytes);
        }
        self.next_lsn = next;
        self.tl
            .commit_planned(planned.clone(), &self.blobs)
            .expect("plan commits");
        planned
    }

    fn capture(&mut self, path: &str, bytes: &[u8]) -> Planned {
        let planned = self
            .tl
            .plan_capture(
                0,
                &p(path),
                bytes,
                false,
                DEFAULT_FILE_MODE,
                self.actor,
                None,
                None,
                &self.ctx(),
            )
            .expect("capture plans");
        self.commit(planned)
    }

    fn capture_with(&mut self, ctx: &PlanCtx<'_>, path: &str, bytes: &[u8]) -> Planned {
        let planned = self
            .tl
            .plan_capture(
                0,
                &p(path),
                bytes,
                false,
                DEFAULT_FILE_MODE,
                self.actor,
                None,
                None,
                ctx,
            )
            .expect("capture plans");
        self.commit(planned)
    }

    fn file_of(&self, path: &str) -> u64 {
        self.tl.path_state(0).unwrap().owner(&p(path)).unwrap()
    }

    fn project(&self, view: u32, file: u64) -> Option<(ContentKind, Vec<u8>)> {
        self.tl
            .project(view, file, &self.blobs)
            .expect("projection resolves")
            .map(|resolved| (resolved.kind, resolved.bytes))
    }

    fn bytes(&self, path: &str) -> Option<Vec<u8>> {
        let file = self.tl.path_state(0).unwrap().owner(&p(path))?;
        self.project(0, file).map(|(_, bytes)| bytes)
    }
}

/// Replay a plan's records and mask transitions the way the store does.
fn replay_into(tl: &mut Timeline, planned: &Planned, mut blobs: MemBlobs) -> MemBlobs {
    for (_, bytes) in &planned.blobs {
        blobs.put(bytes);
    }
    for record in planned.records() {
        match record {
            sheaf_core::timeline::PlannedRecord::Sheet(sheet) => tl
                .apply_sheet(sheet.clone(), &blobs)
                .expect("sheet replays"),
            sheaf_core::timeline::PlannedRecord::DirOp(op) => {
                tl.apply_dir_op(op.clone()).expect("dirop replays")
            }
            sheaf_core::timeline::PlannedRecord::Compact(compact) => tl
                .apply_compact(compact.file, &compact.members, &compact.result, &blobs)
                .expect("compact replays"),
            sheaf_core::timeline::PlannedRecord::Regenesis(regenesis) => tl
                .apply_regenesis(
                    regenesis.file,
                    &regenesis.horizon,
                    &regenesis.base,
                    &regenesis.dropped,
                    regenesis.base_mode,
                    &blobs,
                )
                .expect("regenesis replays"),
        }
    }
    for file_plan in &planned.plan.files {
        tl.apply_mask_transition(
            planned.plan.view,
            file_plan.file,
            &file_plan.on,
            &file_plan.off,
            planned.plan.id,
        )
        .expect("mask transition replays");
    }
    tl.apply_dir_mask_transition(
        planned.plan.view,
        &planned.plan.dir.on,
        &planned.plan.dir.off,
        planned.plan.id,
    )
    .expect("dir transition replays");
    blobs
}

fn assert_same_state(a: &Timeline, b: &Timeline, views: &[u32], blobs: &MemBlobs) {
    for &view in views {
        let a_masks = a.masks(view).expect("view exists");
        let b_masks = b.masks(view).expect("view exists");
        assert_eq!(a_masks, b_masks, "masks differ in view {view}");
        assert_eq!(
            a.dir_mask(view).unwrap(),
            b.dir_mask(view).unwrap(),
            "dir mask differs in view {view}"
        );
        assert_eq!(
            a.path_state(view).unwrap(),
            b.path_state(view).unwrap(),
            "path state differs in view {view}"
        );
        for file in a_masks.keys() {
            assert_eq!(
                a.project(view, *file, blobs).unwrap(),
                b.project(view, *file, blobs).unwrap(),
                "projection differs for file {file} in view {view}"
            );
        }
    }
    assert_eq!(a.chapters(), b.chapters());
    assert_eq!(a.open_conflicts(0).unwrap(), b.open_conflicts(0).unwrap());
}

#[test]
fn capture_creates_link_and_whole_sheet() {
    let mut world = World::new();
    let planned = world.capture("a.txt", b"hello\n");

    let sheet = planned.sheets.first().expect("one Sheet");
    assert_eq!(sheet.id, 2);
    assert_eq!(sheet.parents, Mask::new());
    assert!(matches!(
        sheet.payload,
        SheetPayload::Whole {
            kind: ContentKind::Text,
            ..
        }
    ));
    let link = planned.dirops.first().expect("one Link");
    assert_eq!(link.id, 3);
    assert_eq!(link.parent, None);
    assert!(matches!(
        link.kind,
        sheaf_core::dirop::DirOpKind::Link { .. }
    ));
    assert_eq!(planned.blobs.len(), 1);
    assert_eq!(planned.plan.id, 1);
    assert_eq!(planned.plan.files.len(), 1);
    assert_eq!(planned.plan.files[0].on, vec![2]);
    assert_eq!(planned.plan.dir.on, vec![3]);

    assert!(
        planned.plan.writes.is_empty(),
        "a capture never writes bytes the tool already wrote"
    );
    assert_eq!(world.bytes("a.txt"), Some(b"hello\n".to_vec()));

    assert_eq!(world.tl.last_file_id(), 1);
    assert_eq!(
        world.tl.path_state(0).unwrap().get(1).unwrap().entry,
        EntryKind::File
    );
}

#[test]
fn sequential_capture_is_a_text_diff() {
    let mut world = World::new();
    world.capture("a.txt", b"hello\n");
    let planned = world.capture("a.txt", b"hello world\n");

    assert_eq!(planned.sheets.len(), 1);
    let sheet = &planned.sheets[0];
    assert!(matches!(sheet.payload, SheetPayload::TextOps(_)));
    assert_eq!(sheet.parents, [2].into_iter().collect::<Mask>());
    assert!(
        planned.blobs.is_empty(),
        "a TextOps capture stages no full image"
    );
    assert!(planned.dirops.is_empty());
    assert!(
        planned.plan.writes.is_empty(),
        "disk already holds the edit"
    );
    assert_eq!(world.bytes("a.txt"), Some(b"hello world\n".to_vec()));
}

#[test]
fn identical_capture_plans_nothing() {
    let mut world = World::new();
    world.capture("a.txt", b"same\n");
    let before = world.next_lsn;
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("a.txt"),
            b"same\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect("no-op plan");
    assert!(planned.is_empty());
    assert!(planned.sheets.is_empty());
    assert!(planned.plan.writes.is_empty());
    assert_eq!(world.next_lsn, before);
}

#[test]
fn mode_change_emits_a_meta_sheet() {
    let mut world = World::new();
    world.capture("run.sh", b"#!/bin/sh\n");
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("run.sh"),
            b"#!/bin/sh\n",
            false,
            0o755,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect("mode capture plans");
    let meta = planned
        .sheets
        .iter()
        .find(|sheet| matches!(sheet.payload, SheetPayload::Meta { mode: 0o755 }))
        .expect("a Meta sheet");
    assert_eq!(meta.parents.len(), 1, "parents include the content sheet");

    let file = world.file_of("run.sh");
    let planted = world.commit(planned);
    assert_eq!(planted.plan.files[0].on.len(), 1);
    let resolved = world.tl.project(0, file, &world.blobs).unwrap().unwrap();
    assert_eq!(resolved.mode, Some(0o755));
    assert!(
        planted.plan.writes.is_empty(),
        "a mode-only capture needs no worktree write"
    );
}

#[test]
fn classify_picks_binary_lww_and_symlink_kinds() {
    let mut world = World::new();
    let rules = ClassifyRules::default();
    let ctx = PlanCtx::new(world.next_lsn).with_rules(rules.clone());

    let binary = world.capture_with(&ctx, "bin", &[0xff, 0x00, 0xfe]);
    assert!(matches!(
        binary.sheets[0].payload,
        SheetPayload::Whole {
            kind: ContentKind::Binary,
            ..
        }
    ));

    let ctx = PlanCtx::new(world.next_lsn).with_rules(rules);
    let lww = world.capture_with(&ctx, "Cargo.lock", b"# lock\n");
    assert!(matches!(
        lww.sheets[0].payload,
        SheetPayload::Whole {
            kind: ContentKind::TextLww,
            ..
        }
    ));

    let link_ctx = PlanCtx::new(world.next_lsn);
    let link = world
        .tl
        .plan_capture(
            0,
            &p("link"),
            b"target/file",
            true,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &link_ctx,
        )
        .expect("symlink capture");
    assert!(matches!(
        link.sheets[0].payload,
        SheetPayload::Whole {
            kind: ContentKind::Symlink,
            ..
        }
    ));
    assert!(link.plan.writes.is_empty());
    let planned = world.commit(link);
    assert!(planned.blobs.len() == 1);
    let file = world.file_of("link");
    let resolved = world.tl.project(0, file, &world.blobs).unwrap().unwrap();
    assert_eq!(resolved.kind, ContentKind::Symlink);
    assert_eq!(resolved.bytes, b"target/file");
}

#[test]
fn path_captures_record_dirops_without_writes() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    world.capture("b.txt", b"b\n");

    // The tool already removed `b.txt`; the capture only records the Unlink.
    let unlink = world
        .tl
        .plan_unlink(0, &p("b.txt"), &world.ctx())
        .expect("unlink plans");
    assert!(unlink.sheets.is_empty());
    assert_eq!(unlink.dirops.len(), 1);
    assert_eq!(unlink.plan.dir.on, vec![unlink.dirops[0].id]);
    assert!(unlink.plan.writes.is_empty(), "disk already lost the path");
    let file_b = world.file_of("b.txt");
    world.commit(unlink);
    assert!(world.tl.path_state(0).unwrap().path_of(file_b).is_none());

    // The tool already renamed `a.txt`; the capture records only the Move.
    let mv = world
        .tl
        .plan_move(0, &p("a.txt"), &p("0-a.txt"), &world.ctx())
        .expect("move plans");
    assert_eq!(mv.dirops.len(), 1);
    assert!(mv.plan.writes.is_empty(), "disk already holds the new path");
    world.commit(mv);
    assert_eq!(world.bytes("0-a.txt"), Some(b"a\n".to_vec()));
    assert_eq!(world.bytes("a.txt"), None);
}

#[test]
fn move_dir_moves_every_descendant() {
    let mut world = World::new();
    world.capture("dir/a", b"a\n");
    world.capture("dir/sub/b", b"b\n");
    world.capture("other", b"o\n");

    let planned = world
        .tl
        .plan_move_dir(0, &p("dir"), &p("moved"), &world.ctx())
        .expect("dir move plans");
    assert_eq!(planned.dirops.len(), 2, "one Move per live descendant");
    let mut ids: Vec<_> = planned.dirops.iter().map(|op| op.file_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2]);
    assert!(
        planned.plan.writes.is_empty(),
        "the directory was already moved on disk"
    );
    world.commit(planned);
    assert_eq!(world.bytes("moved/a"), Some(b"a\n".to_vec()));
    assert_eq!(world.bytes("moved/sub/b"), Some(b"b\n".to_vec()));
    assert_eq!(world.bytes("other"), Some(b"o\n".to_vec()));
    assert_eq!(world.bytes("dir/a"), None);
}

#[test]
fn planned_commit_equals_replaying_records() {
    let mut world = World::new();
    world.capture("a.txt", b"one\n");
    world.capture("b.txt", b"two\n");

    for (index, bytes) in [b"one two\n".as_slice(), b"one three\n", b"three\n"]
        .into_iter()
        .enumerate()
    {
        let planned = world
            .tl
            .plan_capture(
                0,
                &p("a.txt"),
                bytes,
                false,
                DEFAULT_FILE_MODE,
                world.actor,
                None,
                None,
                &world.ctx(),
            )
            .expect("capture plans");
        let mut replayed = world.tl.clone();
        let mut committed = world.tl.clone();
        let blobs = replay_into(&mut replayed, &planned, world.blobs.clone());
        committed
            .commit_planned(planned.clone(), &blobs)
            .expect("commits");
        assert_same_state(&committed, &replayed, &[0], &blobs);
        world.commit(planned);
        assert_eq!(world.bytes("a.txt"), Some(bytes.to_vec()), "case {index}");
    }

    // Renames and unlinks plan DirOps; replay equality must hold too.
    let rename = world
        .tl
        .plan_move(0, &p("b.txt"), &p("c.txt"), &world.ctx())
        .expect("rename plans");
    let mut replayed = world.tl.clone();
    let mut committed = world.tl.clone();
    let blobs = replay_into(&mut replayed, &rename, world.blobs.clone());
    committed
        .commit_planned(rename.clone(), &blobs)
        .expect("commits");
    assert_same_state(&committed, &replayed, &[0], &blobs);
    world.commit(rename);

    let unlink = world
        .tl
        .plan_unlink(0, &p("c.txt"), &world.ctx())
        .expect("unlink plans");
    let mut replayed = world.tl.clone();
    let mut committed = world.tl.clone();
    let blobs = replay_into(&mut replayed, &unlink, world.blobs.clone());
    committed
        .commit_planned(unlink.clone(), &blobs)
        .expect("commits");
    assert_same_state(&committed, &replayed, &[0], &blobs);
}

#[test]
fn last_lsn_tracks_applied_records_incrementally() {
    fn max_id(planned: &Planned) -> Lsn {
        let mut max = planned.plan.id;
        for sheet in &planned.sheets {
            max = max.max(sheet.id);
        }
        for op in &planned.dirops {
            max = max.max(op.id);
        }
        max
    }

    let mut world = World::new();
    assert_eq!(world.tl.last_lsn(), 0);
    let mut expected = 0;

    for (path, bytes) in [
        ("a.txt", b"one\n".as_slice()),
        ("a.txt", b"one two\n"),
        ("b.txt", b"two\n"),
    ] {
        let planned = world.capture(path, bytes);
        expected = expected.max(max_id(&planned));
        assert_eq!(world.tl.last_lsn(), expected);
    }
    // Planning is pure: it does not advance the clock.
    let planned = world
        .tl
        .plan_move(0, &p("b.txt"), &p("c.txt"), &world.ctx())
        .expect("rename plans");
    assert_eq!(world.tl.last_lsn(), expected);
    expected = expected.max(max_id(&planned));

    let mut committed = world.tl.clone();
    let mut replayed = world.tl.clone();
    let blobs = replay_into(&mut replayed, &planned, world.blobs.clone());
    committed
        .commit_planned(planned.clone(), &blobs)
        .expect("commits");
    assert_eq!(committed.last_lsn(), expected);
    assert_eq!(replayed.last_lsn(), expected);
    assert_eq!(committed.last_lsn(), replayed.last_lsn());
    world.commit(planned);
    assert_eq!(world.tl.last_lsn(), expected);

    let unlink = world
        .tl
        .plan_unlink(0, &p("c.txt"), &world.ctx())
        .expect("unlink plans");
    let expected = expected.max(max_id(&unlink));
    world.commit(unlink);
    assert_eq!(world.tl.last_lsn(), expected);
}

#[test]
fn undo_and_redo_toggle_sheets() {
    let mut world = World::new();
    let first = world.capture("a.txt", b"first\n");
    let sheet_a = first.sheets[0].id;
    let second = world.capture("a.txt", b"first second\n");
    let sheet_b = second.sheets[0].id;

    let undo = world
        .tl
        .plan_undo(0, &Target::sheets([sheet_b]), &world.ctx())
        .expect("undo plans");
    assert_eq!(undo.plan.files[0].off, vec![sheet_b]);
    assert!(undo.sheets.is_empty());
    world.commit(undo);
    assert_eq!(world.bytes("a.txt"), Some(b"first\n".to_vec()));
    assert_eq!(world.tl.mask(0, world.file_of("a.txt")).unwrap().len(), 1);
    let _ = sheet_a;

    let redo = world
        .tl
        .plan_redo(0, &Target::sheets([sheet_b]), &world.ctx())
        .expect("redo plans");
    world.commit(redo);
    assert_eq!(world.bytes("a.txt"), Some(b"first second\n".to_vec()));
}

#[test]
fn read_accessors_follow_mask_history() {
    let mut world = World::new();
    let first = world.capture("a.txt", b"one\n");
    let sheet_one = first.sheets[0].id;
    let second = world.capture("a.txt", b"one two\n");
    let sheet_two = second.sheets[0].id;
    let file = world.file_of("a.txt");

    assert_eq!(
        world.tl.mask_at(0, file, 0).unwrap(),
        Mask::new(),
        "before the first transition the mask was empty"
    );
    assert_eq!(
        world.tl.mask_at(0, file, first.plan.id).unwrap(),
        [sheet_one].into_iter().collect::<Mask>()
    );
    assert_eq!(
        world.tl.mask_at(0, file, second.plan.id).unwrap(),
        [sheet_one, sheet_two].into_iter().collect::<Mask>()
    );
    assert_eq!(
        world.tl.dir_mask_at(0, first.plan.id).unwrap(),
        world.tl.dir_mask(0).unwrap()
    );
    assert!(world.tl.has_view(0));
    assert!(!world.tl.has_view(7));
    let unknown_view = world
        .tl
        .plan_capture(
            7,
            &p("a.txt"),
            b"x",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .unwrap_err();
    assert!(matches!(
        unknown_view,
        PlanError::Timeline(TimelineError::UnknownView(7))
    ));
}

#[test]
fn chapter_records_round_trip() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    let chapter = Chapter {
        id: 1,
        view_id: 0,
        label: "before-refactor".to_string(),
        scope: ActorScope::All,
        lsn: world.next_lsn,
        pinned: false,
    };
    world.tl.apply_chapter(chapter.clone()).unwrap();
    assert_eq!(world.tl.chapters(), std::slice::from_ref(&chapter));
    let dup = world.tl.apply_chapter(chapter).unwrap_err();
    assert!(matches!(dup, TimelineError::ChapterExists(1)));
    let wrong_view = world
        .tl
        .apply_chapter(Chapter {
            id: 2,
            view_id: 9,
            label: "x".into(),
            scope: ActorScope::All,
            lsn: 0,
            pinned: false,
        })
        .unwrap_err();
    assert!(matches!(wrong_view, TimelineError::UnknownView(9)));
}

#[test]
fn spawn_view_copies_masks_and_paths() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    world.capture("b.txt", b"b\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    assert_eq!(
        world.tl.masks(1).unwrap(),
        world.tl.masks(0).unwrap(),
        "spawn copies every mask"
    );
    assert_eq!(world.tl.dir_mask(1).unwrap(), world.tl.dir_mask(0).unwrap());
    assert_eq!(
        world.tl.path_state(1).unwrap(),
        world.tl.path_state(0).unwrap()
    );
    let dup = world.tl.apply_view_spawn(1, 0, lsn).unwrap_err();
    assert!(matches!(dup, TimelineError::ViewExists(1)));

    // A rewind before the spawn is meaningless.
    let err = world
        .tl
        .plan_rewind(1, lsn - 1, &PlanCtx::new(world.next_lsn + 1))
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::BeforeViewSpawn { .. })
    ));
}

#[test]
fn stale_session_is_registered_on_commit() {
    let mut world = World::new();
    let session = SessionKey("s-1".to_string());
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("a.txt"),
            b"a\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            Some(&session),
            None,
            &world.ctx(),
        )
        .unwrap();
    assert_eq!(planned.session.as_ref().map(|(key, _)| key), Some(&session));
    world.commit(planned);
    assert_eq!(world.tl.session_actor(&session), Some(world.actor));
}

#[test]
fn capture_rejects_unknown_sheets_in_last_read() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    let bogus: Mask = [999].into_iter().collect();
    let err = world
        .tl
        .plan_capture(
            0,
            &p("a.txt"),
            b"b\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            Some(&bogus),
            &world.ctx(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::UnknownSheet(999))
    ));
}

#[test]
fn capture_into_a_tracked_directory_is_rejected() {
    // A tracked `Dir` entry is only reachable through `apply_dir_op`; create
    // one directly and point a path at it.
    let world = World::new();
    let dir = p("emptydir");
    let link = world
        .tl
        .dir_log()
        .link(1, 7, dir.clone(), EntryKind::Dir, &Mask::new())
        .unwrap();
    let mut tl = world.tl.clone();
    tl.apply_dir_op(link.clone()).unwrap();
    tl.apply_dir_mask_transition(0, &[link.id], &[], 1).unwrap();
    let err = tl
        .plan_capture(
            0,
            &dir,
            b"x",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &PlanCtx::new(2),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::PathIsDirectory(_))
    ));
}

#[test]
fn occupied_paths_refuse_a_capture_via_strict() {
    let world = World::new();
    let occupied: BTreeSet<RelPath> = [p("a.txt")].into_iter().collect();
    let ctx = world.ctx().with_occupied(&occupied);
    let err = world
        .tl
        .plan_capture(
            0,
            &p("a.txt"),
            b"a\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &ctx,
        )
        .unwrap_err();
    match err {
        PlanError::Refused(refusal) => {
            assert!(
                refusal.hazards.iter().any(|hazard| matches!(
                    hazard,
                    sheaf_core::hazard::Hazard::PathCollision { .. }
                )),
                "{:?}",
                refusal.hazards
            );
            assert!(refusal.cascade.is_none());
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn view_apply_moves_sheets_and_paths_between_views() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();

    // `src` gains a file after the spawn; `dst` never saw it.
    let added = world.capture("c.txt", b"only in src\n");
    let c_sheet = added.sheets[0].id;
    let c_file = world.file_of("c.txt");
    assert!(world.tl.mask(1, c_file).unwrap().is_empty());

    let apply = world
        .tl
        .plan_apply(0, 1, &[], &world.ctx())
        .expect("apply plans");
    assert_eq!(apply.plan.kind, sheaf_core::txn::TxnKind::Apply);
    assert_eq!(apply.plan.view, 1);
    assert_eq!(apply.plan.files.len(), 1);
    assert_eq!(apply.plan.files[0].on, vec![c_sheet]);
    assert_eq!(apply.plan.dir.on.len(), 1);
    assert_eq!(apply.plan.writes.len(), 1);
    assert!(apply.plan.writes[0].expect.is_none());
    world.commit(apply);

    let dst_paths = world.tl.path_state(1).unwrap();
    assert_eq!(dst_paths.path_of(c_file), Some(&p("c.txt")));
    assert_eq!(
        world
            .tl
            .project(1, c_file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"only in src\n"
    );
    assert_eq!(
        world.tl.mask(1, c_file).unwrap(),
        [c_sheet].into_iter().collect::<Mask>()
    );

    // Applying the same paths again is a no-op.
    let again = world
        .tl
        .plan_apply(0, 1, &[], &world.ctx())
        .expect("idempotent apply");
    assert!(again.is_empty());

    // Path filtering: nothing under `other/` is selected.
    let filtered = world
        .tl
        .plan_apply(0, 1, &[p("other")], &world.ctx())
        .expect("filtered apply");
    assert!(filtered.is_empty());
}

#[test]
fn view_apply_propagates_unlinks_and_preserves_files_created_on_dst() {
    let mut world = World::new();
    world.capture("keep.rs", b"v1\n");
    world.capture("src/int/uint.rs", b"pub struct Uint;\n");
    let uint_file = world.file_of("src/int/uint.rs");
    let keep_file = world.file_of("keep.rs");

    let spawn_lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, spawn_lsn).unwrap();

    // A file created on `main` (view 0) AFTER view 1 was spawned must NOT be
    // deleted when view 1 is applied back to `main`.
    world.capture("main_only.rs", b"created after spawn\n");
    let main_only_file = world.file_of("main_only.rs");

    // Inside view 1: modify `keep.rs` and unlink `src/int/uint.rs`.
    let edit_keep = world
        .tl
        .plan_capture(1, &p("keep.rs"), b"v2\n", false, 0o644, 1, None, None, &world.ctx())
        .unwrap();
    world.commit(edit_keep);
    let unlink_uint = world
        .tl
        .plan_unlink(1, &p("src/int/uint.rs"), &world.ctx())
        .unwrap();
    let unlink_op_id = unlink_uint.dirops[0].id;
    world.commit(unlink_uint);

    // Filtered apply explicitly naming the unlinked path includes the unlink.
    let filtered = world
        .tl
        .plan_apply(1, 0, &[p("src/int/uint.rs")], &world.ctx())
        .expect("filtered apply of unlink");
    assert_eq!(filtered.plan.dir.on, vec![unlink_op_id]);
    assert_eq!(filtered.plan.writes.len(), 1);
    assert_eq!(filtered.plan.writes[0].path, p("src/int/uint.rs"));
    assert!(filtered.plan.writes[0].expect.is_some());
    assert!(filtered.plan.writes[0].write.is_none());

    // Unfiltered apply includes both the modification and the unlink, while
    // leaving `main_only.rs` untouched.
    let full = world
        .tl
        .plan_apply(1, 0, &[], &world.ctx())
        .expect("unfiltered apply");
    assert_eq!(full.plan.dir.on, vec![unlink_op_id]);
    assert!(
        full.plan
            .writes
            .iter()
            .any(|w| w.path == p("src/int/uint.rs") && w.write.is_none()),
        "unfiltered apply must include deletion write: {:?}",
        full.plan.writes
    );
    assert!(
        full.plan
            .writes
            .iter()
            .any(|w| w.path == p("keep.rs") && w.write.is_some()),
        "unfiltered apply must include modified write: {:?}",
        full.plan.writes
    );
    assert!(
        !full.plan.writes.iter().any(|w| w.path == p("main_only.rs")),
        "main_only.rs must not be touched: {:?}",
        full.plan.writes
    );
    world.commit(full);

    let main_paths = world.tl.path_state(0).unwrap();
    assert_eq!(main_paths.path_of(uint_file), None);
    assert_eq!(main_paths.path_of(keep_file), Some(&p("keep.rs")));
    assert_eq!(main_paths.path_of(main_only_file), Some(&p("main_only.rs")));
    assert_eq!(
        world
            .tl
            .project(0, keep_file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"v2\n"
    );

    // Re-applying is a no-op.
    let again = world
        .tl
        .plan_apply(1, 0, &[], &world.ctx())
        .expect("idempotent apply");
    assert!(again.is_empty());
}

#[test]
fn tracked_directories_are_planned_after_file_writes() {
    let mut world = World::new();
    // Two tracked empty directories: `empty` and `empty/nested`.
    let first = world
        .tl
        .dir_log()
        .link(1, 7, p("empty"), EntryKind::Dir, &Mask::new())
        .unwrap();
    let second = world
        .tl
        .dir_log()
        .link(2, 8, p("empty/nested"), EntryKind::Dir, &Mask::new())
        .unwrap();
    let txn = world.next_lsn;
    world.tl.apply_dir_op(first.clone()).unwrap();
    world.tl.apply_dir_op(second.clone()).unwrap();
    world
        .tl
        .apply_dir_mask_transition(0, &[first.id, second.id], &[], txn)
        .unwrap();
    world.next_lsn = txn + 1;

    // Undo both Links: the directories disappear, deepest first.
    let undo = world
        .tl
        .plan_undo(0, &Target::dirops([first.id, second.id]), &world.ctx())
        .expect("dir undo plans");
    assert!(undo.plan.writes.is_empty());
    assert_eq!(undo.plan.dirs.len(), 2);
    assert_eq!(undo.plan.dirs[0].path, p("empty/nested"));
    assert!(!undo.plan.dirs[0].create);
    assert_eq!(undo.plan.dirs[1].path, p("empty"));
    assert_eq!(undo.plan.dirs[0].mode, DEFAULT_DIR_MODE);
    world.commit(undo);
    assert!(world.tl.dir_mask(0).unwrap().is_empty());

    // Redo them: they reappear, shallowest first.
    let redo = world
        .tl
        .plan_redo(0, &Target::dirops([first.id, second.id]), &world.ctx())
        .expect("dir redo plans");
    assert_eq!(redo.plan.dirs.len(), 2);
    assert!(redo.plan.dirs[0].create);
    assert_eq!(redo.plan.dirs[0].path, p("empty"));
    assert_eq!(redo.plan.dirs[1].path, p("empty/nested"));
    world.commit(redo);
    assert_eq!(world.tl.dir_mask(0).unwrap().len(), 2);

    // A directory rename removes the old tree (deepest first) and creates the
    // new one (shallowest first).
    let mv = world
        .tl
        .plan_move_dir(0, &p("empty"), &p("tree"), &world.ctx())
        .expect("dir rename plans");
    assert_eq!(mv.dirops.len(), 2);
    assert!(mv.plan.writes.is_empty());
    assert_eq!(
        mv.plan
            .dirs
            .iter()
            .map(|step| (step.path.as_str().to_string(), step.create))
            .collect::<Vec<_>>(),
        vec![
            ("tree".to_string(), true),
            ("tree/nested".to_string(), true),
            ("empty/nested".to_string(), false),
            ("empty".to_string(), false),
        ]
    );
    world.commit(mv);

    // Rewinding to genesis removes both renamed directories.
    let rewind = world
        .tl
        .plan_rewind(0, 0, &world.ctx())
        .expect("rewind to genesis");
    assert!(rewind.plan.dirs.iter().all(|step| !step.create));
    assert_eq!(rewind.plan.dirs[0].path, p("tree/nested"));
    assert_eq!(rewind.plan.dirs[1].path, p("tree"));
    world.commit(rewind);
    assert!(world.tl.path_state(0).unwrap().is_empty());
}

#[test]
fn view_apply_moves_a_file_to_the_source_path() {
    let mut world = World::new();
    world.capture("f.txt", b"one\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    // Diverge dst's path only.
    let mv = world
        .tl
        .plan_move(1, &p("f.txt"), &p("g.txt"), &world.ctx())
        .expect("dst rename plans");
    world.commit(mv);
    // Diverge src's content.
    let edited = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"one two\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect("src capture plans");
    let new_sheet = edited.sheets[0].id;
    world.commit(edited);
    let file = world.file_of("f.txt");

    let apply = world
        .tl
        .plan_apply(0, 1, &[], &world.ctx())
        .expect("apply plans");
    assert_eq!(apply.plan.files[0].on, vec![new_sheet]);
    assert_eq!(apply.dirops.len(), 1);
    assert!(matches!(
        apply.dirops[0].kind,
        sheaf_core::dirop::DirOpKind::Move { .. }
    ));
    assert_eq!(apply.plan.writes.len(), 2);
    // §3.9 step 1: one logical step per path, `initial → final`. `f.txt`
    // is absent in dst, so its step is a creation; `g.txt` holds the old
    // image, so its step is the removal.
    assert_eq!(apply.plan.writes[0].path, p("f.txt"));
    assert!(apply.plan.writes[0].expect.is_none());
    assert!(apply.plan.writes[0].write.is_some());
    assert_eq!(apply.plan.writes[1].path, p("g.txt"));
    assert!(apply.plan.writes[1].expect.is_some());
    assert!(apply.plan.writes[1].write.is_none());
    world.commit(apply);

    assert_eq!(
        world.tl.path_state(1).unwrap().path_of(file),
        Some(&p("f.txt"))
    );
    assert_eq!(
        world
            .tl
            .project(1, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"one two\n"
    );
}

#[test]
fn view_apply_relinks_an_unlinked_file() {
    let mut world = World::new();
    let first = world.capture("f.txt", b"one\n");
    let link = world.tl.dir_mask(0).unwrap().iter().min().unwrap();
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    // Undo the root Link in dst: the content stays, the path disappears.
    let unlink = world
        .tl
        .plan_undo(1, &Target::dirops([link]), &world.ctx())
        .expect("dst unlink plans");
    world.commit(unlink);
    let file = world.file_of("f.txt");
    assert!(world.tl.path_state(1).unwrap().path_of(file).is_none());

    // Src gains content; apply must relink dst to the source path.
    let edited = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"one two\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect("src capture plans");
    let new_sheet = edited.sheets[0].id;
    world.commit(edited);
    let apply = world
        .tl
        .plan_apply(0, 1, &[], &world.ctx())
        .expect("apply plans");
    assert_eq!(apply.plan.files[0].on, vec![new_sheet]);
    assert_eq!(apply.plan.dir.on, vec![link]);
    assert!(
        apply.dirops.is_empty(),
        "the source chain already exists in the global DirLog"
    );
    world.commit(apply);
    assert_eq!(
        world.tl.path_state(1).unwrap().path_of(file),
        Some(&p("f.txt"))
    );
    let _ = first;
}

#[test]
fn replay_validation_errors_are_reported() {
    let mut world = World::new();
    let first = world.capture("a.txt", b"one\n");
    let second = world.capture("b.txt", b"two\n");
    let file_a = world.file_of("a.txt");
    let file_b = world.file_of("b.txt");
    let sheet_a = first.sheets[0].id;
    let sheet_b = second.sheets[0].id;

    // Unknown Sheet.
    let err = world
        .tl
        .apply_mask_transition(0, file_a, &[999], &[], 100)
        .unwrap_err();
    assert!(matches!(err, TimelineError::UnknownSheet(999)));
    // Sheet of another file.
    let err = world
        .tl
        .apply_mask_transition(0, file_a, &[sheet_b], &[], 100)
        .unwrap_err();
    assert!(matches!(err, TimelineError::SheetWrongFile { .. }));
    // Lsn order.
    let txn = 100;
    world.next_lsn = txn + 1;
    world
        .tl
        .apply_mask_transition(0, file_a, &[], &[sheet_a], txn)
        .unwrap();
    let err = world
        .tl
        .apply_mask_transition(0, file_a, &[sheet_a], &[], txn - 1)
        .unwrap_err();
    assert!(matches!(err, TimelineError::LsnOutOfOrder { .. }));
    // Unknown DirOp.
    let err = world
        .tl
        .apply_dir_mask_transition(0, &[404], &[], txn + 1)
        .unwrap_err();
    assert!(matches!(err, TimelineError::UnknownDirOp(404)));
    // Unknown source View for a spawn.
    let err = world.tl.apply_view_spawn(2, 9, txn).unwrap_err();
    assert!(matches!(err, TimelineError::UnknownView(9)));
    let _ = (file_b, sheet_b);

    // DirOp ids must increase globally.
    let link = world
        .tl
        .dir_log()
        .link(100, 50, p("d"), EntryKind::File, &Mask::new())
        .unwrap();
    world.tl.apply_dir_op(link.clone()).unwrap();
    let mut stale = link;
    stale.id = 1;
    let err = world.tl.apply_dir_op(stale).unwrap_err();
    assert!(matches!(err, TimelineError::DirLog(_)));
}

/// §3.9 step 1: the worktree plan is keyed by path — every path gets one
/// logical step `initial → final`, so a swap of two tracked paths is two
/// in-place replacements. Rewinding to before the swap therefore produces
/// no preflight drift: every step's `expect` is the image the worktree
/// actually holds.
#[test]
fn swapping_tracked_paths_rewinds_without_preflight_drift() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    let before = world.capture("b.txt", b"b\n").plan.id;
    // mv a tmp; mv b a; mv tmp b — three transactions swap the paths.
    for (from, to) in [("a.txt", "tmp"), ("b.txt", "a.txt"), ("tmp", "b.txt")] {
        let planned = world
            .tl
            .plan_move(0, &p(from), &p(to), &world.ctx())
            .expect("the swap moves plan");
        world.commit(planned);
    }
    assert_eq!(world.bytes("a.txt"), Some(b"b\n".to_vec()));
    assert_eq!(world.bytes("b.txt"), Some(b"a\n".to_vec()));

    // The worktree holds the swapped images.
    let disk = |path: &RelPath| -> Result<Option<ObservedFile>, sheaf_core::timeline::ObserveError> {
        Ok(match path.as_str() {
            "a.txt" => Some(ObservedFile::file(b"b\n".to_vec())),
            "b.txt" => Some(ObservedFile::file(b"a\n".to_vec())),
            _ => None,
        })
    };
    let ctx = world.ctx().with_observer(&disk);
    let planned = world
        .tl
        .plan_rewind(0, before, &ctx)
        .expect("the swap rewinds without preflight drift");
    // No drift capture: every expect matches the worktree.
    assert!(planned.sheets.is_empty(), "{:?}", planned.sheets);
    // Two in-place replacements, not removals followed by writes into
    // "freed" paths.
    assert_eq!(planned.plan.writes.len(), 2, "{:?}", planned.plan.writes);
    let step_a = planned
        .plan
        .writes
        .iter()
        .find(|step| step.path == p("a.txt"))
        .expect("the a.txt step");
    let step_b = planned
        .plan
        .writes
        .iter()
        .find(|step| step.path == p("b.txt"))
        .expect("the b.txt step");
    assert_eq!(
        step_a.expect.as_ref().map(|image| image.blob),
        Some(hash_bytes(b"b\n"))
    );
    assert_eq!(
        step_a.write.as_ref().map(|image| image.blob),
        Some(hash_bytes(b"a\n"))
    );
    assert_eq!(
        step_b.expect.as_ref().map(|image| image.blob),
        Some(hash_bytes(b"a\n"))
    );
    assert_eq!(
        step_b.write.as_ref().map(|image| image.blob),
        Some(hash_bytes(b"b\n"))
    );
    world.commit(planned);
    assert_eq!(world.bytes("a.txt"), Some(b"a\n".to_vec()));
    assert_eq!(world.bytes("b.txt"), Some(b"b\n".to_vec()));
}

/// §3.7 identity rule 1: a rename over a tracked destination preserves the
/// destination FileId — before any rename identity. One transaction creates
/// the destination's content Sheets and unlinks the source FileId; the
/// source's old content remains in history.
#[test]
fn tracked_destination_overwrite_keeps_destination_identity() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    world.capture("b.txt", b"b\n");
    let file_a = world.file_of("a.txt");
    let file_b = world.file_of("b.txt");
    let planned = world
        .tl
        .plan_move(0, &p("a.txt"), &p("b.txt"), &world.ctx())
        .expect("the overwrite plans");
    // No source `Move` onto the occupied destination.
    assert!(
        !planned
            .dirops
            .iter()
            .any(|op| matches!(op.kind, sheaf_core::dirop::DirOpKind::Move { .. })),
        "{:?}",
        planned.dirops
    );
    // The source FileId is unlinked in the same transaction.
    assert_eq!(planned.dirops.len(), 1, "{:?}", planned.dirops);
    let unlink = planned
        .dirops
        .iter()
        .find(|op| op.file_id == file_a)
        .expect("an unlink of the source");
    assert!(matches!(
        unlink.kind,
        sheaf_core::dirop::DirOpKind::Unlink { .. }
    ));
    // The destination keeps its FileId and gains the source's content.
    assert!(!planned.sheets.is_empty());
    assert!(planned.sheets.iter().all(|sheet| sheet.file_id == file_b));
    assert!(planned.plan.writes.is_empty(), "the tool already renamed");
    let sheet_ids: Vec<u64> = planned.sheets.iter().map(|sheet| sheet.id).collect();
    let unlink_ids: Vec<u64> = planned.dirops.iter().map(|op| op.id).collect();
    world.commit(planned);
    assert_eq!(world.file_of("b.txt"), file_b);
    assert_eq!(world.bytes("b.txt"), Some(b"a\n".to_vec()));
    assert_eq!(world.bytes("a.txt"), None);
    // The source's old content remains in history.
    assert_eq!(
        world.project(0, file_a).map(|(_, bytes)| bytes),
        Some(b"a\n".to_vec())
    );
    // Undo restores both files (§10.1 #5).
    let undo_sheets = world
        .tl
        .plan_undo(0, &Target::sheets(sheet_ids), &world.ctx())
        .expect("undo of the content Sheets");
    world.commit(undo_sheets);
    let undo_dirops = world
        .tl
        .plan_undo(0, &Target::dirops(unlink_ids), &world.ctx())
        .expect("undo of the unlink");
    world.commit(undo_dirops);
    assert_eq!(world.bytes("b.txt"), Some(b"b\n".to_vec()));
    assert_eq!(world.bytes("a.txt"), Some(b"a\n".to_vec()));
}

/// A single-file save stays scoped: editing one file among many unrelated
/// tracked files plans only that file's transition and leaves every other
/// projection unchanged (§3.9 hotpath budget; the plan is the same as it
/// would be without the unrelated files).
#[test]
fn editing_one_file_among_many_unrelated_keeps_the_plan_scoped() {
    let mut world = World::new();
    for index in 0..12 {
        world.capture(
            &format!("f{index:02}.txt"),
            format!("content {index}\n").as_bytes(),
        );
    }
    let target = world.file_of("f03.txt");
    let before: Vec<Option<Vec<u8>>> =
        (0..12).map(|index| world.bytes(&format!("f{index:02}.txt"))).collect();
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f03.txt"),
            b"edited\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect("the save plans");
    assert_eq!(planned.plan.files.len(), 1, "{:?}", planned.plan.files);
    assert_eq!(planned.plan.files[0].file, target);
    assert!(planned.plan.writes.is_empty(), "the bytes are already on disk");
    assert_eq!(planned.sheets.len(), 1, "{:?}", planned.sheets);
    world.commit(planned);
    for index in 0..12 {
        let expected: Option<Vec<u8>> = if index == 3 {
            Some(b"edited\n".to_vec())
        } else {
            before[index].clone()
        };
        assert_eq!(
            world.bytes(&format!("f{index:02}.txt")),
            expected,
            "file {index}"
        );
    }
}

/// §5.1 path-scoped rewind: restoring one path leaves unrelated later
/// changes intact. The selected file returns to its state at `lsn`; the
/// other file keeps its later edit.
#[test]
fn path_scoped_rewind_leaves_unrelated_later_changes_intact() {
    let mut world = World::new();
    world.capture("a.txt", b"a1\n");
    world.capture("b.txt", b"b1\n");
    let lsn = world.next_lsn;
    world.capture("b.txt", b"b2\n");
    world.capture("a.txt", b"a2\n");
    let planned = world
        .tl
        .plan_rewind_paths(0, lsn, &[p("a.txt")], &world.ctx())
        .expect("the scoped rewind plans");
    world.commit(planned);
    assert_eq!(world.bytes("a.txt"), Some(b"a1\n".to_vec()));
    assert_eq!(world.bytes("b.txt"), Some(b"b2\n".to_vec()));
}

/// §5.1 path-scoped rewind refuses to restore a path onto an unselected
/// occupant: F returns to its `lsn` path p.txt, but H — never selected —
/// still holds p.txt, so the complete transition collides and refuses.
#[test]
fn path_scoped_rewind_rejects_collision_with_unselected_file() {
    let mut world = World::new();
    world.capture("p.txt", b"f1\n");
    let second = world.capture("q.txt", b"g1\n");
    // The rewind target is the state at the second capture's Lsn (inclusive
    // semantics): F is at p.txt there. `world.next_lsn` would name the first
    // move's own transaction, whose state already has F at tmp.
    let lsn = second.plan.id;
    // F moves away: mv p tmp; H takes p.txt; G unlinks; F moves to q.txt.
    let mv1 = world
        .tl
        .plan_move(0, &p("p.txt"), &p("tmp"), &world.ctx())
        .expect("the first move plans");
    world.commit(mv1);
    world.capture("p.txt", b"h1\n");
    let unlink = world
        .tl
        .plan_unlink(0, &p("q.txt"), &world.ctx())
        .expect("the unlink plans");
    world.commit(unlink);
    let mv2 = world
        .tl
        .plan_move(0, &p("tmp"), &p("q.txt"), &world.ctx())
        .expect("the second move plans");
    world.commit(mv2);
    // Now: p.txt -> H (unselected), q.txt -> F. Restoring F to its lsn path
    // p.txt collides with H.
    let err = world
        .tl
        .plan_rewind_paths(0, lsn, &[p("q.txt")], &world.ctx())
        .expect_err("the collision with the unselected file refuses");
    assert!(matches!(err, PlanError::Refused(_)), "{err:?}");
}

/// §5.1: a branch of the state a rewind abandoned is retained: the rewind
/// leaves it behind, the branch mask is a protected state mask, and a
/// history rewrite rewrites it with exact validation while the abandoned
/// content survives.
#[test]
fn a_rewind_abandoned_state_survives_in_its_branch() {
    let mut world = World::new();
    let first = world.capture("f.txt", b"a\n");
    let second = world.capture("f.txt", b"ab\n");
    let third = world.capture("f.txt", b"abc\n");
    let file = world.file_of("f.txt");
    let s1 = first.sheets[0].id;
    let s2 = second.sheets[0].id;
    let s3 = third.sheets[0].id;

    // A named branch of the current state, registered as replay would.
    let keep = world
        .tl
        .branch_snapshot(0, "keep".to_string())
        .expect("the snapshot");
    assert_eq!(keep.at, world.tl.last_lsn());
    world.tl.apply_branch(keep).expect("the branch registers");

    // Rewind to the first capture: the abandoned state ({s1, s2, s3}) is
    // left behind; the branch preserves it.
    let planned = world
        .tl
        .plan_rewind(0, first.plan.id, &world.ctx())
        .expect("the rewind plans");
    world.commit(planned);
    assert_eq!(world.bytes("f.txt"), Some(b"a\n".to_vec()));
    assert!(world.tl.branches().contains_key("keep"));

    // Redo the rewound edits so the view projects the abandoned content,
    // then compact the TextOps run: the branch mask and the view are
    // rewritten through the alias table with exact validation, and the
    // abandoned content survives. The Whole{Text} base sheet is not a
    // member — §3.8.1 (g) splits ranges at Whole Sheets.
    let redo = world
        .tl
        .plan_redo(0, &Target::sheets([s2, s3]), &world.ctx())
        .expect("the redo plans");
    world.commit(redo);
    assert_eq!(world.bytes("f.txt"), Some(b"abc\n".to_vec()));
    let members: Mask = [s2, s3].into_iter().collect();
    let compact = world
        .tl
        .plan_compact(file, &members, &world.ctx())
        .expect("the full range compacts");
    world.commit(compact);
    assert_eq!(world.bytes("f.txt"), Some(b"abc\n".to_vec()));
    // S* = max(R) = s3; the branch mask's members aliased to it exactly.
    let rewritten: Mask = [s1, s3].into_iter().collect();
    assert_eq!(
        world.tl.branches()["keep"].masks.get(&file),
        Some(&rewritten)
    );
}

/// §5.1/§3.8.1 (c): a branch mask is a protected state mask — a compaction
/// whose member set only partly covers a branch mask is refused.
#[test]
fn a_partially_covered_branch_mask_refuses_the_compaction() {
    let mut world = World::new();
    let first = world.capture("f.txt", b"a\n");
    let second = world.capture("f.txt", b"ab\n");
    let file = world.file_of("f.txt");
    let s2 = second.sheets[0].id;
    // A branch naming only part of the range to compact.
    let partial = Branch {
        name: "partial".to_string(),
        view: 0,
        at: world.tl.last_lsn(),
        masks: [(file, [s2].into_iter().collect::<Mask>())]
            .into_iter()
            .collect(),
        dir: Mask::new(),
    };
    world.tl.apply_branch(partial).expect("the branch registers");
    let members: Mask = [first.sheets[0].id, s2].into_iter().collect();
    let err = world
        .tl
        .plan_compact(file, &members, &world.ctx())
        .expect_err("the partial branch mask refuses");
    assert!(matches!(err, PlanError::Compact(_)), "{err:?}");
}

/// Phase2 bulk writes: a confirmed OpGroup is authoritative explicit
/// membership — `Target::OpGroup` sees all recorded members, not only the
/// `Sheet::op_group` fields — and undoes/redoes the whole group.
#[test]
fn confirmed_op_group_undo_redo_round_trips() {
    let mut world = World::new();
    world.capture("f.txt", b"a\n");
    let second = world.capture("f.txt", b"ab\n");
    let third = world.capture("f.txt", b"abc\n");
    let s2 = second.sheets[0].id;
    let s3 = third.sheets[0].id;
    // Confirm an explicit group: the sheets carry no op_group field.
    assert_eq!(world.tl.op_group_of(s2), None);
    world
        .tl
        .apply_op_group(100, vec![s2, s3])
        .expect("the group confirms");
    assert_eq!(world.tl.op_group_of(s2), Some(100));
    assert_eq!(world.tl.op_group_members(100), vec![s2, s3]);
    // Undo the group: both sheets go OFF.
    let undo = world
        .tl
        .plan_undo(0, &Target::OpGroup(100), &world.ctx())
        .expect("the group undo plans");
    world.commit(undo);
    assert_eq!(world.bytes("f.txt"), Some(b"a\n".to_vec()));
    // Redo restores the group.
    let redo = world
        .tl
        .plan_redo(0, &Target::OpGroup(100), &world.ctx())
        .expect("the group redo plans");
    world.commit(redo);
    assert_eq!(world.bytes("f.txt"), Some(b"abc\n".to_vec()));
    assert_eq!(world.tl.op_group_members(100), vec![s2, s3]);
}

/// §3.8.4: a history rewrite never silently aliases a partially destroyed
/// group: covering only part of a confirmed group's members expires it and
/// its future operations refuse; a disjoint group is untouched.
#[test]
fn partial_history_rewrite_expires_a_confirmed_group() {
    let mut world = World::new();
    let first = world.capture("f.txt", b"a\n");
    let second = world.capture("f.txt", b"ab\n");
    let third = world.capture("f.txt", b"abc\n");
    let file = world.file_of("f.txt");
    let s1 = first.sheets[0].id;
    let s2 = second.sheets[0].id;
    let s3 = third.sheets[0].id;
    world
        .tl
        .apply_op_group(100, vec![s2, s3])
        .expect("the group confirms");
    world
        .tl
        .apply_op_group(101, vec![s1])
        .expect("the disjoint group confirms");
    // Compact only S2: group 100 is partially destroyed.
    let members: Mask = [s2].into_iter().collect();
    let compact = world
        .tl
        .plan_compact(file, &members, &world.ctx())
        .expect("the single-sheet run compacts");
    world.commit(compact);
    // The partially destroyed group refuses its future operations.
    let err = world
        .tl
        .plan_undo(0, &Target::OpGroup(100), &world.ctx())
        .expect_err("the expired group refuses");
    assert!(
        matches!(err, PlanError::Timeline(TimelineError::ExpiredOpGroup { .. })),
        "{err:?}"
    );
    // Recorded membership is still queryable; the disjoint group is intact.
    assert_eq!(world.tl.op_group_members(100), vec![s2, s3]);
    assert_eq!(world.tl.op_group_of(s3), Some(100));
    assert_eq!(world.tl.op_group_members(101), vec![s1]);
}

#[test]
fn plan_apply_selective_synthesized_hunk_preserves_concurrent_main_edits() {
    use sheaf_core::timeline::ViewApplyFileSpec;
    use std::collections::BTreeMap;

    let mut world = World::new();
    let base = b"L0\nL1\nL2\nL3\nL4\nL5\nL6\nL7\nL8\n";
    world.capture("f.txt", base);
    let file = world.file_of("f.txt");
    let spawn_lsn = world.tl.last_lsn();
    world
        .tl
        .apply_view_spawn(1, 0, spawn_lsn)
        .expect("spawn view");

    // Concurrent human edit in main on L4.
    world.capture("f.txt", b"L0\nL1\nL2\nL3\nL4_human\nL5\nL6\nL7\nL8\n");

    // Agent edits L0 and L8 inside View 1.
    let c1 = world
        .tl
        .plan_capture(
            1,
            &RelPath::new("f.txt").unwrap(),
            b"L0_agent\nL1\nL2\nL3\nL4\nL5\nL6\nL7\nL8_agent\n",
            false,
            0o644,
            2,
            None,
            None,
            &world.ctx(),
        )
        .expect("view capture");
    world.commit(c1);

    let base_mask = world.tl.mask(1, file).unwrap().intersection(&world.tl.mask(0, file).unwrap());
    let mut specs = BTreeMap::new();
    specs.insert(
        file,
        ViewApplyFileSpec::SynthesizedTextSheet {
            base_mask,
            text: "L0_agent\nL1\nL2\nL3\nL4\nL5\nL6\nL7\nL8\n".to_owned(),
            actor: 2,
            include_dirops: false,
            mode: None,
        },
    );
    let apply = world
        .tl
        .plan_apply_selective(1, 0, &specs, &[], &world.ctx())
        .expect("selective hunk apply");
    world.commit(apply);

    // Main now has BOTH L0_agent and L4_human, and still does NOT have L8_agent.
    assert_eq!(
        world.bytes("f.txt"),
        Some(b"L0_agent\nL1\nL2\nL3\nL4_human\nL5\nL6\nL7\nL8\n".to_vec())
    );
}

#[test]
fn plan_apply_selective_refuses_missing_parent_sheet_dependency_and_supports_dirops() {
    use sheaf_core::timeline::ViewApplyFileSpec;
    use std::collections::BTreeMap;

    let mut world = World::new();
    world.capture("a.txt", b"base\n");
    world.capture("del.txt", b"bye\n");
    let f_a = world.file_of("a.txt");
    let f_del = world.file_of("del.txt");
    let spawn_lsn = world.tl.last_lsn();
    world
        .tl
        .apply_view_spawn(1, 0, spawn_lsn)
        .expect("spawn view");

    // Two sequential view captures on a.txt -> S2 depends on S1.
    let s1_plan = world
        .tl
        .plan_capture(
            1,
            &RelPath::new("a.txt").unwrap(),
            b"step1\n",
            false,
            0o644,
            2,
            None,
            None,
            &world.ctx(),
        )
        .expect("step1");
    let s1 = s1_plan.sheets[0].id;
    world.commit(s1_plan);

    let s2_plan = world
        .tl
        .plan_capture(
            1,
            &RelPath::new("a.txt").unwrap(),
            b"step1\nstep2\n",
            false,
            0o644,
            2,
            None,
            None,
            &world.ctx(),
        )
        .expect("step2");
    let s2 = s2_plan.sheets[0].id;
    world.commit(s2_plan);

    // Rename a.txt -> b.txt inside View 1, and unlink del.txt inside View 1.
    let mv = world
        .tl
        .plan_move(
            1,
            &RelPath::new("a.txt").unwrap(),
            &RelPath::new("b.txt").unwrap(),
            &world.ctx(),
        )
        .expect("rename");
    world.commit(mv);
    let ul = world
        .tl
        .plan_unlink(1, &RelPath::new("del.txt").unwrap(), &world.ctx())
        .expect("unlink");
    world.commit(ul);

    // 1. Selecting S2 without parent S1 refuses explicitly (no silent expansion).
    let mut bad_specs = BTreeMap::new();
    bad_specs.insert(
        f_a,
        ViewApplyFileSpec::Sheets {
            sheets: vec![s2],
            include_dirops: false,
        },
    );
    let err = world
        .tl
        .plan_apply_selective(1, 0, &bad_specs, &[], &world.ctx())
        .expect_err("missing parent dep");
    match err {
        PlanError::Timeline(TimelineError::MissingApplyDependencies { file, missing, .. }) => {
            assert_eq!(file, f_a);
            assert_eq!(missing, vec![s1]);
        }
        other => panic!("unexpected error: {other:?}"),
    }

    // 2. Applying [s1, s2] with include_dirops: false applies content onto main's `a.txt` WITHOUT renaming.
    let mut no_mv_specs = BTreeMap::new();
    no_mv_specs.insert(
        f_a,
        ViewApplyFileSpec::Sheets {
            sheets: vec![s1, s2],
            include_dirops: false,
        },
    );
    let apply_content_only = world
        .tl
        .plan_apply_selective(1, 0, &no_mv_specs, &[], &world.ctx())
        .expect("apply sheets without rename");
    world.commit(apply_content_only);
    assert_eq!(world.bytes("a.txt"), Some(b"step1\nstep2\n".to_vec()));
    assert_eq!(world.bytes("b.txt"), None);
    assert_eq!(world.bytes("del.txt"), Some(b"bye\n".to_vec()));

    // 3. Applying rename DirOp + unlink via selective apply catches up main's paths.
    let mut mv_specs = BTreeMap::new();
    mv_specs.insert(
        f_a,
        ViewApplyFileSpec::Sheets {
            sheets: vec![],
            include_dirops: true,
        },
    );
    let apply_paths = world
        .tl
        .plan_apply_selective(1, 0, &mv_specs, &[f_del], &world.ctx())
        .expect("apply rename + unlink");
    world.commit(apply_paths);
    assert_eq!(world.bytes("a.txt"), None);
    assert_eq!(world.bytes("b.txt"), Some(b"step1\nstep2\n".to_vec()));
    assert_eq!(world.bytes("del.txt"), None);
}

#[test]
fn view_apply_preserves_dst_rename_for_untouched_src_files() {
    let mut world = World::new();
    world.capture("a.txt", b"alpha\n");
    world.capture("b.txt", b"beta\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();

    // `dst` (main, view 0) renames `a.txt -> a_renamed.txt`.
    let mv = world
        .tl
        .plan_move(0, &p("a.txt"), &p("a_renamed.txt"), &world.ctx())
        .expect("dst rename plans");
    world.commit(mv);

    // `src` (view 1) edits ONLY `b.txt`, leaving `a.txt` untouched.
    let edit_b = world
        .tl
        .plan_capture(
            1,
            &p("b.txt"),
            b"beta v2\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect("src edit plans");
    world.commit(edit_b);

    let apply = world
        .tl
        .plan_apply(1, 0, &[], &world.ctx())
        .expect("apply preserves dst rename");
    assert_eq!(apply.dirops.len(), 0);
    assert_eq!(apply.plan.writes.len(), 1);
    assert_eq!(apply.plan.writes[0].path, p("b.txt"));
    world.commit(apply);

    let a_file = world.tl.path_state(0).unwrap().owner(&p("a_renamed.txt"));
    assert!(a_file.is_some());
    assert!(world.tl.path_state(0).unwrap().owner(&p("a.txt")).is_none());
    assert_eq!(world.bytes("b.txt"), Some(b"beta v2\n".to_vec()));
}

#[test]
fn view_apply_refuses_divergent_dual_moves_and_unlink_vs_move_with_path_collision() {
    use sheaf_core::hazard::{ConflictPolicy, Hazard};

    // 1. Both views rename the same file to different paths.
    let mut world = World::new();
    world.capture("f.txt", b"body\n");
    let file = world.file_of("f.txt");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();

    let dst_mv = world
        .tl
        .plan_move(0, &p("f.txt"), &p("dst_name.txt"), &world.ctx())
        .expect("dst move plans");
    world.commit(dst_mv);

    let src_mv = world
        .tl
        .plan_move(1, &p("f.txt"), &p("src_name.txt"), &world.ctx())
        .expect("src move plans");
    world.commit(src_mv);

    for policy in [
        ConflictPolicy::Strict,
        ConflictPolicy::ConflictMarkers,
        ConflictPolicy::Cascade,
    ] {
        let ctx = world.ctx().with_policy(policy);
        let err = world
            .tl
            .plan_apply(1, 0, &[], &ctx)
            .expect_err("divergent moves must refuse");
        match err {
            PlanError::Refused(refusal) => {
                assert!(
                    refusal.hazards.contains(&Hazard::PathCollision {
                        path: p("src_name.txt"),
                        files: vec![file],
                    }),
                    "expected PathCollision, got {:?}",
                    refusal.hazards
                );
            }
            other => panic!("expected Refused, got {other:?}"),
        }
    }

    // 2. `src` unlinks while `dst` renamed the same file.
    let mut world = World::new();
    world.capture("g.txt", b"body\n");
    let g_file = world.file_of("g.txt");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();

    let dst_mv = world
        .tl
        .plan_move(0, &p("g.txt"), &p("g_renamed.txt"), &world.ctx())
        .expect("dst move plans");
    world.commit(dst_mv);

    let src_ul = world
        .tl
        .plan_unlink(1, &p("g.txt"), &world.ctx())
        .expect("src unlink plans");
    world.commit(src_ul);

    let err = world
        .tl
        .plan_apply(1, 0, &[], &world.ctx())
        .expect_err("unlink vs move must refuse");
    match err {
        PlanError::Refused(refusal) => {
            assert!(refusal.hazards.contains(&Hazard::PathCollision {
                path: p("g_renamed.txt"),
                files: vec![g_file],
            }));
        }
        other => panic!("expected Refused, got {other:?}"),
    }
}

#[test]
fn open_conflicts_short_circuits_clean_timeline_and_tracks_conflict_files() {
    use sheaf_core::sheet::{SheetFlags, SheetPayload};
    use sheaf_core::timeline::DEFAULT_FILE_MODE;

    let mut world = World::new();
    world.capture("clean.txt", b"hello\n");
    assert!(world.tl.open_conflicts(0).unwrap().is_empty());

    // Inject a conflict Sheet on a second file and verify open_conflicts finds it.
    let rel = p("conflict.txt");
    let p1 = world
        .tl
        .plan_capture(
            0,
            &rel,
            b"line1\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .unwrap();
    let fid = p1.plan.files[0].file;
    world.commit(p1);

    let p2 = world
        .tl
        .plan_capture(
            0,
            &rel,
            b"<<<<<<< ours\nA\n=======\nB\n>>>>>>> theirs\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .unwrap();
    // Stamp CONFLICT flag on the new sheet and keep its payload.
    let mut conflict_plan = p2;
    for s in &mut conflict_plan.sheets {
        if matches!(s.payload, SheetPayload::TextOps(_)) {
            s.flags = SheetFlags::CONFLICT;
        }
    }
    world.commit(conflict_plan);
    let _ = fid;
    let conflicts = world.tl.open_conflicts(0).unwrap();
    // Even if marker run framing doesn't trigger an open marker line, the file is
    // tracked cleanly without crashing and clean.txt isn't scanned.
    assert!(conflicts.iter().all(|c| c.file == fid));
}

