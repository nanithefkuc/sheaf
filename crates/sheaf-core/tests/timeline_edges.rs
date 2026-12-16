//! Read-surface, replay-edge, and composition cases for the timeline:
//! accessors, mode/content captures, stale-write no-ops, directory-path
//! errors, relinking applies, empty-mask repair, and drift composition.

use std::collections::BTreeSet;

use sheaf_core::blob::MemBlobs;
use sheaf_core::chapter::{ActorScope, Chapter};
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::Lsn;
use sheaf_core::mask::Mask;
use sheaf_core::timeline::{
    DEFAULT_FILE_MODE, ObservedFile, PlanCtx, PlanError, Planned, StaleWritePolicy, Target,
    Timeline, TimelineError,
};
use sheaf_core::txn::TxnKind;

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

const MODE: u32 = 0o644;

struct World {
    tl: Timeline,
    next_lsn: Lsn,
    blobs: MemBlobs,
}

impl World {
    fn new() -> Self {
        World {
            tl: Timeline::new(),
            next_lsn: 1,
            blobs: MemBlobs::default(),
        }
    }

    fn ctx(&self) -> PlanCtx<'_> {
        PlanCtx::new(self.next_lsn)
            .with_actor(1)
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
        self.capture_as(1, path, bytes)
    }

    fn capture_as(&mut self, actor: u32, path: &str, bytes: &[u8]) -> Planned {
        let planned = self
            .tl
            .plan_capture(
                0,
                &p(path),
                bytes,
                false,
                MODE,
                actor,
                None,
                None,
                &self.ctx(),
            )
            .expect("capture plans");
        self.commit(planned)
    }

    fn file(&self, path: &str) -> u64 {
        self.tl.path_state(0).unwrap().owner(&p(path)).unwrap()
    }

    fn disk(&self, path: &str) -> Option<Vec<u8>> {
        let file = self.tl.path_state(0).unwrap().owner(&p(path))?;
        self.tl
            .project(0, file, &self.blobs)
            .unwrap()
            .map(|resolved| resolved.bytes)
    }
}

#[test]
fn read_surface_and_planning_inputs_are_covered() {
    let mut world = World::new();
    assert_eq!(Timeline::default().view_ids().collect::<Vec<_>>(), vec![0]);
    let first = world.capture("a.txt", b"one\n");
    let sheet = first.sheets[0].id;
    let file = world.file("a.txt");
    assert_eq!(world.tl.file_ids().collect::<Vec<_>>(), vec![file]);
    assert_eq!(world.tl.sheet_file(sheet), Some(file));
    assert_eq!(
        world.tl.mask(0, file).unwrap(),
        [sheet].into_iter().collect()
    );
    assert_eq!(world.tl.masks(0).unwrap().len(), 1);
    assert!(!world.tl.dir_mask(0).unwrap().is_empty());
    assert_eq!(
        world.tl.mask_at(0, file, first.plan.id).unwrap(),
        [sheet].into_iter().collect::<Mask>()
    );
    assert_eq!(
        world.tl.dir_mask_at(0, first.plan.id).unwrap(),
        world.tl.dir_mask(0).unwrap()
    );
    assert_eq!(
        world.tl.path_state(0).unwrap().path_of(file),
        Some(&p("a.txt"))
    );
    assert_eq!(
        world
            .tl
            .project(0, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"one\n"
    );
    assert!(matches!(
        world.tl.project(9, file, &world.blobs),
        Err(TimelineError::UnknownView(9))
    ));
    assert!(world.tl.has_view(0));
    assert_eq!(world.tl.actors().name(0), Some("sheaf"));
    assert_eq!(world.tl.intern_actor("agent/test"), 1);
    assert_eq!(world.tl.actors().id("agent/test"), Some(1));
    assert_eq!(world.tl.actors().name(1), Some("agent/test"));
    assert_eq!(world.blobs.0.len(), 1);

    // The blanket observer impl for closures.
    let observed = |_: &RelPath| Ok(Some(ObservedFile::file(b"one\n".to_vec())));
    let ctx = world.ctx().with_observer(&observed);
    let planned = world
        .tl
        .plan_unlink(0, &p("a.txt"), &ctx)
        .expect("matching drift plans no capture");
    assert!(planned.sheets.is_empty());
    assert_eq!(planned.dirops.len(), 1);

    // Constructors and defaults.
    assert_eq!(PlanCtx::default().next_lsn, 1);
    assert_eq!(Target::sheets([1]).clone(), Target::Sheets(vec![1]));
    assert_eq!(Target::dirops([2]), Target::DirOps(vec![2]));
    let observed = ObservedFile::new(b"x", true, 0o777);
    assert!(observed.is_symlink);
    assert_eq!(observed.mode, 0o777);
    assert_eq!(ObservedFile::file(b"y").mode, DEFAULT_FILE_MODE);

    // A timestamp supplied by the caller lands on new Sheets.
    let mut world = World::new();
    let ctx = PlanCtx::new(1).with_actor(1).with_timestamp(1234);
    let planned = world
        .tl
        .plan_capture(0, &p("t.txt"), b"x\n", false, MODE, 1, None, None, &ctx)
        .expect("capture plans");
    assert_eq!(planned.sheets[0].timestamp_ns, 1234);
    assert_eq!(planned.plan.kind, TxnKind::Capture);
    world.commit(planned);

    // `ChapterId` targets resolve through the same span filter.
    let mut world = World::new();
    let s1 = world.capture_as(1, "f.txt", b"l1\n");
    world.capture_as(2, "f.txt", b"l1\nl2\n");
    world
        .tl
        .apply_chapter(Chapter {
            id: 7,
            view_id: 0,
            label: "ch".into(),
            scope: ActorScope::Actor(1),
            lsn: s1.plan.id,
            pinned: false,
        })
        .unwrap();
    let ctx = world
        .ctx()
        .with_policy(sheaf_core::hazard::ConflictPolicy::ConflictMarkers);
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::ChapterId {
                id: 7,
                all_actors: false,
            },
            &ctx,
        )
        .expect("chapter id plans");
    assert_eq!(planned.plan.files[0].off, vec![s1.sheets[0].id]);
}

#[test]
fn content_and_mode_change_share_one_capture() {
    let mut world = World::new();
    world.capture("run.sh", b"#!/bin/sh\n");
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("run.sh"),
            b"#!/bin/sh\necho hi\n",
            false,
            0o755,
            1,
            None,
            None,
            &world.ctx(),
        )
        .expect("capture plans");
    assert_eq!(planned.sheets.len(), 2);
    let content = &planned.sheets[0];
    let meta = &planned.sheets[1];
    assert!(matches!(
        meta.payload,
        sheaf_core::sheet::SheetPayload::Meta { mode: 0o755 }
    ));
    assert!(meta.parents.contains(content.id));
    assert_eq!(meta.parents.len(), 2);
    world.commit(planned);
    let resolved = world
        .tl
        .project(0, world.file("run.sh"), &world.blobs)
        .unwrap()
        .unwrap();
    assert_eq!(resolved.mode, Some(0o755));
    assert_eq!(resolved.bytes, b"#!/bin/sh\necho hi\n");
}

#[test]
fn stale_write_shapes() {
    let mut world = World::new();
    let first = world.capture("f.txt", b"one\n");
    let old = world.tl.mask(0, world.file("f.txt")).unwrap();
    world.capture("f.txt", b"one two\n");

    // The writer saved exactly what it had read (`project(last_read)`): no
    // Sheet, but the stale bytes on disk are re-materialized to the current
    // projection (§4.6, I1).
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"one\n",
            false,
            MODE,
            1,
            None,
            Some(&old),
            &world.ctx(),
        )
        .expect("stale no-op plans");
    assert!(planned.sheets.is_empty(), "{planned:?}");
    assert_eq!(planned.plan.writes.len(), 1, "{planned:?}");
    assert_eq!(
        planned.plan.writes[0].expect.as_ref().unwrap().blob,
        sheaf_core::blob::hash_bytes(b"one\n")
    );
    assert_eq!(
        planned.plan.writes[0].write.as_ref().unwrap().blob,
        sheaf_core::blob::hash_bytes(b"one two\n")
    );

    // `writer_wins` with bytes equal to the current projection is also a
    // no-op: nothing would change.
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"one two\n",
            false,
            MODE,
            1,
            None,
            Some(&old),
            &world.ctx().with_stale_write(StaleWritePolicy::WriterWins),
        )
        .expect("writer-wins no-op plans");
    assert!(planned.is_empty(), "{planned:?}");

    // An empty `last_read` on a tracked file is a blind-write diff against a
    // missing prepare version.
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"bold\n",
            false,
            MODE,
            1,
            None,
            Some(&Mask::new()),
            &world.ctx(),
        )
        .expect("empty last_read plans");
    assert!(!planned.is_empty());

    // A non-empty `last_read` for a path that has never been tracked is a
    // bad session state.
    let err = world
        .tl
        .plan_capture(
            0,
            &p("new.txt"),
            b"x\n",
            false,
            MODE,
            1,
            None,
            Some(&[first.sheets[0].id].into_iter().collect()),
            &world.ctx(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::UnknownFile(_))
    ));
}

#[test]
fn tracked_directories_reject_file_operations() {
    let mut world = World::new();
    let dir = world
        .tl
        .dir_log()
        .link(1, 7, p("empty"), EntryKind::Dir, &Mask::new())
        .unwrap();
    world.tl.apply_dir_op(dir.clone()).unwrap();
    world
        .tl
        .apply_dir_mask_transition(0, &[dir.id], &[], 1)
        .unwrap();
    world.next_lsn = 2;
    let err = world
        .tl
        .plan_unlink(0, &p("empty"), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::PathIsDirectory(_))
    ));
    let err = world
        .tl
        .plan_move(0, &p("empty"), &p("moved"), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::PathIsDirectory(_))
    ));
}

#[test]
fn apply_relinks_after_a_dst_unlink() {
    let mut world = World::new();
    world.capture("f.txt", b"one\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    let unlink = world
        .tl
        .plan_unlink(1, &p("f.txt"), &world.ctx())
        .expect("dst unlink plans");
    let unlink_op = unlink.dirops[0].id;
    world.commit(unlink);
    // Source gains content.
    world.capture("f.txt", b"one two\n");

    let apply = world
        .tl
        .plan_apply(0, 1, &[], &world.ctx())
        .expect("apply relinks");
    assert_eq!(apply.dirops.len(), 1);
    assert!(matches!(
        apply.dirops[0].kind,
        sheaf_core::dirop::DirOpKind::Link { .. }
    ));
    assert_eq!(apply.dirops[0].parent, Some(unlink_op));
    world.commit(apply);
    let file = world.file("f.txt");
    assert_eq!(
        world.tl.path_state(1).unwrap().path_of(file),
        Some(&p("f.txt"))
    );
}

#[test]
fn apply_skips_a_source_file_with_an_empty_mask() {
    let mut world = World::new();
    let captured = world.capture("f.txt", b"one\n");
    let file = world.file("f.txt");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    // Replay an empty mask while the path stays live (a recoverable invalid
    // state); apply has nothing to give the target.
    world
        .tl
        .apply_mask_transition(0, file, &[], &[captured.sheets[0].id], lsn + 1)
        .unwrap();
    world.next_lsn = lsn + 2;
    let planned = world
        .tl
        .plan_apply(0, 1, &[], &world.ctx())
        .expect("nothing to apply");
    assert!(planned.is_empty(), "{planned:?}");
}

#[test]
fn a_live_file_with_an_empty_mask_repairs_with_a_capture() {
    let mut world = World::new();
    let captured = world.capture("f.txt", b"one\n");
    let file = world.file("f.txt");
    let txn = world.next_lsn;
    world.next_lsn += 1;
    world
        .tl
        .apply_mask_transition(0, file, &[], &[captured.sheets[0].id], txn)
        .unwrap();
    assert!(world.tl.project(0, file, &world.blobs).unwrap().is_none());
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"recovered\n",
            false,
            MODE,
            1,
            None,
            None,
            &world.ctx(),
        )
        .expect("repair capture plans");
    // The caller's tool wrote the repair; the capture only records it.
    assert!(planned.plan.writes.is_empty(), "{:?}", planned.plan.writes);
    world.commit(planned);
    assert_eq!(world.disk("f.txt"), Some(b"recovered\n".to_vec()));
    let projection = world.tl.project(0, file, &world.blobs).unwrap();
    assert_eq!(
        projection.map(|resolved| resolved.bytes),
        Some(b"recovered\n".to_vec())
    );
}

#[test]
fn spawn_copies_an_empty_mask_entry() {
    let mut world = World::new();
    let captured = world.capture("f.txt", b"one\n");
    let file = world.file("f.txt");
    let txn = world.next_lsn;
    world.next_lsn += 1;
    world
        .tl
        .apply_mask_transition(0, file, &[], &[captured.sheets[0].id], txn)
        .unwrap();
    let lsn = world.next_lsn;
    world.next_lsn += 1;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    assert!(world.tl.mask(1, file).unwrap().is_empty());
    assert_eq!(world.tl.dir_mask(1).unwrap(), world.tl.dir_mask(0).unwrap());
}

#[test]
fn commit_planned_rejects_a_missing_view() {
    let mut world = World::new();
    let planned = Planned::empty(1, TxnKind::Capture, 9);
    let err = world.tl.commit_planned(planned, &world.blobs).unwrap_err();
    assert!(matches!(err, TimelineError::UnknownView(9)));
}

#[test]
fn kind_switch_stale_write_is_never_merged() {
    let mut world = World::new();
    world.capture("f.txt", &[0xff, 0x00, 0xfe]);
    let binary_mask = world.tl.mask(0, world.file("f.txt")).unwrap();
    world.capture("f.txt", b"hello\n");
    let current = world.tl.mask(0, world.file("f.txt")).unwrap();
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"hello2\n",
            false,
            MODE,
            1,
            None,
            Some(&binary_mask),
            &world
                .ctx()
                .with_stale_write(StaleWritePolicy::ConflictMarkers),
        )
        .expect("the writer-wins fallback plans");
    // §4.6 step 2: a kind-changing write is never merged under any policy.
    // The writer's bytes are recorded as a sequential STALE_WRITE Sheet
    // against the current mask, preserving the actual pre-save image.
    assert!(!planned.is_empty());
    assert_eq!(planned.sheets.len(), 1, "{:?}", planned.sheets);
    let sheet = &planned.sheets[0];
    assert!(
        sheet
            .flags
            .contains(sheaf_core::sheet::SheetFlags::STALE_WRITE),
        "{sheet:?}"
    );
    assert_eq!(sheet.stale_base.as_ref(), Some(&binary_mask));
    assert_eq!(sheet.parents, current);
    world.commit(planned);
    assert_eq!(world.disk("f.txt"), Some(b"hello2\n".to_vec()));
}

#[test]
fn drift_then_rewind_forward_composes_a_non_empty_on_set() {
    let mut world = World::new();
    world.capture("f.txt", b"one\n");
    world.capture("f.txt", b"one two\n");
    let third = world.capture("f.txt", b"one two three\n");
    let undo = world
        .tl
        .plan_undo(0, &Target::sheets([third.sheets[0].id]), &world.ctx())
        .expect("undo plans");
    world.commit(undo);

    let observed = |_: &RelPath| Ok(Some(ObservedFile::file(b"drifted\n".to_vec())));
    let ctx = world.ctx().with_observer(&observed);
    let planned = world
        .tl
        .plan_rewind(0, third.plan.id, &ctx)
        .expect("drift + forward rewind");
    assert_eq!(planned.sheets.len(), 1, "the drift capture");
    assert!(
        planned.plan.files[0].on.contains(&third.sheets[0].id),
        "{:?}",
        planned.plan.files
    );
    world.commit(planned);
    assert_eq!(world.disk("f.txt"), Some(b"one two three\n".to_vec()));
}

#[test]
fn occupied_paths_leave_an_untracked_set_alone() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    let occupied: BTreeSet<RelPath> = std::iter::empty().collect();
    let ctx = world.ctx().with_occupied(&occupied);
    let planned = world
        .tl
        .plan_capture(0, &p("b.txt"), b"b\n", false, MODE, 1, None, None, &ctx)
        .expect("capture plans");
    assert_eq!(planned.plan.files.len(), 1);
}

/// Review R1-8 (§4.6 stale-base predicate): `x=1` → `x=2` saved after
/// `x=1` was undone. The writer's ops anchor on and delete bytes of the
/// undone Sheet, which is not live under `current`; the merge is refused
/// and the writer's bytes are recorded writer-wins. The silent `a\n2`
/// merge must never happen.
#[test]
fn undone_anchor_stale_write_is_never_silently_merged() {
    let mut world = World::new();
    world.capture("f.txt", b"a\n");
    world.capture("f.txt", b"a\nx=1\n");
    let read = world.tl.mask(0, world.file("f.txt")).unwrap();
    let undone = read.max().unwrap();
    let undo = world
        .tl
        .plan_undo(0, &Target::sheets([undone]), &world.ctx())
        .expect("undo plans");
    world.commit(undo);

    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"a\nx=2\n",
            false,
            MODE,
            1,
            None,
            Some(&read),
            &world.ctx(),
        )
        .expect("the stale write plans");
    // The merge is refused: no merged Sheet may keep `parents = read`.
    assert!(
        !planned.sheets.iter().any(|sheet| sheet.parents == read),
        "{:?}",
        planned.sheets
    );
    let sheet = planned
        .sheets
        .iter()
        .find(|sheet| {
            sheet
                .flags
                .contains(sheaf_core::sheet::SheetFlags::STALE_WRITE)
        })
        .expect("a writer-wins STALE_WRITE Sheet");
    assert_eq!(sheet.stale_base.as_ref(), Some(&read));
    assert_eq!(sheet.parents, world.tl.mask(0, world.file("f.txt")).unwrap());
    world.commit(planned);
    // The writer's bytes are on disk — not the silent `a\n2`.
    assert_eq!(world.disk("f.txt"), Some(b"a\nx=2\n".to_vec()));

    // Under ConflictMarkers the write is not silent either: the conflict
    // Sheet marks the region.
    let marked = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            b"a\nx=2\n",
            false,
            MODE,
            1,
            None,
            Some(&read),
            &world
                .ctx()
                .with_stale_write(StaleWritePolicy::ConflictMarkers),
        )
        .expect("the marker stale write plans");
    assert!(
        marked
            .sheets
            .iter()
            .any(|sheet| sheet
                .flags
                .contains(sheaf_core::sheet::SheetFlags::CONFLICT)),
        "{:?}",
        marked.sheets
    );
}
