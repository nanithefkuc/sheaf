//! §3.6.2 policies: `Strict` reports every hazard across all files and plans
//! nothing; `Cascade` adds hazard-causing Sheets/DirOps until hazard-free,
//! refuses above `cascade_limit` unless forced, and reports the closure;
//! path hazards fall back to `Strict`.

use std::collections::BTreeSet;

use sheaf_core::blob::MemBlobs;
use sheaf_core::dirop::RelPath;
use sheaf_core::hazard::{ConflictPolicy, Hazard};
use sheaf_core::ids::{Lsn, SheetId};
use sheaf_core::pathmap::PathState;
use sheaf_core::timeline::{
    CascadeClosure, PlanCtx, PlanError, Planned, Refusal, Target, Timeline,
};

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

    fn capture_at(&mut self, view: u32, path: &str, bytes: &[u8]) -> Planned {
        let planned = self
            .tl
            .plan_capture(
                view,
                &p(path),
                bytes,
                false,
                MODE,
                1,
                None,
                None,
                &self.ctx(),
            )
            .expect("capture plans");
        self.commit(planned)
    }

    fn file(&self, view: u32, path: &str) -> u64 {
        self.tl
            .path_state(view)
            .unwrap()
            .owner(&p(path))
            .unwrap_or_else(|| panic!("{path} is live in view {view}"))
    }

    fn path_state(&self) -> PathState {
        self.tl.path_state(0).unwrap()
    }
}

fn files_in(hazards: &[Hazard]) -> BTreeSet<u64> {
    hazards
        .iter()
        .filter_map(|hazard| match hazard {
            Hazard::OrphanedEdit { file, .. }
            | Hazard::ResurrectionCollision { file, .. }
            | Hazard::ConcurrentOverlap { file, .. } => Some(*file),
            Hazard::PathCollision { .. } | Hazard::PathDependency { .. } => None,
        })
        .collect()
}

fn expect_refusal(err: PlanError) -> Refusal {
    match err {
        PlanError::Refused(refusal) => *refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Two files whose base Sheets are anchored by their successors: undoing both
/// bases is hazardous in both files.
fn two_orphan_files() -> (World, SheetId, SheetId, u64, u64) {
    let mut world = World::new();
    let a0 = world.capture_at(0, "a.txt", b"a\n").sheets[0].id;
    world.capture_at(0, "a.txt", b"ab\n");
    let b0 = world.capture_at(0, "b.txt", b"x\n").sheets[0].id;
    world.capture_at(0, "b.txt", b"xy\n");
    let a_file = world.file(0, "a.txt");
    let b_file = world.file(0, "b.txt");
    (world, a0, b0, a_file, b_file)
}

#[test]
fn strict_reports_hazards_from_every_file_and_plans_nothing() {
    let (world, a0, b0, a_file, b_file) = two_orphan_files();
    let before = world.path_state();
    let masks_before = world.tl.masks(0).unwrap().clone();

    let err = world
        .tl
        .plan_undo(0, &Target::sheets([a0, b0]), &world.ctx())
        .expect_err("both files are hazardous");
    let refusal = expect_refusal(err);
    assert_eq!(refusal.policy, ConflictPolicy::Strict);
    assert!(refusal.cascade.is_none());
    assert_eq!(
        files_in(&refusal.hazards),
        [a_file, b_file].into_iter().collect::<BTreeSet<_>>(),
        "every file must be reported: {:?}",
        refusal.hazards
    );
    assert!(
        refusal
            .hazards
            .iter()
            .all(|hazard| matches!(hazard, Hazard::OrphanedEdit { .. })),
        "{:?}",
        refusal.hazards
    );

    // Nothing was planned and nothing changed.
    assert_eq!(world.tl.masks(0).unwrap(), &masks_before);
    assert_eq!(world.path_state(), before);
}

#[test]
fn cascade_closure_turns_off_the_dependent_dir_ops() {
    let mut world = World::new();
    world.capture_at(0, "a", b"a\n");
    let link = world.tl.dir_mask(0).unwrap().iter().next().unwrap();
    let first_move = world
        .tl
        .plan_move(0, &p("a"), &p("b"), &world.ctx())
        .expect("move 1 plans");
    let move_1 = first_move.dirops[0].id;
    world.commit(first_move);
    let second_move = world
        .tl
        .plan_move(0, &p("b"), &p("c"), &world.ctx())
        .expect("move 2 plans");
    let move_2 = second_move.dirops[0].id;
    world.commit(second_move);
    assert_eq!(world.tl.dir_mask(0).unwrap().len(), 3);

    // Undoing the middle Move alone leaves an ON descendant: PathDependency.
    let err = world
        .tl
        .plan_undo(0, &Target::dirops([move_1]), &world.ctx())
        .expect_err("off-with-on-descendant");
    let refusal = expect_refusal(err);
    assert!(refusal.hazards.iter().any(|hazard| matches!(
        hazard,
        Hazard::PathDependency {
            dirop,
            kind: sheaf_core::hazard::PathDependencyKind::OffWithOnDescendant,
            ..
        } if *dirop == move_1
    )));

    let cascade = world.ctx().with_policy(ConflictPolicy::Cascade);
    let planned = world
        .tl
        .plan_undo(0, &Target::dirops([move_1]), &cascade)
        .expect("cascade resolves the chain");
    assert_eq!(
        planned.cascade,
        Some(CascadeClosure {
            sheets: Vec::new(),
            dirops: vec![move_2],
        })
    );
    assert_eq!(planned.plan.dir.off, vec![move_1, move_2]);
    world.commit(planned);
    assert_eq!(
        world.path_state().path_of(1).map(RelPath::as_str),
        Some("a")
    );
    assert_eq!(world.tl.dir_mask(0).unwrap(), [link].into_iter().collect());
}

/// A concurrent pair of edits in the same gap, merged by `view apply`.
fn concurrent_apply() -> (World, u64, SheetId, SheetId) {
    let mut world = World::new();
    world.capture_at(0, "f.txt", b"AB\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    let left = world.capture_at(0, "f.txt", b"A1B\n");
    let right = world.capture_at(1, "f.txt", b"A2B\n");
    let file = world.file(0, "f.txt");
    (world, file, left.sheets[0].id, right.sheets[0].id)
}

#[test]
fn cascade_adds_the_concurrent_contributor_and_reports_the_closure() {
    let (mut world, file, left, right) = concurrent_apply();
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::Cascade);
    let planned = world
        .tl
        .plan_apply(0, 1, &[], &ctx)
        .expect("cascade resolves the overlap");
    assert_eq!(
        planned.cascade,
        Some(CascadeClosure {
            sheets: vec![right],
            dirops: Vec::new(),
        })
    );
    assert_eq!(planned.plan.files.len(), 1);
    assert_eq!(planned.plan.files[0].on, vec![left]);
    assert_eq!(planned.plan.files[0].off, vec![right]);
    assert_eq!(planned.plan.writes.len(), 1);
    world.commit(planned);
    assert_eq!(
        world
            .tl
            .project(1, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"A1B\n"
    );
}

#[test]
fn cascade_limit_refuses_and_force_overrides() {
    let (mut world, file, left, right) = concurrent_apply();
    let limited = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::Cascade)
        .with_cascade_limit(0);
    let err = world
        .tl
        .plan_apply(0, 1, &[], &limited)
        .expect_err("closure exceeds the limit");
    let refusal = expect_refusal(err);
    assert_eq!(refusal.policy, ConflictPolicy::Cascade);
    assert!(
        refusal.hazards.is_empty(),
        "the closure resolves every hazard: {:?}",
        refusal.hazards
    );
    assert_eq!(
        refusal.cascade,
        Some(CascadeClosure {
            sheets: vec![right],
            dirops: Vec::new(),
        })
    );

    let forced = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::Cascade)
        .with_cascade_limit(0)
        .with_force(true);
    let planned = world
        .tl
        .plan_apply(0, 1, &[], &forced)
        .expect("force proceeds");
    assert_eq!(planned.plan.files[0].on, vec![left]);
    world.commit(planned);
    assert_eq!(
        world
            .tl
            .project(1, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"A1B\n"
    );
}

#[test]
fn conflict_markers_path_hazards_fall_back_to_strict() {
    let mut world = World::new();
    world.capture_at(0, "a.txt", b"a\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    world.capture_at(0, "c.txt", b"only in src\n");

    // The source-only file's path is occupied by a volatile/untracked file.
    let occupied: BTreeSet<RelPath> = [p("c.txt")].into_iter().collect();
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::ConflictMarkers)
        .with_occupied(&occupied);
    let err = world
        .tl
        .plan_apply(0, 1, &[], &ctx)
        .expect_err("a path collision is not marker-resolvable");
    let refusal = expect_refusal(err);
    assert_eq!(refusal.policy, ConflictPolicy::ConflictMarkers);
    assert!(refusal.cascade.is_none());
    assert!(
        refusal
            .hazards
            .iter()
            .any(|hazard| matches!(hazard, Hazard::PathCollision { .. })),
        "{:?}",
        refusal.hazards
    );
}

#[test]
fn strict_and_conflict_markers_are_reachable_for_text_hazards() {
    let (mut world, _file, _left, _right) = concurrent_apply();
    // Strict refuses the un-marked merge.
    let strict = world
        .tl
        .plan_apply(0, 1, &[], &world.ctx())
        .expect_err("strict refuses");
    let refusal = expect_refusal(strict);
    assert!(
        refusal
            .hazards
            .iter()
            .any(|hazard| matches!(hazard, Hazard::ConcurrentOverlap { .. }))
    );

    // ConflictMarkers plans a conflict Sheet and a marker-bearing image.
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::ConflictMarkers);
    let planned = world
        .tl
        .plan_apply(0, 1, &[], &ctx)
        .expect("markers resolve the overlap");
    let conflict = planned
        .sheets
        .iter()
        .find(|sheet| {
            sheet
                .flags
                .contains(sheaf_core::sheet::SheetFlags::CONFLICT)
        })
        .expect("a conflict Sheet");
    assert_eq!(conflict.actor, sheaf_core::timeline::SHEAF_ACTOR);
    assert!(planned.plan.files[0].on.contains(&conflict.id));
    world.commit(planned);
    let disk = world
        .tl
        .project(1, _file, &world.blobs)
        .unwrap()
        .unwrap()
        .bytes;
    assert!(
        disk.windows(b"<<<<<<<".len()).any(|w| w == b"<<<<<<<"),
        "{:?}",
        String::from_utf8_lossy(&disk)
    );
    assert_eq!(world.tl.open_conflicts(1).unwrap().len(), 1);
}

#[test]
fn conflict_markers_on_an_orphaned_edit_lay_out_the_undone_side() {
    let mut world = World::new();
    let base = world.capture_at(0, "a.txt", b"a b\n");
    let base_sheet = base.sheets[0].id;
    world.capture_at(0, "a.txt", b"a Xb\n");

    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::ConflictMarkers);
    let planned = world
        .tl
        .plan_undo(0, &Target::sheets([base_sheet]), &ctx)
        .expect("markers resolve the orphan");
    let conflict = planned
        .sheets
        .iter()
        .find(|sheet| {
            sheet
                .flags
                .contains(sheaf_core::sheet::SheetFlags::CONFLICT)
        })
        .expect("a conflict Sheet");
    assert!(planned.plan.files[0].on.contains(&conflict.id));
    world.commit(planned);
    let file = world.file(0, "a.txt");
    let disk = world
        .tl
        .project(0, file, &world.blobs)
        .unwrap()
        .unwrap()
        .bytes;
    let text = String::from_utf8_lossy(&disk).to_string();
    assert!(text.contains("<<<<<<< ours"), "{text}");
    assert!(text.contains(">>>>>>> theirs"), "{text}");
    assert_eq!(world.tl.open_conflicts(0).unwrap().len(), 1);

    // The "theirs" side is the projection with the undone Sheet back ON.
    let sep = text.find("=======").expect("separator");
    let end = text.find(">>>>>>> theirs").expect("closing marker");
    let theirs = &text[sep + "=======\n".len()..end];
    assert!(theirs.contains("a Xb"), "theirs side {theirs:?}");

    // `project(N)` is the surviving insert's bytes: "X". The newline before
    // the separator is C's (it terminates the block around a region that does
    // not end with one), so a resolution that keeps one side must delete the
    // marker lines, not copy that newline.
    world.capture_at(0, "a.txt", b"X");
    assert!(world.tl.open_conflicts(0).unwrap().is_empty());
}

#[test]
fn cascade_cannot_resolve_a_path_collision() {
    let mut world = World::new();
    world.capture_at(0, "a.txt", b"a\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    world.capture_at(0, "c.txt", b"only in src\n");
    let occupied: BTreeSet<RelPath> = [p("c.txt")].into_iter().collect();
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::Cascade)
        .with_occupied(&occupied);
    let err = world
        .tl
        .plan_apply(0, 1, &[], &ctx)
        .expect_err("a path collision is not cascadable");
    let refusal = expect_refusal(err);
    assert!(
        refusal
            .hazards
            .iter()
            .any(|hazard| matches!(hazard, Hazard::PathCollision { .. }))
    );
}

#[test]
fn cascade_removes_an_orphaned_run_and_a_resurrected_deletion() {
    // OrphanedEdit: the surviving run anchors on an undone Sheet's text, and
    // a later pure-line insert keeps the target mask non-empty when the
    // orphaned run is cascaded off.
    let mut world = World::new();
    let base = world.capture_at(0, "or.txt", b"a b\n");
    let base_sheet = base.sheets[0].id;
    world.capture_at(0, "or.txt", b"a Xb\n");
    world.capture_at(0, "or.txt", b"a Xb\nc\n");
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::Cascade);
    let planned = world
        .tl
        .plan_undo(0, &Target::sheets([base_sheet]), &ctx)
        .expect("cascade resolves the orphan");
    assert!(
        planned
            .cascade
            .as_ref()
            .is_some_and(|closure| !closure.sheets.is_empty()),
        "{:?}",
        planned.cascade
    );
    assert!(planned.plan.files[0].off.contains(&base_sheet));
    world.commit(planned);
    let file = world.file(0, "or.txt");
    assert_eq!(
        world
            .tl
            .project(0, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"c\n"
    );

    // ResurrectionCollision: undoing a deletion collides with a replacement.
    let mut world = World::new();
    world.capture_at(0, "res.txt", b"abc\n");
    let deleted = world.capture_at(0, "res.txt", b"ac\n");
    let delete_sheet = deleted.sheets[0].id;
    world.capture_at(0, "res.txt", b"aXc\n");
    let strict = world
        .tl
        .plan_undo(0, &Target::sheets([delete_sheet]), &world.ctx())
        .expect_err("the resurrection collides");
    let refusal = expect_refusal(strict);
    assert!(
        refusal
            .hazards
            .iter()
            .any(|hazard| matches!(hazard, Hazard::ResurrectionCollision { .. })),
        "{:?}",
        refusal.hazards
    );
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::Cascade);
    let planned = world
        .tl
        .plan_undo(0, &Target::sheets([delete_sheet]), &ctx)
        .expect("cascade turns off the colliding Sheet");
    assert!(
        planned
            .cascade
            .as_ref()
            .is_some_and(|closure| closure.sheets.len() == 1),
        "{:?}",
        planned.cascade
    );
    world.commit(planned);
    let file = world.file(0, "res.txt");
    assert_eq!(
        world
            .tl
            .project(0, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"abc\n"
    );
}

#[test]
fn cascade_turns_off_a_redo_whose_parent_is_off() {
    let mut world = World::new();
    world.capture_at(0, "a", b"a\n");
    let first = world
        .tl
        .plan_move(0, &p("a"), &p("b"), &world.ctx())
        .expect("move 1");
    let move_1 = first.dirops[0].id;
    world.commit(first);
    let second = world
        .tl
        .plan_move(0, &p("b"), &p("c"), &world.ctx())
        .expect("move 2");
    let move_2 = second.dirops[0].id;
    world.commit(second);

    // Drop the middle Move and its descendant.
    let cascade = world.ctx().with_policy(ConflictPolicy::Cascade);
    let undo = world
        .tl
        .plan_undo(0, &Target::dirops([move_1]), &cascade)
        .expect("undo the chain");
    world.commit(undo);
    assert_eq!(
        world.path_state().path_of(1).map(RelPath::as_str),
        Some("a")
    );

    // Redoing only the descendant would leave an ON child of an OFF parent;
    // Cascade turns it back off and reports the closure.
    let cascade_redo = world.ctx().with_policy(ConflictPolicy::Cascade);
    let planned = world
        .tl
        .plan_redo(0, &Target::dirops([move_2]), &cascade_redo)
        .expect("redo is neutralised");
    assert_eq!(
        planned.cascade,
        Some(sheaf_core::timeline::CascadeClosure {
            sheets: Vec::new(),
            dirops: vec![move_2],
        })
    );
    assert!(planned.plan.dir.on.is_empty());
    assert!(planned.is_empty() || planned.plan.writes.is_empty());
}

#[test]
fn conflict_markers_on_a_resurrection_collision_show_the_deleted_side() {
    let mut world = World::new();
    world.capture_at(0, "res.txt", b"abc\n");
    let deleted = world.capture_at(0, "res.txt", b"ac\n");
    let delete_sheet = deleted.sheets[0].id;
    world.capture_at(0, "res.txt", b"aXc\n");
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::ConflictMarkers);
    let planned = world
        .tl
        .plan_undo(0, &Target::sheets([delete_sheet]), &ctx)
        .expect("markers resolve the resurrection");
    let conflict = planned
        .sheets
        .iter()
        .find(|sheet| {
            sheet
                .flags
                .contains(sheaf_core::sheet::SheetFlags::CONFLICT)
        })
        .expect("a conflict Sheet");
    assert!(planned.plan.files[0].on.contains(&conflict.id));
    world.commit(planned);
    let file = world.file(0, "res.txt");
    let disk = world
        .tl
        .project(0, file, &world.blobs)
        .unwrap()
        .unwrap()
        .bytes;
    let text = String::from_utf8_lossy(&disk).to_string();
    assert!(text.contains("<<<<<<< ours"), "{text}");
    assert!(text.contains("======="), "{text}");
    assert!(text.contains(">>>>>>> theirs"), "{text}");
    assert!(
        text.contains('b'),
        "the resurrected byte is on the theirs side: {text}"
    );
    assert_eq!(world.tl.open_conflicts(0).unwrap().len(), 1);
}

#[test]
fn cascade_turns_off_the_lower_concurrent_sheet_for_a_redo() {
    let mut world = World::new();
    world.capture_at(0, "f.txt", b"AB\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    let left = world.capture_at(0, "f.txt", b"A1B\n");
    let left_sheet = left.sheets[0].id;
    let right = world.capture_at(1, "f.txt", b"A2B\n");
    let right_sheet = right.sheets[0].id;

    // Redo the view-1 edit into view 0, where it was never ON. The two
    // inserts share a gap, so Cascade turns the older one off.
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::Cascade);
    let planned = world
        .tl
        .plan_redo(0, &Target::sheets([right_sheet]), &ctx)
        .expect("cascade resolves the redo");
    assert_eq!(
        planned.cascade,
        Some(CascadeClosure {
            sheets: vec![left_sheet],
            dirops: Vec::new(),
        })
    );
    assert_eq!(planned.plan.files[0].on, vec![right_sheet]);
    assert_eq!(planned.plan.files[0].off, vec![left_sheet]);
    world.commit(planned);
    let file = world.file(0, "f.txt");
    assert_eq!(
        world
            .tl
            .project(0, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"A2B\n"
    );
}

#[test]
fn concurrent_whole_sheets_emit_concurrent_overlap_and_resolve_with_cascade() {
    let cases = [
        (
            "blob.bin",
            false,
            [0x00u8, 0x01, 0x02].as_slice(),
            [0x00u8, 0xaa, 0x02].as_slice(),
            [0x00u8, 0xff, 0x02].as_slice(),
        ),
        (
            "Cargo.lock",
            false,
            b"lock-v0\n".as_slice(),
            b"lock-main\n".as_slice(),
            b"lock-view\n".as_slice(),
        ),
        (
            "link.sym",
            true,
            b"target-0".as_slice(),
            b"target-main".as_slice(),
            b"target-view".as_slice(),
        ),
    ];

    for (path, is_symlink, base, main_bytes, view_bytes) in cases {
        let mut world = World::new();
        let base_plan = world
            .tl
            .plan_capture(
                0,
                &p(path),
                base,
                is_symlink,
                MODE,
                1,
                None,
                None,
                &world.ctx(),
            )
            .unwrap();
        world.commit(base_plan);
        let file = world.file(0, path);
        let lsn = world.next_lsn;
        world.tl.apply_view_spawn(1, 0, lsn).unwrap();

        let main_plan = world
            .tl
            .plan_capture(
                0,
                &p(path),
                main_bytes,
                is_symlink,
                MODE,
                1,
                None,
                None,
                &world.ctx(),
            )
            .unwrap();
        let main_sheet = main_plan.sheets[0].id;
        world.commit(main_plan);

        let view_plan = world
            .tl
            .plan_capture(
                1,
                &p(path),
                view_bytes,
                is_symlink,
                MODE,
                2,
                None,
                None,
                &world.ctx(),
            )
            .unwrap();
        let view_sheet = view_plan.sheets[0].id;
        world.commit(view_plan);

        // Strict emits ConcurrentOverlap.
        let strict_err = world
            .tl
            .plan_apply(1, 0, &[], &world.ctx())
            .expect_err("Strict refuses concurrent Whole sheets");
        let refusal = expect_refusal(strict_err);
        assert_eq!(refusal.policy, ConflictPolicy::Strict);
        assert_eq!(
            refusal.hazards,
            vec![Hazard::ConcurrentOverlap {
                file,
                a: main_sheet.min(view_sheet),
                b: main_sheet.max(view_sheet),
                lines: sheaf_core::hazard::LineRange { start: 1, end: 1 },
            }],
            "failed for {path}"
        );

        // ConflictMarkers falls back to Refused (never injects text diff3 markers).
        let markers_ctx = world.ctx().with_policy(ConflictPolicy::ConflictMarkers);
        let markers_err = world
            .tl
            .plan_apply(1, 0, &[], &markers_ctx)
            .expect_err("ConflictMarkers must refuse non-Text ConcurrentOverlap");
        let refusal = expect_refusal(markers_err);
        assert_eq!(refusal.policy, ConflictPolicy::ConflictMarkers);
        assert!(
            refusal
                .hazards
                .iter()
                .any(|h| matches!(h, Hazard::ConcurrentOverlap { .. }))
        );

        // Cascade turns off main's concurrent Sheet and takes View 1's image.
        let cascade_ctx = world.ctx().with_policy(ConflictPolicy::Cascade);
        let planned = world
            .tl
            .plan_apply(1, 0, &[], &cascade_ctx)
            .expect("Cascade resolves Whole ConcurrentOverlap");
        assert_eq!(
            planned.cascade,
            Some(CascadeClosure {
                sheets: vec![main_sheet],
                dirops: Vec::new(),
            })
        );
        world.commit(planned);
        assert_eq!(
            world
                .tl
                .project(0, file, &world.blobs)
                .unwrap()
                .unwrap()
                .bytes,
            view_bytes
        );
    }
}
