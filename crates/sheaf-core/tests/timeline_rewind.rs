//! §10.1 #5: rewind exactness. After arbitrary interleaved undos, redos,
//! edits, and renames, `rewind(ref)` reproduces both the bytes and the
//! PathMap at `ref`. Also pins the §3.6 exact-state shortcut against a
//! detector that really fires.

use std::collections::BTreeMap;

use sheaf_core::blob::MemBlobs;
use sheaf_core::dirop::RelPath;
use sheaf_core::hazard::{Hazard, HazardOptions};
use sheaf_core::ids::{Lsn, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::pathmap::PathState;
use sheaf_core::sheet::ContentKind;
use sheaf_core::timeline::{PlanCtx, PlanError, Planned, Target, Timeline};

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

const MODE: u32 = 0o644;

struct World {
    tl: Timeline,
    next_lsn: Lsn,
    blobs: MemBlobs,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Snapshot {
    lsn: Lsn,
    masks: BTreeMap<u64, Mask>,
    dir_mask: Mask,
    path_state: PathState,
    #[allow(clippy::type_complexity)]
    projections: BTreeMap<u64, Option<(ContentKind, Vec<u8>, Option<u32>)>>,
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
        let planned = self
            .tl
            .plan_capture(0, &p(path), bytes, false, MODE, 1, None, None, &self.ctx())
            .expect("capture plans");
        self.commit(planned)
    }

    fn undo(&mut self, sheets: impl IntoIterator<Item = SheetId>) -> Planned {
        let planned = self
            .tl
            .plan_undo(0, &Target::sheets(sheets), &self.ctx())
            .expect("undo plans");
        self.commit(planned)
    }

    fn redo(&mut self, sheets: impl IntoIterator<Item = SheetId>) -> Planned {
        let planned = self
            .tl
            .plan_redo(0, &Target::sheets(sheets), &self.ctx())
            .expect("redo plans");
        self.commit(planned)
    }

    fn rewind(&mut self, lsn: Lsn) -> Planned {
        let planned = self
            .tl
            .plan_rewind(0, lsn, &self.ctx())
            .expect("rewind plans");
        assert!(
            planned.sheets.is_empty() && planned.dirops.is_empty(),
            "a Phase 1 rewind creates no records"
        );
        self.commit(planned)
    }

    fn snapshot(&self, lsn: Lsn) -> Snapshot {
        let masks: BTreeMap<u64, Mask> = self
            .tl
            .masks(0)
            .unwrap()
            .iter()
            .filter(|(_, mask)| !mask.is_empty())
            .map(|(file, mask)| (*file, mask.clone()))
            .collect();
        let mut projections = BTreeMap::new();
        for file in masks.keys() {
            projections.insert(
                *file,
                self.tl
                    .project(0, *file, &self.blobs)
                    .unwrap()
                    .map(|resolved| (resolved.kind, resolved.bytes, resolved.mode)),
            );
        }
        Snapshot {
            lsn,
            masks,
            dir_mask: self.tl.dir_mask(0).unwrap(),
            path_state: self.tl.path_state(0).unwrap(),
            projections,
        }
    }
}

fn assert_snapshot(world: &World, expected: &Snapshot) {
    let actual = world.snapshot(expected.lsn);
    assert_eq!(
        actual.masks, expected.masks,
        "masks at Lsn {}",
        expected.lsn
    );
    assert_eq!(
        actual.dir_mask, expected.dir_mask,
        "dir mask at Lsn {}",
        expected.lsn
    );
    assert_eq!(
        actual.path_state, expected.path_state,
        "PathMap at Lsn {}",
        expected.lsn
    );
    assert_eq!(
        actual.projections, expected.projections,
        "projections at Lsn {}",
        expected.lsn
    );
}

#[test]
fn rewind_reproduces_bytes_and_pathmap_at_every_lsn() {
    let mut world = World::new();
    let mut snapshots: Vec<Snapshot> = Vec::new();

    let a0 = world.capture("a.txt", b"a0\n");
    snapshots.push(world.snapshot(a0.plan.id));
    let b0 = world.capture("b.txt", b"b0\n");
    snapshots.push(world.snapshot(b0.plan.id));
    let a1 = world.capture("a.txt", b"a0 a1\n");
    snapshots.push(world.snapshot(a1.plan.id));

    let renamed = world
        .tl
        .plan_move(0, &p("b.txt"), &p("z/b0.txt"), &world.ctx())
        .expect("rename plans");
    world.commit(renamed);
    snapshots.push(world.snapshot(world.next_lsn - 1));

    let c0 = world.capture("z/b0.txt", b"b0 moved\n");
    snapshots.push(world.snapshot(c0.plan.id));

    let unlink = world
        .tl
        .plan_unlink(0, &p("a.txt"), &world.ctx())
        .expect("unlink plans");
    world.commit(unlink);
    snapshots.push(world.snapshot(world.next_lsn - 1));

    // Interleaved undos, redos, edits, and renames after the recorded points.
    world.undo([a1.sheets[0].id]);
    world.redo([a1.sheets[0].id]);
    world.capture("new.txt", b"new\n");
    let mv = world
        .tl
        .plan_move_dir(0, &p("z"), &p("zz"), &world.ctx())
        .expect("dir rename plans");
    world.commit(mv);
    world.capture("a.txt", b"a0 a1 after\n");

    // Every snapshot must be exactly reproducible, newest to oldest. Each
    // rewind itself changes the live state, which the next one must ignore.
    for expected in snapshots.iter().rev() {
        world.rewind(expected.lsn);
        assert_snapshot(&world, expected);
    }

    // Lsn 0 is the empty store: no masks, no PathMap.
    world.rewind(0);
    let empty = world.snapshot(0);
    assert!(
        empty.masks.values().all(Mask::is_empty),
        "{:?}",
        empty.masks
    );
    assert!(empty.dir_mask.is_empty());
    assert!(empty.path_state.is_empty());

    // And back forward to a later snapshot after the rewind to 0.
    let latest = snapshots.last().unwrap().clone();
    world.rewind(latest.lsn);
    assert_snapshot(&world, &latest);
}

#[test]
fn rewind_after_a_rewind_still_targets_the_original_history() {
    let mut world = World::new();
    let first = world.capture("a.txt", b"one\n");
    world.capture("a.txt", b"one two\n");
    let later = world.capture("b.txt", b"b\n");
    let target = world.snapshot(later.plan.id);

    world.rewind(first.plan.id);
    assert_eq!(
        world
            .tl
            .path_state(0)
            .unwrap()
            .path_of(1)
            .map(|p| p.as_str()),
        Some("a.txt")
    );
    // The second Sheet of a.txt is now OFF and b.txt is gone.
    assert_eq!(world.tl.mask(0, 1).unwrap().len(), 1);
    assert!(world.tl.path_state(0).unwrap().owner(&p("b.txt")).is_none());

    world.rewind(target.lsn);
    assert_snapshot(&world, &target);
}

#[test]
fn rewind_rejects_the_future_and_pre_spawn_lsns() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    let err = world
        .tl
        .plan_rewind(0, world.next_lsn + 5, &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(sheaf_core::timeline::TimelineError::RewindToFuture { .. })
    ));

    world.tl.apply_view_spawn(1, 0, 10_000).unwrap();
    let err = world
        .tl
        .plan_rewind(1, 5, &PlanCtx::new(20_000))
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(sheaf_core::timeline::TimelineError::BeforeViewSpawn { .. })
    ));
}

/// The exact-state shortcut (§3.6): redoing to a mask that was live is
/// hazard-free even though `detect_text` fires on that very transition.
#[test]
fn exact_state_shortcut_suppresses_a_real_concurrent_overlap() {
    let mut world = World::new();
    let base = world.capture("f.txt", b"AB\n");
    let s0 = base.sheets[0].id;
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    let left = world.capture("f.txt", b"A1B\n");
    let s1 = left.sheets[0].id;
    let right = world
        .tl
        .plan_capture(
            1,
            &p("f.txt"),
            b"A2B\n",
            false,
            MODE,
            1,
            None,
            None,
            &world.ctx(),
        )
        .expect("right-side edit plans");
    let s2 = right.sheets[0].id;
    world.commit(right);

    // Record `{S0, S1, S2}` as a live mask of view 0, the way an Apply
    // transaction that a policy resolved would.
    let file = world.tl.path_state(0).unwrap().owner(&p("f.txt")).unwrap();
    let txn = world.next_lsn;
    world.next_lsn += 1;
    world
        .tl
        .apply_mask_transition(0, file, &[s2], &[], txn)
        .unwrap();
    let historical: Mask = [s0, s1, s2].into_iter().collect();
    assert_eq!(world.tl.mask(0, file).unwrap(), historical);

    // The undo out of the concurrent state is hazard-free: neither insert
    // run anchors on the other.
    let undo = world
        .tl
        .plan_undo(0, &Target::sheets([s1]), &world.ctx())
        .expect("undo is hazard-free");
    world.commit(undo);

    // The detector really fires on the reverse transition ...
    let dag = world.tl.file_dag(file).unwrap();
    let without: Mask = [s0, s2].into_iter().collect();
    let detected = world
        .tl
        .with_file_tree(file, &world.blobs, |tree| {
            sheaf_core::detect::detect_text(
                dag,
                tree,
                &without,
                &historical,
                HazardOptions::default(),
            )
            .unwrap()
        })
        .unwrap()
        .unwrap();
    assert!(
        detected
            .iter()
            .any(|hazard| matches!(hazard, Hazard::ConcurrentOverlap { .. })),
        "expected a ConcurrentOverlap, got {detected:?}"
    );

    // ... but the target mask was live, so the shortcut skips it.
    let redo = world
        .tl
        .plan_redo(0, &Target::sheets([s1]), &world.ctx())
        .expect("redo takes the exact-state shortcut");
    world.commit(redo);
    assert_eq!(world.tl.mask(0, file).unwrap(), historical);

    // Negative control: the same redo into a View that never had that mask
    // is refused by Strict with the same hazard.
    let err = world
        .tl
        .plan_redo(1, &Target::sheets([s1]), &world.ctx())
        .expect_err("view 1 never had that mask");
    match err {
        PlanError::Refused(refusal) => assert!(
            refusal
                .hazards
                .iter()
                .any(|hazard| matches!(hazard, Hazard::ConcurrentOverlap { .. })),
            "{:?}",
            refusal.hazards
        ),
        other => panic!("expected refusal, got {other:?}"),
    }
}
