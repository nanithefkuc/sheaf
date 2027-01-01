//! §3.9 step 3 drift re-planning: before a materialize write, an observed
//! worktree that differs from the projection is captured first (I2) and the
//! transaction is re-planned against the new state. Drift records come first,
//! and the write `expect` reflects what is really on disk.

use std::cell::Cell;
use std::collections::BTreeMap;

use sheaf_core::blob::MemBlobs;
use sheaf_core::blob::hash_bytes;
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::Lsn;
use sheaf_core::timeline::ObservedFile;
use sheaf_core::timeline::{
    DEFAULT_FILE_MODE, ObserveError, PlanCtx, PlanError, Planned, Target, Timeline,
    TimelineError, WorktreeObserver,
};

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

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
        let planned = self
            .tl
            .plan_capture(
                0,
                &p(path),
                bytes,
                false,
                DEFAULT_FILE_MODE,
                1,
                None,
                None,
                &self.ctx(),
            )
            .expect("capture plans");
        self.commit(planned)
    }

    fn disk(&self, path: &str) -> Option<Vec<u8>> {
        let file = self.tl.path_state(0).unwrap().owner(&p(path))?;
        self.tl
            .project(0, file, &self.blobs)
            .unwrap()
            .map(|resolved| resolved.bytes)
    }
}

/// A fixed worktree snapshot.
struct MapObserver {
    files: BTreeMap<RelPath, ObservedFile>,
}

impl MapObserver {
    fn new() -> Self {
        MapObserver {
            files: BTreeMap::new(),
        }
    }

    fn with(mut self, path: &str, bytes: &[u8]) -> Self {
        self.files
            .insert(p(path), ObservedFile::file(bytes.to_vec()));
        self
    }
}

impl WorktreeObserver for MapObserver {
    fn observe(&self, path: &RelPath) -> Result<Option<ObservedFile>, ObserveError> {
        Ok(self.files.get(path).cloned())
    }
}

/// Reports a different body every time it is asked, so drift never settles.
struct RestlessObserver {
    calls: Cell<usize>,
}

impl WorktreeObserver for RestlessObserver {
    fn observe(&self, _path: &RelPath) -> Result<Option<ObservedFile>, ObserveError> {
        let call = self.calls.get();
        self.calls.set(call + 1);
        Ok(Some(ObservedFile::file(
            format!("revision {call}\n").into_bytes(),
        )))
    }
}

/// Always fails to observe a path (e.g., sharing violation or permission denied).
struct FailingObserver;

impl WorktreeObserver for FailingObserver {
    fn observe(&self, path: &RelPath) -> Result<Option<ObservedFile>, ObserveError> {
        Err(ObserveError {
            path: path.clone(),
            message: "sharing violation".to_owned(),
        })
    }
}

#[test]
fn drift_before_a_rewind_keeps_the_historical_target() {
    let mut world = World::new();
    let first = world.capture("a.txt", b"one\n");
    let second = world.capture("a.txt", b"one two\n");
    let later = second.sheets[0].id;
    let observed = MapObserver::new().with("a.txt", b"drifted\n");
    let ctx = world.ctx().with_observer(&observed);
    let planned = world
        .tl
        .plan_rewind(0, first.plan.id, &ctx)
        .expect("drift + rewind plans");
    assert_eq!(planned.sheets.len(), 1, "the drift capture");
    let drift = planned.sheets[0].id;
    // The net transition goes from the original `{S0, S1}` to the historical
    // `{S0}`; the drift Sheet is a record but never ON in the final mask.
    assert_eq!(planned.plan.files.len(), 1);
    assert_eq!(planned.plan.files[0].on, Vec::<u64>::new());
    assert_eq!(planned.plan.files[0].off, vec![later]);
    assert!(!planned.plan.files[0].off.contains(&drift));
    let step = &planned.plan.writes[0];
    assert_eq!(
        step.expect.as_ref().map(|image| image.blob),
        Some(hash_bytes(b"drifted\n"))
    );
    assert_eq!(
        step.write.as_ref().map(|image| image.blob),
        Some(hash_bytes(b"one\n"))
    );
    world.commit(planned);
    assert_eq!(world.disk("a.txt"), Some(b"one\n".to_vec()));
}

#[test]
fn drift_that_deletes_a_file_is_captured_as_an_unlink() {
    let mut world = World::new();
    world.capture("a.txt", b"one\n");
    let link = world.tl.dir_mask(0).unwrap().iter().min().unwrap();
    // The file was deleted on disk; a rewind to genesis wants it gone too.
    let observed = MapObserver::new();
    let ctx = world.ctx().with_observer(&observed);
    let planned = world
        .tl
        .plan_rewind(0, 0, &ctx)
        .expect("drift unlink + rewind plans");
    assert_eq!(planned.dirops.len(), 1, "one drift Unlink");
    // The net dir transition turns the original Link off; the drift Unlink is
    // a record but is not ON in the final history.
    assert_eq!(planned.plan.dir.off, vec![link]);
    assert!(planned.plan.dir.on.is_empty());
    assert!(
        planned.plan.writes.is_empty(),
        "the path is already absent: {:?}",
        planned.plan.writes
    );
    world.commit(planned);
    assert!(world.tl.path_state(0).unwrap().is_empty());
    assert!(world.tl.dir_mask(0).unwrap().is_empty());
}

#[test]
fn drift_that_never_settles_is_reported() {
    let mut world = World::new();
    let first = world.capture("a.txt", b"one\n");
    world.capture("a.txt", b"two\n");
    let observed = RestlessObserver {
        calls: Cell::new(0),
    };
    let ctx = world.ctx().with_observer(&observed);
    let err = world
        .tl
        .plan_rewind(0, first.plan.id, &ctx)
        .expect_err("the worktree keeps changing");
    match err {
        PlanError::Timeline(TimelineError::DriftDidNotSettle { path, rounds }) => {
            assert_eq!(path, p("a.txt"));
            assert_eq!(rounds, sheaf_core::timeline::MAX_DRIFT_ROUNDS);
        }
        other => panic!("expected DriftDidNotSettle, got {other:?}"),
    }
}

#[test]
fn drift_bytes_match_the_plan_on_replay() {
    // The composite plan (drift records + requested records) commits exactly
    // like replaying its records in order.
    let mut world = World::new();
    let first = world.capture("a.txt", b"one\n");
    world.capture("a.txt", b"one two\n");
    let observed = MapObserver::new().with("a.txt", b"observed a\n");
    let ctx = world.ctx().with_observer(&observed);
    let planned = world
        .tl
        .plan_rewind(0, first.plan.id, &ctx)
        .expect("drift + rewind plans");
    assert_eq!(planned.sheets.len(), 1, "one drift capture");

    let mut committed = world.tl.clone();
    let mut replayed = world.tl.clone();
    committed
        .commit_planned(planned.clone(), &world.blobs)
        .unwrap();
    let mut replay_blobs = world.blobs.clone();
    for (_, bytes) in &planned.blobs {
        replay_blobs.put(bytes);
    }
    for record in planned.records() {
        match record {
            sheaf_core::timeline::PlannedRecord::Sheet(sheet) => {
                replayed.apply_sheet(sheet.clone(), &replay_blobs).unwrap()
            }
            sheaf_core::timeline::PlannedRecord::DirOp(op) => {
                replayed.apply_dir_op(op.clone()).unwrap()
            }
            sheaf_core::timeline::PlannedRecord::Compact(_)
            | sheaf_core::timeline::PlannedRecord::Regenesis(_) => {
                unreachable!("drift tests only produce captures and DirOps")
            }
        }
    }
    for file_plan in &planned.plan.files {
        replayed
            .apply_mask_transition(
                0,
                file_plan.file,
                &file_plan.on,
                &file_plan.off,
                planned.plan.id,
            )
            .unwrap();
    }
    replayed
        .apply_dir_mask_transition(
            0,
            &planned.plan.dir.on,
            &planned.plan.dir.off,
            planned.plan.id,
        )
        .unwrap();
    for view in [0] {
        assert_eq!(
            committed.masks(view).unwrap(),
            replayed.masks(view).unwrap()
        );
        assert_eq!(
            committed.dir_mask(view).unwrap(),
            replayed.dir_mask(view).unwrap()
        );
        assert_eq!(
            committed.path_state(view).unwrap(),
            replayed.path_state(view).unwrap()
        );
        for file in committed.masks(view).unwrap().keys() {
            assert_eq!(
                committed.project(view, *file, &replay_blobs).unwrap(),
                replayed.project(view, *file, &replay_blobs).unwrap()
            );
        }
    }
}

#[test]
fn empty_mask_for_a_live_file_is_refused() {
    let mut world = World::new();
    let planned = world.capture("a.txt", b"one\n");
    let only = planned.sheets[0].id;
    let err = world
        .tl
        .plan_undo(0, &Target::sheets([only]), &world.ctx())
        .expect_err("the file would be live with no content");
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::EmptyMaskLive { .. })
    ));
}

#[test]
fn move_to_the_same_path_is_a_no_op() {
    let mut world = World::new();
    world.capture("a.txt", b"one\n");
    let planned = world
        .tl
        .plan_move(0, &p("a.txt"), &p("a.txt"), &world.ctx())
        .expect("self-move plans");
    assert!(planned.is_empty());
}

#[test]
fn unlink_and_move_of_unknown_paths_are_rejected() {
    let world = World::new();
    let err = world
        .tl
        .plan_unlink(0, &p("missing"), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::PathNotTracked { .. })
    ));
    let err = world
        .tl
        .plan_move(0, &p("missing"), &p("x"), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::PathNotTracked { .. })
    ));
    let mut world = world;
    world.capture("a.txt", b"one\n");
    let err = world
        .tl
        .plan_move_dir(0, &p("a.txt"), &p("a.txt/sub"), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::DirBuild(_))
    ));
}

#[test]
fn multiple_drifted_paths_get_distinct_record_ids() {
    let mut world = World::new();
    world.capture("d/a.txt", b"a1\n");
    let base = world.capture("d/b.txt", b"b1\n");
    world.capture("d/a.txt", b"a2\n");
    world.capture("d/b.txt", b"b2\n");
    let observed = MapObserver::new()
        .with("d/a.txt", b"a drift\n")
        .with("d/b.txt", b"b drift\n");
    let ctx = world.ctx().with_observer(&observed);
    let planned = world
        .tl
        .plan_rewind(0, base.plan.id, &ctx)
        .expect("two drift captures plus a rewind plan");

    assert_eq!(planned.sheets.len(), 2, "one drift Sheet per path");
    let sheet_ids: Vec<u64> = planned.sheets.iter().map(|sheet| sheet.id).collect();
    assert!(sheet_ids[0] < sheet_ids[1], "{sheet_ids:?}");
    let mut record_ids: Vec<u64> = planned
        .records()
        .iter()
        .map(|record| match record {
            sheaf_core::timeline::PlannedRecord::Sheet(sheet) => sheet.id,
            sheaf_core::timeline::PlannedRecord::DirOp(op) => op.id,
            sheaf_core::timeline::PlannedRecord::Compact(_)
            | sheaf_core::timeline::PlannedRecord::Regenesis(_) => u64::MAX,
        })
        .collect();
    let mut sorted = record_ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(record_ids, sorted, "{record_ids:?}");
    record_ids.clear();

    for (path, drift, base_bytes) in [
        ("d/a.txt", b"a drift\n".as_slice(), b"a1\n".as_slice()),
        ("d/b.txt", b"b drift\n".as_slice(), b"b1\n".as_slice()),
    ] {
        let step = planned
            .plan
            .writes
            .iter()
            .find(|step| step.path == p(path))
            .expect("a write step");
        assert_eq!(
            step.expect.as_ref().map(|image| image.blob),
            Some(hash_bytes(drift))
        );
        assert_eq!(
            step.write.as_ref().map(|image| image.blob),
            Some(hash_bytes(base_bytes))
        );
    }
    world.commit(planned);
    assert_eq!(world.disk("d/a.txt"), Some(b"a1\n".to_vec()));
    assert_eq!(world.disk("d/b.txt"), Some(b"b1\n".to_vec()));
}

#[test]
fn observe_error_propagates_instead_of_implying_absence() {
    let mut world = World::new();
    world.capture("a.txt", b"one\n");
    let second = world.capture("a.txt", b"one two\n");
    let ctx = world.ctx().with_observer(&FailingObserver);
    let err = world
        .tl
        .plan_undo(0, &Target::sheets([second.sheets[0].id]), &ctx)
        .unwrap_err();
    assert!(matches!(err, PlanError::Observe(ObserveError { .. })), "{err:?}");
}
