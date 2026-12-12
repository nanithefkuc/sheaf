//! §3.7 identity rule 3: path reuse keeps the FileId. `plan_capture_reusing`
//! revives an unlinked FileId at a path within `identity.reuse_window_ms`:
//! the file's history continues from its current view mask, a `Link` DirOp
//! is always emitted (link-only when the bytes equal the projection), the
//! FileId counter is untouched, and any invalid revival is a typed error —
//! never a silent fallback to a fresh FileId.

use sheaf_core::blob::MemBlobs;
use sheaf_core::dirop::{DirOpKind, RelPath};
use sheaf_core::ids::{ActorId, Lsn};
use sheaf_core::timeline::{
    DEFAULT_FILE_MODE, PlanCtx, Planned, Target, Timeline, TimelineError,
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
        PlanCtx::new(self.next_lsn).with_actor(self.actor).with_blobs(&self.blobs)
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

    fn unlink(&mut self, path: &str) -> Planned {
        let planned = self
            .tl
            .plan_unlink(0, &p(path), &self.ctx())
            .expect("unlink plans");
        self.commit(planned)
    }

    fn revive(&mut self, path: &str, file: u64, bytes: &[u8]) -> Planned {
        let planned = self
            .tl
            .plan_capture_reusing(
                0,
                &p(path),
                file,
                bytes,
                false,
                DEFAULT_FILE_MODE,
                self.actor,
                None,
                None,
                &self.ctx(),
            )
            .expect("revival plans");
        self.commit(planned)
    }

    fn file_of(&self, path: &str) -> u64 {
        self.tl.path_state(0).unwrap().owner(&p(path)).unwrap()
    }

    fn bytes(&self, path: &str) -> Option<Vec<u8>> {
        let file = self.tl.path_state(0).unwrap().owner(&p(path))?;
        self.tl
            .project(0, file, &self.blobs)
            .unwrap()
            .map(|resolved| resolved.bytes)
    }
}

#[test]
fn revive_keeps_file_id_and_history() {
    let mut world = World::new();
    world.capture("a.txt", b"v1\n");
    world.capture("a.txt", b"v2\n");
    let file = world.file_of("a.txt");
    let counter_before = world.tl.last_file_id();
    let before: Vec<u64> = world.tl.file_dag(file).unwrap().iter().map(|sheet| sheet.id).collect();
    assert_eq!(before.len(), 2, "two Sheets before the unlink");

    // The Unlink commits: the path leaves the PathMap, the mask stays.
    world.unlink("a.txt");
    assert!(
        world.tl.path_state(0).unwrap().owner(&p("a.txt")).is_none(),
        "the path is untracked after the unlink"
    );
    let mask_at_unlink = world.tl.mask(0, file).expect("view exists");
    assert!(
        !mask_at_unlink.is_empty(),
        "the file's history mask survives the unlink"
    );

    // Revival within the window keeps the FileId and continues the history.
    world.revive("a.txt", file, b"v3\n");
    assert_eq!(world.file_of("a.txt"), file, "revival keeps the FileId");
    assert_eq!(world.bytes("a.txt").as_deref(), Some(&b"v3\n"[..]));
    assert_eq!(
        world.tl.last_file_id(),
        counter_before,
        "the FileId counter is untouched"
    );

    // History continues: the earlier Sheets are still in the file's DAG and
    // the new Sheet chains onto the pre-unlink mask.
    let dag = world.tl.file_dag(file).expect("file exists");
    for id in &before {
        assert!(dag.contains(*id), "Sheet {id} must survive the revival");
    }
    let new_sheet = dag
        .iter()
        .find(|sheet| !before.contains(&sheet.id))
        .expect("the revival Sheet");
    assert_eq!(
        new_sheet.parents, mask_at_unlink,
        "the revival diffs against the pre-unlink projection"
    );

    // Undo of the revival Sheet reverts to the pre-unlink content, and the
    // path stays tracked (its Link survives the toggle).
    let undo = world
        .tl
        .plan_undo(0, &Target::Sheets(vec![new_sheet.id]), &world.ctx())
        .expect("undo plans");
    world.commit(undo);
    assert_eq!(
        world.bytes("a.txt").as_deref(),
        Some(&b"v2\n"[..]),
        "undo of the revival reverts to the pre-unlink content"
    );
    assert_eq!(world.file_of("a.txt"), file, "the path stays tracked");
}

#[test]
fn equal_bytes_revival_is_link_only() {
    let mut world = World::new();
    world.capture("a.txt", b"same\n");
    let file = world.file_of("a.txt");
    world.unlink("a.txt");

    // Bytes equal the projection: the plan is link-only, never empty.
    let planned = world
        .tl
        .plan_capture_reusing(
            0,
            &p("a.txt"),
            file,
            b"same\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect("link-only revival plans");
    assert!(!planned.is_empty(), "a link-only plan is not empty");
    assert!(planned.sheets.is_empty(), "equal bytes emit no Sheet");
    assert!(planned.plan.writes.is_empty(), "no worktree write is planned");
    assert_eq!(planned.dirops.len(), 1, "exactly one DirOp");
    match &planned.dirops[0].kind {
        DirOpKind::Link { path, .. } => assert_eq!(path, &p("a.txt")),
        other => panic!("expected a Link DirOp, got {other:?}"),
    }
    world.commit(planned);
    assert_eq!(world.file_of("a.txt"), file, "revival keeps the FileId");
    assert_eq!(world.bytes("a.txt").as_deref(), Some(&b"same\n"[..]));

    // Undo of the revival transaction (its Link DirOp) takes the path out
    // again: the DirOp chain is causal both ways.
    let link_op = world
        .tl
        .dir_log()
        .ops_for(file)
        .last()
        .expect("the revival Link exists")
        .id;
    let undo = world
        .tl
        .plan_undo(0, &Target::dirops(vec![link_op]), &world.ctx())
        .expect("undo plans");
    world.commit(undo);
    assert!(
        world.tl.path_state(0).unwrap().owner(&p("a.txt")).is_none(),
        "undoing the revival Link untracks the path again"
    );
}

#[test]
fn revival_validation_is_typed_errors() {
    let mut world = World::new();
    world.capture("a.txt", b"a\n");
    world.capture("b.txt", b"b\n");
    world.capture("d.txt", b"d\n");
    let file_a = world.file_of("a.txt");
    let file_d = world.file_of("d.txt");
    world.unlink("d.txt");

    // A FileId with a live PathMap entry cannot be revived.
    let err = world
        .tl
        .plan_capture_reusing(
            0,
            &p("c.txt"),
            file_a,
            b"c\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect_err("a live FileId refuses revival");
    assert!(
        matches!(
            err,
            sheaf_core::timeline::PlanError::Timeline(TimelineError::PathReuseRefused {
                file,
                ..
            }) if file == file_a
        ),
        "unexpected error: {err:?}"
    );

    // An unknown FileId is refused as such.
    let err = world
        .tl
        .plan_capture_reusing(
            0,
            &p("c.txt"),
            9999,
            b"c\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect_err("an unknown FileId refuses revival");
    assert!(
        matches!(
            err,
            sheaf_core::timeline::PlanError::Timeline(TimelineError::UnknownFile(9999))
        ),
        "unexpected error: {err:?}"
    );

    // A tracked destination path refuses revival even for a valid, currently
    // unlive FileId (the path is occupied; never a silent overwrite).
    let err = world
        .tl
        .plan_capture_reusing(
            0,
            &p("a.txt"),
            file_d,
            b"z\n",
            false,
            DEFAULT_FILE_MODE,
            world.actor,
            None,
            None,
            &world.ctx(),
        )
        .expect_err("a tracked path refuses revival");
    assert!(
        matches!(
            err,
            sheaf_core::timeline::PlanError::Timeline(TimelineError::PathReuseRefused { .. })
        ),
        "unexpected error: {err:?}"
    );

    // Nothing was committed by any refusal: state is exactly as before.
    assert_eq!(world.file_of("a.txt"), file_a);
    assert_eq!(world.bytes("a.txt").as_deref(), Some(&b"a\n"[..]));
    assert!(world.tl.path_state(0).unwrap().owner(&p("c.txt")).is_none());
}