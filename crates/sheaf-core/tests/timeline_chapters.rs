//! §5.1 Chapters: scopes and spans, actor filtering, `--all-actors`, and
//! OpGroup targets. Also covers the target-resolution error paths.

use sheaf_core::blob::MemBlobs;
use sheaf_core::chapter::{ActorScope, Chapter, SessionKey};
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::{ActorId, Lsn, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::timeline::{PlanCtx, PlanError, Planned, Target, Timeline, TimelineError};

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

    fn capture_as(&mut self, actor: ActorId, bytes: &[u8]) -> SheetId {
        let planned = self
            .tl
            .plan_capture(
                0,
                &p("f.txt"),
                bytes,
                false,
                MODE,
                actor,
                None,
                None,
                &self.ctx(),
            )
            .expect("capture plans");
        let id = planned.sheets[0].id;
        self.commit(planned);
        id
    }

    fn chapter(&mut self, id: u64, label: &str, scope: ActorScope, lsn: Lsn) {
        self.tl
            .apply_chapter(Chapter {
                id,
                view_id: 0,
                label: label.to_string(),
                scope,
                lsn,
                pinned: false,
            })
            .expect("chapter applies");
    }
}

/// Four sequential sheets by three actors, with three chapters delimiting
/// them. Returns the World and the sheet ids in commit order.
fn staged_history() -> (World, Vec<SheetId>) {
    let mut world = World::new();
    let s1 = world.capture_as(1, b"l1\n");
    let s2 = world.capture_as(2, b"l1\nl2\n");
    // Chapter A (Actor 1) starts here; the next overlapping chapter is B.
    world.chapter(1, "a", ActorScope::Actor(1), s2);
    let s3 = world.capture_as(1, b"l1\nl2\nl3\n");
    // Chapter C does not overlap A's Actor(1) scope.
    world.chapter(3, "c", ActorScope::Actor(3), s3);
    // Chapter D is session-scoped and maps to actor 1.
    world
        .tl
        .register_session(SessionKey("sess-1".to_string()), 1);
    world.chapter(4, "d", ActorScope::Session(SessionKey("sess-1".into())), s3);
    let s4 = world.capture_as(3, b"l1\nl2\nl3\nl4\n");
    world.chapter(2, "b", ActorScope::All, s4);
    (world, vec![s1, s2, s3, s4])
}

#[test]
fn chapter_span_filters_by_actor_scope() {
    let (world, sheets) = staged_history();
    let s2 = sheets[1];
    let s3 = sheets[2];

    // A spans [s2, s4) and only actor 1's Sheets qualify.
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "a".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("chapter undo plans");
    assert_eq!(planned.plan.files.len(), 1);
    assert_eq!(planned.plan.files[0].off, vec![s3], "only actor 1's Sheet");

    // `--all-actors` widens the scope to every actor in the span.
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "a".into(),
                all_actors: true,
            },
            &world.ctx(),
        )
        .expect("widened chapter undo plans");
    assert_eq!(planned.plan.files[0].off, vec![s2, s3]);

    // A session-scoped chapter resolves through the session→actor registry.
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "d".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("session chapter undo plans");
    assert_eq!(planned.plan.files[0].off, vec![s3]);
}

#[test]
fn chapter_span_ends_at_the_next_overlapping_scope() {
    let (world, sheets) = staged_history();
    // B is `All`, so its span runs to the end and includes the last Sheet.
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "b".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("chapter B plans");
    assert_eq!(planned.plan.files[0].off, vec![sheets[3]]);

    // C (Actor 3) starts at s3, so its span is [s3, s4) and actor 3 has no
    // Sheets there; the undo is empty.
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "c".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("chapter C plans");
    assert!(planned.is_empty(), "{planned:?}");

    // Every chapter's `lsn` is a real Sheet id here, so a rewind to C's lsn
    // reproduces the state just before the last capture.
    let rewind = world
        .tl
        .plan_rewind(0, sheets[2], &world.ctx())
        .expect("rewind to a chapter lsn");
    assert_eq!(rewind.plan.files[0].off, vec![sheets[3]]);
    assert_eq!(
        world.tl.mask_at(0, 1, sheets[2]).unwrap(),
        [sheets[0], sheets[1], sheets[2]]
            .into_iter()
            .collect::<Mask>()
    );
}

#[test]
fn chapter_target_errors() {
    let (world, sheets) = staged_history();
    let err = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "missing".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::UnknownChapterLabel { .. })
    ));

    let err = world
        .tl
        .plan_undo(
            0,
            &Target::ChapterId {
                id: 999,
                all_actors: false,
            },
            &world.ctx(),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::UnknownChapter(999))
    ));

    // A chapter belongs to view 0; undoing it from view 1 is a mismatch.
    let lsn = world.next_lsn;
    let mut tl = world.tl.clone();
    tl.apply_view_spawn(1, 0, lsn).unwrap();
    let err = tl
        .plan_undo(
            1,
            &Target::ChapterId {
                id: 1,
                all_actors: false,
            },
            &PlanCtx::new(lsn + 1),
        )
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::ChapterViewMismatch { .. })
    ));
    let _ = sheets;
}

#[test]
fn unknown_sheet_and_dirop_targets_are_rejected() {
    let world = World::new();
    let err = world
        .tl
        .plan_undo(0, &Target::sheets([404]), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::UnknownSheet(404))
    ));
    let err = world
        .tl
        .plan_redo(0, &Target::dirops([404]), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::UnknownDirOp(404))
    ));
}

#[test]
fn op_group_target_toggles_the_groups_sheets() {
    let mut world = World::new();
    world.capture_as(1, b"base\n");
    let file = world.tl.path_state(0).unwrap().owner(&p("f.txt")).unwrap();
    let current = world.tl.mask(0, file).unwrap();
    let projection = world
        .tl
        .project(0, file, &world.blobs)
        .unwrap()
        .unwrap()
        .bytes;
    let id = world.next_lsn + 1;
    // Replay one grouped Sheet: append "x" at the end.
    let sheet = Sheet {
        id,
        file_id: file,
        parents: current.clone(),
        actor: 1,
        op_group: Some(7),
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::TextOps(vec![PosOp::Insert {
            byte_pos: projection.len(),
            bytes: b"x".to_vec(),
        }]),
    };
    world.tl.apply_sheet(sheet, &world.blobs).unwrap();
    let txn = world.next_lsn;
    world.next_lsn += 2;
    world
        .tl
        .apply_mask_transition(0, file, &[id], &[], txn)
        .unwrap();
    assert_eq!(
        world
            .tl
            .project(0, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"base\nx"
    );

    let planned = world
        .tl
        .plan_undo(0, &Target::OpGroup(7), &world.ctx())
        .expect("group undo plans");
    assert_eq!(planned.plan.files[0].off, vec![id]);
    world.commit(planned);
    assert_eq!(
        world
            .tl
            .project(0, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"base\n"
    );

    let planned = world
        .tl
        .plan_redo(0, &Target::OpGroup(7), &world.ctx())
        .expect("group redo plans");
    assert_eq!(planned.plan.files[0].on, vec![id]);
    world.commit(planned);
    assert_eq!(
        world
            .tl
            .project(0, file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"base\nx"
    );

    let err = world
        .tl
        .plan_undo(0, &Target::OpGroup(99), &world.ctx())
        .unwrap_err();
    assert!(matches!(
        err,
        PlanError::Timeline(TimelineError::UnknownOpGroup(99))
    ));
}

#[test]
fn duplicate_chapter_labels_resolve_to_the_latest() {
    let mut world = World::new();
    let first = world.capture_as(1, b"one\n");
    world.chapter(1, "same", ActorScope::All, first);
    let second = world.capture_as(1, b"one\ntwo\n");
    world.chapter(2, "same", ActorScope::All, second);
    let third = world.capture_as(1, b"one\ntwo\nthree\n");
    world.chapter(3, "next", ActorScope::All, third);
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "same".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("latest chapter wins");
    // Chapter 2 spans [second, next) and contains only the second Sheet.
    assert_eq!(planned.plan.files[0].off, vec![second]);
}

#[test]
fn session_scopes_overlap_only_with_the_same_session() {
    let mut world = World::new();
    let first = world.capture_as(1, b"l1\n");
    world.tl.register_session(SessionKey("s-1".to_string()), 1);
    world.chapter(
        1,
        "x",
        ActorScope::Session(SessionKey("s-1".to_string())),
        first,
    );
    let second = world.capture_as(1, b"l1\nl2\n");
    world.chapter(
        2,
        "y",
        ActorScope::Session(SessionKey("s-1".to_string())),
        second,
    );
    let planned = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "x".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("session chapter plans");
    assert_eq!(planned.plan.files[0].off, vec![first]);
}
