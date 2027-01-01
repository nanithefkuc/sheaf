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

/// Four sequential sheets by three actors, with chapters delimiting them
/// under `(start, end]` span semantics. Returns the World and the sheet ids
/// in commit order.
fn staged_history() -> (World, Vec<SheetId>) {
    let mut world = World::new();
    let s1 = world.capture_as(1, b"l1\n");
    // Chapter A (Actor 1) starts after s1; the next overlapping chapter is B.
    let after_s1 = world.tl.last_lsn();
    world.chapter(1, "a", ActorScope::Actor(1), after_s1);
    let s2 = world.capture_as(2, b"l1\nl2\n");
    // Chapter C does not overlap A's Actor(1) scope.
    world.chapter(3, "c", ActorScope::Actor(3), s2);
    // Chapter D is session-scoped and maps to actor 1.
    world
        .tl
        .register_session(SessionKey("sess-1".to_string()), 1);
    world.chapter(4, "d", ActorScope::Session(SessionKey("sess-1".into())), s2);
    let s3 = world.capture_as(1, b"l1\nl2\nl3\n");
    world.chapter(2, "b", ActorScope::All, s3);
    let s4 = world.capture_as(3, b"l1\nl2\nl3\nl4\n");
    (world, vec![s1, s2, s3, s4])
}

#[test]
fn chapter_span_filters_by_actor_scope() {
    let (world, sheets) = staged_history();
    let s2 = sheets[1];
    let s3 = sheets[2];

    // A spans (after_s1, s3] and only actor 1's Sheets qualify.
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

    // C (Actor 3) spans (s2, s3] and actor 3 has no Sheets there; the undo is empty.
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
    let _first = world.capture_as(1, b"one\n");
    let after_first = world.tl.last_lsn();
    world.chapter(1, "same", ActorScope::All, 0);
    world.chapter(2, "same", ActorScope::All, after_first);
    let second = world.capture_as(1, b"one\ntwo\n");
    world.chapter(3, "next", ActorScope::All, second);
    let _third = world.capture_as(1, b"one\ntwo\nthree\n");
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
    // Chapter 2 spans (after_first, second] and contains only the second Sheet.
    assert_eq!(planned.plan.files[0].off, vec![second]);
}

#[test]
fn session_scopes_overlap_only_with_the_same_session() {
    let mut world = World::new();
    let _base = world.capture_as(1, b"l0\n");
    let after_base = world.tl.last_lsn();
    world.tl.register_session(SessionKey("s-1".to_string()), 1);
    world.chapter(
        1,
        "x",
        ActorScope::Session(SessionKey("s-1".to_string())),
        after_base,
    );
    let first = world.capture_as(1, b"l0\nl1\n");
    world.chapter(
        2,
        "y",
        ActorScope::Session(SessionKey("s-1".to_string())),
        first,
    );
    let _second = world.capture_as(1, b"l0\nl1\nl2\n");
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

#[test]
fn consecutive_at_lsn_chapters_follow_left_open_right_closed_spans() {
    let mut world = World::new();
    let _base = world.capture_as(1, b"l0\n");
    let s1 = world.capture_as(1, b"l0\nl1\n");
    let s2 = world.capture_as(1, b"l0\nl1\nl2\n");
    let s3 = world.capture_as(1, b"l0\nl1\nl2\nl3\n");

    // Stamp C1 at s1 and C2 at s2 (`--at-lsn`):
    // C1 spans (s1, s2] -> contains s2 only (s1 is in neither).
    // C2 spans (s2, MAX] -> contains s3 only.
    world.chapter(10, "c1", ActorScope::All, s1);
    world.chapter(11, "c2", ActorScope::All, s2);
    // `apply_chapter` must advance `last_lsn` to cover `chapter.id` as well.
    assert!(world.tl.last_lsn() >= 11);

    let undo_c1 = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "c1".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("c1 undo plans");
    assert_eq!(undo_c1.plan.files[0].off, vec![s2]);

    let undo_c2 = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "c2".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("c2 undo plans");
    assert_eq!(undo_c2.plan.files[0].off, vec![s3]);
}

#[test]
fn undo_and_redo_chapter_toggles_created_deleted_and_renamed_files() {
    use sheaf_core::metadata::{AnnotationRecord, AnnotationTarget};
    use std::collections::BTreeMap;

    // 1. Newly created file (actor-scoped Chapter + unattributed Link fallback).
    let mut world = World::new();
    world.capture_as(1, b"seed\n");
    let actor1 = world.tl.intern_actor("agent/one");
    let actor2 = world.tl.intern_actor("agent/two");
    let start_lsn = world.tl.last_lsn();
    world.chapter(1, "create", ActorScope::Actor(actor1), start_lsn);

    let created_plan = world
        .tl
        .plan_capture(
            0,
            &p("created.txt"),
            b"new file\n",
            false,
            MODE,
            actor1,
            None,
            None,
            &world.ctx(),
        )
        .expect("create plans");
    let created_sheet = created_plan.sheets[0].id;
    let created_link = created_plan.dirops[0].id;
    world.commit(created_plan);
    assert_eq!(world.tl.dir_op_actor(created_link), Some(actor1));

    let other_plan = world
        .tl
        .plan_capture(
            0,
            &p("other.txt"),
            b"other actor\n",
            false,
            MODE,
            actor2,
            None,
            None,
            &world.ctx(),
        )
        .expect("other actor create plans");
    world.commit(other_plan);

    let undo_create = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "create".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("undo created file must not hit EmptyMaskLive");
    assert_eq!(undo_create.plan.files[0].off, vec![created_sheet]);
    assert_eq!(undo_create.plan.dir.off, vec![created_link]);
    world.commit(undo_create);
    let created_file = world.tl.sheet_file(created_sheet).unwrap();
    assert!(world.tl.path_state(0).unwrap().path_of(created_file).is_none());
    assert!(world.tl.mask(0, created_file).unwrap().is_empty());
    assert!(world.tl.path_state(0).unwrap().owner(&p("other.txt")).is_some());

    let redo_create = world
        .tl
        .plan_redo(
            0,
            &Target::Chapter {
                label: "create".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("redo created file plans");
    assert_eq!(redo_create.plan.files[0].on, vec![created_sheet]);
    assert_eq!(redo_create.plan.dir.on, vec![created_link]);
    world.commit(redo_create);
    assert_eq!(
        world.tl.path_state(0).unwrap().path_of(created_file),
        Some(&p("created.txt"))
    );
    assert_eq!(
        world
            .tl
            .project(0, created_file, &world.blobs)
            .unwrap()
            .unwrap()
            .bytes,
        b"new file\n"
    );

    // 2. Deleted file (actor-scoped via AnnotationTarget::DirOps `"actor"`).
    let del_start = world.tl.last_lsn();
    world.chapter(2, "delete", ActorScope::Actor(actor1), del_start);
    let unlink = world
        .tl
        .plan_unlink(0, &p("created.txt"), &world.ctx())
        .expect("unlink plans");
    let unlink_id = unlink.dirops[0].id;
    world.commit(unlink);
    let mut del_meta = BTreeMap::new();
    del_meta.insert("actor".to_string(), "agent/one".to_string());
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::DirOps([unlink_id].into_iter().collect()),
        external_ref: None,
        metadata: del_meta,
    });
    assert!(world.tl.path_state(0).unwrap().path_of(created_file).is_none());

    let undo_del = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "delete".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("undo delete plans");
    assert_eq!(undo_del.plan.dir.off, vec![unlink_id]);
    world.commit(undo_del);
    assert_eq!(
        world.tl.path_state(0).unwrap().path_of(created_file),
        Some(&p("created.txt"))
    );

    let redo_del = world
        .tl
        .plan_redo(
            0,
            &Target::Chapter {
                label: "delete".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("redo delete plans");
    assert_eq!(redo_del.plan.dir.on, vec![unlink_id]);
    world.commit(redo_del);
    assert!(world.tl.path_state(0).unwrap().path_of(created_file).is_none());

    // 3. Renamed file (actor-scoped via AnnotationTarget::DirOps `"actor_id"`).
    let mv_start = world.tl.last_lsn();
    world.chapter(3, "rename", ActorScope::Actor(actor1), mv_start);
    let mv = world
        .tl
        .plan_move(0, &p("other.txt"), &p("renamed.txt"), &world.ctx())
        .expect("move plans");
    let mv_id = mv.dirops[0].id;
    world.commit(mv);
    let other_file = world.tl.path_state(0).unwrap().owner(&p("renamed.txt")).unwrap();
    let mut mv_meta = BTreeMap::new();
    mv_meta.insert("actor_id".to_string(), actor1.to_string());
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::DirOps([mv_id].into_iter().collect()),
        external_ref: None,
        metadata: mv_meta,
    });

    let undo_mv = world
        .tl
        .plan_undo(
            0,
            &Target::Chapter {
                label: "rename".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("undo rename plans");
    assert_eq!(undo_mv.plan.dir.off, vec![mv_id]);
    world.commit(undo_mv);
    assert_eq!(
        world.tl.path_state(0).unwrap().path_of(other_file),
        Some(&p("other.txt"))
    );

    let redo_mv = world
        .tl
        .plan_redo(
            0,
            &Target::Chapter {
                label: "rename".into(),
                all_actors: false,
            },
            &world.ctx(),
        )
        .expect("redo rename plans");
    assert_eq!(redo_mv.plan.dir.on, vec![mv_id]);
    world.commit(redo_mv);
    assert_eq!(
        world.tl.path_state(0).unwrap().path_of(other_file),
        Some(&p("renamed.txt"))
    );
}

#[test]
fn annotations_index_metadata_external_refs_and_unattributed_creation_link() {
    use sheaf_core::metadata::{AnnotationRecord, AnnotationTarget};
    use std::collections::BTreeMap;

    let mut world = World::new();
    let first_planned = world
        .tl
        .plan_capture(0, &p("f.txt"), b"base\n", false, MODE, 1, None, None, &world.ctx())
        .unwrap();
    let first = world.commit(first_planned);
    let first_link = first.dirops[0].id;

    // Replay into a fresh timeline WITHOUT commit_planned (so `dir_op_actors`
    // has no entry for `first_link`): creation-link fallback still lets an
    // actor-scoped Chapter undo & redo the newly created file cleanly.
    let mut replayed = Timeline::new();
    replayed.apply_sheet(first.sheets[0].clone(), &world.blobs).unwrap();
    replayed.apply_dir_op(first.dirops[0].clone()).unwrap();
    let file = first.sheets[0].file_id;
    replayed
        .apply_mask_transition(0, file, &[first.sheets[0].id], &[], first.plan.id)
        .unwrap();
    replayed
        .apply_dir_mask_transition(0, &[first_link], &[], first.plan.id)
        .unwrap();
    replayed
        .apply_chapter(Chapter {
            id: 1,
            view_id: 0,
            label: "c0".into(),
            scope: ActorScope::Actor(1),
            lsn: 0,
            pinned: false,
        })
        .unwrap();
    let undo_replayed = replayed
        .plan_undo(
            0,
            &Target::Chapter {
                label: "c0".into(),
                all_actors: false,
            },
            &PlanCtx::new(10).with_blobs(&world.blobs),
        )
        .expect("unattributed creation link is still included on undo");
    assert_eq!(undo_replayed.plan.dir.off, vec![first_link]);

    // Verify all AnnotationTarget variants, prefix lookups, and merging.
    let mut meta1 = BTreeMap::new();
    meta1.insert("k1".to_string(), "v1".to_string());
    meta1.insert("shared".to_string(), "old".to_string());
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::Chapter(1),
        external_ref: Some("gh:org/repo#1".to_string()),
        metadata: meta1,
    });
    let mut meta2 = BTreeMap::new();
    meta2.insert("shared".to_string(), "new".to_string());
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::Chapter(1),
        external_ref: Some("gh:org/repo#10".to_string()),
        metadata: meta2,
    });
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::OpGroup(7),
        external_ref: Some("gh:org/repo#2".to_string()),
        metadata: BTreeMap::new(),
    });
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::Sheets([first.sheets[0].id].into_iter().collect()),
        external_ref: Some("jira:PROJ-5".to_string()),
        metadata: BTreeMap::from([("note".to_string(), "sheet".to_string())]),
    });
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::View(0),
        external_ref: None,
        metadata: BTreeMap::from([("owner".to_string(), "main".to_string())]),
    });
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::Branch("b1".to_string()),
        external_ref: None,
        metadata: BTreeMap::from([("tag".to_string(), "v1".to_string())]),
    });
    world.tl.apply_annotation(AnnotationRecord {
        target: AnnotationTarget::CommitFrame(first.plan.id),
        external_ref: Some("git:abc123".to_string()),
        metadata: BTreeMap::new(),
    });

    assert_eq!(world.tl.annotations().len(), 7);
    let ch_info = world.tl.chapter_annotation(1).unwrap();
    assert_eq!(ch_info.external_ref.as_deref(), Some("gh:org/repo#10"));
    assert_eq!(ch_info.metadata.get("k1").map(String::as_str), Some("v1"));
    assert_eq!(ch_info.metadata.get("shared").map(String::as_str), Some("new"));
    assert!(world.tl.op_group_annotation(7).is_some());
    assert_eq!(
        world
            .tl
            .sheet_annotation(first.sheets[0].id)
            .unwrap()
            .metadata
            .get("note")
            .map(String::as_str),
        Some("sheet")
    );
    assert_eq!(
        world
            .tl
            .view_annotation(0)
            .unwrap()
            .metadata
            .get("owner")
            .map(String::as_str),
        Some("main")
    );
    assert_eq!(
        world
            .tl
            .branch_annotation("b1")
            .unwrap()
            .metadata
            .get("tag")
            .map(String::as_str),
        Some("v1")
    );
    assert_eq!(
        world
            .tl
            .commit_frame_annotation(first.plan.id)
            .unwrap()
            .external_ref
            .as_deref(),
        Some("git:abc123")
    );

    let gh_targets = world.tl.targets_for_external_ref_prefix("gh:org/repo#");
    assert_eq!(
        gh_targets,
        vec![
            &AnnotationTarget::Chapter(1),
            &AnnotationTarget::OpGroup(7),
        ]
    );
}
