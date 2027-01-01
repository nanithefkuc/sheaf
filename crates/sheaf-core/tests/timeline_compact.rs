//! Compaction and re-genesis: planning, record replay, validation, and
//! replay equivalence (design §3.8.1, §3.8.3, §6.1).

use sheaf_core::blob::MemBlobs;
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::{FileId, Lsn};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::SheetPayload;
use sheaf_core::timeline::{PlanCtx, PlanError, Planned, PlannedRecord, Timeline, TimelineError};
use sheaf_core::txn::TxnKind;

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

const MODE: u32 = 0o644;

#[derive(Clone)]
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

    fn capture(&mut self, bytes: &[u8]) -> Planned {
        let planned = self
            .tl
            .plan_capture(
                0,
                &p("f.txt"),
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

    fn file(&self) -> FileId {
        self.tl
            .path_state(0)
            .unwrap()
            .owner(&p("f.txt"))
            .expect("the file is live")
    }

    fn bytes(&self) -> Vec<u8> {
        self.tl
            .project(0, self.file(), &self.blobs)
            .unwrap()
            .expect("the file has content")
            .bytes
    }

    fn mask(&self) -> Mask {
        self.tl.mask(0, self.file()).unwrap()
    }
}

/// Replay a plan exactly as the store's WAL replay does, including compact
/// and re-genesis records.
fn replay_into(tl: &mut Timeline, planned: &Planned, blobs: &mut MemBlobs) -> MemBlobs {
    for (_, bytes) in &planned.blobs {
        blobs.put(bytes);
    }
    for record in planned.records() {
        match record {
            PlannedRecord::Sheet(sheet) => {
                tl.apply_sheet(sheet.clone(), blobs).expect("sheet replays")
            }
            PlannedRecord::DirOp(op) => tl.apply_dir_op(op.clone()).expect("dirop replays"),
            PlannedRecord::Compact(compact) => tl
                .apply_compact(compact.file, &compact.members, &compact.result, blobs)
                .expect("compact replays"),
            PlannedRecord::Regenesis(regenesis) => tl
                .apply_regenesis(
                    regenesis.file,
                    &regenesis.horizon,
                    &regenesis.base,
                    &regenesis.dropped,
                    regenesis.base_mode,
                    blobs,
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
    blobs.clone()
}

fn text_with_line(index: usize, value: &str) -> Vec<u8> {
    let mut out = String::new();
    for line in 0..32 {
        if line == index {
            out.push_str(value);
        } else {
            out.push_str(&format!("line{line:02}"));
        }
        out.push('\n');
    }
    out.into_bytes()
}

/// A base plus two sequential text edits on different lines.
fn edited_world() -> (World, Planned, Planned) {
    let mut world = World::new();
    let base = text_with_line(usize::MAX, "");
    world.capture(&base);
    let first = world.capture(&text_with_line(4, "first change"));
    let second = world.capture(&text_with_line(20, "second change"));
    assert!(matches!(first.sheets[0].payload, SheetPayload::TextOps(_)));
    assert!(matches!(second.sheets[0].payload, SheetPayload::TextOps(_)));
    (world, first, second)
}

#[test]
fn compacted_record_replays_to_the_same_timeline() {
    let (mut world, first, second) = edited_world();
    let file = world.file();
    let members: Mask = [first.sheets[0].id, second.sheets[0].id]
        .into_iter()
        .collect();
    let planned = world
        .tl
        .plan_compact(file, &members, &world.ctx())
        .expect("the sequential run compacts");
    assert_eq!(planned.plan.kind, TxnKind::Compact);
    assert!(planned.plan.writes.is_empty(), "{planned:?}");
    assert!(planned.sheets.is_empty());
    let compact = planned.compact.clone().expect("a Compact record");
    assert_eq!(compact.members, members);
    assert_eq!(compact.result.id, second.sheets[0].id);

    let before = world.bytes();
    let mut replayed = world.tl.clone();
    let mut replay_blobs = world.blobs.clone();
    replay_into(&mut replayed, &planned, &mut replay_blobs);
    world.commit(planned);

    assert_eq!(world.bytes(), before, "the projection is unchanged");
    // The run is one Sheet now; earlier members are gone.
    let dag = world.tl.file_dag(file).expect("the DAG remains");
    assert!(dag.contains(second.sheets[0].id));
    assert!(!dag.contains(first.sheets[0].id));
    // Every live mask was rewritten through the alias table.
    assert_eq!(world.mask().len(), 2, "base + S*");
    assert!(world.mask().contains(second.sheets[0].id));

    assert_eq!(
        replayed.masks(0).unwrap(),
        world.tl.masks(0).unwrap(),
        "replayed masks match"
    );
    assert_eq!(
        replayed.file_dag(file).unwrap().ids().collect::<Vec<_>>(),
        world.tl.file_dag(file).unwrap().ids().collect::<Vec<_>>(),
        "replayed DAG matches"
    );
    assert_eq!(
        replayed
            .project(0, file, &replay_blobs)
            .unwrap()
            .map(|resolved| resolved.bytes),
        Some(before)
    );
}

#[test]
fn compact_result_mismatch_leaves_the_timeline_unchanged() {
    let (mut world, first, second) = edited_world();
    let file = world.file();
    let members: Mask = [first.sheets[0].id, second.sheets[0].id]
        .into_iter()
        .collect();
    let planned = world
        .tl
        .plan_compact(file, &members, &world.ctx())
        .expect("the run compacts");
    let mut wrong = planned.compact.clone().unwrap().result;
    wrong.actor += 1;
    let masks = world.tl.masks(0).unwrap().clone();
    let ids: Mask = world.tl.file_dag(file).unwrap().ids().collect();
    let err = world
        .tl
        .apply_compact(file, &members, &wrong, &world.blobs)
        .expect_err("a mismatched result is rejected");
    assert!(matches!(err, TimelineError::CompactResultMismatch));
    assert_eq!(world.tl.masks(0).unwrap(), &masks);
    assert_eq!(
        world.tl.file_dag(file).unwrap().ids().collect::<Mask>(),
        ids
    );

    let err = world
        .tl
        .apply_compact(99, &members, &planned.compact.unwrap().result, &world.blobs)
        .expect_err("an unknown file is rejected");
    assert!(matches!(err, TimelineError::UnknownFile(99)));
}

#[test]
fn regenesis_record_replays_to_the_same_timeline() {
    let (mut world, _first, _second) = edited_world();
    let file = world.file();
    let before = world.bytes();
    let horizon_lsn = world.next_lsn + 100;
    let planned = world
        .tl
        .plan_regenesis(file, horizon_lsn, &world.ctx())
        .expect("everything is older than the horizon");
    assert_eq!(planned.plan.kind, TxnKind::Regenesis);
    assert!(planned.plan.writes.is_empty(), "{planned:?}");
    assert_eq!(planned.blobs.len(), 1, "the Whole base bytes are staged");
    let regenesis = planned.regenesis.clone().expect("a Regenesis record");
    match &regenesis.base.payload {
        SheetPayload::Whole { size, .. } => assert_eq!(*size, before.len() as u64),
        other => panic!("the base must be Whole, got {other:?}"),
    }

    let mut replayed = world.tl.clone();
    let mut replay_blobs = world.blobs.clone();
    replay_into(&mut replayed, &planned, &mut replay_blobs);
    world.commit(planned);

    assert_eq!(world.bytes(), before, "re-genesis preserves the projection");
    let dag = world.tl.file_dag(file).expect("the DAG remains");
    assert_eq!(
        dag.ids().collect::<Vec<_>>(),
        vec![regenesis.base.id],
        "the base is the only Sheet"
    );
    assert_eq!(
        world.mask(),
        [regenesis.base.id].into_iter().collect::<Mask>()
    );
    assert!(dag.contains(regenesis.base.id));

    assert_eq!(replayed.masks(0).unwrap(), world.tl.masks(0).unwrap());
    assert_eq!(
        replayed.file_dag(file).unwrap().ids().collect::<Vec<_>>(),
        world.tl.file_dag(file).unwrap().ids().collect::<Vec<_>>()
    );
    assert_eq!(
        replayed
            .project(0, file, &replay_blobs)
            .unwrap()
            .map(|resolved| resolved.bytes),
        Some(before)
    );
}

#[test]
fn regenesis_record_mismatch_leaves_the_timeline_unchanged() {
    let (mut world, _first, _second) = edited_world();
    let file = world.file();
    let horizon_lsn = world.next_lsn + 100;
    let planned = world
        .tl
        .plan_regenesis(file, horizon_lsn, &world.ctx())
        .expect("re-genesis plans");
    let record = planned.regenesis.clone().unwrap();
    let masks = world.tl.masks(0).unwrap().clone();
    let ids: Mask = world.tl.file_dag(file).unwrap().ids().collect();

    let err = world
        .tl
        .apply_regenesis(
            file,
            &record.horizon,
            &record.base,
            &record.dropped,
            Some(0o600),
            &world.blobs,
        )
        .expect_err("a mismatched base mode is rejected");
    assert!(matches!(err, TimelineError::RegenesisMismatch));
    assert_eq!(world.tl.masks(0).unwrap(), &masks);
    assert_eq!(
        world.tl.file_dag(file).unwrap().ids().collect::<Mask>(),
        ids
    );

    let err = world
        .tl
        .apply_regenesis(
            99,
            &record.horizon,
            &record.base,
            &record.dropped,
            record.base_mode,
            &world.blobs,
        )
        .expect_err("an unknown file is rejected");
    assert!(matches!(err, TimelineError::UnknownFile(99)));
}

#[test]
fn plan_compact_rejects_uncompactable_payloads_and_empty_sets() {
    let mut world = World::new();
    let meta = sheaf_core::sheet::Sheet {
        id: 2,
        file_id: 1,
        parents: Mask::new(),
        actor: 1,
        op_group: None,
        flags: sheaf_core::sheet::SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::Meta { mode: 0o755 },
    };
    world.tl.apply_sheet(meta, &world.blobs).unwrap();
    world.next_lsn = 3;
    let err = world
        .tl
        .plan_compact(1, &[2].into_iter().collect(), &world.ctx())
        .expect_err("a Meta sheet is not compactable");
    assert!(matches!(
        err,
        sheaf_core::timeline::PlanError::Compact(sheaf_core::compact::CompactError::Refused(_))
    ));
    let err = world
        .tl
        .plan_compact(1, &Mask::new(), &world.ctx())
        .expect_err("an empty set is refused");
    assert!(matches!(err, sheaf_core::timeline::PlanError::Compact(_)));
    let err = world
        .tl
        .plan_compact(99, &Mask::new(), &world.ctx())
        .expect_err("an unknown file is rejected");
    assert!(matches!(
        err,
        sheaf_core::timeline::PlanError::Timeline(TimelineError::UnknownFile(99))
    ));
}

#[test]
fn pinned_chapter_masks_are_retained_by_regenesis() {
    use sheaf_core::chapter::{ActorScope, Chapter};

    let mut world = World::new();
    let base = world.capture(&text_with_line(usize::MAX, ""));
    let base_id = base.sheets[0].id;
    let edit = world.capture(&text_with_line(4, "edit"));
    let edit_id = edit.sheets[0].id;
    let before = world.bytes();

    world
        .tl
        .apply_chapter(Chapter {
            id: 1,
            view_id: 0,
            label: "pin".to_owned(),
            scope: ActorScope::All,
            lsn: base.plan.id,
            pinned: true,
        })
        .expect("the chapter applies");
    let file = world.file();

    let planned = world
        .tl
        .plan_regenesis(file, world.next_lsn + 100, &world.ctx())
        .expect("re-genesis plans");
    let record = planned.regenesis.clone().expect("a Regenesis record");
    assert_eq!(
        record.horizon,
        [base_id].into_iter().collect::<Mask>(),
        "the pinned chapter's mask blocks the edit from the horizon"
    );
    world.commit(planned);
    assert_eq!(world.bytes(), before, "the projection is preserved");
    assert!(
        world.tl.file_dag(file).unwrap().contains(edit_id),
        "the surviving edit sheet is kept"
    );
}

/// §3.8.4: a historical mask naming only part of `R` is expired by the
/// compaction — never silently aliased. Resolving it returns
/// `ExpiredReference`, it leaves the exact-state index, and rewinding to
/// it is refused; a validated full mask resolves through the alias table.
#[test]
fn partial_historical_mask_is_expired_by_compaction() {
    let mut world = World::new();
    world.capture(&text_with_line(usize::MAX, ""));
    let first = world.capture(&text_with_line(4, "first"));
    let second = world.capture(&text_with_line(20, "second"));
    let file = world.file();
    let before = world.bytes();
    // The mask recorded by the first capture names `first` but not
    // `second`: partial with respect to R = {first, second}. Mask-history
    // entries are not §3.8.3 protected state masks, so it does not block
    // the compaction; the rewrite expires it (§3.8.4).
    let partial_lsn = first.plan.id;
    let full_lsn = second.plan.id;

    assert_eq!(world.tl.generation(file), 0);
    let members: Mask = [first.sheets[0].id, second.sheets[0].id]
        .into_iter()
        .collect();
    let planned = world
        .tl
        .plan_compact(file, &members, &world.ctx())
        .expect("the sequential run compacts");
    world.commit(planned);

    // The generation advanced with the Compact record.
    assert_eq!(world.tl.generation(file), 1);
    // The partial historical mask is expired at that generation.
    let err = world
        .tl
        .mask_at(0, file, partial_lsn)
        .expect_err("the partial reference is expired");
    assert!(
        matches!(
            err,
            TimelineError::ExpiredReference {
                file: f,
                generation: 1,
                ..
            } if f == file
        ),
        "{err:?}"
    );
    // The validated full mask resolves through the alias table.
    let full = world
        .tl
        .mask_at(0, file, full_lsn)
        .expect("the validated reference survives");
    assert!(full.contains(second.sheets[0].id));
    // Rewinding to the expired state is refused.
    let err = world
        .tl
        .plan_rewind(0, partial_lsn, &world.ctx())
        .expect_err("rewinding to the expired state is refused");
    assert!(
        matches!(err, PlanError::Timeline(TimelineError::ExpiredReference { .. })),
        "{err:?}"
    );
    // The projection is unchanged.
    assert_eq!(world.bytes(), before);
}

#[test]
fn merge_chapters_compacts_across_unpinned_but_not_pinned_chapters() {
    use sheaf_core::chapter::{ActorScope, Chapter};

    let mut world = World::new();
    world.capture(&text_with_line(usize::MAX, ""));
    let s1 = world.capture(&text_with_line(2, "one"));
    let s2 = world.capture(&text_with_line(6, "two"));
    let s3 = world.capture(&text_with_line(10, "three"));
    let file = world.file();
    let before = world.bytes();
    let s1_id = s1.sheets[0].id;
    let s2_id = s2.sheets[0].id;
    let s3_id = s3.sheets[0].id;

    // Unpinned chapter right after s1 (`lsn == s1_id` or between `s1_id` and `s2_id`).
    world
        .tl
        .apply_chapter(Chapter {
            id: 1,
            view_id: 0,
            label: "mid-unpinned".to_owned(),
            scope: ActorScope::All,
            lsn: s2.plan.id,
            pinned: false,
        })
        .unwrap();

    let members: Mask = [s1_id, s2_id, s3_id].into_iter().collect();

    // Without `merge_chapters`, the unpinned chapter blocks compaction.
    let err = world
        .tl
        .plan_compact_opts(file, &members, false, &world.ctx())
        .expect_err("unpinned chapter boundary blocks compaction when merge_chapters is false");
    assert!(matches!(err, PlanError::Compact(_)), "{err:?}");

    // With `merge_chapters: true`, unpinned chapter is bypassed cleanly.
    let mut cloned = world.clone();
    let planned = cloned
        .tl
        .plan_compact_opts(file, &members, true, &cloned.ctx())
        .expect("merge_chapters compacts across unpinned chapter");
    cloned.commit(planned);
    assert_eq!(cloned.bytes(), before);

    // A pinned chapter at the same spot still blocks `merge_chapters: true`.
    world
        .tl
        .apply_chapter(Chapter {
            id: 2,
            view_id: 0,
            label: "mid-pinned".to_owned(),
            scope: ActorScope::All,
            lsn: s2.plan.id,
            pinned: true,
        })
        .unwrap();
    let err = world
        .tl
        .plan_compact_opts(file, &members, true, &world.ctx())
        .expect_err("pinned chapter must still block compaction even with merge_chapters: true");
    assert!(matches!(err, PlanError::Compact(_)), "{err:?}");
}

#[test]
fn subsequent_compact_skips_expired_unpinned_chapters_after_merge_and_regenesis() {
    use sheaf_core::chapter::{ActorScope, Chapter};

    // 1. After `merge_chapters: true` expires an unpinned chapter.
    let mut world = World::new();
    world.capture(&text_with_line(usize::MAX, ""));
    let s1 = world.capture(&text_with_line(2, "one"));
    let s2 = world.capture(&text_with_line(6, "two"));
    let s3 = world.capture(&text_with_line(10, "three"));
    let file = world.file();
    let s1_id = s1.sheets[0].id;
    let s2_id = s2.sheets[0].id;
    let s3_id = s3.sheets[0].id;

    world
        .tl
        .apply_chapter(Chapter {
            id: 1,
            view_id: 0,
            label: "expired-by-merge".to_owned(),
            scope: ActorScope::All,
            lsn: s2.plan.id,
            pinned: false,
        })
        .unwrap();

    let first_members: Mask = [s1_id, s2_id, s3_id].into_iter().collect();
    let compact1 = world
        .tl
        .plan_compact_opts(file, &first_members, true, &world.ctx())
        .expect("merge_chapters succeeds");
    world.commit(compact1);
    assert!(matches!(
        world.tl.mask_at(0, file, s2.plan.id),
        Err(TimelineError::ExpiredReference { .. })
    ));

    // Add more edits and compact again with `merge_chapters: false`: must not fail
    // with `ExpiredReference` from the earlier expired unpinned chapter.
    let s4 = world.capture(&text_with_line(14, "four"));
    let s5 = world.capture(&text_with_line(18, "five"));
    let second_members: Mask = [s3_id, s4.sheets[0].id, s5.sheets[0].id]
        .into_iter()
        .collect();
    let before = world.bytes();
    let compact2 = world
        .tl
        .plan_compact_opts(file, &second_members, false, &world.ctx())
        .expect("subsequent compact ignores expired unpinned chapter");
    world.commit(compact2);
    assert_eq!(world.bytes(), before);

    // 2. After `plan_regenesis` expires an unpinned chapter older than horizon.
    let mut reg_world = World::new();
    reg_world.capture(&text_with_line(usize::MAX, ""));
    let r1 = reg_world.capture(&text_with_line(2, "r1"));
    let r2 = reg_world.capture(&text_with_line(4, "r2"));
    let reg_file = reg_world.file();
    // Place an unpinned chapter at r1 (within the horizon) so regenesis expires it.
    reg_world
        .tl
        .apply_chapter(Chapter {
            id: 10,
            view_id: 0,
            label: "old-unpinned".to_owned(),
            scope: ActorScope::All,
            lsn: r1.plan.id,
            pinned: false,
        })
        .unwrap();
    let horizon_lsn = r2.sheets[0].id + 1;
    let reg_plan = reg_world
        .tl
        .plan_regenesis(reg_file, horizon_lsn, &reg_world.ctx())
        .expect("regenesis plans");
    reg_world.commit(reg_plan);
    assert!(matches!(
        reg_world.tl.mask_at(0, reg_file, r1.plan.id),
        Err(TimelineError::ExpiredReference { .. })
    ));

    let r3 = reg_world.capture(&text_with_line(8, "r3"));
    let r4 = reg_world.capture(&text_with_line(12, "r4"));
    let compact_after_reg = reg_world
        .tl
        .plan_compact(
            reg_file,
            &[r3.sheets[0].id, r4.sheets[0].id].into_iter().collect(),
            &reg_world.ctx(),
        )
        .expect("compact after regenesis skips expired unpinned chapter");
    reg_world.commit(compact_after_reg);
}

#[test]
fn compact_without_merge_chapters_protects_chapter_at_min_lsn() {
    use sheaf_core::chapter::{ActorScope, Chapter};

    let mut world = World::new();
    world.capture(&text_with_line(usize::MAX, ""));
    let s1 = world.capture(&text_with_line(2, "one"));
    let s2 = world.capture(&text_with_line(6, "two"));
    let s3 = world.capture(&text_with_line(10, "three"));
    let file = world.file();
    let s1_id = s1.sheets[0].id;
    let s2_id = s2.sheets[0].id;
    let s3_id = s3.sheets[0].id;

    // Place a chapter at `lsn == min(members)` (via `--at-lsn s1_id`).
    world
        .tl
        .apply_chapter(Chapter {
            id: 1,
            view_id: 0,
            label: "at-min".to_owned(),
            scope: ActorScope::All,
            lsn: s1_id,
            pinned: false,
        })
        .unwrap();

    let members: Mask = [s1_id, s2_id, s3_id].into_iter().collect();
    let err = world
        .tl
        .plan_compact_opts(file, &members, false, &world.ctx())
        .expect_err("chapter at min(members) must be protected when merge_chapters is false");
    assert!(matches!(err, PlanError::Compact(_)), "{err:?}");

    // With `merge_chapters: true`, compacting across `lsn == min` succeeds.
    let planned = world
        .tl
        .plan_compact_opts(file, &members, true, &world.ctx())
        .expect("merge_chapters compacts across boundary at min(members)");
    world.commit(planned);
}
