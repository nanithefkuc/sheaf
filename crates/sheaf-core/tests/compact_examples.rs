//! Hand-built compaction examples (design §3.8.1–§3.8.2).
//!
//! One test per precondition refusal, the §3.8.1 net-zero squash, a `Meta`
//! range split, a `Whole` LWW run, and regression demonstrations: why the
//! planner does not use a plain byte diff for `S*` (the literal
//! `two_pass_diff` changes a projection), and why an interleaved Sheet id is
//! refused by (h) `Contiguous` while a descendant-only mask survives a
//! contiguous plan.

use sheaf_core::blob::MemBlobs;
use sheaf_core::compact::{
    CompactError, CompactMode, CompactPlan, CompactPrecondition, CompactRefusal, CompactSite,
    apply_compaction, check_compaction, plan_compaction,
};
use sheaf_core::content::{Resolved, resolve};
use sheaf_core::dag::{DagError, FileDag};
use sheaf_core::diff::diff;
use sheaf_core::ids::{ActorId, FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::tree::FugueTree;

const FILE: FileId = 7;

fn sheet(id: SheetId, parents: &[SheetId], payload: SheetPayload) -> Sheet {
    Sheet {
        id,
        file_id: FILE,
        parents: parents.iter().copied().collect(),
        actor: 1 as ActorId,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: id,
        payload,
    }
}

fn text(id: SheetId, parents: &[SheetId], ops: Vec<PosOp>) -> Sheet {
    sheet(id, parents, SheetPayload::TextOps(ops))
}

fn meta(id: SheetId, parents: &[SheetId], mode: u32) -> Sheet {
    sheet(id, parents, SheetPayload::Meta { mode })
}

fn whole(
    id: SheetId,
    parents: &[SheetId],
    bytes: &[u8],
    kind: ContentKind,
    blobs: &mut MemBlobs,
) -> Sheet {
    let blob = blobs.put(bytes);
    sheet(
        id,
        parents,
        SheetPayload::Whole {
            blob,
            size: bytes.len() as u64,
            kind,
        },
    )
}

fn insert(pos: usize, bytes: &str) -> PosOp {
    PosOp::Insert {
        byte_pos: pos,
        bytes: bytes.as_bytes().to_vec(),
    }
}

fn delete(pos: usize, len: usize) -> PosOp {
    PosOp::Delete {
        byte_pos: pos,
        byte_len: len,
    }
}

fn build(sheets: Vec<Sheet>) -> FileDag {
    let mut dag = FileDag::new(FILE);
    for sheet in sheets {
        dag.insert(sheet).expect("example Sheets form a valid DAG");
    }
    dag
}

fn mask(ids: &[SheetId]) -> Mask {
    ids.iter().copied().collect()
}

fn project(dag: &FileDag, blobs: &MemBlobs, mask: &Mask) -> Vec<u8> {
    let replay = dag.closure(mask);
    let tree = FugueTree::build(dag, &replay, blobs).expect("closure is a valid replay set");
    tree.project(mask)
}

fn resolve_mask(dag: &FileDag, blobs: &MemBlobs, mask: &Mask) -> Result<Resolved, String> {
    let replay = dag.closure(mask);
    let tree = FugueTree::build(dag, &replay, blobs).map_err(|e| e.to_string())?;
    resolve(dag, &tree, mask, blobs).map_err(|e| e.to_string())
}

fn preconditions(refusals: &[CompactRefusal]) -> Vec<CompactPrecondition> {
    refusals.iter().map(CompactRefusal::precondition).collect()
}

/// Apply `plan` and assert every all-or-none mask over the old DAG projects
/// identically after the rewrite.
fn apply_and_check_all_or_none(
    dag: &FileDag,
    blobs: &MemBlobs,
    plan: &CompactPlan,
    members: &Mask,
) -> FileDag {
    let old_all: Mask = dag.ids().collect();
    let old_tree = FugueTree::build(dag, &old_all, blobs).unwrap();
    let new_dag = apply_compaction(dag, plan).unwrap();
    let new_all: Mask = new_dag.ids().collect();
    let new_tree = FugueTree::build(&new_dag, &new_all, blobs).unwrap();
    let rest: Vec<SheetId> = dag.ids().filter(|id| !members.contains(*id)).collect();
    for bits in 0..(1u64 << rest.len()) {
        let mut without = Mask::new();
        for (index, id) in rest.iter().enumerate() {
            if bits >> index & 1 == 1 {
                without.insert(*id);
            }
        }
        let with = without.union(members);
        for mask in [without, with] {
            let rewritten = plan
                .rewrite_mask(&mask)
                .expect("constructed masks are all-or-none");
            assert_eq!(
                old_tree.project(&mask),
                new_tree.project(&rewritten),
                "mask {:?} changed projection",
                mask.iter().collect::<Vec<_>>()
            );
        }
    }
    new_dag
}

#[test]
fn empty_and_unknown_members_are_refused() {
    let dag = build(vec![text(1, &[], vec![insert(0, "a")])]);
    assert_eq!(
        check_compaction(&dag, &Mask::new(), &[], &[], false),
        Err(vec![CompactRefusal::Empty])
    );
    assert_eq!(
        check_compaction(&dag, &mask(&[9]), &[], &[], false),
        Err(vec![CompactRefusal::UnknownSheet { sheet: 9 }])
    );
}

#[test]
fn convexity_refusal() {
    // 3 is a descendant of member 2 and an ancestor of member 4.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        text(2, &[1], vec![insert(1, "b")]),
        text(3, &[1, 2], vec![insert(2, "c")]),
        text(4, &[1, 2, 3], vec![insert(3, "d")]),
    ]);
    let refusals = check_compaction(&dag, &mask(&[2, 4]), &[], &[], false).unwrap_err();
    assert!(
        refusals.iter().any(|refusal| matches!(
            refusal,
            CompactRefusal::NotConvex {
                sheet: 3,
                descendant_of: 2,
                ancestor_of: 4
            }
        )),
        "expected a convexity refusal, got {refusals:?}"
    );
    assert!(preconditions(&refusals).contains(&CompactPrecondition::Convex));
}

#[test]
fn single_entry_refusal() {
    // 4 entered from {1, 3}; 6 entered from {1}. R = {4, 6} is contiguous,
    // so (h) does not fire.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        text(3, &[1], vec![insert(1, "b")]),
        text(4, &[1, 3], vec![insert(2, "c")]),
        text(6, &[1], vec![insert(0, "d")]),
    ]);
    let refusals = check_compaction(&dag, &mask(&[4, 6]), &[], &[], false).unwrap_err();
    assert_eq!(
        refusals,
        vec![CompactRefusal::NotSingleEntry {
            sheet: 6,
            reference: 4,
            expected: mask(&[1, 3]),
            actual: mask(&[1]),
        }]
    );
}

#[test]
fn all_or_none_refusals() {
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        text(2, &[1], vec![insert(1, "b")]),
        text(3, &[1, 2], vec![insert(2, "c")]),
    ]);
    // A retained mask sees member 2 but not member 3.
    let refusals =
        check_compaction(&dag, &mask(&[2, 3]), &[mask(&[1, 2])], &[], false).unwrap_err();
    assert_eq!(
        refusals,
        vec![CompactRefusal::AllOrNone {
            site: CompactSite::Retained(0),
            present: mask(&[2]),
            missing: mask(&[3]),
        }]
    );

    // A non-member's stored parents sees member 2 but not member 3.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        text(2, &[1], vec![insert(1, "b")]),
        text(3, &[1, 2], vec![insert(2, "c")]),
        text(4, &[1, 2], vec![insert(2, "d")]),
    ]);
    let refusals = check_compaction(&dag, &mask(&[2, 3]), &[], &[], false).unwrap_err();
    assert_eq!(
        refusals,
        vec![CompactRefusal::AllOrNone {
            site: CompactSite::Parents(4),
            present: mask(&[2]),
            missing: mask(&[3]),
        }]
    );
}

#[test]
fn concurrency_exposure_refusal() {
    // 3 is concurrent with member 2 but shares a retained mask with it.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        text(2, &[1], vec![insert(1, "b")]),
        text(3, &[1], vec![insert(1, "c")]),
    ]);
    let refusals =
        check_compaction(&dag, &mask(&[2]), &[mask(&[1, 2, 3])], &[], false).unwrap_err();
    assert_eq!(
        refusals,
        vec![CompactRefusal::ConcurrencyExposure {
            site: CompactSite::Retained(0),
            sheet: 3,
        }]
    );
}

#[test]
fn chapter_boundary_refusal() {
    // Under `(start, end]` chapter span semantics, R spanning [2, 4] has
    // boundaries inside `[2, 4)` (e.g. 2 or 3) separating members of R,
    // while `max(R)` (= 4) sits cleanly after both members.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        text(2, &[1], vec![insert(1, "b")]),
        text(4, &[1, 2], vec![insert(2, "c")]),
    ]);
    let refusals = check_compaction(&dag, &mask(&[2, 4]), &[], &[3], false).unwrap_err();
    assert_eq!(refusals, vec![CompactRefusal::ChapterBoundary { lsn: 3 }]);

    let refusals = check_compaction(&dag, &mask(&[2, 4]), &[], &[2], false).unwrap_err();
    assert_eq!(refusals, vec![CompactRefusal::ChapterBoundary { lsn: 2 }]);

    // A boundary at `max(R)` (4) is outside `[2, 4)`.
    assert!(check_compaction(&dag, &mask(&[2, 4]), &[], &[4], false).is_ok());
    // `--merge-chapters` drops the boundary guard.
    assert!(check_compaction(&dag, &mask(&[2, 4]), &[], &[2, 3], true).is_ok());
}

#[test]
fn concurrent_descendants_are_accepted() {
    // 2 and 3 are mutually concurrent descendants of member 1. §3.8.1 (f)
    // was dropped, so this is an ordinary accepted plan; every all-or-none
    // mask (there is no Sheet concurrent with R) keeps its projection.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        text(2, &[1], vec![insert(1, "b")]),
        text(3, &[1], vec![insert(1, "c")]),
    ]);
    let blobs = MemBlobs::default();
    let members = mask(&[1]);
    let retained = [mask(&[1, 2, 3])];
    check_compaction(&dag, &members, &retained, &[], false).expect("(f) was dropped");
    let plan = plan_compaction(&dag, &blobs, &members, &retained, &[], false).unwrap();
    let new_dag = apply_and_check_all_or_none(&dag, &blobs, &plan, &members);
    assert_eq!(
        project(&dag, &blobs, &retained[0]),
        project(
            &new_dag,
            &blobs,
            &plan.rewrite_mask(&retained[0]).expect("mask contains R")
        )
    );
}

#[test]
fn content_kind_refusals() {
    let mut blobs = MemBlobs::default();
    let dag = build(vec![meta(1, &[], 0o644)]);
    assert_eq!(
        check_compaction(&dag, &mask(&[1]), &[], &[], false),
        Err(vec![CompactRefusal::UnsupportedContent {
            sheet: 1,
            payload: sheaf_core::compact::UnsupportedPayload::Meta,
        }])
    );

    let dag = build(vec![whole(1, &[], b"a", ContentKind::Text, &mut blobs)]);
    assert_eq!(
        check_compaction(&dag, &mask(&[1]), &[], &[], false),
        Err(vec![CompactRefusal::UnsupportedContent {
            sheet: 1,
            payload: sheaf_core::compact::UnsupportedPayload::WholeText,
        }])
    );

    // Concurrent TextOps and Whole{Binary}: no (b)/(c) interference.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        whole(2, &[], &[1, 2, 3], ContentKind::Binary, &mut blobs),
    ]);
    assert_eq!(
        check_compaction(&dag, &mask(&[1, 2]), &[], &[], false),
        Err(vec![CompactRefusal::UnsupportedContent {
            sheet: 2,
            payload: sheaf_core::compact::UnsupportedPayload::Mixed,
        }])
    );
}

#[test]
fn meta_splits_ranges() {
    let dag = build(vec![
        text(1, &[], vec![insert(0, "a")]),
        meta(2, &[1], 0o644),
        text(3, &[1, 2], vec![insert(1, "b")]),
        text(4, &[1, 2, 3], vec![insert(2, "c")]),
    ]);
    let blobs = MemBlobs::default();
    // Both sides of the Meta compact separately.
    for members in [mask(&[1]), mask(&[3, 4])] {
        check_compaction(&dag, &members, &[], &[], false)
            .unwrap_or_else(|refusals| panic!("{members:?} refused: {refusals:?}"));
        let plan = plan_compaction(&dag, &blobs, &members, &[], &[], false).unwrap();
        apply_compaction(&dag, &plan).unwrap();
    }
    // A range that jumps over the Meta is refused by convexity/single entry.
    let refusals = check_compaction(&dag, &mask(&[1, 3]), &[], &[], false).unwrap_err();
    assert!(preconditions(&refusals).contains(&CompactPrecondition::Convex));
    assert!(preconditions(&refusals).contains(&CompactPrecondition::SingleEntry));
}

#[test]
fn net_zero_squash_is_empty() {
    // 2 inserts X; 3 deletes it. project(P) == project(P ∪ R).
    let mut max_member = text(3, &[1, 2], vec![delete(1, 1)]);
    max_member.actor = 9;
    let dag = build(vec![
        text(1, &[], vec![insert(0, "ab")]),
        text(2, &[1], vec![insert(1, "X")]),
        max_member,
    ]);
    let blobs = MemBlobs::default();
    let members = mask(&[2, 3]);
    let retained = [mask(&[1, 2, 3])];
    check_compaction(&dag, &members, &retained, &[], false).unwrap();
    let plan = plan_compaction(&dag, &blobs, &members, &retained, &[], false).unwrap();

    assert_eq!(plan.mode, CompactMode::Squash);
    assert_eq!(plan.result.id, 3);
    assert_eq!(plan.result.parents, mask(&[1]));
    assert_eq!(plan.result.actor, 9);
    assert_eq!(plan.result.timestamp_ns, 3);
    assert_eq!(plan.result.flags, SheetFlags::NONE);
    assert_eq!(plan.result.op_group, None);
    assert_eq!(plan.result.stale_base, None);
    assert_eq!(plan.result.payload, SheetPayload::TextOps(Vec::new()));
    assert_eq!(
        plan.aliases,
        [(2, 3), (3, 3)]
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>()
    );
    assert_eq!(plan.retained, vec![mask(&[1, 3])]);

    let new_dag = apply_compaction(&dag, &plan).unwrap();
    assert_eq!(new_dag.ids().collect::<Vec<_>>(), vec![1, 3]);
    assert_eq!(project(&dag, &blobs, &mask(&[1, 2, 3])), b"ab");
    assert_eq!(project(&new_dag, &blobs, &plan.retained[0]), b"ab");
}

#[test]
fn whole_lww_run_keeps_highest_member() {
    let mut blobs = MemBlobs::default();
    // Two concurrent whole-content writes; only the higher id is visible.
    let dag = build(vec![
        whole(1, &[], b"a", ContentKind::TextLww, &mut blobs),
        whole(2, &[], b"b", ContentKind::TextLww, &mut blobs),
    ]);
    let members = mask(&[1, 2]);
    check_compaction(&dag, &members, &[], &[], false).unwrap();
    let plan = plan_compaction(&dag, &blobs, &members, &[], &[], false).unwrap();
    assert_eq!(plan.mode, CompactMode::KeepHighest);
    assert_eq!(plan.result.id, 2);
    assert_eq!(plan.result.parents, Mask::new());
    assert_eq!(plan.aliases[&1], 2);
    assert_eq!(plan.aliases[&2], 2);

    let new_dag = apply_compaction(&dag, &plan).unwrap();
    assert_eq!(new_dag.ids().collect::<Vec<_>>(), vec![2]);
    assert_eq!(resolve_mask(&dag, &blobs, &members).unwrap().bytes, b"b");
    assert_eq!(
        resolve_mask(&new_dag, &blobs, &mask(&[2])).unwrap().bytes,
        b"b"
    );

    // A sequential Whole run cannot drop the lower member: the kept Sheet's
    // parents would dangle. §3.8.1 (c) refuses it.
    let dag = build(vec![
        whole(1, &[], b"a", ContentKind::Binary, &mut blobs),
        whole(2, &[1], b"b", ContentKind::Binary, &mut blobs),
    ]);
    let refusals = check_compaction(&dag, &mask(&[1, 2]), &[], &[], false).unwrap_err();
    assert!(refusals.iter().any(|refusal| matches!(
        refusal,
        CompactRefusal::AllOrNone {
            site: CompactSite::Parents(2),
            ..
        }
    )));
}

#[test]
fn rewrite_mask_requires_all_or_none() {
    let dag = build(vec![
        text(1, &[], vec![insert(0, "ab")]),
        text(2, &[1], vec![insert(1, "X")]),
        text(3, &[1, 2], vec![insert(2, "Y")]),
    ]);
    let blobs = MemBlobs::default();
    let plan = plan_compaction(&dag, &blobs, &mask(&[2]), &[], &[], false).unwrap();
    assert_eq!(plan.rewrite_mask(&mask(&[1, 2])), Some(mask(&[1, 2])));
    assert_eq!(plan.rewrite_mask(&mask(&[1])), Some(mask(&[1])));
    assert_eq!(plan.rewrite_mask(&mask(&[1, 2, 3])), Some(mask(&[1, 2, 3])));
    // `2` is a member, so a mask with `2` and `3` still has all of R.
    assert_eq!(plan.rewrite_mask(&mask(&[2, 3])), Some(mask(&[2, 3])));
    // A member set of two makes partial coverage observable.
    let plan = plan_compaction(&dag, &blobs, &mask(&[2, 3]), &[], &[], false).unwrap();
    assert_eq!(plan.rewrite_mask(&mask(&[1, 2])), None);
}

#[test]
fn apply_compaction_validates_the_plan() {
    let dag = build(vec![
        text(1, &[], vec![insert(0, "ab")]),
        text(2, &[1], vec![insert(1, "X")]),
    ]);
    let blobs = MemBlobs::default();
    let plan = plan_compaction(&dag, &blobs, &mask(&[2]), &[], &[], false).unwrap();

    let mut wrong_file = plan.clone();
    wrong_file.file_id = 99;
    assert!(matches!(
        apply_compaction(&dag, &wrong_file),
        Err(CompactError::WrongFile {
            plan: 99,
            dag: FILE
        })
    ));

    let mut wrong_result_file = plan.clone();
    wrong_result_file.result.file_id = 99;
    assert!(matches!(
        apply_compaction(&dag, &wrong_result_file),
        Err(CompactError::ResultWrongFile {
            result: 99,
            dag: FILE
        })
    ));

    let mut wrong_id = plan.clone();
    wrong_id.result.id = 1;
    assert!(matches!(
        apply_compaction(&dag, &wrong_id),
        Err(CompactError::ResultIdMismatch {
            result: 1,
            expected: 2
        })
    ));

    let mut unknown_rewrite = plan.clone();
    unknown_rewrite.parents.insert(9, Mask::new());
    assert!(matches!(
        apply_compaction(&dag, &unknown_rewrite),
        Err(CompactError::UnknownRewrite(9))
    ));

    let mut member_rewrite = plan.clone();
    member_rewrite.parents.insert(2, Mask::new());
    assert!(matches!(
        apply_compaction(&dag, &member_rewrite),
        Err(CompactError::UnknownRewrite(2))
    ));

    let mut empty = plan;
    empty.members = Mask::new();
    assert!(matches!(
        apply_compaction(&dag, &empty),
        Err(CompactError::Refused(refusals)) if refusals == vec![CompactRefusal::Empty]
    ));
}

#[test]
fn origin_preserving_squash_avoids_cross_origin_realignment() {
    // `"\nzbc"` -> `"\nzbcbc"`: the §3.3 diff may delete `"zbc"` and
    // re-insert `"zbcbc"`, which moves bytes from sheet 1 and 2 to `S*`.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "\nz")]),
        text(2, &[1], vec![insert(2, "bc")]),
        text(3, &[1, 2], vec![insert(4, "bc")]),
    ]);
    let blobs = MemBlobs::default();
    let members = mask(&[3]);
    let p = mask(&[1, 2]);
    let before = project(&dag, &blobs, &p);
    let after = project(&dag, &blobs, &mask(&[1, 2, 3]));
    assert_eq!(before, b"\nzbc");
    assert_eq!(after, b"\nzbcbc");
    let literal = diff(
        std::str::from_utf8(&before).unwrap(),
        std::str::from_utf8(&after).unwrap(),
    );

    // The planner's payload is origin-preserving: `S*` only adds sheet 3's
    // bytes at their original position.
    let plan = plan_compaction(&dag, &blobs, &members, &[], &[], false).unwrap();
    assert_eq!(
        plan.result.payload,
        SheetPayload::TextOps(vec![insert(4, "bc")])
    );
    let new_dag = apply_compaction(&dag, &plan).unwrap();
    assert_eq!(project(&new_dag, &blobs, &mask(&[2, 3])), b"bcbc");
    assert_eq!(project(&dag, &blobs, &mask(&[2, 3])), b"bcbc");

    if literal == vec![insert(4, "bc")] {
        // The generic diff now agrees with the origin-preserving payload;
        // there is no realignment to demonstrate.
        return;
    }

    // The spec's literal `diff` payload, applied to the same DAG, changes the
    // projection of `{2, 3}`.
    let literal_plan = CompactPlan {
        file_id: FILE,
        members: members.clone(),
        result: Sheet {
            id: 3,
            file_id: FILE,
            parents: p,
            actor: 3 as ActorId,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 3,
            payload: SheetPayload::TextOps(literal.clone()),
        },
        mode: CompactMode::Squash,
        aliases: [(3, 3)].into_iter().collect(),
        parents: Default::default(),
        retained: vec![mask(&[3])],
        key_map: Default::default(),
    };
    let literal_dag = apply_compaction(&dag, &literal_plan).unwrap();
    assert_eq!(project(&dag, &blobs, &mask(&[2, 3])), b"bcbc");
    assert_ne!(project(&literal_dag, &blobs, &mask(&[2, 3])), b"bcbc");
}

#[test]
fn literal_two_pass_diff_changes_a_projection() {
    // Why `S*` must use an origin-preserving payload: the literal
    // `two_pass_diff` for S* is `"z\n"` at 1 instead of `"\nz"` at 2.
    // Applying it changes the retained mask's projection; the planner's
    // payload preserves it. (This shape also has two concurrent descendants
    // of R; with (f) dropped the plan is accepted either way.)
    let dag = build(vec![
        text(1, &[], vec![insert(0, "\nz")]),
        text(2, &[1], vec![insert(2, "\nz")]),
        text(3, &[1, 2], vec![insert(3, "X")]),
        text(4, &[1, 2, 3], vec![delete(2, 3)]),
        text(5, &[1, 2, 3, 4], vec![insert(2, "\nz")]),
        text(6, &[1, 2, 3], vec![insert(5, "X")]),
    ]);
    let blobs = MemBlobs::default();
    let members = mask(&[2]);
    let retained = [mask(&[2, 3, 4, 5, 6])];
    check_compaction(&dag, &members, &retained, &[], false)
        .expect("the plan is accepted; only the payload choice differs");
    let plan = plan_compaction(&dag, &blobs, &members, &retained, &[], false).unwrap();
    let planned_dag = apply_compaction(&dag, &plan).unwrap();
    assert_eq!(project(&dag, &blobs, &retained[0]), b"\nzX");
    assert_eq!(
        project(
            &planned_dag,
            &blobs,
            &plan.rewrite_mask(&retained[0]).expect("mask contains R")
        ),
        b"\nzX"
    );

    let p = mask(&[1]);
    let literal = diff(
        std::str::from_utf8(&project(&dag, &blobs, &p)).unwrap(),
        std::str::from_utf8(&project(&dag, &blobs, &mask(&[1, 2]))).unwrap(),
    );
    let literal_plan = CompactPlan {
        file_id: FILE,
        members: members.clone(),
        result: Sheet {
            id: 2,
            file_id: FILE,
            parents: p,
            actor: 2 as ActorId,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 2,
            payload: SheetPayload::TextOps(literal.clone()),
        },
        mode: CompactMode::Squash,
        aliases: [(2, 2)].into_iter().collect(),
        parents: Default::default(),
        retained: vec![mask(&[2, 3, 4, 5, 6])],
        key_map: Default::default(),
    };
    let literal_dag = apply_compaction(&dag, &literal_plan).unwrap();
    if literal == vec![insert(2, "\nz")] {
        // The generic diff agrees with the origin-preserving payload; no
        // reordering is demonstrated.
        assert_eq!(project(&literal_dag, &blobs, &retained[0]), b"\nzX");
    } else {
        assert_eq!(project(&literal_dag, &blobs, &retained[0]), b"z\nzX");
    }
}

#[test]
fn apply_compaction_reports_dangling_parents() {
    // A hand-built plan that drops member 2 without rewriting sheet 4's
    // parents is rejected by `FileDag::insert` instead of producing an
    // invalid DAG.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "ab")]),
        text(2, &[1], vec![insert(1, "X")]),
        text(3, &[1, 2], vec![insert(2, "Y")]),
        text(4, &[1, 2, 3], vec![insert(3, "Z")]),
    ]);
    let plan = CompactPlan {
        file_id: FILE,
        members: mask(&[2, 3]),
        result: text(3, &[1], vec![insert(1, "X"), insert(2, "Y")]),
        mode: CompactMode::Squash,
        aliases: [(2, 3), (3, 3)].into_iter().collect(),
        parents: Default::default(),
        retained: vec![mask(&[1, 3])],
        key_map: Default::default(),
    };
    assert!(matches!(
        apply_compaction(&dag, &plan),
        Err(CompactError::Dag(DagError::UnknownParent {
            sheet: 4,
            parent: 2
        }))
    ));
}

#[test]
fn review_emission_order() {
    // S2 inserts `"r\n"` before B; S3 then deletes the `"p\n"` that sits
    // before it. `S*` must insert first at the T-relative position (4), then
    // delete `"p\n"` at its post-insert position (2). Emitting the delete
    // first would re-anchor the insert before the hidden `"p\n"` node and
    // change the projection of `{1, 4}`, which contains none of R.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "A\np\nB\n")]),
        text(2, &[1], vec![insert(4, "r\n")]),
        text(3, &[1, 2], vec![delete(2, 2)]),
        text(4, &[1, 2, 3], vec![insert(4, "u\n")]),
    ]);
    let blobs = MemBlobs::default();
    let members = mask(&[2, 3]);
    let retained = [mask(&[1, 2, 3, 4])];
    check_compaction(&dag, &members, &retained, &[], false).unwrap();
    let plan = plan_compaction(&dag, &blobs, &members, &retained, &[], false).unwrap();
    assert_eq!(
        plan.result.payload,
        SheetPayload::TextOps(vec![insert(4, "r\n"), delete(2, 2)])
    );
    let new_dag = apply_and_check_all_or_none(&dag, &blobs, &plan, &members);
    assert_eq!(project(&dag, &blobs, &mask(&[1, 4])), b"A\np\nu\nB\n");
    assert_eq!(
        project(
            &new_dag,
            &blobs,
            &plan.rewrite_mask(&mask(&[1, 4])).unwrap()
        ),
        b"A\np\nu\nB\n"
    );
}

#[test]
fn interleaved_insert_delete_runs() {
    let blobs = MemBlobs::default();

    // ins / del / ins / del inside R: R's net effect is empty.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "abcdef")]),
        text(2, &[1], vec![insert(2, "X")]),
        text(3, &[1, 2], vec![delete(2, 1)]),
        text(4, &[1, 2, 3], vec![insert(2, "Y")]),
        text(5, &[1, 2, 3, 4], vec![delete(2, 1)]),
        text(6, &[1, 2, 3, 4, 5], vec![insert(2, "u")]),
    ]);
    let members = mask(&[2, 3, 4, 5]);
    let plan = plan_compaction(&dag, &blobs, &members, &[], &[], false).unwrap();
    assert_eq!(plan.result.payload, SheetPayload::TextOps(Vec::new()));
    let new_dag = apply_and_check_all_or_none(&dag, &blobs, &plan, &members);
    assert_eq!(project(&dag, &blobs, &mask(&[1, 6])), b"abucdef");
    assert_eq!(
        project(
            &new_dag,
            &blobs,
            &plan.rewrite_mask(&mask(&[1, 6])).unwrap()
        ),
        b"abucdef"
    );

    // del / ins / del inside R: the P byte stays deleted; the born-and-died
    // insert is not emitted.
    let dag = build(vec![
        text(1, &[], vec![insert(0, "abcdef")]),
        text(2, &[1], vec![delete(2, 1)]),
        text(3, &[1, 2], vec![insert(2, "X")]),
        text(4, &[1, 2, 3], vec![delete(2, 1)]),
        text(5, &[1, 2, 3, 4], vec![insert(2, "u")]),
    ]);
    let members = mask(&[2, 3, 4]);
    let plan = plan_compaction(&dag, &blobs, &members, &[], &[], false).unwrap();
    assert_eq!(
        plan.result.payload,
        SheetPayload::TextOps(vec![delete(2, 1)])
    );
    let new_dag = apply_and_check_all_or_none(&dag, &blobs, &plan, &members);
    assert_eq!(project(&dag, &blobs, &mask(&[1, 5])), b"abucdef");
    assert_eq!(
        project(
            &new_dag,
            &blobs,
            &plan.rewrite_mask(&mask(&[1, 5])).unwrap()
        ),
        b"abucdef"
    );
}

#[test]
fn fugue_max_counterexample_shape_under_pure_fugue() {
    // The FugueMax shape: a concurrent delete/insert and a concurrent insert
    // both anchor at the same left origin. Under Pure Fugue (both child lists
    // ascending by NodeKey) compaction must preserve every all-or-none mask.
    let dag = build(vec![
        text(0, &[], vec![insert(0, "D B")]),
        text(1, &[0], vec![insert(0, "A")]),
        text(2, &[0, 1], vec![insert(1, "X")]),
        text(3, &[0, 1, 2], vec![delete(1, 1)]),
        text(4, &[0, 1, 2, 3], vec![delete(1, 1), insert(1, "u")]),
        text(5, &[0, 1, 2, 3], vec![insert(1, "v")]),
    ]);
    let blobs = MemBlobs::default();
    let members = mask(&[2, 3]);
    let retained = [mask(&[0, 1, 2, 3, 4]), mask(&[0, 1, 2, 3, 5])];
    check_compaction(&dag, &members, &retained, &[], false).unwrap();
    let plan = plan_compaction(&dag, &blobs, &members, &retained, &[], false).unwrap();
    assert_eq!(plan.result.payload, SheetPayload::TextOps(Vec::new()));
    let new_dag = apply_and_check_all_or_none(&dag, &blobs, &plan, &members);
    assert_eq!(project(&dag, &blobs, &mask(&[0, 1, 4])), b"Au B");
    assert_eq!(
        project(
            &new_dag,
            &blobs,
            &plan.rewrite_mask(&mask(&[0, 1, 4])).unwrap()
        ),
        b"Au B"
    );
    assert_eq!(project(&dag, &blobs, &mask(&[0, 1, 5])), b"AvD B");
    assert_eq!(
        project(
            &new_dag,
            &blobs,
            &plan.rewrite_mask(&mask(&[0, 1, 5])).unwrap()
        ),
        b"AvD B"
    );
}

#[test]
fn interleaved_id_is_refused() {
    // Minimized from the proptest seed `2cc55716...`: `R = {9, 11}` and S10
    // (id 10) is a foreign Sheet strictly inside the member span. `S*`
    // carries id 11, so S9's NodeKey moves from 9 to 11 and crosses S10;
    // S13's insert moves from "ba" to "ab" in a mask that hides R. (h)
    // refuses the whole plan, independent of which masks are retained.
    let mut blobs = MemBlobs::default();
    let dag = build(vec![
        text(1, &[], vec![insert(0, "中中")]),
        text(2, &[1], vec![insert(0, "aa中a中")]),
        whole(3, &[1, 2], b"", ContentKind::Binary, &mut blobs),
        text(4, &[1, 2, 3], vec![insert(0, "a")]),
        whole(5, &[1, 2, 3, 4], b"", ContentKind::Binary, &mut blobs),
        text(6, &[1, 2, 3, 4, 5], vec![insert(0, "a")]),
        text(8, &[1, 2, 3, 4, 5], vec![insert(0, "a")]),
        text(9, &[1, 2, 3, 4, 5, 6, 8], vec![insert(18, "a")]),
        text(10, &[1, 2, 3, 4, 5, 6], vec![insert(17, "a")]),
        text(11, &[1, 2, 3, 4, 5, 6, 8, 9], vec![insert(0, "a")]),
        text(12, &[1, 2, 3, 4, 5, 6], vec![insert(0, "a")]),
        text(13, &[1, 2, 3, 4, 5, 6, 8, 9, 11], vec![insert(19, "b")]),
        text(14, &[1, 2, 3, 4, 5, 6, 8, 9, 11, 13], vec![insert(0, "a")]),
    ]);
    let members = mask(&[9, 11]);
    let refusals = check_compaction(&dag, &members, &[], &[], false)
        .expect_err("S10 lies strictly between the members");
    assert_eq!(refusals, vec![CompactRefusal::NotContiguous { sheet: 10 }]);
    assert!(matches!(
        plan_compaction(&dag, &blobs, &members, &[], &[], false),
        Err(CompactError::Refused(_))
    ));
}

#[test]
fn descendant_only_mask_survives_contiguous_compaction() {
    // The same shape minus the interleaved S10: R = {9, 11} is contiguous,
    // so the plan is accepted. `{1,5,6,8,13}` contains a descendant of R
    // (S13) but none of R and no Sheet concurrent with R; its projection is
    // preserved because moving S9's key to 11 crosses no foreign key.
    let mut blobs = MemBlobs::default();
    let dag = build(vec![
        text(1, &[], vec![insert(0, "中中")]),
        text(2, &[1], vec![insert(0, "aa中a中")]),
        whole(3, &[1, 2], b"", ContentKind::Binary, &mut blobs),
        text(4, &[1, 2, 3], vec![insert(0, "a")]),
        whole(5, &[1, 2, 3, 4], b"", ContentKind::Binary, &mut blobs),
        text(6, &[1, 2, 3, 4, 5], vec![insert(0, "a")]),
        text(8, &[1, 2, 3, 4, 5], vec![insert(0, "a")]),
        text(9, &[1, 2, 3, 4, 5, 6, 8], vec![insert(18, "a")]),
        text(11, &[1, 2, 3, 4, 5, 6, 8, 9], vec![insert(0, "a")]),
        text(12, &[1, 2, 3, 4, 5, 6], vec![insert(0, "a")]),
        text(13, &[1, 2, 3, 4, 5, 6, 8, 9, 11], vec![insert(19, "b")]),
        text(14, &[1, 2, 3, 4, 5, 6, 8, 9, 11, 13], vec![insert(0, "a")]),
    ]);
    let members = mask(&[9, 11]);
    let descendant_only = mask(&[1, 5, 6, 8, 13]);
    check_compaction(&dag, &members, &[], &[], false).expect("contiguous members are accepted");
    let plan = plan_compaction(&dag, &blobs, &members, &[], &[], false).unwrap();
    let new_dag = apply_compaction(&dag, &plan).unwrap();
    let before = project(&dag, &blobs, &descendant_only);
    let rewritten = plan
        .rewrite_mask(&descendant_only)
        .expect("mask contains none of R");
    let after = project(&new_dag, &blobs, &rewritten);
    assert_eq!(before, after);
}
