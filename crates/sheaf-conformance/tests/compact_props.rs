//! §10.1 #6 compaction equivalence, strengthened.
//!
//! For a member set `R`, the claim is: for every mask `M` over the file's
//! stored Sheets that is inside the compaction contract's projection
//! envelope,
//!
//! * `project_before(M) == project_after(rewrite(M))`,
//! * `resolve` agrees on kind, bytes, and mode, and
//! * text hazards of an all-or-none mask transition are equal after the old
//!   `R` ids are mapped to `S*` through the alias table (then sorted and
//!   deduplicated), for transitions where `R` is hidden in both masks and
//!   the symmetric difference avoids `P ∪ R`.
//!
//! The envelope is §3.8.1 (d)'s scope: `M` contains no Sheet that is
//! concurrent with `R`. It may contain all of `R`, none of `R`, or a
//! descendant of `R` without the members (the review scenario's `{1,4}`).
//!
//! `S*` carries id `max(R)`, so a foreign Sheet with an id strictly between
//! `min(R)` and `max(R)` would be crossed by the members' NodeKeys moving to
//! `max(R)` (the persisted `2cc55716...` seed: S9 → S* crosses S10). §3.8.1
//! (h) `Contiguous` refuses that class; `compact_examples.rs` pins the
//! minimized history and a positive descendant-only case.
//!
//! Hazards are asserted only when `R` is hidden in both masks and the
//! transition avoids `P ∪ R`. A visible `R` collapses the members' origins
//! onto `S*`, which can change the detector's gap splitting even though the
//! projection is identical; a transition that toggles `P`/`R` can re-anchor
//! a surviving run because the squash payload is a diff. Both are legitimate
//! consequences of merging Sheets into `S*`.
//!
//! Masks are enumerated exhaustively for histories of at most 12 Sheets and
//! sampled (≥ 512) otherwise. The random-history proptest is paired with a
//! targeted generator for left-child setups, born-and-died spans inside `R`,
//! and concurrent downstream inserts at one left origin.

mod support;

use std::collections::BTreeMap;

use proptest::prelude::*;

use sheaf_core::blob::{BlobSource, MemBlobs};
use sheaf_core::compact::{
    CompactMode, CompactPlan, apply_compaction, check_compaction, plan_compaction,
};
use sheaf_core::content::resolve;
use sheaf_core::dag::FileDag;
use sheaf_core::detect::detect_text;
use sheaf_core::diff::apply;
use sheaf_core::hazard::{Hazard, HazardOptions};
use sheaf_core::ids::SheetId;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::SheetPayload;
use sheaf_core::tree::FugueTree;
use sheaf_oracle::{Action, History, HistoryConfig, arb_history, interpret};

const CONFIG: HistoryConfig = HistoryConfig {
    max_actions: 24,
    views: 3,
    max_text_bytes: 12,
    max_delete_bytes: 8,
};

/// Deterministic xorshift for mask/hazard sampling (proptest shrinks the
/// action vector; sampling must stay stable for a given history).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

fn seed_of(members: &Mask, dag: &FileDag) -> u64 {
    let bytes = members.fingerprint();
    let mut seed = [0u8; 8];
    seed.copy_from_slice(&bytes[..8]);
    u64::from_le_bytes(seed) ^ (dag.len() as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

/// Build the DAG and full-history tree, or `None` when the generated history
/// is outside the tree's §3.2 contract (the generator can emit `TextOps`
/// after a non-`Text` kind switch without a `Whole{Text}` seed).
fn try_replay(history: &History) -> Option<support::Replay> {
    let mut dag = FileDag::new(history.file);
    for sheet in &history.sheets {
        dag.insert(sheet.clone()).ok()?;
    }
    let all: Mask = history.sheets.iter().map(|sheet| sheet.id).collect();
    let tree = FugueTree::build(&dag, &all, &history.blobs).ok()?;
    Some(support::Replay { dag, tree })
}

fn replay_tree(dag: &FileDag, blobs: &dyn BlobSource) -> FugueTree {
    let all: Mask = dag.ids().collect();
    FugueTree::build(dag, &all, blobs).expect("the full history is causally closed")
}

/// Retained masks selected from every historical live mask.
fn retained_masks(history: &History, picks: &[u16]) -> Vec<Mask> {
    let mut all: Vec<Mask> = history
        .live_masks
        .iter()
        .map(|(_, _, mask)| mask.clone())
        .collect();
    all.sort_by_key(Mask::fingerprint);
    all.dedup();
    let mut retained: Vec<Mask> = picks
        .iter()
        .map(|pick| all[*pick as usize % all.len()].clone())
        .collect();
    retained.sort_by_key(Mask::fingerprint);
    retained.dedup();
    retained
}

/// A member set drawn from the history's Sheets by index.
fn member_set(history: &History, picks: &[u16]) -> Mask {
    let mut members = Mask::new();
    for pick in picks {
        if let Some(sheet) = history.sheets.get(*pick as usize % history.sheets.len()) {
            members.insert(sheet.id);
        }
    }
    members
}

/// Every mask over the stored Sheets that contains all of `R` or none of it.
///
/// Exhaustive for a history of at most 12 Sheets; otherwise 512 deterministic
/// samples (the sampling RNG is seeded from `R` and the DAG size, so a
/// proptest shrink keeps the same samples for the same history).
fn all_or_none_masks(dag: &FileDag, members: &Mask) -> Vec<Mask> {
    let rest: Vec<SheetId> = dag.ids().filter(|id| !members.contains(*id)).collect();
    let mut out = Vec::new();
    if dag.len() <= 12 {
        let count = 1u64 << rest.len();
        for bits in 0..count {
            let mut without = Mask::new();
            for (index, id) in rest.iter().enumerate() {
                if bits >> index & 1 == 1 {
                    without.insert(*id);
                }
            }
            out.push(without.clone());
            let mut with = without;
            with.extend(members.iter());
            out.push(with);
        }
    } else {
        let mut rng = Rng::new(seed_of(members, dag));
        for _ in 0..512 {
            let bits = rng.next();
            let mut without = Mask::new();
            for (index, id) in rest.iter().enumerate() {
                if (bits >> (index % 64)) & 1 == 1 {
                    without.insert(*id);
                }
            }
            if rng.next() & 1 == 0 {
                out.push(without);
            } else {
                let mut with = without;
                with.extend(members.iter());
                out.push(with);
            }
        }
    }
    out
}

/// Map every `R` id in a hazard to `S*` (§3.8.1's alias table) and
/// canonicalize a `ConcurrentOverlap` pair.
///
/// A hazard whose two Sheet endpoints both map to `S*` no longer exists in
/// the new DAG (one Sheet cannot conflict with itself), so it is dropped.
fn map_hazard(hazard: &Hazard, aliases: &BTreeMap<SheetId, SheetId>) -> Option<Hazard> {
    let map = |id: SheetId| *aliases.get(&id).unwrap_or(&id);
    match hazard {
        Hazard::OrphanedEdit {
            file,
            sheet,
            undone,
            kind,
            lines,
        } => {
            let (sheet, undone) = (map(*sheet), map(*undone));
            (sheet != undone).then_some(Hazard::OrphanedEdit {
                file: *file,
                sheet,
                undone,
                kind: *kind,
                lines: *lines,
            })
        }
        Hazard::ResurrectionCollision {
            file,
            undone,
            colliding,
            lines,
        } => {
            let (undone, colliding) = (map(*undone), map(*colliding));
            (undone != colliding).then_some(Hazard::ResurrectionCollision {
                file: *file,
                undone,
                colliding,
                lines: *lines,
            })
        }
        Hazard::ConcurrentOverlap { file, a, b, lines } => {
            let (a, b) = (map(*a), map(*b));
            let (a, b) = if a <= b { (a, b) } else { (b, a) };
            (a != b).then_some(Hazard::ConcurrentOverlap {
                file: *file,
                a,
                b,
                lines: *lines,
            })
        }
        Hazard::PathCollision { .. } | Hazard::PathDependency { .. } => Some(hazard.clone()),
    }
}

/// Sheets that are `R` or an ancestor/descendant of `R`.
///
/// A mask containing `R` and any other Sheet outside this set violates
/// §3.8.1 (d) (concurrency exposure); the spec only checks the caller's
/// retained masks and the stored `parents`, so an undeclared mask can expose
/// a reordering. The property is therefore asserted for every mask that does
/// not violate (d), which is the compaction contract's own safety envelope.
fn related_sheets(dag: &FileDag, members: &Mask) -> Mask {
    let mut related = members.clone();
    for sheet in dag.iter() {
        if dag
            .known(sheet.id)
            .is_some_and(|known| !known.intersection(members).is_empty())
        {
            related.insert(sheet.id);
        }
    }
    for member in members.iter() {
        if let Some(known) = dag.known(member) {
            related.extend(known.iter());
        }
    }
    related
}

/// Whether a mask is inside §3.8.1 (d)'s scope: it contains no Sheet that
/// is concurrent with `R`. `related` is `R` plus all ancestors and
/// descendants of `R`.
///
/// This includes descendant-only masks such as the review scenario's `{1,4}`:
/// they contain no member, but every Sheet they contain is an ancestor or
/// descendant of `R`.
fn mask_in_contract(mask: &Mask, related: &Mask) -> bool {
    mask.is_subset(related)
}

/// The strengthened #6 property for one accepted plan.
fn assert_strengthened(
    old_dag: &FileDag,
    old_tree: &FugueTree,
    new_dag: &FileDag,
    new_tree: &FugueTree,
    plan: &CompactPlan,
    members: &Mask,
    blobs: &MemBlobs,
) -> Result<(), TestCaseError> {
    let masks = all_or_none_masks(old_dag, members);
    prop_assert!(!masks.is_empty());
    prop_assert!(
        old_dag.len() <= 12 || masks.len() >= 512,
        "large histories must sample at least 512 masks"
    );

    let related = related_sheets(old_dag, members);
    for mask in &masks {
        if !mask_in_contract(mask, &related) {
            continue;
        }
        let rewritten = plan.rewrite_mask(mask).expect("all-or-none masks rewrite");
        prop_assert_eq!(
            old_tree.project(mask),
            new_tree.project(&rewritten),
            "projection changed for mask {:?}",
            mask.iter().collect::<Vec<_>>()
        );
        match (
            resolve(old_dag, old_tree, mask, blobs),
            resolve(new_dag, new_tree, &rewritten, blobs),
        ) {
            (Ok(before), Ok(after)) => {
                prop_assert_eq!(before.kind, after.kind);
                prop_assert_eq!(before.bytes, after.bytes);
                prop_assert_eq!(before.mode, after.mode);
            }
            (Err(_), Err(_)) => {}
            _ => prop_assert!(
                false,
                "content resolution changed for mask {:?}",
                mask.iter().collect::<Vec<_>>()
            ),
        }
    }

    // Hazard equality is asserted for transitions whose symmetric difference
    // avoids `P ∪ R`: the compacted ancestry's visibility does not change, so
    // every surviving run's anchors are byte-identical up to the alias map.
    // A transition that toggles a `P`/`R` sheet may legitimately change a
    // hazard: the squash payload is a diff, so an anchor that was on a member
    // can collapse onto `S*` (changing an `OrphanedEdit` kind) or move to a
    // `P` byte.
    let compacted = plan.result.parents.union(members);
    let mut rng = Rng::new(seed_of(members, old_dag) ^ 0x5deece66d);
    let options = [
        HazardOptions {
            cross_line_boundary_safe: true,
        },
        HazardOptions {
            cross_line_boundary_safe: false,
        },
    ];
    for _ in 0..64 {
        let old_mask = &masks[(rng.next() as usize) % masks.len()];
        let new_mask = &masks[(rng.next() as usize) % masks.len()];
        if !mask_in_contract(old_mask, &related) || !mask_in_contract(new_mask, &related) {
            continue;
        }
        // A mask that shows `R` collapses the members' visible origins onto
        // `S*`; the hazard detector's gap splitting can legitimately change
        // even though the projection is identical. Compare hazards only when
        // `R` is hidden in both masks and the transition avoids `P ∪ R`.
        if !old_mask.intersection(members).is_empty() || !new_mask.intersection(members).is_empty()
        {
            continue;
        }
        if !old_mask
            .symmetric_difference(new_mask)
            .is_disjoint(&compacted)
        {
            continue;
        }
        let old_rewritten = plan.rewrite_mask(old_mask).expect("all-or-none");
        let new_rewritten = plan.rewrite_mask(new_mask).expect("all-or-none");
        for opts in options {
            let before = detect_text(old_dag, old_tree, old_mask, new_mask, opts)
                .expect("the full tree covers every mask");
            let mut mapped: Vec<Hazard> = before
                .iter()
                .filter_map(|hazard| map_hazard(hazard, &plan.aliases))
                .collect();
            mapped.sort_unstable();
            mapped.dedup();
            let after = detect_text(new_dag, new_tree, &old_rewritten, &new_rewritten, opts)
                .expect("the full tree covers every mask");
            prop_assert_eq!(
                mapped,
                after,
                "hazards changed for {:?} -> {:?}",
                old_mask.iter().collect::<Vec<_>>(),
                new_mask.iter().collect::<Vec<_>>()
            );
        }
    }
    Ok(())
}

fn check_case(history: &History, retained: &[Mask], members: &Mask) -> Result<(), TestCaseError> {
    if members.is_empty() {
        return Ok(());
    }
    let Some(replay) = try_replay(history) else {
        return Ok(());
    };
    let dag = &replay.dag;
    let tree = &replay.tree;

    let plan = match check_compaction(dag, members, retained, &[], false) {
        Ok(()) => plan_compaction(dag, &history.blobs, members, retained, &[], false)
            .expect("check accepted but the planner refused"),
        Err(_) => return Ok(()),
    };

    let new_dag = apply_compaction(dag, &plan).expect("an accepted plan applies");
    let new_tree = replay_tree(&new_dag, &history.blobs);

    if plan.mode == CompactMode::Squash {
        let p = plan.result.parents.clone();
        let mut union = p.clone();
        union.extend(members.iter());
        let SheetPayload::TextOps(ops) = &plan.result.payload else {
            prop_assert!(false, "squash result must carry TextOps");
            return Ok(());
        };
        prop_assert_eq!(
            apply(&tree.project(&p), ops).expect("squash ops replay"),
            tree.project(&union)
        );
    }

    assert_strengthened(
        dag,
        tree,
        &new_dag,
        &new_tree,
        &plan,
        members,
        &history.blobs,
    )
}

/// Targeted histories: left-child setups, born-and-died spans inside `R`,
/// and concurrent downstream inserts at one left origin (some deleting the
/// neighbour). Shape 0 is the review's emission-order scenario.
fn targeted_case() -> impl Strategy<Value = History> {
    (0u8..2, 0u8..4, 0u8..2, 0u8..3, 0u8..3, 0u8..2).prop_map(
        |(shape, base, extra, u_kind, v_kind, delete_neighbour)| {
            let mut actions = Vec::new();
            if shape == 0 {
                actions.push(Action::WholeText {
                    view: 0,
                    text: "A\np\nB\n".to_string(),
                });
                actions.push(Action::Insert {
                    view: 0,
                    pos: 4,
                    text: "r\n".to_string(),
                });
                actions.push(Action::Delete {
                    view: 0,
                    pos: 2,
                    len: 2,
                });
                actions.push(Action::SpawnView { from: 0 });
                actions.push(match u_kind {
                    0 => Action::Insert {
                        view: 1,
                        pos: 4,
                        text: "u\n".to_string(),
                    },
                    1 => Action::Insert {
                        view: 1,
                        pos: 0,
                        text: "u".to_string(),
                    },
                    _ => Action::Replace {
                        view: 1,
                        pos: 4,
                        len: 0,
                        text: "u\n".to_string(),
                    },
                });
                actions.push(Action::SpawnView { from: 0 });
                actions.push(match v_kind {
                    0 => Action::Insert {
                        view: 2,
                        pos: 4,
                        text: "v\n".to_string(),
                    },
                    1 => Action::Insert {
                        view: 2,
                        pos: 0,
                        text: "v".to_string(),
                    },
                    _ => Action::Delete {
                        view: 2,
                        pos: 2,
                        len: 2,
                    },
                });
            } else {
                let base_text = ["D B", "A\np\nB\n", "abc", "x y z"][base as usize];
                actions.push(Action::WholeText {
                    view: 0,
                    text: base_text.to_string(),
                });
                actions.push(Action::Insert {
                    view: 0,
                    pos: 0,
                    text: "X".to_string(),
                });
                actions.push(Action::Delete {
                    view: 0,
                    pos: 0,
                    len: 1,
                });
                if extra == 1 {
                    actions.push(Action::Insert {
                        view: 0,
                        pos: 0,
                        text: "Y".to_string(),
                    });
                    actions.push(Action::Delete {
                        view: 0,
                        pos: 0,
                        len: 1,
                    });
                }
                actions.push(Action::SpawnView { from: 0 });
                actions.push(match u_kind {
                    0 => Action::Insert {
                        view: 1,
                        pos: 0,
                        text: "u".to_string(),
                    },
                    1 => Action::Replace {
                        view: 1,
                        pos: 0,
                        len: 1,
                        text: "u".to_string(),
                    },
                    _ => Action::Delete {
                        view: 1,
                        pos: 0,
                        len: 1,
                    },
                });
                actions.push(Action::SpawnView { from: 0 });
                actions.push(match v_kind {
                    0 => Action::Insert {
                        view: 2,
                        pos: 0,
                        text: "v".to_string(),
                    },
                    1 => Action::Replace {
                        view: 2,
                        pos: 0,
                        len: 1,
                        text: "v".to_string(),
                    },
                    _ => Action::Delete {
                        view: 2,
                        pos: 0,
                        len: 1,
                    },
                });
            }
            if delete_neighbour == 1 {
                actions.push(Action::Delete {
                    view: 2,
                    pos: 0,
                    len: 1,
                });
            }
            interpret(&CONFIG, &actions)
        },
    )
}

fn check_targeted(history: &History) -> Result<(), TestCaseError> {
    let Some(replay) = try_replay(history) else {
        return Ok(());
    };
    let mut actor0: Vec<SheetId> = history
        .sheets
        .iter()
        .filter(|sheet| sheet.actor == 0)
        .map(|sheet| sheet.id)
        .collect();
    actor0.sort_unstable();
    let Some(&first) = actor0.first() else {
        return Ok(());
    };
    let members: Mask = actor0.into_iter().filter(|id| *id != first).collect();
    if members.is_empty() {
        return Ok(());
    }
    let mut views: Vec<Mask> = history.views.values().cloned().collect();
    views.sort_by_key(Mask::fingerprint);
    views.dedup();
    // Each View mask has R plus at most one downstream insert: accepted.
    check_case(history, &views, &members)?;
    // The full mask has R plus both concurrent downstream inserts; (f) was
    // dropped, so this is an ordinary accepted plan too.
    let merged: Mask = replay.dag.ids().collect();
    check_case(history, &[merged], &members)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 128,
        max_shrink_iters: 1024,
        ..ProptestConfig::default()
    })]

    #[test]
    fn compaction_preserves_all_all_or_none_masks(
        history in arb_history(CONFIG),
        retained_picks in prop::collection::vec(any::<u16>(), 0..=4),
        member_picks in prop::collection::vec(any::<u16>(), 1..=3),
    ) {
        if history.sheets.is_empty() {
            return Ok(());
        }
        let retained = retained_masks(&history, &retained_picks);
        let members = member_set(&history, &member_picks);
        check_case(&history, &retained, &members)?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        max_shrink_iters: 512,
        ..ProptestConfig::default()
    })]

    #[test]
    fn compaction_preserves_targeted_structures(history in targeted_case()) {
        check_targeted(&history)?;
    }
}
