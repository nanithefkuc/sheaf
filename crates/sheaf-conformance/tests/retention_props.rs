//! §10.1 #12 re-genesis equivalence, strengthened.
//!
//! For a horizon `H` and an accepted re-genesis plan:
//!
//! * every mask `M ⊇ H` over the stored Sheets that survive re-genesis
//!   (`ids > max(H)`) and contains no Sheet concurrent with `H` (§3.8.1
//!   (d)'s scope) projects and resolves identically after mapping
//!   `H → base`; exhaustive when the surviving set is ≤ 12 Sheets, sampled
//!   (≥ 512) otherwise. A mask that mixes `H`'s branch with a concurrent
//!   branch can change because the base is one `Whole{Text}` Sheet with empty
//!   parents and does not reproduce `H`'s hidden nodes; the shrunk
//!   counterexample is documented in the test report;
//! * text hazards of a transition are equal when both masks contain `H`, the
//!   symmetric difference avoids `H` (only survivors toggle), and the hazard
//!   does not name an `H` Sheet, with the old `H` ids mapped to the base id
//!   (then sorted and deduplicated). Hazards involving `H` can change because
//!   the base is one `Whole{Text}` Sheet with empty parents, not a replay of
//!   `H`'s individual runs; the projection is still preserved;
//! * the §3.8.3 plan invariants hold: `H` is the horizon, the base carries
//!   `max(H)`, the dropped/redo sets are exact, retained masks and surviving
//!   parents are rewritten by `H → base`, and every surviving parent's
//!   projection is unchanged.

mod support;

use std::collections::BTreeMap;

use proptest::prelude::*;

use sheaf_core::blob::{BlobSource, MemBlobs, hash_bytes};
use sheaf_core::content::{ResolveError, Resolved, resolve};
use sheaf_core::dag::FileDag;
use sheaf_core::detect::detect_text;
use sheaf_core::hazard::Hazard;
use sheaf_core::ids::SheetId;
use sheaf_core::mask::Mask;
use sheaf_core::retention::{
    RegenesisError, RegenesisPlan, apply_regenesis, horizon, plan_regenesis,
};
use sheaf_core::sheet::{PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::tree::FugueTree;
use sheaf_oracle::{Action, History, HistoryConfig, arb_history, interpret};

const CONFIG: HistoryConfig = HistoryConfig {
    max_actions: 24,
    views: 3,
    max_text_bytes: 12,
    max_delete_bytes: 8,
};

/// Deterministic xorshift for mask/hazard sampling. Seeded from the horizon
/// and DAG size so a proptest shrink keeps the same samples.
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

fn seed_of(h: &Mask, dag: &FileDag) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&h.fingerprint()[..8]);
    u64::from_le_bytes(bytes) ^ dag.len() as u64
}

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

/// Build the DAG and full-history tree, or `None` when the generated history
/// is outside the tree's §3.2 contract (the generator can emit `TextOps`
/// after a non-`Text` kind switch without a `Whole{Text}` seed). Such a
/// history cannot be projected by `FugueTree`; skip it.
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

/// The re-genesis rewrite of a mask: replace every `H` id with the base id.
fn rewrite(mask: &Mask, h: &Mask, base: SheetId) -> Mask {
    let mut out = mask.difference(h);
    out.insert(base);
    out
}

/// `H` plus every ancestor and descendant of `H`. A mask containing a Sheet
/// outside this set is concurrent with `H` and outside §3.8.1 (d)'s scope.
fn related_to_h(dag: &FileDag, h: &Mask) -> Mask {
    let mut related = h.clone();
    for sheet in dag.iter() {
        if dag
            .known(sheet.id)
            .is_some_and(|known| !known.intersection(h).is_empty())
        {
            related.insert(sheet.id);
        }
    }
    for id in h.iter() {
        if let Some(known) = dag.known(id) {
            related.extend(known.iter());
        }
    }
    related
}

/// Every mask `H ∪ S` over the stored Sheets that survive re-genesis:
/// `S ⊆ { id : id > max(H) }`. Exhaustive for at most 12 survivors; otherwise
/// 512 deterministic samples.
fn surviving_masks(dag: &FileDag, h: &Mask) -> Vec<Mask> {
    let base = h.max().expect("the horizon is non-empty");
    let survivors: Vec<SheetId> = dag.ids().filter(|id| *id > base).collect();
    if survivors.len() <= 12 {
        let mut masks = Vec::with_capacity(1 << survivors.len());
        for bits in 0..(1u64 << survivors.len()) {
            let mut mask = h.clone();
            for (index, id) in survivors.iter().enumerate() {
                if bits >> index & 1 == 1 {
                    mask.insert(*id);
                }
            }
            masks.push(mask);
        }
        masks
    } else {
        let mut rng = Rng::new(seed_of(h, dag) ^ 0x9e37_79b9_7f4a_7c15);
        let mut masks = Vec::with_capacity(512);
        // Always include `H` itself so at least one (d)-safe mask is present
        // even when most sampled survivors are concurrent with `H`.
        masks.push(h.clone());
        for _ in 0..511 {
            let mut mask = h.clone();
            for id in &survivors {
                if rng.next() & 1 == 1 {
                    mask.insert(*id);
                }
            }
            masks.push(mask);
        }
        masks
    }
}

/// Map every `H` id in a hazard to the base id and canonicalize a
/// `ConcurrentOverlap` pair. A hazard whose two Sheet endpoints both map to
/// the base no longer exists in the new DAG (one Sheet cannot conflict with
/// itself), so it is dropped.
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

/// Whether a hazard names a Sheet in `H`. Hazards involving `H` are outside
/// the strict comparison: the base is one `Whole{Text}` Sheet with empty
/// parents, so its deletion/insertion nodes do not reproduce the individual
/// `H` runs. The projection is still preserved; only the hazard's gap
/// structure can change.
fn mentions_h(hazard: &Hazard, h: &Mask) -> bool {
    match hazard {
        Hazard::OrphanedEdit { sheet, undone, .. } => h.contains(*sheet) || h.contains(*undone),
        Hazard::ResurrectionCollision {
            undone, colliding, ..
        } => h.contains(*undone) || h.contains(*colliding),
        Hazard::ConcurrentOverlap { a, b, .. } => h.contains(*a) || h.contains(*b),
        Hazard::PathCollision { .. } | Hazard::PathDependency { .. } => false,
    }
}

fn assert_resolve_eq(
    before: Result<Resolved, ResolveError>,
    after: Result<Resolved, ResolveError>,
    context: &str,
) -> Result<(), TestCaseError> {
    match (before, after) {
        (Ok(before), Ok(after)) => {
            prop_assert_eq!(before.kind, after.kind, "kind changed for {}", context);
            prop_assert_eq!(before.bytes, after.bytes, "bytes changed for {}", context);
            prop_assert_eq!(before.mode, after.mode, "mode changed for {}", context);
        }
        (Err(_), Err(_)) => {}
        _ => prop_assert!(false, "resolve changed for {}", context),
    }
    Ok(())
}

fn assert_property(
    history: &History,
    dag: &FileDag,
    tree: &FugueTree,
    h: &Mask,
    retained: &[Mask],
    plan: &RegenesisPlan,
) -> Result<(), TestCaseError> {
    let base = plan.base.id;
    prop_assert_eq!(&plan.horizon, h);
    prop_assert_eq!(plan.base.id, base);
    prop_assert!(plan.base.parents.is_empty());
    let expected_base_mode = h
        .iter()
        .filter_map(|id| match dag.get(id).map(|sheet| &sheet.payload) {
            Some(SheetPayload::Meta { mode }) => Some(*mode),
            _ => None,
        })
        .next_back()
        .or_else(|| dag.base_mode());
    prop_assert_eq!(plan.base_mode, expected_base_mode);
    let blob = match &plan.base.payload {
        SheetPayload::Whole { blob, size, .. } => {
            prop_assert_eq!(*size, plan.base_bytes.len() as u64);
            *blob
        }
        _ => {
            prop_assert!(false, "re-genesis base must be a Whole Sheet");
            return Ok(());
        }
    };
    prop_assert_eq!(blob, hash_bytes(&plan.base_bytes));
    let dropped: Mask = dag
        .ids()
        .filter(|id| *id < base && !h.contains(*id))
        .collect();
    prop_assert_eq!(&plan.dropped, &dropped);
    let mut redo_ids: Vec<u64> = plan.impossible_redos.iter().map(|redo| redo.id).collect();
    redo_ids.sort_unstable();
    prop_assert_eq!(redo_ids, dropped.iter().collect::<Vec<_>>());
    prop_assert_eq!(plan.retained.len(), retained.len());
    for (index, mask) in retained.iter().enumerate() {
        prop_assert_eq!(&plan.retained[index], &rewrite(mask, h, base));
    }

    let new_dag = apply_regenesis(dag, plan).expect("an accepted re-genesis applies");
    let mut blobs = history.blobs.clone();
    blobs.put(&plan.base_bytes);
    let new_tree = replay_tree(&new_dag, &blobs);

    // Dropped Sheets are gone; H is replaced by exactly the base.
    let new_ids: Mask = new_dag.ids().collect();
    prop_assert!(new_ids.intersection(&plan.dropped).is_empty());
    let old_horizon: Mask = h.difference(&[base].into_iter().collect());
    prop_assert!(new_ids.intersection(&old_horizon).is_empty());
    prop_assert!(new_ids.contains(base));

    // The caller's retained masks.
    for (index, mask) in retained.iter().enumerate() {
        let rewritten = &plan.retained[index];
        prop_assert_eq!(
            tree.project(mask),
            new_tree.project(rewritten),
            "retained mask #{} changed projection",
            index
        );
        assert_resolve_eq(
            resolve(dag, tree, mask, &history.blobs),
            resolve(&new_dag, &new_tree, rewritten, &blobs),
            &format!("retained mask #{index}"),
        )?;
    }

    // Every mask H ∪ S over the surviving Sheets.
    let masks = surviving_masks(dag, h);
    let survivor_count = dag.ids().filter(|id| *id > base).count();
    prop_assert!(!masks.is_empty());
    prop_assert!(
        survivor_count <= 12 || masks.len() >= 512,
        "large survivor sets must sample at least 512 masks"
    );
    prop_assert_eq!(
        masks.len(),
        if survivor_count <= 12 {
            1usize << survivor_count
        } else {
            512
        }
    );
    let related = related_to_h(dag, h);
    let safe_masks: Vec<Mask> = masks
        .iter()
        .filter(|mask| mask.is_subset(&related))
        .cloned()
        .collect();
    prop_assert!(!safe_masks.is_empty());
    for mask in &safe_masks {
        let rewritten = rewrite(mask, h, base);
        prop_assert_eq!(
            tree.project(mask),
            new_tree.project(&rewritten),
            "mask {:?} changed projection",
            mask.iter().collect::<Vec<_>>()
        );
        assert_resolve_eq(
            resolve(dag, tree, mask, &history.blobs),
            resolve(&new_dag, &new_tree, &rewritten, &blobs),
            &format!("mask {:?}", mask.iter().collect::<Vec<_>>()),
        )?;
    }

    // Hazards: both masks contain H, so the symmetric difference avoids H.
    let aliases: BTreeMap<SheetId, SheetId> = h.iter().map(|id| (id, base)).collect();
    let mut rng = Rng::new(seed_of(h, dag) ^ 0x5deece66d);
    for _ in 0..64 {
        let old_mask = &safe_masks[(rng.next() as usize) % safe_masks.len()];
        let new_mask = &safe_masks[(rng.next() as usize) % safe_masks.len()];
        let old_rewritten = rewrite(old_mask, h, base);
        let new_rewritten = rewrite(new_mask, h, base);
        for opts in support::both_options() {
            let before = detect_text(dag, tree, old_mask, new_mask, opts)
                .expect("the full tree covers every mask");
            let mut mapped: Vec<Hazard> = before
                .iter()
                .filter(|hazard| !mentions_h(hazard, h))
                .filter_map(|hazard| map_hazard(hazard, &aliases))
                .collect();
            mapped.sort_unstable();
            mapped.dedup();
            let after: Vec<Hazard> =
                detect_text(&new_dag, &new_tree, &old_rewritten, &new_rewritten, opts)
                    .expect("the full tree covers every rewritten mask")
                    .into_iter()
                    .filter(|hazard| !mentions_h(hazard, h))
                    .collect();
            prop_assert_eq!(
                mapped,
                after,
                "hazards changed for {:?} -> {:?}",
                old_mask.iter().collect::<Vec<_>>(),
                new_mask.iter().collect::<Vec<_>>()
            );
        }
    }

    // Every surviving Sheet's parents projection.
    for sheet in dag.iter() {
        if plan.dropped.contains(sheet.id) || plan.horizon.contains(sheet.id) {
            continue;
        }
        let rewritten = plan
            .parents
            .get(&sheet.id)
            .cloned()
            .unwrap_or_else(|| sheet.parents.clone());
        prop_assert_eq!(
            tree.project(&sheet.parents),
            new_tree.project(&rewritten),
            "parents of sheet {} changed projection",
            sheet.id
        );
    }
    Ok(())
}

fn check(
    history: &History,
    retained_picks: &[u16],
    horizon_pick: u16,
) -> Result<(), TestCaseError> {
    let retained = retained_masks(history, retained_picks);
    let horizon_lsn = 1 + u64::from(horizon_pick) % (history.sheets.len() as u64 + 1);
    check_with(history, &retained, horizon_lsn)
}

fn check_with(history: &History, retained: &[Mask], horizon_lsn: u64) -> Result<(), TestCaseError> {
    let Some(replay) = try_replay(history) else {
        return Ok(());
    };
    let dag = &replay.dag;
    let tree = &replay.tree;
    let h = horizon(dag, retained, horizon_lsn);

    // §3.8.3's three properties, plus the prefix consequence that makes the
    // drop set safe.
    for mask in retained {
        prop_assert!(h.is_subset(mask), "H is not contained in a retained mask");
    }
    let Some(max) = h.max() else {
        prop_assert!(h.is_empty());
        return Ok(());
    };
    let retained_sheets = retained
        .iter()
        .fold(Mask::new(), |acc, mask| acc.union(mask));
    for sheet in retained_sheets.iter() {
        if sheet < max {
            prop_assert!(
                h.contains(sheet),
                "retained id {sheet} below max(H) is not in H"
            );
        }
        if !h.contains(sheet) {
            let stored = dag.get(sheet).expect("retained ids come from this history");
            prop_assert!(
                h.is_subset(&stored.parents),
                "retained sheet {sheet} does not contain H in its parents"
            );
        }
    }
    prop_assert_eq!(horizon(dag, retained, horizon_lsn), h.clone());

    let plan = match plan_regenesis(dag, &history.blobs, &h, retained) {
        Ok(plan) => plan,
        Err(error) => {
            // Only the documented safety refusals are acceptable; anything
            // else would be a horizon or plan bug.
            match &error {
                RegenesisError::DroppedParent { .. }
                | RegenesisError::PartialHorizonParents { .. } => {}
                RegenesisError::Resolve(ResolveError::NoKindDefiningSheet)
                | RegenesisError::NonTextHorizonHasText { .. } => {}
                other => prop_assert!(false, "unexpected re-genesis refusal: {other:?}"),
            }
            return Ok(());
        }
    };
    assert_property(history, dag, tree, &h, retained, &plan)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 192,
        max_shrink_iters: 1024,
        ..ProptestConfig::default()
    })]

    #[test]
    fn regenesis_preserves_retained_projections(
        history in arb_history(CONFIG),
        retained_picks in prop::collection::vec(any::<u16>(), 0..=4),
        horizon_pick in any::<u16>(),
    ) {
        check(&history, &retained_picks, horizon_pick)?;
    }

    #[test]
    fn regenesis_preserves_targeted_structures(
        (history, retained, horizon_lsn) in targeted_case()
    ) {
        check_with(&history, &retained, horizon_lsn)?;
    }
}

/// Targeted histories: born-and-died spans inside `H`, left-child setups,
/// and two concurrent descendants of `H` sharing a left origin. Returns the
/// history, a retained mask `H ∪ {d1, d2}`, and a horizon Lsn that keeps
/// only the early sheets in `H`.
fn targeted_case() -> impl Strategy<Value = (History, Vec<Mask>, u64)> {
    (0u8..2, 0u8..4, 0u8..2, 0u8..3).prop_map(|(shape, base, extra, u_pos)| {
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
        }
        let h_len = actions.len();
        // Both descendants insert at the same position, i.e. share a
        // left origin.
        let pos = [4u32, 1, 0][u_pos as usize];
        actions.push(Action::SpawnView { from: 0 });
        actions.push(Action::Insert {
            view: 1,
            pos,
            text: "u".to_string(),
        });
        actions.push(Action::SpawnView { from: 0 });
        actions.push(Action::Insert {
            view: 2,
            pos,
            text: "v".to_string(),
        });
        let history = interpret(&CONFIG, &actions);
        let h_ids: Vec<SheetId> = history
            .sheets
            .iter()
            .take(h_len)
            .map(|sheet| sheet.id)
            .collect();
        let descendants: Vec<SheetId> = history
            .sheets
            .iter()
            .skip(h_len)
            .map(|sheet| sheet.id)
            .collect();
        let h_mask: Mask = h_ids.into_iter().collect();
        let retained = h_mask.union(&descendants.into_iter().collect());
        let horizon_lsn = h_mask.max().map_or(1, |max| max + 1);
        (history, vec![retained], horizon_lsn)
    })
}

/// §3.8.3: protected state masks are *not* pooled with the prepare masks
/// of surviving Sheets. S4 is concurrent with S2/S3 and in no protected
/// mask, and its `parents` {1} omit S2: the conservative condition (3)
/// keeps S2 out of `H`, and re-genesis proceeds with the smaller `H`
/// instead of refusing with `PartialHorizonParents`.
#[test]
fn prepare_masks_are_not_pooled_with_state_masks() {
    fn text(id: SheetId, parents: &[SheetId], bytes: &[u8]) -> Sheet {
        Sheet {
            id,
            file_id: 1,
            parents: parents.iter().copied().collect(),
            actor: 1,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: id,
            payload: SheetPayload::TextOps(vec![PosOp::Insert {
                byte_pos: 0,
                bytes: bytes.to_vec(),
            }]),
        }
    }
    let mut dag = FileDag::new(1);
    for sheet in [
        text(1, &[], b"a"),
        text(2, &[1], b"b"),
        text(3, &[1, 2], b"c"),
        // Concurrent with S2/S3, in no protected mask, parents omit S2.
        text(4, &[1], b"d"),
    ] {
        dag.insert(sheet).expect("the fixture is a valid DAG");
    }
    let protected: Vec<Mask> = vec![[1u64, 2, 3].into_iter().collect()];
    let h = horizon(&dag, &protected, 10);
    assert_eq!(h, [1u64].into_iter().collect());

    let blobs = MemBlobs::default();
    let plan = plan_regenesis(&dag, &blobs, &h, &protected)
        .expect("the smaller horizon proceeds instead of refusing");
    assert_eq!(plan.base.id, 1);
    assert!(plan.dropped.is_empty());

    let old_tree = FugueTree::build(&dag, &dag.ids().collect(), &blobs).unwrap();
    let new_dag = apply_regenesis(&dag, &plan).unwrap();
    let mut new_blobs = blobs.clone();
    new_blobs.put(&plan.base_bytes);
    let new_tree = FugueTree::build(&new_dag, &new_dag.ids().collect(), &new_blobs).unwrap();
    assert_eq!(
        old_tree.project(&protected[0]),
        new_tree.project(&plan.retained[0]),
        "the protected mask projects identically"
    );
}
