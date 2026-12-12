//! Retention via re-genesis (design §3.8.3).
//!
//! Re-genesis replaces a file's horizon set `H` — a prefix of the history
//! that every retained mask agrees on — with one `Whole` base Sheet at
//! `max(H)`, whose content is the effective content of `H`. Everything else
//! below `max(H)` is dropped, and every surviving mask and `parents` mask is
//! rewritten from `H` to `{max(H)}`. The result is a shorter replay history
//! with the same projection for every retained mask (§10.1 #12).
//!
//! # The horizon condition
//!
//! §3.8.3 defines `H` as the maximal set, computed greedily in SheetId order,
//! of Sheets that
//!
//! 1. are older than the horizon,
//! 2. are contained in every retained mask, and
//! 3. satisfy `s.parents ⊇ H` for every retained Sheet `s ∉ H`.
//!
//! [`horizon`] implements exactly that greedy scan. Because `parents` is the
//! full ON set at write time (§3.1), a retained Sheet that saw any member of
//! `H` saw all of `H` — the replacement base carries `project(H)`, so a
//! partial view would change the Sheet's prepare version. The scan stops at
//! the first retained Sheet that cannot join `H`: any later Sheet would need
//! that Sheet's `parents` to contain it, and a parent id is always smaller.
//! Consequently every retained Sheet with an id below `max(H)` is in `H`,
//! which is what makes dropping the rest lossless.
//!
//! # Guards
//!
//! Re-genesis removes the hidden nodes inside `H`. [`plan_regenesis`] refuses
//! a horizon whose surviving `parents` reference a dropped Sheet or only part
//! of `H`: either would make a surviving payload positional against a
//! different prepare version.
//!
//! # Loss
//!
//! [`RegenesisPlan::impossible_redos`] names every dropped Sheet — an undone
//! Sheet that no retained mask references — so `sheaf gc --dry-run` can list
//! the redos that become impossible (§3.8.3). The effective mode of `H` is
//! preserved through [`RegenesisPlan::base_mode`]: the base is a `Whole`
//! Sheet, so the mode travels on the [`FileDag`] instead of a `Meta` Sheet.

use std::collections::BTreeMap;

use crate::blob::{BlobSource, hash_bytes};
use crate::content::{ResolveError, resolve};
use crate::dag::{DagError, FileDag};
use crate::ids::{ActorId, FileId, Lsn, SheetId};
use crate::mask::Mask;
use crate::sheet::{Sheet, SheetFlags, SheetPayload};
use crate::tree::{FugueTree, NodeKey, TreeError};

/// One dropped Sheet, for the `gc --dry-run` loss report (§3.8.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DroppedSheet {
    pub id: SheetId,
    pub actor: ActorId,
    pub timestamp_ns: u64,
}

/// Everything a `Regenesis` transaction needs to write (§3.8.3, §6.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegenesisPlan {
    pub file_id: FileId,
    /// The horizon set `H` replaced by [`Self::base`].
    pub horizon: Mask,
    /// The single `Whole` base Sheet at `max(H)`, with empty `parents`.
    pub base: Sheet,
    /// The base's exact bytes. The caller stores them under
    /// `base.payload`'s blob hash.
    pub base_bytes: Vec<u8>,
    /// Mode inherited by masks whose highest `Meta` was replaced by the base:
    /// the highest `Meta` in `H`, or the DAG's existing base mode when `H`
    /// has none (§3.8.3).
    pub base_mode: Option<u32>,
    /// Sheets dropped by re-genesis: every stored id below `max(H)` that is
    /// not in `H`.
    pub dropped: Mask,
    /// Rewritten retained masks, parallel to the planner's input.
    pub retained: Vec<Mask>,
    /// §3.8.4's per-byte key map for identity validation: each byte of
    /// `project(H)` is mapped from its old `(SheetId, op_index,
    /// byte_offset)` identity to the key the base emits for it. The base
    /// replays as one `Whole{Text}` run, so byte `k` of the base blob is
    /// keyed `(max(H), 0, k)`. Bytes of untouched origins are absent: they
    /// retain their keys.
    pub key_map: BTreeMap<NodeKey, NodeKey>,
    /// Rewritten `parents` for every surviving Sheet whose `parents`
    /// contained `H`.
    pub parents: BTreeMap<SheetId, Mask>,
    /// Every dropped Sheet, ascending by id: the redos this plan makes
    /// impossible.
    pub impossible_redos: Vec<DroppedSheet>,
}

/// A re-genesis plan could not be built or applied.
#[derive(Debug, thiserror::Error)]
pub enum RegenesisError {
    /// `H` is empty; there is nothing to replace.
    #[error("horizon set is empty; nothing to re-genesis")]
    EmptyHorizon,
    /// A Sheet named in `H` is not stored in the DAG.
    #[error("horizon sheet {0} is not in the DAG")]
    SheetNotInDag(SheetId),
    /// A retained mask does not contain all of `H`.
    #[error("retained mask #{index} does not contain the whole horizon set")]
    RetainedMissingHorizon { index: usize },
    /// A retained mask references a Sheet that is not in the DAG.
    #[error("retained mask #{index} references sheet {sheet}, which is not in the DAG")]
    RetainedUnknown { index: usize, sheet: SheetId },
    /// A retained mask references a Sheet that re-genesis would drop.
    #[error("retained mask #{index} references dropped sheet {sheet}")]
    RetainedDropped { index: usize, sheet: SheetId },
    /// A surviving Sheet's `parents` references a dropped Sheet.
    #[error("sheet {sheet} references dropped sheet {dropped}")]
    DroppedParent { sheet: SheetId, dropped: SheetId },
    /// A surviving Sheet's `parents` contains part of `H` but not all of it.
    #[error("sheet {sheet} references part of the horizon set but not all of it")]
    PartialHorizonParents { sheet: SheetId },
    /// `H`'s effective kind is not `Text`, but its tree projection is not
    /// empty. The `Whole` base of a non-text kind creates no tree nodes, so
    /// the visible text nodes `H` contributed would disappear from surviving
    /// `parents` projections.
    #[error("horizon set has a non-text kind but a non-empty text projection")]
    NonTextHorizonHasText { horizon: Mask },
    #[error(transparent)]
    Resolve(#[from] ResolveError),
    #[error(transparent)]
    Tree(#[from] TreeError),
    #[error(transparent)]
    Dag(#[from] DagError),
    /// The plan belongs to another file.
    #[error("plan is for file {plan}, but the DAG is for file {dag}")]
    WrongFile { plan: FileId, dag: FileId },
    /// The base does not carry `max(H)`.
    #[error("plan base id {base} is not max(H) = {expected}")]
    BaseIdMismatch { base: SheetId, expected: SheetId },
    /// The base belongs to another file.
    #[error("plan base belongs to file {base}, but the DAG is for file {dag}")]
    BaseWrongFile { base: FileId, dag: FileId },
    /// A rewrite names a Sheet that is dropped, in `H`, or not stored.
    #[error("plan rewrites parents of {0}, which is not a stored surviving sheet")]
    UnknownRewrite(SheetId),
}

/// Compute the horizon set `H` for one file (§3.8.3).
///
/// `retained` are the **protected state masks** of §3.8.3: the live masks
/// of every View, the masks at pinned Chapters, and the masks at Chapters
/// newer than the horizon. They are *not* pooled with the prepare masks
/// (the `parents` of surviving Sheets): the two play different roles, and
/// pooling them would empty `H`, because the oldest protected Sheet's
/// `parents` shares nothing with the protected masks. `horizon_lsn` is the
/// retention horizon, and only Sheets with `id < horizon_lsn` qualify.
/// With no protected masks every old Sheet qualifies, since there is no
/// projection to preserve.
///
/// `H` is the maximal set, computed greedily in SheetId order, of Sheets
/// that (1) are older than the horizon, (2) are contained in every
/// protected state mask, and (3) are contained in the prepare mask of every
/// later Sheet. Every Sheet above the scan stop survives re-genesis unless
/// it is itself dropped, so checking all later Sheets' `parents` is the
/// conservative form of condition (3): it can only shrink `H`, never
/// invalidate it. Ordinary sequential history therefore yields a non-empty
/// `H`.
pub fn horizon(dag: &FileDag, retained: &[Mask], horizon_lsn: Lsn) -> Mask {
    let mut out = Mask::new();
    if retained.is_empty() {
        for id in dag.ids() {
            if id >= horizon_lsn {
                break;
            }
            out.insert(id);
        }
        return out;
    }

    let retained_sheets = retained
        .iter()
        .fold(Mask::new(), |acc, mask| acc.union(mask));
    // A retained id outside the DAG cannot be proven to contain a candidate
    // in its `parents`; retaining it conservatively blocks the horizon.
    if !retained_sheets.is_subset(&dag.ids().collect()) {
        return out;
    }

    for sheet in dag.iter() {
        if sheet.id >= horizon_lsn {
            break;
        }
        if !retained_sheets.contains(sheet.id) {
            // Not retained: it may be dropped and does not constrain H.
            continue;
        }
        if !retained.iter().all(|mask| mask.contains(sheet.id)) {
            // Retained but not common to every protected mask: H cannot
            // include it, and no later id can be added past it.
            break;
        }
        // (3): every later Sheet — a potential survivor — must have the
        // candidate in its prepare mask (`parents`).
        let blocked = dag
            .iter()
            .any(|other| other.id > sheet.id && !other.parents.contains(sheet.id));
        if blocked {
            break;
        }
        out.insert(sheet.id);
    }
    out
}

/// Plan re-genesis for one file (§3.8.3).
///
/// `horizon` is the set computed by [`horizon`] (or a caller-chosen subset of
/// it); it is validated against `retained` and the stored DAG. The base's
/// bytes are returned in [`RegenesisPlan::base_bytes`]; the caller stores them
/// under the blob hash in `base.payload`.
pub fn plan_regenesis(
    dag: &FileDag,
    blobs: &dyn BlobSource,
    horizon: &Mask,
    retained: &[Mask],
) -> Result<RegenesisPlan, RegenesisError> {
    if horizon.is_empty() {
        return Err(RegenesisError::EmptyHorizon);
    }
    for sheet in horizon.iter() {
        if !dag.contains(sheet) {
            return Err(RegenesisError::SheetNotInDag(sheet));
        }
    }
    let max = horizon.max().expect("a non-empty mask has a maximum");
    let base_source = dag.get(max).expect("horizon ids were checked to be stored");

    for (index, mask) in retained.iter().enumerate() {
        if !horizon.is_subset(mask) {
            return Err(RegenesisError::RetainedMissingHorizon { index });
        }
        for sheet in mask.iter() {
            if !dag.contains(sheet) {
                return Err(RegenesisError::RetainedUnknown { index, sheet });
            }
        }
    }

    let dropped: Mask = dag
        .ids()
        .filter(|id| *id < max && !horizon.contains(*id))
        .collect();
    for (index, mask) in retained.iter().enumerate() {
        if let Some(sheet) = mask.intersection(&dropped).min() {
            return Err(RegenesisError::RetainedDropped { index, sheet });
        }
    }

    // The base's effective content under H. `resolve` projects the tree for
    // `Text` and takes the highest kind-defining blob otherwise.
    let replay = dag.closure(horizon);
    let tree = FugueTree::build(dag, &replay, blobs)?;
    let resolved = resolve(dag, &tree, horizon, blobs)?;
    if resolved.kind != crate::sheet::ContentKind::Text && !tree.project(horizon).is_empty() {
        return Err(RegenesisError::NonTextHorizonHasText {
            horizon: horizon.clone(),
        });
    }
    // `H`'s effective mode: its highest `Meta`, or the mode inherited from an
    // earlier re-genesis base. Any surviving `Meta` has a higher id than
    // `max(H)`, so it still overrides this fallback in `resolve`.
    let mut base_mode = dag.base_mode();
    for id in horizon.iter() {
        if let Some(SheetPayload::Meta { mode }) = dag.get(id).map(|sheet| &sheet.payload) {
            base_mode = Some(*mode);
        }
    }

    let base = Sheet {
        id: max,
        file_id: dag.file_id(),
        parents: Mask::new(),
        actor: base_source.actor,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: base_source.timestamp_ns,
        payload: SheetPayload::Whole {
            blob: hash_bytes(&resolved.bytes),
            size: resolved.bytes.len() as u64,
            kind: resolved.kind,
        },
    };

    // §3.8.4's per-byte key map: each byte of `project(H)` keeps its exact
    // old identity and maps to the key the base emits for it. The base is
    // one `Whole{Text}` run, so its byte `k` is keyed `(max, 0, k)`.
    let mut key_map: BTreeMap<NodeKey, NodeKey> = BTreeMap::new();
    let mut byte_index = 0usize;
    for span in tree.spans() {
        if !span.visible(horizon) {
            continue;
        }
        for (i, _) in span.bytes.iter().enumerate() {
            key_map.insert(
                NodeKey {
                    origin_sheet: span.origin,
                    op_index: span.key.op_index,
                    byte_offset: span.key.byte_offset + i as u32,
                },
                NodeKey {
                    origin_sheet: max,
                    op_index: 0,
                    byte_offset: byte_index as u32,
                },
            );
            byte_index += 1;
        }
    }
    if resolved.kind == crate::sheet::ContentKind::Text {
        debug_assert_eq!(byte_index, resolved.bytes.len());
    }

    let retained_out = retained
        .iter()
        .map(|mask| {
            let mut rewritten = mask.difference(horizon);
            rewritten.insert(max);
            rewritten
        })
        .collect();

    // Rewrite surviving parents and prove that no surviving payload loses
    // its prepare version.
    let mut parents = BTreeMap::new();
    for sheet in dag.iter() {
        if sheet.id <= max {
            continue;
        }
        if let Some(dropped_id) = sheet.parents.intersection(&dropped).min() {
            return Err(RegenesisError::DroppedParent {
                sheet: sheet.id,
                dropped: dropped_id,
            });
        }
        if sheet.parents.intersection(horizon).is_empty() {
            continue;
        }
        if !horizon.is_subset(&sheet.parents) {
            return Err(RegenesisError::PartialHorizonParents { sheet: sheet.id });
        }
        let mut rewritten = sheet.parents.difference(horizon);
        rewritten.insert(max);
        parents.insert(sheet.id, rewritten);
    }

    let impossible_redos = dag
        .iter()
        .filter(|sheet| dropped.contains(sheet.id))
        .map(|sheet| DroppedSheet {
            id: sheet.id,
            actor: sheet.actor,
            timestamp_ns: sheet.timestamp_ns,
        })
        .collect();

    Ok(RegenesisPlan {
        file_id: dag.file_id(),
        horizon: horizon.clone(),
        base,
        base_bytes: resolved.bytes,
        base_mode,
        dropped,
        retained: retained_out,
        key_map,
        parents,
        impossible_redos,
    })
}

/// Materialize a [`RegenesisPlan`] as a new [`FileDag`].
///
/// Every surviving Sheet is re-inserted through [`FileDag::insert`], so a
/// plan whose rewritten parents name a dropped or unknown Sheet is reported
/// as a [`DagError`] rather than producing an invalid DAG.
pub fn apply_regenesis(dag: &FileDag, plan: &RegenesisPlan) -> Result<FileDag, RegenesisError> {
    if plan.file_id != dag.file_id() {
        return Err(RegenesisError::WrongFile {
            plan: plan.file_id,
            dag: dag.file_id(),
        });
    }
    if plan.base.file_id != dag.file_id() {
        return Err(RegenesisError::BaseWrongFile {
            base: plan.base.file_id,
            dag: dag.file_id(),
        });
    }
    let Some(max) = plan.horizon.max() else {
        return Err(RegenesisError::EmptyHorizon);
    };
    if plan.base.id != max {
        return Err(RegenesisError::BaseIdMismatch {
            base: plan.base.id,
            expected: max,
        });
    }
    for sheet in plan.parents.keys() {
        if !dag.contains(*sheet) || plan.horizon.contains(*sheet) || plan.dropped.contains(*sheet) {
            return Err(RegenesisError::UnknownRewrite(*sheet));
        }
    }

    let mut out = FileDag::new(dag.file_id());
    out.set_base_mode(plan.base_mode);
    for sheet in dag.iter() {
        if plan.dropped.contains(sheet.id) {
            continue;
        }
        if plan.horizon.contains(sheet.id) {
            if sheet.id == max {
                out.insert(plan.base.clone())?;
            }
            continue;
        }
        match plan.parents.get(&sheet.id) {
            Some(parents) => {
                let mut rewritten = sheet.clone();
                rewritten.parents = parents.clone();
                out.insert(rewritten)?;
            }
            None => out.insert(sheet.clone())?,
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::{BlobError, MemBlobs};
    use crate::content::ResolveError;
    use crate::ids::ActorId;
    use crate::sheet::{ContentKind, PosOp};

    const FILE: FileId = 9;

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

    fn insert(pos: usize, bytes: &str) -> PosOp {
        PosOp::Insert {
            byte_pos: pos,
            bytes: bytes.as_bytes().to_vec(),
        }
    }

    fn meta(id: SheetId, parents: &[SheetId], mode: u32) -> Sheet {
        sheet(id, parents, SheetPayload::Meta { mode })
    }

    fn build(sheets: Vec<Sheet>) -> FileDag {
        let mut dag = FileDag::new(FILE);
        for sheet in sheets {
            dag.insert(sheet).unwrap();
        }
        dag
    }

    fn mask(ids: &[SheetId]) -> Mask {
        ids.iter().copied().collect()
    }

    fn sequential() -> FileDag {
        build(vec![
            text(1, &[], vec![insert(0, "a")]),
            text(2, &[1], vec![insert(1, "b")]),
            text(3, &[1, 2], vec![insert(2, "c")]),
        ])
    }

    #[test]
    fn horizon_is_the_greedy_prefix() {
        let dag = sequential();
        assert_eq!(horizon(&dag, &[mask(&[1, 2, 3])], 10), mask(&[1, 2, 3]));
        assert_eq!(horizon(&dag, &[mask(&[1, 2, 3])], 3), mask(&[1, 2]));
        // `1` is not retained in the only mask, so it may be dropped; `2` and
        // `3` still form a valid prefix.
        assert_eq!(horizon(&dag, &[mask(&[2, 3])], 10), mask(&[2, 3]));
    }

    #[test]
    fn horizon_stops_at_a_retained_non_common_sheet() {
        let dag = sequential();
        // `3` is retained but not common to every mask, so `H` stops at `2`.
        assert_eq!(
            horizon(&dag, &[mask(&[1, 2, 3]), mask(&[1, 2])], 10),
            mask(&[1, 2])
        );
    }

    #[test]
    fn horizon_stops_when_a_retained_sheet_lacks_a_candidate() {
        // Candidate `1` is rejected because retained Sheet 4's parents do not
        // contain it; no later candidate may pass it.
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            text(2, &[1], vec![insert(1, "b")]),
            text(3, &[1, 2], vec![insert(2, "c")]),
            text(4, &[2], vec![insert(1, "d")]),
        ]);
        assert!(horizon(&dag, &[mask(&[1, 2, 3, 4])], 10).is_empty());
    }

    #[test]
    fn horizon_with_no_retained_masks_takes_every_old_sheet() {
        let dag = sequential();
        assert_eq!(horizon(&dag, &[], 3), mask(&[1, 2]));
        assert_eq!(horizon(&dag, &[], 10), mask(&[1, 2, 3]));
        assert!(horizon(&dag, &[], 1).is_empty());
    }

    #[test]
    fn horizon_blocks_on_unknown_retained_ids() {
        let dag = sequential();
        assert!(horizon(&dag, &[mask(&[1, 99])], 10).is_empty());
    }

    #[test]
    fn plan_regenesis_preserves_a_sequential_prefix() {
        let dag = sequential();
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2, 3])];
        let h = horizon(&dag, &retained, 10);
        let plan = plan_regenesis(&dag, &blobs, &h, &retained).unwrap();
        assert_eq!(plan.base.id, 3);
        assert_eq!(plan.base.parents, Mask::new());
        assert_eq!(plan.base_bytes, b"abc");
        assert!(plan.dropped.is_empty());
        assert_eq!(plan.retained, vec![mask(&[3])]);
        assert!(plan.impossible_redos.is_empty());

        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        assert_eq!(new_dag.ids().collect::<Vec<_>>(), vec![3]);
        let mut blobs = blobs;
        blobs.put(&plan.base_bytes);
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(tree.project(&mask(&[3])), b"abc");
    }

    #[test]
    fn plan_regenesis_drops_old_sheets_and_reports_redos() {
        let dag = sequential();
        let blobs = MemBlobs::default();
        let retained = [mask(&[2, 3])];
        let h = horizon(&dag, &retained, 10);
        assert_eq!(h, mask(&[2, 3]));
        let plan = plan_regenesis(&dag, &blobs, &h, &retained).unwrap();
        assert_eq!(plan.base.id, 3);
        assert_eq!(plan.base_bytes, b"bc");
        assert_eq!(plan.dropped, mask(&[1]));
        assert_eq!(
            plan.impossible_redos,
            vec![DroppedSheet {
                id: 1,
                actor: 1,
                timestamp_ns: 1
            }]
        );
        assert_eq!(plan.retained, vec![mask(&[3])]);
        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        let mut blobs = blobs;
        blobs.put(&plan.base_bytes);
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(tree.project(&mask(&[3])), b"bc");
    }

    #[test]
    fn plan_regenesis_rewrites_surviving_parents() {
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            text(2, &[1], vec![insert(1, "b")]),
            text(3, &[1, 2], vec![insert(2, "c")]),
            text(4, &[1, 2, 3], vec![insert(3, "d")]),
            // Sheet 5 does not reference H at all; its parents are untouched.
            text(5, &[4], vec![insert(1, "e")]),
        ]);
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2, 3, 4])];
        let h = mask(&[1, 2]);
        let plan = plan_regenesis(&dag, &blobs, &h, &retained).unwrap();
        assert_eq!(plan.parents[&3], mask(&[2]));
        assert_eq!(plan.parents[&4], mask(&[2, 3]));
        assert!(!plan.parents.contains_key(&5));
        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        let mut blobs = blobs;
        blobs.put(&plan.base_bytes);
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(tree.project(&mask(&[2, 3, 4, 5])), b"abcde");
    }

    #[test]
    fn plan_regenesis_accepts_concurrent_descendants_in_stored_parents() {
        // Retained mask {1, 2} has one descendant; Sheet 4's parents add the
        // concurrent descendants 2 and 3. With (f) dropped this is an
        // ordinary accepted plan.
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            text(2, &[1], vec![insert(1, "b")]),
            text(3, &[1], vec![insert(1, "c")]),
            text(4, &[1, 2, 3], vec![insert(2, "d")]),
        ]);
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2])];
        let plan = plan_regenesis(&dag, &blobs, &mask(&[1]), &retained).unwrap();
        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        let mut new_blobs = blobs.clone();
        new_blobs.put(&plan.base_bytes);
        let old_tree = FugueTree::build(&dag, &dag.ids().collect(), &blobs).unwrap();
        let new_tree = FugueTree::build(&new_dag, &new_dag.ids().collect(), &new_blobs).unwrap();
        assert_eq!(
            old_tree.project(&retained[0]),
            new_tree.project(&plan.retained[0])
        );
        let old_parents = dag.get(4).unwrap().parents.clone();
        let new_parents = plan
            .parents
            .get(&4)
            .cloned()
            .unwrap_or_else(|| old_parents.clone());
        assert_eq!(
            old_tree.project(&old_parents),
            new_tree.project(&new_parents)
        );
    }

    #[test]
    fn plan_regenesis_preserves_the_horizon_mode() {
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            meta(2, &[1], 0o755),
        ]);
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2])];
        let h = horizon(&dag, &retained, 10);
        assert_eq!(h, mask(&[1, 2]));
        let plan = plan_regenesis(&dag, &blobs, &h, &retained).unwrap();
        assert_eq!(plan.base_mode, Some(0o755));
        assert_eq!(plan.base_bytes, b"a");
        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        assert_eq!(new_dag.base_mode(), Some(0o755));
        let mut blobs = blobs;
        blobs.put(&plan.base_bytes);
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(
            resolve(&new_dag, &tree, &mask(&[2]), &blobs).unwrap().mode,
            Some(0o755)
        );
    }

    #[test]
    fn plan_regenesis_carries_the_existing_base_mode() {
        let mut dag = sequential();
        dag.set_base_mode(Some(0o700));
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2, 3])];
        let h = horizon(&dag, &retained, 2);
        assert_eq!(h, mask(&[1]));
        let plan = plan_regenesis(&dag, &blobs, &h, &retained).unwrap();
        assert_eq!(plan.base_mode, Some(0o700));
        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        assert_eq!(new_dag.base_mode(), Some(0o700));
    }

    #[test]
    fn surviving_meta_overrides_the_inherited_base_mode() {
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            meta(2, &[1], 0o755),
            meta(3, &[1, 2], 0o644),
        ]);
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2, 3])];
        let h = horizon(&dag, &retained, 3);
        assert_eq!(h, mask(&[1, 2]));
        let plan = plan_regenesis(&dag, &blobs, &h, &retained).unwrap();
        assert_eq!(plan.base_mode, Some(0o755));
        assert_eq!(plan.parents[&3], mask(&[2]));
        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        assert_eq!(new_dag.base_mode(), Some(0o755));
        let mut blobs = blobs;
        blobs.put(&plan.base_bytes);
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(
            resolve(&new_dag, &tree, &mask(&[2, 3]), &blobs)
                .unwrap()
                .mode,
            Some(0o644)
        );
    }

    #[test]
    fn plan_regenesis_validates_the_horizon() {
        let dag = sequential();
        let blobs = MemBlobs::default();
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &Mask::new(), &[]),
            Err(RegenesisError::EmptyHorizon)
        ));
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[1, 99]), &[]),
            Err(RegenesisError::SheetNotInDag(99))
        ));
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[1, 2]), &[mask(&[1])]),
            Err(RegenesisError::RetainedMissingHorizon { index: 0 })
        ));
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[1]), &[mask(&[1, 99])]),
            Err(RegenesisError::RetainedUnknown {
                index: 0,
                sheet: 99
            })
        ));
        // `1` is below `max(H) = 2` and not in `H`, but a retained mask sees it.
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[2]), &[mask(&[1, 2])]),
            Err(RegenesisError::RetainedDropped { index: 0, sheet: 1 })
        ));
    }

    #[test]
    fn plan_regenesis_rejects_dropped_and_partial_parents() {
        let dag = sequential();
        let blobs = MemBlobs::default();
        // `1` is dropped but survives in sheet 3's parents.
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[2]), &[mask(&[2, 3])]),
            Err(RegenesisError::DroppedParent {
                sheet: 3,
                dropped: 1
            })
        ));
        // `3` sees part of `H = {1, 2}` but not all of it.
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            text(2, &[1], vec![insert(1, "b")]),
            text(3, &[2], vec![insert(1, "c")]),
        ]);
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[1, 2]), &[mask(&[1, 2, 3])]),
            Err(RegenesisError::PartialHorizonParents { sheet: 3 })
        ));
    }

    #[test]
    fn plan_regenesis_rejects_non_text_horizon_with_visible_text() {
        let mut blobs = MemBlobs::default();
        let binary = blobs.put(b"");
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            sheet(
                2,
                &[1],
                SheetPayload::Whole {
                    blob: binary,
                    size: 0,
                    kind: ContentKind::Binary,
                },
            ),
        ]);
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[1, 2]), &[mask(&[1, 2])]),
            Err(RegenesisError::NonTextHorizonHasText { .. })
        ));
    }

    #[test]
    fn plan_regenesis_reports_missing_kinds_and_blobs() {
        let blobs = MemBlobs::default();
        let dag = build(vec![sheet(1, &[], SheetPayload::Meta { mode: 0o644 })]);
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[1]), &[mask(&[1])]),
            Err(RegenesisError::Resolve(ResolveError::NoKindDefiningSheet))
        ));

        let missing = crate::blob::hash_bytes(b"gone");
        let dag = build(vec![sheet(
            1,
            &[],
            SheetPayload::Whole {
                blob: missing,
                size: 4,
                kind: ContentKind::Text,
            },
        )]);
        assert!(matches!(
            plan_regenesis(&dag, &blobs, &mask(&[1]), &[mask(&[1])]),
            Err(RegenesisError::Tree(TreeError::Blob(BlobError::Missing(found)))) if found == missing
        ));
    }

    #[test]
    fn plan_regenesis_accepts_concurrent_descendants() {
        let dag = build(vec![
            text(1, &[], vec![insert(0, "a")]),
            text(2, &[1], vec![insert(1, "b")]),
            text(3, &[1], vec![insert(1, "c")]),
        ]);
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2, 3])];
        let plan = plan_regenesis(&dag, &blobs, &mask(&[1]), &retained).unwrap();
        let new_dag = apply_regenesis(&dag, &plan).unwrap();
        let mut new_blobs = blobs.clone();
        new_blobs.put(&plan.base_bytes);
        let old_tree = FugueTree::build(&dag, &dag.ids().collect(), &blobs).unwrap();
        let new_tree = FugueTree::build(&new_dag, &new_dag.ids().collect(), &new_blobs).unwrap();
        assert_eq!(
            old_tree.project(&retained[0]),
            new_tree.project(&plan.retained[0])
        );
    }

    #[test]
    fn apply_regenesis_validates_the_plan() {
        let dag = sequential();
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2, 3])];
        let h = horizon(&dag, &retained, 10);
        let plan = plan_regenesis(&dag, &blobs, &h, &retained).unwrap();

        let mut wrong_file = plan.clone();
        wrong_file.file_id = 99;
        assert!(matches!(
            apply_regenesis(&dag, &wrong_file),
            Err(RegenesisError::WrongFile {
                plan: 99,
                dag: FILE
            })
        ));

        let mut wrong_base_file = plan.clone();
        wrong_base_file.base.file_id = 99;
        assert!(matches!(
            apply_regenesis(&dag, &wrong_base_file),
            Err(RegenesisError::BaseWrongFile {
                base: 99,
                dag: FILE
            })
        ));

        let mut wrong_base = plan.clone();
        wrong_base.base.id = 1;
        assert!(matches!(
            apply_regenesis(&dag, &wrong_base),
            Err(RegenesisError::BaseIdMismatch {
                base: 1,
                expected: 3
            })
        ));

        let mut empty = plan.clone();
        empty.horizon = Mask::new();
        assert!(matches!(
            apply_regenesis(&dag, &empty),
            Err(RegenesisError::EmptyHorizon)
        ));

        let mut unknown = plan.clone();
        unknown.parents.insert(99, Mask::new());
        assert!(matches!(
            apply_regenesis(&dag, &unknown),
            Err(RegenesisError::UnknownRewrite(99))
        ));

        let mut horizon_rewrite = plan;
        horizon_rewrite.parents.insert(3, Mask::new());
        assert!(matches!(
            apply_regenesis(&dag, &horizon_rewrite),
            Err(RegenesisError::UnknownRewrite(3))
        ));
    }
}
