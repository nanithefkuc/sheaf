//! Compaction of Sheet ranges (design §3.8.1–§3.8.2).
//!
//! Compaction squashes a member set `R` of one file's Sheets into a single
//! Sheet `S*` whose id is `max(R)` (§3.8.1). The planner produces the whole
//! rewrite as a [`CompactPlan`] — the result Sheet, the alias table
//! `R → S*`, the rewritten `parents` of every downstream Sheet, and the
//! rewritten retained masks — and [`apply_compaction`] materializes the new
//! [`FileDag`]. Nothing here writes a WAL record; the caller commits the plan
//! as `Compact { file, members, result }` (§3.8.1, §6.1).
//!
//! # Member sets and `parents`
//!
//! [`Sheet::parents`] is the full ON set at write time (§3.1), not a frontier.
//! A sequential run therefore has `S3.parents = {1, 2}` for `R = {2, 3}`.
//! §3.8.1 (c)/(d) speak of "every stored Sheet", but applying them to a
//! member's own `parents` would make every run longer than one Sheet illegal
//! (a member cannot contain itself, so its parents always contain a proper
//! subset of `R`). The preconditions are therefore checked on every stored
//! Sheet *outside* `R`; a `TextOps` member's `parents` are removed with it,
//! and its non-`R` part is exactly `P` by (b). A `Whole` member is different:
//! it may become the kept result of (g), so its `parents` must be `R`-free for
//! the drop to be safe, and (c) applies to it as well. Retained masks and all
//! non-member `parents` are checked for every stored Sheet, retained or not.
//!
//! # Content kinds (§3.8.1 (g))
//!
//! Two shapes compact:
//!
//! * all members are [`SheetPayload::TextOps`] — `S*` carries an
//!   origin-preserving squash from `project(P)` to `project(P ∪ R)` (see
//!   [`squash_payload`] for why the generic byte diff is not used);
//! * all members are [`SheetPayload::Whole`] with a non-[`ContentKind::Text`]
//!   kind — a whole-content LWW run. Its effective bytes are the highest
//!   member's blob, so the run compacts by keeping only the highest member
//!   (the result Sheet is that member, unchanged).
//!
//! `Meta` and `Whole{Text}` members split a range: they are refused rather
//! than compacted. A mix of `TextOps` and `Whole` members is refused too.
//!
//! # The (h) contiguity guard
//!
//! `S*` carries id `max(R)`, so every member's NodeKey moves to `max(R)`.
//! If a foreign Sheet of the same file has an id strictly between `min(R)`
//! and `max(R)`, the move crosses that key. In a mask that hides `R`, the
//! crossed key can swap sibling order (the persisted `2cc55716...` seed:
//! S9 → S* crosses S10), changing the projection even though (a)–(g) hold.
//! The planner refuses any such interleaved id as (h). Contiguity removes the
//! whole class: no foreign key can sit between the member keys, so moving
//! them to `max(R)` never crosses one.
//
// # Identity validation (defense in depth)
//
// After planning and before any record is written, [`validate_identity`]
// checks every retained mask and the `parents` of every stored Sheet that
// knows `R`: each visible byte's exact identity `(SheetId, op_index,
// byte_offset)` — `R`'s keys mapped through the plan's per-byte key map to
// the keys `S*` emits — must equal the pre-compaction identity sequence.
// Equal byte strings are not enough: identical bytes within one Sheet/op can
// trade places, and only the exact keys expose that (review R1-2).

use std::collections::{BTreeMap, HashMap};

use crate::blob::BlobSource;
use crate::content::resolve;
use crate::dag::{DagError, FileDag};
use crate::ids::{FileId, Lsn, SheetId};
use crate::mask::Mask;
use crate::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use crate::tree::{FugueTree, NodeKey, RunId, TreeError};

/// Where a mask that §3.8.1 (c)/(d) constrain came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CompactSite {
    /// The caller-supplied retained mask at this index (§3.8.3).
    Retained(usize),
    /// The stored [`Sheet::parents`] of this Sheet.
    Parents(SheetId),
}

impl std::fmt::Display for CompactSite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CompactSite::Retained(index) => write!(f, "retained mask #{index}"),
            CompactSite::Parents(sheet) => write!(f, "parents of sheet {sheet}"),
        }
    }
}

/// Why a member Sheet is not compactable under §3.8.1 (g).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnsupportedPayload {
    /// A `Meta` Sheet splits a range.
    Meta,
    /// A `Whole{Text}` Sheet splits a range.
    WholeText,
    /// `TextOps` and `Whole` members are mixed in one set.
    Mixed,
}

/// One violated §3.8.1 precondition, naming every Sheet involved.
///
/// [`check_compaction`] returns all of them, ordered by precondition
/// (a)–(g) and then by ascending SheetId.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CompactRefusal {
    /// The member set is empty; there is no `max(R)` to carry `S*`.
    #[error("compaction needs at least one member")]
    Empty,
    /// A member is not a stored Sheet of this DAG.
    #[error("member {sheet} is not in the DAG")]
    UnknownSheet { sheet: SheetId },
    /// (a) `sheet` is both a descendant of `descendant_of` and an ancestor of
    /// `ancestor_of`, so `R` is not convex.
    #[error(
        "(a) sheet {sheet} is a descendant of member {descendant_of} and an ancestor of member {ancestor_of}"
    )]
    NotConvex {
        sheet: SheetId,
        descendant_of: SheetId,
        ancestor_of: SheetId,
    },
    /// (b) `sheet`'s `parents` outside `R` differs from `reference`'s.
    #[error(
        "(b) sheet {sheet} has non-member parents {actual:?}, but {reference} has {expected:?}"
    )]
    NotSingleEntry {
        sheet: SheetId,
        reference: SheetId,
        expected: Mask,
        actual: Mask,
    },
    /// (c) `site` contains some but not all members.
    #[error("(c) {site} contains {present:?} but not all of the member set ({missing:?} missing)")]
    AllOrNone {
        site: CompactSite,
        present: Mask,
        missing: Mask,
    },
    /// (d) `sheet` is neither an ancestor nor a descendant of `R`, yet shares
    /// `site` with it.
    #[error("(d) sheet {sheet} is concurrent with the member set but shares {site}")]
    ConcurrencyExposure { site: CompactSite, sheet: SheetId },
    /// (e) a Chapter boundary falls strictly inside `R`'s Lsn span.
    #[error("(e) chapter boundary at Lsn {lsn} falls strictly inside the member span")]
    ChapterBoundary { lsn: Lsn },
    /// (g) `sheet` is a `Meta`, `Whole{Text}`, or mixed-kind member.
    #[error("(g) sheet {sheet} is not compactable: {payload:?}")]
    UnsupportedContent {
        sheet: SheetId,
        payload: UnsupportedPayload,
    },
    /// (h) `sheet` is not a member but its id lies strictly between
    /// `min(R)` and `max(R)`.
    ///
    /// `S*` carries `max(R)`, so the members' NodeKeys move to `max(R)`.
    /// A foreign key inside the member span would be crossed by that move,
    /// which can swap sibling order in a mask that hides `R`; §10.1 #6 would
    /// fail. §3.8.1 (a)–(g) do not exclude it.
    #[error(
        "(h) sheet {sheet} is outside the member set but lies strictly between min(R) and max(R)"
    )]
    NotContiguous { sheet: SheetId },
    /// §3.8.1 identity validation (defense in depth): a retained mask or the
    /// `parents` of a stored Sheet that knows `R` does not reproduce its
    /// per-byte identity sequence across the rewrite.
    #[error("identity sequence changed for {site}")]
    IdentityMismatch { site: CompactSite },
}

/// The §3.8.1 precondition a [`CompactRefusal`] belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CompactPrecondition {
    Convex,
    SingleEntry,
    AllOrNone,
    NoConcurrencyExposure,
    ChapterBoundary,
    ContentKind,
    Contiguous,
    /// §3.8.1 identity validation (defense in depth), run after planning.
    IdentityValidation,
    /// Not a numbered precondition: an empty or unknown member set.
    WellFormed,
}

impl CompactRefusal {
    /// Which §3.8.1 precondition this refusal reports.
    pub fn precondition(&self) -> CompactPrecondition {
        match self {
            CompactRefusal::Empty | CompactRefusal::UnknownSheet { .. } => {
                CompactPrecondition::WellFormed
            }
            CompactRefusal::NotConvex { .. } => CompactPrecondition::Convex,
            CompactRefusal::NotSingleEntry { .. } => CompactPrecondition::SingleEntry,
            CompactRefusal::AllOrNone { .. } => CompactPrecondition::AllOrNone,
            CompactRefusal::ConcurrencyExposure { .. } => {
                CompactPrecondition::NoConcurrencyExposure
            }
            CompactRefusal::ChapterBoundary { .. } => CompactPrecondition::ChapterBoundary,
            CompactRefusal::UnsupportedContent { .. } => CompactPrecondition::ContentKind,
            CompactRefusal::NotContiguous { .. } => CompactPrecondition::Contiguous,
            CompactRefusal::IdentityMismatch { .. } => {
                CompactPrecondition::IdentityValidation
            }
        }
    }
}

/// Which §3.8.1 result rule produced `S*`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CompactMode {
    /// `TextOps` squash: `S* = Sheet { id: max(R), parents: P,
    /// payload: TextOps(diff(project(P), project(P ∪ R))) }`.
    Squash,
    /// §3.8.1 (g): a `Whole` run on a `TextLww`/`Binary`/`Symlink` file keeps
    /// only its highest member.
    KeepHighest,
}

/// Everything a `Compact` transaction needs to write (§3.8.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactPlan {
    pub file_id: FileId,
    /// The member set `R`.
    pub members: Mask,
    /// The replacement Sheet `S*`; its id is `max(R)`.
    pub result: Sheet,
    pub mode: CompactMode,
    /// The alias table `R → S*` (§3.8.1): every removed id resolves to
    /// `result.id`. The entry for `max(R)` is the identity.
    pub aliases: BTreeMap<SheetId, SheetId>,
    /// Rewritten [`Sheet::parents`] for every stored non-member Sheet whose
    /// `parents` contained `R`: `R` is replaced by `{S*}`.
    pub parents: BTreeMap<SheetId, Mask>,
    /// Rewritten retained masks, parallel to the planner's input: masks that
    /// contained `R` replace it with `{S*}`.
    pub retained: Vec<Mask>,
    /// §3.8.4's per-byte key map for identity validation: each byte the
    /// result emits is mapped from its old `(SheetId, op_index,
    /// byte_offset)` identity to the key the result emits for it
    /// `(result.id, op_index, byte_offset)`. Bytes of untouched origins are
    /// absent: they retain their keys. Empty for [`CompactMode::KeepHighest`]
    /// (a whole-content run has no per-byte tree identity).
    pub key_map: BTreeMap<NodeKey, NodeKey>,
}

impl CompactPlan {
    /// Rewrite one mask by the same rule as the retained masks: replace all
    /// of `R` with `{S*}`. Returns `None` when `mask` contains only part of
    /// `R` (which §3.8.1 (c) forbids).
    pub fn rewrite_mask(&self, mask: &Mask) -> Option<Mask> {
        let present = mask.intersection(&self.members);
        if present.is_empty() {
            return Some(mask.clone());
        }
        if present != self.members {
            return None;
        }
        let mut out = mask.difference(&self.members);
        out.insert(self.result.id);
        Some(out)
    }
}

/// A planned compaction could not be built or applied.
#[derive(Debug, thiserror::Error)]
pub enum CompactError {
    /// §3.8.1 precondition(s) failed; the Vec is non-empty and ordered.
    #[error("compaction refused: {0:?}")]
    Refused(Vec<CompactRefusal>),
    #[error(transparent)]
    Tree(#[from] TreeError),
    #[error(transparent)]
    Dag(#[from] DagError),
    /// The plan belongs to another file.
    #[error("plan is for file {plan}, but the DAG is for file {dag}")]
    WrongFile { plan: FileId, dag: FileId },
    /// `S*` does not carry `max(R)`.
    #[error("plan result id {result} is not max(R) = {expected}")]
    ResultIdMismatch { result: SheetId, expected: SheetId },
    /// `S*` belongs to another file.
    #[error("plan result belongs to file {result}, but the DAG is for file {dag}")]
    ResultWrongFile { result: FileId, dag: FileId },
    /// A rewrite names a Sheet that is a member or is not stored.
    #[error("plan rewrites parents of {0}, which is not a stored non-member sheet")]
    UnknownRewrite(SheetId),
}

/// Strict ancestors and descendants of `R` within one file, with a witness
/// member for each.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemberAncestry {
    /// Sheets outside `R` that are ancestors of a member.
    pub(crate) ancestors: Mask,
    /// Sheets outside `R` that are descendants of a member.
    pub(crate) descendants: Mask,
    /// For a descendant, a member that is its ancestor.
    pub(crate) descendant_of: HashMap<SheetId, SheetId>,
    /// For an ancestor, a member that is its descendant.
    pub(crate) ancestor_of: HashMap<SheetId, SheetId>,
}

/// Compute [`MemberAncestry`] for `members`.
///
/// Ids are a topological order (§3.1), so one ascending pass finds
/// descendants and one descending pass finds ancestors.
pub(crate) fn member_ancestry(dag: &FileDag, members: &Mask) -> MemberAncestry {
    let mut ancestry = MemberAncestry::default();
    for sheet in dag.iter() {
        if members.contains(sheet.id) {
            continue;
        }
        let mut witness = None;
        for parent in sheet.parents.iter() {
            if members.contains(parent) {
                witness = Some(parent);
                break;
            }
        }
        if witness.is_none() {
            for parent in sheet.parents.iter() {
                if let Some(&member) = ancestry.descendant_of.get(&parent) {
                    witness = Some(member);
                    break;
                }
            }
        }
        if let Some(member) = witness {
            ancestry.descendants.insert(sheet.id);
            ancestry.descendant_of.insert(sheet.id, member);
        }
    }

    for sheet in dag.iter().rev() {
        let witness = if members.contains(sheet.id) {
            Some(sheet.id)
        } else {
            ancestry.ancestor_of.get(&sheet.id).copied()
        };
        let Some(member) = witness else {
            continue;
        };
        for parent in sheet.parents.iter() {
            if members.contains(parent) {
                continue;
            }
            ancestry.ancestors.insert(parent);
            ancestry.ancestor_of.entry(parent).or_insert(member);
        }
    }
    ancestry
}

/// Build an origin-preserving squash payload: turn `project(P)` into
/// `project(P ∪ R)` without ever re-inserting a byte that came from `P`.
///
/// §3.8.1's result rule says `payload: two_pass_diff(project(P),
/// project(P ∪ R))`, but §3.3's byte diff is free to realign unchanged text
/// across origins: squashing `"\nzbc"` → `"\nzbcbc"` may delete `"zbc"` and
/// re-insert `"zbcbc"`. Every re-inserted byte then acquires `S*`'s origin, so
/// a mask that contains `R` but not the original ancestor's origin changes
/// its projection — violating §10.1 #6. This helper instead walks the tree
/// once and emits exactly the bytes that are visible from `R` in
/// `project(P ∪ R)` as inserts, and exactly the `P` bytes hidden by `R` as
/// deletes. The resulting payload is still a valid diff of the two
/// projections, and for every mask containing `R` it preserves both the byte
/// sequence and each byte's visibility.
///
/// # Emission order
///
/// Inserts are emitted first, at their `T`-relative positions while every
/// `P`-visible byte is still present; the `P` deletes follow, highest
/// position first, in the post-insert document. Emitting a delete before an
/// insert at the same cursor re-anchors an `R` insert that sat *after* a
/// deleted `P` span in `T` to *before* it in `T'` — visible whenever a mask
/// excludes `R` but contains a downstream insert (see
/// `compact_examples.rs::review_emission_order`).
///
/// The second return value is §3.8.4's per-byte key map: each byte the
/// result emits is recorded as `old identity -> the key the result emits
/// for it`. The walk sees every byte's exact old identity (its span's
/// NodeKey plus its index within the span), so the map is exact per byte,
/// not per Sheet: identical bytes within one op that trade places are
/// distinguishable. Untouched origins are absent from the map: they retain
/// their keys.
fn squash_payload(
    tree: &FugueTree,
    p: &Mask,
    union: &Mask,
    result: SheetId,
) -> (Vec<PosOp>, BTreeMap<NodeKey, NodeKey>) {
    let mut ops: Vec<PosOp> = Vec::new();
    // Position in the post-insert document (all `P`-visible bytes plus every
    // visible `R` byte) and the accumulated `P`-visible bytes.
    let mut after_pos = 0usize;
    let mut before_pos = 0usize;
    // One entry per original insert run of `R`: `(first T position, bytes,
    // per-byte old identity keys)`. The keys run parallel to the bytes: the
    // m-th byte of a run is the m-th recorded key. Keeping runs separate
    // preserves their anchors and `last_byte` for hazard detection; merging
    // them would make a surviving fragment inherit an unrelated run's
    // anchor.
    let mut runs: Vec<(usize, Vec<u8>, Vec<NodeKey>)> = Vec::new();
    let mut run_index: HashMap<RunId, usize> = HashMap::new();
    // `(position in the post-insert document, length)` for `P` bytes hidden
    // by `R`, ascending.
    let mut deletes: Vec<(usize, usize)> = Vec::new();

    for span in tree.spans() {
        if p.contains(span.origin) {
            if !span.visible(p) {
                continue;
            }
            if !span.visible(union) {
                deletes.push((after_pos, span.len()));
            }
            before_pos += span.len();
            after_pos += span.len();
        } else if union.contains(span.origin) && span.visible(union) {
            let keys = span.bytes.iter().enumerate().map(|(i, _)| NodeKey {
                origin_sheet: span.origin,
                op_index: span.key.op_index,
                byte_offset: span.key.byte_offset + i as u32,
            });
            match run_index.get(&span.run) {
                Some(&index) => {
                    runs[index].1.extend_from_slice(span.bytes);
                    runs[index].2.extend(keys);
                }
                None => {
                    run_index.insert(span.run, runs.len());
                    runs.push((after_pos, span.bytes.to_vec(), keys.collect()));
                }
            }
            after_pos += span.len();
        }
    }
    debug_assert_eq!(
        after_pos,
        before_pos + runs.iter().map(|(_, bytes, _)| bytes.len()).sum::<usize>()
    );

    // Emit every surviving run at its T-relative start. Runs that begin at
    // the same position are emitted in T order with cumulative offsets, so
    // the later one lands after the earlier one rather than before it. Each
    // emitted Insert op records its bytes' old identities: byte `m` of the
    // op at payload index `j` is keyed `(result, j, m)` in the post tree.
    let mut key_map: BTreeMap<NodeKey, NodeKey> = BTreeMap::new();
    let mut index = 0;
    while index < runs.len() {
        let start = runs[index].0;
        let mut offset = 0usize;
        while index < runs.len() && runs[index].0 == start {
            let (bytes, keys) = {
                let entry = &mut runs[index];
                (std::mem::take(&mut entry.1), std::mem::take(&mut entry.2))
            };
            let byte_pos = start + offset;
            offset += bytes.len();
            let op_index = ops.len() as u32;
            for (m, &old) in keys.iter().enumerate() {
                key_map.insert(
                    old,
                    NodeKey {
                        origin_sheet: result,
                        op_index,
                        byte_offset: m as u32,
                    },
                );
            }
            ops.push(PosOp::Insert { byte_pos, bytes });
            index += 1;
        }
    }

    // Deletes are positioned in the post-insert document; highest position
    // first keeps every lower position valid.
    deletes.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
    for (byte_pos, byte_len) in deletes {
        ops.push(PosOp::Delete { byte_pos, byte_len });
    }
    (ops, key_map)
}

/// The `P` of §3.8.1 (b): every member's `parents` restricted to non-members.
fn entry_parents(dag: &FileDag, members: &Mask) -> Mask {
    let reference = members
        .min()
        .expect("the caller checked that the member set is non-empty");
    let sheet = dag
        .get(reference)
        .expect("the caller checked that every member is stored");
    sheet.parents.difference(members)
}

/// Check every §3.8.1 precondition for compacting `members`.
///
/// `retained` are the caller's retained masks (§3.8.3): live View masks,
/// Branch masks, and masks at pinned or recent Chapters. `chapter_lsns` are
/// Chapter boundary Lsns; a boundary in `[min(R), max(R))` (separating members
/// under `(start, end]` chapter spans) is refused unless `merge_chapters` is set.
///
/// The returned refusals are ordered by precondition, then by ascending
/// SheetId (and retained-mask index).
pub fn check_compaction(
    dag: &FileDag,
    members: &Mask,
    retained: &[Mask],
    chapter_lsns: &[Lsn],
    merge_chapters: bool,
) -> Result<(), Vec<CompactRefusal>> {
    if members.is_empty() {
        return Err(vec![CompactRefusal::Empty]);
    }
    let unknown: Vec<SheetId> = members.iter().filter(|id| !dag.contains(*id)).collect();
    if !unknown.is_empty() {
        return Err(unknown
            .into_iter()
            .map(|sheet| CompactRefusal::UnknownSheet { sheet })
            .collect());
    }

    let ancestry = member_ancestry(dag, members);
    let mut refusals = Vec::new();

    // (a) Convex: no non-member is both a descendant and an ancestor.
    for sheet in ancestry
        .ancestors
        .intersection(&ancestry.descendants)
        .iter()
    {
        refusals.push(CompactRefusal::NotConvex {
            sheet,
            descendant_of: ancestry.descendant_of[&sheet],
            ancestor_of: ancestry.ancestor_of[&sheet],
        });
    }

    // (b) Single entry: the non-member part of every member's parents is P.
    let reference = members.min().expect("checked non-empty");
    let expected = entry_parents(dag, members);
    for sheet in members.iter() {
        let actual = dag
            .get(sheet)
            .expect("members were checked to be stored")
            .parents
            .difference(members);
        if actual != expected {
            refusals.push(CompactRefusal::NotSingleEntry {
                sheet,
                reference,
                expected: expected.clone(),
                actual,
            });
        }
    }

    // (c) All-or-none on retained masks and on non-member stored parents.
    for (index, mask) in retained.iter().enumerate() {
        let present = mask.intersection(members);
        let missing = members.difference(mask);
        if !present.is_empty() && !missing.is_empty() {
            refusals.push(CompactRefusal::AllOrNone {
                site: CompactSite::Retained(index),
                present,
                missing,
            });
        }
    }
    for sheet in dag.iter() {
        // A `TextOps` member's parents name its prepare version inside the
        // range and are dropped with it; every other stored Sheet — including
        // a `Whole` member, which may become the kept result of §3.8.1 (g) —
        // must see all of R or none.
        if members.contains(sheet.id) && matches!(sheet.payload, SheetPayload::TextOps(_)) {
            continue;
        }
        let present = sheet.parents.intersection(members);
        let missing = members.difference(&sheet.parents);
        if !present.is_empty() && !missing.is_empty() {
            refusals.push(CompactRefusal::AllOrNone {
                site: CompactSite::Parents(sheet.id),
                present,
                missing,
            });
        }
    }

    // (d) No concurrency exposure: a Sheet *knows* `R` if any member of `R`
    // is in its `Known` set (§3.4) — exactly the descendants of `R`. No
    // retained mask and no stored `parents` may contain a Sheet concurrent
    // with `R` together with any member of `R` or any Sheet that knows `R`.
    // A prepare mask that mixes a concurrent Sheet with `R`'s descendants,
    // even with every member of `R` OFF, positions its Sheet's ops against
    // an interleaving that compaction changes (review R1-2: the retained
    // mask {1,2,3,4,6,7} must not become `qAx`).
    let concurrent: Mask = dag
        .ids()
        .filter(|id| {
            !members.contains(*id)
                && !ancestry.ancestors.contains(*id)
                && !ancestry.descendants.contains(*id)
        })
        .collect();
    let knowers: Mask = dag
        .ids()
        .filter(|id| {
            dag.known(*id)
                .is_some_and(|known| !known.intersection(members).is_empty())
        })
        .collect();
    let exposure = |site: CompactSite, mask: &Mask, refusals: &mut Vec<CompactRefusal>| {
        let mixed = !concurrent.is_disjoint(mask) && !knowers.union(members).is_disjoint(mask);
        if !mixed {
            return;
        }
        for sheet in mask.iter().filter(|id| concurrent.contains(*id)) {
            refusals.push(CompactRefusal::ConcurrencyExposure {
                site,
                sheet,
            });
        }
    };
    for (index, mask) in retained.iter().enumerate() {
        exposure(CompactSite::Retained(index), mask, &mut refusals);
    }
    for sheet in dag.iter() {
        exposure(CompactSite::Parents(sheet.id), &sheet.parents, &mut refusals);
    }

    // (e) Chapter boundaries separating members of R under `(start, end]` spans.
    if !merge_chapters {
        let min = members.min().expect("checked non-empty");
        let max = members.max().expect("checked non-empty");
        let mut boundaries: Vec<Lsn> = chapter_lsns
            .iter()
            .copied()
            .filter(|lsn| min <= *lsn && *lsn < max)
            .collect();
        boundaries.sort_unstable();
        boundaries.dedup();
        for lsn in boundaries {
            refusals.push(CompactRefusal::ChapterBoundary { lsn });
        }
    }

    // (g) Content kind.
    let mut class: Option<CompactMode> = None;
    for sheet_id in members.iter() {
        let sheet = dag
            .get(sheet_id)
            .expect("members were checked to be stored");
        let member_class = match &sheet.payload {
            SheetPayload::TextOps(_) => CompactMode::Squash,
            SheetPayload::Whole { kind, .. } => match kind {
                ContentKind::Text => {
                    refusals.push(CompactRefusal::UnsupportedContent {
                        sheet: sheet_id,
                        payload: UnsupportedPayload::WholeText,
                    });
                    continue;
                }
                _ => CompactMode::KeepHighest,
            },
            SheetPayload::Meta { .. } => {
                refusals.push(CompactRefusal::UnsupportedContent {
                    sheet: sheet_id,
                    payload: UnsupportedPayload::Meta,
                });
                continue;
            }
        };
        match class {
            None => class = Some(member_class),
            Some(expected) if expected != member_class => {
                refusals.push(CompactRefusal::UnsupportedContent {
                    sheet: sheet_id,
                    payload: UnsupportedPayload::Mixed,
                });
            }
            Some(_) => {}
        }
    }

    // (h) Contiguity: no foreign Sheet id strictly inside `R`'s id span.
    // `S*` carries `max(R)`, so every member's NodeKey moves to `max(R)`; a
    // foreign key between `min(R)` and `max(R)` would be crossed, which can
    // swap sibling order in a mask that hides `R` (§10.1 #6). The guard is
    // global (it does not depend on the caller's retained masks): a future
    // mask could expose the flip.
    let min = members.min().expect("checked non-empty");
    let max = members.max().expect("checked non-empty");
    for sheet in dag.ids() {
        if !members.contains(sheet) && min < sheet && sheet < max {
            refusals.push(CompactRefusal::NotContiguous { sheet });
        }
    }

    if refusals.is_empty() {
        Ok(())
    } else {
        Err(refusals)
    }
}

/// Plan the compaction of `members` (§3.8.1).
///
/// The plan is built over the closure of `P ∪ R` with
/// [`FugueTree::build`], so the caller only supplies a [`BlobSource`]. On
/// success every §3.8.1 precondition held; otherwise the error is
/// [`CompactError::Refused`] with the structured refusal list.
pub fn plan_compaction(
    dag: &FileDag,
    blobs: &dyn BlobSource,
    members: &Mask,
    retained: &[Mask],
    chapter_lsns: &[Lsn],
    merge_chapters: bool,
) -> Result<CompactPlan, CompactError> {
    plan_compaction_inner(dag, blobs, members, retained, chapter_lsns, merge_chapters)
}

fn plan_compaction_inner(
    dag: &FileDag,
    blobs: &dyn BlobSource,
    members: &Mask,
    retained: &[Mask],
    chapter_lsns: &[Lsn],
    merge_chapters: bool,
) -> Result<CompactPlan, CompactError> {
    check_compaction(dag, members, retained, chapter_lsns, merge_chapters)
        .map_err(CompactError::Refused)?;

    let max_id = members.max().expect("check rejects empty member sets");
    let max_sheet = dag
        .get(max_id)
        .expect("check rejects members outside the DAG");
    let entry = entry_parents(dag, members);

    let (result, mode, key_map) = match &max_sheet.payload {
        SheetPayload::TextOps(_) => {
            let mut replay_mask = entry.clone();
            replay_mask.extend(members.iter());
            let replay = dag.closure(&replay_mask);
            let tree = FugueTree::build(dag, &replay, blobs)?;
            let (payload, key_map) = squash_payload(&tree, &entry, &replay_mask, max_id);
            (
                Sheet {
                    id: max_id,
                    file_id: dag.file_id(),
                    parents: entry.clone(),
                    actor: max_sheet.actor,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns: max_sheet.timestamp_ns,
                    payload: SheetPayload::TextOps(payload),
                },
                CompactMode::Squash,
                key_map,
            )
        }
        SheetPayload::Whole { kind, .. } if *kind != ContentKind::Text => {
            // §3.8.1 (g): the run keeps its highest member. (b) and (c) force
            // that member's parents to be exactly P: it cannot name itself,
            // so it cannot contain all of R.
            debug_assert_eq!(max_sheet.parents, entry);
            let mut kept = max_sheet.clone();
            kept.parents = entry.clone();
            // A whole-content run has no per-byte tree identity: the kept
            // member's blob is the entire content, unchanged.
            (kept, CompactMode::KeepHighest, BTreeMap::new())
        }
        // `check_compaction` already refused these.
        SheetPayload::Whole { .. } | SheetPayload::Meta { .. } => {
            unreachable!("check_compaction refuses Meta and Whole{{Text}} members")
        }
    };

    let aliases: BTreeMap<SheetId, SheetId> = members.iter().map(|id| (id, result.id)).collect();
    let mut parents = BTreeMap::new();
    for sheet in dag.iter() {
        if members.contains(sheet.id) || !members.is_subset(&sheet.parents) {
            continue;
        }
        let mut rewritten = sheet.parents.difference(members);
        rewritten.insert(result.id);
        parents.insert(sheet.id, rewritten);
    }
    let rewritten_retained = retained
        .iter()
        .map(|mask| {
            if members.is_subset(mask) {
                let mut rewritten = mask.difference(members);
                rewritten.insert(result.id);
                rewritten
            } else {
                mask.clone()
            }
        })
        .collect();

    let plan = CompactPlan {
        file_id: dag.file_id(),
        members: members.clone(),
        result,
        mode,
        aliases: aliases.clone(),
        parents,
        retained: rewritten_retained,
        key_map,
    };
    // §3.8.1 identity validation (defense in depth): after planning, before
    // any record is written.
    validate_identity(dag, blobs, members, retained, &plan)?;
    Ok(plan)
}

/// Materialize a [`CompactPlan`] as a new [`FileDag`].
///
/// Every Sheet is re-inserted through [`FileDag::insert`], so a plan whose
/// rewritten parents name a dropped or unknown Sheet is reported as a
/// [`DagError`] rather than producing an invalid DAG.
pub fn apply_compaction(dag: &FileDag, plan: &CompactPlan) -> Result<FileDag, CompactError> {
    if plan.file_id != dag.file_id() {
        return Err(CompactError::WrongFile {
            plan: plan.file_id,
            dag: dag.file_id(),
        });
    }
    if plan.result.file_id != dag.file_id() {
        return Err(CompactError::ResultWrongFile {
            result: plan.result.file_id,
            dag: dag.file_id(),
        });
    }
    let Some(max_member) = plan.members.max() else {
        return Err(CompactError::Refused(vec![CompactRefusal::Empty]));
    };
    if plan.result.id != max_member {
        return Err(CompactError::ResultIdMismatch {
            result: plan.result.id,
            expected: max_member,
        });
    }
    for sheet in plan.parents.keys() {
        if !dag.contains(*sheet) || plan.members.contains(*sheet) {
            return Err(CompactError::UnknownRewrite(*sheet));
        }
    }

    let mut out = FileDag::new(dag.file_id());
    // Compaction does not change the file's inherited mode (§3.8.3).
    out.set_base_mode(dag.base_mode());
    for sheet in dag.iter() {
        if plan.members.contains(sheet.id) {
            if sheet.id == max_member {
                out.insert(plan.result.clone())?;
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

/// The per-byte identity sequence of `mask`'s projection: each visible byte
/// paired with its exact identity `(SheetId, op_index, byte_offset)` — the
/// byte's offset within the inserting op of its origin Sheet (§3.8.4's key
/// shape, derived from each span's NodeKey). `key_map` maps each replaced
/// Sheet's old keys to the keys the replacement emits for those bytes;
/// bytes of untouched origins are absent from `key_map` and retain their
/// keys. Equal byte strings are not enough: identical bytes within one
/// Sheet/op can trade places, and only the exact keys expose that.
pub(crate) fn identity_sequence(
    tree: &FugueTree,
    mask: &Mask,
    key_map: &BTreeMap<NodeKey, NodeKey>,
) -> Vec<(u8, NodeKey)> {
    let mut out = Vec::new();
    for span in tree.spans() {
        if !span.visible(mask) {
            continue;
        }
        for (i, &byte) in span.bytes.iter().enumerate() {
            let key = NodeKey {
                origin_sheet: span.origin,
                op_index: span.key.op_index,
                byte_offset: span.key.byte_offset + i as u32,
            };
            out.push((byte, key_map.get(&key).copied().unwrap_or(key)));
        }
    }
    out
}

/// §3.8.1 identity validation (defense in depth), run after planning and
/// before any record is written.
///
/// Checks every retained mask and the `parents` of every stored non-member
/// Sheet that knows `R`: the identity sequence — each visible byte with its
/// exact `(SheetId, op_index, byte_offset)` key, `R`'s keys mapped through
/// the plan's per-byte key map to the keys `S*` emits — must equal the
/// pre-compaction one, and the resolved kind and mode must agree. A mismatch
/// refuses the compaction.
fn validate_identity(
    dag: &FileDag,
    blobs: &dyn BlobSource,
    members: &Mask,
    retained: &[Mask],
    plan: &CompactPlan,
) -> Result<(), CompactError> {
    let mut sites: Vec<(CompactSite, Mask)> = retained
        .iter()
        .enumerate()
        .map(|(index, mask)| (CompactSite::Retained(index), mask.clone()))
        .collect();
    for sheet in dag.iter() {
        if members.contains(sheet.id) {
            continue;
        }
        let knows = dag
            .known(sheet.id)
            .is_some_and(|known| !known.intersection(members).is_empty());
        if knows {
            sites.push((CompactSite::Parents(sheet.id), sheet.parents.clone()));
        }
    }
    if sites.is_empty() {
        return Ok(());
    }
    let union: Mask = sites
        .iter()
        .fold(Mask::new(), |acc, (_, mask)| acc.union(mask))
        .union(members);
    let pre_tree = FugueTree::build(dag, &dag.closure(&union), blobs)?;
    let new_dag = apply_compaction(dag, plan)?;
    let mut post_union = union.difference(members);
    post_union.insert(plan.result.id);
    let post_tree = FugueTree::build(&new_dag, &new_dag.closure(&post_union), blobs)?;

    for (site, mask) in sites {
        // (c) guarantees every site mask contains all of `R` or none of it.
        let aliased = if members.is_subset(&mask) {
            let mut out = mask.difference(members);
            out.insert(plan.result.id);
            out
        } else {
            mask.clone()
        };
        let before = identity_sequence(&pre_tree, &mask, &plan.key_map);
        let after = identity_sequence(&post_tree, &aliased, &BTreeMap::new());
        if before != after {
            return Err(CompactError::Refused(vec![CompactRefusal::IdentityMismatch { site }]));
        }
        if mask.is_empty() {
            continue;
        }
        let resolved_before = resolve(dag, &pre_tree, &mask, blobs);
        let resolved_after = resolve(&new_dag, &post_tree, &aliased, blobs);
        match (resolved_before, resolved_after) {
            (Ok(before), Ok(after)) if before.kind == after.kind && before.mode == after.mode => {}
            (Err(_), Err(_)) => {}
            _ => {
                return Err(CompactError::Refused(vec![CompactRefusal::IdentityMismatch { site }]));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::{BlobError, MemBlobs};
    use crate::ids::ActorId;

    const FILE: FileId = 5;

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

    fn delete(pos: usize, len: usize) -> PosOp {
        PosOp::Delete {
            byte_pos: pos,
            byte_len: len,
        }
    }

    fn dag(sheets: Vec<Sheet>) -> FileDag {
        let mut dag = FileDag::new(FILE);
        for sheet in sheets {
            dag.insert(sheet).unwrap();
        }
        dag
    }

    fn mask(ids: &[SheetId]) -> Mask {
        ids.iter().copied().collect()
    }

    #[test]
    fn precondition_mapping_is_complete() {
        let cases = [
            (CompactRefusal::Empty, CompactPrecondition::WellFormed),
            (
                CompactRefusal::UnknownSheet { sheet: 1 },
                CompactPrecondition::WellFormed,
            ),
            (
                CompactRefusal::NotConvex {
                    sheet: 1,
                    descendant_of: 2,
                    ancestor_of: 3,
                },
                CompactPrecondition::Convex,
            ),
            (
                CompactRefusal::NotSingleEntry {
                    sheet: 1,
                    reference: 2,
                    expected: Mask::new(),
                    actual: Mask::new(),
                },
                CompactPrecondition::SingleEntry,
            ),
            (
                CompactRefusal::AllOrNone {
                    site: CompactSite::Retained(0),
                    present: Mask::new(),
                    missing: Mask::new(),
                },
                CompactPrecondition::AllOrNone,
            ),
            (
                CompactRefusal::ConcurrencyExposure {
                    site: CompactSite::Parents(1),
                    sheet: 2,
                },
                CompactPrecondition::NoConcurrencyExposure,
            ),
            (
                CompactRefusal::ChapterBoundary { lsn: 1 },
                CompactPrecondition::ChapterBoundary,
            ),
            (
                CompactRefusal::UnsupportedContent {
                    sheet: 1,
                    payload: UnsupportedPayload::Meta,
                },
                CompactPrecondition::ContentKind,
            ),
            (
                CompactRefusal::NotContiguous { sheet: 1 },
                CompactPrecondition::Contiguous,
            ),
            (
                CompactRefusal::IdentityMismatch {
                    site: CompactSite::Retained(0),
                },
                CompactPrecondition::IdentityValidation,
            ),
        ];
        for (refusal, expected) in cases {
            assert_eq!(refusal.precondition(), expected, "{refusal:?}");
        }
    }

    #[test]
    fn site_display_is_stable() {
        assert_eq!(CompactSite::Retained(2).to_string(), "retained mask #2");
        assert_eq!(CompactSite::Parents(7).to_string(), "parents of sheet 7");
    }

    #[test]
    fn member_ancestry_handles_nested_members() {
        let dag = dag(vec![
            text(1, &[], vec![insert(0, "a")]),
            text(2, &[1], vec![insert(1, "b")]),
            text(3, &[1], vec![insert(1, "c")]),
            text(4, &[2], vec![insert(2, "d")]),
            text(5, &[4], vec![insert(3, "e")]),
        ]);
        let ancestry = member_ancestry(&dag, &mask(&[2, 4]));
        assert_eq!(ancestry.ancestors, mask(&[1]));
        assert_eq!(ancestry.descendants, mask(&[5]));
        assert_eq!(ancestry.descendant_of[&5], 4);
        assert_eq!(ancestry.ancestor_of[&1], 2);
    }

    #[test]
    fn squash_payload_emits_deletes_and_inserts() {
        let dag = dag(vec![
            text(1, &[], vec![insert(0, "abc")]),
            text(2, &[1], vec![delete(1, 1)]),
            text(3, &[1, 2], vec![insert(1, "X")]),
        ]);
        let blobs = MemBlobs::default();
        let plan = plan_compaction(&dag, &blobs, &mask(&[2, 3]), &[], &[], false).unwrap();
        // Inserts first at their T-relative position, then the P delete at
        // its post-insert position.
        assert_eq!(
            plan.result.payload,
            SheetPayload::TextOps(vec![insert(1, "X"), delete(2, 1)])
        );
        let new_dag = apply_compaction(&dag, &plan).unwrap();
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(tree.project(&mask(&[1, 3])), b"aXc");
    }

    #[test]
    fn squash_extends_a_run_split_by_another_member() {
        let dag = dag(vec![
            text(1, &[], vec![insert(0, "ab")]),
            text(2, &[1], vec![insert(1, "XY")]),
            text(3, &[1, 2], vec![insert(2, "u")]),
        ]);
        let blobs = MemBlobs::default();
        let plan = plan_compaction(&dag, &blobs, &mask(&[2, 3]), &[], &[], false).unwrap();
        assert_eq!(
            plan.result.payload,
            SheetPayload::TextOps(vec![insert(1, "XY"), insert(2, "u")])
        );
        let new_dag = apply_compaction(&dag, &plan).unwrap();
        let old_tree = FugueTree::build(&dag, &dag.ids().collect(), &blobs).unwrap();
        let new_tree = FugueTree::build(&new_dag, &new_dag.ids().collect(), &blobs).unwrap();
        assert_eq!(old_tree.project(&mask(&[1, 2, 3])), b"aXuYb");
        assert_eq!(new_tree.project(&mask(&[1, plan.result.id])), b"aXuYb");
    }

    #[test]
    fn plan_propagates_tree_errors() {
        // `P` contains a `Whole{Text}` whose blob is absent.
        let missing = crate::blob::hash_bytes(b"gone");
        let dag = dag(vec![
            sheet(
                1,
                &[],
                SheetPayload::Whole {
                    blob: missing,
                    size: 4,
                    kind: ContentKind::Text,
                },
            ),
            text(2, &[1], vec![insert(4, "!")]),
        ]);
        let blobs = MemBlobs::default();
        assert!(matches!(
            plan_compaction(&dag, &blobs, &mask(&[2]), &[], &[], false),
            Err(CompactError::Tree(TreeError::Blob(BlobError::Missing(found)))) if found == missing
        ));
    }

    #[test]
    fn check_rejects_unknown_members_before_any_other_work() {
        let dag = dag(vec![text(1, &[], vec![insert(0, "a")])]);
        assert_eq!(
            check_compaction(&dag, &mask(&[1, 9]), &[], &[], false),
            Err(vec![CompactRefusal::UnknownSheet { sheet: 9 }])
        );
    }

    #[test]
    fn plan_wraps_refusals() {
        let dag = dag(vec![text(1, &[], vec![insert(0, "a")])]);
        let blobs = MemBlobs::default();
        assert!(matches!(
            plan_compaction(&dag, &blobs, &Mask::new(), &[], &[], false),
            Err(CompactError::Refused(refusals)) if refusals == vec![CompactRefusal::Empty]
        ));
    }

    #[test]
    fn squash_skips_p_bytes_hidden_within_p_and_clones_unrelated_masks() {
        // `2` hides `1`'s `"b"` inside P; `3` (the only member) inserts `"X"`.
        let dag = dag(vec![
            text(1, &[], vec![insert(0, "abc")]),
            text(2, &[1], vec![delete(1, 1)]),
            text(3, &[1, 2], vec![insert(1, "X")]),
        ]);
        let blobs = MemBlobs::default();
        let retained = [mask(&[1, 2])];
        let plan = plan_compaction(&dag, &blobs, &mask(&[3]), &retained, &[], false).unwrap();
        assert_eq!(
            plan.result.payload,
            SheetPayload::TextOps(vec![insert(1, "X")])
        );
        // A retained mask that does not contain R is copied unchanged.
        assert_eq!(plan.retained, vec![mask(&[1, 2])]);
        let new_dag = apply_compaction(&dag, &plan).unwrap();
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(tree.project(&mask(&[1, 2, 3])), b"aXc");
    }

    #[test]
    fn apply_preserves_the_inherited_base_mode() {
        let mut dag = dag(vec![
            text(1, &[], vec![insert(0, "ab")]),
            text(2, &[1], vec![insert(1, "X")]),
        ]);
        dag.set_base_mode(Some(0o700));
        let blobs = MemBlobs::default();
        let plan = plan_compaction(&dag, &blobs, &mask(&[2]), &[], &[], false).unwrap();
        let new_dag = apply_compaction(&dag, &plan).unwrap();
        assert_eq!(new_dag.base_mode(), Some(0o700));
    }

    #[test]
    fn squash_keeps_concurrent_member_runs_separate() {
        // 2 and 3 are concurrent inserts at one origin. Their runs stay
        // separate so each keeps its own anchor/last-byte metadata.
        let dag = dag(vec![
            text(1, &[], vec![insert(0, "ab")]),
            text(2, &[1], vec![insert(1, "X")]),
            text(3, &[1], vec![insert(1, "Y")]),
        ]);
        let blobs = MemBlobs::default();
        let plan = plan_compaction(&dag, &blobs, &mask(&[2, 3]), &[], &[], false).unwrap();
        let SheetPayload::TextOps(ops) = &plan.result.payload else {
            panic!("squash must produce TextOps");
        };
        assert_eq!(ops, &vec![insert(1, "X"), insert(2, "Y")]);
        let new_dag = apply_compaction(&dag, &plan).unwrap();
        let all: Mask = new_dag.ids().collect();
        let tree = FugueTree::build(&new_dag, &all, &blobs).unwrap();
        assert_eq!(tree.project(&mask(&[1, 3])), b"aXYb");
    }

    /// Review R1-2 (§3.8.1 (d)): S1 `A`; R = {S2 inserts `t`, S3 deletes
    /// it}; S4 (parents {1,2,3}) inserts `q`; S5 (parents {1}) inserts `y`;
    /// S6 (parents {1,4}) inserts `x`; S7 (parents {1,4,5,6}) deletes `x`.
    /// S7's `parents` mix a concurrent Sheet (S5) with a Sheet that knows R
    /// (S4), so compaction must be refused: without the guard the retained
    /// mask {1,2,3,4,6,7} would change from `qA` to `qAx`.
    #[test]
    fn review_r1_2_concurrency_exposure_is_refused() {
        let dag = dag(vec![
            text(1, &[], vec![insert(0, "A")]),
            text(2, &[1], vec![insert(1, "t")]),
            text(3, &[1, 2], vec![delete(1, 1)]),
            text(4, &[1, 2, 3], vec![insert(0, "q")]),
            text(5, &[1], vec![insert(1, "y")]),
            text(6, &[1, 4], vec![insert(2, "x")]),
            text(7, &[1, 4, 5, 6], vec![delete(2, 1)]),
        ]);
        let blobs = MemBlobs::default();
        let members = mask(&[2, 3]);
        let retained = [mask(&[1, 2, 3, 4, 6, 7])];
        let refusals = check_compaction(&dag, &members, &retained, &[], false)
            .expect_err("the review counterexample must be refused");
        assert!(
            refusals.iter().any(|refusal| matches!(
                refusal,
                CompactRefusal::ConcurrencyExposure {
                    site: CompactSite::Parents(7),
                    sheet: 5,
                }
            )),
            "{refusals:?}"
        );
        assert!(matches!(
            plan_compaction(&dag, &blobs, &members, &retained, &[], false),
            Err(CompactError::Refused(_))
        ));
        // The guard is global: it does not depend on the caller's retained
        // masks (WAL replay passes none).
        assert!(matches!(
            check_compaction(&dag, &members, &[], &[], false),
            Err(refusals) if !refusals.is_empty()
        ));
    }

    /// §3.8.4: the identity sequence is per-byte, not per-Sheet. Two bytes
    /// of equal value inside one origin that trade places keep the same byte
    /// string but not the same identity: only the exact keys expose it, so a
    /// SheetId-alias-shaped correspondence must not equate them.
    #[test]
    fn equal_bytes_within_one_origin_trading_places_are_not_identical() {
        let blobs = MemBlobs::default();
        // Pre: one sheet inserts "aa" — the two 'a's are keyed (1, 0, 0) and
        // (1, 0, 1).
        let pre = dag(vec![text(1, &[], vec![insert(0, "aa")])]);
        let pre_tree = FugueTree::build(&pre, &pre.ids().collect(), &blobs).unwrap();
        // Post: one sheet replays to the same "aa", but the visible bytes
        // trade places within the origin: op 2's 'a' (key (9, 2, 0)) sits
        // before op 0's second 'a' (key (9, 0, 1)).
        let post = dag(vec![text(
            9,
            &[],
            vec![insert(0, "aa"), delete(0, 1), insert(0, "a")],
        )]);
        let post_tree = FugueTree::build(&post, &post.ids().collect(), &blobs).unwrap();
        let pre_mask = mask(&[1]);
        let post_mask = mask(&[9]);

        // The byte strings are equal.
        assert_eq!(pre_tree.project(&pre_mask), post_tree.project(&post_mask));

        // A SheetId-alias-shaped map (the old equivalence: the replacement
        // keeps each old key's op/offset) cannot see the trade.
        let alias_shaped = BTreeMap::from([
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 0 },
                NodeKey { origin_sheet: 9, op_index: 0, byte_offset: 0 },
            ),
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 1 },
                NodeKey { origin_sheet: 9, op_index: 0, byte_offset: 1 },
            ),
        ]);
        assert_ne!(
            identity_sequence(&pre_tree, &pre_mask, &alias_shaped),
            identity_sequence(&post_tree, &post_mask, &BTreeMap::new()),
            "traded equal bytes within one origin must not be falsely equated"
        );

        // The true per-byte correspondence does equalise them.
        let true_map = BTreeMap::from([
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 0 },
                NodeKey { origin_sheet: 9, op_index: 2, byte_offset: 0 },
            ),
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 1 },
                NodeKey { origin_sheet: 9, op_index: 0, byte_offset: 1 },
            ),
        ]);
        assert_eq!(
            identity_sequence(&pre_tree, &pre_mask, &true_map),
            identity_sequence(&post_tree, &post_mask, &BTreeMap::new()),
        );
    }
}
