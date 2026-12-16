//! Per-file Sheet DAG: storage, Known sets, ancestry (design §3.1, §3.4).
//!
//! A file's Sheets form a DAG: each Sheet names the exact ON set it was
//! diffed against in [`Sheet::parents`]. Sheet ids are commit-ordered, so
//! iterating this DAG in id order is a valid topological order (§3.1).
//!
//! Two derived relations, both normative for replay:
//!
//! * [`FileDag::saw`] — `saw(b, a) ⇔ a ∈ b.parents` (§3.6.1). Hazards use
//!   this, not ancestry: ancestry reaches through undone Sheets.
//! * [`FileDag::known`] — `Known(S) = S.parents ∪ Ancestors*(S.parents)`
//!   (§3.4). This is exactly the transitive parent closure of `S`, and is
//!   the set of nodes placement may see while replaying `S`.
//!
//! [`FileDag::closure`] applies the same reflexive-transitive closure to an
//! arbitrary mask; the replay set of §3.4 is such a closure.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

use crate::ids::{FileId, SheetId};
use crate::mask::Mask;
use crate::sheet::Sheet;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DagError {
    #[error("sheet {id} belongs to file {actual}, but this DAG is for file {expected}")]
    WrongFile {
        id: SheetId,
        actual: FileId,
        expected: FileId,
    },
    #[error("sheet {id} does not have a strictly greater id than the previous sheet {previous}")]
    NotIncreasing { id: SheetId, previous: SheetId },
    #[error("sheet {sheet} references parent {parent}, which is not in the DAG")]
    UnknownParent { sheet: SheetId, parent: SheetId },
}

/// All Sheets of one file, in ascending SheetId order.
///
/// Insertion is append-only: ids strictly increase, so a Sheet's parents and
/// ancestors are always already present. That makes the memoized Known sets
/// immutable once computed.
#[derive(Clone, Debug)]
struct KnownEntry {
    known: Mask,
    /// `closure(S.parents) == S.parents`.
    parents_closed: bool,
}

#[derive(Clone, Debug)]
pub struct FileDag {
    file_id: FileId,
    sheets: Vec<Sheet>,
    known_cache: RefCell<HashMap<SheetId, KnownEntry>>,
    /// Mode inherited from a re-genesis base (§3.8.3). A mask without a
    /// `Meta` Sheet resolves to this mode; a `Meta` in the mask still wins.
    base_mode: Option<u32>,
}

/// `S.parents == previous.parents ∪ {previous.id}`, i.e. the view advanced by
/// exactly one sequential save. Used to derive `Known(S) = Known(previous) ∪
/// {previous.id}` in O(|parents|) instead of unioning every parent's history.
fn is_sequential(sheet: &Sheet, previous: &Sheet) -> bool {
    sheet.parents.len() == previous.parents.len() + 1
        && sheet.parents.contains(previous.id)
        && previous.parents.is_subset(&sheet.parents)
}

impl FileDag {
    pub fn new(file_id: FileId) -> Self {
        FileDag {
            file_id,
            sheets: Vec::new(),
            known_cache: RefCell::new(HashMap::new()),
            base_mode: None,
        }
    }

    pub fn file_id(&self) -> FileId {
        self.file_id
    }

    /// The mode inherited from a re-genesis base (§3.8.3), if any.
    ///
    /// [`crate::content::resolve`] falls back to this when the mask contains
    /// no `Meta` Sheet. `None` means "mode at creation", which the store
    /// supplies.
    pub fn base_mode(&self) -> Option<u32> {
        self.base_mode
    }

    /// Record the mode inherited from a re-genesis base.
    ///
    /// Used by re-genesis apply (and carried through compaction apply); a
    /// plain DAG starts with `None`.
    pub fn set_base_mode(&mut self, mode: Option<u32>) {
        self.base_mode = mode;
    }

    /// Append one Sheet.
    ///
    /// Validates §3.1's ordering rules: ids strictly increase (so inserted
    /// sheets are a topological order), the Sheet belongs to this file, and
    /// every parent is already present in the DAG.
    pub fn insert(&mut self, sheet: Sheet) -> Result<(), DagError> {
        if sheet.file_id != self.file_id {
            return Err(DagError::WrongFile {
                id: sheet.id,
                actual: sheet.file_id,
                expected: self.file_id,
            });
        }
        if let Some(last) = self.sheets.last() {
            if sheet.id <= last.id {
                return Err(DagError::NotIncreasing {
                    id: sheet.id,
                    previous: last.id,
                });
            }
        }
        for parent in sheet.parents.iter() {
            if !self.contains(parent) {
                return Err(DagError::UnknownParent {
                    sheet: sheet.id,
                    parent,
                });
            }
        }
        self.sheets.push(sheet);
        Ok(())
    }

    pub fn get(&self, id: SheetId) -> Option<&Sheet> {
        self.sheets
            .binary_search_by_key(&id, |sheet| sheet.id)
            .ok()
            .map(|idx| &self.sheets[idx])
    }

    pub fn contains(&self, id: SheetId) -> bool {
        self.get(id).is_some()
    }

    /// All Sheets in ascending id (topological) order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Sheet> + ExactSizeIterator {
        self.sheets.iter()
    }

    /// All SheetIds in ascending order.
    pub fn ids(&self) -> impl DoubleEndedIterator<Item = SheetId> + '_ {
        self.sheets.iter().map(|sheet| sheet.id)
    }

    pub fn len(&self) -> usize {
        self.sheets.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sheets.is_empty()
    }

    /// `Known(S) = S.parents ∪ Ancestors*(S.parents)` (§3.4), memoized.
    ///
    /// This is the reflexive-transitive parent closure of `S` minus `S`
    /// itself; equivalently `⋃_{p ∈ S.parents} ({p} ∪ Known(p))`. Nodes
    /// whose origin is outside this set are *unknown* to `S` and must never
    /// influence placement.
    pub fn known(&self, id: SheetId) -> Option<Mask> {
        if !self.contains(id) {
            return None;
        }
        if let Some(cached) = self.known_cache.borrow().get(&id) {
            return Some(cached.known.clone());
        }

        // Sequential fast path: `Known(S) = Known(prev) ∪ {prev}` whenever
        // `S.parents = prev.parents ∪ {prev}`. This avoids touching the
        // full parent list, which is what makes capture O(history) per Sheet
        // otherwise.
        if let Some(previous) = self.previous_sheet(id) {
            let cached = self.known_cache.borrow().get(&previous.id).cloned();
            if let Some(entry) = cached {
                if is_sequential(self.get(id)?, previous) {
                    let mut known = entry.known;
                    known.insert(previous.id);
                    let parents_closed = entry.parents_closed;
                    self.known_cache.borrow_mut().insert(
                        id,
                        KnownEntry {
                            known: known.clone(),
                            parents_closed,
                        },
                    );
                    return Some(known);
                }
            }
        }

        // Collect every ancestor whose Known set is not cached yet. Parents
        // always have smaller ids, so sorting the work list ascending
        // guarantees each parent's entry is present when it is needed.
        let mut needed = Vec::new();
        let mut seen = HashSet::new();
        let mut stack = vec![id];
        while let Some(current) = stack.pop() {
            if !seen.insert(current) {
                continue;
            }
            if self.known_cache.borrow().contains_key(&current) {
                continue;
            }
            needed.push(current);
            if let Some(sheet) = self.get(current) {
                stack.extend(sheet.parents.iter());
            }
        }
        needed.sort_unstable();

        let mut cache = self.known_cache.borrow_mut();
        for current in needed {
            let sheet = self
                .get(current)
                .expect("ids collected from this DAG are present");
            let sequential_previous = self
                .previous_sheet(current)
                .filter(|previous| cache.contains_key(&previous.id))
                .filter(|previous| is_sequential(sheet, previous))
                .map(|previous| previous.id);
            let entry = if let Some(previous) = sequential_previous {
                let previous_entry = cache
                    .get(&previous)
                    .expect("sequential predecessor was just checked");
                let mut known = previous_entry.known.clone();
                known.insert(previous);
                KnownEntry {
                    known,
                    parents_closed: previous_entry.parents_closed,
                }
            } else {
                // `Known(S) = S.parents ∪ ⋃ Known(p)`. A view mask is
                // normally causally closed, so each parent's Known set is a
                // subset of `S.parents` and the answer is just `S.parents`;
                // only genuinely stale parents need their history unioned.
                let mut extra = Mask::new();
                for parent in sheet.parents.iter() {
                    let parent_entry = cache
                        .get(&parent)
                        .expect("parents have smaller ids, so they are computed first");
                    if !parent_entry.known.is_subset(&sheet.parents) {
                        extra = extra.union(&parent_entry.known);
                    }
                }
                let parents_closed = extra.is_empty();
                let known = if parents_closed {
                    sheet.parents.clone()
                } else {
                    sheet.parents.union(&extra)
                };
                KnownEntry {
                    known,
                    parents_closed,
                }
            };
            cache.insert(current, entry);
        }
        drop(cache);
        self.known_cache
            .borrow()
            .get(&id)
            .map(|entry| entry.known.clone())
    }

    /// The Sheet with the largest id smaller than `id` in this DAG.
    fn previous_sheet(&self, id: SheetId) -> Option<&Sheet> {
        let index = self
            .sheets
            .binary_search_by_key(&id, |sheet| sheet.id)
            .ok()?;
        index.checked_sub(1).map(|index| &self.sheets[index])
    }

    /// `mask` plus every ancestor of every member (reflexive-transitive
    /// closure). Replay sets (§3.4) must be closed this way.
    pub fn closure(&self, mask: &Mask) -> Mask {
        let mut out = Mask::new();
        let mut stack = Vec::new();
        for id in mask.iter() {
            if out.insert(id) {
                stack.push(id);
            }
        }
        while let Some(id) = stack.pop() {
            if let Some(sheet) = self.get(id) {
                for parent in sheet.parents.iter() {
                    if out.insert(parent) {
                        stack.push(parent);
                    }
                }
            }
        }
        out
    }

    /// `saw(b, a) ⇔ a ∈ b.parents` (§3.6.1): `a`'s effects were visible when
    /// `b` was written.
    pub fn saw(&self, b: SheetId, a: SheetId) -> bool {
        self.get(b).is_some_and(|sheet| sheet.parents.contains(a))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::ActorId;
    use crate::sheet::{ContentKind, SheetFlags, SheetPayload};

    const FILE: FileId = 3;

    fn sheet(id: SheetId, parents: &[SheetId], payload: SheetPayload) -> Sheet {
        Sheet {
            id,
            file_id: FILE,
            parents: parents.iter().copied().collect(),
            actor: 1 as ActorId,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload,
        }
    }

    fn text_ops(id: SheetId, parents: &[SheetId], ops: Vec<crate::sheet::PosOp>) -> Sheet {
        sheet(id, parents, SheetPayload::TextOps(ops))
    }

    fn meta(id: SheetId, parents: &[SheetId], mode: u32) -> Sheet {
        sheet(id, parents, SheetPayload::Meta { mode })
    }

    #[test]
    fn base_mode_is_stored_and_cloned() {
        let mut dag = FileDag::new(FILE);
        assert_eq!(dag.base_mode(), None);
        dag.set_base_mode(Some(0o755));
        assert_eq!(dag.base_mode(), Some(0o755));
        assert_eq!(dag.clone().base_mode(), Some(0o755));
        dag.set_base_mode(None);
        assert_eq!(dag.base_mode(), None);
    }

    #[test]
    fn insert_orders_and_validates() {
        let mut dag = FileDag::new(FILE);
        let mut wrong = sheet(1, &[], SheetPayload::Meta { mode: 1 });
        wrong.file_id = 99;
        assert_eq!(
            dag.insert(wrong),
            Err(DagError::WrongFile {
                id: 1,
                actual: 99,
                expected: FILE
            })
        );

        dag.insert(meta(2, &[], 1)).unwrap();
        assert_eq!(
            dag.insert(meta(2, &[2], 1)),
            Err(DagError::NotIncreasing { id: 2, previous: 2 })
        );
        assert_eq!(
            dag.insert(meta(1, &[], 1)),
            Err(DagError::NotIncreasing { id: 1, previous: 2 })
        );
        assert_eq!(
            dag.insert(meta(3, &[2, 7], 1)),
            Err(DagError::UnknownParent {
                sheet: 3,
                parent: 7
            })
        );
        dag.insert(meta(3, &[2], 1)).unwrap();
        assert_eq!(dag.len(), 2);
        assert!(!dag.is_empty());
        assert_eq!(dag.ids().collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(dag.get(2).map(|s| s.id), Some(2));
        assert!(dag.contains(3));
        assert!(!dag.contains(4));
    }

    #[test]
    fn known_is_transitive_parent_closure() {
        let mut dag = FileDag::new(FILE);
        dag.insert(text_ops(1, &[], Vec::new())).unwrap();
        dag.insert(text_ops(2, &[1], Vec::new())).unwrap();
        dag.insert(text_ops(4, &[1, 2], Vec::new())).unwrap();
        dag.insert(text_ops(7, &[4], Vec::new())).unwrap();

        assert_eq!(dag.known(1).unwrap(), Mask::new());
        assert_eq!(dag.known(2).unwrap(), [1].into_iter().collect());
        assert_eq!(dag.known(4).unwrap(), [1, 2].into_iter().collect());
        assert_eq!(dag.known(7).unwrap(), [1, 2, 4].into_iter().collect());
        assert_eq!(dag.known(9), None);
        // Memoized results are stable.
        assert_eq!(dag.known(7).unwrap(), dag.known(7).unwrap());
    }

    #[test]
    fn known_handles_removed_parents() {
        // S2 is undone: S3 is written with S2's child S4 in parents but not
        // S2 itself. Known still includes both S2 and S4's ancestors.
        let mut dag = FileDag::new(FILE);
        dag.insert(text_ops(1, &[], Vec::new())).unwrap();
        dag.insert(text_ops(2, &[1], Vec::new())).unwrap();
        dag.insert(text_ops(4, &[2], Vec::new())).unwrap();
        dag.insert(text_ops(5, &[4], Vec::new())).unwrap();
        assert_eq!(dag.known(5).unwrap(), [1, 2, 4].into_iter().collect());
        dag.insert(text_ops(6, &[1, 4], Vec::new())).unwrap();
        assert_eq!(dag.known(6).unwrap(), [1, 2, 4].into_iter().collect());
    }

    #[test]
    fn sequential_fast_path_propagates_non_closed_histories() {
        // 1, 2, 4 are sequential. 5 is written with S2 undone
        // (`parents = {1, 4}`), so Known(5) = {1, 2, 4}. 6 is a sequential
        // save on top of 5: Known(6) = Known(5) ∪ {5}.
        let mut dag = FileDag::new(FILE);
        dag.insert(text_ops(1, &[], Vec::new())).unwrap();
        dag.insert(text_ops(2, &[1], Vec::new())).unwrap();
        dag.insert(text_ops(4, &[2], Vec::new())).unwrap();
        assert_eq!(dag.known(4).unwrap(), [1, 2].into_iter().collect());
        dag.insert(text_ops(5, &[1, 4], Vec::new())).unwrap();
        assert_eq!(dag.known(5).unwrap(), [1, 2, 4].into_iter().collect());
        dag.insert(text_ops(6, &[1, 4, 5], Vec::new())).unwrap();
        assert_eq!(dag.known(6).unwrap(), [1, 2, 4, 5].into_iter().collect());
        // The memoized values survive later appends.
        assert_eq!(dag.known(5).unwrap(), [1, 2, 4].into_iter().collect());
    }

    #[test]
    fn sequence_detection_requires_the_previous_state() {
        // Sheet 3's state is {1, 3}, but Sheet 4 branches from {1, 2}: same
        // parent-count as a sequential save, without the previous Sheet.
        let mut dag = FileDag::new(FILE);
        dag.insert(text_ops(1, &[], Vec::new())).unwrap();
        dag.insert(text_ops(2, &[1], Vec::new())).unwrap();
        dag.insert(text_ops(3, &[1], Vec::new())).unwrap();
        dag.insert(text_ops(4, &[1, 2], Vec::new())).unwrap();
        assert_eq!(dag.known(4).unwrap(), [1, 2].into_iter().collect());
    }

    #[test]
    fn closure_adds_ancestors() {
        let mut dag = FileDag::new(FILE);
        dag.insert(text_ops(1, &[], Vec::new())).unwrap();
        dag.insert(text_ops(2, &[1], Vec::new())).unwrap();
        dag.insert(text_ops(5, &[2], Vec::new())).unwrap();
        dag.insert(text_ops(6, &[2], Vec::new())).unwrap();

        let mask: Mask = [5, 6].into_iter().collect();
        assert_eq!(dag.closure(&mask), [1, 2, 5, 6].into_iter().collect());
        let empty = Mask::new();
        assert_eq!(dag.closure(&empty), Mask::new());
        // Ids not in the DAG are kept as-is (only their ancestors are unknown).
        let stray: Mask = [5, 42].into_iter().collect();
        assert_eq!(dag.closure(&stray), [1, 2, 5, 42].into_iter().collect());
    }

    #[test]
    fn saw_is_direct_parents_not_ancestry() {
        let mut dag = FileDag::new(FILE);
        dag.insert(text_ops(1, &[], Vec::new())).unwrap();
        dag.insert(text_ops(2, &[1], Vec::new())).unwrap();
        dag.insert(text_ops(4, &[2], Vec::new())).unwrap();
        assert!(dag.saw(2, 1));
        assert!(!dag.saw(4, 1)); // ancestor, but not a parent
        assert!(dag.saw(4, 2));
        assert!(!dag.saw(1, 2));
        assert!(!dag.saw(9, 1));
    }

    #[test]
    fn whole_sheets_validate_like_any_other() {
        let mut dag = FileDag::new(FILE);
        dag.insert(sheet(
            1,
            &[],
            SheetPayload::Whole {
                blob: [0u8; 32],
                size: 0,
                kind: ContentKind::Text,
            },
        ))
        .unwrap();
        dag.insert(text_ops(2, &[1], Vec::new())).unwrap();
        assert_eq!(dag.iter().count(), 2);
        assert_eq!(dag.iter().last().unwrap().id, 2);
    }
}
