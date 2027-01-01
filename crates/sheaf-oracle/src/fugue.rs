//! Independent reference model of the Fugue/eg-walker replay (§3.4) and the
//! visibility equation (§3.5).
//!
//! This module is deliberately a brute-force, byte-per-item transcription of
//! the design document and of Weidner & Kleppmann, *The Art of the Fugue*
//! (arXiv 2305.00583). It is quadratic in the number of bytes and is only used
//! to check `sheaf-core`'s optimized implementation against an independent
//! derivation.
//!
//! # Model
//!
//! Every byte ever inserted is one [`Item`], tagged with:
//! * its ordering key `(origin_sheet, op_index, byte_offset)` — the design's
//!   `NodeKey`, so `SheetId` order refines causal order;
//! * the [`SheetId`] that inserted it (its *origin*) and the set of Sheets
//!   whose deletions currently apply to it (*deleters*; a multi-set, so a
//!   deletion can be undone);
//! * the insert run it belongs to: one `PosOp::Insert`, or the insert part of
//!   a `Whole { kind: Text }`. A run's anchors `L`/`R` are fixed when the
//!   Sheet is replayed (§3.6.1) and are stored as `(sheet, byte)` pairs:
//!   `None` is `ROOT`/`END`.
//!
//! Items form a Fugue tree. In-order traversal emits, for every node, its left
//! children (ascending by key), the node itself, then its right children
//! (ascending by key). Same-side siblings are ordered by plain ascending
//! [`ItemKey`], exactly as in Algorithm 1 of the paper ("same-side siblings
//! are traversed in lexicographic order of their IDs"); there is no reversed
//! right-sibling order.
//!
//! # Replay
//!
//! Sheets are replayed in ascending `SheetId` order. For a Sheet `S` the
//! *known set* is `Known(S) = S.parents ∪ Ancestors*(S.parents)` (§3.4); a
//! node whose origin is not known is skipped as if absent, together with its
//! whole subtree. An insert is placed as:
//!
//! * the next right child of the visible node immediately before the insertion
//!   point (`ROOT` if none), when that node has no *known* right children; or
//! * the next left child of the next *known* node after it in tree order
//!   (visible or hidden), otherwise.
//!
//! While replaying `S`, nodes inserted by `S` itself are treated as known and
//! visible; this is the prepare version of the Eg-walker algorithm, needed for
//! the sequential ops of one Sheet.
//!
//! Only `SheetPayload::Whole { kind: ContentKind::Text }` enters the tree: it
//! replays as "delete every byte visible under `S.parents`, then insert the
//! blob". Its delete-all happens first, so the subsequent insertion run is
//! anchored at `ROOT`/`END`; the design orders the two steps but does not say
//! what the insertion point of the second step is, and after the first step
//! nothing is visible. Other `Whole` kinds and `Meta` Sheets are recorded
//! (later Sheets may know them) but do not create items;
//! `TextLww`/`Binary`/`Symlink` content resolution is the caller's concern.

use std::collections::BTreeMap;

use sheaf_core::blob::BlobSource;
use sheaf_core::ids::{FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetPayload};

use crate::OracleError;

/// Index of a node in the reference tree. `ROOT` is 0 (the paper's `root`).
pub type NodeId = u32;

const ROOT: NodeId = 0;

/// The single ordering key used for all sibling ordering (§3.4's `NodeKey`).
/// Lazily split nodes inherit the key and advance `byte_offset`; this
/// byte-per-item model splits eagerly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ItemKey {
    pub origin_sheet: SheetId,
    pub op_index: u32,
    pub byte_offset: u32,
}

/// Identity of one insert run: the Sheet and the index of the `PosOp::Insert`
/// inside its payload. The insert part of a `Whole { Text }` is `op_index = 0`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunId {
    pub sheet: SheetId,
    pub op_index: u32,
}

/// One byte of the Fugue tree (§3.4, §3.5, §3.6.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    pub id: NodeId,
    pub key: ItemKey,
    /// The Sheet whose insert created this byte.
    pub origin: SheetId,
    /// Every Sheet whose `Delete` op covers this byte, in replay order.
    pub deleters: Vec<SheetId>,
    pub byte: u8,
    /// The insert run this byte belongs to.
    pub run: RunId,
    /// The byte visible immediately before the run's insertion point when the
    /// run was replayed, as `(origin_sheet, byte)`; `None` is `ROOT`.
    pub left_anchor: Option<(SheetId, u8)>,
    /// The byte visible immediately after the run's insertion point, as
    /// `(origin_sheet, byte)`; `None` is `END`.
    pub right_anchor: Option<(SheetId, u8)>,
    /// Last byte of the run (all bytes of a run share it).
    pub run_last_byte: u8,
}

impl Item {
    /// `vis(x, M) = x.origin ∈ M ∧ x.deleters ∩ M = ∅` (§3.6.1).
    pub fn visible_in(&self, mask: &Mask) -> bool {
        mask.contains(self.origin) && !self.deleters.iter().any(|d| mask.contains(*d))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

/// Prepare state of a node for the Sheet currently being replayed (§3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PrepareState {
    Unknown,
    Visible,
    Hidden,
}

#[derive(Clone, Debug)]
struct Node {
    item: Item,
    /// Left children, ascending by `item.key`.
    left: Vec<NodeId>,
    /// Right children, ascending by `item.key`.
    right: Vec<NodeId>,
    state: PrepareState,
}

impl Node {
    fn root() -> Self {
        Node {
            item: Item {
                id: ROOT,
                key: ItemKey {
                    origin_sheet: 0,
                    op_index: 0,
                    byte_offset: 0,
                },
                origin: 0,
                deleters: Vec::new(),
                byte: 0,
                run: RunId {
                    sheet: 0,
                    op_index: 0,
                },
                left_anchor: None,
                right_anchor: None,
                run_last_byte: 0,
            },
            left: Vec::new(),
            right: Vec::new(),
            state: PrepareState::Hidden,
        }
    }
}

/// Independent reference implementation of the §3.4 replay and §3.5 projection
/// for a single file.
#[derive(Clone, Debug)]
pub struct ReferenceDoc {
    file_id: FileId,
    nodes: Vec<Node>,
    /// For every applied Sheet: `{S} ∪ Ancestors*(S.parents)` (an
    /// ancestor-closed set, unlike `S.parents`).
    ancestors: BTreeMap<SheetId, Mask>,
    last_sheet: Option<SheetId>,
}

impl ReferenceDoc {
    /// An empty document for `file_id`. `replay` over a non-empty slice
    /// replaces this with the slice's file id.
    pub fn new(file_id: FileId) -> Self {
        ReferenceDoc {
            file_id,
            nodes: vec![Node::root()],
            ancestors: BTreeMap::new(),
            last_sheet: None,
        }
    }

    pub fn file_id(&self) -> FileId {
        self.file_id
    }

    /// Number of Sheets applied so far.
    pub fn sheet_count(&self) -> usize {
        self.ancestors.len()
    }

    /// Number of byte items in the tree (hidden items included).
    pub fn item_count(&self) -> usize {
        self.nodes.len() - 1
    }

    /// Replays all of `sheets` in ascending `SheetId` order (§3.4).
    ///
    /// The slice is treated as one file's history; mixing files is an error.
    pub fn replay(sheets: &[Sheet], blobs: &dyn BlobSource) -> Result<Self, OracleError> {
        let mut ordered: Vec<&Sheet> = sheets.iter().collect();
        ordered.sort_by_key(|s| s.id);
        let file_id = ordered.first().map_or(0, |s| s.file_id);
        let mut doc = ReferenceDoc::new(file_id);
        for sheet in ordered {
            doc.apply_sheet(sheet, blobs)?;
        }
        Ok(doc)
    }

    /// Applies one Sheet. Sheets must arrive in strictly ascending `SheetId`
    /// order; every parent must have been applied already. The update is
    /// atomic: on error the document is left unchanged.
    pub fn apply_sheet(
        &mut self,
        sheet: &Sheet,
        blobs: &dyn BlobSource,
    ) -> Result<(), OracleError> {
        let mut staged = self.clone();
        staged.apply_sheet_inner(sheet, blobs)?;
        *self = staged;
        Ok(())
    }

    fn apply_sheet_inner(
        &mut self,
        sheet: &Sheet,
        blobs: &dyn BlobSource,
    ) -> Result<(), OracleError> {
        if sheet.file_id != self.file_id {
            return Err(OracleError::MixedFiles {
                expected: self.file_id,
                sheet: sheet.id,
                file: sheet.file_id,
            });
        }
        if let Some(previous) = self.last_sheet {
            if sheet.id <= previous {
                return Err(OracleError::SheetOrder {
                    sheet: sheet.id,
                    previous,
                });
            }
        }

        // Known(S) = S.parents ∪ Ancestors*(S.parents); `ancestors` already
        // contains each applied parent together with all of its ancestors.
        let mut known = Mask::new();
        for parent in sheet.parents.iter() {
            let closure = self
                .ancestors
                .get(&parent)
                .ok_or(OracleError::UnknownParent {
                    sheet: sheet.id,
                    parent,
                })?;
            known = known.union(closure);
        }
        let mut own = known.clone();
        own.insert(sheet.id);
        self.ancestors.insert(sheet.id, own);
        self.last_sheet = Some(sheet.id);

        // The prepare version while replaying S is parents ∪ {S}; S's own
        // nodes are therefore known and visible as they are created.
        let mut effective_known = known;
        effective_known.insert(sheet.id);
        let mut effective_visible = sheet.parents.clone();
        effective_visible.insert(sheet.id);
        for node in self.nodes.iter_mut().skip(1) {
            node.state = if !effective_known.contains(node.item.origin) {
                PrepareState::Unknown
            } else if effective_visible.contains(node.item.origin)
                && !node
                    .item
                    .deleters
                    .iter()
                    .any(|d| effective_visible.contains(*d))
            {
                PrepareState::Visible
            } else {
                PrepareState::Hidden
            };
        }

        match &sheet.payload {
            SheetPayload::TextOps(ops) => {
                for (op_index, op) in ops.iter().enumerate() {
                    match op {
                        PosOp::Insert { byte_pos, bytes } => {
                            self.insert_run(sheet.id, op_index as u32, *byte_pos, bytes)?;
                        }
                        PosOp::Delete { byte_pos, byte_len } => {
                            self.delete_range(sheet.id, op_index, *byte_pos, *byte_len)?;
                        }
                    }
                }
            }
            SheetPayload::Whole {
                blob,
                kind: ContentKind::Text,
                ..
            } => {
                let bytes = blobs.blob(blob)?;
                // "delete every visible byte (under the sheet's parents)".
                for node in self.nodes.iter_mut().skip(1) {
                    if node.state == PrepareState::Visible {
                        node.item.deleters.push(sheet.id);
                        node.state = PrepareState::Hidden;
                    }
                }
                // Nothing is visible any more, so the run's anchors are
                // ROOT/END and the insertion point is the document start.
                self.insert_run(sheet.id, 0, 0, &bytes)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// The visible bytes for `mask` (§3.5), in tree order.
    pub fn project(&self, mask: &Mask) -> Vec<u8> {
        let mut out = Vec::new();
        self.walk_all(|id| {
            let item = &self.nodes[id as usize].item;
            if item.visible_in(mask) {
                out.push(item.byte);
            }
        });
        out
    }

    /// All items in document (in-order tree) order, root excluded.
    pub fn items(&self) -> impl Iterator<Item = &Item> + '_ {
        let mut ids = Vec::with_capacity(self.nodes.len());
        self.walk_all(|id| ids.push(id));
        ids.into_iter().map(move |id| &self.nodes[id as usize].item)
    }

    /// Implements one `PosOp::Insert` / a `Whole { Text }` insert part.
    fn insert_run(
        &mut self,
        sheet: SheetId,
        op_index: u32,
        byte_pos: usize,
        bytes: &[u8],
    ) -> Result<(), OracleError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let mut visible = self.visible_ids();
        if byte_pos > visible.len() {
            return Err(OracleError::InvalidOp {
                sheet,
                op: op_index as usize,
                reason: "insert position is past the end of the projection",
            });
        }
        // Anchors are fixed at write time and shared by the whole run (§3.6.1).
        let left_anchor = byte_pos
            .checked_sub(1)
            .and_then(|index| visible.get(index))
            .map(|id| anchor_of(&self.nodes[*id as usize].item));
        let right_anchor = visible
            .get(byte_pos)
            .map(|id| anchor_of(&self.nodes[*id as usize].item));
        let run_last_byte = *bytes.last().expect("non-empty run");
        let run = RunId { sheet, op_index };

        for (offset, byte) in bytes.iter().copied().enumerate() {
            let position = byte_pos + offset;
            let left_origin = position.checked_sub(1).map(|i| visible[i]);
            let has_known_right = match left_origin {
                None => self.nodes[ROOT as usize]
                    .right
                    .iter()
                    .any(|c| self.nodes[*c as usize].state != PrepareState::Unknown),
                Some(id) => self.nodes[id as usize]
                    .right
                    .iter()
                    .any(|c| self.nodes[*c as usize].state != PrepareState::Unknown),
            };
            let (parent, side) = if has_known_right {
                let right_origin = self
                    .next_known_after(left_origin)
                    .expect("a known right child implies a next known node");
                (right_origin, Side::Left)
            } else {
                (left_origin.unwrap_or(ROOT), Side::Right)
            };

            let id = self.nodes.len() as NodeId;
            let item = Item {
                id,
                key: ItemKey {
                    origin_sheet: sheet,
                    op_index,
                    byte_offset: offset as u32,
                },
                origin: sheet,
                deleters: Vec::new(),
                byte,
                run,
                left_anchor,
                right_anchor,
                run_last_byte,
            };
            self.nodes.push(Node {
                item,
                left: Vec::new(),
                right: Vec::new(),
                state: PrepareState::Visible,
            });
            let key = self.nodes[id as usize].item.key;
            let insertion = {
                let children = match side {
                    Side::Left => &self.nodes[parent as usize].left,
                    Side::Right => &self.nodes[parent as usize].right,
                };
                children.partition_point(|child| self.nodes[*child as usize].item.key < key)
            };
            match side {
                Side::Left => self.nodes[parent as usize].left.insert(insertion, id),
                Side::Right => self.nodes[parent as usize].right.insert(insertion, id),
            }
            visible.insert(position, id);
        }
        Ok(())
    }

    /// Implements one `PosOp::Delete` (§3.4): add the Sheet to the deleters of
    /// every visible byte in the range.
    fn delete_range(
        &mut self,
        sheet: SheetId,
        op_index: usize,
        byte_pos: usize,
        byte_len: usize,
    ) -> Result<(), OracleError> {
        let visible = self.visible_ids();
        let end = byte_pos
            .checked_add(byte_len)
            .ok_or(OracleError::InvalidOp {
                sheet,
                op: op_index,
                reason: "delete range overflows",
            })?;
        if end > visible.len() {
            return Err(OracleError::InvalidOp {
                sheet,
                op: op_index,
                reason: "delete range is past the end of the projection",
            });
        }
        for id in &visible[byte_pos..end] {
            let node = &mut self.nodes[*id as usize];
            node.item.deleters.push(sheet);
            node.state = PrepareState::Hidden;
        }
        Ok(())
    }

    /// Visible ids in document order (§3.5), for the Sheet being replayed.
    fn visible_ids(&self) -> Vec<NodeId> {
        let mut out = Vec::new();
        self.walk_known(|id| {
            if self.nodes[id as usize].state == PrepareState::Visible {
                out.push(id);
            }
            true
        });
        out
    }

    /// The next known node after `after` (or the first known node when `after`
    /// is `None`/`ROOT`) in in-order traversal, skipping unknown subtrees.
    fn next_known_after(&self, after: Option<NodeId>) -> Option<NodeId> {
        let mut passed = after.is_none();
        let mut found = None;
        self.walk_known(|id| {
            if passed {
                found = Some(id);
                return false;
            }
            if Some(id) == after {
                passed = true;
            }
            true
        });
        found
    }

    /// In-order walk over every node.
    fn walk_all(&self, mut visit: impl FnMut(NodeId)) {
        let mut stack: Vec<(NodeId, usize)> = vec![(ROOT, 0)];
        while let Some(&(id, index)) = stack.last() {
            let node = &self.nodes[id as usize];
            let left_len = node.left.len();
            if index < left_len {
                let child = node.left[index];
                stack.last_mut().expect("stack is non-empty").1 += 1;
                stack.push((child, 0));
            } else if index == left_len {
                stack.last_mut().expect("stack is non-empty").1 += 1;
                if id != ROOT {
                    visit(id);
                }
            } else {
                let right_index = index - left_len - 1;
                stack.last_mut().expect("stack is non-empty").1 += 1;
                if right_index < node.right.len() {
                    stack.push((node.right[right_index], 0));
                } else {
                    stack.pop();
                }
            }
        }
    }

    /// In-order walk over known nodes only (§3.4: unknown nodes are skipped as
    /// if absent). Unknown subtrees contain no known node, so skipping the
    /// node skips the subtree.
    fn walk_known(&self, mut visit: impl FnMut(NodeId) -> bool) -> bool {
        let mut stack: Vec<(NodeId, usize)> = vec![(ROOT, 0)];
        while let Some(&(id, index)) = stack.last() {
            let node = &self.nodes[id as usize];
            let left_len = node.left.len();
            if index < left_len {
                let child = node.left[index];
                stack.last_mut().expect("stack is non-empty").1 += 1;
                if self.nodes[child as usize].state != PrepareState::Unknown {
                    stack.push((child, 0));
                }
            } else if index == left_len {
                stack.last_mut().expect("stack is non-empty").1 += 1;
                if id != ROOT && !visit(id) {
                    return false;
                }
            } else {
                let right_index = index - left_len - 1;
                stack.last_mut().expect("stack is non-empty").1 += 1;
                if right_index < node.right.len() {
                    let child = node.right[right_index];
                    if self.nodes[child as usize].state != PrepareState::Unknown {
                        stack.push((child, 0));
                    }
                } else {
                    stack.pop();
                }
            }
        }
        true
    }
}

fn anchor_of(item: &Item) -> (SheetId, u8) {
    (item.origin, item.byte)
}
