//! Eg-walker replay into a Fugue tree, projection, and checkpoints
//! (design §3.4–§3.5).
//!
//! A [`FugueTree`] covers one file. It is built from a causally closed replay
//! set (§3.4), or restored from a checkpoint and extended sheet by sheet.
//! Replay places each insert using the Fugue algorithm of Weidner &
//! Kleppmann, *The Art of the Fugue* (arXiv:2305.00583), restricted to the
//! nodes the writing Sheet *knows*: `Known(S) = S.parents ∪
//! Ancestors*(S.parents)` (§3.4). Nodes from concurrent Sheets or other
//! Views are skipped as if absent, and sheets the writer had undone are
//! known but hidden. This is what makes projection independent of unrelated
//! Sheets (§10.1 #8).
//!
//! # Right-sibling order (§12 open question 1)
//!
//! The paper's Algorithm 1 delivers a node into its parent's sibling list at
//! "the least index such that `node.id < siblings[i].id`" for *both* left
//! children (line 36) and right children (line 33); Figure 3 says the same
//! for left children ("sorted lexicographically by their elements' IDs").
//! Plain **Fugue** therefore sorts right children ascending by id, exactly
//! like left children. Only **FugueMax** (the maximal-non-interleaving
//! variant, §V-C) orders right-side siblings in the *reverse order of their
//! right origins*, breaking ties by id, and stores a right origin per node.
//! §3.4 specifies Fugue's placement rule, so this implementation orders both
//! sibling lists ascending by [`NodeKey`].
//!
//! # Structure
//!
//! Two structures index the same span nodes, as §3.4 prescribes:
//!
//! * the **Fugue tree** (`parent` / `left_children` / `right_children`)
//!   decides document order and answers the structural placement rule;
//! * an **order index**, an implicit treap over the same nodes in document
//!   order with per-subtree aggregates of visible length and known count.
//!   It provides O(log N) visible-offset lookup, next-visible/next-known
//!   search, and rank-based insertion. Its shape is derived state and is not
//!   checkpointed; restoring rebuilds it from the Fugue tree's in-order
//!   traversal.
//!
//! Nodes live in one tree rooted at a byte-less [`ROOT`] sentinel; top-level
//! runs are ROOT's right children, so one in-order traversal yields the whole
//! document. Each node stores its byte range in an append-only arena.
//!
//! Splits never lose run identity: both halves keep the same [`RunId`], and
//! the per-run metadata (anchors, sheet, last byte) lives once in a run table.
//! That table, plus the tree, is the inspection API the hazard detector
//! (§3.6) consumes through [`FugueTree::spans`] and [`FugueTree::run`].
//!
//! # Preconditions
//!
//! Only `Whole{Text}` and `TextOps` payloads touch the tree (§3.1). Per the
//! classification rules of §3.2, a switch back to `Text` from a non-text
//! kind emits one `Whole{Text}` seed before any further `TextOps`; histories
//! that violate this have no tree base under their `TextOps` offsets and are
//! outside the contract. All offsets are validated against the visible
//! projection, so malformed ops surface as [`TreeError`] rather than panic.

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

use crate::blob::{BlobError, BlobSource};
use crate::dag::FileDag;
use crate::ids::{FileId, SheetId};
use crate::mask::Mask;
use crate::sheet::{ContentKind, PosOp, Sheet, SheetPayload};

/// Index of a node in a [`FugueTree`]. `0` is the ROOT sentinel.
pub type NodeId = u32;

/// The ROOT sentinel: not a document byte, and never present in a [`Span`].
pub const ROOT: NodeId = 0;

/// "No node" for links in the order index.
const NONE: NodeId = NodeId::MAX;

/// Single ordering key for sibling lists (§3.4). Lazy splits inherit the key
/// with `byte_offset` advanced past the left half.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeKey {
    pub origin_sheet: SheetId,
    pub op_index: u32,
    pub byte_offset: u32,
}

/// Identity of one insert run: the bytes inserted by a single
/// `PosOp::Insert`, or the insert part of a `Whole{Text}` replay. Stable
/// across lazy splits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RunId(pub u32);

/// Per-run metadata for hazard detection (§3.6.1).
///
/// The anchors are the visible bytes immediately before and after the
/// insertion point *at write time*, shared by every byte of the run. `None`
/// means `ROOT` / `END`. Storing the byte value (rather than a node id)
/// keeps them exact across later splits and deletions of the anchor nodes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunInfo {
    /// Sheet whose payload created this run.
    pub sheet: SheetId,
    /// `(origin sheet, byte value)` of the visible byte immediately before
    /// the insertion point, or `None` for ROOT.
    pub left: Option<(SheetId, u8)>,
    /// `(origin sheet, byte value)` of the visible byte immediately after
    /// the insertion point, or `None` for END.
    pub right: Option<(SheetId, u8)>,
    /// Last byte of the whole run (not just the current fragment).
    pub last_byte: Option<u8>,
}

/// One span of the tree in document order (visible or hidden).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span<'a> {
    /// Identity of the insert run this span belongs to.
    pub run: RunId,
    /// Sheet that inserted these bytes.
    pub origin: SheetId,
    /// The ordering [`NodeKey`] of the node this span is the fragment of:
    /// `origin_sheet == origin`, `op_index` the PosOp that created the run,
    /// and `byte_offset` the fragment's start offset within that op's bytes.
    /// The exact per-byte identity of span byte `i` is therefore
    /// `(origin, key.op_index, key.byte_offset + i)` (§3.8.4's key shape);
    /// lazy splits inherit the key with `byte_offset` advanced past the left
    /// half, so the derived key is the byte's offset in the original op.
    pub key: NodeKey,
    /// Sheets whose deletions hide these bytes (multi-deleter, so undo
    /// resurrects them).
    pub deleters: &'a [SheetId],
    /// The bytes of this span (fragments of a split run carry their slice).
    pub bytes: &'a [u8],
}

impl Span<'_> {
    /// The visibility equation §3.5: `origin ∈ mask ∧ deleters ∩ mask = ∅`.
    pub fn visible(&self, mask: &Mask) -> bool {
        mask.contains(self.origin) && self.deleters.iter().all(|deleter| !mask.contains(*deleter))
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TreeError {
    #[error("sheet {0} is not in the DAG")]
    SheetNotInDag(SheetId),
    #[error("replay set is not causally closed: sheet {sheet} needs parent {parent}")]
    ReplaySetNotClosed { sheet: SheetId, parent: SheetId },
    #[error("sheet {0} has already been replayed")]
    AlreadyReplayed(SheetId),
    #[error("sheet {0} is not later than the last replayed sheet {1}")]
    NotLater(SheetId, SheetId),
    #[error("sheet {sheet} depends on sheets missing from the tree: {missing:?}")]
    MissingDependencies { sheet: SheetId, missing: Mask },
    #[error("sheet {0} has more PosOps than a NodeKey can index")]
    TooManyOps(SheetId),
    #[error("insert offset {pos} is outside the {len}-byte projection")]
    OffsetOutOfRange { pos: usize, len: usize },
    #[error("delete range {pos}..{end} is outside the {len}-byte projection")]
    RangeOutOfRange { pos: usize, end: usize, len: usize },
    #[error("insert run of {0} bytes cannot be keyed")]
    RunTooLarge(usize),
    #[error("tree node count exceeds u32::MAX")]
    TooManyNodes,
    #[error(transparent)]
    Blob(#[from] BlobError),
    #[error("corrupt tree checkpoint: {0}")]
    CorruptCheckpoint(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Node {
    key: NodeKey,
    run: RunId,
    /// Slice into the arena.
    start: usize,
    end: usize,
    /// Multi-deleter set, never a boolean tombstone (§3.4).
    deleters: SmallVec<[SheetId; 2]>,
    parent: Option<NodeId>,
    left_children: Vec<NodeId>,
    right_children: Vec<NodeId>,
    // Transient prepare state; rebuilt after deserialization.
    #[serde(skip)]
    known: bool,
    #[serde(skip)]
    visible: bool,
}

/// Implicit treap over the nodes in document order, indexed by [`NodeId`].
///
/// Index `0` is a placeholder for [`ROOT`], which is not part of the
/// document. `size` counts entries, `vis` sums visible bytes, and `known`
/// counts nodes whose origin is in the current `Known(S)` set.
struct OrderIndex {
    root: NodeId,
    left: Vec<NodeId>,
    right: Vec<NodeId>,
    parent: Vec<NodeId>,
    priority: Vec<u64>,
    size: Vec<u32>,
    vis: Vec<usize>,
    known: Vec<u32>,
    own_vis: Vec<usize>,
    own_known: Vec<u32>,
}

fn priority_of(id: NodeId) -> u64 {
    let mut z = (id as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

impl OrderIndex {
    fn new() -> Self {
        OrderIndex {
            root: NONE,
            left: vec![NONE],
            right: vec![NONE],
            parent: vec![NONE],
            priority: vec![0],
            size: vec![0],
            vis: vec![0],
            known: vec![0],
            own_vis: vec![0],
            own_known: vec![0],
        }
    }

    /// Append a detached entry; the returned id equals the [`NodeId`] the
    /// caller is about to create (arrays stay index-aligned with nodes).
    fn push(&mut self, own_vis: usize, own_known: u32) -> NodeId {
        let id = u32::try_from(self.left.len()).expect("node count is bounded by TreeError");
        debug_assert_ne!(id, NONE);
        self.left.push(NONE);
        self.right.push(NONE);
        self.parent.push(NONE);
        self.priority.push(priority_of(id));
        self.size.push(1);
        self.vis.push(own_vis);
        self.known.push(own_known);
        self.own_vis.push(own_vis);
        self.own_known.push(own_known);
        id
    }

    fn size_of(&self, id: NodeId) -> u32 {
        if id == NONE {
            0
        } else {
            self.size[id as usize]
        }
    }

    fn vis_of(&self, id: NodeId) -> usize {
        if id == NONE { 0 } else { self.vis[id as usize] }
    }

    fn known_of(&self, id: NodeId) -> u32 {
        if id == NONE {
            0
        } else {
            self.known[id as usize]
        }
    }

    fn update(&mut self, id: NodeId) {
        let index = id as usize;
        let left = self.left[index];
        let right = self.right[index];
        self.size[index] = 1 + self.size_of(left) + self.size_of(right);
        self.vis[index] = self.own_vis[index] + self.vis_of(left) + self.vis_of(right);
        self.known[index] = self.own_known[index] + self.known_of(left) + self.known_of(right);
    }

    fn pull_to_root(&mut self, mut id: NodeId) {
        loop {
            self.update(id);
            let parent = self.parent[id as usize];
            if parent == NONE {
                return;
            }
            id = parent;
        }
    }

    /// Number of entries before `id`.
    fn rank(&self, id: NodeId) -> usize {
        let mut rank = self.size_of(self.left[id as usize]) as usize;
        let mut current = id;
        loop {
            let parent = self.parent[current as usize];
            if parent == NONE {
                return rank;
            }
            if self.right[parent as usize] == current {
                rank += 1 + self.size_of(self.left[parent as usize]) as usize;
            }
            current = parent;
        }
    }

    /// Split into the first `count` entries and the rest.
    fn split(&mut self, node: NodeId, count: usize) -> (NodeId, NodeId) {
        if node == NONE {
            return (NONE, NONE);
        }
        let left = self.left[node as usize];
        let left_size = self.size_of(left) as usize;
        if count <= left_size {
            let (a, b) = self.split(left, count);
            self.left[node as usize] = b;
            if b != NONE {
                self.parent[b as usize] = node;
            }
            self.update(node);
            self.parent[node as usize] = NONE;
            (a, node)
        } else {
            let right = self.right[node as usize];
            let (a, b) = self.split(right, count - left_size - 1);
            self.right[node as usize] = a;
            if a != NONE {
                self.parent[a as usize] = node;
            }
            self.update(node);
            self.parent[node as usize] = NONE;
            (node, b)
        }
    }

    fn merge(&mut self, a: NodeId, b: NodeId) -> NodeId {
        if a == NONE {
            if b != NONE {
                self.parent[b as usize] = NONE;
            }
            return b;
        }
        if b == NONE {
            self.parent[a as usize] = NONE;
            return a;
        }
        if self.priority[a as usize] > self.priority[b as usize] {
            let right = self.merge(self.right[a as usize], b);
            self.right[a as usize] = right;
            if right != NONE {
                self.parent[right as usize] = a;
            }
            self.update(a);
            self.parent[a as usize] = NONE;
            a
        } else {
            let left = self.merge(a, self.left[b as usize]);
            self.left[b as usize] = left;
            if left != NONE {
                self.parent[left as usize] = b;
            }
            self.update(b);
            self.parent[b as usize] = NONE;
            b
        }
    }

    fn insert_at(&mut self, position: usize, id: NodeId) {
        debug_assert_eq!(self.parent[id as usize], NONE);
        debug_assert_eq!(self.left[id as usize], NONE);
        debug_assert_eq!(self.right[id as usize], NONE);
        let root = self.root;
        let (a, b) = self.split(root, position);
        let with_id = self.merge(a, id);
        self.root = self.merge(with_id, b);
    }

    fn insert_after(&mut self, anchor: NodeId, id: NodeId) {
        let position = self.rank(anchor) + 1;
        self.insert_at(position, id);
    }

    fn insert_before(&mut self, anchor: NodeId, id: NodeId) {
        let position = self.rank(anchor);
        self.insert_at(position, id);
    }

    fn append(&mut self, id: NodeId) {
        let root = self.root;
        self.root = self.merge(root, id);
    }

    fn set_own_vis(&mut self, id: NodeId, own_vis: usize) {
        let index = id as usize;
        if self.own_vis[index] == own_vis {
            return;
        }
        self.own_vis[index] = own_vis;
        self.pull_to_root(id);
    }

    fn set_own_known(&mut self, id: NodeId, own_known: u32) {
        let index = id as usize;
        if self.own_known[index] == own_known {
            return;
        }
        self.own_known[index] = own_known;
        self.pull_to_root(id);
    }

    fn visible_len(&self) -> usize {
        self.vis_of(self.root)
    }

    fn find_byte(&self, pos: usize) -> Option<(NodeId, usize)> {
        if pos >= self.vis_of(self.root) {
            return None;
        }
        let mut remaining = pos;
        let mut node = self.root;
        while node != NONE {
            let left = self.left[node as usize];
            let left_vis = self.vis_of(left);
            if remaining < left_vis {
                node = left;
                continue;
            }
            remaining -= left_vis;
            let own = self.own_vis[node as usize];
            if remaining < own {
                return Some((node, remaining));
            }
            remaining -= own;
            node = self.right[node as usize];
        }
        None
    }

    fn first_visible_in(&self, mut node: NodeId) -> Option<NodeId> {
        while node != NONE {
            let left = self.left[node as usize];
            if self.vis_of(left) > 0 {
                node = left;
                continue;
            }
            if self.own_vis[node as usize] > 0 {
                return Some(node);
            }
            let right = self.right[node as usize];
            if self.vis_of(right) > 0 {
                node = right;
                continue;
            }
            return None;
        }
        None
    }

    fn first_known_in(&self, mut node: NodeId) -> Option<NodeId> {
        while node != NONE {
            let left = self.left[node as usize];
            if self.known_of(left) > 0 {
                node = left;
                continue;
            }
            if self.own_known[node as usize] > 0 {
                return Some(node);
            }
            let right = self.right[node as usize];
            if self.known_of(right) > 0 {
                node = right;
                continue;
            }
            return None;
        }
        None
    }

    fn first_visible(&self) -> Option<NodeId> {
        self.first_visible_in(self.root)
    }

    fn first_known(&self) -> Option<NodeId> {
        self.first_known_in(self.root)
    }

    /// First entry with at least one visible byte at rank `start` or later.
    fn next_visible_after(&mut self, start: usize) -> Option<NodeId> {
        if start >= self.size_of(self.root) as usize {
            return None;
        }
        let root = self.root;
        let (a, b) = self.split(root, start);
        let found = self.first_visible_in(b);
        self.root = self.merge(a, b);
        found
    }

    /// First known entry at rank `start` or later.
    fn next_known_after(&mut self, start: usize) -> Option<NodeId> {
        if start >= self.size_of(self.root) as usize {
            return None;
        }
        let root = self.root;
        let (a, b) = self.split(root, start);
        let found = self.first_known_in(b);
        self.root = self.merge(a, b);
        found
    }
}

/// A per-file Fugue tree over a causally closed set of Sheets.
pub struct FugueTree {
    file_id: FileId,
    /// Append-only bytes of every inserted run, including deleted ones.
    arena: Vec<u8>,
    /// `nodes[0]` is [`ROOT`]; every other node is reachable from it.
    nodes: Vec<Node>,
    runs: Vec<RunInfo>,
    order: OrderIndex,
    origin_index: HashMap<SheetId, Vec<NodeId>>,
    deleter_index: HashMap<SheetId, Vec<NodeId>>,
    replayed: Mask,
    last_sheet: Option<SheetId>,
    /// Mask whose visible/hidden state the nodes currently reflect: the last
    /// replayed Sheet's parents plus that Sheet itself.
    state_parents: Mask,
    /// Mask whose known/unknown state the nodes currently reflect: the last
    /// replayed Sheet's `Known` set plus that Sheet itself.
    state_known: Mask,
    /// Whether `state_parents` is causally closed. Sequential captures keep
    /// this true, which makes the next Sheet's Known set exactly its parents.
    state_closed: bool,
}

impl fmt::Debug for FugueTree {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FugueTree")
            .field("file_id", &self.file_id)
            .field("nodes", &self.node_count())
            .field("runs", &self.runs.len())
            .field("replayed", &self.replayed.len())
            .field("last_sheet", &self.last_sheet)
            .finish()
    }
}

impl FugueTree {
    /// An empty tree for `file_id`.
    pub fn new(file_id: FileId) -> Self {
        let root = Node {
            key: NodeKey {
                origin_sheet: 0,
                op_index: 0,
                byte_offset: 0,
            },
            run: RunId(0),
            start: 0,
            end: 0,
            deleters: SmallVec::new(),
            parent: None,
            left_children: Vec::new(),
            right_children: Vec::new(),
            known: false,
            visible: false,
        };
        FugueTree {
            file_id,
            arena: Vec::new(),
            nodes: vec![root],
            runs: Vec::new(),
            order: OrderIndex::new(),
            origin_index: HashMap::new(),
            deleter_index: HashMap::new(),
            replayed: Mask::new(),
            last_sheet: None,
            state_parents: Mask::new(),
            state_known: Mask::new(),
            state_closed: true,
        }
    }

    /// Replay `replay_set` in SheetId order.
    ///
    /// The set must be causally closed (§3.4): every parent of every member
    /// must itself be a member. That makes it exactly the union of the masks
    /// to be projected plus their ancestors.
    pub fn build(
        dag: &FileDag,
        replay_set: &Mask,
        blobs: &dyn BlobSource,
    ) -> Result<Self, TreeError> {
        for id in replay_set.iter() {
            let sheet = dag.get(id).ok_or(TreeError::SheetNotInDag(id))?;
            for parent in sheet.parents.iter() {
                if !replay_set.contains(parent) {
                    return Err(TreeError::ReplaySetNotClosed { sheet: id, parent });
                }
            }
        }
        let mut tree = Self::new(dag.file_id());
        for id in replay_set.iter() {
            let sheet = dag.get(id).expect("validated above");
            tree.apply_sheet(dag, sheet, blobs, false)?;
        }
        Ok(tree)
    }

    /// Replay one later Sheet on top of this tree.
    ///
    /// `id` must exceed [`FugueTree::last_sheet`], and every Sheet in its
    /// Known set must already be in the tree; otherwise the insert placement
    /// would differ from a full replay, so this errors instead of guessing.
    /// On error the tree may be partially updated; rebuild it.
    pub fn extend(
        &mut self,
        dag: &FileDag,
        id: SheetId,
        blobs: &dyn BlobSource,
    ) -> Result<(), TreeError> {
        let sheet = dag.get(id).ok_or(TreeError::SheetNotInDag(id))?;
        if self.replayed.contains(id) {
            return Err(TreeError::AlreadyReplayed(id));
        }
        if let Some(last) = self.last_sheet {
            if id <= last {
                return Err(TreeError::NotLater(id, last));
            }
        }
        if dag.file_id() != self.file_id {
            return Err(TreeError::SheetNotInDag(id));
        }
        self.apply_sheet(dag, sheet, blobs, true)
    }

    fn apply_sheet(
        &mut self,
        dag: &FileDag,
        sheet: &Sheet,
        blobs: &dyn BlobSource,
        verify_dependencies: bool,
    ) -> Result<(), TreeError> {
        // Sequential capture: the new prepare version is exactly the previous
        // Sheet's state, so `Known(S) = S.parents = state_known` and no
        // existing node changes known/hidden state. This is the common path
        // and avoids materializing and diffing full history masks.
        if self.state_closed && sheet.parents == self.state_parents {
            self.state_parents.insert(sheet.id);
            self.state_known.insert(sheet.id);
        } else {
            let known = dag
                .known(sheet.id)
                .ok_or(TreeError::SheetNotInDag(sheet.id))?;
            if verify_dependencies {
                let missing = known.difference(&self.replayed);
                if !missing.is_empty() {
                    return Err(TreeError::MissingDependencies {
                        sheet: sheet.id,
                        missing,
                    });
                }
            }
            let parents_closed = known == sheet.parents;
            self.transition(sheet.id, &sheet.parents, known);
            self.state_closed = parents_closed;
        }
        match &sheet.payload {
            SheetPayload::TextOps(ops) => {
                for (index, op) in ops.iter().enumerate() {
                    let op_index =
                        u32::try_from(index).map_err(|_| TreeError::TooManyOps(sheet.id))?;
                    match op {
                        PosOp::Insert { byte_pos, bytes } => {
                            self.insert_run(sheet.id, op_index, *byte_pos, bytes)?;
                        }
                        PosOp::Delete { byte_pos, byte_len } => {
                            self.delete_range(sheet.id, *byte_pos, *byte_len)?;
                        }
                    }
                }
            }
            SheetPayload::Whole {
                blob,
                kind: ContentKind::Text,
                ..
            } => {
                // §3.1: a Whole{Text} replays as "delete every visible byte,
                // then insert the content".
                let bytes = blobs.blob(blob)?;
                self.delete_all_visible(sheet.id);
                if !bytes.is_empty() {
                    self.insert_run(sheet.id, 0, 0, bytes.as_ref())?;
                }
            }
            // Non-text Whole sheets and Meta changes never touch the tree.
            SheetPayload::Whole { .. } | SheetPayload::Meta { .. } => {}
        }
        self.replayed.insert(sheet.id);
        self.last_sheet = Some(sheet.id);
        Ok(())
    }

    /// Move every node's transient prepare state from the previous Sheet's
    /// version to Sheet `sheet`'s (§3.4 replay step 1).
    fn transition(&mut self, sheet: SheetId, parents: &Mask, known: Mask) {
        let mut new_parents = parents.clone();
        new_parents.insert(sheet);
        let mut new_known = known;
        new_known.insert(sheet);

        let mut affected: Vec<NodeId> = Vec::new();
        for id in new_known.symmetric_difference(&self.state_known).iter() {
            if let Some(nodes) = self.origin_index.get(&id) {
                affected.extend_from_slice(nodes);
            }
        }
        for id in new_parents.symmetric_difference(&self.state_parents).iter() {
            if let Some(nodes) = self.origin_index.get(&id) {
                affected.extend_from_slice(nodes);
            }
            if let Some(nodes) = self.deleter_index.get(&id) {
                affected.extend_from_slice(nodes);
            }
        }
        affected.sort_unstable();
        affected.dedup();

        for node in affected {
            let origin = self.nodes[node as usize].key.origin_sheet;
            self.set_known(node, new_known.contains(origin));
            let visible_now = self.is_visible_under(node, &new_parents);
            self.set_visible(node, visible_now);
        }

        self.state_parents = new_parents;
        self.state_known = new_known;
    }

    /// The visibility equation (§3.5) for one node under `mask`.
    fn is_visible_under(&self, node: NodeId, mask: &Mask) -> bool {
        let data = &self.nodes[node as usize];
        mask.contains(data.key.origin_sheet)
            && data.deleters.iter().all(|deleter| !mask.contains(*deleter))
    }

    fn set_known(&mut self, node: NodeId, known: bool) {
        if self.nodes[node as usize].known == known {
            return;
        }
        self.nodes[node as usize].known = known;
        self.order.set_own_known(node, u32::from(known));
    }

    fn set_visible(&mut self, node: NodeId, visible: bool) {
        if self.nodes[node as usize].visible == visible {
            return;
        }
        self.nodes[node as usize].visible = visible;
        let data = &self.nodes[node as usize];
        let own = if visible { data.end - data.start } else { 0 };
        self.order.set_own_vis(node, own);
    }

    /// Insert one run at visible byte offset `byte_pos`, using known-only
    /// Fugue placement.
    fn insert_run(
        &mut self,
        sheet: SheetId,
        op_index: u32,
        byte_pos: usize,
        bytes: &[u8],
    ) -> Result<(), TreeError> {
        let visible_len = self.visible_len();
        if byte_pos > visible_len {
            return Err(TreeError::OffsetOutOfRange {
                pos: byte_pos,
                len: visible_len,
            });
        }
        if bytes.is_empty() {
            return Ok(());
        }
        if bytes.len() > u32::MAX as usize {
            return Err(TreeError::RunTooLarge(bytes.len()));
        }
        if self.nodes.len() >= u32::MAX as usize {
            return Err(TreeError::TooManyNodes);
        }

        let (left, right) = self.split_at(byte_pos)?;
        let left_anchor = left.map(|node| {
            let data = &self.nodes[node as usize];
            (data.key.origin_sheet, self.arena[data.end - 1])
        });
        let right_anchor = right.map(|node| {
            let data = &self.nodes[node as usize];
            (data.key.origin_sheet, self.arena[data.start])
        });

        // §3.4, step 2.3, evaluated over known nodes only: if the left
        // origin has no known right child, attach as its right child;
        // otherwise attach as a left child of the next known node.
        let left_id = left.unwrap_or(ROOT);
        let has_known_right = self.nodes[left_id as usize]
            .right_children
            .iter()
            .any(|&child| self.nodes[child as usize].known);
        let (parent, side) = if has_known_right {
            let right_origin = if left_id == ROOT {
                self.order.first_known()
            } else {
                self.order.next_known_after(self.order.rank(left_id) + 1)
            };
            (
                right_origin.expect("a known right child implies a next known node"),
                Side::Left,
            )
        } else {
            (left_id, Side::Right)
        };

        let run_id = u32::try_from(self.runs.len()).map_err(|_| TreeError::TooManyNodes)?;
        let run = RunId(run_id);
        self.runs.push(RunInfo {
            sheet,
            left: left_anchor,
            right: right_anchor,
            last_byte: bytes.last().copied(),
        });
        let start = self.arena.len();
        self.arena.extend_from_slice(bytes);
        let end = self.arena.len();
        let id = self.push_node(
            NodeKey {
                origin_sheet: sheet,
                op_index,
                byte_offset: 0,
            },
            run,
            start..end,
            SmallVec::new(),
            true,
            true,
        )?;
        self.attach(parent, side, id);
        Ok(())
    }

    /// Lazily split the node under visible offset `pos - 1` if `pos` lies
    /// strictly inside it; return the visible neighbours of offset `pos`.
    fn split_at(&mut self, pos: usize) -> Result<(Option<NodeId>, Option<NodeId>), TreeError> {
        if pos == 0 {
            return Ok((None, self.order.first_visible()));
        }
        let (node, offset) = self
            .order
            .find_byte(pos - 1)
            .expect("pos <= visible_len and pos > 0");
        if offset + 1 < self.node_len(node) {
            let right = self.split(node, offset + 1)?;
            Ok((Some(node), Some(right)))
        } else {
            Ok((Some(node), self.successor_visible(node)))
        }
    }

    /// Split `node` at `offset` bytes into `node` (left half) and a new right
    /// half. The right half inherits the old right children and becomes the
    /// (key-first) right child of the left half; both halves keep the run id
    /// and deleters (§3.4).
    fn split(&mut self, node: NodeId, offset: usize) -> Result<NodeId, TreeError> {
        let (start, end, key, run, deleters, known, visible) = {
            let data = &self.nodes[node as usize];
            (
                data.start,
                data.end,
                data.key,
                data.run,
                data.deleters.clone(),
                data.known,
                data.visible,
            )
        };
        let split_at = start + offset;
        debug_assert!(start < split_at && split_at < end);
        let right_key = NodeKey {
            byte_offset: key.byte_offset + offset as u32,
            ..key
        };
        let inherited = std::mem::take(&mut self.nodes[node as usize].right_children);
        self.nodes[node as usize].end = split_at;
        let right = self.push_node(right_key, run, split_at..end, deleters, known, visible)?;
        self.nodes[right as usize].parent = Some(node);
        for &child in &inherited {
            self.nodes[child as usize].parent = Some(right);
        }
        self.nodes[right as usize].right_children = inherited;
        self.nodes[node as usize].right_children = vec![right];

        let left_own = if visible { offset } else { 0 };
        self.order.set_own_vis(node, left_own);
        self.order.insert_after(node, right);
        Ok(right)
    }

    /// Delete the visible byte range `[byte_pos, byte_pos + byte_len)`.
    fn delete_range(
        &mut self,
        sheet: SheetId,
        byte_pos: usize,
        byte_len: usize,
    ) -> Result<(), TreeError> {
        let visible_len = self.visible_len();
        let Some(end) = byte_pos.checked_add(byte_len) else {
            return Err(TreeError::RangeOutOfRange {
                pos: byte_pos,
                end: usize::MAX,
                len: visible_len,
            });
        };
        if byte_len == 0 {
            if byte_pos > visible_len {
                return Err(TreeError::RangeOutOfRange {
                    pos: byte_pos,
                    end,
                    len: visible_len,
                });
            }
            return Ok(());
        }
        if end > visible_len {
            return Err(TreeError::RangeOutOfRange {
                pos: byte_pos,
                end,
                len: visible_len,
            });
        }
        self.split_boundary(byte_pos)?;
        self.split_boundary(end)?;

        let (mut current, _) = self
            .order
            .find_byte(byte_pos)
            .expect("byte_pos < end <= visible_len");
        let mut remaining = byte_len;
        let mut covered = Vec::new();
        while remaining > 0 {
            let len = self.node_len(current);
            covered.push(current);
            remaining -= len;
            if remaining > 0 {
                current = self
                    .successor_visible(current)
                    .expect("the delete range lies inside the visible projection");
            }
        }
        for node in covered {
            self.add_deleter(node, sheet);
            self.set_visible(node, false);
        }
        Ok(())
    }

    /// Make `pos` a node boundary if it falls inside a visible node.
    fn split_boundary(&mut self, pos: usize) -> Result<(), TreeError> {
        if pos == 0 || pos >= self.visible_len() {
            return Ok(());
        }
        let (node, offset) = self.order.find_byte(pos - 1).expect("pos < visible_len");
        if offset + 1 < self.node_len(node) {
            self.split(node, offset + 1)?;
        }
        Ok(())
    }

    /// `Whole{Text}` replay step 1: hide every visible node under the
    /// Sheet's parents. No splits are needed because the whole file is being
    /// replaced.
    fn delete_all_visible(&mut self, sheet: SheetId) {
        let mut covered = Vec::new();
        let mut current = self.order.first_visible();
        while let Some(node) = current {
            covered.push(node);
            current = self.successor_visible(node);
        }
        for node in covered {
            self.add_deleter(node, sheet);
            self.set_visible(node, false);
        }
    }

    fn add_deleter(&mut self, node: NodeId, sheet: SheetId) {
        let added = {
            let data = &mut self.nodes[node as usize];
            if data.deleters.contains(&sheet) {
                false
            } else {
                data.deleters.push(sheet);
                true
            }
        };
        if added {
            self.deleter_index.entry(sheet).or_default().push(node);
        }
    }

    fn push_node(
        &mut self,
        key: NodeKey,
        run: RunId,
        bytes: std::ops::Range<usize>,
        deleters: SmallVec<[SheetId; 2]>,
        known: bool,
        visible: bool,
    ) -> Result<NodeId, TreeError> {
        let id = u32::try_from(self.nodes.len()).map_err(|_| TreeError::TooManyNodes)?;
        let own_vis = if visible { bytes.len() } else { 0 };
        self.nodes.push(Node {
            key,
            run,
            start: bytes.start,
            end: bytes.end,
            deleters: deleters.clone(),
            parent: None,
            left_children: Vec::new(),
            right_children: Vec::new(),
            known,
            visible,
        });
        let order_id = self.order.push(own_vis, u32::from(known));
        debug_assert_eq!(order_id, id);
        self.origin_index
            .entry(key.origin_sheet)
            .or_default()
            .push(id);
        for deleter in deleters.iter() {
            self.deleter_index.entry(*deleter).or_default().push(id);
        }
        Ok(id)
    }

    /// Link `child` to `parent` and insert it at the matching document
    /// position. `Side::Left` means `child` is a left child of its right
    /// origin, immediately before it. `Side::Right` means the child is the
    /// last right child, i.e. immediately after the parent's whole subtree.
    fn attach(&mut self, parent: NodeId, side: Side, child: NodeId) {
        let anchor = match side {
            Side::Left => Some(parent),
            Side::Right => {
                if parent == ROOT {
                    None
                } else {
                    // Computed before the Fugue link exists, so the child is
                    // not yet part of the parent's subtree.
                    Some(self.last_in_subtree(parent))
                }
            }
        };

        self.nodes[child as usize].parent = Some(parent);
        let key = self.nodes[child as usize].key;
        let position = {
            let list = match side {
                Side::Left => &self.nodes[parent as usize].left_children,
                Side::Right => &self.nodes[parent as usize].right_children,
            };
            list.partition_point(|&other| self.nodes[other as usize].key < key)
        };
        let list = match side {
            Side::Left => &mut self.nodes[parent as usize].left_children,
            Side::Right => &mut self.nodes[parent as usize].right_children,
        };
        // Replay order makes every new NodeKey the largest seen so far, so a
        // new sibling is always appended: `Side::Left` lands immediately
        // before the right origin, `Side::Right` after the parent subtree.
        debug_assert_eq!(
            position,
            list.len(),
            "new NodeKey must sort after every existing sibling"
        );
        list.insert(position, child);

        match anchor {
            Some(anchor) => match side {
                Side::Left => self.order.insert_before(anchor, child),
                Side::Right => self.order.insert_after(anchor, child),
            },
            None => self.order.append(child),
        }
    }

    /// Last node of `node`'s Fugue subtree in document order.
    fn last_in_subtree(&self, mut node: NodeId) -> NodeId {
        while let Some(&child) = self.nodes[node as usize].right_children.last() {
            node = child;
        }
        node
    }

    fn node_len(&self, node: NodeId) -> usize {
        self.nodes[node as usize].end - self.nodes[node as usize].start
    }

    /// The next visible node after `node` in document order.
    fn successor_visible(&mut self, node: NodeId) -> Option<NodeId> {
        let start = self.order.rank(node) + 1;
        self.order.next_visible_after(start)
    }

    /// Project `mask` through the visibility equation §3.5.
    pub fn project(&self, mask: &Mask) -> Vec<u8> {
        let mut out = Vec::new();
        for span in self.spans() {
            if span.visible(mask) {
                out.extend_from_slice(span.bytes);
            }
        }
        out
    }

    /// Every span in document order, visible or hidden.
    pub fn spans(&self) -> Spans<'_> {
        Spans {
            tree: self,
            stack: vec![Task::Visit(ROOT)],
        }
    }

    /// Metadata for one insert run.
    pub fn run(&self, id: RunId) -> Option<&RunInfo> {
        self.runs.get(id.0 as usize)
    }

    /// All runs in run-id order.
    pub fn runs(&self) -> impl Iterator<Item = (RunId, &RunInfo)> + '_ {
        self.runs
            .iter()
            .enumerate()
            .map(|(index, info)| (RunId(index as u32), info))
    }

    pub fn run_count(&self) -> usize {
        self.runs.len()
    }

    /// Visible byte length of the current prepare version.
    pub fn visible_len(&self) -> usize {
        self.order.visible_len()
    }

    /// Number of real nodes (excludes ROOT).
    pub fn node_count(&self) -> usize {
        self.nodes.len() - 1
    }

    pub fn file_id(&self) -> FileId {
        self.file_id
    }

    pub fn last_sheet(&self) -> Option<SheetId> {
        self.last_sheet
    }

    /// Sheets whose payloads this tree has replayed.
    pub fn replayed(&self) -> &Mask {
        &self.replayed
    }

    /// Serialize this tree as a checkpoint (postcard). Derived state
    /// (indexes, aggregates, prepare flags) is not stored; restoring
    /// recomputes it.
    pub fn to_checkpoint(&self) -> Vec<u8> {
        let snapshot = SnapshotRef {
            file_id: self.file_id,
            arena: &self.arena,
            nodes: &self.nodes,
            runs: &self.runs,
            replayed: &self.replayed,
            last_sheet: self.last_sheet,
            state_parents: &self.state_parents,
            state_known: &self.state_known,
            state_closed: self.state_closed,
        };
        postcard::to_allocvec(&snapshot)
            .expect("serializing an owned tree into a growable Vec cannot fail")
    }

    /// Restore a checkpoint produced by [`FugueTree::to_checkpoint`].
    pub fn from_checkpoint(bytes: &[u8]) -> Result<Self, TreeError> {
        let snapshot: Snapshot = postcard::from_bytes(bytes)
            .map_err(|error| TreeError::CorruptCheckpoint(error.to_string()))?;
        Self::from_snapshot(snapshot)
    }

    fn from_snapshot(mut snapshot: Snapshot) -> Result<Self, TreeError> {
        let corrupt = |reason: &str| TreeError::CorruptCheckpoint(reason.to_string());
        let count = snapshot.nodes.len();
        if count == 0 {
            return Err(corrupt("missing ROOT node"));
        }
        {
            let root = &snapshot.nodes[0];
            if root.parent.is_some()
                || !root.deleters.is_empty()
                || root.start != 0
                || root.end != 0
                || root.key
                    != (NodeKey {
                        origin_sheet: 0,
                        op_index: 0,
                        byte_offset: 0,
                    })
            {
                return Err(corrupt("node 0 is not the ROOT sentinel"));
            }
        }
        for (index, data) in snapshot.nodes.iter().enumerate().skip(1) {
            let Some(parent) = data.parent else {
                return Err(corrupt("non-root node without a parent"));
            };
            if parent as usize >= count {
                return Err(corrupt("parent index out of bounds"));
            }
            if data.start > data.end || data.end > snapshot.arena.len() {
                return Err(corrupt("node byte range outside the arena"));
            }
            if data.run.0 as usize >= snapshot.runs.len() {
                return Err(corrupt("node run index out of bounds"));
            }
            if !snapshot.replayed.contains(data.key.origin_sheet) {
                return Err(corrupt("node origin is not in the replayed set"));
            }
            for children in [&data.left_children, &data.right_children] {
                let mut previous: Option<NodeKey> = None;
                for &child in children {
                    if child == ROOT || child as usize >= count {
                        return Err(corrupt("child index out of bounds"));
                    }
                    if snapshot.nodes[child as usize].parent != Some(index as NodeId) {
                        return Err(corrupt("child does not point back at its parent"));
                    }
                    let key = snapshot.nodes[child as usize].key;
                    if previous.is_some_and(|previous| previous >= key) {
                        return Err(corrupt("sibling list is not strictly ordered"));
                    }
                    previous = Some(key);
                }
            }
        }
        {
            // ROOT's children are not covered by the per-node loop above.
            let root = &snapshot.nodes[0];
            for children in [&root.left_children, &root.right_children] {
                let mut previous: Option<NodeKey> = None;
                for &child in children {
                    if child == ROOT || child as usize >= count {
                        return Err(corrupt("ROOT child index out of bounds"));
                    }
                    if snapshot.nodes[child as usize].parent != Some(ROOT) {
                        return Err(corrupt("ROOT child does not point back at ROOT"));
                    }
                    let key = snapshot.nodes[child as usize].key;
                    if previous.is_some_and(|previous| previous >= key) {
                        return Err(corrupt("ROOT sibling list is not strictly ordered"));
                    }
                    previous = Some(key);
                }
            }
        }
        // Every non-root node must occur in exactly one of its parent's lists.
        for index in 1..count {
            let parent = snapshot.nodes[index].parent.expect("validated above") as usize;
            let id = index as NodeId;
            let in_left = snapshot.nodes[parent].left_children.contains(&id);
            let in_right = snapshot.nodes[parent].right_children.contains(&id);
            if in_left == in_right {
                return Err(corrupt("node is not linked exactly once from its parent"));
            }
        }

        // Traverse from ROOT: rejects cycles and unreachable nodes.
        let mut visited = vec![false; count];
        let mut stack = vec![ROOT];
        visited[ROOT as usize] = true;
        while let Some(node) = stack.pop() {
            let data = &snapshot.nodes[node as usize];
            for &child in data.left_children.iter().chain(data.right_children.iter()) {
                let child_index = child as usize;
                if visited[child_index] {
                    return Err(corrupt("node reachable more than once"));
                }
                visited[child_index] = true;
                stack.push(child);
            }
        }
        if visited.iter().any(|seen| !seen) {
            return Err(corrupt("unreachable node"));
        }

        for index in 1..count {
            let data = &mut snapshot.nodes[index];
            let origin = data.key.origin_sheet;
            data.known = snapshot.state_known.contains(origin);
            data.visible = snapshot.state_parents.contains(origin)
                && data
                    .deleters
                    .iter()
                    .all(|deleter| !snapshot.state_parents.contains(*deleter));
        }

        let mut tree = FugueTree {
            file_id: snapshot.file_id,
            arena: snapshot.arena,
            nodes: snapshot.nodes,
            runs: snapshot.runs,
            order: OrderIndex::new(),
            origin_index: HashMap::new(),
            deleter_index: HashMap::new(),
            replayed: snapshot.replayed,
            last_sheet: snapshot.last_sheet,
            state_parents: snapshot.state_parents,
            state_known: snapshot.state_known,
            state_closed: snapshot.state_closed,
        };

        // One order entry per node, index-aligned with NodeId.
        for index in 1..count {
            let data = &tree.nodes[index];
            let own_vis = if data.visible {
                data.end - data.start
            } else {
                0
            };
            let order_id = tree.order.push(own_vis, u32::from(data.known));
            debug_assert_eq!(order_id as usize, index);
            tree.origin_index
                .entry(data.key.origin_sheet)
                .or_default()
                .push(index as NodeId);
            for deleter in data.deleters.iter() {
                tree.deleter_index
                    .entry(*deleter)
                    .or_default()
                    .push(index as NodeId);
            }
        }

        // Link the entries in document order (the Fugue tree's in-order).
        let mut stack = vec![Task::Visit(ROOT)];
        while let Some(task) = stack.pop() {
            match task {
                Task::Emit(node) => {
                    if node != ROOT {
                        tree.order.append(node);
                    }
                }
                Task::Visit(node) => {
                    let data = &tree.nodes[node as usize];
                    for &child in data.right_children.iter().rev() {
                        stack.push(Task::Visit(child));
                    }
                    stack.push(Task::Emit(node));
                    for &child in data.left_children.iter().rev() {
                        stack.push(Task::Visit(child));
                    }
                }
            }
        }
        Ok(tree)
    }
}

#[derive(Serialize)]
struct SnapshotRef<'a> {
    file_id: FileId,
    arena: &'a [u8],
    nodes: &'a [Node],
    runs: &'a [RunInfo],
    replayed: &'a Mask,
    last_sheet: Option<SheetId>,
    state_parents: &'a Mask,
    state_known: &'a Mask,
    state_closed: bool,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    file_id: FileId,
    arena: Vec<u8>,
    nodes: Vec<Node>,
    runs: Vec<RunInfo>,
    replayed: Mask,
    last_sheet: Option<SheetId>,
    state_parents: Mask,
    state_known: Mask,
    state_closed: bool,
}

#[derive(Clone, Copy, Debug)]
enum Task {
    Visit(NodeId),
    Emit(NodeId),
}

/// Iterator over [`Span`]s in document order.
pub struct Spans<'a> {
    tree: &'a FugueTree,
    stack: Vec<Task>,
}

impl<'a> Iterator for Spans<'a> {
    type Item = Span<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let tree = self.tree;
        loop {
            match self.stack.pop()? {
                Task::Emit(node) => {
                    if node == ROOT {
                        continue;
                    }
                    let data = &tree.nodes[node as usize];
                    return Some(Span {
                        run: data.run,
                        origin: data.key.origin_sheet,
                        key: data.key,
                        deleters: &data.deleters,
                        bytes: &tree.arena[data.start..data.end],
                    });
                }
                Task::Visit(node) => {
                    let data = &tree.nodes[node as usize];
                    for &child in data.right_children.iter().rev() {
                        self.stack.push(Task::Visit(child));
                    }
                    self.stack.push(Task::Emit(node));
                    for &child in data.left_children.iter().rev() {
                        self.stack.push(Task::Visit(child));
                    }
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::{BlobError, MemBlobs, hash_bytes};
    use crate::ids::ActorId;
    use crate::sheet::{PosOp, SheetFlags};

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
            timestamp_ns: 0,
            payload,
        }
    }

    fn insert(pos: usize, bytes: &[u8]) -> PosOp {
        PosOp::Insert {
            byte_pos: pos,
            bytes: bytes.to_vec(),
        }
    }

    fn delete(pos: usize, len: usize) -> PosOp {
        PosOp::Delete {
            byte_pos: pos,
            byte_len: len,
        }
    }

    struct Fixture {
        dag: FileDag,
        blobs: MemBlobs,
    }

    impl Fixture {
        fn new() -> Self {
            Fixture {
                dag: FileDag::new(FILE),
                blobs: MemBlobs::default(),
            }
        }

        fn ops(&mut self, id: SheetId, parents: &[SheetId], ops: Vec<PosOp>) -> SheetId {
            self.dag
                .insert(sheet(id, parents, SheetPayload::TextOps(ops)))
                .unwrap();
            id
        }

        fn whole(
            &mut self,
            id: SheetId,
            parents: &[SheetId],
            content: &[u8],
            kind: ContentKind,
        ) -> SheetId {
            let blob = self.blobs.put(content);
            self.dag
                .insert(sheet(
                    id,
                    parents,
                    SheetPayload::Whole {
                        blob,
                        size: content.len() as u64,
                        kind,
                    },
                ))
                .unwrap();
            id
        }

        fn meta(&mut self, id: SheetId, parents: &[SheetId], mode: u32) -> SheetId {
            self.dag
                .insert(sheet(id, parents, SheetPayload::Meta { mode }))
                .unwrap();
            id
        }

        fn build(&self, ids: &[SheetId]) -> Result<FugueTree, TreeError> {
            let mask: Mask = ids.iter().copied().collect();
            FugueTree::build(&self.dag, &mask, &self.blobs)
        }
    }

    fn project(tree: &FugueTree, ids: &[SheetId]) -> Vec<u8> {
        let mask: Mask = ids.iter().copied().collect();
        tree.project(&mask)
    }

    #[test]
    fn empty_tree_projects_nothing() {
        let tree = FugueTree::new(FILE);
        assert_eq!(tree.visible_len(), 0);
        assert_eq!(tree.node_count(), 0);
        assert_eq!(tree.run_count(), 0);
        assert!(tree.project(&Mask::new()).is_empty());
        assert_eq!(tree.spans().count(), 0);
        assert_eq!(tree.last_sheet(), None);
        assert_eq!(tree.file_id(), FILE);
        assert!(tree.run(RunId(0)).is_none());
    }

    #[test]
    fn basic_insert_delete_and_anchors() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(1, b"X")]);
        let tree = fx.build(&[1, 2]).unwrap();
        assert_eq!(project(&tree, &[1]), b"AB");
        assert_eq!(project(&tree, &[1, 2]), b"AXB");
        assert_eq!(tree.visible_len(), 3);
        assert_eq!(tree.node_count(), 3); // A, X, B

        let spans: Vec<_> = tree.spans().collect();
        assert_eq!(spans.len(), 3);
        assert_eq!(spans[0].bytes, b"A");
        assert_eq!(spans[1].bytes, b"X");
        assert_eq!(spans[2].bytes, b"B");
        assert_eq!(spans[0].run, spans[2].run, "split keeps run identity");

        let run_x = tree.run(spans[1].run).unwrap();
        assert_eq!(run_x.sheet, 2);
        assert_eq!(run_x.left, Some((1, b'A')));
        assert_eq!(run_x.right, Some((1, b'B')));
        assert_eq!(run_x.last_byte, Some(b'X'));

        // Delete the X again; the run metadata is unchanged.
        fx.ops(3, &[1, 2], vec![delete(1, 1)]);
        let tree = fx.build(&[1, 2, 3]).unwrap();
        assert_eq!(project(&tree, &[1, 2, 3]), b"AB");
        assert_eq!(project(&tree, &[1, 2]), b"AXB");
        let buried: Vec<_> = tree.spans().filter(|span| span.bytes == b"X").collect();
        assert_eq!(buried.len(), 1);
        assert_eq!(buried[0].deleters, &[3]);
        assert_eq!(tree.run(buried[0].run).unwrap().left, Some((1, b'A')));
    }

    #[test]
    fn build_rejects_open_replay_sets() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"a", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(1, b"b")]);
        assert!(matches!(
            fx.build(&[2]),
            Err(TreeError::ReplaySetNotClosed {
                sheet: 2,
                parent: 1
            })
        ));
        assert!(matches!(
            fx.build(&[1, 9]),
            Err(TreeError::SheetNotInDag(9))
        ));
        // A causally closed set that skips a sibling Sheet is fine.
        let tree = fx.build(&[1]).unwrap();
        assert_eq!(tree.replayed().len(), 1);
    }

    #[test]
    fn missing_whole_text_blob_errors() {
        let mut fx = Fixture::new();
        let blob = hash_bytes(b"not stored");
        fx.dag
            .insert(sheet(
                1,
                &[],
                SheetPayload::Whole {
                    blob,
                    size: 10,
                    kind: ContentKind::Text,
                },
            ))
            .unwrap();
        let replay: Mask = [1].into_iter().collect();
        match FugueTree::build(&fx.dag, &replay, &fx.blobs) {
            Err(TreeError::Blob(BlobError::Missing(found))) => assert_eq!(found, blob),
            other => panic!("unexpected result: {other:?}"),
        }
    }

    #[test]
    fn extend_validates_and_matches_build() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(1, b"X")]);
        fx.ops(3, &[1, 2], vec![insert(3, b"Y")]);
        let mut incremental = fx.build(&[1]).unwrap();
        incremental.extend(&fx.dag, 2, &fx.blobs).unwrap();
        incremental.extend(&fx.dag, 3, &fx.blobs).unwrap();
        let full = fx.build(&[1, 2, 3]).unwrap();
        let mask: Mask = [1, 2, 3].into_iter().collect();
        assert_eq!(incremental.project(&mask), full.project(&mask));
        assert_eq!(incremental.project(&mask), b"AXBY");
        assert_eq!(incremental.spans().count(), full.spans().count());

        assert!(matches!(
            incremental.extend(&fx.dag, 3, &fx.blobs),
            Err(TreeError::AlreadyReplayed(3))
        ));
        assert!(matches!(
            incremental.extend(&fx.dag, 99, &fx.blobs),
            Err(TreeError::SheetNotInDag(99))
        ));

        // Extending a tree built from an unrelated file is rejected.
        let mut other_tree = FugueTree::new(FILE + 1);
        assert!(matches!(
            other_tree.extend(&fx.dag, 1, &fx.blobs),
            Err(TreeError::SheetNotInDag(1))
        ));
    }

    #[test]
    fn extend_requires_known_dependencies() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"a", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(1, b"b")]);
        fx.ops(3, &[1], vec![insert(1, b"c")]);
        fx.ops(4, &[2, 3], vec![insert(2, b"d")]);

        // Sheet 4 knows sheet 3, which is absent from this tree.
        let mut tree = fx.build(&[1, 2]).unwrap();
        let error = tree.extend(&fx.dag, 4, &fx.blobs).unwrap_err();
        match error {
            TreeError::MissingDependencies { sheet, missing } => {
                assert_eq!(sheet, 4);
                assert_eq!(missing, [3].into_iter().collect());
            }
            other => panic!("unexpected error: {other:?}"),
        }

        // A concurrent sibling whose parents are present is allowed.
        let mut tree = fx.build(&[1, 3]).unwrap();
        // Sheet 2 is earlier than the last replayed sheet (3).
        assert!(matches!(
            tree.extend(&fx.dag, 2, &fx.blobs),
            Err(TreeError::NotLater(2, 3))
        ));
    }

    #[test]
    fn invalid_offsets_error() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"ab", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(3, b"x")]);
        assert!(matches!(
            fx.build(&[1, 2]),
            Err(TreeError::OffsetOutOfRange { pos: 3, len: 2 })
        ));

        let mut fx = Fixture::new();
        fx.whole(1, &[], b"ab", ContentKind::Text);
        fx.ops(2, &[1], vec![delete(1, 5)]);
        match fx.build(&[1, 2]) {
            Err(TreeError::RangeOutOfRange {
                pos: 1,
                end: 6,
                len: 2,
            }) => {}
            other => panic!("unexpected result: {other:?}"),
        }

        let mut fx = Fixture::new();
        fx.whole(1, &[], b"ab", ContentKind::Text);
        fx.ops(2, &[1], vec![delete(3, 0)]);
        assert!(matches!(
            fx.build(&[1, 2]),
            Err(TreeError::RangeOutOfRange { pos: 3, len: 2, .. })
        ));

        // Zero-length delete inside the projection is a no-op.
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"ab", ContentKind::Text);
        fx.ops(2, &[1], vec![delete(2, 0)]);
        let tree = fx.build(&[1, 2]).unwrap();
        assert_eq!(project(&tree, &[1, 2]), b"ab");
    }

    #[test]
    fn whole_text_reset_hides_everything_visible() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.whole(2, &[1], b"CD", ContentKind::Text);
        let tree = fx.build(&[1, 2]).unwrap();
        assert_eq!(project(&tree, &[1]), b"AB");
        assert_eq!(project(&tree, &[1, 2]), b"CD");
        // Undoing the reset resurrects the original bytes.
        assert_eq!(project(&tree, &[1]), b"AB");
        // The empty reset is legal and projects to nothing.
        fx.whole(3, &[1, 2], b"", ContentKind::Text);
        let tree = fx.build(&[1, 2, 3]).unwrap();
        assert_eq!(project(&tree, &[1, 2, 3]), b"");
    }

    #[test]
    fn non_text_and_meta_sheets_do_not_touch_the_tree() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.whole(2, &[1], b"binary", ContentKind::Binary);
        fx.meta(3, &[1, 2], 0o755);
        let tree = fx.build(&[1, 2, 3]).unwrap();
        assert_eq!(project(&tree, &[1, 2, 3]), b"AB");
        assert_eq!(tree.node_count(), 1);
        assert_eq!(tree.run_count(), 1);
    }

    #[test]
    fn checkpoint_roundtrip_preserves_structure_and_state() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(1, b"X")]);
        fx.ops(3, &[1], vec![insert(1, b"Y")]);
        fx.ops(4, &[1, 2], vec![insert(2, b"Z")]);
        let full = fx.build(&[1, 2, 3, 4]).unwrap();
        let bytes = full.to_checkpoint();
        let restored = FugueTree::from_checkpoint(&bytes).unwrap();

        assert_eq!(restored.node_count(), full.node_count());
        assert_eq!(restored.run_count(), full.run_count());
        assert_eq!(restored.replayed(), full.replayed());
        assert_eq!(restored.file_id(), full.file_id());
        let spans_a: Vec<_> = full.spans().collect();
        let spans_b: Vec<_> = restored.spans().collect();
        assert_eq!(spans_a, spans_b);
        for mask in [
            Mask::new(),
            [1].into_iter().collect::<Mask>(),
            [1, 2, 3].into_iter().collect::<Mask>(),
            [1, 2, 3, 4].into_iter().collect::<Mask>(),
        ] {
            assert_eq!(full.project(&mask), restored.project(&mask));
        }
    }

    #[test]
    fn restore_then_extend_equals_full_replay() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"0123456789", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(5, b"X"), delete(0, 1)]);
        fx.ops(3, &[1, 2], vec![insert(0, b"Y")]);
        fx.ops(4, &[1, 2], vec![delete(2, 3)]);
        fx.ops(5, &[1, 2, 3, 4], vec![insert(1, b"Z")]);

        let checkpoint = fx.build(&[1, 2]).unwrap().to_checkpoint();
        let mut restored = FugueTree::from_checkpoint(&checkpoint).unwrap();
        for id in [3, 4, 5] {
            restored.extend(&fx.dag, id, &fx.blobs).unwrap();
        }
        let full = fx.build(&[1, 2, 3, 4, 5]).unwrap();
        let all: Mask = [1, 2, 3, 4, 5].into_iter().collect();
        assert_eq!(restored.project(&all), full.project(&all));
        assert_eq!(
            restored.spans().collect::<Vec<_>>(),
            full.spans().collect::<Vec<_>>()
        );
        assert_eq!(
            restored.runs().collect::<Vec<_>>(),
            full.runs().collect::<Vec<_>>()
        );
    }

    #[test]
    fn corrupt_checkpoints_are_rejected() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        let tree = fx.build(&[1]).unwrap();
        let bytes = tree.to_checkpoint();

        assert!(matches!(
            FugueTree::from_checkpoint(&[]),
            Err(TreeError::CorruptCheckpoint(_))
        ));
        assert!(matches!(
            FugueTree::from_checkpoint(&bytes[..bytes.len() / 2]),
            Err(TreeError::CorruptCheckpoint(_))
        ));

        // Truncation is not the only corruption: a snapshot with an empty
        // node table has no ROOT.
        let empty = postcard::to_allocvec(&Snapshot {
            file_id: FILE,
            arena: Vec::new(),
            nodes: Vec::new(),
            runs: Vec::new(),
            replayed: Mask::new(),
            last_sheet: None,
            state_parents: Mask::new(),
            state_known: Mask::new(),
            state_closed: true,
        })
        .unwrap();
        assert!(matches!(
            FugueTree::from_checkpoint(&empty),
            Err(TreeError::CorruptCheckpoint(reason)) if reason.contains("ROOT")
        ));

        // A non-root node without a parent is rejected.
        let mut bad: Snapshot = postcard::from_bytes(&bytes).unwrap();
        bad.nodes.push(Node {
            key: NodeKey {
                origin_sheet: 1,
                op_index: 0,
                byte_offset: 0,
            },
            run: RunId(0),
            start: 0,
            end: 0,
            deleters: SmallVec::new(),
            parent: None,
            left_children: Vec::new(),
            right_children: Vec::new(),
            known: false,
            visible: false,
        });
        let encoded = postcard::to_allocvec(&bad).unwrap();
        assert!(matches!(
            FugueTree::from_checkpoint(&encoded),
            Err(TreeError::CorruptCheckpoint(reason)) if reason.contains("parent")
        ));

        // An out-of-bounds ROOT child must be rejected, not index a slice.
        let mut bad: Snapshot = postcard::from_bytes(&bytes).unwrap();
        bad.nodes[0].right_children.push(999);
        let encoded = postcard::to_allocvec(&bad).unwrap();
        assert!(matches!(
            FugueTree::from_checkpoint(&encoded),
            Err(TreeError::CorruptCheckpoint(reason)) if reason.contains("ROOT child")
        ));
    }

    #[test]
    fn span_visibility_equation() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.ops(2, &[1], vec![delete(0, 1)]);
        let tree = fx.build(&[1, 2]).unwrap();
        let mut mask = Mask::new();
        mask.insert(1);
        let spans: Vec<_> = tree.spans().collect();
        assert!(spans[0].visible(&mask));
        assert!(spans[1].visible(&mask));
        mask.insert(2);
        assert!(!spans[0].visible(&mask));
        assert!(spans[1].visible(&mask));
        assert_eq!(spans[0].len(), 1);
        assert!(!spans[0].is_empty());
    }
}
#[cfg(test)]
mod order_tests {
    use super::*;

    #[test]
    fn treap_rank_and_search() {
        let mut order = OrderIndex::new();
        let own = [3usize, 0, 5, 0, 2, 0, 4];
        let mut ids = Vec::new();
        for &value in &own {
            ids.push(order.push(value, 1));
        }
        // Insert in a scrambled document order: merge/insert must maintain
        // both rank and aggregates.
        let document = [ids[3], ids[0], ids[6], ids[2], ids[5], ids[1], ids[4]];
        for (position, &id) in document.iter().enumerate() {
            order.insert_at(position, id);
        }
        assert_eq!(order.size_of(order.root), 7);
        for (rank, &id) in document.iter().enumerate() {
            assert_eq!(order.rank(id), rank);
        }
        // Visible bytes per document position: 0, 3, 4, 5, 0, 0, 2.
        assert_eq!(order.visible_len(), 14);
        let mut found = Vec::new();
        let mut start = 0;
        while let Some(id) = order.next_visible_after(start) {
            found.push(order.rank(id));
            start = order.rank(id) + 1;
        }
        assert_eq!(found, vec![1, 2, 3, 6]);
        assert_eq!(order.first_visible(), Some(document[1]));

        let mut known = Vec::new();
        let mut start = 0;
        while let Some(id) = order.next_known_after(start) {
            known.push(order.rank(id));
            start = order.rank(id) + 1;
        }
        assert_eq!(known, vec![0, 1, 2, 3, 4, 5, 6]);

        // find_byte walks by visible offset.
        assert_eq!(order.find_byte(0), Some((document[1], 0)));
        assert_eq!(order.find_byte(2), Some((document[1], 2)));
        assert_eq!(order.find_byte(3), Some((document[2], 0)));
        assert_eq!(order.find_byte(6), Some((document[2], 3)));
        assert_eq!(order.find_byte(7), Some((document[3], 0)));
        assert_eq!(order.find_byte(11), Some((document[3], 4)));
        assert_eq!(order.find_byte(12), Some((document[6], 0)));
        assert_eq!(order.find_byte(13), Some((document[6], 1)));
        assert_eq!(order.find_byte(14), None);

        // Toggling visibility and known flags updates aggregates.
        order.set_own_vis(document[1], 0);
        assert_eq!(order.visible_len(), 11);
        assert_eq!(
            order.next_visible_after(0).map(|id| order.rank(id)),
            Some(2)
        );
        order.set_own_known(document[0], 0);
        assert_eq!(order.next_known_after(0).map(|id| order.rank(id)), Some(1));
    }

    #[test]
    fn treap_deep_inserts_stay_shallow() {
        let mut order = OrderIndex::new();
        let ids: Vec<NodeId> = (0..2000).map(|_| order.push(1, 1)).collect();
        for &id in &ids {
            order.append(id);
        }
        // Deterministic priorities must keep the implicit treap balanced.
        let mut depth = 0;
        let mut stack = vec![(order.root, 1usize)];
        while let Some((node, level)) = stack.pop() {
            if node == NONE {
                continue;
            }
            depth = depth.max(level);
            stack.push((order.left[node as usize], level + 1));
            stack.push((order.right[node as usize], level + 1));
        }
        assert!(depth < 64, "treap depth {depth} is not logarithmic");
        assert_eq!(order.rank(ids[1999]), 1999);
        assert_eq!(order.visible_len(), 2000);
    }
}
