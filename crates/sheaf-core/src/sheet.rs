//! Sheets: immutable records of one captured content change (design §3.1).

use serde::{Deserialize, Serialize};

use crate::blob::BlobHash;
use crate::ids::{ActorId, FileId, OpGroupId, SheetId};
use crate::mask::Mask;

/// Sheet flag bits (§3.6.2, §4.6).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SheetFlags(pub u32);

impl SheetFlags {
    pub const NONE: SheetFlags = SheetFlags(0);
    /// A conflict Sheet written by the ConflictMarkers policy (§3.6.2).
    pub const CONFLICT: SheetFlags = SheetFlags(1 << 0);
    /// A stale write recorded writer-wins; `Sheet::stale_base` holds the
    /// session's `last_read_mask` (§4.6).
    pub const STALE_WRITE: SheetFlags = SheetFlags(1 << 1);

    pub fn contains(self, other: SheetFlags) -> bool {
        self.0 & other.0 == other.0
    }

    pub fn union(self, other: SheetFlags) -> SheetFlags {
        SheetFlags(self.0 | other.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sheet {
    pub id: SheetId,
    pub file_id: FileId,
    /// The exact set of sheets whose projection `payload` was diffed against
    /// (the prepare version). It is the full ON set at write time, NOT a
    /// frontier, and it is not necessarily causally closed.
    ///
    /// Relations derived from it (normative, refines §3.6.1):
    /// * `saw(b, a)` ⇔ `a ∈ b.parents` (a's effects were visible to b).
    /// * `Known(S) = S.parents ∪ Ancestors*(S.parents)` (placement, §3.4).
    pub parents: Mask,
    pub actor: ActorId,
    pub op_group: Option<OpGroupId>,
    pub flags: SheetFlags,
    /// For `STALE_WRITE` sheets: the writer session's `last_read_mask` (§4.6).
    pub stale_base: Option<Mask>,
    /// Informational only. Never used for ordering or LWW.
    pub timestamp_ns: u64,
    pub payload: SheetPayload,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SheetPayload {
    /// Positional edits on the UTF-8 projection of `parents`, applied in
    /// order; each op's `byte_pos` is relative to the document after the
    /// previous ops of the same Sheet (§3.3 step 5). Offsets lie on UTF-8
    /// char boundaries.
    TextOps(Vec<PosOp>),
    /// Whole-content replacement (§3.1). Only `ContentKind::Text` enters the
    /// Fugue tree; other kinds resolve by highest-SheetId LWW.
    Whole {
        blob: BlobHash,
        size: u64,
        kind: ContentKind,
    },
    /// Mode / exec-bit change.
    Meta { mode: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ContentKind {
    /// Enters the Fugue tree; selective undo.
    Text,
    /// `lww`-classified or oversize text: whole-blob LWW, never enters the tree.
    TextLww,
    Binary,
    /// Blob holds the link target bytes.
    Symlink,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PosOp {
    Insert { byte_pos: usize, bytes: Vec<u8> },
    Delete { byte_pos: usize, byte_len: usize },
}

/// On-disk encoding of `parents` as a delta against the previous Sheet of the
/// same file in SheetId order (§3.1). A sequential edit is `add = [prev]`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentsDelta {
    pub add: Vec<SheetId>,
    pub remove: Vec<SheetId>,
}

impl ParentsDelta {
    /// Delta turning `base` into `next`. `base` is the previous Sheet's
    /// `parents` plus that Sheet's own id (empty for the file's first Sheet).
    pub fn between(base: &Mask, next: &Mask) -> ParentsDelta {
        ParentsDelta {
            add: next.difference(base).iter().collect(),
            remove: base.difference(next).iter().collect(),
        }
    }

    pub fn apply(&self, base: &Mask) -> Mask {
        let mut out = base.clone();
        for id in &self.remove {
            out.remove(*id);
        }
        out.extend(self.add.iter().copied());
        out
    }
}
