//! Transaction plans (design §3.9). Planning happens in core
//! ([`crate::timeline`]); execution, intent logging, and recovery happen in
//! `sheaf-store`. A plan is deterministic: recovery rolls it forward.

use serde::{Deserialize, Serialize};

use crate::blob::BlobHash;
use crate::dirop::RelPath;
use crate::ids::{DirOpId, FileId, SheetId, TxnId, ViewId};
use crate::sheet::ContentKind;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TxnKind {
    Capture,
    Undo,
    Redo,
    Rewind,
    Apply,
    Compact,
    Regenesis,
    Import,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxnPlan {
    pub id: TxnId,
    pub kind: TxnKind,
    pub view: ViewId,
    /// Per-file mask changes; files sorted by id, sheet lists ascending.
    pub files: Vec<FilePlan>,
    pub dir: DirPlan,
    /// Worktree writes, in execution order.
    pub writes: Vec<MaterializeStep>,
    /// Tracked empty-directory changes (§3.7 `EntryKind::Dir`), executed after
    /// `writes`: creations shallowest first, removals deepest first. A removal
    /// is skipped (reported as drift) when the directory is not empty.
    pub dirs: Vec<DirStep>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirStep {
    pub path: RelPath,
    /// `true` = create the directory, `false` = remove it.
    pub create: bool,
    pub mode: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilePlan {
    pub file: FileId,
    pub off: Vec<SheetId>,
    pub on: Vec<SheetId>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirPlan {
    pub off: Vec<DirOpId>,
    pub on: Vec<DirOpId>,
}

/// One worktree write. Before writing, the executor checks that the path
/// currently holds `expect` (I2); during recovery it also accepts `write`
/// (already applied). Anything else is drift and is captured, never
/// overwritten.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializeStep {
    pub path: RelPath,
    /// Expected current state; `None` = path absent.
    pub expect: Option<FileImage>,
    /// New state; `None` = remove the path.
    pub write: Option<FileImage>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FileImage {
    pub kind: ContentKind,
    /// BLAKE3 of the exact bytes (for `Symlink`, the target bytes).
    pub blob: BlobHash,
    pub mode: u32,
}
