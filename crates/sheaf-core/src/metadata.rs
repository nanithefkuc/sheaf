//! Persistent metadata records (§5.1 branches; Phase1.5/2 integration).
//!
//! The store serializes these as WAL records; core owns their semantics. A
//! [`Branch`] snapshots one View's state and is a protected state mask in
//! compaction and retention (§3.8.1 (c), §3.8.3): a history rewrite
//! rewrites it with exact validation or refuses the record — a branch mask
//! is never silently aliased when the rewrite only partly covers it.

use std::collections::BTreeMap;

use crate::ids::{ChapterId, FileId, Lsn, OpGroupId, ViewId};
use crate::mask::Mask;

/// A named branch: a snapshot of one View's state (§5.1).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Branch {
    /// The branch's name. `tip-<lsn>` names the state a rewind abandoned.
    pub name: String,
    /// The View this branch snapshots.
    pub view: ViewId,
    /// The state Lsn this branch snapshots.
    pub at: Lsn,
    /// Per-file masks of the snapshot state.
    pub masks: BTreeMap<FileId, Mask>,
    /// The View's dir mask at the snapshot.
    pub dir: Mask,
}

/// Target of an [`AnnotationRecord`].
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum AnnotationTarget {
    Chapter(ChapterId),
    OpGroup(OpGroupId),
    Sheets(Mask),
    DirOps(Mask),
    View(ViewId),
    Branch(String),
    CommitFrame(Lsn),
}

/// Persistent annotation attached to a timeline entity or frame.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AnnotationRecord {
    pub target: AnnotationTarget,
    pub external_ref: Option<String>,
    pub metadata: BTreeMap<String, String>,
}

/// Merged annotation view for one target (`last non-None external_ref wins`,
/// metadata keys merged in replay order).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AnnotationInfo {
    pub external_ref: Option<String>,
    pub metadata: BTreeMap<String, String>,
}