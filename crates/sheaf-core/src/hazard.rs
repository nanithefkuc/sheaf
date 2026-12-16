//! Hazard and policy types (design §3.6). Detection lives in
//! [`crate::detect`] (text) and [`crate::pathmap`] (paths).

use serde::{Deserialize, Serialize};

use crate::dirop::RelPath;
use crate::ids::{DirOpId, FileId, SheetId};

/// 1-based inclusive line range in the projection the hazard is reported
/// against (the new mask's projection; for hidden text, the line where it
/// would appear).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LineRange {
    pub start: u32,
    pub end: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Hazard {
    /// A surviving insert run anchored on text from an undone Sheet (§3.6.1 #1).
    OrphanedEdit {
        file: FileId,
        /// Sheet that inserted the orphaned run.
        sheet: SheetId,
        /// Undone Sheet owning the anchor text.
        undone: SheetId,
        kind: OrphanKind,
        lines: LineRange,
    },
    /// Resurrected text collides with a replacement written after the undone
    /// deletion (§3.6.1 #2).
    ResurrectionCollision {
        file: FileId,
        /// Undone Sheet whose deletion is being reverted.
        undone: SheetId,
        /// Surviving Sheet that wrote the colliding replacement.
        colliding: SheetId,
        lines: LineRange,
    },
    /// Two mutually unseen Sheets both contribute to one gap (§3.6.1 #3).
    /// Invariant: `a < b`.
    ConcurrentOverlap {
        file: FileId,
        a: SheetId,
        b: SheetId,
        lines: LineRange,
    },
    /// One path would have two live FileIds, or a move targets an occupied
    /// path (§3.6.1 #4). `files` is sorted and deduplicated.
    PathCollision { path: RelPath, files: Vec<FileId> },
    /// A file's ON DirOps would not form one unbroken chain (§3.6.1 #5).
    PathDependency {
        file: FileId,
        dirop: DirOpId,
        kind: PathDependencyKind,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum OrphanKind {
    /// Both anchors originate in undone Sheets.
    Interior,
    /// One anchor originates in an undone Sheet and the edit shares its line.
    SameLineEdge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PathDependencyKind {
    /// Turning `dirop` OFF while a descendant DirOp of the same file stays ON.
    OffWithOnDescendant,
    /// Turning `dirop` ON while its parent is OFF.
    OnWithOffParent,
    /// The transition leaves two ON heads for the file; `dirop` is one head.
    MultipleHeads,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ConflictPolicy {
    /// Abort the whole transaction and report every hazard.
    #[default]
    Strict,
    /// Commit plus a conflict Sheet with markers; path hazards fall back to Strict.
    ConflictMarkers,
    /// Add dependent Sheets/DirOps to the transition; refuse above `cascade_limit`.
    Cascade,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HazardOptions {
    /// Split gaps after every `\n` visible in both masks (§3.6.1).
    pub cross_line_boundary_safe: bool,
}

impl Default for HazardOptions {
    fn default() -> Self {
        HazardOptions {
            cross_line_boundary_safe: true,
        }
    }
}
