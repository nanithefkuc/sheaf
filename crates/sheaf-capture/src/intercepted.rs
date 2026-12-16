//! Shared Tier F interception types used across Linux FUSE and Windows WinFsp
//! backends (design §4.2, §4.6).

use sheaf_core::{blob::BlobHash, mask::Mask};

/// The exact committed typed projection fingerprint for one repo-relative path
/// (§4.6 served-generation proof): computed from `sheaf_core::content::Resolved`
/// of the exact committed mask, never from current visible/backing bytes or a
/// source cache.
#[derive(Clone, Debug, PartialEq)]
pub struct CommittedProjection {
    pub mask: Mask,
    pub hash: BlobHash,
    pub size: u64,
    pub executable: bool,
    pub is_symlink: bool,
}

/// Conservative served-read proof state for an open file handle.
///
/// Absence of proof never promotes to [`ReadProof::Bound`]; cached, paging, or
/// ambiguous I/O degrades to [`ReadProof::Hint`] or [`ReadProof::Ambiguous`].
#[derive(Clone, Debug, PartialEq)]
pub enum ReadProof {
    Unseen,
    Hint {
        mask: Mask,
        revision: u64,
    },
    Bound {
        projection: CommittedProjection,
        revision: u64,
        mutation_epoch: u64,
    },
    Ambiguous,
}
