//! Chapters (design §5.1): named boundaries `(View, Lsn, ActorScope)`.

use serde::{Deserialize, Serialize};

use crate::ids::{ActorId, ChapterId, Lsn, ViewId};

/// Stable key for a writer session (§4.6), e.g. the value of `SHEAF_SESSION`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct SessionKey(pub String);

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ActorScope {
    Actor(ActorId),
    Session(SessionKey),
    All,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chapter {
    pub id: ChapterId,
    pub view_id: ViewId,
    pub label: String,
    pub scope: ActorScope,
    pub lsn: Lsn,
    /// Pinned chapters block retention (§3.8.3).
    pub pinned: bool,
}

/// Returns `true` when `target` equals `parent` or lies directly/transitively
/// under `parent` via dot-delimited ownership (`"agent/p"` owns `"agent/p.w1"`
/// and `"agent/p.w1.sub"`, never `"agent/p2"`).
pub fn actor_matches_hierarchy(parent: &str, target: &str) -> bool {
    if target == parent {
        return true;
    }
    target.len() > parent.len()
        && target.starts_with(parent)
        && target.as_bytes()[parent.len()] == b'.'
}
