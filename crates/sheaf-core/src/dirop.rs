//! Path history: DirOps and normalized relative paths (design §3.7).

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::ids::{DirOpId, FileId};

/// A normalized, `/`-separated path relative to the worktree root.
/// Never empty, never absolute, no `.`/`..`/empty components, no NUL.
/// Filesystem-specific normalization (case folding, Unicode NFC) happens at
/// capture time, before construction.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RelPath(String);

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid relative path {path:?}: {reason}")]
pub struct RelPathError {
    pub path: String,
    pub reason: &'static str,
}

impl RelPath {
    pub fn new(path: impl Into<String>) -> Result<Self, RelPathError> {
        let path = path.into();
        let reason = if path.is_empty() {
            Some("empty")
        } else if path.starts_with('/') {
            Some("absolute")
        } else if path.contains('\0') {
            Some("contains NUL")
        } else if path
            .split('/')
            .any(|c| c.is_empty() || c == "." || c == "..")
        {
            Some("empty, `.`, or `..` component")
        } else {
            None
        };
        match reason {
            Some(reason) => Err(RelPathError { path, reason }),
            None => Ok(RelPath(path)),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parses a repo-relative directory/file prefix filter, tolerating leading
    /// `./` prefixes and trailing `/` slashes (e.g. `"crates/foo/src/"` ->
    /// `"crates/foo/src"`), while still rejecting absolute paths (`"/"`,
    /// `"/src/"`), empty interior segments (`"a//b/"`), `.` / `..`, and NULs.
    pub fn from_prefix_filter(raw: &str) -> Result<Self, RelPathError> {
        if raw.starts_with('/') {
            return RelPath::new(raw);
        }
        let mut s = raw;
        while let Some(rest) = s.strip_prefix("./") {
            s = rest;
        }
        let trimmed = s.trim_end_matches('/');
        RelPath::new(trimmed)
    }

    /// Joins normalized non-empty components with `/` into a validated [`RelPath`].
    pub fn from_components<'a>(
        components: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, RelPathError> {
        let mut joined = String::new();
        for part in components {
            if part.is_empty() || part == "." || part == ".." || part.contains('/') {
                return Err(RelPathError {
                    path: part.to_owned(),
                    reason: "empty, `.`, `..`, or `/` inside component",
                });
            }
            if !joined.is_empty() {
                joined.push('/');
            }
            joined.push_str(part);
        }
        RelPath::new(joined)
    }

    /// `true` if `self` is `ancestor` or lies beneath it.
    pub fn starts_with(&self, ancestor: &RelPath) -> bool {
        self.0 == ancestor.0
            || (self.0.len() > ancestor.0.len()
                && self.0.starts_with(&ancestor.0)
                && self.0.as_bytes()[ancestor.0.len()] == b'/')
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for RelPath {
    type Error = RelPathError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        RelPath::new(value)
    }
}

impl From<RelPath> for String {
    fn from(value: RelPath) -> Self {
        value.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EntryKind {
    File,
    /// Tracked (empty) directory, so rewinds recreate it.
    Dir,
}

/// One existence/path change of a FileId (§3.7). `parent` is the ON DirOp
/// that defined the file's path state when this op was applied; `None` only
/// for a file's root `Link`. The ON DirOps of a FileId must form one
/// unbroken chain from its root `Link` (otherwise `PathDependency`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirOp {
    pub id: DirOpId,
    pub file_id: FileId,
    pub parent: Option<DirOpId>,
    pub kind: DirOpKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirOpKind {
    Link { path: RelPath, entry: EntryKind },
    Unlink,
    Move { from: RelPath, to: RelPath },
}
