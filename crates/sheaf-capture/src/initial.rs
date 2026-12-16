//! The shared initial tracked-tree walk (design §4.3 import, §6.2 `sheaf
//! init`): one streaming sorted-directory-walk convention for the atomic
//! store import, consumed by `sheaf init` through [`InitialWalk`].
//!
//! Guarantees:
//!
//! * Streaming and lazy: at most one directory's metadata (its sorted child
//!   names) is held at a time, plus one file image while it is being read.
//!   There is no whole-repo entry buffer and no all-repo byte allocation.
//! * `symlink_metadata` semantics: directory symlinks are never followed or
//!   descended; a symlink is recorded as a symlink entry with its raw target
//!   bytes.
//! * The per-path [`Classifier`] is shared (live ignore rules apply);
//!   `HardIgnored` syntactic paths (`.git/`, `.sheaf/`, `.sheaf-v1`,
//!   `.sheaf-txn-*`) are pruned before any I/O on the child, and volatile /
//!   litter paths are classified out (the ring and the litter grace own
//!   those, design §4.3).
//! * Unreadable files and directories, and paths that are not valid UTF-8
//!   (which [`RelPath`] cannot represent), are explicit `Err` items — never
//!   silently skipped. Special files (FIFO/socket/device) are skipped rather
//!   than blocking a read; passthrough is not tracked content.
//! * No arbitrary size-based skipping for regular tracked files.
//!
//! BFS order with sorted children; a directory entry is yielded before its
//! children. The root itself is never yielded (it is implicit;
//! [`RelPath::new`] rejects the empty path).

use std::{
    collections::VecDeque,
    ffi::{OsStr, OsString},
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

use sheaf_core::dirop::RelPath;

use crate::classifier::{Classifier, PathClass, hard_ignored_rel};

/// One entry of the initial tracked tree, ready to move into the store's
/// atomic importer by value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InitialEntry {
    /// Validated repo-relative path. Never the root itself.
    pub path: RelPath,
    /// Exact file bytes; for symlinks, the raw target string bytes. Empty
    /// for directories.
    pub bytes: Vec<u8>,
    /// True for symlinks (their targets are never followed).
    pub is_symlink: bool,
    /// Full `st_mode` from `lstat`; symlinks report `S_IFLNK`.
    pub mode: u32,
    /// True only for real directories. A symlink to a directory is a
    /// symlink entry with `is_dir: false`.
    pub is_dir: bool,
}

/// Convert a walked relative path to [`RelPath`], normalizing native directory
/// separators and failing explicitly on non-UTF-8 or invalid path syntax.
fn rel_path(rel: &Path) -> io::Result<RelPath> {
    sheaf_core::path_policy::normalize_native_rel_path(rel)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}

#[cfg(unix)]
fn is_reparse_point(_meta: &fs::Metadata) -> bool {
    false
}

#[cfg(windows)]
fn is_reparse_point(meta: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
    meta.file_type().is_symlink() || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
}

#[cfg(unix)]
fn file_mode(meta: &fs::Metadata) -> u32 {
    use std::os::unix::fs::MetadataExt;
    meta.mode()
}

#[cfg(windows)]
fn file_mode(meta: &fs::Metadata) -> u32 {
    if is_reparse_point(meta) {
        0o120777
    } else if meta.is_dir() {
        0o040755
    } else if meta.is_file() {
        0o100644
    } else {
        0
    }
}

#[cfg(unix)]
fn encode_link_target(target: &Path) -> io::Result<Vec<u8>> {
    use std::os::unix::ffi::OsStrExt;
    Ok(target.as_os_str().as_bytes().to_vec())
}

#[cfg(windows)]
fn encode_link_target(target: &Path) -> io::Result<Vec<u8>> {
    target
        .to_str()
        .map(|s| s.as_bytes().to_vec())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("symlink target is not valid UTF-8: {}", target.display()),
            )
        })
}

/// One directory being drained: its sorted child names are this directory's
/// entire retained metadata.
struct CurrentDir {
    dir_abs: PathBuf,
    dir_rel: PathBuf,
    names: Vec<OsString>,
    next: usize,
}

/// Streaming sorted walk of the tracked tree under a root, yielding one
/// [`InitialEntry`] at a time.
pub struct InitialWalk<'a> {
    classifier: &'a Classifier,
    /// Queued directories to visit: `(absolute path, repo-relative path)`.
    queue: VecDeque<(PathBuf, PathBuf)>,
    current: Option<CurrentDir>,
}

impl<'a> InitialWalk<'a> {
    /// Build the walk for `root`. `classifier` is shared (not cloned), so
    /// live ignore-rule updates apply per path. The first [`next`] call reads
    /// the root's children; nothing is read until then.
    pub fn new(root: &'a Path, classifier: &'a Classifier) -> Self {
        Self {
            classifier,
            queue: VecDeque::from([(root.to_path_buf(), PathBuf::new())]),
            current: None,
        }
    }

    /// Read one directory's child names (sorted). Errors propagate as
    /// explicit walk errors.
    fn open_dir(&self, dir_abs: &Path) -> io::Result<Vec<OsString>> {
        let mut names: Vec<OsString> = fs::read_dir(dir_abs)?
            .map(|e| e.map(|e| e.file_name()))
            .collect::<io::Result<Vec<_>>>()?;
        names.sort();
        Ok(names)
    }

    /// Classify and read one child. Returns `None` when the child is pruned
    /// (hard-ignored, volatile, litter, or a special file); `Some(Err(..))`
    /// for an explicit I/O or UTF-8 failure; `Some(Ok(..))` for a tracked
    /// file, symlink, or directory. Subdirectories are queued for descent
    /// after their own entry is emitted.
    fn visit_child(
        &mut self,
        dir_abs: &Path,
        dir_rel: &Path,
        name: &OsStr,
    ) -> Option<io::Result<InitialEntry>> {
        let rel_child = if dir_rel.as_os_str().is_empty() {
            PathBuf::from(name)
        } else {
            dir_rel.join(name)
        };
        // Hard-ignored syntactic paths are pruned before any I/O on the
        // child: an unreadable `.git/` never becomes an error, never a scan.
        if hard_ignored_rel(&rel_child) {
            return None;
        }
        let abs_child = dir_abs.join(name);
        let meta = match fs::symlink_metadata(&abs_child) {
            Ok(m) => m,
            Err(e) => return Some(Err(e)),
        };
        let reparse = is_reparse_point(&meta);
        // Shared classifier: live ignore rules apply per path (design §4.3).
        match self.classifier.classify(&abs_child, meta.is_dir() && !reparse) {
            PathClass::Tracked => {}
            // Volatile bytes belong to the ring; litter waits out its grace
            // window; both are classified out of the import (design §4.3).
            PathClass::Volatile | PathClass::HardIgnored | PathClass::Litter => return None,
        }
        let file_type = meta.file_type();
        if !reparse && !file_type.is_symlink() && !file_type.is_dir() && !file_type.is_file() {
            // Special files (FIFO/socket/device): skipped rather than blocking
            // a read; passthrough is not tracked content.
            return None;
        }
        // RelPath is String-based: a non-UTF-8 name is an explicit error,
        // never a lossy conversion and never a silent skip.
        let path = match rel_path(&rel_child) {
            Ok(p) => p,
            Err(e) => return Some(Err(e)),
        };
        let mode = file_mode(&meta);
        if reparse || file_type.is_symlink() {
            // Record the raw target bytes; never follow, never descend.
            let target = match fs::read_link(&abs_child) {
                Ok(t) => t,
                Err(e) => return Some(Err(e)),
            };
            let bytes = match encode_link_target(&target) {
                Ok(b) => b,
                Err(e) => return Some(Err(e)),
            };
            return Some(Ok(InitialEntry {
                path,
                bytes,
                is_symlink: true,
                mode,
                is_dir: false,
            }));
        }
        if file_type.is_dir() {
            // Emit the directory, then descend (BFS: children come later).
            self.queue.push_back((abs_child.clone(), rel_child.clone()));
            return Some(Ok(InitialEntry {
                path,
                bytes: Vec::new(),
                is_symlink: false,
                mode,
                is_dir: true,
            }));
        }
        // Regular tracked file: read exactly; no size-based skipping.
        let mut bytes = Vec::new();
        if let Err(e) = fs::File::open(&abs_child).and_then(|mut f| f.read_to_end(&mut bytes)) {
            return Some(Err(e));
        }
        Some(Ok(InitialEntry {
            path,
            bytes,
            is_symlink: false,
            mode,
            is_dir: false,
        }))
    }
}

impl Iterator for InitialWalk<'_> {
    type Item = io::Result<InitialEntry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // Drain the current directory. It is taken out of `self` so
            // `visit_child` can mutate the queue without a borrow conflict.
            if let Some(mut cur) = self.current.take() {
                while cur.next < cur.names.len() {
                    let name = cur.names[cur.next].clone();
                    cur.next += 1;
                    if let Some(result) = self.visit_child(&cur.dir_abs, &cur.dir_rel, &name) {
                        self.current = Some(cur);
                        return Some(result);
                    }
                }
                // Directory drained; fall through to the next queued one.
            }
            let Some((dir_abs, dir_rel)) = self.queue.pop_front() else {
                return None;
            };
            match self.open_dir(&dir_abs) {
                Ok(names) => {
                    self.current = Some(CurrentDir {
                        dir_abs,
                        dir_rel,
                        names,
                        next: 0,
                    });
                }
                // An unreadable tracked directory is an explicit error item;
                // the walk continues with the remaining queue so the caller
                // sees every failure rather than a silent truncation.
                Err(e) => return Some(Err(e)),
            }
        }
    }
}