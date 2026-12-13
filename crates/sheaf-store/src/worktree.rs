//! Worktree images and atomic materialization (design §3.9, §4.7).
//!
//! The worktree is the visible projection of the store. [`Worktree::image`]
//! observes a path with lstat semantics (regular file, symlink, directory, or
//! absent); [`matches()`] compares an observation against a [`FileImage`] from
//! a transaction plan.
//!
//! Materialization never writes in place:
//!
//! * a regular file becomes a temporary file in the same directory, is
//!   fsynced (bytes and mode), renamed over the target, and the parent
//!   directory is fsynced;
//! * a symlink is created under a temporary name and renamed the same way;
//! * a removal is followed by a parent-directory fsync;
//! * missing parent directories are created and fsynced as they appear.
//!
//! A crash therefore leaves the visible path either fully old or fully new,
//! never torn, and a rename that was not directory-synced reverts on recovery.
//!
//! Symlink modes are not settable: a symlink image's `mode` is the lstat
//! permission value (`0o777` on Linux), which must be what the plan carries
//! for [`matches()`] and for recovery to recognize the write state.

use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sheaf_core::blob::{BlobHash, hash_bytes};
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::Lsn;
use sheaf_core::sheet::ContentKind;
use sheaf_core::txn::FileImage;

use crate::blobs::{BlobStore, BlobStoreError};
use crate::fs::{Fs, PERMISSION_MASK};
use crate::record::{DriftImage, ManifestEntry, ManifestImage, TreeManifest};

/// Permission bits used by directories created implicitly as parents.
pub const DEFAULT_DIR_MODE: u32 = 0o755;

/// What a worktree path currently holds (`lstat` semantics).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservedImage {
    /// A regular file (`Text`, `TextLww`, and `Binary` are all regular files).
    File { blob: BlobHash, mode: u32 },
    /// A symlink; `blob` hashes the link target bytes.
    Symlink { blob: BlobHash, mode: u32 },
    /// A directory (only tracked empty directories have plans).
    Dir { mode: u32 },
}

impl ObservedImage {
    pub const fn mode(self) -> u32 {
        match self {
            ObservedImage::File { mode, .. }
            | ObservedImage::Symlink { mode, .. }
            | ObservedImage::Dir { mode } => mode,
        }
    }
}

/// One path whose observed state did not match the transaction's expectation.
///
/// The path is never overwritten (I2); the observed image is what the caller
/// must capture as a drift Sheet. When the drift was made durable as a
/// `Drift` observation (§3.9), `observation` names it (the record's Lsn).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Drift {
    pub path: RelPath,
    pub observed: Option<ObservedImage>,
    /// The durable `Drift` observation id, when one was published or reused.
    pub observation: Option<Lsn>,
}

/// Compares an observation against a plan's expected image.
///
/// `expect = None` means the path must be absent. A [`ContentKind::Symlink`]
/// image matches only a symlink; every other content kind matches only a
/// regular file. Blob hashes must match. Permission bits are compared only
/// for regular files: symlink modes are not settable and are ignored in both
/// directions (the observation still reports the lstat mode).
pub fn matches(observed: Option<&ObservedImage>, expect: Option<&FileImage>) -> bool {
    match (observed, expect) {
        (None, None) => true,
        (Some(ObservedImage::File { blob, mode }), Some(image))
            if image.kind != ContentKind::Symlink =>
        {
            *blob == image.blob && mode_bits(*mode) == mode_bits(image.mode)
        }
        (Some(ObservedImage::Symlink { blob, .. }), Some(image))
            if image.kind == ContentKind::Symlink =>
        {
            *blob == image.blob
        }
        _ => false,
    }
}

const fn mode_bits(mode: u32) -> u32 {
    mode & PERMISSION_MASK
}

/// Permission bits that make a file executable (`st_mode & 0o111`).
pub const EXECUTABLE_MASK: u32 = 0o111;

/// True when any executable permission bit is set.
pub const fn executable(mode: u32) -> bool {
    mode & EXECUTABLE_MASK != 0
}

/// Whether a displaced typed image equals a step's expected initial image
/// (§3.9). Symlinks compare by target only; regular files compare by content
/// hash and executable bit. A directory image never equals a file expectation
/// — it is an unexpected subtree.
pub fn drift_image_matches_expect(image: &DriftImage, expect: Option<&FileImage>) -> bool {
    let Some(expect) = expect else {
        return matches!(image, DriftImage::Absent);
    };
    match (image, expect.kind) {
        (DriftImage::Symlink { target }, ContentKind::Symlink) => hash_bytes(target) == expect.blob,
        (
            DriftImage::File {
                blob,
                executable: exec,
            },
            kind,
        ) if kind != ContentKind::Symlink => {
            *blob == expect.blob && *exec == executable(expect.mode)
        }
        _ => false,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WorktreeError {
    #[error("worktree {op} at {}: {source}", path.display())]
    Io {
        op: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("worktree path {path} is not a regular file, symlink, or directory")]
    Unsupported { path: RelPath },
    #[error("symlink target for {path} is invalid: {reason}")]
    InvalidTarget { path: RelPath, reason: &'static str },
    #[error("worktree blob at {}: {source}", path.display())]
    Blob {
        path: PathBuf,
        #[source]
        source: BlobStoreError,
    },
}

impl WorktreeError {
    /// The underlying I/O error kind, when this is an I/O failure.
    pub fn io_kind(&self) -> Option<io::ErrorKind> {
        match self {
            WorktreeError::Io { source, .. } => Some(source.kind()),
            _ => None,
        }
    }
}

/// A worktree rooted at `root`, accessed through [`Fs`].
#[derive(Clone, Debug)]
pub struct Worktree {
    fs: Arc<dyn Fs>,
    root: PathBuf,
    nonce: Arc<AtomicU64>,
}

impl Worktree {
    pub fn new(fs: Arc<dyn Fs>, root: impl Into<PathBuf>) -> Self {
        Worktree {
            fs,
            root: root.into(),
            nonce: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Observes the current state of `path`.
    pub fn image(&self, path: &RelPath) -> Result<Option<ObservedImage>, WorktreeError> {
        let abs = self.abs(path);
        let meta = match self.fs.metadata(&abs) {
            Ok(meta) => meta,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(io_error("metadata", &abs, err)),
        };
        if meta.is_symlink {
            let target = match self.fs.read_link(&abs) {
                Ok(target) => target,
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(io_error("read_link", &abs, err)),
            };
            return Ok(Some(ObservedImage::Symlink {
                blob: hash_bytes(target.as_os_str().as_bytes()),
                mode: mode_bits(meta.mode),
            }));
        }
        if meta.is_file {
            let bytes = match self.fs.read(&abs) {
                Ok(bytes) => bytes,
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(io_error("read", &abs, err)),
            };
            return Ok(Some(ObservedImage::File {
                blob: hash_bytes(&bytes),
                mode: mode_bits(meta.mode),
            }));
        }
        if meta.is_dir {
            return Ok(Some(ObservedImage::Dir {
                mode: mode_bits(meta.mode),
            }));
        }
        Err(WorktreeError::Unsupported { path: path.clone() })
    }

    /// Writes `image` to `path` using `bytes` (file content or link target).
    ///
    /// The caller has already read and hash-verified the blob.
    pub fn materialize(
        &self,
        path: &RelPath,
        image: &FileImage,
        bytes: &[u8],
    ) -> Result<(), WorktreeError> {
        if image.kind == ContentKind::Symlink {
            self.write_symlink(path, bytes)
        } else {
            self.write_file(path, bytes, image.mode)
        }
    }

    /// Atomically replaces a regular file and makes the result durable.
    pub fn write_file(&self, path: &RelPath, bytes: &[u8], mode: u32) -> Result<(), WorktreeError> {
        let abs = self.abs(path);
        let parent = self.ensure_parent(path)?;
        let tmp = self.temp_path(&parent)?;
        let result = (|| {
            self.fs
                .write(&tmp, bytes)
                .map_err(|err| io_error("write", &tmp, err))?;
            self.fs
                .set_mode(&tmp, mode_bits(mode))
                .map_err(|err| io_error("set_mode", &tmp, err))?;
            self.fs
                .sync_file(&tmp)
                .map_err(|err| io_error("sync_file", &tmp, err))?;
            self.fs
                .rename(&tmp, &abs)
                .map_err(|err| io_error("rename", &abs, err))?;
            self.fs
                .sync_dir(&parent)
                .map_err(|err| io_error("sync_dir", &parent, err))
        })();
        if result.is_err() {
            let _ = self.fs.remove_file(&tmp);
        }
        result
    }

    /// Atomically replaces a symlink and makes the result durable.
    pub fn write_symlink(&self, path: &RelPath, target: &[u8]) -> Result<(), WorktreeError> {
        if target.is_empty() {
            return Err(WorktreeError::InvalidTarget {
                path: path.clone(),
                reason: "empty target",
            });
        }
        if target.contains(&0) {
            return Err(WorktreeError::InvalidTarget {
                path: path.clone(),
                reason: "target contains NUL",
            });
        }
        let abs = self.abs(path);
        let parent = self.ensure_parent(path)?;
        let tmp = self.temp_path(&parent)?;
        let target = Path::new(std::ffi::OsStr::from_bytes(target));
        let result = (|| {
            self.fs
                .symlink(target, &tmp)
                .map_err(|err| io_error("symlink", &tmp, err))?;
            self.fs
                .rename(&tmp, &abs)
                .map_err(|err| io_error("rename", &abs, err))?;
            self.fs
                .sync_dir(&parent)
                .map_err(|err| io_error("sync_dir", &parent, err))
        })();
        if result.is_err() {
            let _ = self.fs.remove_file(&tmp);
        }
        result
    }

    /// Removes a file or symlink and makes the removal durable.
    pub fn remove(&self, path: &RelPath) -> Result<(), WorktreeError> {
        let abs = self.abs(path);
        let parent = self.parent(&abs);
        self.fs
            .remove_file(&abs)
            .map_err(|err| io_error("remove_file", &abs, err))?;
        self.fs
            .sync_dir(&parent)
            .map_err(|err| io_error("sync_dir", &parent, err))
    }

    /// Creates a directory (and missing parents) with `mode`, or updates the
    /// mode of an existing directory. Durably.
    pub fn create_dir(&self, path: &RelPath, mode: u32) -> Result<(), WorktreeError> {
        let abs = self.abs(path);
        let parent = self.ensure_parent(path)?;
        match self.fs.metadata(&abs) {
            Ok(meta) if meta.is_dir => {
                if mode_bits(meta.mode) != mode_bits(mode) {
                    self.fs
                        .set_mode(&abs, mode_bits(mode))
                        .map_err(|err| io_error("set_mode", &abs, err))?;
                    self.fs
                        .sync_dir(&abs)
                        .map_err(|err| io_error("sync_dir", &abs, err))?;
                }
                Ok(())
            }
            Ok(_) => Err(io_error(
                "create_dir",
                &abs,
                io::Error::from(io::ErrorKind::AlreadyExists),
            )),
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.fs
                    .create_dir(&abs)
                    .map_err(|err| io_error("create_dir", &abs, err))?;
                self.fs
                    .set_mode(&abs, mode_bits(mode))
                    .map_err(|err| io_error("set_mode", &abs, err))?;
                self.fs
                    .sync_dir(&abs)
                    .map_err(|err| io_error("sync_dir", &abs, err))?;
                self.fs
                    .sync_dir(&parent)
                    .map_err(|err| io_error("sync_dir", &parent, err))
            }
            Err(err) => Err(io_error("metadata", &abs, err)),
        }
    }

    /// Removes an empty directory and makes the removal durable.
    pub fn remove_dir(&self, path: &RelPath) -> Result<(), WorktreeError> {
        let abs = self.abs(path);
        let parent = self.parent(&abs);
        self.fs
            .remove_dir(&abs)
            .map_err(|err| io_error("remove_dir", &abs, err))?;
        self.fs
            .sync_dir(&parent)
            .map_err(|err| io_error("sync_dir", &parent, err))
    }

    /// Whether `path` is a directory with no entries.
    pub fn dir_is_empty(&self, path: &RelPath) -> Result<bool, WorktreeError> {
        let abs = self.abs(path);
        let entries = self
            .fs
            .read_dir(&abs)
            .map_err(|err| io_error("read_dir", &abs, err))?;
        Ok(entries.is_empty())
    }

    fn abs(&self, path: &RelPath) -> PathBuf {
        self.root.join(path.as_str())
    }

    fn parent(&self, abs: &Path) -> PathBuf {
        abs.parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| self.root.clone())
    }

    /// Creates missing ancestors of `path` and makes every new entry durable.
    pub(crate) fn ensure_parent(&self, path: &RelPath) -> Result<PathBuf, WorktreeError> {
        let Some((parent, _)) = path.as_str().rsplit_once('/') else {
            return Ok(self.root.clone());
        };
        let mut current = self.root.clone();
        for part in parent.split('/') {
            current.push(part);
            match self.fs.metadata(&current) {
                Ok(meta) if meta.is_dir => {}
                Ok(_) => {
                    return Err(io_error(
                        "create_dir",
                        &current,
                        io::Error::from(io::ErrorKind::NotADirectory),
                    ));
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    self.fs
                        .create_dir(&current)
                        .map_err(|err| io_error("create_dir", &current, err))?;
                    self.fs
                        .set_mode(&current, DEFAULT_DIR_MODE)
                        .map_err(|err| io_error("set_mode", &current, err))?;
                    self.fs
                        .sync_dir(&current)
                        .map_err(|err| io_error("sync_dir", &current, err))?;
                    let parent = self.parent(&current);
                    self.fs
                        .sync_dir(&parent)
                        .map_err(|err| io_error("sync_dir", &parent, err))?;
                }
                Err(err) => return Err(io_error("metadata", &current, err)),
            }
        }
        Ok(current)
    }

    fn temp_path(&self, parent: &Path) -> Result<PathBuf, WorktreeError> {
        loop {
            let nonce = self.nonce.fetch_add(1, Ordering::Relaxed);
            let candidate = parent.join(format!(".sheaf-tmp-{nonce}"));
            match self.fs.metadata(&candidate) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(candidate),
                Ok(_) => {}
                Err(err) => return Err(io_error("metadata", &candidate, err)),
            }
        }
    }

    /// Observes `path` as a full typed image (§3.9), making every referenced
    /// file blob durable. A directory becomes a tree manifest of its whole
    /// subtree. This is the image published in a `Drift` record; comparison
    /// against a step's expectation uses [`drift_image_matches_expect`].
    pub fn drift_image(
        &self,
        path: &RelPath,
        blobs: &BlobStore,
    ) -> Result<DriftImage, WorktreeError> {
        let abs = self.abs(path);
        let meta = match self.fs.metadata(&abs) {
            Ok(meta) => meta,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(DriftImage::Absent),
            Err(err) => return Err(io_error("metadata", &abs, err)),
        };
        if meta.is_symlink {
            let target = self
                .fs
                .read_link(&abs)
                .map_err(|err| io_error("read_link", &abs, err))?;
            return Ok(DriftImage::Symlink {
                target: target.as_os_str().as_bytes().to_vec(),
            });
        }
        if meta.is_file {
            let bytes = self
                .fs
                .read(&abs)
                .map_err(|err| io_error("read", &abs, err))?;
            let blob = blobs.put(&bytes).map_err(|err| WorktreeError::Blob {
                path: abs.clone(),
                source: err,
            })?;
            return Ok(DriftImage::File {
                blob,
                executable: executable(meta.mode),
            });
        }
        if meta.is_dir {
            let manifest = self.build_manifest(&abs, blobs)?;
            return Ok(DriftImage::Dir { manifest });
        }
        Err(WorktreeError::Unsupported {
            path: path.clone(),
        })
    }

    /// Builds the tree manifest of the subtree rooted at `abs`: a nested
    /// structure where every entry's path is relative to its containing
    /// directory and every file has a durable blob (§3.9 unexpected-subtree
    /// drift). Occupancy is part of the image: two `Dir` tags alone never
    /// establish equality.
    pub fn build_manifest(
        &self,
        abs: &Path,
        blobs: &BlobStore,
    ) -> Result<TreeManifest, WorktreeError> {
        let mut entries = Vec::new();
        self.walk_manifest(abs, abs, blobs, &mut entries)?;
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(TreeManifest { entries })
    }

    fn walk_manifest(
        &self,
        dir: &Path,
        base: &Path,
        blobs: &BlobStore,
        entries: &mut Vec<ManifestEntry>,
    ) -> Result<(), WorktreeError> {
        let children = self
            .fs
            .read_dir(dir)
            .map_err(|err| io_error("read_dir", dir, err))?;
        for path in children {
            let meta = self
                .fs
                .metadata(&path)
                .map_err(|err| io_error("metadata", &path, err))?;
            let relative = path.strip_prefix(base).map_err(|_| {
                io_error("strip_prefix", &path, io::Error::other("entry not under base"))
            })?;
            let relative = RelPath::new(relative.to_string_lossy().as_ref()).map_err(|_| {
                io_error("relpath", &path, io::Error::other("invalid relative path"))
            })?;
            let image = if meta.is_symlink {
                let target = self
                    .fs
                    .read_link(&path)
                    .map_err(|err| io_error("read_link", &path, err))?;
                ManifestImage::Symlink {
                    target: target.as_os_str().as_bytes().to_vec(),
                }
            } else if meta.is_file {
                let bytes = self
                    .fs
                    .read(&path)
                    .map_err(|err| io_error("read", &path, err))?;
                let blob = blobs.put(&bytes).map_err(|err| WorktreeError::Blob {
                    path: path.clone(),
                    source: err,
                })?;
                ManifestImage::File {
                    blob,
                    executable: executable(meta.mode),
                }
            } else if meta.is_dir {
                let mut nested = Vec::new();
                self.walk_manifest(&path, &path, blobs, &mut nested)?;
                nested.sort_by(|a, b| a.path.cmp(&b.path));
                ManifestImage::Dir {
                    manifest: TreeManifest { entries: nested },
                }
            } else {
                continue;
            };
            entries.push(ManifestEntry { path: relative, image });
        }
        Ok(())
    }
}

fn io_error(op: &'static str, path: &Path, source: io::Error) -> WorktreeError {
    WorktreeError::Io {
        op,
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::FaultFs;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn rel(path: &str) -> RelPath {
        RelPath::new(path).unwrap()
    }

    fn setup() -> (FaultFs, Worktree) {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/w")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        let worktree = Worktree::new(Arc::new(fs.clone()), p("/w"));
        (fs, worktree)
    }

    fn image(kind: ContentKind, bytes: &[u8], mode: u32) -> FileImage {
        FileImage {
            kind,
            blob: hash_bytes(bytes),
            mode,
        }
    }

    #[test]
    fn observes_absent_file_symlink_and_dir() {
        let (_fs, worktree) = setup();
        assert_eq!(worktree.image(&rel("missing")).unwrap(), None);

        worktree.write_file(&rel("a.txt"), b"hello", 0o640).unwrap();
        assert_eq!(
            worktree.image(&rel("a.txt")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"hello"),
                mode: 0o640,
            })
        );

        worktree.write_symlink(&rel("link"), b"a.txt").unwrap();
        assert_eq!(
            worktree.image(&rel("link")).unwrap(),
            Some(ObservedImage::Symlink {
                blob: hash_bytes(b"a.txt"),
                mode: 0o777,
            })
        );

        worktree.create_dir(&rel("empty"), 0o750).unwrap();
        assert_eq!(
            worktree.image(&rel("empty")).unwrap(),
            Some(ObservedImage::Dir { mode: 0o750 })
        );
        assert!(worktree.dir_is_empty(&rel("empty")).unwrap());
    }

    #[test]
    fn matches_compares_kind_blob_and_permission_bits() {
        let file = image(ContentKind::Text, b"x", 0o644);
        let observed = ObservedImage::File {
            blob: hash_bytes(b"x"),
            mode: 0o644,
        };
        assert!(matches(Some(&observed), Some(&file)));
        assert!(matches(None, None));
        assert!(!matches(Some(&observed), None));
        assert!(!matches(None, Some(&file)));

        // Text, TextLww, and Binary are all regular files on disk.
        for kind in [ContentKind::Text, ContentKind::TextLww, ContentKind::Binary] {
            let expect = image(kind, b"x", 0o644);
            assert!(matches(Some(&observed), Some(&expect)));
        }

        // Modes compare after masking to permission bits.
        let special = ObservedImage::File {
            blob: hash_bytes(b"x"),
            mode: 0o100_644,
        };
        assert!(matches(Some(&special), Some(&file)));

        let wrong_mode = ObservedImage::File {
            blob: hash_bytes(b"x"),
            mode: 0o600,
        };
        assert!(!matches(Some(&wrong_mode), Some(&file)));

        // Symlink modes are not settable and do not participate in matching:
        // only the target blob and the symlink-vs-file distinction matter.
        let symlink = image(ContentKind::Symlink, b"x", 0o644);
        assert!(!matches(Some(&observed), Some(&symlink)));
        let observed_link = ObservedImage::Symlink {
            blob: hash_bytes(b"x"),
            mode: 0o777,
        };
        assert!(matches(Some(&observed_link), Some(&symlink)));
        let other_direction = image(ContentKind::Symlink, b"x", 0o777);
        let observed_odd_mode = ObservedImage::Symlink {
            blob: hash_bytes(b"x"),
            mode: 0o600,
        };
        assert!(matches(Some(&observed_odd_mode), Some(&other_direction)));
        let different_target = ObservedImage::Symlink {
            blob: hash_bytes(b"y"),
            mode: 0o777,
        };
        assert!(!matches(Some(&different_target), Some(&symlink)));
        assert!(!matches(Some(&observed_link), Some(&file)));

        let dir = ObservedImage::Dir { mode: 0o755 };
        assert!(!matches(Some(&dir), Some(&file)));
        assert_eq!(dir.mode(), 0o755);
    }

    #[test]
    fn writes_create_missing_parents_durably() {
        let (fs, worktree) = setup();
        assert_eq!(worktree.image(&rel("a/b/c")).unwrap(), None);
        worktree.write_file(&rel("a/b/c"), b"deep", 0o644).unwrap();
        assert_eq!(
            worktree.image(&rel("a/b/c")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"deep"),
                mode: 0o644,
            })
        );
        assert_eq!(fs.metadata(&p("/w/a")).unwrap().mode, 0o755);
        assert_eq!(fs.metadata(&p("/w/a/b")).unwrap().mode, 0o755);
        fs.crash();
        assert_eq!(
            worktree.image(&rel("a/b/c")).unwrap().map(|i| i.mode()),
            Some(0o644)
        );
    }

    #[test]
    fn replacing_a_file_is_all_or_nothing_under_crash() {
        let (fs, worktree) = setup();
        worktree.write_file(&rel("f"), b"old", 0o644).unwrap();
        fs.crash();
        assert_eq!(
            worktree.image(&rel("f")).unwrap().map(|i| i.mode()),
            Some(0o644)
        );
        for mode in crate::fs::CrashMode::ALL {
            fs.set_crash_mode(mode);
            worktree.write_file(&rel("f"), b"new", 0o600).unwrap();
            fs.crash();
            let image = worktree.image(&rel("f")).unwrap();
            assert!(matches!(image, Some(ObservedImage::File { .. })));
            if let Some(ObservedImage::File { blob, .. }) = image {
                assert!(blob == hash_bytes(b"old") || blob == hash_bytes(b"new"));
            }
        }
    }

    #[test]
    fn symlink_and_removal_are_durable() {
        let (fs, worktree) = setup();
        worktree.write_symlink(&rel("link"), b"target").unwrap();
        fs.crash();
        assert_eq!(worktree.image(&rel("link")).unwrap().unwrap().mode(), 0o777);
        worktree.remove(&rel("link")).unwrap();
        fs.crash();
        assert_eq!(worktree.image(&rel("link")).unwrap(), None);
    }

    #[test]
    fn dir_creation_mode_and_removal_are_durable() {
        let (fs, worktree) = setup();
        worktree.create_dir(&rel("d"), 0o700).unwrap();
        fs.crash();
        assert_eq!(
            worktree.image(&rel("d")).unwrap(),
            Some(ObservedImage::Dir { mode: 0o700 })
        );
        worktree.remove_dir(&rel("d")).unwrap();
        fs.crash();
        assert_eq!(worktree.image(&rel("d")).unwrap(), None);
    }

    #[test]
    fn rejects_invalid_symlink_targets_and_special_files() {
        let (fs, worktree) = setup();
        let err = worktree.write_symlink(&rel("link"), b"").unwrap_err();
        assert!(matches!(err, WorktreeError::InvalidTarget { .. }));
        let err = worktree.write_symlink(&rel("link"), b"a\0b").unwrap_err();
        assert!(matches!(err, WorktreeError::InvalidTarget { .. }));

        // A regular file at a path where a directory is required.
        worktree.write_file(&rel("file"), b"x", 0o644).unwrap();
        let err = worktree
            .write_file(&rel("file/child"), b"x", 0o644)
            .unwrap_err();
        assert_eq!(err.io_kind(), Some(io::ErrorKind::NotADirectory));
        let err = worktree.write_file(&rel("missing/child"), b"x", 0o644);
        // Missing parents are created, so this succeeds and is cleaned up.
        assert!(err.is_ok());
        fs.remove_file(&p("/w/missing/child")).unwrap();
    }

    #[test]
    fn io_errors_carry_their_kind() {
        let (_fs, worktree) = setup();
        worktree.write_file(&rel("f"), b"x", 0o644).unwrap();
        worktree.create_dir(&rel("d"), 0o755).unwrap();
        let err = worktree.remove(&rel("d")).unwrap_err();
        assert_eq!(err.io_kind(), Some(io::ErrorKind::IsADirectory));
        let err = worktree.remove_dir(&rel("f")).unwrap_err();
        assert_eq!(err.io_kind(), Some(io::ErrorKind::NotADirectory));
        assert!(worktree.root().ends_with("w"));
    }

    #[test]
    fn directory_modes_are_updated_idempotently() {
        let (_fs, worktree) = setup();
        worktree.create_dir(&rel("d"), 0o700).unwrap();
        worktree.create_dir(&rel("d"), 0o750).unwrap();
        assert_eq!(
            worktree.image(&rel("d")).unwrap(),
            Some(ObservedImage::Dir { mode: 0o750 })
        );
        worktree.create_dir(&rel("d"), 0o750).unwrap();
        worktree.write_file(&rel("file"), b"x", 0o644).unwrap();
        let err = worktree.create_dir(&rel("file"), 0o755).unwrap_err();
        assert_eq!(err.io_kind(), Some(io::ErrorKind::AlreadyExists));
        assert_eq!(
            WorktreeError::Unsupported {
                path: rel("special")
            }
            .io_kind(),
            None
        );
    }

    #[test]
    fn temp_collisions_are_avoided() {
        // A crash can leave a temporary file behind; the next write must not
        // reuse its name.
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/w")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        fs.write(&p("/w/.sheaf-tmp-0"), b"stale").unwrap();
        let worktree = Worktree::new(Arc::new(fs.clone()), p("/w"));
        worktree.write_file(&rel("f"), b"new", 0o644).unwrap();
        assert_eq!(
            worktree.image(&rel("f")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"new"),
                mode: 0o644,
            })
        );
        assert_eq!(fs.content(&p("/w/.sheaf-tmp-0")).unwrap(), b"stale");
    }

    #[test]
    fn powered_off_filesystem_surfaces_io_metadata_errors() {
        let (fs, worktree) = setup();
        fs.set_fault(Some(crate::fs::Fault::CrashAfter(fs.ops() + 1)));
        fs.write(&p("/w/trigger"), b"x").unwrap();
        let err = worktree.create_dir(&rel("new"), 0o755).unwrap_err();
        assert_eq!(err.io_kind(), Some(io::ErrorKind::Other));
        let err = worktree.write_file(&rel("a/b"), b"x", 0o644).unwrap_err();
        assert_eq!(err.io_kind(), Some(io::ErrorKind::Other));
        // A root-level write reaches the temporary-name probe directly.
        let err = worktree.write_file(&rel("f"), b"x", 0o644).unwrap_err();
        assert_eq!(err.io_kind(), Some(io::ErrorKind::Other));
    }

    #[test]
    fn rejects_a_socket_path_on_the_real_filesystem() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("w");
        std::fs::create_dir(&root).unwrap();
        let listener = std::os::unix::net::UnixListener::bind(root.join("sock")).unwrap();
        let worktree = Worktree::new(Arc::new(crate::fs::RealFs::new()), &root);
        let err = worktree.image(&rel("sock")).unwrap_err();
        assert!(matches!(err, WorktreeError::Unsupported { .. }));
        assert_eq!(err.io_kind(), None);
        drop(listener);
    }
}
