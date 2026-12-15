//! Filesystem abstraction for the WAL, the blob store, and the future
//! transaction executor (design §6.1, §6.3).
//!
//! [`RealFs`] delegates to [`std::fs`]. [`FaultFs`] is an in-memory model of
//! POSIX durability used by crash-injection tests:
//!
//! * Every mutating call becomes visible to reads immediately.
//! * Data becomes *durable* only when the file is fsynced ([`Fs::sync_file`]).
//! * A directory entry (create, unlink, rename) becomes durable only when its
//!   parent directory is fsynced ([`Fs::sync_dir`]).
//! * [`FaultFs::crash`] resets the live tree to the durable tree: entries that
//!   were never directory-synced disappear, and renames that were not
//!   directory-synced revert. A file created and written but never fsynced
//!   exists after a crash only if its directory entry was made durable.
//! * Unsynced appended data (a live suffix beyond the last fsynced content) is
//!   handled according to the [`CrashMode`]: dropped, kept as a deterministic
//!   prefix, kept at full length zero-filled, or kept at full length filled
//!   with deterministic garbage. This models power loss where the file size
//!   was persisted but the data blocks were not. Unsynced overwrites or
//!   truncations (where the durable content is not a prefix of the live
//!   content) always revert to the durable content. [`FaultFs::crash`] can use
//!   one fixed mode, or pick a mode per crash deterministically from a seed.
//! * Fault injection: [`Fault::ErrorAt`] makes the *n*-th mutating call fail
//!   once, with no effect. [`Fault::CrashAfter`] performs the *n*-th mutating
//!   call, then powers the filesystem off: every later call (including reads)
//!   fails with an I/O error until [`FaultFs::crash`] simulates the reboot.
//!
//! Mutating calls, and therefore fault-injection positions, are: `create_dir_all`,
//! `create_dir`, `write`, `append`, `symlink`, `rename`, `rename_exchange`,
//! `rename_noreplace`, `pwrite`, `write_new`, `remove_file`, `remove_dir`,
//! `truncate`, `set_mode`, `sync_file`, and `sync_dir`. Reads, metadata,
//! `read_link`, and `read_dir` are not counted.
//!
//! Modes are permission bits (`st_mode & 0o7777`). A file's mode becomes
//! durable on [`Fs::sync_file`]; a directory's mode becomes durable on
//! [`Fs::sync_dir`] of that directory. Symlink modes are not supported.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::fmt;
#[cfg(unix)]
use std::fs::{self, File, OpenOptions};
use std::io;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

/// Encodes an [`OsStr`] into store bytes.
///
/// Unix preserves raw arbitrary bytes; Windows requires valid UTF-8 so foreign
/// or ill-formed surrogate targets fail explicitly instead of corrupting hashes.
#[cfg(unix)]
pub(crate) fn os_str_to_bytes(s: &OsStr) -> io::Result<Vec<u8>> {
    use std::os::unix::ffi::OsStrExt;
    Ok(s.as_bytes().to_vec())
}

/// Encodes an [`OsStr`] into store bytes (strict UTF-8 on Windows).
#[cfg(windows)]
pub(crate) fn os_str_to_bytes(s: &OsStr) -> io::Result<Vec<u8>> {
    s.to_str().map(|text| text.as_bytes().to_vec()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "non-UTF-8 path or symlink target is unsupported on Windows",
        )
    })
}

/// Decodes store bytes into an [`OsString`].
#[cfg(unix)]
pub(crate) fn bytes_to_os_string(bytes: &[u8]) -> io::Result<OsString> {
    use std::os::unix::ffi::OsStringExt;
    Ok(OsString::from_vec(bytes.to_vec()))
}

/// Decodes store bytes into an [`OsString`] (strict UTF-8 on Windows).
#[cfg(windows)]
pub(crate) fn bytes_to_os_string(bytes: &[u8]) -> io::Result<OsString> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "non-UTF-8 path or symlink target is unsupported on Windows",
        )
    })?;
    Ok(OsString::from(text))
}

/// How [`Fs::publish_moves`] handles an existing destination entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishMode {
    /// Replace a store-owned destination entry atomically.
    ReplaceOwned,
    /// Fail with [`io::ErrorKind::AlreadyExists`] if `to` already exists.
    NoReplace,
}

/// One atomic namespace publication step `(from -> to)`.
#[derive(Clone, Copy, Debug)]
pub struct PublishMove<'a> {
    pub from: &'a Path,
    pub to: &'a Path,
    pub mode: PublishMode,
}

/// Permission bits reported by [`FsMetadata::mode`] and accepted by
/// [`Fs::set_mode`] (`st_mode & 0o7777`, including set-id and sticky bits).
pub const PERMISSION_MASK: u32 = 0o7777;

const DEFAULT_FILE_MODE: u32 = 0o644;
const DEFAULT_DIR_MODE: u32 = 0o755;
const DEFAULT_SYMLINK_MODE: u32 = 0o777;

/// Metadata subset the store needs.
///
/// Fields use lstat semantics: a symlink reports `is_symlink`, neither
/// `is_dir` nor `is_file`, the length of its target, and its own mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FsMetadata {
    pub len: u64,
    pub is_dir: bool,
    pub is_file: bool,
    pub is_symlink: bool,
    /// Permission bits (`st_mode & [`PERMISSION_MASK`]`).
    pub mode: u32,
}

/// The filesystem operations the store performs.
///
/// Implementations must be safe for concurrent calls (`&self`), though the WAL
/// has a single writing thread and the transaction executor is single-writer
/// per store.
///
/// `metadata` uses lstat semantics. Content operations (`read`, `write`,
/// `append`, `truncate`, `sync_file`) and `set_mode` operate on the file or
/// directory itself and reject a symlink with [`io::ErrorKind::InvalidInput`];
/// symlinks are observed with `metadata`/`read_link` and moved or removed with
/// `rename`/`remove_file`.
pub trait Fs: Send + Sync + fmt::Debug {
    /// Creates `path` and all missing parents. Succeeds if it is a directory.
    fn create_dir_all(&self, path: &Path) -> io::Result<()>;

    /// Creates one directory; the parent must exist.
    fn create_dir(&self, path: &Path) -> io::Result<()>;

    /// Creates a symlink at `path` pointing at `target`.
    fn symlink(&self, target: &Path, path: &Path) -> io::Result<()>;

    /// Reads a symlink's target.
    fn read_link(&self, path: &Path) -> io::Result<PathBuf>;

    /// Sets permission bits (`mode & [`PERMISSION_MASK`]). Symlinks are not
    /// supported; the call applies to the file or directory itself.
    fn set_mode(&self, path: &Path, mode: u32) -> io::Result<()>;

    /// Creates `path` or truncates it, then writes `data`.
    fn write(&self, path: &Path, data: &[u8]) -> io::Result<()>;

    /// Appends to `path`, creating it if absent.
    fn append(&self, path: &Path, data: &[u8]) -> io::Result<()>;

    /// Reads the whole file.
    fn read(&self, path: &Path) -> io::Result<Vec<u8>>;

    /// Renames a file or directory, replacing an existing empty destination.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Atomically exchanges two existing names (Linux
    /// `renameat2(RENAME_EXCHANGE)`, §3.9 step 3). Both paths must exist;
    /// the error is [`io::ErrorKind::NotFound`] if either is absent and
    /// [`io::ErrorKind::AlreadyExists`] is never returned.
    fn rename_exchange(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Renames `from` to `to`, failing with [`io::ErrorKind::AlreadyExists`]
    /// when `to` exists (Linux `renameat2(RENAME_NOREPLACE)`, §3.9 step 3).
    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Writes `data` at byte `offset` of an existing file (Linux `pwrite`),
    /// zero-extending the file when the range runs past its end. Used for
    /// the aligned [`HIGHWATER`](crate::highwater) slot writes.
    fn pwrite(&self, path: &Path, offset: u64, data: &[u8]) -> io::Result<()>;

    /// Creates a new file exclusively, failing with
    /// [`io::ErrorKind::AlreadyExists`] when `path` exists. Used for
    /// quarantine names that must never overwrite (§6.1).
    fn write_new(&self, path: &Path, data: &[u8]) -> io::Result<()>;

    /// Removes a file or symlink.
    fn remove_file(&self, path: &Path) -> io::Result<()>;

    /// Removes an empty directory; fails if it is non-empty.
    fn remove_dir(&self, path: &Path) -> io::Result<()>;

    /// Truncates a file to `len` bytes (extending with zeroes if needed).
    fn truncate(&self, path: &Path, len: u64) -> io::Result<()>;

    /// Makes the file's data and metadata durable.
    fn sync_file(&self, path: &Path) -> io::Result<()>;

    /// Makes the directory's entries durable.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;

    /// Whether the directory's entries can be made durable via [`Fs::sync_dir`].
    fn supports_dir_sync(&self) -> bool {
        true
    }

    /// Whether atomic namespace exchange ([`Fs::rename_exchange`]) is supported.
    fn supports_rename_exchange(&self) -> bool {
        true
    }

    /// Lists directory entries as full paths, sorted for determinism.
    fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>>;

    /// Metadata for `path`; `NotFound` if it does not exist.
    fn metadata(&self, path: &Path) -> io::Result<FsMetadata>;

    /// Convenience existence check (true only on successful metadata).
    fn exists(&self, path: &Path) -> bool {
        self.metadata(path).is_ok()
    }

    /// Publishes one or more pre-flushed namespace entries durably.
    ///
    /// On POSIX (`RealFs` and `FaultFs`), executes each rename according to its
    /// [`PublishMode`] and syncs every touched parent directory once. On
    /// Windows NTFS, performs qualified write-through handle renames.
    fn publish_moves(&self, moves: &[PublishMove<'_>]) -> io::Result<()> {
        publish_moves_posix(self, moves)
    }

    /// Creates a new directory `path` and makes both `path` and its parent
    /// directory entry durable.
    fn create_dir_durable(&self, path: &Path) -> io::Result<()> {
        self.create_dir(path)?;
        self.sync_dir(path)?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                self.sync_dir(parent)?;
            }
        }
        Ok(())
    }

    /// Removes a file or symlink and makes the removal durable in its parent.
    fn remove_file_durable(&self, path: &Path) -> io::Result<()> {
        self.remove_file(path)?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                self.sync_dir(parent)?;
            }
        }
        Ok(())
    }

    /// Removes an empty directory and makes the removal durable in its parent.
    fn remove_dir_durable(&self, path: &Path) -> io::Result<()> {
        self.remove_dir(path)?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                self.sync_dir(parent)?;
            }
        }
        Ok(())
    }
}

fn publish_moves_posix<F: Fs + ?Sized>(fs: &F, moves: &[PublishMove<'_>]) -> io::Result<()> {
    if moves.is_empty() {
        return Ok(());
    }
    let mut dirs: BTreeSet<&Path> = BTreeSet::new();
    for mv in moves {
        match mv.mode {
            PublishMode::ReplaceOwned => fs.rename(mv.from, mv.to)?,
            PublishMode::NoReplace => fs.rename_noreplace(mv.from, mv.to)?,
        }
        if let Some(parent) = mv.to.parent() {
            if !parent.as_os_str().is_empty() {
                dirs.insert(parent);
            }
        }
        if let Some(parent) = mv.from.parent() {
            if !parent.as_os_str().is_empty() {
                dirs.insert(parent);
            }
        }
    }
    for dir in dirs {
        fs.sync_dir(dir)?;
    }
    Ok(())
}

/// Publishes a single already-flushed file `tmp` to `dest` durably.
pub fn publish_file(fs: &dyn Fs, tmp: &Path, dest: &Path, mode: PublishMode) -> io::Result<()> {
    fs.publish_moves(&[PublishMove {
        from: tmp,
        to: dest,
        mode,
    }])
}

/// Exclusively creates `tmp`, writes and flushes `data`, and publishes `tmp`
/// to `dest` without replacing any existing destination.
pub fn write_new_durable(fs: &dyn Fs, tmp: &Path, dest: &Path, data: &[u8]) -> io::Result<()> {
    match fs.write_new(tmp, data) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
            fs.remove_file(tmp)?;
            fs.write_new(tmp, data)?;
        }
        Err(err) => return Err(err),
    }
    if let Err(err) = fs
        .sync_file(tmp)
        .and_then(|()| publish_file(fs, tmp, dest, PublishMode::NoReplace))
    {
        let _ = fs.remove_file(tmp);
        return Err(err);
    }
    Ok(())
}

/// Ensures `path` and any missing ancestors exist as durable directories.
pub fn ensure_dir_durable(fs: &dyn Fs, path: &Path) -> io::Result<()> {
    match fs.metadata(path) {
        Ok(meta) if meta.is_dir => return Ok(()),
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} exists and is not a directory", path.display()),
            ));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    let mut missing = Vec::new();
    let mut cur = path;
    loop {
        missing.push(cur);
        let Some(parent) = cur.parent() else {
            break;
        };
        if parent.as_os_str().is_empty() {
            break;
        }
        match fs.metadata(parent) {
            Ok(meta) if meta.is_dir => break,
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::NotADirectory,
                    format!("{} exists and is not a directory", parent.display()),
                ));
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => cur = parent,
            Err(err) => return Err(err),
        }
    }
    for dir in missing.into_iter().rev() {
        match fs.create_dir_durable(dir) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                let meta = fs.metadata(dir)?;
                if !meta.is_dir {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("{} exists and is not a directory", dir.display()),
                    ));
                }
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

#[cfg(unix)]
fn reject_symlink(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "symlinks are not followed by file operations",
        )),
        _ => Ok(()),
    }
}

/// Maps a `renameat2` failure into an [`io::Error`], preserving the kinds
/// the staged-materialization protocol branches on (§3.9 step 3).
#[cfg(target_os = "linux")]
fn renameat2_error(source: io::Error) -> io::Error {
    match source.raw_os_error() {
        Some(libc::EEXIST) => io::Error::from(io::ErrorKind::AlreadyExists),
        Some(libc::ENOENT) => io::Error::from(io::ErrorKind::NotFound),
        Some(libc::ENOTDIR) => io::Error::from(io::ErrorKind::NotADirectory),
        Some(libc::EXDEV) => io::Error::from(io::ErrorKind::CrossesDevices),
        Some(libc::ENOSYS) => {
            io::Error::new(io::ErrorKind::Unsupported, "renameat2 is unavailable")
        }
        _ => source,
    }
}

/// Linux `renameat2` with the given flags over two paths.
#[cfg(target_os = "linux")]
fn renameat2(from: &Path, to: &Path, flags: libc::c_uint) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let from = CString::new(from.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
    let to = CString::new(to.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
    let result =
        unsafe { libc::renameat2(libc::AT_FDCWD, from.as_ptr(), libc::AT_FDCWD, to.as_ptr(), flags) };
    if result == 0 {
        Ok(())
    } else {
        Err(renameat2_error(io::Error::last_os_error()))
    }
}

/// [`Fs`] over the real filesystem.
#[derive(Clone, Copy, Debug, Default)]
pub struct RealFs;

impl RealFs {
    pub const fn new() -> Self {
        RealFs
    }
}

#[cfg(unix)]
impl Fs for RealFs {
    fn supports_rename_exchange(&self) -> bool {
        cfg!(target_os = "linux")
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        fs::create_dir(path)
    }

    fn symlink(&self, target: &Path, path: &Path) -> io::Result<()> {
        std::os::unix::fs::symlink(target, path)
    }

    fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        fs::read_link(path)
    }

    fn set_mode(&self, path: &Path, mode: u32) -> io::Result<()> {
        reject_symlink(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(mode & PERMISSION_MASK))
    }

    fn write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        reject_symlink(path)?;
        fs::write(path, data)
    }

    fn append(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        use std::io::Write;
        reject_symlink(path)?;
        let mut file = OpenOptions::new().create(true).append(true).open(path)?;
        file.write_all(data)
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        reject_symlink(path)?;
        fs::read(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    #[cfg(target_os = "linux")]
    fn rename_exchange(&self, from: &Path, to: &Path) -> io::Result<()> {
        renameat2(from, to, libc::RENAME_EXCHANGE)
    }

    #[cfg(not(target_os = "linux"))]
    fn rename_exchange(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "rename_exchange requires Linux renameat2",
        ))
    }

    #[cfg(target_os = "linux")]
    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        renameat2(from, to, libc::RENAME_NOREPLACE)
    }

    #[cfg(not(target_os = "linux"))]
    fn rename_noreplace(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "rename_noreplace requires Linux renameat2",
        ))
    }

    fn pwrite(&self, path: &Path, offset: u64, data: &[u8]) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        reject_symlink(path)?;
        let file = OpenOptions::new().write(true).open(path)?;
        file.write_all_at(data, offset)
    }

    fn write_new(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        use std::io::Write;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        file.write_all(data)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn remove_dir(&self, path: &Path) -> io::Result<()> {
        fs::remove_dir(path)
    }

    fn truncate(&self, path: &Path, len: u64) -> io::Result<()> {
        reject_symlink(path)?;
        OpenOptions::new().write(true).open(path)?.set_len(len)
    }

    fn sync_file(&self, path: &Path) -> io::Result<()> {
        reject_symlink(path)?;
        File::open(path)?.sync_all()
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        File::open(path)?.sync_all()
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>> {
        let mut entries = fs::read_dir(path)?
            .map(|entry| entry.map(|e| e.path()))
            .collect::<io::Result<Vec<_>>>()?;
        entries.sort();
        Ok(entries)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        let meta = fs::symlink_metadata(path)?;
        Ok(FsMetadata {
            len: meta.len(),
            is_dir: meta.is_dir(),
            is_file: meta.is_file(),
            is_symlink: meta.file_type().is_symlink(),
            mode: meta.permissions().mode() & PERMISSION_MASK,
        })
    }
}

#[cfg(windows)]
#[path = "fs_windows.rs"]
mod fs_windows;

/// A fault to inject at the *n*-th mutating call (1-based).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The call fails with an I/O error and has no effect; later calls work.
    ErrorAt(u64),
    /// The call takes effect, then the filesystem loses power. Later calls
    /// fail until [`FaultFs::crash`] is called.
    CrashAfter(u64),
}

/// How [`FaultFs::crash`] treats unsynced appended data.
///
/// Only the live suffix beyond the file's durable content is affected; the
/// durable prefix always survives. `Prefix` picks the retained length
/// deterministically from the crash seed (and the file), `ZeroFill` keeps the
/// full live length with zeroes in the suffix, and `Garbage` keeps the full
/// length with deterministic pseudo-random bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CrashMode {
    /// Drop the unsynced suffix (the file ends at its durable content).
    #[default]
    Drop,
    /// Keep a deterministic prefix of the unsynced suffix.
    Prefix,
    /// Keep the full length, zero-filling the unsynced suffix.
    ZeroFill,
    /// Keep the full length, filling the unsynced suffix with garbage.
    Garbage,
}

impl CrashMode {
    /// Every mode, for exhaustive tests.
    pub const ALL: [CrashMode; 4] = [
        CrashMode::Drop,
        CrashMode::Prefix,
        CrashMode::ZeroFill,
        CrashMode::Garbage,
    ];
}

#[derive(Debug)]
enum Node {
    Dir(DirNode),
    File(FileNode),
    Symlink(SymlinkNode),
}

#[derive(Debug)]
struct DirNode {
    live: BTreeMap<OsString, u64>,
    /// Snapshot of `live` at the last `sync_dir`.
    durable: BTreeMap<OsString, u64>,
    live_mode: u32,
    /// Snapshot of `live_mode` at the last `sync_dir`.
    durable_mode: u32,
}

#[derive(Debug)]
struct FileNode {
    live: Vec<u8>,
    /// Snapshot of `live` at the last `sync_file`.
    durable: Vec<u8>,
    live_mode: u32,
    /// Snapshot of `live_mode` at the last `sync_file`.
    durable_mode: u32,
}

#[derive(Debug)]
struct SymlinkNode {
    /// The link target. A symlink is created atomically, so unlike file data
    /// the target is immutable and never torn.
    target: PathBuf,
    live_mode: u32,
    durable_mode: u32,
}

struct Inner {
    nodes: BTreeMap<u64, Node>,
    root: u64,
    next_id: u64,
    ops: u64,
    crashes: u64,
    fault: Option<Fault>,
    powered_off: bool,
    /// `None` selects a mode per crash from `crash_seed`.
    crash_mode: Option<CrashMode>,
    crash_seed: u64,
    guarded_displacement: bool,
}

impl Inner {
    fn new() -> Self {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            1,
            Node::Dir(DirNode {
                live: BTreeMap::new(),
                durable: BTreeMap::new(),
                live_mode: DEFAULT_DIR_MODE,
                durable_mode: DEFAULT_DIR_MODE,
            }),
        );
        Inner {
            nodes,
            root: 1,
            next_id: 2,
            ops: 0,
            crashes: 0,
            fault: None,
            powered_off: false,
            crash_mode: Some(CrashMode::Drop),
            crash_seed: 0,
            guarded_displacement: false,
        }
    }

    fn allocate(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn check_power(&self) -> io::Result<()> {
        if self.powered_off {
            return Err(io::Error::other("simulated power loss: filesystem is off"));
        }
        Ok(())
    }

    /// Runs one mutating operation with fault accounting. `op` runs even when
    /// a crash is scheduled after it; the crash happens once `op` returns.
    fn mutate<T>(&mut self, op: impl FnOnce(&mut Inner) -> io::Result<T>) -> io::Result<T> {
        self.check_power()?;
        self.ops += 1;
        let n = self.ops;
        if let Some(Fault::ErrorAt(at)) = self.fault {
            if at == n {
                self.fault = None;
                return Err(io::Error::other(format!("injected i/o error at op {n}")));
            }
        }
        let crash_after = matches!(self.fault, Some(Fault::CrashAfter(at)) if at == n);
        let result = op(self);
        if crash_after {
            self.fault = None;
            self.powered_off = true;
        }
        result
    }

    fn dir(&self, id: u64) -> io::Result<&DirNode> {
        match self.nodes.get(&id) {
            Some(Node::Dir(dir)) => Ok(dir),
            Some(Node::File(_) | Node::Symlink(_)) => Err(not_a_directory()),
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        }
    }

    fn dir_mut(&mut self, id: u64) -> io::Result<&mut DirNode> {
        match self.nodes.get_mut(&id) {
            Some(Node::Dir(dir)) => Ok(dir),
            Some(Node::File(_) | Node::Symlink(_)) => Err(not_a_directory()),
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        }
    }

    fn file_mut(&mut self, id: u64) -> io::Result<&mut FileNode> {
        match self.nodes.get_mut(&id) {
            Some(Node::File(file)) => Ok(file),
            Some(Node::Dir(_)) => Err(io::Error::from(io::ErrorKind::IsADirectory)),
            Some(Node::Symlink(_)) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "writing through a symlink is not modelled",
            )),
            None => Err(io::Error::from(io::ErrorKind::NotFound)),
        }
    }

    fn lookup(&self, comps: &[OsString]) -> io::Result<u64> {
        let mut id = self.root;
        for name in comps {
            let dir = self.dir(id)?;
            let Some(child) = dir.live.get(name) else {
                return Err(io::Error::from(io::ErrorKind::NotFound));
            };
            id = *child;
        }
        Ok(id)
    }

    /// Resolves the parent directory and final component.
    fn resolve_parent(&self, comps: &[OsString]) -> io::Result<(u64, OsString)> {
        let (name, parent) = comps.split_last().ok_or_else(not_a_directory)?;
        Ok((self.lookup(parent)?, name.clone()))
    }

    fn create_dir_at(&mut self, comps: &[OsString]) -> io::Result<u64> {
        let mut id = self.root;
        for name in comps {
            if let Some(child) = self.dir(id)?.live.get(name) {
                id = *child;
                // Must be a directory; `dir()` validates on the next lookup.
                self.dir(id)?;
                continue;
            }
            let child = self.allocate();
            self.nodes.insert(
                child,
                Node::Dir(DirNode {
                    live: BTreeMap::new(),
                    durable: BTreeMap::new(),
                    live_mode: DEFAULT_DIR_MODE,
                    durable_mode: DEFAULT_DIR_MODE,
                }),
            );
            self.dir_mut(id)?.live.insert(name.clone(), child);
            id = child;
        }
        Ok(id)
    }

    fn create_file_at(&mut self, comps: &[OsString]) -> io::Result<u64> {
        let (parent, name) = self.resolve_parent(comps)?;
        self.dir(parent)?;
        if let Some(existing) = self.dir(parent)?.live.get(&name) {
            let id = *existing;
            match self.nodes.get(&id) {
                Some(Node::File(_)) => return Ok(id),
                Some(Node::Dir(_)) => return Err(io::Error::from(io::ErrorKind::IsADirectory)),
                Some(Node::Symlink(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "writing through a symlink is not modelled",
                    ));
                }
                None => unreachable!("live entry must reference a node"),
            }
        }
        let id = self.allocate();
        self.nodes.insert(
            id,
            Node::File(FileNode {
                live: Vec::new(),
                durable: Vec::new(),
                live_mode: DEFAULT_FILE_MODE,
                durable_mode: DEFAULT_FILE_MODE,
            }),
        );
        self.dir_mut(parent)?.live.insert(name, id);
        Ok(id)
    }

    fn unlink(&mut self, comps: &[OsString]) -> io::Result<u64> {
        let (parent, name) = self.resolve_parent(comps)?;
        let id = *self.dir(parent)?.live.get(&name).ok_or_else(not_found)?;
        self.dir_mut(parent)?.live.remove(&name);
        Ok(id)
    }

    fn restore(&mut self, mode: CrashMode, seed: u64) {
        let mut reachable = BTreeSet::new();
        let root = self.root;
        restore_node(root, &mut self.nodes, &mut reachable, mode, seed);
        self.nodes.retain(|id, _| reachable.contains(id));
    }
}

fn restore_node(
    id: u64,
    nodes: &mut BTreeMap<u64, Node>,
    reachable: &mut BTreeSet<u64>,
    mode: CrashMode,
    seed: u64,
) {
    reachable.insert(id);
    match nodes.get_mut(&id) {
        Some(Node::Dir(dir)) => {
            dir.live = dir.durable.clone();
            dir.live_mode = dir.durable_mode;
            let children: Vec<u64> = dir.live.values().copied().collect();
            for child in children {
                restore_node(child, nodes, reachable, mode, seed);
            }
        }
        Some(Node::File(file)) => {
            let durable = file.durable.clone();
            let live = std::mem::take(&mut file.live);
            file.live = crash_tail(durable, live, mode, seed, id);
            file.live_mode = file.durable_mode;
        }
        Some(Node::Symlink(link)) => {
            link.live_mode = link.durable_mode;
        }
        None => {}
    }
}

/// Applies a [`CrashMode`] to one file's unsynced appended suffix.
fn crash_tail(durable: Vec<u8>, live: Vec<u8>, mode: CrashMode, seed: u64, node: u64) -> Vec<u8> {
    if live.len() <= durable.len() || !live.starts_with(&durable) {
        return durable;
    }
    let extra = live.len() - durable.len();
    let file_seed = mix64(seed ^ node.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    match mode {
        CrashMode::Drop => durable,
        CrashMode::Prefix => {
            let keep = if extra == 0 {
                0
            } else {
                (file_seed % (extra as u64 + 1)) as usize
            };
            let mut out = durable;
            let base = out.len();
            out.extend_from_slice(&live[base..base + keep]);
            out
        }
        CrashMode::ZeroFill => {
            let mut out = durable;
            out.resize(out.len() + extra, 0);
            out
        }
        CrashMode::Garbage => {
            let mut out = durable;
            let mut state = file_seed;
            for _ in 0..extra {
                state = mix64(state);
                out.push(state as u8);
            }
            out
        }
    }
}

/// SplitMix64; used only to make injected crash bytes deterministic.
fn mix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = value;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// In-memory [`Fs`] with a precise crash model; see the module docs.
#[derive(Clone, Debug)]
pub struct FaultFs {
    inner: Arc<Mutex<Inner>>,
}

impl Default for FaultFs {
    fn default() -> Self {
        Self::new()
    }
}

impl FaultFs {
    pub fn new() -> Self {
        FaultFs {
            inner: Arc::new(Mutex::new(Inner::new())),
        }
    }

    pub fn with_fault(fault: Fault) -> Self {
        let fs = Self::new();
        fs.set_fault(Some(fault));
        fs
    }

    pub fn set_fault(&self, fault: Option<Fault>) {
        self.lock().fault = fault;
    }

    /// Simulates a platform without `rename_exchange` (Windows W4 guarded displacement).
    pub fn set_guarded_displacement(&self, enabled: bool) {
        self.lock().guarded_displacement = enabled;
    }

    /// Uses `mode` for every future crash.
    pub fn set_crash_mode(&self, mode: CrashMode) {
        self.lock().crash_mode = Some(mode);
    }

    /// Uses `seed` for prefix lengths and garbage bytes; each crash advances it.
    pub fn set_crash_seed(&self, seed: u64) {
        self.lock().crash_seed = seed;
    }

    /// Picks one of [`CrashMode::ALL`] per crash, deterministically from
    /// `seed` (and advances the seed after every crash).
    pub fn set_crash_modes_seeded(&self, seed: u64) {
        let mut inner = self.lock();
        inner.crash_mode = None;
        inner.crash_seed = seed;
    }

    /// Number of mutating calls made so far.
    pub fn ops(&self) -> u64 {
        self.lock().ops
    }

    /// Number of simulated crashes.
    pub fn crashes(&self) -> u64 {
        self.lock().crashes
    }

    /// Simulates a power loss: reverts the live tree to durable state (using
    /// the configured [`CrashMode`]), clears the fault, and powers the
    /// filesystem back on.
    pub fn crash(&self) {
        let mut inner = self.lock();
        let seed = inner.crash_seed;
        let mode = inner.crash_mode.unwrap_or_else(|| {
            CrashMode::ALL[(mix64(seed) % CrashMode::ALL.len() as u64) as usize]
        });
        inner.crashes += 1;
        inner.powered_off = false;
        inner.fault = None;
        inner.crash_seed = seed.wrapping_add(1);
        inner.restore(mode, seed);
    }

    /// Live contents of a file, for assertions.
    pub fn content(&self, path: &Path) -> Option<Vec<u8>> {
        let inner = self.lock();
        let comps = components(path).ok()?;
        let id = inner.lookup(&comps).ok()?;
        match inner.nodes.get(&id) {
            Some(Node::File(file)) => Some(file.live.clone()),
            _ => None,
        }
    }

    /// Overwrites `len` bytes at `offset` with deterministic garbage and makes
    /// them durable immediately, modelling media damage that survives power
    /// loss. Bypasses fault accounting; any other unsynced live changes to the
    /// file become durable too. Used to force the fail-closed ambiguous-damage
    /// paths (§6.1) deterministically.
    pub fn damage(&self, path: &Path, offset: u64, len: usize) {
        let mut inner = self.lock();
        let Ok(comps) = components(path) else {
            return;
        };
        let Ok(id) = inner.lookup(&comps) else {
            return;
        };
        let Some(Node::File(file)) = inner.nodes.get_mut(&id) else {
            return;
        };
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        let end = start.saturating_add(len);
        if file.live.len() < end {
            file.live.resize(end, 0);
        }
        let mut state = mix64(start as u64 ^ 0x9e37_79b9);
        for byte in &mut file.live[start..end] {
            state = mix64(state);
            *byte ^= state as u8;
        }
        file.durable = file.live.clone();
        file.durable_mode = file.live_mode;
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl fmt::Debug for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultFsInner")
            .field("nodes", &self.nodes.len())
            .field("ops", &self.ops)
            .field("fault", &self.fault)
            .finish()
    }
}

fn not_found() -> io::Error {
    io::Error::from(io::ErrorKind::NotFound)
}

fn not_a_directory() -> io::Error {
    io::Error::from(io::ErrorKind::NotADirectory)
}

fn invalid_path(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason.to_owned())
}

fn components(path: &Path) -> io::Result<Vec<OsString>> {
    let mut out = Vec::new();
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(name) => out.push(name.to_owned()),
            Component::ParentDir => return Err(invalid_path("parent traversal is not modelled")),
            Component::Prefix(_) => return Err(invalid_path("platform prefixes are not modelled")),
        }
    }
    Ok(out)
}

impl Fs for FaultFs {
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            inner.create_dir_at(&comps)?;
            Ok(())
        })
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let (parent, name) = inner.resolve_parent(&comps)?;
            inner.dir(parent)?;
            if inner.dir(parent)?.live.contains_key(&name) {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            let id = inner.allocate();
            inner.nodes.insert(
                id,
                Node::Dir(DirNode {
                    live: BTreeMap::new(),
                    durable: BTreeMap::new(),
                    live_mode: DEFAULT_DIR_MODE,
                    durable_mode: DEFAULT_DIR_MODE,
                }),
            );
            inner.dir_mut(parent)?.live.insert(name, id);
            Ok(())
        })
    }

    fn symlink(&self, target: &Path, path: &Path) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let (parent, name) = inner.resolve_parent(&comps)?;
            inner.dir(parent)?;
            if inner.dir(parent)?.live.contains_key(&name) {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            let id = inner.allocate();
            inner.nodes.insert(
                id,
                Node::Symlink(SymlinkNode {
                    target: target.to_path_buf(),
                    live_mode: DEFAULT_SYMLINK_MODE,
                    durable_mode: DEFAULT_SYMLINK_MODE,
                }),
            );
            inner.dir_mut(parent)?.live.insert(name, id);
            Ok(())
        })
    }

    fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        let comps = components(path)?;
        let inner = self.lock();
        inner.check_power()?;
        let id = inner.lookup(&comps)?;
        match inner.nodes.get(&id) {
            Some(Node::Symlink(link)) => Ok(link.target.clone()),
            Some(Node::Dir(_)) => Err(io::Error::from(io::ErrorKind::InvalidInput)),
            Some(Node::File(_)) => Err(io::Error::from(io::ErrorKind::InvalidInput)),
            None => Err(not_found()),
        }
    }

    fn set_mode(&self, path: &Path, mode: u32) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.lookup(&comps)?;
            match inner.nodes.get_mut(&id) {
                Some(Node::Dir(dir)) => dir.live_mode = mode & PERMISSION_MASK,
                Some(Node::File(file)) => file.live_mode = mode & PERMISSION_MASK,
                Some(Node::Symlink(_)) => {
                    return Err(invalid_path("symlink modes are not supported"));
                }
                None => return Err(not_found()),
            }
            Ok(())
        })
    }

    fn write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.create_file_at(&comps)?;
            let file = inner.file_mut(id)?;
            file.live.clear();
            file.live.extend_from_slice(data);
            Ok(())
        })
    }

    fn append(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.create_file_at(&comps)?;
            inner.file_mut(id)?.live.extend_from_slice(data);
            Ok(())
        })
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let comps = components(path)?;
        let inner = self.lock();
        inner.check_power()?;
        let id = inner.lookup(&comps)?;
        match inner.nodes.get(&id) {
            Some(Node::File(file)) => Ok(file.live.clone()),
            Some(Node::Dir(_)) => Err(io::Error::from(io::ErrorKind::IsADirectory)),
            Some(Node::Symlink(_)) => {
                Err(invalid_path("reading through a symlink is not modelled"))
            }
            None => Err(not_found()),
        }
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let from_comps = components(from)?;
        let to_comps = components(to)?;
        self.lock().mutate(|inner| {
            let (to_parent, to_name) = inner.resolve_parent(&to_comps)?;
            inner.dir(to_parent)?;
            let source = inner.lookup(&from_comps)?;
            if let Some(existing) = inner.dir(to_parent)?.live.get(&to_name) {
                let existing = *existing;
                if existing == source {
                    return Ok(());
                }
                match (inner.nodes.get(&source), inner.nodes.get(&existing)) {
                    (Some(Node::Dir(_)), Some(Node::File(_) | Node::Symlink(_))) => {
                        return Err(io::Error::from(io::ErrorKind::NotADirectory));
                    }
                    (Some(Node::File(_) | Node::Symlink(_)), Some(Node::Dir(_))) => {
                        return Err(io::Error::from(io::ErrorKind::IsADirectory));
                    }
                    (Some(Node::Dir(_)), Some(Node::Dir(dir))) if !dir.live.is_empty() => {
                        return Err(io::Error::from(io::ErrorKind::DirectoryNotEmpty));
                    }
                    _ => {}
                }
            }
            let (from_parent, from_name) = inner.resolve_parent(&from_comps)?;
            inner.dir_mut(to_parent)?.live.insert(to_name, source);
            inner.dir_mut(from_parent)?.live.remove(&from_name);
            Ok(())
        })
    }

    fn rename_exchange(&self, from: &Path, to: &Path) -> io::Result<()> {
        let from_comps = components(from)?;
        let to_comps = components(to)?;
        if self.lock().guarded_displacement {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rename_exchange disabled in guarded_displacement mode",
            ));
        }
        self.lock().mutate(|inner| {
            // RENAME_EXCHANGE requires both names to exist.
            let source = inner.lookup(&from_comps)?;
            let (to_parent, to_name) = inner.resolve_parent(&to_comps)?;
            inner.dir(to_parent)?;
            let dest = *inner
                .dir(to_parent)?
                .live
                .get(&to_name)
                .ok_or_else(not_found)?;
            let (from_parent, from_name) = inner.resolve_parent(&from_comps)?;
            // Swap the two directory entries atomically.
            inner.dir_mut(from_parent)?.live.insert(from_name, dest);
            inner.dir_mut(to_parent)?.live.insert(to_name, source);
            Ok(())
        })
    }

    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        let from_comps = components(from)?;
        let to_comps = components(to)?;
        self.lock().mutate(|inner| {
            let source = inner.lookup(&from_comps)?;
            let (to_parent, to_name) = inner.resolve_parent(&to_comps)?;
            inner.dir(to_parent)?;
            if inner.dir(to_parent)?.live.contains_key(&to_name) {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            let (from_parent, from_name) = inner.resolve_parent(&from_comps)?;
            inner.dir_mut(to_parent)?.live.insert(to_name, source);
            inner.dir_mut(from_parent)?.live.remove(&from_name);
            Ok(())
        })
    }

    fn pwrite(&self, path: &Path, offset: u64, data: &[u8]) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.lookup(&comps)?;
            let file = inner.file_mut(id)?;
            let start =
                usize::try_from(offset).map_err(|_| invalid_path("pwrite offset too large"))?;
            let end = start
                .checked_add(data.len())
                .ok_or_else(|| invalid_path("pwrite range overflow"))?;
            if file.live.len() < end {
                file.live.resize(end, 0);
            }
            file.live[start..end].copy_from_slice(data);
            Ok(())
        })
    }

    fn write_new(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let (parent, name) = inner.resolve_parent(&comps)?;
            inner.dir(parent)?;
            if inner.dir(parent)?.live.contains_key(&name) {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            let id = inner.allocate();
            inner.nodes.insert(
                id,
                Node::File(FileNode {
                    live: data.to_vec(),
                    durable: Vec::new(),
                    live_mode: DEFAULT_FILE_MODE,
                    durable_mode: DEFAULT_FILE_MODE,
                }),
            );
            inner.dir_mut(parent)?.live.insert(name, id);
            Ok(())
        })
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.lookup(&comps)?;
            match inner.nodes.get(&id) {
                Some(Node::File(_) | Node::Symlink(_)) => {}
                Some(Node::Dir(_)) => return Err(io::Error::from(io::ErrorKind::IsADirectory)),
                None => unreachable!("live entry must reference a node"),
            }
            inner.unlink(&comps)?;
            Ok(())
        })
    }

    fn remove_dir(&self, path: &Path) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.lookup(&comps)?;
            match inner.nodes.get(&id) {
                Some(Node::Dir(dir)) if dir.live.is_empty() => {}
                Some(Node::Dir(_)) => {
                    return Err(io::Error::from(io::ErrorKind::DirectoryNotEmpty));
                }
                Some(Node::File(_) | Node::Symlink(_)) => {
                    return Err(io::Error::from(io::ErrorKind::NotADirectory));
                }
                None => unreachable!("live entry must reference a node"),
            }
            inner.unlink(&comps)?;
            Ok(())
        })
    }

    fn truncate(&self, path: &Path, len: u64) -> io::Result<()> {
        let comps = components(path)?;
        let len = usize::try_from(len).map_err(|_| invalid_path("truncate length too large"))?;
        self.lock().mutate(|inner| {
            let id = inner.lookup(&comps)?;
            let file = inner.file_mut(id)?;
            file.live.resize(len, 0);
            Ok(())
        })
    }

    fn sync_file(&self, path: &Path) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.lookup(&comps)?;
            match inner.nodes.get_mut(&id) {
                Some(Node::File(file)) => {
                    file.durable = file.live.clone();
                    file.durable_mode = file.live_mode;
                }
                Some(Node::Dir(_)) => return Err(io::Error::from(io::ErrorKind::IsADirectory)),
                Some(Node::Symlink(_)) => {
                    return Err(invalid_path("symlink fsync is not modelled"));
                }
                None => return Err(not_found()),
            }
            Ok(())
        })
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let comps = components(path)?;
        self.lock().mutate(|inner| {
            let id = inner.lookup(&comps)?;
            match inner.nodes.get_mut(&id) {
                Some(Node::Dir(dir)) => {
                    dir.durable = dir.live.clone();
                    dir.durable_mode = dir.live_mode;
                }
                Some(Node::File(_) | Node::Symlink(_)) => {
                    return Err(io::Error::from(io::ErrorKind::NotADirectory));
                }
                None => return Err(not_found()),
            }
            Ok(())
        })
    }

    fn supports_rename_exchange(&self) -> bool {
        !self.lock().guarded_displacement
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>> {
        let comps = components(path)?;
        let inner = self.lock();
        inner.check_power()?;
        let id = inner.lookup(&comps)?;
        let dir = inner.dir(id)?;
        Ok(dir.live.keys().map(|name| path.join(name)).collect())
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        let comps = components(path)?;
        let inner = self.lock();
        inner.check_power()?;
        let id = inner.lookup(&comps)?;
        match inner.nodes.get(&id) {
            Some(Node::Dir(dir)) => Ok(FsMetadata {
                len: 0,
                is_dir: true,
                is_file: false,
                is_symlink: false,
                mode: dir.live_mode,
            }),
            Some(Node::File(file)) => Ok(FsMetadata {
                len: file.live.len() as u64,
                is_dir: false,
                is_file: true,
                is_symlink: false,
                mode: file.live_mode,
            }),
            Some(Node::Symlink(link)) => Ok(FsMetadata {
                len: link.target.as_os_str().len() as u64,
                is_dir: false,
                is_file: false,
                is_symlink: true,
                mode: link.live_mode,
            }),
            None => Err(not_found()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn fs_with_dir(dir: &Path) -> FaultFs {
        let fs = FaultFs::new();
        fs.create_dir_all(dir).unwrap();
        fs
    }

    fn durable_dir(fs: &FaultFs, dir: &Path) {
        fs.sync_dir(dir).unwrap();
        let mut parent = dir.parent();
        while let Some(path) = parent {
            if path.as_os_str().is_empty() {
                break;
            }
            fs.sync_dir(path).unwrap();
            parent = path.parent();
        }
        fs.sync_dir(Path::new("/")).unwrap();
    }

    #[test]
    fn basic_file_roundtrip() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/a/b")).unwrap();
        assert!(!fs.exists(&p("/a/b/c")));
        fs.write(&p("/a/b/c"), b"hello").unwrap();
        assert!(fs.exists(&p("/a/b/c")));
        assert_eq!(fs.read(&p("/a/b/c")).unwrap(), b"hello");
        assert_eq!(
            fs.metadata(&p("/a/b/c")).unwrap(),
            FsMetadata {
                len: 5,
                is_dir: false,
                is_file: true,
                is_symlink: false,
                mode: 0o644,
            }
        );
        fs.append(&p("/a/b/c"), b" world").unwrap();
        assert_eq!(fs.read(&p("/a/b/c")).unwrap(), b"hello world");
        fs.write(&p("/a/b/c"), b"new").unwrap();
        assert_eq!(fs.read(&p("/a/b/c")).unwrap(), b"new");
        fs.truncate(&p("/a/b/c"), 5).unwrap();
        assert_eq!(fs.read(&p("/a/b/c")).unwrap(), b"new\0\0");
        let mut entries = fs.read_dir(&p("/a/b")).unwrap();
        entries.sort();
        assert_eq!(entries, vec![p("/a/b/c")]);
    }

    #[test]
    fn create_dir_all_is_idempotent() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/x/y/z")).unwrap();
        fs.create_dir_all(&p("/x/y")).unwrap();
        fs.create_dir_all(&p("/x/y/z/w")).unwrap();
        assert!(fs.metadata(&p("/x/y/z/w")).unwrap().is_dir);
        fs.write(&p("/x/file"), b"x").unwrap();
        let err = fs.create_dir_all(&p("/x/file/sub")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotADirectory);
    }

    #[test]
    fn missing_paths_error() {
        let fs = FaultFs::new();
        assert_eq!(
            fs.read(&p("/nope")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.write(&p("/missing/child"), b"x").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.sync_file(&p("/nope")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.sync_dir(&p("/nope")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.metadata(&p("/nope")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.rename(&p("/nope"), &p("/x")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.remove_file(&p("/nope")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.read_dir(&p("/nope")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        fs.create_dir_all(&p("/d")).unwrap();
        assert_eq!(
            fs.read(&p("/d")).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        fs.write(&p("/f"), b"x").unwrap();
        assert_eq!(
            fs.read_dir(&p("/f")).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        fs.write(&p("/f"), b"x").unwrap();
        fs.create_dir_all(&p("/d/e")).unwrap();
        assert_eq!(
            fs.remove_file(&p("/d")).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        assert_eq!(
            fs.truncate(&p("/d"), 0).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        assert_eq!(
            fs.sync_file(&p("/d")).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
        assert_eq!(
            fs.sync_dir(&p("/f")).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            fs.truncate(&p("/missing"), 0).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        fs.write(&p("/real"), b"x").unwrap();
        assert_eq!(
            fs.create_dir_all(&p("/real/sub")).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        fs.append(&p("/real"), b"y").unwrap();
        assert_eq!(fs.read(&p("/real")).unwrap(), b"xy");
        fs.create_dir_all(&p("/dir")).unwrap();
        fs.create_dir_all(&p("/dir")).unwrap();
        fs.write(&p("/plain"), b"x").unwrap();
        assert_eq!(
            fs.rename(&p("/plain"), &p("/dir")).unwrap_err().kind(),
            io::ErrorKind::IsADirectory
        );
    }

    #[test]
    fn rejects_parent_traversal() {
        let fs = FaultFs::new();
        assert_eq!(
            fs.write(&p("/a/../b"), b"x").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn rename_moves_and_replaces() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/a")).unwrap();
        fs.create_dir_all(&p("/b")).unwrap();
        fs.write(&p("/a/one"), b"1").unwrap();
        fs.write(&p("/b/two"), b"2").unwrap();
        fs.rename(&p("/a/one"), &p("/b/two")).unwrap();
        assert!(!fs.exists(&p("/a/one")));
        assert_eq!(fs.read(&p("/b/two")).unwrap(), b"1");
        fs.write(&p("/a/three"), b"3").unwrap();
        fs.rename(&p("/a/three"), &p("/a/three")).unwrap();
        assert_eq!(fs.read(&p("/a/three")).unwrap(), b"3");
        fs.create_dir_all(&p("/a/sub/keep")).unwrap();
        assert_eq!(
            fs.rename(&p("/a/sub"), &p("/a/three")).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            fs.rename(&p("/a/three"), &p("/no/target"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        fs.create_dir_all(&p("/a/full")).unwrap();
        fs.create_dir_all(&p("/a/full/inner")).unwrap();
        fs.write(&p("/a/full/inner/f"), b"x").unwrap();
        fs.create_dir_all(&p("/b/other")).unwrap();
        fs.rename(&p("/a/full"), &p("/b/other")).unwrap();
        assert_eq!(fs.read(&p("/b/other/inner/f")).unwrap(), b"x");
        fs.create_dir_all(&p("/b/full2")).unwrap();
        fs.write(&p("/b/full2/child"), b"x").unwrap();
        assert_eq!(
            fs.rename(&p("/b/other"), &p("/b/full2"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::DirectoryNotEmpty
        );
    }

    #[test]
    fn crash_keeps_a_dir_entry_but_loses_unsynced_content() {
        let fs = fs_with_dir(&p("/w"));
        durable_dir(&fs, &p("/w"));
        fs.write(&p("/w/f"), b"unsynced").unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.crash();
        assert!(fs.exists(&p("/w/f")));
        assert_eq!(fs.read(&p("/w/f")).unwrap(), b"");
    }

    fn file_with_durable_prefix() -> (FaultFs, PathBuf) {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/w")).unwrap();
        fs.write(&p("/w/f"), b"abc").unwrap();
        fs.sync_file(&p("/w/f")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        durable_dir(&fs, &p("/w"));
        (fs, p("/w/f"))
    }

    #[test]
    fn crash_tail_modes() {
        let (fs, path) = file_with_durable_prefix();
        fs.append(&path, b"defgh").unwrap();
        fs.set_crash_mode(CrashMode::Prefix);
        fs.set_crash_seed(7);
        fs.crash();
        let prefix = fs.read(&path).unwrap();
        assert!(prefix.starts_with(b"abc"));
        assert!(prefix.len() >= 3 && prefix.len() <= 8, "{prefix:?}");

        let (fs, path) = file_with_durable_prefix();
        fs.append(&path, b"defgh").unwrap();
        fs.set_crash_mode(CrashMode::ZeroFill);
        fs.crash();
        assert_eq!(fs.read(&path).unwrap(), b"abc\0\0\0\0\0");

        let (fs, path) = file_with_durable_prefix();
        fs.append(&path, b"defgh").unwrap();
        fs.set_crash_mode(CrashMode::Garbage);
        fs.set_crash_seed(7);
        fs.crash();
        let garbage = fs.read(&path).unwrap();
        assert_eq!(garbage.len(), 8);
        assert!(garbage.starts_with(b"abc"));
        assert!(garbage[3..].iter().any(|byte| *byte != 0));
    }

    #[test]
    fn crash_tail_applies_to_a_new_but_directory_synced_file() {
        let fs = fs_with_dir(&p("/w"));
        durable_dir(&fs, &p("/w"));
        fs.write(&p("/w/f"), b"12345").unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.set_crash_mode(CrashMode::ZeroFill);
        fs.crash();
        assert_eq!(fs.read(&p("/w/f")).unwrap(), b"\0\0\0\0\0");

        let fs = fs_with_dir(&p("/w"));
        durable_dir(&fs, &p("/w"));
        fs.write(&p("/w/f"), b"12345").unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.set_crash_mode(CrashMode::Prefix);
        fs.set_crash_seed(3);
        fs.crash();
        let prefix = fs.read(&p("/w/f")).unwrap();
        assert!(prefix.len() <= 5);
    }

    #[test]
    fn unsynced_overwrite_is_not_treated_as_an_append() {
        let (fs, path) = file_with_durable_prefix();
        fs.write(&path, b"xyz").unwrap();
        fs.set_crash_mode(CrashMode::Garbage);
        fs.crash();
        assert_eq!(fs.read(&path).unwrap(), b"abc");
    }

    #[test]
    fn crash_tail_is_deterministic_from_the_seed() {
        let run = || {
            let (fs, path) = file_with_durable_prefix();
            fs.append(&path, b"0123456789").unwrap();
            fs.set_crash_mode(CrashMode::Garbage);
            fs.set_crash_seed(42);
            fs.crash();
            fs.read(&path).unwrap()
        };
        assert_eq!(run(), run());

        let seeded = || {
            let (fs, path) = file_with_durable_prefix();
            fs.append(&path, b"0123456789").unwrap();
            fs.set_crash_modes_seeded(11);
            fs.crash();
            fs.read(&path).unwrap()
        };
        assert_eq!(seeded(), seeded());
    }

    #[test]
    fn crash_drops_unsynced_file() {
        let fs = fs_with_dir(&p("/w"));
        durable_dir(&fs, &p("/w"));
        fs.write(&p("/w/f"), b"data").unwrap();
        fs.sync_file(&p("/w/f")).unwrap();
        fs.crash();
        assert!(!fs.exists(&p("/w/f")), "entry was never directory-synced");
    }

    #[test]
    fn crash_keeps_synced_file_and_content() {
        let fs = fs_with_dir(&p("/w"));
        fs.write(&p("/w/f"), b"data").unwrap();
        fs.sync_file(&p("/w/f")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.write(&p("/w/f"), b"newer").unwrap();
        fs.crash();
        assert_eq!(fs.read(&p("/w/f")).unwrap(), b"data");
    }

    #[test]
    fn crash_reverts_unsynced_rename() {
        let fs = fs_with_dir(&p("/w"));
        fs.create_dir_all(&p("/w/sub")).unwrap();
        fs.write(&p("/w/a"), b"bytes").unwrap();
        fs.sync_file(&p("/w/a")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.sync_dir(&p("/w/sub")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.rename(&p("/w/a"), &p("/w/sub/b")).unwrap();
        fs.sync_file(&p("/w/sub/b")).unwrap();
        fs.crash();
        assert!(fs.exists(&p("/w/a")));
        assert!(!fs.exists(&p("/w/sub/b")));
        assert_eq!(fs.read(&p("/w/a")).unwrap(), b"bytes");
    }

    #[test]
    fn crash_keeps_synced_rename() {
        let fs = fs_with_dir(&p("/w"));
        fs.create_dir_all(&p("/w/sub")).unwrap();
        fs.write(&p("/w/a"), b"bytes").unwrap();
        fs.sync_file(&p("/w/a")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.sync_dir(&p("/w/sub")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.rename(&p("/w/a"), &p("/w/sub/b")).unwrap();
        fs.sync_file(&p("/w/sub/b")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.sync_dir(&p("/w/sub")).unwrap();
        fs.crash();
        assert!(!fs.exists(&p("/w/a")));
        assert_eq!(fs.read(&p("/w/sub/b")).unwrap(), b"bytes");
    }

    #[test]
    fn crash_reverts_unsynced_remove() {
        let fs = fs_with_dir(&p("/w"));
        fs.write(&p("/w/f"), b"x").unwrap();
        fs.sync_file(&p("/w/f")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.remove_file(&p("/w/f")).unwrap();
        fs.crash();
        assert_eq!(fs.read(&p("/w/f")).unwrap(), b"x");
    }

    #[test]
    fn crash_drops_unsynced_directory() {
        let fs = fs_with_dir(&p("/w"));
        durable_dir(&fs, &p("/w"));
        fs.create_dir_all(&p("/w/dir")).unwrap();
        fs.crash();
        assert!(!fs.exists(&p("/w/dir")));
    }

    #[test]
    fn crash_keeps_directory_after_parent_sync_only() {
        let fs = fs_with_dir(&p("/w"));
        durable_dir(&fs, &p("/w"));
        fs.create_dir_all(&p("/w/dir")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.crash();
        assert!(fs.metadata(&p("/w/dir")).unwrap().is_dir);
    }

    #[test]
    fn error_at_fails_once() {
        let fs = FaultFs::with_fault(Fault::ErrorAt(2));
        fs.create_dir_all(&p("/w")).unwrap();
        assert_eq!(fs.ops(), 1);
        let err = fs.write(&p("/w/f"), b"x").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(fs.ops(), 2);
        fs.write(&p("/w/f"), b"x").unwrap();
        assert_eq!(fs.read(&p("/w/f")).unwrap(), b"x");
        fs.crash();
        assert!(!fs.exists(&p("/w")) || !fs.exists(&p("/w/f")));
    }

    #[test]
    fn crash_after_powers_off_until_crash() {
        let fs = FaultFs::with_fault(Fault::CrashAfter(1));
        fs.create_dir_all(&p("/w")).unwrap();
        assert_eq!(fs.ops(), 1);
        let err = fs.write(&p("/w/f"), b"x").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(fs.read(&p("/w")).unwrap_err().kind(), io::ErrorKind::Other);
        fs.crash();
        assert_eq!(fs.crashes(), 1);
        assert_eq!(
            fs.read(&p("/w")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        fs.create_dir_all(&p("/w")).unwrap();
        fs.write(&p("/w/f"), b"x").unwrap();
        assert_eq!(fs.read(&p("/w/f")).unwrap(), b"x");
    }

    #[test]
    fn reads_and_metadata_do_not_count_ops() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/w")).unwrap();
        fs.write(&p("/w/f"), b"x").unwrap();
        let ops = fs.ops();
        fs.read(&p("/w/f")).unwrap();
        fs.metadata(&p("/w/f")).unwrap();
        fs.read_dir(&p("/w")).unwrap();
        fs.exists(&p("/w/f"));
        assert_eq!(fs.ops(), ops);
    }

    #[test]
    fn symlinks_and_single_directories() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/w")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.create_dir(&p("/w/d")).unwrap();
        assert!(fs.metadata(&p("/w/d")).unwrap().is_dir);
        assert_eq!(
            fs.create_dir(&p("/w/d")).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        fs.set_mode(&p("/w/d"), 0o700).unwrap();
        fs.sync_dir(&p("/w/d")).unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        assert_eq!(fs.metadata(&p("/w/d")).unwrap().mode, 0o700);
        fs.crash();
        assert_eq!(fs.metadata(&p("/w/d")).unwrap().mode, 0o700);

        fs.symlink(&p("d/target"), &p("/w/link")).unwrap();
        assert_eq!(fs.read_link(&p("/w/link")).unwrap(), p("d/target"));
        let meta = fs.metadata(&p("/w/link")).unwrap();
        assert!(meta.is_symlink && !meta.is_file && !meta.is_dir);
        assert_eq!(meta.len, "d/target".len() as u64);
        assert_eq!(meta.mode, 0o777);
        assert_eq!(
            fs.symlink(&p("x"), &p("/w/link")).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            fs.read(&p("/w/link")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fs.set_mode(&p("/w/link"), 0o644).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fs.sync_file(&p("/w/link")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fs.read_link(&p("/w/d")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fs.remove_dir(&p("/w/link")).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert!(fs.read_dir(&p("/w")).unwrap().contains(&p("/w/link")));
        fs.remove_file(&p("/w/link")).unwrap();
        assert!(!fs.exists(&p("/w/link")));

        fs.write(&p("/w/d/file"), b"x").unwrap();
        assert_eq!(
            fs.remove_dir(&p("/w/d")).unwrap_err().kind(),
            io::ErrorKind::DirectoryNotEmpty
        );
        assert_eq!(
            fs.create_dir(&p("/w/d/file/sub")).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert_eq!(
            fs.create_dir(&p("/w/d/file")).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            fs.symlink(&p("x"), &p("/w/missing/link"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn unsynced_directory_entries_and_modes_are_lost() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/w")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.create_dir(&p("/w/d")).unwrap();
        fs.symlink(&p("target"), &p("/w/l")).unwrap();
        fs.write(&p("/w/f"), b"x").unwrap();
        fs.set_crash_mode(CrashMode::ZeroFill);
        fs.crash();
        assert!(!fs.exists(&p("/w/d")));
        assert!(!fs.exists(&p("/w/l")));
        assert!(!fs.exists(&p("/w/f")));

        // After the parent fsync all entries survive.
        fs.create_dir_all(&p("/w")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.create_dir(&p("/w/d")).unwrap();
        fs.symlink(&p("target"), &p("/w/l")).unwrap();
        fs.write(&p("/w/f"), b"x").unwrap();
        fs.sync_dir(&p("/w")).unwrap();
        fs.set_crash_mode(CrashMode::Garbage);
        fs.crash();
        assert!(fs.metadata(&p("/w/d")).unwrap().is_dir);
        assert!(fs.metadata(&p("/w/l")).unwrap().is_symlink);
        assert!(fs.metadata(&p("/w/f")).unwrap().is_file);

        // An unsynced mode change reverts; an fsynced one survives.
        fs.set_mode(&p("/w/f"), 0o600).unwrap();
        fs.crash();
        assert_eq!(fs.metadata(&p("/w/f")).unwrap().mode, 0o644);
        fs.set_mode(&p("/w/f"), 0o640).unwrap();
        fs.sync_file(&p("/w/f")).unwrap();
        fs.set_mode(&p("/w/f"), 0o755).unwrap();
        fs.crash();
        assert_eq!(fs.metadata(&p("/w/f")).unwrap().mode, 0o640);
    }

    #[test]
    fn rename_moves_symlinks_durably() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/w/src")).unwrap();
        fs.create_dir_all(&p("/w/dst")).unwrap();
        durable_dir(&fs, &p("/w"));
        fs.symlink(&p("target"), &p("/w/src/link")).unwrap();
        fs.sync_dir(&p("/w/src")).unwrap();
        fs.sync_dir(&p("/w/dst")).unwrap();
        fs.rename(&p("/w/src/link"), &p("/w/dst/link")).unwrap();
        fs.sync_dir(&p("/w/src")).unwrap();
        fs.sync_dir(&p("/w/dst")).unwrap();
        fs.crash();
        assert!(!fs.exists(&p("/w/src/link")));
        assert_eq!(fs.read_link(&p("/w/dst/link")).unwrap(), p("target"));
    }

    #[test]
    fn real_fs_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let fs = RealFs::new();
        let dir = tmp.path().join("store");
        fs.create_dir_all(&dir.join("nested")).unwrap();
        fs.write(&dir.join("a"), b"1").unwrap();
        fs.append(&dir.join("a"), b"2").unwrap();
        assert_eq!(fs.read(&dir.join("a")).unwrap(), b"12");
        fs.truncate(&dir.join("a"), 1).unwrap();
        assert_eq!(fs.read(&dir.join("a")).unwrap(), b"1");
        fs.set_mode(&dir.join("a"), 0o600).unwrap();

        #[cfg(unix)]
        {
            assert_eq!(fs.metadata(&dir.join("a")).unwrap().mode, 0o600);
            fs.rename(&dir.join("a"), &dir.join("nested/b")).unwrap();
            assert!(!fs.exists(&dir.join("a")));
            fs.sync_file(&dir.join("nested/b")).unwrap();
            fs.sync_dir(&dir.join("nested")).unwrap();
            fs.sync_dir(&dir).unwrap();
            assert_eq!(fs.metadata(&dir.join("nested/b")).unwrap().len, 1);
            let entries = fs.read_dir(&dir.join("nested")).unwrap();
            assert_eq!(entries, vec![dir.join("nested/b")]);

            fs.create_dir(&dir.join("empty")).unwrap();
            assert!(fs.metadata(&dir.join("empty")).unwrap().is_dir);
            fs.remove_dir(&dir.join("empty")).unwrap();
            assert!(!fs.exists(&dir.join("empty")));

            fs.symlink(&dir.join("nested/b"), &dir.join("link"))
                .unwrap();
            assert_eq!(
                fs.read_link(&dir.join("link")).unwrap(),
                dir.join("nested/b")
            );
            let meta = fs.metadata(&dir.join("link")).unwrap();
            assert!(meta.is_symlink && !meta.is_file && !meta.is_dir);
            assert_eq!(
                fs.set_mode(&dir.join("link"), 0o600).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                fs.sync_file(&dir.join("link")).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            fs.remove_file(&dir.join("link")).unwrap();
            fs.remove_file(&dir.join("nested/b")).unwrap();
            assert!(!fs.exists(&dir.join("nested/b")));
        }

        #[cfg(windows)]
        {
            assert_eq!(
                fs.metadata(&dir.join("a")).unwrap().mode,
                DEFAULT_FILE_MODE
            );
            assert_eq!(
                fs.sync_dir(&dir).unwrap_err().kind(),
                io::ErrorKind::Unsupported
            );
            fs.sync_file(&dir.join("a")).unwrap();
            publish_file(&fs, &dir.join("a"), &dir.join("nested/b"), PublishMode::ReplaceOwned)
                .unwrap();
            assert!(!fs.exists(&dir.join("a")));
            assert_eq!(fs.metadata(&dir.join("nested/b")).unwrap().len, 1);
            let entries = fs.read_dir(&dir.join("nested")).unwrap();
            assert_eq!(entries, vec![dir.join("nested/b")]);

            fs.create_dir_durable(&dir.join("empty")).unwrap();
            assert!(fs.metadata(&dir.join("empty")).unwrap().is_dir);
            fs.remove_dir_durable(&dir.join("empty")).unwrap();
            assert!(!fs.exists(&dir.join("empty")));

            assert_eq!(
                fs.symlink(&dir.join("nested/b"), &dir.join("link"))
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::Unsupported
            );
            fs.remove_file_durable(&dir.join("nested/b")).unwrap();
            assert!(!fs.exists(&dir.join("nested/b")));
        }
    }
}
