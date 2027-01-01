//! Inode identity and node bookkeeping for the Tier F backend.
//!
//! FUSE node ids are mapped to backing `(st_dev, st_ino)` pairs so inode
//! identity is preserved across lookups, renames and hard links. Records
//! persist for the lifetime of the mount (bounded by repo size); `forget`
//! only drops the kernel-side reference count, never the record, so a
//! re-lookup reuses the same node id and projection state (no churn).

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use sheaf_core::blob::{hash_bytes, BlobHash};

/// Backing inode identity: `(st_dev, st_ino)`.
pub type InoKey = (u64, u64);

/// File kind, derived from `st_mode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NodeKind {
    Regular,
    Directory,
    Symlink,
    Fifo,
    CharDevice,
    BlockDevice,
    Socket,
}

impl NodeKind {
    pub fn from_mode(mode: u32) -> NodeKind {
        match mode & libc::S_IFMT as u32 {
            x if x == libc::S_IFDIR as u32 => NodeKind::Directory,
            x if x == libc::S_IFLNK as u32 => NodeKind::Symlink,
            x if x == libc::S_IFREG as u32 => NodeKind::Regular,
            x if x == libc::S_IFIFO as u32 => NodeKind::Fifo,
            x if x == libc::S_IFCHR as u32 => NodeKind::CharDevice,
            x if x == libc::S_IFBLK as u32 => NodeKind::BlockDevice,
            x if x == libc::S_IFSOCK as u32 => NodeKind::Socket,
            _ => NodeKind::Regular,
        }
    }

    pub fn is_content(self) -> bool {
        matches!(self, NodeKind::Regular | NodeKind::Symlink)
    }
}

/// Last observed stat of a backing inode, used for change detection by
/// reconciliation (design §4.2: stat reconciliation of the backing tree).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observed {
    pub key: InoKey,
    pub size: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub mode: u32,
    pub kind: NodeKind,
}

impl Observed {
    pub fn from_stat(st: &libc::stat) -> Self {
        Self {
            key: (st.st_dev as u64, st.st_ino),
            size: st.st_size as u64,
            mtime_ns: st.st_mtime as i64 * 1_000_000_000 + st.st_mtime_nsec,
            ctime_ns: st.st_ctime as i64 * 1_000_000_000 + st.st_ctime_nsec,
            mode: st.st_mode,
            kind: NodeKind::from_mode(st.st_mode),
        }
    }

    /// Cheap change detection; a hit still requires a content hash compare
    /// before any event is emitted (a `touch` must not produce a Sheet).
    pub fn maybe_changed(&self, other: &Observed) -> bool {
        self != other
    }
}

/// Content projection: what the last accepted capture observed. Hash-based
/// so projections cost O(1) memory per inode instead of a full byte copy;
/// the event itself carries the exact image bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    /// Typed crypto identity of the observed image (`sheaf_core::blob::
    /// hash_bytes`): equal hashes are durable image equality.
    pub hash: BlobHash,
    pub size: u64,
    pub mode: u32,
    pub kind: NodeKind,
}

/// Per-inode record.
#[derive(Debug)]
pub struct InodeRec {
    pub nodeid: u64,
    pub key: InoKey,
    /// Repo-relative primary path; `None` once the inode is pathless
    /// (unlinked or overwritten) but possibly still alive via handles.
    pub primary_path: Option<PathBuf>,
    /// Additional names for the same inode (hard links).
    pub extra_paths: Vec<PathBuf>,
    /// Kernel-side lookup references (bookkeeping only).
    pub nlookup: u64,
    pub observed: Option<Observed>,
    /// Content projection (files and symlinks only; boxed so directories and
    /// ignored inodes don't pay the inline size).
    pub projection: Option<Box<Projection>>,
    pub kind: NodeKind,
    /// `st_mode` as last observed.
    pub mode: u32,
    /// Monotonic local write generation incremented on through-the-mount
    /// mutations so an in-flight capture acknowledgment cannot clear a newer
    /// dirty state.
    pub write_gen: u32,
    /// Open write-capable handles (open file descriptions, not fds).
    pub writable_handles: usize,
    /// Backing content (or mode) may differ from the projection.
    pub dirty: bool,
    /// A daemon materialization write (§4.7) landed; resync the projection
    /// at the next trigger without emitting (planner already knows).
    pub daemon_pending: bool,
    /// Created through the mount since mount start: first saves are
    /// settle-delayed so temp-swap renames can correlate them to `dst`.
    pub new_since_mount: bool,
    /// Path removed through this backend (unlink/rmdir/overwrite).
    pub unlinked: bool,
    /// Attribution of the last through-the-mount writer (boxed to keep
    /// `InodeRec` compact).
    pub last_writer: Option<Box<super::provenance::Attribution>>,
    pub last_capture: Option<std::time::Instant>,
    /// Verified-clean content snapshot: when an inode's bytes were hashed and
    /// proved equal to a committed projection at this exact `Observed` stat,
    /// subsequent `O_RDONLY` opens with matching `fstat` can safely use
    /// `FOPEN_KEEP_CACHE` without re-hashing while preserving §4.6 read proof.
    pub verified_clean: Option<Box<(Observed, super::CommittedProjection)>>,
}

impl InodeRec {
    pub fn new(nodeid: u64, key: InoKey, kind: NodeKind, mode: u32) -> Self {
        Self {
            nodeid,
            key,
            primary_path: None,
            extra_paths: Vec::new(),
            nlookup: 0,
            observed: None,
            projection: None,
            kind,
            mode,
            write_gen: 0,
            writable_handles: 0,
            dirty: false,
            daemon_pending: false,
            new_since_mount: false,
            unlinked: false,
            last_writer: None,
            last_capture: None,
            verified_clean: None,
        }
    }

    pub fn has_live_handles(&self, handles: &HashMap<u64, super::handles::HandleRec>) -> bool {
        handles.values().any(|h| h.nodeid == self.nodeid)
    }
}

#[cfg(test)]
mod size_tests {
    use super::InodeRec;

    #[test]
    fn inode_rec_stays_compact() {
        assert!(
            std::mem::size_of::<InodeRec>() <= 192,
            "InodeRec grew unexpectedly: {} bytes",
            std::mem::size_of::<InodeRec>()
        );
    }
}

/// Attribute result decoupled from `fuser::FileAttr` so the logic layer and
/// tests do not depend on fuser types.
#[derive(Clone, Debug)]
pub struct FuseAttr {
    pub ino: u64,
    pub size: u64,
    pub blocks: u64,
    pub atime: SystemTime,
    pub mtime: SystemTime,
    pub ctime: SystemTime,
    pub kind: NodeKind,
    pub perm: u16,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub rdev: u32,
    pub blksize: u32,
}
impl FuseAttr {
    pub fn from_stat(nodeid: u64, st: &libc::stat) -> Self {
        Self {
            ino: nodeid,
            size: st.st_size as u64,
            blocks: st.st_blocks as u64,
            atime: timespec_to_system(st.st_atime, st.st_atime_nsec),
            mtime: timespec_to_system(st.st_mtime, st.st_mtime_nsec),
            ctime: timespec_to_system(st.st_ctime, st.st_ctime_nsec),
            kind: NodeKind::from_mode(st.st_mode),
            perm: st.st_mode as u16,
            nlink: st.st_nlink as u32,
            uid: st.st_uid,
            gid: st.st_gid,
            rdev: st.st_rdev as u32,
            blksize: st.st_blksize as u32,
        }
    }
}

fn timespec_to_system(sec: i64, nsec: i64) -> SystemTime {
    if sec < 0 {
        // Pre-epoch timestamps clamp honestly rather than wrapping.
        UNIX_EPOCH
    } else {
        UNIX_EPOCH
            + std::time::Duration::from_secs(sec as u64)
            + std::time::Duration::from_nanos(nsec as u64)
    }
}

/// `setattr` request, decoupled from fuser's `TimeOrNow`.
#[derive(Clone, Debug, Default)]
pub struct SetattrRequest {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: Option<TimespecRequest>,
    pub mtime: Option<TimespecRequest>,
    /// Open file handle the kernel attributes the request to (pathless
    /// inodes are addressed through it).
    pub fh: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
pub enum TimespecRequest {
    Now,
    Specific(SystemTime),
}

impl TimespecRequest {
    pub fn to_libc(self) -> libc::timespec {
        match self {
            TimespecRequest::Now => libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_NOW,
            },
            TimespecRequest::Specific(t) => {
                let dur = t.duration_since(UNIX_EPOCH).unwrap_or_default();
                libc::timespec {
                    tv_sec: dur.as_secs() as libc::time_t,
                    tv_nsec: dur.subsec_nanos() as libc::c_long,
                }
            }
        }
    }
}

/// Streaming directory handle for `opendir`/`readdir`/`readdirplus`.
///
/// With `FOPEN_CACHE_DIR`, warm directory reads are served from kernel cache
/// without calling `readdir`/`readdirplus`; deferring `openat` + `getdents64`
/// until the first `readdir`/`readdirplus` avoids syscalls on cached
/// `opendir`+`releasedir` pairs. Once read, entries are streamed incrementally
/// via `getdents64` (4 KiB initial chunk, 32 KiB thereafter) using kernel
/// `d_off` cookies so early-exit callers (`git status`) do O(batch) work.
#[derive(Debug)]
pub struct DirSnapshot {
    pub nodeid: u64,
    pub path: PathBuf,
    pub is_root: bool,
    /// Backing directory fd held open once `readdir`/`readdirplus` runs.
    pub dir_fd: Option<Arc<OwnedFd>>,
    /// Backing device id (`st_dev`) of `dir_fd`.
    pub dev: u64,
    /// Cached parent FUSE nodeid (for `..` in `readdir`).
    pub parent_ino: Option<u64>,
    /// Unconsumed raw entries buffered from the last `getdents64` chunk.
    pub buf: Vec<super::backing::RawDirent>,
    /// Index of next unconsumed entry in `buf`.
    pub buf_idx: usize,
    /// Kernel `d_off` expected by the next sequential `readdir`/`readdirplus`.
    pub expected_off: i64,
    /// Raw scratch buffer reused across `chunks_read >= 1` `getdents64` calls
    /// (avoids allocating/zeroing 32 KiB per chunk on large directories).
    pub raw_buf: Vec<u8>,
    /// Number of `getdents64` chunks fetched so far.
    pub chunks_read: u32,
    /// True once `getdents64` returned 0 (EOF).
    pub eof: bool,
}

/// Result of `opendir` registration.
#[derive(Debug)]
pub struct OpenDirOut {
    pub fh: u64,
}

/// Result of `open`.
#[derive(Clone, Debug)]
pub struct OpenOut {
    pub fh: u64,
    pub nodeid: u64,
    /// FUSE `FOPEN_*` flags returned to the kernel.
    pub open_flags: u32,
}

/// Result of `create`.
#[derive(Clone, Debug)]
pub struct CreateOut {
    pub nodeid: u64,
    pub fh: u64,
    pub attr: FuseAttr,
}

/// One directory entry for a `readdir` reply.
#[derive(Clone, Debug)]
pub struct DirEntryOut {
    pub ino: u64,
    pub offset: i64,
    pub kind: NodeKind,
    pub name: std::ffi::OsString,
}

/// `statfs` result.
#[derive(Clone, Copy, Debug)]
pub struct StatfsOut {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
    pub frsize: u32,
}

/// xattr reply shape (size query vs. value fetch).
#[derive(Clone, Debug)]
pub enum XattrOut {
    Size(u32),
    Data(Vec<u8>),
}

/// Typed content identity of an image (§4.6 proof): blake3 via
/// `sheaf_core::blob::hash_bytes` — equal hashes are durable image
/// equality, unlike the old 64-bit hasher digest.
pub fn hash_image(bytes: &[u8]) -> BlobHash {
    hash_bytes(bytes)
}