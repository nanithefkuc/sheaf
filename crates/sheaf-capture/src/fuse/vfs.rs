//! The FUSE filesystem surface for the Tier F backend.
//!
//! `FuseVfs` carries the whole ordinary filesystem surface (lookup,
//! getattr, readdir, read, write, create, open, release, fsync, flush,
//! setattr, mkdir, rmdir, unlink, rename, symlink, readlink, link, …) —
//! no silent no-ops; unimplemented operations answer with explicit errors.
//! Every backing operation runs relative to the dirfd retained before the
//! mount; exact kernel errnos are propagated.
//!
//! The logic layer is fuser-type-free so save-cycle tests can drive it
//! directly; the `fuser::Filesystem` impl at the bottom is a thin reply
//! adapter.

use std::collections::HashMap;
use std::ffi::{CStr, CString, OsStr, OsString};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use fuser::{
    Filesystem, KernelConfig, Notifier, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, ReplyXattr,
    Request, TimeOrNow,
};
use tracing::{debug, warn};

use crate::{CaptureEvent, CaptureMeta, CaptureOptions, CaptureSink, Provenance};
use super::CommittedProjection;

use super::backing::Backing;
use super::handles::HandleRec;
use super::inodes::{
    CreateOut, DirEntryOut, DirSnapshot, FuseAttr, NodeKind, Observed, OpenDirOut, OpenOut,
    SetattrRequest, StatfsOut, TimespecRequest, XattrOut, hash_image,
};
use super::provenance::Attribution;
use super::save::{
    CaptureBoundary, EpisodeTable, FastCleanState, FastInodeTable, FuseState, PathMaskTable,
    PendingObs, ShardedAttrCache,
};
use super::reconcile::state_lock;

/// Kernel entry/attr cache TTL. Stale windows are bounded by this and by
/// explicit invalidation (§4.2: kernel caching with explicit invalidation,
/// never the writeback cache).
pub(crate) const ENTRY_TTL: Duration = Duration::from_secs(5);
/// Negative dentry cache TTL for `ENOENT` lookups (automatically invalidated
/// by the kernel on creates/renames in the parent directory).
pub(crate) const NEG_ENTRY_TTL: Duration = Duration::from_secs(1);
/// Linux FUSE ABI 7.31+ open flag: skip synchronous `FUSE_FLUSH` on close
/// for read-only handles (`flush` is never a capture boundary in Sheaf).
pub(crate) const FOPEN_NOFLUSH: u32 = 1 << 5;
/// Maximum entries collected per `readdir` / `readdirplus` batch so large
/// directories stay O(N) instead of O(N^2) across paginated kernel calls.
const READDIR_BATCH: usize = 256;
pub(crate) const READDIRPLUS_BATCH: usize = 128;
/// High bit tagging stateless warm read-only handles (`RO_FH_BIT | nodeid`):
/// zero `FuseState` locks, zero `HashMap` insert/remove, zero heap allocations
/// on warm `open(O_RDONLY)` and `release`.
const RO_FH_BIT: u64 = 1u64 << 63;
/// Secondary tag for cold verified-clean `O_RDONLY` handles carrying an
/// already-opened backing fd so `open`+`read`+`release` on cold cache run
/// completely off `Mutex<FuseState>` and flip `page_cached` on first read.
const COLD_RO_FH_BIT: u64 = 1u64 << 62;
const RO_SHARDS: usize = 16;

fn errno_of(e: &io::Error) -> libc::c_int {
    e.raw_os_error().unwrap_or(libc::EIO)
}

fn err(errno: libc::c_int) -> io::Error {
    io::Error::from_raw_os_error(errno)
}

fn meta_of(attribution: &Attribution, provenance: Provenance) -> CaptureMeta {
    CaptureMeta {
        actor: attribution.actor.clone(),
        session: attribution.session.clone(),
        read_base: None,
        op_group: None,
        provenance,
    }
}

enum ColdRoHandle {
    /// Already verified-clean (or confirmed untracked) at open time.
    Direct {
        fd: OwnedFd,
        page_cached: Arc<AtomicBool>,
    },
    /// Clean regular file opened before background import verified it.
    /// First `OP_READ` hashes the exact bytes served, checks committed
    /// projection + episode override, records the episode, and promotes
    /// `FastInode` to `Verified` — completely off `Mutex<FuseState>`.
    VerifyOnRead {
        fd: OwnedFd,
        nodeid: u64,
        path: Arc<Path>,
        expected_gen: u64,
        expected_stat: libc::stat,
        committed: Arc<CommittedProjection>,
        revision: u64,
        pid: u32,
        page_cached: Arc<AtomicBool>,
        verified_once: AtomicBool,
    },
}

impl ColdRoHandle {
    fn fd(&self) -> &OwnedFd {
        match self {
            ColdRoHandle::Direct { fd, .. } | ColdRoHandle::VerifyOnRead { fd, .. } => fd,
        }
    }
}

struct RoSlabShard {
    slots: Vec<(u32, Option<Arc<ColdRoHandle>>)>,
    free: Vec<u32>,
}

impl RoSlabShard {
    fn new() -> Self {
        Self {
            slots: Vec::with_capacity(8),
            free: Vec::with_capacity(8),
        }
    }
}

/// 16-way sharded flat slab table for cold `O_RDONLY` handles (O(1) array
/// indexing with zero HashMap hashing and zero global atomic shard counter;
/// warm handles use stateless `RO_FH_BIT | nodeid` with zero map/slab ops).
///
/// Handle encoding: `COLD_RO_FH_BIT | (shard << 48) | (gen24 << 24) | slot24`.
struct ShardedRoHandles {
    shards: [Mutex<RoSlabShard>; RO_SHARDS],
}

impl ShardedRoHandles {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(RoSlabShard::new())),
        }
    }

    fn insert(&self, nodeid: u64, h: ColdRoHandle) -> u64 {
        let shard_idx = (nodeid as usize) & (RO_SHARDS - 1);
        let mut guard = self.shards[shard_idx]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (slot, gen_val) = if let Some(slot) = guard.free.pop() {
            let entry = &mut guard.slots[slot as usize];
            entry.0 = entry.0.wrapping_add(1) & 0x00FF_FFFF;
            entry.1 = Some(Arc::new(h));
            (slot, entry.0)
        } else {
            let slot = guard.slots.len() as u32;
            debug_assert!(slot < (1 << 24));
            guard.slots.push((1, Some(Arc::new(h))));
            (slot, 1)
        };
        COLD_RO_FH_BIT
            | ((shard_idx as u64) << 48)
            | (((gen_val as u64) & 0x00FF_FFFF) << 24)
            | ((slot as u64) & 0x00FF_FFFF)
    }

    #[inline]
    fn decode(fh: u64) -> (usize, u32, usize) {
        let shard = ((fh >> 48) & 0x0F) as usize;
        let gen_val = ((fh >> 24) & 0x00FF_FFFF) as u32;
        let slot = (fh & 0x00FF_FFFF) as usize;
        (shard, gen_val, slot)
    }

    fn remove(&self, fh: u64) -> Option<Arc<ColdRoHandle>> {
        let (shard_idx, gen_val, slot) = Self::decode(fh);
        let mut guard = self.shards[shard_idx]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.slots.get_mut(slot)?;
        if entry.0 != gen_val {
            return None;
        }
        let taken = entry.1.take()?;
        guard.free.push(slot as u32);
        Some(taken)
    }

    fn get(&self, fh: u64) -> io::Result<Arc<ColdRoHandle>> {
        let (shard_idx, gen_val, slot) = Self::decode(fh);
        let guard = self.shards[shard_idx]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.slots.get(slot).ok_or_else(|| err(libc::EINVAL))?;
        if entry.0 != gen_val {
            return Err(err(libc::EINVAL));
        }
        entry.1.clone().ok_or_else(|| err(libc::EINVAL))
    }

    fn get_dup_fd(&self, fh: u64) -> io::Result<Arc<OwnedFd>> {
        let h = self.get(fh)?;
        let dup = unsafe { libc::fcntl(h.fd().as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
        if dup < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Arc::new(unsafe { OwnedFd::from_raw_fd(dup) }))
    }
}

/// One entry produced by streaming [`FuseVfs::readdirplus_batch`].
pub(crate) enum ReaddirPlusItem {
    Dot {
        name: OsString,
        off: i64,
    },
    Entry {
        nodeid: u64,
        name: OsString,
        off: i64,
        stat: libc::stat,
    },
}

fn is_single_component_name(name: &OsStr) -> bool {
    let b = name.as_bytes();
    !b.is_empty() && !b.contains(&b'/') && b != b"." && b != b".."
}

#[derive(Default)]
struct FuseMetrics {
    lookup: AtomicU64,
    getattr: AtomicU64,
    opendir: AtomicU64,
    readdirplus: AtomicU64,
    open_lazy_hit: AtomicU64,
    open_full: AtomicU64,
    read_verify: AtomicU64,
    read_direct: AtomicU64,
    release_lazy: AtomicU64,
    release_full: AtomicU64,
}

impl FuseMetrics {
    fn log_if_enabled(&self, enabled: bool) {
        if enabled {
            eprintln!(
                "FUSE_STATS lookup={} getattr={} opendir={} readdirplus={} open_lazy={} open_full={} read_verify={} read_direct={} release_lazy={} release_full={}",
                self.lookup.load(Ordering::Relaxed),
                self.getattr.load(Ordering::Relaxed),
                self.opendir.load(Ordering::Relaxed),
                self.readdirplus.load(Ordering::Relaxed),
                self.open_lazy_hit.load(Ordering::Relaxed),
                self.open_full.load(Ordering::Relaxed),
                self.read_verify.load(Ordering::Relaxed),
                self.read_direct.load(Ordering::Relaxed),
                self.release_lazy.load(Ordering::Relaxed),
                self.release_full.load(Ordering::Relaxed),
            );
        }
    }
}

/// The Tier F filesystem. Thread-safe across parallel `/dev/fuse` readers.
pub struct FuseVfs {
    pub state: Arc<Mutex<FuseState>>,
    backing: Arc<Backing>,
    fast_inodes: Arc<FastInodeTable>,
    fast_dirs: Arc<RwLock<HashMap<u64, (PathBuf, Arc<OwnedFd>)>>>,
    path_masks: Arc<PathMaskTable>,
    episodes: Arc<EpisodeTable>,
    dir_snaps: Arc<RwLock<HashMap<u64, Arc<Mutex<DirSnapshot>>>>>,
    next_dir_fh: AtomicU64,
    max_text_bytes: u64,
    attr_cache: Arc<ShardedAttrCache>,
    cold_ro_handles: ShardedRoHandles,
    metrics_enabled: bool,
    metrics: Arc<FuseMetrics>,
}

impl FuseVfs {
    /// Build the backend state: opens the backing dirfd (before any mount)
    /// and records the root inode.
    pub fn new(
        root: &Path,
        options: CaptureOptions,
        sink: Box<dyn CaptureSink>,
    ) -> io::Result<Self> {
        let max_text_bytes = options.max_text_bytes;
        let st = FuseState::new(root, options, sink)?;
        let backing = st.backing.clone();
        let fast_inodes = st.fast_inodes.clone();
        let fast_dirs = st.fast_dirs.clone();
        let path_masks = st.path_masks.clone();
        let episodes = st.episodes.clone();
        let dir_snaps = st.dir_snaps.clone();
        let attr_cache = st.attr_cache.clone();
        let metrics_enabled = std::env::var_os("SHEAF_FUSE_STATS").is_some();
        Ok(Self {
            state: Arc::new(Mutex::new(st)),
            backing,
            fast_inodes,
            fast_dirs,
            path_masks,
            episodes,
            dir_snaps,
            next_dir_fh: AtomicU64::new(1),
            max_text_bytes,
            attr_cache,
            cold_ro_handles: ShardedRoHandles::new(),
            metrics_enabled,
            metrics: Arc::new(FuseMetrics::default()),
        })
    }

    pub(crate) fn on_destroy(&self) {
        self.metrics.log_if_enabled(self.metrics_enabled);
        debug!("fuse filesystem destroyed");
    }

    pub(crate) fn record_readdirplus_metric(&self) {
        if self.metrics_enabled {
            self.metrics.readdirplus.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn attribute_fast(&self, pid: u32) -> Attribution {
        self.attr_cache.attribute(pid)
    }

    /// Ensure an open handle has a materialized backing fd (for lazy read-only
    /// handles whose open validated `FOPEN_KEEP_CACHE` without calling `openat`).
    fn ensure_handle_fd(&self, fh: u64) -> io::Result<Arc<OwnedFd>> {
        if fh & COLD_RO_FH_BIT != 0 {
            return self.cold_ro_handles.get_dup_fd(fh);
        }
        if fh & RO_FH_BIT != 0 {
            let ino = fh & !RO_FH_BIT;
            if let Some(fi) = self.fast_inodes.get(ino) {
                let fd = if let (Some(dfd), Some(cname)) = (
                    fi.parent_dir_fd.as_ref().and_then(|w| w.upgrade()),
                    &fi.c_name,
                ) {
                    Backing::open_in_dir_cstr(&dfd, cname, libc::O_RDONLY | libc::O_CLOEXEC, 0)?
                } else {
                    self.backing
                        .open_file(&fi.path, libc::O_RDONLY | libc::O_CLOEXEC, 0)?
                };
                return Ok(Arc::new(fd));
            }
            let path = state_lock(&self.state).path_of(ino)?;
            return Ok(Arc::new(self.backing.open_file(
                &path,
                libc::O_RDONLY | libc::O_CLOEXEC,
                0,
            )?));
        }
        let (path, oflags) = {
            let st = state_lock(&self.state);
            let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
            if let Some(fd) = &h.fd {
                return Ok(fd.clone());
            }
            let p = st
                .rec_of(h.nodeid)
                .and_then(|r| r.primary_path.clone())
                .ok_or_else(|| err(libc::ENOENT))?;
            let oflags =
                h.flags & !(libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC | libc::O_NOCTTY);
            (p, oflags)
        };
        let fd = Arc::new(self.backing.open_file(&path, oflags, 0)?);
        let mut st = state_lock(&self.state);
        if let Some(h) = st.handles.get_mut(fh) {
            if let Some(existing) = &h.fd {
                return Ok(existing.clone());
            }
            h.fd = Some(fd.clone());
        }
        Ok(fd)
    }

    // ------------------------------------------------------------------
    // Metadata surface
    // ------------------------------------------------------------------

    pub fn lookup(&self, parent: u64, name: &OsStr) -> io::Result<(u64, FuseAttr)> {
        if self.metrics_enabled {
            self.metrics.lookup.fetch_add(1, Ordering::Relaxed);
        }
        // Phase 1: fast shared-read check for root or cached parent dirfd,
        // avoiding `Mutex<FuseState>` completely on `ENOENT` and before stat.
        let mut newly_opened_parent_dfd: Option<Arc<OwnedFd>> = None;
        let (parent_path, parent_dir_fd, is_root) = if parent == 1 {
            (PathBuf::new(), None, true)
        } else if let Some((p, dfd)) = self
            .fast_dirs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&parent)
            .cloned()
        {
            (p, Some(dfd), false)
        } else {
            let (is_root, parent_path, dir_fd) = {
                let st = state_lock(&self.state);
                let is_root = parent == st.root_nodeid;
                let parent_path = st.path_of(parent)?;
                let dir_fd = if is_root {
                    None
                } else {
                    st.cached_dir_fd(parent)
                };
                (is_root, parent_path, dir_fd)
            };
            // On the first lookup inside an uncached directory (e.g. `.git`),
            // open and cache its dirfd so subsequent sibling lookups stay off
            // `Mutex<FuseState>` in Phase 1 and use single-component `fstatat`.
            let dir_fd = if !is_root && dir_fd.is_none() {
                match self.backing.open_file(
                    &parent_path,
                    libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                    0,
                ) {
                    Ok(fd) => {
                        let arc = Arc::new(fd);
                        newly_opened_parent_dfd = Some(Arc::clone(&arc));
                        Some(arc)
                    }
                    Err(_) => None,
                }
            } else {
                dir_fd
            };
            (parent_path, dir_fd, is_root)
        };

        // Phase 2 (unlocked): fast single-component `fstatat` when we have the
        // parent's dirfd (root or cached subdir), falling back to full relative
        // path stat otherwise. ENOENT returns immediately with no second lock.
        let stat_res = if is_single_component_name(name) {
            if is_root {
                Backing::stat_in_dir(self.backing.dirfd(), name)
            } else if let Some(ref dfd) = parent_dir_fd {
                Backing::stat_in_dir(dfd, name)
            } else {
                let path = FuseState::join_name(&parent_path, name);
                self.backing.stat(&path, true)
            }
        } else {
            let path = FuseState::join_name(&parent_path, name);
            self.backing.stat(&path, true)
        };

        let stat = match stat_res {
            Ok(s) => s,
            Err(e) => {
                if let Some(dfd) = newly_opened_parent_dfd {
                    state_lock(&self.state).cache_dir_fd(parent, parent_path, dfd);
                }
                return Err(e);
            }
        };

        // Phase 3 (brief lock): upsert inode bookkeeping and populate
        // `FastInodeTable` (`ColdUnverified`) for clean regular files so an
        // immediate `open(O_RDONLY)` hits the lock-free fast path.
        let key = (stat.st_dev as u64, stat.st_ino);
        let kind = NodeKind::from_mode(stat.st_mode);
        let mut st = state_lock(&self.state);
        if let Some(dfd) = newly_opened_parent_dfd {
            st.cache_dir_fd(parent, parent_path.clone(), dfd);
        }
        let nodeid = st.alloc_nodeid(key, kind, stat.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.nlookup = rec.nlookup.saturating_add(1);
            rec.observed = Some(Observed::from_stat(&stat));
            rec.mode = stat.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(FuseState::join_name(&parent_path, name));
            }
        }
        if kind == NodeKind::Regular {
            let weak_parent = parent_dir_fd.as_ref().map(Arc::downgrade);
            st.register_fast_cold_if_clean(nodeid, weak_parent.as_ref());
        }
        Ok((nodeid, FuseAttr::from_stat(nodeid, &stat)))
    }

    pub fn getattr(&self, ino: u64, fh: Option<u64>) -> io::Result<FuseAttr> {
        if self.metrics_enabled {
            self.metrics.getattr.fetch_add(1, Ordering::Relaxed);
        }
        enum Target {
            Cold(Arc<ColdRoHandle>),
            Fd(Arc<OwnedFd>),
            FastDir(Arc<OwnedFd>, Arc<CStr>),
            Path(PathBuf),
        }
        let target = if let Some(fh) = fh {
            if fh & COLD_RO_FH_BIT != 0 {
                Target::Cold(self.cold_ro_handles.get(fh)?)
            } else if fh & RO_FH_BIT != 0 {
                let id = fh & !RO_FH_BIT;
                if let Some(fi) = self.fast_inodes.get(id) {
                    if let (Some(dfd), Some(cname)) = (
                        fi.parent_dir_fd.as_ref().and_then(|w| w.upgrade()),
                        fi.c_name,
                    ) {
                        Target::FastDir(dfd, cname)
                    } else {
                        Target::Path(fi.path.to_path_buf())
                    }
                } else {
                    Target::Path(state_lock(&self.state).path_of(id)?)
                }
            } else {
                let st = state_lock(&self.state);
                let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                if let Some(fd) = &h.fd {
                    Target::Fd(fd.clone())
                } else {
                    let p = st
                        .rec_of(h.nodeid)
                        .and_then(|r| r.primary_path.clone())
                        .ok_or_else(|| err(libc::ENOENT))?;
                    Target::Path(p)
                }
            }
        } else if ino == 1 {
            Target::Path(PathBuf::new())
        } else if let Some(fi) = self.fast_inodes.get(ino) {
            if let (Some(dfd), Some(cname)) = (
                fi.parent_dir_fd.as_ref().and_then(|w| w.upgrade()),
                fi.c_name,
            ) {
                Target::FastDir(dfd, cname)
            } else {
                Target::Path(fi.path.to_path_buf())
            }
        } else if let Some((p, _)) = self
            .fast_dirs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&ino)
            .cloned()
        {
            Target::Path(p)
        } else {
            let st = state_lock(&self.state);
            let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
            if let Some(path) = &rec.primary_path {
                Target::Path(path.clone())
            } else if let Some(fd) = st.handles.any_fd_on(ino) {
                Target::Fd(fd)
            } else {
                return Err(err(libc::ENOENT));
            }
        };
        let s = match target {
            Target::Cold(h) => {
                let mut s: libc::stat = unsafe { std::mem::zeroed() };
                let rc = unsafe { libc::fstat(h.fd().as_raw_fd(), &mut s) };
                if rc < 0 {
                    return Err(io::Error::last_os_error());
                }
                s
            }
            Target::Fd(fd) => {
                let mut s: libc::stat = unsafe { std::mem::zeroed() };
                let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
                if rc < 0 {
                    return Err(io::Error::last_os_error());
                }
                s
            }
            Target::FastDir(dfd, cname) => Backing::stat_in_dir_cstr(&dfd, &cname)?,
            Target::Path(path) => self.backing.stat(&path, true)?,
        };
        Ok(FuseAttr::from_stat(ino, &s))
    }

    pub fn setattr(&self, ino: u64, req: &SetattrRequest, pid: u32) -> io::Result<FuseAttr> {
        // Materialize fd up-front if setattr targets a lazy handle.
        let fh_fd = match req.fh {
            Some(fh) => Some(self.ensure_handle_fd(fh)?),
            None => None,
        };
        let mut prepared = false;
        let mut st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let kind = rec.kind;
        let path = rec.primary_path.clone();
        let old_mode = rec.mode;

        // Symlink containment: Linux has no lchmod; mode/ownership/size
        // changes on a symlink inode would traverse the link, which may
        // escape the backing tree. Refuse explicitly. Times are applied to
        // the link itself (AT_SYMLINK_NOFOLLOW).
        if kind == NodeKind::Symlink
            && (req.mode.is_some() || req.uid.is_some() || req.gid.is_some() || req.size.is_some())
        {
            return Err(err(libc::EPERM));
        }

        if let Some(mode) = req.mode {
            // Preserve file-type bits; apply permission bits.
            let full = (old_mode & libc::S_IFMT as u32) | (mode & !(libc::S_IFMT as u32));
            match &fh_fd {
                Some(fd) => {
                    let rc = unsafe { libc::fchmod(fd.as_raw_fd(), full) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    st.backing.chmod(p, full, false)?;
                }
            }
            st.mark_mode(ino, full);
        }

        if let Some(size) = req.size {
            match &fh_fd {
                Some(fd) => {
                    let rc = unsafe { libc::ftruncate(fd.as_raw_fd(), size as libc::off_t) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    let fd = st
                        .backing
                        .open_file(p, libc::O_WRONLY | libc::O_CLOEXEC, 0)?;
                    let rc = unsafe { libc::ftruncate(fd.as_raw_fd(), size as libc::off_t) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
            }
            st.mark_truncate(ino, req.fh);
        }

        if req.atime.is_some() || req.mtime.is_some() {
            let atime = req.atime.map(|t| t.to_libc());
            let mtime = req.mtime.map(|t| t.to_libc());
            match &fh_fd {
                Some(fd) => {
                    let times = [
                        atime.unwrap_or(libc::timespec {
                            tv_sec: 0,
                            tv_nsec: libc::UTIME_OMIT,
                        }),
                        mtime.unwrap_or(libc::timespec {
                            tv_sec: 0,
                            tv_nsec: libc::UTIME_OMIT,
                        }),
                    ];
                    let rc = unsafe { libc::futimens(fd.as_raw_fd(), times.as_ptr()) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    st.backing.utimens(p, atime, mtime, kind == NodeKind::Symlink)?;
                }
            }
        }

        if req.uid.is_some() || req.gid.is_some() {
            let uid = req.uid.unwrap_or(u32::MAX);
            let gid = req.gid.unwrap_or(u32::MAX);
            match &fh_fd {
                Some(fd) => {
                    let rc =
                        unsafe { libc::fchown(fd.as_raw_fd(), uid as libc::uid_t, gid as libc::gid_t) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    st.backing.chown(p, uid as libc::uid_t, gid as libc::gid_t, kind == NodeKind::Symlink)?;
                }
            }
        }

        // Final content mutations (mode/truncate) with no open write-capable
        // handle are final (not intermediate): capture now. With one open,
        // capture defers to its release/fsync/deadline (§4.4: no
        // intermediate states). Mode is part of the projection, so exec-bit
        // changes are captured.
        if req.mode.is_some() || req.size.is_some() {
            let no_writers = st
                .rec_of(ino)
                .map(|r| r.writable_handles == 0)
                .unwrap_or(false);
            // §4.7: daemon-originated mode/truncate changes are known to
            // the planner; re-capturing them would re-emit daemon
            // materialisation through the sink.
            if no_writers && !st.is_daemon_task(pid) {
                match st.capture_inode(ino, None, CaptureBoundary::Fsync, false) {
                    Ok(()) => prepared = true,
                    Err(e) => warn!(nodeid = ino, errno = e.raw_os_error(), "setattr capture prepare failed"),
                }
            }
        }

        // ctime is kernel-managed on Linux; there is no syscall to set it.
        // (fuser exposes the slot; ABI 7.31 never populates it.)

        // Re-stat for the reply.
        let s = match &fh_fd {
            Some(fd) => {
                let mut s: libc::stat = unsafe { std::mem::zeroed() };
                let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
                if rc < 0 {
                    return Err(io::Error::last_os_error());
                }
                s
            }
            None => {
                let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                st.backing.stat(p, true)?
            }
        };
        let deliver = prepared && !st.is_daemon_task(pid);
        drop(st);
        if deliver {
            // The delivery loop commits the queued truncate capture; this
            // handler never waits on the store (see `DeliveryWake`).
            self.request_delivery();
        }
        Ok(FuseAttr::from_stat(ino, &s))
    }

    pub fn readlink(&self, ino: u64) -> io::Result<Vec<u8>> {
        let path = {
            let st = state_lock(&self.state);
            let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
            if rec.kind != NodeKind::Symlink {
                return Err(err(libc::EINVAL));
            }
            rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?
        };
        self.backing.readlink(&path)
    }

    // ------------------------------------------------------------------
    // Directory surface
    // ------------------------------------------------------------------

    pub fn opendir(&self, ino: u64) -> io::Result<OpenDirOut> {
        if self.metrics_enabled {
            self.metrics.opendir.fetch_add(1, Ordering::Relaxed);
        }
        // Lazy directory open completely off `Mutex<FuseState>` for root and
        // cached directories: defer `openat` + `getdents64` until the first
        // `readdir`/`readdirplus` so warm `FOPEN_CACHE_DIR` opens do zero I/O.
        let (path, is_root) = if ino == 1 {
            (PathBuf::new(), true)
        } else if let Some((p, _)) = self
            .fast_dirs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&ino)
            .cloned()
        {
            (p, false)
        } else {
            let st = state_lock(&self.state);
            let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
            if rec.kind != NodeKind::Directory {
                return Err(err(libc::ENOTDIR));
            }
            (st.path_of(ino)?, ino == st.root_nodeid)
        };
        let fh = loop {
            let id = self.next_dir_fh.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                break id;
            }
        };
        let snap = Arc::new(Mutex::new(DirSnapshot {
            nodeid: ino,
            path,
            is_root,
            dir_fd: None,
            dev: 0,
            parent_ino: None,
            buf: Vec::new(),
            buf_idx: 0,
            expected_off: 0,
            raw_buf: Vec::new(),
            chunks_read: 0,
            eof: false,
        }));
        self.dir_snaps
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(fh, snap);
        Ok(OpenDirOut { fh })
    }

    fn ensure_dir_stream_open(&self, snap: &mut DirSnapshot) -> io::Result<Arc<OwnedFd>> {
        if let Some(ref fd) = snap.dir_fd {
            return Ok(Arc::clone(fd));
        }
        let dir_fd = Arc::new(self.backing.open_file(
            &snap.path,
            libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0,
        )?);
        let mut dir_stat: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(dir_fd.as_raw_fd(), &mut dir_stat) } < 0 {
            return Err(io::Error::last_os_error());
        }
        snap.dev = dir_stat.st_dev as u64;
        snap.dir_fd = Some(Arc::clone(&dir_fd));
        Ok(dir_fd)
    }

    fn seek_dir_stream_if_needed(snap: &mut DirSnapshot, dir_fd: &OwnedFd, offset: i64) -> io::Result<()> {
        if offset == snap.expected_off {
            return Ok(());
        }
        let rc = unsafe { libc::lseek(dir_fd.as_raw_fd(), offset as libc::off_t, libc::SEEK_SET) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        snap.buf.clear();
        snap.buf_idx = 0;
        snap.expected_off = offset;
        snap.eof = false;
        Ok(())
    }

    fn refill_dir_stream_chunk(snap: &mut DirSnapshot, dir_fd: &OwnedFd) -> io::Result<bool> {
        if snap.eof {
            return Ok(false);
        }
        let chunk = if snap.chunks_read == 0 {
            // Compact 1 KiB stack read on the very first chunk (~20-25 entries):
            // keeps early-exit callers (`git status` checking if `src/` is
            // non-empty) down to ~20 stats instead of 100+, while waking `rg`'s
            // parallel worker threads immediately on the first batch.
            let mut stack_buf = [0u8; 1024];
            Backing::read_dirents_chunk(dir_fd, &mut stack_buf)?
        } else {
            // Subsequent chunks reuse a single 32 KiB buffer on `DirSnapshot`
            // (zero per-chunk heap alloc/zeroing for full directory scans).
            if snap.raw_buf.len() < 32 * 1024 {
                snap.raw_buf.resize(32 * 1024, 0);
            }
            Backing::read_dirents_chunk(dir_fd, &mut snap.raw_buf)?
        };
        snap.chunks_read = snap.chunks_read.saturating_add(1);
        if chunk.is_empty() {
            snap.eof = true;
            return Ok(false);
        }
        snap.buf = chunk;
        snap.buf_idx = 0;
        Ok(true)
    }

    pub fn readdir(&self, fh: u64, offset: i64) -> io::Result<Vec<DirEntryOut>> {
        let snap_arc = self
            .dir_snaps
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&fh)
            .cloned()
            .ok_or_else(|| err(libc::EINVAL))?;
        let mut snap = snap_arc.lock().unwrap_or_else(|e| e.into_inner());
        let dir_fd = self.ensure_dir_stream_open(&mut snap)?;
        Self::seek_dir_stream_if_needed(&mut snap, &dir_fd, offset)?;

        if snap.buf_idx >= snap.buf.len() && !Self::refill_dir_stream_chunk(&mut snap, &dir_fd)? {
            return Ok(Vec::new());
        }

        let dev = snap.dev;
        let dir_ino = snap.nodeid;
        let dir_path = snap.path.clone();
        let is_root = snap.is_root;

        let mut raw_batch = Vec::with_capacity(READDIR_BATCH.min(snap.buf.len() - snap.buf_idx));
        let mut last_off = snap.expected_off;
        while raw_batch.len() < READDIR_BATCH && snap.buf_idx < snap.buf.len() {
            let ent = snap.buf[snap.buf_idx].clone();
            snap.buf_idx += 1;
            last_off = ent.off;
            raw_batch.push(ent);
        }
        snap.expected_off = last_off;

        let need_parent = snap.parent_ino.is_none()
            && raw_batch.iter().any(|e| e.name == "..");
        let parent_stat = if need_parent && !is_root {
            let pp = dir_path.parent().map(|p| p.to_path_buf()).unwrap_or_default();
            self.backing.stat(&pp, true).ok()
        } else {
            None
        };

        let mut st = state_lock(&self.state);
        if !is_root && st.cached_dir_fd(dir_ino).is_none() {
            st.cache_dir_fd(dir_ino, dir_path.clone(), Arc::clone(&dir_fd));
        }
        let parent_ino = if let Some(p) = snap.parent_ino {
            p
        } else {
            let p = match parent_stat {
                Some(s) => st.alloc_nodeid(
                    (s.st_dev as u64, s.st_ino),
                    NodeKind::from_mode(s.st_mode),
                    s.st_mode,
                ),
                None => dir_ino,
            };
            snap.parent_ino = Some(p);
            p
        };

        let mut out = Vec::with_capacity(raw_batch.len());
        for e in raw_batch {
            if e.name == "." {
                out.push(DirEntryOut {
                    ino: dir_ino,
                    offset: e.off,
                    kind: NodeKind::Directory,
                    name: e.name,
                });
                continue;
            }
            if e.name == ".." {
                out.push(DirEntryOut {
                    ino: parent_ino,
                    offset: e.off,
                    kind: NodeKind::Directory,
                    name: e.name,
                });
                continue;
            }
            let key = (dev, e.ino);
            let kind = node_kind_from_d_type(e.d_type);
            let nodeid = st.alloc_nodeid(key, kind, 0);
            if let Some(rec) = st.inodes.get_mut(&nodeid) {
                if rec.primary_path.is_none() && !rec.unlinked {
                    rec.primary_path = Some(FuseState::join_name(&dir_path, &e.name));
                }
            }
            out.push(DirEntryOut {
                ino: nodeid,
                offset: e.off,
                kind,
                name: e.name,
            });
        }
        Ok(out)
    }

    /// Streaming `readdirplus` bounded directly to `max_bytes` (with wire
    /// entry header size `entry_hdr_bytes`, e.g. 152 for `WireDirentPlus`).
    ///
    /// Reads `getdents64` incrementally, only stats entries that fit in the
    /// reply buffer, commits `nlookup` + `observed` + `FastInodeTable` in a
    /// single brief `Mutex<FuseState>` lock, and never over-counts `nlookup`.
    pub(crate) fn readdirplus_batch(
        &self,
        fh: u64,
        offset: i64,
        max_bytes: usize,
        entry_hdr_bytes: usize,
    ) -> io::Result<Vec<ReaddirPlusItem>> {
        let snap_arc = self
            .dir_snaps
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&fh)
            .cloned()
            .ok_or_else(|| err(libc::EINVAL))?;
        let mut snap = snap_arc.lock().unwrap_or_else(|e| e.into_inner());
        let dir_fd = self.ensure_dir_stream_open(&mut snap)?;
        Self::seek_dir_stream_if_needed(&mut snap, &dir_fd, offset)?;

        enum Staged {
            Dot { name: OsString, off: i64 },
            Entry { name: OsString, off: i64, stat: libc::stat },
        }

        let mut staged: Vec<Staged> = Vec::new();
        let mut used_bytes = 0usize;
        let mut last_off = snap.expected_off;

        loop {
            if snap.buf_idx >= snap.buf.len() {
                // On the very first chunk of a directory, stop once we have
                // at least one entry so early-exit callers (`git status`) never
                // issue a second `getdents64` syscall.
                if !staged.is_empty() && snap.chunks_read == 1 {
                    break;
                }
                if !Self::refill_dir_stream_chunk(&mut snap, &dir_fd)? {
                    break;
                }
            }
            let mut full = false;
            while snap.buf_idx < snap.buf.len() {
                let name_len = snap.buf[snap.buf_idx].name.as_bytes().len();
                let ent_len = (entry_hdr_bytes + name_len + 7) & !7;
                if used_bytes + ent_len > max_bytes {
                    full = true;
                    break;
                }
                let idx = snap.buf_idx;
                let raw_name = std::mem::take(&mut snap.buf[idx].name);
                let raw_off = snap.buf[idx].off;
                snap.buf_idx = idx + 1;
                let nb = raw_name.as_bytes();
                if nb == b"." || nb == b".." {
                    used_bytes += ent_len;
                    last_off = raw_off;
                    staged.push(Staged::Dot {
                        name: raw_name,
                        off: raw_off,
                    });
                    continue;
                }
                match Backing::stat_in_dir(&dir_fd, &raw_name) {
                    Ok(stat) => {
                        used_bytes += ent_len;
                        last_off = raw_off;
                        staged.push(Staged::Entry {
                            name: raw_name,
                            off: raw_off,
                            stat,
                        });
                    }
                    Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                        // Racing unlink between getdents64 and fstatat: skip
                        // entry without advancing last_off if nothing was emitted.
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            if full || snap.eof {
                break;
            }
        }
        snap.expected_off = last_off;

        if staged.is_empty() {
            return Ok(Vec::new());
        }

        let dir_ino = snap.nodeid;
        let dir_path = snap.path.clone();
        let is_root = snap.is_root;
        drop(snap);

        // Single brief `Mutex<FuseState>` lock to register all yielded entries,
        // update nlookup/observed, cache `dir_fd`, and seed `FastInodeTable`.
        let mut out = Vec::with_capacity(staged.len());
        let mut st = state_lock(&self.state);
        if !is_root && st.cached_dir_fd(dir_ino).is_none() {
            st.cache_dir_fd(dir_ino, dir_path.clone(), Arc::clone(&dir_fd));
        }
        let parent_dfd_weak = if is_root {
            None
        } else {
            st.cached_dir_fd(dir_ino).map(|fd| Arc::downgrade(&fd))
        };
        for item in staged {
            match item {
                Staged::Dot { name, off } => {
                    out.push(ReaddirPlusItem::Dot { name, off });
                }
                Staged::Entry { name, off, stat } => {
                    let key = (stat.st_dev as u64, stat.st_ino);
                    let kind = NodeKind::from_mode(stat.st_mode);
                    let nodeid = st.alloc_nodeid(key, kind, stat.st_mode);
                    if let Some(rec) = st.inodes.get_mut(&nodeid) {
                        rec.nlookup = rec.nlookup.saturating_add(1);
                        rec.observed = Some(Observed::from_stat(&stat));
                        rec.mode = stat.st_mode;
                        rec.kind = kind;
                        if rec.primary_path.is_none() && !rec.unlinked {
                            rec.primary_path = Some(FuseState::join_name(&dir_path, &name));
                        }
                    }
                    if kind == NodeKind::Regular {
                        st.register_fast_cold_if_clean(nodeid, parent_dfd_weak.as_ref());
                    }
                    out.push(ReaddirPlusItem::Entry {
                        nodeid,
                        name,
                        off,
                        stat,
                    });
                }
            }
        }
        Ok(out)
    }

    pub fn readdirplus(&self, fh: u64, offset: i64) -> io::Result<Vec<(DirEntryOut, FuseAttr)>> {
        let items = self.readdirplus_batch(fh, offset, READDIRPLUS_BATCH * 192, 152)?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            match item {
                ReaddirPlusItem::Dot { .. } => {}
                ReaddirPlusItem::Entry {
                    nodeid,
                    name,
                    off,
                    stat,
                } => {
                    let attr = FuseAttr::from_stat(nodeid, &stat);
                    let kind = attr.kind;
                    out.push((
                        DirEntryOut {
                            ino: nodeid,
                            offset: off,
                            kind,
                            name,
                        },
                        attr,
                    ));
                }
            }
        }
        Ok(out)
    }

    pub fn releasedir(&self, _ino: u64, fh: u64) -> io::Result<()> {
        let snap = self
            .dir_snaps
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&fh);
        drop(snap);
        Ok(())
    }

    pub fn fsyncdir(&self, ino: u64, datasync: bool) -> io::Result<()> {
        let path = state_lock(&self.state).path_of(ino)?;
        let fd = self
            .backing
            .open_file(&path, libc::O_DIRECTORY | libc::O_CLOEXEC, 0)?;
        let rc = if datasync {
            unsafe { libc::fdatasync(fd.as_raw_fd()) }
        } else {
            unsafe { libc::fsync(fd.as_raw_fd()) }
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn statfs(&self) -> io::Result<StatfsOut> {
        let s = self.backing.statfs()?;
        Ok(StatfsOut {
            blocks: s.f_blocks,
            bfree: s.f_bfree,
            bavail: s.f_bavail,
            files: s.f_files,
            ffree: s.f_ffree,
            bsize: s.f_bsize as u32,
            namelen: s.f_namelen as u32,
            frsize: s.f_frsize as u32,
        })
    }

    pub fn access(&self, ino: u64, mask: libc::c_int) -> io::Result<()> {
        let path = state_lock(&self.state).path_of(ino)?;
        self.backing.access(&path, mask)
    }

    // ------------------------------------------------------------------
    // File surface
    // ------------------------------------------------------------------

    pub fn create(
        &self,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        pid: u32,
    ) -> io::Result<CreateOut> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        let existed = st.backing.stat(&path, true).is_ok();
        // The kernel delivers the full flags (including O_CREAT/O_EXCL/
        // O_TRUNC) to create; honour them on the backing open.
        let oflags = flags & !libc::O_NOCTTY;
        let fd = st
            .backing
            .open_file(&path, oflags, (mode & !umask) as libc::mode_t)?;
        if flags & libc::O_TRUNC != 0 {
            let rc = unsafe { libc::ftruncate(fd.as_raw_fd(), 0) };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        let mut s: libc::stat = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        {
            let rec = st.inodes.get_mut(&nodeid).unwrap();
            rec.nlookup = rec.nlookup.saturating_add(1);
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if !existed {
                rec.primary_path = Some(path.clone());
                rec.new_since_mount = true;
                rec.unlinked = false;
            } else if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path.clone());
            }
        }
        if existed && flags & libc::O_TRUNC != 0 {
            // In-place truncate: dirty now, captured at the last writable
            // release (never the intermediate empty state).
            st.mark_truncate(nodeid, None);
        }
        let writable = (flags & libc::O_ACCMODE) != libc::O_RDONLY;
        let attribution = st.attribute(pid);
        let fh = st.handles.insert(HandleRec {
            fh: 0,
            nodeid,
            fd: Some(Arc::new(fd)),
            flags,
            writable,
            read_seen: false,
            wrote: false,
            external_change: false,
            opened_at: Instant::now(),
            attribution,
            is_dir: false,
            served_projection: None,
            served_checked: false,
        });
        if writable {
            st.evict_fast_inode(nodeid);
            if let Some(rec) = st.inodes.get_mut(&nodeid) {
                rec.writable_handles += 1;
            }
        }
        Ok(CreateOut {
            nodeid,
            fh,
            attr: FuseAttr::from_stat(nodeid, &s),
        })
    }

    pub fn open(&self, ino: u64, flags: i32, pid: u32) -> io::Result<OpenOut> {
        let writable = (flags & libc::O_ACCMODE) != libc::O_RDONLY;

        // Lock-free `O_RDONLY` fast path (ZERO `Mutex<FuseState>`, 16-way
        // sharded tables) for ALL processes (rg, git, cargo, editors, ...):
        // - Untracked/hard-ignored (`.git/*`): zero `/proc` reads, zero episodes.
        // - Verified tracked files: sharded episode recording, stateless warm fh.
        // - ColdUnverified clean files: single `openat` + `fstat(fd)`, verify
        //   and promote on first `OP_READ` completely off `Mutex<FuseState>`.
        if !writable {
            enum FastDecision {
                Miss,
                WarmExpected {
                    dir_pair: Option<(Arc<OwnedFd>, Arc<CStr>)>,
                    path: Arc<Path>,
                    key: (u64, u64),
                    expected_obs: Observed,
                    verified_episode: Option<(Arc<sheaf_core::mask::Mask>, u64)>,
                },
                ColdExpected {
                    dir_pair: Option<(Arc<OwnedFd>, Arc<CStr>)>,
                    path: Arc<Path>,
                    key: (u64, u64),
                    expected_obs: Observed,
                    verified_episode: Option<(Arc<sheaf_core::mask::Mask>, u64)>,
                    page_cached: Arc<AtomicBool>,
                },
                ColdUnverified {
                    dir_pair: Option<(Arc<OwnedFd>, Arc<CStr>)>,
                    path: Arc<Path>,
                    key: (u64, u64),
                    generation: u64,
                    page_cached: Arc<AtomicBool>,
                },
            }

            let decision = self.fast_inodes.with_entry(ino, |opt| {
                let Some(fi) = opt else {
                    return FastDecision::Miss;
                };
                let dir_pair = match (
                    fi.parent_dir_fd.as_ref().and_then(|w| w.upgrade()),
                    &fi.c_name,
                ) {
                    (Some(dfd), Some(cname)) => Some((dfd, cname.clone())),
                    _ => None,
                };
                let cached = fi.page_cached.load(Ordering::Acquire);
                match &fi.state {
                    FastCleanState::Untracked { expected_obs } => {
                        if cached {
                            FastDecision::WarmExpected {
                                dir_pair,
                                path: Arc::clone(&fi.path),
                                key: fi.key,
                                expected_obs: expected_obs.clone(),
                                verified_episode: None,
                            }
                        } else {
                            FastDecision::ColdExpected {
                                dir_pair,
                                path: Arc::clone(&fi.path),
                                key: fi.key,
                                expected_obs: expected_obs.clone(),
                                verified_episode: None,
                                page_cached: Arc::clone(&fi.page_cached),
                            }
                        }
                    }
                    FastCleanState::Verified {
                        expected_obs,
                        mask,
                        revision,
                        ..
                    } => {
                        if cached {
                            FastDecision::WarmExpected {
                                dir_pair,
                                path: Arc::clone(&fi.path),
                                key: fi.key,
                                expected_obs: expected_obs.clone(),
                                verified_episode: Some((Arc::clone(mask), *revision)),
                            }
                        } else {
                            FastDecision::ColdExpected {
                                dir_pair,
                                path: Arc::clone(&fi.path),
                                key: fi.key,
                                expected_obs: expected_obs.clone(),
                                verified_episode: Some((Arc::clone(mask), *revision)),
                                page_cached: Arc::clone(&fi.page_cached),
                            }
                        }
                    }
                    FastCleanState::ColdUnverified => FastDecision::ColdUnverified {
                        dir_pair,
                        path: Arc::clone(&fi.path),
                        key: fi.key,
                        generation: fi.generation,
                        page_cached: Arc::clone(&fi.page_cached),
                    },
                }
            });

            match decision {
                FastDecision::WarmExpected {
                    dir_pair,
                    path,
                    key,
                    expected_obs,
                    verified_episode,
                } => {
                    let stat_res = match &dir_pair {
                        Some((dfd, cname)) => Backing::stat_in_dir_cstr(dfd, cname),
                        None => self.backing.stat(&path, true),
                    };
                    if let Ok(s) = stat_res {
                        if (s.st_dev as u64, s.st_ino) == key
                            && Observed::from_stat(&s) == expected_obs
                        {
                            if let Some((mask, revision)) = verified_episode {
                                if let Some(sess) = self.attr_cache.session_arc(pid) {
                                    self.episodes.record_if_absent(&sess, &path, mask, revision);
                                }
                            }
                            if self.metrics_enabled {
                                self.metrics.open_lazy_hit.fetch_add(1, Ordering::Relaxed);
                            }
                            return Ok(OpenOut {
                                fh: RO_FH_BIT | ino,
                                nodeid: ino,
                                open_flags: fuser::consts::FOPEN_KEEP_CACHE | FOPEN_NOFLUSH,
                            });
                        }
                    }
                    self.fast_inodes.remove(ino);
                }
                FastDecision::ColdExpected {
                    dir_pair,
                    path,
                    key,
                    expected_obs,
                    verified_episode,
                    page_cached,
                } => {
                    let oflags =
                        flags & !(libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC | libc::O_NOCTTY);
                    let fd_res = match &dir_pair {
                        Some((dfd, cname)) => Backing::open_in_dir_cstr(dfd, cname, oflags, 0),
                        None => self.backing.open_file(&path, oflags, 0),
                    };
                    if let Ok(fd) = fd_res {
                        let mut s: libc::stat = unsafe { std::mem::zeroed() };
                        if unsafe { libc::fstat(fd.as_raw_fd(), &mut s) } == 0
                            && (s.st_dev as u64, s.st_ino) == key
                            && Observed::from_stat(&s) == expected_obs
                        {
                            if let Some((mask, revision)) = verified_episode {
                                if let Some(sess) = self.attr_cache.session_arc(pid) {
                                    self.episodes.record_if_absent(&sess, &path, mask, revision);
                                }
                            }
                            let fh = self.cold_ro_handles.insert(
                                ino,
                                ColdRoHandle::Direct { fd, page_cached },
                            );
                            if self.metrics_enabled {
                                self.metrics.open_lazy_hit.fetch_add(1, Ordering::Relaxed);
                            }
                            return Ok(OpenOut {
                                fh,
                                nodeid: ino,
                                open_flags: fuser::consts::FOPEN_KEEP_CACHE | FOPEN_NOFLUSH,
                            });
                        } else {
                            self.fast_inodes.remove(ino);
                        }
                    }
                }
                FastDecision::ColdUnverified {
                    dir_pair,
                    path,
                    key,
                    generation,
                    page_cached,
                } => {
                    let oflags =
                        flags & !(libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC | libc::O_NOCTTY);
                    let fd_res = match &dir_pair {
                        Some((dfd, cname)) => Backing::open_in_dir_cstr(dfd, cname, oflags, 0),
                        None => self.backing.open_file(&path, oflags, 0),
                    };
                    if let Ok(fd) = fd_res {
                        let mut s: libc::stat = unsafe { std::mem::zeroed() };
                        if unsafe { libc::fstat(fd.as_raw_fd(), &mut s) } == 0
                            && (s.st_dev as u64, s.st_ino) == key
                            && NodeKind::from_mode(s.st_mode) == NodeKind::Regular
                        {
                            let was_cached = page_cached.load(Ordering::Acquire);
                            let open_flags = if !was_cached {
                                // Kernel page cache is guaranteed empty on the
                                // first open since mount; setting KEEP_CACHE
                                // still triggers OP_READ to populate + verify.
                                fuser::consts::FOPEN_KEEP_CACHE | FOPEN_NOFLUSH
                            } else {
                                FOPEN_NOFLUSH
                            };
                            match self.path_masks.get_committed(&path) {
                                None => {
                                    // Untracked / hard-ignored (`.git/*`): skip
                                    // `/proc` attribution and episodes completely.
                                    if !was_cached {
                                        let obs = Observed::from_stat(&s);
                                        self.fast_inodes.try_promote(
                                            ino,
                                            generation,
                                            FastCleanState::Untracked { expected_obs: obs },
                                            false,
                                        );
                                    }
                                    let fh = self.cold_ro_handles.insert(
                                        ino,
                                        ColdRoHandle::Direct { fd, page_cached },
                                    );
                                    if self.metrics_enabled {
                                        self.metrics.open_lazy_hit.fetch_add(1, Ordering::Relaxed);
                                    }
                                    return Ok(OpenOut {
                                        fh,
                                        nodeid: ino,
                                        open_flags,
                                    });
                                }
                                Some((committed, revision)) => {
                                    let fh = self.cold_ro_handles.insert(
                                        ino,
                                        ColdRoHandle::VerifyOnRead {
                                            fd,
                                            nodeid: ino,
                                            path,
                                            expected_gen: generation,
                                            expected_stat: s,
                                            committed,
                                            revision,
                                            pid,
                                            page_cached,
                                            verified_once: AtomicBool::new(false),
                                        },
                                    );
                                    if self.metrics_enabled {
                                        self.metrics.open_lazy_hit.fetch_add(1, Ordering::Relaxed);
                                    }
                                    return Ok(OpenOut {
                                        fh,
                                        nodeid: ino,
                                        open_flags,
                                    });
                                }
                            }
                        } else {
                            self.fast_inodes.remove(ino);
                        }
                    }
                }
                FastDecision::Miss => {}
            }
        }

        // Phase 1 (brief lock): inspect inode path, expected backing identity,
        // and whether this read-only open is eligible for the fallback path.
        let (path, expected_key) = {
            let st = state_lock(&self.state);
            let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
            let path = rec
                .primary_path
                .clone()
                .ok_or_else(|| err(libc::ENOENT))?;
            (path, rec.key)
        };

        // Normal path (unlocked): open backing fd and fstat.
        if self.metrics_enabled {
            self.metrics.open_full.fetch_add(1, Ordering::Relaxed);
        }
        // The kernel strips O_CREAT/O_EXCL/O_TRUNC from open flags; mask
        // defensively anyway.
        let oflags = flags & !(libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC | libc::O_NOCTTY);
        let fd = self.backing.open_file(&path, oflags, 0)?;
        let mut s: libc::stat = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let obs = Observed::from_stat(&s);
        let attribution = if !writable && !self.path_masks.has_committed(&path) {
            Attribution::default()
        } else {
            self.attribute_fast(pid)
        };

        // Phase 3 (brief lock): register handle and check keep-cache eligibility.
        let mut st = state_lock(&self.state);
        let nodeid = if key == expected_key {
            ino
        } else {
            // TOCTOU: the path was replaced under the cached nodeid (bypass
            // rename/create race). Serve the operation on the inode actually
            // opened and detach the stale record's path claim.
            st.evict_fast_inode(ino);
            if let Some(r) = st.inodes.get_mut(&ino) {
                r.primary_path = None;
            }
            st.alloc_nodeid(key, kind, s.st_mode)
        };
        let (open_flags, served_projection, served_checked) = if !writable {
            let (keep_cache, verified_proj) = st.check_open_keep_cache(
                nodeid,
                &path,
                &obs,
                attribution.session.as_deref(),
            );
            let mut f = FOPEN_NOFLUSH;
            if keep_cache {
                f |= fuser::consts::FOPEN_KEEP_CACHE;
            }
            let checked = verified_proj.is_some();
            if keep_cache && !checked && kind == NodeKind::Regular {
                st.record_fast_untracked(nodeid, path.clone(), key, obs.clone(), false);
            }
            (f, verified_proj, checked)
        } else {
            (0, None, false)
        };
        if let Some(r) = st.inodes.get_mut(&nodeid) {
            if r.observed.is_none() {
                r.observed = Some(obs);
            }
        }
        let fh = st.handles.insert(HandleRec {
            fh: 0,
            nodeid,
            fd: Some(Arc::new(fd)),
            flags,
            writable,
            read_seen: served_checked,
            wrote: false,
            external_change: false,
            opened_at: Instant::now(),
            attribution,
            is_dir: kind == NodeKind::Directory,
            served_projection,
            served_checked,
        });
        if writable && !st.rec_of(nodeid).map(|r| r.kind == NodeKind::Directory).unwrap_or(false)
        {
            st.evict_fast_inode(nodeid);
            if let Some(r) = st.inodes.get_mut(&nodeid) {
                r.writable_handles += 1;
            }
        }
        Ok(OpenOut {
            fh,
            nodeid,
            open_flags,
        })
    }

    /// Zero-allocation read into caller-provided `dst` buffer (used by
    /// `session_mt` worker threads reusing their per-thread `scratch` buffer).
    pub(crate) fn read_into(
        &self,
        fh: u64,
        offset: i64,
        size: u32,
        dst: &mut Vec<u8>,
    ) -> io::Result<()> {
        if offset < 0 {
            return Err(err(libc::EINVAL));
        }
        // Fast paths for sharded/stateless read-only handles (ZERO `Mutex<FuseState>`).
        if fh & COLD_RO_FH_BIT != 0 {
            let handle = self.cold_ro_handles.get(fh)?;
            match handle.as_ref() {
                ColdRoHandle::Direct { fd, page_cached } => {
                    if self.metrics_enabled {
                        self.metrics.read_direct.fetch_add(1, Ordering::Relaxed);
                    }
                    pread_into_vec(fd, offset, size, dst)?;
                    page_cached.store(true, Ordering::Release);
                    return Ok(());
                }
                ColdRoHandle::VerifyOnRead {
                    fd,
                    nodeid,
                    path,
                    expected_gen,
                    expected_stat,
                    committed,
                    revision,
                    pid,
                    page_cached,
                    verified_once,
                } => {
                    let do_verify = size > 0 && !verified_once.swap(true, Ordering::AcqRel);
                    let file_size = expected_stat.st_size.max(0) as u64;
                    if do_verify && file_size <= self.max_text_bytes {
                        if self.metrics_enabled {
                            self.metrics.read_verify.fetch_add(1, Ordering::Relaxed);
                        }
                        let full_in_one = offset == 0 && (size as u64) >= file_size;
                        let served_len = if full_in_one {
                            // Read up to `file_size + 1` (or `size`) directly
                            // into `dst` so growth beyond `expected_stat.st_size`
                            // is detected without an extra fstat syscall.
                            let probe_cap = (file_size.saturating_add(1))
                                .max(size as u64)
                                .min(u32::MAX as u64) as u32;
                            pread_into_vec(fd, 0, probe_cap, dst)?;
                            dst.len()
                        } else {
                            let mut full = Vec::new();
                            pread_into_vec(
                                fd,
                                0,
                                file_size.saturating_add(1).min(u32::MAX as u64) as u32,
                                &mut full,
                            )?;
                            let full_len = full.len();
                            let served_hash = hash_image(&full);
                            self.complete_cold_verify(
                                *nodeid,
                                path,
                                *expected_gen,
                                expected_stat,
                                committed,
                                *revision,
                                *pid,
                                served_hash,
                                full_len as u64,
                            );
                            dst.clear();
                            if (offset as u64) < full_len as u64 {
                                let end = (offset as u64 + size as u64).min(full_len as u64) as usize;
                                dst.extend_from_slice(&full[offset as usize..end]);
                            }
                            return Ok(());
                        };
                        let served_hash = hash_image(&dst[..served_len]);
                        self.complete_cold_verify(
                            *nodeid,
                            path,
                            *expected_gen,
                            expected_stat,
                            committed,
                            *revision,
                            *pid,
                            served_hash,
                            served_len as u64,
                        );
                        if dst.len() > size as usize {
                            dst.truncate(size as usize);
                        }
                        return Ok(());
                    }
                    if self.metrics_enabled {
                        self.metrics.read_direct.fetch_add(1, Ordering::Relaxed);
                    }
                    pread_into_vec(fd, offset, size, dst)?;
                    page_cached.store(true, Ordering::Release);
                    return Ok(());
                }
            }
        }
        if fh & RO_FH_BIT != 0 {
            let fd = self.ensure_handle_fd(fh)?;
            if self.metrics_enabled {
                self.metrics.read_direct.fetch_add(1, Ordering::Relaxed);
            }
            return pread_into_vec(&fd, offset, size, dst);
        }

        // Standard tracked/writable handle path.
        let (maybe_fd, need_verify, cap) = {
            let st = state_lock(&self.state);
            let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
            let need_verify = if h.served_checked {
                false
            } else {
                match st.rec_of(h.nodeid).and_then(|r| r.primary_path.clone()) {
                    Some(p) => st.has_committed_projection(&p),
                    None => false,
                }
            };
            (h.fd.clone(), need_verify, st.options.max_text_bytes)
        };
        let fd = match maybe_fd {
            Some(fd) => fd,
            None => self.ensure_handle_fd(fh)?,
        };
        let mut s: libc::stat = unsafe { std::mem::zeroed() };
        let file_size = if need_verify && size > 0 {
            let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
            s.st_size.max(0) as u64
        } else {
            u64::MAX
        };
        if need_verify && size > 0 && file_size <= cap {
            if self.metrics_enabled {
                self.metrics.read_verify.fetch_add(1, Ordering::Relaxed);
            }
            pread_into_vec(&fd, 0, file_size.min(u32::MAX as u64) as u32, dst)?;
            let served_hash = hash_image(dst);
            let served_executable = s.st_mode & 0o111 != 0;
            let obs = Observed::from_stat(&s);
            {
                let mut st = state_lock(&self.state);
                if let Some(h) = st.handles.get_mut(fh) {
                    h.read_seen = true;
                }
                st.bind_or_validate_read(
                    fh,
                    served_hash,
                    dst.len() as u64,
                    served_executable,
                    Some(obs),
                );
            }
            if offset as u64 >= dst.len() as u64 {
                dst.clear();
                return Ok(());
            }
            let end = (offset as u64 + size as u64).min(dst.len() as u64) as usize;
            if offset == 0 && end == dst.len() {
                return Ok(());
            }
            dst.copy_within(offset as usize..end, 0);
            dst.truncate(end - offset as usize);
            Ok(())
        } else {
            if self.metrics_enabled {
                self.metrics.read_direct.fetch_add(1, Ordering::Relaxed);
            }
            pread_into_vec(&fd, offset, size, dst)?;
            let mut st = state_lock(&self.state);
            if let Some(h) = st.handles.get_mut(fh) {
                h.read_seen = true;
            }
            Ok(())
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn complete_cold_verify(
        &self,
        nodeid: u64,
        path: &Arc<Path>,
        expected_gen: u64,
        expected_stat: &libc::stat,
        committed: &Arc<CommittedProjection>,
        revision: u64,
        pid: u32,
        served_hash: sheaf_core::blob::BlobHash,
        served_size: u64,
    ) {
        let served_executable = expected_stat.st_mode & 0o111 != 0;
        let matches = committed.hash == served_hash
            && committed.size == served_size
            && committed.executable == served_executable
            && !committed.is_symlink;
        if !matches {
            // Bytes on disk diverge from the committed projection: evict from
            // `FastInodeTable` so subsequent opens never reuse cached pages.
            self.fast_inodes.remove(nodeid);
            return;
        }
        let session = self.attr_cache.session_arc(pid);
        let overridden = session.as_deref().is_some_and(|s| {
            self.episodes
                .is_overridden(s, path, revision, Some(&committed.mask))
        });
        let still_current = self.path_masks.revision_of(path) == revision
            && self.fast_inodes.is_same_gen(nodeid, expected_gen);
        if !still_current {
            return;
        }
        let mask = Arc::new(committed.mask.clone());
        if !overridden {
            if let Some(ref sess) = session {
                self.episodes
                    .record_if_absent(sess, path, Arc::clone(&mask), revision);
            }
        }
        let obs = Observed::from_stat(expected_stat);
        self.fast_inodes.try_promote(
            nodeid,
            expected_gen,
            FastCleanState::Verified {
                expected_obs: obs,
                committed: Arc::clone(committed),
                mask,
                revision,
            },
            true,
        );
    }

    pub fn read(&self, fh: u64, offset: i64, size: u32) -> io::Result<Vec<u8>> {
        let mut buf = Vec::new();
        self.read_into(fh, offset, size, &mut buf)?;
        Ok(buf)
    }

    pub fn write(
        &self,
        fh: u64,
        offset: i64,
        data: &[u8],
        write_flags: u32,
        pid: u32,
    ) -> io::Result<u32> {
        let fd = self.ensure_handle_fd(fh)?;
        let (nodeid, handle_attribution) = {
            let st = state_lock(&self.state);
            let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
            (h.nodeid, h.attribution.clone())
        };
        // Write-through (unlocked): bytes land on the backing file before the
        // reply (§4.4). write(2) partial-write semantics: return the count
        // written.
        let mut total = 0usize;
        let mut off = offset;
        while total < data.len() {
            let rc = unsafe {
                libc::pwrite64(
                    fd.as_raw_fd(),
                    data[total..].as_ptr() as *const libc::c_void,
                    data.len() - total,
                    off,
                )
            };
            if rc < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if total > 0 {
                    break;
                }
                return Err(e);
            }
            if rc == 0 {
                break;
            }
            total += rc as usize;
            off += rc as i64;
        }
        let mut st = state_lock(&self.state);
        if let Some(h) = st.handles.get_mut(fh) {
            h.wrote = true;
        }
        let writeback = write_flags & fuser::consts::FUSE_WRITE_CACHE != 0;
        let daemon = !writeback && st.is_daemon_task(pid);
        let attribution = if daemon {
            // Daemon materialization write through the visible path (§4.7):
            // the planner already knows; no user attribution, no capture.
            Attribution::default()
        } else if writeback {
            // FUSE_WRITE_CACHE writes may carry a misleading pid; trust the
            // handle's recorded attribution.
            handle_attribution
        } else {
            st.attribute(pid)
        };
        st.mark_write(nodeid, attribution, daemon, Some(fh));
        if daemon {
            // §4.7: invalidate so editors/LSPs observe the materialization.
            st.invalidate_write(nodeid);
        }
        Ok(total as u32)
    }

    pub fn fsync(&self, fh: u64, datasync: bool, pid: u32) -> io::Result<()> {
        let fd = self.ensure_handle_fd(fh)?;
        let rc = if datasync {
            unsafe { libc::fdatasync(fd.as_raw_fd()) }
        } else {
            unsafe { libc::fsync(fd.as_raw_fd()) }
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        if fh & (RO_FH_BIT | COLD_RO_FH_BIT) != 0 {
            return Ok(());
        }
        let (prepared, deliver) = {
            let mut st = state_lock(&self.state);
            let (nodeid, snap) = {
                let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                (h.nodeid, h.snapshot())
            };
            let had_pending = st.pending.contains_key(&nodeid);
            // §4.4: fsync is a capture point. Prepare the exact image; the
            // delivery loop commits it (handlers never wait on the store,
            // see `DeliveryWake`). A failed delivery stays re-triable.
            st.capture_inode(nodeid, Some(snap), CaptureBoundary::Fsync, false)?;
            let wake = !st.outbox_is_empty() || (!had_pending && st.pending.contains_key(&nodeid));
            (wake, !st.is_daemon_task(pid))
        };
        if prepared && deliver {
            self.request_delivery();
        }
        Ok(())
    }

    /// FLUSH fires on every close() of every fd; it is deliberately *not*
    /// a capture boundary (§4.4). Write-through means bytes already reached
    /// the backing file at write() time, so flush has nothing to do.
    pub fn flush(&self, _fh: u64) -> io::Result<()> {
        Ok(())
    }

    pub fn release(&self, fh: u64, pid: u32) -> io::Result<()> {
        if fh & RO_FH_BIT != 0 {
            if self.metrics_enabled {
                self.metrics.release_lazy.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(());
        }
        if fh & COLD_RO_FH_BIT != 0 {
            let h = self.cold_ro_handles.remove(fh).ok_or_else(|| err(libc::EIO))?;
            if self.metrics_enabled {
                self.metrics.release_full.fetch_add(1, Ordering::Relaxed);
            }
            drop(h);
            return Ok(());
        }
        let (removed_handle, prepared, deliver) = {
            let mut st = state_lock(&self.state);
            let h = st.handles.remove(fh).ok_or_else(|| err(libc::EIO))?;
            if !(h.writable && !h.is_dir) {
                (h, false, false)
            } else {
                let nodeid = h.nodeid;
                let snap = h.snapshot();
                if let Some(rec) = st.inodes.get_mut(&nodeid) {
                    rec.writable_handles = rec.writable_handles.saturating_sub(1);
                }
                let last = st
                    .rec_of(nodeid)
                    .map(|r| r.writable_handles == 0)
                    .unwrap_or(true);
                if last {
                    let had_pending = st.pending.contains_key(&nodeid);
                    // §4.4: release of the last write-capable handle is a
                    // capture point: prepare the exact image now; the
                    // delivery loop commits it. Daemon materialisation
                    // releases never request delivery.
                    st.capture_inode(nodeid, Some(snap), CaptureBoundary::LastRelease, false)?;
                    let wake =
                        !st.outbox_is_empty() || (!had_pending && st.pending.contains_key(&nodeid));
                    let deliver = wake && !st.is_daemon_task(pid);
                    (h, wake, deliver)
                } else {
                    (h, false, false)
                }
            }
        };
        // Drop handle (closing backing fd if any) outside Mutex<FuseState>.
        if self.metrics_enabled {
            if removed_handle.fd.is_none() {
                self.metrics.release_lazy.fetch_add(1, Ordering::Relaxed);
            } else {
                self.metrics.release_full.fetch_add(1, Ordering::Relaxed);
            }
        }
        drop(removed_handle);
        if prepared && deliver {
            self.request_delivery();
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Mutation surface
    // ------------------------------------------------------------------

    pub fn mkdir(
        &self,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        pid: u32,
    ) -> io::Result<(u64, FuseAttr)> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        st.backing.mkdir(&path, (mode & !umask) as libc::mode_t)?;
        let s = st.backing.stat(&path, true)?;
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.nlookup = rec.nlookup.saturating_add(1);
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path.clone());
            }
        }
        let is_daemon = st.is_daemon_task(pid);
        if !is_daemon {
            let attribution = st.attribute(pid);
            let event = CaptureEvent::Mkdir {
                path: path.clone(),
                mode: s.st_mode,
                meta: meta_of(&attribution, Provenance::Unknown),
            };
            if let Err(e) = st.emit_structural(&event) {
                warn!(errno = e.raw_os_error(), "mkdir capture failed; retained for retry");
            }
        }
        let deliver = !is_daemon && !st.outbox_is_empty();
        drop(st);
        if deliver {
            self.request_delivery();
        }
        Ok((nodeid, FuseAttr::from_stat(nodeid, &s)))
    }

    pub fn unlink(
        &self,
        parent: u64,
        name: &OsStr,
        is_dir: bool,
        pid: u32,
    ) -> io::Result<()> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        // Pre-stat for exact errno + record lookup.
        let s = st.backing.stat(&path, true)?;
        st.backing.unlink(&path, is_dir)?;
        let key = (s.st_dev as u64, s.st_ino);
        if let Some(&nodeid) = st.by_key.get(&key) {
            let is_primary = st
                .rec_of(nodeid)
                .map(|r| r.primary_path.as_deref() == Some(path.as_path()))
                .unwrap_or(false);
            let is_daemon = st.is_daemon_task(pid);
            if is_primary && !is_daemon {
                let attribution = st.attribute(pid);
                let event = CaptureEvent::Remove {
                    path: path.clone(),
                    meta: meta_of(&attribution, Provenance::Unknown),
                };
                if let Err(e) = st.emit_structural(&event) {
                    warn!(errno = e.raw_os_error(), "unlink capture failed; retained for retry");
                }
            }
            remove_path_from_inode(&mut st, nodeid, Some(key), &path);
        }
        let deliver = !st.is_daemon_task(pid) && !st.outbox_is_empty();
        drop(st);
        if deliver {
            self.request_delivery();
        }
        Ok(())
    }

    pub fn symlink(
        &self,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        pid: u32,
    ) -> io::Result<(u64, FuseAttr)> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, link_name);
        st.backing.symlink(&path, target)?;
        let s = st.backing.stat(&path, true)?;
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.nlookup = rec.nlookup.saturating_add(1);
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path.clone());
            }
            rec.new_since_mount = true;
        }
        // First observation via the settle pipeline (rename correlation can
        // consume it before it ever reaches the sink). Skip ignored/excluded
        // paths so they never wake the reconcile loop.
        let scheduled = if !st.skip_capture_for_path(&path, false, None) {
            let due = Instant::now() + Duration::from_millis(st.options.settle_ms);
            st.pending.insert(nodeid, PendingObs { due, drift: false });
            let attribution = st.attribute(pid);
            if let Some(rec) = st.inodes.get_mut(&nodeid) {
                rec.last_writer = Some(Box::new(attribution));
            }
            !st.is_daemon_task(pid)
        } else {
            false
        };
        drop(st);
        if scheduled {
            self.request_delivery();
        }
        Ok((nodeid, FuseAttr::from_stat(nodeid, &s)))
    }

    pub fn link(&self, ino: u64, newparent: u64, newname: &OsStr, pid: u32) -> io::Result<(u64, FuseAttr)> {
        let (s_out, prepared) = {
            let mut st = state_lock(&self.state);
            let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
            // linkat needs a path for the source inode; pathless inodes
            // cannot be referenced (honest error, no fallback).
            let src_path = rec
                .primary_path
                .clone()
                .ok_or_else(|| err(libc::EPERM))?;
            let dst_parent = st.path_of(newparent)?;
            let dst_path = FuseState::join_name(&dst_parent, newname);
            st.backing.link(&src_path, &dst_path)?;
            let s = st.backing.stat(&dst_path, true)?;
            if let Some(r) = st.inodes.get_mut(&ino) {
                r.nlookup = r.nlookup.saturating_add(1);
                if r.primary_path.is_none() {
                    r.primary_path = Some(dst_path.clone());
                } else if r.primary_path.as_deref() != Some(dst_path.as_path())
                    && !r.extra_paths.iter().any(|p| *p == dst_path)
                {
                    r.extra_paths.push(dst_path.clone());
                }
            }
            // Observe the new name as a normal path: never silently
            // baseline a tracked hardlink name. The frozen surface has no
            // Link event, so the observation is the full image at the new
            // name — classification (volatile ring / litter grace /
            // hard-ignore) applies exactly as for any tracked path.
            let mut prepared = false;
            let kind = NodeKind::from_mode(s.st_mode);
            let dst_size = Some(s.st_size.max(0) as u64);
            if kind.is_content() && !st.skip_capture_for_path(&dst_path, false, dst_size) {
                if let Ok(bytes) = st.read_image(ino) {
                    let attribution = st.attribute(pid);
                    let (prov, base) = st.episode_provenance(&attribution, &dst_path);
                    let new_proj = super::inodes::Projection {
                        hash: hash_image(&bytes),
                        size: bytes.len() as u64,
                        mode: s.st_mode,
                        kind,
                    };
                    st.queue_upsert(
                        ino,
                        dst_path.clone(),
                        bytes,
                        kind == NodeKind::Symlink,
                        s.st_mode,
                        CaptureMeta {
                            actor: attribution.actor,
                            session: attribution.session,
                            read_base: base,
                            op_group: None,
                            provenance: prov,
                        },
                        new_proj,
                    );
                    prepared = !st.outbox_is_empty();
                }
            }
            (s, prepared && !st.is_daemon_task(pid))
        };
        if prepared {
            self.request_delivery();
        }
        Ok((ino, FuseAttr::from_stat(ino, &s_out)))
    }

    pub fn mknod(
        &self,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        _pid: u32,
    ) -> io::Result<(u64, FuseAttr)> {
        let file_type = mode & libc::S_IFMT as u32;
        // FIFOs and regular files only. Character/block devices need
        // CAP_MKNOD on the backing fs and are refused explicitly rather
        // than faked (rdev encoding is also lossy through the u32 FUSE
        // field).
        if file_type != libc::S_IFIFO as u32 && file_type != libc::S_IFREG as u32 {
            return Err(err(libc::EOPNOTSUPP));
        }
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        st.backing.mknod(&path, (mode & !umask) as libc::mode_t, 0)?;
        let s = st.backing.stat(&path, true)?;
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.nlookup = rec.nlookup.saturating_add(1);
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path);
            }
            if kind == NodeKind::Regular {
                rec.new_since_mount = true;
            }
        }
        let _ = rdev;
        Ok((nodeid, FuseAttr::from_stat(nodeid, &s)))
    }

    pub fn rename(
        &self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        pid: u32,
    ) -> io::Result<()> {
        self.rename_flags(parent, name, newparent, newname, 0, pid)
    }

    pub fn rename_flags(
        &self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        pid: u32,
    ) -> io::Result<()> {
        // Support plain rename (0), RENAME_NOREPLACE, and RENAME_EXCHANGE.
        // Reject unsupported flag combinations (e.g. RENAME_WHITEOUT or
        // RENAME_NOREPLACE|RENAME_EXCHANGE) with EINVAL — never ENOSYS,
        // which causes Linux fuse_rename2() to latch fc->no_rename2 = 1 for
        // the lifetime of the mount.
        let supported = flags == 0
            || flags == libc::RENAME_NOREPLACE
            || flags == libc::RENAME_EXCHANGE;
        if !supported {
            return Err(err(libc::EINVAL));
        }

        let mut st = state_lock(&self.state);
        let src_parent_path = st.path_of(parent)?;
        let dst_parent_path = st.path_of(newparent)?;
        let src_path = FuseState::join_name(&src_parent_path, name);
        let dst_path = FuseState::join_name(&dst_parent_path, newname);

        if flags == libc::RENAME_EXCHANGE {
            return self.finish_rename_exchange(st, src_path, dst_path, pid);
        }

        if src_path == dst_path {
            if flags == libc::RENAME_NOREPLACE {
                // Linux RENAME_NOREPLACE on an existing identical path returns EEXIST
                // (or ENOENT if absent); delegate to the backing syscall.
                st.backing.rename_flags(&src_path, &dst_path, flags)?;
            }
            return Ok(());
        }
        // Pre-state (exact errnos from the rename itself propagate below).
        let src_stat = st.backing.stat(&src_path, true).ok();
        let dst_stat = st.backing.stat(&dst_path, true).ok();
        let src_key = src_stat.as_ref().map(|s| (s.st_dev as u64, s.st_ino));
        let dst_key = dst_stat.as_ref().map(|s| (s.st_dev as u64, s.st_ino));

        st.backing.rename_flags(&src_path, &dst_path, flags)?;

        let dst_new_stat = st.backing.stat(&dst_path, true)?;
        let dst_new_kind = NodeKind::from_mode(dst_new_stat.st_mode);
        let src_nodeid = src_key.and_then(|k| st.by_key.get(&k).copied());
        let dst_old_nodeid = dst_key.and_then(|k| st.by_key.get(&k).copied());
        let attribution = st.attribute(pid);
        let is_daemon = st.is_daemon_task(pid);

        // Snapshot the event-relevant source state before mutation.
        let src_snapshot = src_nodeid.and_then(|n| st.rec_of(n)).map(|r| (
            r.kind,
            r.projection.is_some(),
            r.primary_path.clone(),
            r.last_writer.as_deref().cloned(),
        ));
        let dst_existed = dst_stat.is_some();
        let dst_old_was_dir = dst_stat
            .as_ref()
            .map(|s| NodeKind::from_mode(s.st_mode) == NodeKind::Directory)
            .unwrap_or(false);

        // 1. Old dst inode: its path was taken over (or it was removed).
        //    If other hard links survive in `extra_paths`, promote one to
        //    `primary_path` instead of marking the inode unlinked.
        if let Some(old_n) = dst_old_nodeid {
            if Some(old_n) != src_nodeid {
                remove_path_from_inode(&mut st, old_n, dst_key, &dst_path);
            }
        }

        // 2. Source inode moves to dst_path (or is registered when the
        //    source was never observed — a bypass temp or unseen file).
        //    When a directory moves, rewrite every cached descendant path
        //    under `src_path/` to `dst_path/` and evict their fast caches.
        let moved_nodeid = move_inode_to_path(&mut st, src_nodeid, &src_path, &dst_path, &dst_new_stat);
        if dst_new_kind == NodeKind::Directory {
            rewrite_subtree_paths(&mut st, &src_path, &dst_path);
        }

        if is_daemon {
            // §4.7: daemon materialisation renames (e.g. RENAME_NOREPLACE from
            // `.sheaf-txn-<txn>/<step>` into the worktree or parking a removed
            // path into staging) are already planned/committed by the Store;
            // update projection state without emitting duplicate capture events.
            st.pending.remove(&moved_nodeid);
            if dst_new_kind.is_content() {
                let _ = st.resync_projection(moved_nodeid);
            }
            drop(st);
            return Ok(());
        }

        // Content attribution: the temp writer if the source was written
        // through the mount, else the renamer.
        let content_attribution = src_snapshot
            .as_ref()
            .and_then(|(_, _, _, lw)| lw.clone())
            .unwrap_or_else(|| attribution.clone());

        // 3. Events.
        if dst_existed {
            let src_is_dir = src_snapshot.as_ref()
                .map(|(k, ..)| *k == NodeKind::Directory)
                .unwrap_or(false);
            if dst_old_was_dir && src_is_dir {
                // Directory onto empty directory: old dir gone, src moves in.
                let ev = CaptureEvent::Remove {
                    path: dst_path.clone(),
                    meta: meta_of(&attribution, Provenance::Unknown),
                };
                log_structural(&mut st, &ev);
                let ev = CaptureEvent::Rename {
                    from: src_path.clone(),
                    to: dst_path.clone(),
                    meta: meta_of(&attribution, Provenance::Unknown),
                };
                log_structural(&mut st, &ev);
            } else if dst_new_kind.is_content() {
                // Pattern 2/8: dst overwritten by the rename. Read the exact
                // post-rename image and emit the content save onto dst (dst
                // keeps its FileId; the temp never gets one). Skip reading
                // and hashing when `dst_path` is excluded from Sheets and the
                // volatile ring (e.g. atomic temp swaps inside `target/`).
                let dst_size = Some(dst_new_stat.st_size.max(0) as u64);
                let skip_dst = st.skip_capture_for_path(&dst_path, false, dst_size);
                if !skip_dst {
                    let old_proj = dst_old_nodeid
                        .and_then(|n| st.rec_of(n))
                        .and_then(|r| r.projection.as_deref().cloned());
                    match st.read_image(moved_nodeid) {
                        Ok(bytes) => {
                            let new_proj = super::inodes::Projection {
                                hash: hash_image(&bytes),
                                size: bytes.len() as u64,
                                mode: dst_new_stat.st_mode,
                                kind: dst_new_kind,
                            };
                            if old_proj.as_ref() != Some(&new_proj) {
                                let (prov, base) = st.episode_provenance(&content_attribution, &dst_path);
                                st.queue_upsert(
                                    moved_nodeid,
                                    dst_path.clone(),
                                    bytes,
                                    dst_new_kind == NodeKind::Symlink,
                                    dst_new_stat.st_mode,
                                    CaptureMeta {
                                        actor: content_attribution.actor.clone(),
                                        session: content_attribution.session.clone(),
                                        read_base: base,
                                        op_group: None,
                                        provenance: prov,
                                    },
                                    new_proj,
                                );
                            }
                        }
                        Err(e) => {
                            warn!(errno = e.raw_os_error(), "rename: post-rename image unreadable");
                        }
                    }
                }
                // Pattern 8: a tracked source dropped its FileId at
                // dst — record the src removal in the same batch.
                let src_tracked = src_snapshot
                    .map(|(_, has_proj, ..)| has_proj)
                    .unwrap_or(false);
                if src_tracked && !src_is_dir {
                    let ev = CaptureEvent::Remove {
                        path: src_path.clone(),
                        meta: meta_of(&attribution, Provenance::Unknown),
                    };
                    log_structural(&mut st, &ev);
                }
                // Any pending first-save of the source is consumed
                // by this save (temp never gets a FileId).
                st.pending.remove(&moved_nodeid);
            }
        } else {
            // dst is new.
            match src_snapshot {
                Some((kind, has_proj, _, _)) if kind == NodeKind::Directory || has_proj => {
                    // Pattern 7: rename to a new path; FileId kept.
                    let ev = CaptureEvent::Rename {
                        from: src_path.clone(),
                        to: dst_path.clone(),
                        meta: meta_of(&attribution, Provenance::Unknown),
                    };
                    log_structural(&mut st, &ev);
                }
                Some(_) => {
                    // Source had only an unsaved first observation (a
                    // mount-created temp): correlate it onto dst now; the
                    // temp never gets a FileId.
                    st.pending.remove(&moved_nodeid);
                    let dst_size = Some(dst_new_stat.st_size.max(0) as u64);
                    if dst_new_kind.is_content()
                        && !st.skip_capture_for_path(&dst_path, false, dst_size)
                    {
                        if let Ok(bytes) = st.read_image(moved_nodeid) {
                            let new_proj = super::inodes::Projection {
                                hash: hash_image(&bytes),
                                size: bytes.len() as u64,
                                mode: dst_new_stat.st_mode,
                                kind: dst_new_kind,
                            };
                            let (prov, base) = st.episode_provenance(&content_attribution, &dst_path);
                            st.queue_upsert(
                                moved_nodeid,
dst_path.clone(),
                                bytes,
                                dst_new_kind == NodeKind::Symlink,
                                dst_new_stat.st_mode,
                                CaptureMeta {
                                    actor: content_attribution.actor.clone(),
                                    session: content_attribution.session.clone(),
                                    read_base: base,
                                    op_group: None,
                                    provenance: prov,
                                },
                                new_proj,
                            );
                        }
                    }
                }
                None => {
                    // Unobserved source into a new path: first observation.
                    let dst_size = Some(dst_new_stat.st_size.max(0) as u64);
                    if dst_new_kind.is_content()
                        && !st.skip_capture_for_path(&dst_path, false, dst_size)
                    {
                        if let Ok(bytes) = st.read_image(moved_nodeid) {
                            let new_proj = super::inodes::Projection {
                                hash: hash_image(&bytes),
                                size: bytes.len() as u64,
                                mode: dst_new_stat.st_mode,
                                kind: dst_new_kind,
                            };
                            let (prov, base) = st.episode_provenance(&attribution, &dst_path);
                            st.queue_upsert(
                                moved_nodeid,
                                dst_path.clone(),
                                bytes,
                                dst_new_kind == NodeKind::Symlink,
                                dst_new_stat.st_mode,
                                CaptureMeta {
                                    actor: attribution.actor.clone(),
                                    session: attribution.session.clone(),
                                    read_base: base,
                                    op_group: None,
                                    provenance: prov,
                                },
                                new_proj,
                            );
                        }
                    }
                }
            }
        }

        // No kernel-cache invalidation here: this rename was initiated by
        // the kernel's VFS rename machinery, which updates its own dcache
        // for both names as part of the request. Sending
        // FUSE_NOTIFY_INVAL_ENTRY for a parent from inside this handler
        // would deadlock: the kernel processes it by taking the parent's
        // `i_rwsem`, which this very request holds while it waits for the
        // daemon's reply (dispatch is single-threaded: the reply can
        // never come). Queued invalidations exist for changes the kernel
        // did not initiate (materialization writes, bypass drift).
        // Queued structural/content observations are committed by the
        // delivery loop, never inside this handler.
        let deliver = !st.outbox_is_empty();
        drop(st);
        if deliver {
            self.request_delivery();
        }
        Ok(())
    }

    /// Atomic `renameat2(RENAME_EXCHANGE)` between two existing entries.
    /// Neither inode is unlinked: both swap paths in `FuseState`.
    fn finish_rename_exchange(
        &self,
        mut st: std::sync::MutexGuard<'_, FuseState>,
        src_path: PathBuf,
        dst_path: PathBuf,
        pid: u32,
    ) -> io::Result<()> {
        let src_stat = st.backing.stat(&src_path, true).ok();
        let dst_stat = st.backing.stat(&dst_path, true).ok();
        let src_key = src_stat.as_ref().map(|s| (s.st_dev as u64, s.st_ino));
        let dst_key = dst_stat.as_ref().map(|s| (s.st_dev as u64, s.st_ino));

        st.backing
            .rename_flags(&src_path, &dst_path, libc::RENAME_EXCHANGE)?;

        if src_path == dst_path {
            return Ok(());
        }

        let dst_after_stat = st.backing.stat(&dst_path, true)?;
        let src_after_stat = st.backing.stat(&src_path, true)?;
        let dst_after_kind = NodeKind::from_mode(dst_after_stat.st_mode);
        let src_after_kind = NodeKind::from_mode(src_after_stat.st_mode);

        let src_nodeid = src_key.and_then(|k| st.by_key.get(&k).copied());
        let dst_nodeid = dst_key.and_then(|k| st.by_key.get(&k).copied());
        let src_old_proj = src_nodeid
            .and_then(|n| st.rec_of(n))
            .and_then(|r| r.projection.as_deref().cloned());
        let dst_old_proj = dst_nodeid
            .and_then(|n| st.rec_of(n))
            .and_then(|r| r.projection.as_deref().cloned());
        let src_last_writer = src_nodeid
            .and_then(|n| st.rec_of(n))
            .and_then(|r| r.last_writer.as_deref().cloned());
        let dst_last_writer = dst_nodeid
            .and_then(|n| st.rec_of(n))
            .and_then(|r| r.last_writer.as_deref().cloned());

        let attribution = st.attribute(pid);
        let is_daemon = st.is_daemon_task(pid);

        let (dst_moved_nodeid, src_moved_nodeid) =
            if src_nodeid.is_some() && src_nodeid == dst_nodeid {
                let n = src_nodeid.expect("checked Some");
                st.evict_fast_inode(n);
                st.evict_dir_fd(n);
                if let Some(rec) = st.inodes.get_mut(&n) {
                    rec.mode = dst_after_stat.st_mode;
                    rec.kind = dst_after_kind;
                    rec.observed = Some(Observed::from_stat(&dst_after_stat));
                }
                (n, n)
            } else {
                let dst_n =
                    move_inode_to_path(&mut st, src_nodeid, &src_path, &dst_path, &dst_after_stat);
                let src_n =
                    move_inode_to_path(&mut st, dst_nodeid, &dst_path, &src_path, &src_after_stat);
                match (
                    dst_after_kind == NodeKind::Directory,
                    src_after_kind == NodeKind::Directory,
                ) {
                    (true, true) => rewrite_subtree_paths_exchange(&mut st, &src_path, &dst_path),
                    (true, false) => rewrite_subtree_paths(&mut st, &src_path, &dst_path),
                    (false, true) => rewrite_subtree_paths(&mut st, &dst_path, &src_path),
                    (false, false) => {}
                }
                (dst_n, src_n)
            };

        if is_daemon {
            st.pending.remove(&dst_moved_nodeid);
            st.pending.remove(&src_moved_nodeid);
            if dst_after_kind.is_content() {
                let _ = st.resync_projection(dst_moved_nodeid);
            }
            if src_after_kind.is_content() {
                let _ = st.resync_projection(src_moved_nodeid);
            }
            drop(st);
            return Ok(());
        }

        // Non-daemon RENAME_EXCHANGE: emit upserts for whichever tracked
        // endpoints changed content/projection.
        for (moved_n, path, stat, kind, prev_proj_at_path, writer) in [
            (
                dst_moved_nodeid,
                dst_path,
                dst_after_stat,
                dst_after_kind,
                dst_old_proj,
                src_last_writer,
            ),
            (
                src_moved_nodeid,
                src_path,
                src_after_stat,
                src_after_kind,
                src_old_proj,
                dst_last_writer,
            ),
        ] {
            st.pending.remove(&moved_n);
            if kind.is_content() {
                match st.read_image(moved_n) {
                    Ok(bytes) => {
                        let new_proj = super::inodes::Projection {
                            hash: hash_image(&bytes),
                            size: bytes.len() as u64,
                            mode: stat.st_mode,
                            kind,
                        };
                        if prev_proj_at_path.as_ref() != Some(&new_proj) {
                            let content_attr = writer.unwrap_or_else(|| attribution.clone());
                            let (prov, base) = st.episode_provenance(&content_attr, &path);
                            st.queue_upsert(
                                moved_n,
                                path,
                                bytes,
                                kind == NodeKind::Symlink,
                                stat.st_mode,
                                CaptureMeta {
                                    actor: content_attr.actor.clone(),
                                    session: content_attr.session.clone(),
                                    read_base: base,
                                    op_group: None,
                                    provenance: prov,
                                },
                                new_proj,
                            );
                        }
                    }
                    Err(e) => {
                        warn!(
                            errno = e.raw_os_error(),
                            "rename_exchange: post-exchange image unreadable"
                        );
                    }
                }
            }
        }
        drop(st);
        self.request_delivery();
        Ok(())
    }

    pub fn forget(&self, ino: u64, nlookup: u64) {
        let mut st = state_lock(&self.state);
        if let Some(rec) = st.inodes.get_mut(&ino) {
            rec.nlookup = rec.nlookup.saturating_sub(nlookup);
        }
        // Live records persist for the mount lifetime (avoiding nodeid and
        // projection churn on re-lookup), but unlinked pathless records with
        // nlookup == 0 and no open handles can never be re-looked up and are
        // reaped immediately so build-time temp churn doesn't grow unboundedly.
        st.reap_dead_inode(ino);
    }

    // ------------------------------------------------------------------
    // xattr surface (no dirfd-relative syscall variant exists; the
    // /proc/self/fd magic-link path roots at the real directory)
    // ------------------------------------------------------------------

    pub fn getxattr(&self, ino: u64, name: &OsStr, size: u32) -> io::Result<XattrOut> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        // xattr has no dirfd-relative syscall: root at the /proc magic
        // link. The syscall path must be NUL-terminated.
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let name_c = c_os_str(name)?;
        let is_link = rec.kind == NodeKind::Symlink;
        let get = |buf: *mut libc::c_char, len: libc::size_t| -> libc::ssize_t {
            unsafe {
                if is_link {
                    libc::lgetxattr(full_c.as_ptr(), name_c.as_ptr(), buf.cast(), len)
                } else {
                    libc::getxattr(full_c.as_ptr(), name_c.as_ptr(), buf.cast(), len)
                }
            }
        };
        let n = get(std::ptr::null_mut(), 0);
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        if size == 0 {
            return Ok(XattrOut::Size(n as u32));
        }
        if n as u32 > size {
            return Err(err(libc::ERANGE));
        }
        let mut buf = vec![0u8; n as usize];
        let got = get(buf.as_mut_ptr() as *mut libc::c_char, n as libc::size_t);
        if got < 0 {
            return Err(io::Error::last_os_error());
        }
        buf.truncate(got as usize);
        Ok(XattrOut::Data(buf))
    }

    pub fn listxattr(&self, ino: u64, size: u32) -> io::Result<XattrOut> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let is_link = rec.kind == NodeKind::Symlink;
        let list = |buf: *mut libc::c_char, len: libc::size_t| -> libc::ssize_t {
            unsafe {
                if is_link {
                    libc::llistxattr(full_c.as_ptr(), buf.cast(), len)
                } else {
                    libc::listxattr(full_c.as_ptr(), buf.cast(), len)
                }
            }
        };
        let n = list(std::ptr::null_mut(), 0);
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        if size == 0 {
            return Ok(XattrOut::Size(n as u32));
        }
        if n as u32 > size {
            return Err(err(libc::ERANGE));
        }
        let mut buf = vec![0u8; n as usize];
        let got = list(buf.as_mut_ptr() as *mut libc::c_char, n as libc::size_t);
        if got < 0 {
            return Err(io::Error::last_os_error());
        }
        buf.truncate(got as usize);
        Ok(XattrOut::Data(buf))
    }

    pub fn setxattr(&self, ino: u64, name: &OsStr, value: &[u8], flags: libc::c_int) -> io::Result<()> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let name_c = c_os_str(name)?;
        let is_link = rec.kind == NodeKind::Symlink;
        let rc = unsafe {
            if is_link {
                libc::lsetxattr(
                    full_c.as_ptr(),
                    name_c.as_ptr(),
                    value.as_ptr() as *const libc::c_void,
                    value.len(),
                    flags,
                )
            } else {
                libc::setxattr(
                    full_c.as_ptr(),
                    name_c.as_ptr(),
                    value.as_ptr() as *const libc::c_void,
                    value.len(),
                    flags,
                )
            }
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn removexattr(&self, ino: u64, name: &OsStr) -> io::Result<()> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let name_c = c_os_str(name)?;
        let is_link = rec.kind == NodeKind::Symlink;
        let rc = unsafe {
            if is_link {
                libc::lremovexattr(full_c.as_ptr(), name_c.as_ptr())
            } else {
                libc::removexattr(full_c.as_ptr(), name_c.as_ptr())
            }
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Background passes (driven by the reconcile thread and by tests)
    // ------------------------------------------------------------------

    pub fn run_import_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_import_pass()?;
        self.drain()
    }

    pub fn run_reconcile_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_reconcile_pass()?;
        self.drain()
    }

    pub fn run_settle_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_settle_pass()?;
        self.drain()
    }

    pub fn run_deadline_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_deadline_pass()?;
        self.drain()
    }

    pub fn run_retry_pass(&self) -> io::Result<()> {
        FuseState::drain(&self.state)
    }

    /// Deliver queued observations through the sink. The state mutex is
    /// never held across a sink call: a blocking durable-store commit
    /// cannot stall filesystem responses (host requirement). Called by the
    /// delivery loop and unmount paths only, never by request handlers.
    pub fn drain(&self) -> io::Result<()> {
        FuseState::drain(&self.state)
    }

    /// Ask the delivery loop to drain the outbox; never blocks on delivery.
    fn request_delivery(&self) {
        let wake = state_lock(&self.state).delivery_wake.clone();
        wake.notify();
    }

    /// Runtime feedback hook (frozen §4.6 surface): record the exact
    /// committed typed projection (mask + crypto fingerprint) + revision
    /// for a repo-relative path, with the writer session when the commit
    /// was a successful save. State-mutex only — never acquires the
    /// delivery gate, the sink or capture; safe while the source worker
    /// waits on the Store thread.
    pub fn note_projection_committed(
        &self,
        path: &Path,
        projection: Option<CommittedProjection>,
        writer_session: Option<&str>,
    ) -> io::Result<()> {
        state_lock(&self.state).note_projection_committed(path, projection, writer_session);
        Ok(())
    }

    /// Whether the durable volatile ring currently mirrors `rel`
    /// (inspection/tests; §4.3).
    pub fn ring_contains(&self, rel: &Path) -> bool {
        state_lock(&self.state).ring_contains(rel)
    }

    /// Attach a notifier once the session exists (called by `mount`).
    pub fn set_notifier(&self, notifier: Notifier) {
        state_lock(&self.state).notifier = Some(notifier);
    }

    /// Shared stop flag (called by `mount`/`unmount`).
    pub fn stop_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        state_lock(&self.state).stop.clone()
    }
}

fn pread_into_vec(fd: &OwnedFd, offset: i64, size: u32, dst: &mut Vec<u8>) -> io::Result<()> {
    dst.clear();
    let cap = size as usize;
    if cap == 0 {
        return Ok(());
    }
    dst.reserve(cap);
    let n = loop {
        let rc = unsafe {
            libc::pread64(
                fd.as_raw_fd(),
                dst.as_mut_ptr() as *mut libc::c_void,
                cap as libc::size_t,
                offset,
            )
        };
        if rc >= 0 {
            break rc as usize;
        }
        let e = io::Error::last_os_error();
        if e.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(e);
    };
    // Safety: kernel initialized exactly `n` bytes (`n <= cap <= dst.capacity()`).
    unsafe {
        dst.set_len(n);
    }
    Ok(())
}

fn log_structural(st: &mut FuseState, event: &CaptureEvent) {
    if let Err(e) = st.emit_structural(event) {
        warn!(errno = e.raw_os_error(), "structural capture failed; retained for retry");
    }
}

/// Removes `path` from `nodeid`'s known path set after an unlink or overwrite
/// rename. If surviving hard links remain in `extra_paths`, one is promoted to
/// `primary_path` and the inode stays live in `by_key`; only when the last
/// known link disappears does the inode become pathless (`unlinked = true`).
fn remove_path_from_inode(
    st: &mut FuseState,
    nodeid: u64,
    key: Option<super::inodes::InoKey>,
    path: &Path,
) {
    st.evict_fast_inode(nodeid);
    st.evict_dir_fd(nodeid);
    let became_pathless = if let Some(rec) = st.inodes.get_mut(&nodeid) {
        rec.extra_paths.retain(|p| p != path);
        if rec.primary_path.as_deref() == Some(path) {
            rec.verified_clean = None;
            if !rec.extra_paths.is_empty() {
                let next_primary = rec.extra_paths.remove(0);
                rec.primary_path = Some(next_primary);
                rec.unlinked = false;
                false
            } else {
                rec.primary_path = None;
                rec.unlinked = true;
                rec.dirty = false;
                true
            }
        } else {
            false
        }
    } else {
        false
    };
    if became_pathless {
        if let Some(k) = key {
            if st.by_key.get(&k) == Some(&nodeid) {
                st.by_key.remove(&k);
            }
        }
        st.pending.remove(&nodeid);
    }
}

/// If `path` is a strict descendant of `old_prefix`, returns the rewritten
/// path under `new_prefix`. Uses component-wise `Path::strip_prefix` so
/// sibling names sharing a string prefix (e.g. `foo` vs `foobar`) never match.
fn rewrite_path_prefix(path: &Path, old_prefix: &Path, new_prefix: &Path) -> Option<PathBuf> {
    let rel = path.strip_prefix(old_prefix).ok()?;
    if rel.as_os_str().is_empty() {
        return None;
    }
    Some(new_prefix.join(rel))
}

/// Rewrites every cached descendant inode's `primary_path` and `extra_paths`
/// after a directory rename `old_prefix -> new_prefix`, and evicts their
/// fast-inode and dirfd caches.
fn rewrite_subtree_paths(st: &mut FuseState, old_prefix: &Path, new_prefix: &Path) {
    let mut affected: Vec<u64> = Vec::new();
    for (&nid, rec) in st.inodes.iter_mut() {
        let mut changed = false;
        if let Some(ref p) = rec.primary_path {
            if let Some(updated) = rewrite_path_prefix(p, old_prefix, new_prefix) {
                rec.primary_path = Some(updated);
                changed = true;
            }
        }
        for ep in rec.extra_paths.iter_mut() {
            if let Some(updated) = rewrite_path_prefix(ep, old_prefix, new_prefix) {
                *ep = updated;
                changed = true;
            }
        }
        if changed {
            rec.verified_clean = None;
            affected.push(nid);
        }
    }
    for nid in affected {
        st.evict_fast_inode(nid);
        st.evict_dir_fd(nid);
    }
}

/// Single-pass subtree path rewrite when two directories are atomically
/// swapped via `RENAME_EXCHANGE` (`dir_a <-> dir_b`).
fn rewrite_subtree_paths_exchange(st: &mut FuseState, dir_a: &Path, dir_b: &Path) {
    let mut affected: Vec<u64> = Vec::new();
    for (&nid, rec) in st.inodes.iter_mut() {
        let mut changed = false;
        if let Some(ref p) = rec.primary_path {
            if let Some(updated) = rewrite_path_prefix(p, dir_a, dir_b)
                .or_else(|| rewrite_path_prefix(p, dir_b, dir_a))
            {
                rec.primary_path = Some(updated);
                changed = true;
            }
        }
        for ep in rec.extra_paths.iter_mut() {
            if let Some(updated) = rewrite_path_prefix(ep, dir_a, dir_b)
                .or_else(|| rewrite_path_prefix(ep, dir_b, dir_a))
            {
                *ep = updated;
                changed = true;
            }
        }
        if changed {
            rec.verified_clean = None;
            affected.push(nid);
        }
    }
    for nid in affected {
        st.evict_fast_inode(nid);
        st.evict_dir_fd(nid);
    }
}

/// Updates (or registers) the `FuseState` inode record for an entry that moved
/// from `old_path` to `new_path` during a rename or exchange.
fn move_inode_to_path(
    st: &mut FuseState,
    existing_nodeid: Option<u64>,
    old_path: &Path,
    new_path: &Path,
    new_stat: &libc::stat,
) -> u64 {
    let new_kind = NodeKind::from_mode(new_stat.st_mode);
    if let Some(n) = existing_nodeid {
        st.evict_fast_inode(n);
        st.evict_dir_fd(n);
        if let Some(rec) = st.inodes.get_mut(&n) {
            let old_was_primary = rec
                .primary_path
                .as_deref()
                .map(|p| p == old_path)
                .unwrap_or(false);
            if old_was_primary {
                rec.primary_path = Some(new_path.to_path_buf());
            } else {
                // Renamed an extra (hard-link) name: move it in extras.
                rec.extra_paths.retain(|p| p != old_path);
                if !rec.extra_paths.iter().any(|p| p == new_path) {
                    rec.extra_paths.push(new_path.to_path_buf());
                }
            }
            rec.unlinked = false;
            rec.mode = new_stat.st_mode;
            rec.kind = new_kind;
            rec.observed = Some(Observed::from_stat(new_stat));
        }
        n
    } else {
        let n = st.alloc_nodeid(
            (new_stat.st_dev as u64, new_stat.st_ino),
            new_kind,
            new_stat.st_mode,
        );
        if let Some(rec) = st.inodes.get_mut(&n) {
            rec.primary_path = Some(new_path.to_path_buf());
            rec.observed = Some(Observed::from_stat(new_stat));
            rec.mode = new_stat.st_mode;
            rec.kind = new_kind;
        }
        n
    }
}

fn c_os_str(s: &OsStr) -> io::Result<CString> {
    CString::new(s.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in xattr name"))
}

fn node_kind_from_d_type(d_type: u8) -> NodeKind {
    match d_type {
        libc::DT_DIR => NodeKind::Directory,
        libc::DT_LNK => NodeKind::Symlink,
        libc::DT_REG => NodeKind::Regular,
        libc::DT_FIFO => NodeKind::Fifo,
        libc::DT_CHR => NodeKind::CharDevice,
        libc::DT_BLK => NodeKind::BlockDevice,
        libc::DT_SOCK => NodeKind::Socket,
        // DT_UNKNOWN: fstatat resolves it on lookup;Regular for now.
        _ => NodeKind::Regular,
    }
}

impl FuseAttr {
    fn to_fuser(&self) -> fuser::FileAttr {
        fuser::FileAttr {
            ino: self.ino,
            size: self.size,
            blocks: self.blocks,
            atime: self.atime,
            mtime: self.mtime,
            ctime: self.ctime,
            crtime: std::time::UNIX_EPOCH,
            kind: match self.kind {
                NodeKind::Regular => fuser::FileType::RegularFile,
                NodeKind::Directory => fuser::FileType::Directory,
                NodeKind::Symlink => fuser::FileType::Symlink,
                NodeKind::Fifo => fuser::FileType::NamedPipe,
                NodeKind::CharDevice => fuser::FileType::CharDevice,
                NodeKind::BlockDevice => fuser::FileType::BlockDevice,
                NodeKind::Socket => fuser::FileType::Socket,
            },
            perm: self.perm,
            nlink: self.nlink,
            uid: self.uid,
            gid: self.gid,
            rdev: self.rdev,
            blksize: self.blksize,
            flags: 0,
        }
    }
}

// ----------------------------------------------------------------------
// fuser adapter: thin reply mapping over the logic layer.
// ----------------------------------------------------------------------

impl Filesystem for FuseVfs {
    fn init(
        &mut self,
        _req: &Request<'_>,
        config: &mut KernelConfig,
    ) -> Result<(), libc::c_int> {
        // Negotiate high-performance FUSE capabilities supported by the kernel
        // without enabling FUSE_WRITEBACK_CACHE (§4.2 forbids writeback cache
        // to preserve exact writer-PID attribution and write boundaries).
        let wanted = [
            fuser::consts::FUSE_ASYNC_READ,
            fuser::consts::FUSE_BIG_WRITES,
            fuser::consts::FUSE_DO_READDIRPLUS,
            fuser::consts::FUSE_PARALLEL_DIROPS,
            fuser::consts::FUSE_CACHE_SYMLINKS,
            fuser::consts::FUSE_EXPLICIT_INVAL_DATA,
        ];
        for cap in wanted {
            let _ = config.add_capabilities(cap);
        }
        let _ = config.set_max_background(64);
        let _ = config.set_congestion_threshold(48);
        Ok(())
    }

    fn destroy(&mut self) {
        self.on_destroy();
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        match FuseVfs::lookup(self, parent, name) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) if errno_of(&e) == libc::ENOENT => {
                // Negative dentry cache (ino=0): prevents repeated round-trips
                // on `.gitignore`/`.rgignore`/header probes; invalidated by
                // the kernel automatically on creates/renames in `parent`.
                reply.entry(&NEG_ENTRY_TTL, &negative_file_attr(), 0);
            }
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        match FuseVfs::getattr(self, ino, fh) {
            Ok(attr) => reply.attr(&ENTRY_TTL, &attr.to_fuser()),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn setattr(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<std::time::SystemTime>,
        fh: Option<u64>,
        _crtime: Option<std::time::SystemTime>,
        _chgtime: Option<std::time::SystemTime>,
        _bkuptime: Option<std::time::SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        let sa = SetattrRequest {
            mode,
            uid,
            gid,
            size,
            atime: atime.map(time_or_now_to_request),
            mtime: mtime.map(time_or_now_to_request),
            fh,
            // ctime is kernel-managed on Linux; never settable (see setattr).
        };
        match FuseVfs::setattr(self, ino, &sa, req.pid()) {
            Ok(attr) => reply.attr(&ENTRY_TTL, &attr.to_fuser()),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        match FuseVfs::readlink(self, ino) {
            Ok(target) => reply.data(&target),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn mknod(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        reply: ReplyEntry,
    ) {
        match FuseVfs::mknod(self, parent, name, mode, umask, rdev, 0) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        match FuseVfs::mkdir(self, parent, name, mode, umask, req.pid()) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match FuseVfs::unlink(self, parent, name, false, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn rmdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match FuseVfs::unlink(self, parent, name, true, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        match FuseVfs::symlink(self, parent, link_name, target, req.pid()) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn rename(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        flags: u32,
        reply: ReplyEmpty,
    ) {
        match FuseVfs::rename_flags(self, parent, name, newparent, newname, flags, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn link(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        newparent: u64,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        match FuseVfs::link(self, ino, newparent, newname, req.pid()) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        match FuseVfs::open(self, ino, flags, req.pid()) {
            Ok(out) => reply.opened(out.fh, out.open_flags),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        match FuseVfs::read(self, fh, offset, size) {
            Ok(data) => reply.data(&data),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn write(
        &mut self,
        req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        match FuseVfs::write(self, fh, offset, data, write_flags, req.pid()) {
            Ok(n) => reply.written(n),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn flush(&mut self, _req: &Request<'_>, _ino: u64, fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        // FLUSH is deliberately not a capture boundary (§4.4); write-through
        // means the bytes are already on the backing file.
        match FuseVfs::flush(self, fh) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn release(
        &mut self,
        req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        match FuseVfs::release(self, fh, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn fsync(&mut self, req: &Request<'_>, _ino: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        match FuseVfs::fsync(self, fh, datasync, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        match FuseVfs::opendir(self, ino) {
            Ok(out) => reply.opened(
                out.fh,
                fuser::consts::FOPEN_CACHE_DIR | fuser::consts::FOPEN_KEEP_CACHE,
            ),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn readdir(&mut self, _req: &Request<'_>, _ino: u64, fh: u64, offset: i64, mut reply: ReplyDirectory) {
        match FuseVfs::readdir(self, fh, offset) {
            Ok(entries) => {
                for e in entries {
                    if reply.add(e.ino, e.offset, file_type_of(e.kind), &e.name) {
                        break; // buffer full
                    }
                }
                reply.ok();
            }
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn readdirplus(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectoryPlus,
    ) {
        if self.metrics_enabled {
            self.metrics.readdirplus.fetch_add(1, Ordering::Relaxed);
        }
        // `fuser` manages its own internal reply buffer size; fetch a modest
        // streaming batch and push into `reply`.
        let items = match self.readdirplus_batch(fh, offset, 4096, 152) {
            Ok(items) => items,
            Err(e) => {
                reply.error(errno_of(&e));
                return;
            }
        };
        for item in items {
            match item {
                ReaddirPlusItem::Dot { name, off } => {
                    let mut attr = negative_file_attr();
                    attr.kind = fuser::FileType::Directory;
                    if reply.add(0, off, &name, &Duration::ZERO, &attr, 0) {
                        break;
                    }
                }
                ReaddirPlusItem::Entry {
                    nodeid,
                    name,
                    off,
                    stat,
                } => {
                    let fuser_attr = FuseAttr::from_stat(nodeid, &stat).to_fuser();
                    if reply.add(nodeid, off, &name, &ENTRY_TTL, &fuser_attr, 0) {
                        break;
                    }
                }
            }
        }
        reply.ok();
    }

    fn releasedir(&mut self, _req: &Request<'_>, ino: u64, fh: u64, _flags: i32, reply: ReplyEmpty) {
        match FuseVfs::releasedir(self, ino, fh) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn fsyncdir(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, datasync: bool, reply: ReplyEmpty) {
        match FuseVfs::fsyncdir(self, ino, datasync) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match FuseVfs::statfs(self) {
            Ok(s) => reply.statfs(
                s.blocks,
                s.bfree,
                s.bavail,
                s.files,
                s.ffree,
                s.bsize,
                s.namelen,
                s.frsize,
            ),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn setxattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        name: &OsStr,
        value: &[u8],
        flags: i32,
        _position: u32,
        reply: ReplyEmpty,
    ) {
        match FuseVfs::setxattr(self, ino, name, value, flags) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn getxattr(&mut self, _req: &Request<'_>, ino: u64, name: &OsStr, size: u32, reply: ReplyXattr) {
        match FuseVfs::getxattr(self, ino, name, size) {
            Ok(XattrOut::Size(n)) => reply.size(n),
            Ok(XattrOut::Data(data)) => reply.data(&data),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn listxattr(&mut self, _req: &Request<'_>, ino: u64, size: u32, reply: ReplyXattr) {
        match FuseVfs::listxattr(self, ino, size) {
            Ok(XattrOut::Size(n)) => reply.size(n),
            Ok(XattrOut::Data(data)) => reply.data(&data),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn removexattr(&mut self, _req: &Request<'_>, ino: u64, name: &OsStr, reply: ReplyEmpty) {
        match FuseVfs::removexattr(self, ino, name) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn access(&mut self, _req: &Request<'_>, ino: u64, mask: i32, reply: ReplyEmpty) {
        match FuseVfs::access(self, ino, mask) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        match FuseVfs::create(self, parent, name, mode, umask, flags, req.pid()) {
            Ok(out) => reply.created(&ENTRY_TTL, &out.attr.to_fuser(), 0, out.fh, 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }
}

fn negative_file_attr() -> fuser::FileAttr {
    fuser::FileAttr {
        ino: 0,
        size: 0,
        blocks: 0,
        atime: std::time::UNIX_EPOCH,
        mtime: std::time::UNIX_EPOCH,
        ctime: std::time::UNIX_EPOCH,
        crtime: std::time::UNIX_EPOCH,
        kind: fuser::FileType::RegularFile,
        perm: 0,
        nlink: 0,
        uid: 0,
        gid: 0,
        rdev: 0,
        blksize: 0,
        flags: 0,
    }
}

fn time_or_now_to_request(t: TimeOrNow) -> TimespecRequest {
    match t {
        TimeOrNow::Now => TimespecRequest::Now,
        TimeOrNow::SpecificTime(ts) => TimespecRequest::Specific(ts),
    }
}

fn file_type_of(kind: NodeKind) -> fuser::FileType {
    match kind {
        NodeKind::Regular => fuser::FileType::RegularFile,
        NodeKind::Directory => fuser::FileType::Directory,
        NodeKind::Symlink => fuser::FileType::Symlink,
        NodeKind::Fifo => fuser::FileType::NamedPipe,
        NodeKind::CharDevice => fuser::FileType::CharDevice,
        NodeKind::BlockDevice => fuser::FileType::BlockDevice,
        NodeKind::Socket => fuser::FileType::Socket,
    }
}
