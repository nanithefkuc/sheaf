//! Save-cycle state machine for the Tier F backend (design §4.4).
//!
//! Write-through: `write()` lands on the backing file before the request is
//! answered; user bytes are never held only in daemon memory. Capture
//! points are the release of the last write-capable handle, `fsync`, and
//! the `capture.max_open_ms` deadline for long-lived writers — never
//! `FLUSH` alone, and never an intermediate truncate-then-write state.
//!
//! Serialization: mutations and capture *preparation* happen under one
//! state mutex — the exact image is read and the observation queued into
//! the outbox there. Sink *delivery* ([`FuseState::drain`]) runs with the state mutex released; only the sink
//! mutex is held across a (possibly blocking) durable-store commit, so filesystem responses can always
//! finish while the store commits (host requirement: the runtime may need
//! mount responses to finish a Store commit). A sink failure keeps the
//! exact observed bytes in the retry queue — an observation is never
//! dropped because the sink returned an error, permanent or not.
//!
//! First saves of files created through the mount are settle-delayed
//! (`capture.settle_ms`) so temp-swap renames can correlate them onto `dst`
//! before the temp ever receives a FileId downstream (§4.5 pattern 2).

use std::collections::{HashMap, VecDeque};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use fuser::Notifier;
use tracing::{debug, warn};

use crate::{CaptureEvent, CaptureMeta, CaptureOptions, CaptureSink, Provenance};
use crate::classifier::{Classifier, PathClass};
use crate::ring::RecoveryRing;
use super::CommittedProjection;
use sheaf_core::blob::BlobHash;
use sheaf_core::mask::Mask;

use super::backing::Backing;
use super::handles::{HandleSnapshot, HandleTable};
use super::inodes::{
    DirSnapshot, FuseAttr, InoKey, InodeRec, NodeKind, Observed, Projection, hash_image,
};
use super::provenance::{proc_starttime, proc_tgid, Attribution, AttributionCache};
use super::reconcile::state_lock;

/// Cap for the daemon-task TGID resolution cache ([`FuseState::is_daemon_task`]).
const DAEMON_TGID_CACHE_MAX: usize = 256;
/// Cap for cached directory fds used to speed up single-component `lookup`
/// `fstatat` calls without risking `EMFILE` on huge directory trees.
const DIR_FD_CACHE_MAX: usize = 256;

/// A settle-delayed first observation (new file created through the mount).
#[derive(Debug)]
pub struct PendingObs {
    pub due: Instant,
    /// Drift-originated first observation (bypass write / reconcile):
    /// attributed `offline` (§4.1), never to a through-the-mount session.
    pub drift: bool,
}

/// One queued kernel-cache invalidation (§4.7). `FUSE_NOTIFY_INVAL_ENTRY`
/// is processed by the kernel by taking the parent directory's `i_rwsem`;
/// an in-flight through-the-mount structural operation (rename, unlink,
/// …) holds exactly that lock while it waits for this daemon's reply, and
/// the dispatch loop is single-threaded. Sending an invalidation inline —
/// from inside a request handler, or from any context an in-flight
/// operation could be waiting on — can therefore deadlock the mount.
/// Requests only queue invalidations; [`FuseState::flush_invalidations`]
/// sends them from the background reconcile path with no lock held.
#[derive(Debug)]
pub enum InvalOp {
    /// `notify_inval_entry(parent_nodeid, name)`.
    Entry(u64, OsString),
    /// `notify_inval_inode(nodeid, offset, len)`.
    Inode(u64, i64, i64),
}

/// Commit metadata for a queued upsert: what to record once the sink
/// accepts the exact image.
#[derive(Debug)]
pub struct CaptureCommit {
    pub nodeid: u64,
    pub new_proj: Projection,
    /// Inode `write_gen` observed when this capture image was snapshotted.
    pub write_gen: u32,
}

/// Wakes the background delivery loop. Request handlers never deliver
/// inline: a handler blocked on the durable store commit would hold the
/// kernel's directory locks and the single dispatch thread while the store
/// thread performs filesystem operations through this same mount (its own
/// `.sheaf/` I/O, staging, materialization), which deadlocks. Handlers
/// queue the observation and signal; the delivery loop drains.
#[derive(Debug, Default)]
pub struct DeliveryWake {
    pending: Mutex<bool>,
    signal: Condvar,
}

impl DeliveryWake {
    /// Request a drain; never blocks on delivery.
    pub fn notify(&self) {
        *self.pending.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.signal.notify_one();
    }

    /// Sleep until a drain is requested or `timeout` elapses; consumes the
    /// request.
    pub fn wait(&self, timeout: Duration) {
        let guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let (mut guard, _) = self
            .signal
            .wait_timeout_while(guard, timeout, |pending| !*pending)
            .unwrap_or_else(|e| e.into_inner());
        *guard = false;
    }
}

/// One queued sink delivery. Structural events carry `commit: None`.
#[derive(Debug)]
pub struct OutboxItem {
    pub event: CaptureEvent,
    pub commit: Option<CaptureCommit>,
}

/// Committed typed projection state per repo-relative PATH (§4.6 served-
/// generation proof): the runtime feeds the exact committed fingerprint
/// (`CommittedProjection` — mask + crypto hash + size + kind/exec) and a
/// monotonic revision per commit through `note_projection_committed`.
#[derive(Clone, Debug, Default)]
pub struct PathMaskState {
    pub projection: Option<Arc<CommittedProjection>>,
    pub revision: u64,
}

/// One session/path read episode: the EARLIEST mask/revision served to
/// the session for that path. Hints survive handle close, unrelated probe
/// opens, other sessions' saves and undo/redo/rewind — they go `stale`
/// instead of being cleared. Only the saving session's episode ends on a
/// successful save.
#[derive(Clone, Debug)]
pub struct Episode {
    pub mask: Option<Arc<Mask>>,
    pub revision: u64,
    /// An external change landed since the episode's read (another
    /// session's save, bypass write, materialized undo): the episode no
    /// longer supports authority, but the retained mask is never lost.
    pub stale: bool,
}
/// Where a capture was triggered from, for provenance decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CaptureBoundary {
    /// Release of the last write-capable handle (§4.4 boundary).
    LastRelease,
    /// `fsync` (§4.4 boundary).
    Fsync,
    /// `capture.max_open_ms` deadline for long-lived writers (§4.4, §4.5 p9).
    Deadline,
}

/// Fast non-cryptographic hasher (FxHash-style) for internal FUSE lookup
/// tables keyed by kernel nodeids and local repo-relative paths.
#[derive(Default)]
struct FastHasher(u64);

impl std::hash::Hasher for FastHasher {
    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        let mut h = self.0;
        while bytes.len() >= 8 {
            let chunk = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
            h = (h.rotate_left(5) ^ chunk).wrapping_mul(K);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let chunk = u32::from_ne_bytes(bytes[..4].try_into().unwrap()) as u64;
            h = (h.rotate_left(5) ^ chunk).wrapping_mul(K);
            bytes = &bytes[4..];
        }
        for &b in bytes {
            h = (h.rotate_left(5) ^ b as u64).wrapping_mul(K);
        }
        self.0 = h;
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        self.0 = (self.0.rotate_left(5) ^ i).wrapping_mul(K);
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.write_u64(i as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

#[derive(Clone, Default, Debug)]
struct FastBuildHasher;

impl std::hash::BuildHasher for FastBuildHasher {
    type Hasher = FastHasher;

    #[inline]
    fn build_hasher(&self) -> FastHasher {
        FastHasher(0)
    }
}

type FastMap<K, V> = HashMap<K, V, FastBuildHasher>;

/// Number of shards for hot read-mostly FUSE lookup tables (`FastInodeTable`,
/// `PathMaskTable`, `EpisodeTable`, `ShardedAttrCache`) to eliminate cross-core
/// `RwLock` cache-line bouncing.
pub const FAST_SHARDS: usize = 16;

#[inline]
fn path_shard(path: &Path) -> usize {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in path.as_os_str().as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    (h as usize) & (FAST_SHARDS - 1)
}

/// 16-way sharded committed-projection table keyed by repo-relative `Path`,
/// allowing lock-free (off-`Mutex<FuseState>`) reads on hot `O_RDONLY` paths.
#[derive(Debug)]
pub struct PathMaskTable {
    shards: [RwLock<FastMap<PathBuf, PathMaskState>>; FAST_SHARDS],
}

impl PathMaskTable {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(FastMap::default())),
        }
    }

    pub fn has_committed(&self, path: &Path) -> bool {
        let idx = path_shard(path);
        self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(path)
            .is_some_and(|m| m.projection.is_some())
    }

    pub fn get_committed(&self, path: &Path) -> Option<(Arc<CommittedProjection>, u64)> {
        let idx = path_shard(path);
        self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(path)
            .and_then(|m| m.projection.as_ref().map(|p| (Arc::clone(p), m.revision)))
    }

    pub fn revision_of(&self, path: &Path) -> u64 {
        let idx = path_shard(path);
        self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(path)
            .map(|m| m.revision)
            .unwrap_or(0)
    }

    pub fn set(&self, path: PathBuf, projection: Option<CommittedProjection>) -> u64 {
        let idx = path_shard(&path);
        let mut guard = self.shards[idx].write().unwrap_or_else(|e| e.into_inner());
        let entry = guard.entry(path).or_default();
        entry.projection = projection.map(Arc::new);
        entry.revision = entry.revision.wrapping_add(1).max(1);
        entry.revision
    }

    pub fn seed_batch(&self, entries: Vec<(PathBuf, Option<CommittedProjection>)>) {
        if entries.is_empty() {
            return;
        }
        let mut by_shard: [Vec<(PathBuf, Option<CommittedProjection>)>; FAST_SHARDS] =
            std::array::from_fn(|_| Vec::new());
        for (p, proj) in entries {
            let idx = path_shard(&p);
            by_shard[idx].push((p, proj));
        }
        for (idx, bucket) in by_shard.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let mut guard = self.shards[idx].write().unwrap_or_else(|e| e.into_inner());
            guard.reserve(bucket.len());
            for (p, proj) in bucket {
                let entry = guard.entry(p).or_default();
                entry.projection = proj.map(Arc::new);
                entry.revision = entry.revision.wrapping_add(1).max(1);
            }
        }
    }
}

/// Inline-optimized per-path episode list: avoids heap-allocating a `Vec`
/// for the 99.9% case where a path has only a single active reader session.
#[derive(Debug)]
enum PathEpisodes {
    One(Arc<str>, Episode),
    Many(Vec<(Arc<str>, Episode)>),
}

impl PathEpisodes {
    fn record_if_absent(&mut self, session: &Arc<str>, mask: Arc<Mask>, revision: u64) {
        match self {
            PathEpisodes::One(s, _) if s.as_ref() == session.as_ref() => {}
            PathEpisodes::One(_, _) => {
                let prev = std::mem::replace(self, PathEpisodes::Many(Vec::with_capacity(2)));
                if let (PathEpisodes::One(s0, e0), PathEpisodes::Many(v)) = (prev, self) {
                    v.push((s0, e0));
                    v.push((
                        Arc::clone(session),
                        Episode {
                            mask: Some(mask),
                            revision,
                            stale: false,
                        },
                    ));
                }
            }
            PathEpisodes::Many(list) => {
                if !list.iter().any(|(s, _)| s.as_ref() == session.as_ref()) {
                    list.push((
                        Arc::clone(session),
                        Episode {
                            mask: Some(mask),
                            revision,
                            stale: false,
                        },
                    ));
                }
            }
        }
    }

    fn find(&self, session: &str) -> Option<&Episode> {
        match self {
            PathEpisodes::One(s, ep) => (s.as_ref() == session).then_some(ep),
            PathEpisodes::Many(list) => list
                .iter()
                .find(|(s, _)| s.as_ref() == session)
                .map(|(_, ep)| ep),
        }
    }

    fn mark_all_stale(&mut self) {
        match self {
            PathEpisodes::One(_, ep) => ep.stale = true,
            PathEpisodes::Many(list) => {
                for (_, ep) in list.iter_mut() {
                    ep.stale = true;
                }
            }
        }
    }

    /// Remove `session` and return true if no episodes remain.
    fn remove_session(&mut self, session: &str) -> bool {
        match self {
            PathEpisodes::One(s, _) => s.as_ref() == session,
            PathEpisodes::Many(list) => {
                list.retain(|(s, _)| s.as_ref() != session);
                list.is_empty()
            }
        }
    }

    /// Remove `session` (if any), mark all other sessions stale, and return
    /// true if no episodes remain.
    fn end_saving(&mut self, session: Option<&str>) -> bool {
        match self {
            PathEpisodes::One(s, ep) => {
                if session == Some(s.as_ref()) {
                    true
                } else {
                    ep.stale = true;
                    false
                }
            }
            PathEpisodes::Many(list) => {
                if let Some(sess) = session {
                    list.retain(|(s, _)| s.as_ref() != sess);
                }
                for (_, ep) in list.iter_mut() {
                    ep.stale = true;
                }
                list.is_empty()
            }
        }
    }

    fn retain_sessions(&mut self, mut keep: impl FnMut(&str) -> bool) -> bool {
        match self {
            PathEpisodes::One(s, _) => keep(s.as_ref()),
            PathEpisodes::Many(list) => {
                list.retain(|(s, _)| keep(s.as_ref()));
                !list.is_empty()
            }
        }
    }
}

/// 16-way sharded read-episode table (§4.6) keyed by repo-relative path so:
/// - `O_RDONLY` episode recording never contends on `Mutex<FuseState>`,
/// - single-session paths incur zero `Vec` heap allocations (`PathEpisodes::One`),
/// - `stale_path` and `end_saving` run in O(1) per path instead of O(total_episodes),
/// - exited `pid:<pid>:<starttime>` read-only tools (`rg`, `git`) can be reaped
///   periodically without unbounded memory growth.
#[derive(Debug)]
pub struct EpisodeTable {
    shards: [Mutex<FastMap<Arc<Path>, PathEpisodes>>; FAST_SHARDS],
}

impl EpisodeTable {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(FastMap::default())),
        }
    }

    /// Record the earliest read episode for `(session, path)` if none exists.
    /// Never overwrites or refreshes an existing (fresh or stale) episode.
    pub fn record_if_absent(
        &self,
        session: &Arc<str>,
        path: &Arc<Path>,
        mask: Arc<Mask>,
        revision: u64,
    ) {
        let idx = path_shard(path);
        let mut guard = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        match guard.get_mut(path.as_ref()) {
            Some(eps) => eps.record_if_absent(session, mask, revision),
            None => {
                guard.insert(
                    Arc::clone(path),
                    PathEpisodes::One(
                        Arc::clone(session),
                        Episode {
                            mask: Some(mask),
                            revision,
                            stale: false,
                        },
                    ),
                );
            }
        }
    }

    pub fn get(&self, session: &str, path: &Path) -> Option<Episode> {
        let idx = path_shard(path);
        let guard = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        guard.get(path).and_then(|eps| eps.find(session)).cloned()
    }

    pub fn is_overridden(
        &self,
        session: &str,
        path: &Path,
        current_revision: u64,
        current_mask: Option<&Mask>,
    ) -> bool {
        let idx = path_shard(path);
        let guard = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        guard
            .get(path)
            .and_then(|eps| eps.find(session))
            .is_some_and(|ep| {
                ep.stale
                    || ep.revision < current_revision
                    || ep.mask.as_deref() != current_mask
            })
    }

    pub fn stale_path(&self, path: &Path) {
        let idx = path_shard(path);
        let mut guard = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        if let Some(eps) = guard.get_mut(path) {
            eps.mark_all_stale();
        }
    }

    pub fn remove_session_on_path(&self, session: &str, path: &Path) {
        let idx = path_shard(path);
        let mut guard = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        let empty = guard
            .get_mut(path)
            .is_some_and(|eps| eps.remove_session(session));
        if empty {
            guard.remove(path);
        }
    }

    pub fn end_saving(&self, session: Option<&str>, path: &Path) {
        let idx = path_shard(path);
        let mut guard = self.shards[idx].lock().unwrap_or_else(|e| e.into_inner());
        let empty = guard
            .get_mut(path)
            .is_some_and(|eps| eps.end_saving(session));
        if empty {
            guard.remove(path);
        }
    }

    /// Reap episodes owned by synthetic `pid:<pid>:<starttime>` sessions whose
    /// process has already exited (Design §4.6: episodes end when a process
    /// exits). Explicit `SHEAF_SESSION` labels are never reaped here.
    pub fn reap_dead_pid_sessions(&self) {
        let mut alive_cache: HashMap<String, bool> = HashMap::new();
        for shard in &self.shards {
            let mut guard = shard.lock().unwrap_or_else(|e| e.into_inner());
            guard.retain(|_, eps| {
                eps.retain_sessions(|sess| {
                    let Some(rest) = sess.strip_prefix("pid:") else {
                        return true;
                    };
                    if let Some(&alive) = alive_cache.get(sess) {
                        return alive;
                    }
                    let alive = rest
                        .split_once(':')
                        .and_then(|(p, st)| Some((p.parse::<u32>().ok()?, st.parse::<u64>().ok()?)))
                        .is_some_and(|(pid, starttime)| proc_starttime(pid) == Some(starttime));
                    alive_cache.insert(sess.to_string(), alive);
                    alive
                })
            });
        }
    }
}

/// Verification state of a clean regular inode cached in [`FastInodeTable`].
#[derive(Clone, Debug)]
pub enum FastCleanState {
    /// Confirmed to have no committed projection (`.git/*`, volatile,
    /// untracked) at `expected_obs`. Needs zero `/proc` attribution or
    /// episode tracking on `O_RDONLY` opens.
    Untracked { expected_obs: Observed },
    /// Tracked file whose bytes at `expected_obs` were BLAKE3-verified equal
    /// to `committed` at `revision`.
    Verified {
        expected_obs: Observed,
        committed: Arc<CommittedProjection>,
        mask: Arc<Mask>,
        revision: u64,
    },
    /// Clean regular file discovered by `lookup`/`readdirplus` before import
    /// verified its content against `path_masks`. Cold `O_RDONLY` opens verify
    /// and promote on first `OP_READ` completely off `Mutex<FuseState>`.
    ColdUnverified,
}

/// Read-only fast-path snapshot for a clean regular inode. Shared across
/// FUSE worker threads under a sharded `RwLock` so `open(O_RDONLY)` on clean
/// files never contends on `Mutex<FuseState>` or a single global `RwLock`.
/// Evicted immediately on any write, truncate, mode change, unlink, rename,
/// bypass drift, or committed projection update.
#[derive(Clone, Debug)]
pub struct FastInode {
    pub path: Arc<Path>,
    /// Weak reference to the parent directory's cached `OwnedFd` so evicting
    /// the directory from `dir_fd_cache` closes the OS fd immediately instead
    /// of pinning thousands of fds across `FastInodeTable`.
    pub parent_dir_fd: Option<Weak<OwnedFd>>,
    pub c_name: Option<Arc<CStr>>,
    pub key: InoKey,
    pub state: FastCleanState,
    /// `true` once the kernel has served at least one `FUSE_READ` on this
    /// inode since mount (so `FOPEN_KEEP_CACHE` can serve warm opens with a
    /// stateless handle without opening a backing fd).
    pub page_cached: Arc<AtomicBool>,
    /// Monotonic generation bumped on every insert so a racing cold `OP_READ`
    /// verify can never promote stale state after a concurrent eviction.
    pub generation: u64,
}

/// 16-way sharded `FastInode` map keyed by `nodeid & 15`, paired with a 16-way
/// sharded `by_path` reverse index for O(1) `evict_by_path`.
///
/// Lock order invariant: whenever both tables are locked, `by_path` is ALWAYS
/// acquired strictly before `shards` (deadlock-free by construction).
#[derive(Debug)]
pub struct FastInodeTable {
    next_gen: AtomicU64,
    shards: [RwLock<FastMap<u64, FastInode>>; FAST_SHARDS],
    by_path: [RwLock<FastMap<Arc<Path>, Vec<u64>>>; FAST_SHARDS],
}

impl FastInodeTable {
    pub fn new() -> Self {
        Self {
            next_gen: AtomicU64::new(1),
            shards: std::array::from_fn(|_| RwLock::new(FastMap::default())),
            by_path: std::array::from_fn(|_| RwLock::new(FastMap::default())),
        }
    }

    pub fn get(&self, nodeid: u64) -> Option<FastInode> {
        let idx = (nodeid as usize) & (FAST_SHARDS - 1);
        self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&nodeid)
            .cloned()
    }

    /// Execute a closure while holding the shared shard read lock — avoids
    /// cloning `Arc<Path>`/`CString` on the ultra-hot `open(O_RDONLY)` path.
    pub fn with_entry<R>(&self, nodeid: u64, f: impl FnOnce(Option<&FastInode>) -> R) -> R {
        let idx = (nodeid as usize) & (FAST_SHARDS - 1);
        let guard = self.shards[idx].read().unwrap_or_else(|e| e.into_inner());
        f(guard.get(&nodeid))
    }

    pub fn contains(&self, nodeid: u64) -> bool {
        let idx = (nodeid as usize) & (FAST_SHARDS - 1);
        self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&nodeid)
    }

    pub fn is_same_gen(&self, nodeid: u64, expected_gen: u64) -> bool {
        let idx = (nodeid as usize) & (FAST_SHARDS - 1);
        self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&nodeid)
            .is_some_and(|e| e.generation == expected_gen)
    }

    pub fn insert(&self, nodeid: u64, mut entry: FastInode) {
        entry.generation = self.next_gen.fetch_add(1, Ordering::Relaxed);
        let p_idx = path_shard(&entry.path);
        let n_idx = (nodeid as usize) & (FAST_SHARDS - 1);
        let old_path = {
            let mut p_guard = self.by_path[p_idx].write().unwrap_or_else(|e| e.into_inner());
            let mut n_guard = self.shards[n_idx].write().unwrap_or_else(|e| e.into_inner());
            let list = p_guard.entry(Arc::clone(&entry.path)).or_default();
            if !list.contains(&nodeid) {
                list.push(nodeid);
            }
            let new_path = Arc::clone(&entry.path);
            n_guard
                .insert(nodeid, entry)
                .map(|old| old.path)
                .filter(|old| old.as_ref() != new_path.as_ref())
        };
        if let Some(old_p) = old_path {
            self.prune_by_path_if_gone(&old_p, nodeid);
        }
    }

    /// Insert `entry` (typically `ColdUnverified`) ONLY if `nodeid` is not
    /// already present (preserving an already-`Verified`/`Untracked` entry).
    pub fn insert_if_absent(&self, nodeid: u64, mut entry: FastInode) {
        let n_idx = (nodeid as usize) & (FAST_SHARDS - 1);
        if self.shards[n_idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&nodeid)
        {
            return;
        }
        entry.generation = self.next_gen.fetch_add(1, Ordering::Relaxed);
        let p_idx = path_shard(&entry.path);
        let mut p_guard = self.by_path[p_idx].write().unwrap_or_else(|e| e.into_inner());
        let mut n_guard = self.shards[n_idx].write().unwrap_or_else(|e| e.into_inner());
        if n_guard.contains_key(&nodeid) {
            return;
        }
        let list = p_guard.entry(Arc::clone(&entry.path)).or_default();
        if !list.contains(&nodeid) {
            list.push(nodeid);
        }
        n_guard.insert(nodeid, entry);
    }

    /// Upgrade an existing entry's state (e.g. `ColdUnverified` -> `Untracked`
    /// or `Verified`) ONLY if its generation still equals `expected_gen`.
    pub fn try_promote(
        &self,
        nodeid: u64,
        expected_gen: u64,
        new_state: FastCleanState,
        mark_page_cached: bool,
    ) -> bool {
        let n_idx = (nodeid as usize) & (FAST_SHARDS - 1);
        let mut n_guard = self.shards[n_idx].write().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = n_guard.get_mut(&nodeid) else {
            return false;
        };
        if entry.generation != expected_gen {
            return false;
        }
        entry.state = new_state;
        if mark_page_cached {
            entry.page_cached.store(true, Ordering::Release);
        }
        true
    }

    pub fn remove(&self, nodeid: u64) {
        let n_idx = (nodeid as usize) & (FAST_SHARDS - 1);
        let old_path = self.shards[n_idx]
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&nodeid)
            .map(|e| e.path);
        if let Some(p) = old_path {
            self.prune_by_path_if_gone(&p, nodeid);
        }
    }

    /// Evict every cached `FastInode` claiming `path` in O(1), returning the
    /// evicted nodeids.
    pub fn evict_by_path(&self, path: &Path) -> Vec<u64> {
        let p_idx = path_shard(path);
        let mut p_guard = self.by_path[p_idx].write().unwrap_or_else(|e| e.into_inner());
        let Some(nids) = p_guard.remove(path) else {
            return Vec::new();
        };
        for &nid in &nids {
            let n_idx = (nid as usize) & (FAST_SHARDS - 1);
            let mut n_guard = self.shards[n_idx].write().unwrap_or_else(|e| e.into_inner());
            if n_guard
                .get(&nid)
                .is_some_and(|e| e.path.as_ref() == path)
            {
                n_guard.remove(&nid);
            }
        }
        nids
    }

    fn prune_by_path_if_gone(&self, path: &Path, nodeid: u64) {
        let p_idx = path_shard(path);
        let n_idx = (nodeid as usize) & (FAST_SHARDS - 1);
        let mut p_guard = self.by_path[p_idx].write().unwrap_or_else(|e| e.into_inner());
        let n_guard = self.shards[n_idx].read().unwrap_or_else(|e| e.into_inner());
        if n_guard
            .get(&nodeid)
            .is_some_and(|e| e.path.as_ref() == path)
        {
            return;
        }
        let empty = if let Some(list) = p_guard.get_mut(path) {
            list.retain(|&id| id != nodeid);
            list.is_empty()
        } else {
            false
        };
        if empty {
            p_guard.remove(path);
        }
    }
}

/// 16-way sharded `AttributionCache` keyed by `pid & 15` to eliminate
/// cross-core `RwLock` cache-line contention during parallel `open()`.
#[derive(Debug)]
pub struct ShardedAttrCache {
    shards: [RwLock<AttributionCache>; FAST_SHARDS],
}

impl ShardedAttrCache {
    pub fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(AttributionCache::new())),
        }
    }

    pub fn attribute(&self, pid: u32) -> Attribution {
        if pid == 0 {
            return Attribution::default();
        }
        let idx = (pid as usize) & (FAST_SHARDS - 1);
        if let Some(attr) = self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get_cached_fresh(pid)
        {
            return attr;
        }
        self.shards[idx]
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .attribute(pid)
    }

    /// Zero-allocation lookup of the caller's session key (`Arc<str>`) for
    /// hot `O_RDONLY` paths.
    pub fn session_arc(&self, pid: u32) -> Option<Arc<str>> {
        if pid == 0 {
            return None;
        }
        let idx = (pid as usize) & (FAST_SHARDS - 1);
        if let Some(sess) = self.shards[idx]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get_session_fresh(pid)
        {
            return sess;
        }
        self.shards[idx]
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .session_arc(pid)
    }
}

/// The whole Tier F mutable state. One instance per mount, guarded by a
/// single mutex; the sink lives behind its own mutex inside it so sink
/// delivery can happen without holding the state mutex (see module docs).
pub struct FuseState {
    pub root: PathBuf,
    pub backing: Arc<Backing>,
    pub options: CaptureOptions,
    sink: Arc<Mutex<Box<dyn CaptureSink>>>,
    pub notifier: Option<Notifier>,
    /// nodeid -> record.
    pub inodes: HashMap<u64, InodeRec>,
    /// (dev, ino) -> nodeid.
    pub by_key: HashMap<InoKey, u64>,
    pub handles: HandleTable,
    next_nodeid: u64,
    /// nodeid -> settle-delayed first observation.
    pub pending: HashMap<u64, PendingObs>,
    /// The single delivery FIFO: every queued observation in image-time
    /// order. [`FuseState::drain`] delivers from the head under a serialized
    /// delivery gate; a failed delivery is restored to the head and the
    /// tail keeps its order. Never dropped, never reordered.
    outbox: VecDeque<OutboxItem>,
    /// Serialized delivery gate: covers taking the FIFO head, the sink
    /// callback and the commit/restore, so concurrent drains cannot
    /// interleave or reorder deliveries.
    delivery_gate: Arc<Mutex<()>>,
    /// Drain requests from request handlers to the delivery loop.
    pub delivery_wake: Arc<DeliveryWake>,
    /// PID of the mounting daemon process (0 = not set, e.g. logic-layer
    /// use in tests): operations from this PID are daemon materialisation
    /// (§4.7) and skip blocking sink delivery.
    pub daemon_pid: u32,
    /// Resolved thread-group identities for daemon-materialisation
    /// detection ([`FuseState::is_daemon_task`]): pid ->
    /// (PID-start time, TGID), FIFO-capped.
    daemon_tgid_cache: HashMap<u32, (u64, u32)>,
    daemon_tgid_order: Vec<u32>,
    /// Live path classification (git ignores, `.sheaf/ignore`, litter):
    /// rooted at the pinned backing alias, never the visible root.
    classifier: Classifier,
    /// Durable bounded volatile ring at `<alias>/.sheaf/volatile/ring`
    /// (§4.3): eligible volatile bytes are mirrored here, never emitted
    /// as Sheets. Held under its own mutex so ring disk I/O runs outside
    /// `Mutex<FuseState>`.
    ring: Arc<Mutex<RecoveryRing>>,
    /// Coalesced pending volatile bytes awaiting off-lock ring insertion.
    ring_outbox: std::collections::BTreeMap<PathBuf, Vec<u8>>,
    /// Pinned backing root alias (`/proc/<pid>/fd/<dirfd>`), validated
    /// against the backing dirfd at construction. All classifier/ring
    /// pathname metadata IO resolves through it directly to the real
    /// backing tree — never through the visible-root overmount.
    alias_root: PathBuf,
    /// repo-relative path -> committed mask state (runtime-fed, 16-way sharded
    /// for off-`Mutex<FuseState>` `O_RDONLY` verification).
    pub path_masks: Arc<PathMaskTable>,
    /// Reverse index of paths currently associated with `InodeRec::verified_clean`
    /// so `note_projection_committed` invalidates them in O(1) instead of scanning
    /// all inodes.
    verified_by_path: HashMap<PathBuf, Vec<u64>>,
    /// Bounded cache of open backing directory fds (`nodeid -> fd`) so
    /// `lookup(parent, name)` can use single-component `fstatat(dir_fd, name)`.
    dir_fd_cache: HashMap<u64, Arc<OwnedFd>>,
    dir_fd_by_path: HashMap<PathBuf, Arc<OwnedFd>>,
    dir_fd_order: VecDeque<(u64, PathBuf)>,
    /// Sharded read-only mirror of clean inodes for contention-free
    /// `open(O_RDONLY)` across parallel FUSE worker threads.
    pub fast_inodes: Arc<FastInodeTable>,
    /// Shared read-only mirror of cached directory paths + dirfds for
    /// contention-free `lookup(parent, name)`.
    pub fast_dirs: Arc<RwLock<HashMap<u64, (PathBuf, Arc<OwnedFd>)>>>,
    /// Sharded read episodes (§4.6): repo-relative path -> earliest per-session
    /// read episode, accessible without `Mutex<FuseState>`.
    pub episodes: Arc<EpisodeTable>,
    /// Litter path -> first observation time (§4.3 grace window).
    litter_first_seen: HashMap<PathBuf, Instant>,
    pub attr_cache: Arc<ShardedAttrCache>,
    pub import_done: bool,
    /// fh -> streaming directory handle (shared outside `Mutex<FuseState>`
    /// via per-handle `Mutex<DirSnapshot>` so directory reads don't stall
    /// unrelated FUSE traffic).
    pub dir_snaps: Arc<RwLock<HashMap<u64, Arc<Mutex<DirSnapshot>>>>>,
    /// Queued kernel-cache invalidations (§4.7); drained by
    /// [`FuseState::flush_invalidations`] — never sent inline (see
    /// [`InvalOp`]).
    pending_inval: Vec<InvalOp>,
    pub root_nodeid: u64,
    pub stop: Arc<AtomicBool>,
    /// Rate-limit repeated delivery-failure warnings while the same FIFO head
    /// stays blocked, preventing unbounded daemon log growth.
    last_delivery_warn: Option<Instant>,
    suppressed_delivery_warns: u64,
}

impl FuseState {
    /// Open the backing dirfd (before any mount) and build initial state.
    pub fn new(root: &Path, options: CaptureOptions, sink: Box<dyn CaptureSink>) -> io::Result<Self> {
        let backing = Arc::new(Backing::open(root)?);
        // Empty relative path = the dirfd itself (c_path maps "" to ".");
        // a literal "." component is rejected by the containment check.
        let st = backing.stat(Path::new(""), false)?;
        let key: InoKey = (st.st_dev as u64, st.st_ino);
        let mut inodes = HashMap::new();
        let mut root_rec = InodeRec::new(1, key, NodeKind::Directory, st.st_mode);
        // The root inode's path is the empty relative path (the dirfd
        // itself; `c_path` maps "" to "."). Without it the root record is
        // pathless, and the kernel's first attribute fetch on mount
        // traversal (getattr on nodeid 1) answers ENOENT, failing every
        // path resolution under the root. Reconcile removals skip the root
        // nodeid explicitly, so the empty primary_path is never mistaken
        // for a vanished path.
        root_rec.primary_path = Some(PathBuf::new());
        root_rec.observed = Some(Observed::from_stat(&st));
        inodes.insert(1u64, root_rec);
        let mut by_key = HashMap::new();
        by_key.insert(key, 1u64);
        // Pinned backing alias: /proc/<pid>/fd/<dirfd> is a magic link
        // resolving directly to the real backing directory, never through
        // the (future) overmount. Validate dev/ino against the dirfd
        // before classifier/ring pathname IO trusts it.
        let alias = PathBuf::from(format!(
            "/proc/{}/fd/{}",
            std::process::id(),
            backing.dirfd().as_raw_fd()
        ));
        {
            use std::os::unix::fs::MetadataExt;
            let alias_meta = std::fs::metadata(&alias).map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("pinned backing alias unavailable: {e}"),
                )
            })?;
            if alias_meta.dev() as u64 != st.st_dev || alias_meta.ino() != st.st_ino {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "pinned backing alias does not resolve to the backing root",
                ));
            }
        }
        let classifier = Classifier::with_pinned_backing_root(&alias, &options);
        let ring = Arc::new(Mutex::new(RecoveryRing::new(
            alias.join(".sheaf").join("volatile").join("ring"),
            &options,
        )?));
        Ok(Self {
            root: root.to_path_buf(),
            backing,
            options,
            sink: Arc::new(Mutex::new(sink)),
            notifier: None,
            inodes,
            by_key,
            handles: HandleTable::new(),
            next_nodeid: 2,
            pending: HashMap::new(),
            outbox: VecDeque::new(),
            delivery_gate: Arc::new(Mutex::new(())),
            delivery_wake: Arc::new(DeliveryWake::default()),
            daemon_pid: 0,
            daemon_tgid_cache: HashMap::new(),
            daemon_tgid_order: Vec::new(),
            classifier,
            ring,
            ring_outbox: std::collections::BTreeMap::new(),
            alias_root: alias,
            path_masks: Arc::new(PathMaskTable::new()),
            verified_by_path: HashMap::new(),
            dir_fd_cache: HashMap::new(),
            dir_fd_by_path: HashMap::new(),
            dir_fd_order: VecDeque::new(),
            fast_inodes: Arc::new(FastInodeTable::new()),
            fast_dirs: Arc::new(RwLock::new(HashMap::new())),
            episodes: Arc::new(EpisodeTable::new()),
            litter_first_seen: HashMap::new(),
            attr_cache: Arc::new(ShardedAttrCache::new()),
            import_done: false,
            dir_snaps: Arc::new(RwLock::new(HashMap::new())),
            pending_inval: Vec::new(),
            root_nodeid: 1,
            stop: Arc::new(AtomicBool::new(false)),
            last_delivery_warn: None,
            suppressed_delivery_warns: 0,
        })
    }

    // ------------------------------------------------------------------
    // Path / node helpers
    // ------------------------------------------------------------------

    /// Repo-relative path of an inode. Root maps to the empty path (the
    /// dirfd itself). Pathless inodes yield `ENOENT`.
    pub fn path_of(&self, nodeid: u64) -> io::Result<PathBuf> {
        if nodeid == self.root_nodeid {
            return Ok(PathBuf::new());
        }
        let rec = self
            .inodes
            .get(&nodeid)
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EINVAL))?;
        rec.primary_path
            .clone()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::ENOENT))
    }

    /// Join a kernel-supplied name under a parent relative path.
    pub fn join_name(parent: &Path, name: &OsStr) -> PathBuf {
        if parent.as_os_str().is_empty() {
            PathBuf::from(name)
        } else {
            parent.join(name)
        }
    }

    pub(crate) fn alloc_nodeid(&mut self, key: InoKey, kind: NodeKind, mode: u32) -> u64 {
        if let Some(&n) = self.by_key.get(&key) {
            // Backing filesystems (e.g. ext4) may immediately reuse a freed
            // inode number after unlink/rmdir. Never alias a freshly created
            // entry onto an unlinked record whose `primary_path` was cleared.
            if !self.inodes.get(&n).map(|r| r.unlinked).unwrap_or(true) {
                return n;
            }
        }
        let nodeid = self.next_nodeid;
        self.next_nodeid = self.next_nodeid.wrapping_add(1).max(2);
        self.inodes
            .insert(nodeid, InodeRec::new(nodeid, key, kind, mode));
        self.by_key.insert(key, nodeid);
        nodeid
    }

    pub fn rec_of(&self, nodeid: u64) -> Option<&InodeRec> {
        self.inodes.get(&nodeid)
    }

    /// True when `rec` can be removed from `self.inodes` without losing any
    /// live kernel reference or tracked projection:
    /// 1. Unlinked, pathless, `nlookup == 0`, no open handles or pending work.
    /// 2. Live, `nlookup == 0`, no open handles/pending/projection/dirty state,
    ///    and every known path is hard-ignored or ring-excluded (e.g. `target/`,
    ///    `.git/`, `.sheaf/views/`). Such inodes never carry Sheets or
    ///    projections, so reaping them on `FORGET` keeps `self.inodes` bounded
    ///    by the tracked tree rather than build-directory size.
    fn is_reapable_inode(&self, nodeid: u64, rec: &InodeRec) -> bool {
        if nodeid == self.root_nodeid
            || rec.nlookup > 0
            || rec.writable_handles > 0
            || self.pending.contains_key(&nodeid)
            || self.handles.any_on(nodeid).is_some()
            || self
                .dir_snaps
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .any(|s| s.lock().unwrap_or_else(|e| e.into_inner()).nodeid == nodeid)
        {
            return false;
        }
        if rec.unlinked && rec.primary_path.is_none() && rec.extra_paths.is_empty() {
            return true;
        }
        if rec.projection.is_some() || rec.verified_clean.is_some() || rec.dirty {
            return false;
        }
        let is_dir = rec.kind == NodeKind::Directory;
        let primary_ignored = rec
            .primary_path
            .as_deref()
            .is_some_and(|p| self.skip_capture_for_path_cached(p, is_dir, None));
        primary_ignored
            && rec
                .extra_paths
                .iter()
                .all(|p| self.skip_capture_for_path_cached(p, is_dir, None))
    }

    fn maybe_shrink_inode_tables(&mut self) {
        let len = self.inodes.len();
        if self.inodes.capacity() > 4096 && self.inodes.capacity() > len.saturating_mul(4) {
            let target = len.saturating_mul(2).max(1024);
            self.inodes.shrink_to(target);
        }
        let key_len = self.by_key.len();
        if self.by_key.capacity() > 4096 && self.by_key.capacity() > key_len.saturating_mul(4) {
            let target = key_len.saturating_mul(2).max(1024);
            self.by_key.shrink_to(target);
        }
    }

    /// Reaps `nodeid` from `inodes` (and `by_key`, if still pointing at it)
    /// when [`Self::is_reapable_inode`] holds. Live tracked inodes are always
    /// retained to avoid nodeid/projection churn.
    pub(crate) fn reap_dead_inode(&mut self, nodeid: u64) -> bool {
        let Some(rec) = self.inodes.get(&nodeid) else {
            return false;
        };
        if !self.is_reapable_inode(nodeid, rec) {
            return false;
        }
        let key = rec.key;
        self.inodes.remove(&nodeid);
        if self.by_key.get(&key) == Some(&nodeid) {
            self.by_key.remove(&key);
        }
        self.evict_fast_inode(nodeid);
        self.evict_dir_fd(nodeid);
        self.maybe_shrink_inode_tables();
        true
    }

    /// Sweeps any reapable inodes (dead unlinked inodes and forgotten
    /// ignored/ring-excluded inodes) and shrinks sparse inode tables so
    /// `self.inodes` stays bounded by tracked tree size across heavy builds.
    pub(crate) fn reap_dead_inodes(&mut self) -> usize {
        let dead: Vec<u64> = self
            .inodes
            .iter()
            .filter_map(|(&nodeid, rec)| self.is_reapable_inode(nodeid, rec).then_some(nodeid))
            .collect();
        let count = dead.len();
        for nodeid in dead {
            if let Some(rec) = self.inodes.remove(&nodeid) {
                if self.by_key.get(&rec.key) == Some(&nodeid) {
                    self.by_key.remove(&rec.key);
                }
                self.evict_fast_inode(nodeid);
                self.evict_dir_fd(nodeid);
            }
        }
        self.maybe_shrink_inode_tables();
        count
    }

    /// Narrow internal accessor for the sibling `vfs` module: whether the
    /// runtime has fed a committed fingerprint for this repo-relative path
    /// (§4.6 read-time served-generation check).
    pub(crate) fn has_committed_projection(&self, path: &Path) -> bool {
        self.path_masks.has_committed(path)
    }

    pub(crate) fn committed_projection_for(&self, path: &Path) -> Option<(Arc<CommittedProjection>, u64)> {
        self.path_masks.get_committed(path)
    }

    /// Batch-seed initial committed projections before `reconcile_loop` begins
    /// its startup import pass (eliminating startup seeding races).
    pub fn seed_committed_projections(&mut self, entries: Vec<(PathBuf, Option<CommittedProjection>)>) {
        self.path_masks.seed_batch(entries);
    }

    fn build_fast_inode(
        &self,
        path: &Path,
        parent_dir_fd_override: Option<Weak<OwnedFd>>,
        key: InoKey,
        state: FastCleanState,
        page_cached: bool,
    ) -> FastInode {
        let parent_dir_fd = parent_dir_fd_override.or_else(|| {
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .and_then(|p| self.dir_fd_by_path.get(p).map(Arc::downgrade))
        });
        let c_name = path
            .file_name()
            .and_then(|n| CString::new(n.as_bytes()).ok())
            .map(Arc::<CStr>::from);
        FastInode {
            path: Arc::from(path),
            parent_dir_fd,
            c_name,
            key,
            state,
            page_cached: Arc::new(AtomicBool::new(page_cached)),
            generation: 0,
        }
    }

    /// Register a clean regular inode in `FastInodeTable` as `ColdUnverified`
    /// if not already cached (e.g. from `lookup` / `readdirplus`). Checks
    /// `contains` first to avoid any heap allocation or `Weak::clone` atomic
    /// traffic when already present.
    pub(crate) fn register_fast_cold_if_clean(
        &self,
        nodeid: u64,
        parent_dir_fd: Option<&Weak<OwnedFd>>,
    ) {
        if self.fast_inodes.contains(nodeid) {
            return;
        }
        let Some(rec) = self.inodes.get(&nodeid) else {
            return;
        };
        if rec.kind != NodeKind::Regular
            || rec.dirty
            || rec.daemon_pending
            || rec.unlinked
            || rec.writable_handles > 0
        {
            return;
        }
        let Some(path) = rec.primary_path.as_deref() else {
            return;
        };
        let fi = self.build_fast_inode(
            path,
            parent_dir_fd.cloned(),
            rec.key,
            FastCleanState::ColdUnverified,
            false,
        );
        self.fast_inodes.insert_if_absent(nodeid, fi);
    }

    pub(crate) fn record_verified_clean(
        &mut self,
        nodeid: u64,
        obs: Observed,
        committed: Arc<CommittedProjection>,
        revision: u64,
        from_fuse_read: bool,
    ) {
        let (paths, fast_entry) = match self.inodes.get_mut(&nodeid) {
            Some(rec) if !rec.dirty && !rec.daemon_pending && !rec.unlinked && rec.writable_handles == 0 => {
                rec.verified_clean = Some(Box::new((obs.clone(), (*committed).clone())));
                let mut ps = Vec::with_capacity(1 + rec.extra_paths.len());
                if let Some(p) = &rec.primary_path {
                    ps.push(p.clone());
                }
                ps.extend(rec.extra_paths.iter().cloned());
                let fast = if rec.kind == NodeKind::Regular {
                    rec.primary_path.as_ref().map(|p| (p.clone(), rec.key))
                } else {
                    None
                };
                (ps, fast)
            }
            _ => return,
        };
        if let Some((p, key)) = fast_entry {
            let already_cached = self.fast_inodes.with_entry(nodeid, |opt| {
                opt.is_some_and(|fi| fi.page_cached.load(Ordering::Acquire))
            });
            let mask = Arc::new(committed.mask.clone());
            let fi = self.build_fast_inode(
                &p,
                None,
                key,
                FastCleanState::Verified {
                    expected_obs: obs,
                    committed,
                    mask,
                    revision,
                },
                from_fuse_read || already_cached,
            );
            self.fast_inodes.insert(nodeid, fi);
        }
        for p in paths {
            let list = self.verified_by_path.entry(p).or_default();
            if !list.contains(&nodeid) {
                list.push(nodeid);
            }
        }
    }

    pub(crate) fn evict_fast_inode(&self, nodeid: u64) {
        self.fast_inodes.remove(nodeid);
    }

    pub(crate) fn record_fast_untracked(
        &self,
        nodeid: u64,
        path: PathBuf,
        key: InoKey,
        obs: Observed,
        page_cached: bool,
    ) {
        let fi = self.build_fast_inode(
            &path,
            None,
            key,
            FastCleanState::Untracked { expected_obs: obs },
            page_cached,
        );
        self.fast_inodes.insert(nodeid, fi);
    }

    pub(crate) fn cached_dir_fd(&self, nodeid: u64) -> Option<Arc<OwnedFd>> {
        self.dir_fd_cache.get(&nodeid).cloned()
    }

    pub(crate) fn cache_dir_fd(&mut self, nodeid: u64, path: PathBuf, fd: Arc<OwnedFd>) {
        if nodeid == self.root_nodeid {
            return;
        }
        if self.dir_fd_cache.contains_key(&nodeid) {
            self.dir_fd_cache.insert(nodeid, fd.clone());
            // Replace any stale path for `nodeid` in `dir_fd_by_path` and
            // `dir_fd_order` so renamed directories never leak old fds.
            for (id, old_path) in &mut self.dir_fd_order {
                if *id == nodeid {
                    if *old_path != path {
                        self.dir_fd_by_path.remove(old_path);
                        *old_path = path.clone();
                    }
                    break;
                }
            }
            self.dir_fd_by_path.insert(path.clone(), fd.clone());
            self.fast_dirs
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(nodeid, (path, fd));
            return;
        }
        while self.dir_fd_cache.len() >= DIR_FD_CACHE_MAX {
            if let Some((old_id, old_path)) = self.dir_fd_order.pop_front() {
                self.dir_fd_cache.remove(&old_id);
                self.dir_fd_by_path.remove(&old_path);
                self.fast_dirs
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&old_id);
            } else {
                break;
            }
        }
        self.dir_fd_cache.insert(nodeid, fd.clone());
        self.dir_fd_by_path.insert(path.clone(), fd.clone());
        self.dir_fd_order.push_back((nodeid, path.clone()));
        self.fast_dirs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(nodeid, (path, fd));
    }

    pub(crate) fn evict_dir_fd(&mut self, nodeid: u64) {
        if self.dir_fd_cache.remove(&nodeid).is_some() {
            self.dir_fd_order.retain(|(id, p)| {
                if *id == nodeid {
                    self.dir_fd_by_path.remove(p);
                    false
                } else {
                    true
                }
            });
            self.fast_dirs
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&nodeid);
        }
    }

    /// Narrow internal accessor for the sibling `vfs` module: volatile ring
    /// membership for inspection (§4.3).
    pub(crate) fn ring_contains(&self, rel: &Path) -> bool {
        self.ring_outbox.contains_key(rel)
            || self
                .ring
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(rel)
    }

    /// Flush all queued and coalesced volatile ring entries outside the state mutex.
    pub(crate) fn flush_ring(state: &Mutex<FuseState>, force_all: bool) {
        // Serialize taking the outbox with writing it: two drainers must
        // not publish an older image after a newer one.
        let gate = state_lock(state).delivery_gate.clone();
        let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
        let (ring, mut items) = {
            let mut st = state_lock(state);
            let items = std::mem::take(&mut st.ring_outbox);
            (st.ring.clone(), items)
        };
        let mut r = ring.lock().unwrap_or_else(|e| e.into_inner());
        while let Some((path, bytes)) = items.pop_first() {
            if let Err(e) = r.insert(&path, &bytes) {
                warn!(errno = e.raw_os_error(), "volatile ring insert failed; retaining updates");
                drop(r);
                let mut st = state_lock(state);
                st.ring_outbox.entry(path).or_insert(bytes);
                for (path, bytes) in items {
                    st.ring_outbox.entry(path).or_insert(bytes);
                }
                return;
            }
        }
        let flush_res = if force_all {
            r.flush_all()
        } else {
            r.flush_coalesced()
        };
        if let Err(e) = flush_res {
            warn!(errno = e.raw_os_error(), "volatile ring coalesced flush failed");
        }
    }

    /// nodeid for a repo-relative path (used for invalidation lookups;
    /// O(n) scan, only needed for structural bypass-change invalidation).
    pub fn nodeid_of_path(&self, path: &Path) -> Option<u64> {
        if path.as_os_str().is_empty() {
            return Some(self.root_nodeid);
        }
        self.inodes
            .values()
            .find(|r| r.primary_path.as_deref() == Some(path))
            .map(|r| r.nodeid)
    }

    // ------------------------------------------------------------------
    // Attribution
    // ------------------------------------------------------------------

    pub fn attribute(&mut self, pid: u32) -> Attribution {
        self.attr_cache.attribute(pid)
    }

    /// Whether a FUSE request pid belongs to the mounting daemon process
    /// (§4.7 materialisation detection). The kernel reports the CALLING
    /// TASK's pid — for a spawned thread that is its TID, not the process
    /// TGID (fs/fuse `req.c`: `pid_nr_ns(task_pid(current), …)`) — so a
    /// thread's identity is resolved to its thread group through
    /// `/proc/<pid>/status` and cached per (pid, PID-start time): PID
    /// reuse cannot serve a stale group. Unresolvable pids are not the
    /// daemon (fail toward capture, the safe direction).
    pub fn is_daemon_task(&mut self, pid: u32) -> bool {
        if self.daemon_pid == 0 || pid == 0 {
            return false;
        }
        if pid == self.daemon_pid {
            return true;
        }
        let Some(starttime) = proc_starttime(pid) else {
            return false;
        };
        if let Some(&(s, tgid)) = self.daemon_tgid_cache.get(&pid) {
            if s == starttime {
                return tgid == self.daemon_pid;
            }
            self.daemon_tgid_cache.remove(&pid);
            self.daemon_tgid_order.retain(|p| *p != pid);
        }
        let tgid = proc_tgid(pid).unwrap_or(0);
        self.daemon_tgid_cache.insert(pid, (starttime, tgid));
        self.daemon_tgid_order.push(pid);
        while self.daemon_tgid_order.len() > DAEMON_TGID_CACHE_MAX {
            if let Some(old) = self.daemon_tgid_order.first().copied() {
                self.daemon_tgid_order.remove(0);
                self.daemon_tgid_cache.remove(&old);
            }
        }
        tgid == self.daemon_pid
    }

    // ------------------------------------------------------------------
    // Image reads
    // ------------------------------------------------------------------

    /// Read the exact content image of an inode: whole file via the backing
    /// path (or via a live handle fd when pathless), symlink target bytes
    /// for symlinks.
    pub fn read_image(&self, nodeid: u64) -> io::Result<Vec<u8>> {
        let rec = self
            .rec_of(nodeid)
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EINVAL))?;
        match rec.kind {
            NodeKind::Regular => {
                if let Some(path) = &rec.primary_path {
                    self.backing.read_whole(path)
                } else {
                    let fd = self
                        .handles
                        .any_fd_on(nodeid)
                        .ok_or_else(|| io::Error::from_raw_os_error(libc::EIO))?;
                    read_fd_whole(fd.as_raw_fd())
                }
            }
            NodeKind::Symlink => {
                let path = rec
                    .primary_path
                    .as_ref()
                    .ok_or_else(|| io::Error::from_raw_os_error(libc::EIO))?;
                self.backing.readlink(path)
            }
            _ => Err(io::Error::from_raw_os_error(libc::EINVAL)),
        }
    }

    /// Re-stat an inode through the backing path: updates mode/kind/observed
    /// and reports liveness. `Ok(false)` means the path vanished.
    pub fn refresh_stat(&mut self, nodeid: u64) -> io::Result<bool> {
        let Some(path) = self.rec_of(nodeid).and_then(|r| r.primary_path.clone()) else {
            return Ok(false);
        };
        let stat = match self.backing.stat(&path, true) {
            Ok(s) => s,
            Err(e) if e.raw_os_error() == Some(libc::ENOENT) => return Ok(false),
            Err(e) => return Err(e),
        };
        if let Some(rec) = self.inodes.get_mut(&nodeid) {
            rec.mode = stat.st_mode;
            rec.kind = NodeKind::from_mode(stat.st_mode);
            rec.observed = Some(Observed::from_stat(&stat));
        }
        Ok(true)
    }

    /// Hard-ignored subtrees (`.git`, `.sheaf`) pass through safely but are
    /// never captured (§4.3).
    pub fn path_hard_ignored(path: &Path) -> bool {
        path.components()
            .any(|c| c.as_os_str() == ".git" || c.as_os_str() == ".sheaf")
    }

    /// The pinned backing root alias (`/proc/<pid>/fd/<dirfd>`).
    pub(crate) fn alias_root(&self) -> &Path {
        &self.alias_root
    }

    /// True when the delivery FIFO currently has no queued events.
    pub(crate) fn outbox_is_empty(&self) -> bool {
        self.outbox.is_empty() && self.ring_outbox.is_empty()
    }

    /// Refresh root-level ignore rules (`mtime` check on `.gitignore`,
    /// `.git/info/exclude`, `.sheaf/ignore`, global excludes).
    pub(crate) fn refresh_classifier_rules(&mut self) {
        self.classifier.refresh_root_rules();
    }

    /// True when `path` is excluded from BOTH Sheets and the volatile recovery
    /// ring without refreshing root rule files first (caller already refreshed).
    pub(crate) fn skip_capture_for_path_cached(
        &self,
        path: &Path,
        is_dir: bool,
        file_size: Option<u64>,
    ) -> bool {
        if Self::path_hard_ignored(path) {
            return true;
        }
        match self.classifier.classify(&self.alias_root.join(path), is_dir) {
            PathClass::HardIgnored => true,
            PathClass::Volatile => {
                if self.classifier.ring_excluded(path) {
                    return true;
                }
                if let Some(sz) = file_size {
                    if sz > self.options.max_volatile_file_bytes {
                        return true;
                    }
                }
                false
            }
            PathClass::Tracked | PathClass::Litter => false,
        }
    }

    /// Refresh root ignore rules and return `true` when `path` is excluded
    /// from BOTH Sheets and the volatile recovery ring (hard-ignored, or
    /// git-ignored and either under `volatile.exclude` or larger than
    /// `max_volatile_file_bytes`). Checking this before `read_image`/`hash_image`
    /// avoids reading and BLAKE3-hashing build artifacts (e.g.
    /// `target/llvm-cov-target/*.profraw`) while holding `Mutex<FuseState>`.
    pub(crate) fn skip_capture_for_path(
        &mut self,
        path: &Path,
        is_dir: bool,
        file_size: Option<u64>,
    ) -> bool {
        if Self::path_hard_ignored(path) {
            return true;
        }
        self.classifier.refresh_root_rules();
        self.skip_capture_for_path_cached(path, is_dir, file_size)
    }

    fn event_hard_ignored(event: &CaptureEvent) -> bool {
        match event {
            CaptureEvent::Upsert { path, .. } => Self::path_hard_ignored(path),
            CaptureEvent::Remove { path, .. } => Self::path_hard_ignored(path),
            CaptureEvent::Rename { from, to, .. } => {
                Self::path_hard_ignored(from) || Self::path_hard_ignored(to)
            }
            CaptureEvent::Mkdir { path, .. } => Self::path_hard_ignored(path),
        }
    }

    // ------------------------------------------------------------------
    // Mutation marks
    // ------------------------------------------------------------------

    /// Mark an inode after a through-the-mount write landed.
    pub fn mark_write(&mut self, nodeid: u64, attribution: Attribution, daemon: bool, except_fh: Option<u64>) {
        // Every other handle on this inode loses its read-base binding
        // immediately, and every reader's episode on the path goes stale
        // (retained, never cleared).
        self.note_external_change(nodeid, except_fh);
        self.evict_fast_inode(nodeid);
        if let Some(rec) = self.inodes.get_mut(&nodeid) {
            rec.verified_clean = None;
            rec.last_writer = Some(Box::new(attribution));
            if daemon {
                // §4.7: daemon materialization write through the visible
                // path — the planner already knows; resync the projection
                // at the next trigger without re-capturing.
                rec.daemon_pending = true;
            } else {
                rec.dirty = true;
                rec.write_gen = rec.write_gen.wrapping_add(1);
            }
        }
    }

    /// Mark an inode after truncate/setattr-size landed.
    pub fn mark_truncate(&mut self, nodeid: u64, except_fh: Option<u64>) {
        self.note_external_change(nodeid, except_fh);
        self.evict_fast_inode(nodeid);
        if let Some(rec) = self.inodes.get_mut(&nodeid) {
            rec.verified_clean = None;
            rec.dirty = true;
            rec.write_gen = rec.write_gen.wrapping_add(1);
        }
    }

    /// Mark an inode after a mode change (mode is part of the projection,
    /// so exec-bit changes are captured).
    pub fn mark_mode(&mut self, nodeid: u64, mode: u32) {
        self.evict_fast_inode(nodeid);
        if let Some(rec) = self.inodes.get_mut(&nodeid) {
            rec.verified_clean = None;
            rec.mode = mode;
            rec.write_gen = rec.write_gen.wrapping_add(1);
            rec.dirty = true;
        }
    }

    // ------------------------------------------------------------------
    // §4.6 read tracking: served generations and episodes
    // ------------------------------------------------------------------

    /// An external change landed on an inode (through-the-mount write,
    /// bypass write, materialization): every other handle's view becomes
    /// ambiguous immediately, and every reader's episode on ALL the
    /// inode's known paths (hard-link aliases included) goes stale —
    /// retained, never cleared.
    pub fn note_external_change(&mut self, nodeid: u64, except_fh: Option<u64>) {
        self.handles.mark_external_changes(nodeid, except_fh);
        if let Some(rec) = self.rec_of(nodeid) {
            let mut paths: Vec<PathBuf> = Vec::new();
            if let Some(p) = &rec.primary_path {
                paths.push(p.clone());
            }
            paths.extend(rec.extra_paths.iter().cloned());
            for p in paths {
                self.stale_episodes_on_path(&p);
            }
        }
    }

    fn stale_episodes_on_path(&mut self, path: &Path) {
        self.episodes.stale_path(path);
    }

    /// Bind-or-validate a served read (§4.6): `served_hash`/`served_size`/
    /// `served_executable` describe the exact image bytes THIS read
    /// returned (one snapshot — never a second read after serving).
    ///
    /// Binds the handle only when the served snapshot matches the path's
    /// committed fingerprint exactly, no pending/ambiguous mutation
    /// exists, the mask is Some, and no older/stale episode overrides.
    /// Subsequent reads on a bound handle compare against the ORIGINAL
    /// fingerprint and mark ambiguity on mismatch — the old binding is
    /// never refreshed. A refused check is never retried (a probe can
    /// never bless). The earliest session episode is created once at bind
    /// and never renewed by probes or partial reads.
    pub fn bind_or_validate_read(
        &mut self,
        fh: u64,
        served_hash: BlobHash,
        served_size: u64,
        served_executable: bool,
        observed: Option<Observed>,
    ) {
        /// What the served read decided for this handle.
        enum Action {
            /// Nothing to do (refused handle, or validation passed).
            None,
            /// The handle served the committed generation: bind.
            Bind(Arc<CommittedProjection>, u64, PathBuf, Option<String>),
            /// A bound handle served different bytes: generation changed.
            Ambiguous,
            /// First check ran and refused: consume it (never retried).
            Consume,
        }
        let action = {
            let Some(h) = self.handles.get(fh) else { return };
            if h.served_checked {
                // Already checked (recorded or refused): never retried.
                match h.served_projection.as_ref() {
                    Some(orig) => {
                        // Validate against the ORIGINAL committed
                        // fingerprint; never refresh the binding.
                        let mismatch = orig.hash != served_hash
                            || orig.size != served_size
                            || orig.executable != served_executable
                            || orig.is_symlink;
                        if mismatch {
                            Action::Ambiguous
                        } else {
                            Action::None
                        }
                    }
                    // Refused: never retried, never blessed.
                    None => Action::None,
                }
            } else {
                // First check against a committed fingerprint.
                let Some(path) = self.rec_of(h.nodeid).and_then(|r| r.primary_path.clone()) else {
                    // Pathless inode: nothing to check against; the check
                    // is not consumed.
                    return;
                };
                let Some((committed, revision)) = self.path_masks.get_committed(&path) else {
                    // No committed fingerprint: nothing to check against;
                    // the check is not consumed (a later read after the
                    // runtime feeds the path may bind).
                    return;
                };
                let clean = self
                    .rec_of(h.nodeid)
                    .map(|r| !r.dirty && !r.daemon_pending && !r.unlinked)
                    .unwrap_or(false);
                if !clean {
                    // Pending/ambiguous mutation: refuse, consume.
                    Action::Consume
                } else {
                    // Episode override: an older/stale episode blocks the
                    // bind (it wins later as Hint with the old base).
                    let overridden = match h.attribution.session.as_deref() {
                        Some(s) => self.episodes.is_overridden(
                            s,
                            &path,
                            revision,
                            Some(&committed.mask),
                        ),
                        None => false,
                    };
                    if overridden {
                        Action::Consume
                    } else if committed.hash != served_hash
                        || committed.size != served_size
                        || committed.executable != served_executable
                        || committed.is_symlink
                    {
                        // Served bytes are not the committed image: refuse.
                        Action::Consume
                    } else {
                        Action::Bind(committed, revision, path, h.attribution.session.clone())
                    }
                }
            }
        };
        match action {
            Action::None => {}
            Action::Ambiguous => {
                if let Some(h) = self.handles.get_mut(fh) {
                    // Generation changed under a bound handle: the view is
                    // ambiguous; the old binding is never refreshed.
                    h.external_change = true;
                }
            }
            Action::Consume => {
                if let Some(h) = self.handles.get_mut(fh) {
                    h.served_checked = true;
                }
            }
            Action::Bind(committed, revision, path, session) => {
                let mut bound_nodeid = None;
                if let Some(h) = self.handles.get_mut(fh) {
                    h.served_projection = Some((*committed).clone());
                    h.served_checked = true;
                    bound_nodeid = Some(h.nodeid);
                }
                if let (Some(nid), Some(obs)) = (bound_nodeid, observed) {
                    self.record_verified_clean(nid, obs, Arc::clone(&committed), revision, true);
                }
                // Earliest session episode: created once, never renewed.
                if let Some(session) = session {
                    let sess_arc: Arc<str> = Arc::from(session);
                    let path_arc: Arc<Path> = Arc::from(path.as_path());
                    let mask_arc = Arc::new(committed.mask.clone());
                    self.episodes
                        .record_if_absent(&sess_arc, &path_arc, mask_arc, revision);
                }
            }
        }
    }

    /// Checks whether an `O_RDONLY` open of `nodeid` at `path` with observed
    /// stat `obs` can safely reuse the kernel page cache (`FOPEN_KEEP_CACHE`)
    /// without violating §4.6 read-proof integrity.
    ///
    /// Returns `(keep_cache, verified_projection_to_bind)`:
    /// * If the path has a committed projection: returns `(true, Some(proj))`
    ///   ONLY when `rec.verified_clean` already proved the exact bytes at `obs`
    ///   match the current committed projection (and no stale/older episode
    ///   conflicts).
    /// * If the path has NO committed projection (e.g. `.git/` or untracked):
    ///   returns `(true, None)` when `rec.observed == Some(obs)` and `!rec.dirty`.
    pub fn check_open_keep_cache(
        &mut self,
        nodeid: u64,
        path: &Path,
        obs: &Observed,
        session: Option<&str>,
    ) -> (bool, Option<CommittedProjection>) {
        let Some(rec) = self.inodes.get(&nodeid) else {
            return (false, None);
        };
        if rec.dirty || rec.writable_handles > 0 {
            return (false, None);
        }
        match self.path_masks.get_committed(path) {
            Some((committed, revision)) => {
                let verified = rec
                    .verified_clean
                    .as_deref()
                    .is_some_and(|(v_obs, v_proj)| v_obs == obs && v_proj == committed.as_ref());
                if !verified {
                    return (false, None);
                }
                let committed_clone = (*committed).clone();
                if let Some(sess) = session {
                    let sess_arc: Arc<str> = Arc::from(sess);
                    let path_arc: Arc<Path> = Arc::from(path);
                    let mask_arc = Arc::new(committed_clone.mask.clone());
                    self.episodes
                        .record_if_absent(&sess_arc, &path_arc, mask_arc, revision);
                }
                (true, Some(committed_clone))
            }
            None => {
                // No committed projection: safe to keep page cache if stat is unchanged.
                let unchanged = rec.observed.as_ref().is_some_and(|o| o == obs);
                (unchanged, None)
            }
        }
    }

    /// Runtime feedback hook (state-mutex-only; never acquires the
    /// delivery gate, the sink or capture): record the exact committed
    /// typed projection + revision for a repo-relative path.
    /// `writer_session: Some` (a successful save) ends only that
    /// session's episode for the path; `None` (materialized
    /// undo/redo/rewind) marks every episode on the path stale —
    /// retained, never cleared.
    pub fn note_projection_committed(
        &mut self,
        path: &Path,
        projection: Option<CommittedProjection>,
        writer_session: Option<&str>,
    ) {
        self.path_masks.set(path.to_path_buf(), projection);
        // Any committed projection change invalidates cached verified-clean
        // proofs and FastInode entries on inodes claiming this path in O(1).
        for nid in self.fast_inodes.evict_by_path(path) {
            if let Some(rec) = self.inodes.get_mut(&nid) {
                rec.verified_clean = None;
            }
        }
        if let Some(nodeids) = self.verified_by_path.remove(path) {
            for nid in nodeids {
                self.fast_inodes.remove(nid);
                if let Some(rec) = self.inodes.get_mut(&nid) {
                    rec.verified_clean = None;
                }
            }
        }
        match writer_session {
            Some(s) => {
                self.episodes.remove_session_on_path(s, path);
            }
            None => {
                self.episodes.stale_path(path);
            }
        }
    }

    /// Episode bookkeeping for a captured content save: the saving
    /// session's episode ends; every other session's episode on the path
    /// goes stale — retained, never cleared.
    pub fn end_saving_episode(&mut self, session: Option<&str>, path: &Path) {
        self.episodes.end_saving(session, path);
    }

    // ------------------------------------------------------------------
    // Provenance
    // ------------------------------------------------------------------

    /// §4.6 provenance + read base. `Authoritative` requires the exact
    /// actually returned snapshot: the triggering handle bound at read
    /// time (served bytes verified against the committed fingerprint),
    /// wrote, saw no external change while open, and at LastRelease no
    /// other write-capable handle remains — and the served fingerprint
    /// still equals the CURRENT committed fingerprint. Never a None-base
    /// Authoritative.
    ///
    /// Episode semantics: binds are REFUSED at read time when an
    /// older/stale episode exists, so a bound handle here never carries
    /// an overriding episode — an older episode's Hint always wins for
    /// handles that did not bind. A path-scoped external change (another
    /// handle's write, bypass, materialization) marks the handle
    /// ambiguous instead, failing its binding; the writer's OWN write
    /// through the reading handle is not an external change to that
    /// handle's view. Any remaining episode (stale or fresh) yields
    /// `Hint` with the earliest retained mask; else `Unknown`.
    pub fn decide_provenance(
        &self,
        nodeid: u64,
        trigger: Option<&HandleSnapshot>,
        boundary: CaptureBoundary,
        attribution: &Attribution,
        path: &Path,
    ) -> (Provenance, Option<Mask>) {
        // 1. Handle binding: exact served snapshot, still matching the
        // current committed fingerprint, nonempty base.
        if let Some(t) = trigger {
            let committed = self.path_masks.get_committed(path);
            let release_ok = boundary != CaptureBoundary::LastRelease
                || self
                    .rec_of(nodeid)
                    .map(|r| r.writable_handles == 0)
                    .unwrap_or(false);
            let matches_current = t.served_projection.as_ref().is_some_and(|sp| {
                committed
                    .as_ref()
                    .is_some_and(|(cp, _)| cp.as_ref() == sp)
            });
            let bound = t.writable
                && t.read_seen
                && t.wrote
                && !t.external_change
                && release_ok
                && matches_current;
            if bound {
                if let Some(sp) = &t.served_projection {
                    return (Provenance::Authoritative, Some(sp.mask.clone()));
                }
            }
        }
        // 2. Episode evidence (any state — stale episodes were the reason
        // a bind was refused): Hint with the earliest retained mask.
        if let Some(session) = &attribution.session {
            if let Some(ep) = self.episodes.get(session, path) {
                return (Provenance::Hint, ep.mask.as_deref().cloned());
            }
        }
        (Provenance::Unknown, None)
    }

    /// Episode-based provenance for a save attributed to `attribution` at
    /// repo-relative `path`: Hint with the earliest retained episode mask
    /// when the writer session has read evidence for the path, else
    /// Unknown with no base.
    pub fn episode_provenance(
        &self,
        attribution: &Attribution,
        path: &Path,
    ) -> (Provenance, Option<Mask>) {
        if let Some(session) = &attribution.session {
            if let Some(ep) = self.episodes.get(session, path) {
                return (Provenance::Hint, ep.mask.as_deref().cloned());
            }
        }
        (Provenance::Unknown, None)
    }

    // ------------------------------------------------------------------
    // Capture pipeline
    // ------------------------------------------------------------------

    /// Capture trigger (prepare phase). Caller holds the lock. Reads the
    /// exact image, queues the observation for sink delivery and records
    /// the generation; the sink call itself happens in [`FuseState::drain`]
    /// on the delivery loop with the state lock released (§4.4: the image
    /// is fixed at the capture point; request handlers never wait on
    /// delivery, see [`DeliveryWake`]).
    pub fn capture_inode(
        &mut self,
        nodeid: u64,
        trigger: Option<HandleSnapshot>,
        boundary: CaptureBoundary,
        // Reconciliation drift capture: attribute `offline` (§4.1).
        drift: bool,
    ) -> io::Result<()> {
        // Daemon materialization writes: resync projection, never emit.
        if self
            .rec_of(nodeid)
            .map(|r| r.daemon_pending)
            .unwrap_or(false)
        {
            self.resync_projection(nodeid)?;
            return Ok(());
        }
        let Some(rec) = self.rec_of(nodeid) else {
            return Ok(());
        };
        if !rec.dirty
            || rec.unlinked
            || !rec.kind.is_content()
            || rec.primary_path.is_none()
        {
            // Nothing to capture: unchanged, gone, pathless, or contentless.
            if let Some(r) = self.inodes.get_mut(&nodeid) {
                r.dirty = false;
            }
            return Ok(());
        }
        let new_since_mount = rec.new_since_mount && rec.projection.is_none();
        let base = rec.projection.as_deref().cloned();
        let path = rec
            .primary_path
            .clone()
            .ok_or_else(|| io::Error::from_raw_os_error(libc::ENOENT))?;

        if self.skip_capture_for_path(&path, false, None) {
            // Pass-through operation excluded from Sheets and the volatile ring
            // (§4.3: `.git/`, `.sheaf/`, or git-ignored heavy trees like `target/`):
            // skip before stat/read/hash so ignored build/test I/O incurs zero
            // capture read/hash overhead under `Mutex<FuseState>`.
            self.pending.remove(&nodeid);
            if let Some(r) = self.inodes.get_mut(&nodeid) {
                r.dirty = false;
            }
            return Ok(());
        }

        // Fresh stat: liveness plus current mode/kind (records assigned via
        // readdir can carry placeholder metadata). A vanished inode has
        // nothing to capture; delivery is handled by Remove/reconcile.
        if !self.refresh_stat(nodeid)? {
            if let Some(r) = self.inodes.get_mut(&nodeid) {
                r.dirty = false;
            }
            return Ok(());
        }
        let (kind, mode, observed_size) = {
            let r = self.rec_of(nodeid).unwrap();
            (r.kind, r.mode, r.observed.as_ref().map(|o| o.size))
        };

        if self.skip_capture_for_path_cached(&path, false, observed_size) {
            // Oversized git-ignored file (> `max_volatile_file_bytes`): skip
            // before reading or hashing the file contents.
            self.pending.remove(&nodeid);
            if let Some(r) = self.inodes.get_mut(&nodeid) {
                r.dirty = false;
            }
            return Ok(());
        }

        if new_since_mount {
            // First save of a mount-created file: settle-delay so a
            // temp-swap rename can correlate it onto dst first (§4.5 p2).
            // Defer reading and hashing until `emit_pending` runs after the
            // settle window (avoids double read+hash on every created file).
            let due = Instant::now() + Duration::from_millis(self.options.settle_ms);
            self.pending.insert(nodeid, PendingObs { due, drift: false });
            if let Some(r) = self.inodes.get_mut(&nodeid) {
                r.dirty = false;
            }
            debug!(nodeid, "capture deferred to settle window");
            return Ok(());
        }

        // Exact image at trigger time.
        let bytes = self.read_image(nodeid)?;
        let new_proj = Projection {
            hash: hash_image(&bytes),
            size: bytes.len() as u64,
            mode,
            kind,
        };
        if base.as_ref() == Some(&new_proj) {
            // No net change (rewritten identically, or metadata-only touch).
            if let Some(r) = self.inodes.get_mut(&nodeid) {
                r.dirty = false;
                r.last_capture = Some(Instant::now());
            }
            return Ok(());
        }

        let attribution = if drift && trigger.is_none() {
            Attribution {
                actor: Some("offline".into()),
                session: None,
            }
        } else {
            trigger
                .as_ref()
                .map(|t| t.attribution.clone())
                .or_else(|| {
                    self.rec_of(nodeid)
                        .and_then(|r| r.last_writer.as_deref().cloned())
                })
                .unwrap_or_default()
        };
        let (provenance, read_base) =
            self.decide_provenance(nodeid, trigger.as_ref(), boundary, &attribution, &path);

        let meta = CaptureMeta {
            actor: attribution.actor,
            session: attribution.session,
            read_base,
            op_group: None,
            provenance,
        };
        self.queue_upsert(
            nodeid,
            path,
            bytes,
            kind == NodeKind::Symlink,
            mode,
            meta,
            new_proj,
        );
        // The image is exact at trigger time: clear the dirty mark now; a
        // write landing while the observation is in flight re-marks dirty
        // and is captured at its own trigger (release/fsync/deadline/
        // reconcile), so nothing is dropped.
        if let Some(r) = self.inodes.get_mut(&nodeid) {
            r.dirty = false;
        }
        Ok(())
    }

    /// Queue an Upsert observation. Caller holds the lock; delivery and
    /// the projection commit happen in [`FuseState::drain`]. Hard-ignored
    /// paths are never queued (§4.3).
    pub fn queue_upsert(
        &mut self,
        nodeid: u64,
        path: PathBuf,
        bytes: Vec<u8>,
        is_symlink: bool,
        mode: u32,
        meta: CaptureMeta,
        new_proj: Projection,
    ) {
        // Live classification on every observation: root rule files are
        // re-stat'd cheaply, so ignore edits apply live (§4.3).
        self.classifier.refresh_root_rules();
        let is_dir = mode & libc::S_IFMT as u32 == libc::S_IFDIR as u32;
        let class = self
            .classifier
            .classify(&self.alias_root.join(&path), is_dir);
        match class {
            PathClass::HardIgnored => return,
            PathClass::Volatile => {
                // Eligible volatile bytes go into the durable bounded
                // ring; heavy trees and oversized files get no Sheets
                // and no ring entry (§4.3).
                if !is_dir
                    && bytes.len() as u64 <= self.options.max_volatile_file_bytes
                    && !self.classifier.ring_excluded(&path)
                {
                    // Queue for off-mutex ring insertion (automatically
                    // deduplicating rapid overwrites to the same path).
                    self.ring_outbox.insert(path, bytes);
                }
                return;
            }
            PathClass::Litter => {
                // Litter never receives a FileId unless it survives the
                // grace window (§4.3).
                let now = Instant::now();
                let first = self.litter_first_seen.entry(path.clone()).or_insert(now);
                if now.duration_since(*first).as_millis() < self.options.litter_grace_ms as u128 {
                    return;
                }
            }
            PathClass::Tracked => {}
        }
        // The save is fixed at its capture point: the saving session's
        // episode ends here and other sessions' episodes go stale. The
        // queued observation is retained until delivered, so a later save
        // by the same session already builds on this one.
        let write_gen = self.inodes.get(&nodeid).map(|r| r.write_gen).unwrap_or(0);
        let session = meta.session.clone();
        self.outbox.push_back(OutboxItem {
            event: CaptureEvent::Upsert {
                path: path.clone(),
                bytes,
                is_symlink,
                mode,
                meta,
            },
            commit: Some(CaptureCommit {
                nodeid,
                new_proj,
                write_gen,
            }),
        });
        self.end_saving_episode(session.as_deref(), &path);
    }

    /// Record an accepted capture: the projection moves to the delivered
    /// image. Only clears `dirty` when no newer write has incremented
    /// `write_gen` while this capture was in flight.
    fn commit_capture(&mut self, c: CaptureCommit) {
        if let Some(rec) = self.inodes.get_mut(&c.nodeid) {
            rec.projection = Some(Box::new(c.new_proj));
            if rec.write_gen == c.write_gen {
                rec.dirty = false;
            }
            rec.new_since_mount = false;
            rec.last_capture = Some(Instant::now());
        }
    }

    /// Take a bounded FIFO prefix of queued events for batched delivery.
    fn take_outbox_batch(&mut self, max_items: usize, max_bytes: u64) -> Vec<OutboxItem> {
        let mut batch = Vec::new();
        let mut total_bytes = 0u64;
        while batch.len() < max_items {
            let Some(front) = self.outbox.front() else {
                break;
            };
            let item_bytes = match &front.event {
                CaptureEvent::Upsert { bytes, .. } => bytes.len() as u64,
                _ => 256,
            };
            if !batch.is_empty() && total_bytes.saturating_add(item_bytes) > max_bytes {
                break;
            }
            total_bytes = total_bytes.saturating_add(item_bytes);
            if let Some(item) = self.outbox.pop_front() {
                batch.push(item);
            }
        }
        batch
    }

    /// Drain the delivery FIFO: deliver queued events in bounded batches
    /// through the sink and commit only the acknowledged prefix. A single
    /// serialized delivery gate covers taking the FIFO prefix, the sink
    /// callback and the commit or restore, so concurrent drains can never
    /// interleave or reorder. The state mutex is never held across the sink
    /// call. On partial or full delivery error, every unacknowledged item is
    /// restored to the FIFO head in exact original order and the drain stops.
    pub fn drain(state: &Mutex<FuseState>) -> io::Result<()> {
        // Drain queued volatile ring updates outside the state lock first.
        Self::flush_ring(state, false);
        const MAX_DRAIN_BATCH_ITEMS: usize = 64;
        const MAX_DRAIN_BATCH_BYTES: u64 = 4 * 1024 * 1024;
        let (sink, gate) = {
            let st = state_lock(state);
            (st.sink.clone(), st.delivery_gate.clone())
        };
        let mut last_err: Option<io::Error> = None;
        loop {
            // The gate serialises take -> deliver -> commit/restore.
            let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
            let mut items = {
                state_lock(state)
                    .take_outbox_batch(MAX_DRAIN_BATCH_ITEMS, MAX_DRAIN_BATCH_BYTES)
            };
            if items.is_empty() {
                break;
            }
            let res = {
                let mut s = sink.lock().unwrap_or_else(|e| e.into_inner());
                if items.len() == 1 {
                    match s.capture(items[0].event.clone()) {
                        Ok(()) => crate::BatchDeliveryResult::ok(1),
                        Err(e) => crate::BatchDeliveryResult::partial(0, e),
                    }
                } else {
                    let events: Vec<_> = items.iter().map(|i| i.event.clone()).collect();
                    s.capture_batch(&events)
                }
            };
            let acked = res.acknowledged.min(items.len());
            let rest = items.split_off(acked);
            if acked > 0 {
                let mut st = state_lock(state);
                st.last_delivery_warn = None;
                st.suppressed_delivery_warns = 0;
                for item in items {
                    if let Some(c) = item.commit {
                        st.commit_capture(c);
                    }
                }
            }
            if !rest.is_empty() || res.error.is_some() {
                let err = res.error.unwrap_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::Other,
                        "capture batch returned incomplete acknowledgement without error",
                    )
                });
                let mut st = state_lock(state);
                for item in rest.into_iter().rev() {
                    st.outbox.push_front(item);
                }
                let now = Instant::now();
                let should_log = match st.last_delivery_warn {
                    Some(prev) if now.duration_since(prev) < Duration::from_secs(30) => {
                        st.suppressed_delivery_warns =
                            st.suppressed_delivery_warns.saturating_add(1);
                        false
                    }
                    _ => {
                        st.last_delivery_warn = Some(now);
                        true
                    }
                };
                if should_log {
                    let suppressed = std::mem::take(&mut st.suppressed_delivery_warns);
                    warn!(
                        errno = err.raw_os_error(),
                        suppressed,
                        "delivery failed; observation retained at FIFO head"
                    );
                }
                last_err = Some(err);
                break;
            }
        }
        match last_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Resync the projection after a daemon materialization write (§4.7):
    /// update without emitting. Failure keeps `daemon_pending` for retry.
    pub(crate) fn resync_projection(&mut self, nodeid: u64) -> io::Result<()> {
        match self.read_image(nodeid) {
            Ok(bytes) => {
                if let Some(r) = self.inodes.get_mut(&nodeid) {
                    let kind = r.kind;
                    let mode = r.mode;
                    r.projection = Some(Box::new(Projection {
                        hash: hash_image(&bytes),
                        size: bytes.len() as u64,
                        mode,
                        kind,
                    }));
                    r.daemon_pending = false;
                    r.dirty = false;
                }
                Ok(())
            }
            Err(e) => {
                warn!(nodeid, errno = e.raw_os_error(), "daemon-write projection resync failed; will retry");
                Ok(())
            }
        }
    }

    /// Queue a structural event (Remove/Rename/Mkdir) for delivery. Caller
    /// holds the lock; the sink call happens in [`FuseState::drain`] with
    /// the state lock released. Hard-ignored paths are never queued (§4.3).
    /// On delivery failure the event is retained verbatim for re-delivery
    /// (structural events carry no image bytes, so retention is cheap).
    pub fn emit_structural(&mut self, event: &CaptureEvent) -> io::Result<()> {
        // Live classification: hard-ignored, volatile and litter paths
        // carry no structural event vocabulary (§4.3). Volatile ring
        // entries are retained for recovery — never purged by observation.
        self.classifier.refresh_root_rules();
        let affected: Vec<PathBuf> = match event {
            CaptureEvent::Upsert { path, .. } => vec![path.clone()],
            CaptureEvent::Remove { path, .. } => vec![path.clone()],
            CaptureEvent::Rename { from, to, .. } => vec![from.clone(), to.clone()],
            CaptureEvent::Mkdir { path, .. } => vec![path.clone()],
        };
        for p in &affected {
            // Mkdir paths are directories (directory-only gitignore
            // patterns match on is_dir); other events carry no kind, so
            // file semantics apply.
            let is_dir = matches!(event, CaptureEvent::Mkdir { .. });
            let class = self.classifier.classify(&self.alias_root.join(p), is_dir);
            if !matches!(class, PathClass::Tracked) {
                return Ok(());
            }
        }
        self.outbox.push_back(OutboxItem {
            event: event.clone(),
            commit: None,
        });
        self.end_episode_for(event);
        Ok(())
    }

    /// Queue an event by reference for delivery (import/reconcile paths).
    pub fn emit_ref(&mut self, event: &CaptureEvent) -> io::Result<()> {
        if Self::event_hard_ignored(event) {
            return Ok(());
        }
        self.outbox.push_back(OutboxItem {
            event: event.clone(),
            commit: None,
        });
        self.end_episode_for(event);
        Ok(())
    }

    /// Episode bookkeeping at the capture point for a queued content
    /// observation (see [`FuseState::queue_upsert`]).
    fn end_episode_for(&mut self, event: &CaptureEvent) {
        if let CaptureEvent::Upsert { path, meta, .. } = event {
            self.end_saving_episode(meta.session.as_deref(), path);
        }
    }

    /// Queue cache invalidations after a through-the-mount write to an
    /// inode (§4.7 materialization visibility): inode pages/attrs +
    /// directory entry, best effort. Queued for
    /// [`FuseState::flush_invalidations`]; never sent inline (see
    /// [`InvalOp`]).
    pub fn invalidate_write(&mut self, nodeid: u64) {
        self.invalidate_inode(nodeid);
        if let Some(path) = self
            .rec_of(nodeid)
            .and_then(|r| r.primary_path.clone())
        {
            self.invalidate_path(&path);
        }
    }

    // ------------------------------------------------------------------
    // Background passes
    // ------------------------------------------------------------------

    /// Emit settle-delayed first observations whose window elapsed.
    pub fn run_settle_pass(&mut self) -> io::Result<()> {
        let now = Instant::now();
        let due: Vec<u64> = self
            .pending
            .iter()
            .filter(|(_, p)| p.due <= now)
            .map(|(n, _)| *n)
            .collect();
        for nodeid in due {
            self.emit_pending(nodeid)?;
        }
        Ok(())
    }

    fn emit_pending(&mut self, nodeid: u64) -> io::Result<()> {
        let drift = self.pending.get(&nodeid).map(|p| p.drift).unwrap_or(false);
        self.pending.remove(&nodeid);
        let Some(path) = self.rec_of(nodeid).and_then(|r| r.primary_path.clone()) else {
            return Ok(());
        };
        if self.skip_capture_for_path(&path, false, None) {
            return Ok(());
        }
        // Fresh stat: liveness plus current mode/kind (readdir-assigned
        // records can carry placeholder metadata).
        if !self.refresh_stat(nodeid)? {
            return Ok(());
        }
        let Some(rec) = self.rec_of(nodeid) else {
            return Ok(());
        };
        if rec.unlinked || !rec.kind.is_content() {
            return Ok(());
        }
        let observed_size = rec.observed.as_ref().map(|o| o.size);
        if self.skip_capture_for_path_cached(&path, false, observed_size) {
            return Ok(());
        }
        // Re-read: the window elapsed, the image must be final. A file that
        // vanished during the window was already handled (Remove / rename
        // correlation); drop the pending observation.
        let bytes = match self.read_image(nodeid) {
            Ok(b) => b,
            Err(e) => {
                debug!(nodeid, errno = e.raw_os_error(), "pending observation dropped (unreadable)");
                return Ok(());
            }
        };
        let Some(rec) = self.rec_of(nodeid) else {
            return Ok(());
        };
        let new_proj = Projection {
            hash: hash_image(&bytes),
            size: bytes.len() as u64,
            mode: rec.mode,
            kind: rec.kind,
        };
        if rec.projection.as_deref() == Some(&new_proj) {
            return Ok(());
        }
        let attribution = if drift {
            Attribution {
                actor: Some("offline".into()),
                session: None,
            }
        } else {
            rec.last_writer.as_deref().cloned().unwrap_or_default()
        };
        // First saves of mount-created files carry no read binding on the
        // emitting handle: at most Hint (the writer session's earliest
        // retained episode mask, when read evidence exists).
        let (provenance, read_base) = self.episode_provenance(&attribution, &path);
        let is_symlink = rec.kind == NodeKind::Symlink;
        let mode_out = rec.mode;
        let meta = CaptureMeta {
            actor: attribution.actor,
            session: attribution.session,
            read_base,
            op_group: None,
            provenance,
        };
        self.queue_upsert(
            nodeid,
            path,
            bytes,
            is_symlink,
            mode_out,
            meta,
            new_proj,
        );
        Ok(())
    }

    /// Capture inodes with write-capable handles open longer than
    /// `capture.max_open_ms` (long-lived writers: logs, SQLite, MAP_SHARED;
    /// §4.4/§4.5 p9). Only dirty inodes are read, so idle long-open handles
    /// cost nothing.
    pub fn run_deadline_pass(&mut self) -> io::Result<()> {
        let now = Instant::now();
        // `max_open_ms` is the exact deadline: 0 means "every pass
        // captures due writers" (test/config semantics; no floor).
        let max_open = Duration::from_millis(self.options.max_open_ms);
        let mut due_nodes: Vec<u64> = Vec::new();
        let mut oldest: HashMap<u64, (Instant, HandleSnapshot)> = HashMap::new();
        for h in self.handles.values() {
            if !h.writable || h.is_dir {
                continue;
            }
            if now.duration_since(h.opened_at) >= max_open {
                let snap = h.snapshot();
                match oldest.get(&h.nodeid) {
                    Some((first, _)) if *first <= h.opened_at => {}
                    _ => {
                        oldest.insert(h.nodeid, (h.opened_at, snap));
                    }
                }
                if !due_nodes.contains(&h.nodeid) {
                    due_nodes.push(h.nodeid);
                }
            }
        }
        for nodeid in due_nodes {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            let dirty = self
                .rec_of(nodeid)
                .map(|r| r.dirty || r.daemon_pending)
                .unwrap_or(false);
            if !dirty {
                continue;
            }
            let trigger = oldest.remove(&nodeid).map(|(_, s)| s);
            if let Err(e) = self.capture_inode(nodeid, trigger, CaptureBoundary::Deadline, false) {
                warn!(nodeid, errno = e.raw_os_error(), "deadline capture failed; queued for retry");
            }
        }
        Ok(())
    }


    /// Earliest time a background pass has work to do (sleep scheduling).
    pub fn next_action_deadline(&self) -> Option<Instant> {
        let mut next: Option<Instant> = None;
        for p in self.pending.values() {
            next = Some(next.map_or(p.due, |n| n.min(p.due)));
        }
        let max_open = Duration::from_millis(self.options.max_open_ms);
        for h in self.handles.values() {
            if h.writable && !h.is_dir {
                // Only an inode the deadline pass would actually read
                // (dirty or daemon-pending) is work to wake for; an idle
                // long-open handle past its deadline would otherwise pin
                // the reconcile loop at zero delay forever.
                let work = self
                    .rec_of(h.nodeid)
                    .map(|r| r.dirty || r.daemon_pending)
                    .unwrap_or(false);
                if work {
                    let due = h.opened_at + max_open;
                    next = Some(next.map_or(due, |n| n.min(due)));
                }
            }
        }
        next
    }

    // ------------------------------------------------------------------
    // Invalidation (§4.7 / §4.2 bypass changes)
    // ------------------------------------------------------------------

    /// Queue an invalidation of the kernel's cached pages/attrs for an
    /// inode (§4.7). Queued, never sent inline: see [`InvalOp`].
    pub fn invalidate_inode(&mut self, nodeid: u64) {
        if self.notifier.is_some() {
            self.pending_inval.push(InvalOp::Inode(nodeid, 0, -1));
        }
    }

    /// Queue the invalidation of a cached directory entry (name -> nodeid
    /// mapping). Queued, never sent inline: see [`InvalOp`].
    pub fn invalidate_entry(&mut self, parent_nodeid: u64, name: &OsStr) {
        if self.notifier.is_some() {
            self.pending_inval
                .push(InvalOp::Entry(parent_nodeid, name.to_os_string()));
        }
    }

    /// Queue entry + inode invalidations for a repo-relative path
    /// (bypass changes).
    pub fn invalidate_path(&mut self, path: &Path) {
        if let Some(parent_nodeid) = path
            .parent()
            .and_then(|p| self.nodeid_of_path(p))
            .or(Some(self.root_nodeid))
        {
            if let Some(name) = path.file_name() {
                self.invalidate_entry(parent_nodeid, name);
            }
        }
        if let Some(nodeid) = self.nodeid_of_path(path) {
            self.invalidate_inode(nodeid);
        }
    }

    /// Send the queued kernel-cache invalidations with NO state lock held
    /// (reconcile loop; synchronous reconcile callers). A send may block
    /// the kernel on a directory `i_rwsem` held by an in-flight
    /// through-the-mount structural operation; that operation's handler
    /// needs only the state mutex, which this function never holds while
    /// sending, so it always completes and releases the lock. Failed
    /// invalidations are best-effort drops (the kernel revalidates from
    /// entry/attr timeouts at the latest).
    pub fn flush_invalidations(state: &Mutex<FuseState>) {
        let (notifier, ops) = {
            let mut st = state_lock(state);
            if st.pending_inval.is_empty() {
                return;
            }
            (st.notifier.clone(), std::mem::take(&mut st.pending_inval))
        };
        let Some(n) = notifier else { return };
        for op in ops {
            let result = match op {
                InvalOp::Entry(parent, name) => n.inval_entry(parent, &name),
                InvalOp::Inode(ino, offset, len) => n.inval_inode(ino, offset, len),
            };
            if let Err(e) = result {
                debug!(errno = e.raw_os_error(), "kernel cache invalidation failed");
            }
        }
    }

    // ------------------------------------------------------------------
    // Attribute building
    // ------------------------------------------------------------------

    /// Build a `FuseAttr` for an inode from a fresh stat (or a handle fd).
    pub fn attr_of(&self, nodeid: u64, st: &libc::stat) -> FuseAttr {
        FuseAttr::from_stat(nodeid, st)
    }
}

/// Read a whole fd from offset 0 (pathless-inode image reads).
fn read_fd_whole(fd: libc::c_int) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64 * 1024);
    let mut buf = vec![0u8; 256 * 1024];
    let mut offset: i64 = 0;
    loop {
        let n = unsafe {
            libc::pread64(
                fd,
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
                offset,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n as usize]);
        offset += n as i64;
    }
    Ok(out)
}