//! The daemon runtime: store ownership, backend lifecycle, and the event
//! loop.
//!
//! One thread owns the [`Store`] and every commit; capture events, protocol
//! mutations, and FUSE sink deliveries are all serialized on it. The loop
//! design is what keeps the FUSE path deadlock-free: the FUSE delivery loop
//! blocks on capture deliveries and this loop drains them every iteration,
//! while FUSE request handlers only queue observations and never wait.
//!
//! Startup order: validate the v2 format (never auto-open a v1 store), take
//! the strict single-writer flock, open the store (recovery + startup drift
//! capture run inside [`Store::open`]), remove a stale fuse marker, bind the
//! 0600 control socket (stale-socket cleanup only under the lock), then
//! establish the backend (watcher: install watches + initial import; fuse:
//! retain the backing fd, arm the pending marker + the independent watchdog
//! BEFORE the mount, mount, record the actual mount id in the marker).
//!
//! While a FUSE mount is live the daemon keeps a safely retained backing
//! directory fd (opened before the mount): its own backing-tree access never
//! resolves through the overmount. Store `.sheaf/` I/O during the mount is
//! served by the FUSE service's backing pass-through (a requested FUSE-side
//! guarantee); `down`/`finish` always detach on their own threads first.

use std::io;
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
#[cfg(any(target_os = "linux", windows))]
use std::process::Child;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(target_os = "linux")]
use std::sync::{Arc, Mutex, RwLock, mpsc};
#[cfg(windows)]
use std::sync::{Arc, mpsc};
#[cfg(not(any(target_os = "linux", windows)))]
use std::sync::Arc;
use std::time::{Duration, Instant};

#[cfg(any(target_os = "linux", windows))]
use sheaf_capture::{
    CaptureBackend, CaptureEvent, CaptureOptions, CaptureSink,
    classifier::Classifier,
    initial::InitialWalk,
    intercepted::CommittedProjection,
    opgroup::OpGroupTracker,
    ring::RecoveryRing,
    watcher::WatcherBackend,
};
#[cfg(target_os = "linux")]
use sheaf_capture::fuse::FuseVfsBackend;
#[cfg(windows)]
use sheaf_capture::winfsp::{WinFspMountConfig, WinFspMountHandle, WinFspVfsBackend};
#[cfg(not(any(target_os = "linux", windows)))]
use sheaf_capture::{
    CaptureBackend, CaptureEvent, CaptureOptions, CaptureSink,
    classifier::Classifier,
    initial::InitialWalk,
    opgroup::OpGroupTracker,
    ring::RecoveryRing,
    watcher::WatcherBackend,
};
#[cfg(any(target_os = "linux", windows))]
use sheaf_core::blob::hash_bytes;
#[cfg(any(target_os = "linux", windows))]
use sheaf_core::dirop::{EntryKind, RelPath};
#[cfg(any(target_os = "linux", windows))]
use sheaf_core::ids::FileId;
#[cfg(any(target_os = "linux", windows))]
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, SheetFlags};
#[cfg(not(any(target_os = "linux", windows)))]
use sheaf_core::sheet::SheetFlags;
use sheaf_protocol::StreamEvent;
use sheaf_store::fs::RealFs;
use sheaf_store::record::{AnnotationTarget, Record};
use sheaf_store::store::{ImportEntry, Store};
use sheaf_store::wal::FIRST_LSN;

#[cfg(any(target_os = "linux", windows))]
use crate::capture::{
    AttributionLeaseState, CaptureBridge, CaptureDelivery, CapturePending, FuseSinkBridge,
    OpGroupDrive, PathReuseTable, ReuseDrive, RuntimeStats, now_ms, process_event,
};
#[cfg(not(any(target_os = "linux", windows)))]
use crate::capture::{
    AttributionLeaseState, CaptureBridge, CapturePending, PathReuseTable, RuntimeStats, now_ms,
};
use crate::error::DaemonError;
use crate::lock::WriterLock;
use crate::server::ControlServer;
#[cfg(target_os = "linux")]
use crate::watchdog;
#[cfg(windows)]
use crate::mount_windows::{
    InPlaceLease, MountPhase, current_process_identity, generate_mount_id, has_unresolved_ledger,
    spawn_windows_watchdog, stop_owned_watchdog as stop_win_watchdog, strip_verbatim_prefix,
    validate_separate_mount_point,
};

/// Backend selection for `sheafd run`. FUSE is opt-in (design §2.1, §4.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackendChoice {
    Watcher,
    Fuse,
}

/// Idle poll budget for the watcher backend; control requests wait at most
/// one cycle plus handler time (far inside the protocol deadline).
const IDLE_POLL: Duration = Duration::from_millis(20);
/// Relaxed poll budget on Linux Watcher mode when `inotify_fd` is multiplexed
/// in `poll(2)` and there are no pending events, deadlines, or active git ops.
#[cfg(target_os = "linux")]
const WATCHER_IDLE_POLL: Duration = Duration::from_millis(500);
/// Git observer poll cadence when a Git operation is active or paused.
const GIT_POLL_ACTIVE: Duration = Duration::from_millis(50);
/// Git observer poll cadence while Git is idle.
const GIT_POLL_IDLE: Duration = Duration::from_millis(500);
/// Number of `(view, file)` pairs warmed per idle tick during cold trigram build.
const TRIGRAM_WARMUP_BATCH: usize = 64;
/// Sleep budget while the FUSE backend drives captures through the sink.
#[cfg(target_os = "linux")]
const FUSE_IDLE: Duration = Duration::from_millis(5);
/// How long `down` waits for a synchronous unmount completion before
/// reporting it honestly as pending and letting the loop finish it.
#[cfg(target_os = "linux")]
const UNMOUNT_GRACE: Duration = Duration::from_secs(2);
/// Cadence for evicting cold `FugueTree`s and returning freed glibc heap pages
/// to the OS.
const MEM_TRIM_INTERVAL: Duration = Duration::from_secs(30);
/// Maximum number of hot `FugueTree`s retained in RAM between maintenance
/// ticks; cold files re-hydrate from `(FileDag, BlobStore)` on demand.
const MAX_RESIDENT_TREES: usize = 64;
/// Initial exponential backoff after a capture backend poll failure.
const POLL_RETRY_INITIAL_MS: u64 = 50;
/// Maximum exponential backoff cap between failing capture backend poll retries.
const POLL_RETRY_MAX_MS: u64 = 5_000;
/// Minimum interval between repeated capture poll failure error logs.
const POLL_RETRY_LOG_INTERVAL: Duration = Duration::from_secs(30);

/// Decision returned by [`PollRetryBackoff::on_failure`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PollFailureDecision {
    pub(crate) streak: u32,
    pub(crate) backoff_ms: u64,
    pub(crate) should_log: bool,
    pub(crate) suppressed: u64,
}

/// Non-blocking exponential backoff (`50 ms -> 5 s`, reset on success) and
/// 30 s error log rate-limiter for failing capture backend polls.
///
/// Mirrors the FUSE reconcile loop's outbox drain backoff so a wedged capture
/// sink or `commit_uncertain` latch neither spins the watcher nor floods
/// `sheafd.log`, while keeping the control socket immediately responsive.
#[derive(Debug, Default)]
pub(crate) struct PollRetryBackoff {
    streak: u32,
    backoff_ms: u64,
    next_retry: Option<Instant>,
    last_log: Option<Instant>,
    suppressed_logs: u64,
}

impl PollRetryBackoff {
    /// Returns `true` when no backoff is active or the retry deadline has elapsed.
    pub(crate) fn is_due(&self, now: Instant) -> bool {
        self.next_retry.is_none_or(|t| now >= t)
    }

    /// Returns `true` while waiting for a scheduled retry deadline.
    pub(crate) fn is_backing_off(&self, now: Instant) -> bool {
        !self.is_due(now)
    }

    /// Time remaining until the next retry attempt, if a backoff window is active.
    pub(crate) fn remaining(&self, now: Instant) -> Option<Duration> {
        self.next_retry.map(|t| t.saturating_duration_since(now))
    }

    /// Resets backoff and log suppression after a successful poll or recovery action.
    pub(crate) fn on_success(&mut self) {
        self.streak = 0;
        self.backoff_ms = 0;
        self.next_retry = None;
        self.last_log = None;
        self.suppressed_logs = 0;
    }

    /// Records a poll failure at `now`, schedules the next exponential retry
    /// deadline, and returns whether an error log should be emitted now.
    pub(crate) fn on_failure(&mut self, now: Instant) -> PollFailureDecision {
        self.streak = self.streak.saturating_add(1);
        self.backoff_ms = if self.backoff_ms == 0 {
            POLL_RETRY_INITIAL_MS
        } else {
            self.backoff_ms
                .saturating_mul(2)
                .min(POLL_RETRY_MAX_MS)
        };
        self.next_retry = Some(now + Duration::from_millis(self.backoff_ms));
        let (should_log, suppressed) = match self.last_log {
            Some(prev) if now.duration_since(prev) < POLL_RETRY_LOG_INTERVAL => {
                self.suppressed_logs = self.suppressed_logs.saturating_add(1);
                (false, 0)
            }
            _ => {
                let suppressed = std::mem::take(&mut self.suppressed_logs);
                self.last_log = Some(now);
                (true, suppressed)
            }
        };
        PollFailureDecision {
            streak: self.streak,
            backoff_ms: self.backoff_ms,
            should_log,
            suppressed,
        }
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) fn trim_allocator() {
    // SAFETY: `malloc_trim(0)` is a thread-safe glibc hint that returns free
    // top-of-heap / arena pages to the OS via `madvise(MADV_DONTNEED)`.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(crate) fn trim_allocator() {}

/// [`Fs`] wrapper that routes `.sheaf/` store I/O (WAL, blobs, highwater,
/// derived caches, generation switches) through the retained pre-mount backing
/// dirfd (`/proc/<pid>/fd/<dirfd>/.sheaf/...`) whenever FUSE is mounted,
/// avoiding recursive FUSE round-trips for store writes while keeping
/// `.sheaf/staging` and worktree materialization on the visible mount so
/// atomic `rename_exchange` never crosses devices (`EXDEV`) and §4.7 kernel
/// cache invalidations apply cleanly.
#[cfg(target_os = "linux")]
#[derive(Debug)]
struct MountBypassFs {
    sheaf_dir: PathBuf,
    /// Active `/proc/<pid>/fd/<backing_fd>/.sheaf` alias while mounted, or
    /// `None` in watcher mode.
    alias_sheaf: RwLock<Option<PathBuf>>,
}

#[cfg(target_os = "linux")]
impl MountBypassFs {
    fn new(root: &Path) -> Self {
        Self {
            sheaf_dir: root.join(".sheaf"),
            alias_sheaf: RwLock::new(None),
        }
    }

    fn set_backing_fd(&self, fd: &BackingFd) {
        let alias = PathBuf::from(format!(
            "/proc/{}/fd/{}/.sheaf",
            std::process::id(),
            fd.as_fd().as_raw_fd()
        ));
        *self.alias_sheaf.write().unwrap_or_else(|e| e.into_inner()) = Some(alias);
    }

    fn clear(&self) {
        *self.alias_sheaf.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn is_bypass_rel(rel: &Path) -> bool {
        // `.sheaf/staging` participates in atomic rename/exchange with
        // worktree paths on the FUSE mount and must stay on the same vfsmount.
        match rel.components().next() {
            Some(std::path::Component::Normal(first)) => first != "staging",
            _ => true,
        }
    }

    fn map_path<'a>(&self, path: &'a Path) -> std::borrow::Cow<'a, Path> {
        let guard = self.alias_sheaf.read().unwrap_or_else(|e| e.into_inner());
        if let Some(alias) = guard.as_ref() {
            if let Ok(rel) = path.strip_prefix(&self.sheaf_dir) {
                if Self::is_bypass_rel(rel) {
                    return std::borrow::Cow::Owned(if rel.as_os_str().is_empty() {
                        alias.clone()
                    } else {
                        alias.join(rel)
                    });
                }
            }
        }
        std::borrow::Cow::Borrowed(path)
    }

    fn map_pair<'a>(
        &self,
        from: &'a Path,
        to: &'a Path,
    ) -> (std::borrow::Cow<'a, Path>, std::borrow::Cow<'a, Path>) {
        let guard = self.alias_sheaf.read().unwrap_or_else(|e| e.into_inner());
        if let Some(alias) = guard.as_ref() {
            if let (Ok(r_from), Ok(r_to)) = (
                from.strip_prefix(&self.sheaf_dir),
                to.strip_prefix(&self.sheaf_dir),
            ) {
                if Self::is_bypass_rel(r_from) && Self::is_bypass_rel(r_to) {
                    let mf = if r_from.as_os_str().is_empty() {
                        alias.clone()
                    } else {
                        alias.join(r_from)
                    };
                    let mt = if r_to.as_os_str().is_empty() {
                        alias.clone()
                    } else {
                        alias.join(r_to)
                    };
                    return (std::borrow::Cow::Owned(mf), std::borrow::Cow::Owned(mt));
                }
            }
        }
        (
            std::borrow::Cow::Borrowed(from),
            std::borrow::Cow::Borrowed(to),
        )
    }
}

#[cfg(target_os = "linux")]
impl sheaf_store::fs::Fs for MountBypassFs {
    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        RealFs.create_dir_all(&self.map_path(path))
    }
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        RealFs.create_dir(&self.map_path(path))
    }
    fn symlink(&self, target: &Path, path: &Path) -> io::Result<()> {
        RealFs.symlink(target, &self.map_path(path))
    }
    fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        RealFs.read_link(&self.map_path(path))
    }
    fn set_mode(&self, path: &Path, mode: u32) -> io::Result<()> {
        RealFs.set_mode(&self.map_path(path), mode)
    }
    fn write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        RealFs.write(&self.map_path(path), data)
    }
    fn append(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        RealFs.append(&self.map_path(path), data)
    }
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        RealFs.read(&self.map_path(path))
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (f, t) = self.map_pair(from, to);
        RealFs.rename(&f, &t)
    }
    fn rename_exchange(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (f, t) = self.map_pair(from, to);
        RealFs.rename_exchange(&f, &t)
    }
    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (f, t) = self.map_pair(from, to);
        RealFs.rename_noreplace(&f, &t)
    }
    fn pwrite(&self, path: &Path, offset: u64, data: &[u8]) -> io::Result<()> {
        RealFs.pwrite(&self.map_path(path), offset, data)
    }
    fn write_new(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        RealFs.write_new(&self.map_path(path), data)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        RealFs.remove_file(&self.map_path(path))
    }
    fn remove_dir(&self, path: &Path) -> io::Result<()> {
        RealFs.remove_dir(&self.map_path(path))
    }
    fn truncate(&self, path: &Path, len: u64) -> io::Result<()> {
        RealFs.truncate(&self.map_path(path), len)
    }
    fn sync_file(&self, path: &Path) -> io::Result<()> {
        RealFs.sync_file(&self.map_path(path))
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        RealFs.sync_dir(&self.map_path(path))
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>> {
        let mapped = self.map_path(path);
        let entries = RealFs.read_dir(&mapped)?;
        if mapped.as_ref() == path {
            return Ok(entries);
        }
        Ok(entries
            .into_iter()
            .map(|e| match e.strip_prefix(mapped.as_ref()) {
                Ok(rel) => path.join(rel),
                Err(_) => e,
            })
            .collect())
    }
    fn metadata(&self, path: &Path) -> io::Result<sheaf_store::fs::FsMetadata> {
        RealFs.metadata(&self.map_path(path))
    }
    fn publish_moves(&self, moves: &[sheaf_store::fs::PublishMove<'_>]) -> io::Result<()> {
        let mapped_pairs: Vec<_> = moves
            .iter()
            .map(|mv| (self.map_pair(mv.from, mv.to), mv.mode))
            .collect();
        let mapped_moves: Vec<_> = mapped_pairs
            .iter()
            .map(|((from, to), mode)| sheaf_store::fs::PublishMove {
                from: from.as_ref(),
                to: to.as_ref(),
                mode: *mode,
            })
            .collect();
        RealFs.publish_moves(&mapped_moves)
    }
    fn create_dir_durable(&self, path: &Path) -> io::Result<()> {
        RealFs.create_dir_durable(&self.map_path(path))
    }
    fn remove_file_durable(&self, path: &Path) -> io::Result<()> {
        RealFs.remove_file_durable(&self.map_path(path))
    }
    fn remove_dir_durable(&self, path: &Path) -> io::Result<()> {
        RealFs.remove_dir_durable(&self.map_path(path))
    }
}

/// The running daemon: store, backend, control server, retention queue, and
/// the held lock.
pub struct Runtime {
    root: PathBuf,
    #[cfg(target_os = "linux")]
    store_fs: Arc<MountBypassFs>,
    #[cfg(not(target_os = "linux"))]
    store_fs: Arc<RealFs>,
    store: Option<Store>,
    backend: Backend,
    stats: RuntimeStats,
    /// Retained-but-uncommitted capture events (never acknowledged while
    /// uncommitted; user-discarded only via `discard_pending`).
    pub(crate) pending: CapturePending,
    /// §4.4 runtime OpGroup grouping: successful non-empty per-session
    /// capture commits are recorded here; windows flush at the idle deadline
    /// and before mutation, and confirmed windows are persisted via
    /// `Store::confirm_op_group`.
    opgroups: OpGroupTracker,
    /// §3.7 identity rule 3: bounded table of committed Unlinks eligible
    /// for path reuse within `reuse_window_ms`; entries expire on lookup,
    /// are consumed on use, and structural changes clear them.
    reuse: PathReuseTable,
    /// The configured `[identity].reuse_window_ms` (`0` disables reuse).
    reuse_window_ms: u64,
    /// Derived, WAL-rebuildable trigram index for `sheaf grep` (§5.3).
    pub(crate) trigram_index: crate::grep::TrigramIndex,
    /// Tracks whether `trigram_index` has unsaved in-memory updates.
    pub(crate) trigram_dirty: bool,
    /// Incremental cold-build cursor: `(generation_id, target_lsn, pairs, next_idx)`.
    trigram_warmup_cursor:
        Option<(u64, u64, Vec<(sheaf_core::ids::ViewId, sheaf_core::ids::FileId)>, usize)>,
    /// Direct `gitdir` observer & state machine (§5.4).
    pub(crate) git: crate::git_interop::GitObserver,
    /// §4.7 editor-reported unsaved dirty buffers (hazard check on mutations).
    pub(crate) dirty_buffers: crate::editor::DirtyBufferRegistry,
    /// In-memory hybrid TTL and connection-bound leases for active overlay Views.
    pub(crate) view_leases: crate::view_mgr::ViewLeaseRegistry,
    /// In-memory single-active Tier 2 fallback watcher attribution lease (P6).
    pub attribution_lease: AttributionLeaseState,
    /// External stream subscriber presence flag (used while `server` is detached or under `hub.rs`).
    pub(crate) external_stream_active: bool,
    pending_stream_events: Vec<StreamEvent>,
    last_health: StoreHealthSnapshot,
    cached_last_lsn: u64,
    cached_open_conflicts: usize,
    cached_active_views: Vec<String>,
    cached_summary_wal_len: usize,
    opgroup_window_ms: u64,
    opgroups_active_deadline_ms: Option<u64>,
    last_git_poll: Instant,
    last_mem_trim: Instant,
    pub(crate) poll_retry: PollRetryBackoff,
    server: Option<ControlServer>,
    lock: Option<WriterLock>,
    shutdown: Arc<AtomicBool>,
    #[cfg(target_os = "linux")]
    marker: PathBuf,
    started: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StoreHealthSnapshot {
    backend: &'static str,
    commit_uncertain: bool,
    pending_events: usize,
    poll_backing_off: bool,
}

/// Durable commits recorded in the WAL beyond a caller-supplied record cursor,
/// used to fold the startup recovery commits that [`Store::open`] performs
/// during [`Runtime::ensure_store_loaded`] into a reconcile result whose own
/// accounting only starts after the load.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RecoveryCommitSummary {
    /// Durable `last_lsn` observed before the store was (re)opened.
    pub lsn_before: u64,
    /// Number of durable transactions appended (`TxnCommit` records).
    pub commits: u64,
    /// Committed sheet ids in WAL order.
    pub committed_sheets: Vec<u64>,
    /// Confirmed OpGroup ids in WAL order.
    pub committed_op_groups: Vec<u64>,
}

#[derive(Default)]
struct ProbeCaptureSink {
    triggered: bool,
}

impl CaptureSink for ProbeCaptureSink {
    fn capture(&mut self, _event: CaptureEvent) -> io::Result<()> {
        self.triggered = true;
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "store reload required for capture",
        ))
    }
}

enum Backend {
    Watcher(WatcherBackend),
    #[cfg(target_os = "linux")]
    Fuse(FuseState),
    #[cfg(windows)]
    WinFsp(WinFspState),
    #[cfg(windows)]
    Transitioning,
}

#[cfg(windows)]
pub(crate) enum WinFspTopology {
    Separate,
    InPlace {
        lease: InPlaceLease,
        watchdog: Option<Child>,
    },
}

#[cfg(windows)]
pub(crate) struct WinFspState {
    pub handle: Option<WinFspMountHandle>,
    pub backing_watcher: WatcherBackend,
    pub sink_rx: mpsc::Receiver<CaptureDelivery>,
    pub topology: WinFspTopology,
    pub backing_root: PathBuf,
    pub mount_root: PathBuf,
    pub mount_id: String,
}

#[cfg(windows)]
impl WinFspState {
    pub(crate) fn topology_name(&self) -> &'static str {
        match self.topology {
            WinFspTopology::Separate => "separate",
            WinFspTopology::InPlace { .. } => "in_place",
        }
    }
}

#[cfg(windows)]
pub(crate) struct WinFspMountReport {
    pub topology: &'static str,
    pub backing_root: PathBuf,
    pub mount_root: PathBuf,
    pub mount_id: String,
    pub watchdog_pid: u32,
}

#[cfg(windows)]
pub(crate) struct WinFspUnmountReport {
    pub topology: &'static str,
    pub previous_mount_root: PathBuf,
}

/// FUSE-mode state: the mount handle (gone while unmounting), the capture
/// delivery channel, the retained backing fd, and the owned watchdog child.
#[cfg(target_os = "linux")]
pub struct FuseState {
    pub handle: Option<sheaf_capture::fuse::MountHandle>,
    pub sink_rx: mpsc::Receiver<CaptureDelivery>,
    pub unmount_done: Arc<AtomicBool>,
    pub unmount_result: Arc<Mutex<Option<io::Result<()>>>>,
    /// The owned independent watchdog child: stopped and reaped on ordinary
    /// down/shutdown and mount/setup failure. Holding the handle avoids
    /// killing recycled PIDs and stops helpers accumulating across repeated
    /// up/down; a crashing daemon never runs drops, so the independent child
    /// survives by design.
    pub watchdog: Option<Child>,
    /// The safely retained backing directory fd (opened before the mount):
    /// recursion-free access to the backing tree while the overmount is
    /// live (§4.2). Dropped (closed) with the state.
    pub backing_fd: BackingFd,
    /// Backing identity reported by `status` (inode of the retained fd).
    pub backing_ino: u64,
    /// Buffered FUSE capture deliveries awaiting the `storage.batch_ms`
    /// group-commit flush deadline (anchored to the first queued delivery).
    pub group_queue: Vec<CaptureDelivery>,
    pub group_deadline: Option<Instant>,
    pub group_events: usize,
    pub group_bytes: u64,
}

/// A safely retained backing directory fd, opened before the mount and
/// closed with the FUSE state. Raw fd ownership is expressed with
/// [`OwnedFd`]; the fd is only ever used for identity inspection and as the
/// daemon's recursion-free backing handle.
#[cfg(target_os = "linux")]
pub struct BackingFd(OwnedFd);

#[cfg(target_os = "linux")]
impl BackingFd {
    fn open(root: &Path) -> io::Result<Self> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        let path = CString::new(root.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "root contains NUL"))?;
        // SAFETY: libc::open with a valid C string path; the result fd is
        // transferred to OwnedFd exactly once.
        let fd = unsafe { libc::open(path.as_ptr(), libc::O_DIRECTORY | libc::O_CLOEXEC, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a fresh, exclusively owned descriptor.
        Ok(BackingFd(unsafe { OwnedFd::from_raw_fd(fd) }))
    }

    fn inode(&self) -> io::Result<u64> {
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: valid fd, valid stat buffer.
        let rc = unsafe { libc::fstat(self.0.as_raw_fd(), &mut stat) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(stat.st_ino)
    }

    /// A dup'd inheritable copy of the backing dirfd (for the watchdog's
    /// inherited identity check). `dup` never sets CLOEXEC, so the copy
    /// survives the fork+exec into the watchdog.
    pub(crate) fn try_clone(&self) -> io::Result<OwnedFd> {
        // SAFETY: dup of a valid fd; the result fd is freshly owned.
        let fd = unsafe { libc::dup(self.0.as_raw_fd()) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a fresh, exclusively owned descriptor.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    /// The backing dirfd itself, for dirfd-relative marker I/O that must
    /// not resolve through the live overmount.
    pub(crate) fn as_fd(&self) -> &OwnedFd {
        &self.0
    }
}

impl Runtime {
    /// Full startup: format gate, lock, store, socket, backend.
    pub fn startup(root: PathBuf, choice: BackendChoice) -> Result<Self, DaemonError> {
        Self::startup_inner(root, choice, true)
    }

    /// Headless startup (without binding `.sheaf/run/control-v2.sock`) for
    /// multiplexed embeddings such as the user hub.
    pub fn startup_headless(root: PathBuf, choice: BackendChoice) -> Result<Self, DaemonError> {
        Self::startup_inner(root, choice, false)
    }

    fn startup_inner(
        root: PathBuf,
        choice: BackendChoice,
        bind_server: bool,
    ) -> Result<Self, DaemonError> {
        #[cfg(not(target_os = "linux"))]
        if choice == BackendChoice::Fuse {
            return Err(DaemonError::Backend(
                "FUSE capture backend is only supported on Linux".to_owned(),
            ));
        }
        #[cfg(windows)]
        if has_unresolved_ledger(&root) {
            return Err(DaemonError::Backend(format!(
                "unresolved in-place WinFsp mount ledger exists for {}; run `sheaf recover --mount --root {}` first",
                root.display(),
                root.display()
            )));
        }
        install_signal_handlers();
        if let Some(seccomp) = sheaf_protocol::current_seccomp_status() {
            if seccomp.mode == 2 {
                tracing::warn!(
                    seccomp_mode = seccomp.mode,
                    no_new_privs = seccomp.no_new_privs,
                    seccomp_filters = ?seccomp.filters,
                    "sheafd started inside a Linux seccomp filter sandbox; watching/mounting/detaching may be restricted"
                );
            }
        }
        let root = root.canonicalize().map_err(|err| DaemonError::NotEnrolled {
            path: root.clone(),
            reason: format!("root is not accessible: {err}"),
        })?;
        // v2 format gate: v1 stores are refused, never auto-opened (§11).
        match sheaf_store::format::require_v2(&root) {
            Ok(_) => {}
            Err(err) => return Err(DaemonError::format(&root, err)),
        }
        let run_dir = root.join(".sheaf").join("run");
        let lock = {
            let mut acquired = None;
            for attempt in 0..20 {
                match WriterLock::acquire(&run_dir) {
                    Ok(lock) => {
                        acquired = Some(lock);
                        break;
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        if attempt < 19 && sheaf_protocol::probe_endpoint_absent(&root) {
                            std::thread::sleep(Duration::from_millis(25));
                            continue;
                        }
                        return Err(DaemonError::AlreadyRunning {
                            path: root.clone(),
                        });
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            acquired.ok_or_else(|| DaemonError::AlreadyRunning {
                path: root.clone(),
            })?
        };
        // The lock proves no daemon is running, so a fuse marker left behind
        // by a dead one is stale.
        #[cfg(target_os = "linux")]
        let marker = {
            let marker = watchdog::fuse_marker_path(&root);
            let _ = std::fs::remove_file(&marker);
            marker
        };

        #[cfg(target_os = "linux")]
        let store_fs = Arc::new(MountBypassFs::new(&root));
        #[cfg(not(target_os = "linux"))]
        let store_fs = Arc::new(RealFs);
        let mut store = Store::open(store_fs.clone(), root.clone())
            .map_err(|err| DaemonError::Store(err.to_string()))?;
        // User config loads before backend construction; a malformed config
        // is an explicit error (never silently defaulted).
        let options = CaptureOptions::from_config(&root.join(".sheaf").join("config.toml"))
            .map_err(|err| DaemonError::Backend(format!("capture config load failed: {err}")))?;
        // §3.7 rule 3: the path-reuse window loads with the store config;
        // malformed config is an explicit error (never silently defaulted).
        let reuse_window_ms = sheaf_store::config::StoreConfig::load(&RealFs, &root.join(".sheaf"))
            .map_err(|err| DaemonError::Backend(format!("identity config load failed: {err}")))?
            .identity
            .reuse_window_ms;
        let classifier = Classifier::new(&root, &options);
        let opgroup_window_ms = options.opgroup_window_ms;
        let opgroups = OpGroupTracker::new(options.opgroup_min_files, opgroup_window_ms);
        // WATCH BEFORE fresh import scan: watches are installed first; the
        // import scan and reconcile run under them so queued changes are
        // never lost. FUSE startup uses this temporary watcher for the
        // initial scan/reconcile and mounts afterwards.
        let watcher = WatcherBackend::new(root.clone(), options)
            .map_err(|err| DaemonError::Backend(err.to_string()))?;
        // Atomic initial import: a fresh skeleton with no history imports the
        // worktree in ONE batch; failure is Err (never a per-file fallback
        // startup — one-batch import is atomic).
        import_fresh_skeleton(&root, &mut store, &classifier)?;
        let mut view_leases = crate::view_mgr::ViewLeaseRegistry::default();
        let active_views = crate::view_mgr::active_views(store.records());
        view_leases.seed_from_annotations(store.timeline(), &active_views, Instant::now());
        let idx_path = root.join(".sheaf").join("derived").join("index").join("trigrams.idx");
        let trigram_index = crate::grep::TrigramIndex::load(&idx_path, store.generation().id)
            .unwrap_or_else(|| crate::grep::TrigramIndex::new(store.generation().id));
        let git = crate::git_interop::GitObserver::open(&root);
        let server = if bind_server {
            Some(ControlServer::bind(&root)?)
        } else {
            None
        };
        let attribution_lease = AttributionLeaseState::new(root.display().to_string());
        let mut runtime = Runtime {
            root,
            store_fs,
            store: Some(store),
            backend: Backend::Watcher(watcher),
            stats: RuntimeStats::default(),
            pending: CapturePending::new(),
            opgroups,
            reuse: PathReuseTable::default(),
            reuse_window_ms,
            trigram_index,
            trigram_dirty: false,
            trigram_warmup_cursor: None,
            git,
            dirty_buffers: crate::editor::DirtyBufferRegistry::default(),
            view_leases,
            attribution_lease,
            external_stream_active: false,
            pending_stream_events: Vec::new(),
            last_health: StoreHealthSnapshot {
                backend: "watcher",
                commit_uncertain: false,
                pending_events: 0,
                poll_backing_off: false,
            },
            cached_last_lsn: 0,
            cached_open_conflicts: 0,
            cached_active_views: Vec::new(),
            cached_summary_wal_len: usize::MAX,
            opgroup_window_ms,
            opgroups_active_deadline_ms: None,
            last_git_poll: Instant::now(),
            last_mem_trim: Instant::now(),
            poll_retry: PollRetryBackoff::default(),
            server,
            lock: Some(lock),
            shutdown: Arc::new(AtomicBool::new(false)),
            #[cfg(target_os = "linux")]
            marker,
            started: Instant::now(),
        };
        // After the atomic import (or for a used store): reconcile buffered
        // events through the normal source sink — unchanged data is a no-op
        // (no empty WAL txns), changed observations commit.
        runtime.initial_import()?;
        #[cfg(target_os = "linux")]
        if choice == BackendChoice::Fuse {
            // Direct FUSE startup: the temporary watcher served the initial
            // scan/reconcile; mount now (loads user config; seeds projection
            // tracking — fail closed on failure).
            runtime.mount_fuse(false)?;
        }
        #[cfg(not(target_os = "linux"))]
        let _ = choice;
        runtime.refresh_cached_store_summary();
        Ok(runtime)
    }

    /// The store root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Requests a graceful shutdown; the loop exits after the current
    /// response is written.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// Returns `true` if a graceful shutdown or SIGINT/SIGTERM was requested.
    pub fn is_shutdown_requested(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst) || signal_shutdown()
    }

    /// Returns `true` when at least one `subscribe` stream (local or external hub)
    /// is active; false avoids allocating `StreamEvent` payloads altogether.
    pub fn has_stream_subscribers(&self) -> bool {
        self.external_stream_active
            || self.server.as_ref().is_some_and(|s| s.subscriber_count() > 0)
    }

    /// Marks whether an external `ControlServer` (e.g. `hub.rs`) has active subscribers.
    pub fn set_external_stream_active(&mut self, active: bool) {
        self.external_stream_active = active;
    }

    /// Drains [`StreamEvent`]s buffered while `self.server` was detached or `None`.
    pub fn drain_stream_events(&mut self) -> Vec<StreamEvent> {
        std::mem::take(&mut self.pending_stream_events)
    }

    /// Returns the raw inotify descriptor when running in Linux watcher mode.
    #[cfg(target_os = "linux")]
    pub fn inotify_raw_fd(&self) -> Option<std::os::fd::RawFd> {
        match &self.backend {
            Backend::Watcher(w) => Some(w.inotify_raw_fd()),
            Backend::Fuse(_) => None,
        }
    }

    /// Current durable LSN on the timeline.
    pub fn last_lsn(&self) -> u64 {
        self.cached_last_lsn()
    }

    /// Returns `true` when the in-memory [`Store`] is currently loaded (`LoadedStore`),
    /// or `false` when unloaded for idle (`ArmedWatch`).
    pub fn is_store_loaded(&self) -> bool {
        self.store.is_some()
    }

    /// Cached (or live when loaded) durable `last_lsn` of the store.
    pub fn cached_last_lsn(&self) -> u64 {
        self.store
            .as_ref()
            .map_or(self.cached_last_lsn, |s| s.timeline().last_lsn())
    }

    /// Cached (or live when loaded) count of open conflicts on View 0.
    pub fn cached_open_conflicts(&self) -> usize {
        match &self.store {
            Some(store) => store
                .timeline()
                .open_conflicts(0)
                .map(|v| v.len())
                .unwrap_or(self.cached_open_conflicts),
            None => self.cached_open_conflicts,
        }
    }

    /// Returns the active capture backend name (safe on both loaded and armed stores).
    pub fn backend_name(&self) -> &'static str {
        match self.backend {
            Backend::Watcher(_) => "watcher",
            #[cfg(target_os = "linux")]
            Backend::Fuse(_) => "fuse",
            #[cfg(windows)]
            Backend::WinFsp(_) => "winfsp",
            #[cfg(windows)]
            Backend::Transitioning => "transitioning",
        }
    }

    /// Number of retained uncommitted capture events plus unsettled watcher
    /// work (safe on loaded and armed stores). Mirrors the `reconcile`
    /// result's `pending_events` accounting so LSN snapshots cannot report a
    /// settled-looking store while the watcher still holds pending work.
    pub fn pending_events_count(&self) -> usize {
        self.pending.len() + self.watcher_pending_count()
    }

    /// Number of durable WAL records: the live length while the store is
    /// loaded, otherwise the summary length cached at the last unload
    /// (`ArmedWatch`). Safe on loaded and armed stores.
    pub(crate) fn wal_record_count(&self) -> usize {
        match &self.store {
            Some(store) => store.records().len(),
            None => self.cached_summary_wal_len,
        }
    }

    /// Summarizes the durable commits recorded in the WAL beyond
    /// `records_before_len`, together with the pre-load `lsn_before` supplied
    /// by the caller. Returns `None` when the store is not loaded or no
    /// records were appended beyond the cursor.
    pub(crate) fn committed_summary_since(
        &self,
        records_before_len: usize,
        lsn_before: u64,
    ) -> Option<RecoveryCommitSummary> {
        let records = self.store.as_ref()?.records();
        if records.len() <= records_before_len {
            return None;
        }
        let mut summary = RecoveryCommitSummary {
            lsn_before,
            ..RecoveryCommitSummary::default()
        };
        for entry in &records[records_before_len..] {
            match &entry.record {
                Record::Sheet(sheet) => summary.committed_sheets.push(sheet.id),
                Record::OpGroup { group, .. } => summary.committed_op_groups.push(*group),
                Record::TxnCommit { .. } => summary.commits += 1,
                _ => {}
            }
        }
        Some(summary)
    }

    /// Total number of dirty editor buffer paths currently registered.
    pub fn dirty_buffers_count(&self) -> usize {
        self.dirty_buffers.len()
    }

    /// Whether the fatal `commit_uncertain` latch is set.
    pub fn commit_uncertain(&self) -> bool {
        self.stats.commit_uncertain
    }

    fn current_health_snapshot(&self, now: Instant) -> StoreHealthSnapshot {
        StoreHealthSnapshot {
            backend: self.backend_name(),
            commit_uncertain: self.stats.commit_uncertain,
            pending_events: self.pending.len(),
            poll_backing_off: self.poll_retry.is_backing_off(now),
        }
    }

    /// Emits a `store_health_changed` stream event (`lsn: None`) whenever the
    /// daemon's store health snapshot transitions.
    pub(crate) fn maybe_emit_health_change(&mut self) {
        let now = Instant::now();
        let next = self.current_health_snapshot(now);
        if next == self.last_health {
            return;
        }
        let prev = std::mem::replace(&mut self.last_health, next.clone());
        self.emit_stream_event("store_health_changed", None, || {
            serde_json::json!({
                "backend": next.backend,
                "commit_uncertain": next.commit_uncertain,
                "pending_events": next.pending_events,
                "poll_backing_off": next.poll_backing_off,
                "previous_backend": prev.backend,
                "previous_commit_uncertain": prev.commit_uncertain,
                "previous_pending_events": prev.pending_events,
                "previous_poll_backing_off": prev.poll_backing_off,
            })
        });
    }

    /// Returns `true` if any active View currently holds a non-expired owner or worker lease.
    pub fn has_active_view_leases(&self) -> bool {
        let now = Instant::now();
        match &self.store {
            Some(store) => crate::view_mgr::active_views(store.records())
                .keys()
                .any(|name| {
                    self.view_leases
                        .inspect(name, now)
                        .is_some_and(|lease| !lease.expired)
                        || self.view_leases.has_active_worker_lease(name, now)
                }),
            None => self.cached_active_views.iter().any(|name| {
                self.view_leases
                    .inspect(name, now)
                    .is_some_and(|lease| !lease.expired)
                    || self.view_leases.has_active_worker_lease(name, now)
            }),
        }
    }

    /// Returns `true` if a non-expired Tier 2 attribution lease is currently active.
    pub fn has_active_attribution_lease(&self) -> bool {
        let now = Instant::now();
        self.attribution_lease
            .active_lease()
            .is_some_and(|lease| now < lease.expires_at)
    }

    /// Returns `true` if retained captures, open OpGroup windows, dirty editor buffers,
    /// or unsettled watcher items are currently pending.
    pub fn has_pending_work(&self) -> bool {
        !self.pending.is_empty()
            || self.opgroups_active_deadline_ms.is_some()
            || !self.dirty_buffers.is_empty()
            || self.watcher_pending_count() > 0
    }

    /// Refreshes cached summary fields (`cached_last_lsn`, `cached_open_conflicts`,
    /// `cached_active_views`) from the currently loaded store when the WAL length changed.
    pub(crate) fn refresh_cached_store_summary(&mut self) {
        if let Some(ref store) = self.store {
            let wal_len = store.records().len();
            if wal_len == self.cached_summary_wal_len {
                return;
            }
            self.cached_last_lsn = store.timeline().last_lsn();
            self.cached_open_conflicts = store
                .timeline()
                .open_conflicts(0)
                .map(|v| v.len())
                .unwrap_or(self.cached_open_conflicts);
            self.cached_active_views = crate::view_mgr::active_views(store.records())
                .into_keys()
                .collect();
            self.cached_summary_wal_len = wal_len;
        }
    }

    pub(crate) fn is_git_idle(&self) -> bool {
        self.git.state_name() == "idle"
    }

    pub(crate) fn git_poll_interval(&self) -> Duration {
        if self.is_git_idle() && !self.has_active_attribution_lease() {
            GIT_POLL_IDLE
        } else {
            GIT_POLL_ACTIVE
        }
    }

    pub(crate) fn trigram_index_path(&self) -> PathBuf {
        self.root
            .join(".sheaf")
            .join("derived")
            .join("index")
            .join("trigrams.idx")
    }

    pub(crate) fn save_trigram_index_if_dirty(&mut self) {
        if self.trigram_dirty && self.trigram_index.indexed_lsn > 0 {
            let idx_path = self.trigram_index_path();
            if self.trigram_index.save(&idx_path).is_ok() {
                self.trigram_dirty = false;
            }
        }
    }

    pub(crate) fn clear_trigram_warmup_cursor(&mut self) {
        self.trigram_warmup_cursor = None;
    }

    /// Advances trigram indexing during idle ticks without blocking the control loop:
    /// - If the index is already warm (`indexed_lsn > 0`) and lags either the
    ///   timeline state LSN or the WAL cursor (metadata batches such as
    ///   historical ViewSpawn), runs an incremental O(delta) sync and marks it
    ///   dirty.
    /// - If cold (`indexed_lsn == 0`) with existing WAL records, builds at most
    ///   [`TRIGRAM_WARMUP_BATCH`] pairs per tick and persists once complete.
    ///   The cold build claims the current WAL tail up front (pairs resolve
    ///   postings from the live timeline, which already reflects it) and
    ///   catches up later frames at the completion stamp, so a historical
    ///   spawn mid-warm-up is never skipped.
    pub(crate) fn step_trigram_warmup(&mut self) {
        let Some(store) = self.store.as_ref() else {
            return;
        };
        let gen_id = store.generation().id;
        let timeline = store.timeline();
        let target_lsn = timeline.last_lsn();
        let wal_tail = store.records().last().map(|r| r.lsn).unwrap_or(0);
        if self.trigram_index.generation_id != gen_id
            || self.trigram_index.indexed_lsn > target_lsn
            || self.trigram_index.wal_cursor > wal_tail
        {
            self.trigram_index = crate::grep::TrigramIndex::new(gen_id);
            self.trigram_dirty = false;
            self.trigram_warmup_cursor = None;
        }
        if self.trigram_warmup_cursor.is_none() && self.trigram_index.indexed_lsn == 0 {
            if store.records().is_empty() {
                return;
            }
            let mut pairs = Vec::new();
            for view in timeline.view_ids() {
                for file in timeline.file_ids() {
                    pairs.push((view, file));
                }
            }
            if pairs.is_empty() {
                self.trigram_index.indexed_lsn = target_lsn;
                self.trigram_index.wal_cursor = wal_tail;
                self.trigram_dirty = true;
                self.save_trigram_index_if_dirty();
                return;
            }
            // Claim the WAL tail now: the pairs below resolve every posting
            // from the live timeline, which already includes every committed
            // frame up to this position.
            self.trigram_index.wal_cursor = wal_tail;
            self.trigram_warmup_cursor = Some((gen_id, target_lsn, pairs, 0));
        }
        // Catch up frames appended since the claim (committed plans, new
        // Sheets, and metadata batches) while the pair build is in flight.
        if self.trigram_index.wal_cursor < wal_tail {
            if !self
                .trigram_index
                .sync_wal_delta(gen_id, timeline, store.records(), store.blobs())
            {
                // A history rewrite triggered a full rebuild; the index is
                // warm and the pair cursor is moot.
                self.trigram_dirty = true;
                self.trigram_warmup_cursor = None;
                self.save_trigram_index_if_dirty();
                return;
            }
            self.trigram_dirty = true;
        }
        if self.trigram_index.indexed_lsn > 0 {
            // Warm (e.g. a demand-path sync rebuilt the index while pairs
            // were in flight): the pair cursor is moot.
            self.trigram_warmup_cursor = None;
            return;
        }
        let finished = if let Some((cur_gen, _, pairs, next_idx)) = &mut self.trigram_warmup_cursor
        {
            if *cur_gen != gen_id {
                self.trigram_warmup_cursor = None;
                return;
            }
            let end = (*next_idx + TRIGRAM_WARMUP_BATCH).min(pairs.len());
            for &(view, file) in &pairs[*next_idx..end] {
                self.trigram_index
                    .index_pair_for_warmup(timeline, view, file, store.blobs());
            }
            *next_idx = end;
            *next_idx >= pairs.len()
        } else {
            false
        };
        if finished || self.trigram_warmup_cursor.is_some() {
            // Pairs were processed this tick (or the build just completed).
            self.trigram_dirty = true;
        }
        if finished {
            self.trigram_warmup_cursor = None;
            // Stamp against the CURRENT timeline state: pairs reflect it as
            // of their processing, and the delta above kept the WAL cursor
            // current, so one final O(delta-since-claim) catch-up suffices.
            self.trigram_index.indexed_lsn = timeline.last_lsn();
            self.trigram_index.sync(gen_id, timeline, store.records(), store.blobs());
            self.save_trigram_index_if_dirty();
        }
    }

    pub(crate) fn has_trigram_work(&self) -> bool {
        let Some(store) = self.store.as_ref() else {
            return false;
        };
        if self.trigram_warmup_cursor.is_some() {
            return true;
        }
        let wal_tail = store.records().last().map(|r| r.lsn).unwrap_or(0);
        self.trigram_index.indexed_lsn != store.timeline().last_lsn()
            || self.trigram_index.wal_cursor != wal_tail
    }

    fn note_opgroup_activity(&mut self) {
        self.opgroups_active_deadline_ms =
            Some(now_ms().saturating_add(self.opgroup_window_ms));
    }

    /// Ensures the in-memory [`Store`] is loaded (`ArmedWatch` -> `LoadedStore`),
    /// keeping the existing watcher backend, single-writer lock, and attribution lease intact.
    pub fn ensure_store_loaded(&mut self) -> Result<(), DaemonError> {
        if self.store.is_some() {
            return Ok(());
        }
        let before_load = self.cached_summary_wal_len;
        let store = Store::open(self.store_fs.clone(), self.root.clone())
            .map_err(|err| DaemonError::Store(err.to_string()))?;
        let gen_id = store.generation().id;
        let active_views = crate::view_mgr::active_views(store.records());
        self.view_leases
            .seed_from_annotations(store.timeline(), &active_views, Instant::now());
        let idx_path = self.trigram_index_path();
        self.store = Some(store);
        self.trigram_index = crate::grep::TrigramIndex::load(&idx_path, gen_id)
            .unwrap_or_else(|| crate::grep::TrigramIndex::new(gen_id));
        self.trigram_dirty = false;
        self.trigram_warmup_cursor = None;
        self.cached_summary_wal_len = usize::MAX;
        self.refresh_cached_store_summary();
        // Store::open itself may capture edits while waking an armed root.
        self.emit_wal_events_since_opt(Some(before_load));
        Ok(())
    }

    /// Unloads the heavy in-memory [`Store`] and derived trigram index during idle
    /// Watcher periods (`LoadedStore` -> `ArmedWatch`), keeping the watcher armed.
    ///
    /// Flushes idle OpGroup windows first and refuses (`false`) if unloaded, not in
    /// Watcher mode, or any pending work or active leases exist.
    pub fn unload_store_for_idle(&mut self) -> bool {
        if !self.is_store_loaded() || !matches!(self.backend, Backend::Watcher(_)) {
            return false;
        }
        self.flush_opgroups(false);
        if self.has_pending_work()
            || self.has_active_view_leases()
            || self.has_active_attribution_lease()
        {
            return false;
        }
        self.refresh_cached_store_summary();
        self.save_trigram_index_if_dirty();
        self.store = None;
        self.trigram_index = crate::grep::TrigramIndex::new(0);
        self.trigram_dirty = false;
        self.trigram_warmup_cursor = None;
        self.stats.secret_warnings.clear();
        trim_allocator();
        true
    }

    pub(crate) fn stream_records_cursor(&self) -> Option<usize> {
        (self.has_stream_subscribers() && self.store.is_some())
            .then(|| self.store().records().len())
    }

    pub(crate) fn emit_stream_event<F>(&mut self, event: &str, lsn: Option<u64>, build_data: F)
    where
        F: FnOnce() -> serde_json::Value,
    {
        if !self.has_stream_subscribers() {
            return;
        }
        let ev = StreamEvent {
            version: sheaf_protocol::PROTOCOL_VERSION,
            event: event.to_owned(),
            root: Some(self.root.display().to_string()),
            lsn,
            dropped: None,
            data: build_data(),
        };
        if let Some(ref mut server) = self.server {
            server.emit_stream_event(&ev);
        } else {
            self.pending_stream_events.push(ev);
        }
    }

    pub(crate) fn emit_wal_events_since_opt(&mut self, records_before: Option<usize>) {
        let Some(start) = records_before else {
            return;
        };
        if !self.has_stream_subscribers() || self.store.is_none() {
            return;
        }
        let events = {
            let store = self.store();
            let records = store.records();
            if start >= records.len() {
                return;
            }
            let tl = store.timeline();
            let paths = tl.path_state(0).ok();
            let actors = tl.actors();
            let root_str = self.root.display().to_string();
            let mut out = Vec::new();
            for entry in &records[start..] {
                match &entry.record {
                    Record::Sheet(sheet) => {
                        let path = paths
                            .as_ref()
                            .and_then(|ps| ps.path_of(sheet.file_id))
                            .map(|p| p.as_str().to_owned());
                        let actor = actors
                            .name(tl.sheet_effective_actor(sheet))
                            .map(str::to_owned);
                        let conflict = sheet.flags.contains(SheetFlags::CONFLICT);
                        out.push(StreamEvent {
                            version: sheaf_protocol::PROTOCOL_VERSION,
                            event: "sheet".to_owned(),
                            root: Some(root_str.clone()),
                            lsn: Some(entry.lsn),
                            dropped: None,
                            data: serde_json::json!({
                                "sheet_id": sheet.id,
                                "file_id": sheet.file_id,
                                "path": path,
                                "actor": actor,
                                "conflict": conflict,
                            }),
                        });
                        if conflict {
                            out.push(StreamEvent {
                                version: sheaf_protocol::PROTOCOL_VERSION,
                                event: "conflict".to_owned(),
                                root: Some(root_str.clone()),
                                lsn: Some(entry.lsn),
                                dropped: None,
                                data: serde_json::json!({
                                    "sheet_id": sheet.id,
                                    "file_id": sheet.file_id,
                                    "path": path,
                                    "actor": actor,
                                }),
                            });
                        }
                    }
                    Record::Chapter(ch) => {
                        out.push(StreamEvent {
                            version: sheaf_protocol::PROTOCOL_VERSION,
                            event: "chapter_open".to_owned(),
                            root: Some(root_str.clone()),
                            lsn: Some(entry.lsn),
                            dropped: None,
                            data: serde_json::json!({
                                "chapter_id": ch.id,
                                "label": ch.label,
                                "view_id": ch.view_id,
                                "pinned": ch.pinned,
                            }),
                        });
                    }
                    Record::CommitFrame {
                        sha,
                        start_lsn,
                        end_lsn,
                        branch,
                        message,
                        amended,
                    } => {
                        out.push(StreamEvent {
                            version: sheaf_protocol::PROTOCOL_VERSION,
                            event: "commit_frame".to_owned(),
                            root: Some(root_str.clone()),
                            lsn: Some(entry.lsn),
                            dropped: None,
                            data: serde_json::json!({
                                "sha": sha,
                                "start_lsn": start_lsn,
                                "end_lsn": end_lsn,
                                "branch": branch,
                                "message": message,
                                "amended": amended,
                            }),
                        });
                    }
                    Record::Annotation(ann) => {
                        if let AnnotationTarget::Chapter(cid) = &ann.target {
                            if ann.metadata.get("collapsed").map(String::as_str) == Some("true") {
                                out.push(StreamEvent {
                                    version: sheaf_protocol::PROTOCOL_VERSION,
                                    event: "chapter_close".to_owned(),
                                    root: Some(root_str.clone()),
                                    lsn: Some(entry.lsn),
                                    dropped: None,
                                    data: serde_json::json!({
                                        "chapter_id": cid,
                                        "commit_sha": ann.metadata.get("commit_sha"),
                                        "commit_mode": ann.metadata.get("commit_mode"),
                                    }),
                                });
                            }
                        }
                    }
                    Record::ViewDrop { view, .. } => {
                        out.push(StreamEvent {
                            version: sheaf_protocol::PROTOCOL_VERSION,
                            event: "view_drop".to_owned(),
                            root: Some(root_str.clone()),
                            lsn: Some(entry.lsn),
                            dropped: None,
                            data: serde_json::json!({
                                "view_id": view,
                            }),
                        });
                    }
                    _ => {}
                }
            }
            out
        };
        for ev in events {
            if let Some(ref mut server) = self.server {
                server.emit_stream_event(&ev);
            } else {
                self.pending_stream_events.push(ev);
            }
        }
    }

    /// Cleans up connection-bound View leases and attribution leases for closed
    /// control connections.
    pub fn drain_closed_connections(&mut self, closed_ids: &[u64]) {
        if closed_ids.is_empty() {
            return;
        }
        let now = Instant::now();
        for &cid in closed_ids {
            self.view_leases.on_connection_closed(cid, now);
            if self.attribution_lease.on_connection_closed(cid) {
                self.emit_stream_event("attribution_lease", None, || {
                    serde_json::json!({
                        "action": "connection_closed",
                        "conn_id": cid,
                        "active": false,
                        "trusted": false,
                    })
                });
            }
        }
    }

    pub(crate) fn poll_git_state(&mut self) {
        if self.store.is_none() {
            return;
        }
        let records_before = self.stream_records_cursor();
        let wal_len_before = self.store.as_ref().expect("store available").records().len();
        let episode = self
            .git
            .poll(self.store.as_mut().expect("store available"), 75);
        if self.git.state_name() != "idle" {
            self.attribution_lease.note_downgrade(None, "git_active");
        }
        let wal_len_after = self.store.as_ref().expect("store available").records().len();
        if episode.is_some() || wal_len_after != wal_len_before {
            self.refresh_cached_store_summary();
        }
        self.emit_wal_events_since_opt(records_before);
    }

    fn with_watcher_bridge<F>(&mut self, op: F) -> io::Result<()>
    where
        F: FnOnce(&mut WatcherBackend, &mut CaptureBridge<'_>) -> io::Result<()>,
    {
        if self.has_active_attribution_lease() {
            self.poll_git_state();
        }
        let git_idle = self.git.state_name() == "idle";
        if !git_idle {
            self.attribution_lease.note_downgrade(None, "git_active");
        }
        let has_lease_session = git_idle
            && self
                .attribution_lease
                .active_lease()
                .is_some_and(|l| l.session.is_some());
        let commits_before = self.stats.commits;
        let Backend::Watcher(backend) = &mut self.backend else {
            return Err(io::Error::other("watcher backend unavailable"));
        };
        let mut bridge = CaptureBridge::new_tracked(
            self.store.as_mut().expect("store available"),
            &mut self.stats,
            &mut self.pending,
            &mut self.opgroups,
            Some(&mut self.reuse),
            self.reuse_window_ms,
        );
        if git_idle {
            bridge =
                bridge.with_attribution_lease(&mut self.attribution_lease, &self.dirty_buffers);
        }
        let res = op(backend, &mut bridge);
        if self.stats.commits > commits_before {
            if has_lease_session {
                self.note_opgroup_activity();
            }
            self.refresh_cached_store_summary();
        }
        res
    }

    /// Post-import reconciliation: buffered events are reconciled through
    /// the normal source sink (§4.1 startup reconciliation). Unchanged data
    /// is a no-op (no empty WAL txns); changed observations commit.
    fn initial_import(&mut self) -> Result<(), DaemonError> {
        if !matches!(self.backend, Backend::Watcher(_)) {
            return Ok(());
        }
        self.with_watcher_bridge(|backend, bridge| backend.reconcile(bridge))
            .map_err(|err| DaemonError::Backend(format!("initial reconciliation failed: {err}")))?;
        tracing::info!(
            events = self.stats.events_processed,
            commits = self.stats.commits,
            "initial reconciliation complete"
        );
        Ok(())
    }

    /// Runs one non-control capture, git, OpGroup, and maintenance tick.
    pub fn poll_capture_and_maintenance(&mut self, watcher_timeout: Duration) -> io::Result<()> {
        let mut effective_watcher_timeout = watcher_timeout;
        if self.store.is_none() {
            if !matches!(self.backend, Backend::Watcher(_)) {
                return Ok(());
            }
            let needs_load = if self.watcher_pending_count() > 0 {
                true
            } else {
                effective_watcher_timeout = Duration::ZERO;
                let mut probe = ProbeCaptureSink::default();
                let res = match &mut self.backend {
                    Backend::Watcher(backend) => backend.poll(watcher_timeout, &mut probe),
                    _ => Ok(()),
                };
                match res {
                    Ok(()) => probe.triggered || self.watcher_pending_count() > 0,
                    Err(_) if probe.triggered => true,
                    Err(err) => return Err(err),
                }
            };
            if !needs_load {
                return Ok(());
            }
            self.ensure_store_loaded()
                .map_err(|err| io::Error::other(err.to_string()))?;
        }
        if self.last_git_poll.elapsed() >= self.git_poll_interval() {
            self.last_git_poll = Instant::now();
            self.poll_git_state();
        }
        let records_before = self.stream_records_cursor();
        #[cfg(target_os = "linux")]
        {
            if matches!(self.backend, Backend::Watcher(_)) {
                self.with_watcher_bridge(|backend, bridge| {
                    backend.poll(effective_watcher_timeout, bridge)
                })?;
            } else {
                self.drain_fuse_sink_opts(false);
            }
        }
        #[cfg(windows)]
        {
            if matches!(self.backend, Backend::Watcher(_)) {
                self.with_watcher_bridge(|backend, bridge| {
                    backend.poll(effective_watcher_timeout, bridge)
                })?;
            } else if matches!(self.backend, Backend::WinFsp(_)) {
                self.drain_winfsp_sink();
                self.poll_winfsp_backing_watcher(Duration::from_millis(5))?;
            }
        }
        #[cfg(not(any(target_os = "linux", windows)))]
        {
            self.with_watcher_bridge(|backend, bridge| {
                backend.poll(effective_watcher_timeout, bridge)
            })?;
        }
        self.flush_opgroups(false);
        self.emit_wal_events_since_opt(records_before);

        if self.last_mem_trim.elapsed() >= MEM_TRIM_INTERVAL {
            self.last_mem_trim = Instant::now();
            let (auto_reap, stale_after_s) = {
                let vcfg = &self.store.as_ref().expect("store available").config().views;
                (vcfg.auto_reap, vcfg.stale_after_s)
            };
            if auto_reap && !self.stats.commit_uncertain {
                let reap_cursor = self.stream_records_cursor();
                let active_before = crate::view_mgr::active_views(
                    self.store.as_ref().expect("store available").records(),
                );
                let store = self.store.as_mut().expect("store available");
                let _ = crate::view_mgr::cleanup_orphan_views(
                    store,
                    &self.dirty_buffers,
                    &self.view_leases,
                    Instant::now(),
                    "sheaf/auto-reap",
                    false,
                    Some(stale_after_s),
                    None,
                    false,
                );
                let active_after = crate::view_mgr::active_views(
                    self.store.as_ref().expect("store available").records(),
                );
                for (vname, vmeta) in active_before {
                    if !active_after.contains_key(&vname) {
                        self.view_leases.remove(&vname);
                        self.trigram_index.drop_view(vmeta.id);
                    }
                }
                self.refresh_cached_store_summary();
                self.emit_wal_events_since_opt(reap_cursor);
            }
            let evicted = self
                .store
                .as_mut()
                .expect("store available")
                .evict_cold_trees(MAX_RESIDENT_TREES);
            trim_allocator();
            if evicted > 0 {
                tracing::debug!(evicted, "evicted cold fugue trees and trimmed heap");
            }
        }
        self.maybe_emit_health_change();
        Ok(())
    }

    /// The main loop: serve control connections, process capture events, and
    /// complete pending unmounts, until shutdown.
    pub fn event_loop(&mut self) -> Result<(), DaemonError> {
        while !self.shutdown.load(Ordering::SeqCst) && !signal_shutdown() {
            // 0. Poll gitdir state machine periodically (50ms active / 500ms idle, §5.4).
            if self.last_git_poll.elapsed() >= self.git_poll_interval() {
                self.last_git_poll = Instant::now();
                self.poll_git_state();
            }
            // 1. Service every ready control connection on this thread.
            #[cfg(unix)]
            {
                let mut server = self.server.take().expect("control server available");
                if let Err(err) = server.accept_pending() {
                    self.server = Some(server);
                    return Err(err.into());
                }
                self.external_stream_active = server.subscriber_count() > 0;
                let mut closed_ids = server.service_clients(&mut |req, cid| {
                    let resp = self.dispatch_with_conn(req, Some(cid));
                    self.refresh_cached_store_summary();
                    resp
                });
                self.external_stream_active = false;
                for ev in self.pending_stream_events.drain(..) {
                    server.emit_stream_event(&ev);
                }
                server.flush_outbound();
                closed_ids.extend(server.drain_closed_conns());
                self.server = Some(server);
                self.drain_closed_connections(&closed_ids);
            }
            #[cfg(windows)]
            {
                let mut server = self.server.take().expect("control server available");
                let closed_ids = server.drain_closed_conns();
                self.external_stream_active = server.subscriber_count() > 0;
                while let Some(pending) = server.try_recv() {
                    let response = self.dispatch_with_conn(&pending.request, Some(pending.conn_id));
                    self.refresh_cached_store_summary();
                    pending.reply(response);
                }
                self.external_stream_active = false;
                for ev in self.pending_stream_events.drain(..) {
                    server.emit_stream_event(&ev);
                }
                self.server = Some(server);
                self.drain_closed_connections(&closed_ids);
            }
            if self.shutdown.load(Ordering::SeqCst) || signal_shutdown() {
                break;
            }
            // 2. Process backend events.
            let records_before = self.stream_records_cursor();
            #[cfg(target_os = "linux")]
            {
                if matches!(self.backend, Backend::Watcher(_)) {
                    let now = Instant::now();
                    if self.poll_retry.is_due(now) {
                        match self.with_watcher_bridge(|backend, bridge| {
                            backend.poll(Duration::ZERO, bridge)
                        }) {
                            Ok(()) => self.poll_retry.on_success(),
                            Err(err) => {
                                let decision = self.poll_retry.on_failure(Instant::now());
                                if decision.should_log {
                                    tracing::error!(
                                        error = %err,
                                        streak = decision.streak,
                                        backoff_ms = decision.backoff_ms,
                                        suppressed = decision.suppressed,
                                        retained = self.pending.len(),
                                        "capture backend poll failed; events are retained"
                                    );
                                }
                            }
                        }
                    }
                } else {
                    self.drain_fuse_sink_opts(false);
                }
            }
            #[cfg(windows)]
            {
                if matches!(self.backend, Backend::Watcher(_)) {
                    let now = Instant::now();
                    if self.poll_retry.is_due(now) {
                        match self.with_watcher_bridge(|backend, bridge| {
                            backend.poll(IDLE_POLL, bridge)
                        }) {
                            Ok(()) => self.poll_retry.on_success(),
                            Err(err) => {
                                let decision = self.poll_retry.on_failure(Instant::now());
                                if decision.should_log {
                                    tracing::error!(
                                        error = %err,
                                        streak = decision.streak,
                                        backoff_ms = decision.backoff_ms,
                                        suppressed = decision.suppressed,
                                        retained = self.pending.len(),
                                        "capture backend poll failed; events are retained"
                                    );
                                }
                            }
                        }
                    } else if let Some(rem) = self.poll_retry.remaining(now) {
                        std::thread::sleep(rem.min(IDLE_POLL));
                    }
                } else if matches!(self.backend, Backend::WinFsp(_)) {
                    self.drain_winfsp_sink();
                    let now = Instant::now();
                    if self.poll_retry.is_due(now) {
                        match self.poll_winfsp_backing_watcher(Duration::from_millis(5)) {
                            Ok(()) => self.poll_retry.on_success(),
                            Err(err) => {
                                let decision = self.poll_retry.on_failure(Instant::now());
                                if decision.should_log {
                                    tracing::error!(
                                        error = %err,
                                        streak = decision.streak,
                                        backoff_ms = decision.backoff_ms,
                                        suppressed = decision.suppressed,
                                        retained = self.pending.len(),
                                        "winfsp backing watcher poll failed; events are retained"
                                    );
                                }
                            }
                        }
                    } else if let Some(rem) = self.poll_retry.remaining(now) {
                        std::thread::sleep(rem.min(Duration::from_millis(5)));
                    }
                }
            }
            #[cfg(not(any(target_os = "linux", windows)))]
            {
                let now = Instant::now();
                if self.poll_retry.is_due(now) {
                    match self
                        .with_watcher_bridge(|backend, bridge| backend.poll(Duration::ZERO, bridge))
                    {
                        Ok(()) => self.poll_retry.on_success(),
                        Err(err) => {
                            let decision = self.poll_retry.on_failure(Instant::now());
                            if decision.should_log {
                                tracing::error!(
                                    error = %err,
                                    streak = decision.streak,
                                    backoff_ms = decision.backoff_ms,
                                    suppressed = decision.suppressed,
                                    retained = self.pending.len(),
                                    "capture backend poll failed; events are retained"
                                );
                            }
                        }
                    }
                }
            }
            // §4.4: flush due OpGroup windows at the idle deadline.
            self.flush_opgroups(false);
            self.emit_wal_events_since_opt(records_before);
            // Periodic memory maintenance: evict cold FugueTrees, reap expired
            // orphan views, and return freed glibc heap pages to the OS.
            if self.last_mem_trim.elapsed() >= MEM_TRIM_INTERVAL {
                self.last_mem_trim = Instant::now();
                let (auto_reap, stale_after_s) = {
                    let vcfg = &self.store.as_ref().expect("store available").config().views;
                    (vcfg.auto_reap, vcfg.stale_after_s)
                };
                if auto_reap && !self.stats.commit_uncertain {
                    let reap_cursor = self.stream_records_cursor();
                    let active_before = crate::view_mgr::active_views(
                        self.store.as_ref().expect("store available").records(),
                    );
                    let store = self.store.as_mut().expect("store available");
                    let _ = crate::view_mgr::cleanup_orphan_views(
                        store,
                        &self.dirty_buffers,
                        &self.view_leases,
                        Instant::now(),
                        "sheaf/auto-reap",
                        false,
                        Some(stale_after_s),
                        None,
                        false,
                    );
                    let active_after = crate::view_mgr::active_views(
                        self.store.as_ref().expect("store available").records(),
                    );
                    for (vname, vmeta) in active_before {
                        if !active_after.contains_key(&vname) {
                            self.view_leases.remove(&vname);
                            self.trigram_index.drop_view(vmeta.id);
                        }
                    }
                    self.emit_wal_events_since_opt(reap_cursor);
                }
                let evicted = self
                    .store
                    .as_mut()
                    .expect("store available")
                    .evict_cold_trees(MAX_RESIDENT_TREES);
                trim_allocator();
                if evicted > 0 {
                    tracing::debug!(evicted, "evicted cold fugue trees and trimmed heap");
                }
            }
            // 3. Complete a pending unmount (down/shutdown async path) and advance
            //    bounded trigram index warm-up / incremental sync.
            if self.store.is_some() {
                self.step_trigram_warmup();
            }
            #[cfg(target_os = "linux")]
            self.check_unmount_complete();
            self.maybe_emit_health_change();
            // Flush any stream events emitted during capture/maintenance before sleeping.
            #[cfg(unix)]
            {
                let closed_ids = if let Some(server) = self.server.as_mut() {
                    server.flush_outbound();
                    server.drain_closed_conns()
                } else {
                    Vec::new()
                };
                self.drain_closed_connections(&closed_ids);
            }
            // 4. Multiplexed wait across control listener, active clients, and inotify.
            #[cfg(unix)]
            if !self.shutdown.load(Ordering::SeqCst)
                && !signal_shutdown()
                && !self
                    .server
                    .as_ref()
                    .is_some_and(|s| s.has_pending_buffered_frames())
            {
                self.wait_for_events();
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    fn wait_for_events(&self) {
        let Some(server) = self.server.as_ref() else {
            return;
        };
        let now = Instant::now();
        let backing_off = self.poll_retry.is_backing_off(now);
        let client_fds = server.client_poll_fds();
        let mut fds = Vec::with_capacity(2 + client_fds.len());
        fds.push(libc::pollfd {
            fd: server.listener_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        // Omit inotify_fd while capture polling is backed off so unread kernel
        // events cannot spin `poll(2)` at 100% CPU before the retry deadline.
        #[cfg(target_os = "linux")]
        if !backing_off {
            if let Backend::Watcher(ref w) = self.backend {
                fds.push(libc::pollfd {
                    fd: w.inotify_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                });
            }
        }
        for (fd, events) in client_fds {
            fds.push(libc::pollfd {
                fd,
                events,
                revents: 0,
            });
        }
        let mut wait = {
            #[cfg(target_os = "linux")]
            {
                if matches!(self.backend, Backend::Watcher(_)) {
                    let truly_idle = !backing_off
                        && self.watcher_pending_count() == 0
                        && self.pending.is_empty()
                        && self.is_git_idle()
                        && self.opgroups_active_deadline_ms.is_none();
                    if truly_idle {
                        WATCHER_IDLE_POLL
                    } else {
                        IDLE_POLL
                    }
                } else {
                    FUSE_IDLE
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                IDLE_POLL
            }
        };
        if self.has_trigram_work() {
            wait = wait.min(IDLE_POLL);
        }
        if let Some(retry_wait) = self.poll_retry.remaining(now) {
            wait = wait.min(retry_wait);
        }
        let git_rem = self
            .git_poll_interval()
            .saturating_sub(now.saturating_duration_since(self.last_git_poll));
        wait = wait.min(git_rem);
        let trim_rem =
            MEM_TRIM_INTERVAL.saturating_sub(now.saturating_duration_since(self.last_mem_trim));
        wait = wait.min(trim_rem);
        if let Some(ctrl_wait) = server.next_poll_timeout(now) {
            wait = wait.min(ctrl_wait);
        }
        let timeout_ms = wait.as_millis().min(i32::MAX as u128) as i32;
        // SAFETY: `fds` points to valid `pollfd` entries for `fds.len()`.
        let _ = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
    }

    /// Shutdown cleanup: unmount (lazy fallback), remove the marker and the
    /// socket, release the lock.
    pub fn finish(mut self) {
        if let Some(ring) = self.watcher_ring_mut() {
            if let Err(err) = ring.flush_all() {
                tracing::error!(error = %err, "failed to flush volatile recovery ring at shutdown");
            }
        }
        #[cfg(target_os = "linux")]
        {
            // Ordinary shutdown: stop and reap ONLY the owned watchdog child
            // first — it must not act during shutdown (a crash leaves the
            // independent child alive by design; drops never run there).
            if let Backend::Fuse(state) = &mut self.backend {
                if let Some(child) = state.watchdog.take() {
                    stop_owned_watchdog(child);
                }
            }
            // Clear `.sheaf/` and `.git/` backing-fd bypass BEFORE dropping the old
            // FuseState (and its BackingFd) so subsequent I/O uses direct `root`.
            self.store_fs.clear();
            self.git.set_backing_root(None);
        }
        // §4.4: drive grouping to completion at shutdown (confirmed windows
        // persist; dissolved ones leave ordinary per-save Sheets).
        self.flush_opgroups(true);
        self.save_trigram_index_if_dirty();
        #[cfg(target_os = "linux")]
        {
            let handle = match &mut self.backend {
                Backend::Fuse(state) => state.handle.take(),
                Backend::Watcher(_) => None,
            };
            if let Some(handle) = handle {
                // Lazy on shutdown: never hang exit on busy holders (§4.2).
                // The unmount drains queued observations through the sink,
                // whose commits run on THIS thread: run it on its own thread
                // and keep serving deliveries until it finishes (the same loop
                // design `down` uses).
                let (tx, rx) = mpsc::channel();
                std::thread::spawn(move || {
                    let _ = tx.send(handle.unmount(true));
                });
                let result = loop {
                    match rx.try_recv() {
                        Ok(result) => break result,
                        Err(mpsc::TryRecvError::Disconnected) => {
                            break Err(io::Error::other("unmount thread ended without a result"));
                        }
                        Err(mpsc::TryRecvError::Empty) => {
                            self.drain_fuse_sink();
                            std::thread::sleep(Duration::from_millis(1));
                        }
                    }
                };
                match result {
                    Ok(()) => tracing::info!("fuse mount unmounted at shutdown"),
                    Err(err) => {
                        tracing::warn!(error = %err, "fuse unmount at shutdown failed; attempting lazy unmount");
                        if let Err(err) = sheaf_capture::fuse::lazy_unmount(&self.root) {
                            tracing::error!(error = %err, "lazy unmount at shutdown failed");
                        }
                    }
                }
            } else if let Backend::Fuse(state) = &self.backend {
                // A `down` unmount may still be in flight on its own thread,
                // waiting on deliveries only this thread commits: keep serving
                // them for the grace period.
                let done = state.unmount_done.clone();
                let deadline = Instant::now() + UNMOUNT_GRACE;
                while !done.load(Ordering::SeqCst) && Instant::now() < deadline {
                    self.drain_fuse_sink();
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            // Exit never strands our mount: whatever path left it attached (an
            // unfinished or refused `down`), this daemon serves it only while
            // alive, so detach it lazily now.
            if matches!(
                watchdog::mountinfo_fstype(&self.root).as_ref().map(|t| t.as_deref()),
                Ok(Some(watchdog::SHEAF_FSTYPE))
            ) {
                tracing::warn!("sheaf mount still attached at shutdown; detaching lazily");
                if let Err(err) = sheaf_capture::fuse::lazy_unmount(&self.root) {
                    tracing::error!(error = %err, "lazy unmount at shutdown failed");
                }
            }
            let _ = std::fs::remove_file(&self.marker);
        }
        #[cfg(windows)]
        {
            if matches!(self.backend, Backend::WinFsp(_)) {
                if let Err(err) = self.unmount_winfsp() {
                    tracing::error!(error = %err, "winfsp unmount at shutdown failed");
                }
            }
        }
        if let Some(server) = self.server.take() {
            server.remove_socket();
        }
        drop(self.lock.take());
        tracing::info!("daemon stopped");
    }

    /// Drains queued FUSE capture deliveries with immediate flush (`force_flush = true`).
    #[cfg(target_os = "linux")]
    pub(crate) fn drain_fuse_sink(&mut self) {
        self.drain_fuse_sink_opts(true);
    }

    /// Drains queued FUSE capture deliveries, optionally buffering up to
    /// `storage.batch_ms` / `max_group_events` / `max_group_bytes` (anchored
    /// to the first queued delivery) before running ONE shared WAL + HIGHWATER
    /// durability barrier and replying to every delivery ONLY after `sync()`.
    #[cfg(target_os = "linux")]
    pub(crate) fn drain_fuse_sink_opts(&mut self, force_flush: bool) {
        let (fsync_always, batch_ms, max_events, max_bytes) = {
            let cfg = &self.store.as_ref().expect("store available").config().storage;
            (
                cfg.fsync == "always",
                cfg.batch_ms,
                cfg.max_group_events,
                cfg.max_group_bytes,
            )
        };
        let deliveries: Vec<CaptureDelivery> = {
            let Backend::Fuse(state) = &mut self.backend else {
                return;
            };
            while let Ok(delivery) = state.sink_rx.try_recv() {
                if state.group_queue.is_empty() && !fsync_always && batch_ms > 0 {
                    state.group_deadline = Some(Instant::now() + Duration::from_millis(batch_ms));
                }
                let del_events = delivery.events.len();
                let del_bytes: u64 = delivery
                    .events
                    .iter()
                    .map(|e| match e {
                        CaptureEvent::Upsert { bytes, .. } => bytes.len() as u64,
                        _ => 256,
                    })
                    .sum();
                state.group_events = state.group_events.saturating_add(del_events);
                state.group_bytes = state.group_bytes.saturating_add(del_bytes);
                state.group_queue.push(delivery);
            }
            if state.group_queue.is_empty() {
                return;
            }
            let due = force_flush
                || fsync_always
                || batch_ms == 0
                || state.group_events >= max_events
                || state.group_bytes >= max_bytes
                || state
                    .group_deadline
                    .is_none_or(|deadline| Instant::now() >= deadline);
            if !due {
                return;
            }
            state.group_deadline = None;
            state.group_events = 0;
            state.group_bytes = 0;
            std::mem::take(&mut state.group_queue)
        };

        let total_events: usize = deliveries.iter().map(|d| d.events.len()).sum();
        let use_group = !fsync_always && total_events > 1;
        if use_group {
            self.store
                .as_mut()
                .expect("store available")
                .set_capture_group_mode(true);
        }

        // Process deliveries sequentially against the working timeline, holding
        // back replies until the shared WAL sync barrier succeeds.
        struct StagedDelivery {
            reply: mpsc::Sender<sheaf_capture::BatchDeliveryResult>,
            acked: usize,
            error: Option<io::Error>,
            feedback: Vec<(PathBuf, Option<String>)>,
            has_session: bool,
        }

        let commits_before = self.stats.commits;
        let mut staged: Vec<StagedDelivery> = Vec::with_capacity(deliveries.len());
        let mut halted = false;

        for CaptureDelivery { events, reply } in deliveries {
            if halted {
                let _ = reply.send(sheaf_capture::BatchDeliveryResult::partial(
                    0,
                    io::Error::other("earlier capture delivery in batch failed"),
                ));
                continue;
            }
            let mut acked = 0usize;
            let mut delivery_err: Option<io::Error> = None;
            let mut feedback_all: Vec<(PathBuf, Option<String>)> = Vec::new();
            let mut any_session = false;
            for event in events {
                let feedback = event_feedback_paths(&event);
                if event_has_session(&event) {
                    any_session = true;
                }
                let now = now_ms();
                let mut drive = OpGroupDrive {
                    tracker: &mut self.opgroups,
                    now_ms: now,
                };
                let mut reuse = ReuseDrive {
                    table: &mut self.reuse,
                    window_ms: self.reuse_window_ms,
                    now_ms: now,
                };
                match process_event(
                    self.store.as_mut().expect("store available"),
                    &mut self.stats,
                    &mut self.pending,
                    event,
                    Some(&mut drive),
                    Some(&mut reuse),
                ) {
                    Ok(()) => {
                        acked += 1;
                        feedback_all.extend(feedback);
                    }
                    Err(err) => {
                        delivery_err = Some(err);
                        halted = true;
                        break;
                    }
                }
            }
            staged.push(StagedDelivery {
                reply,
                acked,
                error: delivery_err,
                feedback: feedback_all,
                has_session: any_session,
            });
        }

        if use_group {
            let store = self.store.as_mut().expect("store available");
            store.set_capture_group_mode(false);
            if let Err(flush_err) = store.flush_group_commit() {
                self.stats.commit_uncertain = true;
                tracing::error!(
                    error = %flush_err,
                    "FUSE group commit flush failed; mutations halted under the lock"
                );
                let msg = format!("group commit flush failed: {flush_err}");
                for item in staged {
                    let _ = item.reply.send(sheaf_capture::BatchDeliveryResult::partial(
                        0,
                        io::Error::other(msg.clone()),
                    ));
                }
                return;
            }
        }

        // WAL barrier is now durable: update summaries, send projection
        // feedback, and acknowledge every committed prefix.
        let any_committed = self.stats.commits > commits_before;
        if any_committed {
            self.refresh_cached_store_summary();
        }
        let mut any_session_committed = false;
        for item in staged {
            if item.acked > 0 {
                if item.has_session {
                    any_session_committed = true;
                }
                if let Err(err) = projection_entries_for_paths(
                    &item.feedback,
                    self.store.as_ref().expect("store available"),
                )
                .and_then(|entries| self.note_projection_committed(&entries))
                {
                    let _ = item.reply.send(sheaf_capture::BatchDeliveryResult::partial(
                        item.acked,
                        io::Error::other(format!(
                            "projection feedback failed after durable commit: {err}"
                        )),
                    ));
                    continue;
                }
            }
            let res = match item.error {
                Some(err) => sheaf_capture::BatchDeliveryResult::partial(item.acked, err),
                None => sheaf_capture::BatchDeliveryResult::ok(item.acked),
            };
            let _ = item.reply.send(res);
        }
        if any_session_committed && any_committed {
            self.note_opgroup_activity();
        }
    }

    /// Completes a pending unmount and restores watcher reconciliation.
    #[cfg(target_os = "linux")]
    fn check_unmount_complete(&mut self) {
        let done = match &self.backend {
            Backend::Fuse(state) => state.unmount_done.load(Ordering::SeqCst),
            _ => false,
        };
        if !done {
            return;
        }
        let result = match &mut self.backend {
            Backend::Fuse(state) => state.unmount_result.lock().unwrap().take(),
            _ => None,
        };
        match result {
            Some(Ok(())) => {
                tracing::info!("fuse mount unmounted; restoring watcher reconciliation");
                if let Err(err) = self.restore_watcher() {
                    tracing::error!(error = %err, "watcher backend restore failed");
                }
            }
            Some(Err(err)) => {
                tracing::error!(error = %err, "fuse unmount failed; lazy unmount remains available via down");
            }
            None => {}
        }
    }

    /// Rebuilds the watcher backend after an unmount and reconciles, so
    /// changes that happened behind the mount are captured (§4.2).
    #[cfg(target_os = "linux")]
    pub(crate) fn restore_watcher(&mut self) -> Result<(), DaemonError> {
        // Ordinary down: stop and reap ONLY the owned watchdog child (the
        // handle avoids killing recycled PIDs; no broad process kills).
        if let Backend::Fuse(state) = &mut self.backend {
            if let Some(child) = state.watchdog.take() {
                stop_owned_watchdog(child);
            }
        }
        // Clear `.sheaf/` and `.git/` backing-fd bypass BEFORE dropping the old
        // FuseState (and its BackingFd) so subsequent I/O uses direct `root`.
        self.store_fs.clear();
        self.git.set_backing_root(None);
        // User config loads here too (post-unmount restore): tuning is
        // never silently defaulted; malformed config is an explicit error.
        let options = CaptureOptions::from_config(&self.root.join(".sheaf").join("config.toml"))
            .map_err(|err| DaemonError::Backend(format!("capture config load failed: {err}")))?;
        self.opgroup_window_ms = options.opgroup_window_ms;
        self.reuse_window_ms =
            sheaf_store::config::StoreConfig::load(&RealFs, &self.root.join(".sheaf"))
                .map_err(|err| DaemonError::Backend(format!("identity config load failed: {err}")))?
                .identity
                .reuse_window_ms;
        let backend = WatcherBackend::new(self.root.clone(), options)
            .map_err(|err| DaemonError::Backend(err.to_string()))?;
        self.backend = Backend::Watcher(backend);
        self.with_watcher_bridge(|backend, bridge| backend.reconcile(bridge))
            .map_err(|err| DaemonError::Backend(format!("watcher reconciliation failed: {err}")))?;
        self.maybe_emit_health_change();
        Ok(())
    }

    /// Drain/reconcile barrier before a protocol mutation (§4.1 mutation
    /// barrier).
    ///
    /// Watcher mode: the backend's deterministic mutation barrier (drain,
    /// flush pending captures and rename pairing, full reconciliation).
    /// FUSE mode: a synchronous backing-tree reconcile through the FUSE
    /// service (retained backing dirfd), then queued deliveries — never just
    /// a channel drain, never an unsupported stub.
    ///
    /// It also clears the §3.7 rule 3 reuse table: a mutation restructures
    /// state wholesale, and no pending revival may cross it.
    pub(crate) fn mutation_barrier(&mut self) -> Result<(), sheaf_protocol::RpcError> {
        let records_before = self.stream_records_cursor();
        #[cfg(target_os = "linux")]
        {
            if matches!(self.backend, Backend::Watcher(_)) {
                self.with_watcher_bridge(|backend, bridge| backend.mutation_barrier(bridge))
                    .map_err(|err| crate::error::io_error_to_rpc("mutation barrier failed", err))?;
            } else {
                self.reconcile_fuse_backing()?;
                self.drain_fuse_sink();
            }
        }
        #[cfg(windows)]
        {
            if matches!(self.backend, Backend::Watcher(_)) {
                self.with_watcher_bridge(|backend, bridge| backend.mutation_barrier(bridge))
                    .map_err(|err| crate::error::io_error_to_rpc("mutation barrier failed", err))?;
            } else if matches!(self.backend, Backend::WinFsp(_)) {
                self.reconcile_winfsp_backing()?;
                self.drain_winfsp_sink();
                self.barrier_winfsp_backing_watcher()?;
            }
        }
        #[cfg(not(any(target_os = "linux", windows)))]
        {
            self.with_watcher_bridge(|backend, bridge| backend.mutation_barrier(bridge))
                .map_err(|err| crate::error::io_error_to_rpc("mutation barrier failed", err))?;
        }
        // §4.4: confirm OpGroup windows before any mutation plans (Target::
        // OpGroup sees confirmed membership; flush_all decides every open
        // window).
        self.flush_opgroups(true);
        self.emit_wal_events_since_opt(records_before);
        // §3.7 rule 3: a mutation is a user-visible structural change — no
        // pending reuse entry may revive across it. The barrier is the
        // single choke point every protocol mutation passes, so the whole
        // table is cleared (conservative: entries live at most one window).
        self.reuse.clear();
        Ok(())
    }

    /// Fast queue barrier (Phase B): drains queued OS watcher events and
    /// settles pending captures without running a full `reconcile_walk`.
    pub(crate) fn fast_queue_barrier(&mut self) -> Result<(), sheaf_protocol::RpcError> {
        let records_before = self.stream_records_cursor();
        #[cfg(target_os = "linux")]
        {
            if matches!(self.backend, Backend::Watcher(_)) {
                self.with_watcher_bridge(|backend, bridge| backend.fast_queue_barrier(bridge))
                    .map_err(|err| {
                        crate::error::io_error_to_rpc("fast queue barrier failed", err)
                    })?;
            } else {
                self.reconcile_fuse_backing()?;
                self.drain_fuse_sink();
            }
        }
        #[cfg(windows)]
        {
            if matches!(self.backend, Backend::Watcher(_)) {
                self.with_watcher_bridge(|backend, bridge| backend.fast_queue_barrier(bridge))
                    .map_err(|err| {
                        crate::error::io_error_to_rpc("fast queue barrier failed", err)
                    })?;
            } else if matches!(self.backend, Backend::WinFsp(_)) {
                self.reconcile_winfsp_backing()?;
                self.drain_winfsp_sink();
                self.fast_barrier_winfsp_backing_watcher()?;
            }
        }
        #[cfg(not(any(target_os = "linux", windows)))]
        {
            self.with_watcher_bridge(|backend, bridge| backend.fast_queue_barrier(bridge))
                .map_err(|err| crate::error::io_error_to_rpc("fast queue barrier failed", err))?;
        }
        self.flush_opgroups(true);
        self.emit_wal_events_since_opt(records_before);
        Ok(())
    }

    /// Tier 1 digest-verified attribution (`reconcile_and_attribute`) using
    /// `fast_queue_barrier` + `sync_observed_path` without a full tree walk.
    pub(crate) fn run_reconcile_expected_writes(
        &mut self,
        params: &sheaf_protocol::ReconcileAndAttributeParams,
    ) -> Result<sheaf_protocol::ReconcileAndAttributeResult, sheaf_protocol::RpcError> {
        self.fast_queue_barrier()?;
        let records_before = self.stream_records_cursor();
        let store = self.store.as_mut().expect("store available");
        let dirty = &self.dirty_buffers;
        let stats = &mut self.stats;
        let pending = &mut self.pending;
        let opgroups = &mut self.opgroups;
        let reuse = &mut self.reuse;
        let reuse_window_ms = self.reuse_window_ms;
        let backend = &mut self.backend;
        let mut sync_observed = |rel: &Path| match backend {
            Backend::Watcher(w) => {
                let _ = w.sync_observed_path(rel);
            }
            #[cfg(target_os = "linux")]
            Backend::Fuse(_) => {}
            #[cfg(windows)]
            Backend::WinFsp(st) => {
                let _ = st.backing_watcher.sync_observed_path(rel);
            }
            #[cfg(windows)]
            Backend::Transitioning => {}
        };
        let res = crate::capture::reconcile_expected_writes(
            store,
            dirty,
            stats,
            pending,
            Some(opgroups),
            Some(reuse),
            reuse_window_ms,
            params,
            &mut sync_observed,
        )?;
        if params.session.is_some() && !res.attributed_sheets.is_empty() {
            self.note_opgroup_activity();
        }
        self.refresh_cached_store_summary();
        self.emit_wal_events_since_opt(records_before);
        Ok(res)
    }

    /// Synchronous FUSE backing-tree reconcile through the FUSE service.
    ///
    /// `MountHandle::reconcile_now` (the FUSE worker's final helper) runs
    /// the import/reconcile/settle/deadline passes through the retained
    /// pre-mount dirfd and delivers every queued observation through the
    /// mount's stored sink — the [`FuseSinkBridge`] channel this loop
    /// drains — so each observation is durably committed before this
    /// returns.
    ///
    /// The reconcile runs on its own thread while this loop keeps draining
    /// the delivery channel: running it on this thread would deadlock the
    /// reply wait (the loop IS this thread), exactly the loop design
    /// `down`'s unmount uses.
    #[cfg(target_os = "linux")]
    pub(crate) fn reconcile_fuse_backing(&mut self) -> Result<u64, sheaf_protocol::RpcError> {
        let control = match self.fuse_state() {
            Some(state) => state.handle.as_ref().map(|h| h.reconcile_control()),
            None => None,
        };
        let Some(control) = control else {
            let message = match self.fuse_state().is_some() {
                true => "the mount is unmounting; reconcile cannot run".to_owned(),
                false => "no FUSE mount is active for this root".to_owned(),
            };
            return Err(sheaf_protocol::RpcError {
                code: sheaf_protocol::codes::NOT_MOUNTED.to_owned(),
                message,
                data: None,
            });
        };
        let before = self.stats().events_processed;
        let (tx, rx) = mpsc::channel();
        let (outcome, join_result) = std::thread::scope(|scope| {
            let worker = scope.spawn(move || {
                // The FUSE worker's sanctioned daemon pattern: the control
                // handle runs the passes + delivery on a helper thread, so
                // the bridge replies are pumped by the Store thread (this
                // scope's drain loop), never by the calling thread itself.
                // Leaving `state.handle` in place keeps the MountHandle owned
                // by FuseState (never dropped on failure) and keeps §4.6
                // projection feedback active while draining deliveries.
                let outcome = control.reconcile_now();
                let _ = tx.send(outcome);
            });
            // Keep the delivery path alive while the reconcile thread waits
            // on capture replies (loop design, §4.2).
            let outcome = loop {
                match rx.try_recv() {
                    Ok(outcome) => break Some(outcome),
                    Err(mpsc::TryRecvError::Disconnected) => break None,
                    Err(mpsc::TryRecvError::Empty) => {
                        self.drain_fuse_sink();
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            };
            // Explicitly join so any panic is captured rather than unwinding
            // out of `std::thread::scope` and crashing the daemon loop.
            (outcome, worker.join())
        });
        match (outcome, join_result) {
            (Some(Ok(())), Ok(())) => Ok(self.stats().events_processed - before),
            (Some(Err(err)), Ok(())) => Err(crate::error::io_error_to_rpc(
                "fuse backing reconcile failed",
                err,
            )),
            (_, Err(payload)) => {
                let reason = panic_payload_message(&payload);
                tracing::error!(panic = %reason, "fuse reconcile thread panicked");
                Err(sheaf_protocol::RpcError {
                    code: sheaf_protocol::codes::INTERNAL.to_owned(),
                    message: format!("fuse reconcile thread panicked: {reason}"),
                    data: None,
                })
            }
            (None, Ok(())) => Err(sheaf_protocol::RpcError {
                code: sheaf_protocol::codes::INTERNAL.to_owned(),
                message: "fuse reconcile thread ended without reporting a result".to_owned(),
                data: None,
            }),
        }
    }

    /// Mounts FUSE at runtime (`up`): checks holders, arms the pending
    /// marker + the independent watchdog, mounts, records the mount id.
    #[cfg(target_os = "linux")]
    pub(crate) fn mount_fuse(&mut self, force: bool) -> Result<u32, DaemonError> {
        // §4.6: compute initial committed projections from the Store BEFORE
        // mounting so `FuseVfsBackend::mount_with_projections` seeds them into
        // `PathMaskTable` atomically before `reconcile_loop` begins its
        // initial import pass (zero race, zero redundant upserts).
        let initial_projections = current_projection_entries(self.store())?
            .into_iter()
            .map(|(path, proj, _)| (path, proj))
            .collect();
        let state = mount_fuse_state(&self.root, force, initial_projections)?;
        let watchdog_pid = state.watchdog.as_ref().map_or(0, |child| child.id());
        self.store_fs.set_backing_fd(&state.backing_fd);
        self.git.set_backing_root(Some(PathBuf::from(format!(
            "/proc/{}/fd/{}",
            std::process::id(),
            state.backing_fd.as_fd().as_raw_fd()
        ))));
        self.backend = Backend::Fuse(state);
        self.maybe_emit_health_change();
        Ok(watchdog_pid)
    }

    /// The FUSE state when mounted or unmounting.
    #[cfg(target_os = "linux")]
    pub(crate) fn fuse_state(&self) -> Option<&FuseState> {
        match &self.backend {
            Backend::Fuse(state) => Some(state),
            Backend::Watcher(_) => None,
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn fuse_state_mut(&mut self) -> Option<&mut FuseState> {
        match &mut self.backend {
            Backend::Fuse(state) => Some(state),
            Backend::Watcher(_) => None,
        }
    }

    /// The active watcher backend's recovery ring (watcher mode only).
    pub(crate) fn watcher_ring_mut(&mut self) -> Option<&mut RecoveryRing> {
        match &mut self.backend {
            Backend::Watcher(backend) => Some(backend.ring_mut()),
            #[cfg(target_os = "linux")]
            Backend::Fuse(_) => None,
            #[cfg(windows)]
            Backend::WinFsp(state) => Some(state.backing_watcher.ring_mut()),
            #[cfg(windows)]
            Backend::Transitioning => None,
        }
    }

    pub(crate) fn store(&self) -> &Store {
        self.store.as_ref().expect("store available")
    }

    pub(crate) fn stats(&self) -> &RuntimeStats {
        &self.stats
    }

    pub(crate) fn stats_mut(&mut self) -> &mut RuntimeStats {
        &mut self.stats
    }

    pub(crate) fn store_mut(&mut self) -> &mut Store {
        self.store.as_mut().expect("store available")
    }

    pub(crate) fn view_mut_ctx(
        &mut self,
    ) -> (
        &mut Store,
        &crate::editor::DirtyBufferRegistry,
        &mut crate::view_mgr::ViewLeaseRegistry,
    ) {
        (
            self.store.as_mut().expect("store available"),
            &self.dirty_buffers,
            &mut self.view_leases,
        )
    }

    pub(crate) fn attribution_lease_store_ctx(
        &mut self,
    ) -> (&mut AttributionLeaseState, &Store) {
        (
            &mut self.attribution_lease,
            self.store.as_ref().expect("store available"),
        )
    }

    /// Filesystem handle used for `.sheaf/` metadata I/O (bypasses FUSE while
    /// mounted so editor drafts never recurse through the mount).
    pub(crate) fn store_fs(&self) -> &dyn sheaf_store::fs::Fs {
        self.store_fs.as_ref()
    }

    /// Rebinds the daemon's open [`Store`] after a generation switch (e.g.
    /// `sheaf purge`, §8.3) and discards old-generation derived caches.
    pub(crate) fn rebind_store(&mut self) -> Result<(), DaemonError> {
        let store_root = self
            .store
            .as_ref()
            .map(|s| s.root().to_path_buf())
            .unwrap_or_else(|| self.root.clone());
        let reopened = Store::open(self.store_fs.clone(), store_root)
            .map_err(|err| DaemonError::Store(format!("rebind store after generation switch: {err}")))?;
        let gen_id = reopened.generation().id;
        let active_views = crate::view_mgr::active_views(reopened.records());
        self.view_leases
            .seed_from_annotations(reopened.timeline(), &active_views, Instant::now());
        self.attribution_lease
            .set_root(reopened.root().display().to_string());
        self.store = Some(reopened);
        self.trigram_index = crate::grep::TrigramIndex::new(gen_id);
        self.trigram_dirty = false;
        self.trigram_warmup_cursor = None;
        self.cached_summary_wal_len = usize::MAX;
        self.stats.secret_warnings.clear();
        self.refresh_cached_store_summary();
        Ok(())
    }

    pub(crate) fn started(&self) -> Instant {
        self.started
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn unmount_grace() -> Duration {
        UNMOUNT_GRACE
    }

    /// Full watcher reconcile for the protocol `reconcile` method: uses the
    /// deterministic watcher mutation barrier so unsettled captures and rename
    /// pairs inside `settle_ms` are flushed and committed before returning.
    pub(crate) fn reconcile_watcher_full(&mut self) -> Result<(), sheaf_protocol::RpcError> {
        if !matches!(self.backend, Backend::Watcher(_)) {
            return Err(sheaf_protocol::RpcError {
                code: sheaf_protocol::codes::INTERNAL.to_owned(),
                message: "watcher backend unavailable".to_owned(),
                data: None,
            });
        }
        let records_before = self.stream_records_cursor();
        self.with_watcher_bridge(|backend, bridge| backend.mutation_barrier(bridge))
            .map_err(|err| crate::error::io_error_to_rpc("capture reconciliation failed", err))?;
        self.poll_retry.on_success();
        self.flush_opgroups(true);
        self.emit_wal_events_since_opt(records_before);
        Ok(())
    }

    /// §4.6 projection feedback (end read episodes): feed the FUSE mount's
    /// committed-projection tracking with exact typed fingerprints (mask +
    /// resolved Store image) for the given (path, projection, session)
    /// entries. Called synchronously on the store thread; the hook takes the
    /// backend state lock briefly and never acquires the delivery gate/sink
    /// or calls capture (contract: state-mutex-only, safe while source
    /// workers wait on the Store thread).
    ///
    /// Errors propagate (fail closed): an uncertain proof is never accepted
    /// silently. FUSE mode invokes the real
    /// `MountHandle::note_projection_committed` hook. Watcher mode (Tier W)
    /// has no read cache — so there is no call and no error: the capability
    /// is simply absent (never a dummy or logged fake hook).
    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn note_projection_committed(
        &self,
        entries: &[(PathBuf, Option<CommittedProjection>, Option<String>)],
    ) -> Result<(), DaemonError> {
        #[cfg(target_os = "linux")]
        {
            let Backend::Fuse(state) = &self.backend else {
                return Ok(()); // Tier W: no read cache (capability absent).
            };
            let Some(handle) = state.handle.as_ref() else {
                return Ok(()); // unmounting: no mount to feed.
            };
            for (path, projection, session) in entries {
                handle
                    .note_projection_committed(path, projection.clone(), session.as_deref())
                    .map_err(|err| {
                        DaemonError::Backend(format!("projection feedback failed: {err}"))
                    })?;
            }
            return Ok(());
        }
        #[cfg(windows)]
        {
            let Backend::WinFsp(state) = &self.backend else {
                return Ok(());
            };
            let Some(handle) = state.handle.as_ref() else {
                return Ok(());
            };
            for (path, projection, session) in entries {
                handle.note_projection_committed(path, projection.clone(), session.as_deref());
            }
            Ok(())
        }
    }

    /// Seeds the FUSE/WinFsp mount's projection tracking with exact typed
    /// fingerprints for all current tracked paths after mount (§4.6: the
    /// mount starts from the committed state). Errors propagate (fail
    /// closed).
    #[cfg(windows)]
    pub(crate) fn seed_projection_tracking(&mut self) -> Result<(), DaemonError> {
        #[cfg(target_os = "linux")]
        if !matches!(self.backend, Backend::Fuse(_)) {
            return Ok(());
        }
        #[cfg(windows)]
        if !matches!(self.backend, Backend::WinFsp(_)) {
            return Ok(());
        }
        let entries = current_projection_entries(self.store.as_ref().expect("store available"))?;
        self.note_projection_committed(&entries)?;
        Ok(())
    }

    /// §4.4: flush OpGroup windows; confirmed windows are persisted via
    /// `Store::confirm_op_group` (authoritative explicit membership — the
    /// real group id comes from the OpGroup record's Lsn; tracker-internal
    /// window ids are never stamped on Sheets). Dissolved windows need no
    /// action: their Sheets stay ordinary per-save Sheets. No-op captures
    /// never entered the tracker (empty plans are not recorded).
    pub(crate) fn flush_opgroups(&mut self, all: bool) {
        let now = now_ms();
        let outcomes = if all {
            self.opgroups_active_deadline_ms = None;
            self.opgroups.flush_all()
        } else {
            if self
                .opgroups_active_deadline_ms
                .is_some_and(|deadline| now >= deadline)
            {
                self.opgroups_active_deadline_ms = None;
            }
            self.opgroups.flush_due(now)
        };
        let has_confirmed = outcomes
            .iter()
            .any(|outcome| outcome.confirmed && !outcome.sheets.is_empty());
        if !has_confirmed {
            return;
        }
        if self.store.is_none() {
            if let Err(err) = self.ensure_store_loaded() {
                tracing::error!(
                    error = %err,
                    "failed to reload store for op group confirmation; sheets stay ordinary per-save sheets"
                );
                return;
            }
        }
        for outcome in outcomes {
            if !outcome.confirmed || outcome.sheets.is_empty() {
                continue;
            }
            match self.store_mut().confirm_op_group(outcome.sheets) {
                Ok(group_id) => {
                    tracing::info!(group_id, files = outcome.files, "op group confirmed");
                }
                Err(err) => {
                    tracing::error!(
                        error = %err,
                        "op group confirmation failed; the sheets stay ordinary per-save sheets"
                    );
                }
            }
        }
        self.refresh_cached_store_summary();
    }

    /// Number of watched directories (watcher mode), for `status`.
    pub(crate) fn watcher_watch_count(&self) -> Option<usize> {
        match &self.backend {
            Backend::Watcher(backend) => Some(backend.watch_count()),
            #[cfg(target_os = "linux")]
            Backend::Fuse(_) => None,
            #[cfg(windows)]
            Backend::WinFsp(state) => Some(state.backing_watcher.watch_count()),
            #[cfg(windows)]
            Backend::Transitioning => None,
        }
    }

    /// Number of unsettled events in the watcher backend.
    pub(crate) fn watcher_pending_count(&self) -> usize {
        match &self.backend {
            Backend::Watcher(backend) => backend.pending_count(),
            #[cfg(target_os = "linux")]
            Backend::Fuse(_) => 0,
            #[cfg(windows)]
            Backend::WinFsp(_) | Backend::Transitioning => 0,
        }
    }
}

#[cfg(windows)]
struct WinFspBypassSink<'a> {
    store: &'a mut Store,
    stats: &'a mut RuntimeStats,
    pending: &'a mut CapturePending,
    opgroups: &'a mut OpGroupTracker,
    reuse: &'a mut PathReuseTable,
    reuse_window_ms: u64,
    attribution_lease: &'a mut AttributionLeaseState,
    dirty_buffers: &'a crate::editor::DirtyBufferRegistry,
    git_idle: bool,
    active_writable: std::collections::HashSet<String>,
    committed_paths: Vec<PathBuf>,
}

#[cfg(windows)]
impl WinFspBypassSink<'_> {
    fn win_key(path: &Path) -> String {
        path.to_string_lossy()
            .replace('\\', "/")
            .trim_matches('/')
            .to_ascii_lowercase()
    }
}

#[cfg(windows)]
impl CaptureSink for WinFspBypassSink<'_> {
    fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
        let paths: Vec<PathBuf> = match &event {
            CaptureEvent::Upsert { path, .. }
            | CaptureEvent::Remove { path, .. }
            | CaptureEvent::Mkdir { path, .. } => vec![path.clone()],
            CaptureEvent::Rename { from, to, .. } => vec![from.clone(), to.clone()],
        };
        if paths
            .iter()
            .any(|p| self.active_writable.contains(&Self::win_key(p)))
        {
            return Ok(());
        }
        let before_commits = self.stats.commits;
        let mut bridge = CaptureBridge::new_tracked(
            self.store,
            self.stats,
            self.pending,
            self.opgroups,
            Some(self.reuse),
            self.reuse_window_ms,
        );
        if self.git_idle {
            bridge = bridge.with_attribution_lease(self.attribution_lease, self.dirty_buffers);
        }
        bridge.capture(event)?;
        if self.stats.commits > before_commits {
            self.committed_paths.extend(paths);
        }
        Ok(())
    }
}

#[cfg(windows)]
impl Runtime {
    pub(crate) fn winfsp_state(&self) -> Option<&WinFspState> {
        match &self.backend {
            Backend::WinFsp(state) => Some(state),
            _ => None,
        }
    }

    pub(crate) fn notify_winfsp_backing(&self, paths: &[PathBuf]) {
        if let Backend::WinFsp(state) = &self.backend {
            if let Some(handle) = state.handle.as_ref() {
                handle.notify_backing_changed(paths);
            }
        }
    }

    pub(crate) fn drain_winfsp_sink(&mut self) {
        let deliveries: Vec<CaptureDelivery> = {
            let Backend::WinFsp(state) = &mut self.backend else {
                return;
            };
            let mut out = Vec::new();
            while let Ok(delivery) = state.sink_rx.try_recv() {
                out.push(delivery);
            }
            out
        };
        for CaptureDelivery { events, reply } in deliveries {
            let mut acked = 0usize;
            let mut err_out = None;
            let mut feedback_all = Vec::new();
            let mut has_session = false;
            let commits_before = self.stats.commits;
            for event in events {
                let feedback = event_feedback_paths(&event);
                if event_has_session(&event) {
                    has_session = true;
                }
                let now = now_ms();
                let mut drive = OpGroupDrive {
                    tracker: &mut self.opgroups,
                    now_ms: now,
                };
                let mut reuse = ReuseDrive {
                    table: &mut self.reuse,
                    window_ms: self.reuse_window_ms,
                    now_ms: now,
                };
                match process_event(
                    self.store.as_mut().expect("store available"),
                    &mut self.stats,
                    &mut self.pending,
                    event,
                    Some(&mut drive),
                    Some(&mut reuse),
                ) {
                    Ok(()) => {
                        acked += 1;
                        feedback_all.extend(feedback);
                    }
                    Err(e) => {
                        err_out = Some(e);
                        break;
                    }
                }
            }
            let res = match err_out {
                Some(e) => sheaf_capture::BatchDeliveryResult::partial(acked, e),
                None => sheaf_capture::BatchDeliveryResult::ok(acked),
            };
            // Always acknowledge durable commit result before projection feedback (Astra §7).
            let _ = reply.send(res);
            if acked > 0 {
                if has_session && self.stats.commits > commits_before {
                    self.note_opgroup_activity();
                }
                self.refresh_cached_store_summary();
                if let Err(err) = projection_entries_for_paths(
                    &feedback_all,
                    self.store.as_ref().expect("store available"),
                )
                .and_then(|entries| self.note_projection_committed(&entries))
                {
                    tracing::error!(
                        error = %err,
                        "WinFsp projection feedback failed after durable commit"
                    );
                }
            }
        }
    }

    fn poll_winfsp_backing_watcher(&mut self, timeout: Duration) -> io::Result<()> {
        let git_idle = self.git.state_name() == "idle";
        if !git_idle {
            self.attribution_lease.note_downgrade(None, "git_active");
        }
        let Backend::WinFsp(state) = &mut self.backend else {
            return Ok(());
        };
        let active_writable = state
            .handle
            .as_ref()
            .map(|h| h.active_writable_keys())
            .unwrap_or_default();
        let mut sink = WinFspBypassSink {
            store: self.store.as_mut().expect("store available"),
            stats: &mut self.stats,
            pending: &mut self.pending,
            opgroups: &mut self.opgroups,
            reuse: &mut self.reuse,
            reuse_window_ms: self.reuse_window_ms,
            attribution_lease: &mut self.attribution_lease,
            dirty_buffers: &self.dirty_buffers,
            git_idle,
            active_writable,
            committed_paths: Vec::new(),
        };
        state.backing_watcher.poll(timeout, &mut sink)?;
        let committed_paths = sink.committed_paths;
        if !committed_paths.is_empty() {
            if let Some(handle) = state.handle.as_ref() {
                handle.notify_backing_changed(&committed_paths);
            }
            if let Err(err) = self.seed_projection_tracking() {
                tracing::warn!(error = %err, "projection refresh after bypass capture failed");
            }
            self.refresh_cached_store_summary();
        }
        Ok(())
    }

    fn barrier_winfsp_backing_watcher(&mut self) -> Result<(), sheaf_protocol::RpcError> {
        self.run_winfsp_backing_barrier(false)
    }

    fn fast_barrier_winfsp_backing_watcher(&mut self) -> Result<(), sheaf_protocol::RpcError> {
        self.run_winfsp_backing_barrier(true)
    }

    fn run_winfsp_backing_barrier(&mut self, fast: bool) -> Result<(), sheaf_protocol::RpcError> {
        let git_idle = self.git.state_name() == "idle";
        if !git_idle {
            self.attribution_lease.note_downgrade(None, "git_active");
        }
        let Backend::WinFsp(state) = &mut self.backend else {
            return Ok(());
        };
        let mut sink = WinFspBypassSink {
            store: self.store.as_mut().expect("store available"),
            stats: &mut self.stats,
            pending: &mut self.pending,
            opgroups: &mut self.opgroups,
            reuse: &mut self.reuse,
            reuse_window_ms: self.reuse_window_ms,
            attribution_lease: &mut self.attribution_lease,
            dirty_buffers: &self.dirty_buffers,
            git_idle,
            active_writable: Default::default(),
            committed_paths: Vec::new(),
        };
        let res = if fast {
            state.backing_watcher.fast_queue_barrier(&mut sink)
        } else {
            state.backing_watcher.mutation_barrier(&mut sink)
        };
        res.map_err(|err| crate::error::io_error_to_rpc("winfsp backing barrier failed", err))?;
        let committed_paths = sink.committed_paths;
        if !committed_paths.is_empty() {
            if let Some(handle) = state.handle.as_ref() {
                handle.notify_backing_changed(&committed_paths);
            }
            self.refresh_cached_store_summary();
        }
        Ok(())
    }

    pub(crate) fn reconcile_winfsp_backing(&mut self) -> Result<u64, sheaf_protocol::RpcError> {
        let control = match self.winfsp_state() {
            Some(state) => state.handle.as_ref().map(|h| h.reconcile_control()),
            None => None,
        };
        let Some(control) = control else {
            return Err(sheaf_protocol::RpcError {
                code: sheaf_protocol::codes::INTERNAL.to_owned(),
                message: "WinFsp reconcile handle unavailable".to_owned(),
                data: None,
            });
        };
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(control.drain_and_reconcile_now());
        });
        let result = loop {
            match rx.try_recv() {
                Ok(res) => break res,
                Err(mpsc::TryRecvError::Disconnected) => {
                    break Err(io::Error::other("winfsp reconcile thread exited unexpectedly"));
                }
                Err(mpsc::TryRecvError::Empty) => {
                    self.drain_winfsp_sink();
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        };
        result.map_err(|err| crate::error::io_error_to_rpc("winfsp reconcile failed", err))
    }

    pub(crate) fn reconcile_winfsp_full(&mut self) -> Result<u64, sheaf_protocol::RpcError> {
        let count = self.reconcile_winfsp_backing()?;
        self.drain_winfsp_sink();
        self.barrier_winfsp_backing_watcher()?;
        Ok(count)
    }

    pub(crate) fn mount_winfsp(
        &mut self,
        requested_mount: Option<PathBuf>,
        in_place: bool,
        _force: bool,
    ) -> Result<WinFspMountReport, DaemonError> {
        if matches!(self.backend, Backend::WinFsp(_)) {
            return Err(DaemonError::Backend(
                "WinFsp mount already active".to_owned(),
            ));
        }
        if in_place && requested_mount.is_some() {
            return Err(DaemonError::Backend(
                "--in-place cannot be combined with a separate --mount target".to_owned(),
            ));
        }
        if in_place && !crate::view_mgr::active_views(self.store().records()).is_empty() {
            return Err(DaemonError::Backend(
                "cannot mount --in-place while overlay Views are active; drop views first"
                    .to_owned(),
            ));
        }

        // Flush pending watcher edits before swapping topology/backend.
        self.mutation_barrier()
            .map_err(|e| DaemonError::Backend(e.message))?;

        let backing_clean = strip_verbatim_prefix(&self.root);
        let options =
            CaptureOptions::from_config(&backing_clean.join(".sheaf").join("config.toml"))
                .map_err(|err| DaemonError::Backend(format!("capture config load failed: {err}")))?;

        if !in_place {
            let mount_point =
                validate_separate_mount_point(&backing_clean, requested_mount.as_deref())?;
            let mount_id = generate_mount_id();
            let descriptor_json = serde_json::to_vec_pretty(&serde_json::json!({
                "schema": 1,
                "topology": "separate",
                "mount_id": mount_id,
                "backing_root": backing_clean.display().to_string(),
                "visible_root": mount_point.display().to_string(),
            }))
            .map_err(|e| DaemonError::Io(io::Error::new(io::ErrorKind::InvalidData, e)))?;

            let (tx, rx) = mpsc::channel();
            let sink: Box<dyn CaptureSink> = Box::new(FuseSinkBridge::new(tx));
            let config = WinFspMountConfig {
                backing_root: backing_clean.clone(),
                mount_point: mount_point.clone(),
                topology: "separate",
                mount_id: mount_id.clone(),
                options,
                mount_descriptor_json: descriptor_json,
            };
            let handle = WinFspVfsBackend::mount(config, sink)
                .map_err(|err| DaemonError::Backend(format!("WinFsp mount failed: {err}")))?;
            let actual_mount = handle.mounted_point().to_path_buf();

            let prev = std::mem::replace(&mut self.backend, Backend::Transitioning);
            let Backend::Watcher(backing_watcher) = prev else {
                unreachable!("verified watcher mode");
            };
            self.backend = Backend::WinFsp(WinFspState {
                handle: Some(handle),
                backing_watcher,
                sink_rx: rx,
                topology: WinFspTopology::Separate,
                backing_root: backing_clean.clone(),
                mount_root: actual_mount.clone(),
                mount_id: mount_id.clone(),
            });
            if let Err(err) = self.seed_projection_tracking() {
                let _ = self.unmount_winfsp();
                return Err(err);
            }
            return Ok(WinFspMountReport {
                topology: "separate",
                backing_root: backing_clean,
                mount_root: actual_mount,
                mount_id,
                watchdog_pid: 0,
            });
        }

        // Opt-in same-path `--in-place` move-aside protected by external TopologyLock + ledger.
        let mut lease = InPlaceLease::prepare(&backing_clean)?;
        let prev = std::mem::replace(&mut self.backend, Backend::Transitioning);
        // Drop WatcherBackend BEFORE moving original dir so watched directory handle closes.
        drop(prev);
        // Drop open WAL/Store & WriterLock handles under external TopologyLock protection!
        drop(self.store.take());
        drop(self.lock.take());

        if let Err(park_err) = lease.park_original() {
            // Rollback cleanly onto untouched original root.
            let _ = lease.advance(MountPhase::Restored, None);
            lease.retire();
            let orig = self.root.clone();
            if let Ok(lk) = WriterLock::acquire(&orig.join(".sheaf").join("run")) {
                self.lock = Some(lk);
            }
            if let Ok(st) = Store::open(self.store_fs.clone(), orig.clone()) {
                self.store = Some(st);
            }
            if let Ok(w) = WatcherBackend::new(orig, options) {
                self.backend = Backend::Watcher(w);
            }
            return Err(DaemonError::Backend(format!(
                "cannot move repository aside for --in-place WinFsp mount (close terminals/processes with cwd inside the repo): {park_err}"
            )));
        }

        let parked = lease.parked_root.clone();
        let original = lease.original_root.clone();
        let mount_id = lease.ledger.mount_id.clone();

        let reacquire_result: Result<(), DaemonError> = (|| {
            let lock = WriterLock::acquire(&parked.join(".sheaf").join("run"))?;
            self.lock = Some(lock);
            let store = Store::open(self.store_fs.clone(), parked.clone())
                .map_err(|err| DaemonError::Store(err.to_string()))?;
            self.store = Some(store);
            self.git.set_backing_root(Some(parked.clone()));
            Ok(())
        })();
        if let Err(err) = reacquire_result {
            drop(self.store.take());
            drop(self.lock.take());
            let _ = lease.restore_parked();
            lease.retire();
            let orig = self.root.clone();
            if let Ok(lk) = WriterLock::acquire(&orig.join(".sheaf").join("run")) {
                self.lock = Some(lk);
            }
            if let Ok(st) = Store::open(self.store_fs.clone(), orig.clone()) {
                self.store = Some(st);
            }
            self.git.set_backing_root(None);
            if let Ok(w) = WatcherBackend::new(orig, options) {
                self.backend = Backend::Watcher(w);
            }
            return Err(err);
        }

        let (my_pid, my_start) = current_process_identity()?;
        let watchdog = match spawn_windows_watchdog(&original, my_pid, my_start) {
            Ok(wd) => wd,
            Err(err) => {
                drop(self.store.take());
                drop(self.lock.take());
                let _ = lease.restore_parked();
                lease.retire();
                let orig = self.root.clone();
                if let Ok(lk) = WriterLock::acquire(&orig.join(".sheaf").join("run")) {
                    self.lock = Some(lk);
                }
                if let Ok(st) = Store::open(self.store_fs.clone(), orig.clone()) {
                    self.store = Some(st);
                }
                self.git.set_backing_root(None);
                if let Ok(w) = WatcherBackend::new(orig, options) {
                    self.backend = Backend::Watcher(w);
                }
                return Err(DaemonError::Backend(format!("windows watchdog spawn failed: {err}")));
            }
        };

        lease.advance(MountPhase::Mounting, None)?;
        let descriptor_json = serde_json::to_vec_pretty(&serde_json::json!({
            "schema": 1,
            "topology": "in_place",
            "mount_id": mount_id,
            "backing_root": parked.display().to_string(),
            "visible_root": original.display().to_string(),
        }))
        .map_err(|e| DaemonError::Io(io::Error::new(io::ErrorKind::InvalidData, e)))?;

        let (tx, rx) = mpsc::channel();
        let sink: Box<dyn CaptureSink> = Box::new(FuseSinkBridge::new(tx));
        let config = WinFspMountConfig {
            backing_root: parked.clone(),
            mount_point: original.clone(),
            topology: "in_place",
            mount_id: mount_id.clone(),
            options: options.clone(),
            mount_descriptor_json: descriptor_json,
        };
        let handle = match WinFspVfsBackend::mount(config, sink) {
            Ok(h) => h,
            Err(mount_err) => {
                if let Some(wd) = watchdog {
                    stop_win_watchdog(wd);
                }
                drop(self.store.take());
                drop(self.lock.take());
                let _ = lease.restore_parked();
                lease.retire();
                let orig = self.root.clone();
                if let Ok(lk) = WriterLock::acquire(&orig.join(".sheaf").join("run")) {
                    self.lock = Some(lk);
                }
                if let Ok(st) = Store::open(self.store_fs.clone(), orig.clone()) {
                    self.store = Some(st);
                }
                self.git.set_backing_root(None);
                if let Ok(w) = WatcherBackend::new(orig, options) {
                    self.backend = Backend::Watcher(w);
                }
                return Err(DaemonError::Backend(format!(
                    "WinFsp --in-place mount failed: {mount_err}"
                )));
            }
        };

        lease.advance(MountPhase::Mounted, handle.volume_name())?;
        let backing_watcher = WatcherBackend::new(parked.clone(), options)
            .map_err(|err| DaemonError::Backend(err.to_string()))?;
        let watchdog_pid = watchdog.as_ref().map_or(0, |c| c.id());
        let actual_mount = handle.mounted_point().to_path_buf();

        self.backend = Backend::WinFsp(WinFspState {
            handle: Some(handle),
            backing_watcher,
            sink_rx: rx,
            topology: WinFspTopology::InPlace { lease, watchdog },
            backing_root: parked.clone(),
            mount_root: actual_mount.clone(),
            mount_id: mount_id.clone(),
        });
        self.seed_projection_tracking()?;

        Ok(WinFspMountReport {
            topology: "in_place",
            backing_root: parked,
            mount_root: actual_mount,
            mount_id,
            watchdog_pid,
        })
    }

    pub(crate) fn unmount_winfsp(&mut self) -> Result<WinFspUnmountReport, DaemonError> {
        let prev = std::mem::replace(&mut self.backend, Backend::Transitioning);
        let Backend::WinFsp(mut state) = prev else {
            self.backend = prev;
            return Err(DaemonError::Backend("no WinFsp mount is active".to_owned()));
        };

        let topology_name = state.topology_name();
        let previous_mount_root = state.mount_root.clone();

        if let WinFspTopology::InPlace {
            ref mut lease,
            ref mut watchdog,
        } = state.topology
        {
            if let Some(wd) = watchdog.take() {
                stop_win_watchdog(wd);
            }
            let _ = lease.advance(MountPhase::Draining, None);
        }

        if let Some(handle) = state.handle.take() {
            let (tx, rx) = mpsc::channel();
            std::thread::spawn(move || {
                let _ = tx.send(handle.unmount());
            });
            let unmount_res = loop {
                match rx.try_recv() {
                    Ok(res) => break res,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        break Err(io::Error::other("winfsp unmount thread disconnected"));
                    }
                    Err(mpsc::TryRecvError::Empty) => {
                        // Pump any in-flight deliveries so WinFsp worker cannot stall.
                        let mut drained = Vec::new();
                        while let Ok(del) = state.sink_rx.try_recv() {
                            drained.push(del);
                        }
                        for CaptureDelivery { events, reply } in drained {
                            let mut acked = 0usize;
                            let mut err_out = None;
                            for event in events {
                                let now = now_ms();
                                let mut drive = OpGroupDrive {
                                    tracker: &mut self.opgroups,
                                    now_ms: now,
                                };
                                let mut reuse = ReuseDrive {
                                    table: &mut self.reuse,
                                    window_ms: self.reuse_window_ms,
                                    now_ms: now,
                                };
                                match process_event(
                                    self.store.as_mut().expect("store available"),
                                    &mut self.stats,
                                    &mut self.pending,
                                    event,
                                    Some(&mut drive),
                                    Some(&mut reuse),
                                ) {
                                    Ok(()) => acked += 1,
                                    Err(e) => {
                                        err_out = Some(e);
                                        break;
                                    }
                                }
                            }
                            let res = match err_out {
                                Some(e) => sheaf_capture::BatchDeliveryResult::partial(acked, e),
                                None => sheaf_capture::BatchDeliveryResult::ok(acked),
                            };
                            let _ = reply.send(res);
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            };
            unmount_res?;
        }

        // Flush any remaining deliveries in sink_rx.
        while let Ok(CaptureDelivery { events, reply }) = state.sink_rx.try_recv() {
            let mut acked = 0usize;
            let mut err_out = None;
            for event in events {
                let now = now_ms();
                let mut drive = OpGroupDrive {
                    tracker: &mut self.opgroups,
                    now_ms: now,
                };
                let mut reuse = ReuseDrive {
                    table: &mut self.reuse,
                    window_ms: self.reuse_window_ms,
                    now_ms: now,
                };
                match process_event(
                    self.store.as_mut().expect("store available"),
                    &mut self.stats,
                    &mut self.pending,
                    event,
                    Some(&mut drive),
                    Some(&mut reuse),
                ) {
                    Ok(()) => acked += 1,
                    Err(e) => {
                        err_out = Some(e);
                        break;
                    }
                }
            }
            let res = match err_out {
                Some(e) => sheaf_capture::BatchDeliveryResult::partial(acked, e),
                None => sheaf_capture::BatchDeliveryResult::ok(acked),
            };
            let _ = reply.send(res);
        }

        // Drop backing watcher BEFORE moving parked -> original.
        drop(state.backing_watcher);

        if let WinFspTopology::InPlace { mut lease, .. } = state.topology {
            self.flush_opgroups(true);
            drop(self.store.take());
            drop(self.lock.take());
            lease.restore_parked()?;
            let orig = self.root.clone();
            self.lock = Some(WriterLock::acquire(&orig.join(".sheaf").join("run"))?);
            self.store = Some(
                Store::open(self.store_fs.clone(), orig.clone())
                    .map_err(|err| DaemonError::Store(err.to_string()))?,
            );
            self.git.set_backing_root(None);
            lease.retire();
        }

        let options = CaptureOptions::from_config(&self.root.join(".sheaf").join("config.toml"))
            .map_err(|err| DaemonError::Backend(format!("capture config load failed: {err}")))?;
        self.opgroup_window_ms = options.opgroup_window_ms;
        let mut restored_watcher = WatcherBackend::new(self.root.clone(), options)
            .map_err(|err| DaemonError::Backend(err.to_string()))?;
        let mut bridge = CaptureBridge::new_tracked(
            self.store.as_mut().expect("store available"),
            &mut self.stats,
            &mut self.pending,
            &mut self.opgroups,
            Some(&mut self.reuse),
            self.reuse_window_ms,
        );
        restored_watcher
            .reconcile(&mut bridge)
            .map_err(|err| DaemonError::Backend(format!("watcher restore failed: {err}")))?;
        self.backend = Backend::Watcher(restored_watcher);

        Ok(WinFspUnmountReport {
            topology: topology_name,
            previous_mount_root,
        })
    }
}

/// Atomic initial import (§ integration contract + projection-proof): a
/// fresh skeleton with no history imports the worktree in ONE batch
/// (`Store::import_entries`) via the shared `InitialWalk` — never per-file
/// standalone captures, never a whole-repo byte buffer. Entries stream
/// lazily (one image at a time); `InitialEntry` fields move into
/// `ImportEntry`. Failure is Err: atomic import failure must prevent normal
/// per-file fallback startup (one-batch import is atomic). The store and
/// artifacts are preserved; daemon reconciliation/recovery can re-derive —
/// history is never deleted.
fn import_fresh_skeleton(
    root: &Path,
    store: &mut Store,
    classifier: &Classifier,
) -> Result<(), DaemonError> {
    if store.next_lsn() != FIRST_LSN {
        return Ok(()); // not a fresh skeleton: normal capture/reconcile governs
    }
    let walk = InitialWalk::new(root, classifier);
    let entries = walk.map(|result| {
        result.map(|initial| ImportEntry {
            path: initial.path,
            bytes: initial.bytes,
            is_symlink: initial.is_symlink,
            mode: initial.mode,
            is_dir: initial.is_dir,
        })
    });
    match store.import_entries(entries) {
        Ok(report) => {
            tracing::info!(
                txn = report.txn,
                "initial worktree import committed atomically"
            );
            Ok(())
        }
        Err(err) => Err(DaemonError::Store(format!(
            "atomic initial import failed: {err}; daemon reconciliation/recovery can re-derive (history preserved)"
        ))),
    }
}

/// Computes the exact typed fingerprint (§4.6 served-generation proof) for
/// one file's committed mask: the Store's EXACT resolved projection
/// (`Timeline::project`) with its crypto blob hash, size, executable bit,
/// and symlink flag — never from current visible/backing bytes or a source
/// cache. An empty mask (no effective content) yields `None` (the hook
/// records "no committed projection"). Errors propagate (fail closed, never
/// a silent skip on corruption).
#[cfg(any(target_os = "linux", windows))]
fn committed_projection(
    store: &Store,
    file: FileId,
    mask: Mask,
) -> Result<Option<CommittedProjection>, DaemonError> {
    let resolved = store
        .timeline()
        .project(0, file, store.blobs())
        .map_err(|err| DaemonError::Store(format!("projection resolution failed: {err}")))?;
    let Some(resolved) = resolved else {
        return Ok(None);
    };
    Ok(Some(CommittedProjection {
        mask,
        hash: hash_bytes(&resolved.bytes),
        size: resolved.bytes.len() as u64,
        executable: resolved.mode.is_some_and(|mode| mode & 0o111 != 0),
        is_symlink: resolved.kind == ContentKind::Symlink,
    }))
}

/// Builds §4.6 projection-feedback entries for every current tracked path
/// (seeding the mount's projection tracking after mount: the mount starts
/// from the committed state). Each entry carries the exact typed fingerprint
/// (mask + resolved Store image); directory entries have no content
/// projection and are skipped. Paths are repo-relative (the hook keys them
/// per repo-relative PATH). Errors propagate (fail closed, never a silent
/// skip on corruption).
#[cfg(any(target_os = "linux", windows))]
fn current_projection_entries(
    store: &Store,
) -> Result<Vec<(PathBuf, Option<CommittedProjection>, Option<String>)>, DaemonError> {
    let paths = store
        .timeline()
        .path_state(0)
        .map_err(|err| DaemonError::Store(format!("path state unavailable: {err}")))?;
    let last = store.timeline().last_lsn();
    let mut out = Vec::new();
    for (file, entry) in paths.iter() {
        if entry.entry == EntryKind::Dir {
            continue; // directories have no content projection
        }
        let mask = store
            .timeline()
            .mask_at(0, file, last)
            .map_err(|err| DaemonError::Store(format!("mask unavailable: {err}")))?;
        let projection = committed_projection(store, file, mask)?;
        out.push((PathBuf::from(entry.path.as_str()), projection, None));
    }
    Ok(out)
}

/// Builds §4.6 projection-feedback entries for the given (path, writer-
/// session) pairs (successful capture commits: the event's paths — a rename
/// reports both ends — with their exact typed fingerprints and the writer
/// session). Absent paths get no projection (the mount records "no
/// committed projection" for them). Errors propagate (fail closed, never a
/// silent skip on corruption).
#[cfg(any(target_os = "linux", windows))]
pub(crate) fn projection_entries_for_paths(
    feedback: &[(PathBuf, Option<String>)],
    store: &Store,
) -> Result<Vec<(PathBuf, Option<CommittedProjection>, Option<String>)>, DaemonError> {
    let paths = store
        .timeline()
        .path_state(0)
        .map_err(|err| DaemonError::Store(format!("path state unavailable: {err}")))?;
    let last = store.timeline().last_lsn();
    let mut out = Vec::new();
    for (path, session) in feedback {
        let projection = match path
            .to_str()
            .and_then(|text| RelPath::new(text).ok())
            .and_then(|rel| paths.owner(&rel))
        {
            Some(file) => {
                let mask = store
                    .timeline()
                    .mask_at(0, file, last)
                    .map_err(|err| DaemonError::Store(format!("mask unavailable: {err}")))?;
                committed_projection(store, file, mask)?
            }
            None => None, // absent path: no committed projection
        };
        out.push((path.clone(), projection, session.clone()));
    }
    Ok(out)
}

#[cfg(any(target_os = "linux", windows))]
fn event_has_session(event: &CaptureEvent) -> bool {
    match event {
        CaptureEvent::Upsert { meta, .. }
        | CaptureEvent::Remove { meta, .. }
        | CaptureEvent::Rename { meta, .. }
        | CaptureEvent::Mkdir { meta, .. } => meta.session.is_some(),
    }
}

/// Extracts §4.6 projection-feedback (path, writer-session) pairs from a
/// capture event before it moves into processing (a rename reports both
/// ends).
#[cfg(any(target_os = "linux", windows))]
fn event_feedback_paths(event: &CaptureEvent) -> Vec<(PathBuf, Option<String>)> {
    match event {
        CaptureEvent::Upsert { path, meta, .. }
        | CaptureEvent::Remove { path, meta }
        | CaptureEvent::Mkdir { path, meta, .. } => vec![(path.clone(), meta.session.clone())],
        CaptureEvent::Rename { from, to, meta } => {
            vec![(from.clone(), meta.session.clone()), (to.clone(), meta.session.clone())]
        }
    }
}

/// Runs the daemon to completion.
pub fn run(root: PathBuf, backend: BackendChoice) -> Result<(), DaemonError> {
    let mut runtime = Runtime::startup(root, backend)?;
    let result = runtime.event_loop();
    runtime.finish();
    result
}

/// Builds the FUSE backend state.
///
/// Order (armed BEFORE the mount, so a startup crash cannot strand the
/// root): retain the backing fd, write the pending marker (pid + start +
/// root + backing inode), spawn the independent watchdog, mount, then
/// record the actual mount id in the marker (dirfd-relative write — the
/// overmount is live). On mount/setup failure: remove ONLY the own marker
/// and stop/reap ONLY the own watchdog child — no stale ownership, no
/// accumulated helpers.
///
/// The sink is a [`FuseSinkBridge`]: the FUSE delivery loop hands capture
/// events to this process's store thread and blocks until the durable
/// commit result arrives. The runtime event loop drains that channel every
/// iteration, and FUSE request handlers never wait on delivery, so no
/// thread ever waits on one that waits on it (loop design, §4.2).
#[cfg(target_os = "linux")]
fn mount_fuse_state(
    root: &Path,
    force: bool,
    initial_projections: Vec<(PathBuf, Option<CommittedProjection>)>,
) -> Result<FuseState, DaemonError> {
    // User config loads here too (both startup and runtime `up`): tuning is
    // never silently defaulted; malformed config is an explicit error.
    let options = CaptureOptions::from_config(&root.join(".sheaf").join("config.toml"))
        .map_err(|err| DaemonError::Backend(format!("capture config load failed: {err}")))?;
    // Holders are checked here, BEFORE the watchdog is armed: the watchdog
    // inherits the backing dirfd by design and would otherwise refuse our
    // own mount below. A failed scan refuses rather than mounting blind.
    let holders = sheaf_capture::fuse::busy_holders(root)?;
    if !holders.is_empty() && !force {
        return Err(DaemonError::Busy { holders });
    }
    let backing_fd = BackingFd::open(root)?;
    let backing_ino = backing_fd.inode().unwrap_or(0);
    // Arm BEFORE the mount: the pending marker carries the full identity
    // (pid + start time — a recycled PID never matches — root, backing
    // inode), written dirfd-relatively so no overmount is involved.
    let my_pid = std::process::id();
    let my_start = watchdog::proc_start_time(my_pid)?
        .ok_or_else(|| DaemonError::Io(io::Error::other("the daemon's own start time is gone")))?;
    let mut marker = watchdog::FuseMarker::pending(root, my_pid, my_start, backing_ino);
    watchdog::write_fuse_marker_at(backing_fd.as_fd(), &marker)?;
    // The independent watchdog is armed BEFORE the mount: a crash between
    // arming and mounting still leaves a supervisor for the root. The
    // inherited pre-mount dirfd (dup, inheritable) lets it verify the
    // backing identity after the daemon dies without the overmount.
    let watchdog_fd = backing_fd.try_clone().ok();
    let watchdog_child = match watchdog::spawn_watchdog(root, my_pid, watchdog_fd) {
        Ok(child) => child,
        Err(err) => {
            watchdog::remove_fuse_marker(root);
            return Err(DaemonError::Backend(format!("watchdog spawn failed: {err}")));
        }
    };
    let (tx, rx) = mpsc::channel();
    let sink: Box<dyn CaptureSink> = Box::new(FuseSinkBridge::new(tx));
    // Holder policy was applied above; the only holder added since is the
    // own watchdog, so the backend's re-check is satisfied explicitly.
    let handle = match FuseVfsBackend::mount_with_projections(
        root.to_path_buf(),
        options,
        sink,
        true,
        initial_projections,
    ) {
        Ok(handle) => handle,
        Err(err) => {
            // Mount/setup failure: clean ONLY the own marker and stop/reap
            // ONLY the own watchdog child — no stale ownership, no helper.
            watchdog::remove_fuse_marker(root);
            stop_owned_watchdog(watchdog_child);
            return Err(DaemonError::Backend(format!("fuse mount failed: {err}")));
        }
    };
    // Record the actual mount id (the marker's last pending field): the
    // write is dirfd-relative — the overmount is live now and the visible
    // path would resolve through the FUSE service. Best effort with an
    // explicit warning: a missing id degrades the watchdog's id recheck
    // (pid/start/backing identity still gate every detach), never breaks
    // supervision.
    match watchdog::mountinfo_mount(root) {
        Ok(Some(mount)) if mount.fstype == watchdog::SHEAF_FSTYPE => {
            marker.mount_id = Some(mount.id);
            if let Err(err) = watchdog::write_fuse_marker_at(backing_fd.as_fd(), &marker) {
                tracing::warn!(
                    error = %err,
                    "fuse marker mount-id update failed; the watchdog falls back to fstype identity"
                );
            }
        }
        Ok(_) => {
            tracing::warn!(
                "no sheaf mount visible in mountinfo right after mounting; the marker keeps its pending identity"
            );
        }
        Err(err) => {
            tracing::warn!(
                error = %err,
                "mountinfo read failed; the marker keeps its pending identity"
            );
        }
    }
    tracing::info!(
        watchdog_pid = watchdog_child.id(),
        backing_ino,
        force,
        "fuse mount established; backing fd retained"
    );
    Ok(FuseState {
        handle: Some(handle),
        sink_rx: rx,
        unmount_done: Arc::new(AtomicBool::new(false)),
        unmount_result: Arc::new(Mutex::new(None)),
        watchdog: Some(watchdog_child),
        backing_fd,
        backing_ino,
        group_queue: Vec::new(),
        group_deadline: None,
        group_events: 0,
        group_bytes: 0,
    })
}

/// Stops and reaps the daemon's OWN watchdog child — the ordinary down,
/// shutdown, and mount/setup failure paths only. `kill` on an already-exited
/// child is a harmless no-op; `wait` reaps it, so helpers never accumulate
/// across repeated up/down. A crashing daemon runs no drops: the
/// independent child survives by design (that is the supervision guarantee).
#[cfg(target_os = "linux")]
fn stop_owned_watchdog(mut child: Child) {
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(target_os = "linux")]
fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

// ---------------------------------------------------------------------------
// Signal handling: SIGINT/SIGTERM request a graceful shutdown. The handler
// only stores into a lock-free atomic (the standard daemon pattern).
// ---------------------------------------------------------------------------

static SIGNAL_SHUTDOWN: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
extern "C" fn handle_signal(signal: libc::c_int) {
    if signal == libc::SIGINT || signal == libc::SIGTERM {
        SIGNAL_SHUTDOWN.store(true, Ordering::SeqCst);
    }
}

#[cfg(unix)]
pub(crate) fn install_signal_handlers() {
    unsafe {
        let handler = handle_signal as extern "C" fn(libc::c_int) as libc::sighandler_t;
        libc::signal(libc::SIGINT, handler);
        libc::signal(libc::SIGTERM, handler);
    }
}

#[cfg(windows)]
unsafe extern "system" fn handle_console_ctrl(ctrl_type: u32) -> i32 {
    use windows_sys::Win32::System::Console::{
        CTRL_BREAK_EVENT, CTRL_CLOSE_EVENT, CTRL_C_EVENT,
    };
    if matches!(
        ctrl_type,
        CTRL_C_EVENT | CTRL_BREAK_EVENT | CTRL_CLOSE_EVENT
    ) {
        SIGNAL_SHUTDOWN.store(true, Ordering::SeqCst);
        1
    } else {
        0
    }
}

#[cfg(windows)]
pub(crate) fn install_signal_handlers() {
    use windows_sys::Win32::System::Console::SetConsoleCtrlHandler;
    // SAFETY: `handle_console_ctrl` is a process-lifetime `extern "system"` callback
    // that only stores into an `AtomicBool`.
    unsafe {
        let _ = SetConsoleCtrlHandler(Some(handle_console_ctrl), 1);
    }
}

pub(crate) fn signal_shutdown() -> bool {
    SIGNAL_SHUTDOWN.load(Ordering::SeqCst)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poll_retry_backoff_doubles_caps_and_resets() {
        let mut backoff = PollRetryBackoff::default();
        let t0 = Instant::now();
        assert!(backoff.is_due(t0));
        assert!(!backoff.is_backing_off(t0));
        assert_eq!(backoff.remaining(t0), None);

        let expected = [50, 100, 200, 400, 800, 1_600, 3_200, 5_000, 5_000];
        let mut now = t0;
        for (idx, &ms) in expected.iter().enumerate() {
            let decision = backoff.on_failure(now);
            assert_eq!(decision.streak, (idx + 1) as u32);
            assert_eq!(decision.backoff_ms, ms);
            assert!(backoff.is_backing_off(now));
            assert_eq!(backoff.remaining(now), Some(Duration::from_millis(ms)));
            let just_before = now + Duration::from_millis(ms - 1);
            assert!(!backoff.is_due(just_before));
            now += Duration::from_millis(ms);
            assert!(backoff.is_due(now));
        }

        backoff.on_success();
        assert!(backoff.is_due(now));
        assert!(!backoff.is_backing_off(now));
        assert_eq!(backoff.remaining(now), None);

        let after_reset = backoff.on_failure(now);
        assert_eq!(after_reset.streak, 1);
        assert_eq!(after_reset.backoff_ms, POLL_RETRY_INITIAL_MS);
        assert!(after_reset.should_log);
        assert_eq!(after_reset.suppressed, 0);
    }

    #[test]
    fn poll_retry_backoff_rate_limits_logs_and_counts_suppressed() {
        let mut backoff = PollRetryBackoff::default();
        let t0 = Instant::now();

        let first = backoff.on_failure(t0);
        assert!(first.should_log);
        assert_eq!(first.suppressed, 0);

        for step in 1..=5u64 {
            let d = backoff.on_failure(t0 + Duration::from_secs(step * 5));
            assert!(!d.should_log, "step {step} within 30 s should be suppressed");
            assert_eq!(d.suppressed, 0);
        }

        let after_window = backoff.on_failure(t0 + POLL_RETRY_LOG_INTERVAL);
        assert!(after_window.should_log);
        assert_eq!(after_window.suppressed, 5);
        assert_eq!(after_window.streak, 7);

        let suppressed_again =
            backoff.on_failure(t0 + POLL_RETRY_LOG_INTERVAL + Duration::from_secs(1));
        assert!(!suppressed_again.should_log);

        backoff.on_success();
        let fresh = backoff.on_failure(t0 + POLL_RETRY_LOG_INTERVAL + Duration::from_secs(2));
        assert!(fresh.should_log);
        assert_eq!(fresh.suppressed, 0);
        assert_eq!(fresh.streak, 1);
    }

    #[test]
    fn idle_reload_preserves_trigram_index_and_summary_skips_unchanged_wal() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::write(root.join("alpha.txt"), "unique_trigram_needle\n").unwrap();
        Store::init(std::sync::Arc::new(sheaf_store::fs::RealFs), root.clone()).unwrap();
        let mut rt = Runtime::startup_headless(root.clone(), BackendChoice::Watcher).unwrap();
        rt.reconcile_watcher_full().unwrap();

        // Warm and persist trigrams.idx via grep RPC.
        let req = sheaf_protocol::Request {
            version: sheaf_protocol::PROTOCOL_VERSION,
            id: 1,
            method: "grep".to_owned(),
            params: serde_json::json!({ "pattern": "unique_trigram_needle" }),
        };
        let resp = rt.dispatch(&req);
        assert!(resp.error.is_none(), "grep failed: {:?}", resp.error);
        let warm_lsn = rt.trigram_index.indexed_lsn;
        assert!(warm_lsn > 0);
        assert!(rt.trigram_index_path().exists());

        // Idle git poll on unchanged WAL must leave cached_summary_wal_len intact.
        let wal_len = rt.store().records().len();
        rt.refresh_cached_store_summary();
        assert_eq!(rt.cached_summary_wal_len, wal_len);
        rt.cached_active_views.push("sentinel-cached".to_owned());
        rt.poll_git_state();
        assert!(
            rt.cached_active_views.iter().any(|v| v == "sentinel-cached"),
            "idle poll_git_state should not recompute summary when WAL is unchanged"
        );

        // Unload & reload must load persisted trigrams.idx instead of dropping it.
        assert!(rt.unload_store_for_idle());
        assert!(!rt.is_store_loaded());
        assert_eq!(rt.trigram_index.indexed_lsn, 0);
        rt.ensure_store_loaded().unwrap();
        assert_eq!(rt.trigram_index.indexed_lsn, warm_lsn);
        assert!(rt.cached_active_views.iter().all(|v| v != "sentinel-cached"));

        rt.finish();
    }

    #[test]
    fn diff_skips_unchanged_supports_flags_and_truncates_large_ranges() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::write(root.join("u1.txt"), "unchanged 1\n").unwrap();
        std::fs::write(root.join("u2.txt"), "unchanged 2\n").unwrap();
        std::fs::write(root.join("c.txt"), "before\n").unwrap();
        Store::init(std::sync::Arc::new(sheaf_store::fs::RealFs), root.clone()).unwrap();
        let mut rt = Runtime::startup_headless(root.clone(), BackendChoice::Watcher).unwrap();
        rt.reconcile_watcher_full().unwrap();
        let from_lsn = rt.store().timeline().last_lsn();

        std::fs::write(root.join("c.txt"), "after\n").unwrap();
        rt.reconcile_watcher_full().unwrap();

        let call_diff = |rt: &mut Runtime, params: serde_json::Value| {
            let resp = rt.dispatch(&sheaf_protocol::Request {
                version: sheaf_protocol::PROTOCOL_VERSION,
                id: 1,
                method: "diff".to_owned(),
                params,
            });
            assert!(resp.error.is_none(), "diff failed: {:?}", resp.error);
            resp.result.unwrap()
        };

        let def = call_diff(&mut rt, serde_json::json!({ "from": from_lsn, "to": "@" }));
        assert_eq!(def["files"].as_array().unwrap().len(), 1);
        assert_eq!(def["files"][0]["path"], "c.txt");
        assert!(def["files"][0]["before"].is_object());
        assert_eq!(def["truncated"], false);

        let inc = call_diff(
            &mut rt,
            serde_json::json!({ "from": from_lsn, "to": "@", "include_unchanged": true }),
        );
        assert_eq!(inc["files"].as_array().unwrap().len(), 3);

        let no_content = call_diff(
            &mut rt,
            serde_json::json!({ "from": from_lsn, "to": "@", "include_content": false }),
        );
        assert_eq!(no_content["files"].as_array().unwrap().len(), 1);
        assert!(no_content["files"][0]["before"].is_null());
        assert!(no_content["files"][0]["after"].is_null());
        assert!(no_content["files"][0]["unified_diff"].is_string());

        // Write enough changed files exceeding 768 KiB total budget to verify truncation.
        let big_body: String = (0..1200).map(|i| format!("line-{i:04}-payload-xxxxxxxxxxxx\n")).collect();
        for idx in 0..35 {
            std::fs::write(root.join(format!("big-{idx:02}.txt")), &big_body).unwrap();
        }
        rt.reconcile_watcher_full().unwrap();
        let big_diff = call_diff(
            &mut rt,
            serde_json::json!({ "from": from_lsn, "to": "@" }),
        );
        assert_eq!(big_diff["truncated"], true);
        assert!(big_diff["omitted_count"].as_u64().unwrap() > 0);
        assert!(!big_diff["omitted_paths"].as_array().unwrap().is_empty());

        rt.finish();
    }
}