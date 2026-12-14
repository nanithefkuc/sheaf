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
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::process::Child;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, mpsc};
use std::time::{Duration, Instant};

use sheaf_capture::{
    CaptureBackend, CaptureEvent, CaptureOptions, CaptureSink,
    classifier::Classifier,
    fuse::{CommittedProjection, FuseVfsBackend},
    initial::InitialWalk,
    opgroup::OpGroupTracker,
    ring::RecoveryRing,
    watcher::WatcherBackend,
};
use sheaf_core::blob::hash_bytes;
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::FileId;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::ContentKind;
use sheaf_store::fs::RealFs;
use sheaf_store::store::{ImportEntry, Store};
use sheaf_store::wal::FIRST_LSN;

use crate::capture::{
    CaptureBridge, CaptureDelivery, CapturePending, FuseSinkBridge, OpGroupDrive, PathReuseTable,
    ReuseDrive, RuntimeStats, now_ms, process_event,
};
use crate::error::DaemonError;
use crate::lock::WriterLock;
use crate::server::ControlServer;
use crate::watchdog;

/// Backend selection for `sheafd run`. FUSE is opt-in (design §2.1, §4.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackendChoice {
    Watcher,
    Fuse,
}

/// Idle poll budget for the watcher backend; control requests wait at most
/// one cycle plus handler time (far inside the protocol deadline).
const IDLE_POLL: Duration = Duration::from_millis(20);
/// Sleep budget while the FUSE backend drives captures through the sink.
const FUSE_IDLE: Duration = Duration::from_millis(5);
/// How long `down` waits for a synchronous unmount completion before
/// reporting it honestly as pending and letting the loop finish it.
const UNMOUNT_GRACE: Duration = Duration::from_secs(2);
/// Cadence for evicting cold `FugueTree`s and returning freed glibc heap pages
/// to the OS.
const MEM_TRIM_INTERVAL: Duration = Duration::from_secs(30);
/// Maximum number of hot `FugueTree`s retained in RAM between maintenance
/// ticks; cold files re-hydrate from `(FileDag, BlobStore)` on demand.
const MAX_RESIDENT_TREES: usize = 64;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn trim_allocator() {
    // SAFETY: `malloc_trim(0)` is a thread-safe glibc hint that returns free
    // top-of-heap / arena pages to the OS via `madvise(MADV_DONTNEED)`.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn trim_allocator() {}

/// [`Fs`] wrapper that routes `.sheaf/` store I/O (WAL, blobs, highwater,
/// derived caches, generation switches) through the retained pre-mount backing
/// dirfd (`/proc/<pid>/fd/<dirfd>/.sheaf/...`) whenever FUSE is mounted,
/// avoiding recursive FUSE round-trips for store writes while keeping
/// `.sheaf/staging` and worktree materialization on the visible mount so
/// atomic `rename_exchange` never crosses devices (`EXDEV`) and §4.7 kernel
/// cache invalidations apply cleanly.
#[derive(Debug)]
struct MountBypassFs {
    sheaf_dir: PathBuf,
    /// Active `/proc/<pid>/fd/<backing_fd>/.sheaf` alias while mounted, or
    /// `None` in watcher mode.
    alias_sheaf: RwLock<Option<PathBuf>>,
}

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
}

/// The running daemon: store, backend, control server, retention queue, and
/// the held lock.
pub struct Runtime {
    root: PathBuf,
    store_fs: Arc<MountBypassFs>,
    store: Store,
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
    /// Direct `gitdir` observer & state machine (§5.4).
    pub(crate) git: crate::git_interop::GitObserver,
    /// §4.7 editor-reported unsaved dirty buffers (hazard check on mutations).
    pub(crate) dirty_buffers: crate::editor::DirtyBufferRegistry,
    last_git_poll: Instant,
    last_mem_trim: Instant,
    server: ControlServer,
    lock: WriterLock,
    shutdown: Arc<AtomicBool>,
    marker: PathBuf,
    started: Instant,
}

enum Backend {
    Watcher(WatcherBackend),
    Fuse(FuseState),
}

/// FUSE-mode state: the mount handle (gone while unmounting), the capture
/// delivery channel, the retained backing fd, and the owned watchdog child.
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
}

/// A safely retained backing directory fd, opened before the mount and
/// closed with the FUSE state. Raw fd ownership is expressed with
/// [`OwnedFd`]; the fd is only ever used for identity inspection and as the
/// daemon's recursion-free backing handle.
pub struct BackingFd(OwnedFd);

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
        install_signal_handlers();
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
        let lock = WriterLock::acquire(&run_dir).map_err(|err| {
            if err.kind() == io::ErrorKind::WouldBlock {
                DaemonError::AlreadyRunning {
                    path: root.clone(),
                }
            } else {
                err.into()
            }
        })?;
        // The lock proves no daemon is running, so a fuse marker left behind
        // by a dead one is stale.
        let marker = watchdog::fuse_marker_path(&root);
        let _ = std::fs::remove_file(&marker);

        let store_fs = Arc::new(MountBypassFs::new(&root));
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
        let opgroups = OpGroupTracker::new(options.opgroup_min_files, options.opgroup_window_ms);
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
        let idx_path = root.join(".sheaf").join("derived").join("index").join("trigrams.idx");
        let trigram_index = crate::grep::TrigramIndex::load(&idx_path, store.generation().id)
            .unwrap_or_else(|| crate::grep::TrigramIndex::new(store.generation().id));
        let git = crate::git_interop::GitObserver::open(&root);
        let server = ControlServer::bind(&root)?;
        let mut runtime = Runtime {
            root,
            store_fs,
            store,
            backend: Backend::Watcher(watcher),
            stats: RuntimeStats::default(),
            pending: CapturePending::new(),
            opgroups,
            reuse: PathReuseTable::default(),
            reuse_window_ms,
            trigram_index,
            git,
            dirty_buffers: crate::editor::DirtyBufferRegistry::default(),
            last_git_poll: Instant::now(),
            last_mem_trim: Instant::now(),
            server,
            lock,
            shutdown: Arc::new(AtomicBool::new(false)),
            marker,
            started: Instant::now(),
        };
        // After the atomic import (or for a used store): reconcile buffered
        // events through the normal source sink — unchanged data is a no-op
        // (no empty WAL txns), changed observations commit.
        runtime.initial_import()?;
        if choice == BackendChoice::Fuse {
            // Direct FUSE startup: the temporary watcher served the initial
            // scan/reconcile; mount now (loads user config; seeds projection
            // tracking — fail closed on failure).
            runtime.mount_fuse(false)?;
        }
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

    /// Post-import reconciliation: buffered events are reconciled through
    /// the normal source sink (§4.1 startup reconciliation). Unchanged data
    /// is a no-op (no empty WAL txns); changed observations commit.
    fn initial_import(&mut self) -> Result<(), DaemonError> {
        let Backend::Watcher(backend) = &mut self.backend else {
            return Ok(());
        };
        let mut bridge =
            CaptureBridge::new_tracked(
                &mut self.store,
                &mut self.stats,
                &mut self.pending,
                &mut self.opgroups,
                Some(&mut self.reuse),
                self.reuse_window_ms,
            );
        backend
            .reconcile(&mut bridge)
            .map_err(|err| DaemonError::Backend(format!("initial reconciliation failed: {err}")))?;
        tracing::info!(
            events = self.stats.events_processed,
            commits = self.stats.commits,
            "initial reconciliation complete"
        );
        Ok(())
    }


    /// The main loop: serve control connections, process capture events, and
    /// complete pending unmounts, until shutdown.
    pub fn event_loop(&mut self) -> Result<(), DaemonError> {
        let mut poll_streak = 0u32;
        while !self.shutdown.load(Ordering::SeqCst) && !signal_shutdown() {
            // 0. Poll gitdir state machine periodically (~50ms cadence, §5.4).
            if self.last_git_poll.elapsed() >= Duration::from_millis(50) {
                self.last_git_poll = Instant::now();
                self.git.poll(&mut self.store, 75);
            }
            // 1. Serve every ready control connection on this thread.
            while let Some(stream) = self.server.try_accept()? {
                crate::server::serve_connection(stream, &mut |request| self.dispatch(request));
            }
            // 2. Process backend events.
            let watcher = matches!(self.backend, Backend::Watcher(_));
            if watcher {
                let Backend::Watcher(backend) = &mut self.backend else {
                    unreachable!("watcher branch")
                };
                let mut bridge =
                    CaptureBridge::new_tracked(
                        &mut self.store,
                        &mut self.stats,
                        &mut self.pending,
                        &mut self.opgroups,
                        Some(&mut self.reuse),
                        self.reuse_window_ms,
                    );
                match backend.poll(IDLE_POLL, &mut bridge) {
                    Ok(()) => poll_streak = 0,
                    Err(err) => {
                        poll_streak += 1;
                        tracing::error!(
                            error = %err,
                            streak = poll_streak,
                            retained = self.pending.len(),
                            "capture backend poll failed; events are retained"
                        );
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            } else {
                self.drain_fuse_sink();
                std::thread::sleep(FUSE_IDLE);
            }
            // §4.4: flush due OpGroup windows at the idle deadline.
            self.flush_opgroups(false);
            // Periodic memory maintenance: evict cold FugueTrees and return
            // freed glibc heap pages to the OS.
            if self.last_mem_trim.elapsed() >= MEM_TRIM_INTERVAL {
                self.last_mem_trim = Instant::now();
                let evicted = self.store.evict_cold_trees(MAX_RESIDENT_TREES);
                trim_allocator();
                if evicted > 0 {
                    tracing::debug!(evicted, "evicted cold fugue trees and trimmed heap");
                }
            }
            // 3. Complete a pending unmount (down/shutdown async path).
            self.check_unmount_complete();
        }
        Ok(())
    }

    /// Shutdown cleanup: unmount (lazy fallback), remove the marker and the
    /// socket, release the lock.
    pub fn finish(mut self) {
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
        // §4.4: drive grouping to completion at shutdown (confirmed windows
        // persist; dissolved ones leave ordinary per-save Sheets).
        self.flush_opgroups(true);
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
        self.server.remove_socket();
        drop(self.lock);
        tracing::info!("daemon stopped");
    }

    /// Drains queued FUSE capture deliveries, committing each one before its
    /// worker thread is released, recording §4.4 grouping, and feeding the
    /// mount's projection tracking (§4.6) for every successful commit.
    pub(crate) fn drain_fuse_sink(&mut self) {
        let Backend::Fuse(state) = &mut self.backend else {
            return;
        };
        // Collect every queued delivery first: processing borrows the store
        // fields, and the loop must not hold a borrow of the backend state.
        let deliveries: Vec<CaptureDelivery> = {
            let mut out = Vec::new();
            while let Ok(delivery) = state.sink_rx.try_recv() {
                out.push(delivery);
            }
            out
        };
        for CaptureDelivery { event, reply } in deliveries {
            // §4.6: feedback paths + writer session, extracted before the
            // event moves into processing (a rename reports both ends).
            let feedback = event_feedback_paths(&event);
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
            let result = process_event(
                &mut self.store,
                &mut self.stats,
                &mut self.pending,
                event,
                Some(&mut drive),
                Some(&mut reuse),
            );
            if result.is_ok() {
                // §4.6: successful capture commits feed the mount's
                // projection tracking (real hook; FUSE mode only). After a
                // durable commit, feedback failure is explicit/fail closed —
                // never another hidden success: the reply is Err and the
                // worker retains the event (its contract) and retries.
                if let Err(err) = projection_entries_for_paths(&feedback, &self.store)
                    .and_then(|entries| self.note_projection_committed(&entries))
                {
                    let _ = reply.send(Err(io::Error::new(
                        io::ErrorKind::Other,
                        format!("projection feedback failed after durable commit: {err}"),
                    )));
                    continue;
                }
            }
            let _ = reply.send(result);
        }
    }

    /// Completes a pending unmount and restores watcher reconciliation.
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
        self.reuse_window_ms =
            sheaf_store::config::StoreConfig::load(&RealFs, &self.root.join(".sheaf"))
                .map_err(|err| DaemonError::Backend(format!("identity config load failed: {err}")))?
                .identity
                .reuse_window_ms;
        let backend = WatcherBackend::new(self.root.clone(), options)
            .map_err(|err| DaemonError::Backend(err.to_string()))?;
        self.backend = Backend::Watcher(backend);
        let Backend::Watcher(backend) = &mut self.backend else {
            unreachable!("watcher branch")
        };
        let mut bridge =
            CaptureBridge::new_tracked(
                &mut self.store,
                &mut self.stats,
                &mut self.pending,
                &mut self.opgroups,
                Some(&mut self.reuse),
                self.reuse_window_ms,
            );
        backend
            .reconcile(&mut bridge)
            .map_err(|err| DaemonError::Backend(format!("watcher reconciliation failed: {err}")))?;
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
        let watcher = matches!(self.backend, Backend::Watcher(_));
        if watcher {
            let Backend::Watcher(backend) = &mut self.backend else {
                unreachable!("watcher branch")
            };
            let mut bridge =
                CaptureBridge::new_tracked(
                    &mut self.store,
                    &mut self.stats,
                    &mut self.pending,
                    &mut self.opgroups,
                    Some(&mut self.reuse),
                    self.reuse_window_ms,
                );
            backend
                .mutation_barrier(&mut bridge)
                .map_err(|err| crate::error::io_error_to_rpc("mutation barrier failed", err))?;
        } else {
            self.reconcile_fuse_backing()?;
            self.drain_fuse_sink();
        }
        // §4.4: confirm OpGroup windows before any mutation plans (Target::
        // OpGroup sees confirmed membership; flush_all decides every open
        // window).
        self.flush_opgroups(true);
        // §3.7 rule 3: a mutation is a user-visible structural change — no
        // pending reuse entry may revive across it. The barrier is the
        // single choke point every protocol mutation passes, so the whole
        // table is cleared (conservative: entries live at most one window).
        self.reuse.clear();
        Ok(())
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
    pub(crate) fn mount_fuse(&mut self, force: bool) -> Result<u32, DaemonError> {
        let state = mount_fuse_state(&self.root, force)?;
        let watchdog_pid = state.watchdog.as_ref().map_or(0, |child| child.id());
        self.store_fs.set_backing_fd(&state.backing_fd);
        self.git.set_backing_root(Some(PathBuf::from(format!(
            "/proc/{}/fd/{}",
            std::process::id(),
            state.backing_fd.as_fd().as_raw_fd()
        ))));
        self.backend = Backend::Fuse(state);
        // §4.6: the mount starts from the committed state: seed projection
        // tracking with exact typed fingerprints (fail closed on failure).
        self.seed_projection_tracking()?;
        Ok(watchdog_pid)
    }

    /// The FUSE state when mounted or unmounting.
    pub(crate) fn fuse_state(&self) -> Option<&FuseState> {
        match &self.backend {
            Backend::Fuse(state) => Some(state),
            Backend::Watcher(_) => None,
        }
    }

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
            Backend::Fuse(_) => None,
        }
    }

    pub(crate) fn store(&self) -> &Store {
        &self.store
    }

    pub(crate) fn stats(&self) -> &RuntimeStats {
        &self.stats
    }

    pub(crate) fn stats_mut(&mut self) -> &mut RuntimeStats {
        &mut self.stats
    }

    pub(crate) fn store_mut(&mut self) -> &mut Store {
        &mut self.store
    }

    /// Filesystem handle used for `.sheaf/` metadata I/O (bypasses FUSE while
    /// mounted so editor drafts never recurse through the mount).
    pub(crate) fn store_fs(&self) -> &dyn sheaf_store::fs::Fs {
        self.store_fs.as_ref()
    }

    /// Rebinds the daemon's open [`Store`] after a generation switch (e.g.
    /// `sheaf purge`, §8.3) and discards old-generation derived caches.
    pub(crate) fn rebind_store(&mut self) -> Result<(), DaemonError> {
        let reopened = Store::open(self.store_fs.clone(), self.root.clone())
            .map_err(|err| DaemonError::Store(format!("rebind store after generation switch: {err}")))?;
        let gen_id = reopened.generation().id;
        self.store = reopened;
        self.trigram_index = crate::grep::TrigramIndex::new(gen_id);
        self.stats.secret_warnings.clear();
        Ok(())
    }

    pub(crate) fn started(&self) -> Instant {
        self.started
    }

    pub(crate) fn unmount_grace() -> Duration {
        UNMOUNT_GRACE
    }

    /// Full watcher reconcile for the protocol `reconcile` method: the
    /// backend re-emits every observation it has not yet committed, and
    /// each one is committed through the capture bridge before this
    /// returns.
    pub(crate) fn reconcile_watcher_full(&mut self) -> Result<(), sheaf_protocol::RpcError> {
        let Backend::Watcher(backend) = &mut self.backend else {
            return Err(sheaf_protocol::RpcError {
                code: sheaf_protocol::codes::INTERNAL.to_owned(),
                message: "watcher backend unavailable".to_owned(),
                data: None,
            });
        };
        let mut bridge =
            CaptureBridge::new_tracked(
                &mut self.store,
                &mut self.stats,
                &mut self.pending,
                &mut self.opgroups,
                Some(&mut self.reuse),
                self.reuse_window_ms,
            );
        backend
            .reconcile(&mut bridge)
            .map_err(|err| crate::error::io_error_to_rpc("capture reconciliation failed", err))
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
    pub(crate) fn note_projection_committed(
        &self,
        entries: &[(PathBuf, Option<CommittedProjection>, Option<String>)],
    ) -> Result<(), DaemonError> {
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
        Ok(())
    }

    /// Seeds the FUSE mount's projection tracking with exact typed
    /// fingerprints for all current tracked paths after mount (§4.6: the
    /// mount starts from the committed state). Errors propagate (fail
    /// closed). FUSE mode only.
    pub(crate) fn seed_projection_tracking(&mut self) -> Result<(), DaemonError> {
        if !matches!(self.backend, Backend::Fuse(_)) {
            return Ok(());
        }
        let entries = current_projection_entries(&self.store)?;
        self.note_projection_committed(&entries)?;
        Ok(())
    }

    /// §4.4: flush OpGroup windows; confirmed windows are persisted via
    /// `Store::confirm_op_group` (authoritative explicit membership — the
    /// real group id comes from the OpGroup record's Lsn; tracker-internal
    /// window ids are never stamped on Sheets). Dissolved windows need no
    /// action: their Sheets stay ordinary per-save Sheets. No-op captures
    /// never entered the tracker (empty plans are not recorded).
    fn flush_opgroups(&mut self, all: bool) {
        let now = now_ms();
        let outcomes = if all {
            self.opgroups.flush_all()
        } else {
            self.opgroups.flush_due(now)
        };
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
    }

    /// Number of watched directories (watcher mode), for `status`.
    pub(crate) fn watcher_watch_count(&self) -> Option<usize> {
        match &self.backend {
            Backend::Watcher(backend) => Some(backend.watch_count()),
            Backend::Fuse(_) => None,
        }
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

/// Extracts §4.6 projection-feedback (path, writer-session) pairs from a
/// capture event before it moves into processing (a rename reports both
/// ends).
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
fn mount_fuse_state(root: &Path, force: bool) -> Result<FuseState, DaemonError> {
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
    let handle = match FuseVfsBackend::mount(root.to_path_buf(), options, sink, true) {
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
    })
}

/// Stops and reaps the daemon's OWN watchdog child — the ordinary down,
/// shutdown, and mount/setup failure paths only. `kill` on an already-exited
/// child is a harmless no-op; `wait` reaps it, so helpers never accumulate
/// across repeated up/down. A crashing daemon runs no drops: the
/// independent child survives by design (that is the supervision guarantee).
fn stop_owned_watchdog(mut child: Child) {
    let _ = child.kill();
    let _ = child.wait();
}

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

extern "C" fn handle_signal(signal: libc::c_int) {
    if signal == libc::SIGINT || signal == libc::SIGTERM {
        SIGNAL_SHUTDOWN.store(true, Ordering::SeqCst);
    }
}

fn install_signal_handlers() {
    unsafe {
        let handler = handle_signal as extern "C" fn(libc::c_int) as libc::sighandler_t;
        libc::signal(libc::SIGINT, handler);
        libc::signal(libc::SIGTERM, handler);
    }
}

fn signal_shutdown() -> bool {
    SIGNAL_SHUTDOWN.load(Ordering::SeqCst)
}