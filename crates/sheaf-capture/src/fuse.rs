//! Tier F: the Linux opt-in in-place FUSE backend (design §4.2, §4.4, §4.6,
//! §4.7).
//!
//! `FuseVfsBackend::mount` overmounts the repo in place: the backing
//! directory fd is opened *before* the mount and every backing operation
//! afterwards runs relative to that retained fd (`openat`/`fstatat`/
//! `readlinkat`/…), so nothing ever resolves through the visible path into
//! the mount (recursion). Writes are write-through; capture happens at the
//! save-cycle boundaries of §4.4 (last writable release, fsync, long-open
//! deadline), never on FLUSH alone and never on intermediate states.
//!
//! Frozen public surface:
//! - [`FuseVfsBackend::mount`] / [`MountHandle::unmount`]
//! - [`lazy_unmount`] and [`busy_holders`] — helpers for the daemon worker's
//!   supervisor executable (`sheafd watchdog --root ROOT --pid PID`), which
//!   lazy-unmounts within 1 s of daemon death and restarts Tier W.
//!
//! `busy_holders` scans `/proc` cwd/fds with PID-start identity; `mount`
//! refuses holders with `EBUSY` unless `force`, and `unmount(false)` refuses
//! holders with `EBUSY` while `unmount(true)` detaches lazily.

pub mod backing;
pub mod handles;
pub mod inodes;
pub mod provenance;
pub mod reconcile;
pub mod save;
pub mod session_mt;
pub mod vfs;

use std::ffi::CString;
use std::io;
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use fuser::{MountOption, Session};
use tracing::{info, warn};

use crate::{CaptureOptions, CaptureSink};
pub use crate::intercepted::CommittedProjection;

use self::reconcile::state_lock;
use self::save::FuseState;
use self::vfs::FuseVfs;

/// Linux `EBUSY`, re-exported so consumers and tests do not need libc.
pub const EBUSY: i32 = libc::EBUSY;

/// Compile-time guarantee: the mount handle is `Send` so the daemon runtime
/// can move it across threads (host requirement).
fn _assert_send<T: Send>() {}
const _: fn() = || {
    _assert_send::<MountHandle>();
    _assert_send::<FuseVfsBackend>();
    _assert_send::<ReconcileControl>();
};

/// Dummy [`fuser::Filesystem`] used solely to establish the unprivileged
/// `fusermount3` mount and retain the `/dev/fuse` channel + [`fuser::Notifier`],
/// while [`session_mt::run_session_mt`] serves requests concurrently across
/// `FUSE_DEV_IOC_CLONE` reader threads.
struct MountOnlyFs;
impl fuser::Filesystem for MountOnlyFs {}

/// Tier F backend entrypoint. Unit struct: the mount lifecycle lives in
/// [`MountHandle`].
pub struct FuseVfsBackend;

impl FuseVfsBackend {
    /// Mount over `root` in place.
    ///
    /// Order of operations matters: busy-holder refusal (`force` overrides),
    /// backing dirfd opened *before* the mount, then the mount itself, then
    /// the session and reconciliation threads. All backing I/O afterwards is
    /// dirfd-relative; the visible path is never used for backing operations.
    pub fn mount(
        root: PathBuf,
        options: CaptureOptions,
        sink: Box<dyn CaptureSink>,
        force: bool,
    ) -> io::Result<MountHandle> {
        Self::mount_with_projections(root, options, sink, force, Vec::new())
    }

    /// Mount over `root` in place with initial committed projections seeded
    /// before the background reconciliation/import thread starts (eliminating
    /// startup races between `seed_projection_tracking` and initial import).
    pub fn mount_with_projections(
        root: PathBuf,
        options: CaptureOptions,
        sink: Box<dyn CaptureSink>,
        force: bool,
        initial_projections: Vec<(PathBuf, Option<CommittedProjection>)>,
    ) -> io::Result<MountHandle> {
        match mount_at(&root)? {
            MountState::Absent => {}
            MountState::Fuse { .. } => {
                // Stacking a second sheaf mount on the same root is never
                // right; refuse explicitly (force does not override).
                return Err(io::Error::from_raw_os_error(EBUSY));
            }
            MountState::OtherFs => {
                // Foreign filesystem (including foreign FUSE) at the path:
                // refuse stacking; never displace someone else's mount.
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "refusing to stack a sheaf mount over a foreign filesystem",
                ));
            }
        }
        // §4.2: refuse when processes hold a cwd or fds under the repo,
        // unless forced. Holder details come from `busy_holders`.
        if !force {
            let holders = busy_holders(&root)?;
            if !holders.is_empty() {
                return Err(io::Error::from_raw_os_error(EBUSY));
            }
        }
        // Backing dirfd opened BEFORE the mount (inside FuseVfs::new).
        let vfs = Arc::new(FuseVfs::new(&root, options, sink)?);
        let state = vfs.state.clone();
        let has_initial_projections = !initial_projections.is_empty();
        {
            let mut st = state_lock(&state);
            // Operations from the mounting process itself are daemon
            // materialisation (§4.7): they skip blocking sink delivery.
            st.daemon_pid = std::process::id();
            if has_initial_projections {
                st.seed_committed_projections(initial_projections);
            }
        }
        // When invoked from `sheaf up` with Store-seeded projections, complete
        // the backing-dirfd baseline pass before exposing the mount so the very
        // first `git status`/`rg` after `sheaf up` sees a warm `FastInodeTable`
        // and `fast_dirs` with zero background import mutex/I/O contention.
        // (`run_import_pass_unlocked` never calls the sink or touches the mount,
        // so it cannot deadlock against the calling Store thread; any drift
        // queued into `outbox` is drained by `reconcile_loop` below.)
        if has_initial_projections {
            if let Err(e) = FuseState::run_import_pass_unlocked(&state) {
                warn!(errno = e.raw_os_error(), "pre-mount import pass failed; reconcile loop will retry");
            }
        }
        let mount_options = [
            MountOption::RW,
            MountOption::DefaultPermissions,
            MountOption::FSName("sheaf".into()),
            MountOption::Subtype("sheaf".into()),
        ];
        let session = Session::new(MountOnlyFs, &root, &mount_options)?;
        let notifier = session.notifier();
        let master_fd = session.as_fd().as_raw_fd();
        state_lock(&state).notifier = Some(notifier.clone());

        let stop = Arc::new(AtomicBool::new(false));
        let session_alive = Arc::new(AtomicBool::new(true));
        // Clone the handles BEFORE moving them into the threads: the
        // MountHandle keeps its own copies.
        let session_alive_for_thread = session_alive.clone();
        let session_thread = std::thread::spawn(move || {
            let workers = std::env::var("SHEAF_FUSE_WORKERS")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or_else(|| {
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(4)
                        .clamp(2, 4)
                });
            let result = session_mt::run_session_mt(master_fd, vfs, workers);
            // Keep `session` alive until all worker threads have exited.
            drop(session);
            session_alive_for_thread.store(false, Ordering::SeqCst);
            result
        });
        let state_for_reconcile = state.clone();
        let stop_for_reconcile = stop.clone();
        let session_alive_for_reconcile = session_alive.clone();
        let reconcile_thread = std::thread::spawn(move || {
            reconcile::reconcile_loop(
                state_for_reconcile,
                stop_for_reconcile,
                session_alive_for_reconcile,
                notifier,
            )
        });

        info!(root = %root.display(), "fuse mount established");
        Ok(MountHandle {
            root,
            state,
            session_thread: Some(session_thread),
            reconcile_thread: Some(reconcile_thread),
            stop,
            session_alive,
            unmounted: Arc::new(AtomicBool::new(false)),
            ebusy_deferred: Arc::new(AtomicBool::new(false)),
        })
    }
}

/// Owns the mount lifecycle and the backing root fd (inside [`FuseState`]).
pub struct MountHandle {
    root: PathBuf,
    state: Arc<Mutex<FuseState>>,
    session_thread: Option<JoinHandle<io::Result<()>>>,
    reconcile_thread: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    #[allow(dead_code)] // kept for lifecycle introspection
    session_alive: Arc<AtomicBool>,
    unmounted: Arc<AtomicBool>,
    /// Set when an eager unmount was refused with EBUSY: the mount stays
    /// fully alive (explicit refusal must not silently become lazy), and
    /// Drop must not tear it down.
    ebusy_deferred: Arc<AtomicBool>,
}

impl std::fmt::Debug for MountHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MountHandle")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl MountHandle {
    /// Unmount. `lazy=false` refuses holders with `EBUSY` and performs an
    /// eager umount; `lazy=true` detaches (`umount2(MNT_DETACH)` /
    /// `fusermount3 -z`) regardless of holders. Queued observations are
    /// drained BEFORE detaching; a delivery failure propagates and the
    /// mount stays active with its observations intact.
    pub fn unmount(mut self, lazy: bool) -> io::Result<()> {
        let result = self.teardown(lazy);
        // `self` is consumed here; Drop observes the flags below.
        result
    }

    fn teardown(&mut self, lazy: bool) -> io::Result<()> {
        if !lazy {
            let holders = busy_holders(&self.root)?;
            if !holders.is_empty() {
                self.ebusy_deferred.store(true, Ordering::SeqCst);
                return Err(io::Error::from_raw_os_error(EBUSY));
            }
        }
        // Drain queued observations BEFORE detaching: a delivery failure
        // propagates and the mount stays active with its observations
        // intact — no best-effort loss of exact queued images.
        self.drain_observations()?;
        if lazy {
            lazy_unmount(&self.root)?;
        } else {
            match eager_unmount(&self.root) {
                Err(e) if e.raw_os_error() == Some(EBUSY) => {
                    // A holder appeared between the check and the umount:
                    // explicit refusal, mount stays alive.
                    self.ebusy_deferred.store(true, Ordering::SeqCst);
                    return Err(e);
                }
                other => other?,
            }
        }
        // Detached: stop background work, then join.
        self.stop.store(true, Ordering::SeqCst);
        state_lock(&self.state).delivery_wake.notify();
        if let Some(h) = self.session_thread.take() {
            match h.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    // The mount is already detached; a session-loop error
                    // after detach is reported but does not fail the
                    // unmount.
                    warn!(errno = e.raw_os_error(), "fuse session loop ended with error");
                }
                Err(_) => return Err(io::Error::other("fuse session thread panicked")),
            }
        }
        if let Some(h) = self.reconcile_thread.take() {
            match h.join() {
                Ok(()) => {}
                Err(_) => return Err(io::Error::other("reconcile thread panicked")),
            }
        }
        // Final drain (post-join, single-threaded): stragglers queued by
        // the last in-flight operations. Failures propagate — the caller
        // sees them; the next mount's initial import re-derives anything
        // still missing.
        self.drain_observations()?;
        self.unmounted.store(true, Ordering::SeqCst);
        info!(root = %self.root.display(), "fuse mount removed");
        Ok(())
    }

    /// Delivers everything observed so far: settle-delayed first
    /// observations are made due and queued, then the FIFO is drained.
    fn drain_observations(&self) -> io::Result<()> {
        {
            let mut st = state_lock(&self.state);
            let past = Instant::now() - Duration::from_secs(1);
            for pending in st.pending.values_mut() {
                pending.due = past;
            }
            st.run_settle_pass()?;
        }
        FuseState::drain(&self.state)?;
        FuseState::flush_ring(&self.state, true);
        Ok(())
    }

    /// Synchronous backing-tree reconciliation through the retained
    /// pre-mount dirfd, for callers with independent sink processing.
    /// Runs the import (if still pending), reconcile, settle and deadline
    /// passes, then delivers all queued observations and flushes queued
    /// kernel-cache invalidations — the stored sink executes on the
    /// CALLING thread.
    ///
    /// Callers whose sink calls back into their own thread (e.g. a
    /// `FuseSinkBridge` whose replies are pumped on the daemon's Store
    /// thread) must use [`MountHandle::reconcile_control`] instead: it
    /// runs the same work on a helper thread, so the caller's thread is
    /// never the sink's target and cannot deadlock on its own channel.
    pub fn reconcile_now(&self) -> io::Result<()> {
        FuseState::run_import_pass_unlocked(&self.state)?;
        FuseState::run_reconcile_pass_unlocked(&self.state)?;
        {
            let mut st = state_lock(&self.state);
            st.run_settle_pass()?;
            st.run_deadline_pass()?;
        }
        FuseState::drain(&self.state)?;
        FuseState::flush_ring(&self.state, true);
        FuseState::flush_invalidations(&self.state);
        Ok(())
    }

    /// Cloneable, Send control handle for the helper-thread reconcile
    /// variant (see [`ReconcileControl`]).
    pub fn reconcile_control(&self) -> ReconcileControl {
        ReconcileControl {
            state: self.state.clone(),
        }
    }

    /// Runtime feedback hook (frozen §4.6 surface): record the exact
    /// committed typed projection (mask + crypto fingerprint) for a
    /// repo-relative path, with the writer session when the commit was a
    /// successful save. `None` projection (or materialized
    /// undo/redo/rewind with `writer_session: None`) marks every episode
    /// on the path stale — retained, never cleared. State-mutex only —
    /// never acquires the delivery gate, the sink or capture; safe while
    /// the source worker waits on the Store thread.
    pub fn note_projection_committed(
        &self,
        path: &Path,
        projection: Option<CommittedProjection>,
        writer_session: Option<&str>,
    ) -> io::Result<()> {
        state_lock(&self.state).note_projection_committed(path, projection, writer_session);
        Ok(())
    }

    /// Dup of the backing root directory fd, opened *before* the mount.
    ///
    /// The daemon worker can hand this fd to the `sheafd watchdog`
    /// supervisor (fd inheritance across fork/exec) so the watchdog can
    /// verify the backing tree after the daemon dies: through the visible
    /// path a dead daemon's mount answers `ENOTCONN`, so that check cannot
    /// gate teardown, but the inherited dirfd always resolves the real
    /// tree.
    pub fn dup_backing_root_fd(&self) -> io::Result<OwnedFd> {
        let st = state_lock(&self.state);
        let fd = unsafe { libc::dup(st.backing.dirfd().as_raw_fd()) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // Safety: fresh fd from dup, not owned elsewhere.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}

/// Cloneable, Send control handle for synchronous backing reconciliation,
/// obtained from [`MountHandle::reconcile_control`].
///
/// [`ReconcileControl::reconcile_now`] runs the reconcile passes and sink
/// delivery on a HELPER thread: the stored sink executes there, never on
/// the caller's thread. A daemon whose sink is a `FuseSinkBridge` (bridge
/// replies pumped on the daemon's Store thread) calls this from a daemon
/// control thread while the Store thread keeps pumping; calling it from
/// the Store thread itself would make the bridge wait on the very thread
/// that is waiting here.
#[derive(Clone)]
pub struct ReconcileControl {
    state: Arc<Mutex<FuseState>>,
}

impl ReconcileControl {
    /// Run import (if pending), reconcile, settle and deadline passes,
    /// then deliver all queued observations and flush queued
    /// kernel-cache invalidations — all on a helper thread.
    /// Errors (including helper-thread panics) propagate.
    pub fn reconcile_now(&self) -> io::Result<()> {
        let state = self.state.clone();
        let handle = std::thread::spawn(move || -> io::Result<()> {
            FuseState::run_import_pass_unlocked(&state)?;
            FuseState::run_reconcile_pass_unlocked(&state)?;
            {
                let mut st = state_lock(&state);
                st.run_settle_pass()?;
                st.run_deadline_pass()?;
            }
            FuseState::drain(&state)?;
            FuseState::flush_ring(&state, true);
            FuseState::flush_invalidations(&state);
            Ok(())
        });
        match handle.join() {
            Ok(r) => r,
            Err(payload) => {
                let msg = payload
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("non-string panic payload");
                tracing::error!(panic = %msg, "reconcile helper thread panicked");
                Err(io::Error::other(format!(
                    "reconcile helper thread panicked: {msg}"
                )))
            }
        }
    }
}

impl Drop for MountHandle {
    fn drop(&mut self) {
        if self.unmounted.load(Ordering::SeqCst) || self.ebusy_deferred.load(Ordering::SeqCst) {
            return;
        }
        // Safety net for a handle dropped without unmount: best-effort lazy
        // detach and join. Drop cannot report errors; they are logged.
        if let Err(e) = lazy_unmount(&self.root) {
            warn!(
                errno = e.raw_os_error(),
                "mount handle dropped without unmount: lazy detach failed"
            );
        }
        self.stop.store(true, Ordering::SeqCst);
        state_lock(&self.state).delivery_wake.notify();
        if let Some(h) = self.session_thread.take() {
            let _ = h.join();
        }
        if let Some(h) = self.reconcile_thread.take() {
            let _ = h.join();
        }
    }
}

/// Lazy-detach a mount at `root` (design §4.2 Phase 2 supervisor path).
///
/// Idempotent: a path that is not mounted (or no longer mounted) is `Ok`.
/// Refuses to touch a non-FUSE filesystem mounted at the path. Used by the
/// daemon worker's `sheafd watchdog` within 1 s of daemon death.
pub fn lazy_unmount(root: &Path) -> io::Result<()> {
    detach(root, true)
}

/// Unmount the sheaf FUSE at `root` (stateless, for the daemon's control
/// path — the counterpart of `MountHandle::unmount` for callers that do
/// not hold a handle). Propagates failures; `lazy=true` detaches
/// (`MNT_DETACH` / `fusermount3 -z`) regardless of holders. Only a
/// verified sheaf FUSE mount (`fuse.sheaf` subtype in mountinfo) is ever
/// detached; foreign filesystems are refused.
pub fn unmount(root: &Path, lazy: bool) -> io::Result<()> {
    if lazy {
        lazy_unmount(root)
    } else {
        eager_unmount(root)
    }
}

/// Eager umount at `root`; propagates `EBUSY` when the mount is busy.
fn eager_unmount(root: &Path) -> io::Result<()> {
    detach(root, false)
}

fn detach(root: &Path, lazy: bool) -> io::Result<()> {
    match mount_at(root)? {
        MountState::Absent => return Ok(()),
        MountState::OtherFs => {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "refusing to unmount a non-FUSE filesystem at the given path",
            ))
        }
        MountState::Fuse { .. } => {}
    }
    let root_c = CString::new(root.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in root path"))?;
    let flags = if lazy { libc::MNT_DETACH } else { 0 };
    let rc = unsafe { libc::umount2(root_c.as_ptr(), flags) };
    if rc == 0 {
        return Ok(());
    }
    let e = io::Error::last_os_error();
    if e.raw_os_error() == Some(libc::EPERM) {
        // Unprivileged: go through the setuid fusermount helper.
        return fusermount_unmount(root, lazy);
    }
    Err(e)
}

fn fusermount_unmount(root: &Path, lazy: bool) -> io::Result<()> {
    let mut cmd = Command::new(detect_fusermount_bin());
    cmd.arg("-u").arg("-q");
    if lazy {
        cmd.arg("-z");
    }
    cmd.arg("--")
        .arg(root)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = cmd.output()?;
    if out.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    Err(io::Error::new(
        io::ErrorKind::Other,
        format!("fusermount unmount failed: {stderr}"),
    ))
}

fn detect_fusermount_bin() -> String {
    for name in ["fusermount3", "fusermount", "/bin/fusermount3", "/bin/fusermount"] {
        if Command::new(name).arg("-h").output().is_ok() {
            return name.to_string();
        }
    }
    "fusermount3".to_string()
}

/// What is mounted at a path (mountinfo-checked, so we never unmount
/// someone else's filesystem).
#[derive(Clone, Copy, Debug)]
enum MountState {
    Absent,
    Fuse {
        mount_id: u64,
        dev_major: u32,
        dev_minor: u32,
    },
    OtherFs,
}

fn mount_at(root: &Path) -> io::Result<MountState> {
    // Lexical absolute path: no canonicalize/stat of the root — under a
    // dead FUSE mount, path resolution fails or lies; mountinfo is the
    // source of truth.
    let absolute = if root.is_absolute() {
        root.to_path_buf()
    } else {
        std::env::current_dir()?.join(root)
    };
    let data = std::fs::read_to_string("/proc/self/mountinfo")?;
    let mut found = MountState::Absent;
    for line in data.lines() {
        let toks: Vec<&str> = line.split_whitespace().collect();
        if toks.len() < 6 {
            continue;
        }
        let sep = toks.iter().position(|t| *t == "-");
        let Some(sep) = sep else { continue };
        if sep + 1 >= toks.len() {
            continue;
        }
        let mountpoint = unescape_mount_field(toks[4]);
        if mountpoint.as_path() == absolute.as_path() {
            // Exact subtype verification: we mount with
            // `MountOption::Subtype("sheaf")`, so our mounts appear with
            // fstype `fuse.sheaf` in mountinfo (the mount source `sheaf`
            // is extra evidence; the fstype is the gate). Any other
            // fuse* is foreign. Keep the topmost (last) matching mount.
            let fstype = toks[sep + 1];
            found = if fstype == "fuse.sheaf" {
                let mount_id = toks[0].parse::<u64>().unwrap_or(0);
                let (dev_major, dev_minor) = toks[2]
                    .split_once(':')
                    .and_then(|(maj, min)| Some((maj.parse::<u32>().ok()?, min.parse::<u32>().ok()?)))
                    .unwrap_or((0, 0));
                MountState::Fuse {
                    mount_id,
                    dev_major,
                    dev_minor,
                }
            } else {
                MountState::OtherFs
            };
        }
    }
    Ok(found)
}

/// Unescape a `/proc/self/mountinfo` field (octal escapes for space, tab,
/// newline, backslash; the kernel escapes non-UTF8 bytes this way, so the
/// file is always valid UTF-8 even for exotic mountpoint names).
fn unescape_mount_field(field: &str) -> PathBuf {
    if !field.contains('\\') {
        return PathBuf::from(field);
    }
    let bytes = field.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&field[i + 1..i + 4], 8) {
                out.push(v);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    PathBuf::from(std::ffi::OsString::from_vec(out))
}

/// Processes holding a cwd or open fds at or under `root` (§4.2).
///
/// Each holder is `(pid, description)`. While a sheaf mount is active at
/// `root`, only references INTO the mount hold it: a descriptor opened on
/// the backing tree before the mount (the daemon's and its watchdog's
/// retained backing dirfd, or a process that had the directory open) does
/// not pin the mount and is not a holder. PID-start identity is re-verified
/// after the scan (bounded retries) so a PID that exited or was recycled
/// between scan and decision does not produce a stale refusal; unreadable
/// entries for other users' processes are a documented blind spot.
///
/// Mount membership is verified without FUSE-reentrant `stat` calls: open
/// fds read `mnt_id:` from `/proc/<pid>/fdinfo/<fd>` and `cwd` uses
/// `statx(..., AT_STATX_DONT_SYNC)` against the mount's `major:minor` from
/// `/proc/self/mountinfo`.
pub fn busy_holders(root: &Path) -> io::Result<Vec<(u32, String)>> {
    let holders = scan_holders(root, 3, None)?;
    Ok(holders.unwrap_or_default())
}

/// Best-effort single-pass holder scan with a strict wall-clock budget,
/// intended for read-only status reporting (`sheaf status`).
///
/// Never retries the full `/proc` walk on short-lived process churn (instead
/// filtering out PIDs whose start time changed or vanished) and returns
/// `Ok(None)` if `budget` expires before the scan completes, so control-plane
/// `status` queries cannot stall behind transient process churn.
pub fn busy_holders_best_effort(
    root: &Path,
    budget: Duration,
) -> io::Result<Option<Vec<(u32, String)>>> {
    scan_holders(root, 1, Some(budget))
}

fn scan_holders(
    root: &Path,
    max_rounds: usize,
    budget: Option<Duration>,
) -> io::Result<Option<Vec<(u32, String)>>> {
    let start = Instant::now();
    // Avoid calling `canonicalize` through a live FUSE mountpoint when the
    // lexical path already matches the active `fuse.sheaf` entry in mountinfo.
    let (root, mount_info) = match mount_at(root)? {
        MountState::Fuse {
            mount_id,
            dev_major,
            dev_minor,
        } => {
            let abs = if root.is_absolute() {
                root.to_path_buf()
            } else {
                std::env::current_dir()?.join(root)
            };
            (abs, Some((mount_id, dev_major, dev_minor)))
        }
        MountState::Absent | MountState::OtherFs => {
            let canonical = root.canonicalize()?;
            let info = match mount_at(&canonical)? {
                MountState::Fuse {
                    mount_id,
                    dev_major,
                    dev_minor,
                } => Some((mount_id, dev_major, dev_minor)),
                MountState::Absent | MountState::OtherFs => None,
            };
            (canonical, info)
        }
    };
    let self_pid = std::process::id();
    let mut holders: Vec<(u32, String, u64)> = Vec::new();
    let mut rounds = 0usize;
    loop {
        rounds += 1;
        holders.clear();
        let mut unstable = false;
        for (idx, pid) in list_pids()?.into_iter().enumerate() {
            if let Some(limit) = budget {
                if idx & 31 == 0 && start.elapsed() >= limit {
                    return Ok(None);
                }
            }
            if pid == self_pid {
                continue;
            }
            let Some(starttime) = provenance::proc_starttime(pid) else {
                continue;
            };
            if let Ok(Some(cwd)) = provenance::proc_link(pid, "cwd") {
                let cwd = provenance::strip_deleted(&cwd).to_string();
                if provenance::under_root(&root, Path::new(&cwd))
                    && cwd_holds_mount(pid, mount_info)
                {
                    holders.push((pid, format!("cwd {cwd}"), starttime));
                }
            }
            if let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) {
                for fd in fds.flatten() {
                    let name = fd.file_name();
                    let name_str = name.to_string_lossy().into_owned();
                    if let Ok(Some(target)) =
                        provenance::proc_link(pid, &format!("fd/{name_str}"))
                    {
                        let target = provenance::strip_deleted(&target).to_string();
                        if provenance::under_root(&root, Path::new(&target))
                            && fd_holds_mount(pid, &name_str, mount_info)
                        {
                            holders.push((pid, format!("fd {name_str} -> {target}"), starttime));
                        }
                    }
                }
            }
        }
        if max_rounds <= 1 {
            // Best-effort single pass: drop PIDs that exited or recycled
            // during the scan rather than redoing the entire /proc walk.
            holders.retain(|(pid, _, starttime)| {
                provenance::proc_starttime(*pid) == Some(*starttime)
            });
            break;
        }
        // PID-start identity check: a holder whose PID vanished or was
        // recycled between scan and decision invalidates this round.
        for (pid, _, starttime) in &holders {
            match provenance::proc_starttime(*pid) {
                Some(s) if s == *starttime => {}
                _ => {
                    unstable = true;
                    break;
                }
            }
        }
        if !unstable || rounds >= max_rounds {
            break;
        }
    }
    let mut out: Vec<(u32, String)> = holders
        .into_iter()
        .map(|(pid, desc, _)| (pid, desc))
        .collect();
    out.sort();
    Ok(Some(out))
}

fn cwd_holds_mount(pid: u32, mount_info: Option<(u64, u32, u32)>) -> bool {
    let Some((_, dev_major, dev_minor)) = mount_info else {
        return true;
    };
    path_matches_dev(&format!("/proc/{pid}/cwd"), dev_major, dev_minor)
}

fn fd_holds_mount(pid: u32, fd_name: &str, mount_info: Option<(u64, u32, u32)>) -> bool {
    let Some((mount_id, dev_major, dev_minor)) = mount_info else {
        return true;
    };
    // Pure kernel procfs check: `/proc/<pid>/fdinfo/<fd>` reports `mnt_id:`
    // directly from the open file description without issuing any FUSE RPC.
    match fd_mnt_id(pid, fd_name) {
        Ok(Some(id)) => id == mount_id,
        Err(err) if err.kind() == io::ErrorKind::NotFound => false,
        Ok(None) | Err(_) => {
            path_matches_dev(&format!("/proc/{pid}/fd/{fd_name}"), dev_major, dev_minor)
        }
    }
}

fn fd_mnt_id(pid: u32, fd_name: &str) -> io::Result<Option<u64>> {
    let text = std::fs::read_to_string(format!("/proc/{pid}/fdinfo/{fd_name}"))?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("mnt_id:") {
            return Ok(rest.trim().parse::<u64>().ok());
        }
    }
    Ok(None)
}

fn path_matches_dev(link: &str, dev_major: u32, dev_minor: u32) -> bool {
    let Ok(c_path) = CString::new(link) else {
        return true;
    };
    let mut stx: libc::statx = unsafe { std::mem::zeroed() };
    // `AT_STATX_DONT_SYNC` reads the kernel inode's cached superblock device
    // (`i_sb->s_dev`) without sending a synchronous `FUSE_GETATTR` request
    // back into our own daemon.
    let rc = unsafe {
        libc::statx(
            libc::AT_FDCWD,
            c_path.as_ptr(),
            libc::AT_STATX_DONT_SYNC,
            libc::STATX_BASIC_STATS,
            &mut stx,
        )
    };
    if rc == 0 {
        return stx.stx_dev_major == dev_major && stx.stx_dev_minor == dev_minor;
    }
    let err = io::Error::last_os_error();
    match err.raw_os_error() {
        Some(libc::ENOENT | libc::ESRCH) => false,
        Some(libc::ENOSYS) => std::fs::metadata(link)
            .map(|m| m.dev() == libc::makedev(dev_major, dev_minor))
            .unwrap_or(false),
        _ => true,
    }
}

fn list_pids() -> io::Result<Vec<u32>> {
    let mut pids = Vec::new();
    for entry in std::fs::read_dir("/proc")? {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str() {
            if let Ok(pid) = name.parse::<u32>() {
                pids.push(pid);
            }
        }
    }
    pids.sort_unstable();
    Ok(pids)
}