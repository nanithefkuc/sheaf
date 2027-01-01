//! The independent watchdog process (design §4.2 Phase 2).
//!
//! `sheafd watchdog --root ROOT --pid PID --start START [--backing-fd N]`
//! waits for the supervised daemon's death — via `pidfd` where available,
//! otherwise by polling the `/proc` PID-start identity (both recycling-safe,
//! and bound to the parent start time captured **before** the spawn, so a
//! recycled PID is never monitored) — then verifies ownership, detaches the
//! owned mount within the 1 s budget, and restarts
//! `sheafd run --root ROOT --backend watcher` unless
//! `SHEAF_SUPERVISOR=systemd` leaves the restart to the service manager.
//!
//! Identity rules (settled ownership algorithm):
//!
//! * The marker stores the parent's pid AND `/proc` start time (a recycled
//!   PID with a different start never matches), the root, the fstype, the
//!   backing inode, and — once the mount exists — the mount's mountinfo id.
//! * The mount decision comes from `/proc/self/mountinfo` **first** — never
//!   from filesystem access through the (possibly dead) overmount. Only a
//!   mount whose fstype is the Sheaf subtype [`SHEAF_FSTYPE`] is a detach
//!   candidate; a foreign FUSE mount at the root is never touched.
//! * Ownership is verified from the marker's **contents** (daemon pid,
//!   start, root, fstype, backing inode) **before** any detach, using the
//!   daemon's inherited pre-mount backing dirfd (its `fstat` inode proves
//!   the backing identity without any overmount access) plus the recorded
//!   mount id, rechecked immediately before the detach. Without proof the
//!   watchdog refuses explicitly; a foreign or replaced mount is never
//!   detached. The marker is read via the inherited root-dirfd (openat),
//!   never through the visible mount; a dead root is never canonicalized
//!   or stat'd.
//! * A short single-writer lease (the store's `.sheaf/run/lock` flock,
//!   acquired relative to the inherited backing dirfd) excludes a
//!   concurrent replacement daemon's mount/marker changes while the
//!   watchdog verifies. `WouldBlock` means another writer controls the
//!   store now — leave it alone, never restart. The lease is released
//!   before the replacement watcher is started.
//! * The restart happens **only** while an owned marker exists. An
//!   intentional `down` or `shutdown` removes the marker (and stops the
//!   owned watchdog child), so a later daemon exit is not answered with a
//!   restart; a crash while mounted is. `SHEAF_SUPERVISOR=systemd`
//!   suppresses the replacement spawn only — the owned mount is still
//!   detached (the unit's `Restart=` policy governs restarts there).

use std::ffi::CString;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use sheaf_capture::fuse::lazy_unmount;

/// The Sheaf FUSE subtype: mounts are registered with `FSName("sheaf")`, so
/// the mountinfo fstype is exactly this. A different fstype at the root —
/// even another `fuse.*` — is foreign and never detached.
pub const SHEAF_FSTYPE: &str = "fuse.sheaf";

/// The marker file whose presence (with owned contents) means a FUSE mount
/// is (or was) active.
pub fn fuse_marker_path(root: &Path) -> PathBuf {
    root.join(".sheaf").join("run").join("fuse-active")
}

/// The marker's ownership contents: who mounted (pid AND start time — a
/// recycled PID never matches), where, with which filesystem type, over
/// which backing inode, and (once the mount exists) the mount's mountinfo
/// id.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FuseMarker {
    /// The daemon process that owns the mount.
    pub pid: u32,
    /// The daemon's `/proc` start time (required: a recycled PID with a
    /// different start never matches).
    pub start: u64,
    /// The canonical store root the mount was established over.
    pub root: String,
    /// The mount's filesystem type ([`SHEAF_FSTYPE`] for owned mounts).
    pub fstype: String,
    /// The backing directory inode (the retained pre-mount dirfd's identity).
    pub backing_ino: u64,
    /// The mount's mountinfo id — recorded after the mount exists (`None`
    /// while the mount is pending, or when the record failed). When
    /// present it must match the observed mount id before a detach.
    pub mount_id: Option<u64>,
}

impl FuseMarker {
    /// The pending (pre-mount) identity: the daemon is armed but the mount
    /// does not exist yet (`mount_id` stays `None` until it does).
    pub fn pending(root: &Path, pid: u32, start: u64, backing_ino: u64) -> Self {
        FuseMarker {
            pid,
            start,
            root: root.display().to_string(),
            fstype: SHEAF_FSTYPE.to_owned(),
            backing_ino,
            mount_id: None,
        }
    }

    /// `true` when the marker identifies this root, this daemon pid, and
    /// this daemon's start time (a recycled PID never matches).
    pub fn is_ours(&self, root: &Path, pid: u32, start: u64) -> bool {
        self.pid == pid
            && self.start == start
            && Path::new(&self.root) == root
            && self.fstype == SHEAF_FSTYPE
    }

    /// `true` when the marker identifies this root and filesystem type
    /// (offline detach: the daemon pid is unknown there).
    pub fn owns_root(&self, root: &Path) -> bool {
        Path::new(&self.root) == root && self.fstype == SHEAF_FSTYPE
    }
}

/// Writes the fuse marker (0600) with its ownership contents, atomically
/// (temp file + rename — a crash mid-write can never leave a torn marker).
/// Path-based: the caller must guarantee the path does not resolve through
/// a live overmount (pre-mount, post-detach, or never mounted).
pub fn write_fuse_marker(root: &Path, marker: &FuseMarker) -> io::Result<()> {
    let path = fuse_marker_path(root);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    write_marker_atomically(&path, marker)
}

/// Writes the fuse marker relative to a backing root dirfd (openat +
/// renameat under `.sheaf/run`, 0600): used while the overmount is live,
/// where the visible path would resolve through the FUSE service instead
/// of the backing directory.
pub fn write_fuse_marker_at(dirfd: &OwnedFd, marker: &FuseMarker) -> io::Result<()> {
    ensure_run_dir_at(dirfd)?;
    let contents = serde_json::to_vec(marker)?;
    let tmp = CString::new(".sheaf/run/.fuse-active.tmp").expect("constant path has no NUL");
    // SAFETY: valid dirfd owned by the caller, valid C string path; the
    // mode applies at creation (the file is truncated, never appended).
    let fd = unsafe {
        libc::openat(
            dirfd.as_raw_fd(),
            tmp.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_CLOEXEC,
            0o600,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh, exclusively owned descriptor.
    let mut file = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) });
    let result = (|| -> io::Result<()> {
        file.write_all(&contents)?;
        file.sync_all()
    })();
    drop(file);
    if let Err(err) = result {
        // Best effort: remove the temp file via the dirfd (unlinkat).
        let tmp = CString::new(".sheaf/run/.fuse-active.tmp").expect("constant path has no NUL");
        // SAFETY: valid dirfd owned by the caller, valid C string path.
        unsafe { libc::unlinkat(dirfd.as_raw_fd(), tmp.as_ptr(), 0) };
        return Err(err);
    }
    rename_marker_at(dirfd)?;
    Ok(())
}

fn write_marker_atomically(path: &Path, marker: &FuseMarker) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_file_name(".fuse-active.tmp");
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        // 0600 at creation (the marker's ownership contents are private).
        .mode(0o600)
        .open(&tmp)?;
    let result = (|| -> io::Result<()> {
        file.write_all(serde_json::to_vec(marker)?.as_slice())?;
        file.sync_all()
    })();
    drop(file);
    if let Err(err) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Reads and parses the marker by path. `Ok(None)` = absent; `Err` =
/// present but unreadable/malformed (ownership cannot be verified — refuse
/// to act). The caller must only call this when the marker path is
/// path-safe (the mount detached, foreign-live, or never mounted).
pub fn read_fuse_marker(root: &Path) -> io::Result<Option<FuseMarker>> {
    match std::fs::read(fuse_marker_path(root)) {
        Ok(contents) => parse_marker(&contents),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// Reads and parses the marker relative to a backing root dirfd (openat):
/// safe while the overmount is live, because the dirfd resolves inside the
/// backing directory without touching the mount.
pub fn read_fuse_marker_at(dirfd: &OwnedFd) -> io::Result<Option<FuseMarker>> {
    let path = CString::new(".sheaf/run/fuse-active").expect("constant path has no NUL");
    // SAFETY: valid dirfd owned by the caller, valid C string path.
    let fd = unsafe {
        libc::openat(
            dirfd.as_raw_fd(),
            path.as_ptr(),
            libc::O_RDONLY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let err = io::Error::last_os_error();
        return if err.kind() == io::ErrorKind::NotFound {
            Ok(None)
        } else {
            Err(err)
        };
    }
    // SAFETY: `fd` is a fresh, exclusively owned descriptor.
    let mut file = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(fd) });
    let mut contents = Vec::new();
    file.read_to_end(&mut contents)?;
    parse_marker(&contents)
}

fn parse_marker(contents: &[u8]) -> io::Result<Option<FuseMarker>> {
    let marker: FuseMarker = serde_json::from_slice(contents).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("malformed fuse marker: {err}"),
        )
    })?;
    Ok(Some(marker))
}

/// Removes the fuse marker (unmount completion, shutdown).
pub fn remove_fuse_marker(root: &Path) {
    let _ = std::fs::remove_file(fuse_marker_path(root));
}

fn ensure_run_dir_at(dirfd: &OwnedFd) -> io::Result<()> {
    for component in [".sheaf", ".sheaf/run"] {
        let path = CString::new(component).expect("constant path has no NUL");
        // SAFETY: valid dirfd owned by the caller, valid C string path.
        let rc = unsafe { libc::mkdirat(dirfd.as_raw_fd(), path.as_ptr(), 0o700) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::AlreadyExists {
                return Err(err);
            }
        }
    }
    Ok(())
}

fn rename_marker_at(dirfd: &OwnedFd) -> io::Result<()> {
    let from = CString::new(".sheaf/run/.fuse-active.tmp").expect("constant path has no NUL");
    let to = CString::new(".sheaf/run/fuse-active").expect("constant path has no NUL");
    // SAFETY: valid dirfds owned by the caller, valid C string paths.
    let rc = unsafe {
        libc::renameat(
            dirfd.as_raw_fd(),
            from.as_ptr(),
            dirfd.as_raw_fd(),
            to.as_ptr(),
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// One `/proc/self/mountinfo` entry for a mountpoint: the mount's id
/// (field 1, unique per mount) and its fstype.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MountInfo {
    /// The mountinfo mount id (unique per mount, monotonic per kernel).
    pub id: u64,
    /// The mount's filesystem type.
    pub fstype: String,
}

/// The mount at `root`, per `/proc/self/mountinfo` — `None` when nothing
/// is mounted there. This reads no filesystem state at `root`: a dead
/// server's overmount would answer ENOTCONN/hang. Mountpoint paths are
/// octal-escaped in mountinfo; they are unescaped before comparison, so
/// `root` must be the already-resolved (canonical or lexical absolute)
/// path the mount was established over.
pub fn mountinfo_mount(root: &Path) -> io::Result<Option<MountInfo>> {
    let contents = std::fs::read_to_string("/proc/self/mountinfo")?;
    for line in contents.lines() {
        // Layout: id parent maj:min root mountpoint [optional fields...]
        //         - fstype source superblock
        let Some((head, tail)) = line.split_once(" - ") else {
            continue;
        };
        let fields: Vec<&str> = head.split_whitespace().collect();
        if fields.len() < 5 {
            continue;
        }
        let Ok(id) = fields[0].parse::<u64>() else {
            continue;
        };
        let Some(fstype) = tail.split_whitespace().next() else {
            continue;
        };
        if unescape_mount_path(fields[4]) == root {
            return Ok(Some(MountInfo {
                id,
                fstype: fstype.to_owned(),
            }));
        }
    }
    Ok(None)
}

/// The filesystem type mounted at `root`, per `/proc/self/mountinfo` —
/// `None` when nothing is mounted there. Kept for the offline unmount
/// path; the supervision path uses [`mountinfo_mount`] for the mount id.
pub fn mountinfo_fstype(root: &Path) -> io::Result<Option<String>> {
    Ok(mountinfo_mount(root)?.map(|mount| mount.fstype))
}

/// Unescapes a mountinfo path field (`\040` space, `\011` tab, `\012`
/// newline, `\134` backslash).
fn unescape_mount_path(escaped: &str) -> PathBuf {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let bytes = escaped.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let octal = &escaped[i + 1..i + 4];
            if let Ok(value) = u8::from_str_radix(octal, 8) {
                out.push(value);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    PathBuf::from(OsStr::from_bytes(&out))
}

/// The inode of a directory fd (`fstat`, no path resolution).
fn fd_inode(fd: &OwnedFd) -> io::Result<u64> {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid fd from the caller, valid stat buffer.
    let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut stat) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(stat.st_ino)
}

/// A short single-writer lease on the store's run directory — the same
/// `.sheaf/run/lock` flock protocol as [`crate::lock::WriterLock`],
/// acquired relative to an inherited backing root dirfd (openat, never
/// through the visible mount). While held, no other daemon can start (its
/// `WriterLock::acquire` fails fast) and no other daemon can change the
/// marker or mount. Dropping the value closes the fd, releasing the flock.
pub struct RunLease {
    _fd: OwnedFd,
}

/// Acquires the writer lease relative to `dirfd`. `Ok(None)` means the
/// lock is held by another writer right now (`WouldBlock`): another daemon
/// controls the store — leave it alone.
pub fn acquire_run_lease_at(dirfd: &OwnedFd) -> io::Result<Option<RunLease>> {
    let path = CString::new(".sheaf/run/lock").expect("constant path has no NUL");
    // SAFETY: valid dirfd owned by the caller, valid C string path; mode
    // 0600 applies at creation (the daemon's WriterLock owns the file).
    let fd = unsafe {
        libc::openat(
            dirfd.as_raw_fd(),
            path.as_ptr(),
            libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC,
            0o600,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh, exclusively owned descriptor.
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    // SAFETY: valid fd owned by the caller; flock is the same non-blocking
    // exclusive acquisition `WriterLock::acquire` performs.
    let acquired = unsafe { libc::flock(fd.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if acquired != 0 {
        let err = io::Error::last_os_error();
        return match err.kind() {
            io::ErrorKind::WouldBlock => Ok(None),
            _ => Err(err),
        };
    }
    Ok(Some(RunLease { _fd: fd }))
}

/// Spawns the independent watchdog process for a daemon at `parent_pid`.
///
/// The parent's `/proc` start time is captured **before** the spawn and
/// passed along: between `spawn` and the child's `pidfd_open` the PID could
/// be recycled, and the start time proves the child waits for the right
/// process. `backing_fd` (the retained pre-mount dirfd, inherited across
/// the fork because `dup` leaves it inheritable) lets the child verify the
/// backing identity after the daemon dies without touching the overmount.
///
/// The child runs in its own session (`setsid`), so it survives the daemon's
/// process group; stdio is detached. Returns the owned child handle: the
/// daemon stops and reaps exactly this child on ordinary down/shutdown and
/// mount/setup failure (holding the handle avoids killing recycled PIDs
/// and stops helpers accumulating across repeated up/down). A crashing
/// daemon never runs drops, so the independent child survives by design.
pub fn spawn_watchdog(
    root: &Path,
    parent_pid: u32,
    backing_fd: Option<OwnedFd>,
) -> io::Result<Child> {
    let expected_start = proc_start_time(parent_pid)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "parent process is gone"))?;
    let exe = std::env::current_exe()?;
    let mut command = Command::new(exe);
    command
        .arg("watchdog")
        .arg("--root")
        .arg(root)
        .arg("--pid")
        .arg(parent_pid.to_string())
        .arg("--start")
        .arg(expected_start.to_string())
        .current_dir("/")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(fd) = &backing_fd {
        command.arg("--backing-fd").arg(fd.as_raw_fd().to_string());
    }
    // SAFETY (pre_exec contract): the closure runs in the forked child
    // between fork and exec, where only async-signal-safe calls are
    // permitted; libc::setsid is async-signal-safe. (Should this toolchain's
    // CommandExt::pre_exec prove to be a safe fn, the block is redundant and
    // can be dropped — the setsid guarantee is unchanged.)
    unsafe {
        command.pre_exec(|| {
            // Detach: the watchdog must outlive the daemon's process group.
            if libc::setsid() == -1 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let child = command.spawn()?;
    tracing::info!(
        watchdog_pid = child.id(),
        parent_pid,
        expected_start,
        "watchdog spawned"
    );
    Ok(child)
}

/// The watchdog entry point: wait for `parent_pid`'s death (identity-bound),
/// verify ownership, detach the known Sheaf mount, then restart the watcher
/// backend only when the mount was owned and restarts are not delegated to
/// a service manager.
///
/// The detach decision comes from `/proc/self/mountinfo` **before** any
/// filesystem access: while the mount is live, `.sheaf` paths resolve
/// through the overmount and the dead daemon cannot answer (ENOTCONN/hang).
/// Ownership is verified from the marker's contents **before** the detach
/// (inherited backing dirfd, pid + start identity, recorded mount id); the
/// marker is read via the dirfd, never through the visible mount. A foreign
/// mount at the root is never detached; a replaced mount is never detached.
pub fn watchdog(
    root: &Path,
    parent_pid: u32,
    expected_start: u64,
    backing_fd: Option<OwnedFd>,
) -> io::Result<()> {
    tracing::info!(
        pid = parent_pid,
        root = %root.display(),
        expected_start,
        "watchdog started"
    );
    // 1. Identity-bound death wait: a recycled PID is never monitored.
    wait_for_exit_identified(parent_pid, expected_start)?;

    // 2. Mount identity from mountinfo FIRST — no filesystem access at the
    //    root (a dead server's overmount would answer ENOTCONN/hang). It
    //    also decides whether a path-based marker read is safe at all.
    let observed = mountinfo_mount(root)?;

    // 3. Ownership from the marker's contents, read WITHOUT the visible
    //    mount: via the inherited backing dirfd (safe while the overmount
    //    is live); a path read only when nothing is mounted there.
    let marker = match &backing_fd {
        Some(fd) => read_fuse_marker_at(fd)?,
        None if observed.is_some() => {
            tracing::warn!(
                "no inherited backing fd while the root is mounted: the marker cannot be read safely; refusing to act"
            );
            return Ok(());
        }
        None => read_fuse_marker(root)?,
    };
    let Some(marker) = marker else {
        tracing::info!("daemon exited with no active mount marker; not restarting");
        return Ok(());
    };
    // Verified BEFORE any detach: an unproven marker never acts.
    if !verify_owned_marker(&marker, root, parent_pid, expected_start, backing_fd.as_ref()) {
        return Ok(());
    }

    // 4. Short writer lease: exclude a concurrent replacement daemon's
    //    mount/marker changes. A held lock means another writer controls
    //    the store now — leave it alone, never restart.
    let lease = match &backing_fd {
        Some(fd) => match acquire_run_lease_at(fd)? {
            Some(lease) => Some(lease),
            None => {
                tracing::warn!(
                    "the store writer lock is held by another daemon; leaving the root alone and not restarting"
                );
                return Ok(());
            }
        },
        None => None,
    };

    // 5. Under the lease: re-read + re-verify the marker (stable now: no
    //    other daemon can start while the lease is held).
    let marker = match (&backing_fd, lease.as_ref()) {
        (Some(fd), Some(_)) => match read_fuse_marker_at(fd)? {
            Some(fresh) if verify_owned_marker(&fresh, root, parent_pid, expected_start, Some(fd)) => {
                fresh
            }
            _ => {
                tracing::warn!("marker changed or no longer verifies under the lease; refusing to act");
                return Ok(());
            }
        },
        _ => marker,
    };

    // 6. Detach decision — the mountinfo is re-read here, immediately
    //    before the detach (id/fstype recheck of the same identity).
    match mountinfo_mount(root)? {
        Some(mount) if mount.fstype == SHEAF_FSTYPE => {
            // The recorded mount id (when present) must match the observed
            // id: a replaced or foreign mount is never detached.
            if let Some(recorded) = marker.mount_id {
                if recorded != mount.id {
                    tracing::warn!(
                        recorded_mount_id = recorded,
                        observed_mount_id = mount.id,
                        "the mount at the root is not the recorded one (replaced or foreign); refusing to detach"
                    );
                    return Ok(());
                }
            }
            let started = Instant::now();
            match lazy_unmount(root) {
                Ok(()) => {
                    tracing::info!(
                        elapsed_ms = started.elapsed().as_millis(),
                        "mount lazy-unmounted"
                    );
                }
                Err(err) => {
                    return Err(io::Error::new(
                        err.kind(),
                        format!("lazy unmount of the sheaf mount failed: {err}"),
                    ));
                }
            }
            // Detached: remove ONLY the owned marker (path-safe now).
            remove_fuse_marker(root);
        }
        Some(foreign) => {
            // Foreign filesystem at the root: never detached. The owned
            // marker is stale; no restart under a foreign mount.
            remove_fuse_marker(root);
            tracing::warn!(
                fstype = %foreign.fstype,
                "root is occupied by a foreign mount; never detached, not restarting"
            );
        }
        None => {
            // No mount: the parent died before mounting (or the mount is
            // already gone). The owned marker can be removed safely.
            remove_fuse_marker(root);
        }
    }

    // 7. Release the lease BEFORE starting the replacement watcher.
    drop(lease);

    // 8. Restart policy: `SHEAF_SUPERVISOR=systemd` leaves the restart to
    //    the service manager (the owned mount was still detached above);
    //    the unsupervised CLI default restarts the watcher backend.
    if restart_suppressed() {
        tracing::info!("SHEAF_SUPERVISOR=systemd; leaving the restart to the service manager");
        return Ok(());
    }
    restart_watcher(root)?;
    Ok(())
}

/// Verifies the marker identifies the supervised daemon and this root,
/// with the inherited backing fd proving the backing inode when present.
/// Every refusal is logged explicitly: the watchdog never acts on an
/// unproven marker.
fn verify_owned_marker(
    marker: &FuseMarker,
    root: &Path,
    parent_pid: u32,
    expected_start: u64,
    backing_fd: Option<&OwnedFd>,
) -> bool {
    if let Some(fd) = backing_fd {
        match fd_inode(fd) {
            Ok(ino) if ino == marker.backing_ino => {}
            Ok(ino) => {
                tracing::warn!(
                    marker_ino = marker.backing_ino,
                    fd_ino = ino,
                    "inherited backing fd does not match the marker's backing inode; refusing to act"
                );
                return false;
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "inherited backing fd is not statable; refusing to act"
                );
                return false;
            }
        }
    }
    if marker.is_ours(root, parent_pid, expected_start) {
        return true;
    }
    tracing::warn!(
        marker_pid = marker.pid,
        marker_start = marker.start,
        supervised_pid = parent_pid,
        supervised_start = expected_start,
        "marker does not identify this daemon (pid/start/root/fstype) and root; refusing to act"
    );
    false
}

/// `true` when an external service manager owns restarts: the watchdog
/// still detaches its owned mount but never spawns a replacement (the
/// unit's `Restart=` policy governs). Explicit env only — no
/// `INVOCATION_ID` heuristics, no new config convention.
fn restart_suppressed() -> bool {
    std::env::var("SHEAF_SUPERVISOR").as_deref() == Ok("systemd")
}

fn restart_watcher(root: &Path) -> io::Result<()> {
    let exe = std::env::current_exe()?;
    Command::new(exe)
        .arg("run")
        .arg("--root")
        .arg(root)
        .arg("--backend")
        .arg("watcher")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    tracing::info!("watcher backend restarted");
    Ok(())
}

/// Blocks until `pid` exits, bound to the process's identity.
///
/// `expected_start` is the `/proc` start time captured before the watchdog
/// was spawned. The PID must still belong to that process at every check:
/// a mismatch (recycling) means the original is dead and the stranger is
/// never monitored. Prefers `pidfd` (wakes immediately on death); falls
/// back to `/proc` start-time polling where `pidfd_open` is unavailable.
pub fn wait_for_exit_identified(pid: u32, expected_start: u64) -> io::Result<()> {
    // Identity gate before anything else.
    match proc_start_time(pid)? {
        None => return Ok(()),
        Some(current) if current != expected_start => return Ok(()),
        Some(_) => {}
    }
    #[cfg(target_os = "linux")]
    {
        // SAFETY: libc::syscall with the pidfd_open syscall number (libc
        // exposes no wrapper); a failed call yields -1 and falls through to
        // the /proc poll.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) as libc::c_int };
        if fd >= 0 {
            // The pidfd names the process that held the PID at open time:
            // re-verify identity before waiting on it.
            match proc_start_time(pid)? {
                None => {
                    unsafe { libc::close(fd) };
                    return Ok(());
                }
                Some(current) if current != expected_start => {
                    unsafe { libc::close(fd) };
                    return Ok(());
                }
                Some(_) => {}
            }
            let mut pollfd = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            loop {
                let ready = unsafe { libc::poll(&mut pollfd, 1, -1) };
                if ready > 0 {
                    unsafe { libc::close(fd) };
                    return Ok(());
                }
                if ready < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    unsafe { libc::close(fd) };
                    return Err(err);
                }
            }
        }
        // pidfd unavailable: fall through to the /proc start-time poll.
    }
    wait_for_exit_proc_identified(pid, expected_start)
}

/// The `/proc` fallback, identity-bound: poll until the process is gone,
/// has exited (a zombie awaiting its reaper), or its PID was recycled — each
/// proves the original process dead. The expected start time is fixed, so a
/// recycled PID never counts as the original living.
pub fn wait_for_exit_proc_identified(pid: u32, expected_start: u64) -> io::Result<()> {
    loop {
        std::thread::sleep(Duration::from_millis(100));
        match proc_stat(pid)? {
            None => return Ok(()),
            Some(stat) if stat.start != expected_start || stat.exited => return Ok(()),
            Some(_) => {}
        }
    }
}

/// Blocks until `pid` exits (start-time snapshot form; kept for tests and
/// direct use). The identity-bound [`wait_for_exit_identified`] is the
/// supervision path.
pub fn wait_for_exit(pid: u32) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: as above — the pidfd_open syscall via libc::syscall.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) as libc::c_int };
        if fd >= 0 {
            let mut pollfd = libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            };
            loop {
                let ready = unsafe { libc::poll(&mut pollfd, 1, -1) };
                if ready > 0 {
                    unsafe { libc::close(fd) };
                    return Ok(());
                }
                if ready < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    unsafe { libc::close(fd) };
                    return Err(err);
                }
            }
        }
        // pidfd unavailable: fall through to the /proc start-time poll.
    }
    wait_for_exit_proc(pid)
}

/// The `/proc` fallback: poll until the process is gone, has exited (a
/// zombie awaiting its reaper), or its PID was recycled.
pub fn wait_for_exit_proc(pid: u32) -> io::Result<()> {
    let Some(first) = proc_stat(pid)? else {
        return Ok(()); // already gone
    };
    if first.exited {
        return Ok(());
    }
    loop {
        std::thread::sleep(Duration::from_millis(100));
        match proc_stat(pid)? {
            None => return Ok(()),
            Some(stat) if stat.start != first.start || stat.exited => return Ok(()),
            Some(_) => {}
        }
    }
}

/// The start time (field 22) of `/proc/<pid>/stat`, or `None` when the
/// process is gone. A zombie keeps its start time: identity is readable
/// until the process is reaped.
pub fn proc_start_time(pid: u32) -> io::Result<Option<u64>> {
    Ok(proc_stat(pid)?.map(|stat| stat.start))
}

/// The identity and liveness fields of `/proc/<pid>/stat`.
struct ProcStat {
    /// Start time (field 22), in clock ticks since boot.
    start: u64,
    /// State (field 3) is `Z` (zombie) or `X` (dead): the process exited.
    exited: bool,
}

/// Parses `/proc/<pid>/stat`; `None` when the process is gone. `comm` may
/// contain spaces and parentheses, so fields are split after the last `)`.
fn proc_stat(pid: u32) -> io::Result<Option<ProcStat>> {
    let stat = match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let malformed = || io::Error::new(io::ErrorKind::InvalidData, "malformed /proc stat");
    let (_, after_comm) = stat.rsplit_once(')').ok_or_else(malformed)?;
    // Fields after comm start at state (field 3); the start time is field 22.
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    let state = fields.first().ok_or_else(malformed)?;
    let start = fields
        .get(22 - 3)
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(malformed)?;
    Ok(Some(ProcStat {
        start,
        exited: matches!(*state, "Z" | "X"),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_start_time_reads_self() {
        let pid = std::process::id();
        assert!(proc_start_time(pid).unwrap().is_some());
    }

    #[test]
    fn proc_start_time_gone_pid_is_none() {
        // A PID that never existed is gone.
        assert_eq!(proc_start_time(u32::MAX - 1).unwrap(), None);
    }

    #[test]
    fn marker_round_trip_carries_ownership() {
        let root =
            std::env::temp_dir().join(format!("sheaf-watchdog-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join(".sheaf/run")).unwrap();
        let pid = std::process::id();
        let start = proc_start_time(pid).unwrap().unwrap();
        write_fuse_marker(&root, &FuseMarker::pending(&root, pid, start, 42)).unwrap();
        let marker = read_fuse_marker(&root).unwrap().expect("marker written");
        assert!(marker.is_ours(&root, pid, start));
        // A recycled PID with a different start never matches.
        assert!(!marker.is_ours(&root, pid, start + 1));
        assert!(!marker.is_ours(&root, pid + 1, start));
        assert!(!marker.is_ours(Path::new("/elsewhere"), pid, start));
        assert_eq!(marker.backing_ino, 42);
        assert_eq!(marker.mount_id, None);
        // The post-mount record updates the marker atomically.
        let mut mounted = marker.clone();
        mounted.mount_id = Some(9001);
        write_fuse_marker(&root, &mounted).unwrap();
        let reread = read_fuse_marker(&root).unwrap().expect("marker rewritten");
        assert_eq!(reread.mount_id, Some(9001));
        assert!(reread.is_ours(&root, pid, start));
        remove_fuse_marker(&root);
        assert!(read_fuse_marker(&root).unwrap().is_none());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn dirfd_marker_round_trip() {
        let root = std::env::temp_dir().join(format!(
            "sheaf-watchdog-dirfd-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        // SAFETY: libc::open with a valid path; the fd is transferred once.
        let path = std::ffi::CString::new(root.as_os_str().as_encoded_bytes()).unwrap();
        let fd = unsafe { libc::open(path.as_ptr(), libc::O_DIRECTORY | libc::O_CLOEXEC, 0) };
        assert!(fd >= 0, "root dirfd opens");
        // SAFETY: `fd` is a fresh, exclusively owned descriptor.
        let dirfd = unsafe { OwnedFd::from_raw_fd(fd) };
        let pid = std::process::id();
        let start = proc_start_time(pid).unwrap().unwrap();
        let mut marker = FuseMarker::pending(&root, pid, start, 7);
        write_fuse_marker_at(&dirfd, &marker).unwrap();
        assert_eq!(read_fuse_marker_at(&dirfd).unwrap(), Some(marker.clone()));
        marker.mount_id = Some(1234);
        write_fuse_marker_at(&dirfd, &marker).unwrap();
        assert_eq!(read_fuse_marker_at(&dirfd).unwrap(), Some(marker));
        // The same marker is visible by path once the dir resolves.
        assert_eq!(read_fuse_marker(&root).unwrap().map(|m| m.mount_id), Some(Some(1234)));
        drop(dirfd);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn run_lease_excludes_a_second_holder() {
        let root = std::env::temp_dir().join(format!(
            "sheaf-watchdog-lease-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join(".sheaf/run")).unwrap();
        // SAFETY: libc::open with a valid path; the fd is transferred once.
        let path = std::ffi::CString::new(root.as_os_str().as_encoded_bytes()).unwrap();
        let fd = unsafe { libc::open(path.as_ptr(), libc::O_DIRECTORY | libc::O_CLOEXEC, 0) };
        assert!(fd >= 0, "root dirfd opens");
        // SAFETY: `fd` is a fresh, exclusively owned descriptor.
        let dirfd = unsafe { OwnedFd::from_raw_fd(fd) };
        let lease = acquire_run_lease_at(&dirfd).unwrap().expect("first lease");
        // A second holder would be another daemon: refused (WouldBlock).
        assert!(acquire_run_lease_at(&dirfd).unwrap().is_none());
        drop(lease);
        // Released: acquirable again.
        assert!(acquire_run_lease_at(&dirfd).unwrap().is_some());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn unescape_handles_mountinfo_escapes() {
        assert_eq!(
            unescape_mount_path("/repo\\040dir/file"),
            Path::new("/repo dir/file")
        );
        assert_eq!(unescape_mount_path("/plain/path"), Path::new("/plain/path"));
        assert_eq!(
            unescape_mount_path("/back\\134slash"),
            Path::new("/back\\slash")
        );
    }
}