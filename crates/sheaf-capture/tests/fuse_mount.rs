//! Real FUSE integration tests for the Tier F backend.
//!
//! Isolated temp mountpoints, RAII cleanup (lazy unmount + holder kill on
//! drop). Environment availability is probed explicitly: when `/dev/fuse`,
//! `fusermount3`/`fusermount`, or mount permission is unavailable, every
//! test prints an explicit SKIP marker and returns — a skip is never
//! reported as a passed check.
//!
//! These tests mount for real and must run on a Linux host with FUSE
//! (the verification host); they never touch this development tree.

use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sheaf_capture::fuse::{
    EBUSY, FuseVfsBackend, MountHandle, busy_holders, busy_holders_best_effort, lazy_unmount,
};
use sheaf_capture::{CaptureEvent, CaptureOptions, CaptureSink};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

// Linux errno values (tests avoid a libc dev-dependency).
const EPERM: i32 = 1;
const EACCES: i32 = 13;
const ENODEV: i32 = 19;
const ENOSYS: i32 = 38;

/// Probe the FUSE environment; `Err(reason)` means "unavailable, skip".
fn fuse_env() -> Result<(), String> {
    if !Path::new("/dev/fuse").exists() {
        return Err("/dev/fuse not present (fuse module not loaded?)".to_string());
    }
    let mut fusermount_found = false;
    for bin in ["fusermount3", "fusermount"] {
        // Spawn probe only: -h exits nonzero but proves the binary exists.
        if Command::new(bin)
            .arg("-h")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .is_ok()
        {
            fusermount_found = true;
            break;
        }
    }
    if !fusermount_found {
        return Err("neither fusermount3 nor fusermount found on PATH".to_string());
    }
    Ok(())
}

/// True when a mount error means "environment cannot provide FUSE here"
/// (explicit skip) rather than a real defect (loud failure).
fn is_environment_error(e: &io::Error) -> bool {
    matches!(e.raw_os_error(), Some(EPERM) | Some(EACCES) | Some(ENODEV) | Some(ENOSYS))
}

/// Isolated mountpoint with RAII cleanup: kills the holder child, lazily
/// detaches any mount, and removes the directory.
struct MountFixture {
    path: PathBuf,
    holder: Option<Child>,
}

impl MountFixture {
    fn new(tag: &str) -> Self {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "sheaf-fuse-mount-{tag}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap_or_else(|e| panic!("fixture dir: {e}"));
        Self { path, holder: None }
    }

    fn sub(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    fn mounted(&self) -> bool {
        path_mounted(&self.path)
    }
}

impl Drop for MountFixture {
    fn drop(&mut self) {
        if let Some(mut child) = self.holder.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        // Idempotent lazy detach safety net, then clean the directory.
        let _ = lazy_unmount(&self.path);
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

struct LogSink {
    log: Arc<Mutex<Vec<CaptureEvent>>>,
}

impl CaptureSink for LogSink {
    fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
        self.log.lock().unwrap().push(event);
        Ok(())
    }
}

struct MountTest {
    fixture: MountFixture,
    log: Arc<Mutex<Vec<CaptureEvent>>>,
    handle: Option<MountHandle>,
}

impl MountTest {
    /// Build a fixture and mount over it. Environment unavailability is
    /// returned as `Err(reason)` for an explicit skip; every other failure
    /// panics (a real defect must not look like a skip).
    fn mount(tag: &str, force: bool) -> Result<Self, String> {
        if let Err(reason) = fuse_env() {
            return Err(reason);
        }
        let fixture = MountFixture::new(tag);
        std::fs::write(fixture.sub("a.txt"), b"hello").unwrap();
        std::fs::create_dir(fixture.sub("dir")).unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let options = test_options();
        let handle = match FuseVfsBackend::mount(
            fixture.path.clone(),
            options,
            Box::new(LogSink { log: log.clone() }),
            force,
        ) {
            Ok(h) => h,
            Err(e) if is_environment_error(&e) => {
                // Environment regressed between probe and mount: explicit
                // skip (fixture Drop cleans up).
                return Err(format!("mount unavailable: {e}"));
            }
            Err(e) => panic!("mount failed unexpectedly: {e}"),
        };
        Ok(Self {
            fixture,
            log,
            handle: Some(handle),
        })
    }

    /// Explicit unmount through the owned handle (the frozen lifecycle).
    fn unmount(&mut self, lazy: bool) -> io::Result<()> {
        match self.handle.take() {
            Some(h) => h.unmount(lazy),
            None => lazy_unmount(&self.fixture.path),
        }
    }

    fn events(&self) -> Vec<CaptureEvent> {
        self.log.lock().unwrap().clone()
    }
}

fn test_options() -> CaptureOptions {
    let mut options = CaptureOptions::default();
    options.settle_ms = 0;
    options.max_open_ms = 1000;
    options
}

fn skip(reason: &str) {
    eprintln!("fuse integration test SKIPPED (environment unavailable): {reason}");
}

fn path_mounted(path: &Path) -> bool {
    let Ok(info) = std::fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    info.lines().any(|line| {
        line.split_whitespace()
            .nth(4)
            .map(|mp| mp == path.to_string_lossy().as_ref())
            .unwrap_or(false)
    })
}

// ----------------------------------------------------------------------

#[test]
fn mount_roundtrip_and_surface() {
    let mut test = match MountTest::mount("roundtrip", false) {
        Err(reason) => {
            skip(&reason);
            return;
        }
        Ok(t) => t,
    };
    let root = test.fixture.path.clone();

    // Reads/writes/readdir through the visible path.
    assert_eq!(std::fs::read(root.join("a.txt")).unwrap(), b"hello");
    std::fs::write(root.join("a.txt"), b"v2").unwrap();
    assert_eq!(std::fs::read(root.join("a.txt")).unwrap(), b"v2");
    let names: Vec<String> = std::fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(names.contains(&"a.txt".to_string()));
    assert!(names.contains(&"dir".to_string()));

    // Exact errno propagation.
    let err = std::fs::read(root.join("missing.txt")).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);

    // Symlink handling.
    std::os::unix::fs::symlink("a.txt", root.join("link")).unwrap();
    assert_eq!(
        std::fs::read_link(root.join("link")).unwrap(),
        Path::new("a.txt")
    );

    // mkdir/rmdir/unlink/rename through the mount.
    std::fs::create_dir(root.join("dir2")).unwrap();
    std::fs::remove_dir(root.join("dir2")).unwrap();
    std::fs::rename(root.join("a.txt"), root.join("b.txt")).unwrap();
    std::fs::write(root.join("c.txt"), b"x").unwrap();
    std::fs::remove_file(root.join("c.txt")).unwrap();

    // Exec/mode preservation.
    let mut perms = std::fs::metadata(root.join("b.txt")).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(root.join("b.txt"), perms).unwrap();
    let mode = std::fs::metadata(root.join("b.txt")).unwrap().permissions().mode();
    assert_eq!(mode & 0o7777, 0o755);

    // Daemon materialisation: the test process IS the mounting daemon
    // (daemon_pid == its pid), so its writes through the visible path are
    // recognised materialisation (§4.7) and must NOT be re-captured —
    // otherwise one Store::commit through FUSE would wait on the sink
    // delivery gate held by a callback awaiting that same Store thread.
    // Write-through visibility is verified by the read-backs above and
    // the post-unmount backing check below.
    // The startup baseline (§4.1 import) legitimately emits one Upsert
    // per pre-mount file (a.txt "hello") — that is the initial reconcile,
    // not a materialisation re-capture. The assertion targets the
    // materialisation writes themselves: the post-mount image (b"v2",
    // also carried by the chmod capture) must never reappear.
    assert!(
        !test
            .events()
            .iter()
            .any(|e| matches!(
                e,
                CaptureEvent::Upsert { path, bytes, .. }
                    if (path == Path::new("a.txt") || path == Path::new("b.txt"))
                        && bytes.as_slice() == b"v2"
            )),
        "daemon materialisation must not be re-captured: {:?}",
        test.events()
    );

    // .git passes through safely but stays hard-ignored for capture.
    std::fs::create_dir(root.join(".git")).unwrap();
    std::fs::write(root.join(".git/config"), b"[core]\n").unwrap();
    assert_eq!(std::fs::read(root.join(".git/config")).unwrap(), b"[core]\n");
    assert!(
        !test
            .events()
            .iter()
            .any(|e| format!("{e:?}").contains(".git")),
        ".git emitted capture events"
    );

    // Eager unmount through the owned handle (no holders present).
    test.unmount(false).expect("eager unmount");
    assert!(!test.fixture.mounted());
    // Unmount delivered the whole outbox (request handlers only queue), so
    // the negative checks above are final only now.
    let events = test.events();
    assert!(
        !events.iter().any(|e| {
            format!("{e:?}").contains(".git")
                || matches!(
                    e,
                    CaptureEvent::Upsert { path, bytes, .. }
                        if (path == Path::new("a.txt") || path == Path::new("b.txt"))
                            && bytes.as_slice() == b"v2"
                )
        }),
        "materialisation or .git captured after the final delivery: {events:?}"
    );

    // After unmount the backing tree is visible again and the write-through
    // landed on the real files.
    assert_eq!(std::fs::read(root.join("b.txt")).unwrap(), b"v2");
    std::fs::write(root.join("after.txt"), b"ok").unwrap();
    assert_eq!(std::fs::read(root.join("after.txt")).unwrap(), b"ok");
}

#[test]
fn busy_holders_refuse_and_force_overrides() {
    if let Err(reason) = fuse_env() {
        skip(&reason);
        return;
    }
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "sheaf-fuse-mount-holders-{}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(path.join("sub")).unwrap();
    // Holder process with cwd inside the repo.
    let mut holder = Command::new("sleep")
        .arg("60")
        .current_dir(path.join("sub"))
        .spawn()
        .expect("spawn holder");

    // Wait for the holder to become visible to /proc scanning.
    let mut listed = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(holders) = busy_holders(&path) {
            if holders.iter().any(|(pid, _)| *pid == holder.id()) {
                listed = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let holders = busy_holders(&path).expect("busy_holders");
    assert!(listed, "holder with cwd under root not listed: {holders:?}");
    assert!(holders.iter().any(|(pid, _)| *pid == holder.id()));

    // Refusal without force: exact EBUSY.
    let err = FuseVfsBackend::mount(
        path.clone(),
        test_options(),
        Box::new(LogSink {
            log: Arc::new(Mutex::new(Vec::new())),
        }),
        false,
    )
    .expect_err("mount must refuse holders");
    assert_eq!(err.raw_os_error(), Some(EBUSY));

    // Force overrides.
    let handle = FuseVfsBackend::mount(
        path.clone(),
        test_options(),
        Box::new(LogSink {
            log: Arc::new(Mutex::new(Vec::new())),
        }),
        true,
    )
    .expect("forced mount");

    // The pre-mount holder's cwd is on the shadowed backing tree: it never
    // pins the mount. A process entering the tree THROUGH the mount does,
    // and an eager unmount refuses while it is present.
    let mut mount_holder = Command::new("sleep")
        .arg("60")
        .current_dir(path.join("sub"))
        .spawn()
        .expect("spawn mount holder");
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline
        && !busy_holders(&path)
            .map(|h| h.iter().any(|(pid, _)| *pid == mount_holder.id()))
            .unwrap_or(false)
    {
        std::thread::sleep(Duration::from_millis(50));
    }
    let holders = busy_holders(&path).expect("busy_holders while mounted");
    assert!(
        holders.iter().any(|(pid, _)| *pid == mount_holder.id()),
        "a cwd inside the mount is a holder: {holders:?}"
    );
    assert!(
        !holders.iter().any(|(pid, _)| *pid == holder.id()),
        "a cwd on the shadowed backing tree does not hold the mount: {holders:?}"
    );
    // Also exercise open-fd holder detection via `/proc/<pid>/fdinfo/<fd>`
    // (`mnt_id`) and bounded single-pass `busy_holders_best_effort`.
    std::fs::write(path.join("sub/open.bin"), b"held").unwrap();
    let mut fd_holder = Command::new("sh")
        .args(["-c", "exec 3< \"$1\"; sleep 60", "_", &path.join("sub/open.bin").to_string_lossy()])
        .spawn()
        .expect("spawn fd holder");
    let fd_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < fd_deadline
        && !busy_holders_best_effort(&path, Duration::from_secs(2))
            .ok()
            .flatten()
            .is_some_and(|h| h.iter().any(|(pid, desc)| *pid == fd_holder.id() && desc.contains("open.bin")))
    {
        std::thread::sleep(Duration::from_millis(50));
    }
    let best = busy_holders_best_effort(&path, Duration::from_secs(2))
        .expect("busy_holders_best_effort")
        .expect("scan within 2s budget");
    assert!(
        best.iter().any(|(pid, _)| *pid == mount_holder.id()),
        "best-effort scan must see mount cwd holder: {best:?}"
    );
    assert!(
        best.iter().any(|(pid, desc)| *pid == fd_holder.id() && desc.contains("open.bin")),
        "best-effort scan must see mount open-fd holder: {best:?}"
    );
    assert!(
        !best.iter().any(|(pid, _)| *pid == holder.id()),
        "best-effort scan must ignore shadowed backing holder: {best:?}"
    );
    assert_eq!(
        busy_holders_best_effort(&path, Duration::ZERO).expect("zero-budget scan"),
        None,
        "expired budget must return Ok(None) rather than stalling"
    );
    let err = handle.unmount(false).expect_err("unmount must refuse holders");
    assert_eq!(err.raw_os_error(), Some(EBUSY));

    // The supervisor path: stateless lazy detach works despite holders.
    assert!(lazy_unmount(&path).is_ok());

    for child in [&mut holder, &mut mount_holder, &mut fd_holder] {
        let _ = child.kill();
        let _ = child.wait();
    }
    let _ = std::fs::remove_dir_all(&path);
}

#[test]
fn lazy_unmount_is_idempotent_and_safe() {
    if let Err(reason) = fuse_env() {
        skip(&reason);
        return;
    }
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "sheaf-fuse-mount-lazy-{}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();

    // Never-mounted path: Ok, nothing to do.
    assert!(lazy_unmount(&path).is_ok());

    // Mount, then lazy-detach through the handle.
    let handle = FuseVfsBackend::mount(
        path.clone(),
        test_options(),
        Box::new(LogSink {
            log: Arc::new(Mutex::new(Vec::new())),
        }),
        true,
    )
    .expect("mount");
    assert!(handle.unmount(true).is_ok());
    assert!(!path_mounted(&path));

    // Repeated lazy detach stays Ok (the supervisor may call it more than
    // once, e.g. after a restart race).
    assert!(lazy_unmount(&path).is_ok());
    let _ = std::fs::remove_dir_all(&path);
}

#[test]
fn mount_refuses_double_mount() {
    if let Err(reason) = fuse_env() {
        skip(&reason);
        return;
    }
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "sheaf-fuse-mount-double-{}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();
    let handle = FuseVfsBackend::mount(
        path.clone(),
        test_options(),
        Box::new(LogSink {
            log: Arc::new(Mutex::new(Vec::new())),
        }),
        true,
    )
    .expect("first mount");

    // Stacking a second sheaf mount on the same root is refused even with
    // force (force overrides holders, never this).
    let err = FuseVfsBackend::mount(
        path.clone(),
        test_options(),
        Box::new(LogSink {
            log: Arc::new(Mutex::new(Vec::new())),
        }),
        true,
    )
    .expect_err("double mount must be refused");
    assert_eq!(err.raw_os_error(), Some(EBUSY));

    assert!(handle.unmount(true).is_ok());
    let _ = std::fs::remove_dir_all(&path);
}

#[test]
fn rename2_exchange_and_noreplace_work_through_fuse_mount() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    fn call_renameat2(from: &Path, to: &Path, flags: u32) -> io::Result<()> {
        let from_c = CString::new(from.as_os_str().as_bytes()).unwrap();
        let to_c = CString::new(to.as_os_str().as_bytes()).unwrap();
        let rc = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                from_c.as_ptr(),
                libc::AT_FDCWD,
                to_c.as_ptr(),
                flags,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    let mut test = match MountTest::mount("rename2", false) {
        Err(reason) => {
            skip(&reason);
            return;
        }
        Ok(t) => t,
    };
    let root = test.fixture.path.clone();

    let src = root.join("src.txt");
    let dst = root.join("dst.txt");
    std::fs::write(&src, b"source-bytes").unwrap();
    std::fs::write(&dst, b"dest-bytes").unwrap();

    // Unsupported flag combinations must return EINVAL without poisoning
    // subsequent RENAME_EXCHANGE / RENAME_NOREPLACE calls on the mount.
    let err = call_renameat2(&src, &dst, libc::RENAME_EXCHANGE | libc::RENAME_NOREPLACE)
        .expect_err("mutually exclusive flags must fail");
    assert_eq!(err.raw_os_error(), Some(libc::EINVAL));

    // RENAME_NOREPLACE onto an existing target returns EEXIST without touching either file.
    let err = call_renameat2(&src, &dst, libc::RENAME_NOREPLACE)
        .expect_err("RENAME_NOREPLACE onto existing dst must fail");
    assert_eq!(err.raw_os_error(), Some(libc::EEXIST));
    assert_eq!(std::fs::read(&src).unwrap(), b"source-bytes");
    assert_eq!(std::fs::read(&dst).unwrap(), b"dest-bytes");

    // RENAME_EXCHANGE atomically swaps both entries.
    call_renameat2(&src, &dst, libc::RENAME_EXCHANGE).expect("RENAME_EXCHANGE succeeds");
    assert_eq!(std::fs::read(&src).unwrap(), b"dest-bytes");
    assert_eq!(std::fs::read(&dst).unwrap(), b"source-bytes");

    // RENAME_NOREPLACE onto a fresh path moves cleanly.
    let fresh = root.join("fresh.txt");
    call_renameat2(&src, &fresh, libc::RENAME_NOREPLACE).expect("RENAME_NOREPLACE to fresh path");
    assert!(!src.exists());
    assert_eq!(std::fs::read(&fresh).unwrap(), b"dest-bytes");

    test.unmount(false).expect("eager unmount");
    assert_eq!(std::fs::read(root.join("dst.txt")).unwrap(), b"source-bytes");
    assert_eq!(std::fs::read(root.join("fresh.txt")).unwrap(), b"dest-bytes");
}

#[test]
fn parent_dir_rename_and_hardlink_primary_unlink_keep_inodes_accessible() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;

    let mut test = match MountTest::mount("dir-rename-hardlink", false) {
        Err(reason) => {
            skip(&reason);
            return;
        }
        Ok(t) => t,
    };
    let root = test.fixture.path.clone();

    // Case 1 (Issue #10): Rename parent directory, then read, write, and
    // hard-link children (including nested grandchildren).
    let d1w = root.join("c1-working");
    let d1f = root.join("c1-final");
    let d2w = root.join("c1-dest");
    std::fs::create_dir_all(d1w.join("sub")).unwrap();
    std::fs::create_dir_all(&d2w).unwrap();
    let p1w = d1w.join("child.txt");
    let nested_w = d1w.join("sub/deep.txt");
    std::fs::write(&p1w, b"hello").unwrap();
    std::fs::write(&nested_w, b"deep-v1").unwrap();
    let ino_before = std::fs::metadata(&p1w).unwrap().ino();

    std::fs::rename(&d1w, &d1f).unwrap();
    let p1f = d1f.join("child.txt");
    let nested_f = d1f.join("sub/deep.txt");
    assert_eq!(std::fs::metadata(&p1f).unwrap().ino(), ino_before);
    assert_eq!(std::fs::read(&p1f).unwrap(), b"hello");
    std::fs::write(&p1f, b"new").unwrap();
    assert_eq!(std::fs::read(&p1f).unwrap(), b"new");
    assert_eq!(std::fs::read(&nested_f).unwrap(), b"deep-v1");
    std::fs::write(&nested_f, b"deep-v2").unwrap();
    assert_eq!(std::fs::read(&nested_f).unwrap(), b"deep-v2");
    let linked = d2w.join("child.txt");
    std::fs::hard_link(&p1f, &linked).expect("hard_link after parent dir rename");
    assert_eq!(std::fs::read(&linked).unwrap(), b"new");

    // Case 2a (Issue #10): Hard-link a -> b, unlink original primary a,
    // then stat/read/write/link surviving b.
    let c2a = root.join("c2a");
    let c2b = root.join("c2b");
    std::fs::create_dir_all(&c2a).unwrap();
    std::fs::create_dir_all(&c2b).unwrap();
    let fa = c2a.join("f.txt");
    let fb = c2b.join("f.txt");
    std::fs::write(&fa, b"v1").unwrap();
    std::fs::hard_link(&fa, &fb).unwrap();
    assert_eq!(
        std::fs::metadata(&fa).unwrap().ino(),
        std::fs::metadata(&fb).unwrap().ino()
    );
    std::fs::remove_file(&fa).unwrap();
    assert_eq!(std::fs::metadata(&fb).unwrap().nlink(), 1);
    assert_eq!(std::fs::read(&fb).unwrap(), b"v1");
    std::fs::write(&fb, b"v2").unwrap();
    assert_eq!(std::fs::read(&fb).unwrap(), b"v2");

    // Case 2b: Overwrite-rename onto primary hard link must also preserve
    // the surviving alias.
    let fc = c2a.join("c.txt");
    let fd = c2b.join("c.txt");
    let tmp = c2a.join("tmp.txt");
    std::fs::write(&fc, b"orig").unwrap();
    std::fs::hard_link(&fc, &fd).unwrap();
    std::fs::write(&tmp, b"replacement").unwrap();
    std::fs::rename(&tmp, &fc).unwrap();
    assert_eq!(std::fs::read(&fc).unwrap(), b"replacement");
    assert_eq!(std::fs::read(&fd).unwrap(), b"orig");
    std::fs::write(&fd, b"orig-v2").unwrap();
    assert_eq!(std::fs::read(&fd).unwrap(), b"orig-v2");

    // Case 3: Combined rustc incremental compilation sequence (rename session
    // dir -> hard-link into new -working dir -> unlink old session dir link
    // -> rewrite artifact in -working dir).
    let s1w = root.join("s-1-working");
    let s1f = root.join("s-1-final");
    let s2w = root.join("s-2-working");
    std::fs::create_dir_all(&s1w).unwrap();
    std::fs::write(s1w.join("cgu.pre-lto.bc"), b"bc-v1").unwrap();
    std::fs::rename(&s1w, &s1f).unwrap();
    std::fs::create_dir_all(&s2w).unwrap();
    std::fs::hard_link(s1f.join("cgu.pre-lto.bc"), s2w.join("cgu.pre-lto.bc")).unwrap();
    std::fs::remove_file(s1f.join("cgu.pre-lto.bc")).unwrap();
    std::fs::write(s2w.join("cgu.pre-lto.bc"), b"bc-v2").unwrap();
    assert_eq!(std::fs::read(s2w.join("cgu.pre-lto.bc")).unwrap(), b"bc-v2");

    // Case 4: RENAME_EXCHANGE swapping two directories rewrites both subtrees.
    let ex_a = root.join("ex-a");
    let ex_b = root.join("ex-b");
    std::fs::create_dir_all(&ex_a).unwrap();
    std::fs::create_dir_all(&ex_b).unwrap();
    std::fs::write(ex_a.join("item.txt"), b"from-a").unwrap();
    std::fs::write(ex_b.join("item.txt"), b"from-b").unwrap();
    let ex_a_c = CString::new(ex_a.as_os_str().as_bytes()).unwrap();
    let ex_b_c = CString::new(ex_b.as_os_str().as_bytes()).unwrap();
    let rc = unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            ex_a_c.as_ptr(),
            libc::AT_FDCWD,
            ex_b_c.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    assert_eq!(rc, 0, "RENAME_EXCHANGE of dirs failed: {}", io::Error::last_os_error());
    assert_eq!(std::fs::read(ex_a.join("item.txt")).unwrap(), b"from-b");
    assert_eq!(std::fs::read(ex_b.join("item.txt")).unwrap(), b"from-a");
    std::fs::write(ex_a.join("item.txt"), b"from-b-v2").unwrap();
    std::fs::write(ex_b.join("item.txt"), b"from-a-v2").unwrap();
    assert_eq!(std::fs::read(ex_a.join("item.txt")).unwrap(), b"from-b-v2");
    assert_eq!(std::fs::read(ex_b.join("item.txt")).unwrap(), b"from-a-v2");

    test.unmount(false).expect("eager unmount");
    assert_eq!(std::fs::read(root.join("c1-final/child.txt")).unwrap(), b"new");
    assert_eq!(std::fs::read(root.join("c2b/f.txt")).unwrap(), b"v2");
    assert_eq!(std::fs::read(root.join("s-2-working/cgu.pre-lto.bc")).unwrap(), b"bc-v2");
}

/// Regression test for Issue #15: concurrent mkdir/open/listdir/rename/rmtree
/// across disjoint directories while background unlocked reconciliation runs
/// must never produce spurious ENOENT or wedge directories.
#[test]
fn concurrent_mkdir_open_rename_rmtree_survives_background_reconcile() {
    if let Err(reason) = fuse_env() {
        skip(&reason);
        return;
    }
    let mut test = match MountTest::mount("reconcile-race", false) {
        Ok(t) => t,
        Err(reason) => {
            skip(&reason);
            return;
        }
    };
    let root = test.fixture.path.clone();
    let base = root.join("work");
    std::fs::create_dir_all(&base).unwrap();

    // Seed some pre-existing dirs/files so the unlocked reconcile walk has
    // non-trivial work to do while workers mutate concurrently.
    for i in 0..20 {
        let seed = base.join(format!("seed-{i}"));
        std::fs::create_dir_all(&seed).unwrap();
        for j in 0..5 {
            std::fs::write(seed.join(format!("f{j}")), b"seed").unwrap();
        }
    }

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    // Spawn 12 disjoint creator threads (Reproducer A + B).
    let mut workers = Vec::new();
    for tid in 0..12usize {
        let base = base.clone();
        let stop = stop.clone();
        let errors = errors.clone();
        workers.push(std::thread::spawn(move || {
            for i in 0..60usize {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                let d = base.join(format!("c-{tid}-{i}"));
                let step = |label: &str, err: io::Error| {
                    errors
                        .lock()
                        .unwrap()
                        .push(format!("tid={tid} i={i} step={label} dir={}: {err}", d.display()));
                    stop.store(true, Ordering::Relaxed);
                };
                if let Err(e) = std::fs::create_dir(&d) {
                    step("mkdir_d", e);
                    return;
                }
                if let Err(e) = std::fs::write(d.join("a.lock"), b"") {
                    step("open_lock", e);
                    return;
                }
                let sub = d.join("working");
                if let Err(e) = std::fs::create_dir(&sub) {
                    step("mkdir_sub", e);
                    return;
                }
                if let Err(e) = std::fs::read_dir(&d).and_then(|rd| {
                    for entry in rd {
                        entry?;
                    }
                    Ok(())
                }) {
                    step("listdir_d", e);
                    return;
                }
                if let Err(e) = std::fs::write(sub.join("dep.bin"), b"data") {
                    step("write_dep", e);
                    return;
                }
                let fin = d.join("final");
                if let Err(e) = std::fs::rename(&sub, &fin) {
                    step("rename_sub", e);
                    return;
                }
                if let Err(e) = std::fs::read_dir(&fin).and_then(|rd| {
                    for entry in rd {
                        entry?;
                    }
                    Ok(())
                }) {
                    step("listdir_fin", e);
                    return;
                }
            }
        }));
    }

    // Spawn 4 sibling deleter threads.
    for tid in 0..4usize {
        let base = base.clone();
        let stop = stop.clone();
        let errors = errors.clone();
        workers.push(std::thread::spawn(move || {
            for i in 0..40usize {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                let d = base.join(format!("del-{tid}-{i}"));
                if let Err(e) = std::fs::create_dir(&d) {
                    errors
                        .lock()
                        .unwrap()
                        .push(format!("del-{tid} i={i} mkdir: {e}"));
                    stop.store(true, Ordering::Relaxed);
                    return;
                }
                for j in 0..3 {
                    if let Err(e) = std::fs::write(d.join(format!("f{j}")), b"x") {
                        errors
                            .lock()
                            .unwrap()
                            .push(format!("del-{tid} i={i} write: {e}"));
                        stop.store(true, Ordering::Relaxed);
                        return;
                    }
                }
                if let Err(e) = std::fs::remove_dir_all(&d) {
                    errors
                        .lock()
                        .unwrap()
                        .push(format!("del-{tid} i={i} rmtree: {e}"));
                    stop.store(true, Ordering::Relaxed);
                    return;
                }
            }
        }));
    }

    // Drive background reconciliation repeatedly while workers run.
    let mut rec_runs = 0usize;
    while !stop.load(Ordering::Relaxed) && workers.iter().any(|w| !w.is_finished()) {
        if let Some(handle) = test.handle.as_ref() {
            let _ = handle.reconcile_now();
            rec_runs += 1;
        }
        std::thread::sleep(Duration::from_millis(2));
    }

    for w in workers {
        w.join().unwrap();
    }
    let errs = errors.lock().unwrap().clone();
    assert!(
        errs.is_empty(),
        "concurrent FUSE ops failed during {rec_runs} reconcile passes: {errs:?}"
    );
    // Clean removal of the entire work tree must also succeed (no wedged dirs).
    std::fs::remove_dir_all(&base).expect("remove_dir_all after concurrent workload");

    test.unmount(false).expect("eager unmount");
}