//! Supervision end-to-end tests on REAL daemons and REAL FUSE mounts:
//!
//! * an actual daemon crash (`kill -9`) detaches the owned mount within the
//!   1 s budget and the watcher fallback comes up healthy;
//! * `SHEAF_SUPERVISOR=systemd` (the provided unit's env) detaches within
//!   the same budget but never spawns a competing restart — the service
//!   manager owns restarts;
//! * ordinary repeated `up`/`down` does not accumulate live watchdog
//!   helpers (the daemon owns the child handle and stops/reaps it).
//!
//! No fake sleeping PIDs stand in for the daemon here: every test drives
//! the real `sheafd` binary through the real mount lifecycle. These tests
//! need a working FUSE mount on the verification host; they are written to
//! run unconditionally (the daemon_e2e convention).

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sheaf_protocol::{Request, Response, call};
use sheaf_store::fs::RealFs;
use sheaf_store::store::Store;
use tempfile::TempDir;

use sheafd::watchdog::{self, SHEAF_FSTYPE};

/// Generous deadline for daemon-driven state to settle.
const SETTLE: Duration = Duration::from_secs(20);
/// The design §4.2 Phase 2 detach budget after daemon death.
const DETACH_BUDGET: Duration = Duration::from_secs(1);

struct DaemonGuard(Child);

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn init_store(root: &Path) {
    Store::init(Arc::new(RealFs), root).expect("store init");
}

fn spawn_daemon(root: &Path, backend: &str, supervisor: Option<&str>) -> DaemonGuard {
    let mut command = Command::new(env!("CARGO_BIN_EXE_sheafd"));
    command
        .arg("run")
        .arg("--root")
        .arg(root)
        .arg("--backend")
        .arg(backend)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(supervisor) = supervisor {
        command.env("SHEAF_SUPERVISOR", supervisor);
    }
    DaemonGuard(
        command
            .spawn()
            .expect("spawn sheafd"),
    )
}

fn try_call(root: &Path, method: &str, params: Value) -> Option<Value> {
    let response = call(root, &Request::new(1, method, params)).ok()?;
    if response.error.is_some() {
        return None;
    }
    response.result
}

fn call_ok(root: &Path, method: &str, params: Value) -> Value {
    match call(root, &Request::new(1, method, params)) {
        Ok(Response {
            error: None,
            result: Some(result),
            ..
        }) => result,
        Ok(Response { error, .. }) => panic!("{method} failed: {error:?}"),
        Err(err) => panic!("{method} transport failed: {err}"),
    }
}

fn daemon_ready(root: &Path) -> bool {
    matches!(
        call(root, &Request::new(1, "status", json!({}))),
        Ok(Response {
            error: None, ..
        })
    )
}

fn wait_daemon(root: &Path) {
    wait_until(|| daemon_ready(root), SETTLE, "daemon readiness");
}

fn wait_until<F: FnMut() -> bool>(mut condition: F, timeout: Duration, what: &str) {
    let deadline = Instant::now() + timeout;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn mounted(root: &Path) -> bool {
    matches!(
        watchdog::mountinfo_fstype(root),
        Ok(Some(fstype)) if fstype == SHEAF_FSTYPE
    )
}

fn wait_mounted(root: &Path) {
    wait_until(|| mounted(root), SETTLE, "fuse mount establishment");
}

/// The sheaf mount must be gone within `budget` (the crash-detach deadline).
fn wait_detached_within(root: &Path, budget: Duration, what: &str) {
    let deadline = Instant::now() + budget;
    while mounted(root) {
        assert!(
            Instant::now() < deadline,
            "timed out: {what} (the mount was not detached within {budget:?})"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn status_backend(root: &Path) -> Option<String> {
    try_call(root, "status", json!({}))
        .and_then(|status| status["backend"].as_str().map(str::to_owned))
}

fn wait_watcher_restored(root: &Path) {
    wait_until(
        || status_backend(root).as_deref() == Some("watcher"),
        SETTLE,
        "watcher backend restore",
    );
}

fn shutdown_daemon(root: &Path) {
    let _ = call_ok(root, "shutdown", json!({}));
    wait_until(|| !daemon_ready(root), SETTLE, "daemon shutdown");
}

/// Every `/proc` cmdline (NUL-separated fields joined with spaces).
fn proc_cmdlines() -> Vec<String> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return out;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if name.parse::<u32>().is_err() {
            continue;
        }
        if let Ok(cmdline) = std::fs::read_to_string(entry.path().join("cmdline")) {
            out.push(cmdline.replace('\0', " "));
        }
    }
    out
}

/// Live watchdog helper processes for this root (the daemon owns exactly
/// one while mounted; ordinary down/shutdown stops and reaps it).
fn watchdog_helpers(root: &Path) -> usize {
    let root_str = root.display().to_string();
    proc_cmdlines()
        .into_iter()
        .filter(|cmdline| cmdline.contains("watchdog") && cmdline.contains(&root_str))
        .count()
}

/// `sheafd run` daemons for this root — the fallback restart signature.
fn run_daemons(root: &Path) -> usize {
    let root_str = root.display().to_string();
    proc_cmdlines()
        .into_iter()
        .filter(|cmdline| {
            cmdline.contains("sheafd") && cmdline.contains(" run ") && cmdline.contains(&root_str)
        })
        .count()
}

#[test]
fn daemon_crash_detaches_mount_and_restarts_the_watcher_fallback() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    init_store(&root);
    let mut daemon = spawn_daemon(&root, "fuse", None);
    wait_mounted(&root);
    assert!(
        watchdog::read_fuse_marker(&root).unwrap().is_some(),
        "the owned marker is armed"
    );
    // The actual daemon crash: SIGKILL (no drops run; the independent
    // watchdog owns the recovery).
    daemon.0.kill().expect("kill -9 the daemon");
    // Detach within the 1 s budget (design §4.2 Phase 2).
    wait_detached_within(&root, DETACH_BUDGET, "daemon crash detach");
    wait_until(
        || watchdog::read_fuse_marker(&root).unwrap().is_none(),
        SETTLE,
        "owned marker removal after detach",
    );
    // The watcher fallback is healthy: a daemon serves the store again.
    wait_daemon(&root);
    assert_eq!(
        status_backend(&root).as_deref(),
        Some("watcher"),
        "the fallback runs the watcher backend"
    );
    shutdown_daemon(&root);
    drop(daemon);
}

#[test]
fn supervised_crash_detaches_without_a_competing_restart() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    init_store(&root);
    // The provided unit sets SHEAF_SUPERVISOR=systemd on the daemon; the
    // watchdog inherits it and must detach but never spawn a replacement
    // (the unit's Restart= policy owns restarts there).
    let mut daemon = spawn_daemon(&root, "fuse", Some("systemd"));
    wait_mounted(&root);
    daemon.0.kill().expect("kill -9 the daemon");
    wait_detached_within(&root, DETACH_BUDGET, "supervised crash detach");
    wait_until(
        || watchdog::read_fuse_marker(&root).unwrap().is_none(),
        SETTLE,
        "owned marker removal after supervised detach",
    );
    // Grace beyond any spawn the unsupervised path would have made: no
    // competing `sheafd run` for this root.
    thread::sleep(Duration::from_millis(1500));
    assert_eq!(
        run_daemons(&root),
        0,
        "SHEAF_SUPERVISOR=systemd suppresses the watchdog restart"
    );
    drop(daemon);
}

#[test]
fn repeated_up_down_does_not_accumulate_watchdog_helpers() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    init_store(&root);
    let daemon = spawn_daemon(&root, "watcher", None);
    wait_daemon(&root);
    for cycle in 0..3 {
        // up: arms the pending marker + the independent watchdog BEFORE the
        // mount, then mounts.
        let up = call_ok(&root, "up", json!({"force": false}));
        assert_eq!(up["mounted"], json!(true), "cycle {cycle}: up mounted");
        assert!(
            up["watchdog_pid"].as_u64().unwrap_or(0) > 0,
            "cycle {cycle}: the watchdog pid is reported"
        );
        wait_mounted(&root);
        assert_eq!(
            watchdog_helpers(&root),
            1,
            "cycle {cycle}: exactly one live watchdog"
        );
        // down: the ordinary down path stops and reaps the owned child.
        call_ok(&root, "down", json!({"lazy": true}));
        wait_watcher_restored(&root);
        assert!(!mounted(&root), "cycle {cycle}: the mount is detached");
        assert_eq!(
            watchdog_helpers(&root),
            0,
            "cycle {cycle}: the owned watchdog was stopped and reaped"
        );
    }
    shutdown_daemon(&root);
    drop(daemon);
}

#[test]
fn eager_down_and_shutdown_never_strand_the_mount() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    init_store(&root);
    let mut daemon = spawn_daemon(&root, "watcher", None);
    wait_daemon(&root);

    // The daemon's and watchdog's retained backing dirfds reference the
    // shadowed tree, not the mount: an eager down after writes through the
    // mount must succeed (no self-inflicted EBUSY).
    call_ok(&root, "up", json!({"force": false}));
    wait_mounted(&root);
    std::fs::write(root.join("through-mount.txt"), "one\n").unwrap();
    let down = call_ok(&root, "down", json!({"lazy": false}));
    assert_eq!(down["unmounted"], json!(true), "eager down: {down}");
    wait_watcher_restored(&root);
    assert!(!mounted(&root));

    // Shutdown right after writes through a live mount: the queued
    // deliveries commit and the daemon exits with the mount detached.
    call_ok(&root, "up", json!({"force": false}));
    wait_mounted(&root);
    for i in 0..5 {
        std::fs::write(root.join(format!("queued-{i}.txt")), format!("{i}\n")).unwrap();
    }
    shutdown_daemon(&root);
    let status = daemon.0.wait().expect("daemon exits");
    assert!(status.success(), "clean shutdown: {status}");
    assert!(!mounted(&root), "shutdown must not strand the mount");
    assert_eq!(watchdog_helpers(&root), 0, "the owned watchdog is reaped");
    // Every write through the mount was committed before exit.
    let store = Store::open_read_only(Arc::new(RealFs), &root).expect("read-only open");
    let paths = store.timeline().path_state(0).expect("path state");
    for name in ["through-mount.txt", "queued-0.txt", "queued-4.txt"] {
        let rel = sheaf_core::dirop::RelPath::new(name).unwrap();
        assert!(paths.owner(&rel).is_some(), "{name} must be captured");
    }
}

#[test]
fn fuse_reconcile_and_concurrent_mutations_keep_mount_alive() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::create_dir_all(root.join("api")).unwrap();
    std::fs::write(root.join("api/surface.py"), "def surface():\n    return 1\n").unwrap();
    std::fs::write(
        root.join("api/test_surface.py"),
        "def test_surface():\n    assert True\n",
    )
    .unwrap();
    init_store(&root);
    let mut daemon = spawn_daemon(&root, "watcher", None);
    wait_daemon(&root);

    let up = call_ok(&root, "up", json!({"force": false}));
    assert_eq!(up["mounted"], json!(true), "up mounted: {up}");
    let watchdog_pid = up["watchdog_pid"].as_u64().expect("watchdog_pid");
    wait_mounted(&root);

    // Watchdog should detach its cwd from the mounted root so it never adds a
    // spurious cwd holder entry alongside its intentional backing dirfd.
    if let Ok(cwd) = std::fs::read_link(format!("/proc/{watchdog_pid}/cwd")) {
        assert_eq!(cwd, Path::new("/"), "watchdog cwd should be /");
    }

    // Issue concurrent chapter, view spawn (both hit mutation_barrier ->
    // reconcile_fuse_backing), and file reads under the active FUSE mount.
    let (chapter_res, view_res, read_a, read_b) = thread::scope(|scope| {
        let r1 = root.clone();
        let t_chapter = scope.spawn(move || {
            call_ok(&r1, "chapter", json!({"label": "start-v5-development"}))
        });
        let r2 = root.clone();
        let t_view = scope.spawn(move || {
            call_ok(
                &r2,
                "view",
                json!({
                    "action": "spawn",
                    "name": "uow-00-workspace",
                    "no_git_worktree": true
                }),
            )
        });
        let r3 = root.clone();
        let t_read_a = scope.spawn(move || std::fs::read_to_string(r3.join("api/surface.py")));
        let r4 = root.clone();
        let t_read_b =
            scope.spawn(move || std::fs::read_to_string(r4.join("api/test_surface.py")));
        (
            t_chapter.join().expect("chapter thread"),
            t_view.join().expect("view spawn thread"),
            t_read_a.join().expect("read surface thread"),
            t_read_b.join().expect("read test_surface thread"),
        )
    });

    assert_eq!(
        chapter_res["chapter"]["label"],
        json!("start-v5-development"),
        "chapter result: {chapter_res}"
    );
    assert_eq!(
        view_res["view"]["name"],
        json!("uow-00-workspace"),
        "view spawn result: {view_res}"
    );
    assert_eq!(read_a.expect("read surface.py"), "def surface():\n    return 1\n");
    assert_eq!(
        read_b.expect("read test_surface.py"),
        "def test_surface():\n    assert True\n"
    );

    // The FUSE mount must remain mounted and healthy (never dropped or wedged
    // in mounted: false, unmounting: true).
    assert!(mounted(&root), "FUSE mount must still be active");
    let status = call_ok(&root, "status", json!({}));
    assert_eq!(status["backend"], json!("fuse"), "status: {status}");
    assert_eq!(status["mount"]["mounted"], json!(true), "status: {status}");
    assert_eq!(
        status["mount"]["unmounting"],
        json!(false),
        "status: {status}"
    );

    // Explicit reconcile + write + second chapter must continue working cleanly.
    let reconcile = call_ok(&root, "reconcile", json!({}));
    assert_eq!(reconcile["backend"], json!("fuse"), "reconcile: {reconcile}");
    std::fs::write(root.join("api/surface.py"), "def surface():\n    return 2\n").unwrap();
    let chapter2 = call_ok(&root, "chapter", json!({"label": "after-edit"}));
    assert_eq!(
        chapter2["chapter"]["label"],
        json!("after-edit"),
        "second chapter: {chapter2}"
    );
    assert!(mounted(&root), "FUSE mount still active after second barrier");

    call_ok(
        &root,
        "view",
        json!({"action": "drop", "name": "uow-00-workspace"}),
    );
    let down = call_ok(&root, "down", json!({"lazy": false}));
    assert_eq!(down["unmounted"], json!(true), "down: {down}");
    wait_watcher_restored(&root);
    assert!(!mounted(&root));
    shutdown_daemon(&root);
    let exit = daemon.0.wait().expect("daemon exits");
    assert!(exit.success(), "clean shutdown: {exit}");
}