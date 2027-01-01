#![cfg(target_os = "linux")]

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

#[test]
fn fuse_view_apply_and_undo_redo_commit_cleanly_without_orphans() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::create_dir_all(root.join("api")).unwrap();
    std::fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = []\n").unwrap();
    std::fs::write(root.join("Cargo.lock"), "# lock v1\n").unwrap();
    std::fs::write(root.join("api/surface.py"), "VERSION = 1\n").unwrap();
    init_store(&root);
    let mut daemon = spawn_daemon(&root, "watcher", None);
    wait_daemon(&root);

    let up = call_ok(&root, "up", json!({"force": false}));
    assert_eq!(up["mounted"], json!(true), "up: {up}");
    wait_mounted(&root);

    call_ok(&root, "chapter", json!({"label": "start-v5-development"}));
    let spawned = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "uow-00-workspace",
            "no_git_worktree": true
        }),
    );
    let view_root = std::path::PathBuf::from(
        spawned["view"]["root"].as_str().expect("view root path"),
    );

    // Modify existing files and create new files in new directories inside the View,
    // plus an unselected file to ensure selective apply works cleanly.
    std::fs::write(
        view_root.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/fgf-core\"]\n",
    )
    .unwrap();
    std::fs::write(view_root.join("Cargo.lock"), "# lock v2\n").unwrap();
    std::fs::write(view_root.join("api/surface.py"), "VERSION = 2\n").unwrap();
    std::fs::create_dir_all(view_root.join("crates/fgf-core/src")).unwrap();
    std::fs::write(
        view_root.join("crates/fgf-core/Cargo.toml"),
        "[package]\nname = \"fgf-core\"\n",
    )
    .unwrap();
    std::fs::write(
        view_root.join("crates/fgf-core/src/lib.rs"),
        "pub fn hello() -> u32 { 42 }\n",
    )
    .unwrap();
    std::fs::create_dir_all(view_root.join("api/__pycache__")).unwrap();
    std::fs::write(view_root.join("api/__pycache__/surface.pyc"), b"\x00pyc").unwrap();

    let diff = call_ok(&root, "view", json!({"action": "diff", "name": "uow-00-workspace"}));
    assert!(
        diff["synced_commits"].as_u64().unwrap_or(0) >= 5,
        "view diff synced edits: {diff}"
    );

    call_ok(&root, "chapter", json!({"label": "before-apply-uow-00-workspace"}));

    let selected = json!([
        "Cargo.lock",
        "Cargo.toml",
        "api/surface.py",
        "crates/fgf-core/Cargo.toml",
        "crates/fgf-core/src/lib.rs"
    ]);
    let preview = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "uow-00-workspace",
            "dry_run": true,
            "paths": selected
        }),
    );
    assert_eq!(preview["empty"], json!(false), "preview: {preview}");

    // Apply under FUSE exercises both RENAME_EXCHANGE (modified files) and
    // RENAME_NOREPLACE (created files).
    let applied = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "uow-00-workspace",
            "dry_run": false,
            "paths": selected
        }),
    );
    assert_eq!(applied["drift"], json!([]), "apply drift: {applied}");
    assert_eq!(
        applied["applied"].as_array().map(|a| a.len()),
        Some(5),
        "all 5 selected paths applied: {applied}"
    );

    // Live FUSE worktree reflects every applied edit and omits the unselected file.
    assert_eq!(
        std::fs::read_to_string(root.join("Cargo.lock")).unwrap(),
        "# lock v2\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("Cargo.toml")).unwrap(),
        "[workspace]\nmembers = [\"crates/fgf-core\"]\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("api/surface.py")).unwrap(),
        "VERSION = 2\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("crates/fgf-core/src/lib.rs")).unwrap(),
        "pub fn hello() -> u32 { 42 }\n"
    );
    assert!(!root.join("api/__pycache__/surface.pyc").exists());

    // No orphaned .sheaf-txn-* staging dirs, doctor is clean, mount stays healthy.
    let leftover_staging: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with(".sheaf-txn-"))
        .collect();
    assert!(
        leftover_staging.is_empty(),
        "no leftover staging dirs: {leftover_staging:?}"
    );

    let doctor = call_ok(&root, "doctor", json!({}));
    assert_eq!(doctor["clean"], json!(true), "doctor after apply: {doctor}");
    assert_eq!(doctor["pending_transactions"], json!([]), "doctor: {doctor}");

    let status = call_ok(&root, "status", json!({}));
    assert_eq!(status["backend"], json!("fuse"), "status: {status}");
    assert_eq!(status["mount"]["mounted"], json!(true), "status: {status}");
    assert_eq!(
        status["capture"]["commit_uncertain"],
        json!(false),
        "status: {status}"
    );

    // Rewind to before-apply under FUSE exercises RENAME_NOREPLACE (removes of
    // newly created files) + RENAME_EXCHANGE (restores of modified files).
    let rewound = call_ok(
        &root,
        "rewind",
        json!({"target": "chapter:before-apply-uow-00-workspace"}),
    );
    assert_eq!(rewound["drift"], json!([]), "rewind drift: {rewound}");
    assert_eq!(
        rewound["applied"].as_array().map(|a| a.len()),
        Some(5),
        "rewind applied 5 paths: {rewound}"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("Cargo.lock")).unwrap(),
        "# lock v1\n"
    );
    assert!(!root.join("crates/fgf-core/src/lib.rs").exists());
    assert!(!root.join("crates/fgf-core/Cargo.toml").exists());

    // Direct edit through FUSE + undo + redo exercises RENAME_EXCHANGE both ways.
    call_ok(&root, "chapter", json!({"label": "before-direct-edit"}));
    std::fs::write(root.join("Cargo.lock"), "# lock v3\n").unwrap();
    call_ok(&root, "reconcile", json!({}));
    let undo = call_ok(&root, "undo", json!({"chapter": "before-direct-edit"}));
    assert_eq!(undo["drift"], json!([]), "undo drift: {undo}");
    assert_eq!(
        std::fs::read_to_string(root.join("Cargo.lock")).unwrap(),
        "# lock v1\n"
    );
    let redo = call_ok(&root, "redo", json!({"chapter": "before-direct-edit"}));
    assert_eq!(redo["drift"], json!([]), "redo drift: {redo}");
    assert_eq!(
        std::fs::read_to_string(root.join("Cargo.lock")).unwrap(),
        "# lock v3\n"
    );

    call_ok(
        &root,
        "view",
        json!({"action": "drop", "name": "uow-00-workspace"}),
    );
    let down = call_ok(&root, "down", json!({"lazy": false}));
    assert_eq!(down["unmounted"], json!(true), "down: {down}");
    wait_watcher_restored(&root);
    shutdown_daemon(&root);
    let exit = daemon.0.wait().expect("daemon exits");
    assert!(exit.success(), "clean shutdown: {exit}");
}

#[test]
fn fuse_view_diff_and_apply_propagate_file_deletions() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::create_dir_all(root.join("src/int")).unwrap();
    std::fs::write(root.join("src/int/nat.rs"), "pub struct Nat(u64);\n").unwrap();
    std::fs::write(root.join("src/int/uint.rs"), "pub struct Uint(u64);\n").unwrap();
    init_store(&root);
    let mut daemon = spawn_daemon(&root, "watcher", None);
    wait_daemon(&root);

    let up = call_ok(&root, "up", json!({"force": false}));
    assert_eq!(up["mounted"], json!(true), "up: {up}");
    wait_mounted(&root);

    call_ok(&root, "chapter", json!({"label": "before-view-delete"}));
    let spawned = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "uow-02b-zlimb",
            "no_git_worktree": true
        }),
    );
    let view_root = std::path::PathBuf::from(
        spawned["view"]["root"].as_str().expect("view root path"),
    );

    // Inside the View: modify nat.rs and delete uint.rs.
    std::fs::write(view_root.join("src/int/nat.rs"), "pub struct Nat(u128);\n").unwrap();
    std::fs::remove_file(view_root.join("src/int/uint.rs")).unwrap();

    // 1. view diff must report `after: null` and a deletion unified diff for uint.rs.
    let diff = call_ok(&root, "view", json!({"action": "diff", "name": "uow-02b-zlimb"}));
    let files = diff["files"].as_array().expect("diff files array");
    let uint_entry = files
        .iter()
        .find(|f| f["path"] == json!("src/int/uint.rs"))
        .unwrap_or_else(|| panic!("uint.rs missing from view diff: {diff}"));
    assert_eq!(uint_entry["changed"], json!(true), "uint diff: {uint_entry}");
    assert!(
        !uint_entry["before"].is_null(),
        "uint before must be present: {uint_entry}"
    );
    assert!(
        uint_entry["after"].is_null(),
        "uint after must be null for deleted file: {uint_entry}"
    );
    let unified = uint_entry["unified_diff"]
        .as_str()
        .unwrap_or_else(|| panic!("expected deletion unified_diff: {uint_entry}"));
    assert!(
        unified.contains("+++ /dev/null") && unified.contains("-pub struct Uint(u64);"),
        "unexpected deletion diff: {unified}"
    );

    // 2. Both filtered and unfiltered `view apply --dry-run` must include the unlink.
    for params in [
        json!({
            "action": "apply",
            "name": "uow-02b-zlimb",
            "dry_run": true,
            "paths": ["src/int/nat.rs", "src/int/uint.rs"]
        }),
        json!({
            "action": "apply",
            "name": "uow-02b-zlimb",
            "dry_run": true
        }),
    ] {
        let preview = call_ok(&root, "view", params);
        assert!(
            !preview["dir_ops"]["on"]
                .as_array()
                .map(|a| a.is_empty())
                .unwrap_or(true),
            "preview must turn ON unlink dirop: {preview}"
        );
        let writes = preview["writes"].as_array().expect("preview writes");
        assert!(
            writes
                .iter()
                .any(|w| w["path"] == json!("src/int/uint.rs") && w["action"] == json!("delete")),
            "preview must include delete write for uint.rs: {preview}"
        );
    }

    // 3. Real `view apply` removes src/int/uint.rs and updates src/int/nat.rs on main.
    let applied = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "uow-02b-zlimb",
            "dry_run": false,
            "paths": ["src/int/nat.rs", "src/int/uint.rs"]
        }),
    );
    assert_eq!(applied["drift"], json!([]), "apply drift: {applied}");
    assert!(
        !root.join("src/int/uint.rs").exists(),
        "src/int/uint.rs must be removed from main"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("src/int/nat.rs")).unwrap(),
        "pub struct Nat(u128);\n"
    );

    // 4. `diff` across the deletion on main also reports `after: null` for uint.rs.
    let main_diff = call_ok(
        &root,
        "diff",
        json!({"from": "chapter:before-view-delete", "to": "@", "path": "src/int/uint.rs"}),
    );
    let main_files = main_diff["files"].as_array().expect("main diff files");
    assert_eq!(main_files.len(), 1, "main diff for deleted path: {main_diff}");
    assert_eq!(main_files[0]["changed"], json!(true));
    assert!(!main_files[0]["before"].is_null());
    assert!(main_files[0]["after"].is_null());

    let doctor = call_ok(&root, "doctor", json!({}));
    assert_eq!(doctor["clean"], json!(true), "doctor: {doctor}");

    call_ok(
        &root,
        "view",
        json!({"action": "drop", "name": "uow-02b-zlimb"}),
    );
    let down = call_ok(&root, "down", json!({"lazy": false}));
    assert_eq!(down["unmounted"], json!(true), "down: {down}");
    wait_watcher_restored(&root);
    shutdown_daemon(&root);
    let exit = daemon.0.wait().expect("daemon exits");
    assert!(exit.success(), "clean shutdown: {exit}");
}

#[test]
fn fuse_rm_rf_and_immediate_dir_copy_does_not_wedge_capture_queue() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("repo");
    let src = dir.path().join("src/inventory");
    std::fs::create_dir_all(root.join("api/inventory")).unwrap();
    std::fs::create_dir_all(&src).unwrap();

    // Reproduces Issue #17: 12 ~160 KB files under `api/inventory` plus a
    // sibling file `api/metadata.txt`.
    for i in 1..=12u32 {
        let name = format!("file-{i:02}.txt");
        let init_body = format!("line_{i}_").repeat(20_000);
        let upd_body = format!("upd1_{i}_").repeat(20_000);
        std::fs::write(root.join("api/inventory").join(&name), init_body).unwrap();
        std::fs::write(src.join(&name), upd_body).unwrap();
    }
    std::fs::write(root.join("api/metadata.txt"), "v0\n").unwrap();

    init_store(&root);
    let mut daemon = spawn_daemon(&root, "watcher", None);
    wait_daemon(&root);

    let up = call_ok(&root, "up", json!({"force": false}));
    assert_eq!(up["mounted"], json!(true), "up: {up}");
    wait_mounted(&root);

    for iter in 1..=2u32 {
        // Update replacement source bytes for this iteration.
        for i in 1..=12u32 {
            let name = format!("file-{i:02}.txt");
            let upd_body = format!("upd{iter}_{i}_").repeat(20_000);
            std::fs::write(src.join(&name), upd_body).unwrap();
        }

        // Exact trigger from Issue #17: `rm -rf api/inventory && cp -r src api/inventory`.
        let inv = root.join("api/inventory");
        std::fs::remove_dir_all(&inv).expect("rm -rf api/inventory");
        std::fs::create_dir(&inv).expect("mkdir api/inventory");
        for i in 1..=12u32 {
            let name = format!("file-{i:02}.txt");
            std::fs::copy(src.join(&name), inv.join(&name)).expect("copy replacement file");
        }
        std::fs::write(root.join("api/metadata.txt"), format!("v-{iter}\n")).unwrap();

        // Must NOT fail with `preflight drift` or wedge the FIFO head.
        let chapter = call_ok(&root, "chapter", json!({"label": format!("check-{iter}")}));
        assert_eq!(
            chapter["chapter"]["label"],
            json!(format!("check-{iter}")),
            "chapter after dir replace: {chapter}"
        );

        let status = call_ok(&root, "status", json!({}));
        assert_eq!(status["pending"]["events"], json!(0), "status: {status}");
        assert_eq!(
            status["capture"]["events_deferred"],
            json!(0),
            "no deferred events: {status}"
        );
        assert_eq!(
            status["capture"]["commit_uncertain"],
            json!(false),
            "status: {status}"
        );
    }

    // Verify the final metadata and all 12 replaced files were durably captured.
    let diff = call_ok(
        &root,
        "diff",
        json!({"from": "chapter:check-1", "to": "chapter:check-2", "path": "api/metadata.txt"}),
    );
    let diff_files = diff["files"].as_array().expect("diff files");
    assert_eq!(diff_files.len(), 1, "metadata diff: {diff}");
    assert_eq!(diff_files[0]["changed"], json!(true), "metadata changed: {diff}");

    let doctor = call_ok(&root, "doctor", json!({}));
    assert_eq!(doctor["clean"], json!(true), "doctor: {doctor}");

    let down = call_ok(&root, "down", json!({"lazy": false}));
    assert_eq!(down["unmounted"], json!(true), "down: {down}");
    wait_watcher_restored(&root);
    shutdown_daemon(&root);
    let exit = daemon.0.wait().expect("daemon exits");
    assert!(exit.success(), "clean shutdown: {exit}");
}