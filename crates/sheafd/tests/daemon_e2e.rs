#![cfg(target_os = "linux")]

//! Focused, CLI-independent daemon end-to-end tests: initial import,
//! offline changes, restart persistence, stale-socket cleanup, undo/redo/
//! rewind, structured errors, and the version handshake.
//!
//! Every test runs against an isolated temporary repo (its own store,
//! socket, and lock). The daemon is the real `sheafd` binary
//! (`CARGO_BIN_EXE_sheafd`); front-end code is never involved. Tests are
//! written to be run on the verification host, not here.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sheaf_protocol::dto::{
    ChapterParams, DiffParams, EmptyParams, LogParams, ReconcileResult, StatusParams, ViewParams,
};
use sheaf_protocol::{PersistentClient, Request, Response, RpcError, call, codes};
use sheaf_store::fs::RealFs;
use sheaf_store::store::Store;
use tempfile::TempDir;

/// Generous deadline for watcher-driven state to settle.
const SETTLE: Duration = Duration::from_secs(20);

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

fn spawn_daemon(root: &Path) -> DaemonGuard {
    let child = Command::new(env!("CARGO_BIN_EXE_sheafd"))
        .arg("run")
        .arg("--root")
        .arg(root)
        .arg("--backend")
        .arg("watcher")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn sheafd");
    DaemonGuard(child)
}

fn try_call(root: &Path, method: &str, params: Value) -> Option<Value> {
    let response = call(root, &Request::new(1, method, params)).ok()?;
    // An errored response carries no result: only success does.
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

fn call_err(root: &Path, method: &str, params: Value) -> RpcError {
    match call(root, &Request::new(1, method, params)) {
        Ok(Response {
            error: Some(error), ..
        }) => error,
        Ok(_) => panic!("{method} unexpectedly succeeded"),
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

fn watching(root: &Path) -> usize {
    try_call(root, "status", json!({}))
        .and_then(|status| status["watching"].as_u64())
        .map_or(0, |count| count as usize)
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

/// The live projection text of `path` per the diff report, or `None`.
fn diff_text(root: &Path, path: &str) -> Option<String> {
    let result = try_call(root, "diff", json!({}))?;
    let file = result["files"]
        .as_array()?
        .iter()
        .find(|file| file["path"] == json!(path))?;
    file["after"]["text"].as_str().map(str::to_owned)
}

#[test]
fn version_handshake_is_explicit() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);

    let response = call(
        &root,
        &Request {
            version: 1,
            id: 99,
            method: "status".to_owned(),
            params: json!({}),
        },
    )
    .expect("transport");
    let error = response.error.expect("a v1 request must be refused explicitly");
    assert_eq!(error.code, codes::PROTOCOL_VERSION);
    assert_eq!(response.id, 99);
    drop(daemon);
}

#[test]
fn initial_import_covers_files_symlinks_and_empty_dirs() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "alpha\n").unwrap();
    std::os::unix::fs::symlink("a.txt", root.join("link")).unwrap();
    std::fs::create_dir(root.join("emptydir")).unwrap();
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);

    // The watcher's initial reconcile imports tracked files, symlinks, and
    // empty directories before the daemon serves.
    wait_until(|| watching(&root) >= 3, SETTLE, "initial import");

    let log = call_ok(&root, "log", json!({"limit": 200}));
    let entries = log["entries"].as_array().unwrap();
    assert!(
        entries.iter().any(|entry| entry["kind"] == json!("sheet")
            && entry["path"] == json!("a.txt")
            && entry["content_kind"] == json!("text")),
        "a.txt sheet missing: {entries:#?}"
    );
    assert!(
        entries.iter().any(|entry| entry["kind"] == json!("sheet")
            && entry["path"] == json!("link")
            && entry["content_kind"] == json!("symlink")),
        "symlink sheet missing: {entries:#?}"
    );
    assert!(
        entries.iter().any(|entry| entry["kind"] == json!("dirop")
            && entry["path"] == json!("emptydir")
            && entry["op"] == json!("link")),
        "emptydir link missing: {entries:#?}"
    );

    let diff = call_ok(&root, "diff", json!({}));
    let file = diff["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["path"] == json!("a.txt"))
        .expect("a.txt in diff");
    assert_eq!(file["after"]["text"], json!("alpha\n"));
    assert!(file["before"].is_null());
    drop(daemon);
}

#[test]
fn offline_changes_are_reconciled_after_restart() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "one\n").unwrap();
    init_store(&root);
    let mut daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");
    wait_until(
        || diff_text(&root, "a.txt") == Some("one\n".to_owned()),
        SETTLE,
        "initial content",
    );

    // Kill the daemon, change the file while it is offline, restart.
    daemon.0.kill().unwrap();
    daemon.0.wait().unwrap();
    std::fs::write(root.join("a.txt"), "two\n").unwrap();

    let daemon2 = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(
        || diff_text(&root, "a.txt") == Some("two\n".to_owned()),
        SETTLE,
        "offline change reconciliation",
    );
    drop(daemon2);
}

#[test]
fn shutdown_cleans_up_and_stale_sockets_are_removed_under_lock() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "persist\n").unwrap();
    init_store(&root);
    let mut daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    // Graceful shutdown removes the socket and releases the lock.
    let result = call_ok(&root, "shutdown", json!({}));
    assert_eq!(result["shutting_down"], json!(true));
    let status = daemon.0.wait().unwrap();
    assert!(status.success(), "daemon exited cleanly: {status}");
    assert!(!sheaf_protocol::socket_path(&root).exists());

    // A stale socket file (bound then abandoned) is cleaned under the lock.
    {
        let listener = UnixListener::bind(sheaf_protocol::socket_path(&root)).unwrap();
        drop(listener);
    }
    assert!(sheaf_protocol::socket_path(&root).exists());
    let daemon2 = spawn_daemon(&root);
    wait_daemon(&root);
    let status2 = call_ok(&root, "status", json!({}));
    assert!(
        status2["last_lsn"].as_u64().unwrap_or(0) >= 1,
        "store state persisted across restart: {status2:#?}"
    );
    // The restarted daemon owns the socket again.
    assert!(sheaf_protocol::socket_path(&root).exists());
    drop(daemon2);
}

#[test]
fn live_listener_refuses_daemon_startup() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    init_store(&root);
    // An unknown live listener holds the socket path: the daemon refuses
    // instead of removing it.
    let live = UnixListener::bind(sheaf_protocol::socket_path(&root)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_sheafd"))
        .arg("run")
        .arg("--root")
        .arg(&root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
        .wait_with_output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("unknown listener"),
        "startup must name the occupied socket: {stderr}"
    );
    drop(live);
}

#[test]
fn undo_redo_rewind_round_trip() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "v1\n").unwrap();
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    // Capture a second version.
    std::fs::write(root.join("a.txt"), "v2\n").unwrap();
    wait_until(
        || diff_text(&root, "a.txt") == Some("v2\n".to_owned()),
        SETTLE,
        "v2 capture",
    );

    // Undo the newest a.txt sheet: the projection reverts and materializes.
    let log = call_ok(&root, "log", json!({"path": "a.txt", "limit": 50}));
    let sheet = log["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["kind"] == json!("sheet"))
        .expect("a.txt sheet in log");
    let sheet_lsn = sheet["lsn"].as_u64().unwrap();
    let undo = call_ok(&root, "undo", json!({"sheets": [sheet_lsn]}));
    assert!(
        undo["txn"].as_u64().is_some(),
        "undo committed: {undo:#?}"
    );
    wait_until(
        || diff_text(&root, "a.txt") == Some("v1\n".to_owned()),
        SETTLE,
        "undo materialization",
    );

    // Redo re-applies it.
    let redo = call_ok(&root, "redo", json!({"sheets": [sheet_lsn]}));
    let redo_txn = redo["txn"].as_u64().expect("redo committed");
    wait_until(
        || diff_text(&root, "a.txt") == Some("v2\n".to_owned()),
        SETTLE,
        "redo materialization",
    );

    // Capture v3, then rewind to the redo transaction: exact v2 state.
    std::fs::write(root.join("a.txt"), "v3\n").unwrap();
    wait_until(
        || diff_text(&root, "a.txt") == Some("v3\n".to_owned()),
        SETTLE,
        "v3 capture",
    );
    call_ok(&root, "rewind", json!({"lsn": redo_txn}));
    wait_until(
        || {
            std::fs::read_to_string(root.join("a.txt"))
                .map(|text| text == "v2\n")
                .unwrap_or(false)
        },
        SETTLE,
        "rewind materialization",
    );
    drop(daemon);
}

#[test]
fn chapter_is_persisted_and_listed() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "chapter\n").unwrap();
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    let chapter = call_ok(&root, "chapter", json!({"label": "turn-1"}));
    assert!(chapter["chapter"]["id"].as_u64().is_some());
    assert!(chapter["chapter"]["lsn"].as_u64().is_some());
    assert_eq!(chapter["chapter"]["label"], json!("turn-1"));

    let log = call_ok(&root, "log", json!({"limit": 200}));
    assert!(
        log["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["kind"] == json!("chapter")
                && entry["label"] == json!("turn-1")),
        "chapter missing from log: {log:#?}"
    );

    // An empty label is refused.
    assert_eq!(
        call_err(&root, "chapter", json!({"label": "   "})).code,
        codes::INVALID_PARAMS
    );
    drop(daemon);
}

#[test]
fn errors_are_structured_and_mutations_refuse_safely() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "errors\n").unwrap();
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    assert_eq!(
        call_err(&root, "bogus", json!({})).code,
        codes::METHOD_NOT_FOUND
    );
    assert_eq!(
        call_err(&root, "undo", json!({})).code,
        codes::INVALID_PARAMS
    );
    assert_eq!(
        call_err(&root, "undo", json!({"sheets": [1], "chapter": "x"})).code,
        codes::INVALID_PARAMS
    );
    // Path-limited rewind is supported (§5.1): an invalid path is refused
    // as invalid_params before any state changes.
    assert_eq!(
        call_err(&root, "rewind", json!({"lsn": 1, "path": ""})).code,
        codes::INVALID_PARAMS
    );
    assert_eq!(
        call_err(&root, "recover", json!({})).code,
        codes::INVALID_PARAMS
    );
    assert_eq!(
        call_err(&root, "recover", json!({"path": "missing.env"})).code,
        codes::NOT_RETAINED
    );
    assert_eq!(
        call_err(&root, "log", json!({"bogus_field": 1})).code,
        codes::INVALID_PARAMS
    );

    // discard_pending: the retention queue starts empty after the initial
    // import settles; discarding nothing is a clean no-op, and a malformed
    // count is refused.
    let discarded = call_ok(&root, "discard_pending", json!({}));
    assert_eq!(discarded["discarded"], json!(0));
    assert_eq!(discarded["remaining"], json!(0));
    assert_eq!(
        call_err(&root, "discard_pending", json!({"count": "x"})).code,
        codes::INVALID_PARAMS
    );

    // doctor reports real store integrity.
    let doctor = call_ok(&root, "doctor", json!({}));
    assert_eq!(doctor["clean"], json!(true));
    assert!(doctor["records"].as_u64().unwrap_or(0) >= 1);

    // reconcile is real in watcher mode.
    let reconcile = call_ok(&root, "reconcile", json!({}));
    assert_eq!(reconcile["backend"], json!("watcher"));

    drop(daemon);
}

#[test]
fn orphan_archives_are_listed_by_doctor_and_recovered_by_txn() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "alpha\n").unwrap();
    init_store(&root);

    // Fabricate a crashed attempt's staging directory and preserve it the
    // way the store's startup pass does (§3.9): the public Staging API.
    let txn = 77u64;
    let staging_dir = root.join(format!(".sheaf-txn-{txn}"));
    std::fs::create_dir_all(staging_dir.join("0")).unwrap();
    std::fs::write(staging_dir.join("0").join("payload.bin"), b"orphan payload\n").unwrap();
    let staging = sheaf_store::staging::Staging::new(Arc::new(RealFs), root.clone());
    staging
        .preserve_orphan(&sheaf_store::staging::RecoveryArtifact {
            txn,
            dir: staging_dir.clone(),
            owner: None,
            entries: vec![staging_dir.join("0")],
        })
        .expect("preserve orphan");

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);

    // doctor lists the preserved archive with its real manifest; the store
    // itself stays clean.
    let doctor = call_ok(&root, "doctor", json!({}));
    assert_eq!(doctor["clean"], json!(true));
    let archives = doctor["orphan_archives"].as_array().expect("orphan_archives");
    let archive = archives
        .iter()
        .find(|archive| archive["txn"] == json!(txn))
        .expect("the orphan archive");
    let dir_str = archive["dir"].as_str().expect("archive dir");
    assert!(
        dir_str.contains("ingress") && dir_str.contains(&format!("orphan-{txn}-")),
        "archive dir under .sheaf/ingress/orphans carrying the txn: {dir_str}"
    );
    assert_eq!(archive["entries"], json!(["0"]));
    assert!(archive["archived_at_secs"].as_u64().is_some());

    // recover --txn N: no live staging exists, so the preserved archive
    // answers — found, with its walked artifacts.
    let recover = call_ok(&root, "recover", json!({"txn": txn}));
    assert_eq!(recover["found"], json!(true));
    assert_eq!(recover["source"], json!("orphan_archive"));
    let found = recover["archives"].as_array().expect("archives");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["dir"], archive["dir"]);
    let slots = found[0]["artifacts"].as_array().expect("artifacts");
    assert!(
        slots.iter().any(|slot| slot["slot"] == json!("0/payload.bin")
            && slot["text"] == json!("orphan payload\n")),
        "the archived payload must be recoverable: {slots:#?}"
    );

    // An unknown txn stays explicitly not found.
    let missing = call_ok(&root, "recover", json!({"txn": 999999}));
    assert_eq!(missing["found"], json!(false));
    drop(daemon);
}

// ---------------------------------------------------------------------------
// §3.7 identity rule 3: the path-reuse window (`identity.reuse_window_ms`)
// ---------------------------------------------------------------------------

/// The `file_id` of the newest Sheet under `path`, or `None` when the path
/// holds no sheet (it is untracked, or nothing was ever captured there).
fn newest_sheet_file_id(root: &Path, path: &str) -> Option<u64> {
    let log = call_ok(root, "log", json!({"path": path, "limit": 50}));
    log["entries"]
        .as_array()?
        .iter()
        .find(|entry| entry["kind"] == json!("sheet"))
        .and_then(|entry| entry["file_id"].as_u64())
}

/// Whether an `unlink` DirOp for `file` is durably logged (the log's path
/// filter cannot see it: an unlinked file has no current path).
fn unlink_logged(root: &Path, file: u64) -> bool {
    try_call(root, "log", json!({"limit": 200}))
        .and_then(|log| log["entries"].as_array().cloned())
        .is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry["kind"] == json!("dirop")
                    && entry["op"] == json!("unlink")
                    && entry["file_id"] == json!(file)
            })
        })
}

#[test]
fn path_reuse_within_window_keeps_file_id() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "v1\n").unwrap();
    init_store(&root);
    // An explicit window; the default is the same 2000 ms (§3.7 rule 3).
    std::fs::write(
        root.join(".sheaf").join("config.toml"),
        "[identity]\nreuse_window_ms = 2000\n",
    )
    .unwrap();
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    let log = call_ok(&root, "log", json!({"path": "a.txt", "limit": 50}));
    let sheet = log["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["kind"] == json!("sheet"))
        .expect("the initial sheet");
    let first = sheet["file_id"].as_u64().unwrap();
    let first_lsn = sheet["lsn"].as_u64().unwrap();

    // Delete the tracked file; wait until its Unlink is durably logged
    // (observable log state, never a sleep hiding a race).
    std::fs::remove_file(root.join("a.txt")).unwrap();
    wait_until(|| unlink_logged(&root, first), SETTLE, "the unlink commit");

    // Re-create within the window: the same FileId is kept.
    std::fs::write(root.join("a.txt"), "v2\n").unwrap();
    wait_until(
        || newest_sheet_file_id(&root, "a.txt") == Some(first),
        SETTLE,
        "the revival capture",
    );

    // The earlier Sheets stay listed under the same FileId, and the
    // projection continues that history.
    let log = call_ok(&root, "log", json!({"path": "a.txt", "limit": 50}));
    let entries = log["entries"].as_array().unwrap();
    assert!(
        entries
            .iter()
            .all(|entry| entry["kind"] != json!("sheet") || entry["file_id"] == json!(first)),
        "every a.txt sheet belongs to the reused FileId: {entries:#?}"
    );
    assert!(
        entries.iter().any(|entry| entry["lsn"] == json!(first_lsn)),
        "the pre-unlink Sheet must still be listed: {entries:#?}"
    );
    wait_until(
        || diff_text(&root, "a.txt") == Some("v2\n".to_owned()),
        SETTLE,
        "the revived projection",
    );
    drop(daemon);
}

#[test]
fn path_reuse_outside_window_gets_a_fresh_file_id() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "v1\n").unwrap();
    init_store(&root);
    // A tiny window: the re-create below lands outside it.
    std::fs::write(
        root.join(".sheaf").join("config.toml"),
        "[identity]\nreuse_window_ms = 1\n",
    )
    .unwrap();
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    let first = newest_sheet_file_id(&root, "a.txt").expect("the initial sheet");

    std::fs::remove_file(root.join("a.txt")).unwrap();
    wait_until(|| unlink_logged(&root, first), SETTLE, "the unlink commit");

    // Wait past the 1 ms window: a bounded spin on the monotonic clock.
    // Expiry is a fact about elapsed time, not a race to hide.
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(100) {
        std::hint::spin_loop();
    }

    std::fs::write(root.join("a.txt"), "v2\n").unwrap();
    // A fresh FileId means the stale entry expired (or was never honored).
    wait_until(
        || newest_sheet_file_id(&root, "a.txt").is_some_and(|id| id != first),
        SETTLE,
        "the post-window capture",
    );
    drop(daemon);
}

fn git_stdout(root: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_git_repo(root: &Path, with_commit: bool) {
    let _ = git_stdout(root, &["init", "-b", "main"]);
    let _ = git_stdout(root, &["config", "user.name", "Sheaf Test"]);
    let _ = git_stdout(root, &["config", "user.email", "sheaf@example.test"]);
    std::fs::write(root.join("alpha.txt"), "base\n").unwrap();
    let _ = git_stdout(root, &["add", "alpha.txt"]);
    if with_commit {
        let _ = git_stdout(root, &["commit", "-m", "initial"]);
    }
}

#[test]
fn view_stub_boundary_and_linked_worktree_modes() {
    // 1. Repository with a commit: test stub boundary vs opt-in linked worktree.
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    init_git_repo(&root, true);
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    let worktrees_before = git_stdout(&root, &["worktree", "list", "--porcelain"]);
    let branches_before = git_stdout(&root, &["branch", "--list"]);
    let index_before = std::fs::read(root.join(".git/index")).unwrap();

    // Stub boundary mode leaves Git registrations untouched across spawn/diff/apply/drop.
    let stub_spawn = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "stub-v", "no_git_worktree": true }),
    );
    assert_eq!(stub_spawn["view"]["git_mode"], json!("stub_boundary"));
    assert_eq!(stub_spawn["view"]["git_worktree_requested"], json!(false));
    assert_eq!(stub_spawn["view"]["git_fallback_reason"], Value::Null);
    let stub_root = Path::new(stub_spawn["view"]["root"].as_str().unwrap()).to_path_buf();

    assert_eq!(git_stdout(&root, &["worktree", "list", "--porcelain"]), worktrees_before);
    assert_eq!(git_stdout(&root, &["branch", "--list"]), branches_before);
    assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index_before);

    // Stub View `.git/` is an isolated boundary: `git` succeeds inside it without
    // touching or resolving the parent repo's `.git`.
    let stub_toplevel = git_stdout(&stub_root, &["rev-parse", "--show-toplevel"]);
    assert_eq!(
        Path::new(stub_toplevel.trim()).canonicalize().unwrap(),
        stub_root.canonicalize().unwrap()
    );
    let stub_common = git_stdout(&stub_root, &["rev-parse", "--git-common-dir"]);
    assert_eq!(
        stub_root.join(stub_common.trim()).canonicalize().unwrap(),
        stub_root.join(".git").canonicalize().unwrap()
    );
    assert!(stub_root.join(".git/SHEAF_VIEW_BOUNDARY").is_file());
    let nested_dir = stub_root.join("nested/sub");
    std::fs::create_dir_all(&nested_dir).unwrap();
    let nested_toplevel = git_stdout(&nested_dir, &["rev-parse", "--show-toplevel"]);
    assert_eq!(
        Path::new(nested_toplevel.trim()).canonicalize().unwrap(),
        stub_root.canonicalize().unwrap()
    );
    assert_eq!(git_stdout(&root, &["worktree", "list", "--porcelain"]), worktrees_before);
    assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index_before);

    std::fs::write(stub_root.join("alpha.txt"), "base\nstub edit\n").unwrap();
    let stub_diff = call_ok(&root, "view", json!({ "action": "diff", "name": "stub-v" }));
    assert!(stub_diff["files"].as_array().unwrap().len() == 1);
    call_ok(&root, "view", json!({ "action": "apply", "name": "stub-v" }));
    assert_eq!(std::fs::read_to_string(root.join("alpha.txt")).unwrap(), "base\nstub edit\n");
    call_ok(&root, "view", json!({ "action": "drop", "name": "stub-v" }));
    assert!(!stub_root.exists());
    assert_eq!(git_stdout(&root, &["worktree", "list", "--porcelain"]), worktrees_before);
    assert_eq!(git_stdout(&root, &["branch", "--list"]), branches_before);
    assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index_before);

    // Linked worktree opt-in (`no_git_worktree: false`) registers a real checkout and cleans up on drop.
    let wt_spawn = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "wt-v", "no_git_worktree": false }),
    );
    assert_eq!(wt_spawn["view"]["git_mode"], json!("linked_worktree"));
    assert_eq!(wt_spawn["view"]["git_worktree_requested"], json!(true));
    assert_eq!(wt_spawn["view"]["git_fallback_reason"], Value::Null);
    let wt_root = Path::new(wt_spawn["view"]["root"].as_str().unwrap()).to_path_buf();
    let worktrees_during = git_stdout(&root, &["worktree", "list", "--porcelain"]);
    assert_ne!(worktrees_during, worktrees_before);
    let toplevel = git_stdout(&wt_root, &["rev-parse", "--show-toplevel"]);
    assert_eq!(
        Path::new(toplevel.trim()).canonicalize().unwrap(),
        wt_root.canonicalize().unwrap()
    );

    std::fs::write(wt_root.join("alpha.txt"), "base\nwt edit\n").unwrap();
    let wt_diff = call_ok(&root, "view", json!({ "action": "diff", "name": "wt-v" }));
    assert_eq!(wt_diff["files"].as_array().unwrap().len(), 1);
    call_ok(&root, "view", json!({ "action": "apply", "name": "wt-v" }));
    assert_eq!(std::fs::read_to_string(root.join("alpha.txt")).unwrap(), "base\nwt edit\n");
    call_ok(&root, "view", json!({ "action": "drop", "name": "wt-v" }));
    assert!(!wt_root.exists());
    assert_eq!(git_stdout(&root, &["worktree", "list", "--porcelain"]), worktrees_before);
    assert_eq!(git_stdout(&root, &["branch", "--list"]), branches_before);
    assert_eq!(std::fs::read(root.join(".git/index")).unwrap(), index_before);
    drop(daemon);

    // 2. Repository without commits: requesting worktree falls back cleanly to stub_boundary.
    let dir2 = TempDir::new().unwrap();
    let root2 = dir2.path().to_path_buf();
    init_git_repo(&root2, false);
    init_store(&root2);
    let daemon2 = spawn_daemon(&root2);
    wait_daemon(&root2);
    wait_until(|| watching(&root2) >= 1, SETTLE, "initial import commitless");

    let index2_before = std::fs::read(root2.join(".git/index")).unwrap();
    let fb_spawn = call_ok(
        &root2,
        "view",
        json!({ "action": "spawn", "name": "unborn-v", "no_git_worktree": false }),
    );
    assert_eq!(fb_spawn["view"]["git_mode"], json!("stub_boundary"));
    assert_eq!(fb_spawn["view"]["git_worktree_requested"], json!(true));
    assert!(
        fb_spawn["view"]["git_fallback_reason"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "expected non-empty fallback reason: {fb_spawn}"
    );
    let fb_root = Path::new(fb_spawn["view"]["root"].as_str().unwrap()).to_path_buf();
    let fb_toplevel = git_stdout(&fb_root, &["rev-parse", "--show-toplevel"]);
    assert_eq!(
        Path::new(fb_toplevel.trim()).canonicalize().unwrap(),
        fb_root.canonicalize().unwrap()
    );
    let fb_common = git_stdout(&fb_root, &["rev-parse", "--git-common-dir"]);
    assert_eq!(
        fb_root.join(fb_common.trim()).canonicalize().unwrap(),
        fb_root.join(".git").canonicalize().unwrap()
    );
    assert!(fb_root.join(".git/SHEAF_VIEW_BOUNDARY").is_file());
    assert_eq!(std::fs::read(root2.join(".git/index")).unwrap(), index2_before);

    std::fs::write(fb_root.join("alpha.txt"), "base\nunborn edit\n").unwrap();
    let fb_diff = call_ok(&root2, "view", json!({ "action": "diff", "name": "unborn-v" }));
    assert_eq!(fb_diff["files"].as_array().unwrap().len(), 1);
    call_ok(&root2, "view", json!({ "action": "apply", "name": "unborn-v" }));
    assert_eq!(std::fs::read_to_string(root2.join("alpha.txt")).unwrap(), "base\nunborn edit\n");
    call_ok(&root2, "view", json!({ "action": "drop", "name": "unborn-v" }));
    assert!(!fb_root.exists());
    assert_eq!(std::fs::read(root2.join(".git/index")).unwrap(), index2_before);
    drop(daemon2);
}

#[test]
fn view_ownership_persists_across_restart_and_summary_is_readonly() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("alpha.txt"), "base\n").unwrap();
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    let my_pid = std::process::id();
    let sp = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "owned-v",
            "no_git_worktree": true,
            "policy": "temporary",
            "purpose": "parser-fix",
            "session": "agent/parent-1",
            "caller_actor": "agent/claude",
            "owner_pid": my_pid,
        }),
    );
    let v_meta = &sp["view"];
    let uid = v_meta["view_uid"].as_str().unwrap().to_owned();
    assert!(uid.starts_with("vw-"));
    assert_eq!(v_meta["owner_session"], json!("agent/parent-1"));
    assert_eq!(v_meta["owner_actor"], json!("agent/claude"));
    assert_eq!(v_meta["policy"], json!("temporary"));
    assert_eq!(v_meta["purpose"], json!("parser-fix"));
    let v_root = Path::new(v_meta["root"].as_str().unwrap()).to_path_buf();

    // Attach a delegated worker (distinct from owner).
    let aw = call_ok(
        &root,
        "view",
        json!({
            "action": "attach_worker",
            "name": "owned-v",
            "session": "agent/parent-1",
            "worker_id": "w-codex",
            "worker_session": "agent/worker-9",
            "worker_actor": "agent/codex",
            "worker_pid": my_pid,
            "role": "implementer",
        }),
    );
    assert_eq!(aw["view"]["owner_session"], json!("agent/parent-1"));
    assert_eq!(aw["view"]["delegated_workers"].as_array().unwrap().len(), 1);

    // Write an unobserved edit inside the View (do NOT sync!).
    std::fs::write(v_root.join("unobserved.txt"), "pending edit\n").unwrap();
    let doc_before = call_ok(&root, "doctor", json!({}));

    // session_summary must report pending capture + unknown verification WITHOUT mutating WAL.
    let summary = call_ok(
        &root,
        "session_summary",
        json!({ "session": "agent/parent-1" }),
    );
    let doc_after = call_ok(&root, "doctor", json!({}));
    assert_eq!(doc_before["last_lsn"], doc_after["last_lsn"]);
    assert_eq!(doc_before["records"], doc_after["records"]);

    assert_eq!(summary["owned_count"], json!(1));
    let owned = &summary["owned_views"][0];
    assert_eq!(owned["view_uid"], json!(uid));
    assert_eq!(owned["has_pending_capture"], json!(true));
    assert_eq!(owned["pending_capture_paths"], json!(["unobserved.txt"]));
    assert_eq!(owned["verification"]["status"], json!("unknown"));
    assert_eq!(owned["active_workers_count"], json!(1));
    assert_eq!(owned["safe_to_reap"], json!(false));

    // Restart daemon and confirm metadata survives identically.
    drop(daemon);
    let daemon2 = spawn_daemon(&root);
    wait_daemon(&root);
    let summary2 = call_ok(
        &root,
        "session_summary",
        json!({ "session": "agent/parent-1" }),
    );
    assert_eq!(summary2["owned_count"], json!(1));
    let owned2 = &summary2["owned_views"][0];
    assert_eq!(owned2["view_uid"], json!(uid));
    assert_eq!(owned2["owner_session"], json!("agent/parent-1"));
    assert_eq!(owned2["owner_actor"], json!("agent/claude"));
    assert_eq!(owned2["purpose"], json!("parser-fix"));
    assert_eq!(owned2["delegated_workers"].as_array().unwrap().len(), 1);
    assert_eq!(owned2["delegated_workers"][0]["actor"], json!("agent/codex"));
    drop(daemon2);
}

#[test]
fn view_finish_refuses_partial_apply_and_abandon_captures_and_retains_history() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("alpha.txt"), "base a\n").unwrap();
    std::fs::write(root.join("beta.txt"), "base b\n").unwrap();
    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 2, SETTLE, "initial import");

    let sp = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "partial-v",
            "no_git_worktree": true,
            "policy": "temporary",
            "session": "agent/p1",
            "caller_actor": "agent/claude",
            "owner_pid": std::process::id(),
        }),
    );
    let v_root = Path::new(sp["view"]["root"].as_str().unwrap()).to_path_buf();
    std::fs::write(v_root.join("alpha.txt"), "view a\n").unwrap();
    std::fs::write(v_root.join("beta.txt"), "view b\n").unwrap();

    // Partial apply: only alpha.txt.
    let app = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "partial-v",
            "paths": ["alpha.txt"],
            "session": "agent/p1",
            "caller_actor": "agent/claude",
        }),
    );
    assert_eq!(app["lifecycle_state"], json!("applied_partial"));
    assert_eq!(app["remaining_unintegrated_paths"], json!(["beta.txt"]));

    // Foreign session cannot finish or abandon.
    let err_foreign = call_err(
        &root,
        "view",
        json!({
            "action": "finish",
            "name": "partial-v",
            "session": "agent/other",
        }),
    );
    assert_eq!(err_foreign.code, codes::FORBIDDEN);
    assert!(v_root.exists());

    // Owner finish MUST refuse when beta.txt remainder exists (never silently drop remainder).
    let err_rem = call_err(
        &root,
        "view",
        json!({
            "action": "finish",
            "name": "partial-v",
            "session": "agent/p1",
            "caller_actor": "agent/claude",
        }),
    );
    assert_eq!(err_rem.code, codes::REJECTED);
    assert!(v_root.exists());
    assert_eq!(std::fs::read_to_string(v_root.join("beta.txt")).unwrap(), "view b\n");

    // Add an unobserved last edit, then abandon -> durably captures & retains history.
    std::fs::write(v_root.join("scratch_note.txt"), "ABANDON_RECOVERABLE_TOKEN\n").unwrap();
    let ab = call_ok(
        &root,
        "view",
        json!({
            "action": "abandon",
            "name": "partial-v",
            "session": "agent/p1",
            "caller_actor": "agent/claude",
            "reason": "kept alpha only",
        }),
    );
    assert_eq!(ab["abandoned"], json!(true));
    assert_eq!(ab["history_retained"], json!(true));
    assert!(!v_root.exists());

    // Retry abandon is idempotent.
    let ab_retry = call_ok(
        &root,
        "view",
        json!({
            "action": "abandon",
            "name": "partial-v",
            "session": "agent/p1",
        }),
    );
    assert_eq!(ab_retry["already_abandoned"], json!(true));

    // Recover the unobserved edit from WAL history via grep --history and diff --sheet.
    let gr = call_ok(
        &root,
        "grep",
        json!({ "pattern": "ABANDON_RECOVERABLE_TOKEN", "history": true }),
    );
    assert_eq!(gr["count"], json!(1), "expected history hit: {gr}");
    let sheet_id = gr["matches"][0]["sheet"].as_u64().unwrap();
    let sd = call_ok(&root, "diff", json!({ "sheet": sheet_id }));
    assert!(
        sd["files"][0]["after"]["text"]
            .as_str()
            .unwrap()
            .contains("ABANDON_RECOVERABLE_TOKEN")
    );
    drop(daemon);
}

#[test]
fn view_orphan_cleanup_protects_live_child_persistent_legacy_and_captures_last_edit() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("alpha.txt"), "base\n").unwrap();
    init_store(&root);

    // Inject a legacy unowned ViewSpawn record directly into the store before daemon startup.
    {
        let mut store = Store::open(Arc::new(RealFs), root.clone()).unwrap();
        let legacy_dir = root.join(".sheaf/views/legacy-unowned-v");
        std::fs::create_dir_all(&legacy_dir).unwrap();
        store
            .publish_metadata(sheaf_store::record::Record::ViewSpawn {
                view: 1,
                name: "legacy-unowned-v".to_owned(),
                parent: 0,
                at_lsn: store.timeline().last_lsn(),
                root: legacy_dir.display().to_string(),
            })
            .unwrap();
    }

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 1, SETTLE, "initial import");

    // Simulate a parent process that will crash/disconnect.
    let mut dead_parent = Command::new("sleep")
        .arg("60")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let dead_parent_pid = dead_parent.id();

    let sp_temp = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "orphan-v",
            "no_git_worktree": true,
            "policy": "temporary",
            "session": "agent/crashed-parent",
            "caller_actor": "agent/claude",
            "owner_pid": dead_parent_pid,
        }),
    );
    let orphan_root = Path::new(sp_temp["view"]["root"].as_str().unwrap()).to_path_buf();

    // Also spawn a persistent view with the same dead owner_pid -> must stay protected.
    let sp_pers = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "keep-v",
            "no_git_worktree": true,
            "policy": "persistent",
            "session": "agent/crashed-parent",
            "caller_actor": "agent/claude",
            "owner_pid": dead_parent_pid,
        }),
    );
    let keep_root = Path::new(sp_pers["view"]["root"].as_str().unwrap()).to_path_buf();

    // Launch a live child worker holding cwd inside orphan_root AND register it.
    let mut live_child = Command::new("sleep")
        .arg("60")
        .current_dir(&orphan_root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let child_pid = live_child.id();
    call_ok(
        &root,
        "view",
        json!({
            "action": "attach_worker",
            "name": "orphan-v",
            "session": "agent/crashed-parent",
            "worker_id": "live-child",
            "worker_pid": child_pid,
        }),
    );

    // Kill the parent process and reap it so owner_liveness == exited.
    let _ = dead_parent.kill();
    let _ = dead_parent.wait();

    // Even with stale_after_s = 0 (expired), live child blocks reaping!
    let orph_blocked = call_ok(
        &root,
        "view",
        json!({ "action": "orphans", "stale_after_s": 0 }),
    );
    assert_eq!(orph_blocked["candidates"].as_array().unwrap().len(), 0);
    assert_eq!(orph_blocked["blocked"].as_array().unwrap().len(), 1);
    assert_eq!(orph_blocked["protected"].as_array().unwrap().len(), 2);

    let cl_blocked = call_ok(
        &root,
        "view",
        json!({ "action": "cleanup", "stale_after_s": 0 }),
    );
    assert_eq!(cl_blocked["cleaned"].as_array().unwrap().len(), 0);
    assert!(orphan_root.exists());

    // Now the child writes an unobserved edit, finishes, and detaches.
    std::fs::write(orphan_root.join("last_edit.txt"), "ORPHAN_LAST_EDIT_99\n").unwrap();
    let _ = live_child.kill();
    let _ = live_child.wait();
    call_ok(
        &root,
        "view",
        json!({ "action": "detach_worker", "name": "orphan-v", "worker_id": "live-child", "allow_foreign_owner": true }),
    );

    // Dry-run cleanup previews orphan-v without deleting it yet.
    let dry = call_ok(
        &root,
        "view",
        json!({ "action": "cleanup", "dry_run": true, "stale_after_s": 0 }),
    );
    assert_eq!(dry["cleaned"].as_array().unwrap().len(), 1);
    assert_eq!(dry["protected"].as_array().unwrap().len(), 2);
    assert!(orphan_root.exists());

    // Actual cleanup captures unobserved edit durably, removes orphan-v, and keeps persistent + legacy.
    let clean = call_ok(
        &root,
        "view",
        json!({ "action": "cleanup", "stale_after_s": 0 }),
    );
    assert_eq!(clean["cleaned"].as_array().unwrap().len(), 1);
    assert_eq!(clean["cleaned"][0]["history_retained"], json!(true));
    assert!(!orphan_root.exists());
    assert!(keep_root.exists());
    assert!(root.join(".sheaf/views/legacy-unowned-v").exists());

    // Repeated cleanup is idempotent and harmless.
    let clean2 = call_ok(
        &root,
        "view",
        json!({ "action": "cleanup", "stale_after_s": 0, "names": ["orphan-v"] }),
    );
    assert_eq!(clean2["already_cleaned"].as_array().unwrap().len(), 1);

    // Last captured content from the cleaned orphan is recoverable in WAL history.
    let gr = call_ok(
        &root,
        "grep",
        json!({ "pattern": "ORPHAN_LAST_EDIT_99", "history": true }),
    );
    assert_eq!(gr["count"], json!(1), "expected recovered orphan edit: {gr}");
    drop(daemon);
}

#[test]
fn view_selective_cherry_pick_hunks_sheets_opgroups_and_drift() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    let mut initial = String::new();
    for i in 0..20 {
        initial.push_str(&format!("line_{i}\n"));
    }
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/lib.rs"), &initial).unwrap();
    std::fs::write(root.join("seq.txt"), "s0\n").unwrap();
    std::fs::write(root.join("m1.txt"), "m1_base\n").unwrap();
    std::fs::write(root.join("m2.txt"), "m2_base\n").unwrap();
    std::fs::write(root.join("ren.txt"), "ren_0\nren_1\nren_2\n").unwrap();
    std::fs::write(root.join("del.txt"), "to_delete\n").unwrap();
    std::fs::write(root.join("bin.dat"), &[0u8, 159, 146, 150, 0, 1]).unwrap();

    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(
        || {
            let files = call_ok(&root, "diff", json!({}))["files"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            ["src/lib.rs", "seq.txt", "m1.txt", "m2.txt", "ren.txt", "del.txt", "bin.dat"]
                .iter()
                .all(|p| files.iter().any(|f| f["path"] == *p))
        },
        SETTLE,
        "initial files tracked",
    );

    let sp = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "sel-v", "no_git_worktree": true }),
    );
    let v_root = Path::new(sp["view"]["root"].as_str().unwrap()).to_path_buf();

    // Empty explicit selector arrays must be refused cleanly.
    for (field, val) in [
        ("paths", json!([])),
        ("sheets", json!([])),
        ("op_groups", json!([])),
        ("hunks", json!([])),
    ] {
        let mut p = json!({ "action": "apply", "name": "sel-v", "dry_run": true });
        p[field] = val;
        let err = call_err(&root, "view", p);
        assert_eq!(err.code, sheaf_protocol::codes::INVALID_PARAMS, "{field}: {err:?}");
    }

    // 1. Same-file independent hunks + concurrent human edit on `main`.
    let mut main_lines: Vec<String> = initial.lines().map(|l| format!("{l}\n")).collect();
    main_lines[10] = "line_10_HUMAN\n".to_owned();
    std::fs::write(root.join("src/lib.rs"), main_lines.concat()).unwrap();
    wait_until(
        || {
            call_ok(&root, "grep", json!({ "pattern": "line_10_HUMAN" }))["count"]
                .as_u64()
                .unwrap_or(0)
                >= 1
        },
        SETTLE,
        "human edit captured on main",
    );

    let mut view_lines: Vec<String> = initial.lines().map(|l| format!("{l}\n")).collect();
    view_lines[0] = "line_0_AGENT\n".to_owned();
    view_lines[19] = "line_19_AGENT\n".to_owned();
    std::fs::write(v_root.join("src/lib.rs"), view_lines.concat()).unwrap();

    // Sequential dependent Sheets on `seq.txt` (S1 -> S2).
    std::fs::write(v_root.join("seq.txt"), "s0\ns1\n").unwrap();
    let _ = call_ok(&root, "view", json!({ "action": "diff", "name": "sel-v" }));
    std::fs::write(v_root.join("seq.txt"), "s0\ns1\ns2\n").unwrap();
    let _ = call_ok(&root, "view", json!({ "action": "diff", "name": "sel-v" }));

    // Multi-file OpGroup sync on m1.txt + m2.txt together.
    std::fs::write(v_root.join("m1.txt"), "m1_agent\n").unwrap();
    std::fs::write(v_root.join("m2.txt"), "m2_agent\n").unwrap();

    // Binary change on bin.dat.
    std::fs::write(v_root.join("bin.dat"), &[0u8, 159, 146, 150, 9, 9]).unwrap();

    let diff = call_ok(&root, "view", json!({ "action": "diff", "name": "sel-v" }));
    let files = diff["files"].as_array().unwrap();

    let lib_entry = files.iter().find(|f| f["path"] == "src/lib.rs").unwrap();
    assert_eq!(lib_entry["hunk_splittable"], json!(true), "{lib_entry}");
    let lib_hunks = lib_entry["hunks"].as_array().unwrap();
    assert_eq!(lib_hunks.len(), 2, "{lib_entry}");
    let h0 = lib_hunks[0]["id"].as_str().unwrap().to_owned();
    let h1 = lib_hunks[1]["id"].as_str().unwrap().to_owned();

    let bin_entry = files.iter().find(|f| f["path"] == "bin.dat").unwrap();
    assert_eq!(bin_entry["hunk_splittable"], json!(false), "{bin_entry}");
    assert_eq!(bin_entry["hunks"].as_array().unwrap().len(), 0);
    let fake_bin_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": ["bin.dat#h0:00000000"], "dry_run": true }),
    );
    assert_eq!(fake_bin_err.code, sheaf_protocol::codes::INVALID_PARAMS);

    // Dependent Sheet refusal without silent expansion: try applying S2 without parent S1.
    let seq_entry = files.iter().find(|f| f["path"] == "seq.txt").unwrap();
    let seq_sheets: Vec<u64> = seq_entry["view_only_sheets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap())
        .collect();
    assert_eq!(seq_sheets.len(), 2, "{seq_entry}");
    let child_sheet = *seq_sheets.iter().max().unwrap();
    let dep_err = call_err(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "sel-v",
            "sheets": [child_sheet],
            "dry_run": true
        }),
    );
    assert_eq!(dep_err.code, sheaf_protocol::codes::REJECTED, "{dep_err:?}");
    let missing_deps = dep_err.data.unwrap()["missing_dependencies"].clone();
    assert_eq!(missing_deps, json!([*seq_sheets.iter().min().unwrap()]));
    assert_eq!(std::fs::read_to_string(root.join("seq.txt")).unwrap(), "s0\n");

    // Sub-path apply without plan_token is rejected.
    let no_tok_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [h0] }),
    );
    assert_eq!(no_tok_err.code, sheaf_protocol::codes::REJECTED, "{no_tok_err:?}");

    // Dry-run hunk 0 returns plan_token, resulting_diff, excluded_edits.
    let preview_h0 = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [h0], "dry_run": true }),
    );
    let tok_h0 = preview_h0["plan_token"].as_str().unwrap().to_owned();
    assert!(tok_h0.starts_with("vplan-"), "{preview_h0}");
    assert!(!preview_h0["excluded_edits"].as_array().unwrap().is_empty());

    // Dirty buffer added between preview and apply blocks apply until forced or cleared.
    call_ok(
        &root,
        "dirty_buffers",
        json!({ "session": "ed-1", "paths": ["src/lib.rs"] }),
    );
    let dirty_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [h0], "plan_token": tok_h0 }),
    );
    assert_eq!(dirty_err.code, sheaf_protocol::codes::REJECTED, "{dirty_err:?}");
    // Clear dirty buffer and test source drift detection!
    call_ok(
        &root,
        "dirty_buffers",
        json!({ "session": "ed-1", "paths": [] }),
    );

    // Destination drift between preview and apply rejects stale plan_token with zero writes.
    let mut main_drifted = std::fs::read_to_string(root.join("src/lib.rs")).unwrap();
    main_drifted = main_drifted.replace("line_11\n", "line_11_HUMAN_DRIFT\n");
    std::fs::write(root.join("src/lib.rs"), &main_drifted).unwrap();
    let drift_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [h0], "plan_token": tok_h0 }),
    );
    assert_eq!(drift_err.code, sheaf_protocol::codes::DRIFT, "{drift_err:?}");
    assert_eq!(drift_err.data.as_ref().unwrap()["stale_plan"], json!(true));
    assert!(!std::fs::read_to_string(root.join("src/lib.rs")).unwrap().contains("line_0_AGENT"));

    // Source drift between preview and apply also rejects stale plan_token with zero writes.
    let fresh_p0 = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [h0], "dry_run": true }),
    );
    let fresh_tok = fresh_p0["plan_token"].as_str().unwrap().to_owned();
    std::fs::write(v_root.join("extra_drift.txt"), "new drift\n").unwrap();
    let src_drift_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [h0], "plan_token": fresh_tok }),
    );
    assert_eq!(src_drift_err.code, sheaf_protocol::codes::DRIFT, "{src_drift_err:?}");
    assert_eq!(src_drift_err.data.as_ref().unwrap()["drift_side"], json!("source"));
    assert!(!std::fs::read_to_string(root.join("src/lib.rs")).unwrap().contains("line_0_AGENT"));

    // Clean preview -> apply Hunk 0 succeeds and preserves concurrent main edits!
    let p_h0 = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [h0], "dry_run": true }),
    );
    let a_h0 = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "sel-v",
            "hunks": [h0],
            "plan_token": p_h0["plan_token"]
        }),
    );
    assert!(a_h0["txn"].as_u64().is_some(), "{a_h0}");
    let after_h0 = std::fs::read_to_string(root.join("src/lib.rs")).unwrap();
    assert!(after_h0.contains("line_0_AGENT\n"), "{after_h0}");
    assert!(after_h0.contains("line_10_HUMAN\n"), "{after_h0}");
    assert!(after_h0.contains("line_11_HUMAN_DRIFT\n"), "{after_h0}");
    assert!(!after_h0.contains("line_19_AGENT\n"), "{after_h0}");

    // Round 2 diff shows ONLY Hunk 1 remaining on src/lib.rs!
    let diff2 = call_ok(&root, "view", json!({ "action": "diff", "name": "sel-v" }));
    let lib2 = diff2["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["path"] == "src/lib.rs")
        .unwrap();
    let rem_hunks = lib2["hunks"].as_array().unwrap();
    assert_eq!(rem_hunks.len(), 1, "{lib2}");
    assert_eq!(rem_hunks[0]["id"], json!(h1));

    // Apply multi-file OpGroup (`m1.txt` + `m2.txt`) together cleanly.
    let og = diff2["op_groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["paths"].as_array().unwrap().iter().any(|p| p == "m1.txt"))
        .expect("expected OpGroup covering m1.txt and m2.txt");
    let gid = og["group"].as_u64().unwrap();
    let p_og = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "op_groups": [gid], "dry_run": true }),
    );
    call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "sel-v",
            "op_groups": [gid],
            "plan_token": p_og["plan_token"]
        }),
    );
    assert_eq!(std::fs::read_to_string(root.join("m1.txt")).unwrap(), "m1_agent\n");
    assert_eq!(std::fs::read_to_string(root.join("m2.txt")).unwrap(), "m2_agent\n");

    // Rename + modify (`ren.txt` -> `ren_moved.txt`), plus deletion (`del.txt`).
    std::fs::remove_file(v_root.join("ren.txt")).unwrap();
    std::fs::write(v_root.join("ren_moved.txt"), "ren_0_mod\nren_1\nren_2\n").unwrap();
    std::fs::remove_file(v_root.join("del.txt")).unwrap();
    let diff3 = call_ok(&root, "view", json!({ "action": "diff", "name": "sel-v" }));
    let ren_entry = diff3["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["view_path"] == "ren_moved.txt")
        .expect("renamed entry");
    assert_eq!(ren_entry["change_kind"], json!("renamed_and_modified"));
    let ren_hunk = ren_entry["hunks"][0]["id"].as_str().unwrap();
    // Selecting hunk on renamed file rejects cleanly due to unselected rename.
    let ren_hunk_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "hunks": [ren_hunk], "dry_run": true }),
    );
    assert_eq!(ren_hunk_err.code, sheaf_protocol::codes::REJECTED);

    // Selecting Sheet on renamed file updates content at `ren.txt` WITHOUT renaming!
    let ren_sheet = ren_entry["view_only_sheets"][0].as_u64().unwrap();
    let p_rs = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "sheets": [ren_sheet], "dry_run": true }),
    );
    call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "sel-v",
            "sheets": [ren_sheet],
            "plan_token": p_rs["plan_token"]
        }),
    );
    assert_eq!(
        std::fs::read_to_string(root.join("ren.txt")).unwrap(),
        "ren_0_mod\nren_1\nren_2\n"
    );
    assert!(!root.join("ren_moved.txt").exists());

    // Applying rename & unlink via paths works cleanly.
    call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "sel-v", "paths": ["ren_moved.txt", "del.txt"] }),
    );
    assert!(!root.join("ren.txt").exists());
    assert!(root.join("ren_moved.txt").exists());
    assert!(!root.join("del.txt").exists());

    drop(daemon);
}

#[test]
fn view_selective_apply_verifies_proposed_integrated_result() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().to_path_buf();
    std::fs::write(root.join("a.txt"), "base_a\n").unwrap();
    std::fs::write(root.join("b.txt"), "ok_b\n").unwrap();
    init_store(&root);
    std::fs::write(
        root.join(".sheaf/config.toml"),
        "[verify]\ncommand = \"grep -q CLEAN_OK a.txt && ! grep -q BROKEN b.txt\"\ntimeout_s = 15\non_fail = \"revert\"\n",
    )
    .unwrap();

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(
        || {
            let files = call_ok(&root, "diff", json!({}))["files"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            files.iter().any(|f| f["path"] == "a.txt")
                && files.iter().any(|f| f["path"] == "b.txt")
        },
        SETTLE,
        "verify initial files tracked",
    );

    let sp = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "verify-sel", "no_git_worktree": true }),
    );
    let v_root = Path::new(sp["view"]["root"].as_str().unwrap()).to_path_buf();

    std::fs::write(v_root.join("a.txt"), "CLEAN_OK\n").unwrap();
    std::fs::write(v_root.join("b.txt"), "BROKEN\n").unwrap();

    // Whole-View apply fails verification because View's b.txt has BROKEN.
    let whole_err = call_err(&root, "view", json!({ "action": "apply", "name": "verify-sel" }));
    assert_eq!(whole_err.code, sheaf_protocol::codes::REJECTED, "{whole_err:?}");
    assert_eq!(std::fs::read_to_string(root.join("a.txt")).unwrap(), "base_a\n");

    // Cherry-picking only a.txt runs [verify].command against the proposed integrated result
    // (`main + a.txt`), NOT unfiltered View, so dry-run & real apply BOTH pass!
    let preview = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "verify-sel",
            "paths": ["a.txt"],
            "dry_run": true
        }),
    );
    assert_eq!(preview["verify"]["passed"], json!(true), "{preview}");
    let res = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "verify-sel",
            "paths": ["a.txt"],
            "plan_token": preview["plan_token"]
        }),
    );
    assert_eq!(res["verify"]["passed"], json!(true), "{res}");
    assert_eq!(std::fs::read_to_string(root.join("a.txt")).unwrap(), "CLEAN_OK\n");
    assert_eq!(std::fs::read_to_string(root.join("b.txt")).unwrap(), "ok_b\n");

    drop(daemon);
}

#[test]
fn usage_tracks_views_out_of_store_dropped_history_sparse_partial_and_readonly() {
    use std::io::{Seek, SeekFrom, Write};

    let dir = TempDir::new().unwrap();
    let root = dir.path().join("repo");
    let external_views_parent = dir.path().join("external_views");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&external_views_parent).unwrap();
    // Large untracked-size main worktree file must NEVER be counted under active Views.
    std::fs::write(root.join(".sheafignore"), "ignored_main.bin\n").unwrap();
    std::fs::write(root.join("ignored_main.bin"), vec![b'X'; 512 * 1024]).unwrap();
    std::fs::write(root.join("base.txt"), "hello world\n").unwrap();

    init_store(&root);
    let template = format!("{}/{{view}}", external_views_parent.display());
    std::fs::write(
        root.join(".sheaf/config.toml"),
        format!("[views]\nroot = {template:?}\n"),
    )
    .unwrap();

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(
        || {
            call_ok(&root, "diff", json!({}))["files"]
                .as_array()
                .is_some_and(|a| a.iter().any(|f| f["path"] == "base.txt"))
        },
        SETTLE,
        "base.txt tracked",
    );

    // Spawn view 1 (dropped after capturing unique edit) and view 2 (stays active, out-of-store).
    let sp1 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "dropped-exp", "no_git_worktree": true }),
    );
    let v1_root = Path::new(sp1["view"]["root"].as_str().unwrap()).to_path_buf();
    std::fs::write(v1_root.join("dropped_only.txt"), "DROPPED_SEARCHABLE_TOKEN\n").unwrap();
    call_ok(&root, "view", json!({ "action": "diff", "name": "dropped-exp" }));
    call_ok(&root, "view", json!({ "action": "drop", "name": "dropped-exp" }));

    let sp2 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "active-oos", "no_git_worktree": true }),
    );
    let v2_root = Path::new(sp2["view"]["root"].as_str().unwrap()).to_path_buf();
    assert!(v2_root.starts_with(&external_views_parent), "expected out-of-store view: {}", v2_root.display());
    // Sparse file inside active view.
    {
        let mut f = std::fs::File::create(v2_root.join("sparse.dat")).unwrap();
        f.seek(SeekFrom::Start(2 * 1024 * 1024)).unwrap();
        f.write_all(b"sparse_end").unwrap();
    }

    // Create an untracked directory under .sheaf/views/stray-dir.
    std::fs::create_dir_all(root.join(".sheaf/views/stray-dir")).unwrap();
    std::fs::write(root.join(".sheaf/views/stray-dir/junk.txt"), vec![b'J'; 8192]).unwrap();

    // Unreadable directory check when non-root.
    #[cfg(unix)]
    let secret_dir = v2_root.join("unreadable_sub");
    #[cfg(unix)]
    let locked = {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } != 0 {
            std::fs::create_dir_all(&secret_dir).unwrap();
            std::fs::set_permissions(&secret_dir, std::fs::Permissions::from_mode(0o000)).unwrap();
            true
        } else {
            false
        }
    };

    let lsn_before = call_ok(&root, "status", json!({}))["last_lsn"].as_u64().unwrap();
    let u = call_ok(&root, "usage", json!({}));
    let lsn_after = call_ok(&root, "status", json!({}))["last_lsn"].as_u64().unwrap();
    assert_eq!(lsn_before, lsn_after, "usage must be read-only");

    let active_arr = u["views"]["active"].as_array().unwrap();
    assert_eq!(active_arr.len(), 1, "{u}");
    assert_eq!(active_arr[0]["name"], json!("active-oos"));
    assert_eq!(active_arr[0]["out_of_store"], json!(true));
    let v2_logical = active_arr[0]["logical_bytes"].as_u64().unwrap();
    let v2_alloc = active_arr[0]["allocated_bytes"].as_u64().unwrap();
    assert!(v2_logical >= 2 * 1024 * 1024);
    assert!(v2_alloc < v2_logical, "sparse allocation {v2_alloc} < {v2_logical}");

    let untracked = u["views"]["untracked_view_dirs"].as_array().unwrap();
    assert!(untracked.iter().any(|d| d["name"] == "stray-dir"), "{u}");

    let dropped = u["views"]["dropped_in_history"].as_array().unwrap();
    assert_eq!(dropped.len(), 1, "{u}");
    assert_eq!(dropped[0]["name"], json!("dropped-exp"));
    assert_eq!(dropped[0]["on_disk_allocated_bytes"], json!(0));
    assert_eq!(dropped[0]["history_retained"], json!(true));

    // History still holds dropped view's searchable content.
    let gr = call_ok(&root, "grep", json!({ "pattern": "DROPPED_SEARCHABLE_TOKEN", "history": true }));
    assert_eq!(gr["count"], json!(1));

    // Check history buckets present.
    assert!(u["history"]["blobs"]["file_count"].as_u64().unwrap() >= 1);
    assert!(u["history"]["wal_segments"]["file_count"].as_u64().unwrap() >= 1);
    assert!(u["history"]["recoverable_staging"]["sub_buckets"].is_object());

    #[cfg(unix)]
    if locked {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(u["partial"], json!(true), "{u}");
        assert!(!u["inaccessible_paths"].as_array().unwrap().is_empty(), "{u}");
        assert_eq!(u["confidence"], json!("estimate"), "{u}");
        let _ = std::fs::set_permissions(&secret_dir, std::fs::Permissions::from_mode(0o755));
    }

    drop(daemon);
}

#[test]
fn astra_regression_guards_finish_retry_hunk_auth_verify_drift_drop_and_fifo() {
    use std::ffi::{CString, OsStr};
    use std::os::unix::ffi::OsStrExt;

    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("repo");
    let drift_flag = tmp.path().join("trigger_drift");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("seed.txt"), "SEED\n").unwrap();
    let base_hunk_text = (1..=14)
        .map(|i| format!("line-{i}\n"))
        .collect::<String>();
    std::fs::write(root.join("auth.txt"), &base_hunk_text).unwrap();
    std::fs::write(root.join("other.txt"), "orig\n").unwrap();
    std::fs::write(root.join("drift.txt"), "d0\n").unwrap();

    init_store(&root);
    let v_drift_file = root.join(".sheaf/views/v_drift/drift.txt");
    let cfg_drift = format!(
        "[agents]\nmay_undo_actors = [\"self\"]\n\n[verify]\ncommand = \"sh -c 'if [ -f {} ]; then rm {}; echo DRIFTED >> {}; fi; exit 0'\"\ntimeout_s = 10\non_fail = \"revert\"\n",
        drift_flag.display(),
        drift_flag.display(),
        v_drift_file.display()
    );
    std::fs::write(root.join(".sheaf/config.toml"), cfg_drift).unwrap();

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 4, SETTLE, "initial import");

    // 1. H1: Abandoning/cleaning a historical View must never delete a recreated directory (even non-empty).
    let sp_h1 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "h1-v", "no_git_worktree": true, "policy": "temporary" }),
    );
    let h1_root = Path::new(sp_h1["view"]["root"].as_str().unwrap()).to_path_buf();
    std::fs::write(h1_root.join("h1.txt"), "H1\n").unwrap();
    call_ok(&root, "view", json!({ "action": "abandon", "name": "h1-v" }));
    assert!(!h1_root.exists());
    std::fs::create_dir_all(&h1_root).unwrap();
    std::fs::write(h1_root.join("keep_me.txt"), "SAFE\n").unwrap();
    let ab_dry = call_ok(
        &root,
        "view",
        json!({ "action": "abandon", "name": "h1-v", "dry_run": true }),
    );
    assert_eq!(ab_dry["already_abandoned"], json!(true));
    assert!(h1_root.join("keep_me.txt").exists(), "H1 dry-run deleted recreated dir");
    call_ok(&root, "view", json!({ "action": "abandon", "name": "h1-v" }));
    assert!(h1_root.join("keep_me.txt").exists(), "H1 retry deleted recreated dir");
    call_ok(
        &root,
        "view",
        json!({ "action": "cleanup", "names": ["h1-v"] }),
    );
    assert!(h1_root.join("keep_me.txt").exists(), "H1 cleanup deleted recreated dir");

    // 2. H6 & M4: Foreign session cannot drop, attach_worker, or detach_worker on owned View.
    let _sp_own = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "own-guard",
            "no_git_worktree": true,
            "policy": "temporary",
            "session": "agent/sess-a",
            "caller_actor": "agent/bob",
        }),
    );
    let drop_forb = call_err(
        &root,
        "view",
        json!({ "action": "drop", "name": "own-guard", "session": "agent/sess-b" }),
    );
    assert_eq!(drop_forb.code, codes::FORBIDDEN);
    let attach_forb = call_err(
        &root,
        "view",
        json!({ "action": "attach_worker", "name": "own-guard", "session": "agent/sess-b", "worker_id": "w1" }),
    );
    assert_eq!(attach_forb.code, codes::FORBIDDEN);
    call_ok(
        &root,
        "view",
        json!({ "action": "attach_worker", "name": "own-guard", "session": "agent/sess-a", "worker_id": "w1" }),
    );
    let detach_forb = call_err(
        &root,
        "view",
        json!({ "action": "detach_worker", "name": "own-guard", "session": "agent/sess-b", "worker_id": "w1" }),
    );
    assert_eq!(detach_forb.code, codes::FORBIDDEN);
    call_ok(
        &root,
        "view",
        json!({ "action": "detach_worker", "name": "own-guard", "session": "agent/sess-a", "worker_id": "w1" }),
    );

    // 3. H3: Non-UTF-8 filename inside a View must block abandon with IO error instead of silent loss.
    let sp_h3 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "h3-nonutf8", "no_git_worktree": true, "policy": "temporary" }),
    );
    let h3_root = Path::new(sp_h3["view"]["root"].as_str().unwrap()).to_path_buf();
    let bad_path = h3_root.join(OsStr::from_bytes(b"bad_\xff_name.txt"));
    std::fs::write(&bad_path, b"PRESERVE_ME").unwrap();
    let h3_err = call_err(
        &root,
        "view",
        json!({ "action": "abandon", "name": "h3-nonutf8" }),
    );
    assert_eq!(h3_err.code, codes::IO);
    assert!(bad_path.exists(), "H3 deleted uncapturable non-UTF-8 file!");
    std::fs::remove_file(&bad_path).unwrap();
    call_ok(&root, "view", json!({ "action": "abandon", "name": "h3-nonutf8" }));

    // 4. H4 & M1: Hunk apply checks original source Sheet actor authorization, and applying all
    // hunks marks applied_full and lets `finish` succeed even with independent main edits.
    let sp_auth = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v-auth", "no_git_worktree": true, "policy": "persistent" }),
    );
    let auth_root = Path::new(sp_auth["view"]["root"].as_str().unwrap()).to_path_buf();
    let edited_hunks = base_hunk_text
        .replace("line-2\n", "line-2-BY-BOB\n")
        .replace("line-13\n", "line-13-BY-BOB\n");
    std::fs::write(auth_root.join("auth.txt"), &edited_hunks).unwrap();
    // Capture edit specifically as `agent/bob`.
    call_ok(
        &root,
        "view",
        json!({
            "action": "exec",
            "name": "v-auth",
            "caller_actor": "agent/bob",
            "command": ["true"],
        }),
    );
    let diff_auth = call_ok(&root, "view", json!({ "action": "diff", "name": "v-auth" }));
    let auth_file_entry = diff_auth["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["path"] == "auth.txt")
        .unwrap();
    let hunks = auth_file_entry["hunks"].as_array().unwrap();
    assert_eq!(hunks.len(), 2, "{diff_auth}");
    let h0 = hunks[0]["id"].as_str().unwrap().to_owned();
    let h1 = hunks[1]["id"].as_str().unwrap().to_owned();

    // Actor `agent/alice` cannot apply `agent/bob`'s hunk when may_undo_actors=["self"]!
    let alice_err = call_err(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "v-auth",
            "caller_actor": "agent/alice",
            "enforce_agent_policy": true,
            "dry_run": true,
            "hunks": [&h0],
        }),
    );
    assert_eq!(alice_err.code, codes::FORBIDDEN);

    // Owner/bob applies ALL hunks; M1 must recognize full integration -> applied_full!
    let bob_dry = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "v-auth",
            "caller_actor": "agent/bob",
            "enforce_agent_policy": true,
            "dry_run": true,
            "verify": false,
            "hunks": [&h0, &h1],
        }),
    );
    let tok_bob = bob_dry["plan_token"].as_str().unwrap().to_owned();
    let bob_app = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "v-auth",
            "caller_actor": "agent/bob",
            "enforce_agent_policy": true,
            "verify": false,
            "hunks": [&h0, &h1],
            "plan_token": tok_bob,
        }),
    );
    assert_eq!(bob_app["lifecycle_state"], json!("applied_full"), "{bob_app}");
    // Independent main edit after spawn must also NOT falsely block finish!
    std::fs::write(root.join("other.txt"), "independent-main-edit\n").unwrap();
    wait_until(
        || {
            call_ok(
                &root,
                "grep",
                json!({ "pattern": "independent-main-edit", "path": "other.txt" }),
            )["count"]
                == json!(1)
        },
        SETTLE,
        "independent main capture",
    );
    let fin_m1 = call_ok(&root, "view", json!({ "action": "finish", "name": "v-auth" }));
    assert_eq!(fin_m1["finished"], json!(true));

    // 5. H5 & M3: Source View drift during verification hook rejects apply with DRIFT before commit!
    let sp_drift = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v_drift", "no_git_worktree": true }),
    );
    let v_drift_root = Path::new(sp_drift["view"]["root"].as_str().unwrap()).to_path_buf();
    std::fs::write(v_drift_root.join("drift.txt"), "d0\nVIEW_CHANGE\n").unwrap();
    let drift_dry = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_drift", "dry_run": true, "verify": false }),
    );
    let drift_tok = drift_dry["plan_token"].as_str().unwrap().to_owned();
    std::fs::write(&drift_flag, "1").unwrap();
    let drift_err = call_err(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "v_drift",
            "verify": true,
            "plan_token": drift_tok,
        }),
    );
    assert_eq!(drift_err.code, codes::DRIFT);
    assert_eq!(std::fs::read_to_string(root.join("drift.txt")).unwrap(), "d0\n");

    // M3: explicit verify --view sets frozen=false & current=true.
    let ver_v = call_ok(&root, "verify", json!({ "view": "v_drift" }));
    assert_eq!(ver_v["frozen"], json!(false));
    assert_eq!(ver_v["current"], json!(true));

    // 6. M9: Replacing a View's `.git` with a FIFO must not hang status --compact or session_summary.
    let sp_fifo = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v_fifo", "no_git_worktree": true }),
    );
    let fifo_git = Path::new(sp_fifo["view"]["root"].as_str().unwrap()).join(".git");
    if fifo_git.is_dir() {
        std::fs::remove_dir_all(&fifo_git).unwrap();
    } else {
        std::fs::remove_file(&fifo_git).unwrap();
    }
    let c_fifo = CString::new(fifo_git.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o644) }, 0);
    let st_c = call_ok(&root, "status", json!({ "compact": true }));
    assert_eq!(st_c["compact"], json!(true));
    let _sum_c = call_ok(&root, "session_summary", json!({}));
    std::fs::remove_file(&fifo_git).unwrap();

    // 7. M2: Failed verify under on_fail = "report" stays preserved across update_view_after_apply.
    drop(daemon);
    let cfg_report = "[agents]\nmay_undo_actors = [\"self\"]\n\n[verify]\ncommand = \"false\"\ntimeout_s = 10\non_fail = \"report\"\n";
    std::fs::write(root.join(".sheaf/config.toml"), cfg_report).unwrap();
    let daemon2 = spawn_daemon(&root);
    wait_daemon(&root);
    let sp_m2 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v_m2", "no_git_worktree": true }),
    );
    let v_m2_root = Path::new(sp_m2["view"]["root"].as_str().unwrap()).to_path_buf();
    std::fs::write(v_m2_root.join("seed.txt"), "SEED\nM2_CHANGE\n").unwrap();
    let app_m2 = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_m2", "verify": true }),
    );
    assert_eq!(app_m2["verify"]["passed"], json!(false));
    let sum_m2 = call_ok(&root, "session_summary", json!({}));
    let v_m2_sum = sum_m2["views"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == "v_m2")
        .unwrap();
    assert_eq!(
        v_m2_sum["verification"]["status"],
        json!("failed"),
        "M2 verification result was clobbered: {v_m2_sum}"
    );
    let fin_fail = call_err(&root, "view", json!({ "action": "finish", "name": "v_m2" }));
    assert_eq!(fin_fail.code, codes::REJECTED);

    drop(daemon2);
}

#[test]
fn watcher_reconcile_flushes_recent_save_inside_settle_window() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("seed.txt"), "seed\n").unwrap();
    init_store(&root);
    // Long settle window (5s) & long periodic reconcile interval so ordinary `poll`
    // would not flush an immediate save on its own.
    std::fs::write(
        root.join(".sheaf/config.toml"),
        "[capture]\nsettle_ms = 5000\nreconcile_interval_s = 3600\n",
    )
    .unwrap();

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);

    let marker = "RECONCILE_IMMEDIATE_SETTLE_TOKEN_7429";
    std::fs::write(root.join("notes.txt"), format!("{marker}\n")).unwrap();

    // Wait briefly only so the daemon loop has processed or kernel queued the inotify event
    // well inside the 5000ms settle window (actually even 0ms works because mutation_barrier
    // drains inotify + runs reconcile_walk!). Let's invoke reconcile IMMEDIATELY.
    let rec = call_ok(&root, "reconcile", json!({}));
    assert_eq!(rec["backend"], json!("watcher"), "{rec}");
    assert!(
        rec["events"].as_u64().unwrap_or(0) > 0,
        "expected reconcile to process the immediate save: {rec}"
    );
    assert!(
        rec["commits"].as_u64().unwrap_or(0) > 0,
        "expected reconcile to commit the immediate save: {rec}"
    );
    assert_eq!(
        rec["pending_events"],
        json!(0),
        "expected no pending watcher items left unsettled: {rec}"
    );

    let grep_res = call_ok(
        &root,
        "grep",
        json!({ "pattern": marker, "path": "notes.txt" }),
    );
    assert_eq!(
        grep_res["count"],
        json!(1),
        "expected saved token to be immediately searchable via grep after reconcile: {grep_res}"
    );

    drop(daemon);
}

#[test]
fn whole_path_and_view_apply_avoid_conflict_with_integrated_hunks() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let base_text: String = (0..=16).map(|i| format!("line-{i}\n")).collect();
    std::fs::write(root.join("f1.txt"), &base_text).unwrap();
    std::fs::write(root.join("f2.txt"), &base_text).unwrap();
    std::fs::write(root.join("f3.txt"), &base_text).unwrap();
    init_store(&root);

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);

    // 1. Spawn view v_paths, edit f1.txt in two separated hunks (line-2 and line-14).
    let sp1 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v_paths", "no_git_worktree": true }),
    );
    let v1_root = Path::new(sp1["view"]["root"].as_str().unwrap()).to_path_buf();
    let v1_text = base_text
        .replace("line-2\n", "line-2-VIEW\n")
        .replace("line-14\n", "line-14-VIEW\n");
    std::fs::write(v1_root.join("f1.txt"), &v1_text).unwrap();

    // Concurrent independent human edit in main on line-8.
    let main1_text = base_text.replace("line-8\n", "line-8-HUMAN\n");
    std::fs::write(root.join("f1.txt"), &main1_text).unwrap();
    call_ok(&root, "reconcile", json!({}));

    let diff1 = call_ok(&root, "view", json!({ "action": "diff", "name": "v_paths" }));
    let hunks1 = diff1["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["path"] == "f1.txt")
        .unwrap()["hunks"]
        .as_array()
        .unwrap();
    assert_eq!(hunks1.len(), 2, "{diff1}");
    let h0_1 = hunks1[0]["id"].as_str().unwrap().to_owned();

    // Cherry-pick only hunk 0 first.
    let dry_h0 = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_paths", "hunks": [&h0_1], "dry_run": true }),
    );
    let tok_h0 = dry_h0["plan_token"].as_str().unwrap().to_owned();
    call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_paths", "hunks": [&h0_1], "plan_token": tok_h0 }),
    );

    // Now apply whole path `f1.txt`: must NOT conflict with already-integrated h0_1!
    let dry_whole_path = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_paths", "paths": ["f1.txt"], "dry_run": true }),
    );
    assert_eq!(dry_whole_path["hazards"], json!([]), "{dry_whole_path}");
    let tok_whole_path = dry_whole_path["plan_token"].as_str().unwrap().to_owned();
    let app_whole_path = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_paths", "paths": ["f1.txt"], "plan_token": tok_whole_path }),
    );
    assert_eq!(app_whole_path["applied"], json!(["f1.txt"]), "{app_whole_path}");
    assert_eq!(
        app_whole_path["lifecycle_state"],
        json!("applied_full"),
        "{app_whole_path}"
    );
    assert_eq!(
        call_ok(&root, "status", json!({}))["open_conflicts"],
        json!(0)
    );
    let final_f1 = std::fs::read_to_string(root.join("f1.txt")).unwrap();
    assert!(final_f1.contains("line-2-VIEW\n"), "{final_f1}");
    assert!(final_f1.contains("line-8-HUMAN\n"), "{final_f1}");
    assert!(final_f1.contains("line-14-VIEW\n"), "{final_f1}");
    let fin1 = call_ok(&root, "view", json!({ "action": "finish", "name": "v_paths" }));
    assert_eq!(fin1["finished"], json!(true));

    // 2. Whole-View apply (no selectors) after partial hunk integration on f2.txt.
    let sp2 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v_whole", "no_git_worktree": true }),
    );
    let v2_root = Path::new(sp2["view"]["root"].as_str().unwrap()).to_path_buf();
    let v2_text = base_text
        .replace("line-2\n", "line-2-V2\n")
        .replace("line-14\n", "line-14-V2\n");
    std::fs::write(v2_root.join("f2.txt"), &v2_text).unwrap();
    std::fs::write(
        root.join("f2.txt"),
        base_text.replace("line-8\n", "line-8-MAIN2\n"),
    )
    .unwrap();
    call_ok(&root, "reconcile", json!({}));

    let diff2 = call_ok(&root, "view", json!({ "action": "diff", "name": "v_whole" }));
    let h0_2 = diff2["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["path"] == "f2.txt")
        .unwrap()["hunks"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let dry2_h0 = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_whole", "hunks": [&h0_2], "dry_run": true }),
    );
    call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "v_whole",
            "hunks": [&h0_2],
            "plan_token": dry2_h0["plan_token"],
        }),
    );

    let dry2_whole = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_whole", "dry_run": true }),
    );
    assert_eq!(dry2_whole["hazards"], json!([]), "{dry2_whole}");
    let app2_whole = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "v_whole",
            "plan_token": dry2_whole["plan_token"],
        }),
    );
    assert_eq!(app2_whole["applied"], json!(["f2.txt"]), "{app2_whole}");
    assert_eq!(
        app2_whole["lifecycle_state"],
        json!("applied_full"),
        "{app2_whole}"
    );
    assert_eq!(
        call_ok(&root, "status", json!({}))["open_conflicts"],
        json!(0)
    );
    let final_f2 = std::fs::read_to_string(root.join("f2.txt")).unwrap();
    assert!(final_f2.contains("line-2-V2\n"), "{final_f2}");
    assert!(final_f2.contains("line-8-MAIN2\n"), "{final_f2}");
    assert!(final_f2.contains("line-14-V2\n"), "{final_f2}");
    let fin2 = call_ok(&root, "view", json!({ "action": "finish", "name": "v_whole" }));
    assert_eq!(fin2["finished"], json!(true));

    // 3. Real conflict on hunk 1 STILL conflicts on hunk 1 without falsely conflicting on hunk 0.
    let sp3 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v_conf", "no_git_worktree": true }),
    );
    let v3_root = Path::new(sp3["view"]["root"].as_str().unwrap()).to_path_buf();
    let v3_text = base_text
        .replace("line-2\n", "line-2-V3\n")
        .replace("line-14\n", "line-14-V3\n");
    std::fs::write(v3_root.join("f3.txt"), &v3_text).unwrap();
    // Human conflicts specifically on line-14 (hunk 1).
    std::fs::write(
        root.join("f3.txt"),
        base_text.replace("line-14\n", "line-14-HUMAN-CONFLICT\n"),
    )
    .unwrap();
    call_ok(&root, "reconcile", json!({}));

    let diff3 = call_ok(&root, "view", json!({ "action": "diff", "name": "v_conf" }));
    let h0_3 = diff3["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["path"] == "f3.txt")
        .unwrap()["hunks"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let dry3_h0 = call_ok(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_conf", "hunks": [&h0_3], "dry_run": true }),
    );
    call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "v_conf",
            "hunks": [&h0_3],
            "plan_token": dry3_h0["plan_token"],
        }),
    );

    let dry3_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_conf", "paths": ["f3.txt"], "dry_run": true }),
    );
    assert_eq!(dry3_err.code, codes::REJECTED);
    let data3 = dry3_err.data.expect("hazard data");
    let hazards3 = data3["hazards"].as_array().unwrap();
    assert_eq!(hazards3.len(), 1, "only hunk 1 must hazard: {data3}");
    assert_eq!(hazards3[0]["lines"], json!([15, 15]), "{data3}");

    let app3_err = call_err(
        &root,
        "view",
        json!({ "action": "apply", "name": "v_conf", "paths": ["f3.txt"] }),
    );
    assert_eq!(app3_err.code, codes::REJECTED);
    let f3_after = std::fs::read_to_string(root.join("f3.txt")).unwrap();
    assert!(
        f3_after.contains("line-2-V3\n"),
        "hunk 0 must remain cleanly applied: {f3_after}"
    );
    assert!(
        f3_after.contains("line-14-HUMAN-CONFLICT\n"),
        "{f3_after}"
    );

    drop(daemon);
}

#[test]
fn view_diff_and_apply_preserve_main_ahead_work_and_detect_whole_overlap() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();

    std::fs::write(root.join("main_edit.txt"), "v1\n").unwrap();
    std::fs::write(root.join("chmod_target.sh"), "#!/bin/sh\necho hi\n").unwrap();
    std::fs::set_permissions(
        root.join("chmod_target.sh"),
        std::fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    std::fs::write(
        root.join("to_rename.txt"),
        "shared line 1\nshared line 2\nshared line 3\n",
    )
    .unwrap();
    std::fs::write(root.join("bin.dat"), &[0u8, 1, 2, 3]).unwrap();
    std::fs::write(root.join("view_work.txt"), "base\n").unwrap();

    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    call_ok(&root, "reconcile", json!({}));
    wait_until(|| watching(&root) >= 5, SETTLE, "initial files tracked");

    let sp_v1 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v1", "no_git_worktree": true }),
    );
    let v1_root = Path::new(sp_v1["view"]["root"].as_str().unwrap()).to_path_buf();

    // Advance main ahead of v1.
    std::fs::write(root.join("main_edit.txt"), "v2 from main\n").unwrap();
    std::fs::set_permissions(
        root.join("chmod_target.sh"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    std::fs::write(root.join("main_only_new.txt"), "brand new on main\n").unwrap();
    std::fs::rename(root.join("to_rename.txt"), root.join("renamed_on_main.txt")).unwrap();

    // Edit inside v1 without moving to_rename.txt.
    std::fs::write(
        v1_root.join("to_rename.txt"),
        "shared line 1\nVIEW EDIT\nshared line 3\n",
    )
    .unwrap();
    std::fs::write(v1_root.join("view_work.txt"), "base\nfrom view\n").unwrap();

    call_ok(&root, "reconcile", json!({}));

    let diff_v1 = call_ok(&root, "view", json!({ "action": "diff", "name": "v1" }));
    let diff_files = diff_v1["files"].as_array().unwrap();
    assert!(
        diff_files.iter().any(|f| f["path"] == "to_rename.txt"),
        "expected to_rename.txt in view diff: {diff_v1}"
    );
    assert!(
        diff_files.iter().any(|f| f["path"] == "view_work.txt"),
        "expected view_work.txt in view diff: {diff_v1}"
    );
    for main_only in ["main_edit.txt", "chmod_target.sh", "main_only_new.txt"] {
        assert!(
            !diff_files.iter().any(|f| f["path"] == main_only),
            "main-ahead path {main_only} must not appear in view diff: {diff_v1}"
        );
    }
    assert!(
        !diff_files.iter().any(|f| f["change_kind"] == "deleted"),
        "main-ahead files must never be reported as deleted in view diff: {diff_v1}"
    );

    // Whole-View apply preserves all main-ahead changes and applies view edits across main's rename.
    call_ok(&root, "view", json!({ "action": "apply", "name": "v1" }));
    assert_eq!(
        std::fs::read_to_string(root.join("main_only_new.txt")).unwrap(),
        "brand new on main\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("main_edit.txt")).unwrap(),
        "v2 from main\n"
    );
    let chmod_mode = std::fs::metadata(root.join("chmod_target.sh"))
        .unwrap()
        .permissions()
        .mode();
    assert_ne!(
        chmod_mode & 0o111,
        0,
        "executable bit on chmod_target.sh must be preserved (mode {chmod_mode:#o})"
    );
    assert!(
        !root.join("to_rename.txt").exists(),
        "to_rename.txt must stay moved on main"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("renamed_on_main.txt")).unwrap(),
        "shared line 1\nVIEW EDIT\nshared line 3\n"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("view_work.txt")).unwrap(),
        "base\nfrom view\n"
    );

    // Concurrent Whole-Sheet overlap on binary bin.dat triggers REJECTED + concurrent_overlap.
    let sp_v2 = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v2", "no_git_worktree": true }),
    );
    let v2_root = Path::new(sp_v2["view"]["root"].as_str().unwrap()).to_path_buf();
    std::fs::write(root.join("bin.dat"), &[9u8, 9, 9, 9]).unwrap();
    std::fs::write(v2_root.join("bin.dat"), &[7u8, 7, 7, 7]).unwrap();
    call_ok(&root, "reconcile", json!({}));

    let overlap_err = call_err(&root, "view", json!({ "action": "apply", "name": "v2" }));
    assert_eq!(overlap_err.code, codes::REJECTED, "{overlap_err:?}");
    let hazards = overlap_err
        .data
        .as_ref()
        .and_then(|d| d["hazards"].as_array())
        .expect("hazards array");
    assert!(
        hazards
            .iter()
            .any(|h| h["kind"] == "concurrent_overlap" && h["path"] == "bin.dat"),
        "expected concurrent_overlap on bin.dat: {overlap_err:?}"
    );
    assert_eq!(std::fs::read(root.join("bin.dat")).unwrap(), [9, 9, 9, 9]);

    drop(daemon);
}

#[test]
fn chapter_undo_handles_dirops_and_enforces_dirop_auth() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();

    init_store(&root);
    std::fs::write(
        root.join(".sheaf/config.toml"),
        "[agents]\nmay_undo_actors = [\"self\"]\n",
    )
    .unwrap();

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);

    std::fs::write(root.join("keep.txt"), "orig\n").unwrap();
    call_ok(&root, "reconcile", json!({}));

    call_ok(&root, "chapter", json!({ "label": "turn-create-delete" }));
    std::fs::write(root.join("created.txt"), "new\n").unwrap();
    std::fs::remove_file(root.join("keep.txt")).unwrap();
    call_ok(&root, "reconcile", json!({}));
    assert!(root.join("created.txt").exists());
    assert!(!root.join("keep.txt").exists());

    let undo_res = call_ok(
        &root,
        "undo",
        json!({ "chapter": "turn-create-delete", "all_actors": true }),
    );
    assert!(undo_res["txn"].is_u64(), "expected committed undo: {undo_res}");
    assert!(
        !root.join("created.txt").exists(),
        "created.txt must be removed on chapter undo"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("keep.txt")).unwrap(),
        "orig\n"
    );

    // Unattributed DirOps (standalone Unlink + Move) must be refused for agent/alice under self-only policy.
    std::fs::write(root.join("target.txt"), "target\n").unwrap();
    std::fs::write(root.join("r1.txt"), "rename me\n").unwrap();
    call_ok(&root, "reconcile", json!({}));
    let before_del = call_ok(&root, "chapter", json!({ "label": "before-del" }));
    let before_del_lsn = before_del["chapter"]["lsn"].as_u64().unwrap();

    std::fs::remove_file(root.join("target.txt")).unwrap();
    std::fs::rename(root.join("r1.txt"), root.join("r2.txt")).unwrap();
    call_ok(&root, "reconcile", json!({}));

    call_ok(
        &root,
        "register_session",
        json!({ "session": "sess-alice", "actor": "agent/alice" }),
    );

    let undo_err = call_err(
        &root,
        "undo",
        json!({
            "chapter": "before-del",
            "all_actors": true,
            "session": "sess-alice",
            "caller_actor": "agent/alice",
            "enforce_agent_policy": true,
        }),
    );
    assert_eq!(undo_err.code, codes::FORBIDDEN, "{undo_err:?}");
    let unauth_ops = undo_err
        .data
        .as_ref()
        .and_then(|d| d["unauthorized_dir_ops"].as_array())
        .expect("unauthorized_dir_ops array");
    assert!(
        unauth_ops.len() >= 2,
        "expected both Unlink and Move in unauthorized_dir_ops: {undo_err:?}"
    );
    assert!(unauth_ops.iter().all(|entry| entry["actor"] == "unknown"));

    // Verify rewind hits the same DirOp authorization refusal without altering disk.
    let rew_err = call_err(
        &root,
        "rewind",
        json!({
            "lsn": before_del_lsn,
            "session": "sess-alice",
            "caller_actor": "agent/alice",
            "enforce_agent_policy": true,
        }),
    );
    assert_eq!(rew_err.code, codes::FORBIDDEN, "{rew_err:?}");
    let rew_unauth_ops = rew_err
        .data
        .as_ref()
        .and_then(|d| d["unauthorized_dir_ops"].as_array())
        .expect("unauthorized_dir_ops array on rewind");
    assert!(!rew_unauth_ops.is_empty(), "{rew_err:?}");

    assert!(!root.join("target.txt").exists());
    assert!(!root.join("r1.txt").exists());
    assert_eq!(
        std::fs::read_to_string(root.join("r2.txt")).unwrap(),
        "rename me\n"
    );

    drop(daemon);
}

#[test]
fn retroactive_chapter_at_lsn_external_ref_log_grep_and_bounds() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("base.txt"), "seed\n").unwrap();

    init_store(&root);
    std::fs::write(root.join(".sheaf/config.toml"), "[retention]\nhorizon_days = 0\n").unwrap();

    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    call_ok(&root, "reconcile", json!({}));

    std::fs::write(root.join("f1.txt"), "line-alpha\n").unwrap();
    let rec1 = call_ok(&root, "reconcile", json!({}));
    let lsn1 = rec1["last_lsn"].as_u64().unwrap();

    let txn_begin_f2 = call_ok(&root, "status", json!({}))["next_lsn"]
        .as_u64()
        .unwrap();
    std::fs::write(root.join("f2.txt"), "turn1-only-marker\n").unwrap();
    let rec2 = call_ok(&root, "reconcile", json!({}));
    let lsn2 = rec2["last_lsn"].as_u64().unwrap();
    let s_f2 = rec2["committed_sheets"][0].as_u64().unwrap();

    std::fs::write(root.join("f1.txt"), "line-beta\n").unwrap();
    let rec3 = call_ok(&root, "reconcile", json!({}));
    let lsn3 = rec3["last_lsn"].as_u64().unwrap();
    assert!(lsn1 < lsn2 && lsn2 < lsn3);

    // Stamp retroactive chapters with external_ref + metadata.
    let ch1 = call_ok(
        &root,
        "chapter",
        json!({
            "label": "ch-first",
            "at_lsn": lsn1,
            "external_ref": "novelite/turn-1",
            "metadata": { "agent": "writer" },
        }),
    );
    assert_eq!(ch1["chapter"]["lsn"], json!(lsn1));
    assert_eq!(ch1["chapter"]["external_ref"], json!("novelite/turn-1"));
    assert_eq!(
        ch1["chapter"]["metadata"],
        json!({ "agent": "writer" })
    );

    let ch2 = call_ok(
        &root,
        "chapter",
        json!({
            "label": "ch-second",
            "at_lsn": lsn2,
            "external_ref": "novelite/turn-2",
        }),
    );
    assert_eq!(ch2["chapter"]["lsn"], json!(lsn2));
    assert_eq!(ch2["chapter"]["external_ref"], json!("novelite/turn-2"));

    // Verify unfiltered log + prefix/exact external_ref filters.
    let log_all = call_ok(&root, "log", json!({ "limit": 200 }));
    let all_entries = log_all["entries"].as_array().unwrap();
    let c1_entry = all_entries
        .iter()
        .find(|e| e["kind"] == "chapter" && e["label"] == "ch-first")
        .expect("ch-first in log");
    assert_eq!(c1_entry["external_ref"], json!("novelite/turn-1"));
    assert_eq!(c1_entry["metadata"], json!({ "agent": "writer" }));
    let c2_entry = all_entries
        .iter()
        .find(|e| e["kind"] == "chapter" && e["label"] == "ch-second")
        .expect("ch-second in log");
    assert_eq!(c2_entry["external_ref"], json!("novelite/turn-2"));

    let log_prefix = call_ok(&root, "log", json!({ "external_ref": "novelite/" }));
    let prefix_labels: Vec<&str> = log_prefix["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"] == "chapter")
        .filter_map(|e| e["label"].as_str())
        .collect();
    assert!(prefix_labels.contains(&"ch-first"), "{log_prefix}");
    assert!(prefix_labels.contains(&"ch-second"), "{log_prefix}");

    let log_exact = call_ok(&root, "log", json!({ "external_ref": "novelite/turn-2" }));
    let exact_labels: Vec<&str> = log_exact["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"] == "chapter")
        .filter_map(|e| e["label"].as_str())
        .collect();
    assert_eq!(exact_labels, vec!["ch-second"]);

    // Verify (start, end] span for ch-first: (lsn1, lsn2] includes f2.txt only.
    let g_in = call_ok(
        &root,
        "grep",
        json!({ "pattern": "turn1-only-marker", "chapter": "ch-first" }),
    );
    assert_eq!(g_in["count"], json!(1), "{g_in}");
    assert_eq!(g_in["matches"][0]["path"], json!("f2.txt"));

    let g_before = call_ok(
        &root,
        "grep",
        json!({ "pattern": "line-alpha", "chapter": "ch-first" }),
    );
    assert_eq!(g_before["count"], json!(0), "lsn1 must be excluded: {g_before}");

    let g_after = call_ok(
        &root,
        "grep",
        json!({ "pattern": "line-beta", "chapter": "ch-first" }),
    );
    assert_eq!(g_after["count"], json!(0), "lsn3 must be excluded: {g_after}");

    let undo_dry = call_ok(
        &root,
        "undo",
        json!({ "chapter": "ch-first", "dry_run": true }),
    );
    let undo_files = undo_dry["files"].as_array().unwrap();
    assert_eq!(undo_files.len(), 1, "{undo_dry}");
    assert_eq!(undo_files[0]["path"], json!("f2.txt"));
    assert_eq!(undo_files[0]["sheets_off"], json!([s_f2]));

    // Verify future at_lsn and mid-transaction at_lsn reject with INVALID_PARAMS without advancing WAL.
    let stable_lsn = call_ok(&root, "status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();
    let future_err = call_err(
        &root,
        "chapter",
        json!({ "label": "too-high", "at_lsn": stable_lsn + 100 }),
    );
    assert_eq!(future_err.code, codes::INVALID_PARAMS);
    assert_eq!(
        call_ok(&root, "status", json!({}))["last_lsn"],
        json!(stable_lsn)
    );

    // Mid-transaction inside f2.txt's creation txn: TxnBegin and Sheet both < DirOp::Link hi.
    assert_eq!(txn_begin_f2, s_f2 - 1);
    for mid_lsn in [txn_begin_f2, s_f2] {
        let mid_err = call_err(
            &root,
            "chapter",
            json!({ "label": "mid-txn", "at_lsn": mid_lsn }),
        );
        assert_eq!(mid_err.code, codes::INVALID_PARAMS, "lsn {mid_lsn}: {mid_err:?}");
        assert_eq!(
            call_ok(&root, "status", json!({}))["last_lsn"],
            json!(stable_lsn)
        );
    }

    // Multi-file batch via view apply -> test intermediate Sheet LSN strictly inside TxnBegin..hi.
    let sp_batch = call_ok(
        &root,
        "view",
        json!({ "action": "spawn", "name": "v-batch", "no_git_worktree": true }),
    );
    let vb_root = Path::new(sp_batch["view"]["root"].as_str().unwrap()).to_path_buf();
    std::fs::write(vb_root.join("b1.txt"), "batch-1\n").unwrap();
    std::fs::write(vb_root.join("b2.txt"), "batch-2\n").unwrap();
    let pre_apply_lsn = call_ok(&root, "status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();
    call_ok(&root, "view", json!({ "action": "apply", "name": "v-batch" }));
    let post_apply_lsn = call_ok(&root, "status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();
    let log_batch = call_ok(&root, "log", json!({ "limit": 20 }));
    let mut batch_sheet_lsns: Vec<u64> = log_batch["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| {
            e["kind"] == "sheet"
                && e["lsn"].as_u64().is_some_and(|l| l > pre_apply_lsn && l <= post_apply_lsn)
        })
        .filter_map(|e| e["lsn"].as_u64())
        .collect();
    batch_sheet_lsns.sort_unstable();
    assert_eq!(batch_sheet_lsns.len(), 2, "{log_batch}");
    let mid_sheet_err = call_err(
        &root,
        "chapter",
        json!({ "label": "mid-sheet", "at_lsn": batch_sheet_lsns[0] }),
    );
    assert_eq!(mid_sheet_err.code, codes::INVALID_PARAMS);
    assert_eq!(
        call_ok(&root, "status", json!({}))["last_lsn"],
        json!(post_apply_lsn)
    );
    call_ok(&root, "view", json!({ "action": "finish", "name": "v-batch" }));

    // Post-GC ExpiredReference: f1.txt was edited at lsn1 and lsn3; gc regeneses {s1, s3} and expires historical lsn1 mask.
    let gc_res = call_ok(&root, "gc", json!({ "horizon_days": 0 }));
    assert!(
        gc_res["regeneses_applied"].as_u64().unwrap_or(0) >= 1,
        "expected regenesis: {gc_res}"
    );
    assert!(
        gc_res["files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["path"] == "f1.txt"
                && f["status"] == "regenesed"
                && f["horizon_sheets"].as_u64().unwrap_or(0) >= 2),
        "expected f1.txt regenesis across >= 2 sheets: {gc_res}"
    );

    let post_gc_lsn = call_ok(&root, "status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();
    let exp_err = call_err(
        &root,
        "chapter",
        json!({ "label": "expired", "at_lsn": lsn1 }),
    );
    assert_eq!(exp_err.code, codes::EXPIRED_REFERENCE, "{exp_err:?}");
    assert_eq!(
        call_ok(&root, "status", json!({}))["last_lsn"],
        json!(post_gc_lsn),
        "expired chapter refusal must not advance WAL"
    );
    assert_eq!(call_ok(&root, "doctor", json!({}))["clean"], json!(true));

    drop(daemon);
}

#[test]
fn toggle_and_rewind_plan_token_guards_against_drift() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("seed.txt"), "seed\n").unwrap();

    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    call_ok(&root, "reconcile", json!({}));

    std::fs::write(root.join("doc.txt"), "v1\n").unwrap();
    let rec1 = call_ok(&root, "reconcile", json!({}));
    let lsn1 = rec1["last_lsn"].as_u64().unwrap();

    std::fs::write(root.join("doc.txt"), "v2\n").unwrap();
    let rec2 = call_ok(&root, "reconcile", json!({}));
    let s2 = rec2["committed_sheets"][0].as_u64().unwrap();

    // Undo with valid plan_token succeeds.
    let undo_dry = call_ok(&root, "undo", json!({ "sheets": [s2], "dry_run": true }));
    let undo_tok = undo_dry["plan_token"].as_str().unwrap().to_owned();
    assert!(undo_tok.starts_with("tplan-"), "{undo_dry}");
    call_ok(
        &root,
        "undo",
        json!({ "sheets": [s2], "plan_token": undo_tok }),
    );
    assert_eq!(std::fs::read_to_string(root.join("doc.txt")).unwrap(), "v1\n");

    // Dry-run redo captures token, then direct un-reconciled disk write causes DRIFT on execute.
    let redo_dry = call_ok(&root, "redo", json!({ "sheets": [s2], "dry_run": true }));
    let redo_tok = redo_dry["plan_token"].as_str().unwrap().to_owned();
    assert!(redo_tok.starts_with("tplan-"), "{redo_dry}");

    std::fs::write(root.join("doc.txt"), "drifted on disk\n").unwrap();
    let redo_err = call_err(
        &root,
        "redo",
        json!({ "sheets": [s2], "plan_token": redo_tok }),
    );
    assert_eq!(redo_err.code, codes::DRIFT, "{redo_err:?}");
    assert_eq!(
        redo_err.data.as_ref().unwrap()["stale_plan"],
        json!(true),
        "{redo_err:?}"
    );
    assert_eq!(
        std::fs::read_to_string(root.join("doc.txt")).unwrap(),
        "drifted on disk\n"
    );
    let log_after_drift = call_ok(&root, "log", json!({ "path": "doc.txt" }));
    let s2_entry = log_after_drift["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["kind"] == "sheet" && e["lsn"] == json!(s2))
        .expect("s2 in log");
    assert_eq!(s2_entry["on"], json!(false), "stale redo must not re-enable s2");

    // Rewind with valid plan_token succeeds, while stale token after timeline change fails with DRIFT.
    std::fs::write(root.join("doc.txt"), "v3\n").unwrap();
    call_ok(&root, "reconcile", json!({}));

    let rew_dry = call_ok(&root, "rewind", json!({ "lsn": lsn1, "dry_run": true }));
    let rew_tok = rew_dry["plan_token"].as_str().unwrap().to_owned();
    assert!(rew_tok.starts_with("tplan-"), "{rew_dry}");
    call_ok(
        &root,
        "rewind",
        json!({ "lsn": lsn1, "plan_token": rew_tok }),
    );
    assert_eq!(std::fs::read_to_string(root.join("doc.txt")).unwrap(), "v1\n");

    std::fs::write(root.join("doc.txt"), "v4\n").unwrap();
    call_ok(&root, "reconcile", json!({}));
    let rew_dry2 = call_ok(&root, "rewind", json!({ "lsn": lsn1, "dry_run": true }));
    let rew_tok2 = rew_dry2["plan_token"].as_str().unwrap().to_owned();

    // Advance timeline independently before executing rewind with rew_tok2.
    std::fs::write(root.join("other.txt"), "timeline shifted\n").unwrap();
    let rec_other = call_ok(&root, "reconcile", json!({}));
    let lsn_before_stale = rec_other["last_lsn"].as_u64().unwrap();

    let rew_err = call_err(
        &root,
        "rewind",
        json!({ "lsn": lsn1, "plan_token": rew_tok2 }),
    );
    assert_eq!(rew_err.code, codes::DRIFT, "{rew_err:?}");
    assert_eq!(
        rew_err.data.as_ref().unwrap()["stale_plan"],
        json!(true),
        "{rew_err:?}"
    );
    assert_eq!(std::fs::read_to_string(root.join("doc.txt")).unwrap(), "v4\n");
    assert_eq!(
        call_ok(&root, "status", json!({}))["last_lsn"],
        json!(lsn_before_stale)
    );

    drop(daemon);
}

#[test]
fn hybrid_view_leases_disconnect_and_ttl_expiry() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("seed.txt"), "base\n").unwrap();

    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    call_ok(&root, "reconcile", json!({}));

    let mut client = PersistentClient::connect(&root).unwrap();
    let spawn_conn = client
        .view(&ViewParams {
            name: Some("leased-conn".into()),
            no_git_worktree: Some(true),
            policy: Some("temporary".into()),
            owner_pid: Some(std::process::id()),
            lease_id: Some("lease-c1".into()),
            lease_ttl_s: Some(30),
            bind_connection: Some(true),
            disconnect_grace_s: Some(0),
            ..ViewParams::new("spawn")
        })
        .unwrap();
    let conn_view_root = Path::new(
        spawn_conn.view.as_ref().unwrap()["root"]
            .as_str()
            .unwrap(),
    )
    .to_path_buf();
    std::fs::write(conn_view_root.join("leased_work.txt"), "LEASED_CONN_HISTORY\n").unwrap();

    let orph_active = call_ok(&root, "view", json!({ "action": "orphans" }));
    let blocked_entry = orph_active["blocked"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == "leased-conn")
        .expect("leased-conn must be blocked while lease active");
    assert!(
        blocked_entry["block_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r == "owner_lease_active"),
        "{blocked_entry}"
    );

    let renewed = client
        .view(&ViewParams {
            name: Some("leased-conn".into()),
            lease_id: Some("lease-c1".into()),
            lease_ttl_s: Some(30),
            ..ViewParams::new("renew_lease")
        })
        .unwrap();
    assert_eq!(renewed.lease_id.as_deref(), Some("lease-c1"));

    // Disconnect PersistentClient without killing current test PID.
    drop(client);

    wait_until(
        || {
            let orph = call_ok(&root, "view", json!({ "action": "orphans" }));
            orph["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| {
                    v["name"] == "leased-conn"
                        && v["safe_to_reap"] == json!(true)
                        && v["owner_liveness"] == json!("alive")
                })
        },
        SETTLE,
        "leased-conn disconnect grace expiry",
    );

    let clean_conn = call_ok(
        &root,
        "view",
        json!({ "action": "cleanup", "names": ["leased-conn"] }),
    );
    let cleaned = clean_conn["cleaned"].as_array().unwrap();
    assert_eq!(cleaned.len(), 1, "{clean_conn}");
    assert_eq!(cleaned[0]["name"], json!("leased-conn"));
    assert_eq!(cleaned[0]["history_retained"], json!(true));
    assert!(!conn_view_root.exists());

    let gr = call_ok(
        &root,
        "grep",
        json!({ "pattern": "LEASED_CONN_HISTORY", "history": true }),
    );
    assert_eq!(gr["count"], json!(1), "{gr}");

    // TTL expiry without bind_connection while owner_pid remains alive.
    let spawn_ttl = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "leased-ttl",
            "no_git_worktree": true,
            "policy": "temporary",
            "owner_pid": std::process::id(),
            "lease_ttl_s": 1,
            "bind_connection": false,
        }),
    );
    let ttl_view_root = Path::new(spawn_ttl["view"]["root"].as_str().unwrap()).to_path_buf();

    let orph_ttl_active = call_ok(&root, "view", json!({ "action": "orphans" }));
    assert!(
        orph_ttl_active["blocked"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["name"] == "leased-ttl"
                && v["block_reasons"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r == "owner_lease_active")),
        "{orph_ttl_active}"
    );

    thread::sleep(Duration::from_millis(1200));
    wait_until(
        || {
            let orph = call_ok(&root, "view", json!({ "action": "orphans" }));
            orph["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| {
                    v["name"] == "leased-ttl"
                        && v["safe_to_reap"] == json!(true)
                        && v["owner_liveness"] == json!("alive")
                })
        },
        SETTLE,
        "leased-ttl expiry",
    );

    let clean_ttl = call_ok(
        &root,
        "view",
        json!({ "action": "cleanup", "names": ["leased-ttl"] }),
    );
    assert_eq!(clean_ttl["cleaned"].as_array().unwrap().len(), 1);
    assert!(!ttl_view_root.exists());

    drop(daemon);
}

#[test]
fn reconcile_uniform_result_and_persistent_client_pipelining() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("seed.txt"), "init\n").unwrap();

    init_store(&root);
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);

    let mut client = PersistentClient::connect(&root).unwrap();

    std::fs::write(root.join("alpha.txt"), "alpha 1\n").unwrap();
    std::fs::write(root.join("beta.txt"), "beta 1\n").unwrap();
    let raw_rec: Value = client
        .call_method("reconcile", &EmptyParams::default())
        .unwrap();
    let rec: ReconcileResult = serde_json::from_value(raw_rec).unwrap();
    assert_eq!(rec.backend, "watcher");
    assert!(rec.lsn_before < rec.last_lsn, "{rec:?}");
    assert!(rec.events > 0, "{rec:?}");
    assert!(rec.commits > 0, "{rec:?}");
    assert!(!rec.committed_sheets.is_empty(), "{rec:?}");

    // Pipeline repeated status, chapter, log, diff, and reconcile calls over the same connection.
    for round in 0..3 {
        let fname = format!("pipe_{round}.txt");
        let ch_label = format!("pipe-ch-{round}");
        std::fs::write(root.join(&fname), format!("round {round}\n")).unwrap();

        let r = client.reconcile().unwrap();
        assert_eq!(r.backend, "watcher");
        assert!(r.lsn_before < r.last_lsn, "{r:?}");
        assert!(r.events > 0, "{r:?}");
        assert!(r.commits > 0, "{r:?}");
        assert!(!r.committed_sheets.is_empty(), "{r:?}");

        let st = client.status(&StatusParams::default()).unwrap();
        assert_eq!(st.last_lsn, r.last_lsn);

        let mut cp = ChapterParams::new(&ch_label);
        cp.metadata = Some(BTreeMap::from([("round".into(), round.to_string())]));
        let sheaf_protocol::ChapterResult::Stamp { chapter, .. } = client.chapter(&cp).unwrap()
        else { panic!("expected a chapter stamp") };
        assert_eq!(chapter.label, ch_label);

        let lg = client.log(&LogParams::default()).unwrap();
        assert!(
            lg.entries
                .iter()
                .any(|e| e["kind"] == "chapter" && e["label"] == ch_label),
            "{lg:?}"
        );

        let df: Value = client.call_method("diff", &DiffParams::default()).unwrap();
        assert!(
            df["files"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["path"] == fname),
            "{df}"
        );
    }

    drop(client);
    drop(daemon);
}

#[test]
fn wave3_spawn_dry_run_apply_paths_view_actor_and_hierarchy() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("edit_me.txt"), "base\n").unwrap();
    std::fs::write(root.join("drop_me.txt"), "gone soon\n").unwrap();
    std::fs::write(root.join("rename_me.txt"), "move me\n").unwrap();
    std::fs::write(root.join("other.txt"), "untouched\n").unwrap();

    init_store(&root);
    // Restrict agents strictly to `self` so View actor propagation & hierarchy are tested end-to-end.
    std::fs::write(
        root.join(".sheaf/config.toml"),
        "[agents]\nmay_undo_actors = [\"self\"]\n",
    )
    .unwrap();
    let daemon = spawn_daemon(&root);
    wait_daemon(&root);
    wait_until(|| watching(&root) >= 4, SETTLE, "initial import wave3");

    // #39: view spawn --dry-run creates no directory, no view list entry, and no WAL ViewSpawn.
    let dry_spawn = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "ghost-v",
            "dry_run": true,
            "no_git_worktree": true,
            "caller_actor": "agent/s1",
            "child": "w1",
            "session": "agent/s1",
            "enforce_agent_policy": true
        }),
    );
    assert_eq!(dry_spawn["dry_run"], json!(true), "{dry_spawn}");
    assert_eq!(dry_spawn["preview"]["name"], json!("ghost-v"));
    assert_eq!(dry_spawn["preview"]["actor"], json!("agent/s1.w1"));
    assert_eq!(dry_spawn["preview"]["git_mode"], json!("stub_boundary"));
    assert_eq!(dry_spawn["preview"]["file_count"], json!(4));
    let ghost_root = Path::new(dry_spawn["preview"]["view_root"].as_str().unwrap());
    assert!(!ghost_root.exists(), "dry-run spawn must not create dir");
    let listed = call_ok(&root, "view", json!({ "action": "list" }));
    assert!(listed["views"].as_array().unwrap().is_empty(), "{listed}");

    // #43: spawn real child View under parent `agent/s1` with `child: "w1"`.
    let ch = call_ok(
        &root,
        "chapter",
        json!({
            "label": "s1-turn",
            "scope": "actor:agent/s1"
        }),
    );
    assert!(ch["chapter"]["label"] == "s1-turn", "{ch}");

    let sp = call_ok(
        &root,
        "view",
        json!({
            "action": "spawn",
            "name": "worker-v",
            "no_git_worktree": true,
            "caller_actor": "agent/s1",
            "child": "w1",
            "session": "agent/s1",
            "enforce_agent_policy": true
        }),
    );
    assert_eq!(sp["view"]["actor"], json!("agent/s1.w1"), "{sp}");
    let v_root = Path::new(sp["view"]["root"].as_str().unwrap()).to_path_buf();

    // Perform modify + unlink + rename + create inside the View.
    std::fs::write(v_root.join("edit_me.txt"), "base\nchild edit\n").unwrap();
    std::fs::remove_file(v_root.join("drop_me.txt")).unwrap();
    std::fs::rename(v_root.join("rename_me.txt"), v_root.join("renamed.txt")).unwrap();
    std::fs::write(v_root.join("created.txt"), "brand new token_w3\n").unwrap();

    // #42: verify --view preserves the View's immutable actor when syncing.
    let ver = call_ok(
        &root,
        "verify",
        json!({ "view": "worker-v", "command": "true" }),
    );
    assert_eq!(ver["result"]["passed"], json!(true), "{ver}");

    // #40: view apply --dry-run populates files[].path for newly created files matching writes[].
    let dry_apply = call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "worker-v",
            "dry_run": true,
            "caller_actor": "agent/s1",
            "session": "agent/s1",
            "enforce_agent_policy": true
        }),
    );
    assert_eq!(dry_apply["dry_run"], json!(true), "{dry_apply}");
    let files = dry_apply["files"].as_array().expect("dry-run files array");
    assert!(
        files.iter().any(|f| f["path"] == json!("created.txt")),
        "expected created.txt in dry-run files[]: {dry_apply}"
    );
    let writes = dry_apply["writes"].as_array().expect("dry-run writes array");
    assert!(
        writes.iter().any(|w| w["path"] == json!("created.txt")),
        "expected created.txt in dry-run writes[]: {dry_apply}"
    );

    // #42 & #43: unrelated actor cannot apply `agent/s1.w1`'s View under `may_undo_actors=["self"]`.
    let denied = call_err(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "worker-v",
            "caller_actor": "agent/other",
            "session": "agent/other",
            "enforce_agent_policy": true
        }),
    );
    assert!(
        denied.message.to_lowercase().contains("authoriz")
            || denied.message.to_lowercase().contains("actor")
            || denied.code.to_lowercase().contains("authoriz"),
        "expected auth refusal, got: {denied:?}"
    );

    // Parent `agent/s1` CAN apply modify + unlink + rename + create under `self`.
    call_ok(
        &root,
        "view",
        json!({
            "action": "apply",
            "name": "worker-v",
            "caller_actor": "agent/s1",
            "session": "agent/s1",
            "enforce_agent_policy": true
        }),
    );
    assert_eq!(std::fs::read_to_string(root.join("edit_me.txt")).unwrap(), "base\nchild edit\n");
    assert!(!root.join("drop_me.txt").exists());
    assert!(!root.join("rename_me.txt").exists());
    assert_eq!(std::fs::read_to_string(root.join("renamed.txt")).unwrap(), "move me\n");
    assert_eq!(std::fs::read_to_string(root.join("created.txt")).unwrap(), "brand new token_w3\n");

    // #43: log --actor agent/s1 matches child `agent/s1.w1` sheets and dirops.
    let lg = call_ok(&root, "log", json!({ "actor": "agent/s1" }));
    let entries = lg["entries"].as_array().unwrap();
    assert!(
        entries.iter().any(|e| e["kind"] == "sheet" && e["actor"] == "agent/s1.w1"),
        "expected child sheet in parent actor log: {lg}"
    );
    assert!(
        entries.iter().any(|e| e["kind"] == "dirop" && e["actor"] == "agent/s1.w1"),
        "expected child dirop in parent actor log: {lg}"
    );
    let lg_other = call_ok(&root, "log", json!({ "actor": "agent/other" }));
    assert!(lg_other["entries"].as_array().unwrap().is_empty(), "{lg_other}");

    // #43: grep --actor agent/s1 matches child `agent/s1.w1` content.
    let gr = call_ok(&root, "grep", json!({ "pattern": "token_w3", "actor": "agent/s1" }));
    assert!(!gr["matches"].as_array().unwrap().is_empty(), "{gr}");
    let gr_other = call_ok(&root, "grep", json!({ "pattern": "token_w3", "actor": "agent/other" }));
    assert!(gr_other["matches"].as_array().unwrap().is_empty(), "{gr_other}");

    // #43: parent chapter undo with --actor agent/s1 rolls back child edits while preserving unrelated edits.
    call_ok(
        &root,
        "undo",
        json!({
            "chapter": "s1-turn",
            "actor": "agent/s1",
            "caller_actor": "agent/s1",
            "session": "agent/s1",
            "enforce_agent_policy": true
        }),
    );
    assert_eq!(std::fs::read_to_string(root.join("edit_me.txt")).unwrap(), "base\n");
    assert!(root.join("drop_me.txt").exists());
    assert!(root.join("rename_me.txt").exists());
    assert!(!root.join("created.txt").exists());

    drop(daemon);
}
