#![cfg(target_os = "linux")]

//! Focused, CLI-independent daemon end-to-end tests: initial import,
//! offline changes, restart persistence, stale-socket cleanup, undo/redo/
//! rewind, structured errors, and the version handshake.
//!
//! Every test runs against an isolated temporary repo (its own store,
//! socket, and lock). The daemon is the real `sheafd` binary
//! (`CARGO_BIN_EXE_sheafd`); front-end code is never involved. Tests are
//! written to be run on the verification host, not here.

use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sheaf_protocol::{Request, Response, RpcError, call, codes};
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