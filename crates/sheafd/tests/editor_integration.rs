#![cfg(target_os = "linux")]

//! End-to-end integration tests for editor integration RPCs:
//! - §4.7 `dirty_buffers` hazard detection on `undo`, `redo`, and `rewind`
//! - §4.8 `draft` pre-save buffer capture (`put`, `list`, `get`, `clear`)

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use sheaf_protocol::{call, codes, Request, Response, RpcError};
use sheaf_store::fs::RealFs;
use sheaf_store::store::Store;
use tempfile::TempDir;

const SETTLE: Duration = Duration::from_secs(20);

struct DaemonGuard(Child);

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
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

fn wait_until(mut cond: impl FnMut() -> bool, timeout: Duration, label: &str) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if cond() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {label}");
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
        Ok(resp) => panic!("{method} unexpectedly succeeded: {resp:?}"),
        Err(err) => panic!("{method} transport failed: {err}"),
    }
}

fn wait_daemon(root: &Path) {
    wait_until(
        || matches!(call(root, &Request::new(1, "status", json!({}))), Ok(Response { error: None, .. })),
        SETTLE,
        "daemon readiness",
    );
}

#[test]
fn dirty_buffer_blocks_undo_and_rewind_until_cleared_or_forced() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    std::fs::write(root.join("app.rs"), "fn main() { println!(\"v1\"); }\n").unwrap();
    Store::init(Arc::new(RealFs), root).unwrap();

    let _daemon = spawn_daemon(root);
    wait_daemon(root);

    // Wait for initial import to be visible.
    wait_until(
        || call_ok(root, "status", json!({}))["watching"].as_u64() == Some(1),
        SETTLE,
        "initial import",
    );
    let lsn_v1 = call_ok(root, "status", json!({}))["last_lsn"].as_u64().unwrap();

    // Register VS Code session and create a second Sheet on app.rs.
    let reg = call_ok(
        root,
        "register_session",
        json!({ "session": "vscode-test-1", "actor": "human/vscode" }),
    );
    assert_eq!(reg["actor"], "human/vscode");

    std::fs::write(root.join("app.rs"), "fn main() { println!(\"v2\"); }\n").unwrap();
    wait_until(
        || call_ok(root, "status", json!({}))["last_lsn"].as_u64().unwrap() > lsn_v1,
        SETTLE,
        "v2 capture",
    );

    // Report app.rs as dirty in the editor.
    let dirty_res = call_ok(
        root,
        "dirty_buffers",
        json!({ "session": "vscode-test-1", "paths": ["app.rs"] }),
    );
    assert_eq!(dirty_res["dirty_count"], 1);

    let status = call_ok(root, "status", json!({}));
    assert_eq!(status["dirty_buffers"].as_array().unwrap().len(), 1);
    assert_eq!(status["dirty_buffers"][0]["path"], "app.rs");

    // Dry-run undo should surface dirty_buffer_hazards without failing.
    let log = call_ok(root, "log", json!({ "path": "app.rs" }));
    let latest_sheet = log["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["kind"] == "sheet" && e["on"] == true)
        .unwrap()["lsn"]
        .as_u64()
        .unwrap();

    let preview = call_ok(
        root,
        "undo",
        json!({ "sheets": [latest_sheet], "dry_run": true }),
    );
    assert_eq!(preview["dirty_buffer_hazards"].as_array().unwrap().len(), 1);

    // Live undo without force must be rejected with DirtyBuffer hazard.
    let err = call_err(root, "undo", json!({ "sheets": [latest_sheet] }));
    assert_eq!(err.code, codes::REJECTED);
    let hazards = err.data.as_ref().unwrap()["hazards"].as_array().unwrap();
    assert_eq!(hazards[0]["kind"], "dirty_buffer");
    assert_eq!(hazards[0]["path"], "app.rs");
    assert_eq!(hazards[0]["session"], "vscode-test-1");
    assert!(std::fs::read_to_string(root.join("app.rs")).unwrap().contains("v2"));

    // Live rewind without force must also be rejected.
    let rw_err = call_err(root, "rewind", json!({ "lsn": lsn_v1 }));
    assert_eq!(rw_err.code, codes::REJECTED);

    // With force: true, undo succeeds.
    let _ = call_ok(
        root,
        "undo",
        json!({ "sheets": [latest_sheet], "force": true }),
    );
    assert!(std::fs::read_to_string(root.join("app.rs")).unwrap().contains("v1"));

    // Clearing dirty buffers allows redo without force.
    call_ok(
        root,
        "dirty_buffers",
        json!({ "session": "vscode-test-1", "paths": [] }),
    );
    let _ = call_ok(root, "redo", json!({ "sheets": [latest_sheet] }));
    assert!(std::fs::read_to_string(root.join("app.rs")).unwrap().contains("v2"));

    // Clean shutdown.
    let _ = call_ok(root, "shutdown", json!({}));
}

#[test]
fn draft_capture_roundtrip_does_not_advance_wal() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    std::fs::write(root.join("notes.md"), "# initial\n").unwrap();
    Store::init(Arc::new(RealFs), root).unwrap();

    let _daemon = spawn_daemon(root);
    wait_daemon(root);
    wait_until(
        || call_ok(root, "status", json!({}))["watching"].as_u64() == Some(1),
        SETTLE,
        "initial import",
    );

    let lsn_before = call_ok(root, "status", json!({}))["last_lsn"].as_u64().unwrap();

    let put1 = call_ok(
        root,
        "draft",
        json!({
            "action": "put",
            "session": "vscode-draft-1",
            "path": "notes.md",
            "text": "# initial\nunsaved line 1\n",
            "version": 1
        }),
    );
    assert_eq!(put1["draft"]["count"], 1);

    let put2 = call_ok(
        root,
        "draft",
        json!({
            "action": "put",
            "session": "vscode-draft-1",
            "path": "notes.md",
            "text": "# initial\nunsaved line 1\nunsaved line 2\n",
            "version": 2
        }),
    );
    assert_eq!(put2["draft"]["count"], 2);

    // WAL LSN must not advance for volatile pre-save drafts.
    let lsn_after = call_ok(root, "status", json!({}))["last_lsn"].as_u64().unwrap();
    assert_eq!(lsn_before, lsn_after);

    let listed = call_ok(root, "draft", json!({ "action": "list", "path": "notes.md" }));
    assert_eq!(listed["drafts"].as_array().unwrap().len(), 1);
    assert_eq!(listed["drafts"][0]["count"], 2);

    let latest = call_ok(
        root,
        "draft",
        json!({ "action": "get", "path": "notes.md", "session": "vscode-draft-1", "index": 0 }),
    );
    assert!(latest["draft"]["text"].as_str().unwrap().contains("unsaved line 2"));

    let prev = call_ok(
        root,
        "draft",
        json!({ "action": "get", "path": "notes.md", "session": "vscode-draft-1", "index": 1 }),
    );
    assert!(!prev["draft"]["text"].as_str().unwrap().contains("unsaved line 2"));

    let cleared = call_ok(
        root,
        "draft",
        json!({ "action": "clear", "session": "vscode-draft-1", "path": "notes.md" }),
    );
    assert_eq!(cleared["removed"], 1);

    let after_clear = call_ok(root, "draft", json!({ "action": "list" }));
    assert!(after_clear["drafts"].as_array().unwrap().is_empty());

    let _ = call_ok(root, "shutdown", json!({}));
}
