//! End-to-end Windows NTFS daemon tests driving [`sheafd::Runtime`] over
//! v2 Named Pipe RPCs (milestones W3 + W4).

#![cfg(windows)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sheaf_protocol::{
    PROTOCOL_VERSION, Request, RpcError, call, codes, endpoint_file_path, probe_endpoint_absent,
};
use sheaf_store::fs::RealFs;
use sheaf_store::store::Store;
use sheafd::error::DaemonError;
use sheafd::{BackendChoice, Runtime};

static REQ_ID: AtomicU64 = AtomicU64::new(1);

fn next_id() -> u64 {
    REQ_ID.fetch_add(1, Ordering::Relaxed)
}

struct DaemonGuard {
    root: PathBuf,
    handle: Option<JoinHandle<Result<(), DaemonError>>>,
}

impl DaemonGuard {
    fn start(root: &Path) -> Self {
        let runtime =
            Runtime::startup(root.to_path_buf(), BackendChoice::Watcher).expect("daemon startup");
        let handle = thread::Builder::new()
            .name("test-sheafd".to_owned())
            .spawn(move || {
                let mut rt = runtime;
                let res = rt.event_loop();
                rt.finish();
                res
            })
            .expect("spawn daemon thread");
        Self {
            root: root.to_path_buf(),
            handle: Some(handle),
        }
    }

    fn rpc(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        let req = Request::new(next_id(), method, params);
        let resp = call(&self.root, &req).expect("named pipe transport call");
        assert_eq!(resp.version, PROTOCOL_VERSION);
        match resp.error {
            Some(err) => Err(err),
            None => Ok(resp.result.expect("success response result")),
        }
    }

    fn rpc_ok(&self, method: &str, params: Value) -> Value {
        self.rpc(method, params)
            .unwrap_or_else(|err| panic!("RPC {method} failed unexpectedly: {err:?}"))
    }

    fn shutdown(mut self) {
        let _ = self.rpc_ok("shutdown", json!({}));
        if let Some(handle) = self.handle.take() {
            let res = handle.join().expect("daemon thread join");
            res.expect("daemon event_loop exit");
        }
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = call(&self.root, &Request::new(next_id(), "shutdown", json!({})));
            let _ = handle.join();
        }
    }
}

fn wait_for_lsn_advance(daemon: &DaemonGuard, min_lsn: u64) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let status = daemon.rpc_ok("status", json!({}));
        if status["last_lsn"].as_u64().unwrap_or(0) > min_lsn {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for last_lsn > {min_lsn}; latest status={status}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn daemon_capture_undo_redo_rewind_and_chapter_on_ntfs() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("repo");
    fs::create_dir_all(root.join("src")).unwrap();
    let app_path = root.join("src").join("app.txt");
    fs::write(&app_path, "v1\n").unwrap();
    Store::init(Arc::new(RealFs), root.clone()).unwrap();

    let daemon = DaemonGuard::start(&root);
    let status0 = daemon.rpc_ok("status", json!({}));
    assert_eq!(status0["backend"], json!("watcher"));
    assert_eq!(status0["enrolled"], json!(true));
    assert!(status0["watching"].as_u64().unwrap_or(0) >= 1);
    let initial_lsn = status0["last_lsn"].as_u64().unwrap();

    // Edit tracked file; automatic watcher poll captures the change on NTFS.
    fs::write(&app_path, "v2\n").unwrap();
    let status1 = wait_for_lsn_advance(&daemon, initial_lsn);
    assert!(status1["capture"]["commits"].as_u64().unwrap_or(0) >= 1);

    let cp = daemon.rpc_ok("chapter", json!({ "label": "cp1" }));
    assert_eq!(cp["chapter"]["label"], json!("cp1"));

    let log = daemon.rpc_ok("log", json!({}));
    let entries = log["entries"].as_array().expect("log entries array");
    let sheet_lsn = entries
        .iter()
        .find(|entry| {
            entry["kind"] == "sheet"
                && entry["path"] == "src/app.txt"
                && entry["on"] == true
                && entry["lsn"].as_u64().unwrap_or(0) > initial_lsn
        })
        .and_then(|entry| entry["lsn"].as_u64())
        .expect("captured sheet for src/app.txt v2 edit");

    let diff = daemon.rpc_ok("diff", json!({ "from": initial_lsn }));
    let files = diff["files"].as_array().expect("diff files array");
    assert!(
        files
            .iter()
            .any(|f| f["path"] == "src/app.txt" && f["changed"] == true),
        "diff did not include changed src/app.txt: {diff}"
    );

    // Undo -> Redo -> Rewind roundtrip via mutation_barrier + guarded displacement.
    daemon.rpc_ok("undo", json!({ "sheets": [sheet_lsn] }));
    assert_eq!(fs::read_to_string(&app_path).unwrap(), "v1\n");

    daemon.rpc_ok("redo", json!({ "sheets": [sheet_lsn] }));
    assert_eq!(fs::read_to_string(&app_path).unwrap(), "v2\n");

    daemon.rpc_ok("rewind", json!({ "lsn": initial_lsn }));
    assert_eq!(fs::read_to_string(&app_path).unwrap(), "v1\n");

    // `up` requires dynamically installed WinFsp on Windows; returns UNSUPPORTED when
    // absent or mounts WinFsp Tier F cleanly when present.
    if let Err(err) = sheaf_capture::winfsp::probe_winfsp() {
        let up_err = daemon
            .rpc("up", json!({}))
            .expect_err("up must fail with UNSUPPORTED when WinFsp is not installed");
        assert_eq!(up_err.code, codes::UNSUPPORTED, "err={err}");
        assert!(
            up_err.message.contains("WinFsp"),
            "unexpected up error: {}",
            up_err.message
        );
    } else {
        let up_res = daemon.rpc_ok("up", json!({}));
        assert_eq!(up_res["backend"], json!("winfsp"));
        assert_eq!(up_res["mounted"], json!(true));
        let down_res = daemon.rpc_ok("down", json!({}));
        assert_eq!(down_res["backend"], json!("watcher"));
        assert_eq!(down_res["unmounted"], json!(true));
    }

    daemon.shutdown();
}

#[test]
fn daemon_volatile_ring_recover_and_view_lifecycle_on_ntfs() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    fs::write(root.join(".gitignore"), "*.env\n").unwrap();
    fs::write(root.join(".env"), "SECRET=42\n").unwrap();
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::write(root.join("sub").join("local.env"), "NESTED=99\n").unwrap();
    fs::write(root.join("hello.txt"), "v1\n").unwrap();
    Store::init(Arc::new(RealFs), root.clone()).unwrap();

    let daemon = DaemonGuard::start(&root);

    let env_rec = daemon.rpc_ok("recover", json!({ "path": ".env" }));
    assert_eq!(env_rec["source"], json!("volatile_ring"));
    assert_eq!(env_rec["text"], json!("SECRET=42\n"));

    let nested_rec = daemon.rpc_ok("recover", json!({ "path": "sub/local.env" }));
    assert_eq!(nested_rec["source"], json!("volatile_ring"));
    assert_eq!(nested_rec["text"], json!("NESTED=99\n"));

    // Overlay View lifecycle on NTFS.
    let spawn = daemon.rpc_ok(
        "view",
        json!({ "action": "spawn", "name": "v1", "no_git_worktree": true }),
    );
    let view_root = PathBuf::from(
        spawn["view"]["root"]
            .as_str()
            .expect("spawn view.root string"),
    );
    assert_eq!(
        fs::read_to_string(view_root.join("hello.txt")).unwrap(),
        "v1\n"
    );

    fs::write(view_root.join("hello.txt"), "v2-from-view\n").unwrap();

    let view_diff = daemon.rpc_ok("view", json!({ "action": "diff", "name": "v1" }));
    let view_files = view_diff["files"].as_array().expect("view diff files");
    assert!(
        view_files
            .iter()
            .any(|f| f["path"] == "hello.txt" && f["changed"] == true),
        "view diff missing hello.txt change: {view_diff}"
    );

    daemon.rpc_ok("view", json!({ "action": "apply", "name": "v1" }));
    assert_eq!(
        fs::read_to_string(root.join("hello.txt")).unwrap(),
        "v2-from-view\n"
    );

    let drop_res = daemon.rpc_ok("view", json!({ "action": "drop", "name": "v1" }));
    assert_eq!(drop_res["dropped"], json!(true));
    assert!(!view_root.exists());

    daemon.shutdown();
}

#[test]
fn daemon_shutdown_lock_exclusivity_and_offline_restart_on_ntfs() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let note_path = root.join("note.txt");
    fs::write(&note_path, "before\n").unwrap();
    Store::init(Arc::new(RealFs), root.clone()).unwrap();

    let daemon = DaemonGuard::start(&root);
    let before_lsn = daemon.rpc_ok("status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();

    // Concurrent startup against the live LockFileEx lock fails immediately.
    let err = match Runtime::startup(root.clone(), BackendChoice::Watcher) {
        Ok(_) => panic!("second daemon startup must fail under held WriterLock"),
        Err(err) => err,
    };
    assert!(
        matches!(err, DaemonError::AlreadyRunning { .. }),
        "expected AlreadyRunning, got {err:?}"
    );

    daemon.shutdown();
    assert!(probe_endpoint_absent(&root));
    assert!(!endpoint_file_path(&root).exists());

    // Edit while daemon is offline, then verify startup/reconcile catches it.
    fs::write(&note_path, "offline-edit\n").unwrap();

    let restarted = DaemonGuard::start(&root);
    restarted.rpc_ok("reconcile", json!({}));

    let log = restarted.rpc_ok("log", json!({}));
    assert!(
        log["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| {
                e["kind"] == "sheet"
                    && e["path"] == "note.txt"
                    && e["lsn"].as_u64().unwrap_or(0) > before_lsn
            }),
        "expected post-restart sheet for offline note.txt edit in log: {log}"
    );

    let diff = restarted.rpc_ok("diff", json!({ "from": before_lsn }));
    let files = diff["files"].as_array().expect("diff files array");
    let note_diff = files
        .iter()
        .find(|f| f["path"] == "note.txt")
        .expect("note.txt in offline diff");
    assert_eq!(note_diff["before"]["text"], json!("before\n"));
    assert_eq!(note_diff["after"]["text"], json!("offline-edit\n"));

    restarted.shutdown();
}
