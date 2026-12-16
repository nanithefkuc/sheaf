//! Windows Tier F WinFsp ABI, ledger crash-recovery, and live NTFS WinFsp
//! integration tests (milestone W5).
//!
//! Two suites in one file:
//! - Always-run tests verify WinFsp v2.2 ABI layout/probe behavior and external
//!   `InPlaceLease` / CRC32C ledger crash recovery + foreign-directory refusal
//!   without needing WinFsp installed (Phase A).
//! - Live mount tests exercise WinFsp v2.2 when installed, and skip cleanly if
//!   `probe_winfsp()` reports absent UNLESS `SHEAF_REQUIRE_WINFSP=1` (Phase B),
//!   in which case absence is a hard test failure.

#![cfg(windows)]

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sheaf_capture::winfsp::abi::{
    FspFileSystem, FspFileSystemInterface, FspFsctlDirInfo, FspFsctlFileInfo, FspFsctlNotifyInfo,
    FspFsctlOpenFileInfo, FspFsctlVolumeInfo, FspFsctlVolumeParams,
};
use sheaf_capture::winfsp::{WinFspError, probe_winfsp};
use sheaf_protocol::{
    MOUNT_DESCRIPTOR_FILE, PROTOCOL_VERSION, Request, RpcError, call, probe_endpoint_absent,
    resolve_mount_backing_root,
};
use sheaf_store::fs::RealFs;
use sheaf_store::store::Store;
use sheafd::error::DaemonError;
use sheafd::mount_windows::{
    InPlaceLease, MountPhase, has_unresolved_ledger, inspect_mount_health, ledger_dir_for_root,
    read_latest_ledger, recover_in_place_mount, strip_verbatim_prefix, write_ledger_slot,
};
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
            .name("test-winfsp-sheafd".to_owned())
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

fn require_live_winfsp() -> bool {
    let required = std::env::var("SHEAF_REQUIRE_WINFSP")
        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    match probe_winfsp() {
        Ok(ver) => {
            assert!(
                ver.dll_path.is_file(),
                "WinFsp reported installed at {}, but file does not exist",
                ver.dll_path.display()
            );
            true
        }
        Err(err) => {
            if required {
                panic!("SHEAF_REQUIRE_WINFSP=1 requires WinFsp, but probe_winfsp failed: {err}");
            }
            eprintln!("SKIPPING live WinFsp test (WinFsp not installed): {err}");
            false
        }
    }
}

fn wait_for_sheet(daemon: &DaemonGuard, rel_path: &str, min_lsn: u64) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let log = daemon.rpc_ok("log", json!({ "path": rel_path }));
        if let Some(lsn) = log["entries"]
            .as_array()
            .and_then(|entries| {
                entries.iter().find_map(|e| {
                    if e["kind"] == "sheet"
                        && e["path"] == rel_path
                        && e["on"] == true
                        && e["lsn"].as_u64().unwrap_or(0) > min_lsn
                    {
                        e["lsn"].as_u64()
                    } else {
                        None
                    }
                })
            })
        {
            return lsn;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for sheet on {rel_path} > lsn {min_lsn}; latest log={log}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_dirop_move(daemon: &DaemonGuard, rel_path: &str, min_lsn: u64) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let log = daemon.rpc_ok("log", json!({ "path": rel_path }));
        if let Some(lsn) = log["entries"].as_array().and_then(|entries| {
            entries.iter().find_map(|e| {
                if e["kind"] == "dirop"
                    && e["path"] == rel_path
                    && e["op"] == "move"
                    && e["lsn"].as_u64().unwrap_or(0) > min_lsn
                {
                    e["lsn"].as_u64()
                } else {
                    None
                }
            })
        }) {
            return lsn;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for dirop move on {rel_path} > lsn {min_lsn}; latest log={log}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn wait_for_remove(daemon: &DaemonGuard, rel_path: &str, min_lsn: u64) -> u64 {
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let log = daemon.rpc_ok("log", json!({ "path": rel_path }));
        if let Some(lsn) = log["entries"]
            .as_array()
            .and_then(|entries| {
                entries.iter().find_map(|e| {
                    if e["kind"] == "dirop"
                        && e["path"] == rel_path
                        && e["lsn"].as_u64().unwrap_or(0) > min_lsn
                    {
                        e["lsn"].as_u64()
                    } else {
                        None
                    }
                })
            })
        {
            return lsn;
        }
        // Fallback: check diff against base if remove was recorded via sheet or dirop.
        let diff = daemon.rpc_ok("diff", json!({ "from": min_lsn }));
        if diff["files"]
            .as_array()
            .is_some_and(|fs| fs.iter().any(|f| f["path"] == rel_path && f["changed"] == true))
        {
            return daemon.rpc_ok("status", json!({}))["last_lsn"]
                .as_u64()
                .unwrap_or(min_lsn + 1);
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for remove on {rel_path} > lsn {min_lsn}; log={log}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn winfsp_abi_and_probe_behavior() {
    assert_eq!(std::mem::size_of::<FspFsctlVolumeParams>(), 504);
    assert_eq!(std::mem::size_of::<FspFsctlVolumeInfo>(), 88);
    assert_eq!(std::mem::size_of::<FspFsctlFileInfo>(), 72);
    assert_eq!(std::mem::size_of::<FspFsctlOpenFileInfo>(), 88);
    assert_eq!(std::mem::size_of::<FspFsctlDirInfo>(), 104);
    assert_eq!(std::mem::size_of::<FspFsctlNotifyInfo>(), 12);
    assert_eq!(
        std::mem::size_of::<FspFileSystemInterface>(),
        64 * std::mem::size_of::<usize>()
    );
    assert_eq!(std::mem::offset_of!(FspFileSystem, user_context), 8);

    let required = std::env::var("SHEAF_REQUIRE_WINFSP")
        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    match probe_winfsp() {
        Ok(ver) => {
            assert!(ver.dll_path.is_file());
            assert!(ver.major >= 2 || (ver.major == 1 && ver.minor >= 12));
        }
        Err(err) => {
            assert!(
                !required,
                "SHEAF_REQUIRE_WINFSP=1 requires WinFsp, probe failed: {err}"
            );
            assert!(
                matches!(err, WinFspError::NotInstalled(_)),
                "unexpected error when WinFsp is absent: {err:?}"
            );
        }
    }
}

#[test]
fn in_place_ledger_crash_matrix_and_foreign_dir_refusal() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("keep.txt"), "precious\n").unwrap();
    Store::init(Arc::new(RealFs), repo.clone()).unwrap();

    // 1. Alternating CRC32C slots + corrupt newer slot fallback.
    let mut lease = InPlaceLease::prepare(&repo).expect("prepare in-place lease");
    assert!(has_unresolved_ledger(&repo));
    let (_, _, ledger_dir) = ledger_dir_for_root(&repo).unwrap();
    assert!(
        ledger_dir.join("ledger.b").is_file(),
        "sequence 1 should write odd slot ledger.b"
    );
    let health = inspect_mount_health(&repo);
    assert_eq!(health["in_place_ledger"]["present"], json!(true));
    assert_eq!(health["in_place_ledger"]["phase"], json!("Prepared"));

    lease.advance(MountPhase::Moving, None).unwrap();
    assert!(
        ledger_dir.join("ledger.a").is_file(),
        "sequence 2 should write even slot ledger.a"
    );

    // Corrupt newer slot ledger.a; read_latest_ledger must fall back to intact ledger.b.
    fs::write(ledger_dir.join("ledger.a"), b"{corrupt-json!").unwrap();
    let fallback = read_latest_ledger(&ledger_dir)
        .unwrap()
        .expect("must recover valid older slot");
    assert_eq!(fallback.sequence, 1);
    assert_eq!(fallback.phase, MountPhase::Prepared);

    // Simulate crash during Prepared/Moving before parking happened: first confirm
    // live recorded PID+start refuses recovery with AlreadyRunning, then simulate
    // exited daemon PID/start and verify `already_restored`.
    drop(lease);
    assert!(
        matches!(
            recover_in_place_mount(&repo),
            Err(DaemonError::AlreadyRunning { .. })
        ),
        "recovery must refuse when recorded daemon process is still alive"
    );
    mark_ledger_daemon_dead(&repo);
    let rep1 = recover_in_place_mount(&repo).expect("recover prepared state");
    assert_eq!(rep1.status, "already_restored");
    assert!(!rep1.recovered);
    assert!(!has_unresolved_ledger(&repo));
    assert_eq!(fs::read_to_string(repo.join("keep.txt")).unwrap(), "precious\n");

    // 2. Crash in Parked state (original missing, parked present) -> recovers original cleanly.
    let mut lease2 = InPlaceLease::prepare(&repo).unwrap();
    lease2.park_original().unwrap();
    let parked2 = lease2.parked_root.clone();
    assert!(!repo.exists());
    assert!(parked2.is_dir());
    assert!(has_unresolved_ledger(&repo));
    drop(lease2);
    mark_ledger_daemon_dead(&repo);

    let rep2 = recover_in_place_mount(&repo).expect("recover parked state");
    assert_eq!(rep2.status, "recovered");
    assert!(rep2.recovered);
    assert!(repo.is_dir());
    assert!(!parked2.exists());
    assert!(!has_unresolved_ledger(&repo));
    assert_eq!(fs::read_to_string(repo.join("keep.txt")).unwrap(), "precious\n");

    // 3. Crash with a FOREIGN non-WinFsp directory placed at `original` while parked exists:
    // MUST refuse without destroying either directory!
    let mut lease3 = InPlaceLease::prepare(&repo).unwrap();
    lease3.park_original().unwrap();
    let parked3 = lease3.parked_root.clone();
    drop(lease3);
    mark_ledger_daemon_dead(&repo);

    fs::create_dir(&repo).unwrap();
    fs::write(repo.join("foreign.txt"), "hands off\n").unwrap();
    let err = recover_in_place_mount(&repo)
        .expect_err("recovery must refuse overwriting foreign directory");
    assert!(
        err.to_string().contains("refusing to overwrite foreign"),
        "unexpected error: {err}"
    );
    assert_eq!(fs::read_to_string(repo.join("foreign.txt")).unwrap(), "hands off\n");
    assert_eq!(fs::read_to_string(parked3.join("keep.txt")).unwrap(), "precious\n");

    // Remove the foreign dir and retry: recovery completes cleanly.
    fs::remove_dir_all(&repo).unwrap();
    let rep3 = recover_in_place_mount(&repo).expect("recover after removing foreign dir");
    assert_eq!(rep3.status, "recovered");
    assert!(!parked3.exists());
    assert_eq!(fs::read_to_string(repo.join("keep.txt")).unwrap(), "precious\n");
    assert!(!has_unresolved_ledger(&repo));

    // 4. Synthetic mount-v1.json resolution helper.
    let synth_mount = tmp.path().join("synth-mount");
    fs::create_dir_all(synth_mount.join(".sheaf").join("run")).unwrap();
    fs::write(
        synth_mount.join(".sheaf").join("run").join(MOUNT_DESCRIPTOR_FILE),
        serde_json::to_vec(&json!({
            "schema": 1,
            "backing_root": repo.display().to_string(),
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        resolve_mount_backing_root(&synth_mount).unwrap(),
        repo.canonicalize().unwrap()
    );
}

fn mark_ledger_daemon_dead(repo: &Path) {
    let (_, _, ledger_dir) = ledger_dir_for_root(repo).unwrap();
    let mut ledger = read_latest_ledger(&ledger_dir)
        .unwrap()
        .expect("ledger must exist before simulating daemon crash");
    ledger.sequence += 1;
    ledger.daemon_created_100ns = ledger.daemon_created_100ns.wrapping_add(1).max(1);
    write_ledger_slot(&ledger_dir, &ledger).unwrap();
}

#[test]
fn winfsp_separate_mount_save_cycle_temp_swap_and_dot_sheaf_policy() {
    if !require_live_winfsp() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("hello.txt"), "v1\n").unwrap();
    Store::init(Arc::new(RealFs), repo.clone()).unwrap();

    let daemon = DaemonGuard::start(&repo);
    let base_lsn = daemon.rpc_ok("status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();

    let up = daemon.rpc_ok("up", json!({}));
    assert_eq!(up["mounted"], json!(true));
    assert_eq!(up["backend"], json!("winfsp"));
    assert_eq!(up["tier"], json!("F"));
    assert_eq!(up["topology"], json!("separate"));
    assert_eq!(up["bypass_watcher"], json!(true));
    assert_eq!(up["read_proof"], json!("conservative"));

    let mount_root = PathBuf::from(up["mount_root"].as_str().unwrap());
    assert!(mount_root.is_dir(), "mount_root should be accessible directory");

    let status = daemon.rpc_ok("status", json!({}));
    assert_eq!(status["backend"], json!("winfsp"));
    assert_eq!(status["mount"]["topology"], json!("separate"));

    // Virtual read-only `.sheaf` inspection + discovery.
    let backing_format = fs::read_to_string(repo.join(".sheaf").join("FORMAT")).unwrap();
    let mount_format = fs::read_to_string(mount_root.join(".sheaf").join("FORMAT")).unwrap();
    assert_eq!(mount_format, backing_format);
    assert_eq!(
        resolve_mount_backing_root(&mount_root).unwrap(),
        repo.canonicalize().unwrap()
    );
    let endpoint_via_mount =
        fs::read_to_string(mount_root.join(".sheaf").join("run").join("control-v2.endpoint"))
            .expect("control-v2.endpoint readable inside mount");
    assert!(endpoint_via_mount.contains("windows-pipe"));

    let dot_sheaf_names: HashSet<String> = fs::read_dir(mount_root.join(".sheaf"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert!(dot_sheaf_names.contains("FORMAT"));
    assert!(dot_sheaf_names.contains("run"));
    assert!(!dot_sheaf_names.contains("wal"));

    assert!(
        fs::read_dir(mount_root.join(".sheaf").join("wal")).is_err(),
        ".sheaf/wal must be denied inside WinFsp mount"
    );
    assert!(
        fs::write(mount_root.join(".sheaf").join("evil.txt"), b"nope").is_err(),
        "writing into .sheaf must be denied"
    );

    // Create directory + file through mount.
    fs::create_dir_all(mount_root.join("src")).unwrap();
    fs::write(mount_root.join("src").join("new.txt"), "created\n").unwrap();
    let lsn1 = wait_for_sheet(&daemon, "src/new.txt", base_lsn);
    assert_eq!(
        fs::read_to_string(repo.join("src").join("new.txt")).unwrap(),
        "created\n"
    );

    // Directory rename through mount.
    fs::rename(mount_root.join("src"), mount_root.join("src2")).unwrap();
    let lsn2 = wait_for_dirop_move(&daemon, "src2/new.txt", lsn1);
    assert_eq!(
        fs::read_to_string(mount_root.join("src2").join("new.txt")).unwrap(),
        "created\n"
    );

    // Pattern 2 atomic temp-swap through mount: tmp create + rename over target.
    let tmp_swap = mount_root.join("hello.txt.tmp");
    {
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_swap)
            .unwrap();
        f.write_all(b"v2-swap\n").unwrap();
        f.sync_all().unwrap();
    }
    fs::rename(&tmp_swap, mount_root.join("hello.txt")).unwrap();
    let lsn3 = wait_for_sheet(&daemon, "hello.txt", lsn2);
    assert_eq!(fs::read_to_string(mount_root.join("hello.txt")).unwrap(), "v2-swap\n");
    assert_eq!(fs::read_to_string(repo.join("hello.txt")).unwrap(), "v2-swap\n");

    // Delete file through mount.
    fs::remove_file(mount_root.join("src2").join("new.txt")).unwrap();
    let _lsn4 = wait_for_remove(&daemon, "src2/new.txt", lsn3);

    let down = daemon.rpc_ok("down", json!({}));
    assert_eq!(down["unmounted"], json!(true));
    assert_eq!(down["backend"], json!("watcher"));
    assert!(!mount_root.exists());

    daemon.shutdown();
}

#[test]
fn winfsp_hybrid_bypass_watcher_and_undo_invalidation() {
    if !require_live_winfsp() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("doc.txt"), "v1\n").unwrap();
    Store::init(Arc::new(RealFs), repo.clone()).unwrap();

    let daemon = DaemonGuard::start(&repo);
    let base_lsn = daemon.rpc_ok("status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();

    let up = daemon.rpc_ok("up", json!({}));
    let mount_root = PathBuf::from(up["mount_root"].as_str().unwrap());

    // Direct write to physical backing root (bypassing WinFsp):
    // backing WatcherBackend captures it and WinFsp invalidation serves fresh content.
    fs::write(repo.join("doc.txt"), "bypass-v2\n").unwrap();
    let sheet_lsn = wait_for_sheet(&daemon, "doc.txt", base_lsn);
    assert_eq!(
        fs::read_to_string(mount_root.join("doc.txt")).unwrap(),
        "bypass-v2\n"
    );

    // Undo / Redo / Rewind while mounted: WinFsp notifications keep mount fresh.
    daemon.rpc_ok("undo", json!({ "sheets": [sheet_lsn] }));
    assert_eq!(fs::read_to_string(mount_root.join("doc.txt")).unwrap(), "v1\n");

    daemon.rpc_ok("redo", json!({ "sheets": [sheet_lsn] }));
    assert_eq!(
        fs::read_to_string(mount_root.join("doc.txt")).unwrap(),
        "bypass-v2\n"
    );

    daemon.rpc_ok("rewind", json!({ "lsn": base_lsn }));
    assert_eq!(fs::read_to_string(mount_root.join("doc.txt")).unwrap(), "v1\n");

    let _ = daemon.rpc_ok("down", json!({}));
    daemon.shutdown();
}

#[test]
fn winfsp_explicit_mount_path_and_invalid_destination_refusal() {
    if !require_live_winfsp() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("a.txt"), "hi\n").unwrap();
    Store::init(Arc::new(RealFs), repo.clone()).unwrap();

    let occupied = tmp.path().join("occupied");
    fs::create_dir(&occupied).unwrap();

    let daemon = DaemonGuard::start(&repo);
    let err1 = daemon
        .rpc("up", json!({ "mount": occupied }))
        .expect_err("must refuse pre-existing directory as separate mountpoint");
    assert_eq!(daemon.rpc_ok("status", json!({}))["backend"], json!("watcher"));
    assert!(!err1.message.is_empty());

    let inside = repo.join("nested-mount");
    let _err2 = daemon
        .rpc("up", json!({ "mount": inside }))
        .expect_err("must refuse mountpoint inside backing_root");
    assert_eq!(daemon.rpc_ok("status", json!({}))["backend"], json!("watcher"));

    let custom = tmp.path().join("custom-mount");
    let up = daemon.rpc_ok("up", json!({ "mount": custom }));
    assert_eq!(up["mounted"], json!(true));
    let actual = PathBuf::from(up["mount_root"].as_str().unwrap());
    assert_eq!(fs::read_to_string(actual.join("a.txt")).unwrap(), "hi\n");

    daemon.rpc_ok("down", json!({}));
    assert!(!actual.exists());
    daemon.shutdown();
}

#[test]
fn winfsp_in_place_mount_roundtrip_and_undo() {
    if !require_live_winfsp() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("app.txt"), "v1\n").unwrap();
    Store::init(Arc::new(RealFs), repo.clone()).unwrap();

    let daemon = DaemonGuard::start(&repo);
    let base_lsn = daemon.rpc_ok("status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();

    let up = daemon.rpc_ok("up", json!({ "in_place": true }));
    assert_eq!(up["mounted"], json!(true));
    assert_eq!(up["topology"], json!("in_place"));
    let mount_root = PathBuf::from(up["mount_root"].as_str().unwrap());
    let backing_root = PathBuf::from(up["backing_root"].as_str().unwrap());
    assert_ne!(
        strip_verbatim_prefix(&backing_root),
        strip_verbatim_prefix(&mount_root)
    );
    assert!(
        backing_root
            .file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with(".sheaf-backing-")),
        "unexpected parked backing_root: {}",
        backing_root.display()
    );
    assert!(up["watchdog_pid"].is_u64());
    assert_eq!(
        resolve_mount_backing_root(&mount_root).unwrap(),
        backing_root.canonicalize().unwrap()
    );

    fs::write(repo.join("app.txt"), "in-place-v2\n").unwrap();
    let sheet_lsn = wait_for_sheet(&daemon, "app.txt", base_lsn);

    daemon.rpc_ok("undo", json!({ "sheets": [sheet_lsn] }));
    assert_eq!(fs::read_to_string(repo.join("app.txt")).unwrap(), "v1\n");

    daemon.rpc_ok("redo", json!({ "sheets": [sheet_lsn] }));
    assert_eq!(
        fs::read_to_string(repo.join("app.txt")).unwrap(),
        "in-place-v2\n"
    );

    let down = daemon.rpc_ok("down", json!({}));
    assert_eq!(down["unmounted"], json!(true));
    assert_eq!(down["backend"], json!("watcher"));
    assert!(!backing_root.exists(), "parked directory must be restored on down");
    assert!(!has_unresolved_ledger(&repo));
    assert_eq!(
        fs::read_to_string(repo.join("app.txt")).unwrap(),
        "in-place-v2\n"
    );

    daemon.shutdown();
}

#[test]
fn winfsp_overlay_view_and_volatile_ring_while_mounted() {
    if !require_live_winfsp() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join(".gitignore"), "*.env\n").unwrap();
    fs::write(repo.join("hello.txt"), "v1\n").unwrap();
    Store::init(Arc::new(RealFs), repo.clone()).unwrap();

    let daemon = DaemonGuard::start(&repo);
    let up = daemon.rpc_ok("up", json!({}));
    let mount_root = PathBuf::from(up["mount_root"].as_str().unwrap());

    // Ignored `.env` written through mount must land in volatile recovery ring.
    fs::write(mount_root.join(".env"), "SECRET=winfsp\n").unwrap();
    let _ = daemon.rpc_ok("reconcile", json!({}));
    let rec = daemon.rpc_ok("recover", json!({ "path": ".env" }));
    assert_eq!(rec["source"], json!("volatile_ring"));
    assert_eq!(rec["text"], json!("SECRET=winfsp\n"));

    // Overlay View spawn -> edit -> apply -> visible through WinFsp mount.
    let spawn = daemon.rpc_ok(
        "view",
        json!({ "action": "spawn", "name": "vx", "no_git_worktree": true }),
    );
    let view_root = PathBuf::from(spawn["view"]["root"].as_str().unwrap());
    fs::write(view_root.join("hello.txt"), "from-view\n").unwrap();
    daemon.rpc_ok("view", json!({ "action": "apply", "name": "vx" }));
    assert_eq!(
        fs::read_to_string(mount_root.join("hello.txt")).unwrap(),
        "from-view\n"
    );
    daemon.rpc_ok("view", json!({ "action": "drop", "name": "vx" }));

    daemon.rpc_ok("down", json!({}));
    daemon.shutdown();
}

#[test]
fn winfsp_clean_shutdown_while_mounted_tears_down_mount() {
    if !require_live_winfsp() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    fs::write(repo.join("file.txt"), "v1\n").unwrap();
    Store::init(Arc::new(RealFs), repo.clone()).unwrap();

    let daemon = DaemonGuard::start(&repo);
    let base_lsn = daemon.rpc_ok("status", json!({}))["last_lsn"]
        .as_u64()
        .unwrap();
    let up = daemon.rpc_ok("up", json!({}));
    let mount_root = PathBuf::from(up["mount_root"].as_str().unwrap());

    fs::write(mount_root.join("file.txt"), "durable\n").unwrap();
    let _ = wait_for_sheet(&daemon, "file.txt", base_lsn);

    // Shutdown directly without calling `down` first: must tear down mount cleanly.
    daemon.shutdown();
    assert!(!mount_root.exists());
    assert!(probe_endpoint_absent(&repo));
    assert_eq!(
        fs::read_to_string(repo.join("file.txt")).unwrap(),
        "durable\n"
    );
    let ro = Store::open_read_only(Arc::new(RealFs), repo).unwrap();
    assert!(ro.doctor().problems.is_empty());
}
