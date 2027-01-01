//! Consumer-visible CLI tests: isolated temp repos and staged binary paths
//! only. Never touches the development tree's store.
//!
//! Binary resolution: `SHEAF_TEST_BIN` (host staging), else the cargo-built
//! binary. Daemon-dependent tests additionally require a staged `sheafd`
//! (`SHEAFD_TEST_BIN` or the sibling of the `sheaf` binary).
//!
//! The import-failure test makes one fixture file unreadable (mode 000) so
//! reconciliation must fail rather than drop it; it assumes a non-root test
//! runner (root bypasses permission bits).

#![cfg(target_os = "linux")]

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

fn sheaf_bin() -> PathBuf {
    if let Ok(path) = std::env::var("SHEAF_TEST_BIN") {
        return PathBuf::from(path);
    }
    if let Ok(path) = std::env::var("CARGO_BIN_EXE_sheaf") {
        return PathBuf::from(path);
    }
    panic!("stage the sheaf binary and set SHEAF_TEST_BIN, or run via cargo test");
}

fn sheafd_bin() -> PathBuf {
    if let Ok(path) = std::env::var("SHEAFD_TEST_BIN") {
        return PathBuf::from(path);
    }
    let sheaf = sheaf_bin();
    let sibling = sheaf.parent().expect("binary path").join("sheafd");
    assert!(
        sibling.is_file(),
        "stage sheafd next to the sheaf binary (or set SHEAFD_TEST_BIN); looked at {}",
        sibling.display()
    );
    sibling
}

fn run_sheaf(args: &[&str]) -> Output {
    Command::new(sheaf_bin())
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("failed to run the sheaf binary")
}

fn tmp_repo(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("temp dir");
    for (name, content) in files {
        let path = dir.path().join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("parent dir");
        }
        std::fs::write(path, content).expect("write fixture");
    }
    dir
}

fn repo_arg(repo: &Path) -> String {
    format!("-C{}", repo.display())
}

fn stdout_str(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr_str(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn init_repo(repo: &Path) {
    let output = run_sheaf(&[&repo_arg(repo), "init"]);
    assert!(output.status.success(), "init failed: {}", stderr_str(&output));
}

fn make_v1_store(repo: &Path) {
    let sheaf = repo.join(".sheaf");
    std::fs::create_dir_all(&sheaf).expect("v1 .sheaf dir");
    std::fs::write(sheaf.join("config.toml"), "format_version = 2\n").expect("v1 config");
}

/// A spawned daemon that is killed and reaped when dropped, so a failed
/// assertion never leaks a process.
struct DaemonGuard(Child);

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_daemon(root: &Path) -> DaemonGuard {
    let child = Command::new(sheafd_bin())
        .args([
            "run",
            "--root",
            &root.display().to_string(),
            "--backend",
            "watcher",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn staged sheafd");
    DaemonGuard(child)
}

/// Poll `sheaf status --json` until a live daemon answers (`backend != "offline"`).
fn wait_for_daemon(root_arg: &str, deadline: Instant) -> Value {
    loop {
        let output = run_sheaf(&[root_arg, "--json", "status"]);
        if output.status.success() {
            let v: Value = serde_json::from_str(&stdout_str(&output)).expect("status JSON");
            if v.get("backend").and_then(Value::as_str) != Some("offline") {
                return v;
            }
        }
        assert!(
            Instant::now() < deadline,
            "daemon never became ready: {}",
            stderr_str(&output)
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Poll `sheaf log --json` until `path` appears as an entry; returns it.
fn wait_for_entry_path(root_arg: &str, path: &str, deadline: Instant) -> Value {
    loop {
        let output = run_sheaf(&[root_arg, "--json", "log"]);
        if output.status.success() {
            if let Ok(log) = serde_json::from_str::<Value>(&stdout_str(&output)) {
                if let Some(entries) = log["entries"].as_array() {
                    if let Some(entry) = entries
                        .iter()
                        .find(|entry| entry["path"].as_str() == Some(path))
                    {
                        return entry.clone();
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "`{path}` was never captured: {}",
            stderr_str(&output)
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Poll `sheaf log --json` until `path` has an entry newer than `after`;
/// returns that entry's Lsn. Pre-existing entries (the import) never match.
fn wait_for_entry(root_arg: &str, path: &str, after: u64, deadline: Instant) -> u64 {
    loop {
        let output = run_sheaf(&[root_arg, "--json", "log"]);
        if output.status.success() {
            if let Ok(log) = serde_json::from_str::<Value>(&stdout_str(&output)) {
                let newest = log["entries"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|entry| entry["path"].as_str() == Some(path))
                    .filter_map(|entry| entry["lsn"].as_u64())
                    .filter(|lsn| *lsn > after)
                    .max();
                if let Some(lsn) = newest {
                    return lsn;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "`{path}` was never captured after Lsn {after}: {}",
            stderr_str(&output)
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Sorted inventory of every file under `.sheaf/` (relative path, length);
/// used to prove a refused init wrote nothing.
fn sheaf_inventory(root: &Path) -> Vec<(String, u64)> {
    let mut out = Vec::new();
    let mut stack = vec![root.join(".sheaf")];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("read .sheaf") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let len = entry.metadata().expect("metadata").len();
                let relative = path
                    .strip_prefix(root)
                    .expect("under root")
                    .display()
                    .to_string();
                out.push((relative, len));
            }
        }
    }
    out.sort();
    out
}

#[test]
fn help_is_complete_and_v1_aliases_are_rejected() {
    let output = run_sheaf(&["--help"]);
    assert!(output.status.success());
    let text = stdout_str(&output);
    for command in [
        "init", "status", "log", "diff", "chapter", "undo", "redo", "rewind", "recover", "doctor",
        "up", "down", "daemon",
    ] {
        assert!(text.contains(command), "`sheaf --help` must list `{command}`");
    }
    for command in [
        "init", "status", "log", "diff", "chapter", "undo", "redo", "rewind", "recover", "doctor",
        "up", "down",
    ] {
        let output = run_sheaf(&[command, "--help"]);
        assert!(output.status.success(), "`sheaf {command} --help` must succeed");
    }
    // Unknown subcommands and v1 vocabulary error out; there are no aliases.
    for bad in ["checkpoint", "restore", "bogus-command"] {
        let output = run_sheaf(&[bad]);
        assert!(!output.status.success(), "`sheaf {bad}` must fail");
        let stderr = stderr_str(&output).to_lowercase();
        assert!(
            stderr.contains("unrecognized") || stderr.contains("invalid"),
            "unexpected error for `{bad}`: {stderr}"
        );
    }
}

#[test]
fn undo_redo_require_exactly_one_target() {
    // No target, or multiple targets, are rejected before any store access.
    let output = run_sheaf(&["undo"]);
    assert!(!output.status.success());
    assert!(stderr_str(&output).contains("target"));
    let output = run_sheaf(&["redo", "--chapter", "a", "--sheets", "1"]);
    assert!(!output.status.success());
    assert!(stderr_str(&output).contains("target"));
    // A single target passes validation and reaches store resolution instead.
    let dir = tempfile::tempdir().expect("temp dir");
    let output = run_sheaf(&[&format!("-C{}", dir.path().display()), "undo", "--sheets", "1"]);
    assert!(!output.status.success());
    let stderr = stderr_str(&output);
    assert!(stderr.contains("store"), "expected store resolution error: {stderr}");
    assert!(!stderr.contains("target"));
}

#[test]
fn init_creates_v2_store_and_imports_tree() {
    let repo = tmp_repo(&[("alpha.txt", "hello\n"), ("nested/beta.txt", "nested\n")]);
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "init"]);
    assert!(output.status.success(), "init failed: {}", stderr_str(&output));
    let report: Value =
        serde_json::from_str(&stdout_str(&output)).expect("init --json report");
    assert_eq!(report["format"]["major"], 1);
    // The atomic import committed the tree in one batch: alpha.txt,
    // nested/beta.txt, and the `nested` directory.
    assert_eq!(report["import"]["files"], json!(2), "{report}");
    assert_eq!(report["import"]["dirs"], json!(1), "{report}");
    assert!(report["import"]["txn"].as_u64().is_some());
    assert!(report["archived_legacy"].is_null());
    let format = std::fs::read_to_string(repo.path().join(".sheaf/FORMAT")).expect("FORMAT");
    assert!(format.starts_with("sheaf-v2-store\n"), "FORMAT magic: {format}");
}

#[test]
fn init_refuses_v1_store_and_points_at_archive_legacy() {
    let repo = tmp_repo(&[]);
    make_v1_store(repo.path());

    let output = run_sheaf(&[&repo_arg(repo.path()), "init"]);
    assert!(!output.status.success(), "init must refuse a v1 store");
    assert!(
        stderr_str(&output).contains("archive-legacy"),
        "refusal must name the opt-in: {}",
        stderr_str(&output)
    );

    // Every other command also refuses, with a structured error in JSON mode.
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "status"]);
    assert!(!output.status.success());
    let err: Value =
        serde_json::from_str(&stderr_str(&output)).expect("structured error on stderr");
    assert_eq!(err["error"]["code"], "legacy_store");
}

#[test]
fn init_archive_legacy_preserves_v1_and_never_clobbers() {
    // Archive succeeds and leaves the v1 store untouched in .sheaf-v1/.
    let repo = tmp_repo(&[]);
    make_v1_store(repo.path());
    let output = run_sheaf(&[&repo_arg(repo.path()), "init", "--archive-legacy"]);
    assert!(
        output.status.success(),
        "archive-legacy init failed: {}",
        stderr_str(&output)
    );
    let archived = repo.path().join(".sheaf-v1/config.toml");
    assert_eq!(
        std::fs::read_to_string(&archived).expect("archived config"),
        "format_version = 2\n"
    );
    assert!(repo.path().join(".sheaf/FORMAT").is_file());

    // With an existing archive target, init fails and nothing is clobbered.
    let repo = tmp_repo(&[]);
    make_v1_store(repo.path());
    std::fs::create_dir(repo.path().join(".sheaf-v1")).expect("archive dir");
    std::fs::write(repo.path().join(".sheaf-v1/sentinel.txt"), "keep me\n").expect("sentinel");
    let output = run_sheaf(&[&repo_arg(repo.path()), "init", "--archive-legacy"]);
    assert!(!output.status.success(), "must refuse to clobber the archive");
    assert_eq!(
        std::fs::read_to_string(repo.path().join(".sheaf-v1/sentinel.txt")).expect("sentinel"),
        "keep me\n"
    );
    assert!(repo.path().join(".sheaf/config.toml").is_file());
    assert!(!repo.path().join(".sheaf/FORMAT").exists());
}

#[test]
fn init_twice_is_refused_without_writes() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());
    let before = sheaf_inventory(repo.path());
    let output = run_sheaf(&[&repo_arg(repo.path()), "init"]);
    assert!(!output.status.success(), "a second init must be refused");
    assert!(stderr_str(&output).contains("already exists"));
    let after = sheaf_inventory(repo.path());
    assert_eq!(before, after, "a refused init must write nothing");
    // The store from the first init remains valid.
    assert!(repo.path().join(".sheaf/FORMAT").is_file());
}

#[test]
fn offline_reads_succeed_and_mutations_refuse_without_daemon() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());

    // Read-only commands serve from the store's read-only facade when the
    // daemon is down: real data, never a deferral or a fake success.
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "status"]);
    assert!(
        output.status.success(),
        "offline status failed: {}",
        stderr_str(&output)
    );
    let status: Value =
        serde_json::from_str(&stdout_str(&output)).expect("status JSON");
    assert_eq!(status["backend"], json!("offline"));
    assert_eq!(status["enrolled"], json!(true));

    // Mutations still require the daemon, with an explicit diagnosis.
    let output = run_sheaf(&[&repo_arg(repo.path()), "chapter", "x"]);
    assert!(!output.status.success());
    let stderr = stderr_str(&output);
    assert!(stderr.contains("daemon"), "diagnosis must name the daemon: {stderr}");
    assert!(stderr.contains("control-v2.sock"), "diagnosis must name the socket: {stderr}");

    // JSON mode: structured error with a connection-class code.
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "chapter", "x"]);
    assert!(!output.status.success());
    let err: Value =
        serde_json::from_str(&stderr_str(&output)).expect("structured error");
    let code = err["error"]["code"].as_str().expect("error code");
    assert!(
        ["daemon_not_running", "daemon_connection", "daemon_timeout"].contains(&code),
        "unexpected code {code}"
    );
}

#[test]
fn wrong_protocol_version_is_refused_without_fallback() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());
    let socket = repo.path().join(".sheaf/run/control-v2.sock");
    let listener =
        std::os::unix::net::UnixListener::bind(&socket).expect("bind fake control socket");
    let responder = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            use std::io::Read;
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf);
            let response = r#"{"version":1,"id":1,"result":null,"error":null}"#;
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.write_all(b"\n");
            let _ = stream.flush();
        }
    });
    let output = run_sheaf(&[&repo_arg(repo.path()), "status"]);
    assert!(!output.status.success(), "v1 endpoint must not be served");
    let stderr = stderr_str(&output).to_lowercase();
    assert!(
        stderr.contains("version") || stderr.contains("protocol"),
        "diagnosis must explain the version refusal: {stderr}"
    );
    let _ = responder.join();
}

#[test]
fn stalled_daemon_reports_timeout_instead_of_offline() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());
    let socket = repo.path().join(".sheaf/run/control-v2.sock");
    let listener =
        std::os::unix::net::UnixListener::bind(&socket).expect("bind fake control socket");
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let responder = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            use std::io::Read;
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf);
            // Hold the connection open without answering until the CLI times out.
            let _ = done_rx.recv_timeout(Duration::from_secs(20));
        }
    });
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "status"]);
    let _ = done_tx.send(());
    let _ = responder.join();
    assert!(
        !output.status.success(),
        "stalled live daemon must not fall back to offline: stdout={} stderr={}",
        stdout_str(&output),
        stderr_str(&output)
    );
    assert!(
        stdout_str(&output).trim().is_empty(),
        "must not emit false offline status JSON: {}",
        stdout_str(&output)
    );
    let err: Value =
        serde_json::from_str(&stderr_str(&output)).expect("structured timeout error JSON");
    assert_eq!(err["error"]["code"], json!("daemon_timeout"));
}

#[test]
fn eof_from_live_socket_does_not_fake_offline() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());
    let socket = repo.path().join(".sheaf/run/control-v2.sock");
    let listener =
        std::os::unix::net::UnixListener::bind(&socket).expect("bind fake control socket");
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let responder = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            use std::io::Read;
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf);
            // Close the connection without writing a response frame, while
            // keeping the listener bound (a live daemon that dropped mid-RPC).
            drop(stream);
        }
        let _ = done_rx.recv_timeout(Duration::from_secs(10));
        drop(listener);
    });
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "status"]);
    let _ = done_tx.send(());
    let _ = responder.join();
    assert!(
        !output.status.success(),
        "dropped live connection must not fall back to offline: stdout={} stderr={}",
        stdout_str(&output),
        stderr_str(&output)
    );
    let err: Value =
        serde_json::from_str(&stderr_str(&output)).expect("structured connection error JSON");
    assert_eq!(err["error"]["code"], json!("daemon_connection"));
}

#[test]
fn status_log_diff_roundtrip_against_staged_daemon() {
    let repo = tmp_repo(&[("alpha.txt", "base\n")]);
    init_repo(repo.path());

    let daemon = spawn_daemon(repo.path());
    let root_arg = repo_arg(repo.path());
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = wait_for_daemon(&root_arg, deadline);
    // Contract status fields must be present (values are the daemon's).
    for field in ["root", "backend", "enrolled", "watching", "last_lsn"] {
        assert!(status.get(field).is_some(), "status missing `{field}`: {status}");
    }

    // A new file must be captured by the daemon watcher.
    std::fs::write(repo.path().join("beta.txt"), "beta\n").expect("write beta");
    let floor = status["last_lsn"].as_u64().unwrap_or(0);
    let beta_lsn = wait_for_entry(&root_arg, "beta.txt", floor, deadline);

    // Modify a tracked file, capture its recapture, then diff between lsns.
    std::fs::write(repo.path().join("alpha.txt"), "base changed\n").expect("write alpha");
    let alpha_lsn = wait_for_entry(&root_arg, "alpha.txt", beta_lsn, deadline);
    assert!(alpha_lsn > beta_lsn, "lsns must advance: {beta_lsn} {alpha_lsn}");

    let output = run_sheaf(&[
        &root_arg,
        "--json",
        "diff",
        "--from",
        &beta_lsn.to_string(),
        "--to",
        &alpha_lsn.to_string(),
    ]);
    assert!(output.status.success(), "diff failed: {}", stderr_str(&output));
    let diff: Value = serde_json::from_str(&stdout_str(&output)).expect("diff JSON");
    let files = diff["files"].as_array().expect("files array");
    let alpha = files
        .iter()
        .find(|entry| entry["path"].as_str() == Some("alpha.txt"))
        .unwrap_or_else(|| panic!("diff must report alpha.txt: {diff}"));
    assert!(alpha.get("before").is_some() && alpha.get("after").is_some());

    // Stop path through the protocol; the guard reaps the process.
    let output = run_sheaf(&[&root_arg, "daemon", "stop"]);
    assert!(output.status.success(), "daemon stop failed: {}", stderr_str(&output));
    drop(daemon);
}

#[test]
fn daemon_lifecycle_start_status_stop() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    let output = run_sheaf(&[&root_arg, "--json", "daemon", "start", "--timeout", "30"]);
    assert!(
        output.status.success(),
        "daemon start failed: {}",
        stderr_str(&output)
    );
    let report: Value =
        serde_json::from_str(&stdout_str(&output)).expect("start report");
    assert_eq!(report["ready"], json!(true));
    assert!(report["pid"].as_u64().expect("pid") > 0);
    assert!(report["socket"]
        .as_str()
        .expect("socket")
        .ends_with("control-v2.sock"));

    let output = run_sheaf(&[&root_arg, "--json", "daemon", "status"]);
    assert!(
        output.status.success(),
        "daemon status failed: {}",
        stderr_str(&output)
    );

    let output = run_sheaf(&[&root_arg, "daemon", "stop"]);
    assert!(
        output.status.success(),
        "daemon stop failed: {}",
        stderr_str(&output)
    );
}

#[test]
fn second_daemon_start_is_refused() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    let output = run_sheaf(&[&root_arg, "daemon", "start", "--timeout", "30"]);
    assert!(
        output.status.success(),
        "first daemon start failed: {}",
        stderr_str(&output)
    );

    // The single-writer authority: a second daemon must be refused.
    let output = run_sheaf(&[&root_arg, "daemon", "start"]);
    assert!(!output.status.success(), "a second daemon must be refused");
    let stderr = stderr_str(&output);
    assert!(
        stderr.contains("already"),
        "diagnosis must name the running daemon: {stderr}"
    );

    let output = run_sheaf(&[&root_arg, "daemon", "stop"]);
    assert!(output.status.success());
}

#[test]
fn init_persists_empty_directory_as_tracked_dirent() {
    let repo = tmp_repo(&[("alpha.txt", "a\n")]);
    std::fs::create_dir(repo.path().join("emptydir")).expect("empty dir");

    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "init"]);
    assert!(output.status.success(), "init failed: {}", stderr_str(&output));
    let report: Value =
        serde_json::from_str(&stdout_str(&output)).expect("init --json report");
    // File plus directory: the atomic import committed both before counting.
    assert_eq!(report["import"]["files"], json!(1), "{report}");
    assert_eq!(report["import"]["dirs"], json!(1), "{report}");
    assert!(report["import"]["txn"].as_u64().is_some());

    // The directory record is durable: a daemon replays it and reports it.
    let _daemon = spawn_daemon(repo.path());
    let root_arg = repo_arg(repo.path());
    let deadline = Instant::now() + Duration::from_secs(30);
    let _ = wait_for_daemon(&root_arg, deadline);
    let entry = wait_for_entry_path(&root_arg, "emptydir", deadline);
    assert_eq!(entry["kind"], json!("dirop"), "empty dir must persist as a DirOp: {entry}");
}

#[test]
fn import_failure_preserves_history_and_advises_daemon() {
    let repo = tmp_repo(&[("a.txt", "a\n"), ("b.txt", "b\n")]);
    let locked = repo.path().join("locked.txt");
    std::fs::write(&locked, "secret\n").expect("write locked fixture");
    // An unreadable image must fail reconciliation instead of being dropped.
    std::fs::set_permissions(
        &locked,
        std::os::unix::fs::PermissionsExt::from_mode(0o000),
    )
    .expect("chmod 000");

    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "init"]);
    assert!(
        !output.status.success(),
        "an unreadable image must fail the import"
    );
    let stderr = stderr_str(&output);
    assert!(
        stderr.contains("daemon"),
        "failure must point at daemon reconciliation: {stderr}"
    );
    let lower = stderr.to_lowercase();
    assert!(
        !lower.contains("remove") && !lower.contains("delete"),
        "failure must never advise deleting observed history: {stderr}"
    );
    // The skeleton exists; whatever was committed is durable.
    assert!(repo.path().join(".sheaf/FORMAT").is_file());

    // Restarting the daemon completes reconciliation; history is preserved.
    std::fs::set_permissions(
        &locked,
        std::os::unix::fs::PermissionsExt::from_mode(0o644),
    )
    .expect("restore permissions");
    let _daemon = spawn_daemon(repo.path());
    let root_arg = repo_arg(repo.path());
    let deadline = Instant::now() + Duration::from_secs(30);
    let _ = wait_for_daemon(&root_arg, deadline);
    wait_for_entry_path(&root_arg, "locked.txt", deadline);
    wait_for_entry_path(&root_arg, "a.txt", deadline);
}

#[test]
fn init_writes_atomic_import_marker() {
    let repo = tmp_repo(&[("alpha.txt", "hello\n"), ("beta.txt", "there\n")]);
    init_repo(repo.path());
    // The actual atomic import marker: exactly one Import record in the
    // durable WAL, in the same batch as the Base records.
    let store = sheaf_store::store::Store::open_read_only(
        std::sync::Arc::new(sheaf_store::fs::RealFs),
        repo.path(),
    )
    .expect("read-only open");
    let imports = store
        .records()
        .iter()
        .filter(|record| {
            matches!(
                record.record,
                sheaf_store::record::Record::Import { .. }
            )
        })
        .count();
    assert_eq!(imports, 1, "exactly one Import marker per atomic import");
    // The imported files are real tracked state, not counted-but-unstored.
    let paths = store.timeline().path_state(0).expect("path state");
    assert!(paths.len() >= 2, "imported files must be tracked: {paths:?}");
}

#[test]
fn offline_reads_leave_store_untouched() {
    let repo = tmp_repo(&[("alpha.txt", "hello\n"), ("nested/beta.txt", "nested\n")]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());
    let before = sheaf_inventory(repo.path());

    // No daemon running: read-only commands serve from the read-only facade.
    let reads: [&[&str]; 4] = [
        &["--json", "status"],
        &["--json", "log"],
        &["--json", "diff"],
        &["--json", "doctor"],
    ];
    for args in reads {
        let mut full = vec![root_arg.as_str()];
        full.extend(args.iter());
        let output = run_sheaf(&full);
        assert!(
            output.status.success(),
            "offline {:?} failed: {}",
            args[1],
            stderr_str(&output)
        );
    }
    // Recover of a non-retained path: explicit error, no ring writes.
    let output = run_sheaf(&[&root_arg, "--json", "recover", "--path", "nothing-here.txt"]);
    assert!(!output.status.success(), "recover must report not_retained");
    let err: Value =
        serde_json::from_str(&stderr_str(&output)).expect("structured error");
    assert_eq!(err["error"]["code"], "not_retained");

    let after = sheaf_inventory(repo.path());
    assert_eq!(before, after, "offline reads must not write anything");
}

#[test]
fn offline_content_and_diff_report_real_state() {
    let repo = tmp_repo(&[("alpha.txt", "base\n")]);
    std::fs::create_dir(repo.path().join("emptydir")).expect("empty dir");
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    // Offline log: imported files and the tracked empty directory are real
    // durable state, reported with real content fields.
    let output = run_sheaf(&[&root_arg, "--json", "log"]);
    assert!(
        output.status.success(),
        "offline log failed: {}",
        stderr_str(&output)
    );
    let log: Value = serde_json::from_str(&stdout_str(&output)).expect("log JSON");
    let entries = log["entries"].as_array().expect("entries");
    // The import records a file as its content Sheet followed by its path
    // Link DirOp; both are reported (newest first, so the Link leads).
    let alpha_kinds: Vec<&str> = entries
        .iter()
        .filter(|entry| entry["path"].as_str() == Some("alpha.txt"))
        .filter_map(|entry| entry["kind"].as_str())
        .collect();
    assert_eq!(alpha_kinds, ["dirop", "sheet"], "alpha.txt history offline: {log}");
    let alpha = entries
        .iter()
        .find(|entry| entry["path"].as_str() == Some("alpha.txt") && entry["kind"] == json!("sheet"))
        .expect("alpha.txt sheet");
    assert!(alpha["lsn"].as_u64().is_some());
    let emptydir = entries
        .iter()
        .find(|entry| {
            entry["path"].as_str() == Some("emptydir") && entry["kind"] == json!("dirop")
        })
        .unwrap_or_else(|| panic!("tracked empty directory must appear offline: {log}"));
    assert_eq!(emptydir["op"], json!("link"));

    // Offline diff over the imported history: real before/after projections.
    let output = run_sheaf(&[&root_arg, "--json", "diff"]);
    assert!(
        output.status.success(),
        "offline diff failed: {}",
        stderr_str(&output)
    );
    let diff: Value = serde_json::from_str(&stdout_str(&output)).expect("diff JSON");
    let files = diff["files"].as_array().expect("files");
    let alpha = files
        .iter()
        .find(|file| file["path"].as_str() == Some("alpha.txt"))
        .unwrap_or_else(|| panic!("diff must report alpha.txt offline: {diff}"));
    let after = &alpha["after"];
    assert!(after.is_object(), "after image expected: {alpha}");
    assert_eq!(after["kind"], json!("text"));
    assert_eq!(after["size"], json!(5));
    assert!(after.get("hash").is_some());
}

#[test]
fn offline_diff_serves_equal_ref_snapshot_and_directory_only_changes() {
    let repo = tmp_repo(&[("alpha.txt", "base\n"), ("beta.txt", "beta\n")]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    // Build directory-only history with the daemon: a pure rename (Move)
    // and a pure deletion (Unlink) each change only the directory mask, so
    // offline diff must project both endpoints to keep them visible.
    let daemon = spawn_daemon(repo.path());
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = wait_for_daemon(&root_arg, deadline);
    let lsn_arg = status["last_lsn"].as_u64().unwrap().to_string();
    std::fs::rename(repo.path().join("alpha.txt"), repo.path().join("gamma.txt"))
        .expect("rename alpha.txt");
    std::fs::remove_file(repo.path().join("beta.txt")).expect("delete beta.txt");
    sheaf_protocol::PersistentClient::connect(repo.path()).unwrap().reconcile().unwrap();
    let stop = run_sheaf(&[&root_arg, "daemon", "stop"]);
    assert!(stop.status.success(), "daemon stop failed: {}", stderr_str(&stop));
    drop(daemon);

    // Equal refs, path-specific, no include_unchanged: exactly the request
    // VS Code's snapshot provider and Neovim's snapshot viewer issue. It
    // must serve the point-in-time snapshot offline as well.
    let output = run_sheaf(&[
        &root_arg,
        "--json",
        "diff",
        "--from",
        &lsn_arg,
        "--to",
        &lsn_arg,
        "--path",
        "alpha.txt",
    ]);
    assert!(output.status.success(), "diff failed: {}", stderr_str(&output));
    let diff: Value = serde_json::from_str(&stdout_str(&output)).expect("diff JSON");
    let files = diff["files"].as_array().expect("files");
    assert_eq!(files.len(), 1, "equal-ref diff must serve the snapshot: {diff}");
    assert_eq!(files[0]["path"], json!("alpha.txt"));
    assert_eq!(files[0]["changed"], json!(false));
    assert_eq!(files[0]["after"]["text"], json!("base\n"));

    // Rename and deletion ranges offline: endpoint-aware paths, present
    // sides projected, path changes reported as changed.
    let output = run_sheaf(&[&root_arg, "--json", "diff", "--from", &lsn_arg]);
    assert!(output.status.success(), "diff failed: {}", stderr_str(&output));
    let diff: Value = serde_json::from_str(&stdout_str(&output)).expect("diff JSON");
    let files = diff["files"].as_array().expect("files");
    let gamma = files
        .iter()
        .find(|file| file["path"].as_str() == Some("gamma.txt"))
        .unwrap_or_else(|| panic!("renamed file must appear offline: {diff}"));
    assert_eq!(gamma["changed"], json!(true));
    assert_eq!(gamma["before"]["text"], json!("base\n"));
    assert_eq!(gamma["after"]["text"], json!("base\n"));
    assert_eq!(gamma["unified_diff"], Value::Null);
    let beta = files
        .iter()
        .find(|file| file["path"].as_str() == Some("beta.txt"))
        .unwrap_or_else(|| panic!("deleted file must appear offline: {diff}"));
    assert_eq!(beta["changed"], json!(true));
    assert_eq!(beta["before"]["text"], json!("beta\n"));
    assert_eq!(beta["after"], Value::Null);

    // The path filter matches either endpoint: the old names reach the
    // renamed and the deleted file.
    for (old_path, expected) in [("alpha.txt", "gamma.txt"), ("beta.txt", "beta.txt")] {
        let output = run_sheaf(&[
            &root_arg,
            "--json",
            "diff",
            "--from",
            &lsn_arg,
            "--path",
            old_path,
        ]);
        assert!(output.status.success(), "diff failed: {}", stderr_str(&output));
        let diff: Value = serde_json::from_str(&stdout_str(&output)).expect("diff JSON");
        let files = diff["files"].as_array().expect("files");
        assert_eq!(files.len(), 1, "--path {old_path}: {diff}");
        assert_eq!(files[0]["path"], json!(expected), "--path {old_path}: {diff}");
    }
}

#[test]
fn offline_diff_enforces_serialized_budget_and_reports_omissions() {
    // 400 KiB of quotation marks: the raw unified diff stays under the 512
    // KiB bound, but the JSON-escaped entry exceeds the 768 KiB cumulative
    // cap, so the entry must be omitted with truncation reported instead of
    // being appended past the advertised bound.
    let big = "\"".repeat(400 * 1024);
    let repo = tmp_repo(&[("big.txt", big.as_str())]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    let output = run_sheaf(&[&root_arg, "--json", "diff"]);
    assert!(
        output.status.success(),
        "offline diff failed: {}",
        stderr_str(&output)
    );
    let diff: Value = serde_json::from_str(&stdout_str(&output)).expect("diff JSON");
    assert_eq!(diff["truncated"], json!(true), "{diff}");
    assert_eq!(diff["files"].as_array().expect("files").len(), 0, "{diff}");
    assert_eq!(diff["omitted_count"], json!(1));
    assert_eq!(diff["omitted_paths"], json!(["big.txt"]), "{diff}");
}

#[test]
fn init_import_creates_no_duplicate_records() {
    let repo = tmp_repo(&[("alpha.txt", "a\n"), ("beta.txt", "b\n")]);
    std::fs::create_dir(repo.path().join("emptydir")).expect("empty dir");
    init_repo(repo.path());

    // One sheet per file, one dirop per tracked empty dir: the post-import
    // reconcile re-emits the tree but identical images no-op at the
    // consumer; no per-file import transactions.
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "log"]);
    assert!(
        output.status.success(),
        "offline log failed: {}",
        stderr_str(&output)
    );
    let log: Value = serde_json::from_str(&stdout_str(&output)).expect("log JSON");
    let entries = log["entries"].as_array().expect("entries");
    let sheets_for = |path: &str| {
        entries
            .iter()
            .filter(|entry| entry["kind"] == json!("sheet") && entry["path"] == json!(path))
            .count()
    };
    let dirops_for = |path: &str| {
        entries
            .iter()
            .filter(|entry| entry["kind"] == json!("dirop") && entry["path"] == json!(path))
            .count()
    };
    assert_eq!(sheets_for("alpha.txt"), 1, "duplicate sheets: {log}");
    assert_eq!(sheets_for("beta.txt"), 1, "duplicate sheets: {log}");
    assert_eq!(dirops_for("emptydir"), 1, "duplicate dirops: {log}");

    // One atomic import batch, not per-file transactions: exactly one
    // TxnCommit in the durable WAL. The reconcile re-emission commits
    // nothing (identical images no-op; no empty WAL txns).
    let store = sheaf_store::store::Store::open_read_only(
        std::sync::Arc::new(sheaf_store::fs::RealFs),
        repo.path(),
    )
    .expect("read-only open");
    let commits = store
        .records()
        .iter()
        .filter(|record| {
            matches!(
                record.record,
                sheaf_store::record::Record::TxnCommit { .. }
            )
        })
        .count();
    assert_eq!(
        commits, 1,
        "import must be one atomic batch, not per-file transactions"
    );
}

#[test]
fn volatile_files_ring_and_never_track() {
    let repo = tmp_repo(&[
        (".gitignore", ".env\n"),
        (".env", "SECRET=x\n"),
        ("notes.txt~", "editor litter\n"),
        (".git/config", "[core]\n"),
    ]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    // Git-ignored volatile files are never tracked as Sheets.
    let output = run_sheaf(&[&root_arg, "--json", "log"]);
    assert!(
        output.status.success(),
        "offline log failed: {}",
        stderr_str(&output)
    );
    let log: Value = serde_json::from_str(&stdout_str(&output)).expect("log JSON");
    let entries = log["entries"].as_array().expect("entries");
    assert!(
        !entries.iter().any(|entry| entry["path"].as_str() == Some(".env")),
        "volatile .env must never be tracked as a sheet: {log}"
    );
    // Editor litter and hard-ignored trees are classified out, never
    // tracked (ignore/volatile/litter consistency).
    assert!(
        !entries
            .iter()
            .any(|entry| entry["path"].as_str() == Some("notes.txt~")),
        "editor litter must never be tracked: {log}"
    );
    assert!(
        !entries
            .iter()
            .any(|entry| {
                entry["path"]
                    .as_str()
                    .is_some_and(|p| p == ".git" || p.starts_with(".git/"))
            }),
        "hard-ignored .git tree must never be tracked: {log}"
    );

    // Its bytes are preserved in the volatile ring (the initial scan
    // mirrored them into the ring before the import started) and readable
    // offline.
    let output = run_sheaf(&[&root_arg, "--json", "recover", "--path", ".env"]);
    assert!(
        output.status.success(),
        "recover must report the retained volatile bytes: {}",
        stderr_str(&output)
    );
    let result: Value = serde_json::from_str(&stdout_str(&output)).expect("recover JSON");
    assert_eq!(result["source"], json!("volatile_ring"));
    assert_eq!(result["text"], json!("SECRET=x\n"));
    assert_eq!(result["size"], json!(9));
}

#[test]
fn missing_ring_not_created_by_offline_recover() {
    let repo = tmp_repo(&[("alpha.txt", "a\n")]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());
    let ring_dir = repo.path().join(".sheaf").join("volatile").join("ring");

    // Fixture surgery: remove the ring directory (skeleton-created but
    // removable in a temp fixture). Offline recover must peek statically —
    // never recreate the ring — and report the path as not retained.
    std::fs::remove_dir_all(&ring_dir).expect("remove ring fixture");

    let before = sheaf_inventory(repo.path());
    let output = run_sheaf(&[&root_arg, "--json", "recover", "--path", "nothing-here.txt"]);
    assert!(!output.status.success(), "recover must report not_retained");
    let err: Value = serde_json::from_str(&stderr_str(&output)).expect("structured error");
    assert_eq!(err["error"]["code"], "not_retained");
    assert!(
        !ring_dir.exists(),
        "offline recover must never create the recovery ring"
    );
    let after = sheaf_inventory(repo.path());
    assert_eq!(before, after, "offline recover must not write anything");
}

#[test]
fn offline_doctor_and_recover_surface_preserved_orphan_archives() {
    let repo = tmp_repo(&[("a.txt", "a\n")]);
    init_repo(repo.path());

    // Fabricate a crashed attempt's staging directory and preserve it the
    // way the store itself does (§3.9): the public Staging API with a
    // RecoveryArtifact — never a hand-rolled manifest.
    let txn = 4242u64;
    let staging_dir = repo.path().join(format!(".sheaf-txn-{txn}"));
    std::fs::create_dir_all(staging_dir.join("0")).expect("slot dir");
    std::fs::write(staging_dir.join("0").join("payload.bin"), b"payload bytes\n")
        .expect("slot payload");
    let staging =
        sheaf_store::staging::Staging::new(std::sync::Arc::new(sheaf_store::fs::RealFs), repo.path());
    let artifact = sheaf_store::staging::RecoveryArtifact {
        txn,
        dir: staging_dir.clone(),
        owner: None,
        entries: vec![staging_dir.join("0")],
    };
    let archive_dir = staging.preserve_orphan(&artifact).expect("preserve orphan");
    assert!(!staging_dir.exists(), "the orphan directory is renamed away");

    // Offline doctor lists the preserved archive with its real manifest.
    let output = run_sheaf(&[&repo_arg(repo.path()), "--json", "doctor"]);
    assert!(
        output.status.success(),
        "offline doctor failed: {}",
        stderr_str(&output)
    );
    let doctor: Value = serde_json::from_str(&stdout_str(&output)).expect("doctor JSON");
    let archives = doctor["orphan_archives"]
        .as_array()
        .expect("orphan_archives array");
    let archive = archives
        .iter()
        .find(|archive| archive["txn"] == json!(txn))
        .unwrap_or_else(|| panic!("doctor must list the orphan archive: {doctor}"));
    assert_eq!(
        archive["dir"].as_str().expect("archive dir"),
        archive_dir.display().to_string()
    );
    assert_eq!(archive["entries"], json!(["0"]));
    assert!(archive["archived_at_secs"].as_u64().is_some());

    // Offline recover --txn N returns the archive's artifacts, read-only.
    let before = sheaf_inventory(repo.path());
    let output = run_sheaf(&[
        &repo_arg(repo.path()),
        "--json",
        "recover",
        "--txn",
        &txn.to_string(),
    ]);
    assert!(
        output.status.success(),
        "offline recover --txn failed: {}",
        stderr_str(&output)
    );
    let result: Value = serde_json::from_str(&stdout_str(&output)).expect("recover JSON");
    assert_eq!(result["found"], json!(true));
    assert_eq!(result["source"], json!("orphan_archive"));
    let found = result["archives"].as_array().expect("archives array");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["dir"], archive["dir"]);
    let slots = found[0]["artifacts"].as_array().expect("artifacts");
    assert!(
        slots
            .iter()
            .any(|slot| slot["slot"] == json!("0") && slot["kind"] == json!("dir")),
        "the slot directory must be walked: {slots:#?}"
    );
    let payload = slots
        .iter()
        .find(|slot| slot["slot"] == json!("0/payload.bin"))
        .unwrap_or_else(|| panic!("payload slot missing: {slots:#?}"));
    assert_eq!(payload["kind"], json!("file"));
    assert_eq!(payload["text"], json!("payload bytes\n"));
    assert!(payload["hash"].as_str().is_some());
    // Never modified: the .sheaf inventory is unchanged after the read.
    let after = sheaf_inventory(repo.path());
    assert_eq!(before, after, "recover of an orphan archive must not write");
}

#[test]
fn slice_a_cli_refs_unified_diff_dry_run_branch_compact_gc() {
    let repo = tmp_repo(&[("hello.txt", "line1\nline2\n")]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    // Start daemon via CLI.
    let start = run_sheaf(&[&root_arg, "--json", "daemon", "start"]);
    assert!(start.status.success(), "daemon start failed: {}", stderr_str(&start));

    // Stamp chapter start.
    let ch = run_sheaf(&[&root_arg, "--json", "chapter", "start", "--pin"]);
    assert!(ch.status.success(), "chapter failed: {}", stderr_str(&ch));

    // Edit file twice so we have multiple transactions to diff/compact.
    std::fs::write(repo.path().join("hello.txt"), "line1\nline2\nline3\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    std::fs::write(repo.path().join("hello.txt"), "line1\nline2-mod\nline3\nline4\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));

    // Log shows [ON] badge in human output and `on: true` in JSON.
    let log_human = run_sheaf(&[&root_arg, "log", "hello.txt", "--follow"]);
    assert!(log_human.status.success(), "log failed: {}", stderr_str(&log_human));
    let log_text = stdout_str(&log_human);
    assert!(log_text.contains("[ON]"), "expected [ON] badge in log:\n{log_text}");

    // Diff with timeline refs (`chapter:start` to `@`) renders unified diff!
    let diff_human = run_sheaf(&[&root_arg, "diff", "chapter:start", "@"]);
    assert!(diff_human.status.success(), "diff failed: {}", stderr_str(&diff_human));
    let diff_text = stdout_str(&diff_human);
    assert!(diff_text.contains("--- a/hello.txt"), "expected unified diff header:\n{diff_text}");
    assert!(diff_text.contains("+line4"), "expected +line4 in unified diff:\n{diff_text}");

    // Rewind dry-run using timeline ref does not modify disk.
    let rewind_dry = run_sheaf(&[&root_arg, "--json", "rewind", "chapter:start", "--dry-run"]);
    assert!(rewind_dry.status.success(), "rewind dry-run failed: {}", stderr_str(&rewind_dry));
    let dry_val: Value = serde_json::from_str(&stdout_str(&rewind_dry)).unwrap();
    assert_eq!(dry_val["dry_run"], json!(true));
    assert_eq!(
        std::fs::read_to_string(repo.path().join("hello.txt")).unwrap(),
        "line1\nline2-mod\nline3\nline4\n"
    );

    // Branch create + list + delete.
    let br_create = run_sheaf(&[&root_arg, "--json", "branch", "create", "exp", "--at", "chapter:start"]);
    assert!(br_create.status.success(), "branch create failed: {}", stderr_str(&br_create));
    let br_list = run_sheaf(&[&root_arg, "--json", "branch", "list"]);
    assert!(br_list.status.success(), "branch list failed: {}", stderr_str(&br_list));
    let br_val: Value = serde_json::from_str(&stdout_str(&br_list)).unwrap();
    assert!(br_val["branches"].as_array().unwrap().iter().any(|b| b["name"] == "exp"));
    let br_del = run_sheaf(&[&root_arg, "--json", "branch", "delete", "exp"]);
    assert!(br_del.status.success(), "branch delete failed: {}", stderr_str(&br_del));

    // Compact dry-run & real GC dry-run.
    let comp = run_sheaf(&[&root_arg, "--json", "compact", "chapter:start..@", "--dry-run"]);
    assert!(comp.status.success(), "compact dry-run failed: {}", stderr_str(&comp));
    let gc = run_sheaf(&[&root_arg, "--json", "gc", "--dry-run", "--horizon-days", "0"]);
    assert!(gc.status.success(), "gc dry-run failed: {}", stderr_str(&gc));
    let gc_val: Value = serde_json::from_str(&stdout_str(&gc)).unwrap();
    assert_eq!(gc_val["dry_run"], json!(true));

    // Stop daemon cleanly.
    let stop = run_sheaf(&[&root_arg, "daemon", "stop"]);
    assert!(stop.status.success(), "daemon stop failed: {}", stderr_str(&stop));
}

#[test]
fn slice_b_time_travel_grep_live_undone_overwritten_and_offline() {
    let repo = tmp_repo(&[("notes.txt", "alpha_token\nkeep_me\n")]);
    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());

    let start = run_sheaf(&[&root_arg, "--json", "daemon", "start"]);
    assert!(start.status.success(), "daemon start failed: {}", stderr_str(&start));

    // Stamp chapter before adding an experimental token that we will undo.
    assert!(run_sheaf(&[&root_arg, "chapter", "exp-ch"]).status.success());
    std::fs::write(repo.path().join("notes.txt"), "alpha_token\nkeep_me\nsecret_experiment_42\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));

    // Live grep finds `secret_experiment_42` with [LIVE].
    let live = run_sheaf(&[&root_arg, "--json", "grep", "secret_experiment_\\d+"]);
    assert!(live.status.success(), "live grep failed: {}", stderr_str(&live));
    let live_val: Value = serde_json::from_str(&stdout_str(&live)).unwrap();
    assert_eq!(live_val["count"], json!(1), "expected 1 live hit: {live_val}");
    assert_eq!(live_val["matches"][0]["status"], json!("live"));
    assert_eq!(live_val["matches"][0]["annotation"], json!("[LIVE]"));

    // Undo the chapter so `secret_experiment_42` is no longer live.
    let undo = run_sheaf(&[&root_arg, "--json", "undo", "--chapter", "exp-ch"]);
    assert!(undo.status.success(), "undo failed: {}", stderr_str(&undo));

    // Plain live grep must NOT return the undone line.
    let live_after = run_sheaf(&[&root_arg, "--json", "grep", "secret_experiment_42"]);
    assert!(live_after.status.success());
    let live_after_val: Value = serde_json::from_str(&stdout_str(&live_after)).unwrap();
    assert_eq!(live_after_val["count"], json!(0), "undone line must not appear in live grep: {live_after_val}");

    // `grep --undone` finds it annotated as [UNDONE ...].
    let undone = run_sheaf(&[&root_arg, "--json", "grep", "--undone", "secret_experiment_42"]);
    assert!(undone.status.success(), "undone grep failed: {}", stderr_str(&undone));
    let undone_val: Value = serde_json::from_str(&stdout_str(&undone)).unwrap();
    assert!(undone_val["count"].as_u64().unwrap() >= 1, "expected undone hit: {undone_val}");
    assert_eq!(undone_val["matches"][0]["status"], json!("undone"));
    assert!(undone_val["matches"][0]["annotation"].as_str().unwrap().contains("UNDONE"));

    // Overwrite `alpha_token` -> `omega_token`, then check `grep --history alpha_token` finds [OVERWRITTEN].
    std::fs::write(repo.path().join("notes.txt"), "omega_token\nkeep_me\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let hist = run_sheaf(&[&root_arg, "--json", "grep", "--history", "-i", "ALPHA_TOKEN"]);
    assert!(hist.status.success(), "history grep failed: {}", stderr_str(&hist));
    let hist_val: Value = serde_json::from_str(&stdout_str(&hist)).unwrap();
    assert!(
        hist_val["matches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["status"] == "overwritten"),
        "expected overwritten match: {hist_val}"
    );

    // Stop daemon and verify offline grep works identically!
    assert!(run_sheaf(&[&root_arg, "daemon", "stop"]).status.success());
    let offline = run_sheaf(&[&root_arg, "--json", "grep", "-F", "omega_token"]);
    assert!(offline.status.success(), "offline grep failed: {}", stderr_str(&offline));
    let off_val: Value = serde_json::from_str(&stdout_str(&offline)).unwrap();
    assert_eq!(off_val["count"], json!(1), "expected 1 offline hit: {off_val}");
}

#[test]
fn slice_c_views_lifecycle_exec_diff_apply_and_verify_hook() {
    let repo = tmp_repo(&[("app.txt", "main-line\n")]);
    init_repo(repo.path());
    // Configure verify hook with on_fail = "revert" that requires "OK_MARKER" in app.txt.
    std::fs::write(
        repo.path().join(".sheaf/config.toml"),
        "[verify]\ncommand = \"grep -q OK_MARKER app.txt\"\ntimeout_s = 30\non_fail = \"revert\"\n",
    )
    .unwrap();
    let root_arg = repo_arg(repo.path());

    assert!(run_sheaf(&[&root_arg, "daemon", "start"]).status.success());

    // Spawn view.
    let sp = run_sheaf(&[&root_arg, "--json", "view", "spawn", "agent-exp", "--no-git-worktree"]);
    assert!(sp.status.success(), "view spawn failed: {}", stderr_str(&sp));

    // Edit inside view via `view exec` (without OK_MARKER yet).
    let ex = run_sheaf(&[
        &root_arg, "--json", "view", "exec", "agent-exp", "--",
        "sh", "-c", "echo view-only-line >> app.txt",
    ]);
    assert!(ex.status.success(), "view exec failed: {}", stderr_str(&ex));
    // Main worktree must be untouched!
    assert_eq!(std::fs::read_to_string(repo.path().join("app.txt")).unwrap(), "main-line\n");

    // `view diff` shows unified diff with +view-only-line.
    let vd = run_sheaf(&[&root_arg, "view", "diff", "agent-exp"]);
    assert!(vd.status.success(), "view diff failed: {}", stderr_str(&vd));
    assert!(stdout_str(&vd).contains("+view-only-line"), "view diff:\n{}", stdout_str(&vd));

    // `grep --all-views` finds the view-only line with [VIEW: agent-exp ...].
    let vg = run_sheaf(&[&root_arg, "--json", "grep", "--all-views", "view-only-line"]);
    assert!(vg.status.success(), "grep --all-views failed: {}", stderr_str(&vg));
    let vg_val: Value = serde_json::from_str(&stdout_str(&vg)).unwrap();
    assert_eq!(vg_val["count"], json!(1), "expected view hit: {vg_val}");
    assert!(vg_val["matches"][0]["annotation"].as_str().unwrap().contains("VIEW: agent-exp"));

    // `view apply` MUST be refused because verify hook fails and on_fail = "revert"!
    let bad_apply = run_sheaf(&[&root_arg, "--json", "view", "apply", "agent-exp"]);
    assert!(!bad_apply.status.success(), "apply must fail when verify fails");
    assert_eq!(std::fs::read_to_string(repo.path().join("app.txt")).unwrap(), "main-line\n");

    // Now add OK_MARKER inside the view and apply!
    let ex2 = run_sheaf(&[
        &root_arg, "--json", "view", "exec", "agent-exp", "--",
        "sh", "-c", "echo OK_MARKER >> app.txt",
    ]);
    assert!(ex2.status.success(), "view exec 2 failed: {}", stderr_str(&ex2));

    // Dry-run apply first.
    let dry = run_sheaf(&[&root_arg, "--json", "view", "apply", "agent-exp", "--dry-run"]);
    assert!(dry.status.success(), "view apply dry-run failed: {}", stderr_str(&dry));
    assert_eq!(std::fs::read_to_string(repo.path().join("app.txt")).unwrap(), "main-line\n");

    // Real apply succeeds and updates main worktree!
    let ok_apply = run_sheaf(&[&root_arg, "--json", "view", "apply", "agent-exp"]);
    assert!(ok_apply.status.success(), "view apply failed: {}", stderr_str(&ok_apply));
    let main_after = std::fs::read_to_string(repo.path().join("app.txt")).unwrap();
    assert!(main_after.contains("view-only-line") && main_after.contains("OK_MARKER"), "main: {main_after}");

    // Scratch-view verify passes on the updated main state.
    let ver = run_sheaf(&[&root_arg, "--json", "verify", "--scratch"]);
    assert!(ver.status.success(), "verify --scratch failed: {}", stderr_str(&ver));
    let ver_val: Value = serde_json::from_str(&stdout_str(&ver)).unwrap();
    assert_eq!(ver_val["mode"], json!("scratch"));
    assert_eq!(ver_val["result"]["passed"], json!(true));

    // Drop the view and verify list is empty.
    let dr = run_sheaf(&[&root_arg, "--json", "view", "drop", "agent-exp"]);
    assert!(dr.status.success(), "view drop failed: {}", stderr_str(&dr));
    let ls = run_sheaf(&[&root_arg, "--json", "view", "list"]);
    assert!(ls.status.success());
    let ls_val: Value = serde_json::from_str(&stdout_str(&ls)).unwrap();
    assert_eq!(ls_val["views"].as_array().unwrap().len(), 0);

    assert!(run_sheaf(&[&root_arg, "daemon", "stop"]).status.success());
}

#[test]
fn slice_d_git_interop_state_machine_commit_frames_and_sheaf_commit() {
    let repo = tmp_repo(&[("main.rs", "fn main() {}\n")]);
    // Initialize a real Git repo with an initial commit.
    let git = |args: &[&str]| {
        let st = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(args)
            .env("GIT_AUTHOR_NAME", "Tester")
            .env("GIT_AUTHOR_EMAIL", "tester@example.com")
            .env("GIT_COMMITTER_NAME", "Tester")
            .env("GIT_COMMITTER_EMAIL", "tester@example.com")
            .status()
            .expect("run git");
        assert!(st.success(), "git {args:?} failed");
    };
    git(&["init", "-b", "main"]);
    git(&["config", "user.name", "Tester"]);
    git(&["config", "user.email", "tester@example.com"]);
    git(&["add", "main.rs"]);
    git(&["commit", "-m", "initial commit"]);

    init_repo(repo.path());
    let root_arg = repo_arg(repo.path());
    assert!(run_sheaf(&[&root_arg, "daemon", "start"]).status.success());

    // Status reports git branch, HEAD sha, and idle state.
    let st = run_sheaf(&[&root_arg, "--json", "status"]);
    assert!(st.status.success());
    let st_val: Value = serde_json::from_str(&stdout_str(&st)).unwrap();
    assert_eq!(st_val["git"]["branch"], json!("main"));
    assert_eq!(st_val["git"]["state"], json!("idle"));
    assert_eq!(st_val["git"]["diverged_from_head"], json!(false));

    // Edit main.rs, stage it, and run `sheaf commit --dry-run` then real `sheaf commit`.
    std::fs::write(repo.path().join("main.rs"), "fn main() { println!(\"hi\"); }\n").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    git(&["add", "main.rs"]);

    let dry = run_sheaf(&[&root_arg, "--json", "commit", "--dry-run"]);
    assert!(dry.status.success(), "commit dry-run failed: {}", stderr_str(&dry));
    let dry_val: Value = serde_json::from_str(&stdout_str(&dry)).unwrap();
    assert_eq!(dry_val["dry_run"], json!(true));
    assert!(dry_val["changed_files"].as_array().unwrap().iter().any(|p| p == "main.rs"));

    // Run `sheaf commit -- -m "add greeting"` with git identity env.
    let commit_out = Command::new(sheaf_bin())
        .args([&root_arg, "--json", "commit", "--", "-m", "add greeting"])
        .env("GIT_AUTHOR_NAME", "Tester")
        .env("GIT_AUTHOR_EMAIL", "tester@example.com")
        .env("GIT_COMMITTER_NAME", "Tester")
        .env("GIT_COMMITTER_EMAIL", "tester@example.com")
        .stdin(Stdio::null())
        .output()
        .expect("run sheaf commit");
    assert!(
        commit_out.status.success(),
        "sheaf commit failed: {}",
        stderr_str(&commit_out)
    );
    let commit_val: Value = serde_json::from_str(&stdout_str(&commit_out)).unwrap();
    assert_eq!(commit_val["committed"], json!(true));
    assert_eq!(commit_val["branch"], json!("main"));
    assert!(commit_val["frame_lsn"].as_u64().is_some());

    // Log with `--git-branch main` contains the commit frame.
    let log = run_sheaf(&[&root_arg, "--json", "log", "--git-branch", "main"]);
    assert!(log.status.success(), "log --git-branch failed: {}", stderr_str(&log));
    let log_val: Value = serde_json::from_str(&stdout_str(&log)).unwrap();
    assert!(
        log_val["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["kind"] == "commit_frame" && e["git_branch"] == "main"),
        "expected commit_frame on main: {log_val}"
    );

    // Direct `git checkout -b feat` is detected by the daemon's gitdir state machine!
    git(&["checkout", "-b", "feat"]);
    std::thread::sleep(Duration::from_millis(250));
    let st2 = run_sheaf(&[&root_arg, "--json", "status"]);
    let st2_val: Value = serde_json::from_str(&stdout_str(&st2)).unwrap();
    assert_eq!(st2_val["git"]["branch"], json!("feat"));

    assert!(run_sheaf(&[&root_arg, "daemon", "stop"]).status.success());
}

#[test]
fn slice_e_secret_scanning_and_purge_with_generation_switch_and_persistent_rules() {
    let repo = tmp_repo(&[("config.txt", "safe_value=1\n")]);
    init_repo(repo.path());
    std::fs::write(repo.path().join(".sheaf/config.toml"), "[secrets]\nscan = true\n").unwrap();
    let root_arg = repo_arg(repo.path());
    assert!(run_sheaf(&[&root_arg, "daemon", "start"]).status.success());

    // Capture a file containing an AWS key; verify secret scanning warns without leaking the key.
    let secret = "AKIAIOSFODNN7EXAMPLE";
    std::fs::write(
        repo.path().join("config.txt"),
        format!("safe_value=1\nAWS_ACCESS_KEY_ID={secret}\n"),
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(300));

    let st = run_sheaf(&[&root_arg, "--json", "status"]);
    assert!(st.status.success());
    let st_raw = stdout_str(&st);
    assert!(!st_raw.contains(secret), "status must never leak secret bytes: {st_raw}");
    let st_val: Value = serde_json::from_str(&st_raw).unwrap();
    let warnings = st_val["secret_warnings"].as_array().unwrap();
    assert!(
        warnings.iter().any(|w| w["rule"] == "aws_access_key"),
        "expected aws_access_key warning: {st_val}"
    );

    // Regex purge without `--live` must be refused when live file still matches (§8.3).
    let bad_re = run_sheaf(&[&root_arg, "--json", "purge", "--regex", "AKIA[0-9A-Z]{16}"]);
    assert!(!bad_re.status.success(), "regex purge without --live must fail");

    // Dry-run purge reports matches without switching generations.
    let dry = run_sheaf(&[&root_arg, "--json", "purge", secret, "--live", "--dry-run"]);
    assert!(dry.status.success(), "purge dry-run failed: {}", stderr_str(&dry));
    let dry_val: Value = serde_json::from_str(&stdout_str(&dry)).unwrap();
    assert_eq!(dry_val["dry_run"], json!(true));
    assert!(dry_val["redacted_sheets"].as_u64().unwrap() >= 1);

    // Real purge with `--live` switches generations, redacts live file + history, deletes old gen.
    let purged = run_sheaf(&[&root_arg, "--json", "purge", secret, "--live"]);
    assert!(purged.status.success(), "purge failed: {}", stderr_str(&purged));
    let p_val: Value = serde_json::from_str(&stdout_str(&purged)).unwrap();
    assert_eq!(p_val["old_generation_deleted"], json!(true));
    assert!(p_val["new_generation"].as_u64().unwrap() > p_val["old_generation"].as_u64().unwrap());
    let live_text = std::fs::read_to_string(repo.path().join("config.txt")).unwrap();
    assert!(!live_text.contains(secret), "live file still contains secret: {live_text}");
    assert!(live_text.contains("XXXXXXXXXXXXXXXXXXXX"), "same-length redaction missing: {live_text}");

    // Time-travel grep across history must find 0 occurrences of the purged secret!
    let gr = run_sheaf(&[&root_arg, "--json", "grep", "--history", secret]);
    assert!(gr.status.success(), "grep after purge failed: {}", stderr_str(&gr));
    let gr_val: Value = serde_json::from_str(&stdout_str(&gr)).unwrap();
    assert_eq!(gr_val["count"], json!(0), "purged secret still found in grep: {gr_val}");

    // Doctor must report clean on the new generation.
    let doc = run_sheaf(&[&root_arg, "--json", "doctor"]);
    assert!(doc.status.success());
    let doc_val: Value = serde_json::from_str(&stdout_str(&doc)).unwrap();
    assert_eq!(doc_val["clean"], json!(true), "doctor not clean after purge: {doc_val}");

    // Now test persistent secret-free redaction rule (purge WITHOUT --live):
    let secret2 = "SUPER_SECRET_TOKEN_98765";
    std::fs::write(repo.path().join("config.txt"), format!("k={secret2}\n")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let p2 = run_sheaf(&[&root_arg, "--json", "purge", secret2]);
    assert!(p2.status.success(), "purge with rule failed: {}", stderr_str(&p2));
    let p2_val: Value = serde_json::from_str(&stdout_str(&p2)).unwrap();
    assert_eq!(p2_val["registered_rule"], json!(true));

    // Re-save the file containing secret2; persistent rule must redact it before storage!
    std::fs::write(repo.path().join("config.txt"), format!("k={secret2}\nextra=2\n")).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let gr2 = run_sheaf(&[&root_arg, "--json", "grep", "--history", secret2]);
    assert!(gr2.status.success());
    let gr2_val: Value = serde_json::from_str(&stdout_str(&gr2)).unwrap();
    assert_eq!(gr2_val["count"], json!(0), "persistent rule failed to redact re-capture: {gr2_val}");

    assert!(run_sheaf(&[&root_arg, "daemon", "stop"]).status.success());
}

#[test]
fn up_help_and_mount_flags_include_winfsp_attribution() {
    let up_help = run_sheaf(&["up", "--help"]);
    assert!(up_help.status.success(), "up --help failed: {}", stderr_str(&up_help));
    let out = stdout_str(&up_help);
    assert!(out.contains("--mount"), "missing --mount in up --help: {out}");
    assert!(out.contains("--in-place"), "missing --in-place in up --help: {out}");
    assert!(
        out.contains("WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos"),
        "missing WinFsp copyright in up --help: {out}"
    );
    assert!(
        out.contains("https://github.com/winfsp/winfsp"),
        "missing WinFsp repository URL in up --help: {out}"
    );

    let recover_help = run_sheaf(&["recover", "--help"]);
    assert!(recover_help.status.success());
    assert!(stdout_str(&recover_help).contains("--mount"));

    let doctor_help = run_sheaf(&["doctor", "--help"]);
    assert!(doctor_help.status.success());
    assert!(stdout_str(&doctor_help).contains("--mount"));
}

#[test]
fn mount_descriptor_redirects_cli_status_to_backing_root() {
    let tmp = tempfile::tempdir().unwrap();
    let backing = tmp.path().join("repo");
    let mount = tmp.path().join("repo.sheaf-mount");
    std::fs::create_dir_all(&backing).unwrap();
    std::fs::write(backing.join("hello.txt"), b"v1\n").unwrap();

    let init = run_sheaf(&["-C", backing.to_str().unwrap(), "--json", "init"]);
    assert!(init.status.success(), "init failed: {}", stderr_str(&init));

    // Synthesize a read-only separate mount surface pointing at `backing`.
    std::fs::create_dir_all(mount.join(".sheaf").join("run")).unwrap();
    std::fs::copy(
        backing.join(".sheaf").join("FORMAT"),
        mount.join(".sheaf").join("FORMAT"),
    )
    .unwrap();
    std::fs::write(
        mount.join(".sheaf").join("run").join("mount-v1.json"),
        serde_json::to_vec(&serde_json::json!({
            "schema": 1,
            "topology": "separate",
            "mount_id": "test",
            "backing_root": backing.display().to_string(),
            "visible_root": mount.display().to_string(),
        }))
        .unwrap(),
    )
    .unwrap();

    let st = run_sheaf(&["-C", mount.to_str().unwrap(), "--json", "status"]);
    assert!(st.status.success(), "status via mount failed: {}", stderr_str(&st));
    let val: Value = serde_json::from_str(&stdout_str(&st)).unwrap();
    let expected_backing = backing.canonicalize().unwrap();
    assert_eq!(
        std::path::PathBuf::from(val["root"].as_str().unwrap())
            .canonicalize()
            .unwrap(),
        expected_backing,
        "status from mount should resolve to physical backing_root: {val}"
    );
}

#[test]
fn usage_and_du_alias_work_offline_without_mutating_store() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    std::fs::write(root.join("alpha.txt"), "hello sheaf usage\n").unwrap();

    let init = run_sheaf(&["-C", root.to_str().unwrap(), "--json", "init"]);
    assert!(init.status.success(), "init failed: {}", stderr_str(&init));

    let st_before: Value = serde_json::from_str(&stdout_str(&run_sheaf(&[
        "-C",
        root.to_str().unwrap(),
        "--json",
        "status",
    ])))
    .unwrap();

    let u = run_sheaf(&["-C", root.to_str().unwrap(), "--json", "du"]);
    assert!(u.status.success(), "du failed: {}", stderr_str(&u));
    let u_val: Value = serde_json::from_str(&stdout_str(&u)).unwrap();
    assert_eq!(u_val["read_only"], json!(true));
    assert!(u_val["history"]["blobs"]["file_count"].as_u64().unwrap() >= 1);

    let st_after: Value = serde_json::from_str(&stdout_str(&run_sheaf(&[
        "-C",
        root.to_str().unwrap(),
        "--json",
        "status",
    ])))
    .unwrap();
    assert_eq!(st_before["last_lsn"], st_after["last_lsn"]);
    assert!(st_before["last_lsn"].is_u64());
}

#[test]
fn discover_and_compact_status_work_from_unenrolled_workspace() {
    let ws = tempfile::tempdir().unwrap();
    let ws_canon = ws.path().canonicalize().unwrap();
    let repo = ws_canon.join("proj_a");
    let git_only = ws_canon.join("proj_git");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::create_dir_all(git_only.join(".git")).unwrap();
    std::fs::write(repo.join("a.txt"), "hello\n").unwrap();

    let init = run_sheaf(&["-C", repo.to_str().unwrap(), "init"]);
    assert!(init.status.success(), "init: {}", stderr_str(&init));

    let compact = run_sheaf(&["-C", repo.to_str().unwrap(), "--json", "status", "--compact"]);
    assert!(compact.status.success(), "status --compact: {}", stderr_str(&compact));
    let cv: Value = serde_json::from_str(&stdout_str(&compact)).unwrap();
    assert_eq!(cv["compact"], json!(true));
    assert_eq!(cv["doctor_checked"], json!(false));
    assert_eq!(cv["integrity"], json!("unchecked"));

    let disc = run_sheaf(&["--json", "discover", ws_canon.to_str().unwrap(), "--doctor"]);
    assert!(disc.status.success(), "discover: {}", stderr_str(&disc));
    let dv: Value = serde_json::from_str(&stdout_str(&disc)).unwrap();
    let repos = dv["repos"].as_array().unwrap();
    assert!(repos.iter().any(|r| r["root"] == repo.to_str().unwrap() && r["integrity"] == "clean"));
    assert!(repos.iter().any(|r| r["root"] == git_only.to_str().unwrap() && r["kind"] == "unenrolled_git"));
}

#[test]
fn report_issue_cli_previews_offline_and_saves_private_draft_outside_repo() {
    let outside = tempfile::tempdir().unwrap();
    let draft_dir = tempfile::tempdir().unwrap();
    let out = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .env("SHEAF_ISSUE_DRAFT_DIR", draft_dir.path())
        .args([
            "--json",
            "report-issue",
            "--action",
            "save-draft",
            "--title",
            "CLI report offline test",
            "--description",
            "Saving a private issue draft works outside any Sheaf store.",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr_str(&out));
    let val: Value = serde_json::from_str(&stdout_str(&out)).unwrap();
    assert_eq!(val["status"], json!("draft_saved"));
    let draft_path = std::path::PathBuf::from(val["draft_path"].as_str().unwrap());
    assert!(draft_path.exists());
    assert!(draft_path.starts_with(draft_dir.path()));
}

#[test]
fn report_issue_blocks_draft_dir_inside_unenrolled_git_repo_and_agent_summary_works() {
    let git_only = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(git_only.path().join(".git")).unwrap();
    let blocked = Command::new(sheaf_bin())
        .current_dir(git_only.path())
        .env("SHEAF_ISSUE_DRAFT_DIR", "private/new-drafts")
        .args([
            "--json",
            "report-issue",
            "--action",
            "save-draft",
            "--title",
            "Containment check in unenrolled git repo",
            "--description",
            "Relative draft dir inside an unenrolled Git checkout must be refused.",
        ])
        .output()
        .unwrap();
    assert!(!blocked.status.success(), "draft dir inside git repo must fail");
    assert!(!git_only.path().join("private/new-drafts").exists());

    // M5: `sheaf view summary --json` works under `SHEAF_SESSION=agent/...`
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("f.txt"), "hi\n").unwrap();
    assert!(run_sheaf(&["-C", repo.path().to_str().unwrap(), "init"]).status.success());
    let _daemon = spawn_daemon(repo.path());
    let root_arg = format!("--root={}", repo.path().display());
    wait_for_daemon(&root_arg, Instant::now() + Duration::from_secs(15));
    let summary = Command::new(sheaf_bin())
        .env("SHEAF_SESSION", "agent/test-sess")
        .args([
            "-C",
            repo.path().to_str().unwrap(),
            "--json",
            "view",
            "summary",
        ])
        .output()
        .unwrap();
    assert!(
        summary.status.success(),
        "agent session summary failed: {}",
        stderr_str(&summary)
    );
    let sv: Value = serde_json::from_str(&stdout_str(&summary)).unwrap();
    assert_eq!(sv["session"], json!("agent/test-sess"));
}

#[test]
fn daemon_stop_then_immediate_start_succeeds_across_cycles() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::write(repo.path().join("seed.txt"), "seed\n").unwrap();
    let root_str = repo.path().to_str().unwrap();
    let init = run_sheaf(&["-C", root_str, "--json", "init"]);
    assert!(init.status.success(), "{}", stderr_str(&init));

    let start = run_sheaf(&["-C", root_str, "--json", "daemon", "start"]);
    assert!(start.status.success(), "initial start failed: {}", stderr_str(&start));

    for cycle in 0..3 {
        let stop = run_sheaf(&["-C", root_str, "--json", "daemon", "stop"]);
        assert!(
            stop.status.success(),
            "cycle {cycle} stop failed: {}",
            stderr_str(&stop)
        );
        // Immediately start again with zero sleep to exercise connection-reset / lock-release race.
        let restart = run_sheaf(&["-C", root_str, "--json", "daemon", "start"]);
        assert!(
            restart.status.success(),
            "cycle {cycle} immediate restart failed: {}",
            stderr_str(&restart)
        );
        let st = run_sheaf(&["-C", root_str, "--json", "status"]);
        assert!(
            st.status.success(),
            "cycle {cycle} status failed: {}",
            stderr_str(&st)
        );
    }

    let final_stop = run_sheaf(&["-C", root_str, "--json", "daemon", "stop"]);
    assert!(
        final_stop.status.success(),
        "final stop failed: {}",
        stderr_str(&final_stop)
    );
}

#[test]
fn phase_b_view_spawn_from_and_view_refresh_cli_flows() {
    let repo = tmp_repo(&[
        ("a.txt", "a0\n"),
        ("b.txt", "b0\n"),
        ("c.txt", "c0\n"),
    ]);
    init_repo(repo.path());
    std::fs::write(
        repo.path().join(".sheaf/config.toml"),
        "[capture]\nsettle_ms = 20\nreconcile_interval_s = 3600\n",
    )
    .unwrap();
    let root_arg = repo_arg(repo.path());
    let _daemon = spawn_daemon(repo.path());
    wait_for_daemon(&root_arg, Instant::now() + Duration::from_secs(15));

    // Edit a.txt -> wait for capture -> stamp chapter `cp1` -> advance a.txt again.
    let base_status: Value =
        serde_json::from_str(&stdout_str(&run_sheaf(&[&root_arg, "--json", "status"]))).unwrap();
    let lsn0 = base_status["last_lsn"].as_u64().unwrap();

    std::fs::write(repo.path().join("a.txt"), "a1\n").unwrap();
    let lsn_a1 = wait_for_entry(&root_arg, "a.txt", lsn0, Instant::now() + Duration::from_secs(10));
    let cp = run_sheaf(&[&root_arg, "--json", "chapter", "cp1"]);
    assert!(cp.status.success(), "chapter cp1: {}", stderr_str(&cp));

    std::fs::write(repo.path().join("a.txt"), "a2\n").unwrap();
    let _lsn_a2 = wait_for_entry(&root_arg, "a.txt", lsn_a1, Instant::now() + Duration::from_secs(10));

    // `view spawn --from chapter:cp1` and numeric `--from <LSN>` spawn historical snapshots.
    let sp_ch = run_sheaf(&[
        &root_arg,
        "--json",
        "view",
        "spawn",
        "hist-ch",
        "--from",
        "chapter:cp1",
        "--no-git-worktree",
    ]);
    assert!(sp_ch.status.success(), "view spawn --from chapter: {}", stderr_str(&sp_ch));
    let sp_ch_val: Value = serde_json::from_str(&stdout_str(&sp_ch)).unwrap();
    let hist_ch_root = PathBuf::from(sp_ch_val["view"]["root"].as_str().unwrap());
    assert_eq!(std::fs::read_to_string(hist_ch_root.join("a.txt")).unwrap(), "a1\n");

    let sp_num = run_sheaf(&[
        &root_arg,
        "--json",
        "view",
        "spawn",
        "hist-num",
        "--from",
        &lsn0.to_string(),
        "--no-git-worktree",
    ]);
    assert!(sp_num.status.success(), "view spawn --from numeric: {}", stderr_str(&sp_num));
    let sp_num_val: Value = serde_json::from_str(&stdout_str(&sp_num)).unwrap();
    let hist_num_root = PathBuf::from(sp_num_val["view"]["root"].as_str().unwrap());
    assert_eq!(std::fs::read_to_string(hist_num_root.join("a.txt")).unwrap(), "a0\n");

    // Spawn live view `v_work`, create clean main update on `a.txt` and collision on `b.txt`.
    let sp_live = run_sheaf(&[
        &root_arg,
        "--json",
        "view",
        "spawn",
        "v_work",
        "--no-git-worktree",
    ]);
    assert!(sp_live.status.success(), "spawn v_work: {}", stderr_str(&sp_live));
    let sp_live_val: Value = serde_json::from_str(&stdout_str(&sp_live)).unwrap();
    let live_root = PathBuf::from(sp_live_val["view"]["root"].as_str().unwrap());

    std::fs::write(live_root.join("b.txt"), "view-b\n").unwrap();
    std::fs::write(live_root.join("c.txt"), "view-c\n").unwrap();

    let st_pre: Value =
        serde_json::from_str(&stdout_str(&run_sheaf(&[&root_arg, "--json", "status"]))).unwrap();
    let lsn_pre = st_pre["last_lsn"].as_u64().unwrap();
    std::fs::write(repo.path().join("a.txt"), "a3-main\n").unwrap();
    std::fs::write(repo.path().join("b.txt"), "b1-main\n").unwrap();
    std::fs::write(repo.path().join("c.txt"), "c1-main\n").unwrap();
    let _ = wait_for_entry(&root_arg, "c.txt", lsn_pre, Instant::now() + Duration::from_secs(10));
    let _ = wait_for_entry(&root_arg, "b.txt", lsn_pre, Instant::now() + Duration::from_secs(10));
    let _ = wait_for_entry(&root_arg, "a.txt", lsn_pre, Instant::now() + Duration::from_secs(10));

    // `--dry-run` succeeds (exit 0) and reports `aborted: true` + `diverged` without modifying disk.
    let dry = run_sheaf(&[&root_arg, "--json", "view", "refresh", "v_work", "--dry-run"]);
    assert!(dry.status.success(), "dry-run refresh failed: {}", stderr_str(&dry));
    let dry_val: Value = serde_json::from_str(&stdout_str(&dry)).unwrap();
    assert_eq!(dry_val["dry_run"], json!(true));
    assert_eq!(dry_val["aborted"], json!(true));
    assert!(dry_val["diverged"].as_array().unwrap().iter().any(|v| v == "b.txt"));
    assert_eq!(std::fs::read_to_string(live_root.join("a.txt")).unwrap(), "a2\n");

    // Non-dry-run refresh with collisions exits non-zero cleanly, emitting `--json` on stdout + error on stderr.
    let aborted_json = run_sheaf(&[&root_arg, "--json", "view", "refresh", "v_work"]);
    assert!(!aborted_json.status.success(), "aborted refresh must exit non-zero");
    let ab_out: Value = serde_json::from_str(&stdout_str(&aborted_json)).expect("stdout JSON on aborted refresh");
    assert_eq!(ab_out["aborted"], json!(true));
    let ab_err: Value = serde_json::from_str(&stderr_str(&aborted_json)).expect("stderr error JSON");
    assert_eq!(ab_err["error"]["code"], json!("view_diverged"));

    // Human mode also prints diverged paths and exits non-zero.
    let aborted_human = run_sheaf(&[&root_arg, "view", "refresh", "v_work"]);
    assert!(!aborted_human.status.success());
    assert!(stdout_str(&aborted_human).contains("b.txt"), "{}", stdout_str(&aborted_human));
    assert!(stdout_str(&aborted_human).contains("aborted"), "{}", stdout_str(&aborted_human));

    // Resolve `c.txt` via `--reset-path` while keeping `b.txt` via `--keep-diverged`.
    let resolved = run_sheaf(&[
        &root_arg,
        "--json",
        "view",
        "refresh",
        "v_work",
        "--reset-path",
        "c.txt",
        "--keep-diverged",
    ]);
    assert!(resolved.status.success(), "refresh keep+reset failed: {}", stderr_str(&resolved));
    let res_val: Value = serde_json::from_str(&stdout_str(&resolved)).unwrap();
    assert_eq!(res_val["aborted"], json!(false));
    assert_eq!(res_val["reset_paths"], json!(["c.txt"]));
    assert_eq!(res_val["kept_diverged_paths"], json!(["b.txt"]));
    assert!(res_val["refreshed_paths"].as_array().unwrap().iter().any(|v| v == "a.txt"));
    assert_eq!(std::fs::read_to_string(live_root.join("a.txt")).unwrap(), "a3-main\n");
    assert_eq!(std::fs::read_to_string(live_root.join("b.txt")).unwrap(), "view-b\n");
    assert_eq!(std::fs::read_to_string(live_root.join("c.txt")).unwrap(), "c1-main\n");

    assert!(run_sheaf(&[&root_arg, "daemon", "stop"]).status.success());
}

#[test]
fn phase_b_commit_chapters_and_log_expand_cli_flows() {
    let repo = tmp_repo(&[("seed.txt", "seed\n")]);
    let git = |args: &[&str]| {
        let st = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(args)
            .env("GIT_AUTHOR_NAME", "Tester")
            .env("GIT_AUTHOR_EMAIL", "tester@example.com")
            .env("GIT_COMMITTER_NAME", "Tester")
            .env("GIT_COMMITTER_EMAIL", "tester@example.com")
            .status()
            .expect("run git");
        assert!(st.success(), "git {args:?} failed");
    };
    git(&["init", "-b", "main"]);
    git(&["config", "user.name", "Tester"]);
    git(&["config", "user.email", "tester@example.com"]);
    git(&["add", "seed.txt"]);
    git(&["commit", "-m", "initial commit"]);

    init_repo(repo.path());
    std::fs::write(
        repo.path().join(".sheaf/config.toml"),
        "[capture]\nsettle_ms = 20\nreconcile_interval_s = 3600\n",
    )
    .unwrap();
    let root_arg = repo_arg(repo.path());
    let _daemon = spawn_daemon(repo.path());
    wait_for_daemon(&root_arg, Instant::now() + Duration::from_secs(15));

    let st0: Value =
        serde_json::from_str(&stdout_str(&run_sheaf(&[&root_arg, "--json", "status"]))).unwrap();
    let mut lsn = st0["last_lsn"].as_u64().unwrap();

    // Chapter c1: a.txt with external-ref
    std::fs::write(repo.path().join("a.txt"), "alpha\n").unwrap();
    lsn = wait_for_entry(&root_arg, "a.txt", lsn, Instant::now() + Duration::from_secs(10));
    assert!(
        run_sheaf(&[&root_arg, "chapter", "c1", "--external-ref", "pr-101"])
            .status
            .success()
    );

    // Chapter c2: b.txt
    std::fs::write(repo.path().join("b.txt"), "beta\n").unwrap();
    lsn = wait_for_entry(&root_arg, "b.txt", lsn, Instant::now() + Duration::from_secs(10));
    assert!(run_sheaf(&[&root_arg, "chapter", "c2"]).status.success());

    // Live WIP file after c2 must stay preserved on disk.
    std::fs::write(repo.path().join("wip.txt"), "uncommitted wip\n").unwrap();
    let _ = wait_for_entry(&root_arg, "wip.txt", lsn, Instant::now() + Duration::from_secs(10));

    // Dry-run chapter commit defaults to `mode: "stack"`.
    let dry = Command::new(sheaf_bin())
        .args([&root_arg, "--json", "commit", "--chapter", "c1", "--chapter", "c2", "--dry-run"])
        .env("GIT_AUTHOR_NAME", "Tester")
        .env("GIT_AUTHOR_EMAIL", "tester@example.com")
        .env("GIT_COMMITTER_NAME", "Tester")
        .env("GIT_COMMITTER_EMAIL", "tester@example.com")
        .output()
        .unwrap();
    assert!(dry.status.success(), "dry-run commit: {}", stderr_str(&dry));
    let dry_val: Value = serde_json::from_str(&stdout_str(&dry)).unwrap();
    assert_eq!(dry_val["mode"], json!("stack"));
    assert_eq!(dry_val["commits"].as_array().unwrap().len(), 2);
    assert_eq!(dry_val["live_worktree_preserved"], json!(true));

    // Real stack commit (human output) creates 2 commits and preserves wip.txt.
    let commit_out = Command::new(sheaf_bin())
        .args([&root_arg, "commit", "--chapter", "c1", "--chapter", "c2"])
        .env("GIT_AUTHOR_NAME", "Tester")
        .env("GIT_AUTHOR_EMAIL", "tester@example.com")
        .env("GIT_COMMITTER_NAME", "Tester")
        .env("GIT_COMMITTER_EMAIL", "tester@example.com")
        .output()
        .unwrap();
    assert!(commit_out.status.success(), "commit: {}", stderr_str(&commit_out));
    let commit_txt = stdout_str(&commit_out);
    assert!(commit_txt.contains("committed 2 commit(s) (stack mode)"), "{commit_txt}");
    assert!(commit_txt.contains("chapters=[c1]"), "{commit_txt}");
    assert!(commit_txt.contains("chapters=[c2]"), "{commit_txt}");
    assert!(commit_txt.contains("Sheaf-Chapter: c1"), "{commit_txt}");
    assert!(commit_txt.contains("Sheaf-External-Ref: pr-101"), "{commit_txt}");
    assert!(commit_txt.contains("collapsed chapters:"), "{commit_txt}");
    assert!(commit_txt.contains("live worktree: preserved"), "{commit_txt}");
    assert_eq!(
        std::fs::read_to_string(repo.path().join("wip.txt")).unwrap(),
        "uncommitted wip\n"
    );

    // Default `sheaf log` folds collapsed chapters and hints `--expand`.
    let folded_out = run_sheaf(&[&root_arg, "log"]);
    assert!(folded_out.status.success(), "log: {}", stderr_str(&folded_out));
    let folded_txt = stdout_str(&folded_out);
    assert!(folded_txt.contains("folded 1 chapter(s)"), "{folded_txt}");
    assert!(folded_txt.contains("sheet(s)"), "{folded_txt}");
    assert!(folded_txt.contains("--expand"), "{folded_txt}");
    assert!(!folded_txt.contains("chapter 1 \"c1\""), "{folded_txt}");

    // `sheaf log --expand` unfolds collapsed chapters and omits the `--expand` hint.
    let expanded_out = run_sheaf(&[&root_arg, "log", "--expand"]);
    assert!(expanded_out.status.success(), "log --expand: {}", stderr_str(&expanded_out));
    let expanded_txt = stdout_str(&expanded_out);
    assert!(expanded_txt.contains("[collapsed in "), "{expanded_txt}");
    assert!(expanded_txt.contains("\"c1\""), "{expanded_txt}");
    assert!(expanded_txt.contains("\"c2\""), "{expanded_txt}");
    assert!(!expanded_txt.contains("--expand"), "{expanded_txt}");

    // Stop daemon and verify offline `sheaf log` and `sheaf log --expand` match!
    assert!(run_sheaf(&[&root_arg, "daemon", "stop"]).status.success());
    let off_folded = run_sheaf(&[&root_arg, "--json", "log"]);
    assert!(off_folded.status.success(), "offline log: {}", stderr_str(&off_folded));
    let off_val: Value = serde_json::from_str(&stdout_str(&off_folded)).unwrap();
    assert_eq!(off_val["expanded"], json!(false));

    let off_exp = run_sheaf(&[&root_arg, "--json", "log", "--expand"]);
    assert!(off_exp.status.success(), "offline log --expand: {}", stderr_str(&off_exp));
    let off_exp_val: Value = serde_json::from_str(&stdout_str(&off_exp)).unwrap();
    assert_eq!(off_exp_val["expanded"], json!(true));
    assert!(
        off_exp_val["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["kind"] == "chapter" && e["label"] == "c1" && e["collapsed"] == json!(true))
    );
}

#[test]
fn phase_b_daemon_hub_and_subscribe_cli_flows() {
    let repo_a = tmp_repo(&[("a.txt", "alpha\n")]);
    let repo_b = tmp_repo(&[("b.txt", "beta\n")]);
    let outside = tempfile::tempdir().unwrap();
    let sock_dir = tempfile::tempdir().unwrap();
    let hub_sock = sock_dir.path().join("hub-v2.sock");
    let hub_sock_str = hub_sock.to_str().unwrap().to_owned();
    let sheafd = sheafd_bin();
    let sheafd_str = sheafd.to_str().unwrap().to_owned();

    init_repo(repo_a.path());
    init_repo(repo_b.path());
    let canon_a = repo_a.path().canonicalize().unwrap();
    let canon_b = repo_b.path().canonicalize().unwrap();

    struct HubStopGuard {
        sheaf: PathBuf,
        sock: String,
    }
    impl Drop for HubStopGuard {
        fn drop(&mut self) {
            let _ = Command::new(&self.sheaf)
                .args(["daemon", "hub", "stop", "--socket", &self.sock])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }
    let _hub_guard = HubStopGuard {
        sheaf: sheaf_bin(),
        sock: hub_sock_str.clone(),
    };

    // Start hub from OUTSIDE any .sheaf repository!
    let start = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args([
            "--json",
            "daemon",
            "hub",
            "start",
            "--socket",
            &hub_sock_str,
            "--root",
            repo_a.path().to_str().unwrap(),
            "--idle-unload-s",
            "60",
            "--sheafd",
            &sheafd_str,
            "--timeout-ms",
            "15000",
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(start.status.success(), "hub start failed: {}", stderr_str(&start));
    let start_val: Value = serde_json::from_str(&stdout_str(&start)).unwrap();
    assert_eq!(start_val["ready"], json!(true));
    assert_eq!(start_val["socket"], json!(hub_sock_str));

    // Starting a second hub on the same answering socket must be refused.
    let dup = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args([
            "--json",
            "daemon",
            "hub",
            "start",
            "--socket",
            &hub_sock_str,
            "--sheafd",
            &sheafd_str,
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!dup.status.success(), "duplicate hub start must fail");
    let dup_err: Value = serde_json::from_str(&stderr_str(&dup)).unwrap();
    assert_eq!(dup_err["error"]["code"], json!("already_running"));

    // Hub status from outside any repo.
    let st1 = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args(["daemon", "hub", "status", "--socket", &hub_sock_str])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(st1.status.success(), "hub status: {}", stderr_str(&st1));
    let st1_txt = stdout_str(&st1);
    assert!(st1_txt.contains(&canon_a.display().to_string()), "{st1_txt}");
    assert!(st1_txt.contains("state: loaded"), "{st1_txt}");
    assert!(st1_txt.contains("compat_socket:"), "{st1_txt}");

    // Enroll repo_b via explicit path from outside any repo.
    let en = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args([
            "--json",
            "daemon",
            "hub",
            "enroll",
            "--socket",
            &hub_sock_str,
            repo_b.path().to_str().unwrap(),
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(en.status.success(), "hub enroll: {}", stderr_str(&en));
    let en_val: Value = serde_json::from_str(&stdout_str(&en)).unwrap();
    assert_eq!(en_val["enrolled"], json!(true));
    assert_eq!(en_val["root"], json!(canon_b.display().to_string()));

    // Spawn `sheaf subscribe` filtering to `repo_b` and `chapter_open` on the hub socket.
    let mut sub_child = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args([
            "subscribe",
            "--socket",
            &hub_sock_str,
            "--root",
            repo_b.path().to_str().unwrap(),
            "--event",
            "chapter_open",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sheaf subscribe");
    let sub_stdout = sub_child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let reader_handle = std::thread::spawn(move || {
        use std::io::BufRead;
        let reader = std::io::BufReader::new(sub_stdout);
        for line in reader.lines() {
            match line {
                Ok(l) => {
                    if tx.send(l).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });

    // Give subscribe a brief moment to complete the initial subscribe handshake before emitting.
    std::thread::sleep(Duration::from_millis(150));

    // Stamp a chapter on repo_a (must be filtered out) then on repo_b (must arrive).
    assert!(
        run_sheaf(&[&repo_arg(repo_a.path()), "chapter", "ch-a"])
            .status
            .success()
    );
    assert!(
        run_sheaf(&[&repo_arg(repo_b.path()), "chapter", "ch-b"])
            .status
            .success()
    );

    let line = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("expected StreamEvent NDJSON line from sheaf subscribe");
    let ev: Value = serde_json::from_str(&line).expect("valid StreamEvent JSON line");
    assert_eq!(ev["version"], json!(2));
    assert_eq!(ev["event"], json!("chapter_open"));
    assert_eq!(ev["root"], json!(canon_b.display().to_string()));
    assert_eq!(ev["data"]["label"], json!("ch-b"));

    // Cleanly stop subscribe child, detach repo_b, and stop hub.
    let _ = sub_child.kill();
    let _ = sub_child.wait();
    let _ = reader_handle.join();

    let det = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args([
            "--json",
            "daemon",
            "hub",
            "detach",
            "--socket",
            &hub_sock_str,
            repo_b.path().to_str().unwrap(),
        ])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(det.status.success(), "hub detach: {}", stderr_str(&det));
    assert_eq!(
        serde_json::from_str::<Value>(&stdout_str(&det)).unwrap()["detached"],
        json!(true)
    );

    let stop = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args(["--json", "daemon", "hub", "stop", "--socket", &hub_sock_str])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(stop.status.success(), "hub stop: {}", stderr_str(&stop));
    assert!(!hub_sock.exists(), "hub socket should be cleaned up after stop");

    let after_stop = Command::new(sheaf_bin())
        .current_dir(outside.path())
        .args(["--json", "daemon", "hub", "status", "--socket", &hub_sock_str])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!after_stop.status.success());
    let err_val: Value = serde_json::from_str(&stderr_str(&after_stop)).unwrap();
    assert_eq!(err_val["error"]["code"], json!("daemon_not_running"));
}

