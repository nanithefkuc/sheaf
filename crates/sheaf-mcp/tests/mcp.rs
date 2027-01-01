//! Consumer-visible MCP tests: isolated temp repos and staged binary paths
//! only. Never touches the development tree's store.
//!
//! Binary resolution: `*_TEST_BIN` env (host staging), else the cargo-built
//! binary or its staged siblings. Daemon-dependent tests require a staged
//! `sheafd`.

#![cfg(target_os = "linux")]

use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use sheaf_mcp::server::{MCP_PROTOCOL_VERSION, MAX_INPUT_LINE_BYTES};

struct Server {
    child: Child,
    stdin: std::process::ChildStdin,
    received: mpsc::Receiver<String>,
    reader: Option<std::thread::JoinHandle<()>>,
}

/// Kills the spawned daemon on every exit path, including a failing
/// assertion; `std::process::Command` has no `kill_on_drop` on this
/// toolchain.
struct DaemonGuard(Child);

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Deterministic teardown: kill the server child, reap it, and join the
/// stdout reader thread (which ends on the child's EOF).
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(handle) = self.reader.take() {
            let _ = handle.join();
        }
    }
}

fn mcp_bin() -> PathBuf {
    if let Ok(path) = std::env::var("SHEAF_MCP_TEST_BIN") {
        return PathBuf::from(path);
    }
    if let Ok(path) = std::env::var("CARGO_BIN_EXE_sheaf-mcp") {
        return PathBuf::from(path);
    }
    panic!("stage the sheaf-mcp binary and set SHEAF_MCP_TEST_BIN, or run via cargo test");
}

fn sheaf_bin() -> PathBuf {
    if let Ok(path) = std::env::var("SHEAF_TEST_BIN") {
        return PathBuf::from(path);
    }
    let self_bin = mcp_bin();
    let sibling = self_bin.parent().expect("binary path").join("sheaf");
    assert!(
        sibling.is_file(),
        "stage sheaf next to the sheaf-mcp binary (or set SHEAF_TEST_BIN); looked at {}",
        sibling.display()
    );
    sibling
}

fn sheafd_bin() -> PathBuf {
    if let Ok(path) = std::env::var("SHEAFD_TEST_BIN") {
        return PathBuf::from(path);
    }
    let sibling = mcp_bin().parent().expect("binary path").join("sheafd");
    assert!(
        sibling.is_file(),
        "stage sheafd next to the staged binaries (or set SHEAFD_TEST_BIN); looked at {}",
        sibling.display()
    );
    sibling
}

fn spawn_server(root: &Path) -> Server {
    let root_arg = root.display().to_string();
    let mut child = Command::new(mcp_bin())
        .args(["--root", root_arg.as_str()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn sheaf-mcp");
    let stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let (sender, received) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let reader = std::io::BufReader::new(stdout);
        for line in reader.lines() {
            match line {
                Ok(line) => {
                    if sender.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    Server {
        child,
        stdin,
        received,
        reader: Some(reader),
    }
}

fn send(server: &mut Server, message: &Value) {
    serde_json::to_writer(&mut server.stdin, message).expect("write to sheaf-mcp stdin");
    server.stdin.write_all(b"\n").expect("newline");
    server.stdin.flush().expect("flush");
}

fn send_raw(server: &mut Server, raw: &str) {
    server.stdin.write_all(raw.as_bytes()).expect("raw write");
    server.stdin.flush().expect("flush");
}

fn recv(server: &Server) -> Value {
    let line = server
        .received
        .recv_timeout(Duration::from_secs(60))
        .expect("no response from sheaf-mcp");
    serde_json::from_str(&line).unwrap_or_else(|err| panic!("invalid JSON from sheaf-mcp: {err}: {line}"))
}

fn expect_error(server: &Server, id: Value, code: i64) -> Value {
    let response = recv(server);
    assert_eq!(response["id"], id, "response id mismatch: {response}");
    let error = response
        .get("error")
        .unwrap_or_else(|| panic!("expected an error response: {response}"));
    assert_eq!(error["code"], code, "unexpected error code: {response}");
    response
}

fn initialized_repo() -> tempfile::TempDir {
    let repo = tempfile::tempdir().expect("temp dir");
    std::fs::write(repo.path().join("alpha.txt"), "base\n").expect("fixture");
    let output = Command::new(sheaf_bin())
        .args(["-C", &repo.path().display().to_string(), "init"])
        .stdin(Stdio::null())
        .output()
        .expect("run sheaf init");
    assert!(
        output.status.success(),
        "staged sheaf init failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    repo
}

#[test]
fn initialize_ping_and_notifications_get_no_response() {
    let repo = initialized_repo();
    let mut server = spawn_server(repo.path());

    send(
        &mut server,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "0" }
            }
        }),
    );
    let response = recv(&server);
    assert_eq!(response["id"], 1);
    let result = response.get("result").expect("initialize result");
    assert_eq!(result["serverInfo"]["name"], "sheaf-mcp");
    assert_eq!(result["sheaf"]["protocol_version"], 2);
    assert_eq!(result["sheaf"]["tool_set"], "v2_read_only");
    assert!(result["protocolVersion"].is_string());

    // A notification receives no response: the next message must be the ping.
    send(&mut server, &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }));
    let response = recv(&server);
    assert_eq!(response["id"], 2, "notification must not consume responses");
    assert_eq!(response["result"], json!({}));
}

#[test]
fn tools_list_is_versioned_and_read_only() {
    let repo = initialized_repo();
    let mut server = spawn_server(repo.path());
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }));
    let _ = recv(&server);
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }));
    let response = recv(&server);
    let tools = response["result"]["tools"].as_array().expect("tools array");
    let names: Vec<&str> = tools.iter().map(|tool| tool["name"].as_str().unwrap()).collect();
    let mut expected: Vec<&str> = vec![
        "sheaf_v2_status",
        "sheaf_v2_log",
        "sheaf_v2_diff",
        "sheaf_v2_doctor",
        "sheaf_v2_recover",
        "sheaf_v2_grep",
        "sheaf_v2_drafts",
        "sheaf_v2_session_summary",
        "sheaf_v2_usage",
        "sheaf_v2_discover",
        "sheaf_v2_report_issue",
    ];
    expected.sort();
    let mut got = names.clone();
    got.sort();
    assert_eq!(got, expected, "tool set must be exactly the read-only v2 set");
    for tool in tools {
        assert_eq!(tool["inputSchema"]["additionalProperties"], json!(false));
        assert_eq!(tool["inputSchema"]["type"], json!("object"));
        assert_eq!(tool["annotations"]["readOnlyHint"], json!(true));
        assert_eq!(tool["annotations"]["destructiveHint"], json!(false));
        let props = tool["inputSchema"]["properties"].as_object().unwrap();
        for (arg_name, schema) in props {
            assert!(
                schema["description"].as_str().is_some_and(|s| !s.is_empty()),
                "missing description for arg `{arg_name}` on `{}`",
                tool["name"]
            );
        }
        let name = tool["name"].as_str().unwrap();
        assert!(name.starts_with("sheaf_v2_"), "versioned tool names required: {name}");
        for forbidden in ["undo", "redo", "chapter", "rewind", "up", "down", "shutdown"] {
            assert!(!name.contains(forbidden), "mutation tool leaked into the list: {name}");
        }
    }
}

#[test]
fn protocol_errors_are_explicit() {
    let repo = initialized_repo();
    let mut server = spawn_server(repo.path());

    // Malformed JSON: parse error with null id.
    send_raw(&mut server, "not json{\n");
    expect_error(&mut server, Value::Null, -32700);

    // Unknown method.
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 2, "method": "bogus/method" }));
    expect_error(&mut server, json!(2), -32601);

    // Missing method member.
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 3 }));
    expect_error(&mut server, json!(3), -32600);

    send(&mut server, &json!({ "jsonrpc": "1.0", "id": 5, "method": "ping" }));
    expect_error(&mut server, json!(5), -32600);
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": {}, "method": "ping" }));
    expect_error(&mut server, Value::Null, -32600);

    server.stdin.write_all(b"\xff\n").expect("invalid UTF-8 frame");
    server.stdin.flush().expect("flush");
    expect_error(&mut server, Value::Null, -32700);
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 6, "method": "ping" }));
    assert_eq!(recv(&server), json!({ "jsonrpc": "2.0", "id": 6, "result": {} }));

    // Oversized input line: bounded, explicit rejection. The server cannot
    // parse an id out of a line it refuses to read, so the id is null.
    let mut huge = String::from("{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"ping\",\"padding\":\"");
    huge.push_str(&"x".repeat(MAX_INPUT_LINE_BYTES));
    huge.push_str("\"}\n");
    send_raw(&mut server, &huge);
    expect_error(&mut server, Value::Null, -32700);
}

#[test]
fn tools_call_rejects_bad_params_and_method_injection() {
    let repo = initialized_repo();
    let mut server = spawn_server(repo.path());

    // Unknown (mutation) tool name.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                 "params": { "name": "sheaf_v2_undo", "arguments": {} } }),
    );
    expect_error(&mut server, json!(1), -32602);

    // Method injection through arguments is rejected as an unknown argument.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": { "name": "sheaf_v2_status", "arguments": { "method": "undo" } } }),
    );
    expect_error(&mut server, json!(2), -32602);

    // Wrong argument types.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                 "params": { "name": "sheaf_v2_log", "arguments": { "limit": "many" } } }),
    );
    expect_error(&mut server, json!(3), -32602);
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                 "params": { "name": "sheaf_v2_diff", "arguments": { "from": 1.5 } } }),
    );
    expect_error(&mut server, json!(4), -32602);

    // Enum enforcement: read-only drafts tool must reject write actions (`put`/`clear`).
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                 "params": { "name": "sheaf_v2_drafts", "arguments": { "action": "clear" } } }),
    );
    expect_error(&mut server, json!(5), -32602);
}

#[test]
fn tool_without_daemon_reports_isolated_error() {
    let repo = initialized_repo();
    let mut server = spawn_server(repo.path());
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                 "params": { "name": "sheaf_v2_status", "arguments": {} } }),
    );
    let response = recv(&server);
    assert_eq!(response["id"], 1);
    let result = response["result"].as_object().expect("tools/call result");
    assert_eq!(result["isError"], json!(true));
    let text = result["content"][0]["text"].as_str().expect("error text");
    assert!(
        text.contains("daemon") || text.contains("control-v2.sock"),
        "error must diagnose the missing daemon: {text}"
    );
}

#[test]
fn tool_calls_return_real_daemon_responses() {
    let repo = initialized_repo();
    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn staged sheafd"),
    );

    let mut server = spawn_server(repo.path());
    // Wait for daemon readiness through the MCP tool itself.
    let deadline = Instant::now() + Duration::from_secs(30);
    let status_result = loop {
        send(
            &mut server,
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": { "name": "sheaf_v2_status", "arguments": {} } }),
        );
        let response = recv(&server);
        if response["result"]["isError"] == json!(false) {
            break response["result"]["structuredContent"].clone();
        }
        assert!(
            Instant::now() < deadline,
            "daemon never became ready through MCP: {response}"
        );
        std::thread::sleep(Duration::from_millis(250));
    };
    for field in ["root", "backend"] {
        assert!(status_result.get(field).is_some(), "status result missing `{field}`: {status_result}");
    }

    for (id, name, arguments) in [
        (2, "sheaf_v2_log", json!({ "limit": 5 })),
        (3, "sheaf_v2_doctor", json!({})),
        (4, "sheaf_v2_grep", json!({ "pattern": "base" })),
    ] {
        send(
            &mut server,
            &json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call",
                     "params": { "name": name, "arguments": arguments } }),
        );
        let response = recv(&server);
        assert_eq!(response["result"]["isError"], json!(false), "{name} failed: {response}");
        assert!(response["result"]["structuredContent"].is_object());
    }
    drop(daemon);
}

#[test]
fn root_argument_is_required_and_v1_is_refused() {
    // Missing --root: startup failure, nonzero exit.
    let output = Command::new(mcp_bin())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .expect("run sheaf-mcp");
    assert!(!output.status.success());

    // Legacy v1 root: refused at startup.
    let repo = tempfile::tempdir().expect("temp dir");
    std::fs::create_dir(repo.path().join(".sheaf")).expect("v1 dir");
    std::fs::write(repo.path().join(".sheaf/config.toml"), "format_version = 2\n").expect("v1 config");
    let output = Command::new(mcp_bin())
        .args(["--root", &repo.path().display().to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("run sheaf-mcp");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr).to_lowercase();
    assert!(stderr.contains("legacy") || stderr.contains("v1"), "stderr: {stderr}");

    // Non-store root: refused with an init hint.
    let dir = tempfile::tempdir().expect("temp dir");
    let output = Command::new(mcp_bin())
        .args(["--root", &dir.path().display().to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("run sheaf-mcp");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("sheaf init"), "stderr: {stderr}");
}

fn spawn_server_with_env(root: &Path, envs: &[(&str, &str)]) -> Server {
    let root_arg = root.display().to_string();
    let mut cmd = Command::new(mcp_bin());
    cmd.args(["--root", root_arg.as_str()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn sheaf-mcp");
    let stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let (sender, received) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let reader = std::io::BufReader::new(stdout);
        for line in reader.lines() {
            match line {
                Ok(line) => {
                    if sender.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    Server {
        child,
        stdin,
        received,
        reader: Some(reader),
    }
}

#[test]
fn write_mode_exposes_mutating_tools_and_enforces_agent_permissions() {
    let repo = initialized_repo();
    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    let mut server = spawn_server_with_env(
        repo.path(),
        &[
            ("SHEAF_MCP_ALLOW_WRITE", "1"),
            ("SHEAF_ACTOR", "agent/claude"),
            ("SHEAF_SESSION", "agent/claude-test"),
        ],
    );

    // Wait for daemon readiness.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        send(
            &mut server,
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": { "name": "sheaf_v2_status", "arguments": {} } }),
        );
        let response = recv(&server);
        if response["result"]["isError"] == json!(false) {
            break;
        }
        assert!(Instant::now() < deadline, "daemon never ready: {response}");
        std::thread::sleep(Duration::from_millis(200));
    }

    // initialize reports read-write mode and actor/session.
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {} }));
    let init = recv(&server);
    assert_eq!(init["result"]["sheaf"]["tool_set"], json!("v2_read_write"));
    assert_eq!(init["result"]["sheaf"]["allow_write"], json!(true));
    assert_eq!(init["result"]["sheaf"]["actor"], json!("agent/claude"));

    // tools/list includes write tools.
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list" }));
    let list = recv(&server);
    let names: Vec<&str> = list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    for expected in [
        "sheaf_v2_chapter",
        "sheaf_v2_undo",
        "sheaf_v2_redo",
        "sheaf_v2_rewind",
        "sheaf_v2_compact",
        "sheaf_v2_gc",
        "sheaf_v2_branch",
        "sheaf_v2_reconcile",
    ] {
        assert!(names.contains(&expected), "missing write tool {expected}: {names:?}");
    }

    // Stamp a pinned chapter via MCP.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                 "params": { "name": "sheaf_v2_chapter",
                             "arguments": { "label": "turn-1", "pinned": true } } }),
    );
    let ch = recv(&server);
    assert_eq!(ch["result"]["isError"], json!(false), "chapter failed: {ch}");
    assert_eq!(ch["result"]["structuredContent"]["chapter"]["pinned"], json!(true));

    // Edit alpha.txt on disk (captured as non-agent actor) and reconcile.
    std::fs::write(repo.path().join("alpha.txt"), "base\nhuman edit\n").expect("write");
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                 "params": { "name": "sheaf_v2_reconcile", "arguments": {} } }),
    );
    let _ = recv(&server);

    // Find the sheet id of the human edit from log.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                 "params": { "name": "sheaf_v2_log", "arguments": { "path": "alpha.txt" } } }),
    );
    let log = recv(&server);
    let entries = log["result"]["structuredContent"]["entries"].as_array().unwrap();
    let newest_sheet = entries
        .iter()
        .find(|e| e["kind"] == "sheet")
        .expect("at least one sheet")["lsn"]
        .as_u64()
        .unwrap();

    // Agent attempts to undo that sheet even with force=true -> MUST be forbidden (§7).
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                 "params": { "name": "sheaf_v2_undo",
                             "arguments": { "sheets": [newest_sheet], "force": true } } }),
    );
    let undo_resp = recv(&server);
    assert_eq!(undo_resp["result"]["isError"], json!(true), "must refuse other actor's sheet: {undo_resp}");
    let err_text = undo_resp["result"]["content"][0]["text"].as_str().unwrap();
    assert!(err_text.contains("forbidden"), "expected forbidden error, got: {err_text}");
    // Worktree must be untouched.
    assert_eq!(
        std::fs::read_to_string(repo.path().join("alpha.txt")).unwrap(),
        "base\nhuman edit\n"
    );

    // Branch create/list/rename/delete via MCP.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 8, "method": "tools/call",
                 "params": { "name": "sheaf_v2_branch",
                             "arguments": { "action": "create", "name": "snap-1" } } }),
    );
    assert_eq!(recv(&server)["result"]["isError"], json!(false));

    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 9, "method": "tools/call",
                 "params": { "name": "sheaf_v2_branch",
                             "arguments": { "action": "rename", "name": "snap-1", "new_name": "snap-2" } } }),
    );
    assert_eq!(recv(&server)["result"]["isError"], json!(false));

    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/call",
                 "params": { "name": "sheaf_v2_branch",
                             "arguments": { "action": "delete", "name": "snap-2" } } }),
    );
    assert_eq!(recv(&server)["result"]["isError"], json!(false));

    // GC dry-run reports pinned chapter.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/call",
                 "params": { "name": "sheaf_v2_gc",
                             "arguments": { "dry_run": true, "horizon_days": 0 } } }),
    );
    let gc = recv(&server);
    assert_eq!(gc["result"]["isError"], json!(false), "gc failed: {gc}");
    let pins = gc["result"]["structuredContent"]["pinned_chapters"].as_array().unwrap();
    assert!(pins.iter().any(|p| p["label"] == "turn-1"), "pinned chapter missing: {gc}");

    // Exact per-sheet diff via MCP returns distinct before/after for the edit sheet.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 12, "method": "tools/call",
                 "params": { "name": "sheaf_v2_diff",
                             "arguments": { "sheet": newest_sheet } } }),
    );
    let sdiff = recv(&server);
    assert_eq!(sdiff["result"]["isError"], json!(false), "sheet diff failed: {sdiff}");
    let f = &sdiff["result"]["structuredContent"]["files"][0];
    assert_eq!(f["changed"], json!(true));
    assert_ne!(f["before"]["text"], f["after"]["text"]);

    drop(daemon);
}

#[test]
fn dynamic_mode_resolves_v2_subdirectories_and_refuses_v1() {
    let repo = initialized_repo();
    let subdir = repo.path().join("nested/dir");
    std::fs::create_dir_all(&subdir).expect("mkdir nested");

    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    // Spawn sheaf-mcp in --dynamic mode (no --root required).
    let mut child = Command::new(mcp_bin())
        .arg("--dynamic")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn sheaf-mcp --dynamic");
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (sender, received) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let reader = std::io::BufReader::new(stdout);
        for line in reader.lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
    let mut server = Server {
        child,
        stdin,
        received,
        reader: Some(reader),
    };

    // initialize advertises dynamic_root: true and non-empty instructions.
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }));
    let init = recv(&server);
    assert_eq!(init["result"]["sheaf"]["dynamic_root"], json!(true));
    assert!(init["result"]["instructions"].as_str().is_some_and(|s| !s.is_empty()));

    // tools/list includes optional `root` argument on every tool.
    send(&mut server, &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }));
    let list = recv(&server);
    for tool in list["result"]["tools"].as_array().unwrap() {
        assert!(
            tool["inputSchema"]["properties"].get("root").is_some(),
            "dynamic mode must expose `root` property on {}",
            tool["name"]
        );
    }

    // Wait for daemon readiness via nested subdirectory `root`.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        send(
            &mut server,
            &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                     "params": { "name": "sheaf_v2_status",
                                 "arguments": { "root": subdir.display().to_string() } } }),
        );
        let resp = recv(&server);
        if resp["result"]["isError"] == json!(false) {
            break;
        }
        assert!(Instant::now() < deadline, "daemon never ready via dynamic root: {resp}");
        std::thread::sleep(Duration::from_millis(200));
    }

    // Read-only drafts list works cleanly.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                 "params": { "name": "sheaf_v2_drafts",
                             "arguments": { "action": "list", "root": subdir.display().to_string() } } }),
    );
    let drafts = recv(&server);
    assert_eq!(drafts["result"]["isError"], json!(false), "drafts list failed: {drafts}");
    assert_eq!(drafts["result"]["structuredContent"]["drafts"], json!([]));

    // Legacy v1 root passed to dynamic mode is strictly refused.
    let v1 = tempfile::tempdir().expect("temp v1");
    std::fs::create_dir(v1.path().join(".sheaf")).unwrap();
    std::fs::write(v1.path().join(".sheaf/config.toml"), "format_version = 2\n").unwrap();
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                 "params": { "name": "sheaf_v2_status",
                             "arguments": { "root": v1.path().display().to_string() } } }),
    );
    let v1_resp = recv(&server);
    assert_eq!(v1_resp["result"]["isError"], json!(true));
    let msg = v1_resp["result"]["content"][0]["text"].as_str().unwrap().to_lowercase();
    assert!(msg.contains("legacy") || msg.contains("v1"), "unexpected error: {msg}");

    drop(daemon);
}

#[test]
fn mcp_view_defaults_to_stub_boundary_and_retains_cli_and_opt_in_worktree() {
    let repo = tempfile::tempdir().expect("temp dir");
    std::fs::write(repo.path().join("alpha.txt"), "base\n").unwrap();
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.name", "Sheaf Test"][..],
        &["config", "user.email", "sheaf@example.test"][..],
        &["add", "alpha.txt"][..],
        &["commit", "-m", "initial"][..],
    ] {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(args)
            .output()
            .expect("git init");
        assert!(out.status.success(), "git {:?} failed", args);
    }
    let init_out = Command::new(sheaf_bin())
        .args(["-C", &repo.path().display().to_string(), "init"])
        .stdin(Stdio::null())
        .output()
        .expect("sheaf init");
    assert!(init_out.status.success());

    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    let mut server = spawn_server_with_env(
        repo.path(),
        &[
            ("SHEAF_MCP_ALLOW_WRITE", "1"),
            ("SHEAF_ACTOR", "agent/claude"),
            ("SHEAF_SESSION", "agent/claude-view-test"),
        ],
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        send(
            &mut server,
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": { "name": "sheaf_v2_status", "arguments": {} } }),
        );
        let resp = recv(&server);
        if resp["result"]["isError"] == json!(false) {
            break;
        }
        assert!(Instant::now() < deadline, "daemon never ready: {resp}");
        std::thread::sleep(Duration::from_millis(200));
    }

    let wt_list = || {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(["worktree", "list", "--porcelain"])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    let wt_before = wt_list();

    // 1. Omitted no_git_worktree in MCP defaults to stub_boundary (no git worktree registration).
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "spawn", "name": "mcp-default" } } }),
    );
    let sp_default = recv(&server);
    assert_eq!(sp_default["result"]["isError"], json!(false), "{sp_default}");
    let sc_default = &sp_default["result"]["structuredContent"]["view"];
    assert_eq!(sc_default["git_mode"], json!("stub_boundary"));
    assert_eq!(sc_default["git_worktree_requested"], json!(false));
    assert_eq!(wt_list(), wt_before);

    let v_default_root = PathBuf::from(sc_default["root"].as_str().unwrap());
    let toplevel_out = Command::new("git")
        .arg("-C")
        .arg(&v_default_root)
        .args(["rev-parse", "--show-toplevel"])
        .output()
        .unwrap();
    assert!(
        toplevel_out.status.success(),
        "expected isolated stub git boundary to succeed: {}",
        String::from_utf8_lossy(&toplevel_out.stderr)
    );
    let toplevel_path = PathBuf::from(String::from_utf8_lossy(&toplevel_out.stdout).trim());
    assert_eq!(
        toplevel_path.canonicalize().unwrap(),
        v_default_root.canonicalize().unwrap()
    );
    let common_out = Command::new("git")
        .arg("-C")
        .arg(&v_default_root)
        .args(["rev-parse", "--git-common-dir"])
        .output()
        .unwrap();
    assert!(common_out.status.success());
    let common_path = v_default_root.join(String::from_utf8_lossy(&common_out.stdout).trim());
    assert_eq!(
        common_path.canonicalize().unwrap(),
        v_default_root.join(".git").canonicalize().unwrap()
    );
    assert!(v_default_root.join(".git/SHEAF_VIEW_BOUNDARY").is_file());
    assert_eq!(wt_list(), wt_before);

    std::fs::write(v_default_root.join("alpha.txt"), "base\nmcp default edit\n").unwrap();
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "apply", "name": "mcp-default" } } }),
    );
    assert_eq!(recv(&server)["result"]["isError"], json!(false));
    assert_eq!(
        std::fs::read_to_string(repo.path().join("alpha.txt")).unwrap(),
        "base\nmcp default edit\n"
    );
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "drop", "name": "mcp-default" } } }),
    );
    assert_eq!(recv(&server)["result"]["isError"], json!(false));
    assert_eq!(wt_list(), wt_before);

    // 2. Explicit no_git_worktree: false in MCP opts into a real linked Git worktree.
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "spawn", "name": "mcp-wt", "no_git_worktree": false } } }),
    );
    let sp_wt = recv(&server);
    assert_eq!(sp_wt["result"]["isError"], json!(false), "{sp_wt}");
    let sc_wt = &sp_wt["result"]["structuredContent"]["view"];
    assert_eq!(sc_wt["git_mode"], json!("linked_worktree"));
    assert_eq!(sc_wt["git_worktree_requested"], json!(true));
    assert_ne!(wt_list(), wt_before);
    let v_wt_root = PathBuf::from(sc_wt["root"].as_str().unwrap());
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&v_wt_root)
            .arg("status")
            .output()
            .unwrap()
            .status
            .success()
    );
    send(
        &mut server,
        &json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "drop", "name": "mcp-wt" } } }),
    );
    assert_eq!(recv(&server)["result"]["isError"], json!(false));
    assert_eq!(wt_list(), wt_before);

    // 3. Interactive CLI default remains linked_worktree when --no-git-worktree is omitted.
    let cli_sp = Command::new(sheaf_bin())
        .args(["-C", &repo.path().display().to_string(), "--json", "view", "spawn", "cli-wt"])
        .output()
        .expect("sheaf view spawn");
    assert!(cli_sp.status.success(), "{}", String::from_utf8_lossy(&cli_sp.stderr));
    let cli_val: Value = serde_json::from_slice(&cli_sp.stdout).unwrap();
    assert_eq!(cli_val["view"]["git_mode"], json!("linked_worktree"));
    let cli_dr = Command::new(sheaf_bin())
        .args(["-C", &repo.path().display().to_string(), "--json", "view", "drop", "cli-wt"])
        .output()
        .unwrap();
    assert!(cli_dr.status.success());
    assert_eq!(wt_list(), wt_before);

    drop(daemon);
}

#[test]
fn mcp_temporary_view_ownership_summary_finish_and_orphan_recovery() {
    let repo = initialized_repo();
    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    let mut parent = spawn_server_with_env(
        repo.path(),
        &[
            ("SHEAF_MCP_ALLOW_WRITE", "1"),
            ("SHEAF_ACTOR", "agent/claude"),
            ("SHEAF_SESSION", "agent/parent-session"),
        ],
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        send(
            &mut parent,
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": { "name": "sheaf_v2_status", "arguments": {} } }),
        );
        let resp = recv(&parent);
        if resp["result"]["isError"] == json!(false) {
            break;
        }
        assert!(Instant::now() < deadline, "daemon never ready: {resp}");
        std::thread::sleep(Duration::from_millis(200));
    }

    // Spawn a temporary View via MCP (defaults to temporary + owner_pid = parent MCP PID).
    send(
        &mut parent,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "spawn", "name": "crash-exp", "purpose": "test crash" } } }),
    );
    let sp = recv(&parent);
    assert_eq!(sp["result"]["isError"], json!(false), "{sp}");
    let v = &sp["result"]["structuredContent"]["view"];
    assert_eq!(v["policy"], json!("temporary"));
    assert_eq!(v["owner_session"], json!("agent/parent-session"));
    let v_root = PathBuf::from(v["root"].as_str().unwrap());

    // Edit a file without syncing, then inspect read-only session summary.
    std::fs::write(v_root.join("alpha.txt"), "base\nMCP_UNOBSERVED_CRASH_EDIT\n").unwrap();
    send(
        &mut parent,
        &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                 "params": { "name": "sheaf_v2_session_summary", "arguments": {} } }),
    );
    let sum = recv(&parent);
    assert_eq!(sum["result"]["isError"], json!(false), "{sum}");
    let sc = &sum["result"]["structuredContent"];
    assert_eq!(sc["owned_count"], json!(1));
    assert_eq!(sc["owned_views"][0]["has_pending_capture"], json!(true));

    // Simulate parent crash/exit (Server::drop kills & reaps parent MCP process).
    drop(parent);

    // Fresh recovery MCP session detects crashed parent's View as orphan candidate & cleans up safely.
    let mut recovery = spawn_server_with_env(
        repo.path(),
        &[
            ("SHEAF_MCP_ALLOW_WRITE", "1"),
            ("SHEAF_ACTOR", "agent/claude"),
            ("SHEAF_SESSION", "agent/recovery-session"),
        ],
    );
    send(
        &mut recovery,
        &json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "orphans" } } }),
    );
    let orph = recv(&recovery);
    assert_eq!(orph["result"]["isError"], json!(false), "{orph}");
    assert_eq!(
        orph["result"]["structuredContent"]["candidates"].as_array().unwrap().len(),
        1
    );

    send(
        &mut recovery,
        &json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "cleanup" } } }),
    );
    let cl = recv(&recovery);
    assert_eq!(cl["result"]["isError"], json!(false), "{cl}");
    assert_eq!(cl["result"]["structuredContent"]["cleaned"].as_array().unwrap().len(), 1);
    assert!(!v_root.exists());

    // Unobserved edit from before crash was captured before directory removal and stays searchable.
    send(
        &mut recovery,
        &json!({ "jsonrpc": "2.0", "id": 12, "method": "tools/call",
                 "params": { "name": "sheaf_v2_grep",
                             "arguments": { "pattern": "MCP_UNOBSERVED_CRASH_EDIT", "history": true } } }),
    );
    let gr = recv(&recovery);
    assert_eq!(gr["result"]["isError"], json!(false), "{gr}");
    assert_eq!(gr["result"]["structuredContent"]["count"], json!(1), "{gr}");

    drop(daemon);
}

#[test]
fn mcp_view_selective_cherry_pick_requires_plan_token_and_preserves_edits() {
    let repo = initialized_repo();
    let mut base = String::new();
    for i in 0..16 {
        base.push_str(&format!("row_{i}\n"));
    }
    std::fs::write(repo.path().join("notes.txt"), &base).unwrap();

    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    let mut client = spawn_server_with_env(
        repo.path(),
        &[
            ("SHEAF_MCP_ALLOW_WRITE", "1"),
            ("SHEAF_ACTOR", "agent/cherry"),
            ("SHEAF_SESSION", "agent/cherry-1"),
        ],
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        send(
            &mut client,
            &json!({ "jsonrpc": "2.0", "id": 900, "method": "tools/call",
                     "params": { "name": "sheaf_v2_grep", "arguments": { "pattern": "row_8" } } }),
        );
        let resp = recv(&client);
        if resp["result"]["isError"] == json!(false)
            && resp["result"]["structuredContent"]["count"].as_u64().unwrap_or(0) >= 1
        {
            break;
        }
        assert!(Instant::now() < deadline, "notes.txt never captured: {resp}");
        std::thread::sleep(Duration::from_millis(150));
    }

    send(
        &mut client,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "spawn", "name": "cp-v" } } }),
    );
    let sp = recv(&client);
    assert_eq!(sp["result"]["isError"], json!(false), "{sp}");
    let v_root = PathBuf::from(sp["result"]["structuredContent"]["view"]["root"].as_str().unwrap());

    // Edit two distant hunks in the View and concurrently edit main in the middle.
    let mut main_lines: Vec<String> = base.lines().map(|l| format!("{l}\n")).collect();
    main_lines[8] = "row_8_MAIN_EDIT\n".to_owned();
    std::fs::write(repo.path().join("notes.txt"), main_lines.concat()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        send(
            &mut client,
            &json!({ "jsonrpc": "2.0", "id": 901, "method": "tools/call",
                     "params": { "name": "sheaf_v2_grep", "arguments": { "pattern": "row_8_MAIN_EDIT" } } }),
        );
        let gr = recv(&client);
        if gr["result"]["structuredContent"]["count"].as_u64().unwrap_or(0) >= 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut view_lines: Vec<String> = base.lines().map(|l| format!("{l}\n")).collect();
    view_lines[0] = "row_0_VIEW_A\n".to_owned();
    view_lines[15] = "row_15_VIEW_B\n".to_owned();
    std::fs::write(v_root.join("notes.txt"), view_lines.concat()).unwrap();

    send(
        &mut client,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "diff", "name": "cp-v" } } }),
    );
    let diff = recv(&client);
    assert_eq!(diff["result"]["isError"], json!(false), "{diff}");
    let hunks = diff["result"]["structuredContent"]["files"][0]["hunks"]
        .as_array()
        .unwrap();
    assert_eq!(hunks.len(), 2, "{diff}");
    let h0 = hunks[0]["id"].as_str().unwrap().to_owned();
    let h1 = hunks[1]["id"].as_str().unwrap().to_owned();

    // Sub-path apply without plan_token fails.
    send(
        &mut client,
        &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "apply", "name": "cp-v", "hunks": [h0] } } }),
    );
    let missing_tok = recv(&client);
    assert_eq!(missing_tok["result"]["isError"], json!(true), "{missing_tok}");

    // Dry-run preview returns plan_token, resulting_diff, excluded_edits.
    send(
        &mut client,
        &json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "apply", "name": "cp-v", "hunks": [h0], "dry_run": true } } }),
    );
    let dry = recv(&client);
    assert_eq!(dry["result"]["isError"], json!(false), "{dry}");
    let sc = &dry["result"]["structuredContent"];
    let tok = sc["plan_token"].as_str().unwrap().to_owned();
    assert!(!sc["resulting_diff"].as_array().unwrap().is_empty(), "{dry}");
    assert!(!sc["excluded_edits"].as_array().unwrap().is_empty(), "{dry}");

    // Apply with plan_token merges h0 into main while preserving row_8_MAIN_EDIT and leaving h1.
    send(
        &mut client,
        &json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "apply", "name": "cp-v", "hunks": [h0], "plan_token": tok } } }),
    );
    let app = recv(&client);
    assert_eq!(app["result"]["isError"], json!(false), "{app}");
    let final_notes = std::fs::read_to_string(repo.path().join("notes.txt")).unwrap();
    assert!(final_notes.contains("row_0_VIEW_A\n"), "{final_notes}");
    assert!(final_notes.contains("row_8_MAIN_EDIT\n"), "{final_notes}");
    assert!(!final_notes.contains("row_15_VIEW_B\n"), "{final_notes}");

    // Diff now shows only h1 unapplied.
    send(
        &mut client,
        &json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "diff", "name": "cp-v" } } }),
    );
    let diff2 = recv(&client);
    let rem = diff2["result"]["structuredContent"]["files"][0]["hunks"]
        .as_array()
        .unwrap();
    assert_eq!(rem.len(), 1, "{diff2}");
    assert_eq!(rem[0]["id"], json!(h1));

    drop(daemon);
}

#[test]
fn mcp_usage_reports_views_history_and_readonly() {
    let repo = initialized_repo();
    std::fs::write(repo.path().join("big_main_only.bin"), vec![b'M'; 128 * 1024]).unwrap();

    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    let mut client = spawn_server_with_env(
        repo.path(),
        &[("SHEAF_MCP_ALLOW_WRITE", "1"), ("SHEAF_ACTOR", "agent/u")],
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        send(
            &mut client,
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": { "name": "sheaf_v2_diff", "arguments": {} } }),
        );
        let d = recv(&client);
        if d["result"]["isError"] == json!(false)
            && d["result"]["structuredContent"]["files"]
                .as_array()
                .is_some_and(|a| a.iter().any(|f| f["path"] == "big_main_only.bin"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "big_main_only.bin never captured: {d}");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Read-only server exposes sheaf_v2_usage even when writes are disabled.
    let mut ro = spawn_server(repo.path());
    send(
        &mut client,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": { "name": "sheaf_v2_view",
                             "arguments": { "action": "spawn", "name": "u-view" } } }),
    );
    let sp = recv(&client);
    let v_root = PathBuf::from(sp["result"]["structuredContent"]["view"]["root"].as_str().unwrap());
    std::fs::write(v_root.join("extra_view.txt"), vec![b'V'; 16 * 1024]).unwrap();

    let lsn_before = {
        send(&mut ro, &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": { "name": "sheaf_v2_status", "arguments": {} } }));
        recv(&ro)["result"]["structuredContent"]["last_lsn"].as_u64().unwrap()
    };

    send(
        &mut ro,
        &json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                 "params": { "name": "sheaf_v2_usage", "arguments": {} } }),
    );
    let u = recv(&ro);
    assert_eq!(u["result"]["isError"], json!(false), "{u}");
    let sc = &u["result"]["structuredContent"];
    assert_eq!(sc["read_only"], json!(true));
    assert_eq!(sc["views"]["active"].as_array().unwrap().len(), 1);
    assert!(sc["history"]["blobs"].is_object());
    assert!(sc["history"]["wal_segments"].is_object());

    let lsn_after = {
        send(&mut ro, &json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": { "name": "sheaf_v2_status", "arguments": {} } }));
        recv(&ro)["result"]["structuredContent"]["last_lsn"].as_u64().unwrap()
    };
    assert_eq!(lsn_before, lsn_after, "usage must never advance LSN");

    drop(daemon);
}

#[test]
fn mcp_discover_multi_repo_readiness_view_exclusion_and_pinned_isolation() {
    let ws = tempfile::tempdir().unwrap();
    let ws_root = ws.path().canonicalize().unwrap();

    // Two v2 repos + one unenrolled git repo + one out-of-store View.
    let repo1 = ws_root.join("svc_one");
    let repo2 = ws_root.join("svc_two");
    let git_only = ws_root.join("plain_git");
    let ext_view = ws_root.join("views_ext").join("v1");
    std::fs::create_dir_all(&repo1).unwrap();
    std::fs::create_dir_all(&repo2).unwrap();
    std::fs::create_dir_all(git_only.join(".git")).unwrap();
    std::fs::write(repo1.join("one.txt"), b"one\n").unwrap();
    std::fs::write(repo2.join("two.txt"), b"two\n").unwrap();

    let init1 = Command::new(sheaf_bin())
        .args(["-C", repo1.to_str().unwrap(), "init"])
        .output()
        .unwrap();
    assert!(init1.status.success());
    std::fs::write(
        repo1.join(".sheaf/config.toml"),
        format!("[views]\nroot = \"{}\"\n", ws_root.join("views_ext/{view}").display()),
    )
    .unwrap();
    let init2 = Command::new(sheaf_bin())
        .args(["-C", repo2.to_str().unwrap(), "init"])
        .output()
        .unwrap();
    assert!(init2.status.success());

    // Start daemon on repo1, leave repo2 offline.
    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon1 = DaemonGuard(
        daemon_cmd
            .args(["run", "--root", repo1.to_str().unwrap(), "--backend", "watcher"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    let mut dyn_srv = {
        let mut child = Command::new(mcp_bin())
            .args(["--dynamic"])
            .current_dir(&ws_root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            let mut br = std::io::BufReader::new(stdout);
            loop {
                let mut l = String::new();
                match br.read_line(&mut l) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = l.trim();
                        if !trimmed.is_empty() {
                            let _ = tx.send(trimmed.to_owned());
                        }
                    }
                }
            }
        });
        Server { child, stdin, received: rx, reader: Some(reader) }
    };

    // Wait for daemon1 ready & spawn out-of-store View on repo1.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        send(&mut dyn_srv, &json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "sheaf_v2_status", "arguments": { "root": repo1.to_str().unwrap(), "compact": true } }
        }));
        let st = recv(&dyn_srv);
        if st["result"]["isError"] == json!(false) {
            let sc = &st["result"]["structuredContent"];
            assert_eq!(sc["compact"], json!(true));
            assert_eq!(sc["doctor_checked"], json!(false));
            assert_eq!(sc["integrity"], json!("unchecked"));
            break;
        }
        assert!(Instant::now() < deadline, "repo1 not ready: {st}");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Also create the out-of-store View via CLI so read-only MCP discovers it.
    let v_sp = Command::new(sheaf_bin())
        .args(["-C", repo1.to_str().unwrap(), "view", "spawn", "v1", "--no-git-worktree", "--json"])
        .output()
        .unwrap();
    assert!(v_sp.status.success(), "{}", String::from_utf8_lossy(&v_sp.stderr));
    assert!(ext_view.is_dir());

    // Dynamic server called from unenrolled `ws_root` without `root` guides to sheaf_v2_discover.
    send(&mut dyn_srv, &json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": "sheaf_v2_status", "arguments": {} }
    }));
    let no_store = recv(&dyn_srv);
    assert_eq!(no_store["result"]["isError"], json!(true));
    assert!(no_store["result"]["content"][0]["text"].as_str().unwrap().contains("sheaf_v2_discover"));

    // sheaf_v2_discover finds repo1 (healthy), repo2 (offline), git_only (not_enrolled), excludes ext_view.
    send(&mut dyn_srv, &json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "sheaf_v2_discover", "arguments": { "run_doctor": true } }
    }));
    let disc = recv(&dyn_srv);
    assert_eq!(disc["result"]["isError"], json!(false), "{disc}");
    let sc = &disc["result"]["structuredContent"];
    let repos = sc["repos"].as_array().unwrap();
    let r1 = repos.iter().find(|r| r["root"] == repo1.to_str().unwrap()).unwrap();
    assert_eq!(r1["readiness"], json!("healthy"), "{r1}");
    assert_eq!(r1["doctor_checked"], json!(true));
    assert_eq!(r1["integrity"], json!("clean"));
    let r2 = repos.iter().find(|r| r["root"] == repo2.to_str().unwrap()).unwrap();
    assert_eq!(r2["readiness"], json!("offline"), "{r2}");
    assert_eq!(r2["doctor_checked"], json!(true));
    assert!(repos.iter().any(|r| r["root"] == git_only.to_str().unwrap() && r["kind"] == "unenrolled_git"));
    assert!(!repos.iter().any(|r| r["root"] == ext_view.to_str().unwrap()));

    // Targeting ext_view directly resolves both store_root and view_root/view_name.
    send(&mut dyn_srv, &json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "sheaf_v2_discover", "arguments": { "targets": [ext_view.to_str().unwrap()] } }
    }));
    let vt = recv(&dyn_srv);
    assert_eq!(vt["result"]["isError"], json!(false), "{vt}");
    let mvs = vt["result"]["structuredContent"]["managed_views_targeted"].as_array().unwrap();
    assert_eq!(mvs.len(), 1, "{vt}");
    assert_eq!(mvs[0]["view_name"], json!("v1"));
    assert_eq!(mvs[0]["store_root"], json!(repo1.to_str().unwrap()));

    // Targeting nested source files and subdirectories resolves to their owning v2 repo or managed View.
    std::fs::create_dir_all(repo1.join("src").join("sub")).unwrap();
    let nested_src = repo1.join("src").join("sub").join("mod.rs");
    std::fs::write(&nested_src, "pub fn nested() {}\n").unwrap();
    std::fs::create_dir_all(ext_view.join("src")).unwrap();
    let nested_view_file = ext_view.join("src").join("edit.rs");
    std::fs::write(&nested_view_file, "pub fn v() {}\n").unwrap();

    send(&mut dyn_srv, &json!({
        "jsonrpc": "2.0", "id": 41, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_discover",
            "arguments": {
                "targets": [
                    nested_src.to_str().unwrap(),
                    repo1.join("src").to_str().unwrap(),
                    nested_view_file.to_str().unwrap()
                ]
            }
        }
    }));
    let nested_res = recv(&dyn_srv);
    assert_eq!(nested_res["result"]["isError"], json!(false), "{nested_res}");
    let nsc = &nested_res["result"]["structuredContent"];
    assert!(
        nsc["inaccessible_paths"].as_array().unwrap().is_empty(),
        "{nested_res}"
    );
    let nrepos = nsc["repos"].as_array().unwrap();
    assert_eq!(nrepos.len(), 1, "{nested_res}");
    assert_eq!(nrepos[0]["root"], json!(repo1.to_str().unwrap()));
    assert_eq!(nrepos[0]["readiness"], json!("healthy"));
    let nmvs = nsc["managed_views_targeted"].as_array().unwrap();
    assert_eq!(nmvs.len(), 1, "{nested_res}");
    assert_eq!(nmvs[0]["store_root"], json!(repo1.to_str().unwrap()));
    assert_eq!(nmvs[0]["view_name"], json!("v1"));
    assert_eq!(nsc["resolved_targets"].as_array().unwrap().len(), 3, "{nested_res}");

    // Pinned-server isolation refuses workspace outside pinned root.
    let mut pinned = spawn_server(&repo1);
    send(&mut pinned, &json!({
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": { "name": "sheaf_v2_discover", "arguments": { "workspace": ws_root.to_str().unwrap() } }
    }));
    let p_err = recv(&pinned);
    assert_eq!(p_err["result"]["isError"], json!(true), "{p_err}");

    drop(daemon1);
}

fn spawn_dynamic_in(dir: &Path, extra_env: &[(&str, &str)]) -> Server {
    let mut cmd = Command::new(mcp_bin());
    cmd.args(["--dynamic"])
        .current_dir(dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().unwrap();
    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut br = std::io::BufReader::new(stdout);
        loop {
            let mut l = String::new();
            match br.read_line(&mut l) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let trimmed = l.trim();
                    if !trimmed.is_empty() {
                        let _ = tx.send(trimmed.to_owned());
                    }
                }
            }
        }
    });
    Server {
        child,
        stdin,
        received: rx,
        reader: Some(reader),
    }
}

#[test]
fn mcp_report_issue_privacy_gates_publish_isolation_duplicates_and_ambiguous_fallback() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::os::unix::fs::PermissionsExt;

    let empty_dir = tempfile::tempdir().unwrap();
    let draft_dir = tempfile::tempdir().unwrap();
    let proj_dir = tempfile::tempdir().unwrap();
    let secret_repo = proj_dir.path().join("acme-secret-client-proj");
    std::fs::create_dir_all(&secret_repo).unwrap();
    std::fs::write(secret_repo.join("x.txt"), b"x\n").unwrap();
    let init = Command::new(sheaf_bin())
        .args(["-C", secret_repo.to_str().unwrap(), "init"])
        .output()
        .unwrap();
    assert!(init.status.success());

    // Start local mock HTTP tracker: handles (1) clean GET -> POST 201,
    // (2) duplicate GET -> [{"number":99}], (3) ambiguous POST -> abrupt close!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let tracker_url = format!("http://{addr}/issues");

    let post_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let post_count_srv = std::sync::Arc::clone(&post_count);
    let mode = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)); // 0=normal, 1=dup, 2=ambig
    let mode_srv = std::sync::Arc::clone(&mode);

    let srv_thread = std::thread::spawn(move || {
        for stream_res in listener.incoming() {
            let Ok(mut stream) = stream_res else { break };
            let mut buf = [0u8; 8192];
            let n = stream.read(&mut buf).unwrap_or(0);
            if n == 0 {
                continue;
            }
            let req = String::from_utf8_lossy(&buf[..n]);
            let cur_mode = mode_srv.load(std::sync::atomic::Ordering::SeqCst);
            if req.starts_with("STOP ") {
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
                break;
            }
            if req.starts_with("GET ") {
                if cur_mode == 1 {
                    let body = r#"[{"number":99,"url":"http://tracker.local/issues/99"}]"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes());
                } else {
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]",
                    );
                }
            } else if req.starts_with("POST ") {
                post_count_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if cur_mode == 2 {
                    // Drop TCP stream immediately without a complete HTTP response -> ambiguous!
                    drop(stream);
                    continue;
                }
                let body = r#"{"number":100,"url":"http://tracker.local/issues/100"}"#;
                let resp = format!(
                    "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        }
    });

    // 1. Offline & outside any store works for preview (even with SHEAF_MCP_ALLOW_WRITE unset!).
    // Note: intentionally set SHEAF_MCP_ALLOW_WRITE=1 WITHOUT SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1
    // to prove write-mode alone does NOT authorize submitting!
    let mut write_no_pub = spawn_dynamic_in(
        empty_dir.path(),
        &[
            ("SHEAF_MCP_ALLOW_WRITE", "1"),
            ("SHEAF_ISSUE_TRACKER_URL", &tracker_url),
            ("SHEAF_ISSUE_DRAFT_DIR", &draft_dir.path().display().to_string()),
        ],
    );
    send(&mut write_no_pub, &json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "title": "Watcher defers rename burst cleanly",
                "description": "Under rapid rename bursts daemon logs warning without losing data."
            }
        }
    }));
    let pv = recv(&write_no_pub);
    assert_eq!(pv["result"]["isError"], json!(false), "{pv}");
    let sc = &pv["result"]["structuredContent"];
    assert_eq!(sc["status"], json!("preview"));
    assert_eq!(sc["publish_enabled"], json!(false));
    let tok = sc["approval_token"].as_str().unwrap().to_owned();

    // Privacy gate blocks repo basename, secret token, local path without echoing sensitive data.
    send(&mut write_no_pub, &json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "root": secret_repo.to_str().unwrap(),
                "title": "Crash in acme-secret-client-proj",
                "description": "Key sk-LiveSecretKey999999999 leaked near /home/bob/work"
            }
        }
    }));
    let blocked = recv(&write_no_pub);
    assert_eq!(blocked["result"]["isError"], json!(false), "{blocked}");
    let bsc = &blocked["result"]["structuredContent"];
    assert_eq!(bsc["blocked"], json!(true), "{blocked}");
    let b_str = blocked.to_string();
    assert!(!b_str.contains("sk-LiveSecretKey999999999"));
    assert!(!b_str.contains("/home/bob/work"));

    // Submit refused when only SHEAF_MCP_ALLOW_WRITE=1 is set (SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH != 1).
    send(&mut write_no_pub, &json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "action": "submit",
                "title": "Watcher defers rename burst cleanly",
                "description": "Under rapid rename bursts daemon logs warning without losing data.",
                "approval_token": tok
            }
        }
    }));
    let no_pub = recv(&write_no_pub);
    assert_eq!(no_pub["result"]["isError"], json!(true), "{no_pub}");
    drop(write_no_pub);

    // 2. Read-only MCP (SHEAF_MCP_ALLOW_WRITE unset!) WITH SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1:
    // proves the two gates are completely independent!
    let mut pub_srv = spawn_dynamic_in(
        &secret_repo,
        &[
            ("SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH", "1"),
            ("SHEAF_ISSUE_TRACKER_URL", &tracker_url),
            ("SHEAF_ISSUE_DRAFT_DIR", &draft_dir.path().display().to_string()),
        ],
    );

    // Works even with dead/offline daemon: store_format present, daemon_status offline, zero leak of repo path.
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 10, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "title": "Daemon offline diagnostic check",
                "description": "Status command handles unreachable socket."
            }
        }
    }));
    let pv2 = recv(&pub_srv);
    let pv2_sc = &pv2["result"]["structuredContent"];
    assert_eq!(pv2_sc["facts"]["daemon_status"], json!("offline"), "{pv2}");
    assert!(!pv2.to_string().contains("acme-secret-client-proj"), "{pv2}");
    let tok2 = pv2_sc["approval_token"].as_str().unwrap().to_owned();

    // Tampered token refused cleanly before network I/O.
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 11, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "action": "submit",
                "title": "Daemon offline diagnostic check",
                "description": "Status command handles unreachable socket.",
                "approval_token": "sheaf-issue-00000000000000000000000000000000"
            }
        }
    }));
    let bad_tok = recv(&pub_srv);
    assert_eq!(bad_tok["result"]["isError"], json!(true), "{bad_tok}");
    assert_eq!(post_count.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Valid token submits cleanly.
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 12, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "action": "submit",
                "title": "Daemon offline diagnostic check",
                "description": "Status command handles unreachable socket.",
                "approval_token": tok2
            }
        }
    }));
    let sub_ok = recv(&pub_srv);
    assert_eq!(sub_ok["result"]["isError"], json!(false), "{sub_ok}");
    assert_eq!(sub_ok["result"]["structuredContent"]["status"], json!("submitted"));
    assert_eq!(post_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Re-submitting the already-submitted payload hits the private local idempotency ledger (NO second POST).
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 13, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "action": "submit",
                "title": "Daemon offline diagnostic check",
                "description": "Status command handles unreachable socket.",
                "approval_token": tok2
            }
        }
    }));
    let local_dup = recv(&pub_srv);
    assert_eq!(local_dup["result"]["structuredContent"]["status"], json!("duplicate_found"), "{local_dup}");
    assert_eq!(post_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Remote duplicate detected on a new payload -> GET finds remote match, NO second POST.
    mode.store(1, std::sync::atomic::Ordering::SeqCst);
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 14, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "title": "Remote duplicate check payload",
                "description": "Separate report tested against remote duplicate search."
            }
        }
    }));
    let tok_rem = recv(&pub_srv)["result"]["structuredContent"]["approval_token"]
        .as_str()
        .unwrap()
        .to_owned();
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 15, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "action": "submit",
                "title": "Remote duplicate check payload",
                "description": "Separate report tested against remote duplicate search.",
                "approval_token": tok_rem
            }
        }
    }));
    let dup = recv(&pub_srv);
    assert_eq!(dup["result"]["structuredContent"]["status"], json!("duplicate_found"), "{dup}");
    assert_eq!(post_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Ambiguous network failure -> ambiguous status + 0600 private draft outside repo!
    mode.store(2, std::sync::atomic::Ordering::SeqCst);
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 16, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "title": "Ambiguous POST fallback payload",
                "description": "Separate report tested against abrupt connection reset on POST."
            }
        }
    }));
    let tok_ambig = recv(&pub_srv)["result"]["structuredContent"]["approval_token"]
        .as_str()
        .unwrap()
        .to_owned();
    send(&mut pub_srv, &json!({
        "jsonrpc": "2.0", "id": 17, "method": "tools/call",
        "params": {
            "name": "sheaf_v2_report_issue",
            "arguments": {
                "action": "submit",
                "title": "Ambiguous POST fallback payload",
                "description": "Separate report tested against abrupt connection reset on POST.",
                "approval_token": tok_ambig
            }
        }
    }));
    let ambig = recv(&pub_srv);
    let asc = &ambig["result"]["structuredContent"];
    assert_eq!(asc["status"], json!("ambiguous_network_failure"), "{ambig}");
    let draft_path = PathBuf::from(asc["draft_path"].as_str().unwrap());
    assert!(draft_path.exists());
    assert!(draft_path.starts_with(draft_dir.path()));
    assert!(!draft_path.starts_with(&secret_repo));
    let perm_mode = std::fs::metadata(&draft_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(perm_mode, 0o600);

    // Cleanly stop mock HTTP listener.
    if let Ok(mut s) = std::net::TcpStream::connect(addr) {
        let _ = s.write_all(b"STOP / HTTP/1.1\r\nConnection: close\r\n\r\n");
    }
    let _ = srv_thread.join();
}

#[test]
fn mcp_report_issue_annotations_reflect_publish_and_write_gates() {
    let repo = initialized_repo();

    // 1. Strictly read-only default: readOnlyHint=true, openWorldHint=false, save_draft refused.
    let mut ro = spawn_server(repo.path());
    send(
        &mut ro,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
    );
    let ro_list = recv(&ro);
    let ro_tool = ro_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "sheaf_v2_report_issue")
        .unwrap();
    assert_eq!(ro_tool["annotations"]["readOnlyHint"], json!(true));
    assert_eq!(ro_tool["annotations"]["openWorldHint"], json!(false));

    send(
        &mut ro,
        &json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {
                "name": "sheaf_v2_report_issue",
                "arguments": {
                    "action": "save_draft",
                    "title": "Blocked read-only draft",
                    "description": "Strictly read-only MCP must refuse writing local drafts."
                }
            }
        }),
    );
    assert_eq!(recv(&ro)["result"]["isError"], json!(true));
    drop(ro);

    // 2. SHEAF_MCP_ALLOW_WRITE=1 without publish: readOnlyHint=false, openWorldHint=false.
    let mut rw = spawn_server_with_env(repo.path(), &[("SHEAF_MCP_ALLOW_WRITE", "1")]);
    send(
        &mut rw,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
    );
    let rw_list = recv(&rw);
    let rw_tool = rw_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "sheaf_v2_report_issue")
        .unwrap();
    assert_eq!(rw_tool["annotations"]["readOnlyHint"], json!(false));
    assert_eq!(rw_tool["annotations"]["openWorldHint"], json!(false));
    drop(rw);

    // 3. SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1: readOnlyHint=false, openWorldHint=true.
    let mut pub_srv = spawn_server_with_env(
        repo.path(),
        &[("SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH", "1")],
    );
    send(
        &mut pub_srv,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
    );
    let pub_list = recv(&pub_srv);
    let pub_tool = pub_list["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "sheaf_v2_report_issue")
        .unwrap();
    assert_eq!(pub_tool["annotations"]["readOnlyHint"], json!(false));
    assert_eq!(pub_tool["annotations"]["openWorldHint"], json!(true));
}

#[test]
fn mcp_phase_b_view_from_refresh_commit_chapters_and_log_expand() {
    let repo = tempfile::tempdir().expect("temp dir");
    std::fs::write(repo.path().join("alpha.txt"), "a1\n").unwrap();
    std::fs::write(repo.path().join("beta.txt"), "b1\n").unwrap();
    for args in [
        &["init", "-b", "main"][..],
        &["config", "user.name", "Sheaf Test"][..],
        &["config", "user.email", "sheaf@example.test"][..],
        &["add", "alpha.txt", "beta.txt"][..],
        &["commit", "-m", "initial"][..],
    ] {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(args)
            .output()
            .expect("git setup");
        assert!(out.status.success(), "git {:?} failed", args);
    }
    let init_out = Command::new(sheaf_bin())
        .args(["-C", &repo.path().display().to_string(), "init"])
        .stdin(Stdio::null())
        .output()
        .expect("sheaf init");
    assert!(init_out.status.success());

    let mut daemon_cmd = Command::new(sheafd_bin());
    let daemon = DaemonGuard(
        daemon_cmd
            .args([
                "run",
                "--root",
                &repo.path().display().to_string(),
                "--backend",
                "watcher",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sheafd"),
    );

    let mut rw = spawn_server_with_env(
        repo.path(),
        &[
            ("SHEAF_MCP_ALLOW_WRITE", "1"),
            ("SHEAF_ACTOR", "agent/claude"),
            ("SHEAF_SESSION", "agent/claude-phase-b-test"),
        ],
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        send(
            &mut rw,
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": { "name": "sheaf_v2_status", "arguments": {} } }),
        );
        let resp = recv(&rw);
        if resp["result"]["isError"] == json!(false) {
            break;
        }
        assert!(Instant::now() < deadline, "daemon never ready: {resp}");
        std::thread::sleep(Duration::from_millis(100));
    }

    let call_rw = |srv: &mut Server, id: u64, name: &str, args: Value| -> Value {
        send(
            srv,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": { "name": name, "arguments": args }
            }),
        );
        recv(srv)
    };

    // Record c1 (alpha), c2 (beta), and open chapter ch-open (gamma).
    std::fs::write(repo.path().join("alpha.txt"), "a2\n").unwrap();
    assert_eq!(call_rw(&mut rw, 2, "sheaf_v2_reconcile", json!({}))["result"]["isError"], json!(false));
    assert_eq!(call_rw(&mut rw, 3, "sheaf_v2_chapter", json!({ "label": "c1" }))["result"]["isError"], json!(false));

    std::fs::write(repo.path().join("beta.txt"), "b2\n").unwrap();
    assert_eq!(call_rw(&mut rw, 4, "sheaf_v2_reconcile", json!({}))["result"]["isError"], json!(false));
    assert_eq!(call_rw(&mut rw, 5, "sheaf_v2_chapter", json!({ "label": "c2" }))["result"]["isError"], json!(false));

    std::fs::write(repo.path().join("gamma.txt"), "open\n").unwrap();
    assert_eq!(call_rw(&mut rw, 6, "sheaf_v2_reconcile", json!({}))["result"]["isError"], json!(false));
    assert_eq!(call_rw(&mut rw, 7, "sheaf_v2_chapter", json!({ "label": "ch-open" }))["result"]["isError"], json!(false));

    // 1. sheaf_v2_view spawn with `from: "c1"` captures historical state at c1.
    let spawn_hist = call_rw(
        &mut rw,
        8,
        "sheaf_v2_view",
        json!({ "action": "spawn", "name": "v-hist", "from": "c1" }),
    );
    assert_eq!(spawn_hist["result"]["isError"], json!(false), "{spawn_hist}");
    let hist_root = PathBuf::from(
        spawn_hist["result"]["structuredContent"]["view"]["root"]
            .as_str()
            .expect("v-hist root"),
    );
    assert_eq!(std::fs::read_to_string(hist_root.join("alpha.txt")).unwrap(), "a2\n");
    assert_eq!(std::fs::read_to_string(hist_root.join("beta.txt")).unwrap(), "b1\n");
    assert!(!hist_root.join("gamma.txt").exists());
    assert_eq!(
        call_rw(&mut rw, 9, "sheaf_v2_view", json!({ "action": "drop", "name": "v-hist" }))["result"]["isError"],
        json!(false)
    );

    // 2. sheaf_v2_commit with chapters, mode, all_actors, compact_chapters, dry_run.
    let dry_commit = call_rw(
        &mut rw,
        10,
        "sheaf_v2_commit",
        json!({
            "chapters": ["c1", "c2"],
            "mode": "squash",
            "all_actors": true,
            "dry_run": true,
        }),
    );
    assert_eq!(dry_commit["result"]["isError"], json!(false), "{dry_commit}");
    assert_eq!(dry_commit["result"]["structuredContent"]["dry_run"], json!(true));

    let real_commit = call_rw(
        &mut rw,
        11,
        "sheaf_v2_commit",
        json!({
            "chapters": ["c1", "c2"],
            "mode": "stack",
            "all_actors": true,
            "compact_chapters": true,
            "allow_staged": false,
        }),
    );
    assert_eq!(real_commit["result"]["isError"], json!(false), "{real_commit}");
    let commit_sc = &real_commit["result"]["structuredContent"];
    assert_eq!(commit_sc["committed"], json!(true));
    assert_eq!(commit_sc["commits"].as_array().unwrap().len(), 2);
    assert_eq!(commit_sc["live_worktree_preserved"], json!(true));
    assert_eq!(std::fs::read_to_string(repo.path().join("gamma.txt")).unwrap(), "open\n");

    // 3. sheaf_v2_log with `expand` via read-only server (folds by default, unfolds with expand=true).
    let mut ro = spawn_server(repo.path());
    send(
        &mut ro,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                 "params": { "name": "sheaf_v2_log", "arguments": {} } }),
    );
    let folded_resp = recv(&ro);
    assert_eq!(folded_resp["result"]["isError"], json!(false), "{folded_resp}");
    let folded_sc = &folded_resp["result"]["structuredContent"];
    assert_eq!(folded_sc["expanded"], json!(false));
    let folded_chapters: Vec<&str> = folded_sc["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"] == "chapter")
        .filter_map(|e| e["label"].as_str())
        .collect();
    assert_eq!(folded_chapters, vec!["ch-open"]);

    send(
        &mut ro,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                 "params": { "name": "sheaf_v2_log", "arguments": { "expand": true } } }),
    );
    let expanded_resp = recv(&ro);
    assert_eq!(expanded_resp["result"]["isError"], json!(false), "{expanded_resp}");
    let expanded_sc = &expanded_resp["result"]["structuredContent"];
    assert_eq!(expanded_sc["expanded"], json!(true));
    let expanded_chapters: Vec<&str> = expanded_sc["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["kind"] == "chapter")
        .filter_map(|e| e["label"].as_str())
        .collect();
    assert!(expanded_chapters.contains(&"c1"));
    assert!(expanded_chapters.contains(&"c2"));
    assert!(expanded_chapters.contains(&"ch-open"));
    drop(ro);

    // 4. sheaf_v2_view action `refresh` with dry_run, keep_diverged, reset_paths.
    let spawn_live = call_rw(
        &mut rw,
        12,
        "sheaf_v2_view",
        json!({ "action": "spawn", "name": "v-live" }),
    );
    assert_eq!(spawn_live["result"]["isError"], json!(false), "{spawn_live}");
    let live_root = PathBuf::from(
        spawn_live["result"]["structuredContent"]["view"]["root"]
            .as_str()
            .expect("v-live root"),
    );

    // Advance trunk on alpha.txt and beta.txt; collide only on beta.txt inside v-live.
    std::fs::write(repo.path().join("alpha.txt"), "a3\n").unwrap();
    std::fs::write(repo.path().join("beta.txt"), "b3\n").unwrap();
    assert_eq!(call_rw(&mut rw, 13, "sheaf_v2_reconcile", json!({}))["result"]["isError"], json!(false));
    std::fs::write(live_root.join("beta.txt"), "view-b\n").unwrap();

    let refresh_dry = call_rw(
        &mut rw,
        14,
        "sheaf_v2_view",
        json!({
            "action": "refresh",
            "name": "v-live",
            "keep_diverged": true,
            "dry_run": true,
        }),
    );
    assert_eq!(refresh_dry["result"]["isError"], json!(false), "{refresh_dry}");
    let dry_sc = &refresh_dry["result"]["structuredContent"];
    assert_eq!(dry_sc["action"], json!("refresh"));
    assert_eq!(dry_sc["dry_run"], json!(true));
    assert!(dry_sc["kept_diverged_paths"]
        .as_array()
        .unwrap()
        .contains(&json!("beta.txt")));
    assert_eq!(std::fs::read_to_string(live_root.join("alpha.txt")).unwrap(), "a2\n");

    let refresh_reset = call_rw(
        &mut rw,
        15,
        "sheaf_v2_view",
        json!({
            "action": "refresh",
            "name": "v-live",
            "reset_paths": ["beta.txt"],
        }),
    );
    assert_eq!(refresh_reset["result"]["isError"], json!(false), "{refresh_reset}");
    let reset_sc = &refresh_reset["result"]["structuredContent"];
    assert_eq!(reset_sc["action"], json!("refresh"));
    assert_eq!(reset_sc["reset_paths"], json!(["beta.txt"]));
    assert!(reset_sc["refreshed_paths"]
        .as_array()
        .unwrap()
        .contains(&json!("alpha.txt")));
    assert_eq!(std::fs::read_to_string(live_root.join("alpha.txt")).unwrap(), "a3\n");
    assert_eq!(std::fs::read_to_string(live_root.join("beta.txt")).unwrap(), "b3\n");

    assert_eq!(
        call_rw(&mut rw, 16, "sheaf_v2_view", json!({ "action": "abandon", "name": "v-live" }))["result"]["isError"],
        json!(false)
    );

    drop(rw);
    drop(daemon);
}

