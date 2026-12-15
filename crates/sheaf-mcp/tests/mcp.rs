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
