//! MCP stdio JSON-RPC 2.0 server (design §7).
//!
//! Read tools are always enabled. Mutating tools require
//! `SHEAF_MCP_ALLOW_WRITE=1` in the server's environment; without it the
//! server exposes only the read-only tool set and rejects mutations by
//! construction.
//!
//! When write mode is enabled, the server establishes a session key
//! (`SHEAF_SESSION` or `agent/mcp-<pid>`) and actor (`SHEAF_ACTOR` or
//! `agent/mcp`), registers the session with `sheafd`, and attaches
//! `caller_actor`, `session`, and `enforce_agent_policy: true` to every
//! history-mutating request so `[agents].may_undo_actors` is enforced on the
//! final plan (never bypassed by `force`).
//!
//! stdout carries JSON-RPC messages only. All diagnostics go to stderr via
//! tracing. Notifications never receive a response; malformed input produces
//! an explicit parse error.

use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};
use sheaf_protocol::{PROTOCOL_VERSION, Request, call, socket_path};

/// MCP protocol version this server speaks.
pub const MCP_PROTOCOL_VERSION: &str = "2025-06-18";
/// Largest accepted input line; longer lines are rejected explicitly.
pub const MAX_INPUT_LINE_BYTES: usize = 1 << 20;

#[derive(Clone, Debug)]
struct ServerConfig {
    allow_write: bool,
    actor: String,
    session: String,
}

impl ServerConfig {
    fn from_env() -> Self {
        let allow_write = std::env::var("SHEAF_MCP_ALLOW_WRITE").as_deref() == Ok("1");
        let actor = std::env::var("SHEAF_ACTOR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "agent/mcp".to_owned());
        let session = std::env::var("SHEAF_SESSION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("agent/mcp-{}", std::process::id()));
        ServerConfig {
            allow_write,
            actor,
            session,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArgType {
    String,
    Integer,
    Boolean,
    IntegerArray,
    StringArray,
    RefOrInteger,
}

struct ArgSpec {
    name: &'static str,
    kind: ArgType,
    required: bool,
}

impl ArgSpec {
    fn schema(&self) -> Value {
        match self.kind {
            ArgType::String => json!({ "type": "string" }),
            ArgType::Integer => json!({ "type": "integer", "minimum": 0 }),
            ArgType::Boolean => json!({ "type": "boolean" }),
            ArgType::IntegerArray => json!({
                "type": "array",
                "items": { "type": "integer", "minimum": 0 },
            }),
            ArgType::StringArray => json!({
                "type": "array",
                "items": { "type": "string" },
            }),
            ArgType::RefOrInteger => json!({
                "oneOf": [
                    { "type": "integer", "minimum": 0 },
                    { "type": "string" }
                ]
            }),
        }
    }
}

struct Tool {
    name: &'static str,
    method: &'static str,
    description: &'static str,
    args: Vec<ArgSpec>,
    /// Whether this tool enforces agent actor policy on the final plan.
    enforce_policy: bool,
}

fn read_only_tools() -> Vec<Tool> {
    vec![
        Tool {
            name: "sheaf_v2_status",
            method: "status",
            description: "Read-only sheaf v2 tool: store and daemon status (protocol method `status`).",
            args: vec![],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_log",
            method: "log",
            description: "Read-only sheaf v2 tool: recorded history entries with [ON]/[OFF] state, actors, and diff stats.",
            args: vec![
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "limit", kind: ArgType::Integer, required: false },
                ArgSpec { name: "follow", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_diff",
            method: "diff",
            description: "Read-only sheaf v2 tool: unified diff and projections between two timeline refs or Lsns.",
            args: vec![
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "from", kind: ArgType::RefOrInteger, required: false },
                ArgSpec { name: "to", kind: ArgType::RefOrInteger, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_doctor",
            method: "doctor",
            description: "Read-only sheaf v2 tool: integrity sweep report (protocol method `doctor`).",
            args: vec![],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_recover",
            method: "recover",
            description: "Read-only sheaf v2 tool: export recoverable artifacts, never overwriting worktree files.",
            args: vec![
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "txn", kind: ArgType::Integer, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_grep",
            method: "grep",
            description: "Read-only sheaf v2 tool: time-travel full-text regex/literal search across live, undone, overwritten, and View states.",
            args: vec![
                ArgSpec { name: "pattern", kind: ArgType::String, required: true },
                ArgSpec { name: "fixed_strings", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "ignore_case", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "undone", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "history", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "chapter", kind: ArgType::String, required: false },
                ArgSpec { name: "actor", kind: ArgType::String, required: false },
                ArgSpec { name: "all_views", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "include_conflicts", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "since", kind: ArgType::RefOrInteger, required: false },
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "limit", kind: ArgType::Integer, required: false },
            ],
            enforce_policy: false,
        },
    ]
}

fn write_tools() -> Vec<Tool> {
    vec![
        Tool {
            name: "sheaf_v2_chapter",
            method: "chapter",
            description: "Stamp a named Chapter boundary (optionally scoped and/or pinned).",
            args: vec![
                ArgSpec { name: "label", kind: ArgType::String, required: true },
                ArgSpec { name: "scope", kind: ArgType::String, required: false },
                ArgSpec { name: "pinned", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_undo",
            method: "undo",
            description: "Non-linear undo: turn target Sheets OFF while preserving later edits. Supports dry_run and enforces [agents].may_undo_actors.",
            args: vec![
                ArgSpec { name: "chapter", kind: ArgType::String, required: false },
                ArgSpec { name: "sheets", kind: ArgType::IntegerArray, required: false },
                ArgSpec { name: "op_group", kind: ArgType::Integer, required: false },
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "all_actors", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "force", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: true,
        },
        Tool {
            name: "sheaf_v2_redo",
            method: "redo",
            description: "Non-linear redo: turn target Sheets back ON. Supports dry_run and enforces [agents].may_undo_actors.",
            args: vec![
                ArgSpec { name: "chapter", kind: ArgType::String, required: false },
                ArgSpec { name: "sheets", kind: ArgType::IntegerArray, required: false },
                ArgSpec { name: "op_group", kind: ArgType::Integer, required: false },
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "all_actors", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "force", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: true,
        },
        Tool {
            name: "sheaf_v2_rewind",
            method: "rewind",
            description: "Linear rewind to a historical timeline reference or Lsn. Supports dry_run and enforces [agents].may_undo_actors.",
            args: vec![
                ArgSpec { name: "target", kind: ArgType::RefOrInteger, required: false },
                ArgSpec { name: "lsn", kind: ArgType::Integer, required: false },
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "replace_untracked", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: true,
        },
        Tool {
            name: "sheaf_v2_compact",
            method: "compact",
            description: "Compact (squash) historical Sheets in a range. Supports dry_run and enforces [agents].may_undo_actors.",
            args: vec![
                ArgSpec { name: "range", kind: ArgType::String, required: false },
                ArgSpec { name: "from", kind: ArgType::RefOrInteger, required: false },
                ArgSpec { name: "to", kind: ArgType::RefOrInteger, required: false },
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "merge_chapters", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: true,
        },
        Tool {
            name: "sheaf_v2_gc",
            method: "gc",
            description: "Run retention and garbage collection (or dry_run preview).",
            args: vec![
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "horizon_days", kind: ArgType::Integer, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_branch",
            method: "branch",
            description: "List, create, rename, or delete named branch snapshots.",
            args: vec![
                ArgSpec { name: "action", kind: ArgType::String, required: true },
                ArgSpec { name: "name", kind: ArgType::String, required: false },
                ArgSpec { name: "new_name", kind: ArgType::String, required: false },
                ArgSpec { name: "at", kind: ArgType::RefOrInteger, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_reconcile",
            method: "reconcile",
            description: "Trigger synchronous worktree reconciliation on the daemon.",
            args: vec![],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_view",
            method: "view",
            description: "Manage isolated overlay Views (list, spawn, diff, exec, apply, drop). Supports dry_run and verify hooks on apply.",
            args: vec![
                ArgSpec { name: "action", kind: ArgType::String, required: true },
                ArgSpec { name: "name", kind: ArgType::String, required: false },
                ArgSpec { name: "no_git_worktree", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "path", kind: ArgType::String, required: false },
                ArgSpec { name: "paths", kind: ArgType::StringArray, required: false },
                ArgSpec { name: "command", kind: ArgType::StringArray, required: false },
                ArgSpec { name: "timeout_s", kind: ArgType::Integer, required: false },
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "force", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "verify", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: true,
        },
        Tool {
            name: "sheaf_v2_verify",
            method: "verify",
            description: "Run the configured [verify] command in the live worktree, a named View, or a fresh frozen scratch View.",
            args: vec![
                ArgSpec { name: "command", kind: ArgType::String, required: false },
                ArgSpec { name: "timeout_s", kind: ArgType::Integer, required: false },
                ArgSpec { name: "scratch", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "view", kind: ArgType::String, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_commit",
            method: "commit",
            description: "Record a Sheaf commit frame and invoke `git commit` (supports dry_run).",
            args: vec![
                ArgSpec { name: "range", kind: ArgType::String, required: false },
                ArgSpec { name: "from", kind: ArgType::RefOrInteger, required: false },
                ArgSpec { name: "to", kind: ArgType::RefOrInteger, required: false },
                ArgSpec { name: "git_args", kind: ArgType::StringArray, required: false },
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: false,
        },
        Tool {
            name: "sheaf_v2_purge",
            method: "purge",
            description: "Redact secret bytes across all WAL history, snapshots, blobs, ring, and optionally live files via an atomic generation switch.",
            args: vec![
                ArgSpec { name: "pattern", kind: ArgType::String, required: false },
                ArgSpec { name: "sheet", kind: ArgType::Integer, required: false },
                ArgSpec { name: "regex", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "live", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "dry_run", kind: ArgType::Boolean, required: false },
                ArgSpec { name: "delete_undecodable_quarantine", kind: ArgType::Boolean, required: false },
            ],
            enforce_policy: false,
        },
    ]
}

fn tool_definitions(config: &ServerConfig) -> Vec<Tool> {
    let mut tools = read_only_tools();
    if config.allow_write {
        tools.extend(write_tools());
    }
    tools
}

enum MessageIn {
    Line(String),
    Overflow,
    InvalidUtf8,
    Eof,
}

/// Serve stdin/stdout until EOF or a write failure (client gone).
pub fn run(root: &Path) -> io::Result<()> {
    let config = ServerConfig::from_env();
    let stdin = io::stdin();
    let mut reader = io::BufReader::new(stdin.lock());
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    let next_id = AtomicU64::new(0);
    let mut session_registered = false;
    loop {
        match read_message(&mut reader)? {
            MessageIn::Eof => return Ok(()),
            MessageIn::Overflow => {
                send_error(
                    &mut stdout,
                    &Value::Null,
                    -32700,
                    &format!(
                        "parse error: input line exceeds the {MAX_INPUT_LINE_BYTES}-byte limit"
                    ),
                    None,
                )?;
            }
            MessageIn::InvalidUtf8 => {
                send_error(
                    &mut stdout,
                    &Value::Null,
                    -32700,
                    "parse error: input line is not valid UTF-8",
                    None,
                )?;
            }
            MessageIn::Line(line) => dispatch(
                &mut stdout,
                &line,
                root,
                &config,
                &next_id,
                &mut session_registered,
            )?,
        }
        stdout.flush()?;
    }
}

fn ensure_session_registered(
    root: &Path,
    config: &ServerConfig,
    next_id: &AtomicU64,
    registered: &mut bool,
) {
    if !config.allow_write || *registered {
        return;
    }
    let request = Request {
        version: PROTOCOL_VERSION,
        id: next_id.fetch_add(1, Ordering::Relaxed) + 1,
        method: "register_session".to_owned(),
        params: json!({
            "session": config.session,
            "actor": config.actor,
        }),
    };
    if let Ok(resp) = call(root, &request) {
        if resp.error.is_none() {
            *registered = true;
        }
    }
}

/// Read one newline-delimited message, bounded by [`MAX_INPUT_LINE_BYTES`].
fn read_message(reader: &mut impl Read) -> io::Result<MessageIn> {
    let mut buf: Vec<u8> = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let read = reader.read(&mut byte)?;
        if read == 0 {
            return Ok(if buf.is_empty() {
                MessageIn::Eof
            } else {
                match finish_line(&buf)? {
                    Some(message) => message,
                    None => MessageIn::Eof,
                }
            });
        }
        if byte[0] == b'\n' {
            if let Some(message) = finish_line(&buf)? {
                return Ok(message);
            }
            continue; // blank line: skip silently
        }
        buf.push(byte[0]);
        if buf.len() > MAX_INPUT_LINE_BYTES {
            loop {
                let read = reader.read(&mut byte)?;
                if read == 0 || byte[0] == b'\n' {
                    break;
                }
            }
            return Ok(MessageIn::Overflow);
        }
    }
}

fn finish_line(buf: &[u8]) -> io::Result<Option<MessageIn>> {
    let mut line: &[u8] = buf;
    if line.last() == Some(&b'\r') {
        line = &line[..line.len() - 1];
    }
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    Ok(Some(match std::str::from_utf8(line) {
        Ok(text) => MessageIn::Line(text.to_owned()),
        Err(_) => MessageIn::InvalidUtf8,
    }))
}

fn dispatch(
    stdout: &mut impl Write,
    line: &str,
    root: &Path,
    config: &ServerConfig,
    next_id: &AtomicU64,
    session_registered: &mut bool,
) -> io::Result<()> {
    let message: Value = match serde_json::from_str(line) {
        Ok(value) => value,
        Err(err) => {
            send_error(stdout, &Value::Null, -32700, &format!("parse error: {err}"), None)?;
            return Ok(());
        }
    };
    let object = match message.as_object() {
        Some(object) => object,
        None => {
            send_error(
                stdout,
                &Value::Null,
                -32600,
                "invalid Request: expected a JSON object",
                None,
            )?;
            return Ok(());
        }
    };
    let valid_id = |id: &&Value| id.is_null() || id.is_string() || id.is_number();
    let id = object.get("id").filter(valid_id);
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || (object.contains_key("id") && id.is_none())
    {
        return send_error(
            stdout,
            id.unwrap_or(&Value::Null),
            -32600,
            "invalid Request: expected jsonrpc 2.0 and a string, number, or null id",
            None,
        );
    }
    let method = match object.get("method").and_then(Value::as_str) {
        Some(method) => method,
        None => {
            send_error(
                stdout,
                object.get("id").unwrap_or(&Value::Null),
                -32600,
                "invalid Request: missing `method`",
                None,
            )?;
            return Ok(());
        }
    };
    let Some(id) = object.get("id").cloned() else {
        if !method.starts_with("notifications/") && method != "initialized" {
            tracing::debug!(%method, "unknown_notification_method");
        }
        return Ok(());
    };
    let params = object.get("params").cloned().unwrap_or_else(|| json!({}));
    match method {
        "initialize" => {
            ensure_session_registered(root, config, next_id, session_registered);
            send_result(stdout, &id, &initialize_result(root, config))
        }
        "ping" => send_result(stdout, &id, &json!({})),
        "tools/list" => send_result(stdout, &id, &tools_list_result(config)),
        "tools/call" => tools_call(
            stdout,
            &id,
            &params,
            root,
            config,
            next_id,
            session_registered,
        ),
        _ => send_error(
            stdout,
            &id,
            -32601,
            &format!("method not found: {method}"),
            None,
        ),
    }
}

fn initialize_result(root: &Path, config: &ServerConfig) -> Value {
    let mut sheaf = json!({
        "protocol_version": PROTOCOL_VERSION,
        "tool_set": if config.allow_write { "v2_read_write" } else { "v2_read_only" },
        "allow_write": config.allow_write,
        "root": root.display().to_string(),
    });
    if config.allow_write {
        sheaf["actor"] = json!(config.actor);
        sheaf["session"] = json!(config.session);
    }
    json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "sheaf-mcp", "version": env!("CARGO_PKG_VERSION") },
        "sheaf": sheaf,
    })
}

fn tools_list_result(config: &ServerConfig) -> Value {
    let tools: Vec<Value> = tool_definitions(config)
        .into_iter()
        .map(|tool| {
            let mut properties = serde_json::Map::new();
            let mut required = Vec::new();
            for arg in &tool.args {
                properties.insert(arg.name.to_owned(), arg.schema());
                if arg.required {
                    required.push(json!(arg.name));
                }
            }
            let mut input_schema = json!({
                "type": "object",
                "properties": Value::Object(properties),
                "additionalProperties": false,
            });
            if !required.is_empty() {
                input_schema["required"] = Value::Array(required);
            }
            json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": input_schema,
            })
        })
        .collect();
    json!({ "tools": tools })
}

fn tools_call(
    stdout: &mut impl Write,
    id: &Value,
    params: &Value,
    root: &Path,
    config: &ServerConfig,
    next_id: &AtomicU64,
    session_registered: &mut bool,
) -> io::Result<()> {
    let name = match params.get("name").and_then(Value::as_str) {
        Some(name) => name.to_owned(),
        None => {
            return send_error(
                stdout,
                id,
                -32602,
                "invalid params: tools/call requires a string `name`",
                None,
            );
        }
    };
    let arguments = match params.get("arguments") {
        None => json!({}),
        Some(Value::Object(map)) => Value::Object(map.clone()),
        Some(_) => {
            return send_error(
                stdout,
                id,
                -32602,
                "invalid params: `arguments` must be a JSON object",
                None,
            );
        }
    };
    let definitions = tool_definitions(config);
    let tool = match definitions.iter().find(|tool| tool.name == name) {
        Some(tool) => tool,
        None => {
            let allowed: Vec<&str> = definitions.iter().map(|tool| tool.name).collect();
            let mode_note = if config.allow_write {
                "unknown tool"
            } else {
                "this server is strictly read-only (set SHEAF_MCP_ALLOW_WRITE=1 to enable write tools)"
            };
            return send_error(
                stdout,
                id,
                -32602,
                &format!("unknown tool `{name}`; {mode_note}"),
                Some(json!({ "allowed": allowed })),
            );
        }
    };
    let mut validated = match validate_arguments(tool, &arguments) {
        Ok(validated) => validated,
        Err(message) => return send_error(stdout, id, -32602, &message, None),
    };

    if config.allow_write {
        ensure_session_registered(root, config, next_id, session_registered);
    }
    if tool.enforce_policy {
        if let Some(map) = validated.as_object_mut() {
            map.insert("caller_actor".to_owned(), json!(config.actor));
            map.insert("session".to_owned(), json!(config.session));
            map.insert("enforce_agent_policy".to_owned(), json!(true));
        }
    }

    let request = Request {
        version: PROTOCOL_VERSION,
        id: next_id.fetch_add(1, Ordering::Relaxed) + 1,
        method: tool.method.to_owned(),
        params: validated,
    };
    match call(root, &request) {
        Ok(response) if response.version == PROTOCOL_VERSION => match response.error {
            Some(err) => {
                let mut text = format!("{}: {}", err.code, err.message);
                if let Some(data) = &err.data {
                    text.push('\n');
                    text.push_str(&data.to_string());
                }
                send_tool_error(stdout, id, &text)
            }
            None => {
                let result = response.result.unwrap_or(Value::Null);
                send_tool_result(stdout, id, &result)
            }
        },
        Ok(response) => send_tool_error(
            stdout,
            id,
            &format!(
                "protocol version mismatch: daemon answered v{}, expected v{}; no fallback attempted",
                response.version, PROTOCOL_VERSION
            ),
        ),
        Err(err) => send_tool_error(stdout, id, &connection_diagnosis(root, &err)),
    }
}

fn validate_arguments(tool: &Tool, arguments: &Value) -> Result<Value, String> {
    let object = arguments
        .as_object()
        .ok_or_else(|| "invalid params: `arguments` must be a JSON object".to_owned())?;
    for spec in &tool.args {
        if spec.required && !object.contains_key(spec.name) {
            return Err(format!(
                "invalid params: missing required argument `{}` for tool `{}`",
                spec.name, tool.name
            ));
        }
    }
    let mut validated = serde_json::Map::new();
    for (key, value) in object {
        let spec = tool
            .args
            .iter()
            .find(|a| a.name == key.as_str())
            .ok_or_else(|| {
                format!(
                    "invalid params: unknown argument `{key}` for tool `{}`",
                    tool.name
                )
            })?;
        match spec.kind {
            ArgType::String => match value.as_str() {
                Some(text) => {
                    validated.insert(key.clone(), json!(text));
                }
                None => return Err(format!("invalid params: `{key}` must be a string")),
            },
            ArgType::Integer => match value.as_u64() {
                Some(number) => {
                    validated.insert(key.clone(), json!(number));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be a non-negative integer"
                    ));
                }
            },
            ArgType::Boolean => match value.as_bool() {
                Some(flag) => {
                    validated.insert(key.clone(), json!(flag));
                }
                None => return Err(format!("invalid params: `{key}` must be a boolean")),
            },
            ArgType::IntegerArray => match value.as_array() {
                Some(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let Some(n) = item.as_u64() else {
                            return Err(format!(
                                "invalid params: `{key}` must be an array of non-negative integers"
                            ));
                        };
                        out.push(n);
                    }
                    validated.insert(key.clone(), json!(out));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be an array of non-negative integers"
                    ));
                }
            },
            ArgType::StringArray => match value.as_array() {
                Some(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let Some(s) = item.as_str() else {
                            return Err(format!(
                                "invalid params: `{key}` must be an array of strings"
                            ));
                        };
                        out.push(s.to_owned());
                    }
                    validated.insert(key.clone(), json!(out));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be an array of strings"
                    ));
                }
            },
            ArgType::RefOrInteger => {
                if let Some(number) = value.as_u64() {
                    validated.insert(key.clone(), json!(number));
                } else if let Some(text) = value.as_str() {
                    validated.insert(key.clone(), json!(text));
                } else {
                    return Err(format!(
                        "invalid params: `{key}` must be a non-negative integer or timeline reference string"
                    ));
                }
            }
        }
    }
    Ok(Value::Object(validated))
}

fn send_tool_result(stdout: &mut impl Write, id: &Value, result: &Value) -> io::Result<()> {
    let text =
        serde_json::to_string_pretty(result).unwrap_or_else(|_| result.to_string());
    send_result(
        stdout,
        id,
        &json!({
            "content": [{ "type": "text", "text": text }],
            "isError": false,
            "structuredContent": result,
        }),
    )
}

fn send_tool_error(stdout: &mut impl Write, id: &Value, message: &str) -> io::Result<()> {
    send_result(
        stdout,
        id,
        &json!({
            "content": [{ "type": "text", "text": message }],
            "isError": true,
        }),
    )
}

fn connection_diagnosis(root: &Path, err: &io::Error) -> String {
    let socket = socket_path(root);
    let hint = match err.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => {
            " (daemon not running; start it with `sheaf daemon start`)"
        }
        io::ErrorKind::TimedOut => " (daemon did not answer within the protocol deadline)",
        _ => "",
    };
    format!(
        "cannot reach the sheaf daemon: {err}\nsocket: {}{hint}",
        socket.display()
    )
}

fn send_result(stdout: &mut impl Write, id: &Value, result: &Value) -> io::Result<()> {
    write_message(stdout, &json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

fn send_error(
    stdout: &mut impl Write,
    id: &Value,
    code: i64,
    message: &str,
    data: Option<Value>,
) -> io::Result<()> {
    let mut error = json!({ "code": code, "message": message });
    if let Some(data) = data {
        error["data"] = data;
    }
    write_message(
        stdout,
        &json!({ "jsonrpc": "2.0", "id": id, "error": error }),
    )
}

fn write_message(stdout: &mut impl Write, message: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut *stdout, message)?;
    stdout.write_all(b"\n")?;
    Ok(())
}
