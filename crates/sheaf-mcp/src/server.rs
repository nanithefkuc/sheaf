//! MCP stdio JSON-RPC 2.0 server. Strictly read-only: the tool set is the
//! five v2 read methods (`status`, `log`, `diff`, `doctor`, `recover`), and
//! the protocol method is fixed by the tool name — arguments can never
//! select or inject a method.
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

/// One read-only tool: a fixed name, the protocol method it maps to, and the
/// exact argument schema. `additionalProperties: false` plus server-side
/// validation reject anything else, including injected `method` fields.
struct Tool {
    name: &'static str,
    method: &'static str,
    description: &'static str,
    properties: Vec<(&'static str, Value)>,
}

fn tool_definitions() -> Vec<Tool> {
    vec![
        Tool {
            name: "sheaf_v2_status",
            method: "status",
            description: "Read-only sheaf v2 tool: store and daemon status (protocol method `status`).",
            properties: vec![],
        },
        Tool {
            name: "sheaf_v2_log",
            method: "log",
            description: "Read-only sheaf v2 tool: recorded history entries (protocol method `log`).",
            properties: vec![
                ("path", json!({ "type": "string" })),
                ("limit", json!({ "type": "integer", "minimum": 0 })),
            ],
        },
        Tool {
            name: "sheaf_v2_diff",
            method: "diff",
            description: "Read-only sheaf v2 tool: delta between Lsn references or a reference and the live state (protocol method `diff`).",
            properties: vec![
                ("path", json!({ "type": "string" })),
                ("from", json!({ "type": "integer", "minimum": 0 })),
                ("to", json!({ "type": "integer", "minimum": 0 })),
            ],
        },
        Tool {
            name: "sheaf_v2_doctor",
            method: "doctor",
            description: "Read-only sheaf v2 tool: integrity sweep report (protocol method `doctor`).",
            properties: vec![],
        },
        Tool {
            name: "sheaf_v2_recover",
            method: "recover",
            description: "Read-only sheaf v2 tool: export recoverable artifacts, never overwriting worktree files (protocol method `recover`).",
            properties: vec![
                ("path", json!({ "type": "string" })),
                ("txn", json!({ "type": "integer", "minimum": 0 })),
            ],
        },
    ]
}

enum MessageIn {
    Line(String),
    Overflow,
    InvalidUtf8,
    Eof,
}

/// Serve stdin/stdout until EOF or a write failure (client gone).
pub fn run(root: &Path) -> io::Result<()> {
    let stdin = io::stdin();
    let mut reader = io::BufReader::new(stdin.lock());
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    let next_id = AtomicU64::new(0);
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
            MessageIn::Line(line) => dispatch(&mut stdout, &line, root, &next_id)?,
        }
        stdout.flush()?;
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
            // Drain the rest of the oversized line so framing stays aligned.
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
    next_id: &AtomicU64,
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
    // A message without an `id` member is a notification: it never receives a
    // response, valid or not.
    let Some(id) = object.get("id").cloned() else {
        if !method.starts_with("notifications/") && method != "initialized" {
            tracing::debug!(%method, "unknown_notification_method");
        }
        return Ok(());
    };
    let params = object.get("params").cloned().unwrap_or_else(|| json!({}));
    match method {
        "initialize" => send_result(stdout, &id, &initialize_result(root)),
        "ping" => send_result(stdout, &id, &json!({})),
        "tools/list" => send_result(stdout, &id, &tools_list_result()),
        "tools/call" => tools_call(stdout, &id, &params, root, next_id),
        _ => send_error(
            stdout,
            &id,
            -32601,
            &format!("method not found: {method}"),
            None,
        ),
    }
}

fn initialize_result(root: &Path) -> Value {
    json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "sheaf-mcp", "version": env!("CARGO_PKG_VERSION") },
        "sheaf": {
            "protocol_version": PROTOCOL_VERSION,
            "tool_set": "v2_read_only",
            "root": root.display().to_string(),
        },
    })
}

fn tools_list_result() -> Value {
    let tools: Vec<Value> = tool_definitions()
        .into_iter()
        .map(|tool| {
            let mut properties = serde_json::Map::new();
            for (name, schema) in &tool.properties {
                properties.insert((*name).to_owned(), schema.clone());
            }
            json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": {
                    "type": "object",
                    "properties": Value::Object(properties),
                    "additionalProperties": false,
                },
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
    next_id: &AtomicU64,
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
    let definitions = tool_definitions();
    let tool = match definitions.iter().find(|tool| tool.name == name) {
        Some(tool) => tool,
        None => {
            let allowed: Vec<&str> = definitions.iter().map(|tool| tool.name).collect();
            return send_error(
                stdout,
                id,
                -32602,
                &format!("unknown tool `{name}`; this server is strictly read-only"),
                Some(json!({ "allowed": allowed })),
            );
        }
    };
    let validated = match validate_arguments(tool, &arguments) {
        Ok(validated) => validated,
        Err(message) => return send_error(stdout, id, -32602, &message, None),
    };
    // The protocol method comes from the tool name only; validated arguments
    // are data for that fixed method. Mutation is unreachable by construction.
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
    let mut validated = serde_json::Map::new();
    for (key, value) in object {
        let schema = tool
            .properties
            .iter()
            .find(|(name, _)| *name == key.as_str())
            .map(|(_, schema)| schema)
            .ok_or_else(|| {
                format!(
                    "invalid params: unknown argument `{key}` for tool `{}`; this server accepts only the declared read-only arguments",
                    tool.name
                )
            })?;
        match schema.get("type").and_then(Value::as_str).unwrap_or("string") {
            "string" => match value.as_str() {
                Some(text) => {
                    validated.insert(key.clone(), json!(text));
                }
                None => return Err(format!("invalid params: `{key}` must be a string")),
            },
            "integer" => match value.as_u64() {
                Some(number) => {
                    validated.insert(key.clone(), json!(number));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be a non-negative integer"
                    ))
                }
            },
            other => {
                return Err(format!(
                    "internal error: unsupported argument schema type `{other}`"
                ));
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