//! Control-protocol client. Mutations and reads go through a real daemon
//! connection over the frozen v2 control socket; the CLI never opens a
//! writable [`sheaf_store::store::Store`] of its own.
//!
//! Read-only commands (`status`, `log`, `diff`, `doctor`, `recover`) fall
//! back to the store's read-only facade **only** on connection-class
//! failures (no socket, refused, deadline). A version-mismatched or
//! malformed responder, and every daemon-side error, fail explicitly —
//! there is no silent fallback of any kind, and no daemon is ever spawned
//! for a read.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};
use sheaf_protocol::{PROTOCOL_VERSION, Request, RpcError, call, socket_path};

use crate::error::CliError;

/// Error codes whose failure means "no usable daemon answered" — the only
/// failures a read-only command may fall back to the offline store reader
/// on. Protocol-level failures are never connection-class.
pub const CONNECTION_CODES: [&str; 3] =
    ["daemon_not_running", "daemon_connection", "daemon_timeout"];

pub fn is_connection_code(code: &str) -> bool {
    CONNECTION_CODES.contains(&code)
}

/// One CLI process's view of the daemon at one root.
pub struct Client {
    root: PathBuf,
    next_id: AtomicU64,
}

impl Client {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            next_id: AtomicU64::new(0),
        }
    }

    /// Send one request and return the daemon's result verbatim.
    ///
    /// Failures are explicit: connection problems, wrong protocol versions,
    /// and daemon errors each carry their own diagnosis and code.
    pub fn call(&self, method: &str, params: Value) -> Result<Value, CliError> {
        let request = Request {
            version: PROTOCOL_VERSION,
            id: self.next_id.fetch_add(1, Ordering::Relaxed) + 1,
            method: method.to_owned(),
            params,
        };
        let response = call(&self.root, &request).map_err(|err| diagnose(&self.root, &err))?;
        if response.version != PROTOCOL_VERSION {
            return Err(CliError::with_data(
                "protocol_version",
                format!(
                    "protocol version mismatch: daemon answered v{} at {}, this CLI speaks v{} only; no v1/v2 fallback is attempted",
                    response.version,
                    socket_path(&self.root).display(),
                    PROTOCOL_VERSION
                ),
                json!({ "socket": socket_path(&self.root).display().to_string() }),
            ));
        }
        if let Some(err) = response.error {
            return Err(CliError::from_rpc(err));
        }
        Ok(response.result.unwrap_or(Value::Null))
    }
}

/// Read-only command path: daemon first; on connection-class failure only,
/// serve from the store's read-only facade ([`crate::offline`]). Never used
/// for mutations; never spawns a daemon.
pub fn call_read_only(root: &Path, method: &str, params: Value) -> Result<Value, CliError> {
    let client = Client::new(root.to_path_buf());
    let offline_params = params.clone();
    match client.call(method, params) {
        Ok(value) => Ok(value),
        Err(err) if is_connection_code(&err.code) => {
            tracing::debug!(method, "daemon unreachable; serving read-only from the store");
            crate::offline::serve(root, method, &offline_params)
        }
        Err(err) => Err(err),
    }
}

impl CliError {
    /// A daemon-side structured error; its code propagates verbatim.
    pub fn from_rpc(err: RpcError) -> Self {
        let mut message = format!("{}: {}", err.code, err.message);
        if let Some(data) = &err.data {
            message.push_str("\n");
            message.push_str(&data.to_string());
        }
        Self {
            code: err.code,
            message,
            data: err.data,
        }
    }
}

/// Classify a transport failure from `sheaf_protocol::call` without guessing:
/// missing socket, refused connection, deadline, protocol-version refusal,
/// malformed response, or other I/O failure.
pub(crate) fn diagnose(root: &Path, err: &std::io::Error) -> CliError {
    let socket = socket_path(root);
    let message = err.to_string();
    let code = match err.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused => {
            "daemon_not_running"
        }
        std::io::ErrorKind::TimedOut => "daemon_timeout",
        std::io::ErrorKind::InvalidData => {
            // The protocol crate refuses wrong-version responses (and
            // malformed frames) with InvalidData errors; neither is a
            // connection problem, and neither may fall back offline.
            if message.contains("protocol version mismatch") {
                "protocol_version"
            } else {
                "malformed_response"
            }
        }
        _ => "daemon_connection",
    };
    let hint = if code == "daemon_not_running" {
        "\nhint: start the daemon with `sheaf daemon start` (or run `sheafd run` yourself)"
    } else {
        ""
    };
    CliError::with_data(
        code,
        format!(
            "cannot reach the sheaf daemon: {err}\nsocket: {}{hint}",
            socket.display()
        ),
        json!({ "socket": socket.display().to_string() }),
    )
}