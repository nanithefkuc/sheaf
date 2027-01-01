//! Control-protocol client. Mutations and reads go through a real daemon
//! connection over the frozen v2 control socket; the CLI never opens a
//! writable [`sheaf_store::store::Store`] of its own.
//!
//! Read-only commands (`status`, `log`, `diff`, `doctor`, `recover`) fall
//! back to the store's read-only facade **only** when no daemon is running
//! (`daemon_not_running`: missing socket or refused connection). A live daemon
//! that times out (`daemon_timeout`), drops mid-call (`daemon_connection`),
//! answers with a mismatched version or malformed frame, or returns a
//! daemon-side error fails explicitly — never falsely reporting
//! `"backend": "offline"` while a daemon is alive, and never spawning a daemon
//! for a read.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};
use sheaf_protocol::{
    PROTOCOL_VERSION, Request, RpcError, endpoint_display, probe_endpoint_absent,
};

use crate::error::CliError;

/// Error codes whose failure is transport-level (not a protocol refusal or
/// daemon-side RPC error): used while polling a freshly spawned daemon for
/// readiness.
pub const CONNECTION_CODES: [&str; 3] =
    ["daemon_not_running", "daemon_connection", "daemon_timeout"];

pub fn is_connection_code(code: &str) -> bool {
    CONNECTION_CODES.contains(&code)
}

/// True only when no daemon is listening on the control socket (`ENOENT` or
/// `ECONNREFUSED`). Only this failure may fall back to offline read-only
/// serving or proceed to spawn a new daemon: a live daemon that times out
/// (`daemon_timeout`) or drops mid-RPC (`daemon_connection`) must surface the
/// error instead of falsely reporting `"backend": "offline"`.
pub fn is_daemon_absent_code(code: &str) -> bool {
    code == "daemon_not_running"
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
        let timeout = sheaf_protocol::default_deadline_for_method(method);
        let response = sheaf_protocol::call_with_timeout(&self.root, &request, timeout)
            .map_err(|err| diagnose(&self.root, &err))?;
        if response.version != PROTOCOL_VERSION {
            return Err(CliError::with_data(
                "protocol_version",
                format!(
                    "protocol version mismatch: daemon answered v{} at {}, this CLI speaks v{} only; no v1/v2 fallback is attempted",
                    response.version,
                    endpoint_display(&self.root).display(),
                    PROTOCOL_VERSION
                ),
                endpoint_error_data(&endpoint_display(&self.root)),
            ));
        }
        if let Some(err) = response.error {
            return Err(CliError::from_rpc(err));
        }
        Ok(response.result.unwrap_or(Value::Null))
    }
}

/// Read-only command path: daemon first; when no daemon is listening
/// (`daemon_not_running`, or a mid-shutdown `daemon_connection` after which
/// the socket has no listener), serve from the store's read-only facade
/// ([`crate::offline`]). A live daemon that times out (`daemon_timeout`) or
/// drops a connection while still listening returns an explicit error instead
/// of misreporting `"backend": "offline"`. Never used for mutations; never
/// spawns a daemon.
pub fn call_read_only(root: &Path, method: &str, params: Value) -> Result<Value, CliError> {
    let client = Client::new(root.to_path_buf());
    let offline_params = params.clone();
    match client.call(method, params) {
        Ok(value) => Ok(value),
        Err(err) if is_daemon_absent_code(&err.code) => {
            tracing::debug!(method, "daemon not running; serving read-only from the store");
            crate::offline::serve(root, method, &offline_params)
        }
        Err(err) if err.code == "daemon_connection" && probe_endpoint_absent(root) => {
            tracing::debug!(
                method,
                "daemon shut down during call; serving read-only from the store"
            );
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
    diagnose_endpoint(
        &endpoint_display(root),
        err,
        "hint: start the daemon with `sheaf daemon start` (or run `sheafd run` yourself)",
        "inspect .sheaf/run/sheafd.log",
    )
}

pub(crate) fn diagnose_endpoint(
    endpoint: &Path,
    err: &std::io::Error,
    absent_hint: &str,
    timeout_log_hint: &str,
) -> CliError {
    let message = err.to_string();
    let code = match err.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused => {
            "daemon_not_running"
        }
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => "daemon_timeout",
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
    #[cfg(unix)]
    let (label, target_kind) = ("socket", "socket");
    #[cfg(windows)]
    let (label, target_kind) = ("endpoint", "endpoint");
    let hint = match code {
        "daemon_not_running" if !absent_hint.is_empty() => format!("\n{absent_hint}"),
        "daemon_timeout" => {
            format!(
                "\nhint: a daemon is listening on the control {target_kind} but did not answer before the deadline (daemon busy or stalled); {timeout_log_hint}"
            )
        }
        _ => String::new(),
    };
    CliError::with_data(
        code,
        format!(
            "cannot reach the sheaf daemon: {err}\n{label}: {}{hint}",
            endpoint.display()
        ),
        endpoint_error_data(endpoint),
    )
}

pub(crate) fn client_error_to_cli(
    endpoint: &Path,
    err: sheaf_protocol::ClientError,
    absent_hint: &str,
    timeout_log_hint: &str,
) -> CliError {
    match err {
        sheaf_protocol::ClientError::Rpc(rpc) => CliError::from_rpc(rpc),
        sheaf_protocol::ClientError::Io(io_err) => {
            diagnose_endpoint(endpoint, &io_err, absent_hint, timeout_log_hint)
        }
        sheaf_protocol::ClientError::Codec(serde_err) => CliError::with_data(
            "malformed_response",
            format!(
                "malformed response from {}: {serde_err}",
                endpoint.display()
            ),
            endpoint_error_data(endpoint),
        ),
    }
}

pub(crate) fn endpoint_error_data(endpoint: &Path) -> serde_json::Value {
    #[cfg(unix)]
    {
        json!({ "socket": endpoint.display().to_string() })
    }
    #[cfg(windows)]
    {
        json!({ "endpoint": endpoint.display().to_string() })
    }
}