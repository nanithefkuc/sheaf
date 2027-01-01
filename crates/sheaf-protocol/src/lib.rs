//! The frozen v2 control protocol between Sheaf front ends and `sheafd`.
//!
//! Bounded newline-delimited JSON over a Unix domain socket at
//! `.sheaf/run/control-v2.sock` (or a user-restricted Windows named pipe
//! advertised at `.sheaf/run/control-v2.endpoint`, design §6.3, §11). Every
//! request carries the protocol version; the daemon checks it on **every**
//! request and answers a mismatch with an explicit [`codes::PROTOCOL_VERSION`]
//! error. There is no v1/v2 fallback: a v1 control plane never sees this
//! socket path, and a v2 peer answering with another version is refused by
//! [`call`], [`PersistentClient`], and [`decode_response_line`].
//!
//! # Framing and Persistent Connections
//!
//! One JSON object per line, newline terminated. Frames are bounded by
//! [`MAX_FRAME_BYTES`]; reads carry the total [`DEADLINE`] frame budget (a
//! slow-drip peer cannot hold the runtime hostage) and writes carry
//! [`DEADLINE`] timeouts. The protocol formally supports persistent
//! multi-request NDJSON connections over UDS / named pipe via
//! [`PersistentClient`] (and the optional Tokio [`AsyncClient`] behind the
//! `tokio` feature), resetting per-call [`DEADLINE`] and validating
//! [`PROTOCOL_VERSION`] and response `id` on every frame while keeping the
//! one-shot [`call`] helper backward-compatible.
//!
//! # Methods
//!
//! Read-only: `status`, `log`, `diff`, `doctor`, `recover`, `grep`, `usage`,
//! `session_summary`.
//! Mutating: `chapter`, `undo`, `redo`, `rewind`, `reconcile`,
//! `reconcile_and_attribute`, `attribution_lease`, `register_session`,
//! `dirty_buffers`, `draft`, `compact`, `gc`, `branch`, `view`, `verify`,
//! `commit`, `purge`, `discard_pending`, `undo_batch`.
//! Streaming / Hub: `subscribe`, `hub_enroll`, `hub_detach`, `hub_status`.
//! Lifecycle: `shutdown`, `up`, `down`.
//! The daemon-side semantics of each method are documented in the `sheafd`
//! crate (`crates/sheafd`).

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;

#[cfg(all(feature = "tokio", unix))]
pub mod async_client;
pub mod dto;
pub mod endpoint;
#[cfg(windows)]
mod pipe_windows;

#[cfg(all(feature = "tokio", unix))]
pub use async_client::AsyncClient;
pub use dto::*;
pub use endpoint::{
    ENDPOINT_FILE, ENDPOINT_SCHEMA, EndpointError, MAX_ENDPOINT_BYTES, MOUNT_DESCRIPTOR_FILE,
    WINDOWS_PIPE_TRANSPORT, WindowsEndpoint, endpoint_display, endpoint_file_path,
    resolve_mount_backing_root,
};

/// The only protocol version this crate speaks.
pub const PROTOCOL_VERSION: u32 = 2;

/// Maximum size of one NDJSON frame (request or response line), in bytes.
/// A frame larger than this is refused, never truncated into a parse.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Read/write deadline applied to fast control requests.
pub const DEADLINE: Duration = Duration::from_secs(10);

/// Extended read/write deadline for heavier control requests (`grep`, `diff`,
/// `view`, `commit`, `compact`, `gc`, `verify`, `reconcile`, `usage`).
pub const LONG_DEADLINE: Duration = Duration::from_secs(60);

/// Returns the effective RPC timeout for a call, honoring optional
/// `SHEAF_RPC_TIMEOUT_SECS` (clamped to `1..=600` seconds) when set.
pub fn configured_deadline(default: Duration) -> Duration {
    std::env::var("SHEAF_RPC_TIMEOUT_SECS")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .map(|secs| Duration::from_secs(secs.clamp(1, 600)))
        .unwrap_or(default)
}

/// Returns the default deadline appropriate for `method`.
pub fn default_deadline_for_method(method: &str) -> Duration {
    let base = match method {
        "grep" | "diff" | "view" | "commit" | "compact" | "gc" | "verify" | "reconcile"
        | "reconcile_batch" | "reconcile_and_attribute" | "usage" | "doctor" | "recover" => {
            LONG_DEADLINE
        }
        _ => DEADLINE,
    };
    configured_deadline(base)
}

/// Structured error codes. Data payloads are method-specific; every error
/// carries a human-readable `message` and a stable `code`.
pub mod codes {
    /// The peer spoke a protocol version other than [`crate::PROTOCOL_VERSION`].
    pub const PROTOCOL_VERSION: &str = "protocol_version";
    /// The method name is not part of the v2 protocol.
    pub const METHOD_NOT_FOUND: &str = "method_not_found";
    /// Params failed schema validation.
    pub const INVALID_PARAMS: &str = "invalid_params";
    /// The root is not an enrolled v2 store.
    pub const NOT_ENROLLED: &str = "not_enrolled";
    /// The root holds a v1 store; v2 refuses it (see `--archive-legacy`).
    pub const LEGACY_STORE: &str = "legacy_store";
    /// Another daemon already holds the store's single-writer lock.
    pub const ALREADY_RUNNING: &str = "already_running";
    /// The control socket path is held by an unknown listener.
    pub const SOCKET_OCCUPIED: &str = "socket_occupied";
    /// Busy holders under the root (FUSE mount refused without `force`).
    pub const BUSY: &str = "busy";
    /// No mount is active for this operation.
    pub const NOT_MOUNTED: &str = "not_mounted";
    /// A mount is already active for this operation.
    pub const ALREADY_MOUNTED: &str = "already_mounted";
    /// A policy refused the transaction; `data` carries the hazards.
    pub const REJECTED: &str = "rejected";
    /// The executor found drift and wrote nothing; `data` carries the paths.
    pub const DRIFT: &str = "drift";
    /// The operation is explicitly unsupported in this phase/backend.
    pub const UNSUPPORTED: &str = "unsupported";
    /// An internal failure (store, WAL, IO) not covered by a specific code.
    pub const INTERNAL: &str = "internal";
    /// A deadline expired.
    pub const TIMEOUT: &str = "timeout";
    /// A filesystem or transport IO failure.
    pub const IO: &str = "io";
    /// The requested path is not retained by the recovery ring.
    pub const NOT_RETAINED: &str = "not_retained";

    /// A commit may have left a durable WAL write without a confirmed
    /// timeline application; mutations are halted under the lock.
    pub const STORE_COMMIT_UNCERTAIN: &str = "store_commit_uncertain";
    /// Actor authorization refused the final transaction plan (§7).
    /// `--force` never bypasses authorization.
    pub const FORBIDDEN: &str = "forbidden";
    /// A historical reference expired through compaction or re-genesis (§3.8.4).
    pub const EXPIRED_REFERENCE: &str = "expired_reference";
}

/// One control request. `version` must equal [`PROTOCOL_VERSION`]; the daemon
/// checks it on every request.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Request {
    pub version: u32,
    pub id: u64,
    pub method: String,
    pub params: serde_json::Value,
}

impl Request {
    /// A request with the current protocol version.
    pub fn new(id: u64, method: impl Into<String>, params: serde_json::Value) -> Self {
        Request {
            version: PROTOCOL_VERSION,
            id,
            method: method.into(),
            params,
        }
    }

    /// Serializes typed `params` into a version-tagged [`Request`].
    pub fn typed<P: Serialize>(id: u64, method: &str, params: &P) -> serde_json::Result<Self> {
        Ok(Self::new(id, method, serde_json::to_value(params)?))
    }
}

/// One control response. Exactly one of `result`/`error` is set.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Response {
    pub version: u32,
    pub id: u64,
    pub result: Option<serde_json::Value>,
    pub error: Option<RpcError>,
}

impl Response {
    /// A successful response at the current protocol version.
    pub fn ok(id: u64, result: serde_json::Value) -> Self {
        Response {
            version: PROTOCOL_VERSION,
            id,
            result: Some(result),
            error: None,
        }
    }

    /// A structured error response at the current protocol version.
    pub fn err(
        id: u64,
        code: impl Into<String>,
        message: impl Into<String>,
        data: Option<serde_json::Value>,
    ) -> Self {
        Response {
            version: PROTOCOL_VERSION,
            id,
            result: None,
            error: Some(RpcError {
                code: code.into(),
                message: message.into(),
                data,
            }),
        }
    }

    /// Consumes this response and decodes its `result` into `T` or returns its [`RpcError`].
    pub fn into_typed<T: DeserializeOwned>(
        self,
    ) -> Result<Result<T, RpcError>, serde_json::Error> {
        if let Some(err) = self.error {
            return Ok(Err(err));
        }
        let value = self.result.unwrap_or(serde_json::Value::Null);
        serde_json::from_value(value).map(Ok)
    }

    /// Borrows this response and decodes its `result` into `T` or clones its [`RpcError`].
    pub fn decode_result<T: DeserializeOwned>(
        &self,
    ) -> Result<Result<T, RpcError>, serde_json::Error> {
        if let Some(ref err) = self.error {
            return Ok(Err(err.clone()));
        }
        match &self.result {
            Some(value) => T::deserialize(value).map(Ok),
            None => T::deserialize(serde_json::Value::Null).map(Ok),
        }
    }
}

/// A structured protocol error; never swallowed, never faked as success.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RpcError {
    pub code: String,
    pub message: String,
    pub data: Option<serde_json::Value>,
}

/// Errors returned by [`PersistentClient`] (and optional [`AsyncClient`]) typed calls.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("control transport I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("control RPC error ({}): {}", .0.code, .0.message)]
    Rpc(RpcError),
    #[error("control JSON codec error: {0}")]
    Codec(#[from] serde_json::Error),
}

impl ClientError {
    /// Returns `true` when the failure is a structured daemon [`RpcError`].
    pub fn is_rpc(&self) -> bool {
        matches!(self, Self::Rpc(_))
    }

    /// Returns the daemon [`RpcError`] when `self` is [`ClientError::Rpc`].
    pub fn rpc_error(&self) -> Option<&RpcError> {
        match self {
            Self::Rpc(err) => Some(err),
            _ => None,
        }
    }

    /// Returns the underlying [`io::Error`] when `self` is [`ClientError::Io`].
    pub fn io_error(&self) -> Option<&io::Error> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

/// Encodes a [`Request`] as one bounded, newline-terminated NDJSON wire frame.
///
/// Refuses frames exceeding [`MAX_FRAME_BYTES`] (including the trailing `\n`).
pub fn encode_request_line(request: &Request) -> io::Result<Vec<u8>> {
    let mut frame = serde_json::to_vec(request)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    if frame.len() + 1 > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
        ));
    }
    frame.push(b'\n');
    Ok(frame)
}

fn validate_frame_line(line: &[u8]) -> io::Result<&[u8]> {
    if line.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
        ));
    }
    let trimmed = if let Some(stripped) = line.strip_suffix(b"\n") {
        stripped
    } else {
        if line.len() + 1 > MAX_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
            ));
        }
        line
    };
    if trimmed.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control frame must not be empty",
        ));
    }
    if trimmed.contains(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control frame must be a single NDJSON line",
        ));
    }
    Ok(trimmed)
}

/// Decodes and version-validates one response line (with or without a trailing `\n`).
///
/// Enforces [`MAX_FRAME_BYTES`], rejects empty/multi-line frames, and refuses
/// responses whose `version` differs from [`PROTOCOL_VERSION`].
pub fn decode_response_line(line: &[u8]) -> io::Result<Response> {
    let trimmed = validate_frame_line(line)?;
    let response: Response = serde_json::from_slice(trimmed).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("malformed control response: {err}"),
        )
    })?;
    if response.version != PROTOCOL_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "protocol version mismatch: daemon answered version {} but this client speaks {}",
                response.version, PROTOCOL_VERSION
            ),
        ));
    }
    Ok(response)
}

#[derive(serde::Deserialize)]
struct VersionProbe {
    version: u32,
}

/// Decodes and version-validates one streaming event line (with or without a trailing `\n`).
///
/// Enforces [`MAX_FRAME_BYTES`], rejects empty/multi-line frames, and refuses
/// stream events whose `version` differs from [`PROTOCOL_VERSION`].
pub fn decode_stream_event_line(line: &[u8]) -> io::Result<StreamEvent> {
    let trimmed = validate_frame_line(line)?;
    let event: StreamEvent = match serde_json::from_slice(trimmed) {
        Ok(event) => event,
        Err(err) => {
            if let Ok(hdr) = serde_json::from_slice::<VersionProbe>(trimmed) {
                if hdr.version != PROTOCOL_VERSION {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "protocol version mismatch: stream event has version {} but this client speaks {}",
                            hdr.version, PROTOCOL_VERSION
                        ),
                    ));
                }
            }
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("malformed stream event: {err}"),
            ));
        }
    };
    if event.version != PROTOCOL_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "protocol version mismatch: stream event has version {} but this client speaks {}",
                event.version, PROTOCOL_VERSION
            ),
        ));
    }
    Ok(event)
}

/// The versioned control socket inside `root`'s `.sheaf/run/`.
pub fn socket_path(root: &Path) -> PathBuf {
    root.join(".sheaf").join("run").join("control-v2.sock")
}

#[cfg(unix)]
fn effective_uid() -> u32 {
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: `geteuid` has no preconditions and cannot fail on POSIX systems.
    unsafe { geteuid() }
}

#[cfg(unix)]
fn hub_socket_path_unix(
    xdg_runtime_dir: Option<&std::ffi::OsStr>,
    temp_dir: &Path,
    uid: u32,
) -> PathBuf {
    let base = match xdg_runtime_dir.map(PathBuf::from) {
        Some(dir) if dir.is_absolute() => dir.join("sheaf"),
        _ => temp_dir.join(format!("sheaf-{uid}")),
    };
    base.join("hub-v2.sock")
}

#[cfg(windows)]
fn hub_socket_path_windows(
    local_app_data: Option<&std::ffi::OsStr>,
    temp_dir: &Path,
) -> PathBuf {
    let base = match local_app_data.map(PathBuf::from) {
        Some(dir) if !dir.as_os_str().is_empty() && dir.is_absolute() => dir.join("sheaf"),
        _ => temp_dir.join("sheaf"),
    };
    base.join("hub-v2.endpoint")
}

/// Returns the per-user v2 hub control socket path (or Windows endpoint file path).
///
/// On Unix, returns `$XDG_RUNTIME_DIR/sheaf/hub-v2.sock` when `XDG_RUNTIME_DIR`
/// is set and absolute, else `<temp_dir>/sheaf-<euid>/hub-v2.sock`, matching
/// `sheafd`'s runtime socket directory convention.
///
/// On Windows, returns `%LOCALAPPDATA%\sheaf\hub-v2.endpoint` when
/// `LOCALAPPDATA` is set and absolute, else `<temp_dir>\sheaf\hub-v2.endpoint`.
pub fn hub_socket_path() -> PathBuf {
    #[cfg(unix)]
    {
        hub_socket_path_unix(
            std::env::var_os("XDG_RUNTIME_DIR").as_deref(),
            &std::env::temp_dir(),
            effective_uid(),
        )
    }
    #[cfg(windows)]
    {
        hub_socket_path_windows(
            std::env::var_os("LOCALAPPDATA").as_deref(),
            &std::env::temp_dir(),
        )
    }
}

#[cfg(unix)]
fn normalize_unix_timeout(err: io::Error) -> io::Error {
    normalize_unix_timeout_for(err, DEADLINE)
}

#[cfg(unix)]
fn normalize_unix_timeout_for(err: io::Error, timeout: Duration) -> io::Error {
    if err.kind() == io::ErrorKind::WouldBlock {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "control request timed out after {}s ({err})",
                timeout.as_secs()
            ),
        )
    } else {
        err
    }
}

#[cfg(unix)]
fn remaining_budget(deadline: Instant) -> io::Result<Duration> {
    let now = Instant::now();
    if now >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "control frame read exceeded the total deadline",
        ));
    }
    Ok(deadline.saturating_duration_since(now))
}

#[cfg(unix)]
struct DeadlineUnixReader<'a>(&'a mut std::os::unix::net::UnixStream, Instant);

#[cfg(unix)]
impl Read for DeadlineUnixReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let rem = remaining_budget(self.1)?;
        // Never pass Duration::ZERO to SO_RCVTIMEO (0 means wait forever on POSIX).
        self.0
            .set_read_timeout(Some(rem.max(Duration::from_millis(1))))?;
        self.0.read(buf).map_err(normalize_unix_timeout)
    }
}

#[cfg(unix)]
struct NonblockingGuard<'a>(&'a mut std::os::unix::net::UnixStream);

#[cfg(unix)]
impl<'a> NonblockingGuard<'a> {
    fn enter(stream: &'a mut std::os::unix::net::UnixStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self(stream))
    }
}

#[cfg(unix)]
impl Drop for NonblockingGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.set_nonblocking(false);
    }
}

#[cfg(unix)]
struct SubscriberUnixReader<'a> {
    stream: &'a mut std::os::unix::net::UnixStream,
    deadline: Option<Instant>,
    zero_timeout: bool,
    configured_infinite: bool,
}

#[cfg(unix)]
impl Read for SubscriberUnixReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.zero_timeout {
            let guard = NonblockingGuard::enter(self.stream)?;
            return guard.0.read(buf);
        }
        if let Some(deadline) = self.deadline {
            let rem = remaining_budget(deadline)?;
            // Never pass Duration::ZERO to SO_RCVTIMEO (0 means wait forever on POSIX).
            self.stream
                .set_read_timeout(Some(rem.max(Duration::from_millis(1))))?;
            return self.stream.read(buf).map_err(normalize_unix_timeout);
        }
        if !self.configured_infinite {
            self.stream.set_read_timeout(None)?;
            self.configured_infinite = true;
        }
        self.stream.read(buf)
    }
}

/// Persistent multi-request control client holding one open UDS / named-pipe connection.
pub struct PersistentClient {
    #[cfg(unix)]
    stream: std::os::unix::net::UnixStream,
    #[cfg(unix)]
    read_buf: Vec<u8>,
    #[cfg(windows)]
    pipe: pipe_windows::PersistentPipe,
    next_id: u64,
    root: PathBuf,
}

impl PersistentClient {
    #[cfg(unix)]
    fn connect_unix_path(socket: &Path, root: PathBuf) -> io::Result<Self> {
        let stream = std::os::unix::net::UnixStream::connect(socket)?;
        stream.set_read_timeout(Some(DEADLINE))?;
        stream.set_write_timeout(Some(DEADLINE))?;
        Ok(Self {
            stream,
            read_buf: Vec::new(),
            next_id: 1,
            root,
        })
    }

    /// Opens a persistent connection to the daemon serving `root`.
    pub fn connect(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        #[cfg(unix)]
        {
            Self::connect_unix_path(&socket_path(&root), root)
        }
        #[cfg(windows)]
        {
            let pipe = pipe_windows::PersistentPipe::connect(&root)?;
            Ok(Self {
                pipe,
                next_id: 1,
                root,
            })
        }
    }

    /// Opens a persistent connection directly to a control socket path (Unix) or
    /// endpoint discovery file (Windows), such as [`hub_socket_path`].
    pub fn connect_path(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        #[cfg(unix)]
        {
            Self::connect_unix_path(path, path.to_path_buf())
        }
        #[cfg(windows)]
        {
            let pipe = pipe_windows::PersistentPipe::connect_path(path)?;
            Ok(Self {
                pipe,
                next_id: 1,
                root: path.to_path_buf(),
            })
        }
    }

    /// Returns the store root (or endpoint path when opened via [`Self::connect_path`])
    /// associated with this connection.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Sends one [`Request`] over the open connection and reads its [`Response`].
    ///
    /// Enforces [`DEADLINE`] per call, [`MAX_FRAME_BYTES`], [`PROTOCOL_VERSION`],
    /// and matching `response.id == request.id`.
    pub fn call_raw(&mut self, request: &Request) -> io::Result<Response> {
        self.call_raw_with_timeout(request, DEADLINE)
    }

    /// Sends one raw [`Request`] over the persistent connection with an explicit
    /// per-call timeout and reads its [`Response`].
    pub fn call_raw_with_timeout(
        &mut self,
        request: &Request,
        timeout: Duration,
    ) -> io::Result<Response> {
        #[cfg(unix)]
        {
            let timeout = timeout.max(Duration::from_millis(1));
            let deadline = Instant::now() + timeout;
            let wire = encode_request_line(request)?;
            let rem = remaining_budget(deadline)?;
            self.stream
                .set_write_timeout(Some(rem.max(Duration::from_millis(1))))?;
            self.stream
                .write_all(&wire)
                .map_err(|err| normalize_unix_timeout_for(err, timeout))?;
            self.stream
                .flush()
                .map_err(|err| normalize_unix_timeout_for(err, timeout))?;

            let mut reader = DeadlineUnixReader(&mut self.stream, deadline);
            let line =
                read_frame_buffered_with_deadline(&mut reader, &mut self.read_buf, deadline)
                    .map_err(|err| normalize_unix_timeout_for(err, timeout))?;
            let response = decode_response_line(&line)?;
            if response.id != request.id {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "response id mismatch: expected {}, got {}",
                        request.id, response.id
                    ),
                ));
            }
            Ok(response)
        }
        #[cfg(windows)]
        {
            self.pipe.call_with_deadline(request, timeout)
        }
    }

    /// Sends a typed request for `method` with `params` and decodes its typed result.
    pub fn call_method<P: Serialize, R: DeserializeOwned>(
        &mut self,
        method: &str,
        params: &P,
    ) -> Result<R, ClientError> {
        let id = self.next_id;
        self.next_id = self.next_id.checked_add(1).unwrap_or(1);
        let request = Request::typed(id, method, params)?;
        let response =
            self.call_raw_with_timeout(&request, default_deadline_for_method(method))?;
        match response.into_typed::<R>()? {
            Ok(result) => Ok(result),
            Err(rpc) => Err(ClientError::Rpc(rpc)),
        }
    }

    /// Calls `status`.
    pub fn status(&mut self, params: &StatusParams) -> Result<StatusCompactResult, ClientError> {
        self.call_method("status", params)
    }

    /// Calls `reconcile`.
    pub fn reconcile(&mut self) -> Result<ReconcileResult, ClientError> {
        self.call_method("reconcile", &EmptyParams {})
    }

    /// Calls `chapter`.
    pub fn chapter(&mut self, params: &ChapterParams) -> Result<ChapterResult, ClientError> {
        self.call_method("chapter", params)
    }

    /// Calls `register_session`.
    pub fn register_session(
        &mut self,
        params: &RegisterSessionParams,
    ) -> Result<RegisterSessionResult, ClientError> {
        self.call_method("register_session", params)
    }

    /// Calls `undo`.
    pub fn undo(&mut self, params: &ToggleParams) -> Result<ToggleResult, ClientError> {
        self.call_method("undo", params)
    }

    /// Calls `redo`.
    pub fn redo(&mut self, params: &ToggleParams) -> Result<ToggleResult, ClientError> {
        self.call_method("redo", params)
    }

    /// Calls `rewind`.
    pub fn rewind(&mut self, params: &RewindParams) -> Result<RewindResult, ClientError> {
        self.call_method("rewind", params)
    }

    /// Calls `view`.
    pub fn view(&mut self, params: &ViewParams) -> Result<ViewActionResult, ClientError> {
        self.call_method("view", params)
    }

    /// Calls `log`.
    pub fn log(&mut self, params: &LogParams) -> Result<LogResult, ClientError> {
        self.call_method("log", params)
    }

    /// Calls `reconcile_and_attribute`.
    pub fn reconcile_and_attribute(
        &mut self,
        params: &ReconcileAndAttributeParams,
    ) -> Result<ReconcileAndAttributeResult, ClientError> {
        self.call_method("reconcile_and_attribute", params)
    }

    /// Calls `attribution_lease`.
    pub fn attribution_lease(
        &mut self,
        params: &AttributionLeaseParams,
    ) -> Result<AttributionLeaseResult, ClientError> {
        self.call_method("attribution_lease", params)
    }

    /// Calls `undo_batch`.
    pub fn undo_batch(
        &mut self,
        params: &UndoBatchParams,
    ) -> Result<UndoBatchResult, ClientError> {
        self.call_method("undo_batch", params)
    }

    /// Calls hub `lsn_snapshot` without waking idle armed stores.
    pub fn lsn_snapshot(
        &mut self,
        params: &LsnSnapshotParams,
    ) -> Result<LsnSnapshotResult, ClientError> {
        self.call_method("lsn_snapshot", params)
    }

    /// Calls hub `reconcile_batch` across enrolled roots.
    pub fn reconcile_batch(
        &mut self,
        params: &ReconcileBatchParams,
    ) -> Result<ReconcileBatchResult, ClientError> {
        self.call_method("reconcile_batch", params)
    }

    /// Sends a `subscribe` request, verifies the initial [`Response`], and
    /// transitions this connection into a streaming [`Subscriber`].
    ///
    /// Returns `Err(ClientError::Rpc(..))` when the server rejects the
    /// subscription with an RPC error payload.
    pub fn subscribe(
        mut self,
        params: &SubscribeParams,
    ) -> Result<(Response, Subscriber), ClientError> {
        let id = self.next_id;
        self.next_id = self.next_id.checked_add(1).unwrap_or(1);
        let request = Request::typed(id, "subscribe", params)?;
        let response = self.call_raw(&request)?;
        if let Some(ref rpc) = response.error {
            return Err(ClientError::Rpc(rpc.clone()));
        }
        #[cfg(unix)]
        let subscriber = Subscriber {
            stream: self.stream,
            read_buf: self.read_buf,
            root: self.root,
            closed: false,
        };
        #[cfg(windows)]
        let subscriber = Subscriber {
            pipe: self.pipe,
            root: self.root,
            closed: false,
        };
        Ok((response, subscriber))
    }
}

/// Streaming NDJSON event reader transitioned from [`PersistentClient::subscribe`].
pub struct Subscriber {
    #[cfg(unix)]
    stream: std::os::unix::net::UnixStream,
    #[cfg(unix)]
    read_buf: Vec<u8>,
    #[cfg(windows)]
    pipe: pipe_windows::PersistentPipe,
    root: PathBuf,
    closed: bool,
}

impl Subscriber {
    /// Returns the root or endpoint path associated with this subscription.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Returns `true` once the subscription stream has reached EOF or closed.
    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Reads the next [`StreamEvent`] frame from the subscription stream.
    ///
    /// - Returns `Ok(Some(event))` for each complete, version-matched frame.
    /// - Returns `Ok(None)` when `timeout` expires (`WouldBlock` / `TimedOut`,
    ///   leaving [`Self::is_closed`] as `false`) or on clean EOF between frames
    ///   (setting [`Self::is_closed`] to `true`).
    /// - Returns `Err(ClientError::Io(..))` on mid-frame truncated EOF, malformed
    ///   or oversized frames, protocol version mismatch, or other transport errors.
    pub fn next_event(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<StreamEvent>, ClientError> {
        if self.closed {
            return Ok(None);
        }

        let frame_res = {
            #[cfg(unix)]
            {
                let (deadline, zero_timeout) = match timeout {
                    Some(d) if d.is_zero() => (None, true),
                    Some(d) => (Instant::now().checked_add(d), false),
                    None => (None, false),
                };
                let mut reader = SubscriberUnixReader {
                    stream: &mut self.stream,
                    deadline,
                    zero_timeout,
                    configured_infinite: false,
                };
                read_frame_buffered_with_opt_deadline(&mut reader, &mut self.read_buf, deadline)
            }
            #[cfg(windows)]
            {
                self.pipe.read_frame_with_timeout(timeout)
            }
        };

        match frame_res {
            Ok(line) => Ok(Some(decode_stream_event_line(&line)?)),
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                Ok(None)
            }
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                self.closed = true;
                let clean_boundary = {
                    #[cfg(unix)]
                    {
                        self.read_buf.is_empty()
                    }
                    #[cfg(windows)]
                    {
                        self.pipe.read_buf_is_empty()
                    }
                };
                if clean_boundary {
                    Ok(None)
                } else {
                    Err(ClientError::Io(err))
                }
            }
            Err(err) => {
                if matches!(
                    err.kind(),
                    io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                ) {
                    self.closed = true;
                }
                Err(ClientError::Io(err))
            }
        }
    }
}

/// Send one request to the daemon at `root` and read the response.
///
/// Applies [`DEADLINE`] to both directions and refuses frames larger than
/// [`MAX_FRAME_BYTES`]. A response whose `version` is not
/// [`PROTOCOL_VERSION`] is an explicit [`io::ErrorKind::InvalidData`] error:
/// there is no mixed v1/v2 fallback. A missing socket (`ENOENT`) means no
/// daemon is running for this root.
#[cfg(unix)]
pub fn call(root: &Path, request: &Request) -> io::Result<Response> {
    call_with_timeout(root, request, DEADLINE)
}

/// Sends one request to the daemon under `root` with an explicit timeout.
#[cfg(unix)]
pub fn call_with_timeout(
    root: &Path,
    request: &Request,
    timeout: Duration,
) -> io::Result<Response> {
    use std::os::unix::net::UnixStream;
    let timeout = timeout.max(Duration::from_millis(1));
    let deadline = Instant::now() + timeout;
    let path = socket_path(root);
    let mut stream = UnixStream::connect(&path)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    let wire = encode_request_line(request)?;
    stream
        .write_all(&wire)
        .map_err(|err| normalize_unix_timeout_for(err, timeout))?;
    stream
        .flush()
        .map_err(|err| normalize_unix_timeout_for(err, timeout))?;
    let mut reader = DeadlineUnixReader(&mut stream, deadline);
    let line = read_frame_with_deadline(&mut reader, deadline)
        .map_err(|err| normalize_unix_timeout_for(err, timeout))?;
    decode_response_line(&line)
}

#[cfg(windows)]
pub fn call(root: &Path, request: &Request) -> io::Result<Response> {
    pipe_windows::call(root, request)
}

/// Sends one request to the daemon under `root` with an explicit timeout.
#[cfg(windows)]
pub fn call_with_timeout(
    root: &Path,
    request: &Request,
    timeout: Duration,
) -> io::Result<Response> {
    pipe_windows::call_with_deadline(root, request, timeout)
}

/// Returns `true` when no daemon control listener appears active at `root`.
///
/// Only `NotFound` / `ConnectionRefused` (or, on Windows, a valid discovery
/// file pointing to a pipe with no listener) returns `true`. Corrupt endpoint
/// files and live listeners return `false`.
pub fn probe_endpoint_absent(root: &Path) -> bool {
    #[cfg(unix)]
    {
        match std::os::unix::net::UnixStream::connect(socket_path(root)) {
            Ok(_) => false,
            Err(err) => matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ),
        }
    }
    #[cfg(windows)]
    {
        pipe_windows::probe_endpoint_absent(root)
    }
}

/// Read one newline-terminated frame from `reader`.
///
/// Returns the frame bytes without the trailing newline. Refuses a frame
/// that exceeds [`MAX_FRAME_BYTES`] before a newline arrives, an unexpected
/// end of stream, and any frame whose read exceeds the total [`DEADLINE`]
/// budget: the budget is enforced across reads, so a slow-drip peer (a few
/// bytes per read, never completing a frame) cannot lock the runtime out
/// even when every individual read stays inside a per-read socket timeout.
/// Socket callers set a per-read timeout so a zero-byte block also ends at
/// the budget; chunked reads (one syscall per buffer, not per byte) keep
/// the syscall count low.
pub fn read_frame(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    read_frame_with_deadline(reader, Instant::now() + DEADLINE)
}

pub(crate) fn read_frame_with_deadline(
    reader: &mut impl Read,
    deadline: Instant,
) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    read_frame_buffered_with_opt_deadline(reader, &mut buf, Some(deadline))
}

#[cfg(unix)]
pub(crate) fn read_frame_buffered_with_deadline(
    reader: &mut impl Read,
    buf: &mut Vec<u8>,
    deadline: Instant,
) -> io::Result<Vec<u8>> {
    read_frame_buffered_with_opt_deadline(reader, buf, Some(deadline))
}

pub(crate) fn read_frame_buffered_with_opt_deadline(
    reader: &mut impl Read,
    buf: &mut Vec<u8>,
    deadline: Option<Instant>,
) -> io::Result<Vec<u8>> {
    let mut chunk = [0u8; 8192];
    // Bytes of `buf` already scanned for a newline.
    let mut scanned = 0usize;
    loop {
        if let Some(rel) = buf[scanned..].iter().position(|&b| b == b'\n') {
            let pos = scanned + rel;
            if pos + 1 > MAX_FRAME_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
                ));
            }
            let frame = buf[..pos].to_vec();
            buf.drain(..=pos);
            if frame.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "control frame must not be empty",
                ));
            }
            return Ok(frame);
        }
        scanned = buf.len();
        if buf.len() >= MAX_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
            ));
        }
        // Total frame budget, enforced across reads (slow-drip lockout).
        if let Some(deadline) = deadline {
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "control frame read exceeded the total deadline",
                ));
            }
        }
        let max_read = (MAX_FRAME_BYTES - buf.len()).min(chunk.len());
        let read = reader.read(&mut chunk[..max_read])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before a complete control frame",
            ));
        }
        buf.extend_from_slice(&chunk[..read]);
    }
}

/// Write one newline-terminated frame of `value`'s JSON to `writer`.
///
/// Refuses to write a frame larger than [`MAX_FRAME_BYTES`] (including `\n`).
pub fn write_frame(writer: &mut impl Write, value: &impl serde::Serialize) -> io::Result<()> {
    let mut frame = serde_json::to_vec(value)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    if frame.len() + 1 > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
        ));
    }
    frame.push(b'\n');
    writer.write_all(&frame)?;
    writer.flush()?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn write_line(writer: &mut impl Write, frame: &[u8]) -> io::Result<()> {
    if frame.len() + 1 > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
        ));
    }
    writer.write_all(frame)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn frame_round_trip() {
        let request = Request::new(7, "status", serde_json::json!({}));
        let mut buffer = Vec::new();
        write_frame(&mut buffer, &request).unwrap();
        let mut cursor = Cursor::new(buffer);
        let frame = read_frame(&mut cursor).unwrap();
        let decoded: Request = serde_json::from_slice(&frame).unwrap();
        assert_eq!(
            serde_json::to_value(&decoded).unwrap(),
            serde_json::to_value(&request).unwrap(),
            "serialized frame must survive the round trip"
        );
    }

    #[test]
    fn oversized_frame_is_refused() {
        let mut reader = Cursor::new(vec![b'x'; MAX_FRAME_BYTES + 1]);
        let err = read_frame(&mut reader).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn truncated_stream_is_refused() {
        let mut reader = Cursor::new(b"{\"version\":2}".to_vec());
        let err = read_frame(&mut reader).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn socket_path_is_versioned() {
        let path = socket_path(Path::new("/repo"));
        assert_eq!(path, Path::new("/repo/.sheaf/run/control-v2.sock"));
    }

    /// Runs a scripted peer on the v2 control socket for a throwaway root:
    /// the peer reads the request frame, then writes `response_frame`
    /// verbatim. Returns the result of one [`call`]. The root is isolated
    /// under the system temp dir and removed on every path.
    #[test]
    fn frame_exact_cap_and_empty_frame_rules() {
        let max_line = vec![b'x'; MAX_FRAME_BYTES - 1];
        let mut wire = Vec::new();
        write_line(&mut wire, &max_line).unwrap();
        assert_eq!(wire.len(), MAX_FRAME_BYTES);
        let mut cursor = Cursor::new(wire);
        assert_eq!(read_frame(&mut cursor).unwrap().len(), MAX_FRAME_BYTES - 1);

        let too_long_line = vec![b'x'; MAX_FRAME_BYTES];
        let mut sink = Vec::new();
        assert_eq!(
            write_line(&mut sink, &too_long_line).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(sink.is_empty());

        let mut too_long_wire = too_long_line;
        too_long_wire.push(b'\n');
        assert_eq!(
            read_frame(&mut Cursor::new(too_long_wire)).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        let mut empty_cursor = Cursor::new(b"\n".to_vec());
        assert_eq!(
            read_frame(&mut empty_cursor).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[cfg(unix)]
    fn call_against_scripted_peer(tag: &str, response_frame: Vec<u8>) -> io::Result<Response> {
        let root = std::env::temp_dir().join(format!(
            "sheaf-protocol-qa-{}-{}",
            std::process::id(),
            tag
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(socket_path(&root).parent().expect("socket parent"))
            .expect("run dir");
        let listener =
            std::os::unix::net::UnixListener::bind(socket_path(&root)).expect("bind socket");
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let _frame = read_frame(&mut stream).expect("read request frame");
            let mut wire = response_frame;
            if !wire.ends_with(b"\n") {
                wire.push(b'\n');
            }
            stream.write_all(&wire).expect("write scripted response");
        });
        let result = call(&root, &Request::new(1, "status", serde_json::json!({})));
        handle.join().expect("scripted peer thread");
        let _ = std::fs::remove_dir_all(&root);
        result
    }

    #[cfg(unix)]
    #[test]
    fn call_refuses_a_foreign_protocol_version() {
        // A responder speaking another protocol version on the v2 socket is
        // refused explicitly: no mixed v1/v2 fallback, ever.
        let foreign = serde_json::json!({
            "version": 1,
            "id": 1,
            "result": {},
            "error": null,
        });
        let err = call_against_scripted_peer(
            "version-refusal",
            serde_json::to_vec(&foreign).unwrap(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("protocol version mismatch"),
            "explicit refusal expected: {err}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn call_refuses_a_malformed_response() {
        let err = call_against_scripted_peer("malformed-response", b"not json\n".to_vec())
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("malformed control response"),
            "explicit refusal expected: {err}"
        );
    }

    #[test]
    fn oversized_write_is_refused() {
        // The write side refuses a frame that would reach the 16MiB cap;
        // nothing is written, never truncated into a partial frame.
        let huge = "x".repeat(MAX_FRAME_BYTES);
        let mut buffer = Vec::new();
        let err = write_frame(&mut buffer, &huge).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(buffer.is_empty(), "refused frame must not be written");
    }

    #[test]
    fn typed_request_and_response_helpers_distinguish_ok_rpc_and_codec() {
        let req = Request::typed(
            5,
            "chapter",
            &ChapterParams {
                pinned: Some(true),
                ..ChapterParams::new("pre-edit")
            },
        )
        .unwrap();
        assert_eq!(req.version, PROTOCOL_VERSION);
        assert_eq!(req.id, 5);
        assert_eq!(req.method, "chapter");
        assert_eq!(
            req.params,
            serde_json::json!({ "label": "pre-edit", "pinned": true })
        );

        let ok_resp = Response::ok(
            5,
            serde_json::json!({
                "root": "/repo",
                "chapter": {
                    "id": 1,
                    "lsn": 9,
                    "label": "pre-edit",
                    "scope": "all",
                    "pinned": true
                }
            }),
        );
        let decoded = ok_resp.decode_result::<ChapterResult>().unwrap().unwrap();
        assert!(matches!(&decoded, ChapterResult::Stamp { chapter, .. } if chapter.label == "pre-edit"));
        assert_eq!(ok_resp.into_typed::<ChapterResult>().unwrap().unwrap(), decoded);

        let err_resp = Response::err(
            5,
            codes::DRIFT,
            "stale plan",
            Some(serde_json::json!({
                "stale_plan": true,
                "drift_side": "destination",
                "expected_plan_token": "tok-a",
                "provided_plan_token": "tok-b"
            })),
        );
        let rpc = err_resp.into_typed::<ChapterResult>().unwrap().unwrap_err();
        assert_eq!(rpc.code, codes::DRIFT);
        let drift: PlanDriftData = serde_json::from_value(rpc.data.unwrap()).unwrap();
        assert!(drift.stale_plan);
        assert_eq!(drift.drift_side.as_deref(), Some("destination"));

        let bad_shape = Response::ok(5, serde_json::json!({ "wrong": 123 }));
        assert!(bad_shape.into_typed::<ChapterResult>().is_err());
    }

    #[test]
    fn codec_line_helpers_validate_bounds_newlines_and_version() {
        let req = Request::new(3, "reconcile", serde_json::json!({}));
        let encoded = encode_request_line(&req).unwrap();
        assert!(encoded.ends_with(b"\n"));
        let parsed: Request = serde_json::from_slice(&encoded[..encoded.len() - 1]).unwrap();
        assert_eq!(parsed, req);

        let huge_req = Request::new(
            3,
            "draft",
            serde_json::Value::String("x".repeat(MAX_FRAME_BYTES)),
        );
        let err = encode_request_line(&huge_req).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let ok_resp = Response::ok(3, serde_json::json!({"ok": true}));
        let mut ok_wire = serde_json::to_vec(&ok_resp).unwrap();
        assert_eq!(decode_response_line(&ok_wire).unwrap(), ok_resp);
        ok_wire.push(b'\n');
        assert_eq!(decode_response_line(&ok_wire).unwrap(), ok_resp);

        assert_eq!(
            decode_response_line(b"").unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            decode_response_line(b"\n").unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );

        let foreign = br#"{"version":1,"id":3,"result":{},"error":null}"#;
        let err = decode_response_line(foreign).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("protocol version mismatch"));

        let huge_resp = vec![b'x'; MAX_FRAME_BYTES];
        assert_eq!(
            decode_response_line(&huge_resp).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[cfg(unix)]
    #[test]
    fn persistent_client_serves_multiple_sequential_requests_on_single_accept() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let sock = socket_path(&root);
        std::fs::create_dir_all(sock.parent().unwrap()).unwrap();
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();

        let accept_count = Arc::new(AtomicUsize::new(0));
        let accept_count_srv = Arc::clone(&accept_count);
        let served_count = Arc::new(AtomicUsize::new(0));
        let served_count_srv = Arc::clone(&served_count);
        let root_str = root.display().to_string();
        let root_srv = root_str.clone();

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept once");
            accept_count_srv.fetch_add(1, Ordering::SeqCst);
            loop {
                let frame = match read_frame(&mut stream) {
                    Ok(frame) => frame,
                    Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(err) => panic!("unexpected server read error: {err}"),
                };
                served_count_srv.fetch_add(1, Ordering::SeqCst);
                let req: Request = serde_json::from_slice(&frame).unwrap();
                let resp = match req.method.as_str() {
                    "status" => Response::ok(
                        req.id,
                        serde_json::json!({
                            "root": root_srv,
                            "compact": true,
                            "enrolled": true,
                            "backend": "watcher",
                            "daemon_running": true,
                            "watching": 5,
                            "last_lsn": 14,
                            "open_conflicts": 0,
                            "dirty_buffers_count": 0,
                            "active_views_count": 0,
                            "commit_uncertain": false,
                            "doctor_checked": false,
                            "integrity": "unchecked",
                        }),
                    ),
                    "register_session" => Response::ok(
                        req.id,
                        serde_json::json!({
                            "root": root_srv,
                            "session": "sess-alpha",
                            "actor": "agent/codex",
                            "actor_id": 4,
                        }),
                    ),
                    "chapter" => Response::ok(
                        req.id,
                        serde_json::json!({
                            "root": root_srv,
                            "chapter": {
                                "id": 2,
                                "lsn": 15,
                                "label": "milestone",
                                "scope": "all",
                                "pinned": true,
                                "external_ref": "task-9",
                                "metadata": { "k": "v" }
                            }
                        }),
                    ),
                    "reconcile" => Response::err(
                        req.id,
                        codes::STORE_COMMIT_UNCERTAIN,
                        "halted",
                        None,
                    ),
                    "log" => Response::ok(req.id, serde_json::json!("not-an-object")),
                    other => Response::err(
                        req.id,
                        codes::METHOD_NOT_FOUND,
                        format!("unknown {other}"),
                        None,
                    ),
                };
                write_frame(&mut stream, &resp).unwrap();
            }
        });

        let mut client = PersistentClient::connect(&root).unwrap();
        assert_eq!(client.root(), root.as_path());

        let status = client
            .status(&StatusParams {
                compact: Some(true),
            })
            .unwrap();
        assert_eq!(status.watching, 5);
        assert_eq!(status.last_lsn, 14);

        let session = client
            .register_session(&RegisterSessionParams::new("sess-alpha", "agent/codex"))
            .unwrap();
        assert_eq!(session.actor_id, 4);

        let ChapterResult::Stamp { chapter, .. } = client
            .chapter(&ChapterParams {
                pinned: Some(true),
                external_ref: Some("task-9".into()),
                ..ChapterParams::new("milestone")
            })
            .unwrap() else { panic!("expected a stamp") };
        assert_eq!(chapter.lsn, 15);
        assert_eq!(chapter.external_ref.as_deref(), Some("task-9"));

        // Structured RPC error becomes ClientError::Rpc.
        let rpc_err = client.reconcile().unwrap_err();
        assert!(rpc_err.is_rpc());
        assert_eq!(
            rpc_err.rpc_error().unwrap().code,
            codes::STORE_COMMIT_UNCERTAIN
        );

        // Payload shape mismatch becomes ClientError::Codec.
        let codec_err = client.log(&LogParams::default()).unwrap_err();
        assert!(matches!(codec_err, ClientError::Codec(_)));

        // Dropping client closes socket cleanly; server observes EOF without error.
        drop(client);
        server.join().unwrap();

        assert_eq!(accept_count.load(Ordering::SeqCst), 1);
        assert_eq!(served_count.load(Ordering::SeqCst), 5);
    }

    #[cfg(unix)]
    #[test]
    fn persistent_client_refuses_version_mismatch_id_mismatch_eof_and_oversized_frame() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let sock = socket_path(&root);
        std::fs::create_dir_all(sock.parent().unwrap()).unwrap();
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();

        let server = std::thread::spawn(move || {
            // Connection 1: foreign version.
            {
                let (mut s, _) = listener.accept().unwrap();
                let _ = read_frame(&mut s).unwrap();
                let bad_ver = serde_json::json!({
                    "version": 1,
                    "id": 1,
                    "result": {},
                    "error": null
                });
                write_frame(&mut s, &bad_ver).unwrap();
            }
            // Connection 2: id mismatch.
            {
                let (mut s, _) = listener.accept().unwrap();
                let _ = read_frame(&mut s).unwrap();
                write_frame(&mut s, &Response::ok(999, serde_json::json!({}))).unwrap();
            }
            // Connection 3: immediate EOF before response.
            {
                let (mut s, _) = listener.accept().unwrap();
                let _ = read_frame(&mut s).unwrap();
                drop(s);
            }
            // Connection 4: oversized frame (> MAX_FRAME_BYTES).
            {
                let (mut s, _) = listener.accept().unwrap();
                let _ = read_frame(&mut s).unwrap();
                let big = vec![b'a'; MAX_FRAME_BYTES + 1];
                let _ = s.write_all(&big);
            }
        });

        let mut c1 = PersistentClient::connect(&root).unwrap();
        let err1 = c1.call_raw(&Request::new(1, "status", serde_json::json!({}))).unwrap_err();
        assert_eq!(err1.kind(), io::ErrorKind::InvalidData);
        assert!(err1.to_string().contains("protocol version mismatch"));

        let mut c2 = PersistentClient::connect(&root).unwrap();
        let err2 = c2.call_raw(&Request::new(2, "status", serde_json::json!({}))).unwrap_err();
        assert_eq!(err2.kind(), io::ErrorKind::InvalidData);
        assert!(err2.to_string().contains("id mismatch"));

        let mut c3 = PersistentClient::connect(&root).unwrap();
        let err3 = c3.call_raw(&Request::new(3, "status", serde_json::json!({}))).unwrap_err();
        assert_eq!(err3.kind(), io::ErrorKind::UnexpectedEof);

        let mut c4 = PersistentClient::connect(&root).unwrap();
        let err4 = c4.call_raw(&Request::new(4, "status", serde_json::json!({}))).unwrap_err();
        assert_eq!(err4.kind(), io::ErrorKind::InvalidData);
        assert!(err4.to_string().contains("exceeds"));

        server.join().unwrap();
    }

    #[test]
    fn hub_socket_path_resolution_matches_runtime_rules() {
        let actual = hub_socket_path();
        #[cfg(unix)]
        {
            assert!(actual.ends_with("hub-v2.sock"));
            let uid = effective_uid();
            assert_eq!(
                hub_socket_path_unix(
                    Some(std::ffi::OsStr::new("/run/user/1000")),
                    Path::new("/tmp"),
                    uid,
                ),
                PathBuf::from("/run/user/1000/sheaf/hub-v2.sock")
            );
            assert_eq!(
                hub_socket_path_unix(
                    Some(std::ffi::OsStr::new("relative/runtime")),
                    Path::new("/tmp"),
                    1042,
                ),
                PathBuf::from("/tmp/sheaf-1042/hub-v2.sock")
            );
            assert_eq!(
                hub_socket_path_unix(Some(std::ffi::OsStr::new("")), Path::new("/tmp"), 1042),
                PathBuf::from("/tmp/sheaf-1042/hub-v2.sock")
            );
            assert_eq!(
                hub_socket_path_unix(None, Path::new("/tmp"), 1042),
                PathBuf::from("/tmp/sheaf-1042/hub-v2.sock")
            );
        }
        #[cfg(windows)]
        {
            assert!(actual.ends_with("hub-v2.endpoint"));
            assert_eq!(
                hub_socket_path_windows(
                    Some(std::ffi::OsStr::new(r"C:\Users\alice\AppData\Local")),
                    Path::new(r"C:\Temp"),
                ),
                PathBuf::from(r"C:\Users\alice\AppData\Local\sheaf\hub-v2.endpoint")
            );
            assert_eq!(
                hub_socket_path_windows(None, Path::new(r"C:\Temp")),
                PathBuf::from(r"C:\Temp\sheaf\hub-v2.endpoint")
            );
        }
    }

    #[test]
    fn decode_stream_event_line_checks_version_and_bounds() {
        let ev = StreamEvent {
            version: PROTOCOL_VERSION,
            event: "sheet_committed".into(),
            root: Some("/repo".into()),
            lsn: Some(7),
            dropped: None,
            data: serde_json::json!({"sheets": [7]}),
        };
        let mut wire = serde_json::to_vec(&ev).unwrap();
        wire.push(b'\n');
        assert_eq!(decode_stream_event_line(&wire).unwrap(), ev);

        let foreign = br#"{"version":1,"event":"sheet_committed"}"#;
        let err = decode_stream_event_line(foreign).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("protocol version mismatch"));

        let foreign_different_schema = br#"{"version":99,"kind":"legacy"}"#;
        let err = decode_stream_event_line(foreign_different_schema).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("protocol version mismatch"));

        let empty_err = decode_stream_event_line(b"\n").unwrap_err();
        assert_eq!(empty_err.kind(), io::ErrorKind::InvalidData);
    }

    #[cfg(unix)]
    #[test]
    fn connect_path_serves_hub_and_phase_b_typed_wrappers() {
        let dir = tempfile::tempdir().unwrap();
        let hub_sock = dir.path().join("sheaf").join("hub-v2.sock");
        std::fs::create_dir_all(hub_sock.parent().unwrap()).unwrap();
        let listener = std::os::unix::net::UnixListener::bind(&hub_sock).unwrap();

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            loop {
                let frame = match read_frame(&mut stream) {
                    Ok(f) => f,
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(e) => panic!("unexpected read error: {e}"),
                };
                let req: Request = serde_json::from_slice(&frame).unwrap();
                let resp = match req.method.as_str() {
                    "hub_status" => Response::ok(req.id, serde_json::json!({"roots": ["/a"]})),
                    "reconcile_and_attribute" => Response::ok(
                        req.id,
                        serde_json::json!({
                            "root": "/a",
                            "attributed_sheets": [10, 11],
                            "attributed_paths": ["src/lib.rs"],
                            "unmatched_paths": [],
                            "deleted_paths": []
                        }),
                    ),
                    "attribution_lease" => Response::ok(
                        req.id,
                        serde_json::json!({
                            "root": "/a",
                            "action": "begin",
                            "lease_id": "lease-7",
                            "active": true,
                            "trusted": true,
                            "actor": "agent/codex",
                            "effective_actor": "agent/codex",
                            "attributed_sheets": [],
                            "ambiguous_paths": []
                        }),
                    ),
                    "undo_batch" => Response::ok(
                        req.id,
                        serde_json::json!({
                            "dry_run": false,
                            "results": [{"root": "/a", "txn": 3}]
                        }),
                    ),
                    other => Response::err(req.id, codes::METHOD_NOT_FOUND, other, None),
                };
                write_frame(&mut stream, &resp).unwrap();
            }
        });

        let mut client = PersistentClient::connect_path(&hub_sock).unwrap();
        assert_eq!(client.root(), hub_sock.as_path());

        let hub_st: serde_json::Value = client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        assert_eq!(hub_st["roots"], serde_json::json!(["/a"]));

        let rec_attr = client
            .reconcile_and_attribute(&ReconcileAndAttributeParams::new(
                "agent/codex",
                vec![ExpectedWrite::new("src/lib.rs", "00ff")],
            ))
            .unwrap();
        assert_eq!(rec_attr.attributed_sheets, vec![10, 11]);

        let lease = client
            .attribution_lease(&AttributionLeaseParams {
                actor: Some("agent/codex".into()),
                ..AttributionLeaseParams::new("begin")
            })
            .unwrap();
        assert!(lease.active);
        assert!(lease.trusted);
        assert_eq!(lease.lease_id.as_deref(), Some("lease-7"));

        let batch = client
            .undo_batch(&UndoBatchParams::new(vec![UndoBatchOperation::new("/a")]))
            .unwrap();
        assert!(!batch.dry_run);
        assert_eq!(batch.results.len(), 1);

        drop(client);
        server.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn subscriber_streams_events_handles_lagged_timeout_zero_and_eof() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("hub-v2.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();

        let (tx_ready, rx_ready) = std::sync::mpsc::channel::<()>();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let frame = read_frame(&mut stream).unwrap();
            let req: Request = serde_json::from_slice(&frame).unwrap();
            assert_eq!(req.method, "subscribe");

            // Send initial Response + pipelined first event + lagged event in one write.
            let resp = Response::ok(req.id, serde_json::json!({"subscribed": true}));
            let ev1 = StreamEvent {
                version: PROTOCOL_VERSION,
                event: "sheet_committed".into(),
                root: Some("/repo-a".into()),
                lsn: Some(42),
                dropped: None,
                data: serde_json::json!({"sheets": [42]}),
            };
            let ev_lag = StreamEvent {
                version: PROTOCOL_VERSION,
                event: "lagged".into(),
                root: None,
                lsn: None,
                dropped: Some(5),
                data: serde_json::Value::Null,
            };
            let mut combined = Vec::new();
            combined.extend_from_slice(&serde_json::to_vec(&resp).unwrap());
            combined.push(b'\n');
            combined.extend_from_slice(&serde_json::to_vec(&ev1).unwrap());
            combined.push(b'\n');
            combined.extend_from_slice(&serde_json::to_vec(&ev_lag).unwrap());
            combined.push(b'\n');
            stream.write_all(&combined).unwrap();
            stream.flush().unwrap();

            // Wait until client has observed timeouts, then send partial -> complete event, then EOF.
            rx_ready.recv().unwrap();
            stream.write_all(br#"{"version":2,"event":"reconciled""#).unwrap();
            stream.flush().unwrap();
            std::thread::sleep(Duration::from_millis(60));
            stream.write_all(br#","root":"/repo-a","lsn":43}"#).unwrap();
            stream.write_all(b"\n").unwrap();
            stream.flush().unwrap();
            drop(stream);
        });

        let client = PersistentClient::connect_path(&sock).unwrap();
        let (resp, mut sub) = client
            .subscribe(&SubscribeParams {
                roots: Some(vec!["/repo-a".into()]),
                events: None,
                since_lsn: Some(40),
            })
            .unwrap();
        assert_eq!(resp.result.unwrap()["subscribed"], serde_json::json!(true));
        assert!(!sub.is_closed());

        // Pipelined event 1 and lagged event 2 are preserved from PersistentClient's read_buf.
        let first = sub.next_event(Some(Duration::ZERO)).unwrap().unwrap();
        assert_eq!(first.event, "sheet_committed");
        assert_eq!(first.lsn, Some(42));

        let second = sub.next_event(Some(Duration::ZERO)).unwrap().unwrap();
        assert_eq!(second.event, "lagged");
        assert_eq!(second.dropped, Some(5));

        // Zero timeout and short timeout when idle return Ok(None) without closing.
        assert_eq!(sub.next_event(Some(Duration::ZERO)).unwrap(), None);
        assert!(!sub.is_closed());
        assert_eq!(
            sub.next_event(Some(Duration::from_millis(25))).unwrap(),
            None
        );
        assert!(!sub.is_closed());

        // Trigger partial write + timeout + completion, then clean EOF.
        tx_ready.send(()).unwrap();
        assert_eq!(
            sub.next_event(Some(Duration::from_millis(25))).unwrap(),
            None
        );
        assert!(!sub.is_closed());

        let third = sub.next_event(Some(Duration::from_secs(2))).unwrap().unwrap();
        assert_eq!(third.event, "reconciled");
        assert_eq!(third.lsn, Some(43));

        // Clean EOF returns Ok(None) and sets is_closed().
        assert_eq!(sub.next_event(None).unwrap(), None);
        assert!(sub.is_closed());
        // Subsequent polls remain Ok(None).
        assert_eq!(sub.next_event(None).unwrap(), None);

        server.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn subscriber_rejects_rpc_error_version_mismatch_and_truncated_eof() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("hub-v2.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();

        let server = std::thread::spawn(move || {
            // Connection 1: subscribe RPC error.
            {
                let (mut s, _) = listener.accept().unwrap();
                let frame = read_frame(&mut s).unwrap();
                let req: Request = serde_json::from_slice(&frame).unwrap();
                write_frame(
                    &mut s,
                    &Response::err(req.id, codes::INVALID_PARAMS, "bad filter", None),
                )
                .unwrap();
            }
            // Connection 2: ok response, then bad version event.
            {
                let (mut s, _) = listener.accept().unwrap();
                let frame = read_frame(&mut s).unwrap();
                let req: Request = serde_json::from_slice(&frame).unwrap();
                write_frame(&mut s, &Response::ok(req.id, serde_json::json!({}))).unwrap();
                s.write_all(br#"{"version":1,"event":"bad"}"#).unwrap();
                s.write_all(b"\n").unwrap();
                s.flush().unwrap();
            }
            // Connection 3: ok response, then truncated mid-frame EOF.
            {
                let (mut s, _) = listener.accept().unwrap();
                let frame = read_frame(&mut s).unwrap();
                let req: Request = serde_json::from_slice(&frame).unwrap();
                write_frame(&mut s, &Response::ok(req.id, serde_json::json!({}))).unwrap();
                s.write_all(br#"{"version":2,"event":"trunc"#).unwrap();
                s.flush().unwrap();
                drop(s);
            }
        });

        let c1 = PersistentClient::connect_path(&sock).unwrap();
        let err1 = c1.subscribe(&SubscribeParams::default()).err().unwrap();
        assert!(matches!(err1, ClientError::Rpc(ref r) if r.code == codes::INVALID_PARAMS));

        let c2 = PersistentClient::connect_path(&sock).unwrap();
        let (_resp2, mut sub2) = c2.subscribe(&SubscribeParams::default()).unwrap();
        let err2 = sub2.next_event(Some(Duration::from_secs(1))).unwrap_err();
        assert!(matches!(
            err2,
            ClientError::Io(ref e)
                if e.kind() == io::ErrorKind::InvalidData
                    && e.to_string().contains("protocol version mismatch")
        ));

        let c3 = PersistentClient::connect_path(&sock).unwrap();
        let (_resp3, mut sub3) = c3.subscribe(&SubscribeParams::default()).unwrap();
        let err3 = sub3.next_event(Some(Duration::from_secs(1))).unwrap_err();
        assert!(matches!(
            err3,
            ClientError::Io(ref e) if e.kind() == io::ErrorKind::UnexpectedEof
        ));
        assert!(sub3.is_closed());

        server.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn persistent_client_call_raw_with_timeout_reports_actual_budget() {
        use std::os::unix::net::UnixListener;
        let dir = tempfile::TempDir::new().unwrap();
        let sock = dir.path().join("slow.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let server = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let _ = read_frame(&mut s).unwrap();
            std::thread::sleep(Duration::from_millis(250));
        });

        let mut client = PersistentClient::connect_path(&sock).unwrap();
        let req = Request {
            version: PROTOCOL_VERSION,
            id: 1,
            method: "status".to_owned(),
            params: serde_json::json!({}),
        };
        let err = client
            .call_raw_with_timeout(&req, Duration::from_millis(40))
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        server.join().unwrap();
    }

    #[test]
    fn parse_proc_status_seccomp_and_launch_policy() {
        let s0 = parse_proc_status_seccomp("Name:\tsheaf\nNoNewPrivs:\t0\nSeccomp:\t0\nSeccomp_filters:\t0\n");
        assert_eq!(
            s0,
            SeccompStatus {
                mode: 0,
                no_new_privs: false,
                filters: Some(0),
            }
        );
        assert_eq!(evaluate_seccomp_daemon_launch(Some(s0), false, false), SeccompLaunchPolicy::Allow);
        assert_eq!(evaluate_seccomp_daemon_launch(None, false, false), SeccompLaunchPolicy::Allow);

        let s1 = parse_proc_status_seccomp("Seccomp:\t1\nNoNewPrivs:\t1\n");
        assert_eq!(
            s1,
            SeccompStatus {
                mode: 1,
                no_new_privs: true,
                filters: None,
            }
        );
        assert_eq!(evaluate_seccomp_daemon_launch(Some(s1), false, false), SeccompLaunchPolicy::Allow);

        let s2_nnp = parse_proc_status_seccomp("Name:\tsandbox\nNoNewPrivs:\t1\nSeccomp:\t2\nSeccomp_filters:\t3\n");
        assert_eq!(
            s2_nnp,
            SeccompStatus {
                mode: 2,
                no_new_privs: true,
                filters: Some(3),
            }
        );
        match evaluate_seccomp_daemon_launch(Some(s2_nnp), false, false) {
            SeccompLaunchPolicy::Refuse(msg) => {
                assert!(msg.contains("--force") && msg.contains("SHEAF_ALLOW_SECCOMP_DAEMON=1"), "{msg}");
            }
            other => panic!("expected Refuse, got {other:?}"),
        }
        assert!(matches!(
            evaluate_seccomp_daemon_launch(Some(s2_nnp), true, false),
            SeccompLaunchPolicy::Warn(_)
        ));
        assert!(matches!(
            evaluate_seccomp_daemon_launch(Some(s2_nnp), false, true),
            SeccompLaunchPolicy::Warn(_)
        ));

        let s2_priv = parse_proc_status_seccomp("NoNewPrivs:\t0\nSeccomp:\t2\n");
        assert!(matches!(
            evaluate_seccomp_daemon_launch(Some(s2_priv), false, false),
            SeccompLaunchPolicy::Warn(_)
        ));
    }
}

/// Linux seccomp state parsed from `/proc/self/status`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeccompStatus {
    pub mode: u8,
    pub no_new_privs: bool,
    pub filters: Option<u32>,
}

/// Policy outcome when deciding whether to launch a detached daemon under seccomp.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SeccompLaunchPolicy {
    Allow,
    Warn(String),
    Refuse(String),
}

/// Parses `Seccomp:`, `NoNewPrivs:`, and `Seccomp_filters:` fields from `/proc/self/status`.
pub fn parse_proc_status_seccomp(content: &str) -> SeccompStatus {
    let mut status = SeccompStatus {
        mode: 0,
        no_new_privs: false,
        filters: None,
    };
    for line in content.lines() {
        let Some((key, val)) = line.split_once(':') else {
            continue;
        };
        let val = val.trim();
        match key.trim() {
            "Seccomp" => {
                if let Ok(mode) = val.parse::<u8>() {
                    status.mode = mode;
                }
            }
            "NoNewPrivs" => {
                status.no_new_privs = val == "1";
            }
            "Seccomp_filters" => {
                if let Ok(n) = val.parse::<u32>() {
                    status.filters = Some(n);
                }
            }
            _ => {}
        }
    }
    status
}

/// Returns the current process's seccomp status on Linux, or `None` on other platforms.
pub fn current_seccomp_status() -> Option<SeccompStatus> {
    #[cfg(target_os = "linux")]
    {
        let raw = std::fs::read_to_string("/proc/self/status").ok()?;
        Some(parse_proc_status_seccomp(&raw))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Evaluates whether starting a detached `sheafd` / hub daemon is safe under `status`.
pub fn evaluate_seccomp_daemon_launch(
    status: Option<SeccompStatus>,
    force: bool,
    env_allow: bool,
) -> SeccompLaunchPolicy {
    let Some(s) = status else {
        return SeccompLaunchPolicy::Allow;
    };
    if s.mode != 2 {
        return SeccompLaunchPolicy::Allow;
    }
    let filters_note = s
        .filters
        .map(|n| format!(", Seccomp_filters: {n}"))
        .unwrap_or_default();
    if s.no_new_privs && !force && !env_allow {
        return SeccompLaunchPolicy::Refuse(format!(
            "refusing to launch detached sheafd inside a Linux seccomp sandbox (Seccomp: 2, NoNewPrivs: 1{filters_note}): detached daemon processes may fail to watch, mount, or survive sandbox teardown. Re-run with `--force` or set `SHEAF_ALLOW_SECCOMP_DAEMON=1` to proceed anyway."
        ));
    }
    SeccompLaunchPolicy::Warn(format!(
        "starting sheafd under Linux seccomp filter mode (Seccomp: 2, NoNewPrivs: {}{filters_note}); watching/mounting/detaching may be restricted by the host sandbox",
        u8::from(s.no_new_privs)
    ))
}