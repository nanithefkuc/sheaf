//! The frozen v2 control protocol between Sheaf front ends and `sheafd`.
//!
//! Bounded newline-delimited JSON over a Unix domain socket at
//! `.sheaf/run/control-v2.sock` (design §6.3, §11). Every request carries the
//! protocol version; the daemon checks it on **every** request and answers a
//! mismatch with an explicit [`codes::PROTOCOL_VERSION`] error. There is no
//! v1/v2 fallback: a v1 control plane never sees this socket path, and a v2
//! peer answering with another version is refused by [`call`].
//!
//! # Framing
//!
//! One JSON object per line, newline terminated. Frames are bounded by
//! [`MAX_FRAME_BYTES`]; reads carry the total [`DEADLINE`] frame budget (a
//! slow-drip peer cannot hold the runtime hostage) and writes carry
//! [`DEADLINE`] timeouts. One request/response per connection is the norm
//! connection per call); the daemon may answer several requests per
//! connection, but clients must not rely on it.
//!
//! # Methods
//!
//! Read-only: `status`, `log`, `diff`, `doctor`, `recover`.
//! Mutating: `chapter`, `undo`, `redo`, `rewind`, `reconcile`.
//! Lifecycle: `shutdown`, `up`, `down`.
//! The daemon-side semantics of each method are documented in the `sheafd`
//! crate (`crates/sheafd`).

use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub mod endpoint;
#[cfg(windows)]
mod pipe_windows;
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

/// Read/write deadline applied to every control connection.
pub const DEADLINE: Duration = Duration::from_secs(10);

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
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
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
}

/// One control response. Exactly one of `result`/`error` is set.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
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
}

/// A structured protocol error; never swallowed, never faked as success.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RpcError {
    pub code: String,
    pub message: String,
    pub data: Option<serde_json::Value>,
}

/// The versioned control socket inside `root`'s `.sheaf/run/`.
pub fn socket_path(root: &Path) -> PathBuf {
    root.join(".sheaf").join("run").join("control-v2.sock")
}

/// Send one request to the daemon at `root` and read the response.
///
/// Applies [`DEADLINE`] to both directions and refuses frames larger than
/// [`MAX_FRAME_BYTES`]. A response whose `version` is not
/// [`PROTOCOL_VERSION`] is an explicit [`io::ErrorKind::InvalidData`] error:
/// there is no mixed v1/v2 fallback. A missing socket (`ENOENT`) means no
/// daemon is running for this root.
/// Send one request to the daemon at `root` and read the response.
///
/// Applies [`DEADLINE`] to both directions and refuses frames larger than
/// [`MAX_FRAME_BYTES`]. A response whose `version` is not
/// [`PROTOCOL_VERSION`] is an explicit [`io::ErrorKind::InvalidData`] error:
/// there is no mixed v1/v2 fallback. A missing socket (`ENOENT`) means no
/// daemon is running for this root.
#[cfg(unix)]
pub fn call(root: &Path, request: &Request) -> io::Result<Response> {
    use std::os::unix::net::UnixStream;
    let path = socket_path(root);
    let mut stream = UnixStream::connect(&path)?;
    stream.set_read_timeout(Some(DEADLINE))?;
    stream.set_write_timeout(Some(DEADLINE))?;
    let frame = serde_json::to_vec(request)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let normalize_timeout = |err: io::Error| {
        if err.kind() == io::ErrorKind::WouldBlock {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "control request timed out after {}s ({err})",
                    DEADLINE.as_secs()
                ),
            )
        } else {
            err
        }
    };
    write_line(&mut stream, &frame).map_err(normalize_timeout)?;
    let line = read_frame(&mut stream).map_err(normalize_timeout)?;
    let response: Response = serde_json::from_slice(&line).map_err(|err| {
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

#[cfg(windows)]
pub fn call(root: &Path, request: &Request) -> io::Result<Response> {
    pipe_windows::call(root, request)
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
    let mut out: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    // Bytes of `out` already scanned for a newline.
    let mut scanned = 0usize;
    loop {
        if let Some(pos) = out[scanned..].iter().position(|&b| b == b'\n') {
            let pos = scanned + pos;
            if pos + 1 > MAX_FRAME_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
                ));
            }
            out.truncate(pos);
            if out.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "control frame must not be empty",
                ));
            }
            return Ok(out);
        }
        scanned = out.len();
        if out.len() >= MAX_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
            ));
        }
        // Total frame budget, enforced across reads (slow-drip lockout).
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "control frame read exceeded the total deadline",
            ));
        }
        let max_read = (MAX_FRAME_BYTES - out.len()).min(chunk.len());
        let read = reader.read(&mut chunk[..max_read])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before a complete control frame",
            ));
        }
        out.extend_from_slice(&chunk[..read]);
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
}