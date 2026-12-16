//! The v2 control server: bounded NDJSON over `.sheaf/run/control-v2.sock`.
//!
//! The listening socket lives in a private per-user runtime directory
//! (`$XDG_RUNTIME_DIR/sheaf/<root-id>/`, else `$TMPDIR/sheaf-<uid>/<root-id>/`)
//! and `.sheaf/run/control-v2.sock` is a symlink to it. A FUSE overmount of
//! the root (Tier F) cannot proxy `connect(2)` to a socket inode on the
//! backing filesystem, but it does pass the symlink through, so clients
//! reach the daemon by the same path on both tiers.
//!
//! The listener is non-blocking; the runtime's event loop calls
//! [`ControlServer::accept_pending`] and [`ControlServer::service_clients`]
//! between capture polls so control requests are served on the same thread
//! that owns the store (single-writer serialization). Every connection
//! enforces [`DEADLINE`] per frame/write and [`IDLE_CONN_TIMEOUT`] between
//! requests, and every request is version-checked against [`PROTOCOL_VERSION`]
//! — a mismatch gets an explicit error, never a fallback.

#[cfg(windows)]
#[path = "server_windows.rs"]
mod server_windows;

#[cfg(windows)]
pub use server_windows::{ControlServer, IDLE_CONN_TIMEOUT};

#[cfg(unix)]
mod unix_impl {
use std::io::{self, Read};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use sheaf_core::blob::{hash_bytes, hash_hex};
use sheaf_protocol::{
    self, DEADLINE, MAX_FRAME_BYTES, PROTOCOL_VERSION, Request, Response, codes,
};

use crate::error::DaemonError;

/// Maximum number of concurrent persistent Unix control connections.
pub const MAX_PERSISTENT_CONNS: usize = 32;

/// Maximum idle duration between requests on a persistent connection.
pub const IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(300);

const READ_CHUNK_BYTES: usize = 8192;

struct ClientConn {
    id: u64,
    stream: UnixStream,
    buf: Vec<u8>,
    frame_started: Option<Instant>,
    last_activity: Instant,
}

/// The bound control listener: the public path clients connect to (a
/// symlink) and the real socket it points at.
pub struct ControlServer {
    listener: UnixListener,
    socket_path: PathBuf,
    listen_path: PathBuf,
    clients: Vec<ClientConn>,
    next_conn_id: u64,
}

impl ControlServer {
    /// Binds the control socket in the private runtime directory with 0600
    /// permissions and points `.sheaf/run/control-v2.sock` (0700 run
    /// directory) at it.
    ///
    /// The caller must hold the store's single-writer lock: stale-socket
    /// cleanup only happens under the lock, after it has established that no
    /// running daemon exists. A path with a live listener is refused
    /// ([`DaemonError::SocketOccupied`]) rather than removed, because the
    /// lock already proves no v2 daemon holds it.
    pub fn bind(root: &Path) -> Result<Self, DaemonError> {
        let run_dir = root.join(".sheaf").join("run");
        std::fs::create_dir_all(&run_dir)?;
        std::fs::set_permissions(&run_dir, std::fs::Permissions::from_mode(0o700))?;
        let link = sheaf_protocol::socket_path(root);
        cleanup_stale_socket(&link)?;
        let listen_path = runtime_socket_dir(root)?.join("control-v2.sock");
        cleanup_stale_socket(&listen_path)?;
        let listener = UnixListener::bind(&listen_path)?;
        listener.set_nonblocking(true)?;
        std::fs::set_permissions(&listen_path, std::fs::Permissions::from_mode(0o600))?;
        // Publish the symlink atomically: a client never sees a half-made
        // entry, and a crash leaves either nothing or a complete link.
        let tmp = run_dir.join(format!(".control-v2.sock.{}", std::process::id()));
        match std::fs::remove_file(&tmp) {
            Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err.into()),
            _ => {}
        }
        std::os::unix::fs::symlink(&listen_path, &tmp)?;
        std::fs::rename(&tmp, &link)?;
        tracing::info!(
            socket = %link.display(),
            listen = %listen_path.display(),
            "control socket bound"
        );
        Ok(ControlServer {
            listener,
            socket_path: link,
            listen_path,
            clients: Vec::new(),
            next_conn_id: 1,
        })
    }

    /// The public socket path clients connect to.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Raw file descriptor of the listening Unix domain socket for `poll(2)`.
    pub fn listener_raw_fd(&self) -> RawFd {
        self.listener.as_raw_fd()
    }

    /// Raw file descriptors of all active persistent client streams for `poll(2)`.
    pub fn client_raw_fds(&self) -> Vec<RawFd> {
        self.clients.iter().map(|c| c.stream.as_raw_fd()).collect()
    }

    /// Returns `true` if any active client already has a complete newline-terminated frame buffered.
    pub fn has_pending_buffered_frames(&self) -> bool {
        self.clients.iter().any(|c| c.buf.contains(&b'\n'))
    }

    /// Returns remaining wait before the nearest active [`DEADLINE`] or [`IDLE_CONN_TIMEOUT`],
    /// or `None` when no persistent clients are connected.
    pub fn next_poll_timeout(&self, now: Instant) -> Option<Duration> {
        self.clients
            .iter()
            .map(|c| {
                let expires_at = match c.frame_started {
                    Some(started) => started + DEADLINE,
                    None => c.last_activity + IDLE_CONN_TIMEOUT,
                };
                expires_at.saturating_duration_since(now)
            })
            .min()
    }

    /// Accepts one ready connection, or `None` when none is pending.
    pub fn try_accept(&self) -> io::Result<Option<UnixStream>> {
        match self.listener.accept() {
            Ok((stream, _)) => Ok(Some(stream)),
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Accepts all pending connections up to [`MAX_PERSISTENT_CONNS`], setting
    /// non-blocking mode and [`DEADLINE`] write timeout on each accepted stream.
    ///
    /// Excess connections beyond [`MAX_PERSISTENT_CONNS`] are dropped immediately
    /// without blocking the event loop. Returns the number of newly accepted clients.
    pub fn accept_pending(&mut self) -> io::Result<usize> {
        let mut accepted = 0usize;
        loop {
            let stream = match self.try_accept() {
                Ok(Some(stream)) => stream,
                Ok(None) => break,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            };
            if self.clients.len() >= MAX_PERSISTENT_CONNS {
                tracing::warn!(
                    limit = MAX_PERSISTENT_CONNS,
                    "control socket persistent connection limit reached; rejecting client"
                );
                drop(stream);
                continue;
            }
            stream.set_nonblocking(true)?;
            stream.set_write_timeout(Some(DEADLINE))?;
            let id = self.next_conn_id;
            self.next_conn_id += 1;
            let now = Instant::now();
            self.clients.push(ClientConn {
                id,
                stream,
                buf: Vec::new(),
                frame_started: None,
                last_activity: now,
            });
            accepted += 1;
        }
        Ok(accepted)
    }

    /// Reads non-blocking input from all active persistent clients, dispatches every
    /// complete NDJSON request frame on the caller's thread, enforces per-frame
    /// [`DEADLINE`] and [`IDLE_CONN_TIMEOUT`], and returns connection IDs of any
    /// clients closed or removed during this pass.
    pub fn service_clients(
        &mut self,
        dispatch: &mut dyn FnMut(&Request, u64) -> Response,
    ) -> Vec<u64> {
        let mut closed_ids = Vec::new();
        let mut idx = 0usize;
        while idx < self.clients.len() {
            let should_close = service_one_client(&mut self.clients[idx], dispatch);
            if should_close {
                let removed = self.clients.remove(idx);
                closed_ids.push(removed.id);
            } else {
                idx += 1;
            }
        }
        closed_ids
    }

    /// Accepts pending connections and serves all currently ready control requests
    /// on the caller's thread.
    pub fn serve_pending(&mut self, dispatch: &mut dyn FnMut(&Request) -> Response) -> io::Result<usize> {
        self.accept_pending()?;
        let mut served = 0usize;
        let _closed = self.service_clients(&mut |req, _conn_id| {
            served += 1;
            dispatch(req)
        });
        Ok(served)
    }

    /// Removes the public link (only while it still names this listener),
    /// the socket itself, and its per-root directory once empty (shutdown
    /// cleanup).
    pub fn remove_socket(&self) {
        if std::fs::read_link(&self.socket_path).ok().as_deref() == Some(self.listen_path.as_path()) {
            remove_logged(&self.socket_path);
        }
        remove_logged(&self.listen_path);
        if let Some(dir) = self.listen_path.parent() {
            // Best effort: another daemon generation may already own it.
            let _ = std::fs::remove_dir(dir);
        }
    }
}

fn remove_logged(path: &Path) {
    if let Err(err) = std::fs::remove_file(path) {
        if err.kind() != io::ErrorKind::NotFound {
            tracing::warn!(
                error = %err,
                socket = %path.display(),
                "control socket removal failed"
            );
        }
    }
}

/// The private per-root socket directory: `<base>/<root-id>`, where `base`
/// is `$XDG_RUNTIME_DIR/sheaf` (else `$TMPDIR/sheaf-<uid>`) and `root-id` is
/// a hash of the canonical root path. Both levels must be directories owned
/// by this user with no group/other access; anything else is refused.
fn runtime_socket_dir(root: &Path) -> Result<PathBuf, DaemonError> {
    // SAFETY: geteuid has no preconditions and cannot fail.
    let uid = unsafe { libc::geteuid() };
    let base = match std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from) {
        Some(dir) if dir.is_absolute() => dir.join("sheaf"),
        _ => std::env::temp_dir().join(format!("sheaf-{uid}")),
    };
    ensure_private_dir(&base, uid)?;
    let canonical = root.canonicalize()?;
    let id = hash_hex(&hash_bytes(canonical.as_os_str().as_bytes()));
    let dir = base.join(&id[..16]);
    ensure_private_dir(&dir, uid)?;
    Ok(dir)
}

fn ensure_private_dir(dir: &Path, uid: u32) -> Result<(), DaemonError> {
    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Err(err) if err.kind() != io::ErrorKind::AlreadyExists => return Err(err.into()),
        _ => {}
    }
    let meta = std::fs::symlink_metadata(dir)?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(DaemonError::Io(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "control socket directory {} must be a directory owned by uid {uid} with mode 0700",
                dir.display()
            ),
        )));
    }
    Ok(())
}

/// Serves one connection: read one request frame, version-check, dispatch,
/// write the response frame. All I/O is bounded by [`DEADLINE`] and
/// [`sheaf_protocol::MAX_FRAME_BYTES`].
///
/// `dispatch` is the runtime's method router; it runs on the thread that
/// owns the store, so mutations are serialized against captures.
pub fn serve_connection(stream: UnixStream, dispatch: &mut dyn FnMut(&Request) -> Response) {
    let mut stream = stream;
    if let Err(err) = stream.set_read_timeout(Some(DEADLINE)) {
        tracing::warn!(error = %err, "control read timeout setup failed");
    }
    if let Err(err) = stream.set_write_timeout(Some(DEADLINE)) {
        tracing::warn!(error = %err, "control write timeout setup failed");
    }
    let response = read_and_dispatch(&mut stream, dispatch);
    if let Err(err) = sheaf_protocol::write_frame(&mut stream, &response) {
        tracing::warn!(
            error = %err,
            id = response.id,
            "control response write failed"
        );
    }
}

fn decode_and_check_request(frame: &[u8], conn_id: Option<u64>) -> Result<Request, Response> {
    let request: Request = match serde_json::from_slice(frame) {
        Ok(request) => request,
        Err(err) => {
            tracing::warn!(conn_id = ?conn_id, error = %err, "control request parse failed");
            return Err(Response::err(
                0,
                codes::INVALID_PARAMS,
                format!("malformed control request: {err}"),
                None,
            ));
        }
    };
    if request.version != PROTOCOL_VERSION {
        tracing::warn!(
            conn_id = ?conn_id,
            version = request.version,
            expected = PROTOCOL_VERSION,
            "control request version mismatch"
        );
        return Err(Response::err(
            request.id,
            codes::PROTOCOL_VERSION,
            format!(
                "protocol version {} is not supported; this daemon speaks version {PROTOCOL_VERSION}",
                request.version
            ),
            None,
        ));
    }
    Ok(request)
}

fn read_and_dispatch(stream: &mut UnixStream, dispatch: &mut dyn FnMut(&Request) -> Response) -> Response {
    let frame = match sheaf_protocol::read_frame(stream) {
        Ok(frame) => frame,
        Err(err) => {
            tracing::warn!(error = %err, "control frame read failed");
            return Response::err(
                0,
                codes::IO,
                format!("control frame read failed: {err}"),
                None,
            );
        }
    };
    match decode_and_check_request(&frame, None) {
        Ok(request) => dispatch(&request),
        Err(resp) => resp,
    }
}

fn write_frame_blocking(stream: &mut UnixStream, response: &Response) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    let write_res = sheaf_protocol::write_frame(stream, response);
    let nb_res = stream.set_nonblocking(true);
    write_res?;
    nb_res
}

enum LineAction {
    Continue,
    Close,
}

fn handle_client_line(
    client: &mut ClientConn,
    line: &[u8],
    dispatch: &mut dyn FnMut(&Request, u64) -> Response,
) -> LineAction {
    if line.len() + 1 > MAX_FRAME_BYTES {
        tracing::warn!(
            conn_id = client.id,
            bytes = line.len() + 1,
            "control frame exceeds max size"
        );
        let resp = Response::err(
            0,
            codes::INVALID_PARAMS,
            format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
            None,
        );
        let _ = write_frame_blocking(&mut client.stream, &resp);
        return LineAction::Close;
    }
    let response = if line.is_empty() {
        Response::err(
            0,
            codes::INVALID_PARAMS,
            "control frame must not be empty",
            None,
        )
    } else {
        match decode_and_check_request(line, Some(client.id)) {
            Ok(request) => dispatch(&request, client.id),
            Err(resp) => resp,
        }
    };
    if let Err(err) = write_frame_blocking(&mut client.stream, &response) {
        tracing::warn!(
            conn_id = client.id,
            error = %err,
            id = response.id,
            "control response write failed"
        );
        return LineAction::Close;
    }
    LineAction::Continue
}

fn service_one_client(
    client: &mut ClientConn,
    dispatch: &mut dyn FnMut(&Request, u64) -> Response,
) -> bool {
    let mut chunk = [0u8; READ_CHUNK_BYTES];
    let mut eof = false;
    let buf_cap = MAX_FRAME_BYTES + READ_CHUNK_BYTES;
    loop {
        if client.buf.len() >= buf_cap {
            break;
        }
        let max_read = (buf_cap - client.buf.len()).min(chunk.len());
        match client.stream.read(&mut chunk[..max_read]) {
            Ok(0) => {
                eof = true;
                break;
            }
            Ok(n) => {
                let now = Instant::now();
                client.buf.extend_from_slice(&chunk[..n]);
                if client.frame_started.is_none() && !client.buf.is_empty() {
                    client.frame_started = Some(now);
                }
                client.last_activity = now;
            }
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                tracing::warn!(conn_id = client.id, error = %err, "control client read failed");
                return true;
            }
        }
    }

    let mut processed_any = false;
    while let Some(pos) = client.buf.iter().position(|&b| b == b'\n') {
        processed_any = true;
        let line: Vec<u8> = client.buf[..pos].to_vec();
        client.buf.drain(..=pos);
        if matches!(handle_client_line(client, &line, dispatch), LineAction::Close) {
            return true;
        }
    }

    if processed_any {
        let now = Instant::now();
        client.frame_started = if client.buf.is_empty() {
            None
        } else {
            Some(now)
        };
        client.last_activity = now;
    }

    if !client.buf.is_empty() && client.buf.len() >= MAX_FRAME_BYTES {
        tracing::warn!(
            conn_id = client.id,
            bytes = client.buf.len(),
            "control frame exceeds max size without newline"
        );
        let resp = Response::err(
            0,
            codes::INVALID_PARAMS,
            format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
            None,
        );
        let _ = write_frame_blocking(&mut client.stream, &resp);
        return true;
    }

    if client.frame_started.is_some_and(|t| t.elapsed() >= DEADLINE) && !eof {
        tracing::warn!(conn_id = client.id, "control frame read exceeded deadline");
        let resp = Response::err(
            0,
            codes::TIMEOUT,
            format!("control frame read timed out after {}s", DEADLINE.as_secs()),
            None,
        );
        let _ = write_frame_blocking(&mut client.stream, &resp);
        return true;
    }

    if client.frame_started.is_none() && client.last_activity.elapsed() >= IDLE_CONN_TIMEOUT {
        tracing::debug!(conn_id = client.id, "closing idle persistent control connection");
        return true;
    }

    eof
}

/// Removes a stale control socket (or a link to one), but only when nothing
/// is listening on it.
///
/// Called under the single-writer lock. A live listener means an unknown
/// process holds the path: refuse instead of removing it.
fn cleanup_stale_socket(sock: &Path) -> Result<(), DaemonError> {
    match std::fs::symlink_metadata(sock) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
        Ok(_) => {
            let live = UnixStream::connect(sock).is_ok();
            if live {
                return Err(DaemonError::SocketOccupied {
                    path: sock.to_path_buf(),
                });
            }
            std::fs::remove_file(sock)?;
            tracing::info!(socket = %sock.display(), "stale control socket removed");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;
    use tempfile::TempDir;

    fn test_server() -> (TempDir, ControlServer) {
        let dir = TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join(".sheaf").join("run")).unwrap();
        let server = ControlServer::bind(dir.path()).unwrap();
        (dir, server)
    }

    fn read_response_line(reader: &mut impl std::io::BufRead) -> Response {
        let mut line = Vec::new();
        let n = reader.read_until(b'\n', &mut line).unwrap();
        assert!(n > 0, "unexpected EOF waiting for response");
        sheaf_protocol::decode_response_line(&line).unwrap()
    }

    #[test]
    fn persistent_clients_keep_stable_conn_ids_handle_pipelining_and_report_disconnects() {
        let (_dir, mut server) = test_server();
        assert!(server.listener_raw_fd() >= 0);
        assert!(server.client_raw_fds().is_empty());
        assert!(!server.has_pending_buffered_frames());
        assert_eq!(server.next_poll_timeout(Instant::now()), None);

        let mut c1 = UnixStream::connect(server.socket_path()).unwrap();
        c1.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut c1_reader = std::io::BufReader::new(c1.try_clone().unwrap());
        let mut c2 = UnixStream::connect(server.socket_path()).unwrap();
        c2.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut c2_reader = std::io::BufReader::new(c2.try_clone().unwrap());

        // Retry accept_pending briefly in case kernel backlog settles asynchronously.
        let mut accepted = 0;
        for _ in 0..20 {
            accepted += server.accept_pending().unwrap();
            if accepted == 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(accepted, 2);
        assert_eq!(server.client_raw_fds().len(), 2);
        let poll_timeout = server.next_poll_timeout(Instant::now()).unwrap();
        assert!(poll_timeout <= IDLE_CONN_TIMEOUT && poll_timeout > DEADLINE);

        // Send two pipelined requests on c1 and one on c2.
        let mut wire1 = sheaf_protocol::encode_request_line(&Request::new(1, "status", json!({}))).unwrap();
        wire1.extend_from_slice(
            &sheaf_protocol::encode_request_line(&Request::new(2, "log", json!({}))).unwrap(),
        );
        c1.write_all(&wire1).unwrap();
        c2.write_all(
            &sheaf_protocol::encode_request_line(&Request::new(9, "status", json!({}))).unwrap(),
        )
        .unwrap();

        let mut seen = Vec::new();
        for _ in 0..20 {
            let closed = server.service_clients(&mut |req, conn_id| {
                seen.push((conn_id, req.id, req.method.clone()));
                Response::ok(req.id, json!({ "conn_id": conn_id }))
            });
            assert!(closed.is_empty());
            if seen.len() == 3 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            seen,
            vec![
                (1, 1, "status".to_owned()),
                (1, 2, "log".to_owned()),
                (2, 9, "status".to_owned()),
            ]
        );

        let r1 = read_response_line(&mut c1_reader);
        let r2 = read_response_line(&mut c1_reader);
        let r3 = read_response_line(&mut c2_reader);
        assert_eq!(r1.id, 1);
        assert_eq!(r1.result.unwrap()["conn_id"], json!(1));
        assert_eq!(r2.id, 2);
        assert_eq!(r2.result.unwrap()["conn_id"], json!(1));
        assert_eq!(r3.id, 9);
        assert_eq!(r3.result.unwrap()["conn_id"], json!(2));

        // Send bad JSON and wrong version on c1: errors returned without dropping conn_id 1.
        c1.write_all(b"not-json\n").unwrap();
        let bad_ver = serde_json::to_vec(&Request {
            version: 1,
            id: 77,
            method: "status".to_owned(),
            params: json!({}),
        })
        .unwrap();
        c1.write_all(&bad_ver).unwrap();
        c1.write_all(b"\n").unwrap();
        let closed = server.service_clients(&mut |req, conn_id| {
            Response::ok(req.id, json!({ "conn_id": conn_id }))
        });
        assert!(closed.is_empty());
        let e1 = read_response_line(&mut c1_reader);
        let e2 = read_response_line(&mut c1_reader);
        assert_eq!(e1.error.unwrap().code, codes::INVALID_PARAMS);
        assert_eq!(e2.id, 77);
        assert_eq!(e2.error.unwrap().code, codes::PROTOCOL_VERSION);

        // Trailing complete frame before clean shutdown/EOF on c1 is served and then closed.
        c1.write_all(
            &sheaf_protocol::encode_request_line(&Request::new(3, "status", json!({}))).unwrap(),
        )
        .unwrap();
        c1.shutdown(std::net::Shutdown::Write).unwrap();
        let mut closed_all = Vec::new();
        for _ in 0..20 {
            closed_all.extend(server.service_clients(&mut |req, conn_id| {
                Response::ok(req.id, json!({ "conn_id": conn_id }))
            }));
            if !closed_all.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(closed_all, vec![1]);
        let r_final = read_response_line(&mut c1_reader);
        assert_eq!(r_final.id, 3);
        assert_eq!(server.client_raw_fds().len(), 1);

        drop(c2_reader);
        drop(c2);
        let mut closed_c2 = Vec::new();
        for _ in 0..20 {
            closed_c2.extend(server.service_clients(&mut |_, _| unreachable!()));
            if !closed_c2.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(closed_c2, vec![2]);
        assert!(server.client_raw_fds().is_empty());
        server.remove_socket();
    }

    #[test]
    fn persistent_connection_cap_drops_excess_and_enforces_timeouts() {
        let (_dir, mut server) = test_server();
        let mut conns = Vec::new();
        for _ in 0..=MAX_PERSISTENT_CONNS {
            let s = UnixStream::connect(server.socket_path()).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            conns.push(s);
        }
        for _ in 0..40 {
            server.accept_pending().unwrap();
            if server.clients.len() == MAX_PERSISTENT_CONNS {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(server.clients.len(), MAX_PERSISTENT_CONNS);
        // The 33rd client must observe immediate EOF because the server dropped it.
        let mut extra = conns.pop().unwrap();
        let mut buf = [0u8; 16];
        let n = extra.read(&mut buf).unwrap();
        assert_eq!(n, 0);

        // Partial frame triggers DEADLINE poll timeout & closes with codes::TIMEOUT.
        conns[0].write_all(b"{\"version\":2").unwrap();
        for _ in 0..20 {
            let closed = server.service_clients(&mut |_, _| unreachable!());
            assert!(closed.is_empty());
            if !server.clients[0].buf.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(server.clients[0].frame_started.is_some());
        assert!(server.next_poll_timeout(Instant::now()).unwrap() <= DEADLINE);
        server.clients[0].frame_started = Some(Instant::now() - DEADLINE - Duration::from_secs(1));
        assert_eq!(server.next_poll_timeout(Instant::now()), Some(Duration::ZERO));
        let closed = server.service_clients(&mut |_, _| unreachable!());
        assert_eq!(closed, vec![1]);
        let timeout_resp =
            sheaf_protocol::decode_response_line(&sheaf_protocol::read_frame(&mut conns[0]).unwrap())
                .unwrap();
        assert_eq!(timeout_resp.error.unwrap().code, codes::TIMEOUT);

        // Idle connection beyond IDLE_CONN_TIMEOUT closes cleanly.
        server.clients[0].last_activity =
            Instant::now() - IDLE_CONN_TIMEOUT - Duration::from_secs(1);
        let closed_idle = server.service_clients(&mut |_, _| unreachable!());
        assert_eq!(closed_idle, vec![2]);
        let mut eof_buf = [0u8; 8];
        assert_eq!(conns[1].read(&mut eof_buf).unwrap(), 0);

        server.remove_socket();
    }

    #[test]
    fn oversized_frame_without_newline_is_rejected_and_closed() {
        let (_dir, mut server) = test_server();
        let mut client = UnixStream::connect(server.socket_path()).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        for _ in 0..20 {
            if server.accept_pending().unwrap() > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        let writer = std::thread::spawn(move || {
            let chunk = vec![b'x'; 65536];
            let mut sent = 0usize;
            while sent <= MAX_FRAME_BYTES {
                match client.write(&chunk) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => sent += n,
                }
            }
            let frame = sheaf_protocol::read_frame(&mut client).unwrap();
            sheaf_protocol::decode_response_line(&frame).unwrap()
        });

        let mut closed = Vec::new();
        for _ in 0..200 {
            closed = server.service_clients(&mut |_, _| unreachable!());
            if !closed.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(closed, vec![1]);
        let resp = writer.join().unwrap();
        assert_eq!(resp.error.unwrap().code, codes::INVALID_PARAMS);
        server.remove_socket();
    }
}
}

#[cfg(unix)]
pub use unix_impl::{ControlServer, IDLE_CONN_TIMEOUT, MAX_PERSISTENT_CONNS, serve_connection};