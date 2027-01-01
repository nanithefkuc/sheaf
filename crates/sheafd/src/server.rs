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

use std::collections::VecDeque;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use sheaf_protocol::{PROTOCOL_VERSION, StreamEvent, SubscribeParams};

/// Maximum number of queued [`StreamEvent`]s retained per subscribed connection
/// before overflow is coalesced into a single `"lagged"` summary event.
pub const MAX_SUBSCRIBER_QUEUE: usize = 64;

/// Parsed, normalized subscription filter for a streaming `subscribe` client.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct SubscribeFilter {
    roots: Vec<String>,
    events: Vec<String>,
    since_lsn: Option<u64>,
}

impl SubscribeFilter {
    /// Parses and validates [`SubscribeParams`] from raw JSON (`null` -> empty object).
    pub(crate) fn from_json(raw: &serde_json::Value) -> Result<Self, String> {
        let params: SubscribeParams = if raw.is_null() {
            SubscribeParams::default()
        } else {
            SubscribeParams::deserialize(raw)
                .map_err(|err| format!("invalid subscribe params: {err}"))?
        };
        Self::from_params(&params)
    }

    /// Validates and compiles typed [`SubscribeParams`] into normalized filters.
    pub(crate) fn from_params(params: &SubscribeParams) -> Result<Self, String> {
        let mut roots = Vec::new();
        if let Some(raw_roots) = &params.roots {
            for r in raw_roots {
                if r.trim().is_empty() {
                    return Err("subscribe `roots` entries must not be empty".to_owned());
                }
                let norm = normalize_root_path(r);
                if !roots.contains(&norm) {
                    roots.push(norm);
                }
            }
        }
        let mut events = Vec::new();
        if let Some(raw_events) = &params.events {
            for ev in raw_events {
                let trimmed = ev.trim();
                if trimmed.is_empty() {
                    return Err("subscribe `events` entries must not be empty".to_owned());
                }
                if !events.iter().any(|existing| existing == trimmed) {
                    events.push(trimmed.to_owned());
                }
            }
        }
        Ok(Self {
            roots,
            events,
            since_lsn: params.since_lsn,
        })
    }

    /// Returns `true` when `event` matches this subscriber's root, kind, and LSN filters.
    pub(crate) fn matches(&self, event: &StreamEvent) -> bool {
        if let (Some(min_lsn), Some(ev_lsn)) = (self.since_lsn, event.lsn) {
            if ev_lsn <= min_lsn {
                return false;
            }
        }
        if !self.roots.is_empty() {
            let Some(ref ev_root) = event.root else {
                return false;
            };
            let norm = normalize_root_path(ev_root);
            if !self.roots.iter().any(|r| r == &norm) {
                return false;
            }
        }
        if !self.events.is_empty()
            && event.event != "lagged"
            && !self.events.iter().any(|kind| kind == &event.event)
        {
            return false;
        }
        true
    }
}

/// Validates typed [`SubscribeParams`] before confirming a subscription upgrade.
pub fn validate_subscribe_params(params: &SubscribeParams) -> Result<(), String> {
    SubscribeFilter::from_params(params).map(|_| ())
}

/// Canonicalizes an existing root path or lexically normalizes a non-existent path
/// so `SubscribeParams.roots` matches emitted `StreamEvent.root` values reliably.
pub(crate) fn normalize_root_path(raw: &str) -> String {
    let trimmed = raw.trim();
    let resolved = std::fs::canonicalize(trimmed).unwrap_or_else(|_| lexical_clean_path(trimmed));
    #[cfg(windows)]
    {
        let s = resolved.to_string_lossy();
        let stripped = s
            .strip_prefix(r"\\?\UNC\")
            .map(|rest| format!(r"\\{rest}"))
            .unwrap_or_else(|| s.strip_prefix(r"\\?\").unwrap_or(&s).to_owned());
        let mut norm = stripped.replace('\\', "/");
        while norm.len() > 1 && norm.ends_with('/') {
            norm.pop();
        }
        norm.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        let mut s = resolved.to_string_lossy().into_owned();
        while s.len() > 1 && s.ends_with('/') {
            s.pop();
        }
        s
    }
}

fn lexical_clean_path(raw: &str) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in Path::new(raw).components() {
        match comp {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if !out.pop() {
                    out.push(comp.as_os_str());
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

/// Enqueues `event` into `queue` while enforcing [`MAX_SUBSCRIBER_QUEUE`].
///
/// When `queue` is already at capacity (64 events), overflow is coalesced into
/// a single trailing `"lagged"` summary event whose `dropped` counter and latest
/// `lsn` track all dropped events without growing memory or blocking.
pub(crate) fn push_bounded_stream_event(queue: &mut VecDeque<StreamEvent>, event: &StreamEvent) {
    if queue.len() < MAX_SUBSCRIBER_QUEUE {
        queue.push_back(event.clone());
        return;
    }
    let incoming_drops = if event.event == "lagged" {
        event.dropped.unwrap_or(1)
    } else {
        1
    };
    if let Some(tail) = queue.back_mut() {
        if tail.event == "lagged" {
            tail.dropped = Some(tail.dropped.unwrap_or(1).saturating_add(incoming_drops));
            if let Some(lsn) = event.lsn {
                tail.lsn = Some(tail.lsn.map_or(lsn, |cur| cur.max(lsn)));
            }
            if tail.root != event.root {
                tail.root = None;
            }
            return;
        }
        let displaced_drops = if tail.event == "lagged" {
            tail.dropped.unwrap_or(1)
        } else {
            1
        };
        let merged_lsn = match (tail.lsn, event.lsn) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        let merged_root = if tail.root == event.root {
            event.root.clone()
        } else {
            None
        };
        *tail = StreamEvent {
            version: PROTOCOL_VERSION,
            event: "lagged".to_owned(),
            root: merged_root,
            lsn: merged_lsn,
            dropped: Some(displaced_drops.saturating_add(incoming_drops)),
            data: serde_json::json!({
                "reason": "slow_consumer",
                "max_queue": MAX_SUBSCRIBER_QUEUE,
            }),
        };
    }
}

#[cfg(unix)]
mod unix_impl {
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use sheaf_core::blob::{hash_bytes, hash_hex};
use sheaf_protocol::{
    self, DEADLINE, MAX_FRAME_BYTES, PROTOCOL_VERSION, Request, Response, StreamEvent, codes,
};

use super::{SubscribeFilter, push_bounded_stream_event};
use crate::error::DaemonError;

/// Maximum number of concurrent persistent Unix control connections.
pub const MAX_PERSISTENT_CONNS: usize = 32;

/// Maximum idle duration between requests on a persistent connection.
pub const IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(300);

const READ_CHUNK_BYTES: usize = 8192;

struct SubscriberState {
    filter: SubscribeFilter,
    queue: VecDeque<StreamEvent>,
}

impl SubscriberState {
    fn new(filter: SubscribeFilter) -> Self {
        Self {
            filter,
            queue: VecDeque::new(),
        }
    }
}

struct ClientConn {
    id: u64,
    stream: UnixStream,
    buf: Vec<u8>,
    frame_started: Option<Instant>,
    last_activity: Instant,
    out_buf: Vec<u8>,
    out_written: usize,
    write_stalled_since: Option<Instant>,
    subscription: Option<SubscriberState>,
}

impl ClientConn {
    fn has_pending_outbound(&self) -> bool {
        !self.out_buf.is_empty()
            || self
                .subscription
                .as_ref()
                .is_some_and(|sub| !sub.queue.is_empty())
    }
}

/// The bound control listener: the public path clients connect to (a
/// symlink or direct socket path) and the real socket it points at.
pub struct ControlServer {
    listener: UnixListener,
    socket_path: PathBuf,
    listen_path: PathBuf,
    owns_listen_dir: bool,
    clients: Vec<ClientConn>,
    closed_conns: Vec<u64>,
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
        let listener = bind_unix_listener(&listen_path)?;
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
            owns_listen_dir: true,
            clients: Vec::new(),
            closed_conns: Vec::new(),
            next_conn_id: 1,
        })
    }

    /// Binds a control socket directly at `path` (e.g., `$XDG_RUNTIME_DIR/sheaf/hub-v2.sock`)
    /// with `0600` permissions, cleaning up stale dead sockets while refusing live listeners
    /// with [`DaemonError::SocketOccupied`].
    pub fn bind_path(path: &Path) -> Result<Self, DaemonError> {
        let parent = path.parent().ok_or_else(|| {
            DaemonError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "control socket path must have a parent directory",
            ))
        })?;
        if !parent.as_os_str().is_empty() && !parent.exists() {
            std::fs::create_dir_all(parent)?;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
        let listener = bind_unix_listener(path)?;
        let path_buf = path.to_path_buf();
        tracing::info!(socket = %path_buf.display(), "control socket bound");
        Ok(ControlServer {
            listener,
            socket_path: path_buf.clone(),
            listen_path: path_buf,
            owns_listen_dir: false,
            clients: Vec::new(),
            closed_conns: Vec::new(),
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

    /// `(fd, events)` pairs for `poll(2)`, including `POLLOUT` whenever any
    /// client or subscriber has pending outbound bytes or queued events.
    pub fn client_poll_fds(&self) -> Vec<(RawFd, i16)> {
        self.clients
            .iter()
            .map(|c| {
                let mut events = libc::POLLIN;
                if c.has_pending_outbound() {
                    events |= libc::POLLOUT;
                }
                (c.stream.as_raw_fd(), events)
            })
            .collect()
    }

    /// Returns `true` if any active non-subscriber client already has a complete
    /// newline-terminated request frame buffered.
    pub fn has_pending_buffered_frames(&self) -> bool {
        self.clients
            .iter()
            .any(|c| c.subscription.is_none() && c.buf.contains(&b'\n'))
    }

    /// Returns `true` if any client or subscriber has pending outbound bytes or
    /// queued [`StreamEvent`]s waiting for socket writability.
    pub fn has_pending_outbound(&self) -> bool {
        self.clients.iter().any(ClientConn::has_pending_outbound)
    }

    /// Number of connected clients currently upgraded to streaming `subscribe` mode.
    pub fn subscriber_count(&self) -> usize {
        self.clients
            .iter()
            .filter(|c| c.subscription.is_some())
            .count()
    }

    /// Non-blockingly queues `event` for every matching subscriber, enforcing the
    /// [`MAX_SUBSCRIBER_QUEUE`] (64-event) cap with coalesced `"lagged"` summary
    /// events on overflow. Never blocks WAL writes, capture, or RPC servicing.
    pub fn emit_stream_event(&mut self, event: &StreamEvent) {
        for client in &mut self.clients {
            if let Some(ref mut sub) = client.subscription {
                if sub.filter.matches(event) {
                    push_bounded_stream_event(&mut sub.queue, event);
                }
            }
        }
    }

    /// Drains connection IDs of clients closed during outbound flushes outside
    /// [`Self::service_clients`].
    pub fn drain_closed_conns(&mut self) -> Vec<u64> {
        std::mem::take(&mut self.closed_conns)
    }

    /// Non-blockingly flushes pending `out_buf` bytes and queued [`StreamEvent`]s
    /// for all clients, closing any disconnected/broken peers and recording their
    /// `conn_id`s in [`Self::drain_closed_conns`].
    pub fn flush_outbound(&mut self) -> Vec<u64> {
        let mut closed_now = Vec::new();
        let mut idx = 0usize;
        while idx < self.clients.len() {
            let close = match flush_client_outbound(&mut self.clients[idx]) {
                Ok(()) => {
                    self.clients[idx].subscription.is_none()
                        && self.clients[idx]
                            .write_stalled_since
                            .is_some_and(|t| t.elapsed() >= DEADLINE)
                }
                Err(err) => {
                    tracing::debug!(
                        conn_id = self.clients[idx].id,
                        error = %err,
                        "closing control client after outbound write error"
                    );
                    true
                }
            };
            if close {
                let removed = self.clients.remove(idx);
                closed_now.push(removed.id);
                self.closed_conns.push(removed.id);
            } else {
                idx += 1;
            }
        }
        closed_now
    }

    /// Returns remaining wait before the nearest active [`DEADLINE`] or [`IDLE_CONN_TIMEOUT`],
    /// or `None` when no non-subscriber persistent clients are connected.
    pub fn next_poll_timeout(&self, now: Instant) -> Option<Duration> {
        self.clients
            .iter()
            .filter_map(|c| {
                if c.subscription.is_some() {
                    return None;
                }
                let mut expires_at = match c.frame_started {
                    Some(started) => started + DEADLINE,
                    None => c.last_activity + IDLE_CONN_TIMEOUT,
                };
                if let Some(stalled) = c.write_stalled_since {
                    expires_at = expires_at.min(stalled + DEADLINE);
                }
                Some(expires_at.saturating_duration_since(now))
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
                out_buf: Vec::new(),
                out_written: 0,
                write_stalled_since: None,
                subscription: None,
            });
            accepted += 1;
        }
        Ok(accepted)
    }

    /// Reads non-blocking input from all active persistent clients, dispatches every
    /// complete NDJSON request frame on the caller's thread (supporting `"subscribe"`
    /// connection upgrades), flushes non-blocking outbound queues, enforces per-frame
    /// [`DEADLINE`] and non-subscriber [`IDLE_CONN_TIMEOUT`], and returns connection
    /// IDs of any clients closed or removed during this pass.
    pub fn service_clients(
        &mut self,
        dispatch: &mut dyn FnMut(&Request, u64) -> Response,
    ) -> Vec<u64> {
        let mut closed_ids = std::mem::take(&mut self.closed_conns);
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
        if self.socket_path != self.listen_path
            && std::fs::read_link(&self.socket_path).ok().as_deref()
                == Some(self.listen_path.as_path())
        {
            remove_logged(&self.socket_path);
        }
        remove_logged(&self.listen_path);
        if self.owns_listen_dir {
            if let Some(dir) = self.listen_path.parent() {
                // Best effort: another daemon generation may already own it.
                let _ = std::fs::remove_dir(dir);
            }
        }
    }
}

fn bind_unix_listener(listen_path: &Path) -> Result<UnixListener, DaemonError> {
    cleanup_stale_socket(listen_path)?;
    let listener = UnixListener::bind(listen_path)?;
    listener.set_nonblocking(true)?;
    std::fs::set_permissions(listen_path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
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

fn encode_response_wire(response: &Response) -> io::Result<Vec<u8>> {
    let mut wire = serde_json::to_vec(response)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    if wire.len() + 1 > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("control response exceeds {MAX_FRAME_BYTES} bytes"),
        ));
    }
    wire.push(b'\n');
    Ok(wire)
}

fn queue_outbound_bytes(client: &mut ClientConn, wire: &[u8]) {
    if client.out_written > 0 {
        client.out_buf.drain(..client.out_written);
        client.out_written = 0;
    }
    client.out_buf.extend_from_slice(wire);
}

fn flush_client_outbound(client: &mut ClientConn) -> io::Result<()> {
    loop {
        if client.out_written >= client.out_buf.len() {
            client.out_buf.clear();
            client.out_written = 0;
            let Some(sub) = client.subscription.as_mut() else {
                client.write_stalled_since = None;
                break;
            };
            let Some(ev) = sub.queue.pop_front() else {
                client.write_stalled_since = None;
                break;
            };
            let mut wire = serde_json::to_vec(&ev)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
            if wire.len() + 1 > MAX_FRAME_BYTES {
                tracing::warn!(
                    conn_id = client.id,
                    bytes = wire.len() + 1,
                    "dropping oversized stream event"
                );
                continue;
            }
            wire.push(b'\n');
            client.out_buf = wire;
            client.out_written = 0;
        }

        let remaining = &client.out_buf[client.out_written..];
        match client.stream.write(remaining) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "control stream wrote 0 bytes",
                ));
            }
            Ok(n) => {
                client.out_written += n;
                if client.out_written >= client.out_buf.len() {
                    client.out_buf.clear();
                    client.out_written = 0;
                    client.write_stalled_since = None;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                if client.write_stalled_since.is_none() {
                    client.write_stalled_since = Some(Instant::now());
                }
                break;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

enum LineAction {
    Continue,
    Upgraded,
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
    let (mut response, subscribe_req) = if line.is_empty() {
        (
            Response::err(
                0,
                codes::INVALID_PARAMS,
                "control frame must not be empty",
                None,
            ),
            None,
        )
    } else {
        match decode_and_check_request(line, Some(client.id)) {
            Ok(request) => {
                let resp = dispatch(&request, client.id);
                let sub_req = if request.method == "subscribe" && resp.error.is_none() {
                    Some((request.id, request.params))
                } else {
                    None
                };
                (resp, sub_req)
            }
            Err(resp) => (resp, None),
        }
    };

    let mut upgraded = false;
    if let Some((req_id, raw_params)) = subscribe_req {
        match super::SubscribeFilter::from_json(&raw_params) {
            Ok(filter) => {
                client.subscription = Some(SubscriberState::new(filter));
                upgraded = true;
            }
            Err(err) => {
                response = Response::err(req_id, codes::INVALID_PARAMS, err, None);
            }
        }
    }

    let wire = match encode_response_wire(&response) {
        Ok(wire) => wire,
        Err(err) => {
            tracing::warn!(
                conn_id = client.id,
                error = %err,
                id = response.id,
                "control response encode failed"
            );
            client.subscription = None;
            return LineAction::Close;
        }
    };
    queue_outbound_bytes(client, &wire);
    if let Err(err) = flush_client_outbound(client) {
        tracing::warn!(
            conn_id = client.id,
            error = %err,
            id = response.id,
            "control response write failed"
        );
        client.subscription = None;
        return LineAction::Close;
    }
    if upgraded {
        LineAction::Upgraded
    } else {
        LineAction::Continue
    }
}

fn service_subscriber_client(client: &mut ClientConn) -> bool {
    if let Err(err) = flush_client_outbound(client) {
        tracing::debug!(
            conn_id = client.id,
            error = %err,
            "closing streaming subscriber after outbound write failure"
        );
        return true;
    }
    let mut discard = [0u8; 256];
    loop {
        match client.stream.read(&mut discard) {
            Ok(0) => return true,
            Ok(_) => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                tracing::debug!(
                    conn_id = client.id,
                    error = %err,
                    "closing streaming subscriber after read failure"
                );
                return true;
            }
        }
    }
    false
}

fn service_one_client(
    client: &mut ClientConn,
    dispatch: &mut dyn FnMut(&Request, u64) -> Response,
) -> bool {
    if client.subscription.is_some() {
        return service_subscriber_client(client);
    }

    if let Err(err) = flush_client_outbound(client) {
        tracing::warn!(conn_id = client.id, error = %err, "control client write failed");
        return true;
    }
    if client
        .write_stalled_since
        .is_some_and(|t| t.elapsed() >= DEADLINE)
    {
        tracing::warn!(conn_id = client.id, "control response write exceeded deadline");
        return true;
    }

    let mut chunk = [0u8; READ_CHUNK_BYTES];
    let mut eof = false;
    let buf_cap = MAX_FRAME_BYTES + READ_CHUNK_BYTES;
    if client.out_buf.len() < MAX_FRAME_BYTES {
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
    }

    let mut processed_any = false;
    while let Some(pos) = client.buf.iter().position(|&b| b == b'\n') {
        processed_any = true;
        let line: Vec<u8> = client.buf[..pos].to_vec();
        client.buf.drain(..=pos);
        match handle_client_line(client, &line, dispatch) {
            LineAction::Continue => {}
            LineAction::Upgraded => {
                client.buf.clear();
                client.frame_started = None;
                client.last_activity = Instant::now();
                return eof;
            }
            LineAction::Close => return true,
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

    if client.frame_started.is_none()
        && client.out_buf.is_empty()
        && client.last_activity.elapsed() >= IDLE_CONN_TIMEOUT
    {
        tracing::debug!(conn_id = client.id, "closing idle persistent control connection");
        return true;
    }

    eof && client.out_buf.is_empty()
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

    #[test]
    fn bind_path_and_subscribe_streaming_filters_and_lagged_cap_work() {
        use super::super::MAX_SUBSCRIBER_QUEUE;
        let dir = TempDir::new().unwrap();
        let sock_path = dir.path().join("custom").join("hub-v2.sock");
        let mut server = ControlServer::bind_path(&sock_path).unwrap();
        assert_eq!(server.socket_path(), sock_path.as_path());
        assert_eq!(server.subscriber_count(), 0);
        assert!(!server.has_pending_outbound());

        // Live listener on same path must refuse with SocketOccupied.
        assert!(matches!(
            ControlServer::bind_path(&sock_path),
            Err(DaemonError::SocketOccupied { .. })
        ));

        // Invalid subscribe filter is rejected and does NOT upgrade connection.
        let bad_client = sheaf_protocol::PersistentClient::connect_path(&sock_path).unwrap();
        let bad_srv = std::thread::spawn({
            // Drive bad subscribe over raw client thread so PersistentClient can read synchronously.
            move || {
                let err = bad_client
                    .subscribe(&sheaf_protocol::SubscribeParams {
                        roots: Some(vec!["  ".into()]),
                        events: None,
                        since_lsn: None,
                    })
                    .err()
                    .expect("empty root must reject");
                assert!(matches!(
                    err,
                    sheaf_protocol::ClientError::Rpc(ref r) if r.code == codes::INVALID_PARAMS
                ));
            }
        });
        for _ in 0..40 {
            let _ = server.accept_pending().unwrap();
            let _ = server.service_clients(&mut |req, _cid| {
                if req.method == "subscribe" {
                    Response::ok(req.id, json!({"subscribed": true}))
                } else {
                    Response::ok(req.id, json!({"ok": true}))
                }
            });
            if bad_srv.is_finished() && server.clients.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        bad_srv.join().unwrap();
        assert_eq!(server.subscriber_count(), 0);

        // Two subscribers with distinct filters via PersistentClient::subscribe.
        let c1_root = dir.path().join("repo-a");
        std::fs::create_dir_all(&c1_root).unwrap();
        let sub1_handle = std::thread::spawn({
            let sock = sock_path.clone();
            let root_s = c1_root.display().to_string();
            move || {
                let client = sheaf_protocol::PersistentClient::connect_path(&sock).unwrap();
                client
                    .subscribe(&sheaf_protocol::SubscribeParams {
                        roots: Some(vec![format!("{root_s}/")]),
                        events: Some(vec!["sheet".into(), "view_spawn".into()]),
                        since_lsn: Some(10),
                    })
                    .unwrap()
            }
        });
        let sub2_handle = std::thread::spawn({
            let sock = sock_path.clone();
            move || {
                let client = sheaf_protocol::PersistentClient::connect_path(&sock).unwrap();
                client
                    .subscribe(&sheaf_protocol::SubscribeParams::default())
                    .unwrap()
            }
        });
        for _ in 0..40 {
            server.accept_pending().unwrap();
            let _ = server.service_clients(&mut |req, _cid| {
                Response::ok(req.id, json!({"subscribed": true}))
            });
            if server.subscriber_count() == 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(server.subscriber_count(), 2);
        let (r1, mut sub1) = sub1_handle.join().unwrap();
        let (r2, mut sub2) = sub2_handle.join().unwrap();
        assert_eq!(r1.result.unwrap()["subscribed"], json!(true));
        assert_eq!(r2.result.unwrap()["subscribed"], json!(true));

        // Idle subscribers MUST NOT be disconnected after IDLE_CONN_TIMEOUT!
        for client in &mut server.clients {
            if client.subscription.is_some() {
                client.last_activity =
                    Instant::now() - IDLE_CONN_TIMEOUT - Duration::from_secs(60);
            }
        }
        assert_eq!(server.next_poll_timeout(Instant::now()), None);
        let closed_idle = server.service_clients(&mut |_, _| unreachable!());
        assert!(closed_idle.is_empty());
        assert_eq!(server.subscriber_count(), 2);

        // Emit events testing since_lsn, root normalization, event filter, and 64-cap lagged coalescing.
        let root_a_canon = c1_root.canonicalize().unwrap().display().to_string();
        let root_b = dir.path().join("repo-b").display().to_string();
        // Filtered out for sub1 (lsn <= 10), delivered to sub2.
        server.emit_stream_event(&StreamEvent {
            version: PROTOCOL_VERSION,
            event: "sheet".into(),
            root: Some(root_a_canon.clone()),
            lsn: Some(10),
            dropped: None,
            data: json!({"seq": 0}),
        });
        // Filtered out for sub1 (wrong root), delivered to sub2.
        server.emit_stream_event(&StreamEvent {
            version: PROTOCOL_VERSION,
            event: "sheet".into(),
            root: Some(root_b),
            lsn: Some(11),
            dropped: None,
            data: json!({"seq": 1}),
        });
        // Filtered out for sub1 (wrong event kind), delivered to sub2.
        server.emit_stream_event(&StreamEvent {
            version: PROTOCOL_VERSION,
            event: "reconcile".into(),
            root: Some(root_a_canon.clone()),
            lsn: Some(12),
            dropped: None,
            data: json!({"seq": 2}),
        });
        // Matches sub1 & sub2.
        server.emit_stream_event(&StreamEvent {
            version: PROTOCOL_VERSION,
            event: "view_spawn".into(),
            root: Some(root_a_canon.clone()),
            lsn: Some(13),
            dropped: None,
            data: json!({"seq": 3}),
        });
        assert!(server.has_pending_outbound());
        assert!(
            server
                .client_poll_fds()
                .iter()
                .all(|(_, ev)| (*ev & libc::POLLOUT) != 0)
        );

        server.flush_outbound();
        assert!(!server.has_pending_outbound());

        let s1_ev = sub1.next_event(Some(Duration::from_secs(1))).unwrap().unwrap();
        assert_eq!(s1_ev.event, "view_spawn");
        assert_eq!(s1_ev.lsn, Some(13));
        assert_eq!(sub1.next_event(Some(Duration::from_millis(20))).unwrap(), None);

        for expected_lsn in [10u64, 11, 12, 13] {
            let ev = sub2.next_event(Some(Duration::from_secs(1))).unwrap().unwrap();
            assert_eq!(ev.lsn, Some(expected_lsn));
        }

        // Now burst 80 matching events onto sub1 without flushing in between -> capped at 64 with coalesced "lagged".
        for idx in 1..=80u64 {
            server.emit_stream_event(&StreamEvent {
                version: PROTOCOL_VERSION,
                event: "sheet".into(),
                root: Some(root_a_canon.clone()),
                lsn: Some(100 + idx),
                dropped: None,
                data: json!({"seq": idx}),
            });
        }
        let sub1_queue_len = server
            .clients
            .iter()
            .find_map(|c| c.subscription.as_ref().map(|s| s.queue.len()))
            .unwrap();
        assert_eq!(sub1_queue_len, MAX_SUBSCRIBER_QUEUE);

        server.flush_outbound();
        let mut received = Vec::new();
        for _ in 0..MAX_SUBSCRIBER_QUEUE {
            received.push(sub1.next_event(Some(Duration::from_secs(1))).unwrap().unwrap());
        }
        assert_eq!(received.len(), MAX_SUBSCRIBER_QUEUE);
        assert_eq!(received[0].lsn, Some(101));
        assert_eq!(received[62].lsn, Some(163));
        let lagged = &received[63];
        assert_eq!(lagged.event, "lagged");
        assert_eq!(lagged.dropped, Some(80 - 63));
        assert_eq!(lagged.lsn, Some(180));
        assert_eq!(sub1.next_event(Some(Duration::from_millis(20))).unwrap(), None);

        // Drain sub2 too (also capped at 64 with coalesced "lagged"), then drop sub1 and verify prompt cleanup.
        let mut sub2_received = Vec::new();
        for _ in 0..MAX_SUBSCRIBER_QUEUE {
            sub2_received.push(sub2.next_event(Some(Duration::from_secs(1))).unwrap().unwrap());
        }
        assert_eq!(sub2_received[63].event, "lagged");
        assert_eq!(sub2_received[63].dropped, Some(80 - 63));
        assert_eq!(sub2.next_event(Some(Duration::from_millis(20))).unwrap(), None);
        drop(sub1);
        let mut closed = Vec::new();
        for _ in 0..20 {
            closed.extend(server.service_clients(&mut |_, _| unreachable!()));
            if !closed.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(closed.len(), 1);
        assert_eq!(server.subscriber_count(), 1);

        drop(sub2);
        for _ in 0..20 {
            if server.service_clients(&mut |_, _| unreachable!()).len() == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(server.subscriber_count(), 0);
        server.remove_socket();
        assert!(!sock_path.exists());
    }
}
}

#[cfg(unix)]
pub use unix_impl::{ControlServer, IDLE_CONN_TIMEOUT, MAX_PERSISTENT_CONNS, serve_connection};