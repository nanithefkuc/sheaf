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
//! [`ControlServer::try_accept`] between capture polls so control requests
//! are served on the same thread that owns the store (single-writer
//! serialization). Every connection carries a [`DEADLINE`] in both
//! directions, and every request is version-checked against
//! [`PROTOCOL_VERSION`] — a mismatch gets an explicit error, never a
//! fallback.

#[cfg(windows)]
#[path = "server_windows.rs"]
mod server_windows;

#[cfg(windows)]
pub use server_windows::ControlServer;

#[cfg(unix)]
mod unix_impl {
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};

use sheaf_core::blob::{hash_bytes, hash_hex};
use sheaf_protocol::{self, DEADLINE, PROTOCOL_VERSION, Request, Response, codes};

use crate::error::DaemonError;

/// The bound control listener: the public path clients connect to (a
/// symlink) and the real socket it points at.
pub struct ControlServer {
    listener: UnixListener,
    socket_path: PathBuf,
    listen_path: PathBuf,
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
        })
    }

    /// The public socket path clients connect to.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Accepts one ready connection, or `None` when none is pending.
    pub fn try_accept(&self) -> io::Result<Option<UnixStream>> {
        match self.listener.accept() {
            Ok((stream, _)) => Ok(Some(stream)),
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Serves all currently pending control connections on the caller's thread.
    pub fn serve_pending(&self, dispatch: &mut dyn FnMut(&Request) -> Response) -> io::Result<usize> {
        let mut served = 0usize;
        while let Some(stream) = self.try_accept()? {
            serve_connection(stream, dispatch);
            served += 1;
        }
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
    let request: Request = match serde_json::from_slice(&frame) {
        Ok(request) => request,
        Err(err) => {
            tracing::warn!(error = %err, "control request parse failed");
            return Response::err(
                0,
                codes::INVALID_PARAMS,
                format!("malformed control request: {err}"),
                None,
            );
        }
    };
    if request.version != PROTOCOL_VERSION {
        tracing::warn!(
            version = request.version,
            expected = PROTOCOL_VERSION,
            "control request version mismatch"
        );
        return Response::err(
            request.id,
            codes::PROTOCOL_VERSION,
            format!(
                "protocol version {} is not supported; this daemon speaks version {PROTOCOL_VERSION}",
                request.version
            ),
            None,
        );
    }
    dispatch(&request)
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
}

#[cfg(unix)]
pub use unix_impl::{ControlServer, serve_connection};