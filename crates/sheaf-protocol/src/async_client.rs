//! Optional Tokio-based persistent async control client for Unix domain sockets.
//!
//! Compiled only when the `tokio` Cargo feature is enabled on Unix targets so
//! default builds (`sheaf-cli`, `sheafd`) remain completely Tokio-free.

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::{Instant, timeout, timeout_at};

use crate::dto::{
    AttributionLeaseParams, AttributionLeaseResult, ChapterParams, ChapterResult, EmptyParams,
    LogParams, LogResult, LsnSnapshotParams, LsnSnapshotResult, ReconcileAndAttributeParams,
    ReconcileAndAttributeResult, ReconcileBatchParams, ReconcileBatchResult, ReconcileResult,
    RegisterSessionParams, RegisterSessionResult, RewindParams, RewindResult, StatusCompactResult,
    StatusParams, ToggleParams, ToggleResult, UndoBatchParams, UndoBatchResult, ViewActionResult,
    ViewParams,
};
use crate::{
    ClientError, DEADLINE, MAX_FRAME_BYTES, Request, Response, decode_response_line,
    default_deadline_for_method, encode_request_line, socket_path,
};

/// Persistent multi-request async client over `.sheaf/run/control-v2.sock`.
pub struct AsyncClient {
    stream: UnixStream,
    read_buf: Vec<u8>,
    next_id: u64,
    root: PathBuf,
}

impl AsyncClient {
    async fn connect_unix_path(path: &Path, root: PathBuf) -> io::Result<Self> {
        let stream = timeout(DEADLINE, UnixStream::connect(path))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("control connect timed out after {}s", DEADLINE.as_secs()),
                )
            })??;
        Ok(Self {
            stream,
            read_buf: Vec::new(),
            next_id: 1,
            root,
        })
    }

    /// Connects to the daemon control socket under `root` with a [`DEADLINE`] timeout.
    pub async fn connect(root: impl AsRef<Path>) -> io::Result<Self> {
        let root = root.as_ref().to_path_buf();
        let path = socket_path(&root);
        Self::connect_unix_path(&path, root).await
    }

    /// Connects directly to a control socket path (such as [`crate::hub_socket_path`])
    /// with a [`DEADLINE`] timeout.
    pub async fn connect_path(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        Self::connect_unix_path(path, path.to_path_buf()).await
    }

    /// The store root this client is connected to.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Sends one raw [`Request`] over the persistent connection and reads its [`Response`].
    ///
    /// Enforces [`DEADLINE`] per call, [`MAX_FRAME_BYTES`], [`crate::PROTOCOL_VERSION`],
    /// and matching `response.id == request.id`.
    pub async fn call_raw(&mut self, request: &Request) -> io::Result<Response> {
        self.call_raw_with_timeout(request, DEADLINE).await
    }

    /// Sends one raw [`Request`] over the persistent connection with an explicit
    /// per-call timeout and reads its [`Response`].
    pub async fn call_raw_with_timeout(
        &mut self,
        request: &Request,
        budget: Duration,
    ) -> io::Result<Response> {
        let budget = budget.max(Duration::from_millis(1));
        let wire = encode_request_line(request)?;
        let deadline = Instant::now() + budget;

        timeout_at(deadline, async {
            self.stream.write_all(&wire).await?;
            self.stream.flush().await?;
            Ok::<(), io::Error>(())
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "control request write timed out after {}s",
                    budget.as_secs()
                ),
            )
        })??;

        let line = read_frame_async(&mut self.stream, &mut self.read_buf, deadline).await?;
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

    /// Sends a typed request for `method` with `params` and decodes its typed result.
    pub async fn call_method<P: Serialize, R: DeserializeOwned>(
        &mut self,
        method: &str,
        params: &P,
    ) -> Result<R, ClientError> {
        let id = self.next_id;
        self.next_id = self.next_id.checked_add(1).unwrap_or(1);
        let request = Request::typed(id, method, params)?;
        let response = self
            .call_raw_with_timeout(&request, default_deadline_for_method(method))
            .await?;
        match response.into_typed::<R>()? {
            Ok(result) => Ok(result),
            Err(rpc) => Err(ClientError::Rpc(rpc)),
        }
    }

    /// Calls `status`.
    pub async fn status(&mut self, params: &StatusParams) -> Result<StatusCompactResult, ClientError> {
        self.call_method("status", params).await
    }

    /// Calls `reconcile`.
    pub async fn reconcile(&mut self) -> Result<ReconcileResult, ClientError> {
        self.call_method("reconcile", &EmptyParams {}).await
    }

    /// Calls `chapter`.
    pub async fn chapter(&mut self, params: &ChapterParams) -> Result<ChapterResult, ClientError> {
        self.call_method("chapter", params).await
    }

    /// Calls `register_session`.
    pub async fn register_session(
        &mut self,
        params: &RegisterSessionParams,
    ) -> Result<RegisterSessionResult, ClientError> {
        self.call_method("register_session", params).await
    }

    /// Calls `undo`.
    pub async fn undo(&mut self, params: &ToggleParams) -> Result<ToggleResult, ClientError> {
        self.call_method("undo", params).await
    }

    /// Calls `redo`.
    pub async fn redo(&mut self, params: &ToggleParams) -> Result<ToggleResult, ClientError> {
        self.call_method("redo", params).await
    }

    /// Calls `rewind`.
    pub async fn rewind(&mut self, params: &RewindParams) -> Result<RewindResult, ClientError> {
        self.call_method("rewind", params).await
    }

    /// Calls `view`.
    pub async fn view(&mut self, params: &ViewParams) -> Result<ViewActionResult, ClientError> {
        self.call_method("view", params).await
    }

    /// Calls `log`.
    pub async fn log(&mut self, params: &LogParams) -> Result<LogResult, ClientError> {
        self.call_method("log", params).await
    }

    /// Calls `reconcile_and_attribute`.
    pub async fn reconcile_and_attribute(
        &mut self,
        params: &ReconcileAndAttributeParams,
    ) -> Result<ReconcileAndAttributeResult, ClientError> {
        self.call_method("reconcile_and_attribute", params).await
    }

    /// Calls `attribution_lease`.
    pub async fn attribution_lease(
        &mut self,
        params: &AttributionLeaseParams,
    ) -> Result<AttributionLeaseResult, ClientError> {
        self.call_method("attribution_lease", params).await
    }

    /// Calls `undo_batch`.
    pub async fn undo_batch(
        &mut self,
        params: &UndoBatchParams,
    ) -> Result<UndoBatchResult, ClientError> {
        self.call_method("undo_batch", params).await
    }

    /// Calls hub `lsn_snapshot` without waking idle armed stores.
    pub async fn lsn_snapshot(
        &mut self,
        params: &LsnSnapshotParams,
    ) -> Result<LsnSnapshotResult, ClientError> {
        self.call_method("lsn_snapshot", params).await
    }

    /// Calls hub `reconcile_batch` across enrolled roots.
    pub async fn reconcile_batch(
        &mut self,
        params: &ReconcileBatchParams,
    ) -> Result<ReconcileBatchResult, ClientError> {
        self.call_method("reconcile_batch", params).await
    }
}

async fn read_frame_async(
    stream: &mut UnixStream,
    buf: &mut Vec<u8>,
    deadline: Instant,
) -> io::Result<Vec<u8>> {
    let mut chunk = [0u8; 8192];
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
        let max_read = (MAX_FRAME_BYTES - buf.len()).min(chunk.len());
        let read = timeout_at(deadline, stream.read(&mut chunk[..max_read]))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "control frame read exceeded the total deadline",
                )
            })??;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "connection closed before a complete control frame",
            ));
        }
        buf.extend_from_slice(&chunk[..read]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncBufReadExt;
    use tokio::net::UnixListener;

    #[test]
    fn async_client_multi_request_round_trip_over_single_uds() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio current_thread runtime");

        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_path_buf();
            let sock = socket_path(&root);
            std::fs::create_dir_all(sock.parent().unwrap()).unwrap();
            let listener = UnixListener::bind(&sock).unwrap();
            let accept_count = Arc::new(AtomicUsize::new(0));
            let accept_count_srv = Arc::clone(&accept_count);
            let root_str = root.display().to_string();
            let root_srv = root_str.clone();

            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                accept_count_srv.fetch_add(1, Ordering::SeqCst);
                let (reader_half, mut writer_half) = stream.into_split();
                let mut reader = tokio::io::BufReader::new(reader_half);
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap() > 0 {
                    let req: Request = serde_json::from_str(&line).unwrap();
                    let resp = match req.method.as_str() {
                        "status" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "root": root_srv,
                                "compact": true,
                                "enrolled": true,
                                "backend": "watcher",
                                "daemon_running": true,
                                "watching": 3,
                                "last_lsn": 10,
                                "open_conflicts": 0,
                                "dirty_buffers_count": 0,
                                "active_views_count": 1,
                                "commit_uncertain": false,
                                "doctor_checked": false,
                                "integrity": "unchecked",
                            }),
                        ),
                        "register_session" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "root": root_srv,
                                "session": "sess-1",
                                "actor": "agent/codex",
                                "actor_id": 2,
                            }),
                        ),
                        "chapter" if req.params["action"] == "list" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "root": root_srv,
                                "chapters": [{
                                    "id": 8, "lsn": 8, "label": "work", "scope": "all",
                                    "pinned": false, "view": 0, "collapsed": true, "commit_sha": "abc"
                                }],
                                "total": 2,
                                "truncated": true
                            }),
                        ),
                        "reconcile" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "root": root_srv,
                                "backend": "watcher",
                                "lsn_before": 10,
                                "last_lsn": 12,
                                "events": 4,
                                "commits": 1,
                                "pending_events": 0,
                                "committed_sheets": [11, 12],
                                "committed_op_groups": [11],
                            }),
                        ),
                        other => Response::err(
                            req.id,
                            crate::codes::METHOD_NOT_FOUND,
                            format!("unknown {other}"),
                            None,
                        ),
                    };
                    let mut wire = serde_json::to_vec(&resp).unwrap();
                    wire.push(b'\n');
                    writer_half.write_all(&wire).await.unwrap();
                    writer_half.flush().await.unwrap();
                    line.clear();
                }
            });

            let mut client = AsyncClient::connect(&root).await.unwrap();
            assert_eq!(client.root(), root.as_path());

            let status = client
                .status(&StatusParams {
                    compact: Some(true),
                })
                .await
                .unwrap();
            assert!(status.compact);
            assert_eq!(status.last_lsn, 10);

            let sess = client
                .register_session(&RegisterSessionParams::new("sess-1", "agent/codex"))
                .await
                .unwrap();
            assert_eq!(sess.actor_id, 2);

            let rec = client.reconcile().await.unwrap();
            assert_eq!(rec.committed_sheets, vec![11, 12]);
            assert_eq!(rec.last_lsn, 12);

            let ChapterResult::List { chapters, total, truncated, .. } =
                client.chapter(&ChapterParams::list()).await.unwrap()
            else { panic!("expected a chapter listing") };
            assert_eq!(chapters[0].commit_sha.as_deref(), Some("abc"));
            assert_eq!(total, 2);
            assert!(truncated);

            let rpc_err = client
                .call_method::<_, serde_json::Value>("bogus", &EmptyParams {})
                .await
                .unwrap_err();
            assert!(matches!(rpc_err, ClientError::Rpc(ref e) if e.code == crate::codes::METHOD_NOT_FOUND));

            drop(client);
            server.await.unwrap();
            assert_eq!(accept_count.load(Ordering::SeqCst), 1);
        });
    }

    #[test]
    fn async_client_refuses_id_mismatch_and_version_mismatch() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_path_buf();
            let sock = socket_path(&root);
            std::fs::create_dir_all(sock.parent().unwrap()).unwrap();
            let listener = UnixListener::bind(&sock).unwrap();

            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await.unwrap();
                // Wrong id on first response.
                let bad_id = Response::ok(999, serde_json::json!({}));
                let mut wire = serde_json::to_vec(&bad_id).unwrap();
                wire.push(b'\n');
                stream.write_all(&wire).await.unwrap();

                let _ = stream.read(&mut buf).await.unwrap();
                // Wrong protocol version on second response.
                let bad_ver = serde_json::json!({
                    "version": 1,
                    "id": 2,
                    "result": {},
                    "error": null,
                });
                let mut wire = serde_json::to_vec(&bad_ver).unwrap();
                wire.push(b'\n');
                stream.write_all(&wire).await.unwrap();
            });

            let mut client = AsyncClient::connect(&root).await.unwrap();
            let err1 = client.reconcile().await.unwrap_err();
            assert!(matches!(err1, ClientError::Io(ref e) if e.kind() == io::ErrorKind::InvalidData && e.to_string().contains("id mismatch")));

            let err2 = client.reconcile().await.unwrap_err();
            assert!(matches!(err2, ClientError::Io(ref e) if e.kind() == io::ErrorKind::InvalidData && e.to_string().contains("protocol version mismatch")));

            server.await.unwrap();
        });
    }

    #[test]
    fn async_client_connect_path_and_phase_b_wrappers() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("hub-v2.sock");
            let listener = UnixListener::bind(&sock).unwrap();

            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let (reader_half, mut writer_half) = stream.into_split();
                let mut reader = tokio::io::BufReader::new(reader_half);
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap() > 0 {
                    let req: Request = serde_json::from_str(&line).unwrap();
                    let resp = match req.method.as_str() {
                        "reconcile_and_attribute" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "root": "/a",
                                "attributed_sheets": [9],
                                "attributed_paths": ["a.rs"]
                            }),
                        ),
                        "attribution_lease" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "root": "/a",
                                "action": "status",
                                "active": true,
                                "trusted": true
                            }),
                        ),
                        "undo_batch" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "dry_run": true,
                                "results": []
                            }),
                        ),
                        "lsn_snapshot" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "roots": [{
                                    "root": "/a",
                                    "state": "armed",
                                    "last_lsn": 7,
                                    "backend": "watcher",
                                    "pending_events": 0,
                                    "open_conflicts": 0,
                                    "dirty_buffers_count": 1,
                                    "commit_uncertain": false
                                }]
                            }),
                        ),
                        "reconcile_batch" => Response::ok(
                            req.id,
                            serde_json::json!({
                                "roots": [{
                                    "root": "/a",
                                    "result": {
                                        "root": "/a",
                                        "backend": "watcher",
                                        "lsn_before": 7,
                                        "last_lsn": 9,
                                        "events": 1,
                                        "commits": 1,
                                        "committed_sheets": [9]
                                    }
                                }]
                            }),
                        ),
                        other => Response::err(req.id, crate::codes::METHOD_NOT_FOUND, other, None),
                    };
                    let mut wire = serde_json::to_vec(&resp).unwrap();
                    wire.push(b'\n');
                    writer_half.write_all(&wire).await.unwrap();
                    writer_half.flush().await.unwrap();
                    line.clear();
                }
            });

            let mut client = AsyncClient::connect_path(&sock).await.unwrap();
            assert_eq!(client.root(), sock.as_path());

            let rec = client
                .reconcile_and_attribute(&ReconcileAndAttributeParams::new("agent", vec![]))
                .await
                .unwrap();
            assert_eq!(rec.attributed_sheets, vec![9]);

            let lease = client
                .attribution_lease(&AttributionLeaseParams::new("status"))
                .await
                .unwrap();
            assert!(lease.active);

            let batch = client
                .undo_batch(&UndoBatchParams::new(vec![]))
                .await
                .unwrap();
            assert!(batch.dry_run);

            let snap = client
                .lsn_snapshot(&LsnSnapshotParams::default())
                .await
                .unwrap();
            assert_eq!(snap.roots.len(), 1);
            assert_eq!(snap.roots[0].state, "armed");
            assert_eq!(snap.roots[0].last_lsn, 7);

            let rec_batch = client
                .reconcile_batch(&ReconcileBatchParams::default())
                .await
                .unwrap();
            assert_eq!(rec_batch.roots.len(), 1);
            assert_eq!(rec_batch.roots[0].result.as_ref().unwrap().last_lsn, 9);

            drop(client);
            server.await.unwrap();
        });
    }
}
