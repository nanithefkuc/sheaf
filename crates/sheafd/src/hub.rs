//! Multiplexed user-level `sheafd hub` runtime: single-process Watcher-tier
//! daemon serving multiple enrolled v2 stores over a central user socket
//! (`hub-v2.sock` / `hub-v2.endpoint`) plus per-root compatibility endpoints
//! (`.sheaf/run/control-v2.sock` / `.sheaf/run/control-v2.endpoint`).
//!
//! # Architecture
//!
//! * Every enrolled root keeps an always-armed Watcher backend (`WatcherBackend`),
//!   its strict single-writer `WriterLock`, and its compatibility `ControlServer`.
//! * Inactive roots unload their heavy in-memory `Store` and `TrigramIndex` after
//!   `idle_unload_s` (`LoadedStore` -> `ArmedWatch`) and call `trim_allocator()`,
//!   reloading transparently on the next RPC or filesystem observation without
//!   missing any edits.
//! * Central hub methods (`hub_status`, `hub_enroll`, `hub_detach`, `subscribe`,
//!   `undo_batch`, `shutdown`) coexist with per-root RPC forwarding (`params.root`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{Value, json};
use sheaf_protocol::dto::{
    EmptyParams, HubDetachParams, HubEnrollParams, HubStatusParams, LsnSnapshotEntry,
    LsnSnapshotParams, LsnSnapshotResult, ReconcileBatchEntry, ReconcileBatchParams,
    ReconcileBatchResult, ReconcileResult, SubscribeParams, ToggleParams, UndoBatchParams,
    UndoBatchResult,
};
use sheaf_protocol::{PROTOCOL_VERSION, Request, Response, RpcError, StreamEvent, codes};

use crate::error::{DaemonError, daemon_error_to_rpc, invalid_params};
use crate::runtime::{BackendChoice, Runtime, install_signal_handlers, signal_shutdown};
use crate::server::{ControlServer, MAX_SUBSCRIBER_QUEUE, normalize_root_path, validate_subscribe_params};

/// High-bit tag separating central hub connection IDs from per-root compat
/// connection IDs so `bind_connection: true` leases never collide.
const HUB_CONN_TAG: u64 = 1u64 << 63;

/// Maximum reactor wait on Unix when all stores are idle and no socket has pending work.
#[cfg(unix)]
const MAX_REACTOR_POLL: Duration = Duration::from_millis(100);
/// Shorter Unix poll cap while a Watcher settle window has unsettled items.
#[cfg(unix)]
const WATCHER_ACTIVE_POLL: Duration = Duration::from_millis(10);
/// Idle tick interval for the Windows threaded named-pipe loop.
#[cfg(windows)]
const WINDOWS_IDLE_POLL: Duration = Duration::from_millis(10);

/// Configuration for [`HubRuntime`] and [`run_hub`].
#[derive(Clone, Debug)]
pub struct HubConfig {
    pub socket_path: PathBuf,
    pub initial_roots: Vec<PathBuf>,
    pub idle_unload_s: u64,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            socket_path: sheaf_protocol::hub_socket_path(),
            initial_roots: Vec::new(),
            idle_unload_s: 60,
        }
    }
}

struct EnrolledRoot {
    canonical_root: PathBuf,
    runtime: Runtime,
    compat_server: ControlServer,
    last_activity: Instant,
}

impl EnrolledRoot {
    fn compat_socket_str(&self) -> String {
        self.compat_server.socket_path().display().to_string()
    }

    fn root_str(&self) -> String {
        self.canonical_root.display().to_string()
    }

    fn shutdown_cleanly(mut self) {
        flush_server_before_close(&mut self.compat_server);
        self.compat_server.remove_socket();
        drop(self.compat_server);
        self.runtime.finish();
    }
}

/// Multiplexed user-level daemon managing multiple Watcher-backed v2 stores.
pub struct HubRuntime {
    config: HubConfig,
    hub_server: Option<ControlServer>,
    roots: BTreeMap<PathBuf, EnrolledRoot>,
    shutdown: Arc<AtomicBool>,
    hub_subscribed_hint: bool,
}

impl HubRuntime {
    /// Starts the hub listener at `config.socket_path` and enrolls any `config.initial_roots`.
    pub fn startup(config: HubConfig) -> Result<Self, DaemonError> {
        install_signal_handlers();
        if let Some(seccomp) = sheaf_protocol::current_seccomp_status() {
            if seccomp.mode == 2 {
                tracing::warn!(
                    seccomp_mode = seccomp.mode,
                    no_new_privs = seccomp.no_new_privs,
                    seccomp_filters = ?seccomp.filters,
                    "sheafd hub started inside a Linux seccomp filter sandbox; watching/mounting/detaching may be restricted"
                );
            }
        }
        let hub_server = ControlServer::bind_path(&config.socket_path)?;
        let mut hub = Self {
            config: config.clone(),
            hub_server: Some(hub_server),
            roots: BTreeMap::new(),
            shutdown: Arc::new(AtomicBool::new(false)),
            hub_subscribed_hint: false,
        };
        for root in config.initial_roots {
            if let Err(err) = hub.enroll_root(&root) {
                hub.cleanup();
                return Err(err);
            }
        }
        Ok(hub)
    }

    /// Public path of the central hub control socket (Unix) or endpoint file (Windows).
    pub fn socket_path(&self) -> &Path {
        self.hub_server
            .as_ref()
            .expect("hub server active")
            .socket_path()
    }

    /// Returns a clonable handle that can request graceful shutdown from another thread.
    pub fn shutdown_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Requests graceful hub shutdown.
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// Returns `true` when graceful shutdown or `SIGINT`/`SIGTERM` was requested.
    pub fn is_shutdown_requested(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst) || signal_shutdown()
    }

    /// Runs the hub reactor loop until shutdown, then cleans up every enrolled root
    /// and removes the central hub socket.
    pub fn run(mut self) -> Result<(), DaemonError> {
        let loop_res = self.event_loop();
        self.finish();
        loop_res
    }

    /// Runs one non-blocking reactor step (servicing hub/compat sockets, polling
    /// capture backends, fanning out stream events, and enforcing idle unload).
    pub fn step(&mut self) -> Result<(), DaemonError> {
        self.service_hub_socket()?;
        if self.is_shutdown_requested() {
            return Ok(());
        }
        self.service_compat_sockets();
        if self.is_shutdown_requested() {
            return Ok(());
        }
        self.poll_roots();
        self.enforce_idle_unload();
        self.flush_all_outbound();
        Ok(())
    }

    /// Cleanly flushes and stops every enrolled root, removes compat sockets,
    /// releases all `WriterLock`s, and removes the central hub socket.
    pub fn finish(mut self) {
        self.cleanup();
    }

    fn cleanup(&mut self) {
        if let Some(ref mut hub) = self.hub_server {
            flush_server_before_close(hub);
        }
        let roots = std::mem::take(&mut self.roots);
        for (_, slot) in roots {
            slot.shutdown_cleanly();
        }
        if let Some(hub) = self.hub_server.take() {
            hub.remove_socket();
        }
    }

    fn event_loop(&mut self) -> Result<(), DaemonError> {
        while !self.is_shutdown_requested() {
            self.step()?;
            if self.is_shutdown_requested() {
                break;
            }
            self.wait_for_events();
        }
        Ok(())
    }

    fn service_hub_socket(&mut self) -> Result<(), DaemonError> {
        let mut hub_server = self.hub_server.take().expect("hub server active");
        #[cfg(unix)]
        if let Err(err) = hub_server.accept_pending() {
            self.hub_server = Some(hub_server);
            return Err(err.into());
        }

        let hub_socket_path = hub_server.socket_path().to_path_buf();
        self.hub_subscribed_hint = hub_server.subscriber_count() > 0;
        let mut fanout: Vec<(PathBuf, StreamEvent)> = Vec::new();
        let mut closed_hub = {
            let mut dispatch = |req: &Request, cid: u64| {
                self.dispatch_hub_request(req, cid, &hub_socket_path, &mut fanout)
            };
            hub_server.service_clients(&mut dispatch)
        };

        self.hub_subscribed_hint = hub_server.subscriber_count() > 0;
        for (root_key, ev) in fanout {
            hub_server.emit_stream_event(&ev);
            if let Some(slot) = self.roots.get_mut(&root_key) {
                slot.compat_server.emit_stream_event(&ev);
            }
        }

        #[cfg(unix)]
        hub_server.flush_outbound();
        closed_hub.extend(hub_server.drain_closed_conns());
        let hub_subs_active = hub_server.subscriber_count() > 0;
        self.hub_server = Some(hub_server);

        if !closed_hub.is_empty() {
            let tagged: Vec<u64> = closed_hub.into_iter().map(hub_conn_id).collect();
            for slot in self.roots.values_mut() {
                slot.runtime.drain_closed_connections(&tagged);
            }
        }
        for slot in self.roots.values_mut() {
            slot.runtime
                .set_external_stream_active(hub_subs_active || slot.compat_server.subscriber_count() > 0);
        }
        Ok(())
    }

    fn service_compat_sockets(&mut self) {
        let hub_subs_active = self
            .hub_server
            .as_ref()
            .is_some_and(|s| s.subscriber_count() > 0);
        let root_keys: Vec<PathBuf> = self.roots.keys().cloned().collect();
        let mut detach_keys: Vec<PathBuf> = Vec::new();
        let mut hub_events: Vec<StreamEvent> = Vec::new();

        for key in root_keys {
            let Some(slot) = self.roots.get_mut(&key) else {
                continue;
            };
            #[cfg(unix)]
            if let Err(err) = slot.compat_server.accept_pending() {
                tracing::warn!(
                    root = %slot.canonical_root.display(),
                    error = %err,
                    "compat control socket accept failed"
                );
            }
            slot.runtime
                .set_external_stream_active(hub_subs_active || slot.compat_server.subscriber_count() > 0);

            let mut detach_requested = false;
            let mut local_events: Vec<StreamEvent> = Vec::new();
            let mut closed_ids = {
                let canonical = slot.canonical_root.clone();
                let runtime = &mut slot.runtime;
                let last_activity = &mut slot.last_activity;
                slot.compat_server.service_clients(&mut |req, cid| {
                    let resp = dispatch_compat_request(
                        &canonical,
                        runtime,
                        last_activity,
                        req,
                        cid,
                        &mut detach_requested,
                    );
                    local_events.extend(runtime.drain_stream_events());
                    resp
                })
            };

            for ev in local_events {
                slot.compat_server.emit_stream_event(&ev);
                hub_events.push(ev);
            }
            #[cfg(unix)]
            slot.compat_server.flush_outbound();
            closed_ids.extend(slot.compat_server.drain_closed_conns());
            if !closed_ids.is_empty() {
                let tagged: Vec<u64> = closed_ids.into_iter().map(compat_conn_id).collect();
                slot.runtime.drain_closed_connections(&tagged);
            }
            slot.runtime
                .set_external_stream_active(hub_subs_active || slot.compat_server.subscriber_count() > 0);

            if detach_requested {
                detach_keys.push(key);
            }
        }

        if !hub_events.is_empty() {
            if let Some(ref mut hub_server) = self.hub_server {
                for ev in &hub_events {
                    hub_server.emit_stream_event(ev);
                }
            }
        }

        for key in detach_keys {
            if let Some(slot) = self.roots.remove(&key) {
                slot.shutdown_cleanly();
            }
        }
    }

    fn poll_roots(&mut self) {
        let hub_subs_active = self
            .hub_server
            .as_ref()
            .is_some_and(|s| s.subscriber_count() > 0);
        let mut hub_events: Vec<StreamEvent> = Vec::new();

        for slot in self.roots.values_mut() {
            slot.runtime
                .set_external_stream_active(hub_subs_active || slot.compat_server.subscriber_count() > 0);
            let was_loaded = slot.runtime.is_store_loaded();
            let commits_before = slot.runtime.stats().commits;
            let now = Instant::now();
            if slot.runtime.poll_retry.is_due(now) {
                match slot.runtime.poll_capture_and_maintenance(Duration::ZERO) {
                    Ok(()) => slot.runtime.poll_retry.on_success(),
                    Err(err) => {
                        let decision = slot.runtime.poll_retry.on_failure(Instant::now());
                        if decision.should_log {
                            tracing::error!(
                                root = %slot.canonical_root.display(),
                                error = %err,
                                streak = decision.streak,
                                backoff_ms = decision.backoff_ms,
                                suppressed = decision.suppressed,
                                retained = slot.runtime.pending.len(),
                                "hub capture poll failed; events remain retained"
                            );
                        }
                    }
                }
                // Include failed polls and the newly updated backoff state.
                slot.runtime.maybe_emit_health_change();
            }
            let drained = slot.runtime.drain_stream_events();
            for ev in drained {
                slot.compat_server.emit_stream_event(&ev);
                hub_events.push(ev);
            }
            if (!was_loaded && slot.runtime.is_store_loaded())
                || slot.runtime.stats().commits > commits_before
                || slot.runtime.watcher_pending_count() > 0
                || slot.runtime.has_pending_work()
            {
                slot.last_activity = Instant::now();
            }
        }

        if !hub_events.is_empty() {
            if let Some(ref mut hub_server) = self.hub_server {
                for ev in &hub_events {
                    hub_server.emit_stream_event(ev);
                }
            }
        }
    }

    fn enforce_idle_unload(&mut self) {
        let idle_limit = Duration::from_secs(self.config.idle_unload_s);
        let now = Instant::now();
        for slot in self.roots.values_mut() {
            if slot.runtime.is_store_loaded()
                && now.saturating_duration_since(slot.last_activity) >= idle_limit
            {
                if slot.runtime.unload_store_for_idle() {
                    tracing::debug!(
                        root = %slot.canonical_root.display(),
                        idle_s = now.saturating_duration_since(slot.last_activity).as_secs(),
                        "unloaded idle store to ArmedWatch"
                    );
                }
            }
        }
    }

    fn flush_all_outbound(&mut self) {
        #[cfg(unix)]
        {
            if let Some(ref mut hub_server) = self.hub_server {
                let mut closed_hub = hub_server.flush_outbound();
                closed_hub.extend(hub_server.drain_closed_conns());
                if !closed_hub.is_empty() {
                    let tagged: Vec<u64> = closed_hub.into_iter().map(hub_conn_id).collect();
                    for slot in self.roots.values_mut() {
                        slot.runtime.drain_closed_connections(&tagged);
                    }
                }
            }
            for slot in self.roots.values_mut() {
                let mut closed = slot.compat_server.flush_outbound();
                closed.extend(slot.compat_server.drain_closed_conns());
                if !closed.is_empty() {
                    let tagged: Vec<u64> = closed.into_iter().map(compat_conn_id).collect();
                    slot.runtime.drain_closed_connections(&tagged);
                }
            }
        }
    }

    #[cfg(unix)]
    fn wait_for_events(&self) {
        let Some(ref hub_server) = self.hub_server else {
            return;
        };
        if hub_server.has_pending_buffered_frames()
            || self
                .roots
                .values()
                .any(|s| s.compat_server.has_pending_buffered_frames())
        {
            return;
        }

        let hub_clients = hub_server.client_poll_fds();
        let mut fds = Vec::with_capacity(1 + hub_clients.len() + self.roots.len() * 4);
        fds.push(libc::pollfd {
            fd: hub_server.listener_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        for (fd, events) in hub_clients {
            fds.push(libc::pollfd {
                fd,
                events,
                revents: 0,
            });
        }

        let now = Instant::now();
        let mut wait = MAX_REACTOR_POLL;
        if let Some(hub_wait) = hub_server.next_poll_timeout(now) {
            wait = wait.min(hub_wait);
        }

        for slot in self.roots.values() {
            fds.push(libc::pollfd {
                fd: slot.compat_server.listener_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            });
            for (fd, events) in slot.compat_server.client_poll_fds() {
                fds.push(libc::pollfd {
                    fd,
                    events,
                    revents: 0,
                });
            }
            let backing_off = slot.runtime.poll_retry.is_backing_off(now);
            #[cfg(target_os = "linux")]
            if !backing_off {
                if let Some(inotify_fd) = slot.runtime.inotify_raw_fd() {
                    fds.push(libc::pollfd {
                        fd: inotify_fd,
                        events: libc::POLLIN,
                        revents: 0,
                    });
                }
            }
            if let Some(retry_wait) = slot.runtime.poll_retry.remaining(now) {
                wait = wait.min(retry_wait);
            }
            if let Some(compat_wait) = slot.compat_server.next_poll_timeout(now) {
                wait = wait.min(compat_wait);
            }
            if !backing_off && slot.runtime.watcher_pending_count() > 0 {
                wait = wait.min(WATCHER_ACTIVE_POLL);
            }
            if slot.runtime.is_store_loaded() {
                if !slot.runtime.is_git_idle() || slot.runtime.watcher_pending_count() > 0 {
                    wait = wait.min(Duration::from_millis(50));
                } else {
                    wait = wait.min(Duration::from_millis(500));
                }
            }
        }

        let timeout_ms = wait.as_millis().min(i32::MAX as u128) as i32;
        // SAFETY: `fds` points to valid `libc::pollfd` entries for `fds.len()`.
        loop {
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
            if rc < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    break;
                }
            }
            break;
        }
    }

    #[cfg(windows)]
    fn wait_for_events(&self) {
        std::thread::sleep(WINDOWS_IDLE_POLL);
    }

    fn enroll_root(&mut self, root: &Path) -> Result<PathBuf, DaemonError> {
        let canonical = root.canonicalize().map_err(|err| DaemonError::NotEnrolled {
            path: root.to_path_buf(),
            reason: format!("root is not accessible: {err}"),
        })?;
        if let Some(slot) = self.roots.get_mut(&canonical) {
            slot.last_activity = Instant::now();
            return Ok(canonical);
        }
        sheaf_store::format::require_v2(&canonical)
            .map_err(|err| DaemonError::format(&canonical, err))?;

        let mut runtime = Runtime::startup_headless(canonical.clone(), BackendChoice::Watcher)?;
        let subs_active = self.hub_subscribed_hint
            || self
                .hub_server
                .as_ref()
                .is_some_and(|s| s.subscriber_count() > 0);
        runtime.set_external_stream_active(subs_active);
        let compat_server = match ControlServer::bind(&canonical) {
            Ok(server) => server,
            Err(err) => {
                runtime.finish();
                return Err(err);
            }
        };
        let slot = EnrolledRoot {
            canonical_root: canonical.clone(),
            runtime,
            compat_server,
            last_activity: Instant::now(),
        };
        self.roots.insert(canonical.clone(), slot);
        Ok(canonical)
    }

    fn lookup_enrolled_key(&self, raw: &str) -> Option<PathBuf> {
        // Only empty-input validation trims: whitespace is significant inside
        // filesystem paths (Unix `repo` and `repo ` are sibling directories),
        // so enrolled keys resolve from the verbatim request.
        if raw.trim().is_empty() {
            return None;
        }
        if let Ok(canon) = Path::new(raw).canonicalize() {
            return self.roots.contains_key(&canon).then_some(canon);
        }
        // Lenient fallback for inputs that do not resolve verbatim (Windows
        // case differences, un-normalized spellings). It only runs when the
        // verbatim path did not resolve, so it cannot conflate two existing
        // sibling roots.
        let target_norm = normalize_root_path(raw);
        self.roots
            .keys()
            .find(|k| normalize_root_path(&k.display().to_string()) == target_norm)
            .cloned()
    }

    fn dispatch_hub_request(
        &mut self,
        req: &Request,
        conn_id: u64,
        hub_socket_path: &Path,
        fanout: &mut Vec<(PathBuf, StreamEvent)>,
    ) -> Response {
        let raw_params = if req.params.is_null() {
            json!({})
        } else {
            req.params.clone()
        };

        let result = match req.method.as_str() {
            "hub_status" => self.method_hub_status(&raw_params, hub_socket_path),
            "hub_enroll" => self.method_hub_enroll(&raw_params),
            "hub_detach" => self.method_hub_detach(&raw_params),
            "subscribe" => self.method_hub_subscribe(&raw_params),
            "undo_batch" => self.method_undo_batch(req.id, &raw_params, conn_id, fanout),
            "lsn_snapshot" => self.method_lsn_snapshot(&raw_params),
            "reconcile_batch" => self.method_reconcile_batch(req.id, &raw_params, fanout),
            "shutdown" => self.method_hub_shutdown(&raw_params),
            _ => self.dispatch_hub_forwarded(req, &raw_params, conn_id, fanout),
        };

        match result {
            Ok(val) => Response::ok(req.id, val),
            Err(err) => Response {
                version: PROTOCOL_VERSION,
                id: req.id,
                result: None,
                error: Some(err),
            },
        }
    }

    fn method_hub_status(
        &self,
        params: &Value,
        hub_socket_path: &Path,
    ) -> Result<Value, RpcError> {
        let _: HubStatusParams = parse_dto(params)?;
        let roots: Vec<Value> = self
            .roots
            .values()
            .map(|slot| {
                let state = if slot.runtime.is_store_loaded() {
                    "loaded"
                } else {
                    "armed"
                };
                let has_active_lease = slot.runtime.has_active_view_leases()
                    || slot.runtime.has_active_attribution_lease();
                json!({
                    "root": slot.root_str(),
                    "state": state,
                    "last_lsn": slot.runtime.cached_last_lsn(),
                    "open_conflicts": slot.runtime.cached_open_conflicts(),
                    "idle_s": slot.last_activity.elapsed().as_secs(),
                    "compat_socket": slot.compat_socket_str(),
                    "has_active_lease": has_active_lease,
                })
            })
            .collect();
        Ok(json!({
            "version": PROTOCOL_VERSION,
            "pid": std::process::id(),
            "socket": hub_socket_path.display().to_string(),
            "idle_unload_s": self.config.idle_unload_s,
            "roots": roots,
        }))
    }

    fn method_hub_enroll(&mut self, params: &Value) -> Result<Value, RpcError> {
        let params: HubEnrollParams = parse_dto(params)?;
        if params.root.trim().is_empty() {
            return Err(invalid_params("hub_enroll requires a non-empty `root`", None));
        }
        // Whitespace is significant inside filesystem paths, so the enrollment
        // key is resolved from the verbatim request; trimming is reserved for
        // empty-input validation.
        let canonical = Path::new(&params.root)
            .canonicalize()
            .map_err(|err| RpcError {
                code: codes::NOT_ENROLLED.to_owned(),
                message: format!("root {} is not accessible: {err}", params.root),
                data: None,
            })?;
        if let Some(slot) = self.roots.get_mut(&canonical) {
            slot.last_activity = Instant::now();
        } else {
            sheaf_store::format::require_v2(&canonical)
                .map_err(|err| daemon_error_to_rpc(DaemonError::format(&canonical, err)))?;
            let mut runtime = Runtime::startup_headless(canonical.clone(), BackendChoice::Watcher)
                .map_err(daemon_error_to_rpc)?;
            runtime.set_external_stream_active(self.hub_subscribed_hint);
            let compat_server = match ControlServer::bind(&canonical) {
                Ok(server) => server,
                Err(err) => {
                    runtime.finish();
                    return Err(daemon_error_to_rpc(err));
                }
            };
            let slot = EnrolledRoot {
                canonical_root: canonical.clone(),
                runtime,
                compat_server,
                last_activity: Instant::now(),
            };
            self.roots.insert(canonical.clone(), slot);
        }

        let slot = self.roots.get(&canonical).expect("enrolled root present");
        let state = if slot.runtime.is_store_loaded() {
            "loaded"
        } else {
            "armed"
        };
        Ok(json!({
            "enrolled": true,
            "root": slot.root_str(),
            "state": state,
            "last_lsn": slot.runtime.cached_last_lsn(),
            "compat_socket": slot.compat_socket_str(),
        }))
    }

    fn method_hub_detach(&mut self, params: &Value) -> Result<Value, RpcError> {
        let params: HubDetachParams = parse_dto(params)?;
        if params.root.trim().is_empty() {
            return Err(invalid_params("hub_detach requires a non-empty `root`", None));
        }
        let Some(key) = self.lookup_enrolled_key(&params.root) else {
            return Err(RpcError {
                code: codes::NOT_ENROLLED.to_owned(),
                message: format!("root {:?} is not enrolled in hub", params.root),
                data: None,
            });
        };
        let slot = self.roots.remove(&key).expect("checked enrolled key");
        let root_str = slot.root_str();
        slot.shutdown_cleanly();
        Ok(json!({
            "detached": true,
            "root": root_str,
        }))
    }

    fn method_hub_subscribe(&mut self, params: &Value) -> Result<Value, RpcError> {
        let params: SubscribeParams = parse_dto(params)?;
        validate_subscribe_params(&params).map_err(|msg| invalid_params(msg, None))?;
        self.hub_subscribed_hint = true;
        for slot in self.roots.values_mut() {
            slot.runtime.set_external_stream_active(true);
        }
        Ok(json!({
            "subscribed": true,
            "roots": params.roots,
            "events": params.events,
            "since_lsn": params.since_lsn,
            "max_queue": MAX_SUBSCRIBER_QUEUE,
        }))
    }

    fn method_hub_shutdown(&mut self, params: &Value) -> Result<Value, RpcError> {
        let _: sheaf_protocol::dto::EmptyParams = parse_dto(params)?;
        self.request_shutdown();
        Ok(json!({
            "shutting_down": true,
            "roots": self.roots.len(),
        }))
    }

    fn method_undo_batch(
        &mut self,
        req_id: u64,
        params: &Value,
        conn_id: u64,
        fanout: &mut Vec<(PathBuf, StreamEvent)>,
    ) -> Result<Value, RpcError> {
        let batch: UndoBatchParams = parse_dto(params)?;
        if batch.operations.is_empty() {
            return Err(invalid_params(
                "undo_batch requires at least one operation",
                None,
            ));
        }

        let mut resolved_keys: Vec<PathBuf> = Vec::with_capacity(batch.operations.len());
        let mut seen_roots: BTreeSet<PathBuf> = BTreeSet::new();
        for (idx, op) in batch.operations.iter().enumerate() {
            if op.root.trim().is_empty() {
                return Err(invalid_params(
                    format!("undo_batch operation {idx} has empty `root`"),
                    Some(json!({ "index": idx, "root": op.root })),
                ));
            }
            let Some(key) = self.lookup_enrolled_key(&op.root) else {
                return Err(invalid_params(
                    format!(
                        "undo_batch operation {idx} targets unenrolled root {:?}",
                        op.root
                    ),
                    Some(json!({ "index": idx, "root": op.root })),
                ));
            };
            if !seen_roots.insert(key.clone()) {
                return Err(invalid_params(
                    format!(
                        "undo_batch cannot target duplicate root {} in one batch",
                        key.display()
                    ),
                    Some(json!({ "index": idx, "root": key.display().to_string() })),
                ));
            }
            resolved_keys.push(key);
        }

        let batch_dry_run = batch.dry_run.unwrap_or(false);
        let tagged_cid = hub_conn_id(conn_id);

        // Phase 1: Preflight every operation on every root with zero mutations applied.
        let mut preflight_results: Vec<Value> = Vec::with_capacity(batch.operations.len());
        let mut verified_tokens: Vec<Option<String>> = Vec::with_capacity(batch.operations.len());

        for (idx, (key, op)) in resolved_keys.iter().zip(batch.operations.iter()).enumerate() {
            let slot = self.roots.get_mut(key).expect("validated root key");
            slot.runtime
                .ensure_store_loaded()
                .map_err(daemon_error_to_rpc)?;
            slot.last_activity = Instant::now();

            let toggle = ToggleParams {
                sheets: op.sheets.clone(),
                chapter: op.chapter.clone(),
                op_group: op.op_group,
                path: op.path.clone(),
                all_actors: op.all_actors,
                actor: None,
                force: op.force,
                dry_run: Some(true),
                caller_actor: op.caller_actor.clone(),
                session: op.session.clone(),
                enforce_agent_policy: op.enforce_agent_policy,
                plan_token: None,
            };
            let preflight_req = Request::typed(req_id, "undo", &toggle)
                .map_err(|err| invalid_params(err.to_string(), None))?;
            let resp = slot.runtime.dispatch_with_conn(&preflight_req, Some(tagged_cid));
            slot.runtime.refresh_cached_store_summary();
            for ev in slot.runtime.drain_stream_events() {
                fanout.push((key.clone(), ev));
            }

            if let Some(err) = resp.error {
                return Err(RpcError {
                    code: err.code.clone(),
                    message: format!(
                        "undo_batch preflight failed on root {} (op {idx}): {}",
                        key.display(),
                        err.message
                    ),
                    data: Some(json!({
                        "index": idx,
                        "failing_root": key.display().to_string(),
                        "error": err,
                        "preflight_results": preflight_results,
                    })),
                });
            }

            let val = resp.result.unwrap_or(Value::Null);
            if let Some(block_reason) = preflight_block_reason(&val, op, &slot.runtime, batch_dry_run)
            {
                let code = if slot.runtime.stats().commit_uncertain
                    && val.get("empty").and_then(Value::as_bool) != Some(true)
                {
                    codes::STORE_COMMIT_UNCERTAIN
                } else {
                    codes::REJECTED
                };
                return Err(RpcError {
                    code: code.to_owned(),
                    message: format!(
                        "undo_batch preflight refused on root {} (op {idx}): {block_reason}",
                        key.display()
                    ),
                    data: Some(json!({
                        "index": idx,
                        "failing_root": key.display().to_string(),
                        "preflight": val,
                        "preflight_results": preflight_results,
                    })),
                });
            }

            let expected_token = val
                .get("plan_token")
                .and_then(Value::as_str)
                .map(str::to_owned);
            if let Some(ref provided_token) = op.plan_token {
                if expected_token.as_deref() != Some(provided_token.as_str()) {
                    return Err(RpcError {
                        code: codes::DRIFT.to_owned(),
                        message: format!(
                            "undo_batch preflight plan_token mismatch on root {} (op {idx}); nothing was written",
                            key.display()
                        ),
                        data: Some(json!({
                            "stale_plan": true,
                            "drift_side": "plan",
                            "index": idx,
                            "failing_root": key.display().to_string(),
                            "expected_plan_token": expected_token,
                            "provided_plan_token": provided_token,
                            "preflight": val,
                            "preflight_results": preflight_results,
                        })),
                    });
                }
            }

            verified_tokens.push(expected_token);
            preflight_results.push(val);
        }

        if batch_dry_run {
            let res = UndoBatchResult {
                dry_run: true,
                results: preflight_results,
                extra: BTreeMap::new(),
            };
            return serde_json::to_value(&res).map_err(|err| RpcError {
                code: codes::INTERNAL.to_owned(),
                message: err.to_string(),
                data: None,
            });
        }

        // Phase 2: Commit all operations sequentially under held WriterLocks.
        let mut commit_results: Vec<Value> = Vec::with_capacity(batch.operations.len());
        for (idx, ((key, op), token)) in resolved_keys
            .iter()
            .zip(batch.operations.iter())
            .zip(verified_tokens.into_iter())
            .enumerate()
        {
            let slot = self.roots.get_mut(key).expect("validated root key");
            slot.last_activity = Instant::now();
            let toggle = ToggleParams {
                sheets: op.sheets.clone(),
                chapter: op.chapter.clone(),
                op_group: op.op_group,
                path: op.path.clone(),
                all_actors: op.all_actors,
                actor: None,
                force: op.force,
                dry_run: Some(false),
                caller_actor: op.caller_actor.clone(),
                session: op.session.clone(),
                enforce_agent_policy: op.enforce_agent_policy,
                plan_token: token,
            };
            let commit_req = Request::typed(req_id, "undo", &toggle)
                .map_err(|err| invalid_params(err.to_string(), None))?;
            let resp = slot.runtime.dispatch_with_conn(&commit_req, Some(tagged_cid));
            slot.runtime.refresh_cached_store_summary();
            for ev in slot.runtime.drain_stream_events() {
                fanout.push((key.clone(), ev));
            }

            if let Some(err) = resp.error {
                return Err(RpcError {
                    code: err.code.clone(),
                    message: format!(
                        "undo_batch commit failed on root {} (op {idx}): {}",
                        key.display(),
                        err.message
                    ),
                    data: Some(json!({
                        "index": idx,
                        "failing_root": key.display().to_string(),
                        "error": err,
                        "committed_results": commit_results,
                    })),
                });
            }
            commit_results.push(resp.result.unwrap_or(Value::Null));
        }

        let res = UndoBatchResult {
            dry_run: false,
            results: commit_results,
            extra: BTreeMap::new(),
        };
        serde_json::to_value(&res).map_err(|err| RpcError {
            code: codes::INTERNAL.to_owned(),
            message: err.to_string(),
            data: None,
        })
    }

    fn resolve_batch_roots(&self, requested: Option<&[String]>) -> Result<Vec<PathBuf>, RpcError> {
        let Some(raw_roots) = requested else {
            return Ok(self.roots.keys().cloned().collect());
        };
        let mut keys = Vec::with_capacity(raw_roots.len());
        let mut seen = std::collections::BTreeSet::new();
        for raw in raw_roots {
            if raw.trim().is_empty() {
                return Err(invalid_params("root must not be empty", None));
            }
            let key = self.lookup_enrolled_key(raw).ok_or_else(|| RpcError {
                code: codes::NOT_ENROLLED.to_owned(),
                message: format!("root {raw:?} is not enrolled with this hub"),
                data: None,
            })?;
            if !seen.insert(key.clone()) {
                return Err(invalid_params(
                    format!("duplicate root {raw:?} in batch request"),
                    None,
                ));
            }
            keys.push(key);
        }
        Ok(keys)
    }

    /// Returns a strictly read-only snapshot across enrolled roots WITHOUT
    /// waking armed stores or bumping `slot.last_activity`.
    fn method_lsn_snapshot(&self, params: &Value) -> Result<Value, RpcError> {
        let params: LsnSnapshotParams = parse_dto(params)?;
        let keys = self.resolve_batch_roots(params.roots.as_deref())?;
        let mut roots = Vec::with_capacity(keys.len());
        for key in keys {
            let slot = self.roots.get(&key).expect("validated root key");
            let state = if slot.runtime.is_store_loaded() {
                "loaded"
            } else {
                "armed"
            };
            roots.push(LsnSnapshotEntry {
                root: slot.root_str(),
                state: state.to_owned(),
                last_lsn: slot.runtime.cached_last_lsn(),
                backend: slot.runtime.backend_name().to_owned(),
                pending_events: slot.runtime.pending_events_count(),
                open_conflicts: slot.runtime.cached_open_conflicts(),
                dirty_buffers_count: slot.runtime.dirty_buffers_count(),
                commit_uncertain: slot.runtime.commit_uncertain(),
            });
        }
        serde_json::to_value(LsnSnapshotResult { roots })
            .map_err(|err| invalid_params(err.to_string(), None))
    }

    /// Reconciles one or more enrolled roots in sequence without aborting
    /// remaining roots on per-root failure.
    fn method_reconcile_batch(
        &mut self,
        req_id: u64,
        params: &Value,
        fanout: &mut Vec<(PathBuf, StreamEvent)>,
    ) -> Result<Value, RpcError> {
        let params: ReconcileBatchParams = parse_dto(params)?;
        let keys = self.resolve_batch_roots(params.roots.as_deref())?;
        let mut roots = Vec::with_capacity(keys.len());
        for key in keys {
            let slot = self.roots.get_mut(&key).expect("validated root key");
            let root_str = slot.root_str();
            // `Store::open` runs startup recovery inside `ensure_store_loaded`:
            // an edit observed while the store was armed is committed there,
            // before the reconcile pass snapshots its own LSN and record
            // cursor. Preserve the pre-load LSN and WAL cursor so recovery
            // commits are accounted in the result and fanned out exactly once.
            let was_armed = !slot.runtime.is_store_loaded();
            let pre_load_lsn = slot.runtime.cached_last_lsn();
            let pre_load_records = slot.runtime.wal_record_count();
            if let Err(err) = slot.runtime.ensure_store_loaded() {
                roots.push(ReconcileBatchEntry {
                    root: root_str,
                    result: None,
                    error: Some(daemon_error_to_rpc(err)),
                });
                continue;
            }
            let recovery = if was_armed {
                slot.runtime
                    .committed_summary_since(pre_load_records, pre_load_lsn)
            } else {
                None
            };
            slot.last_activity = Instant::now();
            let rec_req = match Request::typed(req_id, "reconcile", &EmptyParams {}) {
                Ok(r) => r,
                Err(err) => {
                    roots.push(ReconcileBatchEntry {
                        root: root_str,
                        result: None,
                        error: Some(invalid_params(err.to_string(), None)),
                    });
                    continue;
                }
            };
            let resp = slot.runtime.dispatch_with_conn(&rec_req, None);
            slot.runtime.refresh_cached_store_summary();
            for ev in slot.runtime.drain_stream_events() {
                fanout.push((key.clone(), ev));
            }
            match (resp.result, resp.error) {
                (Some(val), None) => match serde_json::from_value::<ReconcileResult>(val) {
                    Ok(rec) => {
                        let rec = match recovery {
                            Some(summary) => {
                                let mut rec = rec;
                                rec.lsn_before = summary.lsn_before;
                                rec.commits += summary.commits;
                                let mut sheets = summary.committed_sheets;
                                sheets.append(&mut rec.committed_sheets);
                                rec.committed_sheets = sheets;
                                let mut groups = summary.committed_op_groups;
                                groups.append(&mut rec.committed_op_groups);
                                rec.committed_op_groups = groups;
                                rec
                            }
                            None => rec,
                        };
                        roots.push(ReconcileBatchEntry {
                            root: root_str,
                            result: Some(rec),
                            error: None,
                        })
                    }
                    Err(err) => roots.push(ReconcileBatchEntry {
                        root: root_str,
                        result: None,
                        error: Some(invalid_params(format!("invalid reconcile result: {err}"), None)),
                    }),
                },
                (_, Some(err)) => roots.push(ReconcileBatchEntry {
                    root: root_str,
                    result: None,
                    error: Some(err),
                }),
                (None, None) => roots.push(ReconcileBatchEntry {
                    root: root_str,
                    result: None,
                    error: Some(RpcError {
                        code: codes::INTERNAL.to_owned(),
                        message: "reconcile returned empty response".to_owned(),
                        data: None,
                    }),
                }),
            }
        }
        serde_json::to_value(ReconcileBatchResult { roots })
            .map_err(|err| invalid_params(err.to_string(), None))
    }

    fn dispatch_hub_forwarded(
        &mut self,
        req: &Request,
        params: &Value,
        conn_id: u64,
        fanout: &mut Vec<(PathBuf, StreamEvent)>,
    ) -> Result<Value, RpcError> {
        let Some(obj) = params.as_object() else {
            return Err(invalid_params(
                format!(
                    "method {:?} on hub socket requires a JSON object with `root`",
                    req.method
                ),
                None,
            ));
        };
        let Some(raw_root) = obj.get("root").and_then(Value::as_str) else {
            return Err(invalid_params(
                format!("method {:?} on hub socket requires string `root`", req.method),
                None,
            ));
        };
        let Some(key) = self.lookup_enrolled_key(raw_root) else {
            return Err(invalid_params(
                format!("root {raw_root:?} is not enrolled in hub"),
                Some(json!({ "root": raw_root })),
            ));
        };

        if req.method == "up" {
            return Err(hub_up_unsupported_error(&key));
        }

        let mut forwarded_obj = obj.clone();
        forwarded_obj.remove("root");
        let forwarded_req = Request {
            version: req.version,
            id: req.id,
            method: req.method.clone(),
            params: Value::Object(forwarded_obj),
        };

        let slot = self.roots.get_mut(&key).expect("validated root key");
        slot.runtime
            .ensure_store_loaded()
            .map_err(daemon_error_to_rpc)?;
        slot.last_activity = Instant::now();
        let resp = slot
            .runtime
            .dispatch_with_conn(&forwarded_req, Some(hub_conn_id(conn_id)));
        slot.runtime.refresh_cached_store_summary();
        for ev in slot.runtime.drain_stream_events() {
            fanout.push((key.clone(), ev));
        }

        match resp.error {
            Some(err) => Err(err),
            None => Ok(resp.result.unwrap_or(Value::Null)),
        }
    }
}

impl Drop for HubRuntime {
    fn drop(&mut self) {
        self.cleanup();
    }
}

/// Runs the user-level multiplexed hub daemon until shutdown.
pub fn run_hub(config: HubConfig) -> Result<(), DaemonError> {
    let hub = HubRuntime::startup(config)?;
    hub.run()
}

fn dispatch_compat_request(
    canonical_root: &Path,
    runtime: &mut Runtime,
    last_activity: &mut Instant,
    req: &Request,
    conn_id: u64,
    detach_requested: &mut bool,
) -> Response {
    match req.method.as_str() {
        "up" => {
            let err = hub_up_unsupported_error(canonical_root);
            Response::err(req.id, err.code, err.message, err.data)
        }
        "shutdown" => {
            *detach_requested = true;
            Response::ok(
                req.id,
                json!({
                    "root": canonical_root.display().to_string(),
                    "shutting_down": true,
                    "detached": true,
                }),
            )
        }
        "subscribe" => {
            let raw_params = if req.params.is_null() {
                json!({})
            } else {
                req.params.clone()
            };
            let params: SubscribeParams = match parse_dto(&raw_params) {
                Ok(p) => p,
                Err(err) => return Response::err(req.id, err.code, err.message, err.data),
            };
            if let Err(msg) = validate_subscribe_params(&params) {
                return Response::err(req.id, codes::INVALID_PARAMS, msg, None);
            }
            let root_str = canonical_root.display().to_string();
            let root_norm = normalize_root_path(&root_str);
            if let Some(ref req_roots) = params.roots {
                for r in req_roots {
                    if normalize_root_path(r) != root_norm {
                        return Response::err(
                            req.id,
                            codes::INVALID_PARAMS,
                            format!(
                                "compat socket for root {} cannot subscribe to foreign root {r:?}",
                                canonical_root.display()
                            ),
                            None,
                        );
                    }
                }
            }
            runtime.set_external_stream_active(true);
            let effective_roots = params.roots.unwrap_or_else(|| vec![root_str.clone()]);
            Response::ok(
                req.id,
                json!({
                    "subscribed": true,
                    "root": root_str,
                    "roots": effective_roots,
                    "events": params.events,
                    "since_lsn": params.since_lsn,
                    "max_queue": MAX_SUBSCRIBER_QUEUE,
                }),
            )
        }
        _ => {
            if let Err(err) = runtime.ensure_store_loaded() {
                let rpc = daemon_error_to_rpc(err);
                return Response::err(req.id, rpc.code, rpc.message, rpc.data);
            }
            *last_activity = Instant::now();
            let resp = runtime.dispatch_with_conn(req, Some(compat_conn_id(conn_id)));
            runtime.refresh_cached_store_summary();
            resp
        }
    }
}

fn preflight_block_reason(
    val: &Value,
    op: &sheaf_protocol::dto::UndoBatchOperation,
    runtime: &Runtime,
    batch_dry_run: bool,
) -> Option<String> {
    if val.get("can_apply").and_then(Value::as_bool) == Some(false) {
        return Some("dry-run reported `can_apply == false`".to_owned());
    }
    if val.get("refused").and_then(Value::as_bool) == Some(true) {
        return Some("dry-run reported `refused == true`".to_owned());
    }
    if val.get("blocked").and_then(Value::as_bool) == Some(true) {
        return Some("dry-run reported `blocked == true`".to_owned());
    }
    if val
        .get("hazards")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty())
    {
        return Some("dry-run reported unresolved hazards".to_owned());
    }
    if !op.force.unwrap_or(false)
        && val
            .get("dirty_buffer_hazards")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
    {
        return Some(
            "unsaved dirty editor buffer(s) would be clobbered (save or pass force)".to_owned(),
        );
    }
    if !batch_dry_run
        && runtime.stats().commit_uncertain
        && val.get("empty").and_then(Value::as_bool) != Some(true)
    {
        return Some("store commit state is uncertain; mutations are halted".to_owned());
    }
    None
}

fn hub_up_unsupported_error(root: &Path) -> RpcError {
    RpcError {
        code: codes::UNSUPPORTED.to_owned(),
        message: format!(
            "`sheafd hub` manages Watcher stores only; detach root {} (`hub_detach`) and start a dedicated `sheafd` daemon for FUSE/WinFsp mounts",
            root.display()
        ),
        data: Some(json!({
            "root": root.display().to_string(),
            "backend": "watcher",
            "hub_managed": true,
        })),
    }
}

fn parse_dto<'de, T: Deserialize<'de>>(params: &'de Value) -> Result<T, RpcError> {
    T::deserialize(params).map_err(|err| invalid_params(format!("invalid params: {err}"), None))
}

fn hub_conn_id(conn_id: u64) -> u64 {
    conn_id | HUB_CONN_TAG
}

fn compat_conn_id(conn_id: u64) -> u64 {
    conn_id & !HUB_CONN_TAG
}

fn flush_server_before_close(server: &mut ControlServer) {
    #[cfg(unix)]
    {
        let deadline = Instant::now() + Duration::from_millis(50);
        while server.has_pending_outbound() && Instant::now() < deadline {
            let _ = server.flush_outbound();
            if !server.has_pending_outbound() {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    #[cfg(windows)]
    {
        let _ = server;
        // Let any in-flight pipe worker thread finish writing its queued response
        // before `remove_socket()` signals shutdown on the acceptor/workers.
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread::JoinHandle;

    use sheaf_protocol::dto::{
        AttributionLeaseParams, ChapterParams, DirtyBuffersParams, EmptyParams, LogParams,
        StatusCompactResult, StatusParams, UndoBatchOperation, UndoBatchParams, UndoBatchResult,
        ViewParams,
    };
    use sheaf_protocol::{ClientError, PersistentClient, Subscriber};
    use tempfile::TempDir;

    fn init_store_at(root: &Path, files: &[(&str, &str)], settle_ms: u64) {
        for (rel, content) in files {
            let path = root.join(rel);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(path, content).unwrap();
        }
        let store = sheaf_store::store::Store::init(
            Arc::new(sheaf_store::fs::RealFs),
            root.to_path_buf(),
        )
        .unwrap();
        drop(store);
        std::fs::write(
            root.join(".sheaf").join("config.toml"),
            format!("[capture]\nsettle_ms = {settle_ms}\nreconcile_interval_s = 3600\n"),
        )
        .unwrap();
    }

    fn init_repo(files: &[(&str, &str)], settle_ms: u64) -> TempDir {
        let dir = TempDir::new().unwrap();
        init_store_at(dir.path(), files, settle_ms);
        dir
    }

    /// Dispatches one hub request on a `HubRuntime` under direct test control
    /// and returns its result payload (panics on an error response).
    fn dispatch_hub_rpc(
        hub: &mut HubRuntime,
        sock: &Path,
        id: u64,
        method: &str,
        params: Value,
    ) -> Value {
        let req = Request {
            version: PROTOCOL_VERSION,
            id,
            method: method.to_owned(),
            params,
        };
        let mut fanout = Vec::new();
        let resp = hub.dispatch_hub_request(&req, 1, sock, &mut fanout);
        assert!(resp.error.is_none(), "{resp:?}");
        resp.result.expect("ok response carries a result")
    }

    fn dispatch_lsn_snapshot(
        hub: &mut HubRuntime,
        sock: &Path,
        id: u64,
        roots: Option<Vec<String>>,
    ) -> LsnSnapshotResult {
        let val = dispatch_hub_rpc(hub, sock, id, "lsn_snapshot", json!({ "roots": roots }));
        serde_json::from_value(val).unwrap()
    }

    fn dispatch_reconcile_batch(
        hub: &mut HubRuntime,
        sock: &Path,
        id: u64,
        roots: Option<Vec<String>>,
    ) -> ReconcileBatchResult {
        let val =
            dispatch_hub_rpc(hub, sock, id, "reconcile_batch", json!({ "roots": roots }));
        serde_json::from_value(val).unwrap()
    }

    struct HubHandle {
        socket_path: PathBuf,
        shutdown: Arc<AtomicBool>,
        join: Option<JoinHandle<Result<(), DaemonError>>>,
    }

    impl HubHandle {
        fn start(config: HubConfig) -> Self {
            let socket_path = config.socket_path.clone();
            let hub = HubRuntime::startup(config).unwrap();
            let shutdown = hub.shutdown_handle();
            let join = std::thread::spawn(move || hub.run());
            Self {
                socket_path,
                shutdown,
                join: Some(join),
            }
        }

        fn client(&self) -> PersistentClient {
            PersistentClient::connect_path(&self.socket_path).unwrap()
        }

        fn stop(mut self) {
            if let Ok(mut client) = PersistentClient::connect_path(&self.socket_path) {
                let _: Result<Value, _> = client.call_method("shutdown", &EmptyParams {});
            } else {
                self.shutdown.store(true, Ordering::SeqCst);
            }
            if let Some(join) = self.join.take() {
                join.join().unwrap().unwrap();
            }
        }
    }

    impl Drop for HubHandle {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::SeqCst);
            if let Some(join) = self.join.take() {
                let _ = join.join();
            }
        }
    }

    fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if pred() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        pred()
    }

    fn collect_events_until(
        sub: &mut Subscriber,
        timeout: Duration,
        mut done: impl FnMut(&[StreamEvent]) -> bool,
    ) -> Vec<StreamEvent> {
        let mut out = Vec::new();
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if done(&out) {
                break;
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            match sub.next_event(Some(rem.min(Duration::from_millis(30)))).unwrap() {
                Some(ev) => out.push(ev),
                None => continue,
            }
        }
        out
    }

    #[test]
    fn hub_enroll_status_compat_forwarding_up_refusal_and_detach() {
        let repo_a = init_repo(&[("a.txt", "v1\n")], 10);
        let repo_b = init_repo(&[("b.txt", "v1\n")], 10);
        let not_enrolled = TempDir::new().unwrap();
        let sock_dir = TempDir::new().unwrap();
        #[cfg(unix)]
        let sock_path = sock_dir.path().join("hub-v2.sock");
        #[cfg(windows)]
        let sock_path = sock_dir.path().join("hub-v2.endpoint");

        // Stale socket cleanup on Unix.
        #[cfg(unix)]
        {
            let stale = std::os::unix::net::UnixListener::bind(&sock_path).unwrap();
            drop(stale);
            assert!(sock_path.exists());
        }

        let hub = HubHandle::start(HubConfig {
            socket_path: sock_path.clone(),
            initial_roots: vec![repo_a.path().to_path_buf()],
            idle_unload_s: 60,
        });

        // Another hub attempting to bind the same live socket must fail with SocketOccupied.
        assert!(matches!(
            HubRuntime::startup(HubConfig {
                socket_path: sock_path.clone(),
                initial_roots: Vec::new(),
                idle_unload_s: 60,
            }),
            Err(DaemonError::SocketOccupied { .. })
        ));

        let mut client = hub.client();
        let st: Value = client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        assert_eq!(st["version"], json!(PROTOCOL_VERSION));
        assert_eq!(st["idle_unload_s"], json!(60));
        assert_eq!(st["roots"].as_array().unwrap().len(), 1);
        let canon_a = repo_a.path().canonicalize().unwrap();
        let canon_b = repo_b.path().canonicalize().unwrap();
        assert_eq!(st["roots"][0]["root"], json!(canon_a.display().to_string()));
        assert_eq!(st["roots"][0]["state"], json!("loaded"));
        assert_eq!(st["roots"][0]["open_conflicts"], json!(0));
        assert_eq!(st["roots"][0]["has_active_lease"], json!(false));

        // Enrolling an unenrolled directory fails with NOT_ENROLLED.
        let err_not_enrolled = client
            .call_method::<_, Value>(
                "hub_enroll",
                &HubEnrollParams::new(not_enrolled.path().display().to_string()),
            )
            .unwrap_err();
        assert!(matches!(
            err_not_enrolled,
            ClientError::Rpc(ref r) if r.code == codes::NOT_ENROLLED
        ));

        // Enroll repo_b (and check idempotent re-enroll).
        let enrolled_b: Value = client
            .call_method(
                "hub_enroll",
                &HubEnrollParams::new(repo_b.path().display().to_string()),
            )
            .unwrap();
        assert_eq!(enrolled_b["enrolled"], json!(true));
        assert_eq!(enrolled_b["state"], json!("loaded"));
        assert_eq!(enrolled_b["root"], json!(canon_b.display().to_string()));

        let enrolled_b_again: Value = client
            .call_method(
                "hub_enroll",
                &HubEnrollParams::new(repo_b.path().display().to_string()),
            )
            .unwrap();
        assert_eq!(enrolled_b_again["enrolled"], json!(true));

        let st2: Value = client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        assert_eq!(st2["roots"].as_array().unwrap().len(), 2);

        // Per-root compat socket routes status/chapter and refuses `up`.
        let mut compat_a = PersistentClient::connect(repo_a.path()).unwrap();
        let compat_status = compat_a
            .status(&StatusParams {
                compact: Some(true),
            })
            .unwrap();
        assert!(compat_status.enrolled);
        assert_eq!(compat_status.backend, "watcher");
        let sheaf_protocol::ChapterResult::Stamp { chapter, .. } =
            compat_a.chapter(&ChapterParams::new("compat-cp")).unwrap()
        else { panic!("expected a stamp") };
        assert_eq!(chapter.label, "compat-cp");

        let compat_up_err = compat_a
            .call_method::<_, Value>("up", &EmptyParams {})
            .unwrap_err();
        assert!(matches!(
            compat_up_err,
            ClientError::Rpc(ref r) if r.code == codes::UNSUPPORTED
        ));

        // Forwarded RPCs over central hub socket (`params.root`) work and refuse `up` / missing root.
        let fwd_status: StatusCompactResult = client
            .call_method(
                "status",
                &json!({ "root": repo_b.path().display().to_string(), "compact": true }),
            )
            .unwrap();
        assert_eq!(fwd_status.root, canon_b.display().to_string());
        let fwd_up_err = client
            .call_method::<_, Value>("up", &json!({ "root": repo_b.path().display().to_string() }))
            .unwrap_err();
        assert!(matches!(
            fwd_up_err,
            ClientError::Rpc(ref r) if r.code == codes::UNSUPPORTED
        ));
        let fwd_missing_root = client
            .call_method::<_, Value>("status", &json!({}))
            .unwrap_err();
        assert!(matches!(
            fwd_missing_root,
            ClientError::Rpc(ref r) if r.code == codes::INVALID_PARAMS
        ));

        // `shutdown` on compat socket detaches ONLY repo_a without stopping hub or repo_b.
        let shut_a: Value = compat_a.call_method("shutdown", &EmptyParams {}).unwrap();
        assert_eq!(shut_a["detached"], json!(true));
        drop(compat_a);

        assert!(wait_until(Duration::from_secs(2), || {
            let st: Value = client
                .call_method("hub_status", &HubStatusParams::default())
                .unwrap();
            st["roots"].as_array().unwrap().len() == 1
        }));
        assert!(sheaf_protocol::probe_endpoint_absent(repo_a.path()));

        // `hub_detach` detaches repo_b cleanly.
        let det_b: Value = client
            .call_method(
                "hub_detach",
                &HubDetachParams::new(repo_b.path().display().to_string()),
            )
            .unwrap();
        assert_eq!(det_b["detached"], json!(true));
        assert!(sheaf_protocol::probe_endpoint_absent(repo_b.path()));

        let st_empty: Value = client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        assert_eq!(st_empty["roots"].as_array().unwrap().len(), 0);

        drop(client);
        hub.stop();
        assert!(!sock_path.exists());
    }

    #[test]
    fn runtime_idle_unload_respects_leases_and_pending_work() {
        let repo = init_repo(&[("a.txt", "v1\n")], 10);
        let mut rt =
            Runtime::startup_headless(repo.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        assert!(rt.is_store_loaded());
        assert!(!rt.has_pending_work());
        assert!(!rt.has_active_view_leases());
        assert!(!rt.has_active_attribution_lease());

        // Active attribution lease blocks unload.
        let lease_res: Value = rt
            .dispatch(&Request::typed(
                1,
                "attribution_lease",
                &AttributionLeaseParams {
                    action: "begin".into(),
                    actor: Some("agent/test".into()),
                    ttl_s: Some(60),
                    ..AttributionLeaseParams::new("begin")
                },
            ).unwrap())
            .into_typed()
            .unwrap()
            .unwrap();
        let lease_id = lease_res["lease_id"].as_str().unwrap().to_owned();
        assert!(rt.has_active_attribution_lease());
        assert!(!rt.unload_store_for_idle());
        assert!(rt.is_store_loaded());
        rt.dispatch(&Request::typed(
            2,
            "attribution_lease",
            &AttributionLeaseParams {
                lease_id: Some(lease_id),
                ..AttributionLeaseParams::new("cancel")
            },
        ).unwrap());
        assert!(!rt.has_active_attribution_lease());

        // Active view lease blocks unload.
        rt.dispatch(&Request::typed(
            3,
            "view",
            &ViewParams {
                name: Some("worker-lease".into()),
                no_git_worktree: Some(true),
                lease_ttl_s: Some(60),
                ..ViewParams::new("spawn")
            },
        ).unwrap());
        assert!(rt.has_active_view_leases());
        assert!(!rt.unload_store_for_idle());
        rt.dispatch(&Request::typed(
            4,
            "view",
            &ViewParams {
                name: Some("worker-lease".into()),
                force: Some(true),
                ..ViewParams::new("drop")
            },
        ).unwrap());
        assert!(!rt.has_active_view_leases());

        // Dirty editor buffers block unload.
        rt.dispatch(&Request::typed(
            5,
            "dirty_buffers",
            &DirtyBuffersParams::new("sess-1", vec!["a.txt".into()]),
        ).unwrap());
        assert!(rt.has_pending_work());
        assert!(!rt.unload_store_for_idle());
        rt.dispatch(&Request::typed(
            6,
            "dirty_buffers",
            &DirtyBuffersParams::new("sess-1", vec![]),
        ).unwrap());
        assert!(!rt.has_pending_work());

        let lsn_before = rt.cached_last_lsn();
        assert!(rt.unload_store_for_idle());
        assert!(!rt.is_store_loaded());
        assert_eq!(rt.cached_last_lsn(), lsn_before);
        // Idle poll when nothing changed keeps Store unloaded!
        rt.poll_git_state();
        rt.poll_capture_and_maintenance(Duration::ZERO).unwrap();
        assert!(!rt.is_store_loaded());

        // File edit while unloaded triggers reload and commits cleanly.
        std::fs::write(repo.path().join("a.txt"), "v2-unloaded\n").unwrap();
        assert!(wait_until(Duration::from_secs(2), || {
            rt.poll_capture_and_maintenance(Duration::ZERO).unwrap();
            rt.is_store_loaded() && rt.cached_last_lsn() > lsn_before && !rt.has_pending_work()
        }));

        assert!(
            rt.unload_store_for_idle(),
            "unload failed: loaded={}, pending={}, active_view_lease={}, active_attr_lease={}, watcher_pending={}",
            rt.is_store_loaded(),
            rt.has_pending_work(),
            rt.has_active_view_leases(),
            rt.has_active_attribution_lease(),
            rt.watcher_pending_count(),
        );
        assert!(!rt.is_store_loaded());
        // Calling finish while unloaded must not panic.
        rt.finish();
    }

    #[test]
    fn hub_idle_unload_armed_and_transparent_reload_on_file_edit_and_rpc() {
        let repo = init_repo(&[("a.txt", "v1\n")], 10);
        let sock_dir = TempDir::new().unwrap();
        #[cfg(unix)]
        let sock_path = sock_dir.path().join("hub-idle.sock");
        #[cfg(windows)]
        let sock_path = sock_dir.path().join("hub-idle.endpoint");

        let hub = HubHandle::start(HubConfig {
            socket_path: sock_path,
            initial_roots: vec![repo.path().to_path_buf()],
            idle_unload_s: 1,
        });

        let mut client = hub.client();
        assert!(wait_until(Duration::from_secs(4), || {
            let st: Value = client
                .call_method("hub_status", &HubStatusParams::default())
                .unwrap();
            st["roots"][0]["state"] == json!("armed")
        }));
        let armed_st: Value = client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        let lsn_armed = armed_st["roots"][0]["last_lsn"].as_u64().unwrap();
        // Querying hub_status itself must keep the store in "armed".
        assert_eq!(armed_st["roots"][0]["state"], json!("armed"));

        // Edit file on disk while store is armed -> hub detects via watcher, reloads, and commits!
        std::fs::write(repo.path().join("a.txt"), "v2-while-armed\n").unwrap();
        assert!(wait_until(Duration::from_secs(4), || {
            let st: Value = client
                .call_method("hub_status", &HubStatusParams::default())
                .unwrap();
            st["roots"][0]["last_lsn"].as_u64().unwrap() > lsn_armed
        }));

        // Wait for it to return to "armed" again, then send compat RPC -> transparent reload!
        assert!(wait_until(Duration::from_secs(4), || {
            let st: Value = client
                .call_method("hub_status", &HubStatusParams::default())
                .unwrap();
            st["roots"][0]["state"] == json!("armed")
        }));
        let mut compat = PersistentClient::connect(repo.path()).unwrap();
        let log_res = compat
            .log(&LogParams {
                limit: Some(50),
                ..Default::default()
            })
            .unwrap();
        assert!(log_res.total >= 2);
        let st_reloaded: Value = client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        assert_eq!(st_reloaded["roots"][0]["state"], json!("loaded"));

        // Wait to disarm once more and stop hub cleanly while root is "armed".
        assert!(wait_until(Duration::from_secs(4), || {
            let st: Value = client
                .call_method("hub_status", &HubStatusParams::default())
                .unwrap();
            st["roots"][0]["state"] == json!("armed")
        }));
        drop(compat);
        drop(client);
        hub.stop();
    }

    #[test]
    fn multi_root_subscribe_filtering_and_compat_subscribe() {
        let repo_a = init_repo(&[("a.txt", "v1\n")], 10);
        let repo_b = init_repo(&[("b.txt", "v1\n")], 10);
        let sock_dir = TempDir::new().unwrap();
        #[cfg(unix)]
        let sock_path = sock_dir.path().join("hub-sub.sock");
        #[cfg(windows)]
        let sock_path = sock_dir.path().join("hub-sub.endpoint");

        let hub = HubHandle::start(HubConfig {
            socket_path: sock_path.clone(),
            initial_roots: vec![repo_a.path().to_path_buf(), repo_b.path().to_path_buf()],
            idle_unload_s: 60,
        });

        let canon_a = repo_a.path().canonicalize().unwrap().display().to_string();
        let canon_b = repo_b.path().canonicalize().unwrap().display().to_string();

        // Compat socket refuses subscribing to a foreign root.
        let bad_compat_sub = PersistentClient::connect(repo_b.path())
            .unwrap()
            .subscribe(&SubscribeParams {
                roots: Some(vec![canon_a.clone()]),
                events: None,
                since_lsn: None,
            });
        assert!(matches!(
            bad_compat_sub,
            Err(ClientError::Rpc(ref r)) if r.code == codes::INVALID_PARAMS
        ));

        let (_r1, mut sub_all) = hub
            .client()
            .subscribe(&SubscribeParams::default())
            .unwrap();
        let (_r2, mut sub_a_sheets) = hub
            .client()
            .subscribe(&SubscribeParams {
                roots: Some(vec![format!("{canon_a}/")]),
                events: Some(vec!["sheet".into()]),
                since_lsn: None,
            })
            .unwrap();
        let (_r3, mut sub_compat_b) = PersistentClient::connect(repo_b.path())
            .unwrap()
            .subscribe(&SubscribeParams::default())
            .unwrap();

        let mut rpc = hub.client();
        rpc.call_method::<_, Value>(
            "chapter",
            &json!({ "root": repo_a.path().display().to_string(), "label": "ch-a" }),
        )
        .unwrap();
        rpc.call_method::<_, Value>(
            "chapter",
            &json!({ "root": repo_b.path().display().to_string(), "label": "ch-b" }),
        )
        .unwrap();

        std::fs::write(repo_a.path().join("a.txt"), "v2-a\n").unwrap();
        std::fs::write(repo_b.path().join("b.txt"), "v2-b\n").unwrap();

        let all_evs = collect_events_until(&mut sub_all, Duration::from_secs(3), |evs| {
            let has_a_ch = evs
                .iter()
                .any(|e| e.event == "chapter_open" && e.root.as_deref() == Some(&canon_a));
            let has_b_ch = evs
                .iter()
                .any(|e| e.event == "chapter_open" && e.root.as_deref() == Some(&canon_b));
            let has_a_sh = evs
                .iter()
                .any(|e| e.event == "sheet" && e.root.as_deref() == Some(&canon_a));
            let has_b_sh = evs
                .iter()
                .any(|e| e.event == "sheet" && e.root.as_deref() == Some(&canon_b));
            has_a_ch && has_b_ch && has_a_sh && has_b_sh
        });
        assert!(
            all_evs.iter().any(|e| e.event == "sheet" && e.root.as_deref() == Some(&canon_a))
                && all_evs.iter().any(|e| e.event == "sheet" && e.root.as_deref() == Some(&canon_b)),
            "expected multi-root events in sub_all: {all_evs:?}"
        );

        let a_evs = collect_events_until(&mut sub_a_sheets, Duration::from_secs(2), |evs| {
            evs.iter().any(|e| e.event == "sheet")
        });
        assert!(!a_evs.is_empty());
        assert!(
            a_evs
                .iter()
                .all(|e| e.event == "sheet" && e.root.as_deref() == Some(&canon_a)),
            "filtered sub_a_sheets leaked unexpected events: {a_evs:?}"
        );

        let b_evs = collect_events_until(&mut sub_compat_b, Duration::from_secs(2), |evs| {
            evs.iter().any(|e| e.event == "chapter_open")
                && evs.iter().any(|e| e.event == "sheet")
        });
        assert!(!b_evs.is_empty());
        assert!(
            b_evs
                .iter()
                .all(|e| e.root.as_deref() == Some(&canon_b)),
            "compat subscriber on repo_b leaked foreign root events: {b_evs:?}"
        );

        drop(rpc);
        drop(sub_all);
        drop(sub_a_sheets);
        drop(sub_compat_b);
        hub.stop();
    }

    #[test]
    fn undo_batch_preflight_abort_and_atomic_multi_root_commit() {
        let repo_a = init_repo(&[("a.txt", "v1\n")], 10);
        let repo_b = init_repo(&[("b.txt", "v1\n")], 10);
        let unenrolled = init_repo(&[("c.txt", "v1\n")], 10);
        let sock_dir = TempDir::new().unwrap();
        #[cfg(unix)]
        let sock_path = sock_dir.path().join("hub-batch.sock");
        #[cfg(windows)]
        let sock_path = sock_dir.path().join("hub-batch.endpoint");

        let hub = HubHandle::start(HubConfig {
            socket_path: sock_path,
            initial_roots: vec![repo_a.path().to_path_buf(), repo_b.path().to_path_buf()],
            idle_unload_s: 60,
        });

        let mut client = hub.client();
        let (_r, mut sub) = hub
            .client()
            .subscribe(&SubscribeParams {
                events: Some(vec!["undo".into()]),
                ..Default::default()
            })
            .unwrap();

        // Stamp chapters and capture edits on both enrolled roots.
        let sheaf_protocol::ChapterResult::Stamp { chapter: chap_a, .. } = client
            .call_method(
                "chapter",
                &json!({ "root": repo_a.path().display().to_string(), "label": "work-a" }),
            )
            .unwrap() else { panic!("expected a stamp") };
        let sheaf_protocol::ChapterResult::Stamp { chapter: chap_b, .. } = client
            .call_method(
                "chapter",
                &json!({ "root": repo_b.path().display().to_string(), "label": "work-b" }),
            )
            .unwrap() else { panic!("expected a stamp") };
        std::fs::write(repo_a.path().join("a.txt"), "v2\n").unwrap();
        std::fs::write(repo_b.path().join("b.txt"), "v2\n").unwrap();
        let rec_a: sheaf_protocol::dto::ReconcileResult = client
            .call_method(
                "reconcile",
                &json!({ "root": repo_a.path().display().to_string() }),
            )
            .unwrap();
        let rec_b: sheaf_protocol::dto::ReconcileResult = client
            .call_method(
                "reconcile",
                &json!({ "root": repo_b.path().display().to_string() }),
            )
            .unwrap();
        // The background watcher (10ms settle) may auto-commit one root while
        // the other root's reconcile is in flight (especially under emulation),
        // so assert each root advanced past its stamped chapter LSN rather than
        // requiring `reconcile` itself to have been the committing pass.
        assert!(
            rec_a.last_lsn > chap_a.lsn,
            "expected repo_a LSN ({}) to advance past work-a chapter ({})",
            rec_a.last_lsn,
            chap_a.lsn
        );
        assert!(
            rec_b.last_lsn > chap_b.lsn,
            "expected repo_b LSN ({}) to advance past work-b chapter ({})",
            rec_b.last_lsn,
            chap_b.lsn
        );
        let lsn_a_before = rec_a.last_lsn;
        let lsn_b_before = rec_b.last_lsn;

        // 1. Validation failures: empty batch, unenrolled root, duplicate root.
        let empty_err = client.undo_batch(&UndoBatchParams::new(vec![])).unwrap_err();
        assert!(matches!(
            empty_err,
            ClientError::Rpc(ref r) if r.code == codes::INVALID_PARAMS
        ));

        let un_err = client
            .undo_batch(&UndoBatchParams::new(vec![UndoBatchOperation::new(
                unenrolled.path().display().to_string(),
            )]))
            .unwrap_err();
        assert!(matches!(
            un_err,
            ClientError::Rpc(ref r) if r.code == codes::INVALID_PARAMS
        ));

        let dup_err = client
            .undo_batch(&UndoBatchParams::new(vec![
                UndoBatchOperation {
                    chapter: Some("work-a".into()),
                    ..UndoBatchOperation::new(repo_a.path().display().to_string())
                },
                UndoBatchOperation {
                    chapter: Some("work-a".into()),
                    ..UndoBatchOperation::new(format!("{}/", repo_a.path().display()))
                },
            ]))
            .unwrap_err();
        assert!(matches!(
            dup_err,
            ClientError::Rpc(ref r) if r.code == codes::INVALID_PARAMS
        ));

        // 2. Preflight abort: op 0 on repo_a is valid, op 1 on repo_b targets unknown chapter ->
        //    ZERO mutations applied to repo_a!
        let abort_unknown_err = client
            .undo_batch(&UndoBatchParams::new(vec![
                UndoBatchOperation {
                    chapter: Some("work-a".into()),
                    ..UndoBatchOperation::new(repo_a.path().display().to_string())
                },
                UndoBatchOperation {
                    chapter: Some("does-not-exist".into()),
                    ..UndoBatchOperation::new(repo_b.path().display().to_string())
                },
            ]))
            .unwrap_err();
        assert!(matches!(
            abort_unknown_err,
            ClientError::Rpc(ref r) if r.code == codes::INVALID_PARAMS
        ));
        assert_eq!(
            std::fs::read_to_string(repo_a.path().join("a.txt")).unwrap(),
            "v2\n"
        );
        let st_a_after_abort: StatusCompactResult = client
            .call_method(
                "status",
                &json!({ "root": repo_a.path().display().to_string(), "compact": true }),
            )
            .unwrap();
        assert_eq!(st_a_after_abort.last_lsn, lsn_a_before);

        // 3. Preflight abort on dirty buffer hazard on repo_b without `force` -> repo_a untouched!
        client
            .call_method::<_, Value>(
                "dirty_buffers",
                &json!({
                    "root": repo_b.path().display().to_string(),
                    "session": "ed-1",
                    "paths": ["b.txt"],
                }),
            )
            .unwrap();
        let abort_dirty_err = client
            .undo_batch(&UndoBatchParams::new(vec![
                UndoBatchOperation {
                    chapter: Some("work-a".into()),
                    ..UndoBatchOperation::new(repo_a.path().display().to_string())
                },
                UndoBatchOperation {
                    chapter: Some("work-b".into()),
                    ..UndoBatchOperation::new(repo_b.path().display().to_string())
                },
            ]))
            .unwrap_err();
        assert!(matches!(
            abort_dirty_err,
            ClientError::Rpc(ref r) if r.code == codes::REJECTED
        ));
        assert_eq!(
            std::fs::read_to_string(repo_a.path().join("a.txt")).unwrap(),
            "v2\n"
        );
        client
            .call_method::<_, Value>(
                "dirty_buffers",
                &json!({
                    "root": repo_b.path().display().to_string(),
                    "session": "ed-1",
                    "paths": [],
                }),
            )
            .unwrap();

        // 4. Preflight abort on stale caller `plan_token` -> repo_a untouched!
        let abort_tok_err = client
            .undo_batch(&UndoBatchParams::new(vec![
                UndoBatchOperation {
                    chapter: Some("work-a".into()),
                    ..UndoBatchOperation::new(repo_a.path().display().to_string())
                },
                UndoBatchOperation {
                    chapter: Some("work-b".into()),
                    plan_token: Some("tplan-0000000000000000-0000000000000000".into()),
                    ..UndoBatchOperation::new(repo_b.path().display().to_string())
                },
            ]))
            .unwrap_err();
        assert!(matches!(
            abort_tok_err,
            ClientError::Rpc(ref r) if r.code == codes::DRIFT
        ));
        assert_eq!(
            std::fs::read_to_string(repo_a.path().join("a.txt")).unwrap(),
            "v2\n"
        );

        // 5. Dry-run returns plan_tokens without mutating either root.
        let dry_res: UndoBatchResult = client
            .undo_batch(&UndoBatchParams {
                operations: vec![
                    UndoBatchOperation {
                        chapter: Some("work-a".into()),
                        ..UndoBatchOperation::new(repo_a.path().display().to_string())
                    },
                    UndoBatchOperation {
                        chapter: Some("work-b".into()),
                        ..UndoBatchOperation::new(repo_b.path().display().to_string())
                    },
                ],
                dry_run: Some(true),
            })
            .unwrap();
        assert!(dry_res.dry_run);
        assert_eq!(dry_res.results.len(), 2);
        let tok_a = dry_res.results[0]["plan_token"].as_str().unwrap().to_owned();
        let tok_b = dry_res.results[1]["plan_token"].as_str().unwrap().to_owned();
        assert_eq!(
            std::fs::read_to_string(repo_a.path().join("a.txt")).unwrap(),
            "v2\n"
        );
        assert_eq!(
            std::fs::read_to_string(repo_b.path().join("b.txt")).unwrap(),
            "v2\n"
        );

        // 6. Commit with verified plan_tokens mutates BOTH roots and emits stream events.
        let commit_res: UndoBatchResult = client
            .undo_batch(&UndoBatchParams {
                operations: vec![
                    UndoBatchOperation {
                        chapter: Some("work-a".into()),
                        plan_token: Some(tok_a),
                        ..UndoBatchOperation::new(repo_a.path().display().to_string())
                    },
                    UndoBatchOperation {
                        chapter: Some("work-b".into()),
                        plan_token: Some(tok_b),
                        ..UndoBatchOperation::new(repo_b.path().display().to_string())
                    },
                ],
                dry_run: Some(false),
            })
            .unwrap();
        assert!(!commit_res.dry_run);
        assert_eq!(commit_res.results.len(), 2);
        assert_eq!(
            std::fs::read_to_string(repo_a.path().join("a.txt")).unwrap(),
            "v1\n"
        );
        assert_eq!(
            std::fs::read_to_string(repo_b.path().join("b.txt")).unwrap(),
            "v1\n"
        );

        let st_a_after: StatusCompactResult = client
            .call_method(
                "status",
                &json!({ "root": repo_a.path().display().to_string(), "compact": true }),
            )
            .unwrap();
        let st_b_after: StatusCompactResult = client
            .call_method(
                "status",
                &json!({ "root": repo_b.path().display().to_string(), "compact": true }),
            )
            .unwrap();
        assert!(st_a_after.last_lsn > lsn_a_before);
        assert!(st_b_after.last_lsn > lsn_b_before);

        let undo_evs = collect_events_until(&mut sub, Duration::from_secs(2), |evs| evs.len() >= 2);
        assert_eq!(undo_evs.len(), 2, "expected 2 undo stream events: {undo_evs:?}");

        drop(sub);
        drop(client);
        hub.stop();
    }

    #[test]
    fn hub_capture_poll_backs_off_on_commit_uncertain() {
        let hub_dir = TempDir::new().unwrap();
        let repo = init_repo(&[("a.txt", "v1
")], 5);
        let mut hub = HubRuntime::startup(HubConfig {
            socket_path: hub_dir.path().join("hub-backoff.sock"),
            initial_roots: vec![repo.path().to_path_buf()],
            idle_unload_s: 60,
        })
        .unwrap();

        let key = hub.roots.keys().next().unwrap().clone();
        {
            let slot = hub.roots.get_mut(&key).unwrap();
            slot.runtime.stats_mut().commit_uncertain = true;
        }
        // The test owns the hub reactor: pump it during the handshake.
        let socket = hub_dir.path().join("hub-backoff.sock");
        let subscriber = std::thread::spawn(move || {
            PersistentClient::connect_path(&socket).unwrap()
                .subscribe(&SubscribeParams::default()).unwrap().1
        });
        while !subscriber.is_finished() {
            hub.step().unwrap();
            std::thread::yield_now();
        }
        let mut sub = subscriber.join().unwrap();

        std::fs::write(repo.path().join("a.txt"), "v2
").unwrap();
        // Wait for the watcher settle window (5 ms) so the upsert is ready to fire.
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            hub.step().unwrap();
            if hub.roots.get(&key).unwrap().runtime.stats().events_deferred > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        let deferred_after_first = hub.roots.get(&key).unwrap().runtime.stats().events_deferred;
        assert_eq!(
            deferred_after_first, 1,
            "first failing capture should record one deferred attempt"
        );

        // Degradation: the failed poll returns before the maintenance pass's
        // internal health check, so the hub must evaluate the health snapshot
        // itself after updating the retry state and fan the transition out to
        // the hub subscriber.
        let degraded = collect_events_until(&mut sub, Duration::from_secs(2), |evs| {
            evs.iter().any(|e| {
                e.event == "store_health_changed"
                    && e.data["poll_backing_off"] == json!(true)
            })
        });
        assert!(
            degraded.iter().any(|e| {
                e.event == "store_health_changed"
                    && e.data["poll_backing_off"] == json!(true)
                    && e.data["previous_poll_backing_off"] == json!(false)
            }),
            "failed capture poll should notify the subscriber: {degraded:?}"
        );

        assert!(
            hub.roots
                .get(&key)
                .unwrap()
                .runtime
                .poll_retry
                .is_backing_off(Instant::now()),
            "hub root should enter backoff after capture poll failure"
        );

        // Immediate repeated steps inside the 50 ms backoff window must skip
        // polling the wedged root instead of spinning.
        for _ in 0..10 {
            hub.step().unwrap();
        }
        assert_eq!(
            hub.roots.get(&key).unwrap().runtime.stats().events_deferred,
            1,
            "steps during backoff window must not re-poll failing root"
        );

        // Once the initial 50 ms backoff expires, the next step retries once
        // and doubles the backoff window to 100 ms.
        std::thread::sleep(Duration::from_millis(60));
        hub.step().unwrap();
        assert_eq!(
            hub.roots.get(&key).unwrap().runtime.stats().events_deferred,
            2,
            "next step after backoff expires should attempt one retry"
        );
        let rem = hub
            .roots
            .get(&key)
            .unwrap()
            .runtime
            .poll_retry
            .remaining(Instant::now())
            .expect("second failure should schedule a doubled backoff");
        assert!(
            rem > Duration::from_millis(50),
            "second backoff should exceed initial 50 ms (got {rem:?})"
        );

        // Recovery: clear the latch, let the doubled backoff expire, and step.
        // The poll now succeeds, commits the retained capture, resets the
        // backoff, and the hub must emit the recovery transition.
        hub.roots
            .get_mut(&key)
            .unwrap()
            .runtime
            .stats_mut()
            .commit_uncertain = false;
        std::thread::sleep(rem + Duration::from_millis(40));
        hub.step().unwrap();
        let recovered = collect_events_until(&mut sub, Duration::from_secs(2), |evs| {
            evs.iter().any(|e| {
                e.event == "store_health_changed"
                    && e.data["poll_backing_off"] == json!(false)
            })
                && evs.iter().any(|e| e.event == "sheet")
        });
        assert!(
            recovered.iter().any(|e| {
                e.event == "store_health_changed"
                    && e.data["poll_backing_off"] == json!(false)
                    && e.data["previous_poll_backing_off"] == json!(true)
            }),
            "recovered poll should notify the subscriber: {recovered:?}"
        );
        assert!(
            recovered.iter().any(|e| e.event == "sheet"),
            "recovered poll should commit the retained capture: {recovered:?}"
        );

        drop(sub);
        hub.finish();
    }

    #[test]
    fn hub_lsn_snapshot_keeps_armed_idle_and_reconcile_batch_and_health_event() {
        let hub_dir = TempDir::new().unwrap();
        let repo_a = init_repo(&[("a.txt", "a0\n")], 5);
        let repo_b = init_repo(&[("b.txt", "b0\n")], 5);
        let sock = hub_dir.path().join("hub-wave4.sock");
        let mut hub = HubRuntime::startup(HubConfig {
            socket_path: sock.clone(),
            initial_roots: vec![repo_a.path().to_path_buf(), repo_b.path().to_path_buf()],
            idle_unload_s: 60,
        })
        .unwrap();

        let key_a = repo_a.path().canonicalize().unwrap();
        let key_b = repo_b.path().canonicalize().unwrap();

        // Unload repo_a into `armed` and backdate last_activity.
        let old_ts = Instant::now() - Duration::from_secs(30);
        {
            let slot_a = hub.roots.get_mut(&key_a).unwrap();
            assert!(slot_a.runtime.unload_store_for_idle());
            assert!(!slot_a.runtime.is_store_loaded());
            slot_a.last_activity = old_ts;
        }

        // lsn_snapshot must NOT wake armed repo_a or bump slot.last_activity.
        let mut fanout = Vec::new();
        let snap_req = Request::typed(1, "lsn_snapshot", &LsnSnapshotParams::default()).unwrap();
        let snap_resp = hub.dispatch_hub_request(&snap_req, 1, &sock, &mut fanout);
        assert!(snap_resp.error.is_none(), "{snap_resp:?}");
        let snap: LsnSnapshotResult = serde_json::from_value(snap_resp.result.unwrap()).unwrap();
        assert_eq!(snap.roots.len(), 2);
        let entry_a = snap.roots.iter().find(|r| r.root == key_a.display().to_string()).unwrap();
        assert_eq!(entry_a.state, "armed");
        assert_eq!(entry_a.backend, "watcher");
        assert!(!hub.roots.get(&key_a).unwrap().runtime.is_store_loaded());
        assert_eq!(hub.roots.get(&key_a).unwrap().last_activity, old_ts);

        // Validation: unknown, empty, duplicate roots rejected cleanly.
        for bad in [
            json!({ "roots": [""] }),
            json!({ "roots": [key_a.display().to_string(), key_a.display().to_string()] }),
            json!({ "roots": ["/nonexistent-hub-root-xyz"] }),
        ] {
            let req = Request {
                version: PROTOCOL_VERSION,
                id: 2,
                method: "lsn_snapshot".to_owned(),
                params: bad,
            };
            let resp = hub.dispatch_hub_request(&req, 1, &sock, &mut fanout);
            assert!(resp.error.is_some(), "expected error for {resp:?}");
        }

        // store_health_changed event fires with lsn: None when commit_uncertain toggles.
        {
            let slot_b = hub.roots.get_mut(&key_b).unwrap();
            slot_b.runtime.external_stream_active = true;
            slot_b.runtime.stats_mut().commit_uncertain = true;
            slot_b.runtime.maybe_emit_health_change();
            let evs = slot_b.runtime.drain_stream_events();
            assert_eq!(evs.len(), 1, "{evs:?}");
            assert_eq!(evs[0].event, "store_health_changed");
            assert_eq!(evs[0].lsn, None);
            assert_eq!(evs[0].data["commit_uncertain"], json!(true));
            assert_eq!(evs[0].data["previous_commit_uncertain"], json!(false));
            slot_b.runtime.stats_mut().commit_uncertain = false;
            slot_b.runtime.maybe_emit_health_change();
            slot_b.runtime.external_stream_active = false;
            let _ = slot_b.runtime.drain_stream_events();
        }

        // reconcile_batch loads armed repo_a, reconciles both roots, and fans out events.
        // The a1 edit lands while repo_a is armed: the `Store::open` recovery
        // inside `ensure_store_loaded` commits it BEFORE the reconcile pass
        // snapshots its own LSN and record cursor, so the batch result must
        // preserve the pre-load LSN and fold the recovery commit in.
        let lsn_a_armed = hub.roots.get(&key_a).unwrap().runtime.cached_last_lsn();
        std::fs::write(repo_a.path().join("a.txt"), "a1\n").unwrap();
        std::fs::write(repo_b.path().join("b.txt"), "b1\n").unwrap();
        hub.roots.get_mut(&key_a).unwrap().runtime.external_stream_active = true;
        let rec_req = Request::typed(
            3,
            "reconcile_batch",
            &ReconcileBatchParams {
                roots: Some(vec![
                    key_a.display().to_string(),
                    key_b.display().to_string(),
                ]),
            },
        )
        .unwrap();
        let rec_resp = hub.dispatch_hub_request(&rec_req, 1, &sock, &mut fanout);
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");
        let rec_batch: ReconcileBatchResult =
            serde_json::from_value(rec_resp.result.unwrap()).unwrap();
        assert_eq!(rec_batch.roots.len(), 2);
        assert!(rec_batch.roots.iter().all(|r| r.error.is_none() && r.result.is_some()));
        assert!(hub.roots.get(&key_a).unwrap().runtime.is_store_loaded());
        assert!(hub.roots.get(&key_a).unwrap().last_activity > old_ts);
        assert!(!fanout.is_empty(), "expected reconcile_batch event fanout");

        let rec_a = rec_batch
            .roots
            .iter()
            .find(|r| r.root == key_a.display().to_string())
            .unwrap()
            .result
            .as_ref()
            .unwrap();
        assert_eq!(
            rec_a.lsn_before, lsn_a_armed,
            "armed root must report its pre-load LSN as lsn_before: {rec_a:?}"
        );
        assert!(
            rec_a.commits >= 1 && !rec_a.committed_sheets.is_empty(),
            "Store::open recovery commit must be counted in the result: {rec_a:?}"
        );
        assert!(rec_a.last_lsn > lsn_a_armed);
        let sheet_id = rec_a.committed_sheets[0];
        let sheet_events = fanout
            .iter()
            .filter(|(root, ev)| {
                *root == key_a
                    && ev.event == "sheet"
                    && ev.data["sheet_id"] == json!(sheet_id)
            })
            .count();
        assert_eq!(
            sheet_events, 1,
            "recovery sheet must be fanned out exactly once: {fanout:?}"
        );

        hub.finish();
    }

    #[test]
    fn hub_lsn_snapshot_counts_unsettled_watcher_work() {
        let hub_dir = TempDir::new().unwrap();
        // Long settle window: the observed save stays unsettled in the watcher
        // across the explicit poll, exactly like a live settle window.
        let repo = init_repo(&[("a.txt", "v0\n")], 800);
        let sock = hub_dir.path().join("hub-pending.sock");
        let mut hub = HubRuntime::startup(HubConfig {
            socket_path: sock.clone(),
            initial_roots: vec![repo.path().to_path_buf()],
            idle_unload_s: 60,
        })
        .unwrap();
        let key = repo.path().canonicalize().unwrap();
        let key_str = key.display().to_string();

        let (lsn0, pending0) = {
            let snap = dispatch_lsn_snapshot(&mut hub, &sock, 1, Some(vec![key_str.clone()]));
            (snap.roots[0].last_lsn, snap.roots[0].pending_events)
        };
        assert_eq!(pending0, 0, "idle store must report no pending events");

        std::fs::write(repo.path().join("a.txt"), "v1\n").unwrap();
        // One poll inside the settle window: the watcher now holds unsettled
        // work even though nothing was committed yet.
        hub.roots
            .get_mut(&key)
            .unwrap()
            .runtime
            .poll_capture_and_maintenance(Duration::ZERO)
            .unwrap();
        let (lsn1, pending1) = {
            let snap = dispatch_lsn_snapshot(&mut hub, &sock, 2, Some(vec![key_str.clone()]));
            (snap.roots[0].last_lsn, snap.roots[0].pending_events)
        };
        assert_eq!(
            lsn1, lsn0,
            "unsettled watcher work must not advance the durable LSN"
        );
        assert!(
            pending1 > 0,
            "snapshot must account for unsettled watcher work (got {pending1})"
        );

        // Reconciliation drains the watcher and commits; the snapshot settles.
        let batch = dispatch_reconcile_batch(&mut hub, &sock, 3, Some(vec![key_str.clone()]));
        assert!(batch.roots.iter().all(|r| r.error.is_none() && r.result.is_some()));
        let (lsn2, pending2) = {
            let snap = dispatch_lsn_snapshot(&mut hub, &sock, 4, Some(vec![key_str.clone()]));
            (snap.roots[0].last_lsn, snap.roots[0].pending_events)
        };
        assert_eq!(pending2, 0, "reconciliation must settle the watcher work");
        assert!(lsn2 > lsn0);

        hub.finish();
    }

    #[test]
    #[cfg(unix)]
    fn hub_batch_roots_resolve_sibling_whitespace_paths() {
        let parent = TempDir::new().unwrap();
        let repo_plain = parent.path().join("repo");
        let repo_space = parent.path().join("repo ");
        std::fs::create_dir_all(&repo_plain).unwrap();
        std::fs::create_dir_all(&repo_space).unwrap();
        init_store_at(&repo_plain, &[("a.txt", "v0\n")], 5);
        init_store_at(&repo_space, &[("a.txt", "v0\n")], 5);

        let hub_dir = TempDir::new().unwrap();
        let sock = hub_dir.path().join("hub-sibling.sock");
        let mut hub = HubRuntime::startup(HubConfig {
            socket_path: sock.clone(),
            initial_roots: vec![repo_plain.clone(), repo_space.clone()],
            idle_unload_s: 60,
        })
        .unwrap();

        let key_plain = repo_plain.canonicalize().unwrap();
        let key_space = repo_space.canonicalize().unwrap();
        assert_ne!(key_plain, key_space, "siblings must enroll distinctly");
        let plain_str = key_plain.display().to_string();
        let space_str = key_space.display().to_string();

        // lsn_snapshot: both siblings resolve exactly, in request order.
        let snap = dispatch_lsn_snapshot(
            &mut hub,
            &sock,
            1,
            Some(vec![plain_str.clone(), space_str.clone()]),
        );
        assert_eq!(snap.roots.len(), 2);
        assert_eq!(snap.roots[0].root, plain_str);
        assert_eq!(snap.roots[1].root, space_str);
        let lsn_plain0 = snap.roots[0].last_lsn;
        let lsn_space0 = snap.roots[1].last_lsn;

        // reconcile_batch targeting only the trailing-space sibling must
        // reconcile THAT store, not its whitespace-less neighbor.
        std::fs::write(repo_space.join("a.txt"), "v1-space\n").unwrap();
        let batch_space =
            dispatch_reconcile_batch(&mut hub, &sock, 2, Some(vec![space_str.clone()]));
        assert_eq!(batch_space.roots.len(), 1);
        let entry_space = &batch_space.roots[0];
        assert!(entry_space.error.is_none(), "{entry_space:?}");
        let rec_space = entry_space.result.as_ref().unwrap();
        assert_eq!(rec_space.root, space_str);
        assert_eq!(entry_space.root, space_str);
        assert!(
            rec_space.commits >= 1 && !rec_space.committed_sheets.is_empty(),
            "the space-suffixed sibling's edit must be captured: {rec_space:?}"
        );
        assert!(rec_space.last_lsn > lsn_space0);

        // The unrequested plain sibling stays untouched at its own LSN.
        let snap_plain = dispatch_lsn_snapshot(&mut hub, &sock, 3, Some(vec![plain_str.clone()]));
        assert_eq!(snap_plain.roots[0].root, plain_str);
        assert_eq!(snap_plain.roots[0].last_lsn, lsn_plain0);

        // Distinct edits in both siblings reconcile in one batch without the
        // resolver collapsing them into a duplicate root error.
        std::fs::write(repo_plain.join("a.txt"), "v1-plain\n").unwrap();
        std::fs::write(repo_space.join("a.txt"), "v2-space\n").unwrap();
        let batch_both = dispatch_reconcile_batch(
            &mut hub,
            &sock,
            4,
            Some(vec![plain_str.clone(), space_str.clone()]),
        );
        assert_eq!(batch_both.roots.len(), 2);
        assert_eq!(batch_both.roots[0].root, plain_str);
        assert_eq!(batch_both.roots[1].root, space_str);
        assert!(batch_both.roots.iter().all(|r| r.error.is_none() && r.result.is_some()));
        for entry in &batch_both.roots {
            let rec = entry.result.as_ref().unwrap();
            assert!(
                rec.commits >= 1 && !rec.committed_sheets.is_empty(),
                "each sibling must capture its own edit: {rec:?}"
            );
        }

        hub.finish();
    }
}

