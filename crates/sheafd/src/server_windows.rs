//! Windows v2 control server: bounded NDJSON over a user-restricted
//! byte-mode Windows Named Pipe advertised via `.sheaf/run/control-v2.endpoint`.
//!
//! Overlapped pipe accept and frame I/O run off the store-owner thread in an
//! acceptor + bounded worker pool (`MAX_ACTIVE_WORKERS`). Valid v2 requests are
//! sent over an `mpsc` channel to [`ControlServer::serve_pending`], which
//! invokes `dispatch` synchronously on the store-owner thread (preserving
//! strict single-writer serialization).

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Read, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use sheaf_core::blob::{hash_bytes, hash_hex};
use sheaf_protocol::{
    DEADLINE, MAX_FRAME_BYTES, PROTOCOL_VERSION, Request, Response, StreamEvent, WindowsEndpoint,
    codes, endpoint_file_path, write_frame,
};
use sheaf_store::fs::{Fs, PublishMode, RealFs, publish_file};
use windows_sys::Win32::Foundation::{
    ERROR_BROKEN_PIPE, ERROR_FILE_NOT_FOUND, ERROR_INSUFFICIENT_BUFFER, ERROR_IO_PENDING,
    ERROR_NO_DATA, ERROR_PIPE_CONNECTED, ERROR_PIPE_NOT_CONNECTED, HANDLE, HLOCAL,
    INVALID_HANDLE_VALUE, LocalFree, WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
};
use windows_sys::Win32::Security::Cryptography::{
    BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom,
};
use windows_sys::Win32::Security::{
    GetTokenInformation, PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER,
    TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX, ReadFile, WriteFile,
};
use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};
use windows_sys::Win32::System::Pipes::{
    ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, PIPE_READMODE_BYTE,
    PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT, WaitNamedPipeW,
};
use windows_sys::Win32::System::Threading::{
    CreateEventW, GetCurrentProcess, INFINITE, OpenProcessToken, ResetEvent, SetEvent,
    WaitForMultipleObjects,
};

use super::{SubscribeFilter, push_bounded_stream_event};
use crate::error::DaemonError;

/// Maximum idle duration between requests on a persistent named-pipe connection.
pub const IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(300);

const MAX_ACTIVE_WORKERS: usize = 32;
const MAX_PIPE_INSTANCES: u32 = 32;
const PIPE_BUFFER_BYTES: u32 = 64 * 1024;
const READ_CHUNK_BYTES: usize = 8192;

struct SubscriberChannel {
    filter: SubscribeFilter,
    queue: Mutex<VecDeque<StreamEvent>>,
    notify_event: OwnedHandle,
}

impl SubscriberChannel {
    fn new(filter: SubscribeFilter) -> io::Result<Self> {
        let raw_ev = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
        if raw_ev.is_null() {
            return Err(io::Error::last_os_error());
        }
        let notify_event =
            unsafe { OwnedHandle::from_raw_handle(raw_ev as std::os::windows::io::RawHandle) };
        Ok(Self {
            filter,
            queue: Mutex::new(VecDeque::new()),
            notify_event,
        })
    }

    fn push_event(&self, event: &StreamEvent) {
        if !self.filter.matches(event) {
            return;
        }
        let mut q = self.queue.lock().unwrap();
        push_bounded_stream_event(&mut q, event);
        unsafe {
            SetEvent(self.notify_event.as_raw_handle() as HANDLE);
        }
    }

    fn pop_all(&self) -> Vec<StreamEvent> {
        let mut q = self.queue.lock().unwrap();
        unsafe {
            ResetEvent(self.notify_event.as_raw_handle() as HANDLE);
        }
        q.drain(..).collect()
    }
}

struct ControlReply {
    response: Response,
    subscriber: Option<Arc<SubscriberChannel>>,
}

pub(crate) struct PendingControl {
    pub request: Request,
    pub conn_id: u64,
    reply_tx: mpsc::SyncSender<ControlReply>,
    subscribers: Arc<Mutex<BTreeMap<u64, Arc<SubscriberChannel>>>>,
}

impl PendingControl {
    pub(crate) fn reply(self, mut response: Response) {
        let subscriber = if self.request.method == "subscribe" && response.error.is_none() {
            match SubscribeFilter::from_json(&self.request.params) {
                Ok(filter) => match SubscriberChannel::new(filter) {
                    Ok(ch) => {
                        let ch = Arc::new(ch);
                        self.subscribers
                            .lock()
                            .unwrap()
                            .insert(self.conn_id, ch.clone());
                        Some(ch)
                    }
                    Err(err) => {
                        response = Response::err(
                            self.request.id,
                            codes::INTERNAL,
                            format!("failed to create subscriber event: {err}"),
                            None,
                        );
                        None
                    }
                },
                Err(err) => {
                    response = Response::err(self.request.id, codes::INVALID_PARAMS, err, None);
                    None
                }
            }
        } else {
            None
        };
        let _ = self.reply_tx.send(ControlReply {
            response,
            subscriber,
        });
    }
}

struct OwnedSecurityDescriptor(PSECURITY_DESCRIPTOR);

impl OwnedSecurityDescriptor {
    fn from_sddl(sddl: &str) -> io::Result<Self> {
        let wide = to_wide_nul(sddl)?;
        let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        let ok = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide.as_ptr(),
                SDDL_REVISION_1,
                &mut sd,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 || sd.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(sd))
    }

    fn as_ptr(&self) -> PSECURITY_DESCRIPTOR {
        self.0
    }
}

impl Drop for OwnedSecurityDescriptor {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                LocalFree(self.0 as HLOCAL);
            }
        }
    }
}

/// The bound Windows control listener: the named-pipe server threads and the
/// endpoint discovery file (`.sheaf/run/control-v2.endpoint` or custom hub path).
pub struct ControlServer {
    endpoint: WindowsEndpoint,
    endpoint_path: PathBuf,
    req_rx: Mutex<mpsc::Receiver<PendingControl>>,
    conn_closed_rx: Mutex<mpsc::Receiver<u64>>,
    subscribers: Arc<Mutex<BTreeMap<u64, Arc<SubscriberChannel>>>>,
    shutdown_flag: Arc<AtomicBool>,
    shutdown_event: Arc<OwnedHandle>,
    acceptor: Mutex<Option<JoinHandle<()>>>,
}

impl ControlServer {
    /// Binds a user-restricted local named pipe and atomically publishes
    /// `.sheaf/run/control-v2.endpoint`.
    ///
    /// Must be called under the single-writer [`crate::lock::WriterLock`].
    pub fn bind(root: &Path) -> Result<Self, DaemonError> {
        let run_dir = root.join(".sheaf").join("run");
        std::fs::create_dir_all(&run_dir)?;
        let endpoint_path = endpoint_file_path(root);
        let canonical = root.canonicalize()?;
        Self::bind_endpoint_at(endpoint_path, &canonical)
    }

    /// Binds a user-restricted local named pipe and atomically publishes
    /// the endpoint discovery file at `path` (e.g. `hub-v2.endpoint`).
    pub fn bind_path(path: &Path) -> Result<Self, DaemonError> {
        let parent = path.parent().ok_or_else(|| {
            DaemonError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "control endpoint path must have a parent directory",
            ))
        })?;
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
        let seed_path = match (parent.canonicalize(), path.file_name()) {
            (Ok(canon_parent), Some(name)) => canon_parent.join(name),
            _ => path.to_path_buf(),
        };
        Self::bind_endpoint_at(path.to_path_buf(), &seed_path)
    }

    fn bind_endpoint_at(endpoint_path: PathBuf, seed_path: &Path) -> Result<Self, DaemonError> {
        cleanup_stale_endpoint(&endpoint_path)?;

        let root_hash = hash_hex(&hash_bytes(seed_path.to_string_lossy().as_bytes()));
        let root_id = &root_hash[..32];
        let instance = random_hex_32()?;
        let endpoint = WindowsEndpoint::new(root_id, instance, std::process::id())
            .map_err(|err| DaemonError::Io(io::Error::new(io::ErrorKind::InvalidData, err)))?;

        let sddl = current_user_only_sddl()?;
        let sd = OwnedSecurityDescriptor::from_sddl(&sddl)?;
        let wide_pipe = to_wide_nul(&endpoint.pipe)?;
        let first_pipe = create_pipe_instance(&wide_pipe, true, &sd)?;

        publish_endpoint_file(&endpoint_path, &endpoint)?;

        let raw_ev = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
        if raw_ev.is_null() {
            let _ = std::fs::remove_file(&endpoint_path);
            return Err(io::Error::last_os_error().into());
        }
        let shutdown_event = Arc::new(unsafe {
            OwnedHandle::from_raw_handle(raw_ev as std::os::windows::io::RawHandle)
        });
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let (req_tx, req_rx) = mpsc::sync_channel::<PendingControl>(32);
        let (conn_closed_tx, conn_closed_rx) = mpsc::channel::<u64>();
        let subscribers = Arc::new(Mutex::new(BTreeMap::new()));
        let active_workers = Arc::new(AtomicUsize::new(0));

        let acceptor = spawn_acceptor(AcceptorConfig {
            first_pipe,
            wide_pipe,
            sddl,
            req_tx,
            conn_closed_tx,
            subscribers: subscribers.clone(),
            shutdown_flag: shutdown_flag.clone(),
            shutdown_event: shutdown_event.clone(),
            active_workers,
        })?;

        tracing::info!(
            endpoint = %endpoint_path.display(),
            pipe = %endpoint.pipe,
            "Windows control named pipe bound"
        );

        Ok(Self {
            endpoint,
            endpoint_path,
            req_rx: Mutex::new(req_rx),
            conn_closed_rx: Mutex::new(conn_closed_rx),
            subscribers,
            shutdown_flag,
            shutdown_event,
            acceptor: Mutex::new(Some(acceptor)),
        })
    }

    /// Public endpoint discovery file path (`.sheaf/run/control-v2.endpoint`).
    pub fn socket_path(&self) -> &Path {
        &self.endpoint_path
    }

    /// Returns the next pending control request, if one is queued.
    pub(crate) fn try_recv(&self) -> Option<PendingControl> {
        self.req_rx.lock().unwrap().try_recv().ok()
    }

    /// Number of connected pipe clients currently in streaming `subscribe` mode.
    pub fn subscriber_count(&self) -> usize {
        self.subscribers.lock().unwrap().len()
    }

    /// Non-blockingly queues `event` for every matching pipe subscriber and signals
    /// their worker threads without blocking the main dispatch thread.
    pub fn emit_stream_event(&mut self, event: &StreamEvent) {
        let channels: Vec<Arc<SubscriberChannel>> = {
            let guard = self.subscribers.lock().unwrap();
            guard.values().cloned().collect()
        };
        for ch in channels {
            ch.push_event(event);
        }
    }

    /// Drains connection IDs for all client pipe workers that have exited.
    pub fn drain_closed_conns(&mut self) -> Vec<u64> {
        let mut closed = Vec::new();
        let rx = self.conn_closed_rx.lock().unwrap();
        while let Ok(conn_id) = rx.try_recv() {
            closed.push(conn_id);
        }
        if !closed.is_empty() {
            let mut subs = self.subscribers.lock().unwrap();
            for cid in &closed {
                subs.remove(cid);
            }
        }
        closed
    }

    /// Serves all currently pending control requests on the caller's thread with
    /// connection IDs and returns any closed connection IDs.
    pub fn service_clients(
        &mut self,
        dispatch: &mut dyn FnMut(&Request, u64) -> Response,
    ) -> Vec<u64> {
        let closed = self.drain_closed_conns();
        while let Some(pending) = self.try_recv() {
            let response = dispatch(&pending.request, pending.conn_id);
            pending.reply(response);
        }
        closed
    }

    /// Serves all currently pending control requests on the caller's thread.
    pub fn serve_pending(&self, dispatch: &mut dyn FnMut(&Request) -> Response) -> io::Result<usize> {
        let mut served = 0usize;
        while let Some(pending) = self.try_recv() {
            tracing::trace!(
                conn_id = pending.conn_id,
                id = pending.request.id,
                "dispatching pending control request"
            );
            let response = dispatch(&pending.request);
            pending.reply(response);
            served += 1;
        }
        Ok(served)
    }

    fn stop_acceptor(&self) {
        self.shutdown_flag.store(true, Ordering::Release);
        unsafe {
            SetEvent(self.shutdown_event.as_raw_handle() as HANDLE);
        }
        if let Some(handle) = self.acceptor.lock().unwrap().take() {
            let _ = handle.join();
        }
    }

    /// Stops the acceptor, closes listener pipes, and removes
    /// `.sheaf/run/control-v2.endpoint` only if it still names this instance.
    pub fn remove_socket(&self) {
        self.stop_acceptor();
        if let Ok(bytes) = std::fs::read(&self.endpoint_path) {
            if let Ok(found) = WindowsEndpoint::from_bytes(&bytes) {
                if found.instance == self.endpoint.instance {
                    if let Err(err) = RealFs::new().remove_file_durable(&self.endpoint_path) {
                        if err.kind() != io::ErrorKind::NotFound {
                            tracing::warn!(
                                error = %err,
                                endpoint = %self.endpoint_path.display(),
                                "control endpoint removal failed"
                            );
                        }
                    }
                }
            }
        }
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        self.stop_acceptor();
    }
}

struct AcceptorConfig {
    first_pipe: OwnedHandle,
    wide_pipe: Vec<u16>,
    sddl: String,
    req_tx: mpsc::SyncSender<PendingControl>,
    conn_closed_tx: mpsc::Sender<u64>,
    subscribers: Arc<Mutex<BTreeMap<u64, Arc<SubscriberChannel>>>>,
    shutdown_flag: Arc<AtomicBool>,
    shutdown_event: Arc<OwnedHandle>,
    active_workers: Arc<AtomicUsize>,
}

fn spawn_acceptor(cfg: AcceptorConfig) -> io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name("sheafd-pipe-accept".to_owned())
        .spawn(move || acceptor_loop(cfg))
}

fn acceptor_loop(cfg: AcceptorConfig) {
    let Ok(sd) = OwnedSecurityDescriptor::from_sddl(&cfg.sddl) else {
        tracing::error!("failed to rebuild pipe security descriptor in acceptor");
        return;
    };
    let raw_ev = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
    if raw_ev.is_null() {
        tracing::error!(error = %io::Error::last_os_error(), "CreateEventW failed in pipe acceptor");
        return;
    }
    let connect_event =
        unsafe { OwnedHandle::from_raw_handle(raw_ev as std::os::windows::io::RawHandle) };

    let mut next_pipe = Some(cfg.first_pipe);
    let mut next_conn_id: u64 = 1;
    while !cfg.shutdown_flag.load(Ordering::Acquire) {
        let pipe = match next_pipe.take() {
            Some(p) => p,
            None => match create_pipe_instance(&cfg.wide_pipe, false, &sd) {
                Ok(p) => p,
                Err(err) => {
                    tracing::warn!(error = %err, "CreateNamedPipeW failed; retrying");
                    std::thread::sleep(Duration::from_millis(25));
                    continue;
                }
            },
        };

        let pipe_raw = pipe.as_raw_handle() as HANDLE;
        unsafe { ResetEvent(connect_event.as_raw_handle() as HANDLE) };
        let mut ov = OVERLAPPED::default();
        ov.hEvent = connect_event.as_raw_handle() as HANDLE;

        let ok = unsafe { ConnectNamedPipe(pipe_raw, &mut ov) };
        let connected = if ok != 0 {
            true
        } else {
            let err = io::Error::last_os_error();
            match err.raw_os_error().map(|c| c as u32) {
                Some(c) if c == ERROR_PIPE_CONNECTED => true,
                Some(c) if c == ERROR_IO_PENDING => {
                    let wait_handles = [
                        connect_event.as_raw_handle() as HANDLE,
                        cfg.shutdown_event.as_raw_handle() as HANDLE,
                    ];
                    let wait =
                        unsafe { WaitForMultipleObjects(2, wait_handles.as_ptr(), 0, INFINITE) };
                    if wait == WAIT_OBJECT_0 {
                        let mut dummy = 0u32;
                        let done = unsafe { GetOverlappedResult(pipe_raw, &ov, &mut dummy, 0) };
                        done != 0
                    } else {
                        unsafe {
                            CancelIoEx(pipe_raw, &ov);
                            let mut dummy = 0u32;
                            GetOverlappedResult(pipe_raw, &ov, &mut dummy, 1);
                        }
                        if wait == WAIT_OBJECT_0 + 1 {
                            break;
                        }
                        false
                    }
                }
                _ => {
                    tracing::warn!(error = %err, "ConnectNamedPipe failed");
                    false
                }
            }
        };

        if cfg.shutdown_flag.load(Ordering::Acquire) {
            unsafe {
                DisconnectNamedPipe(pipe_raw);
            }
            break;
        }
        if !connected {
            drop(pipe);
            continue;
        }

        // Open the replacement listener before handing the connected handle to a worker.
        if let Ok(fresh) = create_pipe_instance(&cfg.wide_pipe, false, &sd) {
            next_pipe = Some(fresh);
        }

        let prev = cfg.active_workers.fetch_add(1, Ordering::AcqRel);
        if prev >= MAX_ACTIVE_WORKERS {
            cfg.active_workers.fetch_sub(1, Ordering::AcqRel);
            tracing::warn!(
                limit = MAX_ACTIVE_WORKERS,
                "control pipe worker limit reached; rejecting client"
            );
            unsafe {
                DisconnectNamedPipe(pipe_raw);
            }
            drop(pipe);
            continue;
        }

        let conn_id = next_conn_id;
        next_conn_id += 1;
        let req_tx = cfg.req_tx.clone();
        let conn_closed_tx = cfg.conn_closed_tx.clone();
        let subscribers = cfg.subscribers.clone();
        let shutdown_flag = cfg.shutdown_flag.clone();
        let shutdown_event = cfg.shutdown_event.clone();
        let active = cfg.active_workers.clone();
        let spawn = std::thread::Builder::new()
            .name("sheafd-pipe-conn".to_owned())
            .spawn(move || {
                struct WorkerGuard {
                    active: Arc<AtomicUsize>,
                    conn_id: u64,
                    conn_closed_tx: mpsc::Sender<u64>,
                    subscribers: Arc<Mutex<BTreeMap<u64, Arc<SubscriberChannel>>>>,
                }
                impl Drop for WorkerGuard {
                    fn drop(&mut self) {
                        self.subscribers.lock().unwrap().remove(&self.conn_id);
                        self.active.fetch_sub(1, Ordering::AcqRel);
                        let _ = self.conn_closed_tx.send(self.conn_id);
                    }
                }
                let _guard = WorkerGuard {
                    active,
                    conn_id,
                    conn_closed_tx,
                    subscribers: subscribers.clone(),
                };
                serve_pipe_worker(
                    conn_id,
                    pipe,
                    req_tx,
                    subscribers,
                    shutdown_flag,
                    shutdown_event,
                );
            });
        if let Err(err) = spawn {
            cfg.active_workers.fetch_sub(1, Ordering::AcqRel);
            tracing::warn!(error = %err, "failed to spawn control pipe worker");
        }
    }
}

struct ServerOverlappedPipe {
    handle: OwnedHandle,
    io_event: OwnedHandle,
    shutdown_event: Arc<OwnedHandle>,
    deadline: Instant,
}

impl ServerOverlappedPipe {
    fn new(
        handle: OwnedHandle,
        shutdown_event: Arc<OwnedHandle>,
        deadline: Instant,
    ) -> io::Result<Self> {
        let raw_ev = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
        if raw_ev.is_null() {
            return Err(io::Error::last_os_error());
        }
        let io_event =
            unsafe { OwnedHandle::from_raw_handle(raw_ev as std::os::windows::io::RawHandle) };
        Ok(Self {
            handle,
            io_event,
            shutdown_event,
            deadline,
        })
    }

    fn wait_and_complete(&self, ov: &mut OVERLAPPED) -> io::Result<u32> {
        let now = Instant::now();
        if now >= self.deadline {
            unsafe {
                CancelIoEx(self.handle.as_raw_handle() as HANDLE, ov);
                let mut dummy = 0u32;
                GetOverlappedResult(self.handle.as_raw_handle() as HANDLE, ov, &mut dummy, 1);
            }
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "control pipe worker deadline exceeded",
            ));
        }
        let ms = self
            .deadline
            .saturating_duration_since(now)
            .as_millis()
            .clamp(1, u32::MAX as u128 - 1) as u32;
        let handles = [
            self.io_event.as_raw_handle() as HANDLE,
            self.shutdown_event.as_raw_handle() as HANDLE,
        ];
        let wait = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, ms) };
        if wait != WAIT_OBJECT_0 {
            unsafe {
                CancelIoEx(self.handle.as_raw_handle() as HANDLE, ov);
                let mut dummy = 0u32;
                GetOverlappedResult(self.handle.as_raw_handle() as HANDLE, ov, &mut dummy, 1);
            }
            if wait == WAIT_OBJECT_0 + 1 {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "daemon shutting down",
                ));
            }
            if wait == WAIT_TIMEOUT {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "control pipe worker deadline exceeded",
                ));
            }
            return Err(io::Error::last_os_error());
        }
        let mut transferred = 0u32;
        let ok = unsafe {
            GetOverlappedResult(
                self.handle.as_raw_handle() as HANDLE,
                ov,
                &mut transferred,
                0,
            )
        };
        if ok == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(transferred)
        }
    }

    fn raw_handle(&self) -> HANDLE {
        self.handle.as_raw_handle() as HANDLE
    }
}

fn is_pipe_eof(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error().map(|c| c as u32),
        Some(c)
            if c == ERROR_BROKEN_PIPE || c == ERROR_NO_DATA || c == ERROR_PIPE_NOT_CONNECTED
    )
}

impl Read for ServerOverlappedPipe {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        unsafe { ResetEvent(self.io_event.as_raw_handle() as HANDLE) };
        let mut ov = OVERLAPPED::default();
        ov.hEvent = self.io_event.as_raw_handle() as HANDLE;
        let ok = unsafe {
            ReadFile(
                self.raw_handle(),
                buf.as_mut_ptr(),
                len,
                std::ptr::null_mut(),
                &mut ov,
            )
        };
        if ok != 0 {
            let mut transferred = 0u32;
            let got = unsafe { GetOverlappedResult(self.raw_handle(), &ov, &mut transferred, 0) };
            return if got == 0 {
                let err = io::Error::last_os_error();
                if is_pipe_eof(&err) {
                    Ok(0)
                } else {
                    Err(err)
                }
            } else {
                Ok(transferred as usize)
            };
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
            match self.wait_and_complete(&mut ov) {
                Ok(n) => Ok(n as usize),
                Err(e) if is_pipe_eof(&e) => Ok(0),
                Err(e) => Err(e),
            }
        } else if is_pipe_eof(&err) {
            Ok(0)
        } else {
            Err(err)
        }
    }
}

impl Write for ServerOverlappedPipe {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        unsafe { ResetEvent(self.io_event.as_raw_handle() as HANDLE) };
        let mut ov = OVERLAPPED::default();
        ov.hEvent = self.io_event.as_raw_handle() as HANDLE;
        let ok = unsafe {
            WriteFile(
                self.raw_handle(),
                buf.as_ptr(),
                len,
                std::ptr::null_mut(),
                &mut ov,
            )
        };
        if ok != 0 {
            let mut transferred = 0u32;
            let got = unsafe { GetOverlappedResult(self.raw_handle(), &ov, &mut transferred, 0) };
            return if got == 0 {
                let err = io::Error::last_os_error();
                if is_pipe_eof(&err) {
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, err))
                } else {
                    Err(err)
                }
            } else {
                Ok(transferred as usize)
            };
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
            match self.wait_and_complete(&mut ov) {
                Ok(n) => Ok(n as usize),
                Err(e) if is_pipe_eof(&e) => Err(io::Error::new(io::ErrorKind::BrokenPipe, e)),
                Err(e) => Err(e),
            }
        } else if is_pipe_eof(&err) {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, err))
        } else {
            Err(err)
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

trait DeadlinePipe: Read {
    fn set_deadline(&mut self, deadline: Instant);
}

impl DeadlinePipe for ServerOverlappedPipe {
    fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
    }
}

enum PipeFrame {
    Frame(Vec<u8>),
    CleanEof,
    Shutdown,
    Timeout,
    Oversized,
    TruncatedEof,
    IoError(io::Error),
}

fn read_next_pipe_frame<P: DeadlinePipe>(pipe: &mut P, buf: &mut Vec<u8>) -> PipeFrame {
    let mut chunk = [0u8; READ_CHUNK_BYTES];
    let mut scanned = 0usize;
    let mut frame_deadline = if buf.is_empty() {
        None
    } else {
        Some(Instant::now() + DEADLINE)
    };
    let idle_deadline = Instant::now() + IDLE_CONN_TIMEOUT;

    loop {
        if let Some(rel) = buf[scanned..].iter().position(|&b| b == b'\n') {
            let pos = scanned + rel;
            if pos + 1 > MAX_FRAME_BYTES {
                buf.drain(..=pos);
                return PipeFrame::Oversized;
            }
            let frame = buf[..pos].to_vec();
            buf.drain(..=pos);
            return PipeFrame::Frame(frame);
        }
        scanned = buf.len();
        if buf.len() >= MAX_FRAME_BYTES {
            return PipeFrame::Oversized;
        }
        let now = Instant::now();
        let active_deadline = match frame_deadline {
            Some(deadline) => deadline,
            None => idle_deadline,
        };
        if now >= active_deadline {
            return if frame_deadline.is_some() {
                PipeFrame::Timeout
            } else {
                PipeFrame::CleanEof
            };
        }
        pipe.set_deadline(active_deadline);
        let max_read = (MAX_FRAME_BYTES - buf.len()).min(chunk.len());
        match pipe.read(&mut chunk[..max_read]) {
            Ok(0) => {
                return if buf.is_empty() {
                    PipeFrame::CleanEof
                } else {
                    PipeFrame::TruncatedEof
                };
            }
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if frame_deadline.is_none() && !buf.is_empty() {
                    frame_deadline = Some(Instant::now() + DEADLINE);
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => return PipeFrame::Shutdown,
            Err(err) if err.kind() == io::ErrorKind::TimedOut => {
                return if frame_deadline.is_some() {
                    PipeFrame::Timeout
                } else {
                    PipeFrame::CleanEof
                };
            }
            Err(err) => return PipeFrame::IoError(err),
        }
    }
}

fn handle_pipe_frame(
    conn_id: u64,
    frame: &[u8],
    req_tx: &mpsc::SyncSender<PendingControl>,
    subscribers: &Arc<Mutex<BTreeMap<u64, Arc<SubscriberChannel>>>>,
    shutdown_flag: &AtomicBool,
) -> ControlReply {
    if frame.is_empty() {
        return ControlReply {
            response: Response::err(
                0,
                codes::INVALID_PARAMS,
                "control frame must not be empty",
                None,
            ),
            subscriber: None,
        };
    }
    let request = match serde_json::from_slice::<Request>(frame) {
        Ok(request) => request,
        Err(err) => {
            return ControlReply {
                response: Response::err(
                    0,
                    codes::INVALID_PARAMS,
                    format!("malformed control request: {err}"),
                    None,
                ),
                subscriber: None,
            };
        }
    };
    if request.version != PROTOCOL_VERSION {
        return ControlReply {
            response: Response::err(
                request.id,
                codes::PROTOCOL_VERSION,
                format!(
                    "protocol version {} is not supported; this daemon speaks version {PROTOCOL_VERSION}",
                    request.version
                ),
                None,
            ),
            subscriber: None,
        };
    }
    let req_id = request.id;
    let (reply_tx, reply_rx) = mpsc::sync_channel(1);
    if req_tx
        .send(PendingControl {
            request,
            conn_id,
            reply_tx,
            subscribers: subscribers.clone(),
        })
        .is_err()
    {
        return ControlReply {
            response: Response::err(
                req_id,
                codes::INTERNAL,
                "daemon runtime stopped before dispatching request",
                None,
            ),
            subscriber: None,
        };
    }
    wait_for_dispatch(req_id, reply_rx, shutdown_flag)
}

fn write_terminal_error(
    pipe: &mut ServerOverlappedPipe,
    shutdown_flag: &AtomicBool,
    code: &str,
    message: String,
) {
    if !shutdown_flag.load(Ordering::Acquire) {
        pipe.deadline = Instant::now() + DEADLINE;
        let resp = Response::err(0, code, message, None);
        let _ = write_frame(pipe, &resp);
    }
}

fn create_manual_reset_event() -> io::Result<OwnedHandle> {
    let raw_ev = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
    if raw_ev.is_null() {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(raw_ev as std::os::windows::io::RawHandle) })
}

fn write_overlapped_bytes(
    pipe_raw: HANDLE,
    write_event: HANDLE,
    shutdown_event: HANDLE,
    bytes: &[u8],
    deadline: Instant,
) -> io::Result<()> {
    let mut offset = 0usize;
    while offset < bytes.len() {
        let remaining = &bytes[offset..];
        let len = u32::try_from(remaining.len()).unwrap_or(u32::MAX);
        unsafe { ResetEvent(write_event) };
        let mut ov = OVERLAPPED::default();
        ov.hEvent = write_event;
        let ok = unsafe {
            WriteFile(
                pipe_raw,
                remaining.as_ptr(),
                len,
                std::ptr::null_mut(),
                &mut ov,
            )
        };
        let n = if ok != 0 {
            let mut transferred = 0u32;
            let got = unsafe { GetOverlappedResult(pipe_raw, &ov, &mut transferred, 0) };
            if got == 0 {
                let err = io::Error::last_os_error();
                return if is_pipe_eof(&err) {
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, err))
                } else {
                    Err(err)
                };
            }
            transferred as usize
        } else {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
                let now = Instant::now();
                if now >= deadline {
                    unsafe {
                        CancelIoEx(pipe_raw, &ov);
                        let mut dummy = 0u32;
                        GetOverlappedResult(pipe_raw, &ov, &mut dummy, 1);
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "subscriber write exceeded deadline",
                    ));
                }
                let ms = deadline
                    .saturating_duration_since(now)
                    .as_millis()
                    .clamp(1, u32::MAX as u128 - 1) as u32;
                let handles = [write_event, shutdown_event];
                let wait = unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, ms) };
                if wait != WAIT_OBJECT_0 {
                    unsafe {
                        CancelIoEx(pipe_raw, &ov);
                        let mut dummy = 0u32;
                        GetOverlappedResult(pipe_raw, &ov, &mut dummy, 1);
                    }
                    if wait == WAIT_OBJECT_0 + 1 {
                        return Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "daemon shutting down",
                        ));
                    }
                    if wait == WAIT_TIMEOUT {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "subscriber write exceeded deadline",
                        ));
                    }
                    return Err(io::Error::last_os_error());
                }
                let mut transferred = 0u32;
                let got = unsafe { GetOverlappedResult(pipe_raw, &ov, &mut transferred, 0) };
                if got == 0 {
                    let err = io::Error::last_os_error();
                    return if is_pipe_eof(&err) {
                        Err(io::Error::new(io::ErrorKind::BrokenPipe, err))
                    } else {
                        Err(err)
                    };
                }
                transferred as usize
            } else if is_pipe_eof(&err) {
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, err));
            } else {
                return Err(err);
            }
        };
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "subscriber pipe wrote 0 bytes",
            ));
        }
        offset += n;
    }
    Ok(())
}

fn run_pipe_subscriber(
    conn_id: u64,
    pipe: &mut ServerOverlappedPipe,
    channel: &SubscriberChannel,
    shutdown_flag: &AtomicBool,
) {
    let Ok(read_event) = create_manual_reset_event() else {
        return;
    };
    let Ok(write_event) = create_manual_reset_event() else {
        return;
    };
    let pipe_raw = pipe.raw_handle();
    let read_ev_raw = read_event.as_raw_handle() as HANDLE;
    let write_ev_raw = write_event.as_raw_handle() as HANDLE;
    let notify_ev_raw = channel.notify_event.as_raw_handle() as HANDLE;
    let shutdown_ev_raw = pipe.shutdown_event.as_raw_handle() as HANDLE;

    let mut read_buf = [0u8; 256];
    let mut read_ov = OVERLAPPED::default();
    let mut read_pending = false;

    'outer: loop {
        if shutdown_flag.load(Ordering::Acquire) {
            break;
        }

        let batch = channel.pop_all();
        for ev in batch {
            if shutdown_flag.load(Ordering::Acquire) {
                break 'outer;
            }
            let Ok(mut wire) = serde_json::to_vec(&ev) else {
                continue;
            };
            if wire.len() + 1 > MAX_FRAME_BYTES {
                tracing::warn!(
                    conn_id,
                    bytes = wire.len() + 1,
                    "dropping oversized stream event"
                );
                continue;
            }
            wire.push(b'\n');
            if let Err(err) = write_overlapped_bytes(
                pipe_raw,
                write_ev_raw,
                shutdown_ev_raw,
                &wire,
                Instant::now() + DEADLINE,
            ) {
                tracing::debug!(
                    conn_id,
                    error = %err,
                    "closing Windows subscriber after outbound write failure"
                );
                break 'outer;
            }
        }

        while !read_pending {
            unsafe { ResetEvent(read_ev_raw) };
            read_ov = OVERLAPPED::default();
            read_ov.hEvent = read_ev_raw;
            let ok = unsafe {
                ReadFile(
                    pipe_raw,
                    read_buf.as_mut_ptr(),
                    read_buf.len() as u32,
                    std::ptr::null_mut(),
                    &mut read_ov,
                )
            };
            if ok != 0 {
                let mut transferred = 0u32;
                let got = unsafe { GetOverlappedResult(pipe_raw, &read_ov, &mut transferred, 0) };
                if got == 0 || transferred == 0 {
                    break 'outer;
                }
                continue;
            }
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
                read_pending = true;
            } else if is_pipe_eof(&err) {
                break 'outer;
            } else {
                tracing::debug!(
                    conn_id,
                    error = %err,
                    "closing Windows subscriber after read failure"
                );
                break 'outer;
            }
        }

        let handles = [read_ev_raw, notify_ev_raw, shutdown_ev_raw];
        let wait = unsafe { WaitForMultipleObjects(3, handles.as_ptr(), 0, INFINITE) };
        if wait == WAIT_OBJECT_0 {
            let mut transferred = 0u32;
            let got = unsafe { GetOverlappedResult(pipe_raw, &read_ov, &mut transferred, 0) };
            read_pending = false;
            if got == 0 || transferred == 0 {
                break;
            }
        } else if wait == WAIT_OBJECT_0 + 1 {
            continue;
        } else {
            break;
        }
    }

    if read_pending {
        unsafe {
            CancelIoEx(pipe_raw, &read_ov);
            let mut dummy = 0u32;
            GetOverlappedResult(pipe_raw, &read_ov, &mut dummy, 1);
        }
    }
}

fn serve_pipe_worker(
    conn_id: u64,
    handle: OwnedHandle,
    req_tx: mpsc::SyncSender<PendingControl>,
    subscribers: Arc<Mutex<BTreeMap<u64, Arc<SubscriberChannel>>>>,
    shutdown_flag: Arc<AtomicBool>,
    shutdown_event: Arc<OwnedHandle>,
) {
    let Ok(mut pipe) =
        ServerOverlappedPipe::new(handle, shutdown_event, Instant::now() + IDLE_CONN_TIMEOUT)
    else {
        return;
    };

    let mut read_buf = Vec::new();
    let mut disconnect_on_exit = true;

    loop {
        if shutdown_flag.load(Ordering::Acquire) {
            break;
        }
        let reply = match read_next_pipe_frame(&mut pipe, &mut read_buf) {
            PipeFrame::CleanEof | PipeFrame::Shutdown => break,
            PipeFrame::TruncatedEof => {
                tracing::warn!(conn_id, "control pipe closed before a complete control frame");
                break;
            }
            PipeFrame::IoError(err) => {
                tracing::warn!(conn_id, error = %err, "control frame read failed");
                break;
            }
            PipeFrame::Oversized => {
                tracing::warn!(conn_id, "control frame exceeds max size");
                write_terminal_error(
                    &mut pipe,
                    &shutdown_flag,
                    codes::INVALID_PARAMS,
                    format!("control frame exceeds {MAX_FRAME_BYTES} bytes"),
                );
                disconnect_on_exit = false;
                break;
            }
            PipeFrame::Timeout => {
                tracing::warn!(conn_id, "control frame read exceeded deadline");
                write_terminal_error(
                    &mut pipe,
                    &shutdown_flag,
                    codes::TIMEOUT,
                    format!("control frame read timed out after {}s", DEADLINE.as_secs()),
                );
                disconnect_on_exit = false;
                break;
            }
            PipeFrame::Frame(frame) => {
                handle_pipe_frame(conn_id, &frame, &req_tx, &subscribers, &shutdown_flag)
            }
        };

        if shutdown_flag.load(Ordering::Acquire) {
            break;
        }
        pipe.deadline = Instant::now() + DEADLINE;
        if let Err(err) = write_frame(&mut pipe, &reply.response) {
            if err.kind() != io::ErrorKind::Interrupted {
                tracing::warn!(
                    conn_id,
                    error = %err,
                    id = reply.response.id,
                    "control response write failed"
                );
            }
            break;
        }
        if let Some(channel) = reply.subscriber {
            run_pipe_subscriber(conn_id, &mut pipe, &channel, &shutdown_flag);
            break;
        }
    }

    if disconnect_on_exit {
        unsafe {
            DisconnectNamedPipe(pipe.raw_handle());
        }
    }
}

fn wait_for_dispatch(
    req_id: u64,
    reply_rx: mpsc::Receiver<ControlReply>,
    shutdown_flag: &AtomicBool,
) -> ControlReply {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if shutdown_flag.load(Ordering::Acquire) {
            return ControlReply {
                response: Response::err(req_id, codes::INTERNAL, "daemon shutting down", None),
                subscriber: None,
            };
        }
        let now = Instant::now();
        if now >= deadline {
            return ControlReply {
                response: Response::err(
                    req_id,
                    codes::INTERNAL,
                    "control dispatch timed out waiting for store owner",
                    None,
                ),
                subscriber: None,
            };
        }
        let step = deadline.saturating_duration_since(now).min(Duration::from_millis(50));
        match reply_rx.recv_timeout(step) {
            Ok(resp) => return resp,
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return ControlReply {
                    response: Response::err(
                        req_id,
                        codes::INTERNAL,
                        "daemon runtime dropped request without response",
                        None,
                    ),
                    subscriber: None,
                };
            }
        }
    }
}

fn to_wide_nul(text: &str) -> io::Result<Vec<u16>> {
    let mut wide: Vec<u16> = std::ffi::OsStr::new(text).encode_wide().collect();
    if wide.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "string contains NUL",
        ));
    }
    wide.push(0);
    Ok(wide)
}

fn create_pipe_instance(
    wide_pipe: &[u16],
    first: bool,
    sd: &OwnedSecurityDescriptor,
) -> io::Result<OwnedHandle> {
    let sa = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: sd.as_ptr(),
        bInheritHandle: 0,
    };
    let open_mode = PIPE_ACCESS_DUPLEX
        | FILE_FLAG_OVERLAPPED
        | if first {
            FILE_FLAG_FIRST_PIPE_INSTANCE
        } else {
            0
        };
    let pipe_mode =
        PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS;
    let raw = unsafe {
        CreateNamedPipeW(
            wide_pipe.as_ptr(),
            open_mode,
            pipe_mode,
            MAX_PIPE_INSTANCES,
            PIPE_BUFFER_BYTES,
            PIPE_BUFFER_BYTES,
            0,
            &sa,
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(raw as std::os::windows::io::RawHandle) })
}

fn random_hex_32() -> io::Result<String> {
    let mut bytes = [0u8; 16];
    let status = unsafe {
        BCryptGenRandom(
            std::ptr::null_mut(),
            bytes.as_mut_ptr(),
            bytes.len() as u32,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status != 0 {
        return Err(io::Error::other(format!(
            "BCryptGenRandom failed with NTSTATUS 0x{:08x}",
            status as u32
        )));
    }
    let mut hex = String::with_capacity(32);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

fn current_user_sid_string() -> io::Result<String> {
    let mut token_raw: HANDLE = std::ptr::null_mut();
    let ok = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token_raw) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let token =
        unsafe { OwnedHandle::from_raw_handle(token_raw as std::os::windows::io::RawHandle) };

    let mut needed = 0u32;
    let ok = unsafe {
        GetTokenInformation(
            token.as_raw_handle() as HANDLE,
            TokenUser,
            std::ptr::null_mut(),
            0,
            &mut needed,
        )
    };
    if ok == 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(err);
        }
    }
    let mut buf = vec![0u64; (needed as usize).div_ceil(std::mem::size_of::<u64>())];
    let ok = unsafe {
        GetTokenInformation(
            token.as_raw_handle() as HANDLE,
            TokenUser,
            buf.as_mut_ptr().cast(),
            (buf.len() * std::mem::size_of::<u64>()) as u32,
            &mut needed,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let user = unsafe { &*buf.as_ptr().cast::<TOKEN_USER>() };
    let mut sid_wide: *mut u16 = std::ptr::null_mut();
    let ok = unsafe { ConvertSidToStringSidW(user.User.Sid, &mut sid_wide) };
    if ok == 0 || sid_wide.is_null() {
        return Err(io::Error::last_os_error());
    }
    let mut len = 0usize;
    unsafe {
        while *sid_wide.add(len) != 0 {
            len += 1;
        }
        let slice = std::slice::from_raw_parts(sid_wide, len);
        let sid_str = String::from_utf16(slice)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid UTF-16 user SID"));
        LocalFree(sid_wide as HLOCAL);
        sid_str
    }
}

fn current_user_only_sddl() -> io::Result<String> {
    let sid = current_user_sid_string()?;
    Ok(format!("D:P(A;;GA;;;{sid})"))
}

fn pipe_exists(pipe_name: &str) -> bool {
    let Ok(wide) = to_wide_nul(pipe_name) else {
        return false;
    };
    let ok = unsafe { WaitNamedPipeW(wide.as_ptr(), 1) };
    if ok != 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() != Some(ERROR_FILE_NOT_FOUND as i32)
}

fn cleanup_stale_endpoint(endpoint_path: &Path) -> Result<(), DaemonError> {
    match std::fs::symlink_metadata(endpoint_path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
        Ok(_) => {}
    }
    if let Ok(bytes) = std::fs::read(endpoint_path) {
        if let Ok(existing) = WindowsEndpoint::from_bytes(&bytes) {
            if pipe_exists(&existing.pipe) {
                return Err(DaemonError::SocketOccupied {
                    path: endpoint_path.to_path_buf(),
                });
            }
        }
    }
    RealFs::new().remove_file_durable(endpoint_path)?;
    tracing::info!(endpoint = %endpoint_path.display(), "stale control endpoint removed");
    Ok(())
}

fn publish_endpoint_file(endpoint_path: &Path, endpoint: &WindowsEndpoint) -> Result<(), DaemonError> {
    let bytes = endpoint
        .to_json_bytes()
        .map_err(|err| DaemonError::Io(io::Error::new(io::ErrorKind::InvalidData, err)))?;
    let parent = endpoint_path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "endpoint has no parent"))?;
    let tmp = parent.join(format!(".control-v2.endpoint.{}", std::process::id()));
    let fs = RealFs::new();
    let _ = fs.remove_file(&tmp);
    fs.write(&tmp, &bytes)?;
    if let Err(err) = fs
        .sync_file(&tmp)
        .and_then(|()| publish_file(&fs, &tmp, endpoint_path, PublishMode::ReplaceOwned))
    {
        let _ = fs.remove_file(&tmp);
        return Err(err.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows_sys::Win32::Foundation::GENERIC_READ;
    use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_KERNEL_OBJECT};
    use windows_sys::Win32::Security::{
        ACCESS_ALLOWED_ACE, ACL, ACL_SIZE_INFORMATION, AclSizeInformation,
        DACL_SECURITY_INFORMATION, EqualSid, GetAce, GetAclInformation,
        GetSecurityDescriptorControl, GetSecurityDescriptorDacl, SE_DACL_PROTECTED,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        CreateFileW, OPEN_EXISTING, SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
    };

    #[test]
    fn named_pipe_dacl_is_protected_current_user_only() {
        let sddl = current_user_only_sddl().unwrap();
        let sd = OwnedSecurityDescriptor::from_sddl(&sddl).unwrap();
        let instance = random_hex_32().unwrap();
        let pipe_name = format!(r"\\.\pipe\sheaf-v2-test-dacl-{instance}");
        let wide = to_wide_nul(&pipe_name).unwrap();
        let server = create_pipe_instance(&wide, true, &sd).unwrap();

        let client_raw = unsafe {
            CreateFileW(
                wide.as_ptr(),
                GENERIC_READ,
                0,
                std::ptr::null(),
                OPEN_EXISTING,
                SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
                std::ptr::null_mut(),
            )
        };
        assert_ne!(client_raw, INVALID_HANDLE_VALUE);
        let _client =
            unsafe { OwnedHandle::from_raw_handle(client_raw as std::os::windows::io::RawHandle) };

        let mut dacl: *mut ACL = std::ptr::null_mut();
        let mut queried_sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        let status = unsafe {
            GetSecurityInfo(
                server.as_raw_handle() as HANDLE,
                SE_KERNEL_OBJECT,
                DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut dacl,
                std::ptr::null_mut(),
                &mut queried_sd,
            )
        };
        assert_eq!(status, 0);
        assert!(!queried_sd.is_null());

        struct SdGuard(PSECURITY_DESCRIPTOR);
        impl Drop for SdGuard {
            fn drop(&mut self) {
                unsafe {
                    LocalFree(self.0 as HLOCAL);
                }
            }
        }
        let _sd_guard = SdGuard(queried_sd);

        let mut control = 0u16;
        let mut revision = 0u32;
        assert_ne!(
            unsafe { GetSecurityDescriptorControl(queried_sd, &mut control, &mut revision) },
            0
        );
        assert_ne!(
            control & SE_DACL_PROTECTED,
            0,
            "pipe DACL must have SE_DACL_PROTECTED set"
        );

        let mut present = 0;
        let mut defaulted = 0;
        let mut acl_ptr: *mut ACL = std::ptr::null_mut();
        assert_ne!(
            unsafe {
                GetSecurityDescriptorDacl(queried_sd, &mut present, &mut acl_ptr, &mut defaulted)
            },
            0
        );
        assert_ne!(present, 0);
        assert!(!acl_ptr.is_null());

        let mut size_info = ACL_SIZE_INFORMATION::default();
        assert_ne!(
            unsafe {
                GetAclInformation(
                    acl_ptr,
                    (&raw mut size_info).cast(),
                    std::mem::size_of::<ACL_SIZE_INFORMATION>() as u32,
                    AclSizeInformation,
                )
            },
            0
        );
        assert_eq!(
            size_info.AceCount, 1,
            "pipe DACL must contain exactly one ACE (current user only)"
        );

        let mut ace_ptr: *mut core::ffi::c_void = std::ptr::null_mut();
        assert_ne!(unsafe { GetAce(acl_ptr, 0, &mut ace_ptr) }, 0);
        let ace = unsafe { &*ace_ptr.cast::<ACCESS_ALLOWED_ACE>() };
        assert_eq!(ace.Header.AceType, 0, "expected ACCESS_ALLOWED_ACE_TYPE");

        // Compare ACE SID against current process token user SID.
        let mut token_raw: HANDLE = std::ptr::null_mut();
        assert_ne!(
            unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token_raw) },
            0
        );
        let token =
            unsafe { OwnedHandle::from_raw_handle(token_raw as std::os::windows::io::RawHandle) };
        let mut needed = 0u32;
        unsafe {
            GetTokenInformation(
                token.as_raw_handle() as HANDLE,
                TokenUser,
                std::ptr::null_mut(),
                0,
                &mut needed,
            );
        }
        let mut buf = vec![0u64; (needed as usize).div_ceil(std::mem::size_of::<u64>())];
        assert_ne!(
            unsafe {
                GetTokenInformation(
                    token.as_raw_handle() as HANDLE,
                    TokenUser,
                    buf.as_mut_ptr().cast(),
                    (buf.len() * std::mem::size_of::<u64>()) as u32,
                    &mut needed,
                )
            },
            0
        );
        let user = unsafe { &*buf.as_ptr().cast::<TOKEN_USER>() };
        let ace_sid = (&raw const ace.SidStart) as *mut core::ffi::c_void;
        assert_ne!(
            unsafe { EqualSid(ace_sid, user.User.Sid) },
            0,
            "pipe ACE SID must match the current user SID"
        );
    }

    struct ScriptedPipe {
        steps: std::collections::VecDeque<io::Result<Vec<u8>>>,
        deadlines: Vec<Instant>,
    }

    impl Read for ScriptedPipe {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.steps.pop_front() {
                None => Ok(0),
                Some(Ok(bytes)) => {
                    let n = bytes.len().min(buf.len());
                    buf[..n].copy_from_slice(&bytes[..n]);
                    if bytes.len() > n {
                        self.steps.push_front(Ok(bytes[n..].to_vec()));
                    }
                    Ok(n)
                }
                Some(Err(err)) => Err(err),
            }
        }
    }

    impl DeadlinePipe for ScriptedPipe {
        fn set_deadline(&mut self, deadline: Instant) {
            self.deadlines.push(deadline);
        }
    }

    #[test]
    fn read_next_pipe_frame_supports_pipelining_clean_eof_and_timeouts() {
        let mut pipe = ScriptedPipe {
            steps: std::collections::VecDeque::from([
                Ok(b"{\"id\":1}\n{\"id\":2}\n".to_vec()),
            ]),
            deadlines: Vec::new(),
        };
        let mut buf = Vec::new();
        assert!(matches!(
            read_next_pipe_frame(&mut pipe, &mut buf),
            PipeFrame::Frame(f) if f == b"{\"id\":1}"
        ));
        assert!(matches!(
            read_next_pipe_frame(&mut pipe, &mut buf),
            PipeFrame::Frame(f) if f == b"{\"id\":2}"
        ));
        // Clean EOF after complete frames.
        assert!(matches!(
            read_next_pipe_frame(&mut pipe, &mut buf),
            PipeFrame::CleanEof
        ));
        // Idle wait must have requested ~IDLE_CONN_TIMEOUT deadline.
        let last_deadline = pipe.deadlines.last().copied().unwrap();
        assert!(last_deadline.saturating_duration_since(Instant::now()) > DEADLINE);

        // Idle timeout when buffer is empty maps to CleanEof.
        let mut idle_pipe = ScriptedPipe {
            steps: std::collections::VecDeque::from([Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "idle",
            ))]),
            deadlines: Vec::new(),
        };
        let mut empty_buf = Vec::new();
        assert!(matches!(
            read_next_pipe_frame(&mut idle_pipe, &mut empty_buf),
            PipeFrame::CleanEof
        ));

        // Partial frame followed by TimedOut maps to Timeout and switches deadline to DEADLINE.
        let mut stalled_pipe = ScriptedPipe {
            steps: std::collections::VecDeque::from([
                Ok(b"{\"partial\":".to_vec()),
                Err(io::Error::new(io::ErrorKind::TimedOut, "frame timeout")),
            ]),
            deadlines: Vec::new(),
        };
        let mut partial_buf = Vec::new();
        assert!(matches!(
            read_next_pipe_frame(&mut stalled_pipe, &mut partial_buf),
            PipeFrame::Timeout
        ));
        assert_eq!(stalled_pipe.deadlines.len(), 2);
        assert!(
            stalled_pipe.deadlines[1].saturating_duration_since(Instant::now())
                <= DEADLINE + Duration::from_secs(1)
        );
    }

    #[test]
    fn bind_path_and_subscriber_channel_enforce_filters_and_lagged_cap() {
        let dir = tempfile::tempdir().unwrap();
        let ep_path = dir.path().join("hub").join("hub-v2.endpoint");
        let mut server = ControlServer::bind_path(&ep_path).unwrap();
        assert_eq!(server.socket_path(), ep_path.as_path());
        assert!(ep_path.is_file());
        assert_eq!(server.subscriber_count(), 0);

        let filter = SubscribeFilter::from_json(&serde_json::json!({
            "roots": [dir.path().display().to_string()],
            "events": ["sheet"],
            "since_lsn": 5
        }))
        .unwrap();
        let ch = Arc::new(SubscriberChannel::new(filter).unwrap());
        server.subscribers.lock().unwrap().insert(1, ch.clone());
        assert_eq!(server.subscriber_count(), 1);

        // Filtered out by since_lsn and event kind.
        server.emit_stream_event(&StreamEvent {
            version: PROTOCOL_VERSION,
            event: "sheet".into(),
            root: Some(dir.path().display().to_string()),
            lsn: Some(5),
            dropped: None,
            data: serde_json::json!({}),
        });
        server.emit_stream_event(&StreamEvent {
            version: PROTOCOL_VERSION,
            event: "view_spawn".into(),
            root: Some(dir.path().display().to_string()),
            lsn: Some(6),
            dropped: None,
            data: serde_json::json!({}),
        });
        assert!(ch.pop_all().is_empty());

        // 75 matching events -> capped at 64 with coalesced "lagged".
        for seq in 1..=75u64 {
            server.emit_stream_event(&StreamEvent {
                version: PROTOCOL_VERSION,
                event: "sheet".into(),
                root: Some(dir.path().display().to_string()),
                lsn: Some(10 + seq),
                dropped: None,
                data: serde_json::json!({ "seq": seq }),
            });
        }
        let popped = ch.pop_all();
        assert_eq!(popped.len(), super::super::MAX_SUBSCRIBER_QUEUE);
        assert_eq!(popped.last().unwrap().event, "lagged");
        assert_eq!(popped.last().unwrap().dropped, Some(75 - 63));
        assert_eq!(popped.last().unwrap().lsn, Some(85));

        server.subscribers.lock().unwrap().remove(&1);
        assert!(server.drain_closed_conns().is_empty());
        server.remove_socket();
        assert!(!ep_path.exists());
    }
}
