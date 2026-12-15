//! Native WinFsp v2.2 Tier F filesystem, virtual `.sheaf/` control view, and
//! save-cycle / outbox capture engine (milestone W5).

use std::collections::{HashMap, VecDeque};
use std::ffi::{OsStr, OsString, c_void};
use std::fs;
use std::io;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Component, Path, PathBuf};
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tracing::{debug, warn};
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION, GENERIC_ALL, GENERIC_WRITE,
    GetLastError, HANDLE, INVALID_HANDLE_VALUE, MAX_PATH,
};
use windows_sys::Win32::Security::{
    DACL_SECURITY_INFORMATION, GROUP_SECURITY_INFORMATION, GetKernelObjectSecurity,
    OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR, SECURITY_ATTRIBUTES, SetKernelObjectSecurity,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CREATE_NEW, CreateDirectoryW, CreateFileW, DELETE,
    FILE_ALLOCATION_INFO, FILE_APPEND_DATA, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
    FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_BASIC_INFO,
    FILE_DISPOSITION_INFO, FILE_END_OF_FILE_INFO, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_DELETE_ON_CLOSE, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    FILE_READ_DATA, FILE_RENAME_INFO, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
    FILE_WRITE_ATTRIBUTES, FILE_WRITE_DATA, FileAllocationInfo, FileBasicInfo,
    FileDispositionInfo, FileEndOfFileInfo, FileRenameInfo, FindClose, FindFirstFileW, FindNextFileW, FlushFileBuffers,
    GetDiskFreeSpaceExW, GetFileInformationByHandle, GetFileSizeEx, GetFinalPathNameByHandleW,
    GetVolumePathNameW, INVALID_FILE_ATTRIBUTES, MOVEFILE_REPLACE_EXISTING, MoveFileExW,
    OPEN_EXISTING, READ_CONTROL, ReadFile, RemoveDirectoryW, SetFileInformationByHandle,
    WIN32_FIND_DATAW, WRITE_DAC, WRITE_OWNER, WriteFile,
};
use windows_sys::Win32::System::IO::OVERLAPPED;

use super::abi::{
    FILE_DELETE_ON_CLOSE, FILE_DIRECTORY_FILE, FSP_CLEANUP_DELETE, FSP_FSCTL_DISK_DEVICE_NAME,
    FspFileSystem, FspFileSystemInterface, FspFsctlDirInfo, FspFsctlFileInfo,
    FspFsctlVolumeInfo, FspFsctlVolumeParams, NtStatus, STATUS_ACCESS_DENIED, STATUS_END_OF_FILE,
    STATUS_INTERNAL_ERROR, STATUS_INVALID_DEVICE_REQUEST, STATUS_OBJECT_NAME_INVALID,
    STATUS_SUCCESS, VPARAM0_CASE_PRESERVED_NAMES, VPARAM0_PASS_QUERY_DIRECTORY_PATTERN,
    VPARAM0_PERSISTENT_ACLS, VPARAM0_UM_FILE_CONTEXT_IS_USER_CONTEXT2, VPARAM0_UNICODE_ON_DISK,
    VPARAM1_DIR_INFO_TIMEOUT_VALID, VPARAM1_SECURITY_TIMEOUT_VALID, nt_success,
};
use super::loader::{WinFspApi, WinFspError, WinFspVersion, load_winfsp};
use super::notify::send_backing_notifications;
use super::provenance::{AttributionCache, build_capture_meta};
use crate::classifier::{Classifier, PathClass, hard_ignored_rel};
use crate::intercepted::{CommittedProjection, ReadProof};
use crate::ring::RecoveryRing;
use crate::{CaptureEvent, CaptureMeta, CaptureOptions, CaptureSink, Provenance};

const WIN_SHARE_ALL: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
const ALLOCATION_UNIT: u64 = 4096;
const DEFAULT_FILE_MODE: u32 = 0o100644;
const DEFAULT_DIR_MODE: u32 = 0o040755;

#[derive(Clone, Debug)]
pub struct WinFspMountConfig {
    pub backing_root: PathBuf,
    pub mount_point: PathBuf,
    pub topology: &'static str,
    pub mount_id: String,
    pub options: CaptureOptions,
    pub mount_descriptor_json: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct BackingIdentity {
    volume_serial: u32,
    file_index: u64,
}

#[derive(Clone, Debug)]
struct MountedNode {
    #[allow(dead_code)]
    id: u64,
    #[allow(dead_code)]
    backing: BackingIdentity,
    primary_path: PathBuf,
    writable_opens: u32,
    live_opens: u32,
    dirty: bool,
    delete_pending: bool,
    mutation_epoch: u64,
    committed: Option<CommittedProjection>,
    committed_revision: u64,
    last_capture: Option<Instant>,
    last_actor: Option<String>,
    last_proof: ReadProof,
}

struct PendingSettle {
    rel: PathBuf,
    due: Instant,
    bytes: Vec<u8>,
    mode: u32,
    actor: Option<String>,
}

#[derive(Debug)]
enum SheafPolicy {
    NotSheaf,
    VirtualRootDir,
    VirtualRunDir,
    ReadOnlyBacking { rel: PathBuf },
    VirtualMountJson,
    Denied,
}

enum OpenKind {
    Backing {
        handle: HANDLE,
        node_id: u64,
        rel: PathBuf,
        writable: bool,
        wrote: bool,
        cleaned_up: bool,
        delete_pending: bool,
        read_only_view: bool,
        actor: Option<String>,
        proof: ReadProof,
    },
    VirtualDir {
        rel: PathBuf,
    },
    VirtualMountJson {
        bytes: Arc<Vec<u8>>,
    },
}

struct OpenContext {
    kind: OpenKind,
    dir_buffer: *mut c_void,
}

#[derive(Default)]
struct DeliveryWake {
    pending: Mutex<bool>,
    signal: Condvar,
}

impl DeliveryWake {
    fn notify(&self) {
        *self.pending.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.signal.notify_one();
    }

    fn wait(&self, timeout: Duration) {
        let guard = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let (mut guard, _) = self
            .signal
            .wait_timeout_while(guard, timeout, |pending| !*pending)
            .unwrap_or_else(|e| e.into_inner());
        *guard = false;
    }
}

struct WinFspState {
    backing_root: PathBuf,
    options: CaptureOptions,
    classifier: Classifier,
    ring: RecoveryRing,
    mount_descriptor_json: Arc<Vec<u8>>,
    attribution: AttributionCache,
    nodes: HashMap<u64, MountedNode>,
    by_backing: HashMap<BackingIdentity, u64>,
    by_path: HashMap<String, u64>,
    recent_creates: HashMap<String, Instant>,
    pending_settle: HashMap<String, PendingSettle>,
    projections: HashMap<String, (Option<CommittedProjection>, u64)>,
    outbox: VecDeque<CaptureEvent>,
    pending_notify: Vec<PathBuf>,
    next_node_id: u64,
    next_revision: u64,
}

struct WinFspContext {
    api: Arc<WinFspApi>,
    state: Mutex<WinFspState>,
    wake: DeliveryWake,
    stop: AtomicBool,
    fs_ptr: Mutex<usize>,
}

// SAFETY: `HANDLE`, `*mut c_void` directory buffers, and `WinFspContext` pointers are
// only dereferenced on WinFsp callback threads or under `Mutex` synchronization.
unsafe impl Send for WinFspContext {}
unsafe impl Sync for WinFspContext {}

/// Cloneable handle to request reconciliation or inspect active writable handles
/// from a helper thread while the Store thread drains `sink_rx`.
#[derive(Clone)]
pub struct WinFspReconcileControl {
    ctx: Arc<WinFspContext>,
}

impl WinFspReconcileControl {
    pub fn drain_and_reconcile_now(&self) -> io::Result<u64> {
        let count = {
            let mut st = self.ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            let settled = flush_pending_settle(&mut st, true);
            let dirty_nodes: Vec<u64> = st
                .nodes
                .iter()
                .filter_map(|(id, n)| if n.dirty && !n.delete_pending { Some(*id) } else { None })
                .collect();
            let mut flushed = settled as u64;
            for nid in dirty_nodes {
                if capture_dirty_node(&mut st, nid, true, false).unwrap_or(false) {
                    flushed += 1;
                }
            }
            flushed += st.outbox.len() as u64;
            flushed
        };
        self.ctx.wake.notify();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let empty = {
                let st = self.ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                st.outbox.is_empty() && st.pending_settle.is_empty()
            };
            if empty || Instant::now() >= deadline {
                break;
            }
            self.ctx.wake.notify();
            thread::sleep(Duration::from_millis(5));
        }
        Ok(count)
    }
}

/// Handle owning a live WinFsp mount and its background delivery/notification worker.
pub struct WinFspMountHandle {
    ctx: Arc<WinFspContext>,
    _interface: Box<FspFileSystemInterface>,
    fs: *mut FspFileSystem,
    worker: Option<JoinHandle<()>>,
    mounted_point: PathBuf,
    version: WinFspVersion,
}

// SAFETY: `fs` (`*mut FspFileSystem`) is owned exclusively by `WinFspMountHandle` and
// torn down cleanly inside `unmount`/`Drop` after stopping the WinFsp dispatcher.
unsafe impl Send for WinFspMountHandle {}

impl WinFspMountHandle {
    pub fn version(&self) -> &WinFspVersion {
        &self.version
    }

    pub fn mounted_point(&self) -> &Path {
        &self.mounted_point
    }

    pub fn volume_name(&self) -> Option<String> {
        if self.fs.is_null() {
            return None;
        }
        let raw = unsafe { &(*self.fs).volume_name };
        let len = raw.iter().position(|&c| c == 0).unwrap_or(raw.len());
        if len == 0 {
            None
        } else {
            Some(String::from_utf16_lossy(&raw[..len]))
        }
    }

    pub fn reconcile_control(&self) -> WinFspReconcileControl {
        WinFspReconcileControl {
            ctx: Arc::clone(&self.ctx),
        }
    }

    pub fn active_writable_keys(&self) -> std::collections::HashSet<String> {
        let st = self.ctx.state.lock().unwrap_or_else(|e| e.into_inner());
        st.nodes
            .values()
            .filter(|n| n.writable_opens > 0)
            .map(|n| path_key(&n.primary_path))
            .collect()
    }

    /// Flushes any due settled observations and dirty handles through the sink.
    pub fn drain_and_reconcile_now(&self) -> io::Result<u64> {
        self.reconcile_control().drain_and_reconcile_now()
    }

    /// Feeds §4.6 committed-projection fingerprints into WinFsp state.
    pub fn note_projection_committed(
        &self,
        rel: &Path,
        projection: Option<CommittedProjection>,
        _session: Option<&str>,
    ) {
        let mut st = self.ctx.state.lock().unwrap_or_else(|e| e.into_inner());
        let key = path_key(rel);
        st.next_revision += 1;
        let rev = st.next_revision;
        st.projections.insert(key.clone(), (projection.clone(), rev));
        if let Some(&nid) = st.by_path.get(&key) {
            if let Some(node) = st.nodes.get_mut(&nid) {
                node.committed = projection;
                node.committed_revision = rev;
                node.mutation_epoch += 1;
            }
        }
    }

    /// Queues WinFsp directory/file notifications for backing-side changes (non-blocking).
    pub fn notify_backing_changed(&self, paths: &[PathBuf]) {
        if paths.is_empty() {
            return;
        }
        {
            let mut st = self.ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            st.pending_notify.extend(paths.iter().cloned());
            for p in paths {
                let key = path_key(p);
                if let Some(&nid) = st.by_path.get(&key) {
                    if let Some(node) = st.nodes.get_mut(&nid) {
                        node.mutation_epoch += 1;
                        node.last_proof = ReadProof::Ambiguous;
                    }
                }
            }
        }
        self.ctx.wake.notify();
    }

    pub fn unmount(mut self) -> io::Result<()> {
        self.teardown();
        Ok(())
    }

    fn teardown(&mut self) {
        if self.fs.is_null() {
            return;
        }
        // 1. Drain queued observations before stopping dispatcher.
        let _ = self.drain_and_reconcile_now();
        self.ctx.stop.store(true, Ordering::Release);
        self.ctx.wake.notify();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        // 2. Stop WinFsp dispatcher and remove mountpoint (with NO VFS/Store locks held).
        unsafe {
            (self.ctx.api.stop_dispatcher)(self.fs);
            (self.ctx.api.remove_mount_point)(self.fs);
            let ctx_raw = (*self.fs).user_context.cast::<WinFspContext>();
            (*self.fs).user_context = null_mut();
            (self.ctx.api.delete)(self.fs);
            if !ctx_raw.is_null() {
                drop(Arc::from_raw(ctx_raw));
            }
        }
        *self.ctx.fs_ptr.lock().unwrap_or_else(|e| e.into_inner()) = 0;
        self.fs = null_mut();
    }
}

impl Drop for WinFspMountHandle {
    fn drop(&mut self) {
        self.teardown();
    }
}

/// Stateless WinFsp Tier F backend entrypoint matching `FuseVfsBackend`.
pub struct WinFspVfsBackend;

impl WinFspVfsBackend {
    pub fn mount(
        config: WinFspMountConfig,
        mut sink: Box<dyn CaptureSink>,
    ) -> Result<WinFspMountHandle, WinFspError> {
        let api = load_winfsp()?;
        let version = api.version.clone();
        let backing_root = strip_verbatim_prefix(&config.backing_root);
        let mount_point = strip_verbatim_prefix(&config.mount_point);

        let backing_wide = to_wide_nul(&backing_root);
        let raw_dir = unsafe {
            CreateFileW(
                backing_wide.as_ptr(),
                FILE_READ_ATTRIBUTES,
                WIN_SHARE_ALL,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS,
                null_mut(),
            )
        };
        if raw_dir == INVALID_HANDLE_VALUE {
            return Err(WinFspError::DllLoadFailed(format!(
                "cannot open backing root {}: {}",
                backing_root.display(),
                io::Error::last_os_error()
            )));
        }
        let mut bhfi: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        let ok_info = unsafe { GetFileInformationByHandle(raw_dir, &mut bhfi) };
        unsafe { CloseHandle(raw_dir) };
        if ok_info == 0 {
            return Err(WinFspError::DllLoadFailed(format!(
                "cannot query backing root info {}: {}",
                backing_root.display(),
                io::Error::last_os_error()
            )));
        }

        let creation_time =
            ((bhfi.ftCreationTime.dwHighDateTime as u64) << 32) | (bhfi.ftCreationTime.dwLowDateTime as u64);

        let mut vol_params = FspFsctlVolumeParams::default();
        vol_params.sector_size = ALLOCATION_UNIT as u16;
        vol_params.sectors_per_allocation_unit = 1;
        vol_params.max_component_length = 255;
        vol_params.volume_creation_time = creation_time;
        vol_params.volume_serial_number = bhfi.dwVolumeSerialNumber;
        vol_params.irp_timeout = 300_000;
        vol_params.irp_capacity = 1000;
        vol_params.file_info_timeout = 0; // Disable FO_CACHE_SUPPORTED (Astra §1.1)
        vol_params.flags0 = VPARAM0_CASE_PRESERVED_NAMES
            | VPARAM0_UNICODE_ON_DISK
            | VPARAM0_PERSISTENT_ACLS
            | VPARAM0_PASS_QUERY_DIRECTORY_PATTERN
            | VPARAM0_UM_FILE_CONTEXT_IS_USER_CONTEXT2;
        vol_params.flags1 = VPARAM1_DIR_INFO_TIMEOUT_VALID | VPARAM1_SECURITY_TIMEOUT_VALID;
        vol_params.dir_info_timeout = 0;
        vol_params.security_timeout = 0;
        write_wide_fixed(&mut vol_params.file_system_name, "sheaf");

        let device_wide = to_wide_nul_str(FSP_FSCTL_DISK_DEVICE_NAME);
        let mount_wide = to_wide_nul(&mount_point);
        let preflight = unsafe { (api.preflight)(device_wide.as_ptr(), mount_wide.as_ptr()) };
        if !nt_success(preflight) {
            return Err(WinFspError::DllLoadFailed(format!(
                "WinFsp preflight rejected mount point {} (NTSTATUS 0x{:08X})",
                mount_point.display(),
                preflight as u32
            )));
        }

        let ring_dir = backing_root.join(".sheaf").join("volatile").join("ring");
        let ring = RecoveryRing::new(ring_dir, &config.options).map_err(|err| {
            WinFspError::DllLoadFailed(format!("failed to open recovery ring: {err}"))
        })?;
        let classifier = Classifier::new(&backing_root, &config.options);

        let ctx = Arc::new(WinFspContext {
            api: Arc::clone(&api),
            state: Mutex::new(WinFspState {
                backing_root: backing_root.clone(),
                options: config.options.clone(),
                classifier,
                ring,
                mount_descriptor_json: Arc::new(config.mount_descriptor_json),
                attribution: AttributionCache::default(),
                nodes: HashMap::new(),
                by_backing: HashMap::new(),
                by_path: HashMap::new(),
                recent_creates: HashMap::new(),
                pending_settle: HashMap::new(),
                projections: HashMap::new(),
                outbox: VecDeque::new(),
                pending_notify: Vec::new(),
                next_node_id: 1,
                next_revision: 0,
            }),
            wake: DeliveryWake::default(),
            stop: AtomicBool::new(false),
            fs_ptr: Mutex::new(0),
        });

        let interface = Box::new(build_interface());
        let mut fs_ptr: *mut FspFileSystem = null_mut();
        let create_status = unsafe {
            (api.create)(
                device_wide.as_ptr(),
                &vol_params,
                interface.as_ref(),
                &mut fs_ptr,
            )
        };
        if !nt_success(create_status) || fs_ptr.is_null() {
            return Err(WinFspError::DllLoadFailed(format!(
                "FspFileSystemCreate failed (NTSTATUS 0x{:08X})",
                create_status as u32
            )));
        }

        let ctx_raw = Arc::into_raw(Arc::clone(&ctx));
        unsafe {
            (*fs_ptr).user_context = ctx_raw.cast::<c_void>() as *mut c_void;
        }
        *ctx.fs_ptr.lock().unwrap_or_else(|e| e.into_inner()) = fs_ptr as usize;

        let mount_status = unsafe { (api.set_mount_point)(fs_ptr, mount_wide.as_ptr()) };
        if !nt_success(mount_status) {
            unsafe {
                (api.delete)(fs_ptr);
                drop(Arc::from_raw(ctx_raw));
            }
            return Err(WinFspError::DllLoadFailed(format!(
                "FspFileSystemSetMountPoint({}) failed (NTSTATUS 0x{:08X})",
                mount_point.display(),
                mount_status as u32
            )));
        }

        let start_status = unsafe { (api.start_dispatcher)(fs_ptr, 0) };
        if !nt_success(start_status) {
            unsafe {
                (api.remove_mount_point)(fs_ptr);
                (api.delete)(fs_ptr);
                drop(Arc::from_raw(ctx_raw));
            }
            return Err(WinFspError::DllLoadFailed(format!(
                "FspFileSystemStartDispatcher failed (NTSTATUS 0x{:08X})",
                start_status as u32
            )));
        }

        let actual_mount_raw = unsafe { (api.mount_point)(fs_ptr) };
        let mounted_point = if actual_mount_raw.is_null() {
            mount_point
        } else {
            unsafe { pwstr_to_pathbuf(actual_mount_raw) }
        };

        let worker_ctx = Arc::clone(&ctx);
        let worker = thread::Builder::new()
            .name("sheaf-winfsp-delivery".to_owned())
            .spawn(move || delivery_loop(worker_ctx, sink.as_mut()))
            .map_err(|err| {
                unsafe {
                    (api.stop_dispatcher)(fs_ptr);
                    (api.remove_mount_point)(fs_ptr);
                    (api.delete)(fs_ptr);
                }
                WinFspError::DllLoadFailed(format!("failed to spawn WinFsp delivery worker: {err}"))
            })?;

        Ok(WinFspMountHandle {
            ctx,
            _interface: interface,
            fs: fs_ptr,
            worker: Some(worker),
            mounted_point,
            version,
        })
    }
}

fn delivery_loop(ctx: Arc<WinFspContext>, sink: &mut dyn CaptureSink) {
    loop {
        let mut drained = false;
        // 1. Move settled creates + periodic long-open dirty nodes to outbox under state lock.
        let (batch, notifies, fs_addr) = {
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            flush_pending_settle(&mut st, false);
            let max_open = Duration::from_millis(st.options.max_open_ms);
            let due_ids: Vec<u64> = st
                .nodes
                .iter()
                .filter_map(|(id, n)| {
                    if n.dirty && n.writable_opens > 0 && !n.delete_pending {
                        let due = n
                            .last_capture
                            .map(|t| t.elapsed() >= max_open)
                            .unwrap_or(false);
                        if due { Some(*id) } else { None }
                    } else {
                        None
                    }
                })
                .collect();
            for nid in due_ids {
                let _ = capture_dirty_node(&mut st, nid, false, true);
            }
            let mut batch = VecDeque::new();
            std::mem::swap(&mut batch, &mut st.outbox);
            let notifies = std::mem::take(&mut st.pending_notify);
            let fs_addr = *ctx.fs_ptr.lock().unwrap_or_else(|e| e.into_inner());
            (batch, notifies, fs_addr)
        };

        // 2. Deliver captured events to CaptureSink WITHOUT holding WinFspState lock!
        if !batch.is_empty() {
            drained = true;
            let mut remaining = VecDeque::new();
            let mut iter = batch.into_iter();
            while let Some(ev) = iter.next() {
                if let Err(err) = sink.capture(ev.clone()) {
                    warn!(error = %err, "WinFsp capture sink delivery deferred; retaining observation");
                    remaining.push_back(ev);
                    remaining.extend(iter);
                    break;
                }
            }
            if !remaining.is_empty() {
                let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                while let Some(ev) = remaining.pop_back() {
                    st.outbox.push_front(ev);
                }
            }
        }

        // 3. Deliver backing change notifications to WinFsp WITHOUT any state/store locks!
        if !notifies.is_empty() && fs_addr != 0 {
            drained = true;
            let fs_ptr = fs_addr as *mut FspFileSystem;
            match send_backing_notifications(&ctx.api, fs_ptr, &notifies) {
                Ok(true) => {}
                Ok(false) => {
                    let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                    let mut merged = notifies;
                    merged.extend(std::mem::take(&mut st.pending_notify));
                    st.pending_notify = merged;
                }
                Err(err) => {
                    debug!(error = %err, "WinFsp backing notification skipped during teardown/error");
                }
            }
        }

        if ctx.stop.load(Ordering::Acquire) {
            let done = {
                let st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                st.outbox.is_empty() && st.pending_notify.is_empty()
            };
            if done || !drained {
                break;
            }
        }

        if !drained {
            ctx.wake.wait(Duration::from_millis(25));
        }
    }
}

fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{unc}"))
    } else if let Some(rest) = text.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        path.to_path_buf()
    }
}

fn to_wide_nul(path: &Path) -> Vec<u16> {
    path.as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn to_wide_nul_str(text: &str) -> Vec<u16> {
    OsStr::new(text)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn write_wide_fixed(dst: &mut [u16], text: &str) {
    dst.fill(0);
    for (slot, ch) in dst.iter_mut().zip(OsStr::new(text).encode_wide()) {
        *slot = ch;
    }
}

unsafe fn pwstr_to_osstring(ptr: *const u16) -> OsString {
    if ptr.is_null() {
        return OsString::new();
    }
    let mut len = 0usize;
    unsafe {
        while *ptr.add(len) != 0 {
            len += 1;
        }
        OsString::from_wide(std::slice::from_raw_parts(ptr, len))
    }
}

unsafe fn pwstr_to_pathbuf(ptr: *const u16) -> PathBuf {
    PathBuf::from(unsafe { pwstr_to_osstring(ptr) })
}

fn normalize_win_rel(win_name: &str) -> Option<PathBuf> {
    let trimmed = win_name.trim_start_matches(['\\', '/']);
    let mut out = PathBuf::new();
    for seg in trimmed.split(['\\', '/']) {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            return None;
        }
        out.push(seg);
    }
    Some(out)
}

fn path_key(rel: &Path) -> String {
    rel.to_string_lossy()
        .replace('\\', "/")
        .trim_matches('/')
        .to_ascii_lowercase()
}

fn join_rel(root: &Path, rel: &Path) -> PathBuf {
    if rel.as_os_str().is_empty() {
        return root.to_path_buf();
    }
    let mut out = root.to_path_buf();
    for comp in rel.components() {
        if let Component::Normal(part) = comp {
            out.push(part);
        }
    }
    out
}

fn classify_sheaf_path(rel: &Path) -> SheafPolicy {
    let parts: Vec<String> = rel
        .components()
        .filter_map(|c| match c {
            Component::Normal(p) => Some(p.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect();
    if parts.is_empty() || !parts[0].eq_ignore_ascii_case(".sheaf") {
        return SheafPolicy::NotSheaf;
    }
    if parts.len() == 1 {
        return SheafPolicy::VirtualRootDir;
    }
    if parts.len() == 2 {
        let leaf = &parts[1];
        if leaf.eq_ignore_ascii_case("FORMAT")
            || leaf.eq_ignore_ascii_case("PROFILE")
            || leaf.eq_ignore_ascii_case("STORE_ID")
        {
            return SheafPolicy::ReadOnlyBacking {
                rel: rel.to_path_buf(),
            };
        }
        if leaf.eq_ignore_ascii_case("run") {
            return SheafPolicy::VirtualRunDir;
        }
        return SheafPolicy::Denied;
    }
    if parts.len() == 3 && parts[1].eq_ignore_ascii_case("run") {
        let leaf = &parts[2];
        if leaf.eq_ignore_ascii_case("control-v2.endpoint") {
            return SheafPolicy::ReadOnlyBacking {
                rel: rel.to_path_buf(),
            };
        }
        if leaf.eq_ignore_ascii_case("mount-v1.json") {
            return SheafPolicy::VirtualMountJson;
        }
    }
    SheafPolicy::Denied
}

fn nt_status_from_last_error(api: &WinFspApi) -> NtStatus {
    unsafe { (api.nt_status_from_win32)(GetLastError()) }
}

fn file_info_from_handle(api: &WinFspApi, handle: HANDLE, info: &mut FspFsctlFileInfo) -> NtStatus {
    let mut bhfi: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(handle, &mut bhfi) } == 0 {
        return nt_status_from_last_error(api);
    }
    let size = ((bhfi.nFileSizeHigh as u64) << 32) | (bhfi.nFileSizeLow as u64);
    info.file_attributes = bhfi.dwFileAttributes;
    info.reparse_tag = 0;
    info.file_size = size;
    info.allocation_size = size.div_ceil(ALLOCATION_UNIT) * ALLOCATION_UNIT;
    info.creation_time =
        ((bhfi.ftCreationTime.dwHighDateTime as u64) << 32) | (bhfi.ftCreationTime.dwLowDateTime as u64);
    info.last_access_time =
        ((bhfi.ftLastAccessTime.dwHighDateTime as u64) << 32) | (bhfi.ftLastAccessTime.dwLowDateTime as u64);
    info.last_write_time =
        ((bhfi.ftLastWriteTime.dwHighDateTime as u64) << 32) | (bhfi.ftLastWriteTime.dwLowDateTime as u64);
    info.change_time = info.last_write_time;
    info.index_number = ((bhfi.nFileIndexHigh as u64) << 32) | (bhfi.nFileIndexLow as u64);
    info.hard_links = 0;
    info.ea_size = 0;
    STATUS_SUCCESS
}

fn backing_identity_from_handle(handle: HANDLE) -> Option<BackingIdentity> {
    let mut bhfi: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(handle, &mut bhfi) } == 0 {
        return None;
    }
    Some(BackingIdentity {
        volume_serial: bhfi.dwVolumeSerialNumber,
        file_index: ((bhfi.nFileIndexHigh as u64) << 32) | (bhfi.nFileIndexLow as u64),
    })
}

fn is_writable_access(granted_access: u32) -> bool {
    (granted_access
        & (FILE_WRITE_DATA | FILE_APPEND_DATA | GENERIC_WRITE | GENERIC_ALL))
        != 0
}

fn is_mutating_open(granted_access: u32, create_options: u32) -> bool {
    (create_options & FILE_DELETE_ON_CLOSE) != 0
        || (granted_access
            & (FILE_WRITE_DATA
                | FILE_APPEND_DATA
                | FILE_WRITE_ATTRIBUTES
                | DELETE
                | WRITE_DAC
                | WRITE_OWNER
                | GENERIC_WRITE
                | GENERIC_ALL))
            != 0
}

fn read_backing_bytes_by_path(abs: &Path) -> io::Result<Vec<u8>> {
    let wide = to_wide_nul(abs);
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_READ_DATA | FILE_READ_ATTRIBUTES,
            WIN_SHARE_ALL,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let out = read_all_from_handle(raw);
    unsafe { CloseHandle(raw) };
    out
}

fn read_all_from_handle(handle: HANDLE) -> io::Result<Vec<u8>> {
    if handle == INVALID_HANDLE_VALUE || handle.is_null() {
        return Err(io::Error::from_raw_os_error(ERROR_ACCESS_DENIED as i32));
    }
    let mut size: i64 = 0;
    if unsafe { GetFileSizeEx(handle, &mut size) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let len = usize::try_from(size.max(0)).unwrap_or(0);
    let mut buf = vec![0u8; len];
    let mut offset: u64 = 0;
    while (offset as usize) < buf.len() {
        let remain = buf.len() - (offset as usize);
        let chunk = remain.min(1024 * 1024) as u32;
        let mut ov = OVERLAPPED::default();
        ov.Anonymous.Anonymous.Offset = offset as u32;
        ov.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
        let mut transferred: u32 = 0;
        let ok = unsafe {
            ReadFile(
                handle,
                buf[offset as usize..].as_mut_ptr().cast(),
                chunk,
                &mut transferred,
                &mut ov,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        if transferred == 0 {
            buf.truncate(offset as usize);
            break;
        }
        offset += transferred as u64;
    }
    Ok(buf)
}

fn read_exact_image_for_node(
    st: &WinFspState,
    rel: &Path,
    open_handle: Option<HANDLE>,
) -> io::Result<Vec<u8>> {
    let abs = join_rel(&st.backing_root, rel);
    match read_backing_bytes_by_path(&abs) {
        Ok(bytes) => Ok(bytes),
        Err(err)
            if err.raw_os_error() == Some(ERROR_SHARING_VIOLATION as i32)
                && open_handle.is_some() =>
        {
            read_all_from_handle(open_handle.unwrap())
        }
        Err(err) => Err(err),
    }
}

fn attach_or_create_node(
    st: &mut WinFspState,
    rel: PathBuf,
    backing: BackingIdentity,
) -> u64 {
    if let Some(&nid) = st.by_backing.get(&backing) {
        if let Some(node) = st.nodes.get_mut(&nid) {
            let old_key = path_key(&node.primary_path);
            let new_key = path_key(&rel);
            if old_key != new_key {
                st.by_path.remove(&old_key);
            }
            node.primary_path = rel;
            st.by_path.insert(new_key, nid);
            return nid;
        }
    }
    let key = path_key(&rel);
    if let Some(&old_id) = st.by_path.get(&key) {
        st.nodes.remove(&old_id);
    }
    let nid = st.next_node_id;
    st.next_node_id += 1;
    let (committed, committed_revision) = st
        .projections
        .get(&key)
        .cloned()
        .unwrap_or((None, 0));
    st.nodes.insert(
        nid,
        MountedNode {
            id: nid,
            backing,
            primary_path: rel,
            writable_opens: 0,
            live_opens: 0,
            dirty: false,
            delete_pending: false,
            mutation_epoch: 0,
            committed,
            committed_revision,
            last_capture: None,
            last_actor: None,
            last_proof: ReadProof::Unseen,
        },
    );
    st.by_backing.insert(backing, nid);
    st.by_path.insert(key, nid);
    nid
}

fn remove_node(st: &mut WinFspState, nid: u64) {
    if let Some(node) = st.nodes.remove(&nid) {
        st.by_backing.remove(&node.backing);
        let key = path_key(&node.primary_path);
        if st.by_path.get(&key) == Some(&nid) {
            st.by_path.remove(&key);
        }
    }
}

fn flush_pending_settle(st: &mut WinFspState, force: bool) -> usize {
    let now = Instant::now();
    st.recent_creates.retain(|_, due| *due > now);
    let due_keys: Vec<String> = st
        .pending_settle
        .iter()
        .filter_map(|(k, p)| if force || p.due <= now { Some(k.clone()) } else { None })
        .collect();
    let mut emitted = 0usize;
    for k in due_keys {
        if let Some(item) = st.pending_settle.remove(&k) {
            let abs = join_rel(&st.backing_root, &item.rel);
            if !abs.exists() {
                continue;
            }
            st.recent_creates.remove(&k);
            st.outbox.push_back(CaptureEvent::Upsert {
                path: item.rel,
                bytes: item.bytes,
                is_symlink: false,
                mode: item.mode,
                meta: CaptureMeta {
                    actor: item.actor,
                    session: None,
                    read_base: None,
                    op_group: None,
                    provenance: Provenance::Unknown,
                },
            });
            emitted += 1;
        }
    }
    emitted
}

fn capture_dirty_node(
    st: &mut WinFspState,
    nid: u64,
    force_settle: bool,
    from_timer: bool,
) -> io::Result<bool> {
    let Some(node_snapshot) = st.nodes.get(&nid).cloned() else {
        return Ok(false);
    };
    if !node_snapshot.dirty || node_snapshot.delete_pending {
        return Ok(false);
    }
    let rel = node_snapshot.primary_path.clone();
    if hard_ignored_rel(&rel) {
        if let Some(node) = st.nodes.get_mut(&nid) {
            node.dirty = false;
        }
        return Ok(false);
    }
    let abs = join_rel(&st.backing_root, &rel);
    st.classifier.refresh_root_rules();
    st.classifier.note_dir(abs.parent().unwrap_or(&st.backing_root));
    match st.classifier.classify(&abs, false) {
        PathClass::HardIgnored => {
            if let Some(node) = st.nodes.get_mut(&nid) {
                node.dirty = false;
            }
            return Ok(false);
        }
        PathClass::Volatile => {
            let bytes = match read_exact_image_for_node(st, &rel, None) {
                Ok(b) => b,
                Err(_) => return Ok(false),
            };
            if (bytes.len() as u64) <= st.options.max_volatile_file_bytes
                && !st.classifier.ring_excluded(&rel)
            {
                let _ = st.ring.insert(&rel, &bytes);
            }
            if let Some(node) = st.nodes.get_mut(&nid) {
                node.dirty = false;
                node.last_capture = Some(Instant::now());
            }
            return Ok(true);
        }
        PathClass::Litter => {
            let key = path_key(&rel);
            let due = st
                .recent_creates
                .get(&key)
                .copied()
                .unwrap_or_else(|| Instant::now() + Duration::from_millis(st.options.litter_grace_ms));
            if let Ok(bytes) = read_exact_image_for_node(st, &rel, None) {
                st.pending_settle.insert(
                    key,
                    PendingSettle {
                        rel,
                        due,
                        bytes,
                        mode: DEFAULT_FILE_MODE,
                        actor: node_snapshot.last_actor,
                    },
                );
            }
            if let Some(node) = st.nodes.get_mut(&nid) {
                node.dirty = false;
            }
            return Ok(false);
        }
        PathClass::Tracked => {}
    }

    let bytes = read_exact_image_for_node(st, &rel, None)?;
    let key = path_key(&rel);
    let settle_due = st.recent_creates.get(&key).copied();
    if !force_settle && !from_timer {
        if let Some(due) = settle_due {
            if Instant::now() < due {
                st.pending_settle.insert(
                    key,
                    PendingSettle {
                        rel,
                        due,
                        bytes,
                        mode: DEFAULT_FILE_MODE,
                        actor: node_snapshot.last_actor,
                    },
                );
                if let Some(node) = st.nodes.get_mut(&nid) {
                    node.dirty = false;
                    node.last_capture = Some(Instant::now());
                }
                return Ok(true);
            }
        }
    }

    st.recent_creates.remove(&key);
    st.pending_settle.remove(&key);
    let meta = build_capture_meta(node_snapshot.last_actor, &node_snapshot.last_proof, false);
    st.outbox.push_back(CaptureEvent::Upsert {
        path: rel,
        bytes,
        is_symlink: false,
        mode: DEFAULT_FILE_MODE,
        meta,
    });
    if let Some(node) = st.nodes.get_mut(&nid) {
        node.dirty = false;
        node.last_capture = Some(Instant::now());
    }
    Ok(true)
}

#[inline]
unsafe fn ctx_from_fs<'a>(fs: *mut FspFileSystem) -> &'a WinFspContext {
    let raw = unsafe { (*fs).user_context.cast::<WinFspContext>() };
    unsafe { &*raw }
}

fn guard_status<F: FnOnce() -> NtStatus>(f: F) -> NtStatus {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(status) => status,
        Err(_) => STATUS_INTERNAL_ERROR,
    }
}

fn guard_void<F: FnOnce()>(f: F) {
    let _ = catch_unwind(AssertUnwindSafe(f));
}

unsafe extern "system" fn cb_get_volume_info(
    fs: *mut FspFileSystem,
    volume_info: *mut FspFsctlVolumeInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let backing_root = {
            ctx.state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .backing_root
                .clone()
        };
        let root_wide = to_wide_nul(&backing_root);
        let mut vol_path = vec![0u16; MAX_PATH as usize];
        if unsafe { GetVolumePathNameW(root_wide.as_ptr(), vol_path.as_mut_ptr(), MAX_PATH) } == 0 {
            return nt_status_from_last_error(&ctx.api);
        }
        let mut total: u64 = 0;
        let mut free: u64 = 0;
        if unsafe { GetDiskFreeSpaceExW(vol_path.as_ptr(), &mut free, &mut total, null_mut()) } == 0
        {
            return nt_status_from_last_error(&ctx.api);
        }
        unsafe {
            (*volume_info).total_size = total;
            (*volume_info).free_size = free;
            write_wide_fixed(&mut (*volume_info).volume_label, "sheaf");
            (*volume_info).volume_label_length = ("sheaf".len() * 2) as u16;
        }
        STATUS_SUCCESS
    })
}

unsafe extern "system" fn cb_set_volume_label(
    _fs: *mut FspFileSystem,
    _label: *mut u16,
    _info: *mut FspFsctlVolumeInfo,
) -> NtStatus {
    STATUS_INVALID_DEVICE_REQUEST
}

unsafe extern "system" fn cb_get_security_by_name(
    fs: *mut FspFileSystem,
    file_name: *mut u16,
    p_file_attributes: *mut u32,
    security_descriptor: *mut c_void,
    p_security_descriptor_size: *mut usize,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let raw_name = unsafe { pwstr_to_osstring(file_name) };
        let Some(rel) = normalize_win_rel(&raw_name.to_string_lossy()) else {
            return STATUS_OBJECT_NAME_INVALID;
        };
        let policy = classify_sheaf_path(&rel);
        let (query_rel, force_readonly, force_dir) = match &policy {
            SheafPolicy::NotSheaf => (rel.clone(), false, false),
            SheafPolicy::VirtualRootDir => (PathBuf::from(".sheaf"), true, true),
            SheafPolicy::VirtualRunDir => (PathBuf::from(".sheaf").join("run"), true, true),
            SheafPolicy::ReadOnlyBacking { rel } => (rel.clone(), true, false),
            SheafPolicy::VirtualMountJson => (PathBuf::from(".sheaf").join("FORMAT"), true, false),
            SheafPolicy::Denied => return STATUS_ACCESS_DENIED,
        };
        let backing_root = {
            ctx.state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .backing_root
                .clone()
        };
        let abs = join_rel(&backing_root, &query_rel);
        let wide = to_wide_nul(&abs);
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                FILE_READ_ATTRIBUTES | READ_CONTROL,
                WIN_SHARE_ALL,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return nt_status_from_last_error(&ctx.api);
        }
        let mut bhfi: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        let ok_info = unsafe { GetFileInformationByHandle(handle, &mut bhfi) };
        if ok_info == 0 {
            let status = nt_status_from_last_error(&ctx.api);
            unsafe { CloseHandle(handle) };
            return status;
        }
        if matches!(policy, SheafPolicy::NotSheaf)
            && !rel.as_os_str().is_empty()
            && (bhfi.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0
        {
            unsafe { CloseHandle(handle) };
            return STATUS_ACCESS_DENIED;
        }
        if !p_file_attributes.is_null() {
            let mut attrs = bhfi.dwFileAttributes;
            if force_dir {
                attrs = FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY;
            } else if force_readonly {
                attrs = (attrs & !FILE_ATTRIBUTE_DIRECTORY) | FILE_ATTRIBUTE_READONLY;
            }
            unsafe { *p_file_attributes = attrs };
        }
        if !p_security_descriptor_size.is_null() {
            let mut needed: u32 = 0;
            let cap = unsafe { *p_security_descriptor_size } as u32;
            let ok_sec = unsafe {
                GetKernelObjectSecurity(
                    handle,
                    OWNER_SECURITY_INFORMATION
                        | GROUP_SECURITY_INFORMATION
                        | DACL_SECURITY_INFORMATION,
                    security_descriptor as PSECURITY_DESCRIPTOR,
                    cap,
                    &mut needed,
                )
            };
            unsafe { *p_security_descriptor_size = needed as usize };
            if ok_sec == 0 {
                let status = nt_status_from_last_error(&ctx.api);
                unsafe { CloseHandle(handle) };
                return status;
            }
        }
        unsafe { CloseHandle(handle) };
        STATUS_SUCCESS
    })
}

unsafe extern "system" fn cb_create(
    fs: *mut FspFileSystem,
    file_name: *mut u16,
    create_options: u32,
    granted_access: u32,
    mut file_attributes: u32,
    security_descriptor: *mut c_void,
    _allocation_size: u64,
    p_file_context: *mut *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let raw_name = unsafe { pwstr_to_osstring(file_name) };
        let Some(rel) = normalize_win_rel(&raw_name.to_string_lossy()) else {
            return STATUS_OBJECT_NAME_INVALID;
        };
        if !matches!(classify_sheaf_path(&rel), SheafPolicy::NotSheaf) {
            return STATUS_ACCESS_DENIED;
        }
        let pid = unsafe { (ctx.api.operation_process_id)() };
        let abs = {
            let st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            join_rel(&st.backing_root, &rel)
        };
        let is_dir = (create_options & FILE_DIRECTORY_FILE) != 0;
        let delete_on_close = (create_options & FILE_DELETE_ON_CLOSE) != 0;
        let mut create_flags = FILE_FLAG_BACKUP_SEMANTICS;
        if delete_on_close {
            create_flags |= FILE_FLAG_DELETE_ON_CLOSE;
        }
        if is_dir {
            file_attributes |= FILE_ATTRIBUTE_DIRECTORY;
        } else {
            file_attributes &= !FILE_ATTRIBUTE_DIRECTORY;
            if file_attributes == 0 {
                file_attributes = FILE_ATTRIBUTE_NORMAL;
            }
        }
        let sa = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: security_descriptor,
            bInheritHandle: 0,
        };
        let wide = to_wide_nul(&abs);
        let desired_access = granted_access | FILE_READ_ATTRIBUTES | READ_CONTROL;
        let handle = if is_dir {
            if unsafe { CreateDirectoryW(wide.as_ptr(), &sa) } == 0 {
                return nt_status_from_last_error(&ctx.api);
            }
            let h = unsafe {
                CreateFileW(
                    wide.as_ptr(),
                    desired_access,
                    WIN_SHARE_ALL,
                    null(),
                    OPEN_EXISTING,
                    create_flags | file_attributes,
                    null_mut(),
                )
            };
            if h == INVALID_HANDLE_VALUE {
                let status = nt_status_from_last_error(&ctx.api);
                unsafe { RemoveDirectoryW(wide.as_ptr()) };
                return status;
            }
            h
        } else {
            let h = unsafe {
                CreateFileW(
                    wide.as_ptr(),
                    desired_access,
                    WIN_SHARE_ALL,
                    &sa,
                    CREATE_NEW,
                    create_flags | file_attributes,
                    null_mut(),
                )
            };
            if h == INVALID_HANDLE_VALUE {
                return nt_status_from_last_error(&ctx.api);
            }
            h
        };
        let status = unsafe { file_info_from_handle(&ctx.api, handle, &mut *file_info) };
        if !nt_success(status) {
            unsafe { CloseHandle(handle) };
            return status;
        }
        let Some(identity) = backing_identity_from_handle(handle) else {
            unsafe { CloseHandle(handle) };
            return STATUS_INTERNAL_ERROR;
        };

        let writable = !is_dir && is_writable_access(granted_access);
        let mut should_wake = false;
        let (node_id, actor) = {
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            let actor = st.attribution.actor_for_pid(pid);
            let nid = attach_or_create_node(&mut st, rel.clone(), identity);
            let key = path_key(&rel);
            let settle_due = Instant::now() + Duration::from_millis(st.options.settle_ms);
            if !is_dir {
                st.recent_creates.insert(key, settle_due);
            }
            if let Some(node) = st.nodes.get_mut(&nid) {
                node.live_opens += 1;
                if writable {
                    node.writable_opens += 1;
                    node.dirty = true;
                    if node.last_capture.is_none() {
                        node.last_capture = Some(Instant::now());
                    }
                    node.last_actor = actor.clone();
                }
                if delete_on_close {
                    node.delete_pending = true;
                }
            }
            if is_dir && !hard_ignored_rel(&rel) {
                st.classifier.note_dir(&abs);
                if matches!(st.classifier.classify(&abs, true), PathClass::Tracked) {
                    st.outbox.push_back(CaptureEvent::Mkdir {
                        path: rel.clone(),
                        mode: DEFAULT_DIR_MODE,
                        meta: CaptureMeta {
                            actor: actor.clone(),
                            session: None,
                            read_base: None,
                            op_group: None,
                            provenance: Provenance::Unknown,
                        },
                    });
                    should_wake = true;
                }
            }
            (nid, actor)
        };
        if should_wake {
            ctx.wake.notify();
        }

        let boxed = Box::new(OpenContext {
            kind: OpenKind::Backing {
                handle,
                node_id,
                rel,
                writable,
                wrote: false,
                cleaned_up: false,
                delete_pending: delete_on_close,
                read_only_view: false,
                actor,
                proof: ReadProof::Unseen,
            },
            dir_buffer: null_mut(),
        });
        unsafe { *p_file_context = Box::into_raw(boxed).cast() };
        STATUS_SUCCESS
    })
}

unsafe extern "system" fn cb_open(
    fs: *mut FspFileSystem,
    file_name: *mut u16,
    create_options: u32,
    granted_access: u32,
    p_file_context: *mut *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let raw_name = unsafe { pwstr_to_osstring(file_name) };
        let Some(rel) = normalize_win_rel(&raw_name.to_string_lossy()) else {
            return STATUS_OBJECT_NAME_INVALID;
        };
        let policy = classify_sheaf_path(&rel);
        match policy {
            SheafPolicy::Denied => return STATUS_ACCESS_DENIED,
            SheafPolicy::VirtualRootDir | SheafPolicy::VirtualRunDir => {
                if is_mutating_open(granted_access, create_options) {
                    return STATUS_ACCESS_DENIED;
                }
                let backing_dir = {
                    let st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                    join_rel(&st.backing_root, &rel)
                };
                let wide = to_wide_nul(&backing_dir);
                let h = unsafe {
                    CreateFileW(
                        wide.as_ptr(),
                        FILE_READ_ATTRIBUTES,
                        WIN_SHARE_ALL,
                        null(),
                        OPEN_EXISTING,
                        FILE_FLAG_BACKUP_SEMANTICS,
                        null_mut(),
                    )
                };
                if h != INVALID_HANDLE_VALUE {
                    let _ = unsafe { file_info_from_handle(&ctx.api, h, &mut *file_info) };
                    unsafe { CloseHandle(h) };
                }
                unsafe {
                    (*file_info).file_attributes =
                        FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY;
                    (*file_info).file_size = 0;
                    (*file_info).allocation_size = 0;
                }
                let boxed = Box::new(OpenContext {
                    kind: OpenKind::VirtualDir { rel },
                    dir_buffer: null_mut(),
                });
                unsafe { *p_file_context = Box::into_raw(boxed).cast() };
                return STATUS_SUCCESS;
            }
            SheafPolicy::VirtualMountJson => {
                if is_mutating_open(granted_access, create_options) {
                    return STATUS_ACCESS_DENIED;
                }
                let bytes = {
                    ctx.state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .mount_descriptor_json
                        .clone()
                };
                unsafe {
                    *file_info = FspFsctlFileInfo::default();
                    (*file_info).file_attributes = FILE_ATTRIBUTE_READONLY;
                    (*file_info).file_size = bytes.len() as u64;
                    (*file_info).allocation_size =
                        (bytes.len() as u64).div_ceil(ALLOCATION_UNIT) * ALLOCATION_UNIT;
                }
                let boxed = Box::new(OpenContext {
                    kind: OpenKind::VirtualMountJson { bytes },
                    dir_buffer: null_mut(),
                });
                unsafe { *p_file_context = Box::into_raw(boxed).cast() };
                return STATUS_SUCCESS;
            }
            SheafPolicy::ReadOnlyBacking { .. } => {
                if is_mutating_open(granted_access, create_options) {
                    return STATUS_ACCESS_DENIED;
                }
            }
            SheafPolicy::NotSheaf => {}
        }

        let read_only_view = matches!(policy, SheafPolicy::ReadOnlyBacking { .. });
        let pid = unsafe { (ctx.api.operation_process_id)() };
        let abs = {
            let st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            join_rel(&st.backing_root, &rel)
        };
        let mut create_flags = FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT;
        let delete_on_close = !read_only_view && (create_options & FILE_DELETE_ON_CLOSE) != 0;
        if delete_on_close {
            create_flags |= FILE_FLAG_DELETE_ON_CLOSE;
        }
        let wide = to_wide_nul(&abs);
        let desired_access = if read_only_view {
            FILE_READ_ATTRIBUTES | FILE_READ_DATA | READ_CONTROL
        } else {
            granted_access | FILE_READ_ATTRIBUTES | READ_CONTROL
        };
        let handle = unsafe {
            CreateFileW(
                wide.as_ptr(),
                desired_access,
                WIN_SHARE_ALL,
                null(),
                OPEN_EXISTING,
                create_flags,
                null_mut(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return nt_status_from_last_error(&ctx.api);
        }
        let status = unsafe { file_info_from_handle(&ctx.api, handle, &mut *file_info) };
        if !nt_success(status) {
            unsafe { CloseHandle(handle) };
            return status;
        }
        let is_dir = unsafe { ((*file_info).file_attributes & FILE_ATTRIBUTE_DIRECTORY) != 0 };
        let is_reparse =
            unsafe { ((*file_info).file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 };
        if is_reparse && !rel.as_os_str().is_empty() && !read_only_view {
            unsafe { CloseHandle(handle) };
            return STATUS_ACCESS_DENIED;
        }
        let Some(identity) = backing_identity_from_handle(handle) else {
            unsafe { CloseHandle(handle) };
            return STATUS_INTERNAL_ERROR;
        };

        let writable = !read_only_view && !is_dir && is_writable_access(granted_access);
        let (node_id, actor, initial_proof) = {
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            let actor = st.attribution.actor_for_pid(pid);
            let nid = attach_or_create_node(&mut st, rel.clone(), identity);
            let proof = if read_only_view {
                ReadProof::Unseen
            } else {
                let node = st.nodes.get_mut(&nid).unwrap();
                node.live_opens += 1;
                if writable {
                    node.writable_opens += 1;
                    node.last_actor = actor.clone();
                }
                if delete_on_close {
                    node.delete_pending = true;
                }
                if let Some(proj) = &node.committed {
                    // Conservative Hint only on open; never Authoritative without verified proof.
                    ReadProof::Hint {
                        mask: proj.mask.clone(),
                        revision: node.committed_revision,
                    }
                } else {
                    ReadProof::Unseen
                }
            };
            (nid, actor, proof)
        };

        let boxed = Box::new(OpenContext {
            kind: OpenKind::Backing {
                handle,
                node_id,
                rel,
                writable,
                wrote: false,
                cleaned_up: false,
                delete_pending: delete_on_close,
                read_only_view,
                actor,
                proof: initial_proof,
            },
            dir_buffer: null_mut(),
        });
        unsafe { *p_file_context = Box::into_raw(boxed).cast() };
        STATUS_SUCCESS
    })
}

unsafe extern "system" fn cb_overwrite(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    mut file_attributes: u32,
    replace_file_attributes: u8,
    allocation_size: u64,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            node_id,
            wrote,
            read_only_view,
            actor,
            proof,
            ..
        } = &mut open.kind
        else {
            return STATUS_ACCESS_DENIED;
        };
        if *read_only_view {
            return STATUS_ACCESS_DENIED;
        }
        let mut basic = FILE_BASIC_INFO::default();
        if replace_file_attributes != 0 {
            if file_attributes == 0 {
                file_attributes = FILE_ATTRIBUTE_NORMAL;
            }
            basic.FileAttributes = file_attributes;
            if unsafe {
                SetFileInformationByHandle(
                    *handle,
                    FileBasicInfo,
                    (&raw const basic).cast(),
                    std::mem::size_of::<FILE_BASIC_INFO>() as u32,
                )
            } == 0
            {
                return nt_status_from_last_error(&ctx.api);
            }
        } else if file_attributes != 0 {
            let mut cur_basic = FILE_BASIC_INFO::default();
            let mut bhfi: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
            if unsafe { GetFileInformationByHandle(*handle, &mut bhfi) } == 0 {
                return nt_status_from_last_error(&ctx.api);
            }
            let combined = file_attributes | bhfi.dwFileAttributes;
            if combined != bhfi.dwFileAttributes {
                cur_basic.FileAttributes = combined;
                if unsafe {
                    SetFileInformationByHandle(
                        *handle,
                        FileBasicInfo,
                        (&raw const cur_basic).cast(),
                        std::mem::size_of::<FILE_BASIC_INFO>() as u32,
                    )
                } == 0
                {
                    return nt_status_from_last_error(&ctx.api);
                }
            }
        }
        let alloc = FILE_ALLOCATION_INFO {
            AllocationSize: allocation_size as i64,
        };
        if unsafe {
            SetFileInformationByHandle(
                *handle,
                FileAllocationInfo,
                (&raw const alloc).cast(),
                std::mem::size_of::<FILE_ALLOCATION_INFO>() as u32,
            )
        } == 0
        {
            return nt_status_from_last_error(&ctx.api);
        }
        *wrote = true;
        *proof = ReadProof::Ambiguous;
        {
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(node) = st.nodes.get_mut(node_id) {
                node.dirty = true;
                if node.last_capture.is_none() {
                    node.last_capture = Some(Instant::now());
                }
                node.mutation_epoch += 1;
                if let Some(a) = actor.as_ref() {
                    node.last_actor = Some(a.clone());
                }
                node.last_proof = ReadProof::Ambiguous;
            }
        }
        unsafe { file_info_from_handle(&ctx.api, *handle, &mut *file_info) }
    })
}

unsafe extern "system" fn cb_read(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    buffer: *mut c_void,
    offset: u64,
    length: u32,
    p_bytes_transferred: *mut u32,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        match &mut open.kind {
            OpenKind::VirtualMountJson { bytes } => {
                let start = usize::try_from(offset).unwrap_or(usize::MAX);
                if start >= bytes.len() {
                    unsafe { *p_bytes_transferred = 0 };
                    return STATUS_END_OF_FILE;
                }
                let avail = (bytes.len() - start).min(length as usize);
                unsafe {
                    std::ptr::copy_nonoverlapping(bytes[start..].as_ptr(), buffer.cast::<u8>(), avail);
                    *p_bytes_transferred = avail as u32;
                }
                STATUS_SUCCESS
            }
            OpenKind::VirtualDir { .. } => STATUS_ACCESS_DENIED,
            OpenKind::Backing {
                handle,
                node_id,
                read_only_view,
                proof,
                ..
            } => {
                let mut ov = OVERLAPPED::default();
                ov.Anonymous.Anonymous.Offset = offset as u32;
                ov.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
                if unsafe { ReadFile(*handle, buffer.cast(), length, p_bytes_transferred, &mut ov) }
                    == 0
                {
                    return nt_status_from_last_error(&ctx.api);
                }
                if length > 0 && unsafe { *p_bytes_transferred } == 0 {
                    return STATUS_END_OF_FILE;
                }
                if !*read_only_view {
                    let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(node) = st.nodes.get_mut(node_id) {
                        if let Some(proj) = &node.committed {
                            if !matches!(proof, ReadProof::Ambiguous) {
                                *proof = ReadProof::Hint {
                                    mask: proj.mask.clone(),
                                    revision: node.committed_revision,
                                };
                                node.last_proof = proof.clone();
                            }
                        }
                    }
                }
                STATUS_SUCCESS
            }
        }
    })
}

unsafe extern "system" fn cb_write(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    buffer: *mut c_void,
    offset: u64,
    mut length: u32,
    write_to_end_of_file: u8,
    constrained_io: u8,
    p_bytes_transferred: *mut u32,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            node_id,
            writable,
            wrote,
            read_only_view,
            actor,
            proof,
            ..
        } = &mut open.kind
        else {
            return STATUS_ACCESS_DENIED;
        };
        if *read_only_view || (!*writable && constrained_io == 0) {
            return STATUS_ACCESS_DENIED;
        }
        if constrained_io != 0 {
            let mut size: i64 = 0;
            if unsafe { GetFileSizeEx(*handle, &mut size) } == 0 {
                return nt_status_from_last_error(&ctx.api);
            }
            let eof = size.max(0) as u64;
            if offset >= eof {
                unsafe { *p_bytes_transferred = 0 };
                return STATUS_SUCCESS;
            }
            let remain = (eof - offset).min(length as u64);
            length = remain as u32;
        }
        let mut ov = OVERLAPPED::default();
        if write_to_end_of_file != 0 {
            ov.Anonymous.Anonymous.Offset = u32::MAX;
            ov.Anonymous.Anonymous.OffsetHigh = u32::MAX;
        } else {
            ov.Anonymous.Anonymous.Offset = offset as u32;
            ov.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
        }
        if unsafe { WriteFile(*handle, buffer.cast(), length, p_bytes_transferred, &mut ov) } == 0
        {
            return nt_status_from_last_error(&ctx.api);
        }
        *wrote = true;
        {
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(node) = st.nodes.get_mut(node_id) {
                node.dirty = true;
                if node.last_capture.is_none() {
                    node.last_capture = Some(Instant::now());
                }
                node.mutation_epoch += 1;
                if constrained_io != 0 {
                    node.last_actor = None;
                    node.last_proof = ReadProof::Ambiguous;
                    *proof = ReadProof::Ambiguous;
                } else {
                    if let Some(a) = actor.as_ref() {
                        node.last_actor = Some(a.clone());
                    }
                    node.last_proof = proof.clone();
                }
            }
        }
        unsafe { file_info_from_handle(&ctx.api, *handle, &mut *file_info) }
    })
}

unsafe extern "system" fn cb_flush(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        if file_context.is_null() {
            // Whole-volume flush: wake delivery loop and return SUCCESS (passthrough.c:369).
            ctx.wake.notify();
            return STATUS_SUCCESS;
        }
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            node_id,
            read_only_view,
            ..
        } = &mut open.kind
        else {
            return STATUS_SUCCESS;
        };
        if unsafe { FlushFileBuffers(*handle) } == 0 {
            return nt_status_from_last_error(&ctx.api);
        }
        let status = unsafe { file_info_from_handle(&ctx.api, *handle, &mut *file_info) };
        if !nt_success(status) {
            return status;
        }
        if !*read_only_view {
            let captured = {
                let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                capture_dirty_node(&mut st, *node_id, false, false).unwrap_or(false)
            };
            if captured {
                ctx.wake.notify();
            }
        }
        STATUS_SUCCESS
    })
}

unsafe extern "system" fn cb_get_file_info(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &*(file_context.cast::<OpenContext>()) };
        match &open.kind {
            OpenKind::VirtualDir { .. } => {
                unsafe {
                    *file_info = FspFsctlFileInfo::default();
                    (*file_info).file_attributes =
                        FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY;
                }
                STATUS_SUCCESS
            }
            OpenKind::VirtualMountJson { bytes } => {
                unsafe {
                    *file_info = FspFsctlFileInfo::default();
                    (*file_info).file_attributes = FILE_ATTRIBUTE_READONLY;
                    (*file_info).file_size = bytes.len() as u64;
                    (*file_info).allocation_size =
                        (bytes.len() as u64).div_ceil(ALLOCATION_UNIT) * ALLOCATION_UNIT;
                }
                STATUS_SUCCESS
            }
            OpenKind::Backing { handle, .. } => {
                unsafe { file_info_from_handle(&ctx.api, *handle, &mut *file_info) }
            }
        }
    })
}

unsafe extern "system" fn cb_set_basic_info(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    mut file_attributes: u32,
    creation_time: u64,
    last_access_time: u64,
    last_write_time: u64,
    _change_time: u64,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &*(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            read_only_view,
            ..
        } = &open.kind
        else {
            return STATUS_ACCESS_DENIED;
        };
        if *read_only_view {
            return STATUS_ACCESS_DENIED;
        }
        if file_attributes == INVALID_FILE_ATTRIBUTES {
            file_attributes = 0;
        } else if file_attributes == 0 {
            file_attributes = FILE_ATTRIBUTE_NORMAL;
        }
        let basic = FILE_BASIC_INFO {
            CreationTime: creation_time as i64,
            LastAccessTime: last_access_time as i64,
            LastWriteTime: last_write_time as i64,
            ChangeTime: 0,
            FileAttributes: file_attributes,
        };
        if unsafe {
            SetFileInformationByHandle(
                *handle,
                FileBasicInfo,
                (&raw const basic).cast(),
                std::mem::size_of::<FILE_BASIC_INFO>() as u32,
            )
        } == 0
        {
            return nt_status_from_last_error(&ctx.api);
        }
        unsafe { file_info_from_handle(&ctx.api, *handle, &mut *file_info) }
    })
}

unsafe extern "system" fn cb_set_file_size(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    new_size: u64,
    set_allocation_size: u8,
    file_info: *mut FspFsctlFileInfo,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            node_id,
            writable,
            wrote,
            read_only_view,
            actor,
            proof,
            ..
        } = &mut open.kind
        else {
            return STATUS_ACCESS_DENIED;
        };
        if *read_only_view || !*writable {
            return STATUS_ACCESS_DENIED;
        }
        if set_allocation_size != 0 {
            let alloc = FILE_ALLOCATION_INFO {
                AllocationSize: new_size as i64,
            };
            if unsafe {
                SetFileInformationByHandle(
                    *handle,
                    FileAllocationInfo,
                    (&raw const alloc).cast(),
                    std::mem::size_of::<FILE_ALLOCATION_INFO>() as u32,
                )
            } == 0
            {
                return nt_status_from_last_error(&ctx.api);
            }
        } else {
            let eof = FILE_END_OF_FILE_INFO {
                EndOfFile: new_size as i64,
            };
            if unsafe {
                SetFileInformationByHandle(
                    *handle,
                    FileEndOfFileInfo,
                    (&raw const eof).cast(),
                    std::mem::size_of::<FILE_END_OF_FILE_INFO>() as u32,
                )
            } == 0
            {
                return nt_status_from_last_error(&ctx.api);
            }
            *wrote = true;
            *proof = ReadProof::Ambiguous;
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(node) = st.nodes.get_mut(node_id) {
                node.dirty = true;
                if node.last_capture.is_none() {
                    node.last_capture = Some(Instant::now());
                }
                node.mutation_epoch += 1;
                node.last_proof = ReadProof::Ambiguous;
                if let Some(a) = actor.as_ref() {
                    node.last_actor = Some(a.clone());
                }
            }
        }
        unsafe { file_info_from_handle(&ctx.api, *handle, &mut *file_info) }
    })
}

unsafe extern "system" fn cb_set_delete(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    _file_name: *mut u16,
    delete_file: u8,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            node_id,
            delete_pending,
            read_only_view,
            ..
        } = &mut open.kind
        else {
            return STATUS_ACCESS_DENIED;
        };
        if *read_only_view {
            return STATUS_ACCESS_DENIED;
        }
        let disp = FILE_DISPOSITION_INFO {
            DeleteFile: delete_file != 0,
        };
        if unsafe {
            SetFileInformationByHandle(
                *handle,
                FileDispositionInfo,
                (&raw const disp).cast(),
                std::mem::size_of::<FILE_DISPOSITION_INFO>() as u32,
            )
        } == 0
        {
            return nt_status_from_last_error(&ctx.api);
        }
        let del = delete_file != 0;
        *delete_pending = del;
        let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(node) = st.nodes.get_mut(node_id) {
            node.delete_pending = del;
        }
        STATUS_SUCCESS
    })
}

unsafe extern "system" fn cb_rename(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    file_name: *mut u16,
    new_file_name: *mut u16,
    replace_if_exists: u8,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let raw_from = unsafe { pwstr_to_osstring(file_name) };
        let raw_to = unsafe { pwstr_to_osstring(new_file_name) };
        let Some(from_rel) = normalize_win_rel(&raw_from.to_string_lossy()) else {
            return STATUS_OBJECT_NAME_INVALID;
        };
        let Some(to_rel) = normalize_win_rel(&raw_to.to_string_lossy()) else {
            return STATUS_OBJECT_NAME_INVALID;
        };
        if !matches!(classify_sheaf_path(&from_rel), SheafPolicy::NotSheaf)
            || !matches!(classify_sheaf_path(&to_rel), SheafPolicy::NotSheaf)
        {
            return STATUS_ACCESS_DENIED;
        }
        let pid = unsafe { (ctx.api.operation_process_id)() };
        let (from_abs, to_abs) = {
            let st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            (
                join_rel(&st.backing_root, &from_rel),
                join_rel(&st.backing_root, &to_rel),
            )
        };
        let from_w = to_wide_nul(&from_abs);
        let to_w = to_wide_nul(&to_abs);
        let flags = if replace_if_exists != 0 {
            MOVEFILE_REPLACE_EXISTING
        } else {
            0
        };
        if unsafe { MoveFileExW(from_w.as_ptr(), to_w.as_ptr(), flags) } == 0 {
            let move_status = nt_status_from_last_error(&ctx.api);
            let mut renamed_by_handle = false;
            if !file_context.is_null() {
                let open = unsafe { &*(file_context.cast::<OpenContext>()) };
                if let OpenKind::Backing { handle, .. } = &open.kind {
                    if *handle != INVALID_HANDLE_VALUE {
                        let to_utf16: Vec<u16> = to_abs.as_os_str().encode_wide().collect();
                        let header_bytes = std::mem::offset_of!(FILE_RENAME_INFO, FileName);
                        let name_bytes = to_utf16.len() * std::mem::size_of::<u16>();
                        let total_bytes =
                            header_bytes + (to_utf16.len() + 1) * std::mem::size_of::<u16>();
                        let mut aligned =
                            vec![0u64; total_bytes.div_ceil(std::mem::size_of::<u64>())];
                        let info_ptr = aligned.as_mut_ptr().cast::<FILE_RENAME_INFO>();
                        unsafe {
                            (*info_ptr).Anonymous.ReplaceIfExists = replace_if_exists != 0;
                            (*info_ptr).RootDirectory = null_mut();
                            (*info_ptr).FileNameLength = name_bytes as u32;
                            let dst = std::ptr::addr_of_mut!((*info_ptr).FileName).cast::<u16>();
                            std::ptr::copy_nonoverlapping(to_utf16.as_ptr(), dst, to_utf16.len());
                            *dst.add(to_utf16.len()) = 0;
                            if SetFileInformationByHandle(
                                *handle,
                                FileRenameInfo,
                                aligned.as_ptr().cast(),
                                total_bytes as u32,
                            ) != 0
                            {
                                renamed_by_handle = true;
                            }
                        }
                    }
                }
            }
            if !renamed_by_handle {
                return move_status;
            }
        }
        if !file_context.is_null() {
            let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
            if let OpenKind::Backing { rel, .. } = &mut open.kind {
                *rel = to_rel.clone();
            }
        }

        let mut should_wake = false;
        {
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            let actor = st.attribution.actor_for_pid(pid);
            let from_key = path_key(&from_rel);
            let to_key = path_key(&to_rel);
            let pending_from = st.pending_settle.remove(&from_key);
            let recent_from = st.recent_creates.remove(&from_key);

            if from_key != to_key {
                st.pending_settle.remove(&to_key);
                st.recent_creates.remove(&to_key);
            }

            let moved_nid = st.by_path.remove(&from_key);
            if let Some(nid) = moved_nid {
                if from_key != to_key {
                    if let Some(displaced_id) = st.by_path.remove(&to_key) {
                        st.nodes.remove(&displaced_id);
                    }
                }
                if let Some(node) = st.nodes.get_mut(&nid) {
                    node.primary_path = to_rel.clone();
                    node.mutation_epoch += 1;
                    node.last_proof = ReadProof::Ambiguous;
                }
                st.by_path.insert(to_key.clone(), nid);
            }

            if !hard_ignored_rel(&to_rel) {
                st.classifier.refresh_root_rules();
                let to_meta = fs::symlink_metadata(&to_abs);
                let to_is_dir = to_meta.as_ref().map(|m| m.is_dir()).unwrap_or(false);
                let to_class = st.classifier.classify(&to_abs, to_is_dir);

                let from_unsettled = pending_from.is_some()
                    || recent_from.is_some_and(|due| Instant::now() < due)
                    || matches!(
                        st.classifier.classify(&from_abs, to_is_dir),
                        PathClass::Litter
                    );

                if !to_is_dir && matches!(to_class, PathClass::Tracked) {
                    if from_unsettled || hard_ignored_rel(&from_rel) {
                        // Pattern 2 / atomic temp swap: emit destination Upsert only.
                        if let Ok(bytes) = read_backing_bytes_by_path(&to_abs) {
                            st.outbox.push_back(CaptureEvent::Upsert {
                                path: to_rel,
                                bytes,
                                is_symlink: false,
                                mode: DEFAULT_FILE_MODE,
                                meta: CaptureMeta {
                                    actor,
                                    session: None,
                                    read_base: None,
                                    op_group: None,
                                    provenance: Provenance::Unknown,
                                },
                            });
                            if let Some(nid) = moved_nid {
                                if let Some(node) = st.nodes.get_mut(&nid) {
                                    node.dirty = false;
                                    node.last_capture = Some(Instant::now());
                                }
                            }
                            should_wake = true;
                        }
                    } else if !hard_ignored_rel(&from_rel) {
                        st.outbox.push_back(CaptureEvent::Rename {
                            from: from_rel,
                            to: to_rel.clone(),
                            meta: CaptureMeta {
                                actor: actor.clone(),
                                session: None,
                                read_base: None,
                                op_group: None,
                                provenance: Provenance::Unknown,
                            },
                        });
                        if let Some(nid) = moved_nid {
                            if st.nodes.get(&nid).is_some_and(|n| n.dirty) {
                                let _ = capture_dirty_node(&mut st, nid, true, false);
                            }
                        }
                        should_wake = true;
                    }
                } else if to_is_dir && matches!(to_class, PathClass::Tracked) && !hard_ignored_rel(&from_rel)
                {
                    // Rekey descendant nodes on directory rename.
                    let prefix = format!("{from_key}/");
                    let sub_nids: Vec<u64> = st
                        .nodes
                        .iter()
                        .filter_map(|(id, n)| {
                            if path_key(&n.primary_path).starts_with(&prefix) {
                                Some(*id)
                            } else {
                                None
                            }
                        })
                        .collect();
                    for sid in sub_nids {
                        let rekey = st.nodes.get_mut(&sid).and_then(|node| {
                            let tail = node.primary_path.strip_prefix(&from_rel).ok()?;
                            let old_k = path_key(&node.primary_path);
                            let new_sub = to_rel.join(tail);
                            let new_k = path_key(&new_sub);
                            node.primary_path = new_sub;
                            Some((old_k, new_k))
                        });
                        if let Some((old_k, new_k)) = rekey {
                            st.by_path.remove(&old_k);
                            st.by_path.insert(new_k, sid);
                        }
                    }
                    st.outbox.push_back(CaptureEvent::Rename {
                        from: from_rel,
                        to: to_rel,
                        meta: CaptureMeta {
                            actor,
                            session: None,
                            read_base: None,
                            op_group: None,
                            provenance: Provenance::Unknown,
                        },
                    });
                    should_wake = true;
                }
            }
        }
        if should_wake {
            ctx.wake.notify();
        }
        STATUS_SUCCESS
    })
}

unsafe extern "system" fn cb_cleanup(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    _file_name: *mut u16,
    flags: u32,
) {
    guard_void(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            node_id,
            rel,
            writable,
            wrote,
            cleaned_up,
            delete_pending,
            read_only_view,
            actor,
            ..
        } = &mut open.kind
        else {
            return;
        };
        if *read_only_view {
            *cleaned_up = true;
            return;
        }
        if (flags & FSP_CLEANUP_DELETE) != 0 {
            if *handle != INVALID_HANDLE_VALUE {
                unsafe { CloseHandle(*handle) };
                *handle = INVALID_HANDLE_VALUE;
            }
            let abs = {
                ctx.state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .backing_root
                    .clone()
            };
            let full = join_rel(&abs, rel);
            let disappeared = matches!(
                fs::symlink_metadata(&full),
                Err(e) if e.kind() == io::ErrorKind::NotFound
            );
            let mut should_wake = false;
            {
                let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                let key = path_key(rel);
                let unsettled = st.pending_settle.remove(&key).is_some()
                    || st.recent_creates.remove(&key).is_some();
                if let Some(node) = st.nodes.get_mut(node_id) {
                    if *writable && !*cleaned_up && node.writable_opens > 0 {
                        node.writable_opens -= 1;
                    }
                    node.dirty = false;
                }
                *cleaned_up = true;
                if disappeared {
                    remove_node(&mut st, *node_id);
                    if !unsettled && !hard_ignored_rel(rel) {
                        st.outbox.push_back(CaptureEvent::Remove {
                            path: rel.clone(),
                            meta: CaptureMeta {
                                actor: actor.clone(),
                                session: None,
                                read_base: None,
                                op_group: None,
                                provenance: Provenance::Unknown,
                            },
                        });
                        should_wake = true;
                    }
                }
            }
            if should_wake {
                ctx.wake.notify();
            }
            return;
        }

        let mut should_wake = false;
        {
            let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut do_capture = false;
            if let Some(node) = st.nodes.get_mut(node_id) {
                if !*cleaned_up {
                    *cleaned_up = true;
                    if *writable && node.writable_opens > 0 {
                        node.writable_opens -= 1;
                    }
                }
                if *wrote {
                    node.dirty = true;
                    if node.last_capture.is_none() {
                        node.last_capture = Some(Instant::now());
                    }
                }
                if node.writable_opens == 0 && node.dirty && !node.delete_pending && !*delete_pending
                {
                    do_capture = true;
                }
            }
            if do_capture {
                if let Ok(queued) = capture_dirty_node(&mut st, *node_id, false, false) {
                    should_wake = queued;
                }
            }
        }
        if should_wake {
            ctx.wake.notify();
        }
    });
}

unsafe extern "system" fn cb_close(fs: *mut FspFileSystem, file_context: *mut c_void) {
    guard_void(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let mut boxed = unsafe { Box::from_raw(file_context.cast::<OpenContext>()) };
        if !boxed.dir_buffer.is_null() {
            unsafe { (ctx.api.delete_dir_buffer)(&mut boxed.dir_buffer) };
        }
        if let OpenKind::Backing {
            handle,
            node_id,
            rel,
            writable,
            wrote,
            cleaned_up,
            read_only_view,
            ..
        } = &mut boxed.kind
        {
            if *handle != INVALID_HANDLE_VALUE {
                unsafe { CloseHandle(*handle) };
                *handle = INVALID_HANDLE_VALUE;
            }
            if !*read_only_view {
                let mut should_wake = false;
                {
                    let mut st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                    let abs = join_rel(&st.backing_root, rel);
                    let disappeared = matches!(
                        fs::symlink_metadata(&abs),
                        Err(e) if e.kind() == io::ErrorKind::NotFound
                    );
                    let mut try_capture = false;
                    let mut remove_after = false;
                    if let Some(node) = st.nodes.get_mut(node_id) {
                        if !*cleaned_up && *writable && node.writable_opens > 0 {
                            node.writable_opens -= 1;
                        }
                        if *wrote {
                            node.dirty = true;
                            if node.last_capture.is_none() {
                                node.last_capture = Some(Instant::now());
                            }
                        }
                        if node.live_opens > 0 {
                            node.live_opens -= 1;
                        }
                        if node.writable_opens == 0 && node.dirty && !disappeared {
                            try_capture = true;
                        }
                        if node.live_opens == 0 && (!node.dirty || disappeared) {
                            remove_after = true;
                        }
                    }
                    if try_capture {
                        if capture_dirty_node(&mut st, *node_id, false, false).unwrap_or(false) {
                            should_wake = true;
                        }
                    }
                    if remove_after
                        && st
                            .nodes
                            .get(node_id)
                            .is_some_and(|n| n.live_opens == 0 && !n.dirty)
                    {
                        remove_node(&mut st, *node_id);
                    }
                }
                if should_wake {
                    ctx.wake.notify();
                }
            }
        }
    });
}

unsafe extern "system" fn cb_get_security(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    security_descriptor: *mut c_void,
    p_security_descriptor_size: *mut usize,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &*(file_context.cast::<OpenContext>()) };
        let (handle, owned_handle) = match &open.kind {
            OpenKind::Backing { handle, .. } => (*handle, false),
            OpenKind::VirtualDir { rel } => {
                let abs = {
                    let st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                    join_rel(&st.backing_root, rel)
                };
                let wide = to_wide_nul(&abs);
                let h = unsafe {
                    CreateFileW(
                        wide.as_ptr(),
                        READ_CONTROL,
                        WIN_SHARE_ALL,
                        null(),
                        OPEN_EXISTING,
                        FILE_FLAG_BACKUP_SEMANTICS,
                        null_mut(),
                    )
                };
                if h == INVALID_HANDLE_VALUE {
                    return nt_status_from_last_error(&ctx.api);
                }
                (h, true)
            }
            OpenKind::VirtualMountJson { .. } => {
                let abs = {
                    ctx.state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .backing_root
                        .join(".sheaf")
                        .join("FORMAT")
                };
                let wide = to_wide_nul(&abs);
                let h = unsafe {
                    CreateFileW(
                        wide.as_ptr(),
                        READ_CONTROL,
                        WIN_SHARE_ALL,
                        null(),
                        OPEN_EXISTING,
                        0,
                        null_mut(),
                    )
                };
                if h == INVALID_HANDLE_VALUE {
                    return nt_status_from_last_error(&ctx.api);
                }
                (h, true)
            }
        };

        let mut needed: u32 = 0;
        let cap = unsafe { *p_security_descriptor_size } as u32;
        let ok = unsafe {
            GetKernelObjectSecurity(
                handle,
                OWNER_SECURITY_INFORMATION | GROUP_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
                security_descriptor as PSECURITY_DESCRIPTOR,
                cap,
                &mut needed,
            )
        };
        unsafe { *p_security_descriptor_size = needed as usize };
        if owned_handle {
            unsafe { CloseHandle(handle) };
        }
        if ok == 0 {
            nt_status_from_last_error(&ctx.api)
        } else {
            STATUS_SUCCESS
        }
    })
}

unsafe extern "system" fn cb_set_security(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    security_information: u32,
    modification_descriptor: *mut c_void,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &*(file_context.cast::<OpenContext>()) };
        let OpenKind::Backing {
            handle,
            read_only_view,
            ..
        } = &open.kind
        else {
            return STATUS_ACCESS_DENIED;
        };
        if *read_only_view {
            return STATUS_ACCESS_DENIED;
        }
        if unsafe {
            SetKernelObjectSecurity(
                *handle,
                security_information,
                modification_descriptor as PSECURITY_DESCRIPTOR,
            )
        } == 0
        {
            nt_status_from_last_error(&ctx.api)
        } else {
            STATUS_SUCCESS
        }
    })
}

fn fill_dir_entry(
    api: &WinFspApi,
    dir_buffer: &mut *mut c_void,
    name: &OsStr,
    attrs: u32,
    size: u64,
    ctime: u64,
    atime: u64,
    wtime: u64,
    status_out: &mut NtStatus,
) -> bool {
    let units: Vec<u16> = name.encode_wide().collect();
    let header_size = std::mem::size_of::<FspFsctlDirInfo>();
    let total = header_size + units.len() * std::mem::size_of::<u16>();
    let words = total.div_ceil(std::mem::size_of::<u64>());
    let mut buf = vec![0u64; words];
    let info_ptr = buf.as_mut_ptr().cast::<FspFsctlDirInfo>();
    unsafe {
        (*info_ptr).size = total as u16;
        (*info_ptr).file_info.file_attributes = attrs;
        (*info_ptr).file_info.reparse_tag = 0;
        (*info_ptr).file_info.file_size = size;
        (*info_ptr).file_info.allocation_size = size.div_ceil(ALLOCATION_UNIT) * ALLOCATION_UNIT;
        (*info_ptr).file_info.creation_time = ctime;
        (*info_ptr).file_info.last_access_time = atime;
        (*info_ptr).file_info.last_write_time = wtime;
        (*info_ptr).file_info.change_time = wtime;
        let dst = buf.as_mut_ptr().cast::<u8>().add(header_size).cast::<u16>();
        std::ptr::copy_nonoverlapping(units.as_ptr(), dst, units.len());
        (api.fill_dir_buffer)(dir_buffer, info_ptr, status_out) != 0
    }
}

unsafe extern "system" fn cb_read_directory(
    fs: *mut FspFileSystem,
    file_context: *mut c_void,
    pattern: *mut u16,
    marker: *mut u16,
    buffer: *mut c_void,
    length: u32,
    p_bytes_transferred: *mut u32,
) -> NtStatus {
    guard_status(|| {
        let ctx = unsafe { ctx_from_fs(fs) };
        let open = unsafe { &mut *(file_context.cast::<OpenContext>()) };
        let mut dir_result = STATUS_SUCCESS;
        let reset = if marker.is_null() { 1 } else { 0 };
        if unsafe { (ctx.api.acquire_dir_buffer)(&mut open.dir_buffer, reset, &mut dir_result) } != 0
        {
            match &open.kind {
                OpenKind::VirtualDir { rel } => {
                    let pat = if pattern.is_null() {
                        "*".to_string()
                    } else {
                        unsafe { pwstr_to_osstring(pattern) }
                            .to_string_lossy()
                            .to_string()
                    };
                    let (backing_root, desc_len) = {
                        let st = ctx.state.lock().unwrap_or_else(|e| e.into_inner());
                        (st.backing_root.clone(), st.mount_descriptor_json.len() as u64)
                    };
                    let entries: Vec<(&str, u32, u64)> = if rel.components().count() == 1 {
                        vec![
                            (".", FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY, 0),
                            ("..", FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY, 0),
                            ("FORMAT", FILE_ATTRIBUTE_READONLY, 0),
                            ("PROFILE", FILE_ATTRIBUTE_READONLY, 0),
                            ("STORE_ID", FILE_ATTRIBUTE_READONLY, 0),
                            ("run", FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY, 0),
                        ]
                    } else {
                        vec![
                            (".", FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY, 0),
                            ("..", FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_READONLY, 0),
                            ("control-v2.endpoint", FILE_ATTRIBUTE_READONLY, 0),
                            ("mount-v1.json", FILE_ATTRIBUTE_READONLY, desc_len),
                        ]
                    };
                    for (name, attrs, default_sz) in entries {
                        if !win_pattern_matches(&pat, name) {
                            continue;
                        }
                        let mut sz = default_sz;
                        if name != "." && name != ".." && name != "mount-v1.json" {
                            let p = join_rel(&backing_root, rel).join(name);
                            let Ok(meta) = fs::symlink_metadata(&p) else {
                                continue;
                            };
                            if !meta.is_dir() {
                                sz = meta.len();
                            }
                        }
                        if !fill_dir_entry(
                            &ctx.api,
                            &mut open.dir_buffer,
                            OsStr::new(name),
                            attrs,
                            sz,
                            0,
                            0,
                            0,
                            &mut dir_result,
                        ) {
                            break;
                        }
                    }
                }
                OpenKind::Backing { handle, .. } => {
                    let pat = if pattern.is_null() {
                        OsString::from("*")
                    } else {
                        unsafe { pwstr_to_osstring(pattern) }
                    };
                    let mut full_dir = vec![0u16; 1024];
                    let dir_len = unsafe {
                        GetFinalPathNameByHandleW(*handle, full_dir.as_mut_ptr(), 1023, 0)
                    };
                    if dir_len == 0 {
                        dir_result = nt_status_from_last_error(&ctx.api);
                    } else {
                        let mut search = OsString::from_wide(&full_dir[..dir_len as usize]);
                        if !search.to_string_lossy().ends_with('\\') {
                            search.push("\\");
                        }
                        search.push(&pat);
                        let search_w: Vec<u16> =
                            search.encode_wide().chain(std::iter::once(0)).collect();
                        let mut find_data: WIN32_FIND_DATAW = unsafe { std::mem::zeroed() };
                        let find_handle =
                            unsafe { FindFirstFileW(search_w.as_ptr(), &mut find_data) };
                        if find_handle != INVALID_HANDLE_VALUE {
                            loop {
                                let name_len = find_data
                                    .cFileName
                                    .iter()
                                    .position(|&c| c == 0)
                                    .unwrap_or(find_data.cFileName.len());
                                let entry_name =
                                    OsString::from_wide(&find_data.cFileName[..name_len]);
                                let skip = entry_name
                                    .to_string_lossy()
                                    .starts_with(".sheaf-txn-");
                                if !skip {
                                    let size = ((find_data.nFileSizeHigh as u64) << 32)
                                        | (find_data.nFileSizeLow as u64);
                                    let ct = ((find_data.ftCreationTime.dwHighDateTime as u64)
                                        << 32)
                                        | (find_data.ftCreationTime.dwLowDateTime as u64);
                                    let at = ((find_data.ftLastAccessTime.dwHighDateTime as u64)
                                        << 32)
                                        | (find_data.ftLastAccessTime.dwLowDateTime as u64);
                                    let wt = ((find_data.ftLastWriteTime.dwHighDateTime as u64)
                                        << 32)
                                        | (find_data.ftLastWriteTime.dwLowDateTime as u64);
                                    if !fill_dir_entry(
                                        &ctx.api,
                                        &mut open.dir_buffer,
                                        &entry_name,
                                        find_data.dwFileAttributes,
                                        size,
                                        ct,
                                        at,
                                        wt,
                                        &mut dir_result,
                                    ) {
                                        break;
                                    }
                                }
                                if unsafe { FindNextFileW(find_handle, &mut find_data) } == 0 {
                                    break;
                                }
                            }
                            unsafe { FindClose(find_handle) };
                        }
                    }
                }
                OpenKind::VirtualMountJson { .. } => {
                    dir_result = STATUS_INVALID_DEVICE_REQUEST;
                }
            }
            unsafe { (ctx.api.release_dir_buffer)(&mut open.dir_buffer) };
        }
        if !nt_success(dir_result) {
            return dir_result;
        }
        unsafe {
            (ctx.api.read_dir_buffer)(
                &mut open.dir_buffer,
                marker,
                buffer,
                length,
                p_bytes_transferred,
            );
        }
        STATUS_SUCCESS
    })
}

fn win_pattern_matches(pattern: &str, name: &str) -> bool {
    let pat_lower = pattern.to_ascii_lowercase();
    if pat_lower.is_empty() || pat_lower == "*" || pat_lower == "*.*" {
        return true;
    }
    let p: Vec<char> = pat_lower.chars().collect();
    let n: Vec<char> = name.to_ascii_lowercase().chars().collect();
    let (mut pi, mut ni) = (0usize, 0usize);
    let (mut star_p, mut star_n) = (None, 0usize);
    while ni < n.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == n[ni]) {
            pi += 1;
            ni += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_p = Some(pi);
            star_n = ni;
            pi += 1;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_n += 1;
            ni = star_n;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn build_interface() -> FspFileSystemInterface {
    FspFileSystemInterface {
        get_volume_info: Some(cb_get_volume_info),
        set_volume_label: Some(cb_set_volume_label),
        get_security_by_name: Some(cb_get_security_by_name),
        create: Some(cb_create),
        open: Some(cb_open),
        overwrite: Some(cb_overwrite),
        cleanup: Some(cb_cleanup),
        close: Some(cb_close),
        read: Some(cb_read),
        write: Some(cb_write),
        flush: Some(cb_flush),
        get_file_info: Some(cb_get_file_info),
        set_basic_info: Some(cb_set_basic_info),
        set_file_size: Some(cb_set_file_size),
        rename: Some(cb_rename),
        get_security: Some(cb_get_security),
        set_security: Some(cb_set_security),
        read_directory: Some(cb_read_directory),
        set_delete: Some(cb_set_delete),
        ..Default::default()
    }
}
