//! Windows Tier W watcher backend (design §4.1, milestone W3).
//!
//! # Observation model
//!
//! A dedicated overlapped `ReadDirectoryChangesW` thread monitors the
//! repository root recursively (`bWatchSubtree = TRUE`), queued before
//! `initial_scan` (watch-then-scan) so changes arriving during startup scan are
//! retained in the channel and deduplicated against post-scan state.
//!
//! * File reads open a single handle (`FILE_READ_DATA | FILE_READ_ATTRIBUTES`),
//!   reading `BY_HANDLE_FILE_INFORMATION` and `FILE_BASIC_INFO` before and
//!   after reading file bytes through that same handle.
//! * Sharing violations (`ERROR_SHARING_VIOLATION` / `ERROR_LOCK_VIOLATION`)
//!   back off in `poll` without ever emitting a false `Remove`.
//! * `ReadDirectoryChangesW` queue overflow (`bytes == 0` or
//!   `ERROR_NOTIFY_ENUM_DIR`) schedules a full reconciliation walk.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom},
    os::windows::ffi::{OsStrExt, OsStringExt},
    os::windows::fs::MetadataExt,
    os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
    path::{Component, Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use windows_sys::Win32::Foundation::{
    ERROR_LOCK_VIOLATION, ERROR_NOTIFY_ENUM_DIR, ERROR_SHARING_VIOLATION, HANDLE,
    INVALID_HANDLE_VALUE, WAIT_OBJECT_0,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_ACTION_ADDED, FILE_ACTION_MODIFIED,
    FILE_ACTION_REMOVED, FILE_ACTION_RENAMED_NEW_NAME, FILE_ACTION_RENAMED_OLD_NAME,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_BASIC_INFO, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAG_OVERLAPPED, FILE_LIST_DIRECTORY,
    FILE_NOTIFY_CHANGE_ATTRIBUTES, FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME,
    FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SECURITY, FILE_NOTIFY_CHANGE_SIZE,
    FILE_NOTIFY_INFORMATION, FILE_READ_ATTRIBUTES, FILE_READ_DATA, FILE_SHARE_DELETE,
    FILE_SHARE_READ, FILE_SHARE_WRITE, FileBasicInfo, GetFileInformationByHandle,
    GetFileInformationByHandleEx, OPEN_EXISTING, ReadDirectoryChangesW, SYNCHRONIZE,
};
use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};
use windows_sys::Win32::System::Threading::{
    CreateEventW, INFINITE, ResetEvent, SetEvent, WaitForMultipleObjects,
};

use crate::{
    CaptureBackend, CaptureEvent, CaptureMeta, CaptureOptions, CaptureSink,
    classifier::{self, Classifier, PathClass},
    ring::RecoveryRing,
};

const READ_BUF_BYTES: usize = 64 * 1024;
const READ_BUF_U64S: usize = READ_BUF_BYTES / std::mem::size_of::<u64>();
const WIN_SHARE_ALL: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
const DEFAULT_FILE_MODE: u32 = 0o100644;
const DEFAULT_DIR_MODE: u32 = 0o040755;
const DEFAULT_SYMLINK_MODE: u32 = 0o120777;
const SHARING_BACKOFF: Duration = Duration::from_millis(50);

/// Joins a relative path onto `root` component-by-component so Windows verbatim
/// (`\\?\...`) roots never receive forward slashes.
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

fn to_wide_nul(path: &Path) -> io::Result<Vec<u16>> {
    let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path contains NUL",
        ));
    }
    wide.push(0);
    Ok(wide)
}

fn is_reparse_meta(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink() || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
}

fn meta_mode(meta: &fs::Metadata) -> u32 {
    if is_reparse_meta(meta) {
        DEFAULT_SYMLINK_MODE
    } else if meta.is_dir() {
        DEFAULT_DIR_MODE
    } else {
        DEFAULT_FILE_MODE
    }
}

fn is_sharing_error(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error().map(|c| c as u32),
        Some(c) if c == ERROR_SHARING_VIOLATION || c == ERROR_LOCK_VIOLATION
    ) || err.kind() == io::ErrorKind::WouldBlock
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HandleStat {
    volume_serial: u32,
    file_index: u64,
    size: u64,
    last_write_time: i64,
    change_time: i64,
    attributes: u32,
}

fn stat_from_handle(handle: HANDLE) -> io::Result<HandleStat> {
    let mut bhfi: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    let ok = unsafe { GetFileInformationByHandle(handle, &mut bhfi) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut basic: FILE_BASIC_INFO = unsafe { std::mem::zeroed() };
    let ok_basic = unsafe {
        GetFileInformationByHandleEx(
            handle,
            FileBasicInfo,
            (&raw mut basic).cast(),
            std::mem::size_of::<FILE_BASIC_INFO>() as u32,
        )
    };
    if ok_basic == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(HandleStat {
        volume_serial: bhfi.dwVolumeSerialNumber,
        file_index: ((bhfi.nFileIndexHigh as u64) << 32) | (bhfi.nFileIndexLow as u64),
        size: ((bhfi.nFileSizeHigh as u64) << 32) | (bhfi.nFileSizeLow as u64),
        last_write_time: basic.LastWriteTime,
        change_time: basic.ChangeTime,
        attributes: bhfi.dwFileAttributes,
    })
}

fn read_handle_stat_attr_only(abs: &Path) -> io::Result<HandleStat> {
    let wide = to_wide_nul(abs)?;
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_READ_ATTRIBUTES,
            WIN_SHARE_ALL,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS,
            std::ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(raw as std::os::windows::io::RawHandle) };
    stat_from_handle(handle.as_raw_handle() as HANDLE)
}

/// Last observed NTFS identity/stat tuple plus content hash for one tracked path.
#[derive(Clone, Debug)]
pub struct ObservedState {
    pub volume_serial: u32,
    pub file_index: u64,
    pub size: u64,
    pub last_write_time: i64,
    pub change_time: i64,
    pub attributes: u32,
    pub mode: u32,
    pub is_symlink: bool,
    pub hash: [u8; 32],
}

impl ObservedState {
    fn from_stat(stat: HandleStat, mode: u32, is_symlink: bool, hash: [u8; 32]) -> Self {
        Self {
            volume_serial: stat.volume_serial,
            file_index: stat.file_index,
            size: stat.size,
            last_write_time: stat.last_write_time,
            change_time: stat.change_time,
            attributes: stat.attributes,
            mode,
            is_symlink,
            hash,
        }
    }

    fn stat_matches_handle(&self, stat: &HandleStat) -> bool {
        self.volume_serial == stat.volume_serial
            && self.file_index == stat.file_index
            && self.size == stat.size
            && self.last_write_time == stat.last_write_time
            && self.change_time == stat.change_time
            && self.attributes == stat.attributes
    }

    fn same_as(&self, other: &Self) -> bool {
        self.volume_serial == other.volume_serial
            && self.file_index == other.file_index
            && self.size == other.size
            && self.last_write_time == other.last_write_time
            && self.change_time == other.change_time
            && self.attributes == other.attributes
            && self.mode == other.mode
            && self.is_symlink == other.is_symlink
            && self.hash == other.hash
    }
}

#[derive(Clone, Debug)]
enum PendingKind {
    AwaitUpsert,
    AwaitRing,
    ReadyUpsert { state: ObservedState, bytes: Vec<u8> },
    ReadyRing { bytes: Vec<u8> },
    Mkdir { mode: u32 },
    Remove,
}

#[derive(Clone)]
struct Pending {
    deadline: Instant,
    seq: u64,
    kind: PendingKind,
}

#[derive(Clone)]
struct PendingMove {
    from: Option<PathBuf>,
    to: Option<PathBuf>,
    deadline: Instant,
}

fn pending_sort_key(p: &Pending) -> (Instant, u64) {
    (p.deadline, p.seq)
}

#[derive(Debug)]
struct WinRawEvent {
    action: u32,
    rel: PathBuf,
}

enum WinWatchMsg {
    Batch(Vec<WinRawEvent>),
    Overflow,
    Error(io::Error),
}

fn parse_notify_buffer(buf: &[u8]) -> Vec<WinRawEvent> {
    let mut out = Vec::new();
    let mut offset = 0usize;
    let fixed_size = std::mem::size_of::<FILE_NOTIFY_INFORMATION>();
    let name_offset = std::mem::offset_of!(FILE_NOTIFY_INFORMATION, FileName);
    while offset + name_offset <= buf.len() {
        let ptr = unsafe { buf.as_ptr().add(offset) as *const FILE_NOTIFY_INFORMATION };
        let next_off = unsafe { std::ptr::read_unaligned(&raw const (*ptr).NextEntryOffset) };
        let action = unsafe { std::ptr::read_unaligned(&raw const (*ptr).Action) };
        let name_len =
            unsafe { std::ptr::read_unaligned(&raw const (*ptr).FileNameLength) } as usize;

        if name_len % 2 != 0 || offset + name_offset + name_len > buf.len() {
            break;
        }
        let u16_count = name_len / 2;
        let name_bytes = &buf[offset + name_offset..offset + name_offset + name_len];
        let units: Vec<u16> = name_bytes
            .chunks_exact(2)
            .map(|c| u16::from_le_bytes([c[0], c[1]]))
            .collect();
        debug_assert_eq!(units.len(), u16_count);
        let os_str = std::ffi::OsString::from_wide(&units);
        let rel = normalize_notify_rel(Path::new(&os_str));
        if !rel.as_os_str().is_empty() {
            out.push(WinRawEvent { action, rel });
        }

        if next_off == 0 {
            break;
        }
        let step = next_off as usize;
        if step < name_offset + name_len || offset + step > buf.len() || step < fixed_size.min(name_offset + name_len) {
            break;
        }
        offset += step;
    }
    out
}

fn normalize_notify_rel(raw: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in raw.components() {
        if let Component::Normal(c) = comp {
            out.push(c);
        }
    }
    out
}

fn spawn_watch_thread(
    root: &Path,
) -> io::Result<(
    mpsc::Receiver<WinWatchMsg>,
    Arc<AtomicBool>,
    Arc<OwnedHandle>,
    JoinHandle<()>,
)> {
    let wide = to_wide_nul(root)?;
    let raw_dir = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_LIST_DIRECTORY,
            WIN_SHARE_ALL,
            std::ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OVERLAPPED,
            std::ptr::null_mut(),
        )
    };
    if raw_dir == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let dir_handle =
        unsafe { OwnedHandle::from_raw_handle(raw_dir as std::os::windows::io::RawHandle) };

    let raw_shutdown = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
    if raw_shutdown.is_null() {
        return Err(io::Error::last_os_error());
    }
    let shutdown_event = Arc::new(unsafe {
        OwnedHandle::from_raw_handle(raw_shutdown as std::os::windows::io::RawHandle)
    });
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let (msg_tx, msg_rx) = mpsc::channel();
    let (ready_tx, ready_rx) = mpsc::sync_channel::<io::Result<()>>(1);

    let thread_shutdown_flag = Arc::clone(&shutdown_flag);
    let thread_shutdown_ev = Arc::clone(&shutdown_event);
    let handle = thread::Builder::new()
        .name("sheaf-win-watch".to_owned())
        .spawn(move || {
            watch_loop(
                dir_handle,
                msg_tx,
                ready_tx,
                thread_shutdown_flag,
                thread_shutdown_ev,
            );
        })?;

    match ready_rx.recv() {
        Ok(Ok(())) => Ok((msg_rx, shutdown_flag, shutdown_event, handle)),
        Ok(Err(err)) => {
            shutdown_flag.store(true, Ordering::Release);
            unsafe {
                SetEvent(shutdown_event.as_raw_handle() as HANDLE);
            }
            let _ = handle.join();
            Err(err)
        }
        Err(_) => {
            let _ = handle.join();
            Err(io::Error::other("Windows watch thread exited during startup"))
        }
    }
}

fn watch_loop(
    dir_handle: OwnedHandle,
    msg_tx: mpsc::Sender<WinWatchMsg>,
    ready_tx: mpsc::SyncSender<io::Result<()>>,
    shutdown_flag: Arc<AtomicBool>,
    shutdown_event: Arc<OwnedHandle>,
) {
    let raw_io = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
    if raw_io.is_null() {
        let _ = ready_tx.send(Err(io::Error::last_os_error()));
        return;
    }
    let io_event =
        unsafe { OwnedHandle::from_raw_handle(raw_io as std::os::windows::io::RawHandle) };

    let dir_raw = dir_handle.as_raw_handle() as HANDLE;
    let io_raw = io_event.as_raw_handle() as HANDLE;
    let shut_raw = shutdown_event.as_raw_handle() as HANDLE;
    let filter = FILE_NOTIFY_CHANGE_FILE_NAME
        | FILE_NOTIFY_CHANGE_DIR_NAME
        | FILE_NOTIFY_CHANGE_ATTRIBUTES
        | FILE_NOTIFY_CHANGE_SIZE
        | FILE_NOTIFY_CHANGE_LAST_WRITE
        | FILE_NOTIFY_CHANGE_SECURITY;

    let mut buf = vec![0u64; READ_BUF_U64S];
    let mut ready_tx = Some(ready_tx);

    while !shutdown_flag.load(Ordering::Acquire) {
        unsafe { ResetEvent(io_raw) };
        let mut ov = OVERLAPPED::default();
        ov.hEvent = io_raw;

        let ok = unsafe {
            ReadDirectoryChangesW(
                dir_raw,
                buf.as_mut_ptr().cast(),
                READ_BUF_BYTES as u32,
                1,
                filter,
                std::ptr::null_mut(),
                &mut ov,
                None,
            )
        };
        if ok == 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_NOTIFY_ENUM_DIR as i32) {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Ok(()));
                }
                let _ = msg_tx.send(WinWatchMsg::Overflow);
                continue;
            }
            if let Some(tx) = ready_tx.take() {
                let _ = tx.send(Err(err));
                return;
            }
            if shutdown_flag.load(Ordering::Acquire) {
                break;
            }
            let _ = msg_tx.send(WinWatchMsg::Error(err));
            thread::sleep(Duration::from_millis(50));
            continue;
        }

        if let Some(tx) = ready_tx.take() {
            let _ = tx.send(Ok(()));
        }

        let wait_handles = [io_raw, shut_raw];
        let wait = unsafe { WaitForMultipleObjects(2, wait_handles.as_ptr(), 0, INFINITE) };
        if wait != WAIT_OBJECT_0 {
            unsafe {
                CancelIoEx(dir_raw, &ov);
                let mut dummy = 0u32;
                GetOverlappedResult(dir_raw, &ov, &mut dummy, 1);
            }
            break;
        }

        let mut bytes_transferred = 0u32;
        let completed = unsafe { GetOverlappedResult(dir_raw, &ov, &mut bytes_transferred, 0) };
        if completed == 0 {
            let err = io::Error::last_os_error();
            if shutdown_flag.load(Ordering::Acquire) {
                break;
            }
            if err.raw_os_error() == Some(ERROR_NOTIFY_ENUM_DIR as i32) {
                let _ = msg_tx.send(WinWatchMsg::Overflow);
            } else {
                let _ = msg_tx.send(WinWatchMsg::Error(err));
            }
            continue;
        }

        if bytes_transferred == 0 {
            let _ = msg_tx.send(WinWatchMsg::Overflow);
            continue;
        }
        let n = (bytes_transferred as usize).min(READ_BUF_BYTES);
        let raw_bytes = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), n) };
        let events = parse_notify_buffer(raw_bytes);
        if !events.is_empty() && msg_tx.send(WinWatchMsg::Batch(events)).is_err() {
            break;
        }
    }
}

/// Windows `ReadDirectoryChangesW` watcher backend (Tier W, milestone W3).
pub struct WatcherBackend {
    root: PathBuf,
    options: CaptureOptions,
    classifier: Classifier,
    ring: RecoveryRing,
    msg_rx: mpsc::Receiver<WinWatchMsg>,
    shutdown: Arc<AtomicBool>,
    shutdown_event: Arc<OwnedHandle>,
    thread: Option<JoinHandle<()>>,
    files: BTreeMap<PathBuf, ObservedState>,
    dirs: BTreeMap<PathBuf, u32>,
    pending: BTreeMap<PathBuf, Vec<Pending>>,
    pending_moves: VecDeque<PendingMove>,
    unpaired_old_rename: Option<(PathBuf, Instant)>,
    litter: HashMap<PathBuf, Instant>,
    scan_queue: VecDeque<PathBuf>,
    uncertain_paths: HashSet<PathBuf>,
    full_reconcile: bool,
    last_reconcile: Option<Instant>,
    imported: bool,
    next_seq: u64,
}

impl Drop for WatcherBackend {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        unsafe {
            SetEvent(self.shutdown_event.as_raw_handle() as HANDLE);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl WatcherBackend {
    pub fn new(root: impl Into<PathBuf>, options: CaptureOptions) -> io::Result<Self> {
        let root = root.into().canonicalize()?;
        let classifier = Classifier::new(&root, &options);
        Self::new_with_classifier(root, options, classifier)
    }

    pub fn new_with_classifier(
        root: impl Into<PathBuf>,
        options: CaptureOptions,
        classifier: Classifier,
    ) -> io::Result<Self> {
        let root = root.into().canonicalize()?;
        if classifier.root() != root {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "classifier root {} does not match canonicalized watch root {}",
                    classifier.root().display(),
                    root.display()
                ),
            ));
        }
        let ring = RecoveryRing::new(ring_dir(&root), &options)?;
        let (msg_rx, shutdown, shutdown_event, thread) = spawn_watch_thread(&root)?;
        let mut me = Self {
            root,
            options,
            classifier,
            ring,
            msg_rx,
            shutdown,
            shutdown_event,
            thread: Some(thread),
            files: BTreeMap::new(),
            dirs: BTreeMap::new(),
            pending: BTreeMap::new(),
            pending_moves: VecDeque::new(),
            unpaired_old_rename: None,
            litter: HashMap::new(),
            scan_queue: VecDeque::new(),
            uncertain_paths: HashSet::new(),
            full_reconcile: false,
            last_reconcile: None,
            imported: false,
            next_seq: 0,
        };
        me.initial_scan()?;
        Ok(me)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn options(&self) -> &CaptureOptions {
        &self.options
    }

    pub fn classifier(&self) -> &Classifier {
        &self.classifier
    }

    pub fn classifier_mut(&mut self) -> &mut Classifier {
        &mut self.classifier
    }

    pub fn ring(&self) -> &RecoveryRing {
        &self.ring
    }

    pub fn ring_mut(&mut self) -> &mut RecoveryRing {
        &mut self.ring
    }

    pub fn watch_count(&self) -> usize {
        self.dirs.len() + 1
    }

    /// Number of unsettled watcher items and in-flight rename pairs.
    pub fn pending_count(&self) -> usize {
        self.pending.values().map(Vec::len).sum::<usize>()
            + self.pending_moves.len()
            + usize::from(self.unpaired_old_rename.is_some())
    }

    pub fn is_imported(&self) -> bool {
        self.imported
    }

    pub fn mutation_barrier(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        self.fast_queue_barrier(sink)?;
        self.classifier.refresh_dir_rules();
        self.reconcile_walk(sink, true, false)?;
        self.full_reconcile = false;
        self.last_reconcile = Some(Instant::now());
        Ok(())
    }

    /// Fast queue barrier (Phase B): drain queued OS watcher events, refresh
    /// root rules / note rule changes, emit initial import if not yet
    /// imported, and force-flush pending settles and rename pairings
    /// immediately — **without** running a full `reconcile_walk`.
    ///
    /// How this differs from [`Self::mutation_barrier`]:
    /// * `mutation_barrier` also calls `refresh_dir_rules` and runs a full
    ///   `reconcile_walk` over the entire tree, catching missed changes and
    ///   clearing `full_reconcile` / advancing `last_reconcile`.
    /// * `fast_queue_barrier` skips `reconcile_walk` and preserves
    ///   `full_reconcile` and `last_reconcile`, so any owed tree walk (e.g.
    ///   from queue overflow or rule changes) stays scheduled for the next
    ///   `reconcile`, `poll`, or `mutation_barrier`.
    ///
    /// Preserves the exact error-retention guarantees: if the sink fails,
    /// `imported` is not marked true and uncommitted observations remain
    /// retained in pending/move/litter state for verbatim retry.
    pub fn fast_queue_barrier(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        self.drain_and_refresh_root_rules()?;
        if !self.imported {
            self.emit_import(sink)?;
            self.imported = true;
        }
        self.process_deadlines(sink, true, false)?;
        Ok(())
    }

    /// Synchronize observed watcher state for a single repo-relative path
    /// after the caller has handled and attributed that path synchronously
    /// (Phase B).
    ///
    /// Drains already-queued OS watcher events, cancels any pending items,
    /// litter grace timers, uncertain-path markers, and move endpoints
    /// referencing `rel`, then probes live filesystem metadata
    /// (`symlink_metadata`) and updates `files` / `dirs` so a subsequent
    /// `fast_queue_barrier`, `mutation_barrier`, or `reconcile` emits zero
    /// duplicate capture events for this path.
    ///
    /// Empty/root paths and hard-ignored paths (`.git/`, `.sheaf/`, etc.) are
    /// safely ignored (`Ok(())`); paths outside or escaping the watch root
    /// return `InvalidInput`.
    pub fn sync_observed_path(&mut self, rel: &Path) -> io::Result<()> {
        let Some(rel) = normalize_rel_path(&self.root, rel)? else {
            return Ok(());
        };
        if classifier::hard_ignored_rel(&rel) {
            return Ok(());
        }

        self.drain_and_refresh_root_rules()?;

        let abs = join_rel(&self.root, &rel);
        if rel.file_name().and_then(|n| n.to_str()) == Some(".gitignore") {
            self.classifier.rule_file_touched(&abs);
            self.note_rule_changes();
        }

        match fs::symlink_metadata(&abs) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.drop_tracked_subtree(&rel);
                Ok(())
            }
            Err(e) => Err(e),
            Ok(meta) => {
                let is_dir = meta.is_dir() && !is_reparse_meta(&meta);
                match self.classifier.classify(&abs, is_dir) {
                    PathClass::Tracked => {
                        if is_dir {
                            self.classifier.note_dir(&abs);
                            self.cancel_path_pending(&rel);
                            self.files.remove(&rel);
                            self.uncertain_paths.remove(&rel);
                            self.dirs.insert(rel, meta_mode(&meta));
                            Ok(())
                        } else {
                            match self.read_image_with_retry(&rel, false) {
                                Ok((state, _bytes)) => {
                                    self.drop_tracked_subtree(&rel);
                                    self.files.insert(rel, state);
                                    Ok(())
                                }
                                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                                    self.drop_tracked_subtree(&rel);
                                    Ok(())
                                }
                                Err(e) => Err(e),
                            }
                        }
                    }
                    PathClass::Volatile | PathClass::Litter | PathClass::HardIgnored => {
                        self.drop_tracked_subtree(&rel);
                        Ok(())
                    }
                }
            }
        }
    }

    fn drain_and_refresh_root_rules(&mut self) -> io::Result<()> {
        self.classifier.refresh_root_rules();
        self.drain_events()?;
        self.note_rule_changes();
        Ok(())
    }

    fn settle(&self) -> Duration {
        Duration::from_millis(self.options.settle_ms)
    }

    fn note_rule_changes(&mut self) {
        if self.classifier.take_rules_invalidated() {
            self.full_reconcile = true;
        }
    }

    fn initial_scan(&mut self) -> io::Result<()> {
        self.classifier.note_dir(&self.root);
        let mut queue: VecDeque<PathBuf> = VecDeque::new();
        queue.push_back(PathBuf::new());
        while let Some(rel) = queue.pop_front() {
            let abs = join_rel(&self.root, &rel);
            let children = read_dir_sorted(&abs)?;
            for (name, meta) in children {
                let child = rel.join(&name);
                if classifier::hard_ignored_rel(&child) {
                    continue;
                }
                let abs_child = join_rel(&self.root, &child);
                let is_dir = meta.is_dir() && !is_reparse_meta(&meta);
                let class = self.classifier.classify(&abs_child, is_dir);
                match class {
                    PathClass::HardIgnored => continue,
                    PathClass::Litter => {
                        self.litter.entry(child).or_insert_with(Instant::now);
                    }
                    PathClass::Volatile => {
                        if !is_dir
                            && !is_reparse_meta(&meta)
                            && meta.len() <= self.options.max_volatile_file_bytes
                            && !self.classifier.ring_excluded(&child)
                        {
                            let bytes = fs::read(&abs_child)?;
                            self.ring.insert(&child, &bytes)?;
                        }
                    }
                    PathClass::Tracked => {
                        if is_dir {
                            self.classifier.note_dir(&abs_child);
                            self.dirs.insert(child.clone(), meta_mode(&meta));
                            queue.push_back(child);
                        } else {
                            let (state, _bytes) = self.read_image(&child)?;
                            self.files.insert(child, state);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn read_image(&self, rel: &Path) -> io::Result<(ObservedState, Vec<u8>)> {
        let abs = join_rel(&self.root, rel);
        let meta = fs::symlink_metadata(&abs)?;
        if is_reparse_meta(&meta) {
            let target = fs::read_link(&abs)?;
            let text = target.to_str().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "non-UTF-8 symlink target on Windows",
                )
            })?;
            let bytes = text.as_bytes().to_vec();
            let stat = read_handle_stat_attr_only(&abs)?;
            return Ok((
                ObservedState::from_stat(
                    stat,
                    DEFAULT_SYMLINK_MODE,
                    true,
                    sheaf_core::blob::hash_bytes(&bytes),
                ),
                bytes,
            ));
        }
        if meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("not a file or symlink: {}", rel.display()),
            ));
        }

        let wide = to_wide_nul(&abs)?;
        let raw = unsafe {
            CreateFileW(
                wide.as_ptr(),
                FILE_READ_DATA | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
                WIN_SHARE_ALL,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_OPEN_REPARSE_POINT,
                std::ptr::null_mut(),
            )
        };
        if raw == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        let owned =
            unsafe { OwnedHandle::from_raw_handle(raw as std::os::windows::io::RawHandle) };
        let mut file = File::from(owned);

        for attempt in 0..2 {
            let before = stat_from_handle(file.as_raw_handle() as HANDLE)?;
            if (before.attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "reparse point raced into regular file open",
                ));
            }
            if (before.attributes & FILE_ATTRIBUTE_DIRECTORY) != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("not a file or symlink: {}", rel.display()),
                ));
            }
            if attempt > 0 {
                file.seek(SeekFrom::Start(0))?;
            }
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            let after = stat_from_handle(file.as_raw_handle() as HANDLE)?;
            if before.size == after.size
                && before.last_write_time == after.last_write_time
                && before.change_time == after.change_time
            {
                return Ok((
                    ObservedState::from_stat(
                        after,
                        DEFAULT_FILE_MODE,
                        false,
                        sheaf_core::blob::hash_bytes(&bytes),
                    ),
                    bytes,
                ));
            }
        }
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("file changed while observing {}", rel.display()),
        ))
    }

    fn read_image_with_retry(&self, rel: &Path, defer_sharing: bool) -> io::Result<(ObservedState, Vec<u8>)> {
        if defer_sharing {
            return self.read_image(rel);
        }
        let mut last_err = None;
        for attempt in 0..3 {
            match self.read_image(rel) {
                Ok(ok) => return Ok(ok),
                Err(err) if is_sharing_error(&err) && attempt < 2 => {
                    last_err = Some(err);
                    thread::sleep(Duration::from_millis(20));
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| io::Error::new(io::ErrorKind::WouldBlock, "sharing locked")))
    }

    fn drain_events(&mut self) -> io::Result<()> {
        loop {
            match self.msg_rx.try_recv() {
                Ok(WinWatchMsg::Overflow) => {
                    self.full_reconcile = true;
                    tracing::warn!("Windows watch queue overflowed; full reconciliation scheduled");
                }
                Ok(WinWatchMsg::Error(err)) => return Err(err),
                Ok(WinWatchMsg::Batch(batch)) => {
                    for raw in batch {
                        self.handle_raw_event(raw)?;
                    }
                }
                Err(mpsc::TryRecvError::Empty) => return Ok(()),
                Err(mpsc::TryRecvError::Disconnected) => {
                    return Err(io::Error::other("Windows watch thread disconnected"));
                }
            }
        }
    }

    fn handle_raw_event(&mut self, raw: WinRawEvent) -> io::Result<()> {
        let action = raw.action;
        let rel = raw.rel;
        if action != FILE_ACTION_RENAMED_NEW_NAME {
            if let Some((old, _)) = self.unpaired_old_rename.take() {
                if !classifier::hard_ignored_rel(&old) {
                    self.handle_delete(&old);
                }
            }
        }

        if rel.file_name().and_then(|n| n.to_str()) == Some(".gitignore") {
            let abs = join_rel(&self.root, &rel);
            self.classifier.rule_file_touched(&abs);
        }

        match action {
            FILE_ACTION_ADDED => {
                if !classifier::hard_ignored_rel(&rel) {
                    self.note_appearance(&rel)?;
                }
            }
            FILE_ACTION_REMOVED => {
                if !classifier::hard_ignored_rel(&rel) {
                    self.handle_delete(&rel);
                }
            }
            FILE_ACTION_MODIFIED => {
                if !classifier::hard_ignored_rel(&rel) {
                    self.schedule_content(&rel)?;
                }
            }
            FILE_ACTION_RENAMED_OLD_NAME => {
                if !classifier::hard_ignored_rel(&rel) {
                    self.cancel_pending(&rel);
                    self.litter.remove(&rel);
                }
                self.unpaired_old_rename = Some((rel, Instant::now() + self.settle()));
            }
            FILE_ACTION_RENAMED_NEW_NAME => {
                if let Some((from, _)) = self.unpaired_old_rename.take() {
                    self.handle_rename_pair(&from, &rel)?;
                } else if !classifier::hard_ignored_rel(&rel) {
                    self.note_appearance(&rel)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn handle_rename_pair(&mut self, from: &Path, to: &Path) -> io::Result<()> {
        let from_ignored = classifier::hard_ignored_rel(from);
        let to_ignored = classifier::hard_ignored_rel(to);
        if from_ignored && to_ignored {
            return Ok(());
        }
        if !from_ignored && to_ignored {
            self.handle_delete(from);
            return Ok(());
        }
        if from_ignored && !to_ignored {
            self.note_appearance(to)?;
            return Ok(());
        }
        self.cancel_pending(from);
        self.litter.remove(from);
        self.cancel_remove(to);
        self.pending_moves.push_back(PendingMove {
            from: Some(from.to_path_buf()),
            to: Some(to.to_path_buf()),
            deadline: Instant::now() + self.settle(),
        });
        Ok(())
    }

    fn handle_delete(&mut self, rel: &Path) {
        self.cancel_pending(rel);
        self.litter.remove(rel);
        if (self.files.contains_key(rel) || self.dirs.contains_key(rel))
            && !self.has_pending_remove(rel)
        {
            self.schedule_deadline(rel, PendingKind::Remove, Instant::now());
        }
    }

    fn note_appearance(&mut self, rel: &Path) -> io::Result<()> {
        let abs = join_rel(&self.root, rel);
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let is_dir = meta.is_dir() && !is_reparse_meta(&meta);
        let class = self.classifier.classify(&abs, is_dir);
        match class {
            PathClass::HardIgnored => Ok(()),
            PathClass::Litter => {
                self.litter.entry(rel.to_path_buf()).or_insert_with(Instant::now);
                Ok(())
            }
            PathClass::Volatile => {
                if !is_dir && !is_reparse_meta(&meta) {
                    self.schedule(rel, PendingKind::AwaitRing);
                }
                Ok(())
            }
            PathClass::Tracked => {
                if is_dir {
                    self.classifier.note_dir(&abs);
                    if !self.dirs.contains_key(rel) {
                        self.schedule(rel, PendingKind::Mkdir { mode: meta_mode(&meta) });
                    }
                    self.scan_queue.push_back(rel.to_path_buf());
                } else {
                    self.schedule(rel, PendingKind::AwaitUpsert);
                }
                Ok(())
            }
        }
    }

    fn schedule_content(&mut self, rel: &Path) -> io::Result<()> {
        let abs = join_rel(&self.root, rel);
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let is_dir = meta.is_dir() && !is_reparse_meta(&meta);
        if is_dir {
            let mode = meta_mode(&meta);
            if let Some(&prev_mode) = self.dirs.get(rel) {
                if prev_mode != mode {
                    self.schedule(rel, PendingKind::Mkdir { mode });
                }
            }
            return Ok(());
        }
        self.classifier.note_dir(abs.parent().unwrap_or(&self.root));
        match self.classifier.classify(&abs, false) {
            PathClass::HardIgnored => Ok(()),
            PathClass::Litter => {
                self.litter.entry(rel.to_path_buf()).or_insert_with(Instant::now);
                Ok(())
            }
            PathClass::Volatile => {
                if !is_reparse_meta(&meta) {
                    self.schedule(rel, PendingKind::AwaitRing);
                }
                Ok(())
            }
            PathClass::Tracked => {
                self.schedule(rel, PendingKind::AwaitUpsert);
                Ok(())
            }
        }
    }

    fn schedule(&mut self, rel: &Path, kind: PendingKind) {
        self.schedule_deadline(rel, kind, Instant::now() + self.settle());
    }

    fn schedule_deadline(&mut self, rel: &Path, kind: PendingKind, deadline: Instant) {
        let items = self.pending.entry(rel.to_path_buf()).or_default();
        let same_kind = |existing: &PendingKind| {
            matches!(
                (existing, &kind),
                (PendingKind::AwaitUpsert, PendingKind::AwaitUpsert)
                    | (PendingKind::AwaitRing, PendingKind::AwaitRing)
                    | (PendingKind::Mkdir { .. }, PendingKind::Mkdir { .. })
                    | (PendingKind::Remove, PendingKind::Remove)
            )
        };
        if let Some(slot) = items.iter_mut().find(|p| same_kind(&p.kind)) {
            slot.deadline = deadline;
            if let (PendingKind::Mkdir { mode }, PendingKind::Mkdir { mode: new_mode }) =
                (&mut slot.kind, &kind)
            {
                *mode = *new_mode;
            }
        } else {
            let seq = self.next_seq;
            self.next_seq += 1;
            items.push(Pending { deadline, seq, kind });
        }
    }

    fn cancel_pending(&mut self, rel: &Path) {
        if let Some(items) = self.pending.get_mut(rel) {
            items.retain(|p| {
                !matches!(
                    p.kind,
                    PendingKind::AwaitUpsert
                        | PendingKind::AwaitRing
                        | PendingKind::Mkdir { .. }
                )
            });
        }
        if self.pending.get(rel).is_some_and(Vec::is_empty) {
            self.pending.remove(rel);
        }
    }

    fn cancel_remove(&mut self, rel: &Path) {
        if let Some(items) = self.pending.get_mut(rel) {
            items.retain(|p| !matches!(p.kind, PendingKind::Remove));
        }
        if self.pending.get(rel).is_some_and(Vec::is_empty) {
            self.pending.remove(rel);
        }
    }

    fn has_pending_remove(&self, rel: &Path) -> bool {
        self.pending
            .get(rel)
            .is_some_and(|items| items.iter().any(|p| matches!(p.kind, PendingKind::Remove)))
    }

    fn move_in_flight(&self, rel: &Path) -> bool {
        self.unpaired_old_rename
            .as_ref()
            .is_some_and(|(p, _)| p.as_path() == rel)
            || self
                .pending_moves
                .iter()
                .any(|m| m.from.as_deref() == Some(rel) || m.to.as_deref() == Some(rel))
    }

    fn cancel_path_pending(&mut self, rel: &Path) {
        self.pending.remove(rel);
        self.litter.remove(rel);
        self.uncertain_paths.remove(rel);
        self.clear_move_endpoints(|p| p == rel);
    }

    fn drop_tracked_subtree(&mut self, rel: &Path) {
        let under = |p: &Path| p == rel || p.starts_with(rel);
        self.files.retain(|k, _| !under(k));
        self.dirs.retain(|k, _| !under(k));
        self.pending.retain(|k, _| !under(k));
        self.litter.retain(|k, _| !under(k));
        self.scan_queue.retain(|k| !under(k));
        self.uncertain_paths.retain(|k| !under(k));
        self.clear_move_endpoints(under);
    }

    fn clear_move_endpoints(&mut self, pred: impl Fn(&Path) -> bool) {
        if self
            .unpaired_old_rename
            .as_ref()
            .is_some_and(|(p, _)| pred(p.as_path()))
        {
            self.unpaired_old_rename = None;
        }
        self.pending_moves.retain_mut(|mv| {
            if mv.from.as_deref().is_some_and(&pred) {
                mv.from = None;
            }
            if mv.to.as_deref().is_some_and(&pred) {
                mv.to = None;
            }
            mv.from.is_some() || mv.to.is_some()
        });
    }

    fn rekey_prefix(&mut self, from: &Path, to: &Path) {
        let dir_keys: Vec<PathBuf> = self
            .dirs
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in dir_keys {
            if let Some(mode) = self.dirs.remove(&k) {
                let rest = k.strip_prefix(from).unwrap_or(Path::new(""));
                let new = if rest.as_os_str().is_empty() {
                    to.to_path_buf()
                } else {
                    to.join(rest)
                };
                self.dirs.insert(new, mode);
            }
        }
        let file_keys: Vec<PathBuf> = self
            .files
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in file_keys {
            if let Some(state) = self.files.remove(&k) {
                let new = to.join(k.strip_prefix(from).unwrap_or(Path::new("")));
                self.files.insert(new, state);
            }
        }
        let pending_keys: Vec<PathBuf> = self
            .pending
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in pending_keys {
            if let Some(p) = self.pending.remove(&k) {
                let new = to.join(k.strip_prefix(from).unwrap_or(Path::new("")));
                self.pending.insert(new, p);
            }
        }
        let litter_keys: Vec<PathBuf> = self
            .litter
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in litter_keys {
            if let Some(t) = self.litter.remove(&k) {
                let new = to.join(k.strip_prefix(from).unwrap_or(Path::new("")));
                self.litter.insert(new, t);
            }
        }
        for q in self.scan_queue.iter_mut() {
            if q.starts_with(from) {
                *q = to.join(q.strip_prefix(from).unwrap_or(Path::new("")));
            }
        }
        for mv in self.pending_moves.iter_mut() {
            if let Some(f) = &mut mv.from {
                if f.starts_with(from) {
                    *f = to.join(f.strip_prefix(from).unwrap_or(Path::new("")));
                }
            }
            if let Some(t) = &mut mv.to {
                if t.starts_with(from) {
                    *t = to.join(t.strip_prefix(from).unwrap_or(Path::new("")));
                }
            }
        }
    }

    fn process_deadlines(
        &mut self,
        sink: &mut dyn CaptureSink,
        force: bool,
        defer_sharing: bool,
    ) -> io::Result<()> {
        while let Some(rel) = self.scan_queue.pop_front() {
            self.scan_dir(&rel)?;
        }
        let now0 = Instant::now();
        let grace = Duration::from_millis(self.options.litter_grace_ms);
        let expired: Vec<PathBuf> = self
            .litter
            .iter()
            .filter(|(_, first)| now0.duration_since(**first) >= grace)
            .map(|(p, _)| p.clone())
            .collect();
        for rel in expired {
            self.promote_litter(sink, &rel, defer_sharing)?;
        }

        if let Some((old, deadline)) = self.unpaired_old_rename.clone() {
            if force || deadline <= Instant::now() {
                self.unpaired_old_rename = None;
                if !classifier::hard_ignored_rel(&old) {
                    self.handle_delete(&old);
                }
            }
        }

        loop {
            let mut progressed = false;
            while let Some(rel) = self.scan_queue.pop_front() {
                self.scan_dir(&rel)?;
                progressed = true;
            }
            let now = Instant::now();
            let mut due: Vec<(PathBuf, Pending)> = Vec::new();
            for (rel, items) in self.pending.iter_mut() {
                items.retain(|p| {
                    if force || p.deadline <= now {
                        due.push((rel.clone(), p.clone()));
                        false
                    } else {
                        true
                    }
                });
            }
            self.pending.retain(|_, items| !items.is_empty());
            due.sort_by(|a, b| pending_sort_key(&a.1).cmp(&pending_sort_key(&b.1)));
            if !due.is_empty() {
                progressed = true;
            }
            let mut due_iter = due.into_iter();
            while let Some((rel, mut p)) = due_iter.next() {
                match self.process_pending(sink, &rel, &mut p, defer_sharing) {
                    Ok(deferred) => {
                        if deferred {
                            progressed = false;
                        }
                    }
                    Err(e) => {
                        self.pending.entry(rel).or_default().push(p);
                        for (rem_rel, rem_p) in due_iter {
                            self.pending.entry(rem_rel).or_default().push(rem_p);
                        }
                        return Err(e);
                    }
                }
            }

            let mut next_moves = VecDeque::with_capacity(self.pending_moves.len());
            let mut due_moves = Vec::new();
            while let Some(mv) = self.pending_moves.pop_front() {
                if force || mv.deadline <= now {
                    due_moves.push(mv);
                } else {
                    next_moves.push_back(mv);
                }
            }
            self.pending_moves = next_moves;
            if !due_moves.is_empty() {
                progressed = true;
            }
            for (idx, mv) in due_moves.iter().enumerate() {
                if let Err(e) = self.resolve_move(sink, mv) {
                    for rem in due_moves.into_iter().skip(idx).rev() {
                        self.pending_moves.push_front(rem);
                    }
                    return Err(e);
                }
            }
            if !progressed {
                break;
            }
        }
        Ok(())
    }

    fn process_pending(
        &mut self,
        sink: &mut dyn CaptureSink,
        rel: &Path,
        p: &mut Pending,
        defer_sharing: bool,
    ) -> io::Result<bool> {
        let ready = match self.prepare_pending(rel, p, defer_sharing) {
            Ok(ready) => ready,
            Err(e) if defer_sharing && is_sharing_error(&e) => {
                self.uncertain_paths.insert(rel.to_path_buf());
                p.deadline = Instant::now() + SHARING_BACKOFF;
                self.pending.entry(rel.to_path_buf()).or_default().push(p.clone());
                tracing::debug!(path = %rel.display(), "sharing violation reading file; backing off");
                return Ok(true);
            }
            Err(e) => return Err(e),
        };
        if !ready {
            return Ok(false);
        }
        self.emit_pending(sink, rel, p)?;
        Ok(false)
    }

    fn prepare_pending(
        &mut self,
        rel: &Path,
        p: &mut Pending,
        defer_sharing: bool,
    ) -> io::Result<bool> {
        let abs = join_rel(&self.root, rel);
        if matches!(p.kind, PendingKind::AwaitUpsert) {
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e),
            };
            if meta.is_dir() && !is_reparse_meta(&meta) {
                return Ok(false);
            }
            let (state, bytes) = self.read_image_with_retry(rel, defer_sharing)?;
            if self.files.get(rel).is_some_and(|s| s.same_as(&state)) {
                self.uncertain_paths.remove(rel);
                return Ok(false);
            }
            p.kind = PendingKind::ReadyUpsert { state, bytes };
            return Ok(true);
        }
        if matches!(p.kind, PendingKind::AwaitRing) {
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e),
            };
            if meta.is_dir() || is_reparse_meta(&meta) {
                return Ok(false);
            }
            if meta.len() > self.options.max_volatile_file_bytes {
                tracing::debug!(
                    path = %rel.display(),
                    "volatile file exceeds max_volatile_file_bytes; not mirrored"
                );
                return Ok(false);
            }
            let (_, bytes) = self.read_image_with_retry(rel, defer_sharing)?;
            p.kind = PendingKind::ReadyRing { bytes };
            return Ok(true);
        }
        Ok(true)
    }

    fn emit_pending(
        &mut self,
        sink: &mut dyn CaptureSink,
        rel: &Path,
        p: &Pending,
    ) -> io::Result<()> {
        match &p.kind {
            PendingKind::ReadyUpsert { state, bytes } => {
                sink.capture(CaptureEvent::Upsert {
                    path: rel.to_path_buf(),
                    bytes: bytes.clone(),
                    is_symlink: state.is_symlink,
                    mode: state.mode,
                    meta: CaptureMeta::unknown(),
                })?;
                self.files.insert(rel.to_path_buf(), state.clone());
                self.uncertain_paths.remove(rel);
                Ok(())
            }
            PendingKind::ReadyRing { bytes } => {
                self.ring.insert(rel, bytes)?;
                Ok(())
            }
            PendingKind::Mkdir { mode } => {
                sink.capture(CaptureEvent::Mkdir {
                    path: rel.to_path_buf(),
                    mode: *mode,
                    meta: CaptureMeta::unknown(),
                })?;
                self.dirs.insert(rel.to_path_buf(), *mode);
                Ok(())
            }
            PendingKind::Remove => {
                sink.capture(CaptureEvent::Remove {
                    path: rel.to_path_buf(),
                    meta: CaptureMeta::unknown(),
                })?;
                self.files.remove(rel);
                self.dirs.remove(rel);
                self.uncertain_paths.remove(rel);
                Ok(())
            }
            PendingKind::AwaitUpsert | PendingKind::AwaitRing => {
                Err(io::Error::other("pending item not prepared"))
            }
        }
    }

    fn promote_litter(
        &mut self,
        sink: &mut dyn CaptureSink,
        rel: &Path,
        defer_sharing: bool,
    ) -> io::Result<()> {
        if !self.litter.contains_key(rel) {
            return Ok(());
        }
        let abs = join_rel(&self.root, rel);
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.litter.remove(rel);
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        if meta.is_dir() && !is_reparse_meta(&meta) {
            self.classifier.note_dir(&abs);
            let mode = meta_mode(&meta);
            if !self.dirs.contains_key(rel) {
                self.schedule(rel, PendingKind::Mkdir { mode });
            }
            self.scan_queue.push_back(rel.to_path_buf());
            self.litter.remove(rel);
            return Ok(());
        }
        let (state, bytes) = match self.read_image_with_retry(rel, defer_sharing) {
            Ok(res) => res,
            Err(e) if defer_sharing && is_sharing_error(&e) => {
                self.uncertain_paths.insert(rel.to_path_buf());
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        match sink.capture(CaptureEvent::Upsert {
            path: rel.to_path_buf(),
            bytes: bytes.clone(),
            is_symlink: state.is_symlink,
            mode: state.mode,
            meta: CaptureMeta::unknown(),
        }) {
            Ok(()) => {
                self.files.insert(rel.to_path_buf(), state);
                self.litter.remove(rel);
                Ok(())
            }
            Err(e) => {
                let seq = self.next_seq;
                self.next_seq += 1;
                self.pending
                    .entry(rel.to_path_buf())
                    .or_default()
                    .push(Pending {
                        deadline: Instant::now(),
                        seq,
                        kind: PendingKind::ReadyUpsert { state, bytes },
                    });
                Err(e)
            }
        }
    }

    fn resolve_move(&mut self, sink: &mut dyn CaptureSink, mv: &PendingMove) -> io::Result<()> {
        match (mv.from.as_ref(), mv.to.as_ref()) {
            (Some(from), Some(to)) => {
                let from_tracked_file = self.files.contains_key(from);
                let from_is_dir = self.dirs.contains_key(from)
                    || self.files.keys().any(|k| k.starts_with(from))
                    || self.dirs.keys().any(|k| k.starts_with(from));
                let from_tracked = from_tracked_file || from_is_dir;

                if !from_tracked {
                    // Pattern 2 / atomic temp save (`editor.tmp -> target.txt`): source
                    // never received an identity; observe destination without mentioning `from`.
                    self.cancel_pending(to);
                    self.litter.remove(to);
                    self.files.remove(to);
                    self.note_appearance(to)?;
                    return Ok(());
                }

                if !from_is_dir
                    && self
                        .classifier
                        .classify(&join_rel(&self.root, to), false)
                        == PathClass::Litter
                {
                    if self.files.contains_key(from) {
                        self.schedule_deadline(from, PendingKind::Remove, Instant::now());
                    }
                    self.litter.entry(to.clone()).or_insert_with(Instant::now);
                    return Ok(());
                }

                sink.capture(CaptureEvent::Rename {
                    from: from.clone(),
                    to: to.clone(),
                    meta: CaptureMeta::unknown(),
                })?;
                if from_is_dir {
                    self.rekey_prefix(from, to);
                } else {
                    self.files.remove(from);
                    self.files.remove(to);
                    let abs_to = join_rel(&self.root, to);
                    if let Ok(meta) = fs::symlink_metadata(&abs_to) {
                        if !meta.is_dir() || is_reparse_meta(&meta) {
                            self.schedule_deadline(
                                to,
                                PendingKind::AwaitUpsert,
                                Instant::now() + self.settle(),
                            );
                        }
                    }
                }
                Ok(())
            }
            (Some(from), None) => {
                self.litter.remove(from);
                if self.files.contains_key(from) || self.dirs.contains_key(from) {
                    self.schedule_deadline(from, PendingKind::Remove, Instant::now());
                }
                Ok(())
            }
            (None, Some(to)) => {
                self.cancel_pending(to);
                self.litter.remove(to);
                self.note_appearance(to)
            }
            (None, None) => Ok(()),
        }
    }

    fn scan_dir(&mut self, rel: &Path) -> io::Result<()> {
        let abs = join_rel(&self.root, rel);
        let children = read_dir_sorted(&abs)?;
        for (name, _meta) in children {
            let child = rel.join(&name);
            if classifier::hard_ignored_rel(&child) {
                continue;
            }
            self.note_appearance(&child)?;
        }
        Ok(())
    }

    fn emit_import(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        for (rel, mode) in self.dirs.iter() {
            sink.capture(CaptureEvent::Mkdir {
                path: rel.clone(),
                mode: *mode,
                meta: CaptureMeta::unknown(),
            })?;
        }
        let rels: Vec<PathBuf> = self.files.keys().cloned().collect();
        for rel in rels {
            match self.read_image(&rel) {
                Ok((state, bytes)) => {
                    sink.capture(CaptureEvent::Upsert {
                        path: rel.clone(),
                        bytes,
                        is_symlink: state.is_symlink,
                        mode: state.mode,
                        meta: CaptureMeta::unknown(),
                    })?;
                    self.files.insert(rel, state);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    self.files.remove(&rel);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn reconcile_walk(
        &mut self,
        sink: &mut dyn CaptureSink,
        force_hash: bool,
        defer_sharing: bool,
    ) -> io::Result<()> {
        let mut seen_files: HashSet<PathBuf> = HashSet::new();
        let mut seen_dirs: HashSet<PathBuf> = HashSet::new();
        let mut queue: VecDeque<PathBuf> = VecDeque::new();
        queue.push_back(PathBuf::new());
        while let Some(rel) = queue.pop_front() {
            let abs = join_rel(&self.root, &rel);
            let children = read_dir_sorted(&abs)?;
            for (name, meta) in children {
                let child = rel.join(&name);
                if classifier::hard_ignored_rel(&child) {
                    continue;
                }
                let abs_child = join_rel(&self.root, &child);
                let is_dir = meta.is_dir() && !is_reparse_meta(&meta);
                let class = self.classifier.classify(&abs_child, is_dir);
                match class {
                    PathClass::HardIgnored | PathClass::Volatile => continue,
                    PathClass::Litter => {
                        self.litter.entry(child).or_insert_with(Instant::now);
                    }
                    PathClass::Tracked => {
                        if is_dir {
                            self.classifier.note_dir(&abs_child);
                            seen_dirs.insert(child.clone());
                            if !self.pending.contains_key(&child) {
                                let mode = meta_mode(&meta);
                                let unchanged = self.dirs.get(&child).is_some_and(|m| *m == mode);
                                if !unchanged {
                                    sink.capture(CaptureEvent::Mkdir {
                                        path: child.clone(),
                                        mode,
                                        meta: CaptureMeta::unknown(),
                                    })?;
                                    self.dirs.insert(child.clone(), mode);
                                }
                            }
                            queue.push_back(child);
                        } else {
                            seen_files.insert(child.clone());
                            if self.pending.contains_key(&child) {
                                continue;
                            }
                            let must_hash = force_hash || self.uncertain_paths.contains(&child);
                            if !must_hash {
                                if let Some(prev) = self.files.get(&child) {
                                    if let Ok(cur_stat) = read_handle_stat_attr_only(&abs_child) {
                                        if prev.stat_matches_handle(&cur_stat) {
                                            continue;
                                        }
                                    }
                                }
                            }
                            let (state, bytes) =
                                match self.read_image_with_retry(&child, defer_sharing) {
                                    Ok(res) => res,
                                    Err(e) if defer_sharing && is_sharing_error(&e) => {
                                        self.uncertain_paths.insert(child.clone());
                                        self.schedule_deadline(
                                            &child,
                                            PendingKind::AwaitUpsert,
                                            Instant::now() + SHARING_BACKOFF,
                                        );
                                        continue;
                                    }
                                    Err(e) => return Err(e),
                                };
                            if self.files.get(&child).is_some_and(|s| s.same_as(&state)) {
                                self.files.insert(child.clone(), state);
                                self.uncertain_paths.remove(&child);
                                continue;
                            }
                            sink.capture(CaptureEvent::Upsert {
                                path: child.clone(),
                                bytes,
                                is_symlink: state.is_symlink,
                                mode: state.mode,
                                meta: CaptureMeta::unknown(),
                            })?;
                            self.files.insert(child.clone(), state);
                            self.uncertain_paths.remove(&child);
                        }
                    }
                }
            }
        }
        self.reconcile_gone(sink, &seen_files, &seen_dirs, defer_sharing)?;
        Ok(())
    }

    fn reconcile_gone(
        &mut self,
        sink: &mut dyn CaptureSink,
        seen_files: &HashSet<PathBuf>,
        seen_dirs: &HashSet<PathBuf>,
        defer_sharing: bool,
    ) -> io::Result<()> {
        let gone_files: Vec<PathBuf> = self
            .files
            .keys()
            .filter(|k| {
                !seen_files.contains(*k)
                    && !self.pending.contains_key(*k)
                    && !self.move_in_flight(k)
            })
            .cloned()
            .collect();
        for rel in gone_files {
            let abs = join_rel(&self.root, &rel);
            match fs::symlink_metadata(&abs) {
                Ok(meta) => {
                    let is_dir = meta.is_dir() && !is_reparse_meta(&meta);
                    let class = self.classifier.classify(&abs, is_dir);
                    match class {
                        PathClass::Volatile => {
                            if !is_dir
                                && !is_reparse_meta(&meta)
                                && meta.len() <= self.options.max_volatile_file_bytes
                                && !self.classifier.ring_excluded(&rel)
                            {
                                match self.read_image_with_retry(&rel, defer_sharing) {
                                    Ok((_, bytes)) => {
                                        self.ring.insert(&rel, &bytes)?;
                                    }
                                    Err(e) if defer_sharing && is_sharing_error(&e) => {
                                        self.uncertain_paths.insert(rel.clone());
                                        continue;
                                    }
                                    Err(e) => return Err(e),
                                }
                            }
                            sink.capture(CaptureEvent::Remove {
                                path: rel.clone(),
                                meta: CaptureMeta::unknown(),
                            })?;
                            self.files.remove(&rel);
                            self.uncertain_paths.remove(&rel);
                        }
                        PathClass::HardIgnored => {
                            sink.capture(CaptureEvent::Remove {
                                path: rel.clone(),
                                meta: CaptureMeta::unknown(),
                            })?;
                            self.files.remove(&rel);
                            self.uncertain_paths.remove(&rel);
                        }
                        PathClass::Litter | PathClass::Tracked => {}
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    sink.capture(CaptureEvent::Remove {
                        path: rel.clone(),
                        meta: CaptureMeta::unknown(),
                    })?;
                    self.files.remove(&rel);
                    self.uncertain_paths.remove(&rel);
                }
                Err(e) => return Err(e),
            }
        }

        let gone_dirs: Vec<PathBuf> = self
            .dirs
            .keys()
            .filter(|k| {
                !seen_dirs.contains(*k)
                    && !self.pending.contains_key(*k)
                    && !self.move_in_flight(k)
            })
            .cloned()
            .collect();
        for rel in gone_dirs {
            let abs = join_rel(&self.root, &rel);
            let exists = match fs::symlink_metadata(&abs) {
                Ok(m) => m.is_dir() && !is_reparse_meta(&m),
                Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                Err(e) => return Err(e),
            };
            let untrack = if !exists {
                true
            } else {
                matches!(
                    self.classifier.classify(&abs, true),
                    PathClass::HardIgnored | PathClass::Volatile
                )
            };
            if untrack {
                sink.capture(CaptureEvent::Remove {
                    path: rel.clone(),
                    meta: CaptureMeta::unknown(),
                })?;
                self.dirs.remove(&rel);
            }
        }
        Ok(())
    }

    fn due_walk(&self) -> bool {
        self.full_reconcile
            || self
                .last_reconcile
                .map(|t| t.elapsed().as_secs() >= self.options.reconcile_interval_s)
                .unwrap_or(true)
    }

    fn nearest_sleep(&self, remaining: Duration) -> Duration {
        let now = Instant::now();
        let mut sleep = remaining.min(Duration::from_millis(20));
        let cap = Duration::from_millis(50);
        if let Some(d) = self.pending.values().flatten().map(|p| p.deadline).min() {
            sleep = sleep.min(d.saturating_duration_since(now).min(cap));
        }
        if let Some(m) = self.pending_moves.iter().map(|m| m.deadline).min() {
            sleep = sleep.min(m.saturating_duration_since(now).min(cap));
        }
        if let Some((_, d)) = self.unpaired_old_rename {
            sleep = sleep.min(d.saturating_duration_since(now).min(cap));
        }
        sleep
    }
}

fn normalize_rel_path(root: &Path, rel: &Path) -> io::Result<Option<PathBuf>> {
    let candidate = if rel.is_absolute() {
        rel.strip_prefix(root).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "path {} is outside watch root {}",
                    rel.display(),
                    root.display()
                ),
            )
        })?
    } else {
        rel
    };

    let mut parts = Vec::new();
    for comp in candidate.components() {
        match comp {
            Component::Normal(seg) => parts.push(seg),
            Component::CurDir => {}
            Component::ParentDir => {
                if parts.pop().is_none() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("path {} escapes watch root", rel.display()),
                    ));
                }
            }
            Component::Prefix(_) | Component::RootDir => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "path {} is outside watch root {}",
                        rel.display(),
                        root.display()
                    ),
                ));
            }
        }
    }

    if parts.is_empty() {
        return Ok(None);
    }
    let mut norm = PathBuf::new();
    for seg in parts {
        norm.push(seg);
    }
    Ok(Some(norm))
}

fn ring_dir(root: &Path) -> PathBuf {
    root.join(".sheaf").join("volatile").join("ring")
}

fn read_dir_sorted(abs: &Path) -> io::Result<Vec<(PathBuf, fs::Metadata)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(abs)? {
        let entry = entry?;
        let name = entry.file_name();
        let meta = fs::symlink_metadata(entry.path())?;
        out.push((PathBuf::from(name), meta));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

impl CaptureBackend for WatcherBackend {
    fn reconcile(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        self.drain_and_refresh_root_rules()?;
        if !self.imported {
            self.emit_import(sink)?;
            self.imported = true;
        }
        self.process_deadlines(sink, false, false)?;
        if self.due_walk() {
            self.classifier.refresh_dir_rules();
            self.reconcile_walk(sink, true, false)?;
            self.full_reconcile = false;
            self.last_reconcile = Some(Instant::now());
        }
        Ok(())
    }

    fn poll(&mut self, timeout: Duration, sink: &mut dyn CaptureSink) -> io::Result<()> {
        let start = Instant::now();
        loop {
            self.drain_and_refresh_root_rules()?;
            if !self.imported {
                self.emit_import(sink)?;
                self.imported = true;
            }
            self.process_deadlines(sink, false, true)?;
            if self.due_walk() {
                self.classifier.refresh_dir_rules();
                self.reconcile_walk(sink, false, true)?;
                self.full_reconcile = false;
                self.last_reconcile = Some(Instant::now());
            }
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Ok(());
            }
            let sleep = self.nearest_sleep(timeout - elapsed);
            if sleep > Duration::ZERO {
                thread::sleep(sleep);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct TestSink {
        events: Vec<CaptureEvent>,
        fail_first: usize,
        failed: usize,
    }

    impl CaptureSink for TestSink {
        fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
            if self.failed < self.fail_first {
                self.failed += 1;
                return Err(io::Error::other("injected sink error"));
            }
            self.events.push(event);
            Ok(())
        }
    }

    fn test_backend(dir: &Path, settle_ms: u64) -> WatcherBackend {
        let root = dir.canonicalize().unwrap();
        let options = CaptureOptions {
            settle_ms,
            litter_grace_ms: 500,
            reconcile_interval_s: 3600,
            ..Default::default()
        };
        let classifier = Classifier::without_global(&root, &options);
        WatcherBackend::new_with_classifier(root, options, classifier).unwrap()
    }

    #[test]
    fn fast_queue_barrier_flushes_pending_without_walk_and_retains_on_error() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join(".gitignore"), b"untouched.log\n").unwrap();
        fs::write(dir.path().join("untouched.log"), b"LOG").unwrap();

        let mut w = test_backend(dir.path(), 60_000);
        let mut sink = TestSink::default();
        w.reconcile(&mut sink).unwrap();
        sink.events.clear();

        // Schedule pending writes far in the future and flip .gitignore so
        // full_reconcile becomes true.
        fs::write(dir.path().join(".gitignore"), b"").unwrap();
        fs::write(dir.path().join("a.md"), b"A").unwrap();
        fs::write(dir.path().join("b.md"), b"B").unwrap();
        w.schedule(Path::new("a.md"), PendingKind::AwaitUpsert);
        w.schedule(Path::new("b.md"), PendingKind::AwaitUpsert);
        w.full_reconcile = true;

        let mut bad = TestSink {
            fail_first: 1,
            ..Default::default()
        };
        assert!(w.fast_queue_barrier(&mut bad).is_err());
        assert!(w.pending.contains_key(Path::new("a.md")));
        assert!(w.pending.contains_key(Path::new("b.md")));
        assert!(w.full_reconcile);

        let started = Instant::now();
        w.fast_queue_barrier(&mut sink).unwrap();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            sink.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("a.md") && bytes == b"A"))
        );
        assert!(
            sink.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("b.md") && bytes == b"B"))
        );
        assert!(
            !sink
                .events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, .. } if path == Path::new("untouched.log"))),
            "fast_queue_barrier must skip reconcile_walk"
        );
        assert!(w.full_reconcile);

        sink.events.clear();
        w.mutation_barrier(&mut sink).unwrap();
        assert!(!w.full_reconcile);
        assert!(
            sink.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("untouched.log") && bytes == b"LOG"))
        );
    }

    #[test]
    fn sync_observed_path_updates_internal_state_and_clears_pending_moves() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join(".gitignore"), b"*.log\n").unwrap();
        let mut w = test_backend(dir.path(), 60_000);
        let mut sink = TestSink::default();
        w.reconcile(&mut sink).unwrap();
        sink.events.clear();

        // Create and sync nested file using forward slash.
        fs::create_dir(dir.path().join("sub")).unwrap();
        w.sync_observed_path(Path::new("sub")).unwrap();
        assert!(w.dirs.contains_key(Path::new("sub")));

        fs::write(dir.path().join("sub").join("note.txt"), b"v1").unwrap();
        let rel_note = Path::new("sub").join("note.txt");
        w.schedule(&rel_note, PendingKind::AwaitUpsert);
        w.uncertain_paths.insert(rel_note.clone());
        w.sync_observed_path(Path::new("sub/note.txt")).unwrap();
        assert_eq!(
            w.files.get(&rel_note).unwrap().hash,
            sheaf_core::blob::hash_bytes(b"v1")
        );
        assert!(!w.pending.contains_key(&rel_note));
        assert!(!w.uncertain_paths.contains(&rel_note));

        // Modify and sync.
        fs::write(dir.path().join("sub").join("note.txt"), b"v2").unwrap();
        w.sync_observed_path(Path::new("./sub/note.txt")).unwrap();
        assert_eq!(
            w.files.get(&rel_note).unwrap().hash,
            sheaf_core::blob::hash_bytes(b"v2")
        );

        // Unpaired old rename and pending move endpoint cleared when synced.
        w.unpaired_old_rename = Some((rel_note.clone(), Instant::now() + Duration::from_secs(60)));
        w.pending_moves.push_back(PendingMove {
            from: Some(rel_note.clone()),
            to: Some(PathBuf::from("other.txt")),
            deadline: Instant::now() + Duration::from_secs(60),
        });
        fs::remove_file(dir.path().join("sub").join("note.txt")).unwrap();
        w.sync_observed_path(&rel_note).unwrap();
        assert!(!w.files.contains_key(&rel_note));
        assert!(w.unpaired_old_rename.is_none());
        assert_eq!(w.pending_moves.len(), 1);
        assert!(w.pending_moves[0].from.is_none());
        w.pending_moves.clear();

        // Ignored / root / outside root handling.
        w.sync_observed_path(Path::new("")).unwrap();
        w.sync_observed_path(Path::new(".")).unwrap();
        w.sync_observed_path(Path::new(".git/HEAD")).unwrap();
        assert_eq!(
            w.sync_observed_path(Path::new("../escape")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        w.fast_queue_barrier(&mut sink).unwrap();
        w.mutation_barrier(&mut sink).unwrap();
        assert!(sink.events.is_empty());
    }
}
