//! Windows Tier F WinFsp mount coordination, separate mountpoint validation,
//! opt-in `--in-place` external topology lease & checksummed recovery ledger,
//! and dead-mountpoint recovery/watchdog (milestone W5).

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::AsRawHandle;
use std::os::windows::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::ptr::{null, null_mut};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sheaf_capture::winfsp::probe_winfsp;
use sheaf_capture::winfsp::provenance::resolve_process_identity;
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_LOCK_VIOLATION, HANDLE, INVALID_HANDLE_VALUE, WAIT_OBJECT_0,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, FILE_ATTRIBUTE_REPARSE_POINT,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, GetFileInformationByHandle,
    GetLogicalDrives, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY, LockFileEx, MoveFileExW,
    OPEN_EXISTING, SYNCHRONIZE,
};
use windows_sys::Win32::System::IO::{DeviceIoControl, OVERLAPPED};
use windows_sys::Win32::System::Ioctl::FSCTL_GET_REPARSE_POINT;
use windows_sys::Win32::System::Threading::{
    GetCurrentProcessId, INFINITE, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    WaitForSingleObject,
};

use crate::error::DaemonError;

const WIN_SHARE_ALL: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
const IO_REPARSE_TAG_MOUNT_POINT: u32 = 0xA000_0003;
const DETACHED_PROCESS: u32 = 0x0000_0008;
const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryIdentity {
    pub volume_serial: u32,
    pub file_index: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum MountPhase {
    Prepared,
    Moving,
    Parked,
    Mounting,
    Mounted,
    Draining,
    Restoring,
    Restored,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountLedger {
    pub schema: u32,
    pub sequence: u64,
    pub mount_id: String,
    pub store_id: u64,
    pub parent_volume_serial: u32,
    pub backing_volume_serial: u32,
    pub backing_file_index: u64,
    pub original_name: String,
    pub parked_name: String,
    pub daemon_pid: u32,
    pub daemon_created_100ns: u64,
    pub expected_volume_name: Option<String>,
    pub phase: MountPhase,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LedgerSlotEnvelope {
    ledger: MountLedger,
    crc32c: u32,
}

#[derive(Clone, Debug, Serialize)]
pub struct MountRecoveryReport {
    pub root: String,
    pub status: &'static str,
    pub recovered: bool,
    pub mount_id: Option<String>,
    pub parked_path: Option<String>,
    pub phase: Option<MountPhase>,
    pub note: String,
}

pub struct TopologyLock {
    _file: File,
    pub path: PathBuf,
}

pub struct InPlaceLease {
    lock: Option<TopologyLock>,
    pub ledger_dir: PathBuf,
    pub original_root: PathBuf,
    pub parked_root: PathBuf,
    pub ledger: MountLedger,
}

pub fn strip_verbatim_prefix(path: &Path) -> PathBuf {
    let text = path.to_string_lossy();
    if let Some(unc) = text.strip_prefix(r"\\?\UNC\") {
        PathBuf::from(format!(r"\\{unc}"))
    } else if let Some(rest) = text.strip_prefix(r"\\?\") {
        PathBuf::from(rest)
    } else {
        path.to_path_buf()
    }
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

fn absolutize_without_following(path: &Path) -> io::Result<PathBuf> {
    let abs = if path.is_absolute() {
        strip_verbatim_prefix(path)
    } else {
        strip_verbatim_prefix(&std::env::current_dir()?.join(path))
    };
    let mut out = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(s) => out.push(s),
        }
    }
    Ok(out)
}

fn split_parent_and_name(target_root: &Path) -> io::Result<(PathBuf, String)> {
    let abs = absolutize_without_following(target_root)?;
    let name = abs
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("mount root {} must not be a volume root", abs.display()),
            )
        })?
        .to_owned();
    let parent_raw = abs.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("mount root {} has no parent directory", abs.display()),
        )
    })?;
    let parent = strip_verbatim_prefix(&parent_raw.canonicalize()?);
    Ok((parent, name))
}

fn is_valid_single_component(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains(['/', '\\', ':', '\0'])
}

pub fn query_dir_identity(path: &Path) -> io::Result<DirectoryIdentity> {
    let wide = to_wide_nul(path)?;
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_READ_ATTRIBUTES,
            WIN_SHARE_ALL,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let mut bhfi: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    let ok = unsafe { GetFileInformationByHandle(handle, &mut bhfi) };
    unsafe { CloseHandle(handle) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    if (bhfi.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is a reparse point, not a physical directory", path.display()),
        ));
    }
    Ok(DirectoryIdentity {
        volume_serial: bhfi.dwVolumeSerialNumber,
        file_index: ((bhfi.nFileIndexHigh as u64) << 32) | (bhfi.nFileIndexLow as u64),
    })
}

pub fn read_store_id(root: &Path) -> io::Result<u64> {
    let text = fs::read_to_string(root.join(".sheaf").join("STORE_ID"))?;
    text.trim().parse::<u64>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid .sheaf/STORE_ID under {}", root.display()),
        )
    })
}

pub fn current_process_identity() -> io::Result<(u32, u64)> {
    let pid = unsafe { GetCurrentProcessId() };
    let (key, _) = resolve_process_identity(pid)
        .ok_or_else(|| io::Error::other("unable to query current process creation time"))?;
    Ok((key.pid, key.created_100ns))
}

pub fn generate_mount_id() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = unsafe { GetCurrentProcessId() };
    let mut input = Vec::with_capacity(20);
    input.extend_from_slice(&now.to_le_bytes());
    input.extend_from_slice(&pid.to_le_bytes());
    let hash = blake3::hash(&input);
    let mut hex = String::with_capacity(16);
    for byte in &hash.as_bytes()[..8] {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

pub fn default_separate_mount_point(backing_root: &Path) -> io::Result<PathBuf> {
    let (parent, name) = split_parent_and_name(backing_root)?;
    Ok(parent.join(format!("{name}.sheaf-mount")))
}

fn parse_drive_letter(raw: &Path) -> Option<PathBuf> {
    let s = raw.to_string_lossy();
    let trimmed = s.trim_end_matches(['\\', '/']);
    let bytes = trimmed.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        Some(PathBuf::from(format!(
            "{}:",
            (bytes[0] as char).to_ascii_uppercase()
        )))
    } else {
        None
    }
}

pub fn validate_separate_mount_point(
    backing_root: &Path,
    requested: Option<&Path>,
) -> Result<PathBuf, DaemonError> {
    let backing_clean = strip_verbatim_prefix(&backing_root.canonicalize()?);
    let candidate = match requested {
        Some(p) => p.to_path_buf(),
        None => default_separate_mount_point(&backing_clean)?,
    };

    if let Some(drive) = parse_drive_letter(&candidate) {
        let letter = drive.to_string_lossy().as_bytes()[0];
        let bit = 1u32 << (letter - b'A');
        let used = unsafe { GetLogicalDrives() };
        if (used & bit) != 0 {
            return Err(DaemonError::Backend(format!(
                "drive letter {} is already occupied; pick an unused drive letter or directory",
                drive.display()
            )));
        }
        return Ok(drive);
    }

    let abs = absolutize_without_following(&candidate)?;
    let parent_raw = abs.parent().ok_or_else(|| {
        DaemonError::Backend(format!("mount point {} must have a parent dir", abs.display()))
    })?;
    if !parent_raw.is_dir() {
        return Err(DaemonError::Backend(format!(
            "mount parent directory {} does not exist",
            parent_raw.display()
        )));
    }
    let parent_canon = strip_verbatim_prefix(&parent_raw.canonicalize()?);
    let leaf = abs.file_name().ok_or_else(|| {
        DaemonError::Backend(format!("mount point {} must have a directory name", abs.display()))
    })?;
    let target = parent_canon.join(leaf);

    if fs::symlink_metadata(&target).is_ok() {
        return Err(DaemonError::Backend(format!(
            "mount destination {} already exists (refusing to stack over existing entry)",
            target.display()
        )));
    }

    if target.starts_with(&backing_clean) || backing_clean.starts_with(&target) {
        return Err(DaemonError::Backend(format!(
            "mount destination {} cannot be inside or an ancestor of backing root {}",
            target.display(),
            backing_clean.display()
        )));
    }

    Ok(target)
}

pub fn ledger_dir_for_root(target_root: &Path) -> io::Result<(PathBuf, String, PathBuf)> {
    let (parent, original_name) = split_parent_and_name(target_root)?;
    let parent_id = query_dir_identity(&parent)?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(&parent_id.volume_serial.to_le_bytes());
    hasher.update(&parent_id.file_index.to_le_bytes());
    hasher.update(original_name.to_ascii_lowercase().as_bytes());
    let digest = hasher.finalize();
    let mut id_hex = String::with_capacity(24);
    for b in &digest.as_bytes()[..12] {
        id_hex.push_str(&format!("{b:02x}"));
    }
    let dir = parent.join(".sheaf-mounts").join(id_hex);
    Ok((parent, original_name, dir))
}

pub fn acquire_topology_lock(ledger_dir: &Path) -> io::Result<TopologyLock> {
    fs::create_dir_all(ledger_dir)?;
    let path = ledger_dir.join("topology.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .share_mode(WIN_SHARE_ALL)
        .open(&path)?;
    let mut overlapped = OVERLAPPED::default();
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle() as HANDLE,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            u32::MAX,
            u32::MAX,
            &mut overlapped,
        )
    };
    if ok == 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!("topology lock {} is held by another process", path.display()),
            ));
        }
        return Err(err);
    }
    Ok(TopologyLock { _file: file, path })
}

pub fn write_ledger_slot(ledger_dir: &Path, ledger: &MountLedger) -> io::Result<()> {
    if !is_valid_single_component(&ledger.original_name)
        || !is_valid_single_component(&ledger.parked_name)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ledger names must be validated single path components",
        ));
    }
    fs::create_dir_all(ledger_dir)?;
    let payload = serde_json::to_vec(ledger)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let envelope = LedgerSlotEnvelope {
        ledger: ledger.clone(),
        crc32c: crc32c::crc32c(&payload),
    };
    let encoded = serde_json::to_vec_pretty(&envelope)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let slot_name = if ledger.sequence % 2 == 0 {
        "ledger.a"
    } else {
        "ledger.b"
    };
    let slot_path = ledger_dir.join(slot_name);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&slot_path)?;
    file.write_all(&encoded)?;
    file.sync_all()?;
    Ok(())
}

fn read_slot(path: &Path) -> io::Result<MountLedger> {
    let bytes = fs::read(path)?;
    let env: LedgerSlotEnvelope = serde_json::from_slice(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("corrupt ledger json: {e}")))?;
    let payload = serde_json::to_vec(&env.ledger)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let actual_crc = crc32c::crc32c(&payload);
    if actual_crc != env.crc32c {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("ledger slot {} CRC32C mismatch", path.display()),
        ));
    }
    if env.ledger.schema != 1
        || !is_valid_single_component(&env.ledger.original_name)
        || !is_valid_single_component(&env.ledger.parked_name)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("ledger slot {} failed schema/name validation", path.display()),
        ));
    }
    Ok(env.ledger)
}

pub fn read_latest_ledger(ledger_dir: &Path) -> io::Result<Option<MountLedger>> {
    let slot_a = ledger_dir.join("ledger.a");
    let slot_b = ledger_dir.join("ledger.b");
    let exists_a = slot_a.exists();
    let exists_b = slot_b.exists();
    if !exists_a && !exists_b {
        return Ok(None);
    }
    let res_a = if exists_a { Some(read_slot(&slot_a)) } else { None };
    let res_b = if exists_b { Some(read_slot(&slot_b)) } else { None };
    let mut best: Option<MountLedger> = None;
    let mut first_err: Option<io::Error> = None;
    for res in [res_a, res_b].into_iter().flatten() {
        match res {
            Ok(l) => {
                if best.as_ref().is_none_or(|cur| l.sequence >= cur.sequence) {
                    best = Some(l);
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }
    match (best, first_err) {
        (Some(l), _) => Ok(Some(l)),
        (None, Some(e)) => Err(e),
        (None, None) => Ok(None),
    }
}

pub fn retire_ledger_dir(ledger_dir: &Path) {
    let _ = fs::remove_file(ledger_dir.join("ledger.a"));
    let _ = fs::remove_file(ledger_dir.join("ledger.b"));
}

pub fn cleanup_ledger_dir_if_unlocked(ledger_dir: &Path) {
    retire_ledger_dir(ledger_dir);
    let _ = fs::remove_file(ledger_dir.join("topology.lock"));
    let _ = fs::remove_dir(ledger_dir);
    if let Some(mounts_root) = ledger_dir.parent() {
        let _ = fs::remove_dir(mounts_root);
    }
}

pub fn has_unresolved_ledger(target_root: &Path) -> bool {
    let Ok((_, _, ledger_dir)) = ledger_dir_for_root(target_root) else {
        return false;
    };
    matches!(
        read_latest_ledger(&ledger_dir),
        Ok(Some(l)) if l.phase != MountPhase::Restored
    )
}

fn move_dir_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    let from_w = to_wide_nul(from)?;
    let to_w = to_wide_nul(to)?;
    if unsafe { MoveFileExW(from_w.as_ptr(), to_w.as_ptr(), 0) } == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub fn is_proven_dead_winfsp_mountpoint(
    path: &Path,
    expected_volume_name: Option<&str>,
) -> io::Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    use std::os::windows::fs::MetadataExt;
    if (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) == 0 {
        return Ok(false);
    }
    let wide = to_wide_nul(path)?;
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            FILE_READ_ATTRIBUTES,
            WIN_SHARE_ALL,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let mut buf = vec![0u8; 16 * 1024];
    let mut returned: u32 = 0;
    let ok = unsafe {
        DeviceIoControl(
            handle,
            FSCTL_GET_REPARSE_POINT,
            null(),
            0,
            buf.as_mut_ptr().cast(),
            buf.len() as u32,
            &mut returned,
            null_mut(),
        )
    };
    unsafe { CloseHandle(handle) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    if (returned as usize) < 16 {
        return Ok(false);
    }
    let tag = u32::from_le_bytes(buf[0..4].try_into().unwrap());
    if tag != IO_REPARSE_TAG_MOUNT_POINT {
        return Ok(false);
    }
    let sub_off = u16::from_le_bytes(buf[8..10].try_into().unwrap()) as usize;
    let sub_len = u16::from_le_bytes(buf[10..12].try_into().unwrap()) as usize;
    let start = 16usize.saturating_add(sub_off);
    let end = start.saturating_add(sub_len);
    if end > (returned as usize) || sub_len % 2 != 0 {
        return Ok(false);
    }
    let units: Vec<u16> = buf[start..end]
        .chunks_exact(2)
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();
    let target = String::from_utf16_lossy(&units);
    let target_norm = target.trim_end_matches('\\');
    if let Some(expected) = expected_volume_name {
        let exp_norm = expected.trim_end_matches('\\');
        if target_norm.eq_ignore_ascii_case(exp_norm) {
            return Ok(true);
        }
    }
    Ok(target_norm.to_ascii_lowercase().contains("winfsp"))
}

fn verify_backing_dir(path: &Path, expected: DirectoryIdentity, store_id: u64) -> io::Result<()> {
    let actual_id = query_dir_identity(path)?;
    if actual_id != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "backing directory {} identity mismatch: expected {:?}, found {:?}",
                path.display(),
                expected,
                actual_id
            ),
        ));
    }
    let actual_store = read_store_id(path)?;
    if actual_store != store_id {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "backing directory {} STORE_ID mismatch: expected {store_id}, found {actual_store}",
                path.display()
            ),
        ));
    }
    Ok(())
}

fn process_matches(pid: u32, expected_created_100ns: u64) -> bool {
    let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        return false;
    }
    unsafe { CloseHandle(handle) };
    matches!(
        resolve_process_identity(pid),
        Some((k, _)) if k.created_100ns == expected_created_100ns
    )
}

pub fn recover_in_place_mount(target_root: &Path) -> Result<MountRecoveryReport, DaemonError> {
    let (parent, original_name, ledger_dir) = ledger_dir_for_root(target_root)?;
    let abs_display = parent.join(&original_name).display().to_string();

    let Some(mut ledger) = read_latest_ledger(&ledger_dir)? else {
        return Ok(MountRecoveryReport {
            root: abs_display,
            status: "clean",
            recovered: false,
            mount_id: None,
            parked_path: None,
            phase: None,
            note: "no active or unrecovered in-place mount ledger found".to_owned(),
        });
    };

    let _lock = acquire_topology_lock(&ledger_dir).map_err(|err| {
        if err.kind() == io::ErrorKind::WouldBlock {
            DaemonError::AlreadyRunning {
                path: parent.join(&original_name),
            }
        } else {
            err.into()
        }
    })?;

    if process_matches(ledger.daemon_pid, ledger.daemon_created_100ns) {
        return Err(DaemonError::AlreadyRunning {
            path: parent.join(&original_name),
        });
    }

    let original = parent.join(&ledger.original_name);
    let parked = parent.join(&ledger.parked_name);
    let expected_id = DirectoryIdentity {
        volume_serial: ledger.backing_volume_serial,
        file_index: ledger.backing_file_index,
    };

    let orig_meta = fs::symlink_metadata(&original);
    let parked_meta = fs::symlink_metadata(&parked);

    let report = match (orig_meta, parked_meta) {
        (Ok(_), Err(e)) if e.kind() == io::ErrorKind::NotFound => {
            verify_backing_dir(&original, expected_id, ledger.store_id)?;
            ledger.sequence += 1;
            ledger.phase = MountPhase::Restored;
            write_ledger_slot(&ledger_dir, &ledger)?;
            MountRecoveryReport {
                root: original.display().to_string(),
                status: "already_restored",
                recovered: false,
                mount_id: Some(ledger.mount_id.clone()),
                parked_path: None,
                phase: Some(MountPhase::Restored),
                note: "original backing directory verified intact; ledger retired".to_owned(),
            }
        }
        (Err(e), Ok(_)) if e.kind() == io::ErrorKind::NotFound => {
            verify_backing_dir(&parked, expected_id, ledger.store_id)?;
            ledger.sequence += 1;
            ledger.phase = MountPhase::Restoring;
            write_ledger_slot(&ledger_dir, &ledger)?;
            move_dir_noreplace(&parked, &original)?;
            ledger.sequence += 1;
            ledger.phase = MountPhase::Restored;
            write_ledger_slot(&ledger_dir, &ledger)?;
            MountRecoveryReport {
                root: original.display().to_string(),
                status: "recovered",
                recovered: true,
                mount_id: Some(ledger.mount_id.clone()),
                parked_path: Some(parked.display().to_string()),
                phase: Some(MountPhase::Restored),
                note: "restored parked backing repository to original location".to_owned(),
            }
        }
        (Ok(_), Ok(_)) => {
            verify_backing_dir(&parked, expected_id, ledger.store_id)?;
            let is_dead_winfsp = is_proven_dead_winfsp_mountpoint(
                &original,
                ledger.expected_volume_name.as_deref(),
            )?;
            if !is_dead_winfsp {
                return Err(DaemonError::Backend(format!(
                    "refusing to overwrite foreign entry at {}; parked repository remains safely at {}",
                    original.display(),
                    parked.display()
                )));
            }
            ledger.sequence += 1;
            ledger.phase = MountPhase::Restoring;
            write_ledger_slot(&ledger_dir, &ledger)?;
            fs::remove_dir(&original)?;
            move_dir_noreplace(&parked, &original)?;
            ledger.sequence += 1;
            ledger.phase = MountPhase::Restored;
            write_ledger_slot(&ledger_dir, &ledger)?;
            MountRecoveryReport {
                root: original.display().to_string(),
                status: "recovered",
                recovered: true,
                mount_id: Some(ledger.mount_id.clone()),
                parked_path: Some(parked.display().to_string()),
                phase: Some(MountPhase::Restored),
                note: "removed dead WinFsp mountpoint and restored parked backing repository"
                    .to_owned(),
            }
        }
        (Err(e1), Err(e2))
            if e1.kind() == io::ErrorKind::NotFound && e2.kind() == io::ErrorKind::NotFound =>
        {
            return Err(DaemonError::Backend(format!(
                "fatal mount recovery state: neither {} nor {} exists",
                original.display(),
                parked.display()
            )));
        }
        (Err(e), _) | (_, Err(e)) => return Err(DaemonError::Io(e)),
    };

    drop(_lock);
    cleanup_ledger_dir_if_unlocked(&ledger_dir);
    Ok(report)
}

pub fn inspect_mount_health(target_root: &Path) -> Value {
    let winfsp = match probe_winfsp() {
        Ok(ver) => json!({
            "installed": true,
            "version": format!("{}.{}", ver.major, ver.minor),
            "dll_path": ver.dll_path.display().to_string(),
        }),
        Err(err) => json!({
            "installed": false,
            "error": err.to_string(),
        }),
    };
    let descriptor_path = target_root
        .join(".sheaf")
        .join("run")
        .join("mount-v1.json");
    let mount_descriptor = fs::read_to_string(&descriptor_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or(Value::Null);

    let ledger_status = match ledger_dir_for_root(target_root) {
        Ok((parent, _, dir)) => match read_latest_ledger(&dir) {
            Ok(Some(l)) => json!({
                "present": true,
                "ledger_dir": dir.display().to_string(),
                "phase": l.phase,
                "mount_id": l.mount_id,
                "parked_path": parent.join(&l.parked_name).display().to_string(),
                "daemon_alive": process_matches(l.daemon_pid, l.daemon_created_100ns),
            }),
            Ok(None) => json!({
                "present": false,
                "ledger_dir": dir.display().to_string(),
            }),
            Err(err) => json!({
                "present": true,
                "corrupt": true,
                "error": err.to_string(),
            }),
        },
        Err(err) => json!({
            "error": err.to_string(),
        }),
    };

    json!({
        "root": target_root.display().to_string(),
        "winfsp": winfsp,
        "mount_descriptor": mount_descriptor,
        "in_place_ledger": ledger_status,
    })
}

impl InPlaceLease {
    pub fn prepare(original_root: &Path) -> Result<Self, DaemonError> {
        let (parent, original_name, ledger_dir) = ledger_dir_for_root(original_root)?;
        let lock = acquire_topology_lock(&ledger_dir).map_err(|err| {
            if err.kind() == io::ErrorKind::WouldBlock {
                DaemonError::AlreadyRunning {
                    path: original_root.to_path_buf(),
                }
            } else {
                err.into()
            }
        })?;
        let parent_id = query_dir_identity(&parent)?;
        let backing_id = query_dir_identity(original_root)?;
        let store_id = read_store_id(original_root)?;
        let (daemon_pid, daemon_created_100ns) = current_process_identity()?;
        let mount_id = generate_mount_id();
        let parked_name = format!(".sheaf-backing-{mount_id}");
        let parked_root = parent.join(&parked_name);
        if fs::symlink_metadata(&parked_root).is_ok() {
            return Err(DaemonError::Backend(format!(
                "generated parked directory {} unexpectedly exists",
                parked_root.display()
            )));
        }

        let ledger = MountLedger {
            schema: 1,
            sequence: 1,
            mount_id,
            store_id,
            parent_volume_serial: parent_id.volume_serial,
            backing_volume_serial: backing_id.volume_serial,
            backing_file_index: backing_id.file_index,
            original_name,
            parked_name,
            daemon_pid,
            daemon_created_100ns,
            expected_volume_name: None,
            phase: MountPhase::Prepared,
        };
        write_ledger_slot(&ledger_dir, &ledger)?;
        Ok(Self {
            lock: Some(lock),
            ledger_dir,
            original_root: parent.join(&ledger.original_name),
            parked_root,
            ledger,
        })
    }

    pub fn advance(&mut self, phase: MountPhase, volume_name: Option<String>) -> io::Result<()> {
        self.ledger.sequence += 1;
        self.ledger.phase = phase;
        if volume_name.is_some() {
            self.ledger.expected_volume_name = volume_name;
        }
        write_ledger_slot(&self.ledger_dir, &self.ledger)
    }

    pub fn park_original(&mut self) -> io::Result<()> {
        self.advance(MountPhase::Moving, None)?;
        move_dir_noreplace(&self.original_root, &self.parked_root)?;
        self.advance(MountPhase::Parked, None)?;
        Ok(())
    }

    pub fn restore_parked(&mut self) -> io::Result<()> {
        self.advance(MountPhase::Restoring, None)?;
        move_dir_noreplace(&self.parked_root, &self.original_root)?;
        self.advance(MountPhase::Restored, None)?;
        Ok(())
    }

    pub fn retire(mut self) {
        let _ = self.lock.take();
        cleanup_ledger_dir_if_unlocked(&self.ledger_dir);
    }
}

pub fn spawn_windows_watchdog(
    original_root: &Path,
    pid: u32,
    start_100ns: u64,
) -> io::Result<Option<Child>> {
    let exe = std::env::current_exe()?;
    let target_exe = if exe
        .file_name()
        .is_some_and(|n| n.eq_ignore_ascii_case("sheafd.exe"))
    {
        exe
    } else if let Some(cand) = exe
        .parent()
        .map(|p| p.join("sheafd.exe"))
        .filter(|p| p.is_file())
        .or_else(|| {
            exe.parent()
                .and_then(|p| p.parent())
                .map(|p| p.join("sheafd.exe"))
                .filter(|p| p.is_file())
        })
    {
        cand
    } else {
        return Ok(None);
    };

    let parent_cwd = original_root
        .parent()
        .filter(|p| p.is_dir())
        .unwrap_or_else(|| Path::new("C:\\"));
    let child = Command::new(target_exe)
        .args([
            "watchdog",
            "--root",
            &original_root.display().to_string(),
            "--pid",
            &pid.to_string(),
            "--start",
            &start_100ns.to_string(),
        ])
        .current_dir(parent_cwd)
        .creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    Ok(Some(child))
}

pub fn stop_owned_watchdog(mut child: Child) {
    let _ = child.kill();
    let _ = child.wait();
}

pub fn watchdog_windows(root: &Path, pid: u32, start_100ns: u64) -> Result<(), DaemonError> {
    let handle = unsafe { OpenProcess(SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        return recover_in_place_mount(root).map(|_| ());
    }
    let matches_start = matches!(
        resolve_process_identity(pid),
        Some((k, _)) if k.created_100ns == start_100ns
    );
    if !matches_start {
        unsafe { CloseHandle(handle) };
        return Ok(());
    }
    let wait = unsafe { WaitForSingleObject(handle, INFINITE) };
    unsafe { CloseHandle(handle) };
    if wait != WAIT_OBJECT_0 {
        return Err(DaemonError::Io(io::Error::last_os_error()));
    }
    let _ = recover_in_place_mount(root)?;
    Ok(())
}
