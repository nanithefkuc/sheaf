//! Dynamic WinFsp v2.2 DLL loader (`winfsp-x64.dll` / `winfsp-a64.dll`), resolved strictly from
//! the trusted WinFsp registry installation path with no CWD/PATH search.

use std::ffi::{CString, OsString, c_void};
use std::fmt;
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use windows_sys::Win32::Foundation::{ERROR_SUCCESS, FreeLibrary, HMODULE};
use windows_sys::Win32::System::LibraryLoader::{
    GetProcAddress, LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR, LOAD_LIBRARY_SEARCH_SYSTEM32,
    LoadLibraryExW,
};
use windows_sys::Win32::System::Registry::{HKEY_LOCAL_MACHINE, RRF_RT_REG_SZ, RegGetValueW};

use super::abi::{
    FSP_DLL_NAME, FSP_FSCTL_PRODUCT_FULL_REGKEY, FspFileSystem, FspFileSystemInterface,
    FspFsctlDirInfo, FspFsctlNotifyInfo, FspFsctlVolumeParams, NtStatus, nt_success,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WinFspVersion {
    pub major: u16,
    pub minor: u16,
    pub dll_path: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WinFspError {
    NotInstalled(String),
    DllLoadFailed(String),
    MissingExport(&'static str),
    IncompatibleVersion { major: u16, minor: u16 },
}

impl fmt::Display for WinFspError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WinFspError::NotInstalled(msg) => write!(f, "{msg}"),
            WinFspError::DllLoadFailed(msg) => write!(f, "{msg}"),
            WinFspError::MissingExport(sym) => {
                write!(f, "WinFsp DLL missing required export `{sym}`")
            }
            WinFspError::IncompatibleVersion { major, minor } => write!(
                f,
                "WinFsp runtime version {major}.{minor} is unsupported (requires >= 1.12 or 2.x)"
            ),
        }
    }
}

impl std::error::Error for WinFspError {}

pub type FnFspVersion = unsafe extern "system" fn(p_version: *mut u32) -> NtStatus;
pub type FnFspNtStatusFromWin32 = unsafe extern "system" fn(error: u32) -> NtStatus;
pub type FnFspFileSystemPreflight =
    unsafe extern "system" fn(device_path: *const u16, mount_point: *const u16) -> NtStatus;
pub type FnFspFileSystemCreate = unsafe extern "system" fn(
    device_path: *const u16,
    volume_params: *const FspFsctlVolumeParams,
    interface: *const FspFileSystemInterface,
    p_file_system: *mut *mut FspFileSystem,
) -> NtStatus;
pub type FnFspFileSystemDelete = unsafe extern "system" fn(file_system: *mut FspFileSystem);
pub type FnFspFileSystemSetMountPoint =
    unsafe extern "system" fn(file_system: *mut FspFileSystem, mount_point: *const u16) -> NtStatus;
pub type FnFspFileSystemRemoveMountPoint =
    unsafe extern "system" fn(file_system: *mut FspFileSystem);
pub type FnFspFileSystemStartDispatcher =
    unsafe extern "system" fn(file_system: *mut FspFileSystem, thread_count: u32) -> NtStatus;
pub type FnFspFileSystemStopDispatcher =
    unsafe extern "system" fn(file_system: *mut FspFileSystem);
pub type FnFspFileSystemMountPointF =
    unsafe extern "system" fn(file_system: *mut FspFileSystem) -> *mut u16;
pub type FnFspFileSystemOperationProcessIdF = unsafe extern "system" fn() -> u32;
pub type FnFspFileSystemNotifyBegin =
    unsafe extern "system" fn(file_system: *mut FspFileSystem, timeout: u32) -> NtStatus;
pub type FnFspFileSystemNotify = unsafe extern "system" fn(
    file_system: *mut FspFileSystem,
    notify_info: *mut FspFsctlNotifyInfo,
    size: usize,
) -> NtStatus;
pub type FnFspFileSystemNotifyEnd =
    unsafe extern "system" fn(file_system: *mut FspFileSystem) -> NtStatus;
pub type FnFspFileSystemAddNotifyInfo = unsafe extern "system" fn(
    notify_info: *mut FspFsctlNotifyInfo,
    buffer: *mut c_void,
    length: u32,
    p_bytes_transferred: *mut u32,
) -> u8;
pub type FnFspFileSystemAcquireDirectoryBuffer = unsafe extern "system" fn(
    p_dir_buffer: *mut *mut c_void,
    reset: u8,
    p_result: *mut NtStatus,
) -> u8;
pub type FnFspFileSystemFillDirectoryBuffer = unsafe extern "system" fn(
    p_dir_buffer: *mut *mut c_void,
    dir_info: *mut FspFsctlDirInfo,
    p_result: *mut NtStatus,
) -> u8;
pub type FnFspFileSystemReleaseDirectoryBuffer =
    unsafe extern "system" fn(p_dir_buffer: *mut *mut c_void);
pub type FnFspFileSystemReadDirectoryBuffer = unsafe extern "system" fn(
    p_dir_buffer: *mut *mut c_void,
    marker: *const u16,
    buffer: *mut c_void,
    length: u32,
    p_bytes_transferred: *mut u32,
);
pub type FnFspFileSystemDeleteDirectoryBuffer =
    unsafe extern "system" fn(p_dir_buffer: *mut *mut c_void);

pub struct WinFspApi {
    module: HMODULE,
    pub version: WinFspVersion,
    pub fsp_version: FnFspVersion,
    pub nt_status_from_win32: FnFspNtStatusFromWin32,
    pub preflight: FnFspFileSystemPreflight,
    pub create: FnFspFileSystemCreate,
    pub delete: FnFspFileSystemDelete,
    pub set_mount_point: FnFspFileSystemSetMountPoint,
    pub remove_mount_point: FnFspFileSystemRemoveMountPoint,
    pub start_dispatcher: FnFspFileSystemStartDispatcher,
    pub stop_dispatcher: FnFspFileSystemStopDispatcher,
    pub mount_point: FnFspFileSystemMountPointF,
    pub operation_process_id: FnFspFileSystemOperationProcessIdF,
    pub notify_begin: FnFspFileSystemNotifyBegin,
    pub notify: FnFspFileSystemNotify,
    pub notify_end: FnFspFileSystemNotifyEnd,
    pub add_notify_info: FnFspFileSystemAddNotifyInfo,
    pub acquire_dir_buffer: FnFspFileSystemAcquireDirectoryBuffer,
    pub fill_dir_buffer: FnFspFileSystemFillDirectoryBuffer,
    pub release_dir_buffer: FnFspFileSystemReleaseDirectoryBuffer,
    pub read_dir_buffer: FnFspFileSystemReadDirectoryBuffer,
    pub delete_dir_buffer: FnFspFileSystemDeleteDirectoryBuffer,
}

// SAFETY: HMODULE and resolved WinFsp exports are process-global immutable function pointers
// guarded by module lifetime in `WinFspApi::drop`.
unsafe impl Send for WinFspApi {}
// SAFETY: all exported WinFsp functions in this table are thread-safe DLL entrypoints.
unsafe impl Sync for WinFspApi {}

impl Drop for WinFspApi {
    fn drop(&mut self) {
        if !self.module.is_null() {
            // SAFETY: module handle was returned by `LoadLibraryExW` and is freed once here
            // after all dispatcher threads and callbacks referencing it have terminated.
            unsafe {
                FreeLibrary(self.module);
            }
        }
    }
}

fn to_wide_nul(text: &str) -> Vec<u16> {
    std::ffi::OsStr::new(text)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

fn query_install_dir_regkey(subkey: &str) -> Option<PathBuf> {
    let subkey_w = to_wide_nul(subkey);
    let value_w = to_wide_nul("InstallDir");
    let mut buf = vec![0u16; 1024];
    let mut size_bytes = (buf.len() * std::mem::size_of::<u16>()) as u32;
    let status = unsafe {
        RegGetValueW(
            HKEY_LOCAL_MACHINE,
            subkey_w.as_ptr(),
            value_w.as_ptr(),
            RRF_RT_REG_SZ,
            std::ptr::null_mut(),
            buf.as_mut_ptr().cast(),
            &mut size_bytes,
        )
    };
    if status != ERROR_SUCCESS {
        return None;
    }
    let units = (size_bytes as usize) / std::mem::size_of::<u16>();
    let trimmed = &buf[..units.min(buf.len())];
    let nul_pos = trimmed.iter().position(|&c| c == 0).unwrap_or(trimmed.len());
    let path = PathBuf::from(OsString::from_wide(&trimmed[..nul_pos]));
    if path.as_os_str().is_empty() {
        None
    } else {
        Some(path)
    }
}

fn resolve_winfsp_dll_path() -> Result<PathBuf, WinFspError> {
    let install_dir = query_install_dir_regkey(FSP_FSCTL_PRODUCT_FULL_REGKEY)
        .or_else(|| query_install_dir_regkey("Software\\WinFsp"))
        .ok_or_else(|| {
            WinFspError::NotInstalled(format!(
                "WinFsp is not installed (registry key HKLM\\{FSP_FSCTL_PRODUCT_FULL_REGKEY}\\InstallDir missing). Install WinFsp (`winget install WinFsp.WinFsp`) to enable Tier F on Windows."
            ))
        })?;
    let dll_path = install_dir.join("bin").join(FSP_DLL_NAME);
    if !dll_path.is_file() {
        return Err(WinFspError::NotInstalled(format!(
            "WinFsp installation directory {} does not contain bin\\{FSP_DLL_NAME}",
            install_dir.display()
        )));
    }
    Ok(dll_path)
}

unsafe fn resolve_symbol<T: Copy>(
    module: HMODULE,
    name: &'static str,
) -> Result<T, WinFspError> {
    let c_name = CString::new(name).map_err(|_| WinFspError::MissingExport(name))?;
    let proc_addr = unsafe { GetProcAddress(module, c_name.as_ptr().cast()) };
    let Some(proc_fn) = proc_addr else {
        return Err(WinFspError::MissingExport(name));
    };
    // SAFETY: caller supplies the exact C function pointer signature matching `name`.
    Ok(unsafe { std::mem::transmute_copy(&proc_fn) })
}

struct ModuleGuard(HMODULE);

impl Drop for ModuleGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                FreeLibrary(self.0);
            }
        }
    }
}

fn load_from_path(dll_path: &Path) -> Result<Arc<WinFspApi>, WinFspError> {
    let path_w: Vec<u16> = dll_path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let module = unsafe {
        LoadLibraryExW(
            path_w.as_ptr(),
            std::ptr::null_mut(),
            LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_SYSTEM32,
        )
    };
    if module.is_null() {
        let err = std::io::Error::last_os_error();
        return Err(WinFspError::DllLoadFailed(format!(
            "failed to load {}: {err}",
            dll_path.display()
        )));
    }
    let mut guard = ModuleGuard(module);

    let fsp_version: FnFspVersion = unsafe { resolve_symbol(module, "FspVersion")? };
    let mut raw_ver: u32 = 0;
    let ver_status = unsafe { fsp_version(&mut raw_ver) };
    if !nt_success(ver_status) {
        return Err(WinFspError::DllLoadFailed(format!(
            "FspVersion failed with NTSTATUS 0x{:08X}",
            ver_status as u32
        )));
    }
    let major = (raw_ver >> 16) as u16;
    let minor = (raw_ver & 0xFFFF) as u16;
    if !(major >= 2 || (major == 1 && minor >= 12)) {
        return Err(WinFspError::IncompatibleVersion { major, minor });
    }

    let api = unsafe {
        WinFspApi {
            module,
            version: WinFspVersion {
                major,
                minor,
                dll_path: dll_path.to_path_buf(),
            },
            fsp_version,
            nt_status_from_win32: resolve_symbol(module, "FspNtStatusFromWin32")?,
            preflight: resolve_symbol(module, "FspFileSystemPreflight")?,
            create: resolve_symbol(module, "FspFileSystemCreate")?,
            delete: resolve_symbol(module, "FspFileSystemDelete")?,
            set_mount_point: resolve_symbol(module, "FspFileSystemSetMountPoint")?,
            remove_mount_point: resolve_symbol(module, "FspFileSystemRemoveMountPoint")?,
            start_dispatcher: resolve_symbol(module, "FspFileSystemStartDispatcher")?,
            stop_dispatcher: resolve_symbol(module, "FspFileSystemStopDispatcher")?,
            mount_point: resolve_symbol(module, "FspFileSystemMountPointF")?,
            operation_process_id: resolve_symbol(module, "FspFileSystemOperationProcessIdF")?,
            notify_begin: resolve_symbol(module, "FspFileSystemNotifyBegin")?,
            notify: resolve_symbol(module, "FspFileSystemNotify")?,
            notify_end: resolve_symbol(module, "FspFileSystemNotifyEnd")?,
            add_notify_info: resolve_symbol(module, "FspFileSystemAddNotifyInfo")?,
            acquire_dir_buffer: resolve_symbol(module, "FspFileSystemAcquireDirectoryBuffer")?,
            fill_dir_buffer: resolve_symbol(module, "FspFileSystemFillDirectoryBuffer")?,
            release_dir_buffer: resolve_symbol(module, "FspFileSystemReleaseDirectoryBuffer")?,
            read_dir_buffer: resolve_symbol(module, "FspFileSystemReadDirectoryBuffer")?,
            delete_dir_buffer: resolve_symbol(module, "FspFileSystemDeleteDirectoryBuffer")?,
        }
    };
    guard.0 = std::ptr::null_mut();
    Ok(Arc::new(api))
}

/// Probes whether a compatible WinFsp runtime DLL is installed without keeping it loaded.
pub fn probe_winfsp() -> Result<WinFspVersion, WinFspError> {
    let api = load_winfsp()?;
    Ok(api.version.clone())
}

/// Dynamically loads the architecture-appropriate WinFsp DLL (`winfsp-x64.dll` / `winfsp-a64.dll`)
/// from the trusted registry InstallDir and validates exports.
pub fn load_winfsp() -> Result<Arc<WinFspApi>, WinFspError> {
    let dll_path = resolve_winfsp_dll_path()?;
    load_from_path(&dll_path)
}
