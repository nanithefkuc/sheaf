//! Backing-to-mount Windows directory/file change notifications via WinFsp.
//!
//! All calls run from the background delivery/notification thread with NO VFS
//! mutex and NO Store lock held, avoiding `FspFileSystemNotifyBegin` / rename
//! deadlocks (`STATUS_CANT_WAIT` defers cleanly for retry).

use std::collections::BTreeSet;
use std::ffi::c_void;
use std::os::windows::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use windows_sys::Win32::Storage::FileSystem::{
    FILE_ACTION_MODIFIED, FILE_NOTIFY_CHANGE_ATTRIBUTES, FILE_NOTIFY_CHANGE_DIR_NAME,
    FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE, FILE_NOTIFY_CHANGE_SIZE,
};

use super::abi::{
    FspFileSystem, FspFsctlNotifyInfo, STATUS_CANT_WAIT, nt_success,
};
use super::loader::WinFspApi;

const NOTIFY_FILE_FILTER: u32 =
    FILE_NOTIFY_CHANGE_FILE_NAME | FILE_NOTIFY_CHANGE_ATTRIBUTES | FILE_NOTIFY_CHANGE_SIZE | FILE_NOTIFY_CHANGE_LAST_WRITE;
const NOTIFY_DIR_FILTER: u32 = FILE_NOTIFY_CHANGE_DIR_NAME | FILE_NOTIFY_CHANGE_LAST_WRITE;
const NOTIFY_BUF_BYTES: usize = 16 * 1024;

fn format_winfsp_rel(rel: &Path) -> Vec<u16> {
    let mut wide = Vec::new();
    wide.push(b'\\' as u16);
    let mut first = true;
    for comp in rel.components() {
        if let Component::Normal(part) = comp {
            if !first {
                wide.push(b'\\' as u16);
            }
            first = false;
            wide.extend(part.encode_wide());
        }
    }
    wide
}

fn build_single_notify_entry(rel: &Path, filter: u32, action: u32) -> Option<Vec<u64>> {
    let wide = format_winfsp_rel(rel);
    let name_bytes = wide.len().checked_mul(std::mem::size_of::<u16>())?;
    let total_size = std::mem::size_of::<FspFsctlNotifyInfo>().checked_add(name_bytes)?;
    let size_u16 = u16::try_from(total_size).ok()?;
    let words = total_size.div_ceil(std::mem::size_of::<u64>());
    let mut buf = vec![0u64; words];
    let info_ptr = buf.as_mut_ptr().cast::<FspFsctlNotifyInfo>();
    unsafe {
        (*info_ptr).size = size_u16;
        (*info_ptr).filter = filter;
        (*info_ptr).action = action;
        let dst = buf
            .as_mut_ptr()
            .cast::<u8>()
            .add(std::mem::size_of::<FspFsctlNotifyInfo>())
            .cast::<u16>();
        std::ptr::copy_nonoverlapping(wide.as_ptr(), dst, wide.len());
    }
    Some(buf)
}

/// Attempts to deliver WinFsp change notifications for `paths` (and their parent dirs).
///
/// Returns `Ok(true)` if processed (or empty), `Ok(false)` if WinFsp returned
/// `STATUS_CANT_WAIT` (caller should retain `paths` and retry shortly).
pub fn send_backing_notifications(
    api: &WinFspApi,
    fs: *mut FspFileSystem,
    paths: &[PathBuf],
) -> std::io::Result<bool> {
    if fs.is_null() || paths.is_empty() {
        return Ok(true);
    }

    let mut targets: BTreeSet<(PathBuf, u32)> = BTreeSet::new();
    for p in paths {
        if p.as_os_str().is_empty() {
            continue;
        }
        targets.insert((p.clone(), NOTIFY_FILE_FILTER));
        if let Some(parent) = p.parent() {
            if !parent.as_os_str().is_empty() {
                targets.insert((parent.to_path_buf(), NOTIFY_DIR_FILTER));
            }
        }
    }
    if targets.is_empty() {
        return Ok(true);
    }

    let begin_status = unsafe { (api.notify_begin)(fs, 200) };
    if begin_status == STATUS_CANT_WAIT {
        return Ok(false);
    }
    if !nt_success(begin_status) {
        return Err(std::io::Error::other(format!(
            "FspFileSystemNotifyBegin failed: NTSTATUS 0x{:08X}",
            begin_status as u32
        )));
    }

    struct NotifyEndGuard<'a> {
        api: &'a WinFspApi,
        fs: *mut FspFileSystem,
    }
    impl Drop for NotifyEndGuard<'_> {
        fn drop(&mut self) {
            unsafe {
                let _ = (self.api.notify_end)(self.fs);
            }
        }
    }
    let _end_guard = NotifyEndGuard { api, fs };

    let mut batch = vec![0u64; NOTIFY_BUF_BYTES / std::mem::size_of::<u64>()];
    let mut bytes_transferred: u32 = 0;

    for (rel, filter) in targets {
        let Some(mut entry) = build_single_notify_entry(&rel, filter, FILE_ACTION_MODIFIED) else {
            continue;
        };
        let entry_ptr = entry.as_mut_ptr().cast::<FspFsctlNotifyInfo>();
        let added = unsafe {
            (api.add_notify_info)(
                entry_ptr,
                batch.as_mut_ptr().cast::<c_void>(),
                NOTIFY_BUF_BYTES as u32,
                &mut bytes_transferred,
            )
        };
        if added == 0 && bytes_transferred > 0 {
            let status = unsafe {
                (api.notify)(
                    fs,
                    batch.as_mut_ptr().cast::<FspFsctlNotifyInfo>(),
                    bytes_transferred as usize,
                )
            };
            if !nt_success(status) {
                return Err(std::io::Error::other(format!(
                    "FspFileSystemNotify failed: NTSTATUS 0x{:08X}",
                    status as u32
                )));
            }
            bytes_transferred = 0;
            let _ = unsafe {
                (api.add_notify_info)(
                    entry_ptr,
                    batch.as_mut_ptr().cast::<c_void>(),
                    NOTIFY_BUF_BYTES as u32,
                    &mut bytes_transferred,
                )
            };
        }
    }

    if bytes_transferred > 0 {
        let status = unsafe {
            (api.notify)(
                fs,
                batch.as_mut_ptr().cast::<FspFsctlNotifyInfo>(),
                bytes_transferred as usize,
            )
        };
        if !nt_success(status) {
            return Err(std::io::Error::other(format!(
                "FspFileSystemNotify failed: NTSTATUS 0x{:08X}",
                status as u32
            )));
        }
    }

    Ok(true)
}
