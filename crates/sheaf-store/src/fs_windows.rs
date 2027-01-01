//! Windows NTFS implementation of [`super::Fs`] for [`super::RealFs`].

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::mem::offset_of;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use windows_sys::Win32::Foundation::{
    ERROR_ALREADY_EXISTS, ERROR_FILE_EXISTS, ERROR_FILE_NOT_FOUND, ERROR_INVALID_PARAMETER,
    ERROR_NOT_SAME_DEVICE, ERROR_NOT_SUPPORTED, ERROR_PATH_NOT_FOUND, HANDLE,
    INVALID_HANDLE_VALUE,
};
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, CreateFileW, DELETE, FILE_ATTRIBUTE_DIRECTORY,
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_DISPOSITION_FLAG_DELETE,
    FILE_DISPOSITION_FLAG_POSIX_SEMANTICS, FILE_DISPOSITION_INFO, FILE_DISPOSITION_INFO_EX,
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_FLAG_WRITE_THROUGH,
    FILE_READ_ATTRIBUTES, FILE_RENAME_INFO, FILE_SHARE_DELETE, FILE_SHARE_READ,
    FILE_SHARE_WRITE, FileDispositionInfo, FileDispositionInfoEx, FileRenameInfo,
    FileRenameInfoEx, GetFileInformationByHandle, GetFullPathNameW, OPEN_EXISTING,
    SYNCHRONIZE, SetFileInformationByHandle,
};

use super::{
    DEFAULT_DIR_MODE, DEFAULT_FILE_MODE, DEFAULT_SYMLINK_MODE, Fs, FsMetadata, PublishMode,
    PublishMove, RealFs,
};

const WIN_SHARE_ALL: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
const FILE_RENAME_FLAG_REPLACE_IF_EXISTS: u32 = 0x0000_0001;
const FILE_RENAME_FLAG_POSIX_SEMANTICS: u32 = 0x0000_0002;

static DIR_NONCE: AtomicU64 = AtomicU64::new(0);

fn to_wide_nul(path: &Path) -> io::Result<Vec<u16>> {
    if path.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path must not be empty",
        ));
    }
    let mut wide = Vec::with_capacity(path.as_os_str().len() + 1);
    for unit in path.as_os_str().encode_wide() {
        if unit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "path contains NUL",
            ));
        }
        wide.push(unit);
    }
    wide.push(0);
    Ok(wide)
}

fn full_path_wide_no_nul(path: &Path) -> io::Result<Vec<u16>> {
    let wide = to_wide_nul(path)?;
    let mut buf = vec![0u16; 260];
    loop {
        let len = unsafe {
            GetFullPathNameW(
                wide.as_ptr(),
                u32::try_from(buf.len()).unwrap_or(u32::MAX),
                buf.as_mut_ptr(),
                std::ptr::null_mut(),
            )
        };
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        let len_usize = len as usize;
        if len_usize < buf.len() {
            buf.truncate(len_usize);
            return Ok(buf);
        }
        buf.resize(len_usize + 1, 0);
    }
}

fn is_reparse_meta(meta: &fs::Metadata) -> bool {
    meta.file_type().is_symlink() || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
}

fn reject_reparse_point(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if is_reparse_meta(&meta) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "reparse points are not followed by file operations",
        )),
        _ => Ok(()),
    }
}

fn verify_handle_not_reparse(handle: HANDLE) -> io::Result<()> {
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    let ok = unsafe { GetFileInformationByHandle(handle, &mut info) };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    if (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "reparse points are not followed by file operations",
        ));
    }
    Ok(())
}

fn open_non_reparse(path: &Path, opts: &mut OpenOptions) -> io::Result<File> {
    reject_reparse_point(path)?;
    let file = opts
        .share_mode(WIN_SHARE_ALL)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    verify_handle_not_reparse(file.as_raw_handle() as HANDLE)?;
    Ok(file)
}

fn open_handle_for_metadata_op(path: &Path, flags: u32) -> io::Result<OwnedHandle> {
    let wide = to_wide_nul(path)?;
    let raw = unsafe {
        CreateFileW(
            wide.as_ptr(),
            DELETE | SYNCHRONIZE | FILE_READ_ATTRIBUTES,
            WIN_SHARE_ALL,
            std::ptr::null(),
            OPEN_EXISTING,
            flags,
            std::ptr::null_mut(),
        )
    };
    if raw == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(raw as std::os::windows::io::RawHandle) })
}

fn map_rename_error(err: io::Error) -> io::Error {
    let kind = match err.raw_os_error().map(|c| c as u32) {
        Some(c) if c == ERROR_ALREADY_EXISTS || c == ERROR_FILE_EXISTS => {
            io::ErrorKind::AlreadyExists
        }
        Some(c) if c == ERROR_FILE_NOT_FOUND || c == ERROR_PATH_NOT_FOUND => {
            io::ErrorKind::NotFound
        }
        Some(c) if c == ERROR_NOT_SAME_DEVICE => io::ErrorKind::CrossesDevices,
        _ => return err,
    };
    if err.kind() == kind {
        err
    } else {
        io::Error::new(kind, err)
    }
}

fn ex_unsupported(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error().map(|c| c as u32),
        Some(c) if c == ERROR_INVALID_PARAMETER || c == ERROR_NOT_SUPPORTED
    )
}

fn rename_by_handle(from: &Path, to: &Path, mode: PublishMode) -> io::Result<()> {
    let handle = open_handle_for_metadata_op(
        from,
        FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_WRITE_THROUGH,
    )?;
    let wide_to = full_path_wide_no_nul(to)?;
    let header_bytes = offset_of!(FILE_RENAME_INFO, FileName);
    let name_bytes = wide_to
        .len()
        .checked_mul(std::mem::size_of::<u16>())
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "destination path too long"))?;
    let total_bytes = header_bytes + (wide_to.len() + 1) * std::mem::size_of::<u16>();
    let total_bytes_u32 = u32::try_from(total_bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "destination path too long"))?;

    let mut buf = vec![0u64; total_bytes.div_ceil(std::mem::size_of::<u64>())];
    let info_ptr = buf.as_mut_ptr().cast::<FILE_RENAME_INFO>();
    unsafe {
        (*info_ptr).RootDirectory = std::ptr::null_mut();
        (*info_ptr).FileNameLength = name_bytes;
        let dst = std::ptr::addr_of_mut!((*info_ptr).FileName).cast::<u16>();
        std::ptr::copy_nonoverlapping(wide_to.as_ptr(), dst, wide_to.len());
        *dst.add(wide_to.len()) = 0;
        (*info_ptr).Anonymous.Flags = match mode {
            PublishMode::ReplaceOwned => {
                FILE_RENAME_FLAG_REPLACE_IF_EXISTS | FILE_RENAME_FLAG_POSIX_SEMANTICS
            }
            PublishMode::NoReplace => 0,
        };
    }

    let raw_handle = handle.as_raw_handle() as HANDLE;
    let ok = unsafe {
        SetFileInformationByHandle(
            raw_handle,
            FileRenameInfoEx,
            buf.as_ptr().cast(),
            total_bytes_u32,
        )
    };
    if ok != 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if !ex_unsupported(&err) {
        return Err(map_rename_error(err));
    }

    // Fallback when underlying volume/Windows build rejects FileRenameInfoEx.
    unsafe {
        buf.as_mut_ptr()
            .cast::<FILE_RENAME_INFO>()
            .as_mut()
            .expect("non-null")
            .Anonymous
            .ReplaceIfExists = matches!(mode, PublishMode::ReplaceOwned);
    }
    let ok_fallback = unsafe {
        SetFileInformationByHandle(
            raw_handle,
            FileRenameInfo,
            buf.as_ptr().cast(),
            total_bytes_u32,
        )
    };
    if ok_fallback != 0 {
        Ok(())
    } else {
        Err(map_rename_error(io::Error::last_os_error()))
    }
}

fn delete_by_handle(handle: &OwnedHandle) -> io::Result<()> {
    let raw_handle = handle.as_raw_handle() as HANDLE;
    let info_ex = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS,
    };
    let ok = unsafe {
        SetFileInformationByHandle(
            raw_handle,
            FileDispositionInfoEx,
            (&raw const info_ex).cast(),
            std::mem::size_of::<FILE_DISPOSITION_INFO_EX>() as u32,
        )
    };
    if ok != 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    if !ex_unsupported(&err) {
        return Err(err);
    }

    let info = FILE_DISPOSITION_INFO { DeleteFile: true };
    let ok_fallback = unsafe {
        SetFileInformationByHandle(
            raw_handle,
            FileDispositionInfo,
            (&raw const info).cast(),
            std::mem::size_of::<FILE_DISPOSITION_INFO>() as u32,
        )
    };
    if ok_fallback != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

impl Fs for RealFs {
    fn supports_dir_sync(&self) -> bool {
        false
    }

    fn supports_rename_exchange(&self) -> bool {
        false
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)
    }

    fn create_dir(&self, path: &Path) -> io::Result<()> {
        fs::create_dir(path)
    }

    fn symlink(&self, _target: &Path, _path: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "symlink creation is not supported on Windows",
        ))
    }

    fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        fs::read_link(path)
    }

    fn set_mode(&self, path: &Path, _mode: u32) -> io::Result<()> {
        let meta = fs::symlink_metadata(path)?;
        if is_reparse_meta(&meta) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "reparse points are not followed by set_mode",
            ));
        }
        Ok(())
    }

    fn write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let mut file = open_non_reparse(
            path,
            OpenOptions::new().write(true).create(true).truncate(true),
        )?;
        file.write_all(data)
    }

    fn append(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let mut file = open_non_reparse(path, OpenOptions::new().create(true).append(true))?;
        file.write_all(data)
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let mut file = open_non_reparse(path, OpenOptions::new().read(true))?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        Ok(buf)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        rename_by_handle(from, to, PublishMode::ReplaceOwned)
    }

    fn rename_exchange(&self, _from: &Path, _to: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "rename_exchange requires Linux renameat2",
        ))
    }

    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        rename_by_handle(from, to, PublishMode::NoReplace)
    }

    fn pwrite(&self, path: &Path, mut offset: u64, mut data: &[u8]) -> io::Result<()> {
        let file = open_non_reparse(path, OpenOptions::new().write(true))?;
        while !data.is_empty() {
            let written = file.seek_write(data, offset)?;
            if written == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "seek_write wrote 0 bytes",
                ));
            }
            offset = offset
                .checked_add(written as u64)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
            data = &data[written..];
        }
        Ok(())
    }

    fn write_new(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .share_mode(WIN_SHARE_ALL)
            .open(path)?;
        file.write_all(data)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn remove_dir(&self, path: &Path) -> io::Result<()> {
        fs::remove_dir(path)
    }

    fn truncate(&self, path: &Path, len: u64) -> io::Result<()> {
        let file = open_non_reparse(path, OpenOptions::new().write(true))?;
        file.set_len(len)
    }

    fn sync_file(&self, path: &Path) -> io::Result<()> {
        let file = open_non_reparse(path, OpenOptions::new().write(true))?;
        file.sync_all()
    }

    fn sync_dir(&self, _path: &Path) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "NTFS has no supported POSIX directory-fsync equivalent; use semantic publication methods",
        ))
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<PathBuf>> {
        let mut entries = fs::read_dir(path)?
            .map(|entry| entry.map(|e| e.path()))
            .collect::<io::Result<Vec<_>>>()?;
        entries.sort();
        Ok(entries)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        let meta = fs::symlink_metadata(path)?;
        let is_reparse = is_reparse_meta(&meta);
        if is_reparse {
            return Ok(FsMetadata {
                len: meta.len(),
                is_dir: false,
                is_file: false,
                is_symlink: true,
                mode: DEFAULT_SYMLINK_MODE,
            });
        }
        let is_dir = meta.is_dir();
        let is_file = meta.is_file();
        let mode = if is_dir {
            DEFAULT_DIR_MODE
        } else if is_file {
            DEFAULT_FILE_MODE
        } else {
            0
        };
        Ok(FsMetadata {
            len: meta.len(),
            is_dir,
            is_file,
            is_symlink: false,
            mode,
        })
    }

    fn publish_moves(&self, moves: &[PublishMove<'_>]) -> io::Result<()> {
        for mv in moves {
            rename_by_handle(mv.from, mv.to, mv.mode)?;
        }
        Ok(())
    }

    fn create_dir_durable(&self, path: &Path) -> io::Result<()> {
        if path.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "directory path must not be empty",
            ));
        }
        let parent = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let pid = std::process::id();
        let tmp = loop {
            let seq = DIR_NONCE.fetch_add(1, Ordering::Relaxed);
            let candidate = parent.join(format!(".sheaf-dir-{pid}-{seq}"));
            match fs::create_dir(&candidate) {
                Ok(()) => break candidate,
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => return Err(err),
            }
        };
        if let Err(err) = rename_by_handle(&tmp, path, PublishMode::NoReplace) {
            let _ = fs::remove_dir(&tmp);
            return Err(err);
        }
        Ok(())
    }

    fn remove_file_durable(&self, path: &Path) -> io::Result<()> {
        if let Ok(meta) = fs::symlink_metadata(path) {
            if meta.is_dir() && !is_reparse_meta(&meta) {
                return Err(io::Error::from(io::ErrorKind::IsADirectory));
            }
        }
        let handle = open_handle_for_metadata_op(
            path,
            FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_WRITE_THROUGH,
        )?;
        delete_by_handle(&handle)
    }

    fn remove_dir_durable(&self, path: &Path) -> io::Result<()> {
        let handle = open_handle_for_metadata_op(
            path,
            FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_WRITE_THROUGH,
        )?;
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        let ok = unsafe { GetFileInformationByHandle(handle.as_raw_handle() as HANDLE, &mut info) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        if (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) == 0 {
            return Err(io::Error::from(io::ErrorKind::NotADirectory));
        }
        delete_by_handle(&handle)
    }
}
