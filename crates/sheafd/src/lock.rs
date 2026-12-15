//! The strict single-writer lock (design §8.3, §6.3 `run/`).
//!
//! The daemon holds `flock(LOCK_EX)` (Unix) or `LockFileEx(LOCKFILE_EXCLUSIVE_LOCK)`
//! (Windows) on `.sheaf/run/lock` for its entire lifetime.
//! A second daemon fails fast with [`DaemonError::AlreadyRunning`]; the lock
//! is the authority for "no running daemon", which is what makes stale-endpoint
//! cleanup safe.

use std::fs::{File, OpenOptions};
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
#[cfg(unix)]
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

/// A held single-writer lock. Dropping the value releases it (closing the
/// underlying descriptor/handle).
#[derive(Debug)]
pub struct WriterLock {
    /// Held only for its open descriptor/handle: closing it releases the lock.
    _file: File,
    path: PathBuf,
}

impl WriterLock {
    /// Acquires the exclusive, non-blocking lock under `run_dir`.
    #[cfg(unix)]
    pub fn acquire(run_dir: &Path) -> io::Result<Self> {
        use std::fs::Permissions;
        std::fs::create_dir_all(run_dir)?;
        let path = run_dir.join("lock");
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .mode(0o600)
            .open(&path)?;
        file.set_permissions(Permissions::from_mode(0o600))?;
        let acquired = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if acquired != 0 {
            let err = io::Error::last_os_error();
            // EWOULDBLOCK == EAGAIN on Linux.
            return Err(match err.raw_os_error() {
                Some(libc::EWOULDBLOCK) => io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "single-writer lock {} is held by another daemon",
                        path.display()
                    ),
                ),
                _ => err,
            });
        }
        Ok(WriterLock { _file: file, path })
    }

    /// Acquires the exclusive, non-blocking byte-range lock under `run_dir`
    /// via Windows `LockFileEx`.
    #[cfg(windows)]
    pub fn acquire(run_dir: &Path) -> io::Result<Self> {
        use std::os::windows::fs::OpenOptionsExt;
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Foundation::{ERROR_LOCK_VIOLATION, HANDLE};
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, LOCKFILE_EXCLUSIVE_LOCK,
            LOCKFILE_FAIL_IMMEDIATELY, LockFileEx,
        };
        use windows_sys::Win32::System::IO::OVERLAPPED;

        std::fs::create_dir_all(run_dir)?;
        let path = run_dir.join("lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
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
                    format!(
                        "single-writer lock {} is held by another daemon",
                        path.display()
                    ),
                ));
            }
            return Err(err);
        }
        Ok(WriterLock { _file: file, path })
    }

    /// The lock file path.
    pub fn path(&self) -> &Path {
        &self.path
    }
}