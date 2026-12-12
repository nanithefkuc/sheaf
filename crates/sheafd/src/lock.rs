//! The strict single-writer flock (design §8.3, §6.3 `run/`).
//!
//! The daemon holds `LOCK_EX` on `.sheaf/run/lock` for its entire lifetime.
//! A second daemon fails fast with [`DaemonError::AlreadyRunning`]; the lock
//! is the authority for "no running daemon", which is what makes stale-socket
//! cleanup safe.

use std::fs::{File, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

/// A held single-writer lock. Dropping the value releases it (the fd closes).
pub struct WriterLock {
    /// Held only for its open descriptor: closing it releases the flock.
    _file: File,
    path: PathBuf,
}

impl WriterLock {
    /// Acquires the exclusive, non-blocking lock under `run_dir`.
    ///
    /// The lock file is created with mode 0600 and tightened if it already
    /// existed with wider permissions.
    pub fn acquire(run_dir: &Path) -> io::Result<Self> {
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
                    err.kind(),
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

    /// The lock file path.
    pub fn path(&self) -> &Path {
        &self.path
    }
}