//! Secure backing-tree I/O for the Tier F overmount.
//!
//! Every backing operation is relative to a directory fd (`dirfd`) that is
//! opened *before* the FUSE mount is established over `root` (design §4.2).
//! After the overmount, the visible path resolves into the mount, so backing
//! I/O through the visible path would recurse; all reads, writes, metadata
//! operations and directory walks therefore go through
//! `openat`/`fstatat`/`readlinkat`/`renameat2` and friends relative to the
//! retained fd.
//!
//! Containment: relative paths are built from kernel-supplied names (no
//! `/` or NUL) joined under `dirfd`. Directory walks use `O_NOFOLLOW` so
//! symlinked directories are never descended; final-component reads use
//! `O_NOFOLLOW` so a racing symlink swap cannot redirect I/O outside the
//! backing tree. `statfs` uses `libc::fstatfs` on the retained `dirfd`.

use std::ffi::{CStr, CString, OsStr, OsString};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};

/// Raw directory entry produced by `getdents64`.
#[derive(Clone, Debug)]
pub struct RawDirent {
    pub ino: u64,
    /// Kernel `d_off` cookie for seeking to the next entry via `lseek`.
    pub off: i64,
    /// Linux `d_type` value (DT_DIR=4, DT_REG=8, DT_LNK=10, ...).
    pub d_type: u8,
    pub name: OsString,
}

/// Retained handle to the backing directory, opened before the mount.
pub struct Backing {
    dirfd: OwnedFd,
}

impl Backing {
    /// Open `root` as a directory fd. Must be called before mounting.
    /// `root` is caller-trusted (the repo path), so no containment check.
    pub fn open(root: &Path) -> io::Result<Self> {
        let root_c = CString::new(root.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in root path"))?;
        let fd = unsafe {
            libc::openat(
                libc::AT_FDCWD,
                root_c.as_ptr(),
                libc::O_DIRECTORY | libc::O_CLOEXEC,
                0,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // Safety: fd is freshly created, > 2, and not yet owned.
        Ok(Self {
            dirfd: unsafe { OwnedFd::from_raw_fd(fd) },
        })
    }

    pub fn dirfd(&self) -> &OwnedFd {
        &self.dirfd
    }

    fn raw(&self) -> libc::c_int {
        self.dirfd.as_raw_fd()
    }

    /// `fstatat(dirfd, rel, AT_SYMLINK_NOFOLLOW?)`.
    pub fn stat(&self, rel: &Path, nofollow: bool) -> io::Result<libc::stat> {
        let rel_c = c_path(rel)?;
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        let flags = if nofollow {
            libc::AT_SYMLINK_NOFOLLOW
        } else {
            0
        };
        let rc = unsafe { libc::fstatat(self.raw(), rel_c.as_ptr(), &mut st, flags) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(st)
        }
    }

    /// `openat(dirfd, rel, flags, mode)`.
    pub fn open_file(
        &self,
        rel: &Path,
        flags: libc::c_int,
        mode: libc::mode_t,
    ) -> io::Result<OwnedFd> {
        let rel_c = c_path(rel)?;
        let fd = unsafe { libc::openat(self.raw(), rel_c.as_ptr(), flags, mode) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // Safety: fresh fd, not owned elsewhere.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    /// Read a whole regular file relative to `dirfd` (capture image read).
    /// Uses `O_NOFOLLOW` on the final component so a racing symlink swap
    /// fails with `ELOOP` instead of redirecting outside the tree.
    pub fn read_whole(&self, rel: &Path) -> io::Result<Vec<u8>> {
        self.read_whole_with_hint(rel, None)
    }

    /// Read a whole regular file relative to `dirfd` with an optional size hint
    /// (avoids oversized buffer allocations for typical small source files).
    pub fn read_whole_with_hint(&self, rel: &Path, size_hint: Option<u64>) -> io::Result<Vec<u8>> {
        let fd = self.open_file(rel, libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW, 0)?;
        read_fd_all(&fd, size_hint)
    }

    /// Read a whole regular file relative to an already-open parent directory
    /// fd (single-component `openat` + sized read, no root-to-leaf walk).
    pub fn read_whole_in_dir(
        dirfd: &OwnedFd,
        name: &OsStr,
        size_hint: Option<u64>,
    ) -> io::Result<Vec<u8>> {
        let fd = Self::open_in_dir(
            dirfd,
            name,
            libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0,
        )?;
        read_fd_all(&fd, size_hint)
    }

    /// `readlinkat` relative to `dirfd`; returns the raw target bytes.
    pub fn readlink(&self, rel: &Path) -> io::Result<Vec<u8>> {
        let rel_c = c_path(rel)?;
        let mut buf = vec![0u8; 4096];
        loop {
            let n = unsafe {
                libc::readlinkat(
                    self.raw(),
                    rel_c.as_ptr(),
                    buf.as_mut_ptr() as *mut libc::c_char,
                    buf.len(),
                )
            };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if (n as usize) < buf.len() {
                buf.truncate(n as usize);
                return Ok(buf);
            }
            // Target may be longer than 4096 (rare): grow, then bail out.
            buf.resize(buf.len() * 2, 0);
            if buf.len() > 64 * 1024 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "symlink target too large",
                ));
            }
        }
    }

    /// `mkdirat`.
    pub fn mkdir(&self, rel: &Path, mode: libc::mode_t) -> io::Result<()> {
        let rel_c = c_path(rel)?;
        let rc = unsafe { libc::mkdirat(self.raw(), rel_c.as_ptr(), mode) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `unlinkat`; `dir=true` passes `AT_REMOVEDIR` (rmdir).
    pub fn unlink(&self, rel: &Path, dir: bool) -> io::Result<()> {
        let rel_c = c_path(rel)?;
        let flags = if dir { libc::AT_REMOVEDIR } else { 0 };
        let rc = unsafe { libc::unlinkat(self.raw(), rel_c.as_ptr(), flags) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `renameat2(dirfd, from, dirfd, to, 0)` — same-filesystem rename.
    pub fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.rename_flags(from, to, 0)
    }

    /// `renameat2(dirfd, from, dirfd, to, flags)` — same-filesystem rename
    /// supporting Linux `RENAME_NOREPLACE` and `RENAME_EXCHANGE`.
    pub fn rename_flags(&self, from: &Path, to: &Path, flags: u32) -> io::Result<()> {
        let from_c = c_path(from)?;
        let to_c = c_path(to)?;
        let rc = unsafe {
            libc::renameat2(
                self.raw(),
                from_c.as_ptr(),
                self.raw(),
                to_c.as_ptr(),
                flags,
            )
        };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `linkat` (hard link).
    pub fn link(&self, from: &Path, to: &Path) -> io::Result<()> {
        let from_c = c_path(from)?;
        let to_c = c_path(to)?;
        let rc =
            unsafe { libc::linkat(self.raw(), from_c.as_ptr(), self.raw(), to_c.as_ptr(), 0) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `symlinkat(target, dirfd, linkpath)`.
    pub fn symlink(&self, rel: &Path, target: &Path) -> io::Result<()> {
        let target_c = c_path(target)?;
        let rel_c = c_path(rel)?;
        let rc = unsafe { libc::symlinkat(target_c.as_ptr(), self.raw(), rel_c.as_ptr()) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `fchmodat(dirfd, rel, mode, flags)`.
    pub fn chmod(&self, rel: &Path, mode: libc::mode_t, nofollow: bool) -> io::Result<()> {
        let rel_c = c_path(rel)?;
        let flags = if nofollow {
            libc::AT_SYMLINK_NOFOLLOW
        } else {
            0
        };
        let rc = unsafe { libc::fchmodat(self.raw(), rel_c.as_ptr(), mode, flags) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `fchownat(dirfd, rel, uid, gid, flags)`.
    pub fn chown(
        &self,
        rel: &Path,
        uid: libc::uid_t,
        gid: libc::gid_t,
        nofollow: bool,
    ) -> io::Result<()> {
        let rel_c = c_path(rel)?;
        let flags = if nofollow {
            libc::AT_SYMLINK_NOFOLLOW
        } else {
            0
        };
        let rc = unsafe { libc::fchownat(self.raw(), rel_c.as_ptr(), uid, gid, flags) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `utimensat(dirfd, rel, times, flags)`; unset slots use `UTIME_OMIT`.
    pub fn utimens(
        &self,
        rel: &Path,
        atime: Option<libc::timespec>,
        mtime: Option<libc::timespec>,
        nofollow: bool,
    ) -> io::Result<()> {
        let rel_c = c_path(rel)?;
        let flags = if nofollow {
            libc::AT_SYMLINK_NOFOLLOW
        } else {
            0
        };
        let omit = || libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        };
        let at = atime.unwrap_or_else(omit);
        let mt = mtime.unwrap_or_else(omit);
        let times = [at, mt];
        let rc = unsafe { libc::utimensat(self.raw(), rel_c.as_ptr(), times.as_ptr(), flags) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `mknodat(dirfd, rel, mode, dev)`; `dev` is only meaningful for
    /// character/block devices, which this backend refuses (see `vfs`).
    pub fn mknod(&self, rel: &Path, mode: libc::mode_t, dev: libc::dev_t) -> io::Result<()> {
        let rel_c = c_path(rel)?;
        let rc = unsafe { libc::mknodat(self.raw(), rel_c.as_ptr(), mode, dev) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `faccessat(dirfd, rel, mask, AT_EACCESS)`.
    pub fn access(&self, rel: &Path, mask: libc::c_int) -> io::Result<()> {
        let rel_c = c_path(rel)?;
        let rc = unsafe { libc::faccessat(self.raw(), rel_c.as_ptr(), mask, libc::AT_EACCESS) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    /// `statfs` on the retained dirfd via `libc::fstatfs`.
    pub fn statfs(&self) -> io::Result<libc::statfs> {
        let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::fstatfs(self.raw(), &mut buf) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(buf)
        }
    }

    /// Full directory listing via `getdents64` (manual record parsing; no
    /// dependency on libc struct layouts). Opens with
    /// `O_DIRECTORY|O_NOFOLLOW` so symlinked directories are never followed.
    pub fn listdir(&self, rel: &Path) -> io::Result<Vec<RawDirent>> {
        let fd =
            self.open_file(rel, libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW, 0)?;
        Self::listdir_fd(&fd)
    }

    /// `fstatat(dirfd, c_name, AT_SYMLINK_NOFOLLOW)` with a pre-built `CStr`
    /// (zero heap allocation, single-component lookup).
    pub fn stat_in_dir_cstr(dirfd: &OwnedFd, c_name: &CStr) -> io::Result<libc::stat> {
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::fstatat(
                dirfd.as_raw_fd(),
                c_name.as_ptr(),
                &mut st,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(st)
        }
    }

    /// `openat(dirfd, c_name, flags, mode)` with a pre-built `CStr`
    /// (zero heap allocation, single-component lookup).
    pub fn open_in_dir_cstr(
        dirfd: &OwnedFd,
        c_name: &CStr,
        flags: libc::c_int,
        mode: libc::mode_t,
    ) -> io::Result<OwnedFd> {
        let fd = unsafe { libc::openat(dirfd.as_raw_fd(), c_name.as_ptr(), flags, mode) };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        }
    }

    /// `fstatat(dirfd, name, AT_SYMLINK_NOFOLLOW)` relative to an already-open
    /// directory descriptor (avoids full path traversal from repo root and
    /// stack-allocates the NUL-terminated name for typical filenames).
    pub fn stat_in_dir(dirfd: &OwnedFd, name: &OsStr) -> io::Result<libc::stat> {
        with_c_name(name, |c_name| Self::stat_in_dir_cstr(dirfd, c_name))
    }

    /// `openat(dirfd, name, flags, mode)` relative to an already-open
    /// directory descriptor (single-component lookup, stack-allocated CStr).
    pub fn open_in_dir(
        dirfd: &OwnedFd,
        name: &OsStr,
        flags: libc::c_int,
        mode: libc::mode_t,
    ) -> io::Result<OwnedFd> {
        with_c_name(name, |c_name| Self::open_in_dir_cstr(dirfd, c_name, flags, mode))
    }

    /// Read a single `getdents64` chunk from an already-open directory fd into
    /// `buf`. Returns an empty `Vec` at EOF. Used for incremental directory
    /// streaming so early-exit readers (`git status`) do O(batch) work.
    pub fn read_dirents_chunk(fd: &OwnedFd, buf: &mut [u8]) -> io::Result<Vec<RawDirent>> {
        loop {
            let n = unsafe {
                libc::syscall(
                    libc::SYS_getdents64,
                    fd.as_raw_fd(),
                    buf.as_mut_ptr() as *mut libc::c_char,
                    buf.len(),
                )
            };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if n == 0 {
                return Ok(Vec::new());
            }
            return Ok(parse_dirents(&buf[..n as usize]));
        }
    }

    /// Full directory listing from an already-open directory descriptor via
    /// `getdents64`.
    pub fn listdir_fd(fd: &OwnedFd) -> io::Result<Vec<RawDirent>> {
        let mut out = Vec::new();
        let mut buf = vec![0u8; 32 * 1024];
        loop {
            let n = unsafe {
                libc::syscall(
                    libc::SYS_getdents64,
                    fd.as_raw_fd(),
                    buf.as_mut_ptr() as *mut libc::c_char,
                    buf.len(),
                )
            };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if n == 0 {
                break;
            }
            out.extend(parse_dirents(&buf[..n as usize]));
        }
        Ok(out)
    }

    /// Path of the retained dirfd as a `/proc/self/fd/<n>` magic link.
    /// Used for xattr operations, for which no dirfd-relative syscall
    /// variant exists. Resolves to the real (shadowed) directory.
    pub fn proc_fd_path(&self, rel: &Path) -> PathBuf {
        Path::new("/proc/self/fd")
            .join(self.dirfd.as_raw_fd().to_string())
            .join(rel)
    }
}

/// Build a NUL-terminated path for a syscall. Rejects escaping paths
/// (leading `/`, `..` or `.` components) — kernel-supplied relative paths
/// are contained by construction; this is defence in depth.
fn c_path(rel: &Path) -> io::Result<CString> {
    let bytes = rel.as_os_str().as_bytes();
    if bytes.first() == Some(&b'/') {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    for comp in rel.components() {
        match comp {
            std::path::Component::ParentDir | std::path::Component::CurDir => {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
            _ => {}
        }
    }
    if bytes.is_empty() {
        // Empty relative path means the dirfd itself.
        return Ok(CString::new(".")?);
    }
    CString::new(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "interior NUL in path"))
}

/// Invoke `f` with a NUL-terminated single-component name without heap
/// allocation for filenames shorter than 256 bytes.
fn with_c_name<R>(name: &OsStr, f: impl FnOnce(&CStr) -> io::Result<R>) -> io::Result<R> {
    let bytes = name.as_bytes();
    if bytes.contains(&0) {
        return Err(io::Error::from_raw_os_error(libc::EINVAL));
    }
    if bytes.len() < 256 {
        let mut stack = [0u8; 256];
        stack[..bytes.len()].copy_from_slice(bytes);
        stack[bytes.len()] = 0;
        // Safety: checked no interior NUL and NUL-terminated at bytes.len().
        let c_str = unsafe { CStr::from_bytes_with_nul_unchecked(&stack[..=bytes.len()]) };
        f(c_str)
    } else {
        let c_string =
            CString::new(bytes).map_err(|_| io::Error::from_raw_os_error(libc::EINVAL))?;
        f(&c_string)
    }
}

/// Read an entire open regular file fd without wasting oversized heap buffers
/// on typical small source files.
fn read_fd_all(fd: &OwnedFd, size_hint: Option<u64>) -> io::Result<Vec<u8>> {
    let hint = match size_hint {
        Some(s) => s as usize,
        None => {
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } == 0 && st.st_size > 0 {
                st.st_size as usize
            } else {
                0
            }
        }
    };
    let mut out = Vec::with_capacity(hint.min(4 * 1024 * 1024).saturating_add(1));
    let mut stack_buf = [0u8; 8192];
    let mut heap_buf: Option<Vec<u8>> = None;
    loop {
        let buf: &mut [u8] = if out.len() >= 16 * 1024 {
            heap_buf
                .get_or_insert_with(|| vec![0u8; 64 * 1024])
                .as_mut_slice()
        } else {
            &mut stack_buf
        };
        let n = unsafe {
            libc::read(
                fd.as_raw_fd(),
                buf.as_mut_ptr() as *mut libc::c_void,
                buf.len(),
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n as usize]);
    }
    Ok(out)
}

/// Parse `linux_dirent64` records out of a `getdents64` buffer.
/// Layout: d_ino (8) | d_off (8) | d_reclen (2) | d_type (1) | d_name (...).
fn parse_dirents(buf: &[u8]) -> Vec<RawDirent> {
    let mut out = Vec::new();
    let mut off = 0usize;
    while off + 19 <= buf.len() {
        let ino = u64::from_ne_bytes(buf[off..off + 8].try_into().unwrap());
        let d_off = i64::from_ne_bytes(buf[off + 8..off + 16].try_into().unwrap());
        let reclen = u16::from_ne_bytes(buf[off + 16..off + 18].try_into().unwrap()) as usize;
        if reclen < 19 || off + reclen > buf.len() {
            break;
        }
        let d_type = buf[off + 18];
        let name_area = &buf[off + 19..off + reclen];
        let end = name_area
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(name_area.len());
        let name = OsString::from_vec(name_area[..end].to_vec());
        out.push(RawDirent {
            ino,
            off: d_off,
            d_type,
            name,
        });
        off += reclen;
    }
    out
}

/// Hard-ignored subtrees: never captured, passed through safely (§4.3).
pub fn is_hard_ignored(name: &OsStr) -> bool {
    let b = name.as_bytes();
    b == b".git" || b == b".sheaf"
}

/// Convert raw symlink target bytes back to a `Path`.
pub fn os_string_to_path_target(target: Vec<u8>) -> PathBuf {
    PathBuf::from(OsString::from_vec(target))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statfs_and_listdir_work_on_backing_dirfd() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("hello.txt"), b"world").unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();

        let backing = Backing::open(dir.path()).unwrap();
        let st = backing.statfs().unwrap();
        assert!(st.f_bsize > 0, "f_bsize must be positive");
        assert!(st.f_namelen > 0, "f_namelen must be positive");

        let entries = backing.listdir(Path::new("")).unwrap();
        let names: Vec<String> = entries
            .iter()
            .map(|e| e.name.to_string_lossy().into_owned())
            .collect();
        assert!(names.iter().any(|n| n == "hello.txt"));
        assert!(names.iter().any(|n| n == "sub"));
    }
}