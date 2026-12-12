//! The FUSE filesystem surface for the Tier F backend.
//!
//! `FuseVfs` carries the whole ordinary filesystem surface (lookup,
//! getattr, readdir, read, write, create, open, release, fsync, flush,
//! setattr, mkdir, rmdir, unlink, rename, symlink, readlink, link, …) —
//! no silent no-ops; unimplemented operations answer with explicit errors.
//! Every backing operation runs relative to the dirfd retained before the
//! mount; exact kernel errnos are propagated.
//!
//! The logic layer is fuser-type-free so save-cycle tests can drive it
//! directly; the `fuser::Filesystem` impl at the bottom is a thin reply
//! adapter.

use std::ffi::{CString, OsStr, OsString};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fuser::{
    Filesystem, Notifier, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, ReplyXattr,
    Request, TimeOrNow,
};
use tracing::{debug, warn};

use crate::{CaptureEvent, CaptureMeta, CaptureOptions, CaptureSink, Provenance};
use super::CommittedProjection;

use super::handles::HandleRec;
use super::inodes::{
    CreateOut, DirEntryOut, DirSnapshot, FuseAttr, NodeKind, Observed, OpenDirOut, OpenOut,
    SetattrRequest, StatfsOut, TimespecRequest, XattrOut, hash_image,
};
use super::provenance::Attribution;
use super::save::{CaptureBoundary, FuseState, PendingObs};
use super::reconcile::state_lock;

/// Kernel entry/attr cache TTL. Stale windows are bounded by this and by
/// explicit invalidation (§4.2: kernel caching with explicit invalidation,
/// never the writeback cache).
const ENTRY_TTL: Duration = Duration::from_secs(1);

fn errno_of(e: &io::Error) -> libc::c_int {
    e.raw_os_error().unwrap_or(libc::EIO)
}

fn err(errno: libc::c_int) -> io::Error {
    io::Error::from_raw_os_error(errno)
}

fn meta_of(attribution: &Attribution, provenance: Provenance) -> CaptureMeta {
    CaptureMeta {
        actor: attribution.actor.clone(),
        session: attribution.session.clone(),
        read_base: None,
        op_group: None,
        provenance,
    }
}

/// The Tier F filesystem. Cloning shares the mount state.
pub struct FuseVfs {
    pub state: Arc<Mutex<FuseState>>,
}

impl FuseVfs {
    /// Build the backend state: opens the backing dirfd (before any mount)
    /// and records the root inode.
    pub fn new(
        root: &Path,
        options: CaptureOptions,
        sink: Box<dyn CaptureSink>,
    ) -> io::Result<Self> {
        Ok(Self {
            state: Arc::new(Mutex::new(FuseState::new(root, options, sink)?)),
        })
    }

    // ------------------------------------------------------------------
    // Metadata surface
    // ------------------------------------------------------------------

    pub fn lookup(&self, parent: u64, name: &OsStr) -> io::Result<(u64, FuseAttr)> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        let stat = st.backing.stat(&path, true)?;
        let key = (stat.st_dev as u64, stat.st_ino);
        let kind = NodeKind::from_mode(stat.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, stat.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.nlookup = rec.nlookup.saturating_add(1);
            rec.observed = Some(Observed::from_stat(&stat));
            rec.mode = stat.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path);
            }
        }
        Ok((nodeid, FuseAttr::from_stat(nodeid, &stat)))
    }

    pub fn getattr(&self, ino: u64, fh: Option<u64>) -> io::Result<FuseAttr> {
        let st = state_lock(&self.state);
        if let Some(fh) = fh {
            let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
            let mut s: libc::stat = unsafe { std::mem::zeroed() };
            let rc = unsafe { libc::fstat(h.fd.as_raw_fd(), &mut s) };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
            return Ok(FuseAttr::from_stat(ino, &s));
        }
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        if let Some(path) = &rec.primary_path {
            let s = st.backing.stat(path, true)?;
            return Ok(FuseAttr::from_stat(ino, &s));
        }
        // Pathless but possibly alive via handles (unlinked-open inode).
        if let Some(h) = st.handles.any_on(ino) {
            let mut s: libc::stat = unsafe { std::mem::zeroed() };
            let rc = unsafe { libc::fstat(h.fd.as_raw_fd(), &mut s) };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
            return Ok(FuseAttr::from_stat(ino, &s));
        }
        Err(err(libc::ENOENT))
    }

    pub fn setattr(&self, ino: u64, req: &SetattrRequest, pid: u32) -> io::Result<FuseAttr> {
        let mut prepared = false;
        let mut st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let kind = rec.kind;
        let path = rec.primary_path.clone();
        let old_mode = rec.mode;

        // Symlink containment: Linux has no lchmod; mode/ownership/size
        // changes on a symlink inode would traverse the link, which may
        // escape the backing tree. Refuse explicitly. Times are applied to
        // the link itself (AT_SYMLINK_NOFOLLOW).
        if kind == NodeKind::Symlink
            && (req.mode.is_some() || req.uid.is_some() || req.gid.is_some() || req.size.is_some())
        {
            return Err(err(libc::EPERM));
        }

        if let Some(mode) = req.mode {
            // Preserve file-type bits; apply permission bits.
            let full = (old_mode & libc::S_IFMT as u32) | (mode & !(libc::S_IFMT as u32));
            match req.fh {
                Some(fh) => {
                    let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                    let rc = unsafe { libc::fchmod(h.fd.as_raw_fd(), full) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    st.backing.chmod(p, full, false)?;
                }
            }
            st.mark_mode(ino, full);
        }

        if let Some(size) = req.size {
            match req.fh {
                Some(fh) => {
                    let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                    let rc = unsafe { libc::ftruncate(h.fd.as_raw_fd(), size as libc::off_t) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    let fd = st
                        .backing
                        .open_file(p, libc::O_WRONLY | libc::O_CLOEXEC, 0)?;
                    let rc = unsafe { libc::ftruncate(fd.as_raw_fd(), size as libc::off_t) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
            }
            st.mark_truncate(ino, req.fh);
        }

        if req.atime.is_some() || req.mtime.is_some() {
            let atime = req.atime.map(|t| t.to_libc());
            let mtime = req.mtime.map(|t| t.to_libc());
            match req.fh {
                Some(fh) => {
                    let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                    let times = [
                        atime.unwrap_or(libc::timespec {
                            tv_sec: 0,
                            tv_nsec: libc::UTIME_OMIT,
                        }),
                        mtime.unwrap_or(libc::timespec {
                            tv_sec: 0,
                            tv_nsec: libc::UTIME_OMIT,
                        }),
                    ];
                    let rc = unsafe { libc::futimens(h.fd.as_raw_fd(), times.as_ptr()) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    st.backing.utimens(p, atime, mtime, kind == NodeKind::Symlink)?;
                }
            }
        }

        if req.uid.is_some() || req.gid.is_some() {
            let uid = req.uid.unwrap_or(u32::MAX);
            let gid = req.gid.unwrap_or(u32::MAX);
            match req.fh {
                Some(fh) => {
                    let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                    let rc =
                        unsafe { libc::fchown(h.fd.as_raw_fd(), uid as libc::uid_t, gid as libc::gid_t) };
                    if rc < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                None => {
                    let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                    st.backing.chown(p, uid as libc::uid_t, gid as libc::gid_t, kind == NodeKind::Symlink)?;
                }
            }
        }

        // Final content mutations (mode/truncate) with no open write-capable
        // handle are final (not intermediate): capture now. With one open,
        // capture defers to its release/fsync/deadline (§4.4: no
        // intermediate states). Mode is part of the projection, so exec-bit
        // changes are captured.
        if req.mode.is_some() || req.size.is_some() {
            let no_writers = st
                .rec_of(ino)
                .map(|r| r.writable_handles == 0)
                .unwrap_or(false);
            // §4.7: daemon-originated mode/truncate changes are known to
            // the planner; re-capturing them would re-emit daemon
            // materialisation through the sink.
            if no_writers && !st.is_daemon_task(pid) {
                match st.capture_inode(ino, None, CaptureBoundary::Fsync, false) {
                    Ok(()) => prepared = true,
                    Err(e) => warn!(nodeid = ino, errno = e.raw_os_error(), "setattr capture prepare failed"),
                }
            }
        }

        // ctime is kernel-managed on Linux; there is no syscall to set it.
        // (fuser exposes the slot; ABI 7.31 never populates it.)

        // Re-stat for the reply.
        let s = match req.fh {
            Some(fh) => {
                let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                let mut s: libc::stat = unsafe { std::mem::zeroed() };
                let rc = unsafe { libc::fstat(h.fd.as_raw_fd(), &mut s) };
                if rc < 0 {
                    return Err(io::Error::last_os_error());
                }
                s
            }
            None => {
                let p = path.as_ref().ok_or_else(|| err(libc::ENOENT))?;
                st.backing.stat(p, true)?
            }
        };
        let deliver = prepared && !st.is_daemon_task(pid);
        drop(st);
        if deliver {
            // The delivery loop commits the queued truncate capture; this
            // handler never waits on the store (see `DeliveryWake`).
            self.request_delivery();
        }
        Ok(FuseAttr::from_stat(ino, &s))
    }

    pub fn readlink(&self, ino: u64) -> io::Result<Vec<u8>> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        if rec.kind != NodeKind::Symlink {
            return Err(err(libc::EINVAL));
        }
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        st.backing.readlink(&path)
    }

    // ------------------------------------------------------------------
    // Directory surface
    // ------------------------------------------------------------------

    pub fn opendir(&self, ino: u64) -> io::Result<OpenDirOut> {
        let mut st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        if rec.kind != NodeKind::Directory {
            return Err(err(libc::ENOTDIR));
        }
        let path = st.path_of(ino)?;
        let dir_stat = st.backing.stat(&path, false)?;
        let dev = dir_stat.st_dev as u64;

        let mut entries: Vec<(OsString, u64, NodeKind)> = Vec::new();
        // "." and ".." first (convention; the kernel does not synthesise
        // them for FUSE readdir replies).
        entries.push((OsString::from("."), ino, NodeKind::Directory));
        let parent_ino = if ino == st.root_nodeid {
            ino
        } else {
            let parent_path = path
                .parent()
                .map(|p| p.to_path_buf())
                .unwrap_or_default();
            match st.backing.stat(&parent_path, true) {
                Ok(s) => {
                    let key = (s.st_dev as u64, s.st_ino);
                    st.alloc_nodeid(key, NodeKind::from_mode(s.st_mode), s.st_mode)
                }
                Err(_) => ino,
            }
        };
        entries.push((OsString::from(".."), parent_ino, NodeKind::Directory));

        let raw = st.backing.listdir(&path)?;
        for e in raw {
            if e.name == "." || e.name == ".." {
                continue;
            }
            let key = (dev, e.ino);
            let kind = node_kind_from_d_type(e.d_type);
            let nodeid = st.alloc_nodeid(key, kind, 0);
            if let Some(rec) = st.inodes.get_mut(&nodeid) {
                if rec.primary_path.is_none() && !rec.unlinked {
                    rec.primary_path = Some(FuseState::join_name(&path, &e.name));
                }
            }
            entries.push((e.name, nodeid, kind));
        }

        let fh = st.alloc_dir_fh();
        st.dir_snaps.insert(
            fh,
            DirSnapshot {
                nodeid: ino,
                entries,
            },
        );
        Ok(OpenDirOut { fh })
    }

    pub fn readdir(&self, fh: u64, offset: i64) -> io::Result<Vec<DirEntryOut>> {
        let st = state_lock(&self.state);
        let snap = st.dir_snaps.get(&fh).ok_or_else(|| err(libc::EINVAL))?;
        let start = offset.max(0) as usize;
        let mut out = Vec::new();
        for (idx, (name, ino, kind)) in snap.entries.iter().enumerate().skip(start) {
            out.push(DirEntryOut {
                ino: *ino,
                offset: (idx + 1) as i64,
                kind: *kind,
                name: name.clone(),
            });
        }
        Ok(out)
    }

    pub fn readdirplus(&self, fh: u64, offset: i64) -> io::Result<Vec<(DirEntryOut, FuseAttr)>> {
        let entries = self.readdir(fh, offset)?;
        let mut out = Vec::with_capacity(entries.len());
        for e in entries {
            // readdirplus is not advertised in init; if the kernel ever
            // negotiates it, attrs are fetched per entry (correct, slower).
            let attr = self.getattr(e.ino, None)?;
            out.push((e, attr));
        }
        Ok(out)
    }

    pub fn releasedir(&self, _ino: u64, fh: u64) -> io::Result<()> {
        let mut st = state_lock(&self.state);
        st.dir_snaps.remove(&fh);
        Ok(())
    }

    pub fn fsyncdir(&self, ino: u64, datasync: bool) -> io::Result<()> {
        let st = state_lock(&self.state);
        let path = st.path_of(ino)?;
        let fd = st
            .backing
            .open_file(&path, libc::O_DIRECTORY | libc::O_CLOEXEC, 0)?;
        let rc = if datasync {
            unsafe { libc::fdatasync(fd.as_raw_fd()) }
        } else {
            unsafe { libc::fsync(fd.as_raw_fd()) }
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn statfs(&self) -> io::Result<StatfsOut> {
        let st = state_lock(&self.state);
        let s = st.backing.statfs()?;
        Ok(StatfsOut {
            blocks: s.f_blocks,
            bfree: s.f_bfree,
            bavail: s.f_bavail,
            files: s.f_files,
            ffree: s.f_ffree,
            bsize: s.f_bsize as u32,
            namelen: s.f_namelen as u32,
            frsize: s.f_frsize as u32,
        })
    }

    pub fn access(&self, ino: u64, mask: libc::c_int) -> io::Result<()> {
        let st = state_lock(&self.state);
        let path = st.path_of(ino)?;
        st.backing.access(&path, mask)
    }

    // ------------------------------------------------------------------
    // File surface
    // ------------------------------------------------------------------

    pub fn create(
        &self,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        pid: u32,
    ) -> io::Result<CreateOut> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        let existed = st.backing.stat(&path, true).is_ok();
        // The kernel delivers the full flags (including O_CREAT/O_EXCL/
        // O_TRUNC) to create; honour them on the backing open.
        let oflags = flags & !libc::O_NOCTTY;
        let fd = st
            .backing
            .open_file(&path, oflags, (mode & !umask) as libc::mode_t)?;
        if flags & libc::O_TRUNC != 0 {
            let rc = unsafe { libc::ftruncate(fd.as_raw_fd(), 0) };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        let mut s: libc::stat = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        {
            let rec = st.inodes.get_mut(&nodeid).unwrap();
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if !existed {
                rec.primary_path = Some(path.clone());
                rec.new_since_mount = true;
                rec.unlinked = false;
            } else if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path.clone());
            }
        }
        if existed && flags & libc::O_TRUNC != 0 {
            // In-place truncate: dirty now, captured at the last writable
            // release (never the intermediate empty state).
            st.mark_truncate(nodeid, None);
        }
        let writable = (flags & libc::O_ACCMODE) != libc::O_RDONLY;
        let attribution = st.attribute(pid);
        let fh = st.handles.insert(HandleRec {
            fh: 0,
            nodeid,
            fd: Arc::new(fd),
            flags,
            writable,
            read_seen: false,
            wrote: false,
            external_change: false,
            opened_at: Instant::now(),
            attribution,
            is_dir: false,
            served_projection: None,
            served_checked: false,
        });
        if writable {
            if let Some(rec) = st.inodes.get_mut(&nodeid) {
                rec.writable_handles += 1;
            }
        }
        Ok(CreateOut {
            nodeid,
            fh,
            attr: FuseAttr::from_stat(nodeid, &s),
        })
    }

    pub fn open(&self, ino: u64, flags: i32, pid: u32) -> io::Result<OpenOut> {
        let mut st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec
            .primary_path
            .clone()
            .ok_or_else(|| err(libc::ENOENT))?;
        // The kernel strips O_CREAT/O_EXCL/O_TRUNC from open flags; mask
        // defensively anyway.
        let oflags = flags & !(libc::O_CREAT | libc::O_EXCL | libc::O_TRUNC | libc::O_NOCTTY);
        let fd = st.backing.open_file(&path, oflags, 0)?;
        let mut s: libc::stat = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = if key == rec.key {
            ino
        } else {
            // TOCTOU: the path was replaced under the cached nodeid (bypass
            // rename/create race). Serve the operation on the inode actually
            // opened and detach the stale record's path claim.
            if let Some(r) = st.inodes.get_mut(&ino) {
                r.primary_path = None;
            }
            st.alloc_nodeid(key, kind, s.st_mode)
        };
        let writable = (flags & libc::O_ACCMODE) != libc::O_RDONLY;
        let attribution = st.attribute(pid);
        let fh = st.handles.insert(HandleRec {
            fh: 0,
            nodeid,
            fd: Arc::new(fd),
            flags,
            writable,
            read_seen: false,
            wrote: false,
            external_change: false,
            opened_at: Instant::now(),
            attribution,
            is_dir: kind == NodeKind::Directory,
            served_projection: None,
            served_checked: false,
        });
        if writable && !st.rec_of(nodeid).map(|r| r.kind == NodeKind::Directory).unwrap_or(false)
        {
            if let Some(r) = st.inodes.get_mut(&nodeid) {
                r.writable_handles += 1;
            }
        }
        Ok(OpenOut { fh, nodeid })
    }

    pub fn read(&self, fh: u64, offset: i64, size: u32) -> io::Result<Vec<u8>> {
        // Phase 1 (state lock): resolve the handle, retain fd ownership
        // across the unlocked IO below (a concurrent release must not
        // close/recycle the descriptor before pread), and check whether a
        // committed fingerprint exists for the inode's path (cheap; no IO).
        let (fd, relevant, cap) = {
            let st = state_lock(&self.state);
            let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
            let relevant = match st.rec_of(h.nodeid).and_then(|r| r.primary_path.clone()) {
                Some(p) => st.has_committed_projection(&p),
                None => false,
            };
            (h.fd.clone(), relevant, st.options.max_text_bytes)
        };
        if offset < 0 {
            return Err(err(libc::EINVAL));
        }
        // Phase 2 (no lock): file size; one bounded full image for tracked
        // Text-size reads — the ONLY allocation. The served range comes
        // from the same buffer (move when the exact range; copy_within +
        // truncate for subsets), never a second full copy, and the served
        // snapshot IS the §4.6 proof: no verification read after serving.
        let mut s: libc::stat = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::fstat(fd.as_raw_fd(), &mut s) };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        let file_size = s.st_size.max(0) as u64;
        if relevant && size > 0 && file_size <= cap {
            let mut buf = vec![0u8; file_size as usize];
            let n = loop {
                let rc = unsafe {
                    libc::pread64(
                        fd.as_raw_fd(),
                        buf.as_mut_ptr() as *mut libc::c_void,
                        file_size as libc::size_t,
                        0,
                    )
                };
                if rc >= 0 {
                    break rc as usize;
                }
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            };
            buf.truncate(n);
            // The served snapshot's hash is computed OUTSIDE the state
            // mutex (this module's promise): the bytes actually returned
            // are the proof; phase 3 only compares.
            let served_hash = hash_image(&buf);
            let served_executable = s.st_mode & 0o111 != 0;
            // Phase 3 (state lock): read_seen + bind-or-validate the
            // served snapshot against the committed fingerprint —
            // comparison only, no sink callback, no second read.
            {
                let mut st = state_lock(&self.state);
                if let Some(h) = st.handles.get_mut(fh) {
                    h.read_seen = true;
                }
                st.bind_or_validate_read(fh, served_hash, buf.len() as u64, served_executable);
            }
            // Serve the requested range from the same buffer (POSIX
            // bytes/range/EOF semantics preserved).
            if offset as u64 >= buf.len() as u64 {
                return Ok(Vec::new());
            }
            let end = (offset as u64 + size as u64).min(buf.len() as u64);
            if offset == 0 && end == buf.len() as u64 {
                return Ok(buf); // exact range: move the whole buffer
            }
            buf.copy_within(offset as usize..end as usize, 0);
            buf.truncate(end as usize - offset as usize);
            Ok(buf)
        } else {
            // Direct range path: large/non-text reads, zero-size reads, or
            // paths without a committed fingerprint — no binding attempt,
            // no full-file copy; provenance stays Hint/Unknown.
            let mut buf = vec![0u8; size as usize];
            let n = loop {
                let rc = unsafe {
                    libc::pread64(
                        fd.as_raw_fd(),
                        buf.as_mut_ptr() as *mut libc::c_void,
                        size as libc::size_t,
                        offset,
                    )
                };
                if rc >= 0 {
                    break rc as usize;
                }
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            };
            buf.truncate(n);
            let mut st = state_lock(&self.state);
            if let Some(h) = st.handles.get_mut(fh) {
                h.read_seen = true;
            }
            Ok(buf)
        }
    }

    pub fn write(
        &self,
        fh: u64,
        offset: i64,
        data: &[u8],
        write_flags: u32,
        pid: u32,
    ) -> io::Result<u32> {
        let mut st = state_lock(&self.state);
        let (fd_raw, nodeid, handle_attribution) = {
            let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
            (
                h.fd.as_raw_fd(),
                h.nodeid,
                h.attribution.clone(),
            )
        };
        // Write-through: bytes land on the backing file before the reply
        // (§4.4). write(2) partial-write semantics: return the count written.
        let mut total = 0usize;
        let mut off = offset;
        while total < data.len() {
            let rc = unsafe {
                libc::pwrite64(
                    fd_raw,
                    data[total..].as_ptr() as *const libc::c_void,
                    data.len() - total,
                    off,
                )
            };
            if rc < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if total > 0 {
                    break;
                }
                return Err(e);
            }
            if rc == 0 {
                break;
            }
            total += rc as usize;
            off += rc as i64;
        }
        if let Some(h) = st.handles.get_mut(fh) {
            h.wrote = true;
        }
        let writeback = write_flags & fuser::consts::FUSE_WRITE_CACHE != 0;
        let daemon = !writeback && st.is_daemon_task(pid);
        let attribution = if daemon {
            // Daemon materialization write through the visible path (§4.7):
            // the planner already knows; no user attribution, no capture.
            Attribution::default()
        } else if writeback {
            // FUSE_WRITE_CACHE writes may carry a misleading pid; trust the
            // handle's recorded attribution.
            handle_attribution
        } else {
            st.attribute(pid)
        };
        st.mark_write(nodeid, attribution, daemon, Some(fh));
        if daemon {
            // §4.7: invalidate so editors/LSPs observe the materialization.
            st.invalidate_write(nodeid);
        }
        Ok(total as u32)
    }

    pub fn fsync(&self, fh: u64, datasync: bool, pid: u32) -> io::Result<()> {
        let (prepared, deliver) = {
            let mut st = state_lock(&self.state);
            let (fd_raw, nodeid, snap) = {
                let h = st.handles.get(fh).ok_or_else(|| err(libc::EINVAL))?;
                (h.fd.as_raw_fd(), h.nodeid, h.snapshot())
            };
            let rc = if datasync {
                unsafe { libc::fdatasync(fd_raw) }
            } else {
                unsafe { libc::fsync(fd_raw) }
            };
            if rc < 0 {
                return Err(io::Error::last_os_error());
            }
            // §4.4: fsync is a capture point. Prepare the exact image; the
            // delivery loop commits it (handlers never wait on the store,
            // see `DeliveryWake`). A failed delivery stays re-triable.
            st.capture_inode(nodeid, Some(snap), CaptureBoundary::Fsync, false)?;
            (true, !st.is_daemon_task(pid))
        };
        if prepared && deliver {
            self.request_delivery();
        }
        Ok(())
    }

    /// FLUSH fires on every close() of every fd; it is deliberately *not*
    /// a capture boundary (§4.4). Write-through means bytes already reached
    /// the backing file at write() time, so flush has nothing to do.
    pub fn flush(&self, _fh: u64) -> io::Result<()> {
        Ok(())
    }

    pub fn release(&self, fh: u64, pid: u32) -> io::Result<()> {
        let (prepared, deliver) = {
            let mut st = state_lock(&self.state);
            let h = st.handles.remove(fh).ok_or_else(|| err(libc::EIO))?;
            if !(h.writable && !h.is_dir) {
                (false, false)
            } else {
                let nodeid = h.nodeid;
                let snap = h.snapshot();
                if let Some(rec) = st.inodes.get_mut(&nodeid) {
                    rec.writable_handles = rec.writable_handles.saturating_sub(1);
                }
                let last = st
                    .rec_of(nodeid)
                    .map(|r| r.writable_handles == 0)
                    .unwrap_or(true);
                if last {
                    // §4.4: release of the last write-capable handle is a
                    // capture point: prepare the exact image now; the
                    // delivery loop commits it. Daemon materialisation
                    // releases never request delivery.
                    st.capture_inode(nodeid, Some(snap), CaptureBoundary::LastRelease, false)?;
                    (true, !st.is_daemon_task(pid))
                } else {
                    (false, false)
                }
            }
        };
        if prepared && deliver {
            self.request_delivery();
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Mutation surface
    // ------------------------------------------------------------------

    pub fn mkdir(
        &self,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        pid: u32,
    ) -> io::Result<(u64, FuseAttr)> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        st.backing.mkdir(&path, (mode & !umask) as libc::mode_t)?;
        let s = st.backing.stat(&path, true)?;
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path.clone());
            }
        }
        let attribution = st.attribute(pid);
        let event = CaptureEvent::Mkdir {
            path: path.clone(),
            mode: s.st_mode,
            meta: meta_of(&attribution, Provenance::Unknown),
        };
        if let Err(e) = st.emit_structural(&event) {
            warn!(errno = e.raw_os_error(), "mkdir capture failed; retained for retry");
        }
        let deliver = !st.is_daemon_task(pid);
        drop(st);
        if deliver {
            self.request_delivery();
        }
        Ok((nodeid, FuseAttr::from_stat(nodeid, &s)))
    }

    pub fn unlink(
        &self,
        parent: u64,
        name: &OsStr,
        is_dir: bool,
        pid: u32,
    ) -> io::Result<()> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        // Pre-stat for exact errno + record lookup.
        let s = st.backing.stat(&path, true)?;
        st.backing.unlink(&path, is_dir)?;
        let key = (s.st_dev as u64, s.st_ino);
        if let Some(&nodeid) = st.by_key.get(&key) {
            let is_primary = st
                .rec_of(nodeid)
                .map(|r| r.primary_path.as_deref() == Some(path.as_path()))
                .unwrap_or(false);
            if is_primary {
                let attribution = st.attribute(pid);
                let event = CaptureEvent::Remove {
                    path: path.clone(),
                    meta: meta_of(&attribution, Provenance::Unknown),
                };
                if let Err(e) = st.emit_structural(&event) {
                    warn!(errno = e.raw_os_error(), "unlink capture failed; retained for retry");
                }
                if let Some(rec) = st.inodes.get_mut(&nodeid) {
                    rec.primary_path = None;
                    rec.unlinked = true;
                    rec.dirty = false;
                }
                st.pending.remove(&nodeid);
                // The inode may stay alive through open handles (pathless);
                // the record persists for them.
            } else if let Some(rec) = st.inodes.get_mut(&nodeid) {
                // Hard-link extra name: the inode stays reachable elsewhere.
                rec.extra_paths.retain(|p| *p != path);
            }
        }
        let deliver = !st.is_daemon_task(pid);
        drop(st);
        if deliver {
            self.request_delivery();
        }
        Ok(())
    }

    pub fn symlink(
        &self,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        pid: u32,
    ) -> io::Result<(u64, FuseAttr)> {
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, link_name);
        st.backing.symlink(&path, target)?;
        let s = st.backing.stat(&path, true)?;
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path.clone());
            }
            rec.new_since_mount = true;
        }
        // First observation via the settle pipeline (rename correlation can
        // consume it before it ever reaches the sink).
        let due = Instant::now() + Duration::from_millis(st.options.settle_ms);
        st.pending.insert(nodeid, PendingObs { due, drift: false });
        let attribution = st.attribute(pid);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.last_writer = Some(attribution);
        }
        Ok((nodeid, FuseAttr::from_stat(nodeid, &s)))
    }

    pub fn link(&self, ino: u64, newparent: u64, newname: &OsStr, pid: u32) -> io::Result<(u64, FuseAttr)> {
        let (s_out, prepared) = {
            let mut st = state_lock(&self.state);
            let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
            // linkat needs a path for the source inode; pathless inodes
            // cannot be referenced (honest error, no fallback).
            let src_path = rec
                .primary_path
                .clone()
                .ok_or_else(|| err(libc::EPERM))?;
            let dst_parent = st.path_of(newparent)?;
            let dst_path = FuseState::join_name(&dst_parent, newname);
            st.backing.link(&src_path, &dst_path)?;
            let s = st.backing.stat(&dst_path, true)?;
            if let Some(r) = st.inodes.get_mut(&ino) {
                if r.primary_path.is_none() {
                    r.primary_path = Some(dst_path.clone());
                } else if !r.extra_paths.iter().any(|p| *p == dst_path) {
                    r.extra_paths.push(dst_path.clone());
                }
            }
            // Observe the new name as a normal path: never silently
            // baseline a tracked hardlink name. The frozen surface has no
            // Link event, so the observation is the full image at the new
            // name — classification (volatile ring / litter grace /
            // hard-ignore) applies exactly as for any tracked path.
            let mut prepared = false;
            let kind = NodeKind::from_mode(s.st_mode);
            if kind.is_content() {
                if let Ok(bytes) = st.read_image(ino) {
                    let attribution = st.attribute(pid);
                    let (prov, base) = st.episode_provenance(&attribution, &dst_path);
                    let new_proj = super::inodes::Projection {
                        hash: hash_image(&bytes),
                        size: bytes.len() as u64,
                        mode: s.st_mode,
                        kind,
                    };
                    st.queue_upsert(
                        ino,
                        dst_path.clone(),
                        bytes,
                        kind == NodeKind::Symlink,
                        s.st_mode,
                        CaptureMeta {
                            actor: attribution.actor,
                            session: attribution.session,
                            read_base: base,
                            op_group: None,
                            provenance: prov,
                        },
                        new_proj,
                    );
                    prepared = true;
                }
            }
            (s, prepared && !st.is_daemon_task(pid))
        };
        if prepared {
            self.request_delivery();
        }
        Ok((ino, FuseAttr::from_stat(ino, &s_out)))
    }

    pub fn mknod(
        &self,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        _pid: u32,
    ) -> io::Result<(u64, FuseAttr)> {
        let file_type = mode & libc::S_IFMT as u32;
        // FIFOs and regular files only. Character/block devices need
        // CAP_MKNOD on the backing fs and are refused explicitly rather
        // than faked (rdev encoding is also lossy through the u32 FUSE
        // field).
        if file_type != libc::S_IFIFO as u32 && file_type != libc::S_IFREG as u32 {
            return Err(err(libc::EOPNOTSUPP));
        }
        let mut st = state_lock(&self.state);
        let parent_path = st.path_of(parent)?;
        let path = FuseState::join_name(&parent_path, name);
        st.backing.mknod(&path, (mode & !umask) as libc::mode_t, 0)?;
        let s = st.backing.stat(&path, true)?;
        let key = (s.st_dev as u64, s.st_ino);
        let kind = NodeKind::from_mode(s.st_mode);
        let nodeid = st.alloc_nodeid(key, kind, s.st_mode);
        if let Some(rec) = st.inodes.get_mut(&nodeid) {
            rec.observed = Some(Observed::from_stat(&s));
            rec.mode = s.st_mode;
            rec.kind = kind;
            if rec.primary_path.is_none() && !rec.unlinked {
                rec.primary_path = Some(path);
            }
            if kind == NodeKind::Regular {
                rec.new_since_mount = true;
            }
        }
        let _ = rdev;
        Ok((nodeid, FuseAttr::from_stat(nodeid, &s)))
    }

    pub fn rename(
        &self,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        pid: u32,
    ) -> io::Result<()> {
        let mut st = state_lock(&self.state);
        let src_parent_path = st.path_of(parent)?;
        let dst_parent_path = st.path_of(newparent)?;
        let src_path = FuseState::join_name(&src_parent_path, name);
        let dst_path = FuseState::join_name(&dst_parent_path, newname);
        if src_path == dst_path {
            return Ok(());
        }
        // Pre-state (exact errnos from the rename itself propagate below).
        let src_stat = st.backing.stat(&src_path, true).ok();
        let dst_stat = st.backing.stat(&dst_path, true).ok();
        let src_key = src_stat.as_ref().map(|s| (s.st_dev as u64, s.st_ino));
        let dst_key = dst_stat.as_ref().map(|s| (s.st_dev as u64, s.st_ino));

        st.backing.rename(&src_path, &dst_path)?;

        let dst_new_stat = st.backing.stat(&dst_path, true)?;
        let dst_new_kind = NodeKind::from_mode(dst_new_stat.st_mode);
        let src_nodeid = src_key.and_then(|k| st.by_key.get(&k).copied());
        let dst_old_nodeid = dst_key.and_then(|k| st.by_key.get(&k).copied());
        let attribution = st.attribute(pid);

        // Snapshot the event-relevant source state before mutation.
        let src_snapshot = src_nodeid.and_then(|n| st.rec_of(n)).map(|r| (
            r.kind,
            r.projection.is_some(),
            r.primary_path.clone(),
            r.last_writer.clone(),
        ));
        let dst_existed = dst_stat.is_some();
        let dst_old_was_dir = dst_stat
            .as_ref()
            .map(|s| NodeKind::from_mode(s.st_mode) == NodeKind::Directory)
            .unwrap_or(false);

        // 1. Old dst inode: its path was taken over (or it was removed).
        if let Some(old_n) = dst_old_nodeid {
            if Some(old_n) != src_nodeid {
                if let Some(rec) = st.inodes.get_mut(&old_n) {
                    rec.primary_path = None;
                    rec.extra_paths.retain(|p| *p != dst_path);
                    rec.unlinked = true;
                    rec.dirty = false;
                }
                st.pending.remove(&old_n);
            }
        }

        // 2. Source inode moves to dst_path (or is registered when the
        //    source was never observed — a bypass temp or unseen file).
        let moved_nodeid = if let Some(src_n) = src_nodeid {
            if let Some(rec) = st.inodes.get_mut(&src_n) {
                let src_was_primary = rec
                    .primary_path
                    .as_deref()
                    .map(|p| p == src_path.as_path())
                    .unwrap_or(false);
                if src_was_primary {
                    rec.primary_path = Some(dst_path.clone());
                } else {
                    // Renamed an extra (hard-link) name: move it in extras.
                    rec.extra_paths.retain(|p| *p != src_path);
                    if !rec.extra_paths.iter().any(|p| *p == dst_path) {
                        rec.extra_paths.push(dst_path.clone());
                    }
                }
                rec.unlinked = false;
                rec.mode = dst_new_stat.st_mode;
                rec.kind = dst_new_kind;
                rec.observed = Some(Observed::from_stat(&dst_new_stat));
            }
            src_n
        } else {
            let n =
                st.alloc_nodeid((dst_new_stat.st_dev as u64, dst_new_stat.st_ino), dst_new_kind, dst_new_stat.st_mode);
            if let Some(rec) = st.inodes.get_mut(&n) {
                rec.primary_path = Some(dst_path.clone());
                rec.observed = Some(Observed::from_stat(&dst_new_stat));
                rec.mode = dst_new_stat.st_mode;
                rec.kind = dst_new_kind;
                // Not created through the mount: no settle pipeline; the
                // first through-the-mount trigger captures directly.
            }
            n
        };

        // Content attribution: the temp writer if the source was written
        // through the mount, else the renamer.
        let content_attribution = src_snapshot
            .as_ref()
            .and_then(|(_, _, _, lw)| lw.clone())
            .unwrap_or_else(|| attribution.clone());

        // 3. Events.
        if dst_existed {
            let src_is_dir = src_snapshot.as_ref()
                .map(|(k, ..)| *k == NodeKind::Directory)
                .unwrap_or(false);
            if dst_old_was_dir && src_is_dir {
                // Directory onto empty directory: old dir gone, src moves in.
                let ev = CaptureEvent::Remove {
                    path: dst_path.clone(),
                    meta: meta_of(&attribution, Provenance::Unknown),
                };
                log_structural(&mut st, &ev);
                let ev = CaptureEvent::Rename {
                    from: src_path.clone(),
                    to: dst_path.clone(),
                    meta: meta_of(&attribution, Provenance::Unknown),
                };
                log_structural(&mut st, &ev);
            } else if dst_new_kind.is_content() {
                // Pattern 2/8: dst overwritten by the rename. Read the exact
                // post-rename image and emit the content save onto dst (dst
                // keeps its FileId; the temp never gets one).
                let old_proj = dst_old_nodeid
                    .and_then(|n| st.rec_of(n))
                    .and_then(|r| r.projection.clone());
                match st.read_image(moved_nodeid) {
                    Ok(bytes) => {
                        let new_proj = super::inodes::Projection {
                            hash: hash_image(&bytes),
                            size: bytes.len() as u64,
                            mode: dst_new_stat.st_mode,
                            kind: dst_new_kind,
                        };
                        if old_proj.as_ref() != Some(&new_proj) {
                            let (prov, base) = st.episode_provenance(&content_attribution, &dst_path);
                            st.queue_upsert(
                                moved_nodeid,
                                dst_path.clone(),
                                bytes,
                                dst_new_kind == NodeKind::Symlink,
                                dst_new_stat.st_mode,
                                CaptureMeta {
                                    actor: content_attribution.actor.clone(),
                                    session: content_attribution.session.clone(),
                                    read_base: base,
                                    op_group: None,
                                    provenance: prov,
                                },
                                new_proj,
                            );
                        }
                        // Pattern 8: a tracked source dropped its FileId at
                        // dst — record the src removal in the same batch.
                        let src_tracked = src_snapshot
                            .map(|(_, has_proj, ..)| has_proj)
                            .unwrap_or(false);
                        if src_tracked && !src_is_dir {
                            let ev = CaptureEvent::Remove {
                                path: src_path.clone(),
                                meta: meta_of(&attribution, Provenance::Unknown),
                            };
                            log_structural(&mut st, &ev);
                        }
                        // Any pending first-save of the source is consumed
                        // by this save (temp never gets a FileId).
                        st.pending.remove(&moved_nodeid);
                    }
                    Err(e) => {
                        warn!(errno = e.raw_os_error(), "rename: post-rename image unreadable");
                    }
                }
            }
        } else {
            // dst is new.
            match src_snapshot {
                Some((kind, has_proj, _, _)) if kind == NodeKind::Directory || has_proj => {
                    // Pattern 7: rename to a new path; FileId kept.
                    let ev = CaptureEvent::Rename {
                        from: src_path.clone(),
                        to: dst_path.clone(),
                        meta: meta_of(&attribution, Provenance::Unknown),
                    };
                    log_structural(&mut st, &ev);
                }
                Some(_) => {
                    // Source had only an unsaved first observation (a
                    // mount-created temp): correlate it onto dst now; the
                    // temp never gets a FileId.
                    st.pending.remove(&moved_nodeid);
                    if dst_new_kind.is_content() {
                        if let Ok(bytes) = st.read_image(moved_nodeid) {
                            let new_proj = super::inodes::Projection {
                                hash: hash_image(&bytes),
                                size: bytes.len() as u64,
                                mode: dst_new_stat.st_mode,
                                kind: dst_new_kind,
                            };
                            let (prov, base) = st.episode_provenance(&content_attribution, &dst_path);
                            st.queue_upsert(
                                moved_nodeid,
dst_path.clone(),
                                bytes,
                                dst_new_kind == NodeKind::Symlink,
                                dst_new_stat.st_mode,
                                CaptureMeta {
                                    actor: content_attribution.actor.clone(),
                                    session: content_attribution.session.clone(),
                                    read_base: base,
                                    op_group: None,
                                    provenance: prov,
                                },
                                new_proj,
                            );
                        }
                    }
                }
                None => {
                    // Unobserved source into a new path: first observation.
                    if dst_new_kind.is_content() {
                        if let Ok(bytes) = st.read_image(moved_nodeid) {
                            let new_proj = super::inodes::Projection {
                                hash: hash_image(&bytes),
                                size: bytes.len() as u64,
                                mode: dst_new_stat.st_mode,
                                kind: dst_new_kind,
                            };
                            let (prov, base) = st.episode_provenance(&attribution, &dst_path);
                            st.queue_upsert(
                                moved_nodeid,
                                dst_path.clone(),
                                bytes,
                                dst_new_kind == NodeKind::Symlink,
                                dst_new_stat.st_mode,
                                CaptureMeta {
                                    actor: attribution.actor.clone(),
                                    session: attribution.session.clone(),
                                    read_base: base,
                                    op_group: None,
                                    provenance: prov,
                                },
                                new_proj,
                            );
                        }
                    }
                }
            }
        }

        // No kernel-cache invalidation here: this rename was initiated by
        // the kernel's VFS rename machinery, which updates its own dcache
        // for both names as part of the request. Sending
        // FUSE_NOTIFY_INVAL_ENTRY for a parent from inside this handler
        // would deadlock: the kernel processes it by taking the parent's
        // `i_rwsem`, which this very request holds while it waits for the
        // daemon's reply (dispatch is single-threaded: the reply can
        // never come). Queued invalidations exist for changes the kernel
        // did not initiate (materialization writes, bypass drift).
        let deliver = !st.is_daemon_task(pid);
        drop(st);
        // Queued structural/content observations are committed by the
        // delivery loop, never inside this handler.
        if deliver {
            self.request_delivery();
        }
        Ok(())
    }

    pub fn forget(&self, ino: u64, nlookup: u64) {
        let mut st = state_lock(&self.state);
        if let Some(rec) = st.inodes.get_mut(&ino) {
            rec.nlookup = rec.nlookup.saturating_sub(nlookup);
        }
        // Records persist for the mount lifetime (bounded by repo size):
        // dropping them on forget would churn node ids and projections on
        // every re-lookup.
    }

    // ------------------------------------------------------------------
    // xattr surface (no dirfd-relative syscall variant exists; the
    // /proc/self/fd magic-link path roots at the real directory)
    // ------------------------------------------------------------------

    pub fn getxattr(&self, ino: u64, name: &OsStr, size: u32) -> io::Result<XattrOut> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        // xattr has no dirfd-relative syscall: root at the /proc magic
        // link. The syscall path must be NUL-terminated.
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let name_c = c_os_str(name)?;
        let is_link = rec.kind == NodeKind::Symlink;
        let get = |buf: *mut libc::c_char, len: libc::size_t| -> libc::ssize_t {
            unsafe {
                if is_link {
                    libc::lgetxattr(full_c.as_ptr(), name_c.as_ptr(), buf.cast(), len)
                } else {
                    libc::getxattr(full_c.as_ptr(), name_c.as_ptr(), buf.cast(), len)
                }
            }
        };
        let n = get(std::ptr::null_mut(), 0);
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        if size == 0 {
            return Ok(XattrOut::Size(n as u32));
        }
        if n as u32 > size {
            return Err(err(libc::ERANGE));
        }
        let mut buf = vec![0u8; n as usize];
        let got = get(buf.as_mut_ptr() as *mut libc::c_char, n as libc::size_t);
        if got < 0 {
            return Err(io::Error::last_os_error());
        }
        buf.truncate(got as usize);
        Ok(XattrOut::Data(buf))
    }

    pub fn listxattr(&self, ino: u64, size: u32) -> io::Result<XattrOut> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let is_link = rec.kind == NodeKind::Symlink;
        let list = |buf: *mut libc::c_char, len: libc::size_t| -> libc::ssize_t {
            unsafe {
                if is_link {
                    libc::llistxattr(full_c.as_ptr(), buf.cast(), len)
                } else {
                    libc::listxattr(full_c.as_ptr(), buf.cast(), len)
                }
            }
        };
        let n = list(std::ptr::null_mut(), 0);
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        if size == 0 {
            return Ok(XattrOut::Size(n as u32));
        }
        if n as u32 > size {
            return Err(err(libc::ERANGE));
        }
        let mut buf = vec![0u8; n as usize];
        let got = list(buf.as_mut_ptr() as *mut libc::c_char, n as libc::size_t);
        if got < 0 {
            return Err(io::Error::last_os_error());
        }
        buf.truncate(got as usize);
        Ok(XattrOut::Data(buf))
    }

    pub fn setxattr(&self, ino: u64, name: &OsStr, value: &[u8], flags: libc::c_int) -> io::Result<()> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let name_c = c_os_str(name)?;
        let is_link = rec.kind == NodeKind::Symlink;
        let rc = unsafe {
            if is_link {
                libc::lsetxattr(
                    full_c.as_ptr(),
                    name_c.as_ptr(),
                    value.as_ptr() as *const libc::c_void,
                    value.len(),
                    flags,
                )
            } else {
                libc::setxattr(
                    full_c.as_ptr(),
                    name_c.as_ptr(),
                    value.as_ptr() as *const libc::c_void,
                    value.len(),
                    flags,
                )
            }
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn removexattr(&self, ino: u64, name: &OsStr) -> io::Result<()> {
        let st = state_lock(&self.state);
        let rec = st.rec_of(ino).ok_or_else(|| err(libc::EINVAL))?;
        let path = rec.primary_path.clone().ok_or_else(|| err(libc::ENOENT))?;
        let full = st.backing.proc_fd_path(&path);
        let full_c = CString::new(full.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in backing path"))?;
        let name_c = c_os_str(name)?;
        let is_link = rec.kind == NodeKind::Symlink;
        let rc = unsafe {
            if is_link {
                libc::lremovexattr(full_c.as_ptr(), name_c.as_ptr())
            } else {
                libc::removexattr(full_c.as_ptr(), name_c.as_ptr())
            }
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Background passes (driven by the reconcile thread and by tests)
    // ------------------------------------------------------------------

    pub fn run_import_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_import_pass()?;
        self.drain()
    }

    pub fn run_reconcile_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_reconcile_pass()?;
        self.drain()
    }

    pub fn run_settle_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_settle_pass()?;
        self.drain()
    }

    pub fn run_deadline_pass(&self) -> io::Result<()> {
        state_lock(&self.state).run_deadline_pass()?;
        self.drain()
    }

    pub fn run_retry_pass(&self) -> io::Result<()> {
        FuseState::drain(&self.state)
    }

    /// Deliver queued observations through the sink. The state mutex is
    /// never held across a sink call: a blocking durable-store commit
    /// cannot stall filesystem responses (host requirement). Called by the
    /// delivery loop and unmount paths only, never by request handlers.
    pub fn drain(&self) -> io::Result<()> {
        FuseState::drain(&self.state)
    }

    /// Ask the delivery loop to drain the outbox; never blocks on delivery.
    fn request_delivery(&self) {
        let wake = state_lock(&self.state).delivery_wake.clone();
        wake.notify();
    }

    /// Runtime feedback hook (frozen §4.6 surface): record the exact
    /// committed typed projection (mask + crypto fingerprint) + revision
    /// for a repo-relative path, with the writer session when the commit
    /// was a successful save. State-mutex only — never acquires the
    /// delivery gate, the sink or capture; safe while the source worker
    /// waits on the Store thread.
    pub fn note_projection_committed(
        &self,
        path: &Path,
        projection: Option<CommittedProjection>,
        writer_session: Option<&str>,
    ) -> io::Result<()> {
        state_lock(&self.state).note_projection_committed(path, projection, writer_session);
        Ok(())
    }

    /// Whether the durable volatile ring currently mirrors `rel`
    /// (inspection/tests; §4.3).
    pub fn ring_contains(&self, rel: &Path) -> bool {
        state_lock(&self.state).ring_contains(rel)
    }

    /// Attach a notifier once the session exists (called by `mount`).
    pub fn set_notifier(&self, notifier: Notifier) {
        state_lock(&self.state).notifier = Some(notifier);
    }

    /// Shared stop flag (called by `mount`/`unmount`).
    pub fn stop_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        state_lock(&self.state).stop.clone()
    }
}

fn log_structural(st: &mut FuseState, event: &CaptureEvent) {
    if let Err(e) = st.emit_structural(event) {
        warn!(errno = e.raw_os_error(), "structural capture failed; retained for retry");
    }
}

fn c_os_str(s: &OsStr) -> io::Result<CString> {
    CString::new(s.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in xattr name"))
}

fn node_kind_from_d_type(d_type: u8) -> NodeKind {
    match d_type {
        libc::DT_DIR => NodeKind::Directory,
        libc::DT_LNK => NodeKind::Symlink,
        libc::DT_REG => NodeKind::Regular,
        libc::DT_FIFO => NodeKind::Fifo,
        libc::DT_CHR => NodeKind::CharDevice,
        libc::DT_BLK => NodeKind::BlockDevice,
        libc::DT_SOCK => NodeKind::Socket,
        // DT_UNKNOWN: fstatat resolves it on lookup;Regular for now.
        _ => NodeKind::Regular,
    }
}

impl FuseAttr {
    fn to_fuser(&self) -> fuser::FileAttr {
        fuser::FileAttr {
            ino: self.ino,
            size: self.size,
            blocks: self.blocks,
            atime: self.atime,
            mtime: self.mtime,
            ctime: self.ctime,
            crtime: std::time::UNIX_EPOCH,
            kind: match self.kind {
                NodeKind::Regular => fuser::FileType::RegularFile,
                NodeKind::Directory => fuser::FileType::Directory,
                NodeKind::Symlink => fuser::FileType::Symlink,
                NodeKind::Fifo => fuser::FileType::NamedPipe,
                NodeKind::CharDevice => fuser::FileType::CharDevice,
                NodeKind::BlockDevice => fuser::FileType::BlockDevice,
                NodeKind::Socket => fuser::FileType::Socket,
            },
            perm: self.perm,
            nlink: self.nlink,
            uid: self.uid,
            gid: self.gid,
            rdev: self.rdev,
            blksize: self.blksize,
            flags: 0,
        }
    }
}

// ----------------------------------------------------------------------
// fuser adapter: thin reply mapping over the logic layer.
// ----------------------------------------------------------------------

impl Filesystem for FuseVfs {
    fn destroy(&mut self) {
        debug!("fuse filesystem destroyed");
    }

    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        match FuseVfs::lookup(self, parent, name) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        match FuseVfs::getattr(self, ino, fh) {
            Ok(attr) => reply.attr(&ENTRY_TTL, &attr.to_fuser()),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn setattr(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<std::time::SystemTime>,
        fh: Option<u64>,
        _crtime: Option<std::time::SystemTime>,
        _chgtime: Option<std::time::SystemTime>,
        _bkuptime: Option<std::time::SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        let sa = SetattrRequest {
            mode,
            uid,
            gid,
            size,
            atime: atime.map(time_or_now_to_request),
            mtime: mtime.map(time_or_now_to_request),
            fh,
            // ctime is kernel-managed on Linux; never settable (see setattr).
        };
        match FuseVfs::setattr(self, ino, &sa, req.pid()) {
            Ok(attr) => reply.attr(&ENTRY_TTL, &attr.to_fuser()),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        match FuseVfs::readlink(self, ino) {
            Ok(target) => reply.data(&target),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn mknod(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        rdev: u32,
        reply: ReplyEntry,
    ) {
        match FuseVfs::mknod(self, parent, name, mode, umask, rdev, 0) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn mkdir(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        match FuseVfs::mkdir(self, parent, name, mode, umask, req.pid()) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match FuseVfs::unlink(self, parent, name, false, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn rmdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        match FuseVfs::unlink(self, parent, name, true, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn symlink(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        match FuseVfs::symlink(self, parent, link_name, target, req.pid()) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn rename(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        _flags: u32,
        reply: ReplyEmpty,
    ) {
        // fuser hard-codes rename flags to 0 (no RENAME_NOREPLACE/EXCHANGE
        // support in the dispatch layer); plain rename semantics apply.
        match FuseVfs::rename(self, parent, name, newparent, newname, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn link(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        newparent: u64,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        match FuseVfs::link(self, ino, newparent, newname, req.pid()) {
            Ok((_, attr)) => reply.entry(&ENTRY_TTL, &attr.to_fuser(), 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        match FuseVfs::open(self, ino, flags, req.pid()) {
            Ok(out) => reply.opened(out.fh, 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        match FuseVfs::read(self, fh, offset, size) {
            Ok(data) => reply.data(&data),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn write(
        &mut self,
        req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        match FuseVfs::write(self, fh, offset, data, write_flags, req.pid()) {
            Ok(n) => reply.written(n),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn flush(&mut self, _req: &Request<'_>, _ino: u64, fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        // FLUSH is deliberately not a capture boundary (§4.4); write-through
        // means the bytes are already on the backing file.
        match FuseVfs::flush(self, fh) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn release(
        &mut self,
        req: &Request<'_>,
        _ino: u64,
        fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        match FuseVfs::release(self, fh, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn fsync(&mut self, req: &Request<'_>, _ino: u64, fh: u64, datasync: bool, reply: ReplyEmpty) {
        match FuseVfs::fsync(self, fh, datasync, req.pid()) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        match FuseVfs::opendir(self, ino) {
            Ok(out) => reply.opened(out.fh, 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn readdir(&mut self, _req: &Request<'_>, _ino: u64, fh: u64, offset: i64, mut reply: ReplyDirectory) {
        match FuseVfs::readdir(self, fh, offset) {
            Ok(entries) => {
                for e in entries {
                    if reply.add(e.ino, e.offset, file_type_of(e.kind), &e.name) {
                        break; // buffer full
                    }
                }
                reply.ok();
            }
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn readdirplus(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectoryPlus,
    ) {
        match FuseVfs::readdirplus(self, fh, offset) {
            Ok(entries) => {
                for (e, attr) in entries {
                    if reply.add(e.ino, e.offset, &e.name, &ENTRY_TTL, &attr.to_fuser(), 0) {
                        break;
                    }
                }
                reply.ok();
            }
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn releasedir(&mut self, _req: &Request<'_>, ino: u64, fh: u64, _flags: i32, reply: ReplyEmpty) {
        match FuseVfs::releasedir(self, ino, fh) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn fsyncdir(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, datasync: bool, reply: ReplyEmpty) {
        match FuseVfs::fsyncdir(self, ino, datasync) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        match FuseVfs::statfs(self) {
            Ok(s) => reply.statfs(
                s.blocks,
                s.bfree,
                s.bavail,
                s.files,
                s.ffree,
                s.bsize,
                s.namelen,
                s.frsize,
            ),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn setxattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        name: &OsStr,
        value: &[u8],
        flags: i32,
        _position: u32,
        reply: ReplyEmpty,
    ) {
        match FuseVfs::setxattr(self, ino, name, value, flags) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn getxattr(&mut self, _req: &Request<'_>, ino: u64, name: &OsStr, size: u32, reply: ReplyXattr) {
        match FuseVfs::getxattr(self, ino, name, size) {
            Ok(XattrOut::Size(n)) => reply.size(n),
            Ok(XattrOut::Data(data)) => reply.data(&data),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn listxattr(&mut self, _req: &Request<'_>, ino: u64, size: u32, reply: ReplyXattr) {
        match FuseVfs::listxattr(self, ino, size) {
            Ok(XattrOut::Size(n)) => reply.size(n),
            Ok(XattrOut::Data(data)) => reply.data(&data),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn removexattr(&mut self, _req: &Request<'_>, ino: u64, name: &OsStr, reply: ReplyEmpty) {
        match FuseVfs::removexattr(self, ino, name) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn access(&mut self, _req: &Request<'_>, ino: u64, mask: i32, reply: ReplyEmpty) {
        match FuseVfs::access(self, ino, mask) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno_of(&e)),
        }
    }

    fn create(
        &mut self,
        req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        reply: ReplyCreate,
    ) {
        match FuseVfs::create(self, parent, name, mode, umask, flags, req.pid()) {
            Ok(out) => reply.created(&ENTRY_TTL, &out.attr.to_fuser(), 0, out.fh, 0),
            Err(e) => reply.error(errno_of(&e)),
        }
    }
}

fn time_or_now_to_request(t: TimeOrNow) -> TimespecRequest {
    match t {
        TimeOrNow::Now => TimespecRequest::Now,
        TimeOrNow::SpecificTime(ts) => TimespecRequest::Specific(ts),
    }
}

fn file_type_of(kind: NodeKind) -> fuser::FileType {
    match kind {
        NodeKind::Regular => fuser::FileType::RegularFile,
        NodeKind::Directory => fuser::FileType::Directory,
        NodeKind::Symlink => fuser::FileType::Symlink,
        NodeKind::Fifo => fuser::FileType::NamedPipe,
        NodeKind::CharDevice => fuser::FileType::CharDevice,
        NodeKind::BlockDevice => fuser::FileType::BlockDevice,
        NodeKind::Socket => fuser::FileType::Socket,
    }
}
