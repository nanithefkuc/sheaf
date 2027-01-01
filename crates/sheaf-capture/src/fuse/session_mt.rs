//! Multi-threaded Linux `/dev/fuse` ABI 7.31 session loop (`FUSE_DEV_IOC_CLONE`).
//!
//! `fuser::Session::run()` reads `/dev/fuse` on a single thread. On modern
//! multi-core workloads (`rg`, `git status`), thousands of parallel kernel FUSE
//! requests serialize through that single reader thread and incur extra
//! heap-allocation + futex wake overhead if offloaded to a userspace queue.
//!
//! This module keeps `fuser::Session::new` for unprivileged `fusermount3`
//! mounting and `Notifier` construction, then runs `N` kernel-dispatched reader
//! threads directly against `/dev/fuse` using `FUSE_DEV_IOC_CLONE` (falling
//! back to `dup()` if cloning is unavailable) — the exact unprivileged design
//! used by `libfuse3`'s `fuse_session_loop_mt`.

use std::ffi::OsStr;
use std::io;
use std::mem::{size_of, zeroed};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fuser::consts;
use tracing::{debug, warn};

use super::inodes::{FuseAttr, NodeKind, SetattrRequest, TimespecRequest, XattrOut};
use super::vfs::{ENTRY_TTL, NEG_ENTRY_TTL, FuseVfs, ReaddirPlusItem};

/// Max write payload advertised in `FUSE_INIT`. Keeps per-worker read buffers
/// small (~132 KiB each vs 16 MiB in `fuser`).
const MAX_WRITE_SIZE: usize = 128 * 1024;
const READ_BUF_SIZE: usize = MAX_WRITE_SIZE + 4096;

/// Linux `_IOR(229, 0, uint32_t)` — attach a freshly opened `/dev/fuse` fd to
/// an existing FUSE session for lock-free per-CPU kernel request queues.
const FUSE_DEV_IOC_CLONE: libc::Ioctl = 0x8004_e500u32 as libc::Ioctl;

const FUSE_KERNEL_VERSION: u32 = 7;
const FUSE_KERNEL_MINOR_VERSION: u32 = 31;

// FUSE opcodes (Linux ABI 7.31).
const OP_LOOKUP: u32 = 1;
const OP_FORGET: u32 = 2;
const OP_GETATTR: u32 = 3;
const OP_SETATTR: u32 = 4;
const OP_READLINK: u32 = 5;
const OP_SYMLINK: u32 = 6;
const OP_MKNOD: u32 = 8;
const OP_MKDIR: u32 = 9;
const OP_UNLINK: u32 = 10;
const OP_RMDIR: u32 = 11;
const OP_RENAME: u32 = 12;
const OP_LINK: u32 = 13;
const OP_OPEN: u32 = 14;
const OP_READ: u32 = 15;
const OP_WRITE: u32 = 16;
const OP_STATFS: u32 = 17;
const OP_RELEASE: u32 = 18;
const OP_FSYNC: u32 = 20;
const OP_SETXATTR: u32 = 21;
const OP_GETXATTR: u32 = 22;
const OP_LISTXATTR: u32 = 23;
const OP_REMOVEXATTR: u32 = 24;
const OP_FLUSH: u32 = 25;
const OP_INIT: u32 = 26;
const OP_OPENDIR: u32 = 27;
const OP_READDIR: u32 = 28;
const OP_RELEASEDIR: u32 = 29;
const OP_FSYNCDIR: u32 = 30;
const OP_ACCESS: u32 = 34;
const OP_CREATE: u32 = 35;
const OP_INTERRUPT: u32 = 36;
const OP_DESTROY: u32 = 38;
const OP_BATCH_FORGET: u32 = 42;
const OP_READDIRPLUS: u32 = 44;
const OP_RENAME2: u32 = 45;

// `fuse_setattr_in::valid` bitflags.
const FATTR_MODE: u32 = 1 << 0;
const FATTR_UID: u32 = 1 << 1;
const FATTR_GID: u32 = 1 << 2;
const FATTR_SIZE: u32 = 1 << 3;
const FATTR_ATIME: u32 = 1 << 4;
const FATTR_MTIME: u32 = 1 << 5;
const FATTR_FH: u32 = 1 << 6;
const FATTR_ATIME_NOW: u32 = 1 << 7;
const FATTR_MTIME_NOW: u32 = 1 << 8;

const FUSE_GETATTR_FH: u32 = 1 << 0;
const FUSE_FSYNC_FDATASYNC: u32 = 1 << 0;

// ----------------------------------------------------------------------
// Linux FUSE ABI 7.31 wire structures
// ----------------------------------------------------------------------

#[repr(C)]
#[derive(Clone, Copy)]
struct WireInHeader {
    len: u32,
    opcode: u32,
    unique: u64,
    nodeid: u64,
    uid: u32,
    gid: u32,
    pid: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireOutHeader {
    len: u32,
    error: i32,
    unique: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireAttr {
    ino: u64,
    size: u64,
    blocks: u64,
    atime: i64,
    mtime: i64,
    ctime: i64,
    atimensec: u32,
    mtimensec: u32,
    ctimensec: u32,
    mode: u32,
    nlink: u32,
    uid: u32,
    gid: u32,
    rdev: u32,
    blksize: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireEntryOut {
    nodeid: u64,
    generation: u64,
    entry_valid: u64,
    attr_valid: u64,
    entry_valid_nsec: u32,
    attr_valid_nsec: u32,
    attr: WireAttr,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireAttrOut {
    attr_valid: u64,
    attr_valid_nsec: u32,
    dummy: u32,
    attr: WireAttr,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireOpenOut {
    fh: u64,
    open_flags: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireCreateOut {
    entry: WireEntryOut,
    open: WireOpenOut,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireWriteOut {
    size: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireKstatfs {
    blocks: u64,
    bfree: u64,
    bavail: u64,
    files: u64,
    ffree: u64,
    bsize: u32,
    namelen: u32,
    frsize: u32,
    padding: u32,
    spare: [u32; 6],
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireGetxattrOut {
    size: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireInitIn {
    major: u32,
    minor: u32,
    max_readahead: u32,
    flags: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireInitOut {
    major: u32,
    minor: u32,
    max_readahead: u32,
    flags: u32,
    max_background: u16,
    congestion_threshold: u16,
    max_write: u32,
    time_gran: u32,
    max_pages: u16,
    unused2: u16,
    reserved: [u32; 8],
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireForgetIn {
    nlookup: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireBatchForgetIn {
    count: u32,
    dummy: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireForgetOne {
    nodeid: u64,
    nlookup: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireGetattrIn {
    getattr_flags: u32,
    dummy: u32,
    fh: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireSetattrIn {
    valid: u32,
    padding: u32,
    fh: u64,
    size: u64,
    lock_owner: u64,
    atime: i64,
    mtime: i64,
    ctime: i64,
    atimensec: u32,
    mtimensec: u32,
    ctimensec: u32,
    mode: u32,
    unused4: u32,
    uid: u32,
    gid: u32,
    unused5: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireMknodIn {
    mode: u32,
    rdev: u32,
    umask: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireMkdirIn {
    mode: u32,
    umask: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireRenameIn {
    newdir: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireRename2In {
    newdir: u64,
    flags: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireLinkIn {
    oldnodeid: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireOpenIn {
    flags: i32,
    unused: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireCreateIn {
    flags: i32,
    mode: u32,
    umask: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireReadIn {
    fh: u64,
    offset: i64,
    size: u32,
    read_flags: u32,
    lock_owner: u64,
    flags: i32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireWriteIn {
    fh: u64,
    offset: i64,
    size: u32,
    write_flags: u32,
    lock_owner: u64,
    flags: i32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireReleaseIn {
    fh: u64,
    flags: i32,
    release_flags: u32,
    lock_owner: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireFlushIn {
    fh: u64,
    unused: u32,
    padding: u32,
    lock_owner: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireFsyncIn {
    fh: u64,
    fsync_flags: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireSetxattrIn {
    size: u32,
    flags: i32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireGetxattrIn {
    size: u32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireAccessIn {
    mask: i32,
    padding: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireDirent {
    ino: u64,
    off: i64,
    namelen: u32,
    typ: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct WireDirentPlus {
    entry_out: WireEntryOut,
    dirent: WireDirent,
}

const _: () = {
    assert!(size_of::<WireInHeader>() == 40);
    assert!(size_of::<WireOutHeader>() == 16);
    assert!(size_of::<WireAttr>() == 88);
    assert!(size_of::<WireEntryOut>() == 128);
    assert!(size_of::<WireAttrOut>() == 104);
    assert!(size_of::<WireInitOut>() == 64);
    assert!(size_of::<WireDirent>() == 24);
    assert!(size_of::<WireDirentPlus>() == 152);
};

// ----------------------------------------------------------------------
// Public entrypoint
// ----------------------------------------------------------------------

/// Run a multi-threaded `/dev/fuse` dispatch loop on `master_fd`.
///
/// Handles `FUSE_INIT` synchronously on the calling thread, then spawns
/// `workers - 1` cloned `/dev/fuse` reader threads (`FUSE_DEV_IOC_CLONE` with
/// `dup` fallback) and serves requests concurrently until unmount (`ENODEV`).
pub fn run_session_mt(master_fd: RawFd, vfs: Arc<FuseVfs>, workers: usize) -> io::Result<()> {
    let owner_uid = unsafe { libc::geteuid() };
    let mut init_buf = vec![0u8; READ_BUF_SIZE];

    // 1. Perform FUSE_INIT handshake before spawning worker threads.
    loop {
        match read_dev_fuse(master_fd, &mut init_buf) {
            Ok(n) if n >= size_of::<WireInHeader>() => {
                let hdr = unsafe { read_pod::<WireInHeader>(&init_buf) };
                let body = &init_buf[size_of::<WireInHeader>()..n];
                if hdr.opcode == OP_INIT {
                    if !handle_init(master_fd, hdr.unique, body)? {
                        return Err(io::Error::other("unsupported FUSE ABI version"));
                    }
                    break;
                }
                // Kernel shouldn't send non-INIT before INIT, reply EIO.
                reply_err(master_fd, hdr.unique, libc::EIO);
            }
            Ok(_) => break,
            Err(e) => match e.raw_os_error() {
                Some(libc::EINTR | libc::EAGAIN | libc::ENOENT) => continue,
                Some(libc::ENODEV) => {
                    vfs.on_destroy();
                    return Ok(());
                }
                _ => return Err(e),
            },
        }
    }

    // 2. Spawn `workers - 1` cloned reader threads.
    let worker_count = workers.max(1);
    let total_dispatch_ns = Arc::new(AtomicU64::new(0));
    let open_ns = Arc::new(AtomicU64::new(0));
    let release_ns = Arc::new(AtomicU64::new(0));
    let read_ns = Arc::new(AtomicU64::new(0));
    let writev_ns = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::with_capacity(worker_count.saturating_sub(1));
    let mut cloned_ok = 0usize;
    for idx in 1..worker_count {
        match clone_or_dup_fuse_fd(master_fd) {
            Ok((fd, cloned)) => {
                if cloned {
                    cloned_ok += 1;
                }
                let vfs_c = Arc::clone(&vfs);
                let disp_ns = Arc::clone(&total_dispatch_ns);
                let o_ns = Arc::clone(&open_ns);
                let rel_ns = Arc::clone(&release_ns);
                let rd_ns = Arc::clone(&read_ns);
                let wv_ns = Arc::clone(&writev_ns);
                let h = std::thread::Builder::new()
                    .name(format!("sheaf-fuse-r{idx}"))
                    .spawn(move || {
                        let res = worker_loop(fd.as_raw_fd(), &vfs_c, owner_uid, idx, &disp_ns, &o_ns, &rel_ns, &rd_ns, &wv_ns);
                        drop(fd);
                        res
                    })?;
                handles.push(h);
            }
            Err(e) => {
                warn!(worker = idx, errno = e.raw_os_error(), "fuse fd clone/dup failed");
                break;
            }
        }
    }

    // 3. Run worker loop on thread 0 using master_fd.
    let main_res = worker_loop(master_fd, &vfs, owner_uid, 0, &total_dispatch_ns, &open_ns, &release_ns, &read_ns, &writev_ns);

    // 4. Join all worker threads cleanly (on unmount, every reader gets ENODEV).
    let mut counts = Vec::with_capacity(worker_count);
    counts.push(main_res.as_ref().copied().unwrap_or(0));
    for h in handles {
        if let Ok(Ok(c)) = h.join() {
            counts.push(c);
        }
    }
    if std::env::var_os("SHEAF_FUSE_STATS").is_some() {
        let total_reqs: u64 = counts.iter().sum();
        let disp_ms = total_dispatch_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let o_ms = open_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let rel_ms = release_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let rd_ms = read_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let wv_ms = writev_ns.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        eprintln!(
            "FUSE_MT workers={} cloned={} total_reqs={} total_ms={:.2} open_ms={:.2} release_ms={:.2} read_ms={:.2} writev_ms={:.2}",
            worker_count, cloned_ok, total_reqs, disp_ms, o_ms, rel_ms, rd_ms, wv_ms,
        );
    }
    vfs.on_destroy();
    main_res.map(|_| ())
}

fn clone_or_dup_fuse_fd(master_fd: RawFd) -> io::Result<(OwnedFd, bool)> {
    let dev = b"/dev/fuse\0";
    let clone_raw = unsafe { libc::open(dev.as_ptr() as *const libc::c_char, libc::O_RDWR | libc::O_CLOEXEC) };
    if clone_raw >= 0 {
        let clone_fd = unsafe { OwnedFd::from_raw_fd(clone_raw) };
        let mut src: u32 = master_fd as u32;
        let rc = unsafe { libc::ioctl(clone_fd.as_raw_fd(), FUSE_DEV_IOC_CLONE, &mut src as *mut u32) };
        if rc == 0 {
            return Ok((clone_fd, true));
        }
        debug!(errno = io::Error::last_os_error().raw_os_error(), "FUSE_DEV_IOC_CLONE failed; falling back to dup");
    }
    let dup_raw = unsafe { libc::fcntl(master_fd, libc::F_DUPFD_CLOEXEC, 0) };
    if dup_raw < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((unsafe { OwnedFd::from_raw_fd(dup_raw) }, false))
}

fn worker_loop(
    fd: RawFd,
    vfs: &FuseVfs,
    owner_uid: u32,
    _idx: usize,
    total_dispatch_ns: &AtomicU64,
    open_ns: &AtomicU64,
    release_ns: &AtomicU64,
    read_ns: &AtomicU64,
    _writev_ns: &AtomicU64,
) -> io::Result<u64> {
    let mut buf = vec![0u8; READ_BUF_SIZE];
    let mut scratch = Vec::<u8>::with_capacity(64 * 1024);
    let mut count = 0u64;
    let measure = std::env::var_os("SHEAF_FUSE_STATS").is_some();
    loop {
        let n = match read_dev_fuse(fd, &mut buf) {
            Ok(n) => n,
            Err(e) => match e.raw_os_error() {
                Some(libc::EINTR | libc::EAGAIN | libc::ENOENT) => continue,
                Some(libc::ENODEV) => return Ok(count),
                _ => return Err(e),
            },
        };
        if n < size_of::<WireInHeader>() {
            continue;
        }
        count += 1;
        let hdr = unsafe { read_pod::<WireInHeader>(&buf) };
        let body = &buf[size_of::<WireInHeader>()..n];
        if !owner_allowed(hdr.opcode, hdr.uid, owner_uid) {
            reply_err(fd, hdr.unique, libc::EACCES);
            continue;
        }
        if measure {
            let t0 = Instant::now();
            dispatch(fd, vfs, &hdr, body, &mut scratch);
            let dt = t0.elapsed().as_nanos() as u64;
            total_dispatch_ns.fetch_add(dt, Ordering::Relaxed);
            match hdr.opcode {
                OP_OPEN => { open_ns.fetch_add(dt, Ordering::Relaxed); }
                OP_RELEASE => { release_ns.fetch_add(dt, Ordering::Relaxed); }
                OP_READ => { read_ns.fetch_add(dt, Ordering::Relaxed); }
                _ => {}
            }
        } else {
            dispatch(fd, vfs, &hdr, body, &mut scratch);
        }
    }
}

fn owner_allowed(opcode: u32, uid: u32, owner_uid: u32) -> bool {
    if uid == owner_uid {
        return true;
    }
    matches!(
        opcode,
        OP_INIT
            | OP_DESTROY
            | OP_READ
            | OP_READDIR
            | OP_READDIRPLUS
            | OP_BATCH_FORGET
            | OP_FORGET
            | OP_WRITE
            | OP_FSYNC
            | OP_FSYNCDIR
            | OP_RELEASE
            | OP_RELEASEDIR
    )
}

fn handle_init(fd: RawFd, unique: u64, body: &[u8]) -> io::Result<bool> {
    if body.len() < size_of::<WireInitIn>() {
        reply_err(fd, unique, libc::EPROTO);
        return Ok(false);
    }
    let init_in = unsafe { read_pod::<WireInitIn>(body) };
    if init_in.major < FUSE_KERNEL_VERSION
        || (init_in.major == FUSE_KERNEL_VERSION && init_in.minor < 6)
    {
        reply_err(fd, unique, libc::EPROTO);
        return Ok(false);
    }
    // Negotiate high-performance FUSE capabilities supported by the kernel
    // WITHOUT enabling FUSE_WRITEBACK_CACHE (§4.2) and WITHOUT
    // FUSE_READDIRPLUS_AUTO (which disables READDIRPLUS after the first batch
    // when tools like `rg` or `git status` drain getdents before stating/opening
    // entries, turning ~40 batched RPCs into thousands of FUSE_LOOKUPs).
    let wanted: u32 = (consts::FUSE_ASYNC_READ
        | consts::FUSE_BIG_WRITES
        | consts::FUSE_DO_READDIRPLUS
        | consts::FUSE_PARALLEL_DIROPS
        | consts::FUSE_CACHE_SYMLINKS
        | consts::FUSE_EXPLICIT_INVAL_DATA
        | consts::FUSE_MAX_PAGES) as u32;
    let flags = init_in.flags & wanted;
    let out = WireInitOut {
        major: FUSE_KERNEL_VERSION,
        minor: FUSE_KERNEL_MINOR_VERSION.min(init_in.minor),
        max_readahead: init_in.max_readahead,
        flags,
        max_background: 64,
        congestion_threshold: 48,
        max_write: MAX_WRITE_SIZE as u32,
        time_gran: 1,
        max_pages: (MAX_WRITE_SIZE / 4096) as u16,
        unused2: 0,
        reserved: [0; 8],
    };
    reply_pod(fd, unique, &out);
    Ok(true)
}

// ----------------------------------------------------------------------
// Per-opcode dispatcher
// ----------------------------------------------------------------------

fn dispatch(
    fd: RawFd,
    vfs: &FuseVfs,
    hdr: &WireInHeader,
    body: &[u8],
    scratch: &mut Vec<u8>,
) {
    let unique = hdr.unique;
    match hdr.opcode {
        OP_LOOKUP => {
            let Some((name, _)) = split_cstr(body) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.lookup(hdr.nodeid, OsStr::from_bytes(name)) {
                Ok((_, attr)) => {
                    let out = make_entry_out(&attr, ENTRY_TTL);
                    reply_pod(fd, unique, &out);
                }
                Err(e) if errno_of(&e) == libc::ENOENT => {
                    let out = make_negative_entry_out(NEG_ENTRY_TTL);
                    reply_pod(fd, unique, &out);
                }
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_FORGET => {
            if body.len() >= size_of::<WireForgetIn>() {
                let arg = unsafe { read_pod::<WireForgetIn>(body) };
                vfs.forget(hdr.nodeid, arg.nlookup);
            }
        }
        OP_BATCH_FORGET => {
            if body.len() >= size_of::<WireBatchForgetIn>() {
                let arg = unsafe { read_pod::<WireBatchForgetIn>(body) };
                let mut rest = &body[size_of::<WireBatchForgetIn>()..];
                for _ in 0..arg.count {
                    if rest.len() < size_of::<WireForgetOne>() {
                        break;
                    }
                    let one = unsafe { read_pod::<WireForgetOne>(rest) };
                    vfs.forget(one.nodeid, one.nlookup);
                    rest = &rest[size_of::<WireForgetOne>()..];
                }
            }
        }
        OP_GETATTR => {
            let fh = if body.len() >= size_of::<WireGetattrIn>() {
                let arg = unsafe { read_pod::<WireGetattrIn>(body) };
                if arg.getattr_flags & FUSE_GETATTR_FH != 0 {
                    Some(arg.fh)
                } else {
                    None
                }
            } else {
                None
            };
            match vfs.getattr(hdr.nodeid, fh) {
                Ok(attr) => {
                    let out = WireAttrOut {
                        attr_valid: ENTRY_TTL.as_secs(),
                        attr_valid_nsec: ENTRY_TTL.subsec_nanos(),
                        dummy: 0,
                        attr: fuse_attr_to_wire(&attr),
                    };
                    reply_pod(fd, unique, &out);
                }
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_SETATTR => {
            if body.len() < size_of::<WireSetattrIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireSetattrIn>(body) };
            let sa = SetattrRequest {
                mode: (arg.valid & FATTR_MODE != 0).then_some(arg.mode),
                uid: (arg.valid & FATTR_UID != 0).then_some(arg.uid),
                gid: (arg.valid & FATTR_GID != 0).then_some(arg.gid),
                size: (arg.valid & FATTR_SIZE != 0).then_some(arg.size),
                atime: if arg.valid & FATTR_ATIME_NOW != 0 {
                    Some(TimespecRequest::Now)
                } else if arg.valid & FATTR_ATIME != 0 {
                    Some(TimespecRequest::Specific(wire_time(arg.atime, arg.atimensec)))
                } else {
                    None
                },
                mtime: if arg.valid & FATTR_MTIME_NOW != 0 {
                    Some(TimespecRequest::Now)
                } else if arg.valid & FATTR_MTIME != 0 {
                    Some(TimespecRequest::Specific(wire_time(arg.mtime, arg.mtimensec)))
                } else {
                    None
                },
                fh: (arg.valid & FATTR_FH != 0).then_some(arg.fh),
            };
            match vfs.setattr(hdr.nodeid, &sa, hdr.pid) {
                Ok(attr) => {
                    let out = WireAttrOut {
                        attr_valid: ENTRY_TTL.as_secs(),
                        attr_valid_nsec: ENTRY_TTL.subsec_nanos(),
                        dummy: 0,
                        attr: fuse_attr_to_wire(&attr),
                    };
                    reply_pod(fd, unique, &out);
                }
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_READLINK => match vfs.readlink(hdr.nodeid) {
            Ok(data) => reply_bytes(fd, unique, &data),
            Err(e) => reply_err(fd, unique, errno_of(&e)),
        },
        OP_SYMLINK => {
            let Some((name, rest)) = split_cstr(body) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            let Some((target, _)) = split_cstr(rest) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.symlink(
                hdr.nodeid,
                OsStr::from_bytes(name),
                Path::new(OsStr::from_bytes(target)),
                hdr.pid,
            ) {
                Ok((_, attr)) => reply_pod(fd, unique, &make_entry_out(&attr, ENTRY_TTL)),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_MKNOD => {
            if body.len() < size_of::<WireMknodIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireMknodIn>(body) };
            let Some((name, _)) = split_cstr(&body[size_of::<WireMknodIn>()..]) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.mknod(hdr.nodeid, OsStr::from_bytes(name), arg.mode, arg.umask, arg.rdev, 0) {
                Ok((_, attr)) => reply_pod(fd, unique, &make_entry_out(&attr, ENTRY_TTL)),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_MKDIR => {
            if body.len() < size_of::<WireMkdirIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireMkdirIn>(body) };
            let Some((name, _)) = split_cstr(&body[size_of::<WireMkdirIn>()..]) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.mkdir(hdr.nodeid, OsStr::from_bytes(name), arg.mode, arg.umask, hdr.pid) {
                Ok((_, attr)) => reply_pod(fd, unique, &make_entry_out(&attr, ENTRY_TTL)),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_UNLINK | OP_RMDIR => {
            let Some((name, _)) = split_cstr(body) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.unlink(hdr.nodeid, OsStr::from_bytes(name), hdr.opcode == OP_RMDIR, hdr.pid) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_RENAME => {
            if body.len() < size_of::<WireRenameIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireRenameIn>(body) };
            let rest = &body[size_of::<WireRenameIn>()..];
            let Some((old_name, rest)) = split_cstr(rest) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            let Some((new_name, _)) = split_cstr(rest) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.rename(
                hdr.nodeid,
                OsStr::from_bytes(old_name),
                arg.newdir,
                OsStr::from_bytes(new_name),
                hdr.pid,
            ) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_RENAME2 => {
            if body.len() < size_of::<WireRename2In>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireRename2In>(body) };
            let rest = &body[size_of::<WireRename2In>()..];
            let Some((old_name, rest)) = split_cstr(rest) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            let Some((new_name, _)) = split_cstr(rest) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.rename_flags(
                hdr.nodeid,
                OsStr::from_bytes(old_name),
                arg.newdir,
                OsStr::from_bytes(new_name),
                arg.flags,
                hdr.pid,
            ) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_LINK => {
            if body.len() < size_of::<WireLinkIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireLinkIn>(body) };
            let Some((new_name, _)) = split_cstr(&body[size_of::<WireLinkIn>()..]) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.link(arg.oldnodeid, hdr.nodeid, OsStr::from_bytes(new_name), hdr.pid) {
                Ok((_, attr)) => reply_pod(fd, unique, &make_entry_out(&attr, ENTRY_TTL)),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_OPEN => {
            if body.len() < size_of::<WireOpenIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireOpenIn>(body) };
            match vfs.open(hdr.nodeid, arg.flags, hdr.pid) {
                Ok(out) => {
                    let resp = WireOpenOut {
                        fh: out.fh,
                        open_flags: out.open_flags,
                        padding: 0,
                    };
                    reply_pod(fd, unique, &resp);
                }
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_CREATE => {
            if body.len() < size_of::<WireCreateIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireCreateIn>(body) };
            let Some((name, _)) = split_cstr(&body[size_of::<WireCreateIn>()..]) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.create(
                hdr.nodeid,
                OsStr::from_bytes(name),
                arg.mode,
                arg.umask,
                arg.flags,
                hdr.pid,
            ) {
                Ok(out) => {
                    let resp = WireCreateOut {
                        entry: make_entry_out(&out.attr, ENTRY_TTL),
                        open: WireOpenOut {
                            fh: out.fh,
                            open_flags: 0,
                            padding: 0,
                        },
                    };
                    reply_pod(fd, unique, &resp);
                }
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_READ => {
            if body.len() < size_of::<WireReadIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireReadIn>(body) };
            match vfs.read_into(arg.fh, arg.offset, arg.size, scratch) {
                Ok(()) => reply_bytes(fd, unique, scratch),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_WRITE => {
            if body.len() < size_of::<WireWriteIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireWriteIn>(body) };
            let payload_start = size_of::<WireWriteIn>();
            let payload_end = payload_start.saturating_add(arg.size as usize).min(body.len());
            let data = &body[payload_start..payload_end];
            match vfs.write(arg.fh, arg.offset, data, arg.write_flags, hdr.pid) {
                Ok(n) => {
                    let resp = WireWriteOut { size: n, padding: 0 };
                    reply_pod(fd, unique, &resp);
                }
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_FLUSH => {
            if body.len() >= size_of::<WireFlushIn>() {
                let arg = unsafe { read_pod::<WireFlushIn>(body) };
                let _ = vfs.flush(arg.fh);
            }
            reply_ok(fd, unique);
        }
        OP_RELEASE => {
            if body.len() < size_of::<WireReleaseIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireReleaseIn>(body) };
            match vfs.release(arg.fh, hdr.pid) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_FSYNC => {
            if body.len() < size_of::<WireFsyncIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireFsyncIn>(body) };
            let datasync = (arg.fsync_flags & FUSE_FSYNC_FDATASYNC) != 0;
            match vfs.fsync(arg.fh, datasync, hdr.pid) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_OPENDIR => match vfs.opendir(hdr.nodeid) {
            Ok(out) => {
                let resp = WireOpenOut {
                    fh: out.fh,
                    open_flags: consts::FOPEN_CACHE_DIR | consts::FOPEN_KEEP_CACHE,
                    padding: 0,
                };
                reply_pod(fd, unique, &resp);
            }
            Err(e) => reply_err(fd, unique, errno_of(&e)),
        },
        OP_READDIR => {
            if body.len() < size_of::<WireReadIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireReadIn>(body) };
            let max_bytes = arg.size as usize;
            match vfs.readdir(arg.fh, arg.offset) {
                Ok(entries) => {
                    let hdr_len = size_of::<WireOutHeader>();
                    scratch.clear();
                    scratch.resize(hdr_len, 0);
                    for e in entries {
                        let name_bytes = e.name.as_bytes();
                        let ent_len = align8(size_of::<WireDirent>() + name_bytes.len());
                        if (scratch.len() - hdr_len) + ent_len > max_bytes {
                            break;
                        }
                        let dirent = WireDirent {
                            ino: e.ino,
                            off: e.offset,
                            namelen: name_bytes.len() as u32,
                            typ: kind_to_dt(e.kind),
                        };
                        push_pod(scratch, &dirent);
                        scratch.extend_from_slice(name_bytes);
                        let pad = ent_len - size_of::<WireDirent>() - name_bytes.len();
                        scratch.resize(scratch.len() + pad, 0);
                    }
                    send_prefixed_reply(fd, unique, scratch);
                }
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_READDIRPLUS => {
            if body.len() < size_of::<WireReadIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireReadIn>(body) };
            handle_readdirplus(fd, vfs, unique, arg.fh, arg.offset, arg.size as usize, scratch);
        }
        OP_RELEASEDIR => {
            if body.len() < size_of::<WireReleaseIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireReleaseIn>(body) };
            match vfs.releasedir(hdr.nodeid, arg.fh) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_FSYNCDIR => {
            if body.len() < size_of::<WireFsyncIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireFsyncIn>(body) };
            let datasync = (arg.fsync_flags & FUSE_FSYNC_FDATASYNC) != 0;
            match vfs.fsyncdir(hdr.nodeid, datasync) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_STATFS => match vfs.statfs() {
            Ok(s) => {
                let resp = WireKstatfs {
                    blocks: s.blocks,
                    bfree: s.bfree,
                    bavail: s.bavail,
                    files: s.files,
                    ffree: s.ffree,
                    bsize: s.bsize,
                    namelen: s.namelen,
                    frsize: s.frsize,
                    padding: 0,
                    spare: [0; 6],
                };
                reply_pod(fd, unique, &resp);
            }
            Err(e) => reply_err(fd, unique, errno_of(&e)),
        },
        OP_ACCESS => {
            if body.len() < size_of::<WireAccessIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireAccessIn>(body) };
            match vfs.access(hdr.nodeid, arg.mask) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_SETXATTR => {
            if body.len() < size_of::<WireSetxattrIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireSetxattrIn>(body) };
            let Some((name, rest)) = split_cstr(&body[size_of::<WireSetxattrIn>()..]) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            let val = &rest[..rest.len().min(arg.size as usize)];
            match vfs.setxattr(hdr.nodeid, OsStr::from_bytes(name), val, arg.flags) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_GETXATTR => {
            if body.len() < size_of::<WireGetxattrIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireGetxattrIn>(body) };
            let Some((name, _)) = split_cstr(&body[size_of::<WireGetxattrIn>()..]) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.getxattr(hdr.nodeid, OsStr::from_bytes(name), arg.size) {
                Ok(XattrOut::Size(n)) => {
                    reply_pod(fd, unique, &WireGetxattrOut { size: n, padding: 0 });
                }
                Ok(XattrOut::Data(data)) => reply_bytes(fd, unique, &data),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_LISTXATTR => {
            if body.len() < size_of::<WireGetxattrIn>() {
                reply_err(fd, unique, libc::EINVAL);
                return;
            }
            let arg = unsafe { read_pod::<WireGetxattrIn>(body) };
            match vfs.listxattr(hdr.nodeid, arg.size) {
                Ok(XattrOut::Size(n)) => {
                    reply_pod(fd, unique, &WireGetxattrOut { size: n, padding: 0 });
                }
                Ok(XattrOut::Data(data)) => reply_bytes(fd, unique, &data),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_REMOVEXATTR => {
            let Some((name, _)) = split_cstr(body) else {
                reply_err(fd, unique, libc::EINVAL);
                return;
            };
            match vfs.removexattr(hdr.nodeid, OsStr::from_bytes(name)) {
                Ok(()) => reply_ok(fd, unique),
                Err(e) => reply_err(fd, unique, errno_of(&e)),
            }
        }
        OP_INTERRUPT => {
            // No reply for INTERRUPT.
        }
        OP_DESTROY => {
            reply_ok(fd, unique);
        }
        _ => {
            reply_err(fd, unique, libc::ENOSYS);
        }
    }
}

fn handle_readdirplus(
    fd: RawFd,
    vfs: &FuseVfs,
    unique: u64,
    fh: u64,
    offset: i64,
    max_bytes: usize,
    scratch: &mut Vec<u8>,
) {
    vfs.record_readdirplus_metric();
    let items = match vfs.readdirplus_batch(fh, offset, max_bytes, size_of::<WireDirentPlus>()) {
        Ok(items) => items,
        Err(e) => {
            reply_err(fd, unique, errno_of(&e));
            return;
        }
    };
    let hdr_len = size_of::<WireOutHeader>();
    scratch.clear();
    scratch.resize(hdr_len, 0);
    for item in items {
        match item {
            ReaddirPlusItem::Dot { name, off } => {
                let name_bytes = name.as_bytes();
                let ent_len = align8(size_of::<WireDirentPlus>() + name_bytes.len());
                let mut entry_out = make_negative_entry_out(Duration::ZERO);
                entry_out.attr.mode = libc::S_IFDIR as u32;
                let plus = WireDirentPlus {
                    entry_out,
                    dirent: WireDirent {
                        ino: 0,
                        off,
                        namelen: name_bytes.len() as u32,
                        typ: libc::DT_DIR as u32,
                    },
                };
                push_pod(scratch, &plus);
                scratch.extend_from_slice(name_bytes);
                let pad = ent_len - size_of::<WireDirentPlus>() - name_bytes.len();
                scratch.resize(scratch.len() + pad, 0);
            }
            ReaddirPlusItem::Entry {
                nodeid,
                name,
                off,
                stat,
            } => {
                let name_bytes = name.as_bytes();
                let ent_len = align8(size_of::<WireDirentPlus>() + name_bytes.len());
                let kind = NodeKind::from_mode(stat.st_mode);
                let plus = WireDirentPlus {
                    entry_out: make_entry_out_from_stat(nodeid, &stat, ENTRY_TTL),
                    dirent: WireDirent {
                        ino: nodeid,
                        off,
                        namelen: name_bytes.len() as u32,
                        typ: kind_to_dt(kind),
                    },
                };
                push_pod(scratch, &plus);
                scratch.extend_from_slice(name_bytes);
                let pad = ent_len - size_of::<WireDirentPlus>() - name_bytes.len();
                scratch.resize(scratch.len() + pad, 0);
            }
        }
    }
    send_prefixed_reply(fd, unique, scratch);
}

// ----------------------------------------------------------------------
// Low-level wire helpers
// ----------------------------------------------------------------------

fn read_dev_fuse(fd: RawFd, buf: &mut [u8]) -> io::Result<usize> {
    let rc = unsafe { libc::read(fd, buf.as_mut_ptr() as *mut libc::c_void, buf.len()) };
    if rc < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(rc as usize)
    }
}

unsafe fn read_pod<T: Copy>(buf: &[u8]) -> T {
    debug_assert!(buf.len() >= size_of::<T>());
    unsafe { std::ptr::read_unaligned(buf.as_ptr() as *const T) }
}

fn as_bytes<T: Copy>(val: &T) -> &[u8] {
    unsafe { std::slice::from_raw_parts(val as *const T as *const u8, size_of::<T>()) }
}

fn push_pod<T: Copy>(dst: &mut Vec<u8>, val: &T) {
    dst.extend_from_slice(as_bytes(val));
}

fn send_bytes(fd: RawFd, data: &[u8]) {
    let rc = unsafe { libc::write(fd, data.as_ptr() as *const libc::c_void, data.len()) };
    if rc < 0 {
        let e = io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ENOENT) && e.raw_os_error() != Some(libc::ENODEV) {
            debug!(errno = e.raw_os_error(), "fuse write failed");
        }
    }
}

fn send_prefixed_reply(fd: RawFd, unique: u64, buf: &mut [u8]) {
    debug_assert!(buf.len() >= size_of::<WireOutHeader>());
    let hdr = WireOutHeader {
        len: buf.len() as u32,
        error: 0,
        unique,
    };
    buf[..size_of::<WireOutHeader>()].copy_from_slice(as_bytes(&hdr));
    send_bytes(fd, buf);
}

fn send_iov(fd: RawFd, iovs: &[libc::iovec]) {
    let rc = unsafe { libc::writev(fd, iovs.as_ptr(), iovs.len() as libc::c_int) };
    if rc < 0 {
        let e = io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ENOENT) && e.raw_os_error() != Some(libc::ENODEV) {
            debug!(errno = e.raw_os_error(), "fuse writev failed");
        }
    }
}

fn reply_ok(fd: RawFd, unique: u64) {
    let hdr = WireOutHeader {
        len: size_of::<WireOutHeader>() as u32,
        error: 0,
        unique,
    };
    send_bytes(fd, as_bytes(&hdr));
}

fn reply_err(fd: RawFd, unique: u64, errno: libc::c_int) {
    let hdr = WireOutHeader {
        len: size_of::<WireOutHeader>() as u32,
        error: -errno.abs(),
        unique,
    };
    send_bytes(fd, as_bytes(&hdr));
}

fn reply_pod<T: Copy>(fd: RawFd, unique: u64, body: &T) {
    #[repr(C)]
    struct Combined<T: Copy> {
        hdr: WireOutHeader,
        body: T,
    }
    let total = size_of::<WireOutHeader>() + size_of::<T>();
    if size_of::<Combined<T>>() == total {
        let msg = Combined {
            hdr: WireOutHeader {
                len: total as u32,
                error: 0,
                unique,
            },
            body: *body,
        };
        let bytes = unsafe {
            std::slice::from_raw_parts(&msg as *const Combined<T> as *const u8, total)
        };
        send_bytes(fd, bytes);
        return;
    }
    let hdr = WireOutHeader {
        len: total as u32,
        error: 0,
        unique,
    };
    let hb = as_bytes(&hdr);
    let bb = as_bytes(body);
    let iov = [
        libc::iovec {
            iov_base: hb.as_ptr() as *mut libc::c_void,
            iov_len: hb.len(),
        },
        libc::iovec {
            iov_base: bb.as_ptr() as *mut libc::c_void,
            iov_len: bb.len(),
        },
    ];
    send_iov(fd, &iov);
}

fn reply_bytes(fd: RawFd, unique: u64, data: &[u8]) {
    let hdr_len = size_of::<WireOutHeader>();
    let total = hdr_len + data.len();
    let hdr = WireOutHeader {
        len: total as u32,
        error: 0,
        unique,
    };
    let hb = as_bytes(&hdr);
    if data.is_empty() {
        send_bytes(fd, hb);
    } else if total <= 8192 {
        // Coalesce small reads (most source files) into a single `write(2)`
        // to skip kernel `import_iovec` overhead.
        let mut stack = [std::mem::MaybeUninit::<u8>::uninit(); 8192];
        unsafe {
            let ptr = stack.as_mut_ptr() as *mut u8;
            std::ptr::copy_nonoverlapping(hb.as_ptr(), ptr, hdr_len);
            std::ptr::copy_nonoverlapping(data.as_ptr(), ptr.add(hdr_len), data.len());
            send_bytes(fd, std::slice::from_raw_parts(ptr, total));
        }
    } else {
        let iov = [
            libc::iovec {
                iov_base: hb.as_ptr() as *mut libc::c_void,
                iov_len: hb.len(),
            },
            libc::iovec {
                iov_base: data.as_ptr() as *mut libc::c_void,
                iov_len: data.len(),
            },
        ];
        send_iov(fd, &iov);
    }
}

fn split_cstr(buf: &[u8]) -> Option<(&[u8], &[u8])> {
    let nul = buf.iter().position(|&b| b == 0)?;
    Some((&buf[..nul], &buf[nul + 1..]))
}

fn align8(n: usize) -> usize {
    (n + 7) & !7
}

fn errno_of(e: &io::Error) -> libc::c_int {
    e.raw_os_error().unwrap_or(libc::EIO)
}

fn system_time_parts(t: SystemTime) -> (i64, u32) {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => (d.as_secs() as i64, d.subsec_nanos()),
        Err(_) => (0, 0),
    }
}

fn wire_time(sec: i64, nsec: u32) -> SystemTime {
    if sec < 0 {
        UNIX_EPOCH
    } else {
        UNIX_EPOCH + Duration::new(sec as u64, nsec)
    }
}

fn kind_to_ifmt(kind: NodeKind) -> u32 {
    match kind {
        NodeKind::Regular => libc::S_IFREG as u32,
        NodeKind::Directory => libc::S_IFDIR as u32,
        NodeKind::Symlink => libc::S_IFLNK as u32,
        NodeKind::Fifo => libc::S_IFIFO as u32,
        NodeKind::CharDevice => libc::S_IFCHR as u32,
        NodeKind::BlockDevice => libc::S_IFBLK as u32,
        NodeKind::Socket => libc::S_IFSOCK as u32,
    }
}

fn kind_to_dt(kind: NodeKind) -> u32 {
    match kind {
        NodeKind::Regular => libc::DT_REG as u32,
        NodeKind::Directory => libc::DT_DIR as u32,
        NodeKind::Symlink => libc::DT_LNK as u32,
        NodeKind::Fifo => libc::DT_FIFO as u32,
        NodeKind::CharDevice => libc::DT_CHR as u32,
        NodeKind::BlockDevice => libc::DT_BLK as u32,
        NodeKind::Socket => libc::DT_SOCK as u32,
    }
}

fn fuse_attr_to_wire(attr: &FuseAttr) -> WireAttr {
    let (atime, atimensec) = system_time_parts(attr.atime);
    let (mtime, mtimensec) = system_time_parts(attr.mtime);
    let (ctime, ctimensec) = system_time_parts(attr.ctime);
    WireAttr {
        ino: attr.ino,
        size: attr.size,
        blocks: attr.blocks,
        atime,
        mtime,
        ctime,
        atimensec,
        mtimensec,
        ctimensec,
        mode: kind_to_ifmt(attr.kind) | (attr.perm as u32 & 0o7777),
        nlink: attr.nlink,
        uid: attr.uid,
        gid: attr.gid,
        rdev: attr.rdev,
        blksize: attr.blksize,
        padding: 0,
    }
}

fn make_entry_out(attr: &FuseAttr, ttl: Duration) -> WireEntryOut {
    WireEntryOut {
        nodeid: attr.ino,
        generation: 0,
        entry_valid: ttl.as_secs(),
        attr_valid: ttl.as_secs(),
        entry_valid_nsec: ttl.subsec_nanos(),
        attr_valid_nsec: ttl.subsec_nanos(),
        attr: fuse_attr_to_wire(attr),
    }
}

/// Build `WireEntryOut` directly from `libc::stat` without intermediate
/// `SystemTime` conversions (hot path for `READDIRPLUS`).
fn make_entry_out_from_stat(nodeid: u64, st: &libc::stat, ttl: Duration) -> WireEntryOut {
    let clamp_sec = |s: i64| if s < 0 { 0 } else { s };
    let clamp_nsec = |s: i64, ns: i64| if s < 0 { 0 } else { ns.max(0) as u32 };
    WireEntryOut {
        nodeid,
        generation: 0,
        entry_valid: ttl.as_secs(),
        attr_valid: ttl.as_secs(),
        entry_valid_nsec: ttl.subsec_nanos(),
        attr_valid_nsec: ttl.subsec_nanos(),
        attr: WireAttr {
            ino: nodeid,
            size: st.st_size as u64,
            blocks: st.st_blocks as u64,
            atime: clamp_sec(st.st_atime),
            mtime: clamp_sec(st.st_mtime),
            ctime: clamp_sec(st.st_ctime),
            atimensec: clamp_nsec(st.st_atime, st.st_atime_nsec),
            mtimensec: clamp_nsec(st.st_mtime, st.st_mtime_nsec),
            ctimensec: clamp_nsec(st.st_ctime, st.st_ctime_nsec),
            mode: st.st_mode,
            nlink: st.st_nlink as u32,
            uid: st.st_uid,
            gid: st.st_gid,
            rdev: st.st_rdev as u32,
            blksize: st.st_blksize as u32,
            padding: 0,
        },
    }
}

fn make_negative_entry_out(ttl: Duration) -> WireEntryOut {
    let mut attr: WireAttr = unsafe { zeroed() };
    attr.mode = libc::S_IFREG as u32;
    WireEntryOut {
        nodeid: 0,
        generation: 0,
        entry_valid: ttl.as_secs(),
        attr_valid: ttl.as_secs(),
        entry_valid_nsec: ttl.subsec_nanos(),
        attr_valid_nsec: ttl.subsec_nanos(),
        attr,
    }
}
