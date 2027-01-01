//! Open file handle table.
//!
//! Every through-the-mount `open`/`create` reaches the daemon and registers
//! a real backing fd opened relative to the retained dirfd — there are no
//! zero-message opens. Handles carry the per-handle read provenance used by
//! the §4.6 save-cycle decisions (read_seen / wrote / external_change).

use std::collections::HashMap;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::Instant;

use super::provenance::Attribution;

/// A registered open file description.
#[derive(Debug)]
pub struct HandleRec {
    pub fh: u64,
    pub nodeid: u64,
    /// Owned backing fd, or `None` for lazy read-only handles whose open
    /// validated a clean cached page-cache projection via `fstatat` without
    /// opening a backing descriptor yet. [`Arc`] keeps an opened descriptor
    /// alive across unlocked IO so a concurrent release can never recycle it.
    pub fd: Option<Arc<OwnedFd>>,
    /// Raw open flags as delivered by the kernel.
    pub flags: i32,
    pub writable: bool,
    /// A `read()` through this handle observed content (read episode).
    pub read_seen: bool,
    /// A `write()` through this handle landed on the backing file.
    pub wrote: bool,
    /// The backing bytes may have changed while this handle was open
    /// (another handle wrote, truncate, bypass change, materialization):
    /// the handle's view is no longer bound to any read base.
    pub external_change: bool,
    pub opened_at: Instant,
    /// Attribution of the opening process (§4.6 session resolution).
    pub attribution: Attribution,
    /// Directory handle (opendir snapshot) rather than file handle.
    pub is_dir: bool,
    /// The exact committed typed projection fingerprint the handle was
    /// actually served and verified at its first valid read (§4.6 served-
    /// generation proof): bound only when the bytes RETURNED in that read
    /// matched the committed fingerprint exactly. Subsequent reads
    /// validate against this original fingerprint; a mismatch marks the
    /// handle ambiguous, never refreshing the binding.
    pub served_projection: Option<super::CommittedProjection>,
    /// The served-generation check ran for this handle (recorded or
    /// refused): it is never retried, so a probe can never bless.
    pub served_checked: bool,
}

impl HandleRec {
    /// Snapshot of the fields the save-cycle decisions need, taken before
    /// the handle is removed from the table (release).
    pub fn snapshot(&self) -> HandleSnapshot {
        HandleSnapshot {
            writable: self.writable,
            read_seen: self.read_seen,
            wrote: self.wrote,
            external_change: self.external_change,
            attribution: self.attribution.clone(),
            served_projection: self.served_projection.clone(),
        }
    }
}

/// Handle evidence for provenance decisions, detached from the table.
#[derive(Clone, Debug)]
pub struct HandleSnapshot {
    pub writable: bool,
    pub read_seen: bool,
    pub wrote: bool,
    pub external_change: bool,
    pub attribution: Attribution,
    /// The committed fingerprint actually served and verified to this
    /// handle at its first valid read, when bound.
    pub served_projection: Option<super::CommittedProjection>,
}

pub struct HandleTable {
    handles: HashMap<u64, HandleRec>,
    next_fh: u64,
}

impl HandleTable {
    pub fn new() -> Self {
        Self {
            handles: HashMap::new(),
            // fh 0 is a valid FUSE file handle; start at 1 anyway so a
            // missing handle never aliases a legitimate one.
            next_fh: 1,
        }
    }

    pub fn insert(&mut self, mut rec: HandleRec) -> u64 {
        let fh = self.next_fh;
        self.next_fh = self.next_fh.wrapping_add(1).max(1);
        rec.fh = fh;
        self.handles.insert(fh, rec);
        fh
    }

    pub fn get(&self, fh: u64) -> Option<&HandleRec> {
        self.handles.get(&fh)
    }

    pub fn get_mut(&mut self, fh: u64) -> Option<&mut HandleRec> {
        self.handles.get_mut(&fh)
    }

    pub fn remove(&mut self, fh: u64) -> Option<HandleRec> {
        self.handles.remove(&fh)
    }

    pub fn contains(&self, fh: u64) -> bool {
        self.handles.contains_key(&fh)
    }

    /// Any live handle on `nodeid` (used for pathless-inode I/O).
    pub fn any_on(&self, nodeid: u64) -> Option<&HandleRec> {
        self.handles.values().find(|h| h.nodeid == nodeid)
    }

    /// Any live handle on `nodeid` that holds an opened backing fd.
    pub fn any_fd_on(&self, nodeid: u64) -> Option<Arc<OwnedFd>> {
        self.handles
            .values()
            .find_map(|h| if h.nodeid == nodeid { h.fd.clone() } else { None })
    }

    /// Mark every handle on `nodeid` except `except_fh` as externally
    /// changed (their read base is broken by a mutation elsewhere).
    pub fn mark_external_changes(&mut self, nodeid: u64, except_fh: Option<u64>) {
        for h in self.handles.values_mut() {
            if h.nodeid == nodeid && Some(h.fh) != except_fh {
                h.external_change = true;
            }
        }
    }

    /// Iterate all live handles.
    pub fn values(&self) -> std::collections::hash_map::Values<'_, u64, HandleRec> {
        self.handles.values()
    }

    pub fn len(&self) -> usize {
        self.handles.len()
    }

    pub fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }
}