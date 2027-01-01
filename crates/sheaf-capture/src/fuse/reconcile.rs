//! Backing-tree reconciliation and the background service loop.
//!
//! Linux has no `inotify_add_watch` on a dirfd and paths under `root`
//! resolve into the mount, so the backing tree cannot be watched by its
//! normal path (§4.2). Tier F therefore reconciles periodically and
//! on demand through `openat(dirfd, …)`: anything found that the daemon
//! did not itself change is drift, captured as an observation (actor
//! `offline`, §4.1). The daemon's own writes are excluded because every
//! through-the-mount operation updates the observed state synchronously;
//! only changes invisible to the backend surface as drift.
//!
//! The walk never follows symlinks (directories are opened with
//! `O_NOFOLLOW`) and skips hard-ignored subtrees (`.git`, `.sheaf`), which
//! remain hard-ignored for capture (§4.3) while passing through safely.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use fuser::Notifier;
use tracing::{debug, warn};

use crate::classifier::{Classifier, PathClass};
use crate::{CaptureEvent, CaptureMeta, Provenance};

use super::backing::{Backing, is_hard_ignored};
use super::inodes::{InoKey, NodeKind, Observed, Projection, hash_image};
use super::save::{CaptureBoundary, FuseState, PendingObs};

/// Batch size for unlocked import inode registration and image reads so
/// `Mutex<FuseState>` is only held for microseconds at a time during initial
/// mount import (never stalling live `git status` / `rg` requests).
const IMPORT_BATCH: usize = 32;

/// Walk the backing tree completely outside `Mutex<FuseState>`, using per-dir
/// `openat(O_DIRECTORY|O_NOFOLLOW)` + `getdents64` + `fstatat(dir_fd, name)`.
/// Also returns up to 256 opened directory fds keyed by `(path, dev, ino)` so
/// `FastInode` entries built during import immediately have `parent_dir_fd`
/// for zero-alloc single-component `stat_in_dir_cstr`.
fn walk_backing_unlocked(
    backing: &Backing,
    stop: &AtomicBool,
    classifier: &Classifier,
    max_volatile_file_bytes: u64,
) -> std::io::Result<(Vec<WalkEntry>, bool, Vec<(PathBuf, InoKey, Arc<std::os::fd::OwnedFd>)>)> {
    let mut stack: Vec<PathBuf> = vec![PathBuf::new()];
    let mut entries = Vec::new();
    let mut dir_fds: Vec<(PathBuf, InoKey, Arc<std::os::fd::OwnedFd>)> = Vec::new();
    let mut complete = true;
    while let Some(dir) = stack.pop() {
        if stop.load(Ordering::Relaxed) {
            complete = false;
            break;
        }
        let dir_fd = match backing.open_file(
            &dir,
            libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0,
        ) {
            Ok(fd) => Arc::new(fd),
            Err(e) => {
                debug!(errno = e.raw_os_error(), "walk open dir failed");
                continue;
            }
        };
        let raw = match Backing::listdir_fd(&dir_fd) {
            Ok(e) => e,
            Err(e) => {
                debug!(errno = e.raw_os_error(), "walk listdir failed for directory");
                continue;
            }
        };
        if !dir.as_os_str().is_empty() && dir_fds.len() < 256 {
            let mut ds: libc::stat = unsafe { std::mem::zeroed() };
            use std::os::fd::AsRawFd;
            if unsafe { libc::fstat(dir_fd.as_raw_fd(), &mut ds) } == 0 {
                dir_fds.push((dir.clone(), (ds.st_dev as u64, ds.st_ino), dir_fd.clone()));
            }
        }
        let dir_abs = if dir.as_os_str().is_empty() {
            classifier.root().to_path_buf()
        } else {
            classifier.root().join(&dir)
        };
        let dir_ctx = classifier.dir_context(&dir_abs);
        for e in raw {
            if e.name == "." || e.name == ".." {
                continue;
            }
            if is_hard_ignored(&e.name) {
                continue;
            }
            let st = match Backing::stat_in_dir(&dir_fd, &e.name) {
                Ok(s) => s,
                // Transient (racing create/unlink): skip this entry.
                Err(_) => continue,
            };
            let path = FuseState::join_name(&dir, &e.name);
            let kind = NodeKind::from_mode(st.st_mode);
            let observed = Observed::from_stat(&st);
            let is_dir = kind == NodeKind::Directory;
            // Skip hard-ignored subtrees and git-ignored heavy trees
            // (`volatile.exclude`, e.g. `target/`, `node_modules/`), as well
            // as oversized volatile files (> `max_volatile_file_bytes`): they
            // never receive Sheets or recovery-ring entries (§4.3).
            let class = dir_ctx.classify_child(&e.name, is_dir);
            match class {
                PathClass::HardIgnored => continue,
                PathClass::Volatile => {
                    if classifier.ring_excluded(&path)
                        || (!is_dir && observed.size > max_volatile_file_bytes)
                    {
                        continue;
                    }
                }
                PathClass::Tracked | PathClass::Litter => {}
            }
            if is_dir {
                stack.push(path.clone());
            }
            entries.push(WalkEntry {
                path,
                observed,
                kind,
                mode: st.st_mode,
            });
        }
    }
    Ok((entries, complete, dir_fds))
}

/// One inode discovered by a walk that had no record yet.
#[derive(Debug)]
pub struct WalkEntry {
    pub path: PathBuf,
    pub observed: Observed,
    pub kind: NodeKind,
    pub mode: u32,
}

/// Result of a tree walk.
#[derive(Default)]
pub struct WalkOut {
    /// Inodes with no record at walk time.
    pub entries: Vec<WalkEntry>,
    /// Nodeids whose stat changed since last observation (reconcile).
    pub changed: Vec<u64>,
    /// Known inodes seen at a non-primary, non-extra path (bypass renames
    /// or new hard-link names), resolved after the walk.
    pub moves: Vec<(u64, PathBuf)>,
    /// Paths visited (only meaningful for complete walks).
    pub visited: HashSet<PathBuf>,
    /// False when the walk stopped early (unmount in progress).
    pub complete: bool,
}

#[derive(PartialEq, Eq)]
enum WalkMode {
    Import,
    Reconcile,
}

/// Drift attribution: reconcile-observed changes are `offline` (§4.1).
fn offline_meta() -> CaptureMeta {
    CaptureMeta {
        actor: Some("offline".into()),
        session: None,
        read_base: None,
        op_group: None,
        provenance: Provenance::Unknown,
    }
}

impl FuseState {
    /// Initial import: baseline every non-hard-ignored path and emit import
    /// events (mirrors the watcher's initial reconcile). Runs once, on the
    /// background thread, before any reconcile pass.
    pub fn run_import_pass(&mut self) -> std::io::Result<()> {
        if self.import_done {
            return Ok(());
        }
        let walk_classifier = Classifier::with_pinned_backing_root(self.alias_root(), &self.options);
        let (raw, complete, _dir_fds) = walk_backing_unlocked(
            &self.backing,
            &self.stop,
            &walk_classifier,
            self.options.max_volatile_file_bytes,
        )?;
        let out = self.classify_walk(raw, complete, WalkMode::Import);
        self.finish_import(out.entries);
        self.import_done = true;
        Ok(())
    }

    /// Unlocked initial import used by the background reconcile loop and
    /// `MountHandle::reconcile_now`: performs all directory traversal, file
    /// reads, and BLAKE3 hashing WITHOUT holding `Mutex<FuseState>`, so live
    /// FUSE requests (`lookup`, `open`, `read`) never stall on startup import.
    pub fn run_import_pass_unlocked(state: &Arc<Mutex<FuseState>>) -> std::io::Result<()> {
        let (backing, stop, alias_root, options) = {
            let st = state_lock(state);
            if st.import_done {
                return Ok(());
            }
            (
                st.backing.clone(),
                st.stop.clone(),
                st.alias_root().to_path_buf(),
                st.options.clone(),
            )
        };
        let walk_classifier = Classifier::with_pinned_backing_root(&alias_root, &options);
        let (raw, complete, dir_fds) = walk_backing_unlocked(
            &backing,
            &stop,
            &walk_classifier,
            options.max_volatile_file_bytes,
        )?;
        // Build a fast local lookup of opened dirfds so import reads use
        // single-component `openat(parent_dfd, file_name)` with exact size hint.
        let dir_fd_map: std::collections::HashMap<PathBuf, Arc<std::os::fd::OwnedFd>> = dir_fds
            .iter()
            .map(|(p, _, fd)| (p.clone(), Arc::clone(fd)))
            .collect();
        // Register discovered inodes in small chunks so `Mutex<FuseState>` is
        // never held across thousands of entries while live FUSE requests run.
        let mut to_read: Vec<(u64, PathBuf, Observed, NodeKind, u32)> =
            Vec::with_capacity(raw.len());
        let mut raw_iter = raw.into_iter();
        loop {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let chunk: Vec<WalkEntry> = raw_iter.by_ref().take(IMPORT_BATCH).collect();
            if chunk.is_empty() {
                break;
            }
            let mut st = state_lock(state);
            if st.import_done {
                return Ok(());
            }
            let out = st.classify_walk(chunk, complete, WalkMode::Import);
            for entry in out.entries {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let WalkEntry {
                    path,
                    observed,
                    kind,
                    mode,
                } = entry;
                let nodeid = st.alloc_nodeid(observed.key, kind, mode);
                {
                    let Some(rec) = st.inodes.get_mut(&nodeid) else {
                        continue;
                    };
                    if rec.primary_path.is_none() && !rec.unlinked {
                        rec.primary_path = Some(path.clone());
                    } else if rec.primary_path.as_deref() != Some(path.as_path())
                        && !rec.extra_paths.iter().any(|p| p == &path)
                    {
                        rec.extra_paths.push(path.clone());
                    }
                    rec.observed = Some(observed.clone());
                    rec.mode = mode;
                    rec.kind = kind;
                }
                let rec = st.inodes.get(&nodeid).unwrap();
                if rec.unlinked
                    || !kind.is_content()
                    || st.pending.contains_key(&nodeid)
                    || rec.dirty
                {
                    continue;
                }
                let read_path = rec.primary_path.clone().unwrap_or(path);
                to_read.push((nodeid, read_path, observed, kind, mode));
            }
        }
        // Populate dir_fd_cache before building FastInode entries in Phase 4.
        if !dir_fds.is_empty() {
            let mut st = state_lock(state);
            for (dir_path, key, dfd) in dir_fds {
                if let Some(&dir_nodeid) = st.by_key.get(&key) {
                    st.cache_dir_fd(dir_nodeid, dir_path, dfd);
                }
            }
        }
        // Read + hash outside Mutex<FuseState> in small chunks, committing
        // each chunk under a brief lock.
        for chunk in to_read.chunks(IMPORT_BATCH) {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let mut hashed = Vec::with_capacity(chunk.len());
            for (nodeid, path, observed, kind, mode) in chunk {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let bytes = match kind {
                    NodeKind::Regular => {
                        let parent_dfd = path
                            .parent()
                            .filter(|p| !p.as_os_str().is_empty())
                            .and_then(|p| dir_fd_map.get(p));
                        match (parent_dfd, path.file_name()) {
                            (Some(dfd), Some(name)) => {
                                Backing::read_whole_in_dir(dfd, name, Some(observed.size))
                            }
                            _ => backing.read_whole_with_hint(path, Some(observed.size)),
                        }
                    }
                    NodeKind::Symlink => backing.readlink(path),
                    _ => continue,
                };
                let bytes = match bytes {
                    Ok(b) => b,
                    Err(e) => {
                        debug!(nodeid, errno = e.raw_os_error(), "import image read failed");
                        continue;
                    }
                };
                let hash = hash_image(&bytes);
                let new_proj = Projection {
                    hash,
                    size: bytes.len() as u64,
                    mode: *mode,
                    kind: *kind,
                };
                hashed.push((*nodeid, path.clone(), observed.clone(), *kind, *mode, bytes, new_proj));
            }
            let mut st = state_lock(state);
            for (nodeid, path, observed, kind, mode, bytes, new_proj) in hashed {
                st.apply_import_item(nodeid, path, observed, kind, mode, bytes, new_proj);
            }
        }
        state_lock(state).import_done = true;
        Ok(())
    }

    /// Periodic/on-demand backing reconciliation for bypass writes.
    pub fn run_reconcile_pass(&mut self) -> std::io::Result<()> {
        if !self.import_done {
            return Ok(());
        }
        let walk_classifier = Classifier::with_pinned_backing_root(self.alias_root(), &self.options);
        let (raw, complete, _dir_fds) = walk_backing_unlocked(
            &self.backing,
            &self.stop,
            &walk_classifier,
            self.options.max_volatile_file_bytes,
        )?;
        let out = self.classify_walk(raw, complete, WalkMode::Reconcile);
        self.finish_reconcile(out);
        Ok(())
    }

    /// Unlocked periodic/on-demand backing reconciliation: performs the
    /// directory walk outside `Mutex<FuseState>` and acquires the lock only
    /// to diff and process detected changes.
    pub fn run_reconcile_pass_unlocked(state: &Arc<Mutex<FuseState>>) -> std::io::Result<()> {
        let (backing, stop, alias_root, options) = {
            let st = state_lock(state);
            if !st.import_done {
                return Ok(());
            }
            (
                st.backing.clone(),
                st.stop.clone(),
                st.alias_root().to_path_buf(),
                st.options.clone(),
            )
        };
        let walk_classifier = Classifier::with_pinned_backing_root(&alias_root, &options);
        let (raw, complete, _dir_fds) = walk_backing_unlocked(
            &backing,
            &stop,
            &walk_classifier,
            options.max_volatile_file_bytes,
        )?;
        let mut st = state_lock(state);
        let out = st.classify_walk(raw, complete, WalkMode::Reconcile);
        st.finish_reconcile(out);
        Ok(())
    }

    fn classify_walk(&mut self, raw: Vec<WalkEntry>, complete: bool, mode: WalkMode) -> WalkOut {
        let mut out = WalkOut {
            complete,
            ..Default::default()
        };
        for entry in raw {
            let key: InoKey = entry.observed.key;
            match self.by_key.get(&key).copied() {
                Some(nodeid) => {
                    out.visited.insert(entry.path.clone());
                    let Some(rec) = self.inodes.get_mut(&nodeid) else {
                        continue;
                    };
                    let is_primary = rec.primary_path.as_deref() == Some(entry.path.as_path());
                    let is_extra = rec.extra_paths.iter().any(|p| *p == entry.path);
                    if !is_primary && !is_extra {
                        out.moves.push((nodeid, entry.path.clone()));
                    }
                    if let Some(prev) = &rec.observed {
                        if prev != &entry.observed {
                            if mode == WalkMode::Reconcile {
                                // Re-verify against the live backing entry under
                                // the lock: the unlocked walk may hold a stale
                                // stat from before a concurrent FUSE write or
                                // unlink.
                                let Ok(live_s) = self.backing.stat(&entry.path, true) else {
                                    continue;
                                };
                                let live_obs = Observed::from_stat(&live_s);
                                if live_obs.key != key || prev == &live_obs {
                                    continue;
                                }
                                let live_kind = NodeKind::from_mode(live_s.st_mode);
                                rec.observed = Some(live_obs);
                                rec.mode = live_s.st_mode;
                                rec.kind = live_kind;
                                rec.verified_clean = None;
                                rec.dirty = true;
                                if live_kind.is_content() && !rec.unlinked {
                                    out.changed.push(nodeid);
                                }
                                self.evict_fast_inode(nodeid);
                            } else {
                                rec.observed = Some(entry.observed.clone());
                                rec.mode = entry.mode;
                                rec.kind = entry.kind;
                                rec.verified_clean = None;
                                rec.dirty = true;
                                self.evict_fast_inode(nodeid);
                            }
                        }
                    } else {
                        rec.observed = Some(entry.observed);
                        rec.mode = entry.mode;
                        rec.kind = entry.kind;
                    }
                }
                None => {
                    out.visited.insert(entry.path.clone());
                    out.entries.push(entry);
                }
            }
        }
        out
    }

    fn apply_import_item(
        &mut self,
        nodeid: u64,
        path: PathBuf,
        observed: Observed,
        kind: NodeKind,
        mode: u32,
        bytes: Vec<u8>,
        new_proj: Projection,
    ) {
        let (emit_path, skip) = match self.inodes.get(&nodeid) {
            Some(rec) => {
                if rec.unlinked || rec.dirty || self.pending.contains_key(&nodeid) {
                    return;
                }
                (
                    rec.primary_path.clone().unwrap_or(path),
                    rec.projection.as_deref() == Some(&new_proj),
                )
            }
            None => return,
        };
        if skip {
            return;
        }
        // If the runtime already seeded an exact matching committed projection
        // from the Store (normal `sheaf up` startup), record it as baseline +
        // verified-clean and skip queueing a redundant no-op Upsert.
        let is_symlink = kind == NodeKind::Symlink;
        let executable = !is_symlink && (mode & 0o111 != 0);
        if let Some((committed, revision)) = self.committed_projection_for(&emit_path) {
            if committed.hash == new_proj.hash
                && committed.size == new_proj.size
                && committed.executable == executable
                && committed.is_symlink == is_symlink
            {
                if let Some(rec) = self.inodes.get_mut(&nodeid) {
                    rec.projection = Some(Box::new(new_proj));
                }
                if !is_symlink {
                    self.record_verified_clean(nodeid, observed, committed, revision, false);
                }
                return;
            }
        }
        self.queue_upsert(
            nodeid,
            emit_path,
            bytes,
            is_symlink,
            mode,
            CaptureMeta {
                actor: None,
                session: None,
                read_base: None,
                op_group: None,
                provenance: Provenance::Unknown,
            },
            new_proj,
        );
    }

    fn finish_import(&mut self, entries: Vec<WalkEntry>) {
        for entry in entries {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            let WalkEntry {
                path,
                observed,
                kind,
                mode,
            } = entry;
            // Re-verify under the lock: a concurrent FUSE unlink/rename may
            // have removed or replaced `path` since the unlocked walk saw it.
            let still_present = self
                .backing
                .stat(&path, true)
                .is_ok_and(|s| (s.st_dev as u64, s.st_ino) == observed.key);
            if !still_present {
                continue;
            }
            let nodeid = self.alloc_nodeid(observed.key, kind, mode);
            {
                let Some(rec) = self.inodes.get_mut(&nodeid) else {
                    continue;
                };
                if rec.primary_path.is_none() && !rec.unlinked {
                    rec.primary_path = Some(path.clone());
                }
                rec.observed = Some(observed.clone());
                rec.mode = mode;
                rec.kind = kind;
            }
            // A through-the-mount pipeline already owns this inode's first
            // save (pending settle observation or pending trigger capture),
            // or the entry is gone/contentless: baseline only.
            {
                let rec = self.inodes.get(&nodeid).unwrap();
                if rec.unlinked
                    || !kind.is_content()
                    || self.pending.contains_key(&nodeid)
                    || rec.dirty
                {
                    continue;
                }
            }
            let bytes = match self.read_image(nodeid) {
                Ok(b) => b,
                Err(e) => {
                    debug!(nodeid, errno = e.raw_os_error(), "import image read failed");
                    continue;
                }
            };
            let new_proj = Projection {
                hash: hash_image(&bytes),
                size: bytes.len() as u64,
                mode,
                kind,
            };
            self.apply_import_item(nodeid, path, observed, kind, mode, bytes, new_proj);
        }
    }

    fn finish_reconcile(&mut self, out: WalkOut) {
        // 1. Drift captures for changed inodes (bypass writes, §4.2).
        for nodeid in out.changed {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            // An external revision bump stales every episode on the path
            // (§4.6): retained, never cleared — later saves Hint with the
            // earliest retained mask.
            self.note_external_change(nodeid, None);
            let path = self
                .rec_of(nodeid)
                .and_then(|r| r.primary_path.clone());
            if let Err(e) = self.capture_inode(nodeid, None, CaptureBoundary::Deadline, true) {
                warn!(nodeid, errno = e.raw_os_error(), "drift capture failed; queued for retry");
            }
            if let Some(p) = &path {
                self.invalidate_path(p);
            }
        }
        if !out.complete {
            // Partial walk: no removal/move/new conclusions.
            return;
        }

        // 2. Removals: records whose primary path was not visited.
        self.refresh_classifier_rules();
        let mut removed: Vec<(u64, PathBuf)> = Vec::new();
        for (nodeid, rec) in &self.inodes {
            if *nodeid == self.root_nodeid {
                continue;
            }
            if let Some(p) = &rec.primary_path {
                if self.skip_capture_for_path_cached(p, rec.kind == NodeKind::Directory, None) {
                    // Hard-ignored and git-ignored ring-excluded records are
                    // skipped by the walk (§4.3); never re-stat or emit
                    // removals for them.
                    continue;
                }
                if !out.visited.contains(p) && !rec.unlinked {
                    // The unlocked walk may have passed this parent directory
                    // before a concurrent FUSE mkdir/create/rename populated
                    // `p`. Re-verify against the backing tree under the lock
                    // before declaring a bypass removal.
                    let still_live = self
                        .backing
                        .stat(p, true)
                        .is_ok_and(|s| (s.st_dev as u64, s.st_ino) == rec.key);
                    if !still_live {
                        removed.push((*nodeid, p.clone()));
                    }
                }
            }
        }
        let removed_nodes: HashSet<u64> = removed.iter().map(|(n, _)| *n).collect();

        // 3. Moves: bypass renames of tracked inodes / new hard-link names.
        enum MoveAction {
            ReInstate,
            Rename(PathBuf),
            Extra,
        }
        let mut handled_by_move: HashSet<u64> = HashSet::new();
        for (nodeid, new_path) in out.moves {
            let action = {
                let Some(rec_key) = self.inodes.get(&nodeid).map(|r| r.key) else {
                    continue;
                };
                // Re-verify under the lock: a concurrent FUSE rename or unlink
                // may have moved `nodeid` away from `new_path` since the walk.
                let still_at_new = self
                    .backing
                    .stat(&new_path, true)
                    .is_ok_and(|s| (s.st_dev as u64, s.st_ino) == rec_key);
                if !still_at_new {
                    continue;
                }
                let Some(rec) = self.inodes.get_mut(&nodeid) else {
                    continue;
                };
                if rec.extra_paths.iter().any(|p| *p == new_path) {
                    continue;
                }
                if rec.unlinked {
                    // Pathless inode reappeared at a path: re-instate.
                    rec.primary_path = Some(new_path.clone());
                    rec.unlinked = false;
                    MoveAction::ReInstate
                } else if removed_nodes.contains(&nodeid) {
                    // Bypass rename of a tracked inode: inode identity pairs
                    // the vanished old path with the new one.
                    let old_path = rec.primary_path.clone().unwrap_or_default();
                    rec.primary_path = Some(new_path.clone());
                    rec.verified_clean = None;
                    MoveAction::Rename(old_path)
                } else {
                    // Old path still exists: extra hard-link name.
                    rec.extra_paths.push(new_path.clone());
                    MoveAction::Extra
                }
            };
            match action {
                MoveAction::ReInstate => {
                    // First observation via the settle pipeline.
                    let due = Instant::now() + Duration::from_millis(self.options.settle_ms);
                    self.pending.insert(nodeid, PendingObs { due, drift: true });
                    self.invalidate_path(&new_path);
                    handled_by_move.insert(nodeid);
                }
                MoveAction::Rename(old_path) => {
                    self.evict_fast_inode(nodeid);
                    self.evict_dir_fd(nodeid);
                    let event = CaptureEvent::Rename {
                        from: old_path.clone(),
                        to: new_path.clone(),
                        meta: offline_meta(),
                    };
                    if let Err(e) = self.emit_structural(&event) {
                        warn!(errno = e.raw_os_error(), "bypass rename capture failed");
                    }
                    self.invalidate_path(&old_path);
                    self.invalidate_path(&new_path);
                    handled_by_move.insert(nodeid);
                }
                MoveAction::Extra => {
                    // A new hard-link name on a tracked inode: observe it
                    // as a normal path — never silently baseline a tracked
                    // hardlink name. Classification (volatile ring / litter
                    // grace / hard-ignore) applies inside queue_upsert.
                    if let Some(kind) = self.rec_of(nodeid).map(|r| r.kind) {
                        let obs_size = self
                            .rec_of(nodeid)
                            .and_then(|r| r.observed.as_ref())
                            .map(|o| o.size);
                        if kind.is_content()
                            && !self.skip_capture_for_path(&new_path, false, obs_size)
                        {
                            if let Ok(bytes) = self.read_image(nodeid) {
                                let mode = self.rec_of(nodeid).map(|r| r.mode).unwrap_or(0);
                                let new_proj = Projection {
                                    hash: hash_image(&bytes),
                                    size: bytes.len() as u64,
                                    mode,
                                    kind,
                                };
                                self.queue_upsert(
                                    nodeid,
                                    new_path.clone(),
                                    bytes,
                                    kind == NodeKind::Symlink,
                                    mode,
                                    offline_meta(),
                                    new_proj,
                                );
                            }
                        }
                    }
                    self.invalidate_path(&new_path);
                }
            }
        }

        // 4. Unpaired removals.
        for (nodeid, path) in removed {
            if handled_by_move.contains(&nodeid) {
                continue;
            }
            let event = CaptureEvent::Remove {
                path: path.clone(),
                meta: offline_meta(),
            };
            if let Err(e) = self.emit_structural(&event) {
                warn!(errno = e.raw_os_error(), "bypass removal capture failed");
            }
            let rec_key = self.inodes.get(&nodeid).map(|r| r.key);
            let backing = self.backing.clone();
            let became_pathless = if let Some(rec) = self.inodes.get_mut(&nodeid) {
                rec.extra_paths.retain(|p| {
                    p != &path
                        && (out.visited.contains(p)
                            || rec_key.is_some_and(|k| {
                                backing
                                    .stat(p, true)
                                    .is_ok_and(|s| (s.st_dev as u64, s.st_ino) == k)
                            }))
                });
                rec.verified_clean = None;
                if !rec.extra_paths.is_empty() {
                    let next_primary = rec.extra_paths.remove(0);
                    rec.primary_path = Some(next_primary);
                    rec.unlinked = false;
                    false
                } else {
                    rec.primary_path = None;
                    rec.unlinked = true;
                    rec.dirty = false;
                    true
                }
            } else {
                false
            };
            self.evict_fast_inode(nodeid);
            self.evict_dir_fd(nodeid);
            if became_pathless {
                if let Some(key) = self.inodes.get(&nodeid).map(|r| r.key) {
                    if self.by_key.get(&key) == Some(&nodeid) {
                        self.by_key.remove(&key);
                    }
                }
                self.pending.remove(&nodeid);
            }
            self.invalidate_path(&path);
        }

        // 5. New inodes that appeared during the mount.
        for entry in out.entries {
            if self.stop.load(Ordering::Relaxed) {
                break;
            }
            let WalkEntry {
                path,
                observed,
                kind,
                mode,
            } = entry;
            // Re-verify under the lock: a concurrent FUSE unlink/rename may
            // have removed or replaced `path` since the unlocked walk saw it.
            let still_present = self
                .backing
                .stat(&path, true)
                .is_ok_and(|s| (s.st_dev as u64, s.st_ino) == observed.key);
            if !still_present {
                continue;
            }
            let nodeid = self.alloc_nodeid(observed.key, kind, mode);
            if let Some(rec) = self.inodes.get_mut(&nodeid) {
                if rec.primary_path.is_none() {
                    rec.primary_path = Some(path.clone());
                }
                rec.observed = Some(observed.clone());
                rec.mode = mode;
                rec.kind = kind;
            }
            match kind {
                NodeKind::Directory => {
                    let event = CaptureEvent::Mkdir {
                        path: path.clone(),
                        mode,
                        meta: offline_meta(),
                    };
                    if let Err(e) = self.emit_structural(&event) {
                        warn!(errno = e.raw_os_error(), "bypass mkdir capture failed");
                    }
                    self.invalidate_path(&path);
                }
                k if k.is_content() => {
                    // First observation of a bypass-created path: settle
                    // delay gives the (invisible) writer quiescence.
                    let due = Instant::now() + Duration::from_millis(self.options.settle_ms);
                    self.pending.insert(nodeid, PendingObs { due, drift: true });
                }
                // FIFOs/sockets/devices: no event vocabulary in the frozen
                // capture surface; baselined only (documented gap).
                _ => {}
            }
        }

        // 6. Reap dead unlinked inodes (nlookup == 0, no open handles/pending)
        // and exited synthetic `pid:*` read episodes so memory stays bounded.
        self.reap_dead_inodes();
        self.episodes.reap_dead_pid_sessions();
    }

}

/// Lock helper: recover from poisoned locks instead of killing the mount.
pub fn state_lock(state: &Mutex<FuseState>) -> MutexGuard<'_, FuseState> {
    state.lock().unwrap_or_else(|e| e.into_inner())
}

/// The background service loop: import, settle emission, long-open
/// deadlines, retry, and periodic backing reconciliation. Exits on the stop
/// flag or when the FUSE session dies (any unmount path, including a
/// stateless `lazy_unmount` from the supervisor).
pub fn reconcile_loop(
    state: Arc<Mutex<FuseState>>,
    stop: Arc<AtomicBool>,
    session_alive: Arc<AtomicBool>,
    notifier: Notifier,
) {
    {
        let mut st = state_lock(&state);
        st.stop = stop.clone();
        st.notifier = Some(notifier.clone());
    }
    let interval_secs = { state_lock(&state).options.reconcile_interval_s.max(1) };
    let mut next_reconcile = Instant::now() + Duration::from_secs(interval_secs);
    // Exponential backoff + 30 s log rate-limiting for failing outbox drains
    // so a wedged or busy sink never spins at 200 Hz or floods sheafd.log.
    let mut drain_backoff_ms: u64 = 0;
    let mut next_drain_retry: Option<Instant> = None;
    let mut last_drain_warn: Option<Instant> = None;
    let mut suppressed_drain_warns: u64 = 0;
    loop {
        if stop.load(Ordering::Relaxed) || !session_alive.load(Ordering::Relaxed) {
            break;
        }
        if let Err(e) = FuseState::run_import_pass_unlocked(&state) {
            warn!(errno = e.raw_os_error(), "import pass failed");
        }
        {
            let mut st = state_lock(&state);
            if let Err(e) = st.run_settle_pass() {
                warn!(errno = e.raw_os_error(), "settle pass failed");
            }
            if let Err(e) = st.run_deadline_pass() {
                warn!(errno = e.raw_os_error(), "deadline pass failed");
            }
        }
        if Instant::now() >= next_reconcile {
            if let Err(e) = FuseState::run_reconcile_pass_unlocked(&state) {
                warn!(errno = e.raw_os_error(), "reconcile pass failed");
            }
            let interval = state_lock(&state).options.reconcile_interval_s.max(1);
            next_reconcile = Instant::now() + Duration::from_secs(interval);
        }
        // Deliver queued observations with no state lock held across sink
        // calls: the durable store commit may need filesystem responses to
        // finish, and those responses must not block on the commit.
        let now = Instant::now();
        if next_drain_retry.is_none_or(|t| now >= t) {
            match FuseState::drain(&state) {
                Ok(()) => {
                    drain_backoff_ms = 0;
                    next_drain_retry = None;
                    last_drain_warn = None;
                    suppressed_drain_warns = 0;
                }
                Err(e) => {
                    drain_backoff_ms = if drain_backoff_ms == 0 {
                        50
                    } else {
                        (drain_backoff_ms.saturating_mul(2)).min(5_000)
                    };
                    next_drain_retry = Some(now + Duration::from_millis(drain_backoff_ms));
                    let should_log = match last_drain_warn {
                        Some(prev) if now.duration_since(prev) < Duration::from_secs(30) => {
                            suppressed_drain_warns = suppressed_drain_warns.saturating_add(1);
                            false
                        }
                        _ => {
                            last_drain_warn = Some(now);
                            true
                        }
                    };
                    if should_log {
                        let suppressed = std::mem::take(&mut suppressed_drain_warns);
                        warn!(
                            errno = e.raw_os_error(),
                            backoff_ms = drain_backoff_ms,
                            suppressed,
                            "outbox drain failed; retained for retry"
                        );
                    }
                }
            }
        }
        // Flush queued kernel-cache invalidations (lock-free sends; see
        // [`FuseState::flush_invalidations`] for why they are never sent
        // from inside request handling).
        FuseState::flush_invalidations(&state);
        let (sleep_for, wake);
        {
            let st = state_lock(&state);
            let mut next = next_reconcile;
            if let Some(d) = st.next_action_deadline() {
                next = next.min(d);
            }
            if let Some(retry_at) = next_drain_retry {
                next = next.min(retry_at);
            }
            sleep_for = next
                .saturating_duration_since(Instant::now())
                .min(Duration::from_secs(1));
            wake = st.delivery_wake.clone();
        }
        // Request handlers queue observations and signal here instead of
        // delivering inline (see `DeliveryWake`).
        wake.wait(sleep_for);
    }
    FuseState::flush_ring(&state, true);
    debug!("reconcile loop stopped");
}