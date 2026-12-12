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

use crate::{CaptureEvent, CaptureMeta, Provenance};

use super::backing::is_hard_ignored;
use super::inodes::{InoKey, NodeKind, Observed, Projection, hash_image};
use super::save::{CaptureBoundary, FuseState, PendingObs};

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
        let out = self.walk(WalkMode::Import)?;
        self.finish_import(out.entries);
        self.import_done = true;
        Ok(())
    }

    /// Periodic/on-demand backing reconciliation for bypass writes.
    pub fn run_reconcile_pass(&mut self) -> std::io::Result<()> {
        if !self.import_done {
            return Ok(());
        }
        let out = self.walk(WalkMode::Reconcile)?;
        self.finish_reconcile(out);
        Ok(())
    }

    fn walk(&mut self, mode: WalkMode) -> std::io::Result<WalkOut> {
        let mut stack: Vec<PathBuf> = vec![PathBuf::new()];
        let mut out = WalkOut {
            complete: true,
            ..Default::default()
        };
        while let Some(dir) = stack.pop() {
            if self.stop.load(Ordering::Relaxed) {
                out.complete = false;
                break;
            }
            let entries = match self.backing.listdir(&dir) {
                Ok(e) => e,
                Err(e) => {
                    debug!(errno = e.raw_os_error(), "walk listdir failed for directory");
                    continue;
                }
            };
            for e in entries {
                if e.name == "." || e.name == ".." {
                    continue;
                }
                if is_hard_ignored(&e.name) {
                    continue;
                }
                let path = FuseState::join_name(&dir, &e.name);
                let st = match self.backing.stat(&path, true) {
                    Ok(s) => s,
                    // Transient (racing create/unlink): skip this entry.
                    Err(_) => continue,
                };
                let key: InoKey = (st.st_dev as u64, st.st_ino);
                let kind = NodeKind::from_mode(st.st_mode);
                let observed = Observed::from_stat(&st);
                match self.by_key.get(&key).copied() {
                    Some(nodeid) => {
                        out.visited.insert(path.clone());
                        let Some(rec) = self.inodes.get_mut(&nodeid) else {
                            continue;
                        };
                        let is_primary = rec.primary_path.as_deref() == Some(path.as_path());
                        let is_extra = rec.extra_paths.iter().any(|p| *p == path);
                        if !is_primary && !is_extra {
                            out.moves.push((nodeid, path.clone()));
                        }
                        if let Some(prev) = &rec.observed {
                            if prev != &observed {
                                rec.observed = Some(observed.clone());
                                rec.mode = st.st_mode;
                                rec.kind = kind;
                                // Bypass change: the capture trigger needs the
                                // dirty mark (nothing through the mount set it).
                                rec.dirty = true;
                                if mode == WalkMode::Reconcile
                                    && kind.is_content()
                                    && !rec.unlinked
                                {
                                    out.changed.push(nodeid);
                                }
                            }
                        } else {
                            rec.observed = Some(observed);
                            rec.mode = st.st_mode;
                            rec.kind = kind;
                        }
                    }
                    None => {
                        out.visited.insert(path.clone());
                        out.entries.push(WalkEntry {
                            path: path.clone(),
                            observed,
                            kind,
                            mode: st.st_mode,
                        });
                    }
                }
                // Descend into real directories only; symlinks are never
                // followed (containment + git semantics).
                if kind == NodeKind::Directory {
                    stack.push(path);
                }
            }
        }
        Ok(out)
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
            let (emit_path, already) = {
                let rec = self.inodes.get(&nodeid).unwrap();
                (
                    rec.primary_path.clone().unwrap_or(path.clone()),
                    rec.projection.as_ref() == Some(&new_proj),
                )
            };
            if already {
                // A concurrent capture already recorded this exact image.
                continue;
            }
            self.queue_upsert(
                nodeid,
                emit_path,
                bytes,
                kind == NodeKind::Symlink,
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
        let mut removed: Vec<(u64, PathBuf)> = Vec::new();
        for (nodeid, rec) in &self.inodes {
            if *nodeid == self.root_nodeid {
                continue;
            }
            if let Some(p) = &rec.primary_path {
                if Self::path_hard_ignored(p) {
                    // Hard-ignored records are never reconciled or removed
                    // (§4.3); they pass through safely.
                    continue;
                }
                if !out.visited.contains(p) && !rec.unlinked {
                    removed.push((*nodeid, p.clone()));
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
                        if kind.is_content() {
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
            if let Some(rec) = self.inodes.get_mut(&nodeid) {
                rec.primary_path = None;
                rec.unlinked = true;
                rec.dirty = false;
            }
            self.pending.remove(&nodeid);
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
    loop {
        if stop.load(Ordering::Relaxed) || !session_alive.load(Ordering::Relaxed) {
            break;
        }
        {
            let mut st = state_lock(&state);
            if !st.import_done {
                if let Err(e) = st.run_import_pass() {
                    warn!(errno = e.raw_os_error(), "import pass failed");
                }
            }
            if let Err(e) = st.run_settle_pass() {
                warn!(errno = e.raw_os_error(), "settle pass failed");
            }
            if let Err(e) = st.run_deadline_pass() {
                warn!(errno = e.raw_os_error(), "deadline pass failed");
            }
            // Retry delivery happens in the drain below (never across the
            // state lock).
            if Instant::now() >= next_reconcile {
                if let Err(e) = st.run_reconcile_pass() {
                    warn!(errno = e.raw_os_error(), "reconcile pass failed");
                }
                let interval = st.options.reconcile_interval_s.max(1);
                next_reconcile = Instant::now() + Duration::from_secs(interval);
            }
        }
        // Deliver queued observations with no state lock held across sink
        // calls: the durable store commit may need filesystem responses to
        // finish, and those responses must not block on the commit.
        if let Err(e) = FuseState::drain(&state) {
            warn!(errno = e.raw_os_error(), "outbox drain failed; retained for retry");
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
            sleep_for = next
                .saturating_duration_since(Instant::now())
                .min(Duration::from_secs(1));
            wake = st.delivery_wake.clone();
        }
        // Request handlers queue observations and signal here instead of
        // delivering inline (see `DeliveryWake`).
        wake.wait(sleep_for);
    }
    debug!("reconcile loop stopped");
}