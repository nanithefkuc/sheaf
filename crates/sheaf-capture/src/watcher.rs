//! Linux Tier W watcher backend (design §4.1).
//!
//! # Observation model
//!
//! Every non-hard-ignored, non-volatile directory under the root gets an
//! inotify watch. The backend uses **watch-then-scan**: a newly discovered
//! directory is watched *before* its contents are scanned, and kernel-queued
//! events arriving during a scan are processed afterwards against the
//! post-scan state (duplicate work is deduplicated by stat+hash comparison,
//! so no event is lost and none double-captures).
//!
//! * `IN_Q_OVERFLOW` schedules a full reconciliation (stat-tuple comparison,
//!   then content hashes).
//! * File content captures fire on `IN_CLOSE_WRITE` / `IN_MOVED_TO` /
//!   `IN_CREATE` after `settle_ms` (§4.4 Tier W); a rename observed inside
//!   the settle window cancels the pending content capture of its source, so
//!   a temp file never receives an identity.
//! * Renames are paired by inotify cookie. A paired move emits exactly one
//!   [`CaptureEvent::Rename`]; identity decisions (path reuse, tracked
//!   destination precedence, litter destinations) belong to the runtime.
//! * Periodic reconciliation (`reconcile_interval_s`) compares stat tuples
//!   of tracked files and hashes the changed ones — this catches mmap
//!   writers and anything inotify missed.
//! * [`WatcherBackend::mutation_barrier`] is the deterministic quiescence
//!   point: the runtime calls it before planning a mutation; it drains the
//!   event queue, force-flushes the pending pipelines, and fully reconciles.
//!
//! # Error policy
//!
//! I/O failures propagate as `Err` without advancing observed state; the
//! backend never turns an I/O error into absence. When the sink fails, the
//! observation is retained (pending item, pending move, litter entry, or
//! un-acked import/walk position) and replayed before any newer event: no
//! observed image is dropped because the sink failed.
//!
//! # Runtime integration
//!
//! * `WatcherBackend::new` installs watches, scans, and builds observed
//!   state; the first `reconcile`/`poll` with a sink emits the initial
//!   import (`Mkdir` for directories, parents before children, then `Upsert`
//!   for files).
//! * Volatile files are mirrored into the [`RecoveryRing`] the backend owns
//!   (`<root>/.sheaf/volatile/ring`); the runtime reads it for `sheaf
//!   recover` and may purge it. Volatile files produce no capture events
//!   (§4.3: no Sheets).
//! * Emitted events carry [`CaptureMeta`] with unknown provenance; Tier W
//!   attribution is the runtime's job (§4.6 keys, op groups, drift actors).
//! * The runtime MUST serialize access to the store and call
//!   `mutation_barrier` (or `reconcile`) before applying mutations.

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs, io,
    os::fd::{AsRawFd, RawFd},
    os::linux::fs::MetadataExt,
    os::unix::ffi::OsStrExt,
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};

use inotify::{EventMask, EventOwned, Inotify, WatchDescriptor, WatchMask};

use crate::{
    CaptureBackend, CaptureEvent, CaptureMeta, CaptureOptions, CaptureSink,
    classifier::{self, Classifier, PathClass},
    ring::RecoveryRing,
};

/// inotify watch mask for tracked directories: entry lifecycle, metadata,
/// and the self-removal signal. (bitflags 1.x `BitOr` is not const, so this
/// is a function rather than a const.)
fn watch_mask() -> WatchMask {
    WatchMask::CREATE
        | WatchMask::DELETE
        | WatchMask::MOVED_FROM
        | WatchMask::MOVED_TO
        | WatchMask::ATTRIB
        | WatchMask::CLOSE_WRITE
        | WatchMask::MODIFY
        | WatchMask::DELETE_SELF
}

/// inotify read buffer: 64 KiB ≈ thousands of events per read.
const READ_BUF: usize = 64 * 1024;

/// Last observed stat tuple plus content hash for one tracked path.
///
/// `mode` is the raw `st_mode` from `lstat` (file-type bits included); for a
/// symlink the image is the target path's bytes and `hash` covers those
/// bytes.
#[derive(Clone, Debug)]
pub struct ObservedState {
    pub ino: u64,
    pub size: u64,
    pub mode: u32,
    /// `(secs, nanos)`
    pub mtime: (i64, i64),
    /// `(secs, nanos)`
    pub ctime: (i64, i64),
    pub is_symlink: bool,
    pub hash: [u8; 32],
}

impl ObservedState {
    /// The §4.1 stat-tuple check: `(size, mtime, ino, ctime)`.
    fn stat_matches(&self, meta: &fs::Metadata) -> bool {
        self.ino == meta.st_ino()
            && self.size == meta.st_size()
            && self.mtime == (meta.st_mtime(), meta.st_mtime_nsec())
            && self.ctime == (meta.st_ctime(), meta.st_ctime_nsec())
    }

    /// Full observed-image equality (stat tuple plus mode, kind, hash).
    fn same_as(&self, other: &Self) -> bool {
        self.ino == other.ino
            && self.size == other.size
            && self.mode == other.mode
            && self.mtime == other.mtime
            && self.ctime == other.ctime
            && self.is_symlink == other.is_symlink
            && self.hash == other.hash
    }
}

#[derive(Clone, Debug)]
enum PendingKind {
    /// Waiting on settle; at deadline the file image is read and the item
    /// advances to [`PendingKind::ReadyUpsert`].
    AwaitUpsert,
    /// Waiting on settle; at deadline the volatile bytes are read and the
    /// item advances to [`PendingKind::ReadyRing`].
    AwaitRing,
    /// Observed content image awaiting sink acceptance. Retried verbatim —
    /// never re-read — until the sink succeeds: a sink failure retains the
    /// exact image, in order, and observation is not marked delivered
    /// before success.
    ReadyUpsert { state: ObservedState, bytes: Vec<u8> },
    /// Observed volatile bytes awaiting ring acceptance; retried verbatim.
    ReadyRing { bytes: Vec<u8> },
    /// Ready: directory creation with the mode observed at schedule time.
    Mkdir { mode: u32 },
    /// Ready: removal (the path left tracked observation).
    Remove,
}

#[derive(Clone)]
struct Pending {
    deadline: Instant,
    /// Scheduling sequence: monotonic, assigned in observation order. At
    /// equal deadlines, earlier observations emit first — so a `Remove`
    /// always precedes a later re-creation `Upsert` for the same path even
    /// when `settle_ms` is 0.
    seq: u64,
    kind: PendingKind,
}

#[derive(Clone)]
struct PendingMove {
    from: Option<PathBuf>,
    to: Option<PathBuf>,
    deadline: Instant,
}

/// Ordering key for pending work collected in one cycle: deadline first
/// (settle windows and immediate removals), then scheduling sequence, so
/// same-deadline work emits in observation order (a parent `Mkdir` before
/// its children's `Upserts`; children's `Remove`s before their parent
/// directory; a `Remove` before a later re-creation).
fn pending_sort_key(p: &Pending) -> (Instant, u64) {
    (p.deadline, p.seq)
}

/// Linux inotify watcher backend (Tier W, design §4.1).
pub struct WatcherBackend {
    root: PathBuf,
    options: CaptureOptions,
    inotify: Inotify,
    classifier: Classifier,
    ring: RecoveryRing,
    /// repo-relative watched directory → watch descriptor.
    watches: HashMap<PathBuf, WatchDescriptor>,
    /// watch descriptor id → repo-relative directory.
    wd_dirs: HashMap<i32, PathBuf>,
    /// Tracked files/symlinks, repo-relative.
    files: BTreeMap<PathBuf, ObservedState>,
    /// Tracked directories (excluding the root), repo-relative → mode.
    dirs: BTreeMap<PathBuf, u32>,
    /// Scheduled work per path, in scheduling order. A path holds at most
    /// one item per kind (coalesced refreshes), so a `Remove` and a later
    /// re-creation `Upsert` coexist instead of overwriting each other.
    pending: BTreeMap<PathBuf, Vec<Pending>>,
    /// Cookie → in-flight rename pair.
    pending_moves: HashMap<u32, PendingMove>,
    /// Litter paths → first-seen instant (grace start, §4.3).
    litter: HashMap<PathBuf, Instant>,
    /// Directories awaiting a watch-then-scan pass.
    scan_queue: VecDeque<PathBuf>,
    /// `IN_Q_OVERFLOW` / `IN_UNMOUNT` seen; next cycle reconciles fully.
    full_reconcile: bool,
    last_reconcile: Option<Instant>,
    last_root_rules_refresh: Option<Instant>,
    /// The initial import has been emitted to a sink.
    imported: bool,
    /// Monotonic scheduling sequence for pending work.
    next_seq: u64,
}

impl WatcherBackend {
    /// Production constructor: discovers global git excludes, installs
    /// watches before the initial scan, and builds observed state. The first
    /// `reconcile`/`poll` with a sink emits the import.
    ///
    /// Fails when the root does not exist, inotify cannot be initialized,
    /// the watch limit is too low, or a tracked file cannot be read during
    /// the initial scan (the import must see every tracked file; an
    /// unreadable state is never silently dropped).
    pub fn new(root: impl Into<PathBuf>, options: CaptureOptions) -> io::Result<Self> {
        let root = root.into().canonicalize()?;
        let classifier = Classifier::new(&root, &options);
        Self::new_with_classifier(root, options, classifier)
    }

    /// Constructor with an injected classifier (runtimes that share one
    /// classifier with the FUSE backend, or tests that need deterministic
    /// rule sources via [`Classifier::without_global`]).
    pub fn new_with_classifier(
        root: impl Into<PathBuf>,
        options: CaptureOptions,
        classifier: Classifier,
    ) -> io::Result<Self> {
        let root = root.into().canonicalize()?;
        // The classifier matches paths by stripping its own root; a
        // classifier built against a different (e.g. non-canonicalized) root
        // would silently misclassify everything, so refuse the mismatch.
        if classifier.root() != root {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "classifier root {} does not match canonicalized watch root {}",
                    classifier.root().display(),
                    root.display()
                ),
            ));
        }
        let inotify = Inotify::init()?;
        let ring = RecoveryRing::new(ring_dir(&root), &options)?;
        let mut me = Self {
            root,
            options,
            inotify,
            classifier,
            ring,
            watches: HashMap::new(),
            wd_dirs: HashMap::new(),
            files: BTreeMap::new(),
            dirs: BTreeMap::new(),
            pending: BTreeMap::new(),
            pending_moves: HashMap::new(),
            litter: HashMap::new(),
            scan_queue: VecDeque::new(),
            full_reconcile: false,
            last_reconcile: None,
            last_root_rules_refresh: None,
            imported: false,
            next_seq: 0,
        };
        me.initial_scan()?;
        me.check_watch_limit()?;
        Ok(me)
    }

    /// The repo root (canonicalized).
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The options this backend was built with.
    pub fn options(&self) -> &CaptureOptions {
        &self.options
    }

    /// The path classifier in use.
    pub fn classifier(&self) -> &Classifier {
        &self.classifier
    }

    /// Mutable classifier access (rule refreshes outside the normal cycle).
    pub fn classifier_mut(&mut self) -> &mut Classifier {
        &mut self.classifier
    }

    /// The volatile recovery ring (read for `sheaf recover`; purgeable §8).
    pub fn ring(&self) -> &RecoveryRing {
        &self.ring
    }

    /// Mutable ring access (purge, manual mirroring).
    pub fn ring_mut(&mut self) -> &mut RecoveryRing {
        &mut self.ring
    }

    /// Number of installed directory watches.
    pub fn watch_count(&self) -> usize {
        self.watches.len()
    }

    /// Number of unsettled watcher items and in-flight rename pairs.
    pub fn pending_count(&self) -> usize {
        self.pending.values().map(Vec::len).sum::<usize>() + self.pending_moves.len()
    }

    /// Whether the initial import has been emitted.
    pub fn is_imported(&self) -> bool {
        self.imported
    }

    /// Borrowed raw file descriptor of the underlying inotify instance (owned
    /// and closed by [`WatcherBackend`]; useful for readiness polling).
    pub fn inotify_raw_fd(&self) -> RawFd {
        self.inotify.as_raw_fd()
    }

    /// Deterministic mutation barrier (§4.1): drain the event queue,
    /// force-flush pending captures and rename pairing (litter grace is
    /// intentionally *not* shortened), then run a full reconciliation.
    /// After this returns `Ok`, watcher state is fully caught up with the
    /// worktree as of the last kernel event; the runtime may plan its
    /// mutation. Call it before every store mutation, serialized with the
    /// store.
    pub fn mutation_barrier(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        self.fast_queue_barrier(sink)?;
        self.classifier.refresh_dir_rules();
        self.reconcile_walk(sink)?;
        self.ring.flush_all()?;
        self.full_reconcile = false;
        self.last_reconcile = Some(Instant::now());
        Ok(())
    }

    /// Fast queue barrier (Phase B): drain queued OS watcher events, refresh
    /// root rules / note rule changes, emit initial import if not yet
    /// imported, and force-flush pending settles and rename pairings
    /// immediately — **without** running a full `reconcile_walk`.
    ///
    /// How this differs from [`Self::mutation_barrier`]:
    /// * `mutation_barrier` also calls `refresh_dir_rules` and runs a full
    ///   `reconcile_walk` over the entire tree, catching silent writers (such
    ///   as `mmap`) and clearing `full_reconcile` / advancing `last_reconcile`.
    /// * `fast_queue_barrier` skips `reconcile_walk` and preserves
    ///   `full_reconcile` and `last_reconcile`, so any owed tree walk (e.g.
    ///   from `IN_Q_OVERFLOW` or rule changes) stays scheduled for the next
    ///   `reconcile`, `poll`, or `mutation_barrier`.
    ///
    /// Preserves the exact error-retention guarantees: if the sink fails,
    /// `imported` is not marked true and uncommitted observations remain
    /// retained in pending/move/litter state for verbatim retry.
    pub fn fast_queue_barrier(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        self.drain_and_refresh_root_rules()?;
        if !self.imported {
            self.emit_import(sink)?;
            self.imported = true;
        }
        self.process_deadlines(sink, true)?;
        self.ring.flush_all()?;
        Ok(())
    }

    /// Synchronize observed watcher state for a single repo-relative path
    /// after the caller has handled and attributed that path synchronously
    /// (Phase B).
    ///
    /// Drains already-queued OS watcher events, cancels any pending items,
    /// litter grace timers, and move endpoints referencing `rel`, then probes
    /// live filesystem metadata (`symlink_metadata`) and updates `files` /
    /// `dirs` (plus the directory's inotify watch) so a subsequent
    /// `fast_queue_barrier`, `mutation_barrier`, or `reconcile` emits zero
    /// duplicate capture events for this path.
    ///
    /// Empty/root paths and hard-ignored paths (`.git/`, `.sheaf/`, etc.) are
    /// safely ignored (`Ok(())`); paths outside or escaping the watch root
    /// return `InvalidInput`.
    pub fn sync_observed_path(&mut self, rel: &Path) -> io::Result<()> {
        let Some(rel) = normalize_rel_path(&self.root, rel)? else {
            return Ok(());
        };
        if classifier::hard_ignored_rel(&rel) {
            return Ok(());
        }

        self.drain_and_refresh_root_rules()?;

        let abs = self.root.join(&rel);
        if rel.file_name().is_some_and(|n| n == ".gitignore") {
            self.classifier.rule_file_touched(&abs);
            self.note_rule_changes();
        }

        match fs::symlink_metadata(&abs) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.drop_tracked_subtree(&rel);
                Ok(())
            }
            Err(e) => Err(e),
            Ok(meta) => {
                let is_dir = meta.is_dir();
                match self.classifier.classify(&abs, is_dir) {
                    PathClass::Tracked => {
                        if is_dir {
                            self.ensure_fresh_watch(&rel)?;
                            self.cancel_path_pending(&rel);
                            self.files.remove(&rel);
                            self.dirs.insert(rel, meta.st_mode());
                            Ok(())
                        } else {
                            match self.read_image(&rel) {
                                Ok((state, _bytes)) => {
                                    self.drop_tracked_subtree(&rel);
                                    self.files.insert(rel, state);
                                    Ok(())
                                }
                                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                                    self.drop_tracked_subtree(&rel);
                                    Ok(())
                                }
                                Err(e) => Err(e),
                            }
                        }
                    }
                    PathClass::Volatile | PathClass::Litter | PathClass::HardIgnored => {
                        self.drop_tracked_subtree(&rel);
                        Ok(())
                    }
                }
            }
        }
    }

    fn drain_and_refresh_root_rules(&mut self) -> io::Result<()> {
        self.classifier.refresh_root_rules();
        self.last_root_rules_refresh = Some(Instant::now());
        self.drain_events()?;
        self.note_rule_changes();
        Ok(())
    }

    fn drain_and_maybe_refresh_root_rules(&mut self, max_interval: Duration) -> io::Result<()> {
        let should_refresh = self
            .last_root_rules_refresh
            .is_none_or(|last| last.elapsed() >= max_interval);
        if should_refresh {
            self.classifier.refresh_root_rules();
            self.last_root_rules_refresh = Some(Instant::now());
        }
        self.drain_events()?;
        self.note_rule_changes();
        Ok(())
    }

    fn settle(&self) -> Duration {
        Duration::from_millis(self.options.settle_ms)
    }

    /// If the classifier rebuilt its matchers because a rule changed (a root
    /// rule stat change, or a `.gitignore` event), schedule a full
    /// reconciliation so reclassified paths are re-detected on the next
    /// walk. Call after `drain_events` so event-driven rule changes in the
    /// same batch are honored.
    fn note_rule_changes(&mut self) {
        if self.classifier.take_rules_invalidated() {
            self.full_reconcile = true;
        }
    }

    // ------------------------------------------------------------------
    // Initial scan (watch-then-scan; state building only, no emission)
    // ------------------------------------------------------------------

    fn initial_scan(&mut self) -> io::Result<()> {
        self.classifier.note_dir(&self.root);
        self.install_watch(&PathBuf::new())?;
        let mut queue: VecDeque<PathBuf> = VecDeque::new();
        queue.push_back(PathBuf::new());
        while let Some(rel) = queue.pop_front() {
            let abs = self.root.join(&rel);
            let children = read_dir_sorted(&abs)?;
            for (name, meta) in children {
                let child = rel.join(&name);
                if classifier::hard_ignored_rel(&child) {
                    continue;
                }
                let abs_child = self.root.join(&child);
                let class = self.classifier.classify(&abs_child, meta.is_dir());
                match class {
                    PathClass::HardIgnored => continue,
                    PathClass::Litter => {
                        self.litter.entry(child).or_insert_with(Instant::now);
                    }
                    PathClass::Volatile => {
                        // Startup re-scan into the ring (§4.1). Ring-eligible
                        // regular files only; heavy trees and oversized files
                        // are skipped (the ring refuses them anyway).
                        if !meta.is_dir()
                            && meta.len() <= self.options.max_volatile_file_bytes
                            && !self.classifier.ring_excluded(&child)
                        {
                            let bytes = fs::read(&abs_child)?;
                            self.ring.insert(&child, &bytes)?;
                        }
                    }
                    PathClass::Tracked => {
                        if meta.is_dir() {
                            self.install_watch(&child)?;
                            self.dirs.insert(child.clone(), meta.st_mode());
                            queue.push_back(child);
                        } else {
                            let (state, _bytes) = self.read_image(&child)?;
                            self.files.insert(child, state);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// §4.1: fail with an actionable message when the watch limit is too low.
    fn check_watch_limit(&self) -> io::Result<()> {
        let Ok(content) = fs::read_to_string("/proc/sys/fs/inotify/max_user_watches")
        else {
            return Ok(());
        };
        let Ok(limit) = content.trim().parse::<usize>() else {
            return Ok(());
        };
        if self.watches.len() > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "inotify watch limit too low: {} directories to watch but \
                     fs.inotify.max_user_watches = {limit}; raise it (e.g. \
                     sysctl fs.inotify.max_user_watches=524288)",
                    self.watches.len()
                ),
            ));
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Watch bookkeeping
    // ------------------------------------------------------------------

    fn install_watch(&mut self, rel: &Path) -> io::Result<()> {
        if self.watches.contains_key(rel) {
            return Ok(());
        }
        let abs = self.root.join(rel);
        let wd = self.inotify.watches().add(&abs, watch_mask())?;
        let id = wd.get_watch_descriptor_id();
        self.watches.insert(rel.to_path_buf(), wd);
        self.wd_dirs.insert(id, rel.to_path_buf());
        self.classifier.note_dir(&abs);
        Ok(())
    }

    /// Ensure `rel` holds a watch on the directory currently at `&abs`,
    /// replacing a stale descriptor if the directory inode changed.
    fn ensure_fresh_watch(&mut self, rel: &Path) -> io::Result<()> {
        let abs = self.root.join(rel);
        let wd = self.inotify.watches().add(&abs, watch_mask())?;
        let new_id = wd.get_watch_descriptor_id();
        if let Some(old_wd) = self.watches.insert(rel.to_path_buf(), wd) {
            let old_id = old_wd.get_watch_descriptor_id();
            if old_id != new_id
                && self.wd_dirs.get(&old_id).map(PathBuf::as_path) == Some(rel)
            {
                self.wd_dirs.remove(&old_id);
            }
        }
        self.wd_dirs.insert(new_id, rel.to_path_buf());
        self.classifier.note_dir(&abs);
        Ok(())
    }

    /// Best-effort removal of a subtree's watches (the kernel auto-removes
    /// watches for deleted directories; `IN_IGNORED` events reconcile the
    /// maps either way).
    fn unwatch_subtree(&mut self, rel: &Path) {
        let keys: Vec<PathBuf> = self
            .watches
            .keys()
            .filter(|k| k.as_path() == rel || k.starts_with(rel))
            .cloned()
            .collect();
        for k in keys {
            if let Some(wd) = self.watches.remove(&k) {
                let id = wd.get_watch_descriptor_id();
                if let Err(e) = self.inotify.watches().remove(wd) {
                    tracing::debug!(error = %e, "rm_watch failed (watch likely already gone)");
                }
                self.wd_dirs.remove(&id);
            }
        }
    }

    /// Drop one watch's bookkeeping after the kernel removed it
    /// (`IN_IGNORED`): the descriptor maps are the only state to clean.
    fn forget_watch(&mut self, wd_id: i32) {
        if let Some(rel) = self.wd_dirs.remove(&wd_id) {
            self.watches.remove(&rel);
        }
    }

    /// Re-key every map entry under `from` onto `to` after a directory
    /// rename (watch descriptors stay valid: they are inode-bound).
    fn rekey_prefix(&mut self, from: &Path, to: &Path) {
        let mut rekeyed: Vec<(PathBuf, PathBuf)> = Vec::new();
        let keys: Vec<PathBuf> = self
            .watches
            .keys()
            .filter(|k| k.as_path() == from || k.starts_with(from))
            .cloned()
            .collect();
        for k in keys {
            if let Some(wd) = self.watches.remove(&k) {
                let rest = k.strip_prefix(from).unwrap_or(Path::new(""));
                let new_key = if rest.as_os_str().is_empty() {
                    to.to_path_buf()
                } else {
                    to.join(rest)
                };
                self.watches.insert(new_key.clone(), wd);
                rekeyed.push((k, new_key));
            }
        }
        let id_map: HashMap<PathBuf, PathBuf> = rekeyed.into_iter().collect();
        for rel in self.wd_dirs.values_mut() {
            if let Some(new) = id_map.get(rel) {
                *rel = new.clone();
            }
        }
        let dir_keys: Vec<PathBuf> = self
            .dirs
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in dir_keys {
            if let Some(mode) = self.dirs.remove(&k) {
                let new = to.join(k.strip_prefix(from).unwrap_or(Path::new("")));
                self.dirs.insert(new, mode);
            }
        }
        let file_keys: Vec<PathBuf> = self
            .files
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in file_keys {
            if let Some(state) = self.files.remove(&k) {
                let new = to.join(k.strip_prefix(from).unwrap_or(Path::new("")));
                self.files.insert(new, state);
            }
        }
        let pending_keys: Vec<PathBuf> = self
            .pending
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in pending_keys {
            if let Some(p) = self.pending.remove(&k) {
                let new = to.join(k.strip_prefix(from).unwrap_or(Path::new("")));
                self.pending.insert(new, p);
            }
        }
        let litter_keys: Vec<PathBuf> = self
            .litter
            .keys()
            .filter(|k| k.starts_with(from))
            .cloned()
            .collect();
        for k in litter_keys {
            if let Some(t) = self.litter.remove(&k) {
                let new = to.join(k.strip_prefix(from).unwrap_or(Path::new("")));
                self.litter.insert(new, t);
            }
        }
        for q in self.scan_queue.iter_mut() {
            if q.starts_with(from) {
                *q = to.join(q.strip_prefix(from).unwrap_or(Path::new("")));
            }
        }
        for mv in self.pending_moves.values_mut() {
            if let Some(f) = &mut mv.from {
                if f.starts_with(from) {
                    *f = to.join(f.strip_prefix(from).unwrap_or(Path::new("")));
                }
            }
            if let Some(t) = &mut mv.to {
                if t.starts_with(from) {
                    *t = to.join(t.strip_prefix(from).unwrap_or(Path::new("")));
                }
            }
        }
    }
}

impl WatcherBackend {
    // ------------------------------------------------------------------
    // Image reading
    // ------------------------------------------------------------------

    /// Read the full observed image of a tracked path: bytes (file content,
    /// or symlink target bytes), stat tuple, mode, and content hash. Read
    /// failures propagate — the backend never turns an I/O error into
    /// absence.
    fn read_image(&self, rel: &Path) -> io::Result<(ObservedState, Vec<u8>)> {
        let abs = self.root.join(rel);
        let meta = fs::symlink_metadata(&abs)?;
        let (bytes, is_symlink) = if meta.is_symlink() {
            let target = fs::read_link(&abs)?;
            (target.as_os_str().as_bytes().to_vec(), true)
        } else if meta.is_file() {
            (fs::read(&abs)?, false)
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "not a file or symlink: {}",
                    rel.display()
                ),
            ));
        };
        Ok((
            ObservedState {
                ino: meta.st_ino(),
                size: meta.st_size(),
                mode: meta.st_mode(),
                mtime: (meta.st_mtime(), meta.st_mtime_nsec()),
                ctime: (meta.st_ctime(), meta.st_ctime_nsec()),
                is_symlink,
                hash: sheaf_core::blob::hash_bytes(&bytes),
            },
            bytes,
        ))
    }

    // ------------------------------------------------------------------
    // Event pipeline
    // ------------------------------------------------------------------

    /// Drain queued inotify events into the pending pipelines. Events that
    /// arrive while the backend is not draining stay kernel-queued (that is
    /// the scan-time event buffer); `IN_Q_OVERFLOW` marks a full
    /// reconciliation.
    fn drain_events(&mut self) -> io::Result<()> {
        let mut buf = [0u8; READ_BUF];
        loop {
            match self.inotify.read_events(&mut buf) {
                Ok(events) => {
                    let mut owned: Vec<EventOwned> = Vec::new();
                    for ev in events {
                        if ev.mask.contains(EventMask::Q_OVERFLOW) {
                            self.full_reconcile = true;
                            tracing::warn!(
                                "inotify queue overflowed; full reconciliation scheduled"
                            );
                            continue;
                        }
                        owned.push(ev.to_owned());
                    }
                    for ev in owned {
                        self.handle_event(&ev)?;
                    }
                }
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.raw_os_error() == Some(libc::EAGAIN) =>
                {
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn handle_event(&mut self, ev: &EventOwned) -> io::Result<()> {
        let mask = ev.mask;
        let wd_id = ev.wd.get_watch_descriptor_id();
        if mask.contains(EventMask::IGNORED) {
            // Watch removed (explicitly or by the kernel on deletion).
            self.forget_watch(wd_id);
            return Ok(());
        }
        if mask.contains(EventMask::UNMOUNT) {
            self.full_reconcile = true;
            return Ok(());
        }
        let Some(dir_rel) = self.wd_dirs.get(&wd_id).cloned() else {
            tracing::warn!(wd = wd_id, "inotify event for unknown watch descriptor");
            return Ok(());
        };
        let Some(name) = ev.name.as_ref() else {
            // Event on the watched directory itself.
            if mask.contains(EventMask::DELETE_SELF) {
                self.forget_watch(wd_id);
            }
            // MOVE_SELF: the inode moved; the parent's MOVED_FROM/MOVED_TO
            // pair re-keys the watch maps at resolution time.
            return Ok(());
        };
        let rel = dir_rel.join(name);
        if classifier::hard_ignored_rel(&rel) {
            return Ok(());
        }
        if name.as_os_str() == ".gitignore" {
            let abs = self.root.join(&rel);
            self.classifier.rule_file_touched(&abs);
        }
        if mask.contains(EventMask::DELETE) {
            self.handle_delete(&rel);
        }
        if mask.contains(EventMask::MOVED_FROM) {
            // A pending content capture of the source must not fire for a
            // file that is moving away (temp-swap pattern §4.5 #2).
            self.cancel_pending(&rel);
            self.litter.remove(&rel);
            let settle = self.settle();
            let entry = self.pending_moves.entry(ev.cookie).or_insert_with(|| PendingMove {
                from: None,
                to: None,
                deadline: Instant::now(),
            });
            entry.from = Some(rel.clone());
            entry.deadline = Instant::now() + settle;
        }
        if mask.contains(EventMask::MOVED_TO) {
            // Pair with the FROM side by cookie; an unpaired TO resolves to
            // an appearance after the settle window (the FROM may still be
            // in flight within the same kernel batch).
            let settle = self.settle();
            let entry = self.pending_moves.entry(ev.cookie).or_insert_with(|| PendingMove {
                from: None,
                to: None,
                deadline: Instant::now(),
            });
            entry.to = Some(rel.clone());
            entry.deadline = Instant::now() + settle;
        } else if mask.contains(EventMask::CREATE) {
            self.note_appearance(&rel)?;
        }
        if mask.contains(EventMask::CLOSE_WRITE)
            || mask.contains(EventMask::MODIFY)
            || mask.contains(EventMask::ATTRIB)
        {
            self.schedule_content(&rel)?;
        }
        Ok(())
    }

    fn handle_delete(&mut self, rel: &Path) {
        self.cancel_pending(rel);
        self.litter.remove(rel);
        // A Remove is only emitted for paths actually under tracked
        // observation; state advances when the sink accepts the event.
        if (self.files.contains_key(rel) || self.dirs.contains_key(rel))
            && !self.has_pending_remove(rel)
        {
            self.schedule_deadline(rel, PendingKind::Remove, Instant::now());
        }
    }

    /// Route a newly appeared path (create, move-in, or scan discovery) by
    /// its current class.
    fn note_appearance(&mut self, rel: &Path) -> io::Result<()> {
        let abs = self.root.join(rel);
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        self.note_appearance_meta(rel, &meta)
    }

    fn note_appearance_meta(&mut self, rel: &Path, meta: &fs::Metadata) -> io::Result<()> {
        let abs = self.root.join(rel);
        let class = self.classifier.classify(&abs, meta.is_dir());
        match class {
            PathClass::HardIgnored => Ok(()),
            PathClass::Litter => {
                self.litter.entry(rel.to_path_buf()).or_insert_with(Instant::now);
                Ok(())
            }
            PathClass::Volatile => {
                // The ring mirrors regular files only; volatile directories
                // and excluded heavy trees are neither watched nor mirrored.
                if !meta.is_dir() && !self.classifier.ring_excluded(rel) {
                    self.schedule(rel, PendingKind::AwaitRing);
                }
                Ok(())
            }
            PathClass::Tracked => {
                if meta.is_dir() {
                    self.install_watch(rel)?;
                    if !self.dirs.contains_key(rel) {
                        self.schedule(rel, PendingKind::Mkdir { mode: meta.st_mode() });
                    }
                    self.scan_queue.push_back(rel.to_path_buf());
                } else {
                    self.schedule(rel, PendingKind::AwaitUpsert);
                }
                Ok(())
            }
        }
    }

    /// Schedule (or refresh) the content capture for a changed path. Dir
    /// metadata changes re-emit `Mkdir` with the new mode. Always consults
    /// live classification so ignored/volatile/litter paths never leak into
    /// tracked upserts.
    fn schedule_content(&mut self, rel: &Path) -> io::Result<()> {
        let abs = self.root.join(rel);
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        if meta.is_dir() {
            if let Some(&mode) = self.dirs.get(rel) {
                if mode != meta.st_mode() {
                    self.schedule(rel, PendingKind::Mkdir { mode: meta.st_mode() });
                }
            }
            return Ok(());
        }
        self.classifier.refresh_root_rules();
        match self.classifier.classify(&abs, false) {
            PathClass::HardIgnored => return Ok(()),
            PathClass::Volatile => {
                // Never schedule tracked upserts for gitignored/volatile paths.
                // Previously tracked paths transitioning to volatile are
                // handled by rule-invalidation reconciliation.
                if !self.files.contains_key(rel) && !self.classifier.ring_excluded(rel) {
                    self.schedule(rel, PendingKind::AwaitRing);
                }
                return Ok(());
            }
            PathClass::Litter => {
                // Litter stays within grace until promoted, unless already tracked.
                if !self.files.contains_key(rel) {
                    self.litter
                        .entry(rel.to_path_buf())
                        .or_insert_with(Instant::now);
                    return Ok(());
                }
            }
            PathClass::Tracked => {}
        }
        self.schedule(rel, PendingKind::AwaitUpsert);
        Ok(())
    }

    fn schedule(&mut self, rel: &Path, kind: PendingKind) {
        self.schedule_deadline(rel, kind, Instant::now() + self.settle());
    }

    fn schedule_deadline(&mut self, rel: &Path, kind: PendingKind, deadline: Instant) {
        let items = self.pending.entry(rel.to_path_buf()).or_default();
        let same_kind = |existing: &PendingKind| {
            matches!(
                (existing, &kind),
                (PendingKind::AwaitUpsert, PendingKind::AwaitUpsert)
                    | (PendingKind::AwaitRing, PendingKind::AwaitRing)
                    | (PendingKind::Mkdir { .. }, PendingKind::Mkdir { .. })
                    | (PendingKind::Remove, PendingKind::Remove)
            )
        };
        if let Some(slot) = items.iter_mut().find(|p| same_kind(&p.kind)) {
            // Refresh: keep position and sequence; update the deadline (and
            // mode for Mkdir).
            slot.deadline = deadline;
            if let (PendingKind::Mkdir { mode }, PendingKind::Mkdir { mode: new_mode }) =
                (&mut slot.kind, &kind)
            {
                *mode = *new_mode;
            }
        } else {
            let seq = self.next_seq;
            self.next_seq += 1;
            items.push(Pending { deadline, seq, kind });
        }
    }

    /// Cancel the *unobserved* pending work for a path (content captures
    /// still waiting on settle, directory creations): the path is
    /// transitioning and those intentions are moot. Observed images
    /// (`ReadyUpsert`/`ReadyRing`) are retained — an observation already
    /// read must reach the sink even if the path is deleted or renamed
    /// moments later; the lifecycle event (Remove/Rename) follows it in
    /// order.
    fn cancel_pending(&mut self, rel: &Path) {
        if let Some(items) = self.pending.get_mut(rel) {
            items.retain(|p| {
                !matches!(
                    p.kind,
                    PendingKind::AwaitUpsert
                        | PendingKind::AwaitRing
                        | PendingKind::Mkdir { .. }
                )
            });
        }
        if self
            .pending
            .get(rel)
            .map(|v| v.is_empty())
            .unwrap_or(false)
        {
            self.pending.remove(rel);
        }
    }

    fn has_pending_remove(&self, rel: &Path) -> bool {
        self.pending
            .get(rel)
            .map(|items| {
                items
                    .iter()
                    .any(|p| matches!(p.kind, PendingKind::Remove))
            })
            .unwrap_or(false)
    }

    /// Whether a rename involving `rel` is still in flight (its cookie pair
    /// has not resolved yet). Reconciliation must not emit a Remove for a
    /// path the move resolution owns.
    fn move_in_flight(&self, rel: &Path) -> bool {
        self.pending_moves
            .values()
            .any(|m| m.from.as_deref() == Some(rel) || m.to.as_deref() == Some(rel))
    }

    /// Cancel all pending work, litter timers, and move endpoints for `rel`
    /// itself (leaving descendant paths untouched).
    fn cancel_path_pending(&mut self, rel: &Path) {
        self.pending.remove(rel);
        self.litter.remove(rel);
        self.clear_move_endpoints(|p| p == rel);
    }

    /// Drop `rel` and any descendant paths under `rel` from all tracked,
    /// pending, litter, scan-queue, move, and watch state.
    fn drop_tracked_subtree(&mut self, rel: &Path) {
        let under = |p: &Path| p == rel || p.starts_with(rel);
        self.files.retain(|k, _| !under(k));
        self.dirs.retain(|k, _| !under(k));
        self.pending.retain(|k, _| !under(k));
        self.litter.retain(|k, _| !under(k));
        self.scan_queue.retain(|k| !under(k));
        self.clear_move_endpoints(under);
        self.unwatch_subtree(rel);
    }

    fn clear_move_endpoints(&mut self, pred: impl Fn(&Path) -> bool) {
        self.pending_moves.retain(|_, mv| {
            if mv.from.as_deref().is_some_and(&pred) {
                mv.from = None;
            }
            if mv.to.as_deref().is_some_and(&pred) {
                mv.to = None;
            }
            mv.from.is_some() || mv.to.is_some()
        });
    }
}

/// Normalize a caller-supplied path into a canonical repo-relative `PathBuf`
/// matching `WatcherBackend` map keys. Returns `Ok(None)` for the root itself,
/// or `Err(InvalidInput)` if the path is outside or escapes the watch root.
fn normalize_rel_path(root: &Path, rel: &Path) -> io::Result<Option<PathBuf>> {
    let candidate = if rel.is_absolute() {
        rel.strip_prefix(root).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "path {} is outside watch root {}",
                    rel.display(),
                    root.display()
                ),
            )
        })?
    } else {
        rel
    };

    let mut parts = Vec::new();
    for comp in candidate.components() {
        match comp {
            Component::Normal(seg) => parts.push(seg),
            Component::CurDir => {}
            Component::ParentDir => {
                if parts.pop().is_none() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("path {} escapes watch root", rel.display()),
                    ));
                }
            }
            Component::Prefix(_) | Component::RootDir => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "path {} is outside watch root {}",
                        rel.display(),
                        root.display()
                    ),
                ));
            }
        }
    }

    if parts.is_empty() {
        return Ok(None);
    }
    let mut norm = PathBuf::new();
    for seg in parts {
        norm.push(seg);
    }
    Ok(Some(norm))
}

/// Ring location under the store skeleton (§6.3).
fn ring_dir(root: &Path) -> PathBuf {
    root.join(".sheaf").join("volatile").join("ring")
}

/// Deterministic directory listing: names sorted by bytes, each entry
/// `lstat`ed (symlinks are never followed).
fn read_dir_sorted(abs: &Path) -> io::Result<Vec<(PathBuf, fs::Metadata)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(abs)? {
        let entry = entry?;
        let name = entry.file_name();
        let meta = fs::symlink_metadata(entry.path())?;
        out.push((PathBuf::from(name), meta));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

impl WatcherBackend {
    // ------------------------------------------------------------------
    // Deadline processing
    // ------------------------------------------------------------------

    /// Run one processing cycle: scan backlog, litter grace, pending
    /// captures, then rename resolution. Content observations emit before
    /// rename resolution so an observed image for a path that is moving or
    /// vanishing reaches the sink first, in order. With `force` (mutation
    /// barrier), captures and rename pairing flush immediately; litter
    /// grace is deliberately never shortened.
    ///
    /// On any sink or I/O failure the in-flight work is restored (pending
    /// item — advanced to its observed image once read — pending move, or
    /// litter entry) and the error propagates: no observed image is dropped
    /// and nothing is marked delivered before the sink succeeds.
    fn process_deadlines(&mut self, sink: &mut dyn CaptureSink, force: bool) -> io::Result<()> {
        while let Some(rel) = self.scan_queue.pop_front() {
            self.scan_dir(&rel)?;
        }
        let now0 = Instant::now();
        let grace = Duration::from_millis(self.options.litter_grace_ms);
        let expired: Vec<PathBuf> = self
            .litter
            .iter()
            .filter(|(_, first)| now0.duration_since(**first) >= grace)
            .map(|(p, _)| p.clone())
            .collect();
        for rel in expired {
            self.promote_litter(sink, &rel)?;
        }
        // Resolve due work to quiescence. Resolving a rename schedules new
        // pending work (the destination's fresh image, a move-out `Remove`)
        // and can enqueue freshly watched directories for scanning, so the
        // collection repeats until a full pass finds nothing due; the mutation
        // barrier (`force`) therefore also flushes work that move resolution
        // itself creates.
        loop {
            let mut progressed = false;
            while let Some(rel) = self.scan_queue.pop_front() {
                self.scan_dir(&rel)?;
                progressed = true;
            }
            let now = Instant::now();
            let mut due: Vec<(PathBuf, Pending)> = Vec::new();
            for (rel, items) in self.pending.iter_mut() {
                items.retain(|p| {
                    if force || p.deadline <= now {
                        due.push((rel.clone(), p.clone()));
                        false
                    } else {
                        true
                    }
                });
            }
            self.pending.retain(|_, items| !items.is_empty());
            // Deterministic order: deadline, then scheduling sequence (see
            // `pending_sort_key`).
            due.sort_by(|a, b| pending_sort_key(&a.1).cmp(&pending_sort_key(&b.1)));
            if !due.is_empty() {
                progressed = true;
            }
            // Content observations emit before rename resolution: an observed
            // image for a path that is about to move or vanish must reach the
            // sink first, with the lifecycle event following in order.
            // Contiguous ready upserts are delivered via `capture_batch` so the
            // store can coalesce their durability barrier via group commit.
            const MAX_WATCHER_BATCH_ITEMS: usize = 64;
            const MAX_WATCHER_BATCH_BYTES: u64 = 4 * 1024 * 1024;
            let mut due_iter = due.into_iter();
            let mut upsert_batch: Vec<(PathBuf, Pending)> = Vec::new();
            let mut batch_bytes: u64 = 0;

            while let Some((rel, mut p)) = due_iter.next() {
                let result = (|| {
                    // A retained image may be followed by a new observation
                    // of the same path. Compare the latter to the acknowledged
                    // image, not to stale state from before the failed batch.
                    if matches!(p.kind, PendingKind::AwaitUpsert)
                        && upsert_batch.iter().any(|(path, _)| *path == rel)
                    {
                        self.flush_upsert_batch(sink, &mut upsert_batch)?;
                        batch_bytes = 0;
                    }
                    match self.prepare_pending(&rel, &mut p) {
                        Ok(false) => return Ok(false),
                        Ok(true) => {}
                        Err(e) => {
                            self.flush_upsert_batch(sink, &mut upsert_batch)?;
                            return Err(e);
                        }
                    }
                    if let PendingKind::ReadyUpsert { bytes, .. } = &p.kind {
                        let sz = bytes.len() as u64;
                        if upsert_batch.len() >= MAX_WATCHER_BATCH_ITEMS
                            || batch_bytes.saturating_add(sz) > MAX_WATCHER_BATCH_BYTES
                        {
                            self.flush_upsert_batch(sink, &mut upsert_batch)?;
                            batch_bytes = 0;
                        }
                        batch_bytes = batch_bytes.saturating_add(sz);
                        return Ok(true);
                    }
                    self.flush_upsert_batch(sink, &mut upsert_batch)?;
                    batch_bytes = 0;
                    self.emit_pending(sink, &rel, &p)?;
                    Ok(false)
                })();
                match result {
                    Ok(true) => upsert_batch.push((rel, p)),
                    Ok(false) => {}
                    Err(e) => {
                        self.pending.entry(rel).or_default().push(p);
                        for (rem_rel, rem_p) in due_iter {
                            self.pending.entry(rem_rel).or_default().push(rem_p);
                        }
                        return Err(e);
                    }
                }
            }
            self.flush_upsert_batch(sink, &mut upsert_batch)?;
            let due_moves: Vec<u32> = self
                .pending_moves
                .iter()
                .filter(|(_, m)| force || m.deadline <= now)
                .map(|(c, _)| *c)
                .collect();
            if !due_moves.is_empty() {
                progressed = true;
            }
            for cookie in due_moves {
                let mv = self.pending_moves.remove(&cookie).expect("collected above");
                if let Err(e) = self.resolve_move(sink, &mv) {
                    self.pending_moves.insert(cookie, mv);
                    return Err(e);
                }
            }
            if !progressed {
                break;
            }
        }
        Ok(())
    }

    /// Deliver a contiguous slice of prepared `ReadyUpsert` items through
    /// `CaptureSink::capture_batch`, advancing observed file state ONLY for the
    /// acknowledged prefix and restoring any unacknowledged suffix verbatim.
    fn flush_upsert_batch(
        &mut self,
        sink: &mut dyn CaptureSink,
        batch: &mut Vec<(PathBuf, Pending)>,
    ) -> io::Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let mut drained = std::mem::take(batch);
        if drained.len() == 1 {
            let (rel, p) = drained.pop().unwrap();
            if let Err(e) = self.emit_pending(sink, &rel, &p) {
                self.pending.entry(rel).or_default().push(p);
                return Err(e);
            }
            return Ok(());
        }
        let events: Vec<CaptureEvent> = drained
            .iter()
            .map(|(rel, p)| match &p.kind {
                PendingKind::ReadyUpsert { state, bytes } => CaptureEvent::Upsert {
                    path: rel.clone(),
                    bytes: bytes.clone(),
                    is_symlink: state.is_symlink,
                    mode: state.mode,
                    meta: CaptureMeta::unknown(),
                },
                _ => unreachable!("flush_upsert_batch only accepts ReadyUpsert"),
            })
            .collect();
        let res = sink.capture_batch(&events);
        let acked = res.acknowledged.min(drained.len());
        let rest = drained.split_off(acked);
        for (rel, p) in drained {
            if let PendingKind::ReadyUpsert { state, .. } = p.kind {
                self.files.insert(rel, state);
            }
        }
        if !rest.is_empty() || res.error.is_some() {
            for (rel, p) in rest {
                self.pending.entry(rel).or_default().push(p);
            }
            return Err(res.error.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Other,
                    "watcher capture_batch returned partial acknowledgement without error",
                )
            }));
        }
        Ok(())
    }

    /// Advance `Await*` items to `Ready*` by reading the observed image.
    /// Returns `false` when the item is consumed silently (the path raced
    /// away, became a directory, is an oversized volatile file, or the
    /// content image is unchanged since observation).
    fn prepare_pending(&mut self, rel: &Path, p: &mut Pending) -> io::Result<bool> {
        let abs = self.root.join(rel);
        if matches!(p.kind, PendingKind::AwaitUpsert) {
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e),
            };
            if meta.is_dir() {
                return Ok(false);
            }
            self.classifier.refresh_root_rules();
            match self.classifier.classify(&abs, false) {
                PathClass::HardIgnored | PathClass::Volatile => return Ok(false),
                PathClass::Litter if !self.files.contains_key(rel) => {
                    let grace = Duration::from_millis(self.options.litter_grace_ms);
                    let survived = self
                        .litter
                        .get(rel)
                        .is_some_and(|first| first.elapsed() >= grace);
                    if !survived {
                        return Ok(false);
                    }
                }
                PathClass::Litter | PathClass::Tracked => {}
            }
            let (state, bytes) = self.read_image(rel)?;
            if self.files.get(rel).map(|s| s.same_as(&state)).unwrap_or(false) {
                // Image unchanged since observation (e.g. the walk already
                // captured it): nothing to emit.
                return Ok(false);
            }
            p.kind = PendingKind::ReadyUpsert { state, bytes };
            return Ok(true);
        }
        if matches!(p.kind, PendingKind::AwaitRing) {
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e),
            };
            if meta.is_dir() || meta.is_symlink() {
                return Ok(false);
            }
            self.classifier.refresh_root_rules();
            if self.classifier.classify(&abs, false) != PathClass::Volatile
                || self.classifier.ring_excluded(rel)
            {
                return Ok(false);
            }
            if meta.len() > self.options.max_volatile_file_bytes {
                tracing::debug!(
                    path = %rel.display(),
                    "volatile file exceeds max_volatile_file_bytes; not mirrored"
                );
                return Ok(false);
            }
            let bytes = fs::read(&abs)?;
            p.kind = PendingKind::ReadyRing { bytes };
            return Ok(true);
        }
        // Ready items carry their image (or need no image) already.
        Ok(true)
    }

    /// Emit a prepared item. Observed images are cloned into the event so
    /// the item retains them for verbatim retry on sink failure; ring
    /// inserts borrow (the ring takes a slice). Observation advances only
    /// after success — a failed emission leaves the item (image included)
    /// for the caller to restore.
    fn emit_pending(
        &mut self,
        sink: &mut dyn CaptureSink,
        rel: &Path,
        p: &Pending,
    ) -> io::Result<()> {
        match &p.kind {
            PendingKind::ReadyUpsert { state, bytes } => {
                sink.capture(CaptureEvent::Upsert {
                    path: rel.to_path_buf(),
                    bytes: bytes.clone(),
                    is_symlink: state.is_symlink,
                    mode: state.mode,
                    meta: CaptureMeta::unknown(),
                })?;
                self.files.insert(rel.to_path_buf(), state.clone());
                Ok(())
            }
            PendingKind::ReadyRing { bytes } => {
                self.ring.insert(rel, bytes)?;
                Ok(())
            }
            PendingKind::Mkdir { mode } => {
                sink.capture(CaptureEvent::Mkdir {
                    path: rel.to_path_buf(),
                    mode: *mode,
                    meta: CaptureMeta::unknown(),
                })?;
                self.dirs.insert(rel.to_path_buf(), *mode);
                Ok(())
            }
            PendingKind::Remove => {
                sink.capture(CaptureEvent::Remove {
                    path: rel.to_path_buf(),
                    meta: CaptureMeta::unknown(),
                })?;
                self.files.remove(rel);
                if self.dirs.remove(rel).is_some() {
                    self.unwatch_subtree(rel);
                }
                Ok(())
            }
            PendingKind::AwaitUpsert | PendingKind::AwaitRing => {
                // Unreachable: `prepare_pending` advances these first.
                Err(io::Error::new(
                    io::ErrorKind::Other,
                    "pending item not prepared",
                ))
            }
        }
    }

    /// Litter that survived the grace window receives its first image (§4.3:
    /// litter never receives a FileId unless it survives longer than
    /// `litter_grace_ms`). On sink failure the exact observed image is
    /// retained as a `ReadyUpsert` pending item: the retry is verbatim and
    /// nothing is marked delivered before success.
    fn promote_litter(&mut self, sink: &mut dyn CaptureSink, rel: &Path) -> io::Result<()> {
        if !self.litter.contains_key(rel) {
            return Ok(());
        }
        let abs = self.root.join(rel);
        let meta = match fs::symlink_metadata(&abs) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.litter.remove(rel);
                return Ok(());
            }
            // I/O error: keep the litter entry (original grace start) and
            // propagate — never turn an error into absence.
            Err(e) => return Err(e),
        };
        if meta.is_dir() {
            // A litter-named directory: promote through the normal dir path
            // (watch + Mkdir + scan).
            self.install_watch(rel)?;
            if !self.dirs.contains_key(rel) {
                self.schedule(rel, PendingKind::Mkdir { mode: meta.st_mode() });
            }
            self.scan_queue.push_back(rel.to_path_buf());
            self.litter.remove(rel);
            return Ok(());
        }
        let (state, bytes) = self.read_image(rel)?;
        match sink.capture(CaptureEvent::Upsert {
            path: rel.to_path_buf(),
            bytes: bytes.clone(),
            is_symlink: state.is_symlink,
            mode: state.mode,
            meta: CaptureMeta::unknown(),
        }) {
            Ok(()) => {
                self.files.insert(rel.to_path_buf(), state);
                self.litter.remove(rel);
                Ok(())
            }
            Err(e) => {
                // The promotion happened (the file survived the grace
                // window), but the sink refused the image: retain the exact
                // bytes for verbatim retry through the pending pipeline.
                let seq = self.next_seq;
                self.next_seq += 1;
                self.pending
                    .entry(rel.to_path_buf())
                    .or_default()
                    .push(Pending {
                        deadline: Instant::now(),
                        seq,
                        kind: PendingKind::ReadyUpsert { state, bytes },
                    });
                Err(e)
            }
        }
    }

    /// Resolve one cookie-paired (or half-observed) rename.
    fn resolve_move(&mut self, sink: &mut dyn CaptureSink, mv: &PendingMove) -> io::Result<()> {
        match (mv.from.clone(), mv.to.clone()) {
            (Some(from), Some(to)) => {
                let from_is_dir = self.watches.contains_key(&from);
                if !from_is_dir
                    && self.classifier.classify(&self.root.join(&to), false) == PathClass::Litter
                {
                    // §4.5 #3 backup-by-rename (`rename(dst, dst~)`): the
                    // source leaves its path, and the litter name never
                    // inherits its identity — it only starts its grace
                    // window. Re-creating the source path within the reuse
                    // window keeps the FileId (the runtime's path reuse).
                    if self.files.contains_key(&from) {
                        self.schedule_deadline(&from, PendingKind::Remove, Instant::now());
                    }
                    self.litter.entry(to).or_insert_with(Instant::now);
                    return Ok(());
                }
                sink.capture(CaptureEvent::Rename {
                    from: from.clone(),
                    to: to.clone(),
                    meta: CaptureMeta::unknown(),
                })?;
                if from_is_dir {
                    // Watch descriptors are inode-bound: re-key the maps;
                    // the descriptor itself stays valid.
                    self.rekey_prefix(&from, &to);
                    if let Some(mode) = self.dirs.remove(&from) {
                        self.dirs.insert(to.clone(), mode);
                    }
                } else {
                    self.files.remove(&from);
                    // A tracked destination's old image is stale; drop it and
                    // schedule the fresh one so the runtime gets bytes
                    // promptly next to the Rename (tracked-destination
                    // precedence, §4.5 #8 — identity stays the runtime's).
                    self.files.remove(&to);
                    if let Ok(meta) = fs::symlink_metadata(self.root.join(&to)) {
                        if !meta.is_dir() {
                            self.schedule_deadline(
                                &to,
                                PendingKind::AwaitUpsert,
                                Instant::now() + self.settle(),
                            );
                        }
                    }
                }
                Ok(())
            }
            (Some(from), None) => {
                // The source left the watched tree.
                self.litter.remove(&from);
                if self.files.contains_key(&from) || self.dirs.contains_key(&from) {
                    self.schedule_deadline(&from, PendingKind::Remove, Instant::now());
                }
                if self.watches.contains_key(&from) {
                    self.unwatch_subtree(&from);
                }
                Ok(())
            }
            (None, Some(to)) => {
                // Moved in from outside (or from an unwatched source).
                self.litter.remove(&to);
                self.note_appearance(&to)
            }
            (None, None) => Ok(()),
        }
    }

    /// Watch-then-scan one directory: every child is routed by its current
    /// class (dirs get watched before being queued).
    fn scan_dir(&mut self, rel: &Path) -> io::Result<()> {
        let abs = self.root.join(rel);
        let children = read_dir_sorted(&abs)?;
        for (name, meta) in children {
            let child = rel.join(&name);
            if classifier::hard_ignored_rel(&child) {
                continue;
            }
            self.note_appearance_meta(&child, &meta)?;
        }
        Ok(())
    }
}

impl WatcherBackend {
    // ------------------------------------------------------------------
    // Reconciliation walks and initial import
    // ------------------------------------------------------------------

    /// Initial import: `Mkdir` for every tracked directory (parents before
    /// children — `BTreeMap` order over `Path` is component-wise), then
    /// `Upsert` for every tracked file. Files that vanished between scan and
    /// import are dropped from observation instead of imported. Read errors
    /// propagate: the import must see every tracked file.
    fn emit_import(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        for (rel, mode) in self.dirs.iter() {
            sink.capture(CaptureEvent::Mkdir {
                path: rel.clone(),
                mode: *mode,
                meta: CaptureMeta::unknown(),
            })?;
        }
        let rels: Vec<PathBuf> = self.files.keys().cloned().collect();
        for rel in rels {
            let outcome = self
                .read_image(&rel)
                .map(|(state, bytes)| (state, bytes))
                .or_else(|e| {
                    if e.kind() == io::ErrorKind::NotFound {
                        // Vanished between scan and import: not an image to
                        // import; drop the stale observation.
                        self.files.remove(&rel);
                        Ok((
                            ObservedState {
                                ino: 0,
                                size: 0,
                                mode: 0,
                                mtime: (0, 0),
                                ctime: (0, 0),
                                is_symlink: false,
                                hash: [0; 32],
                            },
                            Vec::new(),
                        ))
                    } else {
                        Err(e)
                    }
                });
            let (state, bytes) = outcome?;
            if bytes.is_empty() && state.ino == 0 {
                continue;
            }
            sink.capture(CaptureEvent::Upsert {
                path: rel.clone(),
                bytes,
                is_symlink: state.is_symlink,
                mode: state.mode,
                meta: CaptureMeta::unknown(),
            })?;
            self.files.insert(rel, state);
        }
        Ok(())
    }

    /// Full reconciliation walk (§4.1): deterministic BFS, stat-tuple
    /// comparison first, content hash only for changed files. Deltas are
    /// emitted directly; paths with pending work are owned by that work.
    /// Tracked-but-unseen paths are re-classified against current reality:
    /// gone → `Remove`; reclassified volatile → ring the bytes then
    /// `Remove`; hard-ignored → `Remove`. Stat errors propagate — an I/O
    /// error never becomes absence.
    fn reconcile_walk(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        let mut seen_files: HashSet<PathBuf> = HashSet::new();
        let mut seen_dirs: HashSet<PathBuf> = HashSet::new();
        let mut queue: VecDeque<PathBuf> = VecDeque::new();
        queue.push_back(PathBuf::new());
        while let Some(rel) = queue.pop_front() {
            let abs = self.root.join(&rel);
            let children = read_dir_sorted(&abs)?;
            for (name, meta) in children {
                let child = rel.join(&name);
                if classifier::hard_ignored_rel(&child) {
                    continue;
                }
                let abs_child = self.root.join(&child);
                let class = self.classifier.classify(&abs_child, meta.is_dir());
                match class {
                    PathClass::HardIgnored | PathClass::Volatile => continue,
                    PathClass::Litter => {
                        self.litter.entry(child).or_insert_with(Instant::now);
                    }
                    PathClass::Tracked => {
                        if meta.is_dir() {
                            seen_dirs.insert(child.clone());
                            if !self.watches.contains_key(&child) {
                                self.install_watch(&child)?;
                            }
                            if !self.pending.contains_key(&child) {
                                let mode = meta.st_mode();
                                let unchanged =
                                    self.dirs.get(&child).map(|m| *m == mode).unwrap_or(false);
                                if !unchanged {
                                    sink.capture(CaptureEvent::Mkdir {
                                        path: child.clone(),
                                        mode,
                                        meta: CaptureMeta::unknown(),
                                    })?;
                                    self.dirs.insert(child.clone(), mode);
                                }
                            }
                            queue.push_back(child);
                        } else {
                            seen_files.insert(child.clone());
                            if self.pending.contains_key(&child) {
                                continue;
                            }
                            let unchanged = self
                                .files
                                .get(&child)
                                .map(|prev| prev.stat_matches(&meta))
                                .unwrap_or(false);
                            if unchanged {
                                continue;
                            }
                            let (state, bytes) = self.read_image(&child)?;
                            if self
                                .files
                                .get(&child)
                                .map(|s| s.same_as(&state))
                                .unwrap_or(false)
                            {
                                // Stat tuple changed but the image did not
                                // (e.g. mtime-only touch): advance observation
                                // without emitting.
                                self.files.insert(child, state);
                                continue;
                            }
                            sink.capture(CaptureEvent::Upsert {
                                path: child.clone(),
                                bytes,
                                is_symlink: state.is_symlink,
                                mode: state.mode,
                                meta: CaptureMeta::unknown(),
                            })?;
                            self.files.insert(child, state);
                        }
                    }
                }
            }
        }
        self.reconcile_gone(sink, &seen_files, &seen_dirs)?;
        Ok(())
    }

    /// Delta pass for tracked paths the walk did not see.
    fn reconcile_gone(
        &mut self,
        sink: &mut dyn CaptureSink,
        seen_files: &HashSet<PathBuf>,
        seen_dirs: &HashSet<PathBuf>,
    ) -> io::Result<()> {
        let gone_files: Vec<PathBuf> = self
            .files
            .keys()
            .filter(|k| {
                !seen_files.contains(*k)
                    && !self.pending.contains_key(*k)
                    && !self.move_in_flight(k)
            })
            .cloned()
            .collect();
        for rel in gone_files {
            let abs = self.root.join(&rel);
            match fs::symlink_metadata(&abs) {
                Ok(meta) => {
                    let class = self.classifier.classify(&abs, meta.is_dir());
                    match class {
                        PathClass::Volatile => {
                            // Reclassified tracked → volatile: stop tracking
                            // and mirror the bytes if ring-eligible (§4.3).
                            if !meta.is_dir()
                                && meta.len() <= self.options.max_volatile_file_bytes
                                && !self.classifier.ring_excluded(&rel)
                            {
                                let bytes = fs::read(&abs)?;
                                self.ring.insert(&rel, &bytes)?;
                            }
                            sink.capture(CaptureEvent::Remove {
                                path: rel.clone(),
                                meta: CaptureMeta::unknown(),
                            })?;
                            self.files.remove(&rel);
                        }
                        PathClass::HardIgnored => {
                            sink.capture(CaptureEvent::Remove {
                                path: rel.clone(),
                                meta: CaptureMeta::unknown(),
                            })?;
                            self.files.remove(&rel);
                        }
                        // Litter or Tracked-but-unseen: keep tracking (a
                        // tracked file that started matching a litter pattern
                        // stays tracked; the walk will keep seeing it).
                        PathClass::Litter | PathClass::Tracked => {}
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    sink.capture(CaptureEvent::Remove {
                        path: rel.clone(),
                        meta: CaptureMeta::unknown(),
                    })?;
                    self.files.remove(&rel);
                }
                Err(e) => return Err(e),
            }
        }
        let gone_dirs: Vec<PathBuf> = self
            .dirs
            .keys()
            .filter(|k| {
                !seen_dirs.contains(*k)
                    && !self.pending.contains_key(*k)
                    && !self.move_in_flight(k)
            })
            .cloned()
            .collect();
        for rel in gone_dirs {
            let abs = self.root.join(&rel);
            let exists = match fs::symlink_metadata(&abs) {
                Ok(m) => m.is_dir(),
                Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                Err(e) => return Err(e),
            };
            let untrack = if !exists {
                true
            } else {
                let class = self.classifier.classify(&abs, true);
                matches!(class, PathClass::HardIgnored | PathClass::Volatile)
            };
            if untrack {
                sink.capture(CaptureEvent::Remove {
                    path: rel.clone(),
                    meta: CaptureMeta::unknown(),
                })?;
                self.dirs.remove(&rel);
                self.unwatch_subtree(&rel);
            }
        }
        Ok(())
    }

    fn due_walk(&self) -> bool {
        self.full_reconcile
            || self
                .last_reconcile
                .map(|t| t.elapsed().as_secs() >= self.options.reconcile_interval_s)
                .unwrap_or(true)
    }

    /// Sleep until the nearest pending deadline (capped), the remaining
    /// timeout, or a 20 ms tick — whichever comes first.
    fn nearest_sleep(&self, remaining: Duration) -> Duration {
        let now = Instant::now();
        let mut sleep = remaining.min(Duration::from_millis(20));
        let cap = Duration::from_millis(50);
        if let Some(d) = self.pending.values().flatten().map(|p| p.deadline).min() {
            sleep = sleep.min(d.saturating_duration_since(now).min(cap));
        }
        if let Some(m) = self.pending_moves.values().map(|m| m.deadline).min() {
            sleep = sleep.min(m.saturating_duration_since(now).min(cap));
        }
        sleep
    }
}

impl CaptureBackend for WatcherBackend {
    fn reconcile(&mut self, sink: &mut dyn CaptureSink) -> io::Result<()> {
        self.drain_and_refresh_root_rules()?;
        if !self.imported {
            self.emit_import(sink)?;
            self.imported = true;
        }
        self.process_deadlines(sink, false)?;
        if self.due_walk() {
            self.classifier.refresh_dir_rules();
            self.reconcile_walk(sink)?;
            self.full_reconcile = false;
            self.last_reconcile = Some(Instant::now());
        }
        self.ring.flush_all()?;
        Ok(())
    }

    fn poll(
        &mut self,
        timeout: Duration,
        sink: &mut dyn CaptureSink,
    ) -> io::Result<()> {
        let start = Instant::now();
        loop {
            self.drain_and_maybe_refresh_root_rules(Duration::from_millis(500))?;
            if !self.imported {
                self.emit_import(sink)?;
                self.imported = true;
            }
            self.process_deadlines(sink, false)?;
            self.ring.flush_coalesced()?;
            if self.due_walk() {
                self.classifier.refresh_dir_rules();
                self.reconcile_walk(sink)?;
                self.full_reconcile = false;
                self.last_reconcile = Some(Instant::now());
            }
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Ok(());
            }
            let sleep = self.nearest_sleep(timeout - elapsed);
            if sleep > Duration::ZERO {
                std::thread::sleep(sleep);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[derive(Default)]
    struct TestSink {
        events: Vec<CaptureEvent>,
        fail_first: usize,
        failed: usize,
    }

    impl CaptureSink for TestSink {
        fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
            if self.failed < self.fail_first {
                self.failed += 1;
                return Err(io::Error::other("injected sink error"));
            }
            self.events.push(event);
            Ok(())
        }
    }

    fn test_backend(dir: &Path, settle_ms: u64) -> WatcherBackend {
        let root = dir.canonicalize().unwrap();
        let options = CaptureOptions {
            settle_ms,
            litter_grace_ms: 500,
            reconcile_interval_s: 3600,
            ..Default::default()
        };
        let classifier = Classifier::without_global(&root, &options);
        WatcherBackend::new_with_classifier(root, options, classifier).unwrap()
    }

    #[test]
    fn fast_queue_barrier_flushes_without_settle_or_walk_and_preserves_full_reconcile() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join(".gitignore"), b"untouched.log\n").unwrap();
        fs::write(dir.path().join("untouched.log"), b"LOG").unwrap();
        fs::create_dir_all(dir.path().join("locked")).unwrap();
        fs::write(dir.path().join("locked/inner.md"), b"LOCKED").unwrap();

        let mut w = test_backend(dir.path(), 60_000);
        let mut sink = TestSink::default();
        w.reconcile(&mut sink).unwrap();
        sink.events.clear();
        assert!(!w.full_reconcile);

        // Make locked/ unreadable so any reconcile_walk would fail with PermissionDenied,
        // and clear .gitignore so full_reconcile is marked true.
        fs::set_permissions(dir.path().join("locked"), fs::Permissions::from_mode(0o000)).unwrap();
        fs::write(dir.path().join(".gitignore"), b"").unwrap();
        fs::write(dir.path().join("quick.md"), b"QUICK").unwrap();
        fs::write(dir.path().join("r1.md"), b"R").unwrap();
        fs::rename(dir.path().join("r1.md"), dir.path().join("r2.md")).unwrap();

        let started = Instant::now();
        let res = w.fast_queue_barrier(&mut sink);
        fs::set_permissions(dir.path().join("locked"), fs::Permissions::from_mode(0o755)).unwrap();
        res.unwrap();

        assert!(
            started.elapsed() < Duration::from_secs(5),
            "fast_queue_barrier must not wait for 60s settle_ms"
        );
        assert!(
            sink.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("quick.md") && bytes == b"QUICK")),
            "quick.md must flush immediately: {:?}",
            sink.events
        );
        assert!(
            sink.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Rename { from, to, .. } if from == Path::new("r1.md") && to == Path::new("r2.md"))),
            "paired rename must flush immediately: {:?}",
            sink.events
        );
        assert!(
            !sink
                .events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, .. } if path == Path::new("untouched.log"))),
            "fast_queue_barrier must not run reconcile_walk"
        );
        assert!(
            w.full_reconcile,
            "rule-change full_reconcile flag must remain set until a full walk runs"
        );

        sink.events.clear();
        w.mutation_barrier(&mut sink).unwrap();
        assert!(!w.full_reconcile);
        assert!(
            sink.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("untouched.log") && bytes == b"LOG")),
            "subsequent mutation_barrier runs full walk and catches untouched.log"
        );
    }

    #[test]
    fn retry_then_revert_delivers_both_images_in_order() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("a.md");
        fs::write(&path, b"original").unwrap();
        let mut w = test_backend(dir.path(), 60_000);
        w.reconcile(&mut TestSink::default()).unwrap();
        fs::write(&path, b"edit").unwrap();
        let mut sink = TestSink { fail_first: 1, ..Default::default() };
        assert!(w.fast_queue_barrier(&mut sink).is_err());
        fs::write(&path, b"original").unwrap();
        w.fast_queue_barrier(&mut sink).unwrap();
        let images: Vec<_> = sink.events.iter().filter_map(|e| match e {
            CaptureEvent::Upsert { bytes, .. } => Some(bytes.as_slice()),
            _ => None,
        }).collect();
        assert_eq!(images, [b"edit".as_slice(), b"original".as_slice()]);
    }

    #[test]
    fn fast_queue_barrier_retains_all_observations_on_sink_failure() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut w = test_backend(dir.path(), 60_000);
        let mut sink = TestSink::default();
        w.reconcile(&mut sink).unwrap();

        fs::write(dir.path().join("a.md"), b"A").unwrap();
        fs::write(dir.path().join("b.md"), b"B").unwrap();

        let mut bad = TestSink {
            fail_first: 1,
            ..Default::default()
        };
        assert!(w.fast_queue_barrier(&mut bad).is_err());
        assert!(bad.events.is_empty());
        assert!(w.pending.contains_key(Path::new("a.md")));
        assert!(w.pending.contains_key(Path::new("b.md")));

        let mut good = TestSink::default();
        w.fast_queue_barrier(&mut good).unwrap();
        assert!(
            good.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("a.md") && bytes == b"A"))
        );
        assert!(
            good.events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("b.md") && bytes == b"B"))
        );
        assert_eq!(w.pending_count(), 0);
    }

    #[test]
    fn sync_observed_path_updates_internal_state_and_cancels_pending() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join(".gitignore"), b"*.log\n").unwrap();
        fs::write(dir.path().join("keep.txt"), b"v0").unwrap();
        let mut w = test_backend(dir.path(), 60_000);
        let mut sink = TestSink::default();
        w.reconcile(&mut sink).unwrap();
        sink.events.clear();

        // Create and sync file.
        fs::write(dir.path().join("new.txt"), b"v1").unwrap();
        w.sync_observed_path(Path::new("new.txt")).unwrap();
        assert_eq!(
            w.files.get(Path::new("new.txt")).unwrap().hash,
            sheaf_core::blob::hash_bytes(b"v1")
        );
        assert!(!w.pending.contains_key(Path::new("new.txt")));

        // Modify with `./` prefix and sync.
        fs::write(dir.path().join("new.txt"), b"v2").unwrap();
        w.sync_observed_path(Path::new("./new.txt")).unwrap();
        assert_eq!(
            w.files.get(Path::new("new.txt")).unwrap().hash,
            sheaf_core::blob::hash_bytes(b"v2")
        );

        // Litter file sync leaves no pending/litter/files state.
        fs::write(dir.path().join("scratch~"), b"L").unwrap();
        w.sync_observed_path(Path::new("scratch~")).unwrap();
        assert!(!w.files.contains_key(Path::new("scratch~")));
        assert!(!w.litter.contains_key(Path::new("scratch~")));

        // Volatile file sync removes from files if previously tracked.
        fs::write(dir.path().join("app.log"), b"LOG").unwrap();
        w.sync_observed_path(Path::new("app.log")).unwrap();
        assert!(!w.files.contains_key(Path::new("app.log")));

        // Directory sync installs watch and records mode in dirs.
        fs::create_dir(dir.path().join("sub")).unwrap();
        w.sync_observed_path(Path::new("sub")).unwrap();
        assert!(w.dirs.contains_key(Path::new("sub")));
        assert!(w.watches.contains_key(Path::new("sub")));
        assert!(!w.pending.contains_key(Path::new("sub")));

        // Kind flip dir -> file cleans up dir/watch state and child entries.
        fs::write(dir.path().join("sub/child.txt"), b"C").unwrap();
        w.sync_observed_path(Path::new("sub/child.txt")).unwrap();
        assert!(w.files.contains_key(Path::new("sub/child.txt")));
        fs::remove_dir_all(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub"), b"now-a-file").unwrap();
        w.sync_observed_path(Path::new("sub")).unwrap();
        assert!(!w.dirs.contains_key(Path::new("sub")));
        assert!(!w.watches.contains_key(Path::new("sub")));
        assert!(!w.files.contains_key(Path::new("sub/child.txt")));
        assert_eq!(
            w.files.get(Path::new("sub")).unwrap().hash,
            sheaf_core::blob::hash_bytes(b"now-a-file")
        );

        // Delete synced path removes from files and cancels pending Remove.
        fs::remove_file(dir.path().join("new.txt")).unwrap();
        w.sync_observed_path(Path::new("new.txt")).unwrap();
        assert!(!w.files.contains_key(Path::new("new.txt")));
        assert!(!w.pending.contains_key(Path::new("new.txt")));

        // Hard-ignored and root paths are safely ignored; escapes return InvalidInput.
        w.sync_observed_path(Path::new("")).unwrap();
        w.sync_observed_path(Path::new(".")).unwrap();
        w.sync_observed_path(Path::new(".git/HEAD")).unwrap();
        w.sync_observed_path(Path::new(".sheaf/FORMAT")).unwrap();
        assert_eq!(
            w.sync_observed_path(Path::new("../outside")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            w.sync_observed_path(Path::new("/outside/nope")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        // Subsequent fast_queue_barrier & mutation_barrier emit 0 duplicates for synced paths.
        fs::remove_file(dir.path().join("scratch~")).unwrap();
        w.fast_queue_barrier(&mut sink).unwrap();
        w.mutation_barrier(&mut sink).unwrap();
        assert!(
            sink.events.is_empty(),
            "synced paths must emit zero events on barriers: {:?}",
            sink.events
        );
    }
}