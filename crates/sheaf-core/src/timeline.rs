//! In-memory store model, mask history, and pure transaction planning
//! (design §3.6, §3.6.2, §3.7, §3.9, §4.6, §5.1, §5.2).
//!
//! A [`Timeline`] is the in-memory model of one store: a per-file
//! [`FileDag`] plus a hot [`FugueTree`], the store-wide [`DirLog`], one
//! [`ViewState`] per View, chapters, and an actor registry. Blob bytes are not
//! resident: every replay, read, and planning operation takes an injected
//! [`BlobSource`] (the store passes its `BlobStore`; tests use `MemBlobs`).
//! The model is rebuilt from the WAL through the `apply_*` methods, one per
//! record kind — including `Compact` and `Regenesis` — and it never touches
//! the worktree.
//!
//! Planning is pure: every `plan_*` method takes `&self` and returns a
//! [`Planned`] — the records to append (with ids allocated from a
//! caller-supplied Lsn), the [`TxnPlan`] with its worktree writes, and the
//! new blob bytes to store before `TxnBegin` — or a [`PlanError`] carrying
//! every hazard across all files (§3.9 step 1, I5).
//!
//! # Lsn allocation
//!
//! `PlanCtx::next_lsn` is the Lsn the WAL will assign to the transaction's
//! `TxnBegin`; it becomes [`TxnPlan::id`]. The records the plan appends take
//! `next_lsn + 1`, `next_lsn + 2`, … in [`Planned::records`] order, which is
//! why a planned Sheet or DirOp id always equals the Lsn the WAL will give
//! it. Mask transitions are recorded in the mask history at the transaction's
//! Lsn.
//!
//! # Exact-state shortcut (§3.6)
//!
//! Every live mask of every `(view, file)` pair and every live dir mask is
//! recorded with the Lsn that produced it, indexed by
//! [`Mask::fingerprint`] and confirmed by mask equality. A text transition
//! whose target mask was once live is hazard-free and skips the detector.
//!
//! # Sequential captures
//!
//! A capture whose `parents` is the View's current mask (the common save
//! path) is a sequential append: `Δ_off = ∅`, so `OrphanedEdit` and
//! `ResurrectionCollision` cannot fire, and every other sheet visible in the
//! target mask is in `parents`, so `saw` holds for every `ConcurrentOverlap`
//! contributor pair. Detection is therefore provably empty for that
//! transition (§3.6.1) and is skipped exactly as the exact-state shortcut is
//! skipped; every other transition runs the real detector.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use crate::blob::{BlobError, BlobHash, BlobSource, MemBlobs, hash_bytes};
use crate::chapter::{ActorScope, Chapter, SessionKey};
use crate::classify::{ClassifyRules, classify};
use crate::compact::{CompactError, apply_compaction, identity_sequence, plan_compaction};
use crate::content::{
    ResolveError, Resolved, resolve as resolve_content, resolve_without_tree,
};
use crate::dag::{DagError, FileDag};
use crate::detect::{DetectError, detect_text};
use crate::diff::{ApplyError, apply as apply_ops, payload_for_capture};
use crate::dirop::{DirOp, EntryKind, RelPath};
use crate::hazard::{ConflictPolicy, Hazard, HazardOptions, LineRange, OrphanKind};
use crate::ids::{ActorId, ChapterId, DirOpId, FileId, Lsn, OpGroupId, SheetId, ViewId};
use crate::mask::Mask;
use crate::pathmap::{
    DirBuildError, DirLog, DirLogError, PathState, PathStateError, cascade_off, check_transition,
};
use crate::retention::{
    RegenesisError, apply_regenesis, horizon as retention_horizon,
    plan_regenesis as retention_plan_regenesis,
};
use crate::metadata::{AnnotationInfo, AnnotationRecord, AnnotationTarget, Branch};
use crate::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use crate::tree::{FugueTree, NodeKey, RunId, Span, TreeError};
use crate::txn::{DirPlan, DirStep, FileImage, FilePlan, MaterializeStep, TxnKind, TxnPlan};

/// Reserved [`ActorId`] for Sheets Sheaf writes itself (conflict Sheets,
/// §3.6.2). The registry interns it at construction.
pub const SHEAF_ACTOR: ActorId = 0;

/// The mode a file has when no `Meta` Sheet is in its mask (§3.1): "the mode
/// at creation", which is the mode observed by the first capture.
pub const DEFAULT_FILE_MODE: u32 = 0o644;

/// Mode used for tracked empty directories (§3.7); `DirOp`s carry no mode.
pub const DEFAULT_DIR_MODE: u32 = 0o755;

/// Default `[conflict] cascade_limit` (§3.6.2, §6.2).
pub const DEFAULT_CASCADE_LIMIT: usize = 20;

/// Bounded drift re-planning rounds (§3.9 step 3): each round captures the
/// observed drift and re-plans, so a changing worktree must converge.
pub const MAX_DRIFT_ROUNDS: usize = 8;

// ---------------------------------------------------------------------------
// Actor registry
// ---------------------------------------------------------------------------

/// Interned actor descriptors (§1.4) such as `human/vscode`, `agent/claude`,
/// `git`, and `sheaf`.
#[derive(Clone, Debug)]
pub struct ActorRegistry {
    names: Vec<String>,
    ids: HashMap<String, ActorId>,
}

impl Default for ActorRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ActorRegistry {
    /// A registry with only the reserved [`SHEAF_ACTOR`].
    pub fn new() -> Self {
        let mut registry = ActorRegistry {
            names: Vec::new(),
            ids: HashMap::new(),
        };
        registry.names.push("sheaf".to_string());
        registry.ids.insert("sheaf".to_string(), SHEAF_ACTOR);
        registry
    }

    /// Intern `name`, returning the existing id when present.
    pub fn intern(&mut self, name: &str) -> ActorId {
        if let Some(&id) = self.ids.get(name) {
            return id;
        }
        let id = self.names.len() as ActorId;
        self.names.push(name.to_string());
        self.ids.insert(name.to_string(), id);
        id
    }

    pub fn id(&self, name: &str) -> Option<ActorId> {
        self.ids.get(name).copied()
    }

    pub fn name(&self, id: ActorId) -> Option<&str> {
        self.names.get(id as usize).map(String::as_str)
    }
}

// ---------------------------------------------------------------------------
// Mask history
// ---------------------------------------------------------------------------

/// Every live mask of one `(view, file)` pair (or of a view's dir mask) with
/// the Lsn that produced it. Drives rewind-by-Lsn and the exact-state
/// shortcut: a fingerprint hit is confirmed by mask equality.
///
/// A compaction or re-genesis rewrite (§3.8.4) expires the entries it cannot
/// validate across the rewrite: an expired entry is removed from the
/// exact-state index, never silently aliased, and resolving it returns
/// [`TimelineError::ExpiredReference`].
#[derive(Clone, Debug, Default)]
struct MaskLog {
    entries: Vec<MaskEntry>,
    by_fingerprint: HashMap<[u8; 32], Vec<usize>>,
}

#[derive(Clone, Debug)]
struct MaskEntry {
    lsn: Lsn,
    mask: Mask,
    /// The history generation that expired this entry (§3.8.4).
    expired: Option<u64>,
}

impl MaskLog {
    fn record(&mut self, lsn: Lsn, mask: &Mask) {
        if let Some(last) = self.entries.last() {
            if last.mask == *mask {
                return;
            }
            if last.lsn == lsn {
                // One transaction records at most one transition per file;
                // tolerate a repeated record by replacing it.
                self.entries.pop();
                self.reindex();
            } else {
                debug_assert!(
                    last.lsn < lsn,
                    "mask history must be recorded in Lsn order"
                );
            }
        }
        let fingerprint = mask.fingerprint();
        self.entries.push(MaskEntry {
            lsn,
            mask: mask.clone(),
            expired: None,
        });
        self.by_fingerprint
            .entry(fingerprint)
            .or_default()
            .push(self.entries.len() - 1);
    }

    fn reindex(&mut self) {
        self.by_fingerprint.clear();
        for (index, entry) in self.entries.iter().enumerate() {
            if entry.expired.is_some() {
                continue;
            }
            self.by_fingerprint
                .entry(entry.mask.fingerprint())
                .or_default()
                .push(index);
        }
    }

    /// The entry governing `lsn`: the last recorded entry whose Lsn is
    /// `<= lsn`, expired or not.
    fn governing(&self, lsn: Lsn) -> Option<&MaskEntry> {
        let index = self.entries.partition_point(|entry| entry.lsn <= lsn);
        index.checked_sub(1).map(|index| &self.entries[index])
    }

    /// The live mask at `lsn`: the last recorded non-expired mask whose Lsn
    /// is `<= lsn`.
    fn at(&self, lsn: Lsn) -> Option<&Mask> {
        let index = self.entries.partition_point(|entry| entry.lsn <= lsn);
        (0..index)
            .rev()
            .map(|index| &self.entries[index])
            .find(|entry| entry.expired.is_none())
            .map(|entry| &entry.mask)
    }

    /// The live mask immediately before `lsn`, if one was recorded.
    fn before(&self, lsn: Lsn) -> Option<&Mask> {
        let index = self.entries.partition_point(|entry| entry.lsn < lsn);
        (0..index)
            .rev()
            .map(|index| &self.entries[index])
            .find(|entry| entry.expired.is_none())
            .map(|entry| &entry.mask)
    }

    /// `true` iff `mask` was this pair's live mask at a logged Lsn `< before`
    /// (§3.6 exact-state shortcut). The empty mask counts when nothing was
    /// recorded yet or the last recorded mask was empty. Expired entries
    /// never count: only validated states are evidence that a state existed.
    fn is_historical(&self, mask: &Mask, before: Lsn) -> bool {
        if mask.is_empty() {
            return self.before(before).is_none_or(Mask::is_empty);
        }
        let Some(indices) = self.by_fingerprint.get(&mask.fingerprint()) else {
            return false;
        };
        indices.iter().any(|&index| {
            let entry = &self.entries[index];
            entry.expired.is_none() && entry.lsn < before && entry.mask == *mask
        })
    }
}

// ---------------------------------------------------------------------------
// Views and files
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct ViewState {
    /// Lsn of the record that created the View; rewinding before it is
    /// meaningless (the View did not exist).
    spawn_lsn: Lsn,
    masks: BTreeMap<FileId, Mask>,
    dir: Mask,
    mask_logs: BTreeMap<FileId, MaskLog>,
    dir_log: MaskLog,
    /// Cached projection of `dir` against `Timeline::dir_log`, invalidated
    /// whenever `dir` changes so repeated `path_state` queries stay O(1).
    path_cache: OnceLock<Arc<PathState>>,
}

impl ViewState {
    fn new(spawn_lsn: Lsn) -> Self {
        let mut dir_log = MaskLog::default();
        dir_log.record(spawn_lsn, &Mask::new());
        ViewState {
            spawn_lsn,
            masks: BTreeMap::new(),
            dir: Mask::new(),
            mask_logs: BTreeMap::new(),
            dir_log,
            path_cache: OnceLock::new(),
        }
    }
}

/// A [`FugueTree`] has no `Clone`; a checkpoint round-trip is the sanctioned
/// way to copy it (derived state is rebuilt on restore).
fn clone_tree(tree: &FugueTree) -> FugueTree {
    FugueTree::from_checkpoint(&tree.to_checkpoint())
        .expect("a checkpoint serialized from an in-memory tree is well formed")
}

#[derive(Debug)]
struct FileState {
    dag: FileDag,
    /// Lazily materialized Fugue tree. `None` for untouched `Whole`-only files
    /// (e.g. initial import) or after cold LRU eviction; rebuilt
    /// deterministically from `(dag, blobs)` on demand.
    tree: Mutex<Option<FugueTree>>,
    /// Monotonic access tick for LRU eviction of cold trees.
    last_touch: AtomicU64,
}

impl FileState {
    fn new(file: FileId, tick: u64) -> Self {
        FileState {
            dag: FileDag::new(file),
            tree: Mutex::new(None),
            last_touch: AtomicU64::new(tick),
        }
    }

    fn with_existing_tree(dag: FileDag, tree: FugueTree, tick: u64) -> Self {
        FileState {
            dag,
            tree: Mutex::new(Some(tree)),
            last_touch: AtomicU64::new(tick),
        }
    }

    fn has_conflict_sheet(&self) -> bool {
        self.dag
            .iter()
            .any(|sheet| sheet.flags.contains(SheetFlags::CONFLICT))
    }

    /// Locks and lazily hydrates the file's `FugueTree` if cold/evicted.
    fn lock_hydrated(
        &self,
        blobs: &dyn BlobSource,
        tick: u64,
    ) -> Result<MutexGuard<'_, Option<FugueTree>>, TimelineError> {
        self.last_touch.store(tick, Ordering::Relaxed);
        let mut guard = self.tree.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            let replay: Mask = self.dag.ids().collect();
            let built = FugueTree::build(&self.dag, &replay, blobs)?;
            *guard = Some(built);
        }
        Ok(guard)
    }
}

impl Clone for FileState {
    fn clone(&self) -> Self {
        let guard = self.tree.lock().unwrap_or_else(|e| e.into_inner());
        FileState {
            dag: self.dag.clone(),
            tree: Mutex::new(guard.as_ref().map(clone_tree)),
            last_touch: AtomicU64::new(self.last_touch.load(Ordering::Relaxed)),
        }
    }
}

// ---------------------------------------------------------------------------
// Timeline
// ---------------------------------------------------------------------------

/// The in-memory model of a store (design §3).
///
/// Build it by calling the `apply_*` methods in WAL order. Planning methods
/// never mutate it; [`Timeline::commit_planned`] applies a [`Planned`]'s
/// records and mask transitions exactly as replaying them would.
#[derive(Debug)]
pub struct Timeline {
    dir_log: DirLog,
    files: BTreeMap<FileId, FileState>,
    views: BTreeMap<ViewId, ViewState>,
    chapters: Vec<Chapter>,
    actors: ActorRegistry,
    sessions: BTreeMap<SessionKey, ActorId>,
    last_file_id: FileId,
    /// Largest Lsn of any applied record or transaction. Maintained
    /// incrementally so planning never walks history (§3.9 step 1).
    last_lsn: Lsn,
    sheet_file: HashMap<SheetId, FileId>,
    /// Per-file history generation (§3.8.4): bumped by every applied
    /// `Compact`/`Regenesis` record of that file. References expired by a
    /// rewrite carry the generation that expired them.
    generations: BTreeMap<FileId, u64>,
    /// Named branches (§5.1): registered by `apply_branch`, snapshotted by
    /// `branch_snapshot`. Branch masks are protected state masks in
    /// compaction and retention.
    branches: BTreeMap<String, Branch>,
    /// Confirmed OpGroup membership: authoritative explicit membership in
    /// addition to caller-declared `Sheet::op_group`.
    op_groups: BTreeMap<OpGroupId, Vec<SheetId>>,
    /// Reverse index of confirmed OpGroup membership.
    op_group_index: BTreeMap<SheetId, OpGroupId>,
    /// OpGroups expired by a history rewrite (§3.8.4): the rewrite partly
    /// destroyed their members, so the group is never silently aliased and
    /// its future operations refuse.
    expired_op_groups: BTreeMap<OpGroupId, u64>,
    /// Files that contain at least one `SheetFlags::CONFLICT` Sheet in their
    /// DAG (keeps `open_conflicts()` O(1) when the repository is conflict-free).
    conflict_files: BTreeSet<FileId>,
    /// Monotonic counter used to stamp `FileState::last_touch` for LRU tree
    /// eviction.
    access_clock: AtomicU64,
    /// Actor attribution for DirOps (populated on `commit_planned` when Sheets
    /// accompany DirOps, or via `AnnotationTarget::DirOps` / `set_dir_op_actor`).
    dir_op_actors: HashMap<DirOpId, ActorId>,
    /// Retroactive actor attribution for Sheets via `AnnotationTarget::Sheets`
    /// (`"actor"` or `"actor_id"` metadata); only consulted when `sheet.actor`
    /// resolves to `"unknown"` or is unregistered.
    sheet_annotation_actors: HashMap<SheetId, ActorId>,
    /// Chronological log of applied annotation records.
    annotations: Vec<AnnotationRecord>,
    /// Index from `external_ref` to annotated targets.
    external_ref_index: BTreeMap<String, Vec<AnnotationTarget>>,
    chapter_annotations: BTreeMap<ChapterId, AnnotationInfo>,
    op_group_annotations: BTreeMap<OpGroupId, AnnotationInfo>,
    sheet_annotations: BTreeMap<SheetId, AnnotationInfo>,
    dirop_annotations: BTreeMap<DirOpId, AnnotationInfo>,
    view_annotations: BTreeMap<ViewId, AnnotationInfo>,
    branch_annotations: BTreeMap<String, AnnotationInfo>,
    commit_frame_annotations: BTreeMap<Lsn, AnnotationInfo>,
}

impl Clone for Timeline {
    fn clone(&self) -> Self {
        Timeline {
            dir_log: self.dir_log.clone(),
            files: self.files.clone(),
            views: self.views.clone(),
            chapters: self.chapters.clone(),
            actors: self.actors.clone(),
            sessions: self.sessions.clone(),
            last_file_id: self.last_file_id,
            last_lsn: self.last_lsn,
            sheet_file: self.sheet_file.clone(),
            generations: self.generations.clone(),
            branches: self.branches.clone(),
            op_groups: self.op_groups.clone(),
            op_group_index: self.op_group_index.clone(),
            expired_op_groups: self.expired_op_groups.clone(),
            conflict_files: self.conflict_files.clone(),
            access_clock: AtomicU64::new(self.access_clock.load(Ordering::Relaxed)),
            dir_op_actors: self.dir_op_actors.clone(),
            sheet_annotation_actors: self.sheet_annotation_actors.clone(),
            annotations: self.annotations.clone(),
            external_ref_index: self.external_ref_index.clone(),
            chapter_annotations: self.chapter_annotations.clone(),
            op_group_annotations: self.op_group_annotations.clone(),
            sheet_annotations: self.sheet_annotations.clone(),
            dirop_annotations: self.dirop_annotations.clone(),
            view_annotations: self.view_annotations.clone(),
            branch_annotations: self.branch_annotations.clone(),
            commit_frame_annotations: self.commit_frame_annotations.clone(),
        }
    }
}

impl Default for Timeline {
    fn default() -> Self {
        Self::new()
    }
}

impl Timeline {
    /// A timeline with View 0 and no files, chapters, or records.
    pub fn new() -> Self {
        let mut views = BTreeMap::new();
        views.insert(0, ViewState::new(0));
        Timeline {
            dir_log: DirLog::new(),
            files: BTreeMap::new(),
            views,
            chapters: Vec::new(),
            actors: ActorRegistry::new(),
            sessions: BTreeMap::new(),
            last_file_id: 0,
            last_lsn: 0,
            sheet_file: HashMap::new(),
            generations: BTreeMap::new(),
            branches: BTreeMap::new(),
            op_groups: BTreeMap::new(),
            op_group_index: BTreeMap::new(),
            expired_op_groups: BTreeMap::new(),
            conflict_files: BTreeSet::new(),
            access_clock: AtomicU64::new(0),
            dir_op_actors: HashMap::new(),
            sheet_annotation_actors: HashMap::new(),
            annotations: Vec::new(),
            external_ref_index: BTreeMap::new(),
            chapter_annotations: BTreeMap::new(),
            op_group_annotations: BTreeMap::new(),
            sheet_annotations: BTreeMap::new(),
            dirop_annotations: BTreeMap::new(),
            view_annotations: BTreeMap::new(),
            branch_annotations: BTreeMap::new(),
            commit_frame_annotations: BTreeMap::new(),
        }
    }

    fn next_tick(&self) -> u64 {
        self.access_clock.fetch_add(1, Ordering::Relaxed) + 1
    }

    // -- read access ------------------------------------------------------

    pub fn actors(&self) -> &ActorRegistry {
        &self.actors
    }

    /// Intern an actor descriptor.
    pub fn intern_actor(&mut self, name: &str) -> ActorId {
        self.actors.intern(name)
    }

    /// Associate a writer session with an actor (`[actors]` resolution,
    /// §4.6). Session-scoped Chapters (§5.1) filter by this mapping because
    /// [`Sheet`] itself carries no session.
    pub fn register_session(&mut self, session: SessionKey, actor: ActorId) {
        self.sessions.insert(session, actor);
    }

    pub fn session_actor(&self, session: &SessionKey) -> Option<ActorId> {
        self.sessions.get(session).copied()
    }

    pub fn dir_log(&self) -> &DirLog {
        &self.dir_log
    }

    pub fn dir_op_actor(&self, id: DirOpId) -> Option<ActorId> {
        self.dir_op_actors.get(&id).copied()
    }

    pub fn set_dir_op_actor(&mut self, id: DirOpId, actor: ActorId) {
        self.dir_op_actors.insert(id, actor);
    }

    /// Effective actor of `sheet`.
    ///
    /// When `sheet.actor` resolves to `"unknown"` (or is unregistered in
    /// [`ActorRegistry`]), returns any actor attributed via
    /// `AnnotationTarget::Sheets` (`"actor"` or `"actor_id"` metadata); known
    /// non-`"unknown"` Sheet actors are never overridden.
    pub fn sheet_effective_actor(&self, sheet: &Sheet) -> ActorId {
        match self.actors.name(sheet.actor) {
            None | Some("unknown") => self
                .sheet_annotation_actors
                .get(&sheet.id)
                .copied()
                .unwrap_or(sheet.actor),
            Some(_) => sheet.actor,
        }
    }

    pub fn last_file_id(&self) -> FileId {
        self.last_file_id
    }

    /// Largest Lsn of any record or transaction applied to this timeline.
    pub fn last_lsn(&self) -> Lsn {
        self.last_lsn
    }

    /// The file's history generation (§3.8.4).
    pub fn generation(&self, file: FileId) -> u64 {
        self.generations.get(&file).copied().unwrap_or(0)
    }

    // -- branches (§5.1) ---------------------------------------------------

    /// Snapshot `view`'s current state as a named branch. `at` is the
    /// current state Lsn. Pure: registering the branch is
    /// [`Self::apply_branch`]'s job — a branch record travels with the
    /// transaction that names it.
    pub fn branch_snapshot(
        &self,
        view: ViewId,
        name: String,
    ) -> Result<Branch, TimelineError> {
        let state = self.view_state(view)?;
        Ok(Branch {
            name,
            view,
            at: self.last_lsn,
            masks: state.masks.clone(),
            dir: state.dir.clone(),
        })
    }

    /// Snapshot `view`'s masks and dir mask at `lsn` as a [`Branch`].
    pub fn branch_snapshot_at(
        &self,
        view: ViewId,
        name: String,
        lsn: Lsn,
    ) -> Result<Branch, TimelineError> {
        let state = self.view_state(view)?;
        let dir = self.dir_mask_at(view, lsn)?;
        let mut masks = BTreeMap::new();
        for &file in state.masks.keys() {
            let mask = self.mask_at(view, file, lsn)?;
            if !mask.is_empty() {
                masks.insert(file, mask);
            }
        }
        Ok(Branch {
            name,
            view,
            at: lsn,
            masks,
            dir,
        })
    }

    /// Register a branch (replay of a `Branch` record). A branch of the
    /// same name is replaced: the last record wins.
    pub fn apply_branch(&mut self, branch: Branch) -> Result<(), TimelineError> {
        if !self.views.contains_key(&branch.view) {
            return Err(TimelineError::UnknownView(branch.view));
        }
        self.branches.insert(branch.name.clone(), branch);
        Ok(())
    }

    /// Remove a branch by name (replay of a `BranchDelete` record).
    /// Returns `true` if the branch existed.
    pub fn apply_branch_delete(&mut self, name: &str) -> bool {
        self.branches.remove(name).is_some()
    }

    /// Every registered branch, by name.
    pub fn branches(&self) -> &BTreeMap<String, Branch> {
        &self.branches
    }

    // -- annotations (Phase 2 metadata) -----------------------------------

    /// Replay one [`AnnotationRecord`]: store it in chronological order,
    /// index any `external_ref`, merge metadata per target, and attribute
    /// `Sheet` and `DirOp` actors when `"actor"` or `"actor_id"` metadata is
    /// present.
    pub fn apply_annotation(&mut self, ann: AnnotationRecord) {
        if let Some(ext_ref) = &ann.external_ref {
            let list = self
                .external_ref_index
                .entry(ext_ref.clone())
                .or_default();
            if !list.contains(&ann.target) {
                list.push(ann.target.clone());
            }
        }
        let resolved_actor = match &ann.target {
            AnnotationTarget::Sheets(_) | AnnotationTarget::DirOps(_) => {
                self.resolve_annotation_actor(&ann.metadata)
            }
            _ => None,
        };
        match &ann.target {
            AnnotationTarget::Chapter(id) => {
                merge_annotation_info(self.chapter_annotations.entry(*id).or_default(), &ann);
            }
            AnnotationTarget::OpGroup(id) => {
                merge_annotation_info(self.op_group_annotations.entry(*id).or_default(), &ann);
            }
            AnnotationTarget::Sheets(mask) => {
                for sid in mask.iter() {
                    merge_annotation_info(self.sheet_annotations.entry(sid).or_default(), &ann);
                    if let Some(actor_id) = resolved_actor {
                        if self.actors.name(actor_id) != Some("unknown") {
                            self.sheet_annotation_actors.insert(sid, actor_id);
                        }
                    }
                }
            }
            AnnotationTarget::DirOps(mask) => {
                for did in mask.iter() {
                    merge_annotation_info(self.dirop_annotations.entry(did).or_default(), &ann);
                    if let Some(actor_id) = resolved_actor {
                        self.dir_op_actors.insert(did, actor_id);
                    }
                }
            }
            AnnotationTarget::View(id) => {
                merge_annotation_info(self.view_annotations.entry(*id).or_default(), &ann);
            }
            AnnotationTarget::Branch(name) => {
                merge_annotation_info(
                    self.branch_annotations.entry(name.clone()).or_default(),
                    &ann,
                );
            }
            AnnotationTarget::CommitFrame(lsn) => {
                merge_annotation_info(
                    self.commit_frame_annotations.entry(*lsn).or_default(),
                    &ann,
                );
            }
        }
        self.annotations.push(ann);
    }

    fn resolve_annotation_actor(&mut self, metadata: &BTreeMap<String, String>) -> Option<ActorId> {
        metadata
            .get("actor")
            .filter(|name| !name.is_empty())
            .map(|name| self.intern_actor(name))
            .or_else(|| {
                metadata
                    .get("actor_id")
                    .filter(|raw| !raw.is_empty())
                    .map(|raw| {
                        raw.parse::<ActorId>()
                            .unwrap_or_else(|_| self.intern_actor(raw))
                    })
            })
    }

    pub fn annotations(&self) -> &[AnnotationRecord] {
        &self.annotations
    }

    pub fn chapter_annotation(&self, id: ChapterId) -> Option<&AnnotationInfo> {
        self.chapter_annotations.get(&id)
    }

    pub fn op_group_annotation(&self, id: OpGroupId) -> Option<&AnnotationInfo> {
        self.op_group_annotations.get(&id)
    }

    pub fn sheet_annotation(&self, id: SheetId) -> Option<&AnnotationInfo> {
        self.sheet_annotations.get(&id)
    }

    pub fn dirop_annotation(&self, id: DirOpId) -> Option<&AnnotationInfo> {
        self.dirop_annotations.get(&id)
    }

    pub fn view_annotation(&self, id: ViewId) -> Option<&AnnotationInfo> {
        self.view_annotations.get(&id)
    }

    pub fn branch_annotation(&self, name: &str) -> Option<&AnnotationInfo> {
        self.branch_annotations.get(name)
    }

    pub fn commit_frame_annotation(&self, lsn: Lsn) -> Option<&AnnotationInfo> {
        self.commit_frame_annotations.get(&lsn)
    }

    pub fn targets_for_external_ref_prefix(&self, prefix: &str) -> Vec<&AnnotationTarget> {
        let mut out = Vec::new();
        for (key, targets) in self.external_ref_index.range(prefix.to_owned()..) {
            if !key.starts_with(prefix) {
                break;
            }
            for target in targets {
                if !out.contains(&target) {
                    out.push(target);
                }
            }
        }
        out
    }

    // -- confirmed OpGroups (Phase2 bulk writes) ---------------------------

    /// Record a confirmed OpGroup's explicit membership (replay of an
    /// `OpGroup` record). Every Sheet must exist. Confirmed membership is
    /// authoritative in addition to caller-declared [`Sheet::op_group`].
    pub fn apply_op_group(
        &mut self,
        id: OpGroupId,
        sheets: Vec<SheetId>,
    ) -> Result<(), TimelineError> {
        for &sheet in &sheets {
            if !self.sheet_file.contains_key(&sheet) {
                return Err(TimelineError::UnknownSheet(sheet))
            }
        }
        self.op_groups.insert(id, sheets.clone());
        for sheet in sheets {
            self.op_group_index.insert(sheet, id);
        }
        Ok(())
    }

    /// The group a Sheet belongs to: confirmed membership first, then the
    /// caller-declared `Sheet::op_group` field.
    pub fn op_group_of(&self, sheet: SheetId) -> Option<OpGroupId> {
        if let Some(group) = self.op_group_index.get(&sheet) {
            return Some(*group);
        }
        self.sheet_file.get(&sheet).and_then(|file| {
            self.files
                .get(file)
                .and_then(|state| state.dag.get(sheet))
                .and_then(|sheet| sheet.op_group)
        })
    }

    /// A group's members: confirmed membership plus every caller-declared
    /// `Sheet::op_group` field naming the group. [`Target::OpGroup`]
    /// resolves the same set.
    pub fn op_group_members(&self, id: OpGroupId) -> Vec<SheetId> {
        let mut members: Vec<SheetId> =
            self.op_groups.get(&id).cloned().unwrap_or_default();
        for state in self.files.values() {
            for sheet in state.dag.iter() {
                if sheet.op_group == Some(id) && !members.contains(&sheet.id) {
                    members.push(sheet.id);
                }
            }
        }
        members.sort_unstable();
        members
    }

    pub fn is_op_group_expired(&self, id: OpGroupId) -> bool {
        self.expired_op_groups.contains_key(&id)
    }

    pub fn view_ids(&self) -> impl DoubleEndedIterator<Item = ViewId> + '_ {
        self.views.keys().copied()
    }

    pub fn has_view(&self, view: ViewId) -> bool {
        self.views.contains_key(&view)
    }

    pub fn file_ids(&self) -> impl DoubleEndedIterator<Item = FileId> + '_ {
        self.files.keys().copied()
    }

    pub fn file_dag(&self, file: FileId) -> Option<&FileDag> {
        self.files.get(&file).map(|state| &state.dag)
    }

    /// Runs `f` with the file's hydrated [`FugueTree`], building it lazily from
    /// `(dag, blobs)` if it was cold or evicted. Returns `Ok(None)` if `file`
    /// is unknown.
    pub fn with_file_tree<R>(
        &self,
        file: FileId,
        blobs: &dyn BlobSource,
        f: impl FnOnce(&FugueTree) -> R,
    ) -> Result<Option<R>, TimelineError> {
        let Some(state) = self.files.get(&file) else {
            return Ok(None);
        };
        let guard = state.lock_hydrated(blobs, self.next_tick())?;
        Ok(Some(f(guard.as_ref().expect("hydrated"))))
    }

    /// Number of files that currently have a resident `FugueTree` in memory.
    pub fn resident_tree_count(&self) -> usize {
        self.files
            .values()
            .filter(|state| state.tree.lock().unwrap_or_else(|e| e.into_inner()).is_some())
            .count()
    }

    /// Evicts cold `FugueTree`s in LRU order so at most `max_resident` remain
    /// cached in memory. Files with conflict Sheets are never evicted so
    /// [`Self::open_conflicts`] remains blob-free and O(conflicts).
    /// Returns the number of evicted trees.
    pub fn evict_cold_trees(&mut self, max_resident: usize) -> usize {
        let mut evictable: Vec<(u64, FileId)> = Vec::new();
        for (&file, state) in &mut self.files {
            if state.tree.get_mut().unwrap_or_else(|e| e.into_inner()).is_some()
                && !state.has_conflict_sheet()
            {
                evictable.push((state.last_touch.load(Ordering::Relaxed), file));
            }
        }
        if evictable.len() <= max_resident {
            return 0;
        }
        evictable.sort_unstable_by_key(|&(tick, _)| tick);
        let to_evict = evictable.len() - max_resident;
        for &(_, file) in &evictable[..to_evict] {
            if let Some(state) = self.files.get_mut(&file) {
                *state.tree.get_mut().unwrap_or_else(|e| e.into_inner()) = None;
            }
        }
        to_evict
    }

    pub fn sheet_file(&self, sheet: SheetId) -> Option<FileId> {
        self.sheet_file.get(&sheet).copied()
    }

    /// The View's live mask for `file` (empty when it was never touched).
    pub fn mask(&self, view: ViewId, file: FileId) -> Result<Mask, TimelineError> {
        let state = self.view_state(view)?;
        Ok(state.masks.get(&file).cloned().unwrap_or_default())
    }

    /// Every per-file mask of the View, ascending by `FileId`.
    pub fn masks(&self, view: ViewId) -> Result<&BTreeMap<FileId, Mask>, TimelineError> {
        Ok(&self.view_state(view)?.masks)
    }

    pub fn dir_mask(&self, view: ViewId) -> Result<Mask, TimelineError> {
        Ok(self.view_state(view)?.dir.clone())
    }

    /// The live mask of `(view, file)` at `lsn` (§5.1 rewind). A reference
    /// expired by a rewrite (§3.8.4) returns
    /// [`TimelineError::ExpiredReference`]; it is never silently aliased.
    pub fn mask_at(&self, view: ViewId, file: FileId, lsn: Lsn) -> Result<Mask, TimelineError> {
        let state = self.view_state(view)?;
        let Some(log) = state.mask_logs.get(&file) else {
            return Ok(Mask::new());
        };
        match log.governing(lsn) {
            None => Ok(Mask::new()),
            Some(entry) => match entry.expired {
                Some(generation) => Err(TimelineError::ExpiredReference {
                    file,
                    lsn,
                    generation,
                }),
                None => Ok(entry.mask.clone()),
            },
        }
    }

    /// The View's live dir mask at `lsn` (§5.1 rewind).
    pub fn dir_mask_at(&self, view: ViewId, lsn: Lsn) -> Result<Mask, TimelineError> {
        let state = self.view_state(view)?;
        Ok(state.dir_log.at(lsn).cloned().unwrap_or_default())
    }

    /// The View's live [`PathState`] at `lsn` (derived from [`Self::dir_mask_at`]).
    pub fn path_state_at(&self, view: ViewId, lsn: Lsn) -> Result<PathState, TimelineError> {
        let dir_mask = self.dir_mask_at(view, lsn)?;
        self.dir_log
            .path_state(&dir_mask)
            .map_err(TimelineError::from)
    }

    pub fn path_state(&self, view: ViewId) -> Result<PathState, TimelineError> {
        Ok((*self.path_state_arc(view)?).clone())
    }

    /// Cached shared view of `view`'s live [`PathState`] (O(1) on cache hit).
    pub fn path_state_arc(&self, view: ViewId) -> Result<Arc<PathState>, TimelineError> {
        let state = self.view_state(view)?;
        if let Some(cached) = state.path_cache.get() {
            return Ok(Arc::clone(cached));
        }
        let built = Arc::new(self.dir_log.path_state(&state.dir)?);
        Ok(Arc::clone(state.path_cache.get_or_init(|| built)))
    }

    /// Resolve a View's projection of one file; `None` when the mask is empty
    /// (no effective content).
    pub fn project(
        &self,
        view: ViewId,
        file: FileId,
        blobs: &dyn BlobSource,
    ) -> Result<Option<Resolved>, TimelineError> {
        let mask = self.mask(view, file)?;
        if mask.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.resolve_mask(file, &mask, blobs)?))
    }

    pub fn chapters(&self) -> &[Chapter] {
        &self.chapters
    }

    fn view_state(&self, view: ViewId) -> Result<&ViewState, TimelineError> {
        self.views
            .get(&view)
            .ok_or(TimelineError::UnknownView(view))
    }

    fn view_state_mut(&mut self, view: ViewId) -> Result<&mut ViewState, TimelineError> {
        self.views
            .get_mut(&view)
            .ok_or(TimelineError::UnknownView(view))
    }

    // -- replay: one method per WAL record kind ---------------------------

    /// Replay one Sheet (§3.1), reading `Whole` payloads from `blobs`.
    pub fn apply_sheet(
        &mut self,
        sheet: Sheet,
        blobs: &dyn BlobSource,
    ) -> Result<(), TimelineError> {
        let file = sheet.file_id;
        let is_conflict = sheet.flags.contains(SheetFlags::CONFLICT);
        let eager_tree = is_conflict || matches!(sheet.payload, SheetPayload::TextOps(_));
        let tick = self.next_tick();
        self.files
            .entry(file)
            .or_insert_with(|| FileState::new(file, tick));
        let state = self.files.get_mut(&file).expect("inserted just above");
        state.last_touch.store(tick, Ordering::Relaxed);
        state.dag.insert(sheet.clone())?;
        let slot = state.tree.get_mut().unwrap_or_else(|e| e.into_inner());
        if let Some(tree) = slot.as_mut() {
            if let Err(error) = tree.extend(&state.dag, sheet.id, blobs) {
                // The tree refuses to guess placement when a dependency was not
                // replayed. A full rebuild from the DAG is deterministic, so try
                // that before surfacing the error.
                let replay: Mask = state.dag.ids().collect();
                match FugueTree::build(&state.dag, &replay, blobs) {
                    Ok(rebuilt) => *tree = rebuilt,
                    Err(_) => return Err(error.into()),
                }
            }
        } else if eager_tree {
            // Hydrate when a file transitions into TextOps CRDT editing or
            // carries a conflict Sheet (untouched Whole-only files stay cold
            // with zero FugueTree allocation).
            let replay: Mask = state.dag.ids().collect();
            *slot = Some(FugueTree::build(&state.dag, &replay, blobs)?);
        }
        if is_conflict {
            self.conflict_files.insert(file);
        }
        self.last_lsn = self.last_lsn.max(sheet.id);
        self.sheet_file.insert(sheet.id, file);
        Ok(())
    }

    /// Replay a per-file mask transition (`MaskTransition` record). Offsets
    /// are applied before ons. `txn` is the transaction's Lsn and stamps the
    /// mask history.
    pub fn apply_mask_transition(
        &mut self,
        view: ViewId,
        file: FileId,
        on: &[SheetId],
        off: &[SheetId],
        txn: Lsn,
    ) -> Result<(), TimelineError> {
        for id in off.iter().chain(on.iter()) {
            let actual = self
                .sheet_file
                .get(id)
                .copied()
                .ok_or(TimelineError::UnknownSheet(*id))?;
            if actual != file {
                return Err(TimelineError::SheetWrongFile {
                    sheet: *id,
                    expected: file,
                    actual,
                });
            }
        }
        let state = self.view_state_mut(view)?;
        if let Some(last) = state
            .mask_logs
            .get(&file)
            .and_then(|log| log.entries.last())
        {
            if txn < last.lsn {
                return Err(TimelineError::LsnOutOfOrder {
                    view,
                    file: Some(file),
                    lsn: txn,
                });
            }
        }
        let mask = state.masks.entry(file).or_default();
        for id in off {
            mask.remove(*id);
        }
        for id in on {
            mask.insert(*id);
        }
        let current = mask.clone();
        state
            .mask_logs
            .entry(file)
            .or_default()
            .record(txn, &current);
        self.last_lsn = self.last_lsn.max(txn);
        Ok(())
    }

    /// Replay a View's dir-mask transition (§3.7).
    pub fn apply_dir_mask_transition(
        &mut self,
        view: ViewId,
        on: &[DirOpId],
        off: &[DirOpId],
        txn: Lsn,
    ) -> Result<(), TimelineError> {
        for id in off.iter().chain(on.iter()) {
            if self.dir_log.get(*id).is_none() {
                return Err(TimelineError::UnknownDirOp(*id));
            }
        }
        let state = self.view_state_mut(view)?;
        if let Some(last) = state.dir_log.entries.last() {
            if txn < last.lsn {
                return Err(TimelineError::LsnOutOfOrder {
                    view,
                    file: None,
                    lsn: txn,
                });
            }
        }
        for id in off {
            state.dir.remove(*id);
        }
        for id in on {
            state.dir.insert(*id);
        }
        if !off.is_empty() || !on.is_empty() {
            state.path_cache.take();
        }
        let current = state.dir.clone();
        state.dir_log.record(txn, &current);
        self.last_lsn = self.last_lsn.max(txn);
        Ok(())
    }

    /// Replay one DirOp (§3.7).
    pub fn apply_dir_op(&mut self, op: DirOp) -> Result<(), TimelineError> {
        let file = op.file_id;
        self.last_lsn = self.last_lsn.max(op.id);
        self.dir_log.append(op)?;
        self.last_file_id = self.last_file_id.max(file);
        Ok(())
    }

    /// Replay one Chapter (§5.1).
    pub fn apply_chapter(&mut self, chapter: Chapter) -> Result<(), TimelineError> {
        if !self.views.contains_key(&chapter.view_id) {
            return Err(TimelineError::UnknownView(chapter.view_id));
        }
        if self
            .chapters
            .iter()
            .any(|existing| existing.id == chapter.id)
        {
            return Err(TimelineError::ChapterExists(chapter.id));
        }
        let index = self
            .chapters
            .partition_point(|existing| existing.lsn <= chapter.lsn);
        self.last_lsn = self.last_lsn.max(chapter.lsn).max(chapter.id);
        self.chapters.insert(index, chapter);
        Ok(())
    }

    /// Replay a View record: create `view` as a copy of `from`'s masks and
    /// PathMap at `lsn` (§5.2). The record lands in Phase 3; Phase 1 exposes
    /// the state transition so Plans can target a second View.
    pub fn apply_view_spawn(
        &mut self,
        view: ViewId,
        from: ViewId,
        lsn: Lsn,
    ) -> Result<(), TimelineError> {
        if self.views.contains_key(&view) {
            return Err(TimelineError::ViewExists(view));
        }
        let source = self.view_state(from)?.clone();
        let mut spawned = ViewState::new(lsn);
        spawned.dir = source.dir.clone();
        // Replace the empty spawn-time dir mask with the copied one; this is
        // the same Lsn, so the history index is rebuilt in place.
        spawned.dir_log.record(lsn, &source.dir);
        for (file, mask) in source.masks {
            if mask.is_empty() {
                spawned.masks.insert(file, Mask::new());
                continue;
            }
            let mut log = MaskLog::default();
            log.record(lsn, &mask);
            spawned.mask_logs.insert(file, log);
            spawned.masks.insert(file, mask);
        }
        self.last_lsn = self.last_lsn.max(lsn);
        self.views.insert(view, spawned);
        Ok(())
    }

    /// Drop a non-primary View (replay of `ViewDrop`, §5.2). Refuses to drop
    /// View 0 (the main workspace view).
    pub fn apply_view_drop(&mut self, view: ViewId) -> Result<(), TimelineError> {
        if view == 0 || !self.views.contains_key(&view) {
            return Err(TimelineError::UnknownView(view));
        }
        self.views.remove(&view);
        Ok(())
    }

    // -- replay: compaction and re-genesis (§3.8.1, §3.8.3) ----------------

    /// Replay a `Compact` record (§3.8.1).
    ///
    /// The rewrite is recomputed from `members` with
    /// [`plan_compaction`](crate::compact::plan_compaction); the recorded
    /// `result` must equal the recomputed one. On any mismatch the timeline
    /// is left unchanged. Every live and historical mask containing all of
    /// `R` is rewritten through the alias table `R → S*` only after its
    /// identity sequence, kind, and mode validate across the rewrite; a mask
    /// naming only part of `R`, or failing validation, is expired (§3.8.4),
    /// never silently aliased.
    pub fn apply_compact(
        &mut self,
        file: FileId,
        members: &Mask,
        result: &Sheet,
        blobs: &dyn BlobSource,
    ) -> Result<(), TimelineError> {
        let state = self
            .files
            .get(&file)
            .ok_or(TimelineError::UnknownFile(file))?;
        let plan = plan_compaction(&state.dag, blobs, members, &[], &[], false)?;
        if plan.result != *result {
            return Err(TimelineError::CompactResultMismatch);
        }
        let covered = plan.members.clone();
        let target = plan.result.id;
        let clock = covered.max().unwrap_or(0);
        let generation = self.generations.get(&file).copied().unwrap_or(0) + 1;
        let new_dag = apply_compaction(&state.dag, &plan)?;
        self.rewrite_history(
            file,
            new_dag,
            &covered,
            target,
            &plan.key_map,
            generation,
            clock,
            blobs,
        )
    }

    /// Replay a `Regenesis` record (§3.8.3).
    ///
    /// The rewrite is recomputed from `horizon` with
    /// [`plan_regenesis`](crate::retention::plan_regenesis); `base`,
    /// `dropped`, and `base_mode` must equal the recomputed values. Live
    /// masks containing the whole horizon are rewritten to `{base}`; a live
    /// mask that contains only part of it rejects the record. Historical
    /// masks are rewritten only when they contain the whole horizon and
    /// validate across it; anything else is expired (§3.8.4) and is no
    /// longer rewindable.
    pub fn apply_regenesis(
        &mut self,
        file: FileId,
        horizon_set: &Mask,
        base: &Sheet,
        dropped: &Mask,
        base_mode: Option<u32>,
        blobs: &dyn BlobSource,
    ) -> Result<(), TimelineError> {
        let state = self
            .files
            .get(&file)
            .ok_or(TimelineError::UnknownFile(file))?;
        let plan = retention_plan_regenesis(
            &state.dag,
            blobs,
            horizon_set,
            std::slice::from_ref(horizon_set),
        )?;
        if plan.base != *base || plan.dropped != *dropped || plan.base_mode != base_mode {
            return Err(TimelineError::RegenesisMismatch);
        }
        let covered = plan.horizon.clone();
        let target = plan.base.id;
        let clock = covered.max().unwrap_or(0);
        let generation = self.generations.get(&file).copied().unwrap_or(0) + 1;
        let new_dag = apply_regenesis(&state.dag, &plan)?;
        self.rewrite_history(
            file,
            new_dag,
            &covered,
            target,
            &plan.key_map,
            generation,
            clock,
            blobs,
        )
    }

    /// Apply a compaction or re-genesis rewrite: install the new DAG and
    /// hot tree, then rewrite or expire every live and historical mask of
    /// the file (§3.8.4).
    ///
    /// A mask containing all of `covered` is rewritten through the alias
    /// table only when its identity sequence, resolved kind, and mode equal
    /// the originals across the rewrite. A mask naming only part of
    /// `covered`, or failing validation, is **expired**: removed from the
    /// exact-state index, never silently aliased. A live mask that is
    /// partial or fails validation refuses the whole record.
    #[allow(clippy::too_many_arguments)]
    fn rewrite_history(
        &mut self,
        file: FileId,
        dag: FileDag,
        covered: &Mask,
        target: SheetId,
        key_map: &BTreeMap<NodeKey, NodeKey>,
        generation: u64,
        clock: Lsn,
        blobs: &dyn BlobSource,
    ) -> Result<(), TimelineError> {
        let state = self
            .files
            .get(&file)
            .expect("the caller read this file's state moments ago");
        let old_dag = &state.dag;
        let old_tree_guard = state.lock_hydrated(blobs, self.next_tick())?;
        let old_tree = old_tree_guard.as_ref().expect("hydrated");
        let all: Mask = dag.ids().collect();
        let tree = FugueTree::build(&dag, &all, blobs)?;

        // Classify every live mask and historical entry against the old
        // state before it is replaced.
        let mut live: BTreeMap<ViewId, Rewrite> = BTreeMap::new();
        let mut history: BTreeMap<ViewId, Vec<Rewrite>> = BTreeMap::new();
        for (&view, view_state) in &self.views {
            if let Some(mask) = view_state.masks.get(&file) {
                live.insert(
                    view,
                    classify_rewritten(
                        old_dag, old_tree, mask, covered, target, key_map, &tree, &dag, blobs,
                    ),
                );
            }
            if let Some(log) = view_state.mask_logs.get(&file) {
                let entries = log
                    .entries
                    .iter()
                    .map(|entry| {
                        classify_rewritten(
                            old_dag,
                            old_tree,
                            &entry.mask,
                            covered,
                            target,
                            key_map,
                            &tree,
                            &dag,
                            blobs,
                        )
                    })
                    .collect();
                history.insert(view, entries);
            }
        }
        for decision in live.values() {
            match decision {
                Rewrite::Partial => return Err(TimelineError::PartialReplacedMask),
                Rewrite::Invalid => {
                    return Err(TimelineError::RewriteValidationFailed { file });
                }
                Rewrite::Keep | Rewrite::Apply(_) => {}
            }
        }

        // Branches are protected state masks (§5.1): classify their masks
        // with the same exact validation. A partial or invalid branch mask
        // refuses the record exactly like a live mask.
        let mut branch_decisions: BTreeMap<String, Rewrite> = BTreeMap::new();
        for (name, branch) in &self.branches {
            if let Some(mask) = branch.masks.get(&file) {
                branch_decisions.insert(
                    name.clone(),
                    classify_rewritten(
                        old_dag, old_tree, mask, covered, target, key_map, &tree, &dag, blobs,
                    ),
                );
            }
        }
        for decision in branch_decisions.values() {
            match decision {
                Rewrite::Partial => return Err(TimelineError::PartialReplacedMask),
                Rewrite::Invalid => {
                    return Err(TimelineError::RewriteValidationFailed { file });
                }
                Rewrite::Keep | Rewrite::Apply(_) => {}
            }
        }
        // Confirmed OpGroup membership follows the rewrite exactly: a full
        // cover aliases every member to `S*`; a partial cover expires the
        // group (§3.8.4: a partially destroyed group is never silently
        // aliased).
        let mut group_decisions: BTreeMap<OpGroupId, GroupRewrite> = BTreeMap::new();
        for (group, members) in &self.op_groups {
            let present = members.iter().filter(|id| covered.contains(**id)).count();
            if present == 0 {
                continue;
            }
            group_decisions.insert(
                *group,
                if present == members.len() {
                    GroupRewrite::Alias
                } else {
                    GroupRewrite::Expire
                },
            );
        }

        drop(old_tree_guard);
        let tick = self.next_tick();
        let file_state = FileState::with_existing_tree(dag, tree, tick);
        if file_state.has_conflict_sheet() {
            self.conflict_files.insert(file);
        } else {
            self.conflict_files.remove(&file);
        }
        self.files.insert(file, file_state);
        self.sheet_file
            .retain(|id, mapped| *mapped != file || all.contains(*id));
        for (&view, view_state) in &mut self.views {
            if let Some(mask) = view_state.masks.get_mut(&file) {
                if let Some(Rewrite::Apply(rewritten)) = live.get(&view) {
                    *mask = rewritten.clone();
                }
            }
            if let Some(log) = view_state.mask_logs.get_mut(&file) {
                let decisions = history.remove(&view).unwrap_or_default();
                for (entry, decision) in log.entries.iter_mut().zip(decisions) {
                    match decision {
                        Rewrite::Apply(rewritten) => entry.mask = rewritten,
                        Rewrite::Partial | Rewrite::Invalid => {
                            entry.expired = Some(generation);
                        }
                        Rewrite::Keep => {}
                    }
                }
                log.reindex();
            }
        }
        for (name, decision) in &branch_decisions {
            if let Rewrite::Apply(rewritten) = decision {
                if let Some(branch) = self.branches.get_mut(name) {
                    branch.masks.insert(file, rewritten.clone());
                }
            }
        }
        for (group, decision) in &group_decisions {
            match decision {
                GroupRewrite::Alias => {
                    let members = self.op_groups.get(group).cloned().unwrap_or_default();
                    self.op_groups.insert(*group, vec![target]);
                    for sheet in members {
                        if self.op_group_index.get(&sheet) == Some(group) {
                            self.op_group_index.remove(&sheet);
                        }
                    }
                    self.op_group_index.insert(target, *group);
                }
                GroupRewrite::Expire => {
                    self.expired_op_groups.insert(*group, generation);
                }
            }
        }
        self.generations.insert(file, generation);
        self.last_lsn = self.last_lsn.max(clock);
        Ok(())
    }

    /// Apply a [`Planned`]: append its records in Lsn order, then apply its
    /// mask transitions at `plan.id`. This is exactly what replaying those
    /// records from the WAL does. `blobs` supplies the store's durable blobs;
    /// the plan's new blobs are staged over it for the duration of the call.
    pub fn commit_planned(
        &mut self,
        planned: Planned,
        blobs: &dyn BlobSource,
    ) -> Result<(), TimelineError> {
        if !self.views.contains_key(&planned.plan.view) {
            return Err(TimelineError::UnknownView(planned.plan.view));
        }
        self.last_lsn = self.last_lsn.max(planned.plan.id);
        let mut new_blobs = MemBlobs::default();
        for (hash, bytes) in &planned.blobs {
            new_blobs.0.insert(*hash, bytes.clone());
        }
        let staged = StagedBlobs {
            extra: &new_blobs,
            base: blobs,
        };
        for record in planned.records() {
            match record {
                PlannedRecord::Sheet(sheet) => self.apply_sheet(sheet.clone(), &staged)?,
                PlannedRecord::DirOp(op) => self.apply_dir_op(op.clone())?,
                PlannedRecord::Compact(compact) => {
                    self.apply_compact(compact.file, &compact.members, &compact.result, &staged)?
                }
                PlannedRecord::Regenesis(regenesis) => self.apply_regenesis(
                    regenesis.file,
                    &regenesis.horizon,
                    &regenesis.base,
                    &regenesis.dropped,
                    regenesis.base_mode,
                    &staged,
                )?,
            }
        }
        let txn = planned.plan.id;
        for file_plan in &planned.plan.files {
            self.apply_mask_transition(
                planned.plan.view,
                file_plan.file,
                &file_plan.on,
                &file_plan.off,
                txn,
            )?;
        }
        self.apply_dir_mask_transition(
            planned.plan.view,
            &planned.plan.dir.on,
            &planned.plan.dir.off,
            txn,
        )?;
        if !planned.dirops.is_empty() && !planned.sheets.is_empty() {
            let unique_actor = {
                let first = planned.sheets[0].actor;
                planned
                    .sheets
                    .iter()
                    .all(|sheet| sheet.actor == first)
                    .then_some(first)
            };
            for op in &planned.dirops {
                if let Some(sheet) = planned
                    .sheets
                    .iter()
                    .find(|sheet| sheet.file_id == op.file_id)
                {
                    self.dir_op_actors.insert(op.id, sheet.actor);
                } else if let Some(actor) = unique_actor {
                    self.dir_op_actors.insert(op.id, actor);
                }
            }
        }
        if let Some((session, actor)) = planned.session {
            self.register_session(session, actor);
        }
        Ok(())
    }

    // -- conflict status (§3.6.2, §10.1 #15) ------------------------------

    /// Conflicts open in `view`: a conflict is open while any **marker byte**
    /// originating from its conflict Sheet is visible in the live mask
    /// (§3.6.2, §10.1 #15). A marker byte is a byte of a run whose full
    /// inserted bytes equal one of the diff3 marker literals; the "theirs"
    /// text is its own run, so keeping it hides the markers and closes the
    /// conflict. Reported with the line range of the visible marker bytes.
    pub fn open_conflicts(&self, view: ViewId) -> Result<Vec<OpenConflict>, TimelineError> {
        let state = self.view_state(view)?;
        if self.conflict_files.is_empty() {
            return Ok(Vec::new());
        }
        let paths = self.path_state_arc(view)?;
        let mut out = Vec::new();
        for &file in &self.conflict_files {
            let Some(mask) = state.masks.get(&file) else {
                continue;
            };
            let Some(file_state) = self.files.get(&file) else {
                continue;
            };
            let conflicts: BTreeSet<SheetId> = file_state
                .dag
                .iter()
                .filter(|sheet| sheet.flags.contains(SheetFlags::CONFLICT))
                .map(|sheet| sheet.id)
                .collect();
            if conflicts.is_empty() {
                continue;
            }
            // Reconstruct each conflict-origin run from all of its spans in
            // tree order (fragmentation preserves byte order) and remember
            // which lines its *visible* fragments occupy.
            let mut runs: BTreeMap<(SheetId, RunId), RunAcc> = BTreeMap::new();
            let mut line: u32 = 1;
            let tree_guard = file_state.tree.lock().unwrap_or_else(|e| e.into_inner());
            let Some(tree) = tree_guard.as_ref() else {
                continue;
            };
            for span in tree.spans() {
                let visible = span.visible(mask);
                if conflicts.contains(&span.origin) {
                    let acc = runs.entry((span.origin, span.run)).or_default();
                    acc.bytes.extend_from_slice(span.bytes);
                    if visible {
                        let start = line;
                        let end = line
                            + span.bytes[..span.bytes.len().saturating_sub(1)]
                                .iter()
                                .filter(|byte| **byte == b'\n')
                                .count() as u32;
                        acc.visible = Some(match acc.visible {
                            None => (start, end),
                            Some((lo, hi)) => (lo.min(start), hi.max(end)),
                        });
                    }
                }
                if visible {
                    line += span.bytes.iter().filter(|byte| **byte == b'\n').count() as u32;
                }
            }
            let mut ranges: BTreeMap<SheetId, (u32, u32)> = BTreeMap::new();
            for ((sheet, _run), acc) in runs {
                if acc.bytes != MARKER_OURS && acc.bytes != MARKER_SEP && acc.bytes != MARKER_THEIRS
                {
                    continue;
                }
                let Some((start, end)) = acc.visible else {
                    continue;
                };
                let entry = ranges.entry(sheet).or_insert((start, end));
                entry.0 = entry.0.min(start);
                entry.1 = entry.1.max(end);
            }
            let path = paths.path_of(file).cloned();
            for (sheet, (start, end)) in ranges {
                let actor = file_state
                    .dag
                    .get(sheet)
                    .map(|sheet| self.sheet_effective_actor(sheet))
                    .unwrap_or(SHEAF_ACTOR);
                out.push(OpenConflict {
                    view,
                    file,
                    path: path.clone(),
                    sheet,
                    actor,
                    lines: LineRange { start, end },
                });
            }
        }
        out.sort();
        Ok(out)
    }

    // -- planning ---------------------------------------------------------

    /// Plan a capture of `bytes` at `path` (§3.2, §3.3, §4.6).
    ///
    /// A stale write (`last_read != current`, §4.6) is diffed against
    /// `project(last_read)`; when the merge is hazard-free the Sheet is
    /// merged into the current mask, otherwise [`PlanCtx::stale_write`]
    /// decides. `last_read` must be an authoritative base; callers with
    /// other provenance use [`Timeline::plan_capture_with_read`]. Deletes
    /// and renames use [`Timeline::plan_unlink`], [`Timeline::plan_move`],
    /// and [`Timeline::plan_move_dir`].
    #[allow(clippy::too_many_arguments)]
    pub fn plan_capture(
        &self,
        view: ViewId,
        path: &RelPath,
        bytes: &[u8],
        is_symlink: bool,
        mode: u32,
        actor: ActorId,
        session: Option<&SessionKey>,
        last_read: Option<&Mask>,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.plan_capture_with_read(
            view,
            path,
            bytes,
            is_symlink,
            mode,
            actor,
            session,
            last_read.map(ReadBase::Authoritative),
            ctx,
        )
    }

    /// Plan a capture where the read base's provenance is explicit (§4.6).
    ///
    /// Provenance is checked before the `current == last_read_mask` fast
    /// path: only [`ReadBase::Authoritative`] may auto-merge a stale write;
    /// a [`ReadBase::Hint`] is recorded but never merged, and a
    /// [`ReadBase::Ambiguous`] read supplies no authoritative base at all.
    #[allow(clippy::too_many_arguments)]
    pub fn plan_capture_with_read(
        &self,
        view: ViewId,
        path: &RelPath,
        bytes: &[u8],
        is_symlink: bool,
        mode: u32,
        actor: ActorId,
        session: Option<&SessionKey>,
        read: Option<ReadBase<'_>>,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let mut ctx_for_draft = ctx.clone();
        // Stale-write hazard analysis is intrinsic to capture; a drift capture
        // of a capture is meaningless (the bytes already are the observation).
        ctx_for_draft.observer = None;
        self.plan_capture_once(
            view,
            path,
            bytes,
            is_symlink,
            mode,
            actor,
            session,
            read,
            None,
            &ctx_for_draft,
        )
    }

    /// Plan a §3.7 identity rule 3 path reuse: revive the unlinked `reuse`
    /// FileId at `path` within `identity.reuse_window_ms`.
    ///
    /// Valid only when `path` is untracked, `reuse` has no live PathMap
    /// entry, and the file exists in the timeline; anything else is a typed
    /// error — it never silently falls back to a fresh FileId. The content
    /// mask is the file's current view mask (its history continues) and the
    /// capture diffs against that projection; a stale-write base never
    /// merges on revival. A `Link` DirOp for `reuse` at `path` is always
    /// emitted — even when the bytes equal the projection, where the plan
    /// is link-only rather than empty. The FileId counter is untouched.
    #[allow(clippy::too_many_arguments)]
    pub fn plan_capture_reusing(
        &self,
        view: ViewId,
        path: &RelPath,
        reuse: FileId,
        bytes: &[u8],
        is_symlink: bool,
        mode: u32,
        actor: ActorId,
        session: Option<&SessionKey>,
        read: Option<ReadBase<'_>>,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let mut ctx_for_draft = ctx.clone();
        ctx_for_draft.observer = None;
        self.plan_capture_once(
            view,
            path,
            bytes,
            is_symlink,
            mode,
            actor,
            session,
            read,
            Some(reuse),
            &ctx_for_draft,
        )
    }

    /// Plan the removal of a tracked file's path (`Unlink`, §3.7).
    pub fn plan_unlink(
        &self,
        view: ViewId,
        path: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_unlink_once(view, path, ctx)
        })
    }

    /// Plan a rename of one file (`Move`, §3.7).
    pub fn plan_move(
        &self,
        view: ViewId,
        from: &RelPath,
        to: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_move_once(view, from, to, ctx)
        })
    }

    /// Plan a directory rename: one `Move` per live entry at `from` or beneath
    /// it (§3.7).
    pub fn plan_move_dir(
        &self,
        view: ViewId,
        from: &RelPath,
        to: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_move_dir_once(view, from, to, ctx)
        })
    }

    /// Plan a non-linear undo: turn the target Sheets/DirOps OFF, preserving
    /// later edits (§5.1).
    pub fn plan_undo(
        &self,
        view: ViewId,
        target: &Target,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_toggle_once(view, target, true, None, None, ctx)
        })
    }

    /// Plan a path- and/or actor-scoped non-linear undo (§5.1).
    pub fn plan_undo_filtered(
        &self,
        view: ViewId,
        target: &Target,
        path_prefix: Option<&RelPath>,
        actor_filter: Option<&str>,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_toggle_once(view, target, true, path_prefix, actor_filter, ctx)
        })
    }

    /// Plan a path-scoped non-linear undo (§5.1): only toggles Sheets/DirOps
    /// belonging to files whose current or historical path matches `prefix`.
    pub fn plan_undo_path(
        &self,
        view: ViewId,
        target: &Target,
        prefix: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_toggle_once(view, target, true, Some(prefix), None, ctx)
        })
    }

    /// Plan a non-linear redo: turn the target Sheets/DirOps ON (§5.1).
    pub fn plan_redo(
        &self,
        view: ViewId,
        target: &Target,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_toggle_once(view, target, false, None, None, ctx)
        })
    }

    /// Plan a path- and/or actor-scoped non-linear redo (§5.1).
    pub fn plan_redo_filtered(
        &self,
        view: ViewId,
        target: &Target,
        path_prefix: Option<&RelPath>,
        actor_filter: Option<&str>,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_toggle_once(view, target, false, path_prefix, actor_filter, ctx)
        })
    }

    /// Plan a path-scoped non-linear redo (§5.1).
    pub fn plan_redo_path(
        &self,
        view: ViewId,
        target: &Target,
        prefix: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_toggle_once(view, target, false, Some(prefix), None, ctx)
        })
    }

    /// Plan a linear rewind to the exact masks and PathMap at `lsn` (§5.1,
    /// §3.6 exact-state shortcut). Creates no new Sheets or DirOps; branch
    /// naming is Phase 1.5.
    pub fn plan_rewind(
        &self,
        view: ViewId,
        lsn: Lsn,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_rewind_once(view, lsn, ctx)
        })
    }

    /// Plan a path-scoped rewind (§5.1): restore the files whose current or
    /// historical path is one of `paths` to their state at `lsn`, leaving
    /// every other file's mask and path untouched. Files are selected by
    /// their current OR historical scoped paths; only their target masks and
    /// their DirOps are computed, and the complete resulting PathMap
    /// transition (dependencies, collisions, hazards) is validated before
    /// the plan is returned. An expired historical reference refuses the
    /// plan (§3.8.4). This is not a filtered whole-view plan: the scoped
    /// transition is validated as a whole.
    pub fn plan_rewind_paths(
        &self,
        view: ViewId,
        lsn: Lsn,
        paths: &[RelPath],
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_rewind_paths_once(view, lsn, paths, ctx)
        })
    }

    /// Plan a §5.2 `view apply` from `src` into `dst`: the target mask gains
    /// the View-only Sheets of `src` for the selected paths, and its PathMap
    /// catches up to the source path.
    pub fn plan_apply(
        &self,
        src: ViewId,
        dst: ViewId,
        paths: &[RelPath],
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_apply_once(src, dst, paths, ctx)
        })
    }

    /// Plan a selective §5.2 `view apply` from `src` into `dst` with per-file
    /// whole-path, explicit-Sheet, or hunk-synthesized text selections, plus
    /// optional unlinked deletions (`unlinked_files`), without silently
    /// expanding missing Sheet dependencies.
    pub fn plan_apply_selective(
        &self,
        src: ViewId,
        dst: ViewId,
        specs: &BTreeMap<FileId, ViewApplyFileSpec>,
        unlinked_files: &[FileId],
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.with_drift(ctx, |timeline, ctx| {
            timeline.plan_apply_selective_once(src, dst, specs, unlinked_files, ctx)
        })
    }

    /// Plan a compaction of `members` for `file` (§3.8.1), in the
    /// `TxnKind::Compact` transaction `ctx.next_lsn`. No worktree writes.
    ///
    /// Retained masks are the §3.8.3 protected state masks: every live View
    /// mask, every Chapter mask, and every Branch mask. A mask-history entry
    /// naming only part of the range does not refuse the compaction: the
    /// rewrite expires it (§3.8.4).
    pub fn plan_compact(
        &self,
        file: FileId,
        members: &Mask,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        self.plan_compact_opts(file, members, false, ctx)
    }

    /// Plan a compaction of `members` for `file` (§3.8.1), optionally allowing
    /// chapter boundaries inside the range (`merge_chapters`).
    pub fn plan_compact_opts(
        &self,
        file: FileId,
        members: &Mask,
        merge_chapters: bool,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let state = self
            .files
            .get(&file)
            .ok_or(TimelineError::UnknownFile(file))?;
        let min = members.min().unwrap_or(0);
        let max = members.max().unwrap_or(0);
        let merge_span = merge_chapters.then_some((min, max));
        let retained = self.retained_masks(file, Some(min), true, merge_span)?;
        let mut chapter_lsns: Vec<Lsn> = self.chapters.iter().map(|chapter| chapter.lsn).collect();
        chapter_lsns.sort_unstable();
        chapter_lsns.dedup();
        let plan = plan_compaction(
            &state.dag,
            ctx.blobs,
            members,
            &retained,
            &chapter_lsns,
            merge_chapters,
        )?;
        let mut planned = Planned::empty(ctx.next_lsn, TxnKind::Compact, 0);
        planned.compact = Some(CompactRecord {
            file,
            members: members.clone(),
            result: plan.result,
        });
        Ok(planned)
    }

    /// Plan a re-genesis for `file` at `horizon_lsn` (§3.8.3), in the
    /// `TxnKind::Regenesis` transaction `ctx.next_lsn`. No worktree writes.
    ///
    /// Retained masks are the §3.8.3 protected state masks: every live View
    /// mask, the pinned and newer-than-`horizon_lsn` Chapter masks, and every
    /// Branch mask. A mask-history entry naming only part of the horizon does
    /// not refuse the re-genesis: the rewrite expires it (§3.8.4).
    pub fn plan_regenesis(
        &self,
        file: FileId,
        horizon_lsn: Lsn,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let state = self
            .files
            .get(&file)
            .ok_or(TimelineError::UnknownFile(file))?;
        let retained = self.retained_masks(file, Some(horizon_lsn), false, None)?;
        let horizon_set = retention_horizon(&state.dag, &retained, horizon_lsn);
        let plan = retention_plan_regenesis(&state.dag, ctx.blobs, &horizon_set, &retained)?;
        let SheetPayload::Whole { blob, .. } = plan.base.payload else {
            unreachable!("re-genesis always writes a Whole base");
        };
        let mut planned = Planned::empty(ctx.next_lsn, TxnKind::Regenesis, 0);
        planned.blobs.push((blob, plan.base_bytes));
        planned.regenesis = Some(RegenesisRecord {
            file,
            horizon: plan.horizon,
            base: plan.base,
            dropped: plan.dropped,
            base_mode: plan.base_mode,
        });
        Ok(planned)
    }

    /// The masks §3.8.3 retains for `file`: the protected state masks — the
    /// live masks of every View, the Chapter masks, and every Branch mask
    /// naming `file` (§5.1). `all_chapters` retains every Chapter; otherwise
    /// only pinned Chapters and Chapters newer than `history_after` are
    /// retained. When `merge_chapter_span` is `Some((min, max))`, unpinned
    /// Chapters inside `[min, max)` are omitted so `merge_chapters: true`
    /// can compact across their boundaries.
    ///
    /// Mask-history entries are **not** retained: §3.8.1 (c) constrains only
    /// the protected state masks, and a historical mask the rewrite cannot
    /// validate — including one naming only part of the range — is expired
    /// (§3.8.4), never a refusal.
    fn retained_masks(
        &self,
        file: FileId,
        history_after: Option<Lsn>,
        all_chapters: bool,
        merge_chapter_span: Option<(Lsn, Lsn)>,
    ) -> Result<Vec<Mask>, TimelineError> {
        let mut masks: Vec<Mask> = Vec::new();
        for view in self.views.values() {
            if let Some(mask) = view.masks.get(&file) {
                masks.push(mask.clone());
            }
        }
        for chapter in &self.chapters {
            if !self.views.contains_key(&chapter.view_id) {
                continue;
            }
            if !all_chapters
                && !chapter.pinned
                && !history_after.is_some_and(|after| chapter.lsn > after)
            {
                continue;
            }
            if !chapter.pinned
                && merge_chapter_span
                    .is_some_and(|(min, max)| chapter.lsn >= min && chapter.lsn < max)
            {
                continue;
            }
            match self.mask_at(chapter.view_id, file, chapter.lsn) {
                Ok(mask) => masks.push(mask),
                Err(TimelineError::ExpiredReference { .. }) if !chapter.pinned => continue,
                Err(err) => return Err(err),
            }
        }
        for branch in self.branches.values() {
            if let Some(mask) = branch.masks.get(&file) {
                masks.push(mask.clone());
            }
        }
        masks.sort_by_key(Mask::fingerprint);
        masks.dedup();
        Ok(masks)
    }

    // -- planning: drift reconciliation (§3.9 step 3, I2) -----------------

    fn with_drift<F>(&self, ctx: &PlanCtx<'_>, plan: F) -> Result<Planned, PlanError>
    where
        F: Fn(&Timeline, &PlanCtx<'_>) -> Result<Planned, PlanError>,
    {
        let Some(observer) = ctx.observer else {
            return plan(self, ctx);
        };

        let mut work = self.clone();
        let mut drift_sheets: Vec<Sheet> = Vec::new();
        let mut drift_dirops: Vec<DirOp> = Vec::new();
        let mut drift_blobs: Vec<(BlobHash, Vec<u8>)> = Vec::new();
        let mut record_lsn = ctx.next_lsn + 1;
        let mut last_path: Option<RelPath> = None;

        for _ in 0..MAX_DRIFT_ROUNDS {
            let sub = PlanCtx {
                next_lsn: record_lsn - 1,
                observer: None,
                ..ctx.clone()
            };
            let inner = plan(&work, &sub)?;
            let mut mismatches: Vec<(RelPath, Option<ObservedFile>)> = Vec::new();
            for step in &inner.plan.writes {
                let observed = observer.observe(&step.path)?;
                if !observed_matches(observed.as_ref(), step.expect.as_ref()) {
                    mismatches.push((step.path.clone(), observed));
                }
            }
            if mismatches.is_empty() {
                return Ok(compose_planned(
                    self,
                    &work,
                    inner,
                    drift_sheets,
                    drift_dirops,
                    drift_blobs,
                    ctx.next_lsn,
                ));
            }
            mismatches.sort_by(|a, b| a.0.cmp(&b.0));
            mismatches.dedup_by(|a, b| a.0 == b.0);
            for (path, observed) in mismatches {
                last_path = Some(path.clone());
                // Each drift capture gets its own id range: the previous one
                // advanced `record_lsn`.
                let drift_ctx = PlanCtx {
                    next_lsn: record_lsn - 1,
                    observer: None,
                    ..ctx.clone()
                };
                let drift = match observed {
                    Some(observed) => work.plan_capture_once(
                        inner.plan.view,
                        &path,
                        &observed.bytes,
                        observed.is_symlink,
                        observed.mode,
                        ctx.actor,
                        None,
                        None,
                        None,
                        &drift_ctx,
                    )?,
                    None => work.plan_unlink_once(inner.plan.view, &path, &drift_ctx)?,
                };
                if drift.is_empty() {
                    continue;
                }
                record_lsn += (drift.sheets.len() + drift.dirops.len()) as Lsn;
                drift_sheets.extend(drift.sheets.iter().cloned());
                drift_dirops.extend(drift.dirops.iter().cloned());
                drift_blobs.extend(drift.blobs.iter().cloned());
                work.commit_planned(drift, ctx.blobs)
                    .map_err(PlanError::Timeline)?;
            }
        }
        Err(PlanError::Timeline(TimelineError::DriftDidNotSettle {
            path: last_path.expect("a mismatch always names a path"),
            rounds: MAX_DRIFT_ROUNDS,
        }))
    }

    // -- planning: one-shot implementations -------------------------------

    fn empty_draft(&self, view: ViewId, kind: TxnKind) -> Result<Draft, TimelineError> {
        let state = self.view_state(view)?;
        Ok(Draft {
            kind,
            files: BTreeMap::new(),
            dir_old: state.dir.clone(),
            dir_new: state.dir.clone(),
            new_dirops: Vec::new(),
            staged: MemBlobs::default(),
            known_images: BTreeMap::new(),
            observed: BTreeMap::new(),
            sequential: false,
            policy_applied: false,
            session: None,
            extra_hazards: Vec::new(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_capture_once(
        &self,
        view: ViewId,
        path: &RelPath,
        bytes: &[u8],
        is_symlink: bool,
        mode: u32,
        actor: ActorId,
        session: Option<&SessionKey>,
        read: Option<ReadBase<'_>>,
        reuse: Option<FileId>,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        let paths = self.path_state_arc(view)?;
        // §3.7 identity rule 3 (path reuse): validate before any planning —
        // an invalid revival is a typed refusal, never a silent fallback to
        // a fresh FileId.
        if let Some(reuse) = reuse {
            if paths.owner(path).is_some() || paths.get(reuse).is_some() {
                return Err(TimelineError::PathReuseRefused {
                    view,
                    path: path.clone(),
                    file: reuse,
                }
                .into());
            }
            if !self.files.contains_key(&reuse) {
                return Err(TimelineError::UnknownFile(reuse).into());
            }
        }
        let (file, current, new_file) = match paths.owner(path) {
            Some(file) => {
                let entry = paths.get(file).expect("owner is a live entry");
                if entry.entry == EntryKind::Dir {
                    return Err(TimelineError::PathIsDirectory(path.clone()).into());
                }
                let current = view_state.masks.get(&file).cloned().unwrap_or_default();
                (file, current, false)
            }
            None => match reuse {
                // Revival: the file's history continues from its current
                // view mask; no FileId is allocated (the counter untouched).
                Some(reuse) => {
                    let current = view_state.masks.get(&reuse).cloned().unwrap_or_default();
                    (reuse, current, false)
                }
                None => (self.last_file_id + 1, Mask::new(), true),
            },
        };
        if let Some(state) = self.files.get(&file) {
            if let Some(mask) = read.as_ref().and_then(ReadBase::mask) {
                for id in mask.iter() {
                    if !state.dag.contains(id) {
                        return Err(TimelineError::UnknownSheet(id).into());
                    }
                }
            }
        } else if read
            .as_ref()
            .and_then(ReadBase::mask)
            .is_some_and(|mask| !mask.is_empty())
        {
            return Err(TimelineError::UnknownFile(file).into());
        }

        let kind = classify(path, bytes, is_symlink, &ctx.rules);
        let prev = if current.is_empty() {
            None
        } else {
            Some(self.resolve_mask(file, &current, ctx.blobs)?)
        };
        let current_mode = prev
            .as_ref()
            .and_then(|resolved| resolved.mode)
            .unwrap_or(DEFAULT_FILE_MODE);
        // The bytes are already on disk (§3.3, §4.4); captures must not plan
        // a write for them.
        let observed = FileImage {
            kind,
            blob: hash_bytes(bytes),
            mode,
        };

        // A stale write diffs against `project(last_read)` and keeps
        // `parents = last_read` (§4.6 step 1). Only an authoritative base
        // may auto-merge; a hint is recorded but never merged, and an
        // ambiguous read supplies no authoritative base at all.
        let stale_base = if reuse.is_some() {
            // Revival never merges (§3.7 rule 3): the writer's base
            // describes a different file lifetime, so the capture diffs
            // against the current projection instead.
            None
        } else {
            match read.as_ref() {
                Some(base) if base.mask().is_some_and(|mask| mask != &current) => Some(base),
                _ => None,
            }
        };
        if let Some(base) = stale_base {
            let last_read = base.mask().expect("a stale base names its mask");
            let last = if last_read.is_empty() {
                None
            } else {
                Some(self.resolve_mask(file, last_read, ctx.blobs)?)
            };
            let mut staged = MemBlobs::default();
            let last_pair = last
                .as_ref()
                .map(|resolved| (resolved.kind, resolved.bytes.as_slice()));
            let payload = payload_for_capture(last_pair, kind, bytes, &mut staged);
            if payload.is_none() && ctx.stale_write != StaleWritePolicy::WriterWins {
                // The writer saved exactly what it had read: its delta against
                // its prepare version is empty, so §4.6's merge is
                // `project(current)`. The worktree still holds the writer's
                // stale bytes, so re-materialize the merge (I1); no Sheet.
                let mut planned = Planned::empty(ctx.next_lsn, TxnKind::Capture, view);
                planned.session = session.map(|session| (session.clone(), actor));
                let written = FileImage {
                    kind,
                    blob: hash_bytes(bytes),
                    mode,
                };
                let merged = prev.as_ref().map(|resolved| FileImage {
                    kind: resolved.kind,
                    blob: hash_bytes(&resolved.bytes),
                    mode: resolved.mode.unwrap_or(DEFAULT_FILE_MODE),
                });
                if merged.as_ref() != Some(&written) {
                    if let (Some(merged), Some(resolved)) = (&merged, &prev) {
                        planned.blobs.push((merged.blob, resolved.bytes.clone()));
                    }
                    planned.plan.writes.push(MaterializeStep {
                        path: path.clone(),
                        expect: Some(written),
                        write: merged,
                    });
                }
                return Ok(planned);
            }
            if let Some(payload) = payload {
                // §4.6 step 2: a non-text write or a kind switch is never
                // merged under any policy; the merge is a TextOps squash
                // against `project(last_read)`.
                let merge_ok = matches!(payload, SheetPayload::TextOps(_))
                    && kind == ContentKind::Text
                    && prev
                        .as_ref()
                        .is_none_or(|resolved| resolved.kind == ContentKind::Text);
                let id = ctx.next_lsn + 1;
                let merge = Sheet {
                    id,
                    file_id: file,
                    parents: last_read.clone(),
                    actor,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns: ctx.timestamp_ns,
                    payload: payload.clone(),
                };
                let mut draft = self.empty_draft(view, TxnKind::Capture)?;
                draft.session = session.map(|session| (session.clone(), actor));
                draft.staged = staged;
                draft.observed.insert(path.clone(), Some(observed.clone()));
                {
                    let entry = draft.touch(file, &current);
                    entry.new = current.union(&mask_of([id]));
                    entry.new_sheets.push(merge);
                }
                let hazards = match ctx.stale_write {
                    StaleWritePolicy::WriterWins => Vec::new(),
                    StaleWritePolicy::MergeOrWriterWins | StaleWritePolicy::ConflictMarkers => {
                        let probe = Build::new(self, view, draft.clone(), ctx.next_lsn, ctx.blobs)?;
                        let mut hazards = probe.hazards_text(ctx)?;
                        if merge_ok && base.is_authoritative() {
                            // §4.6 step 2: the stale-base predicate over
                            // S_new's own ops. A vanished anchor or delete
                            // target refuses the merge (review R1-8).
                            let SheetPayload::TextOps(ops) = &payload else {
                                unreachable!("merge_ok requires a TextOps payload");
                            };
                            hazards.extend(self.stale_base_hazards(
                                file,
                                last_read,
                                &current,
                                ops,
                                id,
                                ctx.blobs,
                            )?);
                        }
                        hazards
                    }
                };
                let merge_allowed = base.is_authoritative();
                let use_merge = match ctx.stale_write {
                    StaleWritePolicy::WriterWins => false,
                    StaleWritePolicy::MergeOrWriterWins => {
                        merge_allowed && merge_ok && hazards.is_empty()
                    }
                    StaleWritePolicy::ConflictMarkers => merge_allowed && merge_ok,
                };
                if use_merge {
                    // The §4.6 stale-write policy already decided; do not run
                    // the transaction-level policy a second time.
                    draft.policy_applied = true;
                    let mut build = Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?;
                    if ctx.stale_write == StaleWritePolicy::ConflictMarkers && !hazards.is_empty() {
                        build.add_conflict_sheets(&hazards, ctx)?;
                    }
                    return build.finish(ctx, None);
                }
            }

            // `writer_wins` / hazard fallback: record the writer's bytes as a
            // sequential Sheet against the current mask, flagged
            // `STALE_WRITE` with the session's `last_read_mask` (§4.6).
            let mut staged = MemBlobs::default();
            let prev_pair = prev
                .as_ref()
                .map(|resolved| (resolved.kind, resolved.bytes.as_slice()));
            let Some(payload) = payload_for_capture(prev_pair, kind, bytes, &mut staged) else {
                return Ok(Planned::empty(ctx.next_lsn, TxnKind::Capture, view));
            };
            let id = ctx.next_lsn + 1;
            let sheet = Sheet {
                id,
                file_id: file,
                parents: current.clone(),
                actor,
                op_group: None,
                flags: SheetFlags::STALE_WRITE,
                stale_base: Some(last_read.clone()),
                timestamp_ns: ctx.timestamp_ns,
                payload,
            };
            let mut draft = self.empty_draft(view, TxnKind::Capture)?;
            draft.staged = staged;
            draft.session = session.map(|session| (session.clone(), actor));
            draft.sequential = true;
            draft.policy_applied = true;
            draft.observed.insert(path.clone(), Some(observed.clone()));
            {
                let entry = draft.touch(file, &current);
                entry.new = current.union(&mask_of([id]));
                entry.new_sheets.push(sheet);
            }
            draft.known_images.insert(
                file,
                FileImage {
                    kind,
                    blob: hash_bytes(bytes),
                    mode,
                },
            );
            return Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None);
        }

        // Ordinary capture (§3.3): parents = the current mask (§3.1).
        let mut staged = MemBlobs::default();
        let prev_pair = prev
            .as_ref()
            .map(|resolved| (resolved.kind, resolved.bytes.as_slice()));
        let payload = payload_for_capture(prev_pair, kind, bytes, &mut staged);
        let mut sheets: Vec<Sheet> = Vec::new();
        let mut next = ctx.next_lsn + 1;
        if let Some(payload) = payload {
            sheets.push(Sheet {
                id: next,
                file_id: file,
                parents: current.clone(),
                actor,
                op_group: None,
                flags: SheetFlags::NONE,
                stale_base: None,
                timestamp_ns: ctx.timestamp_ns,
                payload,
            });
            next += 1;
        }
        if mode != current_mode {
            let mut parents = current.clone();
            if let Some(sheet) = sheets.last() {
                parents.insert(sheet.id);
            }
            sheets.push(Sheet {
                id: next,
                file_id: file,
                parents,
                actor,
                op_group: None,
                flags: SheetFlags::NONE,
                stale_base: None,
                timestamp_ns: ctx.timestamp_ns,
                payload: SheetPayload::Meta { mode },
            });
        }
        // A revival always emits its `Link` DirOp below, even when the
        // diff is empty (link-only); every other unchanged capture is empty.
        if sheets.is_empty() && !new_file && reuse.is_none() {
            return Ok(Planned::empty(ctx.next_lsn, TxnKind::Capture, view));
        }

        // The projection of a sequential append is the old projection with
        // the new ops applied (§3.4); verify the bridge in debug builds.
        let mut new_bytes = prev
            .as_ref()
            .map(|resolved| resolved.bytes.clone())
            .unwrap_or_default();
        let mut effective_kind = prev.as_ref().map(|resolved| resolved.kind);
        for sheet in &sheets {
            match &sheet.payload {
                SheetPayload::TextOps(ops) => {
                    let applied = apply_ops(&new_bytes, ops).map_err(TimelineError::from)?;
                    debug_assert_eq!(
                        applied, bytes,
                        "a TextOps capture must reproduce the captured bytes"
                    );
                    new_bytes = applied;
                    effective_kind = Some(ContentKind::Text);
                }
                SheetPayload::Whole { kind, .. } => {
                    new_bytes = bytes.to_vec();
                    effective_kind = Some(*kind);
                }
                SheetPayload::Meta { .. } => {}
            }
        }
        let effective_kind = effective_kind.expect("a capture with Sheets defines a content kind");

        let mut draft = self.empty_draft(view, TxnKind::Capture)?;
        draft.staged = staged;
        draft.session = session.map(|session| (session.clone(), actor));
        draft.observed.insert(path.clone(), Some(observed));
        draft.known_images.insert(
            file,
            FileImage {
                kind: effective_kind,
                blob: hash_bytes(&new_bytes),
                mode,
            },
        );
        draft.sequential = true;
        {
            let entry = draft.touch(file, &current);
            for sheet in &sheets {
                entry.new.insert(sheet.id);
                entry.new_sheets.push(sheet.clone());
            }
        }
        if new_file || reuse.is_some() {
            let link_id = ctx.next_lsn + 1 + sheets.len() as Lsn + draft.new_dirops.len() as Lsn;
            let link = self
                .dir_log
                .link(
                    link_id,
                    file,
                    path.clone(),
                    EntryKind::File,
                    &self.view_state(view)?.dir,
                )
                .map_err(TimelineError::from)?;
            draft.dir_new.insert(link.id);
            draft.new_dirops.push(link);
        }
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    /// §4.6 step 2: the stale-base predicate over `S_new`'s own ops.
    ///
    /// A dependency is *live* if it is visible under `current`. The merge
    /// is refused when any insert's anchor byte, `L` or `R`, is not live, or
    /// when any delete targets a byte that is not live — already deleted
    /// under `current`, or no longer present. `ROOT`/`END` anchors and bytes
    /// created by earlier ops of the same Sheet are never missing
    /// dependencies. Each refusal is reported as an [`Hazard::OrphanedEdit`]
    /// against the vanished Sheet, so the stale-write policy can lay it out.
    fn stale_base_hazards(
        &self,
        file: FileId,
        last_read: &Mask,
        current: &Mask,
        ops: &[PosOp],
        sheet: SheetId,
        blobs: &dyn BlobSource,
    ) -> Result<Vec<Hazard>, TimelineError> {
        // The prepare projection, byte by byte: its origin and whether the
        // byte is live under `current`.
        let mut doc: Vec<(u8, SheetId, bool)> = Vec::new();
        self.with_file_tree(file, blobs, |tree| {
            for span in tree.spans() {
                if span.visible(last_read) {
                    let live = span.visible(current);
                    doc.extend(
                        span.bytes
                            .iter()
                            .map(|&byte| (byte, span.origin, live)),
                    );
                }
            }
        })?;
        // Per vanished Sheet: the line range of its bytes the ops touched.
        let mut violations: BTreeMap<SheetId, (u32, u32)> = BTreeMap::new();
        fn violate(
            doc: &[(u8, SheetId, bool)],
            violations: &mut BTreeMap<SheetId, (u32, u32)>,
            origin: SheetId,
            pos: usize,
        ) {
            let line = 1
                + doc[..pos.min(doc.len())]
                    .iter()
                    .filter(|(byte, _, _)| *byte == b'\n')
                    .count() as u32;
            let entry = violations.entry(origin).or_insert((line, line));
            entry.0 = entry.0.min(line);
            entry.1 = entry.1.max(line);
        }
        for op in ops {
            match *op {
                PosOp::Insert { byte_pos, ref bytes } => {
                    if bytes.is_empty() {
                        continue;
                    }
                    // L: the visible byte immediately before the insertion
                    // point (ROOT exempt); R: the one immediately after
                    // (END exempt). Bytes created by earlier ops of this
                    // Sheet are exempt.
                    if let Some(pos) = byte_pos.checked_sub(1) {
                        if let Some(&(_, origin, live)) = doc.get(pos) {
                            if origin != sheet && !live {
                                violate(&doc, &mut violations, origin, pos);
                            }
                        }
                    }
                    if let Some(&(_, origin, live)) = doc.get(byte_pos) {
                        if origin != sheet && !live {
                            violate(&doc, &mut violations, origin, byte_pos);
                        }
                    }
                    let insert_at = byte_pos.min(doc.len());
                    doc.splice(
                        insert_at..insert_at,
                        bytes.iter().map(|&byte| (byte, sheet, true)),
                    );
                }
                PosOp::Delete { byte_pos, byte_len } => {
                    for index in byte_pos..byte_pos.saturating_add(byte_len) {
                        if let Some(&(_, origin, live)) = doc.get(index) {
                            if origin != sheet && !live {
                                violate(&doc, &mut violations, origin, index);
                            }
                        }
                    }
                    let end = byte_pos.saturating_add(byte_len).min(doc.len());
                    if byte_pos < doc.len() {
                        doc.drain(byte_pos..end);
                    }
                }
            }
        }
        let mut hazards: Vec<Hazard> = violations
            .into_iter()
            .map(|(undone, (start, end))| Hazard::OrphanedEdit {
                file,
                sheet,
                undone,
                kind: OrphanKind::Interior,
                lines: LineRange { start, end },
            })
            .collect();
        hazards.sort();
        Ok(hazards)
    }

    fn plan_unlink_once(
        &self,
        view: ViewId,
        path: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        let paths = self.path_state_arc(view)?;
        let file = paths
            .owner(path)
            .ok_or_else(|| TimelineError::PathNotTracked {
                view,
                path: path.clone(),
            })?;
        if paths.get(file).map(|entry| entry.entry) == Some(EntryKind::Dir) {
            return Err(TimelineError::PathIsDirectory(path.clone()).into());
        }
        let mut draft = self.empty_draft(view, TxnKind::Capture)?;
        // The tool already removed the path.
        draft.observed.insert(path.clone(), None);
        let id = ctx.next_lsn + 1;
        let op = self
            .dir_log
            .unlink(id, file, &view_state.dir)
            .map_err(TimelineError::from)?;
        draft.dir_new.insert(op.id);
        draft.new_dirops.push(op);
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    fn plan_move_once(
        &self,
        view: ViewId,
        from: &RelPath,
        to: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        let paths = self.path_state_arc(view)?;
        let file = paths
            .owner(from)
            .ok_or_else(|| TimelineError::PathNotTracked {
                view,
                path: from.clone(),
            })?;
        if paths.get(file).map(|entry| entry.entry) == Some(EntryKind::Dir) {
            return Err(TimelineError::PathIsDirectory(from.clone()).into());
        }
        if from == to {
            return Ok(Planned::empty(ctx.next_lsn, TxnKind::Capture, view));
        }
        // §3.7 identity rule 1, before any rename identity: renaming over a
        // tracked destination preserves the destination FileId. One
        // transaction creates the destination's content/kind/mode Sheets and
        // unlinks the source FileId; it never emits a source `Move` onto the
        // occupied destination. This takes precedence over cookie-matched
        // rename pairs. A temp source never gets a FileId, so it never
        // reaches this planner.
        if let Some(destination) = paths.owner(to) {
            if paths.get(destination).map(|entry| entry.entry) == Some(EntryKind::Dir) {
                return Err(TimelineError::PathIsDirectory(to.clone()).into());
            }
            if destination != file {
                return self.plan_move_overwrite_once(view, file, destination, from, to, ctx);
            }
        }
        // §3.7 identity rule 2: a rename pair to an unoccupied destination
        // keeps the source FileId.
        let mut draft = self.empty_draft(view, TxnKind::Capture)?;
        // The tool already renamed the path; record the content state at the
        // destination so no worktree step is emitted.
        let current_mask = view_state.masks.get(&file).cloned().unwrap_or_default();
        let image = self.mask_image(file, &current_mask, ctx.blobs)?;
        draft.observed.insert(from.clone(), None);
        draft.observed.insert(to.clone(), image);
        let id = ctx.next_lsn + 1;
        let op = self
            .dir_log
            .move_file(id, file, from, to.clone(), &view_state.dir)
            .map_err(TimelineError::from)?;
        draft.dir_new.insert(op.id);
        draft.new_dirops.push(op);
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    /// One transaction for a tracked source renaming over a tracked
    /// destination (§3.7 identity rule 1): the destination keeps its FileId
    /// and gains the source's content/kind/mode as new Sheets; the source
    /// FileId is unlinked and its old content remains in history. Undo and
    /// redo of this transaction restore/reapply both files (§10.1 #5).
    fn plan_move_overwrite_once(
        &self,
        view: ViewId,
        source: FileId,
        destination: FileId,
        from: &RelPath,
        to: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        let dst_mask = view_state.masks.get(&destination).cloned().unwrap_or_default();
        let src_mask = view_state.masks.get(&source).cloned().unwrap_or_default();
        let src_resolved = if src_mask.is_empty() {
            None
        } else {
            Some(self.resolve_mask(source, &src_mask, ctx.blobs)?)
        };
        let dst_resolved = if dst_mask.is_empty() {
            None
        } else {
            Some(self.resolve_mask(destination, &dst_mask, ctx.blobs)?)
        };

        let mut draft = self.empty_draft(view, TxnKind::Capture)?;
        draft.sequential = true;
        // The tool already renamed the path: `from` is absent and `to` holds
        // the source's image, so no worktree step is emitted.
        draft.observed.insert(from.clone(), None);
        draft.observed.insert(
            to.clone(),
            src_resolved.as_ref().map(|resolved| FileImage {
                kind: resolved.kind,
                blob: hash_bytes(&resolved.bytes),
                mode: resolved.mode.unwrap_or(DEFAULT_FILE_MODE),
            }),
        );

        let entry = draft.touch(destination, &dst_mask);
        let mut staged = MemBlobs::default();
        let prev_pair = dst_resolved
            .as_ref()
            .map(|resolved| (resolved.kind, resolved.bytes.as_slice()));
        let mut next = ctx.next_lsn + 1;
        let mut parents = dst_mask.clone();
        if let Some(src) = &src_resolved {
            if let Some(payload) =
                payload_for_capture(prev_pair, src.kind, &src.bytes, &mut staged)
            {
                let sheet = Sheet {
                    id: next,
                    file_id: destination,
                    parents: parents.clone(),
                    actor: ctx.actor,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns: ctx.timestamp_ns,
                    payload,
                };
                entry.new.insert(next);
                entry.new_sheets.push(sheet);
                parents.insert(next);
                next += 1;
            }
            // The source's mode becomes the destination's mode. Symlink
            // modes are not meaningful (§3.9).
            let src_mode = src.mode.unwrap_or(DEFAULT_FILE_MODE);
            let dst_mode = dst_resolved
                .as_ref()
                .and_then(|resolved| resolved.mode)
                .unwrap_or(DEFAULT_FILE_MODE);
            if src.kind != ContentKind::Symlink && src_mode != dst_mode {
                let sheet = Sheet {
                    id: next,
                    file_id: destination,
                    parents: parents.clone(),
                    actor: ctx.actor,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns: ctx.timestamp_ns,
                    payload: SheetPayload::Meta { mode: src_mode },
                };
                entry.new.insert(next);
                entry.new_sheets.push(sheet);
                parents.insert(next);
                next += 1;
            }
        }
        draft.staged = staged;
        // Unlink the source FileId; its old content remains in history.
        let op = self
            .dir_log
            .unlink(next, source, &view_state.dir)
            .map_err(TimelineError::from)?;
        draft.dir_new.insert(op.id);
        draft.new_dirops.push(op);
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    fn plan_move_dir_once(
        &self,
        view: ViewId,
        from: &RelPath,
        to: &RelPath,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        let paths = self.path_state_arc(view)?;
        let count = paths
            .iter()
            .filter(|(_, entry)| entry.path.starts_with(from))
            .count();
        let ids: Vec<DirOpId> = (0..count as Lsn)
            .map(|offset| ctx.next_lsn + 1 + offset)
            .collect();
        let ops = self
            .dir_log
            .move_dir(&ids, from, to, &view_state.dir)
            .map_err(TimelineError::from)?;
        let mut draft = self.empty_draft(view, TxnKind::Capture)?;
        for op in &ops {
            if let crate::dirop::DirOpKind::Move { from: old, to: new } = &op.kind {
                let current_mask = view_state
                    .masks
                    .get(&op.file_id)
                    .cloned()
                    .unwrap_or_default();
                let image = self.mask_image(op.file_id, &current_mask, ctx.blobs)?;
                draft.observed.insert(old.clone(), None);
                draft.observed.insert(new.clone(), image);
            }
        }
        for op in ops {
            draft.dir_new.insert(op.id);
            draft.new_dirops.push(op);
        }
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    fn plan_toggle_once(
        &self,
        view: ViewId,
        target: &Target,
        undo: bool,
        path_prefix: Option<&RelPath>,
        actor_filter: Option<&str>,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        let (mut sheets, mut dirops) = self.resolve_target(view, target)?;
        if let Some(prefix) = path_prefix {
            let paths_now = self.path_state(view)?;
            let mut matching_files = std::collections::BTreeSet::new();
            for (file, entry) in paths_now.iter() {
                if entry.path.starts_with(prefix) {
                    matching_files.insert(file);
                }
            }
            for op in self.dir_log.ops() {
                let op_matches = match &op.kind {
                    crate::dirop::DirOpKind::Link { path, .. } => path.starts_with(prefix),
                    crate::dirop::DirOpKind::Move { from, to } => {
                        from.starts_with(prefix) || to.starts_with(prefix)
                    }
                    crate::dirop::DirOpKind::Unlink => false,
                };
                if op_matches {
                    matching_files.insert(op.file_id);
                }
            }
            sheets.retain(|id| {
                self.sheet_file
                    .get(id)
                    .is_some_and(|file| matching_files.contains(file))
            });
            dirops.retain(|id| {
                self.dir_log
                    .get(*id)
                    .is_some_and(|op| matching_files.contains(&op.file_id))
            });
        }
        if let Some(req_actor) = actor_filter {
            sheets.retain(|id| {
                let Some(&file) = self.sheet_file.get(id) else {
                    return false;
                };
                let Some(state) = self.files.get(&file) else {
                    return false;
                };
                let Some(sheet) = state.dag.get(*id) else {
                    return false;
                };
                let eff = self.sheet_effective_actor(sheet);
                self.actors
                    .name(eff)
                    .is_some_and(|name| crate::chapter::actor_matches_hierarchy(req_actor, name))
            });
            let kept_sheet_files: std::collections::BTreeSet<FileId> = sheets
                .iter()
                .filter_map(|id| self.sheet_file.get(id).copied())
                .collect();
            dirops.retain(|id| {
                let actor_ok = self
                    .dir_op_actor(*id)
                    .and_then(|aid| self.actors.name(aid))
                    .is_some_and(|name| crate::chapter::actor_matches_hierarchy(req_actor, name));
                if actor_ok {
                    return true;
                }
                self.dir_log.get(*id).is_some_and(|op| {
                    matches!(op.kind, crate::dirop::DirOpKind::Link { .. })
                        && kept_sheet_files.contains(&op.file_id)
                })
            });
        }
        let mut draft = self.empty_draft(view, if undo { TxnKind::Undo } else { TxnKind::Redo })?;
        for id in dirops {
            if undo {
                draft.dir_new.remove(id);
            } else {
                draft.dir_new.insert(id);
            }
        }
        for id in sheets {
            let file = *self
                .sheet_file
                .get(&id)
                .ok_or(TimelineError::UnknownSheet(id))?;
            let current = view_state.masks.get(&file).cloned().unwrap_or_default();
            let entry = draft.touch(file, &current);
            if undo {
                entry.new.remove(id);
            } else {
                entry.new.insert(id);
            }
        }
        draft.files.retain(|_, entry| entry.old != entry.new);
        if draft.files.is_empty() && draft.dir_old == draft.dir_new {
            return Ok(Planned::empty(
                ctx.next_lsn,
                if undo { TxnKind::Undo } else { TxnKind::Redo },
                view,
            ));
        }
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    fn plan_rewind_once(
        &self,
        view: ViewId,
        lsn: Lsn,
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        if lsn < view_state.spawn_lsn {
            return Err(TimelineError::BeforeViewSpawn {
                view,
                lsn,
                spawn: view_state.spawn_lsn,
            }
            .into());
        }
        if lsn > ctx.next_lsn {
            return Err(TimelineError::RewindToFuture {
                view,
                lsn,
                next: ctx.next_lsn,
            }
            .into());
        }
        let mut draft = self.empty_draft(view, TxnKind::Rewind)?;
        draft.dir_new = view_state.dir_log.at(lsn).cloned().unwrap_or_default();
        let mut files: BTreeSet<FileId> = self.files.keys().copied().collect();
        files.extend(view_state.masks.keys().copied());
        for file in files {
            let current = view_state.masks.get(&file).cloned().unwrap_or_default();
            // An expired reference is refused (§3.8.4): rewinding to a state
            // a rewrite invalidated is never silently aliased.
            let target = match view_state
                .mask_logs
                .get(&file)
                .and_then(|log| log.governing(lsn))
            {
                None => Mask::new(),
                Some(entry) => match entry.expired {
                    Some(generation) => {
                        return Err(TimelineError::ExpiredReference {
                            file,
                            lsn,
                            generation,
                        }
                        .into());
                    }
                    None => entry.mask.clone(),
                },
            };
            if current != target {
                let entry = draft.touch(file, &current);
                entry.new = target;
            }
        }
        if draft.files.is_empty() && draft.dir_old == draft.dir_new {
            return Ok(Planned::empty(ctx.next_lsn, TxnKind::Rewind, view));
        }
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    /// One-shot path-scoped rewind (§5.1). A file is in scope when its
    /// current path or its path at `lsn` is one of `paths`. In-scope files
    /// take their mask at `lsn` (an expired reference refuses); an in-scope
    /// file's DirOps return to their ON state at `lsn`, so its path returns
    /// with it. Out-of-scope files keep both, so restoring an in-scope path
    /// onto an out-of-scope occupant collides and the build refuses.
    fn plan_rewind_paths_once(
        &self,
        view: ViewId,
        lsn: Lsn,
        paths: &[RelPath],
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let view_state = self.view_state(view)?;
        if lsn < view_state.spawn_lsn {
            return Err(TimelineError::BeforeViewSpawn {
                view,
                lsn,
                spawn: view_state.spawn_lsn,
            }
            .into());
        }
        if lsn > ctx.next_lsn {
            return Err(TimelineError::RewindToFuture {
                view,
                lsn,
                next: ctx.next_lsn,
            }
            .into());
        }
        let dir_at_lsn = view_state.dir_log.at(lsn).cloned().unwrap_or_default();
        let paths_now = self
            .dir_log
            .path_state(&view_state.dir)
            .map_err(TimelineError::from)?;
        let paths_at_lsn = self
            .dir_log
            .path_state(&dir_at_lsn)
            .map_err(TimelineError::from)?;
        // Selection: the current OR historical owner of each requested path.
        let mut selected: BTreeSet<FileId> = BTreeSet::new();
        for path in paths {
            if let Some(file) = paths_now.owner(path) {
                selected.insert(file);
            }
            if let Some(file) = paths_at_lsn.owner(path) {
                selected.insert(file);
            }
        }
        let mut draft = self.empty_draft(view, TxnKind::Rewind)?;
        // Masks: only in-scope files move, and only to their state at lsn.
        for &file in &selected {
            let current = view_state.masks.get(&file).cloned().unwrap_or_default();
            let target = self.mask_at(view, file, lsn)?;
            if current != target {
                let entry = draft.touch(file, &current);
                entry.new = target;
            }
        }
        // DirOps: an in-scope file's ops follow their ON state at lsn, so
        // the file's ON chain is exactly its path state at lsn. Out-of-scope
        // ops stay as they are.
        let mut dir_new = view_state.dir.clone();
        for &file in &selected {
            for op in self.dir_log.ops_for(file) {
                let on_at_lsn = dir_at_lsn.contains(op.id);
                let on_now = view_state.dir.contains(op.id);
                if on_now && !on_at_lsn {
                    dir_new.remove(op.id);
                } else if on_at_lsn && !on_now {
                    dir_new.insert(op.id);
                }
            }
        }
        draft.dir_new = dir_new;
        if draft.files.is_empty() && draft.dir_old == draft.dir_new {
            return Ok(Planned::empty(ctx.next_lsn, TxnKind::Rewind, view));
        }
        Build::new(self, view, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    fn apply_path_catchup(
        &self,
        file: FileId,
        src_path: &RelPath,
        src_state: &ViewState,
        dst_path: Option<&RelPath>,
        dst_state: &ViewState,
        draft: &mut Draft,
        next_id: &mut Lsn,
    ) -> Result<(), PlanError> {
        if dst_path == Some(src_path) {
            return Ok(());
        }
        let file_ops = self.dir_log.ops_for(file);
        let dst_is_prefix = file_ops
            .iter()
            .all(|op| !dst_state.dir.contains(op.id) || src_state.dir.contains(op.id));
        let src_has_extra = file_ops
            .iter()
            .any(|op| src_state.dir.contains(op.id) && !dst_state.dir.contains(op.id));
        if dst_is_prefix && src_has_extra {
            for op in file_ops {
                if src_state.dir.contains(op.id) && !dst_state.dir.contains(op.id) {
                    draft.dir_new.insert(op.id);
                }
            }
            return Ok(());
        }
        let has_on = file_ops.iter().any(|op| dst_state.dir.contains(op.id));
        let op = match dst_path {
            None if !has_on => {
                for op in self.dir_log.ops_for(file) {
                    if src_state.dir.contains(op.id) {
                        draft.dir_new.insert(op.id);
                    }
                }
                return Ok(());
            }
            None => {
                let id = *next_id;
                *next_id += 1;
                self.dir_log
                    .link(id, file, src_path.clone(), EntryKind::File, &dst_state.dir)
                    .map_err(TimelineError::from)?
            }
            Some(path) => {
                let id = *next_id;
                *next_id += 1;
                self.dir_log
                    .move_file(id, file, path, src_path.clone(), &dst_state.dir)
                    .map_err(TimelineError::from)?
            }
        };
        draft.dir_new.insert(op.id);
        draft.new_dirops.push(op);
        Ok(())
    }

    fn apply_unlink_catchup(
        &self,
        file: FileId,
        src_state: &ViewState,
        dst_state: &ViewState,
        draft: &mut Draft,
        next_id: &mut Lsn,
    ) -> Result<(), PlanError> {
        let file_ops = self.dir_log.ops_for(file);
        let dst_is_prefix = file_ops
            .iter()
            .all(|op| !dst_state.dir.contains(op.id) || src_state.dir.contains(op.id));
        if dst_is_prefix {
            for op in file_ops {
                if src_state.dir.contains(op.id) && !dst_state.dir.contains(op.id) {
                    draft.dir_new.insert(op.id);
                }
            }
        } else {
            let id = *next_id;
            *next_id += 1;
            let op = self
                .dir_log
                .unlink(id, file, &dst_state.dir)
                .map_err(TimelineError::from)?;
            draft.dir_new.insert(op.id);
            draft.new_dirops.push(op);
        }
        Ok(())
    }

    fn plan_apply_once(
        &self,
        src: ViewId,
        dst: ViewId,
        paths: &[RelPath],
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        let src_state = self.view_state(src)?;
        let dst_state = self.view_state(dst)?;
        let src_paths = self
            .dir_log
            .path_state(&src_state.dir)
            .map_err(TimelineError::from)?;
        let dst_paths = self
            .dir_log
            .path_state(&dst_state.dir)
            .map_err(TimelineError::from)?;
        let mut draft = self.empty_draft(dst, TxnKind::Apply)?;
        let mut next_id = ctx.next_lsn + 1;
        let selected: Vec<(FileId, RelPath)> = src_paths
            .iter()
            .filter(|(_, entry)| entry.entry == EntryKind::File)
            .filter(|(_, entry)| {
                paths.is_empty() || paths.iter().any(|prefix| entry.path.starts_with(prefix))
            })
            .map(|(file, entry)| (file, entry.path.clone()))
            .collect();
        for (file, src_path) in selected {
            let src_mask = src_state.masks.get(&file).cloned().unwrap_or_default();
            if src_mask.is_empty() {
                continue;
            }
            let dst_mask = dst_state.masks.get(&file).cloned().unwrap_or_default();
            let on = src_mask.difference(&dst_mask);
            let dst_path = dst_paths.path_of(file).cloned();
            let src_has_dirops = self
                .dir_log
                .ops_for(file)
                .iter()
                .any(|op| src_state.dir.contains(op.id) && !dst_state.dir.contains(op.id));
            if on.is_empty() && !src_has_dirops {
                continue;
            }
            let dst_has_dirops = self
                .dir_log
                .ops_for(file)
                .iter()
                .any(|op| dst_state.dir.contains(op.id) && !src_state.dir.contains(op.id));
            if !on.is_empty() {
                let entry = draft.touch(file, &dst_mask);
                for id in on.iter() {
                    entry.new.insert(id);
                }
            }
            if src_has_dirops && dst_has_dirops && dst_path.as_ref() != Some(&src_path) {
                draft.extra_hazards.push(Hazard::PathCollision {
                    path: src_path,
                    files: vec![file],
                });
            } else {
                self.apply_path_catchup(
                    file,
                    &src_path,
                    src_state,
                    dst_path.as_ref(),
                    dst_state,
                    &mut draft,
                    &mut next_id,
                )?;
            }
        }
        let unlinked: Vec<FileId> = dst_paths
            .iter()
            .filter(|(_, entry)| entry.entry == EntryKind::File)
            .filter(|(file, _)| src_paths.path_of(*file).is_none())
            .filter(|(_, entry)| {
                paths.is_empty() || paths.iter().any(|prefix| entry.path.starts_with(prefix))
            })
            .filter(|(file, _)| {
                self.dir_log.ops_for(*file).iter().any(|op| {
                    matches!(op.kind, crate::dirop::DirOpKind::Unlink)
                        && src_state.dir.contains(op.id)
                        && !dst_state.dir.contains(op.id)
                })
            })
            .map(|(file, _)| file)
            .collect();
        for file in unlinked {
            let dst_has_dirops = self
                .dir_log
                .ops_for(file)
                .iter()
                .any(|op| dst_state.dir.contains(op.id) && !src_state.dir.contains(op.id));
            if dst_has_dirops {
                if let Some(dst_path) = dst_paths.path_of(file) {
                    draft.extra_hazards.push(Hazard::PathCollision {
                        path: dst_path.clone(),
                        files: vec![file],
                    });
                    continue;
                }
            }
            self.apply_unlink_catchup(file, src_state, dst_state, &mut draft, &mut next_id)?;
        }
        draft.files.retain(|_, entry| entry.old != entry.new);
        if draft.files.is_empty() && draft.dir_old == draft.dir_new && draft.extra_hazards.is_empty()
        {
            return Ok(Planned::empty(ctx.next_lsn, TxnKind::Apply, dst));
        }
        Build::new(self, dst, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    fn plan_apply_selective_once(
        &self,
        src: ViewId,
        dst: ViewId,
        specs: &BTreeMap<FileId, ViewApplyFileSpec>,
        unlinked_files: &[FileId],
        ctx: &PlanCtx<'_>,
    ) -> Result<Planned, PlanError> {
        if src == dst {
            return Err(TimelineError::InvalidApplySelection(
                "source and destination views must differ".to_owned(),
            )
            .into());
        }
        let src_state = self.view_state(src)?;
        let dst_state = self.view_state(dst)?;
        if specs.is_empty() && unlinked_files.is_empty() {
            return Ok(Planned::empty(ctx.next_lsn, TxnKind::Apply, dst));
        }
        for &file in unlinked_files {
            if specs.contains_key(&file) {
                return Err(TimelineError::InvalidApplySelection(format!(
                    "file {file} cannot be both applied and unlinked in one request"
                ))
                .into());
            }
        }
        let src_paths = self
            .dir_log
            .path_state(&src_state.dir)
            .map_err(TimelineError::from)?;
        let dst_paths = self
            .dir_log
            .path_state(&dst_state.dir)
            .map_err(TimelineError::from)?;
        let mut draft = self.empty_draft(dst, TxnKind::Apply)?;
        let mut staged = MemBlobs::default();
        let mut next_id = ctx.next_lsn + 1;

        for (&file, spec) in specs {
            let file_state = self
                .files
                .get(&file)
                .ok_or(TimelineError::UnknownFile(file))?;
            let src_mask = src_state.masks.get(&file).cloned().unwrap_or_default();
            let dst_mask = dst_state.masks.get(&file).cloned().unwrap_or_default();
            let src_path = src_paths.path_of(file).cloned();
            let dst_path = dst_paths.path_of(file).cloned();

            match spec {
                ViewApplyFileSpec::WholePath => {
                    let Some(sp) = src_path else {
                        return Err(TimelineError::InvalidApplySelection(format!(
                            "file {file} is not live in source view {src}"
                        ))
                        .into());
                    };
                    if src_mask.is_empty() {
                        return Err(TimelineError::InvalidApplySelection(format!(
                            "file {file} has empty source mask in view {src}"
                        ))
                        .into());
                    }
                    let on = src_mask.difference(&dst_mask);
                    if !on.is_empty() {
                        let entry = draft.touch(file, &dst_mask);
                        for id in on.iter() {
                            entry.new.insert(id);
                        }
                    }
                    self.apply_path_catchup(
                        file,
                        &sp,
                        src_state,
                        dst_path.as_ref(),
                        dst_state,
                        &mut draft,
                        &mut next_id,
                    )?;
                }
                ViewApplyFileSpec::Sheets {
                    sheets,
                    include_dirops,
                } => {
                    if sheets.is_empty() && !*include_dirops {
                        return Err(TimelineError::InvalidApplySelection(format!(
                            "file {file} selection has no sheets and include_dirops is false"
                        ))
                        .into());
                    }
                    let mut selected_set = BTreeSet::new();
                    for &sid in sheets {
                        let Some(&owner) = self.sheet_file.get(&sid) else {
                            return Err(TimelineError::UnknownSheet(sid).into());
                        };
                        if owner != file {
                            return Err(TimelineError::SheetWrongFile {
                                sheet: sid,
                                expected: file,
                                actual: owner,
                            }
                            .into());
                        }
                        if !src_mask.contains(sid) || dst_mask.contains(sid) {
                            return Err(TimelineError::InvalidApplySelection(format!(
                                "sheet {sid} on file {file} is not a view-only sheet of view {src}"
                            ))
                            .into());
                        }
                        selected_set.insert(sid);
                    }
                    // Verify parent dependency closure within view-only sheets without silent expansion.
                    let mut missing = Vec::new();
                    for &sid in &selected_set {
                        let Some(sheet) = file_state.dag.get(sid) else {
                            return Err(TimelineError::UnknownSheet(sid).into());
                        };
                        for parent_id in sheet.parents.iter() {
                            if src_mask.contains(parent_id)
                                && !dst_mask.contains(parent_id)
                                && !selected_set.contains(&parent_id)
                            {
                                missing.push(parent_id);
                            }
                        }
                    }
                    if !missing.is_empty() {
                        missing.sort_unstable();
                        missing.dedup();
                        return Err(TimelineError::MissingApplyDependencies {
                            file,
                            missing,
                            requested: selected_set.into_iter().collect(),
                        }
                        .into());
                    }

                    if !selected_set.is_empty() {
                        let entry = draft.touch(file, &dst_mask);
                        for sid in &selected_set {
                            entry.new.insert(*sid);
                        }
                    }
                    if *include_dirops {
                        match src_path {
                            Some(sp) => {
                                self.apply_path_catchup(
                                    file,
                                    &sp,
                                    src_state,
                                    dst_path.as_ref(),
                                    dst_state,
                                    &mut draft,
                                    &mut next_id,
                                )?;
                            }
                            None => {
                                if dst_path.is_none() {
                                    return Err(TimelineError::InvalidApplySelection(format!(
                                        "file {file} is absent in both source and destination"
                                    ))
                                    .into());
                                }
                                let has_unlink = self.dir_log.ops_for(file).iter().any(|op| {
                                    matches!(op.kind, crate::dirop::DirOpKind::Unlink)
                                        && src_state.dir.contains(op.id)
                                        && !dst_state.dir.contains(op.id)
                                });
                                if !has_unlink {
                                    return Err(TimelineError::InvalidApplySelection(format!(
                                        "file {file} was not unlinked by view {src}"
                                    ))
                                    .into());
                                }
                                self.apply_unlink_catchup(
                                    file,
                                    src_state,
                                    dst_state,
                                    &mut draft,
                                    &mut next_id,
                                )?;
                            }
                        }
                    } else if dst_path.is_none() && !selected_set.is_empty() {
                        return Err(TimelineError::InvalidApplySelection(format!(
                            "cannot apply sheets for unlinked file {file} without path creation DirOps"
                        ))
                        .into());
                    }
                }
                ViewApplyFileSpec::SynthesizedTextSheet {
                    base_mask,
                    text,
                    actor,
                    include_dirops,
                    mode,
                } => {
                    let Some(sp) = src_path else {
                        return Err(TimelineError::InvalidApplySelection(format!(
                            "cannot synthesize text sheet for unlinked file {file} in view {src}"
                        ))
                        .into());
                    };
                    if src_mask.is_empty() {
                        return Err(TimelineError::InvalidApplySelection(format!(
                            "file {file} has empty source mask in view {src}"
                        ))
                        .into());
                    }
                    for sid in base_mask.iter() {
                        if !src_mask.contains(sid) || !dst_mask.contains(sid) {
                            return Err(TimelineError::InvalidApplySelection(format!(
                                "base_mask sheet {sid} on file {file} is not shared between view {src} and destination {dst}"
                            ))
                            .into());
                        }
                    }
                    let base_resolved = if base_mask.is_empty() {
                        None
                    } else {
                        let resolved = self.resolve_mask(file, base_mask, ctx.blobs)?;
                        if resolved.kind != ContentKind::Text {
                            return Err(TimelineError::InvalidApplySelection(format!(
                                "base_mask for file {file} resolves to non-text kind {:?}",
                                resolved.kind
                            ))
                            .into());
                        }
                        Some(resolved)
                    };
                    let prev_pair = base_resolved
                        .as_ref()
                        .map(|r| (r.kind, r.bytes.as_slice()));
                    let mut sheet_parents = base_mask.clone();
                    if let Some(payload) = crate::diff::payload_for_capture(
                        prev_pair,
                        ContentKind::Text,
                        text.as_bytes(),
                        &mut staged,
                    ) {
                        let sid = next_id;
                        next_id += 1;
                        let sheet = Sheet {
                            id: sid,
                            file_id: file,
                            parents: sheet_parents.clone(),
                            actor: *actor,
                            op_group: None,
                            flags: SheetFlags::NONE,
                            stale_base: None,
                            timestamp_ns: ctx.timestamp_ns,
                            payload,
                        };
                        let entry = draft.touch(file, &dst_mask);
                        entry.new.insert(sid);
                        entry.new_sheets.push(sheet);
                        sheet_parents.insert(sid);
                    }
                    if let Some(target_mode) = *mode {
                        let dst_resolved = if dst_mask.is_empty() {
                            None
                        } else {
                            self.resolve_mask(file, &dst_mask, ctx.blobs).ok()
                        };
                        let dst_mode = dst_resolved
                            .as_ref()
                            .and_then(|r| r.mode)
                            .unwrap_or(DEFAULT_FILE_MODE);
                        if dst_mode != target_mode {
                            let sid = next_id;
                            next_id += 1;
                            let sheet = Sheet {
                                id: sid,
                                file_id: file,
                                parents: sheet_parents,
                                actor: *actor,
                                op_group: None,
                                flags: SheetFlags::NONE,
                                stale_base: None,
                                timestamp_ns: ctx.timestamp_ns,
                                payload: SheetPayload::Meta { mode: target_mode },
                            };
                            let entry = draft.touch(file, &dst_mask);
                            entry.new.insert(sid);
                            entry.new_sheets.push(sheet);
                        }
                    }
                    if *include_dirops {
                        self.apply_path_catchup(
                            file,
                            &sp,
                            src_state,
                            dst_path.as_ref(),
                            dst_state,
                            &mut draft,
                            &mut next_id,
                        )?;
                    } else if dst_path.is_none() {
                        return Err(TimelineError::InvalidApplySelection(format!(
                            "cannot synthesize text sheet for unlinked file {file} without create link"
                        ))
                        .into());
                    }
                }
            }
        }

        let mut seen_unlink = BTreeSet::new();
        for &file in unlinked_files {
            if !seen_unlink.insert(file) {
                continue;
            }
            if dst_paths.path_of(file).is_none() || src_paths.path_of(file).is_some() {
                return Err(TimelineError::InvalidApplySelection(format!(
                    "file {file} is not an active unlinked file from view {src} to destination {dst}"
                ))
                .into());
            }
            let has_unlink = self.dir_log.ops_for(file).iter().any(|op| {
                matches!(op.kind, crate::dirop::DirOpKind::Unlink)
                    && src_state.dir.contains(op.id)
                    && !dst_state.dir.contains(op.id)
            });
            if !has_unlink {
                return Err(TimelineError::InvalidApplySelection(format!(
                    "file {file} does not have a view-only Unlink DirOp in view {src}"
                ))
                .into());
            }
            self.apply_unlink_catchup(file, src_state, dst_state, &mut draft, &mut next_id)?;
        }

        draft.staged = staged;
        draft
            .files
            .retain(|_, entry| entry.old != entry.new || !entry.new_sheets.is_empty());
        if draft.files.is_empty() && draft.dir_old == draft.dir_new {
            return Ok(Planned::empty(ctx.next_lsn, TxnKind::Apply, dst));
        }
        Build::new(self, dst, draft, ctx.next_lsn, ctx.blobs)?.finish(ctx, None)
    }

    // -- target resolution ------------------------------------------------

    /// Resolve an undo/redo [`Target`] into (Sheets, DirOps) (§5.1).
    fn resolve_target(
        &self,
        view: ViewId,
        target: &Target,
    ) -> Result<(Vec<SheetId>, Vec<DirOpId>), TimelineError> {
        match target {
            Target::Sheets(ids) => {
                for id in ids {
                    if !self.sheet_file.contains_key(id) {
                        return Err(TimelineError::UnknownSheet(*id));
                    }
                }
                Ok((ids.to_vec(), Vec::new()))
            }
            Target::DirOps(ids) => {
                for id in ids {
                    if self.dir_log.get(*id).is_none() {
                        return Err(TimelineError::UnknownDirOp(*id));
                    }
                }
                Ok((Vec::new(), ids.to_vec()))
            }
            Target::OpGroup(group) => {
                if self.expired_op_groups.contains_key(group) {
                    return Err(TimelineError::ExpiredOpGroup { group: *group });
                }
                let sheets = self.op_group_members(*group);
                if sheets.is_empty() {
                    return Err(TimelineError::UnknownOpGroup(*group));
                }
                Ok((sheets, Vec::new()))
            }
            Target::Chapter { label, all_actors } => {
                let chapter = self
                    .chapters
                    .iter()
                    .filter(|chapter| chapter.view_id == view && chapter.label == *label)
                    .max_by_key(|chapter| chapter.lsn)
                    .ok_or_else(|| TimelineError::UnknownChapterLabel {
                        view,
                        label: label.clone(),
                    })?;
                self.chapter_sheets(view, chapter, *all_actors)
            }
            Target::ChapterId { id, all_actors } => {
                let chapter = self
                    .chapters
                    .iter()
                    .find(|chapter| chapter.id == *id)
                    .ok_or(TimelineError::UnknownChapter(*id))?;
                if chapter.view_id != view {
                    return Err(TimelineError::ChapterViewMismatch {
                        chapter: *id,
                        chapter_view: chapter.view_id,
                        requested: view,
                    });
                }
                self.chapter_sheets(view, chapter, *all_actors)
            }
        }
    }

    /// Sheets and DirOps inside `chapter`'s `(start, end]` span in `view`,
    /// filtered to `chapter.scope` unless `all_actors` is `true` (§5.1).
    pub fn chapter_span_selection(
        &self,
        view: ViewId,
        chapter: &Chapter,
        all_actors: bool,
    ) -> Result<(Vec<SheetId>, Vec<DirOpId>), TimelineError> {
        self.view_state(view)?;
        if chapter.view_id != view {
            return Err(TimelineError::ChapterViewMismatch {
                chapter: chapter.id,
                chapter_view: chapter.view_id,
                requested: view,
            });
        }
        self.chapter_sheets(view, chapter, all_actors)
    }

    /// Check §3.6.1 text (`OrphanedEdit`, `ResurrectionCollision`,
    /// `ConcurrentOverlap`) and `Whole`-sheet hazards of a counterfactual
    /// `before → after` mask transition for `file`, returning all detected
    /// hazards without refusing.
    pub fn check_mask_transition_hazards(
        &self,
        file: FileId,
        before: &Mask,
        after: &Mask,
        blobs: &dyn BlobSource,
    ) -> Result<Vec<Hazard>, TimelineError> {
        let state = self
            .files
            .get(&file)
            .ok_or(TimelineError::UnknownFile(file))?;
        for id in before.union(after).iter() {
            if state.dag.get(id).is_none() {
                return Err(TimelineError::UnknownSheet(id));
            }
        }
        if before == after {
            return Ok(Vec::new());
        }
        Build::for_transition(self, blobs).file_transition_hazards(
            file,
            before,
            after,
            HazardOptions::default(),
        )
    }

    /// Sheets inside a Chapter's span, filtered to its actor scope unless
    /// widened (§5.1).
    fn chapter_sheets(
        &self,
        view: ViewId,
        chapter: &Chapter,
        all_actors: bool,
    ) -> Result<(Vec<SheetId>, Vec<DirOpId>), TimelineError> {
        let start = chapter.lsn;
        let end = self
            .chapters
            .iter()
            .filter(|other| {
                other.view_id == view
                    && other.lsn > start
                    && scopes_overlap(&other.scope, &chapter.scope, &self.actors)
            })
            .map(|other| other.lsn)
            .min()
            .unwrap_or(u64::MAX);
        let actor_matches_id = |target_id: ActorId| -> bool {
            if all_actors {
                return true;
            }
            match &chapter.scope {
                ActorScope::All => true,
                ActorScope::Actor(wanted) => {
                    if target_id == *wanted {
                        return true;
                    }
                    match (self.actors.name(*wanted), self.actors.name(target_id)) {
                        (Some(parent), Some(target)) => {
                            crate::chapter::actor_matches_hierarchy(parent, target)
                        }
                        _ => false,
                    }
                }
                ActorScope::Session(session) => {
                    let Some(&sess_actor) = self.sessions.get(session) else {
                        return false;
                    };
                    if target_id == sess_actor {
                        return true;
                    }
                    match (self.actors.name(sess_actor), self.actors.name(target_id)) {
                        (Some(parent), Some(target)) => {
                            crate::chapter::actor_matches_hierarchy(parent, target)
                        }
                        _ => false,
                    }
                }
            }
        };
        let mut sheets = Vec::new();
        for state in self.files.values() {
            for sheet in state.dag.iter() {
                if sheet.id <= start || sheet.id > end {
                    continue;
                }
                if !actor_matches_id(self.sheet_effective_actor(sheet)) {
                    continue;
                }
                sheets.push(sheet.id);
            }
        }
        sheets.sort_unstable();

        let view_state = self.view_state(view)?;
        let sheets_mask: Mask = sheets.iter().copied().collect();
        let mut dirops = Vec::new();
        for op in self.dir_log.ops() {
            if op.id <= start || op.id > end {
                continue;
            }
            let actor_matches = if all_actors || matches!(chapter.scope, ActorScope::All) {
                true
            } else {
                self.dir_op_actor(op.id).is_some_and(actor_matches_id)
            };
            let creation_link_matches = !actor_matches
                && matches!(op.kind, crate::dirop::DirOpKind::Link { .. })
                && (view_state.masks.contains_key(&op.file_id)
                    || view_state.mask_logs.contains_key(&op.file_id)
                    || view_state.dir.contains(op.id))
                && self
                    .files
                    .get(&op.file_id)
                    .and_then(|fs| fs.dag.ids().min())
                    .is_some_and(|creation_sheet| sheets_mask.contains(creation_sheet))
                && view_state
                    .masks
                    .get(&op.file_id)
                    .is_none_or(|mask| mask.difference(&sheets_mask).is_empty());
            if actor_matches || creation_link_matches {
                dirops.push(op.id);
            }
        }
        Ok((sheets, dirops))
    }

    /// The image the mask's projection would have on disk.
    fn mask_image(
        &self,
        file: FileId,
        mask: &Mask,
        blobs: &dyn BlobSource,
    ) -> Result<Option<FileImage>, TimelineError> {
        if mask.is_empty() {
            return Ok(None);
        }
        let resolved = self.resolve_mask(file, mask, blobs)?;
        Ok(Some(FileImage {
            kind: resolved.kind,
            blob: hash_bytes(&resolved.bytes),
            mode: resolved.mode.unwrap_or(DEFAULT_FILE_MODE),
        }))
    }

    /// Resolve a non-empty mask for `file`. When the file's `FugueTree` is
    /// already hot in memory, projects from it directly without hitting blobs;
    /// when cold, uses the zero-tree fast path for single-`Whole` and
    /// non-`Text` masks and lazily hydrates the `FugueTree` only when CRDT
    /// replay is needed.
    pub fn resolve_mask(
        &self,
        file: FileId,
        mask: &Mask,
        blobs: &dyn BlobSource,
    ) -> Result<Resolved, TimelineError> {
        let state = self
            .files
            .get(&file)
            .ok_or(TimelineError::UnknownFile(file))?;
        {
            let guard = state.tree.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(tree) = guard.as_ref() {
                state.last_touch.store(self.next_tick(), Ordering::Relaxed);
                return Ok(resolve_content(&state.dag, tree, mask, blobs)?);
            }
        }
        if let Some(resolved) = resolve_without_tree(&state.dag, mask, blobs)? {
            return Ok(resolved);
        }
        let guard = state.lock_hydrated(blobs, self.next_tick())?;
        Ok(resolve_content(
            &state.dag,
            guard.as_ref().expect("hydrated"),
            mask,
            blobs,
        )?)
    }
}

/// What a compaction or re-genesis rewrite does to one live or historical
/// mask (§3.8.4).
#[derive(Debug, PartialEq)]
enum Rewrite {
    /// The mask names none of the replaced Sheets: keep it unchanged.
    Keep,
    /// Rewrite the mask through the alias table.
    Apply(Mask),
    /// The mask names only part of the replaced Sheet set.
    Partial,
    /// The mask failed identity/kind/mode validation across the rewrite.
    Invalid,
}

/// What a history rewrite does to one confirmed OpGroup (§3.8.4).
#[derive(Debug, PartialEq)]
enum GroupRewrite {
    /// Every member is replaced: the group aliases to `S*` and stays
    /// actionable.
    Alias,
    /// Some members are replaced: the group is expired — a partially
    /// destroyed group is never silently aliased.
    Expire,
}

/// Classify one mask across a rewrite: validate its identity sequence,
/// resolved kind, and mode against the pre-rewrite state (§3.8.4).
fn classify_rewritten(
    old_dag: &FileDag,
    old_tree: &FugueTree,
    mask: &Mask,
    covered: &Mask,
    target: SheetId,
    key_map: &BTreeMap<NodeKey, NodeKey>,
    new_tree: &FugueTree,
    new_dag: &FileDag,
    blobs: &dyn BlobSource,
) -> Rewrite {
    let present = mask.intersection(covered);
    if present.is_empty() {
        return Rewrite::Keep;
    }
    if present != *covered {
        return Rewrite::Partial;
    }
    let mut aliased = mask.difference(covered);
    aliased.insert(target);
    let before = identity_sequence(old_tree, mask, key_map);
    let after = identity_sequence(new_tree, &aliased, &BTreeMap::new());
    if before != after {
        return Rewrite::Invalid;
    }
    match (
        resolve_content(old_dag, old_tree, mask, blobs),
        resolve_content(new_dag, new_tree, &aliased, blobs),
    ) {
        (Ok(before), Ok(after)) if before.kind == after.kind && before.mode == after.mode => {
            Rewrite::Apply(aliased)
        }
        (Err(_), Err(_)) => Rewrite::Apply(aliased),
        _ => Rewrite::Invalid,
    }
}

// ---------------------------------------------------------------------------
// Planning vocabulary
// ---------------------------------------------------------------------------

/// The provenance of a caller-supplied read base (§4.6).
///
/// Provenance is checked before the `current == last_read_mask` fast path.
/// Only an authoritative base may auto-merge a stale write; a hint is
/// recorded but never merged (a later unrelated open never upgrades it),
/// and an ambiguous read — handles marked ambiguous as soon as the backing
/// bytes can change — has no authoritative base at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadBase<'a> {
    /// The base is bound to this save: an integration reports the generation
    /// its buffer was loaded from, or the bytes were written through the
    /// same handle that read them.
    Authoritative(&'a Mask),
    /// A recorded open/hint: never auto-merged.
    Hint(&'a Mask),
    /// The read was ambiguous: the caller supplies no authoritative base.
    Ambiguous,
}

impl ReadBase<'_> {
    /// The mask the base names, when one exists.
    fn mask(&self) -> Option<&Mask> {
        match self {
            ReadBase::Authoritative(mask) | ReadBase::Hint(mask) => Some(mask),
            ReadBase::Ambiguous => None,
        }
    }

    /// `true` when this base authorizes the §4.6 stale-write merge.
    fn is_authoritative(&self) -> bool {
        matches!(self, ReadBase::Authoritative(_))
    }
}

/// A stale write's policy (§4.6 step 4).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum StaleWritePolicy {
    /// Merge when hazard-free, otherwise record the writer's bytes as a
    /// sequential Sheet (§4.6 default).
    #[default]
    MergeOrWriterWins,
    /// Never merge: the writer's bytes always win.
    WriterWins,
    /// Merge and write a conflict Sheet for every hazard (§3.6.2).
    ConflictMarkers,
}

/// What an undo or redo targets (§5.1): a Sheet set, DirOps, a Chapter, or an
/// OpGroup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Sheets(Vec<SheetId>),
    DirOps(Vec<DirOpId>),
    /// The latest Chapter with this label in the target View; its span runs
    /// to the next Chapter with an overlapping scope (§5.1).
    Chapter {
        label: String,
        all_actors: bool,
    },
    ChapterId {
        id: ChapterId,
        all_actors: bool,
    },
    OpGroup(OpGroupId),
}

impl Target {
    pub fn sheets(ids: impl IntoIterator<Item = SheetId>) -> Self {
        Target::Sheets(ids.into_iter().collect())
    }

    pub fn dirops(ids: impl IntoIterator<Item = DirOpId>) -> Self {
        Target::DirOps(ids.into_iter().collect())
    }
}

/// Failure observing a worktree path during preflight drift reconciliation.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("failed to observe worktree path {path}: {message}")]
pub struct ObserveError {
    pub path: RelPath,
    pub message: String,
}

/// The caller-observed worktree, used to reconcile drift before a
/// materialization write (§3.9 step 3, I2). Implementations read the real
/// filesystem; tests use a map.
pub trait WorktreeObserver {
    /// Current content at `path`, or `Ok(None)` when nothing is there.
    /// Filesystem/permission/sharing errors MUST return `Err`, never `Ok(None)`.
    fn observe(&self, path: &RelPath) -> Result<Option<ObservedFile>, ObserveError>;
}

impl<F> WorktreeObserver for F
where
    F: Fn(&RelPath) -> Result<Option<ObservedFile>, ObserveError>,
{
    fn observe(&self, path: &RelPath) -> Result<Option<ObservedFile>, ObserveError> {
        self(path)
    }
}

/// One observed file: its bytes, whether it is a symlink, and its mode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedFile {
    pub bytes: Vec<u8>,
    pub is_symlink: bool,
    pub mode: u32,
}

impl ObservedFile {
    pub fn new(bytes: impl Into<Vec<u8>>, is_symlink: bool, mode: u32) -> Self {
        ObservedFile {
            bytes: bytes.into(),
            is_symlink,
            mode,
        }
    }

    /// A regular file with [`DEFAULT_FILE_MODE`].
    pub fn file(bytes: impl Into<Vec<u8>>) -> Self {
        Self::new(bytes, false, DEFAULT_FILE_MODE)
    }
}

/// Inputs to a planner (§3.6.2, §3.9, §5.2).
#[derive(Clone)]
pub struct PlanCtx<'a> {
    /// Lsn of this transaction's `TxnBegin`; records take the following Lsns.
    pub next_lsn: Lsn,
    pub policy: ConflictPolicy,
    pub stale_write: StaleWritePolicy,
    pub hazard_opts: HazardOptions,
    pub cascade_limit: usize,
    /// Proceed with a cascade closure larger than `cascade_limit`.
    pub force: bool,
    pub rules: ClassifyRules,
    /// Actor recorded for drift captures (§3.9 step 3).
    pub actor: ActorId,
    /// Timestamp stored on new Sheets (informational, §3.1).
    pub timestamp_ns: u64,
    /// Volatile or untracked paths that a newly live tracked path must not
    /// occupy (`PathCollision`, §3.7).
    pub occupied: Option<&'a BTreeSet<RelPath>>,
    /// Observed worktree; enables drift reconciliation.
    pub observer: Option<&'a dyn WorktreeObserver>,
    /// Durable blob source. Empty by default; a store attaches its blob store.
    pub blobs: &'a dyn BlobSource,
}

/// Blob source used when a caller plans without attaching a real store.
struct EmptyBlobs;

impl BlobSource for EmptyBlobs {
    fn blob(&self, hash: &BlobHash) -> Result<Cow<'_, [u8]>, BlobError> {
        Err(BlobError::Missing(*hash))
    }
}

static EMPTY_BLOBS: EmptyBlobs = EmptyBlobs;

impl Default for PlanCtx<'_> {
    fn default() -> Self {
        PlanCtx::new(1)
    }
}

impl<'a> PlanCtx<'a> {
    pub fn new(next_lsn: Lsn) -> Self {
        PlanCtx {
            next_lsn,
            policy: ConflictPolicy::Strict,
            stale_write: StaleWritePolicy::MergeOrWriterWins,
            hazard_opts: HazardOptions::default(),
            cascade_limit: DEFAULT_CASCADE_LIMIT,
            force: false,
            rules: ClassifyRules::default(),
            actor: SHEAF_ACTOR,
            timestamp_ns: 0,
            occupied: None,
            observer: None,
            blobs: &EMPTY_BLOBS,
        }
    }

    pub fn with_policy(mut self, policy: ConflictPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_stale_write(mut self, policy: StaleWritePolicy) -> Self {
        self.stale_write = policy;
        self
    }

    pub fn with_cascade_limit(mut self, limit: usize) -> Self {
        self.cascade_limit = limit;
        self
    }

    pub fn with_force(mut self, force: bool) -> Self {
        self.force = force;
        self
    }

    pub fn with_rules(mut self, rules: ClassifyRules) -> Self {
        self.rules = rules;
        self
    }

    pub fn with_actor(mut self, actor: ActorId) -> Self {
        self.actor = actor;
        self
    }

    pub fn with_timestamp(mut self, timestamp_ns: u64) -> Self {
        self.timestamp_ns = timestamp_ns;
        self
    }

    pub fn with_occupied(mut self, occupied: &'a BTreeSet<RelPath>) -> Self {
        self.occupied = Some(occupied);
        self
    }

    pub fn with_observer(mut self, observer: &'a dyn WorktreeObserver) -> Self {
        self.observer = Some(observer);
        self
    }

    pub fn with_blobs(mut self, blobs: &'a dyn BlobSource) -> Self {
        self.blobs = blobs;
        self
    }
}

/// Sheets and DirOps added to a transition by the `Cascade` policy (§3.6.2).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CascadeClosure {
    pub sheets: Vec<SheetId>,
    pub dirops: Vec<DirOpId>,
}

impl CascadeClosure {
    pub fn len(&self) -> usize {
        self.sheets.len() + self.dirops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.sheets.is_empty() && self.dirops.is_empty()
    }
}

/// A structured policy refusal; `hazards` covers every file (§3.9 step 1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub policy: ConflictPolicy,
    pub hazards: Vec<Hazard>,
    /// The cascade closure when `policy == Cascade`.
    pub cascade: Option<CascadeClosure>,
}

/// Per-file specification for [`Timeline::plan_apply_selective`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewApplyFileSpec {
    /// Apply all View-only Sheets and catch up the PathMap to `src`.
    WholePath,
    /// Apply an explicit subset of View-only Sheets, optionally catching up DirOps.
    Sheets {
        sheets: Vec<SheetId>,
        include_dirops: bool,
    },
    /// Synthesize one text Sheet from `base_mask` to `text` (for hunk-level cherry-pick).
    SynthesizedTextSheet {
        base_mask: Mask,
        text: String,
        actor: ActorId,
        include_dirops: bool,
        mode: Option<u32>,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    #[error("policy {:?} refused the transaction with {} hazard(s)", .0.policy, .0.hazards.len())]
    Refused(Box<Refusal>),
    #[error(transparent)]
    Observe(#[from] ObserveError),
    #[error(transparent)]
    Timeline(#[from] TimelineError),
    #[error(transparent)]
    Compact(#[from] CompactError),
    #[error(transparent)]
    Regenesis(#[from] RegenesisError),
}

/// One planned record, in the Lsn order the WAL assigns.
#[derive(Clone, Copy, Debug)]
pub enum PlannedRecord<'a> {
    Sheet(&'a Sheet),
    DirOp(&'a DirOp),
    Compact(&'a CompactRecord),
    Regenesis(&'a RegenesisRecord),
}

/// The payload of a `Compact` WAL record (§3.8.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactRecord {
    pub file: FileId,
    pub members: Mask,
    /// The replacement Sheet `S*`; its id is `max(members)`.
    pub result: Sheet,
}

/// The payload of a `Regenesis` WAL record (§3.8.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegenesisRecord {
    pub file: FileId,
    pub horizon: Mask,
    pub base: Sheet,
    pub dropped: Mask,
    pub base_mode: Option<u32>,
}

/// A pure planning result (§3.9 step 1): records, mask transitions, blobs,
/// and worktree writes.
#[derive(Clone, Debug)]
pub struct Planned {
    pub plan: TxnPlan,
    /// Sheets to append, ascending by id.
    pub sheets: Vec<Sheet>,
    /// DirOps to append, ascending by id.
    pub dirops: Vec<DirOp>,
    /// Blob bytes the store must persist before `TxnBegin`.
    pub blobs: Vec<(BlobHash, Vec<u8>)>,
    /// Sheets and DirOps the `Cascade` policy added, if any.
    pub cascade: Option<CascadeClosure>,
    /// The capture session and its actor (registered on commit, §4.6).
    pub session: Option<(SessionKey, ActorId)>,
    /// A `Compact` record to append (§3.8.1).
    pub compact: Option<CompactRecord>,
    /// A `Regenesis` record to append (§3.8.3).
    pub regenesis: Option<RegenesisRecord>,
}

impl Planned {
    pub fn empty(id: Lsn, kind: TxnKind, view: ViewId) -> Self {
        Planned {
            plan: TxnPlan {
                id,
                kind,
                view,
                files: Vec::new(),
                dir: DirPlan::default(),
                writes: Vec::new(),
                dirs: Vec::new(),
            },
            sheets: Vec::new(),
            dirops: Vec::new(),
            blobs: Vec::new(),
            cascade: None,
            session: None,
            compact: None,
            regenesis: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.plan.files.is_empty()
            && self.plan.dir.off.is_empty()
            && self.plan.dir.on.is_empty()
            && self.plan.writes.is_empty()
            && self.sheets.is_empty()
            && self.dirops.is_empty()
            && self.compact.is_none()
            && self.regenesis.is_none()
    }

    /// The appended records in ascending Lsn order.
    pub fn records(&self) -> Vec<PlannedRecord<'_>> {
        let mut records: Vec<PlannedRecord<'_>> = self
            .sheets
            .iter()
            .map(PlannedRecord::Sheet)
            .chain(self.dirops.iter().map(PlannedRecord::DirOp))
            .collect();
        records.sort_by_key(|record| match record {
            PlannedRecord::Sheet(sheet) => sheet.id,
            PlannedRecord::DirOp(op) => op.id,
            PlannedRecord::Compact(_) | PlannedRecord::Regenesis(_) => u64::MAX,
        });
        if let Some(compact) = &self.compact {
            records.push(PlannedRecord::Compact(compact));
        }
        if let Some(regenesis) = &self.regenesis {
            records.push(PlannedRecord::Regenesis(regenesis));
        }
        records
    }
}

/// An open conflict in a View (§3.6.2).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OpenConflict {
    pub view: ViewId,
    pub file: FileId,
    pub path: Option<RelPath>,
    pub sheet: SheetId,
    pub actor: ActorId,
    pub lines: LineRange,
}

/// Errors from replay and planning inputs.
#[derive(Debug, thiserror::Error)]
pub enum TimelineError {
    #[error("view {0} does not exist")]
    UnknownView(ViewId),
    #[error("view {0} already exists")]
    ViewExists(ViewId),
    #[error("file {0} does not exist")]
    UnknownFile(FileId),
    #[error("sheet {0} does not exist")]
    UnknownSheet(SheetId),
    #[error("sheet {sheet} belongs to file {actual}, not {expected}")]
    SheetWrongFile {
        sheet: SheetId,
        expected: FileId,
        actual: FileId,
    },
    #[error("DirOp {0} does not exist")]
    UnknownDirOp(DirOpId),
    #[error("chapter {0} does not exist")]
    UnknownChapter(ChapterId),
    #[error("chapter {0} already exists")]
    ChapterExists(ChapterId),
    #[error("no chapter labelled {label:?} in view {view}")]
    UnknownChapterLabel { view: ViewId, label: String },
    #[error("chapter {chapter} belongs to view {chapter_view}, not {requested}")]
    ChapterViewMismatch {
        chapter: ChapterId,
        chapter_view: ViewId,
        requested: ViewId,
    },
    #[error("OpGroup {0} has no Sheets")]
    UnknownOpGroup(OpGroupId),
    #[error("OpGroup {group} was expired by a history rewrite")]
    ExpiredOpGroup { group: OpGroupId },
    #[error("path {path} is not tracked in view {view}")]
    PathNotTracked { view: ViewId, path: RelPath },
    #[error("path {0} is a tracked directory, not a file")]
    PathIsDirectory(RelPath),
    #[error("file {file} cannot be revived at path {path} in view {view}: the path is tracked or the file holds a live PathMap entry")]
    PathReuseRefused {
        view: ViewId,
        path: RelPath,
        file: FileId,
    },
    #[error("rewinding view {view} to Lsn {lsn} is before the view spawned at {spawn}")]
    BeforeViewSpawn { view: ViewId, lsn: Lsn, spawn: Lsn },
    #[error("rewinding view {view} to Lsn {lsn} is past the next Lsn {next}")]
    RewindToFuture { view: ViewId, lsn: Lsn, next: Lsn },
    #[error("the transaction would leave file {file} live at {path} with an empty mask")]
    EmptyMaskLive {
        view: ViewId,
        file: FileId,
        path: RelPath,
    },
    #[error("two materialize steps target the same path {0}")]
    ConflictingWrites(RelPath),
    #[error("mask history for view {view}, file {file:?} arrived out of order at Lsn {lsn}")]
    LsnOutOfOrder {
        view: ViewId,
        file: Option<FileId>,
        lsn: Lsn,
    },
    #[error("drift at {path} did not settle after {rounds} captures")]
    DriftDidNotSettle { path: RelPath, rounds: usize },
    #[error("compact record result does not match the recomputed rewrite")]
    CompactResultMismatch,
    #[error("regenesis record does not match the recomputed rewrite")]
    RegenesisMismatch,
    #[error("a live mask contains only part of the replaced Sheet set")]
    PartialReplacedMask,
    #[error("reference to file {file} at Lsn {lsn} expired at generation {generation}")]
    ExpiredReference { file: FileId, lsn: Lsn, generation: u64 },
    #[error("identity validation refused the rewrite of file {file}")]
    RewriteValidationFailed { file: FileId },
    #[error("selective apply on file {file} requires parent sheet(s) {missing:?} which were not selected")]
    MissingApplyDependencies {
        file: FileId,
        missing: Vec<SheetId>,
        requested: Vec<SheetId>,
    },
    #[error("invalid selective apply selection: {0}")]
    InvalidApplySelection(String),
    #[error(transparent)]
    Compact(#[from] CompactError),
    #[error(transparent)]
    Regenesis(#[from] RegenesisError),
    #[error(transparent)]
    Dag(#[from] DagError),
    #[error(transparent)]
    Tree(#[from] TreeError),
    #[error(transparent)]
    DirLog(#[from] DirLogError),
    #[error(transparent)]
    DirBuild(#[from] DirBuildError),
    #[error(transparent)]
    PathState(#[from] PathStateError),
    #[error(transparent)]
    Resolve(#[from] ResolveError),
    #[error(transparent)]
    Detect(#[from] DetectError),
    #[error(transparent)]
    Apply(#[from] ApplyError),
    #[error(transparent)]
    Blob(#[from] BlobError),
}

// ---------------------------------------------------------------------------
// Drafts
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct FileDraft {
    old: Mask,
    new: Mask,
    new_sheets: Vec<Sheet>,
}

#[derive(Clone, Debug)]
struct Draft {
    kind: TxnKind,
    files: BTreeMap<FileId, FileDraft>,
    dir_old: Mask,
    dir_new: Mask,
    new_dirops: Vec<DirOp>,
    staged: MemBlobs,
    /// Target images computed without touching the tree (sequential captures).
    known_images: BTreeMap<FileId, FileImage>,
    /// Worktree state a capture already left on disk, keyed by path. `None`
    /// means the path is absent. `materialize` compares the target projection
    /// against this instead of the old mask's projection, so a capture emits
    /// no write for bytes the tool already wrote (§3.3, §4.4).
    observed: BTreeMap<RelPath, Option<FileImage>>,
    /// Every new Sheet is a sequential append onto `old` (proven hazard-free).
    sequential: bool,
    /// A nested policy (the §4.6 stale-write policy) already produced the
    /// final transition, so [`Build::finish`] must not run another one.
    policy_applied: bool,
    session: Option<(SessionKey, ActorId)>,
    /// Planner-detected hazards (such as divergent dual-DirOp conflicts).
    extra_hazards: Vec<Hazard>,
}

impl Draft {
    fn touch(&mut self, file: FileId, current: &Mask) -> &mut FileDraft {
        self.files.entry(file).or_insert_with(|| FileDraft {
            old: current.clone(),
            new: current.clone(),
            new_sheets: Vec::new(),
        })
    }
}

// ---------------------------------------------------------------------------
// Working views for hazard detection and projection
// ---------------------------------------------------------------------------

struct StagedBlobs<'a> {
    extra: &'a MemBlobs,
    base: &'a dyn BlobSource,
}

impl BlobSource for StagedBlobs<'_> {
    fn blob(&self, hash: &BlobHash) -> Result<Cow<'_, [u8]>, BlobError> {
        match self.extra.0.get(hash) {
            Some(bytes) => Ok(Cow::Borrowed(bytes.as_slice())),
            None => self.base.blob(hash),
        }
    }
}

enum DagRef<'a> {
    Existing(&'a FileDag),
    Built(FileDag),
}

impl Deref for DagRef<'_> {
    type Target = FileDag;
    fn deref(&self) -> &FileDag {
        match self {
            DagRef::Existing(dag) => dag,
            DagRef::Built(dag) => dag,
        }
    }
}

enum TreeRef<'a> {
    Guarded(MutexGuard<'a, Option<FugueTree>>),
    Built(Box<FugueTree>),
}

impl Deref for TreeRef<'_> {
    type Target = FugueTree;
    fn deref(&self) -> &FugueTree {
        match self {
            TreeRef::Guarded(guard) => guard.as_ref().expect("hydrated before wrapping"),
            TreeRef::Built(tree) => tree,
        }
    }
}

/// A draft plus the working DirLog and blob overlay it is checked against.
struct Build<'a> {
    tl: &'a Timeline,
    blobs: &'a dyn BlobSource,
    view: ViewId,
    draft: Draft,
    dir_log: DirLog,
    staged: MemBlobs,
    /// Transaction Lsn; the exact-state boundary.
    before: Lsn,
    next_free: Lsn,
}

impl<'a> Build<'a> {
    fn new(
        tl: &'a Timeline,
        view: ViewId,
        draft: Draft,
        txn: Lsn,
        blobs: &'a dyn BlobSource,
    ) -> Result<Self, TimelineError> {
        tl.view_state(view)?;
        let mut dir_log = tl.dir_log.clone();
        for op in &draft.new_dirops {
            dir_log.append(op.clone())?;
        }
        let staged = draft.staged.clone();
        let next_free = tl_next_free(&draft).max(tl.last_lsn + 1).max(txn + 1);
        Ok(Build {
            tl,
            blobs,
            view,
            draft,
            dir_log,
            staged,
            before: txn,
            next_free,
        })
    }

    /// Lightweight read-only `Build` for counterfactual single-file mask
    /// transition hazard checks (no View mutation, DirLog clone, or staging).
    fn for_transition(tl: &'a Timeline, blobs: &'a dyn BlobSource) -> Self {
        Build {
            tl,
            blobs,
            view: 0,
            draft: Draft {
                kind: TxnKind::Apply,
                files: BTreeMap::new(),
                dir_old: Mask::new(),
                dir_new: Mask::new(),
                new_dirops: Vec::new(),
                staged: MemBlobs::default(),
                known_images: BTreeMap::new(),
                observed: BTreeMap::new(),
                sequential: false,
                policy_applied: false,
                session: None,
                extra_hazards: Vec::new(),
            },
            dir_log: DirLog::new(),
            staged: MemBlobs::default(),
            before: tl.last_lsn,
            next_free: tl.last_lsn + 1,
        }
    }

    fn new_sheets(&self, file: FileId) -> &[Sheet] {
        self.draft
            .files
            .get(&file)
            .map(|draft| draft.new_sheets.as_slice())
            .unwrap_or(&[])
    }

    fn mask_needs_new(&self, file: FileId, mask: &Mask) -> bool {
        self.new_sheets(file)
            .iter()
            .any(|sheet| mask.contains(sheet.id))
    }

    fn dag(&self, file: FileId, mask: &Mask) -> Result<DagRef<'_>, TimelineError> {
        if !self.mask_needs_new(file, mask) {
            return self
                .tl
                .files
                .get(&file)
                .map(|state| DagRef::Existing(&state.dag))
                .ok_or(TimelineError::UnknownFile(file));
        }
        let mut dag = self
            .tl
            .files
            .get(&file)
            .map(|state| state.dag.clone())
            .unwrap_or_else(|| FileDag::new(file));
        for sheet in self.new_sheets(file) {
            dag.insert(sheet.clone())?;
        }
        Ok(DagRef::Built(dag))
    }

    fn tree(&self, file: FileId, mask: &Mask) -> Result<TreeRef<'_>, TimelineError> {
        if !self.mask_needs_new(file, mask) {
            let state = self
                .tl
                .files
                .get(&file)
                .ok_or(TimelineError::UnknownFile(file))?;
            let guard = state.lock_hydrated(self.blobs, self.tl.next_tick())?;
            return Ok(TreeRef::Guarded(guard));
        }
        let dag = self.dag(file, mask)?;
        let mut tree = match self.tl.files.get(&file) {
            Some(state) => {
                let guard = state.lock_hydrated(self.blobs, self.tl.next_tick())?;
                clone_tree(guard.as_ref().expect("hydrated"))
            }
            None => FugueTree::new(file),
        };
        let blobs = StagedBlobs {
            extra: &self.staged,
            base: self.blobs,
        };
        for sheet in self.new_sheets(file) {
            tree.extend(&dag, sheet.id, &blobs)?;
        }
        Ok(TreeRef::Built(Box::new(tree)))
    }

    fn resolve(&self, file: FileId, mask: &Mask) -> Result<Resolved, TimelineError> {
        let dag = self.dag(file, mask)?;
        let blobs = StagedBlobs {
            extra: &self.staged,
            base: self.blobs,
        };
        let tree_is_hot = !self.mask_needs_new(file, mask)
            && self.tl.files.get(&file).is_some_and(|state| {
                state
                    .tree
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_some()
            });
        if !tree_is_hot {
            if let Some(resolved) = resolve_without_tree(&dag, mask, &blobs)? {
                return Ok(resolved);
            }
        }
        let tree = self.tree(file, mask)?;
        Ok(resolve_content(&dag, &tree, mask, &blobs)?)
    }

    fn kind(&self, file: FileId, mask: &Mask) -> Result<Option<ContentKind>, TimelineError> {
        if mask.is_empty() {
            return Ok(None);
        }
        let dag = self.dag(file, mask)?;
        let mut kind = None;
        for id in mask.iter() {
            let sheet = dag.get(id).ok_or(TimelineError::UnknownSheet(id))?;
            match &sheet.payload {
                SheetPayload::TextOps(_) => kind = Some(ContentKind::Text),
                SheetPayload::Whole {
                    kind: sheet_kind, ..
                } => kind = Some(*sheet_kind),
                SheetPayload::Meta { .. } => {}
            }
        }
        Ok(kind)
    }

    fn image(&self, file: FileId, mask: &Mask) -> Result<Option<FileImage>, TimelineError> {
        if mask.is_empty() {
            return Ok(None);
        }
        if let Some(draft) = self.draft.files.get(&file) {
            if draft.new == *mask {
                if let Some(image) = self.draft.known_images.get(&file) {
                    return Ok(Some(image.clone()));
                }
            }
        }
        let resolved = self.resolve(file, mask)?;
        Ok(Some(FileImage {
            kind: resolved.kind,
            blob: hash_bytes(&resolved.bytes),
            mode: resolved.mode.unwrap_or(DEFAULT_FILE_MODE),
        }))
    }

    /// Ensure the blob for `mask`'s file image is in the plan's staging set,
    /// so the executor can materialize the write (§3.9 step 3).
    fn stage_image(&mut self, file: FileId, mask: &Mask) -> Result<(), TimelineError> {
        if let Some(image) = self.image(file, mask)? {
            if !self.staged.0.contains_key(&image.blob) {
                let resolved = self.resolve(file, mask)?;
                self.staged.put(&resolved.bytes);
            }
        }
        Ok(())
    }

    /// Every hazard of the draft's transitions (§3.6.1).
    fn hazards(&self, ctx: &PlanCtx<'_>) -> Result<Vec<Hazard>, TimelineError> {
        let mut hazards = self.hazards_text(ctx)?;
        hazards.extend(self.draft.extra_hazards.iter().cloned());
        let empty = BTreeSet::new();
        let occupied = ctx.occupied.unwrap_or(&empty);
        hazards.extend(check_transition(
            &self.dir_log,
            &self.draft.dir_old,
            &self.draft.dir_new,
            occupied,
        ));
        hazards.sort();
        hazards.dedup();
        Ok(hazards)
    }

    /// Text and `Whole`-sheet hazards for one file transition `old → new`
    /// (§3.6.1 #1–#3).
    fn file_transition_hazards(
        &self,
        file: FileId,
        old: &Mask,
        new: &Mask,
        hazard_opts: HazardOptions,
    ) -> Result<Vec<Hazard>, TimelineError> {
        if old == new {
            return Ok(Vec::new());
        }
        let mut hazards = Vec::new();
        let old_kind = self.kind(file, old)?;
        let new_kind = self.kind(file, new)?;
        if old_kind == Some(ContentKind::Text) && new_kind == Some(ContentKind::Text) {
            let dag = self.dag(file, new)?;
            let tree = self.tree(file, new)?;
            hazards.extend(detect_text(&dag, &tree, old, new, hazard_opts)?);
        } else {
            let dag = self.dag(file, new)?;
            let added = new.difference(old);
            let kept = old.intersection(new);
            for s in added.iter() {
                let Some(s_sheet) = dag.get(s) else {
                    continue;
                };
                if matches!(s_sheet.payload, SheetPayload::Meta { .. }) {
                    continue;
                }
                for m in kept.iter() {
                    let Some(m_sheet) = dag.get(m) else {
                        continue;
                    };
                    if matches!(m_sheet.payload, SheetPayload::Meta { .. }) {
                        continue;
                    }
                    if !s_sheet.parents.contains(m) && !m_sheet.parents.contains(s) {
                        hazards.push(Hazard::ConcurrentOverlap {
                            file,
                            a: s.min(m),
                            b: s.max(m),
                            lines: LineRange { start: 1, end: 1 },
                        });
                    }
                }
            }
        }
        hazards.sort();
        hazards.dedup();
        Ok(hazards)
    }

    /// Text and `Whole`-sheet hazards: `OrphanedEdit`, `ResurrectionCollision`,
    /// `ConcurrentOverlap` (§3.6.1 #1–#3).
    fn hazards_text(&self, ctx: &PlanCtx<'_>) -> Result<Vec<Hazard>, TimelineError> {
        let mut hazards = Vec::new();
        let view_state = self.tl.view_state(self.view)?;
        for (&file, draft) in &self.draft.files {
            if self.draft.sequential {
                continue;
            }
            let historical = view_state
                .mask_logs
                .get(&file)
                .is_some_and(|log| log.is_historical(&draft.new, self.before));
            if historical {
                continue;
            }
            hazards.extend(self.file_transition_hazards(
                file,
                &draft.old,
                &draft.new,
                ctx.hazard_opts,
            )?);
        }
        hazards.sort();
        hazards.dedup();
        Ok(hazards)
    }

    /// Cascade policy (§3.6.2): add hazard-causing Sheets and DirOps to the
    /// off set until hazard-free or no progress is possible.
    fn cascade(
        &mut self,
        ctx: &PlanCtx<'_>,
    ) -> Result<(CascadeClosure, Vec<Hazard>), TimelineError> {
        let mut closure = CascadeClosure::default();
        for _ in 0..64 {
            let hazards = self.hazards(ctx)?;
            if hazards.is_empty() {
                return Ok((closure, hazards));
            }
            let mut progress = false;
            let mut blocked = false;
            for hazard in &hazards {
                match hazard {
                    Hazard::OrphanedEdit { file, sheet, .. } => {
                        progress |= self.off_sheet(*file, *sheet, &mut closure);
                    }
                    Hazard::ResurrectionCollision {
                        file, colliding, ..
                    } => {
                        progress |= self.off_sheet(*file, *colliding, &mut closure);
                    }
                    Hazard::ConcurrentOverlap { file, a, b, .. } => {
                        let draft = self
                            .draft
                            .files
                            .get(file)
                            .expect("a text hazard names a drafted file");
                        let on = draft.new.difference(&draft.old);
                        let target = if on.contains(*a) {
                            *b
                        } else if on.contains(*b) {
                            *a
                        } else {
                            *b
                        };
                        progress |= self.off_sheet(*file, target, &mut closure);
                    }
                    Hazard::PathDependency { dirop, kind, .. } => match kind {
                        crate::hazard::PathDependencyKind::OffWithOnDescendant => {
                            let cascaded =
                                cascade_off(&self.dir_log, &self.draft.dir_new, &[*dirop]);
                            let removed = self.draft.dir_new.difference(&cascaded);
                            for id in removed.iter() {
                                closure.dirops.push(id);
                                self.draft.dir_new.remove(id);
                                progress = true;
                            }
                        }
                        crate::hazard::PathDependencyKind::OnWithOffParent => {
                            if self.draft.dir_new.remove(*dirop) {
                                closure.dirops.push(*dirop);
                                progress = true;
                            }
                        }
                        crate::hazard::PathDependencyKind::MultipleHeads => {
                            // A head this transaction turned ON is the cause.
                            // A pre-existing head left fragmentary by another
                            // OFF is repaired by that hazard's cascade; offing
                            // it here would destroy the surviving chain.
                            let newly_on = self
                                .draft
                                .dir_new
                                .difference(&self.draft.dir_old)
                                .contains(*dirop);
                            if newly_on && self.draft.dir_new.remove(*dirop) {
                                closure.dirops.push(*dirop);
                                progress = true;
                            }
                        }
                    },
                    Hazard::PathCollision { .. } => {
                        blocked = true;
                    }
                }
            }
            closure.sheets.sort_unstable();
            closure.sheets.dedup();
            closure.dirops.sort_unstable();
            closure.dirops.dedup();
            if blocked || !progress {
                break;
            }
        }
        let remaining = self.hazards(ctx)?;
        Ok((closure, remaining))
    }

    fn off_sheet(&mut self, file: FileId, sheet: SheetId, closure: &mut CascadeClosure) -> bool {
        let Some(draft) = self.draft.files.get_mut(&file) else {
            return false;
        };
        if !draft.new.remove(sheet) {
            return false;
        }
        self.draft.known_images.remove(&file);
        closure.sheets.push(sheet);
        true
    }

    /// Add one conflict Sheet per file with text hazards (§3.6.2).
    fn add_conflict_sheets(
        &mut self,
        hazards: &[Hazard],
        ctx: &PlanCtx<'_>,
    ) -> Result<(), TimelineError> {
        let mut by_file: BTreeMap<FileId, Vec<Hazard>> = BTreeMap::new();
        for hazard in hazards {
            let file = match hazard {
                Hazard::OrphanedEdit { file, .. }
                | Hazard::ResurrectionCollision { file, .. }
                | Hazard::ConcurrentOverlap { file, .. } => *file,
                Hazard::PathCollision { .. } | Hazard::PathDependency { .. } => continue,
            };
            by_file.entry(file).or_default().push(hazard.clone());
        }
        let mut sheets = Vec::new();
        for (file, file_hazards) in by_file {
            let target = self
                .draft
                .files
                .get(&file)
                .map(|draft| draft.new.clone())
                .unwrap_or_default();
            let tree = self.tree(file, &target)?;
            let lines = TreeLines::new(&tree, &target);
            let n_bytes = lines.project(&target, 0, lines.total);
            let ops = conflict_ops(&n_bytes, &lines, &target, &file_hazards);
            drop(lines);
            drop(tree);
            if ops.is_empty() {
                continue;
            }
            let id = self.next_free;
            self.next_free += 1;
            sheets.push(Sheet {
                id,
                file_id: file,
                parents: target,
                actor: SHEAF_ACTOR,
                op_group: None,
                flags: SheetFlags::CONFLICT,
                stale_base: None,
                timestamp_ns: ctx.timestamp_ns,
                payload: SheetPayload::TextOps(ops),
            });
        }
        for sheet in sheets {
            let file = sheet.file_id;
            let entry = self
                .draft
                .files
                .get_mut(&file)
                .expect("a text hazard names a drafted file");
            entry.new.insert(sheet.id);
            entry.new_sheets.push(sheet);
            self.draft.known_images.remove(&file);
        }
        Ok(())
    }

    fn finish(
        mut self,
        ctx: &PlanCtx<'_>,
        cascade: Option<CascadeClosure>,
    ) -> Result<Planned, PlanError> {
        self.before = ctx.next_lsn;

        let mut cascade = cascade;
        if self.draft.policy_applied {
            let (writes, dirs) = self.materialize()?;
            return Ok(self.assemble(ctx, cascade, writes, dirs));
        }
        match ctx.policy {
            ConflictPolicy::Cascade => {
                let (closure, remaining) = self.cascade(ctx)?;
                let too_big = closure.len() > ctx.cascade_limit && !ctx.force;
                if !remaining.is_empty() || too_big {
                    return Err(PlanError::Refused(Box::new(Refusal {
                        policy: ConflictPolicy::Cascade,
                        hazards: remaining,
                        cascade: Some(closure),
                    })));
                }
                cascade = (!closure.is_empty()).then_some(closure);
            }
            ConflictPolicy::Strict => {
                let hazards = self.hazards(ctx)?;
                if !hazards.is_empty() {
                    return Err(PlanError::Refused(Box::new(Refusal {
                        policy: ConflictPolicy::Strict,
                        hazards,
                        cascade: None,
                    })));
                }
            }
            ConflictPolicy::ConflictMarkers => {
                let hazards = self.hazards(ctx)?;
                let mut non_marker = false;
                for hazard in &hazards {
                    match hazard {
                        Hazard::PathCollision { .. } | Hazard::PathDependency { .. } => {
                            non_marker = true;
                            break;
                        }
                        Hazard::OrphanedEdit { file, .. }
                        | Hazard::ResurrectionCollision { file, .. }
                        | Hazard::ConcurrentOverlap { file, .. } => {
                            let old = self
                                .draft
                                .files
                                .get(file)
                                .map(|d| d.old.clone())
                                .unwrap_or_default();
                            let target = self
                                .draft
                                .files
                                .get(file)
                                .map(|d| d.new.clone())
                                .unwrap_or_default();
                            if self.kind(*file, &old)? != Some(ContentKind::Text)
                                || self.kind(*file, &target)? != Some(ContentKind::Text)
                            {
                                non_marker = true;
                                break;
                            }
                        }
                    }
                }
                if non_marker {
                    // Path and non-text hazards fall back to Strict (§3.6.2).
                    return Err(PlanError::Refused(Box::new(Refusal {
                        policy: ConflictPolicy::ConflictMarkers,
                        hazards,
                        cascade: None,
                    })));
                }
                if !hazards.is_empty() {
                    self.add_conflict_sheets(&hazards, ctx)?;
                }
            }
        }

        let (writes, dirs) = self.materialize()?;
        Ok(self.assemble(ctx, cascade, writes, dirs))
    }

    fn assemble(
        &self,
        ctx: &PlanCtx<'_>,
        cascade: Option<CascadeClosure>,
        writes: Vec<MaterializeStep>,
        dirs: Vec<DirStep>,
    ) -> Planned {
        let mut files = Vec::new();
        for (&file, draft) in &self.draft.files {
            let off = draft.old.difference(&draft.new);
            let on = draft.new.difference(&draft.old);
            if off.is_empty() && on.is_empty() {
                continue;
            }
            files.push(FilePlan {
                file,
                off: off.iter().collect(),
                on: on.iter().collect(),
            });
        }
        let dir = DirPlan {
            off: self
                .draft
                .dir_old
                .difference(&self.draft.dir_new)
                .iter()
                .collect(),
            on: self
                .draft
                .dir_new
                .difference(&self.draft.dir_old)
                .iter()
                .collect(),
        };
        let mut sheets: Vec<Sheet> = self
            .draft
            .files
            .values()
            .flat_map(|draft| draft.new_sheets.iter().cloned())
            .collect();
        sheets.sort_by_key(|sheet| sheet.id);
        let mut dirops = self.draft.new_dirops.clone();
        dirops.sort_by_key(|op| op.id);
        let mut blobs: Vec<(BlobHash, Vec<u8>)> = self
            .staged
            .0
            .iter()
            .map(|(hash, bytes)| (*hash, bytes.clone()))
            .collect();
        blobs.sort_by_key(|(hash, _)| *hash);
        Planned {
            plan: TxnPlan {
                id: ctx.next_lsn,
                kind: self.draft.kind,
                view: self.view,
                files,
                dir,
                writes,
                dirs,
            },
            sheets,
            dirops,
            blobs,
            cascade,
            session: self.draft.session.clone(),
            compact: None,
            regenesis: None,
        }
    }

    /// Worktree writes, derived from the transaction-wide initial and final
    /// images keyed by normalized path (§3.9 step 1): every path gets one
    /// logical step `initial → final`, so a swap of two tracked paths is two
    /// in-place replacements, not removals followed by writes into "freed"
    /// paths. Steps follow filesystem dependencies: creations and
    /// replacements shallowest first, removals deepest first. Tracked empty
    /// directories are `DirStep`s, executed after the file writes:
    /// creations shallowest first, removals deepest first.
    fn materialize(&mut self) -> Result<(Vec<MaterializeStep>, Vec<DirStep>), TimelineError> {
        let targets: BTreeMap<FileId, Mask> = self
            .draft
            .files
            .iter()
            .map(|(&file, draft)| (file, draft.new.clone()))
            .collect();
        let old_state = self
            .tl
            .dir_log
            .path_state(&self.tl.view_state(self.view)?.dir)?;
        let new_state = self.dir_log.path_state(&self.draft.dir_new)?;
        let old_masks = &self.tl.view_state(self.view)?.masks;
        // Only files whose mask changed or whose DirOps toggled can change
        // path ownership or projection. Everything else is left untouched:
        // a single-file save must not resolve the whole repository.
        let mut touched: BTreeSet<FileId> = targets.keys().copied().collect();
        let op_file = |id: DirOpId| self.dir_log.get(id).map(|op| op.file_id);
        for id in self.draft.dir_new.difference(&self.draft.dir_old).iter() {
            if let Some(file) = op_file(id) {
                touched.insert(file);
            }
        }
        for id in self.draft.dir_old.difference(&self.draft.dir_new).iter() {
            if let Some(file) = op_file(id) {
                touched.insert(file);
            }
        }

        let mut old_owner: BTreeMap<RelPath, FileId> = BTreeMap::new();
        let mut new_owner: BTreeMap<RelPath, FileId> = BTreeMap::new();
        let mut dir_creations: Vec<DirStep> = Vec::new();
        let mut dir_removals: Vec<DirStep> = Vec::new();

        for &file in &touched {
            // Tracked empty directories: a Dir entry that appears,
            // disappears, or moves produces one DirStep (never a file
            // write).
            let old_dir = old_state
                .get(file)
                .filter(|entry| entry.entry == EntryKind::Dir)
                .map(|entry| entry.path.clone());
            let new_dir = new_state
                .get(file)
                .filter(|entry| entry.entry == EntryKind::Dir)
                .map(|entry| entry.path.clone());
            match (&old_dir, &new_dir) {
                (Some(old), Some(new)) if old == new => {}
                _ => {
                    if let Some(old) = old_dir {
                        dir_removals.push(DirStep {
                            path: old,
                            create: false,
                            mode: DEFAULT_DIR_MODE,
                        });
                    }
                    if let Some(new) = new_dir {
                        dir_creations.push(DirStep {
                            path: new,
                            create: true,
                            mode: DEFAULT_DIR_MODE,
                        });
                    }
                }
            }
            let old_path = old_state
                .get(file)
                .filter(|entry| entry.entry == EntryKind::File)
                .map(|entry| entry.path.clone());
            let new_path = new_state
                .get(file)
                .filter(|entry| entry.entry == EntryKind::File)
                .map(|entry| entry.path.clone());
            if let Some(path) = &new_path {
                let new_mask = targets
                    .get(&file)
                    .cloned()
                    .unwrap_or_else(|| old_masks.get(&file).cloned().unwrap_or_default());
                if new_mask.is_empty() {
                    let already =
                        old_path.as_ref() == Some(path) && old_masks.get(&file).is_some_and(Mask::is_empty);
                    if !already {
                        return Err(TimelineError::EmptyMaskLive {
                            view: self.view,
                            file,
                            path: path.clone(),
                        });
                    }
                }
            }
            if let Some(path) = old_path {
                old_owner.insert(path, file);
            }
            if let Some(path) = new_path {
                new_owner.insert(path, file);
            }
        }

        let mut paths: Vec<RelPath> =
            old_owner.keys().chain(new_owner.keys()).cloned().collect();
        paths.sort();
        paths.dedup();
        let mut steps: Vec<MaterializeStep> = Vec::new();
        let mut step_paths: BTreeSet<RelPath> = BTreeSet::new();
        for path in paths {
            // A capture describes bytes the tool already wrote, so the
            // observed state is the path's initial image; otherwise the
            // initial state is the old projection of the path's owner.
            let initial = match self.draft.observed.get(&path) {
                Some(observed) => observed.clone(),
                None => match old_owner.get(&path) {
                    Some(file) => {
                        let mask = old_masks.get(file).cloned().unwrap_or_default();
                        self.image(*file, &mask)?
                    }
                    None => None,
                },
            };
            let final_image = match new_owner.get(&path) {
                Some(file) => {
                    let mask = targets
                        .get(file)
                        .cloned()
                        .unwrap_or_else(|| old_masks.get(file).cloned().unwrap_or_default());
                    self.image(*file, &mask)?
                }
                None => None,
            };
            if same_image(initial.as_ref(), final_image.as_ref()) {
                continue;
            }
            if let Some(file) = new_owner.get(&path) {
                let mask = targets
                    .get(file)
                    .cloned()
                    .unwrap_or_else(|| old_masks.get(file).cloned().unwrap_or_default());
                self.stage_image(*file, &mask)?;
            }
            push_step(
                MaterializeStep {
                    path,
                    expect: initial,
                    write: final_image,
                },
                &mut steps,
                &mut step_paths,
            )?;
        }

        steps.sort_by(|a, b| {
            let (a_removal, b_removal) = (a.write.is_none(), b.write.is_none());
            a_removal.cmp(&b_removal).then_with(|| {
                if a_removal {
                    // Removals deepest first (§3.9).
                    component_cmp(&b.path, &a.path)
                } else {
                    // Creations and replacements: parents before children.
                    component_cmp(&a.path, &b.path)
                }
            })
        });
        // Creations shallowest first, then removals deepest first (§3.9).
        dir_creations.sort_by(|a, b| component_cmp(&a.path, &b.path));
        dir_removals.sort_by(|a, b| component_cmp(&b.path, &a.path));
        dir_creations.extend(dir_removals);
        Ok((steps, dir_creations))
    }
}

fn push_step(
    step: MaterializeStep,
    list: &mut Vec<MaterializeStep>,
    paths: &mut BTreeSet<RelPath>,
) -> Result<(), TimelineError> {
    if !paths.insert(step.path.clone()) {
        return Err(TimelineError::ConflictingWrites(step.path));
    }
    list.push(step);
    Ok(())
}

/// Component-wise path order: every ancestor sorts before its descendants.
fn component_cmp(a: &RelPath, b: &RelPath) -> std::cmp::Ordering {
    a.as_str().split('/').cmp(b.as_str().split('/'))
}

fn tl_next_free(draft: &Draft) -> Lsn {
    let mut next = 1;
    for file in draft.files.values() {
        for sheet in &file.new_sheets {
            next = next.max(sheet.id + 1);
        }
    }
    for op in &draft.new_dirops {
        next = next.max(op.id + 1);
    }
    next
}

// ---------------------------------------------------------------------------
// Conflict markers (§3.6.2, §10.1 #15)
// ---------------------------------------------------------------------------

/// diff3-style marker block (the exact literals are part of the status UX).
const MARKER_OURS: &[u8] = b"<<<<<<< ours\n";
const MARKER_SEP: &[u8] = b"=======\n";
const MARKER_THEIRS: &[u8] = b">>>>>>> theirs\n";

/// Build the conflict Sheet's ops for `n_bytes = project(N)` (§3.6.2).
///
/// Each hazard's line region is wrapped in a diff3-style block. The region
/// under `N` stays in place as "ours"; "theirs" is the projection of the
/// **same tree-order interval** under the hazard's other mask (the undone
/// Sheets back ON, or the interleaved side of a `ConcurrentOverlap` removed),
/// so a toggle that adds or removes lines above or inside the region selects
/// the corresponding text rather than whatever sits at the same line numbers.
/// The three marker literals and the "theirs" text are separate insert runs:
/// [`Timeline::open_conflicts`] classifies a run by its full bytes, so
/// keeping the "theirs" text hides every marker byte and closes the conflict.
fn conflict_ops(
    n_bytes: &[u8],
    lines_n: &TreeLines<'_>,
    n_mask: &Mask,
    hazards: &[Hazard],
) -> Vec<crate::sheet::PosOp> {
    let mut sorted: Vec<&Hazard> = hazards.iter().collect();
    sorted.sort_by_key(|hazard| match hazard {
        Hazard::OrphanedEdit { lines, .. }
        | Hazard::ResurrectionCollision { lines, .. }
        | Hazard::ConcurrentOverlap { lines, .. } => (*lines, 0u8),
        Hazard::PathCollision { .. } | Hazard::PathDependency { .. } => {
            (LineRange { start: 0, end: 0 }, 1u8)
        }
    });
    let mut regions: Vec<(u32, u32, Vec<&Hazard>)> = Vec::new();
    for hazard in sorted {
        let lines = match hazard {
            Hazard::OrphanedEdit { lines, .. }
            | Hazard::ResurrectionCollision { lines, .. }
            | Hazard::ConcurrentOverlap { lines, .. } => *lines,
            Hazard::PathCollision { .. } | Hazard::PathDependency { .. } => continue,
        };
        if lines.start > lines.end {
            continue;
        }
        match regions.last_mut() {
            Some((_, last_end, hazards)) if lines.start <= *last_end => {
                *last_end = (*last_end).max(lines.end);
                hazards.push(hazard);
            }
            _ => regions.push((lines.start, lines.end, vec![hazard])),
        }
    }
    let mut ops = Vec::new();
    let mut shift: isize = 0;
    for (start_line, end_line, hazards) in regions {
        // The hazard's lines map to a contiguous tree-order interval that
        // includes hidden bytes on those lines; project it under each mask.
        let start_tree = lines_n.first_at_line(start_line);
        let end_tree = lines_n.end_of_line(end_line);
        if start_tree >= end_tree {
            continue;
        }
        let start = lines_n.visible_prefix(n_mask, start_tree);
        let end = lines_n.visible_prefix(n_mask, end_tree);
        if start >= end || end > n_bytes.len() {
            continue;
        }
        let region = &n_bytes[start..end];

        // "Theirs": the projection with the undone Sheets back ON, or with
        // the interleaved side of a ConcurrentOverlap removed.
        let mut undone = Mask::new();
        let mut concurrent = Mask::new();
        for hazard in &hazards {
            match hazard {
                Hazard::OrphanedEdit { undone: sheet, .. }
                | Hazard::ResurrectionCollision { undone: sheet, .. } => {
                    undone.insert(*sheet);
                }
                Hazard::ConcurrentOverlap { a, b, .. } => {
                    concurrent.insert(if a < b { *b } else { *a });
                }
                _ => {}
            }
        }
        let other_mask = if undone.is_empty() {
            n_mask.difference(&concurrent)
        } else {
            n_mask.union(&undone)
        };
        let theirs = lines_n.project(&other_mask, start_tree, end_tree);

        let position = (start as isize + shift) as usize;
        ops.push(crate::sheet::PosOp::Insert {
            byte_pos: position,
            bytes: MARKER_OURS.to_vec(),
        });
        shift += MARKER_OURS.len() as isize;
        let mut position = (end as isize + shift) as usize;
        if region.last() != Some(&b'\n') {
            ops.push(crate::sheet::PosOp::Insert {
                byte_pos: position,
                bytes: b"\n".to_vec(),
            });
            shift += 1;
            position += 1;
        }
        ops.push(crate::sheet::PosOp::Insert {
            byte_pos: position,
            bytes: MARKER_SEP.to_vec(),
        });
        shift += MARKER_SEP.len() as isize;
        position += MARKER_SEP.len();
        if !theirs.is_empty() {
            ops.push(crate::sheet::PosOp::Insert {
                byte_pos: position,
                bytes: theirs.clone(),
            });
            shift += theirs.len() as isize;
            position += theirs.len();
            if theirs.last() != Some(&b'\n') {
                ops.push(crate::sheet::PosOp::Insert {
                    byte_pos: position,
                    bytes: b"\n".to_vec(),
                });
                shift += 1;
                position += 1;
            }
        }
        ops.push(crate::sheet::PosOp::Insert {
            byte_pos: position,
            bytes: MARKER_THEIRS.to_vec(),
        });
        shift += MARKER_THEIRS.len() as isize;
    }
    ops
}

/// The full tree in document order with its `N`-projection line structure.
///
/// A byte's line is `1 + the number of newlines visible under N before it in
/// tree order` (§3.6.1); hidden bytes keep the current line. Lines are
/// non-decreasing in tree order, so the bytes of a hazard's line range form a
/// contiguous tree-order interval, and the same interval can be projected
/// under any mask.
struct TreeLines<'a> {
    spans: Vec<Span<'a>>,
    starts: Vec<usize>,
    lines: Vec<u32>,
    newlines: Vec<u32>,
    visible: Vec<bool>,
    total: usize,
}

impl<'a> TreeLines<'a> {
    fn new(tree: &'a FugueTree, mask: &Mask) -> Self {
        let spans: Vec<Span<'a>> = tree.spans().collect();
        let mut starts = Vec::with_capacity(spans.len());
        let mut lines = Vec::with_capacity(spans.len());
        let mut newlines = Vec::with_capacity(spans.len());
        let mut visible = Vec::with_capacity(spans.len());
        let mut offset = 0usize;
        let mut line = 1u32;
        for span in &spans {
            starts.push(offset);
            lines.push(line);
            let shown = span.visible(mask);
            visible.push(shown);
            let count = if shown {
                span.bytes.iter().filter(|byte| **byte == b'\n').count() as u32
            } else {
                0
            };
            newlines.push(count);
            offset += span.len();
            line += count;
        }
        TreeLines {
            spans,
            starts,
            lines,
            newlines,
            visible,
            total: offset,
        }
    }

    /// Tree offset of the first byte on `target` or a later line.
    fn first_at_line(&self, target: u32) -> usize {
        for index in 0..self.spans.len() {
            if self.lines[index] >= target {
                return self.starts[index];
            }
            if self.lines[index] + self.newlines[index] < target {
                continue;
            }
            let mut line = self.lines[index];
            for (byte_index, byte) in self.spans[index].bytes.iter().enumerate() {
                if line >= target {
                    return self.starts[index] + byte_index;
                }
                if self.visible[index] && *byte == b'\n' {
                    line += 1;
                }
            }
        }
        self.total
    }

    /// Tree offset just past the last byte on `line` or an earlier line.
    fn end_of_line(&self, line: u32) -> usize {
        for index in 0..self.spans.len() {
            if self.lines[index] > line {
                return self.starts[index];
            }
            if self.lines[index] + self.newlines[index] <= line {
                continue;
            }
            let mut current = self.lines[index];
            for (byte_index, byte) in self.spans[index].bytes.iter().enumerate() {
                if current > line {
                    return self.starts[index] + byte_index;
                }
                if self.visible[index] && *byte == b'\n' {
                    current += 1;
                }
            }
        }
        self.total
    }

    /// Number of bytes visible under `mask` before tree offset `offset`.
    fn visible_prefix(&self, mask: &Mask, offset: usize) -> usize {
        let mut count = 0usize;
        for (index, span) in self.spans.iter().enumerate() {
            let start = self.starts[index];
            if start >= offset {
                break;
            }
            let end = start + span.len();
            if span.visible(mask) {
                count += offset.min(end) - start;
            }
        }
        count
    }

    /// Project the tree-order interval `[start, end)` under `mask`.
    fn project(&self, mask: &Mask, start: usize, end: usize) -> Vec<u8> {
        let mut out = Vec::new();
        for (index, span) in self.spans.iter().enumerate() {
            let span_start = self.starts[index];
            let span_end = span_start + span.len();
            let from = span_start.max(start);
            let to = span_end.min(end);
            if from < to && span.visible(mask) {
                out.extend_from_slice(&span.bytes[from - span_start..to - span_start]);
            }
        }
        out
    }
}

/// Bytes and visible line range of one conflict-origin run.
#[derive(Default)]
struct RunAcc {
    bytes: Vec<u8>,
    /// Union of the line ranges of the run's visible fragments.
    visible: Option<(u32, u32)>,
}

// ---------------------------------------------------------------------------
// Drift composition and small helpers
// ---------------------------------------------------------------------------

fn merge_annotation_info(slot: &mut AnnotationInfo, ann: &AnnotationRecord) {
    if let Some(ext_ref) = &ann.external_ref {
        slot.external_ref = Some(ext_ref.clone());
    }
    for (k, v) in &ann.metadata {
        slot.metadata.insert(k.clone(), v.clone());
    }
}

fn mask_of(ids: impl IntoIterator<Item = SheetId>) -> Mask {
    ids.into_iter().collect()
}

/// Structural equality for materialize decisions. Symlink modes are not
/// settable and are ignored, matching [`crate::txn`]'s `matches`.
fn same_image(a: Option<&FileImage>, b: Option<&FileImage>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            a.kind == b.kind
                && a.blob == b.blob
                && (a.kind == ContentKind::Symlink || a.mode == b.mode)
        }
        _ => false,
    }
}

fn observed_matches(observed: Option<&ObservedFile>, expect: Option<&FileImage>) -> bool {
    match (observed, expect) {
        (None, None) => true,
        (Some(observed), Some(expect)) => {
            let symlink = expect.kind == ContentKind::Symlink;
            symlink == observed.is_symlink && hash_bytes(&observed.bytes) == expect.blob
        }
        _ => false,
    }
}

/// Compose the drift records captured against `work` with the requested plan
/// into one transaction whose file plans are the net delta from `original`.
fn compose_planned(
    original: &Timeline,
    work: &Timeline,
    inner: Planned,
    drift_sheets: Vec<Sheet>,
    drift_dirops: Vec<DirOp>,
    drift_blobs: Vec<(BlobHash, Vec<u8>)>,
    txn: Lsn,
) -> Planned {
    let view = inner.plan.view;
    let mut final_masks: BTreeMap<FileId, Mask> = work
        .views
        .get(&view)
        .map(|state| state.masks.clone())
        .unwrap_or_default();
    for file_plan in &inner.plan.files {
        let mask = final_masks.entry(file_plan.file).or_default();
        for id in &file_plan.off {
            mask.remove(*id);
        }
        for id in &file_plan.on {
            mask.insert(*id);
        }
    }
    let mut final_dir = work
        .views
        .get(&view)
        .map(|state| state.dir.clone())
        .unwrap_or_default();
    for id in &inner.plan.dir.off {
        final_dir.remove(*id);
    }
    for id in &inner.plan.dir.on {
        final_dir.insert(*id);
    }
    let old_masks = original
        .views
        .get(&view)
        .map(|state| state.masks.clone())
        .unwrap_or_default();
    let old_dir = original
        .views
        .get(&view)
        .map(|state| state.dir.clone())
        .unwrap_or_default();

    let mut files = Vec::new();
    let mut touched: BTreeSet<FileId> = final_masks.keys().copied().collect();
    touched.extend(old_masks.keys().copied());
    for file in touched {
        let old = old_masks.get(&file).cloned().unwrap_or_default();
        let new = final_masks.get(&file).cloned().unwrap_or_default();
        let off = old.difference(&new);
        let on = new.difference(&old);
        if off.is_empty() && on.is_empty() {
            continue;
        }
        files.push(FilePlan {
            file,
            off: off.iter().collect(),
            on: on.iter().collect(),
        });
    }
    let mut sheets: Vec<Sheet> = drift_sheets;
    sheets.extend(inner.sheets.iter().cloned());
    sheets.sort_by_key(|sheet| sheet.id);
    let mut dirops: Vec<DirOp> = drift_dirops;
    dirops.extend(inner.dirops.iter().cloned());
    dirops.sort_by_key(|op| op.id);
    let mut blobs = drift_blobs;
    blobs.extend(inner.blobs.iter().cloned());
    blobs.sort_by_key(|(hash, _)| *hash);
    blobs.dedup_by_key(|(hash, _)| *hash);

    Planned {
        plan: TxnPlan {
            id: txn,
            kind: inner.plan.kind,
            view,
            files,
            dir: DirPlan {
                off: old_dir.difference(&final_dir).iter().collect(),
                on: final_dir.difference(&old_dir).iter().collect(),
            },
            writes: inner.plan.writes,
            dirs: inner.plan.dirs,
        },
        sheets,
        dirops,
        blobs,
        cascade: inner.cascade,
        session: inner.session,
        compact: inner.compact,
        regenesis: inner.regenesis,
    }
}

/// `[a, b]` scopes overlap when either is `All` or they name the same
/// actor/session. [`Sheet`] carries no session, so a session-scoped Chapter
/// filters through the session→actor registry (§4.6); an unregistered
/// session matches no Sheets.
fn scopes_overlap(a: &ActorScope, b: &ActorScope, actors: &ActorRegistry) -> bool {
    match (a, b) {
        (ActorScope::All, _) | (_, ActorScope::All) => true,
        (ActorScope::Actor(a), ActorScope::Actor(b)) => {
            if a == b {
                return true;
            }
            match (actors.name(*a), actors.name(*b)) {
                (Some(na), Some(nb)) => {
                    crate::chapter::actor_matches_hierarchy(na, nb)
                        || crate::chapter::actor_matches_hierarchy(nb, na)
                }
                _ => false,
            }
        }
        (ActorScope::Session(a), ActorScope::Session(b)) => a == b,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mask_log_exact_state_confirms_by_equality() {
        let mut log = MaskLog::default();
        let mut mask_a: Mask = [1, 2].into_iter().collect();
        log.record(10, &mask_a);
        assert!(log.is_historical(&mask_a, 11));
        assert!(!log.is_historical(&mask_a, 10));
        // Same fingerprint set is equal; a different set with a colliding
        // fingerprint is impossible, so equality is the only confirmation.
        let mut mask_b: Mask = Mask::new();
        mask_b.insert(2);
        mask_b.insert(1);
        assert_eq!(mask_a.fingerprint(), mask_b.fingerprint());
        assert_eq!(mask_a, mask_b);
        mask_b.insert(3);
        assert!(!log.is_historical(&mask_b, 11));
        assert_eq!(log.at(10), Some(&mask_a));
        assert!(log.at(9).is_none());
        // Empty mask is historical when the last live mask before is empty.
        assert!(log.is_historical(&Mask::new(), 10));
        assert!(!log.is_historical(&Mask::new(), 11));
        mask_a.remove(3);
        log.record(12, &Mask::new());
        assert!(log.is_historical(&Mask::new(), 13));
    }

    /// §3.8.4: an expired entry is removed from the exact-state index and
    /// never silently aliased: `at`/`before`/`is_historical` skip it and it
    /// no longer counts as a live entry, while `governing` still names it so
    /// the caller can refuse with `ExpiredReference`.
    #[test]
    fn mask_log_expiry_leaves_the_exact_state_index() {
        let mut log = MaskLog::default();
        let partial: Mask = [1, 2].into_iter().collect();
        log.record(10, &partial);
        let full: Mask = [1, 2, 3].into_iter().collect();
        log.record(12, &full);
        assert!(log.is_historical(&partial, 13));
        // Expire the partial entry at the rewrite's generation.
        log.entries[0].expired = Some(7);
        log.reindex();
        assert!(!log.is_historical(&partial, 13));
        assert!(log.is_historical(&full, 13));
        assert_eq!(log.at(11), None);
        assert_eq!(log.at(12), Some(&full));
        assert_eq!(log.before(13), Some(&full));
        assert_eq!(log.governing(11).and_then(|entry| entry.expired), Some(7));
        assert_eq!(
            log.entries
                .iter()
                .filter(|entry| entry.expired.is_none())
                .count(),
            1
        );
    }

    #[test]
    fn actor_registry_starts_with_sheaf() {
        let mut registry = ActorRegistry::new();
        assert_eq!(registry.intern("sheaf"), SHEAF_ACTOR);
        assert_eq!(registry.name(SHEAF_ACTOR), Some("sheaf"));
        let human = registry.intern("human/vscode");
        assert_eq!(human, 1);
        assert_eq!(registry.intern("human/vscode"), human);
        assert_eq!(registry.name(human), Some("human/vscode"));
        assert_eq!(registry.name(99), None);
    }

    #[test]
    fn conflict_ops_merge_and_skip_degenerate_regions() {
        let mut blobs = MemBlobs::default();
        let blob = blobs.put(b"abc");
        let sheet = Sheet {
            id: 1,
            file_id: 7,
            parents: Mask::new(),
            actor: 1,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload: SheetPayload::Whole {
                blob,
                size: 3,
                kind: ContentKind::Text,
            },
        };
        let mut dag = FileDag::new(7);
        dag.insert(sheet).expect("the first sheet is valid");
        let mask: Mask = [1].into_iter().collect();
        let tree = FugueTree::build(&dag, &mask, &blobs).expect("the replay set is closed");
        let lines = TreeLines::new(&tree, &mask);
        let hazard = |range: LineRange, undone: SheetId| Hazard::OrphanedEdit {
            file: 7,
            sheet: 1,
            undone,
            kind: crate::hazard::OrphanKind::Interior,
            lines: range,
        };

        // A region without a trailing newline gets one on both sides.
        let ops = conflict_ops(
            b"abc",
            &lines,
            &mask,
            &[hazard(LineRange { start: 1, end: 1 }, 2)],
        );
        assert_eq!(
            apply_ops(b"abc", &ops).expect("the ops are valid"),
            b"<<<<<<< ours\nabc\n=======\nabc\n>>>>>>> theirs\n"
        );

        // Overlapping line ranges merge into one block; path hazards, invalid
        // ranges, and ranges beyond EOF are skipped.
        let ops = conflict_ops(
            b"abc",
            &lines,
            &mask,
            &[
                Hazard::PathDependency {
                    file: 7,
                    dirop: 4,
                    kind: crate::hazard::PathDependencyKind::MultipleHeads,
                },
                hazard(LineRange { start: 2, end: 1 }, 2),
                hazard(LineRange { start: 1, end: 1 }, 2),
                hazard(LineRange { start: 1, end: 1 }, 3),
                hazard(LineRange { start: 5, end: 6 }, 2),
            ],
        );
        let block = apply_ops(b"abc", &ops).expect("the ops are valid");
        assert_eq!(
            block
                .windows(MARKER_OURS.len())
                .filter(|w| *w == MARKER_OURS)
                .count(),
            1
        );

        // A region with no bytes visible under `N` is skipped.
        let hidden = TreeLines::new(&tree, &Mask::new());
        let ops = conflict_ops(
            b"",
            &hidden,
            &Mask::new(),
            &[hazard(LineRange { start: 1, end: 1 }, 2)],
        );
        assert!(ops.is_empty());
    }

    #[test]
    fn tree_lines_map_lines_to_tree_intervals() {
        let mut blobs = MemBlobs::default();
        let blob = blobs.put(b"a\nbb\nccc");
        let sheet = Sheet {
            id: 1,
            file_id: 7,
            parents: Mask::new(),
            actor: 1,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload: SheetPayload::Whole {
                blob,
                size: 9,
                kind: ContentKind::Text,
            },
        };
        let mut dag = FileDag::new(7);
        dag.insert(sheet).expect("the first sheet is valid");
        let mask: Mask = [1].into_iter().collect();
        let tree = FugueTree::build(&dag, &mask, &blobs).expect("the replay set is closed");
        let lines = TreeLines::new(&tree, &mask);
        assert_eq!(lines.total, 8);
        assert_eq!(lines.first_at_line(1), 0);
        assert_eq!(lines.first_at_line(2), 2);
        assert_eq!(lines.first_at_line(3), 5);
        assert_eq!(lines.first_at_line(4), 8);
        assert_eq!(lines.end_of_line(1), 2);
        assert_eq!(lines.end_of_line(2), 5);
        assert_eq!(lines.end_of_line(3), 8);
        assert_eq!(lines.visible_prefix(&mask, 5), 5);
        assert_eq!(lines.visible_prefix(&mask, 8), 8);
        assert_eq!(lines.project(&mask, 2, 5), b"bb\n");
        // Hidden newlines do not advance the line: every byte is on line 1.
        let hidden = Mask::new();
        let lines = TreeLines::new(&tree, &hidden);
        assert_eq!(lines.first_at_line(1), 0);
        assert_eq!(lines.first_at_line(2), 8);
        assert_eq!(lines.end_of_line(1), 8);
        assert_eq!(lines.project(&hidden, 0, 8), Vec::<u8>::new());
    }

    /// §3.8.4: history validation is per-byte. A rewrite whose visible
    /// bytes are equal but whose identities trade places within one origin
    /// is refused/expired — a SheetId-alias-shaped correspondence would
    /// have passed it.
    #[test]
    fn classify_rewritten_refuses_traded_identities_within_one_origin() {
        let blobs = MemBlobs::default();
        let sheet = |id: SheetId, ops: Vec<PosOp>| Sheet {
            id,
            file_id: 1,
            parents: Mask::new(),
            actor: 0,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload: SheetPayload::TextOps(ops),
        };
        let insert = |pos: usize, bytes: &str| PosOp::Insert {
            byte_pos: pos,
            bytes: bytes.as_bytes().to_vec(),
        };
        let delete = |pos: usize, len: usize| PosOp::Delete {
            byte_pos: pos,
            byte_len: len,
        };
        // Old: one sheet inserts "aa" — identities (1,0,0), (1,0,1).
        let mut old_dag = FileDag::new(1);
        old_dag.insert(sheet(1, vec![insert(0, "aa")])).unwrap();
        let all: Mask = old_dag.ids().collect();
        let old_tree = FugueTree::build(&old_dag, &all, &blobs).unwrap();
        // New: the same "aa", but the visible identities trade places within
        // the origin: (9,2,0) sits before (9,0,1).
        let mut new_dag = FileDag::new(1);
        new_dag
            .insert(sheet(9, vec![insert(0, "aa"), delete(0, 1), insert(0, "a")]))
            .unwrap();
        let new_all: Mask = new_dag.ids().collect();
        let new_tree = FugueTree::build(&new_dag, &new_all, &blobs).unwrap();

        let mask: Mask = [1].into_iter().collect();
        let covered: Mask = [1].into_iter().collect();
        let aliased: Mask = [9].into_iter().collect();

        // A SheetId-alias-shaped map (old keys keep their op/offset) cannot
        // see the trade: refuse.
        let alias_shaped = BTreeMap::from([
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 0 },
                NodeKey { origin_sheet: 9, op_index: 0, byte_offset: 0 },
            ),
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 1 },
                NodeKey { origin_sheet: 9, op_index: 0, byte_offset: 1 },
            ),
        ]);
        assert!(matches!(
            classify_rewritten(
                &old_dag,
                &old_tree,
                &mask,
                &covered,
                9,
                &alias_shaped,
                &new_tree,
                &new_dag,
                &blobs,
            ),
            Rewrite::Invalid
        ));

        // The true per-byte correspondence validates.
        let true_map = BTreeMap::from([
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 0 },
                NodeKey { origin_sheet: 9, op_index: 2, byte_offset: 0 },
            ),
            (
                NodeKey { origin_sheet: 1, op_index: 0, byte_offset: 1 },
                NodeKey { origin_sheet: 9, op_index: 0, byte_offset: 1 },
            ),
        ]);
        assert_eq!(
            classify_rewritten(
                &old_dag,
                &old_tree,
                &mask,
                &covered,
                9,
                &true_map,
                &new_tree,
                &new_dag,
                &blobs,
            ),
            Rewrite::Apply(aliased)
        );
    }

    #[test]
    fn lazy_whole_files_build_no_tree_and_evict_cold_trees_rehydrates_on_demand() {
        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let actor = tl.intern_actor("test");

        // Capture 6 Whole-only text files: none should hydrate a FugueTree.
        let mut next_lsn = 1u64;
        for i in 0..6u32 {
            let path = RelPath::new(format!("f{i}.txt")).unwrap();
            let bytes = format!("hello file {i}\n").into_bytes();
            let ctx = PlanCtx::new(next_lsn).with_blobs(&blobs);
            let planned = tl
                .plan_capture(0, &path, &bytes, false, 0o644, actor, None, None, &ctx)
                .unwrap();
            for (h, b) in &planned.blobs {
                blobs.0.insert(*h, b.clone());
            }
            tl.commit_planned(planned, &blobs).unwrap();
            next_lsn = tl.last_lsn() + 1;
        }
        assert_eq!(tl.resident_tree_count(), 0);

        // Projecting Whole-only files uses the zero-tree fast path.
        for file in tl.file_ids().collect::<Vec<_>>() {
            let resolved = tl.project(0, file, &blobs).unwrap().unwrap();
            assert!(resolved.bytes.starts_with(b"hello file "));
        }
        assert_eq!(tl.resident_tree_count(), 0);

        // Editing 4 of them with TextOps hydrates their trees.
        for i in 0..4u32 {
            let path = RelPath::new(format!("f{i}.txt")).unwrap();
            let bytes = format!("hello file {i}\nsecond line\n").into_bytes();
            let ctx = PlanCtx::new(next_lsn).with_blobs(&blobs);
            let planned = tl
                .plan_capture(0, &path, &bytes, false, 0o644, actor, None, None, &ctx)
                .unwrap();
            for (h, b) in &planned.blobs {
                blobs.0.insert(*h, b.clone());
            }
            tl.commit_planned(planned, &blobs).unwrap();
            next_lsn = tl.last_lsn() + 1;
        }
        assert_eq!(tl.resident_tree_count(), 4);

        // Evicting down to 2 drops the 2 oldest trees; re-projecting rehydrates
        // them cleanly with identical output.
        let evicted = tl.evict_cold_trees(2);
        assert_eq!(evicted, 2);
        assert_eq!(tl.resident_tree_count(), 2);

        let ps = tl.path_state(0).unwrap();
        for i in 0..4u32 {
            let path = RelPath::new(format!("f{i}.txt")).unwrap();
            let (fid, _) = ps.iter().find(|(_, e)| e.path == path).unwrap();
            let resolved = tl.project(0, fid, &blobs).unwrap().unwrap();
            assert_eq!(
                resolved.bytes,
                format!("hello file {i}\nsecond line\n").into_bytes()
            );
        }
        assert_eq!(tl.resident_tree_count(), 4);
    }

    fn capture_committed(
        tl: &mut Timeline,
        blobs: &mut MemBlobs,
        view: ViewId,
        path: &str,
        bytes: &[u8],
        actor: ActorId,
    ) -> Planned {
        let next_lsn = tl.last_lsn() + 1;
        let ctx = PlanCtx::new(next_lsn).with_actor(actor).with_blobs(blobs);
        let planned = tl
            .plan_capture(
                view,
                &RelPath::new(path).unwrap(),
                bytes,
                false,
                DEFAULT_FILE_MODE,
                actor,
                None,
                None,
                &ctx,
            )
            .unwrap();
        for (_, b) in &planned.blobs {
            blobs.put(b);
        }
        tl.commit_planned(planned.clone(), blobs).unwrap();
        planned
    }

    #[test]
    fn sheet_effective_actor_attributes_unknown_never_overrides_known_and_survives_replay() {
        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let unknown = tl.intern_actor("unknown");
        let human = tl.intern_actor("human/vscode");
        let agent = tl.intern_actor("agent/claude");
        let other_agent = tl.intern_actor("agent/codex");

        // Create two files: one by unknown (re-attributed as creation sheet),
        // one by human (never overridden).
        let p_unknown = capture_committed(&mut tl, &mut blobs, 0, "u.txt", b"u0\n", unknown);
        let s_unknown = p_unknown.sheets[0].clone();
        let d_unknown_link = p_unknown.dirops[0].id;
        let f_unknown = s_unknown.file_id;

        let p_human = capture_committed(&mut tl, &mut blobs, 0, "h.txt", b"h0\n", human);
        let s_human = p_human.sheets[0].clone();
        let f_human = s_human.file_id;

        // Second unknown sheet using actor_id metadata later.
        let p_unknown_by_id =
            capture_committed(&mut tl, &mut blobs, 0, "u.txt", b"u0\nu1\n", unknown);
        let s_unknown_by_id = p_unknown_by_id.sheets[0].clone();

        // Synthetic sheet with unregistered actor id (name() -> None).
        let s_unregistered = Sheet {
            id: tl.last_lsn() + 1,
            file_id: f_unknown,
            parents: [s_unknown.id, s_unknown_by_id.id].into_iter().collect(),
            actor: 999,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload: SheetPayload::TextOps(vec![PosOp::Insert {
                byte_pos: 6,
                bytes: b"u2\n".to_vec(),
            }]),
        };
        tl.apply_sheet(s_unregistered.clone(), &blobs).unwrap();
        let txn_unreg = tl.last_lsn() + 1;
        tl.apply_mask_transition(0, f_unknown, &[s_unregistered.id], &[], txn_unreg)
            .unwrap();

        let ch = Chapter {
            id: 1,
            view_id: 0,
            label: "work".to_string(),
            scope: ActorScope::Actor(agent),
            lsn: 0,
            pinned: false,
        };
        tl.apply_chapter(ch.clone()).unwrap();

        // Before annotation: unknown and human sheets keep their original actors.
        assert_eq!(tl.sheet_effective_actor(&s_unknown), unknown);
        assert_eq!(tl.sheet_effective_actor(&s_human), human);
        assert_eq!(tl.sheet_effective_actor(&s_unregistered), 999);
        assert_eq!(
            tl.chapter_span_selection(0, &ch, false).unwrap(),
            (Vec::new(), Vec::new())
        );

        // Annotate s_unknown with "actor" (initially other_agent, then last wins -> agent),
        // and attempt to override s_human (must be ignored by sheet_effective_actor),
        // and annotate s_unknown_by_id & s_unregistered with "actor_id".
        let ann1 = AnnotationRecord {
            target: AnnotationTarget::Sheets([s_unknown.id].into_iter().collect()),
            external_ref: None,
            metadata: [("actor".to_string(), "agent/codex".to_string())]
                .into_iter()
                .collect(),
        };
        let ann2 = AnnotationRecord {
            target: AnnotationTarget::Sheets([s_unknown.id].into_iter().collect()),
            external_ref: Some("turn/1".to_string()),
            metadata: [("actor".to_string(), "agent/claude".to_string())]
                .into_iter()
                .collect(),
        };
        // An "unknown" annotation must not erase an existing attribution.
        let ann_unknown_noop = AnnotationRecord {
            target: AnnotationTarget::Sheets([s_unknown.id].into_iter().collect()),
            external_ref: None,
            metadata: [("actor".to_string(), "unknown".to_string())]
                .into_iter()
                .collect(),
        };
        let ann_human_override = AnnotationRecord {
            target: AnnotationTarget::Sheets([s_human.id].into_iter().collect()),
            external_ref: None,
            metadata: [("actor".to_string(), "agent/claude".to_string())]
                .into_iter()
                .collect(),
        };
        let ann_by_id = AnnotationRecord {
            target: AnnotationTarget::Sheets(
                [s_unknown_by_id.id, s_unregistered.id]
                    .into_iter()
                    .collect(),
            ),
            external_ref: None,
            metadata: [("actor_id".to_string(), agent.to_string())]
                .into_iter()
                .collect(),
        };

        let anns = [
            ann1,
            ann2,
            ann_unknown_noop,
            ann_human_override,
            ann_by_id,
        ];
        for ann in &anns {
            tl.apply_annotation(ann.clone());
        }

        let check = |timeline: &Timeline| {
            // Frozen WAL Sheet.actor was never mutated in place.
            let stored_unknown = timeline
                .file_dag(f_unknown)
                .unwrap()
                .get(s_unknown.id)
                .unwrap();
            assert_eq!(stored_unknown.actor, unknown);
            let stored_human = timeline
                .file_dag(f_human)
                .unwrap()
                .get(s_human.id)
                .unwrap();
            assert_eq!(stored_human.actor, human);

            assert_eq!(timeline.sheet_effective_actor(stored_unknown), agent);
            assert_ne!(timeline.sheet_effective_actor(stored_unknown), other_agent);
            assert_eq!(
                timeline.sheet_effective_actor(
                    timeline
                        .file_dag(f_unknown)
                        .unwrap()
                        .get(s_unknown_by_id.id)
                        .unwrap(),
                ),
                agent
            );
            assert_eq!(
                timeline.sheet_effective_actor(
                    timeline
                        .file_dag(f_unknown)
                        .unwrap()
                        .get(s_unregistered.id)
                        .unwrap(),
                ),
                agent
            );
            // Known non-"unknown" Sheet actor is NEVER overridden.
            assert_eq!(timeline.sheet_effective_actor(stored_human), human);

            let (sheets, dirops) = timeline.chapter_span_selection(0, &ch, false).unwrap();
            assert_eq!(
                sheets,
                vec![s_unknown.id, s_unknown_by_id.id, s_unregistered.id]
            );
            assert_eq!(dirops, vec![d_unknown_link]);
        };
        check(&tl);

        // Simulate store reopen by replaying records onto a fresh Timeline.
        let mut reopened = Timeline::new();
        assert_eq!(reopened.intern_actor("unknown"), unknown);
        assert_eq!(reopened.intern_actor("human/vscode"), human);
        assert_eq!(reopened.intern_actor("agent/claude"), agent);
        assert_eq!(reopened.intern_actor("agent/codex"), other_agent);
        for planned in [&p_unknown, &p_human, &p_unknown_by_id] {
            for sheet in &planned.sheets {
                reopened.apply_sheet(sheet.clone(), &blobs).unwrap();
            }
            for op in &planned.dirops {
                reopened.apply_dir_op(op.clone()).unwrap();
            }
            for fp in &planned.plan.files {
                reopened
                    .apply_mask_transition(0, fp.file, &fp.on, &fp.off, planned.plan.id)
                    .unwrap();
            }
            reopened
                .apply_dir_mask_transition(0, &planned.plan.dir.on, &planned.plan.dir.off, planned.plan.id)
                .unwrap();
        }
        reopened.apply_sheet(s_unregistered.clone(), &blobs).unwrap();
        reopened
            .apply_mask_transition(0, f_unknown, &[s_unregistered.id], &[], txn_unreg)
            .unwrap();
        reopened.apply_chapter(ch.clone()).unwrap();
        for ann in anns {
            reopened.apply_annotation(ann);
        }
        check(&reopened);
    }

    #[test]
    fn chapter_span_selection_matches_span_bounds_and_actor_scope() {
        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let a1 = tl.intern_actor("agent/one");
        let a2 = tl.intern_actor("agent/two");

        // s1 (a1) at or before chapter start -> excluded from (start, end].
        let p1 = capture_committed(&mut tl, &mut blobs, 0, "f.txt", b"l1\n", a1);
        let s1 = p1.sheets[0].id;
        let start = tl.last_lsn();

        let ch_a = Chapter {
            id: 1,
            view_id: 0,
            label: "a".to_string(),
            scope: ActorScope::Actor(a1),
            lsn: start,
            pinned: false,
        };
        tl.apply_chapter(ch_a.clone()).unwrap();

        let p2 = capture_committed(&mut tl, &mut blobs, 0, "f.txt", b"l1\nl2\n", a2);
        let s2 = p2.sheets[0].id;

        // Non-overlapping chapter does not end ch_a's span.
        tl.apply_chapter(Chapter {
            id: 2,
            view_id: 0,
            label: "other".to_string(),
            scope: ActorScope::Actor(a2),
            lsn: s2,
            pinned: false,
        })
        .unwrap();

        let p3 = capture_committed(&mut tl, &mut blobs, 0, "f.txt", b"l1\nl2\nl3\n", a1);
        let s3 = p3.sheets[0].id;
        // Overlapping chapter at end = tl.last_lsn() includes s3 (closed upper bound)
        // and excludes s4 committed after it.
        tl.apply_chapter(Chapter {
            id: 3,
            view_id: 0,
            label: "b".to_string(),
            scope: ActorScope::All,
            lsn: tl.last_lsn(),
            pinned: false,
        })
        .unwrap();

        let _p4 = capture_committed(&mut tl, &mut blobs, 0, "f.txt", b"l1\nl2\nl3\nl4\n", a1);

        let (sheets_a1, dirops_a1) = tl.chapter_span_selection(0, &ch_a, false).unwrap();
        assert_eq!(sheets_a1, vec![s3]);
        assert!(dirops_a1.is_empty());

        let (sheets_all, dirops_all) = tl.chapter_span_selection(0, &ch_a, true).unwrap();
        assert_eq!(sheets_all, vec![s2, s3]);
        assert!(dirops_all.is_empty());

        // Add an attributed DirOp inside the span and verify it appears cleanly.
        let mv_lsn = tl.last_lsn() + 1;
        let ch_mv_start = tl.last_lsn();
        let ch_mv = Chapter {
            id: 4,
            view_id: 0,
            label: "mv".to_string(),
            scope: ActorScope::Actor(a1),
            lsn: ch_mv_start,
            pinned: false,
        };
        tl.apply_chapter(ch_mv.clone()).unwrap();
        let mv = tl
            .plan_move(
                0,
                &RelPath::new("f.txt").unwrap(),
                &RelPath::new("g.txt").unwrap(),
                &PlanCtx::new(mv_lsn).with_actor(a1).with_blobs(&blobs),
            )
            .unwrap();
        let mv_id = mv.dirops[0].id;
        tl.commit_planned(mv, &blobs).unwrap();
        tl.set_dir_op_actor(mv_id, a1);
        let (mv_sheets, mv_dirops) = tl.chapter_span_selection(0, &ch_mv, false).unwrap();
        assert!(mv_sheets.is_empty());
        assert_eq!(mv_dirops, vec![mv_id]);

        // View existence and chapter/view mismatch validation.
        assert!(matches!(
            tl.chapter_span_selection(99, &ch_a, false),
            Err(TimelineError::UnknownView(99))
        ));
        let mut wrong_view_ch = ch_a.clone();
        wrong_view_ch.view_id = 1;
        assert!(matches!(
            tl.chapter_span_selection(0, &wrong_view_ch, false),
            Err(TimelineError::ChapterViewMismatch {
                chapter: 1,
                chapter_view: 1,
                requested: 0,
            })
        ));
        let _ = s1;
    }

    #[test]
    fn check_mask_transition_hazards_detects_crdt_and_whole_hazards() {
        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let a1 = tl.intern_actor("agent/one");
        let a2 = tl.intern_actor("agent/two");

        // 1. Multi-line CRDT file:
        //    s1: "line1\nline2\nline3\n"
        //    s2 (parent s1): inserts "prefix1\n" before line 1 (pure insert)
        //    s3 (parent s1): line 3 "line3\n" -> "L3\n" (disjoint from s2)
        //    s4 (parent s1): line 3 "line3\n" -> "ALT3\n" (concurrent with s3 on line 3)
        //    s5 (parent {s1, s2}): inserts "X" inside s2's "prefix1" (OrphanedEdit if s2 turns OFF)
        //    s6 (parent {s1, s3}): replaces s3's "L3" with "R3" (ResurrectionCollision if s3 turns OFF)
        let p1 = capture_committed(
            &mut tl,
            &mut blobs,
            0,
            "doc.txt",
            b"line1\nline2\nline3\n",
            a1,
        );
        let s1 = p1.sheets[0].id;
        let file = p1.sheets[0].file_id;
        let view1_lsn = tl.last_lsn() + 1;
        tl.apply_view_spawn(1, 0, view1_lsn).unwrap();

        let p2 = capture_committed(
            &mut tl,
            &mut blobs,
            0,
            "doc.txt",
            b"prefix one\nline1\nline2\nline3\n",
            a1,
        );
        let s2 = p2.sheets[0].id;

        // Disjoint edit s3 in view 1 (line 3), while s2 is at line 1 in view 0.
        let p3 = capture_committed(&mut tl, &mut blobs, 1, "doc.txt", b"line1\nline2\nL3\n", a2);
        let s3 = p3.sheets[0].id;

        let before_disjoint: Mask = [s1, s2].into_iter().collect();
        let after_disjoint: Mask = [s1, s2, s3].into_iter().collect();
        assert!(
            tl.check_mask_transition_hazards(file, &before_disjoint, &after_disjoint, &blobs)
                .unwrap()
                .is_empty(),
            "disjoint CRDT edits on line 1 and line 3 must have zero hazards"
        );

        // Concurrent edit s4 on line 3 from s1 (view 2).
        let view2_lsn = tl.last_lsn() + 1;
        tl.apply_view_spawn(2, 1, view2_lsn).unwrap();
        // Undo s3 in view 2 first so s4 only has s1 as parent.
        let undo_s3 = tl
            .plan_undo(
                2,
                &Target::Sheets(vec![s3]),
                &PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs),
            )
            .unwrap();
        tl.commit_planned(undo_s3, &blobs).unwrap();
        let p4 = capture_committed(&mut tl, &mut blobs, 2, "doc.txt", b"line1\nline2\nALT3\n", a2);
        let s4 = p4.sheets[0].id;

        let before_conc: Mask = [s1, s2, s3].into_iter().collect();
        let after_conc: Mask = [s1, s2, s3, s4].into_iter().collect();
        let conc_hazards = tl
            .check_mask_transition_hazards(file, &before_conc, &after_conc, &blobs)
            .unwrap();
        assert_eq!(
            conc_hazards,
            vec![Hazard::ConcurrentOverlap {
                file,
                a: s3,
                b: s4,
                lines: LineRange { start: 4, end: 4 },
            }]
        );

        // Non-overlapping edit s2 on line 1 turning OFF while concurrent s3+s4 on line 3
        // shifts lines back and reports exact line 3 ConcurrentOverlap.
        let after_off_l1_plus_conc: Mask = [s1, s3, s4].into_iter().collect();
        let off_l1_hazards = tl
            .check_mask_transition_hazards(file, &before_conc, &after_off_l1_plus_conc, &blobs)
            .unwrap();
        assert_eq!(
            off_l1_hazards,
            vec![Hazard::ConcurrentOverlap {
                file,
                a: s3,
                b: s4,
                lines: LineRange { start: 3, end: 3 },
            }]
        );

        // OrphanedEdit: s5 inserts inside s2's "prefix one" on line 1; turning s2 OFF orphans s5.
        let p5 = capture_committed(
            &mut tl,
            &mut blobs,
            0,
            "doc.txt",
            b"prefix X one\nline1\nline2\nline3\n",
            a1,
        );
        let s5 = p5.sheets[0].id;
        let before_orphan: Mask = [s1, s2, s5].into_iter().collect();
        let after_orphan: Mask = [s1, s5].into_iter().collect();
        let orphan_hazards = tl
            .check_mask_transition_hazards(file, &before_orphan, &after_orphan, &blobs)
            .unwrap();
        assert_eq!(
            orphan_hazards,
            vec![Hazard::OrphanedEdit {
                file,
                sheet: s5,
                undone: s2,
                kind: OrphanKind::Interior,
                lines: LineRange { start: 1, end: 1 },
            }]
        );

        // ResurrectionCollision: s6 replaces s3's "L3" with "R3" on line 3;
        // turning s3 OFF resurrects "L3" / "line3" colliding with s6.
        let p6 = capture_committed(&mut tl, &mut blobs, 1, "doc.txt", b"line1\nline2\nR3\n", a2);
        let s6 = p6.sheets[0].id;
        let before_res: Mask = [s1, s3, s6].into_iter().collect();
        let after_res: Mask = [s1, s6].into_iter().collect();
        let res_hazards = tl
            .check_mask_transition_hazards(file, &before_res, &after_res, &blobs)
            .unwrap();
        assert!(
            res_hazards.contains(&Hazard::ResurrectionCollision {
                file,
                undone: s3,
                colliding: s6,
                lines: LineRange { start: 3, end: 3 },
            }),
            "expected ResurrectionCollision on line 3, got {res_hazards:?}"
        );

        // 2. Concurrent Whole (Binary) sheets return ConcurrentOverlap, sequential does not.
        let b1_p = capture_committed(&mut tl, &mut blobs, 0, "bin.dat", b"\x00\x01\x02", a1);
        let b1 = b1_p.sheets[0].id;
        let bin_file = b1_p.sheets[0].file_id;
        let b_view_lsn = tl.last_lsn() + 1;
        tl.apply_view_spawn(3, 0, b_view_lsn).unwrap();

        let b2_p = capture_committed(&mut tl, &mut blobs, 0, "bin.dat", b"\x00\x03\x04", a1);
        let b2 = b2_p.sheets[0].id;
        let b3_p = capture_committed(&mut tl, &mut blobs, 3, "bin.dat", b"\x00\x05\x06", a2);
        let b3 = b3_p.sheets[0].id;

        assert!(
            tl.check_mask_transition_hazards(
                bin_file,
                &[b1].into_iter().collect(),
                &[b1, b2].into_iter().collect(),
                &blobs,
            )
            .unwrap()
            .is_empty()
        );
        let bin_hazards = tl
            .check_mask_transition_hazards(
                bin_file,
                &[b1, b2].into_iter().collect(),
                &[b1, b2, b3].into_iter().collect(),
                &blobs,
            )
            .unwrap();
        assert_eq!(
            bin_hazards,
            vec![Hazard::ConcurrentOverlap {
                file: bin_file,
                a: b2,
                b: b3,
                lines: LineRange { start: 1, end: 1 },
            }]
        );
    }

    #[test]
    fn check_mask_transition_hazards_validates_inputs_and_handles_fast_path() {
        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let a1 = tl.intern_actor("agent/one");
        let p1 = capture_committed(&mut tl, &mut blobs, 0, "f.txt", b"hello\n", a1);
        let s1 = p1.sheets[0].id;
        let file = p1.sheets[0].file_id;
        let mask_s1: Mask = [s1].into_iter().collect();

        // Identical masks fast-path returns empty without hitting blobs (even EmptyBlobs on cold tree).
        assert!(
            tl.check_mask_transition_hazards(file, &mask_s1, &mask_s1, &EMPTY_BLOBS)
                .unwrap()
                .is_empty()
        );

        // UnknownFile.
        assert!(matches!(
            tl.check_mask_transition_hazards(999, &mask_s1, &mask_s1, &blobs),
            Err(TimelineError::UnknownFile(999))
        ));

        // UnknownSheet in before or after (even when before == after).
        let bad_mask: Mask = [s1, 9999].into_iter().collect();
        assert!(matches!(
            tl.check_mask_transition_hazards(file, &bad_mask, &mask_s1, &blobs),
            Err(TimelineError::UnknownSheet(9999))
        ));
        assert!(matches!(
            tl.check_mask_transition_hazards(file, &mask_s1, &bad_mask, &blobs),
            Err(TimelineError::UnknownSheet(9999))
        ));
        assert!(matches!(
            tl.check_mask_transition_hazards(file, &bad_mask, &bad_mask, &blobs),
            Err(TimelineError::UnknownSheet(9999))
        ));
    }
}
