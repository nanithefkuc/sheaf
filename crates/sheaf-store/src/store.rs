//! Store facade: open, WAL replay, recovery, and transactional commits
//! (design §3.9, §6.1, §6.3, §8.3).
//!
//! [`Store`] ties the pieces of `sheaf-store` to the in-memory model in
//! [`sheaf_core::timeline`]:
//!
//! * [`Store::init`] creates the v2 skeleton (`FORMAT`, `STORE_ID`, `ACTORS`,
//!   `CURRENT`, generation-1 `wal`/`blobs`, derived, volatile, run, ingress)
//!   through the injected [`Fs`] and opens an empty store with View 0.
//! * [`Store::open`] validates the format, resolves the current generation,
//!   repairs a torn WAL tail, adopts or discards unacknowledged frames, rolls
//!   pending intents forward ([`recover`]), replays every record into a fresh
//!   [`Timeline`] (and the durable [`ObservationLog`]), restores the actor
//!   registry, reconciles startup drift, and drains unconsumed observations.
//!   The worktree is never overwritten during reconciliation (I2).
//! * [`Store::commit`] turns a [`Planned`] into WAL records, executes it
//!   through the [`Executor`] (blobs first, one atomic `TxnBegin` batch, then
//!   `TxnCommit`), and only then applies the plan to the timeline. A preflight
//!   [`ExecError::Drift`] leaves the timeline untouched.
//! * [`Store::open_read_only`] returns a [`ReadOnlyStore`] that never repairs,
//!   truncates, recovers, reconciles, or materializes — for daemon load and
//!   inspection.
//! * [`Store::repair`] is the explicit doctor-driven repair above the old
//!   allocation bound (§6.1): it snapshots the valid source, starts a fresh
//!   generation over the new bound, and carries pending roots.
//!
//! Format helpers in [`crate::format`] operate on real paths; this module
//! mirrors `init_store`/`require_v2` through the [`Fs`] trait so the same
//! store works on [`crate::fs::FaultFs`] (crash-injection tests) as on
//! [`crate::fs::RealFs`].

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use sheaf_core::blob::{hash_bytes, BlobHash};
use sheaf_core::chapter::{ActorScope, Chapter, SessionKey};
use sheaf_core::classify::{classify, ClassifyRules};
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{DirOpKind, EntryKind, RelPath};
use sheaf_core::ids::{ActorId, DirOpId, FileId, Lsn, OpGroupId, SheetId, TxnId, ViewId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, Sheet, SheetFlags, SheetPayload};
use sheaf_core::timeline::{
    PlanCtx, PlanError, Planned, PlannedRecord, Timeline, TimelineError, WorktreeObserver,
};
use sheaf_core::txn::{FileImage, TxnKind, TxnPlan};

use crate::actors::{self, ActorRecord};
use crate::blobs::{BlobStore, BlobStoreError};
use crate::config::{ConfigError, StoreConfig};
use crate::exec::{ExecError, ExecReport, Executor};
use crate::format::{
    FORMAT_FILE, FORMAT_MAGIC, FormatError, FormatVersion, OpenFormat, SHEAF_DIR, SKELETON_DIRS,
    open_format_fs,
};
#[cfg(all(test, unix))]
use crate::format::{FORMAT_MAJOR, FORMAT_MINOR};
use crate::fs::{Fs, ensure_dir_durable, os_str_to_bytes, write_new_durable};
use crate::generation::{self, GenerationError, GenerationHeader};
use crate::highwater::{Highwater, Watermark};
use crate::materialize::MaterializeError;
use crate::metrics::{StoreIoMetrics, StoreIoSnapshot};
use crate::observations::{Observation, ObservationLog};
use crate::profile::{PROFILE_FILE, StoreProfile};
use crate::record::{
    AnnotationRecord, AnnotationTarget, ConsumeBy, DriftImage, ManifestImage, Record, TreeManifest,
};
use crate::receipts::{IngressReceipt, ReceiptLog};
use crate::recover::{RecoveryError, recover};
use crate::snapshot::{Snapshot, SnapshotExtras};
use crate::staging::{OrphanArchive, RecoveryArtifact, Staging, StagingError};
use crate::verify::{self, VerifyReport};
use crate::wal::{
    WalError, WalReader, WalWriter, REPAIR_REQUIRED,
};
use crate::worktree::{ObservedImage, Worktree, WorktreeError, matches};

/// Re-exported so the frozen consumer path `sheaf_store::store::ImportEntry`
/// resolves (the CLI `init` and the daemon import through it).
pub use crate::import::ImportEntry;

/// Name of the persistent store-identity file inside `.sheaf/` (§6.3).
pub const STORE_ID: &str = "STORE_ID";

/// Failure from any layer of the store facade.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Format(#[from] FormatError),
    #[error(transparent)]
    Wal(#[from] WalError),
    #[error(transparent)]
    Blob(#[from] BlobStoreError),
    #[error(transparent)]
    Worktree(#[from] WorktreeError),
    #[error(transparent)]
    Exec(#[from] ExecError),
    #[error(transparent)]
    Recovery(#[from] RecoveryError),
    #[error(transparent)]
    Timeline(#[from] TimelineError),
    #[error(transparent)]
    Plan(#[from] PlanError),
    #[error(transparent)]
    Generation(#[from] GenerationError),
    #[error(transparent)]
    Staging(#[from] StagingError),
    #[error(transparent)]
    Materialize(#[from] MaterializeError),
    #[error(transparent)]
    Snapshot(#[from] crate::snapshot::SnapshotError),
    #[error(transparent)]
    Actor(#[from] actors::ActorError),
    #[error(transparent)]
    Highwater(#[from] crate::highwater::HighwaterError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A mutable open was attempted while the WAL is latched `REPAIR_REQUIRED`
    /// (§6.1). Run [`Store::repair`] (or `sheaf doctor --repair`) first.
    #[error("store is latched REPAIR_REQUIRED; run repair before opening it for mutation")]
    RepairRequired,
    /// [`Store::repair`] was called but the WAL is not latched.
    #[error("repair requested but the store is not latched REPAIR_REQUIRED")]
    RepairNotRequired,
    /// [`Store::repair`] could not read a trustworthy allocation bound from the
    /// old watermark, so it refuses to guess a new one.
    #[error("repair refused: no valid HIGHWATER slot bounds the old generation")]
    RepairNoAllocationBound,
    /// [`Store::import_entries`] was called on a store whose Timeline is no
    /// longer fresh: the initial import is only ever the first history.
    #[error("initial import requires a fresh empty store; the timeline already carries history")]
    ImportNotFresh,
    /// [`Store::stamp_chapter_full`] was called with an invalid historical `at_lsn`.
    #[error("invalid chapter at_lsn {at_lsn}: {reason}")]
    InvalidChapterLsn { at_lsn: Lsn, reason: String },
}

/// An open store: one worktree, one generation WAL, one in-memory timeline.
pub struct Store {
    fs: Arc<dyn Fs>,
    root: PathBuf,
    sheaf: PathBuf,
    gen_dir: PathBuf,
    generation: GenerationHeader,
    format_version: FormatVersion,
    profile: StoreProfile,
    store_id: u64,
    blobs: BlobStore,
    worktree: Worktree,
    staging: Staging,
    executor: Executor,
    timeline: Timeline,
    observations: ObservationLog,
    recovery_actor: ActorId,
    config: StoreConfig,
    /// The authoritative replay-record stream, retained for inspection and GC
    /// root computation.
    records: Vec<crate::wal::WalRecord>,
    metrics: Arc<StoreIoMetrics>,
    /// Number of single-frame capture transactions currently staged in the WAL
    /// awaiting the next group-commit `flush_group_commit()` barrier.
    group_pending_txns: u64,
    group_pending_bytes: u64,
    /// When `true`, [`Store::commit`] routes eligible single-frame captures
    /// through [`Store::commit_deferred_capture`] so callers can coalesce
    /// multiple independent captures behind one `flush_group_commit()` barrier.
    in_capture_group: bool,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Store")
            .field("root", &self.root)
            .field("sheaf", &self.sheaf)
            .field("generation", &self.generation.id)
            .field("next_lsn", &self.next_lsn())
            .finish()
    }
}

impl Store {
    /// Creates the v2 skeleton through `fs` and opens an empty store.
    ///
    /// The caller-supplied root is both the repository root and the worktree
    /// root, so tracked paths are relative to it and `.sheaf/` lives inside.
    pub fn init(fs: Arc<dyn Fs>, root: impl Into<PathBuf>) -> Result<Store, StoreError> {
        Self::init_with_profile(fs, root, StoreProfile::host_default())
    }

    /// Creates the v2 skeleton through `fs` using an explicit [`StoreProfile`]
    /// and opens the store.
    pub fn init_with_profile(
        fs: Arc<dyn Fs>,
        root: impl Into<PathBuf>,
        profile: StoreProfile,
    ) -> Result<Store, StoreError> {
        let root = root.into();
        init_skeleton_with_profile(&fs, &root, profile)?;
        Store::open(fs, root)
    }

    /// Opens an existing store for mutation.
    ///
    /// Format validation goes through [`crate::format::open_format_fs`]. The
    /// current generation is resolved from `.sheaf/CURRENT`; a latched
    /// `REPAIR_REQUIRED` WAL refuses mutation ([`StoreError::RepairRequired`]).
    pub fn open(fs: Arc<dyn Fs>, root: impl Into<PathBuf>) -> Result<Store, StoreError> {
        let root = root.into();
        let opened = open_store_format(&*fs, &root)?;
        let sheaf = root.join(SHEAF_DIR);
        let config = StoreConfig::load(&*fs, &sheaf)?;
        let options = config.wal_options();

        // Resolve the current generation.
        let (gen_dir, generation) = generation::resolve_current(&fs, &sheaf)?;
        let wal_dir = gen_dir.join("wal");
        if fs.exists(&wal_dir.join(REPAIR_REQUIRED)) {
            return Err(StoreError::RepairRequired);
        }
        let store_id = load_or_create_store_id(&*fs, &sheaf)?;
        let metrics = Arc::new(StoreIoMetrics::default());
        let blobs = BlobStore::open(fs.clone(), gen_dir.join("blobs")).with_metrics(metrics.clone());
        let worktree = Worktree::new(fs.clone(), root.clone());
        let staging = Staging::new(fs.clone(), root.clone());

        // Open the writer: scans, repairs a torn tail, and surfaces valid-but-
        // unacknowledged frames. Fails closed (latching) on ambiguous damage or
        // a damaged watermark.
        let (mut writer, report) =
            WalWriter::open_at(fs.clone(), &wal_dir, options.clone(), generation.suffix_start_lsn)?;
        writer.set_metrics(metrics.clone());
        adopt_unacknowledged(&blobs, &mut writer, &report)?;

        // Reconstruct the complete replay stream (snapshot base + WAL suffix)
        // BEFORE recovery: a repaired generation carries pending intents in
        // its snapshot, and recovery must roll them forward over the whole
        // stream, not only the suffix.
        let (reader, _) =
            WalReader::open_at(fs.clone(), &wal_dir, options.clone(), generation.suffix_start_lsn)?;
        let outcome = reader.read_all();
        let wal_records = outcome.records;
        if let Some(err) = outcome.error {
            return Err(err.into());
        }
        // A repaired or checkpointed generation carries its pre-suffix history
        // in the newest valid snapshot; the WAL holds only the suffix. Prepend
        // the snapshot's records and drop the WAL records it already covers.
        let combined = replay_base(&fs, &wal_dir, &wal_records, generation.suffix_start_lsn)?;

        // Roll pending intents forward over the complete stream: an intent
        // that predates a repair still resumes through its staging identity.
        recover(
            &combined,
            &mut writer,
            &blobs,
            &worktree,
            &staging,
            &fs,
            config.materialize.max_exchanges,
            store_id,
            generation.id,
        )?;
        // §3.9 startup: a staging directory whose txn number carries no
        // durable intent is an orphan — the crash landed between the
        // reservation and the intent's durability, and the WAL reissues the
        // number. Preserve every orphan byte under `.sheaf/ingress/orphans/`
        // before the number may be reused by a different plan; directories
        // with a durable intent are never archived here (recovery resumes
        // the pending ones; committed leftovers are retained for cleanup).
        preserve_orphan_staging(&staging, &combined)?;

        // Recovery appended `TxnCommit` (and possibly `Drift`) records; re-read
        // the repaired log. A mutable open requires a fully valid log.
        let (reader, _) =
            WalReader::open_at(fs.clone(), &wal_dir, options.clone(), generation.suffix_start_lsn)?;
        let outcome = reader.read_all();
        let wal_records = outcome.records;
        if let Some(err) = outcome.error {
            return Err(err.into());
        }
        let records = replay_base(&fs, &wal_dir, &wal_records, generation.suffix_start_lsn)?;

        // Clean up empty OWNER-only staging directories left behind by
        // already-committed transactions (e.g. crash between TxnCommit and
        // post-commit cleanup, or upgrades from earlier builds). Any directory
        // still holding parked slot entries or a foreign OWNER is retained.
        cleanup_committed_staging(
            &staging,
            store_id,
            generation.id,
            &blobs,
            &worktree,
            &records,
        );

        // Restore the durable actor registry before replay so numeric ids
        // resolve and annotation-driven interning preserves persisted actor ids.
        let mut timeline = Timeline::new();
        let actor_records = actors::load(&*fs, &sheaf)?;
        actors::restore(&mut timeline, &actor_records)?;

        // Replay into the fresh timeline and the durable observation log.
        let mut observations = ObservationLog::default();
        replay(&mut timeline, &records, &blobs, &mut observations)?;
        let recovery_actor = timeline.intern_actor("recovery");

        let mut executor = Executor::new(
            fs.clone(),
            writer,
            blobs.clone(),
            worktree.clone(),
            staging.clone(),
            config.materialize.max_exchanges,
            store_id,
            generation.id,
        );
        executor.set_metrics(metrics.clone());
        let mut store = Store {
            fs,
            root,
            sheaf,
            gen_dir,
            generation,
            format_version: opened.version,
            profile: opened.profile,
            store_id,
            blobs,
            worktree,
            staging,
            executor,
            timeline,
            observations,
            recovery_actor,
            config,
            records,
            metrics,
            group_pending_txns: 0,
            group_pending_bytes: 0,
            in_capture_group: false,
        };
        // Initial drain/reset of the writer's published-record delta: the
        // writer may carry rows (adopted frames, recovery-appended commits)
        // that the replay cache installed above already includes. Clearing
        // them here keeps every later commit's drain free of duplicates.
        let _ = store.executor.take_published_records();

        // Capture startup drift, then drain unconsumed observations (a
        // reconcile-then-drain order lets a live drift image converge to a
        // consumed observation within one open).
        store.reconcile()?;
        store.drain_observations()?;
        Ok(store)
    }

    /// Opens a read-only inspection facade that NEVER repairs, truncates,
    /// recovers, reconciles, or materializes (§ daemon load).
    pub fn open_read_only(fs: Arc<dyn Fs>, root: impl Into<PathBuf>) -> Result<ReadOnlyStore, StoreError> {
        ReadOnlyStore::open(fs, root)
    }

    /// The next Lsn the WAL will assign; this is the `TxnId`/`TxnBegin` Lsn
    /// the next [`Store::commit`] must receive in [`PlanCtx::new`].
    pub fn next_lsn(&self) -> Lsn {
        self.executor.next_lsn()
    }

    /// A planner context for the next transaction at [`Store::next_lsn`],
    /// carrying this store's durable blobs and configured conflict/classify rules.
    pub fn plan_ctx(&self) -> PlanCtx<'_> {
        PlanCtx::new(self.next_lsn())
            .with_blobs(self.blobs())
            .with_rules(self.config.classify_rules())
            .with_policy(self.config.conflict.conflict_policy())
            .with_stale_write(self.config.conflict.stale_write_policy())
            .with_cascade_limit(self.config.conflict.cascade_limit as usize)
    }

    /// Whether the replay stream already carries history: the atomic initial
    /// import refuses a non-fresh store.
    pub(crate) fn has_history(&self) -> bool {
        !self.records.is_empty()
    }

    /// The classification rules this store's planner uses (§3.2), carrying
    /// the configured `[capture].max_text_bytes` bound.
    pub(crate) fn classify_rules(&self) -> ClassifyRules {
        self.config.classify_rules()
    }

    /// The WAL write cap in force for this store's WAL (§6.1).
    pub(crate) fn max_batch_bytes(&self) -> u64 {
        self.executor.max_batch_bytes()
    }

    pub fn timeline(&self) -> &Timeline {
        &self.timeline
    }

    /// Evicts cold in-memory `FugueTree`s in LRU order so at most
    /// `max_resident` remain cached. Returns the number of evicted trees.
    pub fn evict_cold_trees(&mut self, max_resident: usize) -> usize {
        self.timeline.evict_cold_trees(max_resident)
    }

    /// Number of files that currently have a resident `FugueTree` in memory.
    pub fn resident_tree_count(&self) -> usize {
        self.timeline.resident_tree_count()
    }

    pub fn blobs(&self) -> &BlobStore {
        &self.blobs
    }

    pub fn worktree(&self) -> &Worktree {
        &self.worktree
    }

    pub fn sheaf_dir(&self) -> &Path {
        &self.sheaf
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn gen_dir(&self) -> &Path {
        &self.gen_dir
    }
    pub fn config(&self) -> &StoreConfig {
        &self.config
    }

    pub fn generation(&self) -> &GenerationHeader {
        &self.generation
    }

    pub fn format_version(&self) -> FormatVersion {
        self.format_version
    }

    pub fn profile(&self) -> StoreProfile {
        self.profile
    }

    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    pub fn recovery_actor(&self) -> ActorId {
        self.recovery_actor
    }

    /// The authoritative replay-record stream (inspection).
    pub fn records(&self) -> &[crate::wal::WalRecord] {
        &self.records
    }

    /// The durable observation lifecycle state (inspection).
    pub fn observations(&self) -> &ObservationLog {
        &self.observations
    }

    /// The worktree as a planner-side observer (drift reconciliation, §3.9).
    pub fn observer(&self) -> impl WorktreeObserver + '_ {
        let fs = self.fs.clone();
        let root = self.root.clone();
        move |path: &RelPath| observe_file(&*fs, &root, path)
    }

    /// Executes `planned` and applies it to the timeline. When capture-group
    /// mode is active ([`Store::set_capture_group_mode`]), eligible
    /// single-frame captures stage in the WAL until [`Store::flush_group_commit`].
    pub fn commit(&mut self, planned: Planned) -> Result<ExecReport, StoreError> {
        if self.in_capture_group {
            self.commit_deferred_capture(planned)
        } else {
            self.commit_observed(planned, &[], Vec::new())
        }
    }

    /// Enables or disables capture-group staging for [`Store::commit`].
    /// Callers MUST follow a `set_capture_group_mode(true)` section with
    /// `set_capture_group_mode(false)` and [`Store::flush_group_commit`]
    /// before acknowledging deliveries.
    pub fn set_capture_group_mode(&mut self, enabled: bool) {
        self.in_capture_group = enabled;
    }

    /// Stages a non-materializing capture transaction into the current group
    /// commit without syncing the WAL immediately (when `[storage].fsync = "batch"`).
    /// Sequential captures in the same group plan against the updated working
    /// timeline without cloning `Timeline`; call [`Store::flush_group_commit`]
    /// to run the single shared durability barrier before acknowledging
    /// deliveries. Non-eligible or `fsync = "always"` plans flush any prior
    /// group first and commit synchronously.
    pub fn commit_deferred_capture(&mut self, planned: Planned) -> Result<ExecReport, StoreError> {
        let eligible = self.config.storage.fsync != "always"
            && planned.plan.kind == TxnKind::Capture
            && planned.plan.writes.is_empty()
            && planned.plan.dirs.is_empty();
        if !eligible {
            // Bypass group dispatch: commit_observed flushes the prefix and
            // executes synchronously even while the caller is still batching.
            return self.commit_observed(planned, &[], Vec::new());
        }
        // Enforce the limits at the shared staging boundary. A watcher,
        // FUSE delivery or View sync can each exceed a configured group.
        let payload_bytes = planned.sheets.iter().map(|sheet| match &sheet.payload {
            SheetPayload::Whole { size, .. } => *size,
            SheetPayload::TextOps(ops) => ops.iter().map(|op| match op {
                sheaf_core::sheet::PosOp::Insert { bytes, .. } => bytes.len() as u64,
                sheaf_core::sheet::PosOp::Delete { .. } => 0,
            }).sum(),
            SheetPayload::Meta { .. } => 0,
        }).sum::<u64>();
        if self.group_pending_txns > 0
            && (self.group_pending_txns >= self.config.storage.max_group_events as u64
                || self.group_pending_bytes.saturating_add(payload_bytes) > self.config.storage.max_group_bytes)
        {
            self.flush_group_commit()?;
        }
        let records: Vec<Record> = planned.records().into_iter().map(record_of).collect();
        match self.executor.append_single_frame_capture_unsynced(
            &planned.plan,
            &records,
            &planned.blobs,
        ) {
            Ok(Some(report)) => {
                if let Err(err) = self.timeline.commit_planned(planned, &self.blobs) {
                    // The frame is already staged. Do not let the caller's
                    // final barrier publish it after rolling the timeline back.
                    self.executor.poison_wal();
                    self.rollback_unflushed_timeline();
                    return Err(err.into());
                }
                self.group_pending_txns += 1;
                self.group_pending_bytes += payload_bytes;
                Ok(report)
            }
            Ok(None) => self.commit_observed(planned, &[], Vec::new()),
            Err(err) => {
                if self.executor.wal_is_poisoned() {
                    self.rollback_unflushed_timeline();
                }
                Err(err.into())
            }
        }
    }

    /// Number of capture transactions currently staged awaiting a group-commit
    /// durability barrier.
    pub fn pending_group_txns(&self) -> u64 {
        self.group_pending_txns
    }

    /// Flushes all staged group-commit capture transactions through one WAL
    /// segment fsync + one `HIGHWATER` acknowledgement. On I/O failure,
    /// reconstructs the in-memory timeline back to the last durably published
    /// `self.records` so unacknowledged speculative state never leaks.
    pub fn flush_group_commit(&mut self) -> Result<u64, StoreError> {
        if self.executor.wal_is_poisoned() {
            return Err(StoreError::Wal(WalError::Poisoned));
        }
        let count = self.group_pending_txns;
        if count == 0 && !self.executor.wal_has_pending_sync() {
            return Ok(0);
        }
        match self.executor.sync_wal(count) {
            Ok(()) => {
                self.records
                    .extend(self.executor.take_published_records());
                self.group_pending_txns = 0;
                self.group_pending_bytes = 0;
                Ok(count)
            }
            Err(err) => {
                self.rollback_unflushed_timeline();
                Err(err.into())
            }
        }
    }

    /// Rebuilds the in-memory `Timeline` from `self.records` (the last durably
    /// acknowledged WAL state) if a group-commit sync fails.
    fn rollback_unflushed_timeline(&mut self) {
        self.group_pending_txns = 0;
        self.group_pending_bytes = 0;
        let mut fresh = Timeline::new();
        if let Ok(actor_records) = actors::load(&*self.fs, &self.sheaf) {
            let _ = actors::restore(&mut fresh, &actor_records);
        }
        let mut obs = ObservationLog::default();
        if replay(&mut fresh, &self.records, &self.blobs, &mut obs).is_ok() {
            self.recovery_actor = fresh.intern_actor("recovery");
            self.timeline = fresh;
            self.observations = obs;
        }
    }

    /// Point-in-time snapshot of WAL, `HIGHWATER`, blob, and transaction I/O counters.
    pub fn io_stats(&self) -> StoreIoSnapshot {
        self.metrics.snapshot()
    }

    /// Shared handle to this store's atomic I/O counters.
    pub fn io_metrics(&self) -> Arc<StoreIoMetrics> {
        Arc::clone(&self.metrics)
    }

    /// Executes `planned` together with `extras` and `Consume` records in one
    /// transaction.
    ///
    /// The records ride the same WAL batch as the plan's records: `extras`
    /// (a rewind's abandoned-state [`Record::Branch`], an archived historical
    /// Sheet, the initial [`Record::Import`] marker) are appended after the
    /// planned Sheet/DirOp records so their allocated ids do not shift, and
    /// the `Consume` records take effect at this transaction's durable
    /// `TxnCommit` (§3.9). On success the consumed observations leave the
    /// GC-root set.
    ///
    /// The published-record delta is drained into the live cache whether the
    /// transaction completed or failed: a failed partial txn still left its
    /// `TxnBegin` and early records durable, and the cache must mirror the
    /// WAL. The timeline is applied only on success.
    pub(crate) fn commit_observed(
        &mut self,
        planned: Planned,
        consumes: &[(Lsn, ConsumeBy)],
        mut extras: Vec<Record>,
    ) -> Result<ExecReport, StoreError> {
        self.flush_group_commit()?;
        // §5.1: a rewind abandons its pre-rewind state. Retain it as a branch
        // named `tip-<state_lsn>` in the SAME transaction, appended after the
        // planned records so their ids do not shift. An existing tip stays
        // retained when editing after the rewind.
        if planned.plan.kind == TxnKind::Rewind {
            let name = format!("tip-{}", self.timeline.last_lsn());
            if !self.timeline.branches().contains_key(&name) {
                let branch = self.timeline.branch_snapshot(planned.plan.view, name)?;
                extras.push(Record::Branch { branch });
            }
        }
        let mut records: Vec<Record> = planned.records().into_iter().map(record_of).collect();
        let planned_len = records.len();
        records.extend(extras);
        for (obs, by) in consumes {
            records.push(Record::Consume {
                obs: *obs,
                by: by.clone(),
            });
        }
        let result = self.executor.execute(
            &planned.plan,
            &records,
            &planned.blobs,
            &mut self.observations,
        );
        // Published rows are durable whether the transaction completed or
        // not; the live cache mirrors the WAL even after a failed partial txn.
        self.records
            .extend(self.executor.take_published_records());
        let report = result?;
        self.timeline.commit_planned(planned, &self.blobs)?;
        for record in records.iter().skip(planned_len) {
            match record {
                Record::Sheet(sheet) => self.timeline.apply_sheet(sheet.clone(), &self.blobs)?,
                Record::Branch { branch } => self.timeline.apply_branch(branch.clone())?,
                Record::OpGroup { group, sheets } => {
                    self.timeline.apply_op_group(*group, sheets.clone())?
                }
                _ => {}
            }
        }
        for (obs, by) in consumes {
            self.observations
                .pending_consume(report.txn, *obs, by.clone());
        }
        self.observations.commit(report.txn);
        Ok(report)
    }

    /// Confirms an OpGroup (Phase 2, §4.4): allocates the group id from a
    /// new [`Record::OpGroup`]'s Lsn, publishes it, then applies the
    /// authoritative membership to the timeline.
    ///
    /// The group becomes actionable only after the confirmed record; replay
    /// and the live [`Store::records`] cache reflect it like every other
    /// committed write. Sheets that do not exist in the timeline refuse the
    /// confirmation before anything is published, so a durable record never
    /// names a sheet replay cannot resolve.
    pub fn confirm_op_group(&mut self, sheets: Vec<SheetId>) -> Result<OpGroupId, StoreError> {
        self.flush_group_commit()?;
        for &sheet in &sheets {
            if self.timeline.sheet_file(sheet).is_none() {
                return Err(StoreError::Timeline(TimelineError::UnknownSheet(sheet)));
            }
        }
        let group = self.next_lsn();
        self.executor
            .publish(&[Record::OpGroup { group, sheets: sheets.clone() }])?;
        self.records
            .extend(self.executor.take_published_records());
        self.timeline.apply_op_group(group, sheets)?;
        Ok(group)
    }

    /// Explicitly consumes an observation with a chosen `by` form (§3.9).
    ///
    /// Used by the daemon/doctor once an observation's image is durably
    /// represented; the consumption is a transaction whose `TxnCommit` makes it
    /// effective. A no-op if already consumed.
    pub fn consume_observation(&mut self, obs: Lsn, by: ConsumeBy) -> Result<(), StoreError> {
        if self.observations.is_consumed(obs) {
            return Ok(());
        }
        let planned = Planned::empty(self.next_lsn(), TxnKind::Capture, 0);
        self.commit_observed(planned, &[(obs, by)], Vec::new())?;
        Ok(())
    }

    /// Interns `name` durably, returning its [`ActorId`].
    ///
    /// The registry metadata is persisted *before* the in-memory intern, so an
    /// infallible-in-memory intern can never hide a failed durable write: if
    /// the write fails, the error propagates and the timeline is unchanged.
    /// Idempotent for a name already known.
    pub fn intern_actor(&mut self, name: &str) -> Result<ActorId, StoreError> {
        if let Some(id) = self.timeline.actors().id(name) {
            return Ok(id);
        }
        // The id `Timeline::intern_actor` will assign (dense insertion order).
        let new_id = actors::next_id(&self.timeline);
        let mut registry = actors::collect(&self.timeline);
        registry.push(ActorRecord {
            id: new_id,
            name: name.to_owned(),
        });
        actors::save(&*self.fs, &self.sheaf, &registry)?;
        let id = self.timeline.intern_actor(name);
        debug_assert_eq!(id, new_id, "registry ids are dense insertion order");
        Ok(id)
    }

    /// Registers a session's actor binding (in-memory; sessions are
    /// per-connection and not persisted, §4.6).
    pub fn register_session(&mut self, session: SessionKey, actor: ActorId) {
        self.timeline.register_session(session, actor);
    }

    /// The actor a session is bound to, if any.
    pub fn session_actor(&self, session: &SessionKey) -> Option<ActorId> {
        self.timeline.session_actor(session)
    }

    /// The name of an actor id, if known.
    pub fn actor_name(&self, id: ActorId) -> Option<&str> {
        self.timeline.actors().name(id)
    }

    /// Stamps a named chapter boundary at the next Lsn (§3.8.3).
    ///
    /// Appends and publishes a `Chapter` record, then applies it to the
    /// timeline. The chapter id is its Lsn, matching the id-is-Lsn convention.
    pub fn stamp_chapter(&mut self, label: &str, scope: ActorScope) -> Result<Chapter, StoreError> {
        self.stamp_chapter_opts(0, label, scope, false)
    }

    /// Stamps a named chapter boundary with explicit view, scope, and pin state.
    pub fn stamp_chapter_opts(
        &mut self,
        view_id: ViewId,
        label: &str,
        scope: ActorScope,
        pinned: bool,
    ) -> Result<Chapter, StoreError> {
        self.stamp_chapter_full(view_id, label, scope, pinned, None, None, BTreeMap::new())
    }

    /// Stamps a named chapter boundary with optional historical `at_lsn`,
    /// `external_ref`, and `metadata` annotation.
    ///
    /// When `at_lsn` is `Some(target)`, validates before writing any WAL
    /// bytes that `target <= timeline.last_lsn()`, does not split a committed
    /// transaction mid-batch, and has not expired due to compaction/re-genesis.
    /// When `external_ref.is_some()` or `!metadata.is_empty()`, publishes the
    /// `Chapter` and its `Record::Annotation` atomically in a single WAL batch.
    #[allow(clippy::too_many_arguments)]
    pub fn stamp_chapter_full(
        &mut self,
        view_id: ViewId,
        label: &str,
        scope: ActorScope,
        pinned: bool,
        at_lsn: Option<Lsn>,
        external_ref: Option<String>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Chapter, StoreError> {
        self.flush_group_commit()?;
        if let Some(target) = at_lsn {
            let last_lsn = self.timeline.last_lsn();
            if target > last_lsn {
                return Err(StoreError::InvalidChapterLsn {
                    at_lsn: target,
                    reason: format!("target Lsn {target} exceeds timeline last_lsn {last_lsn}"),
                });
            }
            let mut current_txn: Option<TxnId> = None;
            let mut txn_hi: BTreeMap<TxnId, Lsn> = BTreeMap::new();
            let mut committed: Vec<(TxnId, Lsn)> = Vec::new();
            for entry in &self.records {
                match &entry.record {
                    Record::TxnBegin(plan) => {
                        txn_hi.insert(plan.id, 0);
                        current_txn = Some(plan.id);
                    }
                    Record::Sheet(_) | Record::DirOp(_) => {
                        if let Some(txn) = current_txn {
                            if let Some(hi) = txn_hi.get_mut(&txn) {
                                *hi = (*hi).max(entry.lsn);
                            }
                        }
                    }
                    Record::TxnCommit { txn, .. } => {
                        if let Some(hi) = txn_hi.remove(txn) {
                            if hi > 0 {
                                committed.push((*txn, hi));
                            }
                        }
                        if current_txn == Some(*txn) {
                            current_txn = None;
                        }
                    }
                    Record::Repair { .. } => {
                        current_txn = None;
                    }
                    _ => {}
                }
            }
            for (plan_id, hi) in committed {
                if plan_id <= target && target < hi {
                    return Err(StoreError::InvalidChapterLsn {
                        at_lsn: target,
                        reason: format!(
                            "target Lsn {target} falls mid-transaction inside {plan_id}..{hi}"
                        ),
                    });
                }
            }
            // Validate view existence and retention before any WAL publish.
            self.timeline.dir_mask_at(view_id, target)?;
            for file in self.timeline.file_ids() {
                self.timeline.mask_at(view_id, file, target)?;
            }
        } else {
            self.timeline.dir_mask(view_id)?;
        }

        let wal_lsn = self.next_lsn();
        let chapter = Chapter {
            id: wal_lsn,
            view_id,
            label: label.to_owned(),
            scope,
            lsn: at_lsn.unwrap_or(wal_lsn),
            pinned,
        };
        let mut batch = vec![Record::Chapter(chapter.clone())];
        if external_ref.is_some() || !metadata.is_empty() {
            batch.push(Record::Annotation(AnnotationRecord {
                target: AnnotationTarget::Chapter(chapter.id),
                external_ref,
                metadata,
            }));
        }
        self.publish_metadata_batch(&batch)?;
        Ok(chapter)
    }

    /// Creates or updates a named branch snapshot at `at_lsn` (or current state if `None`).
    pub fn create_branch(
        &mut self,
        view_id: ViewId,
        name: &str,
        at_lsn: Option<Lsn>,
    ) -> Result<sheaf_core::metadata::Branch, StoreError> {
        let branch = match at_lsn {
            Some(lsn) => self.timeline.branch_snapshot_at(view_id, name.to_owned(), lsn)?,
            None => self.timeline.branch_snapshot(view_id, name.to_owned())?,
        };
        self.flush_group_commit()?;
        self.executor
            .publish(&[Record::Branch {
                branch: branch.clone(),
            }])?;
        self.records
            .extend(self.executor.take_published_records());
        self.timeline.apply_branch(branch.clone())?;
        Ok(branch)
    }

    /// Renames an existing branch atomically (one WAL batch: new Branch + BranchDelete).
    pub fn rename_branch(
        &mut self,
        from: &str,
        to: &str,
    ) -> Result<Option<sheaf_core::metadata::Branch>, StoreError> {
        let Some(mut branch) = self.timeline.branches().get(from).cloned() else {
            return Ok(None);
        };
        branch.name = to.to_owned();
        self.flush_group_commit()?;
        self.executor.publish(&[
            Record::Branch {
                branch: branch.clone(),
            },
            Record::BranchDelete {
                name: from.to_owned(),
            },
        ])?;
        self.records
            .extend(self.executor.take_published_records());
        self.timeline.apply_branch(branch.clone())?;
        self.timeline.apply_branch_delete(from);
        Ok(Some(branch))
    }

    /// Deletes a named branch. Returns `true` if the branch existed.
    pub fn delete_branch(&mut self, name: &str) -> Result<bool, StoreError> {
        if !self.timeline.branches().contains_key(name) {
            return Ok(false);
        }
        self.flush_group_commit()?;
        self.executor.publish(&[Record::BranchDelete {
            name: name.to_owned(),
        }])?;
        self.records
            .extend(self.executor.take_published_records());
        Ok(self.timeline.apply_branch_delete(name))
    }

    /// Publishes an atomic batch of metadata records and updates the live
    /// timeline/records cache. Returns the first assigned WAL Lsn.
    pub fn publish_metadata_batch(&mut self, records: &[Record]) -> Result<Lsn, StoreError> {
        if records.is_empty() {
            return Err(StoreError::Wal(WalError::EmptyBatch));
        }
        self.flush_group_commit()?;
        let first_lsn = self.next_lsn();
        let res = self.executor.publish(records);
        let published = self.executor.take_published_records();
        self.records.extend(published.iter().cloned());
        res?;
        for entry in &published {
            apply_metadata_record(&mut self.timeline, entry.lsn, &entry.record)?;
        }
        Ok(first_lsn)
    }

    /// Publishes a standalone metadata record (ViewSpawn, ViewDrop, CommitFrame,
    /// Annotation, etc.) and updates the live timeline/records cache. Returns its
    /// assigned Lsn.
    pub fn publish_metadata(&mut self, record: Record) -> Result<Lsn, StoreError> {
        self.publish_metadata_batch(&[record])
    }

    /// Runs retention (re-genesis) and garbage collection (§3.8.3, §3.8.4).
    ///
    /// When `dry_run` is true, computes every eligible re-genesis, every
    /// dropped sheet (redos that would become impossible), and every pinned
    /// chapter that blocks retention, without modifying disk or timeline.
    pub fn gc(
        &mut self,
        dry_run: bool,
        horizon_days_override: Option<u64>,
        now_ns: u64,
    ) -> Result<GcReport, StoreError> {
        let horizon_days = horizon_days_override.or(self.config.retention.horizon_days);
        let pinned_chapters: Vec<PinnedChapterInfo> = self
            .timeline
            .chapters()
            .iter()
            .filter(|ch| ch.pinned)
            .map(|ch| PinnedChapterInfo {
                id: ch.id,
                label: ch.label.clone(),
                lsn: ch.lsn,
            })
            .collect();

        let mut file_reports = Vec::new();
        let mut total_dropped_sheets = 0usize;
        let mut total_horizon_sheets = 0usize;
        let mut regeneses_applied = 0usize;

        let horizon_lsn = if let Some(days) = horizon_days {
            if days == 0 {
                Some(self.timeline.last_lsn())
            } else {
                let cutoff = now_ns.saturating_sub(days.saturating_mul(86_400_000_000_000));
                let mut max_old: Lsn = 0;
                for file in self.timeline.file_ids() {
                    if let Some(dag) = self.timeline.file_dag(file) {
                        for sheet in dag.iter() {
                            if sheet.timestamp_ns > 0 && sheet.timestamp_ns <= cutoff {
                                max_old = max_old.max(sheet.id);
                            }
                        }
                    }
                }
                Some(max_old)
            }
        } else {
            None
        };

        if let Some(h_lsn) = horizon_lsn {
            if h_lsn > 0 {
                let files: Vec<FileId> = self.timeline.file_ids().collect();
                let paths_now = self.timeline.path_state(0)?;
                for file in files {
                    let path = paths_now.path_of(file).map(|p| p.as_str().to_owned());
                    let ctx = self.plan_ctx().with_timestamp(now_ns);
                    match self.timeline.plan_regenesis(file, h_lsn, &ctx) {
                        Ok(planned) => {
                            if let Some(ref reg) = planned.regenesis {
                                let horizon_count = reg.horizon.len() as usize;
                                let dropped_ids: Vec<SheetId> = reg.dropped.iter().collect();
                                total_horizon_sheets += horizon_count;
                                total_dropped_sheets += dropped_ids.len();
                                if !dry_run {
                                    self.commit(planned)?;
                                    regeneses_applied += 1;
                                }
                                file_reports.push(GcFileReport {
                                    file_id: file,
                                    path,
                                    horizon_sheets: horizon_count,
                                    dropped_sheets: dropped_ids,
                                    status: if dry_run { "would_regenesis" } else { "regenesed" }
                                        .to_owned(),
                                    reason: None,
                                });
                            }
                        }
                        Err(err) => {
                            file_reports.push(GcFileReport {
                                file_id: file,
                                path,
                                horizon_sheets: 0,
                                dropped_sheets: Vec::new(),
                                status: "skipped".to_owned(),
                                reason: Some(err.to_string()),
                            });
                        }
                    }
                }
            }
        }

        // Collect reachable blobs across the timeline & GC roots, and inspect
        // existing blobs on disk.
        let reachable = self.reachable_blobs();
        let blobs_dir = self.gen_dir.join("blobs");
        let mut unreachable_blobs = Vec::new();
        if let Ok(shards) = self.fs.read_dir(&blobs_dir) {
            for shard in shards {
                if !shard.is_dir() {
                    continue;
                }
                if let Ok(entries) = self.fs.read_dir(&shard) {
                    for entry in entries {
                        let Some(name) = entry.file_name().and_then(|n| n.to_str()) else {
                            continue;
                        };
                        if name.starts_with(".tmp-") || name.len() != 64 {
                            continue;
                        }
                        if !reachable.contains(name) {
                            unreachable_blobs.push(entry);
                        }
                    }
                }
            }
        }

        let mut blobs_removed = 0usize;
        let mut snapshot_lsn = None;
        let mut segments_removed = 0usize;

        if !dry_run {
            let roots = self.gc_roots();
            // Quiescent snapshot (§3.8.4): only when no pending intent exists.
            if roots.pending_txns.is_empty() && !self.records.is_empty() {
                let covered = self.timeline.last_lsn();
                let wal_dir = self.gen_dir.join("wal");
                let extras = SnapshotExtras {
                    receipts: ReceiptLog::open(self.fs.clone(), &self.sheaf)
                        .receipts()
                        .unwrap_or_default(),
                    uncertainty: roots.uncertainty,
                    actors: actors::collect(&self.timeline),
                };
                Snapshot::write(&self.fs, &wal_dir, covered, &self.records, &extras)?;
                snapshot_lsn = Some(covered);

                // Remove WAL segments wholly covered by the snapshot (never the newest segment).
                if let Ok((_, info)) = WalReader::open_at(
                    self.fs.clone(),
                    &wal_dir,
                    self.config.wal_options(),
                    self.generation.suffix_start_lsn,
                ) {
                    let max_seq = info.segments.iter().map(|s| s.seq).max();
                    for seg in &info.segments {
                        if Some(seg.seq) == max_seq {
                            continue;
                        }
                        if seg.last_lsn.is_some_and(|last| last <= covered) {
                            let seg_path = wal_dir.join(format!("{:016}.log", seg.seq));
                            if self.fs.remove_file_durable(&seg_path).is_ok() {
                                segments_removed += 1;
                            }
                        }
                    }
                }
            }

            // Only delete unreachable blobs if no pending txns or unconsumed observations exist.
            if roots.pending_txns.is_empty() && roots.observations.is_empty() {
                for blob_path in &unreachable_blobs {
                    if self.fs.remove_file(blob_path).is_ok() {
                        blobs_removed += 1;
                    }
                }
            }
        }

        Ok(GcReport {
            dry_run,
            horizon_days,
            horizon_lsn,
            pinned_chapters,
            files: file_reports,
            total_horizon_sheets,
            total_dropped_sheets,
            regeneses_applied,
            unreachable_blobs: unreachable_blobs.len(),
            blobs_removed,
            snapshot_lsn,
            segments_removed,
        })
    }

    fn reachable_blobs(&self) -> std::collections::BTreeSet<String> {
        let mut reachable = std::collections::BTreeSet::new();
        for file in self.timeline.file_ids() {
            if let Some(dag) = self.timeline.file_dag(file) {
                for sheet in dag.iter() {
                    if let SheetPayload::Whole { blob, .. } = sheet.payload {
                        reachable.insert(sheaf_core::blob::hash_hex(&blob));
                    }
                }
            }
        }
        // Also retain blobs referenced by any WAL record in the current replay stream
        // (including pending TxnBegin writes, Drift observations, Compact/Regenesis).
        for entry in &self.records {
            match &entry.record {
                Record::Sheet(s) => {
                    if let SheetPayload::Whole { blob, .. } = s.payload {
                        reachable.insert(sheaf_core::blob::hash_hex(&blob));
                    }
                }
                Record::Regenesis { base, .. } => {
                    if let SheetPayload::Whole { blob, .. } = base.payload {
                        reachable.insert(sheaf_core::blob::hash_hex(&blob));
                    }
                }
                Record::Compact { result, .. } => {
                    if let SheetPayload::Whole { blob, .. } = result.payload {
                        reachable.insert(sheaf_core::blob::hash_hex(&blob));
                    }
                }
                Record::TxnBegin(plan) => {
                    for w in &plan.writes {
                        if let Some(ref e) = w.expect {
                            reachable.insert(sheaf_core::blob::hash_hex(&e.blob));
                        }
                        if let Some(ref wr) = w.write {
                            reachable.insert(sheaf_core::blob::hash_hex(&wr.blob));
                        }
                    }
                }
                Record::Drift { image, .. } => {
                    let mut drift_hashes = Vec::new();
                    collect_drift_blobs(image, &mut drift_hashes);
                    for h in drift_hashes {
                        reachable.insert(sheaf_core::blob::hash_hex(&h));
                    }
                }
                _ => {}
            }
        }
        reachable
    }

    /// The read-only integrity sweep behind `sheaf doctor` (§6.2).
    pub fn doctor(&self) -> VerifyReport {
        verify::verify(self.fs.clone(), &self.gen_dir, &self.config.wal_options())
    }

    /// Whether the current generation's WAL is latched `REPAIR_REQUIRED`.
    pub fn repair_latched(&self) -> bool {
        self.fs
            .exists(&self.gen_dir.join("wal").join(REPAIR_REQUIRED))
    }

    /// Whether the current generation's HIGHWATER is damaged (fail-closed).
    pub fn watermark_damaged(&self) -> bool {
        matches!(
            Highwater::open(self.fs.clone(), &self.gen_dir.join("wal")),
            Ok(Watermark::Damaged { .. })
        )
    }

    /// The GC root set (§6.1, §8.3): pending intents, unconsumed observations,
    /// staging artifacts, ingress receipts, the actor registry, and the repair
    /// publication-uncertain interval.
    pub fn gc_roots(&self) -> GcRoots {
        let mut begun: BTreeSet<TxnId> = BTreeSet::new();
        let mut committed: BTreeSet<TxnId> = BTreeSet::new();
        let mut uncertainty: Option<(Lsn, Lsn)> = None;
        for entry in &self.records {
            match &entry.record {
                Record::TxnBegin(plan) => {
                    begun.insert(plan.id);
                }
                Record::TxnCommit { txn, .. } => {
                    committed.insert(*txn);
                }
                Record::Repair {
                    discarded_from,
                    next_lsn,
                } => {
                    uncertainty = Some((*discarded_from, next_lsn.saturating_sub(1)));
                }
                _ => {}
            }
        }
        let pending_txns: Vec<TxnId> = begun.difference(&committed).copied().collect();
        let observations: Vec<Lsn> = self.observations.unconsumed().map(|o| o.id).collect();
        let artifacts = self.staging.inventory().unwrap_or_default();
        let receipts: Vec<(u64, u64)> = ReceiptLog::open(self.fs.clone(), &self.sheaf)
            .receipts()
            .unwrap_or_default()
            .iter()
            .map(IngressReceipt::id)
            .collect();
        let actors = actors::collect(&self.timeline);
        GcRoots {
            pending_txns,
            observations,
            artifacts,
            receipts,
            actors,
            uncertainty,
        }
    }

    /// The preserved orphan staging archives under `.sheaf/ingress/orphans/`
    /// (§3.9 startup): every orphan byte of a crashed attempt whose txn
    /// never became durable, retained and recoverable until explicit
    /// consumption. This is the discovery seam for the host's recover UI.
    pub fn orphan_archives(&self) -> Result<Vec<OrphanArchive>, StagingError> {
        self.staging.orphan_archives()
    }

    /// Captures every View-0 worktree path whose content differs from its
    /// projection with `actor = recovery` (§3.9 startup reconciliation, I2).
    ///
    /// The bytes are never overwritten: the planned write already matches the
    /// observed content, so the executor skips it and only the records and
    /// mask transitions are new.
    fn reconcile(&mut self) -> Result<(), StoreError> {
        let paths = self.timeline.path_state(0)?;
        let mut mismatched: Vec<RelPath> = Vec::new();
        for (file, entry) in paths.iter() {
            if entry.entry != EntryKind::File {
                continue;
            }
            let path = entry.path.clone();
            if self.path_differs(file, &path)? {
                mismatched.push(path);
            }
        }
        for path in mismatched {
            self.capture_recovery(&path)?;
        }
        Ok(())
    }

    /// `true` when the path's observed image is not the projection.
    fn path_differs(&self, file: FileId, path: &RelPath) -> Result<bool, StoreError> {
        let projected = self.timeline.project(0, file, &self.blobs)?;
        let expect = projected.as_ref().map(image_of);
        let observed = self.worktree.image(path)?;
        Ok(!matches(observed.as_ref(), expect.as_ref()))
    }

    fn capture_recovery(&mut self, path: &RelPath) -> Result<(), StoreError> {
        let observed = self.worktree.image(path)?;
        let planned = {
            let ctx = self.plan_ctx().with_actor(self.recovery_actor);
            match observed {
                Some(ObservedImage::File { .. } | ObservedImage::Symlink { .. }) => {
                    let mut bytes = read_observed(&*self.fs, &self.root, path)?.ok_or_else(|| {
                        StoreError::Worktree(WorktreeError::Unsupported { path: path.clone() })
                    })?;
                    let symlink = observed
                        .map(|image| matches!(image, ObservedImage::Symlink { .. }))
                        .unwrap_or(false);
                    if !symlink && self.gen_dir.join("rules").exists() {
                        let rules = crate::purge::RedactionRuleSet::load(&self.gen_dir);
                        rules.apply(&mut bytes);
                    }
                    let mode = observed.map(ObservedImage::mode).unwrap_or(0o644);
                    self.timeline.plan_capture(
                        0,
                        path,
                        &bytes,
                        symlink,
                        mode,
                        self.recovery_actor,
                        None,
                        None,
                        &ctx,
                    )?
                }
                None => self.timeline.plan_unlink(0, path, &ctx)?,
                Some(ObservedImage::Dir { .. }) => self.timeline.plan_unlink(0, path, &ctx)?,
            }
        };
        // The capture reports bytes the worktree already holds, so it emits
        // no MaterializeStep. A Dir stays on disk untracked (I2).
        self.commit(planned)?;
        Ok(())
    }

    /// Drains every *unconsumed* durable observation (§3.9), in one
    /// transaction:
    ///
    /// * the exact observed image already equals the retained projection at
    ///   its step's tracked path (or the observation is an absence, which
    ///   carries no bytes to preserve): consumed via `Consume { by: Existing }`;
    /// * newer bytes are live (or the image is a tree manifest): the exact
    ///   observed File/Symlink/Tree manifest is archived as historical
    ///   `Whole` Sheet(s), OFF — never materialized over the current tree —
    ///   and consumed via `Consume { by: Sheet }` in the SAME commit.
    ///
    /// Every directory manifest entry is preserved (each file/symlink entry
    /// becomes a durable `Whole` Sheet), and consumption is atomic: all
    /// archives and consumes ride one `TxnBegin`/`TxnCommit` batch whose
    /// `TxnCommit` makes the consumption effective. An observation whose file
    /// cannot be resolved at all is retained as a GC root — the only case
    /// where retention is honest.
    fn drain_observations(&mut self) -> Result<(), StoreError> {
        let mut plans: BTreeMap<TxnId, TxnPlan> = BTreeMap::new();
        for entry in &self.records {
            if let Record::TxnBegin(plan) = &entry.record {
                plans.insert(plan.id, plan.clone());
            }
        }
        let rules = self.classify_rules();
        let mut consumes: Vec<(Lsn, DrainConsume)> = Vec::new();
        let mut archives: Vec<Record> = Vec::new();
        for observation in self.observations.unconsumed() {
            let observation = observation.clone();
            let Some(plan) = plans.get(&observation.txn) else {
                continue;
            };
            let Some(path) = step_path(plan, observation.step) else {
                continue;
            };
            let Some(file) = self.resolve_observation_file(&observation, plan, &path) else {
                // Unresolvable: retain as a GC root (never lose an image).
                continue;
            };
            // An absence carries no bytes to preserve; the current retained
            // state represents it.
            if matches!(observation.image, DriftImage::Absent) {
                let mask = self.timeline.mask(0, file)?;
                consumes.push((
                    observation.id,
                    DrainConsume::Existing { file, mask },
                ));
                continue;
            }
            let projected = self.timeline.project(0, file, &self.blobs)?;
            let expect = projected.as_ref().map(image_of);
            let observed = drift_image_as_file(&observation.image);
            if matches_file_image(observed.as_ref(), expect.as_ref()) {
                let mask = self.timeline.mask(0, file)?;
                consumes.push((
                    observation.id,
                    DrainConsume::Existing { file, mask },
                ));
                continue;
            }
            // Mismatch (or a tree manifest): archive the exact observed image
            // as historical Whole Sheet(s), OFF, without materializing.
            let first = archive_observation_records(
                &self.blobs,
                &observation.image,
                file,
                &path,
                self.recovery_actor,
                now_nanos(),
                &rules,
                &mut archives,
            )?;
            consumes.push((observation.id, DrainConsume::Archived { first }));
        }
        if consumes.is_empty() {
            return Ok(());
        }
        // The batch is TxnBegin, the (empty) planned records, then the
        // archives, then the consumes: archive Sheets take consecutive Lsns
        // from the first record position.
        let planned = Planned::empty(self.next_lsn(), TxnKind::Capture, 0);
        let base = planned.plan.id + 1;
        for (index, record) in archives.iter_mut().enumerate() {
            if let Record::Sheet(sheet) = record {
                sheet.id = base + index as u64;
            }
        }
        let consumes: Vec<(Lsn, ConsumeBy)> = consumes
            .into_iter()
            .map(|(obs, plan)| {
                let by = match plan {
                    DrainConsume::Existing { file, mask } => ConsumeBy::Existing { file, mask },
                    DrainConsume::Archived { first } => ConsumeBy::Sheet(base + first as u64),
                };
                (obs, by)
            })
            .collect();
        self.commit_observed(planned, &consumes, archives)?;
        Ok(())
    }

    /// The FileId an observation's image belongs to: the path's current
    /// owner, else the FileId of a DirOp in the observation's own transaction
    /// that named the path, else the single FilePlan of that transaction.
    fn resolve_observation_file(
        &self,
        observation: &Observation,
        plan: &TxnPlan,
        path: &RelPath,
    ) -> Option<FileId> {
        if let Some(file) = self.file_id_at(path) {
            return Some(file);
        }
        let mut in_txn = false;
        for entry in &self.records {
            match &entry.record {
                Record::TxnBegin(begin) if begin.id == observation.txn => in_txn = true,
                Record::TxnCommit { txn, .. } if *txn == observation.txn => in_txn = false,
                Record::DirOp(op) if in_txn => {
                    let named = match &op.kind {
                        DirOpKind::Link {
                            path: op_path, ..
                        } => op_path == path,
                        DirOpKind::Move { from, to } => from == path || to == path,
                        DirOpKind::Unlink => false,
                    };
                    if named {
                        return Some(op.file_id);
                    }
                }
                _ => {}
            }
        }
        if plan.files.len() == 1 {
            return Some(plan.files[0].file);
        }
        None
    }

    /// The tracked file id at `path`, if the path is a tracked regular file.
    fn file_id_at(&self, path: &RelPath) -> Option<FileId> {
        self.timeline.path_state(0).ok()?.owner(path)
    }
}

/// How a drained observation is consumed (`drain_observations` builds the
/// final `ConsumeBy` once the batch layout is known).
enum DrainConsume {
    /// The image already equals a retained projection (or is an absence).
    Existing { file: FileId, mask: Mask },
    /// The image was archived as historical Whole Sheet(s); `first` is the
    /// index of the first archived Sheet in the batch's record list.
    Archived { first: usize },
}

/// The durable GC root set of a store (§6.1, §8.3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcRoots {
    /// `TxnBegin` ids with no matching `TxnCommit` (pending intents).
    pub pending_txns: Vec<TxnId>,
    /// Unconsumed `Drift` observation ids.
    pub observations: Vec<Lsn>,
    /// Unmatched staging artifacts retained after repair.
    pub artifacts: Vec<RecoveryArtifact>,
    /// Committed ingress receipt ids `(cut_id, seq)` retained until their
    /// directory-fsynced unlink (§8.3).
    pub receipts: Vec<(u64, u64)>,
    /// The durable actor registry.
    pub actors: Vec<ActorRecord>,
    /// The repair publication-uncertain interval `(discarded_from, bound]`.
    pub uncertainty: Option<(Lsn, Lsn)>,
}

/// A read-only store facade: never repairs, truncates, recovers, reconciles,
/// or materializes. Backs daemon load and inspection.
pub struct ReadOnlyStore {
    fs: Arc<dyn Fs>,
    root: PathBuf,
    sheaf: PathBuf,
    gen_dir: PathBuf,
    generation: GenerationHeader,
    format_version: FormatVersion,
    profile: StoreProfile,
    store_id: u64,
    blobs: BlobStore,
    timeline: Timeline,
    observations: ObservationLog,
    records: Vec<crate::wal::WalRecord>,
    config: StoreConfig,
}

impl std::fmt::Debug for ReadOnlyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadOnlyStore")
            .field("root", &self.root)
            .field("generation", &self.generation.id)
            .field("records", &self.records.len())
            .finish()
    }
}

impl ReadOnlyStore {
    fn open(fs: Arc<dyn Fs>, root: impl Into<PathBuf>) -> Result<ReadOnlyStore, StoreError> {
        let root = root.into();
        let opened = open_store_format(&*fs, &root)?;
        let sheaf = root.join(SHEAF_DIR);
        let config = StoreConfig::load(&*fs, &sheaf)?;
        let options = config.wal_options();
        let (gen_dir, generation) = generation::resolve_current(&fs, &sheaf)?;
        let wal_dir = gen_dir.join("wal");
        let store_id = load_or_create_store_id_read(&*fs, &sheaf);
        let blobs = BlobStore::open(fs.clone(), gen_dir.join("blobs"));

        // Read-only scan: no writer, so no torn-tail repair or truncation.
        // Stop at the durably acknowledged HIGHWATER boundary so in-flight
        // group-commit frames never leak into read-only views.
        let (reader, _) =
            WalReader::open_at(fs.clone(), &wal_dir, options, generation.suffix_start_lsn)?;
        let outcome = reader.read_acknowledged();
        if let Some(error) = outcome.error {
            return Err(error.into());
        }
        let wal_records = outcome.records;
        let records = replay_base(&fs, &wal_dir, &wal_records, generation.suffix_start_lsn)?;

        let mut timeline = Timeline::new();
        let actor_records = actors::load(&*fs, &sheaf)?;
        actors::restore(&mut timeline, &actor_records)?;
        let mut observations = ObservationLog::default();
        replay(&mut timeline, &records, &blobs, &mut observations)?;

        Ok(ReadOnlyStore {
            fs,
            root,
            sheaf,
            gen_dir,
            generation,
            format_version: opened.version,
            profile: opened.profile,
            store_id,
            blobs,
            timeline,
            observations,
            records,
            config,
        })
    }

    pub fn timeline(&self) -> &Timeline {
        &self.timeline
    }

    /// Evicts cold in-memory `FugueTree`s in LRU order so at most
    /// `max_resident` remain cached. Returns the number of evicted trees.
    pub fn evict_cold_trees(&mut self, max_resident: usize) -> usize {
        self.timeline.evict_cold_trees(max_resident)
    }

    /// Number of files that currently have a resident `FugueTree` in memory.
    pub fn resident_tree_count(&self) -> usize {
        self.timeline.resident_tree_count()
    }
    pub fn blobs(&self) -> &BlobStore {
        &self.blobs
    }
    pub fn records(&self) -> &[crate::wal::WalRecord] {
        &self.records
    }
    pub fn observations(&self) -> &ObservationLog {
        &self.observations
    }
    pub fn generation(&self) -> &GenerationHeader {
        &self.generation
    }
    pub fn format_version(&self) -> FormatVersion {
        self.format_version
    }
    pub fn profile(&self) -> StoreProfile {
        self.profile
    }
    pub fn store_id(&self) -> u64 {
        self.store_id
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn sheaf_dir(&self) -> &Path {
        &self.sheaf
    }
    pub fn gen_dir(&self) -> &Path {
        &self.gen_dir
    }
    pub fn config(&self) -> &StoreConfig {
        &self.config
    }
    pub fn doctor(&self) -> VerifyReport {
        verify::verify(self.fs.clone(), &self.gen_dir, &self.config.wal_options())
    }
    pub fn repair_latched(&self) -> bool {
        self.fs
            .exists(&self.gen_dir.join("wal").join(REPAIR_REQUIRED))
    }

    /// The preserved orphan staging archives under `.sheaf/ingress/orphans/`
    /// (§3.9): retained and recoverable until explicit consumption. A
    /// read-only open never preserves or consumes them.
    pub fn orphan_archives(&self) -> Result<Vec<OrphanArchive>, StagingError> {
        Staging::new(self.fs.clone(), self.root.clone()).orphan_archives()
    }
}

/// The outcome of [`Store::gc`] (§3.8.3, §3.8.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcReport {
    pub dry_run: bool,
    pub horizon_days: Option<u64>,
    pub horizon_lsn: Option<Lsn>,
    pub pinned_chapters: Vec<PinnedChapterInfo>,
    pub files: Vec<GcFileReport>,
    pub total_horizon_sheets: usize,
    pub total_dropped_sheets: usize,
    pub regeneses_applied: usize,
    pub unreachable_blobs: usize,
    pub blobs_removed: usize,
    pub snapshot_lsn: Option<Lsn>,
    pub segments_removed: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinnedChapterInfo {
    pub id: u64,
    pub label: String,
    pub lsn: Lsn,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcFileReport {
    pub file_id: FileId,
    pub path: Option<String>,
    pub horizon_sheets: usize,
    pub dropped_sheets: Vec<SheetId>,
    pub status: String,
    pub reason: Option<String>,
}

/// The outcome of an explicit [`Store::repair`] (§6.1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairReport {
    /// The generation that was latched and is being superseded.
    pub old_generation: u64,
    /// The fresh generation created above the allocation bound.
    pub new_generation: u64,
    /// The last valid Lsn replayed from the old source.
    pub valid_cut: Lsn,
    /// The old generation's durable allocation bound `B`.
    pub allocation_bound: Lsn,
    /// The first Lsn of the new generation (`B + 1`).
    pub next_lsn: Lsn,
    /// How many valid records the recovery snapshot carries.
    pub records_replayed: u64,
    /// How many referenced blobs were copied into the new generation.
    pub blobs_copied: u64,
}

impl Store {
    /// Explicitly repairs a latched store above the old allocation bound
    /// (§6.1). This is the `sheaf doctor --repair` path.
    ///
    /// It reads the old generation read-only, computes the allocation bound `B`
    /// from the old HIGHWATER, snapshots the valid source (replaying it under
    /// its old header) together with pending roots (receipts, actors, pending
    /// intents, the uncertain interval), creates a fresh generation whose
    /// suffix starts at `B + 1`, publishes a `Repair` record, copies referenced
    /// blobs, validates the new generation, and switches `CURRENT`. The old
    /// generation is retained until Phase 3 GC/purge.
    pub fn repair(
        fs: Arc<dyn Fs>,
        root: impl Into<PathBuf>,
    ) -> Result<RepairReport, StoreError> {
        let root = root.into();
        let _opened = open_store_format(&*fs, &root)?;
        let sheaf = root.join(SHEAF_DIR);
        let config = StoreConfig::load(&*fs, &sheaf)?;
        let options = config.wal_options();

        let (old_gen_dir, old_header) = generation::resolve_current(&fs, &sheaf)?;
        let old_wal = old_gen_dir.join("wal");
        if !fs.exists(&old_wal.join(REPAIR_REQUIRED)) {
            return Err(StoreError::RepairNotRequired);
        }

        // The allocation bound comes from the old watermark; refuse to guess.
        let bound = match Highwater::open(fs.clone(), &old_wal)? {
            Watermark::Open(hw) => hw.bound(),
            Watermark::Absent | Watermark::Damaged { .. } => {
                return Err(StoreError::RepairNoAllocationBound)
            }
        };

        // Replay the valid source under its old header, read-only.
        let old_blobs = BlobStore::open(fs.clone(), old_gen_dir.join("blobs"));
        let (reader, _) = WalReader::open_at(
            fs.clone(),
            &old_wal,
            options.clone(),
            old_header.suffix_start_lsn,
        )?;
        let outcome = reader.read_all();
        let valid_records = outcome.records;
        let valid_cut = valid_records
            .last()
            .map(|record| record.lsn)
            .unwrap_or(old_header.base_lsn);

        // Rebuild the timeline from the valid source to collect the actor
        // registry and validate the records replay cleanly.
        let mut timeline = Timeline::new();
        let mut observations = ObservationLog::default();
        replay(&mut timeline, &valid_records, &old_blobs, &mut observations)?;
        // The actor registry is the durable top-level file (it survives
        // generation switches), so the recovery snapshot carries that, not the
        // temp timeline's reserved-only registry.
        let actor_records = actors::load(&*fs, &sheaf)?;

        let receipts = ReceiptLog::open(fs.clone(), &sheaf)
            .receipts()
            .unwrap_or_default();

        // Build the fresh generation above the allocation bound.
        let new_id = generation::next_generation_id(&fs, &sheaf)?;
        let suffix_start = bound + 1;
        let new_header = GenerationHeader {
            id: new_id,
            base_lsn: valid_cut,
            suffix_start_lsn: suffix_start,
            reserved_floor: suffix_start,
        };
        let new_gen_dir = generation::create_generation(&fs, &sheaf, &new_header)?;
        let new_wal = new_gen_dir.join("wal");
        let new_blobs_root = new_gen_dir.join("blobs");

        // Write the recovery snapshot: the complete valid record stream plus
        // pending roots, carried across the switch.
        let extras = SnapshotExtras {
            receipts,
            uncertainty: Some((valid_cut, bound)),
            actors: actor_records,
        };
        Snapshot::write(&fs, &new_wal, valid_cut, &valid_records, &extras)?;

        // Enroll the new generation's HIGHWATER at the new bound, then publish
        // the Repair record at `suffix_start`.
        Highwater::initialize(fs.clone(), &new_wal, suffix_start)?;
        let (mut writer, _) = WalWriter::open_at(fs.clone(), &new_wal, options.clone(), suffix_start)?;
        writer.append_batch(&[Record::Repair {
            discarded_from: valid_cut,
            next_lsn: suffix_start + 1,
        }])?;
        writer.sync()?;

        // Copy every blob the valid source references into the new generation.
        let mut blobs_copied = 0u64;
        let new_blobs = BlobStore::open(fs.clone(), new_blobs_root.clone());
        for entry in &valid_records {
            for hash in referenced_blobs(&entry.record) {
                if !new_blobs.contains(&hash)? && old_blobs.contains(&hash)? {
                    let bytes = old_blobs.get(&hash)?;
                    new_blobs.put(&bytes)?;
                    blobs_copied += 1;
                }
            }
        }
        // Validate the new generation read-only before switching.
        let (validator, _) = WalReader::open_at(fs.clone(), &new_wal, options, suffix_start)?;
        let validated = validator.read_all();
        if let Some(err) = validated.error {
            return Err(err.into());
        }

        // Switch CURRENT to the fresh generation.
        generation::switch_current(&fs, &sheaf, &format!("gen-{new_id}"))?;

        Ok(RepairReport {
            old_generation: old_header.id,
            new_generation: new_id,
            valid_cut,
            allocation_bound: bound,
            next_lsn: suffix_start,
            records_replayed: valid_records.len() as u64,
            blobs_copied,
        })
    }
}

/// Validates the format and profile of a store at `root` through [`Fs`].
fn open_store_format(fs: &dyn Fs, root: &Path) -> Result<OpenFormat, StoreError> {
    match open_format_fs(fs, root) {
        Ok(opened) => Ok(opened),
        Err(FormatError::Io(err)) => Err(StoreError::Io(err)),
        Err(err) => Err(StoreError::Format(err)),
    }
}

/// Adopts valid-but-unacknowledged frames after validating their records and
/// referenced blobs (§6.1). A frame whose `Whole` blob is missing is unusable
/// and the whole unacknowledged region is discarded (never adopted).
fn adopt_unacknowledged(
    blobs: &BlobStore,
    writer: &mut WalWriter,
    report: &crate::wal::WalOpenReport,
) -> Result<(), StoreError> {
    if report.unacknowledged.is_empty() {
        return Ok(());
    }
    for batch in &report.unacknowledged {
        for record in &batch.records {
            if let Some((_, hash)) = crate::exec::whole_blob(record) {
                if !blobs.contains(&hash)? {
                    // Referenced blob missing: the frame is unusable. Discard
                    // the unacknowledged region rather than adopt a dangling
                    // reference.
                    writer.discard_unacknowledged()?;
                    return Ok(());
                }
            }
        }
    }
    writer.adopt()?;
    Ok(())
}

/// Preserves orphan staging directories before their numbers may be reused
/// (§3.9 startup).
///
/// An orphan is a staging directory whose txn number carries no durable
/// intent in `records`: the crash landed between the reservation and the
/// intent's durability, so the WAL reissues the number. Every orphan byte
/// is preserved under `.sheaf/ingress/orphans/` (rename, never delete, no
/// content copies) before the number is permitted for a different plan;
/// the archives are retained and recoverable until explicit consumption.
/// A directory whose txn has a durable intent — pending or committed — is
/// never archived here: recovery resumes the pending ones through their
/// staging identity, and committed leftovers are retained for post-commit
/// cleanup. No success is returned while preservation is uncertain: every
/// error propagates and the open refuses.
fn preserve_orphan_staging(
    staging: &Staging,
    records: &[crate::wal::WalRecord],
) -> Result<(), StoreError> {
    let mut begun: BTreeSet<TxnId> = BTreeSet::new();
    for entry in records {
        if let Record::TxnBegin(plan) = &entry.record {
            begun.insert(plan.id);
        }
    }
    for artifact in staging.inventory()? {
        if !begun.contains(&artifact.txn) {
            staging.preserve_orphan(&artifact)?;
        }
    }
    Ok(())
}

/// Removes staging entries belonging to transactions that have already
/// committed when those entries are either empty (`OWNER`-only) or match the
/// committed plan step's expected initial typed image (already durable in the
/// blob store, e.g. Remove slots left behind by earlier builds). Genuine
/// parked drift entries and directories owned by a different store are
/// retained intact (§3.9).
fn cleanup_committed_staging(
    staging: &Staging,
    store_id: u64,
    generation: u64,
    blobs: &BlobStore,
    worktree: &Worktree,
    records: &[crate::wal::WalRecord],
) {
    let mut plans: BTreeMap<TxnId, &sheaf_core::txn::TxnPlan> = BTreeMap::new();
    let mut committed: BTreeSet<TxnId> = BTreeSet::new();
    for entry in records {
        match &entry.record {
            Record::TxnBegin(plan) => {
                plans.insert(plan.id, plan);
            }
            Record::TxnCommit { txn, .. } => {
                committed.insert(*txn);
            }
            _ => {}
        }
    }
    let Ok(artifacts) = staging.inventory() else {
        return;
    };
    for artifact in artifacts {
        if !committed.contains(&artifact.txn) {
            continue;
        }
        let plan = plans.get(&artifact.txn).copied();
        let owner = crate::staging::StagingOwner {
            store_id,
            generation,
            txn: artifact.txn,
        };
        let _ = staging.cleanup(&owner, blobs, worktree, &|entry, image| {
            let Some(plan) = plan else {
                return false;
            };
            let Some(name) = entry.file_name().and_then(|n| n.to_str()) else {
                return false;
            };
            if let Some(step_str) = name.strip_suffix(".old") {
                let Some(step_idx) = step_str.parse::<usize>().ok() else {
                    return false;
                };
                let Some(step) = plan.writes.get(step_idx) else {
                    return false;
                };
                return step.expect.is_some()
                    && crate::worktree::drift_image_matches_expect(image, step.expect.as_ref());
            }
            if let Some(step_str) = name.strip_suffix(".new") {
                let Some(step_idx) = step_str.parse::<usize>().ok() else {
                    return false;
                };
                let Some(step) = plan.writes.get(step_idx) else {
                    return false;
                };
                return step.write.is_some()
                    && crate::worktree::drift_image_matches_expect(image, step.write.as_ref());
            }
            let Some(step_idx) = name.parse::<usize>().ok() else {
                return false;
            };
            let Some(step) = plan.writes.get(step_idx) else {
                return false;
            };
            step.expect.is_some()
                && crate::worktree::drift_image_matches_expect(image, step.expect.as_ref())
        });
    }
}

/// Loads the persistent store identity, generating it on first open.
fn load_or_create_store_id(fs: &dyn Fs, sheaf: &Path) -> Result<u64, StoreError> {
    let path = sheaf.join(STORE_ID);
    match fs.read(&path) {
        Ok(bytes) => {
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| StoreError::Io(std::io::Error::other("STORE_ID is not UTF-8")))?;
            Ok(text.trim().parse::<u64>().map_err(|e| {
                StoreError::Io(std::io::Error::other(format!(
                    "STORE_ID is not a valid u64: {e}"
                )))
            })?)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let id = fresh_store_id();
            let tmp = sheaf.join(format!(".{STORE_ID}.tmp"));
            write_new_durable(fs, &tmp, &path, id.to_string().as_bytes())?;
            Ok(id)
        }
        Err(err) => Err(err.into()),
    }
}

/// Read-only variant: never creates the identity file.
fn load_or_create_store_id_read(fs: &dyn Fs, sheaf: &Path) -> u64 {
    let path = sheaf.join(STORE_ID);
    fs.read(&path)
        .ok()
        .and_then(|bytes| std::str::from_utf8(&bytes).ok()?.trim().parse::<u64>().ok())
        .unwrap_or(0)
}

fn fresh_store_id() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0)
        ^ (std::process::id() as u64)
}

/// The complete replay-record stream: the newest valid snapshot at or below
/// the WAL's last Lsn (if any), followed by the WAL records it does not
/// already cover.
///
/// A plain generation has no snapshot, so its WAL stream is returned as-is. A
/// repaired generation's snapshot holds the valid source history while its WAL
/// starts at `suffix_start_lsn`; the two concatenate with the discarded
/// publication-uncertain interval between them.
fn replay_base(
    fs: &Arc<dyn Fs>,
    wal_dir: &Path,
    wal_records: &[crate::wal::WalRecord],
    suffix_start_lsn: Lsn,
) -> Result<Vec<crate::wal::WalRecord>, StoreError> {
    let upper = wal_records
        .last()
        .map(|record| record.lsn)
        .unwrap_or(suffix_start_lsn);
    match Snapshot::newest_at_most(fs, wal_dir, upper)? {
        Some(snapshot) => {
            let mut combined = snapshot.records;
            combined.extend(
                wal_records
                    .iter()
                    .filter(|entry| entry.lsn > snapshot.covered_lsn)
                    .cloned(),
            );
            Ok(combined)
        }
        None => Ok(wal_records.to_vec()),
    }
}

/// Replays WAL records into `timeline`, building the observation log.
///
/// Sheets, DirOps, Chapters, Compacts, and Regeneses apply immediately. A
/// `TxnBegin`'s mask plans apply at its matching `TxnCommit` (at the txn's
/// Lsn, as the live path does). `Drift` records become observations; `Consume`
/// records are held pending for their transaction and take effect at its
/// `TxnCommit`. Stray transition records apply at their own Lsn when they carry
/// no txn.
/// Crate-internal replay entry point used by `purge` validation.
pub(crate) fn replay_public(
    timeline: &mut Timeline,
    records: &[crate::wal::WalRecord],
    blobs: &BlobStore,
    observations: &mut ObservationLog,
) -> Result<(), StoreError> {
    replay(timeline, records, blobs, observations)
}

fn replay(
    timeline: &mut Timeline,
    records: &[crate::wal::WalRecord],
    blobs: &BlobStore,
    observations: &mut ObservationLog,
) -> Result<(), StoreError> {
    let mut pending: BTreeMap<TxnId, TxnPlan> = BTreeMap::new();
    let mut txn_sheets: BTreeMap<TxnId, Vec<(FileId, ActorId)>> = BTreeMap::new();
    let mut txn_dirops: BTreeMap<TxnId, Vec<(DirOpId, FileId)>> = BTreeMap::new();
    let mut current_txn: Option<TxnId> = None;
    for entry in records {
        match &entry.record {
            Record::Sheet(sheet) => {
                timeline.apply_sheet(sheet.clone(), blobs)?;
                if let Some(txn) = current_txn {
                    if let Some(sheets) = txn_sheets.get_mut(&txn) {
                        sheets.push((sheet.file_id, sheet.actor));
                    }
                }
            }
            Record::DirOp(op) => {
                timeline.apply_dir_op(op.clone())?;
                if let Some(txn) = current_txn {
                    if let Some(dirops) = txn_dirops.get_mut(&txn) {
                        dirops.push((op.id, op.file_id));
                    }
                }
            }
            Record::Compact {
                file,
                members,
                result,
            } => timeline.apply_compact(*file, members, result, blobs)?,
            Record::Regenesis {
                file,
                horizon,
                base,
                base_mode,
                dropped,
            } => timeline.apply_regenesis(*file, horizon, base, dropped, *base_mode, blobs)?,
            Record::TxnBegin(plan) => {
                pending.insert(plan.id, plan.clone());
                txn_sheets.insert(plan.id, Vec::new());
                txn_dirops.insert(plan.id, Vec::new());
                current_txn = Some(plan.id);
            }
            Record::TxnCommit { txn, .. } => {
                if let Some(plan) = pending.remove(txn) {
                    for file_plan in &plan.files {
                        timeline.apply_mask_transition(
                            plan.view,
                            file_plan.file,
                            &file_plan.on,
                            &file_plan.off,
                            plan.id,
                        )?;
                    }
                    timeline.apply_dir_mask_transition(
                        plan.view,
                        &plan.dir.on,
                        &plan.dir.off,
                        plan.id,
                    )?;
                    let sheets = txn_sheets.remove(txn).unwrap_or_default();
                    let dirops = txn_dirops.remove(txn).unwrap_or_default();
                    attribute_dir_op_actors(timeline, &sheets, &dirops);
                } else {
                    txn_sheets.remove(txn);
                    txn_dirops.remove(txn);
                }
                observations.commit(*txn);
                if current_txn == Some(*txn) {
                    current_txn = None;
                }
            }
            Record::Drift { .. } => {
                if let Some(observation) = Observation::from_record(entry.lsn, &entry.record) {
                    observations.record(entry.lsn, observation);
                }
            }
            Record::Consume { obs, by } => match current_txn {
                Some(txn) => observations.pending_consume(txn, *obs, by.clone()),
                None => observations.consume_standalone(*obs),
            },
            Record::Repair { .. } => {
                current_txn = None;
            }
            Record::Import { .. } => {}
            other => {
                apply_metadata_record(timeline, entry.lsn, other)?;
            }
        }
    }
    Ok(())
}

/// Applies one metadata/mask record to `timeline`, using `lsn` when an
/// unbatched transition omits `txn`.
fn apply_metadata_record(
    timeline: &mut Timeline,
    lsn: Lsn,
    record: &Record,
) -> Result<(), StoreError> {
    match record {
        Record::ViewSpawn {
            view,
            parent,
            at_lsn,
            ..
        } => timeline.apply_view_spawn(*view, *parent, *at_lsn)?,
        Record::ViewDrop { view, .. } => timeline.apply_view_drop(*view)?,
        Record::Branch { branch } => timeline.apply_branch(branch.clone())?,
        Record::BranchDelete { name } => {
            timeline.apply_branch_delete(name);
        }
        Record::Chapter(chapter) => timeline.apply_chapter(chapter.clone())?,
        Record::OpGroup { group, sheets } => timeline.apply_op_group(*group, sheets.clone())?,
        Record::MaskTransition {
            view,
            file,
            on,
            off,
            txn,
        } => {
            let on: Vec<SheetId> = on.iter().collect();
            let off: Vec<SheetId> = off.iter().collect();
            timeline.apply_mask_transition(*view, *file, &on, &off, txn.unwrap_or(lsn))?;
        }
        Record::DirMaskTransition { view, on, off, txn } => {
            let on: Vec<Lsn> = on.iter().collect();
            let off: Vec<Lsn> = off.iter().collect();
            timeline.apply_dir_mask_transition(*view, &on, &off, txn.unwrap_or(lsn))?;
        }
        Record::Annotation(ann) => timeline.apply_annotation(ann.clone()),
        Record::CommitFrame { .. } | Record::Purge { .. } | Record::ViewMeta(_) => {}
        _ => {}
    }
    Ok(())
}

/// Matches `Timeline::commit_planned` DirOp actor attribution when replaying a
/// committed transaction's Sheets and DirOps.
fn attribute_dir_op_actors(
    timeline: &mut Timeline,
    sheets: &[(FileId, ActorId)],
    dirops: &[(DirOpId, FileId)],
) {
    if sheets.is_empty() || dirops.is_empty() {
        return;
    }
    let first = sheets[0].1;
    let unique_actor = sheets
        .iter()
        .all(|&(_, actor)| actor == first)
        .then_some(first);
    for &(op_id, file_id) in dirops {
        if let Some(actor) = sheets
            .iter()
            .find(|&&(sheet_file, _)| sheet_file == file_id)
            .map(|&(_, actor)| actor)
            .or(unique_actor)
        {
            timeline.set_dir_op_actor(op_id, actor);
        }
    }
}

pub(crate) fn record_of(record: PlannedRecord<'_>) -> Record {
    match record {
        PlannedRecord::Sheet(sheet) => Record::Sheet(sheet.clone()),
        PlannedRecord::DirOp(op) => Record::DirOp(op.clone()),
        PlannedRecord::Compact(compact) => Record::Compact {
            file: compact.file,
            members: compact.members.clone(),
            result: compact.result.clone(),
        },
        PlannedRecord::Regenesis(regenesis) => Record::Regenesis {
            file: regenesis.file,
            horizon: regenesis.horizon.clone(),
            base: regenesis.base.clone(),
            base_mode: regenesis.base_mode,
            dropped: regenesis.dropped.clone(),
        },
    }
}

/// The image a projection would have on disk.
fn image_of(resolved: &Resolved) -> FileImage {
    FileImage {
        kind: resolved.kind,
        blob: hash_bytes(&resolved.bytes),
        mode: resolved
            .mode
            .unwrap_or(sheaf_core::timeline::DEFAULT_FILE_MODE),
    }
}

/// The `FileImage` a [`DriftImage`] names, if it is a file/symlink image.
fn drift_image_as_file(image: &DriftImage) -> Option<FileImage> {
    match image {
        DriftImage::File { blob, executable } => Some(FileImage {
            kind: sheaf_core::sheet::ContentKind::Text,
            blob: *blob,
            mode: if *executable { 0o755 } else { 0o644 },
        }),
        DriftImage::Symlink { target } => Some(FileImage {
            kind: sheaf_core::sheet::ContentKind::Symlink,
            blob: hash_bytes(target),
            mode: 0o777,
        }),
        DriftImage::Absent | DriftImage::Dir { .. } => None,
    }
}

/// Compares two optional file images for exact equality.
fn matches_file_image(a: Option<&FileImage>, b: Option<&FileImage>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => x.kind == y.kind && x.blob == y.blob && x.mode == y.mode,
        _ => false,
    }
}

/// The mode of an archived executable image: a `Drift` observation records
/// only the executable bit, so that is the only mode preserved.
const ARCHIVED_EXEC_MODE: u32 = 0o755;

/// Archives one mismatched observation's exact image as historical `Whole`
/// Sheet(s), OFF: the Sheets are never added to any mask and never
/// materialized, so the current tree is untouched. File and symlink images
/// become one Sheet each; a TreeManifest becomes one Sheet per file/symlink
/// entry (every entry preserved; nested directories flattened). Executable
/// images additionally get a `Meta` Sheet carrying the observed exec bit.
/// Returns the index of the first archived Sheet.
fn archive_observation_records(
    blobs: &BlobStore,
    image: &DriftImage,
    file: FileId,
    root: &RelPath,
    actor: ActorId,
    timestamp_ns: u64,
    rules: &ClassifyRules,
    archives: &mut Vec<Record>,
) -> Result<usize, StoreError> {
    let first = archives.len();
    match image {
        DriftImage::Absent => {}
        DriftImage::File { blob, executable } => {
            let bytes = blobs.get(blob)?;
            let kind = classify(root, &bytes, false, rules);
            push_archived_sheet(
                archives, file, actor, timestamp_ns, *blob, bytes.len() as u64, kind, *executable,
            );
        }
        DriftImage::Symlink { target } => {
            let blob = blobs.put(target)?;
            push_archived_sheet(
                archives,
                file,
                actor,
                timestamp_ns,
                blob,
                target.len() as u64,
                ContentKind::Symlink,
                false,
            );
        }
        DriftImage::Dir { manifest } => {
            archive_manifest_records(
                blobs, manifest, root, file, actor, timestamp_ns, rules, archives,
            )?;
        }
    }
    Ok(first)
}

/// Archives every entry of a displaced subtree manifest, recursing into
/// nested directories; every file/symlink entry becomes a durable `Whole`
/// Sheet, so no manifest entry is lost.
fn archive_manifest_records(
    blobs: &BlobStore,
    manifest: &TreeManifest,
    root: &RelPath,
    file: FileId,
    actor: ActorId,
    timestamp_ns: u64,
    rules: &ClassifyRules,
    archives: &mut Vec<Record>,
) -> Result<(), StoreError> {
    for entry in &manifest.entries {
        match &entry.image {
            ManifestImage::File { blob, executable } => {
                let bytes = blobs.get(blob)?;
                let path = manifest_entry_path(root, &entry.path);
                let kind = classify(&path, &bytes, false, rules);
                push_archived_sheet(
                    archives,
                    file,
                    actor,
                    timestamp_ns,
                    *blob,
                    bytes.len() as u64,
                    kind,
                    *executable,
                );
            }
            ManifestImage::Symlink { target } => {
                let blob = blobs.put(target)?;
                push_archived_sheet(
                    archives,
                    file,
                    actor,
                    timestamp_ns,
                    blob,
                    target.len() as u64,
                    ContentKind::Symlink,
                    false,
                );
            }
            ManifestImage::Dir { manifest } => {
                archive_manifest_records(
                    blobs, manifest, root, file, actor, timestamp_ns, rules, archives,
                )?;
            }
        }
    }
    Ok(())
}

/// One archived `Whole` Sheet (plus a `Meta` Sheet when the observed image
/// was executable). The Sheet id is a placeholder: the drain assigns batch
/// positions before the transaction publishes.
fn push_archived_sheet(
    archives: &mut Vec<Record>,
    file: FileId,
    actor: ActorId,
    timestamp_ns: u64,
    blob: BlobHash,
    size: u64,
    kind: ContentKind,
    executable: bool,
) {
    archives.push(Record::Sheet(Sheet {
        id: 0,
        file_id: file,
        parents: Mask::new(),
        actor,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns,
        payload: SheetPayload::Whole { blob, size, kind },
    }));
    if executable {
        archives.push(Record::Sheet(Sheet {
            id: 0,
            file_id: file,
            parents: Mask::new(),
            actor,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns,
            payload: SheetPayload::Meta {
                mode: ARCHIVED_EXEC_MODE,
            },
        }));
    }
}

/// The full repo-relative path of a manifest entry under the observation's
/// path (entry paths are relative to the displaced subtree root). Joining
/// two validated relative paths is always valid.
fn manifest_entry_path(root: &RelPath, entry: &RelPath) -> RelPath {
    RelPath::new(format!("{}/{}", root.as_str(), entry.as_str()))
        .expect("joining two valid relative paths yields a valid relative path")
}

/// Current wall-clock nanoseconds for Sheet timestamps (0 on clock error).
pub(crate) fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0)
}

/// The worktree-relative path a materialize step touches.
fn step_path(plan: &TxnPlan, step: u32) -> Option<RelPath> {
    let writes = plan.writes.len();
    if step < writes as u32 {
        plan.writes.get(step as usize).map(|write| write.path.clone())
    } else {
        let dir_index = usize::try_from(step - writes as u32).ok()?;
        plan.dirs.get(dir_index).map(|dir| dir.path.clone())
    }
}

/// Every blob a record references (for repair blob-copy).
fn referenced_blobs(record: &Record) -> Vec<BlobHash> {
    let mut out = Vec::new();
    if let Some((_, hash)) = crate::exec::whole_blob(record) {
        out.push(hash);
    }
    if let Record::Drift { image, .. } = record {
        collect_drift_blobs(image, &mut out);
    }
    out
}

fn collect_drift_blobs(image: &DriftImage, out: &mut Vec<BlobHash>) {
    match image {
        DriftImage::File { blob, .. } => out.push(*blob),
        DriftImage::Dir { manifest } => collect_manifest_blobs(manifest, out),
        DriftImage::Absent | DriftImage::Symlink { .. } => {}
    }
}

fn collect_manifest_blobs(manifest: &TreeManifest, out: &mut Vec<BlobHash>) {
    for entry in &manifest.entries {
        match &entry.image {
            ManifestImage::File { blob, .. } => out.push(*blob),
            ManifestImage::Dir { manifest } => collect_manifest_blobs(manifest, out),
            ManifestImage::Symlink { .. } => {}
        }
    }
}

/// Reads the current bytes (file content or symlink target) at `path`.
fn read_observed(fs: &dyn Fs, root: &Path, path: &RelPath) -> Result<Option<Vec<u8>>, StoreError> {
    let abs = sheaf_core::path_policy::join_rel_path(root, path);
    match fs.metadata(&abs) {
        Ok(meta) if meta.is_symlink => {
            let target = fs.read_link(&abs)?;
            Ok(Some(os_str_to_bytes(target.as_os_str())?))
        }
        Ok(meta) if meta.is_file => Ok(Some(fs.read(&abs)?)),
        Ok(_) => Ok(None),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// The planner-side observation of `path`.
fn observe_file(
    fs: &dyn Fs,
    root: &Path,
    path: &RelPath,
) -> Result<Option<sheaf_core::timeline::ObservedFile>, sheaf_core::timeline::ObserveError> {
    let abs = sheaf_core::path_policy::join_rel_path(root, path);
    let to_err = |err: std::io::Error| sheaf_core::timeline::ObserveError {
        path: path.clone(),
        message: err.to_string(),
    };
    let meta = match fs.metadata(&abs) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(to_err(err)),
    };
    if meta.is_symlink {
        let target = match fs.read_link(&abs) {
            Ok(target) => target,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(to_err(err)),
        };
        Ok(Some(sheaf_core::timeline::ObservedFile::new(
            os_str_to_bytes(target.as_os_str()).map_err(to_err)?,
            true,
            meta.mode,
        )))
    } else if meta.is_file {
        let bytes = match fs.read(&abs) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(to_err(err)),
        };
        Ok(Some(sheaf_core::timeline::ObservedFile::new(
            bytes, false, meta.mode,
        )))
    } else {
        Ok(None)
    }
}

/// Creates the v2 generation skeleton through the [`Fs`] trait using the host
/// default profile.
pub(crate) fn init_skeleton(fs: &Arc<dyn Fs>, root: &Path) -> Result<PathBuf, StoreError> {
    init_skeleton_with_profile(fs, root, StoreProfile::host_default())
}

/// Creates the v2 generation skeleton through the [`Fs`] trait for `profile`.
pub(crate) fn init_skeleton_with_profile(
    fs: &Arc<dyn Fs>,
    root: &Path,
    profile: StoreProfile,
) -> Result<PathBuf, StoreError> {
    profile.validate().map_err(|reason| FormatError::InvalidProfile {
        path: root.join(SHEAF_DIR).join(PROFILE_FILE),
        reason,
    })?;
    let sheaf = root.join(SHEAF_DIR);
    ensure_dir_durable(&**fs, root)?;
    match fs.create_dir_durable(&sheaf) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(FormatError::AlreadyExists { path: sheaf }.into());
        }
        Err(err) => return Err(err.into()),
    }
    for dir in SKELETON_DIRS {
        ensure_dir_durable(&**fs, &sheaf.join(dir))?;
    }
    // STORE_ID.
    let store_id = fresh_store_id();
    let store_id_path = sheaf.join(STORE_ID);
    write_new_durable(
        &**fs,
        &sheaf.join(format!(".{STORE_ID}.tmp")),
        &store_id_path,
        store_id.to_string().as_bytes(),
    )?;
    // ACTORS: the reserved registry plus nothing else.
    actors::save(&**fs, &sheaf, &[ActorRecord { id: 0, name: "sheaf".to_owned() }])?;
    // Generation 1 and its HIGHWATER.
    let header = GenerationHeader::initial();
    let gen_dir = generation::create_generation(fs, &sheaf, &header)?;
    Highwater::initialize(fs.clone(), &gen_dir.join("wal"), header.suffix_start_lsn)?;
    // CURRENT -> gen-1.
    generation::switch_current(fs, &sheaf, &format!("gen-{}", header.id))?;
    // PROFILE (for format major 2+).
    if profile.requires_profile_file() {
        let profile_path = sheaf.join(PROFILE_FILE);
        let body = profile.to_toml();
        write_new_durable(
            &**fs,
            &sheaf.join(format!(".{PROFILE_FILE}.tmp")),
            &profile_path,
            body.as_bytes(),
        )?;
    }
    // FORMAT is published LAST so an interrupted init never exposes a valid store.
    let version = profile.format_version();
    let contents = format!("{FORMAT_MAGIC}\n{}.{}\n", version.major, version.minor);
    write_new_durable(
        &**fs,
        &sheaf.join(format!(".{FORMAT_FILE}.tmp")),
        &sheaf.join(FORMAT_FILE),
        contents.as_bytes(),
    )?;
    Ok(sheaf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::FaultFs;
    use std::path::PathBuf;

    fn store_fs(format: Option<&[u8]>) -> (Arc<FaultFs>, PathBuf) {
        let fs = Arc::new(FaultFs::new());
        let root = PathBuf::from("/repo");
        let sheaf = root.join(SHEAF_DIR);
        fs.create_dir_all(&sheaf).expect("the .sheaf directory");
        if let Some(format) = format {
            fs.write(&sheaf.join(FORMAT_FILE), format)
                .expect("the FORMAT file");
        }
        (fs, root)
    }

    fn format_error(fs: &FaultFs, root: &Path) -> FormatError {
        match open_store_format(fs, root) {
            Ok(opened) => panic!("unexpected format {opened:?}"),
            Err(StoreError::Format(err)) => err,
            Err(other) => panic!("expected a format error, got {other:?}"),
        }
    }

    #[test]
    fn require_format_fs_mirrors_require_v2() {
        let fs = Arc::new(FaultFs::new());
        assert!(matches!(
            format_error(&fs, Path::new("/repo")),
            FormatError::StoreMissing { .. }
        ));

        let (fs, root) = store_fs(None);
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::Unrecognized { .. }
        ));

        let (fs, root) = store_fs(Some(b"not-a-store\n1.0\n"));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::InvalidFormat { .. }
        ));

        let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\n").as_bytes()));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::InvalidFormat { .. }
        ));

        let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\n1\n").as_bytes()));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::InvalidFormat { .. }
        ));

        let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\nx.0\n").as_bytes()));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::InvalidFormat { .. }
        ));

        let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\n1.x\n").as_bytes()));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::InvalidFormat { .. }
        ));

        let (fs, root) = store_fs(Some(b"\xff\xfe"));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::InvalidFormat { .. }
        ));

        // An I/O error while reading FORMAT is not a missing store.
        let fs = Arc::new(FaultFs::new());
        fs.set_fault(Some(crate::fs::Fault::CrashAfter(1)));
        fs.write(Path::new("/f"), b"x")
            .expect("the op runs before the crash");
        let err = open_store_format(&*fs, Path::new("/repo")).expect_err("powered off");
        assert!(matches!(err, StoreError::Io(_)));
        let fs_dyn: Arc<dyn Fs> = fs.clone();
        let err = init_skeleton(&fs_dyn, Path::new("/repo")).expect_err("powered off");
        assert!(matches!(err, StoreError::Io(_)));
        assert!(read_observed(&*fs, Path::new("/"), &RelPath::new("f").unwrap()).is_err());

        let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\n99.0\n").as_bytes()));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::UnsupportedMajor { major: 99, .. }
        ));

        let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\n2.0\n").as_bytes()));
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::InvalidProfile { .. }
        ));
        #[cfg(unix)]
        let foreign = StoreProfile::windows_ntfs_v1();
        #[cfg(windows)]
        let foreign = StoreProfile::posix_v1();
        fs.write(
            &root.join(SHEAF_DIR).join(PROFILE_FILE),
            foreign.to_toml().as_bytes(),
        )
        .unwrap();
        assert!(matches!(
            format_error(&fs, &root),
            FormatError::IncompatiblePlatform { .. }
        ));

        let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\n1.0\n").as_bytes()));
        #[cfg(unix)]
        assert_eq!(
            open_store_format(&*fs, &root)
                .expect("1.0 is supported on POSIX")
                .version,
            FormatVersion {
                major: FORMAT_MAJOR,
                minor: FORMAT_MINOR
            }
        );
        #[cfg(windows)]
        {
            assert!(matches!(
                open_store_format(&*fs, &root),
                Err(StoreError::Format(FormatError::IncompatiblePlatform { .. }))
            ));
            let (fs, root) = store_fs(Some(format!("{FORMAT_MAGIC}\n2.0\n").as_bytes()));
            fs.write(
                &root.join(SHEAF_DIR).join(PROFILE_FILE),
                StoreProfile::windows_ntfs_v1().to_toml().as_bytes(),
            )
            .unwrap();
            assert_eq!(
                open_store_format(&*fs, &root)
                    .expect("2.0 with windows profile is supported")
                    .version,
                FormatVersion {
                    major: crate::format::FORMAT_MAJOR_PROFILED,
                    minor: 0
                }
            );
        }
    }

    #[test]
    fn observed_reads_cover_files_symlinks_and_absence() {
        let fs = FaultFs::new();
        let root = Path::new("/repo");
        fs.create_dir_all(Path::new("/repo/dir")).unwrap();
        fs.write(Path::new("/repo/a.txt"), b"bytes").unwrap();
        fs.symlink(Path::new("target"), Path::new("/repo/link"))
            .unwrap();

        assert_eq!(
            read_observed(&fs, root, &RelPath::new("a.txt").unwrap()).unwrap(),
            Some(b"bytes".to_vec())
        );
        assert_eq!(
            read_observed(&fs, root, &RelPath::new("link").unwrap()).unwrap(),
            Some(b"target".to_vec())
        );
        assert_eq!(
            read_observed(&fs, root, &RelPath::new("missing").unwrap()).unwrap(),
            None
        );
        assert_eq!(
            read_observed(&fs, root, &RelPath::new("dir").unwrap()).unwrap(),
            None
        );

        let file = observe_file(&fs, root, &RelPath::new("a.txt").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(file.bytes, b"bytes");
        assert!(!file.is_symlink);
        let link = observe_file(&fs, root, &RelPath::new("link").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(link.bytes, b"target");
        assert!(link.is_symlink);
        assert_eq!(
            observe_file(&fs, root, &RelPath::new("dir").unwrap()).unwrap(),
            None
        );
        assert_eq!(
            observe_file(&fs, root, &RelPath::new("missing").unwrap()).unwrap(),
            None
        );

        // An I/O error (e.g. sharing violation / power off) is returned as Err, never Ok(None).
        let fault_fs = FaultFs::new();
        fault_fs.create_dir_all(root).unwrap();
        fault_fs.write(Path::new("/repo/a.txt"), b"bytes").unwrap();
        fault_fs.set_fault(Some(crate::fs::Fault::CrashAfter(fault_fs.ops() + 1)));
        fault_fs.write(Path::new("/repo/b.txt"), b"x").unwrap();
        assert!(observe_file(&fault_fs, root, &RelPath::new("a.txt").unwrap()).is_err());
    }

    use crate::record::RecordKind;
    use sheaf_core::timeline::Target;
    use sheaf_core::txn::{DirPlan, MaterializeStep};

    fn fresh_store() -> (Arc<FaultFs>, Store) {
        let fs = Arc::new(FaultFs::new());
        let store = Store::init(fs.clone(), "/repo").expect("the store initializes");
        (fs, store)
    }

    fn rel(path: &str) -> RelPath {
        RelPath::new(path).expect("a valid relative path")
    }

    /// One committed capture of `path`, returning its new Sheet ids. The
    /// bytes are first written to the worktree exactly as the editing tool
    /// would: a capture describes bytes already on disk, so the planner
    /// emits no materialization step for them.
    fn capture(store: &mut Store, path: &str, bytes: &[u8]) -> Vec<SheetId> {
        store
            .worktree()
            .write_file(&rel(path), bytes, 0o644)
            .expect("the tool write");
        let ctx = store.plan_ctx();
        let planned = store
            .timeline()
            .plan_capture(0, &rel(path), bytes, false, 0o644, 0, None, None, &ctx)
            .expect("the capture plans");
        let sheets: Vec<SheetId> = planned.sheets.iter().map(|sheet| sheet.id).collect();
        store.commit(planned).expect("the capture commits");
        sheets
    }

    #[test]
    fn grouped_capture_fallback_publishes_the_prefix_and_resumes_batching() {
        let (fs, mut store) = fresh_store();
        store.set_capture_group_mode(true);
        capture(&mut store, "first.txt", b"first");
        assert_eq!(store.pending_group_txns(), 1);

        // Non-capture plans and captures needing the two-frame executor
        // must never redispatch to commit_deferred_capture.
        let plan = Planned::empty(store.next_lsn(), TxnKind::Rewind, 0);
        store.commit(plan).unwrap();
        assert_eq!(store.pending_group_txns(), 0);
        capture(&mut store, "second.txt", b"second");
        assert_eq!(store.pending_group_txns(), 1);
        store.executor.set_test_hook(|_, _| {});
        capture(&mut store, "third.txt", b"third");
        assert_eq!(store.pending_group_txns(), 0);
        store.set_capture_group_mode(false);

        let ro = Store::open_read_only(fs, "/repo").unwrap();
        let paths = ro.timeline().path_state(0).unwrap();
        for name in ["first.txt", "second.txt", "third.txt"] {
            assert!(paths.iter().any(|(_, entry)| entry.path == rel(name)));
        }
    }

    #[test]
    fn group_limits_split_the_durable_prefix_even_for_one_delivery() {
        let (fs, mut store) = fresh_store();
        store.config.storage.max_group_events = 2;
        store.config.storage.max_group_bytes = 6;
        store.set_capture_group_mode(true);
        capture(&mut store, "a", b"123");
        capture(&mut store, "b", b"4567");
        let ro = Store::open_read_only(fs.clone(), "/repo").unwrap();
        assert_eq!(ro.timeline().path_state(0).unwrap().iter().count(), 1);
        capture(&mut store, "c", b"8");
        capture(&mut store, "d", b"9");
        let ro = Store::open_read_only(fs, "/repo").unwrap();
        assert_eq!(ro.timeline().path_state(0).unwrap().iter().count(), 3);
        store.set_capture_group_mode(false);
        assert_eq!(store.flush_group_commit().unwrap(), 1);
    }

    #[test]
    fn failed_group_ack_cannot_be_mistaken_for_an_empty_successful_flush() {
        let (fs, mut store) = fresh_store();
        store.set_capture_group_mode(true);
        capture(&mut store, "pending.txt", b"pending");
        store.set_capture_group_mode(false);
        // First sync the segment, then fail the HIGHWATER acknowledgement.
        fs.set_fault(Some(crate::fs::Fault::ErrorAt(fs.ops() + 2)));
        assert!(store.flush_group_commit().is_err());
        assert!(store.timeline().path_state(0).unwrap().iter().next().is_none());
        assert!(matches!(store.flush_group_commit(), Err(StoreError::Wal(WalError::Poisoned))));
        assert!(store.records().is_empty());
    }

    #[test]
    fn commit_extends_the_live_records_cache_immediately() {
        let (_fs, mut store) = fresh_store();
        assert!(store.records().is_empty());
        capture(&mut store, "a.txt", b"hello");
        // The cache mirrors the WAL without any reopen: the commit's records
        // are present right after `commit` returns.
        let kinds: Vec<RecordKind> = store
            .records()
            .iter()
            .map(|entry| entry.record.kind())
            .collect();
        assert!(kinds.contains(&RecordKind::TxnBegin));
        assert!(kinds.contains(&RecordKind::Sheet));
        assert!(kinds.contains(&RecordKind::TxnCommit));
        // Chapter writes are reflected live too.
        store
            .stamp_chapter("before refactor", ActorScope::All)
            .expect("the chapter stamps");
        assert!(store
            .records()
            .iter()
            .any(|entry| matches!(entry.record, Record::Chapter(_))));
    }

    #[test]
    fn confirmed_op_group_all_member_undo_and_reopen() {
        let (fs, mut store) = fresh_store();
        // The file has prior content: undoing the group turns its members
        // off without leaving the file live at an empty mask.
        let prior = capture(&mut store, "a.txt", b"v1");
        let sheets = capture(&mut store, "a.txt", b"v2");
        let group = store.confirm_op_group(sheets.clone()).expect("confirm");
        // The group id is the OpGroup record's own Lsn.
        let record = store
            .records()
            .iter()
            .find(|entry| matches!(entry.record, Record::OpGroup { .. }))
            .expect("the OpGroup record is live");
        assert_eq!(record.lsn, group);
        assert_eq!(store.timeline().op_group_of(sheets[0]), Some(group));
        let file = store
            .timeline()
            .path_state(0)
            .unwrap()
            .owner(&rel("a.txt"))
            .expect("a.txt is tracked");
        // Target::OpGroup sees all confirmed members: undo turns every
        // member off; the file keeps its prior content.
        let target = Target::OpGroup(group);
        let ctx = store.plan_ctx();
        let undo = store
            .timeline()
            .plan_undo(0, &target, &ctx)
            .expect("undo plans");
        store.commit(undo).expect("undo commits");
        assert_eq!(
            store.timeline().mask(0, file).unwrap(),
            prior.iter().copied().collect::<Mask>()
        );
        // Redo turns every member back on.
        let ctx = store.plan_ctx();
        let redo = store
            .timeline()
            .plan_redo(0, &target, &ctx)
            .expect("redo plans");
        store.commit(redo).expect("redo commits");
        let mut both = prior;
        both.extend(sheets.iter().copied());
        assert_eq!(
            store.timeline().mask(0, file).unwrap(),
            both.iter().copied().collect::<Mask>()
        );
        // Reopen: replay registers the confirmed membership.
        let reopened = Store::open(fs, "/repo").expect("reopen");
        assert_eq!(reopened.timeline().op_group_of(sheets[0]), Some(group));
        assert_eq!(reopened.timeline().op_group_members(group), sheets);
    }

    #[test]
    fn rewind_retains_the_abandoned_state_as_a_tip_branch() {
        let (fs, mut store) = fresh_store();
        capture(&mut store, "a.txt", b"v1");
        let v1_lsn = store.timeline().last_lsn();
        capture(&mut store, "a.txt", b"v2");
        let v2_lsn = store.timeline().last_lsn();
        let file = store
            .timeline()
            .path_state(0)
            .unwrap()
            .owner(&rel("a.txt"))
            .expect("a.txt is tracked");
        // Rewind to the v1 state: the abandoned v2 state is retained as a
        // branch in the same transaction.
        let ctx = store.plan_ctx();
        let planned = store
            .timeline()
            .plan_rewind(0, v1_lsn, &ctx)
            .expect("the rewind plans");
        store.commit(planned).expect("the rewind commits");
        let tip = format!("tip-{v2_lsn}");
        let branch = store.timeline().branches().get(&tip).expect("the tip branch");
        assert_eq!(branch.at, v2_lsn);
        let resolved = store.timeline().project(0, file, store.blobs()).unwrap().unwrap();
        assert_eq!(resolved.bytes, b"v1");
        // Reopen: the branch survives.
        let mut reopened = Store::open(fs, "/repo").expect("reopen");
        assert!(reopened.timeline().branches().contains_key(&tip));
        // A later edit never drops the old tip.
        capture(&mut reopened, "a.txt", b"v3");
        assert!(reopened.timeline().branches().contains_key(&tip));
    }

    #[test]
    fn import_entries_makes_a_fresh_worktree_the_committed_base() {
        let (fs, mut store) = fresh_store();
        fs.create_dir_all(Path::new("/repo/subdir")).expect("the dir");
        fs.write(Path::new("/repo/a.txt"), b"hello").expect("the file");
        fs.write(Path::new("/repo/run.sh"), b"#!/bin/sh\necho hi")
            .expect("the exec file");
        fs.set_mode(Path::new("/repo/run.sh"), 0o755).expect("the mode");
        fs.symlink(Path::new("a.txt"), Path::new("/repo/link"))
            .expect("the symlink");
        let entries = vec![
            Ok(ImportEntry {
                path: rel("a.txt"),
                bytes: b"hello".to_vec(),
                is_symlink: false,
                mode: 0o100644,
                is_dir: false,
            }),
            Ok(ImportEntry {
                path: rel("run.sh"),
                bytes: b"#!/bin/sh\necho hi".to_vec(),
                is_symlink: false,
                mode: 0o100755,
                is_dir: false,
            }),
            Ok(ImportEntry {
                path: rel("link"),
                bytes: b"a.txt".to_vec(),
                is_symlink: true,
                mode: 0o120777,
                is_dir: false,
            }),
            Ok(ImportEntry {
                path: rel("subdir"),
                bytes: Vec::new(),
                is_symlink: false,
                mode: 0o040755,
                is_dir: true,
            }),
        ];
        let report = store.import_entries(entries).expect("the import commits");
        assert!(report.drift.is_empty());
        // One Import marker for the whole batch.
        let markers: Vec<_> = store
            .records()
            .iter()
            .filter(|entry| matches!(entry.record, Record::Import { .. }))
            .collect();
        assert_eq!(markers.len(), 1);
        // Every real entry is tracked: files, symlink, and the empty dir.
        let paths = store.timeline().path_state(0).expect("path state");
        let a = paths.owner(&rel("a.txt")).expect("a.txt tracked");
        let run = paths.owner(&rel("run.sh")).expect("run.sh tracked");
        assert!(paths.owner(&rel("link")).is_some());
        let dir_file = paths.owner(&rel("subdir")).expect("subdir tracked");
        let dir_entry = paths.get(dir_file).expect("the dir entry");
        assert_eq!(dir_entry.entry, EntryKind::Dir);
        // Whole base sheets classify real bytes; projections resolve exactly.
        let resolved = store.timeline().project(0, a, store.blobs()).unwrap().unwrap();
        assert_eq!(resolved.bytes, b"hello");
        // Raw st_mode 0o100644 is the default permission set: no Meta Sheet.
        assert_eq!(resolved.mode, None, "a default-mode file carries no Meta");
        let run_resolved = store
            .timeline()
            .project(0, run, store.blobs())
            .unwrap()
            .unwrap();
        // Meta records permission bits only, never the file-type bits.
        assert_eq!(run_resolved.mode, Some(0o755));
        let link_file = paths.owner(&rel("link")).expect("link tracked");
        let link_resolved = store
            .timeline()
            .project(0, link_file, store.blobs())
            .unwrap()
            .unwrap();
        assert_eq!(link_resolved.kind, ContentKind::Symlink);
        assert_eq!(link_resolved.bytes, b"a.txt");
        // Reopen: the import survives.
        let reopened = Store::open(fs, "/repo").expect("reopen");
        assert!(reopened
            .timeline()
            .path_state(0)
            .unwrap()
            .owner(&rel("a.txt"))
            .is_some());
        // A second import refuses: the timeline is no longer fresh.
        let mut reopened = reopened;
        let err = reopened
            .import_entries(Vec::<std::io::Result<ImportEntry>>::new())
            .unwrap_err();
        assert!(matches!(err, StoreError::ImportNotFresh), "{err:?}");
    }

    #[test]
    fn empty_root_import_still_writes_the_import_marker() {
        let (_fs, mut store) = fresh_store();
        let report = store
            .import_entries(Vec::<std::io::Result<ImportEntry>>::new())
            .expect("the empty import commits");
        assert!(report.applied.is_empty());
        assert!(store.records().iter().any(
            |entry| matches!(&entry.record, Record::Import { txn, .. } if *txn == report.txn)
        ));
    }

    #[test]
    fn oversized_import_refuses_whole_and_leaves_no_partial_import() {
        let (fs, store) = fresh_store();
        drop(store);
        fs.write(
            Path::new("/repo/.sheaf/config.toml"),
            b"[storage]\nmax_batch_bytes = 128\n",
        )
        .expect("the config");
        let mut store = Store::open(fs.clone(), "/repo").expect("reopen with the cap");
        assert_eq!(store.max_batch_bytes(), 128);
        let big = vec![b'x'; 4096];
        let err = store
            .import_entries(vec![Ok(ImportEntry {
                path: rel("big.txt"),
                bytes: big,
                is_symlink: false,
                mode: 0o100644,
                is_dir: false,
            })])
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Wal(WalError::BatchTooLarge { .. })),
            "{err:?}"
        );
        // No partial import: nothing published, nothing tracked.
        assert!(store.records().is_empty());
        assert!(store.timeline().path_state(0).unwrap().is_empty());
    }

    #[test]
    fn plan_ctx_uses_the_configured_max_text_bytes() {
        let (fs, store) = fresh_store();
        drop(store);
        fs.write(
            Path::new("/repo/.sheaf/config.toml"),
            b"[capture]\nmax_text_bytes = 4096\n",
        )
        .expect("the config");
        let store = Store::open(fs, "/repo").expect("reopen");
        assert_eq!(store.plan_ctx().rules.max_text_bytes, 4096);
    }

    #[test]
    fn malformed_known_config_fails_open() {
        let (fs, _store) = fresh_store();
        fs.write(
            Path::new("/repo/.sheaf/config.toml"),
            b"[storage]\nfsync = 42\n",
        )
        .expect("the config");
        let err = Store::open(fs, "/repo").unwrap_err();
        assert!(matches!(err, StoreError::Config(_)), "{err:?}");
    }

    #[test]
    fn drain_archives_a_mismatched_observation_off_and_consumes_it() {
        let (_fs, mut store) = fresh_store();
        capture(&mut store, "a.txt", b"old");
        let file = store
            .timeline()
            .path_state(0)
            .unwrap()
            .owner(&rel("a.txt"))
            .expect("a.txt is tracked");
        // Newer bytes live on disk, and a third image was observed during a
        // transaction.
        _fs.write(Path::new("/repo/a.txt"), b"newer").expect("the overwrite");
        let drifted = store.blobs().put(b"drifted").expect("the blob");
        let txn = store.next_lsn();
        let plan = TxnPlan {
            id: txn,
            kind: TxnKind::Capture,
            view: 0,
            files: vec![],
            dir: DirPlan::default(),
            writes: vec![MaterializeStep {
                path: rel("a.txt"),
                expect: None,
                write: None,
            }],
            dirs: vec![],
        };
        let image = DriftImage::File {
            blob: drifted,
            executable: false,
        };
        store
            .executor
            .publish(&[
                Record::TxnBegin(plan),
                Record::Drift {
                    txn,
                    step: 0,
                    attempt: 1,
                    image: image.clone(),
                    exhausted: false,
                },
                Record::TxnCommit {
                    txn,
                    drift: vec![],
                },
            ])
            .expect("the observation publishes");
        store.records.extend(store.executor.take_published_records());
        // A live publish records the observation in the durable log exactly
        // as replay does for a recovered stream.
        store.observations.record(
            txn + 1,
            Observation {
                id: txn + 1,
                txn,
                step: 0,
                attempt: 1,
                image,
                exhausted: false,
            },
        );
        // The observation's image ("drifted") is not the live projection:
        // drain archives it as a historical Whole Sheet, OFF, and consumes it
        // in the same commit.
        store.drain_observations().expect("the drain");
        let observation = txn + 1;
        assert!(store.observations().is_consumed(observation));
        let archived: Vec<Sheet> = store
            .records()
            .iter()
            .filter_map(|entry| match &entry.record {
                Record::Sheet(sheet) => Some(sheet.clone()),
                _ => None,
            })
            .filter(|sheet| {
                matches!(&sheet.payload, SheetPayload::Whole { blob, .. } if *blob == drifted)
            })
            .collect();
        assert_eq!(archived.len(), 1);
        assert_eq!(archived[0].file_id, file);
        // The archived sheet is OFF: not in the file's mask, and the live
        // projection is untouched (no materialization over the tree).
        let mask = store.timeline().mask(0, file).unwrap();
        assert!(!mask.contains(archived[0].id));
        let resolved = store.timeline().project(0, file, store.blobs()).unwrap().unwrap();
        assert_eq!(resolved.bytes, b"old");
    }

    #[test]
    fn reopen_installs_no_duplicate_rows() {
        let (fs, mut store) = fresh_store();
        capture(&mut store, "a.txt", b"hello");
        let before = store.records().len();
        // Reopen: the replay cache and the writer delta agree — no adopted
        // or recovery rows are duplicated.
        let mut reopened = Store::open(fs, "/repo").expect("reopen");
        assert_eq!(reopened.records().len(), before);
        capture(&mut reopened, "b.txt", b"world");
        let begins = reopened
            .records()
            .iter()
            .filter(|entry| matches!(entry.record, Record::TxnBegin(_)))
            .count();
        assert_eq!(begins, 2);
    }
}