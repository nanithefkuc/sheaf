//! Transaction execution (design §3.9).
//!
//! [`Executor::execute`] implements the protocol:
//!
//! 1. put every new blob durably and verify that every referenced blob exists
//!    (§6.1 `publish_batch` step 1);
//! 2. preflight every `expect` and every directory precondition, returning
//!    [`ExecError::Drift`] without touching the WAL or the worktree on any
//!    mismatch (the caller captures the drift and re-plans, I2);
//! 3. reserve the private staging directory exclusively, then append and
//!    *publish* one batch containing `TxnBegin` followed by the transaction's
//!    new `Sheet`/`DirOp` records. A batch is atomic under torn-tail recovery,
//!    so the intent and its records become durable together or not at all. No
//!    tracked-path mutation or displacement happens before the intent is
//!    published;
//! 4. materialize each step through its staging slot
//!    ([`crate::materialize`]), publishing `Drift` observations as races are
//!    found;
//! 5. append and publish `TxnCommit { txn, drift }`.
//!
//! Mask changes are carried by `TxnPlan.files`/`TxnPlan.dir`, not as separate
//! records. Recovery ([`mod@crate::recover`]) reuses the same materializer to
//! roll a durable intent forward.

use std::fmt;
use std::sync::Arc;

use sheaf_core::blob::{BlobHash, hash_bytes};
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::{Lsn, TxnId};
use sheaf_core::sheet::{Sheet, SheetPayload};
use sheaf_core::txn::{DirStep, TxnKind, TxnPlan};

use crate::blobs::{BlobStore, BlobStoreError};
use crate::fs::Fs;
use crate::materialize::{Materializer, StepOutcome};
use crate::metrics::StoreIoMetrics;
use crate::observations::ObservationLog;
use crate::record::Record;
use crate::staging::{Staging, StagingError, StagingOwner};
use crate::wal::{WalError, WalRecord, WalWriter};
use crate::worktree::{Drift, ObservedImage, Worktree, WorktreeError, matches};

#[derive(Debug, thiserror::Error)]
pub enum ExecError {
    #[error(transparent)]
    Wal(#[from] WalError),
    #[error(transparent)]
    Blob(#[from] BlobStoreError),
    #[error(transparent)]
    Worktree(#[from] WorktreeError),
    #[error(transparent)]
    Staging(#[from] StagingError),
    #[error(transparent)]
    Materialize(#[from] crate::materialize::MaterializeError),
    #[error(
        "new blob {} was supplied with bytes hashing to {}",
        sheaf_core::blob::hash_hex(.expected),
        sheaf_core::blob::hash_hex(.actual)
    )]
    BlobHashMismatch {
        expected: BlobHash,
        actual: BlobHash,
    },
    #[error("write step {path} references missing blob {}", sheaf_core::blob::hash_hex(.blob))]
    MissingBlob { path: RelPath, blob: BlobHash },
    #[error("{kind} record references missing blob {}", sheaf_core::blob::hash_hex(.blob))]
    MissingRecordBlob { kind: &'static str, blob: BlobHash },
    #[error("TxnBegin {txn} must be the next WAL record at lsn {next}")]
    IntentLsn { txn: TxnId, next: Lsn },
    #[error("new record {index} declares lsn {declared}, expected {expected}")]
    RecordLsn {
        index: usize,
        declared: Lsn,
        expected: Lsn,
    },
    #[error("preflight drift: {paths:?}")]
    Drift { paths: Vec<Drift> },
    #[error("the transaction's batch exceeds the write cap of {cap} bytes")]
    BatchTooLarge { cap: u64 },
}

/// Per-step outcome of an executed or recovered transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct StepReport {
    /// Steps whose `write` (or directory change) was applied.
    pub applied: Vec<RelPath>,
    /// Steps already in their `write` state.
    pub skipped: Vec<RelPath>,
    /// Steps whose on-disk state was neither `expect` nor `write`.
    pub drift: Vec<Drift>,
}

/// What [`Executor::execute`] did (§3.9 step 5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecReport {
    pub txn: TxnId,
    pub applied: Vec<RelPath>,
    pub skipped: Vec<RelPath>,
    pub drift: Vec<Drift>,
}

type TestHook = Box<dyn FnMut(&TxnPlan, &Worktree) + Send>;

/// Executes transaction plans against one WAL, blob store, worktree, and
/// staging root.
pub struct Executor {
    fs: Arc<dyn Fs>,
    wal: WalWriter,
    blobs: BlobStore,
    worktree: Worktree,
    staging: Staging,
    max_exchanges: u32,
    store_id: u64,
    generation: u64,
    hook: Option<TestHook>,
    metrics: Arc<StoreIoMetrics>,
}

impl fmt::Debug for Executor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Executor")
            .field("wal", &self.wal)
            .field("blobs", &self.blobs)
            .field("worktree", &self.worktree)
            .field("max_exchanges", &self.max_exchanges)
            .field("store_id", &self.store_id)
            .field("generation", &self.generation)
            .field("hooked", &self.hook.is_some())
            .finish()
    }
}

impl Executor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        fs: Arc<dyn Fs>,
        wal: WalWriter,
        blobs: BlobStore,
        worktree: Worktree,
        staging: Staging,
        max_exchanges: u32,
        store_id: u64,
        generation: u64,
    ) -> Self {
        Executor {
            fs,
            wal,
            blobs,
            worktree,
            staging,
            max_exchanges,
            store_id,
            generation,
            hook: None,
            metrics: Arc::new(StoreIoMetrics::default()),
        }
    }

    /// Attaches shared store I/O metrics to this executor.
    pub fn set_metrics(&mut self, metrics: Arc<StoreIoMetrics>) {
        self.wal.set_metrics(Arc::clone(&metrics));
        self.metrics = metrics;
    }

    /// The Lsn (and therefore `TxnId`) the next `TxnBegin` will receive.
    pub fn next_lsn(&self) -> Lsn {
        self.wal.next_lsn()
    }

    /// True when the underlying WAL has staged batches awaiting `sync_wal`.
    pub fn wal_has_pending_sync(&self) -> bool {
        self.wal.has_pending_sync()
    }

    /// True when the underlying WAL writer is poisoned after an I/O failure.
    pub fn wal_is_poisoned(&self) -> bool {
        self.wal.is_poisoned()
    }

    pub(crate) fn poison_wal(&mut self) {
        self.wal.poison();
    }

    /// Appends a single-frame non-materializing capture transaction into the
    /// WAL **without** calling `wal.sync()` yet (for group commit). Returns
    /// `Ok(None)` when the plan is ineligible or exceeds `max_batch_bytes`
    /// when combined with `TxnCommit` (caller should flush any staged group
    /// and execute normally).
    pub fn append_single_frame_capture_unsynced(
        &mut self,
        plan: &TxnPlan,
        records: &[Record],
        new_blobs: &[(BlobHash, Vec<u8>)],
    ) -> Result<Option<ExecReport>, ExecError> {
        let needs_staging = !plan.writes.is_empty() || !plan.dirs.is_empty();
        if plan.kind != TxnKind::Capture || needs_staging || self.hook.is_some() {
            return Ok(None);
        }
        self.put_new_blobs(new_blobs)?;
        if let Some((path, blob)) = missing_blob(&self.blobs, plan)? {
            return Err(ExecError::MissingBlob { path, blob });
        }
        validate_record_blobs(&self.blobs, records)?;
        self.validate_batch(plan, records)?;
        let mut single = Vec::with_capacity(records.len() + 2);
        single.push(Record::TxnBegin(plan.clone()));
        single.extend_from_slice(records);
        single.push(Record::TxnCommit {
            txn: plan.id,
            drift: Vec::new(),
        });
        match self.wal.append_batch(&single) {
            Ok(_) => {
                self.metrics.record_single_frame_txn();
                Ok(Some(ExecReport {
                    txn: plan.id,
                    applied: Vec::new(),
                    skipped: Vec::new(),
                    drift: Vec::new(),
                }))
            }
            Err(WalError::BatchTooLarge { .. }) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    /// Flushes any staged group-commit WAL batches through one durability
    /// barrier (one segment sync + one `HIGHWATER` acknowledgement).
    pub fn sync_wal(&mut self, grouped_txns: u64) -> Result<(), ExecError> {
        if self.wal.has_pending_sync() {
            self.wal.sync()?;
            if grouped_txns > 0 {
                self.metrics.record_group_commit(grouped_txns);
            }
        }
        Ok(())
    }

    /// Appends `records` as one batch and publishes it (the §6.1 durability
    /// barrier). Used for records that are not part of a full plan — `Drift`
    /// observations are published through [`crate::materialize`], while
    /// `Consume` and `Chapter` records ride their own batches here.
    pub fn publish(&mut self, records: &[Record]) -> Result<(), ExecError> {
        self.wal.append_batch(records)?;
        self.wal.sync()?;
        Ok(())
    }

    /// Drains the published-record delta from the underlying WAL
    /// ([`WalWriter::take_published_records`]): the records appended through
    /// this executor and successfully published since the previous drain,
    /// moved out (never cloned again). Every append+publish path feeds it —
    /// executed transactions, `Drift` observations published during
    /// materialization, recovery roll-forward commits, chapters, and
    /// metadata batches. Records that merely existed at open (adopted frames)
    /// are never tracked; see [`WalWriter::take_published_records`] for the
    /// full contract and the caller's drain points.
    pub fn take_published_records(&mut self) -> Vec<WalRecord> {
        self.wal.take_published_records()
    }

    /// The write cap (`storage.max_batch_bytes`) in force for this WAL.
    pub fn max_batch_bytes(&self) -> u64 {
        self.wal.max_batch_bytes()
    }

    pub fn worktree(&self) -> &Worktree {
        &self.worktree
    }

    pub fn blobs(&self) -> &BlobStore {
        &self.blobs
    }

    pub fn staging(&self) -> &Staging {
        &self.staging
    }

    /// Runs `hook` after the intent is durable and before the first step.
    ///
    /// Test seam for mid-execution drift: the worktree is re-checked per step,
    /// so a modification here must be reported, never overwritten.
    #[doc(hidden)]
    pub fn set_test_hook(&mut self, hook: impl FnMut(&TxnPlan, &Worktree) + Send + 'static) {
        self.hook = Some(Box::new(hook));
    }

    /// Executes `plan` and returns the applied/skipped/drift steps.
    ///
    /// `records` are the transaction's new `Sheet`/`DirOp` records. They are
    /// appended in the same WAL batch as the intent, so a crash cannot retain
    /// the intent without them (or vice versa). A `TxnBegin` at `plan.id`
    /// followed by declared Lsns `plan.id + 1, plan.id + 2, …` is required;
    /// anything else is rejected before an intent is written.
    ///
    /// `observations` is the store's durable observation log: `Drift` records
    /// published during materialization are recorded in it (for dedup and GC
    /// roots), and it is consulted so a re-observed displacement reuses its id.
    pub fn execute(
        &mut self,
        plan: &TxnPlan,
        records: &[Record],
        new_blobs: &[(BlobHash, Vec<u8>)],
        observations: &mut ObservationLog,
    ) -> Result<ExecReport, ExecError> {
        self.put_new_blobs(new_blobs)?;
        if let Some((path, blob)) = missing_blob(&self.blobs, plan)? {
            return Err(ExecError::MissingBlob { path, blob });
        }
        validate_record_blobs(&self.blobs, records)?;
        self.validate_batch(plan, records)?;
        let drift = preflight(&self.worktree, plan)?;
        if !drift.is_empty() {
            return Err(ExecError::Drift { paths: drift });
        }
        // The write cap is enforced by `append_batch` before any byte is
        // written, so an oversized intent is refused before it is published.
        // Reserve the private staging directory exclusively (§3.9 step 2) only
        // when the plan actually materializes worktree changes; metadata-only
        // plans (captures, imports) never touch staging slots.
        let needs_staging = !plan.writes.is_empty() || !plan.dirs.is_empty();
        let owner = StagingOwner {
            store_id: self.store_id,
            generation: self.generation,
            txn: plan.id,
        };
        // Fast path for non-materializing capture transactions: encode
        // `[TxnBegin, records..., TxnCommit]` into a single atomic WAL batch
        // and publish with one durability barrier instead of two. Falls back
        // to the two-frame path if adding `TxnCommit` would cross
        // `max_batch_bytes`. Materializing transactions (including stale-write
        // captures that carry `writes` or `dirs`) and hooked test plans always
        // preserve the two-frame intent -> materialize -> commit protocol.
        if plan.kind == TxnKind::Capture && !needs_staging && self.hook.is_none() {
            let mut single = Vec::with_capacity(records.len() + 2);
            single.push(Record::TxnBegin(plan.clone()));
            single.extend_from_slice(records);
            single.push(Record::TxnCommit {
                txn: plan.id,
                drift: Vec::new(),
            });
            match self.wal.append_batch(&single) {
                Ok(_) => {
                    self.wal.sync()?;
                    self.metrics.record_single_frame_txn();
                    return Ok(ExecReport {
                        txn: plan.id,
                        applied: Vec::new(),
                        skipped: Vec::new(),
                        drift: Vec::new(),
                    });
                }
                Err(WalError::BatchTooLarge { .. }) => {
                    // Fall through to two-frame protocol if intent alone fits.
                }
                Err(err) => return Err(err.into()),
            }
        }

        if needs_staging {
            self.staging.reserve(&owner)?;
        }

        // Append and publish the intent batch: TxnBegin + the new records.
        let mut batch = Vec::with_capacity(records.len() + 1);
        batch.push(Record::TxnBegin(plan.clone()));
        batch.extend_from_slice(records);
        self.wal.append_batch(&batch)?;
        self.wal.sync()?;

        if let Some(hook) = &mut self.hook {
            hook(plan, &self.worktree);
        }

        // Materialize every step through its staging slot.
        let report = if needs_staging {
            self.materialize_plan(plan, observations)?
        } else {
            StepReport::default()
        };
        let drift_paths: Vec<RelPath> = report.drift.iter().map(|drift| drift.path.clone()).collect();

        // Append and publish the commit.
        self.wal.append_batch(&[Record::TxnCommit {
            txn: plan.id,
            drift: drift_paths,
        }])?;
        self.wal.sync()?;
        self.metrics.record_two_frame_txn();

        // Post-commit cleanup (§3.9): remove the staging directory once empty.
        // Any parked drift entry still in a slot is retained untouched so
        // `sheaf recover --txn` can still export it.
        if needs_staging {
            let _ = self
                .staging
                .cleanup(&owner, &self.blobs, &self.worktree, &|_, _| false);
        }

        Ok(ExecReport {
            txn: plan.id,
            applied: report.applied,
            skipped: report.skipped,
            drift: report.drift,
        })
    }

    /// Applies every write step and directory step in plan order through the
    /// staged materializer.
    fn materialize_plan(
        &mut self,
        plan: &TxnPlan,
        observations: &mut ObservationLog,
    ) -> Result<StepReport, ExecError> {
        let mut report = StepReport::default();
        {
            let mut materializer = Materializer::new(
                &*self.fs,
                &self.blobs,
                &self.worktree,
                &self.staging,
                &mut self.wal,
                observations,
                self.max_exchanges,
            );
            for (index, step) in plan.writes.iter().enumerate() {
                let step_index = u32::try_from(index).unwrap_or(u32::MAX);
                match materializer.apply_write(plan.id, step_index, step)? {
                    StepOutcome::Applied => report.applied.push(step.path.clone()),
                    StepOutcome::Skipped => report.skipped.push(step.path.clone()),
                    StepOutcome::Drift { observation } | StepOutcome::Exhausted { observation } => {
                        report.drift.push(Drift {
                            path: step.path.clone(),
                            observed: None,
                            observation,
                        });
                    }
                }
            }
            for (index, dir) in plan.dirs.iter().enumerate() {
                let step_index = u32::try_from(plan.writes.len() + index).unwrap_or(u32::MAX);
                match materializer.apply_dir(plan.id, step_index, dir)? {
                    StepOutcome::Applied => report.applied.push(dir.path.clone()),
                    StepOutcome::Skipped => report.skipped.push(dir.path.clone()),
                    StepOutcome::Drift { observation } | StepOutcome::Exhausted { observation } => {
                        report.drift.push(Drift {
                            path: dir.path.clone(),
                            observed: None,
                            observation,
                        });
                    }
                }
            }
        }
        Ok(report)
    }

    /// Rejects a batch whose intent does not start at the next Lsn or whose
    /// id-carrying records do not continue with consecutive Lsns.
    fn validate_batch(&self, plan: &TxnPlan, records: &[Record]) -> Result<(), ExecError> {
        let next = self.wal.next_lsn();
        if plan.id != next {
            return Err(ExecError::IntentLsn { txn: plan.id, next });
        }
        for (index, record) in records.iter().enumerate() {
            let Some(declared) = record.declared_lsn() else {
                continue;
            };
            let offset = 1 + u64::try_from(index).map_err(|_| WalError::LsnExhausted)?;
            let expected = plan.id.checked_add(offset).ok_or(WalError::LsnExhausted)?;
            if declared != expected {
                return Err(ExecError::RecordLsn {
                    index,
                    declared,
                    expected,
                });
            }
        }
        Ok(())
    }

    fn put_new_blobs(&self, new_blobs: &[(BlobHash, Vec<u8>)]) -> Result<(), ExecError> {
        for (expected, bytes) in new_blobs {
            let actual = hash_bytes(bytes);
            if actual != *expected {
                return Err(ExecError::BlobHashMismatch {
                    expected: *expected,
                    actual,
                });
            }
        }
        let mut batch = self.blobs.batch();
        for (_, bytes) in new_blobs {
            batch.put(bytes)?;
        }
        batch.finish()?;
        Ok(())
    }
}

/// Rejects a record batch that references a `Whole` blob missing from the
/// store. Blobs must be durable before the WAL record that names them.
fn validate_record_blobs(blobs: &BlobStore, records: &[Record]) -> Result<(), ExecError> {
    for record in records {
        let Some((kind, blob)) = whole_blob(record) else {
            continue;
        };
        if !blobs.contains(&blob)? {
            return Err(ExecError::MissingRecordBlob { kind, blob });
        }
    }
    Ok(())
}

pub(crate) fn whole_blob(record: &Record) -> Option<(&'static str, BlobHash)> {
    match record {
        Record::Sheet(sheet) => sheet_blob("sheet", sheet),
        Record::Compact { result, .. } => sheet_blob("compact", result),
        Record::Regenesis { base, .. } => sheet_blob("regenesis", base),
        _ => None,
    }
}

fn sheet_blob(kind: &'static str, sheet: &Sheet) -> Option<(&'static str, BlobHash)> {
    match &sheet.payload {
        SheetPayload::Whole { blob, .. } => Some((kind, *blob)),
        _ => None,
    }
}

/// The first write step whose blob is absent from the store.
pub(crate) fn missing_blob(
    blobs: &BlobStore,
    plan: &TxnPlan,
) -> Result<Option<(RelPath, BlobHash)>, BlobStoreError> {
    for step in &plan.writes {
        if let Some(image) = &step.write {
            if !blobs.contains(&image.blob)? {
                return Ok(Some((step.path.clone(), image.blob)));
            }
        }
    }
    Ok(None)
}

/// Checks every `expect` and every directory precondition without writing.
fn preflight(worktree: &Worktree, plan: &TxnPlan) -> Result<Vec<Drift>, WorktreeError> {
    let mut drift = Vec::new();
    for step in &plan.writes {
        let observed = worktree.image(&step.path)?;
        if !matches(observed.as_ref(), step.expect.as_ref()) {
            drift.push(Drift {
                path: step.path.clone(),
                observed,
                observation: None,
            });
        }
    }
    for step in ordered_dirs(&plan.dirs) {
        let observed = worktree.image(&step.path)?;
        if !dir_precondition_holds(step, observed, worktree)? {
            drift.push(Drift {
                path: step.path.clone(),
                observed,
                observation: None,
            });
        }
    }
    drift.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(drift)
}

/// Preconditions for a directory step: creating accepts absent or a directory;
/// removing accepts absent or an empty directory.
fn dir_precondition_holds(
    step: &DirStep,
    observed: Option<ObservedImage>,
    worktree: &Worktree,
) -> Result<bool, WorktreeError> {
    match (step.create, observed) {
        (true, None | Some(ObservedImage::Dir { .. })) => Ok(true),
        (true, Some(ObservedImage::File { .. } | ObservedImage::Symlink { .. })) => Ok(false),
        (false, None) => Ok(true),
        (false, Some(ObservedImage::Dir { .. })) => worktree.dir_is_empty(&step.path),
        (false, Some(ObservedImage::File { .. } | ObservedImage::Symlink { .. })) => Ok(false),
    }
}

/// Creations shallowest first, then removals deepest first.
fn ordered_dirs(dirs: &[DirStep]) -> Vec<&DirStep> {
    let mut ordered: Vec<&DirStep> = dirs.iter().collect();
    ordered.sort_by(|a, b| match (a.create, b.create) {
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        (true, true) => component_cmp(&a.path, &b.path),
        (false, false) => depth(&b.path)
            .cmp(&depth(&a.path))
            .then_with(|| component_cmp(&a.path, &b.path)),
    });
    ordered
}

fn component_cmp(a: &RelPath, b: &RelPath) -> std::cmp::Ordering {
    a.as_str().split('/').cmp(b.as_str().split('/'))
}

fn depth(path: &RelPath) -> usize {
    path.as_str().split('/').count()
}