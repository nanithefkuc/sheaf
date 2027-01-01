//! Startup recovery of pending transactions (design §3.9, §10.1 #11).
//!
//! Every `TxnBegin` without a `TxnCommit` is rolled forward: the plan is
//! deterministic, so recovery re-runs it. Each step is re-checked first and
//! accepts either its `expect` (apply `write`) or its `write` (already done).
//! Any other content is drift: it is left untouched (I2), reported with the
//! observed image so the caller can capture it as an `actor = recovery`
//! Sheet, and named in the appended `TxnCommit`.
//!
//! A pending intent whose blobs are missing is a hard error. The protocol
//! makes that unreachable (blobs are durable before `TxnBegin`), so it can
//! only indicate a damaged store.

use std::collections::BTreeMap;
use std::sync::Arc;

use sheaf_core::blob::{BlobHash, hash_hex};
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::{Lsn, TxnId};
use sheaf_core::txn::{TxnKind, TxnPlan};

use crate::blobs::{BlobStore, BlobStoreError};
use crate::exec::{StepReport, missing_blob};
use crate::fs::Fs;
use crate::materialize::{Materializer, StepOutcome};
use crate::observations::{Observation, ObservationLog};
use crate::record::Record;
use crate::staging::{Staging, StagingOwner};
use crate::wal::{WalError, WalRecord, WalWriter};
use crate::worktree::{Drift, Worktree, WorktreeError};

#[derive(Debug, thiserror::Error)]
pub enum RecoveryError {
    #[error(transparent)]
    Wal(#[from] WalError),
    #[error(transparent)]
    Blob(#[from] BlobStoreError),
    #[error(transparent)]
    Worktree(#[from] WorktreeError),
    #[error(transparent)]
    Staging(#[from] crate::staging::StagingError),
    #[error(transparent)]
    Materialize(#[from] crate::materialize::MaterializeError),
    #[error(
        "pending transaction {txn} writes {path} from missing blob {}",
        hash_hex(.blob)
    )]
    MissingBlob {
        txn: TxnId,
        path: RelPath,
        blob: BlobHash,
    },
}

/// What recovering one pending transaction did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveredTxn {
    pub txn: TxnId,
    pub begin_lsn: Lsn,
    pub kind: TxnKind,
    pub applied: Vec<RelPath>,
    pub skipped: Vec<RelPath>,
    /// Paths whose content was neither the old nor the new projection; they
    /// were left untouched and must be captured as `actor = recovery` Sheets.
    pub drift: Vec<Drift>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Pending transactions in `TxnId` (record LSN) order.
    pub transactions: Vec<RecoveredTxn>,
}

impl RecoveryReport {
    pub fn is_empty(&self) -> bool {
        self.transactions.is_empty()
    }
}

/// Rolls every pending intent forward and appends its `TxnCommit`.
///
/// `records` is the caller's complete replay stream — the snapshot base
/// prepended to the WAL suffix, in Lsn order — so a pending intent that
/// predates a repair generation is rolled forward too. `writer` must have
/// been opened from the same WAL those records were read from (opening the
/// writer repairs a torn tail and adopts unacknowledged frames first). Pending
/// intents are validated as a group before any worktree change, so a damaged
/// plan cannot leave an earlier recovery half-applied. Each step is resumed
/// through its staging slot via [`Materializer`], so a crash mid-materialization
/// is rolled forward identically to a first attempt: the slot and path are
/// inspected, a parked user image is deduplicated against the `Drift` records
/// already in the WAL, and an exhausted step is never restarted.
///
/// The transaction's staging directory is resumed under its original identity
/// `(store_id, txn)` — across repair generations — and is never re-reserved
/// over an occupied directory: any other `OWNER` problem is an explicit
/// error.
#[allow(clippy::too_many_arguments)]
pub fn recover(
    records: &[WalRecord],
    writer: &mut WalWriter,
    blobs: &BlobStore,
    worktree: &Worktree,
    staging: &Staging,
    fs: &Arc<dyn Fs>,
    max_exchanges: u32,
    store_id: u64,
    generation: u64,
) -> Result<RecoveryReport, RecoveryError> {
    // Scan for pending intents, and build the observation log so dedup and
    // exhaustion see the `Drift`/`Consume` records a crashed attempt left.
    let mut pending: BTreeMap<TxnId, (Lsn, TxnPlan)> = BTreeMap::new();
    let mut observations = ObservationLog::default();
    let mut current_txn: Option<TxnId> = None;
    for entry in records {
        match &entry.record {
            Record::TxnBegin(plan) => {
                pending.insert(plan.id, (entry.lsn, plan.clone()));
                current_txn = Some(plan.id);
            }
            Record::TxnCommit { txn, .. } => {
                pending.remove(txn);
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
            _ => {}
        }
    }

    for (txn, (_, plan)) in &pending {
        if let Some((path, blob)) = missing_blob(blobs, plan)? {
            return Err(RecoveryError::MissingBlob {
                txn: *txn,
                path,
                blob,
            });
        }
    }

    let mut transactions = Vec::with_capacity(pending.len());
    for (txn, (begin_lsn, plan)) in pending {
        // Resume the transaction's staging directory under its original
        // identity — `(store_id, txn)` — reserving it when the crash preceded
        // the reservation. The OWNER's `generation` records the generation
        // that reserved the directory; a pending intent rolled forward across
        // a repair generation resumes its original directory (whose OWNER may
        // carry the older generation), and any other OWNER problem is an
        // explicit error, never a silent re-reservation over an occupied
        // directory.
        let needs_staging = !plan.writes.is_empty() || !plan.dirs.is_empty();
        let mut report = StepReport::default();
        if needs_staging {
            let owner = StagingOwner {
                store_id,
                generation,
                txn,
            };
            staging.resume_or_reserve(&owner)?;
            let mut materializer = Materializer::new(
                &**fs,
                blobs,
                worktree,
                staging,
                &mut *writer,
                &mut observations,
                max_exchanges,
            );
            for (index, step) in plan.writes.iter().enumerate() {
                let step_index = u32::try_from(index).unwrap_or(u32::MAX);
                let outcome = materializer.apply_write(txn, step_index, step)?;
                push_outcome(&mut report, &step.path, outcome);
            }
            for (index, dir) in plan.dirs.iter().enumerate() {
                let step_index = u32::try_from(plan.writes.len() + index).unwrap_or(u32::MAX);
                let outcome = materializer.apply_dir(txn, step_index, dir)?;
                push_outcome(&mut report, &dir.path, outcome);
            }
        }
        let drift: Vec<RelPath> = report.drift.iter().map(|drift| drift.path.clone()).collect();
        writer.append_batch(&[Record::TxnCommit { txn, drift }])?;
        writer.sync()?;
        transactions.push(RecoveredTxn {
            txn,
            begin_lsn,
            kind: plan.kind,
            applied: report.applied,
            skipped: report.skipped,
            drift: report.drift,
        });
    }
    Ok(RecoveryReport { transactions })
}

fn push_outcome(report: &mut StepReport, path: &RelPath, outcome: StepOutcome) {
    match outcome {
        StepOutcome::Applied => report.applied.push(path.clone()),
        StepOutcome::Skipped => report.skipped.push(path.clone()),
        StepOutcome::Drift { observation } | StepOutcome::Exhausted { observation } => {
            report.drift.push(Drift {
                path: path.clone(),
                observed: None,
                observation,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::Arc;

    use sheaf_core::blob::hash_bytes;
    use sheaf_core::dirop::RelPath;
    use sheaf_core::sheet::ContentKind;
    use sheaf_core::txn::{DirStep, FileImage, MaterializeStep, TxnKind};

    use crate::fs::{Fault, FaultFs, Fs};
    use crate::materialize::MaterializeError;
    use crate::verify::verify;
    use crate::wal::{FIRST_LSN, WalOptions, WalReader, WalWriter};
    use crate::worktree::{ObservedImage, Worktree};

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn rel(path: &str) -> RelPath {
        RelPath::new(path).unwrap()
    }

    fn image(kind: ContentKind, bytes: &[u8], mode: u32) -> FileImage {
        FileImage {
            kind,
            blob: hash_bytes(bytes),
            mode,
        }
    }

    /// Fixture store identity and generation for recovery tests.
    const STORE_ID: u64 = 7;
    const GENERATION: u64 = 1;
    const MAX_EXCHANGES: u32 = 3;

    struct Store {
        fs: FaultFs,
        blobs: BlobStore,
        worktree: Worktree,
        staging: Staging,
        writer: WalWriter,
        opts: WalOptions,
    }

    impl Store {
        fn new() -> Self {
            let fs = FaultFs::new();
            for dir in ["wal", "blobs", "worktree"] {
                fs.create_dir_all(&p(&format!("/store/{dir}"))).unwrap();
            }
            fs.sync_dir(&p("/store/wal")).unwrap();
            fs.sync_dir(&p("/store/blobs")).unwrap();
            fs.sync_dir(&p("/store/worktree")).unwrap();
            fs.sync_dir(&p("/store")).unwrap();
            let opts = WalOptions::default();
            let (writer, _) =
                WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), opts.clone()).unwrap();
            Store {
                blobs: BlobStore::open(Arc::new(fs.clone()), p("/store/blobs")),
                worktree: Worktree::new(Arc::new(fs.clone()), p("/store/worktree")),
                staging: Staging::new(Arc::new(fs.clone()), p("/store/worktree")),
                fs,
                writer,
                opts,
            }
        }

        fn reader(&self) -> WalReader {
            WalReader::open(
                Arc::new(self.fs.clone()),
                p("/store/wal"),
                self.opts.clone(),
            )
            .unwrap()
            .0
        }

        fn reopen(mut self) -> Self {
            let (writer, _) = WalWriter::open(
                Arc::new(self.fs.clone()),
                p("/store/wal"),
                self.opts.clone(),
            )
            .unwrap();
            self.writer = writer;
            self
        }

        fn append_begin(&mut self, mut plan: TxnPlan, blobs: &[&[u8]]) -> TxnPlan {
            plan.id = self.writer.next_lsn();
            for bytes in blobs {
                self.blobs.put(bytes).unwrap();
            }
            self.writer
                .append_batch(&[Record::TxnBegin(plan.clone())])
                .unwrap();
            self.writer.sync().unwrap();
            plan
        }

        fn recover(&mut self) -> RecoveryReport {
            self.recover_in_generation(GENERATION)
        }

        fn recover_in_generation(&mut self, generation: u64) -> RecoveryReport {
            let records = self.reader().read_all().into_result().unwrap();
            let fs: Arc<dyn Fs> = Arc::new(self.fs.clone());
            recover(
                &records,
                &mut self.writer,
                &self.blobs,
                &self.worktree,
                &self.staging,
                &fs,
                MAX_EXCHANGES,
                STORE_ID,
                generation,
            )
            .unwrap()
        }

        fn records(&self) -> Vec<Record> {
            self.reader()
                .read_all()
                .into_result()
                .unwrap()
                .into_iter()
                .map(|entry| entry.record)
                .collect()
        }

        fn verify(&self) -> crate::verify::VerifyReport {
            verify(Arc::new(self.fs.clone()), &p("/store"), &self.opts)
        }
    }

    fn plan(writes: Vec<MaterializeStep>, dirs: Vec<DirStep>) -> TxnPlan {
        TxnPlan {
            id: 0,
            kind: TxnKind::Undo,
            view: 1,
            files: Vec::new(),
            dir: Default::default(),
            writes,
            dirs,
        }
    }

    #[test]
    fn rolls_a_pending_intent_forward() {
        let mut store = Store::new();
        store
            .worktree
            .write_file(&rel("a"), b"old a", 0o644)
            .unwrap();
        store
            .worktree
            .write_file(&rel("b"), b"old b", 0o644)
            .unwrap();
        let new_a = b"new a".to_vec();
        let new_b = b"new b".to_vec();
        let plan = store.append_begin(
            plan(
                vec![
                    MaterializeStep {
                        path: rel("a"),
                        expect: Some(image(ContentKind::Text, b"old a", 0o644)),
                        write: Some(image(ContentKind::Text, &new_a, 0o644)),
                    },
                    MaterializeStep {
                        path: rel("b"),
                        expect: Some(image(ContentKind::Text, b"old b", 0o644)),
                        write: Some(image(ContentKind::Text, &new_b, 0o644)),
                    },
                ],
                Vec::new(),
            ),
            &[&new_a, &new_b],
        );
        // Simulate a crash after the first step.
        store.worktree.write_file(&rel("a"), &new_a, 0o644).unwrap();

        let report = store.recover();
        assert_eq!(report.transactions.len(), 1);
        let txn = &report.transactions[0];
        assert_eq!(txn.txn, plan.id);
        assert_eq!(txn.kind, TxnKind::Undo);
        assert_eq!(txn.applied, vec![rel("b")]);
        assert_eq!(txn.skipped, vec![rel("a")]);
        assert!(txn.drift.is_empty());
        assert_eq!(
            store.worktree.image(&rel("a")).unwrap().unwrap().mode(),
            0o644
        );
        assert_eq!(
            store
                .reader()
                .read_all()
                .into_result()
                .unwrap()
                .last()
                .unwrap()
                .record,
            Record::TxnCommit {
                txn: plan.id,
                drift: Vec::new(),
            }
        );
        let verify = store.verify();
        assert!(verify.pending_transactions.is_empty());
        assert!(verify.is_clean());
    }

    #[test]
    fn already_complete_work_is_skipped() {
        let mut store = Store::new();
        store.worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
        let new = b"new".to_vec();
        let plan = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old", 0o644)),
                    write: Some(image(ContentKind::Text, &new, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new],
        );
        store.worktree.write_file(&rel("a"), &new, 0o644).unwrap();

        let report = store.recover();
        assert_eq!(report.transactions[0].skipped, vec![rel("a")]);
        assert!(report.transactions[0].applied.is_empty());
        assert_eq!(
            store
                .worktree
                .image(&rel("a"))
                .unwrap()
                .map(|image| image.mode()),
            Some(0o644)
        );
        let records = store.records();
        assert!(records.contains(&Record::TxnCommit {
            txn: plan.id,
            drift: Vec::new(),
        }));
    }

    #[test]
    fn symlink_mode_is_ignored_by_recovery_idempotence() {
        let mut store = Store::new();
        store
            .worktree
            .write_symlink(&rel("link"), b"target")
            .unwrap();
        let plan = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("link"),
                    expect: None,
                    write: Some(FileImage {
                        kind: ContentKind::Symlink,
                        blob: hash_bytes(b"target"),
                        // Not the platform's lstat mode; matching ignores it.
                        mode: 0o644,
                    }),
                }],
                Vec::new(),
            ),
            &[b"target"],
        );
        let report = store.recover();
        let txn = &report.transactions[0];
        assert_eq!(txn.skipped, vec![rel("link")]);
        assert!(txn.drift.is_empty());
        assert_eq!(
            store.worktree.image(&rel("link")).unwrap(),
            Some(ObservedImage::Symlink {
                blob: hash_bytes(b"target"),
                mode: 0o777,
            })
        );
        assert_eq!(
            store.records().last().unwrap(),
            &Record::TxnCommit {
                txn: plan.id,
                drift: Vec::new(),
            }
        );
    }

    #[test]
    fn drifted_content_is_reported_and_never_overwritten() {
        let mut store = Store::new();
        store.worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
        let new = b"new".to_vec();
        let plan = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old", 0o644)),
                    write: Some(image(ContentKind::Text, &new, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new],
        );
        // An external writer wins the race after the intent.
        store
            .worktree
            .write_file(&rel("a"), b"external", 0o600)
            .unwrap();

        let report = store.recover();
        let txn = &report.transactions[0];
        assert_eq!(
            txn.drift,
            vec![Drift {
                path: rel("a"),
                observed: None,
                // The drift was published as a durable `Drift` observation
                // during roll-forward: the WAL's second record (the intent
                // is the first).
                observation: Some(2),
            }]
        );
        assert_eq!(
            store.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"external"),
                mode: 0o600,
            })
        );
        assert_eq!(
            store.records().last().unwrap(),
            &Record::TxnCommit {
                txn: plan.id,
                drift: vec![rel("a")],
            }
        );
    }

    #[test]
    fn missing_blob_is_a_hard_error_and_blocks_all_recovery() {
        let mut store = Store::new();
        store
            .worktree
            .write_file(&rel("a"), b"old a", 0o644)
            .unwrap();
        store
            .worktree
            .write_file(&rel("b"), b"old b", 0o644)
            .unwrap();
        let new_a = b"new a".to_vec();
        let missing = hash_bytes(b"never stored");
        let first = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old a", 0o644)),
                    write: Some(image(ContentKind::Text, &new_a, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new_a],
        );
        let second = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("b"),
                    expect: Some(image(ContentKind::Text, b"old b", 0o644)),
                    write: Some(FileImage {
                        kind: ContentKind::Text,
                        blob: missing,
                        mode: 0o644,
                    }),
                }],
                Vec::new(),
            ),
            &[],
        );
        let err = {
            let records = store.reader().read_all().into_result().unwrap();
            let fs: Arc<dyn Fs> = Arc::new(store.fs.clone());
            recover(
                &records,
                &mut store.writer,
                &store.blobs,
                &store.worktree,
                &store.staging,
                &fs,
                MAX_EXCHANGES,
                STORE_ID,
                GENERATION,
            )
            .unwrap_err()
        };
        assert!(matches!(
            err,
            RecoveryError::MissingBlob {
                txn,
                path,
                blob,
            } if txn == second.id && path == rel("b") && blob == missing
        ));
        // The first, valid transaction was not applied either.
        assert_eq!(
            store.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"old a"),
                mode: 0o644,
            })
        );
        let records = store.records();
        assert_eq!(
            records
                .iter()
                .filter(|r| matches!(r, Record::TxnBegin(_)))
                .count(),
            2
        );
        assert_eq!(
            records
                .iter()
                .filter(|r| matches!(r, Record::TxnCommit { .. }))
                .count(),
            0
        );
        assert_eq!(first.id + 1, second.id);
    }

    #[test]
    fn no_pending_intent_changes_nothing() {
        let mut store = Store::new();
        store.append_begin(plan(Vec::new(), Vec::new()), &[]);
        let commit = store.writer.next_lsn();
        store
            .writer
            .append_batch(&[Record::TxnCommit {
                txn: commit - 1,
                drift: Vec::new(),
            }])
            .unwrap();
        store.writer.sync().unwrap();
        let before = store.records();
        let report = store.recover();
        assert!(report.is_empty());
        assert_eq!(store.records(), before);
    }

    #[test]
    fn directory_steps_roll_forward_and_impossible_steps_drift() {
        let mut store = Store::new();
        store.worktree.create_dir(&rel("gone"), 0o755).unwrap();
        store.worktree.create_dir(&rel("empty"), 0o755).unwrap();
        store.worktree.create_dir(&rel("existing"), 0o755).unwrap();
        store
            .worktree
            .write_file(&rel("gone/kept"), b"x", 0o644)
            .unwrap();
        store
            .worktree
            .write_file(&rel("empty/file"), b"x", 0o644)
            .unwrap();
        store
            .worktree
            .write_file(&rel("plainfile"), b"x", 0o644)
            .unwrap();
        store
            .worktree
            .write_file(&rel("plainfile2"), b"x", 0o644)
            .unwrap();
        store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("empty/file"),
                    expect: Some(image(ContentKind::Text, b"x", 0o644)),
                    write: None,
                }],
                vec![
                    DirStep {
                        path: rel("gone"),
                        create: false,
                        mode: 0o755,
                    },
                    DirStep {
                        path: rel("empty"),
                        create: false,
                        mode: 0o755,
                    },
                    DirStep {
                        path: rel("made/deep"),
                        create: true,
                        mode: 0o700,
                    },
                    DirStep {
                        path: rel("existing"),
                        create: true,
                        mode: 0o755,
                    },
                    DirStep {
                        path: rel("absent"),
                        create: false,
                        mode: 0o755,
                    },
                    DirStep {
                        path: rel("plainfile"),
                        create: true,
                        mode: 0o755,
                    },
                    DirStep {
                        path: rel("plainfile2"),
                        create: false,
                        mode: 0o755,
                    },
                ],
            ),
            &[],
        );
        let report = store.recover();
        let txn = &report.transactions[0];
        assert_eq!(
            txn.applied,
            vec![rel("empty/file"), rel("empty"), rel("made/deep")]
        );
        assert_eq!(txn.skipped, vec![rel("existing"), rel("absent")]);
        let mut drift = txn.drift.clone();
        drift.sort_by(|a, b| a.path.cmp(&b.path));
        // Impossible directory steps drift: reported with their durable
        // observation ids, never overwritten.
        assert_eq!(
            drift
                .iter()
                .map(|item| item.path.clone())
                .collect::<Vec<_>>(),
            vec![rel("gone"), rel("plainfile"), rel("plainfile2")]
        );
        assert!(drift
            .iter()
            .all(|item| item.observed.is_none() && item.observation.is_some()));
        assert_eq!(store.worktree.image(&rel("empty")).unwrap(), None);
        assert_eq!(
            store.worktree.image(&rel("made/deep")).unwrap(),
            Some(ObservedImage::Dir { mode: 0o700 })
        );
        assert_eq!(
            store.worktree.image(&rel("gone")).unwrap(),
            Some(ObservedImage::Dir { mode: 0o755 })
        );
        let last = store.records().pop().unwrap();
        assert!(matches!(last, Record::TxnCommit { .. }));
        if let Record::TxnCommit { drift: last, .. } = last {
            assert_eq!(last.len(), 3);
            assert!(last.contains(&rel("gone")));
        }
    }

    #[test]
    fn directory_where_a_file_was_expected_is_drift() {
        let mut store = Store::new();
        store.worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
        let new = b"new".to_vec();
        store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old", 0o644)),
                    write: Some(image(ContentKind::Text, &new, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new],
        );
        // The observed image no longer matches either side, so recovery
        // reports drift and leaves it alone.
        store.fs.remove_file(&p("/store/worktree/a")).unwrap();
        store.fs.create_dir(&p("/store/worktree/a")).unwrap();
        let report = store.recover();
        assert_eq!(report.transactions[0].drift.len(), 1);
        // The drift is reported with its durable observation id; the
        // observed image lives in the published Drift record.
        let drift = &report.transactions[0].drift[0];
        assert!(drift.observed.is_none());
        let observation = drift.observation.expect("drift observation");
        let records = store.records();
        assert!(matches!(
            &records[usize::try_from(observation).unwrap() - 1],
            Record::Drift {
                image: crate::record::DriftImage::Dir { .. },
                ..
            }
        ));
    }

    #[test]
    fn apply_errors_surface_and_recovery_can_retry() {
        let mut store = Store::new();
        store.worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
        let new = b"new".to_vec();
        let plan = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old", 0o644)),
                    write: Some(image(ContentKind::Text, &new, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new],
        );
        // Simulate a crash after the staging reservation: the directory and
        // its OWNER exist, so recovery resumes the original staging identity
        // instead of reserving.
        store
            .staging
            .reserve(&StagingOwner {
                store_id: STORE_ID,
                generation: GENERATION,
                txn: plan.id,
            })
            .unwrap();
        // Fail the first mutating worktree call of the roll-forward.
        store.fs.set_fault(Some(Fault::ErrorAt(store.fs.ops() + 1)));
        let err = {
            let records = store.reader().read_all().into_result().unwrap();
            let fs: Arc<dyn Fs> = Arc::new(store.fs.clone());
            recover(
                &records,
                &mut store.writer,
                &store.blobs,
                &store.worktree,
                &store.staging,
                &fs,
                MAX_EXCHANGES,
                STORE_ID,
                GENERATION,
            )
            .unwrap_err()
        };
        // The apply failure surfaces through the materializer and leaves the
        // worktree untouched.
        assert!(
            matches!(
                err,
                RecoveryError::Materialize(MaterializeError::Worktree(_))
            ),
            "{err:?}"
        );
        assert_eq!(
            store.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"old"),
                mode: 0o644,
            })
        );
        // The fault was consumed; the intent is still pending and retryable.
        let report = store.recover();
        assert_eq!(report.transactions[0].applied, vec![rel("a")]);
        assert!(store.verify().pending_transactions.is_empty());
    }

    #[test]
    fn error_variants_map_to_recovery_errors() {
        let err: RecoveryError = BlobStoreError::Missing([7; 32]).into();
        assert!(matches!(
            err,
            RecoveryError::Blob(BlobStoreError::Missing(hash)) if hash == [7; 32]
        ));
        let err: RecoveryError = MaterializeError::Worktree(WorktreeError::Unsupported {
            path: rel("special"),
        })
        .into();
        assert!(matches!(
            err,
            RecoveryError::Materialize(MaterializeError::Worktree(WorktreeError::Unsupported {
                path
            })) if path == rel("special")
        ));
    }

    #[test]
    fn recovery_reads_only_committed_and_pending_records() {
        let mut store = Store::new();
        assert_eq!(store.reader().info().next_lsn, FIRST_LSN);
        let report = store.recover();
        assert!(report.is_empty());
        assert_eq!(store.reader().info().next_lsn, FIRST_LSN);
        let _ = store.reopen();
    }

    #[test]
    fn pending_intent_resumes_original_staging_across_generations() {
        let mut store = Store::new();
        store
            .worktree
            .write_file(&rel("a"), b"old", 0o644)
            .unwrap();
        let new = b"new".to_vec();
        let plan = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old", 0o644)),
                    write: Some(image(ContentKind::Text, &new, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new],
        );

        // The crash happened in generation 1; a repair switched the store to
        // generation 2 before this recovery runs. If the crash followed the
        // reservation, the staging directory carries the OLD generation in
        // its OWNER. Recovery must resume the original staging identity
        // `(store_id, txn)`, not refuse and not re-reserve over it.
        store
            .staging
            .reserve(&StagingOwner {
                store_id: STORE_ID,
                generation: 1,
                txn: plan.id,
            })
            .unwrap();
        // The step's write already landed before the crash.
        store
            .worktree
            .write_file(&rel("a"), &new, 0o644)
            .unwrap();

        let report = store.recover_in_generation(2);
        assert_eq!(report.transactions.len(), 1);
        assert_eq!(report.transactions[0].txn, plan.id);
        assert_eq!(report.transactions[0].skipped, vec![rel("a")]);
        // The original directory is untouched: its OWNER still records the
        // reservation-era generation.
        let owner = store.staging.read_owner(plan.id).unwrap().unwrap();
        assert_eq!(
            owner,
            StagingOwner {
                store_id: STORE_ID,
                generation: 1,
                txn: plan.id,
            }
        );
    }

    #[test]
    fn repair_era_staging_slots_are_never_deleted() {
        let mut store = Store::new();
        store
            .worktree
            .write_file(&rel("a"), b"old", 0o644)
            .unwrap();
        let new = b"new".to_vec();
        let plan = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old", 0o644)),
                    write: Some(image(ContentKind::Text, &new, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new],
        );

        // A foreign staging directory from another (repair-era) transaction
        // with a parked slot entry.
        let foreign_txn = plan.id + 100;
        let foreign_owner = StagingOwner {
            store_id: STORE_ID,
            generation: GENERATION,
            txn: foreign_txn,
        };
        store.staging.reserve(&foreign_owner).unwrap();
        store
            .worktree
            .write_file(&store.staging.slot_relpath(foreign_txn, 0), b"parked", 0o644)
            .unwrap();

        let report = store.recover();
        assert_eq!(report.transactions.len(), 1);

        // The foreign directory and its slot survive recovery untouched, and
        // cleanup under a different store identity retains them as well.
        let foreign_dir = store.staging.dir_path(foreign_txn);
        assert!(store.fs.exists(&foreign_dir));
        assert!(store.fs.exists(&foreign_dir.join("0")));
        let artifacts = store.staging.inventory().unwrap();
        assert!(
            artifacts
                .iter()
                .any(|artifact| artifact.dir == foreign_dir),
            "repair-era artifacts are retained in place"
        );
        let removed = store
            .staging
            .cleanup(
                &StagingOwner {
                    store_id: STORE_ID + 1,
                    generation: GENERATION,
                    txn: foreign_txn,
                },
                &store.blobs,
                &store.worktree,
                &|_, _| false,
            )
            .unwrap();
        assert!(removed.is_empty());
        assert!(store.fs.exists(&foreign_dir));
    }

    #[test]
    fn recovery_commits_join_the_published_delta() {
        let mut store = Store::new();
        store
            .worktree
            .write_file(&rel("a"), b"old", 0o644)
            .unwrap();
        let new = b"new".to_vec();
        let plan = store.append_begin(
            plan(
                vec![MaterializeStep {
                    path: rel("a"),
                    expect: Some(image(ContentKind::Text, b"old", 0o644)),
                    write: Some(image(ContentKind::Text, &new, 0o644)),
                }],
                Vec::new(),
            ),
            &[&new],
        );
        // The fixture's own intent append is published; drain it to start
        // from a clean delta.
        let delta = store.writer.take_published_records();
        assert_eq!(delta.len(), 1);
        assert!(matches!(delta[0].record, Record::TxnBegin(_)));

        store.recover();
        let delta = store.writer.take_published_records();
        assert!(
            delta
                .iter()
                .any(|entry| matches!(
                    entry.record,
                    Record::TxnCommit { txn, .. } if txn == plan.id
                )),
            "recovery's TxnCommit must be in the published delta: {delta:?}"
        );
    }
}
