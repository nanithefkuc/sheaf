//! Transaction executor behavior (design §3.9, I2).
//!
//! Every branch: preflight drift (no intent, nothing written), blob failures
//! before the intent, mid-execution drift (test hook), idempotent skips,
//! symlinks, mode changes, removals, directory steps, and a worktree I/O
//! failure followed by recovery.

use std::path::PathBuf;
use std::sync::Arc;

use sheaf_core::blob::{BlobHash, hash_bytes};
use sheaf_core::dirop::{DirOp, DirOpKind, EntryKind, RelPath};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, Sheet, SheetFlags, SheetPayload};
use sheaf_core::txn::{DirStep, FileImage, MaterializeStep, TxnKind, TxnPlan};
use sheaf_store::BlobStore;
use sheaf_store::blobs::BlobStoreError;
use sheaf_store::exec::{ExecError, Executor};
use sheaf_store::fs::{Fault, FaultFs, Fs};
use sheaf_store::materialize::MaterializeError;
use sheaf_store::observations::ObservationLog;
use sheaf_store::record::{DriftImage, Record};
use sheaf_store::recover::recover;
use sheaf_store::staging::Staging;
use sheaf_store::verify::verify;
use sheaf_store::wal::{WalOptions, WalReader, WalWriter};
use sheaf_store::worktree::{Drift, ObservedImage, Worktree};

/// The executor's fixed non-WAL parameters for this harness.
const MAX_EXCHANGES: u32 = 3;
const STORE_ID: u64 = 1;
const GENERATION: u64 = 1;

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

fn file(bytes: &[u8], mode: u32) -> Option<ObservedImage> {
    Some(ObservedImage::File {
        blob: hash_bytes(bytes),
        mode,
    })
}

fn link(target: &[u8], mode: u32) -> Option<ObservedImage> {
    Some(ObservedImage::Symlink {
        blob: hash_bytes(target),
        mode,
    })
}

fn dir(mode: u32) -> Option<ObservedImage> {
    Some(ObservedImage::Dir { mode })
}

fn step(path: &str, expect: Option<FileImage>, write: Option<FileImage>) -> MaterializeStep {
    MaterializeStep {
        path: rel(path),
        expect,
        write,
    }
}

struct Harness {
    fs: FaultFs,
    opts: WalOptions,
    observations: ObservationLog,
    executor: Executor,
}

impl Harness {
    fn new() -> Self {
        let fs = FaultFs::new();
        for name in ["wal", "blobs", "worktree"] {
            fs.create_dir_all(&p(&format!("/store/{name}"))).unwrap();
        }
        for path in ["/store/wal", "/store/blobs", "/store/worktree", "/store"] {
            fs.sync_dir(&p(path)).unwrap();
        }
        let opts = WalOptions::default();
        let (wal, _) =
            WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), opts.clone()).unwrap();
        let blobs = BlobStore::open(Arc::new(fs.clone()), p("/store/blobs"));
        let worktree = Worktree::new(Arc::new(fs.clone()), p("/store/worktree"));
        let staging = Staging::new(Arc::new(fs.clone()), p("/store/worktree"));
        let fs_dyn: Arc<dyn Fs> = Arc::new(fs.clone());
        Harness {
            fs,
            opts,
            observations: ObservationLog::default(),
            executor: Executor::new(
                fs_dyn,
                wal,
                blobs,
                worktree,
                staging,
                MAX_EXCHANGES,
                STORE_ID,
                GENERATION,
            ),
        }
    }

    fn plan(&self, writes: Vec<MaterializeStep>, dirs: Vec<DirStep>) -> TxnPlan {
        TxnPlan {
            id: self.executor.next_lsn(),
            kind: TxnKind::Undo,
            view: 1,
            files: Vec::new(),
            dir: Default::default(),
            writes,
            dirs,
        }
    }

    fn exec(
        &mut self,
        plan: &TxnPlan,
        records: &[Record],
        new_blobs: &[(BlobHash, Vec<u8>)],
    ) -> Result<sheaf_store::ExecReport, ExecError> {
        self.executor
            .execute(plan, records, new_blobs, &mut self.observations)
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

    fn reader(&self) -> WalReader {
        WalReader::open(
            Arc::new(self.fs.clone()),
            p("/store/wal"),
            self.opts.clone(),
        )
        .unwrap()
        .0
    }

    fn verify(&self) -> sheaf_store::verify::VerifyReport {
        verify(Arc::new(self.fs.clone()), &p("/store"), &self.opts)
    }
}

fn blob(bytes: &[u8]) -> (BlobHash, Vec<u8>) {
    (hash_bytes(bytes), bytes.to_vec())
}

fn sheet(id: u64, file: u64) -> Sheet {
    Sheet {
        id,
        file_id: file,
        parents: Mask::new(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 7,
        payload: SheetPayload::TextOps(Vec::new()),
    }
}

fn dirop(id: u64, path: &str) -> DirOp {
    DirOp {
        id,
        file_id: 9,
        parent: None,
        kind: DirOpKind::Link {
            path: rel(path),
            entry: EntryKind::File,
        },
    }
}

#[test]
fn transaction_records_share_the_intent_batch() {
    let mut h = Harness::new();
    let plan = h.plan(Vec::new(), Vec::new());
    let records = vec![
        Record::Sheet(sheet(plan.id + 1, 4)),
        Record::DirOp(dirop(plan.id + 2, "new.txt")),
    ];
    let report = h.exec(&plan, &records, &[]).unwrap();
    assert!(report.applied.is_empty());
    assert!(report.skipped.is_empty());
    assert!(report.drift.is_empty());

    let mut expected = vec![Record::TxnBegin(plan.clone())];
    expected.extend(records.iter().cloned());
    expected.push(Record::TxnCommit {
        txn: plan.id,
        drift: Vec::new(),
    });
    assert_eq!(h.records(), expected);
    assert_eq!(
        h.reader()
            .read_all()
            .into_result()
            .unwrap()
            .iter()
            .map(|entry| entry.lsn)
            .collect::<Vec<_>>(),
        vec![plan.id, plan.id + 1, plan.id + 2, plan.id + 3]
    );
    let verify = h.verify();
    assert!(verify.is_clean(), "{:?}", verify.problems);
    assert!(verify.pending_transactions.is_empty());
}

#[test]
fn rejects_an_intent_that_is_not_the_next_lsn() {
    let mut h = Harness::new();
    let mut plan = h.plan(Vec::new(), Vec::new());
    plan.id += 1;
    let err = h.exec(&plan, &[], &[]).unwrap_err();
    assert!(matches!(
        err,
        ExecError::IntentLsn { txn, next } if txn == plan.id && next == plan.id - 1
    ));
    assert!(h.records().is_empty());
}

#[test]
fn rejects_batch_records_with_non_consecutive_lsns() {
    let mut h = Harness::new();
    let plan = h.plan(Vec::new(), Vec::new());
    let err = h
        .exec(&plan, &[Record::Sheet(sheet(plan.id + 2, 4))], &[])
        .unwrap_err();
    assert!(matches!(
        err,
        ExecError::RecordLsn {
            index: 0,
            declared,
            expected,
        } if declared == plan.id + 2 && expected == plan.id + 1
    ));
    assert!(h.records().is_empty());
}

#[test]
fn record_whole_blob_must_exist_before_the_intent() {
    let mut h = Harness::new();
    let plan = h.plan(Vec::new(), Vec::new());
    let missing = hash_bytes(b"absent record blob");
    let mut sheet = sheet(plan.id + 1, 4);
    sheet.payload = SheetPayload::Whole {
        blob: missing,
        size: 19,
        kind: ContentKind::Binary,
    };
    let err = h.exec(&plan, &[Record::Sheet(sheet)], &[]).unwrap_err();
    assert!(matches!(
        err,
        ExecError::MissingRecordBlob { kind: "sheet", blob } if blob == missing
    ));
    assert!(h.records().is_empty());
}

#[test]
fn preflight_drift_writes_nothing() {
    let mut h = Harness::new();
    h.executor
        .worktree()
        .write_file(&rel("a"), b"actual", 0o644)
        .unwrap();
    h.executor
        .worktree()
        .write_file(&rel("b"), b"old b", 0o644)
        .unwrap();
    let plan = h.plan(
        vec![
            step(
                "a",
                Some(image(ContentKind::Text, b"expected", 0o644)),
                Some(image(ContentKind::Text, b"new a", 0o644)),
            ),
            step(
                "b",
                Some(image(ContentKind::Text, b"old b", 0o644)),
                Some(image(ContentKind::Text, b"new b", 0o644)),
            ),
        ],
        Vec::new(),
    );
    let err = h
        .exec(&plan, &[], &[blob(b"new a"), blob(b"new b")])
        .unwrap_err();
    let ExecError::Drift { paths } = err else {
        panic!("expected preflight drift, got {err:?}");
    };
    assert_eq!(
        paths,
        vec![Drift {
            path: rel("a"),
            observed: file(b"actual", 0o644),
            observation: None,
        }]
    );
    // Nothing was written, not even the matching second step.
    assert_eq!(
        h.executor.worktree().image(&rel("a")).unwrap(),
        file(b"actual", 0o644)
    );
    assert_eq!(
        h.executor.worktree().image(&rel("b")).unwrap(),
        file(b"old b", 0o644)
    );
    // No intent, no commit, no Lsn consumption.
    assert!(h.records().is_empty());
    assert_eq!(h.executor.next_lsn(), plan.id);
    assert_eq!(h.verify().records, 0);
    assert_eq!(h.executor.blobs().root(), p("/store/blobs"));
    assert!(format!("{:?}", h.executor).contains("Executor"));
}

#[test]
fn missing_blob_errors_before_the_intent() {
    let mut h = Harness::new();
    let plan = h.plan(
        vec![step(
            "a",
            None,
            Some(image(ContentKind::Text, b"new", 0o644)),
        )],
        Vec::new(),
    );
    let err = h.exec(&plan, &[], &[]).unwrap_err();
    assert!(matches!(
        err,
        ExecError::MissingBlob { path, blob } if path == rel("a") && blob == hash_bytes(b"new")
    ));
    assert!(h.records().is_empty());
    assert_eq!(h.executor.worktree().image(&rel("a")).unwrap(), None);
    assert_eq!(h.executor.next_lsn(), plan.id);
}

#[test]
fn mismatched_new_blob_is_rejected() {
    let mut h = Harness::new();
    let plan = h.plan(Vec::new(), Vec::new());
    let err = h
        .exec(&plan, &[], &[(hash_bytes(b"expected"), b"other".to_vec())])
        .unwrap_err();
    assert!(matches!(
        err,
        ExecError::BlobHashMismatch { expected, actual }
            if expected == hash_bytes(b"expected") && actual == hash_bytes(b"other")
    ));
    assert!(h.records().is_empty());
    assert_eq!(h.executor.next_lsn(), plan.id);
}

#[test]
fn executes_files_symlinks_modes_removals_and_directories() {
    let mut h = Harness::new();
    let worktree = h.executor.worktree().clone();
    worktree.write_file(&rel("over"), b"old", 0o644).unwrap();
    worktree.write_file(&rel("remove"), b"gone", 0o644).unwrap();
    worktree.write_file(&rel("mode"), b"keep", 0o600).unwrap();
    worktree.write_symlink(&rel("link"), b"before").unwrap();
    worktree.create_dir(&rel("olddir"), 0o755).unwrap();
    worktree.create_dir(&rel("existingdir"), 0o700).unwrap();
    // A write step materializes into an existing parent: the tool's nested
    // directory is already on disk before the transaction runs.
    worktree.create_dir(&rel("nested/dir"), 0o755).unwrap();

    let plan = h.plan(
        vec![
            step(
                "over",
                Some(image(ContentKind::Text, b"old", 0o644)),
                Some(image(ContentKind::Text, b"new", 0o640)),
            ),
            step(
                "remove",
                Some(image(ContentKind::Text, b"gone", 0o644)),
                None,
            ),
            step(
                "mode",
                Some(image(ContentKind::Binary, b"keep", 0o600)),
                Some(image(ContentKind::Binary, b"keep", 0o755)),
            ),
            step(
                "link",
                Some(image(ContentKind::Symlink, b"before", 0o777)),
                // The planned mode differs from the platform's lstat mode.
                Some(image(ContentKind::Symlink, b"after", 0o644)),
            ),
            step(
                "newfile",
                None,
                Some(image(ContentKind::TextLww, b"brand new", 0o644)),
            ),
            step(
                "nested/dir/newfile",
                None,
                Some(image(ContentKind::Binary, b"nested", 0o600)),
            ),
        ],
        vec![
            DirStep {
                path: rel("fresh/deep"),
                create: true,
                mode: 0o700,
            },
            DirStep {
                path: rel("olddir"),
                create: false,
                mode: 0o755,
            },
            DirStep {
                path: rel("existingdir"),
                create: true,
                mode: 0o750,
            },
        ],
    );
    let report = h
        .exec(
            &plan,
            &[],
            &[
                blob(b"new"),
                blob(b"keep"),
                blob(b"after"),
                blob(b"brand new"),
                blob(b"nested"),
            ],
        )
        .unwrap();
    assert_eq!(
        report.applied,
        vec![
            rel("over"),
            rel("remove"),
            rel("mode"),
            rel("link"),
            rel("newfile"),
            rel("nested/dir/newfile"),
            // Directory steps apply in plan order after the writes.
            rel("fresh/deep"),
            rel("olddir"),
            rel("existingdir"),
        ]
    );
    assert!(report.skipped.is_empty());
    assert!(report.drift.is_empty());

    assert_eq!(
        h.executor.worktree().image(&rel("over")).unwrap(),
        file(b"new", 0o640)
    );
    assert_eq!(h.executor.worktree().image(&rel("remove")).unwrap(), None);
    assert_eq!(
        h.executor.worktree().image(&rel("mode")).unwrap(),
        file(b"keep", 0o755)
    );
    assert_eq!(
        h.executor.worktree().image(&rel("link")).unwrap(),
        link(b"after", 0o777)
    );
    assert_eq!(
        h.executor.worktree().image(&rel("newfile")).unwrap(),
        file(b"brand new", 0o644)
    );
    assert_eq!(
        h.executor
            .worktree()
            .image(&rel("nested/dir/newfile"))
            .unwrap(),
        file(b"nested", 0o600)
    );
    assert_eq!(h.executor.worktree().image(&rel("olddir")).unwrap(), None);
    assert_eq!(
        h.executor.worktree().image(&rel("fresh/deep")).unwrap(),
        dir(0o700)
    );
    assert_eq!(
        h.executor.worktree().image(&rel("existingdir")).unwrap(),
        dir(0o750)
    );

    assert_eq!(
        h.records(),
        vec![
            Record::TxnBegin(plan.clone()),
            Record::TxnCommit {
                txn: plan.id,
                drift: Vec::new(),
            },
        ]
    );
    let verify = h.verify();
    assert!(verify.pending_transactions.is_empty());
    assert!(verify.is_clean());
}

#[test]
fn preflight_rejects_non_empty_and_wrong_kind_dir_removals() {
    let mut h = Harness::new();
    h.executor
        .worktree()
        .create_dir(&rel("full"), 0o755)
        .unwrap();
    h.executor
        .worktree()
        .write_file(&rel("full/file"), b"x", 0o644)
        .unwrap();
    h.executor
        .worktree()
        .write_file(&rel("plain"), b"x", 0o644)
        .unwrap();
    let plan = h.plan(
        Vec::new(),
        vec![
            DirStep {
                path: rel("full"),
                create: false,
                mode: 0o755,
            },
            DirStep {
                path: rel("plain"),
                create: false,
                mode: 0o755,
            },
        ],
    );
    let err = h.exec(&plan, &[], &[]).unwrap_err();
    let ExecError::Drift { paths } = err else {
        panic!("expected preflight drift");
    };
    assert_eq!(
        paths,
        vec![
            Drift {
                path: rel("full"),
                observed: dir(0o755),
                observation: None,
            },
            Drift {
                path: rel("plain"),
                observed: file(b"x", 0o644),
                observation: None,
            },
        ]
    );
    assert!(h.records().is_empty());
    assert_eq!(
        h.executor.worktree().image(&rel("full/file")).unwrap(),
        file(b"x", 0o644)
    );
}

#[test]
fn preflight_accepts_directory_preconditions_and_reports_impossible_ones() {
    let mut h = Harness::new();
    let worktree = h.executor.worktree().clone();
    worktree.create_dir(&rel("exists"), 0o755).unwrap();
    worktree.create_dir(&rel("full"), 0o755).unwrap();
    worktree.write_file(&rel("full/x"), b"x", 0o644).unwrap();
    worktree.write_file(&rel("plain1"), b"x", 0o644).unwrap();
    worktree.write_file(&rel("plain2"), b"x", 0o644).unwrap();
    let plan = h.plan(
        Vec::new(),
        vec![
            DirStep {
                path: rel("exists"),
                create: true,
                mode: 0o755,
            },
            DirStep {
                path: rel("absent"),
                create: true,
                mode: 0o755,
            },
            DirStep {
                path: rel("plain1"),
                create: true,
                mode: 0o755,
            },
            DirStep {
                path: rel("absent2"),
                create: false,
                mode: 0o755,
            },
            DirStep {
                path: rel("plain2"),
                create: false,
                mode: 0o755,
            },
            DirStep {
                path: rel("full"),
                create: false,
                mode: 0o755,
            },
        ],
    );
    let err = h.exec(&plan, &[], &[]).unwrap_err();
    let ExecError::Drift { paths } = err else {
        panic!("expected preflight drift");
    };
    assert_eq!(
        paths,
        vec![
            Drift {
                path: rel("full"),
                observed: dir(0o755),
                observation: None,
            },
            Drift {
                path: rel("plain1"),
                observed: file(b"x", 0o644),
                observation: None,
            },
            Drift {
                path: rel("plain2"),
                observed: file(b"x", 0o644),
                observation: None,
            },
        ]
    );
    assert!(h.records().is_empty());
}

#[test]
fn a_blob_missing_after_the_intent_is_an_error() {
    let mut h = Harness::new();
    h.executor
        .worktree()
        .write_file(&rel("a"), b"old", 0o644)
        .unwrap();
    let plan = h.plan(
        vec![step(
            "a",
            Some(image(ContentKind::Text, b"old", 0o644)),
            Some(image(ContentKind::Text, b"new", 0o644)),
        )],
        Vec::new(),
    );
    let blob_path = h.executor.blobs().path_for(&hash_bytes(b"new"));
    let fs = h.fs.clone();
    h.executor.set_test_hook(move |_plan, _worktree| {
        fs.remove_file(&blob_path).unwrap();
    });
    let err = h.exec(&plan, &[], &[blob(b"new")]).unwrap_err();
    assert!(matches!(
        err,
        ExecError::Materialize(MaterializeError::Blob(BlobStoreError::Missing(hash)))
            if hash == hash_bytes(b"new")
    ));
    assert_eq!(
        h.executor.worktree().image(&rel("a")).unwrap(),
        file(b"old", 0o644)
    );
    let records = h.records();
    assert!(matches!(&records[0], Record::TxnBegin(_)));
    assert_eq!(records.len(), 1, "no commit after the failed step");
}

#[test]
fn idempotent_steps_are_skipped() {
    let mut h = Harness::new();
    h.executor
        .worktree()
        .write_file(&rel("a"), b"old", 0o644)
        .unwrap();
    let plan = h.plan(
        vec![
            step(
                "a",
                Some(image(ContentKind::Text, b"old", 0o644)),
                Some(image(ContentKind::Text, b"new", 0o644)),
            ),
            step("b", None, Some(image(ContentKind::Text, b"new b", 0o644))),
        ],
        vec![DirStep {
            path: rel("d"),
            create: true,
            mode: 0o755,
        }],
    );
    h.executor.set_test_hook(move |_plan, worktree| {
        // A concurrent writer produced exactly the planned state after
        // preflight; every step must be skipped, not re-applied or drifted.
        worktree.write_file(&rel("a"), b"new", 0o644).unwrap();
        worktree.write_file(&rel("b"), b"new b", 0o644).unwrap();
        worktree.create_dir(&rel("d"), 0o755).unwrap();
    });
    let report = h.exec(&plan, &[], &[blob(b"new"), blob(b"new b")]).unwrap();
    assert!(report.applied.is_empty());
    assert_eq!(report.skipped, vec![rel("a"), rel("b"), rel("d")]);
    assert!(report.drift.is_empty());
    assert_eq!(
        h.executor.worktree().image(&rel("a")).unwrap(),
        file(b"new", 0o644)
    );
    assert_eq!(h.executor.worktree().image(&rel("d")).unwrap(), dir(0o755));
    assert_eq!(
        h.records().last(),
        Some(&Record::TxnCommit {
            txn: plan.id,
            drift: Vec::new(),
        })
    );
}

#[test]
fn mid_execution_drift_is_reported_never_overwritten() {
    let mut h = Harness::new();
    let worktree = h.executor.worktree().clone();
    worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
    worktree.write_file(&rel("b"), b"old b", 0o644).unwrap();
    worktree.create_dir(&rel("d"), 0o755).unwrap();
    let plan = h.plan(
        vec![
            step(
                "a",
                Some(image(ContentKind::Text, b"old", 0o644)),
                Some(image(ContentKind::Text, b"new", 0o644)),
            ),
            step(
                "b",
                Some(image(ContentKind::Text, b"old b", 0o644)),
                Some(image(ContentKind::Text, b"new b", 0o644)),
            ),
        ],
        vec![
            DirStep {
                path: rel("d"),
                create: false,
                mode: 0o755,
            },
            DirStep {
                path: rel("e"),
                create: true,
                mode: 0o755,
            },
        ],
    );
    h.executor.set_test_hook(move |_plan, worktree| {
        worktree.write_file(&rel("a"), b"external", 0o600).unwrap();
        worktree.write_file(&rel("d/racer"), b"x", 0o644).unwrap();
    });
    let report = h.exec(&plan, &[], &[blob(b"new"), blob(b"new b")]).unwrap();
    assert_eq!(report.applied, vec![rel("b"), rel("e")]);
    assert!(report.skipped.is_empty());
    assert_eq!(
        report
            .drift
            .iter()
            .map(|drift| drift.path.clone())
            .collect::<Vec<_>>(),
        vec![rel("a"), rel("d")]
    );
    assert!(
        report.drift.iter().all(|drift| drift.observation.is_some()),
        "mid-execution drift is durably observed: {:?}",
        report.drift
    );
    // The report names the durable observation; the published record carries
    // the exact displaced image.
    let a_observation = report.drift[0].observation.expect("observed");
    let published = h
        .reader()
        .read_all()
        .into_result()
        .unwrap()
        .into_iter()
        .find(|entry| entry.lsn == a_observation)
        .expect("the drift record is durable");
    match &published.record {
        Record::Drift { image, .. } => assert_eq!(
            *image,
            DriftImage::File {
                blob: hash_bytes(b"external"),
                executable: false,
            }
        ),
        other => panic!("expected a Drift record, got {other:?}"),
    }
    assert_eq!(
        h.executor.worktree().image(&rel("a")).unwrap(),
        file(b"external", 0o600)
    );
    assert_eq!(
        h.executor.worktree().image(&rel("d/racer")).unwrap(),
        file(b"x", 0o644)
    );
    assert_eq!(h.executor.worktree().image(&rel("e")).unwrap(), dir(0o755));
    assert_eq!(
        h.records().last(),
        Some(&Record::TxnCommit {
            txn: plan.id,
            drift: vec![rel("a"), rel("d")],
        })
    );
}

#[test]
fn worktree_io_failure_mid_execution_is_recovered() {
    let mut h = Harness::new();
    h.executor
        .worktree()
        .write_file(&rel("a"), b"old", 0o644)
        .unwrap();
    let plan = h.plan(
        vec![step(
            "a",
            Some(image(ContentKind::Text, b"old", 0o644)),
            Some(image(ContentKind::Text, b"new", 0o644)),
        )],
        Vec::new(),
    );
    let fs = h.fs.clone();
    h.executor.set_test_hook(move |_plan, _worktree| {
        // Fail the first worktree mutation after the intent.
        fs.set_fault(Some(Fault::ErrorAt(fs.ops() + 1)));
    });
    let err = h.exec(&plan, &[], &[blob(b"new")]).unwrap_err();
    assert!(
        matches!(err, ExecError::Materialize(MaterializeError::Worktree(_))),
        "{err:?}"
    );
    // The intent is durable; no commit exists.
    let records = h.records();
    assert!(matches!(&records[0], Record::TxnBegin(_)));
    assert_eq!(records.len(), 1);

    // Drop the poisoned writer, reopen, and roll forward.
    let Harness {
        fs,
        opts,
        executor,
        observations: _,
    } = h;
    drop(executor);
    let fs: Arc<dyn Fs> = Arc::new(fs);
    let (mut writer, _) =
        WalWriter::open(fs.clone(), p("/store/wal"), opts.clone()).unwrap();
    let (reader, _) = WalReader::open(fs.clone(), p("/store/wal"), opts.clone()).unwrap();
    let wal_records = reader.read_all().into_result().unwrap();
    let blobs = BlobStore::open(fs.clone(), p("/store/blobs"));
    let worktree = Worktree::new(fs.clone(), p("/store/worktree"));
    let staging = Staging::new(fs.clone(), p("/store/worktree"));
    let report =
        recover(&wal_records, &mut writer, &blobs, &worktree, &staging, &fs, MAX_EXCHANGES, STORE_ID, GENERATION)
            .unwrap();
    assert_eq!(report.transactions.len(), 1);
    assert_eq!(
        report.transactions[0].applied,
        vec![rel("a")],
        "recovery completes the interrupted step"
    );
    assert_eq!(worktree.image(&rel("a")).unwrap(), file(b"new", 0o644));
    let verify = verify(fs, &p("/store"), &opts);
    assert!(verify.is_clean());
    assert!(verify.pending_transactions.is_empty());
}
