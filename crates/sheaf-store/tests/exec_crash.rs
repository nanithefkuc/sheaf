//! Crash injection across the whole transaction executor (§3.9, §10.1 #11).
//!
//! A multi-file plan (overwrite, removal, symlink, mode change, directory
//! creation and removal) runs with `FaultFs::CrashAfter(n)` at every mutating
//! operation of the executor — blob puts, WAL appends and fsyncs, and every
//! worktree write — for every [`CrashMode`]. The crash is followed by startup
//! recovery. The assertions are the invariants:
//!
//! * I5: if the intent was durable, every path ends in its full `write` state;
//!   otherwise every path is in its full `expect` state. No mixed state, no
//!   torn file content.
//! * I2: an external writer's bytes are never overwritten; recovery reports
//!   them as drift.
//! * Every `TxnBegin` has a `TxnCommit`, and `verify` finds no pending intent.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use sheaf_core::blob::{BlobHash, hash_bytes};
use sheaf_core::dirop::{DirOp, DirOpKind, EntryKind, RelPath};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, Sheet, SheetFlags, SheetPayload};
use sheaf_core::txn::{DirStep, FileImage, MaterializeStep, TxnKind, TxnPlan};
use sheaf_store::BlobStore;
use sheaf_store::exec::Executor;
use sheaf_store::fs::{CrashMode, Fault, FaultFs, Fs};
use sheaf_store::record::{DriftImage, Record};
use sheaf_store::observations::ObservationLog;
use sheaf_store::recover::{RecoveredTxn, recover};
use sheaf_store::staging::Staging;
use sheaf_store::verify::verify;
use sheaf_store::wal::{WalInfo, WalOptions, WalReader, WalRecord, WalWriter};
use sheaf_store::worktree::{ObservedImage, Worktree};

const WAL: &str = "/store/wal";
const BLOBS: &str = "/store/blobs";
const WT: &str = "/store/worktree";

/// The executor's fixed non-WAL parameters for this fixture.
const MAX_EXCHANGES: u32 = 3;
const STORE_ID: u64 = 1;
const GENERATION: u64 = 1;

const SCRIPT: &[u8] = b"#!/bin/sh\n";
const OLD_MODIFY: &[u8] = b"old modify";
const NEW_MODIFY: &[u8] = b"new modify";
const REMOVE: &[u8] = b"remove me";
const NEW_FILE: &[u8] = b"brand new";
const LINK_TARGET: &[u8] = b"src/modify.txt";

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

struct Fixture {
    fs: FaultFs,
    opts: WalOptions,
    observations: ObservationLog,
    executor: Executor,
    plan: TxnPlan,
    records: Vec<Record>,
    new_blobs: Vec<(BlobHash, Vec<u8>)>,
    setup_ops: u64,
}

/// The transaction's new records; their Lsns follow `plan.id` consecutively.
fn txn_records(txn: u64) -> Vec<Record> {
    vec![
        Record::Sheet(Sheet {
            id: txn + 1,
            file_id: 7,
            parents: Mask::new(),
            actor: 1,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 1,
            payload: SheetPayload::Whole {
                blob: hash_bytes(NEW_FILE),
                size: NEW_FILE.len() as u64,
                kind: ContentKind::Binary,
            },
        }),
        Record::DirOp(DirOp {
            id: txn + 2,
            file_id: 8,
            parent: None,
            kind: DirOpKind::Link {
                path: rel("new.txt"),
                entry: EntryKind::File,
            },
        }),
    ]
}

/// Builds a durable store with an initial worktree matching the plan's
/// `expect` states. Deterministic: the mutating-call sequence is identical on
/// every call, so crash points can be addressed absolutely.
fn fixture() -> Fixture {
    let fs = FaultFs::new();
    for dir in [
        "/store/wal",
        "/store/blobs",
        "/store/worktree/src",
        "/store/worktree/old",
    ] {
        fs.create_dir_all(&p(dir)).unwrap();
    }
    fs.write(&p("/store/worktree/src/modify.txt"), OLD_MODIFY)
        .unwrap();
    fs.write(&p("/store/worktree/src/remove.txt"), REMOVE)
        .unwrap();
    fs.write(&p("/store/worktree/src/mode.txt"), SCRIPT)
        .unwrap();
    for (name, mode) in [
        ("modify.txt", 0o644),
        ("remove.txt", 0o644),
        ("mode.txt", 0o644),
    ] {
        fs.set_mode(&p(&format!("/store/worktree/src/{name}")), mode)
            .unwrap();
    }
    for name in ["modify.txt", "remove.txt", "mode.txt"] {
        fs.sync_file(&p(&format!("/store/worktree/src/{name}")))
            .unwrap();
    }
    for dir in [
        "/store/worktree/src",
        "/store/worktree/old",
        WT,
        BLOBS,
        WAL,
        "/store",
        "/",
    ] {
        fs.sync_dir(&p(dir)).unwrap();
    }

    let opts = WalOptions::default();
    let (wal, _) = WalWriter::open(Arc::new(fs.clone()), p(WAL), opts.clone()).unwrap();
    let blobs = BlobStore::open(Arc::new(fs.clone()), p(BLOBS));
    let worktree = Worktree::new(Arc::new(fs.clone()), p(WT));
    let staging = Staging::new(Arc::new(fs.clone()), p(WT));
    let executor = Executor::new(
        Arc::new(fs.clone()),
        wal,
        blobs,
        worktree,
        staging,
        MAX_EXCHANGES,
        STORE_ID,
        GENERATION,
    );
    let id = executor.next_lsn();
    let plan = TxnPlan {
        id,
        kind: TxnKind::Capture,
        view: 1,
        files: Vec::new(),
        dir: Default::default(),
        writes: vec![
            MaterializeStep {
                path: rel("src/modify.txt"),
                expect: Some(image(ContentKind::Text, OLD_MODIFY, 0o644)),
                write: Some(image(ContentKind::Text, NEW_MODIFY, 0o644)),
            },
            MaterializeStep {
                path: rel("src/remove.txt"),
                expect: Some(image(ContentKind::Text, REMOVE, 0o644)),
                write: None,
            },
            MaterializeStep {
                path: rel("src/mode.txt"),
                expect: Some(image(ContentKind::Text, SCRIPT, 0o644)),
                write: Some(image(ContentKind::Text, SCRIPT, 0o755)),
            },
            MaterializeStep {
                path: rel("link"),
                expect: None,
                // Symlink modes are ignored: the lstat mode is 0o777 on this
                // platform, while the plan carries 0o644.
                write: Some(image(ContentKind::Symlink, LINK_TARGET, 0o644)),
            },
            MaterializeStep {
                path: rel("new.txt"),
                expect: None,
                write: Some(image(ContentKind::Binary, NEW_FILE, 0o644)),
            },
        ],
        dirs: vec![
            DirStep {
                path: rel("empty"),
                create: true,
                mode: 0o755,
            },
            DirStep {
                path: rel("old"),
                create: false,
                mode: 0o755,
            },
        ],
    };
    let new_blobs = vec![
        (hash_bytes(NEW_MODIFY), NEW_MODIFY.to_vec()),
        (hash_bytes(SCRIPT), SCRIPT.to_vec()),
        (hash_bytes(LINK_TARGET), LINK_TARGET.to_vec()),
        (hash_bytes(NEW_FILE), NEW_FILE.to_vec()),
    ];
    let records = txn_records(id);
    let setup_ops = fs.ops();
    Fixture {
        fs,
        opts,
        observations: ObservationLog::default(),
        executor,
        plan,
        records,
        new_blobs,
        setup_ops,
    }
}

fn expected(write: bool) -> Vec<(&'static str, Option<ObservedImage>)> {
    vec![
        (
            "src/modify.txt",
            file(if write { NEW_MODIFY } else { OLD_MODIFY }, 0o644),
        ),
        (
            "src/remove.txt",
            if write { None } else { file(REMOVE, 0o644) },
        ),
        (
            "src/mode.txt",
            file(SCRIPT, if write { 0o755 } else { 0o644 }),
        ),
        (
            "link",
            if write {
                link(LINK_TARGET, 0o777)
            } else {
                None
            },
        ),
        ("new.txt", if write { file(NEW_FILE, 0o644) } else { None }),
        ("empty", if write { dir(0o755) } else { None }),
        ("old", if write { None } else { dir(0o755) }),
    ]
}

fn assert_state(worktree: &Worktree, write: bool) {
    for (path, image) in expected(write) {
        assert_eq!(
            worktree.image(&rel(path)).unwrap(),
            image,
            "path {path} in the {} state",
            if write { "write" } else { "expect" }
        );
    }
}

/// No target file may hold a strict prefix of its old or new bytes.
fn assert_no_torn_content(worktree: &Worktree) {
    for (path, contents) in [
        ("src/modify.txt", [OLD_MODIFY, NEW_MODIFY]),
        ("src/remove.txt", [REMOVE, REMOVE]),
        ("src/mode.txt", [SCRIPT, SCRIPT]),
        ("new.txt", [NEW_FILE, NEW_FILE]),
    ] {
        let Some(ObservedImage::File { blob, .. }) = worktree.image(&rel(path)).unwrap() else {
            continue;
        };
        for content in contents {
            for cut in 0..content.len() {
                assert_ne!(
                    blob,
                    hash_bytes(&content[..cut]),
                    "{path} holds a {cut}-byte prefix of its old or new content"
                );
            }
        }
    }
}

fn read_records(reader: &WalReader) -> (Vec<WalRecord>, WalInfo) {
    let info = reader.info().clone();
    (reader.read_all().into_result().unwrap(), info)
}

/// A torn tail drops a whole batch: the intent and its records are either all
/// present or all absent.
fn assert_batch_atomic(wal: &[WalRecord], records: &[Record]) {
    let has_intent = wal
        .iter()
        .any(|entry| matches!(&entry.record, Record::TxnBegin(_)));
    let found = wal
        .iter()
        .filter(|entry| matches!(&entry.record, Record::Sheet(_) | Record::DirOp(_)))
        .count();
    assert_eq!(
        has_intent,
        found == records.len(),
        "intent and its records must be durable together"
    );
}

fn assert_every_begin_committed(records: &[WalRecord]) {
    let mut begins = BTreeSet::new();
    let mut commits = BTreeSet::new();
    for entry in records {
        match &entry.record {
            Record::TxnBegin(plan) => {
                begins.insert(plan.id);
            }
            Record::TxnCommit { txn, .. } => {
                commits.insert(*txn);
            }
            _ => {}
        }
    }
    assert_eq!(
        begins, commits,
        "every TxnBegin must have exactly one TxnCommit"
    );
}

fn crash_then_recover(fs: &FaultFs, opts: &WalOptions) -> (Vec<RecoveredTxn>, Vec<WalRecord>) {
    let fs: Arc<dyn Fs> = Arc::new(fs.clone());
    let (mut writer, report) = WalWriter::open(fs.clone(), p(WAL), opts.clone()).unwrap();
    if !report.unacknowledged.is_empty() {
        writer.adopt().unwrap();
    }
    let blobs = BlobStore::open(fs.clone(), p(BLOBS));
    let worktree = Worktree::new(fs.clone(), p(WT));
    let (reader, _) = WalReader::open(fs.clone(), p(WAL), opts.clone()).unwrap();
    let wal_records = reader.read_all().into_result().unwrap();
    let staging = Staging::new(fs.clone(), p(WT));
    let report =
        recover(&wal_records, &mut writer, &blobs, &worktree, &staging, &fs, MAX_EXCHANGES, STORE_ID, GENERATION)
            .unwrap();
    let (after_reader, info) = WalReader::open(fs.clone(), p(WAL), opts.clone()).unwrap();
    let (after, _) = read_records(&after_reader);
    assert_every_begin_committed(&after);
    let verify = verify(fs.clone(), &p("/store"), opts);
    assert!(
        verify.pending_transactions.is_empty(),
        "pending after recovery: {:?}",
        verify.pending_transactions
    );
    assert!(verify.is_clean(), "verify problems: {:?}", verify.problems);
    assert!(info.tail.is_none());
    (report.transactions, after)
}

fn run_crash_point(
    mode: CrashMode,
    crash_at: Option<u64>,
    expected_setup_ops: u64,
    total_ops: u64,
) -> bool {
    let Fixture {
        fs,
        opts,
        mut observations,
        mut executor,
        plan,
        records,
        new_blobs,
        setup_ops,
    } = fixture();
    assert_eq!(
        setup_ops, expected_setup_ops,
        "fixture setup must be deterministic"
    );
    fs.set_crash_mode(mode);
    if let Some(n) = crash_at {
        assert!(
            (1..=total_ops).contains(&n),
            "crash point {n} outside 1..={total_ops}"
        );
        fs.set_fault(Some(Fault::CrashAfter(setup_ops + n)));
    }
    let result = executor.execute(&plan, &records, &new_blobs, &mut observations);
    if let Err(err) = &result {
        assert!(
            err.to_string().contains("simulated power loss"),
            "unexpected execute error at {mode:?}/{crash_at:?}: {err:?}"
        );
    }
    drop(executor);
    fs.crash();

    let worktree = Worktree::new(Arc::new(fs.clone()), p(WT));
    // Determine durability from the recovered WAL, then check I5.
    let fs: Arc<dyn Fs> = Arc::new(fs.clone());
    let (mut writer, report) = WalWriter::open(fs.clone(), p(WAL), opts.clone()).unwrap();
    if !report.unacknowledged.is_empty() {
        writer.adopt().unwrap();
    }
    let (reader, _) = WalReader::open(fs.clone(), p(WAL), opts.clone()).unwrap();
    let (before, _) = read_records(&reader);
    let intent = before
        .iter()
        .any(|entry| matches!(&entry.record, Record::TxnBegin(plan) if plan.id == 1));
    assert_batch_atomic(&before, &records);
    let blobs = BlobStore::open(fs.clone(), p(BLOBS));
    let staging = Staging::new(fs.clone(), p(WT));
    let recovery =
        recover(&before, &mut writer, &blobs, &worktree, &staging, &fs, MAX_EXCHANGES, STORE_ID, GENERATION)
            .unwrap();
    for txn in &recovery.transactions {
        assert!(
            txn.drift.is_empty(),
            "recovery of an internal transaction must not drift: {:?}",
            txn.drift
        );
    }
    let (after_reader, _) = WalReader::open(fs.clone(), p(WAL), opts.clone()).unwrap();
    let (after, _) = read_records(&after_reader);
    assert_every_begin_committed(&after);
    assert_batch_atomic(&after, &records);

    assert_state(&worktree, intent);
    assert_no_torn_content(&worktree);

    let verify = verify(fs.clone(), &p("/store"), &opts);
    assert!(verify.is_clean(), "verify problems: {:?}", verify.problems);
    assert!(verify.pending_transactions.is_empty());
    intent
}

#[test]
fn every_crash_point_preserves_the_transaction_invariant() {
    // Baseline: a successful run defines the mutating-call count.
    let Fixture {
        fs: baseline_fs,
        mut observations,
        mut executor,
        plan,
        records,
        new_blobs,
        setup_ops,
        opts: _opts,
    } = fixture();
    executor
        .execute(&plan, &records, &new_blobs, &mut observations)
        .unwrap();
    let total_ops = baseline_fs.ops() - setup_ops;
    assert!(total_ops > 40, "the plan should exercise many operations");
    drop(executor);

    let mut durable_batch = 0;
    let mut lost_batch = 0;
    for mode in CrashMode::ALL {
        // `None` is the no-crash case: crash() at the end applies `mode` to
        // any unsynced tail, which must already be empty.
        for crash_at in std::iter::once(None).chain((1..=total_ops).map(Some)) {
            if run_crash_point(mode, crash_at, setup_ops, total_ops) {
                durable_batch += 1;
            } else {
                lost_batch += 1;
            }
        }
    }
    assert!(
        durable_batch > 0 && lost_batch > 0,
        "the matrix must cover both sides of batch atomicity ({durable_batch} durable, {lost_batch} lost)"
    );
}

#[test]
fn external_writer_bytes_survive_recovery_as_drift() {
    for mode in CrashMode::ALL {
        for delay in 1..=4u64 {
            let Fixture {
                fs,
                opts,
                mut observations,
                mut executor,
                plan,
                records,
                new_blobs,
                ..
            } = fixture();
            fs.set_crash_mode(mode);
            let ran = Arc::new(AtomicBool::new(false));
            let flag = ran.clone();
            let fault_fs = fs.clone();
            executor.set_test_hook(move |_plan, worktree| {
                // The process is still alive after the intent fsync; if an
                // earlier crash already powered the filesystem off this fails
                // and the hook simply does not represent the external writer.
                if worktree
                    .write_file(&rel("src/modify.txt"), b"external", 0o600)
                    .is_err()
                {
                    return;
                }
                flag.store(true, Ordering::SeqCst);
                // Crash after a few more executor operations. The external
                // bytes are already fsynced, so they must survive.
                fault_fs.set_fault(Some(Fault::CrashAfter(fault_fs.ops() + delay)));
            });
            let result = executor.execute(&plan, &records, &new_blobs, &mut observations);
            assert!(
                result.is_err(),
                "the hook schedules a crash inside the remaining plan"
            );
            drop(executor);
            fs.crash();
            if !ran.load(Ordering::SeqCst) {
                continue;
            }

            let worktree = Worktree::new(Arc::new(fs.clone()), p(WT));
            let external = Some(ObservedImage::File {
                blob: hash_bytes(b"external"),
                mode: 0o600,
            });
            assert_eq!(
                worktree.image(&rel("src/modify.txt")).unwrap(),
                external,
                "external bytes survive the crash before recovery"
            );
            let (transactions, after) = crash_then_recover(&fs, &opts);
            assert_eq!(
                worktree.image(&rel("src/modify.txt")).unwrap(),
                external,
                "recovery must not overwrite another writer's bytes (I2)"
            );
            let txn = transactions
                .iter()
                .find(|txn| txn.txn == plan.id)
                .unwrap_or_else(|| panic!("no recovery report for txn {}", plan.id));
            let drift = txn
                .drift
                .iter()
                .find(|drift| drift.path == rel("src/modify.txt"))
                .unwrap_or_else(|| panic!("drift report: {:?}", txn.drift));
            let observation = drift
                .observation
                .expect("the displacement is durably observed");
            // The durable observation names the external image (I2).
            let record = after
                .iter()
                .find(|entry| entry.lsn == observation)
                .unwrap_or_else(|| panic!("observation {observation} is not in the wal"));
            match &record.record {
                Record::Drift { image, .. } => assert_eq!(
                    *image,
                    DriftImage::File {
                        blob: hash_bytes(b"external"),
                        executable: false,
                    }
                ),
                other => panic!("expected a Drift record, got {other:?}"),
            }
            // All other paths completed their write state.
            for (path, image) in expected(true) {
                if path == "src/modify.txt" {
                    continue;
                }
                assert_eq!(worktree.image(&rel(path)).unwrap(), image, "{path}");
            }
        }
    }
}
