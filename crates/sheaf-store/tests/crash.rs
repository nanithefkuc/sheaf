//! Crash-injection tests for WAL append/group-commit (§3.9, §10.1 #11).
//!
//! `FaultFs` models unsynced writes as lost at `crash()`. For every possible
//! crash point we assert that the recovered WAL is a prefix of the batches
//! that were appended: no partial batch, no record reordered, and every batch
//! whose `sync()` returned is present.
//!
//! The matrix runs each crash point under all four crash modes, in a
//! deterministic per-point order (`Drop`, `ZeroFill`, `Prefix`, `Garbage`),
//! with multiple seeds for the modes whose output depends on one.
//! Batch-policy matrices include sync schedules of every 2nd/3rd batch with a
//! tiny segment limit, so a segment rollover happens while the old segment is
//! still dirty.

use std::path::PathBuf;
use std::sync::Arc;

use sheaf_core::ids::FileId;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{Sheet, SheetFlags, SheetPayload};
use sheaf_core::txn::{DirPlan, TxnKind, TxnPlan};
use sheaf_store::fs::{CrashMode, Fault, FaultFs, Fs};
use sheaf_store::record::Record;
use sheaf_store::wal::{FsyncPolicy, WalError, WalOptions, WalReader, WalWriter};

fn p(path: &str) -> PathBuf {
    PathBuf::from(path)
}

fn durable_setup(fs: &FaultFs) {
    fs.create_dir_all(&p("/store/wal")).unwrap();
    fs.create_dir_all(&p("/store/blobs")).unwrap();
    fs.sync_dir(&p("/")).unwrap();
    fs.sync_dir(&p("/store")).unwrap();
    fs.sync_dir(&p("/store/wal")).unwrap();
    fs.sync_dir(&p("/store/blobs")).unwrap();
}

fn sheet(id: u64, file: FileId) -> Sheet {
    Sheet {
        id,
        file_id: file,
        parents: Mask::new(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::TextOps(Vec::new()),
    }
}

type Batch = Vec<Record>;

/// Highest fault position exercised. A run with every crash point covered
/// also includes the no-fault case (the final `crash()` then applies the
/// selected crash mode to any unsynced tail).
const CRASH_POINTS: u64 = 64; // exclusive: crash points 0..63
/// Seed values for the crash modes whose output depends on one. The full
/// matrix runs each of these for Prefix and Garbage.
const MODE_SEEDS: [u64; 3] = [0, 1, 13];

/// Builds four batches using the writer's next Lsn, 1 or 2 records each.
fn batches(writer: &mut WalWriter) -> Vec<Batch> {
    make_batches(writer, 4)
}

fn make_batches(writer: &mut WalWriter, count: usize) -> Vec<Batch> {
    let mut out = Vec::new();
    let mut next = writer.next_lsn();
    for index in 0..count as u64 {
        let first = next;
        let mut batch = vec![Record::Sheet(sheet(first, index))];
        next += 1;
        if index % 2 == 1 {
            batch.push(Record::TxnCommit {
                txn: first - 1,
                drift: Vec::new(),
            });
            next += 1;
        }
        out.push(batch);
    }
    out
}

/// Asserts the recovered records are exactly a prefix of the attempted
/// batches, that the batch boundary is respected, and that every batch whose
/// `sync()` returned Ok is present.
fn assert_prefix(
    fs: &FaultFs,
    batches: &[Batch],
    confirmed_batches: usize,
    attempted_batches: usize,
    flat: &[(u64, Record)],
) {
    let (reader, _) =
        WalReader::open(Arc::new(fs.clone()), p("/store/wal"), WalOptions::default()).unwrap();
    let outcome = reader.read_all();
    assert!(outcome.error.is_none(), "{:?}", outcome.error);
    let recovered: Vec<(u64, Record)> = outcome
        .records
        .into_iter()
        .map(|entry| (entry.lsn, entry.record))
        .collect();
    let k = recovered.len();
    assert!(confirmed_batches <= attempted_batches);
    let confirmed_records: usize = batches
        .iter()
        .take(confirmed_batches)
        .map(|batch| batch.len())
        .sum();
    assert!(
        k >= confirmed_records,
        "confirmed synced batch {confirmed_batches} ({confirmed_records} records) lost \
         (recovered {k} records)"
    );
    assert!(
        k <= flat.len(),
        "recovered more records ({k}) than were attempted ({})",
        flat.len()
    );
    assert_eq!(
        recovered,
        flat[..k].to_vec(),
        "recovered records are not a prefix (attempted {attempted_batches} batches)"
    );
    let mut boundary = 0usize;
    let mut boundaries = Vec::new();
    for batch in batches.iter().take(attempted_batches) {
        boundary += batch.len();
        boundaries.push(boundary);
    }
    assert!(
        k == 0 || boundaries.contains(&k),
        "recovered {k} records ends inside a batch; boundaries {boundaries:?}"
    );
    assert_eq!(
        reader.read_from(1).into_result().unwrap().len(),
        k,
        "re-read differs"
    );
}

/// Hardware crash modes, with the deterministic seed values to use for each.
/// Drop and ZeroFill ignore the seed; Prefix and Garbage vary it.
fn seeds_for(mode: CrashMode) -> &'static [u64] {
    match mode {
        CrashMode::Drop | CrashMode::ZeroFill => &[0],
        CrashMode::Prefix | CrashMode::Garbage => &MODE_SEEDS,
    }
}

/// Runs the crash matrix for every fault position under every crash mode.
///
/// The visiting order of the four modes is a deterministic function of the
/// crash point (rotated by `n`), and Prefix/Garbage additionally vary the seed
/// so the recovered suffix is not always selected by the same hash.
fn crash_matrix(options: WalOptions, batch_count: usize, sync_every: usize) {
    let policy = options.fsync;
    assert!(sync_every >= 1);
    for n in 0..CRASH_POINTS {
        let mut modes = CrashMode::ALL;
        let rotate = (n as usize) % modes.len();
        modes.rotate_left(rotate);
        for mode in modes {
            for &seed in seeds_for(mode) {
                run_crash_point(
                    options.clone(),
                    policy,
                    batch_count,
                    sync_every,
                    n,
                    mode,
                    seed,
                );
            }
        }
    }
}

fn run_crash_point(
    options: WalOptions,
    policy: FsyncPolicy,
    batch_count: usize,
    sync_every: usize,
    crash_point: u64,
    mode: CrashMode,
    seed: u64,
) {
    let fs = FaultFs::new();
    durable_setup(&fs);
    fs.set_crash_mode(mode);
    fs.set_crash_seed(seed);
    let (mut writer, _) = WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), options).unwrap();
    let batches = make_batches(&mut writer, batch_count);
    let base = fs.ops();
    // Fault positions are 1-based, so crash point 0 is the no-fault case: the
    // final crash below still applies the selected mode to an unsynced tail.
    fs.set_fault(Some(Fault::CrashAfter(base + crash_point)));

    let mut confirmed = 0usize;
    let mut attempted = 0usize;
    let mut flat = Vec::new();
    for batch in &batches {
        let start = writer.next_lsn();
        let result = writer.append_batch(batch);
        // A failed append may still have written the whole batch before the
        // error (for example an fsync failure), so it is part of the possible
        // recovered prefix and of the boundary set.
        flat.extend(
            batch
                .iter()
                .enumerate()
                .map(|(index, record)| (start + index as u64, record.clone())),
        );
        attempted += 1;
        if result.is_err() {
            break;
        }
        match policy {
            // append_batch(fsync = always) syncs before returning Ok.
            FsyncPolicy::Always => confirmed = attempted,
            FsyncPolicy::Batch => {
                if attempted % sync_every == 0 {
                    match writer.sync() {
                        Ok(()) => confirmed = attempted,
                        Err(_) => break,
                    }
                }
            }
        }
    }

    fs.crash();
    assert_prefix(&fs, &batches, confirmed, attempted, &flat);
}

fn options(policy: FsyncPolicy) -> WalOptions {
    WalOptions {
        fsync: policy,
        ..WalOptions::default()
    }
}

fn rollover_options(policy: FsyncPolicy) -> WalOptions {
    WalOptions {
        fsync: policy,
        max_segment_bytes: 1,
        ..WalOptions::default()
    }
}

#[test]
fn batch_policy_crash_at_every_op() {
    crash_matrix(options(FsyncPolicy::Batch), 4, 1);
}

#[test]
fn always_policy_crash_at_every_op() {
    crash_matrix(options(FsyncPolicy::Always), 4, 1);
}

#[test]
fn batch_policy_crash_at_every_op_with_rollover() {
    crash_matrix(rollover_options(FsyncPolicy::Batch), 4, 1);
}

#[test]
fn always_policy_crash_at_every_op_with_rollover() {
    crash_matrix(rollover_options(FsyncPolicy::Always), 4, 1);
}

/// The rollover-fsync case: append two batches without syncing between them,
/// so the second append rolls the segment while the first is still dirty;
/// only then sync. Every crash point and crash mode is covered.
#[test]
fn batch_policy_syncs_every_two_batches_across_rollovers() {
    crash_matrix(rollover_options(FsyncPolicy::Batch), 6, 2);
}

#[test]
fn batch_policy_syncs_every_three_batches_across_rollovers() {
    crash_matrix(rollover_options(FsyncPolicy::Batch), 6, 3);
}

#[test]
fn injected_io_error_then_crash_recovers_a_prefix() {
    let options = WalOptions::default();
    for n in 1..=20 {
        let fs = FaultFs::new();
        durable_setup(&fs);
        let (mut writer, _) =
            WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), options.clone()).unwrap();
        let batches = batches(&mut writer);
        let base = fs.ops();
        fs.set_fault(Some(Fault::ErrorAt(base + n)));
        let mut confirmed = 0usize;
        let mut appended = 0usize;
        let mut flat = Vec::new();
        let mut hit_error = false;
        for batch in &batches {
            let start = writer.next_lsn();
            if writer.append_batch(batch).is_err() {
                hit_error = true;
                break;
            }
            appended += 1;
            flat.extend(
                batch
                    .iter()
                    .enumerate()
                    .map(|(index, record)| (start + index as u64, record.clone())),
            );
            if writer.sync().is_err() {
                hit_error = true;
                break;
            }
            confirmed += 1;
        }
        if !hit_error {
            continue;
        }
        assert!(matches!(
            writer.append_batch(&batches[0]),
            Err(WalError::Poisoned)
        ));
        fs.crash();
        assert_prefix(&fs, &batches, confirmed, appended, &flat);
    }
}

#[test]
fn synced_data_survives_crash_without_repair() {
    let fs = FaultFs::new();
    durable_setup(&fs);
    let (mut writer, _) =
        WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), WalOptions::default()).unwrap();
    let batch = batches(&mut writer).remove(0);
    writer.append_batch(&batch).unwrap();
    writer.sync().unwrap();
    fs.crash();
    let path = p("/store/wal/0000000000000000.log");
    assert!(
        fs.metadata(&path).unwrap().is_file,
        "synced segment vanished after crash"
    );
    let (reader, info) =
        WalReader::open(Arc::new(fs), p("/store/wal"), WalOptions::default()).unwrap();
    assert_eq!(info.records, batch.len() as u64);
    assert_eq!(reader.read_all().into_result().unwrap().len(), batch.len());
}

#[test]
fn unsynced_append_is_lost_and_starting_over_reuses_lsn_one() {
    let fs = FaultFs::new();
    durable_setup(&fs);
    let (mut writer, _) =
        WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), WalOptions::default()).unwrap();
    let batch = batches(&mut writer).remove(0);
    writer.append_batch(&batch).unwrap();
    fs.crash();
    assert!(reader_is_empty(&fs));
    let (mut writer, report) =
        WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), WalOptions::default()).unwrap();
    assert_eq!(report.info.next_lsn, 1);
    assert_eq!(report.truncation, None);
    let lsn = writer.next_lsn();
    writer
        .append_batch(&[Record::Sheet(sheet(lsn, 0))])
        .unwrap();
    writer.sync().unwrap();
    assert!(!reader_is_empty(&fs));
}

fn reader_is_empty(fs: &FaultFs) -> bool {
    let (reader, _) =
        WalReader::open(Arc::new(fs.clone()), p("/store/wal"), WalOptions::default()).unwrap();
    reader.read_all().into_result().unwrap().is_empty()
}

#[test]
fn txn_plan_must_use_its_record_lsn() {
    let fs = FaultFs::new();
    durable_setup(&fs);
    let (mut writer, _) =
        WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), WalOptions::default()).unwrap();
    let plan = TxnPlan {
        id: 99,
        kind: TxnKind::Capture,
        view: 0,
        files: Vec::new(),
        dir: DirPlan::default(),
        writes: Vec::new(),
        dirs: Vec::new(),
    };
    let err = writer.append_batch(&[Record::TxnBegin(plan)]).unwrap_err();
    assert!(matches!(
        err,
        WalError::TxnIdMismatch { txn: 99, record: 1 }
    ));
}

#[test]
fn wal_and_blobs_share_the_fs_abstraction() {
    let fs = FaultFs::new();
    durable_setup(&fs);
    let blobs = sheaf_store::BlobStore::open(Arc::new(fs.clone()), p("/store/blobs"));
    let hash = blobs.put(b"payload").unwrap();
    let (mut writer, _) =
        WalWriter::open(Arc::new(fs.clone()), p("/store/wal"), WalOptions::default()).unwrap();
    let lsn = writer.next_lsn();
    let mut sheet = sheet(lsn, 1);
    sheet.payload = SheetPayload::Whole {
        blob: hash,
        size: 7,
        kind: sheaf_core::sheet::ContentKind::Text,
    };
    writer.append_batch(&[Record::Sheet(sheet)]).unwrap();
    writer.sync().unwrap();
    fs.crash();
    assert_eq!(blobs.get(&hash).unwrap(), b"payload");
}
