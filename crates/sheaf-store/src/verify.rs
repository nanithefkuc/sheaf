//! Read-only store integrity verification (design §6.1 `sheaf doctor`).
//!
//! [`verify`] walks the WAL from genesis and checks:
//!
//! * frame and batch CRCs and framing (via [`crate::wal::WalReader`]);
//! * Lsn continuity;
//! * that every `Sheet` record's id equals its record Lsn (§1.4);
//! * that every `TxnBegin` plan id equals its record Lsn;
//! * presence, decompression, and BLAKE3 hash of every `Whole` payload blob,
//!   including compaction and re-genesis results (§6.1, §3.8);
//! * `TxnBegin` records without a `TxnCommit` (pending intents, §3.9).
//!
//! Nothing is modified: a torn tail is reported as a warning, and the records
//! before the first structural error are still checked.

use std::path::Path;
use std::sync::Arc;

use sheaf_core::blob::BlobHash;
use sheaf_core::ids::{Lsn, SheetId, TxnId};
use sheaf_core::sheet::{Sheet, SheetPayload};
use sheaf_core::txn::TxnKind;

use crate::blobs::{BlobStore, BlobStoreError, DEFAULT_ZSTD_LEVEL};
use crate::fs::Fs;
use crate::record::Record;
use crate::snapshot::Snapshot;
use crate::wal::{WalInfo, WalOptions, WalReader};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Error,
    Warning,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifyProblem {
    pub severity: Severity,
    pub kind: VerifyProblemKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VerifyProblemKind {
    /// The WAL could not even be opened/scanned.
    Scan { reason: String },
    /// Reading stopped at a structural or decoding error.
    Read { reason: String },
    /// A torn tail was found (recoverable by the next writer open).
    TornTail { segment: u64, removed_bytes: u64 },
    /// A Sheet record's id is not its record Lsn.
    SheetIdMismatch { sheet: SheetId, record_lsn: Lsn },
    /// A TxnBegin plan's id is not its record Lsn.
    TxnIdMismatch { txn: TxnId, record_lsn: Lsn },
    /// A DirOp's id is not its record Lsn.
    DirOpIdMismatch {
        dirop: sheaf_core::ids::DirOpId,
        record_lsn: Lsn,
    },
    /// A TxnCommit without a matching TxnBegin.
    CommitWithoutBegin { txn: TxnId, lsn: Lsn },
    /// A `Whole` Sheet references a blob that is not on disk.
    BlobMissing { sheet: SheetId, blob: BlobHash },
    /// A referenced blob fails decompression or hash verification.
    BlobCorrupt {
        sheet: SheetId,
        blob: BlobHash,
        reason: String,
    },
    /// A referenced blob could not be read for a non-missing reason.
    BlobIo {
        sheet: SheetId,
        blob: BlobHash,
        reason: String,
    },
    /// A `Whole` Sheet's `size` does not match the blob's length.
    BlobSizeMismatch {
        sheet: SheetId,
        blob: BlobHash,
        expected: u64,
        actual: u64,
    },
}

/// A `TxnBegin` with no `TxnCommit` (rolled forward by recovery, §3.9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingTxn {
    pub txn: TxnId,
    pub begin_lsn: Lsn,
    pub kind: TxnKind,
}

#[derive(Clone, Debug)]
pub struct VerifyReport {
    /// WAL framing information from the read-only scan.
    pub info: WalInfo,
    /// Known records decoded and checked.
    pub records: u64,
    pub last_lsn: Option<Lsn>,
    pub problems: Vec<VerifyProblem>,
    /// `TxnBegin` records with no matching `TxnCommit` (§3.9).
    pub pending_transactions: Vec<PendingTxn>,
}

impl VerifyReport {
    /// True when no [`Severity::Error`] problem was found. Torn tails are
    /// warnings; pending transactions are reported separately.
    pub fn is_clean(&self) -> bool {
        !self
            .problems
            .iter()
            .any(|problem| problem.severity == Severity::Error)
    }

    pub fn errors(&self) -> impl Iterator<Item = &VerifyProblem> {
        self.problems
            .iter()
            .filter(|problem| problem.severity == Severity::Error)
    }

    pub fn warnings(&self) -> impl Iterator<Item = &VerifyProblem> {
        self.problems
            .iter()
            .filter(|problem| problem.severity == Severity::Warning)
    }
}

/// Verifies the generation directory `gen_dir` — the directory holding this
/// generation's `wal/` and `blobs/` (e.g. `.sheaf/gen-1/`) — without modifying
/// it. The `.sheaf/` top level is not accepted: a generation's WAL and blobs
/// live inside its generation directory, and every owned caller resolves
/// `gen_dir` from `.sheaf/CURRENT` first.
pub fn verify(fs: Arc<dyn Fs>, gen_dir: &Path, opts: &WalOptions) -> VerifyReport {
    let wal_dir = gen_dir.join("wal");
    let blobs = BlobStore::new(fs.clone(), gen_dir.join("blobs"), DEFAULT_ZSTD_LEVEL);
    let empty_info = WalInfo {
        segments: Vec::new(),
        records: 0,
        next_lsn: crate::wal::FIRST_LSN,
        tail: None,
        watermark: None,
        watermark_damaged: false,
        unacknowledged: Vec::new(),
    };

    // The generation's validated suffix floor: a repaired generation's WAL
    // starts at `suffix_start_lsn`, never at FIRST_LSN. A directory without
    // a readable GENERATION header is a raw WAL (test fixture) and keeps
    // FIRST_LSN; a corrupt header surfaces through the scan's own errors.
    let first_lsn = crate::generation::read_generation(&fs, gen_dir)
        .map(|header| header.suffix_start_lsn)
        .unwrap_or(crate::wal::FIRST_LSN);
    let (reader, info) = match WalReader::open_at(fs.clone(), wal_dir.clone(), opts.clone(), first_lsn) {
        Ok(opened) => opened,
        Err(err) => {
            return VerifyReport {
                info: empty_info,
                records: 0,
                last_lsn: None,
                problems: vec![problem(
                    Severity::Error,
                    VerifyProblemKind::Scan {
                        reason: err.to_string(),
                    },
                )],
                pending_transactions: Vec::new(),
            };
        }
    };

    let mut problems = Vec::new();
    if let Some(tail) = &info.tail {
        problems.push(problem(
            Severity::Warning,
            VerifyProblemKind::TornTail {
                segment: tail.segment_seq,
                removed_bytes: tail.removed_bytes(),
            },
        ));
    }

    // A repaired generation's history is its recovery snapshot followed by
    // the WAL suffix: pending intents and blob references carried in the
    // snapshot belong to this generation (§3.8.4). Without a valid base the
    // suffix cannot be judged, so its absence is an error.
    let base = if first_lsn > crate::wal::FIRST_LSN {
        match Snapshot::newest_at_most(&fs, &wal_dir, first_lsn - 1) {
            Ok(Some(snapshot)) => snapshot.records,
            Ok(None) => {
                problems.push(problem(
                    Severity::Error,
                    VerifyProblemKind::Scan {
                        reason: format!(
                            "repaired generation (suffix starts at Lsn {first_lsn}) has no valid recovery snapshot"
                        ),
                    },
                ));
                Vec::new()
            }
            Err(err) => {
                problems.push(problem(
                    Severity::Error,
                    VerifyProblemKind::Scan {
                        reason: err.to_string(),
                    },
                ));
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };
    check_records(&base, &blobs, &mut problems);

    let outcome = reader.read_all();
    let records = outcome.records;
    check_records(&records, &blobs, &mut problems);

    if let Some(err) = outcome.error {
        problems.push(problem(
            Severity::Error,
            VerifyProblemKind::Read {
                reason: err.to_string(),
            },
        ));
    }

    let pending_transactions = pending_transactions(base.iter().chain(&records), &mut problems);
    let last_lsn = records.last().map(|record| record.lsn);
    VerifyReport {
        info,
        records: records.len() as u64,
        last_lsn,
        problems,
        pending_transactions,
    }
}

/// Checks id invariants and blobs for already-decoded records.
fn check_records(
    records: &[crate::wal::WalRecord],
    blobs: &BlobStore,
    problems: &mut Vec<VerifyProblem>,
) {
    for entry in records {
        if let Record::Sheet(sheet) = &entry.record {
            if sheet.id != entry.lsn {
                problems.push(problem(
                    Severity::Error,
                    VerifyProblemKind::SheetIdMismatch {
                        sheet: sheet.id,
                        record_lsn: entry.lsn,
                    },
                ));
            }
        }
        if let Record::TxnBegin(plan) = &entry.record {
            if plan.id != entry.lsn {
                problems.push(problem(
                    Severity::Error,
                    VerifyProblemKind::TxnIdMismatch {
                        txn: plan.id,
                        record_lsn: entry.lsn,
                    },
                ));
            }
        }
        if let Record::DirOp(op) = &entry.record {
            if op.id != entry.lsn {
                problems.push(problem(
                    Severity::Error,
                    VerifyProblemKind::DirOpIdMismatch {
                        dirop: op.id,
                        record_lsn: entry.lsn,
                    },
                ));
            }
        }
        match &entry.record {
            Record::Sheet(sheet) => check_blob(sheet, blobs, problems),
            Record::Compact { result, .. } => check_blob(result, blobs, problems),
            Record::Regenesis { base, .. } => check_blob(base, blobs, problems),
            _ => {}
        }
    }
}

fn check_blob(sheet: &Sheet, blobs: &BlobStore, problems: &mut Vec<VerifyProblem>) {
    let SheetPayload::Whole { blob, size, .. } = &sheet.payload else {
        return;
    };
    match blobs.get(blob) {
        Ok(bytes) => {
            if bytes.len() as u64 != *size {
                problems.push(problem(
                    Severity::Error,
                    VerifyProblemKind::BlobSizeMismatch {
                        sheet: sheet.id,
                        blob: *blob,
                        expected: *size,
                        actual: bytes.len() as u64,
                    },
                ));
            }
        }
        Err(BlobStoreError::Missing(_)) => problems.push(problem(
            Severity::Error,
            VerifyProblemKind::BlobMissing {
                sheet: sheet.id,
                blob: *blob,
            },
        )),
        Err(BlobStoreError::Corrupt { reason, .. }) | Err(BlobStoreError::Compression(reason)) => {
            problems.push(problem(
                Severity::Error,
                VerifyProblemKind::BlobCorrupt {
                    sheet: sheet.id,
                    blob: *blob,
                    reason,
                },
            ))
        }
        Err(BlobStoreError::Io(err)) => problems.push(problem(
            Severity::Error,
            VerifyProblemKind::BlobIo {
                sheet: sheet.id,
                blob: *blob,
                reason: err.to_string(),
            },
        )),
    }
}

fn pending_transactions<'a>(
    records: impl IntoIterator<Item = &'a crate::wal::WalRecord>,
    problems: &mut Vec<VerifyProblem>,
) -> Vec<PendingTxn> {
    let mut pending: Vec<PendingTxn> = Vec::new();
    for entry in records {
        match &entry.record {
            Record::TxnBegin(plan) => pending.push(PendingTxn {
                txn: plan.id,
                begin_lsn: entry.lsn,
                kind: plan.kind,
            }),
            Record::TxnCommit { txn, .. } => match pending.iter().position(|item| item.txn == *txn)
            {
                Some(index) => {
                    pending.remove(index);
                }
                None => problems.push(problem(
                    Severity::Error,
                    VerifyProblemKind::CommitWithoutBegin {
                        txn: *txn,
                        lsn: entry.lsn,
                    },
                )),
            },
            _ => {}
        }
    }
    pending
}

fn problem(severity: Severity, kind: VerifyProblemKind) -> VerifyProblem {
    VerifyProblem { severity, kind }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{FaultFs, Fs};
    use crate::record::{Record, RecordCodec};
    use crate::wal::test_support::write_segment;
    use crate::wal::{BATCH_HEADER_LEN, split_segment};
    use sheaf_core::blob::hash_bytes;
    use sheaf_core::dirop::{DirOp, DirOpKind, EntryKind, RelPath};
    use sheaf_core::ids::{FileId, Lsn};
    use sheaf_core::mask::Mask;
    use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
    use sheaf_core::txn::{DirPlan, TxnKind, TxnPlan};
    use std::path::PathBuf;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn sheet(id: Lsn, file: FileId) -> Sheet {
        Sheet {
            id,
            file_id: file,
            parents: Mask::new(),
            actor: 1,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload: SheetPayload::TextOps(vec![PosOp::Insert {
                byte_pos: 0,
                bytes: b"x".to_vec(),
            }]),
        }
    }

    fn whole(id: Lsn, blob: [u8; 32], size: u64) -> Sheet {
        let mut sheet = sheet(id, 1);
        sheet.payload = SheetPayload::Whole {
            blob,
            size,
            kind: ContentKind::Text,
        };
        sheet
    }

    fn plan(id: Lsn) -> TxnPlan {
        TxnPlan {
            id,
            kind: TxnKind::Capture,
            view: 0,
            files: Vec::new(),
            dir: DirPlan::default(),
            writes: Vec::new(),
            dirs: Vec::new(),
        }
    }

    fn encoded(codec: &mut RecordCodec, record: &Record) -> (u16, u16, Vec<u8>) {
        let encoded = codec.encode(record).unwrap();
        (encoded.kind, encoded.flags, encoded.payload)
    }

    fn setup() -> FaultFs {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/store/wal")).unwrap();
        fs.create_dir_all(&p("/store/blobs")).unwrap();
        fs
    }

    fn verify_fs(fs: &FaultFs) -> VerifyReport {
        verify(Arc::new(fs.clone()), &p("/store"), &WalOptions::default())
    }

    fn problems(report: &VerifyReport) -> Vec<&VerifyProblemKind> {
        report
            .problems
            .iter()
            .map(|problem| &problem.kind)
            .collect()
    }

    fn blobs(fs: &FaultFs) -> BlobStore {
        BlobStore::new(Arc::new(fs.clone()), p("/store/blobs"), DEFAULT_ZSTD_LEVEL)
    }

    #[test]
    fn clean_store_has_no_errors() {
        let fs = setup();
        let blob = blobs(&fs);
        let hash = blob.put(b"whole content").unwrap();
        let mut codec = RecordCodec::new();
        let batches = vec![
            vec![
                {
                    let (k, f, b) = encoded(&mut codec, &Record::Sheet(sheet(1, 1)));
                    (1, k, f, b)
                },
                {
                    let (k, f, b) = encoded(&mut codec, &Record::Sheet(whole(2, hash, 13)));
                    (2, k, f, b)
                },
            ],
            vec![{
                let (k, f, b) = encoded(&mut codec, &Record::TxnBegin(plan(3)));
                (3, k, f, b)
            }],
            vec![{
                let (k, f, b) = encoded(
                    &mut codec,
                    &Record::TxnCommit {
                        txn: 3,
                        drift: Vec::new(),
                    },
                );
                (4, k, f, b)
            }],
        ];
        write_segment(&fs, &p("/store/wal"), 0, 1, &batches);
        let report = verify_fs(&fs);
        assert!(report.is_clean(), "{:?}", report.problems);
        assert_eq!(report.records, 4);
        assert_eq!(report.last_lsn, Some(4));
        assert!(report.pending_transactions.is_empty());
        assert!(report.problems.is_empty());
    }

    #[test]
    fn detects_sheet_and_txn_id_mismatches_and_orphan_commits() {
        let fs = setup();
        let mut codec = RecordCodec::new();
        let batches = vec![vec![
            {
                let (k, f, b) = encoded(&mut codec, &Record::Sheet(sheet(5, 1)));
                (1, k, f, b)
            },
            {
                let (k, f, b) = encoded(&mut codec, &Record::TxnBegin(plan(9)));
                (2, k, f, b)
            },
            {
                let (k, f, b) = encoded(
                    &mut codec,
                    &Record::TxnCommit {
                        txn: 2,
                        drift: Vec::new(),
                    },
                );
                (3, k, f, b)
            },
            {
                let (k, f, b) = encoded(
                    &mut codec,
                    &Record::DirOp(DirOp {
                        id: 99,
                        file_id: 1,
                        parent: None,
                        kind: DirOpKind::Link {
                            path: RelPath::new("a").unwrap(),
                            entry: EntryKind::File,
                        },
                    }),
                );
                (4, k, f, b)
            },
        ]];
        write_segment(&fs, &p("/store/wal"), 0, 1, &batches);
        let report = verify_fs(&fs);
        let kinds = problems(&report);
        assert!(kinds.contains(&&VerifyProblemKind::SheetIdMismatch {
            sheet: 5,
            record_lsn: 1
        }));
        assert!(kinds.contains(&&VerifyProblemKind::TxnIdMismatch {
            txn: 9,
            record_lsn: 2
        }));
        assert!(kinds.contains(&&VerifyProblemKind::CommitWithoutBegin { txn: 2, lsn: 3 }));
        assert_eq!(report.pending_transactions.len(), 1);
        assert_eq!(report.pending_transactions[0].txn, 9);
        assert_eq!(report.pending_transactions[0].begin_lsn, 2);
        assert!(!report.is_clean());
    }

    #[test]
    fn pending_transaction_is_reported() {
        let fs = setup();
        let mut codec = RecordCodec::new();
        let (k, f, b) = encoded(&mut codec, &Record::TxnBegin(plan(1)));
        write_segment(&fs, &p("/store/wal"), 0, 1, &[vec![(1, k, f, b)]]);
        let report = verify_fs(&fs);
        assert!(report.is_clean());
        assert_eq!(
            report.pending_transactions,
            vec![PendingTxn {
                txn: 1,
                begin_lsn: 1,
                kind: TxnKind::Capture
            }]
        );
    }

    #[test]
    fn detects_missing_corrupt_and_mis_sized_blobs() {
        let fs = setup();
        let blob = blobs(&fs);
        let missing = hash_bytes(b"not on disk");
        let present = blob.put(b"present").unwrap();
        let corrupt = blob.put(b"corrupt me").unwrap();
        let wrong_size = blob.put(b"size").unwrap();
        let unreadable = blob.put(b"unreadable").unwrap();
        fs.write(&blob.path_for(&corrupt), b"garbage").unwrap();
        fs.remove_file(&blob.path_for(&unreadable)).unwrap();
        fs.create_dir_all(&blob.path_for(&unreadable)).unwrap();
        let mut codec = RecordCodec::new();
        let sheets = [
            sheet(1, 1),
            whole(2, missing, 4),
            whole(3, present, 7),
            whole(4, corrupt, 10),
            whole(5, wrong_size, 99),
            whole(6, unreadable, 10),
        ];
        let mut batch = Vec::new();
        for (index, sheet) in sheets.iter().enumerate() {
            let (k, f, b) = encoded(&mut codec, &Record::Sheet(sheet.clone()));
            batch.push((index as u64 + 1, k, f, b));
        }
        write_segment(&fs, &p("/store/wal"), 0, 1, &[batch]);
        let report = verify_fs(&fs);
        let kinds = problems(&report);
        assert!(kinds.contains(&&VerifyProblemKind::BlobMissing {
            sheet: 2,
            blob: missing
        }));
        assert!(kinds.iter().any(|kind| matches!(
            kind,
            VerifyProblemKind::BlobCorrupt { sheet: 4, blob: b, .. } if *b == corrupt
        )));
        assert!(kinds.contains(&&VerifyProblemKind::BlobSizeMismatch {
            sheet: 5,
            blob: wrong_size,
            expected: 99,
            actual: 4
        }));
        assert!(kinds.iter().any(|kind| matches!(
            kind,
            VerifyProblemKind::BlobIo { sheet: 6, blob: b, .. } if *b == unreadable
        )));
        assert_eq!(blob.get(&present).unwrap(), b"present");
    }

    #[test]
    fn reports_torn_tail_as_warning() {
        let fs = setup();
        let mut codec = RecordCodec::new();
        let (k, f, b) = encoded(&mut codec, &Record::Sheet(sheet(1, 1)));
        write_segment(&fs, &p("/store/wal"), 0, 1, &[vec![(1, k, f, b)]]);
        let len = fs
            .metadata(&p("/store/wal/0000000000000000.log"))
            .unwrap()
            .len;
        fs.truncate(&p("/store/wal/0000000000000000.log"), len - 2)
            .unwrap();
        let report = verify_fs(&fs);
        assert!(report.is_clean());
        assert!(
            report
                .problems
                .iter()
                .any(|problem| matches!(problem.kind, VerifyProblemKind::TornTail { .. }))
        );
        assert_eq!(report.warnings().count(), 1, "{:?}", report.problems);
    }

    #[test]
    fn reports_corruption_after_checking_earlier_records() {
        let fs = setup();
        let mut codec = RecordCodec::new();
        let first = encoded(&mut codec, &Record::Sheet(sheet(1, 1)));
        let second = encoded(&mut codec, &Record::Sheet(sheet(2, 1)));
        let third = encoded(&mut codec, &Record::Sheet(sheet(3, 1)));
        write_segment(
            &fs,
            &p("/store/wal"),
            0,
            1,
            &[
                vec![(1, first.0, first.1, first.2)],
                vec![(2, second.0, second.1, second.2)],
            ],
        );
        // The corrupted batch lives in a NON-last segment: framing damage
        // past the watermark in the last segment would be a clearly torn
        // tail, not the corruption this test reports.
        write_segment(
            &fs,
            &p("/store/wal"),
            1,
            3,
            &[vec![(3, third.0, third.1, third.2)]],
        );
        let path = p("/store/wal/0000000000000000.log");
        let mut bytes = fs.content(&path).unwrap();
        let split = split_segment(&bytes, 0).unwrap();
        let corrupt_at = split.batches[1].offset + BATCH_HEADER_LEN;
        bytes[corrupt_at] ^= 0xff;
        fs.write(&path, &bytes).unwrap();
        let report = verify_fs(&fs);
        assert!(!report.is_clean());
        assert_eq!(report.records, 1);
        assert!(
            report
                .errors()
                .any(|problem| matches!(problem.kind, VerifyProblemKind::Read { .. }))
        );
    }

    #[test]
    fn scan_error_is_reported() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/store/wal")).unwrap();
        fs.write(&p("/store/wal/not-a-segment.log"), b"x").unwrap();
        let report = verify_fs(&fs);
        assert!(!report.is_clean());
        assert!(matches!(
            report.problems[0].kind,
            VerifyProblemKind::Scan { .. }
        ));
        assert_eq!(report.records, 0);
    }

    #[test]
    fn compaction_and_regenesis_whole_payloads_are_checked() {
        let fs = setup();
        let blob = blobs(&fs);
        let hash = blob.put(b"result").unwrap();
        let mut codec = RecordCodec::new();
        let (k, f, b) = encoded(&mut codec, &Record::Sheet(sheet(1, 1)));
        let result = whole(2, hash, 6);
        let compact = encoded(
            &mut codec,
            &Record::Compact {
                file: 1,
                members: [1u64].into_iter().collect::<Mask>(),
                result: result.clone(),
            },
        );
        let regenesis = encoded(
            &mut codec,
            &Record::Regenesis {
                file: 1,
                horizon: Mask::new(),
                base: result,
                base_mode: Some(0o644),
                dropped: Mask::new(),
            },
        );
        write_segment(
            &fs,
            &p("/store/wal"),
            0,
            1,
            &[
                vec![(1, k, f, b)],
                vec![(2, compact.0, compact.1, compact.2)],
                vec![(3, regenesis.0, regenesis.1, regenesis.2)],
            ],
        );
        let report = verify_fs(&fs);
        assert!(report.is_clean(), "{:?}", report.problems);
        assert_eq!(report.records, 3);
    }
}
