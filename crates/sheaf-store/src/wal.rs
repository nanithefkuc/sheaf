//! Write-ahead log: segment layout, framing, compression, recovery (design
//! §6.1, §3.9).
//!
//! # Layout
//!
//! Segments are `wal/<seq>.log` (16-decimal-digit sequence, starting at 0).
//! Each segment starts with a fixed 30-byte header:
//!
//! ```text
//! magic "SHEAFW2\n" | version u16 | segment seq u64 | first lsn u64 | crc32c u32
//! ```
//!
//! The header is followed by *batch frames*. One [`WalWriter::append_batch`]
//! call produces exactly one batch frame, so a batch is the unit that
//! group-commit fsyncs. A batch frame is:
//!
//! ```text
//! magic "SHFB" | stored len u32 | raw len u32 | encoding u8 | record count u32 | crc32c u32 | body
//! ```
//!
//! The `u32` record count *is* format 1.0; the earlier `u16` layout never
//! shipped and is discarded, not migrated. A reader never treats an
//! unsupported layout as a torn tail.
//!
//! `body` is the concatenation of record frames, either raw or zstd-compressed
//! (the CRC covers the uncompressed body). A record frame is:
//!
//! ```text
//! len u32 | kind u16 | flags u16 | lsn u64 | crc32c u32 | payload
//! ```
//!
//! The record CRC covers `len, kind, flags, lsn` and the payload. Kind codes
//! and the skippable flag live in [`crate::record`].
//!
//! # Limits
//!
//! Format limits are immutable and checked by readers: 1 GiB per encoded or
//! decoded batch ([`MAX_BATCH_BYTES`]), 2³² − 1 records per batch. The write
//! cap [`WalOptions::max_batch_bytes`] (default 256 MiB uncompressed) only
//! constrains writers; lowering it never changes what a reader accepts.
//!
//! # Publication and recovery
//!
//! [`WalWriter::open`] scans every segment against the [`crate::highwater`]
//! watermark and classifies the tail:
//!
//! * *Clearly torn* (last segment only, past `acked`): everything from the
//!   first invalid frame is truncated automatically; the cut bytes are first
//!   quarantined under `wal/quarantine/`.
//! * *Ambiguous* (the store fails closed): any damage **before** `acked`, or
//!   any damaged watermark slot even with a clean EOF. The repair latch
//!   `wal/REPAIR_REQUIRED` is written and fsynced before the active log is
//!   touched, and the bytes are quarantined; the store then opens read-only.
//! * *Unacknowledged valid frames* past `acked`: adopted. They survived
//!   process death but possibly only in the page cache, so
//!   [`WalWriter::adopt`] re-runs the durability barrier (fsync the segments,
//!   then advance `HIGHWATER`) before recovery may act on them.
//!
//! Record-level failures (unknown required kinds, malformed payloads, record
//! CRC or Lsn gaps) inside a frame-CRC-valid batch are corruption: an error,
//! never truncated. The repair is reported in [`WalOpenReport`].
//!
//! A reader performs the same scan without modifying anything and stops at the
//! torn tail. Lsns are allocated from the durable watermark reservation:
//! [`WalWriter::append_batch`] extends it (fsynced, at most
//! [`crate::highwater::LSN_RESERVE_CHUNK`] per update) before use, and
//! [`WalWriter::sync`] is the only durability barrier — a batch is
//! *acknowledged* only after `HIGHWATER` advances past it. A
//! [`Record::Sheet`]'s id and a `TxnBegin`'s txn id must equal their
//! record's Lsn, and [`WalWriter::append_batch`] rejects mismatches.

use std::borrow::Cow;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use sheaf_core::ids::{DirOpId, Lsn, SheetId, TxnId};

use crate::fs::{Fs, PublishMode, ensure_dir_durable, publish_file};
use crate::highwater::{Highwater, HighwaterError, Watermark, WatermarkSlot};
use crate::metrics::StoreIoMetrics;
use crate::record::{EncodedRecord, Record, RecordCodec, RecordError};

/// First Lsn of a store. Lsn 0 is reserved (no record).
pub const FIRST_LSN: Lsn = 1;
/// Default segment rollover size (64 MiB, §6.1).
pub const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
/// Eight-byte segment file magic; the newline makes `head` pleasant.
pub const SEGMENT_MAGIC: [u8; 8] = *b"SHEAFW2\n";
/// Segment layout version.
pub const SEGMENT_VERSION: u16 = 1;
/// Batch frame magic.
pub const BATCH_MAGIC: [u8; 4] = *b"SHFB";
/// Sanity bound for a single batch (stored and uncompressed) while reading.
/// Immutable format limit; writers additionally obey
/// [`WalOptions::max_batch_bytes`].
pub const MAX_BATCH_BYTES: u64 = 1024 * 1024 * 1024;
/// Default write cap: the largest uncompressed batch a writer accepts
/// (`storage.max_batch_bytes`, §6.1). Readers never apply it.
pub const DEFAULT_MAX_BATCH_BYTES: u64 = 256 * 1024 * 1024;

/// Bytes in a segment header.
pub const SEGMENT_HEADER_LEN: usize = 8 + 2 + 8 + 8 + 4;
/// Bytes in a batch frame header (`u32` record count, format 1.0).
pub const BATCH_HEADER_LEN: usize = 4 + 4 + 4 + 1 + 4 + 4;
/// Bytes in a record frame header.
pub const RECORD_HEADER_LEN: usize = 4 + 2 + 2 + 8 + 4;

/// Per-batch compression policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    /// Never compress.
    Never,
    /// Always store the zstd form.
    Always,
    /// Compress when the uncompressed body is at least this many bytes.
    Threshold(usize),
}

/// Group-commit policy (§6.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsyncPolicy {
    /// [`WalWriter::append_batch`] leaves data unsynced; call
    /// [`WalWriter::sync`] to group-commit.
    Batch,
    /// [`WalWriter::append_batch`] fsyncs before returning.
    Always,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalOptions {
    /// Roll to a new segment when the current one would exceed this size.
    /// 64 MiB is a rollover *target*: a batch larger than it goes alone into
    /// a fresh segment (§6.1).
    pub max_segment_bytes: u64,
    pub compression: Compression,
    /// zstd compression level (`1..=22`).
    pub zstd_level: i32,
    pub fsync: FsyncPolicy,
    /// The write cap (`storage.max_batch_bytes`, §6.1): the largest
    /// *uncompressed* batch this writer accepts. It only constrains writers;
    /// lowering it never changes what a reader accepts. Planners refuse a
    /// transaction that would exceed it before writing its intent.
    pub max_batch_bytes: u64,
}

impl Default for WalOptions {
    fn default() -> Self {
        WalOptions {
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            compression: Compression::Threshold(256),
            zstd_level: 3,
            fsync: FsyncPolicy::Batch,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
        }
    }
}

/// Batch body encoding flag as stored on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum BatchEncoding {
    Raw = 0,
    Zstd = 1,
}

impl BatchEncoding {
    fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(BatchEncoding::Raw),
            1 => Some(BatchEncoding::Zstd),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("wal i/o: {0}")]
    Io(#[from] io::Error),
    #[error("segment {segment} header: {reason}")]
    BadSegmentHeader { segment: u64, reason: String },
    #[error("segment {segment} uses unsupported layout version {version}")]
    UnsupportedSegmentVersion { segment: u64, version: u16 },
    #[error("segment name {name:?} is not a 16-digit <seq>.log")]
    BadSegmentName { name: String },
    #[error("segment sequence gap: expected {expected}, found {found}")]
    SegmentSeqGap { expected: u64, found: u64 },
    #[error("segment {segment} at byte {offset}: {reason}")]
    Corrupt {
        segment: u64,
        offset: u64,
        reason: String,
    },
    #[error("batch at segment {segment} byte {offset}: crc mismatch")]
    BatchCrc { segment: u64, offset: u64 },
    #[error(
        "record frame at lsn {lsn}: crc mismatch (stored {stored:#010x}, computed {computed:#010x})"
    )]
    FrameCrc {
        lsn: Lsn,
        stored: u32,
        computed: u32,
    },
    #[error("Lsn continuity violation: expected {expected}, found {found}")]
    LsnGap { expected: Lsn, found: Lsn },
    #[error("Lsn {lsn} is outside the wal range {first}..{next} (exclusive end)")]
    LsnOutOfRange { lsn: Lsn, first: Lsn, next: Lsn },
    #[error("Lsn space exhausted")]
    LsnExhausted,
    #[error("an empty batch cannot be appended")]
    EmptyBatch,
    #[error("sheet id {sheet} does not match its record lsn {record}")]
    SheetIdMismatch { sheet: SheetId, record: Lsn },
    #[error("transaction id {txn} does not match its TxnBegin record lsn {record}")]
    TxnIdMismatch { txn: TxnId, record: Lsn },
    #[error("DirOp id {dirop} does not match its record lsn {record}")]
    DirOpIdMismatch { dirop: DirOpId, record: Lsn },
    #[error("record at lsn {lsn}: {source}")]
    Record {
        lsn: Lsn,
        #[source]
        source: RecordError,
    },
    #[error("zstd: {0}")]
    Zstd(String),
    #[error("cannot encode batch: {0}")]
    BatchEncode(String),
    #[error("wal writer is poisoned after an i/o failure")]
    Poisoned,
    #[error("batch of {raw} raw bytes exceeds the write cap of {cap}")]
    BatchTooLarge { raw: u64, cap: u64 },
    #[error("a batch cannot contain more than u32::MAX records")]
    TooManyRecords,
    #[error("record declares lsn {declared}, but its record lands at lsn {record}")]
    DeclaredLsnMismatch { declared: Lsn, record: Lsn },
    #[error("wal segments exist but the HIGHWATER watermark is missing; the acknowledged boundary cannot be proven")]
    MissingWatermark,
    #[error("ambiguous damage before the acknowledged boundary at segment {segment} byte {offset}: {reason}")]
    AmbiguousDamage {
        segment: u64,
        offset: u64,
        reason: String,
    },
    #[error("the HIGHWATER watermark is damaged: {reason}")]
    WatermarkDamaged { reason: String },
    #[error("highwater: {0}")]
    Highwater(#[from] HighwaterError),
    #[error("failed to publish REPAIR_REQUIRED latch after {cause}: {latch}")]
    LatchFailed {
        #[source]
        cause: Box<WalError>,
        latch: io::Error,
    },
}

/// One decoded record with its frame Lsn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalRecord {
    pub lsn: Lsn,
    pub record: Record,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentInfo {
    pub seq: u64,
    pub first_lsn: Lsn,
    /// Complete record frames in this segment.
    pub records: u64,
    pub last_lsn: Option<Lsn>,
    /// Bytes in the segment that carry valid frames.
    pub valid_bytes: u64,
    /// Bytes currently on disk (larger than `valid_bytes` for a torn tail).
    pub file_bytes: u64,
}

/// An incomplete batch or header found at the end of the last segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TornTail {
    pub segment_seq: u64,
    pub file_bytes: u64,
    pub valid_bytes: u64,
}

impl TornTail {
    pub fn removed_bytes(&self) -> u64 {
        self.file_bytes - self.valid_bytes
    }
}

/// What [`WalWriter::open`] removed during torn-tail recovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Truncation {
    pub segment_seq: u64,
    pub from_bytes: u64,
    pub to_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalInfo {
    pub segments: Vec<SegmentInfo>,
    /// Complete record frames across all segments (including unknown
    /// skippable kinds, which are framed but not decoded).
    pub records: u64,
    /// Lsn the next appended record will receive.
    pub next_lsn: Lsn,
    /// Torn tail observed at the end of the last segment, if any.
    pub tail: Option<TornTail>,
    /// The current watermark slot at open (`None` = absent or damaged).
    pub watermark: Option<WatermarkSlot>,
    /// True when a watermark slot is damaged; the store must fail closed
    /// (§6.1), even with a clean EOF.
    pub watermark_damaged: bool,
    /// Valid frames past the watermark, in Lsn order: adoption candidates
    /// (§6.1 "Unacknowledged valid frames").
    pub unacknowledged: Vec<UnackedSpan>,
}

/// A run of valid but unacknowledged frames past the watermark.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnackedSpan {
    pub segment_seq: u64,
    pub first_lsn: Lsn,
    pub last_lsn: Lsn,
    pub records: u64,
    /// Byte offset in `segment_seq` where this run ends.
    pub end_offset: u64,
}

/// One unacknowledged batch with its decoded records, for adoption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnackedBatch {
    pub segment_seq: u64,
    pub first_lsn: Lsn,
    pub last_lsn: Lsn,
    /// Byte offset in `segment_seq` where the batch ends.
    pub end_offset: u64,
    pub records: Vec<Record>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalOpenReport {
    pub info: WalInfo,
    /// Repair performed by this open, if the WAL had a torn tail.
    pub truncation: Option<Truncation>,
    /// Valid frames past the watermark, with decoded records. The caller
    /// validates their referenced blobs and then calls [`WalWriter::adopt`]
    /// (or [`WalWriter::discard_unacknowledged`]); recovery may not act on
    /// them before that (§6.1).
    pub unacknowledged: Vec<UnackedBatch>,
}

/// Result of an append.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendedBatch {
    pub first_lsn: Lsn,
    pub last_lsn: Lsn,
    pub segment_seq: u64,
    pub record_count: u64,
    /// Bytes of the batch frame (header + stored body).
    pub batch_bytes: u64,
}

/// Records read from the WAL, plus the first structural/decode error, if any.
#[derive(Debug)]
pub struct ReadOutcome {
    pub records: Vec<WalRecord>,
    pub error: Option<WalError>,
}

impl ReadOutcome {
    pub fn into_result(self) -> Result<Vec<WalRecord>, WalError> {
        match self.error {
            Some(err) => Err(err),
            None => Ok(self.records),
        }
    }
}

/// Single-writer WAL handle.
///
/// `append_batch` writes to the filesystem and extends the durable Lsn
/// reservation, but leaves the batch unsynced under [`FsyncPolicy::Batch`];
/// the caller is responsible for [`WalWriter::sync`], the only durability
/// barrier. A batch is *acknowledged* only once `sync` has advanced the
/// [`crate::highwater`] watermark past it. Dropping the writer does not sync.
#[derive(Debug)]
pub struct WalWriter {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    /// The validated scan floor: the generation header's `suffix_start_lsn`
    /// for a generation WAL, [`FIRST_LSN`] for a raw standalone WAL.
    first_lsn: Lsn,
    opts: WalOptions,
    codec: RecordCodec,
    next_lsn: Lsn,
    highwater: Highwater,
    segment_seq: u64,
    segment_len: u64,
    segment_records: u64,
    segment_exists: bool,
    dirty: bool,
    /// The most recent appended batch awaiting acknowledgement:
    /// `(segment_seq, end_offset, last_lsn)`.
    pending: Option<(u64, u64, Lsn)>,
    /// Valid frames past the watermark found at open (adoption candidates).
    unacked: Vec<UnackedBatch>,
    /// Records appended but not yet published: they join the published
    /// delta only when [`WalWriter::sync`] acknowledges their batch.
    staged: Vec<WalRecord>,
    /// Published records awaiting the caller's drain
    /// ([`WalWriter::take_published_records`]). Bounded to the records
    /// appended since the last drain — never a second full-history cache.
    published: Vec<WalRecord>,
    poisoned: bool,
    metrics: Arc<StoreIoMetrics>,
}

impl WalWriter {
    /// Opens (or creates) the WAL under `dir`, repairing a torn tail.
    ///
    /// The `.sheaf/` skeleton is expected to exist durably ([`crate::format::init_store`]);
    /// this creates `dir` itself if missing and fsyncs its parent on the first
    /// [`WalWriter::sync`].
    ///
    /// Fails closed (§6.1) when the watermark is damaged or when segments
    /// exist without a watermark: the `wal/REPAIR_REQUIRED` latch is written
    /// and fsynced before the active log is touched, and the store must then
    /// open read-only. Valid frames past the watermark are returned as
    /// [`WalOpenReport::unacknowledged`] for the caller to adopt.
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        opts: WalOptions,
    ) -> Result<(WalWriter, WalOpenReport), WalError> {
        Self::open_at(fs, dir, opts, FIRST_LSN)
    }

    /// Opens the writer for `dir`, flooring the next Lsn at `first_lsn`.
    ///
    /// A fresh generation's WAL starts empty but its first record must land at
    /// the generation header's `suffix_start_lsn` (which may sit far above
    /// [`FIRST_LSN`] after a repair), so the writer's next Lsn is floored at
    /// `first_lsn` rather than defaulting to 1. The open scan is floored at
    /// the same Lsn: the first segment's header must declare exactly
    /// `first_lsn` — the only gap a reader accepts — and the start is never
    /// inferred from the first frame itself.
    pub fn open_at(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        opts: WalOptions,
        first_lsn: Lsn,
    ) -> Result<(WalWriter, WalOpenReport), WalError> {
        let dir = dir.into();
        let existed = fs.metadata(&dir).map(|meta| meta.is_dir).unwrap_or(false);
        if !existed {
            ensure_dir_durable(&*fs, &dir)?;
        }

        // The watermark bounds every classification below. A damaged slot is
        // ambiguous even with a clean EOF; segments without a watermark cannot
        // prove the acknowledged boundary. Both fail closed.
        let has_segments = dir_has_segments(&fs, &dir)?;
        let highwater = match Highwater::open(fs.clone(), &dir)? {
            Watermark::Open(hw) => hw,
            Watermark::Absent if !has_segments => {
                Highwater::initialize(fs.clone(), &dir, first_lsn)?
            }
            Watermark::Absent => return Err(latch_and_err(&fs, &dir, WalError::MissingWatermark)),
            Watermark::Damaged { reason, .. } => {
                return Err(latch_and_err(
                    &fs,
                    &dir,
                    WalError::WatermarkDamaged {
                        reason: reason.to_owned(),
                    },
                ))
            }
        };
        let watermark = highwater.slot();

        let scan = scan(&fs, &dir, true, Some(watermark), false, first_lsn)?;
        if let Some(err) = scan.error {
            // Ambiguous damage: latch before the active log is touched. The
            // scan is read-only, so nothing has been truncated yet.
            if matches!(err, WalError::AmbiguousDamage { .. }) {
                return Err(latch_and_err(&fs, &dir, err));
            }
            return Err(err);
        }

        let info = scan.info();
        let (segment_seq, segment_len, segment_records, segment_exists) = match scan.current {
            Some(current) => (current.seq, current.len, current.records, true),
            None => (scan.next_seq, 0, 0, false),
        };
        let unacknowledged = scan.unacknowledged.clone();
        let writer = WalWriter {
            fs,
            dir,
            first_lsn,
            opts,
            codec: scan.codec,
            next_lsn: info.next_lsn.max(first_lsn),
            highwater,
            segment_seq,
            segment_len,
            segment_records,
            segment_exists,
            dirty: false,
            pending: None,
            unacked: unacknowledged.clone(),
            staged: Vec::new(),
            published: Vec::new(),
            poisoned: false,
            metrics: Arc::new(StoreIoMetrics::default()),
        };
        Ok((
            writer,
            WalOpenReport {
                info,
                truncation: scan.truncation,
                unacknowledged,
            },
        ))
    }

    /// Attaches shared store I/O metrics to this writer and its watermark.
    pub fn set_metrics(&mut self, metrics: Arc<StoreIoMetrics>) {
        self.highwater.set_metrics(Arc::clone(&metrics));
        self.metrics = metrics;
    }

    /// The Lsn the next record will receive. Build records with consecutive
    /// Lsns starting at this value, then call [`WalWriter::append_batch`].
    pub fn next_lsn(&self) -> Lsn {
        self.next_lsn
    }

    /// The segment new appends currently go to.
    pub fn current_segment(&self) -> u64 {
        self.segment_seq
    }

    /// The current watermark slot.
    pub fn watermark(&self) -> WatermarkSlot {
        self.highwater.slot()
    }

    /// The write cap (`storage.max_batch_bytes`) this writer enforces.
    pub fn max_batch_bytes(&self) -> u64 {
        self.opts.max_batch_bytes
    }

    /// True when the writer has appended batches awaiting a `sync()` barrier.
    pub fn has_pending_sync(&self) -> bool {
        self.dirty || self.pending.is_some()
    }

    /// True when a prior I/O failure poisoned this writer.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    pub(crate) fn poison(&mut self) {
        self.poisoned = true;
    }

    /// The valid-but-unacknowledged frames found at open, for adoption.
    pub fn unacknowledged(&self) -> &[UnackedBatch] {
        &self.unacked
    }

    /// Drains the published-record delta: every record appended through this
    /// writer **and successfully published** (its batch acknowledged by
    /// [`WalWriter::sync`]) since the previous drain, in Lsn order.
    ///
    /// The delta is *moved*, never cloned: draining empties it, so the next
    /// call returns only records appended and published afterwards. It stays
    /// bounded to the newly appended records until the caller drains — there
    /// is no second full-history cache, and the WAL is never re-read.
    ///
    /// Every successful append+publish path feeds the delta: normal
    /// transactions, `Drift` observations published during materialization,
    /// recovery roll-forward commits, chapters, and any other batch. Records
    /// whose batch never published (I/O failure, poisoned writer) never
    /// enter it.
    ///
    /// # Adoption fence
    ///
    /// Records that merely *existed* at open — the valid-but-unacknowledged
    /// frames surfaced in [`WalOpenReport::unacknowledged`] and then adopted
    /// ([`WalWriter::adopt`]) or discarded — are never tracked: a caller that
    /// replays the WAL at open already holds them in its cache, and tracking
    /// them would duplicate rows. The delta therefore starts empty for every
    /// writer instance. A store facade's initial drain point is immediately
    /// after startup recovery (before installing the replay cache); after
    /// that, drain after every execute/publish — including on error — so
    /// durable observations are represented even when a transaction failed
    /// after its intent was published.
    pub fn take_published_records(&mut self) -> Vec<WalRecord> {
        std::mem::take(&mut self.published)
    }

    /// Adoption (§6.1): re-runs the durability barrier over the unacknowledged
    /// valid frames — fsync their segments, then advance `HIGHWATER` past the
    /// last one. The caller must have validated their records and referenced
    /// blobs first; recovery may not act on them before this returns.
    pub fn adopt(&mut self) -> Result<(), WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        if self.unacked.is_empty() {
            return Ok(());
        }
        let mut seen: Vec<u64> = Vec::new();
        for batch in &self.unacked {
            if !seen.contains(&batch.segment_seq) {
                let path = segment_path(&self.dir, batch.segment_seq);
                if let Err(err) = self.fs.sync_file(&path) {
                    self.poisoned = true;
                    return Err(err.into());
                }
                seen.push(batch.segment_seq);
            }
        }
        let last = self.unacked.last().expect("non-empty");
        self.highwater
            .acknowledge(last.segment_seq, last.end_offset, last.last_lsn)?;
        self.unacked.clear();
        Ok(())
    }

    /// Discards the unacknowledged frames (§6.1: discarding is safe because
    /// nothing depended on them before acknowledgement). Truncates the segment
    /// at the acknowledged boundary and removes later segments, then reloads
    /// the codec state. Used when adoption cannot validate a frame.
    pub fn discard_unacknowledged(&mut self) -> Result<(), WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        if self.unacked.is_empty() {
            return Ok(());
        }
        let wm = self.highwater.slot();
        // Truncate the acknowledged segment back to the boundary.
        let acked_path = segment_path(&self.dir, wm.acked_seq);
        if wm.acked_offset > 0 {
            self.fs.truncate(&acked_path, wm.acked_offset)?;
            self.fs.sync_file(&acked_path)?;
        } else {
            let _ = self.fs.remove_file_durable(&acked_path);
        }
        // Remove every later segment.
        for seq in (wm.acked_seq + 1)..=self.max_segment_seq()? {
            let path = segment_path(&self.dir, seq);
            if self.fs.exists(&path) {
                self.fs.remove_file_durable(&path)?;
            }
        }
        self.unacked.clear();
        self.reload()?;
        Ok(())
    }

    /// Re-scans the (now-truncated) WAL to rebuild the codec and Lsn state.
    fn reload(&mut self) -> Result<(), WalError> {
        let wm = self.highwater.slot();
        let scan = scan(&self.fs, &self.dir, true, Some(wm), false, self.first_lsn)?;
        if let Some(err) = scan.error {
            return Err(err);
        }
        self.next_lsn = scan.info().next_lsn.max(wm.acked_last_lsn + 1);
        self.codec = scan.codec;
        match scan.current {
            Some(current) => {
                self.segment_seq = current.seq;
                self.segment_len = current.len;
                self.segment_records = current.records;
                self.segment_exists = true;
            }
            None => {
                self.segment_seq = scan.next_seq;
                self.segment_len = 0;
                self.segment_records = 0;
                self.segment_exists = false;
            }
        }
        self.dirty = false;
        self.pending = None;
        // The reload re-scans the (truncated) log: the published delta is a
        // writer-instance construct and resets with it. Records that merely
        // existed before (adopted or discarded) are never tracked.
        self.staged.clear();
        self.published.clear();
        Ok(())
    }

    fn max_segment_seq(&self) -> Result<u64, WalError> {
        let mut max = 0u64;
        for path in self.fs.read_dir(&self.dir)? {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some(stem) = name.strip_suffix(".log") else {
                continue;
            };
            if let Ok(seq) = stem.parse::<u64>() {
                max = max.max(seq);
            }
        }
        Ok(max)
    }

    /// Appends one batch, assigning `next_lsn()..` to its records.
    ///
    /// Verifies that every id-carrying record declares the Lsn it will get,
    /// refuses a batch over the write cap before writing anything, and extends
    /// the durable Lsn reservation (fsynced) before the bytes are used. On an
    /// I/O failure the writer is poisoned; reopen to recover.
    pub fn append_batch(&mut self, records: &[Record]) -> Result<AppendedBatch, WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        if records.is_empty() {
            return Err(WalError::EmptyBatch);
        }
        let count = u64::try_from(records.len()).map_err(|_| WalError::LsnExhausted)?;
        if count > u64::from(u32::MAX) {
            return Err(WalError::TooManyRecords);
        }
        let start = self.next_lsn;
        let end = start.checked_add(count).ok_or(WalError::LsnExhausted)?;

        for (index, record) in records.iter().enumerate() {
            let lsn = start + index as u64;
            if let Some(declared) = record.declared_lsn() {
                if declared != lsn {
                    return Err(match record {
                        Record::Sheet(_) => WalError::SheetIdMismatch {
                            sheet: declared,
                            record: lsn,
                        },
                        Record::TxnBegin(_) => WalError::TxnIdMismatch {
                            txn: declared,
                            record: lsn,
                        },
                        Record::DirOp(_) => WalError::DirOpIdMismatch {
                            dirop: declared,
                            record: lsn,
                        },
                        // A future id-carrying record kind (Branch/OpGroup)
                        // must never panic the writer: report the mismatch
                        // explicitly.
                        _ => WalError::DeclaredLsnMismatch {
                            declared,
                            record: lsn,
                        },
                    });
                }
            }
        }

        let saved_codec = self.codec.clone();
        let (mut batch, raw_len) = match encode_records(
            &mut self.codec,
            records,
            start,
            self.opts.compression,
            self.opts.zstd_level,
        ) {
            Ok(batch) => batch,
            Err(err) => {
                self.codec = saved_codec;
                return Err(err);
            }
        };

        // The write cap constrains writers only; refuse before writing (§6.1).
        if raw_len > self.opts.max_batch_bytes {
            self.codec = saved_codec;
            return Err(WalError::BatchTooLarge {
                raw: raw_len,
                cap: self.opts.max_batch_bytes,
            });
        }

        // Allocate the Lsns from the durable reservation before use (§6.1).
        if let Err(err) = self.highwater.reserve(end) {
            self.codec = saved_codec;
            self.poisoned = true;
            return Err(err.into());
        }

        if self.segment_exists
            && self.segment_records > 0
            && self.segment_len + batch.len() as u64 > self.opts.max_segment_bytes
        {
            // A new segment resets the Sheet delta bases: every segment must be
            // decodable without its predecessors (§3.8.3 segment GC). A batch
            // larger than the rollover target goes alone into this fresh
            // segment (§6.1 oversized batches).
            let mut fresh_codec = RecordCodec::new();
            batch = match encode_records(
                &mut fresh_codec,
                records,
                start,
                self.opts.compression,
                self.opts.zstd_level,
            ) {
                Ok((batch, _)) => batch,
                Err(err) => {
                    self.codec = saved_codec;
                    return Err(err);
                }
            };
            // The old segment must be durable before it stops being the tail:
            // a later group commit only fsyncs the new segment.
            if self.dirty {
                let old_path = segment_path(&self.dir, self.segment_seq);
                if let Err(err) = self.fs.sync_file(&old_path) {
                    self.poisoned = true;
                    return Err(err.into());
                }
                self.metrics.record_wal_segment_sync();
                self.dirty = false;
            }
            self.segment_seq += 1;
            self.segment_len = 0;
            self.segment_records = 0;
            self.segment_exists = false;
            self.codec = fresh_codec;
        }

        let path = segment_path(&self.dir, self.segment_seq);
        if !self.segment_exists {
            let header = encode_segment_header(self.segment_seq, start);
            let tmp = self
                .dir
                .join(format!(".{:016}.log.tmp", self.segment_seq));
            if let Err(err) = self
                .fs
                .write(&tmp, &header)
                .and_then(|()| self.fs.sync_file(&tmp))
                .and_then(|()| publish_file(&*self.fs, &tmp, &path, PublishMode::NoReplace))
            {
                let _ = self.fs.remove_file(&tmp);
                self.poisoned = true;
                return Err(err.into());
            }
            self.segment_exists = true;
            self.segment_len = header.len() as u64;
        }
        if let Err(err) = self.fs.append(&path, &batch) {
            self.poisoned = true;
            return Err(err.into());
        }
        self.metrics.record_wal_append(raw_len, batch.len() as u64);

        self.next_lsn = end;
        self.segment_len += batch.len() as u64;
        self.segment_records += count;
        self.dirty = true;
        self.pending = Some((self.segment_seq, self.segment_len, end - 1));

        // Track the newly written rows: they join the published delta only
        // when `sync` acknowledges their batch — never before.
        self.staged.extend(records.iter().enumerate().map(|(index, record)| WalRecord {
            lsn: start + index as u64,
            record: record.clone(),
        }));

        if self.opts.fsync == FsyncPolicy::Always {
            self.sync()?;
        }

        Ok(AppendedBatch {
            first_lsn: start,
            last_lsn: end - 1,
            segment_seq: self.segment_seq,
            record_count: count,
            batch_bytes: batch.len() as u64,
        })
    }

    /// The durability barrier (§6.1 `publish_batch`): fsync the current
    /// segment (and its directory when a new segment or the WAL directory was
    /// created), then durably advance `HIGHWATER` past the latest appended
    /// batch. No-op when nothing is dirty. A batch is acknowledged only after
    /// this returns; no dependent action may happen before it.
    pub fn sync(&mut self) -> Result<(), WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        let path = segment_path(&self.dir, self.segment_seq);
        if self.segment_exists && self.dirty {
            match self.fs.sync_file(&path) {
                Ok(()) => {
                    self.metrics.record_wal_segment_sync();
                    self.dirty = false;
                }
                Err(err) => {
                    self.poisoned = true;
                    return Err(err.into());
                }
            }
        }
        // Step 4: durably advance the watermark past the batch.
        if let Some((seq, offset, last_lsn)) = self.pending.take() {
            match self.highwater.acknowledge(seq, offset, last_lsn) {
                Ok(()) => {
                    // The batch is acknowledged: its records become part of
                    // the published delta, moved (never cloned again) until
                    // the caller drains it.
                    self.published.append(&mut self.staged);
                }
                Err(err) => {
                    // Publication is uncertain: the watermark may or may not
                    // have advanced, so no further append may depend on it.
                    // Refuse until the writer is reopened (§6.1 fail-closed).
                    self.poisoned = true;
                    return Err(err.into());
                }
            }
        }
        Ok(())
    }
}

/// True when the WAL directory holds at least one `<seq>.log` segment.
fn dir_has_segments(fs: &Arc<dyn Fs>, dir: &Path) -> Result<bool, WalError> {
    for path in fs.read_dir(dir)? {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name.ends_with(".log") {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Writes the `REPAIR_REQUIRED` latch durably before the active log is touched (§6.1).
fn latch_and_err(fs: &Arc<dyn Fs>, dir: &Path, err: WalError) -> WalError {
    let latch = dir.join(crate::wal::REPAIR_REQUIRED);
    let tmp = dir.join(format!(".{}.tmp", crate::wal::REPAIR_REQUIRED));
    let reason = err.to_string();
    let res = fs
        .write(&tmp, reason.as_bytes())
        .and_then(|()| fs.sync_file(&tmp))
        .and_then(|()| publish_file(&**fs, &tmp, &latch, PublishMode::ReplaceOwned));
    match res {
        Ok(()) => err,
        Err(latch_err) => {
            let _ = fs.remove_file(&tmp);
            WalError::LatchFailed {
                cause: Box::new(err),
                latch: latch_err,
            }
        }
    }
}

/// Name of the fail-closed repair latch inside a generation's `wal/` (§6.1).
pub const REPAIR_REQUIRED: &str = "REPAIR_REQUIRED";

/// Name of the quarantine directory for cut bytes (§6.1).
pub const QUARANTINE_DIR: &str = "quarantine";

/// Read-only WAL handle. Opening scans segments and validates all frames and
/// payloads but never modifies or truncates.
#[derive(Debug)]
pub struct WalReader {
    fs: Arc<dyn Fs>,
    segments: Vec<(u64, PathBuf)>,
    info: WalInfo,
    scan_error: Option<WalError>,
    watermark: Option<WatermarkSlot>,
    /// The validated scan floor the reader was opened with.
    first_lsn: Lsn,
}

impl WalReader {
    /// Opens the reader for a raw standalone WAL: the stream starts at
    /// [`FIRST_LSN`] — there is no generation floor.
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        opts: WalOptions,
    ) -> Result<(WalReader, WalInfo), WalError> {
        Self::open_at(fs, dir, opts, FIRST_LSN)
    }

    /// Opens the reader for a generation's WAL, flooring the scan at the
    /// generation header's validated `suffix_start_lsn`: the first suffix
    /// record must carry exactly that Lsn — the only gap a reader accepts.
    /// The start is never inferred from the first frame itself.
    pub fn open_at(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        _opts: WalOptions,
        first_lsn: Lsn,
    ) -> Result<(WalReader, WalInfo), WalError> {
        let dir = dir.into();
        // The reader never modifies: a damaged or absent watermark is reported,
        // never latched. Without a valid watermark every frame is treated as
        // unacknowledged, which is the safe read-only classification.
        let (watermark, watermark_damaged) = match Highwater::open(fs.clone(), &dir)? {
            Watermark::Open(hw) => (Some(hw.slot()), false),
            Watermark::Absent => (None, false),
            Watermark::Damaged { .. } => (None, true),
        };
        let scan = scan(&fs, &dir, false, watermark, watermark_damaged, first_lsn)?;
        let info = scan.info();
        let scan_error = scan.error;
        Ok((
            WalReader {
                fs,
                segments: scan.catalog,
                info: info.clone(),
                scan_error,
                watermark,
                first_lsn,
            },
            info,
        ))
    }

    pub fn info(&self) -> &WalInfo {
        &self.info
    }

    /// A structural/corruption error encountered while scanning at open.
    /// Records before it can still be read with [`WalReader::read_from`].
    pub fn scan_error(&self) -> Option<&WalError> {
        self.scan_error.as_ref()
    }

    /// Reads every record from the reader's floor: the generation's
    /// `suffix_start_lsn` when opened through [`WalReader::open_at`],
    /// otherwise [`FIRST_LSN`].
    pub fn read_all(&self) -> ReadOutcome {
        self.read_from(self.first_lsn)
    }

    /// Reads every valid record up to the durably acknowledged `HIGHWATER`
    /// watermark (filtering out any valid-but-unacknowledged group-commit
    /// frames still in flight past `acked_last_lsn`). Ordinary read-only
    /// readers (`ReadOnlyStore`) use this so in-flight group commits never
    /// become visible before acknowledgement; crash/forensic callers use
    /// [`WalReader::read_all`].
    pub fn read_acknowledged(&self) -> ReadOutcome {
        let Some(slot) = self.watermark else {
            return ReadOutcome {
                records: Vec::new(),
                error: if self.info.watermark_damaged {
                    Some(WalError::WatermarkDamaged {
                        reason: "cannot establish the acknowledged boundary".to_owned(),
                    })
                } else if !self.segments.is_empty() {
                    Some(WalError::MissingWatermark)
                } else {
                    None
                },
            };
        };
        let mut outcome = self.read_all();
        outcome.records.truncate(outcome.records.partition_point(|r| r.lsn <= slot.acked_last_lsn));
        outcome
    }

    /// Reads records starting at `from` through the end of the readable WAL.
    ///
    /// Segments are self-decoding: Sheet delta bases reset at every segment
    /// boundary, so only the segment containing `from` (and later segments)
    /// is read. An out-of-range `from` yields an error and no records. The
    /// outcome carries records decoded before the first error.
    pub fn read_from(&self, from: Lsn) -> ReadOutcome {
        let first = self
            .info
            .segments
            .first()
            .map(|segment| segment.first_lsn)
            .unwrap_or(FIRST_LSN);
        if from < first || from > self.info.next_lsn {
            return ReadOutcome {
                records: Vec::new(),
                error: Some(WalError::LsnOutOfRange {
                    lsn: from,
                    first,
                    next: self.info.next_lsn,
                }),
            };
        }
        if from == self.info.next_lsn && self.scan_error.is_none() {
            return ReadOutcome {
                records: Vec::new(),
                error: None,
            };
        }

        // Pick the segment containing `from`; earlier segments are not read.
        let mut start_index = 0usize;
        let mut expected_first = first;
        for (index, (seq, _)) in self.segments.iter().enumerate() {
            if let Some(segment) = self
                .info
                .segments
                .iter()
                .find(|segment| segment.seq == *seq)
            {
                if segment.first_lsn <= from {
                    start_index = index;
                    expected_first = segment.first_lsn;
                }
            }
        }

        let mut records = Vec::new();
        let mut error = None;
        let last_seq = self.segments.last().map(|(seq, _)| *seq).unwrap_or(0);

        for (_, (seq, path)) in self.segments.iter().enumerate().skip(start_index) {
            let seq = *seq;
            let bytes = match self.fs.read(path) {
                Ok(bytes) => bytes,
                Err(err) => {
                    error = Some(err.into());
                    break;
                }
            };
            let is_last = seq == last_seq;
            let mut codec = RecordCodec::new();
            let result = parse_segment(
                &bytes,
                seq,
                expected_first,
                is_last,
                self.watermark.as_ref(),
                &mut codec,
                &mut |lsn, record| {
                    if lsn >= from {
                        records.push(WalRecord { lsn, record });
                    }
                },
            );
            match result {
                Ok(parsed) => {
                    let complete = self
                        .info
                        .segments
                        .iter()
                        .find(|segment| segment.seq == seq)
                        .is_none_or(|segment| segment.records == parsed.records);
                    match expected_first.checked_add(parsed.records) {
                        Some(next) => expected_first = next,
                        None => {
                            error = Some(WalError::LsnExhausted);
                            break;
                        }
                    }
                    if !complete {
                        break;
                    }
                }
                Err(err) => {
                    error = Some(err);
                    break;
                }
            }
        }
        ReadOutcome { records, error }
    }
}

/// One batch's framing and stored/decoded bodies, for tooling and golden tests.
#[derive(Debug)]
pub struct RawBatch<'a> {
    pub offset: usize,
    pub encoding: BatchEncoding,
    /// The body bytes as stored (raw or zstd).
    pub stored: &'a [u8],
    /// The decoded body: concatenated record frames.
    pub raw: Cow<'a, [u8]>,
}

#[derive(Debug)]
pub struct RawSegment<'a> {
    pub seq: u64,
    pub first_lsn: Lsn,
    pub batches: Vec<RawBatch<'a>>,
}

/// Splits a complete segment into batches, decoding compressed bodies.
///
/// Unlike reader recovery this rejects any incomplete tail: it is meant for
/// byte-level golden comparisons.
pub fn split_segment(bytes: &[u8], expected_seq: u64) -> Result<RawSegment<'_>, WalError> {
    if bytes.len() < SEGMENT_HEADER_LEN {
        return Err(WalError::BadSegmentHeader {
            segment: expected_seq,
            reason: "truncated header".to_owned(),
        });
    }
    let header = parse_segment_header(bytes, expected_seq)?;
    let mut batches = Vec::new();
    let mut offset = SEGMENT_HEADER_LEN;
    while offset < bytes.len() {
        if bytes.len() - offset < BATCH_HEADER_LEN {
            return Err(WalError::Corrupt {
                segment: expected_seq,
                offset: offset as u64,
                reason: "truncated batch header".to_owned(),
            });
        }
        let batch = batch_header_at(bytes, expected_seq, offset)?;
        let body_start = offset + BATCH_HEADER_LEN;
        let body_end =
            body_start
                .checked_add(batch.stored_len as usize)
                .ok_or(WalError::Corrupt {
                    segment: expected_seq,
                    offset: offset as u64,
                    reason: "batch length overflow".to_owned(),
                })?;
        if body_end > bytes.len() {
            return Err(WalError::Corrupt {
                segment: expected_seq,
                offset: offset as u64,
                reason: "truncated batch body".to_owned(),
            });
        }
        let stored = &bytes[body_start..body_end];
        let raw = decode_batch_body(&batch, stored, expected_seq, offset)?;
        batches.push(RawBatch {
            offset,
            encoding: batch.encoding,
            stored,
            raw,
        });
        offset = body_end;
    }
    Ok(RawSegment {
        seq: header.seq,
        first_lsn: header.first_lsn,
        batches,
    })
}

/// Decodes one complete segment in isolation.
///
/// A fresh [`RecordCodec`] is used because segments are self-decoding: the
/// first Sheet of each file in a segment encodes against an empty base. This
/// needs no earlier segment, which is what makes WAL segment GC possible.
/// Incomplete tails are rejected; opening a writer repairs them.
pub fn decode_segment(bytes: &[u8], expected_seq: u64) -> Result<Vec<WalRecord>, WalError> {
    if bytes.len() < SEGMENT_HEADER_LEN {
        return Err(WalError::BadSegmentHeader {
            segment: expected_seq,
            reason: "truncated header".to_owned(),
        });
    }
    let header = parse_segment_header(bytes, expected_seq)?;
    let mut codec = RecordCodec::new();
    let mut records = Vec::new();
    parse_segment(
        bytes,
        expected_seq,
        header.first_lsn,
        false,
        None,
        &mut codec,
        &mut |lsn, record| records.push(WalRecord { lsn, record }),
    )?;
    Ok(records)
}

struct SegmentHeader {
    seq: u64,
    first_lsn: Lsn,
}

fn encode_segment_header(seq: u64, first_lsn: Lsn) -> Vec<u8> {
    let mut out = Vec::with_capacity(SEGMENT_HEADER_LEN);
    out.extend_from_slice(&SEGMENT_MAGIC);
    out.extend_from_slice(&SEGMENT_VERSION.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&first_lsn.to_le_bytes());
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

fn parse_segment_header(bytes: &[u8], expected_seq: u64) -> Result<SegmentHeader, WalError> {
    let bad = |reason: &str| WalError::BadSegmentHeader {
        segment: expected_seq,
        reason: reason.to_owned(),
    };
    if bytes.len() < SEGMENT_HEADER_LEN {
        return Err(bad("truncated header"));
    }
    if bytes[..8] != SEGMENT_MAGIC {
        return Err(bad("bad magic"));
    }
    let version = u16::from_le_bytes([bytes[8], bytes[9]]);
    if version != SEGMENT_VERSION {
        return Err(WalError::UnsupportedSegmentVersion {
            segment: expected_seq,
            version,
        });
    }
    let seq = u64::from_le_bytes(bytes[10..18].try_into().expect("8 bytes"));
    if seq != expected_seq {
        return Err(bad("sequence does not match file name"));
    }
    let first_lsn = u64::from_le_bytes(bytes[18..26].try_into().expect("8 bytes"));
    if first_lsn < FIRST_LSN {
        return Err(bad("invalid first lsn"));
    }
    let stored = u32::from_le_bytes(bytes[26..30].try_into().expect("4 bytes"));
    let computed = crc32c::crc32c(&bytes[..26]);
    if stored != computed {
        return Err(bad("header crc mismatch"));
    }
    Ok(SegmentHeader { seq, first_lsn })
}

#[derive(Clone, Copy, Debug)]
struct BatchHeader {
    stored_len: u32,
    raw_len: u32,
    encoding: BatchEncoding,
    record_count: u32,
    crc: u32,
}

fn batch_header_at(bytes: &[u8], seq: u64, offset: usize) -> Result<BatchHeader, WalError> {
    let corrupt = |reason: &str| WalError::Corrupt {
        segment: seq,
        offset: offset as u64,
        reason: reason.to_owned(),
    };
    if bytes.len() < offset + BATCH_HEADER_LEN {
        return Err(corrupt("truncated batch header"));
    }
    let header = &bytes[offset..offset + BATCH_HEADER_LEN];
    if header[..4] != BATCH_MAGIC {
        return Err(corrupt("bad batch magic"));
    }
    let stored_len = u32::from_le_bytes(header[4..8].try_into().expect("4 bytes"));
    let raw_len = u32::from_le_bytes(header[8..12].try_into().expect("4 bytes"));
    let encoding = BatchEncoding::from_u8(header[12]).ok_or_else(|| corrupt("unknown encoding"))?;
    // The u32 record count is format 1.0; the u16 layout never shipped.
    let record_count = u32::from_le_bytes(header[13..17].try_into().expect("4 bytes"));
    let crc = u32::from_le_bytes(header[17..21].try_into().expect("4 bytes"));
    if record_count == 0 || raw_len == 0 {
        return Err(corrupt("empty batch"));
    }
    if u64::from(stored_len) > MAX_BATCH_BYTES || u64::from(raw_len) > MAX_BATCH_BYTES {
        return Err(corrupt("batch exceeds the size limit"));
    }
    Ok(BatchHeader {
        stored_len,
        raw_len,
        encoding,
        record_count,
        crc,
    })
}

fn decode_batch_body<'a>(
    header: &BatchHeader,
    stored: &'a [u8],
    seq: u64,
    offset: usize,
) -> Result<Cow<'a, [u8]>, WalError> {
    let corrupt = |reason: String| WalError::Corrupt {
        segment: seq,
        offset: offset as u64,
        reason,
    };
    let raw = match header.encoding {
        BatchEncoding::Raw => Cow::Borrowed(stored),
        BatchEncoding::Zstd => Cow::Owned(
            zstd::bulk::decompress(stored, header.raw_len as usize)
                .map_err(|err| corrupt(format!("zstd decode: {err}")))?,
        ),
    };
    if raw.len() != header.raw_len as usize {
        return Err(corrupt(format!(
            "decoded {} bytes, header says {}",
            raw.len(),
            header.raw_len
        )));
    }
    if crc32c::crc32c(&raw) != header.crc {
        return Err(WalError::BatchCrc {
            segment: seq,
            offset: offset as u64,
        });
    }
    Ok(raw)
}

#[derive(Clone, Debug, Default)]
struct ParsedSegment {
    first_lsn: Lsn,
    records: u64,
    last_lsn: Option<Lsn>,
    valid_len: usize,
    header_ok: bool,
    batches: Vec<ParsedBatch>,
}

/// One complete, CRC-valid batch frame within a parsed segment.
#[derive(Clone, Debug)]
struct ParsedBatch {
    first_lsn: Lsn,
    last_lsn: Lsn,
    end_offset: usize,
    /// True when the watermark acknowledges this batch.
    acked: bool,
    records: Vec<Record>,
}

/// Parses one segment, stopping at a torn tail when `is_last`.
///
/// `codec` is the per-segment Sheet delta state. Batch decoding is
/// transactional: a batch that fails validation leaves `codec` untouched.
/// Decoded records are delivered only after their whole batch validated.
///
/// The watermark `wm` classifies the tail (§6.1): framing damage *before*
/// `acked` is ambiguous (fail closed), framing damage *past* `acked` in the
/// last segment is clearly torn (truncated), and record-level failures inside
/// a CRC-valid batch are always errors, never truncated.
fn parse_segment(
    bytes: &[u8],
    expected_seq: u64,
    expected_first_lsn: Lsn,
    is_last: bool,
    wm: Option<&WatermarkSlot>,
    codec: &mut RecordCodec,
    on_record: &mut impl FnMut(Lsn, Record),
) -> Result<ParsedSegment, WalError> {
    // A frame at `offset` is acknowledged iff the watermark proves it.
    // `acked_offset` is a batch boundary, so batches never straddle it.
    let frame_acked = |offset: usize| -> bool {
        match wm {
            None => false,
            Some(wm) => {
                expected_seq < wm.acked_seq
                    || (expected_seq == wm.acked_seq && (offset as u64) < wm.acked_offset)
            }
        }
    };
    let ambiguous = |offset: usize, reason: String| WalError::AmbiguousDamage {
        segment: expected_seq,
        offset: offset as u64,
        reason,
    };

    if is_last && bytes.iter().all(|byte| *byte == 0) {
        // Power loss can persist a new segment's length while zero-filling all
        // of its data; an all-zero last segment is a torn tail — unless the
        // watermark acknowledged frames here, in which case it is damage.
        if frame_acked(0) {
            return Err(ambiguous(
                0,
                "all-zero segment where frames were acknowledged".to_owned(),
            ));
        }
        return Ok(ParsedSegment {
            first_lsn: expected_first_lsn,
            records: 0,
            last_lsn: None,
            valid_len: 0,
            header_ok: false,
            batches: Vec::new(),
        });
    }
    if bytes.len() < SEGMENT_HEADER_LEN {
        if is_last {
            if frame_acked(0) {
                return Err(ambiguous(
                    0,
                    "truncated segment header where frames were acknowledged".to_owned(),
                ));
            }
            return Ok(ParsedSegment {
                first_lsn: expected_first_lsn,
                records: 0,
                last_lsn: None,
                valid_len: 0,
                header_ok: false,
                batches: Vec::new(),
            });
        }
        return Err(WalError::BadSegmentHeader {
            segment: expected_seq,
            reason: "truncated header".to_owned(),
        });
    }
    let header = parse_segment_header(bytes, expected_seq)?;
    if header.first_lsn != expected_first_lsn {
        return Err(WalError::LsnGap {
            expected: expected_first_lsn,
            found: header.first_lsn,
        });
    }
    let mut parsed = ParsedSegment {
        first_lsn: header.first_lsn,
        records: 0,
        last_lsn: None,
        valid_len: bytes.len(),
        header_ok: true,
        batches: Vec::new(),
    };
    let mut offset = SEGMENT_HEADER_LEN;
    let mut expected_lsn = header.first_lsn;

    while offset < bytes.len() {
        if bytes.len() - offset < BATCH_HEADER_LEN {
            if is_last && !frame_acked(offset) {
                parsed.valid_len = offset;
                break;
            }
            if frame_acked(offset) {
                return Err(ambiguous(
                    offset,
                    "truncated batch header where frames were acknowledged".to_owned(),
                ));
            }
            return Err(WalError::Corrupt {
                segment: expected_seq,
                offset: offset as u64,
                reason: "truncated batch header".to_owned(),
            });
        }
        let batch = match batch_header_at(bytes, expected_seq, offset) {
            Ok(batch) => batch,
            Err(err) => {
                if is_last && !frame_acked(offset) {
                    // Clearly torn: everything from the first invalid frame
                    // past `acked` is truncated (§6.1).
                    parsed.valid_len = offset;
                    break;
                }
                if frame_acked(offset) {
                    return Err(ambiguous(
                        offset,
                        "damaged batch header where frames were acknowledged".to_owned(),
                    ));
                }
                return Err(err);
            }
        };
        let body_start = offset + BATCH_HEADER_LEN;
        let Some(body_end) = body_start.checked_add(batch.stored_len as usize) else {
            if is_last && !frame_acked(offset) {
                parsed.valid_len = offset;
                break;
            }
            if frame_acked(offset) {
                return Err(ambiguous(
                    offset,
                    "batch length overflow where frames were acknowledged".to_owned(),
                ));
            }
            return Err(WalError::Corrupt {
                segment: expected_seq,
                offset: offset as u64,
                reason: "batch length overflow".to_owned(),
            });
        };
        if body_end > bytes.len() {
            if is_last && !frame_acked(offset) {
                parsed.valid_len = offset;
                break;
            }
            if frame_acked(offset) {
                return Err(ambiguous(
                    offset,
                    "truncated batch body where frames were acknowledged".to_owned(),
                ));
            }
            return Err(WalError::Corrupt {
                segment: expected_seq,
                offset: offset as u64,
                reason: "truncated batch body".to_owned(),
            });
        }
        let stored = &bytes[body_start..body_end];
        let batch_acked = frame_acked(offset);
        let raw = match decode_batch_body(&batch, stored, expected_seq, offset) {
            Ok(raw) => raw,
            Err(err) => {
                if is_last && !batch_acked {
                    parsed.valid_len = offset;
                    break;
                }
                if batch_acked {
                    return Err(ambiguous(
                        offset,
                        "batch CRC mismatch where frames were acknowledged".to_owned(),
                    ));
                }
                return Err(err);
            }
        };
        let batch_first_lsn = expected_lsn;
        codec.begin_batch();
        let result =
            walk_batch_records(&raw, &batch, expected_seq, offset, &mut expected_lsn, codec);
        let (count, decoded) = match result {
            Ok(result) => result,
            Err(err) => {
                // The batch body (and therefore its CRC) was complete and
                // valid, so a record-level failure is corruption or an unknown
                // required kind, never a torn write: never truncate it. Damage
                // before `acked` is still ambiguous.
                codec.rollback_batch();
                if batch_acked {
                    return Err(ambiguous(
                        offset,
                        format!("record-level damage where frames were acknowledged: {err}"),
                    ));
                }
                return Err(err);
            }
        };
        codec.commit_batch();
        let mut records = Vec::with_capacity(decoded.len());
        for wal in decoded {
            on_record(wal.lsn, wal.record.clone());
            records.push(wal.record);
        }
        parsed.records += count;
        parsed.last_lsn = Some(expected_lsn - 1);
        parsed.batches.push(ParsedBatch {
            first_lsn: batch_first_lsn,
            last_lsn: expected_lsn - 1,
            end_offset: body_end,
            acked: batch_acked,
            records,
        });
        offset = body_end;
    }
    Ok(parsed)
}

fn walk_batch_records(
    raw: &[u8],
    batch: &BatchHeader,
    seq: u64,
    batch_offset: usize,
    expected_lsn: &mut Lsn,
    codec: &mut RecordCodec,
) -> Result<(u64, Vec<WalRecord>), WalError> {
    let corrupt = |offset: usize, reason: String| WalError::Corrupt {
        segment: seq,
        offset: offset as u64,
        reason,
    };
    let mut decoded = Vec::with_capacity(batch.record_count as usize);
    let mut offset = 0usize;
    for _ in 0..batch.record_count {
        if raw.len() - offset < RECORD_HEADER_LEN {
            return Err(corrupt(
                offset,
                "truncated record frame inside batch".to_owned(),
            ));
        }
        let header = &raw[offset..offset + RECORD_HEADER_LEN];
        let len = u32::from_le_bytes(header[0..4].try_into().expect("4 bytes")) as usize;
        let kind = u16::from_le_bytes([header[4], header[5]]);
        let flags = u16::from_le_bytes([header[6], header[7]]);
        let lsn = u64::from_le_bytes(header[8..16].try_into().expect("8 bytes"));
        let crc = u32::from_le_bytes(header[16..20].try_into().expect("4 bytes"));
        let end = offset
            .checked_add(RECORD_HEADER_LEN)
            .and_then(|value| value.checked_add(len))
            .ok_or_else(|| corrupt(offset, "record length overflow".to_owned()))?;
        if end > raw.len() {
            return Err(corrupt(
                offset,
                "record payload exceeds the batch".to_owned(),
            ));
        }
        let payload = &raw[offset + RECORD_HEADER_LEN..end];
        if lsn != *expected_lsn {
            return Err(WalError::LsnGap {
                expected: *expected_lsn,
                found: lsn,
            });
        }
        let computed = record_crc(len as u32, kind, flags, lsn, payload);
        if computed != crc {
            return Err(WalError::FrameCrc {
                lsn,
                stored: crc,
                computed,
            });
        }
        let record = codec
            .decode(kind, flags, payload)
            .map_err(|source| WalError::Record { lsn, source })?;
        if let Some(record) = record {
            decoded.push(WalRecord { lsn, record });
        }
        *expected_lsn += 1;
        offset = end;
    }
    if offset != raw.len() {
        return Err(corrupt(
            batch_offset,
            "batch body has trailing bytes after its last record".to_owned(),
        ));
    }
    Ok((u64::from(batch.record_count), decoded))
}

pub(crate) fn record_crc(len: u32, kind: u16, flags: u16, lsn: Lsn, payload: &[u8]) -> u32 {
    let mut crc = crc32c::crc32c(&len.to_le_bytes());
    crc = crc32c::crc32c_append(crc, &kind.to_le_bytes());
    crc = crc32c::crc32c_append(crc, &flags.to_le_bytes());
    crc = crc32c::crc32c_append(crc, &lsn.to_le_bytes());
    crc32c::crc32c_append(crc, payload)
}

pub(crate) fn encode_record_frame(lsn: Lsn, encoded: &EncodedRecord) -> Result<Vec<u8>, WalError> {
    let len = u32::try_from(encoded.payload.len()).map_err(|_| WalError::Record {
        lsn,
        source: RecordError::PayloadTooLarge {
            len: encoded.payload.len(),
        },
    })?;
    let crc = record_crc(len, encoded.kind, encoded.flags, lsn, &encoded.payload);
    let mut out = Vec::with_capacity(RECORD_HEADER_LEN + encoded.payload.len());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&encoded.kind.to_le_bytes());
    out.extend_from_slice(&encoded.flags.to_le_bytes());
    out.extend_from_slice(&lsn.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&encoded.payload);
    Ok(out)
}

fn encode_records(
    codec: &mut RecordCodec,
    records: &[Record],
    start: Lsn,
    compression: Compression,
    level: i32,
) -> Result<(Vec<u8>, u64), WalError> {
    let mut raw = Vec::new();
    for (index, record) in records.iter().enumerate() {
        let lsn = start + index as u64;
        let encoded = codec
            .encode(record)
            .map_err(|source| WalError::Record { lsn, source })?;
        raw.extend_from_slice(&encode_record_frame(lsn, &encoded)?);
    }
    let raw_len = raw.len() as u64;
    let batch = encode_batch(&raw, compression, level)?;
    Ok((batch, raw_len))
}

fn encode_batch(raw: &[u8], compression: Compression, level: i32) -> Result<Vec<u8>, WalError> {
    if raw.is_empty() {
        return Err(WalError::EmptyBatch);
    }
    let compress = match compression {
        Compression::Never => false,
        Compression::Always => true,
        Compression::Threshold(threshold) => raw.len() >= threshold,
    };
    let (encoding, stored): (BatchEncoding, Cow<'_, [u8]>) = if compress {
        let compressed =
            zstd::bulk::compress(raw, level).map_err(|err| WalError::Zstd(err.to_string()))?;
        (BatchEncoding::Zstd, Cow::Owned(compressed))
    } else {
        (BatchEncoding::Raw, Cow::Borrowed(raw))
    };
    if raw.len() as u64 > MAX_BATCH_BYTES || stored.len() as u64 > MAX_BATCH_BYTES {
        return Err(WalError::BatchEncode(
            "batch exceeds the reader's size limit".to_owned(),
        ));
    }
    let stored_len = u32::try_from(stored.len())
        .map_err(|_| WalError::BatchEncode("stored batch exceeds u32".to_owned()))?;
    let raw_len = u32::try_from(raw.len())
        .map_err(|_| WalError::BatchEncode("raw batch exceeds u32".to_owned()))?;
    let record_count = u32::try_from(count_records(raw)?).map_err(|_| {
        WalError::BatchEncode("a batch cannot contain more than u32::MAX records".to_owned())
    })?;
    let mut out = Vec::with_capacity(BATCH_HEADER_LEN + stored.len());
    out.extend_from_slice(&BATCH_MAGIC);
    out.extend_from_slice(&stored_len.to_le_bytes());
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.push(encoding as u8);
    out.extend_from_slice(&record_count.to_le_bytes());
    out.extend_from_slice(&crc32c::crc32c(raw).to_le_bytes());
    out.extend_from_slice(&stored);
    Ok(out)
}

fn count_records(raw: &[u8]) -> Result<u64, WalError> {
    let mut offset = 0usize;
    let mut count = 0u64;
    while offset < raw.len() {
        if raw.len() - offset < RECORD_HEADER_LEN {
            return Err(WalError::BatchEncode(
                "record frame truncated while encoding".to_owned(),
            ));
        }
        let len = u32::from_le_bytes(raw[offset..offset + 4].try_into().expect("4 bytes")) as usize;
        offset += RECORD_HEADER_LEN + len;
        count += 1;
    }
    Ok(count)
}

struct CurrentSegment {
    seq: u64,
    len: u64,
    records: u64,
}

struct Scan {
    catalog: Vec<(u64, PathBuf)>,
    infos: Vec<SegmentInfo>,
    next_lsn: Lsn,
    next_seq: u64,
    tail: Option<TornTail>,
    truncation: Option<Truncation>,
    codec: RecordCodec,
    current: Option<CurrentSegment>,
    error: Option<WalError>,
    /// Valid frames past the watermark, in Lsn order (adoption candidates).
    unacknowledged: Vec<UnackedBatch>,
    watermark: Option<WatermarkSlot>,
    watermark_damaged: bool,
}

impl Scan {
    fn info(&self) -> WalInfo {
        let records = self.infos.iter().map(|segment| segment.records).sum();
        let unacknowledged = self
            .unacknowledged
            .iter()
            .map(|batch| UnackedSpan {
                segment_seq: batch.segment_seq,
                first_lsn: batch.first_lsn,
                last_lsn: batch.last_lsn,
                records: batch.records.len() as u64,
                end_offset: batch.end_offset,
            })
            .collect();
        WalInfo {
            segments: self.infos.clone(),
            records,
            next_lsn: self.next_lsn,
            tail: self.tail.clone(),
            watermark: self.watermark,
            watermark_damaged: self.watermark_damaged,
            unacknowledged,
        }
    }
}

fn scan(
    fs: &Arc<dyn Fs>,
    dir: &Path,
    repair: bool,
    watermark: Option<WatermarkSlot>,
    watermark_damaged: bool,
    first_lsn: Lsn,
) -> Result<Scan, WalError> {
    let mut segments = Vec::new();
    for path in fs.read_dir(dir)? {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".log") else {
            continue;
        };
        let seq = stem.parse::<u64>().map_err(|_| WalError::BadSegmentName {
            name: name.to_owned(),
        })?;
        if name != format!("{seq:016}.log") {
            return Err(WalError::BadSegmentName {
                name: name.to_owned(),
            });
        }
        segments.push((seq, path));
    }
    segments.sort_by_key(|(seq, _)| *seq);
    for (expected, (seq, _)) in segments.iter().enumerate() {
        let expected = expected as u64;
        if *seq != expected {
            return Err(WalError::SegmentSeqGap {
                expected,
                found: *seq,
            });
        }
    }

    let catalog = segments.clone();
    let mut codec = RecordCodec::new();
    let mut infos = Vec::new();
    let mut tail = None;
    let mut truncation = None;
    let mut expected_lsn = first_lsn;
    let mut next_seq = 0u64;
    let mut current = None;
    let mut error = None;
    let mut unacknowledged: Vec<UnackedBatch> = Vec::new();
    let last_index = segments.len().saturating_sub(1);

    for (index, (seq, path)) in segments.iter().enumerate() {
        let seq = *seq;
        // Segments are self-decoding; reset the Sheet delta bases.
        codec = RecordCodec::new();
        let bytes = match fs.read(path) {
            Ok(bytes) => bytes,
            Err(err) => {
                error = Some(err.into());
                break;
            }
        };
        let is_last = index == last_index;
        let parsed = match parse_segment(
            &bytes,
            seq,
            expected_lsn,
            is_last,
            watermark.as_ref(),
            &mut codec,
            &mut |_, _| {},
        ) {
            Ok(parsed) => parsed,
            Err(err) => {
                error = Some(err);
                break;
            }
        };

        let file_bytes = bytes.len() as u64;
        if parsed.valid_len < bytes.len() && parsed.header_ok {
            tail = Some(TornTail {
                segment_seq: seq,
                file_bytes,
                valid_bytes: parsed.valid_len as u64,
            });
        }

        if !parsed.header_ok {
            // A partial header can only be a torn tail of the last segment.
            tail = Some(TornTail {
                segment_seq: seq,
                file_bytes,
                valid_bytes: 0,
            });
            if repair {
                // Quarantine the cut bytes before touching the active log.
                quarantine_tail(fs, dir, seq, 0, &bytes)?;
                fs.remove_file_durable(path)?;
                truncation = Some(Truncation {
                    segment_seq: seq,
                    from_bytes: file_bytes,
                    to_bytes: 0,
                });
            }
            next_seq = seq;
            current = None;
            continue;
        }

        if parsed.valid_len < bytes.len() && repair {
            // Quarantine the cut bytes before truncating them away (§6.1).
            quarantine_tail(fs, dir, seq, parsed.valid_len as u64, &bytes)?;
            fs.truncate(path, parsed.valid_len as u64)?;
            fs.sync_file(path)?;
            truncation = Some(Truncation {
                segment_seq: seq,
                from_bytes: file_bytes,
                to_bytes: parsed.valid_len as u64,
            });
        }

        // Collect valid frames past the watermark for adoption (§6.1).
        for batch in &parsed.batches {
            if !batch.acked {
                unacknowledged.push(UnackedBatch {
                    segment_seq: seq,
                    first_lsn: batch.first_lsn,
                    last_lsn: batch.last_lsn,
                    end_offset: batch.end_offset as u64,
                    records: batch.records.clone(),
                });
            }
        }

        let last_lsn = parsed.last_lsn;
        let records = parsed.records;
        infos.push(SegmentInfo {
            seq,
            first_lsn: parsed.first_lsn,
            records,
            last_lsn,
            valid_bytes: parsed.valid_len as u64,
            file_bytes,
        });
        expected_lsn = expected_lsn
            .checked_add(records)
            .ok_or(WalError::LsnExhausted)?;
        next_seq = seq + 1;
        current = Some(CurrentSegment {
            seq,
            len: parsed.valid_len as u64,
            records,
        });
    }

    let next_lsn = match watermark {
        Some(wm) => expected_lsn.max(wm.acked_last_lsn.saturating_add(1)),
        None => expected_lsn,
    };

    Ok(Scan {
        catalog,
        infos,
        next_lsn,
        next_seq,
        tail,
        truncation,
        codec,
        current,
        error,
        unacknowledged,
        watermark,
        watermark_damaged,
    })
}

/// Durably quarantines cut bytes under a unique non-overwriting name (§6.1).
fn quarantine_tail(
    fs: &Arc<dyn Fs>,
    dir: &Path,
    seq: u64,
    offset: u64,
    bytes: &[u8],
) -> Result<PathBuf, WalError> {
    let qdir = dir.join(QUARANTINE_DIR);
    ensure_dir_durable(&**fs, &qdir)?;
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut attempt = 0u32;
    loop {
        let name = if attempt == 0 {
            format!("{seq}-{offset}-{ns}.tail")
        } else {
            format!("{seq}-{offset}-{ns}-{attempt}.tail")
        };
        let path = qdir.join(&name);
        let tmp = qdir.join(format!(".{name}.tmp"));
        match fs.write_new(&tmp, bytes) {
            Ok(()) => {
                let res = fs
                    .sync_file(&tmp)
                    .and_then(|()| publish_file(&**fs, &tmp, &path, PublishMode::NoReplace));
                match res {
                    Ok(()) => return Ok(path),
                    Err(err) if err.kind() == io::ErrorKind::AlreadyExists && attempt < 1000 => {
                        let _ = fs.remove_file(&tmp);
                        attempt += 1;
                    }
                    Err(err) => {
                        let _ = fs.remove_file(&tmp);
                        return Err(err.into());
                    }
                }
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists && attempt < 1000 => {
                attempt += 1;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

fn segment_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("{seq:016}.log"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::highwater::HW_SLOT_LEN;
    use crate::fs::{Fault, FaultFs};
    use crate::record::FLAG_SKIPPABLE;
    use sheaf_core::ids::FileId;
    use sheaf_core::mask::Mask;
    use sheaf_core::sheet::{Sheet, SheetFlags, SheetPayload};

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
            payload: SheetPayload::TextOps(Vec::new()),
        }
    }

    fn sheet_frame(codec: &mut RecordCodec, id: Lsn) -> Vec<u8> {
        let encoded = codec.encode(&Record::Sheet(sheet(id, 1))).unwrap();
        encode_record_frame(id, &encoded).unwrap()
    }

    fn raw_frame(lsn: Lsn, kind: u16, flags: u16, payload: &[u8]) -> Vec<u8> {
        encode_record_frame(
            lsn,
            &EncodedRecord {
                kind,
                flags,
                payload: payload.to_vec(),
            },
        )
        .unwrap()
    }

    fn segment(seq: u64, first_lsn: Lsn, bodies: &[Vec<u8>], compression: Compression) -> Vec<u8> {
        let mut out = encode_segment_header(seq, first_lsn);
        for body in bodies {
            out.extend_from_slice(&encode_batch(body, compression, 3).unwrap());
        }
        out
    }

    fn install(fs: &FaultFs, segments: &[(u64, Vec<u8>)]) {
        let dir = p("/wal");
        fs.create_dir_all(&dir).unwrap();
        for (seq, bytes) in segments {
            fs.write(&segment_path(&dir, *seq), bytes).unwrap();
        }
    }

    fn open_reader(fs: &FaultFs) -> (WalReader, WalInfo) {
        WalReader::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap()
    }

    fn open_writer(fs: &FaultFs, opts: WalOptions) -> (WalWriter, WalOpenReport) {
        WalWriter::open(Arc::new(fs.clone()), p("/wal"), opts).unwrap()
    }

    #[test]
    fn writer_and_reader_roundtrip() {
        let fs = FaultFs::new();
        let (mut writer, report) = open_writer(&fs, WalOptions::default());
        assert_eq!(report.info.next_lsn, FIRST_LSN);
        assert!(report.truncation.is_none());
        let mut records = Vec::new();
        for index in 0..3 {
            let lsn = writer.next_lsn();
            records.push(Record::Sheet(sheet(lsn, 1 + index)));
            let appended = writer
                .append_batch(&[records.last().unwrap().clone()])
                .unwrap();
            assert_eq!(appended.first_lsn, lsn);
        }
        writer.sync().unwrap();
        let (reader, info) = open_reader(&fs);
        assert_eq!(info.records, 3);
        assert_eq!(info.next_lsn, 4);
        assert_eq!(info.tail, None);
        let read = reader.read_all().into_result().unwrap();
        assert_eq!(read.len(), 3);
        assert_eq!(read[0].record, records[0]);
        assert_eq!(read[2].lsn, 3);
    }

    #[test]
    fn writer_rejects_mismatched_declared_lsns() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let err = writer
            .append_batch(&[Record::Sheet(sheet(9, 1))])
            .unwrap_err();
        assert!(matches!(
            err,
            WalError::SheetIdMismatch {
                sheet: 9,
                record: 1
            }
        ));
        // Validation failures do not poison the writer.
        writer.append_batch(&[Record::Sheet(sheet(1, 1))]).unwrap();
        let plan = sheaf_core::txn::TxnPlan {
            id: 7,
            kind: sheaf_core::txn::TxnKind::Capture,
            view: 1,
            files: Vec::new(),
            dir: Default::default(),
            writes: Vec::new(),
            dirs: Vec::new(),
        };
        let err = writer.append_batch(&[Record::TxnBegin(plan)]).unwrap_err();
        assert!(matches!(err, WalError::TxnIdMismatch { txn: 7, record: 2 }));
        let op = sheaf_core::dirop::DirOp {
            id: 9,
            file_id: 1,
            parent: None,
            kind: sheaf_core::dirop::DirOpKind::Unlink,
        };
        let err = writer.append_batch(&[Record::DirOp(op)]).unwrap_err();
        assert!(matches!(
            err,
            WalError::DirOpIdMismatch {
                dirop: 9,
                record: 2
            }
        ));
        let err = writer.append_batch(&[]).unwrap_err();
        assert!(matches!(err, WalError::EmptyBatch));
        writer
            .append_batch(&[Record::TxnCommit {
                txn: 1,
                drift: Vec::new(),
            }])
            .unwrap();
        writer.sync().unwrap();
        assert_eq!(open_reader(&fs).0.read_all().records.len(), 2);
    }

    #[test]
    fn read_from_mid_stream_and_bounds() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        for _ in 0..4 {
            let lsn = writer.next_lsn();
            writer
                .append_batch(&[Record::Sheet(sheet(lsn, 1))])
                .unwrap();
        }
        writer.sync().unwrap();
        let (reader, info) = open_reader(&fs);
        let from_two = reader.read_from(2).into_result().unwrap();
        assert_eq!(
            from_two.iter().map(|r| r.lsn).collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        assert!(
            reader
                .read_from(info.next_lsn)
                .into_result()
                .unwrap()
                .is_empty()
        );
        let outcome = reader.read_from(0);
        assert!(matches!(
            outcome.error,
            Some(WalError::LsnOutOfRange { .. })
        ));
        assert!(outcome.records.is_empty());
        let outcome = reader.read_from(9);
        assert!(matches!(
            outcome.error,
            Some(WalError::LsnOutOfRange { .. })
        ));
    }

    #[test]
    fn rollover_respects_max_segment_bytes() {
        let fs = FaultFs::new();
        let opts = WalOptions {
            max_segment_bytes: 200,
            ..WalOptions::default()
        };
        let (mut writer, _) = open_writer(&fs, opts.clone());
        for _ in 0..6 {
            let lsn = writer.next_lsn();
            writer
                .append_batch(&[Record::Sheet(sheet(lsn, 1))])
                .unwrap();
        }
        writer.sync().unwrap();
        let (reader, info) = open_reader(&fs);
        assert!(info.segments.len() > 1, "{:?}", info.segments);
        assert!(writer.current_segment() >= 1);
        let mut expected_first = 1;
        for segment in &info.segments {
            assert_eq!(segment.first_lsn, expected_first);
            assert!(segment.file_bytes <= 200, "{segment:?}");
            expected_first += segment.records;
        }
        assert_eq!(reader.read_all().into_result().unwrap().len(), 6);

        // Resuming across multiple segments keeps the Lsn and codec state.
        drop(writer);
        let (mut writer, report) = open_writer(&fs, opts);
        assert_eq!(report.info.next_lsn, 7);
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer.sync().unwrap();
        let records = open_reader(&fs).0.read_all().into_result().unwrap();
        assert_eq!(records.len(), 7);
        assert_eq!(records.last().unwrap().lsn, 7);
    }

    #[test]
    fn a_single_oversized_batch_gets_its_own_segment() {
        let fs = FaultFs::new();
        let opts = WalOptions {
            max_segment_bytes: 40,
            ..WalOptions::default()
        };
        let (mut writer, _) = open_writer(&fs, opts);
        let plan = sheaf_core::txn::TxnPlan {
            id: 1,
            kind: sheaf_core::txn::TxnKind::Capture,
            view: 1,
            files: (0..10)
                .map(|file| sheaf_core::txn::FilePlan {
                    file,
                    off: Vec::new(),
                    on: Vec::new(),
                })
                .collect(),
            dir: Default::default(),
            writes: Vec::new(),
            dirs: Vec::new(),
        };
        writer.append_batch(&[Record::TxnBegin(plan)]).unwrap();
        writer
            .append_batch(&[Record::TxnCommit {
                txn: 1,
                drift: Vec::new(),
            }])
            .unwrap();
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer.sync().unwrap();
        let (reader, info) = open_reader(&fs);
        assert_eq!(reader.read_all().into_result().unwrap().len(), 3);
        assert!(info.segments.len() >= 2);
        assert_eq!(info.segments.iter().map(|s| s.records).sum::<u64>(), 3);
    }

    #[test]
    fn compression_roundtrip_and_split() {
        let fs = FaultFs::new();
        let opts = WalOptions {
            compression: Compression::Always,
            ..WalOptions::default()
        };
        let (mut writer, _) = open_writer(&fs, opts);
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer.sync().unwrap();
        let bytes = fs.content(&segment_path(&p("/wal"), 0)).unwrap();
        let split = split_segment(&bytes, 0).unwrap();
        assert_eq!(split.batches.len(), 1);
        assert_eq!(split.batches[0].encoding, BatchEncoding::Zstd);
        let (reader, _) = open_reader(&fs);
        assert_eq!(reader.read_all().into_result().unwrap().len(), 1);
    }

    #[test]
    fn skips_unknown_skippable_kinds_and_rejects_unknown_required_kinds() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let body = [
            raw_frame(1, 500, FLAG_SKIPPABLE, b"future"),
            sheet_frame(&mut codec, 2),
        ]
        .concat();
        install(&fs, &[(0, segment(0, 1, &[body], Compression::Never))]);
        let (reader, _) = open_reader(&fs);
        let records = reader.read_all().into_result().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].lsn, 2);

        let fs = FaultFs::new();
        let body = raw_frame(1, 500, 0, b"future");
        install(&fs, &[(0, segment(0, 1, &[body], Compression::Never))]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::Record {
                lsn: 1,
                source: RecordError::UnknownRequiredKind { code: 500 }
            })
        ));
    }

    #[test]
    fn detects_lsn_gaps() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let body = [sheet_frame(&mut codec, 1), sheet_frame(&mut codec, 3)].concat();
        install(&fs, &[(0, segment(0, 1, &[body], Compression::Never))]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::LsnGap {
                expected: 2,
                found: 3
            })
        ));

        // Between segments: the second header starts at the wrong Lsn.
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let first = sheet_frame(&mut codec, 1);
        install(
            &fs,
            &[
                (0, segment(0, 1, &[first], Compression::Never)),
                (1, segment(1, 3, &[], Compression::Never)),
            ],
        );
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::LsnGap {
                expected: 2,
                found: 3
            })
        ));
    }

    #[test]
    fn detects_frame_crc_mismatch() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let mut frame = sheet_frame(&mut codec, 1);
        // Corrupt the payload but rebuild the batch so only the record CRC is
        // stale. The batch body CRC is valid, so this is not a torn tail.
        let last = frame.len() - 1;
        frame[last] ^= 0xff;
        install(&fs, &[(0, segment(0, 1, &[frame], Compression::Never))]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::FrameCrc { lsn: 1, .. })
        ));
    }

    #[test]
    fn detects_batch_crc_and_structural_corruption() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let body = sheet_frame(&mut codec, 1);
        let mut valid = RecordCodec::new();
        let after = sheet_frame(&mut valid, 2);
        let mut corrupt = segment(0, 1, &[body.clone(), after.clone()], Compression::Never);
        corrupt[SEGMENT_HEADER_LEN + BATCH_HEADER_LEN] ^= 0xff;
        // The corrupted batch lives in a NON-last segment: framing damage
        // past the watermark in the last segment is a clearly torn tail,
        // but damage before a valid successor is corruption, never
        // truncated.
        let mut third = RecordCodec::new();
        let tail = segment(1, 3, &[sheet_frame(&mut third, 3)], Compression::Never);
        install(&fs, &[(0, corrupt), (1, tail.clone())]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(outcome.error, Some(WalError::BatchCrc { .. })));

        // Bad batch magic is corruption when a valid batch follows.
        let mut corrupt = segment(0, 1, &[body, after], Compression::Never);
        corrupt[SEGMENT_HEADER_LEN] = b'X';
        install(&fs, &[(0, corrupt), (1, tail)]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(outcome.error, Some(WalError::Corrupt { .. })));

        // A record frame truncated *inside* a complete batch is corruption.
        let mut raw = sheet_frame(&mut codec, 1);
        raw.truncate(RECORD_HEADER_LEN + 1);
        let mut header = Vec::new();
        header.extend_from_slice(&BATCH_MAGIC);
        header.extend_from_slice(&(u32::try_from(raw.len()).unwrap()).to_le_bytes());
        header.extend_from_slice(&(u32::try_from(raw.len()).unwrap()).to_le_bytes());
        header.push(BatchEncoding::Raw as u8);
        header.extend_from_slice(&1u32.to_le_bytes());
        header.extend_from_slice(&crc32c::crc32c(&raw).to_le_bytes());
        let mut bytes = encode_segment_header(0, 1);
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(&raw);
        let mut valid = RecordCodec::new();
        bytes.extend_from_slice(
            &encode_batch(&sheet_frame(&mut valid, 2), Compression::Never, 3).unwrap(),
        );
        install(&fs, &[(0, bytes)]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(outcome.error, Some(WalError::Corrupt { .. })));
    }

    #[test]
    fn detects_header_problems() {
        // Unsupported layout version.
        let fs = FaultFs::new();
        let mut bytes = segment(0, 1, &[], Compression::Never);
        bytes[8..10].copy_from_slice(&2u16.to_le_bytes());
        install(&fs, &[(0, bytes)]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::UnsupportedSegmentVersion { version: 2, .. })
        ));

        // Header CRC mismatch.
        let fs = FaultFs::new();
        let mut bytes = segment(0, 1, &[], Compression::Never);
        let index = SEGMENT_HEADER_LEN - 1;
        bytes[index] ^= 0xff;
        install(&fs, &[(0, bytes)]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::BadSegmentHeader { .. })
        ));

        // Header sequence disagrees with the file name.
        let fs = FaultFs::new();
        install(&fs, &[(0, segment(1, 1, &[], Compression::Never))]);
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::BadSegmentHeader { .. })
        ));

        assert!(matches!(
            WalReader::open(
                Arc::new(FaultFs::new()),
                p("/absent"),
                WalOptions::default()
            )
            .unwrap_err(),
            WalError::Io(_)
        ));
    }

    #[test]
    fn detects_segment_name_and_sequence_problems() {
        // Unpadded names are rejected rather than written under a canonical
        // name that would duplicate the sequence.
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/wal")).unwrap();
        fs.write(&p("/wal/1.log"), b"x").unwrap();
        assert!(matches!(
            WalReader::open(Arc::new(fs), p("/wal"), WalOptions::default()).unwrap_err(),
            WalError::BadSegmentName { name } if name == "1.log"
        ));
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/wal")).unwrap();
        fs.write(&p("/wal/abc.log"), b"x").unwrap();
        assert!(matches!(
            WalReader::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default())
                .unwrap_err(),
            WalError::BadSegmentName { name } if name == "abc.log"
        ));

        let fs = FaultFs::new();
        install(
            &fs,
            &[
                (0, segment(0, 1, &[], Compression::Never)),
                (2, segment(2, 2, &[], Compression::Never)),
            ],
        );
        assert!(matches!(
            WalReader::open(Arc::new(fs), p("/wal"), WalOptions::default()).unwrap_err(),
            WalError::SegmentSeqGap {
                expected: 1,
                found: 2
            }
        ));
    }

    #[test]
    fn ignores_non_log_entries() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        install(
            &fs,
            &[(
                0,
                segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never),
            )],
        );
        fs.write(&p("/wal/.tmp-junk"), b"junk").unwrap();
        fs.create_dir_all(&p("/wal/notes")).unwrap();
        let (reader, info) = open_reader(&fs);
        assert_eq!(info.segments.len(), 1);
        assert_eq!(reader.read_all().into_result().unwrap().len(), 1);
    }

    #[test]
    fn split_segment_rejects_incomplete_or_unknown_batches() {
        assert!(matches!(
            split_segment(b"short", 0).unwrap_err(),
            WalError::BadSegmentHeader { .. }
        ));
        let mut codec = RecordCodec::new();
        let bytes = segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never);
        let err = split_segment(&bytes[..bytes.len() - 1], 0).unwrap_err();
        assert!(matches!(err, WalError::Corrupt { .. }));

        let mut bytes = segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never);
        bytes[SEGMENT_HEADER_LEN + 12] = 7; // encoding
        let err = split_segment(&bytes, 0).unwrap_err();
        assert!(matches!(
            err,
            WalError::Corrupt { reason, .. } if reason.contains("encoding")
        ));

        let mut bytes = segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Always);
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        let err = split_segment(&bytes, 0).unwrap_err();
        assert!(matches!(
            err,
            WalError::Corrupt { reason, .. } if reason.contains("zstd")
        ));
    }

    #[test]
    fn reader_exposes_the_open_scan_error() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let frame1 = sheet_frame(&mut codec, 1);
        let frame2 = sheet_frame(&mut codec, 2);
        let mut corrupt = segment(0, 1, &[frame1, frame2], Compression::Never);
        corrupt[SEGMENT_HEADER_LEN + BATCH_HEADER_LEN] ^= 0xff;
        // The corrupted batch lives in a NON-last segment: framing damage
        // past the watermark in the last segment is a clearly torn tail,
        // but damage before a valid successor is corruption, surfaced as
        // the open scan error.
        let mut third = RecordCodec::new();
        let tail = segment(1, 3, &[sheet_frame(&mut third, 3)], Compression::Never);
        install(&fs, &[(0, corrupt), (1, tail)]);
        let (reader, _) = open_reader(&fs);
        assert!(matches!(
            reader.scan_error(),
            Some(WalError::BatchCrc { .. })
        ));
        let outcome = reader.read_all();
        assert!(matches!(outcome.error, Some(WalError::BatchCrc { .. })));
        assert!(matches!(
            outcome.into_result().unwrap_err(),
            WalError::BatchCrc { .. }
        ));
    }

    #[test]
    fn reader_reports_torn_tail_without_modifying() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let body = sheet_frame(&mut codec, 1);
        let bytes = segment(0, 1, &[body], Compression::Never);
        let cut = bytes.len() - 3;
        install(&fs, &[(0, bytes[..cut].to_vec())]);
        Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        let before = fs.content(&segment_path(&p("/wal"), 0)).unwrap();
        let (reader, info) = open_reader(&fs);
        assert_eq!(
            info.tail.as_ref().unwrap().valid_bytes,
            SEGMENT_HEADER_LEN as u64
        );
        assert_eq!(reader.read_all().into_result().unwrap().len(), 0);
        assert_eq!(
            fs.content(&segment_path(&p("/wal"), 0)).unwrap(),
            before,
            "reader must not truncate"
        );

        // Writer open repairs it.
        let (_, report) = open_writer(&fs, WalOptions::default());
        let truncation = report.truncation.unwrap();
        assert_eq!(truncation.to_bytes, SEGMENT_HEADER_LEN as u64);
        assert_eq!(
            fs.metadata(&segment_path(&p("/wal"), 0)).unwrap().len,
            SEGMENT_HEADER_LEN as u64
        );
        assert!(
            open_reader(&fs)
                .0
                .read_all()
                .into_result()
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn partial_segment_header_is_removed_on_repair() {
        let fs = FaultFs::new();
        install(&fs, &[(0, b"SHEAF".to_vec())]);
        Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        let (_, info) = open_reader(&fs);
        assert_eq!(info.segments.len(), 0);
        assert_eq!(info.next_lsn, 1);
        assert_eq!(info.tail.as_ref().unwrap().valid_bytes, 0);
        let (writer, report) = open_writer(&fs, WalOptions::default());
        let truncation = report.truncation.unwrap();
        assert_eq!(truncation.to_bytes, 0);
        assert_eq!(report.info.next_lsn, 1);
        assert!(!fs.exists(&segment_path(&p("/wal"), 0)));
        drop(writer);
        // Recovers at sequence 0, the same name, with no gap.
        let fs2 = FaultFs::new();
        let _ = fs2;
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer.sync().unwrap();
        assert_eq!(
            open_reader(&fs).0.read_all().into_result().unwrap().len(),
            1
        );
    }

    #[test]
    fn mid_segment_corruption_is_not_truncated() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        let a = sheet_frame(&mut codec, 1);
        let b = sheet_frame(&mut codec, 2);
        let bytes = segment(0, 1, &[a, b], Compression::Never);
        install(&fs, &[(0, bytes.clone())]);
        // Acknowledge the whole segment first: framing damage in the
        // acknowledged region is ambiguous damage — the store fails closed
        // and never truncates it.
        let mut hw = Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        hw.acknowledge(0, bytes.len() as u64, 2).unwrap();
        let mut corrupt = bytes.clone();
        corrupt[SEGMENT_HEADER_LEN] = b'X'; // first batch magic, second remains valid
        fs.write(&segment_path(&p("/wal"), 0), &corrupt).unwrap();
        let err =
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err();
        assert!(matches!(err, WalError::AmbiguousDamage { .. }));
        assert_eq!(
            fs.content(&segment_path(&p("/wal"), 0)).unwrap().len(),
            bytes.len(),
            "a corrupt middle batch must not be truncated"
        );

        // A truncated *non-last* segment is an error too.
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        install(
            &fs,
            &[
                (
                    0,
                    segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never),
                ),
                (1, segment(1, 2, &[], Compression::Never)),
            ],
        );
        Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        let path = segment_path(&p("/wal"), 0);
        let bytes = fs.content(&path).unwrap();
        fs.write(&path, &bytes[..bytes.len() - 2]).unwrap();
        let err =
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err();
        assert!(matches!(err, WalError::Corrupt { .. }));
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(outcome.error, Some(WalError::Corrupt { .. })));
    }

    fn assert_torn_tail(bytes: Vec<u8>, records: u64, valid_len: usize) {
        let fs = FaultFs::new();
        install(&fs, &[(0, bytes)]);
        Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        let (reader, info) = open_reader(&fs);
        let tail = info.tail.expect("tail not reported");
        assert_eq!(tail.valid_bytes, valid_len as u64);
        let outcome = reader.read_all();
        assert!(outcome.error.is_none(), "{:?}", outcome.error);
        assert_eq!(outcome.records.len() as u64, records);
        let (_, report) = open_writer(&fs, WalOptions::default());
        let truncation = report.truncation.expect("tail not repaired");
        assert_eq!(truncation.to_bytes, valid_len as u64);
        if valid_len == 0 {
            assert!(!fs.exists(&segment_path(&p("/wal"), 0)));
        } else {
            assert_eq!(
                fs.metadata(&segment_path(&p("/wal"), 0)).unwrap().len,
                valid_len as u64
            );
        }
    }

    #[test]
    fn invalid_batches_at_the_end_of_the_last_segment_are_torn_tails() {
        // A corrupted final batch after a valid one.
        let mut codec = RecordCodec::new();
        let good = sheet_frame(&mut codec, 1);
        let bad = sheet_frame(&mut codec, 2);
        let mut bytes = segment(0, 1, &[good.clone(), bad], Compression::Never);
        let split = split_segment(&bytes, 0).unwrap();
        let bad_start = split.batches[1].offset;
        bytes[bad_start + BATCH_HEADER_LEN + 1] ^= 0xff;
        assert_torn_tail(bytes, 1, bad_start);

        // Record-level failures in a complete, CRC-valid last batch are never
        // torn tails: they are corruption (or an unsupported required kind).
        let mut codec = RecordCodec::new();
        let mut frame = sheet_frame(&mut codec, 1);
        let last = frame.len() - 1;
        frame[last] ^= 0xff;
        let fs = FaultFs::new();
        install(&fs, &[(0, segment(0, 1, &[frame], Compression::Never))]);
        Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::FrameCrc { lsn: 1, .. })
        ));
        assert!(matches!(
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err(),
            WalError::FrameCrc { lsn: 1, .. }
        ));

        let mut codec = RecordCodec::new();
        let body = [sheet_frame(&mut codec, 1), sheet_frame(&mut codec, 3)].concat();
        let fs = FaultFs::new();
        install(&fs, &[(0, segment(0, 1, &[body], Compression::Never))]);
        Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        let outcome = open_reader(&fs).0.read_all();
        assert!(matches!(
            outcome.error,
            Some(WalError::LsnGap {
                expected: 2,
                found: 3
            })
        ));
        assert!(matches!(
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err(),
            WalError::LsnGap {
                expected: 2,
                found: 3
            }
        ));

        // A zero-filled tail after a complete batch.
        let mut codec = RecordCodec::new();
        let mut bytes = segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never);
        let valid = bytes.len();
        bytes.extend_from_slice(&[0u8; 64]);
        assert_torn_tail(bytes, 1, valid);

        // A garbage (non-zero, no magic) tail after a complete batch.
        let mut codec = RecordCodec::new();
        let mut bytes = segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never);
        let valid = bytes.len();
        bytes.extend_from_slice(&[0xaa; 64]);
        assert_torn_tail(bytes, 1, valid);

        // A completely zero-filled last segment.
        assert_torn_tail(vec![0u8; SEGMENT_HEADER_LEN + 80], 0, 0);
    }

    #[test]
    fn segments_are_self_decoding() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        // Force one record per segment, including Compact/Regenesis as the
        // first Sheet-bearing record of a segment.
        let opts = WalOptions {
            max_segment_bytes: 1,
            ..WalOptions::default()
        };
        let (mut writer, _) = open_writer(&fs, opts);
        writer
            .append_batch(&[Record::Compact {
                file: 1,
                members: [1u64].into_iter().collect::<Mask>(),
                result: sheet(1, 1),
            }])
            .unwrap();
        writer
            .append_batch(&[Record::Regenesis {
                file: 1,
                horizon: [1u64].into_iter().collect::<Mask>(),
                base: sheet(1, 1),
                base_mode: Some(0o644),
                dropped: Mask::new(),
            }])
            .unwrap();
        writer.sync().unwrap();

        let (reader, info) = open_reader(&fs);
        let full = reader.read_all().into_result().unwrap();
        assert!(info.segments.len() >= 3, "{:?}", info.segments);
        for segment in &info.segments {
            let bytes = fs.content(&segment_path(&p("/wal"), segment.seq)).unwrap();
            let standalone = decode_segment(&bytes, segment.seq).unwrap();
            let expected: Vec<WalRecord> = full
                .iter()
                .filter(|entry| {
                    entry.lsn >= segment.first_lsn
                        && entry.lsn < segment.first_lsn + segment.records
                })
                .cloned()
                .collect();
            assert_eq!(standalone, expected, "segment {}", segment.seq);
        }
    }

    #[test]
    fn read_from_does_not_need_earlier_segments() {
        let fs = FaultFs::new();
        let opts = WalOptions {
            max_segment_bytes: 1,
            ..WalOptions::default()
        };
        let (mut writer, _) = open_writer(&fs, opts);
        for _ in 0..3 {
            let lsn = writer.next_lsn();
            writer
                .append_batch(&[Record::Sheet(sheet(lsn, 1))])
                .unwrap();
        }
        writer.sync().unwrap();
        let (reader, info) = open_reader(&fs);
        assert!(info.segments.len() >= 3);
        let later = info.segments[1].first_lsn;
        fs.remove_file(&segment_path(&p("/wal"), 0)).unwrap();
        let records = reader.read_from(later).into_result().unwrap();
        assert!(records.iter().all(|entry| entry.lsn >= later));
        assert!(reader.read_from(1).error.is_some());
    }

    #[test]
    fn sync_with_no_dirty_data_is_a_noop() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        writer.sync().unwrap();
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer.sync().unwrap();
        let ops = fs.ops();
        writer.sync().unwrap();
        assert_eq!(fs.ops(), ops);
    }

    fn batch_with_header(
        stored_len: u32,
        raw_len: u32,
        encoding: u8,
        record_count: u32,
        crc: u32,
        body: &[u8],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&BATCH_MAGIC);
        out.extend_from_slice(&stored_len.to_le_bytes());
        out.extend_from_slice(&raw_len.to_le_bytes());
        out.push(encoding);
        out.extend_from_slice(&record_count.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(body);
        out
    }

    fn segment_with_batch_bytes(seq: u64, first_lsn: Lsn, batch: &[u8]) -> Vec<u8> {
        let mut out = encode_segment_header(seq, first_lsn);
        out.extend_from_slice(batch);
        out
    }

    #[test]
    fn split_and_decode_reject_truncated_structures() {
        let mut codec = RecordCodec::new();
        let bytes = segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never);
        // A partial batch header at the end of a segment.
        let mut partial = bytes.clone();
        partial.extend_from_slice(&[0u8; 3]);
        assert!(matches!(
            split_segment(&partial, 0).unwrap_err(),
            WalError::Corrupt { reason, .. } if reason.contains("truncated batch header")
        ));
        // A partial segment header.
        assert!(matches!(
            decode_segment(&bytes[..SEGMENT_HEADER_LEN - 1], 0).unwrap_err(),
            WalError::BadSegmentHeader { reason, .. } if reason.contains("truncated header")
        ));
        assert!(matches!(
            split_segment(&bytes[..SEGMENT_HEADER_LEN - 1], 0).unwrap_err(),
            WalError::BadSegmentHeader { reason, .. } if reason.contains("truncated header")
        ));
    }

    #[cfg(unix)]
    #[test]
    fn scan_ignores_non_utf8_segment_names() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;
        let fs = FaultFs::new();
        let dir = p("/wal");
        fs.create_dir_all(&dir).unwrap();
        let name = OsString::from_vec(vec![0xff, b'.', b'l', b'o', b'g']);
        fs.write(&dir.join(name), b"ignored").unwrap();
        let (_, info) = open_reader(&fs);
        assert!(info.segments.is_empty());
    }

    #[test]
    fn split_rejects_bad_batch_headers() {
        // Empty batch.
        let empty = batch_with_header(0, 0, 0, 0, 0, &[]);
        let bytes = segment_with_batch_bytes(0, 1, &empty);
        assert!(matches!(
            split_segment(&bytes, 0).unwrap_err(),
            WalError::Corrupt { reason, .. } if reason.contains("empty batch")
        ));

        // Batch larger than the sanity bound.
        let huge = batch_with_header((MAX_BATCH_BYTES + 1) as u32, 1, 0, 1, 0, &[]);
        let bytes = segment_with_batch_bytes(0, 1, &huge);
        assert!(matches!(
            split_segment(&bytes, 0).unwrap_err(),
            WalError::Corrupt { reason, .. } if reason.contains("size limit")
        ));

        // Raw body whose stored/raw lengths disagree.
        let mut codec = RecordCodec::new();
        let frame = sheet_frame(&mut codec, 1);
        let body = &frame[..frame.len() - 1];
        let mismatch = batch_with_header(
            u32::try_from(body.len()).unwrap(),
            u32::try_from(body.len() + 1).unwrap(),
            0,
            1,
            crc32c::crc32c(body),
            body,
        );
        let bytes = segment_with_batch_bytes(0, 1, &mismatch);
        assert!(matches!(
            split_segment(&bytes, 0).unwrap_err(),
            WalError::Corrupt { reason, .. } if reason.contains("decoded")
        ));
    }

    #[test]
    fn walk_rejects_trailing_and_truncated_records_inside_a_complete_batch() {
        let truncated = batch_with_header(10, 10, 0, 1, crc32c::crc32c(&[0u8; 10]), &[0u8; 10]);
        let mut valid = RecordCodec::new();
        let after = encode_batch(&sheet_frame(&mut valid, 2), Compression::Never, 3).unwrap();
        let mut bytes = segment_with_batch_bytes(0, 1, &truncated);
        bytes.extend_from_slice(&after);
        let fs = FaultFs::new();
        install(&fs, &[(0, bytes)]);
        assert!(matches!(
            open_reader(&fs).0.read_all().error,
            Some(WalError::Corrupt { reason, .. }) if reason.contains("truncated record frame")
        ));

        let mut codec = RecordCodec::new();
        let first = sheet_frame(&mut codec, 1);
        let second = sheet_frame(&mut codec, 2);
        let body = [first, second].concat();
        let trailing = batch_with_header(
            u32::try_from(body.len()).unwrap(),
            u32::try_from(body.len()).unwrap(),
            0,
            1,
            crc32c::crc32c(&body),
            &body,
        );
        let mut valid = RecordCodec::new();
        let after = encode_batch(&sheet_frame(&mut valid, 4), Compression::Never, 3).unwrap();
        let mut bytes = segment_with_batch_bytes(0, 1, &trailing);
        bytes.extend_from_slice(&after);
        let fs = FaultFs::new();
        install(&fs, &[(0, bytes)]);
        assert!(matches!(
            open_reader(&fs).0.read_all().error,
            Some(WalError::Corrupt { reason, .. }) if reason.contains("trailing bytes")
        ));
    }

    #[test]
    fn encode_batch_rejects_empty_and_malformed_bodies() {
        assert!(matches!(
            encode_batch(&[], Compression::Never, 3).unwrap_err(),
            WalError::EmptyBatch
        ));
        assert!(matches!(
            encode_batch(&[0u8; 10], Compression::Never, 3).unwrap_err(),
            WalError::BatchEncode(_)
        ));
    }

    #[test]
    fn record_count_limit_and_rejected_batches_restore_state() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        // Format 1.0 frames a u32 record count; the earlier u16 layout never
        // shipped. A 65536-record batch encodes, appends, and decodes.
        let records: Vec<Record> = (0..=u16::MAX)
            .map(|_| Record::TxnCommit {
                txn: 0,
                drift: Vec::new(),
            })
            .collect();
        writer.append_batch(&records).unwrap();
        writer.sync().unwrap();
        let read = open_reader(&fs).0.read_all().into_result().unwrap();
        assert_eq!(read.len() as u64, u16::MAX as u64 + 1);

        // A batch over the write cap is refused before any byte is written;
        // the codec state and the next Lsn are restored.
        let fs = FaultFs::new();
        let opts = WalOptions {
            max_batch_bytes: 8,
            ..WalOptions::default()
        };
        let (mut writer, _) = open_writer(&fs, opts);
        let lsn = writer.next_lsn();
        let err = writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap_err();
        assert!(matches!(err, WalError::BatchTooLarge { .. }));
        assert_eq!(writer.next_lsn(), lsn);
        // The refused batch wrote nothing: reopening under the default cap
        // continues at the same Lsn with intact codec state.
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let lsn = writer.next_lsn();
        assert_eq!(lsn, 1);
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer.sync().unwrap();
        assert_eq!(open_reader(&fs).0.read_all().records.len(), 1);
    }

    #[test]
    fn header_validation_branches() {
        // Bad magic.
        let fs = FaultFs::new();
        let mut bytes = segment(0, 1, &[], Compression::Never);
        bytes[0] = b'X';
        install(&fs, &[(0, bytes)]);
        assert!(matches!(
            open_reader(&fs).0.read_all().error,
            Some(WalError::BadSegmentHeader { .. })
        ));

        // First Lsn 0.
        let fs = FaultFs::new();
        let mut bytes = segment(0, 1, &[], Compression::Never);
        bytes[18..26].copy_from_slice(&0u64.to_le_bytes());
        let crc = crc32c::crc32c(&bytes[..26]);
        bytes[26..30].copy_from_slice(&crc.to_le_bytes());
        install(&fs, &[(0, bytes)]);
        assert!(matches!(
            open_reader(&fs).0.read_all().error,
            Some(WalError::BadSegmentHeader { reason, .. }) if reason.contains("first lsn")
        ));

        // A non-last segment shorter than its header.
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        install(
            &fs,
            &[
                (0, b"SHEAF".to_vec()),
                (
                    1,
                    segment(1, 1, &[sheet_frame(&mut codec, 1)], Compression::Never),
                ),
            ],
        );
        Highwater::initialize(Arc::new(fs.clone()), &p("/wal"), FIRST_LSN).unwrap();
        assert!(matches!(
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err(),
            WalError::BadSegmentHeader { .. }
        ));

        // A non-last segment with a truncated batch header.
        let fs = FaultFs::new();
        let mut short = encode_segment_header(0, 1);
        short.extend_from_slice(b"SHFB");
        install(
            &fs,
            &[(0, short), (1, segment(1, 1, &[], Compression::Never))],
        );
        assert!(matches!(
            open_reader(&fs).0.read_all().error,
            Some(WalError::Corrupt { reason, .. }) if reason.contains("truncated batch header")
        ));
    }

    #[test]
    fn read_errors_after_open_are_reported() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        install(
            &fs,
            &[(
                0,
                segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never),
            )],
        );
        let (reader, _) = open_reader(&fs);
        assert_eq!(reader.info().records, 1);
        fs.remove_file(&segment_path(&p("/wal"), 0)).unwrap();
        assert!(matches!(reader.read_all().error, Some(WalError::Io(_))));

        // A `.log` entry that is not a readable file surfaces as a scan error.
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/wal")).unwrap();
        fs.create_dir_all(&segment_path(&p("/wal"), 0)).unwrap();
        let (reader, _) = open_reader(&fs);
        assert!(reader.scan_error().is_some());
        assert!(reader.read_all().error.is_some());
    }

    #[test]
    fn sync_failures_poison_the_writer() {
        // Segment durable publication failure during initial segment creation.
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let lsn = writer.next_lsn();
        fs.set_fault(Some(Fault::ErrorAt(fs.ops() + 3)));
        assert!(matches!(
            writer.append_batch(&[Record::Sheet(sheet(lsn, 1))]),
            Err(WalError::Io(_))
        ));
        assert!(matches!(writer.sync(), Err(WalError::Poisoned)));

        // File fsync failure during sync().
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        fs.set_fault(Some(Fault::ErrorAt(fs.ops() + 1)));
        assert!(matches!(writer.sync(), Err(WalError::Io(_))));
        assert!(matches!(writer.sync(), Err(WalError::Poisoned)));

        // Watermark sync failure after segment fsync and watermark pwrite.
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        fs.set_fault(Some(Fault::ErrorAt(fs.ops() + 3)));
        assert!(matches!(writer.sync(), Err(WalError::Highwater(_))));
        assert!(matches!(writer.sync(), Err(WalError::Poisoned)));
    }

    #[test]
    fn writer_open_resumes_codec_state_and_lsn() {
        let fs = FaultFs::new();
        {
            let (mut writer, _) = open_writer(&fs, WalOptions::default());
            let lsn = writer.next_lsn();
            writer
                .append_batch(&[Record::Sheet(sheet(lsn, 1))])
                .unwrap();
            writer.sync().unwrap();
        }
        let (mut writer, report) = open_writer(&fs, WalOptions::default());
        assert_eq!(report.info.next_lsn, 2);
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer.sync().unwrap();
        let records = open_reader(&fs).0.read_all().into_result().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].lsn, 2);
    }

    #[test]
    fn published_delta_tracks_append_then_publish() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        // An append alone never publishes: the delta stays empty until sync.
        let lsn1 = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn1, 1))])
            .unwrap();
        assert!(writer.take_published_records().is_empty());
        writer.sync().unwrap();
        let delta = writer.take_published_records();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].lsn, lsn1);
        assert_eq!(delta[0].record, Record::Sheet(sheet(lsn1, 1)));
        // Draining moves the delta out: the next drain is empty until the
        // next append+publish.
        assert!(writer.take_published_records().is_empty());

        // Two appends publish together with one barrier; the delta covers both.
        let lsn2 = writer.next_lsn();
        let lsn3 = lsn2 + 1;
        writer
            .append_batch(&[Record::Sheet(sheet(lsn2, 2))])
            .unwrap();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn3, 3))])
            .unwrap();
        assert!(writer.take_published_records().is_empty());
        writer.sync().unwrap();
        let delta = writer.take_published_records();
        assert_eq!(
            delta.iter().map(|entry| entry.lsn).collect::<Vec<_>>(),
            vec![lsn2, lsn3]
        );
    }

    #[test]
    fn refused_appends_never_enter_the_delta() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        // A declared-Lsn mismatch is refused before anything is written.
        let err = writer
            .append_batch(&[Record::Sheet(sheet(99, 1))])
            .unwrap_err();
        assert!(matches!(err, WalError::SheetIdMismatch { .. }));
        assert!(writer.take_published_records().is_empty());
        // A valid append followed by a refused one stages only the valid one.
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        writer
            .append_batch(&[Record::Sheet(sheet(500, 2))])
            .unwrap_err();
        writer.sync().unwrap();
        assert_eq!(writer.take_published_records().len(), 1);
    }

    #[test]
    fn acknowledgement_failure_poisons_and_withholds_the_delta() {
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(&fs, WalOptions::default());
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 1))])
            .unwrap();
        // Fail the HIGHWATER pwrite inside the acknowledgement step: sync's
        // mutating calls are segment fsync, watermark pwrite, watermark fsync.
        fs.set_fault(Some(Fault::ErrorAt(fs.ops() + 2)));
        assert!(matches!(writer.sync(), Err(WalError::Highwater(_))));
        // Publication is uncertain: the writer refuses further appends and
        // the unacknowledged records never join the delta.
        assert!(matches!(writer.sync(), Err(WalError::Poisoned)));
        let next = writer.next_lsn();
        assert!(matches!(
            writer.append_batch(&[Record::Sheet(sheet(next, 2))]),
            Err(WalError::Poisoned)
        ));
        assert!(writer.take_published_records().is_empty());
    }

    #[test]
    fn adopted_rows_never_enter_the_published_delta() {
        let fs = FaultFs::new();
        {
            // Append without publishing, then "lose power": the frames are
            // valid but unacknowledged.
            let (mut writer, _) = open_writer(&fs, WalOptions::default());
            let lsn = writer.next_lsn();
            writer
                .append_batch(&[Record::Sheet(sheet(lsn, 1))])
                .unwrap();
        }
        let (mut writer, report) = open_writer(&fs, WalOptions::default());
        assert_eq!(report.unacknowledged.len(), 1);
        // The delta starts empty for every writer instance.
        assert!(writer.take_published_records().is_empty());
        writer.adopt().unwrap();
        // Adoption republishes pre-existing rows; they are never tracked,
        // so a caller whose open cache already holds them sees no duplicates.
        assert!(writer.take_published_records().is_empty());
        // New appends after adoption publish into the delta as usual.
        let lsn = writer.next_lsn();
        writer
            .append_batch(&[Record::Sheet(sheet(lsn, 2))])
            .unwrap();
        writer.sync().unwrap();
        assert_eq!(writer.take_published_records().len(), 1);
    }

    #[test]
    fn discard_resets_the_delta() {
        let fs = FaultFs::new();
        {
            let (mut writer, _) = open_writer(&fs, WalOptions::default());
            let lsn = writer.next_lsn();
            writer
                .append_batch(&[Record::Sheet(sheet(lsn, 1))])
                .unwrap();
        }
        let (mut writer, report) = open_writer(&fs, WalOptions::default());
        assert_eq!(report.unacknowledged.len(), 1);
        writer.discard_unacknowledged().unwrap();
        assert!(writer.take_published_records().is_empty());
        // The discarded frames are gone: the next Lsn rewinds to the
        // watermark boundary.
        assert_eq!(writer.next_lsn(), FIRST_LSN);
    }

    #[test]
    fn segments_without_a_watermark_latch_and_refuse() {
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        install(
            &fs,
            &[(
                0,
                segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never),
            )],
        );
        // Segments exist but HIGHWATER was never enrolled: the acknowledged
        // boundary cannot be proven — fail closed and latch before the
        // active log is touched.
        let err =
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err();
        assert!(matches!(err, WalError::MissingWatermark));
        assert!(fs.exists(&p("/wal/REPAIR_REQUIRED")));
        // The read-only reader still works: it reports the missing
        // watermark without modifying anything.
        let (reader, _) = open_reader(&fs);
        assert!(reader.info().watermark.is_none());
        let acknowledged = reader.read_acknowledged();
        assert!(acknowledged.records.is_empty());
        assert!(matches!(acknowledged.error, Some(WalError::MissingWatermark)));
        assert_eq!(reader.read_all().records.len(), 1);
    }

    #[test]
    fn damaged_watermark_latches_and_refuse() {
        // Corrupt one slot: damage to ANY slot fails closed, even with a
        // clean EOF and a valid sibling slot.
        let fs = FaultFs::new();
        let mut codec = RecordCodec::new();
        install(
            &fs,
            &[(
                0,
                segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never),
            )],
        );
        let hw = p("/wal/HIGHWATER");
        let mut bytes = vec![0u8; 2 * HW_SLOT_LEN as usize];
        bytes[..8].copy_from_slice(b"SHEAFHW1");
        fs.write(&hw, &bytes).unwrap();
        let err =
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err();
        assert!(matches!(err, WalError::WatermarkDamaged { .. }));
        assert!(fs.exists(&p("/wal/REPAIR_REQUIRED")));

        let (reader, _) = open_reader(&fs);
        let acknowledged = reader.read_acknowledged();
        assert!(acknowledged.records.is_empty());
        assert!(matches!(acknowledged.error, Some(WalError::WatermarkDamaged { .. })));

        // A truncated watermark file is damage too.
        let fs = FaultFs::new();
        install(
            &fs,
            &[(
                0,
                segment(0, 1, &[sheet_frame(&mut codec, 1)], Compression::Never),
            )],
        );
        fs.write(&hw, &[0u8; HW_SLOT_LEN as usize]).unwrap();
        let err =
            WalWriter::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap_err();
        assert!(matches!(err, WalError::WatermarkDamaged { .. }));
        assert!(fs.exists(&p("/wal/REPAIR_REQUIRED")));
    }

    /// A repaired-style generation: the WAL's first record lands at the
    /// generation's validated `suffix_start_lsn`, far above FIRST_LSN. The
    /// writer and reader floored at that Lsn read the whole suffix stream;
    /// a reader defaulted to FIRST_LSN never infers the start from the first
    /// frame — it reports the gap and reads nothing.
    #[test]
    fn open_at_floors_the_scan_at_the_generation_suffix() {
        const SUFFIX: Lsn = 65544;
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/wal")).unwrap();

        // A fresh generation WAL: empty, floored at the validated suffix.
        let opts = WalOptions {
            max_segment_bytes: 32,
            ..WalOptions::default()
        };
        let (mut writer, report) =
            WalWriter::open_at(Arc::new(fs.clone()), p("/wal"), opts, SUFFIX).unwrap();
        assert_eq!(report.info.next_lsn, SUFFIX);
        let mut records = Vec::new();
        for index in 0..3 {
            let lsn = writer.next_lsn();
            records.push(Record::Sheet(sheet(lsn, 1 + index)));
            writer
                .append_batch(&[records.last().unwrap().clone()])
                .unwrap();
        }
        writer.sync().unwrap();
        drop(writer);

        // Every record landed at its Lsn; each small batch rolled to a fresh
        // segment whose first Lsn continues from the earlier one.
        let (reader, info) =
            WalReader::open_at(Arc::new(fs.clone()), p("/wal"), WalOptions::default(), SUFFIX)
                .unwrap();
        assert_eq!(
            info.segments.len(),
            3,
            "each small batch rolled to a new segment"
        );
        assert_eq!(info.segments[0].first_lsn, SUFFIX);
        assert_eq!(info.segments[1].first_lsn, SUFFIX + 1);
        assert_eq!(info.segments[2].first_lsn, SUFFIX + 2);
        let read = reader.read_all().into_result().unwrap();
        assert_eq!(read.len(), 3);
        for (entry, record) in read.iter().zip(&records) {
            assert_eq!(&entry.record, record);
        }

        // A reader defaulted to FIRST_LSN reports the gap instead of
        // trusting the first frame: nothing is readable.
        let (raw, raw_info) =
            WalReader::open(Arc::new(fs.clone()), p("/wal"), WalOptions::default()).unwrap();
        assert!(matches!(
            raw.scan_error(),
            Some(WalError::LsnGap {
                expected: 1,
                found: SUFFIX
            })
        ));
        assert!(raw_info.segments.is_empty());
        assert!(raw.read_all().records.is_empty());
    }

    #[test]
    fn annotation_frame_sets_skippable_flag_and_skips_unknown_skippable() {
        use crate::record::{AnnotationRecord, AnnotationTarget, RecordKind};

        let ann = AnnotationRecord {
            target: AnnotationTarget::Chapter(1),
            external_ref: Some("ext-1".to_owned()),
            metadata: [("k".to_owned(), "v".to_owned())].into_iter().collect(),
        };

        // 1. Writer stores RecordKind::Annotation with FLAG_SKIPPABLE in the frame header.
        let fs = FaultFs::new();
        let (mut writer, _) = open_writer(
            &fs,
            WalOptions {
                compression: Compression::Never,
                ..WalOptions::default()
            },
        );
        writer
            .append_batch(&[Record::Annotation(ann.clone())])
            .unwrap();
        writer.sync().unwrap();
        drop(writer);

        let seg_bytes = fs.read(&segment_path(&p("/wal"), 0)).unwrap();
        let raw_seg = split_segment(&seg_bytes, 0).unwrap();
        assert_eq!(raw_seg.batches.len(), 1);
        let frame = &raw_seg.batches[0].raw;
        assert!(frame.len() >= RECORD_HEADER_LEN);
        let kind = u16::from_le_bytes([frame[4], frame[5]]);
        let flags = u16::from_le_bytes([frame[6], frame[7]]);
        let lsn = u64::from_le_bytes(frame[8..16].try_into().unwrap());
        assert_eq!(kind, RecordKind::Annotation.code());
        assert_eq!(flags & FLAG_SKIPPABLE, FLAG_SKIPPABLE);
        assert_eq!(lsn, 1);

        // 2. An unknown skippable kind skips cleanly alongside a real Annotation frame.
        let fs2 = FaultFs::new();
        let mut codec = RecordCodec::new();
        let encoded_ann = codec.encode(&Record::Annotation(ann.clone())).unwrap();
        let ann_frame = encode_record_frame(2, &encoded_ann).unwrap();
        let body = [raw_frame(1, 777, FLAG_SKIPPABLE, b"future-meta"), ann_frame].concat();
        install(&fs2, &[(0, segment(0, 1, &[body], Compression::Never))]);
        let (reader, _) = open_reader(&fs2);
        let records = reader.read_all().into_result().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].lsn, 2);
        assert_eq!(records[0].record, Record::Annotation(ann));
    }
}

/// Test-only construction of raw WAL bytes, used by sibling-module tests that
/// need to forge records the writer refuses to produce.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::fs::Fs;

    pub(crate) type TestFrame = (Lsn, u16, u16, Vec<u8>);
    pub(crate) type TestBatch = Vec<TestFrame>;

    pub(crate) fn write_segment(
        fs: &dyn Fs,
        dir: &Path,
        seq: u64,
        first_lsn: Lsn,
        batches: &[TestBatch],
    ) {
        fs.create_dir_all(dir).unwrap();
        let mut bytes = encode_segment_header(seq, first_lsn);
        for batch in batches {
            let mut body = Vec::new();
            for (lsn, kind, flags, payload) in batch {
                body.extend_from_slice(
                    &encode_record_frame(
                        *lsn,
                        &EncodedRecord {
                            kind: *kind,
                            flags: *flags,
                            payload: payload.clone(),
                        },
                    )
                    .unwrap(),
                );
            }
            bytes.extend_from_slice(&encode_batch(&body, Compression::Never, 3).unwrap());
        }
        fs.write(&segment_path(dir, seq), &bytes).unwrap();
    }
}
