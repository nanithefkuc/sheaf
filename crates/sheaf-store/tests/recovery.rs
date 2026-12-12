//! Torn-tail and watermark recovery at every byte offset (design §6.1,
//! §10.1 #11).
//!
//! The `wal/HIGHWATER` two-slot watermark is the acknowledged boundary. The
//! bounded publication model it enforces:
//!
//! * Framing damage *past* the acknowledged region in the last segment is
//!   clearly torn: the writer quarantines the cut bytes, truncates them away,
//!   and continues from the recovered Lsn. Complete valid frames past the
//!   watermark are adoption candidates, never silently dropped.
//! * Framing damage *at or before* the acknowledged region is ambiguous — the
//!   watermark proved those frames were acknowledged, so their loss cannot be
//!   classified. The writer fails closed: it writes the `REPAIR_REQUIRED`
//!   latch before the active log is touched and leaves every byte in place.
//! * Segments without a watermark, or a damaged watermark slot, fail closed
//!   the same way; there is no ID reuse above the durable reservation.
//! * A reader never modifies anything and never latches: it reports the tail,
//!   the scan error, and the watermark state read-only.

use std::path::PathBuf;
use std::sync::Arc;

use sheaf_core::mask::Mask;
use sheaf_core::sheet::{Sheet, SheetFlags, SheetPayload};
use sheaf_store::fs::{FaultFs, Fs};
use sheaf_store::highwater::{Highwater, Watermark};
use sheaf_store::record::Record;
use sheaf_store::wal::{
    BATCH_HEADER_LEN, REPAIR_REQUIRED, SEGMENT_HEADER_LEN, TornTail, UnackedSpan, WalError,
    WalOptions, WalReader, WalWriter, split_segment,
};

const WAL: &str = "/store/wal";

fn p(path: &str) -> PathBuf {
    PathBuf::from(path)
}

fn segment_path() -> PathBuf {
    p("/store/wal/0000000000000000.log")
}

fn highwater_path() -> PathBuf {
    p("/store/wal/HIGHWATER")
}

fn latch_path() -> PathBuf {
    p(WAL).join(REPAIR_REQUIRED)
}

fn sheet(id: u64) -> Sheet {
    Sheet {
        id,
        file_id: 1,
        parents: Mask::new(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::TextOps(Vec::new()),
    }
}

/// Builds a three-batch WAL whose first `acked` batches are synced (and so
/// acknowledged by `HIGHWATER`), and snapshots the on-disk segment and
/// watermark bytes plus each batch's end offset.
fn build_wal(acked: usize) -> (Vec<u8>, Vec<u8>, Vec<usize>) {
    let fs = FaultFs::new();
    fs.create_dir_all(&p("/store/wal")).unwrap();
    let (mut writer, _) =
        WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
    let mut boundaries = Vec::new();
    for index in 0..3u64 {
        let lsn = writer.next_lsn();
        writer.append_batch(&[Record::Sheet(sheet(lsn))]).unwrap();
        if (index as usize) < acked {
            writer.sync().unwrap();
        }
        let bytes = fs.content(&segment_path()).unwrap();
        let split = split_segment(&bytes, 0).unwrap();
        let last = split.batches.last().expect("one batch appended");
        boundaries.push(last.offset + BATCH_HEADER_LEN + last.stored.len());
    }
    let segment = fs.content(&segment_path()).unwrap();
    let highwater = fs.content(&highwater_path()).unwrap();
    assert_eq!(segment.len(), *boundaries.last().unwrap());
    assert_eq!(highwater.len(), 1024);
    (segment, highwater, boundaries)
}

/// A filesystem holding exactly `segment` and optionally `highwater` bytes.
fn fs_with(segment: &[u8], highwater: Option<&[u8]>) -> FaultFs {
    let fs = FaultFs::new();
    fs.create_dir_all(&p("/store/wal")).unwrap();
    fs.write(&segment_path(), segment).unwrap();
    if let Some(highwater) = highwater {
        fs.write(&highwater_path(), highwater).unwrap();
    }
    fs
}

/// The number of complete batches at or below `cut`.
fn complete_batches(boundaries: &[usize], cut: usize) -> usize {
    boundaries.iter().filter(|end| **end <= cut).count()
}

/// The quarantine file left by a writer-open truncation, with its contents.
fn quarantined(fs: &FaultFs, seq: u64, from: u64) -> Vec<u8> {
    let dir = p(&format!("{WAL}/quarantine"));
    let prefix = format!("{seq}-{from}-");
    let mut found = fs
        .read_dir(&dir)
        .unwrap_or_default()
        .into_iter()
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(&prefix))
        })
        .collect::<Vec<_>>();
    assert_eq!(found.len(), 1, "exactly one quarantine file for {prefix}");
    let path = found.pop().unwrap();
    fs.read(&path).unwrap()
}

/// Damage inside the acknowledged region fails closed: the writer latches
/// `REPAIR_REQUIRED` before touching the log, and the reader reports the
/// ambiguous damage without modifying or latching anything.
#[test]
fn damage_inside_the_acked_region_fails_closed() {
    let (segment, highwater, boundaries) = build_wal(1);
    let full = segment.len();
    let acked_end = boundaries[0];

    // Cuts that lose acknowledged bytes: a partial header, or a partial
    // batch 1. (`cut == SEGMENT_HEADER_LEN` is the clean no-batch case, and
    // cuts at/after the acked boundary are covered below.)
    let mut ambiguous = Vec::new();
    ambiguous.extend(0..SEGMENT_HEADER_LEN);
    ambiguous.push(SEGMENT_HEADER_LEN + 1);
    ambiguous.extend((SEGMENT_HEADER_LEN + 1)..acked_end);
    for cut in ambiguous {
        assert!(cut <= full, "cut {cut} inside the segment");
        let fs = fs_with(&segment[..cut], Some(&highwater));

        // The reader reports the ambiguity and changes nothing.
        let (reader, info) =
            WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
        assert!(
            matches!(reader.scan_error(), Some(WalError::AmbiguousDamage { .. })),
            "cut {cut}: reader must report ambiguous damage, got {:?}",
            reader.scan_error()
        );
        assert!(info.tail.is_none());
        assert!(!fs.exists(&latch_path()), "cut {cut}: the reader never latches");
        assert_eq!(
            fs.content(&segment_path()).unwrap(),
            segment[..cut].to_vec(),
            "cut {cut}: the reader modified the segment"
        );

        // The writer fails closed and latches before touching the log.
        let err = WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default())
            .expect_err("acked-region damage must fail closed");
        assert!(
            matches!(err, WalError::AmbiguousDamage { .. }),
            "cut {cut}: {err:?}"
        );
        assert!(fs.exists(&latch_path()), "cut {cut}: REPAIR_REQUIRED latch");
        assert_eq!(
            fs.read(&latch_path()).unwrap(),
            err.to_string().as_bytes(),
            "cut {cut}: the latch names the failure"
        );
        assert_eq!(
            fs.content(&segment_path()).unwrap(),
            segment[..cut].to_vec(),
            "cut {cut}: the active log was touched before repair"
        );
    }

    // A complete header with no batches is a clean EOF, not damage: the
    // watermark's acknowledged boundary still reserves the next Lsn.
    let fs = fs_with(&segment[..SEGMENT_HEADER_LEN], Some(&highwater));
    let (writer, report) =
        WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
    assert_eq!(report.info.records, 0);
    assert_eq!(report.info.next_lsn, 2, "the acked Lsn is never reused");
    assert!(report.truncation.is_none());
    assert!(report.unacknowledged.is_empty());
    assert!(!fs.exists(&latch_path()));
    drop(writer);

    // The all-zero last segment a ZeroFill crash can leave is damage exactly
    // when frames were acknowledged there.
    let zeroed = vec![0u8; full];
    let fs = fs_with(&zeroed, Some(&highwater));
    let err = WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default())
        .expect_err("zero-filled acked region is ambiguous");
    assert!(matches!(err, WalError::AmbiguousDamage { .. }), "{err:?}");
    assert!(fs.exists(&latch_path()));
}

/// Segments without a watermark, or with a damaged watermark slot, fail
/// closed; the read-only path reports the state without latching.
#[test]
fn missing_or_damaged_watermark_fails_closed() {
    let (segment, highwater, _) = build_wal(1);
    // Segments but no HIGHWATER: the acknowledged boundary cannot be proven.
    let fs = fs_with(&segment, None);
    let err = WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default())
        .expect_err("missing watermark must fail closed");
    assert!(matches!(err, WalError::MissingWatermark), "{err:?}");
    assert!(fs.exists(&latch_path()));
    assert_eq!(fs.content(&segment_path()).unwrap(), segment);
    assert!(!fs.exists(&highwater_path()), "the writer never invents one");

    // The reader still classifies every frame as unacknowledged, read-only.
    let fs = fs_with(&segment, None);
    let (reader, info) =
        WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
    assert!(info.watermark.is_none());
    assert!(!info.watermark_damaged);
    assert_eq!(info.records, 3);
    assert_eq!(
        info.unacknowledged.len(),
        3,
        "without a watermark every frame is an adoption candidate"
    );
    assert_eq!(reader.read_all().into_result().unwrap().len(), 3);
    assert!(!fs.exists(&latch_path()), "the reader never latches");
    assert_eq!(fs.content(&segment_path()).unwrap(), segment);

    // Each damaged HIGHWATER shape fails the writable open closed.
    let mut damaged = highwater.clone();
    damaged[48] ^= 0xff; // slot 0 CRC
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("slot 0 CRC", damaged.clone()),
        ("slot 1 CRC", {
            let mut bytes = highwater.clone();
            bytes[512 + 48] ^= 0xff;
            bytes
        }),
        ("non-zero padding", {
            let mut bytes = highwater.clone();
            bytes[60] = 1;
            bytes
        }),
        ("short file", highwater[..512].to_vec()),
    ];
    for (name, bytes) in cases {
        let fs = fs_with(&segment, Some(&bytes));
        let err = WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default())
            .expect_err("damaged watermark must fail closed");
        assert!(
            matches!(err, WalError::WatermarkDamaged { .. }),
            "{name}: {err:?}"
        );
        assert!(fs.exists(&latch_path()), "{name}: latch");
        assert_eq!(fs.content(&segment_path()).unwrap(), segment, "{name}");

        let fs = fs_with(&segment, Some(&bytes));
        let (reader, info) =
            WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
        assert!(info.watermark_damaged, "{name}: reader reports damage");
        assert!(info.watermark.is_none(), "{name}");
        assert_eq!(reader.read_all().into_result().unwrap().len(), 3, "{name}");
        assert!(!fs.exists(&latch_path()), "{name}: the reader never latches");
        assert_eq!(fs.content(&segment_path()).unwrap(), segment, "{name}");
    }

    // A durable watermark that reads back valid keeps working.
    let fs = fs_with(&segment, Some(&highwater));
    match Highwater::open(Arc::new(fs.clone()), &p(WAL)).unwrap() {
        Watermark::Open(hw) => assert_eq!(hw.slot().acked_last_lsn, 1),
        Watermark::Absent | Watermark::Damaged { .. } => {
            panic!("expected a valid watermark")
        }
    }
}

/// A torn tail past the acknowledged boundary is quarantined, truncated, and
/// the writer continues from the recovered Lsn; complete frames past the
/// watermark are adoption candidates and are never lost silently.
#[test]
fn repair_at_every_byte_offset_past_the_ack_boundary() {
    let (segment, highwater, boundaries) = build_wal(1);
    let full = segment.len();
    let (acked_end, _second_end) = (boundaries[0], boundaries[1]);

    for cut in 0..=full {
        let complete = complete_batches(&boundaries, cut);
        let fs = fs_with(&segment[..cut], Some(&highwater));

        // -- The reader reports and never modifies. ------------------------
        let (reader, info) =
            WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
        let ambiguous = cut < acked_end && cut != SEGMENT_HEADER_LEN;
        if ambiguous {
            assert!(reader.scan_error().is_some(), "cut {cut}");
        } else {
            assert!(reader.scan_error().is_none(), "cut {cut}");
            assert_eq!(info.records as usize, complete, "cut {cut}");
            let at_boundary =
                cut == SEGMENT_HEADER_LEN || boundaries.contains(&cut);
            match &info.tail {
                None => assert!(at_boundary || cut == full, "cut {cut}"),
                Some(TornTail {
                    segment_seq,
                    file_bytes,
                    valid_bytes,
                }) => {
                    assert_eq!(*segment_seq, 0);
                    assert_eq!(*file_bytes, cut as u64);
                    assert_eq!(
                        *valid_bytes,
                        boundaries[complete - 1] as u64,
                        "cut {cut}"
                    );
                }
            }
            // Complete frames past the watermark are listed for adoption.
            let expected_spans = complete.saturating_sub(1);
            assert_eq!(info.unacknowledged.len(), expected_spans, "cut {cut}");
        }
        assert_eq!(
            fs.content(&segment_path()).unwrap(),
            segment[..cut].to_vec(),
            "cut {cut}: the reader modified the segment"
        );

        // -- The writer opens, repairs, and continues. ---------------------
        let opened = WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default());
        if ambiguous {
            assert!(opened.is_err(), "cut {cut}: acked-region damage fails closed");
            assert!(fs.exists(&latch_path()), "cut {cut}");
            continue;
        }
        let (mut writer, report) = opened.unwrap();
        assert!(!fs.exists(&latch_path()), "cut {cut}");
        let torn = cut < full && !boundaries.contains(&cut) && cut > acked_end;
        if torn {
            let truncation = report.truncation.expect("cut {cut}: torn tail reported");
            // The truncation target is the last complete frame, which for
            // cuts past the acked region is the frame before the torn one.
            let valid = boundaries[complete - 1];
            assert_eq!(truncation.segment_seq, 0);
            assert_eq!(truncation.from_bytes, cut as u64);
            assert_eq!(truncation.to_bytes, valid as u64);
            assert_eq!(
                fs.metadata(&segment_path()).unwrap().len,
                valid as u64,
                "cut {cut}"
            );
            assert_eq!(
                quarantined(&fs, 0, valid as u64),
                segment[..cut].to_vec(),
                "cut {cut}: the whole pre-repair file is preserved"
            );
        } else {
            assert!(report.truncation.is_none(), "cut {cut}");
        }
        // The watermark reserves the next Lsn: never below the acked one.
        assert_eq!(report.info.next_lsn, complete.max(1) as u64 + 1, "cut {cut}");

        // A header-only file while the watermark acknowledges batch 1 is an
        // acked hole: the acked frame is missing. The reservation is still
        // honoured (the next Lsn is never reused), but the gap is ambiguous
        // damage on read, so the log is not safely continuable.
        if cut == SEGMENT_HEADER_LEN {
            let lsn = writer.next_lsn();
            assert_eq!(lsn, 2);
            writer.append_batch(&[Record::Sheet(sheet(lsn))]).unwrap();
            writer.sync().unwrap();
            let (reader, _) =
                WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
            let outcome = reader.read_all();
            assert!(
                matches!(outcome.error, Some(WalError::AmbiguousDamage { .. })),
                "cut {cut}: the acked gap fails closed on read, got {:?}",
                outcome.error
            );
            continue;
        }

        // Valid frames past the watermark are adopted, then appending
        // continues contiguously from the writer's next Lsn.
        let unacked = report.unacknowledged.len();
        assert_eq!(unacked, complete.saturating_sub(1), "cut {cut}");
        if unacked > 0 {
            writer.adopt().unwrap();
            assert!(writer.unacknowledged().is_empty());
            assert_eq!(
                writer.watermark().acked_last_lsn,
                complete as u64,
                "cut {cut}: adoption acknowledges the adopted frames"
            );
        }
        let lsn = writer.next_lsn();
        writer.append_batch(&[Record::Sheet(sheet(lsn))]).unwrap();
        writer.sync().unwrap();
        let (reader, _) =
            WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
        let records = reader.read_all().into_result().unwrap();
        assert_eq!(records.len(), complete + 1, "cut {cut}");
        assert_eq!(
            records.iter().map(|entry| entry.lsn).collect::<Vec<_>>(),
            (1..=complete as u64 + 1).collect::<Vec<_>>(),
            "cut {cut}: contiguous Lsns after repair"
        );
        assert_eq!(records.last().unwrap().lsn, lsn);
    }
}

/// With nothing acknowledged, every framing damage is a clearly torn tail,
/// and every complete frame is an adoption candidate: nothing acked is ever
/// lost, and discarding is safe because nothing depended on the frames.
#[test]
fn repair_at_every_byte_offset_with_nothing_acked() {
    let (segment, highwater, boundaries) = build_wal(0);
    let full = segment.len();

    for cut in 0..=full {
        let complete = complete_batches(&boundaries, cut);
        let fs = fs_with(&segment[..cut], Some(&highwater));

        // Reader: clean classification everywhere, never modifying.
        let (reader, info) =
            WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
        assert!(reader.scan_error().is_none(), "cut {cut}");
        assert_eq!(info.records as usize, complete, "cut {cut}");
        assert_eq!(info.unacknowledged.len(), complete, "cut {cut}");
        let at_boundary = cut == SEGMENT_HEADER_LEN || boundaries.contains(&cut);
        if !at_boundary && cut != full {
            assert!(info.tail.is_some(), "cut {cut}");
        } else {
            assert!(info.tail.is_none(), "cut {cut}");
        }
        assert_eq!(
            fs.content(&segment_path()).unwrap(),
            segment[..cut].to_vec(),
            "cut {cut}"
        );

        // Writer: quarantine + truncate past the last complete frame, then
        // adopt the surviving frames and continue contiguously.
        let (mut writer, report) =
            WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
        assert!(!fs.exists(&latch_path()), "cut {cut}");
        let torn = !at_boundary && cut != full;
        if torn {
            let truncation = report.truncation.expect("cut {cut}");
            let valid = if complete == 0 {
                // A partial header is a whole-file torn tail; a complete
                // header with no batches truncates to the header itself.
                if cut < SEGMENT_HEADER_LEN {
                    0
                } else {
                    SEGMENT_HEADER_LEN
                }
            } else {
                boundaries[complete - 1]
            };
            assert_eq!(truncation.from_bytes, cut as u64);
            assert_eq!(truncation.to_bytes, valid as u64);
            if cut < SEGMENT_HEADER_LEN {
                assert!(!fs.exists(&segment_path()), "cut {cut}: partial header removed");
            } else {
                assert_eq!(
                    fs.metadata(&segment_path()).unwrap().len,
                    valid as u64,
                    "cut {cut}"
                );
                assert_eq!(
                    quarantined(&fs, 0, valid as u64),
                    segment[..cut].to_vec(),
                    "cut {cut}: the whole pre-repair file is preserved"
                );
            }
        } else {
            assert!(report.truncation.is_none(), "cut {cut}");
        }
        assert_eq!(report.info.next_lsn, complete as u64 + 1, "cut {cut}");
        assert_eq!(report.unacknowledged.len(), complete, "cut {cut}");

        writer.adopt().unwrap();
        assert_eq!(writer.watermark().acked_last_lsn, complete as u64, "cut {cut}");
        let lsn = writer.next_lsn();
        assert_eq!(lsn, complete as u64 + 1, "cut {cut}");
        writer.append_batch(&[Record::Sheet(sheet(lsn))]).unwrap();
        writer.sync().unwrap();
        let (reader, _) =
            WalReader::open(Arc::new(fs), p(WAL), WalOptions::default()).unwrap();
        let records = reader.read_all().into_result().unwrap();
        assert_eq!(records.len(), complete + 1, "cut {cut}");
        assert_eq!(
            records.iter().map(|entry| entry.lsn).collect::<Vec<_>>(),
            (1..=complete as u64 + 1).collect::<Vec<_>>(),
            "cut {cut}: adopted frames plus the new one"
        );
    }
}

/// Adoption re-publishes the durability barrier over the valid unacknowledged
/// frames; discarding truncates them back to the acknowledged boundary.
#[test]
fn unacknowledged_frames_are_adopted_or_discarded() {
    let (segment, highwater, boundaries) = build_wal(1);
    let (acked_end, _second_end, third_end) = (boundaries[0], boundaries[1], boundaries[2]);

    // Full segment: batches 2 and 3 are complete but unacknowledged.
    let fs = fs_with(&segment, Some(&highwater));
    let (mut writer, report) =
        WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
    assert!(report.truncation.is_none());
    assert_eq!(report.unacknowledged.len(), 2);
    let lsns: Vec<u64> = report
        .unacknowledged
        .iter()
        .flat_map(|batch| batch.records.iter().map(|record| record.declared_lsn().unwrap()))
        .collect();
    assert_eq!(lsns, vec![2, 3], "the decoded candidates carry their Lsns");
    assert_eq!(report.info.unacknowledged, vec![
        UnackedSpan {
            segment_seq: 0,
            first_lsn: 2,
            last_lsn: 2,
            records: 1,
            end_offset: boundaries[1] as u64,
        },
        UnackedSpan {
            segment_seq: 0,
            first_lsn: 3,
            last_lsn: 3,
            records: 1,
            end_offset: third_end as u64,
        },
    ]);

    // Adoption: fsync the segments and advance the watermark past them.
    writer.adopt().unwrap();
    assert!(writer.unacknowledged().is_empty());
    assert_eq!(writer.watermark().acked_last_lsn, 3);
    assert_eq!(writer.watermark().acked_offset, third_end as u64);
    match Highwater::open(Arc::new(fs.clone()), &p(WAL)).unwrap() {
        Watermark::Open(hw) => assert_eq!(hw.slot().acked_last_lsn, 3, "durable"),
        Watermark::Absent | Watermark::Damaged { .. } => {
            panic!("expected a valid watermark")
        }
    }
    let lsn = writer.next_lsn();
    assert_eq!(lsn, 4);
    writer.append_batch(&[Record::Sheet(sheet(lsn))]).unwrap();
    writer.sync().unwrap();
    let (reader, _) =
        WalReader::open(Arc::new(fs), p(WAL), WalOptions::default()).unwrap();
    let records = reader.read_all().into_result().unwrap();
    assert_eq!(records.len(), 4);

    // Discarding: the unacknowledged region truncates back to the acked
    // boundary and the writer continues from there.
    let fs = fs_with(&segment, Some(&highwater));
    let (mut writer, report) =
        WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
    assert_eq!(report.unacknowledged.len(), 2);
    writer.discard_unacknowledged().unwrap();
    assert!(writer.unacknowledged().is_empty());
    assert_eq!(
        fs.metadata(&segment_path()).unwrap().len,
        acked_end as u64,
        "truncated to the acknowledged boundary"
    );
    assert_eq!(writer.next_lsn(), 2, "the next Lsn is the discarded one again");
    assert_eq!(writer.watermark().acked_last_lsn, 1, "the watermark is unchanged");
    let lsn = writer.next_lsn();
    writer.append_batch(&[Record::Sheet(sheet(lsn))]).unwrap();
    writer.sync().unwrap();
    let (reader, _) =
        WalReader::open(Arc::new(fs), p(WAL), WalOptions::default()).unwrap();
    let records = reader.read_all().into_result().unwrap();
    assert_eq!(
        records.iter().map(|entry| entry.lsn).collect::<Vec<_>>(),
        vec![1, 2],
        "nothing acked was lost; the discarded Lsn is reusable"
    );
}

/// A cut exactly at an acknowledged batch boundary needs no repair.
#[test]
fn cut_exactly_at_a_batch_boundary_needs_no_repair() {
    let (segment, highwater, boundaries) = build_wal(1);
    let (first_end, _) = (boundaries[0], boundaries[1]);
    assert!(first_end < segment.len());
    let fs = fs_with(&segment[..first_end], Some(&highwater));
    let (reader, info) =
        WalReader::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
    assert!(info.tail.is_none());
    assert_eq!(reader.read_all().into_result().unwrap().len(), 1);
    let (mut writer, report) =
        WalWriter::open(Arc::new(fs.clone()), p(WAL), WalOptions::default()).unwrap();
    assert!(report.truncation.is_none());
    assert!(report.unacknowledged.is_empty());
    assert_eq!(report.info.next_lsn, 2);
    let lsn = writer.next_lsn();
    writer.append_batch(&[Record::Sheet(sheet(lsn))]).unwrap();
    writer.sync().unwrap();
    let (reader, _) =
        WalReader::open(Arc::new(fs), p(WAL), WalOptions::default()).unwrap();
    assert_eq!(reader.read_all().into_result().unwrap().len(), 2);
}