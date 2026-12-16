//! Store snapshots: `wal/snapshot-<lsn>.bin` (design §3.8.4).
//!
//! A snapshot holds the **complete replay-record state** at its covered Lsn:
//! every WAL record from the start of the authoritative history through
//! `covered_lsn`, encoded with a fresh [`RecordCodec`] so the snapshot is
//! self-decoding (like a segment). Holding the full record stream — rather than
//! a serialized [`Timeline`] — preserves all authoritative history and the
//! pending roots (a `TxnBegin` without its `TxnCommit`, outstanding
//! [`Record::Drift`] observations, and provisional `Consume` records) without
//! demanding core serde support.
//!
//! On top of the record stream a snapshot carries [`SnapshotExtras`]: the
//! committed ingress consumption receipts (which survive generation switches)
//! and, for a recovery snapshot, the repair publication-uncertain interval.
//!
//! # Writing
//!
//! To a temp file, then fsync, rename, and fsync the directory. Only then may
//! segments wholly below its Lsn be deleted (Phase 3 GC). A *quiescent* GC
//! snapshot is taken only at a cut with no pending intent; a *recovery*
//! snapshot (repair only) may be non-quiescent and carries each pending
//! intent's complete recovery state, which the record stream already contains.
//!
//! # Layout
//!
//! ```text
//! 0..8    magic "SHEFSNAP"
//! 8..10   version u16 = 1
//! 10..18  covered_lsn u64
//! 18..26  record_count u64
//! 26..34  records_len u64
//! 34..42  extras_len u64
//! 42..46  crc32c u32 over bytes 0..42 and the records and extras regions
//! 46..    records: record_count record frames (len u32|kind u16|flags u16|lsn u64|crc u32|payload)
//! ..      extras: postcard SnapshotExtras
//! ```

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sheaf_core::ids::Lsn;

use crate::fs::{Fs, PublishMode, ensure_dir_durable, publish_file};
use crate::receipts::IngressReceipt;
use crate::actors::ActorRecord;
use crate::record::{Record, RecordCodec};
use crate::wal::{WalError, WalRecord, encode_record_frame, record_crc, RECORD_HEADER_LEN};

/// Name prefix of a snapshot file inside a generation's `wal/` directory.
pub const SNAPSHOT_PREFIX: &str = "snapshot-";
/// Snapshot file magic.
pub const SNAPSHOT_MAGIC: [u8; 8] = *b"SHEFSNAP";
/// Snapshot layout version.
pub const SNAPSHOT_VERSION: u16 = 1;
/// Bytes in a snapshot header (excluding the records and extras regions).
pub const SNAPSHOT_HEADER_LEN: usize = 8 + 2 + 8 + 8 + 8 + 8 + 4;

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("snapshot i/o: {0}")]
    Io(#[from] io::Error),
    #[error("snapshot {path:?}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
    #[error("snapshot encode: {0}")]
    Encode(#[from] crate::record::RecordError),
    #[error("snapshot wal: {0}")]
    Wal(#[from] crate::wal::WalError),
    #[error("snapshot {path:?}: {reason}")]
    Decode { path: PathBuf, reason: String },
}

impl From<SnapshotError> for WalError {
    fn from(err: SnapshotError) -> WalError {
        match err {
            SnapshotError::Io(err) => WalError::Io(err),
            other => WalError::Corrupt {
                segment: 0,
                offset: 0,
                reason: other.to_string(),
            },
        }
    }
}

/// The non-record state a snapshot carries alongside the record stream.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotExtras {
    /// Committed ingress consumption receipts carried across generation
    /// switches (§8.3). Retained until each entry's unlink and directory
    /// fsync complete; GC never retires the last copy sooner.
    pub receipts: Vec<IngressReceipt>,
    /// The repair publication-uncertain interval `(discarded_from, bound]`
    /// (§6.1), carried in a recovery snapshot and its `Repair` record.
    pub uncertainty: Option<(Lsn, Lsn)>,
    /// The durable actor registry (id→name), so a recovery snapshot replays
    /// with the same mapping the live store had at the cut.
    pub actors: Vec<ActorRecord>,
}

/// A decoded snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The last Lsn whose records this snapshot holds.
    pub covered_lsn: Lsn,
    /// The records from the start of the authoritative history through
    /// `covered_lsn`, in Lsn order.
    pub records: Vec<WalRecord>,
    pub extras: SnapshotExtras,
}

impl Snapshot {
    /// The file name for a snapshot covering `covered_lsn`.
    pub fn file_name(covered_lsn: Lsn) -> String {
        format!("{SNAPSHOT_PREFIX}{covered_lsn:016}.bin")
    }

    /// The path of the snapshot for `covered_lsn` inside `wal_dir`.
    pub fn path(wal_dir: &Path, covered_lsn: Lsn) -> PathBuf {
        wal_dir.join(Snapshot::file_name(covered_lsn))
    }

    /// Writes `records` (the complete replay-record state through
    /// `covered_lsn`) plus `extras` to `wal_dir/snapshot-<lsn>.bin`, durably:
    /// temp file, fsync, rename, directory fsync (§3.8.4).
    pub fn write(
        fs: &Arc<dyn Fs>,
        wal_dir: &Path,
        covered_lsn: Lsn,
        records: &[WalRecord],
        extras: &SnapshotExtras,
    ) -> Result<PathBuf, SnapshotError> {
        ensure_dir_durable(&**fs, wal_dir)?;
        let mut codec = RecordCodec::new();
        let mut records_region = Vec::new();
        for entry in records {
            let encoded = codec.encode(&entry.record)?;
            records_region.extend_from_slice(&encode_record_frame(entry.lsn, &encoded)?);
        }
        let extras_region = postcard::to_allocvec(extras).map_err(|err| SnapshotError::Decode {
            path: wal_dir.to_path_buf(),
            reason: format!("extras encode: {err}"),
        })?;

        let record_count = records.len() as u64;
        let mut header = Vec::with_capacity(SNAPSHOT_HEADER_LEN);
        header.extend_from_slice(&SNAPSHOT_MAGIC);
        header.extend_from_slice(&SNAPSHOT_VERSION.to_le_bytes());
        header.extend_from_slice(&covered_lsn.to_le_bytes());
        header.extend_from_slice(&record_count.to_le_bytes());
        header.extend_from_slice(&(records_region.len() as u64).to_le_bytes());
        header.extend_from_slice(&(extras_region.len() as u64).to_le_bytes());
        // The CRC covers the header plus both regions (the documented
        // layout): a snapshot that does not verify on read is never a valid
        // replay base, so the writer computes the full-region CRC.
        let mut crc = crc32c::crc32c(&header);
        crc = crc32c::crc32c_append(crc, &records_region);
        crc = crc32c::crc32c_append(crc, &extras_region);
        header.extend_from_slice(&crc.to_le_bytes());

        let mut body =
            Vec::with_capacity(header.len() + records_region.len() + extras_region.len());
        body.extend_from_slice(&header);
        body.extend_from_slice(&records_region);
        body.extend_from_slice(&extras_region);

        let path = Snapshot::path(wal_dir, covered_lsn);
        let tmp = wal_dir.join(format!(".{}.tmp", Snapshot::file_name(covered_lsn)));
        fs.write(&tmp, &body)?;
        fs.sync_file(&tmp)?;
        publish_file(&**fs, &tmp, &path, PublishMode::ReplaceOwned)?;
        Ok(path)
    }

    /// Reads and validates a snapshot, decoding its record stream with a fresh
    /// codec. Never modifies anything.
    pub fn read(fs: &Arc<dyn Fs>, path: &Path) -> Result<Snapshot, SnapshotError> {
        let bytes = fs.read(path)?;
        if bytes.len() < SNAPSHOT_HEADER_LEN {
            return Err(SnapshotError::Corrupt {
                path: path.to_path_buf(),
                reason: "truncated header".to_owned(),
            });
        }
        if bytes[..8] != SNAPSHOT_MAGIC {
            return Err(SnapshotError::Corrupt {
                path: path.to_path_buf(),
                reason: "bad magic".to_owned(),
            });
        }
        let version = u16::from_le_bytes(bytes[8..10].try_into().expect("2 bytes"));
        if version != SNAPSHOT_VERSION {
            return Err(SnapshotError::Corrupt {
                path: path.to_path_buf(),
                reason: format!("unsupported version {version}"),
            });
        }
        let covered_lsn = u64::from_le_bytes(bytes[10..18].try_into().expect("8 bytes"));
        let record_count = u64::from_le_bytes(bytes[18..26].try_into().expect("8 bytes"));
        let records_len = u64::from_le_bytes(bytes[26..34].try_into().expect("8 bytes"));
        let extras_len = u64::from_le_bytes(bytes[34..42].try_into().expect("8 bytes"));
        let stored_crc = u32::from_le_bytes(bytes[42..46].try_into().expect("4 bytes"));

        let records_end = SNAPSHOT_HEADER_LEN + records_len as usize;
        let total = records_end + extras_len as usize;
        if bytes.len() != total {
            return Err(SnapshotError::Corrupt {
                path: path.to_path_buf(),
                reason: format!("length {} disagrees with header {total}", bytes.len()),
            });
        }
        // CRC covers the header (excluding the CRC field) plus both regions.
        let mut crc = crc32c::crc32c(&bytes[..42]);
        crc = crc32c::crc32c_append(crc, &bytes[SNAPSHOT_HEADER_LEN..records_end]);
        crc = crc32c::crc32c_append(crc, &bytes[records_end..total]);
        if crc != stored_crc {
            return Err(SnapshotError::Corrupt {
                path: path.to_path_buf(),
                reason: "crc mismatch".to_owned(),
            });
        }

        let mut codec = RecordCodec::new();
        let mut records = Vec::new();
        let mut offset = SNAPSHOT_HEADER_LEN;
        for _ in 0..record_count {
            let (lsn, record) = decode_record_frame(&bytes[offset..], &mut codec, path)?;
            records.push(WalRecord { lsn, record });
            offset += frame_len(&bytes[offset..]);
        }
        if offset != records_end {
            return Err(SnapshotError::Corrupt {
                path: path.to_path_buf(),
                reason: "records region length mismatch".to_owned(),
            });
        }
        let extras: SnapshotExtras = postcard::from_bytes(&bytes[records_end..total])
            .map_err(|err| SnapshotError::Decode {
                path: path.to_path_buf(),
                reason: format!("extras decode: {err}"),
            })?;
        Ok(Snapshot {
            covered_lsn,
            records,
            extras,
        })
    }

    /// Lists every snapshot file in `wal_dir`, sorted by name.
    pub fn list(fs: &Arc<dyn Fs>, wal_dir: &Path) -> Result<Vec<PathBuf>, SnapshotError> {
        let mut out = Vec::new();
        for path in fs.read_dir(wal_dir)? {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if name.starts_with(SNAPSHOT_PREFIX) && name.ends_with(".bin") {
                out.push(path);
            }
        }
        out.sort();
        Ok(out)
    }

    /// The newest valid snapshot at or below `lsn`, if any. A corrupt newest
    /// snapshot is skipped in favour of the next older valid one (§3.8.4:
    /// recovery starts from the newest *valid* snapshot).
    pub fn newest_at_most(
        fs: &Arc<dyn Fs>,
        wal_dir: &Path,
        lsn: Lsn,
    ) -> Result<Option<Snapshot>, SnapshotError> {
        let mut best: Option<Snapshot> = None;
        for path in Snapshot::list(fs, wal_dir)? {
            let Ok(snapshot) = Snapshot::read(fs, &path) else {
                continue;
            };
            if snapshot.covered_lsn <= lsn {
                match &best {
                    Some(current) if current.covered_lsn >= snapshot.covered_lsn => {}
                    _ => best = Some(snapshot),
                }
            }
        }
        Ok(best)
    }
}

/// Decodes one record frame; returns its Lsn and record.
fn decode_record_frame(
    bytes: &[u8],
    codec: &mut RecordCodec,
    path: &Path,
) -> Result<(Lsn, Record), SnapshotError> {
    if bytes.len() < RECORD_HEADER_LEN {
        return Err(SnapshotError::Corrupt {
            path: path.to_path_buf(),
            reason: "truncated record frame".to_owned(),
        });
    }
    let len = u32::from_le_bytes(bytes[0..4].try_into().expect("4 bytes")) as usize;
    let kind = u16::from_le_bytes(bytes[4..6].try_into().expect("2 bytes"));
    let flags = u16::from_le_bytes(bytes[6..8].try_into().expect("2 bytes"));
    let lsn = u64::from_le_bytes(bytes[8..16].try_into().expect("8 bytes"));
    let stored = u32::from_le_bytes(bytes[16..20].try_into().expect("4 bytes"));
    if bytes.len() < RECORD_HEADER_LEN + len {
        return Err(SnapshotError::Corrupt {
            path: path.to_path_buf(),
            reason: "record payload truncated".to_owned(),
        });
    }
    let payload = &bytes[RECORD_HEADER_LEN..RECORD_HEADER_LEN + len];
    let computed = record_crc(len as u32, kind, flags, lsn, payload);
    if computed != stored {
        return Err(SnapshotError::Corrupt {
            path: path.to_path_buf(),
            reason: format!("record frame at lsn {lsn}: crc mismatch"),
        });
    }
    let record = codec
        .decode(kind, flags, payload)
        .map_err(|err| SnapshotError::Decode {
            path: path.to_path_buf(),
            reason: err.to_string(),
        })?
        .ok_or_else(|| SnapshotError::Corrupt {
            path: path.to_path_buf(),
            reason: format!("unknown required record kind {kind}"),
        })?;
    Ok((lsn, record))
}

/// The byte length of the record frame starting at `bytes[0]`.
fn frame_len(bytes: &[u8]) -> usize {
    let len = u32::from_le_bytes(bytes[0..4].try_into().expect("4 bytes")) as usize;
    RECORD_HEADER_LEN + len
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{FaultFs, Fs};
    use crate::record::Record;
    use sheaf_core::dirop::RelPath;
    use std::path::PathBuf;
    use std::sync::Arc;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    /// The written snapshot verifies on read: the CRC covers the header plus
    /// both regions, so a repair's recovery snapshot is a valid replay base
    /// — never silently skipped as corrupt by `newest_at_most`.
    #[test]
    fn written_snapshots_verify_with_full_region_crc() {
        let fs: Arc<dyn Fs> = Arc::new(FaultFs::new());
        fs.create_dir_all(&p("/wal")).unwrap();
        let records = vec![
            WalRecord {
                lsn: 1,
                record: Record::TxnCommit {
                    txn: 1,
                    drift: Vec::new(),
                },
            },
            WalRecord {
                lsn: 2,
                record: Record::TxnCommit {
                    txn: 1,
                    drift: vec![RelPath::new("a.txt").unwrap()],
                },
            },
        ];
        let extras = SnapshotExtras {
            receipts: Vec::new(),
            uncertainty: Some((1, 10)),
            actors: Vec::new(),
        };
        Snapshot::write(&fs, &p("/wal"), 2, &records, &extras).unwrap();
        let read = Snapshot::newest_at_most(&fs, &p("/wal"), 2)
            .unwrap()
            .expect("the written snapshot verifies");
        assert_eq!(read.covered_lsn, 2);
        assert_eq!(read.records, records);
        assert_eq!(read.extras, extras);
    }
}