//! Publication watermark: `wal/HIGHWATER` (design §6.1).
//!
//! The watermark holds two checksummed slots, each occupying one aligned
//! 512-byte sector of the file and written with `pwrite` plus `fsync`. Neither
//! alignment nor a single syscall is an atomic-write guarantee: a partial
//! write, power loss, or media damage can invalidate a slot, and an invalid
//! slot is reported as [`Watermark::Damaged`] — the store fails closed on it.
//!
//! Each slot is `{ counter, acked: (seq, offset, last_lsn), reserved_lsn }`.
//! Writes alternate between the slots and the higher valid `counter` is
//! current. Lsns are allocated from a durable reservation: `reserved_lsn` is
//! extended by at most [`LSN_RESERVE_CHUNK`] (a format constant, fixed in
//! format 1.0) per update and fsynced before use, so any allocation bound
//! computed from a slot is `reserved_lsn + LSN_RESERVE_CHUNK`.
//!
//! Slot layout (512 bytes, little-endian):
//!
//! ```text
//! 0..8    magic "SHEAFHW1"
//! 8..16   counter u64
//! 16..24  acked_seq u64
//! 24..32  acked_offset u64   (byte offset in acked_seq where the acked region ends)
//! 32..40  acked_last_lsn u64 (0 = nothing acknowledged)
//! 40..48  reserved_lsn u64
//! 48..52  crc32c u32 over bytes 0..48
//! 52..512 zero padding (must be zero for the slot to be valid)
//! ```

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sheaf_core::ids::Lsn;

use crate::fs::{Fs, PublishMode, publish_file};
use crate::metrics::StoreIoMetrics;

/// Name of the watermark file inside the generation's `wal/` directory.
pub const HIGHWATER_FILE: &str = "HIGHWATER";
/// One slot is one aligned 512-byte sector.
pub const HW_SLOT_LEN: u64 = 512;
/// The whole watermark file: two slots.
pub const HW_FILE_LEN: u64 = 2 * HW_SLOT_LEN;
/// Lsn reservation granularity; a format constant (§6.1), not configurable.
pub const LSN_RESERVE_CHUNK: Lsn = 1 << 16;

const HW_MAGIC: [u8; 8] = *b"SHEAFHW1";

#[derive(Debug, thiserror::Error)]
pub enum HighwaterError {
    #[error("highwater i/o: {0}")]
    Io(#[from] io::Error),
    #[error("highwater slot {slot}: {reason}")]
    Damaged { slot: usize, reason: &'static str },
}

/// One watermark slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatermarkSlot {
    /// Monotonic write counter; the higher valid counter is current.
    pub counter: u64,
    /// Segment sequence of the acknowledged region's end.
    pub acked_seq: u64,
    /// Byte offset in `acked_seq` where the acknowledged region ends; the
    /// first unacknowledged frame starts here.
    pub acked_offset: u64,
    /// Lsn of the last acknowledged record (0 = nothing acknowledged).
    pub acked_last_lsn: Lsn,
    /// Durable Lsn reservation floor.
    pub reserved_lsn: Lsn,
}

impl WatermarkSlot {
    /// The enrollment slot: nothing acknowledged, `reserved_lsn` reserved.
    pub fn initial(reserved_lsn: Lsn) -> Self {
        WatermarkSlot {
            counter: 0,
            acked_seq: 0,
            acked_offset: 0,
            acked_last_lsn: 0,
            reserved_lsn,
        }
    }

    /// The allocation bound: no Lsn above this was ever issued.
    pub fn bound(&self) -> Lsn {
        self.reserved_lsn.saturating_add(LSN_RESERVE_CHUNK)
    }

    fn encode(&self) -> [u8; HW_SLOT_LEN as usize] {
        let mut out = [0u8; HW_SLOT_LEN as usize];
        out[..8].copy_from_slice(&HW_MAGIC);
        out[8..16].copy_from_slice(&self.counter.to_le_bytes());
        out[16..24].copy_from_slice(&self.acked_seq.to_le_bytes());
        out[24..32].copy_from_slice(&self.acked_offset.to_le_bytes());
        out[32..40].copy_from_slice(&self.acked_last_lsn.to_le_bytes());
        out[40..48].copy_from_slice(&self.reserved_lsn.to_le_bytes());
        let crc = crc32c::crc32c(&out[..48]);
        out[48..52].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes one slot; `None` when the slot is damaged (bad size, magic,
    /// CRC, or non-zero padding).
    fn decode(bytes: &[u8]) -> Option<WatermarkSlot> {
        if bytes.len() != HW_SLOT_LEN as usize {
            return None;
        }
        if bytes[..8] != HW_MAGIC {
            return None;
        }
        if bytes[52..].iter().any(|byte| *byte != 0) {
            return None;
        }
        let crc = u32::from_le_bytes(bytes[48..52].try_into().expect("4 bytes"));
        if crc32c::crc32c(&bytes[..48]) != crc {
            return None;
        }
        Some(WatermarkSlot {
            counter: u64::from_le_bytes(bytes[8..16].try_into().expect("8 bytes")),
            acked_seq: u64::from_le_bytes(bytes[16..24].try_into().expect("8 bytes")),
            acked_offset: u64::from_le_bytes(bytes[24..32].try_into().expect("8 bytes")),
            acked_last_lsn: u64::from_le_bytes(bytes[32..40].try_into().expect("8 bytes")),
            reserved_lsn: u64::from_le_bytes(bytes[40..48].try_into().expect("8 bytes")),
        })
    }
}

/// Result of [`Highwater::open`].
#[derive(Debug)]
pub enum Watermark {
    /// A valid current slot; writes continue alternating from here.
    Open(Highwater),
    /// The file does not exist: fresh enrollment.
    Absent,
    /// At least one slot is damaged. The store fails closed (§6.1): a lost
    /// newest slot can hide the loss of whole acknowledged frames, and a clean
    /// EOF is no evidence of the acknowledged boundary.
    Damaged { slot: usize, reason: &'static str },
}

/// The open, writable watermark handle.
#[derive(Debug)]
pub struct Highwater {
    fs: Arc<dyn Fs>,
    path: PathBuf,
    current: WatermarkSlot,
    current_slot: usize,
    metrics: Arc<StoreIoMetrics>,
}

impl Highwater {
    /// Reads both slots. Never modifies the file.
    pub fn open(fs: Arc<dyn Fs>, dir: &Path) -> Result<Watermark, HighwaterError> {
        let path = dir.join(HIGHWATER_FILE);
        let bytes = match fs.read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Watermark::Absent),
            Err(err) => return Err(err.into()),
        };
        if bytes.len() < HW_FILE_LEN as usize {
            return Ok(Watermark::Damaged {
                slot: 0,
                reason: "file shorter than two slots",
            });
        }
        let slot0 = WatermarkSlot::decode(&bytes[..HW_SLOT_LEN as usize]);
        let slot1 = WatermarkSlot::decode(&bytes[HW_SLOT_LEN as usize..HW_FILE_LEN as usize]);
        let (slot0, slot1) = match (slot0, slot1) {
            (Some(a), Some(b)) => (a, b),
            (None, _) => {
                return Ok(Watermark::Damaged {
                    slot: 0,
                    reason: "bad magic, CRC, or padding",
                })
            }
            (_, None) => {
                return Ok(Watermark::Damaged {
                    slot: 1,
                    reason: "bad magic, CRC, or padding",
                })
            }
        };
        // The higher valid counter is current; enrollment ties go to slot 0.
        let (current, current_slot) = if slot1.counter > slot0.counter {
            (slot1, 1)
        } else {
            (slot0, 0)
        };
        Ok(Watermark::Open(Highwater {
            fs,
            path,
            current,
            current_slot,
            metrics: Arc::new(StoreIoMetrics::default()),
        }))
    }

    /// Enrolls a fresh watermark: both slots are initialized with `counter = 0`
    /// and `reserved_lsn = reserved_floor`, written to a temporary file, flushed,
    /// and published without replacement before the first mutation (§6.1).
    pub fn initialize(
        fs: Arc<dyn Fs>,
        dir: &Path,
        reserved_lsn: Lsn,
    ) -> Result<Highwater, HighwaterError> {
        let path = dir.join(HIGHWATER_FILE);
        let tmp = dir.join(format!(".{HIGHWATER_FILE}.tmp"));
        let slot = WatermarkSlot::initial(reserved_lsn);
        let bytes = slot.encode();
        let mut file = Vec::with_capacity(HW_FILE_LEN as usize);
        file.extend_from_slice(&bytes);
        file.extend_from_slice(&bytes);
        fs.write(&tmp, &file)?;
        if let Err(err) = fs
            .sync_file(&tmp)
            .and_then(|()| publish_file(&*fs, &tmp, &path, PublishMode::NoReplace))
        {
            let _ = fs.remove_file(&tmp);
            return Err(err.into());
        }
        Ok(Highwater {
            fs,
            path,
            current: slot,
            current_slot: 0,
            metrics: Arc::new(StoreIoMetrics::default()),
        })
    }

    /// Attaches shared store I/O metrics to this watermark handle.
    pub fn set_metrics(&mut self, metrics: Arc<StoreIoMetrics>) {
        self.metrics = metrics;
    }

    /// The current slot.
    pub fn slot(&self) -> WatermarkSlot {
        self.current
    }

    /// The allocation bound: no Lsn above this was ever issued.
    pub fn bound(&self) -> Lsn {
        self.current.bound()
    }

    /// Extends the durable reservation until it covers `until`, advancing by
    /// [`LSN_RESERVE_CHUNK`] per fsynced slot update (§6.1 allocation) so
    /// subsequent small appends reuse the reserved range without repeating
    /// watermark writes on every batch.
    pub fn reserve(&mut self, until: Lsn) -> Result<(), HighwaterError> {
        while self.current.reserved_lsn < until {
            let next = self
                .current
                .reserved_lsn
                .saturating_add(LSN_RESERVE_CHUNK);
            if next == self.current.reserved_lsn {
                break;
            }
            let mut slot = self.current;
            slot.reserved_lsn = next;
            self.write_slot(slot)?;
            self.metrics.record_highwater_reserve(HW_SLOT_LEN);
        }
        Ok(())
    }

    /// Durably advances the acknowledged region past a batch ending at
    /// `(seq, offset)` with `last_lsn` (§6.1 `publish_batch` step 4).
    pub fn acknowledge(
        &mut self,
        seq: u64,
        offset: u64,
        last_lsn: Lsn,
    ) -> Result<(), HighwaterError> {
        let mut slot = self.current;
        slot.acked_seq = seq;
        slot.acked_offset = offset;
        slot.acked_last_lsn = last_lsn;
        self.write_slot(slot)?;
        self.metrics.record_highwater_ack(HW_SLOT_LEN);
        Ok(())
    }

    /// Writes `slot` (with `counter + 1`) to the alternate sector with
    /// `pwrite` plus `fsync`, then makes it current.
    fn write_slot(&mut self, mut slot: WatermarkSlot) -> Result<(), HighwaterError> {
        slot.counter = self.current.counter.wrapping_add(1);
        let bytes = slot.encode();
        let offset = (self.current_slot ^ 1) as u64 * HW_SLOT_LEN;
        self.fs.pwrite(&self.path, offset, &bytes)?;
        self.fs.sync_file(&self.path)?;
        self.current = slot;
        self.current_slot ^= 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{FaultFs, Fs};
    use std::path::PathBuf;
    use std::sync::Arc;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn setup() -> (Arc<FaultFs>, PathBuf) {
        let fs = Arc::new(FaultFs::new());
        fs.create_dir_all(&p("/wal")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        fs.sync_dir(&p("/wal")).unwrap();
        (fs, p("/wal"))
    }

    fn read_slot(fs: &FaultFs, dir: &Path, slot: usize) -> Vec<u8> {
        let bytes = fs.read(&dir.join(HIGHWATER_FILE)).unwrap();
        let start = slot * HW_SLOT_LEN as usize;
        bytes[start..start + HW_SLOT_LEN as usize].to_vec()
    }

    #[test]
    fn initialize_enrolls_both_slots() {
        let (fs, dir) = setup();
        let hw = Highwater::initialize(fs.clone(), &dir, 1).unwrap();
        assert_eq!(hw.slot(), WatermarkSlot::initial(1));
        assert_eq!(hw.bound(), 1 + LSN_RESERVE_CHUNK);
        // Both slots hold the enrollment.
        assert_eq!(read_slot(&fs, &dir, 0), WatermarkSlot::initial(1).encode());
        assert_eq!(read_slot(&fs, &dir, 1), WatermarkSlot::initial(1).encode());
        // Reopening finds a valid current slot.
        match Highwater::open(fs.clone(), &dir).unwrap() {
            Watermark::Open(hw) => {
                assert_eq!(hw.slot(), WatermarkSlot::initial(1));
                assert_eq!(hw.current_slot, 0);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn acknowledge_alternates_slots_and_keeps_the_other_valid() {
        let (fs, dir) = setup();
        let mut hw = Highwater::initialize(fs.clone(), &dir, 1).unwrap();
        hw.acknowledge(3, 4096, 10).unwrap();
        let slot = hw.slot();
        assert_eq!(slot.counter, 1);
        assert_eq!(
            (slot.acked_seq, slot.acked_offset, slot.acked_last_lsn),
            (3, 4096, 10)
        );
        // The write went to the alternate sector; the original stays valid.
        assert_eq!(read_slot(&fs, &dir, 1), slot.encode());
        assert_eq!(read_slot(&fs, &dir, 0), WatermarkSlot::initial(1).encode());
        // Reopen: the higher valid counter is current.
        match Highwater::open(fs.clone(), &dir).unwrap() {
            Watermark::Open(hw) => {
                assert_eq!(hw.slot(), slot);
                assert_eq!(hw.current_slot, 1);
            }
            other => panic!("{other:?}"),
        }
        // A second acknowledge alternates back.
        hw.acknowledge(4, 8192, 11).unwrap();
        assert_eq!(hw.slot().counter, 2);
        assert_eq!(read_slot(&fs, &dir, 0), hw.slot().encode());
    }

    #[test]
    fn reserve_extends_by_bounded_chunks() {
        let (fs, dir) = setup();
        let mut hw = Highwater::initialize(fs.clone(), &dir, 1).unwrap();
        // Each fsynced slot update extends the reservation by at most
        // LSN_RESERVE_CHUNK (§6.1 allocation).
        hw.reserve(1 + 3 * LSN_RESERVE_CHUNK).unwrap();
        assert_eq!(hw.slot().reserved_lsn, 1 + 3 * LSN_RESERVE_CHUNK);
        assert_eq!(hw.slot().counter, 3);
        // Every slot on disk stays individually valid.
        assert_eq!(read_slot(&fs, &dir, 0).len(), HW_SLOT_LEN as usize);
        assert_eq!(read_slot(&fs, &dir, 1).len(), HW_SLOT_LEN as usize);
        // Reserving up to the current reservation is a no-op.
        let before = hw.slot();
        hw.reserve(before.reserved_lsn).unwrap();
        assert_eq!(hw.slot(), before);
        // Reserving up to the allocation bound extends by exactly one
        // fsynced chunk (§6.1: at most LSN_RESERVE_CHUNK per update).
        let bound = hw.bound();
        hw.reserve(bound).unwrap();
        assert_eq!(hw.slot().reserved_lsn, bound);
    }

    #[test]
    fn reserve_lookahead_amortizes_small_appends() {
        let (fs, dir) = setup();
        let metrics = Arc::new(StoreIoMetrics::default());
        let mut hw = Highwater::initialize(fs.clone(), &dir, 1).unwrap();
        hw.set_metrics(Arc::clone(&metrics));
        // 100 consecutive small 3-LSN appends should trigger only ONE
        // reservation sync (reserving LSN_RESERVE_CHUNK ahead).
        for i in 1..=100u64 {
            hw.reserve(1 + i * 3).unwrap();
        }
        assert_eq!(hw.slot().reserved_lsn, 1 + LSN_RESERVE_CHUNK);
        assert_eq!(hw.slot().counter, 1);
        assert_eq!(metrics.snapshot().highwater_reserve_syncs, 1);
    }

    #[test]
    fn damage_to_any_slot_fails_closed() {
        // Corrupt the OLDER slot while the newer one stays valid: a lost
        // newest slot cannot hide the damage, and vice versa.
        let (fs, dir) = setup();
        {
            let mut hw = Highwater::initialize(fs.clone(), &dir, 1).unwrap();
            hw.acknowledge(1, 100, 5).unwrap();
        }
        let mut slot0 = read_slot(&fs, &dir, 0);
        slot0[16] ^= 0xff;
        fs.pwrite(&dir.join(HIGHWATER_FILE), 0, &slot0).unwrap();
        match Highwater::open(fs.clone(), &dir).unwrap() {
            Watermark::Damaged { slot, .. } => assert_eq!(slot, 0),
            other => panic!("{other:?}"),
        }

        // Corrupt the NEWER slot: a clean EOF is no evidence of the
        // acknowledged boundary.
        let (fs, dir) = setup();
        {
            let mut hw = Highwater::initialize(fs.clone(), &dir, 1).unwrap();
            hw.acknowledge(1, 100, 5).unwrap();
        }
        let mut slot1 = read_slot(&fs, &dir, 1);
        slot1[24] ^= 0xff;
        fs.pwrite(&dir.join(HIGHWATER_FILE), HW_SLOT_LEN, &slot1)
            .unwrap();
        match Highwater::open(fs.clone(), &dir).unwrap() {
            Watermark::Damaged { slot, .. } => assert_eq!(slot, 1),
            other => panic!("{other:?}"),
        }

        // A truncated file is damage.
        let (fs, dir) = setup();
        fs.write(&dir.join(HIGHWATER_FILE), &[0u8; HW_SLOT_LEN as usize])
            .unwrap();
        assert!(matches!(
            Highwater::open(fs.clone(), &dir).unwrap(),
            Watermark::Damaged { slot: 0, .. }
        ));

        // Non-zero padding is damage.
        let (fs, dir) = setup();
        let mut bytes = vec![0u8; HW_FILE_LEN as usize];
        let slot = WatermarkSlot::initial(1).encode();
        bytes[..HW_SLOT_LEN as usize].copy_from_slice(&slot);
        bytes[HW_SLOT_LEN as usize..].copy_from_slice(&slot);
        bytes[HW_FILE_LEN as usize - 1] = 1;
        fs.write(&dir.join(HIGHWATER_FILE), &bytes).unwrap();
        assert!(matches!(
            Highwater::open(fs.clone(), &dir).unwrap(),
            Watermark::Damaged { slot: 1, .. }
        ));

        // An absent file is fresh enrollment, never damage.
        let (fs, dir) = setup();
        assert!(matches!(
            Highwater::open(fs.clone(), &dir).unwrap(),
            Watermark::Absent
        ));
    }
}