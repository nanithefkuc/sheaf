//! End-to-end store skeleton: init → generation → blobs → WAL → verify
//! (design §6.1, §6.3, §9 Phase 0).
//!
//! The v2 layout is generation-aware: `.sheaf/CURRENT` names the authoritative
//! `gen-<n>/`, which holds the `GENERATION` header plus its own `wal/` and
//! `blobs/`. There is no top-level `.sheaf/wal` or `.sheaf/blobs`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_store::BlobStore;
use sheaf_store::format::{StoreProbe, init_store, probe, require_v2};
use sheaf_store::fs::{Fs, RealFs};
use sheaf_store::generation;
use sheaf_store::record::Record;
use sheaf_store::verify::{VerifyProblemKind, verify};
use sheaf_store::wal::{WalOptions, WalWriter};

/// The authoritative generation directory of a freshly initialized store.
fn fresh_generation(fs: &Arc<dyn Fs>, sheaf: &Path) -> PathBuf {
    let (gen_dir, header) = generation::resolve_current(fs, sheaf).expect("CURRENT resolves");
    assert_eq!(header.id, 1, "a fresh store enrolls generation 1");
    assert_eq!(header.suffix_start_lsn, 1);
    gen_dir
}

#[test]
fn init_blob_wal_verify_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let sheaf = init_store(tmp.path()).unwrap();
    assert_eq!(
        probe(tmp.path()).unwrap(),
        StoreProbe::V2 { major: 1, minor: 0 }
    );
    assert_eq!(require_v2(tmp.path()).unwrap().to_string(), "1.0");

    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let gen_dir = fresh_generation(&fs, &sheaf);
    let blobs = BlobStore::open(fs.clone(), gen_dir.join("blobs"));
    let hash = blobs.put(b"initial contents\n").unwrap();

    let options = WalOptions::default();
    // The skeleton already enrolled the generation's HIGHWATER.
    let (mut writer, report) =
        WalWriter::open(fs.clone(), gen_dir.join("wal"), options.clone()).unwrap();
    assert_eq!(report.info.records, 0);
    assert_eq!(report.info.next_lsn, 1);
    assert!(report.unacknowledged.is_empty());
    assert!(report.truncation.is_none());

    let lsn = writer.next_lsn();
    let whole = Sheet {
        id: lsn,
        file_id: 1,
        parents: Mask::new(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::Whole {
            blob: hash,
            size: 17,
            kind: ContentKind::Text,
        },
    };
    writer.append_batch(&[Record::Sheet(whole)]).unwrap();
    writer.sync().unwrap();

    let lsn = writer.next_lsn();
    let edit = Sheet {
        id: lsn,
        file_id: 1,
        parents: [1u64].into_iter().collect::<Mask>(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::TextOps(vec![PosOp::Insert {
            byte_pos: 0,
            bytes: b"// header\n".to_vec(),
        }]),
    };
    writer.append_batch(&[Record::Sheet(edit)]).unwrap();
    writer.sync().unwrap();
    // A synced batch is acknowledged: the watermark is past it.
    assert!(writer.unacknowledged().is_empty());
    assert_eq!(writer.watermark().acked_last_lsn, 2);

    let report = verify(fs, &gen_dir, &options);
    assert!(report.is_clean(), "{:?}", report.problems);
    assert_eq!(report.records, 2);
    assert_eq!(report.last_lsn, Some(2));
    assert_eq!(
        report.info.segments.iter().map(|s| s.records).sum::<u64>(),
        2
    );
    assert!(report.pending_transactions.is_empty());
}

#[test]
fn verify_reports_a_missing_blob_from_the_real_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let sheaf = init_store(tmp.path()).unwrap();
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let gen_dir = fresh_generation(&fs, &sheaf);
    let (mut writer, _) =
        WalWriter::open(fs.clone(), gen_dir.join("wal"), WalOptions::default()).unwrap();
    let lsn = writer.next_lsn();
    let sheet = Sheet {
        id: lsn,
        file_id: 1,
        parents: Mask::new(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::Whole {
            blob: [7u8; 32],
            size: 3,
            kind: ContentKind::Binary,
        },
    };
    writer.append_batch(&[Record::Sheet(sheet)]).unwrap();
    writer.sync().unwrap();
    let report = verify(fs, &gen_dir, &WalOptions::default());
    assert!(!report.is_clean());
    assert!(report.problems.iter().any(|problem| matches!(
        problem.kind,
        VerifyProblemKind::BlobMissing { sheet: 1, .. }
    )));
}

#[test]
fn store_paths_are_relative_to_the_root() {
    let tmp = tempfile::tempdir().unwrap();
    let sheaf = init_store(tmp.path()).unwrap();
    // Generation-independent skeleton files and directories (§6.3).
    for name in ["FORMAT", "STORE_ID", "ACTORS", "CURRENT"] {
        assert!(sheaf.join(name).exists(), "{name}");
    }
    for name in ["derived", "views", "volatile/ring", "run", "ingress"] {
        assert!(sheaf.join(name).is_dir(), "{name}");
    }
    // The WAL and blobs live under the generation, never at the top level.
    let gen_dir = sheaf.join("gen-1");
    assert!(gen_dir.join("GENERATION").exists(), "GENERATION");
    assert!(gen_dir.join("wal").is_dir(), "gen-1/wal");
    assert!(gen_dir.join("blobs").is_dir(), "gen-1/blobs");
    assert!(!sheaf.join("wal").exists(), "no top-level .sheaf/wal");
    assert!(!sheaf.join("blobs").exists(), "no top-level .sheaf/blobs");

    let sheaf: PathBuf = sheaf.canonicalize().unwrap();
    assert!(sheaf.ends_with(".sheaf"));
}