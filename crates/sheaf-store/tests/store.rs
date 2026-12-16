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
    #[cfg(unix)]
    let (expected_major, expected_minor, expected_str) = (1, 0, "1.0");
    #[cfg(windows)]
    let (expected_major, expected_minor, expected_str) = (2, 0, "2.0");

    assert_eq!(
        probe(tmp.path()).unwrap(),
        StoreProbe::V2 {
            major: expected_major,
            minor: expected_minor
        }
    );
    assert_eq!(require_v2(tmp.path()).unwrap().to_string(), expected_str);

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

#[test]
fn committed_txns_leave_no_staging_dirs_and_reopen_cleans_empty_leftovers() {
    use std::sync::Arc;
    use sheaf_core::dirop::RelPath;
    use sheaf_core::timeline::Target;
    use sheaf_store::fs::RealFs;
    use sheaf_store::staging::{Staging, StagingOwner, STAGING_PREFIX};
    use sheaf_store::store::Store;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    std::fs::write(root.join("a.txt"), b"v1\n").unwrap();

    let mut store = Store::init(Arc::new(RealFs), root).unwrap();
    let actor = store.intern_actor("human/test").unwrap();

    // Capture v1 -> v2 (metadata-only capture txns must never leave .sheaf-txn-*).
    let ctx = store.plan_ctx().with_timestamp(100);
    let p1 = store
        .timeline()
        .plan_capture(0, &RelPath::new("a.txt").unwrap(), b"v1\n", false, 0o644, actor, None, None, &ctx)
        .unwrap();
    let r1 = store.commit(p1).unwrap();

    std::fs::write(root.join("a.txt"), b"v2\n").unwrap();
    let ctx2 = store.plan_ctx().with_timestamp(200);
    let p2 = store
        .timeline()
        .plan_capture(0, &RelPath::new("a.txt").unwrap(), b"v2\n", false, 0o644, actor, None, None, &ctx2)
        .unwrap();
    let r2 = store.commit(p2).unwrap();

    // Undo v2 -> v1 (materializing txn must reserve and then clean up .sheaf-txn-*).
    let sheet_v2 = store
        .timeline()
        .file_ids()
        .find_map(|fid| store.timeline().mask(0, fid).ok().and_then(|m| m.max()))
        .unwrap();
    let ctx3 = store.plan_ctx().with_timestamp(300);
    let p3 = store.timeline().plan_undo(0, &Target::Sheets(vec![sheet_v2]), &ctx3).unwrap();
    let _r3 = store.commit(p3).unwrap();

    let staging_dirs = |dir: &std::path::Path| -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| {
                let name = e.ok()?.file_name().to_string_lossy().into_owned();
                name.starts_with(STAGING_PREFIX).then_some(name)
            })
            .collect()
    };
    assert!(
        staging_dirs(root).is_empty(),
        "expected no .sheaf-txn-* dirs after capture + undo, found: {:?}",
        staging_dirs(root)
    );

    // Simulate two committed leftovers on disk:
    // - r1.txn: empty OWNER-only leftover (e.g. crash before cleanup) -> cleaned on reopen.
    // - r2.txn: has a parked recovery slot entry -> must be retained on reopen.
    let store_id: u64 = std::fs::read_to_string(root.join(".sheaf/STORE_ID"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let staging = Staging::new(Arc::new(RealFs), root);
    staging
        .reserve(&StagingOwner {
            store_id,
            generation: 1,
            txn: r1.txn,
        })
        .unwrap();
    staging
        .reserve(&StagingOwner {
            store_id,
            generation: 1,
            txn: r2.txn,
        })
        .unwrap();
    std::fs::write(staging.slot_path(r2.txn, 0), b"parked user bytes").unwrap();

    drop(store);
    let _reopened = Store::open(Arc::new(RealFs), root).unwrap();

    let remaining = staging_dirs(root);
    assert_eq!(remaining, vec![format!("{STAGING_PREFIX}{}", r2.txn)]);
    assert!(staging.slot_path(r2.txn, 0).exists());
}

#[test]
fn remove_txn_leaves_no_staging_dir_and_reopen_cleans_committed_expect_slots() {
    use std::sync::Arc;
    use sheaf_core::dirop::RelPath;
    use sheaf_store::fs::RealFs;
    use sheaf_store::staging::{Staging, StagingOwner, STAGING_PREFIX};
    use sheaf_store::store::Store;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    std::fs::write(root.join("a.txt"), b"keep\n").unwrap();

    let mut store = Store::init(Arc::new(RealFs), root).unwrap();
    let actor = store.intern_actor("human/test").unwrap();

    // Capture a.txt as the baseline before b.txt exists.
    let ctx0 = store.plan_ctx().with_timestamp(50);
    let p0 = store
        .timeline()
        .plan_capture(
            0,
            &RelPath::new("a.txt").unwrap(),
            b"keep\n",
            false,
            0o644,
            actor,
            None,
            None,
            &ctx0,
        )
        .unwrap();
    let r0 = store.commit(p0).unwrap();
    let anchor_lsn = store.timeline().last_lsn();

    // Capture creation of b.txt.
    std::fs::write(root.join("b.txt"), b"remove-me\n").unwrap();
    let ctx1 = store.plan_ctx().with_timestamp(100);
    let p1 = store
        .timeline()
        .plan_capture(
            0,
            &RelPath::new("b.txt").unwrap(),
            b"remove-me\n",
            false,
            0o644,
            actor,
            None,
            None,
            &ctx1,
        )
        .unwrap();
    let r1 = store.commit(p1).unwrap();

    // Rewind to before b.txt existed -> materializes a Remove step for b.txt.
    let ctx2 = store.plan_ctx().with_timestamp(200);
    let p2 = store.timeline().plan_rewind(0, anchor_lsn, &ctx2).unwrap();
    let r_remove = store.commit(p2).unwrap();

    let staging_dirs = |dir: &std::path::Path| -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| {
                let name = e.ok()?.file_name().to_string_lossy().into_owned();
                name.starts_with(STAGING_PREFIX).then_some(name)
            })
            .collect()
    };

    assert!(!root.join("b.txt").exists(), "b.txt should be removed");
    assert!(
        staging_dirs(root).is_empty(),
        "Remove txn must not leave .sheaf-txn-* behind, found: {:?}",
        staging_dirs(root)
    );

    // Simulate two committed leftovers on disk:
    // 1. r_remove.txn: slot 0 holds the exact expected removed image (e.g. from
    //    an earlier build) -> must be cleaned up on reopen.
    // 2. r1.txn: slot 0 holds arbitrary unmatched bytes -> must be retained.
    let _ = r0;
    let store_id: u64 = std::fs::read_to_string(root.join(".sheaf/STORE_ID"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let staging = Staging::new(Arc::new(RealFs), root);
    staging
        .reserve(&StagingOwner {
            store_id,
            generation: 1,
            txn: r_remove.txn,
        })
        .unwrap();
    std::fs::write(staging.slot_path(r_remove.txn, 0), b"remove-me\n").unwrap();

    staging
        .reserve(&StagingOwner {
            store_id,
            generation: 1,
            txn: r1.txn,
        })
        .unwrap();
    std::fs::write(staging.slot_path(r1.txn, 0), b"unmatched drift bytes").unwrap();

    drop(store);
    let _reopened = Store::open(Arc::new(RealFs), root).unwrap();

    let remaining = staging_dirs(root);
    assert_eq!(remaining, vec![format!("{STAGING_PREFIX}{}", r1.txn)]);
    assert!(!root.join(format!("{STAGING_PREFIX}{}", r_remove.txn)).exists());
    assert!(staging.slot_path(r1.txn, 0).exists());
}