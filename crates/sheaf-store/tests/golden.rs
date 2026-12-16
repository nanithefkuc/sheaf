//! Golden WAL fixture (design §9 Phase 0).
//!
//! `tests/golden/` is the contents of a `.sheaf/` directory: a `FORMAT` file
//! and one WAL segment covering every record kind and payload shape, including
//! the Phase1.5/2 `Branch` and `OpGroup` metadata records.
//! The first group of batches is stored uncompressed (bytes compare exactly);
//! the second group is zstd-compressed, so it compares after decoding because
//! zstd output may differ between zstd versions.
//!
//! Regenerate with `SHEAF_BLESS=1 cargo test -p sheaf-store --test golden`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use sheaf_core::blob::hash_bytes;
use sheaf_core::chapter::{ActorScope, Chapter, SessionKey};
use sheaf_core::dirop::{DirOp, DirOpKind, EntryKind, RelPath};
use sheaf_core::ids::{FileId, Lsn};
use sheaf_core::metadata::Branch;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::txn::{DirPlan, DirStep, FileImage, FilePlan, MaterializeStep, TxnKind, TxnPlan};
use sheaf_store::format::{FormatVersion, read_format};
use sheaf_store::fs::RealFs;
use sheaf_store::record::{
    AnnotationRecord, AnnotationTarget, ConsumeBy, DriftImage, Record, RecordKind, ViewGitMode,
    ViewLifecycleState, ViewMetaRecord, ViewPolicy, ViewVerificationRecord, ViewWorkerRecord,
};
use sheaf_store::wal::{
    BATCH_HEADER_LEN, BatchEncoding, Compression, RawSegment, SEGMENT_HEADER_LEN, WalOptions,
    WalReader, WalWriter, decode_segment, split_segment,
};

/// The two golden tests share (and on bless rewrite) one directory.
static GOLDEN_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn lock_golden() -> std::sync::MutexGuard<'static, ()> {
    GOLDEN_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn golden_dir() -> PathBuf {
    if let Some(override_dir) = std::env::var_os("SHEAF_GOLDEN_DIR") {
        return PathBuf::from(override_dir);
    }
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

/// Records whose Lsn equals their 1-based position.
fn golden_records() -> Vec<Record> {
    let mask = |ids: &[u64]| ids.iter().copied().collect::<Mask>();
    let sheet = |id: Lsn, file: FileId, parents: &[u64]| Sheet {
        id,
        file_id: file,
        parents: mask(parents),
        actor: 3,
        op_group: Some(2),
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 1_700_000_000_000_000_000 + id,
        payload: SheetPayload::TextOps(vec![
            PosOp::Insert {
                byte_pos: 0,
                bytes: format!("line {id}\n").into_bytes(),
            },
            PosOp::Delete {
                byte_pos: 0,
                byte_len: 0,
            },
        ]),
    };
    let rel = |path: &str| RelPath::new(path).unwrap();
    let plan = TxnPlan {
        id: 10,
        kind: TxnKind::Capture,
        view: 2,
        files: vec![
            FilePlan {
                file: 1,
                off: vec![2],
                on: vec![3],
            },
            FilePlan {
                file: 2,
                off: Vec::new(),
                on: vec![4],
            },
        ],
        dir: DirPlan {
            off: vec![8],
            on: vec![9],
        },
        writes: vec![
            MaterializeStep {
                path: rel("src/lib.rs"),
                expect: Some(FileImage {
                    kind: ContentKind::Text,
                    blob: hash_bytes(b"old"),
                    mode: 0o644,
                }),
                write: Some(FileImage {
                    kind: ContentKind::Text,
                    blob: hash_bytes(b"new"),
                    mode: 0o644,
                }),
            },
            MaterializeStep {
                path: rel("old.rs"),
                expect: Some(FileImage {
                    kind: ContentKind::Text,
                    blob: hash_bytes(b"old"),
                    mode: 0o644,
                }),
                write: None,
            },
            MaterializeStep {
                path: rel("link"),
                expect: None,
                write: Some(FileImage {
                    kind: ContentKind::Symlink,
                    blob: hash_bytes(b"src/lib.rs"),
                    mode: 0o777,
                }),
            },
        ],
        dirs: vec![
            DirStep {
                path: rel("assets/empty"),
                create: true,
                mode: 0o755,
            },
            DirStep {
                path: rel("old-dir"),
                create: false,
                mode: 0o755,
            },
        ],
    };
    let mut conflict = sheet(3, 1, &[1, 2]);
    conflict.payload = SheetPayload::Meta { mode: 0o755 };
    conflict.flags = SheetFlags::CONFLICT;
    conflict.stale_base = Some(mask(&[1]));

    let mut text_lww = sheet(16, 4, &[]);
    text_lww.payload = SheetPayload::Whole {
        blob: hash_bytes(b"lock content"),
        size: 12,
        kind: ContentKind::TextLww,
    };
    let mut binary = sheet(17, 5, &[]);
    binary.payload = SheetPayload::Whole {
        blob: hash_bytes(&[0, 1, 2, 3]),
        size: 4,
        kind: ContentKind::Binary,
    };
    let mut symlink = sheet(18, 6, &[]);
    symlink.payload = SheetPayload::Whole {
        blob: hash_bytes(b"target/path"),
        size: 11,
        kind: ContentKind::Symlink,
    };
    let mut big = sheet(19, 4, &[16]);
    big.payload = SheetPayload::TextOps(vec![PosOp::Insert {
        byte_pos: 0,
        bytes: b"compressible payload ".repeat(256),
    }]);

    let compact_result = sheet(2, 1, &[]);
    let regenesis_base = {
        let mut sheet = sheet(2, 1, &[]);
        sheet.payload = SheetPayload::Whole {
            blob: hash_bytes(b"regenesis"),
            size: 9,
            kind: ContentKind::Text,
        };
        sheet
    };

    vec![
        Record::Sheet(sheet(1, 1, &[])),
        Record::Sheet(sheet(2, 1, &[1])),
        Record::Sheet(conflict),
        Record::Sheet(sheet(4, 2, &[])),
        Record::MaskTransition {
            view: 1,
            file: 1,
            on: mask(&[2]),
            off: mask(&[1]),
            txn: Some(10),
        },
        Record::DirMaskTransition {
            view: 1,
            on: mask(&[8]),
            off: mask(&[7]),
            txn: None,
        },
        Record::DirOp(DirOp {
            id: 7,
            file_id: 3,
            parent: None,
            kind: DirOpKind::Link {
                path: rel("src/lib.rs"),
                entry: EntryKind::File,
            },
        }),
        Record::DirOp(DirOp {
            id: 8,
            file_id: 3,
            parent: Some(7),
            kind: DirOpKind::Move {
                from: rel("src/lib.rs"),
                to: rel("src/main.rs"),
            },
        }),
        Record::DirOp(DirOp {
            id: 9,
            file_id: 4,
            parent: None,
            kind: DirOpKind::Link {
                path: rel("assets"),
                entry: EntryKind::Dir,
            },
        }),
        Record::TxnBegin(plan),
        Record::TxnCommit {
            txn: 10,
            drift: vec![rel("old.rs")],
        },
        Record::Chapter(Chapter {
            id: 7,
            view_id: 1,
            label: "before refactor".to_owned(),
            scope: ActorScope::Session(SessionKey("agent/claude".to_owned())),
            lsn: 11,
            pinned: true,
        }),
        Record::Import {
            txn: 10,
            git_head: Some("deadbeefcafe".to_owned()),
        },
        Record::Compact {
            file: 1,
            members: mask(&[1, 2]),
            result: compact_result,
        },
        Record::Regenesis {
            file: 1,
            horizon: mask(&[1, 2]),
            base: regenesis_base,
            base_mode: Some(0o755),
            dropped: mask(&[1]),
        },
        Record::Sheet(text_lww),
        Record::Sheet(binary),
        Record::Sheet(symlink),
        Record::Sheet(big),
        Record::DirOp(DirOp {
            id: 20,
            file_id: 4,
            parent: Some(9),
            kind: DirOpKind::Unlink,
        }),
        // After compaction, the codec base follows the Compact result (id 2),
        // not the highest SheetId seen before it.
        Record::Sheet(sheet(21, 1, &[2])),
        // The durable observation lifecycle (§3.9) and a repair interval
        // (§6.1): the fixture covers every required kind.
        Record::Drift {
            txn: 10,
            step: 0,
            attempt: 0,
            image: DriftImage::File {
                blob: hash_bytes(b"drifted bytes"),
                executable: true,
            },
            exhausted: false,
        },
        Record::Consume {
            obs: 22,
            by: ConsumeBy::Existing {
                file: 1,
                mask: mask(&[2]),
            },
        },
        Record::Repair {
            discarded_from: 21,
            next_lsn: 22,
        },
        // Phase1.5/2 metadata kinds: a branch snapshot and a confirmed
        // OpGroup membership (required kinds, no Lsn declaration).
        Record::Branch {
            branch: Branch {
                name: "tip-21".to_owned(),
                view: 2,
                at: 21,
                masks: [
                    (1, mask(&[1, 2])),
                    (4, mask(&[16])),
                ]
                .into_iter()
                .collect(),
                dir: mask(&[9]),
            },
        },
        Record::OpGroup {
            group: 30,
            sheets: vec![4, 16, 17],
        },
        // Phase 3 additive metadata records.
        Record::BranchDelete {
            name: "tip-21".to_owned(),
        },
        Record::ViewSpawn {
            view: 3,
            name: "agent-scratch".to_owned(),
            parent: 0,
            at_lsn: 21,
            root: ".sheaf/views/agent-scratch".to_owned(),
        },
        Record::ViewDrop {
            view: 3,
            name: "agent-scratch".to_owned(),
        },
        Record::CommitFrame {
            sha: "0123456789abcdef".to_owned(),
            start_lsn: 1,
            end_lsn: 21,
            branch: Some("main".to_owned()),
            message: "commit: phase 3".to_owned(),
            amended: false,
        },
        Record::Purge {
            cut_lsn: 21,
            redacted_files: 1,
            redacted_sheets: 1,
            redacted_blobs: 0,
            rule_count: 1,
        },
        Record::ViewMeta(ViewMetaRecord {
            view: 3,
            view_uid: "vw-0123456789abcdef".to_owned(),
            name: "agent-scratch".to_owned(),
            owner_session: Some("agent/claude-1".to_owned()),
            owner_actor: Some("agent/claude".to_owned()),
            owner_pid: Some(4242),
            policy: ViewPolicy::Temporary,
            purpose: Some("scratch".to_owned()),
            git_mode: ViewGitMode::StubBoundary,
            git_worktree_requested: false,
            git_fallback_reason: None,
            created_at_ns: 1_700_000_000_000_000_100,
            last_activity_ns: 1_700_000_000_000_000_200,
            delegated_workers: vec![ViewWorkerRecord {
                worker_id: "worker-1".to_owned(),
                session: Some("agent/worker-1".to_owned()),
                actor: Some("agent/codex".to_owned()),
                pid: Some(4243),
                role: Some("implementer".to_owned()),
                attached_at_ns: 1_700_000_000_000_000_110,
                last_seen_ns: 1_700_000_000_000_000_150,
                active: true,
            }],
            last_verification: Some(ViewVerificationRecord {
                passed: true,
                at_lsn: 21,
                view_digest: "deadbeef".to_owned(),
                command: "cargo test".to_owned(),
                timestamp_ns: 1_700_000_000_000_000_180,
                exit_code: Some(0),
                timed_out: false,
            }),
            lifecycle_state: ViewLifecycleState::Active,
        }),
        Record::Annotation(AnnotationRecord {
            target: AnnotationTarget::Chapter(7),
            external_ref: Some("turn-1".to_owned()),
            metadata: [("source".to_owned(), "test".to_owned())]
                .into_iter()
                .collect(),
        }),
    ]
}

/// Number of records in the uncompressed phase (the rest are compressed).
const RAW_PHASE: usize = 9;

fn write_golden(dir: &Path) {
    if dir.exists() {
        std::fs::remove_dir_all(dir).unwrap();
    }
    std::fs::create_dir_all(dir.join("wal")).unwrap();
    std::fs::write(dir.join("FORMAT"), "sheaf-v2-store\n1.0\n").unwrap();
    let fs: Arc<dyn sheaf_store::fs::Fs> = Arc::new(RealFs::new());
    let records = golden_records();
    {
        let options = WalOptions {
            compression: Compression::Never,
            ..WalOptions::default()
        };
        let (mut writer, _) = WalWriter::open(fs.clone(), dir.join("wal"), options).unwrap();
        for batch in records[..RAW_PHASE].chunks(2) {
            writer.append_batch(batch).unwrap();
        }
        writer.sync().unwrap();
    }
    {
        let options = WalOptions {
            compression: Compression::Always,
            ..WalOptions::default()
        };
        let (mut writer, _) = WalWriter::open(fs.clone(), dir.join("wal"), options).unwrap();
        for batch in records[RAW_PHASE..].chunks(2) {
            writer.append_batch(batch).unwrap();
        }
        writer.sync().unwrap();
    }
}

fn segment_files(dir: &Path) -> Vec<(u64, Vec<u8>)> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir.join("wal")).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        // The writer enrolls `HIGHWATER` beside the segments; it is not one.
        let Some(stem) = name.strip_suffix(".log") else {
            continue;
        };
        let seq: u64 = stem.parse().unwrap();
        out.push((seq, std::fs::read(path).unwrap()));
    }
    out.sort_by_key(|(seq, _)| *seq);
    out
}

fn split(bytes: &[u8], seq: u64) -> RawSegment<'_> {
    split_segment(bytes, seq).unwrap()
}

fn compare_segments(golden: &Path, fresh: &Path) {
    let golden = segment_files(golden);
    let fresh = segment_files(fresh);
    assert_eq!(
        golden.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        fresh.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        "segment sequences differ"
    );
    for ((seq, golden_bytes), (_, fresh_bytes)) in golden.iter().zip(&fresh) {
        let g = split(golden_bytes, *seq);
        let f = split(fresh_bytes, *seq);
        assert_eq!(g.first_lsn, f.first_lsn, "segment {seq} first lsn");
        assert_eq!(
            &golden_bytes[..SEGMENT_HEADER_LEN],
            &fresh_bytes[..SEGMENT_HEADER_LEN],
            "segment {seq} header bytes differ"
        );
        assert_eq!(
            g.batches.len(),
            f.batches.len(),
            "segment {seq} batch count"
        );
        for (index, (gb, fb)) in g.batches.iter().zip(&f.batches).enumerate() {
            assert_eq!(
                gb.encoding, fb.encoding,
                "segment {seq} batch {index} encoding differs (compressed frames are compared after decoding)"
            );
            assert_eq!(
                gb.raw, fb.raw,
                "segment {seq} batch {index} decoded frames differ"
            );
            if gb.encoding == BatchEncoding::Raw {
                assert_eq!(
                    gb.stored, fb.stored,
                    "segment {seq} batch {index} uncompressed body differs"
                );
                let end = gb.offset + BATCH_HEADER_LEN + gb.stored.len();
                assert_eq!(
                    &golden_bytes[gb.offset..end],
                    &fresh_bytes[fb.offset..fb.offset + BATCH_HEADER_LEN + fb.stored.len()],
                    "segment {seq} batch {index} uncompressed framing bytes differ"
                );
            }
        }
    }
}

#[test]
fn golden_wal_decodes_to_the_expected_records() {
    let _guard = lock_golden();
    let golden = golden_dir();
    if std::env::var_os("SHEAF_BLESS").is_some() {
        write_golden(&golden);
    }
    assert_eq!(
        std::fs::read_to_string(golden.join("FORMAT")).unwrap(),
        "sheaf-v2-store\n1.0\n"
    );
    assert_eq!(
        read_format(&golden).unwrap(),
        FormatVersion { major: 1, minor: 0 }
    );

    let fs: Arc<dyn sheaf_store::fs::Fs> = Arc::new(RealFs::new());
    let (reader, info) = WalReader::open(fs, golden.join("wal"), WalOptions::default()).unwrap();
    assert!(info.tail.is_none(), "the golden fixture has a torn tail");
    assert_eq!(info.records as usize, golden_records().len());
    let kinds: std::collections::BTreeSet<RecordKind> =
        golden_records().iter().map(Record::kind).collect();
    for kind in RecordKind::ALL {
        assert!(kinds.contains(&kind), "golden fixture lacks {kind:?}");
    }
    let records = reader.read_all().into_result().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|entry| entry.record.clone())
            .collect::<Vec<_>>(),
        golden_records()
    );
    assert_eq!(
        records.iter().map(|entry| entry.lsn).collect::<Vec<_>>(),
        (1..=golden_records().len() as u64).collect::<Vec<_>>()
    );

    // Every segment must be decodable on its own: readers start at any
    // segment and reset the Sheet-delta codec there (§6.1, §3.8).
    for segment in &info.segments {
        let bytes =
            std::fs::read(golden.join("wal").join(format!("{:016}.log", segment.seq))).unwrap();
        let standalone = decode_segment(&bytes, segment.seq).unwrap();
        let expected: Vec<_> = records
            .iter()
            .filter(|entry| {
                entry.lsn >= segment.first_lsn && entry.lsn < segment.first_lsn + segment.records
            })
            .cloned()
            .collect();
        assert_eq!(standalone, expected, "segment {}", segment.seq);
    }
}

#[test]
fn golden_bytes_match_a_fresh_encoding() {
    let _guard = lock_golden();
    let golden = golden_dir();
    if std::env::var_os("SHEAF_BLESS").is_some() {
        write_golden(&golden);
    }
    let tmp = tempfile::tempdir().unwrap();
    let fresh = tmp.path().join("sheaf");
    write_golden(&fresh);
    compare_segments(&golden, &fresh);

    // The fixture must actually exercise both framings.
    let segments = segment_files(&golden);
    let mut raw = 0;
    let mut zstd = 0;
    for (seq, bytes) in &segments {
        for batch in split(bytes, *seq).batches {
            match batch.encoding {
                BatchEncoding::Raw => raw += 1,
                BatchEncoding::Zstd => zstd += 1,
            }
        }
    }
    assert!(raw > 0, "golden has no uncompressed batch");
    assert!(zstd > 0, "golden has no compressed batch");
    assert_eq!(segments.len(), 1, "golden should be one segment");
}
