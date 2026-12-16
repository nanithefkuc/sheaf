//! Edge regressions for the Phase1.5/2 store APIs (contract: atomic initial
//! import, rewind branch tips, confirmed OpGroups, the live record cache,
//! strict configuration, repair-carried pending intents, and the observation
//! drain).
//!
//! Every test drives the real store facade on a real or injected filesystem
//! and asserts consumer-visible outcomes — no wiring or source-shape checks.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::Arc;

use sheaf_core::blob::hash_bytes;
use sheaf_core::chapter::ActorScope;
use sheaf_core::dirop::{DirOpKind, EntryKind, RelPath};
use sheaf_core::ids::FileId;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, Sheet, SheetFlags, SheetPayload};
use sheaf_core::timeline::{PlanCtx, Planned, Target};
use sheaf_core::txn::{DirPlan, FileImage, FilePlan, MaterializeStep, TxnKind, TxnPlan};
use sheaf_store::blobs::BlobStore;
use sheaf_store::config::StoreConfig;
use sheaf_store::exec::ExecError;
use sheaf_store::fs::{
    FaultFs, Fs, PublishMode, ensure_dir_durable, publish_file,
};
use sheaf_store::fs::RealFs;
use sheaf_store::generation;
use sheaf_store::record::{AnnotationRecord, AnnotationTarget, ConsumeBy, DriftImage, Record};
use sheaf_store::ImportEntry;
use sheaf_store::store::{Store, StoreError};
use sheaf_store::wal::{WalOptions, WalWriter};
use sheaf_store::worktree::ObservedImage;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn rel(path: &str) -> RelPath {
    RelPath::new(path).expect("test path is valid")
}

fn ctx(store: &Store) -> PlanCtx<'_> {
    store.plan_ctx().with_actor(1)
}

/// Writes a file or symlink as the caller's tool would, before the capture.
fn write_disk(fs: &dyn Fs, root: &Path, path: &str, bytes: &[u8], is_symlink: bool, mode: u32) {
    let abs = root.join(path);
    let parent = abs.parent().expect("a root-relative path has a parent");
    ensure_dir_durable(fs, parent).expect("mkdir");
    let name = abs.file_name().and_then(|n| n.to_str()).unwrap_or("tmp");
    let tmp = parent.join(format!(".tmp-write-disk-{name}"));
    let _ = fs.remove_file(&tmp);
    if is_symlink {
        let target = std::str::from_utf8(bytes).expect("symlink targets are UTF-8 in tests");
        fs.symlink(Path::new(target), &tmp).expect("symlink");
    } else {
        fs.write(&tmp, bytes).expect("write");
        fs.set_mode(&tmp, mode).expect("mode");
        fs.sync_file(&tmp).expect("sync file");
    }
    publish_file(fs, &tmp, &abs, PublishMode::ReplaceOwned).expect("publish");
}

/// Creates an (empty) tracked directory on disk, as the initial walk finds it.
fn make_dir(fs: &dyn Fs, root: &Path, path: &str, mode: u32) {
    let abs = root.join(path);
    ensure_dir_durable(fs, &abs).expect("mkdir");
    fs.set_mode(&abs, mode).expect("mode");
    match fs.sync_dir(&abs) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::Unsupported => {}
        Err(err) => panic!("sync dir: {err}"),
    }
}

/// Captures `path` against the bytes already written to disk.
fn capture(store: &mut Store, fs: &dyn Fs, root: &Path, path: &str, bytes: &[u8]) -> Planned {
    write_disk(fs, root, path, bytes, false, 0o644);
    let planned = store
        .timeline()
        .plan_capture(
            0,
            &rel(path),
            bytes,
            false,
            0o644,
            1,
            None,
            None,
            &ctx(store),
        )
        .expect("capture plans");
    store.commit(planned.clone()).expect("capture commits");
    planned
}

fn file_at(store: &Store, path: &str) -> FileId {
    store
        .timeline()
        .path_state(0)
        .expect("view exists")
        .owner(&rel(path))
        .expect("the path is live")
}

fn projector(store: &Store, path: &str) -> (ContentKind, Vec<u8>, Option<u32>) {
    let file = file_at(store, path);
    let resolved = store
        .timeline()
        .project(0, file, store.blobs())
        .expect("projection resolves")
        .expect("the path is live");
    (resolved.kind, resolved.bytes, resolved.mode)
}

fn count_records(store: &Store, predicate: fn(&Record) -> bool) -> usize {
    store.records().iter().filter(|entry| predicate(&entry.record)).count()
}

// ---------------------------------------------------------------------------
// Atomic initial import
// ---------------------------------------------------------------------------

/// One `TxnBegin` + Sheets/DirOps + the single `Import` marker + one
/// `TxnCommit`: every entry real (exec bytes, symlink, empty dirs), nothing
/// materialized, and the whole import durable across a reopen.
#[test]
fn import_entries_writes_one_atomic_import() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");

    // The initial walk found these images; import must not rewrite them.
    write_disk(&*fs, root, "a.txt", b"hello\n", false, 0o755);
    let binary: Vec<u8> = (0..64u8).map(|index| index.wrapping_mul(7)).collect();
    write_disk(&*fs, root, "data.bin", &binary, false, 0o644);
    write_disk(&*fs, root, "link", b"a.txt", true, 0o777);
    make_dir(&*fs, root, "empty", 0o755);
    make_dir(&*fs, root, "nested/deep", 0o700);

    let entries: Vec<io::Result<ImportEntry>> = vec![
        Ok(ImportEntry {
            path: rel("a.txt"),
            bytes: b"hello\n".to_vec(),
            is_symlink: false,
            mode: 0o755,
            is_dir: false,
        }),
        Ok(ImportEntry {
            path: rel("data.bin"),
            bytes: binary.clone(),
            is_symlink: false,
            mode: 0o644,
            is_dir: false,
        }),
        Ok(ImportEntry {
            path: rel("link"),
            bytes: b"a.txt".to_vec(),
            is_symlink: true,
            mode: 0o777,
            is_dir: false,
        }),
        Ok(ImportEntry {
            path: rel("empty"),
            bytes: Vec::new(),
            is_symlink: false,
            mode: 0o755,
            is_dir: true,
        }),
        Ok(ImportEntry {
            path: rel("nested/deep"),
            bytes: Vec::new(),
            is_symlink: false,
            mode: 0o700,
            is_dir: true,
        }),
    ];
    let report = store.import_entries(entries).expect("the import commits");
    // No materialization: the bytes are already on disk.
    assert!(report.applied.is_empty(), "{:?}", report.applied);
    assert!(report.skipped.is_empty(), "{:?}", report.skipped);
    assert!(report.drift.is_empty(), "{:?}", report.drift);

    drop(store);
    let store = Store::open(fs.clone(), "/repo").expect("reopen after import");

    // Exactly one transaction, exactly one Import marker naming it.
    assert_eq!(count_records(&store, |record| matches!(record, Record::TxnBegin(_))), 1);
    assert_eq!(count_records(&store, |record| matches!(record, Record::TxnCommit { .. })), 1);
    assert_eq!(count_records(&store, |record| matches!(record, Record::Import { .. })), 1);
    assert!(store.records().iter().any(|entry| matches!(
        &entry.record,
        Record::Import { txn, .. } if *txn == report.txn
    )));

    // Real bytes classify the Whole Sheets; the exec bit and the symlink are
    // preserved in the projection.
    let (kind, bytes, mode) = projector(&store, "a.txt");
    assert_eq!(kind, ContentKind::Text);
    assert_eq!(bytes, b"hello\n");
    assert_eq!(mode, Some(0o755), "the exec-mode metadata is persisted");
    let (kind, bytes, _) = projector(&store, "data.bin");
    assert_eq!(kind, ContentKind::Binary);
    assert_eq!(bytes, binary);
    let (kind, bytes, _) = projector(&store, "link");
    assert_eq!(kind, ContentKind::Symlink);
    assert_eq!(bytes, b"a.txt");

    // Empty directories are tracked Links, and nothing was rewritten.
    let dir_links: Vec<RelPath> = store
        .records()
        .iter()
        .filter_map(|entry| match &entry.record {
            Record::DirOp(op) => match &op.kind {
                DirOpKind::Link { path, entry: EntryKind::Dir } => Some(path.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert!(dir_links.contains(&rel("empty")), "{dir_links:?}");
    assert!(dir_links.contains(&rel("nested/deep")), "{dir_links:?}");
    assert!(fs.metadata(&root.join("empty")).expect("stat").is_dir);
    assert!(fs.metadata(&root.join("nested/deep")).expect("stat").is_dir);
    assert_eq!(fs.content(&root.join("a.txt")).unwrap(), b"hello\n");
}

/// An empty root still writes the Import marker — one empty transaction.
#[test]
fn import_of_an_empty_root_still_writes_the_marker() {
    let fs = Arc::new(FaultFs::new());
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    store
        .import_entries(Vec::<io::Result<ImportEntry>>::new())
        .expect("the empty import commits");
    drop(store);

    let store = Store::open(fs, "/repo").expect("reopen");
    assert_eq!(count_records(&store, |record| matches!(record, Record::Import { .. })), 1);
    assert_eq!(count_records(&store, |record| matches!(record, Record::TxnBegin(_))), 1);
    assert_eq!(count_records(&store, |record| matches!(record, Record::TxnCommit { .. })), 1);
    assert!(
        store.timeline().file_ids().next().is_none(),
        "no file may exist after an empty import"
    );
}

/// The write cap is enforced before the intent: an oversized batch is refused
/// as one batch (never split) and leaves no partial import behind.
#[test]
fn import_cap_refusal_leaves_no_partial_import() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let store = Store::init(fs.clone(), "/repo").expect("init");
    drop(store);
    fs.write(
        &Path::new("/repo/.sheaf/config.toml"),
        b"[storage]\nmax_batch_bytes = 128\n",
    )
    .expect("config");

    let mut store = Store::open(fs.clone(), "/repo").expect("open with the tiny cap");
    let big = vec![b'x'; 300];
    write_disk(&*fs, root, "big.txt", &big, false, 0o644);
    let entries = vec![Ok(ImportEntry {
        path: rel("big.txt"),
        bytes: big,
        is_symlink: false,
        mode: 0o644,
        is_dir: false,
    })];
    let err = store
        .import_entries(entries)
        .expect_err("the oversized batch is refused");
    let message = err.to_string();
    assert!(
        message.contains("cap") || message.contains("exceeds"),
        "the refusal names the write cap: {message}"
    );
    drop(store);

    let store = Store::open(fs, "/repo").expect("reopen after the refusal");
    assert_eq!(count_records(&store, |record| matches!(record, Record::Import { .. })), 0);
    assert_eq!(count_records(&store, |record| matches!(record, Record::TxnBegin(_))), 0);
    assert!(
        store.timeline().file_ids().next().is_none(),
        "no partial import may reach the timeline"
    );
}

/// An `io::Error` from the entry iterator aborts the import atomically.
#[test]
fn import_entry_error_aborts_without_partial_import() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    write_disk(&*fs, root, "a.txt", b"one\n", false, 0o644);
    let entries: Vec<io::Result<ImportEntry>> = vec![
        Ok(ImportEntry {
            path: rel("a.txt"),
            bytes: b"one\n".to_vec(),
            is_symlink: false,
            mode: 0o644,
            is_dir: false,
        }),
        Err(io::Error::other("unreadable entry")),
    ];
    let err = store.import_entries(entries).expect_err("the stream error aborts");
    let _ = err;
    drop(store);

    let store = Store::open(fs, "/repo").expect("reopen");
    assert_eq!(count_records(&store, |record| matches!(record, Record::Import { .. })), 0);
    assert_eq!(count_records(&store, |record| matches!(record, Record::TxnBegin(_))), 0);
    assert!(store.timeline().file_ids().next().is_none());
}

/// Only a fresh empty Timeline accepts an import.
#[test]
fn import_refuses_a_non_empty_timeline() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    capture(&mut store, &*fs, root, "a.txt", b"one\n");
    let entries = vec![Ok(ImportEntry {
        path: rel("b.txt"),
        bytes: b"two\n".to_vec(),
        is_symlink: false,
        mode: 0o644,
        is_dir: false,
    })];
    let _err = store.import_entries(entries).expect_err("import refuses a used timeline");
    drop(store);

    let store = Store::open(fs, "/repo").expect("reopen");
    assert_eq!(count_records(&store, |record| matches!(record, Record::Import { .. })), 0);
    // The existing history is untouched.
    let (_, bytes, _) = projector(&store, "a.txt");
    assert_eq!(bytes, b"one\n");
}

// ---------------------------------------------------------------------------
// Rewind branch tips
// ---------------------------------------------------------------------------

/// Rewinding names the abandoned state `tip-<state_lsn>`; a later edit never
/// drops it, and it survives a reopen.
#[test]
fn abandoned_tip_survives_rewind_and_later_edits() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let root = tmp.path();
    let mut store = Store::init(fs.clone(), root).expect("init");

    let first = capture(&mut store, &*fs, root, "a.txt", b"one\n");
    capture(&mut store, &*fs, root, "a.txt", b"one two\n");
    capture(&mut store, &*fs, root, "a.txt", b"one two three\n");

    let state_lsn = store.timeline().last_lsn();
    let before_masks: BTreeMap<FileId, Mask> =
        store.timeline().masks(0).expect("view exists").clone();
    let before_dir = store.timeline().dir_mask(0).expect("view exists");

    let rewind = store
        .timeline()
        .plan_rewind(0, first.plan.id, &ctx(&store))
        .expect("rewind plans");
    store.commit(rewind).expect("rewind commits");

    // The abandoned state is snapshotted in the rewind transaction itself.
    let tip_name = format!("tip-{state_lsn}");
    let branch = store
        .timeline()
        .branches()
        .get(&tip_name)
        .expect("the abandoned tip is named");
    assert_eq!(branch.at, state_lsn);
    assert_eq!(branch.masks, before_masks);
    assert_eq!(branch.dir, before_dir);
    // The rewind took effect.
    let (_, bytes, _) = projector(&store, "a.txt");
    assert_eq!(bytes, b"one\n");

    // A later edit after the rewind never drops the old tip.
    capture(&mut store, &*fs, root, "a.txt", b"one two three four\n");
    drop(store);

    let reopened = Store::open(fs, root).expect("reopen");
    let branch = reopened
        .timeline()
        .branches()
        .get(&tip_name)
        .expect("the tip survives the reopen");
    assert_eq!(branch.at, state_lsn);
    assert_eq!(branch.masks, before_masks);
    let (_, bytes, _) = projector(&reopened, "a.txt");
    assert_eq!(bytes, b"one two three four\n");
}

// ---------------------------------------------------------------------------
// Confirmed OpGroups
// ---------------------------------------------------------------------------

/// A confirmed OpGroup undoes every member in one transaction, and its
/// membership is durable replay state.
#[test]
fn confirmed_op_group_undo_covers_all_members() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");

    // Every file gets a base capture and an edit capture; the group members
    // are the edit sheets, so undoing the group restores the base states
    // (a file's first sheet can never be undone: its mask would go empty).
    capture(&mut store, &*fs, root, "a.txt", b"a base\n");
    capture(&mut store, &*fs, root, "b.txt", b"b base\n");
    capture(&mut store, &*fs, root, "sub/c.txt", b"c base\n");
    let a = capture(&mut store, &*fs, root, "a.txt", b"a edited\n");
    let b = capture(&mut store, &*fs, root, "b.txt", b"b edited\n");
    let c = capture(&mut store, &*fs, root, "sub/c.txt", b"c edited\n");
    let sheets = vec![a.sheets[0].id, b.sheets[0].id, c.sheets[0].id];

    let group = store
        .confirm_op_group(sheets.clone())
        .expect("the group is confirmed");

    // The group id is allocated from its own required record's Lsn.
    let entry = store
        .records()
        .iter()
        .find(|entry| matches!(entry.record, Record::OpGroup { .. }))
        .expect("the OpGroup record is durable");
    assert_eq!(entry.lsn, group);
    match &entry.record {
        Record::OpGroup {
            group: recorded,
            sheets: members,
        } => {
            assert_eq!(*recorded, group);
            assert_eq!(members, &sheets);
        }
        other => panic!("expected an OpGroup record, got {other:?}"),
    }

    // Timeline membership is authoritative.
    assert_eq!(store.timeline().op_group_of(a.sheets[0].id), Some(group));
    let mut expected_members = sheets.clone();
    expected_members.sort_unstable();
    assert_eq!(store.timeline().op_group_members(group), expected_members);

    // Undo the whole confirmed group in one transaction.
    let undo = store
        .timeline()
        .plan_undo(0, &Target::OpGroup(group), &ctx(&store))
        .expect("the group undo plans");
    store.commit(undo).expect("the group undo commits");

    // Every member was undone: each file is back in its base state.
    let (_, bytes, _) = projector(&store, "a.txt");
    assert_eq!(bytes, b"a base\n");
    let (_, bytes, _) = projector(&store, "b.txt");
    assert_eq!(bytes, b"b base\n");
    let (_, bytes, _) = projector(&store, "sub/c.txt");
    assert_eq!(bytes, b"c base\n");
    assert_eq!(
        store.worktree().image(&rel("a.txt")).expect("stat"),
        Some(ObservedImage::File {
            blob: hash_bytes(b"a base\n"),
            mode: 0o644,
        })
    );
    assert_eq!(
        store.worktree().image(&rel("b.txt")).expect("stat"),
        Some(ObservedImage::File {
            blob: hash_bytes(b"b base\n"),
            mode: 0o644,
        })
    );
    assert_eq!(
        store.worktree().image(&rel("sub/c.txt")).expect("stat"),
        Some(ObservedImage::File {
            blob: hash_bytes(b"c base\n"),
            mode: 0o644,
        })
    );

    // Reopen: the confirmed membership replays from its record.
    drop(store);
    let reopened = Store::open(fs, "/repo").expect("reopen");
    assert_eq!(reopened.timeline().op_group_of(a.sheets[0].id), Some(group));
    assert_eq!(
        reopened.timeline().op_group_members(group),
        expected_members
    );
    let (_, bytes, _) = projector(&reopened, "a.txt");
    assert_eq!(bytes, b"a base\n");
}

// ---------------------------------------------------------------------------
// Live record cache
// ---------------------------------------------------------------------------

/// `records()` reflects every committed write immediately — captures,
/// chapters, groups — adds no rows for a failed transaction, and never
/// duplicates rows across a reopen.
#[test]
fn records_cache_reflects_commits_immediately() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");

    let _first = capture(&mut store, &*fs, root, "a.txt", b"one\n");
    let planned = capture(&mut store, &*fs, root, "a.txt", b"one two\n");
    // The commit is visible without a reopen.
    assert!(
        store.records().iter().any(|entry| matches!(
            &entry.record,
            Record::TxnBegin(plan) if plan.id == planned.plan.id
        )),
        "the TxnBegin is in the live record cache"
    );
    assert!(store.records().iter().any(|entry| matches!(
        &entry.record,
        Record::Sheet(sheet) if sheet.id == planned.sheets[0].id
    )));
    assert!(store.records().iter().any(|entry| matches!(
        &entry.record,
        Record::TxnCommit { txn, .. } if *txn == planned.plan.id
    )));

    // Chapter writes are reflected live too.
    let chapter = store
        .stamp_chapter("mid", ActorScope::All)
        .expect("the chapter stamps");
    assert!(store.records().iter().any(|entry| matches!(
        &entry.record,
        Record::Chapter(stamped) if stamped.id == chapter.id
    )));

    // A failed transaction adds no rows: preflight drift writes nothing.
    let before = store.records().len();
    write_disk(&*fs, root, "a.txt", b"external\n", false, 0o600);
    let undo = store
        .timeline()
        .plan_undo(0, &Target::sheets([planned.sheets[0].id]), &ctx(&store))
        .expect("undo plans");
    let err = store.commit(undo).expect_err("preflight drift");
    assert!(matches!(err, StoreError::Exec(ExecError::Drift { .. })), "{err:?}");
    assert_eq!(store.records().len(), before, "a failed txn adds no rows");

    // Reopening introduces no duplicate rows.
    drop(store);
    let reopened = Store::open(fs, "/repo").expect("reopen");
    let begins: Vec<u64> = reopened
        .records()
        .iter()
        .filter_map(|entry| match &entry.record {
            Record::TxnBegin(plan) => Some(plan.id),
            _ => None,
        })
        .collect();
    let mut sorted = begins.clone();
    sorted.sort_unstable();
    assert!(
        sorted.windows(2).all(|pair| pair[0] != pair[1]),
        "no duplicated TxnBegin after reopen: {sorted:?}"
    );
    assert!(begins.contains(&planned.plan.id));
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// The configured `[capture].max_text_bytes` drives classification through
/// `plan_ctx`, not the hard default.
#[test]
fn config_max_text_bytes_drives_classification() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let store = Store::init(fs.clone(), "/repo").expect("init");
    drop(store);
    fs.write(
        &Path::new("/repo/.sheaf/config.toml"),
        b"[capture]\nmax_text_bytes = 32\n",
    )
    .expect("config");

    let mut store = Store::open(fs.clone(), "/repo").expect("open with the config");
    assert_eq!(store.plan_ctx().rules.max_text_bytes, 32);

    // Oversize valid text classifies TextLww (Whole); small text stays Text.
    let big = "x".repeat(40);
    write_disk(&*fs, root, "big.txt", big.as_bytes(), false, 0o644);
    let planned = store
        .timeline()
        .plan_capture(
            0,
            &rel("big.txt"),
            big.as_bytes(),
            false,
            0o644,
            1,
            None,
            None,
            &ctx(&store),
        )
        .expect("plans");
    store.commit(planned).expect("commits");
    let file = file_at(&store, "big.txt");
    let sheet = store
        .timeline()
        .file_dag(file)
        .expect("the dag exists")
        .get(store.timeline().mask(0, file).expect("mask").max().expect("a sheet"))
        .expect("the sheet exists");
    assert!(
        matches!(sheet.payload, SheetPayload::Whole { kind: ContentKind::TextLww, .. }),
        "oversize text is Whole{{TextLww}}: {:?}",
        sheet.payload
    );

    capture(&mut store, &*fs, root, "small.txt", b"small\n");
    let file = file_at(&store, "small.txt");
    let sheet = store
        .timeline()
        .file_dag(file)
        .expect("the dag exists")
        .get(store.timeline().mask(0, file).expect("mask").max().expect("a sheet"))
        .expect("the sheet exists");
    assert!(
        matches!(sheet.payload, SheetPayload::Whole { kind: ContentKind::Text, .. }),
        "undersize text stays Text: {:?}",
        sheet.payload
    );
}

/// Malformed known durability values fail loudly (no silent defaulting),
/// valid signed zstd levels are accepted, and unrelated sections are ignored.
#[test]
fn config_rejects_malformed_known_values() {
    let fs = Arc::new(FaultFs::new());
    let store = Store::init(fs.clone(), "/repo").expect("init");
    let sheaf = Path::new("/repo/.sheaf").to_path_buf();
    drop(store);

    // A missing file falls back to defaults.
    let config = StoreConfig::load(&*fs, &sheaf).expect("missing file defaults");
    assert_eq!(config.storage.zstd_level, 3);

    // A valid negative zstd level is accepted (i32, not wrapped).
    fs.write(&sheaf.join("config.toml"), b"[storage]\nzstd_level = -3\n").unwrap();
    let config = StoreConfig::load(&*fs, &sheaf).expect("negative zstd level is valid");
    assert_eq!(config.storage.zstd_level, -3);

    // A malformed known key fails instead of silently defaulting.
    fs.write(
        &sheaf.join("config.toml"),
        b"[storage]\nmax_batch_bytes = \"huge\"\n",
    )
    .unwrap();
    let _err = StoreConfig::load(&*fs, &sheaf).expect_err("malformed known key fails");

    // An integer that would wrap is refused.
    fs.write(
        &sheaf.join("config.toml"),
        b"[storage]\nmax_batch_bytes = 99999999999999999999999\n",
    )
    .unwrap();
    let _err = StoreConfig::load(&*fs, &sheaf).expect_err("out-of-bounds integer fails");

    // Unrelated top-level sections are ignored.
    fs.write(
        &sheaf.join("config.toml"),
        b"[capture]\nsettle_ms = 300\n[custom_other]\nexpiry = \"30d\"\n[storage]\nfsync = \"batch\"\n",
    )
    .unwrap();
    let config = StoreConfig::load(&*fs, &sheaf).expect("unrelated sections ignored");
    assert_eq!(config.storage.fsync, "batch");

    // End to end: the store refuses to open on a malformed known value.
    fs.write(
        &sheaf.join("config.toml"),
        b"[storage]\nmax_batch_bytes = \"huge\"\n",
    )
    .unwrap();
    let _err = Store::open(fs.clone(), "/repo").expect_err("malformed config fails the open");
    fs.write(&sheaf.join("config.toml"), b"[storage]\nmax_batch_bytes = 1048576\n").unwrap();
    let _store = Store::open(fs, "/repo").expect("a repaired config opens");
}

// ---------------------------------------------------------------------------
// Repair-carried pending intents
// ---------------------------------------------------------------------------

/// A latched store refuses mutation until an explicit repair; the repair
/// carries the pending intent into the fresh generation, where it resumes and
/// commits exactly once.
#[test]
fn repaired_pending_intent_resumes_in_the_new_generation() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    capture(&mut store, &*fs, root, "a.txt", b"old\n");
    let file = file_at(&store, "a.txt");
    let old_sheet = store
        .timeline()
        .mask(0, file)
        .expect("mask")
        .max()
        .expect("a sheet");
    let txn = store.next_lsn();
    drop(store);

    // A durable intent with a worktree write, and no commit: crash mid-flight.
    let sheaf = Path::new("/repo/.sheaf");
    let fs_dyn: Arc<dyn Fs> = fs.clone();
    let (gen_dir, _) = generation::resolve_current(&fs_dyn, &sheaf).expect("CURRENT resolves");
    let blobs = BlobStore::open(fs.clone(), gen_dir.join("blobs"));
    let new_hash = blobs.put(b"new\n").expect("the blob is durable");
    let (mut writer, _) =
        WalWriter::open(fs.clone(), gen_dir.join("wal"), WalOptions::default())
            .expect("wal");
    let new_sheet = Sheet {
        id: txn + 1,
        file_id: file,
        parents: [old_sheet].into_iter().collect(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::Whole {
            blob: new_hash,
            size: 4,
            kind: ContentKind::Text,
        },
    };
    let plan = TxnPlan {
        id: txn,
        kind: TxnKind::Capture,
        view: 0,
        files: vec![FilePlan {
            file,
            off: vec![old_sheet],
            on: vec![txn + 1],
        }],
        dir: DirPlan::default(),
        writes: vec![MaterializeStep {
            path: rel("a.txt"),
            expect: Some(FileImage {
                kind: ContentKind::Text,
                blob: hash_bytes(b"old\n"),
                mode: 0o644,
            }),
            write: Some(FileImage {
                kind: ContentKind::Text,
                blob: new_hash,
                mode: 0o644,
            }),
        }],
        dirs: Vec::new(),
    };
    writer
        .append_batch(&[Record::TxnBegin(plan.clone()), Record::Sheet(new_sheet)])
        .expect("the intent is appended");
    writer.sync().expect("the intent is durable");
    drop(writer);

    // Publication uncertainty latches the generation: mutation refuses.
    fs.write(
        &gen_dir.join("wal/REPAIR_REQUIRED"),
        b"simulated publication uncertainty\n",
    )
    .expect("the latch");
    let err = Store::open(fs.clone(), "/repo").expect_err("a latched store refuses mutation");
    assert!(matches!(err, StoreError::RepairRequired), "{err:?}");

    // The explicit repair builds a fresh generation above the old bound.
    let report = Store::repair(fs.clone(), "/repo").expect("the repair succeeds");
    assert_eq!(report.old_generation, 1);
    assert_eq!(report.new_generation, 2);
    assert_eq!(report.valid_cut, txn + 1, "the valid source ends at the intent");
    assert!(
        report.next_lsn > report.allocation_bound,
        "the new generation starts above the old allocation bound"
    );
    assert_eq!(
        generation::current_name(&fs_dyn, &sheaf).expect("CURRENT"),
        "gen-2"
    );
    // Queried through the store's fs: the path is virtual on FaultFs.
    assert!(fs_dyn.exists(&gen_dir), "the old generation is retained");

    // The reopened store resumes the pending intent over the reconstructed
    // snapshot+suffix stream: it commits exactly once and materializes.
    let store = Store::open(fs.clone(), "/repo").expect("open after repair");
    assert_eq!(
        store.worktree().image(&rel("a.txt")).expect("stat"),
        Some(ObservedImage::File {
            blob: hash_bytes(b"new\n"),
            mode: 0o644,
        }),
        "the interrupted step rolled forward"
    );
    let begins = store
        .records()
        .iter()
        .filter(|entry| matches!(&entry.record, Record::TxnBegin(plan) if plan.id == txn))
        .count();
    let commits = store
        .records()
        .iter()
        .filter(|entry| matches!(&entry.record, Record::TxnCommit { txn: t, .. } if *t == txn))
        .count();
    assert_eq!(begins, 1, "the intent began exactly once");
    assert_eq!(commits, 1, "the resumed intent committed exactly once");
    let doctor = store.doctor();
    assert!(doctor.pending_transactions.is_empty());
    assert!(
        doctor.is_clean(),
        "a healthy repaired generation verifies clean over snapshot+suffix: {:?}",
        doctor.problems
    );
    assert_eq!(
        store.timeline().mask(0, file).expect("mask"),
        [txn + 1].into_iter().collect::<Mask>(),
        "the mask transition applied at the commit"
    );
    let (_, bytes, _) = projector(&store, "a.txt");
    assert_eq!(bytes, b"new\n");

    // And it stays committed across further reopens.
    drop(store);
    let reopened = Store::open(fs, "/repo").expect("reopen");
    assert_eq!(
        reopened
            .records()
            .iter()
            .filter(|entry| matches!(&entry.record, Record::TxnBegin(plan) if plan.id == txn))
            .count(),
        1
    );
    let (_, bytes, _) = projector(&reopened, "a.txt");
    assert_eq!(bytes, b"new\n");
}

// ---------------------------------------------------------------------------
// Observation drain
// ---------------------------------------------------------------------------

/// An observation whose image is older than the live projection is archived
/// as a historical Whole Sheet OFF and consumed in the same commit — without
/// materializing over the current tree.
#[test]
fn newer_live_image_archives_observation_off_and_consumes() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    // The live projection is the newer image.
    capture(&mut store, &*fs, root, "a.txt", b"newer\n");
    let file = file_at(&store, "a.txt");
    drop(store);

    // Craft a committed transaction that observed older bytes mid-flight.
    let sheaf = Path::new("/repo/.sheaf");
    let fs_dyn: Arc<dyn Fs> = fs.clone();
    let (gen_dir, _) = generation::resolve_current(&fs_dyn, &sheaf).expect("CURRENT resolves");
    // The real drift flow stores the observed image's bytes durably when the
    // observation is published (Worktree::drift_image); replicate that here.
    let blobs = BlobStore::open(fs.clone(), gen_dir.join("blobs"));
    blobs.put(b"older\n").expect("the observed image is durable");
    let (mut writer, _) =
        WalWriter::open(fs.clone(), gen_dir.join("wal"), WalOptions::default())
            .expect("wal");
    let txn = writer.next_lsn();
    let plan = TxnPlan {
        id: txn,
        kind: TxnKind::Capture,
        view: 0,
        files: Vec::new(),
        dir: DirPlan::default(),
        writes: vec![MaterializeStep {
            path: rel("a.txt"),
            expect: Some(FileImage {
                kind: ContentKind::Text,
                blob: hash_bytes(b"older\n"),
                mode: 0o644,
            }),
            write: Some(FileImage {
                kind: ContentKind::Text,
                blob: hash_bytes(b"mid\n"),
                mode: 0o644,
            }),
        }],
        dirs: Vec::new(),
    };
    writer
        .append_batch(&[Record::TxnBegin(plan)])
        .expect("the begin");
    let obs_lsn = writer.next_lsn();
    writer
        .append_batch(&[Record::Drift {
            txn,
            step: 0,
            attempt: 0,
            image: DriftImage::File {
                blob: hash_bytes(b"older\n"),
                executable: false,
            },
            exhausted: false,
        }])
        .expect("the drift observation");
    writer
        .append_batch(&[Record::TxnCommit {
            txn,
            drift: vec![rel("a.txt")],
        }])
        .expect("the commit");
    writer.sync().expect("durable");
    drop(writer);

    // The drain at open archives the exact observed image and consumes it.
    let store = Store::open(fs.clone(), "/repo").expect("reopen");
    assert!(
        store.observations().is_consumed(obs_lsn),
        "the observation is consumed at commit"
    );
    assert!(
        store.gc_roots().observations.is_empty(),
        "no endless GC root: {:?}",
        store.gc_roots().observations
    );

    let observed_blob = hash_bytes(b"older\n");
    let is_archived = |record: &Record| {
        matches!(
            record,
            Record::Sheet(sheet)
                if matches!(sheet.payload, SheetPayload::Whole { blob, .. } if blob == observed_blob)
        )
    };
    let archived = store.records().iter().find(|entry| is_archived(&entry.record));
    let archived = archived.expect("the observed image is archived as a Whole Sheet");
    // Historical: it never enters the live mask.
    let mask = store.timeline().mask(0, file).expect("mask");
    assert!(
        !mask.contains({
            match &archived.record {
                Record::Sheet(sheet) => sheet.id,
                other => panic!("the archival is a Sheet, got {other:?}"),
            }
        }),
        "the archived sheet is OFF the live mask"
    );
    // The consumption rides the same transaction as the archival.
    let mut current: Option<u64> = None;
    let mut archived_txn = None;
    let mut consume_txn = None;
    for entry in store.records() {
        match &entry.record {
            Record::TxnBegin(plan) => current = Some(plan.id),
            Record::TxnCommit { .. } => current = None,
            _ => {}
        }
        if is_archived(&entry.record) {
            archived_txn = current;
        }
        if let Record::Consume { obs, .. } = &entry.record {
            if *obs == obs_lsn {
                consume_txn = current;
            }
        }
    }
    assert!(archived_txn.is_some());
    assert_eq!(archived_txn, consume_txn, "archival and consumption share one txn");

    // The current tree is never materialized over: projection and disk stay.
    let (_, bytes, _) = projector(&store, "a.txt");
    assert_eq!(bytes, b"newer\n");
    assert_eq!(fs.content(&root.join("a.txt")).unwrap(), b"newer\n");

    // Reopening neither re-drains nor duplicates the archival.
    drop(store);
    let reopened = Store::open(fs, "/repo").expect("reopen again");
    assert!(reopened.observations().is_consumed(obs_lsn));
    assert_eq!(
        reopened.records().iter().filter(|entry| is_archived(&entry.record)).count(),
        1,
        "the archival happens exactly once"
    );
}

/// An observation whose image exactly matches the captured projection is
/// consumed as `ConsumeBy::Existing` with no new sheet.
#[test]
fn matching_observation_consumes_as_existing() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    capture(&mut store, &*fs, root, "a.txt", b"one\n");
    let file = file_at(&store, "a.txt");
    drop(store);

    let sheaf = Path::new("/repo/.sheaf");
    let fs_dyn: Arc<dyn Fs> = fs.clone();
    let (gen_dir, _) = generation::resolve_current(&fs_dyn, &sheaf).expect("CURRENT resolves");
    let (mut writer, _) =
        WalWriter::open(fs.clone(), gen_dir.join("wal"), WalOptions::default())
            .expect("wal");
    let txn = writer.next_lsn();
    let plan = TxnPlan {
        id: txn,
        kind: TxnKind::Capture,
        view: 0,
        files: Vec::new(),
        dir: DirPlan::default(),
        writes: vec![MaterializeStep {
            path: rel("a.txt"),
            expect: Some(FileImage {
                kind: ContentKind::Text,
                blob: hash_bytes(b"older\n"),
                mode: 0o644,
            }),
            write: Some(FileImage {
                kind: ContentKind::Text,
                blob: hash_bytes(b"one\n"),
                mode: 0o644,
            }),
        }],
        dirs: Vec::new(),
    };
    writer.append_batch(&[Record::TxnBegin(plan)]).expect("the begin");
    let obs_lsn = writer.next_lsn();
    writer
        .append_batch(&[Record::Drift {
            txn,
            step: 0,
            attempt: 0,
            // Exactly the already-captured projection.
            image: DriftImage::File {
                blob: hash_bytes(b"one\n"),
                executable: false,
            },
            exhausted: false,
        }])
        .expect("the drift observation");
    writer
        .append_batch(&[Record::TxnCommit {
            txn,
            drift: vec![rel("a.txt")],
        }])
        .expect("the commit");
    writer.sync().expect("durable");
    drop(writer);

    let store = Store::open(fs.clone(), "/repo").expect("reopen");
    assert!(store.observations().is_consumed(obs_lsn));
    assert!(store.gc_roots().observations.is_empty());

    let consume = store
        .records()
        .iter()
        .find_map(|entry| match &entry.record {
            Record::Consume { obs, by } if *obs == obs_lsn => Some(by.clone()),
            _ => None,
        })
        .expect("the consumption record");
    match consume {
        ConsumeBy::Existing {
            file: consumed_file,
            mask,
        } => {
            assert_eq!(consumed_file, file);
            assert_eq!(mask, store.timeline().mask(0, file).expect("mask"));
        }
        other => panic!("expected ConsumeBy::Existing, got {other:?}"),
    }

    // No duplicate archival: the projection's Whole blob is stored once.
    let blob = hash_bytes(b"one\n");
    let whole_count = store
        .records()
        .iter()
        .filter(|entry| {
            matches!(
                &entry.record,
                Record::Sheet(sheet)
                    if matches!(sheet.payload, SheetPayload::Whole { blob: stored, .. } if stored == blob)
            )
        })
        .count();
    assert_eq!(whole_count, 1, "the image is not archived twice");
    let (_, bytes, _) = projector(&store, "a.txt");
    assert_eq!(bytes, b"one\n");
}

// ---------------------------------------------------------------------------
// Phase A: Annotation records, historical stamp_chapter_full, batch metadata,
// and DirOp actor attribution replay parity
// ---------------------------------------------------------------------------

#[test]
fn annotation_wal_frame_has_skippable_flag_and_survives_reopen() {
    use sheaf_store::record::{FLAG_SKIPPABLE, RecordKind};
    use sheaf_store::wal::{RECORD_HEADER_LEN, split_segment};

    let fs = Arc::new(FaultFs::new());
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    let ann = AnnotationRecord {
        target: AnnotationTarget::Chapter(1),
        external_ref: Some("turn-42".to_owned()),
        metadata: [("source".to_owned(), "agent".to_owned())]
            .into_iter()
            .collect(),
    };
    let lsn = store
        .publish_metadata(Record::Annotation(ann.clone()))
        .expect("publish annotation");
    assert_eq!(lsn, 1);

    let (gen_dir, _) =
        generation::resolve_current(&(fs.clone() as Arc<dyn Fs>), Path::new("/repo/.sheaf"))
            .expect("CURRENT");
    let seg_bytes = fs
        .read(&gen_dir.join("wal").join("0000000000000000.log"))
        .expect("segment bytes");
    let parsed = split_segment(&seg_bytes, 0).expect("split segment");
    assert_eq!(parsed.batches.len(), 1);
    let raw = &parsed.batches[0].raw;
    assert!(raw.len() >= RECORD_HEADER_LEN);
    let kind = u16::from_le_bytes([raw[4], raw[5]]);
    let flags = u16::from_le_bytes([raw[6], raw[7]]);
    assert_eq!(kind, RecordKind::Annotation.code());
    assert_ne!(flags & FLAG_SKIPPABLE, 0, "FLAG_SKIPPABLE must be set");

    let reopened = Store::open(fs.clone(), "/repo").expect("reopen");
    assert_eq!(reopened.timeline().annotations(), &[ann]);
    let ro = Store::open_read_only(fs, "/repo").expect("open_read_only");
    assert_eq!(
        ro.timeline().annotations(),
        reopened.timeline().annotations()
    );
}

#[test]
fn annotation_durable_write_and_reopen_replay_parity() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");

    // Intern two actors: annotating with the SECOND actor by name must preserve
    // ACTORS id order on reopen (actors::restore must precede replay).
    let actor1 = store.intern_actor("agent/one").expect("intern actor1");
    let actor2 = store.intern_actor("agent/two").expect("intern actor2");
    assert_ne!(actor1, 0);
    assert_ne!(actor2, actor1);

    let planned = capture(&mut store, &*fs, root, "a.txt", b"hello\n");
    let sheet_id = planned.sheets[0].id;
    let dirop_id = planned.dirops[0].id;

    // Unlink produces a standalone DirOp without a Sheet.
    fs.remove_file(&root.join("a.txt")).expect("remove disk");
    let unlink = store
        .timeline()
        .plan_unlink(0, &rel("a.txt"), &ctx(&store))
        .expect("unlink plans");
    let unlink_id = unlink.dirops[0].id;
    store.commit(unlink).expect("unlink commits");

    let ch = store
        .stamp_chapter("cp-1", ActorScope::All)
        .expect("stamp chapter");

    let ch_ann1 = AnnotationRecord {
        target: AnnotationTarget::Chapter(ch.id),
        external_ref: Some("turn-1/step-1".to_owned()),
        metadata: [
            ("source".to_owned(), "initial".to_owned()),
            ("k1".to_owned(), "v1".to_owned()),
        ]
        .into_iter()
        .collect(),
    };
    let ch_ann2 = AnnotationRecord {
        target: AnnotationTarget::Chapter(ch.id),
        external_ref: Some("turn-1/step-2".to_owned()),
        metadata: [("source".to_owned(), "final".to_owned())]
            .into_iter()
            .collect(),
    };
    let dirop_ann_by_name = AnnotationRecord {
        target: AnnotationTarget::DirOps([unlink_id].into_iter().collect()),
        external_ref: Some("turn-2/unlink".to_owned()),
        metadata: [("actor".to_owned(), "agent/two".to_owned())]
            .into_iter()
            .collect(),
    };
    let dirop_ann_by_id = AnnotationRecord {
        target: AnnotationTarget::DirOps([dirop_id].into_iter().collect()),
        external_ref: None,
        metadata: [("actor_id".to_owned(), actor1.to_string())]
            .into_iter()
            .collect(),
    };
    let sheet_ann = AnnotationRecord {
        target: AnnotationTarget::Sheets([sheet_id].into_iter().collect()),
        external_ref: Some("turn-1/sheet".to_owned()),
        metadata: [("tag".to_owned(), "create".to_owned())]
            .into_iter()
            .collect(),
    };

    store
        .publish_metadata_batch(&[
            Record::Annotation(ch_ann1),
            Record::Annotation(ch_ann2),
            Record::Annotation(dirop_ann_by_name),
            Record::Annotation(dirop_ann_by_id),
            Record::Annotation(sheet_ann),
        ])
        .expect("publish annotations");

    let check_state = |tl: &sheaf_core::timeline::Timeline| {
        let info = tl.chapter_annotation(ch.id).expect("chapter annotation");
        assert_eq!(info.external_ref.as_deref(), Some("turn-1/step-2"));
        assert_eq!(info.metadata.get("source").map(String::as_str), Some("final"));
        assert_eq!(info.metadata.get("k1").map(String::as_str), Some("v1"));

        let mut prefix_targets = tl.targets_for_external_ref_prefix("turn-1/");
        prefix_targets.sort_by_key(|t| format!("{t:?}"));
        assert!(prefix_targets.contains(&&AnnotationTarget::Chapter(ch.id)));
        assert!(prefix_targets.contains(&&AnnotationTarget::Sheets([sheet_id].into_iter().collect())));
        assert_eq!(
            tl.targets_for_external_ref_prefix("turn-2/"),
            vec![&AnnotationTarget::DirOps([unlink_id].into_iter().collect())]
        );
        assert_eq!(tl.dir_op_actor(unlink_id), Some(actor2));
        assert_eq!(tl.dir_op_actor(dirop_id), Some(actor1));
        assert_eq!(tl.actors().name(actor1), Some("agent/one"));
        assert_eq!(tl.actors().name(actor2), Some("agent/two"));
    };

    check_state(store.timeline());

    drop(store);
    let reopened = Store::open(fs.clone(), "/repo").expect("reopen");
    check_state(reopened.timeline());

    let ro = Store::open_read_only(fs, "/repo").expect("open_read_only");
    check_state(ro.timeline());
}

#[test]
fn stamp_chapter_full_historical_at_lsn_validation_and_reopen() {
    use sheaf_core::timeline::TimelineError;

    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    let actor1 = store.intern_actor("agent/one").expect("intern actor1");

    // Txn 1 creates a.txt with non-default mode 0o755 so it emits:
    // TxnBegin(p1.id), Sheet(Whole, +1), Sheet(Meta, +2), DirOp(Link, +3), TxnCommit(+4).
    write_disk(&*fs, root, "a.txt", b"v1\n", false, 0o755);
    let p1 = store
        .timeline()
        .plan_capture(
            0,
            &rel("a.txt"),
            b"v1\n",
            false,
            0o755,
            actor1,
            None,
            None,
            &store.plan_ctx().with_actor(actor1),
        )
        .expect("plan 1");
    assert_eq!(p1.sheets.len(), 2);
    assert_eq!(p1.dirops.len(), 1);
    let p1_hi = p1.dirops[0].id;
    assert_eq!(p1_hi, p1.plan.id + 3);
    store.commit(p1.clone()).expect("commit 1");

    // Txn 2 edits a.txt after Txn 1.
    write_disk(&*fs, root, "a.txt", b"v2\n", false, 0o755);
    let p2 = store
        .timeline()
        .plan_capture(
            0,
            &rel("a.txt"),
            b"v2\n",
            false,
            0o755,
            actor1,
            None,
            None,
            &store.plan_ctx().with_actor(actor1),
        )
        .expect("plan 2");
    let p2_sheet = p2.sheets[0].id;
    store.commit(p2).expect("commit 2");

    let lsn_before = store.next_lsn();
    let count_before = store.records().len();

    // 1. Future LSN rejected without touching WAL.
    let future = store.timeline().last_lsn() + 1;
    let err = store
        .stamp_chapter_full(
            0,
            "future",
            ActorScope::All,
            false,
            Some(future),
            Some("turn-bad".into()),
            BTreeMap::new(),
        )
        .unwrap_err();
    assert!(
        matches!(err, StoreError::InvalidChapterLsn { at_lsn, .. } if at_lsn == future),
        "{err:?}"
    );
    assert_eq!(store.next_lsn(), lsn_before);
    assert_eq!(store.records().len(), count_before);

    // 2. Mid-transaction LSNs inside Txn 1 (TxnBegin, Sheet1, Sheet2) rejected without touching WAL.
    for mid in [p1.plan.id, p1.plan.id + 1, p1.plan.id + 2] {
        let err = store
            .stamp_chapter_full(
                0,
                "mid",
                ActorScope::All,
                false,
                Some(mid),
                None,
                [("k".to_owned(), "v".to_owned())].into_iter().collect(),
            )
            .unwrap_err();
        assert!(
            matches!(err, StoreError::InvalidChapterLsn { at_lsn, .. } if at_lsn == mid),
            "mid={mid}: {err:?}"
        );
        assert_eq!(store.next_lsn(), lsn_before);
        assert_eq!(store.records().len(), count_before);
    }

    // 3. UnknownView rejected BEFORE WAL publish (both historical and live).
    for at in [Some(p1_hi), None] {
        let err = store
            .stamp_chapter_full(999, "bad-view", ActorScope::All, false, at, None, BTreeMap::new())
            .unwrap_err();
        assert!(
            matches!(err, StoreError::Timeline(TimelineError::UnknownView(999))),
            "{err:?}"
        );
        assert_eq!(store.next_lsn(), lsn_before);
        assert_eq!(store.records().len(), count_before);
    }

    // 4. Txn 1's final Sheet/DirOp LSN (`p1_hi`) is accepted as a valid boundary.
    let wal_lsn = store.next_lsn();
    let meta: BTreeMap<String, String> = [
        ("source".to_owned(), "turn".to_owned()),
        ("agent".to_owned(), "claude".to_owned()),
    ]
    .into_iter()
    .collect();
    let chapter = store
        .stamp_chapter_full(
            0,
            "after-create",
            ActorScope::Actor(actor1),
            true,
            Some(p1_hi),
            Some("turn-1/after-create".to_owned()),
            meta.clone(),
        )
        .expect("historical chapter stamps at p1_hi");
    assert_eq!(chapter.id, wal_lsn);
    assert_eq!(chapter.lsn, p1_hi);
    assert!(chapter.pinned);
    assert!(store.timeline().last_lsn() >= wal_lsn);
    assert_eq!(store.next_lsn(), wal_lsn + 2); // Chapter + Annotation

    let check_replayed = |tl: &sheaf_core::timeline::Timeline| {
        assert!(tl.last_lsn() >= wal_lsn);
        let found = tl
            .chapters()
            .iter()
            .find(|c| c.id == wal_lsn)
            .expect("chapter present");
        assert_eq!(found, &chapter);
        let ann = tl.chapter_annotation(chapter.id).expect("annotation present");
        assert_eq!(ann.external_ref.as_deref(), Some("turn-1/after-create"));
        assert_eq!(ann.metadata, meta);
        assert_eq!(
            tl.targets_for_external_ref_prefix("turn-1/"),
            vec![&AnnotationTarget::Chapter(chapter.id)]
        );
        // Chapter starts at p1_hi, so undoing it targets only Txn 2 (`p2_sheet`), not Txn 1.
        let undo = tl
            .plan_undo(
                0,
                &Target::ChapterId {
                    id: chapter.id,
                    all_actors: false,
                },
                &PlanCtx::new(wal_lsn + 10).with_blobs(store.blobs()),
            )
            .expect("undo plans");
        assert_eq!(undo.plan.files.len(), 1);
        assert_eq!(undo.plan.files[0].off, vec![p2_sheet]);
        assert!(undo.plan.dir.off.is_empty());
    };

    check_replayed(store.timeline());

    let reopened = Store::open(fs.clone(), "/repo").expect("reopen");
    check_replayed(reopened.timeline());

    let ro = Store::open_read_only(fs, "/repo").expect("open_read_only");
    check_replayed(ro.timeline());
}

#[test]
fn stamp_chapter_full_rejects_expired_reference_before_wal_write() {
    use sheaf_core::timeline::TimelineError;

    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");

    let mut commit_at = |bytes: &[u8], ts: u64| {
        write_disk(&*fs, root, "a.txt", bytes, false, 0o644);
        let ctx = store.plan_ctx().with_actor(1).with_timestamp(ts);
        let planned = store
            .timeline()
            .plan_capture(0, &rel("a.txt"), bytes, false, 0o644, 1, None, None, &ctx)
            .expect("plan");
        let end_lsn = planned
            .sheets
            .iter()
            .map(|s| s.id)
            .chain(planned.dirops.iter().map(|d| d.id))
            .max()
            .unwrap();
        store.commit(planned).expect("commit");
        end_lsn
    };

    let v1_end = commit_at(b"one\n", 10);
    let _v2_end = commit_at(b"one two\n", 20);
    let _v3_end = commit_at(b"one two three\n", 30);

    // Run GC regenesis across all three sheets so historical masks at v1_end expire.
    let report = store.gc(false, Some(0), 100).expect("gc runs");
    assert_eq!(report.regeneses_applied, 1);

    let lsn_before = store.next_lsn();
    let count_before = store.records().len();

    let err = store
        .stamp_chapter_full(
            0,
            "expired",
            ActorScope::All,
            false,
            Some(v1_end),
            Some("turn-expired".to_owned()),
            [("k".to_owned(), "v".to_owned())].into_iter().collect(),
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::Timeline(TimelineError::ExpiredReference { lsn, .. }) if lsn == v1_end
        ),
        "expected ExpiredReference before WAL publish, got {err:?}"
    );
    assert_eq!(store.next_lsn(), lsn_before);
    assert_eq!(store.records().len(), count_before);
}

#[test]
fn publish_metadata_batch_atomic_multi_record_and_reopen_parity() {
    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");

    // Empty batch is rejected cleanly without touching WAL.
    let before = store.next_lsn();
    assert!(store.publish_metadata_batch(&[]).is_err());
    assert_eq!(store.next_lsn(), before);

    // Commit a.txt, commit b.txt, then rewind view 0 to `at_a` so b_sheet/b_dirop
    // exist in the timeline but are OFF in view 0 when view 1 spawns.
    let _p_a = capture(&mut store, &*fs, root, "a.txt", b"alpha\n");
    let at_a = store.timeline().last_lsn();
    let p_b = capture(&mut store, &*fs, root, "b.txt", b"beta\n");
    let b_file = p_b.sheets[0].file_id;
    let b_sheet = p_b.sheets[0].id;
    let b_dirop = p_b.dirops[0].id;
    let rewind_b = store
        .timeline()
        .plan_rewind(0, at_a, &ctx(&store))
        .expect("rewind b plans");
    store.commit(rewind_b).expect("rewind b commits");
    let at_state1 = store.timeline().last_lsn();

    // Atomically spawn view 1 from view 0, turn b.txt's sheet + dirop back on
    // in view 1 with txn: None, and attach a View annotation.
    let first_lsn = store
        .publish_metadata_batch(&[
            Record::ViewSpawn {
                view: 1,
                name: "child".to_owned(),
                parent: 0,
                at_lsn: at_state1,
                root: ".sheaf/views/child".to_owned(),
            },
            Record::MaskTransition {
                view: 1,
                file: b_file,
                on: [b_sheet].into_iter().collect(),
                off: Mask::new(),
                txn: None,
            },
            Record::DirMaskTransition {
                view: 1,
                on: [b_dirop].into_iter().collect(),
                off: Mask::new(),
                txn: None,
            },
            Record::Annotation(AnnotationRecord {
                target: AnnotationTarget::View(1),
                external_ref: Some("view/child".to_owned()),
                metadata: [("purpose".to_owned(), "promotion-test".to_owned())]
                    .into_iter()
                    .collect(),
            }),
        ])
        .expect("batch publishes");

    assert_eq!(store.next_lsn(), first_lsn + 4);

    let check_view = |tl: &sheaf_core::timeline::Timeline| {
        assert_eq!(
            tl.mask(1, b_file).expect("mask"),
            [b_sheet].into_iter().collect::<Mask>()
        );
        // txn: None in MaskTransition used the record's own published WAL LSN (`first_lsn + 1`),
        // so before it (`first_lsn`) b_file is empty, and at `first_lsn + 1` it has `b_sheet`.
        assert!(tl.mask_at(1, b_file, first_lsn).unwrap().is_empty());
        assert_eq!(
            tl.mask_at(1, b_file, first_lsn + 1).unwrap(),
            [b_sheet].into_iter().collect::<Mask>()
        );
        // txn: None in DirMaskTransition used `first_lsn + 2`.
        assert!(!tl.dir_mask_at(1, first_lsn + 1).unwrap().contains(b_dirop));
        assert!(tl.dir_mask_at(1, first_lsn + 2).unwrap().contains(b_dirop));
        assert!(tl.path_state(1).unwrap().owner(&rel("a.txt")).is_some());
        assert!(tl.path_state(1).unwrap().owner(&rel("b.txt")).is_some());
        let ann = tl.view_annotation(1).expect("view annotation");
        assert_eq!(ann.external_ref.as_deref(), Some("view/child"));
        assert_eq!(
            ann.metadata.get("purpose").map(String::as_str),
            Some("promotion-test")
        );
    };

    check_view(store.timeline());

    drop(store);
    let reopened = Store::open(fs.clone(), "/repo").expect("reopen");
    check_view(reopened.timeline());

    let ro = Store::open_read_only(fs, "/repo").expect("open_read_only");
    check_view(ro.timeline());
}

#[test]
fn dir_op_actors_live_vs_reopen_parity() {
    use sheaf_core::dirop::DirOp;

    let fs = Arc::new(FaultFs::new());
    let root = Path::new("/repo");
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    let actor1 = store.intern_actor("agent/one").expect("actor1");
    let actor2 = store.intern_actor("agent/two").expect("actor2");

    // 1. Committed multi-file transaction with mixed actors + sibling DirOps:
    //    d1 matches file1 (actor1), d2 matches file2 (actor2), d_dir_mixed (file 3) has no unique actor -> None.
    let txn1 = store.next_lsn();
    let f1: FileId = 1;
    let f2: FileId = 2;
    let f_extra: FileId = 3;
    let s1 = Sheet {
        id: txn1 + 1,
        file_id: f1,
        parents: Mask::new(),
        actor: actor1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 1,
        payload: SheetPayload::Whole {
            blob: store.blobs().put(b"f1").unwrap(),
            size: 2,
            kind: ContentKind::Text,
        },
    };
    let s2 = Sheet {
        id: txn1 + 2,
        file_id: f2,
        parents: Mask::new(),
        actor: actor2,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 1,
        payload: SheetPayload::Whole {
            blob: store.blobs().put(b"f2").unwrap(),
            size: 2,
            kind: ContentKind::Text,
        },
    };
    let d1 = DirOp {
        id: txn1 + 3,
        file_id: f1,
        parent: None,
        kind: DirOpKind::Link {
            path: rel("f1.txt"),
            entry: EntryKind::File,
        },
    };
    let d2 = DirOp {
        id: txn1 + 4,
        file_id: f2,
        parent: None,
        kind: DirOpKind::Link {
            path: rel("f2.txt"),
            entry: EntryKind::File,
        },
    };
    let d_dir_mixed = DirOp {
        id: txn1 + 5,
        file_id: f_extra,
        parent: None,
        kind: DirOpKind::Link {
            path: rel("empty_dir"),
            entry: EntryKind::Dir,
        },
    };
    let plan1 = TxnPlan {
        id: txn1,
        kind: TxnKind::Capture,
        view: 0,
        files: vec![
            FilePlan {
                file: f1,
                off: Vec::new(),
                on: vec![s1.id],
            },
            FilePlan {
                file: f2,
                off: Vec::new(),
                on: vec![s2.id],
            },
        ],
        dir: DirPlan {
            off: Vec::new(),
            on: vec![d1.id, d2.id, d_dir_mixed.id],
        },
        writes: Vec::new(),
        dirs: Vec::new(),
    };
    let planned1 = Planned {
        plan: plan1,
        sheets: vec![s1, s2],
        dirops: vec![d1.clone(), d2.clone(), d_dir_mixed.clone()],
        blobs: Vec::new(),
        cascade: None,
        session: None,
        compact: None,
        regenesis: None,
    };
    store.commit(planned1).expect("commit mixed multi-file txn");
    write_disk(&*fs, root, "f1.txt", b"f1", false, 0o644);
    write_disk(&*fs, root, "f2.txt", b"f2", false, 0o644);
    make_dir(&*fs, root, "empty_dir", 0o755);

    // 2. Single-actor transaction with a sibling DirOp on a distinct file_id (dir Link):
    //    unique_actor fallback assigns actor2 to the dir Link.
    let txn2 = store.next_lsn();
    let f3: FileId = 4;
    let f_dir2: FileId = 5;
    let s3 = Sheet {
        id: txn2 + 1,
        file_id: f3,
        parents: Mask::new(),
        actor: actor2,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 2,
        payload: SheetPayload::Whole {
            blob: store.blobs().put(b"f3").unwrap(),
            size: 2,
            kind: ContentKind::Text,
        },
    };
    let d3 = DirOp {
        id: txn2 + 2,
        file_id: f3,
        parent: None,
        kind: DirOpKind::Link {
            path: rel("sub/f3.txt"),
            entry: EntryKind::File,
        },
    };
    let d_dir_single = DirOp {
        id: txn2 + 3,
        file_id: f_dir2,
        parent: None,
        kind: DirOpKind::Link {
            path: rel("sub_empty"),
            entry: EntryKind::Dir,
        },
    };
    let plan2 = TxnPlan {
        id: txn2,
        kind: TxnKind::Capture,
        view: 0,
        files: vec![FilePlan {
            file: f3,
            off: Vec::new(),
            on: vec![s3.id],
        }],
        dir: DirPlan {
            off: Vec::new(),
            on: vec![d3.id, d_dir_single.id],
        },
        writes: Vec::new(),
        dirs: Vec::new(),
    };
    let planned2 = Planned {
        plan: plan2,
        sheets: vec![s3],
        dirops: vec![d3.clone(), d_dir_single.clone()],
        blobs: Vec::new(),
        cascade: None,
        session: None,
        compact: None,
        regenesis: None,
    };
    store.commit(planned2).expect("commit single-actor txn");
    write_disk(&*fs, root, "sub/f3.txt", b"f3", false, 0o644);
    make_dir(&*fs, root, "sub_empty", 0o755);

    // 3. Standalone DirOp (move) with AnnotationTarget::DirOps `"actor"` metadata.
    let ch = store
        .stamp_chapter("before-move", ActorScope::Actor(actor1))
        .expect("stamp");
    let mv = store
        .timeline()
        .plan_move(0, &rel("f1.txt"), &rel("f1_renamed.txt"), &ctx(&store))
        .expect("plan move");
    let mv_id = mv.dirops[0].id;
    store.commit(mv).expect("commit move");
    publish_file(
        &*fs,
        &Path::new("/repo/f1.txt"),
        &Path::new("/repo/f1_renamed.txt"),
        PublishMode::ReplaceOwned,
    )
    .expect("move on disk");
    assert_eq!(store.timeline().dir_op_actor(mv_id), None);
    store
        .publish_metadata(Record::Annotation(AnnotationRecord {
            target: AnnotationTarget::DirOps([mv_id].into_iter().collect()),
            external_ref: Some("turn-move".to_owned()),
            metadata: [("actor".to_owned(), "agent/one".to_owned())]
                .into_iter()
                .collect(),
        }))
        .expect("annotate move");

    let assert_actors = |tl: &sheaf_core::timeline::Timeline, blobs: &BlobStore| {
        assert_eq!(tl.dir_op_actor(d1.id), Some(actor1));
        assert_eq!(tl.dir_op_actor(d2.id), Some(actor2));
        assert_eq!(tl.dir_op_actor(d_dir_mixed.id), None);
        assert_eq!(tl.dir_op_actor(d3.id), Some(actor2));
        assert_eq!(tl.dir_op_actor(d_dir_single.id), Some(actor2));
        assert_eq!(tl.dir_op_actor(mv_id), Some(actor1));

        // Actor-scoped chapter undo includes the annotated standalone move.
        let undo = tl
            .plan_undo(
                0,
                &Target::ChapterId {
                    id: ch.id,
                    all_actors: false,
                },
                &PlanCtx::new(1000).with_blobs(blobs),
            )
            .expect("undo plans");
        assert_eq!(undo.plan.dir.off, vec![mv_id]);
    };

    assert_actors(store.timeline(), store.blobs());

    drop(store);
    let reopened = Store::open(fs.clone(), "/repo").expect("reopen");
    assert_actors(reopened.timeline(), reopened.blobs());
    drop(reopened);

    // 4. Append an UNCOMMITTED TxnBegin + Sheet + DirOp directly to WAL and verify
    //    ReadOnlyStore does NOT attribute the uncommitted DirOp.
    let (gen_dir, _) =
        generation::resolve_current(&(fs.clone() as Arc<dyn Fs>), Path::new("/repo/.sheaf"))
            .expect("CURRENT");
    let (mut writer, _) =
        WalWriter::open(fs.clone(), gen_dir.join("wal"), WalOptions::default()).expect("wal");
    let uncomm_txn = writer.next_lsn();
    let uncomm_sheet = Sheet {
        id: uncomm_txn + 1,
        file_id: 99,
        parents: Mask::new(),
        actor: actor1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 3,
        payload: SheetPayload::Meta { mode: 0o644 },
    };
    let uncomm_dirop = DirOp {
        id: uncomm_txn + 2,
        file_id: 99,
        parent: None,
        kind: DirOpKind::Link {
            path: rel("uncommitted.txt"),
            entry: EntryKind::File,
        },
    };
    let uncomm_plan = TxnPlan {
        id: uncomm_txn,
        kind: TxnKind::Capture,
        view: 0,
        files: vec![FilePlan {
            file: 99,
            off: Vec::new(),
            on: vec![uncomm_sheet.id],
        }],
        dir: DirPlan {
            off: Vec::new(),
            on: vec![uncomm_dirop.id],
        },
        writes: Vec::new(),
        dirs: Vec::new(),
    };
    writer
        .append_batch(&[
            Record::TxnBegin(uncomm_plan),
            Record::Sheet(uncomm_sheet),
            Record::DirOp(uncomm_dirop.clone()),
        ])
        .expect("append uncommitted batch");
    writer.sync().expect("sync uncommitted");
    drop(writer);

    let ro = Store::open_read_only(fs, "/repo").expect("open_read_only");
    assert_actors(ro.timeline(), ro.blobs());
    assert_eq!(ro.timeline().dir_op_actor(uncomm_dirop.id), None);
}
