//! Windows NTFS integration tests for `RealFs`, `PROFILE`, and `Store`.

#![cfg(windows)]

use std::fs::OpenOptions;
use std::io;
use std::os::windows::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::thread;

use sheaf_core::dirop::RelPath;
use sheaf_core::timeline::{DEFAULT_FILE_MODE, WorktreeObserver};
use sheaf_store::format::{FormatError, FormatVersion, SHEAF_DIR, open_format};
use sheaf_store::fs::{Fs, PublishMode, PublishMove, RealFs};
use sheaf_store::profile::{PROFILE_FILE, StoreProfile};
use sheaf_store::store::Store;
use sheaf_store::verify::verify;
use sheaf_store::wal::WalOptions;
use sheaf_store::worktree::{Worktree, WorktreeError};

const FILE_SHARE_RW_NO_DELETE: u32 = 1 | 2;

fn rel(path: &str) -> RelPath {
    RelPath::new(path).expect("valid test RelPath")
}

#[test]
fn sync_file_succeeds_writable_and_refuses_readonly_without_clearing_attr() {
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::new();
    let path = tmp.path().join("sample.txt");

    fs.write(&path, b"hello").unwrap();
    fs.sync_file(&path).unwrap();

    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(&path, perms).unwrap();

    let err = fs
        .sync_file(&path)
        .expect_err("read-only file cannot be opened writable for FlushFileBuffers");
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert!(
        std::fs::metadata(&path).unwrap().permissions().readonly(),
        "sync_file must never silently clear read-only attributes"
    );

    // Clear read-only before tempdir cleanup drops the file.
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_readonly(false);
    std::fs::set_permissions(&path, perms).unwrap();
}

#[test]
fn pwrite_writes_complete_bytes_at_offsets() {
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::new();
    let path = tmp.path().join("hw.bin");

    fs.write(&path, &[0u8; 16]).unwrap();
    fs.pwrite(&path, 5, b"hello").unwrap();
    fs.pwrite(&path, 14, b"world").unwrap();

    let got = fs.read(&path).unwrap();
    assert_eq!(&got[..5], &[0u8; 5]);
    assert_eq!(&got[5..10], b"hello");
    assert_eq!(&got[10..14], &[0u8; 4]);
    assert_eq!(&got[14..], b"world");
}

#[test]
fn rename_noreplace_rejects_existing_destination() {
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::new();
    let src = tmp.path().join("src.txt");
    let dst = tmp.path().join("dst.txt");

    fs.write(&src, b"new").unwrap();
    fs.write(&dst, b"existing").unwrap();

    let err = fs
        .rename_noreplace(&src, &dst)
        .expect_err("existing destination must refuse NoReplace");
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(fs.read(&src).unwrap(), b"new");
    assert_eq!(fs.read(&dst).unwrap(), b"existing");

    fs.remove_file(&dst).unwrap();
    fs.rename_noreplace(&src, &dst).unwrap();
    assert!(!fs.exists(&src));
    assert_eq!(fs.read(&dst).unwrap(), b"new");
}

#[test]
fn publish_moves_replace_and_noreplace_within_and_across_dirs() {
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::new();
    let dir_a = tmp.path().join("a");
    let dir_b = tmp.path().join("b");
    fs.create_dir(&dir_a).unwrap();
    fs.create_dir(&dir_b).unwrap();

    let a_tmp = dir_a.join("one.tmp");
    let a_dest = dir_a.join("one.txt");
    let cross_tmp = dir_a.join("two.tmp");
    let cross_dest = dir_b.join("two.txt");

    fs.write(&a_tmp, b"one-v1").unwrap();
    fs.sync_file(&a_tmp).unwrap();
    fs.write(&cross_dest, b"old-two").unwrap();
    fs.write(&cross_tmp, b"new-two").unwrap();
    fs.sync_file(&cross_tmp).unwrap();

    fs.publish_moves(&[
        PublishMove {
            from: &a_tmp,
            to: &a_dest,
            mode: PublishMode::NoReplace,
        },
        PublishMove {
            from: &cross_tmp,
            to: &cross_dest,
            mode: PublishMode::ReplaceOwned,
        },
    ])
    .unwrap();

    assert!(!fs.exists(&a_tmp));
    assert!(!fs.exists(&cross_tmp));
    assert_eq!(fs.read(&a_dest).unwrap(), b"one-v1");
    assert_eq!(fs.read(&cross_dest).unwrap(), b"new-two");
}

#[test]
fn durable_dir_and_file_lifecycle() {
    let tmp = tempfile::tempdir().unwrap();
    let fs = RealFs::new();
    let dir = tmp.path().join("sub");
    let file = dir.join("item.txt");

    fs.create_dir_durable(&dir).unwrap();
    let dup = fs
        .create_dir_durable(&dir)
        .expect_err("duplicate durable dir must fail");
    assert_eq!(dup.kind(), io::ErrorKind::AlreadyExists);

    fs.write(&file, b"data").unwrap();
    fs.sync_file(&file).unwrap();

    let rm_dir_as_file = fs
        .remove_file_durable(&dir)
        .expect_err("remove_file_durable must reject directories");
    assert_eq!(rm_dir_as_file.kind(), io::ErrorKind::IsADirectory);

    let rm_file_as_dir = fs
        .remove_dir_durable(&file)
        .expect_err("remove_dir_durable must reject regular files");
    assert_eq!(rm_file_as_dir.kind(), io::ErrorKind::NotADirectory);

    fs.remove_dir_durable(&dir)
        .expect_err("remove_dir_durable must reject non-empty directories");

    fs.remove_file_durable(&file).unwrap();
    assert!(!fs.exists(&file));

    fs.remove_dir_durable(&dir).unwrap();
    assert!(!fs.exists(&dir));
}

#[test]
fn sync_dir_returns_unsupported() {
    let tmp = tempfile::tempdir().unwrap();
    let err = RealFs::new()
        .sync_dir(tmp.path())
        .expect_err("Windows RealFs::sync_dir must fail explicitly");
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);
}

#[test]
fn competing_deny_share_handles_fail_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let fs_arc: Arc<dyn Fs> = Arc::new(RealFs::new());
    let store = Store::init(fs_arc.clone(), tmp.path()).unwrap();

    let locked = tmp.path().join("locked.txt");
    std::fs::write(&locked, b"secret").unwrap();
    let deny_read = OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(0)
        .open(&locked)
        .unwrap();

    assert!(fs_arc.read(&locked).is_err());
    let worktree = Worktree::new(fs_arc.clone(), tmp.path());
    assert!(matches!(
        worktree.image(&rel("locked.txt")),
        Err(WorktreeError::Io { .. })
    ));
    assert!(
        store.observer().observe(&rel("locked.txt")).is_err(),
        "sharing violation must propagate ObserveError instead of impersonating absence"
    );
    drop(deny_read);
    assert_eq!(fs_arc.read(&locked).unwrap(), b"secret");

    // Competing handle without FILE_SHARE_DELETE blocks durable removal cleanly.
    let target = tmp.path().join("no-delete.txt");
    fs_arc.write(&target, b"keep").unwrap();
    let deny_delete = OpenOptions::new()
        .read(true)
        .write(true)
        .share_mode(FILE_SHARE_RW_NO_DELETE)
        .open(&target)
        .unwrap();
    assert!(fs_arc.remove_file_durable(&target).is_err());
    assert!(fs_arc.exists(&target));
    drop(deny_delete);
    fs_arc.remove_file_durable(&target).unwrap();
    assert!(!fs_arc.exists(&target));
}

#[test]
fn store_init_profile_wal_blob_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let mut store = Store::init(fs.clone(), tmp.path()).unwrap();

    assert_eq!(store.format_version(), FormatVersion { major: 2, minor: 0 });
    assert_eq!(store.profile(), StoreProfile::windows_ntfs_v1());

    let sheaf = tmp.path().join(SHEAF_DIR);
    assert_eq!(
        std::fs::read_to_string(sheaf.join("FORMAT")).unwrap(),
        "sheaf-v2-store\n2.0\n"
    );
    let profile_bytes = std::fs::read(sheaf.join(PROFILE_FILE)).unwrap();
    assert_eq!(
        StoreProfile::from_toml_bytes(&profile_bytes).unwrap(),
        StoreProfile::windows_ntfs_v1()
    );

    let file_path = tmp.path().join("hello.txt");
    let content = b"hello ntfs store\n";
    fs.write(&file_path, content).unwrap();
    fs.sync_file(&file_path).unwrap();

    let plan = store
        .timeline()
        .plan_capture(
            0,
            &rel("hello.txt"),
            content,
            false,
            DEFAULT_FILE_MODE,
            1,
            None,
            None,
            &store.plan_ctx().with_actor(1),
        )
        .unwrap();
    store.commit(plan).unwrap();

    let gen_dir: PathBuf = store.gen_dir().to_path_buf();
    drop(store);

    let reopened = Store::open(fs.clone(), tmp.path()).unwrap();
    assert_eq!(reopened.format_version(), FormatVersion { major: 2, minor: 0 });
    assert!(
        reopened
            .timeline()
            .path_state(0)
            .unwrap()
            .owner(&rel("hello.txt"))
            .is_some()
    );
    drop(reopened);

    let report = verify(fs, &gen_dir, &WalOptions::default());
    assert!(report.errors().next().is_none(), "{:?}", report.problems);
}

#[test]
fn format_1_0_store_refused_with_incompatible_platform() {
    let tmp = tempfile::tempdir().unwrap();
    let sheaf = tmp.path().join(SHEAF_DIR);
    std::fs::create_dir_all(&sheaf).unwrap();
    std::fs::write(sheaf.join("FORMAT"), "sheaf-v2-store\n1.0\n").unwrap();

    let err = open_format(tmp.path()).expect_err("format 1.0 must fail closed on Windows");
    assert!(matches!(err, FormatError::IncompatiblePlatform { .. }));
}

#[test]
fn concurrent_store_init_is_exclusive() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let barrier = Arc::new(Barrier::new(4));

    let handles: Vec<_> = (0..4)
        .map(|_| {
            let root = root.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
                barrier.wait();
                Store::init(fs, &root).map(|_| ())
            })
        })
        .collect();

    let mut successes = 0usize;
    let mut failures = 0usize;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(()) => successes += 1,
            Err(_) => failures += 1,
        }
    }
    assert_eq!(successes, 1, "exactly one concurrent init must win");
    assert_eq!(failures, 3);

    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let store = Store::open(fs.clone(), &root).unwrap();
    let report = verify(fs, store.gen_dir(), &WalOptions::default());
    assert!(report.errors().next().is_none(), "{:?}", report.problems);
}

#[test]
fn guarded_displacement_undo_redo_rewind_and_remove_on_ntfs() {
    use sheaf_core::sheet::ContentKind;
    use sheaf_core::timeline::Target;
    use sheaf_store::staging::STAGING_PREFIX;

    let tmp = tempfile::tempdir().unwrap();
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let root = tmp.path();
    assert!(!fs.supports_rename_exchange());

    let mut store = Store::init(fs.clone(), root).unwrap();
    let actor = store.intern_actor("human/ntfs").unwrap();

    let c1_plan = store
        .timeline()
        .plan_capture(
            0,
            &rel("a.txt"),
            b"v1\n",
            false,
            DEFAULT_FILE_MODE,
            actor,
            None,
            None,
            &store.plan_ctx().with_timestamp(200),
        )
        .unwrap();
    let c1_id = c1_plan.plan.id;
    fs.write(&root.join("a.txt"), b"v1\n").unwrap();
    store.commit(c1_plan).unwrap();

    let c2_plan = store
        .timeline()
        .plan_capture(
            0,
            &rel("a.txt"),
            b"v2\n",
            false,
            DEFAULT_FILE_MODE,
            actor,
            None,
            None,
            &store.plan_ctx().with_timestamp(300),
        )
        .unwrap();
    let sheet_v2 = c2_plan.sheets[0].id;
    fs.write(&root.join("a.txt"), b"v2\n").unwrap();
    store.commit(c2_plan).unwrap();

    let c3_plan = store
        .timeline()
        .plan_capture(
            0,
            &rel("c.txt"),
            b"temp\n",
            false,
            DEFAULT_FILE_MODE,
            actor,
            None,
            None,
            &store.plan_ctx().with_timestamp(400),
        )
        .unwrap();
    fs.write(&root.join("c.txt"), b"temp\n").unwrap();
    store.commit(c3_plan).unwrap();
    assert_eq!(fs.read(&root.join("a.txt")).unwrap(), b"v2\n");

    let ctx_undo = store.plan_ctx().with_timestamp(500);
    let undo = store
        .timeline()
        .plan_undo(0, &Target::sheets([sheet_v2]), &ctx_undo)
        .unwrap();
    let undo_report = store.commit(undo).unwrap();
    assert!(undo_report.drift.is_empty());
    assert_eq!(fs.read(&root.join("a.txt")).unwrap(), b"v1\n");

    let ctx_redo = store.plan_ctx().with_timestamp(600);
    let redo = store
        .timeline()
        .plan_redo(0, &Target::sheets([sheet_v2]), &ctx_redo)
        .unwrap();
    let redo_report = store.commit(redo).unwrap();
    assert!(redo_report.drift.is_empty());
    assert_eq!(fs.read(&root.join("a.txt")).unwrap(), b"v2\n");

    let ctx_rewind = store.plan_ctx().with_timestamp(700);
    let rewind = store
        .timeline()
        .plan_rewind(0, c1_id, &ctx_rewind)
        .unwrap();
    let rewind_report = store.commit(rewind).unwrap();
    assert!(rewind_report.drift.is_empty());
    assert_eq!(fs.read(&root.join("a.txt")).unwrap(), b"v1\n");
    assert!(!fs.exists(&root.join("c.txt")));

    let staging_left: Vec<_> = std::fs::read_dir(root)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(STAGING_PREFIX))
        .collect();
    assert!(staging_left.is_empty(), "{staging_left:?}");

    drop(store);
    let reopened = Store::open(fs.clone(), root).unwrap();
    let file_a = reopened.timeline().path_state(0).unwrap().owner(&rel("a.txt")).unwrap();
    let proj = reopened.timeline().project(0, file_a, reopened.blobs()).unwrap().unwrap();
    assert_eq!(proj.kind, ContentKind::Text);
    assert_eq!(proj.bytes, b"v1\n");
}

#[test]
fn guarded_displacement_mid_exec_drift_preserves_concurrent_save() {
    use sheaf_core::blob::hash_bytes;
    use sheaf_core::sheet::ContentKind;
    use sheaf_core::txn::{FileImage, MaterializeStep, TxnKind, TxnPlan};
    use sheaf_store::blobs::BlobStore;
    use sheaf_store::exec::Executor;
    use sheaf_store::observations::ObservationLog;
    use sheaf_store::staging::Staging;
    use sheaf_store::wal::WalWriter;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    fs.create_dir_all(&root.join("wal")).unwrap();
    fs.create_dir_all(&root.join("blobs")).unwrap();

    let (wal, _) = WalWriter::open(fs.clone(), root.join("wal"), WalOptions::default()).unwrap();
    let blobs = BlobStore::open(fs.clone(), root.join("blobs"));
    let worktree = Worktree::new(fs.clone(), root);
    let staging = Staging::new(fs.clone(), root);
    let mut executor = Executor::new(fs.clone(), wal, blobs, worktree, staging, 3, 1, 1);

    fs.write(&root.join("a.txt"), b"old\n").unwrap();
    let plan = TxnPlan {
        id: 1,
        view: 0,
        kind: TxnKind::Undo,
        files: vec![],
        dir: Default::default(),
        writes: vec![MaterializeStep {
            path: rel("a.txt"),
            expect: Some(FileImage {
                kind: ContentKind::Text,
                blob: hash_bytes(b"old\n"),
                mode: DEFAULT_FILE_MODE,
            }),
            write: Some(FileImage {
                kind: ContentKind::Text,
                blob: hash_bytes(b"new\n"),
                mode: DEFAULT_FILE_MODE,
            }),
        }],
        dirs: vec![],
    };

    executor.set_test_hook(|_plan, wt| {
        wt.write_file(&rel("a.txt"), b"external ntfs racer\n", DEFAULT_FILE_MODE)
            .unwrap();
    });

    let mut obs = ObservationLog::default();
    let report = executor
        .execute(&plan, &[], &[(hash_bytes(b"new\n"), b"new\n".to_vec())], &mut obs)
        .unwrap();
    assert!(report.applied.is_empty());
    assert_eq!(report.drift.len(), 1);
    assert_eq!(report.drift[0].path, rel("a.txt"));
    assert_eq!(fs.read(&root.join("a.txt")).unwrap(), b"external ntfs racer\n");
}
