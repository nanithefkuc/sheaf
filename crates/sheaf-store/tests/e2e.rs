//! End-to-end store tests: round trip, crash matrix, and drift recovery
//! (design §3.9, §6.1, I1, I2, I5, §10.1 #11).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use sheaf_core::blob::hash_bytes;
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::Lsn;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::ContentKind;
use sheaf_core::timeline::{DEFAULT_FILE_MODE, PlanCtx, Planned, Target, Timeline};
use sheaf_core::txn::{FileImage, TxnKind};
use sheaf_store::exec::ExecError;
use sheaf_store::fs::{
    CrashMode, Fault, FaultFs, Fs, PublishMode, RealFs, ensure_dir_durable, publish_file,
};
use sheaf_store::store::{Store, StoreError};
use sheaf_store::worktree::{Worktree, matches};

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

fn ctx(store: &Store) -> PlanCtx<'_> {
    store.plan_ctx().with_actor(1)
}

/// Writes a file or symlink as the caller's tool would, before the capture is
/// committed (§4.4: the tool writes, then reports the capture).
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

fn move_disk(fs: &dyn Fs, root: &Path, from: &str, to: &str) {
    let from = root.join(from);
    let to = root.join(to);
    let parent = to.parent().expect("a root-relative path has a parent");
    ensure_dir_durable(fs, parent).expect("mkdir");
    publish_file(fs, &from, &to, PublishMode::ReplaceOwned).expect("publish rename");
}

fn unlink_disk(fs: &dyn Fs, root: &Path, path: &str) {
    let abs = root.join(path);
    fs.remove_file_durable(&abs).expect("remove");
}

fn capture(
    store: &mut Store,
    fs: &dyn Fs,
    root: &Path,
    path: &str,
    bytes: &[u8],
    is_symlink: bool,
    mode: u32,
) -> Planned {
    write_disk(fs, root, path, bytes, is_symlink, mode);
    let planned = store
        .timeline()
        .plan_capture(
            0,
            &p(path),
            bytes,
            is_symlink,
            mode,
            1,
            None,
            None,
            &ctx(store),
        )
        .expect("capture plans");
    store.commit(planned.clone()).expect("capture commits");
    planned
}

fn file_at(store: &Store, view: u32, path: &str) -> u64 {
    store
        .timeline()
        .path_state(view)
        .expect("view exists")
        .owner(&p(path))
        .expect("the path is live")
}

fn projector(store: &Store, view: u32, path: &str) -> Projection {
    let file = file_at(store, view, path);
    store
        .timeline()
        .project(view, file, store.blobs())
        .expect("projection resolves")
        .map(|resolved| (resolved.kind, resolved.bytes, resolved.mode))
}

fn observed_blob(store: &Store, path: &str) -> Option<sheaf_core::blob::BlobHash> {
    match store
        .worktree()
        .image(&p(path))
        .expect("the worktree is readable")
    {
        Some(sheaf_store::worktree::ObservedImage::File { blob, .. })
        | Some(sheaf_store::worktree::ObservedImage::Symlink { blob, .. }) => Some(blob),
        _ => None,
    }
}

type Projection = Option<(ContentKind, Vec<u8>, Option<u32>)>;

/// Per-view masks, dir masks, path states, and projections.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Snapshot {
    views: Vec<u32>,
    masks: BTreeMap<u32, BTreeMap<u64, Mask>>,
    dirs: BTreeMap<u32, Mask>,
    paths: BTreeMap<u32, BTreeMap<u64, (Option<RelPath>, EntryKind)>>,
    projections: BTreeMap<u32, BTreeMap<u64, Projection>>,
}

fn snapshot(timeline: &Timeline, blobs: &dyn sheaf_core::blob::BlobSource) -> Snapshot {
    let views: Vec<u32> = timeline.view_ids().collect();
    let mut masks = BTreeMap::new();
    let mut dirs = BTreeMap::new();
    let mut paths = BTreeMap::new();
    let mut projections = BTreeMap::new();
    for &view in &views {
        let view_masks = timeline.masks(view).expect("view exists").clone();
        let mut view_projections = BTreeMap::new();
        for &file in view_masks.keys() {
            view_projections.insert(
                file,
                timeline
                    .project(view, file, blobs)
                    .expect("projection resolves")
                    .map(|resolved| (resolved.kind, resolved.bytes, resolved.mode)),
            );
        }
        masks.insert(view, view_masks);
        dirs.insert(view, timeline.dir_mask(view).expect("view exists"));
        paths.insert(
            view,
            timeline
                .path_state(view)
                .expect("view exists")
                .iter()
                .map(|(file, entry)| (file, (Some(entry.path.clone()), entry.entry)))
                .collect(),
        );
        projections.insert(view, view_projections);
    }
    Snapshot {
        views,
        masks,
        dirs,
        paths,
        projections,
    }
}

fn assert_i1(store: &Store) {
    assert_i1_view(store, 0);
}

fn assert_i1_view(store: &Store, view: u32) {
    let paths = store.timeline().path_state(view).expect("view exists");
    for (file, entry) in paths.iter() {
        if entry.entry != EntryKind::File {
            continue;
        }
        let projected = store
            .timeline()
            .project(view, file, store.blobs())
            .expect("projection resolves");
        let expect = projected.as_ref().map(|resolved| FileImage {
            kind: resolved.kind,
            blob: hash_bytes(&resolved.bytes),
            mode: resolved.mode.unwrap_or(DEFAULT_FILE_MODE),
        });
        let observed = store
            .worktree()
            .image(&entry.path)
            .expect("the worktree is readable");
        assert!(
            matches(observed.as_ref(), expect.as_ref()),
            "I1 violated at {} (view {view}): observed {observed:?}, projected {expect:?}",
            entry.path
        );
    }
}

fn assert_bytes(store: &Store, path: &str, bytes: &[u8]) {
    let projected = projector(store, 0, path).expect("the path projects");
    assert_eq!(projected.1, bytes, "projection of {path}");
    assert_eq!(
        observed_blob(store, path),
        Some(hash_bytes(bytes)),
        "disk content of {path}"
    );
}

// ---------------------------------------------------------------------------
// (a) Round trip on RealFs
// ---------------------------------------------------------------------------

#[test]
fn real_fs_round_trip_replays_to_the_same_timeline() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let mut store = Store::init(fs.clone(), tmp.path()).expect("init");

    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "notes.txt",
        b"first\n",
        false,
        0o644,
    );
    let edit_one = capture(
        &mut store,
        &*fs,
        tmp.path(),
        "notes.txt",
        b"first\nsecond\n",
        false,
        0o644,
    );
    let edit_two = capture(
        &mut store,
        &*fs,
        tmp.path(),
        "notes.txt",
        b"first\nsecond\nthird\n",
        false,
        0o644,
    );
    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "bin.dat",
        b"\0\x01\x02binary",
        false,
        0o644,
    );
    #[cfg(unix)]
    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "link",
        b"notes.txt",
        true,
        0o777,
    );
    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "sub/dir/file.txt",
        b"nested\n",
        false,
        0o644,
    );
    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "log.txt",
        b"log\n",
        false,
        0o644,
    );
    let log_edit = capture(
        &mut store,
        &*fs,
        tmp.path(),
        "log.txt",
        b"log line\n",
        false,
        0o644,
    );

    // Undo/redo on a file unrelated to the compacted run.
    let undo = store
        .timeline()
        .plan_undo(0, &Target::sheets([log_edit.sheets[0].id]), &ctx(&store))
        .expect("undo plans");
    store.commit(undo).expect("undo commits");
    assert_eq!(projector(&store, 0, "log.txt").expect("live").1, b"log\n");
    let redo = store
        .timeline()
        .plan_redo(0, &Target::sheets([log_edit.sheets[0].id]), &ctx(&store))
        .expect("redo plans");
    store.commit(redo).expect("redo commits");

    // Rename and delete; the tool has already done both on disk.
    move_disk(&*fs, tmp.path(), "notes.txt", "renamed.txt");
    unlink_disk(&*fs, tmp.path(), "bin.dat");
    let rename = store
        .timeline()
        .plan_move(0, &p("notes.txt"), &p("renamed.txt"), &ctx(&store))
        .expect("rename plans");
    let rename_lsn = rename.plan.id;
    store.commit(rename).expect("rename commits");
    let unlink = store
        .timeline()
        .plan_unlink(0, &p("bin.dat"), &ctx(&store))
        .expect("delete plans");
    store.commit(unlink).expect("delete commits");

    // Compact the sequential text run.
    let members: Mask = [edit_one.sheets[0].id, edit_two.sheets[0].id]
        .into_iter()
        .collect();
    let file = file_at(&store, 0, "renamed.txt");
    let compact = store
        .timeline()
        .plan_compact(file, &members, &ctx(&store))
        .expect("the run compacts");
    assert_eq!(compact.plan.kind, TxnKind::Compact);
    store.commit(compact).expect("compact commits");
    assert_bytes(&store, "renamed.txt", b"first\nsecond\nthird\n");

    // Rewind to the rename transaction: the delete is undone (bin.dat comes
    // back) and the compacted run projects through the alias table.
    let rewind = store
        .timeline()
        .plan_rewind(0, rename_lsn, &ctx(&store))
        .expect("rewind plans");
    store.commit(rewind).expect("rewind commits");
    assert_bytes(&store, "renamed.txt", b"first\nsecond\nthird\n");
    assert_bytes(&store, "bin.dat", b"\0\x01\x02binary");
    assert_bytes(&store, "log.txt", b"log line\n");
    assert_bytes(&store, "sub/dir/file.txt", b"nested\n");
    #[cfg(unix)]
    {
        let link_file = file_at(&store, 0, "link");
        let link = store
            .timeline()
            .project(0, link_file, store.blobs())
            .expect("projection")
            .expect("the symlink is live");
        assert_eq!(link.kind, ContentKind::Symlink);
        assert_eq!(link.bytes, b"notes.txt");
    }

    assert_i1(&store);
    let live = snapshot(store.timeline(), store.blobs());
    drop(store);

    // Reopen and compare.
    let reopened = Store::open(fs, tmp.path()).expect("reopen");
    let replayed = snapshot(reopened.timeline(), reopened.blobs());
    assert_eq!(replayed, live, "the replayed timeline equals the live one");
    assert_i1(&reopened);
    assert_bytes(&reopened, "renamed.txt", b"first\nsecond\nthird\n");
    assert_bytes(&reopened, "sub/dir/file.txt", b"nested\n");
    assert_bytes(&reopened, "bin.dat", b"\0\x01\x02binary");
    assert_eq!(
        projector(&reopened, 0, "log.txt").expect("live").1,
        b"log line\n"
    );
}

// ---------------------------------------------------------------------------
// (c) Drift
// ---------------------------------------------------------------------------

#[test]
fn startup_reconciliation_captures_external_bytes_once() {
    let fs = Arc::new(FaultFs::new());
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    capture(
        &mut store,
        &*fs,
        Path::new("/repo"),
        "a.txt",
        b"one\n",
        false,
        0o644,
    );
    let file = file_at(&store, 0, "a.txt");
    let old_mask = store.timeline().mask(0, file).unwrap();

    // An external writer replaces the file; persist it and simulate a crash.
    fs.write(Path::new("/repo/a.txt"), b"external\n").unwrap();
    fs.sync_file(Path::new("/repo/a.txt")).unwrap();
    fs.set_crash_mode(CrashMode::Drop);
    fs.crash();
    drop(store);

    let store = Store::open(fs.clone(), "/repo").expect("reopen");
    let recovered = Store::open(fs, "/repo").expect("second reopen");
    assert_eq!(
        projector(&store, 0, "a.txt").expect("live").1,
        b"external\n",
        "the external bytes became history"
    );
    let mask = store.timeline().mask(0, file).unwrap();
    assert!(mask.len() > old_mask.len());
    let new_id = mask.difference(&old_mask).max().expect("a new sheet");
    let sheet = store
        .timeline()
        .file_dag(file)
        .unwrap()
        .get(new_id)
        .expect("the recovery sheet is stored");
    assert_eq!(sheet.actor, store.recovery_actor());
    assert_eq!(
        projector(&recovered, 0, "a.txt").expect("live").1,
        b"external\n",
        "recovery is idempotent: no second capture"
    );
    assert_eq!(
        recovered.timeline().mask(0, file).unwrap(),
        mask,
        "the second open adds no recovery history"
    );
    assert_i1(&store);
}

#[test]
fn preflight_drift_is_surfaced_without_touching_the_timeline() {
    let fs = Arc::new(FaultFs::new());
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    capture(
        &mut store,
        &*fs,
        Path::new("/repo"),
        "a.txt",
        b"one\n",
        false,
        0o644,
    );
    let edit = capture(
        &mut store,
        &*fs,
        Path::new("/repo"),
        "a.txt",
        b"one two\n",
        false,
        0o644,
    );
    let before = snapshot(store.timeline(), store.blobs());
    let file = file_at(&store, 0, "a.txt");

    // External modification after planning; the undo expects `one two`.
    let planned = store
        .timeline()
        .plan_undo(0, &Target::sheets([edit.sheets[0].id]), &ctx(&store))
        .expect("undo plans");
    fs.write(Path::new("/repo/a.txt"), b"external\n").unwrap();
    let err = store.commit(planned).expect_err("preflight drift");
    match err {
        StoreError::Exec(ExecError::Drift { paths }) => {
            assert_eq!(paths.len(), 1);
            assert_eq!(paths[0].path, p("a.txt"));
        }
        other => panic!("expected preflight drift, got {other:?}"),
    }
    assert_eq!(snapshot(store.timeline(), store.blobs()), before);
    assert_eq!(
        observed_blob(&store, "a.txt"),
        Some(hash_bytes(b"external\n")),
        "drift is never overwritten"
    );
    assert_eq!(
        store.timeline().mask(0, file).unwrap(),
        before.masks[&0][&file]
    );
}

fn fault_store() -> (Arc<FaultFs>, Store) {
    let fs = Arc::new(FaultFs::new());
    let store = Store::init(fs.clone(), "/repo").expect("init");
    (fs, store)
}

fn setup_files(store: &mut Store, fs: &dyn Fs) -> Vec<Planned> {
    ["a.txt", "b.txt", "c.txt"]
        .into_iter()
        .map(|path| {
            capture(
                store,
                fs,
                Path::new("/repo"),
                path,
                format!("{path} base\n").as_bytes(),
                false,
                0o644,
            )
        })
        .collect()
}

/// Plans an undo of the second edit of each file in one transaction.
fn plan_multi_file_undo(store: &mut Store, fs: &dyn Fs) -> Planned {
    let mut edits = Vec::new();
    for path in ["a.txt", "b.txt", "c.txt"] {
        let planned = capture(
            store,
            fs,
            Path::new("/repo"),
            path,
            format!("{path} edited\n").as_bytes(),
            false,
            0o644,
        );
        edits.push(planned.sheets[0].id);
    }
    store
        .timeline()
        .plan_undo(0, &Target::sheets(edits), &ctx(store))
        .expect("the multi-file undo plans")
}

fn fault_snapshot(store: &Store) -> Snapshot {
    snapshot(store.timeline(), store.blobs())
}

fn open_recovered(fs: &Arc<FaultFs>) -> Store {
    Store::open(fs.clone(), "/repo").expect("reopen after crash")
}

fn reference_after(store: &Store, planned: &Planned) -> Snapshot {
    struct Overlay<'a> {
        extra: sheaf_core::blob::MemBlobs,
        base: &'a dyn sheaf_core::blob::BlobSource,
    }
    impl sheaf_core::blob::BlobSource for Overlay<'_> {
        fn blob(
            &self,
            hash: &sheaf_core::blob::BlobHash,
        ) -> Result<std::borrow::Cow<'_, [u8]>, sheaf_core::blob::BlobError> {
            match self.extra.blob(hash) {
                Ok(bytes) => Ok(bytes),
                Err(_) => self.base.blob(hash),
            }
        }
    }
    let mut after = store.timeline().clone();
    let mut extra = sheaf_core::blob::MemBlobs::default();
    for (_, bytes) in &planned.blobs {
        extra.put(bytes);
    }
    let blobs = Overlay {
        extra,
        base: store.blobs(),
    };
    after
        .commit_planned(planned.clone(), &blobs)
        .expect("the reference commit succeeds");
    snapshot(&after, &blobs)
}

const MODES: [CrashMode; 4] = [
    CrashMode::Drop,
    CrashMode::Prefix,
    CrashMode::ZeroFill,
    CrashMode::Garbage,
];

#[test]
fn crash_matrix_multi_file_undo() {
    for crash in MODES {
        let mut misses = 0;
        for point in 1..=400 {
            let (fs, mut store) = fault_store();
            setup_files(&mut store, &*fs);
            let planned = plan_multi_file_undo(&mut store, &*fs);
            let before = fault_snapshot(&store);
            let after = reference_after(&store, &planned);
            fs.set_crash_mode(crash);
            fs.set_fault(Some(Fault::CrashAfter(fs.ops() + point)));
            let _ = store.commit(planned);
            if fs.metadata(Path::new("/")).is_ok() {
                misses += 1;
                if misses >= 2 {
                    break;
                }
                continue;
            }
            misses = 0;
            fs.crash();
            drop(store);
            let reopened = open_recovered(&fs);
            assert_i1(&reopened);
            let state = fault_snapshot(&reopened);
            assert!(
                state == before || state == after,
                "undo crash {crash:?} at {point}: the timeline is neither the prefix nor the commit"
            );
        }
    }
}

#[test]
fn crash_matrix_capture() {
    for crash in MODES {
        let mut misses = 0;
        for point in 1..=400 {
            let (fs, mut store) = fault_store();
            setup_files(&mut store, &*fs);
            let planned = store
                .timeline()
                .plan_capture(
                    0,
                    &p("a.txt"),
                    b"a.txt captured\n",
                    false,
                    0o644,
                    1,
                    None,
                    None,
                    &ctx(&store),
                )
                .expect("capture plans");
            let before = fault_snapshot(&store);
            let after = reference_after(&store, &planned);
            write_disk(
                &*fs,
                Path::new("/repo"),
                "a.txt",
                b"a.txt captured\n",
                false,
                0o644,
            );
            fs.set_crash_mode(crash);
            fs.set_fault(Some(Fault::CrashAfter(fs.ops() + point)));
            let _ = store.commit(planned);
            if fs.metadata(Path::new("/")).is_ok() {
                misses += 1;
                if misses >= 2 {
                    break;
                }
                continue;
            }
            misses = 0;
            fs.crash();
            drop(store);
            let reopened = open_recovered(&fs);
            assert_i1(&reopened);
            let state = fault_snapshot(&reopened);
            assert!(
                state == before || state == after,
                "capture crash {crash:?} at {point}: the timeline is neither the prefix nor the commit"
            );
        }
    }
}

#[test]
fn observer_reports_the_worktree() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let mut store = Store::init(fs.clone(), tmp.path()).expect("init");
    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "a.txt",
        b"one\n",
        false,
        0o644,
    );
    let observer = store.observer();
    let observed = sheaf_core::timeline::WorktreeObserver::observe(&observer, &p("a.txt"))
        .expect("observe succeeds")
        .expect("the file exists");
    assert_eq!(observed.bytes, b"one\n");
    assert!(!observed.is_symlink);
    assert_eq!(
        sheaf_core::timeline::WorktreeObserver::observe(&observer, &p("missing")).unwrap(),
        None
    );
    let _: &Worktree = store.worktree();
    let _: Lsn = store.next_lsn();
}

#[test]
fn store_accessors_and_debug_cover_the_facade() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let store = Store::init(fs, tmp.path()).expect("init");
    assert_eq!(store.root(), tmp.path());
    assert_eq!(store.sheaf_dir(), tmp.path().join(".sheaf"));
    assert_eq!(store.next_lsn(), 1);
    assert_eq!(store.plan_ctx().next_lsn, store.next_lsn());
    let text = format!("{store:?}");
    assert!(text.contains("Store"), "{text}");
    assert!(text.contains("next_lsn"), "{text}");
    assert!(store.recovery_actor() < 2);
}

#[test]
fn init_refuses_an_existing_store() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    drop(Store::init(fs.clone(), tmp.path()).expect("first init"));
    let err = Store::init(fs, tmp.path()).expect_err("already exists");
    assert!(matches!(
        err,
        StoreError::Format(sheaf_store::format::FormatError::AlreadyExists { .. })
    ));
}

#[test]
fn open_reports_a_missing_or_unrecognized_store() {
    let fs: Arc<dyn Fs> = Arc::new(FaultFs::new());
    let err = Store::open(fs, "/repo").expect_err("missing");
    assert!(matches!(
        err,
        StoreError::Format(sheaf_store::format::FormatError::StoreMissing { .. })
    ));

    let tmp = tempfile::tempdir().expect("tempdir");
    std::fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
    let err = Store::open(Arc::new(RealFs::new()), tmp.path()).expect_err("unrecognized");
    assert!(matches!(
        err,
        StoreError::Format(sheaf_store::format::FormatError::Unrecognized { .. })
    ));

    std::fs::write(tmp.path().join(".sheaf/FORMAT"), b"garbage\n").unwrap();
    let err = Store::open(Arc::new(RealFs::new()), tmp.path()).expect_err("invalid format");
    assert!(matches!(
        err,
        StoreError::Format(sheaf_store::format::FormatError::InvalidFormat { .. })
    ));
}

#[test]
fn reconciliation_handles_deleted_directories_and_symlinks() {
    let fs = Arc::new(FaultFs::new());
    let mut store = Store::init(fs.clone(), "/repo").expect("init");
    capture(
        &mut store,
        &*fs,
        Path::new("/repo"),
        "gone.txt",
        b"gone\n",
        false,
        0o644,
    );
    capture(
        &mut store,
        &*fs,
        Path::new("/repo"),
        "dir.txt",
        b"dir\n",
        false,
        0o644,
    );
    capture(
        &mut store,
        &*fs,
        Path::new("/repo"),
        "link.txt",
        b"old\n",
        false,
        0o644,
    );

    fs.remove_file(Path::new("/repo/gone.txt")).unwrap();
    fs.remove_file(Path::new("/repo/dir.txt")).unwrap();
    fs.create_dir_all(Path::new("/repo/dir.txt")).unwrap();
    fs.remove_file(Path::new("/repo/link.txt")).unwrap();
    fs.symlink(Path::new("target"), Path::new("/repo/link.txt"))
        .unwrap();
    fs.sync_dir(Path::new("/repo")).unwrap();
    fs.crash();
    drop(store);

    let store = Store::open(fs.clone(), "/repo").expect("reopen");
    let paths = store.timeline().path_state(0).unwrap();
    assert!(paths.owner(&p("gone.txt")).is_none());
    assert!(paths.owner(&p("dir.txt")).is_none());
    let link = projector(&store, 0, "link.txt").expect("the symlink is live");
    assert_eq!(link.0, ContentKind::Symlink);
    assert_eq!(link.1, b"target");
    let observer = store.observer();
    let observed = sheaf_core::timeline::WorktreeObserver::observe(&observer, &p("link.txt"))
        .expect("observe succeeds")
        .expect("live");
    assert!(observed.is_symlink);
    assert_eq!(observed.bytes, b"target");
    assert_i1(&store);
}

#[test]
fn store_replays_a_regenesis_record() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new());
    let mut store = Store::init(fs.clone(), tmp.path()).expect("init");
    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "a.txt",
        b"one\n",
        false,
        0o644,
    );
    capture(
        &mut store,
        &*fs,
        tmp.path(),
        "a.txt",
        b"one two\n",
        false,
        0o644,
    );
    let file = file_at(&store, 0, "a.txt");
    let planned = store
        .timeline()
        .plan_regenesis(file, store.next_lsn() + 100, &ctx(&store))
        .expect("re-genesis plans");
    assert_eq!(planned.plan.kind, TxnKind::Regenesis);
    let base_id = planned.regenesis.as_ref().unwrap().base.id;
    store.commit(planned).expect("re-genesis commits");
    assert_eq!(
        store
            .timeline()
            .file_dag(file)
            .unwrap()
            .ids()
            .collect::<Vec<_>>(),
        vec![base_id]
    );
    let live = snapshot(store.timeline(), store.blobs());
    drop(store);

    let reopened = Store::open(fs, tmp.path()).expect("reopen");
    assert_eq!(snapshot(reopened.timeline(), reopened.blobs()), live);
    assert_i1(&reopened);
    assert_bytes(&reopened, "a.txt", b"one two\n");
}

#[test]
fn replay_applies_chapters_imports_and_stray_transitions() {
    use sheaf_core::chapter::{ActorScope, Chapter};
    use sheaf_core::dirop::{DirOp, DirOpKind};
    use sheaf_core::sheet::{Sheet, SheetFlags, SheetPayload};
    use sheaf_core::txn::{DirPlan, FilePlan, TxnKind, TxnPlan};
    use sheaf_store::blobs::BlobStore;
    use sheaf_store::generation;
    use sheaf_store::record::Record;
    use sheaf_store::wal::{WalOptions, WalWriter};

    let fs = Arc::new(FaultFs::new());
    let store = Store::init(fs.clone(), "/repo").expect("init");
    drop(store);
    let sheaf = Path::new("/repo/.sheaf");
    // The WAL and blobs live under the authoritative generation (§6.3).
    let fs_dyn: Arc<dyn Fs> = fs.clone();
    let (gen_dir, _) = generation::resolve_current(&fs_dyn, sheaf).expect("CURRENT resolves");
    let blobs = BlobStore::open(fs.clone(), gen_dir.join("blobs"));
    let blob = blobs.put(b"crafted\n").unwrap();
    let (mut writer, _) =
        WalWriter::open(fs.clone(), gen_dir.join("wal"), WalOptions::default()).expect("wal");

    let sheet_id = writer.next_lsn();
    let sheet = Sheet {
        id: sheet_id,
        file_id: 1,
        parents: Mask::new(),
        actor: 1,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::Whole {
            blob,
            size: 8,
            kind: ContentKind::Text,
        },
    };
    let transition_lsn = sheet_id + 1;
    writer
        .append_batch(&[
            Record::Sheet(sheet),
            Record::MaskTransition {
                view: 0,
                file: 1,
                on: [sheet_id].into_iter().collect(),
                off: Mask::new(),
                txn: None,
            },
        ])
        .unwrap();

    let link_id = writer.next_lsn();
    writer
        .append_batch(&[Record::DirOp(DirOp {
            id: link_id,
            file_id: 1,
            parent: None,
            kind: DirOpKind::Link {
                path: p("f.txt"),
                entry: EntryKind::File,
            },
        })])
        .unwrap();
    let dir_link_id = writer.next_lsn();
    writer
        .append_batch(&[Record::DirOp(DirOp {
            id: dir_link_id,
            file_id: 2,
            parent: None,
            kind: DirOpKind::Link {
                path: p("empty"),
                entry: EntryKind::Dir,
            },
        })])
        .unwrap();
    let dir_transition = writer.next_lsn();
    writer
        .append_batch(&[Record::DirMaskTransition {
            view: 0,
            on: [link_id, dir_link_id].into_iter().collect(),
            off: Mask::new(),
            txn: None,
        }])
        .unwrap();

    let chapter_lsn = writer.next_lsn();
    writer
        .append_batch(&[Record::Chapter(Chapter {
            id: 1,
            view_id: 0,
            label: "crafted".to_owned(),
            scope: ActorScope::All,
            lsn: chapter_lsn,
            pinned: false,
        })])
        .unwrap();
    let import_lsn = writer.next_lsn();
    writer
        .append_batch(&[Record::Import {
            txn: import_lsn,
            git_head: None,
        }])
        .unwrap();
    let txn = writer.next_lsn();
    let plan = TxnPlan {
        id: txn,
        kind: TxnKind::Capture,
        view: 0,
        files: vec![FilePlan {
            file: 1,
            off: Vec::new(),
            on: Vec::new(),
        }],
        dir: DirPlan::default(),
        writes: Vec::new(),
        dirs: Vec::new(),
    };
    writer
        .append_batch(&[
            Record::TxnBegin(plan),
            Record::TxnCommit {
                txn,
                drift: Vec::new(),
            },
        ])
        .unwrap();
    // A stray commit without a begin is ignored.
    writer
        .append_batch(&[Record::TxnCommit {
            txn: 9_999,
            drift: Vec::new(),
        }])
        .unwrap();
    writer.sync().unwrap();
    drop(writer);

    // The crafted Sheet has no materialize step; put its projection on disk
    // so startup reconciliation does not treat it as drift.
    fs.write(Path::new("/repo/f.txt"), b"crafted\n").unwrap();
    fs.sync_file(Path::new("/repo/f.txt")).unwrap();
    fs.sync_dir(Path::new("/repo")).unwrap();

    let store = Store::open(fs, "/repo").expect("the crafted log replays");
    let live: Mask = [sheet_id].into_iter().collect();
    assert_eq!(store.timeline().mask(0, 1).unwrap(), live);
    assert_eq!(
        store.timeline().mask_at(0, 1, transition_lsn).unwrap(),
        live
    );
    let dir: Mask = [link_id, dir_link_id].into_iter().collect();
    assert_eq!(store.timeline().dir_mask(0).unwrap(), dir);
    assert_eq!(
        store.timeline().dir_mask_at(0, dir_transition).unwrap(),
        dir
    );
    assert_eq!(store.timeline().chapters().len(), 1);
    assert_eq!(projector(&store, 0, "f.txt").unwrap().1, b"crafted\n");
}
