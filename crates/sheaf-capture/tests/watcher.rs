#![cfg(target_os = "linux")]

//! Watcher backend tests (Tier W, design §4.1).
//!
//! SYNTHETIC syscall sequences: these tests drive the watcher with
//! hand-built filesystem operations standing in for the editor/tool save
//! patterns of design §4.5 (temp+rename, backup-by-rename, unlink+create,
//! rename-onto-tracked). They are NOT recorded strace traces; the recorded
//! trace corpus is host-owned (scripts/tests, §10.2) and no fixture here
//! claims otherwise. All fixtures live in temp dirs.

use std::{
    fs, io,
    os::unix::ffi::OsStrExt,
    path::Path,
    thread,
    time::Duration,
};

use sheaf_capture::{
    CaptureBackend, CaptureEvent, CaptureOptions, CaptureSink,
    classifier::Classifier,
    watcher::WatcherBackend,
};

/// Records events; optionally rejects the first N captures to exercise the
/// "never drop an observed image whose sink failed" contract.
#[derive(Default)]
struct RecordingSink {
    events: Vec<CaptureEvent>,
    fail_first: usize,
    failed: usize,
}

impl RecordingSink {
    fn failing(fail_first: usize) -> Self {
        Self {
            events: Vec::new(),
            fail_first,
            failed: 0,
        }
    }
}

impl CaptureSink for RecordingSink {
    fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
        if self.failed < self.fail_first {
            self.failed += 1;
            return Err(io::Error::new(io::ErrorKind::Other, "injected sink failure"));
        }
        self.events.push(event);
        Ok(())
    }
}

fn opts(settle_ms: u64, litter_grace_ms: u64) -> CaptureOptions {
    CaptureOptions {
        settle_ms,
        litter_grace_ms,
        // Periodic walks off during tests: the first walk still runs
        // (last_reconcile is None), and rule-change/overflow triggers force
        // walks explicitly.
        reconcile_interval_s: 3600,
        ..Default::default()
    }
}

/// Backend over a canonicalized temp root with a deterministic
/// (no-global-excludes) classifier.
fn backend(dir: &Path, options: CaptureOptions) -> WatcherBackend {
    let root = dir.canonicalize().expect("canonicalize temp root");
    let classifier = Classifier::without_global(&root, &options);
    WatcherBackend::new_with_classifier(root, options, classifier)
        .expect("watcher backend")
}

fn write(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent");
    }
    fs::write(path, bytes).expect("write fixture");
}

/// The most recent Upsert for `rel`. A path that existed at import gets both
/// an import Upsert and (after a later change) an operation Upsert; callers
/// verifying the post-change image want the latest, not the import's.
fn upsert_of<'a>(events: &'a [CaptureEvent], rel: &str) -> Option<&'a CaptureEvent> {
    events.iter().rev().find(|e| {
        matches!(e, CaptureEvent::Upsert { path, .. } if path.as_path() == Path::new(rel))
    })
}

fn count_events(events: &[CaptureEvent], pred: impl Fn(&CaptureEvent) -> bool) -> usize {
    events.iter().filter(|e| pred(e)).count()
}

fn index_of(events: &[CaptureEvent], pred: impl Fn(&CaptureEvent) -> bool) -> Option<usize> {
    events.iter().position(pred)
}

fn is_rename<'a>(from: &'a str, to: &'a str) -> impl Fn(&CaptureEvent) -> bool + 'a {
    move |e| {
        matches!(
            e,
            CaptureEvent::Rename { from: f, to: t, .. }
                if f.as_path() == Path::new(from) && t.as_path() == Path::new(to)
        )
    }
}

fn is_remove(rel: &str) -> impl Fn(&CaptureEvent) -> bool + '_ {
    move |e| matches!(e, CaptureEvent::Remove { path, .. } if path.as_path() == Path::new(rel))
}

fn is_upsert_path(rel: &str) -> impl Fn(&CaptureEvent) -> bool + '_ {
    move |e| {
        matches!(
            e,
            CaptureEvent::Upsert { path, .. } if path.as_path() == Path::new(rel)
        )
    }
}

fn sleep(ms: u64) {
    thread::sleep(Duration::from_millis(ms));
}

#[test]
fn initial_import_emits_dirs_then_files() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("a.md"), b"A");
    write(&dir.path().join("sub/b.md"), b"B");
    write(&dir.path().join("sub/deep/c.md"), b"C");

    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(w.is_imported());

    let mkdir_sub = index_of(&sink.events, |e| {
        matches!(e, CaptureEvent::Mkdir { path, .. } if path == Path::new("sub"))
    })
    .expect("Mkdir sub");
    let mkdir_deep = index_of(&sink.events, |e| {
        matches!(e, CaptureEvent::Mkdir { path, .. } if path == Path::new("sub/deep"))
    })
    .expect("Mkdir sub/deep");
    assert!(mkdir_sub < mkdir_deep, "parents emit before children");
    let mkdirs_end = sink
        .events
        .iter()
        .rposition(|e| matches!(e, CaptureEvent::Mkdir { .. }))
        .expect("Mkdir events exist");
    let upserts_start = sink
        .events
        .iter()
        .position(|e| matches!(e, CaptureEvent::Upsert { .. }))
        .expect("Upsert events exist");
    assert!(mkdirs_end < upserts_start, "all Mkdirs precede Upserts");

    for (rel, bytes) in [
        ("a.md", &b"A"[..]),
        ("sub/b.md", &b"B"[..]),
        ("sub/deep/c.md", &b"C"[..]),
    ] {
        match upsert_of(&sink.events, rel) {
            Some(CaptureEvent::Upsert { bytes: b, mode, .. }) => {
                assert_eq!(b, bytes, "import bytes for {rel}");
                assert!(!matches!(mode, 0), "import mode for {rel}");
            }
            _ => panic!("missing Upsert for {rel}"),
        }
    }
    // The root itself is implicit; only real subdirectories emit Mkdir.
    assert_eq!(
        count_events(&sink.events, |e| matches!(e, CaptureEvent::Mkdir { .. })),
        2
    );
}

#[test]
fn create_modify_delete_flow() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(sink.events.is_empty(), "empty root imports nothing");

    // SYNTHETIC pattern §4.5 #1: create a fresh file.
    write(&dir.path().join("d.md"), b"D");
    w.poll(Duration::from_millis(120), &mut sink).unwrap();
    match upsert_of(&sink.events, "d.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"D"),
        _ => panic!("create not captured"),
    }

    // SYNTHETIC pattern §4.5 #1: in-place modify.
    write(&dir.path().join("d.md"), b"DD");
    let before = sink.events.len();
    w.poll(Duration::from_millis(120), &mut sink).unwrap();
    let fresh = &sink.events[before..];
    match upsert_of(fresh, "d.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"DD"),
        _ => panic!("modify not captured"),
    }

    // Delete.
    fs::remove_file(dir.path().join("d.md")).unwrap();
    let before = sink.events.len();
    w.poll(Duration::from_millis(120), &mut sink).unwrap();
    let fresh = &sink.events[before..];
    assert!(
        fresh.iter().any(is_remove("d.md")),
        "delete not captured: {fresh:?}"
    );
}

#[test]
fn delete_then_recreate_orders_remove_before_upsert() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("f.md"), b"v1");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    // The import emitted the pre-delete image; this test is about the unlink
    // + re-create observations, so scope to the events after the import.
    let imported = sink.events.len();

    // SYNTHETIC pattern §4.5 #6: unlink + create of the same path
    // (git checkout / generator). The runtime applies path reuse; the
    // watcher must emit both observations in order.
    fs::remove_file(dir.path().join("f.md")).unwrap();
    write(&dir.path().join("f.md"), b"v2");
    w.poll(Duration::from_millis(200), &mut sink).unwrap();

    let events = &sink.events[imported..];
    let remove_at = index_of(events, is_remove("f.md")).expect("Remove f.md");
    let upsert_at = index_of(events, is_upsert_path("f.md")).expect("Upsert f.md");
    assert!(remove_at < upsert_at, "Remove must precede re-creation Upsert");
    match &events[upsert_at] {
        CaptureEvent::Upsert { bytes, .. } => assert_eq!(bytes, b"v2"),
        _ => unreachable!(),
    }
}

#[test]
fn rename_within_dir_emits_single_rename() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("a.md"), b"AA");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    fs::rename(dir.path().join("a.md"), dir.path().join("b.md")).unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();

    assert_eq!(
        count_events(&sink.events, is_rename("a.md", "b.md")),
        1,
        "cookie pairing emits exactly one Rename"
    );
    assert!(
        !sink.events.iter().any(is_remove("a.md")),
        "Rename covers the source; no Remove"
    );
    match upsert_of(&sink.events, "b.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"AA"),
        _ => panic!("destination image not captured"),
    }
}

#[test]
fn temp_swap_never_captures_temp() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("dst.md"), b"v1");
    let mut w = backend(dir.path(), opts(100, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    // SYNTHETIC pattern §4.5 #2 (atomic-save editors, sed -i): temp file +
    // rename(tmp, dst). All ops happen before the next drain, so the whole
    // create/write/close/rename sequence is one event batch.
    let tmp = dir.path().join(".dst.md.tmp");
    write(&tmp, b"v2");
    fs::rename(&tmp, dir.path().join("dst.md")).unwrap();
    w.poll(Duration::from_millis(300), &mut sink).unwrap();

    assert!(
        !sink.events.iter().any(is_upsert_path(".dst.md.tmp")),
        "temp must never receive an image: {:?}",
        sink.events
    );
    assert!(
        !sink.events.iter().any(is_remove(".dst.md.tmp")),
        "temp must never be removed as tracked"
    );
    assert_eq!(
        count_events(&sink.events, is_rename(".dst.md.tmp", "dst.md")),
        1
    );
    match upsert_of(&sink.events, "dst.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"v2"),
        _ => panic!("dst image not captured after temp swap"),
    }
}

#[test]
fn backup_rename_onto_litter_never_moves_identity() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("file.txt"), b"v1");
    // Grace far beyond the test: the backup must stay unidentified litter.
    let mut w = backend(dir.path(), opts(100, 60_000));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    // SYNTHETIC pattern §4.5 #3 (vim backupcopy=no): rename(dst, dst~),
    // then create dst.
    fs::rename(dir.path().join("file.txt"), dir.path().join("file.txt~")).unwrap();
    write(&dir.path().join("file.txt"), b"v2");
    w.poll(Duration::from_millis(300), &mut sink).unwrap();

    assert_eq!(
        count_events(&sink.events, is_rename("file.txt", "file.txt~")),
        0,
        "the litter name must never inherit the identity: {:?}",
        sink.events
    );
    assert!(
        !sink.events.iter().any(is_upsert_path("file.txt~")),
        "litter within its grace window gets no image: {:?}",
        sink.events
    );
    match upsert_of(&sink.events, "file.txt") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"v2"),
        _ => panic!("the re-created path must be captured: {:?}", sink.events),
    }
}

#[test]
fn rename_onto_tracked_dst_emits_rename() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("a.md"), b"AAA");
    write(&dir.path().join("b.md"), b"BBB");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    // SYNTHETIC pattern §4.5 #8: `mv a b` over an existing tracked b. The
    // watcher reports the move; tracked-destination precedence (keep b's
    // identity, record a's content there, unlink a) is the runtime's call.
    fs::rename(dir.path().join("a.md"), dir.path().join("b.md")).unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();

    assert_eq!(count_events(&sink.events, is_rename("a.md", "b.md")), 1);
    assert!(
        !sink.events.iter().any(is_remove("a.md")),
        "source unlink is part of the Rename transaction"
    );
    match upsert_of(&sink.events, "b.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"AAA"),
        _ => panic!("overwritten destination image missing"),
    }
}

#[test]
fn mode_change_captured() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("exe.sh"), b"#!/bin/sh\n");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    fs::set_permissions(
        dir.path().join("exe.sh"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();

    match upsert_of(&sink.events, "exe.sh") {
        Some(CaptureEvent::Upsert { mode, bytes, .. }) => {
            assert_eq!(bytes, b"#!/bin/sh\n");
            assert_ne!(*mode & 0o111, 0, "executable bit must be captured");
        }
        _ => panic!("mode change not captured"),
    }
}

#[test]
fn symlink_captured_and_never_followed() {
    let dir = tempfile::TempDir::new().unwrap();
    let outside = tempfile::TempDir::new().unwrap();
    fs::write(outside.path().join("secret.txt"), b"OUTSIDE").unwrap();
    let outside_dir = tempfile::TempDir::new().unwrap();
    fs::write(outside_dir.path().join("inner.txt"), b"INNER").unwrap();

    write(&dir.path().join("target.txt"), b"TARGET");
    std::os::unix::fs::symlink("target.txt", dir.path().join("link.txt")).unwrap();
    std::os::unix::fs::symlink(
        outside.path().join("secret.txt"),
        dir.path().join("outside_link"),
    )
    .unwrap();
    std::os::unix::fs::symlink(outside_dir.path(), dir.path().join("dir_link")).unwrap();

    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    match upsert_of(&sink.events, "link.txt") {
        Some(CaptureEvent::Upsert {
            bytes, is_symlink, mode, ..
        }) => {
            assert!(*is_symlink);
            assert_eq!(bytes, b"target.txt");
            assert_eq!(*mode & 0o170000, 0o120000, "S_IFLNK in mode");
        }
        _ => panic!("in-root symlink not captured"),
    }
    match upsert_of(&sink.events, "outside_link") {
        Some(CaptureEvent::Upsert {
            bytes, is_symlink, ..
        }) => {
            assert!(*is_symlink);
            assert_eq!(
                bytes,
                outside.path().join("secret.txt").as_os_str().as_bytes()
            );
        }
        _ => panic!("outside symlink not captured as a link"),
    }
    assert!(upsert_of(&sink.events, "dir_link").is_some(), "dir symlink entry");
    // Never descended: no events for anything under dir_link, and the
    // outside tree is invisible.
    assert!(
        !sink.events.iter().any(|e| {
            let p = match e {
                CaptureEvent::Upsert { path, .. }
                | CaptureEvent::Remove { path, .. }
                | CaptureEvent::Mkdir { path, .. } => path,
                CaptureEvent::Rename { from, .. } => from,
            };
            p.starts_with("dir_link") && p.as_path() != Path::new("dir_link")
        }),
        "symlinked directory outside the root must not be followed"
    );
    assert!(!sink.events.iter().any(is_upsert_path("secret.txt")));
}

#[test]
fn gitignored_volatile_and_env_goes_to_ring() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join(".gitignore"), b"*.log\n.env\n");
    write(&dir.path().join("app.log"), b"LOGDATA");
    write(&dir.path().join(".env"), b"SECRET=1");
    write(&dir.path().join("kept.txt"), b"KEPT");

    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    // Volatile files produce no capture events (§4.3: no Sheets)...
    assert!(!sink.events.iter().any(is_upsert_path("app.log")));
    assert!(!sink.events.iter().any(is_upsert_path(".env")));
    // ...but they are mirrored into the ring, .env included.
    let ring = w.ring();
    assert!(ring.contains(Path::new("app.log")));
    assert!(ring.contains(Path::new(".env")), "git-ignored .env is protected by mirroring");
    let ring = w.ring_mut();
    assert_eq!(
        ring.get(Path::new(".env")).unwrap().unwrap(),
        b"SECRET=1"
    );
    assert_eq!(
        ring.get(Path::new("app.log")).unwrap().unwrap(),
        b"LOGDATA"
    );
    // Tracked files still captured.
    assert!(upsert_of(&sink.events, "kept.txt").is_some());
}

#[test]
fn ring_size_limit_skips_oversized_volatile() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join(".gitignore"), b"*.log\n");
    write(&dir.path().join("big.log"), &vec![b'x'; 64]);

    let options = CaptureOptions {
        max_volatile_file_bytes: 16,
        ..opts(10, 80)
    };
    let mut w = backend(dir.path(), options);
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    assert!(!w.ring().contains(Path::new("big.log")));
    assert!(!sink.events.iter().any(is_upsert_path("big.log")));
}

#[test]
fn reclassification_volatile_to_tracked() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join(".gitignore"), b"*.log\n");
    write(&dir.path().join("app.log"), b"LOGDATA");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(!sink.events.iter().any(is_upsert_path("app.log")));

    // Rule edit applies live (design §4.3): no daemon restart. The
    // .gitignore change is an inotify event; the rule-change flag forces a
    // full reconciliation that re-detects the reclassified path.
    write(&dir.path().join(".gitignore"), b"");
    w.reconcile(&mut sink).unwrap();

    match upsert_of(&sink.events, "app.log") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"LOGDATA"),
        _ => panic!("reclassified-to-tracked file not captured: {:?}", sink.events),
    }
}

#[test]
fn reclassification_tracked_to_volatile() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("a.md"), b"CONTENT");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(upsert_of(&sink.events, "a.md").is_some());

    write(&dir.path().join(".gitignore"), b"*.md\n");
    w.reconcile(&mut sink).unwrap();

    assert!(
        sink.events.iter().any(is_remove("a.md")),
        "tracked -> volatile must stop tracking: {:?}",
        sink.events
    );
    assert!(
        w.ring().contains(Path::new("a.md")),
        "bytes mirrored into the ring on reclassification"
    );
}

#[test]
fn litter_grace_promotes_or_drops() {
    let dir = tempfile::TempDir::new().unwrap();
    // Litter that survives the grace window is promoted (design §4.3).
    write(&dir.path().join("keep~"), b"L");
    let mut w = backend(dir.path(), opts(10, 250));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(
        !sink.events.iter().any(is_upsert_path("keep~")),
        "litter within grace emits nothing"
    );
    w.poll(Duration::from_millis(30), &mut sink).unwrap();
    assert!(
        !sink.events.iter().any(is_upsert_path("keep~")),
        "still within grace"
    );

    // Litter deleted within the grace window never emits at all.
    write(&dir.path().join("gone~"), b"G");
    fs::remove_file(dir.path().join("gone~")).unwrap();
    sleep(300);
    w.poll(Duration::from_millis(60), &mut sink).unwrap();
    assert!(
        !sink.events.iter().any(is_upsert_path("gone~")),
        "litter removed within grace never emits"
    );
    assert!(
        !sink.events.iter().any(is_remove("gone~")),
        "never-tracked litter is not removed"
    );

    // keep~ has now survived the 250ms grace.
    w.poll(Duration::from_millis(60), &mut sink).unwrap();
    match upsert_of(&sink.events, "keep~") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"L"),
        _ => panic!("surviving litter must be promoted: {:?}", sink.events),
    }
}

#[test]
fn overflow_recovery_reaches_consistency() {
    // SYNTHETIC overflow trigger: churn far more events than the kernel
    // queue holds without draining, so IN_Q_OVERFLOW (whenever the queue
    // actually overflows on this kernel) forces the full-reconciliation
    // path. The assertion is the consumer-visible guarantee either way:
    // after recovery, every surviving file is captured and no deleted
    // churn file ever appears.
    let dir = tempfile::TempDir::new().unwrap();
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    let queued: usize = fs::read_to_string("/proc/sys/fs/inotify/max_queued_events")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(16_384);
    let churn = (queued * 2).min(40_000);
    for i in 0..churn {
        let p = dir.path().join(format!("churn_{i}.txt"));
        fs::write(&p, b"x").unwrap();
        fs::remove_file(&p).unwrap();
    }
    write(&dir.path().join("survivor_1.txt"), b"S1");
    write(&dir.path().join("survivor_2.txt"), b"S2");

    w.reconcile(&mut sink).unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();

    match upsert_of(&sink.events, "survivor_1.txt") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"S1"),
        _ => panic!("survivor_1 not captured after overflow recovery"),
    }
    assert!(upsert_of(&sink.events, "survivor_2.txt").is_some());
    assert!(
        !sink
            .events
            .iter()
            .any(|e| match e {
                CaptureEvent::Upsert { path, .. } | CaptureEvent::Remove { path, .. } => {
                    path.to_string_lossy().starts_with("churn_")
                }
                _ => false,
            }),
        "churned (created+deleted) files must not appear"
    );
}

#[test]
fn sink_failure_retains_event_and_retries() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    write(&dir.path().join("new.md"), b"NEW");
    let mut bad = RecordingSink::failing(1);
    let err = w.poll(Duration::from_millis(120), &mut bad);
    assert!(err.is_err(), "sink failure must surface");
    assert!(bad.events.is_empty(), "nothing acknowledged on failure");

    // The observation is retained, not dropped: a healthy sink receives it
    // exactly once on the next call.
    let mut good = RecordingSink::default();
    w.poll(Duration::from_millis(120), &mut good).unwrap();
    let delivered = count_events(&good.events, is_upsert_path("new.md"));
    assert_eq!(delivered, 1, "retained event retried exactly once");
    match upsert_of(&good.events, "new.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"NEW"),
        _ => unreachable!(),
    }
}

#[test]
fn import_sink_failure_replays_without_duplicates() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("a.md"), b"A");
    write(&dir.path().join("sub/b.md"), b"B");
    let mut w = backend(dir.path(), opts(10, 80));

    let mut bad = RecordingSink::failing(1);
    assert!(w.reconcile(&mut bad).is_err());
    assert!(bad.events.is_empty());
    assert!(!w.is_imported(), "failed import must not mark itself done");

    let mut good = RecordingSink::default();
    w.reconcile(&mut good).unwrap();
    assert!(w.is_imported());
    assert_eq!(count_events(&good.events, is_upsert_path("a.md")), 1);
    assert_eq!(count_events(&good.events, is_upsert_path("sub/b.md")), 1);
    assert_eq!(
        count_events(&good.events, |e| matches!(e, CaptureEvent::Mkdir { .. })),
        1,
        "sub Mkdir exactly once"
    );
}

#[test]
fn mutation_barrier_quiesces_pending_work() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    // SYNTHETIC burst: two creates plus a rename of one, all unprocessed.
    write(&dir.path().join("b1.md"), b"1");
    write(&dir.path().join("b2.md"), b"2");
    fs::rename(dir.path().join("b1.md"), dir.path().join("b1x.md")).unwrap();

    // The barrier flushes everything without waiting out settle windows.
    w.mutation_barrier(&mut sink).unwrap();

    assert_eq!(count_events(&sink.events, is_rename("b1.md", "b1x.md")), 1);
    match upsert_of(&sink.events, "b1x.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"1"),
        _ => panic!("barrier did not flush the renamed file"),
    }
    match upsert_of(&sink.events, "b2.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"2"),
        _ => panic!("barrier did not flush b2"),
    }
    assert!(
        !sink.events.iter().any(is_upsert_path("b1.md")),
        "cancelled temp capture never emitted"
    );
}

#[test]
fn empty_dirs_emit_mkdir() {
    let dir = tempfile::TempDir::new().unwrap();
    fs::create_dir(dir.path().join("empty_before")).unwrap();
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(sink.events.iter().any(|e| {
        matches!(e, CaptureEvent::Mkdir { path, .. } if path == Path::new("empty_before"))
    }));

    fs::create_dir(dir.path().join("empty_after")).unwrap();
    w.poll(Duration::from_millis(150), &mut sink).unwrap();
    assert!(sink.events.iter().any(|e| {
        matches!(e, CaptureEvent::Mkdir { path, .. } if path == Path::new("empty_after"))
    }));
}

#[test]
fn move_outside_and_move_inside_tree() {
    let dir = tempfile::TempDir::new().unwrap();
    let outside = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("a.md"), b"AA");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    // Move out: unpaired MOVED_FROM resolves to a Remove.
    fs::rename(dir.path().join("a.md"), outside.path().join("a.md")).unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();
    assert!(sink.events.iter().any(is_remove("a.md")));

    // Move in: unpaired MOVED_TO resolves to an appearance.
    write(&outside.path().join("in.md"), b"IN");
    fs::rename(outside.path().join("in.md"), dir.path().join("in.md")).unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();
    match upsert_of(&sink.events, "in.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"IN"),
        _ => panic!("move-in not captured"),
    }
}

#[test]
fn hard_ignored_never_captured() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join(".git/config"), b"[core]");
    write(&dir.path().join(".sheaf/state"), b"s");
    write(&dir.path().join(".sheaf-v1/z"), b"v1");
    write(&dir.path().join(".sheaf-txn-7/t"), b"txn");
    write(&dir.path().join("real.md"), b"R");

    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    assert_eq!(
        count_events(&sink.events, |e| matches!(e, CaptureEvent::Upsert { .. })),
        1,
        "only real.md captured"
    );
    assert!(upsert_of(&sink.events, "real.md").is_some());
    // No watches installed inside hard-ignored trees.
    assert_eq!(w.watch_count(), 1, "root watch only");
}

#[test]
fn nested_dir_rename_rekeys_state() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("old/inner.md"), b"INNER");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    fs::rename(dir.path().join("old"), dir.path().join("new")).unwrap();
    w.poll(Duration::from_millis(300), &mut sink).unwrap();

    assert_eq!(
        count_events(&sink.events, is_rename("old", "new")),
        1,
        "directory rename emits one Rename"
    );
    // The subtree's files are re-keyed into the new location, not re-emitted
    // or removed (the runtime's move_dir keeps their identities).
    assert!(
        !sink.events.iter().any(is_remove("old/inner.md")),
        "moved subtree files are not removed: {:?}",
        sink.events
    );
    assert!(
        upsert_of(&sink.events, "old/inner.md").is_some(),
        "subtree file was imported before the move"
    );
    // Watch descriptors survived the move: subsequent changes under the
    // new path are still observed.
    write(&dir.path().join("new/inner2.md"), b"INNER2");
    w.poll(Duration::from_millis(200), &mut sink).unwrap();
    assert!(upsert_of(&sink.events, "new/inner2.md").is_some());
}

#[test]
fn walk_io_error_propagates_and_never_becomes_absence() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("locked/inner.md"), b"INNER");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(upsert_of(&sink.events, "locked/inner.md").is_some());

    // An unreadable directory must surface as an error, never as "the
    // children are gone".
    fs::set_permissions(
        dir.path().join("locked"),
        fs::Permissions::from_mode(0o000),
    )
    .unwrap();
    // A rule change forces the full reconciliation whose walk must attempt to
    // read the directory that is about to become unreadable (periodic walks
    // are off in tests; see `opts`).
    write(&dir.path().join(".gitignore"), b"# force reconcile\n");
    let err = w.reconcile(&mut sink);
    fs::set_permissions(
        dir.path().join("locked"),
        fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    assert!(err.is_err(), "read_dir failure must propagate");
    assert!(
        !sink.events.iter().any(is_remove("locked/inner.md")),
        "I/O error must not become absence"
    );

    // Recovered: reconciliation succeeds and observes no false delta.
    w.reconcile(&mut sink).unwrap();
    assert!(upsert_of(&sink.events, "locked/inner.md").is_some());
}

#[test]
fn periodic_stat_reconcile_catches_mmap_writer() {
    // SYNTHETIC long-lived writer (§4.5 #9): mmap writes through a
    // MAP_SHARED mapping generate no inotify events; only the periodic
    // stat-tuple reconciliation (§4.1) catches them.
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("mmap.md"), b"initial");
    let options = CaptureOptions {
        reconcile_interval_s: 1,
        ..opts(10, 80)
    };
    let mut w = backend(dir.path(), options);
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    let path = dir.path().join("mmap.md");
    let len = 7usize;
    let path_c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    // Keep the descriptor open across the assertions: a long-lived writer
    // (§4.5 #9) does not close, and close() would raise IN_CLOSE_WRITE, which
    // the event path would capture — defeating the point that only the
    // periodic stat reconciliation catches mmap writers.
    let fd = unsafe {
        let fd = libc::open(path_c.as_ptr(), libc::O_RDWR);
        assert!(fd >= 0, "open for mmap");
        fd
    };
    unsafe {
        let ptr = libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            fd,
            0,
        );
        assert!(ptr != libc::MAP_FAILED, "mmap");
        std::ptr::copy_nonoverlapping(
            b"MMAPED!".as_ptr() as *const u8,
            ptr as *mut u8,
            len,
        );
        assert_eq!(libc::msync(ptr, len, libc::MS_SYNC), 0, "msync");
        assert_eq!(libc::munmap(ptr, len), 0, "munmap");
    }

    // Events alone must not capture it...
    w.poll(Duration::from_millis(150), &mut sink).unwrap();
    let captured_via_events = sink.events.iter().any(|e| {
        matches!(e, CaptureEvent::Upsert { bytes, .. } if bytes == b"MMAPED!")
    });
    assert!(
        !captured_via_events,
        "mmap writes emit no inotify events"
    );

    // ...the periodic stat reconciliation does.
    sleep(1300);
    w.reconcile(&mut sink).unwrap();
    let found = sink.events.iter().find(|e| {
        matches!(e, CaptureEvent::Upsert { bytes, .. } if bytes == b"MMAPED!")
    });
    assert!(
        found.is_some(),
        "periodic reconcile must catch the mmap writer"
    );
    unsafe {
        assert_eq!(libc::close(fd), 0, "close");
    }
}

#[test]
fn nested_gitignore_reload_is_live() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("sub/.gitignore"), b"*.tmp\n");
    write(&dir.path().join("sub/x.tmp"), b"TMP");
    write(&dir.path().join("sub/keep.txt"), b"KEEP");
    let mut w = backend(dir.path(), opts(10, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert!(upsert_of(&sink.events, "sub/keep.txt").is_some());
    assert!(!sink.events.iter().any(is_upsert_path("sub/x.tmp")));

    // Rule edit in a nested directory applies live (design §4.3).
    write(&dir.path().join("sub/.gitignore"), b"");
    w.reconcile(&mut sink).unwrap();
    match upsert_of(&sink.events, "sub/x.tmp") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"TMP"),
        _ => panic!(
            "nested rule removal not honored live: {:?}",
            sink.events
        ),
    }
}

#[test]
fn fast_queue_barrier_emits_initial_import_and_flushes_without_settle_or_walk() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::Instant;

    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("init.md"), b"INIT");
    write(&dir.path().join(".gitignore"), b"untouched.log\n");
    write(&dir.path().join("untouched.log"), b"LOG");
    write(&dir.path().join("locked/inner.md"), b"LOCKED");

    // 60s settle window: fast_queue_barrier must flush immediately without waiting.
    let mut w = backend(dir.path(), opts(60_000, 60_000));

    // Sink failure during initial import via fast_queue_barrier leaves imported == false.
    let mut bad = RecordingSink::failing(1);
    assert!(w.fast_queue_barrier(&mut bad).is_err());
    assert!(!w.is_imported());

    // First healthy fast_queue_barrier emits initial import.
    let mut sink = RecordingSink::default();
    w.fast_queue_barrier(&mut sink).unwrap();
    assert!(w.is_imported());
    assert!(upsert_of(&sink.events, "init.md").is_some());

    // Run one initial reconcile so periodic walk baseline is established.
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    // Make locked/ unreadable so a full reconcile_walk would fail, and clear
    // .gitignore (scheduling a full walk for later) while writing new files.
    fs::set_permissions(dir.path().join("locked"), fs::Permissions::from_mode(0o000)).unwrap();
    write(&dir.path().join(".gitignore"), b"");
    write(&dir.path().join("fresh.md"), b"FRESH");
    write(&dir.path().join("src.md"), b"SRC");
    fs::rename(dir.path().join("src.md"), dir.path().join("dst.md")).unwrap();

    let started = Instant::now();
    let res = w.fast_queue_barrier(&mut sink);
    fs::set_permissions(dir.path().join("locked"), fs::Permissions::from_mode(0o755)).unwrap();
    res.unwrap();

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "fast_queue_barrier must not wait for 60s settle_ms"
    );
    match upsert_of(&sink.events, "fresh.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"FRESH"),
        _ => panic!("fresh.md must flush immediately: {:?}", sink.events),
    }
    assert_eq!(count_events(&sink.events, is_rename("src.md", "dst.md")), 1);
    match upsert_of(&sink.events, "dst.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"SRC"),
        _ => panic!("dst.md must flush immediately: {:?}", sink.events),
    }
    assert!(
        !sink.events.iter().any(is_upsert_path("untouched.log")),
        "fast_queue_barrier must not scan untouched files via reconcile_walk"
    );

    // Subsequent mutation_barrier completes the deferred walk and captures untouched.log.
    sink.events.clear();
    w.mutation_barrier(&mut sink).unwrap();
    match upsert_of(&sink.events, "untouched.log") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"LOG"),
        _ => panic!("mutation_barrier should catch deferred rule reclassification"),
    }
}

#[test]
fn sync_observed_path_prevents_duplicates_across_barriers_and_reconcile() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join("existing.md"), b"v0");
    write(&dir.path().join("for_unlink.md"), b"u0");
    write(&dir.path().join("for_swap.md"), b"s0");
    write(&dir.path().join("rename_both_a.md"), b"rb");
    write(&dir.path().join("rename_dst_only_a.md"), b"rd");

    let mut w = backend(dir.path(), opts(60_000, 80));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    // 1. Create, modify, delete synced path -> 0 events on barriers and reconcile.
    write(&dir.path().join("synced.md"), b"v1");
    w.sync_observed_path(Path::new("synced.md")).unwrap();
    write(&dir.path().join("synced.md"), b"v2");
    w.sync_observed_path(Path::new("./synced.md")).unwrap();
    w.fast_queue_barrier(&mut sink).unwrap();
    w.reconcile(&mut sink).unwrap();
    w.mutation_barrier(&mut sink).unwrap();
    assert!(
        sink.events.is_empty(),
        "create/modify sync must produce 0 events: {:?}",
        sink.events
    );

    fs::remove_file(dir.path().join("synced.md")).unwrap();
    w.sync_observed_path(Path::new("synced.md")).unwrap();
    w.fast_queue_barrier(&mut sink).unwrap();
    w.reconcile(&mut sink).unwrap();
    w.mutation_barrier(&mut sink).unwrap();
    assert!(
        sink.events.is_empty(),
        "delete sync must produce 0 events: {:?}",
        sink.events
    );

    // 2. Unlink + recreate synced path -> 0 events (no stale Remove, no duplicate Upsert).
    fs::remove_file(dir.path().join("for_unlink.md")).unwrap();
    write(&dir.path().join("for_unlink.md"), b"u1");
    w.sync_observed_path(Path::new("for_unlink.md")).unwrap();

    // 3. Atomic temp+rename onto tracked target -> 0 events when target is synced.
    write(&dir.path().join(".for_swap.md.tmp"), b"s1");
    fs::rename(dir.path().join(".for_swap.md.tmp"), dir.path().join("for_swap.md")).unwrap();
    w.sync_observed_path(Path::new("for_swap.md")).unwrap();

    // 4. Tracked rename with both endpoints synced -> 0 events.
    fs::rename(
        dir.path().join("rename_both_a.md"),
        dir.path().join("rename_both_b.md"),
    )
    .unwrap();
    w.sync_observed_path(Path::new("rename_both_a.md")).unwrap();
    w.sync_observed_path(Path::new("rename_both_b.md")).unwrap();

    // 5. Symlink created & synced -> 0 events.
    std::os::unix::fs::symlink("existing.md", dir.path().join("sym.md")).unwrap();
    w.sync_observed_path(Path::new("sym.md")).unwrap();

    // 6. Directory created & synced, plus child created & synced -> 0 events.
    fs::create_dir(dir.path().join("sub")).unwrap();
    w.sync_observed_path(Path::new("sub")).unwrap();
    write(&dir.path().join("sub/in.md"), b"IN");
    w.sync_observed_path(Path::new("sub/in.md")).unwrap();

    w.fast_queue_barrier(&mut sink).unwrap();
    w.reconcile(&mut sink).unwrap();
    w.mutation_barrier(&mut sink).unwrap();
    assert!(
        sink.events.is_empty(),
        "synced paths must produce 0 duplicate capture events: {:?}",
        sink.events
    );

    // 7. Tracked rename with only destination synced -> source Remove emits, 0 events for dst.
    fs::rename(
        dir.path().join("rename_dst_only_a.md"),
        dir.path().join("rename_dst_only_b.md"),
    )
    .unwrap();
    w.sync_observed_path(Path::new("rename_dst_only_b.md")).unwrap();
    w.fast_queue_barrier(&mut sink).unwrap();
    assert_eq!(count_events(&sink.events, is_remove("rename_dst_only_a.md")), 1);
    assert!(!sink.events.iter().any(is_upsert_path("rename_dst_only_b.md")));
    assert!(!sink
        .events
        .iter()
        .any(is_rename("rename_dst_only_a.md", "rename_dst_only_b.md")));

    // 8. Unsynced file in a synced dir is still watched and captured normally.
    sink.events.clear();
    write(&dir.path().join("sub/unsynced.md"), b"UNSYNCED");
    w.fast_queue_barrier(&mut sink).unwrap();
    match upsert_of(&sink.events, "sub/unsynced.md") {
        Some(CaptureEvent::Upsert { bytes, .. }) => assert_eq!(bytes, b"UNSYNCED"),
        _ => panic!("unsynced file in synced dir must still capture: {:?}", sink.events),
    }
}

#[test]
fn volatile_log_appends_excluded_files_and_litter_never_leak_into_tracked_upserts() {
    let dir = tempfile::TempDir::new().unwrap();
    write(&dir.path().join(".gitignore"), b"*.log\n*.excluded\n");
    write(&dir.path().join("kept.txt"), b"v1");

    let mut options = opts(10, 400);
    options.volatile_exclude.push("skip.excluded".to_owned());
    let mut w = backend(dir.path(), options);
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    // 1. Create and repeatedly append to a gitignored log in a watched directory.
    write(&dir.path().join("agent.log"), b"line1\n");
    sleep(25);
    w.poll(Duration::from_millis(20), &mut sink).unwrap();
    {
        use std::io::Write;
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join("agent.log"))
            .unwrap();
        f.write_all(b"line2\n").unwrap();
    }
    sleep(25);
    w.poll(Duration::from_millis(20), &mut sink).unwrap();

    assert!(
        !sink.events.iter().any(is_upsert_path("agent.log")),
        "modified volatile log must never leak into tracked upserts: {:?}",
        sink.events
    );
    assert_eq!(
        w.ring_mut().get(Path::new("agent.log")).unwrap().unwrap(),
        b"line1\nline2\n"
    );

    // 2. Create & modify a volatile file whose name is in volatile.exclude:
    //    must neither error on ring insert nor leak into tracked upserts.
    write(&dir.path().join("skip.excluded"), b"discard-me");
    sleep(25);
    w.poll(Duration::from_millis(20), &mut sink)
        .expect("excluded volatile file must not error the watcher poll");
    assert!(!sink.events.iter().any(is_upsert_path("skip.excluded")));
    assert!(!w.ring().contains(Path::new("skip.excluded")));

    // 3. Create & modify a litter file well within litter_grace_ms (400ms):
    //    MODIFY/CLOSE_WRITE must NOT bypass the grace window.
    write(&dir.path().join("ephemeral~"), b"tmp1");
    write(&dir.path().join("ephemeral~"), b"tmp2");
    sleep(25);
    w.poll(Duration::from_millis(20), &mut sink).unwrap();
    assert!(
        !sink.events.iter().any(is_upsert_path("ephemeral~")),
        "modifying litter within grace window must not leak an Upsert: {:?}",
        sink.events
    );
}
