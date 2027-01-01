//! Live Windows NTFS watcher integration tests (Tier W, milestone W3).

#![cfg(windows)]

use std::{
    fs::{self, OpenOptions},
    io,
    os::windows::fs::OpenOptionsExt,
    path::Path,
    thread,
    time::Duration,
};

use sheaf_capture::{
    CaptureBackend, CaptureEvent, CaptureOptions, CaptureSink,
    classifier::Classifier,
    watcher::WatcherBackend,
};

#[derive(Default)]
struct RecordingSink {
    events: Vec<CaptureEvent>,
}

impl CaptureSink for RecordingSink {
    fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
        self.events.push(event);
        Ok(())
    }
}

fn opts(settle_ms: u64, litter_grace_ms: u64) -> CaptureOptions {
    CaptureOptions {
        settle_ms,
        litter_grace_ms,
        reconcile_interval_s: 3600,
        ..Default::default()
    }
}

fn backend(dir: &Path, options: CaptureOptions) -> WatcherBackend {
    let root = dir.canonicalize().expect("canonicalize temp root");
    let classifier = Classifier::without_global(&root, &options);
    WatcherBackend::new_with_classifier(root, options, classifier).expect("watcher backend")
}

fn write(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create parent");
    }
    fs::write(path, bytes).expect("write fixture");
}

#[test]
fn initial_import_and_hard_ignores_on_ntfs() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir.path().join("src").join("lib.rs"), b"pub fn hi() {}\n");
    write(&dir.path().join(".git").join("HEAD"), b"ref: refs/heads/main\n");
    write(&dir.path().join(".sheaf").join("FORMAT"), b"sheaf-v2-store\n2.0\n");

    let mut w = backend(dir.path(), opts(30, 500));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();

    assert!(sink
        .events
        .iter()
        .any(|e| matches!(e, CaptureEvent::Mkdir { path, .. } if path == Path::new("src"))));
    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == &Path::new("src").join("lib.rs") && bytes == b"pub fn hi() {}\n")
    ));
    assert!(!sink.events.iter().any(|e| match e {
        CaptureEvent::Upsert { path, .. }
        | CaptureEvent::Remove { path, .. }
        | CaptureEvent::Mkdir { path, .. } => {
            let s = path.to_string_lossy();
            s.contains(".git") || s.contains(".sheaf")
        }
        CaptureEvent::Rename { .. } => false,
    }));
}

#[test]
fn live_create_debounce_modify_and_delete() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = backend(dir.path(), opts(40, 500));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    let nested = dir.path().join("pkg").join("app.txt");
    write(&nested, b"v1\n");
    thread::sleep(Duration::from_millis(10));
    fs::write(&nested, b"v2\n").unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();

    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == &Path::new("pkg").join("app.txt") && bytes == b"v2\n")
    ));

    sink.events.clear();
    fs::remove_file(&nested).unwrap();
    w.poll(Duration::from_millis(120), &mut sink).unwrap();

    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Remove { path, .. } if path == &Path::new("pkg").join("app.txt"))
    ));
}

#[test]
fn atomic_temp_rename_hides_temp_file_and_updates_target() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target.txt");
    write(&target, b"original\n");

    let mut w = backend(dir.path(), opts(40, 500));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    let tmp = dir.path().join("editor.tmp");
    write(&tmp, b"updated\n");
    fs::rename(&tmp, &target).unwrap();
    w.poll(Duration::from_millis(200), &mut sink).unwrap();

    assert!(!sink.events.iter().any(|e| match e {
        CaptureEvent::Upsert { path, .. }
        | CaptureEvent::Remove { path, .. }
        | CaptureEvent::Mkdir { path, .. } => path.to_string_lossy().contains("editor.tmp"),
        CaptureEvent::Rename { from, to, .. } => {
            from.to_string_lossy().contains("editor.tmp")
                || to.to_string_lossy().contains("editor.tmp")
        }
    }));
    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("target.txt") && bytes == b"updated\n")
    ));
}

#[test]
fn tracked_rename_emits_rename_event() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("old.rs");
    let dst = dir.path().join("new.rs");
    write(&src, b"fn x() {}\n");

    let mut w = backend(dir.path(), opts(30, 500));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    fs::rename(&src, &dst).unwrap();
    w.poll(Duration::from_millis(150), &mut sink).unwrap();

    assert!(sink.events.iter().any(|e| matches!(
        e,
        CaptureEvent::Rename { from, to, .. }
            if from == Path::new("old.rs") && to == Path::new("new.rs")
    )));
}

#[test]
fn volatile_ring_and_gitignore_reload() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir.path().join(".gitignore"), b"*.log\n");
    write(&dir.path().join("run.log"), b"line1\n");
    write(&dir.path().join("keep.txt"), b"tracked\n");

    let mut w = backend(dir.path(), opts(30, 500));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    assert_eq!(w.ring_mut().get(Path::new("run.log")).unwrap().as_deref(), Some(&b"line1\n"[..]));
    assert!(!sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, .. } if path == Path::new("run.log"))
    ));

    // Reclassify keep.txt as volatile via .gitignore edit.
    sink.events.clear();
    fs::write(dir.path().join(".gitignore"), b"*.log\nkeep.txt\n").unwrap();
    w.poll(Duration::from_millis(150), &mut sink).unwrap();
    let mut m_sink = RecordingSink::default();
    w.mutation_barrier(&mut m_sink).unwrap();

    assert!(
        m_sink
            .events
            .iter()
            .chain(sink.events.iter())
            .any(|e| matches!(e, CaptureEvent::Remove { path, .. } if path == Path::new("keep.txt")))
    );
    assert_eq!(
        w.ring_mut().get(Path::new("keep.txt")).unwrap().as_deref(),
        Some(&b"tracked\n"[..])
    );
}

#[test]
fn litter_suppressed_until_grace_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = backend(dir.path(), opts(20, 120));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    write(&dir.path().join("notes.txt~"), b"backup\n");
    w.poll(Duration::from_millis(60), &mut sink).unwrap();
    assert!(!sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, .. } if path == Path::new("notes.txt~"))
    ));

    thread::sleep(Duration::from_millis(120));
    w.poll(Duration::from_millis(60), &mut sink).unwrap();
    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("notes.txt~") && bytes == b"backup\n")
    ));
}

#[test]
fn sharing_violation_backs_off_without_false_remove_and_captures_on_unlock() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("locked.txt");
    write(&target, b"v1\n");

    let mut w = backend(dir.path(), opts(20, 500));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    // Open exclusively (share_mode(0)), modify content, trigger watch notifications while locked.
    {
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(&target)
            .unwrap();
        use std::io::Write;
        f.set_len(0).unwrap();
        f.write_all(b"v2-unlocked\n").unwrap();
        f.sync_all().unwrap();

        w.poll(Duration::from_millis(120), &mut sink).unwrap();
        assert!(
            !sink
                .events
                .iter()
                .any(|e| matches!(e, CaptureEvent::Remove { path, .. } if path == Path::new("locked.txt"))),
            "sharing violation must never emit Remove"
        );
    }

    w.poll(Duration::from_millis(180), &mut sink).unwrap();
    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("locked.txt") && bytes == b"v2-unlocked\n")
    ));
}

#[test]
fn dropping_watcher_releases_directory_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_path_buf();
    let w = backend(&path, opts(20, 500));
    drop(w);
    drop(dir);
    assert!(!path.exists(), "TempDir should delete cleanly after WatcherBackend drop");
}

#[test]
fn fast_queue_barrier_flushes_immediately_without_settle_or_walk() {
    use std::time::Instant;

    let dir = tempfile::tempdir().unwrap();
    write(&dir.path().join(".gitignore"), b"untouched.log\n");
    write(&dir.path().join("untouched.log"), b"LOG");

    let mut w = backend(dir.path(), opts(60_000, 60_000));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    // Flip .gitignore (which schedules a deferred walk) and write a tracked file.
    fs::write(dir.path().join(".gitignore"), b"").unwrap();
    write(&dir.path().join("fresh.txt"), b"FRESH");
    thread::sleep(Duration::from_millis(50));

    let started = Instant::now();
    w.fast_queue_barrier(&mut sink).unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "fast_queue_barrier must flush without waiting 60s settle_ms"
    );
    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("fresh.txt") && bytes == b"FRESH")
    ));
    assert!(!sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, .. } if path == Path::new("untouched.log"))
    ));

    // A full mutation_barrier runs reconcile_walk and catches untouched.log.
    sink.events.clear();
    w.mutation_barrier(&mut sink).unwrap();
    assert!(sink.events.iter().any(
        |e| matches!(e, CaptureEvent::Upsert { path, bytes, .. } if path == Path::new("untouched.log") && bytes == b"LOG")
    ));
}

#[test]
fn sync_observed_path_prevents_duplicate_events_on_barriers() {
    let dir = tempfile::tempdir().unwrap();
    write(&dir.path().join("existing.txt"), b"v0");

    let mut w = backend(dir.path(), opts(60_000, 500));
    let mut sink = RecordingSink::default();
    w.reconcile(&mut sink).unwrap();
    sink.events.clear();

    let sub = dir.path().join("sub");
    fs::create_dir(&sub).unwrap();
    w.sync_observed_path(Path::new("sub")).unwrap();

    let nested = sub.join("synced.txt");
    fs::write(&nested, b"v1").unwrap();
    w.sync_observed_path(Path::new("sub/synced.txt")).unwrap();
    fs::write(&nested, b"v2").unwrap();
    w.sync_observed_path(Path::new("./sub/synced.txt")).unwrap();

    w.fast_queue_barrier(&mut sink).unwrap();
    w.reconcile(&mut sink).unwrap();
    w.mutation_barrier(&mut sink).unwrap();
    assert!(
        sink.events.is_empty(),
        "synced create/modify must produce 0 events: {:?}",
        sink.events
    );

    fs::remove_file(&nested).unwrap();
    w.sync_observed_path(Path::new("sub/synced.txt")).unwrap();
    w.fast_queue_barrier(&mut sink).unwrap();
    w.reconcile(&mut sink).unwrap();
    w.mutation_barrier(&mut sink).unwrap();
    assert!(
        sink.events.is_empty(),
        "synced delete must produce 0 events: {:?}",
        sink.events
    );
}
