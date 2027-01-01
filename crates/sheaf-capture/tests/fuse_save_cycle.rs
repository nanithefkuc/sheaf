#![cfg(target_os = "linux")]

//! Deterministic save-cycle tests for the Tier F backend (§4.4).
//!
//! These drive the fuser-free logic layer (`FuseVfs`) directly — no FUSE
//! mount, no timing dependence: settle windows are zeroed, background passes
//! are invoked explicitly, and every assertion is on the exact events the
//! sink received. Fixtures are isolated temp dirs with RAII cleanup.
//!
//! Coverage: last-writable-handle release, fsync, flush-not-a-boundary,
//! temp-swap rename correlation (temp never gets a FileId), tracked-source
//! overwrite (pattern 8), rename-to-new-path (pattern 7), exec/mode
//! preservation, truncate-intermediate suppression, long-open deadline
//! (incl. mmap-style writeback and open handles), read-only handles,
//! sink-failure retriable retention, §4.6 provenance rules, unlinked-open
//! inodes, setattr, mkdir/rmdir, symlinks, .git/.sheaf hard-ignore, and
//! bypass-write reconciliation.

use std::ffi::OsStr;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use sheaf_capture::fuse::inodes::SetattrRequest;
use sheaf_capture::fuse::vfs::FuseVfs;
use sheaf_capture::{CaptureEvent, CaptureOptions, CaptureSink, Provenance};

use libc::{O_CREAT, O_RDONLY, O_RDWR};

static COUNTER: AtomicUsize = AtomicUsize::new(0);
static ENV_LOCK: Mutex<()> = Mutex::new(());

/// Isolated temp repo with RAII cleanup.
struct TempRepo {
    path: PathBuf,
}

impl TempRepo {
    fn new(tag: &str) -> io::Result<Self> {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "sheaf-fuse-sc-{tag}-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn file(&self, rel: &str) -> PathBuf {
        self.path.join(rel)
    }
}

impl Drop for TempRepo {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Sink that logs every accepted event into a shared log; `fail_next` makes
/// exactly one capture call fail (sink-failure retention tests).
struct SharedSink {
    log: Arc<Mutex<Vec<CaptureEvent>>>,
    fail_next: Arc<AtomicUsize>,
}

impl CaptureSink for SharedSink {
    fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
        if self.fail_next.load(Ordering::SeqCst) > 0 {
            // Consume one failure budget.
            self.fail_next.fetch_sub(1, Ordering::SeqCst);
            return Err(io::Error::other("injected sink failure"));
        }
        self.log.lock().unwrap().push(event);
        Ok(())
    }
}

struct Harness {
    repo: TempRepo,
    vfs: FuseVfs,
    log: Arc<Mutex<Vec<CaptureEvent>>>,
    fail_next: Arc<AtomicUsize>,
}

impl Harness {
    fn new(tag: &str) -> Self {
        Self::with_options(tag, test_options())
    }

    fn with_options(tag: &str, options: CaptureOptions) -> Self {
        let repo = TempRepo::new(tag).expect("temp repo");
        let log = Arc::new(Mutex::new(Vec::new()));
        let fail_next = Arc::new(AtomicUsize::new(0));
        let sink = SharedSink {
            log: log.clone(),
            fail_next: fail_next.clone(),
        };
        let vfs = FuseVfs::new(&repo.path, options, Box::new(sink)).expect("vfs");
        Self {
            repo,
            vfs,
            log,
            fail_next,
        }
    }

    /// Delivers the outbox (the mounted delivery loop's job; this harness
    /// has no loop) and returns every accepted event.
    fn events(&self) -> Vec<CaptureEvent> {
        self.vfs.drain().expect("outbox delivery");
        self.delivered()
    }

    /// Events accepted so far, without delivering the outbox.
    fn delivered(&self) -> Vec<CaptureEvent> {
        self.log.lock().unwrap().clone()
    }

    fn upserts(&self, path: &str) -> Vec<UpsertView> {
        upserts_of(self.events(), path)
    }

    /// Upsert images accepted so far for `path`, without delivering.
    fn delivered_upserts(&self, path: &str) -> Vec<Vec<u8>> {
        upserts_of(self.delivered(), path)
            .into_iter()
            .map(|upsert| upsert.0)
            .collect()
    }

    fn removes(&self, path: &str) -> usize {
        self.events()
            .iter()
            .filter(|e| matches!(e, CaptureEvent::Remove { path: p, .. } if p == Path::new(path)))
            .count()
    }

    fn renames(&self) -> Vec<(PathBuf, PathBuf)> {
        self.events()
            .into_iter()
            .filter_map(|e| match e {
                CaptureEvent::Rename { from, to, .. } => Some((from, to)),
                _ => None,
            })
            .collect()
    }

    fn mkdirs(&self) -> Vec<(PathBuf, u32)> {
        self.events()
            .into_iter()
            .filter_map(|e| match e {
                CaptureEvent::Mkdir { path, mode, .. } => Some((path, mode)),
                _ => None,
            })
            .collect()
    }
}

type UpsertView = (Vec<u8>, u32, Provenance, Option<String>, Option<sheaf_core::mask::Mask>);

/// Every Upsert for `path`: image, mode, provenance, actor, read base.
fn upserts_of(events: Vec<CaptureEvent>, path: &str) -> Vec<UpsertView> {
    events
        .into_iter()
        .filter_map(|e| match e {
            CaptureEvent::Upsert {
                path: p,
                bytes,
                mode,
                meta,
                ..
            } if p == Path::new(path) => Some((
                bytes,
                mode,
                meta.provenance,
                meta.actor,
                meta.read_base,
            )),
            _ => None,
        })
        .collect()
}

/// Deterministic options: zero settle window (passes are explicit), zero
/// long-open deadline (every pass captures due writers).
fn test_options() -> CaptureOptions {
    let mut options = CaptureOptions::default();
    options.settle_ms = 0;
    options.max_open_ms = 0;
    options
}

fn pid() -> u32 {
    std::process::id()
}

fn name(s: &str) -> &OsStr {
    OsStr::new(s)
}

fn lookup(h: &Harness, parent: u64, child: &str) -> u64 {
    h.vfs.lookup(parent, name(child)).expect("lookup").0
}

// ----------------------------------------------------------------------
// §4.4 capture points
// ----------------------------------------------------------------------

#[test]
fn last_writable_handle_release_captures_exact_image() {
    let h = Harness::new("last-handle");
    std::fs::write(h.repo.file("a.txt"), b"original").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let h1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    let h2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(h1, 0, b"AAAAAAAAAA", 0, pid()).unwrap();
    h.vfs.write(h2, 10, b"BB", 0, pid()).unwrap();

    // First release: not the last write-capable handle — no capture.
    h.vfs.release(h1, pid()).unwrap();
    assert!(
        h.upserts("a.txt")
            .iter()
            .all(|u| u.0 != b"AAAAAAAAAABB".to_vec()),
        "capture fired before the last writable handle release"
    );

    // Last release: exactly one save with the exact final image (the
    // initial import event precedes it).
    h.vfs.release(h2, pid()).unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "expected import + one save, got {upserts:?}");
    assert_eq!(upserts[1].0, b"AAAAAAAAAABB");
}

#[test]
fn fsync_is_a_capture_point() {
    let h = Harness::new("fsync");
    std::fs::write(h.repo.file("a.txt"), b"one").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"two", 0, pid()).unwrap();
    h.vfs.fsync(fh, false, pid()).unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].0, b"two", "fsync must capture the exact image");

    h.vfs.write(fh, 0, b"XYZ", 0, pid()).unwrap();
    h.vfs.fsync(fh, false, pid()).unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 3);
    assert_eq!(upserts[2].0, b"XYZ");

    // No further writes: release adds nothing.
    h.vfs.release(fh, pid()).unwrap();
    assert_eq!(h.upserts("a.txt").len(), 3);
}

#[test]
fn flush_alone_is_not_a_capture_point() {
    let h = Harness::new("flush");
    std::fs::write(h.repo.file("a.txt"), b"one").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"two", 0, pid()).unwrap();
    // FLUSH fires on every close(); it must never be the boundary (§4.4).
    h.vfs.flush(fh).unwrap();
    assert_eq!(
        h.upserts("a.txt").len(),
        1,
        "FLUSH captured a save (only the import may exist)"
    );
    h.vfs.release(fh, pid()).unwrap();
    assert_eq!(h.upserts("a.txt").len(), 2);
    assert_eq!(h.upserts("a.txt")[1].0, b"two");
}

#[test]
fn read_only_handle_never_captures() {
    let h = Harness::new("readonly");
    std::fs::write(h.repo.file("a.txt"), b"one").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDONLY, pid()).unwrap().fh;
    let data = h.vfs.read(fh, 0, 100).unwrap();
    assert_eq!(data, b"one");
    h.vfs.release(fh, pid()).unwrap();
    // Only the import event; the read-only open/release produced nothing.
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 1);
    assert_eq!(upserts[0].0, b"one");
}

// ----------------------------------------------------------------------
// §4.5 save patterns
// ----------------------------------------------------------------------

#[test]
fn temp_rename_never_gives_temp_a_fileid() {
    let h = Harness::new("temp-swap");
    std::fs::write(h.repo.file("dst.txt"), b"old-dst").unwrap();
    h.vfs.run_import_pass().unwrap();

    // Atomic-save editor: create temp, write, close (release), then rename.
    let tmp = h
        .vfs
        .create(1, name("tmp.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(tmp.fh, 0, b"tmp-content", 0, pid()).unwrap();
    h.vfs.release(tmp.fh, pid()).unwrap();
    // First save of a mount-created file waits in the settle window; the
    // settle pass is never run before the rename, so the temp observation
    // is still pending.
    assert!(
        h.upserts("tmp.txt").is_empty(),
        "temp file produced a save event before correlation"
    );

    h.vfs
        .rename(1, name("tmp.txt"), 1, name("dst.txt"), pid())
        .unwrap();

    // The save lands on dst with the temp's exact bytes; the temp itself
    // never produces an event (no FileId downstream).
    let dst_upserts = h.upserts("dst.txt");
    assert_eq!(dst_upserts.len(), 2, "import + temp-swap save: {dst_upserts:?}");
    assert_eq!(dst_upserts[1].0, b"tmp-content");
    assert!(h.upserts("tmp.txt").is_empty());
    assert_eq!(h.removes("tmp.txt"), 0, "temp must not produce a Remove");
}

#[test]
fn tracked_source_overwrite_rename() {
    // Pattern 8: mv a b over a tracked b — dst keeps its FileId (content
    // recorded there), src's FileId is dropped, one batch.
    let h = Harness::new("pattern8");
    std::fs::write(h.repo.file("a.txt"), b"AAA").unwrap();
    std::fs::write(h.repo.file("b.txt"), b"BBB").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"AAA2", 0, pid()).unwrap();
    h.vfs.release(fh, pid()).unwrap();

    h.vfs.rename(1, name("a.txt"), 1, name("b.txt"), pid()).unwrap();

    // b.txt receives a's new content; a.txt's FileId is removed.
    let b_upserts = h.upserts("b.txt");
    assert_eq!(b_upserts.len(), 2, "import + overwrite: {b_upserts:?}");
    assert_eq!(b_upserts[1].0, b"AAA2");
    assert_eq!(h.removes("a.txt"), 1, "tracked source must be removed");
}

#[test]
fn rename_new_path_moves_fileid() {
    // Pattern 7: rename to a new path keeps the FileId (Rename event).
    let h = Harness::new("pattern7");
    std::fs::write(h.repo.file("a.txt"), b"AAA").unwrap();
    h.vfs.run_import_pass().unwrap();

    h.vfs.rename(1, name("a.txt"), 1, name("c.txt"), pid()).unwrap();

    let renames = h.renames();
    assert_eq!(renames.len(), 1);
    assert_eq!(renames[0], (PathBuf::from("a.txt"), PathBuf::from("c.txt")));
    assert!(h.upserts("c.txt").is_empty());
    assert_eq!(h.removes("a.txt"), 0);
}

// ----------------------------------------------------------------------
// Modes, truncate intermediates, deadlines
// ----------------------------------------------------------------------

#[test]
fn exec_mode_preserved_in_capture() {
    let h = Harness::new("exec");
    let out = h
        .vfs
        .create(1, name("script.sh"), 0o755, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"#!/bin/sh\n", 0, pid()).unwrap();
    h.vfs.release(out.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();

    let upserts = h.upserts("script.sh");
    assert_eq!(upserts.len(), 1);
    assert_eq!(upserts[0].1, 0o100755, "exec bit must be preserved");

    // chmod back to 0o644 through setattr: mode is part of the projection,
    // so the change is captured.
    let a = lookup(&h, 1, "script.sh");
    h.vfs
        .setattr(
            a,
            &SetattrRequest {
                mode: Some(0o644),
                ..Default::default()
            },
            pid(),
        )
        .unwrap();
    let upserts = h.upserts("script.sh");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].1, 0o100644);
    let mode = std::fs::metadata(h.repo.file("script.sh"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o7777, 0o644, "backing mode must change");
}

#[test]
fn truncate_intermediates_not_captured() {
    let h = Harness::new("truncate");
    std::fs::write(h.repo.file("a.txt"), b"old-content").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"X", 0, pid()).unwrap();
    // Truncate while a writable handle is open: intermediate state, never
    // captured (§4.4).
    h.vfs
        .setattr(
            a,
            &SetattrRequest {
                size: Some(0),
                fh: Some(fh),
                ..Default::default()
            },
            pid(),
        )
        .unwrap();
    assert!(
        h.upserts("a.txt")
            .iter()
            .all(|u| u.0 != b"X".to_vec() && !u.0.is_empty()),
        "intermediate captured"
    );
    h.vfs.write(fh, 0, b"YZ", 0, pid()).unwrap();
    h.vfs.release(fh, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "import + only the final image: {upserts:?}");
    assert_eq!(upserts[1].0, b"YZ");
}

#[test]
fn long_open_deadline_capture() {
    let h = Harness::new("deadline");
    std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
    h.vfs.run_import_pass().unwrap();

    // (a) Existing file, long-open writer: deadline captures without release.
    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"v2", 0, pid()).unwrap();
    h.vfs.run_deadline_pass().unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "import + deadline capture");
    assert_eq!(upserts[1].0, b"v2");

    // (b) Periodic capture of a still-open writer (logs/SQLite pattern).
    h.vfs.write(fh, 0, b"v3", 0, pid()).unwrap();
    h.vfs.run_deadline_pass().unwrap();
    assert_eq!(h.upserts("a.txt").len(), 3);
    assert_eq!(h.upserts("a.txt")[2].0, b"v3");
    h.vfs.release(fh, pid()).unwrap();
    assert_eq!(h.upserts("a.txt").len(), 3, "release after deadline adds nothing");

    // (c) Mount-created file: deadline routes through the settle pipeline.
    let out = h
        .vfs
        .create(1, name("log.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"line\n", 0, pid()).unwrap();
    h.vfs.run_deadline_pass().unwrap();
    assert!(
        h.upserts("log.txt").is_empty(),
        "new-file first save must wait for settle"
    );
    h.vfs.run_settle_pass().unwrap();
    let log_upserts = h.upserts("log.txt");
    assert_eq!(log_upserts.len(), 1);
    assert_eq!(log_upserts[0].0, b"line\n");
}

#[test]
fn mmap_style_writeback_captured_at_deadline() {
    // MAP_SHARED writers surface as write() traffic once the kernel writes
    // dirty pages back; with the writeback cache disabled that traffic
    // reaches the daemon, and the deadline captures it while the handle is
    // still open.
    let h = Harness::new("mmap");
    std::fs::write(h.repo.file("db.txt"), b"").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "db.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"page1", 0, pid()).unwrap();
    // No release, no fsync: only the deadline may capture.
    h.vfs.run_deadline_pass().unwrap();
    let upserts = h.upserts("db.txt");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].0, b"page1");
    h.vfs.release(fh, pid()).unwrap();
}

// ----------------------------------------------------------------------
// Retention, provenance, unlink semantics
// ----------------------------------------------------------------------

#[test]
fn sink_failure_keeps_observation_retriable() {
    let h = Harness::new("sink-fail");
    std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"v2", 0, pid()).unwrap();
    h.fail_next.store(1, Ordering::SeqCst);

    // Release never waits on delivery: the capture is queued …
    h.vfs.release(fh, pid()).unwrap();
    // … the delivery failure surfaces to the delivery loop …
    assert!(h.vfs.drain().is_err(), "capture sink failure must propagate");
    assert_eq!(
        h.delivered_upserts("a.txt"),
        [b"v1".to_vec()],
        "only the import event may exist before retry"
    );

    // … and the observation stays re-triable with the exact image.
    h.vfs.run_retry_pass().unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].0, b"v2", "retried observation must carry the exact image");
}

#[test]
fn provenance_authoritative_only_for_bound_inplace_writer() {
    // (a) Read + write through the same handle, no external change:
    // the save is bound to the read → Authoritative with the exact
    // served mask (the read bound against the committed fingerprint).
    let h = Harness::new("prov-auth");
    std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"v1", 100, false));
    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh, 0, 100).unwrap(), b"v1");
    h.vfs.write(fh, 0, b"v2", 0, pid()).unwrap();
    h.vfs.release(fh, pid()).unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.last().unwrap().2, Provenance::Authoritative);
    assert_eq!(
        upserts.last().unwrap().4,
        Some(mask_with(100)),
        "authoritative base is the exact served mask"
    );

    // (b) Blind writer (no read): Unknown, never a hint upgrade.
    let h = Harness::new("prov-blind");
    std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
    h.vfs.run_import_pass().unwrap();
    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"v2", 0, pid()).unwrap();
    h.vfs.release(fh, pid()).unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.last().unwrap().2, Provenance::Unknown);
}

#[test]
fn provenance_hint_for_session_read_episode() {
    // A session that read the file earlier saves through a different handle:
    // possible-stale → Hint, never Authoritative.
    let _guard = ENV_LOCK.lock().unwrap();
    // SAFETY: single-test process section guarded by ENV_LOCK; the value is
    // read from /proc/self/environ by the attribution layer.
    unsafe { std::env::set_var("SHEAF_SESSION", "s1") };
    let result = (|| -> io::Result<()> {
        let h = Harness::new("prov-hint");
        std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
        h.vfs.run_import_pass().unwrap();
        seed_projection(&h, "a.txt", fingerprint(b"v1", 100, false));
        let a = lookup(&h, 1, "a.txt");
        // Episode 1: read through one handle (binds; episode recorded).
        let h1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
        assert_eq!(h.vfs.read(h1, 0, 100).unwrap(), b"v1");
        h.vfs.release(h1, pid()).unwrap();
        // Episode 2: write through a different handle, never read.
        let h2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
        h.vfs.write(h2, 0, b"v2", 0, pid()).unwrap();
        h.vfs.release(h2, pid()).unwrap();
        let upserts = h.upserts("a.txt");
        assert_eq!(upserts.last().unwrap().2, Provenance::Hint);
        assert_eq!(upserts.last().unwrap().4, Some(mask_with(100)));
        Ok(())
    })();
    unsafe { std::env::remove_var("SHEAF_SESSION") };
    result.unwrap();
}

#[test]
fn unlinked_open_inode_writes_not_captured() {
    // Unlink delivers Remove; subsequent writes through the still-open
    // handle have no path to attribute to and are not captured.
    let h = Harness::new("unlinked-open");
    let out = h
        .vfs
        .create(1, name("a.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"data", 0, pid()).unwrap();
    h.vfs.unlink(1, name("a.txt"), false, pid()).unwrap();
    assert_eq!(h.removes("a.txt"), 1);
    // Writes through the open handle after unlink …
    h.vfs.write(out.fh, 4, b"-more", 0, pid()).unwrap();
    h.vfs.release(out.fh, pid()).unwrap();
    assert!(
        h.upserts("a.txt").is_empty(),
        "pathless inode writes must not be captured"
    );
    assert_eq!(h.events().len(), 1, "only the Remove event");
}

#[test]
fn setattr_mode_and_truncate_without_handles() {
    let h = Harness::new("setattr");
    std::fs::write(h.repo.file("a.txt"), b"data").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    h.vfs
        .setattr(
            a,
            &SetattrRequest {
                mode: Some(0o600),
                ..Default::default()
            },
            pid(),
        )
        .unwrap();
    let mode = std::fs::metadata(h.repo.file("a.txt"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o7777, 0o600);
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "mode change captured");
    assert_eq!(upserts[1].1, 0o100600);

    // Truncate with no open handle is final → captured.
    h.vfs
        .setattr(
            a,
            &SetattrRequest {
                size: Some(2),
                ..Default::default()
            },
            pid(),
        )
        .unwrap();
    assert_eq!(std::fs::metadata(h.repo.file("a.txt")).unwrap().len(), 2);
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 3);
    assert_eq!(upserts[2].0, b"da");
}

#[test]
fn mkdir_rmdir_events() {
    let h = Harness::new("mkdir");
    h.vfs.mkdir(1, name("sub"), 0o755, 0, pid()).unwrap();
    assert!(h.repo.file("sub").is_dir());
    let mkdirs = h.mkdirs();
    assert_eq!(mkdirs.len(), 1);
    assert_eq!(mkdirs[0].0, PathBuf::from("sub"));
    assert_eq!(mkdirs[0].1, 0o040755);

    h.vfs.unlink(1, name("sub"), true, pid()).unwrap();
    assert!(!h.repo.file("sub").exists());
    assert_eq!(h.removes("sub"), 1);
}

#[test]
fn symlink_capture_via_settle() {
    let h = Harness::new("symlink");
    h.vfs
        .symlink(1, name("link"), Path::new("target.txt"), pid())
        .unwrap();
    assert!(h.repo.file("link").symlink_metadata().is_ok());
    h.vfs.run_settle_pass().unwrap();

    let events = h.events();
    assert_eq!(events.len(), 1);
    match &events[0] {
        CaptureEvent::Upsert {
            path,
            bytes,
            is_symlink,
            mode,
            ..
        } => {
            assert_eq!(path, &PathBuf::from("link"));
            assert_eq!(bytes, b"target.txt");
            assert!(*is_symlink);
            assert_eq!(*mode, 0o120777);
        }
        other => panic!("expected symlink Upsert, got {other:?}"),
    }
}

// ----------------------------------------------------------------------
// Hard-ignore and reconciliation
// ----------------------------------------------------------------------

#[test]
fn git_sheaf_hard_ignored() {
    let h = Harness::new("hard-ignore");
    // Operations succeed (pass through safely) …
    h.vfs.mkdir(1, name(".git"), 0o755, 0, pid()).unwrap();
    let git = lookup(&h, 1, ".git");
    let out = h
        .vfs
        .create(git, name("config"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"[core]\n", 0, pid()).unwrap();
    h.vfs.release(out.fh, pid()).unwrap();
    // `.sheaf` already exists: the durable volatile ring lives at
    // `<root>/.sheaf/volatile/ring` and is created with the mount state
    // (§4.3), so mkdir through the mount correctly answers EEXIST.
    // Pass-through is verified on the existing hard-ignored directory
    // instead: a file created inside it must land for real and emit
    // nothing.
    let sheaf = lookup(&h, 1, ".sheaf");
    let out = h
        .vfs
        .create(sheaf, name("probe"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"probe\n", 0, pid()).unwrap();
    h.vfs.release(out.fh, pid()).unwrap();
    // … and passes never emit capture events.
    h.vfs.run_import_pass().unwrap();
    h.vfs.run_reconcile_pass().unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert!(h.events().is_empty(), "hard-ignored paths emitted events");
    // Backing state is real (pass-through).
    assert_eq!(
        std::fs::read(h.repo.file(".git/config")).unwrap(),
        b"[core]\n"
    );
    assert_eq!(
        std::fs::read(h.repo.file(".sheaf/probe")).unwrap(),
        b"probe\n"
    );
}

#[test]
fn bypass_write_detected_by_reconcile() {
    let h = Harness::new("bypass");
    std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
    h.vfs.run_import_pass().unwrap();

    // A writer that bypasses the mount (sandbox/container): invisible to
    // the FUSE surface, found by backing reconciliation.
    std::fs::write(h.repo.file("a.txt"), b"v2-bypass").unwrap();
    h.vfs.run_reconcile_pass().unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "import + drift capture");
    assert_eq!(upserts[1].0, b"v2-bypass");
    assert_eq!(
        upserts[1].3,
        Some("offline".to_string()),
        "drift must be attributed offline (§4.1)"
    );
    assert_eq!(upserts[1].2, Provenance::Unknown);
}

#[test]
fn bypass_rename_pairs_by_inode_identity() {
    let h = Harness::new("bypass-rename");
    std::fs::write(h.repo.file("a.txt"), b"AAA").unwrap();
    h.vfs.run_import_pass().unwrap();

    // Bypass rename of a tracked file: reconcile pairs vanished-old with
    // new-path by (dev, ino).
    std::fs::rename(h.repo.file("a.txt"), h.repo.file("b.txt")).unwrap();
    h.vfs.run_reconcile_pass().unwrap();

    let renames = h.renames();
    assert_eq!(renames.len(), 1, "bypass rename must pair as Rename");
    assert_eq!(renames[0], (PathBuf::from("a.txt"), PathBuf::from("b.txt")));
    assert_eq!(h.removes("a.txt"), 0, "paired rename must not Remove");
}

// ----------------------------------------------------------------------
// FIFO retention regressions (host blocker 2): a failed observation is
// never dropped or reordered — it is re-delivered with its exact bytes
// ahead of everything queued after it.
// ----------------------------------------------------------------------

#[test]
fn failed_observation_precedes_newer_one_in_fifo() {
    let h = Harness::new("fifo-order");
    std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    // B: write v2; release with the sink failing once.
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"v2", 0, pid()).unwrap();
    h.fail_next.store(1, Ordering::SeqCst);
    h.vfs.release(fh, pid()).unwrap();
    assert!(h.vfs.drain().is_err(), "sink failure must propagate");
    assert_eq!(
        h.delivered_upserts("a.txt"),
        [b"v1".to_vec()],
        "only the import may be delivered while B fails"
    );

    // C: a newer capture queued behind the failed B. The next drain
    // delivers failed B (head) first with exact bytes, then C — B must
    // never be dropped or reordered.
    let fh2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh2, 0, b"v3", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(
        upserts.len(),
        3,
        "import, B and C must all be delivered: {upserts:?}"
    );
    assert_eq!(upserts[1].0, b"v2", "failed B re-delivered first, exact bytes");
    assert_eq!(upserts[2].0, b"v3", "newer C follows in FIFO order");
}

#[test]
fn failed_observation_survives_unlink_of_inode() {
    let h = Harness::new("fifo-unlink");
    std::fs::write(h.repo.file("a.txt"), b"v1").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh, 0, b"v2", 0, pid()).unwrap();
    h.fail_next.store(1, Ordering::SeqCst);
    h.vfs.release(fh, pid()).unwrap();
    assert!(h.vfs.drain().is_err(), "sink failure must propagate");
    assert_eq!(
        h.delivered_upserts("a.txt"),
        [b"v1".to_vec()],
        "only the import may be delivered while B fails"
    );

    // Unlink the inode while the failed observation (v2) sits at the FIFO
    // head: reconciliation emits the Remove; the exact observed bytes are
    // still delivered, ahead of the Remove, in FIFO order.
    std::fs::remove_file(h.repo.file("a.txt")).unwrap();
    h.vfs.run_reconcile_pass().unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(
        upserts.len(),
        2,
        "import + exact observed bytes must survive the unlink: {upserts:?}"
    );
    assert_eq!(
        upserts[1].0, b"v2",
        "exact observed bytes delivered ahead of the Remove"
    );
    assert_eq!(h.removes("a.txt"), 1);
}

// ----------------------------------------------------------------------
// §4.6 read tracking: served generations, episodes, provenance evolution
// ----------------------------------------------------------------------

fn mask_with(id: u64) -> sheaf_core::mask::Mask {
    let mut m = sheaf_core::mask::Mask::new();
    m.insert(id);
    m
}

/// The exact committed typed fingerprint the runtime computes from the
/// Store's resolved projection: mask + blake3 crypto identity + size +
/// kind/exec. A mask alone can never prove image equivalence — the
/// hash is the image proof.
fn fingerprint(
    bytes: &[u8],
    mask_id: u64,
    executable: bool,
) -> sheaf_capture::fuse::CommittedProjection {
    let mut m = sheaf_core::mask::Mask::new();
    m.insert(mask_id);
    sheaf_capture::fuse::CommittedProjection {
        mask: m,
        hash: sheaf_core::blob::hash_bytes(bytes),
        size: bytes.len() as u64,
        executable,
        is_symlink: false,
    }
}

/// Feed the committed projection for `path` (as the runtime does after a
/// durable commit); `writer_session: None` — no episode exists yet.
fn seed_projection(h: &Harness, path: &str, fp: sheaf_capture::fuse::CommittedProjection) {
    h.vfs
        .note_projection_committed(Path::new(path), Some(fp), None)
        .unwrap();
}

/// A real second session: a child process exec'd with its own
/// `SHEAF_SESSION`, whose `/proc/<pid>/environ` the attribution layer
/// reads (in-process `set_var` is not a distinct session: attribution is
/// keyed per PID).
fn spawn_session_child(session: &str) -> std::process::Child {
    std::process::Command::new("sh")
        .arg("-c")
        .arg("sleep 30")
        .env("SHEAF_SESSION", session)
        .spawn()
        .expect("spawn session child")
}

#[test]
fn served_read_records_committed_generation() {
    // The runtime feeds the exact committed fingerprint; the first valid
    // read binds it (served bytes == committed fingerprint), and the
    // session's next blind save Hints with the earliest retained mask.
    let h = Harness::new("served-gen");
    std::fs::write(h.repo.file("a.txt"), b"original").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"original", 100, false));

    let a = lookup(&h, 1, "a.txt");
    let fh1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"original");
    h.vfs.release(fh1, pid()).unwrap();

    // Blind save through a different handle, same session: the read
    // evidence carries the earliest retained mask.
    let fh2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh2, 0, b"v2", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "import + save: {upserts:?}");
    assert_eq!(upserts[1].2, Provenance::Hint);
    assert_eq!(upserts[1].4, Some(mask_with(100)), "earliest retained mask");
}

#[test]
fn probe_after_external_change_never_blesses() {
    // Bytes no longer match the committed fingerprint: the read records
    // nothing, and a later save stays Unknown — a probe can never bless
    // an old buffer.
    let h = Harness::new("probe-no-bless");
    std::fs::write(h.repo.file("a.txt"), b"original").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"original", 100, false));

    // External change through the backing tree (bypass), no reconcile.
    std::fs::write(h.repo.file("a.txt"), b"changed").unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh1 = h.vfs.open(a, O_RDONLY, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"changed");
    h.vfs.release(fh1, pid()).unwrap();

    let fh2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh2, 0, b"v2", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].2, Provenance::Unknown);
    assert_eq!(upserts[1].4, None, "no blessing over changed bytes");
}

#[test]
fn feedback_b_while_disk_a_does_not_bind_mask_b_to_a() {
    // Feedback B (mask 200, fingerprint of B) lands while the disk still
    // holds A: the read serves A — it must NOT bind mask 200 to A's
    // bytes. The blind save stays Unknown with no base.
    let h = Harness::new("feedback-b-disk-a");
    std::fs::write(h.repo.file("a.txt"), b"aaa").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"aaa", 100, false));
    h.vfs
        .note_projection_committed(
            Path::new("a.txt"),
            Some(fingerprint(b"bbb", 200, false)),
            None,
        )
        .unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh1 = h.vfs.open(a, O_RDONLY, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"aaa");
    h.vfs.release(fh1, pid()).unwrap();

    let fh2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh2, 0, b"x", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].2, Provenance::Unknown);
    assert_eq!(upserts[1].4, None, "mask 200 must not bind to served A bytes");
}

#[test]
fn feedback_b_while_newer_c_on_disk_does_not_bind_b_to_c() {
    // Symmetric: the committed fingerprint moves back (B) while a newer
    // image C sits on disk: the read serves C ≠ B — no binding, Unknown.
    let h = Harness::new("feedback-b-disk-c");
    std::fs::write(h.repo.file("a.txt"), b"ccc").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"ccc", 300, false));
    h.vfs
        .note_projection_committed(
            Path::new("a.txt"),
            Some(fingerprint(b"bbb", 200, false)),
            None,
        )
        .unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh1 = h.vfs.open(a, O_RDONLY, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"ccc");
    h.vfs.release(fh1, pid()).unwrap();

    let fh2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh2, 0, b"x", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].2, Provenance::Unknown);
    assert_eq!(upserts[1].4, None, "mask 200 must not bind to served C bytes");
}

#[test]
fn read_a_then_current_becomes_b_never_authoritative_b() {
    // A read binds A; a separate current image B becomes committed; the
    // bound handle's save must NEVER be Authoritative with base B — the
    // stale episode A wins as Hint.
    let h = Harness::new("read-a-current-b");
    std::fs::write(h.repo.file("a.txt"), b"aaa").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"aaa", 100, false));

    let a = lookup(&h, 1, "a.txt");
    let fh1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"aaa");

    // Materialized change: the committed projection moves to B; every
    // episode on the path goes stale (retained).
    h.vfs
        .note_projection_committed(
            Path::new("a.txt"),
            Some(fingerprint(b"bbb", 200, false)),
            None,
        )
        .unwrap();

    // Write through the bound handle and save.
    h.vfs.write(fh1, 0, b"own", 0, pid()).unwrap();
    h.vfs.release(fh1, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "{upserts:?}");
    assert_eq!(upserts[1].2, Provenance::Hint);
    assert_eq!(
        upserts[1].4,
        Some(mask_with(100)),
        "stale episode A wins; never base B"
    );
}

#[test]
fn older_episode_probe_old_buffer_write_remains_hint_a() {
    // An older/stale episode overrides a reopened handle's clean proof:
    // the probe's bind is refused even though the served bytes match the
    // current committed fingerprint; the old-buffer write stays Hint A.
    let h = Harness::new("older-episode-probe");
    std::fs::write(h.repo.file("a.txt"), b"orig").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"orig", 100, false));

    let a = lookup(&h, 1, "a.txt");
    // This session reads: episode A (fresh, current).
    let fh1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"orig");
    h.vfs.release(fh1, pid()).unwrap();

    // An older generation B lands (materialized): episode A goes stale.
    std::fs::write(h.repo.file("a.txt"), b"bbb").unwrap();
    h.vfs
        .note_projection_committed(
            Path::new("a.txt"),
            Some(fingerprint(b"bbb", 200, false)),
            None,
        )
        .unwrap();

    // Reopen/read RW probe: bind REFUSED (stale episode overrides).
    let fhp = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fhp, 0, 100).unwrap(), b"bbb");

    // Old-buffer write through the probe handle, then save: Hint A.
    h.vfs.write(fhp, 0, b"old-buffer", 0, pid()).unwrap();
    h.vfs.release(fhp, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "{upserts:?}");
    assert_eq!(upserts[1].2, Provenance::Hint);
    assert_eq!(upserts[1].4, Some(mask_with(100)), "older episode A wins");
}

#[test]
fn unknown_when_mask_absent() {
    // No committed fingerprint fed: reads cannot bind, and the save
    // stays Unknown with no base — never a None-base Authoritative.
    let h = Harness::new("no-mask");
    std::fs::write(h.repo.file("a.txt"), b"aaa").unwrap();
    h.vfs.run_import_pass().unwrap();

    let a = lookup(&h, 1, "a.txt");
    let fh1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"aaa");
    h.vfs.write(fh1, 0, b"v2", 0, pid()).unwrap();
    h.vfs.release(fh1, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].2, Provenance::Unknown);
    assert_eq!(upserts[1].4, None, "no committed mask → no base");
}

#[test]
fn same_session_undo_then_probe_temp_swap_remains_hint_a() {
    // Same-session undo (materialized) stales the episode without
    // forgetting it: a probe never renews it, and the temp-swap save of
    // the old buffer stays Hint A.
    let h = Harness::new("undo-temp-swap");
    std::fs::write(h.repo.file("dst.txt"), b"orig").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "dst.txt", fingerprint(b"orig", 100, false));

    let dst = lookup(&h, 1, "dst.txt");
    let fh1 = h.vfs.open(dst, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"orig");
    h.vfs.release(fh1, pid()).unwrap();

    // Undo materialization: the runtime writes the pre-session buffer
    // and commits a new projection; episodes go stale (retained).
    std::fs::write(h.repo.file("dst.txt"), b"undo").unwrap();
    h.vfs
        .note_projection_committed(
            Path::new("dst.txt"),
            Some(fingerprint(b"undo", 200, false)),
            None,
        )
        .unwrap();

    // Probe read: refused (stale episode), never renews.
    let fhp = h.vfs.open(dst, O_RDONLY, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fhp, 0, 100).unwrap(), b"undo");
    h.vfs.release(fhp, pid()).unwrap();

    // Temp swap saves the old buffer over dst.
    let tmp = h
        .vfs
        .create(1, name("tmp.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(tmp.fh, 0, b"old-buffer", 0, pid()).unwrap();
    h.vfs.release(tmp.fh, pid()).unwrap();
    h.vfs
        .rename(1, name("tmp.txt"), 1, name("dst.txt"), pid())
        .unwrap();

    let dst_upserts = h.upserts("dst.txt");
    // import + temp-swap save.
    assert_eq!(dst_upserts.len(), 2, "{dst_upserts:?}");
    assert_eq!(dst_upserts[1].2, Provenance::Hint);
    assert_eq!(dst_upserts[1].4, Some(mask_with(100)), "Hint A survives undo");
    assert!(h.upserts("tmp.txt").is_empty());
}

#[test]
fn executable_bit_part_of_fingerprint() {
    // The stamp's executable bit is part of the proof: a matching exec
    // bit binds (Authoritative with the exact mask); a mismatched one
    // refuses the bind (Unknown).
    let h = Harness::new("exec-bit");
    let out = h
        .vfs
        .create(1, name("run.sh"), 0o755, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"#!/bin/sh\n", 0, pid()).unwrap();
    h.vfs.release(out.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert_eq!(h.upserts("run.sh").len(), 1);
    seed_projection(&h, "run.sh", fingerprint(b"#!/bin/sh\n", 100, true));

    let r = lookup(&h, 1, "run.sh");
    let fh = h.vfs.open(r, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh, 0, 100).unwrap(), b"#!/bin/sh\n");
    h.vfs.write(fh, 0, b"v2", 0, pid()).unwrap();
    h.vfs.release(fh, pid()).unwrap();
    let upserts = h.upserts("run.sh");
    assert_eq!(upserts.len(), 2);
    assert_eq!(upserts[1].2, Provenance::Authoritative);
    assert_eq!(upserts[1].4, Some(mask_with(100)));

    // Wrong executable flag on the fingerprint: served exec bit (0o755)
    // mismatches → refused → Unknown.
    let out2 = h
        .vfs
        .create(1, name("run2.sh"), 0o755, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out2.fh, 0, b"x", 0, pid()).unwrap();
    h.vfs.release(out2.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    seed_projection(&h, "run2.sh", fingerprint(b"x", 200, false));

    let r2 = lookup(&h, 1, "run2.sh");
    let fh2 = h.vfs.open(r2, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh2, 0, 100).unwrap(), b"x");
    h.vfs.write(fh2, 0, b"y", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();
    let upserts2 = h.upserts("run2.sh");
    assert_eq!(upserts2.len(), 2);
    assert_eq!(
        upserts2[1].2,
        Provenance::Unknown,
        "exec-bit mismatch refuses the bind"
    );
    assert_eq!(upserts2[1].4, None);
}

#[test]
fn hints_survive_close_probes_and_other_saves() {
    // Hints survive handle close, unrelated probe opens, and other
    // sessions' saves; they become stale rather than cleared.
    let h = Harness::new("hint-survives");
    std::fs::write(h.repo.file("a.txt"), b"original").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"original", 100, false));
    let a = lookup(&h, 1, "a.txt");

    // This session reads: episode records mask 100.
    let fh1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"original");
    h.vfs.release(fh1, pid()).unwrap();

    // An unrelated session (child process, own env) blind-saves: its
    // observation is Unknown, and this session's episode goes stale but
    // is retained.
    let mut child = spawn_session_child("s2");
    let child_pid = child.id();
    let fhc = h.vfs.open(a, O_RDWR, child_pid).unwrap().fh;
    h.vfs.write(fhc, 0, b"s2-bytes", 0, child_pid).unwrap();
    h.vfs.release(fhc, child_pid).unwrap();

    // A probe read over the changed bytes never refreshes the episode.
    let fhp = h.vfs.open(a, O_RDONLY, pid()).unwrap().fh;
    let _ = h.vfs.read(fhp, 0, 100).unwrap();
    h.vfs.release(fhp, pid()).unwrap();

    // This session's next save: Hint with the earliest retained mask.
    let fh2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh2, 0, b"own-v2", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();
    let _ = child.kill();
    let _ = child.wait();

    let upserts = h.upserts("a.txt");
    // import + s2 save + own save.
    assert_eq!(upserts.len(), 3, "{upserts:?}");
    assert_eq!(upserts[1].2, Provenance::Unknown, "blind s2 save");
    assert_eq!(upserts[2].2, Provenance::Hint, "stale episode still hints");
    assert_eq!(upserts[2].4, Some(mask_with(100)), "earliest retained mask");
}

#[test]
fn episode_terminates_on_successful_save() {
    // Only the saving session's episode ends on a successful save: the
    // next blind save by the same session is Unknown (no refresh from
    // unrelated events).
    let h = Harness::new("episode-end");
    std::fs::write(h.repo.file("a.txt"), b"original").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "a.txt", fingerprint(b"original", 100, false));
    let a = lookup(&h, 1, "a.txt");

    let fh1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"original");
    h.vfs.release(fh1, pid()).unwrap();

    // Save 1: Hint with mask 100; delivery ends the episode.
    let fh2 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh2, 0, b"v2", 0, pid()).unwrap();
    h.vfs.release(fh2, pid()).unwrap();

    // Save 2: the episode is gone — Unknown, no base.
    let fh3 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fh3, 0, b"v3", 0, pid()).unwrap();
    h.vfs.release(fh3, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 3, "{upserts:?}");
    assert_eq!(upserts[1].2, Provenance::Hint);
    assert_eq!(upserts[1].4, Some(mask_with(100)));
    assert_eq!(upserts[2].2, Provenance::Unknown);
    assert_eq!(upserts[2].4, None);
}

#[test]
fn temp_swap_uses_destination_episode_not_temp() {
    // The temp-swap content save attributes through the destination
    // path's episode (the session read dst earlier), never the temp
    // inode's absent episode.
    let h = Harness::new("temp-swap-episode");
    std::fs::write(h.repo.file("dst.txt"), b"old-dst").unwrap();
    h.vfs.run_import_pass().unwrap();
    seed_projection(&h, "dst.txt", fingerprint(b"old-dst", 100, false));
    let dst = lookup(&h, 1, "dst.txt");

    // Read dst: episode on dst.txt.
    let fh1 = h.vfs.open(dst, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"old-dst");
    h.vfs.release(fh1, pid()).unwrap();

    // Temp swap: temp written, renamed over dst before any settle pass.
    let tmp = h
        .vfs
        .create(1, name("tmp.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(tmp.fh, 0, b"swapped", 0, pid()).unwrap();
    h.vfs.release(tmp.fh, pid()).unwrap();
    h.vfs
        .rename(1, name("tmp.txt"), 1, name("dst.txt"), pid())
        .unwrap();

    let dst_upserts = h.upserts("dst.txt");
    assert_eq!(dst_upserts.len(), 2, "import + temp-swap save: {dst_upserts:?}");
    assert_eq!(dst_upserts[1].2, Provenance::Hint);
    assert_eq!(dst_upserts[1].4, Some(mask_with(100)));
    assert!(h.upserts("tmp.txt").is_empty(), "temp never gets an event");
}

#[test]
fn hardlink_names_observed_as_normal_paths() {
    // A tracked hard-link name is observed as a normal path — never
    // silently baselined — both through the mount and by reconciliation.
    // Alias Upserts never reuse the primary path's mask as a base.
    let h = Harness::new("hardlink");
    // Reconciliation runs only after the import baseline (production
    // order, enforced by the import_done guard); without it the reconcile
    // passes are no-ops and the bypass hard link is never observed.
    h.vfs.run_import_pass().unwrap();
    let out = h
        .vfs
        .create(1, name("a.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"AAA", 0, pid()).unwrap();
    h.vfs.release(out.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert_eq!(h.upserts("a.txt").len(), 1);

    // Through the mount: link() observes the new name immediately —
    // Unknown, no base (the primary path's mask must not leak onto it).
    let a = lookup(&h, 1, "a.txt");
    h.vfs.link(a, 1, name("hard.txt"), pid()).unwrap();
    let hard = h.upserts("hard.txt");
    assert_eq!(hard.len(), 1, "link observation: {hard:?}");
    assert_eq!(hard[0].0, b"AAA");
    assert_eq!(hard[0].2, Provenance::Unknown);
    assert_eq!(hard[0].4, None, "alias Upsert must not reuse the primary mask");

    // Reconciliation must not re-observe the registered name …
    h.vfs.run_reconcile_pass().unwrap();
    assert_eq!(h.upserts("hard.txt").len(), 1, "registered name re-observed");

    // … but a bypass-created hard link is observed by reconciliation.
    std::fs::hard_link(h.repo.file("a.txt"), h.repo.file("hard2.txt")).unwrap();
    h.vfs.run_reconcile_pass().unwrap();
    let hard2 = h.upserts("hard2.txt");
    assert_eq!(hard2.len(), 1, "bypass hard link observed: {hard2:?}");
    assert_eq!(hard2[0].0, b"AAA");
    assert_eq!(hard2[0].2, Provenance::Unknown);
    assert_eq!(hard2[0].4, None);
}

#[test]
fn alias_write_stales_primary_episode() {
    // A write through any known hard-link name stales the episode state
    // of the inode's paths: the save after an alias write Hints (the
    // episode went stale, retained), with the exact mask.
    let h = Harness::new("alias-episodes");
    let out = h
        .vfs
        .create(1, name("a.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(out.fh, 0, b"AAA", 0, pid()).unwrap();
    h.vfs.release(out.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    let a = lookup(&h, 1, "a.txt");
    seed_projection(&h, "a.txt", fingerprint(b"AAA", 100, false));

    // This session reads through the primary name: episode on a.txt.
    let fh1 = h.vfs.open(a, O_RDWR, pid()).unwrap().fh;
    assert_eq!(h.vfs.read(fh1, 0, 100).unwrap(), b"AAA");
    h.vfs.release(fh1, pid()).unwrap();

    // A write through the alias name (same inode) stales the primary
    // path's episode; the save is Hint, never Authoritative.
    h.vfs.link(a, 1, name("hard.txt"), pid()).unwrap();
    let hard_ino = lookup(&h, 1, "hard.txt");
    let fha = h.vfs.open(hard_ino, O_RDWR, pid()).unwrap().fh;
    h.vfs.write(fha, 0, b"BBB", 0, pid()).unwrap();
    h.vfs.release(fha, pid()).unwrap();

    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 2, "import + save: {upserts:?}");
    assert_eq!(upserts[1].2, Provenance::Hint);
    assert_eq!(upserts[1].4, Some(mask_with(100)));
}

#[test]
fn volatile_bytes_go_to_ring_not_sheets() {
    // Live ignore rules apply to every observation: a .gitignore written
    // through the mount classifies later files volatile — their bytes go
    // to the durable ring, never to Sheets.
    let h = Harness::new("volatile-ring");
    let gi = h
        .vfs
        .create(1, name(".gitignore"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(gi.fh, 0, b"secret.env\n", 0, pid()).unwrap();
    h.vfs.release(gi.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert_eq!(h.upserts(".gitignore").len(), 1, "rule file itself is tracked");

    let env = h
        .vfs
        .create(1, name("secret.env"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(env.fh, 0, b"S=1\n", 0, pid()).unwrap();
    h.vfs.release(env.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();

    assert!(h.upserts("secret.env").is_empty(), "volatile file got a Sheet");
    assert!(
        h.vfs.ring_contains(Path::new("secret.env")),
        "volatile bytes must be mirrored into the durable ring"
    );
}

#[test]
fn litter_grace_suppresses_then_promotes() {
    // Litter never receives a FileId unless it survives the grace window:
    // with the default grace a first observation is suppressed; with a
    // zero grace the same observation is tracked immediately.
    let h = Harness::new("litter-default");
    let f = h
        .vfs
        .create(1, name("foo~"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(f.fh, 0, b"temp", 0, pid()).unwrap();
    h.vfs.release(f.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert!(
        h.upserts("foo~").is_empty(),
        "litter inside the grace window must not be tracked"
    );

    let mut options = test_options();
    options.litter_grace_ms = 0;
    let h2 = Harness::with_options("litter-zero", options);
    let f2 = h2
        .vfs
        .create(1, name("bar~"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h2.vfs.write(f2.fh, 0, b"temp", 0, pid()).unwrap();
    h2.vfs.release(f2.fh, pid()).unwrap();
    h2.vfs.run_settle_pass().unwrap();
    assert_eq!(
        h2.upserts("bar~").len(),
        1,
        "litter surviving a zero grace is tracked"
    );
}

#[test]
fn ignored_heavy_tree_and_oversized_volatile_skip_capture_and_reconcile() {
    let mut options = test_options();
    options.max_volatile_file_bytes = 64;
    let h = Harness::with_options("ignored-heavy-tree", options);

    // Ignore /target and *.biglog; keep secret.env as a small ring-eligible volatile file.
    let gi = h
        .vfs
        .create(1, name(".gitignore"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs
        .write(gi.fh, 0, b"/target\n*.biglog\nsecret.env\n", 0, pid())
        .unwrap();
    h.vfs.release(gi.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert_eq!(h.upserts(".gitignore").len(), 1);

    // Create target/llvm-cov-target/sample.profraw (git-ignored + volatile.exclude).
    let (target_dir, _) = h.vfs.mkdir(1, name("target"), 0o755, 0, pid()).unwrap();
    let (cov_dir, _) = h
        .vfs
        .mkdir(target_dir, name("llvm-cov-target"), 0o755, 0, pid())
        .unwrap();
    let prof = h
        .vfs
        .create(cov_dir, name("sample.profraw"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(prof.fh, 0, &[0xAB; 4096], 0, pid()).unwrap();
    h.vfs.release(prof.fh, pid()).unwrap();

    // Oversized ignored file outside volatile.exclude (> max_volatile_file_bytes = 64).
    let big = h
        .vfs
        .create(1, name("dump.biglog"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(big.fh, 0, &[0xCD; 512], 0, pid()).unwrap();
    h.vfs.release(big.fh, pid()).unwrap();

    // Neither ignored heavy-tree files nor oversized volatile files may enter
    // the settle pending queue (which would otherwise double-read and double-hash
    // them on the background reconcile thread).
    assert!(
        h.vfs.state.lock().unwrap().pending.is_empty(),
        "excluded/oversized ignored files must not be scheduled into settle pending"
    );

    // Atomic temp-swap rename inside target/ must also skip capture cleanly.
    let tmp = h
        .vfs
        .create(cov_dir, name("sample.profraw.tmp"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(tmp.fh, 0, &[0xEF; 4096], 0, pid()).unwrap();
    h.vfs.release(tmp.fh, pid()).unwrap();
    h.vfs
        .rename(
            cov_dir,
            name("sample.profraw.tmp"),
            cov_dir,
            name("sample.profraw"),
            pid(),
        )
        .unwrap();

    // Bypass file created directly under target/ must be skipped by reconcile walk.
    std::fs::write(
        h.repo.path.join("target/llvm-cov-target/bypass.profraw"),
        vec![0x11; 2048],
    )
    .unwrap();
    h.vfs.run_import_pass().unwrap();
    h.vfs.run_reconcile_pass().unwrap();
    h.vfs.run_settle_pass().unwrap();

    assert!(h.upserts("target/llvm-cov-target/sample.profraw").is_empty());
    assert!(h.upserts("target/llvm-cov-target/bypass.profraw").is_empty());
    assert!(h.upserts("dump.biglog").is_empty());
    assert!(!h.vfs.ring_contains(Path::new("target/llvm-cov-target/sample.profraw")));
    assert!(!h.vfs.ring_contains(Path::new("target/llvm-cov-target/bypass.profraw")));
    assert!(!h.vfs.ring_contains(Path::new("dump.biglog")));

    // Small non-excluded volatile file still mirrors to the recovery ring.
    let env = h
        .vfs
        .create(1, name("secret.env"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(env.fh, 0, b"K=V\n", 0, pid()).unwrap();
    h.vfs.release(env.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert!(h.upserts("secret.env").is_empty());
    assert!(h.vfs.ring_contains(Path::new("secret.env")));

    // Moving a file OUT of target/ into a tracked path still captures its bytes.
    let exp = h
        .vfs
        .create(cov_dir, name("exported.txt"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(exp.fh, 0, b"promoted\n", 0, pid()).unwrap();
    h.vfs.release(exp.fh, pid()).unwrap();
    h.vfs
        .rename(cov_dir, name("exported.txt"), 1, name("exported.txt"), pid())
        .unwrap();
    h.vfs.run_settle_pass().unwrap();
    assert_eq!(h.upserts("exported.txt").len(), 1);
    assert_eq!(h.upserts("exported.txt")[0].0, b"promoted\n");
}

#[test]
fn ignored_inodes_reap_on_forget_and_tracked_remain_resident() {
    let h = Harness::new("reap-ignored");
    std::fs::write(h.repo.path.join(".gitignore"), "target/\n").unwrap();
    h.vfs.run_reconcile_pass().unwrap();

    // Create a tracked file and an ignored build artifact under target/.
    let tracked = h
        .vfs
        .create(1, name("live.rs"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(tracked.fh, 0, b"fn main() {}\n", 0, pid()).unwrap();
    h.vfs.release(tracked.fh, pid()).unwrap();
    h.vfs.run_settle_pass().unwrap();

    let (target_dir, _) = h.vfs.mkdir(1, name("target"), 0o755, 0, pid()).unwrap();
    let artifact = h
        .vfs
        .create(target_dir, name("dep.rmeta"), 0o644, 0, O_RDWR | O_CREAT, pid())
        .unwrap();
    h.vfs.write(artifact.fh, 0, b"rmeta", 0, pid()).unwrap();
    h.vfs.release(artifact.fh, pid()).unwrap();

    // Before FORGET: both inodes are live in FuseState::inodes.
    assert!(h.vfs.getattr(artifact.nodeid, None).is_ok());
    assert!(h.vfs.getattr(tracked.nodeid, None).is_ok());

    // After FORGET(nlookup=1): ignored artifact is reaped immediately,
    // while tracked live.rs remains resident (no projection churn).
    h.vfs.forget(artifact.nodeid, 1);
    h.vfs.forget(tracked.nodeid, 1);
    assert!(
        h.vfs.getattr(artifact.nodeid, None).is_err(),
        "forgotten ignored artifact should be reaped from FuseState::inodes"
    );
    assert!(
        h.vfs.getattr(tracked.nodeid, None).is_ok(),
        "live tracked inode must remain resident after forget"
    );

    // Re-lookup of the ignored artifact still works seamlessly on demand.
    let (re_ino, _) = h.vfs.lookup(target_dir, name("dep.rmeta")).unwrap();
    assert!(h.vfs.getattr(re_ino, None).is_ok());
}

#[test]
fn streaming_readdir_and_readdirplus_paginate_and_rewind_cleanly() {
    use std::collections::BTreeSet;

    let h = Harness::new("stream-readdir");
    std::fs::create_dir(h.repo.file("many")).unwrap();
    let expected: BTreeSet<String> = (0..260).map(|i| format!("f_{i:04}.rs")).collect();
    for fname in &expected {
        std::fs::write(h.repo.file(&format!("many/{fname}")), format!("// {fname}\n")).unwrap();
    }
    let many_ino = lookup(&h, 1, "many");

    // 1. Streaming `readdirplus` paginates from 1 KiB initial chunk through 32 KiB chunks to EOF.
    let dir_fh = h.vfs.opendir(many_ino).unwrap().fh;
    let mut seen_plus = BTreeSet::new();
    let mut off = 0i64;
    let mut batches = 0usize;
    loop {
        let page = h.vfs.readdirplus(dir_fh, off).unwrap();
        if page.is_empty() {
            break;
        }
        batches += 1;
        for (de, attr) in page {
            off = de.offset;
            assert_eq!(attr.ino, de.ino);
            assert!(attr.size > 0);
            assert!(seen_plus.insert(de.name.to_string_lossy().into_owned()));
        }
    }
    assert!(batches >= 2, "expected multi-chunk streaming, got {batches} batch(es)");
    assert_eq!(seen_plus, expected);

    // Rewind to offset 0 on the same open dir handle yields the full set again.
    let mut seen_rewind = BTreeSet::new();
    let mut off = 0i64;
    loop {
        let page = h.vfs.readdirplus(dir_fh, off).unwrap();
        if page.is_empty() {
            break;
        }
        for (de, _) in page {
            off = de.offset;
            seen_rewind.insert(de.name.to_string_lossy().into_owned());
        }
    }
    assert_eq!(seen_rewind, expected);
    h.vfs.releasedir(many_ino, dir_fh).unwrap();

    // 2. Streaming plain `readdir` yields `.`, `..`, and all 260 files without duplicates.
    let dir_fh2 = h.vfs.opendir(many_ino).unwrap().fh;
    let mut seen_plain = BTreeSet::new();
    let mut saw_dot = false;
    let mut saw_dotdot = false;
    let mut off = 0i64;
    loop {
        let page = h.vfs.readdir(dir_fh2, off).unwrap();
        if page.is_empty() {
            break;
        }
        for de in page {
            off = de.offset;
            let s = de.name.to_string_lossy().into_owned();
            if s == "." {
                saw_dot = true;
            } else if s == ".." {
                saw_dotdot = true;
            } else {
                assert!(seen_plain.insert(s));
            }
        }
    }
    h.vfs.releasedir(many_ino, dir_fh2).unwrap();
    assert!(saw_dot && saw_dotdot);
    assert_eq!(seen_plain, expected);
}

#[test]
fn fast_ro_cold_verify_records_hint_and_evicts_on_bypass_change() {
    // Tests the lock-free `FastInodeTable` `ColdUnverified -> VerifyOnRead -> Verified`
    // path directly: cold `O_RDONLY` read on a tracked file records a §4.6 Hint
    // episode without touching `Mutex<FuseState>`, promotes to `Verified`,
    // survives warm `O_RDONLY` reuse, and refuses to bless after a bypass edit.
    let h = Harness::new("fast-ro-verify");
    std::fs::write(h.repo.file("a.txt"), b"v1-bytes").unwrap();
    // Seed committed projection BEFORE lookup (no `run_import_pass` yet), so
    // `lookup` registers `ColdUnverified` in `FastInodeTable`.
    seed_projection(&h, "a.txt", fingerprint(b"v1-bytes", 101, false));
    let a = lookup(&h, 1, "a.txt");

    // Cold O_RDONLY open + read verifies bytes, records episode (mask 101),
    // and promotes to `Verified` with `page_cached = true`.
    let o1 = h.vfs.open(a, O_RDONLY, pid()).unwrap();
    assert_eq!(h.vfs.read(o1.fh, 0, 128).unwrap(), b"v1-bytes");
    h.vfs.release(o1.fh, pid()).unwrap();

    // Subsequent blind write by the same session carries Hint(mask 101).
    let w1 = h.vfs.open(a, O_RDWR, pid()).unwrap();
    h.vfs.write(w1.fh, 0, b"v2-bytes", 0, pid()).unwrap();
    h.vfs.release(w1.fh, pid()).unwrap();
    let upserts = h.upserts("a.txt");
    assert_eq!(upserts.len(), 1);
    assert_eq!(upserts[0].2, Provenance::Hint);
    assert_eq!(upserts[0].4, Some(mask_with(101)));

    // Commit v2 projection, then bypass-modify disk to divergent bytes before
    // opening O_RDONLY: the fast path must refuse to bind/bless mask 202.
    h.vfs
        .note_projection_committed(
            Path::new("a.txt"),
            Some(fingerprint(b"v2-bytes", 202, false)),
            Some(&format!("pid:{}:0", pid())),
        )
        .unwrap();
    std::fs::write(h.repo.file("a.txt"), b"bypass-diverged").unwrap();

    let o2 = h.vfs.open(a, O_RDONLY, pid()).unwrap();
    assert_eq!(h.vfs.read(o2.fh, 0, 128).unwrap(), b"bypass-diverged");
    h.vfs.release(o2.fh, pid()).unwrap();

    let w2 = h.vfs.open(a, O_RDWR, pid()).unwrap();
    h.vfs.write(w2.fh, 0, b"v3-bytes", 0, pid()).unwrap();
    h.vfs.release(w2.fh, pid()).unwrap();
    let upserts2 = h.upserts("a.txt");
    assert_eq!(upserts2.len(), 2);
    assert_eq!(upserts2[1].2, Provenance::Unknown);
    assert_eq!(upserts2[1].4, None);
}
