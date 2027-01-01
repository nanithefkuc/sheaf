//! Recovery ring tests (design §4.3): bounded, persistent, atomic, durable.
//! Deterministic; all fixtures live in temp dirs. Corruption and crash
//! artifacts are represented with the versioned `<stem>.entry` envelope
//! format (see the `ring` module docs).

use std::{fs, path::Path, path::PathBuf, thread, time::Duration};

use sheaf_capture::{CaptureOptions, ring::RecoveryRing};
use sheaf_core::blob::{hash_bytes, hash_hex};

const HEADER_LEN: usize = 68;

fn ring_opts(ring_bytes: u64, max_file: u64) -> CaptureOptions {
    CaptureOptions {
        ring_bytes,
        max_volatile_file_bytes: max_file,
        ..Default::default()
    }
}

fn ring_in(dir: &Path, options: CaptureOptions) -> RecoveryRing {
    RecoveryRing::new(dir.join("ring"), &options).unwrap()
}

fn sleep_few_ms() {
    // Distinct LRU timestamps for eviction-order assertions.
    thread::sleep(Duration::from_millis(3));
}

/// Build a versioned envelope exactly as the ring writes it (magic,
/// path_len, size, last_access, digest, reserved, path bytes, payload). Used
/// to simulate crash artifacts and corruption deterministically.
fn envelope(rel: &Path, payload: &[u8], last_access: u64) -> Vec<u8> {
    let path_bytes = rel.as_os_str().as_encoded_bytes();
    let mut v = Vec::new();
    v.extend_from_slice(b"SFRING01");
    v.extend_from_slice(&(path_bytes.len() as u32).to_le_bytes());
    v.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    v.extend_from_slice(&last_access.to_le_bytes());
    v.extend_from_slice(&hash_bytes(payload));
    v.extend_from_slice(&[0u8; 8]); // reserved
    v.extend_from_slice(path_bytes);
    v.extend_from_slice(payload);
    v
}

fn stem_for(rel: &Path) -> String {
    hash_hex(&hash_bytes(rel.as_os_str().as_encoded_bytes()))
}

fn entry_path(ring_dir: &Path, rel: &Path) -> PathBuf {
    ring_dir.join(format!("{}.entry", stem_for(rel)))
}

#[test]
fn insert_get_roundtrip_and_listing() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    ring.insert(Path::new(".env"), b"SECRET=1").unwrap();
    ring.insert(Path::new("app.log"), b"LOGDATA").unwrap();

    assert!(ring.contains(Path::new(".env")));
    assert!(ring.contains(Path::new("app.log")));
    assert!(!ring.contains(Path::new("missing")));
    assert_eq!(ring.get(Path::new(".env")).unwrap().unwrap(), b"SECRET=1");
    assert_eq!(ring.get(Path::new("app.log")).unwrap().unwrap(), b"LOGDATA");
    assert_eq!(ring.get(Path::new("missing")).unwrap(), None);
    assert_eq!(ring.used_bytes(), 15);
    assert_eq!(ring.ring_bytes(), 1024);

    // Sorted listing for `sheaf status`-style output.
    let listed: Vec<_> = ring.entries().map(|(p, m)| (p.to_path_buf(), m.size)).collect();
    assert_eq!(
        listed,
        vec![
            (Path::new(".env").to_path_buf(), 8),
            (Path::new("app.log").to_path_buf(), 7),
        ]
    );
}

#[test]
fn oversized_files_are_refused() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(1024, 16));
    let err = ring.insert(Path::new("big.log"), &vec![b'x'; 64]).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(!ring.contains(Path::new("big.log")));
    // Just under the limit is fine.
    ring.insert(Path::new("ok.log"), &vec![b'x'; 16]).unwrap();
    assert!(ring.contains(Path::new("ok.log")));
}

#[test]
fn heavy_trees_are_refused() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    for rel in ["target/debug/x", "node_modules/y", "deep/build/z"] {
        let err = ring.insert(Path::new(rel), b"data").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{rel}");
    }
    assert_eq!(ring.used_bytes(), 0);
}

#[test]
fn empty_path_is_refused() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    assert!(ring.insert(Path::new(""), b"x").is_err());
}

#[test]
fn lru_eviction_respects_budget() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(100, 64));
    ring.insert(Path::new("a"), &[b'a'; 40]).unwrap();
    sleep_few_ms();
    ring.insert(Path::new("b"), &[b'b'; 40]).unwrap();
    sleep_few_ms();
    // 120 > 100: the least-recently-used entry (a) is evicted.
    ring.insert(Path::new("c"), &[b'c'; 40]).unwrap();
    assert!(!ring.contains(Path::new("a")), "oldest entry evicted");
    assert!(ring.contains(Path::new("b")));
    assert!(ring.contains(Path::new("c")));
    assert_eq!(ring.used_bytes(), 80);
    assert!(ring.used_bytes() <= ring.ring_bytes());

    // Touching b keeps it; c becomes the eviction victim next.
    sleep_few_ms();
    assert!(ring.get(Path::new("b")).unwrap().is_some());
    sleep_few_ms();
    ring.insert(Path::new("d"), &[b'd'; 40]).unwrap();
    assert!(!ring.contains(Path::new("c")), "LRU victim after touch");
    assert!(ring.contains(Path::new("b")));
}

#[test]
fn persistence_survives_reopen() {
    let dir = tempfile::TempDir::new().unwrap();
    {
        let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
        ring.insert(Path::new(".env"), b"SECRET=1").unwrap();
        ring.insert(Path::new("app.log"), b"LOGDATA").unwrap();
    }
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    assert!(ring.contains(Path::new(".env")));
    assert_eq!(
        ring.get(Path::new("app.log")).unwrap().unwrap(),
        b"LOGDATA"
    );
    assert_eq!(ring.used_bytes(), 15);
}

#[test]
fn update_existing_path_keeps_budget_consistent() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    ring.insert(Path::new(".env"), b"OLD=1").unwrap();
    assert_eq!(ring.used_bytes(), 5);
    ring.insert(Path::new(".env"), b"NEW=22").unwrap();
    assert_eq!(ring.get(Path::new(".env")).unwrap().unwrap(), b"NEW=22");
    assert_eq!(ring.used_bytes(), 6, "old image bytes released");
}

#[test]
fn restore_writes_destination_atomically() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    ring.insert(Path::new(".env"), b"SECRET=1").unwrap();
    let dest = dir.path().join("restored.env");
    assert!(ring.restore(Path::new(".env"), &dest).unwrap());
    assert_eq!(fs::read(&dest).unwrap(), b"SECRET=1");
    // Unknown path: no write, explicit false.
    let dest2 = dir.path().join("nope");
    assert!(!ring.restore(Path::new("missing"), &dest2).unwrap());
    assert!(!dest2.exists());
}

#[test]
fn purge_erases_everything() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    ring.insert(Path::new(".env"), b"SECRET=1").unwrap();
    ring.insert(Path::new("app.log"), b"LOGDATA").unwrap();
    ring.purge().unwrap();
    assert_eq!(ring.used_bytes(), 0);
    assert!(!ring.contains(Path::new("app.log")));
    assert!(!ring.contains(Path::new(".env")));
    // The ring directory holds no entry files after purge.
    let left: Vec<_> = fs::read_dir(dir.path().join("ring"))
        .unwrap()
        .filter_map(|e| e.ok())
        .collect();
    assert!(left.is_empty());
}

#[test]
fn stale_unpublished_temp_cleaned_on_open() {
    let dir = tempfile::TempDir::new().unwrap();
    let ring_dir = dir.path().join("ring");
    {
        let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
        ring.insert(Path::new(".env"), b"v1").unwrap();
    }
    // An incomplete unpublished temp from an interrupted run: the ring's own
    // naming scheme recognizes it; safe cleanup on open.
    let temp = ring_dir.join(format!("{}.entry.tmp", stem_for(Path::new(".env"))));
    fs::write(&temp, b"incomplete").unwrap();

    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    assert!(!temp.exists(), "stale own temp removed on open");
    assert_eq!(ring.get(Path::new(".env")).unwrap().unwrap(), b"v1");
}

#[test]
fn interrupted_replacement_keeps_acknowledged_entry() {
    // The crash hole the single-envelope format closes: a replacement
    // interrupted after the temp was written but before the rename must
    // leave the acknowledged entry intact — never a pair gap, never a mix.
    let dir = tempfile::TempDir::new().unwrap();
    let ring_dir = dir.path().join("ring");
    {
        let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
        ring.insert(Path::new(".env"), b"v1").unwrap();
    }
    // Simulate the interruption: a complete v2 envelope exists only as the
    // unpublished temp (the rename never happened).
    let temp = ring_dir.join(format!("{}.entry.tmp", stem_for(Path::new(".env"))));
    fs::write(&temp, envelope(Path::new(".env"), b"v2-longer", 999)).unwrap();

    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    assert_eq!(
        ring.get(Path::new(".env")).unwrap().unwrap(),
        b"v1",
        "acknowledged image survives an interrupted replacement"
    );
    assert!(!temp.exists(), "stale temp cleaned on open");
}

#[test]
fn unindexable_corrupt_entry_discarded_on_open() {
    let dir = tempfile::TempDir::new().unwrap();
    let ring_dir = dir.path().join("ring");
    fs::create_dir_all(&ring_dir).unwrap();
    // Too short to hold a header: unindexable (the stored path is
    // unknowable), so the ring's own file is removed with a warning.
    let short_stem = stem_for(Path::new("short.log"));
    let short = ring_dir.join(format!("{short_stem}.entry"));
    fs::write(&short, b"not an envelope at all").unwrap();
    // Unknown magic: likewise unindexable.
    let magic_stem = stem_for(Path::new("magic.log"));
    let magic = ring_dir.join(format!("{magic_stem}.entry"));
    let mut wrong_magic = vec![0u8; HEADER_LEN];
    wrong_magic[0..8].copy_from_slice(b"SFRINGX9");
    fs::write(&magic, &wrong_magic).unwrap();

    let ring = ring_in(dir.path(), ring_opts(1024, 64));
    assert!(!short.exists(), "ring's own corrupt file removed");
    assert!(!magic.exists(), "unknown-magic entry removed");
    assert_eq!(ring.used_bytes(), 0);
    // The ring is usable afterwards.
    drop(ring);
    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    ring.insert(Path::new("good.log"), b"OK").unwrap();
    assert_eq!(ring.get(Path::new("good.log")).unwrap().unwrap(), b"OK");
}

#[test]
fn truncated_entry_reports_explicit_error() {
    // A sound header whose payload is short (external truncation/tampering):
    // the path is known, so the entry stays indexed and get/peek report the
    // corruption explicitly — never absence, never partial bytes.
    let dir = tempfile::TempDir::new().unwrap();
    let ring_dir = dir.path().join("ring");
    {
        let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
        ring.insert(Path::new(".env"), b"SECRET=1").unwrap();
    }
    let entry = entry_path(&ring_dir, Path::new(".env"));
    let full = fs::read(&entry).unwrap();
    fs::write(&entry, &full[..HEADER_LEN + 4]).unwrap(); // header + path; payload truncated

    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    assert!(ring.contains(Path::new(".env")), "path stays indexed");
    let err = ring.get(Path::new(".env")).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    let err = RecoveryRing::peek(&ring_dir, Path::new(".env")).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn digest_corruption_reports_explicit_error() {
    let dir = tempfile::TempDir::new().unwrap();
    let ring_dir = dir.path().join("ring");
    {
        let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
        ring.insert(Path::new(".env"), b"SECRET").unwrap();
    }
    let entry = entry_path(&ring_dir, Path::new(".env"));
    // Flip one payload byte; the header digest no longer matches.
    let mut raw = fs::read(&entry).unwrap();
    let payload_start = HEADER_LEN + 4; // path ".env" is 4 bytes
    raw[payload_start] ^= 0xFF;
    fs::write(&entry, raw).unwrap();

    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    let err = ring.get(Path::new(".env")).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    let err = RecoveryRing::peek(&ring_dir, Path::new(".env")).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn peek_is_readonly_and_tolerates_missing() {
    let dir = tempfile::TempDir::new().unwrap();
    let ring_dir = dir.path().join("ring");
    let last_access_before;
    {
        let mut ring = RecoveryRing::new(&ring_dir, &ring_opts(1024, 64)).unwrap();
        ring.insert(Path::new(".env"), b"SECRET=1").unwrap();
        last_access_before = ring.entries().next().unwrap().1.last_access;
    }

    // Strictly read-only: bytes return, and the on-disk last_access is
    // untouched (verified by reopening — peek has no index to touch).
    assert_eq!(
        RecoveryRing::peek(&ring_dir, Path::new(".env")).unwrap().unwrap(),
        b"SECRET=1"
    );
    let ring2 = RecoveryRing::new(&ring_dir, &ring_opts(1024, 64)).unwrap();
    assert_eq!(
        ring2.entries().next().unwrap().1.last_access,
        last_access_before,
        "peek never touches the LRU"
    );

    // Missing entry: None. Missing ring directory: None, and none created.
    assert_eq!(
        RecoveryRing::peek(&ring_dir, Path::new("missing")).unwrap(),
        None
    );
    let fresh = dir.path().join("fresh-ring");
    assert_eq!(
        RecoveryRing::peek(&fresh, Path::new(".env")).unwrap(),
        None
    );
    assert!(!fresh.exists(), "peek never creates the ring directory");
}

#[test]
fn foreign_files_are_never_touched() {
    let dir = tempfile::TempDir::new().unwrap();
    let ring_dir = dir.path().join("ring");
    fs::create_dir_all(&ring_dir).unwrap();
    fs::write(ring_dir.join("notes.txt"), b"keep me").unwrap();
    // Legacy pre-ship two-file artifacts and a stray temp: not the ring's
    // scheme — never read, modified, or deleted (no compatibility shim).
    let legacy_stem = "a".repeat(64);
    fs::write(
        ring_dir.join(format!("{legacy_stem}.data")),
        b"legacy",
    )
    .unwrap();
    fs::write(
        ring_dir.join(format!("{legacy_stem}.meta")),
        b"legacy",
    )
    .unwrap();
    fs::write(ring_dir.join("stray.tmp"), b"x").unwrap();

    let mut ring = ring_in(dir.path(), ring_opts(1024, 64));
    ring.insert(Path::new("good.log"), b"OK").unwrap();
    assert_eq!(fs::read(ring_dir.join("notes.txt")).unwrap(), b"keep me");
    assert!(ring_dir.join(format!("{legacy_stem}.data")).exists());
    assert!(ring_dir.join(format!("{legacy_stem}.meta")).exists());
    assert!(ring_dir.join("stray.tmp").exists());

    // purge erases ring-scheme files but leaves foreign files alone.
    ring.purge().unwrap();
    assert_eq!(fs::read(ring_dir.join("notes.txt")).unwrap(), b"keep me");
    assert!(ring_dir.join(format!("{legacy_stem}.data")).exists());
    assert!(!entry_path(&ring_dir, Path::new("good.log")).exists());
}

#[test]
fn coalesced_images_survive_failed_flush_and_do_not_resurrect_evictions() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut opts = ring_opts(2, 2);
    opts.volatile_coalesce_ms = 60_000;
    let mut ring = ring_in(dir.path(), opts);
    let a = Path::new("a");
    let b = Path::new("b");
    for path in [a, b] {
        ring.insert(path, b"0").unwrap();
        ring.insert(path, b"1").unwrap();
    }
    let ring_dir = dir.path().join("ring");
    let moved = dir.path().join("moved");
    fs::rename(&ring_dir, &moved).unwrap();
    fs::write(&ring_dir, b"not a directory").unwrap();
    assert!(ring.flush_all().is_err());
    fs::remove_file(&ring_dir).unwrap();
    fs::rename(moved, &ring_dir).unwrap();
    assert_eq!(ring.flush_all().unwrap(), 2);
    assert_eq!(ring.get(a).unwrap().unwrap(), b"1");
    assert_eq!(ring.get(b).unwrap().unwrap(), b"1");

    ring.insert(a, b"2").unwrap();
    sleep_few_ms();
    ring.insert(Path::new("c"), b"33").unwrap();
    assert!(!ring.contains(a));
    assert_eq!(ring.flush_all().unwrap(), 0);
    assert_eq!(ring.get(Path::new("c")).unwrap().unwrap(), b"33");
}

#[test]
fn identical_inserts_dedup_get_avoids_disk_rewrite_and_coalesce_batches_updates() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut opts = ring_opts(4096, 1024);
    opts.volatile_coalesce_ms = 80;
    let mut ring = ring_in(dir.path(), opts);

    // First insert writes immediately.
    ring.insert(Path::new(".env"), b"A=1").unwrap();
    let s1 = ring.io_stats();
    assert_eq!(s1.inserts_written, 1);
    assert_eq!(s1.inserts_dedup, 0);

    // Identical re-insert skips disk write completely.
    ring.insert(Path::new(".env"), b"A=1").unwrap();
    let s2 = ring.io_stats();
    assert_eq!(s2.inserts_written, 1);
    assert_eq!(s2.inserts_dedup, 1);

    // get() does NOT rewrite or sync the envelope on disk.
    assert_eq!(ring.get(Path::new(".env")).unwrap().unwrap(), b"A=1");
    assert_eq!(ring.io_stats().inserts_written, 1);

    // Rapid updates within coalesce_ms stay buffered in RAM.
    ring.insert(Path::new(".env"), b"A=2").unwrap();
    ring.insert(Path::new(".env"), b"A=3").unwrap();
    ring.insert(Path::new(".env"), b"A=4").unwrap();
    assert_eq!(
        ring.io_stats().inserts_written,
        1,
        "rapid updates inside coalesce window should buffer in RAM"
    );

    // After the window elapses, flush_coalesced writes only the latest image once.
    thread::sleep(Duration::from_millis(95));
    let flushed = ring.flush_coalesced().unwrap();
    assert_eq!(flushed, 1);
    assert_eq!(ring.io_stats().inserts_written, 2);
    assert_eq!(ring.get(Path::new(".env")).unwrap().unwrap(), b"A=4");

    // Reopening a persisted ring suppresses identical startup re-inserts too.
    drop(ring);
    let mut ring2 = ring_in(dir.path(), ring_opts(4096, 1024));
    ring2.insert(Path::new(".env"), b"A=4").unwrap();
    assert_eq!(ring2.io_stats().inserts_written, 0);
    assert_eq!(ring2.io_stats().inserts_dedup, 1);
}
