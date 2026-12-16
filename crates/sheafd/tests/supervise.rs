#![cfg(target_os = "linux")]

//! Supervise-helper tests: PID-start identity, death detection (pidfd and
//! the /proc fallback), the fuse marker that gates watchdog restarts, and
//! the settled ownership algorithm's refusal paths (marker identity verified
//! BEFORE any detach; a recycled PID or foreign marker never acts).
//!
//! The full watchdog path (lazy unmount + watcher restart) needs a live
//! FUSE mount and is covered by `tests/supervision_fuse.rs`, not here.

use std::os::fd::OwnedFd;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use tempfile::TempDir;

#[test]
fn proc_start_time_reads_the_current_process() {
    let pid = std::process::id();
    let start = sheafd::watchdog::proc_start_time(pid).expect("self is readable");
    assert!(start.is_some(), "a live process has a start time");
}

#[test]
fn proc_start_time_gone_process_is_none() {
    // A PID that never existed reads as gone.
    assert_eq!(
        sheafd::watchdog::proc_start_time(u32::MAX - 1).unwrap(),
        None
    );
}

#[test]
fn wait_for_exit_detects_immediate_child_death() {
    let mut child = Command::new("/bin/sh")
        .args(["-c", "exit 0"])
        .spawn()
        .expect("spawn child");
    let pid = child.id();
    // The child exits at once; the wait must return, not hang.
    sheafd::watchdog::wait_for_exit(pid).expect("death detection");
    child.wait().unwrap();
}

#[test]
fn wait_for_exit_proc_fallback_detects_death() {
    let mut child = Command::new("/bin/sh")
        .args(["-c", "exit 0"])
        .spawn()
        .expect("spawn child");
    let pid = child.id();
    sheafd::watchdog::wait_for_exit_proc(pid).expect("fallback death detection");
    child.wait().unwrap();
}

#[test]
fn marker_presence_gates_the_restart() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join(".sheaf").join("run")).unwrap();
    let marker = sheafd::watchdog::fuse_marker_path(root);
    assert!(!marker.exists(), "no marker before a mount");
    let pid = std::process::id();
    let start = sheafd::watchdog::proc_start_time(pid)
        .unwrap()
        .expect("self start time");
    sheafd::watchdog::write_fuse_marker(
        root,
        &sheafd::watchdog::FuseMarker::pending(root, pid, start, 42),
    )
    .expect("marker write");
    assert!(marker.exists(), "marker present while mounted");
    let read = sheafd::watchdog::read_fuse_marker(root)
        .expect("marker readable")
        .expect("marker present");
    assert!(read.is_ours(root, pid, start));
    // A recycled PID (same pid, different start) never matches.
    assert!(!read.is_ours(root, pid, start + 1));
    assert_eq!(read.backing_ino, 42);
    assert_eq!(read.mount_id, None);
    sheafd::watchdog::remove_fuse_marker(root);
    assert!(!marker.exists(), "marker gone after unmount");
}

#[test]
fn wait_for_exit_respects_a_live_process() {
    // A process that stays alive for a moment must not read as dead: the
    // detection call is only made after it exits.
    let mut child = Command::new("/bin/sh")
        .args(["-c", "sleep 0.2"])
        .spawn()
        .expect("spawn child");
    let pid = child.id();
    std::thread::sleep(Duration::from_millis(50));
    // Still alive: the start time is readable.
    assert!(sheafd::watchdog::proc_start_time(pid).unwrap().is_some());
    sheafd::watchdog::wait_for_exit(pid).expect("death detection");
    child.wait().unwrap();
}

// ---------------------------------------------------------------------------
// Settled ownership algorithm: the marker identity is verified BEFORE any
// detach, via the inherited backing fd (pid + start + root + backing inode)
// and the recorded mount id. Every mismatch refuses explicitly and leaves
// the marker and any mount untouched. These drive the real `watchdog` entry
// point against a real dying child process (no fake PID/sleep substitutes).
// ---------------------------------------------------------------------------

/// A real child process, exited and reaped, with its `/proc` start identity
/// captured while it was alive. The watchdog's identity gate sees the PID
/// already gone (the production "parent died" path); the live crash-wait
/// path itself is proven by `supervision_fuse.rs` against a real killed
/// daemon — no fake PID/sleep substitutes anywhere.
fn dying_child() -> (u32, u64) {
    let mut child = Command::new("/bin/sh")
        .args(["-c", "exit 0"])
        .spawn()
        .expect("spawn child");
    let pid = child.id();
    let start = sheafd::watchdog::proc_start_time(pid)
        .expect("proc readable")
        .expect("the live child has a start time");
    child.wait().expect("child reaped");
    (pid, start)
}

fn temp_root(name: &str) -> TempDir {
    let dir = TempDir::new().expect("temp dir");
    std::fs::create_dir_all(dir.path().join(".sheaf").join("run")).unwrap();
    let _ = name;
    dir
}

/// The backing root dirfd of `root` (the identity the watchdog verifies).
fn open_dirfd(root: &Path) -> OwnedFd {
    OwnedFd::from(std::fs::File::open(root).expect("root opens"))
}

#[test]
fn watchdog_refuses_a_recycled_pid_marker() {
    // The marker names the supervised PID but a DIFFERENT start time: the
    // PID was recycled — the watchdog must refuse (marker stays, no action).
    let dir = temp_root("recycled");
    let root = dir.path().to_path_buf();
    let (pid, start) = dying_child();
    sheafd::watchdog::write_fuse_marker(
        &root,
        &sheafd::watchdog::FuseMarker::pending(&root, pid, start + 1, 42),
    )
    .expect("marker write");
    sheafd::watchdog::watchdog(&root, pid, start, None).expect("refusal is a clean outcome");
    assert!(
        sheafd::watchdog::read_fuse_marker(&root).unwrap().is_some(),
        "a recycled-PID marker is never removed"
    );
}

#[test]
fn watchdog_refuses_a_foreign_marker() {
    // The marker names another daemon's PID: refusal, marker stays.
    let dir = temp_root("foreign");
    let root = dir.path().to_path_buf();
    let (pid, start) = dying_child();
    sheafd::watchdog::write_fuse_marker(
        &root,
        &sheafd::watchdog::FuseMarker::pending(&root, pid + 1, start, 42),
    )
    .expect("marker write");
    sheafd::watchdog::watchdog(&root, pid, start, None).expect("refusal is a clean outcome");
    assert!(
        sheafd::watchdog::read_fuse_marker(&root).unwrap().is_some(),
        "a foreign marker is never removed"
    );
}

#[test]
fn watchdog_refuses_a_backing_identity_mismatch() {
    // The marker's backing inode does not match the inherited dirfd: the
    // mount does not sit over this backing directory — refusal via the fd
    // (no dead-root access needed for the decision).
    let dir = temp_root("backing");
    let root = dir.path().to_path_buf();
    let (pid, start) = dying_child();
    sheafd::watchdog::write_fuse_marker(
        &root,
        &sheafd::watchdog::FuseMarker::pending(&root, pid, start, 42),
    )
    .expect("marker write");
    let dirfd = open_dirfd(&root);
    // The marker's fake backing inode (42) cannot match the dirfd's real
    // inode on any real filesystem; the refusal outcome is the assertion.
    sheafd::watchdog::watchdog(&root, pid, start, Some(dirfd)).expect("refusal is clean");
    assert!(
        sheafd::watchdog::read_fuse_marker(&root).unwrap().is_some(),
        "a backing-identity mismatch never removes the marker"
    );
}

#[test]
fn watchdog_removes_an_owned_pending_marker_under_systemd_policy() {
    // The real `sheafd` binary, the real settled no-mount recovery path:
    // an owned pending marker (the parent died before mounting) is removed;
    // `SHEAF_SUPERVISOR=systemd` suppresses the replacement spawn only.
    let dir = temp_root("systemd");
    let root = dir.path().to_path_buf();
    let (pid, start) = dying_child();
    sheafd::watchdog::write_fuse_marker(
        &root,
        &sheafd::watchdog::FuseMarker::pending(&root, pid, start, 42),
    )
    .expect("marker write");
    let status = Command::new(env!("CARGO_BIN_EXE_sheafd"))
        .arg("watchdog")
        .arg("--root")
        .arg(&root)
        .arg("--pid")
        .arg(pid.to_string())
        .arg("--start")
        .arg(start.to_string())
        .env("SHEAF_SUPERVISOR", "systemd")
        .status()
        .expect("the watchdog binary runs");
    assert!(status.success(), "the settled no-mount recovery exits cleanly");
    assert!(
        sheafd::watchdog::read_fuse_marker(&root).unwrap().is_none(),
        "the owned pending marker is removed"
    );
}