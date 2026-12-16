//! Initial-walk tests (design §4.3 import, §6.2 `sheaf init`): streaming
//! sorted tree walk, symlink/special handling, explicit errors, classifier
//! integration. Deterministic; all fixtures live in temp dirs.

use std::{
    collections::HashMap,
    fs,
    path::Path,
};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;

use sheaf_capture::{
    CaptureOptions,
    classifier::Classifier,
    initial::{InitialEntry, InitialWalk},
};

fn walk_rels(root: &Path) -> Vec<String> {
    let classifier = Classifier::without_global(root, &CaptureOptions::default());
    InitialWalk::new(root, &classifier)
        .map(|e| e.unwrap())
        .map(|e| e.path.to_string())
        .collect()
}

fn by_rel(entries: Vec<InitialEntry>) -> HashMap<String, InitialEntry> {
    entries
        .into_iter()
        .map(|e| (e.path.to_string(), e))
        .collect()
}

fn collect(root: &Path) -> Vec<InitialEntry> {
    let classifier = Classifier::without_global(root, &CaptureOptions::default());
    InitialWalk::new(root, &classifier)
        .map(|e| e.unwrap())
        .collect()
}

#[test]
fn streaming_tree_order_and_content() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("a.txt"), b"AAA").unwrap();
    fs::create_dir(root.join("empty-dir")).unwrap();
    fs::create_dir(root.join("sub")).unwrap();
    fs::write(root.join("sub").join("inner.md"), b"INNER").unwrap();
    fs::write(root.join("z.txt"), b"ZZZ").unwrap();

    // BFS with sorted children; a directory entry precedes its children;
    // the root itself is never yielded.
    assert_eq!(
        walk_rels(root),
        ["a.txt", "empty-dir", "sub", "z.txt", "sub/inner.md"]
    );

    let entries = by_rel(collect(root));
    assert_eq!(entries["a.txt"].bytes, b"AAA");
    assert!(!entries["a.txt"].is_dir);
    assert!(!entries["a.txt"].is_symlink);
    assert!(entries["empty-dir"].is_dir);
    assert!(entries["empty-dir"].bytes.is_empty());
    assert!(entries["sub"].is_dir);
    assert_eq!(entries["sub/inner.md"].bytes, b"INNER");
}

#[cfg(unix)]
#[test]
fn modes_are_preserved() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("exe.sh"), b"#!/bin/sh\n").unwrap();
    fs::set_permissions(root.join("exe.sh"), fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(root.join("plain.txt"), b"x").unwrap();
    fs::set_permissions(root.join("plain.txt"), fs::Permissions::from_mode(0o644)).unwrap();
    fs::create_dir(root.join("d")).unwrap();

    let entries = by_rel(collect(root));
    assert_eq!(entries["exe.sh"].mode & 0o170000, 0o100000); // regular
    assert_ne!(entries["exe.sh"].mode & 0o111, 0); // executable bits survive
    assert_eq!(entries["plain.txt"].mode & 0o111, 0);
    assert_eq!(entries["d"].mode & 0o170000, 0o040000); // directory
}

#[cfg(unix)]
#[test]
fn symlink_file_recorded_raw_target() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("target.txt"), b"T").unwrap();
    std::os::unix::fs::symlink("target.txt", root.join("link")).unwrap();

    let entries = by_rel(collect(root));
    let link = &entries["link"];
    assert!(link.is_symlink);
    assert!(!link.is_dir, "a symlink is never a directory entry");
    assert_eq!(link.bytes, b"target.txt", "raw target bytes");
    assert_eq!(link.mode & 0o170000, 0o120000); // S_IFLNK
    // The target itself is walked normally.
    assert_eq!(entries["target.txt"].bytes, b"T");
}

#[cfg(unix)]
#[test]
fn directory_symlink_not_followed() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("sub")).unwrap();
    fs::write(root.join("sub").join("inner.md"), b"INNER").unwrap();
    std::os::unix::fs::symlink("sub", root.join("linkdir")).unwrap();

    let rels = walk_rels(root);
    assert!(rels.contains(&"linkdir".to_string()));
    assert!(rels.contains(&"sub/inner.md".to_string()));
    assert!(
        !rels.iter().any(|r| r.starts_with("linkdir/")),
        "directory symlinks are never descended"
    );
    let entries = by_rel(collect(root));
    assert!(entries["linkdir"].is_symlink);
    assert!(!entries["linkdir"].is_dir);
}

#[cfg(unix)]
#[test]
fn special_files_skipped() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("keep.txt"), b"K").unwrap();

    // FIFO.
    let fifo = root.join("pipe");
    let fifo_c = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
    let rc = unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o644) };
    assert_eq!(rc, 0, "mkfifo failed");

    // Unix socket.
    let sock = root.join("s");
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0) };
    assert!(fd >= 0);
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    let bytes = sock.as_os_str().as_encoded_bytes();
    assert!(bytes.len() < addr.sun_path.len());
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr() as *const libc::c_char,
            addr.sun_path.as_mut_ptr(),
            bytes.len(),
        );
    }
    let rc = unsafe {
        libc::bind(
            fd,
            &addr as *const libc::sockaddr_un as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "bind failed");
    unsafe { libc::close(fd) };

    // Neither is yielded; the walk completes without error.
    let rels = walk_rels(root);
    assert_eq!(rels, ["keep.txt"]);
}

#[cfg(unix)]
#[test]
fn unreadable_file_is_explicit_error() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join("locked.txt"), b"X").unwrap();
    fs::write(root.join("open.txt"), b"Y").unwrap();
    fs::set_permissions(root.join("locked.txt"), fs::Permissions::from_mode(0o000)).unwrap();

    let classifier = Classifier::without_global(root, &CaptureOptions::default());
    let mut errors = 0;
    let mut ok = 0;
    for item in InitialWalk::new(root, &classifier) {
        match item {
            Err(e) => {
                errors += 1;
                assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied);
            }
            Ok(_) => ok += 1,
        }
    }
    assert_eq!(errors, 1, "the unreadable file is an explicit error");
    assert_eq!(ok, 1, "the walk continues past it");
}

#[cfg(unix)]
#[test]
fn unreadable_hard_ignored_dir_never_errors() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::create_dir(root.join(".git")).unwrap();
    fs::write(root.join(".git").join("config"), b"x").unwrap();
    fs::write(root.join("keep.txt"), b"K").unwrap();
    fs::set_permissions(root.join(".git"), fs::Permissions::from_mode(0o000)).unwrap();

    // Hard-ignored paths are pruned before any I/O: an unreadable `.git/`
    // never becomes an error, never a scan.
    assert_eq!(walk_rels(root), ["keep.txt"]);
}

#[cfg(unix)]
#[test]
fn non_utf8_filename_is_explicit_error() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    let bad = std::ffi::OsStr::from_bytes(&[0x66, 0x6F, 0x6F, 0xFF]);
    fs::write(root.join(bad), b"X").unwrap();
    fs::write(root.join("good.txt"), b"G").unwrap();

    let classifier = Classifier::without_global(root, &CaptureOptions::default());
    let mut saw_err = false;
    let mut good_seen = false;
    for item in InitialWalk::new(root, &classifier) {
        match item {
            Err(e) => {
                saw_err = true;
                assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
            }
            Ok(e) => {
                if e.path.to_string() == "good.txt" {
                    good_seen = true;
                }
            }
        }
    }
    assert!(saw_err, "non-UTF-8 names are an explicit error, never lossy");
    assert!(good_seen, "the walk continues past it");
}

#[test]
fn volatile_and_litter_classified_out() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    fs::write(root.join(".gitignore"), b"*.log\n").unwrap();
    fs::write(root.join("foo.log"), b"L").unwrap(); // volatile (Git-ignored)
    fs::write(root.join("backup~"), b"B").unwrap(); // litter (*~)
    fs::write(root.join("keep.txt"), b"K").unwrap(); // tracked

    // Volatile bytes belong to the ring; litter waits out its grace window;
    // neither is part of the import (design §4.3).
    assert_eq!(walk_rels(root), [".gitignore", "keep.txt"]);
}

#[test]
fn hard_ignored_pruned() {
    let dir = tempfile::TempDir::new().unwrap();
    let root = dir.path();
    for d in [".git", ".sheaf", ".sheaf-v1", ".sheaf-txn-7"] {
        fs::create_dir(root.join(d)).unwrap();
        fs::write(root.join(d).join("x"), b"x").unwrap();
    }
    fs::write(root.join("keep.txt"), b"K").unwrap();
    assert_eq!(walk_rels(root), ["keep.txt"]);
}

#[test]
fn empty_root_yields_nothing() {
    let dir = tempfile::TempDir::new().unwrap();
    assert_eq!(walk_rels(dir.path()), Vec::<String>::new());
}