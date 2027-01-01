//! Immutable-lower OverlayFS support for RAM-backed Overlay Views (P4).
//!
//! Safety invariants:
//! * The live `main` worktree is NEVER used as an OverlayFS `lowerdir` (Linux
//!   declares mutating an active lower filesystem undefined behavior).
//! * Instead, each View baseline is materialized once into a content-addressed,
//!   read-only snapshot under `.sheaf/derived/lower-snapshots/<digest>/` and
//!   shared across all concurrent Views spawned from the same state.
//! * `upperdir` and `workdir` reside together on `tmpfs` so every speculative
//!   agent write, temp file, and log stays purely in RAM.
//! * Mounts are established in the host mount namespace (preferring
//!   unprivileged `fuse-overlayfs`, falling back to kernel `mount("overlay")`
//!   when `CAP_SYS_ADMIN` is available) so independently launched agents see
//!   the merged View directly without private mount-namespace gymnastics.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// Sentinel placed inside an immutable lower snapshot directory only once
/// materialization has finished; excluded from View walks.
pub const LOWER_READY_SENTINEL: &str = ".sheaf-lower-ready";

/// Selected host-visible OverlayFS mount driver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OverlayDriver {
    FuseOverlayfs,
    KernelOverlay,
}

impl OverlayDriver {
    pub fn as_str(self) -> &'static str {
        match self {
            OverlayDriver::FuseOverlayfs => "fuse-overlayfs",
            OverlayDriver::KernelOverlay => "kernel-overlay",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "fuse-overlayfs" => Some(OverlayDriver::FuseOverlayfs),
            "kernel-overlay" => Some(OverlayDriver::KernelOverlay),
            _ => None,
        }
    }
}

/// Directory storing shared immutable lower snapshots inside `.sheaf/derived/`.
pub fn lower_snapshots_dir(sheaf_dir: &Path) -> PathBuf {
    sheaf_dir.join("derived").join("lower-snapshots")
}

/// Path to one content-addressed immutable lower snapshot directory.
pub fn lower_snapshot_path(sheaf_dir: &Path, digest: &str) -> PathBuf {
    lower_snapshots_dir(sheaf_dir).join(digest)
}

/// True when `lower_dir` has completed atomic materialization.
pub fn is_lower_ready(lower_dir: &Path) -> bool {
    lower_dir.join(LOWER_READY_SENTINEL).is_file()
}

/// Recursively restores owner write bits so a lower snapshot (which may
/// contain legitimately read-only tracked files) can be garbage-collected
/// cleanly once no active OverlayFS View references it.
#[cfg(unix)]
pub fn remove_readonly_tree(root: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if !root.exists() {
        return Ok(());
    }
    fn walk_rw(dir: &Path) -> io::Result<()> {
        if let Ok(meta) = fs::symlink_metadata(dir) {
            let mode = meta.permissions().mode() | 0o700;
            let _ = fs::set_permissions(dir, fs::Permissions::from_mode(mode));
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                walk_rw(&path)?;
            } else if meta.is_file() {
                let mode = meta.permissions().mode() | 0o600;
                let _ = fs::set_permissions(&path, fs::Permissions::from_mode(mode));
            }
        }
        Ok(())
    }
    walk_rw(root)?;
    fs::remove_dir_all(root)
}

#[cfg(not(unix))]
pub fn remove_readonly_tree(root: &Path) -> io::Result<()> {
    if root.exists() {
        fs::remove_dir_all(root)?;
    }
    Ok(())
}

/// Unescapes octal sequences (`\040`, `\011`, `\012`, `\134`) used in
/// `/proc/self/mountinfo` mountpoint fields.
#[cfg(target_os = "linux")]
fn unescape_mountinfo(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            if let Ok(oct) = std::str::from_utf8(&bytes[i + 1..i + 4]) {
                if let Ok(val) = u8::from_str_radix(oct, 8) {
                    out.push(val as char);
                    i += 4;
                    continue;
                }
            }
        }
        out.push(bytes[i] as char);
        i += 1;
    }
    out
}

/// Checks `/proc/self/mountinfo` to determine whether `mountpoint` currently
/// has an active OverlayFS mount (`overlay` or `fuse.fuse-overlayfs`).
#[cfg(target_os = "linux")]
pub fn is_overlay_mounted(mountpoint: &Path) -> bool {
    let Ok(info) = fs::read_to_string("/proc/self/mountinfo") else {
        return false;
    };
    let target = mountpoint
        .canonicalize()
        .unwrap_or_else(|_| mountpoint.to_path_buf());
    let target_str = target.to_string_lossy();
    let raw_str = mountpoint.to_string_lossy();
    for line in info.lines() {
        let Some((pre, post)) = line.split_once(" - ") else {
            continue;
        };
        let fields: Vec<&str> = pre.split_whitespace().collect();
        if fields.len() < 5 {
            continue;
        }
        let mp = unescape_mountinfo(fields[4]);
        if mp != target_str && mp != raw_str {
            continue;
        }
        let fstype = post.split_whitespace().next().unwrap_or("");
        if fstype == "overlay" || fstype == "fuse.fuse-overlayfs" {
            return true;
        }
    }
    false
}

#[cfg(not(target_os = "linux"))]
pub fn is_overlay_mounted(_mountpoint: &Path) -> bool {
    false
}

/// Mounts an OverlayFS at `merged` using immutable `lower`, RAM `upper`, and
/// RAM `work`. Prefers unprivileged `fuse-overlayfs`, then tries kernel
/// `mount("overlay")` if `CAP_SYS_ADMIN` is present.
#[cfg(target_os = "linux")]
pub fn mount_overlay(
    lower: &Path,
    upper: &Path,
    work: &Path,
    merged: &Path,
) -> Result<OverlayDriver, String> {
    let opts = format!(
        "lowerdir={},upperdir={},workdir={}",
        lower.display(),
        upper.display(),
        work.display()
    );

    // 1. Try unprivileged host-namespace `fuse-overlayfs`.
    let mut fuse_failure: Option<String> = None;
    match Command::new("fuse-overlayfs")
        .arg("-o")
        .arg(&opts)
        .arg(merged)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
    {
        Ok(out) if out.status.success() => {
            return Ok(OverlayDriver::FuseOverlayfs);
        }
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            let detail = if !stderr.is_empty() {
                stderr
            } else if !stdout.is_empty() {
                stdout
            } else {
                "no stderr output".to_owned()
            };
            let msg = format!("exit {}: {detail}", out.status);
            tracing::warn!(detail = %msg, "fuse-overlayfs failed; probing kernel overlayfs");
            fuse_failure = Some(msg);
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            // Binary absent; fall through to kernel overlay probe.
        }
        Err(err) => {
            let msg = format!("spawn error: {err}");
            tracing::warn!(error = %err, "fuse-overlayfs spawn failed; probing kernel overlayfs");
            fuse_failure = Some(msg);
        }
    }

    // 2. Try privileged kernel `mount("overlay")` (succeeds under CAP_SYS_ADMIN).
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let src = CString::new("sheaf-overlay").unwrap();
    let fstype = CString::new("overlay").unwrap();
    let target = CString::new(merged.as_os_str().as_bytes())
        .map_err(|_| "overlay mountpoint contains NUL".to_owned())?;
    let data = CString::new(opts.as_bytes())
        .map_err(|_| "overlay mount options contain NUL".to_owned())?;
    let rc = unsafe {
        libc::mount(
            src.as_ptr(),
            target.as_ptr(),
            fstype.as_ptr(),
            0,
            data.as_ptr() as *const libc::c_void,
        )
    };
    if rc == 0 {
        return Ok(OverlayDriver::KernelOverlay);
    }
    let err = io::Error::last_os_error();
    Err(format_overlay_mount_failure(fuse_failure.as_deref(), &err))
}

#[cfg(any(target_os = "linux", test))]
fn format_overlay_mount_failure(fuse_failure: Option<&str>, kernel_err: &io::Error) -> String {
    match fuse_failure {
        Some(detail) => format!(
            "views.backing = \"overlayfs\" failed: fuse-overlayfs failed ({detail}); kernel overlayfs fallback also failed ({kernel_err})"
        ),
        None => format!(
            "views.backing = \"overlayfs\" requires `fuse-overlayfs` on PATH (unprivileged) or CAP_SYS_ADMIN for kernel overlayfs (kernel mount failed: {kernel_err}); install fuse-overlayfs or use views.backing = \"tmpfs\""
        ),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn mount_overlay(
    _lower: &Path,
    _upper: &Path,
    _work: &Path,
    _merged: &Path,
) -> Result<OverlayDriver, String> {
    Err("views.backing = \"overlayfs\" is only supported on Linux".to_owned())
}

/// Unmounts an OverlayFS mountpoint cleanly (falling back to lazy detach if busy).
#[cfg(target_os = "linux")]
pub fn unmount_overlay(mountpoint: &Path, driver: Option<OverlayDriver>) -> Result<(), String> {
    if !is_overlay_mounted(mountpoint) {
        return Ok(());
    }
    if driver != Some(OverlayDriver::KernelOverlay) {
        for (cmd, args) in [
            ("fusermount3", vec!["-u"]),
            ("fusermount", vec!["-u"]),
            ("fusermount3", vec!["-uz"]),
            ("fusermount", vec!["-uz"]),
        ] {
            match Command::new(cmd)
                .args(&args)
                .arg(mountpoint)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output()
            {
                Ok(out) if out.status.success() && !is_overlay_mounted(mountpoint) => {
                    return Ok(());
                }
                Ok(out) => {
                    let detail = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                    if !detail.is_empty() {
                        tracing::warn!(
                            cmd,
                            ?args,
                            mountpoint = %mountpoint.display(),
                            status = %out.status,
                            stderr = %detail,
                            "overlay unmount command failed"
                        );
                    }
                }
                Err(_) => {}
            }
        }
    }
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let target = CString::new(mountpoint.as_os_str().as_bytes())
        .map_err(|_| "overlay mountpoint contains NUL".to_owned())?;
    let rc = unsafe { libc::umount2(target.as_ptr(), 0) };
    if rc == 0 {
        return Ok(());
    }
    let rc_lazy = unsafe { libc::umount2(target.as_ptr(), libc::MNT_DETACH) };
    if rc_lazy == 0 {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    Err(format!(
        "failed to unmount overlay view {}: {err}",
        mountpoint.display()
    ))
}

#[cfg(not(target_os = "linux"))]
pub fn unmount_overlay(_mountpoint: &Path, _driver: Option<OverlayDriver>) -> Result<(), String> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_overlay_mount_failure_preserves_stderr_without_missing_binary_text() {
        let kernel_err = io::Error::from_raw_os_error(libc::EPERM);
        let ran = format_overlay_mount_failure(
            Some("exit exit status: 1: fusermount3: mount failed: Operation not permitted"),
            &kernel_err,
        );
        assert!(ran.contains("fusermount3: mount failed: Operation not permitted"), "{ran}");
        assert!(!ran.contains("install fuse-overlayfs"), "{ran}");
        assert!(ran.contains("kernel overlayfs fallback also failed"), "{ran}");

        let missing = format_overlay_mount_failure(None, &kernel_err);
        assert!(missing.contains("install fuse-overlayfs"), "{missing}");
    }
}
