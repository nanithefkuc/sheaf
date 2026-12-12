//! Offline FUSE detach: `sheafd unmount --root ROOT [--lazy]`.
//!
//! For systemd `ExecStopPost` and operator recovery: detaches **without any
//! daemon protocol** (the daemon may be dead or unreachable).
//!
//! Ordering (host review): a dead FUSE server leaves the overmount answering
//! ENOTCONN/hang, so `root` is never canonicalized and no `.sheaf` path is
//! touched before the detach decision. Instead:
//!
//! 1. the root is used **lexically** (absolute, no path resolution);
//! 2. `/proc/self/mountinfo` decides — it reads no filesystem state at the
//!    root;
//! 3. only a mount whose fstype is the Sheaf subtype (`fuse.sheaf`) is
//!    detached (`--lazy` for kernel lazy detachment; eager otherwise — the
//!    requested `fuse::unmount` helper, `fuse-api.md`); a foreign FUSE (or
//!    any other) filesystem at the root is **never** detached;
//! 4. only afterwards is the marker inspected — path-safe now (detached,
//!    foreign-live, or never mounted) — and removed when its contents
//!    identify this root.
//!
//! Tooling owner: wire `ExecStopPost=+sheafd unmount --root %A --lazy` (the
//! staging prefix's sheafd) into the unit; see daemon-api.md.

use std::io;
use std::path::Path;

use sheaf_capture::fuse::lazy_unmount;

use crate::watchdog::{SHEAF_FSTYPE, mountinfo_fstype, read_fuse_marker, remove_fuse_marker};

/// Runs the offline unmount command.
pub fn run(root: &Path, lazy: bool) -> io::Result<()> {
    // Lexical absolute root: canonicalizing could resolve through a dead
    // overmount (ENOTCONN/hang), so the path is never resolved here.
    let root = std::path::absolute(root)?;
    // Mount identity first: mountinfo reads no filesystem state at the root.
    match mountinfo_fstype(&root)? {
        Some(fstype) if fstype == SHEAF_FSTYPE => {
            // The known Sheaf mount: detach (kernel lazy, or eager via the
            // requested helper; eager against a dead server can hang — the
            // ExecStopPost wiring always passes --lazy).
            if lazy {
                lazy_unmount(&root)?;
            } else {
                sheaf_capture::fuse::unmount(&root, false)?;
            }
            // Path-safe now: remove the marker when its contents identify
            // this root.
            match read_fuse_marker(&root)? {
                Some(marker) if marker.owns_root(&root) => {
                    remove_fuse_marker(&root);
                    tracing::info!("fuse mount detached; owned marker removed");
                }
                Some(marker) => {
                    tracing::warn!(
                        marker_pid = marker.pid,
                        "marker does not identify this root; leaving it in place"
                    );
                }
                None => {
                    tracing::info!("fuse mount detached; no owned marker present");
                }
            }
            Ok(())
        }
        Some(other) => {
            // Foreign filesystem at the root: never detach. Marker
            // inspection is safe (the foreign filesystem is live).
            match read_fuse_marker(&root)? {
                Some(marker) if marker.owns_root(&root) => {
                    remove_fuse_marker(&root);
                    tracing::warn!(
                        fstype = %other,
                        "stale owned marker removed; the root is occupied by a foreign mount (never detached)"
                    );
                }
                _ => {}
            }
            Ok(())
        }
        None => {
            // Nothing mounted at the root: marker inspection is safe
            // (underlying filesystem).
            match read_fuse_marker(&root)? {
                Some(_) => {
                    remove_fuse_marker(&root);
                    tracing::info!("stale owned marker removed (root is not mounted)");
                }
                None => {
                    tracing::info!("no owned marker; nothing to unmount");
                }
            }
            Ok(())
        }
    }
}