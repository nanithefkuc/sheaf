//! Root resolution: an explicit `--root/-C` directory, or the nearest
//! ancestor of the current directory containing `.sheaf/FORMAT`.
//!
//! v1 (legacy) stores are refused, never silently used: a legacy `.sheaf/`
//! found during ancestor discovery or named by `--root` stops resolution with
//! an explicit error pointing at `sheaf init --archive-legacy`.

use std::path::{Path, PathBuf};

use sheaf_store::format::{StoreProbe, probe};

use crate::error::CliError;

/// Root for `sheaf init`: the explicit path or the current directory. The
/// directory must already exist; init never creates a repository root.
pub fn resolve_init_root(explicit: Option<&Path>) -> Result<PathBuf, CliError> {
    match explicit {
        Some(path) => {
            let path = canonical_dir(path)?;
            Ok(path)
        }
        None => {
            let cwd = std::env::current_dir()
                .map_err(|e| CliError::new("io", format!("current directory unavailable: {e}")))?;
            Ok(cwd)
        }
    }
}

/// Root for every other command: must name a supported v2 store.
pub fn resolve_store_root(explicit: Option<&Path>) -> Result<PathBuf, CliError> {
    if let Some(path) = explicit {
        let path = canonical_dir(path)?;
        return match probe(&path) {
            Ok(StoreProbe::V2 { .. }) => Ok(path),
            Ok(StoreProbe::Legacy) => Err(legacy_error(&path)),
            Ok(StoreProbe::Unrecognized { reason }) => Err(CliError::new(
                "unrecognized_store",
                format!(
                    "unrecognized store at {}: {reason}; refusing to guess",
                    path.display()
                ),
            )),
            Ok(StoreProbe::Absent) => Err(CliError::new(
                "no_store",
                format!(
                    "no sheaf store at {}; run `sheaf init` first",
                    path.display()
                ),
            )),
            Err(err) => Err(err.into()),
        };
    }

    let cwd = std::env::current_dir()
        .map_err(|e| CliError::new("io", format!("current directory unavailable: {e}")))?;
    let mut unrecognized: Option<(PathBuf, String)> = None;
    for ancestor in cwd.ancestors() {
        match probe(ancestor) {
            Ok(StoreProbe::V2 { .. }) => return Ok(ancestor.to_path_buf()),
            Ok(StoreProbe::Legacy) => return Err(legacy_error(ancestor)),
            Ok(StoreProbe::Unrecognized { reason }) => {
                if unrecognized.is_none() {
                    unrecognized = Some((ancestor.to_path_buf(), reason));
                }
            }
            Ok(StoreProbe::Absent) => {}
            Err(err) => return Err(err.into()),
        }
    }
    let message = match unrecognized {
        Some((path, reason)) => format!(
            "no sheaf store found from {} upward; an unrecognized .sheaf directory exists at {}: {reason}",
            cwd.display(),
            path.display()
        ),
        None => format!(
            "no sheaf store found in {} or any ancestor; run `sheaf init` to enroll this project or pass --root/-C",
            cwd.display()
        ),
    };
    Err(CliError::new("no_store", message))
}

fn legacy_error(root: &Path) -> CliError {
    CliError::new(
        "legacy_store",
        format!(
            "legacy v1 store at {}; v2 refuses to use it, and there is no v1 protocol fallback. Archive it with `sheaf init --archive-legacy` (never clobbering) to enroll in v2.",
            root.join(".sheaf").display()
        ),
    )
}

fn canonical_dir(path: &Path) -> Result<PathBuf, CliError> {
    let canonical = path.canonicalize().map_err(|e| {
        CliError::new(
            "root_missing",
            format!("cannot resolve root path {}: {e}", path.display()),
        )
    })?;
    if !canonical.is_dir() {
        return Err(CliError::new(
            "root_missing",
            format!("root path is not a directory: {}", canonical.display()),
        ));
    }
    Ok(canonical)
}