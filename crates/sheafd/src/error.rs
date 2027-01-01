//! Structured daemon errors.
//!
//! Every failure surfaced over the control protocol is an [`RpcError`] with a
//! stable [`codes`](sheaf_protocol::codes) string, a human-readable message,
//! and a structured `data` payload (hazards, drift paths, holder lists).
//! Nothing is swallowed and nothing fakes success.

use std::path::{Path, PathBuf};

use sheaf_core::blob::hash_hex;
use sheaf_core::hazard::{ConflictPolicy, Hazard};
use sheaf_core::timeline::{PlanError, Refusal, TimelineError};
use sheaf_protocol::{RpcError, codes};
use sheaf_store::exec::ExecError;
use sheaf_store::format::FormatError;
use sheaf_store::worktree::ObservedImage;
use serde_json::{json, Value};

/// Failure while starting or running the daemon.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    #[error("root {path} is not an enrolled v2 store: {reason}")]
    NotEnrolled { path: PathBuf, reason: String },
    #[error("root {path} holds a v1 store; v2 refuses it (see `sheaf init --archive-legacy`)")]
    LegacyStore { path: PathBuf },
    #[error("another sheafd already holds the single-writer lock for root {path}")]
    AlreadyRunning { path: PathBuf },
    #[error("control socket {path} is held by an unknown listener; refusing to remove it")]
    SocketOccupied { path: PathBuf },
    #[error("{} process(es) hold the root open; use force to override", .holders.len())]
    Busy { holders: Vec<(u32, String)> },
    #[error("store is unavailable: {0}")]
    Store(String),
    #[error("capture backend failed: {0}")]
    Backend(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl DaemonError {
    /// Maps a [`FormatError`] from probing a root into a startup error.
    pub fn format(root: &Path, err: FormatError) -> Self {
        match err {
            FormatError::Legacy { .. } => DaemonError::LegacyStore {
                path: root.to_path_buf(),
            },
            FormatError::StoreMissing { .. } => DaemonError::NotEnrolled {
                path: root.to_path_buf(),
                reason: "no .sheaf/FORMAT".to_owned(),
            },
            other => DaemonError::NotEnrolled {
                path: root.to_path_buf(),
                reason: other.to_string(),
            },
        }
    }

    /// The [`codes`] string for this error.
    pub fn code(&self) -> &'static str {
        match self {
            DaemonError::NotEnrolled { .. } => codes::NOT_ENROLLED,
            DaemonError::LegacyStore { .. } => codes::LEGACY_STORE,
            DaemonError::AlreadyRunning { .. } => codes::ALREADY_RUNNING,
            DaemonError::SocketOccupied { .. } => codes::SOCKET_OCCUPIED,
            DaemonError::Busy { .. } => codes::BUSY,
            DaemonError::Store(_) | DaemonError::Backend(_) => codes::INTERNAL,
            DaemonError::Io(_) => codes::IO,
        }
    }
}

/// Maps a startup/runtime [`DaemonError`] into a structured RPC error.
pub fn daemon_error_to_rpc(err: DaemonError) -> RpcError {
    RpcError {
        code: err.code().to_owned(),
        message: err.to_string(),
        data: None,
    }
}

/// Maps a [`PlanError`] into a structured RPC error, enriching hazards with
/// paths and actors from `timeline` (§7).
pub fn plan_error_to_rpc_with_timeline(
    err: PlanError,
    timeline: &sheaf_core::timeline::Timeline,
) -> RpcError {
    match err {
        PlanError::Refused(refusal) => refusal_to_rpc_with_timeline(*refusal, Some(timeline)),
        PlanError::Timeline(err) => timeline_error_to_rpc(err),
        other => RpcError {
            code: codes::INTERNAL.to_owned(),
            message: format!("transaction planning failed: {other}"),
            data: None,
        },
    }
}

/// Maps a [`PlanError`] into a structured RPC error. A policy refusal carries
/// every hazard across all files (§3.9 step 1, I5).
pub fn plan_error_to_rpc(err: PlanError) -> RpcError {
    match err {
        PlanError::Refused(refusal) => refusal_to_rpc_with_timeline(*refusal, None),
        PlanError::Timeline(err) => timeline_error_to_rpc(err),
        other => RpcError {
            code: codes::INTERNAL.to_owned(),
            message: format!("transaction planning failed: {other}"),
            data: None,
        },
    }
}

fn refusal_to_rpc_with_timeline(
    refusal: Refusal,
    timeline: Option<&sheaf_core::timeline::Timeline>,
) -> RpcError {
    RpcError {
        code: codes::REJECTED.to_owned(),
        message: format!(
            "conflict policy {} refused the transaction with {} hazard(s)",
            policy_name(refusal.policy),
            refusal.hazards.len()
        ),
        data: Some(json!({
            "policy": policy_name(refusal.policy),
            "hazards": refusal
                .hazards
                .iter()
                .map(|h| hazard_json_with_timeline(h, timeline))
                .collect::<Vec<_>>(),
        })),
    }
}

fn policy_name(policy: ConflictPolicy) -> &'static str {
    match policy {
        ConflictPolicy::Strict => "strict",
        ConflictPolicy::ConflictMarkers => "conflict_markers",
        ConflictPolicy::Cascade => "cascade",
    }
}

/// One hazard as a structured JSON object (§7: `{path, line_range, kind, sheets, actors}`).
pub fn hazard_json(hazard: &Hazard) -> Value {
    hazard_json_with_timeline(hazard, None)
}

pub fn hazard_json_with_timeline(
    hazard: &Hazard,
    timeline: Option<&sheaf_core::timeline::Timeline>,
) -> Value {
    let resolve_path = |file: u64| -> Value {
        timeline
            .and_then(|tl| tl.path_state(0).ok())
            .and_then(|ps| ps.path_of(file).map(|p| json!(p.as_str())))
            .unwrap_or(Value::Null)
    };
    let resolve_actors = |sheets: &[u64]| -> Vec<String> {
        let Some(tl) = timeline else {
            return Vec::new();
        };
        let mut names = std::collections::BTreeSet::new();
        for &sid in sheets {
            if let Some(file) = tl.sheet_file(sid) {
                if let Some(dag) = tl.file_dag(file) {
                    if let Some(sheet) = dag.get(sid) {
                        if let Some(name) = tl.actors().name(tl.sheet_effective_actor(sheet)) {
                            names.insert(name.to_owned());
                        }
                    }
                }
            }
        }
        names.into_iter().collect()
    };
    match hazard {
        Hazard::OrphanedEdit {
            file,
            sheet,
            undone,
            kind,
            lines,
        } => {
            let sheets = [*sheet, *undone];
            json!({
                "kind": "orphaned_edit",
                "file": file,
                "path": resolve_path(*file),
                "sheet": sheet,
                "undone": undone,
                "sheets": sheets,
                "actors": resolve_actors(&sheets),
                "orphan_kind": format!("{kind:?}"),
                "lines": [lines.start, lines.end],
                "line_range": [lines.start, lines.end],
            })
        }
        Hazard::ResurrectionCollision {
            file,
            undone,
            colliding,
            lines,
        } => {
            let sheets = [*undone, *colliding];
            json!({
                "kind": "resurrection_collision",
                "file": file,
                "path": resolve_path(*file),
                "undone": undone,
                "colliding": colliding,
                "sheets": sheets,
                "actors": resolve_actors(&sheets),
                "lines": [lines.start, lines.end],
                "line_range": [lines.start, lines.end],
            })
        }
        Hazard::ConcurrentOverlap { file, a, b, lines } => {
            let sheets = [*a, *b];
            json!({
                "kind": "concurrent_overlap",
                "file": file,
                "path": resolve_path(*file),
                "sheets": sheets,
                "actors": resolve_actors(&sheets),
                "lines": [lines.start, lines.end],
                "line_range": [lines.start, lines.end],
            })
        }
        Hazard::PathCollision { path, files } => json!({
            "kind": "path_collision",
            "path": path.as_str(),
            "files": files,
            "sheets": [],
            "actors": [],
        }),
        Hazard::PathDependency { file, dirop, kind } => json!({
            "kind": "path_dependency",
            "file": file,
            "path": resolve_path(*file),
            "dirop": dirop,
            "sheets": [],
            "actors": [],
            "dependency_kind": format!("{kind:?}"),
        }),
    }
}

/// Maps planning input errors: unknown ids and untracked paths are caller
/// errors (`invalid_params`); expired historical references map to
/// `expired_reference`; anything else is internal.
fn timeline_error_to_rpc(err: TimelineError) -> RpcError {
    if matches!(err, TimelineError::ExpiredReference { .. }) {
        return RpcError {
            code: codes::EXPIRED_REFERENCE.to_owned(),
            message: format!("transaction planning failed: {err}"),
            data: None,
        };
    }
    if let TimelineError::MissingApplyDependencies {
        file,
        missing,
        requested,
    } = err
    {
        return RpcError {
            code: codes::REJECTED.to_owned(),
            message: format!(
                "selective apply refused on file {file}: missing parent dependency sheet(s) {missing:?}"
            ),
            data: Some(json!({
                "file": file,
                "missing_dependencies": missing,
                "requested": requested,
            })),
        };
    }
    let caller_error = match &err {
        TimelineError::UnknownView(_)
        | TimelineError::UnknownSheet(_)
        | TimelineError::SheetWrongFile { .. }
        | TimelineError::UnknownDirOp(_)
        | TimelineError::UnknownChapter(_)
        | TimelineError::UnknownChapterLabel { .. }
        | TimelineError::UnknownOpGroup(_)
        | TimelineError::ExpiredOpGroup { .. }
        | TimelineError::UnknownFile(_)
        | TimelineError::PathNotTracked { .. }
        | TimelineError::PathIsDirectory(_)
        | TimelineError::InvalidApplySelection(_)
        | TimelineError::RewindToFuture { .. }
        | TimelineError::BeforeViewSpawn { .. } => true,
        _ => false,
    };
    RpcError {
        code: if caller_error {
            codes::INVALID_PARAMS.to_owned()
        } else {
            codes::INTERNAL.to_owned()
        },
        message: format!("transaction planning failed: {err}"),
        data: None,
    }
}

/// Maps an execution failure: drift refuses the mutation and reports every
/// path whose on-disk state was neither expected nor written.
pub fn exec_error_to_rpc(err: ExecError) -> RpcError {
    match err {
        ExecError::Drift { paths } => RpcError {
            code: codes::DRIFT.to_owned(),
            message: format!("preflight drift on {} path(s); nothing was written", paths.len()),
            data: Some(json!({
                "drift": paths.iter().map(|drift| drift_json(drift.path.as_str(), drift.observed.as_ref())).collect::<Vec<_>>(),
            })),
        },
        other => RpcError {
            code: codes::INTERNAL.to_owned(),
            message: format!("transaction execution failed: {other}"),
            data: None,
        },
    }
}

/// One drifted path: the observed image is reported verbatim and never
/// overwritten.
pub fn drift_json(path: &str, observed: Option<&ObservedImage>) -> Value {
    json!({
        "path": path,
        "observed": observed.map(observed_image_json),
    })
}

pub fn observed_image_json(image: &ObservedImage) -> Value {
    match image {
        ObservedImage::File { blob, mode } => json!({
            "kind": "file",
            "mode": mode,
            "hash": hash_hex(blob),
        }),
        ObservedImage::Symlink { blob, mode } => json!({
            "kind": "symlink",
            "mode": mode,
            "hash": hash_hex(blob),
        }),
        ObservedImage::Dir { mode } => json!({
            "kind": "dir",
            "mode": mode,
        }),
    }
}

/// Maps a worktree failure.
pub fn worktree_error_to_rpc(err: sheaf_store::worktree::WorktreeError) -> RpcError {
    RpcError {
        code: codes::IO.to_owned(),
        message: format!("worktree failure: {err}"),
        data: None,
    }
}

/// Maps a store failure.
pub fn store_error_to_rpc(err: sheaf_store::store::StoreError) -> RpcError {
    match err {
        sheaf_store::store::StoreError::InvalidChapterLsn { .. } => RpcError {
            code: codes::INVALID_PARAMS.to_owned(),
            message: format!("store failure: {err}"),
            data: None,
        },
        sheaf_store::store::StoreError::Timeline(tl_err) => timeline_error_to_rpc(tl_err),
        other => RpcError {
            code: codes::INTERNAL.to_owned(),
            message: format!("store failure: {other}"),
            data: None,
        },
    }
}

/// Builds an [`RpcError`] from an IO failure with a constant-message prefix.
pub fn io_error_to_rpc(context: &str, err: std::io::Error) -> RpcError {
    RpcError {
        code: codes::IO.to_owned(),
        message: format!("{context}: {err}"),
        data: None,
    }
}

/// The structured error for operations refused under a fatal commit-state
/// uncertainty: a durable WAL write lacked a confirmed timeline application
/// (or a WAL/blob failure hit mid-execute). Mutations stay halted under the
/// lock until an operator intervenes; retrying against a possibly stale
/// `next_lsn` is never blind-safe.
pub fn store_uncertain_error() -> RpcError {
    RpcError {
        code: codes::STORE_COMMIT_UNCERTAIN.to_owned(),
        message: "the store commit state is uncertain; mutations are halted under the lock until an operator intervenes".to_owned(),
        data: None,
    }
}

/// Convenience: an unsupported-operation error with a structured explanation.
pub fn unsupported(message: impl Into<String>, data: Option<Value>) -> RpcError {
    RpcError {
        code: codes::UNSUPPORTED.to_owned(),
        message: message.into(),
        data,
    }
}

/// Convenience: an invalid-params error.
pub fn invalid_params(message: impl Into<String>, data: Option<Value>) -> RpcError {
    RpcError {
        code: codes::INVALID_PARAMS.to_owned(),
        message: message.into(),
        data,
    }
}

/// The hex blob hash of a byte slice (for reports).
pub fn bytes_hash(bytes: &[u8]) -> String {
    hash_hex(&sheaf_core::blob::hash_bytes(bytes))
}

/// Renders a root path for JSON reports.
pub fn root_json(root: &Path) -> Value {
    json!(root.display().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheaf_store::store::StoreError;

    #[test]
    fn store_error_maps_chapter_lsn_timeline_and_internal() {
        let inv = store_error_to_rpc(StoreError::InvalidChapterLsn {
            at_lsn: 42,
            reason: "exceeds last_lsn".to_owned(),
        });
        assert_eq!(inv.code, codes::INVALID_PARAMS);

        let exp = store_error_to_rpc(StoreError::Timeline(TimelineError::ExpiredReference {
            file: 1,
            lsn: 5,
            generation: 2,
        }));
        assert_eq!(exp.code, codes::EXPIRED_REFERENCE);

        let unk_view = store_error_to_rpc(StoreError::Timeline(TimelineError::UnknownView(9)));
        assert_eq!(unk_view.code, codes::INVALID_PARAMS);

        let internal_err = store_error_to_rpc(StoreError::RepairRequired);
        assert_eq!(internal_err.code, codes::INTERNAL);
    }
}
