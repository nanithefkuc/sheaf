//! Protocol method implementations: status, log, diff, chapter, undo, redo,
//! rewind, recover, doctor, reconcile, shutdown, up, down, discard_pending.
//!
//! Every result is a real report over the store: log reads durable
//! Sheet/DirOp/Chapter records, diff projects real before/after content,
//! doctor runs the store's read-only integrity sweep, recover exports ring
//! and staging artifacts without overwriting anything. Mutations run behind
//! the drain/reconcile barrier and refuse unsupported operations explicitly;
//! nothing returns placeholder JSON. Under a fatal commit-state uncertainty
//! every mutation is refused with `store_commit_uncertain` until an operator
//! intervenes.

#[cfg(target_os = "linux")]
use std::io;
#[cfg(not(any(target_os = "linux", windows)))]
use std::path::Path;
#[cfg(any(target_os = "linux", windows))]
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::atomic::Ordering;
#[cfg(target_os = "linux")]
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};

#[cfg(target_os = "linux")]
use sheaf_capture::ring::RecoveryRing;
use sheaf_core::chapter::{ActorScope, SessionKey};
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{DirOpKind, RelPath};
use sheaf_core::ids::{FileId, Lsn};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::SheetFlags;
use sheaf_core::timeline::Target;
use sheaf_protocol::{Request, Response, codes};
use sheaf_store::exec::ExecReport;
use sheaf_store::store::StoreError;

use crate::auth;
use crate::capture::classify_commit_uncertain;
use crate::error::{
    bytes_hash, daemon_error_to_rpc, drift_json, exec_error_to_rpc, invalid_params,
    io_error_to_rpc, plan_error_to_rpc_with_timeline, root_json, store_error_to_rpc,
    store_uncertain_error,
};
use crate::refs;
use crate::runtime::Runtime;
#[cfg(target_os = "linux")]
use crate::watchdog;
use crate::views;

/// Default `log` limit.
const DEFAULT_LOG_LIMIT: usize = 200;
/// Hard bound on `log` entries per response.
const MAX_LOG_LIMIT: usize = 10_000;
/// Hard bound on `diff` files per response.
const MAX_DIFF_FILES: usize = 2_000;
/// Total inline projection text across one `diff` response.
const MAX_DIFF_TEXT_BYTES: usize = 4 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Param schemas (strict: unknown fields are refused).
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogParams {
    limit: Option<usize>,
    path: Option<String>,
    follow: Option<bool>,
    git_branch: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiffParams {
    path: Option<String>,
    from: Option<Value>,
    to: Option<Value>,
    sheet: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoverParams {
    path: Option<String>,
    txn: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChapterParams {
    label: String,
    pinned: Option<bool>,
    scope: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToggleParams {
    sheets: Option<Vec<u64>>,
    chapter: Option<String>,
    op_group: Option<u64>,
    path: Option<String>,
    all_actors: Option<bool>,
    force: Option<bool>,
    dry_run: Option<bool>,
    caller_actor: Option<String>,
    session: Option<String>,
    enforce_agent_policy: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RewindParams {
    lsn: Option<Lsn>,
    target: Option<Value>,
    path: Option<String>,
    replace_untracked: Option<bool>,
    force: Option<bool>,
    dry_run: Option<bool>,
    caller_actor: Option<String>,
    session: Option<String>,
    enforce_agent_policy: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterSessionParams {
    session: String,
    actor: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DirtyBuffersParams {
    session: String,
    paths: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DraftParams {
    action: String,
    session: Option<String>,
    path: Option<String>,
    text: Option<String>,
    version: Option<u64>,
    index: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompactParams {
    range: Option<String>,
    from: Option<Value>,
    to: Option<Value>,
    path: Option<String>,
    merge_chapters: Option<bool>,
    dry_run: Option<bool>,
    caller_actor: Option<String>,
    session: Option<String>,
    enforce_agent_policy: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GcParams {
    dry_run: Option<bool>,
    horizon_days: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BranchParams {
    action: String,
    name: Option<String>,
    new_name: Option<String>,
    at: Option<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GrepParams {
    pattern: String,
    fixed_strings: Option<bool>,
    ignore_case: Option<bool>,
    undone: Option<bool>,
    history: Option<bool>,
    chapter: Option<String>,
    actor: Option<String>,
    all_views: Option<bool>,
    include_conflicts: Option<bool>,
    since: Option<Value>,
    path: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionSummaryParams {
    session: Option<String>,
    caller_actor: Option<String>,
    enforce_agent_policy: Option<bool>,
    include_all_views: Option<bool>,
    stale_after_s: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ViewParams {
    action: String,
    name: Option<String>,
    no_git_worktree: Option<bool>,
    path: Option<String>,
    paths: Option<Vec<String>>,
    command: Option<Vec<String>>,
    timeout_s: Option<u64>,
    dry_run: Option<bool>,
    force: Option<bool>,
    verify: Option<bool>,
    caller_actor: Option<String>,
    session: Option<String>,
    enforce_agent_policy: Option<bool>,
    policy: Option<String>,
    purpose: Option<String>,
    owner_pid: Option<u32>,
    worker_id: Option<String>,
    worker_session: Option<String>,
    worker_actor: Option<String>,
    worker_pid: Option<u32>,
    role: Option<String>,
    allow_foreign_owner: Option<bool>,
    reason: Option<String>,
    stale_after_s: Option<u64>,
    names: Option<Vec<String>>,
    skip_unintegrated: Option<bool>,
    include_all_views: Option<bool>,
    sheets: Option<Vec<u64>>,
    op_groups: Option<Vec<u64>>,
    hunks: Option<Vec<String>>,
    plan_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VerifyParams {
    command: Option<String>,
    timeout_s: Option<u64>,
    scratch: Option<bool>,
    view: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CommitParams {
    range: Option<String>,
    from: Option<Value>,
    to: Option<Value>,
    git_args: Option<Vec<String>>,
    dry_run: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PurgeParams {
    pattern: Option<String>,
    sheet: Option<u64>,
    regex: Option<bool>,
    live: Option<bool>,
    dry_run: Option<bool>,
    delete_undecodable_quarantine: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiscardParams {
    count: Option<usize>,
}

#[cfg(any(target_os = "linux", windows))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpParams {
    force: Option<bool>,
    mount: Option<String>,
    in_place: Option<bool>,
}

#[cfg(any(target_os = "linux", windows))]
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DownParams {
    lazy: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageParams {
    include_views: Option<bool>,
    include_history: Option<bool>,
    view: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StatusParams {
    compact: Option<bool>,
}

fn parse_params<'de, T: serde::Deserialize<'de>>(params: &'de Value) -> Result<T, sheaf_protocol::RpcError> {
    T::deserialize(params)
        .map_err(|err| invalid_params(format!("invalid params: {err}"), None))
}

// ---------------------------------------------------------------------------
// Dispatch
// ---------------------------------------------------------------------------

impl Runtime {
    /// Routes one decoded request to its method.
    pub(crate) fn dispatch(&mut self, request: &Request) -> Response {
        let params = if request.params.is_null() {
            json!({})
        } else {
            request.params.clone()
        };
        match self.dispatch_method(&request.method, &params) {
            Ok(result) => Response::ok(request.id, result),
            Err(error) => Response {
                version: sheaf_protocol::PROTOCOL_VERSION,
                id: request.id,
                result: None,
                error: Some(error),
            },
        }
    }

    fn dispatch_method(
        &mut self,
        method: &str,
        params: &Value,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        match method {
            "status" => self.method_status(params),
            "log" => self.method_log(params),
            "diff" => self.method_diff(params),
            "doctor" => self.method_doctor(),
            "recover" => self.method_recover(params),
            "chapter" => self.method_chapter(params),
            "undo" => self.method_toggle(params, true),
            "redo" => self.method_toggle(params, false),
            "rewind" => self.method_rewind(params),
            "reconcile" => self.method_reconcile(),
            "shutdown" => self.method_shutdown(),
            "up" => self.method_up(params),
            "down" => self.method_down(params),
            "discard_pending" => self.method_discard_pending(params),
            "register_session" => self.method_register_session(params),
            "dirty_buffers" => self.method_dirty_buffers(params),
            "draft" => self.method_draft(params),
            "compact" => self.method_compact(params),
            "gc" => self.method_gc(params),
            "branch" => self.method_branch(params),
            "grep" => self.method_grep(params),
            "view" => self.method_view(params),
            "usage" => self.method_usage(params),
            "session_summary" => self.method_session_summary(params),
            "verify" => self.method_verify(params),
            "commit" => self.method_commit(params),
            "purge" => self.method_purge(params),
            other => Err(sheaf_protocol::RpcError {
                code: codes::METHOD_NOT_FOUND.to_owned(),
                message: format!("unknown method {other:?}"),
                data: None,
            }),
        }
    }

    // -- status -------------------------------------------------------------

    fn method_status(&self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: StatusParams = parse_params(params)?;
        let timeline = self.store().timeline();
        let paths = timeline
            .path_state(0)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let open_conflicts_list = timeline
            .open_conflicts(0)
            .map_err(|err| internal(format!("open conflicts unavailable: {err}")))?;
        let conflicts = open_conflicts_list.len();
        let open_conflicts_detail: Vec<Value> = open_conflicts_list
            .iter()
            .map(|c| {
                json!({
                    "file_id": c.file,
                    "path": paths.path_of(c.file).map(|p| p.as_str()),
                    "sheet_id": c.sheet,
                    "lines": [c.lines.start, c.lines.end],
                })
            })
            .collect();
        let root = self.root().to_path_buf();
        // Holder scan is best-effort and time-bounded: a failed or timed-out
        // scan reports null, never fakes an empty list and never stalls the
        // single-threaded control loop.
        #[cfg(target_os = "linux")]
        let holders = match sheaf_capture::fuse::busy_holders_best_effort(
            &root,
            Duration::from_millis(500),
        ) {
            Ok(Some(holders)) => holders_json(&holders),
            Ok(None) => {
                tracing::warn!("holder scan exceeded status time budget; reporting null");
                Value::Null
            }
            Err(err) => {
                tracing::warn!(error = %err, "holder scan failed");
                Value::Null
            }
        };
        #[cfg(not(target_os = "linux"))]
        let holders = Value::Null;
        #[cfg(target_os = "linux")]
        let (backend, mount, watch_dirs) = match self.fuse_state() {
            None => ("watcher", json!(null), None),
            Some(state) => (
                "fuse",
                json!({
                    "mounted": state.handle.is_some(),
                    "unmounting": state.handle.is_none(),
                    "root": root.display().to_string(),
                    "backing_ino": state.backing_ino,
                }),
                None,
            ),
        };
        #[cfg(windows)]
        let (backend, mount, watch_dirs) = match self.winfsp_state() {
            None => ("watcher", json!(null), None),
            Some(state) => (
                "winfsp",
                json!({
                    "mounted": state.handle.is_some(),
                    "topology": state.topology_name(),
                    "backing_root": state.backing_root.display().to_string(),
                    "mount_root": state.mount_root.display().to_string(),
                    "mount_id": state.mount_id,
                    "bypass_watcher": true,
                    "read_proof": "conservative",
                }),
                None,
            ),
        };
        #[cfg(not(any(target_os = "linux", windows)))]
        let (backend, mount, watch_dirs) = ("watcher", json!(null), None);
        let watch_dirs = if backend == "watcher" || backend == "winfsp" {
            self.watcher_watch_count()
        } else {
            watch_dirs
        };
        let stats = self.stats();
        if params.compact.unwrap_or(false) {
            let active_views_count = crate::view_mgr::active_views(self.store().records()).len();
            let dirty_buffers_count = self.dirty_buffers.all_entries().len();
            return Ok(json!({
                "root": root_json(&root),
                "compact": true,
                "enrolled": true,
                "backend": backend,
                "daemon_running": true,
                "watching": paths.len(),
                "last_lsn": timeline.last_lsn(),
                "open_conflicts": conflicts,
                "dirty_buffers_count": dirty_buffers_count,
                "active_views_count": active_views_count,
                "commit_uncertain": stats.commit_uncertain,
                "doctor_checked": false,
                "integrity": "unchecked",
            }));
        }
        Ok(json!({
            "root": root_json(&root),
            "backend": backend,
            "enrolled": true,
            "watching": paths.len(),
            "watch_dirs": watch_dirs,
            "last_lsn": timeline.last_lsn(),
            "next_lsn": self.store().next_lsn(),
            "chapters": timeline.chapters().len(),
            "branches": timeline.branches().len(),
            "open_conflicts": conflicts,
            "open_conflicts_detail": open_conflicts_detail,
            "secret_warnings": stats
                .secret_warnings
                .iter()
                .map(|w| w.to_json())
                .collect::<Vec<_>>(),
            "git": self.git.status_json(&root, self.store().records()),
            "dirty_buffers": self.dirty_buffers.all_entries(),
            "mount": mount,
            "holders": holders,
            "capture": {
                "commits": stats.commits,
                "last_commit_lsn": stats.last_commit_lsn,
                "events_processed": stats.events_processed,
                "events_deferred": stats.events_deferred,
                "uncertain_provenance": stats.uncertain_provenance,
                "bytes_captured": stats.bytes_captured,
                "commit_uncertain": stats.commit_uncertain,
            },
            "pending": {
                "events": self.pending.len(),
                "described": self.pending.describe(),
            },
            "daemon": {
                "pid": std::process::id(),
                "uptime_s": self.started().elapsed().as_secs(),
                "single_writer": true,
            },
        }))
    }

    // -- log ------------------------------------------------------------------

    /// Real durable records: every Sheet, DirOp, Chapter, and Branch in the
    /// store, newest first, optionally path-filtered and limited.
    fn method_log(&self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: LogParams = parse_params(params)?;
        let limit = params.limit.unwrap_or(DEFAULT_LOG_LIMIT).min(MAX_LOG_LIMIT);
        let follow = params.follow.unwrap_or(false);
        let filter = match params.path.as_deref() {
            Some(path) => Some(
                RelPath::new(path)
                    .map_err(|err| invalid_params(format!("invalid log path: {err}"), None))?,
            ),
            None => None,
        };
        let timeline = self.store().timeline();
        let paths = timeline
            .path_state(0)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let dir_mask = timeline
            .dir_mask(0)
            .map_err(|err| internal(format!("dir mask unavailable: {err}")))?;
        let actors = timeline.actors();

        // When `--follow` is requested with a path filter, track all FileIds
        // that currently or historically occupied that path/prefix.
        let followed_files: Option<std::collections::BTreeSet<FileId>> = if follow {
            filter.as_ref().map(|f| {
                let mut set = std::collections::BTreeSet::new();
                for (fid, entry) in paths.iter() {
                    if entry.path.starts_with(f) {
                        set.insert(fid);
                    }
                }
                for op in timeline.dir_log().ops() {
                    let matches = match &op.kind {
                        DirOpKind::Link { path, .. } => path.starts_with(f),
                        DirOpKind::Move { from, to } => from.starts_with(f) || to.starts_with(f),
                        DirOpKind::Unlink => false,
                    };
                    if matches {
                        set.insert(op.file_id);
                    }
                }
                set
            })
        } else {
            None
        };

        let mut entries: Vec<Value> = Vec::new();
        for file in timeline.file_ids() {
            let path = paths.path_of(file).map(|path| path.as_str().to_owned());
            let live_mask = timeline.mask(0, file).unwrap_or_default();
            let Some(dag) = timeline.file_dag(file) else {
                continue;
            };
            for sheet in dag.iter() {
                entries.push(json!({
                    "lsn": sheet.id,
                    "kind": "sheet",
                    "file_id": file,
                    "path": path,
                    "on": live_mask.contains(sheet.id),
                    "actor": actors.name(sheet.actor),
                    "timestamp_ns": sheet.timestamp_ns,
                    "op_group": timeline.op_group_of(sheet.id).or(sheet.op_group),
                    "flags": {
                        "stale_write": sheet.flags.contains(SheetFlags::STALE_WRITE),
                        "conflict": sheet.flags.contains(SheetFlags::CONFLICT),
                    },
                    "content_kind": views::content_kind_name(&sheet.payload),
                    "size": views::sheet_size(sheet),
                    "diff_stats": views::sheet_diff_stats(sheet),
                }));
            }
        }
        for op in timeline.dir_log().ops() {
            entries.push(json!({
                "lsn": op.id,
                "kind": "dirop",
                "file_id": op.file_id,
                "path": views::dirop_path(op),
                "op": views::dirop_kind_name(op),
                "on": dir_mask.contains(op.id),
            }));
        }
        for chapter in timeline.chapters() {
            entries.push(json!({
                "lsn": chapter.lsn,
                "kind": "chapter",
                "id": chapter.id,
                "view": chapter.view_id,
                "label": chapter.label,
                "scope": views::scope_json(&chapter.scope, actors),
                "pinned": chapter.pinned,
            }));
        }
        for (name, branch) in timeline.branches() {
            entries.push(json!({
                "lsn": branch.at,
                "kind": "branch",
                "name": name,
                "view": branch.view,
                "files": branch.masks.len(),
            }));
        }
        for frame in crate::git_interop::commit_frames(self.store().records()) {
            entries.push(json!({
                "lsn": frame.lsn,
                "kind": "commit_frame",
                "sha": frame.sha,
                "start_lsn": frame.start_lsn,
                "end_lsn": frame.end_lsn,
                "git_branch": frame.branch,
                "message": frame.message,
                "amended": frame.amended,
            }));
        }
        // Newest first.
        entries.sort_by_key(|entry| entry["lsn"].as_u64().unwrap_or(0));
        entries.reverse();
        if let Some(ref req_branch) = params.git_branch {
            let frames = crate::git_interop::commit_frames(self.store().records());
            let spans: Vec<(Lsn, Lsn)> = frames
                .iter()
                .filter(|f| f.branch.as_deref() == Some(req_branch.as_str()))
                .map(|f| (f.start_lsn, f.end_lsn.max(f.lsn)))
                .collect();
            entries.retain(|entry| {
                if entry["git_branch"].as_str() == Some(req_branch.as_str()) {
                    return true;
                }
                let lsn = entry["lsn"].as_u64().unwrap_or(0);
                spans.iter().any(|&(s, e)| lsn >= s && lsn <= e)
            });
        }
        if let Some(ref set) = followed_files {
            entries.retain(|entry| {
                entry["file_id"]
                    .as_u64()
                    .is_some_and(|fid| set.contains(&fid))
            });
        } else if let Some(filter) = &filter {
            let prefix = filter.as_str();
            entries.retain(|entry| {
                entry["path"]
                    .as_str()
                    .is_some_and(|path| path == prefix || path.starts_with(&format!("{prefix}/")))
            });
        }
        let total = entries.len();
        entries.truncate(limit);
        Ok(json!({
            "root": root_json(self.root()),
            "entries": entries,
            "total": total,
            "truncated": total > entries.len(),
        }))
    }

    // -- diff -----------------------------------------------------------------

    /// Real before/after projections at two timeline refs (default: genesis -> live),
    /// with unified diffs for changed UTF-8 text files.
    fn method_diff(&self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: DiffParams = parse_params(params)?;
        if let Some(sheet_id) = params.sheet {
            return self.diff_sheet(sheet_id);
        }
        let timeline = self.store().timeline();
        let records = self.store().records();
        let now = refs::now_ns();
        let to = match &params.to {
            Some(val) => refs::resolve_json_ref(val, timeline, records, now)
                .map_err(|err| invalid_params(err.to_string(), None))?
                .lsn,
            None => timeline.last_lsn(),
        };
        let from = match &params.from {
            Some(val) => refs::resolve_json_ref(val, timeline, records, now)
                .map_err(|err| invalid_params(err.to_string(), None))?
                .lsn,
            None => 0,
        };
        if from > to {
            return Err(invalid_params(
                "diff from must not exceed to",
                Some(json!({"from": from, "to": to})),
            ));
        }
        let filter = match params.path.as_deref() {
            Some(path) => Some(
                RelPath::new(path)
                    .map_err(|err| invalid_params(format!("invalid diff path: {err}"), None))?,
            ),
            None => None,
        };
        let from_paths = timeline
            .path_state_at(0, from)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let to_paths = timeline
            .path_state_at(0, to)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let mut files = Vec::new();
        let mut text_budget: i64 = MAX_DIFF_TEXT_BYTES as i64;
        let mut diff_budget: i64 = MAX_DIFF_TEXT_BYTES as i64;
        let mut truncated = false;
        for file in timeline.file_ids() {
            if files.len() >= MAX_DIFF_FILES {
                truncated = true;
                break;
            }
            let from_path = from_paths.path_of(file);
            let to_path = to_paths.path_of(file);
            let before = if from_path.is_none() {
                None
            } else {
                self.project_at(file, from)?
            };
            let after = if to_path.is_none() {
                None
            } else {
                self.project_at(file, to)?
            };
            if before.is_none() && after.is_none() {
                continue;
            }
            let display = to_path.or(from_path);
            let path_str = display.map(|path| path.as_str());
            if let Some(filter) = &filter {
                let under = display.is_some_and(|path| path.starts_with(filter));
                if !under {
                    continue;
                }
            }
            let changed = before != after || from_path != to_path;
            let unified = if changed {
                let display_path = path_str.unwrap_or("<unlinked>");
                views::unified_diff(display_path, before.as_ref(), after.as_ref(), &mut diff_budget)
            } else {
                None
            };
            files.push(json!({
                "path": path_str.map(|p| json!(p)).unwrap_or(Value::Null),
                "file_id": file,
                "changed": changed,
                "before": views::image_json(before.as_ref(), &mut text_budget),
                "after": views::image_json(after.as_ref(), &mut text_budget),
                "unified_diff": unified,
            }));
        }
        Ok(json!({
            "root": root_json(self.root()),
            "from": from,
            "to": to,
            "files": files,
            "truncated": truncated,
        }))
    }

    /// Projects the exact before (`sheet.parents`) and after (`sheet.parents ∪ {sheet_id}`)
    /// images of a single Sheet — works identically for live, undone (`[OFF]`),
    /// multi-file-transaction, and dropped-View Sheets.
    fn diff_sheet(&self, sheet_id: u64) -> Result<Value, sheaf_protocol::RpcError> {
        let timeline = self.store().timeline();
        let paths = timeline
            .path_state(0)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let mut found: Option<(FileId, &sheaf_core::sheet::Sheet)> = None;
        for file in timeline.file_ids() {
            if let Some(dag) = timeline.file_dag(file) {
                if let Some(sheet) = dag.get(sheet_id) {
                    found = Some((file, sheet));
                    break;
                }
            }
        }
        let Some((file, sheet)) = found else {
            return Err(invalid_params(format!("unknown sheet {sheet_id}"), None));
        };
        if timeline.file_dag(file).is_none() {
            return Err(internal(format!("file {file} missing dag")));
        }
        let before_mask = sheet.parents.clone();
        let mut after_mask = sheet.parents.clone();
        after_mask.insert(sheet.id);

        let before = if before_mask.is_empty() {
            None
        } else {
            Some(
                timeline
                    .resolve_mask(file, &before_mask, self.store().blobs())
                    .map_err(|err| internal(format!("projection failed: {err}")))?,
            )
        };
        let after = Some(
            timeline
                .resolve_mask(file, &after_mask, self.store().blobs())
                .map_err(|err| internal(format!("projection failed: {err}")))?,
        );
        let path_str = paths.path_of(file).map(|p| p.as_str());
        let changed = before != after;
        let mut text_budget: i64 = MAX_DIFF_TEXT_BYTES as i64;
        let mut diff_budget: i64 = MAX_DIFF_TEXT_BYTES as i64;
        let unified = if changed {
            let display_path = path_str.unwrap_or("<unlinked>");
            views::unified_diff(display_path, before.as_ref(), after.as_ref(), &mut diff_budget)
        } else {
            None
        };
        let from_lsn = before_mask.max().unwrap_or(0);
        Ok(json!({
            "root": root_json(self.root()),
            "from": from_lsn,
            "to": sheet.id,
            "files": [{
                "path": path_str.map(|p| json!(p)).unwrap_or(Value::Null),
                "file_id": file,
                "changed": changed,
                "before": views::image_json(before.as_ref(), &mut text_budget),
                "after": views::image_json(after.as_ref(), &mut text_budget),
                "unified_diff": unified,
            }],
            "truncated": false,
        }))
    }

    /// The projection of `file` at `lsn` (empty mask -> absent).
    fn project_at(
        &self,
        file: FileId,
        lsn: Lsn,
    ) -> Result<Option<Resolved>, sheaf_protocol::RpcError> {
        let timeline = self.store().timeline();
        let mask = timeline
            .mask_at(0, file, lsn)
            .map_err(|err| internal(format!("mask history unavailable: {err}")))?;
        if mask.is_empty() {
            return Ok(None);
        }
        if timeline.file_dag(file).is_none() {
            return Ok(None);
        }
        let resolved = timeline
            .resolve_mask(file, &mask, self.store().blobs())
            .map_err(|err| sheaf_protocol::RpcError {
                code: codes::INTERNAL.to_owned(),
                message: format!("projection failed: {err}"),
                data: None,
            })?;
        Ok(Some(resolved))
    }

    // -- doctor ---------------------------------------------------------------

    /// Integrity from the store's read-only sweep (§6.1), plus the
    /// preserved orphan staging archives (§3.9). A failed orphan scan is
    /// never hidden: an error problem entry and `clean` false.
    fn method_doctor(&self) -> Result<Value, sheaf_protocol::RpcError> {
        // The store's own read-only sweep (the store's fs and WAL options).
        let report = self.store().doctor();
        let (orphans, orphan_error) = match self.store().orphan_archives() {
            Ok(orphans) => (orphans, None),
            Err(err) => (Vec::new(), Some(err)),
        };
        let mut value = views::doctor_json(self.root(), &report, &orphans);
        if let Some(err) = orphan_error {
            value["clean"] = json!(false);
            value["problems"]
                .as_array_mut()
                .expect("problems is always an array")
                .push(views::orphan_archives_problem(&err));
        }
        Ok(value)
    }

    // -- recover ----------------------------------------------------------------

    /// Read/export only: ring bytes by path, or staging artifacts by txn.
    /// The daemon never overwrites anything.
    fn method_recover(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: RecoverParams = parse_params(params)?;
        match (params.path, params.txn) {
            (Some(path), _) => self.recover_ring(&path),
            (None, Some(txn)) => self.recover_txn(txn),
            (None, None) => Err(invalid_params(
                "recover requires a path or a txn",
                None,
            )),
        }
    }

    fn recover_ring(&mut self, path: &str) -> Result<Value, sheaf_protocol::RpcError> {
        let rel_path = RelPath::new(path)
            .map_err(|err| invalid_params(format!("invalid recover path: {err}"), None))?;
        let rel = Path::new(rel_path.as_str());
        // Watcher mode: the active backend's ring. FUSE mode: open the ring
        // directory directly (the mount has no handle-level ring access yet).
        #[cfg(target_os = "linux")]
        let fuse = self.fuse_state().is_some();
        #[cfg(not(target_os = "linux"))]
        let fuse = false;
        #[cfg(target_os = "linux")]
        let bytes = if !fuse {
            let Some(ring) = self.watcher_ring_mut() else {
                return Err(internal("watcher backend unavailable".to_owned()));
            };
            ring.get(rel)
                .map_err(|err| io_error_to_rpc("recovery ring read failed", err))?
        } else {
            // Read-only fallback: the static peek — no constructor with
            // default limits, no index rebuild/eviction during a read. A
            // missing ring/entry is None; a damaged entry is an explicit
            // error.
            let ring_dir = self
                .store()
                .sheaf_dir()
                .join("volatile")
                .join("ring");
            RecoveryRing::peek(&ring_dir, rel)
                .map_err(|err| io_error_to_rpc("recovery ring read failed", err))?
        };
        #[cfg(not(target_os = "linux"))]
        let bytes = {
            let _ = fuse;
            let Some(ring) = self.watcher_ring_mut() else {
                return Err(internal("watcher backend unavailable".to_owned()));
            };
            ring.get(rel)
                .map_err(|err| io_error_to_rpc("recovery ring read failed", err))?
        };
        match bytes {
            Some(bytes) => Ok(json!({
                "root": root_json(self.root()),
                "path": path,
                "source": "volatile_ring",
                "size": bytes.len(),
                "hash": bytes_hash(&bytes),
                "text": views::inline_text(&bytes),
            })),
            None => Err(sheaf_protocol::RpcError {
                code: codes::NOT_RETAINED.to_owned(),
                message: format!("{path} is not retained by the recovery ring"),
                data: None,
            }),
        }
    }

    fn recover_txn(&self, txn: u64) -> Result<Value, sheaf_protocol::RpcError> {
        let staging = self.root().join(format!(".sheaf-txn-{txn}"));
        if staging.exists() {
            let mut artifacts = Vec::new();
            let mut truncated = false;
            views::walk_staging(&staging, Path::new(""), 0, &mut artifacts, &mut truncated);
            return Ok(json!({
                "root": root_json(self.root()),
                "txn": txn,
                "found": true,
                "source": "staging",
                "artifacts": artifacts,
                "truncated": truncated,
            }));
        }
        // No live staging for this txn: the bytes may live in a preserved
        // orphan archive (§3.9). Read-only — never modified.
        let archives = self
            .store()
            .orphan_archives()
            .map_err(|err| internal(format!("orphan archive scan failed: {err}")))?;
        let mut found = Vec::new();
        for archive in &archives {
            if archive.manifest.txn != txn {
                continue;
            }
            let mut artifacts = Vec::new();
            let mut truncated = false;
            views::walk_staging(&archive.dir, Path::new(""), 0, &mut artifacts, &mut truncated);
            found.push(json!({
                "dir": archive.dir.display().to_string(),
                "artifacts": artifacts,
                "truncated": truncated,
            }));
        }
        if found.is_empty() {
            return Ok(json!({
                "root": root_json(self.root()),
                "txn": txn,
                "found": false,
                "artifacts": [],
                "note": "no staging artifacts for this transaction",
            }));
        }
        Ok(json!({
            "root": root_json(self.root()),
            "txn": txn,
            "found": true,
            "source": "orphan_archive",
            "archives": found,
        }))
    }

    // -- chapter ----------------------------------------------------------------

    /// Stamps a Chapter boundary; persisted as a durable Chapter record.
    fn method_chapter(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: ChapterParams = parse_params(params)?;
        if params.label.trim().is_empty() {
            return Err(invalid_params("chapter label must not be empty", None));
        }
        self.mutation_barrier()?;
        let scope = match params.scope.as_deref() {
            None | Some("all") => ActorScope::All,
            Some(s) if s.starts_with("actor:") => {
                let name = &s["actor:".len()..];
                if name.is_empty() {
                    return Err(invalid_params("actor scope name must not be empty", None));
                }
                let id = self.store_mut().intern_actor(name).map_err(store_error_to_rpc)?;
                ActorScope::Actor(id)
            }
            Some(s) if s.starts_with("session:") => {
                let key = &s["session:".len()..];
                if key.is_empty() {
                    return Err(invalid_params("session scope key must not be empty", None));
                }
                ActorScope::Session(SessionKey(key.to_owned()))
            }
            Some(other) => {
                return Err(invalid_params(
                    format!("invalid chapter scope {other:?}; expected \"all\", \"actor:<name>\", or \"session:<key>\""),
                    None,
                ));
            }
        };
        let pinned = params.pinned.unwrap_or(false);
        let chapter = self
            .store_mut()
            .stamp_chapter_opts(0, &params.label, scope, pinned)
            .map_err(store_error_to_rpc)?;
        let scope_val = views::scope_json(&chapter.scope, self.store().timeline().actors());
        Ok(json!({
            "root": root_json(self.root()),
            "chapter": {
                "id": chapter.id,
                "lsn": chapter.lsn,
                "label": chapter.label,
                "scope": scope_val,
                "pinned": chapter.pinned,
            },
        }))
    }

    // -- register_session ------------------------------------------------------

    /// Registers an agent/client session with its actor identity (§4.6, §7).
    fn method_register_session(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: RegisterSessionParams = parse_params(params)?;
        if params.session.trim().is_empty() || params.actor.trim().is_empty() {
            return Err(invalid_params(
                "register_session requires non-empty session and actor",
                None,
            ));
        }
        let actor_id = self
            .store_mut()
            .intern_actor(&params.actor)
            .map_err(store_error_to_rpc)?;
        self.store_mut()
            .register_session(SessionKey(params.session.clone()), actor_id);
        Ok(json!({
            "root": root_json(self.root()),
            "session": params.session,
            "actor": params.actor,
            "actor_id": actor_id,
        }))
    }

    /// §4.7: editor integrations report their currently unsaved buffers so
    /// undo/redo/rewind can surface a `DirtyBuffer` hazard before clobbering.
    fn method_dirty_buffers(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: DirtyBuffersParams = parse_params(params)?;
        if params.session.trim().is_empty() {
            return Err(invalid_params("dirty_buffers requires non-empty session", None));
        }
        let mut set = std::collections::BTreeSet::new();
        for raw in &params.paths {
            if let Ok(rel) = RelPath::new(raw) {
                set.insert(rel);
            }
        }
        let count = self.dirty_buffers.set_session(params.session.clone(), set);
        Ok(json!({
            "root": root_json(self.root()),
            "session": params.session,
            "dirty_count": count,
        }))
    }

    /// §4.8: pre-save editor buffer capture (`put`, `list`, `get`, `clear`),
    /// stored under `.sheaf/volatile/drafts/` without touching WAL masks.
    fn method_draft(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: DraftParams = parse_params(params)?;
        let root = self.root().to_path_buf();
        match params.action.as_str() {
            "put" => {
                let session = params
                    .session
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("draft put requires non-empty session", None))?;
                let path_str = params
                    .path
                    .as_deref()
                    .ok_or_else(|| invalid_params("draft put requires path", None))?;
                let rel = RelPath::new(path_str)
                    .map_err(|err| invalid_params(format!("invalid draft path: {err}"), None))?;
                let text = params
                    .text
                    .ok_or_else(|| invalid_params("draft put requires text", None))?;
                let summary = crate::editor::put_draft(
                    self.store_fs(),
                    &root,
                    session,
                    &rel,
                    text,
                    params.version,
                    crate::capture::now_ns(),
                )
                .map_err(|err| io_error_to_rpc("draft put failed", err))?;
                Ok(json!({
                    "root": root_json(&root),
                    "draft": summary,
                }))
            }
            "list" => {
                let filter_path = match params.path.as_deref() {
                    Some(p) => Some(
                        RelPath::new(p)
                            .map_err(|err| invalid_params(format!("invalid draft path: {err}"), None))?,
                    ),
                    None => None,
                };
                let drafts = crate::editor::list_drafts(
                    self.store_fs(),
                    &root,
                    filter_path.as_ref(),
                    params.session.as_deref(),
                )
                .map_err(|err| io_error_to_rpc("draft list failed", err))?;
                Ok(json!({
                    "root": root_json(&root),
                    "drafts": drafts,
                }))
            }
            "get" => {
                let path_str = params
                    .path
                    .as_deref()
                    .ok_or_else(|| invalid_params("draft get requires path", None))?;
                let rel = RelPath::new(path_str)
                    .map_err(|err| invalid_params(format!("invalid draft path: {err}"), None))?;
                let detail = crate::editor::get_draft(
                    self.store_fs(),
                    &root,
                    &rel,
                    params.session.as_deref(),
                    params.index.unwrap_or(0),
                )
                .map_err(|err| io_error_to_rpc("draft get failed", err))?;
                Ok(json!({
                    "root": root_json(&root),
                    "draft": detail,
                }))
            }
            "clear" => {
                let session = params
                    .session
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("draft clear requires non-empty session", None))?;
                let filter_path = match params.path.as_deref() {
                    Some(p) => Some(
                        RelPath::new(p)
                            .map_err(|err| invalid_params(format!("invalid draft path: {err}"), None))?,
                    ),
                    None => None,
                };
                let removed = crate::editor::clear_drafts(
                    self.store_fs(),
                    &root,
                    session,
                    filter_path.as_ref(),
                )
                .map_err(|err| io_error_to_rpc("draft clear failed", err))?;
                Ok(json!({
                    "root": root_json(&root),
                    "removed": removed,
                }))
            }
            other => Err(invalid_params(
                format!("unknown draft action {other:?}; expected put, list, get, or clear"),
                None,
            )),
        }
    }

    fn check_dirty_buffer_hazards(
        &self,
        planned: &sheaf_core::timeline::Planned,
        force: bool,
    ) -> Result<(), sheaf_protocol::RpcError> {
        if force || self.dirty_buffers.is_empty() {
            return Ok(());
        }
        let affected: Vec<&RelPath> = planned
            .plan
            .writes
            .iter()
            .map(|w| &w.path)
            .collect();
        let hazards = self.dirty_buffers.conflicts_for(affected);
        if hazards.is_empty() {
            return Ok(());
        }
        let paths: Vec<&str> = hazards.iter().map(|h| h.path.as_str()).collect();
        Err(sheaf_protocol::RpcError {
            code: codes::REJECTED.to_owned(),
            message: format!(
                "refused: unsaved dirty editor buffer(s) on {} (save or pass force)",
                paths.join(", ")
            ),
            data: Some(json!({ "hazards": hazards })),
        })
    }

    // -- undo / redo ---------------------------------------------------------------

    fn method_toggle(
        &mut self,
        params: &Value,
        undo: bool,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        let params: ToggleParams = parse_params(params)?;
        let target = build_target(&params)?;
        let path_prefix = match params.path.as_deref() {
            Some(path) => Some(
                RelPath::new(path)
                    .map_err(|err| invalid_params(format!("invalid path: {err}"), None))?,
            ),
            None => None,
        };
        let dry_run = params.dry_run.unwrap_or(false);
        if !dry_run {
            self.mutation_barrier()?;
        }
        let caller_actor = self.resolve_caller_actor(
            params.caller_actor.as_deref(),
            params.session.as_deref(),
        );
        let enforce = params.enforce_agent_policy.unwrap_or(false);
        let ctx = self
            .store()
            .plan_ctx()
            .with_timestamp(crate::capture::now_ns())
            .with_force(params.force.unwrap_or(false));
        let timeline = self.store().timeline();
        let planned = match (undo, path_prefix.as_ref()) {
            (true, None) => timeline.plan_undo(0, &target, &ctx),
            (true, Some(prefix)) => timeline.plan_undo_path(0, &target, prefix, &ctx),
            (false, None) => timeline.plan_redo(0, &target, &ctx),
            (false, Some(prefix)) => timeline.plan_redo_path(0, &target, prefix, &ctx),
        }
        .map_err(|err| plan_error_to_rpc_with_timeline(err, timeline))?;

        let auth_summary = auth::check_plan_authorization(
            timeline,
            &planned,
            caller_actor.as_deref(),
            &self.store().config().agents.may_undo_actors,
            enforce,
        )?;
        if dry_run {
            let mut val = auth::dry_run_plan_json(
                self.root(),
                timeline,
                &planned,
                &auth_summary.actors_involved,
            );
            let affected: Vec<&RelPath> = planned.plan.writes.iter().map(|w| &w.path).collect();
            val["dirty_buffer_hazards"] = json!(self.dirty_buffers.conflicts_for(affected));
            return Ok(val);
        }
        self.check_dirty_buffer_hazards(&planned, params.force.unwrap_or(false))?;
        let mut resp = self.commit_mutation(
            planned,
            if undo { "nothing to undo" } else { "nothing to redo" },
            true,
        )?;
        resp["actors_involved"] = json!(auth_summary.actors_involved);
        Ok(resp)
    }

    // -- rewind ---------------------------------------------------------------------

    fn method_rewind(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: RewindParams = parse_params(params)?;
        let dry_run = params.dry_run.unwrap_or(false);
        if !dry_run {
            self.mutation_barrier()?;
        }
        let target_lsn = match (&params.target, params.lsn) {
            (Some(val), _) => refs::resolve_json_ref(
                val,
                self.store().timeline(),
                self.store().records(),
                refs::now_ns(),
            )
            .map_err(|err| invalid_params(err.to_string(), None))?
            .lsn,
            (None, Some(lsn)) => lsn,
            (None, None) => {
                return Err(invalid_params(
                    "rewind requires `target` or `lsn`",
                    None,
                ));
            }
        };
        let caller_actor = self.resolve_caller_actor(
            params.caller_actor.as_deref(),
            params.session.as_deref(),
        );
        let enforce = params.enforce_agent_policy.unwrap_or(false);
        let ctx = self
            .store()
            .plan_ctx()
            .with_timestamp(crate::capture::now_ns())
            .with_force(params.replace_untracked.unwrap_or(false));
        let timeline = self.store().timeline();
        let planned = match params.path.as_deref() {
            None => timeline
                .plan_rewind(0, target_lsn, &ctx)
                .map_err(|err| plan_error_to_rpc_with_timeline(err, timeline))?,
            Some(prefix) => {
                let prefix_rel = RelPath::new(prefix)
                    .map_err(|err| invalid_params(format!("invalid rewind path: {err}"), None))?;
                let paths_now = timeline
                    .path_state(0)
                    .map_err(|err| internal(format!("path state unavailable: {err}")))?;
                let dir_at_lsn = timeline
                    .dir_mask_at(0, target_lsn)
                    .map_err(|err| internal(format!("dir history unavailable: {err}")))?;
                let paths_at_lsn = timeline
                    .dir_log()
                    .path_state(&dir_at_lsn)
                    .map_err(|err| internal(format!("path history unavailable: {err}")))?;
                let mut scoped: Vec<RelPath> = Vec::new();
                for (_, entry) in paths_now.iter() {
                    if entry.path.starts_with(&prefix_rel) {
                        scoped.push(entry.path.clone());
                    }
                }
                for (_, entry) in paths_at_lsn.iter() {
                    if entry.path.starts_with(&prefix_rel) && !scoped.contains(&entry.path) {
                        scoped.push(entry.path.clone());
                    }
                }
                timeline
                    .plan_rewind_paths(0, target_lsn, &scoped, &ctx)
                    .map_err(|err| plan_error_to_rpc_with_timeline(err, timeline))?
            }
        };
        let auth_summary = auth::check_plan_authorization(
            timeline,
            &planned,
            caller_actor.as_deref(),
            &self.store().config().agents.may_undo_actors,
            enforce,
        )?;
        if dry_run {
            let mut val = auth::dry_run_plan_json(
                self.root(),
                timeline,
                &planned,
                &auth_summary.actors_involved,
            );
            let affected: Vec<&RelPath> = planned.plan.writes.iter().map(|w| &w.path).collect();
            val["dirty_buffer_hazards"] = json!(self.dirty_buffers.conflicts_for(affected));
            return Ok(val);
        }
        self.check_dirty_buffer_hazards(
            &planned,
            params.force.unwrap_or(false) || params.replace_untracked.unwrap_or(false),
        )?;
        let mut resp = self.commit_mutation(planned, "already at the requested state", true)?;
        resp["target_lsn"] = json!(target_lsn);
        resp["actors_involved"] = json!(auth_summary.actors_involved);
        Ok(resp)
    }

    // -- compact -------------------------------------------------------------------

    fn method_compact(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: CompactParams = parse_params(params)?;
        let dry_run = params.dry_run.unwrap_or(false);
        let merge_chapters = params.merge_chapters.unwrap_or(false);
        if !dry_run {
            self.mutation_barrier()?;
        }
        let now = refs::now_ns();
        let (from_lsn, to_lsn) = if let Some(ref range) = params.range {
            let (f, t) = refs::resolve_range(
                range,
                self.store().timeline(),
                self.store().records(),
                now,
            )
            .map_err(|err| invalid_params(err.to_string(), None))?;
            (f.lsn, t.lsn)
        } else {
            let from = match &params.from {
                Some(val) => refs::resolve_json_ref(
                    val,
                    self.store().timeline(),
                    self.store().records(),
                    now,
                )
                .map_err(|err| invalid_params(err.to_string(), None))?
                .lsn,
                None => 0,
            };
            let to = match &params.to {
                Some(val) => refs::resolve_json_ref(
                    val,
                    self.store().timeline(),
                    self.store().records(),
                    now,
                )
                .map_err(|err| invalid_params(err.to_string(), None))?
                .lsn,
                None => self.store().timeline().last_lsn(),
            };
            if from > to {
                return Err(invalid_params("compact `from` must not exceed `to`", None));
            }
            (from, to)
        };
        let path_filter = match params.path.as_deref() {
            Some(p) => Some(
                RelPath::new(p)
                    .map_err(|err| invalid_params(format!("invalid compact path: {err}"), None))?,
            ),
            None => None,
        };
        let caller_actor = self.resolve_caller_actor(
            params.caller_actor.as_deref(),
            params.session.as_deref(),
        );
        let enforce = params.enforce_agent_policy.unwrap_or(false);

        let files: Vec<FileId> = self.store().timeline().file_ids().collect();
        let mut results: Vec<Value> = Vec::new();
        let mut compacted_count = 0usize;

        for file in files {
            let path = self
                .store()
                .timeline()
                .path_state(0)
                .ok()
                .and_then(|ps| ps.path_of(file).map(|p| p.clone()));
            if let Some(ref filter) = path_filter {
                if !path.as_ref().is_some_and(|p| p.starts_with(filter)) {
                    continue;
                }
            }
            let members: Mask = {
                let Some(dag) = self.store().timeline().file_dag(file) else {
                    continue;
                };
                dag.iter()
                    .filter(|s| s.id >= from_lsn && s.id <= to_lsn)
                    .map(|s| s.id)
                    .collect()
            };
            if members.len() < 2 {
                continue;
            }
            let ctx = self.store().plan_ctx().with_timestamp(crate::capture::now_ns());
            let timeline = self.store().timeline();
            match timeline.plan_compact_opts(file, &members, merge_chapters, &ctx) {
                Ok(planned) => {
                    let auth_summary = auth::check_plan_authorization(
                        timeline,
                        &planned,
                        caller_actor.as_deref(),
                        &self.store().config().agents.may_undo_actors,
                        enforce,
                    )?;
                    let member_ids: Vec<u64> = members.iter().collect();
                    let result_id = planned.compact.as_ref().map(|c| c.result.id);
                    if !dry_run {
                        self.store_mut()
                            .commit(planned)
                            .map_err(store_error_to_rpc)?;
                        compacted_count += 1;
                    }
                    results.push(json!({
                        "file_id": file,
                        "path": path.as_ref().map(|p| p.as_str()),
                        "members": member_ids,
                        "result_sheet": result_id,
                        "actors_involved": auth_summary.actors_involved,
                        "status": if dry_run { "would_compact" } else { "compacted" },
                    }));
                }
                Err(err) => {
                    results.push(json!({
                        "file_id": file,
                        "path": path.as_ref().map(|p| p.as_str()),
                        "members": members.iter().collect::<Vec<u64>>(),
                        "status": "skipped",
                        "reason": err.to_string(),
                    }));
                }
            }
        }
        Ok(json!({
            "root": root_json(self.root()),
            "dry_run": dry_run,
            "from": from_lsn,
            "to": to_lsn,
            "merge_chapters": merge_chapters,
            "compacted": compacted_count,
            "files": results,
        }))
    }

    // -- gc ------------------------------------------------------------------------

    fn method_gc(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: GcParams = parse_params(params)?;
        let dry_run = params.dry_run.unwrap_or(false);
        if !dry_run {
            self.mutation_barrier()?;
        }
        let report = self
            .store_mut()
            .gc(dry_run, params.horizon_days, refs::now_ns())
            .map_err(store_error_to_rpc)?;
        Ok(views::gc_report_json(self.root(), &report))
    }

    // -- branch --------------------------------------------------------------------

    fn method_branch(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: BranchParams = parse_params(params)?;
        match params.action.as_str() {
            "list" => {
                let branches: Vec<Value> = self
                    .store()
                    .timeline()
                    .branches()
                    .iter()
                    .map(|(name, b)| {
                        json!({
                            "name": name,
                            "view": b.view,
                            "at": b.at,
                            "files": b.masks.len(),
                        })
                    })
                    .collect();
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "list",
                    "branches": branches,
                }))
            }
            "create" => {
                let name = params
                    .name
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("branch create requires a non-empty `name`", None))?;
                self.mutation_barrier()?;
                let at_lsn = match &params.at {
                    Some(val) => Some(
                        refs::resolve_json_ref(
                            val,
                            self.store().timeline(),
                            self.store().records(),
                            refs::now_ns(),
                        )
                        .map_err(|err| invalid_params(err.to_string(), None))?
                        .lsn,
                    ),
                    None => None,
                };
                let branch = self
                    .store_mut()
                    .create_branch(0, name, at_lsn)
                    .map_err(store_error_to_rpc)?;
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "create",
                    "branch": {
                        "name": branch.name,
                        "view": branch.view,
                        "at": branch.at,
                        "files": branch.masks.len(),
                    },
                }))
            }
            "rename" => {
                let from = params
                    .name
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("branch rename requires `name`", None))?;
                let to = params
                    .new_name
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("branch rename requires `new_name`", None))?;
                self.mutation_barrier()?;
                let Some(branch) = self
                    .store_mut()
                    .rename_branch(from, to)
                    .map_err(store_error_to_rpc)?
                else {
                    return Err(invalid_params(format!("unknown branch {from:?}"), None));
                };
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "rename",
                    "from": from,
                    "to": branch.name,
                    "at": branch.at,
                }))
            }
            "delete" => {
                let name = params
                    .name
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("branch delete requires `name`", None))?;
                self.mutation_barrier()?;
                let existed = self
                    .store_mut()
                    .delete_branch(name)
                    .map_err(store_error_to_rpc)?;
                if !existed {
                    return Err(invalid_params(format!("unknown branch {name:?}"), None));
                }
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "delete",
                    "name": name,
                    "deleted": true,
                }))
            }
            other => Err(invalid_params(
                format!("unknown branch action {other:?}; expected list, create, rename, or delete"),
                None,
            )),
        }
    }

    // -- grep ----------------------------------------------------------------------

    fn method_grep(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: GrepParams = parse_params(params)?;
        let query = crate::grep::GrepQuery {
            pattern: params.pattern,
            fixed_strings: params.fixed_strings.unwrap_or(false),
            ignore_case: params.ignore_case.unwrap_or(false),
            undone: params.undone.unwrap_or(false),
            history: params.history.unwrap_or(false),
            chapter: params.chapter,
            actor: params.actor,
            all_views: params.all_views.unwrap_or(false),
            include_conflicts: params.include_conflicts.unwrap_or(false),
            since: params.since,
            path: params.path,
            limit: params.limit,
        };
        let view_names = self.view_name_map();
        let gen_id = self.store().generation().id;
        let root = self.root().to_path_buf();
        let prev_lsn = self.trigram_index.indexed_lsn;
        let mut index = std::mem::take(&mut self.trigram_index);
        let result = crate::grep::execute_grep(
            &root,
            self.store().timeline(),
            self.store().records(),
            self.store().blobs(),
            &mut index,
            gen_id,
            &query,
            &view_names,
        );
        if index.indexed_lsn != prev_lsn {
            let idx_path = root.join(".sheaf").join("derived").join("index").join("trigrams.idx");
            let _ = index.save(&idx_path);
        }
        self.trigram_index = index;
        result.map_err(|msg| invalid_params(msg, None))
    }

    /// Reconstructs ViewId -> name mapping from WAL `ViewSpawn` / `ViewDrop` records.
    pub(crate) fn view_name_map(&self) -> std::collections::BTreeMap<sheaf_core::ids::ViewId, String> {
        let mut map = std::collections::BTreeMap::new();
        map.insert(0, "main".to_owned());
        for entry in self.store().records() {
            match &entry.record {
                sheaf_store::record::Record::ViewSpawn { view, name, .. } => {
                    map.insert(*view, name.clone());
                }
                sheaf_store::record::Record::ViewDrop { view, .. } => {
                    map.remove(view);
                }
                _ => {}
            }
        }
        map
    }

    // -- usage --------------------------------------------------------------------

    fn method_usage(&self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: UsageParams = parse_params(params)?;
        let opts = crate::usage::UsageOptions {
            include_views: params.include_views.unwrap_or(true),
            include_history: params.include_history.unwrap_or(true),
            view: params.view,
        };
        crate::usage::compute_usage_from_store(self.store(), &opts)
            .map_err(|msg| invalid_params(msg, None))
    }

    // -- session_summary ----------------------------------------------------------

    fn method_session_summary(&self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: SessionSummaryParams = parse_params(params)?;
        let _ = (params.caller_actor, params.enforce_agent_policy);
        self.build_session_summary(
            params.session,
            params.include_all_views.unwrap_or(true),
            params.stale_after_s,
        )
    }

    fn build_session_summary(
        &self,
        caller_session: Option<String>,
        include_all_views: bool,
        stale_after_s: Option<u64>,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        let active = crate::view_mgr::active_views(self.store().records());
        let now = crate::capture::now_ns();
        let mut owned_views = Vec::new();
        let mut other_views = Vec::new();
        let mut orphan_candidates_count = 0usize;

        for meta in active.values() {
            let insp = crate::view_mgr::inspect_view_runtime(
                self.store(),
                meta,
                &self.dirty_buffers,
                stale_after_s,
                now,
            );
            if insp.safe_to_reap() {
                orphan_candidates_count += 1;
            }
            let view_json = insp.to_json();
            let is_owned = caller_session
                .as_deref()
                .is_some_and(|s| meta.owner_session.as_deref() == Some(s));
            if is_owned {
                owned_views.push(view_json);
            } else {
                other_views.push(view_json);
            }
        }

        let all_views_list = if include_all_views {
            let mut combined = owned_views.clone();
            combined.extend(other_views.iter().cloned());
            combined
        } else {
            owned_views.clone()
        };

        Ok(json!({
            "root": root_json(self.root()),
            "session": caller_session,
            "owned_count": owned_views.len(),
            "other_views_count": other_views.len(),
            "orphan_candidates_count": orphan_candidates_count,
            "owned_views": owned_views,
            "other_views": if include_all_views { json!(other_views) } else { json!([]) },
            "views": all_views_list,
        }))
    }

    // -- view ----------------------------------------------------------------------

    fn method_view(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: ViewParams = parse_params(params)?;
        let resolved_actor =
            self.resolve_caller_actor(params.caller_actor.as_deref(), params.session.as_deref());
        let caller_actor = resolved_actor
            .clone()
            .unwrap_or_else(|| "human".to_owned());

        match params.action.as_str() {
            "list" => {
                let views = crate::view_mgr::active_views(self.store().records());
                let list: Vec<Value> = views.values().map(|v| v.to_json()).collect();
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "list",
                    "views": list,
                }))
            }
            "session_summary" => self.build_session_summary(
                params.session,
                params.include_all_views.unwrap_or(true),
                params.stale_after_s,
            ),
            "spawn" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view spawn requires `name`", None))?;
                let policy = match params.policy.as_deref() {
                    None => None,
                    Some("temporary") => Some(crate::view_mgr::ViewPolicy::Temporary),
                    Some("persistent") => Some(crate::view_mgr::ViewPolicy::Persistent),
                    Some(other) => {
                        return Err(invalid_params(
                            format!("invalid view policy {other:?}; expected \"temporary\" or \"persistent\""),
                            None,
                        ));
                    }
                };
                self.mutation_barrier()?;
                let opts = crate::view_mgr::SpawnViewOpts {
                    no_git_worktree: params.no_git_worktree.unwrap_or(false),
                    policy,
                    purpose: params.purpose.clone(),
                    owner_session: params.session.clone(),
                    owner_actor: resolved_actor,
                    owner_pid: params.owner_pid,
                };
                let meta = crate::view_mgr::spawn_view(self.store_mut(), name, opts)
                    .map_err(|msg| invalid_params(msg, None))?;
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "spawn",
                    "view": meta.to_json(),
                }))
            }
            "attach_worker" => {
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view attach_worker requires `name`", None))?;
                let worker_id = params
                    .worker_id
                    .as_deref()
                    .ok_or_else(|| invalid_params("view attach_worker requires `worker_id`", None))?;
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                crate::view_mgr::check_ownership_for_finalize(
                    &meta,
                    params.session.as_deref(),
                    params.allow_foreign_owner.unwrap_or(false),
                )?;
                let updated = crate::view_mgr::attach_worker(
                    self.store_mut(),
                    &meta,
                    worker_id,
                    params.worker_session.clone(),
                    params.worker_actor.clone(),
                    params.worker_pid,
                    params.role.clone(),
                )
                .map_err(|msg| invalid_params(msg, None))?;
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "attach_worker",
                    "view": updated.to_json(),
                }))
            }
            "detach_worker" => {
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view detach_worker requires `name`", None))?;
                let worker_id = params
                    .worker_id
                    .as_deref()
                    .ok_or_else(|| invalid_params("view detach_worker requires `worker_id`", None))?;
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                crate::view_mgr::check_ownership_for_finalize(
                    &meta,
                    params.session.as_deref(),
                    params.allow_foreign_owner.unwrap_or(false),
                )?;
                let updated = crate::view_mgr::detach_worker(self.store_mut(), &meta, worker_id)
                    .map_err(|msg| invalid_params(msg, None))?;
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "detach_worker",
                    "view": updated.to_json(),
                }))
            }
            "finish" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view finish requires `name`", None))?;
                let dry_run = params.dry_run.unwrap_or(false);
                if !dry_run {
                    self.mutation_barrier()?;
                }
                let view_id_opt = crate::view_mgr::active_views(self.store().records())
                    .get(name)
                    .map(|m| m.id);
                let dirty = self.dirty_buffers.clone();
                let res = crate::view_mgr::finish_view(
                    self.store_mut(),
                    name,
                    params.session.as_deref(),
                    &caller_actor,
                    &dirty,
                    dry_run,
                    params.force.unwrap_or(false),
                    params.allow_foreign_owner.unwrap_or(false),
                )?;
                if !dry_run {
                    if let Some(vid) = view_id_opt {
                        self.trigram_index.drop_view(vid);
                    }
                }
                Ok(res)
            }
            "abandon" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view abandon requires `name`", None))?;
                let dry_run = params.dry_run.unwrap_or(false);
                if !dry_run {
                    self.mutation_barrier()?;
                }
                let view_id_opt = crate::view_mgr::active_views(self.store().records())
                    .get(name)
                    .map(|m| m.id);
                let dirty = self.dirty_buffers.clone();
                let res = crate::view_mgr::abandon_view(
                    self.store_mut(),
                    name,
                    params.session.as_deref(),
                    &caller_actor,
                    &dirty,
                    dry_run,
                    params.force.unwrap_or(false),
                    params.allow_foreign_owner.unwrap_or(false),
                    params.reason.clone(),
                )?;
                if !dry_run {
                    if let Some(vid) = view_id_opt {
                        self.trigram_index.drop_view(vid);
                    }
                }
                Ok(res)
            }
            "orphans" => Ok(crate::view_mgr::list_orphan_views(
                self.store(),
                &self.dirty_buffers,
                params.stale_after_s,
            )),
            "cleanup" => {
                let dry_run = params.dry_run.unwrap_or(false);
                if !dry_run {
                    if self.stats().commit_uncertain {
                        return Err(store_uncertain_error());
                    }
                    self.mutation_barrier()?;
                }
                let active_before = crate::view_mgr::active_views(self.store().records());
                let dirty = self.dirty_buffers.clone();
                let res = crate::view_mgr::cleanup_orphan_views(
                    self.store_mut(),
                    &dirty,
                    &caller_actor,
                    dry_run,
                    params.stale_after_s,
                    params.names.as_deref(),
                    params.skip_unintegrated.unwrap_or(false),
                )?;
                if !dry_run {
                    let active_after = crate::view_mgr::active_views(self.store().records());
                    for (vname, vmeta) in active_before {
                        if !active_after.contains_key(&vname) {
                            self.trigram_index.drop_view(vmeta.id);
                        }
                    }
                }
                Ok(res)
            }
            "diff" => {
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view diff requires `name`", None))?;
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                let path_filter = match params.path.as_deref() {
                    Some(p) => Some(
                        RelPath::new(p)
                            .map_err(|err| invalid_params(format!("invalid path: {err}"), None))?,
                    ),
                    None => None,
                };
                crate::view_mgr::diff_view(
                    self.store_mut(),
                    &meta,
                    path_filter.as_ref(),
                    &caller_actor,
                )
                .map_err(|msg| internal(msg))
            }
            "exec" => {
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view exec requires `name`", None))?;
                let cmd = params
                    .command
                    .as_deref()
                    .filter(|c| !c.is_empty())
                    .ok_or_else(|| invalid_params("view exec requires non-empty `command`", None))?;
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                let timeout = params
                    .timeout_s
                    .unwrap_or(self.store().config().verify.timeout_s);
                crate::view_mgr::exec_in_view(
                    self.store_mut(),
                    &meta,
                    cmd,
                    timeout,
                    &caller_actor,
                )
                .map_err(|msg| internal(msg))
            }
            "apply" => {
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view apply requires `name`", None))?;
                let dry_run = params.dry_run.unwrap_or(false);
                if !dry_run && self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                if !dry_run {
                    self.mutation_barrier()?;
                }
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                // Sync any edited files in the View directory into its View timeline first.
                crate::view_mgr::sync_view(self.store_mut(), &meta, &caller_actor)
                    .map_err(|msg| internal(msg))?;

                let req = crate::view_mgr::SelectiveApplyRequest {
                    paths: params.paths.clone(),
                    sheets: params.sheets.clone(),
                    op_groups: params.op_groups.clone(),
                    hunks: params.hunks.clone(),
                    plan_token: params.plan_token.clone(),
                };
                let force = params.force.unwrap_or(false);
                let prepared = crate::view_mgr::prepare_view_apply(
                    self.store(),
                    &meta,
                    &req,
                    &caller_actor,
                    dry_run,
                    force,
                )?;

                let enforce = params.enforce_agent_policy.unwrap_or(false);
                let auth_summary = auth::check_plan_authorization_with_extra_sheets(
                    self.store().timeline(),
                    &prepared.planned,
                    &prepared.source_sheet_ids,
                    Some(caller_actor.as_str()),
                    &self.store().config().agents.may_undo_actors,
                    enforce,
                )?;

                if !dry_run {
                    self.check_dirty_buffer_hazards(&prepared.planned, force)?;
                }

                // Run verify hook against the **proposed integrated result** (in a clean scratch
                // copy of `main` with only the selected edits applied) rather than unfiltered View.
                let verify_cfg = self.store().config().verify.clone();
                let run_verify = params.verify.unwrap_or(!verify_cfg.command.trim().is_empty());
                let mut verify_result: Option<crate::view_mgr::VerifyHookResult> = None;
                let mut verify_json = Value::Null;
                if run_verify && !verify_cfg.command.trim().is_empty() {
                    let scratch = crate::view_mgr::materialize_integrated_scratch(
                        self.store(),
                        &prepared.planned,
                    )
                    .map_err(|msg| internal(msg))?;
                    let vres = crate::view_mgr::run_verify_hook(
                        scratch.path(),
                        self.root(),
                        &verify_cfg.command,
                        verify_cfg.timeout_s,
                    )
                    .map_err(|msg| internal(msg))?;
                    verify_json = vres.to_json();
                    if !vres.passed && verify_cfg.on_fail == "revert" && !dry_run {
                        return Err(sheaf_protocol::RpcError {
                            code: codes::REJECTED.to_owned(),
                            message: format!(
                                "verify hook failed on proposed integrated result for view {:?}; apply aborted (on_fail = \"revert\")",
                                meta.name
                            ),
                            data: Some(json!({ "verify": verify_json })),
                        });
                    }
                    verify_result = Some(vres);
                }

                if dry_run {
                    let mut preview = auth::dry_run_plan_json(
                        self.root(),
                        self.store().timeline(),
                        &prepared.planned,
                        &auth_summary.actors_involved,
                    );
                    let affected: Vec<&RelPath> = prepared
                        .planned
                        .plan
                        .writes
                        .iter()
                        .map(|w| &w.path)
                        .collect();
                    preview["view"] = json!(meta.name);
                    preview["selective"] = json!(prepared.is_selective);
                    preview["plan_token"] = json!(prepared.plan_token);
                    preview["resulting_diff"] = json!(prepared.resulting_diff);
                    preview["excluded_edits"] = json!(prepared.excluded_edits);
                    preview["dependencies"] = prepared.dependencies;
                    preview["dirty_buffer_hazards"] =
                        json!(self.dirty_buffers.conflicts_for(affected));
                    if !verify_json.is_null() {
                        preview["verify"] = verify_json;
                    }
                    return Ok(preview);
                }

                if !dry_run && verify_result.is_some() {
                    // Re-sync and re-verify source/destination digests AFTER verification hook
                    // so concurrent edits to the View or main invalidate a stale plan before commit.
                    self.mutation_barrier()?;
                    let cur_meta = crate::view_mgr::active_views(self.store().records())
                        .get(name)
                        .cloned()
                        .ok_or_else(|| sheaf_protocol::RpcError {
                            code: codes::DRIFT.to_owned(),
                            message: format!(
                                "view {name:?} disappeared during verification; apply aborted"
                            ),
                            data: Some(json!({ "stale_plan": true, "drift_side": "source" })),
                        })?;
                    crate::view_mgr::sync_view(self.store_mut(), &cur_meta, &caller_actor)
                        .map_err(|msg| internal(msg))?;
                    crate::view_mgr::verify_prepared_apply_fresh(
                        self.store(),
                        &cur_meta,
                        &prepared,
                    )?;
                    self.check_dirty_buffer_hazards(&prepared.planned, force)?;
                }

                let mut resp = self.commit_mutation(
                    prepared.planned,
                    "view has no changes to apply",
                    true,
                )?;
                let post_disk = crate::view_mgr::inspect_view_disk_state(self.store(), &meta);
                let mut latest_meta = meta.clone();
                if let Some(ref vres) = verify_result {
                    if !prepared.is_selective || post_disk.unintegrated_paths.is_empty() {
                        if let Ok(updated_v) = crate::view_mgr::record_view_verification(
                            self.store_mut(),
                            &latest_meta,
                            vres,
                        ) {
                            latest_meta = updated_v;
                        }
                    }
                }
                if let Ok(updated) =
                    crate::view_mgr::update_view_after_apply(self.store_mut(), &latest_meta)
                {
                    resp["lifecycle_state"] = json!(updated.lifecycle_state.as_str());
                }
                resp["remaining_unintegrated_paths"] = json!(post_disk.unintegrated_paths);
                resp["remaining_unintegrated_sheets"] = json!(post_disk.view_only_sheets);
                resp["view"] = json!(meta.name);
                resp["selective"] = json!(prepared.is_selective);
                resp["plan_token"] = json!(prepared.plan_token);
                resp["resulting_diff"] = json!(prepared.resulting_diff);
                resp["excluded_edits"] = json!(prepared.excluded_edits);
                resp["actors_involved"] = json!(auth_summary.actors_involved);
                if !verify_json.is_null() {
                    resp["verify"] = verify_json;
                }
                Ok(resp)
            }
            "drop" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view drop requires `name`", None))?;
                self.mutation_barrier()?;
                let dirty = self.dirty_buffers.clone();
                let (vid, res) = crate::view_mgr::drop_view_checked(
                    self.store_mut(),
                    name,
                    params.session.as_deref(),
                    &caller_actor,
                    &dirty,
                    params.force.unwrap_or(false),
                    params.allow_foreign_owner.unwrap_or(false),
                )?;
                self.trigram_index.drop_view(vid);
                Ok(res)
            }
            other => Err(invalid_params(
                format!(
                    "unknown view action {other:?}; expected list, spawn, diff, exec, apply, drop, session_summary, attach_worker, detach_worker, finish, abandon, orphans, or cleanup"
                ),
                None,
            )),
        }
    }

    // -- verify --------------------------------------------------------------------

    fn method_verify(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: VerifyParams = parse_params(params)?;
        let cfg = self.store().config().verify.clone();
        let command = params
            .command
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(cfg.command.as_str())
            .to_owned();
        if command.trim().is_empty() {
            return Err(invalid_params(
                "no verify command provided and [verify].command is empty in .sheaf/config.toml",
                None,
            ));
        }
        let timeout_s = params.timeout_s.unwrap_or(cfg.timeout_s);
        let scratch = params.scratch.unwrap_or(false);

        if let Some(ref vname) = params.view {
            self.mutation_barrier()?;
            let views = crate::view_mgr::active_views(self.store().records());
            let meta = views
                .get(vname)
                .cloned()
                .ok_or_else(|| invalid_params(format!("unknown view {vname:?}"), None))?;
            if meta.root.is_dir() {
                crate::view_mgr::sync_view(self.store_mut(), &meta, "human")
                    .map_err(|msg| internal(msg))?;
            }
            let refreshed = crate::view_mgr::active_views(self.store().records())
                .get(vname)
                .cloned()
                .unwrap_or(meta);
            let pre_disk = crate::view_mgr::inspect_view_disk_state(self.store(), &refreshed);
            if let Some(ref scan_err) = pre_disk.disk_scan_error {
                return Err(sheaf_protocol::RpcError {
                    code: codes::IO.to_owned(),
                    message: format!("view {:?} scan failed ({scan_err})", refreshed.name),
                    data: None,
                });
            }
            let res =
                crate::view_mgr::run_verify_hook(&refreshed.root, self.root(), &command, timeout_s)
                    .map_err(|msg| internal(msg))?;
            let post_disk = crate::view_mgr::inspect_view_disk_state(self.store(), &refreshed);
            let current = post_disk.disk_scan_error.is_none()
                && post_disk.pending_capture_paths.is_empty()
                && post_disk.effective_digest == pre_disk.effective_digest;
            if current {
                let _ = crate::view_mgr::record_view_verification(
                    self.store_mut(),
                    &refreshed,
                    &res,
                );
            }
            return Ok(json!({
                "root": root_json(self.root()),
                "mode": "view",
                "view": refreshed.name,
                "frozen": false,
                "current": current,
                "result": res.to_json(),
            }));
        }

        if scratch {
            self.mutation_barrier()?;
            let scratch_name = format!("verify-scratch-{}", crate::capture::now_ns());
            let opts = crate::view_mgr::SpawnViewOpts {
                no_git_worktree: true,
                policy: Some(crate::view_mgr::ViewPolicy::Temporary),
                purpose: Some("verify-scratch".to_owned()),
                ..Default::default()
            };
            let meta = crate::view_mgr::spawn_view(self.store_mut(), &scratch_name, opts)
                .map_err(|msg| internal(msg))?;
            let gen_before = self.store().timeline().last_lsn();
            let res = crate::view_mgr::run_verify_hook(&meta.root, self.root(), &command, timeout_s);
            let _ = crate::view_mgr::drop_view(self.store_mut(), &meta);
            let res = res.map_err(|msg| internal(msg))?;
            let current = self.store().timeline().last_lsn() == gen_before;
            return Ok(json!({
                "root": root_json(self.root()),
                "mode": "scratch",
                "frozen": true,
                "current": current,
                "result": res.to_json(),
            }));
        }

        // Advisory live-worktree verification (§3.6.3).
        let seq_before = self.stats().commits;
        let res = crate::view_mgr::run_verify_hook(self.root(), self.root(), &command, timeout_s)
            .map_err(|msg| internal(msg))?;
        let current = self.stats().commits == seq_before;
        Ok(json!({
            "root": root_json(self.root()),
            "mode": "live_advisory",
            "frozen": false,
            "current": current,
            "result": res.to_json(),
        }))
    }

    // -- commit (Git interop, §5.4) ------------------------------------------------

    fn method_commit(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: CommitParams = parse_params(params)?;
        let dry_run = params.dry_run.unwrap_or(false);
        if !dry_run {
            self.mutation_barrier()?;
        }
        let now = refs::now_ns();
        let frames = crate::git_interop::commit_frames(self.store().records());
        let default_from = frames.last().map(|f| f.end_lsn).unwrap_or(0);
        let default_to = self.store().timeline().last_lsn();

        let (from_lsn, to_lsn) = if let Some(ref range) = params.range {
            let (f, t) = refs::resolve_range(
                range,
                self.store().timeline(),
                self.store().records(),
                now,
            )
            .map_err(|err| invalid_params(err.to_string(), None))?;
            (f.lsn, t.lsn)
        } else {
            let from = match &params.from {
                Some(val) => refs::resolve_json_ref(
                    val,
                    self.store().timeline(),
                    self.store().records(),
                    now,
                )
                .map_err(|err| invalid_params(err.to_string(), None))?
                .lsn,
                None => default_from,
            };
            let to = match &params.to {
                Some(val) => refs::resolve_json_ref(
                    val,
                    self.store().timeline(),
                    self.store().records(),
                    now,
                )
                .map_err(|err| invalid_params(err.to_string(), None))?
                .lsn,
                None => default_to,
            };
            (from, to)
        };
        let git_args = params.git_args.unwrap_or_default();
        let root = self.root().to_path_buf();
        let mut git = std::mem::replace(
            &mut self.git,
            crate::git_interop::GitObserver::open(&root),
        );
        let res = crate::git_interop::run_sheaf_commit(
            self.store_mut(),
            &mut git,
            from_lsn,
            to_lsn,
            &git_args,
            dry_run,
        );
        self.git = git;
        res.map_err(|msg| invalid_params(msg, None))
    }

    // -- purge (Privacy & Data Removal, §8.3) -------------------------------------

    fn method_purge(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: PurgeParams = parse_params(params)?;
        let dry_run = params.dry_run.unwrap_or(false);
        let live = params.live.unwrap_or(false);
        let is_regex = params.regex.unwrap_or(false);
        let delete_quarantine = params.delete_undecodable_quarantine.unwrap_or(false);

        if params.pattern.is_none() && params.sheet.is_none() {
            return Err(invalid_params(
                "purge requires either `pattern` or `sheet`",
                None,
            ));
        }
        if !dry_run {
            self.mutation_barrier()?;
        }

        let compiled_re = if is_regex {
            let pat = params
                .pattern
                .as_deref()
                .ok_or_else(|| invalid_params("`regex: true` requires `pattern`", None))?;
            Some(
                regex::Regex::new(pat)
                    .map_err(|err| invalid_params(format!("invalid purge regex: {err}"), None))?,
            )
        } else {
            None
        };
        let literal_bytes = if !is_regex {
            params.pattern.as_ref().map(|p| p.as_bytes().to_vec())
        } else {
            None
        };

        let opts = sheaf_store::purge::PurgeOptions {
            target_sheet: params.sheet,
            literal_secret: literal_bytes.clone(),
            live,
            dry_run,
            delete_undecodable_quarantine: delete_quarantine,
        };
        let root = self.root().to_path_buf();
        let report = sheaf_store::purge::purge_store(
            Arc::new(sheaf_store::fs::RealFs),
            &root,
            &opts,
            |buf| {
                if let Some(ref re) = compiled_re {
                    crate::privacy::redact_regex_in_place(buf, re)
                } else if let Some(ref lit) = literal_bytes {
                    crate::privacy::redact_literal_in_place(buf, lit)
                } else {
                    0
                }
            },
        )
        .map_err(|msg| invalid_params(msg, None))?;

        if !dry_run {
            self.rebind_store().map_err(daemon_error_to_rpc)?;
        }

        Ok(json!({
            "root": root_json(&root),
            "dry_run": report.dry_run,
            "old_generation": report.old_generation,
            "new_generation": report.new_generation,
            "cut_lsn": report.cut_lsn,
            "redacted_files": report.redacted_files,
            "redacted_sheets": report.redacted_sheets,
            "redacted_blobs": report.redacted_blobs,
            "live_files_matched": report.live_files_matched,
            "live_files_redacted": report.live_files_redacted,
            "ring_files_redacted": report.ring_files_redacted,
            "registered_rule": report.registered_rule,
            "rule_count": report.rule_count,
            "old_generation_deleted": report.old_generation_deleted,
        }))
    }

    fn resolve_caller_actor(
        &self,
        explicit: Option<&str>,
        session: Option<&str>,
    ) -> Option<String> {
        if let Some(actor) = explicit {
            if !actor.trim().is_empty() {
                return Some(actor.to_owned());
            }
        }
        if let Some(session_key) = session {
            if let Some(actor_id) = self
                .store()
                .session_actor(&SessionKey(session_key.to_owned()))
            {
                if let Some(name) = self.store().actor_name(actor_id) {
                    return Some(name.to_owned());
                }
            }
        }
        None
    }

    // -- reconcile --------------------------------------------------------------------

    /// Watcher: full backend reconciliation. FUSE: a synchronous backing-tree
    /// reconcile through the FUSE service (retained backing dirfd) — never a
    /// stub, never just a channel drain.
    fn method_reconcile(&mut self) -> Result<Value, sheaf_protocol::RpcError> {
        #[cfg(target_os = "linux")]
        if self.fuse_state().is_some() {
            let events = self.reconcile_fuse_backing()?;
            self.drain_fuse_sink();
            return Ok(json!({
                "root": root_json(self.root()),
                "backend": "fuse",
                "events": events,
                "pending_events": self.pending.len(),
            }));
        }
        #[cfg(windows)]
        if self.winfsp_state().is_some() {
            let events = self.reconcile_winfsp_full()?;
            return Ok(json!({
                "root": root_json(self.root()),
                "backend": "winfsp",
                "events": events,
                "pending_events": self.pending.len(),
            }));
        }
        let before_events = self.stats().events_processed;
        let before_commits = self.stats().commits;
        self.reconcile_watcher_full()?;
        Ok(json!({
            "root": root_json(self.root()),
            "backend": "watcher",
            "events": self.stats().events_processed - before_events,
            "commits": self.stats().commits - before_commits,
            "pending_events": self.pending.len() + self.watcher_pending_count(),
        }))
    }

    // -- shutdown ---------------------------------------------------------------------

    fn method_shutdown(&mut self) -> Result<Value, sheaf_protocol::RpcError> {
        self.request_shutdown();
        Ok(json!({
            "root": root_json(self.root()),
            "shutting_down": true,
        }))
    }

    // -- discard_pending ------------------------------------------------------------------

    /// Explicit user rejection of retained capture events: the retention
    /// guarantee ends for the discarded oldest `count` events (default: all).
    /// Discarded events were never committed; nothing else is touched.
    fn method_discard_pending(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: DiscardParams = parse_params(params)?;
        let count = params.count.unwrap_or(usize::MAX);
        let discarded = self.pending.discard_oldest(count);
        let events: Vec<Value> = discarded
            .iter()
            .map(|retained| {
                json!({
                    "kind": crate::capture::event_kind(&retained.event),
                    "paths": crate::capture::event_paths(&retained.event),
                    "frozen_image": retained.frozen.is_some(),
                })
            })
            .collect();
        tracing::warn!(
            discarded = discarded.len(),
            remaining = self.pending.len(),
            "pending capture events explicitly discarded by the user"
        );
        Ok(json!({
            "root": root_json(self.root()),
            "discarded": discarded.len(),
            "events": events,
            "remaining": self.pending.len(),
        }))
    }

    // -- up / down ----------------------------------------------------------------------

    #[cfg(not(any(target_os = "linux", windows)))]
    fn method_up(&mut self, _params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        Err(sheaf_protocol::RpcError {
            code: codes::UNSUPPORTED.to_owned(),
            message: "Tier F mount (`up`/`down`) is not supported on this platform".to_owned(),
            data: None,
        })
    }

    #[cfg(not(any(target_os = "linux", windows)))]
    fn method_down(&mut self, _params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        Err(sheaf_protocol::RpcError {
            code: codes::UNSUPPORTED.to_owned(),
            message: "Tier F mount (`up`/`down`) is not supported on this platform".to_owned(),
            data: None,
        })
    }

    #[cfg(windows)]
    fn method_up(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: UpParams = parse_params(params)?;
        let force = params.force.unwrap_or(false);
        let in_place = params.in_place.unwrap_or(false);
        let requested_mount = params.mount.map(PathBuf::from);
        if self.winfsp_state().is_some() {
            return Err(sheaf_protocol::RpcError {
                code: codes::ALREADY_MOUNTED.to_owned(),
                message: "a WinFsp Tier F mount is already active for this root".to_owned(),
                data: Some(json!({"backend": "winfsp"})),
            });
        }
        if let Err(err) = sheaf_capture::winfsp::probe_winfsp() {
            use sheaf_capture::winfsp::WinFspError;
            let code = match err {
                WinFspError::NotInstalled(_) | WinFspError::IncompatibleVersion { .. } => {
                    codes::UNSUPPORTED
                }
                WinFspError::DllLoadFailed(_) | WinFspError::MissingExport(_) => codes::INTERNAL,
            };
            return Err(sheaf_protocol::RpcError {
                code: code.to_owned(),
                message: format!(
                    "{err}. Tier W continues running. Attribution: WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos (https://github.com/winfsp/winfsp)."
                ),
                data: Some(json!({"backend": "watcher", "tier": "W"})),
            });
        }
        let report = self
            .mount_winfsp(requested_mount, in_place, force)
            .map_err(daemon_error_to_rpc)?;
        Ok(json!({
            "root": root_json(self.root()),
            "mounted": true,
            "backend": "winfsp",
            "tier": "F",
            "topology": report.topology,
            "backing_root": report.backing_root.display().to_string(),
            "mount_root": report.mount_root.display().to_string(),
            "mount_id": report.mount_id,
            "watchdog_pid": report.watchdog_pid,
            "bypass_watcher": true,
            "read_proof": "conservative",
        }))
    }

    #[cfg(windows)]
    fn method_down(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: DownParams = parse_params(params)?;
        let lazy = params.lazy.unwrap_or(false);
        if self.winfsp_state().is_none() {
            return Err(sheaf_protocol::RpcError {
                code: codes::NOT_MOUNTED.to_owned(),
                message: "no WinFsp mount is active for this root".to_owned(),
                data: Some(json!({"backend": "watcher"})),
            });
        }
        let report = self.unmount_winfsp().map_err(daemon_error_to_rpc)?;
        Ok(json!({
            "root": root_json(self.root()),
            "unmounted": true,
            "backend": "watcher",
            "topology": report.topology,
            "previous_mount_root": report.previous_mount_root.display().to_string(),
            "lazy": lazy,
        }))
    }

    /// Mounts FUSE (opt-in, §4.2): holder check, mount, marker, watchdog.
    #[cfg(target_os = "linux")]
    fn method_up(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: UpParams = parse_params(params)?;
        if params.mount.is_some() || params.in_place.unwrap_or(false) {
            return Err(invalid_params(
                "`mount` and `in_place` are only applicable to Windows WinFsp Tier F mounts",
                None,
            ));
        }
        let force = params.force.unwrap_or(false);
        if self.fuse_state().is_some() {
            return Err(sheaf_protocol::RpcError {
                code: codes::ALREADY_MOUNTED.to_owned(),
                message: "a FUSE mount is already active for this root".to_owned(),
                data: Some(json!({"backend": "fuse"})),
            });
        }
        let root = self.root().to_path_buf();
        let holders = sheaf_capture::fuse::busy_holders(&root)
            .map_err(|err| io_error_to_rpc("holder scan failed", err))?;
        if !holders.is_empty() && !force {
            return Err(sheaf_protocol::RpcError {
                code: codes::BUSY.to_owned(),
                message: format!(
                    "{} process(es) hold the root open; use force to override",
                    holders.len()
                ),
                data: Some(json!({"holders": holders_json(&holders)})),
            });
        }
        let watchdog_pid = self.mount_fuse(force).map_err(daemon_error_to_rpc)?;
        Ok(json!({
            "root": root_json(&root),
            "mounted": true,
            "backend": "fuse",
            "watchdog_pid": watchdog_pid,
            "holders": holders_json(&holders),
        }))
    }

    /// Unmounts and restores watcher reconciliation.
    ///
    /// The unmount runs on its own thread while the event loop keeps
    /// draining the capture sink, so in-flight FUSE writes can never deadlock
    /// the store thread. A clean completion is reported; otherwise the result
    /// is honestly pending and the loop finishes it.
    #[cfg(target_os = "linux")]
    fn method_down(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: DownParams = parse_params(params)?;
        let lazy = params.lazy.unwrap_or(false);
        let root = self.root().to_path_buf();
        let (handle, done, result_slot) = match self.fuse_state_mut() {
            Some(state) => (
                state.handle.take(),
                state.unmount_done.clone(),
                state.unmount_result.clone(),
            ),
            None => {
                return Err(sheaf_protocol::RpcError {
                    code: codes::NOT_MOUNTED.to_owned(),
                    message: "no FUSE mount is active for this root".to_owned(),
                    data: Some(json!({"backend": "watcher"})),
                });
            }
        };
        let Some(handle) = handle else {
            // Unmount in flight or previously failed: lazy-detach the mount.
            match sheaf_capture::fuse::lazy_unmount(&root) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {} // already detached
                Err(err) => return Err(io_error_to_rpc("lazy unmount failed", err)),
            }
            watchdog::remove_fuse_marker(&root);
            self.restore_watcher().map_err(daemon_error_to_rpc)?;
            return Ok(json!({
                "root": root_json(&root),
                "unmounted": true,
                "backend": "watcher",
                "lazy": true,
                "note": "mount was already unmounting or had failed; lazy-detached",
            }));
        };
        let (thread_done, thread_result) = (Arc::clone(&done), Arc::clone(&result_slot));
        std::thread::spawn(move || {
            let result = handle.unmount(lazy);
            *thread_result.lock().unwrap() = Some(result);
            thread_done.store(true, Ordering::SeqCst);
        });
        let deadline = Instant::now() + Runtime::unmount_grace();
        while Instant::now() < deadline && !done.load(Ordering::SeqCst) {
            self.drain_fuse_sink();
            std::thread::sleep(Duration::from_millis(5));
        }
        if !done.load(Ordering::SeqCst) {
            return Ok(json!({
                "root": root_json(&root),
                "unmounted": false,
                "pending": true,
                "backend": "fuse",
                "lazy": lazy,
                "note": "unmount in progress; the event loop completes it and restores watcher reconciliation",
            }));
        }
        match result_slot.lock().unwrap().take() {
            Some(Ok(())) => {
                watchdog::remove_fuse_marker(&root);
                self.restore_watcher().map_err(daemon_error_to_rpc)?;
                Ok(json!({
                    "root": root_json(&root),
                    "unmounted": true,
                    "backend": "watcher",
                    "lazy": lazy,
                    "holders": json!([]),
                }))
            }
            Some(Err(err)) => Err(io_error_to_rpc("unmount failed", err)),
            None => Ok(json!({
                "root": root_json(&root),
                "unmounted": false,
                "pending": true,
                "backend": "fuse",
                "note": "unmount thread lost its result slot",
            })),
        }
    }

    // -- shared commit path ------------------------------------------------------------

    fn commit_mutation(
        &mut self,
        planned: sheaf_core::timeline::Planned,
        empty_note: &'static str,
        feed_projection: bool,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        // Fatal commit uncertainty: refuse, never retry against a stale
        // next_lsn.
        if self.stats().commit_uncertain {
            return Err(store_uncertain_error());
        }
        if planned.is_empty() {
            return Ok(json!({
                "root": root_json(self.root()),
                "txn": Value::Null,
                "applied": [],
                "skipped": [],
                "drift": [],
                "note": empty_note,
            }));
        }
        match self.store_mut().commit(planned) {
            Ok(report) => {
                {
                    let stats = self.stats_mut();
                    stats.commits += 1;
                    stats.last_commit_lsn = Some(report.txn);
                }
                if feed_projection {
                    // §4.6: after a materialized mutation (undo/redo/rewind),
                    // feed the FUSE mount's projection tracking with the new
                    // committed projection for every affected path
                    // (writer_session = None: a session revision, not a
                    // session save). After the durable commit, feedback
                    // failure is explicit/fail closed — never another hidden
                    // success.
                    self.feed_mutation_projection(&report)?;
                }
                Ok(json!({
                    "root": root_json(self.root()),
                    "txn": report.txn,
                    "applied": report.applied.iter().map(|path| json!(path.as_str())).collect::<Vec<_>>(),
                    "skipped": report.skipped.iter().map(|path| json!(path.as_str())).collect::<Vec<_>>(),
                    "drift": report.drift.iter().map(|drift| drift_json(drift.path.as_str(), drift.observed.as_ref())).collect::<Vec<_>>(),
                }))
            }
            Err(err) => {
                if classify_commit_uncertain(&err) {
                    self.stats_mut().commit_uncertain = true;
                    tracing::error!(
                        error = %err,
                        "mutation commit left the store in an uncertain state; mutations halted under the lock"
                    );
                } else {
                    tracing::warn!(error = %err, "mutation transaction rejected");
                }
                match err {
                    StoreError::Exec(exec_err) => Err(exec_error_to_rpc(exec_err)),
                    other => Err(store_error_to_rpc(other)),
                }
            }
        }
    }

    /// Builds the affected-path list of a committed mutation and feeds the
    /// runtime's §4.6 projection feedback (FUSE mount projection tracking;
    /// writer_session = None — a session revision, not a session save).
    /// Exact typed fingerprints come from the Store's resolved projection;
    /// errors propagate (fail closed after the durable commit — never
    /// another hidden success).
    #[cfg(target_os = "linux")]
    fn feed_mutation_projection(&mut self, report: &ExecReport) -> Result<(), sheaf_protocol::RpcError> {
        let feedback: Vec<(PathBuf, Option<String>)> = report
            .applied
            .iter()
            .chain(report.skipped.iter())
            .map(|path| (PathBuf::from(path.as_str()), None))
            .collect();
        let entries = crate::runtime::projection_entries_for_paths(&feedback, self.store())
            .map_err(daemon_error_to_rpc)?;
        self.note_projection_committed(&entries)
            .map_err(daemon_error_to_rpc)?;
        Ok(())
    }

    #[cfg(windows)]
    fn feed_mutation_projection(&mut self, report: &ExecReport) -> Result<(), sheaf_protocol::RpcError> {
        let mut notify_paths: Vec<PathBuf> = Vec::new();
        let mut feedback: Vec<(PathBuf, Option<String>)> = Vec::new();
        for path in report.applied.iter().chain(report.skipped.iter()) {
            let pb = PathBuf::from(path.as_str());
            feedback.push((pb.clone(), None));
            notify_paths.push(pb);
        }
        for drift in &report.drift {
            notify_paths.push(PathBuf::from(drift.path.as_str()));
        }
        let entries = crate::runtime::projection_entries_for_paths(&feedback, self.store())
            .map_err(daemon_error_to_rpc)?;
        self.note_projection_committed(&entries)
            .map_err(daemon_error_to_rpc)?;
        self.notify_winfsp_backing(&notify_paths);
        Ok(())
    }

    #[cfg(not(any(target_os = "linux", windows)))]
    fn feed_mutation_projection(&mut self, _report: &ExecReport) -> Result<(), sheaf_protocol::RpcError> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Report helpers
// ---------------------------------------------------------------------------

fn internal(detail: String) -> sheaf_protocol::RpcError {
    sheaf_protocol::RpcError {
        code: codes::INTERNAL.to_owned(),
        message: detail,
        data: None,
    }
}

#[cfg(target_os = "linux")]
fn holders_json(holders: &[(u32, String)]) -> Value {
    json!(holders
        .iter()
        .map(|(pid, name)| json!([pid, name]))
        .collect::<Vec<_>>())
}

/// Builds the undo/redo target: exactly one of sheets, chapter, op_group.
fn build_target(params: &ToggleParams) -> Result<Target, sheaf_protocol::RpcError> {
    let mut selectors = 0;
    let mut target = None;
    if let Some(sheets) = &params.sheets {
        if !sheets.is_empty() {
            target = Some(Target::Sheets(sheets.clone()));
            selectors += 1;
        }
    }
    if let Some(label) = &params.chapter {
        target = Some(Target::Chapter {
            label: label.clone(),
            all_actors: params.all_actors.unwrap_or(false),
        });
        selectors += 1;
    }
    if let Some(group) = params.op_group {
        target = Some(Target::OpGroup(group));
        selectors += 1;
    }
    match selectors {
        0 => Err(invalid_params(
            "undo/redo requires one of sheets, chapter, or op_group",
            None,
        )),
        1 => Ok(target.expect("exactly one selector")),
        _ => Err(invalid_params(
            "undo/redo accepts exactly one of sheets, chapter, or op_group",
            None,
        )),
    }
}
