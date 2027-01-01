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
use std::path::Path;
#[cfg(any(target_os = "linux", windows))]
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(target_os = "linux")]
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

#[cfg(target_os = "linux")]
use sheaf_capture::ring::RecoveryRing;
use sheaf_core::chapter::{ActorScope, SessionKey};
use sheaf_core::dirop::{DirOpKind, RelPath};
use sheaf_core::ids::{FileId, Lsn};
use sheaf_core::mask::Mask;
use sheaf_core::metadata::{AnnotationInfo, AnnotationTarget};
use sheaf_core::sheet::{ContentKind, SheetFlags};
use sheaf_core::timeline::{Target, TimelineError};
use sheaf_protocol::dto::*;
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

fn parse_log_kinds(
    single: Option<&str>,
    many: Option<&[String]>,
) -> Result<Option<std::collections::BTreeSet<String>>, sheaf_protocol::RpcError> {
    let mut out = std::collections::BTreeSet::new();
    let mut any = false;
    if let Some(k) = single {
        any = true;
        for part in k.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                return Err(invalid_params("log `kind` must not be empty", None));
            }
            if !matches!(
                trimmed,
                "sheet" | "dirop" | "chapter" | "branch" | "commit_frame"
            ) {
                return Err(invalid_params(
                    format!("unknown log kind {trimmed:?}; expected sheet, dirop, chapter, branch, or commit_frame"),
                    None,
                ));
            }
            out.insert(trimmed.to_owned());
        }
    }
    if let Some(list) = many {
        any = true;
        if list.is_empty() {
            return Err(invalid_params("log `kinds` must not be empty", None));
        }
        for k in list {
            let trimmed = k.trim();
            if !matches!(
                trimmed,
                "sheet" | "dirop" | "chapter" | "branch" | "commit_frame"
            ) {
                return Err(invalid_params(
                    format!("unknown log kind {trimmed:?}; expected sheet, dirop, chapter, branch, or commit_frame"),
                    None,
                ));
            }
            out.insert(trimmed.to_owned());
        }
    }
    if any {
        Ok(Some(out))
    } else {
        Ok(None)
    }
}

/// Default `log` limit.
const DEFAULT_LOG_LIMIT: usize = 200;
/// Hard bound on `log` entries per response.
const MAX_LOG_LIMIT: usize = 10_000;
/// Single-sheet `diff` budget (generous since only one file is returned).
const MAX_SHEET_DIFF_TEXT_BYTES: usize = 4 * 1024 * 1024;

fn parse_params<'de, T: serde::Deserialize<'de>>(params: &'de Value) -> Result<T, sheaf_protocol::RpcError> {
    T::deserialize(params)
        .map_err(|err| invalid_params(format!("invalid params: {err}"), None))
}

// ---------------------------------------------------------------------------
// Dispatch
// ---------------------------------------------------------------------------

impl Runtime {
    /// Routes one decoded request to its method without a connection ID.
    #[allow(dead_code)]
    pub fn dispatch(&mut self, request: &Request) -> Response {
        self.dispatch_with_conn(request, None)
    }

    /// Routes one decoded request to its method with optional persistent connection context.
    pub fn dispatch_with_conn(
        &mut self,
        request: &Request,
        conn_id: Option<u64>,
    ) -> Response {
        let params = if request.params.is_null() {
            json!({})
        } else {
            request.params.clone()
        };
        match self.dispatch_method(&request.method, &params, conn_id) {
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
        conn_id: Option<u64>,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        #[cfg(target_os = "linux")]
        self.drain_fuse_sink_opts(true);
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
            "reconcile_and_attribute" => self.method_reconcile_and_attribute(params),
            "attribution_lease" => self.method_attribution_lease(params, conn_id),
            "subscribe" => self.method_subscribe(params),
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
            "view" => self.method_view(params, conn_id),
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
                "seccomp_mode": sheaf_protocol::current_seccomp_status().map(|s| s.mode),
            },
            "storage_io": {
                "store": self.store().io_stats(),
                "views": {
                    "materialize_files": crate::view_mgr::view_io_stats().view_materialize_files,
                    "materialize_bytes": crate::view_mgr::view_io_stats().view_materialize_bytes,
                    "verify_scratch_files": crate::view_mgr::view_io_stats().verify_scratch_files,
                    "verify_scratch_bytes": crate::view_mgr::view_io_stats().verify_scratch_bytes,
                },
            },
        }))
    }

    // -- log ------------------------------------------------------------------

    /// Real durable records: every Sheet, DirOp, Chapter, Branch, and CommitFrame
    /// in the store, newest first, optionally filtered, limited, and folded.
    fn method_log(&self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: LogParams = parse_params(params)?;
        let limit = params.limit.unwrap_or(DEFAULT_LOG_LIMIT).min(MAX_LOG_LIMIT);
        let follow = params.follow.unwrap_or(false);
        let expand = params.expand.unwrap_or(false);
        let kind_filter = parse_log_kinds(params.kind.as_deref(), params.kinds.as_deref())?;
        let want_sheets = kind_filter.as_ref().is_none_or(|k| k.contains("sheet"));
        let want_dirops = kind_filter.as_ref().is_none_or(|k| k.contains("dirop"));
        let want_chapters = kind_filter.as_ref().is_none_or(|k| k.contains("chapter"));
        let want_branches = kind_filter.as_ref().is_none_or(|k| k.contains("branch"));
        let want_commit_frames = kind_filter
            .as_ref()
            .is_none_or(|k| k.contains("commit_frame"));
        let filter = match params.path.as_deref() {
            Some(path) => Some(
                RelPath::from_prefix_filter(path)
                    .map_err(|err| invalid_params(format!("invalid log path: {err}"), None))?,
            ),
            None => None,
        };
        let records = self.store().records();
        let timeline = self.store().timeline();
        let paths = timeline
            .path_state(0)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let dir_mask = timeline
            .dir_mask(0)
            .map_err(|err| internal(format!("dir mask unavailable: {err}")))?;
        let actors = timeline.actors();
        let fold = crate::git_interop::commit_frame_fold_info(records);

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
        if want_sheets {
            for file in timeline.file_ids() {
                let path = paths.path_of(file).map(|path| path.as_str().to_owned());
                let live_mask = timeline.mask(0, file).unwrap_or_default();
                let Some(dag) = timeline.file_dag(file) else {
                    continue;
                };
                for sheet in dag.iter() {
                    let eff_actor = timeline.sheet_effective_actor(sheet);
                    let mut entry = json!({
                        "lsn": sheet.id,
                        "kind": "sheet",
                        "file_id": file,
                        "path": path,
                        "on": live_mask.contains(sheet.id),
                        "actor": actors.name(eff_actor),
                        "timestamp_ns": sheet.timestamp_ns,
                        "op_group": timeline.op_group_of(sheet.id).or(sheet.op_group),
                        "flags": {
                            "stale_write": sheet.flags.contains(SheetFlags::STALE_WRITE),
                            "conflict": sheet.flags.contains(SheetFlags::CONFLICT),
                        },
                        "content_kind": views::content_kind_name(&sheet.payload),
                        "size": views::sheet_size(sheet),
                        "diff_stats": views::sheet_diff_stats(sheet),
                    });
                    attach_annotation(&mut entry, timeline.sheet_annotation(sheet.id));
                    entries.push(entry);
                }
            }
        }
        if want_dirops {
            for op in timeline.dir_log().ops() {
                let actor_name = timeline.dir_op_actor(op.id).and_then(|a| actors.name(a));
                let mut entry = json!({
                    "lsn": op.id,
                    "kind": "dirop",
                    "file_id": op.file_id,
                    "path": views::dirop_path(op),
                    "op": views::dirop_kind_name(op),
                    "on": dir_mask.contains(op.id),
                    "actor": actor_name,
                });
                attach_annotation(&mut entry, timeline.dirop_annotation(op.id));
                entries.push(entry);
            }
        }

        let mut chapter_entries_by_id: std::collections::BTreeMap<u64, Value> =
            std::collections::BTreeMap::new();
        if want_chapters || want_commit_frames {
            for chapter in timeline.chapters() {
                let mut entry = json!({
                    "lsn": chapter.lsn,
                    "kind": "chapter",
                    "id": chapter.id,
                    "view": chapter.view_id,
                    "label": chapter.label,
                    "scope": views::scope_json(&chapter.scope, actors),
                    "pinned": chapter.pinned,
                });
                attach_annotation(&mut entry, timeline.chapter_annotation(chapter.id));
                if want_commit_frames {
                    chapter_entries_by_id.insert(chapter.id, entry.clone());
                }
                if want_chapters {
                    if let Some(commit_sha) = fold.collapsed_chapters.get(&chapter.id) {
                        if expand {
                            entry["collapsed"] = json!(true);
                            entry["commit_sha"] = json!(commit_sha);
                            entries.push(entry);
                        }
                    } else {
                        entries.push(entry);
                    }
                }
            }
        }

        if want_branches {
            for (name, branch) in timeline.branches() {
                let mut entry = json!({
                    "lsn": branch.at,
                    "kind": "branch",
                    "name": name,
                    "view": branch.view,
                    "files": branch.masks.len(),
                });
                attach_annotation(&mut entry, timeline.branch_annotation(name));
                entries.push(entry);
            }
        }

        if want_commit_frames {
            for frame in &fold.frames {
                let mut entry = json!({
                    "lsn": frame.lsn,
                    "kind": "commit_frame",
                    "sha": frame.sha,
                    "start_lsn": frame.start_lsn,
                    "end_lsn": frame.end_lsn,
                    "git_branch": frame.branch,
                    "message": frame.message,
                    "amended": frame.amended,
                });
                attach_annotation(&mut entry, timeline.commit_frame_annotation(frame.lsn));
                if let Some(cids) = fold.chapters_by_commit.get(&frame.sha) {
                    let mut folded_chapters = Vec::with_capacity(cids.len());
                    let mut labels = Vec::with_capacity(cids.len());
                    for cid in cids {
                        if let Some(ch_val) = chapter_entries_by_id.get(cid) {
                            if let Some(lbl) = ch_val["label"].as_str() {
                                labels.push(lbl.to_owned());
                            }
                            folded_chapters.push(ch_val.clone());
                        }
                    }
                    entry["collapsed_chapter_ids"] = json!(cids);
                    entry["collapsed_chapter_labels"] = json!(labels);
                    entry["collapsed_chapters"] = json!(folded_chapters);
                    entry["folded"] = json!(!expand);
                }
                entries.push(entry);
            }
        }

        // Newest first.
        entries.sort_by_key(|entry| entry["lsn"].as_u64().unwrap_or(0));
        entries.reverse();
        if let Some(ref ext_prefix) = params.external_ref {
            let mut chapter_ids = std::collections::BTreeSet::new();
            let mut sheet_ids = std::collections::BTreeSet::new();
            let mut dirop_ids = std::collections::BTreeSet::new();
            let mut branch_names = std::collections::BTreeSet::new();
            let mut commit_frame_lsns = std::collections::BTreeSet::new();
            for target in timeline.targets_for_external_ref_prefix(ext_prefix) {
                match target {
                    AnnotationTarget::Chapter(id) => {
                        chapter_ids.insert(*id);
                    }
                    AnnotationTarget::Sheets(mask) => {
                        sheet_ids.extend(mask.iter());
                    }
                    AnnotationTarget::DirOps(mask) => {
                        dirop_ids.extend(mask.iter());
                    }
                    AnnotationTarget::OpGroup(gid) => {
                        sheet_ids.extend(timeline.op_group_members(*gid));
                    }
                    AnnotationTarget::Branch(name) => {
                        branch_names.insert(name.as_str());
                    }
                    AnnotationTarget::CommitFrame(lsn) => {
                        commit_frame_lsns.insert(*lsn);
                    }
                    AnnotationTarget::View(_) => {}
                }
            }
            if !expand && !fold.collapsed_chapters.is_empty() {
                for cid in &chapter_ids {
                    if let Some(sha) = fold.collapsed_chapters.get(cid) {
                        for f in &fold.frames {
                            if f.sha == *sha {
                                commit_frame_lsns.insert(f.lsn);
                            }
                        }
                    }
                }
            }
            entries.retain(|entry| match entry["kind"].as_str() {
                Some("chapter") => entry["id"]
                    .as_u64()
                    .is_some_and(|id| chapter_ids.contains(&id)),
                Some("sheet") => entry["lsn"]
                    .as_u64()
                    .is_some_and(|lsn| sheet_ids.contains(&lsn)),
                Some("dirop") => entry["lsn"]
                    .as_u64()
                    .is_some_and(|lsn| dirop_ids.contains(&lsn)),
                Some("branch") => entry["name"]
                    .as_str()
                    .is_some_and(|name| branch_names.contains(name)),
                Some("commit_frame") => entry["lsn"]
                    .as_u64()
                    .is_some_and(|lsn| commit_frame_lsns.contains(&lsn)),
                _ => false,
            });
        }
        if let Some(ref req_branch) = params.git_branch {
            let spans: Vec<(Lsn, Lsn)> = fold
                .frames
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
        if let Some(ref req_actor) = params.actor {
            let req_actor = req_actor.trim();
            if req_actor.is_empty() {
                return Err(invalid_params("log actor filter must not be empty", None));
            }
            entries.retain(|entry| match entry["kind"].as_str() {
                Some("sheet") | Some("dirop") => entry["actor"]
                    .as_str()
                    .is_some_and(|a| sheaf_core::chapter::actor_matches_hierarchy(req_actor, a)),
                _ => false,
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
        let mut out = json!({
            "root": root_json(self.root()),
            "entries": entries,
            "total": total,
            "truncated": total > entries.len(),
        });
        if !fold.collapsed_chapters.is_empty() {
            out["expanded"] = json!(expand);
            out["collapsed_chapters"] = json!(
                fold.collapsed_chapters
                    .iter()
                    .map(|(cid, sha)| (cid.to_string(), json!(sha)))
                    .collect::<serde_json::Map<String, Value>>()
            );
        }
        Ok(out)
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
                RelPath::from_prefix_filter(path)
                    .map_err(|err| invalid_params(format!("invalid diff path: {err}"), None))?,
            ),
            None => None,
        };
        let mut out = views::range_diff(
            timeline, self.store().blobs(), from, to, filter.as_ref(),
            params.include_unchanged, params.include_content.unwrap_or(true),
        ).map_err(Self::diff_resolution_error)?;
        out["root"] = root_json(self.root());
        Ok(out)
    }

    /// Maps a shared range-`diff` resolution failure onto the RPC error
    /// shape: expired historical references report `expired_reference`
    /// instead of silently aliasing to empty projections.
    fn diff_resolution_error(err: views::RangeDiffError) -> sheaf_protocol::RpcError {
        match err {
            views::RangeDiffError::History(err) => {
                let mut rpc = internal(format!("mask history unavailable: {err}"));
                if matches!(err, TimelineError::ExpiredReference { .. }) {
                    rpc.code = codes::EXPIRED_REFERENCE.to_owned();
                }
                rpc
            }
            views::RangeDiffError::Projection(err) => internal(format!("projection failed: {err}")),
        }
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
        let mut text_budget: i64 = MAX_SHEET_DIFF_TEXT_BYTES as i64;
        let mut diff_budget: i64 = MAX_SHEET_DIFF_TEXT_BYTES as i64;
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

    /// Stamps a Chapter boundary, or lists Chapters read-only when `action == "list"`.
    fn method_chapter(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: ChapterParams = parse_params(params)?;
        match params.action.as_deref() {
            Some("list") => {
                let limit = params.limit.unwrap_or(DEFAULT_LOG_LIMIT).min(MAX_LOG_LIMIT);
                let uncommitted_only = params.uncommitted_only.unwrap_or(false);
                let timeline = self.store().timeline();
                let actors = timeline.actors();
                let fold = crate::git_interop::commit_frame_fold_info(self.store().records());
                let mut chapters: Vec<Value> = Vec::new();
                for ch in timeline.chapters().iter().rev() {
                    let commit_sha = fold.collapsed_chapters.get(&ch.id);
                    if uncommitted_only && commit_sha.is_some() {
                        continue;
                    }
                    let mut entry = json!({
                        "id": ch.id,
                        "lsn": ch.lsn,
                        "view": ch.view_id,
                        "label": ch.label,
                        "scope": views::scope_json(&ch.scope, actors),
                        "pinned": ch.pinned,
                        "collapsed": commit_sha.is_some(),
                    });
                    if let Some(sha) = commit_sha {
                        entry["commit_sha"] = json!(sha);
                    }
                    attach_annotation(&mut entry, timeline.chapter_annotation(ch.id));
                    chapters.push(entry);
                }
                let total = chapters.len();
                chapters.truncate(limit);
                return Ok(json!({
                    "root": root_json(self.root()),
                    "chapters": chapters,
                    "total": total,
                    "truncated": total > chapters.len(),
                }));
            }
            None | Some("stamp") => {}
            Some(other) => {
                return Err(invalid_params(
                    format!("invalid chapter action {other:?}; expected \"stamp\" or \"list\""),
                    None,
                ));
            }
        }
        let label = params
            .label
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| invalid_params("chapter label must not be empty", None))?
            .to_owned();
        if let Some(ref ext) = params.external_ref {
            if ext.trim().is_empty() {
                return Err(invalid_params("external_ref must not be empty", None));
            }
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
        let metadata = params.metadata.unwrap_or_default();
        let chapter = self
            .store_mut()
            .stamp_chapter_full(
                0,
                &label,
                scope,
                pinned,
                params.at_lsn,
                params.external_ref,
                metadata,
            )
            .map_err(store_error_to_rpc)?;
        let scope_val = views::scope_json(&chapter.scope, self.store().timeline().actors());
        let mut chapter_json = json!({
            "id": chapter.id,
            "lsn": chapter.lsn,
            "label": chapter.label,
            "scope": scope_val,
            "pinned": chapter.pinned,
        });
        attach_annotation(
            &mut chapter_json,
            self.store().timeline().chapter_annotation(chapter.id),
        );
        self.emit_stream_event("chapter_open", Some(chapter.lsn), || chapter_json.clone());
        Ok(json!({
            "root": root_json(self.root()),
            "chapter": chapter_json,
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
        let session_name = params.session.clone();
        let total_dirty = self.dirty_buffers.len();
        self.emit_stream_event("dirty_buffer_changed", None, || {
            json!({
                "kind": "dirty_buffers",
                "session": session_name,
                "dirty_count": count,
                "total_dirty": total_dirty,
            })
        });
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
                let session_owned = session.to_owned();
                let path_owned = rel.as_str().to_owned();
                let version = params.version;
                self.emit_stream_event("dirty_buffer_changed", None, || {
                    json!({
                        "kind": "draft_put",
                        "session": session_owned,
                        "path": path_owned,
                        "version": version,
                    })
                });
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
                let session_owned = session.to_owned();
                let path_owned = filter_path.as_ref().map(|p| p.as_str().to_owned());
                self.emit_stream_event("dirty_buffer_changed", None, || {
                    json!({
                        "kind": "draft_clear",
                        "session": session_owned,
                        "path": path_owned,
                        "removed": removed,
                    })
                });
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
                RelPath::from_prefix_filter(path)
                    .map_err(|err| invalid_params(format!("invalid path: {err}"), None))?,
            ),
            None => None,
        };
        let dry_run = params.dry_run.unwrap_or(false);
        if !dry_run || !self.stats().commit_uncertain {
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
        if !dry_run {
            if let Some(ref provided) = params.plan_token {
                check_tplan_timeline_fresh(timeline, provided)?;
            }
        }
        let actor_filter = match params.actor.as_deref() {
            Some(a) => {
                let trimmed = a.trim();
                if trimmed.is_empty() {
                    return Err(invalid_params("actor filter must not be empty", None));
                }
                Some(trimmed)
            }
            None => None,
        };
        let planned = if undo {
            timeline.plan_undo_filtered(0, &target, path_prefix.as_ref(), actor_filter, &ctx)
        } else {
            timeline.plan_redo_filtered(0, &target, path_prefix.as_ref(), actor_filter, &ctx)
        }
        .map_err(|err| plan_error_to_rpc_with_timeline(err, timeline))?;

        let auth_summary = auth::check_plan_authorization(
            timeline,
            &planned,
            caller_actor.as_deref(),
            &self.store().config().agents.may_undo_actors,
            enforce,
        )?;
        let affected: Vec<&RelPath> = planned.plan.writes.iter().map(|w| &w.path).collect();
        let dirty_hazards = self.dirty_buffers.conflicts_for(affected);
        let kind_tag = if undo { "undo" } else { "redo" };
        let expected_token = compute_toggle_plan_token(
            self.root(),
            timeline,
            kind_tag,
            &planned,
            &dirty_hazards,
        );
        if dry_run {
            let mut val = auth::dry_run_plan_json(
                self.root(),
                timeline,
                &planned,
                &auth_summary.actors_involved,
            );
            val["dirty_buffer_hazards"] = json!(dirty_hazards);
            val["plan_token"] = json!(expected_token);
            return Ok(val);
        }
        if let Some(ref provided) = params.plan_token {
            if provided != &expected_token {
                return Err(plan_drift_error(
                    "plan drifted since preview (`plan_token` mismatch); nothing was written",
                    "plan",
                    Some(expected_token),
                    provided,
                ));
            }
        }
        self.check_dirty_buffer_hazards(&planned, params.force.unwrap_or(false))?;
        let mut resp = self.commit_mutation(
            planned,
            if undo { "nothing to undo" } else { "nothing to redo" },
            true,
        )?;
        resp["actors_involved"] = json!(auth_summary.actors_involved);
        if let Some(txn) = resp["txn"].as_u64() {
            self.emit_stream_event(kind_tag, Some(txn), || {
                json!({
                    "txn": txn,
                    "applied": resp["applied"],
                    "actors_involved": resp["actors_involved"],
                })
            });
        }
        Ok(resp)
    }

    // -- rewind ---------------------------------------------------------------------

    fn method_rewind(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: RewindParams = parse_params(params)?;
        let dry_run = params.dry_run.unwrap_or(false);
        if !dry_run || !self.stats().commit_uncertain {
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
        if !dry_run {
            if let Some(ref provided) = params.plan_token {
                check_tplan_timeline_fresh(timeline, provided)?;
            }
        }
        let planned = match params.path.as_deref() {
            None => timeline
                .plan_rewind(0, target_lsn, &ctx)
                .map_err(|err| plan_error_to_rpc_with_timeline(err, timeline))?,
            Some(prefix) => {
                let prefix_rel = RelPath::from_prefix_filter(prefix)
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
        let affected: Vec<&RelPath> = planned.plan.writes.iter().map(|w| &w.path).collect();
        let dirty_hazards = self.dirty_buffers.conflicts_for(affected);
        let expected_token = compute_toggle_plan_token(
            self.root(),
            timeline,
            "rewind",
            &planned,
            &dirty_hazards,
        );
        if dry_run {
            let mut val = auth::dry_run_plan_json(
                self.root(),
                timeline,
                &planned,
                &auth_summary.actors_involved,
            );
            val["target_lsn"] = json!(target_lsn);
            val["dirty_buffer_hazards"] = json!(dirty_hazards);
            val["plan_token"] = json!(expected_token);
            return Ok(val);
        }
        if let Some(ref provided) = params.plan_token {
            if provided != &expected_token {
                return Err(plan_drift_error(
                    "plan drifted since preview (`plan_token` mismatch); nothing was written",
                    "plan",
                    Some(expected_token),
                    provided,
                ));
            }
        }
        self.check_dirty_buffer_hazards(
            &planned,
            params.force.unwrap_or(false) || params.replace_untracked.unwrap_or(false),
        )?;
        let mut resp = self.commit_mutation(planned, "already at the requested state", true)?;
        resp["target_lsn"] = json!(target_lsn);
        resp["actors_involved"] = json!(auth_summary.actors_involved);
        if let Some(txn) = resp["txn"].as_u64() {
            self.emit_stream_event("rewind", Some(txn), || {
                json!({
                    "txn": txn,
                    "target_lsn": target_lsn,
                    "applied": resp["applied"],
                    "actors_involved": resp["actors_involved"],
                })
            });
        }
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
                RelPath::from_prefix_filter(p)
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
        if !dry_run {
            let _ = crate::view_mgr::gc_all_unused_lower_snapshots(self.store());
        }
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
        let prev_cursor = self.trigram_index.wal_cursor;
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
        self.clear_trigram_warmup_cursor();
        if index.wal_cursor != prev_cursor {
            let idx_path = self.trigram_index_path();
            if index.save(&idx_path).is_ok() {
                self.trigram_dirty = false;
            } else {
                self.trigram_dirty = true;
            }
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
        let now_mono = Instant::now();
        let mut owned_views = Vec::new();
        let mut other_views = Vec::new();
        let mut orphan_candidates_count = 0usize;

        for meta in active.values() {
            let insp = crate::view_mgr::inspect_view_runtime(
                self.store(),
                meta,
                &self.dirty_buffers,
                &self.view_leases,
                now_mono,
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

    fn method_view(
        &mut self,
        params: &Value,
        conn_id: Option<u64>,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        let params: ViewParams = parse_params(params)?;
        if params.dry_run == Some(true)
            && matches!(params.action.as_str(), "discard" | "restore" | "promote" | "drop")
        {
            return Err(invalid_params(
                format!("view {} does not support dry_run", params.action),
                None,
            ));
        }
        let resolved_actor =
            self.resolve_caller_actor(params.caller_actor.as_deref(), params.session.as_deref());
        let caller_actor = resolved_actor
            .clone()
            .unwrap_or_else(|| "human".to_owned());

        match params.action.as_str() {
            "list" => {
                let now_mono = Instant::now();
                let tl = self.store().timeline();
                let views = crate::view_mgr::active_views(self.store().records());
                let list: Vec<Value> = views
                    .values()
                    .map(|v| {
                        let mut item = v.to_json();
                        enrich_view_json(tl, &self.view_leases, v, &mut item, now_mono);
                        item
                    })
                    .collect();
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
                let dry_run = params.dry_run.unwrap_or(false);
                if !dry_run && self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view spawn requires `name`", None))?;
                if params.lease_ttl_s == Some(0) {
                    return Err(invalid_params("lease_ttl_s must be at least 1 second", None));
                }
                if let Some(ref ext) = params.external_ref {
                    if ext.trim().is_empty() {
                        return Err(invalid_params("external_ref must not be empty", None));
                    }
                }
                if let Some(ref lid) = params.lease_id {
                    if lid.trim().is_empty() {
                        return Err(invalid_params("lease_id must not be empty", None));
                    }
                }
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
                let opts = crate::view_mgr::SpawnViewOpts {
                    no_git_worktree: params.no_git_worktree.unwrap_or(false),
                    no_git_worktree_explicit: params.no_git_worktree,
                    policy,
                    purpose: params.purpose.clone(),
                    owner_session: params.session.clone(),
                    owner_actor: resolved_actor,
                    actor: params.actor.clone(),
                    child: params.child.clone(),
                    enforce_agent_policy: params.enforce_agent_policy.unwrap_or(false),
                    owner_pid: params.owner_pid,
                    external_ref: params.external_ref.clone(),
                    lease_id: params.lease_id.clone(),
                    lease_ttl_s: params.lease_ttl_s,
                    disconnect_grace_s: params.disconnect_grace_s,
                    from: params.from.clone(),
                };
                if dry_run {
                    let preview =
                        crate::view_mgr::preview_spawn_view(self.store(), name, &opts)
                            .map_err(|msg| invalid_params(msg, None))?;
                    return Ok(json!({
                        "root": root_json(self.root()),
                        "action": "spawn",
                        "dry_run": true,
                        "preview": preview,
                    }));
                }
                self.mutation_barrier()?;
                let meta = crate::view_mgr::spawn_view(self.store_mut(), name, opts)
                    .map_err(|msg| invalid_params(msg, None))?;
                let now_mono = Instant::now();
                let mut registered_lease_id = None;
                if params.lease_id.is_some()
                    || params.lease_ttl_s.is_some()
                    || params.bind_connection == Some(true)
                {
                    let ttl_s = params.lease_ttl_s.unwrap_or(300);
                    let ttl = Duration::from_secs(ttl_s);
                    let lease_id = params
                        .lease_id
                        .clone()
                        .unwrap_or_else(|| meta.view_uid.clone());
                    let bound_conn = if params.bind_connection == Some(true) {
                        conn_id
                    } else {
                        None
                    };
                    let grace = Duration::from_secs(params.disconnect_grace_s.unwrap_or(10));
                    let expires_at = now_mono
                        .checked_add(ttl)
                        .unwrap_or_else(|| now_mono + Duration::from_secs(10 * 365 * 86_400));
                    self.view_leases.register(crate::view_mgr::LeaseEntry {
                        lease_id: lease_id.clone(),
                        view_name: meta.name.clone(),
                        worker_id: None,
                        ttl,
                        expires_at,
                        conn_id: bound_conn,
                        disconnect_grace: grace,
                        disconnected_at: None,
                    });
                    registered_lease_id = Some(lease_id);
                }
                let mut view_json = meta.to_json();
                enrich_view_json(
                    self.store().timeline(),
                    &self.view_leases,
                    &meta,
                    &mut view_json,
                    now_mono,
                );
                let lsn_now = self.store().timeline().last_lsn();
                self.emit_stream_event("view_spawn", Some(lsn_now), || {
                    json!({
                        "name": meta.name,
                        "view_id": meta.id,
                        "view_uid": meta.view_uid,
                        "at_lsn": meta.at_lsn,
                    })
                });
                let mut resp = json!({
                    "root": root_json(self.root()),
                    "action": "spawn",
                    "view": view_json,
                });
                if let Some(lid) = registered_lease_id {
                    resp["lease_id"] = json!(lid);
                }
                Ok(resp)
            }
            "refresh" => {
                let dry_run = params.dry_run.unwrap_or(false);
                if !dry_run && self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| invalid_params("view refresh requires non-empty `name`", None))?;
                if !dry_run {
                    self.mutation_barrier()?;
                }
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                let opts = crate::view_mgr::RefreshViewOpts {
                    dry_run,
                    reset_paths: params.reset_paths.clone().unwrap_or_default(),
                    keep_diverged: params.keep_diverged.unwrap_or(false),
                    actor: resolved_actor.or_else(|| params.caller_actor.clone()),
                };
                let mut res = crate::view_mgr::refresh_view(self.store_mut(), &meta, opts)
                    .map_err(|msg| invalid_params(msg, None))?;
                res.extra
                    .insert("view_uid".to_owned(), json!(meta.view_uid));
                let aborted = res
                    .extra
                    .get("aborted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let val = serde_json::to_value(&res).map_err(|err| internal(err.to_string()))?;
                if !dry_run && !aborted {
                    let lsn_now = self.store().timeline().last_lsn();
                    self.emit_stream_event("view_refresh", Some(lsn_now), || val.clone());
                }
                Ok(val)
            }
            "renew_lease" => {
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view renew_lease requires `name`", None))?;
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                if params.lease_ttl_s == Some(0) {
                    return Err(invalid_params("lease_ttl_s must be at least 1 second", None));
                }
                let now = Instant::now();
                let mut ttl_override = params.lease_ttl_s.map(Duration::from_secs);
                let mut grace_override = params.disconnect_grace_s.map(Duration::from_secs);
                let mut effective_lease_id = params.lease_id.clone();

                if let Some(worker_id) = params.worker_id.as_deref() {
                    if worker_id.trim().is_empty() {
                        return Err(invalid_params("worker_id must not be empty", None));
                    }
                    if !meta
                        .delegated_workers
                        .iter()
                        .any(|w| w.worker_id == worker_id && w.active)
                    {
                        return Err(invalid_params(
                            format!("unknown or inactive worker {worker_id:?} on view {name:?}"),
                            None,
                        ));
                    }
                    // Active persisted leases are seeded at startup/reload.
                    // A detached worker must not inherit a prior incarnation's lease.
                    let previous = self.view_leases.get_worker(name, worker_id);
                    if previous.is_none() {
                        if params.bind_connection.is_none() && params.lease_id.is_none()
                            && params.lease_ttl_s.is_none()
                        {
                            return Err(invalid_params(
                                format!("worker {worker_id:?} on view {name:?} has no active lease; pass `lease_ttl_s` to attach one"),
                                None,
                            ));
                        }
                        ttl_override.get_or_insert(Duration::from_secs(300));
                        grace_override.get_or_insert(Duration::from_secs(10));
                        effective_lease_id.get_or_insert_with(|| format!("wlease-{}-{worker_id}", meta.view_uid));
                    }
                    let entry = self.view_leases.renew_worker(
                        name, worker_id, effective_lease_id.as_deref(), ttl_override,
                        params.bind_connection, conn_id, grace_override, now,
                    )?;
                    if previous.is_none_or(|old| old.ttl != entry.ttl
                        || old.disconnect_grace != entry.disconnect_grace)
                    {
                        self.store_mut().publish_metadata(crate::view_mgr::worker_lease_record(
                            meta.id, worker_id, Some(&entry),
                        )).map_err(|e| internal(format!("persist worker lease: {e}")))?;
                    }
                    let lease_id = entry.lease_id.clone();
                    self.view_leases.register_worker(entry);
                    let insp = self
                        .view_leases
                        .inspect_worker(name, worker_id, now)
                        .expect("renewed worker lease exists");
                    return Ok(json!({
                        "root": root_json(self.root()),
                        "action": "renew_lease",
                        "name": meta.name,
                        "worker_id": worker_id,
                        "lease_id": lease_id,
                        "lease": insp.to_json(),
                    }));
                }

                if self.view_leases.get(name).is_none() {
                    let ann = self.store().timeline().view_annotation(meta.id);
                    let persisted_ttl = ann.and_then(|a| {
                        a.metadata
                            .get("lease_ttl_s")
                            .and_then(|s| s.parse::<u64>().ok())
                    });
                    let persisted_lease_id = ann.and_then(|a| {
                        a.metadata
                            .get("lease_id")
                            .filter(|s| !s.trim().is_empty())
                            .cloned()
                    });
                    let persisted_grace = ann.and_then(|a| {
                        a.metadata
                            .get("disconnect_grace_s")
                            .and_then(|s| s.parse::<u64>().ok())
                    });
                    let has_lease_args = params.bind_connection.is_some()
                        || params.lease_id.is_some()
                        || params.lease_ttl_s.is_some();
                    if persisted_ttl.is_none() && !has_lease_args {
                        return Err(invalid_params(
                            format!("view {name:?} has no active lease; pass `lease_ttl_s` to attach one"),
                            None,
                        ));
                    }
                    if let Some(pttl) = persisted_ttl {
                        let p_lid = persisted_lease_id
                            .unwrap_or_else(|| format!("lease-{}", meta.view_uid));
                        let p_ttl = Duration::from_secs(pttl);
                        let p_grace = Duration::from_secs(persisted_grace.unwrap_or(0));
                        let expires_at = now
                            .checked_add(p_ttl)
                            .unwrap_or_else(|| now + Duration::from_secs(10 * 365 * 86_400));
                        self.view_leases.register(crate::view_mgr::LeaseEntry {
                            lease_id: p_lid,
                            view_name: meta.name.clone(),
                            worker_id: None,
                            ttl: p_ttl,
                            expires_at,
                            conn_id: None,
                            disconnect_grace: p_grace,
                            disconnected_at: None,
                        });
                    } else {
                        if ttl_override.is_none() {
                            ttl_override = Some(Duration::from_secs(300));
                        }
                        if grace_override.is_none() {
                            grace_override =
                                Some(Duration::from_secs(persisted_grace.unwrap_or(10)));
                        }
                        if effective_lease_id.is_none() {
                            effective_lease_id = Some(
                                persisted_lease_id.unwrap_or_else(|| meta.view_uid.clone()),
                            );
                        }
                    }
                }
                let renew_conn = if params.bind_connection == Some(true) {
                    conn_id
                } else {
                    None
                };
                let entry = self.view_leases.renew(
                    name,
                    effective_lease_id.as_deref(),
                    ttl_override,
                    params.bind_connection,
                    renew_conn,
                    grace_override,
                    now,
                )?;
                let insp = self
                    .view_leases
                    .inspect(name, now)
                    .expect("renewed lease exists");
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "renew_lease",
                    "name": meta.name,
                    "lease_id": entry.lease_id,
                    "lease": insp.to_json(),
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
                if params.lease_ttl_s == Some(0) {
                    return Err(invalid_params("lease_ttl_s must be at least 1 second", None));
                }
                if let Some(ref lid) = params.lease_id {
                    if lid.trim().is_empty() {
                        return Err(invalid_params("lease_id must not be empty", None));
                    }
                }
                let now_mono = Instant::now();
                let worker_lease = if params.lease_id.is_some()
                    || params.lease_ttl_s.is_some()
                    || params.bind_connection == Some(true)
                {
                    let ttl_s = params.lease_ttl_s.unwrap_or(300);
                    let ttl = Duration::from_secs(ttl_s);
                    let lease_id = params
                        .lease_id
                        .clone()
                        .unwrap_or_else(|| format!("wlease-{}-{worker_id}", meta.view_uid));
                    let bound_conn = if params.bind_connection == Some(true) {
                        conn_id
                    } else {
                        None
                    };
                    let grace_s = params.disconnect_grace_s.unwrap_or(10);
                    let grace = Duration::from_secs(grace_s);
                    let expires_at = now_mono
                        .checked_add(ttl)
                        .unwrap_or_else(|| now_mono + Duration::from_secs(10 * 365 * 86_400));
                    Some(crate::view_mgr::LeaseEntry {
                        lease_id,
                        view_name: meta.name.clone(),
                        worker_id: Some(worker_id.to_owned()),
                        ttl,
                        expires_at,
                        conn_id: bound_conn,
                        disconnect_grace: grace,
                        disconnected_at: None,
                    })
                } else {
                    None
                };
                let updated = crate::view_mgr::attach_worker(
                    self.store_mut(), &meta, worker_id, params.worker_session,
                    params.worker_actor, params.worker_pid, params.role, worker_lease.as_ref(),
                )
                .map_err(|msg| invalid_params(msg, None))?;
                let registered_lease_id = worker_lease.map(|entry| {
                    let id = entry.lease_id.clone();
                    self.view_leases.register_worker(entry);
                    id
                });
                let mut view_json = updated.to_json();
                enrich_view_json(
                    self.store().timeline(),
                    &self.view_leases,
                    &updated,
                    &mut view_json,
                    now_mono,
                );
                let mut resp = json!({
                    "root": root_json(self.root()),
                    "action": "attach_worker",
                    "view": view_json,
                });
                if let Some(lid) = registered_lease_id {
                    resp["lease_id"] = json!(lid);
                }
                Ok(resp)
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
                self.view_leases.remove_worker(&meta.name, worker_id);
                let mut view_json = updated.to_json();
                enrich_view_json(
                    self.store().timeline(),
                    &self.view_leases,
                    &updated,
                    &mut view_json,
                    Instant::now(),
                );
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "detach_worker",
                    "view": view_json,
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
                let now_mono = Instant::now();
                let (store, dirty, view_leases) = self.view_mut_ctx();
                let res = crate::view_mgr::finish_view(
                    store,
                    name,
                    params.session.as_deref(),
                    &caller_actor,
                    dirty,
                    view_leases,
                    now_mono,
                    dry_run,
                    params.force.unwrap_or(false),
                    params.allow_foreign_owner.unwrap_or(false),
                )?;
                if !dry_run {
                    if let Some(vid) = view_id_opt {
                        self.trigram_index.drop_view(vid);
                    }
                    self.view_leases.remove(name);
                    if res["finished"] == json!(true) {
                        let lsn_now = self.store().timeline().last_lsn();
                        self.emit_stream_event("view_drop", Some(lsn_now), || {
                            json!({
                                "name": name,
                                "view_id": view_id_opt,
                                "reason": "finish",
                            })
                        });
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
                let now_mono = Instant::now();
                let (store, dirty, view_leases) = self.view_mut_ctx();
                let res = crate::view_mgr::abandon_view(
                    store,
                    name,
                    params.session.as_deref(),
                    &caller_actor,
                    dirty,
                    view_leases,
                    now_mono,
                    dry_run,
                    params.force.unwrap_or(false),
                    params.allow_foreign_owner.unwrap_or(false),
                    params.reason.clone(),
                )?;
                if !dry_run {
                    if let Some(vid) = view_id_opt {
                        self.trigram_index.drop_view(vid);
                    }
                    self.view_leases.remove(name);
                    if res["abandoned"] == json!(true) {
                        let lsn_now = self.store().timeline().last_lsn();
                        self.emit_stream_event("view_drop", Some(lsn_now), || {
                            json!({
                                "name": name,
                                "view_id": view_id_opt,
                                "reason": "abandon",
                            })
                        });
                    }
                }
                Ok(res)
            }
            "orphans" => Ok(crate::view_mgr::list_orphan_views(
                self.store(),
                &self.dirty_buffers,
                &self.view_leases,
                Instant::now(),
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
                let now_mono = Instant::now();
                let (store, dirty, view_leases) = self.view_mut_ctx();
                let res = crate::view_mgr::cleanup_orphan_views(
                    store,
                    dirty,
                    view_leases,
                    now_mono,
                    &caller_actor,
                    dry_run,
                    params.stale_after_s,
                    params.names.as_deref(),
                    params.skip_unintegrated.unwrap_or(false),
                )?;
                if !dry_run {
                    let active_after = crate::view_mgr::active_views(self.store().records());
                    let mut dropped_views = Vec::new();
                    for (vname, vmeta) in active_before {
                        if !active_after.contains_key(&vname) {
                            self.trigram_index.drop_view(vmeta.id);
                            self.view_leases.remove(&vname);
                            dropped_views.push((vname, vmeta.id));
                        }
                    }
                    if !dropped_views.is_empty() {
                        let lsn_now = self.store().timeline().last_lsn();
                        for (vname, vid) in dropped_views {
                            self.emit_stream_event("view_drop", Some(lsn_now), || {
                                json!({
                                    "name": vname,
                                    "view_id": vid,
                                    "reason": "cleanup",
                                })
                            });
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
                        RelPath::from_prefix_filter(p)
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

                let req = crate::view_mgr::SelectiveApplyRequest {
                    paths: params.paths,
                    sheets: params.sheets,
                    op_groups: params.op_groups,
                    hunks: params.hunks,
                    plan_token: params.plan_token,
                };
                let force = params.force.unwrap_or(false);
                let deferred = meta.capture_policy == "deferred";
                let mut filters = Vec::new();
                if deferred {
                    if req.sheets.is_some() || req.op_groups.is_some() {
                        let insp = crate::view_mgr::inspect_view_disk_state(self.store(), &meta);
                        if !insp.pending_capture_paths.is_empty() {
                            return Err(invalid_params(
                                format!(
                                    "deferred view {:?} has uncaptured RAM edits; run view action \"promote\" before selecting by sheet or op_group, or apply by path",
                                    meta.name
                                ),
                                None,
                            ));
                        }
                    }
                    for path in req.paths.iter().flatten() {
                        filters.push(RelPath::from_prefix_filter(path)
                            .map_err(|e| invalid_params(format!("invalid path {path:?}: {e}"), None))?);
                    }
                    for hunk in req.hunks.iter().flatten() {
                        let (path, _) = hunk.rsplit_once("#h")
                            .ok_or_else(|| invalid_params(format!("invalid hunk {hunk:?}"), None))?;
                        filters.push(RelPath::new(path)
                            .map_err(|e| invalid_params(format!("invalid hunk path: {e}"), None))?);
                    }
                }
                let filter = (!filters.is_empty()).then_some(filters.as_slice());
                // Reject stale or invalid selections before recording any RAM
                // edits. Re-plan after durable sync to catch concurrent writes.
                if deferred && !dry_run && (req.plan_token.is_some() || req.paths.is_some()
                    || req.hunks.is_some() || req.sheets.is_some() || req.op_groups.is_some())
                {
                    let mut preview = crate::view_mgr::ViewProjection::new(self.store());
                    preview.preview_sync(&meta, &caller_actor, filter).map_err(internal)?;
                    crate::view_mgr::prepare_view_apply(
                        &preview, &meta, &req, &caller_actor, false, force,
                    )?;
                }
                if !deferred || !dry_run {
                    crate::view_mgr::sync_view_filtered(self.store_mut(), &meta, &caller_actor, filter)
                        .map_err(internal)?;
                }
                let mut source = crate::view_mgr::ViewProjection::new(self.store());
                if deferred && dry_run {
                    source.preview_sync(&meta, &caller_actor, filter).map_err(internal)?;
                }
                let prepared = crate::view_mgr::prepare_view_apply(
                    &source, &meta, &req, &caller_actor, dry_run, force,
                )?;

                let enforce = params.enforce_agent_policy.unwrap_or(false);
                let auth_summary = auth::check_plan_authorization_with_extra_sheets(
                    &source.timeline,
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
                        &source,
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
                        &source.timeline,
                        &prepared.planned,
                        &auth_summary.actors_involved,
                    );
                    if deferred {
                        preview["transient"] = json!(true);
                        preview["capture_policy"] = json!(meta.capture_policy);
                    }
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
                    crate::view_mgr::sync_view_filtered(self.store_mut(), &cur_meta, &caller_actor, filter)
                        .map_err(internal)?;
                    crate::view_mgr::verify_prepared_apply_fresh(
                        self.store(),
                        &cur_meta,
                        &prepared,
                    )?;
                    self.check_dirty_buffer_hazards(&prepared.planned, force)?;
                }

                let applied_new_dirops: Mask =
                    prepared.planned.dirops.iter().map(|op| op.id).collect();
                let mut resp = self.commit_mutation(
                    prepared.planned,
                    "view has no changes to apply",
                    true,
                )?;
                if resp["txn"].is_u64() && !applied_new_dirops.is_empty() {
                    let mut md = std::collections::BTreeMap::new();
                    md.insert(
                        "actor".to_owned(),
                        meta.effective_actor()
                            .unwrap_or(&caller_actor)
                            .to_owned(),
                    );
                    self.store_mut().publish_metadata(
                        sheaf_store::record::Record::Annotation(
                            sheaf_core::metadata::AnnotationRecord {
                                target: AnnotationTarget::DirOps(applied_new_dirops),
                                external_ref: None,
                                metadata: md,
                            },
                        ),
                    ).map_err(|err| internal(format!("view applied but DirOp attribution failed: {err}")))?;
                }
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
                if let Some(txn) = resp["txn"].as_u64() {
                    self.emit_stream_event("view_apply", Some(txn), || {
                        json!({
                            "view": meta.name,
                            "txn": txn,
                            "applied": resp["applied"],
                        })
                    });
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
                let now_mono = Instant::now();
                let (store, dirty, view_leases) = self.view_mut_ctx();
                let (vid, res) = crate::view_mgr::drop_view_checked(
                    store,
                    name,
                    params.session.as_deref(),
                    &caller_actor,
                    dirty,
                    view_leases,
                    now_mono,
                    params.force.unwrap_or(false),
                    params.allow_foreign_owner.unwrap_or(false),
                )?;
                self.trigram_index.drop_view(vid);
                self.view_leases.remove(name);
                let lsn_now = self.store().timeline().last_lsn();
                self.emit_stream_event("view_drop", Some(lsn_now), || {
                    json!({
                        "name": name,
                        "view_id": vid,
                        "reason": "drop",
                    })
                });
                Ok(res)
            }
            "restore" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view restore requires `name`", None))?;
                self.mutation_barrier()?;
                let (meta, restored) = crate::view_mgr::restore_view_backing(self.store_mut(), name)
                    .map_err(|msg| invalid_params(msg, None))?;
                Ok(json!({
                    "root": root_json(self.root()),
                    "action": "restore",
                    "restored": restored,
                    "view": meta.to_json(),
                }))
            }
            "promote" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view promote requires `name`", None))?;
                self.mutation_barrier()?;
                let views = crate::view_mgr::active_views(self.store().records());
                let meta = views
                    .get(name)
                    .cloned()
                    .ok_or_else(|| invalid_params(format!("unknown view {name:?}"), None))?;
                crate::view_mgr::promote_deferred_view(self.store_mut(), &meta, &caller_actor)
                    .map_err(|msg| internal(msg))
            }
            "discard" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let name = params
                    .name
                    .as_deref()
                    .ok_or_else(|| invalid_params("view discard requires `name`", None))?;
                self.mutation_barrier()?;
                let now_mono = Instant::now();
                let (store, dirty, view_leases) = self.view_mut_ctx();
                let (vid, res) = crate::view_mgr::discard_view(
                    store,
                    name,
                    params.session.as_deref(),
                    dirty,
                    view_leases,
                    now_mono,
                    params.force.unwrap_or(false),
                    params.allow_foreign_owner.unwrap_or(false),
                )?;
                self.trigram_index.drop_view(vid);
                self.view_leases.remove(name);
                let lsn_now = self.store().timeline().last_lsn();
                self.emit_stream_event("view_drop", Some(lsn_now), || {
                    json!({
                        "name": name,
                        "view_id": vid,
                        "reason": "discard",
                    })
                });
                Ok(res)
            }
            other => Err(invalid_params(
                format!(
                    "unknown view action {other:?}; expected list, spawn, refresh, restore, promote, discard, diff, exec, apply, drop, session_summary, attach_worker, detach_worker, finish, abandon, orphans, cleanup, or renew_lease"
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
            if meta.is_backing_missing() {
                return Err(sheaf_protocol::RpcError {
                    code: codes::IO.to_owned(),
                    message: format!(
                        "view backing {} is missing; run 'sheaf view restore {}' to rematerialize from WAL history",
                        meta.root.display(),
                        meta.name
                    ),
                    data: None,
                });
            }
            if meta.capture_policy != "deferred" {
                let verify_actor = meta.effective_actor().unwrap_or("human");
                crate::view_mgr::sync_view(self.store_mut(), &meta, verify_actor)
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
        let has_chapters = params.chapters.is_some();
        let has_groups = params.chapter_groups.is_some();
        if has_chapters && has_groups {
            return Err(invalid_params(
                "commit `chapters` and `chapter_groups` are mutually exclusive",
                None,
            ));
        }
        if let Some(ref chapters) = params.chapters {
            if chapters.is_empty() {
                return Err(invalid_params(
                    "commit `chapters` list must not be empty",
                    None,
                ));
            }
            if chapters.iter().any(|c| c.trim().is_empty()) {
                return Err(invalid_params(
                    "commit `chapters` entries must not be empty",
                    None,
                ));
            }
            if params.range.is_some() || params.from.is_some() || params.to.is_some() {
                return Err(invalid_params(
                    "commit `chapters` cannot be combined with `range`, `from`, or `to`",
                    None,
                ));
            }
        } else if let Some(ref groups) = params.chapter_groups {
            if groups.is_empty() {
                return Err(invalid_params(
                    "commit `chapter_groups` must not be empty",
                    None,
                ));
            }
            if params.range.is_some()
                || params.from.is_some()
                || params.to.is_some()
                || params.mode.is_some()
            {
                return Err(invalid_params(
                    "commit `chapter_groups` cannot be combined with `range`, `from`, `to`, or `mode`",
                    None,
                ));
            }
            for (gi, g) in groups.iter().enumerate() {
                if g.chapters.is_empty() || g.chapters.iter().any(|c| c.trim().is_empty()) {
                    return Err(invalid_params(
                        format!("commit `chapter_groups[{gi}].chapters` must be non-empty strings"),
                        None,
                    ));
                }
            }
        } else if params.mode.is_some()
            || params.all_actors == Some(true)
            || params.compact_chapters == Some(true)
            || params.squash_history == Some(true)
            || params.allow_staged == Some(true)
        {
            return Err(invalid_params(
                "commit `mode`, `all_actors`, `compact_chapters`, `squash_history`, and `allow_staged` require `chapters` or `chapter_groups`",
                None,
            ));
        }

        let dry_run = params.dry_run.unwrap_or(false);
        if !dry_run && self.stats().commit_uncertain {
            return Err(store_uncertain_error());
        }
        if !dry_run {
            self.mutation_barrier()?;
        }
        let records_before = if !dry_run {
            self.stream_records_cursor()
        } else {
            None
        };

        if has_chapters || has_groups {
            let chapters = params.chapters.unwrap_or_default();
            let chapter_groups = params.chapter_groups.unwrap_or_default();
            let mode = if !chapter_groups.is_empty() {
                "grouped".to_owned()
            } else {
                params.mode.unwrap_or_else(|| "stack".to_owned())
            };
            let opts = crate::git_interop::ChapterCommitOpts {
                chapters,
                chapter_groups,
                mode,
                all_actors: params.all_actors.unwrap_or(false),
                compact_chapters: params.compact_chapters.unwrap_or(false),
                squash_history: params.squash_history.unwrap_or(false),
                allow_staged: params.allow_staged.unwrap_or(false),
                git_args: params.git_args.unwrap_or_default(),
                dry_run,
            };
            let root = self.root().to_path_buf();
            let mut git = std::mem::replace(
                &mut self.git,
                crate::git_interop::GitObserver::open(&root),
            );
            let res = crate::git_interop::run_sheaf_commit_chapters(
                self.store_mut(),
                &mut git,
                opts,
            );
            self.git = git;
            return match res {
                Ok(val) => {
                    self.emit_wal_events_since_opt(records_before);
                    Ok(val)
                }
                Err(msg) => {
                    let is_rejected = msg.contains("hazard")
                        || msg.contains("verify hook")
                        || msg.contains("staged changes")
                        || msg.contains("paused")
                        || msg.contains("in-progress")
                        || msg.contains("index.lock")
                        || msg.contains("refused");
                    if is_rejected {
                        Err(sheaf_protocol::RpcError {
                            code: codes::REJECTED.to_owned(),
                            message: msg,
                            data: None,
                        })
                    } else {
                        Err(invalid_params(msg, None))
                    }
                }
            };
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
        match res {
            Ok(val) => {
                self.emit_wal_events_since_opt(records_before);
                Ok(val)
            }
            Err(msg) => Err(invalid_params(msg, None)),
        }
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
        let lsn_before = self.store().timeline().last_lsn();
        let records_before = self.store().records().len();
        let before_events = self.stats().events_processed;
        let before_commits = self.stats().commits;

        let (backend, events, pending_events) = {
            #[cfg(target_os = "linux")]
            {
                if self.fuse_state().is_some() {
                    let events = self.reconcile_fuse_backing()?;
                    self.drain_fuse_sink();
                    self.flush_opgroups(true);
                    self.emit_wal_events_since_opt(Some(records_before));
                    (
                        "fuse",
                        events.max(self.stats().events_processed - before_events),
                        self.pending.len(),
                    )
                } else {
                    self.reconcile_watcher_full()?;
                    (
                        "watcher",
                        self.stats().events_processed - before_events,
                        self.pending.len() + self.watcher_pending_count(),
                    )
                }
            }
            #[cfg(windows)]
            {
                if self.winfsp_state().is_some() {
                    let events = self.reconcile_winfsp_full()?;
                    self.flush_opgroups(true);
                    self.emit_wal_events_since_opt(Some(records_before));
                    ("winfsp", events, self.pending.len())
                } else {
                    self.reconcile_watcher_full()?;
                    (
                        "watcher",
                        self.stats().events_processed - before_events,
                        self.pending.len() + self.watcher_pending_count(),
                    )
                }
            }
            #[cfg(not(any(target_os = "linux", windows)))]
            {
                self.reconcile_watcher_full()?;
                (
                    "watcher",
                    self.stats().events_processed - before_events,
                    self.pending.len() + self.watcher_pending_count(),
                )
            }
        };

        let last_lsn = self.store().timeline().last_lsn();
        let commits = self.stats().commits - before_commits;
        let mut committed_sheets = Vec::new();
        let mut committed_op_groups = Vec::new();
        for entry in &self.store().records()[records_before..] {
            match &entry.record {
                sheaf_store::record::Record::Sheet(s) => committed_sheets.push(s.id),
                sheaf_store::record::Record::OpGroup { group, .. } => {
                    committed_op_groups.push(*group);
                }
                _ => {}
            }
        }

        self.emit_stream_event("reconcile", Some(last_lsn), || {
            json!({
                "backend": backend,
                "lsn_before": lsn_before,
                "last_lsn": last_lsn,
                "events": events,
                "commits": commits,
                "committed_sheets": committed_sheets,
                "committed_op_groups": committed_op_groups,
            })
        });

        Ok(json!({
            "root": root_json(self.root()),
            "backend": backend,
            "lsn_before": lsn_before,
            "last_lsn": last_lsn,
            "events": events,
            "commits": commits,
            "pending_events": pending_events,
            "committed_sheets": committed_sheets,
            "committed_op_groups": committed_op_groups,
        }))
    }

    // -- reconcile_and_attribute (P6 Tier 1) ------------------------------------------

    fn method_reconcile_and_attribute(
        &mut self,
        params: &Value,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        let params: ReconcileAndAttributeParams = parse_params(params)?;
        let res = self.run_reconcile_expected_writes(&params)?;
        if !res.attributed_sheets.is_empty() || !res.deleted_paths.is_empty() {
            let lsn_now = self.store().timeline().last_lsn();
            self.emit_stream_event("reconcile", Some(lsn_now), || {
                json!({
                    "kind": "reconcile_and_attribute",
                    "actor": params.actor,
                    "attributed_sheets": res.attributed_sheets,
                    "attributed_paths": res.attributed_paths,
                    "deleted_paths": res.deleted_paths,
                    "unmatched_paths": res.unmatched_paths,
                })
            });
        }
        serde_json::to_value(&res).map_err(|err| internal(err.to_string()))
    }

    // -- attribution_lease (P6 Tier 2) ------------------------------------------------

    fn method_attribution_lease(
        &mut self,
        params: &Value,
        conn_id: Option<u64>,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        let params: AttributionLeaseParams = parse_params(params)?;
        match params.action.as_str() {
            "begin" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let actor = params
                    .actor
                    .clone()
                    .ok_or_else(|| invalid_params("attribution_lease begin requires `actor`", None))?;
                if actor.trim().is_empty() || actor == "unknown" {
                    return Err(invalid_params(
                        "attribution lease requires a non-empty, non-\"unknown\" actor",
                        None,
                    ));
                }
                if params.ttl_s == Some(0) {
                    return Err(invalid_params(
                        "attribution lease `ttl_s` must be at least 1 second",
                        None,
                    ));
                }
                let now = Instant::now();
                if let Some(existing) = self.attribution_lease.active_lease() {
                    if now < existing.expires_at
                        && (existing.actor != actor || existing.session != params.session)
                    {
                        return Err(invalid_params(
                            format!(
                                "an active attribution lease ({}) is already held by actor {:?} (session {:?})",
                                existing.lease_id, existing.actor, existing.session
                            ),
                            None,
                        ));
                    }
                }
                self.fast_queue_barrier()?;
                let bound_conn = if params.bind_connection == Some(true) {
                    conn_id
                } else {
                    None
                };
                let current_lsn = self.store().timeline().last_lsn();
                let res = self
                    .attribution_lease
                    .begin(
                        actor,
                        params.session,
                        bound_conn,
                        current_lsn,
                        params.ttl_s,
                        params.full_scan.unwrap_or(false),
                        Instant::now(),
                    )
                    .map_err(|msg| invalid_params(msg, None))?;
                let val = serde_json::to_value(&res).map_err(|err| internal(err.to_string()))?;
                self.emit_stream_event("attribution_lease", Some(current_lsn), || val.clone());
                Ok(val)
            }
            "end" => {
                if self.stats().commit_uncertain {
                    return Err(store_uncertain_error());
                }
                let (full_scan, expired) = {
                    let existing = self
                        .attribution_lease
                        .active_lease()
                        .ok_or_else(|| invalid_params("no active attribution lease", None))?;
                    if let Some(ref lid) = params.lease_id {
                        if existing.lease_id != *lid {
                            return Err(invalid_params(
                                format!(
                                    "attribution lease_id mismatch: expected {:?}, got {lid:?}",
                                    existing.lease_id
                                ),
                                None,
                            ));
                        }
                    }
                    if let (Some(lease_sess), Some(caller_sess)) =
                        (existing.session.as_deref(), params.session.as_deref())
                    {
                        if lease_sess != caller_sess {
                            return Err(invalid_params(
                                format!(
                                    "attribution lease belongs to session {lease_sess:?}, not {caller_sess:?}"
                                ),
                                None,
                            ));
                        }
                    }
                    (existing.full_scan, Instant::now() >= existing.expires_at)
                };
                self.poll_git_state();
                if !expired {
                    if full_scan {
                        self.mutation_barrier()?;
                    } else {
                        self.fast_queue_barrier()?;
                    }
                }
                let (lease, store) = self.attribution_lease_store_ctx();
                let res = lease
                    .end(
                        store,
                        params.lease_id.as_deref(),
                        params.session.as_deref(),
                        Instant::now(),
                    )
                    .map_err(|msg| invalid_params(msg, None))?;
                let lsn_now = self.store().timeline().last_lsn();
                let val = serde_json::to_value(&res).map_err(|err| internal(err.to_string()))?;
                self.emit_stream_event("attribution_lease", Some(lsn_now), || val.clone());
                Ok(val)
            }
            "cancel" => {
                let res = self
                    .attribution_lease
                    .cancel(params.lease_id.as_deref(), params.session.as_deref())
                    .map_err(|msg| invalid_params(msg, None))?;
                let lsn_now = self.store().timeline().last_lsn();
                let val = serde_json::to_value(&res).map_err(|err| internal(err.to_string()))?;
                self.emit_stream_event("attribution_lease", Some(lsn_now), || val.clone());
                Ok(val)
            }
            "status" => {
                if self.git.state_name() != "idle" {
                    self.attribution_lease.note_downgrade(None, "git_active");
                }
                let res = self.attribution_lease.status(Instant::now());
                serde_json::to_value(&res).map_err(|err| internal(err.to_string()))
            }
            other => Err(invalid_params(
                format!(
                    "unknown attribution_lease action {other:?}; expected begin, end, cancel, or status"
                ),
                None,
            )),
        }
    }

    // -- subscribe (P9 streaming) -----------------------------------------------------

    fn method_subscribe(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: SubscribeParams = parse_params(params)?;
        crate::server::validate_subscribe_params(&params)
            .map_err(|msg| invalid_params(msg, None))?;
        self.external_stream_active = true;
        Ok(json!({
            "subscribed": true,
            "root": root_json(self.root()),
            "roots": params.roots,
            "events": params.events,
            "since_lsn": params.since_lsn,
            "max_queue": crate::server::MAX_SUBSCRIBER_QUEUE,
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
        if !discarded.is_empty() {
            self.poll_retry.on_success();
        }
        self.maybe_emit_health_change();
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
                    self.maybe_emit_health_change();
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

fn attach_annotation(entry: &mut Value, ann: Option<&AnnotationInfo>) {
    let Some(ann) = ann else {
        return;
    };
    if let Some(ref ext_ref) = ann.external_ref {
        entry["external_ref"] = json!(ext_ref);
    }
    if !ann.metadata.is_empty() {
        entry["metadata"] = json!(ann.metadata);
    }
}

fn enrich_view_json(
    timeline: &sheaf_core::timeline::Timeline,
    leases: &crate::view_mgr::ViewLeaseRegistry,
    meta: &crate::view_mgr::ViewMeta,
    view_json: &mut Value,
    now: Instant,
) {
    if let Some(ext_ref) = crate::view_mgr::view_external_ref(timeline, meta.id) {
        view_json["external_ref"] = json!(ext_ref);
    }
    if let Some(lease) = leases.inspect(&meta.name, now) {
        view_json["lease"] = lease.to_json();
    }
    if let Some(workers) = view_json["delegated_workers"].as_array_mut() {
        for w in workers {
            if let Some(wid) = w["worker_id"].as_str() {
                if let Some(wl) = leases.inspect_worker(&meta.name, wid, now) {
                    w["lease"] = wl.to_json();
                }
            }
        }
    }
}

fn parse_tplan_token(raw: &str) -> Option<(&str, &str)> {
    let rest = raw.strip_prefix("tplan-")?;
    let (state16, plan16) = rest.split_once('-')?;
    if state16.len() != 16
        || plan16.len() != 16
        || !state16.bytes().all(|b| b.is_ascii_hexdigit())
        || !plan16.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    Some((state16, plan16))
}

fn compute_toggle_plan_token(
    root: &Path,
    timeline: &sheaf_core::timeline::Timeline,
    kind_tag: &str,
    planned: &sheaf_core::timeline::Planned,
    dirty_hazards: &[crate::editor::DirtyHazard],
) -> String {
    let state16 = crate::view_mgr::compute_source_state_digest16(timeline, 0);
    let mut h = blake3::Hasher::new();
    h.update(b"tplan16:");
    h.update(kind_tag.as_bytes());
    h.update(&[0]);

    h.update(b"files:");
    h.update(&(planned.plan.files.len() as u64).to_le_bytes());
    for fp in &planned.plan.files {
        h.update(&fp.file.to_le_bytes());
        h.update(&(fp.off.len() as u64).to_le_bytes());
        for &sid in &fp.off {
            h.update(&sid.to_le_bytes());
        }
        h.update(&(fp.on.len() as u64).to_le_bytes());
        for &sid in &fp.on {
            h.update(&sid.to_le_bytes());
        }
    }

    h.update(b"dir:");
    h.update(&(planned.plan.dir.off.len() as u64).to_le_bytes());
    for &did in &planned.plan.dir.off {
        h.update(&did.to_le_bytes());
    }
    h.update(&(planned.plan.dir.on.len() as u64).to_le_bytes());
    for &did in &planned.plan.dir.on {
        h.update(&did.to_le_bytes());
    }

    let hash_img = |h: &mut blake3::Hasher, img: &Option<sheaf_core::txn::FileImage>| {
        if let Some(img) = img {
            let kind_byte = match img.kind {
                ContentKind::Text => 1u8,
                ContentKind::TextLww => 2u8,
                ContentKind::Binary => 3u8,
                ContentKind::Symlink => 4u8,
            };
            h.update(&[1, kind_byte]);
            h.update(&img.blob);
            h.update(&img.mode.to_le_bytes());
        } else {
            h.update(&[0]);
        }
    };

    h.update(b"writes:");
    h.update(&(planned.plan.writes.len() as u64).to_le_bytes());
    for w in &planned.plan.writes {
        h.update(w.path.as_str().as_bytes());
        h.update(&[0]);
        hash_img(&mut h, &w.expect);
        hash_img(&mut h, &w.write);
        crate::view_mgr::hash_live_disk_entry(root, Some(&w.path), &mut h);
    }

    h.update(b"dirs:");
    h.update(&(planned.plan.dirs.len() as u64).to_le_bytes());
    for d in &planned.plan.dirs {
        h.update(d.path.as_str().as_bytes());
        h.update(&[0, if d.create { 1 } else { 0 }]);
        h.update(&d.mode.to_le_bytes());
    }

    h.update(b"dirty:");
    h.update(&(dirty_hazards.len() as u64).to_le_bytes());
    for hz in dirty_hazards {
        h.update(hz.kind.as_bytes());
        h.update(&[0]);
        h.update(hz.path.as_bytes());
        h.update(&[0]);
        h.update(hz.session.as_bytes());
        h.update(&[0]);
    }

    let plan16 = sheaf_core::blob::hash_hex(h.finalize().as_bytes())[..16].to_owned();
    format!("tplan-{state16}-{plan16}")
}

fn plan_drift_error(
    message: impl Into<String>,
    drift_side: &str,
    expected_plan_token: Option<String>,
    provided_plan_token: &str,
) -> sheaf_protocol::RpcError {
    let data = PlanDriftData {
        stale_plan: true,
        drift_side: Some(drift_side.to_owned()),
        expected_plan_token,
        provided_plan_token: Some(provided_plan_token.to_owned()),
    };
    sheaf_protocol::RpcError {
        code: codes::DRIFT.to_owned(),
        message: message.into(),
        data: serde_json::to_value(&data).ok(),
    }
}

fn check_tplan_timeline_fresh(
    timeline: &sheaf_core::timeline::Timeline,
    provided: &str,
) -> Result<(), sheaf_protocol::RpcError> {
    let current_state16 = crate::view_mgr::compute_source_state_digest16(timeline, 0);
    let Some((tok_state16, _)) = parse_tplan_token(provided) else {
        return Err(plan_drift_error(
            "invalid or stale `plan_token`; re-run `dry_run: true` preview",
            "token_format",
            Some(format!("tplan-{current_state16}-...")),
            provided,
        ));
    };
    if tok_state16 != current_state16 {
        return Err(plan_drift_error(
            "timeline state drifted since `dry_run: true` preview (`plan_token` is stale); nothing was written",
            "timeline",
            Some(format!("tplan-{current_state16}-...")),
            provided,
        ));
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::BackendChoice;
    use sheaf_core::metadata::AnnotationRecord;
    use sheaf_store::record::Record;
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    fn init_test_repo() -> TempDir {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        std::fs::write(root.join("a.txt"), "v1\n").unwrap();
        std::fs::write(root.join("b.txt"), "b1\n").unwrap();
        let store = sheaf_store::store::Store::init(
            Arc::new(sheaf_store::fs::RealFs),
            root.to_path_buf(),
        )
        .unwrap();
        drop(store);
        dir
    }

    fn call_rt(rt: &mut Runtime, conn_id: Option<u64>, method: &str, params: Value) -> Response {
        rt.dispatch_with_conn(&Request::new(1, method, params), conn_id)
    }

    #[test]
    fn tplan_token_parser_validates_strict_format() {
        assert_eq!(
            parse_tplan_token("tplan-0123456789abcdef-fedcba9876543210"),
            Some(("0123456789abcdef", "fedcba9876543210"))
        );
        assert_eq!(parse_tplan_token("vplan-0123456789abcdef-fedcba9876543210"), None);
        assert_eq!(parse_tplan_token("tplan-0123-fedcba9876543210"), None);
        assert_eq!(parse_tplan_token("tplan-zzzzzzzzzzzzzzzz-fedcba9876543210"), None);
        assert_eq!(
            parse_tplan_token("tplan-0123456789abcdef-fedcba9876543210-extra"),
            None
        );
    }

    #[test]
    fn chapter_log_reconcile_and_toggle_plan_tokens_work_end_to_end() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // Modify a.txt and reconcile explicitly -> verify uniform reconcile DTO fields.
        std::fs::write(dir.path().join("a.txt"), "v2\n").unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");
        let rec: ReconcileResult = rec_resp.into_typed().unwrap().unwrap();
        assert_eq!(rec.backend, "watcher");
        assert!(rec.last_lsn > rec.lsn_before);
        assert!(!rec.committed_sheets.is_empty());
        let first_edit_sheet = rec.committed_sheets[0];

        // Stamp a historical chapter at lsn_before with external_ref and metadata.
        let ch_bad_ext = call_rt(
            &mut rt,
            None,
            "chapter",
            json!({ "label": "bad", "external_ref": "   " }),
        );
        assert_eq!(ch_bad_ext.error.unwrap().code, codes::INVALID_PARAMS);

        let ch_bad_lsn = call_rt(
            &mut rt,
            None,
            "chapter",
            json!({ "label": "future", "at_lsn": 99_999 }),
        );
        assert_eq!(ch_bad_lsn.error.unwrap().code, codes::INVALID_PARAMS);

        let ch_ok = call_rt(
            &mut rt,
            None,
            "chapter",
            json!({
                "label": "hist-cp",
                "at_lsn": rec.lsn_before,
                "external_ref": "gh:org/repo#10",
                "metadata": { "agent": "tester" }
            }),
        );
        let ChapterResult::Stamp { chapter, .. } = ch_ok.into_typed().unwrap().unwrap()
        else { panic!("expected a stamp") };
        assert_eq!(chapter.lsn, rec.lsn_before);
        assert_eq!(chapter.external_ref.as_deref(), Some("gh:org/repo#10"));
        assert_eq!(
            chapter.metadata.get("agent").map(String::as_str),
            Some("tester")
        );

        // Attach annotations to sheet + op_group and verify `log` enrichment & prefix filter.
        let sheet_id_2 = {
            std::fs::write(dir.path().join("b.txt"), "b2\n").unwrap();
            let r2: ReconcileResult = call_rt(&mut rt, None, "reconcile", json!({}))
                .into_typed()
                .unwrap()
                .unwrap();
            r2.committed_sheets[0]
        };
        let mut og_meta = BTreeMap::new();
        og_meta.insert("turn".to_owned(), "2".to_owned());
        let gid = rt.store_mut().confirm_op_group(vec![sheet_id_2]).unwrap();
        rt.store_mut()
            .publish_metadata_batch(&[
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::Sheets([first_edit_sheet].into_iter().collect()),
                    external_ref: Some("gh:org/repo#10/edit".to_owned()),
                    metadata: BTreeMap::from([("k".to_owned(), "v".to_owned())]),
                }),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::OpGroup(gid),
                    external_ref: Some("gh:org/repo#10/group".to_owned()),
                    metadata: og_meta,
                }),
            ])
            .unwrap();

        let log_res: LogResult = call_rt(
            &mut rt,
            None,
            "log",
            json!({ "external_ref": "gh:org/repo#10" }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert_eq!(log_res.total, 3);
        let has_chap = log_res
            .entries
            .iter()
            .any(|e| e["kind"] == "chapter" && e["id"] == chapter.id);
        let has_sheet1 = log_res.entries.iter().any(|e| {
            e["kind"] == "sheet"
                && e["lsn"] == first_edit_sheet
                && e["external_ref"] == "gh:org/repo#10/edit"
                && e["metadata"]["k"] == "v"
        });
        let has_sheet2_via_og = log_res
            .entries
            .iter()
            .any(|e| e["kind"] == "sheet" && e["lsn"] == sheet_id_2);
        assert!(has_chap && has_sheet1 && has_sheet2_via_og);

        // Undo dry-run -> plan_token -> drift detection -> fresh plan_token succeeds.
        let dry_undo: ToggleDryRunResult = call_rt(
            &mut rt,
            None,
            "undo",
            json!({ "sheets": [sheet_id_2], "dry_run": true }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        let tok_stale = dry_undo.plan_token.clone().expect("plan_token emitted");
        assert!(tok_stale.starts_with("tplan-"));

        // Timeline drift before applying stale token -> codes::DRIFT (timeline).
        std::fs::write(dir.path().join("a.txt"), "v3\n").unwrap();
        let _ = call_rt(&mut rt, None, "reconcile", json!({}));
        let drift_resp = call_rt(
            &mut rt,
            None,
            "undo",
            json!({ "sheets": [sheet_id_2], "plan_token": tok_stale }),
        );
        let drift_err = drift_resp.error.expect("stale token rejected");
        assert_eq!(drift_err.code, codes::DRIFT);
        let drift_data: PlanDriftData =
            serde_json::from_value(drift_err.data.unwrap()).unwrap();
        assert!(drift_data.stale_plan);
        assert_eq!(drift_data.drift_side.as_deref(), Some("timeline"));

        // Re-preview and apply with fresh plan_token.
        let dry_undo2: ToggleDryRunResult = call_rt(
            &mut rt,
            None,
            "undo",
            json!({ "sheets": [sheet_id_2], "dry_run": true }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        let tok_fresh = dry_undo2.plan_token.expect("fresh token");

        // Dirty buffer changes plan_token -> codes::DRIFT (plan).
        let _ = call_rt(
            &mut rt,
            None,
            "dirty_buffers",
            json!({ "session": "ed", "paths": ["b.txt"] }),
        );
        let plan_drift_resp = call_rt(
            &mut rt,
            None,
            "undo",
            json!({ "sheets": [sheet_id_2], "plan_token": tok_fresh }),
        );
        let plan_drift_err = plan_drift_resp.error.expect("dirty buffer drift rejected");
        assert_eq!(plan_drift_err.code, codes::DRIFT);
        let plan_drift_data: PlanDriftData =
            serde_json::from_value(plan_drift_err.data.unwrap()).unwrap();
        assert_eq!(plan_drift_data.drift_side.as_deref(), Some("plan"));

        let _ = call_rt(
            &mut rt,
            None,
            "dirty_buffers",
            json!({ "session": "ed", "paths": [] }),
        );
        let undo_ok = call_rt(
            &mut rt,
            None,
            "undo",
            json!({ "sheets": [sheet_id_2], "plan_token": tok_fresh }),
        );
        assert!(undo_ok.error.is_none(), "{undo_ok:?}");
        assert_eq!(std::fs::read_to_string(dir.path().join("b.txt")).unwrap(), "b1\n");

        // Rewind dry_run emits target_lsn + plan_token and commits cleanly.
        let dry_rew: RewindDryRunResult = call_rt(
            &mut rt,
            None,
            "rewind",
            json!({ "lsn": rec.lsn_before, "dry_run": true }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert_eq!(dry_rew.target_lsn, Some(rec.lsn_before));
        let rew_tok = dry_rew.plan_token.expect("rewind plan_token");
        let rew_ok = call_rt(
            &mut rt,
            None,
            "rewind",
            json!({ "lsn": rec.lsn_before, "plan_token": rew_tok }),
        );
        assert!(rew_ok.error.is_none(), "{rew_ok:?}");
        assert_eq!(std::fs::read_to_string(dir.path().join("a.txt")).unwrap(), "v1\n");

        rt.finish();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn deferred_apply_previews_are_read_only_and_verified_selection_stays_filtered() {
        let dir = init_test_repo();
        let ram = TempDir::new_in("/dev/shm").unwrap();
        if !crate::view_mgr::is_tmpfs_path(ram.path()).unwrap() {
            return;
        }
        std::fs::write(dir.path().join(".sheaf/config.toml"), format!(
            "[views]\nbacking='tmpfs'\ncapture='deferred'\nroot='{}/{{view}}'\n\
             [verify]\ncommand='grep -q updated a.txt && test ! -f scratch.txt'\non_fail='revert'\n",
            ram.path().display()
        )).unwrap();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let spawned = call_rt(&mut rt, None, "view", json!({"action":"spawn","name":"ram"}));
        let root = std::path::Path::new(spawned.result.as_ref().unwrap()["view"]["root"].as_str().unwrap());
        std::fs::write(root.join("a.txt"), "updated\n").unwrap();
        std::fs::write(root.join("scratch.txt"), "unselected\n").unwrap();
        std::fs::write(dir.path().join("main-only.txt"), "main\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        let before = rt.store().next_lsn();
        for action in ["discard", "drop", "promote", "restore"] {
            let resp = call_rt(&mut rt, None, "view", json!({"action":action,"name":"ram","dry_run":true}));
            assert_eq!(resp.error.unwrap().code, codes::INVALID_PARAMS);
        }
        let diff = call_rt(&mut rt, None, "view", json!({"action":"diff","name":"ram"})).result.unwrap();
        let files = diff["files"].as_array().unwrap();
        assert!(!files.iter().any(|f| f["path"] == "main-only.txt"));
        let hunk = &files.iter().find(|f| f["path"] == "a.txt").unwrap()["hunks"][0]["id"];
        let mut apply = json!({"action":"apply","name":"ram","dry_run":true,"hunks":[hunk]});
        let preview = call_rt(&mut rt, None, "view", apply.clone()).result.unwrap();
        assert_eq!(preview["verify"]["passed"], true);
        assert_eq!(preview["excluded_edits"][0]["path"], "scratch.txt");
        assert_eq!(rt.store().next_lsn(), before);
        apply["dry_run"] = json!(false);
        apply["plan_token"] = preview["plan_token"].clone();
        std::fs::write(root.join("a.txt"), "drift\n").unwrap();
        assert!(call_rt(&mut rt, None, "view", apply.clone()).error.is_some());
        assert_eq!(rt.store().next_lsn(), before);
        std::fs::write(root.join("a.txt"), "updated\n").unwrap();
        let applied = call_rt(&mut rt, None, "view", apply);
        assert!(applied.error.is_none(), "{applied:?}");
        assert_eq!(std::fs::read(dir.path().join("a.txt")).unwrap(), b"updated\n");
        assert_eq!(std::fs::read(root.join("scratch.txt")).unwrap(), b"unselected\n");
        assert!(!dir.path().join("scratch.txt").exists());
        let meta = crate::view_mgr::active_views(rt.store().records()).remove("ram").unwrap();
        let disk = crate::view_mgr::inspect_view_disk_state(rt.store(), &meta);
        assert_eq!(disk.pending_capture_paths, ["scratch.txt"]);
        rt.finish();
    }

    #[test]
    fn worker_lease_rebinds_and_detach_survives_reload() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let spawn = json!({"action":"spawn","name":"v","no_git_worktree":true});
        assert!(call_rt(&mut rt, None, "view", spawn).error.is_none());
        let mut worker = json!({"action":"attach_worker","name":"v","worker_id":"w",
            "lease_ttl_s":60,"bind_connection":true,"disconnect_grace_s":0});
        assert!(call_rt(&mut rt, Some(1), "view", worker.clone()).error.is_none());
        rt.view_leases.on_connection_closed(1, Instant::now());
        worker = json!({"action":"renew_lease","name":"v","worker_id":"w"});
        assert!(call_rt(&mut rt, Some(2), "view", worker.clone()).error.is_none());
        rt.view_leases.on_connection_closed(2, Instant::now());
        assert!(rt.view_leases.inspect_worker("v", "w", Instant::now()).unwrap().expired);
        worker["action"] = json!("detach_worker");
        assert!(call_rt(&mut rt, None, "view", worker.clone()).error.is_none());
        rt.finish();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        assert!(rt.view_leases.get_worker("v", "w").is_none());
        worker["action"] = json!("attach_worker");
        assert!(call_rt(&mut rt, None, "view", worker.clone()).error.is_none());
        worker["action"] = json!("renew_lease");
        assert_eq!(call_rt(&mut rt, None, "view", worker).error.unwrap().code, codes::INVALID_PARAMS);
        rt.finish();
    }

    #[test]
    fn view_spawn_leases_renew_disconnect_and_list_work() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        let bad_ttl = call_rt(
            &mut rt,
            Some(7),
            "view",
            json!({ "action": "spawn", "name": "v0", "no_git_worktree": true, "lease_ttl_s": 0 }),
        );
        assert_eq!(bad_ttl.error.unwrap().code, codes::INVALID_PARAMS);

        let bad_ext = call_rt(
            &mut rt,
            Some(7),
            "view",
            json!({ "action": "spawn", "name": "v0", "no_git_worktree": true, "external_ref": "  " }),
        );
        assert_eq!(bad_ext.error.unwrap().code, codes::INVALID_PARAMS);

        let spawned: ViewActionResult = call_rt(
            &mut rt,
            Some(7),
            "view",
            json!({
                "action": "spawn",
                "name": "v1",
                "no_git_worktree": true,
                "policy": "temporary",
                "external_ref": "task-77",
                "lease_id": "lease-77",
                "lease_ttl_s": 120,
                "bind_connection": true,
                "disconnect_grace_s": 5
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert_eq!(spawned.lease_id.as_deref(), Some("lease-77"));
        let view = spawned.view.unwrap();
        assert_eq!(view["external_ref"], json!("task-77"));
        assert_eq!(view["lease"]["lease_id"], json!("lease-77"));
        assert_eq!(view["lease"]["bound_connection"], json!(true));
        assert_eq!(view["lease"]["disconnected"], json!(false));

        // Mismatched lease_id is rejected.
        let wrong_id = call_rt(
            &mut rt,
            Some(7),
            "view",
            json!({ "action": "renew_lease", "name": "v1", "lease_id": "wrong" }),
        );
        assert_eq!(wrong_id.error.unwrap().code, codes::INVALID_PARAMS);

        // Connection 7 closes -> lease enters disconnected grace without rebinding on other conn unless asked.
        rt.view_leases.on_connection_closed(7, Instant::now());
        let list_res: ViewActionResult = call_rt(&mut rt, None, "view", json!({ "action": "list" }))
            .into_typed()
            .unwrap()
            .unwrap();
        let listed = &list_res.views.unwrap()[0];
        assert_eq!(listed["external_ref"], json!("task-77"));
        assert_eq!(listed["lease"]["disconnected"], json!(true));

        // Renew from conn 8 without bind_connection keeps it unbound; with bind_connection: true binds to 8.
        let renewed_unbound: ViewActionResult = call_rt(
            &mut rt,
            Some(8),
            "view",
            json!({ "action": "renew_lease", "name": "v1", "lease_ttl_s": 60 }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert_eq!(renewed_unbound.extra["lease"]["bound_connection"], json!(false));

        let renewed_bound: ViewActionResult = call_rt(
            &mut rt,
            Some(8),
            "view",
            json!({ "action": "renew_lease", "name": "v1", "bind_connection": true }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert_eq!(renewed_bound.extra["lease"]["bound_connection"], json!(true));

        // View without lease fails renew_lease unless lease args are passed.
        let _ = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "spawn", "name": "v2", "no_git_worktree": true }),
        );
        let no_lease = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "renew_lease", "name": "v2" }),
        );
        assert_eq!(no_lease.error.unwrap().code, codes::INVALID_PARAMS);

        // Drop removes lease entry.
        let drop_v1 = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "drop", "name": "v1" }),
        );
        assert!(drop_v1.error.is_none(), "{drop_v1:?}");
        assert!(rt.view_leases.get("v1").is_none());

        let drop_v2 = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "drop", "name": "v2" }),
        );
        assert!(drop_v2.error.is_none(), "{drop_v2:?}");

        rt.finish();
    }

    fn git_cmd(root: &std::path::Path, args: &[&str]) -> std::process::Output {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        out
    }

    fn init_git_test_repo() -> TempDir {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        git_cmd(root, &["init", "-b", "main"]);
        git_cmd(root, &["config", "user.name", "Test User"]);
        git_cmd(root, &["config", "user.email", "test@example.com"]);
        std::fs::write(root.join("a.txt"), "v1\n").unwrap();
        std::fs::write(root.join("b.txt"), "b1\n").unwrap();
        git_cmd(root, &["add", "a.txt", "b.txt"]);
        git_cmd(root, &["commit", "-m", "initial"]);
        let store = sheaf_store::store::Store::init(
            Arc::new(sheaf_store::fs::RealFs),
            root.to_path_buf(),
        )
        .unwrap();
        drop(store);
        dir
    }

    #[test]
    fn linked_restore_publishes_valid_worktree_and_captured_contents() {
        let dir = init_git_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let spawned: ViewActionResult = call_rt(&mut rt, None, "view", json!({
            "action":"spawn", "name":"linked", "no_git_worktree":false
        })).into_typed().unwrap().unwrap();
        let root = std::path::PathBuf::from(spawned.view.unwrap()["root"].as_str().unwrap());
        assert!(root.join(".git").is_file());
        std::fs::remove_dir_all(&root).unwrap();
        let restored = call_rt(&mut rt, None, "view", json!({"action":"restore", "name":"linked"}));
        assert!(restored.error.is_none(), "{restored:?}");
        assert_eq!(std::fs::read(root.join("a.txt")).unwrap(), b"v1\n");
        let top = git_cmd(&root, &["rev-parse", "--show-toplevel"]);
        assert_eq!(std::path::Path::new(String::from_utf8_lossy(&top.stdout).trim()), root);
        let dropped = call_rt(&mut rt, None, "view", json!({"action":"drop", "name":"linked"}));
        assert!(dropped.error.is_none(), "{dropped:?}");
        assert!(!root.exists());
    }

    #[test]
    fn watcher_does_not_attribute_writes_during_a_new_git_lock_to_a_lease() {
        let dir = init_git_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let lease: AttributionLeaseResult = call_rt(&mut rt, Some(10), "attribution_lease", json!({
            "action":"begin", "actor":"agent/leased", "session":"s", "bind_connection":true
        })).into_typed().unwrap().unwrap();
        assert!(lease.trusted);
        std::fs::write(dir.path().join(".git/index.lock"), "").unwrap();
        let start = rt.store().records().len();
        std::fs::write(dir.path().join("a.txt"), "new contents\n").unwrap();
        rt.fast_queue_barrier().unwrap();
        let sheet = rt.store().records()[start..].iter().find_map(|entry| match &entry.record {
            sheaf_store::record::Record::Sheet(sheet) => Some(sheet),
            _ => None,
        }).expect("the watcher captured the edit");
        let tl = rt.store().timeline();
        assert_eq!(tl.actors().name(tl.sheet_effective_actor(sheet)), Some("unknown"));
    }

    #[test]
    fn purge_removes_unreferenced_lower_images_but_not_on_preview() {
        let dir = init_test_repo();
        std::fs::write(dir.path().join("a.txt"), "secret-1234\n").unwrap();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let lower = dir.path().join(".sheaf/derived/lower-snapshots/old");
        std::fs::create_dir_all(&lower).unwrap();
        std::fs::write(lower.join("a.txt"), "secret-1234\n").unwrap();
        for preview in [true, false] {
            let result = call_rt(&mut rt, None, "purge", json!({
                "pattern":"secret-1234", "live":true, "dry_run":preview
            }));
            assert!(result.error.is_none(), "{result:?}");
            assert_eq!(lower.exists(), preview);
        }
    }

    #[test]
    fn view_spawn_from_and_refresh_modes_preserve_dto_compat() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // Create historical chapter `ch1` at a.txt="v2\n", then advance trunk to "v3\n".
        std::fs::write(dir.path().join("a.txt"), "v2\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        assert!(
            call_rt(&mut rt, None, "chapter", json!({ "label": "ch1" }))
                .error
                .is_none()
        );
        std::fs::write(dir.path().join("a.txt"), "v3\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());

        // Spawn view `v_hist` from historical chapter `ch1`.
        let hist_spawn: ViewActionResult = call_rt(
            &mut rt,
            None,
            "view",
            json!({
                "action": "spawn",
                "name": "v_hist",
                "from": "ch1",
                "no_git_worktree": true,
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        let hist_root = std::path::PathBuf::from(
            hist_spawn.view.as_ref().unwrap()["root"].as_str().unwrap(),
        );
        assert_eq!(std::fs::read_to_string(hist_root.join("a.txt")).unwrap(), "v2\n");

        // Spawn live view `v_live` at trunk ("v3\n", "b1\n").
        let live_spawn: ViewActionResult = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "spawn", "name": "v_live", "no_git_worktree": true }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        let live_root = std::path::PathBuf::from(
            live_spawn.view.as_ref().unwrap()["root"].as_str().unwrap(),
        );

        // Advance trunk on b.txt, while view edits both a.txt (clean) and b.txt (collision).
        std::fs::write(dir.path().join("b.txt"), "b2\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        std::fs::write(live_root.join("a.txt"), "view-a\n").unwrap();
        std::fs::write(live_root.join("b.txt"), "view-b\n").unwrap();

        // Default refresh aborts cleanly on diverged collision while preserving both DTO shapes.
        let abort_resp = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "refresh", "name": "v_live" }),
        );
        assert!(abort_resp.error.is_none(), "{abort_resp:?}");
        let abort_val = abort_resp.result.clone().unwrap();
        let abort_refresh: ViewRefreshResult = serde_json::from_value(abort_val.clone()).unwrap();
        let abort_action: ViewActionResult = serde_json::from_value(abort_val).unwrap();
        assert_eq!(abort_action.action.as_deref(), Some("refresh"));
        assert_eq!(abort_refresh.extra.get("aborted"), Some(&json!(true)));
        let diverged = abort_refresh.extra["diverged"].as_array().unwrap();
        assert!(diverged.iter().any(|v| v == "b.txt"), "{diverged:?}");
        assert_eq!(
            std::fs::read_to_string(live_root.join("b.txt")).unwrap(),
            "view-b\n"
        );

        // Dry-run with keep_diverged reports kept_diverged_paths without touching disk.
        let dry_keep: ViewRefreshResult = call_rt(
            &mut rt,
            None,
            "view",
            json!({
                "action": "refresh",
                "name": "v_live",
                "dry_run": true,
                "keep_diverged": true,
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(dry_keep.dry_run);
        assert_eq!(dry_keep.kept_diverged_paths, vec!["b.txt"]);
        assert_eq!(
            std::fs::read_to_string(live_root.join("b.txt")).unwrap(),
            "view-b\n"
        );

        // reset_paths resolves b.txt back to trunk while preserving clean view edit to a.txt.
        let reset_res: ViewRefreshResult = call_rt(
            &mut rt,
            None,
            "view",
            json!({
                "action": "refresh",
                "name": "v_live",
                "reset_paths": ["b.txt"],
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(!reset_res.dry_run);
        assert_ne!(reset_res.extra.get("aborted"), Some(&json!(true)));
        assert_eq!(reset_res.reset_paths, vec!["b.txt"]);
        assert_eq!(std::fs::read_to_string(live_root.join("b.txt")).unwrap(), "b2\n");
        assert_eq!(
            std::fs::read_to_string(live_root.join("a.txt")).unwrap(),
            "view-a\n"
        );

        // Clean FF refresh on v_clean updates non-diverged path automatically.
        let _clean_spawn: ViewActionResult = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "spawn", "name": "v_clean", "no_git_worktree": true }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        std::fs::write(dir.path().join("a.txt"), "v4\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        let ff_res: ViewRefreshResult = call_rt(
            &mut rt,
            None,
            "view",
            json!({ "action": "refresh", "name": "v_clean" }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert_eq!(ff_res.refreshed_paths, vec!["a.txt"]);
        assert!(ff_res.extra.get("view_uid").and_then(Value::as_str).is_some());

        for name in ["v_hist", "v_live", "v_clean"] {
            assert!(
                call_rt(&mut rt, None, "view", json!({ "action": "drop", "name": name }))
                    .error
                    .is_none()
            );
        }
        rt.finish();
    }

    #[test]
    fn commit_chapters_and_log_folding_work_end_to_end() {
        let dir = init_git_test_repo();
        let mut rt =
            Runtime::startup_headless(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // Mutually exclusive / invalid combinations are rejected cleanly.
        assert_eq!(
            call_rt(&mut rt, None, "commit", json!({ "chapters": [] }))
                .error
                .unwrap()
                .code,
            codes::INVALID_PARAMS
        );
        assert_eq!(
            call_rt(
                &mut rt,
                None,
                "commit",
                json!({ "chapters": ["c1"], "range": "1..2" }),
            )
            .error
            .unwrap()
            .code,
            codes::INVALID_PARAMS
        );
        assert_eq!(
            call_rt(&mut rt, None, "commit", json!({ "mode": "stack" }))
                .error
                .unwrap()
                .code,
            codes::INVALID_PARAMS
        );

        // Record c1, c2, and an uncommitted third chapter ch-open.
        std::fs::write(dir.path().join("a.txt"), "v2\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        assert!(
            call_rt(
                &mut rt,
                None,
                "chapter",
                json!({ "label": "c1", "external_ref": "pr-42" }),
            )
            .error
            .is_none()
        );

        std::fs::write(dir.path().join("b.txt"), "b2\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        assert!(
            call_rt(&mut rt, None, "chapter", json!({ "label": "c2" }))
                .error
                .is_none()
        );

        std::fs::write(dir.path().join("c.txt"), "open\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        assert!(
            call_rt(&mut rt, None, "chapter", json!({ "label": "ch-open" }))
                .error
                .is_none()
        );

        // Before CommitFrames exist, `log` keeps all chapters unfolded and has no commit_frame.
        let pre_log: LogResult = call_rt(&mut rt, None, "log", json!({}))
            .into_typed()
            .unwrap()
            .unwrap();
        assert!(
            !pre_log.entries.iter().any(|e| e["kind"] == "commit_frame"),
            "unexpected commit_frame before commits"
        );
        let pre_chapters: Vec<&str> = pre_log
            .entries
            .iter()
            .filter(|e| e["kind"] == "chapter")
            .filter_map(|e| e["label"].as_str())
            .collect();
        assert!(pre_chapters.contains(&"c1") && pre_chapters.contains(&"c2") && pre_chapters.contains(&"ch-open"));

        // Dry-run chapter commit leaves Git HEAD unchanged.
        let dry_commit = call_rt(
            &mut rt,
            None,
            "commit",
            json!({ "chapters": ["c1", "c2"], "mode": "squash", "dry_run": true }),
        );
        assert!(dry_commit.error.is_none(), "{dry_commit:?}");
        assert_eq!(dry_commit.result.unwrap()["dry_run"], json!(true));
        let rev_count_before = git_cmd(dir.path(), &["rev-list", "--count", "HEAD"]);
        assert_eq!(String::from_utf8_lossy(&rev_count_before.stdout).trim(), "1");

        // Enable stream observation so we verify `commit_frame` event emission on durable commit.
        rt.set_external_stream_active(true);

        // Stack-commit c1 and c2 while leaving uncommitted live worktree intact.
        let real_commit = call_rt(
            &mut rt,
            None,
            "commit",
            json!({ "chapters": ["c1", "c2"], "mode": "stack" }),
        );
        assert!(real_commit.error.is_none(), "{real_commit:?}");
        let emitted = rt.drain_stream_events();
        assert!(
            emitted.iter().any(|e| e.event == "commit_frame"),
            "expected commit_frame StreamEvent in {emitted:?}"
        );
        assert!(
            emitted.iter().any(|e| e.event == "chapter_close"),
            "expected chapter_close StreamEvent in {emitted:?}"
        );
        let commit_val = real_commit.result.unwrap();
        assert_eq!(commit_val["committed"], json!(true));
        assert_eq!(commit_val["commits"].as_array().unwrap().len(), 2);
        assert_eq!(commit_val["live_worktree_preserved"], json!(true));
        assert_eq!(
            std::fs::read_to_string(dir.path().join("c.txt")).unwrap(),
            "open\n"
        );
        let rev_count_after = git_cmd(dir.path(), &["rev-list", "--count", "HEAD"]);
        assert_eq!(String::from_utf8_lossy(&rev_count_after.stdout).trim(), "3");

        // Default `log` (expand=false) folds c1/c2 under CommitFrames while ch-open stays top-level.
        let folded_log: LogResult = call_rt(&mut rt, None, "log", json!({}))
            .into_typed()
            .unwrap()
            .unwrap();
        let frame_entries: Vec<&Value> = folded_log
            .entries
            .iter()
            .filter(|e| e["kind"] == "commit_frame")
            .collect();
        assert_eq!(frame_entries.len(), 2);
        assert!(frame_entries.iter().all(|e| e["folded"] == json!(true)));
        let top_chapters_folded: Vec<&str> = folded_log
            .entries
            .iter()
            .filter(|e| e["kind"] == "chapter")
            .filter_map(|e| e["label"].as_str())
            .collect();
        assert_eq!(top_chapters_folded, vec!["ch-open"]);

        // `log { expand: true }` unfolds collapsed chapters at top-level.
        let expanded_log: LogResult = call_rt(&mut rt, None, "log", json!({ "expand": true }))
            .into_typed()
            .unwrap()
            .unwrap();
        let top_chapters_expanded: Vec<&str> = expanded_log
            .entries
            .iter()
            .filter(|e| e["kind"] == "chapter")
            .filter_map(|e| e["label"].as_str())
            .collect();
        assert!(top_chapters_expanded.contains(&"c1"));
        assert!(top_chapters_expanded.contains(&"c2"));
        assert!(top_chapters_expanded.contains(&"ch-open"));

        rt.finish();
    }

    #[test]
    fn reconcile_and_attribute_and_attribution_lease_phase_b_work() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // Tier 1: digest-verified attribution syncs observed state & updates effective actor.
        let new_bytes = b"reconciled-by-agent\n";
        std::fs::write(dir.path().join("a.txt"), new_bytes).unwrap();
        let digest = sheaf_core::blob::hash_hex(&sheaf_core::blob::hash_bytes(new_bytes));
        let attr_res: ReconcileAndAttributeResult = call_rt(
            &mut rt,
            None,
            "reconcile_and_attribute",
            json!({
                "actor": "agent/reconciler",
                "session": "sess-rec",
                "expected_writes": [{ "path": "a.txt", "blake3": digest }],
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert_eq!(attr_res.attributed_paths, vec!["a.txt"]);
        assert_eq!(attr_res.attributed_sheets.len(), 1);
        assert!(attr_res.unmatched_paths.is_empty());
        let attr_lsn = attr_res.attributed_sheets[0];

        // Subsequent reconcile must not produce a duplicate sheet because sync_observed_path ran.
        let rec_after: ReconcileResult = call_rt(&mut rt, None, "reconcile", json!({}))
            .into_typed()
            .unwrap()
            .unwrap();
        assert!(
            rec_after.committed_sheets.is_empty(),
            "sync_observed_path should prevent duplicate sheet: {:?}",
            rec_after.committed_sheets
        );

        // `log` reflects effective actor (`sheet_effective_actor`) rather than raw `unknown`.
        let log_res: LogResult = call_rt(&mut rt, None, "log", json!({}))
            .into_typed()
            .unwrap()
            .unwrap();
        let sheet_entry = log_res
            .entries
            .iter()
            .find(|e| e["kind"] == "sheet" && e["lsn"] == json!(attr_lsn))
            .expect("attributed sheet in log");
        assert_eq!(sheet_entry["actor"], json!("agent/reconciler"));

        // Tier 2: attribution_lease begin / watcher write capture / end + connection-close release.
        let lease_begin: AttributionLeaseResult = call_rt(
            &mut rt,
            Some(10),
            "attribution_lease",
            json!({
                "action": "begin",
                "actor": "agent/leased",
                "session": "s-lease",
                "bind_connection": true,
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(lease_begin.active);
        assert!(lease_begin.trusted);
        assert_eq!(lease_begin.actor.as_deref(), Some("agent/leased"));
        assert!(lease_begin.lease_id.is_some());

        let lsn_before_write = rt.last_lsn();
        std::fs::write(dir.path().join("b.txt"), "leased-write\n").unwrap();
        for _ in 0..40 {
            let _ = rt.fast_queue_barrier();
            if rt.last_lsn() > lsn_before_write {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }

        let lease_end: AttributionLeaseResult = call_rt(
            &mut rt,
            Some(10),
            "attribution_lease",
            json!({ "action": "end", "session": "s-lease", "lease_id": lease_begin.lease_id }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(!lease_end.active);
        assert!(lease_end.trusted);
        assert!(!lease_end.attributed_sheets.is_empty());

        let leased_lsn = lease_end.attributed_sheets[0];
        let log_after_lease: LogResult = call_rt(&mut rt, None, "log", json!({}))
            .into_typed()
            .unwrap()
            .unwrap();
        let leased_entry = log_after_lease
            .entries
            .iter()
            .find(|e| e["kind"] == "sheet" && e["lsn"] == json!(leased_lsn))
            .expect("leased sheet in log");
        assert_eq!(leased_entry["actor"], json!("agent/leased"));

        // Foreign dirty buffer downgrades lease attribution.
        assert!(
            call_rt(
                &mut rt,
                None,
                "dirty_buffers",
                json!({ "session": "other-ed", "paths": ["a.txt"] }),
            )
            .error
            .is_none()
        );
        let begin_dirty: AttributionLeaseResult = call_rt(
            &mut rt,
            Some(42),
            "attribution_lease",
            json!({
                "action": "begin",
                "actor": "agent/dirty-check",
                "session": "s-dirty",
                "bind_connection": true,
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(begin_dirty.active);
        let lsn_before_dirty = rt.last_lsn();
        std::fs::write(dir.path().join("a.txt"), "dirty-overlap-write\n").unwrap();
        for _ in 0..40 {
            let _ = rt.fast_queue_barrier();
            if rt.last_lsn() > lsn_before_dirty {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let end_dirty: AttributionLeaseResult = call_rt(
            &mut rt,
            Some(42),
            "attribution_lease",
            json!({ "action": "end", "session": "s-dirty" }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(!end_dirty.trusted, "{end_dirty:?}");
        assert!(end_dirty.downgrade_reason.is_some(), "{end_dirty:?}");
        assert!(
            end_dirty.ambiguous_paths.iter().any(|p| p == "a.txt"),
            "{end_dirty:?}"
        );
        assert!(
            call_rt(
                &mut rt,
                None,
                "dirty_buffers",
                json!({ "session": "other-ed", "paths": [] }),
            )
            .error
            .is_none()
        );

        // Disconnecting conn 42 releases its bound attribution lease via drain_closed_connections.
        let begin_conn_close: AttributionLeaseResult = call_rt(
            &mut rt,
            Some(42),
            "attribution_lease",
            json!({
                "action": "begin",
                "actor": "agent/conn-close",
                "session": "s-close",
                "bind_connection": true,
            }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(begin_conn_close.active);
        rt.drain_closed_connections(&[42]);
        let after_disconnect: AttributionLeaseResult = call_rt(
            &mut rt,
            None,
            "attribution_lease",
            json!({ "action": "status" }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(!after_disconnect.active);

        // Cancel invalidates an active lease explicitly.
        let begin_cancel: AttributionLeaseResult = call_rt(
            &mut rt,
            None,
            "attribution_lease",
            json!({ "action": "begin", "actor": "agent/cancel", "session": "s-cancel" }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(begin_cancel.active);
        let cancelled: AttributionLeaseResult = call_rt(
            &mut rt,
            None,
            "attribution_lease",
            json!({ "action": "cancel", "session": "s-cancel" }),
        )
        .into_typed()
        .unwrap()
        .unwrap();
        assert!(!cancelled.active);

        rt.finish();
    }

    #[test]
    fn subscribe_streaming_and_lifecycle_events_work_with_runtime() {
        // Part A: zero-work gate when subscriber_count == 0, and queued StreamEvents once active.
        let dir = init_test_repo();
        let mut rt = Runtime::startup_headless(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        assert!(!rt.has_stream_subscribers());
        std::fs::write(dir.path().join("a.txt"), "v2\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        assert!(rt.drain_stream_events().is_empty());

        let sub_resp = call_rt(&mut rt, Some(1), "subscribe", json!({}));
        assert!(sub_resp.error.is_none(), "{sub_resp:?}");
        assert_eq!(sub_resp.result.unwrap()["subscribed"], json!(true));
        assert!(rt.has_stream_subscribers());

        std::fs::write(dir.path().join("a.txt"), "v3\n").unwrap();
        assert!(call_rt(&mut rt, None, "reconcile", json!({})).error.is_none());
        assert!(
            call_rt(&mut rt, None, "chapter", json!({ "label": "ch-stream" }))
                .error
                .is_none()
        );
        assert!(
            call_rt(
                &mut rt,
                None,
                "view",
                json!({ "action": "spawn", "name": "v-stream", "no_git_worktree": true }),
            )
            .error
            .is_none()
        );
        assert!(
            call_rt(
                &mut rt,
                None,
                "view",
                json!({ "action": "refresh", "name": "v-stream" }),
            )
            .error
            .is_none()
        );
        assert!(
            call_rt(
                &mut rt,
                None,
                "view",
                json!({ "action": "drop", "name": "v-stream" }),
            )
            .error
            .is_none()
        );

        let events = rt.drain_stream_events();
        let kinds: Vec<&str> = events.iter().map(|e| e.event.as_str()).collect();
        for expected in [
            "sheet",
            "reconcile",
            "chapter_open",
            "view_spawn",
            "view_refresh",
            "view_drop",
        ] {
            assert!(
                kinds.contains(&expected),
                "missing stream event {expected:?} in {kinds:?}"
            );
        }
        rt.finish();

        // Part B: end-to-end PersistentClient::subscribe over live ControlServer + Runtime::event_loop.
        let sock_dir = init_test_repo();
        let mut live_rt =
            Runtime::startup(sock_dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let root_path = sock_dir.path().to_path_buf();
        let handle = std::thread::spawn(move || {
            let _ = live_rt.event_loop();
            live_rt.finish();
        });

        let sub_client = sheaf_protocol::PersistentClient::connect(&root_path).unwrap();
        let (ack, mut subscriber) = sub_client
            .subscribe(&SubscribeParams {
                roots: None,
                events: Some(vec![
                    "sheet".into(),
                    "chapter_open".into(),
                    "view_spawn".into(),
                ]),
                since_lsn: None,
            })
            .unwrap();
        assert_eq!(ack.result.unwrap()["subscribed"], json!(true));

        let mut rpc_client = sheaf_protocol::PersistentClient::connect(&root_path).unwrap();
        std::fs::write(root_path.join("a.txt"), "live-stream\n").unwrap();
        let rec_ack = rpc_client
            .call_raw(&Request::new(10, "reconcile", json!({})))
            .unwrap();
        assert!(rec_ack.error.is_none(), "{rec_ack:?}");
        let ch_ack = rpc_client
            .call_raw(&Request::new(11, "chapter", json!({ "label": "ch-live" })))
            .unwrap();
        assert!(ch_ack.error.is_none(), "{ch_ack:?}");
        let view_ack = rpc_client
            .call_raw(&Request::new(
                12,
                "view",
                json!({ "action": "spawn", "name": "v-live-stream", "no_git_worktree": true }),
            ))
            .unwrap();
        assert!(view_ack.error.is_none(), "{view_ack:?}");

        let mut received_kinds = Vec::new();
        for _ in 0..3 {
            let ev = subscriber
                .next_event(Some(Duration::from_secs(3)))
                .unwrap()
                .expect("expected live stream event");
            received_kinds.push(ev.event);
        }
        assert!(received_kinds.contains(&"sheet".to_owned()), "{received_kinds:?}");
        assert!(
            received_kinds.contains(&"chapter_open".to_owned()),
            "{received_kinds:?}"
        );
        assert!(
            received_kinds.contains(&"view_spawn".to_owned()),
            "{received_kinds:?}"
        );

        let _ = rpc_client.call_raw(&Request::new(99, "shutdown", json!({})));
        drop(subscriber);
        drop(rpc_client);
        handle.join().unwrap();
    }

    // -- range diff ------------------------------------------------------------

    /// The highest sheet Lsn in the log: the end of the import batch, so
    /// every fixture file is present at that ref regardless of whether the
    /// import committed one or several transactions.
    fn import_end_lsn(rt: &mut Runtime) -> u64 {
        let resp = call_rt(rt, None, "log", json!({}));
        assert!(resp.error.is_none(), "{resp:?}");
        let log = resp.result.clone().unwrap();
        log["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["kind"] == json!("sheet"))
            .filter_map(|entry| entry["lsn"].as_u64())
            .max()
            .expect("import sheets")
    }

    fn diff_ok(rt: &mut Runtime, params: Value) -> Value {
        let resp = call_rt(rt, None, "diff", params);
        assert!(resp.error.is_none(), "{resp:?}");
        resp.result.clone().unwrap()
    }

    #[test]
    fn diff_equal_refs_serves_point_snapshot_without_include_unchanged() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let import_end = import_end_lsn(&mut rt);

        // The VS Code snapshot provider and the Neovim snapshot viewer both
        // issue exactly this request — path-specific, equal refs, no
        // include_unchanged — when opening grep/history results. The
        // point-in-time snapshot contract must hold.
        let diff = diff_ok(
            &mut rt,
            json!({ "path": "a.txt", "from": import_end, "to": import_end }),
        );
        let files = diff["files"].as_array().unwrap();
        assert_eq!(files.len(), 1, "equal-ref diff must serve the snapshot: {diff}");
        assert_eq!(files[0]["path"], json!("a.txt"));
        assert_eq!(files[0]["changed"], json!(false));
        assert_eq!(files[0]["before"]["text"], json!("v1\n"));
        assert_eq!(files[0]["after"]["text"], json!("v1\n"));
        assert_eq!(files[0]["unified_diff"], Value::Null);

        let diff = diff_ok(&mut rt, json!({ "from": import_end, "to": import_end }));
        assert_eq!(diff["files"], json!([]), "unfiltered equal refs have no changes");
        let diff = diff_ok(&mut rt, json!({
            "path":"a.txt", "from":import_end, "to":import_end, "include_unchanged":false
        }));
        assert_eq!(diff["files"], json!([]));
    }

    #[test]
    fn diff_reports_renames_on_both_endpoint_paths() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let import_end = import_end_lsn(&mut rt);

        // A pure rename changes only the directory mask.
        std::fs::rename(dir.path().join("a.txt"), dir.path().join("moved.txt")).unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");

        // The old endpoint path must still match the renamed file ...
        let diff = diff_ok(&mut rt, json!({ "path": "a.txt", "from": import_end }));
        let files = diff["files"].as_array().unwrap();
        assert_eq!(files.len(), 1, "old-path filter must match a renamed file: {diff}");
        assert_eq!(files[0]["path"], json!("moved.txt"));
        assert_eq!(files[0]["changed"], json!(true));
        assert_eq!(files[0]["before"]["text"], json!("v1\n"));
        assert_eq!(files[0]["after"]["text"], json!("v1\n"));
        assert_eq!(files[0]["unified_diff"], Value::Null);

        // ... and the new endpoint path must match as well.
        let diff = diff_ok(&mut rt, json!({ "path": "moved.txt", "from": import_end }));
        assert_eq!(diff["files"].as_array().unwrap().len(), 1, "{diff}");
    }

    #[test]
    fn diff_reports_deletions_with_historical_path() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();
        let import_end = import_end_lsn(&mut rt);

        // A pure unlink changes only the directory mask.
        std::fs::remove_file(dir.path().join("b.txt")).unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");

        let diff = diff_ok(&mut rt, json!({ "path": "b.txt", "from": import_end }));
        let files = diff["files"].as_array().unwrap();
        assert_eq!(files.len(), 1, "deleted file must stay visible: {diff}");
        assert_eq!(files[0]["path"], json!("b.txt"));
        assert_eq!(files[0]["changed"], json!(true));
        assert_eq!(files[0]["before"]["text"], json!("b1\n"));
        assert_eq!(files[0]["after"], Value::Null);
        let unified = files[0]["unified_diff"].as_str().expect("deletion diff");
        assert!(unified.contains("+++ /dev/null"), "{unified}");
    }

    #[test]
    fn diff_enforces_serialized_budget_prospectively() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // Raw unified diff under the 512 KiB bound, JSON-escaped entry over
        // the 768 KiB cap: the entry must be omitted with truncation
        // reported, never appended past the advertised bound.
        let big = "\"".repeat(400 * 1024);
        std::fs::write(dir.path().join("big.txt"), &big).unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");

        let diff = diff_ok(&mut rt, json!({}));
        let files = diff["files"].as_array().unwrap();
        assert_eq!(files.len(), 2, "only the small entries fit: {diff}");
        assert_eq!(diff["truncated"], json!(true));
        assert_eq!(diff["omitted_count"], json!(1));
        let omitted: Vec<&str> = diff["omitted_paths"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|path| path.as_str())
            .collect();
        assert_eq!(omitted, ["big.txt"], "{diff}");
    }

    #[test]
    fn diff_omits_entry_crossing_serialized_budget() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // The first escaped payload fits under the 768 KiB cap; the final
        // entry crosses it and must be dropped instead of overshooting.
        let big1 = "\"".repeat(300 * 1024);
        std::fs::write(dir.path().join("big1.txt"), &big1).unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");
        let big2 = "\"".repeat(100 * 1024);
        std::fs::write(dir.path().join("big2.txt"), &big2).unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");

        let diff = diff_ok(&mut rt, json!({}));
        let files = diff["files"].as_array().unwrap();
        let paths: Vec<&str> = files
            .iter()
            .filter_map(|entry| entry["path"].as_str())
            .collect();
        assert!(paths.contains(&"big1.txt"), "{diff}");
        assert!(!paths.contains(&"big2.txt"), "{diff}");
        assert_eq!(diff["truncated"], json!(true));
        assert_eq!(diff["omitted_count"], json!(1));
        let omitted: Vec<&str> = diff["omitted_paths"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|path| path.as_str())
            .collect();
        assert_eq!(omitted, ["big2.txt"], "{diff}");
    }

    #[test]
    fn diff_reports_per_file_text_and_diff_omissions() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // Raw unified diff above the 512 KiB budget, text above the 64 KiB
        // inline bound: the entry itself fits, so it must be included with
        // explicit omission reasons instead of silent empty content.
        let wide = "x".repeat(600 * 1024);
        std::fs::write(dir.path().join("wide.txt"), &wide).unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");

        let diff = diff_ok(&mut rt, json!({}));
        let files = diff["files"].as_array().unwrap();
        let wide = files
            .iter()
            .find(|entry| entry["path"].as_str() == Some("wide.txt"))
            .expect("wide.txt entry");
        assert_eq!(wide["unified_diff"], Value::Null);
        assert_eq!(wide["diff_omitted"], json!(true));
        assert_eq!(wide["text_omitted"]["after"], json!("inline_limit"));
        assert!(wide["after"].get("text").is_none(), "{wide:?}");
        assert_eq!(diff["truncated"], json!(true));
    }

    #[test]
    fn diff_reports_text_budget_exhaustion_per_file() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        // Six 45 KiB text files exhaust the 256 KiB cumulative text
        // allowance on the last one, which must be reported instead of
        // rendering as an empty side.
        for i in 1..=6 {
            let name = format!("fill{i}.txt");
            let content = "a".repeat(45 * 1024);
            std::fs::write(dir.path().join(&name), &content).unwrap();
            let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
            assert!(rec_resp.error.is_none(), "{rec_resp:?}");
        }

        let diff = diff_ok(&mut rt, json!({}));
        let files = diff["files"].as_array().unwrap();
        assert_eq!(diff["truncated"], json!(true), "{diff}");
        for i in 1..=5 {
            let fill = files
                .iter()
                .find(|entry| entry["path"].as_str() == Some(format!("fill{i}.txt").as_str()))
                .expect("fill entry");
            assert_eq!(
                fill["after"]["text"].as_str().map(str::len),
                Some(45 * 1024),
                "fill{i} text must inline: {fill:?}"
            );
        }
        let fill6 = files
            .iter()
            .find(|entry| entry["path"].as_str() == Some("fill6.txt"))
            .expect("fill6 entry");
        assert_eq!(fill6["text_omitted"]["after"], json!("budget"));
        assert!(fill6["after"].get("text").is_none(), "{fill6:?}");
        assert_eq!(fill6["after"]["kind"], json!("text"));
    }

    #[test]
    fn diff_surfaces_expired_history_after_retention() {
        let dir = init_test_repo();
        let mut rt = Runtime::startup(dir.path().to_path_buf(), BackendChoice::Watcher).unwrap();

        std::fs::write(dir.path().join("a.txt"), "v2\n").unwrap();
        let rec_resp = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec_resp.error.is_none(), "{rec_resp:?}");
        let log_resp = call_rt(&mut rt, None, "log", json!({}));
        assert!(log_resp.error.is_none(), "{log_resp:?}");
        let log = log_resp.result.clone().unwrap();
        let lsns: Vec<u64> = log["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["kind"] == json!("sheet") && entry["path"] == json!("a.txt"))
            .filter_map(|entry| entry["lsn"].as_u64())
            .collect();
        let (&import_lsn, &v2_lsn) = (lsns.iter().min().unwrap(), lsns.iter().max().unwrap());
        assert!(v2_lsn > import_lsn, "a.txt history: {lsns:?}");

        // The horizon is exclusive. Advance it past both a.txt edits so
        // the import mask names only part of the rewritten range.
        std::fs::write(dir.path().join("b.txt"), "b2\n").unwrap();
        let rec = call_rt(&mut rt, None, "reconcile", json!({}));
        assert!(rec.error.is_none(), "{rec:?}");
        let gc_resp = call_rt(&mut rt, None, "gc", json!({ "horizon_days": 0 }));
        assert!(gc_resp.error.is_none(), "{gc_resp:?}");
        let gc = gc_resp.result.clone().unwrap();
        assert!(gc["regeneses_applied"].as_u64().unwrap_or(0) >= 1, "{gc}");

        // A single expired endpoint must refuse the entire range.
        let resp = call_rt(&mut rt, None, "diff", json!({ "from": import_lsn, "to": v2_lsn }));
        let err = resp
            .error
            .as_ref()
            .unwrap_or_else(|| panic!("expired diff must error, got {resp:?}"));
        assert_eq!(err.code, codes::EXPIRED_REFERENCE, "{err:?}");
    }
}

