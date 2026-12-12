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

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};

use sheaf_capture::ring::RecoveryRing;
use sheaf_core::chapter::ActorScope;
use sheaf_core::content::Resolved;
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::{FileId, Lsn};
use sheaf_core::sheet::SheetFlags;
use sheaf_core::timeline::Target;
use sheaf_protocol::{Request, Response, codes};
use sheaf_store::exec::ExecReport;
use sheaf_store::store::StoreError;

use crate::capture::classify_commit_uncertain;
use crate::error::{
    bytes_hash, daemon_error_to_rpc, drift_json, exec_error_to_rpc, invalid_params,
    io_error_to_rpc, plan_error_to_rpc, root_json, store_error_to_rpc, store_uncertain_error,
};
use crate::runtime::Runtime;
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
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiffParams {
    path: Option<String>,
    from: Option<Lsn>,
    to: Option<Lsn>,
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
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToggleParams {
    sheets: Option<Vec<u64>>,
    chapter: Option<String>,
    op_group: Option<u64>,
    force: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RewindParams {
    lsn: Lsn,
    path: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiscardParams {
    count: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpParams {
    force: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DownParams {
    lazy: Option<bool>,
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
            "status" => self.method_status(),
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
            other => Err(sheaf_protocol::RpcError {
                code: codes::METHOD_NOT_FOUND.to_owned(),
                message: format!("unknown method {other:?}"),
                data: None,
            }),
        }
    }

    // -- status -------------------------------------------------------------

    fn method_status(&self) -> Result<Value, sheaf_protocol::RpcError> {
        let timeline = self.store().timeline();
        let paths = timeline
            .path_state(0)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let conflicts = timeline
            .open_conflicts(0)
            .map_err(|err| internal(format!("open conflicts unavailable: {err}")))?
            .len();
        let root = self.root().to_path_buf();
        // Holder scan is best-effort: a failed scan reports null, never fakes
        // an empty list.
        let holders = match sheaf_capture::fuse::busy_holders(&root) {
            Ok(holders) => holders_json(&holders),
            Err(err) => {
                tracing::warn!(error = %err, "holder scan failed");
                Value::Null
            }
        };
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
        let watch_dirs = if backend == "watcher" {
            self.watcher_watch_count()
        } else {
            watch_dirs
        };
        let stats = self.stats();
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
        let actors = timeline.actors();
        let mut entries: Vec<Value> = Vec::new();
        for file in timeline.file_ids() {
            let path = paths.path_of(file).map(|path| path.as_str().to_owned());
            let Some(dag) = timeline.file_dag(file) else {
                continue;
            };
            for sheet in dag.iter() {
                entries.push(json!({
                    "lsn": sheet.id,
                    "kind": "sheet",
                    "file_id": file,
                    "path": path,
                    "actor": actors.name(sheet.actor),
                    "op_group": timeline.op_group_of(sheet.id).or(sheet.op_group),
                    "flags": {
                        "stale_write": sheet.flags.contains(SheetFlags::STALE_WRITE),
                        "conflict": sheet.flags.contains(SheetFlags::CONFLICT),
                    },
                    "content_kind": views::content_kind_name(&sheet.payload),
                    "size": views::sheet_size(sheet),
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
        // Newest first.
        entries.sort_by_key(|entry| entry["lsn"].as_u64().unwrap_or(0));
        entries.reverse();
        if let Some(filter) = &filter {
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

    /// Real before/after projections at two Lsns (default: genesis -> live).
    fn method_diff(&self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: DiffParams = parse_params(params)?;
        let to = params.to.unwrap_or_else(|| self.store().timeline().last_lsn());
        let from = params.from.unwrap_or(0);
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
        let timeline = self.store().timeline();
        let paths = timeline
            .path_state(0)
            .map_err(|err| internal(format!("path state unavailable: {err}")))?;
        let mut files = Vec::new();
        let mut text_budget: i64 = MAX_DIFF_TEXT_BYTES as i64;
        let mut truncated = false;
        for file in timeline.file_ids() {
            if files.len() >= MAX_DIFF_FILES {
                truncated = true;
                break;
            }
            let before = self.project_at(file, from)?;
            let after = self.project_at(file, to)?;
            if before.is_none() && after.is_none() {
                continue;
            }
            if let Some(filter) = &filter {
                let under = paths
                    .path_of(file)
                    .is_some_and(|path| path.starts_with(filter));
                if !under {
                    continue;
                }
            }
            files.push(json!({
                "path": paths.path_of(file).map(|path| json!(path.as_str())).unwrap_or(Value::Null),
                "file_id": file,
                "changed": before != after,
                "before": views::image_json(before.as_ref(), &mut text_budget),
                "after": views::image_json(after.as_ref(), &mut text_budget),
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
        let (Some(dag), Some(tree)) = (timeline.file_dag(file), timeline.file_tree(file)) else {
            return Ok(None);
        };
        let resolved = sheaf_core::content::resolve(dag, tree, &mask, self.store().blobs())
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
        let fuse = self.fuse_state().is_some();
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
        let chapter = self
            .store_mut()
            .stamp_chapter(&params.label, ActorScope::All)
            .map_err(store_error_to_rpc)?;
        Ok(json!({
            "root": root_json(self.root()),
            "chapter": {
                "id": chapter.id,
                "lsn": chapter.lsn,
                "label": chapter.label,
                "scope": "all",
                "pinned": chapter.pinned,
            },
        }))
    }

    // -- undo / redo ---------------------------------------------------------------

    fn method_toggle(
        &mut self,
        params: &Value,
        undo: bool,
    ) -> Result<Value, sheaf_protocol::RpcError> {
        let params: ToggleParams = parse_params(params)?;
        let target = build_target(&params)?;
        self.mutation_barrier()?;
        let ctx = self
            .store()
            .plan_ctx()
            .with_timestamp(crate::capture::now_ns())
            .with_force(params.force.unwrap_or(false));
        let planned = if undo {
            self.store()
                .timeline()
                .plan_undo(0, &target, &ctx)
                .map_err(plan_error_to_rpc)?
        } else {
            self.store()
                .timeline()
                .plan_redo(0, &target, &ctx)
                .map_err(plan_error_to_rpc)?
        };
        self.commit_mutation(
            planned,
            if undo { "nothing to undo" } else { "nothing to redo" },
            true,
        )
    }

    // -- rewind ---------------------------------------------------------------------

    /// Store-wide rewind, or — with `path` — the path-limited rewind of
    /// §5.1: the planner's `plan_rewind_paths` selects the files whose
    /// current or historical path lies in scope and validates the complete
    /// resulting PathMap transition (dependencies, collisions, hazards,
    /// expired references) before the plan is returned. The daemon adds
    /// only the scope expansion — the exact tracked paths under the
    /// requested prefix, current OR historical at the target lsn — never a
    /// duplicate pathfilter or a second validation path.
    fn method_rewind(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: RewindParams = parse_params(params)?;
        self.mutation_barrier()?;
        let planned = match params.path.as_deref() {
            None => {
                let ctx = self
                    .store()
                    .plan_ctx()
                    .with_timestamp(crate::capture::now_ns());
                self.store()
                    .timeline()
                    .plan_rewind(0, params.lsn, &ctx)
                    .map_err(plan_error_to_rpc)?
            }
            Some(prefix) => {
                let prefix_rel = RelPath::new(prefix)
                    .map_err(|err| invalid_params(format!("invalid rewind path: {err}"), None))?;
                let ctx = self
                    .store()
                    .plan_ctx()
                    .with_timestamp(crate::capture::now_ns());
                let timeline = self.store().timeline();
                let paths_now = timeline
                    .path_state(0)
                    .map_err(|err| internal(format!("path state unavailable: {err}")))?;
                let dir_at_lsn = timeline
                    .dir_mask_at(0, params.lsn)
                    .map_err(|err| internal(format!("dir history unavailable: {err}")))?;
                let paths_at_lsn = timeline
                    .dir_log()
                    .path_state(&dir_at_lsn)
                    .map_err(|err| internal(format!("path history unavailable: {err}")))?;
                // Scope: the exact tracked paths under the prefix, current
                // OR historical at the target lsn.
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
                    .plan_rewind_paths(0, params.lsn, &scoped, &ctx)
                    .map_err(plan_error_to_rpc)?
            }
        };
        self.commit_mutation(planned, "already at the requested state", true)
    }

    // -- reconcile --------------------------------------------------------------------

    /// Watcher: full backend reconciliation. FUSE: a synchronous backing-tree
    /// reconcile through the FUSE service (retained backing dirfd) — never a
    /// stub, never just a channel drain.
    fn method_reconcile(&mut self) -> Result<Value, sheaf_protocol::RpcError> {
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
        let before_events = self.stats().events_processed;
        let before_commits = self.stats().commits;
        self.reconcile_watcher_full()?;
        Ok(json!({
            "root": root_json(self.root()),
            "backend": "watcher",
            "events": self.stats().events_processed - before_events,
            "commits": self.stats().commits - before_commits,
            "pending_events": self.pending.len(),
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

    /// Mounts FUSE (opt-in, §4.2): holder check, mount, marker, watchdog.
    fn method_up(&mut self, params: &Value) -> Result<Value, sheaf_protocol::RpcError> {
        let params: UpParams = parse_params(params)?;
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
            all_actors: false,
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
