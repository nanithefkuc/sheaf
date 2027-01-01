//! Offline read-only serving for `status`, `log`, `diff`, `doctor`, and
//! `recover`.
//!
//! When the daemon is unreachable (connection-class failures only — a
//! version-mismatched or malformed responder is never fallen back on), the
//! read-only commands serve from [`Store::open_read_only`]: the safe read-only
//! facade that never repairs, truncates, recovers, reconciles, materializes,
//! creates files or actors, or holds a writer. The mutable [`Store::open`] is
//! never used here, and no daemon is ever spawned for a read.
//!
//! Result shapes mirror the daemon's reports exactly (same field names and
//! value semantics as `sheafd/src/methods.rs`), so consumers see one schema;
//! daemon-only fields (`capture`, `daemon`, `mount`, `holders`, `next_lsn`)
//! are omitted rather than invented. Hashing and root rendering are shared
//! with the daemon (`sheafd::error::{bytes_hash, root_json}`) and the JSON
//! view serializers themselves (`sheafd::views`).

use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};
use sheaf_capture::ring::RecoveryRing;
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{DirOpKind, RelPath};
use sheaf_core::ids::{FileId, Lsn};
use sheaf_core::metadata::{AnnotationInfo, AnnotationTarget};
use sheaf_core::sheet::SheetFlags;
use sheaf_store::fs::RealFs;
use sheaf_store::store::{ReadOnlyStore, Store};
use sheafd::lock::WriterLock;
use sheafd::refs;
use sheafd::views;

use crate::error::CliError;

/// Bounded report limits, mirroring the daemon's report bounds.
const DEFAULT_LOG_LIMIT: usize = 200;
const MAX_LOG_LIMIT: usize = 10_000;
const MAX_DIFF_FILES: usize = 2_000;
const MAX_DIFF_TEXT_BYTES: i64 = 256 * 1024;
const MAX_DIFF_UNIFIED_BYTES: i64 = 512 * 1024;
const MAX_DIFF_TOTAL_BYTES: usize = 768 * 1024;
const MAX_OMITTED_DIFF_PATHS: usize = 200;

/// Serve one read-only method from the store's read-only facade.
pub fn serve(root: &Path, method: &str, params: &Value) -> Result<Value, CliError> {
    let store = Store::open_read_only(Arc::new(RealFs), root.to_path_buf()).map_err(|err| {
        CliError::new("store", format!("read-only store open failed: {err}"))
    })?;
    match method {
        "status" => status(&store, root, params),
        "log" => log(&store, root, params),
        "diff" => diff(&store, root, params),
        "doctor" => Ok(doctor(&store, root)),
        "recover" => recover(&store, root, params),
        "branch" => branch_list(&store, root, params),
        "chapter" => chapter_list(&store, root, params),
        "grep" => grep(&store, root, params),
        "usage" => usage(&store, params),
        other => Err(CliError::new(
            "internal",
            format!("offline serving does not handle `{other}`"),
        )),
    }
}

/// Offline `sheaf doctor --repair`: takes the store's exclusive writer lock
/// (refusing if a daemon is running) and runs [`Store::repair`] (§6.1).
pub fn repair(root: &Path) -> Result<Value, CliError> {
    let _lock = WriterLock::acquire(&root.join(".sheaf").join("run")).map_err(|err| {
        CliError::new(
            "already_running",
            format!("cannot repair while a daemon or another writer holds the store lock: {err}"),
        )
    })?;
    let report = Store::repair(Arc::new(RealFs), root.to_path_buf()).map_err(|err| {
        CliError::new("repair", format!("store repair failed: {err}"))
    })?;
    Ok(json!({
        "root": sheafd::error::root_json(root),
        "repaired": true,
        "old_generation": report.old_generation,
        "new_generation": report.new_generation,
        "valid_cut": report.valid_cut,
        "allocation_bound": report.allocation_bound,
        "next_lsn": report.next_lsn,
        "records_replayed": report.records_replayed,
        "blobs_copied": report.blobs_copied,
    }))
}

/// Offline `sheaf recover --mount`: recovers an interrupted Windows `--in-place`
/// WinFsp mount back to its backing repository using the external topology ledger.
#[cfg(windows)]
pub fn recover_mount(target_root: &Path) -> Result<Value, CliError> {
    let report = sheafd::mount_windows::recover_in_place_mount(target_root).map_err(|err| match err {
        sheafd::error::DaemonError::AlreadyRunning { path } => CliError::new(
            "already_running",
            format!("cannot recover mount while daemon or topology lock is active for {}", path.display()),
        ),
        other => CliError::new("mount_recovery", other.to_string()),
    })?;
    serde_json::to_value(report)
        .map_err(|err| CliError::new("internal", format!("serialize mount report: {err}")))
}

#[cfg(not(windows))]
pub fn recover_mount(_target_root: &Path) -> Result<Value, CliError> {
    Err(CliError::new(
        "unsupported",
        "offline mount recovery (`recover --mount`) is only used for Windows WinFsp in-place mounts",
    ))
}

/// `sheaf doctor --mount`: inspects Windows WinFsp driver availability,
/// active mount descriptor, and external in-place ledger health.
#[cfg(windows)]
pub fn doctor_mount(target_root: &Path) -> Result<Value, CliError> {
    Ok(sheafd::mount_windows::inspect_mount_health(target_root))
}

#[cfg(not(windows))]
pub fn doctor_mount(_target_root: &Path) -> Result<Value, CliError> {
    Err(CliError::new(
        "unsupported",
        "mount health inspection (`doctor --mount`) is only used for Windows WinFsp mounts",
    ))
}

fn branch_list(store: &ReadOnlyStore, root: &Path, params: &Value) -> Result<Value, CliError> {
    if params.get("action").and_then(Value::as_str) != Some("list") {
        return Err(CliError::new(
            "daemon_unreachable",
            "mutating branch actions require a running daemon (`sheaf daemon start`)",
        ));
    }
    let branches: Vec<Value> = store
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
        "root": sheafd::error::root_json(root),
        "action": "list",
        "branches": branches,
    }))
}

fn grep(store: &ReadOnlyStore, root: &Path, params: &Value) -> Result<Value, CliError> {
    let pattern = params
        .get("pattern")
        .and_then(Value::as_str)
        .ok_or_else(|| CliError::new("invalid_params", "grep requires a string `pattern`"))?
        .to_owned();
    let query = sheafd::grep::GrepQuery {
        pattern,
        fixed_strings: params.get("fixed_strings").and_then(Value::as_bool).unwrap_or(false),
        ignore_case: params.get("ignore_case").and_then(Value::as_bool).unwrap_or(false),
        undone: params.get("undone").and_then(Value::as_bool).unwrap_or(false),
        history: params.get("history").and_then(Value::as_bool).unwrap_or(false),
        chapter: params.get("chapter").and_then(Value::as_str).map(str::to_owned),
        actor: params.get("actor").and_then(Value::as_str).map(str::to_owned),
        all_views: params.get("all_views").and_then(Value::as_bool).unwrap_or(false),
        include_conflicts: params.get("include_conflicts").and_then(Value::as_bool).unwrap_or(false),
        since: params.get("since").cloned(),
        path: params.get("path").and_then(Value::as_str).map(str::to_owned),
        limit: params.get("limit").and_then(Value::as_u64).map(|n| n as usize),
    };
    let mut view_names = std::collections::BTreeMap::new();
    view_names.insert(0, "main".to_owned());
    for entry in store.records() {
        match &entry.record {
            sheaf_store::record::Record::ViewSpawn { view, name, .. } => {
                view_names.insert(*view, name.clone());
            }
            sheaf_store::record::Record::ViewDrop { view, .. } => {
                view_names.remove(view);
            }
            _ => {}
        }
    }
    let idx_path = root.join(".sheaf").join("derived").join("index").join("trigrams.idx");
    let gen_id = store.generation().id;
    let mut index = sheafd::grep::TrigramIndex::load(&idx_path, gen_id)
        .unwrap_or_else(|| sheafd::grep::TrigramIndex::new(gen_id));
    sheafd::grep::execute_grep(
        root,
        store.timeline(),
        store.records(),
        store.blobs(),
        &mut index,
        gen_id,
        &query,
        &view_names,
    )
    .map_err(|msg| CliError::new("invalid_params", msg))
}

// ---------------------------------------------------------------------------
// status
// ---------------------------------------------------------------------------

fn status(store: &ReadOnlyStore, root: &Path, params: &Value) -> Result<Value, CliError> {
    let timeline = store.timeline();
    // A read-only path-state failure is reported, never faked as empty.
    let watching = timeline
        .path_state(0)
        .map_err(|err| CliError::new("store", format!("path state unavailable: {err}")))?
        .len();
    let chapters = timeline.chapters().len();
    let conflicts = timeline
        .open_conflicts(0)
        .map_err(|err| CliError::new("store", format!("open conflicts unavailable: {err}")))?
        .len();
    if params.get("compact").and_then(Value::as_bool).unwrap_or(false) {
        let mut active_views = std::collections::BTreeSet::new();
        for entry in store.records() {
            match &entry.record {
                sheaf_store::record::Record::ViewSpawn { view, .. } => {
                    active_views.insert(*view);
                }
                sheaf_store::record::Record::ViewDrop { view, .. } => {
                    active_views.remove(view);
                }
                _ => {}
            }
        }
        return Ok(json!({
            "root": sheafd::error::root_json(root),
            "compact": true,
            "enrolled": true,
            "backend": "offline",
            "daemon_running": false,
            "watching": watching,
            "last_lsn": timeline.last_lsn(),
            "open_conflicts": conflicts,
            "dirty_buffers_count": 0,
            "active_views_count": active_views.len(),
            "commit_uncertain": false,
            "doctor_checked": false,
            "integrity": "unchecked",
        }));
    }
    Ok(json!({
        "root": sheafd::error::root_json(root),
        "backend": "offline",
        "enrolled": true,
        "watching": watching,
        "last_lsn": timeline.last_lsn(),
        "chapters": chapters,
        "branches": timeline.branches().len(),
        "open_conflicts": conflicts,
    }))
}

// ---------------------------------------------------------------------------
// log
// ---------------------------------------------------------------------------

fn attach_annotation(obj: &mut Value, info: Option<&AnnotationInfo>) {
    let Some(info) = info else {
        return;
    };
    if let Some(ref ext_ref) = info.external_ref {
        if !ext_ref.is_empty() {
            obj["external_ref"] = json!(ext_ref);
        }
    }
    if !info.metadata.is_empty() {
        obj["metadata"] = json!(info.metadata);
    }
}

fn parse_log_kinds_offline(
    params: &Value,
) -> Result<Option<std::collections::BTreeSet<String>>, CliError> {
    let mut out = std::collections::BTreeSet::new();
    let mut any = false;
    if let Some(k) = params.get("kind").and_then(Value::as_str) {
        any = true;
        for part in k.split(',') {
            let trimmed = part.trim();
            if !matches!(
                trimmed,
                "sheet" | "dirop" | "chapter" | "branch" | "commit_frame"
            ) {
                return Err(CliError::new(
                    "invalid_params",
                    format!("unknown log kind {trimmed:?}; expected sheet, dirop, chapter, branch, or commit_frame"),
                ));
            }
            out.insert(trimmed.to_owned());
        }
    }
    if let Some(list) = params.get("kinds").and_then(Value::as_array) {
        any = true;
        if list.is_empty() {
            return Err(CliError::new("invalid_params", "log `kinds` must not be empty"));
        }
        for item in list {
            let Some(trimmed) = item.as_str().map(str::trim) else {
                return Err(CliError::new("invalid_params", "log `kinds` entries must be strings"));
            };
            if !matches!(
                trimmed,
                "sheet" | "dirop" | "chapter" | "branch" | "commit_frame"
            ) {
                return Err(CliError::new(
                    "invalid_params",
                    format!("unknown log kind {trimmed:?}; expected sheet, dirop, chapter, branch, or commit_frame"),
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

fn chapter_list(store: &ReadOnlyStore, root: &Path, params: &Value) -> Result<Value, CliError> {
    if params.get("action").and_then(Value::as_str) != Some("list") {
        return Err(CliError::new(
            "invalid_params",
            "offline `chapter` supports only read-only action \"list\"",
        ));
    }
    let limit = params
        .get("limit")
        .and_then(Value::as_u64)
        .map(|n| n.min(MAX_LOG_LIMIT as u64) as usize)
        .unwrap_or(DEFAULT_LOG_LIMIT);
    let uncommitted_only = params
        .get("uncommitted_only")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let timeline = store.timeline();
    let actors = timeline.actors();
    let fold = sheafd::git_interop::commit_frame_fold_info(store.records());
    let mut chapters = Vec::new();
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
    Ok(json!({
        "root": sheafd::error::root_json(root),
        "chapters": chapters,
        "total": total,
        "truncated": total > chapters.len(),
    }))
}

fn log(store: &ReadOnlyStore, root: &Path, params: &Value) -> Result<Value, CliError> {
    let limit = match params.get("limit") {
        None => DEFAULT_LOG_LIMIT,
        Some(value) => {
            let limit = value
                .as_u64()
                .ok_or_else(|| CliError::new("invalid_params", "log limit must be a non-negative integer"))?;
            limit.min(MAX_LOG_LIMIT as u64) as usize
        }
    };
    let follow = params.get("follow").and_then(Value::as_bool).unwrap_or(false);
    let expand = params.get("expand").and_then(Value::as_bool).unwrap_or(false);
    let kind_filter = parse_log_kinds_offline(params)?;
    let want_sheets = kind_filter.as_ref().is_none_or(|k| k.contains("sheet"));
    let want_dirops = kind_filter.as_ref().is_none_or(|k| k.contains("dirop"));
    let want_chapters = kind_filter.as_ref().is_none_or(|k| k.contains("chapter"));
    let want_branches = kind_filter.as_ref().is_none_or(|k| k.contains("branch"));
    let want_commit_frames = kind_filter
        .as_ref()
        .is_none_or(|k| k.contains("commit_frame"));
    let filter = match params.get("path").and_then(Value::as_str) {
        None => None,
        Some(path) => Some(
            RelPath::from_prefix_filter(path)
                .map_err(|err| CliError::new("invalid_params", format!("invalid log path: {err}")))?,
        ),
    };
    let timeline = store.timeline();
    let paths = timeline
        .path_state(0)
        .map_err(|err| CliError::new("store", format!("path state unavailable: {err}")))?;
    let dir_mask = timeline
        .dir_mask(0)
        .map_err(|err| CliError::new("store", format!("dir mask unavailable: {err}")))?;
    let actors = timeline.actors();
    let fold = sheafd::git_interop::commit_frame_fold_info(store.records());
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
    if let Some(prefix) = params.get("external_ref").and_then(Value::as_str) {
        let mut chapter_ids = std::collections::BTreeSet::new();
        let mut sheet_ids = std::collections::BTreeSet::new();
        let mut dirop_ids = std::collections::BTreeSet::new();
        let mut branch_names = std::collections::BTreeSet::new();
        let mut commit_frame_lsns = std::collections::BTreeSet::new();
        for target in timeline.targets_for_external_ref_prefix(prefix) {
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
    if let Some(req_branch) = params.get("git_branch").and_then(Value::as_str) {
        let spans: Vec<(Lsn, Lsn)> = fold
            .frames
            .iter()
            .filter(|f| f.branch.as_deref() == Some(req_branch))
            .map(|f| (f.start_lsn, f.end_lsn.max(f.lsn)))
            .collect();
        entries.retain(|entry| {
            if entry["git_branch"].as_str() == Some(req_branch) {
                return true;
            }
            let lsn = entry["lsn"].as_u64().unwrap_or(0);
            spans.iter().any(|&(s, e)| lsn >= s && lsn <= e)
        });
    }
    if let Some(req_actor) = params.get("actor").and_then(Value::as_str) {
        let req_actor = req_actor.trim();
        if req_actor.is_empty() {
            return Err(CliError::new(
                "invalid_params",
                "log actor filter must not be empty",
            ));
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
        "root": sheafd::error::root_json(root),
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

// ---------------------------------------------------------------------------
// diff
// ---------------------------------------------------------------------------

fn diff(store: &ReadOnlyStore, root: &Path, params: &Value) -> Result<Value, CliError> {
    let timeline = store.timeline();
    let records = store.records();
    let now = refs::now_ns();
    let to = match params.get("to") {
        None => timeline.last_lsn(),
        Some(value) => refs::resolve_json_ref(value, timeline, records, now)
            .map_err(|err| CliError::new("invalid_params", err.to_string()))?
            .lsn,
    };
    let from = match params.get("from") {
        None => 0,
        Some(value) => refs::resolve_json_ref(value, timeline, records, now)
            .map_err(|err| CliError::new("invalid_params", err.to_string()))?
            .lsn,
    };
    if from > to {
        return Err(CliError::with_data(
            "invalid_params",
            "diff from must not exceed to",
            json!({"from": from, "to": to}),
        ));
    }
    let filter = match params.get("path").and_then(Value::as_str) {
        None => None,
        Some(path) => Some(
            RelPath::from_prefix_filter(path)
                .map_err(|err| CliError::new("invalid_params", format!("invalid diff path: {err}")))?,
        ),
    };
    let include_unchanged = params
        .get("include_unchanged")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let include_content = params
        .get("include_content")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let paths = timeline
        .path_state(0)
        .map_err(|err| CliError::new("store", format!("path state unavailable: {err}")))?;
    let mut files = Vec::new();
    let mut omitted_paths = Vec::new();
    let mut omitted_count: usize = 0;
    let mut text_budget: i64 = if include_content {
        MAX_DIFF_TEXT_BYTES
    } else {
        0
    };
    let mut diff_budget: i64 = MAX_DIFF_UNIFIED_BYTES;
    let mut total_bytes: usize = 0;
    let mut truncated = false;
    for file in timeline.file_ids() {
        let path_str = paths.path_of(file).map(|path| path.as_str());
        if let Some(filter) = &filter {
            let under = paths.path_of(file).is_some_and(|path| path.starts_with(filter));
            if !under {
                continue;
            }
        }
        if !include_unchanged {
            let from_mask = timeline.mask_at(0, file, from).unwrap_or_default();
            let to_mask = timeline.mask_at(0, file, to).unwrap_or_default();
            if from_mask == to_mask {
                continue;
            }
        }
        let before = project_at(store, file, from)?;
        let after = project_at(store, file, to)?;
        if before.is_none() && after.is_none() {
            continue;
        }
        let changed = before != after;
        if !changed && !include_unchanged {
            continue;
        }
        if files.len() >= MAX_DIFF_FILES || total_bytes >= MAX_DIFF_TOTAL_BYTES {
            truncated = true;
            omitted_count += 1;
            if omitted_paths.len() < MAX_OMITTED_DIFF_PATHS {
                omitted_paths.push(path_str.map(|p| json!(p)).unwrap_or(Value::Null));
            }
            continue;
        }
        let unified = if changed {
            views::unified_diff(
                path_str.unwrap_or("<unlinked>"),
                before.as_ref(),
                after.as_ref(),
                &mut diff_budget,
            )
        } else {
            None
        };
        let entry = json!({
            "path": path_str.map(|p| json!(p)).unwrap_or(Value::Null),
            "file_id": file,
            "changed": changed,
            "before": if include_content {
                views::image_json(before.as_ref(), &mut text_budget)
            } else {
                Value::Null
            },
            "after": if include_content {
                views::image_json(after.as_ref(), &mut text_budget)
            } else {
                Value::Null
            },
            "unified_diff": unified,
        });
        total_bytes += serde_json::to_vec(&entry).map(|v| v.len()).unwrap_or(0);
        files.push(entry);
    }
    let mut out = json!({
        "root": sheafd::error::root_json(root),
        "from": from,
        "to": to,
        "files": files,
        "truncated": truncated,
    });
    if truncated {
        out["omitted_count"] = json!(omitted_count);
        out["omitted_paths"] = json!(omitted_paths);
    }
    Ok(out)
}

/// The projection of `file` at `lsn` (empty mask -> absent), exactly as the
/// daemon's diff reports it.
fn project_at(
    store: &ReadOnlyStore,
    file: FileId,
    lsn: Lsn,
) -> Result<Option<Resolved>, CliError> {
    let timeline = store.timeline();
    let mask = timeline
        .mask_at(0, file, lsn)
        .map_err(|err| CliError::new("store", format!("mask history unavailable: {err}")))?;
    if mask.is_empty() {
        return Ok(None);
    }
    if timeline.file_dag(file).is_none() {
        return Ok(None);
    }
    let resolved = timeline
        .resolve_mask(file, &mask, store.blobs())
        .map_err(|err| CliError::new("store", format!("projection failed: {err}")))?;
    Ok(Some(resolved))
}

// ---------------------------------------------------------------------------
// doctor
// ---------------------------------------------------------------------------

fn doctor(store: &ReadOnlyStore, root: &Path) -> Value {
    let report = store.doctor();
    // The preserved orphan staging archives (§3.9): a failed scan is never
    // hidden — an error problem entry and clean false.
    let (orphans, orphan_error) = match store.orphan_archives() {
        Ok(orphans) => (orphans, None),
        Err(err) => (Vec::new(), Some(err)),
    };
    let mut value = views::doctor_json(root, &report, &orphans);
    if let Some(err) = orphan_error {
        value["clean"] = json!(false);
        value["problems"]
            .as_array_mut()
            .expect("problems is always an array")
            .push(views::orphan_archives_problem(&err));
    }
    value
}

// ---------------------------------------------------------------------------
// recover (read/export only; never overwrites worktree files)
// ---------------------------------------------------------------------------

fn recover(store: &ReadOnlyStore, root: &Path, params: &Value) -> Result<Value, CliError> {
    let path = params.get("path").and_then(Value::as_str);
    let txn = match params.get("txn") {
        None => None,
        Some(value) => Some(
            value
                .as_u64()
                .ok_or_else(|| CliError::new("invalid_params", "recover `txn` must be a non-negative integer"))?,
        ),
    };
    match (path, txn) {
        (Some(path), _) => recover_ring(root, path),
        (None, Some(txn)) => recover_txn(store, root, txn),
        (None, None) => Err(CliError::new(
            "invalid_params",
            "recover requires a path or a txn",
        )),
    }
}

fn recover_ring(root: &Path, path: &str) -> Result<Value, CliError> {
    let rel = RelPath::new(path)
        .map_err(|err| CliError::new("invalid_params", format!("invalid recover path: {err}")))?;
    // The ring lives at .sheaf/volatile/ring (host-moved location).
    // Static peek: read-only — never creates the ring, rebuilds the index,
    // evicts, or touches last-access metadata. Absent rings and absent
    // entries stay absent; .env data is unchanged inventory.
    let ring_dir = root.join(".sheaf").join("volatile").join("ring");
    match RecoveryRing::peek(&ring_dir, Path::new(rel.as_str()))
        .map_err(|err| CliError::new("io", format!("recovery ring read failed: {err}")))?
    {
        Some(bytes) => Ok(json!({
            "root": sheafd::error::root_json(root),
            "path": path,
            "source": "volatile_ring",
            "size": bytes.len(),
            "hash": sheafd::error::bytes_hash(&bytes),
            "text": views::inline_text(&bytes),
        })),
        None => Err(CliError::new(
            "not_retained",
            format!("{path} is not retained by the recovery ring"),
        )),
    }
}

fn recover_txn(store: &ReadOnlyStore, root: &Path, txn: u64) -> Result<Value, CliError> {
    let staging = root.join(format!(".sheaf-txn-{txn}"));
    if staging.exists() {
        let mut artifacts = Vec::new();
        let mut truncated = false;
        views::walk_staging(&staging, Path::new(""), 0, &mut artifacts, &mut truncated);
        return Ok(json!({
            "root": sheafd::error::root_json(root),
            "txn": txn,
            "found": true,
            "source": "staging",
            "artifacts": artifacts,
            "truncated": truncated,
        }));
    }
    // No live staging for this txn: the bytes may live in a preserved
    // orphan archive (§3.9). Read-only — never modified.
    let archives = store
        .orphan_archives()
        .map_err(|err| CliError::new("store", format!("orphan archive scan failed: {err}")))?;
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
            "root": sheafd::error::root_json(root),
            "txn": txn,
            "found": false,
            "artifacts": [],
            "note": "no staging artifacts for this transaction",
        }));
    }
    Ok(json!({
        "root": sheafd::error::root_json(root),
        "txn": txn,
        "found": true,
        "source": "orphan_archive",
        "archives": found,
    }))
}

fn usage(store: &ReadOnlyStore, params: &Value) -> Result<Value, CliError> {
    let opts = sheafd::usage::UsageOptions {
        include_views: params
            .get("include_views")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        include_history: params
            .get("include_history")
            .and_then(Value::as_bool)
            .unwrap_or(true),
        view: params
            .get("view")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
    };
    sheafd::usage::compute_usage_read_only(store, &opts)
        .map_err(|msg| CliError::new("usage", msg))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use sheaf_core::chapter::ActorScope;
    use sheaf_core::metadata::AnnotationRecord;
    use sheaf_store::record::Record;
    use sheaf_store::store::ImportEntry;

    #[test]
    fn offline_log_attaches_annotations_and_filters_by_external_ref_prefix() {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path();

        let mut store = Store::init(Arc::new(RealFs), root.to_path_buf()).expect("init store");
        store
            .import_entries([
                Ok(ImportEntry {
                    path: RelPath::new("a.txt").expect("rel path a"),
                    bytes: b"alpha\n".to_vec(),
                    is_symlink: false,
                    mode: 0o100644,
                    is_dir: false,
                }),
                Ok(ImportEntry {
                    path: RelPath::new("b.txt").expect("rel path b"),
                    bytes: b"beta\n".to_vec(),
                    is_symlink: false,
                    mode: 0o100644,
                    is_dir: false,
                }),
            ])
            .expect("import");

        let paths = store.timeline().path_state(0).expect("path state");
        let file_a = paths
            .iter()
            .find(|(_, e)| e.path.as_str() == "a.txt")
            .map(|(fid, _)| fid)
            .expect("a.txt file id");
        let file_b = paths
            .iter()
            .find(|(_, e)| e.path.as_str() == "b.txt")
            .map(|(fid, _)| fid)
            .expect("b.txt file id");
        let sheet_a = store
            .timeline()
            .file_dag(file_a)
            .expect("dag a")
            .iter()
            .next()
            .expect("sheet a")
            .id;
        let sheet_b = store
            .timeline()
            .file_dag(file_b)
            .expect("dag b")
            .iter()
            .next()
            .expect("sheet b")
            .id;
        let dirop_a = store
            .timeline()
            .dir_log()
            .ops()
            .find(|op| op.file_id == file_a)
            .expect("dirop a")
            .id;

        let ch_match = store
            .stamp_chapter_full(
                0,
                "matched-cp",
                ActorScope::All,
                false,
                None,
                Some("gh:org/repo#10".to_owned()),
                BTreeMap::from([("agent".to_owned(), "tester".to_owned())]),
            )
            .expect("stamp matched chapter");
        let _ch_other = store
            .stamp_chapter_full(
                0,
                "other-cp",
                ActorScope::All,
                false,
                None,
                Some("jira:PROJ-9".to_owned()),
                BTreeMap::new(),
            )
            .expect("stamp other chapter");

        let _branch = store
            .create_branch(0, "snap-a", None)
            .expect("create branch");
        let gid = store
            .confirm_op_group(vec![sheet_b])
            .expect("confirm op group");
        let cf_end = store.timeline().last_lsn();
        let cf_lsn = store
            .publish_metadata(Record::CommitFrame {
                sha: "0123456789abcdef0123456789abcdef01234567".to_owned(),
                start_lsn: 0,
                end_lsn: cf_end,
                branch: Some("main".to_owned()),
                message: "seed commit".to_owned(),
                amended: false,
            })
            .expect("publish commit frame");

        store
            .publish_metadata_batch(&[
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::Sheets([sheet_a].into_iter().collect()),
                    external_ref: Some("gh:org/repo#10/sheet".to_owned()),
                    metadata: BTreeMap::from([("turn".to_owned(), "1".to_owned())]),
                }),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::OpGroup(gid),
                    external_ref: Some("gh:org/repo#10/group".to_owned()),
                    metadata: BTreeMap::from([("turn".to_owned(), "2".to_owned())]),
                }),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::DirOps([dirop_a].into_iter().collect()),
                    external_ref: Some("gh:org/repo#10/dir".to_owned()),
                    metadata: BTreeMap::from([("dir".to_owned(), "link".to_owned())]),
                }),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::Branch("snap-a".to_owned()),
                    external_ref: Some("gh:org/repo#10/branch".to_owned()),
                    metadata: BTreeMap::new(),
                }),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::CommitFrame(cf_lsn),
                    external_ref: Some("gh:org/repo#10/commit".to_owned()),
                    metadata: BTreeMap::from([("pr".to_owned(), "10".to_owned())]),
                }),
            ])
            .expect("publish annotations");
        drop(store);

        let ro = Store::open_read_only(Arc::new(RealFs), root.to_path_buf())
            .expect("open read-only store");

        let unwrap_log = |res: Result<Value, CliError>| -> Value {
            match res {
                Ok(v) => v,
                Err(err) => panic!("offline log failed [{}]: {}", err.code, err.message),
            }
        };

        let full = unwrap_log(log(&ro, root, &json!({})));
        let full_entries = full["entries"].as_array().expect("entries array");
        assert!(full_entries.iter().any(|e| {
            e["kind"] == "commit_frame"
                && e["lsn"] == cf_lsn
                && e["external_ref"] == "gh:org/repo#10/commit"
                && e["metadata"]["pr"] == "10"
        }));

        let filtered = unwrap_log(log(&ro, root, &json!({ "external_ref": "gh:org/repo#10" })));
        assert_eq!(filtered["total"], json!(6), "{filtered}");
        let entries = filtered["entries"].as_array().expect("filtered entries");
        assert!(entries.iter().any(|e| {
            e["kind"] == "chapter"
                && e["id"] == ch_match.id
                && e["external_ref"] == "gh:org/repo#10"
                && e["metadata"]["agent"] == "tester"
        }));
        assert!(entries.iter().any(|e| {
            e["kind"] == "sheet"
                && e["lsn"] == sheet_a
                && e["external_ref"] == "gh:org/repo#10/sheet"
                && e["metadata"]["turn"] == "1"
        }));
        assert!(entries.iter().any(|e| e["kind"] == "sheet" && e["lsn"] == sheet_b));
        assert!(entries.iter().any(|e| {
            e["kind"] == "dirop"
                && e["lsn"] == dirop_a
                && e["external_ref"] == "gh:org/repo#10/dir"
                && e["metadata"]["dir"] == "link"
        }));
        assert!(entries.iter().any(|e| {
            e["kind"] == "branch"
                && e["name"] == "snap-a"
                && e["external_ref"] == "gh:org/repo#10/branch"
        }));
        assert!(entries.iter().any(|e| {
            e["kind"] == "commit_frame"
                && e["lsn"] == cf_lsn
                && e["external_ref"] == "gh:org/repo#10/commit"
        }));
        assert!(!entries.iter().any(|e| e["label"] == "other-cp"));

        let missing = unwrap_log(log(&ro, root, &json!({ "external_ref": "unknown:" })));
        assert_eq!(missing["total"], json!(0));
        assert!(missing["entries"].as_array().unwrap().is_empty());
    }

    #[test]
    fn offline_log_uses_sheet_effective_actor_and_supports_commit_frame_folding_and_expand() {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path();

        let mut store = Store::init(Arc::new(RealFs), root.to_path_buf()).expect("init store");
        store
            .import_entries([Ok(ImportEntry {
                path: RelPath::new("f.txt").expect("rel path f"),
                bytes: b"v1\n".to_vec(),
                is_symlink: false,
                mode: 0o100644,
                is_dir: false,
            })])
            .expect("import");

        // Record an "unknown"-actor edit, then attribute it via AnnotationTarget::Sheets.
        let unknown_id = store.intern_actor("unknown").expect("unknown actor");
        let rp = RelPath::new("f.txt").expect("rel path f");
        std::fs::write(root.join("f.txt"), b"v2\n").expect("write v2");
        let ctx = store.plan_ctx().with_timestamp(100);
        let planned = store
            .timeline()
            .plan_capture(0, &rp, b"v2\n", false, 0o644, unknown_id, None, None, &ctx)
            .expect("plan capture");
        store.commit(planned).expect("commit unknown sheet");
        let file_f = store
            .timeline()
            .path_state(0)
            .expect("path state")
            .iter()
            .find(|(_, e)| e.path.as_str() == "f.txt")
            .map(|(fid, _)| fid)
            .expect("file f");
        let edit_lsn = store
            .timeline()
            .file_dag(file_f)
            .expect("dag f")
            .iter()
            .last()
            .expect("latest sheet")
            .id;

        let ch_collapsed = store
            .stamp_chapter_full(
                0,
                "collapsed-ch",
                ActorScope::All,
                false,
                None,
                Some("pr-99".to_owned()),
                BTreeMap::new(),
            )
            .expect("stamp collapsed chapter");
        let ch_open = store
            .stamp_chapter_full(
                0,
                "open-ch",
                ActorScope::All,
                false,
                None,
                None,
                BTreeMap::new(),
            )
            .expect("stamp open chapter");

        let commit_sha = "abcdef0123456789abcdef0123456789abcdef01";
        let cf_lsn = store
            .publish_metadata(Record::CommitFrame {
                sha: commit_sha.to_owned(),
                start_lsn: 0,
                end_lsn: edit_lsn,
                branch: Some("main".to_owned()),
                message: "sheaf: commit chapter collapsed-ch\n\nSheaf-Chapter: collapsed-ch\n"
                    .to_owned(),
                amended: false,
            })
            .expect("publish commit frame");
        store
            .publish_metadata_batch(&[
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::Sheets([edit_lsn].into_iter().collect()),
                    external_ref: None,
                    metadata: BTreeMap::from([("actor".to_owned(), "agent/attributed".to_owned())]),
                }),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::CommitFrame(cf_lsn),
                    external_ref: Some("pr-99".to_owned()),
                    metadata: BTreeMap::from([
                        ("commit_sha".to_owned(), commit_sha.to_owned()),
                        ("collapsed_chapters".to_owned(), ch_collapsed.id.to_string()),
                        ("committed_sheets".to_owned(), edit_lsn.to_string()),
                    ]),
                }),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::Chapter(ch_collapsed.id),
                    external_ref: Some("pr-99".to_owned()),
                    metadata: BTreeMap::from([
                        ("collapsed".to_owned(), "true".to_owned()),
                        ("commit_sha".to_owned(), commit_sha.to_owned()),
                    ]),
                }),
            ])
            .expect("publish annotations");
        drop(store);

        let ro = Store::open_read_only(Arc::new(RealFs), root.to_path_buf())
            .expect("open read-only store");

        let unwrap_log = |res: Result<Value, CliError>| -> Value {
            match res {
                Ok(v) => v,
                Err(err) => panic!("offline log failed [{}]: {}", err.code, err.message),
            }
        };

        // Default (expand=false): effective actor shown, collapsed chapter folded under CommitFrame.
        let folded = unwrap_log(log(&ro, root, &json!({})));
        assert_eq!(folded["expanded"], json!(false));
        let entries = folded["entries"].as_array().expect("entries");
        let sheet_entry = entries
            .iter()
            .find(|e| e["kind"] == "sheet" && e["lsn"] == edit_lsn)
            .expect("sheet entry");
        assert_eq!(sheet_entry["actor"], json!("agent/attributed"));

        let top_chapters: Vec<&str> = entries
            .iter()
            .filter(|e| e["kind"] == "chapter")
            .filter_map(|e| e["label"].as_str())
            .collect();
        assert_eq!(top_chapters, vec!["open-ch"]);

        let cf_entry = entries
            .iter()
            .find(|e| e["kind"] == "commit_frame" && e["lsn"] == cf_lsn)
            .expect("commit_frame");
        assert_eq!(cf_entry["folded"], json!(true));
        assert_eq!(cf_entry["collapsed_chapter_labels"], json!(["collapsed-ch"]));
        assert_eq!(
            cf_entry["metadata"]["committed_sheets"],
            json!(edit_lsn.to_string())
        );
        assert_eq!(ch_open.label, "open-ch");

        // Expanded (`expand: true`): collapsed chapter appears top-level with `collapsed: true` & `commit_sha`.
        let expanded = unwrap_log(log(&ro, root, &json!({ "expand": true })));
        assert_eq!(expanded["expanded"], json!(true));
        let exp_entries = expanded["entries"].as_array().expect("expanded entries");
        let cf_exp = exp_entries
            .iter()
            .find(|e| e["kind"] == "commit_frame" && e["lsn"] == cf_lsn)
            .expect("commit_frame expanded");
        assert_eq!(cf_exp["folded"], json!(false));
        let ch_exp = exp_entries
            .iter()
            .find(|e| e["kind"] == "chapter" && e["label"] == "collapsed-ch")
            .expect("unfolded chapter");
        assert_eq!(ch_exp["collapsed"], json!(true));
        assert_eq!(ch_exp["commit_sha"], json!(commit_sha));
    }

    #[test]
    fn offline_diff_skips_unchanged_and_honors_include_flags() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path();
        let mut store = Store::init(Arc::new(RealFs), root.to_path_buf()).unwrap();
        let actor = store.intern_actor("agent").unwrap();

        for (p, body) in [
            ("u1.txt", b"stay 1\n".as_slice()),
            ("u2.txt", b"stay 2\n".as_slice()),
            ("c.txt", b"v1\n".as_slice()),
        ] {
            let ctx = store.plan_ctx();
            let rel = RelPath::new(p).unwrap();
            let planned = store
                .timeline()
                .plan_capture(0, &rel, body, false, 0o644, actor, None, None, &ctx)
                .unwrap();
            store.commit(planned).unwrap();
        }
        let from_lsn = store.timeline().last_lsn();
        let ctx = store.plan_ctx();
        let planned = store
            .timeline()
            .plan_capture(
                0,
                &RelPath::new("c.txt").unwrap(),
                b"v2\n",
                false,
                0o644,
                actor,
                None,
                None,
                &ctx,
            )
            .unwrap();
        store.commit(planned).unwrap();
        drop(store);

        let ro = Store::open_read_only(Arc::new(RealFs), root.to_path_buf()).unwrap();
        let def = diff(&ro, root, &json!({ "from": from_lsn, "to": "@" }))
            .unwrap_or_else(|e| panic!("{}: {}", e.code, e.message));
        assert_eq!(def["files"].as_array().unwrap().len(), 1);
        assert_eq!(def["files"][0]["path"], "c.txt");

        let inc = diff(
            &ro,
            root,
            &json!({ "from": from_lsn, "to": "@", "include_unchanged": true }),
        )
        .unwrap_or_else(|e| panic!("{}: {}", e.code, e.message));
        assert_eq!(inc["files"].as_array().unwrap().len(), 3);

        let no_content = diff(
            &ro,
            root,
            &json!({ "from": from_lsn, "to": "@", "include_content": false }),
        )
        .unwrap_or_else(|e| panic!("{}: {}", e.code, e.message));
        assert!(no_content["files"][0]["before"].is_null());
        assert!(no_content["files"][0]["after"].is_null());
    }
}
