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
const MAX_DIFF_TEXT_BYTES: i64 = 4 * 1024 * 1024;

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
    let filter = match params.get("path").and_then(Value::as_str) {
        None => None,
        Some(path) => Some(
            RelPath::new(path)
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
    // Newest first.
    entries.sort_by_key(|entry| entry["lsn"].as_u64().unwrap_or(0));
    entries.reverse();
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
        "root": sheafd::error::root_json(root),
        "entries": entries,
        "total": total,
        "truncated": total > entries.len(),
    }))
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
            RelPath::new(path)
                .map_err(|err| CliError::new("invalid_params", format!("invalid diff path: {err}")))?,
        ),
    };
    let paths = timeline
        .path_state(0)
        .map_err(|err| CliError::new("store", format!("path state unavailable: {err}")))?;
    let mut files = Vec::new();
    let mut text_budget = MAX_DIFF_TEXT_BYTES;
    let mut diff_budget = MAX_DIFF_TEXT_BYTES;
    let mut truncated = false;
    for file in timeline.file_ids() {
        if files.len() >= MAX_DIFF_FILES {
            truncated = true;
            break;
        }
        let before = project_at(store, file, from)?;
        let after = project_at(store, file, to)?;
        if before.is_none() && after.is_none() {
            continue;
        }
        let path_str = paths.path_of(file).map(|path| path.as_str());
        if let Some(filter) = &filter {
            let under = paths.path_of(file).is_some_and(|path| path.starts_with(filter));
            if !under {
                continue;
            }
        }
        let changed = before != after;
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
        "root": sheafd::error::root_json(root),
        "from": from,
        "to": to,
        "files": files,
        "truncated": truncated,
    }))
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
