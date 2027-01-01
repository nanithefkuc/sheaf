//! Overlay Views & Verify Hook management (design §5.2, §3.6.3).
//!
//! View lifecycle metadata is stored durably in the WAL (`Record::ViewSpawn` /
//! `Record::ViewDrop`), so active Views survive daemon restarts.
//!
//! * Materialization uses copy-on-divergence (never hardlinks): tries Linux
//!   `FICLONE` reflink when copying from the main tree, falling back cleanly
//!   to regular writes from the store projection.
//! * Upward-discovery boundary (§5.2): creates a real linked Git worktree when
//!   `.git` exists and `--no-git-worktree` is false (falling back to a stub
//!   `.git` file when the repo has no commits yet or `--no-git-worktree` is
//!   set) and injects `GIT_CEILING_DIRECTORIES` on `view exec`.
//! * Scratch-View verification (§3.6.3): runs `[verify].command` against a
//!   frozen View copy so `on_fail = "revert"` can reject broken changes before
//!   they touch the main workspace.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sheaf_core::blob::{BlobSource, hash_bytes, hash_hex};
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::{ActorId, FileId, Lsn, OpGroupId, SheetId, ViewId};
use sheaf_core::mask::Mask;
use sheaf_core::pathmap::check_transition;
use sheaf_core::sheet::ContentKind;
use sheaf_core::timeline::{Planned, Timeline, TimelineError, ViewApplyFileSpec};
use sheaf_protocol::dto::ViewRefreshResult;
use sheaf_protocol::{RpcError, codes};
pub use sheaf_store::record::{
    ViewGitMode, ViewLifecycleState, ViewMetaRecord, ViewPolicy, ViewVerificationRecord,
    ViewWorkerRecord,
};
use sheaf_store::record::{AnnotationRecord, AnnotationTarget, Record};
use sheaf_store::store::Store;
use sheaf_store::wal::WalRecord;

use crate::capture::now_ns;
use crate::editor::{DirtyBufferRegistry, DirtyHazard};
use crate::error::{plan_error_to_rpc_with_timeline, root_json};
use crate::views::{self, DiffHunk};

/// Stub `.git` file content placed in non-worktree Views to stop upward Git discovery (§5.2).
pub const STUB_GIT_FILE_CONTENT: &str = "gitdir: /nonexistent-sheaf-view-boundary\n";

/// Active or historical View metadata reconstructed from WAL records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewMeta {
    pub id: ViewId,
    pub view_uid: String,
    pub name: String,
    pub parent: ViewId,
    pub at_lsn: Lsn,
    pub root: PathBuf,
    pub owner_session: Option<String>,
    pub owner_actor: Option<String>,
    pub owner_pid: Option<u32>,
    pub policy: ViewPolicy,
    pub purpose: Option<String>,
    pub is_legacy_unowned: bool,
    pub git_mode: ViewGitMode,
    pub git_worktree_requested: bool,
    pub git_fallback_reason: Option<String>,
    pub created_at_ns: u64,
    pub last_activity_ns: u64,
    pub delegated_workers: Vec<ViewWorkerRecord>,
    pub last_verification: Option<ViewVerificationRecord>,
    pub lifecycle_state: ViewLifecycleState,
}

impl ViewMeta {
    pub fn to_record(&self) -> ViewMetaRecord {
        ViewMetaRecord {
            view: self.id,
            view_uid: self.view_uid.clone(),
            name: self.name.clone(),
            owner_session: self.owner_session.clone(),
            owner_actor: self.owner_actor.clone(),
            owner_pid: self.owner_pid,
            policy: self.policy,
            purpose: self.purpose.clone(),
            git_mode: self.git_mode,
            git_worktree_requested: self.git_worktree_requested,
            git_fallback_reason: self.git_fallback_reason.clone(),
            created_at_ns: self.created_at_ns,
            last_activity_ns: self.last_activity_ns,
            delegated_workers: self.delegated_workers.clone(),
            last_verification: self.last_verification.clone(),
            lifecycle_state: self.lifecycle_state,
        }
    }

    pub fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "view_uid": self.view_uid,
            "name": self.name,
            "parent": self.parent,
            "at_lsn": self.at_lsn,
            "root": self.root.display().to_string(),
            "owner_session": self.owner_session,
            "owner_actor": self.owner_actor,
            "owner_pid": self.owner_pid,
            "policy": self.policy.as_str(),
            "purpose": self.purpose,
            "legacy_unowned": self.is_legacy_unowned,
            "git_mode": self.git_mode.as_str(),
            "git_worktree_requested": self.git_worktree_requested,
            "git_fallback_reason": self.git_fallback_reason,
            "created_at_ns": self.created_at_ns,
            "last_activity_ns": self.last_activity_ns,
            "delegated_workers": self.delegated_workers.iter().map(worker_to_json).collect::<Vec<_>>(),
            "last_verification": self.last_verification.as_ref().map(verification_to_json),
            "lifecycle_state": self.lifecycle_state.as_str(),
        })
    }
}

pub fn worker_to_json(w: &ViewWorkerRecord) -> Value {
    json!({
        "worker_id": w.worker_id,
        "session": w.session,
        "actor": w.actor,
        "pid": w.pid,
        "role": w.role,
        "attached_at_ns": w.attached_at_ns,
        "last_seen_ns": w.last_seen_ns,
        "active": w.active,
        "liveness": if w.active { check_pid_liveness(w.pid).as_str() } else { "detached" },
    })
}

pub fn verification_to_json(v: &ViewVerificationRecord) -> Value {
    json!({
        "passed": v.passed,
        "at_lsn": v.at_lsn,
        "view_digest": v.view_digest,
        "command": v.command,
        "timestamp_ns": v.timestamp_ns,
        "exit_code": v.exit_code,
        "timed_out": v.timed_out,
    })
}

/// Options for spawning a new overlay View.
#[derive(Clone, Debug, Default)]
pub struct SpawnViewOpts {
    pub no_git_worktree: bool,
    pub policy: Option<ViewPolicy>,
    pub purpose: Option<String>,
    pub owner_session: Option<String>,
    pub owner_actor: Option<String>,
    pub owner_pid: Option<u32>,
    pub external_ref: Option<String>,
    pub lease_id: Option<String>,
    pub lease_ttl_s: Option<u64>,
    pub disconnect_grace_s: Option<u64>,
    pub from: Option<Value>,
}

/// Options for refreshing an existing overlay View in-place against `main` (View 0).
#[derive(Clone, Debug, Default)]
pub struct RefreshViewOpts {
    pub dry_run: bool,
    pub reset_paths: Vec<String>,
    pub keep_diverged: bool,
    pub actor: Option<String>,
}

/// Historical or active View entry reconstructed from the WAL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewHistoryEntry {
    pub meta: ViewMeta,
    pub active: bool,
    pub dropped_at_lsn: Option<Lsn>,
}

/// Process liveness classification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessLiveness {
    Alive,
    Exited,
    Unknown,
}

impl ProcessLiveness {
    pub fn as_str(self) -> &'static str {
        match self {
            ProcessLiveness::Alive => "alive",
            ProcessLiveness::Exited => "exited",
            ProcessLiveness::Unknown => "unknown",
        }
    }
}

/// Output of running a `[verify]` command.
#[derive(Clone, Debug)]
pub struct VerifyHookResult {
    pub command: String,
    pub passed: bool,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
}

impl VerifyHookResult {
    pub fn to_json(&self) -> Value {
        json!({
            "command": self.command,
            "passed": self.passed,
            "exit_code": self.exit_code,
            "timed_out": self.timed_out,
            "duration_ms": self.duration_ms,
            "stdout": self.stdout,
            "stderr": self.stderr,
        })
    }
}

/// Validates a View name: non-empty, ASCII alnum/`-`/`_`/`.`, no path separators.
pub fn validate_view_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 64 {
        return Err("view name must be 1..=64 characters".to_owned());
    }
    if name == "main" || name == "." || name == ".." || name.contains("..") {
        return Err(format!("reserved or invalid view name {name:?}"));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(format!(
            "view name {name:?} may contain only ASCII letters, digits, '-', '_', '.'"
        ));
    }
    Ok(())
}

fn infer_git_mode_from_disk(view_root: &Path) -> ViewGitMode {
    let dot_git = view_root.join(".git");
    let Ok(meta) = fs::symlink_metadata(&dot_git) else {
        return ViewGitMode::StubBoundary;
    };
    if !meta.file_type().is_file() {
        return ViewGitMode::StubBoundary;
    }
    match fs::read_to_string(&dot_git) {
        Ok(content) if content.trim() == STUB_GIT_FILE_CONTENT.trim() => ViewGitMode::StubBoundary,
        Ok(content) if content.starts_with("gitdir:") => ViewGitMode::LinkedWorktree,
        _ => ViewGitMode::StubBoundary,
    }
}

fn view_root_owned_by_failed_worktree(repo_root: &Path, view_root: &Path) -> bool {
    let Ok(meta) = fs::symlink_metadata(view_root) else {
        return false;
    };
    if !meta.is_dir() {
        return false;
    }
    let Ok(rd) = fs::read_dir(view_root) else {
        return false;
    };
    let entries: Vec<_> = rd.filter_map(Result::ok).collect();
    if entries.is_empty() {
        return true;
    }
    if entries.len() != 1 || entries[0].file_name() != ".git" {
        return false;
    }
    let dot_git = view_root.join(".git");
    let Ok(git_meta) = fs::symlink_metadata(&dot_git) else {
        return false;
    };
    if !git_meta.file_type().is_file() {
        return false;
    }
    let Ok(content) = fs::read_to_string(&dot_git) else {
        return false;
    };
    let Some(gitdir) = content.trim().strip_prefix("gitdir:").map(str::trim) else {
        return false;
    };
    let expected_raw = repo_root.join(".git").join("worktrees");
    let expected_canon = expected_raw
        .canonicalize()
        .unwrap_or_else(|_| expected_raw.clone());
    let actual_path = Path::new(gitdir);
    let actual_canon = actual_path
        .canonicalize()
        .unwrap_or_else(|_| actual_path.to_path_buf());
    actual_canon.starts_with(&expected_canon) || actual_path.starts_with(&expected_raw)
}

/// Reconstructs every spawned View (both active and dropped) in WAL order.
pub fn all_views_history(records: &[WalRecord]) -> Vec<ViewHistoryEntry> {
    let mut entries: Vec<ViewHistoryEntry> = Vec::new();
    let mut index_by_id: BTreeMap<ViewId, usize> = BTreeMap::new();
    for entry in records {
        match &entry.record {
            Record::ViewSpawn {
                view,
                name,
                parent,
                at_lsn,
                root,
            } => {
                let root_path = PathBuf::from(root);
                let git_mode = infer_git_mode_from_disk(&root_path);
                let meta = ViewMeta {
                    id: *view,
                    view_uid: format!("legacy-{view}"),
                    name: name.clone(),
                    parent: *parent,
                    at_lsn: *at_lsn,
                    root: root_path,
                    owner_session: None,
                    owner_actor: None,
                    owner_pid: None,
                    policy: ViewPolicy::Persistent,
                    purpose: None,
                    is_legacy_unowned: true,
                    git_mode,
                    git_worktree_requested: git_mode == ViewGitMode::LinkedWorktree,
                    git_fallback_reason: None,
                    created_at_ns: 0,
                    last_activity_ns: 0,
                    delegated_workers: Vec::new(),
                    last_verification: None,
                    lifecycle_state: ViewLifecycleState::Active,
                };
                let idx = entries.len();
                entries.push(ViewHistoryEntry {
                    meta,
                    active: true,
                    dropped_at_lsn: None,
                });
                index_by_id.insert(*view, idx);
            }
            Record::ViewMeta(rec) => {
                if let Some(&idx) = index_by_id.get(&rec.view) {
                    let meta = &mut entries[idx].meta;
                    meta.view_uid = rec.view_uid.clone();
                    meta.name = rec.name.clone();
                    meta.owner_session = rec.owner_session.clone();
                    meta.owner_actor = rec.owner_actor.clone();
                    meta.owner_pid = rec.owner_pid;
                    meta.policy = rec.policy;
                    meta.purpose = rec.purpose.clone();
                    meta.is_legacy_unowned = false;
                    meta.git_mode = rec.git_mode;
                    meta.git_worktree_requested = rec.git_worktree_requested;
                    meta.git_fallback_reason = rec.git_fallback_reason.clone();
                    meta.created_at_ns = rec.created_at_ns;
                    meta.last_activity_ns = rec.last_activity_ns;
                    meta.delegated_workers = rec.delegated_workers.clone();
                    meta.last_verification = rec.last_verification.clone();
                    meta.lifecycle_state = rec.lifecycle_state;
                }
            }
            Record::ViewDrop { view, .. } => {
                if let Some(&idx) = index_by_id.get(view) {
                    entries[idx].active = false;
                    entries[idx].dropped_at_lsn = Some(entry.lsn);
                }
            }
            Record::Annotation(ann) => {
                if let AnnotationTarget::View(view) = &ann.target {
                    if let Some(&idx) = index_by_id.get(view) {
                        if let Some(raw_lsn) = ann.metadata.get("at_lsn") {
                            if let Ok(parsed) = raw_lsn.parse::<Lsn>() {
                                entries[idx].meta.at_lsn = parsed;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    entries
}

/// Reconstructs the map of currently active Views (`name -> ViewMeta`) from WAL records.
pub fn active_views(records: &[WalRecord]) -> BTreeMap<String, ViewMeta> {
    let mut map = BTreeMap::new();
    for entry in all_views_history(records) {
        if entry.active {
            map.insert(entry.meta.name.clone(), entry.meta);
        }
    }
    map
}

/// Allocates the next unused `ViewId` (>= 1).
pub fn next_view_id(records: &[WalRecord]) -> ViewId {
    let mut max_id: ViewId = 0;
    for entry in records {
        if let Record::ViewSpawn { view, .. } = &entry.record {
            max_id = max_id.max(*view);
        }
    }
    max_id + 1
}

/// Resolves the on-disk directory path for a View from `config.views.root`.
pub fn resolve_view_root(repo_root: &Path, template: &str, name: &str) -> PathBuf {
    let repo_name = repo_root
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("repo");
    let expanded = template
        .replace("{view}", name)
        .replace("{repo}", repo_name);
    #[cfg(windows)]
    let normalized = expanded.replace('/', "\\");
    #[cfg(not(windows))]
    let normalized = expanded.clone();
    let path = PathBuf::from(&normalized);
    if path.is_absolute() {
        return path;
    }
    let mut out = repo_root.to_path_buf();
    for seg in expanded.split(['/', '\\']) {
        match seg {
            "" | "." => {}
            ".." => {
                out.pop();
            }
            part => out.push(part),
        }
    }
    out
}

struct SpawnSource {
    at_lsn: Lsn,
    masks: BTreeMap<FileId, Mask>,
    dir: Mask,
    from_ref_label: String,
    from_branch: Option<String>,
}

fn validate_snapshot_resolvable(
    tl: &Timeline,
    blobs: &dyn BlobSource,
    dir: &Mask,
    masks: &BTreeMap<FileId, Mask>,
    label: &str,
) -> Result<(), String> {
    for did in dir.iter() {
        if tl.dir_log().get(did).is_none() {
            return Err(format!(
                "cannot spawn view from ref {label:?}: unknown DirOp {did}"
            ));
        }
    }
    let paths = tl
        .dir_log()
        .path_state(dir)
        .map_err(|err| format!("invalid path state for ref {label:?}: {err}"))?;
    for (&fid, mask) in masks {
        if mask.is_empty() {
            continue;
        }
        if tl.file_dag(fid).is_none() {
            return Err(format!(
                "cannot spawn view from ref {label:?}: missing file DAG {fid}"
            ));
        }
        for sid in mask.iter() {
            if tl.sheet_file(sid) != Some(fid) {
                return Err(format!(
                    "cannot spawn view from ref {label:?}: sheet {sid} does not belong to file {fid}"
                ));
            }
        }
    }
    for (fid, entry) in paths.iter() {
        if entry.entry != EntryKind::File {
            continue;
        }
        let mask = masks.get(&fid).cloned().unwrap_or_default();
        if mask.is_empty() {
            continue;
        }
        tl.resolve_mask(fid, &mask, blobs).map_err(|err| {
            format!(
                "cannot resolve {} from ref {label:?}: {err}",
                entry.path.as_str()
            )
        })?;
    }
    Ok(())
}

fn resolve_spawn_source(store: &Store, from_val: &Value) -> Result<SpawnSource, String> {
    let tl = store.timeline();
    let resolved = crate::refs::resolve_json_ref(from_val, tl, store.records(), now_ns())
        .map_err(|err| err.to_string())?;
    if resolved.lsn > tl.last_lsn() {
        return Err(format!(
            "reference {:?} resolves to LSN {} past store last_lsn {}",
            resolved.label,
            resolved.lsn,
            tl.last_lsn()
        ));
    }
    if let Some(branch_name) = resolved.label.strip_prefix("branch:") {
        let branch_name = branch_name.to_owned();
        let branch = tl
            .branches()
            .get(&branch_name)
            .ok_or_else(|| format!("unknown branch {branch_name:?}"))?;
        let target_masks = branch.masks.clone();
        let target_dir = branch.dir.clone();
        let target_at_lsn = resolved.lsn;
        validate_snapshot_resolvable(tl, store.blobs(), &target_dir, &target_masks, &resolved.label)?;
        return Ok(SpawnSource {
            at_lsn: target_at_lsn,
            masks: target_masks,
            dir: target_dir,
            from_ref_label: resolved.label,
            from_branch: Some(branch_name),
        });
    }

    let target_at_lsn = resolved.lsn;
    let target_dir = tl
        .dir_mask_at(0, target_at_lsn)
        .map_err(|err| format!("cannot resolve directory state at LSN {target_at_lsn}: {err}"))?;
    let mut all_fids: BTreeSet<FileId> = tl.file_ids().collect();
    if let Ok(v0_masks) = tl.masks(0) {
        all_fids.extend(v0_masks.keys().copied());
    }
    let mut target_masks = BTreeMap::new();
    for fid in all_fids {
        let mask = tl.mask_at(0, fid, target_at_lsn).map_err(|err| {
            format!(
                "cannot snapshot ref {:?} at LSN {target_at_lsn}: {err}",
                resolved.label
            )
        })?;
        if !mask.is_empty() {
            target_masks.insert(fid, mask);
        }
    }
    validate_snapshot_resolvable(
        tl,
        store.blobs(),
        &target_dir,
        &target_masks,
        &resolved.label,
    )?;
    Ok(SpawnSource {
        at_lsn: target_at_lsn,
        masks: target_masks,
        dir: target_dir,
        from_ref_label: resolved.label,
        from_branch: None,
    })
}

/// Spawns a new View from View 0 (or from an explicit Branch / historical ref
/// when `opts.from` is set), writes the boundary `.git` file/worktree,
/// publishes durable ownership/policy metadata, and materializes its
/// projections into `view_root` (no hardlinks).
pub fn spawn_view(
    store: &mut Store,
    name: &str,
    opts: SpawnViewOpts,
) -> Result<ViewMeta, String> {
    validate_view_name(name)?;
    let existing = active_views(store.records());
    if existing.contains_key(name) {
        return Err(format!("view {name:?} already exists"));
    }
    let repo_root = store.root().to_path_buf();
    let template = store.config().views.root.clone();
    let view_root = resolve_view_root(&repo_root, &template, name);
    if view_root.exists() || fs::symlink_metadata(&view_root).is_ok() {
        return Err(format!(
            "view directory {} already exists",
            view_root.display()
        ));
    }

    // Resolve `--from` ref and verify target blobs/masks BEFORE creating
    // `view_root` or publishing any WAL records.
    let spawn_source = match opts.from.as_ref() {
        Some(from_val) => Some(resolve_spawn_source(store, from_val)?),
        None => None,
    };

    let view_id = next_view_id(store.records());
    let at_lsn = spawn_source
        .as_ref()
        .map_or_else(|| store.timeline().last_lsn(), |src| src.at_lsn);
    let created_at_ns = now_ns();
    let uid_seed = format!(
        "{}:{}:{}:{}",
        store.store_id(),
        view_id,
        created_at_ns,
        name
    );
    let uid_hex = hash_hex(&hash_bytes(uid_seed.as_bytes()));
    let view_uid = format!("vw-{}", &uid_hex[..16]);

    // Prepare the directory & upward-discovery Git boundary (§5.2).
    if let Some(parent) = view_root.parent() {
        fs::create_dir_all(parent)
            .map_err(|err| format!("failed to create views parent dir: {err}"))?;
    }
    let git_worktree_requested = !opts.no_git_worktree;
    let mut git_mode = ViewGitMode::StubBoundary;
    let mut git_fallback_reason: Option<String> = None;

    if git_worktree_requested {
        if !repo_root.join(".git").exists() {
            git_fallback_reason = Some("parent repository has no .git directory".to_owned());
        } else {
            let output = Command::new("git")
                .arg("-C")
                .arg(&repo_root)
                .args(["worktree", "add", "--no-checkout", "--detach"])
                .arg(&view_root)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .output();
            match output {
                Ok(out) if out.status.success() => {
                    git_mode = ViewGitMode::LinkedWorktree;
                }
                Ok(out) => {
                    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                    let detail = if !stderr.is_empty() {
                        stderr
                    } else if !stdout.is_empty() {
                        stdout
                    } else {
                        format!("git worktree add exited with {}", out.status)
                    };
                    git_fallback_reason = Some(detail.clone());
                    if fs::symlink_metadata(&view_root).is_ok() {
                        if view_root_owned_by_failed_worktree(&repo_root, &view_root) {
                            if let Err(rm_err) = fs::remove_dir_all(&view_root) {
                                return Err(format!(
                                    "git worktree add failed ({detail}) and cleaning empty/owned partial directory {} failed: {rm_err}",
                                    view_root.display()
                                ));
                            }
                        } else {
                            return Err(format!(
                                "git worktree add failed ({detail}) and {} already exists (not owned by a partial worktree of this repo; refusing to remove or overwrite)",
                                view_root.display()
                            ));
                        }
                    }
                }
                Err(err) => {
                    git_fallback_reason = Some(format!("failed to invoke git: {err}"));
                }
            }
        }
    }

    if git_mode == ViewGitMode::StubBoundary {
        fs::create_dir(&view_root)
            .map_err(|err| format!("failed to create view dir: {err}"))?;
        // Stub gitfile boundary so Git never climbs out into the parent repo (§5.2).
        let stub = view_root.join(".git");
        if let Err(err) = fs::write(&stub, STUB_GIT_FILE_CONTENT) {
            let _ = fs::remove_dir_all(&view_root);
            return Err(format!(
                "failed to write stub .git boundary {}: {err}",
                stub.display()
            ));
        }
    }

    let meta = ViewMeta {
        id: view_id,
        view_uid,
        name: name.to_owned(),
        parent: 0,
        at_lsn,
        root: view_root.clone(),
        owner_session: opts.owner_session.filter(|s| !s.trim().is_empty()),
        owner_actor: opts.owner_actor.filter(|s| !s.trim().is_empty()),
        owner_pid: opts.owner_pid,
        policy: opts.policy.unwrap_or(ViewPolicy::Persistent),
        purpose: opts.purpose.filter(|s| !s.trim().is_empty()),
        is_legacy_unowned: false,
        git_mode,
        git_worktree_requested,
        git_fallback_reason,
        created_at_ns,
        last_activity_ns: created_at_ns,
        delegated_workers: Vec::new(),
        last_verification: None,
        lifecycle_state: ViewLifecycleState::Active,
    };

    // Publish durable ViewSpawn + ViewMeta (+ optional View Annotation + seeded
    // mask/dir transitions) atomically.
    let mut batch = vec![
        Record::ViewSpawn {
            view: view_id,
            name: name.to_owned(),
            parent: 0,
            at_lsn,
            root: view_root.display().to_string(),
        },
        Record::ViewMeta(meta.to_record()),
    ];
    let external_ref = opts.external_ref.filter(|s| !s.trim().is_empty());
    let lease_id = opts.lease_id.filter(|s| !s.trim().is_empty());
    let mut metadata = BTreeMap::new();
    if let Some(lid) = lease_id {
        metadata.insert("lease_id".to_owned(), lid);
    }
    if let Some(ttl_s) = opts.lease_ttl_s {
        metadata.insert("lease_ttl_s".to_owned(), ttl_s.to_string());
    }
    if let Some(grace_s) = opts.disconnect_grace_s {
        metadata.insert("disconnect_grace_s".to_owned(), grace_s.to_string());
    }
    if let Some(ref src) = spawn_source {
        metadata.insert("from_ref".to_owned(), src.from_ref_label.clone());
        if let Some(ref branch_name) = src.from_branch {
            metadata.insert("from_branch".to_owned(), branch_name.clone());
        }
    }
    if external_ref.is_some() || !metadata.is_empty() {
        batch.push(Record::Annotation(AnnotationRecord {
            target: AnnotationTarget::View(view_id),
            external_ref,
            metadata,
        }));
    }
    if let Some(ref src) = spawn_source {
        let tl = store.timeline();
        let v0_dir = tl
            .dir_mask(0)
            .map_err(|err| format!("main dir mask unavailable: {err}"))?;
        let v0_masks = tl
            .masks(0)
            .map_err(|err| format!("main masks unavailable: {err}"))?;
        // Use `txn: Some(at_lsn)` matching `ViewSpawn.at_lsn` so `MaskLog::record`
        // replaces the View 0 spawn-time snapshot in place with no phantom entry.
        if src.dir != v0_dir {
            let dir_on = src.dir.difference(&v0_dir);
            let dir_off = v0_dir.difference(&src.dir);
            if !dir_on.is_empty() || !dir_off.is_empty() {
                batch.push(Record::DirMaskTransition {
                    view: view_id,
                    on: dir_on,
                    off: dir_off,
                    txn: Some(at_lsn),
                });
            }
        }
        let mut fids: BTreeSet<FileId> = v0_masks.keys().copied().collect();
        fids.extend(src.masks.keys().copied());
        for fid in fids {
            let cur = v0_masks.get(&fid).cloned().unwrap_or_default();
            let want = src.masks.get(&fid).cloned().unwrap_or_default();
            if cur != want {
                let on = want.difference(&cur);
                let off = cur.difference(&want);
                if !on.is_empty() || !off.is_empty() {
                    batch.push(Record::MaskTransition {
                        view: view_id,
                        file: fid,
                        on,
                        off,
                        txn: Some(at_lsn),
                    });
                }
            }
        }
    }
    if let Err(err) = store.publish_metadata_batch(&batch) {
        let _ = drop_view_files(&repo_root, &view_root, git_mode);
        if store.timeline().view_ids().any(|v| v == view_id) {
            let mut failed_meta = meta.clone();
            failed_meta.lifecycle_state = ViewLifecycleState::Abandoned;
            let _ = store.publish_metadata(Record::ViewMeta(failed_meta.to_record()));
            let _ = store.publish_metadata(Record::ViewDrop {
                view: view_id,
                name: name.to_owned(),
            });
        }
        return Err(format!("failed to publish ViewSpawn/ViewMeta: {err}"));
    }

    // Materialize every tracked directory and file of `view_id` into `view_root`.
    if let Err(err) = materialize_view_tree(store, view_id, &view_root) {
        let _ = drop_view_files(&repo_root, &view_root, git_mode);
        let mut failed_meta = meta.clone();
        failed_meta.lifecycle_state = ViewLifecycleState::Abandoned;
        let _ = store.publish_metadata(Record::ViewMeta(failed_meta.to_record()));
        let _ = store.publish_metadata(Record::ViewDrop {
            view: view_id,
            name: name.to_owned(),
        });
        return Err(err);
    }

    Ok(meta)
}

fn ensure_parent_dirs_for_file(view_root: &Path, dst: &Path) -> Result<(), String> {
    let Some(parent) = dst.parent() else {
        return Ok(());
    };
    if parent == view_root {
        return Ok(());
    }
    // Clear any stale non-directory blocking an ancestor path segment inside `view_root`.
    if let Ok(rel_parent) = parent.strip_prefix(view_root) {
        let mut cur = view_root.to_path_buf();
        for comp in rel_parent.components() {
            cur.push(comp);
            if let Ok(meta) = fs::symlink_metadata(&cur) {
                if !meta.is_dir() {
                    fs::remove_file(&cur).map_err(|err| {
                        format!("remove non-dir blocking {}: {err}", cur.display())
                    })?;
                }
            }
        }
    }
    fs::create_dir_all(parent)
        .map_err(|err| format!("create parent {}: {err}", parent.display()))
}

fn write_resolved_entry_to_view(
    repo_root: &Path,
    view_root: &Path,
    rel: &RelPath,
    resolved: &Resolved,
) -> Result<(), String> {
    let dst = sheaf_core::path_policy::join_rel_path(view_root, rel);
    ensure_parent_dirs_for_file(view_root, &dst)?;
    if let Ok(meta) = fs::symlink_metadata(&dst) {
        if meta.is_dir() {
            fs::remove_dir_all(&dst)
                .map_err(|err| format!("remove replaced dir {}: {err}", dst.display()))?;
        }
    }
    let parent = dst.parent().unwrap_or(view_root);
    let nonce = SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".sheaf-txn-refresh-{}-{nonce}", std::process::id()));

    match resolved.kind {
        ContentKind::Symlink => {
            #[cfg(unix)]
            {
                use std::os::unix::ffi::OsStrExt;
                let target = std::ffi::OsStr::from_bytes(&resolved.bytes);
                symlink(target, &tmp)
                    .map_err(|err| format!("create symlink {}: {err}", dst.display()))?;
                if let Err(err) = fs::rename(&tmp, &dst) {
                    let _ = fs::remove_file(&tmp);
                    return Err(format!("rename symlink {}: {err}", dst.display()));
                }
            }
            #[cfg(windows)]
            {
                let _ = tmp;
                return Err(format!(
                    "symlink materialization into Views is unsupported on Windows ({})",
                    dst.display()
                ));
            }
        }
        _ => {
            #[cfg(target_os = "linux")]
            let reflinked =
                try_reflink_matching_main(repo_root, rel, &resolved.bytes, &tmp);
            #[cfg(not(target_os = "linux"))]
            let reflinked = {
                let _ = repo_root;
                false
            };
            if !reflinked {
                if let Err(err) = fs::write(&tmp, &resolved.bytes) {
                    let _ = fs::remove_file(&tmp);
                    return Err(format!("write {}: {err}", dst.display()));
                }
            }
            #[cfg(unix)]
            {
                let perms = fs::Permissions::from_mode(resolved.mode.unwrap_or(0o644) & 0o7777);
                let _ = fs::set_permissions(&tmp, perms);
            }
            #[cfg(windows)]
            {
                if fs::symlink_metadata(&dst).is_ok_and(|m| m.file_type().is_symlink()) {
                    let _ = fs::remove_file(&dst);
                }
            }
            if let Err(err) = fs::rename(&tmp, &dst) {
                let _ = fs::remove_file(&tmp);
                return Err(format!("rename {}: {err}", dst.display()));
            }
        }
    }
    Ok(())
}

fn materialize_view_tree(store: &Store, view_id: ViewId, view_root: &Path) -> Result<(), String> {
    let timeline = store.timeline();
    let paths = timeline
        .path_state(view_id)
        .map_err(|err| format!("view path state unavailable: {err}"))?;
    let mut entries: Vec<(u64, RelPath, EntryKind)> = paths
        .iter()
        .map(|(fid, entry)| (fid, entry.path.clone(), entry.entry))
        .collect();
    entries.sort_by(|a, b| a.1.as_str().cmp(b.1.as_str()));

    for (file_id, rel, kind) in entries {
        let dst = sheaf_core::path_policy::join_rel_path(view_root, &rel);
        if kind == EntryKind::Dir {
            fs::create_dir_all(&dst)
                .map_err(|err| format!("create dir {}: {err}", dst.display()))?;
            continue;
        }
        let mask = timeline.mask(view_id, file_id).unwrap_or_default();
        if mask.is_empty() {
            continue;
        }
        if timeline.file_dag(file_id).is_none() {
            continue;
        }
        let resolved = timeline
            .resolve_mask(file_id, &mask, store.blobs())
            .map_err(|err| format!("project {}: {err}", rel.as_str()))?;
        write_resolved_entry_to_view(store.root(), view_root, &rel, &resolved)?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn try_reflink_matching_main(
    repo_root: &Path,
    rel: &RelPath,
    expected_bytes: &[u8],
    dst: &Path,
) -> bool {
    use std::os::unix::io::AsRawFd;
    const FICLONE: libc::Ioctl = 0x4004_9409 as libc::Ioctl;
    let main_src = sheaf_core::path_policy::join_rel_path(repo_root, rel);
    let Ok(meta) = fs::symlink_metadata(&main_src) else {
        return false;
    };
    if !meta.is_file() || meta.len() as usize != expected_bytes.len() {
        return false;
    }
    let Ok(src_bytes) = fs::read(&main_src) else {
        return false;
    };
    if src_bytes != expected_bytes {
        return false;
    }
    let Ok(src_file) = fs::File::open(&main_src) else {
        return false;
    };
    let Ok(dst_file) = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dst)
    else {
        return false;
    };
    let rc = unsafe { libc::ioctl(dst_file.as_raw_fd(), FICLONE, src_file.as_raw_fd()) };
    if rc == 0 {
        if let Ok(dmeta) = dst_file.metadata() {
            if dmeta.len() as usize == expected_bytes.len() {
                return true;
            }
        }
    }
    drop(dst_file);
    let _ = fs::remove_file(dst);
    false
}

/// Scans `meta.root` and captures any created, moved, modified, or deleted
/// tracked files into the View's timeline (`meta.id`). Returns the number of
/// committed transactions. When captures touch >=2 distinct files, confirms an
/// `OpGroup` covering the batch so multi-file edits stay selectable together.
pub fn sync_view(store: &mut Store, meta: &ViewMeta, actor_name: &str) -> Result<usize, String> {
    if !meta.root.is_dir() {
        return Err(format!("view directory {} is missing", meta.root.display()));
    }
    let actor = store
        .intern_actor(actor_name)
        .map_err(|err| format!("failed to intern view actor: {err}"))?;

    // Walk on-disk files inside the view root (excluding `.git` and `.sheaf`).
    let mut disk_files: BTreeMap<RelPath, (Vec<u8>, bool, u32)> = BTreeMap::new();
    walk_view_dir(&meta.root, Path::new(""), &mut disk_files)
        .map_err(|err| format!("scan view {}: {err}", meta.name))?;

    let mut tracked_now: BTreeMap<RelPath, (FileId, EntryKind)> = store
        .timeline()
        .path_state(meta.id)
        .map_err(|err| format!("view path state unavailable: {err}"))?
        .iter()
        .map(|(fid, e)| (e.path.clone(), (fid, e.entry)))
        .collect();

    let mut commits = 0usize;

    // 0. Detect renames (`plan_move`) between disappeared tracked files and newly created disk files
    // before capturing or unlinking so FileId identity and Move DirOps are preserved.
    let missing_tracked: Vec<(RelPath, FileId)> = tracked_now
        .iter()
        .filter(|(rel, (_, kind))| *kind == EntryKind::File && !disk_files.contains_key(*rel))
        .map(|(rel, &(fid, _))| (rel.clone(), fid))
        .collect();
    let created_disk: Vec<RelPath> = disk_files
        .keys()
        .filter(|rel| !tracked_now.contains_key(*rel))
        .cloned()
        .collect();
    if !missing_tracked.is_empty() && !created_disk.is_empty() {
        let mut old_resolved: BTreeMap<RelPath, Resolved> = BTreeMap::new();
        {
            let tl = store.timeline();
            for (old_rel, fid) in &missing_tracked {
                let mask = tl.mask(meta.id, *fid).unwrap_or_default();
                if let Ok(r) = tl.resolve_mask(*fid, &mask, store.blobs()) {
                    old_resolved.insert(old_rel.clone(), r);
                }
            }
        }
        let mut matched_old = BTreeSet::new();
        let mut matched_new = BTreeSet::new();
        let mut rename_pairs: Vec<(RelPath, RelPath)> = Vec::new();

        // Pass 1: exact content + symlink kind match.
        for (old_rel, _) in &missing_tracked {
            let Some(old_r) = old_resolved.get(old_rel) else {
                continue;
            };
            let old_is_sym = old_r.kind == ContentKind::Symlink;
            for new_rel in &created_disk {
                if matched_new.contains(new_rel) {
                    continue;
                }
                let (new_bytes, new_is_sym, _) = &disk_files[new_rel];
                if old_is_sym == *new_is_sym && old_r.bytes == *new_bytes {
                    matched_old.insert(old_rel.clone());
                    matched_new.insert(new_rel.clone());
                    rename_pairs.push((old_rel.clone(), new_rel.clone()));
                    break;
                }
            }
        }
        // Pass 2: >=60% line similarity for modified renames of text files.
        for (old_rel, _) in &missing_tracked {
            if matched_old.contains(old_rel) {
                continue;
            }
            let Some(old_r) = old_resolved.get(old_rel) else {
                continue;
            };
            if old_r.kind != ContentKind::Text {
                continue;
            }
            let Ok(old_text) = std::str::from_utf8(&old_r.bytes) else {
                continue;
            };
            let old_lines: Vec<&str> = old_text.lines().collect();
            if old_lines.is_empty() {
                continue;
            }
            let mut best: Option<(usize, RelPath)> = None;
            for new_rel in &created_disk {
                if matched_new.contains(new_rel) {
                    continue;
                }
                let (new_bytes, new_is_sym, _) = &disk_files[new_rel];
                if *new_is_sym {
                    continue;
                }
                let Ok(new_text) = std::str::from_utf8(new_bytes) else {
                    continue;
                };
                let new_lines: Vec<&str> = new_text.lines().collect();
                let pct = line_similarity_pct(&old_lines, &new_lines);
                if pct >= 60 {
                    if best.as_ref().is_none_or(|(b_pct, _)| pct > *b_pct) {
                        best = Some((pct, new_rel.clone()));
                    }
                }
            }
            if let Some((_, new_rel)) = best {
                matched_old.insert(old_rel.clone());
                matched_new.insert(new_rel.clone());
                rename_pairs.push((old_rel.clone(), new_rel));
            }
        }

        for (from, to) in rename_pairs {
            let ctx = store.plan_ctx().with_timestamp(now_ns());
            let planned = store
                .timeline()
                .plan_move(meta.id, &from, &to, &ctx)
                .map_err(|err| format!("plan view move {} -> {}: {err}", from.as_str(), to.as_str()))?;
            if !planned.is_empty() {
                store
                    .commit(planned)
                    .map_err(|err| format!("commit view move {} -> {}: {err}", from.as_str(), to.as_str()))?;
                commits += 1;
            }
        }
        tracked_now = store
            .timeline()
            .path_state(meta.id)
            .map_err(|err| format!("view path state unavailable: {err}"))?
            .iter()
            .map(|(fid, e)| (e.path.clone(), (fid, e.entry)))
            .collect();
    }

    let mut batch_sheets: Vec<SheetId> = Vec::new();
    let mut batch_files: BTreeSet<FileId> = BTreeSet::new();

    // 1. Captures for created or modified files.
    for (rel, (bytes, is_symlink, mode)) in &disk_files {
        let unchanged = if let Some(&(fid, EntryKind::File)) = tracked_now.get(rel) {
            let tl = store.timeline();
            let mask = tl.mask(meta.id, fid).unwrap_or_default();
            if let Ok(resolved) = tl.resolve_mask(fid, &mask, store.blobs()) {
                resolved.bytes == *bytes
                    && (resolved.kind == ContentKind::Symlink) == *is_symlink
                    && (resolved.mode.unwrap_or(0o644) & 0o111) == (*mode & 0o111)
            } else {
                false
            }
        } else {
            false
        };
        if unchanged {
            continue;
        }
        let ctx = store.plan_ctx().with_timestamp(now_ns());
        let planned = store
            .timeline()
            .plan_capture(meta.id, rel, bytes, *is_symlink, *mode, actor, None, None, &ctx)
            .map_err(|err| format!("plan view capture {}: {err}", rel.as_str()))?;
        if !planned.is_empty() {
            let new_ids: Vec<(SheetId, FileId)> = planned
                .sheets
                .iter()
                .map(|s| (s.id, s.file_id))
                .collect();
            store
                .commit(planned)
                .map_err(|err| format!("commit view capture {}: {err}", rel.as_str()))?;
            for (sid, fid) in new_ids {
                batch_sheets.push(sid);
                batch_files.insert(fid);
            }
            commits += 1;
        }
    }

    // 2. Unlinks for files that disappeared from the view root.
    let disk_keys: BTreeSet<RelPath> = disk_files.keys().cloned().collect();
    for (rel, (_, kind)) in tracked_now {
        if kind != EntryKind::File {
            continue;
        }
        if !disk_keys.contains(&rel) {
            let ctx = store.plan_ctx().with_timestamp(now_ns());
            let planned = store
                .timeline()
                .plan_unlink(meta.id, &rel, &ctx)
                .map_err(|err| format!("plan view unlink {}: {err}", rel.as_str()))?;
            if !planned.is_empty() {
                store
                    .commit(planned)
                    .map_err(|err| format!("commit view unlink {}: {err}", rel.as_str()))?;
                commits += 1;
            }
        }
    }

    // Confirm an OpGroup when one sync batch commits Sheets touching >= 2 distinct files.
    if batch_sheets.len() >= 2 && batch_files.len() >= 2 {
        let _ = store.confirm_op_group(batch_sheets);
    }

    if commits > 0 && !meta.is_legacy_unowned {
        let mut updated = meta.clone();
        updated.last_activity_ns = now_ns();
        let _ = store.publish_metadata(Record::ViewMeta(updated.to_record()));
    }

    Ok(commits)
}

fn line_similarity_pct(a: &[&str], b: &[&str]) -> usize {
    let denom = a.len().max(b.len());
    if denom == 0 {
        return 0;
    }
    let a_set: BTreeSet<&str> = a.iter().copied().collect();
    let b_set: BTreeSet<&str> = b.iter().copied().collect();
    let shared_unique = a_set.intersection(&b_set).count();
    let shared_multiset = a
        .iter()
        .filter(|line| b_set.contains(*line))
        .count()
        .max(shared_unique);
    (shared_multiset * 100) / denom
}

fn walk_view_dir(
    root: &Path,
    rel: &Path,
    out: &mut BTreeMap<RelPath, (Vec<u8>, bool, u32)>,
) -> io::Result<()> {
    let dir = if rel.as_os_str().is_empty() {
        root.to_path_buf()
    } else {
        root.join(rel)
    };
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if rel.as_os_str().is_empty() && (name_str == ".git" || name_str == ".sheaf") {
            continue;
        }
        if name_str.starts_with(".sheaf-txn-") {
            continue;
        }
        let child_rel = if rel.as_os_str().is_empty() {
            PathBuf::from(&name)
        } else {
            rel.join(&name)
        };
        let full = root.join(&child_rel);
        let meta = fs::symlink_metadata(&full)?;
        #[cfg(unix)]
        let is_reparse = meta.file_type().is_symlink();
        #[cfg(windows)]
        let is_reparse = {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
            meta.file_type().is_symlink()
                || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
        };
        if is_reparse {
            let target = fs::read_link(&full)?;
            #[cfg(unix)]
            let target_bytes = {
                use std::os::unix::ffi::OsStrExt;
                target.as_os_str().as_bytes().to_vec()
            };
            #[cfg(windows)]
            let target_bytes = target
                .to_str()
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "non-UTF-8 symlink target in view",
                    )
                })?
                .as_bytes()
                .to_vec();
            let rp = sheaf_core::path_policy::normalize_native_rel_path(&child_rel).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported view path {}: {err}", child_rel.display()),
                )
            })?;
            out.insert(rp, (target_bytes, true, 0o777));
        } else if meta.is_dir() {
            sheaf_core::path_policy::normalize_native_rel_path(&child_rel).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported view directory {}: {err}", child_rel.display()),
                )
            })?;
            walk_view_dir(root, &child_rel, out)?;
        } else if meta.is_file() {
            let bytes = fs::read(&full)?;
            #[cfg(unix)]
            let mode = meta.permissions().mode() & 0o7777;
            #[cfg(windows)]
            let mode = 0o644;
            let rp = sheaf_core::path_policy::normalize_native_rel_path(&child_rel).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported view path {}: {err}", child_rel.display()),
                )
            })?;
            out.insert(rp, (bytes, false, mode));
        }
    }
    Ok(())
}

struct ViewDiffFileEntry {
    file_id: FileId,
    display_path: Option<RelPath>,
    main_path: Option<RelPath>,
    view_path: Option<RelPath>,
    change_kind: &'static str,
    base_mask: Mask,
    before: Option<Resolved>,
    after: Option<Resolved>,
    view_only_sheets: Vec<SheetId>,
    view_only_dirops: Vec<u64>,
    base_text: Option<String>,
    all_hunks: Vec<DiffHunk>,
    unapplied_hunks: Vec<DiffHunk>,
    hunk_splittable: bool,
    hunk_unsplittable_reason: Option<String>,
    requires_rename: bool,
}

fn collect_view_diff_entries(store: &Store, meta: &ViewMeta) -> Result<Vec<ViewDiffFileEntry>, String> {
    let timeline = store.timeline();
    let main_paths = timeline
        .path_state(0)
        .map_err(|err| format!("main path state: {err}"))?;
    let view_paths = timeline
        .path_state(meta.id)
        .map_err(|err| format!("view path state: {err}"))?;
    let m_dir = timeline
        .dir_mask(0)
        .map_err(|err| format!("main dir mask: {err}"))?;
    let v_dir = timeline
        .dir_mask(meta.id)
        .map_err(|err| format!("view dir mask: {err}"))?;

    let mut entries = Vec::new();
    for file in timeline.file_ids() {
        let m_path = main_paths.path_of(file).cloned();
        let v_path = view_paths.path_of(file).cloned();
        let display_path = v_path.clone().or_else(|| m_path.clone());
        let m_mask = timeline.mask(0, file).unwrap_or_default();
        let v_mask = timeline.mask(meta.id, file).unwrap_or_default();
        if m_mask == v_mask && m_path == v_path {
            continue;
        }
        if timeline.file_dag(file).is_none() {
            continue;
        }
        let view_only_sheets: Vec<SheetId> = v_mask.difference(&m_mask).iter().collect();
        let view_only_dirops: Vec<u64> = timeline
            .dir_log()
            .ops_for(file)
            .iter()
            .filter(|op| v_dir.contains(op.id) && !m_dir.contains(op.id))
            .map(|op| op.id)
            .collect();
        if view_only_sheets.is_empty() && view_only_dirops.is_empty() {
            continue;
        }
        let before = if m_path.is_none() || m_mask.is_empty() {
            None
        } else {
            timeline.resolve_mask(file, &m_mask, store.blobs()).ok()
        };
        let after = if v_path.is_none() || v_mask.is_empty() {
            None
        } else {
            timeline.resolve_mask(file, &v_mask, store.blobs()).ok()
        };
        if before == after && m_path == v_path {
            continue;
        }

        let renamed = m_path.is_some() && v_path.is_some() && m_path != v_path;
        let change_kind = if m_path.is_none() && v_path.is_some() {
            "created"
        } else if m_path.is_some() && v_path.is_none() {
            "deleted"
        } else {
            let content_same = before.as_ref().map(|r| (r.kind, &r.bytes))
                == after.as_ref().map(|r| (r.kind, &r.bytes));
            if !renamed && content_same {
                "mode_only"
            } else if renamed && !content_same {
                "renamed_and_modified"
            } else if renamed {
                "renamed"
            } else {
                "modified"
            }
        };

        let base_mask = v_mask.intersection(&m_mask);
        let p_str = display_path
            .as_ref()
            .map(|p| p.as_str())
            .unwrap_or("<unlinked>");

        let mut base_text_opt: Option<String> = None;
        let mut all_hunks = Vec::new();
        let mut unapplied_hunks = Vec::new();
        let mut hunk_splittable = false;
        let mut hunk_unsplittable_reason: Option<String> = None;

        match change_kind {
            "deleted" => {
                hunk_unsplittable_reason =
                    Some("deleted file cannot be split into hunks".to_owned());
            }
            "mode_only" | "renamed" => {
                hunk_unsplittable_reason = Some("no text diff hunks to split".to_owned());
            }
            _ => match after.as_ref() {
                None => {
                    hunk_unsplittable_reason = Some("missing view file projection".to_owned());
                }
                Some(img) if img.kind == ContentKind::Binary => {
                    hunk_unsplittable_reason =
                        Some("binary file cannot be split into hunks".to_owned());
                }
                Some(img) if img.kind == ContentKind::Symlink => {
                    hunk_unsplittable_reason =
                        Some("symlink cannot be split into hunks".to_owned());
                }
                Some(img) if img.kind == ContentKind::TextLww => {
                    hunk_unsplittable_reason =
                        Some("large LWW text file cannot be split into hunks".to_owned());
                }
                Some(img) => {
                    if let Ok(view_str) = std::str::from_utf8(&img.bytes) {
                        let base_resolved = if base_mask.is_empty() {
                            None
                        } else {
                            timeline.resolve_mask(file, &base_mask, store.blobs()).ok()
                        };
                        let base_str_res = match base_resolved.as_ref() {
                            None => Ok(String::new()),
                            Some(b) if b.kind != ContentKind::Text => {
                                Err("base revision is not UTF-8 text".to_owned())
                            }
                            Some(b) => std::str::from_utf8(&b.bytes)
                                .map(|s| s.to_owned())
                                .map_err(|_| "base revision is not valid UTF-8".to_owned()),
                        };
                        let main_str_res = match before.as_ref() {
                            None => Ok(String::new()),
                            Some(m) if m.kind != ContentKind::Text => {
                                Err("destination revision is not UTF-8 text".to_owned())
                            }
                            Some(m) => std::str::from_utf8(&m.bytes)
                                .map(|s| s.to_owned())
                                .map_err(|_| "destination revision is not valid UTF-8".to_owned()),
                        };
                        match (base_str_res, main_str_res) {
                            (Ok(base_s), Ok(main_s)) => {
                                all_hunks = views::extract_text_hunks(p_str, &base_s, view_str);
                                unapplied_hunks = views::filter_unapplied_hunks(
                                    all_hunks.clone(),
                                    &base_s,
                                    &main_s,
                                );
                                base_text_opt = Some(base_s);
                                hunk_splittable = true;
                            }
                            (Err(reason), _) | (_, Err(reason)) => {
                                hunk_unsplittable_reason = Some(reason);
                            }
                        }
                    } else {
                        hunk_unsplittable_reason = Some("non-UTF-8 file cannot be split".to_owned());
                    }
                }
            },
        }

        entries.push(ViewDiffFileEntry {
            file_id: file,
            display_path,
            main_path: m_path,
            view_path: v_path,
            change_kind,
            base_mask,
            before,
            after,
            view_only_sheets,
            view_only_dirops,
            base_text: base_text_opt,
            all_hunks,
            unapplied_hunks,
            hunk_splittable,
            hunk_unsplittable_reason,
            requires_rename: renamed,
        });
    }
    Ok(entries)
}

/// Diffs View 0 (main) against View `meta.id` with unified diffs, Sheets, DirOps, OpGroups, and hunks.
pub fn diff_view(
    store: &mut Store,
    meta: &ViewMeta,
    path_filter: Option<&RelPath>,
    actor_name: &str,
) -> Result<Value, String> {
    let synced = sync_view(store, meta, actor_name)?;
    let entries = collect_view_diff_entries(store, meta)?;
    let timeline = store.timeline();

    let mut files = Vec::new();
    let mut text_budget: i64 = 4 * 1024 * 1024;
    let mut diff_budget: i64 = 4 * 1024 * 1024;
    let mut groups_map: BTreeMap<OpGroupId, (Vec<SheetId>, BTreeSet<String>)> = BTreeMap::new();

    for entry in entries {
        if let Some(filter) = path_filter {
            if !entry
                .display_path
                .as_ref()
                .is_some_and(|p| p.starts_with(filter))
            {
                continue;
            }
        }
        let p_str = entry
            .display_path
            .as_ref()
            .map(|p| p.as_str())
            .unwrap_or("<unlinked>");
        for &sid in &entry.view_only_sheets {
            if let Some(gid) = timeline.op_group_of(sid) {
                let g = groups_map
                    .entry(gid)
                    .or_insert_with(|| (Vec::new(), BTreeSet::new()));
                if !g.0.contains(&sid) {
                    g.0.push(sid);
                }
                g.1.insert(p_str.to_owned());
            }
        }

        let unified = views::unified_diff(
            p_str,
            entry.before.as_ref(),
            entry.after.as_ref(),
            &mut diff_budget,
        );
        let hunks_json: Vec<Value> = entry
            .unapplied_hunks
            .iter()
            .map(|h| {
                json!({
                    "id": h.id,
                    "index": h.index,
                    "header": h.header,
                    "before_start_line": h.before_start_line,
                    "before_line_count": h.before_line_count,
                    "after_start_line": h.after_start_line,
                    "after_line_count": h.after_line_count,
                    "diff": h.diff,
                    "requires_rename": entry.requires_rename,
                })
            })
            .collect();

        files.push(json!({
            "file_id": entry.file_id,
            "path": entry.display_path.as_ref().map(|p| p.as_str()),
            "change_kind": entry.change_kind,
            "main_path": entry.main_path.as_ref().map(|p| p.as_str()),
            "view_path": entry.view_path.as_ref().map(|p| p.as_str()),
            "changed": true,
            "before": views::image_json(entry.before.as_ref(), &mut text_budget),
            "after": views::image_json(entry.after.as_ref(), &mut text_budget),
            "unified_diff": unified,
            "view_only_sheets": entry.view_only_sheets,
            "view_only_dirops": entry.view_only_dirops,
            "hunk_splittable": entry.hunk_splittable,
            "hunk_unsplittable_reason": entry.hunk_unsplittable_reason,
            "hunks": hunks_json,
        }));
    }

    let op_groups: Vec<Value> = groups_map
        .into_iter()
        .map(|(gid, (mut sheets, paths))| {
            sheets.sort_unstable();
            let all_members = timeline.op_group_members(gid);
            json!({
                "group": gid,
                "sheets": sheets,
                "all_group_sheets": all_members,
                "paths": paths.into_iter().collect::<Vec<_>>(),
            })
        })
        .collect();

    Ok(json!({
        "root": root_json(store.root()),
        "view": meta.name,
        "view_id": meta.id,
        "synced_commits": synced,
        "op_groups": op_groups,
        "files": files,
    }))
}

/// Runs a command inside `meta.root` with `GIT_CEILING_DIRECTORIES` and
/// `SHEAF_VIEW` set, then syncs any resulting edits into the View timeline.
pub fn exec_in_view(
    store: &mut Store,
    meta: &ViewMeta,
    command: &[String],
    timeout_s: u64,
    actor_name: &str,
) -> Result<Value, String> {
    if command.is_empty() {
        return Err("view exec requires a non-empty command".to_owned());
    }
    let ceiling = store.root().display().to_string();
    let started = Instant::now();
    let mut child = Command::new(&command[0])
        .args(&command[1..])
        .current_dir(&meta.root)
        .env("GIT_CEILING_DIRECTORIES", &ceiling)
        .env("SHEAF_VIEW", &meta.name)
        .env("SHEAF_VIEW_ROOT", &meta.root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("failed to spawn {:?}: {err}", command[0]))?;

    let (exit_code, timed_out, stdout, stderr) =
        wait_child_with_timeout(&mut child, Duration::from_secs(timeout_s))?;
    let duration_ms = started.elapsed().as_millis() as u64;
    let synced = sync_view(store, meta, actor_name)?;
    if synced == 0 && !meta.is_legacy_unowned {
        let mut updated = meta.clone();
        updated.last_activity_ns = now_ns();
        let _ = store.publish_metadata(Record::ViewMeta(updated.to_record()));
    }

    Ok(json!({
        "root": root_json(store.root()),
        "view": meta.name,
        "view_id": meta.id,
        "command": command,
        "exit_code": exit_code,
        "timed_out": timed_out,
        "duration_ms": duration_ms,
        "stdout": stdout,
        "stderr": stderr,
        "synced_commits": synced,
    }))
}

/// Executes a shell verify command (`/bin/sh -c <cmd>`) in `cwd` with timeout.
pub fn run_verify_hook(
    cwd: &Path,
    repo_root: &Path,
    command: &str,
    timeout_s: u64,
) -> Result<VerifyHookResult, String> {
    if command.trim().is_empty() {
        return Err("no [verify].command configured".to_owned());
    }
    let started = Instant::now();
    #[cfg(unix)]
    let mut cmd = {
        let mut c = Command::new("/bin/sh");
        c.args(["-c", command]);
        c
    };
    #[cfg(windows)]
    let mut cmd = {
        let mut c = Command::new("cmd.exe");
        c.args(["/C", command]);
        c
    };
    let mut child = cmd
        .current_dir(cwd)
        .env("GIT_CEILING_DIRECTORIES", repo_root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("failed to spawn verify command: {err}"))?;

    let (exit_code, timed_out, stdout, stderr) =
        wait_child_with_timeout(&mut child, Duration::from_secs(timeout_s))?;
    let duration_ms = started.elapsed().as_millis() as u64;
    let passed = !timed_out && exit_code == Some(0);
    Ok(VerifyHookResult {
        command: command.to_owned(),
        passed,
        exit_code,
        timed_out,
        duration_ms,
        stdout,
        stderr,
    })
}

fn wait_child_with_timeout(
    child: &mut std::process::Child,
    timeout: Duration,
) -> Result<(Option<i32>, bool, String, String), String> {
    use std::io::Read;
    let mut out_pipe = child.stdout.take();
    let mut err_pipe = child.stderr.take();
    let out_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut p) = out_pipe {
            let _ = p.read_to_end(&mut buf);
        }
        String::from_utf8_lossy(&buf).into_owned()
    });
    let err_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut p) = err_pipe {
            let _ = p.read_to_end(&mut buf);
        }
        String::from_utf8_lossy(&buf).into_owned()
    });

    let deadline = Instant::now() + timeout;
    let mut timed_out = false;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break Some(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    timed_out = true;
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(Duration::from_millis(15));
            }
            Err(err) => return Err(format!("wait failed: {err}")),
        }
    };
    let stdout = out_handle.join().unwrap_or_default();
    let stderr = err_handle.join().unwrap_or_default();
    Ok((status.and_then(|s| s.code()), timed_out, stdout, stderr))
}

/// Drops a View directory/worktree first and then durably publishes `ViewDrop`.
///
/// Removing files before publishing `ViewDrop` guarantees a failed filesystem
/// removal never leaves WAL claiming the View is already dropped.
pub fn drop_view(store: &mut Store, meta: &ViewMeta) -> Result<(), String> {
    let repo_root = store.root().to_path_buf();
    drop_view_files(&repo_root, &meta.root, meta.git_mode)?;
    store
        .publish_metadata(Record::ViewDrop {
            view: meta.id,
            name: meta.name.clone(),
        })
        .map_err(|err| format!("failed to publish ViewDrop: {err}"))?;
    Ok(())
}

fn drop_view_files(repo_root: &Path, view_root: &Path, git_mode: ViewGitMode) -> Result<(), String> {
    if git_mode == ViewGitMode::LinkedWorktree
        && repo_root.join(".git").exists()
        && fs::symlink_metadata(view_root).is_ok()
    {
        let _ = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["worktree", "remove", "--force"])
            .arg(view_root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output();
    }
    if let Ok(meta) = fs::symlink_metadata(view_root) {
        if meta.file_type().is_symlink() {
            fs::remove_file(view_root).map_err(|err| {
                format!(
                    "failed to remove view symlink {}: {err}",
                    view_root.display()
                )
            })?;
        } else if meta.is_dir() {
            fs::remove_dir_all(view_root).map_err(|err| {
                format!(
                    "failed to remove view directory {}: {err}",
                    view_root.display()
                )
            })?;
        } else {
            fs::remove_file(view_root).map_err(|err| {
                format!("failed to remove view entry {}: {err}", view_root.display())
            })?;
        }
    }
    if git_mode == ViewGitMode::LinkedWorktree && repo_root.join(".git").exists() {
        let _ = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["worktree", "prune"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    match fs::symlink_metadata(view_root) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(format!(
            "view path {} still present on disk after removal",
            view_root.display()
        )),
        Err(err) => Err(format!(
            "cannot confirm removal of {}: {err}",
            view_root.display()
        )),
    }
}

// ---------------------------------------------------------------------------
// Issue #24: View Ownership, Read-Only Inspection, Finish/Abandon, Orphans
// ---------------------------------------------------------------------------

/// Checks OS liveness of a PID without racing or trusting dead/zombie PIDs.
pub fn check_pid_liveness(pid: Option<u32>) -> ProcessLiveness {
    let Some(pid) = pid.filter(|&p| p > 0) else {
        return ProcessLiveness::Unknown;
    };
    #[cfg(unix)]
    {
        let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
        let alive_or_perm = if rc == 0 {
            true
        } else {
            let err = io::Error::last_os_error().raw_os_error();
            if err == Some(libc::ESRCH) {
                return ProcessLiveness::Exited;
            }
            err == Some(libc::EPERM)
        };
        if alive_or_perm {
            #[cfg(target_os = "linux")]
            if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
                if let Some(rparen) = stat.rfind(')') {
                    let state = stat[rparen + 1..].trim_start().chars().next();
                    if matches!(state, Some('Z' | 'X')) {
                        return ProcessLiveness::Exited;
                    }
                }
            }
            return ProcessLiveness::Alive;
        }
        ProcessLiveness::Unknown
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        ProcessLiveness::Unknown
    }
}

/// Strictly read-only snapshot of a View's disk vs timeline state (never mutates WAL).
#[derive(Clone, Debug)]
pub struct ViewDiskInspection {
    pub root_exists: bool,
    pub disk_scan_error: Option<String>,
    pub pending_capture_paths: Vec<String>,
    pub main_diverged_paths: Vec<String>,
    pub unintegrated_paths: Vec<String>,
    pub timeline_digest: String,
    pub effective_digest: String,
    pub view_only_sheets: Vec<u64>,
}

/// Computes a deterministic digest over the View's timeline projections (`view_id`).
pub fn current_view_timeline_digest(store: &Store, view_id: ViewId) -> Result<String, String> {
    let tl = store.timeline();
    let paths = tl
        .path_state(view_id)
        .map_err(|err| format!("view path state unavailable: {err}"))?;
    let mut items: Vec<(String, String, u32)> = Vec::new();
    for (fid, entry) in paths.iter() {
        if entry.entry != EntryKind::File {
            items.push((entry.path.as_str().to_owned(), "dir".to_owned(), 0));
            continue;
        }
        let mask = tl.mask(view_id, fid).unwrap_or_default();
        if mask.is_empty() || tl.file_dag(fid).is_none() {
            continue;
        }
        let resolved = tl
            .resolve_mask(fid, &mask, store.blobs())
            .map_err(|err| format!("project {}: {err}", entry.path.as_str()))?;
        let digest = hash_hex(&hash_bytes(&resolved.bytes));
        items.push((
            entry.path.as_str().to_owned(),
            format!("{:?}:{}", resolved.kind, digest),
            resolved.mode.unwrap_or(0o644) & 0o7777,
        ));
    }
    items.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = blake3::Hasher::new();
    hasher.update(&view_id.to_le_bytes());
    for (p, content, mode) in items {
        hasher.update(p.as_bytes());
        hasher.update(&[0]);
        hasher.update(content.as_bytes());
        hasher.update(&mode.to_le_bytes());
    }
    Ok(hash_hex(hasher.finalize().as_bytes()))
}

/// Inspects on-disk files vs View timeline and main timeline without mutating state.
pub fn inspect_view_disk_state(store: &Store, meta: &ViewMeta) -> ViewDiskInspection {
    let tl = store.timeline();
    let timeline_digest = current_view_timeline_digest(store, meta.id).unwrap_or_default();
    let mut main_diverged_set: BTreeSet<String> = BTreeSet::new();
    let mut view_only_sheets_set: BTreeSet<u64> = BTreeSet::new();

    if let (Ok(m_paths), Ok(v_paths), Ok(m_dir), Ok(v_dir)) = (
        tl.path_state(0),
        tl.path_state(meta.id),
        tl.dir_mask(0),
        tl.dir_mask(meta.id),
    ) {
        for fid in tl.file_ids() {
            let mm = tl.mask(0, fid).unwrap_or_default();
            let vm = tl.mask(meta.id, fid).unwrap_or_default();
            let mp = m_paths.path_of(fid);
            let vp = v_paths.path_of(fid);
            if mm == vm && mp == vp {
                continue;
            }
            let view_only_sheets: Vec<SheetId> = vm.difference(&mm).iter().collect();
            let view_only_dirops_empty = !tl
                .dir_log()
                .ops_for(fid)
                .iter()
                .any(|op| v_dir.contains(op.id) && !m_dir.contains(op.id));
            if view_only_sheets.is_empty() && view_only_dirops_empty {
                continue;
            }
            let before = if mp.is_none() || mm.is_empty() {
                None
            } else {
                tl.resolve_mask(fid, &mm, store.blobs()).ok()
            };
            let after = if vp.is_none() || vm.is_empty() {
                None
            } else {
                tl.resolve_mask(fid, &vm, store.blobs()).ok()
            };
            if mp == vp && before == after {
                continue;
            }
            let all_hunks_integrated = if mp == vp && view_only_dirops_empty {
                if let (Some(b), Some(a), Some(p)) = (before.as_ref(), after.as_ref(), vp.or(mp)) {
                    if b.kind == ContentKind::Text
                        && a.kind == ContentKind::Text
                        && b.mode.unwrap_or(0o644) == a.mode.unwrap_or(0o644)
                    {
                        if let (Ok(main_s), Ok(view_s)) =
                            (std::str::from_utf8(&b.bytes), std::str::from_utf8(&a.bytes))
                        {
                            let base_mask = vm.intersection(&mm);
                            let base_res = if base_mask.is_empty() {
                                None
                            } else {
                                tl.resolve_mask(fid, &base_mask, store.blobs()).ok()
                            };
                            let base_s = base_res
                                .as_ref()
                                .and_then(|r| std::str::from_utf8(&r.bytes).ok())
                                .unwrap_or("");
                            let all_h = views::extract_text_hunks(p.as_str(), base_s, view_s);
                            views::filter_unapplied_hunks(all_h, base_s, main_s).is_empty()
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            };
            if all_hunks_integrated {
                continue;
            }
            if let Some(p) = vp.or(mp) {
                main_diverged_set.insert(p.as_str().to_owned());
            }
            for sid in view_only_sheets {
                view_only_sheets_set.insert(sid);
            }
        }
    }

    let mut pending_set: BTreeSet<String> = BTreeSet::new();
    let mut root_exists = true;
    let mut disk_scan_error: Option<String> = None;
    let mut effective_hasher = blake3::Hasher::new();
    effective_hasher.update(timeline_digest.as_bytes());

    match fs::symlink_metadata(&meta.root) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            root_exists = false;
        }
        Err(err) => {
            disk_scan_error = Some(format!("inspect view {}: {err}", meta.root.display()));
        }
        Ok(m) if !m.is_dir() => {
            disk_scan_error = Some(format!("view root {} is not a directory", meta.root.display()));
        }
        Ok(_) => {
            let mut disk_files: BTreeMap<RelPath, (Vec<u8>, bool, u32)> = BTreeMap::new();
            if let Err(err) = walk_view_dir(&meta.root, Path::new(""), &mut disk_files) {
                disk_scan_error = Some(format!("scan view {}: {err}", meta.name));
            } else {
                let tracked: BTreeMap<RelPath, (u64, EntryKind)> = tl
                    .path_state(meta.id)
                    .map(|ps| {
                        ps.iter()
                            .map(|(fid, e)| (e.path.clone(), (fid, e.entry)))
                            .collect()
                    })
                    .unwrap_or_default();
                for (rel, (bytes, is_symlink, mode)) in &disk_files {
                    let changed = if let Some(&(fid, EntryKind::File)) = tracked.get(rel) {
                        let mask = tl.mask(meta.id, fid).unwrap_or_default();
                        if let Ok(resolved) = tl.resolve_mask(fid, &mask, store.blobs()) {
                            resolved.bytes != *bytes
                                || (resolved.kind == ContentKind::Symlink) != *is_symlink
                                || (resolved.mode.unwrap_or(0o644) & 0o111) != (*mode & 0o111)
                        } else {
                            true
                        }
                    } else {
                        true
                    };
                    if changed {
                        pending_set.insert(rel.as_str().to_owned());
                        effective_hasher.update(rel.as_str().as_bytes());
                        effective_hasher.update(bytes);
                    }
                }
                for (rel, (_, kind)) in tracked {
                    if kind == EntryKind::File && !disk_files.contains_key(&rel) {
                        pending_set.insert(rel.as_str().to_owned());
                        effective_hasher.update(rel.as_str().as_bytes());
                        effective_hasher.update(b"<deleted>");
                    }
                }
            }
        }
    }

    let mut unintegrated: BTreeSet<String> = main_diverged_set.clone();
    unintegrated.extend(pending_set.iter().cloned());

    ViewDiskInspection {
        root_exists,
        disk_scan_error,
        pending_capture_paths: pending_set.into_iter().collect(),
        main_diverged_paths: main_diverged_set.into_iter().collect(),
        unintegrated_paths: unintegrated.into_iter().collect(),
        timeline_digest,
        effective_digest: hash_hex(effective_hasher.finalize().as_bytes()),
        view_only_sheets: view_only_sheets_set.into_iter().collect(),
    }
}

/// Returns the optional `external_ref` attached to `view_id` via `AnnotationTarget::View`.
pub fn view_external_ref(tl: &Timeline, view_id: ViewId) -> Option<&str> {
    tl.view_annotation(view_id)
        .and_then(|a| a.external_ref.as_deref())
}

/// Active lease state for one temporary/managed View.
#[derive(Clone, Debug)]
pub struct LeaseEntry {
    pub lease_id: String,
    pub view_name: String,
    pub worker_id: Option<String>,
    pub ttl: Duration,
    pub expires_at: Instant,
    pub conn_id: Option<u64>,
    pub disconnect_grace: Duration,
    pub disconnected_at: Option<Instant>,
}

/// Read-only snapshot of a View lease's status at a monotonic instant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseInspection {
    pub lease_id: String,
    pub worker_id: Option<String>,
    pub ttl_s: u64,
    pub expires_in_ms: u64,
    pub expired: bool,
    pub disconnected: bool,
    pub bound_connection: bool,
}

impl LeaseInspection {
    pub fn to_json(&self) -> Value {
        json!({
            "lease_id": self.lease_id,
            "worker_id": self.worker_id,
            "ttl_s": self.ttl_s,
            "expires_in_ms": self.expires_in_ms,
            "expired": self.expired,
            "disconnected": self.disconnected,
            "bound_connection": self.bound_connection,
        })
    }
}

/// In-memory hybrid lease registry for View TTLs and connection-bound disconnects.
#[derive(Clone, Debug, Default)]
pub struct ViewLeaseRegistry {
    entries: BTreeMap<String, LeaseEntry>,
}

impl ViewLeaseRegistry {
    /// Registers or replaces the active lease entry for `entry.view_name`.
    pub fn register(&mut self, entry: LeaseEntry) {
        self.entries.insert(entry.view_name.clone(), entry);
    }

    /// Renews an active lease (or attaches one if `ttl_override` is provided).
    /// Rejects mismatched `lease_id` with `INVALID_PARAMS`.
    #[allow(clippy::too_many_arguments)]
    pub fn renew(
        &mut self,
        view_name: &str,
        lease_id: Option<&str>,
        ttl_override: Option<Duration>,
        bind_connection: Option<bool>,
        conn_id: Option<u64>,
        disconnect_grace_override: Option<Duration>,
        now: Instant,
    ) -> Result<LeaseEntry, RpcError> {
        if let Some(lid) = lease_id {
            if lid.trim().is_empty() {
                return Err(rpc_invalid("`lease_id` must not be empty", None));
            }
        }
        if let Some(entry) = self.entries.get_mut(view_name) {
            if let Some(expected) = lease_id {
                if entry.lease_id != expected {
                    return Err(rpc_invalid(
                        format!(
                            "lease_id mismatch for view {view_name:?}: expected {:?}, got {expected:?}",
                            entry.lease_id
                        ),
                        Some(json!({
                            "view": view_name,
                            "expected_lease_id": entry.lease_id,
                            "provided_lease_id": expected,
                        })),
                    ));
                }
            }
            if let Some(ttl) = ttl_override {
                entry.ttl = ttl;
            }
            if let Some(grace) = disconnect_grace_override {
                entry.disconnect_grace = grace;
            }
            entry.expires_at = add_duration_clamped(now, entry.ttl);
            match bind_connection {
                Some(true) => entry.conn_id = conn_id,
                Some(false) => entry.conn_id = None,
                None => {
                    if entry.disconnected_at.is_some() && entry.conn_id.is_some() {
                        entry.conn_id = conn_id;
                    }
                }
            }
            entry.disconnected_at = None;
            return Ok(entry.clone());
        }

        let Some(ttl) = ttl_override else {
            return Err(rpc_invalid(
                format!("view {view_name:?} has no active lease (provide `lease_ttl_s` to attach one)"),
                None,
            ));
        };
        let entry = LeaseEntry {
            lease_id: lease_id
                .map(str::to_owned)
                .unwrap_or_else(|| format!("lease-{view_name}")),
            view_name: view_name.to_owned(),
            worker_id: None,
            ttl,
            expires_at: add_duration_clamped(now, ttl),
            conn_id: if bind_connection == Some(true) {
                conn_id
            } else {
                None
            },
            disconnect_grace: disconnect_grace_override.unwrap_or(Duration::ZERO),
            disconnected_at: None,
        };
        self.entries.insert(view_name.to_owned(), entry.clone());
        Ok(entry)
    }

    /// Removes the lease entry for `view_name`, if any.
    pub fn remove(&mut self, view_name: &str) -> Option<LeaseEntry> {
        self.entries.remove(view_name)
    }

    /// Marks every lease bound to `conn_id` as disconnected at `now` and caps
    /// its deadline to `now + disconnect_grace` (`0` expires immediately).
    pub fn on_connection_closed(&mut self, conn_id: u64, now: Instant) -> usize {
        let mut count = 0usize;
        for entry in self.entries.values_mut() {
            if entry.conn_id == Some(conn_id) {
                entry.disconnected_at = Some(now);
                let grace_deadline = add_duration_clamped(now, entry.disconnect_grace);
                entry.expires_at = entry.expires_at.min(grace_deadline);
                count += 1;
            }
        }
        count
    }

    /// Seeds restart grace leases from durable `AnnotationTarget::View` metadata
    /// for active Views carrying `"lease_ttl_s"`.
    pub fn seed_from_annotations(
        &mut self,
        tl: &Timeline,
        active: &BTreeMap<String, ViewMeta>,
        now: Instant,
    ) {
        for (view_name, meta) in active {
            if self.entries.contains_key(view_name) {
                continue;
            }
            let Some(ann) = tl.view_annotation(meta.id) else {
                continue;
            };
            let Some(ttl_s) = ann
                .metadata
                .get("lease_ttl_s")
                .and_then(|s| s.parse::<u64>().ok())
            else {
                continue;
            };
            let lease_id = ann
                .metadata
                .get("lease_id")
                .cloned()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("lease-{}", meta.view_uid));
            let grace_s = ann
                .metadata
                .get("disconnect_grace_s")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let ttl = Duration::from_secs(ttl_s);
            self.entries.insert(
                view_name.clone(),
                LeaseEntry {
                    lease_id,
                    view_name: view_name.clone(),
                    worker_id: None,
                    ttl,
                    expires_at: add_duration_clamped(now, ttl),
                    conn_id: None,
                    disconnect_grace: Duration::from_secs(grace_s),
                    disconnected_at: None,
                },
            );
        }
    }

    /// Inspects the lease for `view_name` against `now` (`expired` iff `now >= expires_at`).
    pub fn inspect(&self, view_name: &str, now: Instant) -> Option<LeaseInspection> {
        let entry = self.entries.get(view_name)?;
        let expired = now >= entry.expires_at;
        let expires_in_ms = if expired {
            0
        } else {
            u64::try_from(entry.expires_at.saturating_duration_since(now).as_millis())
                .unwrap_or(u64::MAX)
        };
        Some(LeaseInspection {
            lease_id: entry.lease_id.clone(),
            worker_id: entry.worker_id.clone(),
            ttl_s: entry.ttl.as_secs(),
            expires_in_ms,
            expired,
            disconnected: entry.disconnected_at.is_some(),
            bound_connection: entry.conn_id.is_some(),
        })
    }

    /// Returns the raw `LeaseEntry` for `view_name`, if registered.
    pub fn get(&self, view_name: &str) -> Option<&LeaseEntry> {
        self.entries.get(view_name)
    }
}

fn add_duration_clamped(base: Instant, dur: Duration) -> Instant {
    base.checked_add(dur)
        .unwrap_or_else(|| base + Duration::from_secs(10 * 365 * 86_400))
}

/// Complete read-only runtime inspection for one View (used by session_summary,
/// orphans, cleanup, finish, and abandon).
#[derive(Clone, Debug)]
pub struct ViewRuntimeInspection {
    pub meta: ViewMeta,
    pub disk: ViewDiskInspection,
    pub owner_liveness: ProcessLiveness,
    pub active_workers_count: usize,
    pub active_workers_known: bool,
    pub holders: Option<Vec<(u32, String)>>,
    pub holders_known: bool,
    pub dirty_buffer_hazards: Vec<DirtyHazard>,
    pub open_conflicts_count: usize,
    pub verification_status: &'static str,
    pub age_s: u64,
    pub expired: bool,
    pub external_ref: Option<String>,
    pub lease: Option<LeaseInspection>,
    pub orphan_block_reasons: Vec<String>,
}

impl ViewRuntimeInspection {
    pub fn safe_to_reap(&self) -> bool {
        self.orphan_block_reasons.is_empty()
    }

    pub fn to_json(&self) -> Value {
        let verification_obj = json!({
            "status": self.verification_status,
            "known": self.verification_status != "unknown",
            "last": self.meta.last_verification.as_ref().map(verification_to_json),
        });
        let has_pending_capture = if self.disk.disk_scan_error.is_some() {
            Value::Null
        } else {
            json!(!self.disk.pending_capture_paths.is_empty())
        };
        let has_unintegrated_work = if self.disk.disk_scan_error.is_some() {
            Value::Null
        } else {
            json!(!self.disk.unintegrated_paths.is_empty())
        };
        json!({
            "id": self.meta.id,
            "view_uid": self.meta.view_uid,
            "name": self.meta.name,
            "parent": self.meta.parent,
            "at_lsn": self.meta.at_lsn,
            "root": self.meta.root.display().to_string(),
            "root_exists": self.disk.root_exists,
            "disk_scan_error": self.disk.disk_scan_error,
            "owner_session": self.meta.owner_session,
            "owner_actor": self.meta.owner_actor,
            "owner_pid": self.meta.owner_pid,
            "owner_liveness": self.owner_liveness.as_str(),
            "policy": self.meta.policy.as_str(),
            "legacy_unowned": self.meta.is_legacy_unowned,
            "purpose": self.meta.purpose,
            "git_mode": self.meta.git_mode.as_str(),
            "git_worktree_requested": self.meta.git_worktree_requested,
            "git_fallback_reason": self.meta.git_fallback_reason,
            "lifecycle_state": self.meta.lifecycle_state.as_str(),
            "created_at_ns": self.meta.created_at_ns,
            "last_activity_ns": self.meta.last_activity_ns,
            "age_s": self.age_s,
            "expired": self.expired,
            "external_ref": self.external_ref,
            "lease": self.lease.as_ref().map(LeaseInspection::to_json),
            "has_pending_capture": has_pending_capture,
            "pending_capture_paths": self.disk.pending_capture_paths,
            "has_unintegrated_work": has_unintegrated_work,
            "main_diverged_paths": self.disk.main_diverged_paths,
            "unintegrated_paths": self.disk.unintegrated_paths,
            "view_only_sheets": self.disk.view_only_sheets,
            "delegated_workers": self.meta.delegated_workers.iter().map(worker_to_json).collect::<Vec<_>>(),
            "active_workers_count": self.active_workers_count,
            "active_workers_known": self.active_workers_known,
            "holders": self.holders,
            "holders_known": self.holders_known,
            "dirty_buffer_hazards": self.dirty_buffer_hazards,
            "open_conflicts": self.open_conflicts_count,
            "verification": verification_obj,
            "safe_to_reap": self.safe_to_reap(),
            "block_reasons": self.orphan_block_reasons,
        })
    }
}

/// Strictly read-only inspection of one View's runtime, ownership, worker,
/// holder, capture, and verification state.
pub fn inspect_view_runtime(
    store: &Store,
    meta: &ViewMeta,
    dirty: &DirtyBufferRegistry,
    leases: &ViewLeaseRegistry,
    now_mono: Instant,
    stale_after_s: Option<u64>,
    now: u64,
) -> ViewRuntimeInspection {
    let disk = inspect_view_disk_state(store, meta);
    let owner_liveness = check_pid_liveness(meta.owner_pid);
    let external_ref = view_external_ref(store.timeline(), meta.id).map(str::to_owned);
    let lease = leases.inspect(&meta.name, now_mono);

    let mut active_workers_count = 0usize;
    let mut active_workers_known = true;
    for w in &meta.delegated_workers {
        if !w.active {
            continue;
        }
        match check_pid_liveness(w.pid) {
            ProcessLiveness::Alive => active_workers_count += 1,
            ProcessLiveness::Exited => {}
            ProcessLiveness::Unknown => {
                active_workers_known = false;
            }
        }
    }

    let (holders, holders_known) = if !meta.root.exists() {
        (Some(Vec::new()), true)
    } else {
        #[cfg(target_os = "linux")]
        {
            match sheaf_capture::fuse::busy_holders_best_effort(&meta.root, Duration::from_millis(400)) {
                Ok(Some(list)) => (Some(list), true),
                Ok(None) | Err(_) => (None, false),
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            (None, false)
        }
    };

    let mut candidate_paths: BTreeSet<RelPath> = BTreeSet::new();
    for p in &disk.unintegrated_paths {
        if let Ok(rel) = RelPath::new(p) {
            candidate_paths.insert(rel);
        }
    }
    if let Ok(v_paths) = store.timeline().path_state(meta.id) {
        for (_, entry) in v_paths.iter() {
            candidate_paths.insert(entry.path.clone());
        }
    }
    let dirty_buffer_hazards = dirty.conflicts_for(candidate_paths.iter());

    let tl = store.timeline();
    let mut open_conflicts_count = tl
        .open_conflicts(meta.id)
        .map(|v| v.len())
        .unwrap_or(0);
    if let Ok(main_conflicts) = tl.open_conflicts(0) {
        if let Ok(main_paths) = tl.path_state(0) {
            for c in main_conflicts {
                if main_paths
                    .path_of(c.file)
                    .is_some_and(|p| disk.unintegrated_paths.iter().any(|u| u == p.as_str()))
                {
                    open_conflicts_count += 1;
                }
            }
        }
    }

    let verification_status = match &meta.last_verification {
        None => "unknown",
        Some(_) if disk.disk_scan_error.is_some() => "unknown",
        Some(v) => {
            if !disk.pending_capture_paths.is_empty() || v.view_digest != disk.timeline_digest {
                "stale"
            } else if v.passed {
                "passed"
            } else {
                "failed"
            }
        }
    };

    let ref_ns = if meta.last_activity_ns > 0 {
        meta.last_activity_ns
    } else {
        meta.created_at_ns
    };
    let age_s = if ref_ns == 0 {
        0
    } else {
        now.saturating_sub(ref_ns) / 1_000_000_000
    };
    let expired = stale_after_s.is_some_and(|threshold| age_s >= threshold);

    let mut block_reasons = Vec::new();
    if meta.is_legacy_unowned {
        block_reasons.push("legacy_unowned_protected".to_owned());
    } else if meta.policy == ViewPolicy::Persistent {
        block_reasons.push("persistent_policy_protected".to_owned());
    }
    if let Some(ref lease_insp) = lease {
        if !lease_insp.expired {
            block_reasons.push("owner_lease_active".to_owned());
        }
    } else {
        match owner_liveness {
            ProcessLiveness::Alive => block_reasons.push("owner_session_alive".to_owned()),
            ProcessLiveness::Unknown
                if !meta.is_legacy_unowned && meta.policy == ViewPolicy::Temporary =>
            {
                block_reasons.push("owner_liveness_unknown".to_owned());
            }
            ProcessLiveness::Exited | ProcessLiveness::Unknown => {}
        }
    }
    if active_workers_count > 0 {
        block_reasons.push("active_delegated_workers".to_owned());
    }
    if !active_workers_known {
        block_reasons.push("worker_liveness_unknown".to_owned());
    }
    if !holders_known {
        block_reasons.push("holder_check_uncertain".to_owned());
    } else if holders.as_ref().is_some_and(|h| !h.is_empty()) {
        block_reasons.push("active_os_holders".to_owned());
    }
    if !dirty_buffer_hazards.is_empty() {
        block_reasons.push("dirty_editor_buffers".to_owned());
    }
    if disk.disk_scan_error.is_some() {
        block_reasons.push("view_disk_scan_failed".to_owned());
    }
    if let Some(threshold) = stale_after_s {
        if age_s < threshold {
            block_reasons.push("not_expired".to_owned());
        }
    }

    ViewRuntimeInspection {
        meta: meta.clone(),
        disk,
        owner_liveness,
        active_workers_count,
        active_workers_known,
        holders,
        holders_known,
        dirty_buffer_hazards,
        open_conflicts_count,
        verification_status,
        age_s,
        expired,
        external_ref,
        lease,
        orphan_block_reasons: block_reasons,
    }
}

/// Persists an updated `ViewMeta` record durably in the WAL.
pub fn persist_view_meta(store: &mut Store, meta: &ViewMeta) -> Result<(), String> {
    store
        .publish_metadata(Record::ViewMeta(meta.to_record()))
        .map(|_| ())
        .map_err(|err| format!("failed to publish ViewMeta: {err}"))
}

/// Attaches or updates a delegated worker on a View without changing its owner.
pub fn attach_worker(
    store: &mut Store,
    meta: &ViewMeta,
    worker_id: &str,
    session: Option<String>,
    actor: Option<String>,
    pid: Option<u32>,
    role: Option<String>,
) -> Result<ViewMeta, String> {
    if worker_id.trim().is_empty() {
        return Err("worker_id must not be empty".to_owned());
    }
    let ts = now_ns();
    let mut updated = meta.clone();
    updated.is_legacy_unowned = false;
    updated.last_activity_ns = ts;
    if let Some(existing) = updated
        .delegated_workers
        .iter_mut()
        .find(|w| w.worker_id == worker_id)
    {
        if session.is_some() {
            existing.session = session;
        }
        if actor.is_some() {
            existing.actor = actor;
        }
        if pid.is_some() {
            existing.pid = pid;
        }
        if role.is_some() {
            existing.role = role;
        }
        existing.last_seen_ns = ts;
        existing.active = true;
    } else {
        updated.delegated_workers.push(ViewWorkerRecord {
            worker_id: worker_id.to_owned(),
            session,
            actor,
            pid,
            role,
            attached_at_ns: ts,
            last_seen_ns: ts,
            active: true,
        });
    }
    persist_view_meta(store, &updated)?;
    Ok(updated)
}

/// Marks a delegated worker detached on a View without altering owner identity.
pub fn detach_worker(
    store: &mut Store,
    meta: &ViewMeta,
    worker_id: &str,
) -> Result<ViewMeta, String> {
    let ts = now_ns();
    let mut updated = meta.clone();
    let Some(existing) = updated
        .delegated_workers
        .iter_mut()
        .find(|w| w.worker_id == worker_id)
    else {
        return Err(format!(
            "unknown worker {worker_id:?} on view {:?}",
            meta.name
        ));
    };
    existing.active = false;
    existing.last_seen_ns = ts;
    updated.last_activity_ns = ts;
    persist_view_meta(store, &updated)?;
    Ok(updated)
}

/// Records the outcome of running verification inside a View against its current digest.
pub fn record_view_verification(
    store: &mut Store,
    meta: &ViewMeta,
    res: &VerifyHookResult,
) -> Result<ViewMeta, String> {
    if meta.is_legacy_unowned {
        return Ok(meta.clone());
    }
    let digest = current_view_timeline_digest(store, meta.id)?;
    let ts = now_ns();
    let mut updated = meta.clone();
    updated.last_activity_ns = ts;
    updated.last_verification = Some(ViewVerificationRecord {
        passed: res.passed,
        at_lsn: store.timeline().last_lsn(),
        view_digest: digest,
        command: res.command.clone(),
        timestamp_ns: ts,
        exit_code: res.exit_code,
        timed_out: res.timed_out,
    });
    persist_view_meta(store, &updated)?;
    Ok(updated)
}

/// Updates View lifecycle state after an `apply` transaction without discarding remainder.
pub fn update_view_after_apply(store: &mut Store, meta: &ViewMeta) -> Result<ViewMeta, String> {
    let latest = active_views(store.records())
        .get(&meta.name)
        .cloned()
        .unwrap_or_else(|| meta.clone());
    if latest.is_legacy_unowned {
        return Ok(latest);
    }
    let disk = inspect_view_disk_state(store, &latest);
    let mut updated = latest;
    updated.last_activity_ns = now_ns();
    updated.lifecycle_state = if disk.unintegrated_paths.is_empty() {
        ViewLifecycleState::AppliedFull
    } else {
        ViewLifecycleState::AppliedPartial
    };
    persist_view_meta(store, &updated)?;
    Ok(updated)
}

pub fn check_ownership_for_finalize(
    meta: &ViewMeta,
    caller_session: Option<&str>,
    allow_foreign_owner: bool,
) -> Result<(), RpcError> {
    if allow_foreign_owner {
        return Ok(());
    }
    if let Some(ref owner) = meta.owner_session {
        match caller_session {
            Some(caller) if caller == owner => Ok(()),
            other => Err(RpcError {
                code: codes::FORBIDDEN.to_owned(),
                message: format!(
                    "view {:?} is owned by session {:?}, not {:?}",
                    meta.name,
                    owner,
                    other.unwrap_or("<anonymous>")
                ),
                data: Some(json!({
                    "view": meta.name,
                    "view_uid": meta.view_uid,
                    "owner_session": owner,
                    "caller_session": other,
                })),
            }),
        }
    } else {
        Ok(())
    }
}

fn check_active_writers_and_dirty(
    insp: &ViewRuntimeInspection,
    force: bool,
) -> Result<(), RpcError> {
    if insp.active_workers_count > 0 || !insp.active_workers_known {
        return Err(RpcError {
            code: codes::BUSY.to_owned(),
            message: format!(
                "view {:?} has {} active delegated worker(s) (known={}); detach or wait before finalizing",
                insp.meta.name, insp.active_workers_count, insp.active_workers_known
            ),
            data: Some(json!({
                "view": insp.meta.name,
                "active_workers_count": insp.active_workers_count,
                "active_workers_known": insp.active_workers_known,
            })),
        });
    }
    if !insp.holders_known {
        return Err(RpcError {
            code: codes::BUSY.to_owned(),
            message: format!(
                "cannot confirm whether external processes hold handles in view {:?}; refusing removal on uncertainty",
                insp.meta.name
            ),
            data: Some(json!({ "view": insp.meta.name, "holders_known": false })),
        });
    }
    if let Some(ref holders) = insp.holders {
        if !holders.is_empty() {
            return Err(RpcError {
                code: codes::BUSY.to_owned(),
                message: format!(
                    "{} process(es) hold view {:?} open; stop active writers first",
                    holders.len(),
                    insp.meta.name
                ),
                data: Some(json!({ "view": insp.meta.name, "holders": holders })),
            });
        }
    }
    if !force && !insp.dirty_buffer_hazards.is_empty() {
        let paths: Vec<&str> = insp
            .dirty_buffer_hazards
            .iter()
            .map(|h| h.path.as_str())
            .collect();
        return Err(RpcError {
            code: codes::REJECTED.to_owned(),
            message: format!(
                "refused: unsaved dirty editor buffer(s) on {} (save or pass force)",
                paths.join(", ")
            ),
            data: Some(json!({ "hazards": insp.dirty_buffer_hazards })),
        });
    }
    Ok(())
}

/// Captures pending View edits durably into the WAL and re-verifies runtime
/// safety (scan errors, late pending edits, active writers, OS holders, dirty
/// buffers) immediately afterward before any destructive directory removal.
fn capture_and_verify_settled(
    store: &mut Store,
    meta: &ViewMeta,
    caller_actor: &str,
    dirty: &DirtyBufferRegistry,
    leases: &ViewLeaseRegistry,
    now_mono: Instant,
    force: bool,
) -> Result<(ViewMeta, ViewRuntimeInspection, usize), RpcError> {
    let mut total_synced = if meta.root.is_dir() {
        sync_view(store, meta, caller_actor).map_err(|err| RpcError {
            code: codes::IO.to_owned(),
            message: format!(
                "capture failed for view {:?}: {err}; leaving view intact",
                meta.name
            ),
            data: None,
        })?
    } else {
        0
    };

    let mut refreshed = active_views(store.records())
        .get(&meta.name)
        .cloned()
        .unwrap_or_else(|| meta.clone());
    let mut post_insp = inspect_view_runtime(store, &refreshed, dirty, leases, now_mono, None, now_ns());

    if post_insp.disk.disk_scan_error.is_none()
        && !post_insp.disk.pending_capture_paths.is_empty()
        && refreshed.root.is_dir()
    {
        total_synced += sync_view(store, &refreshed, caller_actor).map_err(|err| RpcError {
            code: codes::IO.to_owned(),
            message: format!(
                "retry capture failed for view {:?}: {err}; leaving view intact",
                refreshed.name
            ),
            data: None,
        })?;
        refreshed = active_views(store.records())
            .get(&meta.name)
            .cloned()
            .unwrap_or(refreshed);
        post_insp = inspect_view_runtime(store, &refreshed, dirty, leases, now_mono, None, now_ns());
    }

    if let Some(ref scan_err) = post_insp.disk.disk_scan_error {
        return Err(RpcError {
            code: codes::IO.to_owned(),
            message: format!(
                "post-capture scan failed for view {:?} ({scan_err}); leaving view intact",
                refreshed.name
            ),
            data: Some(post_insp.to_json()),
        });
    }
    if !post_insp.disk.pending_capture_paths.is_empty() {
        return Err(RpcError {
            code: codes::BUSY.to_owned(),
            message: format!(
                "view {:?} still has uncaptured edits after sync ({}); leaving view intact",
                refreshed.name,
                post_insp.disk.pending_capture_paths.join(", ")
            ),
            data: Some(post_insp.to_json()),
        });
    }
    check_active_writers_and_dirty(&post_insp, force)?;
    Ok((refreshed, post_insp, total_synced))
}

/// Drops a View only after checking session ownership, workers, OS holders,
/// dirty buffers, scan errors, and durably capturing any unobserved edits.
pub fn drop_view_checked(
    store: &mut Store,
    name: &str,
    caller_session: Option<&str>,
    caller_actor: &str,
    dirty: &DirtyBufferRegistry,
    leases: &ViewLeaseRegistry,
    now_mono: Instant,
    force: bool,
    allow_foreign_owner: bool,
) -> Result<(u32, Value), RpcError> {
    let active = active_views(store.records());
    let Some(meta) = active.get(name).cloned() else {
        return Err(RpcError {
            code: codes::INVALID_PARAMS.to_owned(),
            message: format!("unknown view {name:?}"),
            data: None,
        });
    };

    check_ownership_for_finalize(&meta, caller_session, allow_foreign_owner)?;
    let insp = inspect_view_runtime(store, &meta, dirty, leases, now_mono, None, now_ns());
    check_active_writers_and_dirty(&insp, force)?;
    if let Some(ref scan_err) = insp.disk.disk_scan_error {
        return Err(RpcError {
            code: codes::IO.to_owned(),
            message: format!(
                "view {:?} scan failed ({scan_err}); leaving view intact",
                meta.name
            ),
            data: Some(insp.to_json()),
        });
    }

    let (refreshed, post_insp, synced) =
        capture_and_verify_settled(store, &meta, caller_actor, dirty, leases, now_mono, force)?;
    drop_view(store, &refreshed).map_err(|err| RpcError {
        code: codes::IO.to_owned(),
        message: err,
        data: None,
    })?;

    Ok((
        refreshed.id,
        json!({
            "root": root_json(store.root()),
            "action": "drop",
            "name": name,
            "view_uid": refreshed.view_uid,
            "dropped": true,
            "synced_commits": synced,
            "retained_sheet_ids": post_insp.disk.view_only_sheets,
            "git_mode": refreshed.git_mode.as_str(),
        }),
    ))
}

/// Safely finishes a View only once all edits are durably captured and integrated
/// into main (never silently discarding the remainder of a partial apply).
pub fn finish_view(
    store: &mut Store,
    name: &str,
    caller_session: Option<&str>,
    caller_actor: &str,
    dirty: &DirtyBufferRegistry,
    leases: &ViewLeaseRegistry,
    now_mono: Instant,
    dry_run: bool,
    force: bool,
    allow_foreign_owner: bool,
) -> Result<Value, RpcError> {
    let active = active_views(store.records());
    let Some(meta) = active.get(name).cloned() else {
        // Idempotent retry if this View was already finished cleanly.
        // Never remove a newly created/reused directory on a historical retry!
        if let Some(prev) = all_views_history(store.records())
            .into_iter()
            .rev()
            .find(|h| h.meta.name == name)
        {
            if !prev.active && prev.meta.lifecycle_state == ViewLifecycleState::Finished {
                let still_present = fs::symlink_metadata(&prev.meta.root).is_ok();
                return Ok(json!({
                    "root": root_json(store.root()),
                    "action": "finish",
                    "dry_run": dry_run,
                    "name": name,
                    "view_uid": prev.meta.view_uid,
                    "finished": true,
                    "already_finished": true,
                    "dropped": !still_present,
                    "still_present_on_disk": still_present,
                    "history_retained": true,
                }));
            }
        }
        return Err(RpcError {
            code: codes::INVALID_PARAMS.to_owned(),
            message: format!("unknown view {name:?}"),
            data: None,
        });
    };

    check_ownership_for_finalize(&meta, caller_session, allow_foreign_owner)?;
    let insp = inspect_view_runtime(store, &meta, dirty, leases, now_mono, None, now_ns());
    check_active_writers_and_dirty(&insp, force)?;

    if insp.disk.disk_scan_error.is_some() {
        return Err(RpcError {
            code: codes::IO.to_owned(),
            message: format!(
                "view {:?} scan failed ({}); leaving view intact",
                meta.name,
                insp.disk.disk_scan_error.as_deref().unwrap_or("unknown")
            ),
            data: Some(insp.to_json()),
        });
    }

    if dry_run {
        let mut blockers = Vec::new();
        if !insp.disk.unintegrated_paths.is_empty() {
            blockers.push("unintegrated_work_remains");
        }
        if insp.verification_status == "failed" {
            blockers.push("verification_failed");
        }
        return Ok(json!({
            "root": root_json(store.root()),
            "action": "finish",
            "dry_run": true,
            "name": meta.name,
            "view_uid": meta.view_uid,
            "can_finish": blockers.is_empty(),
            "blockers": blockers,
            "remaining_unintegrated_paths": insp.disk.unintegrated_paths,
            "pending_capture_paths": insp.disk.pending_capture_paths,
            "verification": insp.verification_status,
            "history_retained": true,
        }));
    }

    // Durably capture any pending disk edits and re-verify writers, holders, scan health.
    let (refreshed, post_insp, synced) =
        capture_and_verify_settled(store, &meta, caller_actor, dirty, leases, now_mono, force)?;
    if !post_insp.disk.unintegrated_paths.is_empty() {
        return Err(RpcError {
            code: codes::REJECTED.to_owned(),
            message: format!(
                "cannot finish view {:?}: {} unintegrated path(s) remain ({}); apply remaining work or use `view abandon` to discard the materialization while keeping history",
                refreshed.name,
                post_insp.disk.unintegrated_paths.len(),
                post_insp.disk.unintegrated_paths.join(", ")
            ),
            data: Some(json!({
                "view": refreshed.name,
                "view_uid": refreshed.view_uid,
                "remaining_unintegrated_paths": post_insp.disk.unintegrated_paths,
                "synced_commits": synced,
            })),
        });
    }
    if post_insp.verification_status == "failed" {
        return Err(RpcError {
            code: codes::REJECTED.to_owned(),
            message: format!(
                "cannot finish view {:?}: last verification failed; leaving view available",
                refreshed.name
            ),
            data: Some(json!({
                "view": refreshed.name,
                "view_uid": refreshed.view_uid,
                "last_verification": refreshed.last_verification.as_ref().map(verification_to_json),
            })),
        });
    }

    let mut final_meta = refreshed.clone();
    final_meta.lifecycle_state = ViewLifecycleState::Finished;
    final_meta.last_activity_ns = now_ns();
    // Remove disk files BEFORE publishing Finished / ViewDrop so a failed removal
    // leaves the View tracked rather than claiming dropped with files on disk.
    drop_view_files(store.root(), &final_meta.root, final_meta.git_mode).map_err(|err| RpcError {
        code: codes::IO.to_owned(),
        message: err,
        data: None,
    })?;
    if !final_meta.is_legacy_unowned {
        persist_view_meta(store, &final_meta).map_err(|err| RpcError {
            code: codes::INTERNAL.to_owned(),
            message: err,
            data: None,
        })?;
    }
    store
        .publish_metadata(Record::ViewDrop {
            view: final_meta.id,
            name: final_meta.name.clone(),
        })
        .map_err(|err| RpcError {
            code: codes::INTERNAL.to_owned(),
            message: format!("failed to publish ViewDrop: {err}"),
            data: None,
        })?;

    Ok(json!({
        "root": root_json(store.root()),
        "action": "finish",
        "name": final_meta.name,
        "view_uid": final_meta.view_uid,
        "synced_commits": synced,
        "finished": true,
        "dropped": true,
        "history_retained": true,
    }))
}

/// Abandons a View materialization after durably capturing any unobserved edits,
/// preserving all recorded Sheets in WAL history as `[OFF]`.
pub fn abandon_view(
    store: &mut Store,
    name: &str,
    caller_session: Option<&str>,
    caller_actor: &str,
    dirty: &DirtyBufferRegistry,
    leases: &ViewLeaseRegistry,
    now_mono: Instant,
    dry_run: bool,
    force: bool,
    allow_foreign_owner: bool,
    reason: Option<String>,
) -> Result<Value, RpcError> {
    let active = active_views(store.records());
    let Some(meta) = active.get(name).cloned() else {
        if let Some(prev) = all_views_history(store.records())
            .into_iter()
            .rev()
            .find(|h| h.meta.name == name)
        {
            if !prev.active && prev.meta.lifecycle_state == ViewLifecycleState::Abandoned {
                let still_present = fs::symlink_metadata(&prev.meta.root).is_ok();
                return Ok(json!({
                    "root": root_json(store.root()),
                    "action": "abandon",
                    "dry_run": dry_run,
                    "name": name,
                    "view_uid": prev.meta.view_uid,
                    "abandoned": true,
                    "already_abandoned": true,
                    "dropped": !still_present,
                    "still_present_on_disk": still_present,
                    "history_retained": true,
                }));
            }
        }
        return Err(RpcError {
            code: codes::INVALID_PARAMS.to_owned(),
            message: format!("unknown view {name:?}"),
            data: None,
        });
    };

    check_ownership_for_finalize(&meta, caller_session, allow_foreign_owner)?;
    let insp = inspect_view_runtime(store, &meta, dirty, leases, now_mono, None, now_ns());
    check_active_writers_and_dirty(&insp, force)?;

    if insp.disk.disk_scan_error.is_some() {
        return Err(RpcError {
            code: codes::IO.to_owned(),
            message: format!(
                "view {:?} scan failed ({}); leaving view intact",
                meta.name,
                insp.disk.disk_scan_error.as_deref().unwrap_or("unknown")
            ),
            data: Some(insp.to_json()),
        });
    }

    if dry_run {
        return Ok(json!({
            "root": root_json(store.root()),
            "action": "abandon",
            "dry_run": true,
            "name": meta.name,
            "view_uid": meta.view_uid,
            "can_abandon": true,
            "pending_capture_paths": insp.disk.pending_capture_paths,
            "unintegrated_paths": insp.disk.unintegrated_paths,
            "view_only_sheets": insp.disk.view_only_sheets,
            "history_retained": true,
        }));
    }

    // Capture any unobserved edits durably and re-verify before removing directory.
    let (refreshed, post_insp, synced) =
        capture_and_verify_settled(store, &meta, caller_actor, dirty, leases, now_mono, force)?;
    let mut final_meta = refreshed;
    final_meta.lifecycle_state = ViewLifecycleState::Abandoned;
    final_meta.last_activity_ns = now_ns();
    if let Some(r) = reason.filter(|s| !s.trim().is_empty()) {
        final_meta.purpose = Some(match final_meta.purpose {
            Some(existing) if !existing.is_empty() => format!("{existing}; abandoned: {r}"),
            _ => format!("abandoned: {r}"),
        });
    }
    drop_view_files(store.root(), &final_meta.root, final_meta.git_mode).map_err(|err| RpcError {
        code: codes::IO.to_owned(),
        message: err,
        data: None,
    })?;
    if !final_meta.is_legacy_unowned {
        persist_view_meta(store, &final_meta).map_err(|err| RpcError {
            code: codes::INTERNAL.to_owned(),
            message: err,
            data: None,
        })?;
    }
    store
        .publish_metadata(Record::ViewDrop {
            view: final_meta.id,
            name: final_meta.name.clone(),
        })
        .map_err(|err| RpcError {
            code: codes::INTERNAL.to_owned(),
            message: format!("failed to publish ViewDrop: {err}"),
            data: None,
        })?;

    Ok(json!({
        "root": root_json(store.root()),
        "action": "abandon",
        "name": final_meta.name,
        "view_uid": final_meta.view_uid,
        "abandoned": true,
        "dropped": true,
        "synced_commits": synced,
        "retained_sheet_ids": post_insp.disk.view_only_sheets,
        "history_retained": true,
    }))
}

/// Strictly read-only classification of active Views into orphan candidates
/// (safe vs blocked) and protected Views (`persistent` and `legacy_unowned`).
pub fn list_orphan_views(
    store: &Store,
    dirty: &DirtyBufferRegistry,
    leases: &ViewLeaseRegistry,
    now_mono: Instant,
    stale_after_s: Option<u64>,
) -> Value {
    let active = active_views(store.records());
    let now = now_ns();
    let mut candidates = Vec::new();
    let mut blocked = Vec::new();
    let mut protected = Vec::new();

    for meta in active.values() {
        let insp = inspect_view_runtime(store, meta, dirty, leases, now_mono, stale_after_s, now);
        if meta.is_legacy_unowned || meta.policy == ViewPolicy::Persistent {
            protected.push(insp.to_json());
        } else if insp.safe_to_reap() {
            candidates.push(insp.to_json());
        } else {
            blocked.push(insp.to_json());
        }
    }

    json!({
        "root": root_json(store.root()),
        "action": "orphans",
        "stale_after_s": stale_after_s,
        "candidates": candidates,
        "blocked": blocked,
        "protected": protected,
    })
}

/// Safely previews or cleans up orphaned temporary Views. Never removes
/// persistent or legacy unowned Views, never relies on expiry alone, refuses
/// on uncertainty, captures unobserved edits durably before dropping, and
/// never purges WAL history.
#[allow(clippy::too_many_arguments)]
pub fn cleanup_orphan_views(
    store: &mut Store,
    dirty: &DirtyBufferRegistry,
    leases: &ViewLeaseRegistry,
    now_mono: Instant,
    caller_actor: &str,
    dry_run: bool,
    stale_after_s: Option<u64>,
    names: Option<&[String]>,
    skip_unintegrated: bool,
) -> Result<Value, RpcError> {
    let now = now_ns();
    let active = active_views(store.records());
    let history = all_views_history(store.records());

    let mut targets: Vec<ViewMeta> = Vec::new();
    let mut already_cleaned: Vec<Value> = Vec::new();

    if let Some(requested_names) = names {
        for req in requested_names {
            if let Some(meta) = active.get(req) {
                targets.push(meta.clone());
            } else if let Some(prev) = history.iter().rev().find(|h| &h.meta.name == req) {
                let still_present = fs::symlink_metadata(&prev.meta.root).is_ok();
                already_cleaned.push(json!({
                    "name": req,
                    "view_uid": prev.meta.view_uid,
                    "status": "already_cleaned",
                    "still_present_on_disk": still_present,
                    "history_retained": true,
                }));
            } else {
                return Err(RpcError {
                    code: codes::INVALID_PARAMS.to_owned(),
                    message: format!("unknown view {req:?}"),
                    data: None,
                });
            }
        }
    } else {
        targets.extend(active.values().cloned());
    }

    let mut cleaned = Vec::new();
    let mut skipped = Vec::new();
    let mut protected = Vec::new();

    for meta in targets {
        let insp = inspect_view_runtime(store, &meta, dirty, leases, now_mono, stale_after_s, now);
        if meta.is_legacy_unowned || meta.policy == ViewPolicy::Persistent {
            protected.push(json!({
                "name": meta.name,
                "view_uid": meta.view_uid,
                "reason": if meta.is_legacy_unowned { "legacy_unowned" } else { "persistent_policy" },
            }));
            continue;
        }
        let mut block_reasons = insp.orphan_block_reasons.clone();
        if skip_unintegrated && !insp.disk.unintegrated_paths.is_empty() {
            block_reasons.push("has_unintegrated_work".to_owned());
        }
        if !block_reasons.is_empty() {
            skipped.push(json!({
                "name": meta.name,
                "view_uid": meta.view_uid,
                "block_reasons": block_reasons,
                "owner_liveness": insp.owner_liveness.as_str(),
                "active_workers_count": insp.active_workers_count,
                "holders_known": insp.holders_known,
            }));
            continue;
        }
        if dry_run {
            cleaned.push(json!({
                "name": meta.name,
                "view_uid": meta.view_uid,
                "status": "would_abandon",
                "pending_capture_paths": insp.disk.pending_capture_paths,
                "unintegrated_paths": insp.disk.unintegrated_paths,
                "history_retained": true,
            }));
            continue;
        }

        // Capture any unobserved last edit durably and re-verify ALL runtime safety
        // conditions before removing the View directory or recording ViewDrop!
        let (refreshed, post_insp, synced) =
            match capture_and_verify_settled(store, &meta, caller_actor, dirty, leases, now_mono, false) {
                Ok(triple) => triple,
                Err(rpc_err) => {
                    skipped.push(json!({
                        "name": meta.name,
                        "view_uid": meta.view_uid,
                        "block_reasons": [format!("post_capture_blocked: {}", rpc_err.message)],
                    }));
                    continue;
                }
            };
        let mut post_reasons = post_insp.orphan_block_reasons.clone();
        if skip_unintegrated && !post_insp.disk.unintegrated_paths.is_empty() {
            post_reasons.push("has_unintegrated_work".to_owned());
        }
        if !post_reasons.is_empty() {
            skipped.push(json!({
                "name": refreshed.name,
                "view_uid": refreshed.view_uid,
                "block_reasons": post_reasons,
                "owner_liveness": post_insp.owner_liveness.as_str(),
                "active_workers_count": post_insp.active_workers_count,
                "holders_known": post_insp.holders_known,
            }));
            continue;
        }
        let mut final_meta = refreshed;
        final_meta.lifecycle_state = ViewLifecycleState::Abandoned;
        final_meta.last_activity_ns = now_ns();
        if let Err(err) = drop_view_files(store.root(), &final_meta.root, final_meta.git_mode) {
            skipped.push(json!({
                "name": final_meta.name,
                "view_uid": final_meta.view_uid,
                "block_reasons": [format!("drop_view_files_failed: {err}")],
            }));
            continue;
        }
        if !final_meta.is_legacy_unowned {
            persist_view_meta(store, &final_meta).map_err(|err| RpcError {
                code: codes::INTERNAL.to_owned(),
                message: err,
                data: None,
            })?;
        }
        store
            .publish_metadata(Record::ViewDrop {
                view: final_meta.id,
                name: final_meta.name.clone(),
            })
            .map_err(|err| RpcError {
                code: codes::INTERNAL.to_owned(),
                message: format!("failed to publish ViewDrop: {err}"),
                data: None,
            })?;
        cleaned.push(json!({
            "name": final_meta.name,
            "view_uid": final_meta.view_uid,
            "status": "cleaned",
            "synced_commits": synced,
            "retained_sheet_ids": post_insp.disk.view_only_sheets,
            "history_retained": true,
        }));
    }

    Ok(json!({
        "root": root_json(store.root()),
        "action": "cleanup",
        "dry_run": dry_run,
        "stale_after_s": stale_after_s,
        "cleaned": cleaned,
        "already_cleaned": already_cleaned,
        "skipped": skipped,
        "protected": protected,
        "history_retained": true,
    }))
}

// ---------------------------------------------------------------------------
// Issue #25: Selective View Apply, Plan Binding (`plan_token`), Scratch Verify
// ---------------------------------------------------------------------------

static SCRATCH_NONCE: AtomicU64 = AtomicU64::new(1);

/// Request selectors and optional plan-binding token for `view apply`.
#[derive(Clone, Debug, Default)]
pub struct SelectiveApplyRequest {
    pub paths: Option<Vec<String>>,
    pub sheets: Option<Vec<u64>>,
    pub op_groups: Option<Vec<u64>>,
    pub hunks: Option<Vec<String>>,
    pub plan_token: Option<String>,
}

/// Output of planning a selective or whole-view `view apply`, ready for
/// authorization, dirty-buffer recheck, integrated-result verification, and commit.
pub struct PreparedViewApply {
    pub planned: Planned,
    pub is_selective: bool,
    pub has_subpath_selector: bool,
    pub plan_token: String,
    pub source_digest16: String,
    pub destination_digest16: String,
    pub affected_paths_by_file: BTreeMap<FileId, (Option<RelPath>, Option<RelPath>)>,
    pub source_sheet_ids: Vec<SheetId>,
    pub resulting_diff: Vec<Value>,
    pub excluded_edits: Vec<Value>,
    pub dependencies: Value,
    pub selected_file_ids: BTreeSet<FileId>,
}

/// RAII temporary scratch directory containing the proposed integrated result for
/// `[verify].command` execution without touching main or leaking partial files.
pub struct ScratchVerifyDir {
    path: PathBuf,
}

impl ScratchVerifyDir {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchVerifyDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn rpc_invalid(message: impl Into<String>, data: Option<Value>) -> RpcError {
    RpcError {
        code: codes::INVALID_PARAMS.to_owned(),
        message: message.into(),
        data,
    }
}

fn rpc_rejected(message: impl Into<String>, data: Option<Value>) -> RpcError {
    RpcError {
        code: codes::REJECTED.to_owned(),
        message: message.into(),
        data,
    }
}

fn rpc_drift(
    message: impl Into<String>,
    drift_side: &str,
    expected_token: &str,
    provided_token: &str,
) -> RpcError {
    RpcError {
        code: codes::DRIFT.to_owned(),
        message: message.into(),
        data: Some(json!({
            "stale_plan": true,
            "drift_side": drift_side,
            "expected_plan_token": expected_token,
            "provided_plan_token": provided_token,
        })),
    }
}

pub(crate) fn compute_source_state_digest16(tl: &Timeline, view_id: ViewId) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"src16:");
    h.update(&view_id.to_le_bytes());
    if let Ok(paths) = tl.path_state(view_id) {
        let mut sorted_paths: Vec<(u64, String)> = paths
            .iter()
            .map(|(fid, e)| (fid, e.path.as_str().to_owned()))
            .collect();
        sorted_paths.sort();
        for (fid, p) in sorted_paths {
            h.update(&fid.to_le_bytes());
            h.update(p.as_bytes());
            h.update(&[0]);
        }
    }
    if let Ok(masks) = tl.masks(view_id) {
        for (&fid, mask) in masks {
            h.update(&fid.to_le_bytes());
            for sid in mask.iter() {
                h.update(&sid.to_le_bytes());
            }
            h.update(&[0xff]);
        }
    }
    if let Ok(dmask) = tl.dir_mask(view_id) {
        for did in dmask.iter() {
            h.update(&did.to_le_bytes());
        }
    }
    hash_hex(h.finalize().as_bytes())[..16].to_owned()
}

pub(crate) fn hash_live_disk_entry(repo_root: &Path, rel: Option<&RelPath>, h: &mut blake3::Hasher) {
    let Some(rel) = rel else {
        h.update(b"none;");
        return;
    };
    h.update(rel.as_str().as_bytes());
    h.update(&[0]);
    let full = sheaf_core::path_policy::join_rel_path(repo_root, rel);
    match fs::symlink_metadata(&full) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                h.update(b"sym:");
                if let Ok(target) = fs::read_link(&full) {
                    #[cfg(unix)]
                    {
                        use std::os::unix::ffi::OsStrExt;
                        h.update(target.as_os_str().as_bytes());
                    }
                    #[cfg(not(unix))]
                    h.update(target.to_string_lossy().as_bytes());
                }
            } else if meta.is_file() {
                #[cfg(unix)]
                let mode = meta.permissions().mode() & 0o7777;
                #[cfg(not(unix))]
                let mode = 0o644u32;
                h.update(b"file:");
                h.update(&mode.to_le_bytes());
                if let Ok(bytes) = fs::read(&full) {
                    h.update(&hash_bytes(&bytes));
                }
            } else {
                h.update(b"other;");
            }
        }
        Err(_) => {
            h.update(b"absent;");
        }
    }
}

fn compute_destination_state_digest16(
    store: &Store,
    affected_paths_by_file: &BTreeMap<FileId, (Option<RelPath>, Option<RelPath>)>,
) -> String {
    let tl = store.timeline();
    let m_dir = tl.dir_mask(0).ok();
    let mut h = blake3::Hasher::new();
    h.update(b"dst16:");
    for (&fid, (main_path, view_path)) in affected_paths_by_file {
        h.update(&fid.to_le_bytes());
        if let Ok(mm) = tl.mask(0, fid) {
            for sid in mm.iter() {
                h.update(&sid.to_le_bytes());
            }
        }
        h.update(&[0xfe]);
        if let Some(ref dm) = m_dir {
            for op in tl.dir_log().ops_for(fid) {
                if dm.contains(op.id) {
                    h.update(&op.id.to_le_bytes());
                }
            }
        }
        h.update(&[0xfd]);
        hash_live_disk_entry(store.root(), main_path.as_ref(), &mut h);
        if view_path != main_path {
            hash_live_disk_entry(store.root(), view_path.as_ref(), &mut h);
        }
    }
    hash_hex(h.finalize().as_bytes())[..16].to_owned()
}

fn compute_selection_result_digest16(req: &SelectiveApplyRequest, planned: &Planned) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"sel16:");
    if let Some(ref paths) = req.paths {
        let mut s = paths.clone();
        s.sort();
        h.update(b"paths:");
        for p in s {
            h.update(p.as_bytes());
            h.update(&[0]);
        }
    }
    if let Some(ref sheets) = req.sheets {
        let mut s = sheets.clone();
        s.sort_unstable();
        h.update(b"sheets:");
        for id in s {
            h.update(&id.to_le_bytes());
        }
    }
    if let Some(ref groups) = req.op_groups {
        let mut g = groups.clone();
        g.sort_unstable();
        h.update(b"groups:");
        for id in g {
            h.update(&id.to_le_bytes());
        }
    }
    if let Some(ref hunks) = req.hunks {
        let mut hk = hunks.clone();
        hk.sort();
        h.update(b"hunks:");
        for id in hk {
            h.update(id.as_bytes());
            h.update(&[0]);
        }
    }
    h.update(b"writes:");
    for w in &planned.plan.writes {
        h.update(w.path.as_str().as_bytes());
        h.update(&[0]);
        if let Some(ref img) = w.write {
            h.update(&[1]);
            h.update(&img.blob);
            h.update(&img.mode.to_le_bytes());
        } else {
            h.update(&[0]);
        }
    }
    h.update(b"dirs:");
    for d in &planned.plan.dirs {
        h.update(d.path.as_str().as_bytes());
        h.update(&[if d.create { 1 } else { 0 }]);
    }
    hash_hex(h.finalize().as_bytes())[..16].to_owned()
}

fn parse_plan_token(tok: &str) -> Option<(&str, &str, &str)> {
    let rest = tok.strip_prefix("vplan-")?;
    let mut parts = rest.split('-');
    let src = parts.next()?;
    let dst = parts.next()?;
    let sel = parts.next()?;
    if parts.next().is_some() || src.len() != 16 || dst.len() != 16 || sel.len() != 16 {
        return None;
    }
    Some((src, dst, sel))
}

fn spec_for_whole_entry(
    e: &ViewDiffFileEntry,
    actor_id: ActorId,
    source_sheet_set: &mut BTreeSet<SheetId>,
) -> Result<Option<ViewApplyFileSpec>, RpcError> {
    if e.hunk_splittable && e.unapplied_hunks.len() < e.all_hunks.len() {
        source_sheet_set.extend(e.view_only_sheets.iter().copied());
        let mode_change = match (
            e.before.as_ref().and_then(|r| r.mode),
            e.after.as_ref().and_then(|r| r.mode),
        ) {
            (b, Some(a)) if b != Some(a) => Some(a),
            _ => None,
        };
        if !e.unapplied_hunks.is_empty() {
            let rem_indices: Vec<usize> = e.unapplied_hunks.iter().map(|h| h.index).collect();
            let base_text = e.base_text.as_deref().unwrap_or("");
            let synthesized = views::apply_selected_hunks(base_text, &e.all_hunks, &rem_indices)
                .map_err(|err| rpc_invalid(format!("hunk synthesis failed: {err}"), None))?;
            Ok(Some(ViewApplyFileSpec::SynthesizedTextSheet {
                base_mask: e.base_mask.clone(),
                text: synthesized,
                actor: actor_id,
                include_dirops: !e.view_only_dirops.is_empty(),
                mode: mode_change,
            }))
        } else if !e.view_only_dirops.is_empty() || mode_change.is_some() {
            Ok(Some(ViewApplyFileSpec::SynthesizedTextSheet {
                base_mask: e.base_mask.clone(),
                text: e.base_text.clone().unwrap_or_default(),
                actor: actor_id,
                include_dirops: !e.view_only_dirops.is_empty(),
                mode: mode_change,
            }))
        } else {
            Ok(None)
        }
    } else if e.view_only_dirops.is_empty()
        && e.main_path.is_some()
        && e.main_path != e.view_path
    {
        Ok(Some(ViewApplyFileSpec::Sheets {
            sheets: e.view_only_sheets.clone(),
            include_dirops: false,
        }))
    } else {
        Ok(Some(ViewApplyFileSpec::WholePath))
    }
}

/// Validates selective selectors (or whole-View fallback), checks source/destination
/// `plan_token` drift BEFORE mutations, plans the transaction, and builds preview data.
pub fn prepare_view_apply(
    store: &Store,
    meta: &ViewMeta,
    req: &SelectiveApplyRequest,
    caller_actor_name: &str,
    dry_run: bool,
    force: bool,
) -> Result<PreparedViewApply, RpcError> {
    // Reject empty explicit selector arrays cleanly.
    if req.paths.as_ref().is_some_and(|v| v.is_empty()) {
        return Err(rpc_invalid("`paths` must not be an empty array", None));
    }
    if req.sheets.as_ref().is_some_and(|v| v.is_empty()) {
        return Err(rpc_invalid("`sheets` must not be an empty array", None));
    }
    if req.op_groups.as_ref().is_some_and(|v| v.is_empty()) {
        return Err(rpc_invalid("`op_groups` must not be an empty array", None));
    }
    if req.hunks.as_ref().is_some_and(|v| v.is_empty()) {
        return Err(rpc_invalid("`hunks` must not be an empty array", None));
    }

    let has_subpath_selector =
        req.sheets.is_some() || req.op_groups.is_some() || req.hunks.is_some();
    let is_selective = req.paths.is_some() || has_subpath_selector;

    if !dry_run && has_subpath_selector && req.plan_token.is_none() {
        return Err(rpc_rejected(
            "selective `view apply` with `sheets`, `op_groups`, or `hunks` requires `plan_token` from a `dry_run: true` preview",
            Some(json!({ "requires_plan_token": true })),
        ));
    }

    let tl = store.timeline();
    let current_src16 = compute_source_state_digest16(tl, meta.id);

    let parsed_tok = match req.plan_token.as_deref() {
        Some(raw) => match parse_plan_token(raw) {
            Some(p) => Some((raw, p)),
            None => {
                return Err(rpc_drift(
                    "invalid or stale `plan_token`; re-run `dry_run: true` preview",
                    "token_format",
                    &format!("vplan-{current_src16}-..."),
                    raw,
                ));
            }
        },
        None => None,
    };

    // Catch source drift BEFORE selector resolution even if hunk hashes shifted.
    if !dry_run {
        if let Some((raw, (tok_src, _, _))) = parsed_tok {
            if tok_src != current_src16 {
                return Err(rpc_drift(
                    format!(
                        "source view {:?} drifted since preview (`plan_token` is stale); re-run `dry_run: true` preview",
                        meta.name
                    ),
                    "source",
                    &format!("vplan-{current_src16}-..."),
                    raw,
                ));
            }
        }
    }

    let entries = collect_view_diff_entries(store, meta).map_err(|e| RpcError {
        code: codes::INTERNAL.to_owned(),
        message: e,
        data: None,
    })?;
    let by_file: BTreeMap<FileId, &ViewDiffFileEntry> =
        entries.iter().map(|e| (e.file_id, e)).collect();

    let ctx = store
        .plan_ctx()
        .with_timestamp(now_ns())
        .with_force(force);
    let actor_id = tl.actors().id(caller_actor_name).unwrap_or(1);

    let (
        planned,
        selected_file_ids,
        whole_files,
        sheet_selections,
        hunk_selections,
        source_sheet_ids,
        unlinks,
        affected_paths_by_file,
    ) = if !is_selective {
            let has_partially_integrated_hunks = entries
                .iter()
                .any(|e| e.hunk_splittable && e.unapplied_hunks.len() < e.all_hunks.len());
            let has_main_only_rename = entries.iter().any(|e| {
                e.view_only_dirops.is_empty()
                    && e.main_path.is_some()
                    && e.main_path != e.view_path
            });
            let mut whole_ids = BTreeSet::new();
            let mut unlink_vec = Vec::new();
            let mut source_sheet_set = BTreeSet::new();
            let mut selected_ids = BTreeSet::new();
            let mut affected_paths: BTreeMap<FileId, (Option<RelPath>, Option<RelPath>)> =
                BTreeMap::new();
            for e in &entries {
                selected_ids.insert(e.file_id);
                affected_paths.insert(e.file_id, (e.main_path.clone(), e.view_path.clone()));
                if e.change_kind == "deleted" {
                    unlink_vec.push(e.file_id);
                } else {
                    whole_ids.insert(e.file_id);
                }
            }
            let planned = if has_partially_integrated_hunks || has_main_only_rename {
                let mut specs = BTreeMap::new();
                for e in &entries {
                    if e.change_kind != "deleted" {
                        if let Some(spec) =
                            spec_for_whole_entry(e, actor_id, &mut source_sheet_set)?
                        {
                            specs.insert(e.file_id, spec);
                        }
                    }
                }
                tl.plan_apply_selective(meta.id, 0, &specs, &unlink_vec, &ctx)
                    .map_err(|err| plan_error_to_rpc_with_timeline(err, tl))?
            } else {
                tl.plan_apply(meta.id, 0, &[], &ctx)
                    .map_err(|err| plan_error_to_rpc_with_timeline(err, tl))?
            };
            (
                planned,
                selected_ids,
                whole_ids,
                BTreeMap::<FileId, BTreeSet<SheetId>>::new(),
                BTreeMap::<FileId, Vec<String>>::new(),
                source_sheet_set.into_iter().collect::<Vec<SheetId>>(),
                unlink_vec,
                affected_paths,
            )
        } else {
            let mut whole_files: BTreeSet<FileId> = BTreeSet::new();
            let mut whole_unlinks: BTreeSet<FileId> = BTreeSet::new();
            let mut sheet_selections: BTreeMap<FileId, BTreeSet<SheetId>> = BTreeMap::new();
            let mut hunk_index_selections: BTreeMap<FileId, BTreeSet<usize>> = BTreeMap::new();
            let mut hunk_id_selections: BTreeMap<FileId, Vec<String>> = BTreeMap::new();

            // 1. Resolve `paths`.
            if let Some(raw_paths) = req.paths.as_deref() {
                for raw in raw_paths {
                    let rel = RelPath::new(raw)
                        .map_err(|err| rpc_invalid(format!("invalid path {raw:?}: {err}"), None))?;
                    let mut matched_any = false;
                    for e in &entries {
                        let m_match = e.main_path.as_ref().is_some_and(|p| p.starts_with(&rel));
                        let v_match = e.view_path.as_ref().is_some_and(|p| p.starts_with(&rel));
                        if m_match || v_match {
                            matched_any = true;
                            if e.change_kind == "deleted" {
                                whole_unlinks.insert(e.file_id);
                            } else {
                                whole_files.insert(e.file_id);
                            }
                        }
                    }
                    if !matched_any {
                        return Err(rpc_invalid(
                            format!(
                                "selected path {:?} has no diverged edits in view {:?}",
                                raw, meta.name
                            ),
                            None,
                        ));
                    }
                }
            }

            // 2. Resolve `op_groups`.
            if let Some(groups) = req.op_groups.as_deref() {
                for &gid in groups {
                    if tl.is_op_group_expired(gid) {
                        return Err(rpc_invalid(
                            format!("OpGroup {gid} was expired by a history rewrite"),
                            None,
                        ));
                    }
                    let members = tl.op_group_members(gid);
                    if members.is_empty() {
                        return Err(rpc_invalid(format!("unknown OpGroup {gid}"), None));
                    }
                    let mut matched_in_view = 0usize;
                    let mut any_in_view_timeline = false;
                    for sid in members {
                        let Some(fid) = tl.sheet_file(sid) else {
                            return Err(rpc_invalid(
                                format!("OpGroup {gid} references unknown sheet {sid}"),
                                None,
                            ));
                        };
                        let vm = tl.mask(meta.id, fid).unwrap_or_default();
                        let mm = tl.mask(0, fid).unwrap_or_default();
                        if vm.contains(sid) {
                            any_in_view_timeline = true;
                            if !mm.contains(sid) {
                                sheet_selections.entry(fid).or_default().insert(sid);
                                matched_in_view += 1;
                            }
                        }
                    }
                    if !any_in_view_timeline {
                        return Err(rpc_invalid(
                            format!("OpGroup {gid} does not belong to view {:?}", meta.name),
                            None,
                        ));
                    }
                    if matched_in_view == 0 {
                        return Err(rpc_invalid(
                            format!("OpGroup {gid} is already integrated into main"),
                            None,
                        ));
                    }
                }
            }

            // 3. Resolve explicit `sheets`.
            if let Some(sheets) = req.sheets.as_deref() {
                for &sid in sheets {
                    let Some(fid) = tl.sheet_file(sid) else {
                        return Err(rpc_invalid(format!("unknown sheet {sid}"), None));
                    };
                    let vm = tl.mask(meta.id, fid).unwrap_or_default();
                    let mm = tl.mask(0, fid).unwrap_or_default();
                    if !vm.contains(sid) {
                        return Err(rpc_invalid(
                            format!("sheet {sid} is not active in view {:?}", meta.name),
                            None,
                        ));
                    }
                    if mm.contains(sid) {
                        return Err(rpc_invalid(
                            format!("sheet {sid} is already active in main"),
                            None,
                        ));
                    }
                    sheet_selections.entry(fid).or_default().insert(sid);
                }
            }

            // 4. Resolve `hunks`.
            if let Some(hunks) = req.hunks.as_deref() {
                for raw_hid in hunks {
                    let mut matched = None;
                    for e in &entries {
                        if let Some(h) = e.unapplied_hunks.iter().find(|h| h.id == *raw_hid) {
                            matched = Some((e, h.index));
                            break;
                        }
                    }
                    let Some((e, hunk_idx)) = matched else {
                        // Provide clear error if caller targeted a known non-splittable or renamed file.
                        let prefix_path = raw_hid.split("#h").next().unwrap_or("");
                        if let Some(e) = entries.iter().find(|e| {
                            e.display_path
                                .as_ref()
                                .is_some_and(|p| p.as_str() == prefix_path)
                        }) {
                            if !e.hunk_splittable {
                                return Err(rpc_invalid(
                                    format!(
                                        "cannot apply hunk {:?} on {:?}: {}",
                                        raw_hid,
                                        prefix_path,
                                        e.hunk_unsplittable_reason
                                            .as_deref()
                                            .unwrap_or("file is not hunk-splittable")
                                    ),
                                    None,
                                ));
                            }
                        }
                        return Err(rpc_invalid(
                            format!(
                                "unknown or already-integrated hunk {:?} in view {:?}",
                                raw_hid, meta.name
                            ),
                            None,
                        ));
                    };
                    if e.requires_rename {
                        return Err(rpc_rejected(
                            format!(
                                "hunk selection {:?} on renamed file ({} -> {}) refused: apply whole path or sheets instead so rename DirOp is explicit",
                                raw_hid,
                                e.main_path.as_ref().map(|p| p.as_str()).unwrap_or("?"),
                                e.view_path.as_ref().map(|p| p.as_str()).unwrap_or("?"),
                            ),
                            Some(json!({ "requires_rename": true, "hunk": raw_hid })),
                        ));
                    }
                    if !e.hunk_splittable {
                        return Err(rpc_invalid(
                            format!(
                                "file {:?} cannot be split by hunk: {}",
                                e.display_path.as_ref().map(|p| p.as_str()).unwrap_or("?"),
                                e.hunk_unsplittable_reason
                                    .as_deref()
                                    .unwrap_or("unsplittable")
                            ),
                            None,
                        ));
                    }
                    hunk_index_selections
                        .entry(e.file_id)
                        .or_default()
                        .insert(hunk_idx);
                    hunk_id_selections
                        .entry(e.file_id)
                        .or_default()
                        .push(raw_hid.clone());
                }
            }

            // 5. Reject contradictory same-file selectors (`whole` vs `sheets`/`hunks`, `sheets` vs `hunks`).
            for &fid in whole_files.iter().chain(whole_unlinks.iter()) {
                if sheet_selections.contains_key(&fid) || hunk_index_selections.contains_key(&fid) {
                    let p = by_file
                        .get(&fid)
                        .and_then(|e| e.display_path.as_ref())
                        .map(|p| p.as_str())
                        .unwrap_or("?");
                    return Err(rpc_invalid(
                        format!("contradictory selectors target the same file {p:?}"),
                        None,
                    ));
                }
            }
            for fid in hunk_index_selections.keys() {
                if sheet_selections.contains_key(fid) {
                    let p = by_file
                        .get(fid)
                        .and_then(|e| e.display_path.as_ref())
                        .map(|p| p.as_str())
                        .unwrap_or("?");
                    return Err(rpc_invalid(
                        format!(
                            "cannot combine `hunks` and `sheets`/`op_groups` on the same file {p:?}"
                        ),
                        None,
                    ));
                }
            }

            // Collect affected files for destination drift check BEFORE planning.
            let mut selected_ids: BTreeSet<FileId> = BTreeSet::new();
            selected_ids.extend(&whole_files);
            selected_ids.extend(&whole_unlinks);
            selected_ids.extend(sheet_selections.keys().copied());
            selected_ids.extend(hunk_index_selections.keys().copied());

            let mut affected_paths: BTreeMap<FileId, (Option<RelPath>, Option<RelPath>)> =
                BTreeMap::new();
            let main_ps = tl.path_state(0).ok();
            let view_ps = tl.path_state(meta.id).ok();
            for &fid in &selected_ids {
                if let Some(e) = by_file.get(&fid) {
                    affected_paths.insert(fid, (e.main_path.clone(), e.view_path.clone()));
                } else {
                    let mp = main_ps.as_ref().and_then(|p| p.path_of(fid).cloned());
                    let vp = view_ps.as_ref().and_then(|p| p.path_of(fid).cloned());
                    affected_paths.insert(fid, (mp, vp));
                }
            }

            if !dry_run {
                if let Some((raw, (_, tok_dst, _))) = parsed_tok {
                    let cur_dst16 = compute_destination_state_digest16(store, &affected_paths);
                    if tok_dst != cur_dst16 {
                        return Err(rpc_drift(
                            "destination `main` state drifted since preview (`plan_token` is stale); nothing was written",
                            "destination",
                            &format!("vplan-{current_src16}-{cur_dst16}-..."),
                            raw,
                        ));
                    }
                }
            }

            let mut source_sheet_set: BTreeSet<SheetId> = BTreeSet::new();
            let mut specs: BTreeMap<FileId, ViewApplyFileSpec> = BTreeMap::new();
            for &fid in &whole_files {
                if let Some(e) = by_file.get(&fid) {
                    if let Some(spec) =
                        spec_for_whole_entry(e, actor_id, &mut source_sheet_set)?
                    {
                        specs.insert(fid, spec);
                    }
                } else {
                    specs.insert(fid, ViewApplyFileSpec::WholePath);
                }
            }
            for (fid, sids) in &sheet_selections {
                let main_absent = affected_paths
                    .get(fid)
                    .is_none_or(|(mp, _)| mp.is_none());
                specs.insert(
                    *fid,
                    ViewApplyFileSpec::Sheets {
                        sheets: sids.iter().copied().collect(),
                        // Link new files created in View, but do not drag along renames on tracked files.
                        include_dirops: main_absent,
                    },
                );
            }
            for (fid, indices) in &hunk_index_selections {
                let e = by_file.get(fid).ok_or_else(|| {
                    rpc_invalid(format!("file {fid} not diverged in view"), None)
                })?;
                source_sheet_set.extend(e.view_only_sheets.iter().copied());
                let base_text = e.base_text.as_deref().unwrap_or("");
                let idx_vec: Vec<usize> = indices.iter().copied().collect();
                let synthesized = views::apply_selected_hunks(base_text, &e.all_hunks, &idx_vec)
                    .map_err(|err| rpc_invalid(format!("hunk synthesis failed: {err}"), None))?;
                specs.insert(
                    *fid,
                    ViewApplyFileSpec::SynthesizedTextSheet {
                        base_mask: e.base_mask.clone(),
                        text: synthesized,
                        actor: actor_id,
                        include_dirops: e.main_path.is_none(),
                        mode: None,
                    },
                );
            }

            let source_sheet_ids: Vec<SheetId> = source_sheet_set.into_iter().collect();
            let unlink_vec: Vec<FileId> = whole_unlinks.iter().copied().collect();
            let planned = tl
                .plan_apply_selective(meta.id, 0, &specs, &unlink_vec, &ctx)
                .map_err(|err| plan_error_to_rpc_with_timeline(err, tl))?;

            (
                planned,
                selected_ids,
                whole_files,
                sheet_selections,
                hunk_id_selections,
                source_sheet_ids,
                unlink_vec,
                affected_paths,
            )
        };

    // For whole-view apply too: check destination drift against `plan_token` when provided.
    let current_dst16 = compute_destination_state_digest16(store, &affected_paths_by_file);
    let current_sel16 = compute_selection_result_digest16(req, &planned);
    let computed_token = format!("vplan-{current_src16}-{current_dst16}-{current_sel16}");

    if !dry_run {
        if let Some((raw, _)) = parsed_tok {
            if raw != computed_token {
                let drift_side = if let Some((_, (ts, td, _))) = parsed_tok {
                    if ts != current_src16 {
                        "source"
                    } else if td != current_dst16 {
                        "destination"
                    } else {
                        "plan"
                    }
                } else {
                    "plan"
                };
                return Err(rpc_drift(
                    format!(
                        "`plan_token` mismatch ({drift_side} changed since preview); nothing was written"
                    ),
                    drift_side,
                    &computed_token,
                    raw,
                ));
            }
        }
    }

    // Build `resulting_diff`: diff each modified path from main's current projection to proposed after image.
    let planned_blobs: BTreeMap<[u8; 32], &[u8]> = planned
        .blobs
        .iter()
        .map(|(h, b)| (*h, b.as_slice()))
        .collect();
    let main_ps = tl.path_state(0).ok();
    let mut resulting_diff = Vec::new();
    let mut diff_budget: i64 = 1024 * 1024;
    for step in &planned.plan.writes {
        let before_resolved = main_ps
            .as_ref()
            .and_then(|ps| {
                ps.iter()
                    .find(|(_, e)| e.path == step.path)
                    .map(|(fid, _)| fid)
            })
            .and_then(|fid| {
                let m = tl.mask(0, fid).unwrap_or_default();
                if m.is_empty() {
                    None
                } else {
                    tl.resolve_mask(fid, &m, store.blobs()).ok()
                }
            });
        let after_resolved = step.write.as_ref().and_then(|img| {
            let bytes = if let Some(&b) = planned_blobs.get(&img.blob) {
                b.to_vec()
            } else {
                store.blobs().blob(&img.blob).ok()?.into_owned()
            };
            Some(Resolved {
                kind: img.kind,
                bytes,
                mode: Some(img.mode),
            })
        });
        let unified = views::unified_diff(
            step.path.as_str(),
            before_resolved.as_ref(),
            after_resolved.as_ref(),
            &mut diff_budget,
        );
        resulting_diff.push(json!({
            "path": step.path.as_str(),
            "action": match (&step.expect, &step.write) {
                (None, Some(_)) => "create",
                (Some(_), None) => "delete",
                (Some(_), Some(_)) => "modify",
                (None, None) => "noop",
            },
            "unified_diff": unified,
        }));
    }

    // Build `excluded_edits` for diverged View files/hunks/sheets not included in this apply.
    let mut excluded_edits = Vec::new();
    for e in &entries {
        if whole_files.contains(&e.file_id) || unlinks.contains(&e.file_id) {
            continue;
        }
        let p_str = e
            .display_path
            .as_ref()
            .map(|p| p.as_str())
            .unwrap_or("<unlinked>");
        if let Some(sel_hunk_ids) = hunk_selections.get(&e.file_id) {
            let excluded_hunks: Vec<&str> = e
                .unapplied_hunks
                .iter()
                .filter(|h| !sel_hunk_ids.contains(&h.id))
                .map(|h| h.id.as_str())
                .collect();
            if !excluded_hunks.is_empty() || !e.view_only_dirops.is_empty() {
                excluded_edits.push(json!({
                    "file_id": e.file_id,
                    "path": p_str,
                    "excluded_hunks": excluded_hunks,
                    "excluded_dirops": e.view_only_dirops,
                    "reason": "partially cherry-picked by hunks",
                }));
            }
        } else if let Some(sel_sheets) = sheet_selections.get(&e.file_id) {
            let excluded_sheets: Vec<SheetId> = e
                .view_only_sheets
                .iter()
                .copied()
                .filter(|s| !sel_sheets.contains(s))
                .collect();
            if !excluded_sheets.is_empty() || !e.view_only_dirops.is_empty() {
                excluded_edits.push(json!({
                    "file_id": e.file_id,
                    "path": p_str,
                    "excluded_sheets": excluded_sheets,
                    "excluded_dirops": e.view_only_dirops,
                    "reason": "partially cherry-picked by sheets",
                }));
            }
        } else if !selected_file_ids.contains(&e.file_id) {
            excluded_edits.push(json!({
                "file_id": e.file_id,
                "path": p_str,
                "change_kind": e.change_kind,
                "excluded_sheets": e.view_only_sheets,
                "excluded_hunks": e.unapplied_hunks.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
                "reason": "not selected in apply request",
            }));
        }
    }

    let dependencies = json!({
        "selected_files": selected_file_ids.iter().copied().collect::<Vec<_>>(),
        "selected_sheets_by_file": sheet_selections.iter().map(|(k, v)| (k.to_string(), v.iter().copied().collect::<Vec<_>>())).collect::<BTreeMap<String, Vec<SheetId>>>(),
        "dir_ops_added": planned.dirops.iter().map(|d| d.id).collect::<Vec<_>>(),
        "parent_closure_verified": true,
    });

    Ok(PreparedViewApply {
        planned,
        is_selective,
        has_subpath_selector,
        plan_token: computed_token,
        source_digest16: current_src16,
        destination_digest16: current_dst16,
        affected_paths_by_file,
        source_sheet_ids,
        resulting_diff,
        excluded_edits,
        dependencies,
        selected_file_ids,
    })
}

/// Re-verifies after long-running verification that neither source View state
/// nor affected destination `main` state drifted since `prepare_view_apply`.
pub fn verify_prepared_apply_fresh(
    store: &Store,
    meta: &ViewMeta,
    prepared: &PreparedViewApply,
) -> Result<(), RpcError> {
    let cur_src16 = compute_source_state_digest16(store.timeline(), meta.id);
    if cur_src16 != prepared.source_digest16 {
        return Err(rpc_drift(
            format!(
                "source view {:?} drifted during verification (`plan_token` is now stale); nothing was written",
                meta.name
            ),
            "source",
            &format!("vplan-{cur_src16}-{}-...", prepared.destination_digest16),
            &prepared.plan_token,
        ));
    }
    let cur_dst16 = compute_destination_state_digest16(store, &prepared.affected_paths_by_file);
    if cur_dst16 != prepared.destination_digest16 {
        return Err(rpc_drift(
            "destination `main` state drifted during verification (`plan_token` is now stale); nothing was written",
            "destination",
            &format!("vplan-{cur_src16}-{cur_dst16}-..."),
            &prepared.plan_token,
        ));
    }
    Ok(())
}

/// Materializes `main` plus `planned` writes/dirs into a clean volatile scratch
/// directory so `[verify].command` validates the **proposed integrated result**
/// rather than unfiltered View changes.
pub fn materialize_integrated_scratch(
    store: &Store,
    planned: &Planned,
) -> Result<ScratchVerifyDir, String> {
    let nonce = SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed);
    let scratch_path = store
        .sheaf_dir()
        .join("volatile")
        .join(format!("verify-apply-{}-{nonce}", std::process::id()));
    if scratch_path.exists() {
        let _ = fs::remove_dir_all(&scratch_path);
    }
    fs::create_dir_all(&scratch_path)
        .map_err(|err| format!("create scratch verify dir {}: {err}", scratch_path.display()))?;
    let guard = ScratchVerifyDir {
        path: scratch_path.clone(),
    };

    // Start from main's tracked state.
    materialize_view_tree(store, 0, &guard.path)?;
    // Ensure Git boundary in scratch never climbs out to the real repo.
    let stub = guard.path.join(".git");
    if !stub.exists() {
        let _ = fs::write(&stub, STUB_GIT_FILE_CONTENT);
    }

    let planned_blobs: BTreeMap<[u8; 32], &[u8]> = planned
        .blobs
        .iter()
        .map(|(h, b)| (*h, b.as_slice()))
        .collect();

    for step in &planned.plan.writes {
        let target = sheaf_core::path_policy::join_rel_path(&guard.path, &step.path);
        if target.exists() || target.symlink_metadata().is_ok() {
            let _ = fs::remove_file(&target);
        }
        if let Some(ref img) = step.write {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent)
                    .map_err(|err| format!("create parent {}: {err}", parent.display()))?;
            }
            let bytes = if let Some(&b) = planned_blobs.get(&img.blob) {
                b.to_vec()
            } else {
                store
                    .blobs()
                    .blob(&img.blob)
                    .map_err(|err| format!("resolve planned blob {}: {err}", step.path.as_str()))?
                    .into_owned()
            };
            match img.kind {
                ContentKind::Symlink => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::ffi::OsStrExt;
                        let link_target = std::ffi::OsStr::from_bytes(&bytes);
                        symlink(link_target, &target).map_err(|err| {
                            format!("create scratch symlink {}: {err}", target.display())
                        })?;
                    }
                    #[cfg(windows)]
                    {
                        return Err("symlink scratch verification unsupported on Windows".to_owned());
                    }
                }
                _ => {
                    fs::write(&target, &bytes).map_err(|err| {
                        format!("write scratch {}: {err}", target.display())
                    })?;
                    #[cfg(unix)]
                    {
                        let perms = fs::Permissions::from_mode(img.mode & 0o7777);
                        let _ = fs::set_permissions(&target, perms);
                    }
                }
            }
        }
    }

    for dstep in &planned.plan.dirs {
        let target = sheaf_core::path_policy::join_rel_path(&guard.path, &dstep.path);
        if dstep.create {
            fs::create_dir_all(&target)
                .map_err(|err| format!("create scratch dir {}: {err}", target.display()))?;
        } else {
            let _ = fs::remove_dir(&target);
        }
    }

    Ok(guard)
}

// ---------------------------------------------------------------------------
// P7: In-Place View Refresh (`sheaf view refresh`)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum RefreshEntryState {
    Dir,
    File {
        is_symlink: bool,
        bytes: Vec<u8>,
        mode: u32,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PathChoice {
    FromMain,
    KeepView,
}

fn collect_timeline_entry_states(
    tl: &Timeline,
    blobs: &dyn BlobSource,
    paths: &sheaf_core::pathmap::PathState,
    masks: &BTreeMap<FileId, Mask>,
) -> Result<BTreeMap<RelPath, RefreshEntryState>, String> {
    let mut out = BTreeMap::new();
    for (fid, entry) in paths.iter() {
        if entry.entry == EntryKind::Dir {
            out.insert(entry.path.clone(), RefreshEntryState::Dir);
            continue;
        }
        let mask = masks.get(&fid).cloned().unwrap_or_default();
        if mask.is_empty() || tl.file_dag(fid).is_none() {
            continue;
        }
        let resolved = tl
            .resolve_mask(fid, &mask, blobs)
            .map_err(|err| format!("cannot project {}: {err}", entry.path.as_str()))?;
        let is_symlink = resolved.kind == ContentKind::Symlink;
        let mode = if is_symlink {
            0
        } else {
            resolved.mode.unwrap_or(0o644) & 0o7777
        };
        out.insert(
            entry.path.clone(),
            RefreshEntryState::File {
                is_symlink,
                bytes: resolved.bytes,
                mode,
            },
        );
    }
    Ok(out)
}

fn resolve_base_snapshot_for_refresh(
    store: &Store,
    meta: &ViewMeta,
    base_lsn: Lsn,
) -> Result<(sheaf_core::pathmap::PathState, BTreeMap<RelPath, RefreshEntryState>), String> {
    let tl = store.timeline();
    let base_dir = tl
        .dir_mask_at(0, base_lsn)
        .map_err(|err| format!("cannot resolve base dir at LSN {base_lsn}: {err}"))?;
    let base_paths = tl
        .dir_log()
        .path_state(&base_dir)
        .map_err(|err| format!("invalid base path state at LSN {base_lsn}: {err}"))?;
    let mut base_masks = BTreeMap::new();
    let mut expired_err: Option<String> = None;

    for (fid, entry) in base_paths.iter() {
        if entry.entry != EntryKind::File {
            continue;
        }
        match tl.mask_at(0, fid, base_lsn) {
            Ok(mask) => {
                if !mask.is_empty() {
                    base_masks.insert(fid, mask);
                }
            }
            Err(TimelineError::ExpiredReference { .. }) => {
                expired_err = Some(format!(
                    "cannot refresh view {:?}: base LSN {base_lsn} was expired by a history rewrite",
                    meta.name
                ));
                break;
            }
            Err(err) => {
                return Err(format!(
                    "cannot resolve base mask for {} at LSN {base_lsn}: {err}",
                    entry.path.as_str()
                ));
            }
        }
    }

    if let Some(err_msg) = expired_err {
        if let Some(branch_name) = tl
            .view_annotation(meta.id)
            .and_then(|ann| ann.metadata.get("from_branch"))
        {
            if let Some(branch) = tl.branches().get(branch_name) {
                if branch.at == base_lsn {
                    let b_paths = tl
                        .dir_log()
                        .path_state(&branch.dir)
                        .map_err(|err| format!("invalid branch base path state: {err}"))?;
                    let states =
                        collect_timeline_entry_states(tl, store.blobs(), &b_paths, &branch.masks)?;
                    return Ok((b_paths, states));
                }
            }
        }
        return Err(err_msg);
    }

    let states = collect_timeline_entry_states(tl, store.blobs(), &base_paths, &base_masks)?;
    Ok((base_paths, states))
}

fn build_effective_view_state(
    view_tl_state: &BTreeMap<RelPath, RefreshEntryState>,
    disk_files: &BTreeMap<RelPath, (Vec<u8>, bool, u32)>,
) -> BTreeMap<RelPath, RefreshEntryState> {
    let mut effective = BTreeMap::new();
    for (rel, tl_entry) in view_tl_state {
        match tl_entry {
            RefreshEntryState::Dir => {
                if !disk_files.contains_key(rel) {
                    effective.insert(rel.clone(), RefreshEntryState::Dir);
                }
            }
            RefreshEntryState::File {
                is_symlink: tl_sym,
                bytes: tl_bytes,
                mode: tl_mode,
            } => {
                if let Some((d_bytes, d_sym, d_mode)) = disk_files.get(rel) {
                    let matches_tl = tl_bytes == d_bytes
                        && *tl_sym == *d_sym
                        && (*tl_sym || (*tl_mode & 0o111) == (*d_mode & 0o111));
                    if matches_tl {
                        effective.insert(rel.clone(), tl_entry.clone());
                    } else {
                        let mode = if *d_sym { 0 } else { *d_mode & 0o7777 };
                        effective.insert(
                            rel.clone(),
                            RefreshEntryState::File {
                                is_symlink: *d_sym,
                                bytes: d_bytes.clone(),
                                mode,
                            },
                        );
                    }
                }
            }
        }
    }
    for (rel, (d_bytes, d_sym, d_mode)) in disk_files {
        if !effective.contains_key(rel) {
            let mode = if *d_sym { 0 } else { *d_mode & 0o7777 };
            effective.insert(
                rel.clone(),
                RefreshEntryState::File {
                    is_symlink: *d_sym,
                    bytes: d_bytes.clone(),
                    mode,
                },
            );
        }
    }
    effective
}

fn is_dir_empty(path: &Path) -> Result<bool, String> {
    let mut rd = fs::read_dir(path)
        .map_err(|err| format!("read dir {}: {err}", path.display()))?;
    Ok(rd.next().is_none())
}

fn remove_view_entry_and_prune_dirs(
    view_root: &Path,
    rel: &RelPath,
    tracked_dirs_after: &BTreeSet<RelPath>,
) -> Result<(), String> {
    let dst = sheaf_core::path_policy::join_rel_path(view_root, rel);
    match fs::symlink_metadata(&dst) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(format!("stat {}: {err}", dst.display())),
        Ok(meta) if meta.is_dir() => {
            if is_dir_empty(&dst)? {
                fs::remove_dir(&dst)
                    .map_err(|err| format!("remove dir {}: {err}", dst.display()))?;
            }
        }
        Ok(_) => {
            fs::remove_file(&dst)
                .map_err(|err| format!("remove {}: {err}", dst.display()))?;
        }
    }

    let mut cur = dst.parent();
    while let Some(dir) = cur {
        if dir == view_root || !dir.starts_with(view_root) {
            break;
        }
        if let Ok(rel_dir) = dir.strip_prefix(view_root) {
            if let Ok(rel_path) = sheaf_core::path_policy::normalize_native_rel_path(rel_dir) {
                if tracked_dirs_after.contains(&rel_path) {
                    break;
                }
            }
        }
        if is_dir_empty(dir)? {
            fs::remove_dir(dir)
                .map_err(|err| format!("prune empty dir {}: {err}", dir.display()))?;
            cur = dir.parent();
        } else {
            break;
        }
    }
    Ok(())
}

/// Refreshes an existing overlay View in-place against `main` (View 0) using a
/// three-way comparison (`base` at `meta.at_lsn`, current View state including
/// unsynced disk edits, and current `main`), refusing on collisions unless
/// `keep_diverged` or `reset_paths` resolves them, and materializing only
/// changed delta paths inside `meta.root`.
pub fn refresh_view(
    store: &mut Store,
    meta: &ViewMeta,
    opts: RefreshViewOpts,
) -> Result<ViewRefreshResult, String> {
    let latest_meta = active_views(store.records())
        .get(&meta.name)
        .filter(|m| m.id == meta.id)
        .cloned()
        .unwrap_or_else(|| meta.clone());
    if latest_meta.id == 0 {
        return Err("cannot refresh main view 0".to_owned());
    }
    if !store.timeline().has_view(latest_meta.id) {
        return Err(format!("unknown view {:?} (id {})", latest_meta.name, latest_meta.id));
    }
    if !latest_meta.root.is_dir() {
        return Err(format!(
            "view directory {} is missing",
            latest_meta.root.display()
        ));
    }

    let path_policy = store.profile().paths;
    let mut reset_set = BTreeSet::new();
    for raw in &opts.reset_paths {
        let rel = RelPath::new(raw)
            .map_err(|err| format!("invalid reset path {raw:?}: {err}"))?;
        path_policy
            .validate(&rel)
            .map_err(|err| format!("invalid reset path {raw:?}: {err}"))?;
        reset_set.insert(rel);
    }

    // Read-only disk walk first so dry-run and collision refusals leave zero WAL/disk mutations.
    let mut disk_files: BTreeMap<RelPath, (Vec<u8>, bool, u32)> = BTreeMap::new();
    walk_view_dir(&latest_meta.root, Path::new(""), &mut disk_files)
        .map_err(|err| format!("scan view {}: {err}", latest_meta.name))?;

    let base_lsn = latest_meta.at_lsn;
    let target_lsn = store.timeline().last_lsn();

    let (
        base_paths,
        base_state,
        view_tl_paths,
        view_effective,
        main_paths,
        main_state,
    ) = {
        let tl = store.timeline();
        let (base_paths, base_state) =
            resolve_base_snapshot_for_refresh(store, &latest_meta, base_lsn)?;

        let view_tl_paths = tl
            .path_state(latest_meta.id)
            .map_err(|err| format!("view path state unavailable: {err}"))?;
        let view_masks = tl
            .masks(latest_meta.id)
            .map_err(|err| format!("view masks unavailable: {err}"))?;
        let view_tl_state =
            collect_timeline_entry_states(tl, store.blobs(), &view_tl_paths, view_masks)?;
        let view_effective = build_effective_view_state(&view_tl_state, &disk_files);

        let main_paths = tl
            .path_state(0)
            .map_err(|err| format!("main path state unavailable: {err}"))?;
        let main_masks = tl
            .masks(0)
            .map_err(|err| format!("main masks unavailable: {err}"))?;
        let main_state =
            collect_timeline_entry_states(tl, store.blobs(), &main_paths, main_masks)?;

        (
            base_paths,
            base_state,
            view_tl_paths,
            view_effective,
            main_paths,
            main_state,
        )
    };

    let mut all_paths: BTreeSet<RelPath> = BTreeSet::new();
    all_paths.extend(base_state.keys().cloned());
    all_paths.extend(view_effective.keys().cloned());
    all_paths.extend(main_state.keys().cloned());

    let mut path_decisions: BTreeMap<RelPath, PathChoice> = BTreeMap::new();
    let mut refreshed_set: BTreeSet<RelPath> = BTreeSet::new();
    let mut removed_set: BTreeSet<RelPath> = BTreeSet::new();
    let mut reset_result_set: BTreeSet<RelPath> = BTreeSet::new();
    let mut diverged_set: BTreeSet<RelPath> = BTreeSet::new();
    let mut kept_diverged_set: BTreeSet<RelPath> = BTreeSet::new();
    let mut preserved_view_set: BTreeSet<RelPath> = BTreeSet::new();
    let mut unchanged_count: usize = 0;

    for path in &all_paths {
        let b = base_state.get(path);
        let v = view_effective.get(path);
        let m = main_state.get(path);
        let is_reset = reset_set.iter().any(|r| path.starts_with(r));

        if is_reset {
            path_decisions.insert(path.clone(), PathChoice::FromMain);
            if v != m {
                reset_result_set.insert(path.clone());
            } else {
                unchanged_count += 1;
            }
            continue;
        }

        if v == m {
            path_decisions.insert(path.clone(), PathChoice::FromMain);
            unchanged_count += 1;
        } else if v == b {
            path_decisions.insert(path.clone(), PathChoice::FromMain);
            if m.is_some() {
                refreshed_set.insert(path.clone());
            } else {
                removed_set.insert(path.clone());
            }
        } else if m == b {
            path_decisions.insert(path.clone(), PathChoice::KeepView);
            preserved_view_set.insert(path.clone());
            unchanged_count += 1;
        } else {
            diverged_set.insert(path.clone());
            path_decisions.insert(path.clone(), PathChoice::KeepView);
            if opts.keep_diverged {
                kept_diverged_set.insert(path.clone());
            }
        }
    }

    // Cross-path FileId rename/delete collision check: a single FileId cannot
    // simultaneously stay at its View path and move to a different Main path.
    {
        let tl = store.timeline();
        let mark_diverged = |p: &RelPath,
                             path_decisions: &mut BTreeMap<RelPath, PathChoice>,
                             refreshed_set: &mut BTreeSet<RelPath>,
                             removed_set: &mut BTreeSet<RelPath>,
                             preserved_view_set: &mut BTreeSet<RelPath>,
                             diverged_set: &mut BTreeSet<RelPath>,
                             kept_diverged_set: &mut BTreeSet<RelPath>,
                             unchanged_count: &mut usize| {
            refreshed_set.remove(p);
            removed_set.remove(p);
            if preserved_view_set.remove(p) {
                *unchanged_count = unchanged_count.saturating_sub(1);
            }
            path_decisions.insert(p.clone(), PathChoice::KeepView);
            diverged_set.insert(p.clone());
            if opts.keep_diverged {
                kept_diverged_set.insert(p.clone());
            }
        };

        for fid in tl.file_ids() {
            let bp = base_paths.path_of(fid);
            let vp = view_tl_paths.path_of(fid);
            let mp = main_paths.path_of(fid);

            if let (Some(v_p), Some(m_p)) = (vp, mp) {
                if v_p != m_p {
                    let v_reset = reset_set.iter().any(|r| v_p.starts_with(r));
                    let m_reset = reset_set.iter().any(|r| m_p.starts_with(r));
                    let v_choice = path_decisions.get(v_p).copied().unwrap_or(PathChoice::KeepView);
                    let m_choice = path_decisions.get(m_p).copied().unwrap_or(PathChoice::FromMain);

                    if !(v_reset && m_reset) {
                        let view_deleted_it = view_effective.get(v_p).is_none()
                            && bp == Some(v_p)
                            && main_state.get(m_p).is_some();
                        let split_by_reset = (v_reset != m_reset)
                            && (v_choice == PathChoice::KeepView || m_choice == PathChoice::KeepView);
                        if view_deleted_it
                            || split_by_reset
                            || (!v_reset && !m_reset && (v_choice == PathChoice::KeepView || m_choice == PathChoice::KeepView))
                        {
                            let was_v_unchanged = path_decisions.get(v_p) == Some(&PathChoice::FromMain)
                                && !refreshed_set.contains(v_p)
                                && !removed_set.contains(v_p)
                                && !reset_result_set.contains(v_p)
                                && !preserved_view_set.contains(v_p)
                                && !diverged_set.contains(v_p);
                            if was_v_unchanged {
                                unchanged_count = unchanged_count.saturating_sub(1);
                            }
                            mark_diverged(
                                v_p,
                                &mut path_decisions,
                                &mut refreshed_set,
                                &mut removed_set,
                                &mut preserved_view_set,
                                &mut diverged_set,
                                &mut kept_diverged_set,
                                &mut unchanged_count,
                            );
                            mark_diverged(
                                m_p,
                                &mut path_decisions,
                                &mut refreshed_set,
                                &mut removed_set,
                                &mut preserved_view_set,
                                &mut diverged_set,
                                &mut kept_diverged_set,
                                &mut unchanged_count,
                            );
                        }
                    }
                }
            } else if let (Some(b_p), None, Some(m_p)) = (bp, vp, mp) {
                // Deleted (and already synced) in View while renamed to `m_p` in Main.
                let b_reset = reset_set.iter().any(|r| b_p.starts_with(r));
                let m_reset = reset_set.iter().any(|r| m_p.starts_with(r));
                if !b_reset && !m_reset && main_state.get(m_p).is_some() {
                    let was_b_unchanged = path_decisions.get(b_p) == Some(&PathChoice::FromMain)
                        && !refreshed_set.contains(b_p)
                        && !removed_set.contains(b_p)
                        && !reset_result_set.contains(b_p)
                        && !preserved_view_set.contains(b_p)
                        && !diverged_set.contains(b_p);
                    if was_b_unchanged {
                        unchanged_count = unchanged_count.saturating_sub(1);
                    }
                    mark_diverged(
                        b_p,
                        &mut path_decisions,
                        &mut refreshed_set,
                        &mut removed_set,
                        &mut preserved_view_set,
                        &mut diverged_set,
                        &mut kept_diverged_set,
                        &mut unchanged_count,
                    );
                    mark_diverged(
                        m_p,
                        &mut path_decisions,
                        &mut refreshed_set,
                        &mut removed_set,
                        &mut preserved_view_set,
                        &mut diverged_set,
                        &mut kept_diverged_set,
                        &mut unchanged_count,
                    );
                }
            }
        }
    }

    // Cross-path File-vs-Ancestor structural conflict check between FromMain and KeepView.
    let proposed_paths: Vec<RelPath> = all_paths
        .iter()
        .filter(|p| {
            let choice = path_decisions.get(*p).copied().unwrap_or(PathChoice::FromMain);
            let entry = match choice {
                PathChoice::FromMain => main_state.get(*p),
                PathChoice::KeepView => view_effective.get(*p),
            };
            entry.is_some()
        })
        .cloned()
        .collect();
    let proposed_set: BTreeMap<RelPath, (&RefreshEntryState, PathChoice)> = proposed_paths
        .iter()
        .filter_map(|p| {
            let choice = path_decisions.get(p).copied().unwrap_or(PathChoice::FromMain);
            let entry = match choice {
                PathChoice::FromMain => main_state.get(p),
                PathChoice::KeepView => view_effective.get(p),
            }?;
            Some((p.clone(), (entry, choice)))
        })
        .collect();

    let mut ancestor_conflicts: Vec<(RelPath, RelPath)> = Vec::new();
    for path in &proposed_paths {
        let s = path.as_str();
        let mut idx = 0;
        while let Some(slash) = s[idx..].find('/') {
            let prefix_str = &s[..idx + slash];
            if let Ok(anc) = RelPath::new(prefix_str) {
                if let Some((RefreshEntryState::File { .. }, _)) = proposed_set.get(&anc) {
                    ancestor_conflicts.push((anc, path.clone()));
                }
            }
            idx += slash + 1;
        }
    }
    for (anc, desc) in ancestor_conflicts {
        let anc_reset = reset_set.iter().any(|r| anc.starts_with(r));
        if !anc_reset {
            for conflict_p in [&anc, &desc] {
                refreshed_set.remove(conflict_p);
                removed_set.remove(conflict_p);
                reset_result_set.remove(conflict_p);
                if preserved_view_set.remove(conflict_p) {
                    unchanged_count = unchanged_count.saturating_sub(1);
                }
                path_decisions.insert(conflict_p.clone(), PathChoice::KeepView);
                diverged_set.insert(conflict_p.clone());
                if opts.keep_diverged {
                    kept_diverged_set.insert(conflict_p.clone());
                }
            }
        }
    }

    let aborted = !opts.keep_diverged && !diverged_set.is_empty();

    let to_sorted_vec = |set: &BTreeSet<RelPath>| -> Vec<String> {
        set.iter().map(|p| p.as_str().to_owned()).collect()
    };

    let store_root_str = store.root().display().to_string();
    let build_result = |synced_commits: usize| -> ViewRefreshResult {
        let mut extra = BTreeMap::new();
        extra.insert("aborted".to_owned(), json!(aborted));
        extra.insert("diverged".to_owned(), json!(to_sorted_vec(&diverged_set)));
        extra.insert("from_lsn".to_owned(), json!(base_lsn));
        extra.insert("target_lsn".to_owned(), json!(target_lsn));
        extra.insert("synced_commits".to_owned(), json!(synced_commits));
        extra.insert(
            "preserved_view_paths".to_owned(),
            json!(to_sorted_vec(&preserved_view_set)),
        );
        ViewRefreshResult {
            root: store_root_str.clone(),
            action: Some("refresh".to_owned()),
            name: latest_meta.name.clone(),
            view_id: latest_meta.id,
            dry_run: opts.dry_run,
            refreshed_paths: to_sorted_vec(&refreshed_set),
            removed_paths: to_sorted_vec(&removed_set),
            reset_paths: to_sorted_vec(&reset_result_set),
            kept_diverged_paths: if aborted {
                Vec::new()
            } else {
                to_sorted_vec(&kept_diverged_set)
            },
            unchanged_count,
            extra,
        }
    };

    if opts.dry_run || aborted {
        return Ok(build_result(0));
    }

    // 1. Capture any unsynced View disk edits into View history before rewriting masks.
    let actor_name = opts.actor.as_deref().unwrap_or("human");
    let synced_commits = sync_view(store, &latest_meta, actor_name)?;
    let post_sync_meta = active_views(store.records())
        .get(&latest_meta.name)
        .filter(|m| m.id == latest_meta.id)
        .cloned()
        .unwrap_or_else(|| latest_meta.clone());

    // 2. Compute exact post-sync WAL MaskTransitions & DirMaskTransition.
    let batch = {
        let tl = store.timeline();
        let view_dir = tl
            .dir_mask(post_sync_meta.id)
            .map_err(|err| format!("view dir mask unavailable: {err}"))?;
        let view_paths = tl
            .path_state(post_sync_meta.id)
            .map_err(|err| format!("view path state unavailable: {err}"))?;
        let view_masks = tl
            .masks(post_sync_meta.id)
            .map_err(|err| format!("view masks unavailable: {err}"))?;
        let main_dir = tl
            .dir_mask(0)
            .map_err(|err| format!("main dir mask unavailable: {err}"))?;
        let main_paths_now = tl
            .path_state(0)
            .map_err(|err| format!("main path state unavailable: {err}"))?;
        let main_masks = tl
            .masks(0)
            .map_err(|err| format!("main masks unavailable: {err}"))?;

        let mut all_fids: BTreeSet<FileId> = tl.file_ids().collect();
        all_fids.extend(view_masks.keys().copied());
        all_fids.extend(main_masks.keys().copied());

        let mut target_dir = Mask::new();
        let mut target_masks: BTreeMap<FileId, Mask> = BTreeMap::new();

        for &fid in &all_fids {
            let vp = view_paths.path_of(fid);
            let mp = main_paths_now.path_of(fid);
            let take_main = match (vp, mp) {
                (Some(v_p), Some(m_p)) if v_p == m_p => {
                    path_decisions.get(v_p).copied().unwrap_or(PathChoice::FromMain)
                        == PathChoice::FromMain
                }
                (Some(v_p), Some(m_p)) => {
                    let v_choice = path_decisions.get(v_p).copied().unwrap_or(PathChoice::KeepView);
                    let m_choice = path_decisions.get(m_p).copied().unwrap_or(PathChoice::FromMain);
                    match (v_choice, m_choice) {
                        (PathChoice::FromMain, PathChoice::FromMain) => true,
                        (PathChoice::KeepView, PathChoice::KeepView) => false,
                        (PathChoice::KeepView, PathChoice::FromMain) => {
                            reset_set.iter().any(|r| m_p.starts_with(r) || v_p.starts_with(r))
                        }
                        (PathChoice::FromMain, PathChoice::KeepView) => false,
                    }
                }
                (None, Some(m_p)) => {
                    path_decisions.get(m_p).copied().unwrap_or(PathChoice::FromMain)
                        == PathChoice::FromMain
                }
                (Some(v_p), None) => {
                    path_decisions.get(v_p).copied().unwrap_or(PathChoice::KeepView)
                        == PathChoice::FromMain
                }
                (None, None) => false,
            };

            let src_dir = if take_main { &main_dir } else { &view_dir };
            for op in tl.dir_log().ops_for(fid) {
                if src_dir.contains(op.id) {
                    target_dir.insert(op.id);
                }
            }
            let src_mask = if take_main {
                main_masks.get(&fid)
            } else {
                view_masks.get(&fid)
            };
            if let Some(mask) = src_mask {
                if !mask.is_empty() {
                    target_masks.insert(fid, mask.clone());
                }
            }
        }

        let _ = tl
            .dir_log()
            .path_state(&target_dir)
            .map_err(|err| format!("refresh produced invalid dir state: {err}"))?;
        let hazards = check_transition(tl.dir_log(), &view_dir, &target_dir, &BTreeSet::new());
        if !hazards.is_empty() {
            return Err(format!(
                "refresh dir transition blocked by path hazards: {hazards:?}"
            ));
        }

        let refresh_lsn = store.next_lsn();
        let mut batch = Vec::new();
        if target_dir != view_dir {
            let dir_on = target_dir.difference(&view_dir);
            let dir_off = view_dir.difference(&target_dir);
            if !dir_on.is_empty() || !dir_off.is_empty() {
                batch.push(Record::DirMaskTransition {
                    view: post_sync_meta.id,
                    on: dir_on,
                    off: dir_off,
                    txn: Some(refresh_lsn),
                });
            }
        }
        for fid in all_fids {
            let cur = view_masks.get(&fid).cloned().unwrap_or_default();
            let want = target_masks.get(&fid).cloned().unwrap_or_default();
            if cur != want {
                let on = want.difference(&cur);
                let off = cur.difference(&want);
                if !on.is_empty() || !off.is_empty() {
                    batch.push(Record::MaskTransition {
                        view: post_sync_meta.id,
                        file: fid,
                        on,
                        off,
                        txn: Some(refresh_lsn),
                    });
                }
            }
        }

        if !batch.is_empty() || base_lsn != target_lsn || synced_commits > 0 {
            let mut updated_meta = post_sync_meta.clone();
            updated_meta.at_lsn = target_lsn;
            updated_meta.last_activity_ns = now_ns();
            if !updated_meta.is_legacy_unowned {
                batch.push(Record::ViewMeta(updated_meta.to_record()));
            }
            if base_lsn != target_lsn {
                let mut ann_meta = BTreeMap::new();
                ann_meta.insert("at_lsn".to_owned(), target_lsn.to_string());
                batch.push(Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::View(post_sync_meta.id),
                    external_ref: None,
                    metadata: ann_meta,
                }));
            }
        }
        batch
    };

    if !batch.is_empty() {
        store
            .publish_metadata_batch(&batch)
            .map_err(|err| format!("failed to publish refresh metadata batch: {err}"))?;
    }

    // 3. Apply delta-only filesystem updates inside `<view.root>`.
    let tracked_dirs_after: BTreeSet<RelPath> = store
        .timeline()
        .path_state(post_sync_meta.id)
        .map_err(|err| format!("view path state after refresh unavailable: {err}"))?
        .iter()
        .filter(|(_, e)| e.entry == EntryKind::Dir)
        .map(|(_, e)| e.path.clone())
        .collect();

    let mut disk_delete_paths: Vec<RelPath> = removed_set.iter().cloned().collect();
    let mut disk_write_paths: Vec<RelPath> = refreshed_set.iter().cloned().collect();
    for rel in &reset_result_set {
        if main_state.contains_key(rel) {
            disk_write_paths.push(rel.clone());
        } else {
            disk_delete_paths.push(rel.clone());
        }
    }

    // Delete deepest paths first, pruning newly empty non-tracked dirs.
    disk_delete_paths.sort_by(|a, b| {
        let a_depth = a.as_str().bytes().filter(|&c| c == b'/').count();
        let b_depth = b.as_str().bytes().filter(|&c| c == b'/').count();
        b_depth
            .cmp(&a_depth)
            .then_with(|| b.as_str().cmp(a.as_str()))
    });
    for rel in &disk_delete_paths {
        remove_view_entry_and_prune_dirs(&post_sync_meta.root, rel, &tracked_dirs_after)?;
    }

    // Create/replace tracked directories first, then regular files and symlinks.
    disk_write_paths.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    for rel in &disk_write_paths {
        if matches!(main_state.get(rel), Some(RefreshEntryState::Dir)) {
            let dst = sheaf_core::path_policy::join_rel_path(&post_sync_meta.root, rel);
            if let Ok(meta) = fs::symlink_metadata(&dst) {
                if !meta.is_dir() {
                    fs::remove_file(&dst)
                        .map_err(|err| format!("remove file blocking dir {}: {err}", dst.display()))?;
                }
            }
            fs::create_dir_all(&dst)
                .map_err(|err| format!("create dir {}: {err}", dst.display()))?;
        }
    }

    for rel in &disk_write_paths {
        if matches!(main_state.get(rel), Some(RefreshEntryState::File { .. })) {
            let tl = store.timeline();
            let fid = main_paths
                .owner(rel)
                .ok_or_else(|| format!("missing main owner for {}", rel.as_str()))?;
            let mask = tl
                .mask(0, fid)
                .map_err(|err| format!("main mask unavailable for {}: {err}", rel.as_str()))?;
            let resolved = tl
                .resolve_mask(fid, &mask, store.blobs())
                .map_err(|err| format!("project {}: {err}", rel.as_str()))?;
            write_resolved_entry_to_view(store.root(), &post_sync_meta.root, rel, &resolved)?;
        }
    }

    Ok(build_result(synced_commits))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use sheaf_core::txn::{DirPlan, TxnKind, TxnPlan};
    use sheaf_store::fs::RealFs;
    use tempfile::TempDir;

    fn rel(s: &str) -> RelPath {
        RelPath::new(s).expect("valid RelPath")
    }

    fn init_test_store() -> (TempDir, Store, ActorId) {
        let dir = TempDir::new().expect("tempdir");
        let mut store = Store::init(Arc::new(RealFs), dir.path()).expect("init store");
        let actor = store.intern_actor("human/test").expect("intern actor");
        (dir, store, actor)
    }

    fn commit_file(store: &mut Store, actor: ActorId, path: &str, content: &[u8]) -> Lsn {
        commit_file_with_mode(store, actor, path, content, 0o644)
    }

    fn commit_file_with_mode(
        store: &mut Store,
        actor: ActorId,
        path: &str,
        content: &[u8],
        mode: u32,
    ) -> Lsn {
        let rp = rel(path);
        let full = sheaf_core::path_policy::join_rel_path(store.root(), &rp);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::write(&full, content).expect("write worktree file");
        #[cfg(unix)]
        fs::set_permissions(&full, fs::Permissions::from_mode(mode)).expect("chmod");
        let ctx = store.plan_ctx().with_timestamp(now_ns());
        let planned = store
            .timeline()
            .plan_capture(0, &rp, content, false, mode, actor, None, None, &ctx)
            .expect("plan capture");
        store.commit(planned).expect("commit capture");
        store.timeline().last_lsn()
    }

    fn commit_unlink(store: &mut Store, path: &str) -> Lsn {
        let rp = rel(path);
        let full = sheaf_core::path_policy::join_rel_path(store.root(), &rp);
        let _ = fs::remove_file(&full);
        let ctx = store.plan_ctx().with_timestamp(now_ns());
        let planned = store
            .timeline()
            .plan_unlink(0, &rp, &ctx)
            .expect("plan unlink");
        store.commit(planned).expect("commit unlink");
        store.timeline().last_lsn()
    }

    fn commit_move(store: &mut Store, from: &str, to: &str) -> Lsn {
        let from_rp = rel(from);
        let to_rp = rel(to);
        let from_full = sheaf_core::path_policy::join_rel_path(store.root(), &from_rp);
        let to_full = sheaf_core::path_policy::join_rel_path(store.root(), &to_rp);
        if let Some(parent) = to_full.parent() {
            fs::create_dir_all(parent).expect("create parent");
        }
        fs::rename(&from_full, &to_full).expect("rename file");
        let ctx = store.plan_ctx().with_timestamp(now_ns());
        let planned = store
            .timeline()
            .plan_move(0, &from_rp, &to_rp, &ctx)
            .expect("plan move");
        store.commit(planned).expect("commit move");
        store.timeline().last_lsn()
    }

    fn commit_tracked_dir(store: &mut Store, path: &str) -> Lsn {
        let rp = rel(path);
        let full = sheaf_core::path_policy::join_rel_path(store.root(), &rp);
        fs::create_dir_all(&full).expect("create tracked dir");
        let txn = store.next_lsn();
        let dir_mask = store.timeline().dir_mask(0).expect("dir mask");
        let file = store.timeline().last_file_id() + 1;
        let op = store
            .timeline()
            .dir_log()
            .link(txn + 1, file, rp, EntryKind::Dir, &dir_mask)
            .expect("link dir");
        let planned = Planned {
            plan: TxnPlan {
                id: txn,
                kind: TxnKind::Capture,
                view: 0,
                files: Vec::new(),
                dir: DirPlan {
                    off: Vec::new(),
                    on: vec![op.id],
                },
                writes: Vec::new(),
                dirs: Vec::new(),
            },
            sheets: Vec::new(),
            dirops: vec![op],
            blobs: Vec::new(),
            cascade: None,
            session: None,
            compact: None,
            regenesis: None,
        };
        store.commit(planned).expect("commit dir");
        store.timeline().last_lsn()
    }

    fn commit_unlink_dir(store: &mut Store, path: &str) -> Lsn {
        let rp = rel(path);
        let full = sheaf_core::path_policy::join_rel_path(store.root(), &rp);
        let _ = fs::remove_dir(&full);
        let txn = store.next_lsn();
        let dir_mask = store.timeline().dir_mask(0).expect("dir mask");
        let fid = store
            .timeline()
            .path_state(0)
            .expect("path state")
            .owner(&rp)
            .expect("dir owner");
        let op = store
            .timeline()
            .dir_log()
            .unlink(txn + 1, fid, &dir_mask)
            .expect("unlink dir");
        let planned = Planned {
            plan: TxnPlan {
                id: txn,
                kind: TxnKind::Capture,
                view: 0,
                files: Vec::new(),
                dir: DirPlan {
                    off: Vec::new(),
                    on: vec![op.id],
                },
                writes: Vec::new(),
                dirs: Vec::new(),
            },
            sheets: Vec::new(),
            dirops: vec![op],
            blobs: Vec::new(),
            cascade: None,
            session: None,
            compact: None,
            regenesis: None,
        };
        store.commit(planned).expect("commit unlink dir");
        store.timeline().last_lsn()
    }

    #[test]
    fn spawn_view_from_branch_and_historical_refs() {
        use std::sync::Arc;

        let (dir, mut store, actor) = init_test_store();
        let _lsn1 = commit_file(&mut store, actor, "a.txt", b"a-v1\n");
        let branch_lsn = commit_file(&mut store, actor, "b.txt", b"b-v1\n");
        store
            .create_branch(0, "feat-base", None)
            .expect("create branch");

        // Advance main past the branch: modify a.txt, delete b.txt, add c.txt.
        commit_file(&mut store, actor, "a.txt", b"a-v2\n");
        commit_unlink(&mut store, "b.txt");
        let _latest = commit_file(&mut store, actor, "c.txt", b"c-v1\n");

        // Invalid ref fails cleanly without creating view directory or advancing WAL.
        let lsn_before_err = store.next_lsn();
        let records_before_err = store.records().len();
        let err = spawn_view(
            &mut store,
            "bad-view",
            SpawnViewOpts {
                no_git_worktree: true,
                from: Some(json!("branch:missing")),
                ..Default::default()
            },
        )
        .expect_err("unknown branch must fail");
        assert!(err.contains("missing"), "unexpected err: {err}");
        assert_eq!(store.next_lsn(), lsn_before_err);
        assert_eq!(store.records().len(), records_before_err);
        assert!(!resolve_view_root(
            store.root(),
            &store.config().views.root,
            "bad-view"
        )
        .exists());

        // Spawn from `branch:feat-base` — main must stay untouched, View gets exact branch tree.
        let meta_branch = spawn_view(
            &mut store,
            "from-branch",
            SpawnViewOpts {
                no_git_worktree: true,
                from: Some(json!("branch:feat-base")),
                ..Default::default()
            },
        )
        .expect("spawn from branch");
        assert_eq!(meta_branch.at_lsn, branch_lsn);
        assert_eq!(fs::read(meta_branch.root.join("a.txt")).unwrap(), b"a-v1\n");
        assert_eq!(fs::read(meta_branch.root.join("b.txt")).unwrap(), b"b-v1\n");
        assert!(!meta_branch.root.join("c.txt").exists());
        assert_eq!(fs::read(store.root().join("a.txt")).unwrap(), b"a-v2\n");
        assert!(!store.root().join("b.txt").exists());
        assert_eq!(fs::read(store.root().join("c.txt")).unwrap(), b"c-v1\n");

        let ann = store
            .timeline()
            .view_annotation(meta_branch.id)
            .expect("view annotation");
        assert_eq!(
            ann.metadata.get("from_ref").map(String::as_str),
            Some("branch:feat-base")
        );
        assert_eq!(
            ann.metadata.get("from_branch").map(String::as_str),
            Some("feat-base")
        );

        // Surviving BranchDelete and Store::open reopen proves independence from live Branch map.
        store.delete_branch("feat-base").expect("delete branch");
        drop(store);
        let mut reopened = Store::open(Arc::new(RealFs), dir.path()).expect("reopen store");
        let reopened_meta = active_views(reopened.records())
            .get("from-branch")
            .cloned()
            .expect("from-branch active");
        assert_eq!(reopened_meta.at_lsn, branch_lsn);
        assert_eq!(
            reopened
                .timeline()
                .path_state(reopened_meta.id)
                .unwrap()
                .paths()
                .map(|(p, _)| p.as_str().to_owned())
                .collect::<Vec<_>>(),
            vec!["a.txt".to_owned(), "b.txt".to_owned()]
        );

        // Spawn from numeric LSN (`@~N` / explicit LSN).
        let meta_lsn = spawn_view(
            &mut reopened,
            "from-lsn",
            SpawnViewOpts {
                no_git_worktree: true,
                from: Some(json!(branch_lsn)),
                ..Default::default()
            },
        )
        .expect("spawn from numeric lsn");
        assert_eq!(meta_lsn.at_lsn, branch_lsn);
        assert_eq!(fs::read(meta_lsn.root.join("a.txt")).unwrap(), b"a-v1\n");
        assert_eq!(fs::read(meta_lsn.root.join("b.txt")).unwrap(), b"b-v1\n");
        assert!(!meta_lsn.root.join("c.txt").exists());

        // Spawn from relative `@~2` (2 transactions back from c.txt -> b.txt -> a-v2 -> right at a-v2? Let's verify exact @~3).
        let meta_rel = spawn_view(
            &mut reopened,
            "from-rel",
            SpawnViewOpts {
                no_git_worktree: true,
                from: Some(json!("@~3")),
                ..Default::default()
            },
        )
        .expect("spawn from @~3");
        assert_eq!(fs::read(meta_rel.root.join("a.txt")).unwrap(), b"a-v1\n");
        assert_eq!(fs::read(meta_rel.root.join("b.txt")).unwrap(), b"b-v1\n");
        assert!(!meta_rel.root.join("c.txt").exists());
        let rel_ann = reopened
            .timeline()
            .view_annotation(meta_rel.id)
            .expect("rel annotation");
        assert_eq!(
            rel_ann.metadata.get("from_ref").map(String::as_str),
            Some("@~3")
        );
        assert!(!rel_ann.metadata.contains_key("from_branch"));
    }

    #[test]
    fn refresh_view_clean_fast_forward_preserves_local_edits_and_inodes() {
        use std::sync::Arc;

        let (dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "shared.txt", b"shared-v1\n");
        commit_file(&mut store, actor, "view_only_mod.txt", b"vo-v1\n");
        commit_file(&mut store, actor, "to_delete.txt", b"bye\n");
        commit_file(&mut store, actor, "sub/nested.txt", b"nested\n");
        commit_tracked_dir(&mut store, "empty_old");

        let meta = spawn_view(
            &mut store,
            "worker",
            SpawnViewOpts {
                no_git_worktree: true,
                ..Default::default()
            },
        )
        .expect("spawn view");

        #[cfg(unix)]
        let (root_ino_before, git_ino_before, view_mod_ino_before) = {
            use std::os::unix::fs::MetadataExt;
            (
                fs::metadata(&meta.root).unwrap().ino(),
                fs::metadata(meta.root.join(".git")).unwrap().ino(),
                fs::metadata(meta.root.join("view_only_mod.txt")).unwrap().ino(),
            )
        };

        // Edit in View (both modified tracked file and brand new local file; leave shared/to_delete untouched).
        fs::write(meta.root.join("view_only_mod.txt"), b"vo-local\n").unwrap();
        fs::write(meta.root.join("local_only.txt"), b"local\n").unwrap();

        // Advance main: modify shared.txt, chmod script.sh, create new_dir/added.txt,
        // create empty_new dir, delete to_delete.txt, delete sub/nested.txt, delete empty_old.
        commit_file(&mut store, actor, "shared.txt", b"shared-v2\n");
        commit_file_with_mode(&mut store, actor, "script.sh", b"#!/bin/sh\n", 0o755);
        commit_file(&mut store, actor, "new_dir/added.txt", b"added\n");
        commit_tracked_dir(&mut store, "empty_new");
        commit_unlink(&mut store, "to_delete.txt");
        commit_unlink(&mut store, "sub/nested.txt");
        commit_unlink_dir(&mut store, "empty_old");
        let main_lsn = store.timeline().last_lsn();

        // Dry-run preview must not mutate WAL or disk.
        let lsn_before = store.next_lsn();
        let dry = refresh_view(
            &mut store,
            &meta,
            RefreshViewOpts {
                dry_run: true,
                ..Default::default()
            },
        )
        .expect("dry-run refresh");
        assert!(dry.dry_run);
        assert_eq!(dry.extra.get("aborted"), Some(&json!(false)));
        assert_eq!(
            dry.refreshed_paths,
            vec!["empty_new", "new_dir/added.txt", "script.sh", "shared.txt"]
        );
        assert_eq!(
            dry.removed_paths,
            vec!["empty_old", "sub/nested.txt", "to_delete.txt"]
        );
        assert_eq!(store.next_lsn(), lsn_before);
        assert_eq!(fs::read(meta.root.join("shared.txt")).unwrap(), b"shared-v1\n");

        // Execute real in-place refresh.
        let res = refresh_view(&mut store, &meta, RefreshViewOpts::default()).expect("refresh");
        assert!(!res.dry_run);
        assert_eq!(res.extra.get("aborted"), Some(&json!(false)));
        assert_eq!(
            res.refreshed_paths,
            vec!["empty_new", "new_dir/added.txt", "script.sh", "shared.txt"]
        );
        assert_eq!(
            res.removed_paths,
            vec!["empty_old", "sub/nested.txt", "to_delete.txt"]
        );
        assert!(res.reset_paths.is_empty());
        assert!(res.kept_diverged_paths.is_empty());

        // Verify disk tree matches updated main + preserved View edits.
        assert_eq!(fs::read(meta.root.join("shared.txt")).unwrap(), b"shared-v2\n");
        assert_eq!(fs::read(meta.root.join("new_dir/added.txt")).unwrap(), b"added\n");
        assert!(meta.root.join("empty_new").is_dir());
        assert!(!meta.root.join("to_delete.txt").exists());
        assert!(!meta.root.join("sub").exists()); // empty parent pruned!
        assert!(!meta.root.join("empty_old").exists());
        assert_eq!(fs::read(meta.root.join("view_only_mod.txt")).unwrap(), b"vo-local\n");
        assert_eq!(fs::read(meta.root.join("local_only.txt")).unwrap(), b"local\n");
        assert_eq!(
            fs::read_to_string(meta.root.join(".git")).unwrap(),
            STUB_GIT_FILE_CONTENT
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let script_mode = fs::metadata(meta.root.join("script.sh")).unwrap().permissions().mode() & 0o777;
            assert_eq!(script_mode, 0o755);
            // View root inode, .git boundary inode, and untouched local file inode are preserved in-place.
            assert_eq!(fs::metadata(&meta.root).unwrap().ino(), root_ino_before);
            assert_eq!(fs::metadata(meta.root.join(".git")).unwrap().ino(), git_ino_before);
            assert_eq!(
                fs::metadata(meta.root.join("view_only_mod.txt")).unwrap().ino(),
                view_mod_ino_before
            );
        }

        // Verify updated `at_lsn` persists across Store::open reopen.
        drop(store);
        let reopened = Store::open(Arc::new(RealFs), dir.path()).expect("reopen");
        let reopened_meta = active_views(reopened.records())
            .get("worker")
            .cloned()
            .expect("worker active");
        assert_eq!(reopened_meta.at_lsn, main_lsn);
        assert_eq!(
            reopened
                .timeline()
                .path_state(reopened_meta.id)
                .unwrap()
                .owner(&rel("local_only.txt"))
                .is_some(),
            true
        );
    }

    #[test]
    fn refresh_view_collision_refusal_mutates_neither_wal_nor_disk() {
        let (_dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "collide.txt", b"base\n");
        commit_file(&mut store, actor, "converge.txt", b"base\n");
        commit_file(&mut store, actor, "clean.txt", b"base\n");

        let meta = spawn_view(
            &mut store,
            "collider",
            SpawnViewOpts {
                no_git_worktree: true,
                ..Default::default()
            },
        )
        .expect("spawn");

        // Unsynced edit in View (collision on collide.txt, identical convergence on converge.txt).
        fs::write(meta.root.join("collide.txt"), b"view-side\n").unwrap();
        fs::write(meta.root.join("converge.txt"), b"same-both\n").unwrap();

        // Main also modifies collide.txt differently, converge.txt identically, and clean.txt cleanly.
        commit_file(&mut store, actor, "collide.txt", b"main-side\n");
        commit_file(&mut store, actor, "converge.txt", b"same-both\n");
        commit_file(&mut store, actor, "clean.txt", b"main-clean\n");

        let lsn_before = store.next_lsn();
        let records_before = store.records().len();
        let view_at_before = active_views(store.records())["collider"].at_lsn;

        let res = refresh_view(&mut store, &meta, RefreshViewOpts::default()).expect("refresh");
        assert_eq!(res.extra.get("aborted"), Some(&json!(true)));
        assert_eq!(res.extra.get("diverged"), Some(&json!(["collide.txt"])));
        assert_eq!(res.refreshed_paths, vec!["clean.txt"]);
        assert!(res.kept_diverged_paths.is_empty());

        // Zero WAL or disk mutation on abort!
        assert_eq!(store.next_lsn(), lsn_before);
        assert_eq!(store.records().len(), records_before);
        assert_eq!(active_views(store.records())["collider"].at_lsn, view_at_before);
        assert_eq!(fs::read(meta.root.join("collide.txt")).unwrap(), b"view-side\n");
        assert_eq!(fs::read(meta.root.join("clean.txt")).unwrap(), b"base\n");
    }

    #[test]
    fn refresh_view_keep_diverged_and_reset_paths() {
        let (_dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "keep_me.txt", b"base\n");
        commit_file(&mut store, actor, "reset_me.txt", b"base\n");
        commit_file(&mut store, actor, "ff.txt", b"base\n");

        let meta = spawn_view(
            &mut store,
            "resolver",
            SpawnViewOpts {
                no_git_worktree: true,
                ..Default::default()
            },
        )
        .expect("spawn");

        // Invalid reset path fails cleanly.
        let err = refresh_view(
            &mut store,
            &meta,
            RefreshViewOpts {
                reset_paths: vec!["../escape".to_owned()],
                ..Default::default()
            },
        )
        .expect_err("invalid reset path must reject");
        assert!(err.contains("invalid reset path"));

        // Diverge keep_me.txt and reset_me.txt in View & main; advance ff.txt on main only.
        fs::write(meta.root.join("keep_me.txt"), b"view-keep\n").unwrap();
        fs::write(meta.root.join("reset_me.txt"), b"view-discard\n").unwrap();
        sync_view(&mut store, &meta, "human").expect("sync view");

        commit_file(&mut store, actor, "keep_me.txt", b"main-keep\n");
        commit_file(&mut store, actor, "reset_me.txt", b"main-reset\n");
        commit_file(&mut store, actor, "ff.txt", b"main-ff\n");

        let res = refresh_view(
            &mut store,
            &meta,
            RefreshViewOpts {
                dry_run: false,
                reset_paths: vec!["reset_me.txt".to_owned()],
                keep_diverged: true,
                actor: Some("agent/test".to_owned()),
            },
        )
        .expect("refresh with keep_diverged + reset_paths");

        assert_eq!(res.extra.get("aborted"), Some(&json!(false)));
        assert_eq!(res.refreshed_paths, vec!["ff.txt"]);
        assert_eq!(res.reset_paths, vec!["reset_me.txt"]);
        assert_eq!(res.kept_diverged_paths, vec!["keep_me.txt"]);

        assert_eq!(fs::read(meta.root.join("keep_me.txt")).unwrap(), b"view-keep\n");
        assert_eq!(fs::read(meta.root.join("reset_me.txt")).unwrap(), b"main-reset\n");
        assert_eq!(fs::read(meta.root.join("ff.txt")).unwrap(), b"main-ff\n");

        // Subsequent main edit on another file must NOT re-collide on keep_me.txt!
        commit_file(&mut store, actor, "ff2.txt", b"main-ff2\n");
        let res2 = refresh_view(&mut store, &meta, RefreshViewOpts::default())
            .expect("subsequent refresh");
        assert_eq!(res2.extra.get("aborted"), Some(&json!(false)));
        assert_eq!(res2.refreshed_paths, vec!["ff2.txt"]);
        assert_eq!(fs::read(meta.root.join("keep_me.txt")).unwrap(), b"view-keep\n");
        assert_eq!(fs::read(meta.root.join("ff2.txt")).unwrap(), b"main-ff2\n");
    }

    #[test]
    fn refresh_view_handles_main_renames_cleanly_and_blocks_rename_edit_collision() {
        let (_dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "old_name.txt", b"rename-body\n");
        commit_file(&mut store, actor, "edited_old.txt", b"orig\n");

        let meta = spawn_view(
            &mut store,
            "renamer",
            SpawnViewOpts {
                no_git_worktree: true,
                ..Default::default()
            },
        )
        .expect("spawn");

        // Main renames old_name.txt -> new_name.txt cleanly; View untouched on old_name.txt.
        commit_move(&mut store, "old_name.txt", "new_name.txt");
        let res = refresh_view(&mut store, &meta, RefreshViewOpts::default())
            .expect("clean rename fast-forward");
        assert_eq!(res.extra.get("aborted"), Some(&json!(false)));
        assert_eq!(res.removed_paths, vec!["old_name.txt"]);
        assert_eq!(res.refreshed_paths, vec!["new_name.txt"]);
        assert!(!meta.root.join("old_name.txt").exists());
        assert_eq!(
            fs::read(meta.root.join("new_name.txt")).unwrap(),
            b"rename-body\n"
        );

        // Now View edits edited_old.txt while main renames edited_old.txt -> edited_new.txt.
        fs::write(meta.root.join("edited_old.txt"), b"view-change\n").unwrap();
        commit_move(&mut store, "edited_old.txt", "edited_new.txt");
        let lsn_before = store.next_lsn();
        let collide = refresh_view(&mut store, &meta, RefreshViewOpts::default())
            .expect("rename vs edit collision refuses");
        assert_eq!(collide.extra.get("aborted"), Some(&json!(true)));
        assert_eq!(store.next_lsn(), lsn_before);
        assert_eq!(
            fs::read(meta.root.join("edited_old.txt")).unwrap(),
            b"view-change\n"
        );
        assert!(!meta.root.join("edited_new.txt").exists());
    }
}
