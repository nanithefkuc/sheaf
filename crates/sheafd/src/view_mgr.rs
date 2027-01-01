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

use std::borrow::Cow;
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
use sheaf_capture::CaptureOptions;
use sheaf_capture::classifier::{Classifier, PathClass};
use sheaf_core::blob::{BlobError, BlobHash, BlobSource, hash_bytes, hash_hex};
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::{ActorId, FileId, Lsn, OpGroupId, SheetId, ViewId};
use sheaf_core::mask::Mask;
use sheaf_core::pathmap::check_transition;
use sheaf_core::sheet::ContentKind;
use sheaf_core::timeline::{PlanCtx, Planned, Timeline, TimelineError, ViewApplyFileSpec};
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

/// Legacy stub `.git` file content (still recognized on existing Views).
pub const STUB_GIT_FILE_CONTENT: &str = "gitdir: /nonexistent-sheaf-view-boundary\n";

/// Marker file placed inside isolated minimal `.git/` boundary directories so
/// Sheaf discovery and runtime logic distinguish managed Views from standalone
/// Git repositories.
pub const STUB_GIT_BOUNDARY_MARKER: &str = "SHEAF_VIEW_BOUNDARY";

/// Creates an isolated minimal `.git/` directory (`bare = false`) at
/// `<view_root>/.git` so `git rev-parse --show-toplevel` resolves to
/// `<view_root>` while remaining completely isolated from the parent repository.
pub fn write_stub_git_boundary(view_root: &Path) -> std::io::Result<()> {
    let dot_git = view_root.join(".git");
    if let Ok(meta) = fs::symlink_metadata(&dot_git) {
        if meta.file_type().is_file() || meta.file_type().is_symlink() {
            fs::remove_file(&dot_git)?;
        }
    }
    fs::create_dir_all(dot_git.join("objects"))?;
    fs::create_dir_all(dot_git.join("refs"))?;
    let head = dot_git.join("HEAD");
    if !head.exists() {
        fs::write(&head, "ref: refs/heads/sheaf-view-isolated\n")?;
    }
    let config = dot_git.join("config");
    if !config.exists() {
        fs::write(
            &config,
            "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n",
        )?;
    }
    fs::write(
        dot_git.join(STUB_GIT_BOUNDARY_MARKER),
        "sheaf-stub-boundary\n",
    )?;
    Ok(())
}

/// Snapshot of view materialization and verification scratch I/O volume.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ViewIoSnapshot {
    pub view_materialize_files: u64,
    pub view_materialize_bytes: u64,
    pub verify_scratch_files: u64,
    pub verify_scratch_bytes: u64,
}

static VIEW_MAT_FILES: AtomicU64 = AtomicU64::new(0);
static VIEW_MAT_BYTES: AtomicU64 = AtomicU64::new(0);
static VERIFY_SCRATCH_FILES: AtomicU64 = AtomicU64::new(0);
static VERIFY_SCRATCH_BYTES: AtomicU64 = AtomicU64::new(0);

/// Returns cumulative view materialization and verification scratch I/O counters.
pub fn view_io_stats() -> ViewIoSnapshot {
    ViewIoSnapshot {
        view_materialize_files: VIEW_MAT_FILES.load(Ordering::Relaxed),
        view_materialize_bytes: VIEW_MAT_BYTES.load(Ordering::Relaxed),
        verify_scratch_files: VERIFY_SCRATCH_FILES.load(Ordering::Relaxed),
        verify_scratch_bytes: VERIFY_SCRATCH_BYTES.load(Ordering::Relaxed),
    }
}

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
    /// Immutable actor bound to this View via `AnnotationTarget::View` (`"view_actor"`).
    /// When `None`, falls back to `owner_actor`.
    pub actor: Option<String>,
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
    /// Backing storage class (`"disk"`, `"tmpfs"`, or `"overlayfs"`), carried via View Annotation.
    pub backing: String,
    /// View capture policy (`"normal"` or `"deferred"`), carried via View Annotation.
    pub capture_policy: String,
    /// Whether initial tree materialization completed before publication.
    pub materialized_ready: bool,
    /// Recorded `.git/worktrees/<admin>` path for identity-checked cleanup.
    pub git_worktree_admin_dir: Option<PathBuf>,
    /// Content-addressed immutable lower snapshot digest for `"overlayfs"` Views.
    pub overlay_lower_digest: Option<String>,
    /// RAM (`tmpfs`) directory holding `upper/` and `work/` for `"overlayfs"` Views.
    pub overlay_backing_dir: Option<PathBuf>,
    /// Mount driver used for `"overlayfs"` Views (`"fuse-overlayfs"` or `"kernel-overlay"`).
    pub overlay_driver: Option<String>,
}

impl ViewMeta {
    /// Returns the View's bound actor (explicit `actor`, else `owner_actor`).
    pub fn effective_actor(&self) -> Option<&str> {
        self.actor.as_deref().or(self.owner_actor.as_deref())
    }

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

    /// True when the View is logically live but its backing directory/mount has
    /// vanished (e.g., a `tmpfs` or `overlayfs` View after a reboot).
    pub fn is_backing_missing(&self) -> bool {
        let live = matches!(
            self.lifecycle_state,
            ViewLifecycleState::Active
                | ViewLifecycleState::AppliedPartial
                | ViewLifecycleState::AppliedFull
                | ViewLifecycleState::BackingMissing
        );
        if !live {
            return false;
        }
        self.backing_missing_checked().unwrap_or(false)
    }

    /// Missing, invalid and inaccessible are distinct: only a confirmed
    /// absence may skip capture, and a replacement must never be removed.
    fn backing_missing_checked(&self) -> Result<bool, String> {
        match fs::symlink_metadata(&self.root) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(true),
            Err(e) => return Err(format!("inspect view {}: {e}", self.root.display())),
            Ok(m) if !m.is_dir() => return Err(format!("view root {} is not a directory", self.root.display())),
            Ok(_) => {}
        }
        if self.backing == "overlayfs" && !crate::overlay::is_overlay_mounted(&self.root) {
            return Ok(true);
        }
        if !self.is_legacy_unowned {
            let git = self.root.join(".git");
            let valid = match self.git_mode {
                ViewGitMode::StubBoundary if fs::symlink_metadata(&git).is_ok_and(|m| m.is_dir()) => {
                    fs::symlink_metadata(git.join(STUB_GIT_BOUNDARY_MARKER)).is_ok_and(|m| m.is_file())
                }
                ViewGitMode::StubBoundary => read_git_pointer(&git)
                    .is_some_and(|s| s.trim() == STUB_GIT_FILE_CONTENT.trim()),
                ViewGitMode::LinkedWorktree => read_git_pointer(&git).is_some_and(|content| {
                    content.strip_prefix("gitdir:").is_some_and(|path| {
                        self.git_worktree_admin_dir.as_deref().is_none_or(|admin| Path::new(path.trim()) == admin)
                    })
                }),
            };
            if !valid || !self.materialized_ready {
                return Err(format!("view {:?} backing is incomplete or was replaced", self.name));
            }
        }
        Ok(false)
    }

    pub fn effective_lifecycle_state(&self) -> ViewLifecycleState {
        if self.is_backing_missing() {
            ViewLifecycleState::BackingMissing
        } else {
            self.lifecycle_state
        }
    }

    pub fn to_json(&self) -> Value {
        let effective_state = self.effective_lifecycle_state();
        json!({
            "id": self.id,
            "view_uid": self.view_uid,
            "name": self.name,
            "parent": self.parent,
            "at_lsn": self.at_lsn,
            "root": self.root.display().to_string(),
            "owner_session": self.owner_session,
            "owner_actor": self.owner_actor,
            "actor": self.effective_actor(),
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
            "lifecycle_state": effective_state.as_str(),
            "backing": self.backing,
            "capture_policy": self.capture_policy,
            "materialized_ready": self.materialized_ready,
            "backing_missing": self.is_backing_missing(),
            "overlay_lower_digest": self.overlay_lower_digest,
            "overlay_driver": self.overlay_driver,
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
    /// Explicit caller override for `no_git_worktree` (when `Some`, overrides
    /// `[views].git_mode` and `backing == "tmpfs"` defaults).
    pub no_git_worktree_explicit: Option<bool>,
    pub policy: Option<ViewPolicy>,
    pub purpose: Option<String>,
    pub owner_session: Option<String>,
    pub owner_actor: Option<String>,
    /// Optional explicit immutable View actor (must satisfy hierarchy under `owner_actor` when policy-enforced).
    pub actor: Option<String>,
    /// Optional child label creating `<owner_actor>.<child>` immutable View actor.
    pub child: Option<String>,
    pub enforce_agent_policy: bool,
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

/// The View can change while it is being inspected. In particular, never
/// wait for a FIFO writer or follow a replacement symlink during status.
fn read_git_pointer(path: &Path) -> Option<String> {
    use std::io::Read;
    if !fs::symlink_metadata(path).ok()?.is_file() {
        return None;
    }
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    let file = opts.open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut content = String::new();
    const MAX_POINTER_BYTES: u64 = 64 * 1024;
    let size = file.take(MAX_POINTER_BYTES + 1).read_to_string(&mut content).ok()?;
    (size <= MAX_POINTER_BYTES as usize).then_some(content)
}

fn infer_git_mode_from_disk(view_root: &Path) -> ViewGitMode {
    match read_git_pointer(&view_root.join(".git")) {
        Some(content) if content.trim() == STUB_GIT_FILE_CONTENT.trim() => ViewGitMode::StubBoundary,
        Some(content) if content.starts_with("gitdir:") => ViewGitMode::LinkedWorktree,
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
    let Some(content) = read_git_pointer(&view_root.join(".git")) else {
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
                // Defer `infer_git_mode_from_disk` until after the WAL pass so
                // dropped views and modern `ViewMeta`-backed views never hit disk.
                let git_mode = ViewGitMode::StubBoundary;
                let meta = ViewMeta {
                    id: *view,
                    view_uid: format!("legacy-{view}"),
                    name: name.clone(),
                    parent: *parent,
                    at_lsn: *at_lsn,
                    root: root_path,
                    owner_session: None,
                    owner_actor: None,
                    actor: None,
                    owner_pid: None,
                    policy: ViewPolicy::Persistent,
                    purpose: None,
                    is_legacy_unowned: true,
                    git_mode,
                    git_worktree_requested: false,
                    git_fallback_reason: None,
                    created_at_ns: 0,
                    last_activity_ns: 0,
                    delegated_workers: Vec::new(),
                    last_verification: None,
                    lifecycle_state: ViewLifecycleState::Active,
                    backing: "disk".to_owned(),
                    capture_policy: "normal".to_owned(),
                    materialized_ready: true,
                    git_worktree_admin_dir: None,
                    overlay_lower_digest: None,
                    overlay_backing_dir: None,
                    overlay_driver: None,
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
                        if let Some(backing) = ann.metadata.get("backing") {
                            entries[idx].meta.backing = backing.clone();
                        }
                        if let Some(cap) = ann.metadata.get("capture_policy") {
                            entries[idx].meta.capture_policy = cap.clone();
                        }
                        if let Some(ready) = ann.metadata.get("materialized_ready") {
                            entries[idx].meta.materialized_ready = ready == "true";
                        }
                        if let Some(admin) = ann.metadata.get("git_worktree_admin_dir") {
                            entries[idx].meta.git_worktree_admin_dir = Some(PathBuf::from(admin));
                        }
                        if let Some(digest) = ann.metadata.get("overlay_lower_digest") {
                            entries[idx].meta.overlay_lower_digest = Some(digest.clone());
                        }
                        if let Some(bdir) = ann.metadata.get("overlay_backing_dir") {
                            entries[idx].meta.overlay_backing_dir = Some(PathBuf::from(bdir));
                        }
                        if let Some(drv) = ann.metadata.get("overlay_driver") {
                            entries[idx].meta.overlay_driver = Some(drv.clone());
                        }
                        if let Some(vactor) = ann.metadata.get("view_actor") {
                            if !vactor.trim().is_empty() {
                                entries[idx].meta.actor = Some(vactor.clone());
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    for entry in &mut entries {
        if entry.active && entry.meta.is_legacy_unowned {
            let git_mode = infer_git_mode_from_disk(&entry.meta.root);
            entry.meta.git_mode = git_mode;
            entry.meta.git_worktree_requested = git_mode == ViewGitMode::LinkedWorktree;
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
    resolve_view_root_with_store(repo_root, None, template, name)
}

/// Resolves a View path template supporting `{repo}`, `{view}`, and `{store_id}`.
pub fn resolve_view_root_with_store(
    repo_root: &Path,
    store_id: Option<u64>,
    template: &str,
    name: &str,
) -> PathBuf {
    let repo_name = repo_root
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("repo");
    let store_hex = store_id
        .map(|id| format!("{id:016x}"))
        .unwrap_or_else(|| repo_name.to_owned());
    let expanded = template
        .replace("{view}", name)
        .replace("{repo}", repo_name)
        .replace("{store_id}", &store_hex);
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

/// Checks whether two paths reside on the same filesystem (`st_dev` match).
#[cfg(unix)]
fn same_filesystem(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (fs::metadata(a), fs::metadata(b)) {
        (Ok(ma), Ok(mb)) => ma.dev() == mb.dev(),
        _ => false,
    }
}

#[cfg(not(unix))]
fn same_filesystem(_a: &Path, _b: &Path) -> bool {
    false
}

/// Verifies on Linux that `path` (or its nearest existing ancestor) is backed
/// by a `tmpfs` (or `ramfs`) mount, refusing silent fallback to flash/disk
/// when `[views].backing = "tmpfs"` is explicitly configured.
#[cfg(target_os = "linux")]
pub fn is_tmpfs_path(path: &Path) -> io::Result<bool> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let mut probe = path.to_path_buf();
    while !probe.exists() {
        if !probe.pop() {
            return Ok(false);
        }
    }
    let cpath = CString::new(probe.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statfs(cpath.as_ptr(), &mut stat) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    const RAMFS_MAGIC: i64 = 0x8584_58f6u32 as i64;
    let ftype = stat.f_type as i64;
    Ok(ftype == libc::TMPFS_MAGIC as i64 || ftype == RAMFS_MAGIC)
}

#[cfg(not(target_os = "linux"))]
pub fn is_tmpfs_path(_path: &Path) -> io::Result<bool> {
    Ok(false)
}

/// Reads the recorded `.git/worktrees/<admin>` path from a linked worktree's
/// `.git` pointer file, if present and owned by `repo_root`.
fn read_worktree_admin_dir(repo_root: &Path, view_root: &Path) -> Option<PathBuf> {
    let content = read_git_pointer(&view_root.join(".git"))?;
    let gitdir = content.trim().strip_prefix("gitdir:").map(str::trim)?;
    let admin = PathBuf::from(gitdir);
    let expected = repo_root.join(".git").join("worktrees");
    let expected_canon = expected.canonicalize().unwrap_or_else(|_| expected.clone());
    let admin_canon = admin.canonicalize().unwrap_or_else(|_| admin.clone());
    if admin_canon.starts_with(&expected_canon) || admin.starts_with(&expected) {
        Some(admin_canon)
    } else {
        None
    }
}

#[derive(Clone, Debug)]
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

/// Resolved, validated, read-only preflight information for spawning a View.
#[derive(Clone, Debug)]
struct SpawnPreflight {
    view_root: PathBuf,
    views_cfg: sheaf_store::config::ViewsConfig,
    spawn_source: Option<SpawnSource>,
    at_lsn: Lsn,
    file_count: usize,
    git_worktree_requested: bool,
    git_mode_preview: ViewGitMode,
    git_fallback_reason_preview: Option<String>,
    resolved_view_actor: Option<String>,
}

fn resolve_spawn_view_actor(opts: &SpawnViewOpts) -> Result<Option<String>, String> {
    let owner = opts
        .owner_actor
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let explicit = opts.actor.as_deref().map(str::trim);
    let child = opts.child.as_deref().map(str::trim);
    if explicit.is_some() && child.is_some() {
        return Err("view spawn `actor` and `child` are mutually exclusive".to_owned());
    }
    if let Some(raw_actor) = explicit {
        if raw_actor.is_empty() {
            return Err("view spawn `actor` must not be empty".to_owned());
        }
        if raw_actor.chars().any(char::is_whitespace)
            || raw_actor.starts_with('.')
            || raw_actor.ends_with('.')
            || raw_actor.contains("..")
        {
            return Err(format!("invalid view actor {raw_actor:?}"));
        }
        if opts.enforce_agent_policy {
            if let Some(owner_name) = owner {
                if !sheaf_core::chapter::actor_matches_hierarchy(owner_name, raw_actor) {
                    return Err(format!(
                        "forbidden: caller {owner_name:?} cannot bind view actor {raw_actor:?} outside its hierarchy"
                    ));
                }
            }
        }
        return Ok(Some(raw_actor.to_owned()));
    }
    if let Some(raw_child) = child {
        if raw_child.is_empty()
            || raw_child.chars().any(char::is_whitespace)
            || raw_child.starts_with('.')
            || raw_child.ends_with('.')
            || raw_child.contains("..")
        {
            return Err(format!("invalid view child label {raw_child:?}"));
        }
        return Ok(Some(match owner {
            Some(owner_name) => format!("{owner_name}.{raw_child}"),
            None => raw_child.to_owned(),
        }));
    }
    Ok(owner.map(str::to_owned))
}

/// Validates and computes a read-only preflight plan for `view spawn` with zero
/// disk or WAL mutations (shared by `preview_spawn_view` and `spawn_view`).
fn prepare_spawn_preflight(
    store: &Store,
    name: &str,
    opts: &SpawnViewOpts,
) -> Result<SpawnPreflight, String> {
    validate_view_name(name)?;
    let existing = active_views(store.records());
    if existing.contains_key(name) {
        return Err(format!("view {name:?} already exists"));
    }
    let resolved_view_actor = resolve_spawn_view_actor(opts)?;
    let repo_root = store.root().to_path_buf();
    let views_cfg = store.config().views.clone();
    let template = views_cfg.root.clone();
    let view_root =
        resolve_view_root_with_store(&repo_root, Some(store.store_id()), &template, name);
    if view_root.exists() || fs::symlink_metadata(&view_root).is_ok() {
        return Err(format!(
            "view directory {} already exists",
            view_root.display()
        ));
    }
    if matches!(views_cfg.backing.as_str(), "tmpfs" | "overlayfs") {
        match is_tmpfs_path(&view_root) {
            Ok(true) => {}
            Ok(false) => {
                return Err(format!(
                    "views.backing = {:?} requires views.root ({}) to reside on a tmpfs mount (refusing silent disk fallback)",
                    views_cfg.backing,
                    view_root.display()
                ));
            }
            Err(err) => {
                return Err(format!(
                    "failed to verify tmpfs backing for {}: {err}",
                    view_root.display()
                ));
            }
        }
    }

    let spawn_source = match opts.from.as_ref() {
        Some(from_val) => Some(resolve_spawn_source(store, from_val)?),
        None => None,
    };
    let at_lsn = spawn_source
        .as_ref()
        .map_or_else(|| store.timeline().last_lsn(), |src| src.at_lsn);
    let file_count = match spawn_source.as_ref() {
        Some(src) => store
            .timeline()
            .dir_log()
            .path_state(&src.dir)
            .map(|ps| ps.iter().filter(|(_, e)| e.entry != EntryKind::Dir).count())
            .unwrap_or(0),
        None => store
            .timeline()
            .path_state(0)
            .map(|ps| ps.iter().filter(|(_, e)| e.entry != EntryKind::Dir).count())
            .unwrap_or(0),
    };

    let effective_no_git_worktree = if views_cfg.backing == "overlayfs" {
        true
    } else if let Some(explicit) = opts.no_git_worktree_explicit {
        explicit
    } else if opts.no_git_worktree {
        true
    } else if let Some(ref mode) = views_cfg.git_mode {
        mode == "stub"
    } else {
        views_cfg.backing == "tmpfs"
    };
    let git_worktree_requested = !effective_no_git_worktree;
    let mut git_mode_preview = ViewGitMode::StubBoundary;
    let mut git_fallback_reason_preview =
        if views_cfg.backing == "overlayfs" && opts.no_git_worktree_explicit == Some(false) {
            Some("overlayfs views use stub .git boundary over shared immutable lower".to_owned())
        } else {
            None
        };
    if git_worktree_requested {
        if !repo_root.join(".git").exists() {
            git_fallback_reason_preview =
                Some("parent repository has no .git directory".to_owned());
        } else {
            let has_head = Command::new("git")
                .arg("-C")
                .arg(&repo_root)
                .args(["rev-parse", "--verify", "HEAD"])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if has_head {
                git_mode_preview = ViewGitMode::LinkedWorktree;
            } else {
                git_fallback_reason_preview =
                    Some("parent repository has no commits (HEAD unborn)".to_owned());
            }
        }
    }

    Ok(SpawnPreflight {
        view_root,
        views_cfg,
        spawn_source,
        at_lsn,
        file_count,
        git_worktree_requested,
        git_mode_preview,
        git_fallback_reason_preview,
        resolved_view_actor,
    })
}

/// Returns a read-only dry-run preview JSON payload for `view spawn`.
pub fn preview_spawn_view(
    store: &Store,
    name: &str,
    opts: &SpawnViewOpts,
) -> Result<Value, String> {
    let pf = prepare_spawn_preflight(store, name, opts)?;
    let policy = opts.policy.unwrap_or(ViewPolicy::Persistent);
    Ok(json!({
        "name": name,
        "view_root": pf.view_root.display().to_string(),
        "at_lsn": pf.at_lsn,
        "from_ref": pf.spawn_source.as_ref().map(|s| s.from_ref_label.clone()),
        "backing": pf.views_cfg.backing,
        "capture_policy": pf.views_cfg.capture,
        "git_mode": pf.git_mode_preview.as_str(),
        "git_worktree_requested": pf.git_worktree_requested,
        "git_fallback_reason": pf.git_fallback_reason_preview,
        "policy": policy.as_str(),
        "actor": pf.resolved_view_actor,
        "owner_actor": opts.owner_actor.as_deref().filter(|s| !s.trim().is_empty()),
        "owner_session": opts.owner_session.as_deref().filter(|s| !s.trim().is_empty()),
        "file_count": pf.file_count,
    }))
}

/// Spawns a new View from View 0 (or from an explicit Branch / historical ref
/// when `opts.from` is set), writes the boundary `.git` dir/worktree,
/// publishes durable ownership/policy metadata, and materializes its
/// projections into `view_root` (no hardlinks).
pub fn spawn_view(
    store: &mut Store,
    name: &str,
    opts: SpawnViewOpts,
) -> Result<ViewMeta, String> {
    let pf = prepare_spawn_preflight(store, name, &opts)?;
    let repo_root = store.root().to_path_buf();
    let views_cfg = pf.views_cfg;
    let view_root = pf.view_root;
    let spawn_source = pf.spawn_source;
    let at_lsn = pf.at_lsn;
    let resolved_view_actor = pf.resolved_view_actor;

    let view_id = next_view_id(store.records());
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
    let git_worktree_requested = pf.git_worktree_requested;
    let mut git_mode = ViewGitMode::StubBoundary;
    let mut git_fallback_reason: Option<String> = if views_cfg.backing == "overlayfs"
        && opts.no_git_worktree_explicit == Some(false)
    {
        Some("overlayfs views use stub .git boundary over shared immutable lower".to_owned())
    } else {
        None
    };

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

    let mut overlay_lower_digest: Option<String> = None;
    let mut overlay_backing_dir: Option<PathBuf> = None;
    let mut overlay_driver: Option<String> = None;

    let git_worktree_admin_dir = if views_cfg.backing == "overlayfs" {
        let (dir_mask, masks) = match spawn_source.as_ref() {
            Some(src) => (src.dir.clone(), src.masks.clone()),
            None => {
                let tl = store.timeline();
                let dm = tl
                    .dir_mask(0)
                    .map_err(|err| format!("main dir mask unavailable: {err}"))?
                    .clone();
                let ms = tl
                    .masks(0)
                    .map_err(|err| format!("main masks unavailable: {err}"))?
                    .clone();
                (dm, ms)
            }
        };
        let (digest, lower_dir) = ensure_immutable_lower_snapshot(store, &dir_mask, &masks)?;
        let parent = view_root
            .parent()
            .ok_or_else(|| format!("overlay view root {} has no parent", view_root.display()))?;
        let backing_dir = parent
            .join(".overlay-backing")
            .join(format!("{name}-{view_uid}"));
        let upper = backing_dir.join("upper");
        let work = backing_dir.join("work");
        fs::create_dir_all(&upper)
            .map_err(|err| format!("create overlay upper dir {}: {err}", upper.display()))?;
        fs::create_dir_all(&work)
            .map_err(|err| format!("create overlay work dir {}: {err}", work.display()))?;
        fs::create_dir(&view_root)
            .map_err(|err| format!("create overlay mountpoint {}: {err}", view_root.display()))?;
        match crate::overlay::mount_overlay(&lower_dir, &upper, &work, &view_root) {
            Ok(driver) => {
                overlay_lower_digest = Some(digest);
                overlay_backing_dir = Some(backing_dir);
                overlay_driver = Some(driver.as_str().to_owned());
            }
            Err(err) => {
                let _ = fs::remove_dir_all(&view_root);
                let _ = fs::remove_dir_all(&backing_dir);
                gc_unused_lower_snapshot(store, &digest, None);
                return Err(err);
            }
        }
        None
    } else {
        if git_mode == ViewGitMode::StubBoundary {
            fs::create_dir(&view_root)
                .map_err(|err| format!("failed to create view dir: {err}"))?;
            // Isolated minimal `.git/` boundary so `git rev-parse --show-toplevel`
            // returns `view_root` without touching the parent repository (§5.2).
            if let Err(err) = write_stub_git_boundary(&view_root) {
                let _ = fs::remove_dir_all(&view_root);
                return Err(format!(
                    "failed to write stub .git boundary in {}: {err}",
                    view_root.display()
                ));
            }
        }
        let admin_dir = if git_mode == ViewGitMode::LinkedWorktree {
            read_worktree_admin_dir(&repo_root, &view_root)
        } else {
            None
        };

        // Materialize the complete tracked projection BEFORE publishing ViewSpawn
        // so a crash or tmpfs ENOSPC mid-spawn never leaves an active half-populated
        // View in the WAL (and avoids a second readiness WAL flush).
        let mat_res = match spawn_source.as_ref() {
            Some(src) => {
                materialize_snapshot_to_view(store, &src.dir, &src.masks, &view_root, false)
            }
            None => materialize_view_tree_counted(store, 0, &view_root, false),
        };
        if let Err(err) = mat_res {
            let _ = drop_view_files(&repo_root, &view_root, git_mode, admin_dir.as_deref());
            return Err(err);
        }
        admin_dir
    };

    let meta = ViewMeta {
        id: view_id,
        view_uid,
        name: name.to_owned(),
        parent: 0,
        at_lsn,
        root: view_root.clone(),
        owner_session: opts.owner_session.filter(|s| !s.trim().is_empty()),
        owner_actor: opts.owner_actor.filter(|s| !s.trim().is_empty()),
        actor: resolved_view_actor.clone(),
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
        backing: views_cfg.backing.clone(),
        capture_policy: views_cfg.capture.clone(),
        materialized_ready: true,
        git_worktree_admin_dir: git_worktree_admin_dir.clone(),
        overlay_lower_digest: overlay_lower_digest.clone(),
        overlay_backing_dir: overlay_backing_dir.clone(),
        overlay_driver: overlay_driver.clone(),
    };

    // Publish durable ViewSpawn + ViewMeta + View Annotation (+ seeded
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
    metadata.insert("backing".to_owned(), views_cfg.backing);
    metadata.insert("capture_policy".to_owned(), views_cfg.capture);
    metadata.insert("materialized_ready".to_owned(), "true".to_owned());
    if let Some(ref vactor) = resolved_view_actor {
        metadata.insert("view_actor".to_owned(), vactor.clone());
    }
    if let Some(ref digest) = overlay_lower_digest {
        metadata.insert("overlay_lower_digest".to_owned(), digest.clone());
    }
    if let Some(ref bdir) = overlay_backing_dir {
        metadata.insert(
            "overlay_backing_dir".to_owned(),
            bdir.display().to_string(),
        );
    }
    if let Some(ref drv) = overlay_driver {
        metadata.insert("overlay_driver".to_owned(), drv.clone());
    }
    if let Some(ref admin) = git_worktree_admin_dir {
        metadata.insert(
            "git_worktree_admin_dir".to_owned(),
            admin.display().to_string(),
        );
    }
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
        let _ = drop_view_backing_for_meta(store, &meta);
        if meta.backing == "overlayfs" {
            if let Some(ref digest) = meta.overlay_lower_digest {
                gc_unused_lower_snapshot(store, digest, Some(meta.id));
            }
        }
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

    Ok(meta)
}

/// Computes a deterministic 32-hex-char content digest over a View snapshot
/// (`dir_mask` + `masks`) and ensures a shared, read-only immutable lower
/// directory exists at `.sheaf/derived/lower-snapshots/<digest>/`.
fn ensure_immutable_lower_snapshot(
    store: &Store,
    dir_mask: &Mask,
    masks: &BTreeMap<FileId, Mask>,
) -> Result<(String, PathBuf), String> {
    let tl = store.timeline();
    let paths = tl
        .dir_log()
        .path_state(dir_mask)
        .map_err(|err| format!("overlay lower path state unavailable: {err}"))?;
    let mut entries: Vec<(FileId, RelPath, EntryKind)> = paths
        .iter()
        .map(|(fid, e)| (fid, e.path.clone(), e.entry))
        .collect();
    entries.sort_by(|a, b| a.1.as_str().cmp(b.1.as_str()));

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"sheaf-overlay-lower-v3\0");
    if let Some(gen_name) = store.gen_dir().file_name() {
        hasher.update(gen_name.as_encoded_bytes());
    }
    hasher.update(&[0]);
    for &(fid, ref rel, kind) in &entries {
        hasher.update(rel.as_str().as_bytes());
        hasher.update(&[0]);
        if kind == EntryKind::Dir {
            hasher.update(b"dir\0");
            continue;
        }
        let Some(mask) = masks.get(&fid) else {
            continue;
        };
        if mask.is_empty() {
            continue;
        }
        let Some(dag) = tl.file_dag(fid) else {
            continue;
        };
        hasher.update(b"file\0");
        hasher.update(&fid.to_le_bytes());
        hasher.update(&dag.base_mode().unwrap_or(0).to_le_bytes());
        for sid in mask.iter() {
            hasher.update(&sid.to_le_bytes());
            if let Some(sheet) = dag.get(sid) {
                match &sheet.payload {
                    sheaf_core::sheet::SheetPayload::Whole { blob, size, kind } => {
                        hasher.update(&[1]);
                        hasher.update(blob);
                        hasher.update(&size.to_le_bytes());
                        hasher.update(format!("{kind:?}").as_bytes());
                    }
                    sheaf_core::sheet::SheetPayload::Meta { mode } => {
                        hasher.update(&[2]);
                        hasher.update(&mode.to_le_bytes());
                    }
                    sheaf_core::sheet::SheetPayload::TextOps(_) => {
                        hasher.update(&[3]);
                    }
                }
            }
        }
    }
    let digest = hash_hex(hasher.finalize().as_bytes())[..32].to_owned();
    let lower_dir = crate::overlay::lower_snapshot_path(store.sheaf_dir(), &digest);
    if crate::overlay::is_lower_ready(&lower_dir) {
        return Ok((digest, lower_dir));
    }

    let base = crate::overlay::lower_snapshots_dir(store.sheaf_dir());
    fs::create_dir_all(&base)
        .map_err(|err| format!("create lower-snapshots dir {}: {err}", base.display()))?;
    let nonce = SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed);
    let tmp = base.join(format!(".tmp-{digest}-{}-{nonce}", std::process::id()));
    fs::create_dir_all(&tmp)
        .map_err(|err| format!("create temp lower dir {}: {err}", tmp.display()))?;
    if let Err(err) = materialize_snapshot_to_view(store, dir_mask, masks, &tmp, false) {
        let _ = crate::overlay::remove_readonly_tree(&tmp);
        return Err(err);
    }
    if let Err(err) = write_stub_git_boundary(&tmp) {
        let _ = crate::overlay::remove_readonly_tree(&tmp);
        return Err(format!("write lower stub .git: {err}"));
    }
    if let Err(err) = fs::write(tmp.join(crate::overlay::LOWER_READY_SENTINEL), b"ready\n") {
        let _ = crate::overlay::remove_readonly_tree(&tmp);
        return Err(format!("write lower sentinel: {err}"));
    }
    // Note: keep original POSIX file/directory modes intact on the lower tree.
    // OverlayFS (`default_permissions`) inherits lower modes in the merged view,
    // so stripping 0o222 would cause EACCES before copy-up on edits; immutability
    // is enforced by private content-addressed storage under `.sheaf/derived/`.
    if let Err(_err) = fs::rename(&tmp, &lower_dir) {
        let _ = crate::overlay::remove_readonly_tree(&tmp);
        if !crate::overlay::is_lower_ready(&lower_dir) {
            return Err(format!(
                "failed to publish immutable lower snapshot {}",
                lower_dir.display()
            ));
        }
    }
    Ok((digest, lower_dir))
}

/// Removes an immutable lower snapshot directory if no other active OverlayFS
/// View currently references `digest`.
fn gc_unused_lower_snapshot(store: &Store, digest: &str, ignore_view: Option<ViewId>) {
    let still_used = active_views(store.records()).values().any(|v| {
        Some(v.id) != ignore_view
            && v.backing == "overlayfs"
            && v.overlay_lower_digest.as_deref() == Some(digest)
    });
    if !still_used {
        let lower_dir = crate::overlay::lower_snapshot_path(store.sheaf_dir(), digest);
        let _ = crate::overlay::remove_readonly_tree(&lower_dir);
    }
}

/// Sweeps `.sheaf/derived/lower-snapshots/` and removes any orphaned or
/// unreferenced lower snapshot directories not referenced by an active
/// OverlayFS View.
pub fn gc_all_unused_lower_snapshots(store: &Store) -> usize {
    let base = crate::overlay::lower_snapshots_dir(store.sheaf_dir());
    let Ok(rd) = fs::read_dir(&base) else {
        return 0;
    };
    let active_digests: BTreeSet<String> = active_views(store.records())
        .values()
        .filter(|v| v.backing == "overlayfs")
        .filter_map(|v| v.overlay_lower_digest.clone())
        .collect();
    let mut removed = 0usize;
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !active_digests.contains(&name) {
            if crate::overlay::remove_readonly_tree(&entry.path()).is_ok() {
                removed += 1;
            }
        }
    }
    removed
}

/// Restores a missing View directory or detached OverlayFS mount (e.g., after
/// a reboot) from its last durably recorded WAL projection.
pub fn restore_view_backing(store: &mut Store, name: &str) -> Result<(ViewMeta, bool), String> {
    let active = active_views(store.records());
    let Some(mut meta) = active.get(name).cloned() else {
        return Err(format!("unknown view {name:?}"));
    };
    if !meta.backing_missing_checked()? {
        return Ok((meta, false));
    }
    if meta.backing == "overlayfs" {
        match is_tmpfs_path(&meta.root) {
            Ok(true) => {}
            Ok(false) => {
                return Err(format!(
                    "cannot restore overlayfs view {:?}: {} is not on a tmpfs mount",
                    meta.name,
                    meta.root.display()
                ));
            }
            Err(err) => {
                return Err(format!(
                    "failed to verify tmpfs backing for {}: {err}",
                    meta.root.display()
                ));
            }
        }
        if meta.root.exists() && !is_dir_empty(&meta.root)? {
            return Err(format!("refusing to mount over nonempty view {}", meta.root.display()));
        }
        let old_digest = meta.overlay_lower_digest.clone();
        if let Some(parent) = meta.root.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("failed to create view parent dir: {err}"))?;
        }
        let backing_dir = meta.overlay_backing_dir.clone().unwrap_or_else(|| {
            meta.root
                .parent()
                .unwrap_or(Path::new("/dev/shm"))
                .join(".overlay-backing")
                .join(format!("{}-{}", meta.name, meta.view_uid))
        });
        let upper = backing_dir.join("upper");
        let work = backing_dir.join("work");
        // A detached mount is not necessarily a reboot. Its upper may
        // contain unrecorded edits and whiteouts relative to the old lower.
        let (digest, lower_dir) = if upper.try_exists().map_err(|e| e.to_string())? {
            let digest = old_digest.clone().ok_or("missing original overlay lower digest")?;
            let lower = crate::overlay::lower_snapshot_path(store.sheaf_dir(), &digest);
            if !crate::overlay::is_lower_ready(&lower) && !lower.join(".sheaf-lower-ready").is_file() {
                return Err("original overlay lower is unavailable; retained the existing upper".to_owned());
            }
            (digest, lower)
        } else {
            let tl = store.timeline();
            let dm = tl.dir_mask(meta.id).map_err(|e| e.to_string())?;
            let masks = tl.masks(meta.id).map_err(|e| e.to_string())?;
            ensure_immutable_lower_snapshot(store, &dm, masks)?
        };
        fs::create_dir_all(&upper)
            .map_err(|err| format!("create overlay upper dir {}: {err}", upper.display()))?;
        fs::create_dir_all(&work)
            .map_err(|err| format!("create overlay work dir {}: {err}", work.display()))?;
        if !meta.root.exists() {
            fs::create_dir(&meta.root)
                .map_err(|err| format!("create overlay mountpoint {}: {err}", meta.root.display()))?;
        }
        let driver = crate::overlay::mount_overlay(&lower_dir, &upper, &work, &meta.root)?;
        meta.overlay_lower_digest = Some(digest.clone());
        meta.overlay_backing_dir = Some(backing_dir.clone());
        meta.overlay_driver = Some(driver.as_str().to_owned());
        meta.lifecycle_state = ViewLifecycleState::Active;
        meta.materialized_ready = true;
        meta.last_activity_ns = now_ns();
        let mut metadata = BTreeMap::new();
        metadata.insert("materialized_ready".to_owned(), "true".to_owned());
        metadata.insert("overlay_lower_digest".to_owned(), digest.clone());
        metadata.insert(
            "overlay_backing_dir".to_owned(),
            backing_dir.display().to_string(),
        );
        metadata.insert("overlay_driver".to_owned(), driver.as_str().to_owned());
        store
            .publish_metadata_batch(&[
                Record::ViewMeta(meta.to_record()),
                Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::View(meta.id),
                    external_ref: None,
                    metadata,
                }),
            ])
            .map_err(|err| format!("failed to publish restored overlay ViewMeta: {err}"))?;
        if let Some(old) = old_digest {
            if old != digest {
                gc_unused_lower_snapshot(store, &old, Some(meta.id));
            }
        }
        return Ok((meta, true));
    }
    if fs::symlink_metadata(&meta.root).is_ok() {
        return Err(format!(
            "refusing to restore view {:?}: {} exists and is not a directory",
            meta.name,
            meta.root.display()
        ));
    }
    if meta.backing == "tmpfs" {
        match is_tmpfs_path(&meta.root) {
            Ok(true) => {}
            Ok(false) => {
                return Err(format!(
                    "cannot restore tmpfs view {:?}: {} is not on a tmpfs mount",
                    meta.name,
                    meta.root.display()
                ));
            }
            Err(err) => {
                return Err(format!(
                    "failed to verify tmpfs backing for {}: {err}",
                    meta.root.display()
                ));
            }
        }
    }
    let repo_root = store.root().to_path_buf();
    if let Some(parent) = meta.root.parent() {
        fs::create_dir_all(parent)
            .map_err(|err| format!("failed to create view parent dir: {err}"))?;
    }
    // A partial restore must never look like a live View with user deletions.
    // Build beside the final path, then publish the complete directory.
    let stage = meta.root.with_file_name(format!(
        ".sheaf-restore-{}-{}-{}", meta.id, std::process::id(),
        SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&stage).map_err(|e| format!("create restore staging: {e}"))?;
    let guard = ScratchVerifyDir { path: stage };
    let stage = guard.path();
    if meta.git_mode == ViewGitMode::LinkedWorktree {
        if meta.git_worktree_admin_dir.is_some() && !cleanup_git_worktree_admin(
            &repo_root, &meta.root, meta.git_worktree_admin_dir.as_deref(),
        ) {
            return Err("cannot verify stale Git worktree registration; refusing restore".to_owned());
        }
        // Register the empty staging directory first. Git updates both
        // pointers when publishing the fully populated worktree.
        let out = Command::new("git").arg("-C").arg(&repo_root)
            .args(["worktree", "add", "--no-checkout", "--detach"])
            .arg(stage).stdin(Stdio::null()).output().map_err(|e| e.to_string())?;
        if !out.status.success() {
            return Err(format!("restore linked worktree: {}", String::from_utf8_lossy(&out.stderr)));
        }
        let admin = read_worktree_admin_dir(&repo_root, stage);
        let publish = (|| {
            materialize_view_tree(store, meta.id, stage)?;
            let out = Command::new("git").arg("-C").arg(&repo_root)
                .args(["worktree", "move"]).arg(stage).arg(&meta.root)
                .stdin(Stdio::null()).output().map_err(|e| e.to_string())?;
            if !out.status.success() {
                return Err(format!("publish linked worktree: {}", String::from_utf8_lossy(&out.stderr)));
            }
            Ok(())
        })();
        if let Err(err) = publish {
            let _ = drop_view_files(&repo_root, stage, meta.git_mode, admin.as_deref());
            return Err(err);
        }
        meta.git_worktree_admin_dir = admin;
    } else {
        materialize_view_tree(store, meta.id, stage)?;
        write_stub_git_boundary(stage).map_err(|e| format!("restore Git boundary: {e}"))?;
        fs::rename(stage, &meta.root).map_err(|e| format!("publish restored view: {e}"))?;
    }
    drop(guard);
    meta.lifecycle_state = ViewLifecycleState::Active;
    meta.materialized_ready = true;
    meta.last_activity_ns = now_ns();
    let mut metadata = BTreeMap::new();
    metadata.insert("materialized_ready".to_owned(), "true".to_owned());
    if let Some(ref admin) = meta.git_worktree_admin_dir {
        metadata.insert(
            "git_worktree_admin_dir".to_owned(),
            admin.display().to_string(),
        );
    }
    store
        .publish_metadata_batch(&[
            Record::ViewMeta(meta.to_record()),
            Record::Annotation(AnnotationRecord {
                target: AnnotationTarget::View(meta.id),
                external_ref: None,
                metadata,
            }),
        ])
        .map_err(|err| format!("failed to publish restored ViewMeta: {err}"))?;
    Ok((meta, true))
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
    write_resolved_entry_to_view_opts(
        repo_root,
        view_root,
        rel,
        resolved,
        same_filesystem(repo_root, view_root),
    )
}

fn write_resolved_entry_to_view_opts(
    repo_root: &Path,
    view_root: &Path,
    rel: &RelPath,
    resolved: &Resolved,
    allow_reflink: bool,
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
            let reflinked = if allow_reflink {
                try_reflink_matching_main(repo_root, rel, &resolved.bytes, &tmp)
            } else {
                false
            };
            #[cfg(not(target_os = "linux"))]
            let reflinked = {
                let _ = (repo_root, allow_reflink);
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
    materialize_view_tree_counted(store, view_id, view_root, false)
}

fn materialize_snapshot_to_view(
    store: &Store,
    dir_mask: &Mask,
    masks: &BTreeMap<FileId, Mask>,
    view_root: &Path,
    is_verify_scratch: bool,
) -> Result<(), String> {
    let timeline = store.timeline();
    let paths = timeline
        .dir_log()
        .path_state(dir_mask)
        .map_err(|err| format!("view snapshot path state unavailable: {err}"))?;
    let allow_reflink = same_filesystem(store.root(), view_root);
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
        let Some(mask) = masks.get(&file_id) else {
            continue;
        };
        if mask.is_empty() || timeline.file_dag(file_id).is_none() {
            continue;
        }
        let resolved = timeline
            .resolve_mask(file_id, mask, store.blobs())
            .map_err(|err| format!("project {}: {err}", rel.as_str()))?;
        write_resolved_entry_to_view_opts(store.root(), view_root, &rel, &resolved, allow_reflink)?;
        let bytes_len = resolved.bytes.len() as u64;
        if is_verify_scratch {
            VERIFY_SCRATCH_FILES.fetch_add(1, Ordering::Relaxed);
            VERIFY_SCRATCH_BYTES.fetch_add(bytes_len, Ordering::Relaxed);
        } else {
            VIEW_MAT_FILES.fetch_add(1, Ordering::Relaxed);
            VIEW_MAT_BYTES.fetch_add(bytes_len, Ordering::Relaxed);
        }
    }
    Ok(())
}

fn materialize_view_tree_counted(
    store: &Store,
    view_id: ViewId,
    view_root: &Path,
    is_verify_scratch: bool,
) -> Result<(), String> {
    let timeline = store.timeline();
    let paths = timeline
        .path_state(view_id)
        .map_err(|err| format!("view path state unavailable: {err}"))?;
    let allow_reflink = same_filesystem(store.root(), view_root);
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
        write_resolved_entry_to_view_opts(store.root(), view_root, &rel, &resolved, allow_reflink)?;
        let bytes_len = resolved.bytes.len() as u64;
        if is_verify_scratch {
            VERIFY_SCRATCH_FILES.fetch_add(1, Ordering::Relaxed);
            VERIFY_SCRATCH_BYTES.fetch_add(bytes_len, Ordering::Relaxed);
        } else {
            VIEW_MAT_FILES.fetch_add(1, Ordering::Relaxed);
            VIEW_MAT_BYTES.fetch_add(bytes_len, Ordering::Relaxed);
        }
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
    sync_view_filtered(store, meta, actor_name, None)
}

/// Read through to durable state until a deferred preview actually needs to
/// apply captures. Neither synthetic Sheet IDs nor new blobs leave this projection.
pub(crate) struct ViewProjection<'a> {
    store: &'a Store,
    pub(crate) timeline: Cow<'a, Timeline>,
    blobs: PreviewBlobs<'a>,
    next_lsn: Lsn,
    excluded: Vec<Value>,
}

struct PreviewBlobs<'a> {
    base: &'a dyn BlobSource,
    pending: BTreeMap<BlobHash, Vec<u8>>,
}

impl BlobSource for PreviewBlobs<'_> {
    fn blob(&self, hash: &BlobHash) -> Result<Cow<'_, [u8]>, BlobError> {
        match self.pending.get(hash) {
            Some(bytes) => Ok(Cow::Borrowed(bytes)),
            None => self.base.blob(hash),
        }
    }
}

impl<'a> ViewProjection<'a> {
    pub(crate) fn new(store: &'a Store) -> Self {
        Self {
            store,
            timeline: Cow::Borrowed(store.timeline()),
            blobs: PreviewBlobs { base: store.blobs(), pending: BTreeMap::new() },
            next_lsn: store.next_lsn(),
            excluded: Vec::new(),
        }
    }

    pub(crate) fn preview_sync(
        &mut self,
        meta: &ViewMeta,
        actor_name: &str,
        filter: Option<&[RelPath]>,
    ) -> Result<(), String> {
        sync_view_into(&mut ViewSync::Preview(self), meta, actor_name, filter)?;
        Ok(())
    }

    fn plan_ctx(&self) -> PlanCtx<'_> {
        let mut ctx = self.store.plan_ctx().with_blobs(&self.blobs);
        ctx.next_lsn = self.next_lsn;
        ctx
    }
}

/// Run the same rename detection, classification and capture planner for a
/// deferred preview as for a durable sync. Only the publication step differs.
enum ViewSync<'a, 's> {
    Durable(&'a mut Store),
    Preview(&'a mut ViewProjection<'s>),
}

impl ViewSync<'_, '_> {
    fn base(&self) -> &Store {
        match self {
            Self::Durable(store) => store,
            Self::Preview(view) => view.store,
        }
    }

    fn timeline(&self) -> &Timeline {
        match self {
            Self::Durable(store) => store.timeline(),
            Self::Preview(view) => &view.timeline,
        }
    }

    fn plan_ctx(&self) -> PlanCtx<'_> {
        match self {
            Self::Durable(store) => store.plan_ctx(),
            Self::Preview(view) => view.plan_ctx(),
        }
    }

    fn commit(&mut self, mut planned: Planned) -> Result<(), String> {
        match self {
            Self::Durable(store) => {
                store.commit_deferred_capture(planned).map_err(|e| e.to_string())?;
            }
            Self::Preview(view) => {
                // Sync only emits captures: TxnBegin, Sheets/DirOps, TxnCommit.
                view.next_lsn += 2 + (planned.sheets.len() + planned.dirops.len()) as u64;
                view.blobs.pending.extend(std::mem::take(&mut planned.blobs));
                view.timeline.to_mut().commit_planned(planned, &view.blobs)
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }
}

/// Like [`sync_view`], but when `path_filter` is `Some`, captures ONLY paths
/// matching one of the filter prefixes (used by selective `view apply` on
/// `"deferred"` RAM Views so unselected scratch edits remain unrecorded in RAM).
pub fn sync_view_filtered(
    store: &mut Store,
    meta: &ViewMeta,
    actor_name: &str,
    path_filter: Option<&[RelPath]>,
) -> Result<usize, String> {
    let result = sync_view_into(&mut ViewSync::Durable(store), meta, actor_name, path_filter);
    // A later planning error must not leave an earlier successful prefix
    // speculative and visible to subsequent requests.
    store.flush_group_commit().map_err(|e| format!("flush view sync: {e}"))?;
    result
}

fn sync_view_into(
    store: &mut ViewSync<'_, '_>,
    meta: &ViewMeta,
    actor_name: &str,
    path_filter: Option<&[RelPath]>,
) -> Result<usize, String> {
    if meta.backing_missing_checked()? {
        return Err(format!(
            "view backing {} is missing or unmounted (run `sheaf view restore {}` or drop/discard)",
            meta.root.display(),
            meta.name
        ));
    }
    let matches_filter = |rel: &RelPath| -> bool {
        match path_filter {
            None => true,
            Some(filters) => filters.iter().any(|f| rel.starts_with(f)),
        }
    };
    // Always bind synced edits/moves/unlinks to the View's immutable actor when
    // set, falling back to `actor_name` only for unowned legacy Views.
    let effective_actor_name = meta.effective_actor().unwrap_or(actor_name).to_owned();
    let actor = match store {
        ViewSync::Durable(base) => base.intern_actor(&effective_actor_name)
            .map_err(|err| format!("failed to intern view actor: {err}"))?,
        ViewSync::Preview(view) => view.timeline.actors().id(&effective_actor_name)
            .unwrap_or_else(|| view.timeline.to_mut().intern_actor(&effective_actor_name)),
    };
    let mut pure_dirop_ids = Mask::new();

    // Streaming classified walk: only newly created or modified files load
    // bytes into RAM; unchanged files are verified via streaming BLAKE3 hash
    // using a reusable 64 KiB buffer.
    let scanned = scan_view_changes_streaming(store.base(), meta.id, &meta.root, &meta.name)?;
    let present_paths = scanned.present_paths;
    let disk_files = scanned.changed_files;

    let mut tracked_now: BTreeMap<RelPath, (FileId, EntryKind)> = store
        .timeline()
        .path_state(meta.id)
        .map_err(|err| format!("view path state unavailable: {err}"))?
        .iter()
        .map(|(fid, e)| (e.path.clone(), (fid, e.entry)))
        .collect();

    let mut commits = 0usize;
    if let ViewSync::Preview(view) = store {
        for path in disk_files.keys().chain(tracked_now.iter().filter_map(|(path, (_, kind))| {
            (*kind == EntryKind::File && !present_paths.contains(path)).then_some(path)
        })) {
            if !matches_filter(path) {
                view.excluded.push(json!({
                    "path": path.as_str(),
                    "reason": "not selected in apply request",
                }));
            }
        }
    }

    // 0. Detect renames (`plan_move`) between disappeared tracked files and newly created disk files
    // before capturing or unlinking so FileId identity and Move DirOps are preserved.
    let missing_tracked: Vec<(RelPath, FileId)> = tracked_now
        .iter()
        .filter(|(rel, (_, kind))| {
            *kind == EntryKind::File && !present_paths.contains(*rel) && matches_filter(rel)
        })
        .map(|(rel, &(fid, _))| (rel.clone(), fid))
        .collect();
    let created_disk: Vec<RelPath> = disk_files
        .keys()
        .filter(|rel| !tracked_now.contains_key(*rel) && matches_filter(rel))
        .cloned()
        .collect();
    if !missing_tracked.is_empty() && !created_disk.is_empty() {
        let mut old_resolved: BTreeMap<RelPath, Resolved> = BTreeMap::new();
        {
            let tl = store.timeline();
            for (old_rel, fid) in &missing_tracked {
                let mask = tl.mask(meta.id, *fid).unwrap_or_default();
                if let Ok(r) = tl.resolve_mask(*fid, &mask, store.plan_ctx().blobs) {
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
            let ctx = store.plan_ctx().with_timestamp(now_ns()).with_actor(actor);
            let planned = store
                .timeline()
                .plan_move(meta.id, &from, &to, &ctx)
                .map_err(|err| format!("plan view move {} -> {}: {err}", from.as_str(), to.as_str()))?;
            if !planned.is_empty() {
                if planned.sheets.is_empty() {
                    for op in &planned.dirops {
                        pure_dirop_ids.insert(op.id);
                    }
                }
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

    // 1. Captures for created or modified files (applying persistent redaction
    // and secret scanning consistently with main-tree captures).
    for (rel, (bytes, is_symlink, mode)) in &disk_files {
        if !matches_filter(rel) {
            continue;
        }
        let effective = crate::capture::apply_persistent_redaction(store.base(), bytes, *is_symlink);
        let unchanged = if let Some(&(fid, EntryKind::File)) = tracked_now.get(rel) {
            let tl = store.timeline();
            let mask = tl.mask(meta.id, fid).unwrap_or_default();
            if let Ok(resolved) = tl.resolve_mask(fid, &mask, store.plan_ctx().blobs) {
                resolved.bytes == effective.as_ref()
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
            .plan_capture(
                meta.id,
                rel,
                effective.as_ref(),
                *is_symlink,
                *mode,
                actor,
                None,
                None,
                &ctx,
            )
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
            if matches!(store, ViewSync::Durable(_)) && !*is_symlink
                && store.base().config().secrets.scan && !new_ids.is_empty()
            {
                if let Ok(text) = std::str::from_utf8(effective.as_ref()) {
                    let sheet_id = new_ids.last().unwrap().0;
                    for (rule, line) in crate::privacy::scan_text_for_secrets(text) {
                        tracing::warn!(
                            view = %meta.name,
                            path = rel.as_str(),
                            sheet = sheet_id,
                            rule = %rule,
                            line,
                            "secret detected during view capture; run `sheaf purge` to redact"
                        );
                    }
                }
            }
            for (sid, fid) in new_ids {
                batch_sheets.push(sid);
                batch_files.insert(fid);
            }
            commits += 1;
        }
    }

    // 2. Unlinks for files that disappeared from the view root.
    for (rel, (_, kind)) in tracked_now {
        if kind != EntryKind::File || !matches_filter(&rel) {
            continue;
        }
        if !present_paths.contains(&rel) {
            let ctx = store.plan_ctx().with_timestamp(now_ns()).with_actor(actor);
            let planned = store
                .timeline()
                .plan_unlink(meta.id, &rel, &ctx)
                .map_err(|err| format!("plan view unlink {}: {err}", rel.as_str()))?;
            if !planned.is_empty() {
                if planned.sheets.is_empty() {
                    for op in &planned.dirops {
                        pure_dirop_ids.insert(op.id);
                    }
                }
                store
                    .commit(planned)
                    .map_err(|err| format!("commit view unlink {}: {err}", rel.as_str()))?;
                commits += 1;
            }
        }
    }

    if batch_files.len() >= 2 {
        match store {
            ViewSync::Durable(base) => {
                base.confirm_op_group(batch_sheets)
                    .map_err(|err| format!("confirm view op group: {err}"))?;
            }
            ViewSync::Preview(view) => {
                view.timeline.to_mut().apply_op_group(view.next_lsn, batch_sheets)
                    .map_err(|err| format!("preview view op group: {err}"))?;
                view.next_lsn += 1;
            }
        }
    }

    // Batch pure-DirOp actor annotation with ViewMeta activity update so we
    // never add per-file durability barriers during group commit.
    let mut meta_batch = Vec::new();
    if !pure_dirop_ids.is_empty() {
        let mut md = BTreeMap::new();
        md.insert("actor".to_owned(), effective_actor_name);
        meta_batch.push(Record::Annotation(AnnotationRecord {
            target: AnnotationTarget::DirOps(pure_dirop_ids),
            external_ref: None,
            metadata: md,
        }));
    }
    if commits > 0 && !meta.is_legacy_unowned {
        let mut updated = meta.clone();
        updated.last_activity_ns = now_ns();
        meta_batch.push(Record::ViewMeta(updated.to_record()));
    }
    if !meta_batch.is_empty() {
        match store {
            ViewSync::Durable(base) => {
                base.publish_metadata_batch(&meta_batch)
                    .map_err(|err| format!("publish view sync metadata: {err}"))?;
            }
            ViewSync::Preview(view) => {
                view.next_lsn += meta_batch.len() as u64;
                for record in meta_batch {
                    if let Record::Annotation(ann) = record {
                        view.timeline.to_mut().apply_annotation(ann);
                    }
                }
            }
        }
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

fn build_view_classifier(store: &Store, view_root: &Path) -> Classifier {
    let options = CaptureOptions::from_config(&store.sheaf_dir().join("config.toml"))
        .unwrap_or_default();
    Classifier::for_view(view_root, store.root(), &options)
}

fn tracked_path_sets(
    store: &Store,
    view_id: ViewId,
) -> Result<(BTreeSet<RelPath>, BTreeSet<String>), String> {
    let ps = store
        .timeline()
        .path_state(view_id)
        .map_err(|err| format!("view path state unavailable: {err}"))?;
    let mut tracked_paths = BTreeSet::new();
    let mut tracked_dirs = BTreeSet::new();
    for (_, entry) in ps.iter() {
        tracked_paths.insert(entry.path.clone());
        let s = entry.path.as_str();
        for (idx, ch) in s.char_indices() {
            if ch == '/' {
                tracked_dirs.insert(s[..idx].to_owned());
            }
        }
        if entry.entry == EntryKind::Dir {
            tracked_dirs.insert(s.to_owned());
        }
    }
    Ok((tracked_paths, tracked_dirs))
}

/// Result of a streaming classified View scan: holds all present eligible paths
/// without loading unchanged file contents into RAM.
struct ScannedViewChanges {
    present_paths: BTreeSet<RelPath>,
    changed_files: BTreeMap<RelPath, (Vec<u8>, bool, u32)>,
}

/// Reusable 64 KiB streaming hash helper so unchanged tracked files never
/// allocate full-file `Vec<u8>` buffers during View scans.
fn stream_hash_file(path: &Path, buf: &mut [u8]) -> io::Result<[u8; 32]> {
    use std::io::Read;
    let mut f = fs::File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    loop {
        let n = f.read(buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(*hasher.finalize().as_bytes())
}

fn scan_view_changes_streaming(
    store: &Store,
    view_id: ViewId,
    view_root: &Path,
    view_name: &str,
) -> Result<ScannedViewChanges, String> {
    let (tracked_paths, tracked_dirs) = tracked_path_sets(store, view_id)?;
    let tracked_files: BTreeMap<RelPath, FileId> = store
        .timeline()
        .path_state(view_id)
        .map_err(|err| format!("view path state unavailable: {err}"))?
        .iter()
        .filter(|(_, e)| e.entry == EntryKind::File)
        .map(|(fid, e)| (e.path.clone(), fid))
        .collect();
    let has_redaction_rules = store.gen_dir().join("rules").exists()
        && !sheaf_store::purge::RedactionRuleSet::load(store.gen_dir())
            .rules
            .is_empty();
    let classifier = build_view_classifier(store, view_root);
    let mut present_paths = BTreeSet::new();
    let mut changed_files = BTreeMap::new();
    let mut scratch_buf = vec![0u8; 64 * 1024];
    walk_view_dir_streaming(
        store,
        view_id,
        view_root,
        Path::new(""),
        &classifier,
        &tracked_paths,
        &tracked_dirs,
        &tracked_files,
        has_redaction_rules,
        &mut scratch_buf,
        &mut present_paths,
        &mut changed_files,
    )
    .map_err(|err| format!("scan view {view_name}: {err}"))?;
    Ok(ScannedViewChanges {
        present_paths,
        changed_files,
    })
}

#[allow(clippy::too_many_arguments)]
fn walk_view_dir_streaming(
    store: &Store,
    view_id: ViewId,
    root: &Path,
    rel: &Path,
    classifier: &Classifier,
    tracked_paths: &BTreeSet<RelPath>,
    tracked_dirs: &BTreeSet<String>,
    tracked_files: &BTreeMap<RelPath, FileId>,
    has_redaction_rules: bool,
    scratch_buf: &mut [u8],
    present_paths: &mut BTreeSet<RelPath>,
    changed_files: &mut BTreeMap<RelPath, (Vec<u8>, bool, u32)>,
) -> io::Result<()> {
    let dir = if rel.as_os_str().is_empty() {
        root.to_path_buf()
    } else {
        root.join(rel)
    };
    let tl = store.timeline();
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
            let rp = sheaf_core::path_policy::normalize_native_rel_path(&child_rel).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported view path {}: {err}", child_rel.display()),
                )
            })?;
            if !tracked_paths.contains(&rp)
                && classifier.classify(&full, false) != PathClass::Tracked
            {
                continue;
            }
            present_paths.insert(rp.clone());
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
            let unchanged = tracked_files.get(&rp).is_some_and(|&fid| {
                let mask = tl.mask(view_id, fid).unwrap_or_default();
                tl.resolve_mask(fid, &mask, store.blobs())
                    .is_ok_and(|r| r.kind == ContentKind::Symlink && r.bytes == target_bytes)
            });
            if !unchanged {
                changed_files.insert(rp, (target_bytes, true, 0o777));
            }
        } else if meta.is_dir() {
            let rp = sheaf_core::path_policy::normalize_native_rel_path(&child_rel).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported view directory {}: {err}", child_rel.display()),
                )
            })?;
            if !tracked_dirs.contains(rp.as_str())
                && classifier.classify(&full, true) != PathClass::Tracked
            {
                continue;
            }
            walk_view_dir_streaming(
                store,
                view_id,
                root,
                &child_rel,
                classifier,
                tracked_paths,
                tracked_dirs,
                tracked_files,
                has_redaction_rules,
                scratch_buf,
                present_paths,
                changed_files,
            )?;
        } else if meta.is_file() {
            let rp = sheaf_core::path_policy::normalize_native_rel_path(&child_rel).map_err(|err| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported view path {}: {err}", child_rel.display()),
                )
            })?;
            if !tracked_paths.contains(&rp)
                && classifier.classify(&full, false) != PathClass::Tracked
            {
                continue;
            }
            present_paths.insert(rp.clone());
            #[cfg(unix)]
            let mode = meta.permissions().mode() & 0o7777;
            #[cfg(windows)]
            let mode = 0o644;
            if let Some(&fid) = tracked_files.get(&rp) {
                let mask = tl.mask(view_id, fid).unwrap_or_default();
                if let Ok(resolved) = tl.resolve_mask(fid, &mask, store.blobs()) {
                    let kind_and_mode_match = resolved.kind != ContentKind::Symlink
                        && (resolved.mode.unwrap_or(0o644) & 0o111) == (mode & 0o111)
                        && meta.len() == resolved.bytes.len() as u64;
                    if kind_and_mode_match && !has_redaction_rules {
                        let disk_hash = stream_hash_file(&full, scratch_buf)?;
                        if disk_hash == hash_bytes(&resolved.bytes) {
                            continue;
                        }
                    } else if kind_and_mode_match {
                        let bytes = fs::read(&full)?;
                        let effective =
                            crate::capture::apply_persistent_redaction(store, &bytes, false);
                        if resolved.bytes == effective.as_ref() {
                            continue;
                        }
                        changed_files.insert(rp, (bytes, false, mode));
                        continue;
                    }
                }
            }
            let bytes = fs::read(&full)?;
            changed_files.insert(rp, (bytes, false, mode));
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

fn collect_view_diff_entries(view: &ViewProjection<'_>, meta: &ViewMeta) -> Result<Vec<ViewDiffFileEntry>, String> {
    let timeline = &view.timeline;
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
            Some(timeline.resolve_mask(file, &m_mask, &view.blobs).map_err(|e| e.to_string())?)
        };
        let after = if v_path.is_none() || v_mask.is_empty() {
            None
        } else {
            Some(timeline.resolve_mask(file, &v_mask, &view.blobs).map_err(|e| e.to_string())?)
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
                            Some(timeline.resolve_mask(file, &base_mask, &view.blobs).map_err(|e| e.to_string())?)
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

/// Explicitly promotes a `"deferred"` RAM View's uncaptured disk edits into
/// durable View Sheets via group-committed `sync_view`.
pub fn promote_deferred_view(
    store: &mut Store,
    meta: &ViewMeta,
    actor_name: &str,
) -> Result<Value, String> {
    if meta.capture_policy != "deferred" {
        return Err("promote requires a deferred View".to_owned());
    }
    let synced = sync_view(store, meta, actor_name)?;
    Ok(json!({
        "root": root_json(store.root()),
        "action": "promote",
        "view": meta.name,
        "view_id": meta.id,
        "capture_policy": meta.capture_policy,
        "synced_commits": synced,
    }))
}

/// Explicitly discards a View without capturing unrecorded RAM edits into WAL
/// Sheets (authorized disposable cleanup for deferred/ephemeral Views).
pub fn discard_view(
    store: &mut Store,
    name: &str,
    caller_session: Option<&str>,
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
    if meta.capture_policy != "deferred" {
        return Err(rpc_rejected("discard requires a deferred View; use drop or abandon to retain edits", None));
    }
    let insp = inspect_view_runtime(store, &meta, dirty, leases, now_mono, None, now_ns());
    check_active_writers_and_dirty(&insp, force)?;
    let discarded_paths = insp.disk.pending_capture_paths.clone();

    let mut final_meta = meta.clone();
    final_meta.lifecycle_state = ViewLifecycleState::Abandoned;
    final_meta.last_activity_ns = now_ns();
    remove_view_backing(store, &final_meta, true).map_err(|err| RpcError {
        code: codes::IO.to_owned(),
        message: err,
        data: None,
    })?;
    let gc_lower = (final_meta.backing == "overlayfs")
        .then(|| final_meta.overlay_lower_digest.clone())
        .flatten();
    store
        .publish_metadata_batch(&[
            Record::ViewMeta(final_meta.to_record()),
            Record::ViewDrop {
                view: final_meta.id,
                name: final_meta.name.clone(),
            },
        ])
        .map_err(|err| RpcError {
            code: codes::IO.to_owned(),
            message: format!("failed to publish discard ViewDrop: {err}"),
            data: None,
        })?;
    if let Some(digest) = gc_lower {
        gc_unused_lower_snapshot(store, &digest, None);
    }
    Ok((
        final_meta.id,
        json!({
            "root": root_json(store.root()),
            "action": "discard",
            "name": name,
            "view_uid": final_meta.view_uid,
            "capture_policy": final_meta.capture_policy,
            "discarded": true,
            "synced_commits": 0,
            "discarded_uncaptured_paths": discarded_paths,
        }),
    ))
}

/// Diffs View 0 (main) against View `meta.id` with unified diffs, Sheets, DirOps, OpGroups, and hunks.
pub fn diff_view(
    store: &mut Store,
    meta: &ViewMeta,
    path_filter: Option<&RelPath>,
    actor_name: &str,
) -> Result<Value, String> {
    let transient = meta.capture_policy == "deferred";
    let synced = if transient { 0 } else { sync_view(store, meta, actor_name)? };
    let mut view = ViewProjection::new(store);
    if transient {
        view.preview_sync(meta, actor_name, None)?;
    }
    let entries = collect_view_diff_entries(&view, meta)?;
    let timeline = store.timeline();

    let mut files = Vec::new();
    let mut text_budget: i64 = 4 * 1024 * 1024;
    let mut diff_budget: i64 = 4 * 1024 * 1024;
    let mut groups_map: BTreeMap<OpGroupId, (Vec<SheetId>, BTreeSet<String>)> = BTreeMap::new();

    for mut entry in entries {
        if transient {
            entry.view_only_sheets.retain(|id| *id < store.next_lsn());
            entry.view_only_dirops.retain(|id| *id < store.next_lsn());
        }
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
            "file_id": timeline.file_dag(entry.file_id).map(|_| entry.file_id),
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

    let mut result = json!({
        "root": root_json(store.root()),
        "view": meta.name,
        "view_id": meta.id,
        "synced_commits": synced,
        "op_groups": op_groups,
        "files": files,
    });
    if transient {
        result["transient"] = json!(true);
        result["capture_policy"] = json!(meta.capture_policy);
    }
    Ok(result)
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
    if meta.backing_missing_checked()? {
        return Err(format!(
            "view backing {} is missing; run 'sheaf view restore {}' to rematerialize from WAL history",
            meta.root.display(),
            meta.name
        ));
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
    let synced = if meta.capture_policy == "deferred" {
        0
    } else {
        let s = sync_view(store, meta, actor_name)?;
        if s == 0 && !meta.is_legacy_unowned {
            let mut updated = meta.clone();
            updated.last_activity_ns = now_ns();
            let _ = store.publish_metadata(Record::ViewMeta(updated.to_record()));
        }
        s
    };

    Ok(json!({
        "root": root_json(store.root()),
        "view": meta.name,
        "view_id": meta.id,
        "capture_policy": meta.capture_policy,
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
    drop_view_backing_for_meta(store, meta)?;
    store
        .publish_metadata(Record::ViewDrop {
            view: meta.id,
            name: meta.name.clone(),
        })
        .map_err(|err| format!("failed to publish ViewDrop: {err}"))?;
    if meta.backing == "overlayfs" {
        if let Some(ref digest) = meta.overlay_lower_digest {
            gc_unused_lower_snapshot(store, digest, None);
        }
    }
    Ok(())
}

/// Removes a View's directory/worktree or unmounts and removes its OverlayFS
/// mountpoint + `tmpfs` `upper`/`work` backing directory.
fn drop_view_backing_for_meta(store: &Store, meta: &ViewMeta) -> Result<(), String> {
    remove_view_backing(store, meta, false)
}

fn remove_view_backing(store: &Store, meta: &ViewMeta, discard: bool) -> Result<(), String> {
    let missing = meta.backing_missing_checked()?;
    if meta.backing == "overlayfs" {
        if missing && !discard && meta.overlay_backing_dir.as_ref().is_some_and(|dir| dir.join("upper").exists()) {
            return Err("detached overlay has a surviving upper; restore it before finalizing".to_owned());
        }
        let driver = meta
            .overlay_driver
            .as_deref()
            .and_then(crate::overlay::OverlayDriver::from_str);
        crate::overlay::unmount_overlay(&meta.root, driver)?;
        // Never recursively delete a mountpoint or files written into a
        // detached mountpoint. The merged directory must now be empty.
        if let Err(e) = fs::remove_dir(&meta.root) {
            if e.kind() != io::ErrorKind::NotFound {
                return Err(format!("remove overlay mountpoint {}: {e}", meta.root.display()));
            }
        }
        if let Some(bdir) = &meta.overlay_backing_dir {
            if let Err(e) = fs::remove_dir_all(bdir) {
                if e.kind() != io::ErrorKind::NotFound {
                    return Err(format!("remove overlay backing {}: {e}", bdir.display()));
                }
            }
        }
        return Ok(());
    }
    drop_view_files(
        store.root(),
        &meta.root,
        meta.git_mode,
        meta.git_worktree_admin_dir.as_deref(),
    )
}

/// Removes ONLY the specific recorded `.git/worktrees/<admin>` directory owned
/// by `view_root` (verifying its `gitdir` pointer matches `view_root/.git`),
/// avoiding repo-wide `git worktree prune` which can affect unrelated worktrees.
fn cleanup_git_worktree_admin(
    repo_root: &Path,
    view_root: &Path,
    recorded_admin: Option<&Path>,
) -> bool {
    let Some(admin_dir) = recorded_admin else {
        return false;
    };
    let expected_parent = repo_root.join(".git").join("worktrees");
    let expected_canon = expected_parent
        .canonicalize()
        .unwrap_or_else(|_| expected_parent.clone());
    let admin_canon = admin_dir
        .canonicalize()
        .unwrap_or_else(|_| admin_dir.to_path_buf());
    if admin_canon.parent() != Some(expected_canon.as_path()) {
        return false;
    }
    if !admin_canon.is_dir() {
        return true; // already removed by `git worktree remove`
    }
    let gitdir_file = admin_canon.join("gitdir");
    let Some(recorded_target) = read_git_pointer(&gitdir_file) else {
        return false;
    };
    let expected_target = view_root.join(".git");
    let recorded_path = Path::new(recorded_target.trim());
    if recorded_path != expected_target {
        match (recorded_path.canonicalize(), expected_target.canonicalize()) {
            (Ok(recorded), Ok(expected)) if recorded == expected => {}
            _ => return false,
        }
    }
    fs::remove_dir_all(&admin_canon).is_ok()
}

fn drop_view_files(
    repo_root: &Path,
    view_root: &Path,
    git_mode: ViewGitMode,
    recorded_admin: Option<&Path>,
) -> Result<(), String> {
    let mut admin_dir = recorded_admin.map(Path::to_path_buf);
    if git_mode == ViewGitMode::LinkedWorktree && admin_dir.is_none() {
        admin_dir = read_worktree_admin_dir(repo_root, view_root);
    }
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
    match fs::symlink_metadata(view_root) {
        Ok(meta) if meta.is_dir() => fs::remove_dir_all(view_root)
            .map_err(|e| format!("remove view directory {}: {e}", view_root.display()))?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Ok(_) => return Err(format!("refusing to remove replaced view {}", view_root.display())),
        Err(e) => return Err(format!("inspect view {}: {e}", view_root.display())),
    }
    if git_mode == ViewGitMode::LinkedWorktree && admin_dir.is_some()
        && !cleanup_git_worktree_admin(repo_root, view_root, admin_dir.as_deref())
    {
        return Err("could not verify or clean up the recorded Git worktree registration".to_owned());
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

    let backing = meta.backing_missing_checked();
    if let Err(err) = backing {
        disk_scan_error = Some(err);
    } else if backing == Ok(true) {
        root_exists = false;
        if meta.backing == "overlayfs" && meta.overlay_backing_dir.as_ref().is_some_and(|dir| dir.join("upper").exists()) {
            disk_scan_error = Some("detached overlay has a surviving upper; restore before capture".to_owned());
        }
    } else {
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
                match scan_view_changes_streaming(store, meta.id, &meta.root, &meta.name) {
                    Err(err) => {
                        disk_scan_error = Some(err);
                    }
                    Ok(scanned) => {
                        let tracked: BTreeMap<RelPath, (u64, EntryKind)> = tl
                            .path_state(meta.id)
                            .map(|ps| {
                                ps.iter()
                                    .map(|(fid, e)| (e.path.clone(), (fid, e.entry)))
                                    .collect()
                            })
                            .unwrap_or_default();
                        for (rel, (bytes, is_symlink, _mode)) in &scanned.changed_files {
                            let effective =
                                crate::capture::apply_persistent_redaction(store, bytes, *is_symlink);
                            pending_set.insert(rel.as_str().to_owned());
                            effective_hasher.update(rel.as_str().as_bytes());
                            effective_hasher.update(effective.as_ref());
                        }
                        for (rel, (_, kind)) in tracked {
                            if kind == EntryKind::File && !scanned.present_paths.contains(&rel) {
                                pending_set.insert(rel.as_str().to_owned());
                                effective_hasher.update(rel.as_str().as_bytes());
                                effective_hasher.update(b"<deleted>");
                            }
                        }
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
    worker_leases: BTreeMap<(String, String), LeaseEntry>,
}

impl ViewLeaseRegistry {
    /// Registers or replaces the active lease entry for `entry.view_name`.
    pub fn register(&mut self, entry: LeaseEntry) {
        self.entries.insert(entry.view_name.clone(), entry);
    }

    /// Registers or replaces the active lease entry for `(view_name, worker_id)`.
    pub fn register_worker(&mut self, entry: LeaseEntry) {
        let Some(wid) = entry.worker_id.clone() else {
            return;
        };
        self.worker_leases
            .insert((entry.view_name.clone(), wid), entry);
    }

    /// Computes a renewal without modifying live state before WAL publication.
    #[allow(clippy::too_many_arguments)]
    pub fn renew_worker(
        &self,
        view_name: &str,
        worker_id: &str,
        lease_id: Option<&str>,
        ttl_override: Option<Duration>,
        bind_connection: Option<bool>,
        conn_id: Option<u64>,
        disconnect_grace_override: Option<Duration>,
        now: Instant,
    ) -> Result<LeaseEntry, RpcError> {
        if worker_id.trim().is_empty() {
            return Err(rpc_invalid("`worker_id` must not be empty", None));
        }
        if let Some(lid) = lease_id {
            if lid.trim().is_empty() {
                return Err(rpc_invalid("`lease_id` must not be empty", None));
            }
        }
        if let Some(mut entry) = self.get_worker(view_name, worker_id).cloned() {
            if let Some(expected) = lease_id {
                if entry.lease_id != expected {
                    return Err(rpc_invalid(
                        format!(
                            "lease_id mismatch for worker {worker_id:?} on view {view_name:?}: expected {:?}, got {expected:?}",
                            entry.lease_id
                        ),
                        Some(json!({
                            "view": view_name,
                            "worker_id": worker_id,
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
            return Ok(entry);
        }

        let Some(ttl) = ttl_override else {
            return Err(rpc_invalid(
                format!(
                    "worker {worker_id:?} on view {view_name:?} has no active lease (provide `lease_ttl_s` to attach one)"
                ),
                None,
            ));
        };
        let entry = LeaseEntry {
            lease_id: lease_id
                .map(str::to_owned)
                .unwrap_or_else(|| format!("wlease-{view_name}-{worker_id}")),
            view_name: view_name.to_owned(),
            worker_id: Some(worker_id.to_owned()),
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
        Ok(entry)
    }

    /// Removes the worker lease entry for `(view_name, worker_id)`, if any.
    pub fn remove_worker(&mut self, view_name: &str, worker_id: &str) -> Option<LeaseEntry> {
        self.worker_leases
            .remove(&(view_name.to_owned(), worker_id.to_owned()))
    }

    /// Returns the raw worker `LeaseEntry` for `(view_name, worker_id)`, if registered.
    pub fn get_worker(&self, view_name: &str, worker_id: &str) -> Option<&LeaseEntry> {
        self.worker_leases
            .get(&(view_name.to_owned(), worker_id.to_owned()))
    }

    /// Inspects the worker lease for `(view_name, worker_id)` against `now`.
    pub fn inspect_worker(
        &self,
        view_name: &str,
        worker_id: &str,
        now: Instant,
    ) -> Option<LeaseInspection> {
        let entry = self
            .worker_leases
            .get(&(view_name.to_owned(), worker_id.to_owned()))?;
        Some(inspect_lease_entry(entry, now))
    }

    /// Returns `true` if any worker on `view_name` holds a non-expired lease at `now`.
    pub fn has_active_worker_lease(&self, view_name: &str, now: Instant) -> bool {
        self.worker_leases
            .iter()
            .any(|((vn, _), entry)| vn == view_name && now < entry.expires_at)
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

    /// Removes the lease entry for `view_name` and all of its worker leases.
    pub fn remove(&mut self, view_name: &str) -> Option<LeaseEntry> {
        self.worker_leases.retain(|(vn, _), _| vn != view_name);
        self.entries.remove(view_name)
    }

    /// Marks every lease bound to `conn_id` as disconnected at `now` and caps
    /// its deadline to `now + disconnect_grace` (`0` expires immediately).
    pub fn on_connection_closed(&mut self, conn_id: u64, now: Instant) -> usize {
        let mut count = 0usize;
        for entry in self.entries.values_mut().chain(self.worker_leases.values_mut()) {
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
    /// for active Views carrying `"lease_ttl_s"` or `"worker_lease.<id>.ttl_s"`.
    pub fn seed_from_annotations(
        &mut self,
        tl: &Timeline,
        active: &BTreeMap<String, ViewMeta>,
        now: Instant,
    ) {
        for (view_name, meta) in active {
            let Some(ann) = tl.view_annotation(meta.id) else {
                continue;
            };
            if !self.entries.contains_key(view_name) {
                if let Some(ttl_s) = ann
                    .metadata
                    .get("lease_ttl_s")
                    .and_then(|s| s.parse::<u64>().ok())
                {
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
            for (k, v) in &ann.metadata {
                let Some(rest) = k.strip_prefix("worker_lease.") else {
                    continue;
                };
                let Some(wid) = rest.strip_suffix(".ttl_s") else {
                    continue;
                };
                if !meta.delegated_workers.iter().any(|worker| worker.active && worker.worker_id == wid) {
                    continue;
                }
                let key = (view_name.clone(), wid.to_owned());
                if self.worker_leases.contains_key(&key) {
                    continue;
                }
                let Some(ttl_s) = v.parse::<u64>().ok() else {
                    continue;
                };
                if ttl_s == 0 {
                    continue;
                }
                let lease_id = ann
                    .metadata
                    .get(&format!("worker_lease.{wid}.lease_id"))
                    .cloned()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| format!("wlease-{}-{wid}", meta.view_uid));
                let grace_s = ann
                    .metadata
                    .get(&format!("worker_lease.{wid}.disconnect_grace_s"))
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0);
                let ttl = Duration::from_secs(ttl_s);
                self.worker_leases.insert(
                    key,
                    LeaseEntry {
                        lease_id,
                        view_name: view_name.clone(),
                        worker_id: Some(wid.to_owned()),
                        ttl,
                        expires_at: add_duration_clamped(now, ttl),
                        conn_id: None,
                        disconnect_grace: Duration::from_secs(grace_s),
                        disconnected_at: None,
                    },
                );
            }
        }
    }

    /// Inspects the lease for `view_name` against `now` (`expired` iff `now >= expires_at`).
    pub fn inspect(&self, view_name: &str, now: Instant) -> Option<LeaseInspection> {
        let entry = self.entries.get(view_name)?;
        Some(inspect_lease_entry(entry, now))
    }

    /// Returns the raw `LeaseEntry` for `view_name`, if registered.
    pub fn get(&self, view_name: &str) -> Option<&LeaseEntry> {
        self.entries.get(view_name)
    }
}

fn inspect_lease_entry(entry: &LeaseEntry, now: Instant) -> LeaseInspection {
    let expired = now >= entry.expires_at;
    let expires_in_ms = if expired {
        0
    } else {
        u64::try_from(entry.expires_at.saturating_duration_since(now).as_millis())
            .unwrap_or(u64::MAX)
    };
    LeaseInspection {
        lease_id: entry.lease_id.clone(),
        worker_id: entry.worker_id.clone(),
        ttl_s: entry.ttl.as_secs(),
        expires_in_ms,
        expired,
        disconnected: entry.disconnected_at.is_some(),
        bound_connection: entry.conn_id.is_some(),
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
    pub worker_leases: BTreeMap<String, LeaseInspection>,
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
            "delegated_workers": self.meta.delegated_workers.iter().map(|w| {
                let mut item = worker_to_json(w);
                if let Some(wl) = self.worker_leases.get(&w.worker_id) {
                    item["lease"] = wl.to_json();
                }
                item
            }).collect::<Vec<_>>(),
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
    let mut worker_leases_map = BTreeMap::new();
    for w in &meta.delegated_workers {
        if !w.active {
            continue;
        }
        if let Some(wl) = leases.inspect_worker(&meta.name, &w.worker_id, now_mono) {
            let expired = wl.expired;
            worker_leases_map.insert(w.worker_id.clone(), wl);
            if !expired {
                active_workers_count += 1;
            }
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
        worker_leases: worker_leases_map,
        orphan_block_reasons: block_reasons,
    }
}

/// View annotations merge by key. Zero TTL invalidates an old worker lease
/// durably, including when the same worker ID is later reused without a lease.
pub(crate) fn worker_lease_record(view: ViewId, worker: &str, lease: Option<&LeaseEntry>) -> Record {
    let mut metadata = BTreeMap::new();
    metadata.insert(
        format!("worker_lease.{worker}.ttl_s"),
        lease.map_or(0, |l| l.ttl.as_secs()).to_string(),
    );
    if let Some(lease) = lease {
        metadata.insert(format!("worker_lease.{worker}.lease_id"), lease.lease_id.clone());
        metadata.insert(
            format!("worker_lease.{worker}.disconnect_grace_s"),
            lease.disconnect_grace.as_secs().to_string(),
        );
    }
    Record::Annotation(AnnotationRecord {
        target: AnnotationTarget::View(view),
        external_ref: None,
        metadata,
    })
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
    lease: Option<&LeaseEntry>,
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
    if lease.is_some() || meta.delegated_workers.iter().any(|w| w.worker_id == worker_id && !w.active) {
        store.publish_metadata_batch(&[
            Record::ViewMeta(updated.to_record()),
            worker_lease_record(meta.id, worker_id, lease),
        ]).map_err(|e| format!("publish worker attachment: {e}"))?;
    } else {
        persist_view_meta(store, &updated)?;
    }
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
    store.publish_metadata_batch(&[
        Record::ViewMeta(updated.to_record()),
        worker_lease_record(meta.id, worker_id, None),
    ]).map_err(|e| format!("publish worker detachment: {e}"))?;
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
    let mut total_synced = if !meta.is_backing_missing() {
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
        && !refreshed.is_backing_missing()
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

    if meta.capture_policy == "deferred" {
        if !insp.disk.pending_capture_paths.is_empty() && !force {
            return Err(RpcError {
                code: codes::REJECTED.to_owned(),
                message: format!(
                    "deferred view {:?} has {} uncaptured RAM edits; use action \"discard\" (or drop --force) to discard without recording, or \"promote\"/\"apply\" to persist",
                    meta.name,
                    insp.disk.pending_capture_paths.len()
                ),
                data: Some(insp.to_json()),
            });
        }
        let discarded = insp.disk.pending_capture_paths.clone();
        drop_view(store, &meta).map_err(|err| RpcError {
            code: codes::IO.to_owned(),
            message: err,
            data: None,
        })?;
        return Ok((
            meta.id,
            json!({
                "root": root_json(store.root()),
                "action": "drop",
                "name": name,
                "view_uid": meta.view_uid,
                "capture_policy": meta.capture_policy,
                "dropped": true,
                "synced_commits": 0,
                "discarded_uncaptured_paths": discarded,
                "retained_sheet_ids": insp.disk.view_only_sheets,
                "git_mode": meta.git_mode.as_str(),
            }),
        ));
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
    drop_view_backing_for_meta(store, &final_meta).map_err(|err| RpcError {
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
    if final_meta.backing == "overlayfs" {
        if let Some(ref digest) = final_meta.overlay_lower_digest {
            gc_unused_lower_snapshot(store, digest, None);
        }
    }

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
    drop_view_backing_for_meta(store, &final_meta).map_err(|err| RpcError {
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
    if final_meta.backing == "overlayfs" {
        if let Some(ref digest) = final_meta.overlay_lower_digest {
            gc_unused_lower_snapshot(store, digest, None);
        }
    }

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
    if let Err(err) = drop_view_backing_for_meta(store, &final_meta) {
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
        if final_meta.backing == "overlayfs" {
            if let Some(ref digest) = final_meta.overlay_lower_digest {
                gc_unused_lower_snapshot(store, digest, None);
            }
        }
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
pub(crate) fn prepare_view_apply(
    view: &ViewProjection<'_>,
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

    let store = view.store;
    let tl = &*view.timeline;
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

    let entries = collect_view_diff_entries(view, meta).map_err(|e| RpcError {
        code: codes::INTERNAL.to_owned(),
        message: e,
        data: None,
    })?;
    let by_file: BTreeMap<FileId, &ViewDiffFileEntry> =
        entries.iter().map(|e| (e.file_id, e)).collect();

    let ctx = view
        .plan_ctx()
        .with_timestamp(now_ns())
        .with_force(force);
    let eff_actor = meta.effective_actor().unwrap_or(caller_actor_name);
    let actor_id = tl
        .actors()
        .id(eff_actor)
        .or_else(|| tl.actors().id(caller_actor_name))
        .unwrap_or(1);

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
                    let rel = RelPath::from_prefix_filter(raw)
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
                view.blobs.blob(&img.blob).ok()?.into_owned()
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

    for edit in &view.excluded {
        if !excluded_edits.iter().any(|e| e["path"] == edit["path"]) {
            excluded_edits.push(edit.clone());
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
pub(crate) fn materialize_integrated_scratch(
    view: &ViewProjection<'_>,
    planned: &Planned,
) -> Result<ScratchVerifyDir, String> {
    let store = view.store;
    let nonce = SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed);
    let views_cfg = &store.config().views;
    let scratch_base = if let Some(ref tpl) = views_cfg.verify_scratch_root {
        resolve_view_root_with_store(store.root(), Some(store.store_id()), tpl, "verify")
    } else if matches!(views_cfg.backing.as_str(), "tmpfs" | "overlayfs") {
        let probe = resolve_view_root_with_store(
            store.root(),
            Some(store.store_id()),
            &views_cfg.root,
            ".verify-scratch",
        );
        probe
    } else {
        store.sheaf_dir().join("volatile")
    };
    let scratch_path = scratch_base.join(format!("verify-apply-{}-{nonce}", std::process::id()));
    if scratch_path.exists() {
        let _ = fs::remove_dir_all(&scratch_path);
    }
    fs::create_dir_all(&scratch_path)
        .map_err(|err| format!("create scratch verify dir {}: {err}", scratch_path.display()))?;
    let guard = ScratchVerifyDir {
        path: scratch_path.clone(),
    };

    // Start from main's tracked state.
    materialize_view_tree_counted(store, 0, &guard.path, true)?;
    // Ensure Git boundary in scratch never climbs out to the real repo.
    let stub = guard.path.join(".git");
    if !stub.exists() {
        let _ = write_stub_git_boundary(&guard.path);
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
                view.blobs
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
    scanned: &ScannedViewChanges,
) -> BTreeMap<RelPath, RefreshEntryState> {
    let mut effective = BTreeMap::new();
    for (rel, tl_entry) in view_tl_state {
        match tl_entry {
            RefreshEntryState::Dir => {
                if !scanned.present_paths.contains(rel) {
                    effective.insert(rel.clone(), RefreshEntryState::Dir);
                }
            }
            RefreshEntryState::File {
                is_symlink: tl_sym,
                bytes: tl_bytes,
                mode: tl_mode,
            } => {
                if let Some((d_bytes, d_sym, d_mode)) = scanned.changed_files.get(rel) {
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
                } else if scanned.present_paths.contains(rel) {
                    effective.insert(rel.clone(), tl_entry.clone());
                }
            }
        }
    }
    for (rel, (d_bytes, d_sym, d_mode)) in &scanned.changed_files {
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
    if latest_meta.backing_missing_checked()? {
        return Err(format!(
            "view backing {} is missing; run 'sheaf view restore {}' first",
            latest_meta.root.display(),
            latest_meta.name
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

    // Read-only streaming disk walk first so dry-run and collision refusals leave zero WAL/disk mutations.
    let scanned_disk = scan_view_changes_streaming(
        store,
        latest_meta.id,
        &latest_meta.root,
        &latest_meta.name,
    )?;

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
        let view_effective = build_effective_view_state(&view_tl_state, &scanned_disk);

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
                fs::metadata(meta.root.join(".git").join("HEAD")).unwrap().ino(),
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
        assert!(meta.root.join(".git").join(STUB_GIT_BOUNDARY_MARKER).is_file());
        let toplevel = Command::new("git")
            .arg("-C")
            .arg(&meta.root)
            .args(["rev-parse", "--show-toplevel"])
            .output()
            .expect("git rev-parse");
        assert!(toplevel.status.success());
        assert_eq!(
            Path::new(String::from_utf8_lossy(&toplevel.stdout).trim())
                .canonicalize()
                .unwrap(),
            meta.root.canonicalize().unwrap()
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let script_mode = fs::metadata(meta.root.join("script.sh")).unwrap().permissions().mode() & 0o777;
            assert_eq!(script_mode, 0o755);
            // View root inode, .git/HEAD boundary inode, and untouched local file inode are preserved in-place.
            assert_eq!(fs::metadata(&meta.root).unwrap().ino(), root_ino_before);
            assert_eq!(fs::metadata(meta.root.join(".git").join("HEAD")).unwrap().ino(), git_ino_before);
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

    #[test]
    fn sync_view_respects_gitignore_preserves_tracked_and_applies_redaction() {
        let (_dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, ".gitignore", b"*.log\nignored_dir/\n");
        commit_file(&mut store, actor, "kept.txt", b"hello\n");
        commit_file(&mut store, actor, "was_tracked.log", b"tracked-before\n");

        // Install a persistent redaction rule as `sheaf purge` does.
        let mut rules = sheaf_store::purge::RedactionRuleSet::default();
        rules.register_literal(b"SUPER_SECRET_TOKEN_999");
        rules.save(store.gen_dir()).expect("save redaction rules");

        let meta = spawn_view(
            &mut store,
            "policy-check",
            SpawnViewOpts {
                no_git_worktree: true,
                ..Default::default()
            },
        )
        .expect("spawn");

        // Create ignored log, ignored subtree, editor litter, and a tracked file with a purged secret.
        fs::write(meta.root.join("agent.log"), b"noisy agent log\n").unwrap();
        fs::create_dir_all(meta.root.join("ignored_dir")).unwrap();
        fs::write(meta.root.join("ignored_dir/scratch.txt"), b"scratch\n").unwrap();
        fs::write(meta.root.join("kept.txt~"), b"backup litter\n").unwrap();
        fs::write(
            meta.root.join("kept.txt"),
            b"updated with SUPER_SECRET_TOKEN_999\n",
        )
        .unwrap();

        let commits = sync_view(&mut store, &meta, "agent").expect("sync view");
        assert_eq!(commits, 1, "only kept.txt should produce a view capture");

        let ps = store.timeline().path_state(meta.id).expect("view paths");
        let paths: BTreeSet<String> = ps
            .iter()
            .map(|(_, e)| e.path.as_str().to_owned())
            .collect();
        assert!(!paths.contains("agent.log"), "gitignored log must not be captured");
        assert!(
            !paths.contains("ignored_dir/scratch.txt"),
            "gitignored dir must be skipped"
        );
        assert!(!paths.contains("kept.txt~"), "editor litter must not be captured");
        assert!(
            paths.contains("was_tracked.log"),
            "already-tracked file matching gitignore must NOT be spuriously unlinked"
        );

        let kept_fid = ps
            .iter()
            .find(|(_, e)| e.path.as_str() == "kept.txt")
            .map(|(fid, _)| fid)
            .expect("kept.txt tracked");
        let kept_mask = store.timeline().mask(meta.id, kept_fid).unwrap();
        let resolved = store
            .timeline()
            .resolve_mask(kept_fid, &kept_mask, store.blobs())
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&resolved.bytes),
            format!("updated with {}\n", "X".repeat("SUPER_SECRET_TOKEN_999".len())),
            "persistent redaction rules must apply during sync_view"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn managed_tmpfs_view_lifecycle_reboot_restore_and_refuses_disk_fallback() {
        let shm = Path::new("/dev/shm");
        if !shm.is_dir() || !is_tmpfs_path(shm).unwrap_or(false) {
            return;
        }
        let nonce = SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed);
        let shm_base = shm.join(format!("sheaf-tmpfs-test-{}-{nonce}", std::process::id()));
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                if let Ok(stores) = fs::read_dir(&self.0) {
                    for s in stores.flatten() {
                        if let Ok(views) = fs::read_dir(s.path()) {
                            for v in views.flatten() {
                                let _ = crate::overlay::unmount_overlay(&v.path(), None);
                            }
                        }
                    }
                }
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _guard = Cleanup(shm_base.clone());

        let (dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "main.rs", b"fn main() {}\n");

        // 1. backing = "tmpfs" with a disk path refuses silent fallback if /var/tmp is not tmpfs.
        let disk_probe = Path::new("/var/tmp");
        if disk_probe.is_dir() && !is_tmpfs_path(disk_probe).unwrap_or(true) {
            let disk_cfg = format!(
                "[views]\nbacking = \"tmpfs\"\nroot = \"{}/sheaf-bad-{{store_id}}/{{view}}\"\n",
                disk_probe.display()
            );
            fs::write(dir.path().join(".sheaf/config.toml"), disk_cfg).unwrap();
            let mut reopened = Store::open(Arc::new(sheaf_store::fs::RealFs), dir.path()).unwrap();
            let err = spawn_view(&mut reopened, "bad", SpawnViewOpts::default()).unwrap_err();
            assert!(
                err.contains("tmpfs"),
                "must refuse silent disk fallback: {err}"
            );
        }

        // 2. Configure managed tmpfs root with {store_id} template.
        let cfg = format!(
            "[views]\nbacking = \"tmpfs\"\nroot = \"{}/{{store_id}}/{{view}}\"\n",
            shm_base.display()
        );
        fs::write(dir.path().join(".sheaf/config.toml"), cfg).unwrap();
        drop(store);
        let mut store = Store::open(Arc::new(sheaf_store::fs::RealFs), dir.path()).unwrap();

        let meta = spawn_view(&mut store, "agent-ram", SpawnViewOpts::default())
            .expect("spawn tmpfs view");
        assert_eq!(meta.backing, "tmpfs");
        assert_eq!(meta.capture_policy, "normal");
        assert!(meta.materialized_ready);
        assert_eq!(
            meta.git_mode,
            ViewGitMode::StubBoundary,
            "tmpfs views default to stub Git boundary"
        );
        assert!(
            meta.root
                .display()
                .to_string()
                .contains(&format!("{:016x}", store.store_id())),
            "path must expand {{store_id}}: {}",
            meta.root.display()
        );
        assert!(is_tmpfs_path(&meta.root).unwrap());

        // Edit and sync durably into the View timeline.
        fs::write(meta.root.join("main.rs"), b"fn main() { println!(\"ram\"); }\n").unwrap();
        assert_eq!(sync_view(&mut store, &meta, "agent").unwrap(), 1);

        // 3. Simulate reboot clearing tmpfs directory.
        fs::remove_dir_all(&meta.root).unwrap();
        let active = active_views(store.records());
        let missing_meta = active.get("agent-ram").unwrap();
        assert!(missing_meta.is_backing_missing());
        assert_eq!(
            missing_meta.effective_lifecycle_state(),
            ViewLifecycleState::BackingMissing
        );
        assert!(
            sync_view(&mut store, missing_meta, "agent").is_err(),
            "missing tmpfs dir must refuse sync rather than unlink tracked files"
        );

        // 4. Restore missing backing from recorded WAL projection.
        let (restored_meta, did_restore) =
            restore_view_backing(&mut store, "agent-ram").expect("restore view");
        assert!(did_restore);
        assert!(!restored_meta.is_backing_missing());
        assert_eq!(
            fs::read(restored_meta.root.join("main.rs")).unwrap(),
            b"fn main() { println!(\"ram\"); }\n"
        );

        // 5. Simulate another reboot and verify drop_view cleanly removes missing view.
        fs::remove_dir_all(&restored_meta.root).unwrap();
        drop_view(&mut store, &restored_meta).expect("drop missing view");
        assert!(!active_views(store.records()).contains_key("agent-ram"));
    }

    #[test]
    fn view_sync_preserves_sentinel_names_and_rejects_replaced_backing() {
        let (_dir, mut store, actor) = init_test_store();
        for name in [".sheaf-lower-ready", "nested/.sheaf-lower-ready"] {
            commit_file(&mut store, actor, name, b"user content");
        }
        let meta = spawn_view(&mut store, "sentinel", SpawnViewOpts {
            no_git_worktree: true, ..Default::default()
        }).unwrap();
        assert_eq!(sync_view(&mut store, &meta, "agent").unwrap(), 0);
        fs::remove_dir_all(&meta.root).unwrap();
        fs::create_dir_all(meta.root.join(".git")).unwrap();
        let lsn = store.next_lsn();
        assert!(sync_view(&mut store, &meta, "agent").is_err());
        assert_eq!(store.next_lsn(), lsn);
        fs::remove_dir_all(&meta.root).unwrap();
        fs::write(&meta.root, b"unrelated").unwrap();
        assert!(drop_view(&mut store, &meta).is_err());
        assert_eq!(fs::read(&meta.root).unwrap(), b"unrelated");
    }

    #[test]
    fn unrelated_missing_worktree_target_does_not_authorize_admin_removal() {
        let dir = TempDir::new().unwrap();
        let admin = dir.path().join(".git/worktrees/other");
        fs::create_dir_all(&admin).unwrap();
        fs::write(admin.join("gitdir"), dir.path().join("other/.git").display().to_string()).unwrap();
        assert!(!cleanup_git_worktree_admin(dir.path(), &dir.path().join("missing"), Some(&admin)));
        assert!(admin.join("gitdir").exists());
    }

    #[test]
    fn sync_view_groups_fifty_changed_files_into_one_wal_barrier() {
        let (_dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "seed.txt", b"seed\n");
        let meta = spawn_view(
            &mut store,
            "bulk-sync",
            SpawnViewOpts {
                no_git_worktree: true,
                ..Default::default()
            },
        )
        .expect("spawn");

        for i in 0..50usize {
            fs::write(
                meta.root.join(format!("mod_{i:02}.rs")),
                format!("pub fn f_{i}() -> usize {{ {i} }}\n"),
            )
            .unwrap();
        }
        store.io_metrics().reset();
        let commits = sync_view(&mut store, &meta, "agent").expect("sync 50 files");
        assert_eq!(commits, 50);

        let io = store.io_stats();
        assert_eq!(io.single_frame_txns, 50);
        assert_eq!(io.group_commit_flushes, 1);
        assert_eq!(io.group_commit_txns, 50);
        assert_eq!(io.highwater_reserve_syncs, 0);
        // 1 WAL+HW sync for the 50-file group + 1 for OpGroup + 1 for ViewMeta = 3 segment syncs (6 total).
        assert!(
            io.wal_segment_syncs <= 3,
            "expected <=3 WAL segment syncs for 50-file view sync, got {}",
            io.wal_segment_syncs
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn deferred_capture_tmpfs_view_zero_wal_writes_on_exec_diff_preview_and_discard() {
        let shm = Path::new("/dev/shm");
        if !shm.is_dir() || !is_tmpfs_path(shm).unwrap_or(false) {
            return;
        }
        let nonce = SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed);
        let shm_base = shm.join(format!("sheaf-deferred-test-{}-{nonce}", std::process::id()));
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                if let Ok(stores) = fs::read_dir(&self.0) {
                    for s in stores.flatten() {
                        if let Ok(views) = fs::read_dir(s.path()) {
                            for v in views.flatten() {
                                let _ = crate::overlay::unmount_overlay(&v.path(), None);
                            }
                        }
                    }
                }
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _guard = Cleanup(shm_base.clone());

        let (dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "a.rs", b"fn a() {}\n");
        commit_file(&mut store, actor, "b.rs", b"fn b() {}\n");

        // Default config has capture = "normal", and deferred without tmpfs is refused.
        assert_eq!(store.config().views.capture, "normal");
        fs::write(
            dir.path().join(".sheaf/config.toml"),
            "[views]\ncapture = \"deferred\"\n",
        )
        .unwrap();
        assert!(
            Store::open(Arc::new(sheaf_store::fs::RealFs), dir.path()).is_err(),
            "capture = \"deferred\" without backing = \"tmpfs\" must be rejected"
        );

        // Opt-in deferred capture on tmpfs.
        let cfg = format!(
            "[views]\nbacking = \"tmpfs\"\ncapture = \"deferred\"\nroot = \"{}/{{store_id}}/{{view}}\"\n",
            shm_base.display()
        );
        fs::write(dir.path().join(".sheaf/config.toml"), cfg).unwrap();
        drop(store);
        let mut store = Store::open(Arc::new(sheaf_store::fs::RealFs), dir.path()).unwrap();

        let meta = spawn_view(&mut store, "ram-deferred", SpawnViewOpts::default())
            .expect("spawn deferred view");
        assert_eq!(meta.capture_policy, "deferred");

        // Reset I/O metrics after spawn: exec, diff, and dry-run preview must do ZERO WAL writes.
        store.io_metrics().reset();
        let lsn_after_spawn = store.next_lsn();

        let exec_res = exec_in_view(
            &mut store,
            &meta,
            &[
                "/bin/sh".to_owned(),
                "-c".to_owned(),
                "printf 'fn a() { 1 }\n' > a.rs && printf 'fn scratch() {}\n' > scratch.rs".to_owned(),
            ],
            10,
            "agent",
        )
        .expect("exec in deferred view");
        assert_eq!(exec_res["synced_commits"], json!(0));
        assert_eq!(exec_res["capture_policy"], json!("deferred"));

        let diff_res = diff_view(&mut store, &meta, None, "agent").expect("transient diff");
        assert_eq!(diff_res["synced_commits"], json!(0));
        assert_eq!(diff_res["transient"], json!(true));
        let diff_files = diff_res["files"].as_array().unwrap();
        assert_eq!(diff_files.len(), 2);

        let dirty = DirtyBufferRegistry::default();
        let mut view = ViewProjection::new(&store);
        view.preview_sync(&meta, "agent", Some(&[rel("a.rs")])).unwrap();
        let mut req = SelectiveApplyRequest {
            paths: Some(vec!["a.rs".to_owned()]),
            ..Default::default()
        };
        let preview = prepare_view_apply(&view, &meta, &req, "agent", true, false).unwrap();
        assert_eq!(preview.planned.plan.writes.len(), 1);
        assert_eq!(preview.excluded_edits[0]["path"], "scratch.rs");
        req.plan_token = Some(preview.plan_token);

        // ZERO WAL appends and ZERO syncs across exec + diff + dry-run preview!
        let io = store.io_stats();
        assert_eq!(io.wal_appends, 0, "deferred exec/diff/preview must write 0 WAL frames");
        assert_eq!(io.total_syncs(), 0, "deferred exec/diff/preview must trigger 0 syncs");
        assert_eq!(store.next_lsn(), lsn_after_spawn);

        // Selective filtered sync captures ONLY a.rs, leaving scratch.rs unrecorded in RAM.
        let synced_a = sync_view_filtered(
            &mut store,
            &meta,
            "agent",
            Some(&[RelPath::new("a.rs").unwrap()]),
        )
        .expect("filtered sync");
        assert_eq!(synced_a, 1);
        let prepared = prepare_view_apply(&ViewProjection::new(&store), &meta, &req, "agent", false, false)
            .expect("the preview token must bind to the same durable plan");
        assert_eq!(prepared.planned.plan.writes[0].path, rel("a.rs"));
        let ps = store.timeline().path_state(meta.id).unwrap();
        assert!(
            !ps.iter().any(|(_, e)| e.path.as_str() == "scratch.rs"),
            "unselected scratch.rs must remain unrecorded in RAM"
        );

        // Checked drop without --force refuses because scratch.rs has uncaptured RAM edits.
        let leases = ViewLeaseRegistry::default();
        let drop_err = drop_view_checked(
            &mut store,
            "ram-deferred",
            None,
            "agent",
            &dirty,
            &leases,
            Instant::now(),
            false,
            true,
        )
        .unwrap_err();
        assert_eq!(drop_err.code, codes::REJECTED);

        // Explicit discard removes the View without recording scratch.rs into blobs/Sheets.
        store.io_metrics().reset();
        let (_, disc) = discard_view(
            &mut store,
            "ram-deferred",
            None,
            &dirty,
            &leases,
            Instant::now(),
            false,
            true,
        )
        .expect("explicit discard");
        assert_eq!(disc["discarded"], json!(true));
        assert_eq!(disc["synced_commits"], json!(0));
        assert_eq!(store.io_stats().blob_puts_new, 0, "discard must write 0 blobs");
        assert!(!meta.root.exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn overlayfs_views_share_immutable_lower_handle_unmount_restore_and_gc() {
        let configured = std::env::var_os("SHEAF_TEST_OVERLAY_TMPFS");
        let shm = configured.as_deref().map(Path::new).unwrap_or(Path::new("/dev/shm"));
        if !shm.is_dir() || !is_tmpfs_path(shm).unwrap_or(false) {
            assert!(configured.is_none(), "expected a tmpfs directory at {}", shm.display());
            return;
        }
        let has_fuse_overlayfs = Command::new("fuse-overlayfs")
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !has_fuse_overlayfs {
            assert!(configured.is_none(), "configured overlay tests require fuse-overlayfs");
            return;
        }

        let nonce = SCRATCH_NONCE.fetch_add(1, Ordering::Relaxed);
        let shm_base = shm.join(format!("sheaf-overlay-test-{}-{nonce}", std::process::id()));
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                if let Ok(stores) = fs::read_dir(&self.0) {
                    for s in stores.flatten() {
                        if let Ok(views) = fs::read_dir(s.path()) {
                            for v in views.flatten() {
                                let _ = crate::overlay::unmount_overlay(&v.path(), None);
                            }
                        }
                    }
                }
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _guard = Cleanup(shm_base.clone());

        let (dir, mut store, actor) = init_test_store();
        commit_file(&mut store, actor, "base.rs", b"pub fn base() -> i32 { 1 }\n");
        commit_file(&mut store, actor, "other.rs", b"pub fn other() -> i32 { 2 }\n");
        let cfg = format!(
            "[views]\nbacking = \"overlayfs\"\nroot = \"{}/{{store_id}}/{{view}}\"\n",
            shm_base.display()
        );
        fs::write(dir.path().join(".sheaf/config.toml"), cfg).unwrap();
        drop(store);
        let mut store = Store::open(Arc::new(sheaf_store::fs::RealFs), dir.path()).unwrap();

        // Spawn 4 concurrent OverlayFS Views from the same main state.
        let mut metas = Vec::new();
        for i in 0..4 {
            let m = spawn_view(&mut store, &format!("ov-{i}"), SpawnViewOpts::default())
                .expect("spawn overlayfs view");
            assert_eq!(m.backing, "overlayfs");
            assert_eq!(m.git_mode, ViewGitMode::StubBoundary);
            assert!(crate::overlay::is_overlay_mounted(&m.root));
            assert_eq!(
                fs::read_to_string(m.root.join("base.rs")).unwrap(),
                "pub fn base() -> i32 { 1 }\n"
            );
            metas.push(m);
        }

        // All 4 Views MUST share the exact same immutable read-only lower snapshot.
        let digest = metas[0]
            .overlay_lower_digest
            .clone()
            .expect("overlay lower digest recorded");
        for m in &metas[1..] {
            assert_eq!(m.overlay_lower_digest.as_deref(), Some(digest.as_str()));
        }
        let lower_dir = crate::overlay::lower_snapshot_path(store.sheaf_dir(), &digest);
        assert!(crate::overlay::is_lower_ready(&lower_dir));

        // Edit one file in ov-0: must land in ov-0's tmpfs upperdir without mutating
        // main, lower snapshot, or sibling Views.
        fs::write(metas[0].root.join("base.rs"), "pub fn base() -> i32 { 42 }\n").unwrap();
        fs::write(metas[0].root.join("added.rs"), "pub fn added() {}\n").unwrap();
        assert_eq!(
            fs::read_to_string(dir.path().join("base.rs")).unwrap(),
            "pub fn base() -> i32 { 1 }\n"
        );
        assert_eq!(
            fs::read_to_string(metas[1].root.join("base.rs")).unwrap(),
            "pub fn base() -> i32 { 1 }\n"
        );
        assert_eq!(
            fs::read_to_string(lower_dir.join("base.rs")).unwrap(),
            "pub fn base() -> i32 { 1 }\n"
        );
        let upper_dir = metas[0]
            .overlay_backing_dir
            .as_ref()
            .unwrap()
            .join("upper");
        assert!(upper_dir.join("base.rs").is_file());
        assert!(upper_dir.join("added.rs").is_file());
        assert!(
            !upper_dir.join("other.rs").exists(),
            "untouched lower file must not be copied up into tmpfs upperdir"
        );

        // Sync + diff work cleanly through the OverlayFS mount.
        let synced = sync_view(&mut store, &metas[0], "agent").expect("sync overlay view");
        assert_eq!(synced, 2);
        let diff = diff_view(&mut store, &metas[0], None, "agent").expect("diff overlay view");
        assert_eq!(diff["files"].as_array().unwrap().len(), 2);

        fs::write(metas[0].root.join("pending.rs"), b"unsynced\n").unwrap();

        // Simulate reboot/unmount on ov-0: detected as BackingMissing, sync refuses,
        // restore remounts with recorded Sheets intact!
        let drv = metas[0]
            .overlay_driver
            .as_deref()
            .and_then(crate::overlay::OverlayDriver::from_str);
        crate::overlay::unmount_overlay(&metas[0].root, drv).expect("unmount ov-0");
        assert!(metas[0].is_backing_missing());
        assert!(sync_view(&mut store, &metas[0], "agent").is_err());

        assert!(drop_view(&mut store, &metas[0]).is_err());
        assert_eq!(fs::read(upper_dir.join("pending.rs")).unwrap(), b"unsynced\n");
        let (restored, did_restore) =
            restore_view_backing(&mut store, "ov-0").expect("restore overlay view");
        assert!(did_restore);
        assert!(!restored.is_backing_missing());
        assert!(crate::overlay::is_overlay_mounted(&restored.root));
        assert_eq!(
            fs::read_to_string(restored.root.join("base.rs")).unwrap(),
            "pub fn base() -> i32 { 42 }\n"
        );
        assert_eq!(
            fs::read_to_string(restored.root.join("added.rs")).unwrap(),
            "pub fn added() {}\n"
        );

        assert_eq!(fs::read(restored.root.join("pending.rs")).unwrap(), b"unsynced\n");
        // The surviving upper is remounted on its original lower.
        let restored_digest = restored.overlay_lower_digest.clone().unwrap();
        let restored_lower =
            crate::overlay::lower_snapshot_path(store.sheaf_dir(), &restored_digest);
        assert!(crate::overlay::is_lower_ready(&restored_lower));

        drop_view(&mut store, &metas[1]).expect("drop ov-1");
        assert!(lower_dir.exists(), "lower snapshot still used by ov-2 and ov-3");
        drop_view(&mut store, &metas[2]).expect("drop ov-2");
        assert!(lower_dir.exists(), "lower snapshot still used by ov-3");
        drop_view(&mut store, &metas[3]).expect("drop ov-3");
        assert!(lower_dir.exists(), "restored ov-0 still references this lower");

        drop_view(&mut store, &restored).expect("drop restored ov-0");
        assert!(
            !restored_lower.exists(),
            "restored lower snapshot must be GC'd when ov-0 drops"
        );
    }

    #[test]
    fn all_views_history_skips_disk_probe_for_dropped_and_meta_views() {
        let dir = TempDir::new().unwrap();
        let dropped_root = dir.path().join("dropped-view");
        fs::create_dir_all(&dropped_root).unwrap();
        // Place a linked-worktree-like `.git` file in the dropped view dir;
        // `all_views_history` must NOT read it because the view was dropped.
        fs::write(dropped_root.join(".git"), "gitdir: /some/worktree\n").unwrap();

        let modern_root = dir.path().join("modern-view");
        fs::create_dir_all(&modern_root).unwrap();
        fs::write(modern_root.join(".git"), "gitdir: /some/worktree\n").unwrap();

        let records = vec![
            WalRecord {
                lsn: 1,
                record: Record::ViewSpawn {
                    view: 1,
                    name: "dropped".to_owned(),
                    parent: 0,
                    at_lsn: 0,
                    root: dropped_root.display().to_string(),
                },
            },
            WalRecord {
                lsn: 2,
                record: Record::ViewDrop {
                    view: 1,
                    name: "dropped".to_owned(),
                },
            },
            WalRecord {
                lsn: 3,
                record: Record::ViewSpawn {
                    view: 2,
                    name: "modern".to_owned(),
                    parent: 0,
                    at_lsn: 0,
                    root: modern_root.display().to_string(),
                },
            },
            WalRecord {
                lsn: 4,
                record: Record::ViewMeta(ViewMetaRecord {
                    view: 2,
                    view_uid: "uid-2".to_owned(),
                    name: "modern".to_owned(),
                    owner_session: None,
                    owner_actor: None,
                    owner_pid: None,
                    policy: ViewPolicy::Temporary,
                    purpose: None,
                    git_mode: ViewGitMode::StubBoundary,
                    git_worktree_requested: false,
                    git_fallback_reason: None,
                    created_at_ns: 1,
                    last_activity_ns: 1,
                    delegated_workers: Vec::new(),
                    last_verification: None,
                    lifecycle_state: ViewLifecycleState::Active,
                }),
            },
        ];

        let history = all_views_history(&records);
        assert_eq!(history.len(), 2);
        assert!(!history[0].active);
        assert_eq!(history[0].meta.git_mode, ViewGitMode::StubBoundary);
        assert!(history[1].active);
        assert_eq!(history[1].meta.git_mode, ViewGitMode::StubBoundary);
    }
}
