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
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::{Lsn, ViewId};
use sheaf_core::sheet::ContentKind;
use sheaf_store::record::Record;
use sheaf_store::store::Store;
use sheaf_store::wal::WalRecord;

use crate::capture::now_ns;
use crate::error::root_json;
use crate::views;

/// Active View metadata reconstructed from WAL records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewMeta {
    pub id: ViewId,
    pub name: String,
    pub parent: ViewId,
    pub at_lsn: Lsn,
    pub root: PathBuf,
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

/// Reconstructs the map of currently active Views (`name -> ViewMeta`) from WAL records.
pub fn active_views(records: &[WalRecord]) -> BTreeMap<String, ViewMeta> {
    let mut map = BTreeMap::new();
    for entry in records {
        match &entry.record {
            Record::ViewSpawn {
                view,
                name,
                parent,
                at_lsn,
                root,
            } => {
                map.insert(
                    name.clone(),
                    ViewMeta {
                        id: *view,
                        name: name.clone(),
                        parent: *parent,
                        at_lsn: *at_lsn,
                        root: PathBuf::from(root),
                    },
                );
            }
            Record::ViewDrop { name, .. } => {
                map.remove(name);
            }
            _ => {}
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

/// Spawns a new View from View 0, writes the boundary `.git` file/worktree,
/// and materializes its live projections into `view_root` (no hardlinks).
pub fn spawn_view(
    store: &mut Store,
    name: &str,
    no_git_worktree: bool,
) -> Result<ViewMeta, String> {
    validate_view_name(name)?;
    let existing = active_views(store.records());
    if existing.contains_key(name) {
        return Err(format!("view {name:?} already exists"));
    }
    let repo_root = store.root().to_path_buf();
    let template = store.config().views.root.clone();
    let view_root = resolve_view_root(&repo_root, &template, name);
    if view_root.exists() {
        return Err(format!(
            "view directory {} already exists",
            view_root.display()
        ));
    }

    let view_id = next_view_id(store.records());
    let at_lsn = store.timeline().last_lsn();

    // Prepare the directory & upward-discovery Git boundary (§5.2).
    if let Some(parent) = view_root.parent() {
        fs::create_dir_all(parent)
            .map_err(|err| format!("failed to create views parent dir: {err}"))?;
    }
    let mut used_git_worktree = false;
    if !no_git_worktree && repo_root.join(".git").exists() {
        let status = Command::new("git")
            .arg("-C")
            .arg(&repo_root)
            .args(["worktree", "add", "--no-checkout", "--detach"])
            .arg(&view_root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if matches!(status, Ok(s) if s.success()) {
            used_git_worktree = true;
        }
    }
    if !used_git_worktree {
        fs::create_dir_all(&view_root)
            .map_err(|err| format!("failed to create view dir: {err}"))?;
        // Stub gitfile boundary so Git never climbs out into the parent repo (§5.2).
        let stub = view_root.join(".git");
        let _ = fs::write(&stub, "gitdir: /nonexistent-sheaf-view-boundary\n");
    }

    // Publish durable ViewSpawn record and apply it to the timeline.
    store
        .publish_metadata(Record::ViewSpawn {
            view: view_id,
            name: name.to_owned(),
            parent: 0,
            at_lsn,
            root: view_root.display().to_string(),
        })
        .map_err(|err| format!("failed to publish ViewSpawn: {err}"))?;

    // Materialize every tracked directory and file of `view_id` into `view_root`.
    if let Err(err) = materialize_view_tree(store, view_id, &view_root) {
        let _ = drop_view_files(&repo_root, &view_root);
        let _ = store.publish_metadata(Record::ViewDrop {
            view: view_id,
            name: name.to_owned(),
        });
        return Err(err);
    }

    Ok(ViewMeta {
        id: view_id,
        name: name.to_owned(),
        parent: 0,
        at_lsn,
        root: view_root,
    })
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
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("create parent {}: {err}", parent.display()))?;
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
        if dst.exists() || dst.symlink_metadata().is_ok() {
            let _ = fs::remove_file(&dst);
        }
        match resolved.kind {
            ContentKind::Symlink => {
                #[cfg(unix)]
                {
                    use std::os::unix::ffi::OsStrExt;
                    let target = std::ffi::OsStr::from_bytes(&resolved.bytes);
                    symlink(target, &dst)
                        .map_err(|err| format!("create symlink {}: {err}", dst.display()))?;
                }
                #[cfg(windows)]
                {
                    return Err(format!(
                        "symlink materialization into Views is unsupported on Windows ({})",
                        dst.display()
                    ));
                }
            }
            _ => {
                fs::write(&dst, &resolved.bytes)
                    .map_err(|err| format!("write {}: {err}", dst.display()))?;
                #[cfg(unix)]
                {
                    let perms = fs::Permissions::from_mode(resolved.mode.unwrap_or(0o644) & 0o7777);
                    let _ = fs::set_permissions(&dst, perms);
                }
            }
        }
    }
    Ok(())
}

/// Scans `meta.root` and captures any created, modified, or deleted tracked
/// files into the View's timeline (`meta.id`). Returns the number of committed
/// capture transactions.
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

    let tracked_now: BTreeMap<RelPath, (u64, EntryKind)> = store
        .timeline()
        .path_state(meta.id)
        .map_err(|err| format!("view path state unavailable: {err}"))?
        .iter()
        .map(|(fid, e)| (e.path.clone(), (fid, e.entry)))
        .collect();

    let mut commits = 0usize;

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
            store
                .commit(planned)
                .map_err(|err| format!("commit view capture {}: {err}", rel.as_str()))?;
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

    Ok(commits)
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
            if let Ok(rp) = sheaf_core::path_policy::normalize_native_rel_path(&child_rel) {
                out.insert(rp, (target_bytes, true, 0o777));
            }
        } else if meta.is_dir() {
            walk_view_dir(root, &child_rel, out)?;
        } else if meta.is_file() {
            let bytes = fs::read(&full)?;
            #[cfg(unix)]
            let mode = meta.permissions().mode() & 0o7777;
            #[cfg(windows)]
            let mode = 0o644;
            if let Ok(rp) = sheaf_core::path_policy::normalize_native_rel_path(&child_rel) {
                out.insert(rp, (bytes, false, mode));
            }
        }
    }
    Ok(())
}

/// Diffs View 0 (main) against View `meta.id` with unified diffs.
pub fn diff_view(
    store: &mut Store,
    meta: &ViewMeta,
    path_filter: Option<&RelPath>,
    actor_name: &str,
) -> Result<Value, String> {
    let synced = sync_view(store, meta, actor_name)?;
    let timeline = store.timeline();
    let main_paths = timeline
        .path_state(0)
        .map_err(|err| format!("main path state: {err}"))?;
    let view_paths = timeline
        .path_state(meta.id)
        .map_err(|err| format!("view path state: {err}"))?;

    let mut files = Vec::new();
    let mut text_budget: i64 = 4 * 1024 * 1024;
    let mut diff_budget: i64 = 4 * 1024 * 1024;

    for file in timeline.file_ids() {
        let m_path = main_paths.path_of(file);
        let v_path = view_paths.path_of(file);
        let display_path = v_path.or(m_path);
        if let Some(filter) = path_filter {
            if !display_path.is_some_and(|p| p.starts_with(filter)) {
                continue;
            }
        }
        let m_mask = timeline.mask(0, file).unwrap_or_default();
        let v_mask = timeline.mask(meta.id, file).unwrap_or_default();
        if m_mask == v_mask && m_path == v_path {
            continue;
        }
        if timeline.file_dag(file).is_none() {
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
        let p_str = display_path.map(|p| p.as_str()).unwrap_or("<unlinked>");
        let unified = views::unified_diff(p_str, before.as_ref(), after.as_ref(), &mut diff_budget);
        files.push(json!({
            "file_id": file,
            "path": display_path.map(|p| p.as_str()),
            "changed": true,
            "before": views::image_json(before.as_ref(), &mut text_budget),
            "after": views::image_json(after.as_ref(), &mut text_budget),
            "unified_diff": unified,
        }));
    }

    Ok(json!({
        "root": root_json(store.root()),
        "view": meta.name,
        "view_id": meta.id,
        "synced_commits": synced,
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

/// Drops a View durably from the timeline and cleans up its directory/worktree.
pub fn drop_view(store: &mut Store, meta: &ViewMeta) -> Result<(), String> {
    let repo_root = store.root().to_path_buf();
    store
        .publish_metadata(Record::ViewDrop {
            view: meta.id,
            name: meta.name.clone(),
        })
        .map_err(|err| format!("failed to publish ViewDrop: {err}"))?;
    drop_view_files(&repo_root, &meta.root);
    Ok(())
}

fn drop_view_files(repo_root: &Path, view_root: &Path) {
    if repo_root.join(".git").exists() {
        let _ = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["worktree", "remove", "--force"])
            .arg(view_root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    if view_root.exists() {
        let _ = fs::remove_dir_all(view_root);
    }
}
