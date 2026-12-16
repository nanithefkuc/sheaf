//! Git Interop — `gitdir` state machine, CommitFrames, and `sheaf commit` (design §5.4).
//!
//! Observes the Git directory directly (supporting both regular `.git/`
//! directories and linked-worktree `.git` gitfiles + `commondir`).
//!
//! * Tracks `Idle` / `GitActive` / `GitPaused` states from `index.lock` and
//!   sequencer markers (`MERGE_HEAD`, `CHERRY_PICK_HEAD`, `REVERT_HEAD`,
//!   `rebase-merge/`, `rebase-apply/`, `sequencer/`, `BISECT_LOG`).
//! * Classifies completed episodes from the newest `logs/HEAD` reflog entry.
//! * Stamps Git `Chapter`s (`actor = git`) and durable `Record::CommitFrame`s
//!   pairing each commit SHA with its Lsn span since the previous commit frame.
//! * `sheaf commit` computes the span since the previous commit frame (or an
//!   explicit `<range>`), optionally dry-runs, runs `git commit <args...>`,
//!   and records the resulting CommitFrame.

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Upper bound on the best-effort `git status` probe inside `method_status`
/// so a slow/contended worktree never stalls the daemon control socket.
const GIT_STATUS_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);

use serde_json::{Value, json};
use sheaf_core::chapter::ActorScope;
use sheaf_core::ids::Lsn;
use sheaf_store::record::Record;
use sheaf_store::store::Store;
use sheaf_store::wal::WalRecord;

/// Resolved Git directory paths for a worktree.
#[derive(Clone, Debug)]
pub struct GitPaths {
    pub gitdir: PathBuf,
    pub commondir: PathBuf,
}

/// High-level Git state machine state (§5.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GitState {
    Idle,
    GitActive {
        started: Instant,
        lock_gone_since: Option<Instant>,
    },
    GitPaused {
        reason: String,
    },
}

/// Classification of a Git reflog episode (§5.4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GitEpisodeKind {
    Commit,
    CommitAmend,
    Checkout,
    Pull,
    Merge,
    Rebase,
    Reset,
    CherryPick,
    IndexOnly,
    Other,
}

/// One parsed `logs/HEAD` reflog entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReflogEntry {
    pub old_sha: String,
    pub new_sha: String,
    pub message: String,
    pub kind: GitEpisodeKind,
}

/// Stored commit frame info reconstructed from WAL `Record::CommitFrame`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitFrameInfo {
    pub lsn: Lsn,
    pub sha: String,
    pub start_lsn: Lsn,
    pub end_lsn: Lsn,
    pub branch: Option<String>,
    pub message: String,
    pub amended: bool,
}

/// The daemon's Git observer & state machine.
#[derive(Debug)]
pub struct GitObserver {
    repo_root: PathBuf,
    /// Optional `/proc/<pid>/fd/<backing_fd>` alias while FUSE is mounted so
    /// periodic `.git/` polls bypass the live FUSE overmount.
    backing_root: Option<PathBuf>,
    paths: Option<GitPaths>,
    state: GitState,
    last_reflog_raw: Option<String>,
    last_head_sha: Option<String>,
}

impl GitObserver {
    /// Probes `repo_root` for a Git directory and seeds the initial baseline
    /// without emitting spurious events for pre-existing history.
    pub fn open(repo_root: &Path) -> Self {
        let paths = locate_gitdir(repo_root);
        let (last_reflog_raw, last_head_sha) = match &paths {
            Some(p) => (read_last_reflog_line(p), read_head_info(p).1),
            None => (None, None),
        };
        GitObserver {
            repo_root: repo_root.to_path_buf(),
            backing_root: None,
            paths,
            state: GitState::Idle,
            last_reflog_raw,
            last_head_sha,
        }
    }

    /// Sets or clears the pre-mount backing root alias (`/proc/<pid>/fd/<fd>`)
    /// so `.git/` reads inside `repo_root` bypass the live FUSE mount.
    pub fn set_backing_root(&mut self, alias: Option<PathBuf>) {
        self.backing_root = alias;
    }

    fn effective_paths(&self) -> Option<GitPaths> {
        let paths = self.paths.as_ref()?;
        let Some(ref alias) = self.backing_root else {
            return Some(paths.clone());
        };
        let remap = |p: &Path| match p.strip_prefix(&self.repo_root) {
            Ok(rel) if rel.as_os_str().is_empty() => alias.clone(),
            Ok(rel) => alias.join(rel),
            Err(_) => p.to_path_buf(),
        };
        Some(GitPaths {
            gitdir: remap(&paths.gitdir),
            commondir: remap(&paths.commondir),
        })
    }

    pub fn is_git_repo(&self) -> bool {
        self.paths.is_some()
    }

    pub fn state_name(&self) -> &'static str {
        match &self.state {
            GitState::Idle => "idle",
            GitState::GitActive { .. } => "active",
            GitState::GitPaused { .. } => "paused",
        }
    }

    pub fn current_head(&self) -> (Option<String>, Option<String>) {
        match self.effective_paths() {
            Some(p) => read_head_info(&p),
            None => (None, None),
        }
    }

    /// Polls `gitdir` state and reflog; when a Git episode completes (or a new
    /// reflog entry appears), stamps a Git Chapter and (for commits) a
    /// `Record::CommitFrame`.
    pub fn poll(&mut self, store: &mut Store, settle_ms: u64) -> Option<ReflogEntry> {
        let paths = self.effective_paths()?;
        let has_lock = paths.gitdir.join("index.lock").exists();
        let sequencer = detect_sequencer(&paths.gitdir);
        let now = Instant::now();

        match &mut self.state {
            GitState::Idle => {
                if has_lock {
                    self.state = GitState::GitActive {
                        started: now,
                        lock_gone_since: None,
                    };
                } else if let Some(reason) = sequencer {
                    self.state = GitState::GitPaused { reason };
                }
            }
            GitState::GitActive {
                lock_gone_since, ..
            } => {
                if has_lock {
                    *lock_gone_since = None;
                } else if let Some(reason) = sequencer {
                    self.state = GitState::GitPaused { reason };
                } else {
                    let since = lock_gone_since.get_or_insert(now);
                    if since.elapsed() >= Duration::from_millis(settle_ms) {
                        self.state = GitState::Idle;
                    }
                }
            }
            GitState::GitPaused { .. } => {
                if has_lock {
                    self.state = GitState::GitActive {
                        started: now,
                        lock_gone_since: None,
                    };
                } else if sequencer.is_none() {
                    self.state = GitState::Idle;
                }
            }
        }

        // Check if `logs/HEAD` advanced.
        let latest_raw = read_last_reflog_line(&paths);
        if latest_raw.is_none() || latest_raw == self.last_reflog_raw {
            return None;
        }
        let raw = latest_raw?;
        self.last_reflog_raw = Some(raw.clone());
        let entry = parse_reflog_line(&raw)?;
        self.last_head_sha = Some(entry.new_sha.clone());

        // Record a Git Chapter and (for commits) a CommitFrame in the store.
        let (branch, _) = read_head_info(&paths);
        let _ = record_git_episode(store, &entry, branch);
        Some(entry)
    }

    /// Returns a structured `git` summary for `sheaf status` (§5.4).
    pub fn status_json(&self, repo_root: &Path, records: &[WalRecord]) -> Value {
        let Some(paths) = self.effective_paths() else {
            return Value::Null;
        };
        let (branch, head_sha) = read_head_info(&paths);
        let frames = commit_frames(records);
        let last_frame = frames.last();
        let diverged = check_worktree_diverged(repo_root);
        let paused_reason = match &self.state {
            GitState::GitPaused { reason } => Some(reason.as_str()),
            _ => None,
        };
        json!({
            "branch": branch,
            "head_sha": head_sha,
            "state": self.state_name(),
            "paused_reason": paused_reason,
            "diverged_from_head": diverged,
            "commit_frames": frames.len(),
            "last_commit_frame": last_frame.map(|f| json!({
                "lsn": f.lsn,
                "sha": f.sha,
                "start_lsn": f.start_lsn,
                "end_lsn": f.end_lsn,
                "branch": f.branch,
                "message": f.message,
                "amended": f.amended,
            })),
        })
    }
}

/// Locates `.git` (directory or linked-worktree gitfile) and `commondir`.
pub fn locate_gitdir(repo_root: &Path) -> Option<GitPaths> {
    let dot_git = repo_root.join(".git");
    if dot_git.is_dir() {
        return Some(GitPaths {
            gitdir: dot_git.clone(),
            commondir: dot_git,
        });
    }
    if dot_git.is_file() {
        let text = fs::read_to_string(&dot_git).ok()?;
        let line = text.lines().next()?.trim();
        let raw = line.strip_prefix("gitdir:")?.trim();
        let gitdir = if Path::new(raw).is_absolute() {
            PathBuf::from(raw)
        } else {
            repo_root.join(raw)
        };
        if !gitdir.is_dir() {
            return None;
        }
        let commondir = match fs::read_to_string(gitdir.join("commondir")) {
            Ok(cd) => {
                let rel = cd.trim();
                if Path::new(rel).is_absolute() {
                    PathBuf::from(rel)
                } else {
                    gitdir.join(rel)
                }
            }
            Err(_) => gitdir.clone(),
        };
        return Some(GitPaths { gitdir, commondir });
    }
    None
}

/// Reads `(branch_name, head_sha)` directly from `gitdir`.
pub fn read_head_info(paths: &GitPaths) -> (Option<String>, Option<String>) {
    let Ok(head_text) = fs::read_to_string(paths.gitdir.join("HEAD")) else {
        return (None, None);
    };
    let line = head_text.trim();
    if let Some(ref_name) = line.strip_prefix("ref:").map(str::trim) {
        let branch = ref_name
            .strip_prefix("refs/heads/")
            .unwrap_or(ref_name)
            .to_owned();
        let sha = resolve_git_ref(paths, ref_name);
        (Some(branch), sha)
    } else if line.len() >= 7 && line.chars().all(|c| c.is_ascii_hexdigit()) {
        (None, Some(line.to_owned()))
    } else {
        (None, None)
    }
}

fn resolve_git_ref(paths: &GitPaths, ref_name: &str) -> Option<String> {
    for base in [&paths.gitdir, &paths.commondir] {
        let p = base.join(ref_name);
        if let Ok(text) = fs::read_to_string(&p) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    // Check packed-refs in commondir.
    if let Ok(packed) = fs::read_to_string(paths.commondir.join("packed-refs")) {
        for line in packed.lines() {
            if line.starts_with('#') || line.starts_with('^') {
                continue;
            }
            let mut parts = line.split_whitespace();
            if let (Some(sha), Some(name)) = (parts.next(), parts.next()) {
                if name == ref_name {
                    return Some(sha.to_owned());
                }
            }
        }
    }
    None
}

fn detect_sequencer(gitdir: &Path) -> Option<String> {
    for (marker, name) in [
        ("rebase-merge", "rebase"),
        ("rebase-apply", "rebase"),
        ("MERGE_HEAD", "merge"),
        ("CHERRY_PICK_HEAD", "cherry-pick"),
        ("REVERT_HEAD", "revert"),
        ("sequencer", "sequencer"),
        ("BISECT_LOG", "bisect"),
    ] {
        if gitdir.join(marker).exists() {
            return Some(name.to_owned());
        }
    }
    None
}

fn read_last_reflog_line(paths: &GitPaths) -> Option<String> {
    let text = fs::read_to_string(paths.gitdir.join("logs").join("HEAD")).ok()?;
    text.lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .map(str::to_owned)
}

/// Parses one `logs/HEAD` line into a classified [`ReflogEntry`].
pub fn parse_reflog_line(line: &str) -> Option<ReflogEntry> {
    let (meta, msg) = line.split_once('\t')?;
    let mut parts = meta.split_whitespace();
    let old_sha = parts.next()?.to_owned();
    let new_sha = parts.next()?.to_owned();
    let message = msg.trim().to_owned();
    let kind = classify_reflog_message(&message);
    Some(ReflogEntry {
        old_sha,
        new_sha,
        message,
        kind,
    })
}

/// Classifies a Git reflog message prefix (§5.4).
pub fn classify_reflog_message(message: &str) -> GitEpisodeKind {
    if message.starts_with("commit (amend)") {
        GitEpisodeKind::CommitAmend
    } else if message.starts_with("commit") {
        GitEpisodeKind::Commit
    } else if message.starts_with("checkout:") {
        GitEpisodeKind::Checkout
    } else if message.starts_with("pull") {
        GitEpisodeKind::Pull
    } else if message.starts_with("merge") {
        GitEpisodeKind::Merge
    } else if message.starts_with("rebase") {
        GitEpisodeKind::Rebase
    } else if message.starts_with("reset:") {
        GitEpisodeKind::Reset
    } else if message.starts_with("cherry-pick") {
        GitEpisodeKind::CherryPick
    } else {
        GitEpisodeKind::Other
    }
}

/// Reconstructs all durable CommitFrames from WAL records.
pub fn commit_frames(records: &[WalRecord]) -> Vec<CommitFrameInfo> {
    let mut frames: Vec<CommitFrameInfo> = Vec::new();
    for entry in records {
        if let Record::CommitFrame {
            sha,
            start_lsn,
            end_lsn,
            branch,
            message,
            amended,
        } = &entry.record
        {
            if *amended {
                if let Some(last) = frames.last_mut() {
                    last.sha = sha.clone();
                    last.end_lsn = *end_lsn;
                    last.message = message.clone();
                    last.amended = true;
                    continue;
                }
            }
            frames.push(CommitFrameInfo {
                lsn: entry.lsn,
                sha: sha.clone(),
                start_lsn: *start_lsn,
                end_lsn: *end_lsn,
                branch: branch.clone(),
                message: message.clone(),
                amended: *amended,
            });
        }
    }
    frames
}

/// Records a Git Chapter (`actor = git`) and, for commits/amends, a durable
/// `Record::CommitFrame` pairing the commit SHA with its Lsn span.
pub fn record_git_episode(
    store: &mut Store,
    entry: &ReflogEntry,
    branch: Option<String>,
) -> Result<Option<Lsn>, String> {
    let git_actor = store
        .intern_actor("git")
        .map_err(|err| format!("intern git actor: {err}"))?;
    let label = format!("git: {}", entry.message);
    let chapter = store
        .stamp_chapter_opts(0, &label, ActorScope::Actor(git_actor), false)
        .map_err(|err| format!("stamp git chapter: {err}"))?;

    if matches!(
        entry.kind,
        GitEpisodeKind::Commit | GitEpisodeKind::CommitAmend
    ) {
        let frames = commit_frames(store.records());
        let prev_end = if entry.kind == GitEpisodeKind::CommitAmend {
            frames.last().map(|f| f.start_lsn).unwrap_or(0)
        } else {
            frames.last().map(|f| f.end_lsn).unwrap_or(0)
        };
        let frame_lsn = store
            .publish_metadata(Record::CommitFrame {
                sha: entry.new_sha.clone(),
                start_lsn: prev_end,
                end_lsn: chapter.lsn,
                branch,
                message: entry.message.clone(),
                amended: entry.kind == GitEpisodeKind::CommitAmend,
            })
            .map_err(|err| format!("publish CommitFrame: {err}"))?;
        return Ok(Some(frame_lsn));
    }
    Ok(None)
}

fn check_worktree_diverged(repo_root: &Path) -> Option<bool> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args([
            "--no-optional-locks",
            "status",
            "--porcelain",
            "--untracked-files=no",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let stdout = child.stdout.take()?;
    // Drain stdout on a helper thread so a large modified-file list can never
    // fill the pipe buffer and deadlock `try_wait()`.
    let reader = std::thread::spawn(move || -> bool {
        let mut r = stdout;
        let mut buf = [0u8; 4096];
        let mut any = false;
        loop {
            match r.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => any = true,
            }
        }
        any
    });
    let deadline = Instant::now() + GIT_STATUS_PROBE_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    tracing::warn!(
                        timeout_ms = GIT_STATUS_PROBE_TIMEOUT.as_millis() as u64,
                        "git status probe timed out; reporting diverged_from_head=null"
                    );
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
        }
    };
    let any_output = reader.join().unwrap_or(false);
    let status = status?;
    if !status.success() {
        return None;
    }
    Some(any_output)
}

/// Executes `sheaf commit [<range>] [--dry-run] -- <git args>` (§5.4).
pub fn run_sheaf_commit(
    store: &mut Store,
    observer: &mut GitObserver,
    from_lsn: Lsn,
    to_lsn: Lsn,
    git_args: &[String],
    dry_run: bool,
) -> Result<Value, String> {
    let repo_root = store.root().to_path_buf();
    if !observer.is_git_repo() {
        return Err("repository is not a Git repository".to_owned());
    }

    // Collect paths that changed within `[from_lsn, to_lsn]`.
    let tl = store.timeline();
    let paths = tl
        .path_state(0)
        .map_err(|err| format!("path state unavailable: {err}"))?;
    let mut changed_files: Vec<String> = Vec::new();
    for fid in tl.file_ids() {
        let m_from = tl.mask_at(0, fid, from_lsn).unwrap_or_default();
        let m_to = tl.mask_at(0, fid, to_lsn).unwrap_or_default();
        if m_from != m_to {
            if let Some(p) = paths.path_of(fid) {
                changed_files.push(p.as_str().to_owned());
            }
        }
    }
    changed_files.sort();

    if dry_run {
        let (branch, head_sha) = observer.current_head();
        return Ok(json!({
            "root": crate::error::root_json(&repo_root),
            "dry_run": true,
            "from_lsn": from_lsn,
            "to_lsn": to_lsn,
            "branch": branch,
            "head_sha": head_sha,
            "changed_files": changed_files,
            "git_args": git_args,
        }));
    }

    // Stage changed files if caller didn't pass `--all`/`-a` or explicit paths?
    // Keep git commit semantics exact: invoke `git commit <git_args...>`.
    let output = Command::new("git")
        .arg("-C")
        .arg(&repo_root)
        .arg("commit")
        .args(git_args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("failed to run git commit: {err}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    if !output.status.success() {
        return Err(format!(
            "git commit failed (exit {:?}): {}",
            output.status.code(),
            if stderr.trim().is_empty() {
                stdout.trim()
            } else {
                stderr.trim()
            }
        ));
    }

    // Poll the Git observer so the new commit SHA gets its Chapter + CommitFrame immediately.
    let episode = observer.poll(store, 0);
    let (branch, head_sha) = observer.current_head();
    let frame_lsn = if episode.is_none() {
        // Fallback if reflogs are disabled in the repo: still record the CommitFrame!
        let sha = head_sha.clone().unwrap_or_else(|| "unknown".to_owned());
        let entry = ReflogEntry {
            old_sha: String::new(),
            new_sha: sha,
            message: "commit".to_owned(),
            kind: GitEpisodeKind::Commit,
        };
        record_git_episode(store, &entry, branch.clone())?
    } else {
        commit_frames(store.records()).last().map(|f| f.lsn)
    };

    Ok(json!({
        "root": crate::error::root_json(&repo_root),
        "committed": true,
        "from_lsn": from_lsn,
        "to_lsn": to_lsn,
        "branch": branch,
        "sha": head_sha,
        "frame_lsn": frame_lsn,
        "changed_files": changed_files,
        "stdout": stdout,
        "stderr": stderr,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_git_reflog_messages() {
        let line = "0000000 1234567 Dev <d@e.com> 1700000000 +0000\tcommit (amend): fix bug";
        let parsed = parse_reflog_line(line).unwrap();
        assert_eq!(parsed.kind, GitEpisodeKind::CommitAmend);
        assert_eq!(parsed.new_sha, "1234567");
        assert_eq!(classify_reflog_message("checkout: moving from main to feat"), GitEpisodeKind::Checkout);
        assert_eq!(classify_reflog_message("rebase (finish): returning to refs/heads/main"), GitEpisodeKind::Rebase);
        assert_eq!(classify_reflog_message("merge feature: Fast-forward"), GitEpisodeKind::Merge);
        assert_eq!(classify_reflog_message("reset: moving to HEAD~1"), GitEpisodeKind::Reset);
        assert_eq!(classify_reflog_message("cherry-pick: apply patch"), GitEpisodeKind::CherryPick);
    }
}
