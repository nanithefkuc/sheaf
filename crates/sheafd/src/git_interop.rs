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

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Upper bound on the best-effort `git status` probe inside `method_status`
/// so a slow/contended worktree never stalls the daemon control socket.
const GIT_STATUS_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);

static VOLATILE_NONCE: AtomicU64 = AtomicU64::new(1);

use serde_json::{Value, json};
use sheaf_core::chapter::{ActorScope, Chapter};
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::hazard::Hazard;
use sheaf_core::ids::{ChapterId, DirOpId, FileId, Lsn, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::path_policy::join_rel_path;
use sheaf_core::pathmap::check_transition;
use sheaf_core::sheet::{ContentKind, SheetPayload};
use sheaf_core::timeline::{DEFAULT_FILE_MODE, Timeline};
use sheaf_core::txn::TxnKind;
use sheaf_store::record::{AnnotationRecord, AnnotationTarget, Record};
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

/// Combined CommitFrame + collapsed Chapter mapping for `sheaf log` folding.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitFrameFoldInfo {
    pub frames: Vec<CommitFrameInfo>,
    /// `ChapterId -> commit_sha`
    pub collapsed_chapters: BTreeMap<ChapterId, String>,
    /// `commit_sha -> Vec<ChapterId>` (ascending ChapterId)
    pub chapters_by_commit: BTreeMap<String, Vec<ChapterId>>,
}

/// Options for [`run_sheaf_commit_chapters`].
#[derive(Clone, Debug, Default)]
pub struct ChapterCommitOpts {
    pub chapters: Vec<String>,
    /// Explicit grouped multi-commit plan (mutually exclusive with `chapters`).
    pub chapter_groups: Vec<sheaf_protocol::dto::CommitChapterGroup>,
    /// `"stack"` (default), `"squash"`, or `"grouped"`.
    pub mode: String,
    pub all_actors: bool,
    pub compact_chapters: bool,
    pub squash_history: bool,
    pub allow_staged: bool,
    pub git_args: Vec<String>,
    pub dry_run: bool,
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
    last_reflog_stat: Option<(u64, u64, std::time::SystemTime)>,
    last_head_sha: Option<String>,
    last_branch: Option<String>,
}

impl GitObserver {
    /// Probes `repo_root` for a Git directory and seeds the initial baseline
    /// without emitting spurious events for pre-existing history.
    pub fn open(repo_root: &Path) -> Self {
        let paths = locate_gitdir(repo_root);
        let (last_reflog_raw, last_reflog_stat, last_branch, last_head_sha) = match &paths {
            Some(p) => {
                let (branch, head_sha) = read_head_info(p);
                let (raw, stat) = read_last_reflog_line_with_stat(p, None, None);
                (raw, stat, branch, head_sha)
            }
            None => (None, None, None, None),
        };
        GitObserver {
            repo_root: repo_root.to_path_buf(),
            backing_root: None,
            paths,
            state: GitState::Idle,
            last_reflog_raw,
            last_reflog_stat,
            last_head_sha,
            last_branch,
        }
    }

    /// Sets or clears the pre-mount backing root alias (`/proc/<pid>/fd/<fd>`)
    /// so `.git/` reads inside `repo_root` bypass the live FUSE mount.
    pub fn set_backing_root(&mut self, alias: Option<PathBuf>) {
        self.backing_root = alias;
    }

    fn remap_git_paths(repo_root: &Path, alias: &Path, paths: &GitPaths) -> GitPaths {
        let remap = |p: &Path| match p.strip_prefix(repo_root) {
            Ok(rel) if rel.as_os_str().is_empty() => alias.to_path_buf(),
            Ok(rel) => alias.join(rel),
            Err(_) => p.to_path_buf(),
        };
        GitPaths {
            gitdir: remap(&paths.gitdir),
            commondir: remap(&paths.commondir),
        }
    }

    fn effective_paths(&self) -> Option<GitPaths> {
        let paths = self.paths.as_ref()?;
        match &self.backing_root {
            None => Some(paths.clone()),
            Some(alias) => Some(Self::remap_git_paths(&self.repo_root, alias, paths)),
        }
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

    /// Refreshes observer baselines (`last_reflog_raw`, `last_head_sha`,
    /// `last_branch`) directly from `.git` after Sheaf itself creates commits so
    /// the next [`GitObserver::poll`] does not emit a spurious external episode
    /// or duplicate `CommitFrame`.
    pub fn sync_after_commit(&mut self, store: &Store) {
        if self.paths.is_none() {
            self.paths = locate_gitdir(store.root());
        }
        let Some(paths) = self.effective_paths() else {
            return;
        };
        let (raw, stat) = read_last_reflog_line_with_stat(&paths, None, None);
        self.last_reflog_raw = raw;
        self.last_reflog_stat = stat;
        let (branch, head_sha) = read_head_info(&paths);
        self.last_head_sha = head_sha;
        self.last_branch = branch;
        if !paths.gitdir.join("index.lock").exists() {
            if let Some(reason) = detect_sequencer(&paths.gitdir) {
                self.state = GitState::GitPaused { reason };
            } else {
                self.state = GitState::Idle;
            }
        }
    }

    /// Polls `gitdir` state and reflog; when a Git episode completes (or a new
    /// reflog entry appears), stamps a Git Chapter and (for commits) a
    /// `Record::CommitFrame`.
    pub fn poll(&mut self, store: &mut Store, settle_ms: u64) -> Option<ReflogEntry> {
        let owned_paths;
        let paths: &GitPaths = match (&self.paths, &self.backing_root) {
            (None, _) => return None,
            (Some(p), None) => p,
            (Some(p), Some(alias)) => {
                owned_paths = Self::remap_git_paths(&self.repo_root, alias, p);
                &owned_paths
            }
        };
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

        // Check if `logs/HEAD` advanced using stat-guarded tail read so idle
        // polling performs zero open/read syscalls when the reflog is unchanged.
        let (latest_raw, latest_stat) = read_last_reflog_line_with_stat(
            &paths,
            self.last_reflog_stat,
            self.last_reflog_raw.as_deref(),
        );
        self.last_reflog_stat = latest_stat;
        if latest_raw.is_none() || latest_raw == self.last_reflog_raw {
            return None;
        }
        let raw = latest_raw?;
        self.last_reflog_raw = Some(raw.clone());
        let entry = parse_reflog_line(&raw)?;
        self.last_head_sha = Some(entry.new_sha.clone());

        // Record a Git Chapter and (for commits) a CommitFrame in the store.
        let (branch, _) = read_head_info(&paths);
        self.last_branch = branch.clone();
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

fn read_last_reflog_line_with_stat(
    paths: &GitPaths,
    prev_stat: Option<(u64, u64, std::time::SystemTime)>,
    prev_line: Option<&str>,
) -> (Option<String>, Option<(u64, u64, std::time::SystemTime)>) {
    let reflog_path = paths.gitdir.join("logs").join("HEAD");
    let Ok(meta) = fs::metadata(&reflog_path) else {
        return (None, None);
    };
    let len = meta.len();
    #[cfg(unix)]
    let ino = {
        use std::os::unix::fs::MetadataExt;
        meta.ino()
    };
    #[cfg(not(unix))]
    let ino = 0u64;
    let Ok(mtime) = meta.modified() else {
        return (read_last_reflog_line_tail(&reflog_path, len), None);
    };
    let stat = (len, ino, mtime);
    if prev_stat == Some(stat) {
        return (prev_line.map(str::to_owned), Some(stat));
    }
    (read_last_reflog_line_tail(&reflog_path, len), Some(stat))
}

fn read_last_reflog_line_tail(path: &Path, len: u64) -> Option<String> {
    use std::io::{Seek, SeekFrom};
    const TAIL_BYTES: u64 = 8192;
    if len == 0 {
        return None;
    }
    let mut file = fs::File::open(path).ok()?;
    let start = len.saturating_sub(TAIL_BYTES);
    let mut buf = Vec::with_capacity((len - start) as usize);
    file.seek(SeekFrom::Start(start)).ok()?;
    file.read_to_end(&mut buf).ok()?;
    // Drop trailing newlines/whitespace, then take the last non-empty line.
    while buf.last().is_some_and(|b| b.is_ascii_whitespace()) {
        buf.pop();
    }
    if buf.is_empty() {
        // Tail chunk was all whitespace; fall back to full scan if truncated.
        if start > 0 {
            let text = fs::read_to_string(path).ok()?;
            return text
                .lines()
                .rev()
                .find(|l| !l.trim().is_empty())
                .map(str::to_owned);
        }
        return None;
    }
    if let Some(pos) = buf.iter().rposition(|&b| b == b'\n') {
        let line = &buf[pos + 1..];
        return Some(String::from_utf8_lossy(line).into_owned());
    }
    if start > 0 {
        // Final line exceeded the 8 KiB tail window; read full file.
        let text = fs::read_to_string(path).ok()?;
        return text
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .map(str::to_owned);
    }
    Some(String::from_utf8_lossy(&buf).into_owned())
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

/// Scans WAL `Record::Annotation` and `Record::CommitFrame` entries to return
/// a map of `ChapterId -> git_sha` for all Chapters collapsed into Git commits.
pub fn collapsed_chapter_ids(records: &[WalRecord]) -> BTreeMap<u64, String> {
    let mut frame_shas: BTreeMap<Lsn, String> = BTreeMap::new();
    let mut out: BTreeMap<u64, String> = BTreeMap::new();
    for entry in records {
        match &entry.record {
            Record::CommitFrame { sha, .. } => {
                frame_shas.insert(entry.lsn, sha.clone());
            }
            Record::Annotation(ann) => match &ann.target {
                AnnotationTarget::Chapter(cid) => {
                    if ann.metadata.get("collapsed").map(String::as_str) == Some("false") {
                        out.remove(cid);
                    } else if ann.metadata.get("collapsed").map(String::as_str) == Some("true")
                        || ann.metadata.contains_key("commit_sha")
                    {
                        let sha = ann
                            .metadata
                            .get("commit_sha")
                            .cloned()
                            .unwrap_or_default();
                        out.insert(*cid, sha);
                    }
                }
                AnnotationTarget::CommitFrame(frame_lsn) => {
                    if let Some(raw) = ann.metadata.get("collapsed_chapters") {
                        let sha = ann
                            .metadata
                            .get("commit_sha")
                            .cloned()
                            .or_else(|| frame_shas.get(frame_lsn).cloned())
                            .unwrap_or_default();
                        for cid in parse_id_list(raw) {
                            out.insert(cid, sha.clone());
                        }
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }
    out
}

/// Returns reconstructed `CommitFrame`s alongside collapsed Chapter mappings
/// (`ChapterId -> commit_sha` and `commit_sha -> Vec<ChapterId>`) so
/// `methods.rs` / `sheaf log` can fold committed Chapters cleanly under their
/// `CommitFrame`.
pub fn commit_frame_fold_info(records: &[WalRecord]) -> CommitFrameFoldInfo {
    let frames = commit_frames(records);
    let collapsed_chapters = collapsed_chapter_ids(records);
    let mut chapters_by_commit: BTreeMap<String, Vec<ChapterId>> = BTreeMap::new();
    for (&cid, sha) in &collapsed_chapters {
        if !sha.is_empty() {
            chapters_by_commit.entry(sha.clone()).or_default().push(cid);
        }
    }
    CommitFrameFoldInfo {
        frames,
        collapsed_chapters,
        chapters_by_commit,
    }
}

fn parse_id_list(raw: &str) -> Vec<u64> {
    let trimmed = raw.trim().trim_start_matches('[').trim_end_matches(']');
    if trimmed.is_empty() {
        return Vec::new();
    }
    trimmed
        .split(',')
        .filter_map(|part| part.trim().parse::<u64>().ok())
        .collect()
}

fn format_id_list(ids: impl IntoIterator<Item = u64>) -> String {
    ids.into_iter()
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(",")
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
    observer.sync_after_commit(store);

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChapterCommitMode {
    Stack,
    Squash,
    Grouped,
}

impl ChapterCommitMode {
    fn as_str(self) -> &'static str {
        match self {
            ChapterCommitMode::Stack => "stack",
            ChapterCommitMode::Squash => "squash",
            ChapterCommitMode::Grouped => "grouped",
        }
    }
}

#[derive(Debug, Default)]
struct ParsedChapterGitArgs {
    messages: Vec<String>,
    message_file: Option<String>,
    uses_external_msg_source: bool,
    no_verify: bool,
    allow_empty: bool,
    passthrough_args: Vec<String>,
}

fn parse_chapter_git_args(args: &[String]) -> Result<ParsedChapterGitArgs, String> {
    let mut parsed = ParsedChapterGitArgs::default();
    let mut i = 0usize;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            return Err(
                "bare `--` and pathspec arguments are not allowed with `--chapter`; `--chapter` synthesizes commits strictly from selected Chapter masks".to_owned(),
            );
        }
        if !arg.starts_with('-') || arg == "-" {
            return Err(format!(
                "positional pathspec {arg:?} is not allowed with `--chapter`; `--chapter` synthesizes commits strictly from selected Chapter masks"
            ));
        }

        if arg.starts_with("--") {
            let opt_name = arg.split_once('=').map_or(arg.as_str(), |(k, _)| k);
            match opt_name {
                "--all" | "--include" | "--only" | "--interactive" | "--patch"
                | "--pathspec-from-file" => {
                    return Err(format!(
                        "git flag {opt_name:?} is not supported with `--chapter`; `--chapter` synthesizes commits strictly from selected Chapter masks"
                    ));
                }
                "--no-verify" => {
                    parsed.no_verify = true;
                    parsed.passthrough_args.push(arg.clone());
                }
                "--allow-empty" => {
                    parsed.allow_empty = true;
                    parsed.passthrough_args.push(arg.clone());
                }
                "--message" => {
                    if let Some((_, val)) = arg.split_once('=') {
                        parsed.messages.push(val.to_owned());
                    } else {
                        i += 1;
                        let val = args.get(i).ok_or_else(|| {
                            "git flag `--message` requires a message argument".to_owned()
                        })?;
                        parsed.messages.push(val.clone());
                    }
                }
                "--file" => {
                    let val = if let Some((_, val)) = arg.split_once('=') {
                        val.to_owned()
                    } else {
                        i += 1;
                        args.get(i)
                            .ok_or_else(|| "git flag `--file` requires a file path".to_owned())?
                            .clone()
                    };
                    if val == "-" {
                        return Err("reading commit message from stdin (`-F -`) is not supported with `--chapter`".to_owned());
                    }
                    parsed.message_file = Some(val);
                }
                "--reuse-message" | "--reedit-message" | "--fixup" | "--squash"
                | "--template" => {
                    parsed.uses_external_msg_source = true;
                    parsed.passthrough_args.push(arg.clone());
                    if !arg.contains('=') {
                        i += 1;
                        let val = args.get(i).ok_or_else(|| {
                            format!("git flag {opt_name:?} requires an argument")
                        })?;
                        parsed.passthrough_args.push(val.clone());
                    }
                }
                "--author" | "--date" | "--cleanup" | "--trailer" => {
                    parsed.passthrough_args.push(arg.clone());
                    if !arg.contains('=') {
                        i += 1;
                        let val = args.get(i).ok_or_else(|| {
                            format!("git flag {opt_name:?} requires an argument")
                        })?;
                        parsed.passthrough_args.push(val.clone());
                    }
                }
                _ => {
                    parsed.passthrough_args.push(arg.clone());
                }
            }
            i += 1;
            continue;
        }

        // Short flag or short-flag cluster (e.g., `-m`, `-sm`, `-n`, `-am`).
        let chars: Vec<char> = arg[1..].chars().collect();
        let mut prefix = String::new();
        let mut consumed_tail = false;
        for (idx, &ch) in chars.iter().enumerate() {
            match ch {
                'a' | 'i' | 'p' | 'o' => {
                    return Err(format!(
                        "git flag `-{ch}` is not supported with `--chapter`; `--chapter` synthesizes commits strictly from selected Chapter masks"
                    ));
                }
                'n' => {
                    parsed.no_verify = true;
                    prefix.push(ch);
                }
                'm' => {
                    let rest: String = chars[idx + 1..].iter().collect();
                    if !rest.is_empty() {
                        parsed.messages.push(rest);
                    } else {
                        i += 1;
                        let val = args.get(i).ok_or_else(|| {
                            "git flag `-m` requires a message argument".to_owned()
                        })?;
                        parsed.messages.push(val.clone());
                    }
                    consumed_tail = true;
                    break;
                }
                'F' => {
                    let rest: String = chars[idx + 1..].iter().collect();
                    let val = if !rest.is_empty() {
                        rest
                    } else {
                        i += 1;
                        args.get(i)
                            .ok_or_else(|| "git flag `-F` requires a file path".to_owned())?
                            .clone()
                    };
                    if val == "-" {
                        return Err("reading commit message from stdin (`-F -`) is not supported with `--chapter`".to_owned());
                    }
                    parsed.message_file = Some(val);
                    consumed_tail = true;
                    break;
                }
                'C' | 'c' | 't' => {
                    parsed.uses_external_msg_source = true;
                    let mut token = format!("-{prefix}{ch}");
                    let rest: String = chars[idx + 1..].iter().collect();
                    if !rest.is_empty() {
                        token.push_str(&rest);
                        parsed.passthrough_args.push(token);
                    } else {
                        parsed.passthrough_args.push(token);
                        i += 1;
                        let val = args.get(i).ok_or_else(|| {
                            format!("git flag `-{ch}` requires an argument")
                        })?;
                        parsed.passthrough_args.push(val.clone());
                    }
                    consumed_tail = true;
                    break;
                }
                'u' | 'S' => {
                    let mut token = format!("-{prefix}{ch}");
                    let rest: String = chars[idx + 1..].iter().collect();
                    token.push_str(&rest);
                    parsed.passthrough_args.push(token);
                    consumed_tail = true;
                    break;
                }
                other => prefix.push(other),
            }
        }
        if !consumed_tail && !prefix.is_empty() {
            parsed.passthrough_args.push(format!("-{prefix}"));
        } else if consumed_tail && !prefix.is_empty() && parsed.passthrough_args.last().is_none_or(|last| !last.starts_with(&format!("-{prefix}"))) {
            parsed.passthrough_args.push(format!("-{prefix}"));
        }
        i += 1;
    }

    if !parsed.messages.is_empty() && parsed.message_file.is_some() {
        return Err("cannot combine `-m`/`--message` and `-F`/`--file`".to_owned());
    }
    Ok(parsed)
}

struct VolatileFileGuard {
    path: PathBuf,
}

impl Drop for VolatileFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct ScratchVerifyGuard {
    path: PathBuf,
}

impl ScratchVerifyGuard {
    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchVerifyGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn next_volatile_path(sheaf_dir: &Path, prefix: &str) -> Result<PathBuf, String> {
    let dir = sheaf_dir.join("volatile");
    fs::create_dir_all(&dir)
        .map_err(|err| format!("create volatile dir {}: {err}", dir.display()))?;
    let nonce = VOLATILE_NONCE.fetch_add(1, Ordering::Relaxed);
    Ok(dir.join(format!("{prefix}-{}-{nonce}", std::process::id())))
}

fn git_head_sha_and_symref(repo_root: &Path) -> Result<(Option<String>, Option<String>), String> {
    let sym_out = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["symbolic-ref", "--quiet", "HEAD"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("failed to run git symbolic-ref HEAD: {err}"))?;
    let symref = if sym_out.status.success() {
        Some(String::from_utf8_lossy(&sym_out.stdout).trim().to_owned())
    } else {
        None
    };

    let rev_out = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["rev-parse", "--verify", "--quiet", "HEAD"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("failed to run git rev-parse HEAD: {err}"))?;
    if rev_out.status.success() {
        let sha = String::from_utf8_lossy(&rev_out.stdout).trim().to_owned();
        if sha.is_empty() {
            return Err("git rev-parse HEAD returned empty SHA".to_owned());
        }
        return Ok((Some(sha), symref));
    }

    if symref.is_some() {
        return Ok((None, symref));
    }
    let stderr = String::from_utf8_lossy(&rev_out.stderr);
    Err(format!(
        "failed to resolve Git HEAD: {}",
        if stderr.trim().is_empty() {
            "HEAD is invalid"
        } else {
            stderr.trim()
        }
    ))
}

fn check_git_index_clean(repo_root: &Path, has_head: bool) -> Result<bool, String> {
    let args: &[&str] = if has_head {
        &["diff", "--cached", "--name-only"]
    } else {
        &["ls-files", "--cached"]
    };
    let out = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("failed to inspect .git/index: {err}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!("git index check failed: {}", stderr.trim()));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().is_empty())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct GitTreeEntry {
    mode: String,
    bytes: Vec<u8>,
}

fn read_git_head_tree(repo_root: &Path) -> Result<BTreeMap<String, GitTreeEntry>, String> {
    let ls = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["ls-tree", "-r", "-z", "--full-tree", "HEAD"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("failed to run git ls-tree HEAD: {err}"))?;
    if !ls.status.success() {
        let stderr = String::from_utf8_lossy(&ls.stderr);
        return Err(format!("git ls-tree HEAD failed: {}", stderr.trim()));
    }

    let mut specs: Vec<(String, String, String)> = Vec::new();
    for raw_entry in ls.stdout.split(|&b| b == 0) {
        if raw_entry.is_empty() {
            continue;
        }
        let entry_str = std::str::from_utf8(raw_entry)
            .map_err(|_| "non-UTF-8 path in Git HEAD tree".to_owned())?;
        let Some((meta, path)) = entry_str.split_once('\t') else {
            return Err(format!("malformed git ls-tree entry: {entry_str:?}"));
        };
        if path == ".sheaf" || path.starts_with(".sheaf/") {
            continue;
        }
        let mut parts = meta.split_whitespace();
        let mode = parts
            .next()
            .ok_or_else(|| format!("missing mode in ls-tree entry {entry_str:?}"))?;
        let kind = parts
            .next()
            .ok_or_else(|| format!("missing type in ls-tree entry {entry_str:?}"))?;
        let oid = parts
            .next()
            .ok_or_else(|| format!("missing oid in ls-tree entry {entry_str:?}"))?;
        if kind != "blob" {
            return Err(format!(
                "unsupported Git object type {kind:?} at {path:?} in HEAD"
            ));
        }
        specs.push((path.to_owned(), mode.to_owned(), oid.to_owned()));
    }

    let mut tree = BTreeMap::new();
    if specs.is_empty() {
        return Ok(tree);
    }

    let mut child = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["cat-file", "--batch"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("failed to spawn git cat-file --batch: {err}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        for (_, _, oid) in &specs {
            writeln!(stdin, "{oid}")
                .map_err(|err| format!("write to git cat-file stdin: {err}"))?;
        }
    }
    let out = child
        .wait_with_output()
        .map_err(|err| format!("wait git cat-file --batch: {err}"))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!("git cat-file --batch failed: {}", stderr.trim()));
    }

    let buf = &out.stdout;
    let mut cursor = 0usize;
    for (path, mode, oid) in specs {
        let nl = buf[cursor..]
            .iter()
            .position(|&b| b == b'\n')
            .ok_or_else(|| format!("truncated git cat-file header for {path:?}"))?;
        let header = std::str::from_utf8(&buf[cursor..cursor + nl])
            .map_err(|_| format!("invalid UTF-8 header from git cat-file for {path:?}"))?;
        cursor += nl + 1;
        let mut hparts = header.split_whitespace();
        let _got_oid = hparts.next();
        let got_type = hparts.next();
        let size_str = hparts.next();
        if got_type != Some("blob") {
            return Err(format!(
                "git cat-file missing or non-blob for {oid} ({path:?}): {header:?}"
            ));
        }
        let size: usize = size_str
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("invalid size in git cat-file header {header:?}"))?;
        if cursor + size > buf.len() {
            return Err(format!("truncated git cat-file body for {path:?}"));
        }
        let bytes = buf[cursor..cursor + size].to_vec();
        cursor += size;
        if cursor < buf.len() && buf[cursor] == b'\n' {
            cursor += 1;
        }
        tree.insert(path, GitTreeEntry { mode, bytes });
    }
    Ok(tree)
}

fn git_mode_for_resolved(resolved: &Resolved) -> &'static str {
    match resolved.kind {
        ContentKind::Symlink => "120000",
        _ => {
            if (resolved.mode.unwrap_or(DEFAULT_FILE_MODE) & 0o111) != 0 {
                "100755"
            } else {
                "100644"
            }
        }
    }
}

fn scopes_overlap(
    a: &ActorScope,
    b: &ActorScope,
    actors: &sheaf_core::timeline::ActorRegistry,
) -> bool {
    match (a, b) {
        (ActorScope::All, _) | (_, ActorScope::All) => true,
        (ActorScope::Actor(a), ActorScope::Actor(b)) => {
            if a == b {
                return true;
            }
            match (actors.name(*a), actors.name(*b)) {
                (Some(na), Some(nb)) => {
                    sheaf_core::chapter::actor_matches_hierarchy(na, nb)
                        || sheaf_core::chapter::actor_matches_hierarchy(nb, na)
                }
                _ => false,
            }
        }
        (ActorScope::Session(a), ActorScope::Session(b)) => a == b,
        _ => false,
    }
}

fn chapter_span_end_bound(timeline: &Timeline, chapter: &Chapter) -> Lsn {
    timeline
        .chapters()
        .iter()
        .filter(|other| {
            other.view_id == 0
                && other.lsn > chapter.lsn
                && scopes_overlap(&other.scope, &chapter.scope, timeline.actors())
        })
        .map(|other| other.lsn)
        .min()
        .unwrap_or(u64::MAX)
}

fn resolve_chapters_for_commit(
    timeline: &Timeline,
    queries: &[String],
    collapsed: &BTreeMap<u64, String>,
) -> Result<Vec<Chapter>, String> {
    if queries.is_empty() {
        return Err("at least one chapter must be specified with `--chapter`".to_owned());
    }
    let mut selected: BTreeMap<ChapterId, Chapter> = BTreeMap::new();
    for raw in queries {
        let q = raw.trim();
        if q.is_empty() {
            return Err("chapter selector must not be empty".to_owned());
        }
        let mut by_id: Vec<&Chapter> = Vec::new();
        if let Some(rest) = q.strip_prefix("ch_") {
            if let Ok(id) = rest.parse::<u64>() {
                by_id.extend(timeline.chapters().iter().filter(|c| c.id == id));
            }
        } else if let Ok(id) = q.parse::<u64>() {
            by_id.extend(timeline.chapters().iter().filter(|c| c.id == id));
        }
        let mut by_label: Vec<&Chapter> = timeline
            .chapters()
            .iter()
            .filter(|c| c.label == q)
            .collect();
        if by_label.is_empty() {
            if let Some(stripped) = q.strip_prefix("chapter:") {
                by_label.extend(timeline.chapters().iter().filter(|c| c.label == stripped));
            }
        }

        let mut all_matches: BTreeMap<ChapterId, &Chapter> = BTreeMap::new();
        for c in by_id.into_iter().chain(by_label.into_iter()) {
            all_matches.insert(c.id, c);
        }
        if all_matches.is_empty() {
            return Err(format!("unknown chapter {raw:?}"));
        }
        let v0_matches: Vec<&Chapter> = all_matches
            .values()
            .copied()
            .filter(|c| c.view_id == 0)
            .collect();
        if v0_matches.is_empty() {
            let first = all_matches.values().next().expect("non-empty");
            return Err(format!(
                "chapter {raw:?} (id {}) belongs to view {}, not main view 0",
                first.id, first.view_id
            ));
        }
        let mut ch_selected: Option<&Chapter> = None;
        if v0_matches.len() > 1 {
            let uncollapsed: Vec<&Chapter> = v0_matches
                .iter()
                .copied()
                .filter(|c| !collapsed.contains_key(&c.id))
                .collect();
            if uncollapsed.len() == 1 {
                ch_selected = Some(uncollapsed[0]);
            } else {
                let candidates: Vec<String> = v0_matches
                    .iter()
                    .map(|c| format!("ch_{} (lsn {})", c.id, c.lsn))
                    .collect();
                return Err(format!(
                    "ambiguous chapter {raw:?}: matches {}; specify by ch_<id> or numeric id",
                    candidates.join(", ")
                ));
            }
        }
        let ch = ch_selected.unwrap_or(v0_matches[0]);
        if let Some(existing_sha) = collapsed.get(&ch.id) {
            return Err(format!(
                "chapter {:?} (id {}) is already collapsed into commit {existing_sha}",
                ch.label, ch.id
            ));
        }
        selected.insert(ch.id, ch.clone());
    }
    let mut out: Vec<Chapter> = selected.into_values().collect();
    out.sort_by_key(|ch| (ch.lsn, ch.id));
    Ok(out)
}

#[derive(Clone, Debug)]
struct TimelineState {
    masks: BTreeMap<FileId, Mask>,
    dir: Mask,
}

fn state_at_lsn(timeline: &Timeline, lsn: Lsn) -> Result<TimelineState, String> {
    let dir = timeline
        .dir_mask_at(0, lsn)
        .map_err(|err| format!("baseline dir_mask_at({lsn}): {err}"))?;
    let mut masks = BTreeMap::new();
    for fid in timeline.file_ids() {
        let mask = timeline
            .mask_at(0, fid, lsn)
            .map_err(|err| format!("baseline mask_at(file={fid}, lsn={lsn}): {err}"))?;
        if !mask.is_empty() {
            masks.insert(fid, mask);
        }
    }
    Ok(TimelineState { masks, dir })
}

fn compact_sheet_aliases(records: &[WalRecord]) -> BTreeMap<SheetId, SheetId> {
    let mut aliases: BTreeMap<SheetId, SheetId> = BTreeMap::new();
    for entry in records {
        if let Record::Compact {
            members, result, ..
        } = &entry.record
        {
            for id in members.iter() {
                aliases.insert(id, result.id);
            }
            for v in aliases.values_mut() {
                if members.contains(*v) {
                    *v = result.id;
                }
            }
        }
    }
    aliases
}

fn resolve_sheet_alias(aliases: &BTreeMap<SheetId, SheetId>, mut id: SheetId) -> SheetId {
    for _ in 0..64 {
        let Some(&next) = aliases.get(&id) else {
            break;
        };
        if next == id {
            break;
        }
        id = next;
    }
    id
}

fn reconstruct_commit_frame_state(
    store: &Store,
    frames: &[CommitFrameInfo],
    sha: &str,
    aliases: &BTreeMap<SheetId, SheetId>,
    visited: &mut BTreeSet<String>,
) -> Result<(TimelineState, Lsn), String> {
    if !visited.insert(sha.to_owned()) {
        return Err(format!("cycle detected while reconstructing CommitFrame {sha}"));
    }
    let frame = frames
        .iter()
        .rev()
        .find(|f| f.sha == sha)
        .ok_or_else(|| format!("CommitFrame for {sha} not found"))?;
    let timeline = store.timeline();
    let ann = timeline.commit_frame_annotation(frame.lsn);
    if let Some(ann) = ann {
        if ann.metadata.contains_key("committed_sheets")
            || ann.metadata.contains_key("base_commit_sha")
        {
            let mut state = match ann.metadata.get("base_commit_sha").map(String::as_str) {
                Some("unborn") | None => match ann
                    .metadata
                    .get("anchor_lsn")
                    .and_then(|s| s.parse::<Lsn>().ok())
                {
                    Some(anchor) if anchor > 0 => state_at_lsn(timeline, anchor)?,
                    _ => TimelineState {
                        masks: BTreeMap::new(),
                        dir: Mask::new(),
                    },
                },
                Some(parent_sha) => {
                    if frames.iter().any(|f| f.sha == parent_sha) {
                        reconstruct_commit_frame_state(
                            store,
                            frames,
                            parent_sha,
                            aliases,
                            visited,
                        )?
                        .0
                    } else if let Some(anchor) = ann
                        .metadata
                        .get("anchor_lsn")
                        .and_then(|s| s.parse::<Lsn>().ok())
                    {
                        state_at_lsn(timeline, anchor)?
                    } else {
                        return Err(format!(
                            "parent commit {parent_sha} of CommitFrame {} has no anchor_lsn",
                            frame.sha
                        ));
                    }
                }
            };
            if let Some(raw_sheets) = ann.metadata.get("committed_sheets") {
                for raw_id in parse_id_list(raw_sheets) {
                    let sid = resolve_sheet_alias(aliases, raw_id);
                    let fid = timeline.sheet_file(sid).ok_or_else(|| {
                        format!("CommitFrame {sha} references unknown sheet {sid}")
                    })?;
                    state.masks.entry(fid).or_default().insert(sid);
                }
            }
            if let Some(raw_off_sheets) = ann.metadata.get("committed_off_sheets") {
                for raw_id in parse_id_list(raw_off_sheets) {
                    let sid = resolve_sheet_alias(aliases, raw_id);
                    if let Some(fid) = timeline.sheet_file(sid) {
                        if let Some(m) = state.masks.get_mut(&fid) {
                            m.remove(sid);
                        }
                    }
                }
                state.masks.retain(|_, m| !m.is_empty());
            }
            if let Some(raw_dirops) = ann.metadata.get("committed_dirops") {
                for did in parse_id_list(raw_dirops) {
                    state.dir.insert(did);
                }
            }
            if let Some(raw_off_dirops) = ann.metadata.get("committed_off_dirops") {
                for did in parse_id_list(raw_off_dirops) {
                    state.dir.remove(did);
                }
            }
            return Ok((state, frame.end_lsn));
        }
    }
    let state = state_at_lsn(timeline, frame.end_lsn)?;
    Ok((state, frame.end_lsn))
}

/// Materializes only the `.gitignore` rule files of `state`'s projected tree
/// into a scratch directory, so `git check-ignore` evaluates the ignore rules
/// the synthesized commit will carry instead of the live worktree's (which may
/// hold uncommitted rule edits from unselected Chapters).
fn materialize_ignore_rules_scratch(
    store: &Store,
    state: &TimelineState,
) -> Result<ScratchVerifyGuard, String> {
    let scratch_path = next_volatile_path(store.sheaf_dir(), "ignore-rules")?;
    fs::create_dir(&scratch_path)
        .map_err(|err| format!("create scratch dir {}: {err}", scratch_path.display()))?;
    let guard = ScratchVerifyGuard { path: scratch_path };

    let timeline = store.timeline();
    let paths = timeline
        .dir_log()
        .path_state(&state.dir)
        .map_err(|err| format!("ignore-rule scratch path_state failed: {err}"))?;
    for (fid, entry) in paths.iter() {
        if entry.entry == EntryKind::Dir {
            continue;
        }
        let rel = entry.path.as_str();
        if rel != ".gitignore" && !rel.ends_with("/.gitignore") {
            continue;
        }
        let mask = state.masks.get(&fid).cloned().unwrap_or_default();
        if mask.is_empty() {
            continue;
        }
        let resolved = timeline
            .resolve_mask(fid, &mask, store.blobs())
            .map_err(|err| format!("resolve ignore rules {rel:?}: {err}"))?;
        let dst = join_rel_path(guard.path(), &entry.path);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("create scratch parent {}: {err}", parent.display()))?;
        }
        // Git does not follow symlinked .gitignore files.
        if resolved.kind != ContentKind::Symlink {
            fs::write(&dst, &resolved.bytes)
                .map_err(|err| format!("write scratch {}: {err}", dst.display()))?;
        }
    }
    Ok(guard)
}

/// Feeds `candidates` to `git check-ignore --no-index -z --stdin` rooted at
/// `work_tree` (holding the projected rule files); `gitdir` supplies Git's
/// external excludes (`.git/info/exclude`, `core.excludesFile`).
///
/// Stdin is fed from a dedicated thread while stdout is drained concurrently,
/// so candidate lists larger than the pipe buffers cannot deadlock the
/// synchronous daemon event loop. Stdin write failures are propagated.
fn run_git_check_ignore(
    work_tree: &Path,
    gitdir: &Path,
    candidates: &[String],
) -> Result<BTreeSet<String>, String> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(work_tree)
        .arg("--git-dir")
        .arg(gitdir)
        .arg("--work-tree")
        .arg(work_tree)
        .args(["check-ignore", "--no-index", "-z", "--stdin"])
        .env_remove("GIT_INDEX_FILE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("failed to spawn git check-ignore: {err}"))?;

    let stdin = child.stdin.take().expect("piped stdin");
    let (output, written) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || -> std::io::Result<()> {
            let mut input = std::io::BufWriter::new(stdin);
            for path in candidates {
                input.write_all(path.as_bytes())?;
                input.write_all(&[0])?;
            }
            input.flush()
        });
        // Drain stdout and stderr concurrently, even when both pipes fill.
        (child.wait_with_output(), writer.join())
    });
    let output = output.map_err(|e| format!("git check-ignore failed: {e}"))?;
    if !matches!(output.status.code(), Some(0 | 1)) {
        return Err(format!("git check-ignore failed: {}", String::from_utf8_lossy(&output.stderr).trim()));
    }
    written.map_err(|_| "git check-ignore input writer panicked")?
        .map_err(|e| format!("write git check-ignore input: {e}"))?;
    // Both input and output are NUL-delimited Git paths. A backslash is
    // a literal filename byte on POSIX, not a separator.
    let paths = std::str::from_utf8(&output.stdout).map_err(|e| e.to_string())?;
    Ok(paths.split_terminator('\0').map(str::to_owned).collect())
}

/// Evaluates Git's ignore rules for repo-relative `candidates` against the
/// `.gitignore` files contained in `state`'s projected tree plus Git's
/// external excludes. The live working tree — its uncommitted rule edits and
/// `.sheaf/ignore` overrides — is never consulted, so the result describes
/// what Git will do with the synthesized commit rather than what the checkout
/// currently looks like.
fn git_ignored_paths_in_state(
    repo_root: &Path,
    gitdir: &Path,
    store: &Store,
    state: &TimelineState,
    candidates: &[String],
) -> Result<BTreeSet<String>, String> {
    if candidates.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut gitdir = gitdir.to_path_buf();
    if !gitdir.is_absolute() {
        gitdir = repo_root.join(&gitdir);
    }
    let scratch = materialize_ignore_rules_scratch(store, state)?;
    run_git_check_ignore(scratch.path(), &gitdir, candidates)
}

fn verify_state_matches_git_head(
    repo_root: &Path,
    store: &Store,
    state: &TimelineState,
    head_tree: &BTreeMap<String, GitTreeEntry>,
) -> Result<(), String> {
    let timeline = store.timeline();
    let paths = timeline
        .dir_log()
        .path_state(&state.dir)
        .map_err(|err| format!("baseline path_state invalid: {err}"))?;

    let mut expected_files: BTreeMap<String, (String, Vec<u8>)> = BTreeMap::new();
    for (fid, entry) in paths.iter() {
        if entry.entry == EntryKind::Dir {
            continue;
        }
        let mask = state.masks.get(&fid).cloned().unwrap_or_default();
        if mask.is_empty() {
            return Err(format!(
                "baseline file {:?} has empty mask",
                entry.path.as_str()
            ));
        }
        let resolved = timeline
            .resolve_mask(fid, &mask, store.blobs())
            .map_err(|err| format!("resolve baseline file {:?}: {err}", entry.path.as_str()))?;
        let mode = git_mode_for_resolved(&resolved).to_owned();
        expected_files.insert(entry.path.as_str().to_owned(), (mode, resolved.bytes));
    }

    // Batch-check only mismatched paths against Git's own ignore rules as the
    // projected baseline carries them — its `.gitignore` files plus Git's
    // external excludes — never the live worktree's rule files or
    // `.sheaf/ignore` overrides.
    let mut mismatch_candidates: Vec<String> = Vec::new();
    for path in expected_files.keys() {
        if !head_tree.contains_key(path) {
            mismatch_candidates.push(path.clone());
        }
    }
    for path in head_tree.keys() {
        if !expected_files.contains_key(path) {
            mismatch_candidates.push(path.clone());
        }
    }
    let gitdir = locate_gitdir(repo_root)
        .ok_or_else(|| "repository is not a Git repository".to_owned())?
        .gitdir;
    let ignored_mismatches =
        git_ignored_paths_in_state(repo_root, &gitdir, store, state, &mismatch_candidates)?;

    for (path, (exp_mode, exp_bytes)) in &expected_files {
        let Some(git_entry) = head_tree.get(path) else {
            if ignored_mismatches.contains(path) {
                continue;
            }
            return Err(format!(
                "tracked baseline file {path:?} is missing from Git HEAD"
            ));
        };
        if &git_entry.mode != exp_mode {
            return Err(format!(
                "Git HEAD mode mismatch at {path:?}: Git has {}, Sheaf baseline expects {}",
                git_entry.mode, exp_mode
            ));
        }
        if &git_entry.bytes != exp_bytes {
            return Err(format!(
                "Git HEAD content drifted from Sheaf baseline at {path:?}"
            ));
        }
    }
    for path in head_tree.keys() {
        if !expected_files.contains_key(path) {
            if ignored_mismatches.contains(path) {
                continue;
            }
            return Err(format!(
                "Git HEAD tracks {path:?}, which is absent from Sheaf's baseline"
            ));
        }
    }
    Ok(())
}

fn resolve_head_anchor(
    store: &Store,
    head_sha: Option<&str>,
    first_chapter: &Chapter,
) -> Result<(TimelineState, Lsn, BTreeSet<String>), String> {
    let frames = commit_frames(store.records());
    let Some(sha) = head_sha else {
        if !frames.is_empty() {
            return Err(
                "Git HEAD is unborn, but Sheaf WAL already contains CommitFrame records".to_owned(),
            );
        }
        return Ok((
            TimelineState {
                masks: BTreeMap::new(),
                dir: Mask::new(),
            },
            0,
            BTreeSet::new(),
        ));
    };

    let head_tree = read_git_head_tree(store.root())?;
    let head_tracked: BTreeSet<String> = head_tree.keys().cloned().collect();

    if !frames.is_empty() {
        if !frames.iter().any(|f| f.sha == sha) {
            let latest = &frames.last().expect("non-empty");
            return Err(format!(
                "Git HEAD ({sha}) does not match any Sheaf CommitFrame (latest CommitFrame is {} at Lsn {})",
                latest.sha, latest.lsn
            ));
        }
        let aliases = compact_sheet_aliases(store.records());
        let mut visited = BTreeSet::new();
        let (state, anchor_lsn) =
            reconstruct_commit_frame_state(store, &frames, sha, &aliases, &mut visited)?;
        verify_state_matches_git_head(store.root(), store, &state, &head_tree).map_err(|err| {
            format!("Git HEAD ({sha}) drifted from Sheaf CommitFrame anchor: {err}")
        })?;
        return Ok((state, anchor_lsn, head_tracked));
    }

    // No CommitFrames yet: check Import marker and baseline before first_chapter.
    let mut import_lsn: Option<Lsn> = None;
    for entry in store.records() {
        if let Record::Import { git_head, .. } = &entry.record {
            if let Some(imp_sha) = git_head {
                if imp_sha != sha {
                    return Err(format!(
                        "Git HEAD ({sha}) does not match Sheaf Import git_head ({imp_sha})"
                    ));
                }
            }
            if entry.lsn <= first_chapter.lsn || import_lsn.is_none() {
                import_lsn = Some(entry.lsn);
            }
        }
    }

    let mut candidates: Vec<Lsn> = Vec::new();
    if let Some(imp) = import_lsn {
        if imp <= first_chapter.lsn {
            candidates.push(imp);
        }
    }
    if !candidates.contains(&first_chapter.lsn) {
        candidates.push(first_chapter.lsn);
    }
    let pre_ch = first_chapter.lsn.saturating_sub(1);
    if !candidates.contains(&pre_ch) {
        candidates.push(pre_ch);
    }

    let mut last_err = None;
    for cand_lsn in candidates {
        match state_at_lsn(store.timeline(), cand_lsn) {
            Ok(state) => {
                match verify_state_matches_git_head(store.root(), store, &state, &head_tree) {
                    Ok(()) => return Ok((state, cand_lsn, head_tracked)),
                    Err(err) => last_err = Some(err),
                }
            }
            Err(err) => last_err = Some(err),
        }
    }

    Err(format!(
        "Git HEAD ({sha}) drifted from Sheaf baseline before chapter {:?}: {}",
        first_chapter.label,
        last_err.unwrap_or_else(|| "no matching baseline".to_owned())
    ))
}

#[derive(Clone, Debug)]
struct ChapterDelta {
    chapter: Chapter,
    from_lsn: Lsn,
    to_lsn: Lsn,
    on_sheets: Vec<SheetId>,
    off_sheets: Vec<SheetId>,
    on_dirops: Vec<DirOpId>,
    off_dirops: Vec<DirOpId>,
}

fn select_chapter_delta(store: &Store, ch: &Chapter, all_actors: bool) -> Result<ChapterDelta, String> {
    let timeline = store.timeline();
    let end_bound = chapter_span_end_bound(timeline, ch);
    let last_lsn = timeline.last_lsn();
    let ch_end = end_bound.min(last_lsn).max(ch.lsn);
    let (raw_sheets, raw_dirops) = timeline
        .chapter_span_selection(0, ch, all_actors)
        .map_err(|err| format!("select chapter {:?}: {err}", ch.label))?;

    let dir_at_end = if end_bound == u64::MAX {
        timeline
            .dir_mask(0)
            .map_err(|err| format!("view 0 dir_mask: {err}"))?
    } else {
        timeline
            .dir_mask_at(0, ch_end)
            .map_err(|err| format!("chapter {:?} dir_mask_at({ch_end}): {err}", ch.label))?
    };

    let mut mask_cache: BTreeMap<FileId, Mask> = BTreeMap::new();
    let mut on_sheets = Vec::new();
    for sid in raw_sheets {
        let fid = timeline
            .sheet_file(sid)
            .ok_or_else(|| format!("unknown sheet {sid} in chapter {:?}", ch.label))?;
        let mask_end = if let Some(m) = mask_cache.get(&fid) {
            m
        } else {
            let m = if end_bound == u64::MAX {
                timeline.mask(0, fid).unwrap_or_default()
            } else {
                timeline
                    .mask_at(0, fid, ch_end)
                    .map_err(|err| format!("chapter {:?} mask_at(file={fid}, lsn={ch_end}): {err}", ch.label))?
            };
            mask_cache.entry(fid).or_insert(m)
        };
        if mask_end.contains(sid) {
            on_sheets.push(sid);
        }
    }

    let mut on_dirops: Vec<DirOpId> = raw_dirops
        .into_iter()
        .filter(|did| dir_at_end.contains(*did))
        .collect();

    // Also include explicit Undo/Redo/Rewind `off` transitions inside the chapter span
    // when the chapter spans all actors.
    let mut off_sheets = Vec::new();
    let mut off_dirops = Vec::new();
    if all_actors || matches!(ch.scope, ActorScope::All) {
        let mut committed_txns: BTreeSet<Lsn> = BTreeSet::new();
        for entry in store.records() {
            if let Record::TxnCommit { txn, .. } = &entry.record {
                committed_txns.insert(*txn);
            }
        }
        for entry in store.records() {
            if entry.lsn <= ch.lsn || entry.lsn > ch_end {
                continue;
            }
            if let Record::TxnBegin(plan) = &entry.record {
                if plan.view == 0
                    && committed_txns.contains(&plan.id)
                    && matches!(plan.kind, TxnKind::Undo | TxnKind::Redo | TxnKind::Rewind)
                {
                    for fp in &plan.files {
                        for &sid in &fp.off {
                            let mask_end = mask_cache.entry(fp.file).or_insert_with(|| {
                                if end_bound == u64::MAX {
                                    timeline.mask(0, fp.file).unwrap_or_default()
                                } else {
                                    timeline.mask_at(0, fp.file, ch_end).unwrap_or_default()
                                }
                            });
                            if !mask_end.contains(sid) && !off_sheets.contains(&sid) {
                                off_sheets.push(sid);
                            }
                        }
                        for &sid in &fp.on {
                            let mask_end = mask_cache.entry(fp.file).or_insert_with(|| {
                                if end_bound == u64::MAX {
                                    timeline.mask(0, fp.file).unwrap_or_default()
                                } else {
                                    timeline.mask_at(0, fp.file, ch_end).unwrap_or_default()
                                }
                            });
                            if mask_end.contains(sid) && !on_sheets.contains(&sid) {
                                on_sheets.push(sid);
                            }
                        }
                    }
                    for &did in &plan.dir.off {
                        if !dir_at_end.contains(did) && !off_dirops.contains(&did) {
                            off_dirops.push(did);
                        }
                    }
                    for &did in &plan.dir.on {
                        if dir_at_end.contains(did) && !on_dirops.contains(&did) {
                            on_dirops.push(did);
                        }
                    }
                }
            }
        }
    }

    on_sheets.sort_unstable();
    on_sheets.dedup();
    off_sheets.sort_unstable();
    off_sheets.dedup();
    let mut sorted_dirops = on_dirops;
    sorted_dirops.sort_unstable();
    sorted_dirops.dedup();
    off_dirops.sort_unstable();
    off_dirops.dedup();

    let max_selected_lsn = on_sheets
        .iter()
        .copied()
        .chain(sorted_dirops.iter().copied())
        .max()
        .unwrap_or(ch.lsn);
    let to_lsn = ch_end.max(max_selected_lsn);

    Ok(ChapterDelta {
        chapter: ch.clone(),
        from_lsn: ch.lsn,
        to_lsn,
        on_sheets,
        off_sheets,
        on_dirops: sorted_dirops,
        off_dirops,
    })
}

fn apply_chapter_delta(
    timeline: &Timeline,
    state: &mut TimelineState,
    delta: &ChapterDelta,
) -> Result<(), String> {
    for &sid in &delta.off_sheets {
        if let Some(fid) = timeline.sheet_file(sid) {
            if let Some(m) = state.masks.get_mut(&fid) {
                m.remove(sid);
            }
        }
    }
    for &sid in &delta.on_sheets {
        let fid = timeline
            .sheet_file(sid)
            .ok_or_else(|| format!("unknown sheet {sid}"))?;
        state.masks.entry(fid).or_default().insert(sid);
    }
    state.masks.retain(|_, m| !m.is_empty());

    for &did in &delta.off_dirops {
        state.dir.remove(did);
    }
    for &did in &delta.on_dirops {
        state.dir.insert(did);
    }
    Ok(())
}

#[derive(Clone, Debug)]
struct MaterializedFileUpdate {
    path: String,
    mode: &'static str,
    bytes: Vec<u8>,
}

#[derive(Clone, Debug)]
struct PlannedCommitStep {
    chapters: Vec<Chapter>,
    from_lsn: Lsn,
    to_lsn: Lsn,
    /// Git-visible projection of the commit state: Sheaf's local commit state
    /// minus untracked files its own ignore rules exclude. Drives the verify
    /// hook so it validates exactly the tree Git will build.
    git_state: TimelineState,
    committed_sheets: Vec<SheetId>,
    committed_off_sheets: Vec<SheetId>,
    committed_dirops: Vec<DirOpId>,
    committed_off_dirops: Vec<DirOpId>,
    per_chapter_sheets: BTreeMap<ChapterId, Vec<SheetId>>,
    changed_files: Vec<String>,
    removed_paths: Vec<String>,
    updated_files: Vec<MaterializedFileUpdate>,
    message: String,
    single_external_ref: Option<String>,
    external_refs: Vec<String>,
}

fn validate_step_hazards_and_diff(
    store: &Store,
    prev: &TimelineState,
    commit: &TimelineState,
    live: &TimelineState,
    git_tracked: &BTreeSet<String>,
) -> Result<(Vec<String>, Vec<String>, Vec<MaterializedFileUpdate>), String> {
    let timeline = store.timeline();

    // 1. Check DirOp transition hazards on both boundaries.
    let empty_occ = BTreeSet::new();
    let mut hazards: Vec<Hazard> = Vec::new();
    hazards.extend(check_transition(
        timeline.dir_log(),
        &prev.dir,
        &commit.dir,
        &empty_occ,
    ));
    hazards.extend(check_transition(
        timeline.dir_log(),
        &commit.dir,
        &live.dir,
        &empty_occ,
    ));

    // 2. Validate PathState of commit_state and cross-check File/Dir consistency.
    let prev_paths = timeline
        .dir_log()
        .path_state(&prev.dir)
        .map_err(|err| format!("previous commit path state invalid: {err}"))?;
    let commit_paths = timeline
        .dir_log()
        .path_state(&commit.dir)
        .map_err(|err| format!("commit path state invalid: {err}"))?;

    for (&fid, mask) in &commit.masks {
        if mask.is_empty() {
            continue;
        }
        let has_any_on_dirop = timeline
            .dir_log()
            .ops_for(fid)
            .iter()
            .any(|op| commit.dir.contains(op.id));
        if !has_any_on_dirop {
            let live_path = timeline
                .path_state(0)
                .ok()
                .and_then(|ps| ps.path_of(fid).map(|p| p.as_str().to_owned()));
            return Err(format!(
                "cannot commit chapter(s): file {} ({}) has selected Sheets, but its creation DirOp belongs to an unselected chapter or actor",
                fid,
                live_path.as_deref().unwrap_or("<untracked>")
            ));
        }
    }
    for (fid, entry) in commit_paths.iter() {
        if entry.entry == EntryKind::File
            && commit.masks.get(&fid).is_none_or(|m| m.is_empty())
        {
            return Err(format!(
                "cannot commit chapter(s): live path {:?} (file {}) would have an empty content mask",
                entry.path.as_str(),
                fid
            ));
        }
    }

    // 3. Check mask transition hazards on (prev -> commit), (commit -> live),
    // and counterfactual omission (live -> commit) for every involved file.
    let mut all_files: BTreeSet<FileId> = BTreeSet::new();
    all_files.extend(prev.masks.keys().copied());
    all_files.extend(commit.masks.keys().copied());
    all_files.extend(live.masks.keys().copied());

    let mut touched_files: BTreeSet<FileId> = BTreeSet::new();
    for &fid in &all_files {
        let mp = prev.masks.get(&fid).cloned().unwrap_or_default();
        let mc = commit.masks.get(&fid).cloned().unwrap_or_default();
        let ml = live.masks.get(&fid).cloned().unwrap_or_default();
        if mp != mc || prev_paths.path_of(fid) != commit_paths.path_of(fid) {
            touched_files.insert(fid);
        }
        for (a, b) in [(&mp, &mc), (&mc, &ml), (&ml, &mc)] {
            if a == b {
                continue;
            }
            let file_hazards = timeline
                .check_mask_transition_hazards(fid, a, b, store.blobs())
                .map_err(|err| format!("hazard check failed for file {fid}: {err}"))?;
            hazards.extend(file_hazards);
        }
    }

    hazards.sort();
    hazards.dedup();
    if !hazards.is_empty() {
        let details: Vec<Value> = hazards
            .iter()
            .map(|h| crate::error::hazard_json_with_timeline(h, Some(timeline)))
            .collect();
        let summary = details
            .iter()
            .map(|d| {
                let kind = d["kind"].as_str().unwrap_or("hazard");
                let path = d["path"].as_str().unwrap_or("<unknown>");
                format!("{kind} at {path}")
            })
            .collect::<Vec<_>>()
            .join("; ");
        return Err(format!(
            "chapter commit refused due to {} transition hazard(s): {summary} | details={}",
            hazards.len(),
            serde_json::to_string(&details).unwrap_or_else(|_| "[]".to_owned())
        ));
    }

    // 4. Verify View 0 open_conflicts do not block files involved in this transition.
    let conflicts = timeline
        .open_conflicts(0)
        .map_err(|err| format!("check open conflicts: {err}"))?;
    let blocking: Vec<String> = conflicts
        .iter()
        .filter(|c| {
            touched_files.contains(&c.file)
                || commit
                    .masks
                    .get(&c.file)
                    .is_some_and(|m| m.contains(c.sheet))
        })
        .map(|c| {
            let p = c
                .path
                .as_ref()
                .map(|r| r.as_str())
                .unwrap_or("<untracked>");
            format!("{p} (lines {}..{})", c.lines.start, c.lines.end)
        })
        .collect();
    if !blocking.is_empty() {
        return Err(format!(
            "cannot commit chapter(s): open conflict markers remain in {}",
            blocking.join(", ")
        ));
    }

    // 5. Compute exact Git index delta between prev_paths/prev_masks and commit_paths/commit_masks.
    let mut prev_file_map: BTreeMap<String, (FileId, Mask)> = BTreeMap::new();
    for (fid, entry) in prev_paths.iter() {
        if entry.entry == EntryKind::Dir {
            continue;
        }
        let mask = prev.masks.get(&fid).cloned().unwrap_or_default();
        prev_file_map.insert(entry.path.as_str().to_owned(), (fid, mask));
    }

    let mut commit_file_map: BTreeMap<String, (FileId, Mask)> = BTreeMap::new();
    for (fid, entry) in commit_paths.iter() {
        if entry.entry == EntryKind::Dir {
            continue;
        }
        let mask = commit.masks.get(&fid).cloned().unwrap_or_default();
        commit_file_map.insert(entry.path.as_str().to_owned(), (fid, mask));
    }

    let mut changed_set: BTreeSet<String> = BTreeSet::new();
    let mut removed_paths: Vec<String> = Vec::new();
    let mut updated_files: Vec<MaterializedFileUpdate> = Vec::new();

    for path in prev_file_map.keys() {
        if git_tracked.contains(path) && !commit_file_map.contains_key(path) {
            removed_paths.push(path.clone());
            changed_set.insert(path.clone());
        }
    }

    for (path, (fid, commit_mask)) in &commit_file_map {
        let resolved = timeline
            .resolve_mask(*fid, commit_mask, store.blobs())
            .map_err(|err| format!("resolve {path:?}: {err}"))?;
        let new_mode = git_mode_for_resolved(&resolved);

        let needs_update = match prev_file_map.get(path) {
            None => true,
            Some((prev_fid, prev_mask)) => {
                if !git_tracked.contains(path) {
                    // Git does not track this path yet (e.g. its ignore rule
                    // was removed by this commit): stage it even when Sheaf's
                    // mask is unchanged, or it would never reach HEAD.
                    true
                } else if prev_fid == fid && prev_mask == commit_mask {
                    false
                } else if prev_mask.is_empty() {
                    true
                } else {
                    let prev_resolved = timeline
                        .resolve_mask(*prev_fid, prev_mask, store.blobs())
                        .map_err(|err| format!("resolve previous {path:?}: {err}"))?;
                    let prev_mode = git_mode_for_resolved(&prev_resolved);
                    prev_mode != new_mode || prev_resolved.bytes != resolved.bytes
                }
            }
        };
        if needs_update {
            changed_set.insert(path.clone());
            updated_files.push(MaterializedFileUpdate {
                path: path.clone(),
                mode: new_mode,
                bytes: resolved.bytes,
            });
        }
    }

    Ok((
        changed_set.into_iter().collect(),
        removed_paths,
        updated_files,
    ))
}

fn build_commit_message(
    store: &Store,
    chapters: &[Chapter],
    changed_count: usize,
    mode: ChapterCommitMode,
    total_commits: usize,
    parsed_args: &ParsedChapterGitArgs,
    override_message: Option<&str>,
) -> Result<(String, Option<String>, Vec<String>), String> {
    let mut unique_ext_refs: Vec<String> = Vec::new();
    for ch in chapters {
        if let Some(ext_ref) = store
            .timeline()
            .chapter_annotation(ch.id)
            .and_then(|ann| ann.external_ref.as_deref())
            .filter(|s| !s.trim().is_empty())
        {
            if !unique_ext_refs.iter().any(|r| r == ext_ref) {
                unique_ext_refs.push(ext_ref.to_owned());
            }
        }
    }
    let single_external_ref = if unique_ext_refs.len() == 1 {
        Some(unique_ext_refs[0].clone())
    } else {
        None
    };

    let base_body = if let Some(explicit) = override_message {
        explicit.to_owned()
    } else if let Some(ref file_path) = parsed_args.message_file {
        let p = Path::new(file_path);
        let full = if p.is_absolute() {
            p.to_path_buf()
        } else {
            store.root().join(p)
        };
        fs::read_to_string(&full)
            .map_err(|err| format!("read commit message file {}: {err}", full.display()))?
    } else if !parsed_args.messages.is_empty() {
        let joined = parsed_args.messages.join("\n\n");
        if mode == ChapterCommitMode::Stack && total_commits > 1 {
            let suffix = format!(" [ch:{}]", chapters[0].label);
            if let Some((first, rest)) = joined.split_once('\n') {
                format!("{first}{suffix}\n{rest}")
            } else {
                format!("{joined}{suffix}")
            }
        } else {
            joined
        }
    } else if chapters.len() == 1 {
        format!(
            "sheaf: commit chapter {} ({} file{})",
            chapters[0].label,
            changed_count,
            if changed_count == 1 { "" } else { "s" }
        )
    } else {
        let labels: Vec<&str> = chapters.iter().map(|c| c.label.as_str()).collect();
        format!(
            "sheaf: squash {} chapters ({}) ({} file{})",
            chapters.len(),
            labels.join(", "),
            changed_count,
            if changed_count == 1 { "" } else { "s" }
        )
    };

    let mut msg = base_body.trim_end_matches(&['\r', '\n'][..]).to_owned();
    if !msg.is_empty() {
        msg.push_str("\n\n");
    }
    for ch in chapters {
        msg.push_str(&format!("Sheaf-Chapter: {}\n", ch.label));
    }
    for ext in &unique_ext_refs {
        msg.push_str(&format!("Sheaf-External-Ref: {ext}\n"));
    }
    Ok((msg, single_external_ref, unique_ext_refs))
}

fn check_compaction_safety_preflight(
    store: &Store,
    selected: &[Chapter],
    deltas: &[ChapterDelta],
    squash_history: bool,
) -> Result<(), String> {
    let timeline = store.timeline();
    let selected_ids: BTreeSet<ChapterId> = selected.iter().map(|c| c.id).collect();
    let selected_sheets: BTreeSet<SheetId> =
        deltas.iter().flat_map(|d| d.on_sheets.iter().copied()).collect();
    let selected_dirops: BTreeSet<DirOpId> =
        deltas.iter().flat_map(|d| d.on_dirops.iter().copied()).collect();

    if squash_history {
        let span_start = selected[0].lsn;
        let span_end = deltas.last().map(|d| d.to_lsn).unwrap_or(span_start);
        for ch_other in timeline.chapters() {
            if ch_other.view_id != 0 || ch_other.lsn <= span_start || ch_other.lsn >= span_end {
                continue;
            }
            if !selected_ids.contains(&ch_other.id) {
                return Err(format!(
                    "cannot squash chapter history: unselected chapter {:?} (id {}, lsn {}) intervenes in span {}..{}",
                    ch_other.label, ch_other.id, ch_other.lsn, span_start, span_end
                ));
            }
            if ch_other.pinned {
                return Err(format!(
                    "cannot squash chapter history: pinned chapter {:?} (id {}, lsn {}) intervenes in span {}..{}",
                    ch_other.label, ch_other.id, ch_other.lsn, span_start, span_end
                ));
            }
        }
        let dir_at_end = if span_end >= timeline.last_lsn() {
            timeline.dir_mask(0).unwrap_or_default()
        } else {
            timeline.dir_mask_at(0, span_end).unwrap_or_default()
        };
        for fid in timeline.file_ids() {
            let mask_at_end = if span_end >= timeline.last_lsn() {
                timeline.mask(0, fid).unwrap_or_default()
            } else {
                timeline.mask_at(0, fid, span_end).unwrap_or_default()
            };
            let Some(dag) = timeline.file_dag(fid) else {
                continue;
            };
            for sheet in dag.iter() {
                if sheet.id > span_start
                    && sheet.id <= span_end
                    && mask_at_end.contains(sheet.id)
                    && !selected_sheets.contains(&sheet.id)
                {
                    return Err(format!(
                        "cannot squash chapter history: intervening foreign/unselected edit (sheet {} on file {}) lies in span {}..{}",
                        sheet.id, fid, span_start, span_end
                    ));
                }
            }
        }
        for op in timeline.dir_log().ops() {
            if op.id > span_start
                && op.id <= span_end
                && dir_at_end.contains(op.id)
                && !selected_dirops.contains(&op.id)
            {
                return Err(format!(
                    "cannot squash chapter history: intervening foreign/unselected path edit (dirop {} on file {}) lies in span {}..{}",
                    op.id, op.file_id, span_start, span_end
                ));
            }
        }
    } else {
        for delta in deltas {
            let span_start = delta.from_lsn;
            let span_end = delta.to_lsn;
            let dir_at_end = if span_end >= timeline.last_lsn() {
                timeline.dir_mask(0).unwrap_or_default()
            } else {
                timeline.dir_mask_at(0, span_end).unwrap_or_default()
            };
            for fid in timeline.file_ids() {
                let mask_at_end = if span_end >= timeline.last_lsn() {
                    timeline.mask(0, fid).unwrap_or_default()
                } else {
                    timeline.mask_at(0, fid, span_end).unwrap_or_default()
                };
                let Some(dag) = timeline.file_dag(fid) else {
                    continue;
                };
                for sheet in dag.iter() {
                    if sheet.id > span_start
                        && sheet.id <= span_end
                        && mask_at_end.contains(sheet.id)
                        && !selected_sheets.contains(&sheet.id)
                    {
                        return Err(format!(
                            "cannot compact chapter {:?}: intervening foreign/unselected edit (sheet {} on file {}) lies in chapter span {}..{}",
                            delta.chapter.label, sheet.id, fid, span_start, span_end
                        ));
                    }
                }
            }
            for op in timeline.dir_log().ops() {
                if op.id > span_start
                    && op.id <= span_end
                    && dir_at_end.contains(op.id)
                    && !selected_dirops.contains(&op.id)
                {
                    return Err(format!(
                        "cannot compact chapter {:?}: intervening foreign/unselected path edit (dirop {} on file {}) lies in chapter span {}..{}",
                        delta.chapter.label, op.id, op.file_id, span_start, span_end
                    ));
                }
            }
        }
    }
    Ok(())
}

fn materialize_scratch_commit_tree(
    store: &Store,
    state: &TimelineState,
) -> Result<ScratchVerifyGuard, String> {
    let scratch_path = next_volatile_path(store.sheaf_dir(), "verify-commit")?;
    if scratch_path.exists() {
        let _ = fs::remove_dir_all(&scratch_path);
    }
    fs::create_dir_all(&scratch_path)
        .map_err(|err| format!("create scratch dir {}: {err}", scratch_path.display()))?;
    let guard = ScratchVerifyGuard { path: scratch_path };

    let stub = guard.path().join(".git");
    if !stub.exists() {
        crate::view_mgr::write_stub_git_boundary(guard.path())
            .map_err(|err| format!("write scratch .git stub: {err}"))?;
    }

    let timeline = store.timeline();
    let paths = timeline
        .dir_log()
        .path_state(&state.dir)
        .map_err(|err| format!("scratch path_state failed: {err}"))?;
    let mut entries: Vec<(FileId, RelPath, EntryKind)> = paths
        .iter()
        .map(|(fid, entry)| (fid, entry.path.clone(), entry.entry))
        .collect();
    entries.sort_by(|a, b| a.1.as_str().cmp(b.1.as_str()));

    for (fid, rel, kind) in entries {
        let dst = join_rel_path(guard.path(), &rel);
        if kind == EntryKind::Dir {
            fs::create_dir_all(&dst)
                .map_err(|err| format!("create scratch dir {}: {err}", dst.display()))?;
            continue;
        }
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("create scratch parent {}: {err}", parent.display()))?;
        }
        let mask = state.masks.get(&fid).cloned().unwrap_or_default();
        if mask.is_empty() {
            continue;
        }
        let resolved = timeline
            .resolve_mask(fid, &mask, store.blobs())
            .map_err(|err| format!("resolve scratch {}: {err}", rel.as_str()))?;
        match resolved.kind {
            ContentKind::Symlink => {
                #[cfg(unix)]
                {
                    let target = std::ffi::OsStr::from_bytes(&resolved.bytes);
                    symlink(target, &dst).map_err(|err| {
                        format!("create scratch symlink {}: {err}", dst.display())
                    })?;
                }
                #[cfg(windows)]
                {
                    return Err("symlink scratch verification unsupported on Windows".to_owned());
                }
            }
            _ => {
                fs::write(&dst, &resolved.bytes)
                    .map_err(|err| format!("write scratch {}: {err}", dst.display()))?;
                #[cfg(unix)]
                {
                    let perms =
                        fs::Permissions::from_mode(resolved.mode.unwrap_or(DEFAULT_FILE_MODE) & 0o7777);
                    let _ = fs::set_permissions(&dst, perms);
                }
            }
        }
    }
    Ok(guard)
}

fn populate_temp_index(
    repo_root: &Path,
    temp_idx: &Path,
    prev_sha: Option<&str>,
    removed_paths: &[String],
    updated_files: &[MaterializedFileUpdate],
) -> Result<(), String> {
    if let Some(sha) = prev_sha {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["read-tree", sha])
            .env("GIT_INDEX_FILE", temp_idx)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .map_err(|err| format!("git read-tree {sha} into temp index failed: {err}"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(format!(
                "git read-tree {sha} into temp index failed: {}",
                stderr.trim()
            ));
        }
    }

    if !removed_paths.is_empty() {
        let mut child = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["update-index", "--force-remove", "-z", "--stdin"])
            .env("GIT_INDEX_FILE", temp_idx)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|err| format!("spawn git update-index --force-remove: {err}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            for p in removed_paths {
                stdin
                    .write_all(p.as_bytes())
                    .and_then(|_| stdin.write_all(&[0]))
                    .map_err(|err| format!("write git update-index removal: {err}"))?;
            }
        }
        let out = child
            .wait_with_output()
            .map_err(|err| format!("wait git update-index --force-remove: {err}"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(format!(
                "git update-index --force-remove failed: {}",
                stderr.trim()
            ));
        }
    }

    if !updated_files.is_empty() {
        let mut index_info = Vec::new();
        for upd in updated_files {
            let mut hash_child = Command::new("git")
                .arg("-C")
                .arg(repo_root)
                .args(["hash-object", "-w", "--stdin"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|err| format!("spawn git hash-object: {err}"))?;
            if let Some(mut stdin) = hash_child.stdin.take() {
                stdin
                    .write_all(&upd.bytes)
                    .map_err(|err| format!("write git hash-object stdin: {err}"))?;
            }
            let hash_out = hash_child
                .wait_with_output()
                .map_err(|err| format!("wait git hash-object: {err}"))?;
            if !hash_out.status.success() {
                let stderr = String::from_utf8_lossy(&hash_out.stderr);
                return Err(format!("git hash-object failed: {}", stderr.trim()));
            }
            let oid = String::from_utf8_lossy(&hash_out.stdout).trim().to_owned();
            index_info.extend_from_slice(format!("{} {oid}\t{}", upd.mode, upd.path).as_bytes());
            index_info.push(0);
        }

        let mut upd_child = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["update-index", "-z", "--index-info"])
            .env("GIT_INDEX_FILE", temp_idx)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|err| format!("spawn git update-index --index-info: {err}"))?;
        if let Some(mut stdin) = upd_child.stdin.take() {
            stdin
                .write_all(&index_info)
                .map_err(|err| format!("write git update-index --index-info: {err}"))?;
        }
        let upd_out = upd_child
            .wait_with_output()
            .map_err(|err| format!("wait git update-index --index-info: {err}"))?;
        if !upd_out.status.success() {
            let stderr = String::from_utf8_lossy(&upd_out.stderr);
            return Err(format!(
                "git update-index --index-info failed: {}",
                stderr.trim()
            ));
        }
    }

    Ok(())
}

fn rollback_git_head(
    repo_root: &Path,
    orig_head_sha: Option<&str>,
    orig_head_symref: Option<&str>,
) {
    if let Some(sha) = orig_head_sha {
        let _ = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["reset", "--soft", sha])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["read-tree", "HEAD"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    } else if let Some(symref) = orig_head_symref {
        let _ = Command::new("git")
            .arg("-C")
            .arg(repo_root)
            .args(["update-ref", "-d", symref])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn run_physical_chapter_compaction(
    store: &mut Store,
    deltas: &[ChapterDelta],
    squash_history: bool,
) -> Result<usize, String> {
    let files: Vec<FileId> = store.timeline().file_ids().collect();
    let mut compacted = 0usize;
    let now = crate::capture::now_ns();

    let groups: Vec<(Lsn, Lsn, BTreeSet<SheetId>, bool)> = if squash_history {
        let span_start = deltas[0].from_lsn;
        let span_end = deltas.last().map(|d| d.to_lsn).unwrap_or(span_start);
        let sheets = deltas
            .iter()
            .flat_map(|d| d.on_sheets.iter().copied())
            .collect();
        vec![(span_start, span_end, sheets, true)]
    } else {
        deltas
            .iter()
            .map(|d| {
                (
                    d.from_lsn,
                    d.to_lsn,
                    d.on_sheets.iter().copied().collect(),
                    false,
                )
            })
            .collect()
    };

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum CompactRunKind {
        TextOps,
        NonTextWhole,
    }

    for (span_start, span_end, selected_sheets, merge_chapters) in groups {
        for &fid in &files {
            // Partition selected sheets in this file into maximal contiguous
            // `TextOps` or non-`Text` `Whole` sub-runs (`Whole{Text}` and `Meta` cannot compact).
            let mut runs: Vec<Vec<SheetId>> = Vec::new();
            {
                let Some(dag) = store.timeline().file_dag(fid) else {
                    continue;
                };
                let mut current_run: Vec<SheetId> = Vec::new();
                let mut current_kind: Option<CompactRunKind> = None;
                for sheet in dag.iter() {
                    if sheet.id <= span_start || sheet.id > span_end {
                        if current_run.len() >= 2 {
                            runs.push(std::mem::take(&mut current_run));
                        } else {
                            current_run.clear();
                        }
                        current_kind = None;
                        continue;
                    }
                    let sheet_kind = if selected_sheets.contains(&sheet.id) {
                        match &sheet.payload {
                            SheetPayload::TextOps(_) => Some(CompactRunKind::TextOps),
                            SheetPayload::Whole { kind, .. } if *kind != ContentKind::Text => {
                                Some(CompactRunKind::NonTextWhole)
                            }
                            _ => None,
                        }
                    } else {
                        None
                    };
                    match sheet_kind {
                        Some(k) if current_kind == Some(k) => current_run.push(sheet.id),
                        Some(k) => {
                            if current_run.len() >= 2 {
                                runs.push(std::mem::take(&mut current_run));
                            } else {
                                current_run.clear();
                            }
                            current_run.push(sheet.id);
                            current_kind = Some(k);
                        }
                        None => {
                            if current_run.len() >= 2 {
                                runs.push(std::mem::take(&mut current_run));
                            } else {
                                current_run.clear();
                            }
                            current_kind = None;
                        }
                    }
                }
                if current_run.len() >= 2 {
                    runs.push(current_run);
                }
            }

            for run in runs {
                let members: Mask = run.into_iter().collect();
                let ctx = store.plan_ctx().with_timestamp(now);
                let planned = match store.timeline().plan_compact_opts(
                    fid,
                    &members,
                    merge_chapters,
                    &ctx,
                ) {
                    Ok(p) => p,
                    Err(_) => continue,
                };
                store
                    .commit(planned)
                    .map_err(|err| format!("commit chapter compaction for file {fid}: {err}"))?;
                compacted += 1;
            }
        }
    }
    Ok(compacted)
}

/// Synthesizes one (`--mode squash`) or more (`--mode stack`) Git commits
/// strictly from selected Sheaf Chapters without touching `.git/index` or
/// clobbering uncommitted WIP in the live working tree.
pub fn run_sheaf_commit_chapters(
    store: &mut Store,
    observer: &mut GitObserver,
    opts: ChapterCommitOpts,
) -> Result<Value, String> {
    let repo_root = store.root().to_path_buf();
    if observer.paths.is_none() {
        observer.paths = locate_gitdir(&repo_root);
    }
    let paths = observer
        .effective_paths()
        .or_else(|| locate_gitdir(&repo_root))
        .ok_or_else(|| "repository is not a Git repository".to_owned())?;

    if let GitState::GitPaused { reason } = &observer.state {
        return Err(format!(
            "git repository is paused ({reason}); finish or abort the in-progress git operation before running `sheaf commit --chapter`"
        ));
    }
    if let Some(reason) = detect_sequencer(&paths.gitdir) {
        return Err(format!(
            "git repository has an in-progress {reason}; finish or abort it before running `sheaf commit --chapter`"
        ));
    }
    if paths.gitdir.join("index.lock").exists() {
        return Err("git index.lock is present; another git operation is active".to_owned());
    }

    let mode = if !opts.chapter_groups.is_empty() {
        ChapterCommitMode::Grouped
    } else {
        match opts.mode.trim() {
            "" | "stack" => ChapterCommitMode::Stack,
            "squash" => ChapterCommitMode::Squash,
            "grouped" => {
                return Err("mode \"grouped\" requires non-empty `chapter_groups`".to_owned());
            }
            other => {
                return Err(format!(
                    "unsupported chapter commit mode {other:?}; expected \"stack\" or \"squash\""
                ));
            }
        }
    };

    let parsed_args = parse_chapter_git_args(&opts.git_args)?;

    let (orig_head_sha, orig_head_symref) = git_head_sha_and_symref(&repo_root)?;
    if !opts.allow_staged && !check_git_index_clean(&repo_root, orig_head_sha.is_some())? {
        return Err(
            "staged changes present in .git/index; unstage them or pass --allow-staged".to_owned(),
        );
    }

    let existing_collapsed = collapsed_chapter_ids(store.records());
    let (grouped_chapters, anchor_chapter): (Vec<(Vec<Chapter>, Option<String>)>, Chapter) =
        match mode {
            ChapterCommitMode::Grouped => {
                if !opts.chapters.is_empty() {
                    return Err(
                        "commit `chapter_groups` cannot be combined with `chapters`".to_owned(),
                    );
                }
                let has_group_msg = opts.chapter_groups.iter().any(|g| g.message.is_some());
                if has_group_msg
                    && (!parsed_args.messages.is_empty()
                        || parsed_args.message_file.is_some()
                        || parsed_args.uses_external_msg_source)
                {
                    return Err(
                        "per-group `message` cannot be combined with top-level `-m`/`-F` or external message sources (`-C`, `-c`, `--reuse-message`, `--reedit-message`, `--fixup`, `--squash`, `--template`) in git_args; the previewed group message would be silently ignored by the commit"
                            .to_owned(),
                    );
                }
                let mut seen_ids: BTreeSet<ChapterId> = BTreeSet::new();
                let mut groups_out = Vec::with_capacity(opts.chapter_groups.len());
                let mut earliest: Option<Chapter> = None;
                for (gi, g) in opts.chapter_groups.iter().enumerate() {
                    if g.chapters.is_empty() {
                        return Err(format!("chapter_groups[{gi}] must not be empty"));
                    }
                    let chs = resolve_chapters_for_commit(
                        store.timeline(),
                        &g.chapters,
                        &existing_collapsed,
                    )?;
                    for ch in &chs {
                        if !seen_ids.insert(ch.id) {
                            return Err(format!(
                                "chapter {:?} (id {}) appears more than once across chapter_groups",
                                ch.label, ch.id
                            ));
                        }
                        if earliest
                            .as_ref()
                            .is_none_or(|e| (ch.lsn, ch.id) < (e.lsn, e.id))
                        {
                            earliest = Some(ch.clone());
                        }
                    }
                    groups_out.push((chs, g.message.clone()));
                }
                (groups_out, earliest.expect("at least one chapter"))
            }
            ChapterCommitMode::Stack => {
                let selected_chapters = resolve_chapters_for_commit(
                    store.timeline(),
                    &opts.chapters,
                    &existing_collapsed,
                )?;
                let earliest = selected_chapters[0].clone();
                let groups_out = selected_chapters
                    .into_iter()
                    .map(|ch| (vec![ch], None))
                    .collect();
                (groups_out, earliest)
            }
            ChapterCommitMode::Squash => {
                let selected_chapters = resolve_chapters_for_commit(
                    store.timeline(),
                    &opts.chapters,
                    &existing_collapsed,
                )?;
                let earliest = selected_chapters[0].clone();
                (vec![(selected_chapters, None)], earliest)
            }
        };

    let (anchor_state, anchor_lsn, mut git_tracked) =
        resolve_head_anchor(store, orig_head_sha.as_deref(), &anchor_chapter)?;

    let mut grouped_deltas: Vec<(Vec<ChapterDelta>, Option<String>)> =
        Vec::with_capacity(grouped_chapters.len());
    for (chs, msg) in &grouped_chapters {
        let mut ds = Vec::with_capacity(chs.len());
        for ch in chs {
            ds.push(select_chapter_delta(store, ch, opts.all_actors)?);
        }
        grouped_deltas.push((ds, msg.clone()));
    }

    if opts.compact_chapters || opts.squash_history {
        for (ds, _) in &grouped_deltas {
            let chs: Vec<Chapter> = ds.iter().map(|d| d.chapter.clone()).collect();
            check_compaction_safety_preflight(store, &chs, ds, opts.squash_history)?;
        }
    }

    let live_state = TimelineState {
        masks: store
            .timeline()
            .masks(0)
            .map_err(|err| format!("view 0 masks unavailable: {err}"))?
            .clone(),
        dir: store
            .timeline()
            .dir_mask(0)
            .map_err(|err| format!("view 0 dir mask unavailable: {err}"))?,
    };

    let mut steps: Vec<PlannedCommitStep> = Vec::new();
    let total_groups = grouped_deltas.len();
    let mut running = anchor_state.clone();
    for (ds, group_msg) in &grouped_deltas {
        let prev_state = running.clone();
        let mut per_chapter_sheets = BTreeMap::new();
        let mut group_chapters = Vec::with_capacity(ds.len());
        for delta in ds {
            apply_chapter_delta(store.timeline(), &mut running, delta)?;
            per_chapter_sheets.insert(delta.chapter.id, delta.on_sheets.clone());
            group_chapters.push(delta.chapter.clone());
        }

        let commit_state = running.clone();
        let (mut changed_files, removed_paths, mut updated_files) =
            validate_step_hazards_and_diff(
                store,
                &prev_state,
                &commit_state,
                &live_state,
                &git_tracked,
            )?;

        // Never force-stage or report gitignored local-only files that are not
        // already tracked in Git (`head_tree` / prior synthesized commits).
        // Evaluate the ignore rules the synthesized commit itself carries — its
        // projected `.gitignore` files plus Git's external excludes — never the
        // live worktree's rule files, so an unselected Chapter's rule edit
        // cannot change what this commit stages or drops.
        let mut untracked_candidates: Vec<String> = Vec::new();
        for u in &updated_files {
            if !git_tracked.contains(&u.path) {
                untracked_candidates.push(u.path.clone());
            }
        }
        let ignored_untracked = git_ignored_paths_in_state(
            &repo_root,
            &paths.gitdir,
            store,
            &commit_state,
            &untracked_candidates,
        )?;
        if !ignored_untracked.is_empty() {
            updated_files.retain(|u| !ignored_untracked.contains(&u.path));
            changed_files.retain(|p| !ignored_untracked.contains(p));
        }
        for p in &removed_paths {
            git_tracked.remove(p);
        }
        for u in &updated_files {
            git_tracked.insert(u.path.clone());
        }

        // Persist the NET mask/dir transitions between the group's starting
        // and ending states. A group may contain an edit together with its
        // undo and redo; per-chapter raw lists would then record the same
        // Sheet on both sides, and CommitFrame replay (all additions before
        // all removals) would reconstruct a stale mask that fails the next
        // commit's HEAD drift verification.
        let mut committed_sheets = Vec::new();
        let mut committed_off_sheets = Vec::new();
        let mut touched_files: BTreeSet<&FileId> = prev_state.masks.keys().collect();
        touched_files.extend(commit_state.masks.keys());
        for fid in touched_files {
            let empty = Mask::new();
            let before = prev_state.masks.get(fid).unwrap_or(&empty);
            let after = commit_state.masks.get(fid).unwrap_or(&empty);
            if before == after {
                continue;
            }
            committed_sheets.extend(after.difference(before).iter());
            committed_off_sheets.extend(before.difference(after).iter());
        }
        let committed_dirops: Vec<DirOpId> = commit_state
            .dir
            .difference(&prev_state.dir)
            .iter()
            .collect();
        let committed_off_dirops: Vec<DirOpId> = prev_state
            .dir
            .difference(&commit_state.dir)
            .iter()
            .collect();

        // Git-visible projection of this commit: Sheaf's local commit state
        // minus untracked files the commit's own ignore rules exclude. The
        // verify hook must validate exactly the tree Git will build — a hook
        // requiring a gitignored generated file has to fail.
        let mut git_state = commit_state;
        if !ignored_untracked.is_empty() {
            let commit_paths = store
                .timeline()
                .dir_log()
                .path_state(&git_state.dir)
                .map_err(|err| format!("commit path state invalid: {err}"))?;
            for (fid, entry) in commit_paths.iter() {
                if entry.entry != EntryKind::Dir
                    && ignored_untracked.contains(entry.path.as_str())
                {
                    git_state.masks.remove(&fid);
                }
            }
        }

        if changed_files.is_empty() && !parsed_args.allow_empty {
            return Err(if group_chapters.len() == 1 {
                format!(
                    "chapter {:?} (id {}) produces an empty Git commit (pass --allow-empty to force)",
                    group_chapters[0].label, group_chapters[0].id
                )
            } else {
                "selected chapters produce an empty Git commit (pass --allow-empty to force)"
                    .to_owned()
            });
        }
        let from_lsn = ds[0].from_lsn;
        let to_lsn = ds.last().map(|d| d.to_lsn).unwrap_or(from_lsn);
        let (message, single_external_ref, external_refs) = build_commit_message(
            store,
            &group_chapters,
            changed_files.len(),
            mode,
            total_groups,
            &parsed_args,
            group_msg.as_deref(),
        )?;
        steps.push(PlannedCommitStep {
            chapters: group_chapters,
            from_lsn,
            to_lsn,
            git_state,
            committed_sheets,
            committed_off_sheets,
            committed_dirops,
            committed_off_dirops,
            per_chapter_sheets,
            changed_files,
            removed_paths,
            updated_files,
            message,
            single_external_ref,
            external_refs,
        });
    }

    if opts.dry_run {
        let (branch, _) = read_head_info(&paths);
        let commits_json: Vec<Value> = steps
            .iter()
            .map(|step| {
                json!({
                    "sha": Value::Null,
                    "message": step.message,
                    "chapters": step.chapters.iter().map(|c| json!({
                        "id": c.id,
                        "label": c.label,
                        "lsn": c.lsn,
                    })).collect::<Vec<_>>(),
                    "from_lsn": step.from_lsn,
                    "to_lsn": step.to_lsn,
                    "files": step.changed_files,
                })
            })
            .collect();
        return Ok(json!({
            "root": crate::error::root_json(&repo_root),
            "dry_run": true,
            "committed": false,
            "mode": mode.as_str(),
            "head": orig_head_sha,
            "head_sha": orig_head_sha,
            "branch": branch,
            "from_lsn": steps.first().map(|s| s.from_lsn).unwrap_or(0),
            "to_lsn": steps.last().map(|s| s.to_lsn).unwrap_or(0),
            "commits": commits_json,
            "collapsed_chapters": Value::Object(serde_json::Map::new()),
            "live_worktree_preserved": true,
        }));
    }

    // Run `[verify].command` across every commit state BEFORE creating any Git commit.
    let verify_cfg = store.config().verify.clone();
    if !parsed_args.no_verify && !verify_cfg.command.trim().is_empty() {
        let cmd = verify_cfg.command.trim();
        for step in &steps {
            // Even equal Sheaf masks say nothing about untracked files on disk.
            let scratch = materialize_scratch_commit_tree(store, &step.git_state)?;
            let vres = crate::view_mgr::run_verify_hook(
                scratch.path(), &repo_root, cmd, verify_cfg.timeout_s,
            )?;
            if !vres.passed {
                let detail = if vres.stderr.trim().is_empty() {
                    vres.stdout.trim()
                } else {
                    vres.stderr.trim()
                };
                return Err(format!(
                    "verify hook `{cmd}` failed (exit {:?}, timed_out={}): {detail}",
                    vres.exit_code, vres.timed_out
                ));
            }
        }
    }

    // Create all Git commits using temporary `GIT_INDEX_FILE` inside `.sheaf/volatile/`.
    struct CreatedCommit {
        sha: String,
        parent_sha: Option<String>,
        message: String,
        step: PlannedCommitStep,
    }
    let mut created: Vec<CreatedCommit> = Vec::with_capacity(steps.len());
    let mut prev_sha = orig_head_sha.clone();

    for (step_idx, step) in steps.into_iter().enumerate() {
        let temp_idx_path = next_volatile_path(store.sheaf_dir(), "commit-index")?;
        let _idx_guard = VolatileFileGuard {
            path: temp_idx_path.clone(),
        };
        if let Err(err) = populate_temp_index(
            &repo_root,
            &temp_idx_path,
            prev_sha.as_deref(),
            &step.removed_paths,
            &step.updated_files,
        ) {
            if step_idx > 0 {
                rollback_git_head(
                    &repo_root,
                    orig_head_sha.as_deref(),
                    orig_head_symref.as_deref(),
                );
            }
            return Err(err);
        }

        let mut cmd = Command::new("git");
        cmd.arg("-C")
            .arg(&repo_root)
            .arg("commit")
            .env("GIT_INDEX_FILE", &temp_idx_path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let _msg_guard: Option<VolatileFileGuard>;
        if parsed_args.uses_external_msg_source
            && parsed_args.messages.is_empty()
            && parsed_args.message_file.is_none()
        {
            _msg_guard = None;
            cmd.args(&parsed_args.passthrough_args);
            for ch in &step.chapters {
                cmd.arg("--trailer")
                    .arg(format!("Sheaf-Chapter: {}", ch.label));
            }
            for ext in &step.external_refs {
                cmd.arg("--trailer")
                    .arg(format!("Sheaf-External-Ref: {ext}"));
            }
        } else {
            let msg_path = next_volatile_path(store.sheaf_dir(), "commit-msg")?;
            if let Err(err) = fs::write(&msg_path, step.message.as_bytes()) {
                if step_idx > 0 {
                    rollback_git_head(
                        &repo_root,
                        orig_head_sha.as_deref(),
                        orig_head_symref.as_deref(),
                    );
                }
                return Err(format!("write temporary commit message file: {err}"));
            }
            _msg_guard = Some(VolatileFileGuard {
                path: msg_path.clone(),
            });
            cmd.arg("-F").arg(&msg_path);
            cmd.args(&parsed_args.passthrough_args);
        }

        let commit_out = cmd.output().map_err(|err| {
            if step_idx > 0 {
                rollback_git_head(
                    &repo_root,
                    orig_head_sha.as_deref(),
                    orig_head_symref.as_deref(),
                );
            }
            format!("failed to run git commit: {err}")
        })?;

        if !commit_out.status.success() {
            if step_idx > 0 {
                rollback_git_head(
                    &repo_root,
                    orig_head_sha.as_deref(),
                    orig_head_symref.as_deref(),
                );
            }
            let stdout = String::from_utf8_lossy(&commit_out.stdout);
            let stderr = String::from_utf8_lossy(&commit_out.stderr);
            return Err(format!(
                "git commit failed (exit {:?}): {}",
                commit_out.status.code(),
                if stderr.trim().is_empty() {
                    stdout.trim()
                } else {
                    stderr.trim()
                }
            ));
        }

        let (new_sha_opt, _) = git_head_sha_and_symref(&repo_root)?;
        let new_sha = new_sha_opt.ok_or_else(|| "HEAD missing after git commit".to_owned())?;
        let finalized_msg = Command::new("git")
            .arg("-C")
            .arg(&repo_root)
            .args(["log", "-1", "--format=%B", &new_sha])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
            .filter(|m| !m.trim().is_empty())
            .unwrap_or_else(|| step.message.clone());

        let parent_sha = prev_sha.clone();
        prev_sha = Some(new_sha.clone());
        created.push(CreatedCommit {
            sha: new_sha,
            parent_sha,
            message: finalized_msg,
            step,
        });
    }

    // Sync real `.git/index` to `HEAD` WITHOUT touching live working tree files.
    let sync_out = Command::new("git")
        .arg("-C")
        .arg(&repo_root)
        .args(["read-tree", "HEAD"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|err| format!("failed to sync .git/index via git read-tree HEAD: {err}"))?;
    if !sync_out.status.success() {
        let stderr = String::from_utf8_lossy(&sync_out.stderr);
        return Err(format!("git read-tree HEAD failed: {}", stderr.trim()));
    }

    // Atomically publish CommitFrame + Annotation records for all created commits.
    let (branch, final_head_sha) = read_head_info(&paths);
    let final_sha = final_head_sha
        .clone()
        .or_else(|| created.last().map(|c| c.sha.clone()))
        .unwrap_or_default();

    let first_lsn = store.next_lsn();
    let mut batch: Vec<Record> = Vec::new();
    let mut frame_lsns: Vec<Lsn> = Vec::with_capacity(created.len());

    for c in &created {
        let frame_lsn = first_lsn + batch.len() as u64;
        frame_lsns.push(frame_lsn);
        batch.push(Record::CommitFrame {
            sha: c.sha.clone(),
            start_lsn: c.step.from_lsn,
            end_lsn: c.step.to_lsn,
            branch: branch.clone(),
            message: c.message.clone(),
            amended: false,
        });

        let mut frame_meta = BTreeMap::new();
        frame_meta.insert("commit_mode".to_owned(), mode.as_str().to_owned());
        frame_meta.insert("commit_sha".to_owned(), c.sha.clone());
        frame_meta.insert(
            "collapsed_chapters".to_owned(),
            format_id_list(c.step.chapters.iter().map(|ch| ch.id)),
        );
        frame_meta.insert(
            "committed_sheets".to_owned(),
            format_id_list(c.step.committed_sheets.iter().copied()),
        );
        if !c.step.committed_off_sheets.is_empty() {
            frame_meta.insert(
                "committed_off_sheets".to_owned(),
                format_id_list(c.step.committed_off_sheets.iter().copied()),
            );
        }
        if !c.step.committed_dirops.is_empty() {
            frame_meta.insert(
                "committed_dirops".to_owned(),
                format_id_list(c.step.committed_dirops.iter().copied()),
            );
        }
        if !c.step.committed_off_dirops.is_empty() {
            frame_meta.insert(
                "committed_off_dirops".to_owned(),
                format_id_list(c.step.committed_off_dirops.iter().copied()),
            );
        }
        frame_meta.insert(
            "base_commit_sha".to_owned(),
            c.parent_sha
                .clone()
                .unwrap_or_else(|| "unborn".to_owned()),
        );
        frame_meta.insert("anchor_lsn".to_owned(), anchor_lsn.to_string());
        if opts.compact_chapters {
            frame_meta.insert("compact_chapters".to_owned(), "true".to_owned());
        }
        if opts.squash_history {
            frame_meta.insert("squash_history".to_owned(), "true".to_owned());
        }

        batch.push(Record::Annotation(AnnotationRecord {
            target: AnnotationTarget::CommitFrame(frame_lsn),
            external_ref: c.step.single_external_ref.clone(),
            metadata: frame_meta,
        }));

        for ch in &c.step.chapters {
            let existing_ext_ref = store
                .timeline()
                .chapter_annotation(ch.id)
                .and_then(|ann| ann.external_ref.clone());
            let mut ch_meta = BTreeMap::new();
            ch_meta.insert("collapsed".to_owned(), "true".to_owned());
            ch_meta.insert("commit_sha".to_owned(), c.sha.clone());
            ch_meta.insert("commit_mode".to_owned(), mode.as_str().to_owned());
            let ch_sheets = c
                .step
                .per_chapter_sheets
                .get(&ch.id)
                .map(|s| format_id_list(s.iter().copied()))
                .unwrap_or_default();
            ch_meta.insert("committed_sheets".to_owned(), ch_sheets);
            ch_meta.insert("commit_frame_lsn".to_owned(), frame_lsn.to_string());
            batch.push(Record::Annotation(AnnotationRecord {
                target: AnnotationTarget::Chapter(ch.id),
                external_ref: existing_ext_ref,
                metadata: ch_meta,
            }));
        }
    }

    store
        .publish_metadata_batch(&batch)
        .map_err(|err| format!("publish CommitFrame batch: {err}"))?;

    let compacted_runs = if opts.compact_chapters || opts.squash_history {
        let mut total_compacted = 0usize;
        for (ds, _) in &grouped_deltas {
            total_compacted += run_physical_chapter_compaction(store, ds, opts.squash_history)?;
        }
        total_compacted
    } else {
        0
    };

    observer.sync_after_commit(store);

    let mut collapsed_chapters_map: BTreeMap<String, String> = BTreeMap::new();
    let mut commits_json: Vec<Value> = Vec::with_capacity(created.len());
    for (c, &frame_lsn) in created.iter().zip(frame_lsns.iter()) {
        for ch in &c.step.chapters {
            collapsed_chapters_map.insert(ch.id.to_string(), c.sha.clone());
        }
        commits_json.push(json!({
            "sha": c.sha,
            "frame_lsn": frame_lsn,
            "message": c.message,
            "chapters": c.step.chapters.iter().map(|ch| json!({
                "id": ch.id,
                "label": ch.label,
                "lsn": ch.lsn,
            })).collect::<Vec<_>>(),
            "from_lsn": c.step.from_lsn,
            "to_lsn": c.step.to_lsn,
            "files": c.step.changed_files,
        }));
    }

    Ok(json!({
        "root": crate::error::root_json(&repo_root),
        "committed": true,
        "dry_run": false,
        "mode": mode.as_str(),
        "head": final_sha,
        "sha": final_sha,
        "branch": branch,
        "frame_lsn": frame_lsns.last().copied(),
        "from_lsn": created.first().map(|c| c.step.from_lsn).unwrap_or(0),
        "to_lsn": created.last().map(|c| c.step.to_lsn).unwrap_or(0),
        "commits": commits_json,
        "collapsed_chapters": collapsed_chapters_map,
        "compacted_runs": compacted_runs,
        "live_worktree_preserved": true,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use sheaf_store::fs::RealFs;
    use tempfile::TempDir;

    #[test]
    fn check_ignore_drains_results_larger_than_the_pipe_buffers() {
        let dir = TempDir::new().unwrap();
        run_git(dir.path(), &["init", "-b", "main"]);
        fs::write(dir.path().join(".gitignore"), "gen/**\n").unwrap();
        let candidates: Vec<_> = (0..5000).map(|i| format!("gen/generated-file-{i:06}.data")).collect();
        let ignored = run_git_check_ignore(dir.path(), &dir.path().join(".git"), &candidates).unwrap();
        assert_eq!(ignored, candidates.into_iter().collect());
    }

    #[test]
    fn classifies_git_reflog_messages() {
        let line = "0000000 1234567 Dev <d@e.com> 1700000000 +0000\tcommit (amend): fix bug";
        let parsed = parse_reflog_line(line).unwrap();
        assert_eq!(parsed.kind, GitEpisodeKind::CommitAmend);
        assert_eq!(parsed.new_sha, "1234567");
        assert_eq!(
            classify_reflog_message("checkout: moving from main to feat"),
            GitEpisodeKind::Checkout
        );
        assert_eq!(
            classify_reflog_message("rebase (finish): returning to refs/heads/main"),
            GitEpisodeKind::Rebase
        );
        assert_eq!(
            classify_reflog_message("merge feature: Fast-forward"),
            GitEpisodeKind::Merge
        );
        assert_eq!(
            classify_reflog_message("reset: moving to HEAD~1"),
            GitEpisodeKind::Reset
        );
        assert_eq!(
            classify_reflog_message("cherry-pick: apply patch"),
            GitEpisodeKind::CherryPick
        );
    }

    fn run_git(repo: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Tester")
            .env("GIT_AUTHOR_EMAIL", "tester@example.com")
            .env("GIT_COMMITTER_NAME", "Tester")
            .env("GIT_COMMITTER_EMAIL", "tester@example.com")
            .stdin(Stdio::null())
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {args:?} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn init_git_and_sheaf_repo(initial_files: &[(&str, &str)]) -> (TempDir, Store, GitObserver) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        run_git(root, &["init", "-b", "main"]);
        run_git(root, &["config", "user.name", "Tester"]);
        run_git(root, &["config", "user.email", "tester@example.com"]);
        for (rel, content) in initial_files {
            let p = root.join(rel);
            if let Some(parent) = p.parent() {
                fs::create_dir_all(parent).unwrap();
            }
            fs::write(p, content).unwrap();
            run_git(root, &["add", rel]);
        }
        if !initial_files.is_empty() {
            run_git(root, &["commit", "-m", "initial commit"]);
        }

        let fs_impl: Arc<dyn sheaf_store::fs::Fs> = Arc::new(RealFs::new());
        let mut store = Store::init(fs_impl, root).expect("Store::init");
        let entries: Vec<std::io::Result<sheaf_store::import::ImportEntry>> = initial_files
            .iter()
            .map(|(rel, content)| {
                Ok(sheaf_store::import::ImportEntry {
                    path: RelPath::new(*rel).unwrap(),
                    bytes: content.as_bytes().to_vec(),
                    is_symlink: false,
                    mode: 0o100644,
                    is_dir: false,
                })
            })
            .collect();
        store.import_entries(entries).expect("import_entries");
        let observer = GitObserver::open(root);
        (dir, store, observer)
    }

    fn capture_write(store: &mut Store, rel: &str, content: &str, actor: &str) {
        let path = store.root().join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&path, content).unwrap();
        let actor_id = store.intern_actor(actor).unwrap();
        let rel_path = RelPath::new(rel).unwrap();
        let ctx = store
            .plan_ctx()
            .with_actor(actor_id)
            .with_timestamp(crate::capture::now_ns());
        let planned = store
            .timeline()
            .plan_capture(0, &rel_path, content.as_bytes(), false, 0o100644, actor_id, None, None, &ctx)
            .expect("plan_capture");
        store.commit(planned).expect("commit capture");
    }

    fn stamp_chapter_with_ext(
        store: &mut Store,
        label: &str,
        actor: Option<&str>,
        ext_ref: Option<&str>,
    ) -> Chapter {
        let scope = match actor {
            Some(name) => ActorScope::Actor(store.intern_actor(name).unwrap()),
            None => ActorScope::All,
        };
        store
            .stamp_chapter_full(
                0,
                label,
                scope,
                false,
                None,
                ext_ref.map(str::to_owned),
                BTreeMap::new(),
            )
            .expect("stamp_chapter_full")
    }

    #[test]
    fn stacked_chapter_commit_preserves_wip_and_prevents_poll_duplication() {
        let (dir, mut store, mut observer) =
            init_git_and_sheaf_repo(&[("base.txt", "base\n")]);

        let ch1 = stamp_chapter_with_ext(&mut store, "ch1", None, Some("issue-101"));
        capture_write(&mut store, "a.txt", "alpha v1\n", "agent");

        let ch2 = stamp_chapter_with_ext(&mut store, "ch2", None, Some("issue-102"));
        capture_write(&mut store, "b.txt", "beta v1\n", "agent");

        // Unrelated WIP in a third chapter + untracked WIP on disk must stay untouched!
        let _ch_wip = stamp_chapter_with_ext(&mut store, "wip", None, None);
        capture_write(&mut store, "wip.txt", "work in progress\n", "human");

        let res = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["ch1".to_owned(), "ch2".to_owned()],
                mode: "stack".to_owned(),
                ..Default::default()
            },
        )
        .expect("stacked commit succeeds");

        assert_eq!(res["committed"], json!(true));
        assert_eq!(res["dry_run"], json!(false));
        assert_eq!(res["mode"], json!("stack"));
        assert_eq!(res["live_worktree_preserved"], json!(true));

        let commits = res["commits"].as_array().unwrap();
        assert_eq!(commits.len(), 2);
        let sha1 = commits[0]["sha"].as_str().unwrap().to_owned();
        let sha2 = commits[1]["sha"].as_str().unwrap().to_owned();
        assert_ne!(sha1, sha2);

        // Verify trailers & contents of each Git commit.
        let show1 = run_git(dir.path(), &["show", "--stat", &sha1]);
        assert!(show1.contains("a.txt"), "sha1 should contain a.txt: {show1}");
        assert!(!show1.contains("b.txt"), "sha1 must not contain b.txt");
        assert!(!show1.contains("wip.txt"), "sha1 must not contain wip.txt");
        let msg1 = run_git(dir.path(), &["log", "-1", "--format=%B", &sha1]);
        assert!(msg1.contains("Sheaf-Chapter: ch1"));
        assert!(msg1.contains("Sheaf-External-Ref: issue-101"));

        let show2 = run_git(dir.path(), &["show", "--stat", &sha2]);
        assert!(show2.contains("b.txt"), "sha2 should contain b.txt: {show2}");
        assert!(!show2.contains("wip.txt"), "sha2 must not contain wip.txt");
        let msg2 = run_git(dir.path(), &["log", "-1", "--format=%B", &sha2]);
        assert!(msg2.contains("Sheaf-Chapter: ch2"));
        assert!(msg2.contains("Sheaf-External-Ref: issue-102"));

        // Live worktree wip.txt must remain completely intact and unstaged.
        assert_eq!(
            fs::read_to_string(dir.path().join("wip.txt")).unwrap(),
            "work in progress\n"
        );
        let cached = run_git(dir.path(), &["diff", "--cached", "--name-only"]);
        assert!(cached.trim().is_empty(), ".git/index must be clean: {cached}");
        let untracked = run_git(dir.path(), &["ls-files", "--others", "--exclude-standard"]);
        assert!(untracked.contains("wip.txt"), "wip.txt stays untracked WIP");

        // Collapsed annotations & CommitFrames published cleanly.
        let collapsed = collapsed_chapter_ids(store.records());
        assert_eq!(collapsed.get(&ch1.id), Some(&sha1));
        assert_eq!(collapsed.get(&ch2.id), Some(&sha2));
        assert_eq!(
            store
                .timeline()
                .chapter_annotation(ch1.id)
                .and_then(|a| a.external_ref.as_deref()),
            Some("issue-101")
        );

        let fold = commit_frame_fold_info(store.records());
        assert_eq!(fold.frames.len(), 2);
        assert_eq!(fold.chapters_by_commit.get(&sha1), Some(&vec![ch1.id]));
        assert_eq!(fold.chapters_by_commit.get(&sha2), Some(&vec![ch2.id]));

        // GitObserver::poll() must NOT emit a duplicate external episode or CommitFrame!
        let frames_before = commit_frames(store.records()).len();
        assert!(observer.poll(&mut store, 0).is_none());
        assert_eq!(commit_frames(store.records()).len(), frames_before);
    }

    #[test]
    fn squash_chapter_commit_creates_single_commit_with_all_trailers() {
        let (dir, mut store, mut observer) =
            init_git_and_sheaf_repo(&[("base.txt", "base\n")]);

        let ch1 = stamp_chapter_with_ext(&mut store, "ch1", None, Some("ref-a"));
        capture_write(&mut store, "f1.txt", "one\n", "agent");
        let ch2 = stamp_chapter_with_ext(&mut store, "ch2", None, Some("ref-b"));
        capture_write(&mut store, "f2.txt", "two\n", "agent");

        let res = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec![format!("ch_{}", ch2.id), ch1.id.to_string()],
                mode: "squash".to_owned(),
                ..Default::default()
            },
        )
        .expect("squash commit succeeds");

        assert_eq!(res["mode"], json!("squash"));
        let commits = res["commits"].as_array().unwrap();
        assert_eq!(commits.len(), 1);
        let sha = commits[0]["sha"].as_str().unwrap().to_owned();

        let show = run_git(dir.path(), &["show", "--stat", &sha]);
        assert!(show.contains("f1.txt"));
        assert!(show.contains("f2.txt"));
        let msg = run_git(dir.path(), &["log", "-1", "--format=%B", &sha]);
        assert!(msg.contains("Sheaf-Chapter: ch1"));
        assert!(msg.contains("Sheaf-Chapter: ch2"));
        assert!(msg.contains("Sheaf-External-Ref: ref-a"));
        assert!(msg.contains("Sheaf-External-Ref: ref-b"));

        let collapsed = collapsed_chapter_ids(store.records());
        assert_eq!(collapsed.get(&ch1.id), Some(&sha));
        assert_eq!(collapsed.get(&ch2.id), Some(&sha));
        assert_eq!(commit_frames(store.records()).len(), 1);
    }

    #[test]
    fn counterfactual_cherry_pick_disjoint_succeeds_and_dependent_lines_rejects() {
        // Part A: disjoint files -> cherry-picking ch2 works cleanly while ch1 stays uncommitted!
        let (dir, mut store, mut observer) =
            init_git_and_sheaf_repo(&[("base.txt", "base\n")]);
        let ch1 = stamp_chapter_with_ext(&mut store, "ch1", None, None);
        capture_write(&mut store, "only_ch1.txt", "from ch1\n", "agent");

        let ch2 = stamp_chapter_with_ext(&mut store, "ch2", None, None);
        capture_write(&mut store, "only_ch2.txt", "from ch2\n", "agent");

        let cherry = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["ch2".to_owned()],
                ..Default::default()
            },
        )
        .expect("disjoint counterfactual cherry-pick ch2 succeeds");

        let sha_ch2 = cherry["sha"].as_str().unwrap().to_owned();
        let tree_files = run_git(dir.path(), &["ls-tree", "-r", "--name-only", &sha_ch2]);
        assert!(tree_files.contains("base.txt"));
        assert!(tree_files.contains("only_ch2.txt"));
        assert!(!tree_files.contains("only_ch1.txt"));
        // only_ch1.txt stays on disk in the live worktree.
        assert_eq!(
            fs::read_to_string(dir.path().join("only_ch1.txt")).unwrap(),
            "from ch1\n"
        );

        // And we can subsequently commit ch1 on top of ch2 cleanly!
        let after = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["ch1".to_owned()],
                ..Default::default()
            },
        )
        .expect("committing ch1 after ch2 succeeds");
        let sha_ch1 = after["sha"].as_str().unwrap();
        let tree_files2 = run_git(dir.path(), &["ls-tree", "-r", "--name-only", sha_ch1]);
        assert!(tree_files2.contains("only_ch1.txt"));
        assert!(tree_files2.contains("only_ch2.txt"));
        let _ = (ch1, ch2);

        // Part B: ch2 edits lines inserted by uncommitted ch1 -> rejected by hazard check!
        let (_dir2, mut store2, mut observer2) =
            init_git_and_sheaf_repo(&[("doc.txt", "header\nfooter\n")]);
        let _ch1_b = stamp_chapter_with_ext(&mut store2, "ch1", None, None);
        capture_write(&mut store2, "doc.txt", "header\nhello world\nfooter\n", "agent");

        let _ch2_b = stamp_chapter_with_ext(&mut store2, "ch2", None, None);
        capture_write(&mut store2, "doc.txt", "header\nhello sheaf\nfooter\n", "agent");

        let head_before = run_git(_dir2.path(), &["rev-parse", "HEAD"]);
        let err = run_sheaf_commit_chapters(
            &mut store2,
            &mut observer2,
            ChapterCommitOpts {
                chapters: vec!["ch2".to_owned()],
                ..Default::default()
            },
        )
        .expect_err("dependent counterfactual cherry-pick must fail");
        assert!(
            err.contains("hazard") && (err.contains("orphaned_edit") || err.contains("resurrection_collision")),
            "expected structured hazard error, got: {err}"
        );
        assert_eq!(
            run_git(_dir2.path(), &["rev-parse", "HEAD"]),
            head_before,
            "Git HEAD must remain untouched on hazard refusal"
        );
    }

    #[test]
    fn guard_refusals_all_staged_drift_and_scratch_verify_failure() {
        let (dir, mut store, mut observer) =
            init_git_and_sheaf_repo(&[("main.txt", "v0\n")]);

        let _ch1 = stamp_chapter_with_ext(&mut store, "ch1", None, None);
        capture_write(&mut store, "ch1.txt", "one\n", "agent");

        let _ch2 = stamp_chapter_with_ext(&mut store, "ch2", None, None);
        capture_write(&mut store, "ch2.txt", "two\n", "agent");

        // 1. Unsupported git flags (`--all`, `-a`, `--`, positional pathspec) rejected.
        for bad_args in [
            vec!["--all".to_owned()],
            vec!["-a".to_owned()],
            vec!["--".to_owned(), "ch1.txt".to_owned()],
            vec!["ch1.txt".to_owned()],
        ] {
            let err = run_sheaf_commit_chapters(
                &mut store,
                &mut observer,
                ChapterCommitOpts {
                    chapters: vec!["ch1".to_owned()],
                    git_args: bad_args.clone(),
                    ..Default::default()
                },
            )
            .expect_err("unsupported git arg must fail");
            assert!(
                err.contains("--chapter"),
                "expected clear --chapter explanation for {bad_args:?}: {err}"
            );
        }

        // 2. Staged index without `--allow-staged` rejected.
        fs::write(dir.path().join("staged.txt"), "staged\n").unwrap();
        run_git(dir.path(), &["add", "staged.txt"]);
        let staged_err = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["ch1".to_owned()],
                ..Default::default()
            },
        )
        .expect_err("staged changes without --allow-staged must fail");
        assert!(staged_err.contains("--allow-staged"), "got: {staged_err}");
        run_git(dir.path(), &["reset", "HEAD", "staged.txt"]);
        let _ = fs::remove_file(dir.path().join("staged.txt"));

        // 3. Verify hook failure in scratch dir (when M_commit != M_live) blocks commit!
        // Require `ch2.txt` to exist in the verify command: committing `ch1` alone
        // materializes scratch without `ch2.txt`, so the verify hook fails in scratch!
        let cfg_path = dir.path().join(".sheaf/config.toml");
        fs::write(
            &cfg_path,
            "[verify]\ncommand = \"test -f ch2.txt\"\ntimeout_s = 15\n",
        )
        .unwrap();
        // Re-open store so config.verify is loaded.
        drop(store);
        let fs_impl: Arc<dyn sheaf_store::fs::Fs> = Arc::new(RealFs::new());
        let mut store = Store::open(fs_impl, dir.path()).expect("reopen with verify config");
        let head_before = run_git(dir.path(), &["rev-parse", "HEAD"]);
        let verify_err = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["ch1".to_owned()],
                ..Default::default()
            },
        )
        .expect_err("verify failure in scratch dir must abort before commit");
        assert!(verify_err.contains("verify hook"), "got: {verify_err}");
        assert_eq!(run_git(dir.path(), &["rev-parse", "HEAD"]), head_before);

        // Clear verify config and verify drifted HEAD detection!
        fs::write(&cfg_path, "").unwrap();
        drop(store);
        let fs_impl: Arc<dyn sheaf_store::fs::Fs> = Arc::new(RealFs::new());
        let mut store = Store::open(fs_impl, dir.path()).expect("reopen without verify");

        // External Git commit drifting HEAD away from Sheaf baseline.
        fs::write(dir.path().join("drift.txt"), "external\n").unwrap();
        run_git(dir.path(), &["add", "drift.txt"]);
        run_git(dir.path(), &["commit", "-m", "external drift"]);

        let drift_err = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["ch1".to_owned()],
                ..Default::default()
            },
        )
        .expect_err("drifted HEAD must fail");
        assert!(
            drift_err.contains("drifted") || drift_err.contains("absent from Sheaf"),
            "expected drift error, got: {drift_err}"
        );

        // 4. GitPaused refusal when MERGE_HEAD or observer paused.
        observer.state = GitState::GitPaused {
            reason: "merge".to_owned(),
        };
        let paused_err = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["ch1".to_owned()],
                ..Default::default()
            },
        )
        .expect_err("paused git observer must fail");
        assert!(paused_err.contains("paused"), "got: {paused_err}");
    }

    #[test]
    fn unborn_head_dry_run_custom_message_and_dirops_work_cleanly() {
        let (dir, mut store, mut observer) = init_git_and_sheaf_repo(&[]);

        let ch1 = stamp_chapter_with_ext(&mut store, "init_ch", None, None);
        capture_write(&mut store, "hello.txt", "hello\n", "agent");

        let ch2 = stamp_chapter_with_ext(&mut store, "mv_ch", None, None);
        // Move hello.txt -> greetings.txt inside ch2.
        let mv_ctx = store.plan_ctx().with_timestamp(crate::capture::now_ns());
        let mv_plan = store
            .timeline()
            .plan_move(
                0,
                &RelPath::new("hello.txt").unwrap(),
                &RelPath::new("greetings.txt").unwrap(),
                &mv_ctx,
            )
            .expect("plan_move");
        fs::rename(dir.path().join("hello.txt"), dir.path().join("greetings.txt")).unwrap();
        store.commit(mv_plan).expect("commit move");

        // Dry run preview leaves HEAD unborn and creates no commits or CommitFrames.
        let dry = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["init_ch".to_owned(), "mv_ch".to_owned()],
                mode: "stack".to_owned(),
                git_args: vec!["-m".to_owned(), "custom subject".to_owned()],
                dry_run: true,
                ..Default::default()
            },
        )
        .expect("dry run on unborn HEAD succeeds");
        assert_eq!(dry["dry_run"], json!(true));
        assert_eq!(dry["committed"], json!(false));
        assert!(dry["head"].is_null());
        assert_eq!(dry["commits"].as_array().unwrap().len(), 2);
        assert!(commit_frames(store.records()).is_empty());

        // Real stacked commit from unborn HEAD with custom `-m`.
        let real = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["init_ch".to_owned(), "mv_ch".to_owned()],
                mode: "stack".to_owned(),
                git_args: vec!["-m".to_owned(), "custom subject".to_owned()],
                ..Default::default()
            },
        )
        .expect("real commit from unborn HEAD succeeds");
        let commits = real["commits"].as_array().unwrap();
        assert_eq!(commits.len(), 2);
        let sha1 = commits[0]["sha"].as_str().unwrap();
        let sha2 = commits[1]["sha"].as_str().unwrap();
        let msg1 = run_git(dir.path(), &["log", "-1", "--format=%B", sha1]);
        let msg2 = run_git(dir.path(), &["log", "-1", "--format=%B", sha2]);
        assert!(msg1.contains("custom subject [ch:init_ch]"));
        assert!(msg2.contains("custom subject [ch:mv_ch]"));

        let tree2 = run_git(dir.path(), &["ls-tree", "-r", "--name-only", sha2]);
        assert!(tree2.contains("greetings.txt"));
        assert!(!tree2.contains("hello.txt"));

        let collapsed = collapsed_chapter_ids(store.records());
        assert_eq!(collapsed.get(&ch1.id).map(String::as_str), Some(sha1));
        assert_eq!(collapsed.get(&ch2.id).map(String::as_str), Some(sha2));
    }

    #[test]
    fn squash_history_rejects_intervening_foreign_edits_and_compacts_clean_runs() {
        let (_dir, mut store, mut observer) =
            init_git_and_sheaf_repo(&[("notes.txt", "start\n")]);

        // ch1 scoped to agent only; human makes an intervening edit in notes.txt!
        let _ch1 = stamp_chapter_with_ext(&mut store, "agent_work", Some("agent"), None);
        capture_write(&mut store, "notes.txt", "start\nagent1\n", "agent");
        capture_write(&mut store, "notes.txt", "start\nagent1\nhuman_foreign\n", "human");

        let foreign_err = run_sheaf_commit_chapters(
            &mut store,
            &mut observer,
            ChapterCommitOpts {
                chapters: vec!["agent_work".to_owned()],
                compact_chapters: true,
                ..Default::default()
            },
        )
        .expect_err("intervening foreign edit must reject compact_chapters");
        assert!(
            foreign_err.contains("intervening foreign"),
            "got: {foreign_err}"
        );

        // Clean repo with multiple TextOps edits across ch1 + ch2 and --squash-history.
        let (_dir2, mut store2, mut observer2) =
            init_git_and_sheaf_repo(&[("log.txt", "line0\n")]);
        let _c1 = stamp_chapter_with_ext(&mut store2, "c1", None, None);
        capture_write(&mut store2, "log.txt", "line0\nline1\n", "agent");
        capture_write(&mut store2, "log.txt", "line0\nline1\nline2\n", "agent");
        let _c2 = stamp_chapter_with_ext(&mut store2, "c2", None, None);
        capture_write(
            &mut store2,
            "log.txt",
            "line0\nline1\nline2\nline3\n",
            "agent",
        );

        let res = run_sheaf_commit_chapters(
            &mut store2,
            &mut observer2,
            ChapterCommitOpts {
                chapters: vec!["c1".to_owned(), "c2".to_owned()],
                mode: "squash".to_owned(),
                squash_history: true,
                ..Default::default()
            },
        )
        .expect("clean squash_history succeeds");
        assert_eq!(res["committed"], json!(true));
        assert!(
            res["compacted_runs"].as_u64().unwrap() >= 1,
            "expected at least one Compact record: {res}"
        );
        assert!(
            store2
                .records()
                .iter()
                .any(|r| matches!(r.record, Record::Compact { .. })),
            "expected Record::Compact in WAL"
        );
    }

    #[test]
    fn reflog_stat_cache_reuses_unchanged_line_and_reads_tail_on_update() {
        let dir = TempDir::new().unwrap();
        let reflog = dir.path().join("logs").join("HEAD");
        fs::create_dir_all(reflog.parent().unwrap()).unwrap();
        let line1 = "0000000000000000000000000000000000000000 1111111111111111111111111111111111111111 a <a@b> 1 +0000\tcommit (initial): first";
        fs::write(&reflog, format!("{line1}\n")).unwrap();
        let paths = GitPaths {
            gitdir: dir.path().to_path_buf(),
            commondir: dir.path().to_path_buf(),
        };

        let (got1, stat1) = read_last_reflog_line_with_stat(&paths, None, None);
        assert_eq!(got1.as_deref(), Some(line1));
        assert!(stat1.is_some());

        // Passing the same stat returns the sentinel cached string without re-reading.
        let (got_cached, stat_cached) =
            read_last_reflog_line_with_stat(&paths, stat1, Some("SENTINEL_CACHED"));
        assert_eq!(got_cached.as_deref(), Some("SENTINEL_CACHED"));
        assert_eq!(stat_cached, stat1);

        // Appending > 8 KiB still reads the newest final line via tail read.
        let filler = format!(
            "1111111111111111111111111111111111111111 2222222222222222222222222222222222222222 a <a@b> 2 +0000\tcommit: {}\n",
            "x".repeat(10_000)
        );
        let line2 = "2222222222222222222222222222222222222222 3333333333333333333333333333333333333333 a <a@b> 3 +0000\tcommit: latest";
        fs::write(&reflog, format!("{line1}\n{filler}{line2}\n")).unwrap();
        let (got2, stat2) =
            read_last_reflog_line_with_stat(&paths, stat1, Some("SENTINEL_CACHED"));
        assert_eq!(got2.as_deref(), Some(line2));
        assert_ne!(stat2, stat1);
    }
}
