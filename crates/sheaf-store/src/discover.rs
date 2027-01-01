//! Bounded read-only discovery of Sheaf-enrolled and Git repositories (Issue #27).
//!
//! * Strictly read-only: never creates, initializes, repairs, or mutates any store.
//! * Enforces bounded traversal (`max_depth`, `max_entries`, `max_repos`), `(dev, ino)`
//!   cycle protection, and skips symlinks plus `.sheaf`, `.git`, `node_modules`, and `target`.
//! * Excludes managed Views (in-store `.sheaf/views/` and configured out-of-store
//!   `[views].root`) from standalone repository enumeration, while resolving an
//!   explicitly targeted View directory to both `store_root` and `view_root`/`view_name`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::config::StoreConfig;
use crate::format::{StoreProbe, probe};
use crate::fs::RealFs;
use crate::record::Record;
use crate::store::Store;

pub const DEFAULT_DISCOVER_DEPTH: usize = 4;
pub const MAX_DISCOVER_DEPTH: usize = 16;
pub const DEFAULT_DISCOVER_ENTRIES: usize = 2_000;
pub const MAX_DISCOVER_ENTRIES: usize = 20_000;
pub const DEFAULT_DISCOVER_REPOS: usize = 64;
pub const MAX_DISCOVER_REPOS: usize = 512;

/// Options controlling bounded repository discovery.
#[derive(Clone, Debug)]
pub struct DiscoverOptions {
    pub workspace: Option<PathBuf>,
    /// Optional boundary root: discovery and indirect View->store resolution must
    /// never traverse, probe, open, or return stores outside `scope_root`.
    pub scope_root: Option<PathBuf>,
    pub targets: Vec<PathBuf>,
    pub max_depth: usize,
    pub max_entries: usize,
    pub max_repos: usize,
    pub include_unenrolled: bool,
}

impl Default for DiscoverOptions {
    fn default() -> Self {
        Self {
            workspace: None,
            scope_root: None,
            targets: Vec::new(),
            max_depth: DEFAULT_DISCOVER_DEPTH,
            max_entries: DEFAULT_DISCOVER_ENTRIES,
            max_repos: DEFAULT_DISCOVER_REPOS,
            include_unenrolled: false,
        }
    }
}

/// Classification of one discovered directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepoKind {
    V2,
    Legacy,
    Unrecognized,
    UnenrolledGit,
    Unenrolled,
}

impl RepoKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RepoKind::V2 => "v2",
            RepoKind::Legacy => "legacy",
            RepoKind::Unrecognized => "unrecognized",
            RepoKind::UnenrolledGit => "unenrolled_git",
            RepoKind::Unenrolled => "unenrolled",
        }
    }
}

/// One discovered repository candidate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredRepo {
    pub root: PathBuf,
    pub kind: RepoKind,
    pub has_git: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub active_views_count: usize,
}

/// Resolution of an explicitly targeted managed View directory back to its owning store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedViewTarget {
    pub target: PathBuf,
    pub view_root: PathBuf,
    pub view_name: String,
    pub store_root: PathBuf,
}

/// Unreadable directory or probe failure encountered without aborting discovery.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InaccessibleEntry {
    pub path: PathBuf,
    pub error: String,
}

/// Resolution of an explicit discovery target (file, subdirectory, repo root, or managed View)
/// back to its owning repository or managed View.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedTarget {
    pub target: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_root: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<RepoKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view_root: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_root: Option<PathBuf>,
}

/// Result of a bounded read-only workspace discovery scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoverReport {
    pub workspace: PathBuf,
    pub max_depth: usize,
    pub max_entries: usize,
    pub max_repos: usize,
    pub entries_scanned: usize,
    pub truncated: bool,
    pub repos: Vec<DiscoveredRepo>,
    pub managed_views_targeted: Vec<ManagedViewTarget>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolved_targets: Vec<ResolvedTarget>,
    pub inaccessible_paths: Vec<InaccessibleEntry>,
}

#[derive(Clone, Debug)]
struct ManagedViewEntry {
    store_root: PathBuf,
    view_name: String,
    view_root: PathBuf,
}

enum AncestorResolution {
    ManagedView(ManagedViewEntry),
    Repo { root: PathBuf, kind: RepoKind },
}

/// Discover Sheaf repositories and Git worktrees in a workspace or explicit targets.
pub fn discover_repos(opts: &DiscoverOptions) -> Result<DiscoverReport, String> {
    let max_depth = opts.max_depth.min(MAX_DISCOVER_DEPTH);
    let max_entries = opts.max_entries.clamp(1, MAX_DISCOVER_ENTRIES);
    let max_repos = opts.max_repos.clamp(1, MAX_DISCOVER_REPOS);

    let workspace_raw = match &opts.workspace {
        Some(w) => w.clone(),
        None => std::env::current_dir()
            .map_err(|err| format!("cannot determine workspace directory: {err}"))?,
    };
    let workspace = workspace_raw
        .canonicalize()
        .unwrap_or_else(|_| workspace_raw.clone());
    let scope_canon: Option<PathBuf> = opts.scope_root.as_deref().map(canon_or_raw);

    let explicit_mode = !opts.targets.is_empty();
    let scan_roots: Vec<PathBuf> = if explicit_mode {
        opts.targets.clone()
    } else {
        vec![workspace.clone()]
    };

    let mut entries_scanned = 0usize;
    let mut truncated = false;
    let mut visited_inodes: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut visited_paths: BTreeSet<PathBuf> = BTreeSet::new();
    let mut inaccessible_paths: Vec<InaccessibleEntry> = Vec::new();
    let mut raw_candidates: Vec<(PathBuf, RepoKind, bool, Option<String>, Option<String>, usize)> =
        Vec::new();
    let mut managed_views_by_canon: BTreeMap<PathBuf, ManagedViewEntry> = BTreeMap::new();
    let mut explicit_targeted_views: BTreeMap<PathBuf, ManagedViewTarget> = BTreeMap::new();
    let mut explicitly_targeted_canons: BTreeSet<PathBuf> = BTreeSet::new();
    let mut resolved_targets: Vec<ResolvedTarget> = Vec::new();
    let mut unenrolled_file_parents_added: BTreeSet<PathBuf> = BTreeSet::new();

    let mut queue: VecDeque<(PathBuf, usize, bool)> = VecDeque::new();
    if explicit_mode {
        for raw_target in &opts.targets {
            if let Err(err) = fs::symlink_metadata(raw_target) {
                inaccessible_paths.push(InaccessibleEntry {
                    path: raw_target.clone(),
                    error: err.to_string(),
                });
                continue;
            }
            let canon = canon_or_raw(raw_target);
            if !within_scope(&canon, scope_canon.as_deref()) {
                inaccessible_paths.push(InaccessibleEntry {
                    path: raw_target.clone(),
                    error: "path is outside discovery scope".to_owned(),
                });
                continue;
            }
            let meta = match fs::metadata(&canon) {
                Ok(m) => m,
                Err(err) => {
                    inaccessible_paths.push(InaccessibleEntry {
                        path: canon,
                        error: err.to_string(),
                    });
                    continue;
                }
            };
            let (start_dir, is_file_target) = if meta.is_dir() {
                (canon.clone(), false)
            } else if meta.is_file() {
                let Some(parent) = canon.parent().map(Path::to_path_buf) else {
                    inaccessible_paths.push(InaccessibleEntry {
                        path: canon,
                        error: "file has no parent directory".to_owned(),
                    });
                    continue;
                };
                (parent, true)
            } else {
                inaccessible_paths.push(InaccessibleEntry {
                    path: canon,
                    error: "not a file or directory".to_owned(),
                });
                continue;
            };

            if !within_scope(&start_dir, scope_canon.as_deref()) {
                inaccessible_paths.push(InaccessibleEntry {
                    path: canon,
                    error: "path is outside discovery scope".to_owned(),
                });
                continue;
            }

            if let Some(resolution) = resolve_ancestor_owner(
                &start_dir,
                &workspace,
                scope_canon.as_deref(),
                &managed_views_by_canon,
                max_depth,
                max_entries,
                &mut entries_scanned,
                &mut truncated,
            ) {
                match resolution {
                    AncestorResolution::ManagedView(mv) => {
                        let view_canon = canon_or_raw(&mv.view_root);
                        managed_views_by_canon
                            .entry(view_canon)
                            .or_insert_with(|| mv.clone());
                        explicit_targeted_views.insert(
                            canon.clone(),
                            ManagedViewTarget {
                                target: canon.clone(),
                                view_root: mv.view_root.clone(),
                                view_name: mv.view_name.clone(),
                                store_root: mv.store_root.clone(),
                            },
                        );
                        resolved_targets.push(ResolvedTarget {
                            target: canon,
                            resolved_root: Some(mv.store_root.clone()),
                            kind: Some(RepoKind::V2),
                            view_name: Some(mv.view_name),
                            view_root: Some(mv.view_root),
                            store_root: Some(mv.store_root),
                        });
                    }
                    AncestorResolution::Repo { root: owner_root, kind } => {
                        explicitly_targeted_canons.insert(owner_root.clone());
                        queue.push_back((owner_root.clone(), 0, true));
                        resolved_targets.push(ResolvedTarget {
                            target: canon,
                            resolved_root: Some(owner_root),
                            kind: Some(kind),
                            view_name: None,
                            view_root: None,
                            store_root: None,
                        });
                    }
                }
            } else if is_file_target {
                let has_git = fs::symlink_metadata(start_dir.join(".git")).is_ok()
                    && !is_stub_gitfile(&start_dir);
                let kind = if has_git {
                    RepoKind::UnenrolledGit
                } else {
                    RepoKind::Unenrolled
                };
                if !visited_paths.contains(&start_dir)
                    && unenrolled_file_parents_added.insert(start_dir.clone())
                {
                    entries_scanned += 1;
                    raw_candidates.push((start_dir.clone(), kind, has_git, None, None, 0));
                }
                resolved_targets.push(ResolvedTarget {
                    target: canon,
                    resolved_root: Some(start_dir),
                    kind: Some(kind),
                    view_name: None,
                    view_root: None,
                    store_root: None,
                });
            } else {
                explicitly_targeted_canons.insert(canon.clone());
                queue.push_back((canon.clone(), 0, true));
                resolved_targets.push(ResolvedTarget {
                    target: canon.clone(),
                    resolved_root: Some(canon),
                    kind: Some(RepoKind::Unenrolled),
                    view_name: None,
                    view_root: None,
                    store_root: None,
                });
            }
        }
    } else {
        for root in scan_roots {
            let canon = canon_or_raw(&root);
            if !within_scope(&canon, scope_canon.as_deref()) {
                inaccessible_paths.push(InaccessibleEntry {
                    path: root,
                    error: "path is outside discovery scope".to_owned(),
                });
                continue;
            }
            queue.push_back((canon, 0, false));
        }
    }

    while let Some((dir, depth, is_explicit_target)) = queue.pop_front() {
        if entries_scanned >= max_entries || raw_candidates.len() >= max_repos {
            truncated = true;
            break;
        }
        let canon = canon_or_raw(&dir);
        if !within_scope(&canon, scope_canon.as_deref()) {
            continue;
        }
        if !visited_paths.insert(canon.clone()) {
            continue;
        }

        let meta = match fs::symlink_metadata(&canon) {
            Ok(m) => m,
            Err(err) => {
                inaccessible_paths.push(InaccessibleEntry {
                    path: canon,
                    error: err.to_string(),
                });
                continue;
            }
        };
        if !meta.is_dir() {
            if is_explicit_target {
                inaccessible_paths.push(InaccessibleEntry {
                    path: canon,
                    error: "not a directory".to_owned(),
                });
            }
            continue;
        }
        if !mark_visited_inode(&meta, &mut visited_inodes) {
            continue;
        }
        entries_scanned += 1;

        // First check if `canon` itself is already known as a managed View or resolves to one.
        if let Some(mview) =
            resolve_managed_view(&canon, &managed_views_by_canon, scope_canon.as_deref())
        {
            managed_views_by_canon
                .entry(canon.clone())
                .or_insert(mview);
            continue;
        }

        let has_git = fs::symlink_metadata(canon.join(".git")).is_ok();
        match probe(&canon) {
            Ok(StoreProbe::V2 { major, minor }) => {
                let views = collect_active_views_readonly(&canon);
                let view_count = views.len();
                for mv in views {
                    managed_views_by_canon.insert(canon_or_raw(&mv.view_root), mv);
                }
                raw_candidates.push((
                    canon,
                    RepoKind::V2,
                    has_git,
                    Some(format!("{major}.{minor}")),
                    None,
                    view_count,
                ));
                continue;
            }
            Ok(StoreProbe::Legacy) => {
                raw_candidates.push((
                    canon,
                    RepoKind::Legacy,
                    has_git,
                    None,
                    Some("legacy v1 store".to_owned()),
                    0,
                ));
                continue;
            }
            Ok(StoreProbe::Unrecognized { reason }) => {
                raw_candidates.push((
                    canon,
                    RepoKind::Unrecognized,
                    has_git,
                    None,
                    Some(reason),
                    0,
                ));
                continue;
            }
            Ok(StoreProbe::Absent) => {
                let mut moved_stub_search = false;
                if has_git {
                    // Notice: could be a managed View created with stub/linked `.git` from an out-of-store repo!
                    if let Some(mview) = try_resolve_view_via_gitfile(
                        &canon,
                        Some(&workspace),
                        scope_canon.as_deref(),
                        max_depth,
                        max_entries,
                        &mut entries_scanned,
                        &mut truncated,
                    ) {
                        managed_views_by_canon.insert(canon.clone(), mview);
                        continue;
                    }
                    moved_stub_search = is_stub_gitfile(&canon);
                    if moved_stub_search && !is_explicit_target {
                        // Stub `.git` View directories never count as unscanned Git repos.
                        continue;
                    }
                }
                if has_git && !moved_stub_search {
                    raw_candidates.push((
                        canon.clone(),
                        RepoKind::UnenrolledGit,
                        true,
                        None,
                        None,
                        0,
                    ));
                    continue;
                } else if has_git && moved_stub_search {
                    raw_candidates.push((canon.clone(), RepoKind::Unenrolled, false, None, None, 0));
                    continue;
                } else if opts.include_unenrolled || is_explicit_target {
                    raw_candidates.push((
                        canon.clone(),
                        RepoKind::Unenrolled,
                        false,
                        None,
                        None,
                        0,
                    ));
                }
            }
            Err(err) => {
                inaccessible_paths.push(InaccessibleEntry {
                    path: canon.clone(),
                    error: err.to_string(),
                });
            }
        }

        if depth >= max_depth {
            if has_unscanned_subdirs(&canon, &mut entries_scanned, max_entries, &mut truncated) {
                truncated = true;
            }
            continue;
        }
        if entries_scanned >= max_entries {
            truncated = true;
            break;
        }

        let rd = match fs::read_dir(&canon) {
            Ok(rd) => rd,
            Err(err) => {
                inaccessible_paths.push(InaccessibleEntry {
                    path: canon,
                    error: err.to_string(),
                });
                continue;
            }
        };
        let mut children: Vec<PathBuf> = Vec::new();
        for item in rd {
            if entries_scanned >= max_entries {
                truncated = true;
                break;
            }
            entries_scanned += 1;
            match item {
                Ok(entry) => {
                    let child = entry.path();
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if should_skip_dir_name(&name) {
                        continue;
                    }
                    let Ok(cmeta) = fs::symlink_metadata(&child) else {
                        continue;
                    };
                    // Never traverse symlinked directories (stops loops & workspace escapes cleanly).
                    if cmeta.file_type().is_symlink() || !cmeta.is_dir() {
                        continue;
                    }
                    if !within_scope(&child, scope_canon.as_deref()) {
                        continue;
                    }
                    children.push(child);
                }
                Err(err) => inaccessible_paths.push(InaccessibleEntry {
                    path: canon.clone(),
                    error: err.to_string(),
                }),
            }
        }
        children.sort();
        for child in children {
            queue.push_back((child, depth + 1, false));
        }
    }

    // Second pass: exclude any discovered candidate that turned out to be an out-of-store
    // managed View of another v2 store discovered later in the BFS queue!
    let mut repos = Vec::new();
    let mut seen_repo_roots: BTreeSet<PathBuf> = BTreeSet::new();
    let mut targeted_views: BTreeMap<PathBuf, ManagedViewTarget> = explicit_targeted_views;

    for (root, kind, has_git, format_version, reason, active_views_count) in raw_candidates {
        let canon = canon_or_raw(&root);
        if !within_scope(&canon, scope_canon.as_deref()) {
            continue;
        }
        if let Some(mview) = managed_views_by_canon.get(&canon) {
            if !within_scope(&mview.store_root, scope_canon.as_deref()) {
                continue;
            }
            if !explicit_mode && canon == canon_or_raw(&workspace)
                || explicitly_targeted_canons.contains(&canon)
            {
                targeted_views.insert(
                    canon.clone(),
                    ManagedViewTarget {
                        target: root,
                        view_root: mview.view_root.clone(),
                        view_name: mview.view_name.clone(),
                        store_root: mview.store_root.clone(),
                    },
                );
            }
            continue;
        }
        if !seen_repo_roots.insert(canon) {
            continue;
        }
        repos.push(DiscoveredRepo {
            root,
            kind,
            has_git,
            format_version,
            reason,
            active_views_count,
        });
    }

    for (canon, mview) in &managed_views_by_canon {
        if !within_scope(&mview.store_root, scope_canon.as_deref()) {
            continue;
        }
        if (explicitly_targeted_canons.contains(canon) || (!explicit_mode && *canon == workspace))
            && !targeted_views.contains_key(canon)
        {
            targeted_views.insert(
                canon.clone(),
                ManagedViewTarget {
                    target: canon.clone(),
                    view_root: mview.view_root.clone(),
                    view_name: mview.view_name.clone(),
                    store_root: mview.store_root.clone(),
                },
            );
        }
    }

    // If workspace itself (with no explicit targets) was a managed View, resolve its owning store too.
    if !explicit_mode && repos.is_empty() && targeted_views.is_empty() {
        let parent_scope = scope_canon
            .as_deref()
            .or_else(|| workspace.parent());
        if let Some(mview) = resolve_managed_view(
            &workspace,
            &managed_views_by_canon,
            scope_canon.as_deref(),
        )
        .or_else(|| {
            try_resolve_view_via_gitfile(
                &workspace,
                parent_scope,
                scope_canon.as_deref(),
                max_depth,
                max_entries,
                &mut entries_scanned,
                &mut truncated,
            )
        }) {
            if within_scope(&mview.store_root, scope_canon.as_deref()) {
                targeted_views.insert(
                    workspace.clone(),
                    ManagedViewTarget {
                        target: workspace.clone(),
                        view_root: mview.view_root,
                        view_name: mview.view_name,
                        store_root: mview.store_root,
                    },
                );
            }
        }
    }

    Ok(DiscoverReport {
        workspace,
        max_depth,
        max_entries,
        max_repos,
        entries_scanned,
        truncated,
        repos,
        managed_views_targeted: targeted_views.into_values().collect(),
        resolved_targets,
        inaccessible_paths,
    })
}

#[allow(clippy::too_many_arguments)]
fn resolve_ancestor_owner(
    start_dir: &Path,
    workspace: &Path,
    scope_canon: Option<&Path>,
    known_views: &BTreeMap<PathBuf, ManagedViewEntry>,
    max_depth: usize,
    max_entries: usize,
    entries_scanned: &mut usize,
    truncated: &mut bool,
) -> Option<AncestorResolution> {
    let mut cur: Option<PathBuf> = Some(canon_or_raw(start_dir));
    while let Some(anc) = cur {
        if !within_scope(&anc, scope_canon) {
            break;
        }
        if let Some(mv) = resolve_managed_view(&anc, known_views, scope_canon) {
            return Some(AncestorResolution::ManagedView(mv));
        }
        let has_git_meta = fs::symlink_metadata(anc.join(".git")).ok();
        if has_git_meta
            .as_ref()
            .is_some_and(|m| m.file_type().is_file())
            || is_stub_gitfile(&anc)
        {
            if let Some(mv) = try_resolve_view_via_gitfile(
                &anc,
                Some(workspace),
                scope_canon,
                max_depth,
                max_entries,
                entries_scanned,
                truncated,
            ) {
                return Some(AncestorResolution::ManagedView(mv));
            }
        }
        match probe(&anc) {
            Ok(StoreProbe::V2 { .. }) => {
                return Some(AncestorResolution::Repo {
                    root: anc,
                    kind: RepoKind::V2,
                });
            }
            Ok(StoreProbe::Legacy) => {
                return Some(AncestorResolution::Repo {
                    root: anc,
                    kind: RepoKind::Legacy,
                });
            }
            Ok(StoreProbe::Unrecognized { .. }) => {
                return Some(AncestorResolution::Repo {
                    root: anc,
                    kind: RepoKind::Unrecognized,
                });
            }
            Ok(StoreProbe::Absent) => {
                if has_git_meta.is_some() && !is_stub_gitfile(&anc) {
                    return Some(AncestorResolution::Repo {
                        root: anc,
                        kind: RepoKind::UnenrolledGit,
                    });
                }
            }
            Err(_) => {}
        }
        cur = anc.parent().map(Path::to_path_buf);
    }
    None
}

fn should_skip_dir_name(name: &str) -> bool {
    matches!(
        name,
        ".sheaf" | ".git" | "node_modules" | "target" | ".cargo" | ".venv" | "__pycache__"
    )
}

fn has_unscanned_subdirs(
    dir: &Path,
    entries_scanned: &mut usize,
    max_entries: usize,
    truncated: &mut bool,
) -> bool {
    if *entries_scanned >= max_entries {
        *truncated = true;
        return false;
    }
    let Ok(rd) = fs::read_dir(dir) else {
        return false;
    };
    for item in rd.flatten() {
        if *entries_scanned >= max_entries {
            *truncated = true;
            return true;
        }
        *entries_scanned += 1;
        let name = item.file_name();
        let s = name.to_string_lossy();
        if should_skip_dir_name(&s) {
            continue;
        }
        if let Ok(m) = fs::symlink_metadata(item.path()) {
            if !m.file_type().is_symlink() && m.is_dir() {
                return true;
            }
        }
    }
    false
}

fn within_scope(path: &Path, scope_canon: Option<&Path>) -> bool {
    scope_canon.is_none_or(|scope| canon_or_raw(path).starts_with(scope))
}

fn mark_visited_inode(meta: &fs::Metadata, seen: &mut BTreeSet<(u64, u64)>) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        seen.insert((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = (meta, seen);
        true
    }
}

fn canon_or_raw(p: &Path) -> PathBuf {
    p.canonicalize().unwrap_or_else(|_| p.to_path_buf())
}

fn collect_active_views_readonly(store_root: &Path) -> Vec<ManagedViewEntry> {
    let Ok(ro) = Store::open_read_only(Arc::new(RealFs), store_root.to_path_buf()) else {
        return Vec::new();
    };
    let mut by_id: BTreeMap<u32, (String, PathBuf)> = BTreeMap::new();
    for entry in ro.records() {
        match &entry.record {
            Record::ViewSpawn { view, name, root, .. } => {
                by_id.insert(*view, (name.clone(), PathBuf::from(root)));
            }
            Record::ViewMeta(vm) => {
                by_id
                    .entry(vm.view)
                    .and_modify(|e| e.0 = vm.name.clone())
                    .or_insert_with(|| {
                        (
                            vm.name.clone(),
                            resolved_view_root_fallback(store_root, ro.config(), &vm.name),
                        )
                    });
            }
            Record::ViewDrop { view, .. } => {
                by_id.remove(view);
            }
            _ => {}
        }
    }
    by_id
        .into_values()
        .map(|(view_name, view_root)| ManagedViewEntry {
            store_root: canon_or_raw(store_root),
            view_name,
            view_root,
        })
        .collect()
}

fn resolved_view_root_fallback(store_root: &Path, config: &StoreConfig, name: &str) -> PathBuf {
    let tmpl = config.views.root.trim();
    if tmpl.is_empty() {
        return store_root.join(".sheaf").join("views").join(name);
    }
    let repo_name = store_root
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "repo".to_owned());
    let rendered = tmpl
        .replace("{repo}", &store_root.display().to_string())
        .replace("{repo_name}", &repo_name)
        .replace("{view}", name)
        .replace("{name}", name);
    let p = PathBuf::from(rendered);
    if p.is_absolute() {
        p
    } else {
        store_root.join(p)
    }
}

fn resolve_managed_view(
    dir: &Path,
    known: &BTreeMap<PathBuf, ManagedViewEntry>,
    scope_canon: Option<&Path>,
) -> Option<ManagedViewEntry> {
    if let Some(found) = known.get(dir) {
        if within_scope(&found.store_root, scope_canon) {
            return Some(found.clone());
        }
        return None;
    }
    // Check in-store view pattern: `<store_root>/.sheaf/views/<view_name>[/...]`
    let comps: Vec<_> = dir.components().collect();
    for (i, comp) in comps.iter().enumerate() {
        if comp.as_os_str() == ".sheaf" && i + 2 < comps.len() && comps[i + 1].as_os_str() == "views" {
            let store_root: PathBuf = comps[..i].iter().collect();
            if !within_scope(&store_root, scope_canon) {
                continue;
            }
            if matches!(probe(&store_root), Ok(StoreProbe::V2 { .. })) {
                let active = collect_active_views_readonly(&store_root);
                let canon_dir = canon_or_raw(dir);
                if let Some(m) = active
                    .into_iter()
                    .find(|v| canon_dir.starts_with(canon_or_raw(&v.view_root)))
                {
                    if within_scope(&m.store_root, scope_canon) {
                        return Some(m);
                    }
                }
            }
        }
    }
    None
}

fn is_stub_gitfile(dir: &Path) -> bool {
    let dot_git = dir.join(".git");
    let Ok(meta) = fs::symlink_metadata(&dot_git) else {
        return false;
    };
    if meta.file_type().is_dir() {
        return dot_git.join("SHEAF_VIEW_BOUNDARY").is_file();
    }
    if !meta.file_type().is_file() {
        return false;
    }
    fs::read_to_string(&dot_git)
        .map(|s| s.trim() == "gitdir: /nonexistent-sheaf-view-boundary")
        .unwrap_or(false)
}

fn try_resolve_view_via_gitfile(
    dir: &Path,
    search_scope: Option<&Path>,
    scope_canon: Option<&Path>,
    max_depth: usize,
    max_entries: usize,
    entries_scanned: &mut usize,
    truncated: &mut bool,
) -> Option<ManagedViewEntry> {
    let dot_git = dir.join(".git");
    let Ok(dot_meta) = fs::symlink_metadata(&dot_git) else {
        return None;
    };
    let canon_dir = canon_or_raw(dir);
    if is_stub_gitfile(dir) {
        if let Some(scope) = search_scope {
            return find_stub_view_owner_bfs(
                &canon_dir,
                scope,
                scope_canon,
                max_depth,
                max_entries,
                entries_scanned,
                truncated,
            );
        }
        return None;
    }
    if !dot_meta.file_type().is_file() {
        return None;
    }
    let content = fs::read_to_string(&dot_git).ok()?;
    let gitdir = content.trim().strip_prefix("gitdir:")?.trim();
    if let Some(idx) = gitdir
        .find("/.git/worktrees/")
        .or_else(|| gitdir.find("\\.git\\worktrees\\"))
    {
        let repo_root = PathBuf::from(&gitdir[..idx]);
        if !within_scope(&repo_root, scope_canon) {
            return None;
        }
        if matches!(probe(&repo_root), Ok(StoreProbe::V2 { .. })) {
            let active = collect_active_views_readonly(&repo_root);
            if let Some(m) = active
                .into_iter()
                .find(|v| canon_or_raw(&v.view_root) == canon_dir)
            {
                if within_scope(&m.store_root, scope_canon) {
                    return Some(m);
                }
            }
        }
    }
    None
}

fn find_stub_view_owner_bfs(
    view_canon: &Path,
    search_scope: &Path,
    scope_canon: Option<&Path>,
    max_depth: usize,
    max_entries: usize,
    entries_scanned: &mut usize,
    truncated: &mut bool,
) -> Option<ManagedViewEntry> {
    let scope_start = canon_or_raw(search_scope);
    if !within_scope(&scope_start, scope_canon) {
        return None;
    }
    let mut visited_inodes: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut visited_paths: BTreeSet<PathBuf> = BTreeSet::new();
    let mut queue: VecDeque<(PathBuf, usize)> = VecDeque::new();
    queue.push_back((scope_start, 0));

    while let Some((dir, depth)) = queue.pop_front() {
        if *entries_scanned >= max_entries {
            *truncated = true;
            return None;
        }
        let canon = canon_or_raw(&dir);
        if !within_scope(&canon, scope_canon) || !visited_paths.insert(canon.clone()) {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&canon) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        if !mark_visited_inode(&meta, &mut visited_inodes) {
            continue;
        }
        *entries_scanned += 1;

        if matches!(probe(&canon), Ok(StoreProbe::V2 { .. })) {
            let active = collect_active_views_readonly(&canon);
            if let Some(m) = active
                .into_iter()
                .find(|v| canon_or_raw(&v.view_root) == view_canon)
            {
                if within_scope(&m.store_root, scope_canon) {
                    return Some(m);
                }
            }
            continue;
        }

        if depth >= max_depth {
            continue;
        }
        let Ok(rd) = fs::read_dir(&canon) else {
            continue;
        };
        let mut children: Vec<PathBuf> = Vec::new();
        for item in rd {
            if *entries_scanned >= max_entries {
                *truncated = true;
                break;
            }
            *entries_scanned += 1;
            if let Ok(entry) = item {
                let child = entry.path();
                let name = entry.file_name().to_string_lossy().into_owned();
                if should_skip_dir_name(&name) {
                    continue;
                }
                let Ok(cmeta) = fs::symlink_metadata(&child) else {
                    continue;
                };
                if cmeta.file_type().is_symlink() || !cmeta.is_dir() {
                    continue;
                }
                if !within_scope(&child, scope_canon) {
                    continue;
                }
                children.push(child);
            }
        }
        children.sort();
        for child in children {
            queue.push_back((child, depth + 1));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[test]
    fn discovers_v2_legacy_and_git_repos_excludes_out_of_store_views_and_respects_bounds() {
        let ws = TempDir::new().unwrap();
        let ws_root = ws.path().canonicalize().unwrap();

        // 1. Enrolled v2 repo with an out-of-store View inside `ws/ext_views/v1`.
        let repo_a = ws_root.join("alpha");
        std::fs::create_dir_all(&repo_a).unwrap();
        std::fs::write(repo_a.join("a.txt"), b"alpha\n").unwrap();
        let mut store_a = Store::init(Arc::new(RealFs), &repo_a).unwrap();
        let ext_view = ws_root.join("ext_views").join("v1");
        std::fs::create_dir_all(&ext_view).unwrap();
        std::fs::write(ext_view.join(".git"), "gitdir: /nonexistent-sheaf-view-boundary\n").unwrap();
        store_a
            .publish_metadata(Record::ViewSpawn {
                view: 1,
                name: "v1".to_owned(),
                parent: 0,
                at_lsn: store_a.timeline().last_lsn(),
                root: ext_view.display().to_string(),
            })
            .unwrap();
        drop(store_a);

        // 2. Unenrolled git repo.
        let repo_git = ws_root.join("beta_git");
        std::fs::create_dir_all(repo_git.join(".git")).unwrap();

        // 3. Legacy v1 store.
        let repo_leg = ws_root.join("gamma_v1");
        std::fs::create_dir_all(repo_leg.join(".sheaf").join("store")).unwrap();

        // 4. Symlink loop inside workspace must terminate without hanging or escaping.
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&ws_root, ws_root.join("loop_link")).unwrap();
        }

        let report = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            ..Default::default()
        })
        .unwrap();

        assert!(!report.truncated);
        assert!(report.repos.iter().any(|r| r.root == repo_a && r.kind == RepoKind::V2 && r.active_views_count == 1));
        assert!(report.repos.iter().any(|r| r.root == repo_git && r.kind == RepoKind::UnenrolledGit));
        assert!(report.repos.iter().any(|r| r.root == repo_leg && r.kind == RepoKind::Legacy));
        assert!(
            !report.repos.iter().any(|r| r.root == ext_view),
            "out-of-store View must be excluded from standalone repo list: {:?}",
            report.repos
        );

        // Explicitly targeting an in-store or out-of-store View resolves store_root + view_name.
        let in_view = repo_a.join(".sheaf").join("views").join("v_in");
        std::fs::create_dir_all(&in_view).unwrap();
        // Put v_in in WAL too:
        {
            let mut st = Store::open(Arc::new(RealFs), &repo_a).unwrap();
            st.publish_metadata(Record::ViewSpawn {
                view: 2,
                name: "v_in".to_owned(),
                parent: 0,
                at_lsn: st.timeline().last_lsn(),
                root: in_view.display().to_string(),
            })
            .unwrap();
        }
        let target_res = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            targets: vec![ext_view.clone(), in_view.clone()],
            ..Default::default()
        })
        .unwrap();
        assert_eq!(target_res.managed_views_targeted.len(), 2, "{target_res:?}");
        assert!(target_res
            .managed_views_targeted
            .iter()
            .any(|v| v.view_name == "v1" && v.store_root == repo_a));
        assert!(target_res
            .managed_views_targeted
            .iter()
            .any(|v| v.view_name == "v_in" && v.store_root == repo_a));

        // Bound checks (`max_entries: 1` truncates cleanly).
        let bounded = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            max_entries: 1,
            ..Default::default()
        })
        .unwrap();
        assert!(bounded.truncated);
    }

    #[test]
    fn nested_stub_view_resolves_and_scope_root_blocks_external_escape() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();

        let ws = root.join("workspace");
        let nested_repo = ws.join("projects").join("nested-repo");
        let nested_view = ws.join("views").join("stub-v");
        std::fs::create_dir_all(&nested_repo).unwrap();
        std::fs::create_dir_all(&nested_view).unwrap();
        std::fs::write(nested_repo.join("lib.rs"), b"pub fn ok() {}\n").unwrap();
        std::fs::write(
            nested_view.join(".git"),
            "gitdir: /nonexistent-sheaf-view-boundary\n",
        )
        .unwrap();
        let mut st_nested = Store::init(Arc::new(RealFs), &nested_repo).unwrap();
        st_nested
            .publish_metadata(Record::ViewSpawn {
                view: 1,
                name: "stub-v".to_owned(),
                parent: 0,
                at_lsn: st_nested.timeline().last_lsn(),
                root: nested_view.display().to_string(),
            })
            .unwrap();
        drop(st_nested);

        // M8: explicit target `ws/views/stub-v` with `workspace = ws` finds `ws/projects/nested-repo`.
        let res_m8 = discover_repos(&DiscoverOptions {
            workspace: Some(ws.clone()),
            targets: vec![nested_view.clone()],
            ..Default::default()
        })
        .unwrap();
        assert_eq!(res_m8.managed_views_targeted.len(), 1, "{res_m8:?}");
        assert_eq!(res_m8.managed_views_targeted[0].store_root, nested_repo);
        assert_eq!(res_m8.managed_views_targeted[0].view_name, "stub-v");

        // H7: pinned `scope_root` must refuse indirect worktree or symlinked store escape outside pin.
        let ext_store = root.join("external_secret_store");
        std::fs::create_dir_all(&ext_store).unwrap();
        std::fs::write(ext_store.join("secret.txt"), b"top secret\n").unwrap();
        let mut st_ext = Store::init(Arc::new(RealFs), &ext_store).unwrap();

        let pinned = root.join("pinned");
        let linked_inside = pinned.join("linked_worktree");
        std::fs::create_dir_all(&pinned).unwrap();
        std::fs::create_dir_all(&linked_inside).unwrap();
        std::fs::write(
            linked_inside.join(".git"),
            format!(
                "gitdir: {}/.git/worktrees/wt1\n",
                ext_store.display()
            ),
        )
        .unwrap();
        st_ext
            .publish_metadata(Record::ViewSpawn {
                view: 1,
                name: "wt1".to_owned(),
                parent: 0,
                at_lsn: st_ext.timeline().last_lsn(),
                root: linked_inside.display().to_string(),
            })
            .unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&ext_store, pinned.join("sym_ext")).unwrap();
        drop(st_ext);

        let isolated = discover_repos(&DiscoverOptions {
            workspace: Some(pinned.clone()),
            scope_root: Some(pinned.clone()),
            targets: vec![linked_inside],
            ..Default::default()
        })
        .unwrap();
        assert!(
            isolated.managed_views_targeted.is_empty(),
            "scoped discovery leaked external store via gitfile: {:?}",
            isolated.managed_views_targeted
        );
        assert!(
            !isolated
                .repos
                .iter()
                .any(|r| r.root.canonicalize().ok().as_ref() == Some(&ext_store)),
            "scoped discovery leaked external repo via symlink: {:?}",
            isolated.repos
        );
    }

    #[test]
    fn explicit_targets_resolve_nested_files_subdirs_views_and_worktrees() {
        let ws = TempDir::new().unwrap();
        let ws_root = ws.path().canonicalize().unwrap();

        // 1. Enrolled v2 repo with nested directories and source files.
        let repo_a = ws_root.join("alpha");
        std::fs::create_dir_all(repo_a.join("src").join("nested")).unwrap();
        let file_a1 = repo_a.join("src").join("lib.rs");
        let file_a2 = repo_a.join("src").join("nested").join("mod.rs");
        std::fs::write(&file_a1, b"pub fn a() {}\n").unwrap();
        std::fs::write(&file_a2, b"pub fn b() {}\n").unwrap();
        let mut store_a = Store::init(Arc::new(RealFs), &repo_a).unwrap();

        // In-store View & out-of-store View with nested files/dirs.
        let in_view = repo_a.join(".sheaf").join("views").join("v_in");
        std::fs::create_dir_all(in_view.join("src")).unwrap();
        let in_view_file = in_view.join("src").join("lib.rs");
        std::fs::write(&in_view_file, b"pub fn v_in() {}\n").unwrap();

        let ext_view = ws_root.join("ext_views").join("v_out");
        std::fs::create_dir_all(ext_view.join("src")).unwrap();
        std::fs::write(
            ext_view.join(".git"),
            "gitdir: /nonexistent-sheaf-view-boundary\n",
        )
        .unwrap();
        let ext_view_file = ext_view.join("src").join("lib.rs");
        std::fs::write(&ext_view_file, b"pub fn v_out() {}\n").unwrap();

        store_a
            .publish_metadata(Record::ViewSpawn {
                view: 1,
                name: "v_in".to_owned(),
                parent: 0,
                at_lsn: store_a.timeline().last_lsn(),
                root: in_view.display().to_string(),
            })
            .unwrap();
        store_a
            .publish_metadata(Record::ViewSpawn {
                view: 2,
                name: "v_out".to_owned(),
                parent: 0,
                at_lsn: store_a.timeline().last_lsn(),
                root: ext_view.display().to_string(),
            })
            .unwrap();
        drop(store_a);

        // 2. Unenrolled Git worktree with `.git` file pointing to an unenrolled Git repo.
        let main_git = ws_root.join("main_git");
        std::fs::create_dir_all(main_git.join(".git").join("worktrees").join("wt")).unwrap();
        let wt_git = ws_root.join("wt_git");
        std::fs::create_dir_all(wt_git.join("pkg")).unwrap();
        std::fs::write(
            wt_git.join(".git"),
            format!("gitdir: {}/.git/worktrees/wt\n", main_git.display()),
        )
        .unwrap();
        let wt_file = wt_git.join("pkg").join("main.rs");
        std::fs::write(&wt_file, b"fn main() {}\n").unwrap();

        // 3. Plain non-repo directory with a regular file.
        let plain_dir = ws_root.join("plain");
        std::fs::create_dir_all(&plain_dir).unwrap();
        let plain_file = plain_dir.join("note.txt");
        std::fs::write(&plain_file, b"hello\n").unwrap();

        // Single regular source file inside v2 repo -> resolves to `repo_a` cleanly.
        let r_file = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            targets: vec![file_a1.clone()],
            ..Default::default()
        })
        .unwrap();
        assert!(r_file.inaccessible_paths.is_empty(), "{r_file:?}");
        assert_eq!(r_file.repos.len(), 1, "{r_file:?}");
        assert_eq!(r_file.repos[0].root, repo_a);
        assert_eq!(r_file.repos[0].kind, RepoKind::V2);
        assert_eq!(r_file.resolved_targets.len(), 1);
        assert_eq!(r_file.resolved_targets[0].resolved_root.as_ref(), Some(&repo_a));

        // Ordinary nested subdirectory inside v2 repo -> resolves to `repo_a`, NOT Unenrolled.
        let r_sub = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            targets: vec![repo_a.join("src").join("nested")],
            ..Default::default()
        })
        .unwrap();
        assert!(r_sub.inaccessible_paths.is_empty(), "{r_sub:?}");
        assert_eq!(r_sub.repos.len(), 1, "{r_sub:?}");
        assert_eq!(r_sub.repos[0].root, repo_a);
        assert_eq!(r_sub.repos[0].kind, RepoKind::V2);

        // Multiple targets inside the same v2 repo deduplicate to 1 DiscoveredRepo while listing both in resolved_targets.
        let r_multi = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            targets: vec![file_a1.clone(), file_a2.clone(), repo_a.join("src")],
            ..Default::default()
        })
        .unwrap();
        assert_eq!(r_multi.repos.len(), 1, "{r_multi:?}");
        assert_eq!(r_multi.resolved_targets.len(), 3, "{r_multi:?}");

        // Files & subdirs inside both in-store and out-of-store managed Views resolve to ManagedViewTarget.
        let r_views = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            targets: vec![
                in_view_file.clone(),
                in_view.join("src"),
                ext_view_file.clone(),
                ext_view.join("src"),
            ],
            ..Default::default()
        })
        .unwrap();
        assert!(r_views.repos.is_empty(), "views must not leak into repos: {r_views:?}");
        assert_eq!(r_views.managed_views_targeted.len(), 4, "{r_views:?}");
        assert!(r_views.managed_views_targeted.iter().all(|v| v.store_root == repo_a));
        assert!(r_views
            .managed_views_targeted
            .iter()
            .any(|v| v.target == in_view_file && v.view_name == "v_in"));
        assert!(r_views
            .managed_views_targeted
            .iter()
            .any(|v| v.target == ext_view_file && v.view_name == "v_out"));

        // File inside unenrolled Git worktree resolves to wt_git (UnenrolledGit).
        let r_wt = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            targets: vec![wt_file.clone()],
            ..Default::default()
        })
        .unwrap();
        assert!(r_wt.inaccessible_paths.is_empty(), "{r_wt:?}");
        assert_eq!(r_wt.repos.len(), 1, "{r_wt:?}");
        assert_eq!(r_wt.repos[0].root, wt_git);
        assert_eq!(r_wt.repos[0].kind, RepoKind::UnenrolledGit);

        // File in plain non-repo dir resolves parent as Unenrolled without "not a directory".
        let r_plain = discover_repos(&DiscoverOptions {
            workspace: Some(ws_root.clone()),
            targets: vec![plain_file.clone(), plain_dir.clone()],
            ..Default::default()
        })
        .unwrap();
        assert!(r_plain.inaccessible_paths.is_empty(), "{r_plain:?}");
        assert_eq!(r_plain.repos.len(), 1, "{r_plain:?}");
        assert_eq!(r_plain.repos[0].root, plain_dir);
        assert_eq!(r_plain.repos[0].kind, RepoKind::Unenrolled);

        // scope_root stops upward walk from escaping the pinned subtree.
        let sub_scope = repo_a.join("src");
        let r_scoped = discover_repos(&DiscoverOptions {
            workspace: Some(sub_scope.clone()),
            scope_root: Some(sub_scope.clone()),
            targets: vec![file_a2.clone()],
            ..Default::default()
        })
        .unwrap();
        assert!(
            !r_scoped.repos.iter().any(|r| r.root == repo_a),
            "upward walk escaped scope_root: {r_scoped:?}"
        );
    }

    #[test]
    fn discover_excludes_isolated_stub_git_boundary_views() {
        let tmp = TempDir::new().unwrap();
        let ws = tmp.path().join("ws");
        fs::create_dir_all(&ws).unwrap();

        // Real unenrolled git repo (must still be discovered).
        let real_git = ws.join("real-repo");
        fs::create_dir_all(real_git.join(".git")).unwrap();

        // Isolated stub View `.git/` directory containing SHEAF_VIEW_BOUNDARY marker.
        let stub_dir = ws.join("sheaf-stub-view");
        fs::create_dir_all(stub_dir.join(".git/objects")).unwrap();
        fs::create_dir_all(stub_dir.join(".git/refs")).unwrap();
        fs::write(stub_dir.join(".git/SHEAF_VIEW_BOUNDARY"), "sheaf view\n").unwrap();
        assert!(is_stub_gitfile(&stub_dir));

        let scanned = discover_repos(&DiscoverOptions {
            workspace: Some(ws.clone()),
            ..Default::default()
        })
        .unwrap();
        assert!(
            scanned.repos.iter().any(|r| r.root == real_git && r.kind == RepoKind::UnenrolledGit),
            "{scanned:?}"
        );
        assert!(
            !scanned.repos.iter().any(|r| r.root == stub_dir),
            "stub boundary view leaked into discover repos: {scanned:?}"
        );

        // Out-of-store explicit target pointing into a stub View must NOT be classified as UnenrolledGit.
        let out_stub = tmp.path().join("external-stub-view");
        fs::create_dir_all(out_stub.join(".git")).unwrap();
        fs::write(out_stub.join(".git/SHEAF_VIEW_BOUNDARY"), "sheaf view\n").unwrap();
        let targeted = discover_repos(&DiscoverOptions {
            workspace: Some(ws),
            targets: vec![out_stub.clone()],
            ..Default::default()
        })
        .unwrap();
        assert!(
            !targeted
                .repos
                .iter()
                .any(|r| r.root == out_stub && r.kind == RepoKind::UnenrolledGit),
            "out-of-store stub view misclassified as git repo: {targeted:?}"
        );
    }
}
