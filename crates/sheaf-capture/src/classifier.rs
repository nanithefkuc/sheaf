//! Path classification (design §4.3, §3.2 rule 1): every path is exactly one
//! of [`PathClass::Tracked`], [`PathClass::Volatile`],
//! [`PathClass::HardIgnored`], or [`PathClass::Litter`].
//!
//! Rule sources, honored with real git semantics via `ignore::gitignore`:
//! nested `.gitignore` files, `.git/info/exclude`, the global
//! `core.excludesFile` (resolved from git config / XDG defaults), plus
//! `.sheaf/ignore` and the built-in editor litter patterns. Rule edits apply
//! live: [`Classifier::refresh_root_rules`] / [`Classifier::refresh_dir_rules`]
//! re-stat registered rule files and rebuild matchers on change; the watcher
//! additionally calls [`Classifier::rule_file_touched`] when inotify reports a
//! change to a rule file itself. Directories encountered during matching are
//! registered lazily, so the classifier is self-sufficient even when callers
//! never call [`Classifier::note_dir`].
//!
//! Precedence for git-ignored-vs-not (git semantics: last match wins, deeper
//! rule files override shallower ones):
//!
//! 1. global `core.excludesFile`
//! 2. `.git/info/exclude`
//! 3. `.gitignore` files, root directory down to the path's directory
//! 4. `.sheaf/ignore` (Sheaf's own escape hatch; highest precedence)
//!
//! An excluded ancestor directory is absolute: git does not descend into
//! excluded directories, so no deeper whitelist can re-include a file under
//! an ignored directory. That rule is enforced before per-path matching.

use std::{
    cell::RefCell,
    collections::HashMap,
    path::{Component, Path, PathBuf},
    time::SystemTime,
};

use ignore::{
    Match,
    gitignore::{Gitignore, GitignoreBuilder, gitconfig_excludes_path},
};

use crate::CaptureOptions;

/// The class of a worktree path at capture time (§3.2 rule 1, §4.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathClass {
    /// Captured into Sheets; the default for everything not otherwise classed.
    Tracked,
    /// Ignored by Git but not hard-ignored: no Sheets; small files are
    /// mirrored into the recovery ring (§4.3).
    Volatile,
    /// Never tracked: `.git/`, `.sheaf/`, `.sheaf-v1`, `.sheaf-txn-*`.
    HardIgnored,
    /// Editor/IDE litter. Never receives a FileId unless it survives longer
    /// than `capture.litter_grace_ms` (§4.3).
    Litter,
}

/// Directories hard-ignored at any depth (exact component match).
const HARD_IGNORED_DIRS: [&str; 3] = [".git", ".sheaf", ".sheaf-v1"];

/// Component prefixes hard-ignored at any depth (transaction directories).
const HARD_IGNORED_PREFIX: &str = ".sheaf-txn-";

/// Built-in editor litter patterns (§4.3): vim swap/probe files, emacs lock
/// files, JetBrains temp/old files, backup-by-rename suffixes.
const LITTER_PATTERNS: [&str; 7] = [
    ".*.sw?",
    "4913",
    "*~",
    ".#*",
    "#*#",
    "*___jb_tmp___",
    "*___jb_old___",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MatchState {
    None,
    Ignore,
    Whitelist,
}

impl MatchState {
    fn is_ignore(self) -> bool {
        self == MatchState::Ignore
    }
}

fn fold<G>(state: MatchState, m: Match<G>) -> MatchState {
    match m {
        Match::None => state,
        Match::Ignore(_) => MatchState::Ignore,
        Match::Whitelist(_) => MatchState::Whitelist,
    }
}

/// Syntactic hard-ignore check on a repo-relative path (§4.3): any component
/// named `.git`, `.sheaf`, or `.sheaf-v1`, or starting with `.sheaf-txn-`.
pub fn hard_ignored_rel(rel: &Path) -> bool {
    for comp in rel.components() {
        if let Component::Normal(c) = comp {
            let name = c.to_string_lossy();
            if HARD_IGNORED_DIRS.contains(&name.as_ref())
                || name.starts_with(HARD_IGNORED_PREFIX)
            {
                return true;
            }
        }
    }
    false
}

/// Built-in litter patterns (§4.3), in stable order.
pub fn litter_patterns() -> &'static [&'static str] {
    &LITTER_PATTERNS
}

/// Match `text` against a gitignore-style glob supporting `*` and `?` only —
/// sufficient for the built-in litter patterns (no character classes).
fn glob_match(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pat: Option<usize> = None;
    let mut star_text = 0usize;
    while ti < t.len() {
        if pi < p.len() && (p[pi] == b'?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_pat = Some(pi);
            pi += 1;
            star_text = ti;
        } else if let Some(sp) = star_pat {
            pi = sp + 1;
            star_text += 1;
            ti = star_text;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

struct RuleState {
    /// Global `core.excludesFile` matcher, built with the repo root so
    /// patterns resolve repo-relative like git's top-level ignores.
    global: Gitignore,
    global_path: Option<PathBuf>,
    /// `.git/info/exclude` matcher.
    repo_exclude: Gitignore,
    /// `.sheaf/ignore` matcher (highest precedence).
    sheaf_ignore: Gitignore,
    /// Per-directory `.gitignore` matchers keyed by absolute directory.
    /// Directories without a `.gitignore` hold an empty matcher.
    dir_gitignores: HashMap<PathBuf, Gitignore>,
    /// Registered rule files with the mtime last observed, for change
    /// detection.
    rule_files: Vec<(PathBuf, Option<SystemTime>)>,
    /// Absolute directories registered for `.gitignore` discovery.
    known_dirs: Vec<PathBuf>,
}

impl RuleState {
    fn register_rule_file(&mut self, path: PathBuf) {
        let mtime = mtime_of(&path);
        match self.rule_files.iter_mut().find(|(p, _)| p == &path) {
            Some(entry) => entry.1 = mtime,
            None => self.rule_files.push((path, mtime)),
        }
    }

    /// Ensure a matcher exists for `dir` (and register its `.gitignore` as a
    /// rule file). Idempotent.
    fn ensure_dir(&mut self, dir: &Path) {
        if self.dir_gitignores.contains_key(dir) {
            return;
        }
        if !self.known_dirs.iter().any(|d| d == dir) {
            self.known_dirs.push(dir.to_path_buf());
        }
        let gi_path = dir.join(".gitignore");
        if gi_path.is_file() {
            self.register_rule_file(gi_path.clone());
        }
        let gi = if gi_path.is_file() {
            build_matcher(dir, &gi_path)
        } else {
            Gitignore::empty()
        };
        self.dir_gitignores.insert(dir.to_path_buf(), gi);
    }

    /// Stat one registered rule file; returns true when it changed (or its
    /// presence flipped) and re-records the observed mtime.
    fn check_rule_file(&mut self, path: &Path) -> bool {
        let current = mtime_of(path);
        match self.rule_files.iter_mut().find(|(p, _)| p == path) {
            Some(entry) => {
                if entry.1 != current {
                    entry.1 = current;
                    true
                } else {
                    false
                }
            }
            None => {
                if current.is_some() {
                    self.register_rule_file(path.to_path_buf());
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Drop cached matchers and rebuild everything known (rule change).
    fn invalidate(&mut self, root: &Path, rules_root: &Path) {
        self.dir_gitignores.clear();
        let dirs = self.known_dirs.clone();
        for dir in dirs {
            let gi_path = dir.join(".gitignore");
            let gi = if gi_path.is_file() {
                build_matcher(&dir, &gi_path)
            } else {
                Gitignore::empty()
            };
            self.dir_gitignores.insert(dir, gi);
        }
        self.repo_exclude = build_matcher(root, &rules_root.join(".git").join("info").join("exclude"));
        self.sheaf_ignore = build_matcher(root, &rules_root.join(".sheaf").join("ignore"));
        match self.global_path.clone() {
            Some(p) => self.global = build_matcher(root, &p),
            None => self.global = Gitignore::empty(),
        }
    }
}

/// Live path classifier for one repo root.
///
/// All rule matchers are built against absolute paths; callers pass absolute
/// paths (repo root joined with the repo-relative path). Classification is
/// `&self`; rule refreshes take `&mut self`.
pub struct Classifier {
    root: PathBuf,
    /// Directory hosting `.git/info/exclude` and `.sheaf/ignore`. Equals `root`
    /// for main-tree classifiers and equals the parent repo root for View
    /// classifiers (whose `.gitignore` files live inside `root`).
    rules_root: PathBuf,
    options: CaptureOptions,
    state: RefCell<RuleState>,
    /// Set when matchers were rebuilt due to a rule change; consumed by
    /// [`Classifier::take_rules_invalidated`] so watchers can schedule a
    /// reconciliation (reclassified paths need a fresh walk).
    invalidated: bool,
}

impl Classifier {
    /// Production constructor: discovers the global excludes file from git
    /// config (`core.excludesFile`, then XDG defaults, then
    /// `$XDG_CONFIG_HOME/git/ignore`).
    pub fn new(root: &Path, options: &CaptureOptions) -> Self {
        let mut c = Self::without_global(root, options);
        c.set_global_excludes(gitconfig_excludes_path().as_deref());
        c
    }

    /// Classifier for a View directory rooted at `view_root`, inheriting
    /// `.git/info/exclude` and `.sheaf/ignore` from `repo_root` while reading
    /// nested `.gitignore` files from inside `view_root`.
    pub fn for_view(view_root: &Path, repo_root: &Path, options: &CaptureOptions) -> Self {
        let root = view_root.to_path_buf();
        let rules_root = repo_root.to_path_buf();
        let mut state = RuleState {
            global: Gitignore::empty(),
            global_path: None,
            repo_exclude: build_matcher(&root, &rules_root.join(".git").join("info").join("exclude")),
            sheaf_ignore: build_matcher(&root, &rules_root.join(".sheaf").join("ignore")),
            dir_gitignores: HashMap::new(),
            rule_files: Vec::new(),
            known_dirs: Vec::new(),
        };
        state.register_rule_file(rules_root.join(".git").join("info").join("exclude"));
        state.register_rule_file(rules_root.join(".sheaf").join("ignore"));
        let mut c = Self {
            root,
            rules_root,
            options: options.clone(),
            state: RefCell::new(state),
            invalidated: false,
        };
        c.set_global_excludes(gitconfig_excludes_path().as_deref());
        c.invalidated = false;
        c
    }

    /// Constructor for an already-validated pinned backing root alias —
    /// e.g. the daemon's noncanonical `/proc/<pid>/fd/<dirfd>` magic-link
    /// path to a directory fd opened before any overmount. Rule-file and
    /// global-exclude metadata IO then resolves through the alias directly
    /// to the real backing tree, never through a visible-root overmount.
    /// The caller must have validated the alias against the backing
    /// directory (dev/ino) and must keep the underlying fd alive.
    pub fn with_pinned_backing_root(alias: &Path, options: &CaptureOptions) -> Self {
        let mut c = Self::without_global(alias, options);
        c.set_global_excludes(gitconfig_excludes_path().as_deref());
        c
    }

    /// Constructor with no global excludes source: deterministic, for tests
    /// and for runtimes that resolve the global file themselves.
    pub fn without_global(root: &Path, options: &CaptureOptions) -> Self {
        let root = root.to_path_buf();
        let mut state = RuleState {
            global: Gitignore::empty(),
            global_path: None,
            repo_exclude: build_matcher(&root, &root.join(".git").join("info").join("exclude")),
            sheaf_ignore: build_matcher(&root, &root.join(".sheaf").join("ignore")),
            dir_gitignores: HashMap::new(),
            rule_files: Vec::new(),
            known_dirs: Vec::new(),
        };
        state.register_rule_file(root.join(".git").join("info").join("exclude"));
        state.register_rule_file(root.join(".sheaf").join("ignore"));
        Self {
            rules_root: root.clone(),
            root,
            options: options.clone(),
            state: RefCell::new(state),
            invalidated: false,
        }
    }

    /// Point the global excludes source at an explicit file (`None` clears
    /// it). Rebuilds immediately; mtime registration keeps it live.
    pub fn set_global_excludes(&mut self, path: Option<&Path>) {
        let mut st = self.state.borrow_mut();
        match path {
            Some(p) => {
                st.global = build_matcher(&self.root, p);
                st.register_rule_file(p.to_path_buf());
                st.global_path = Some(p.to_path_buf());
            }
            None => {
                st.global = Gitignore::empty();
                st.global_path = None;
            }
        }
        self.invalidated = true;
    }

    /// The repo root this classifier was built for.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Consume the rule-change flag: `true` once after matchers were rebuilt
    /// due to a rule change (watchers use it to schedule a full
    /// reconciliation so reclassified paths are re-detected).
    pub fn take_rules_invalidated(&mut self) -> bool {
        std::mem::take(&mut self.invalidated)
    }

    /// Register an absolute directory for `.gitignore` discovery (the watcher
    /// calls this for every directory it walks or watches). Matching also
    /// registers directories lazily, so this is an optimization, not a
    /// correctness requirement.
    pub fn note_dir(&mut self, dir_abs: &Path) {
        self.state.borrow_mut().ensure_dir(dir_abs);
    }

    /// Report that a rule file changed (inotify said so). Rebuilds matchers
    /// when the path is a registered rule file or a `.gitignore`; ignores
    /// anything else.
    pub fn rule_file_touched(&mut self, path_abs: &Path) {
        let is_rule = {
            let st = self.state.borrow();
            st.rule_files.iter().any(|(p, _)| p == path_abs)
                || path_abs == &self.root.join(".gitignore")
                || path_abs.file_name().is_some_and(|n| n == ".gitignore")
        };
        if !is_rule {
            return;
        }
        let mut st = self.state.borrow_mut();
        st.invalidate(&self.root, &self.rules_root);
        st.register_rule_file(path_abs.to_path_buf());
        self.invalidated = true;
    }

    /// Cheap live check for the root-level rule files that live outside the
    /// watched tree (`.git/info/exclude`, `.sheaf/ignore`, global excludes,
    /// root `.gitignore`). Callers should run this on every event batch; it
    /// stats a handful of files.
    pub fn refresh_root_rules(&mut self) {
        let candidates = self.root_rule_candidates();
        let mut stale = false;
        {
            let mut st = self.state.borrow_mut();
            for path in candidates {
                if st.check_rule_file(&path) {
                    stale = true;
                }
            }
        }
        if stale {
            self.state.borrow_mut().invalidate(&self.root, &self.rules_root);
            self.invalidated = true;
        }
    }

    /// Full rule sweep over every registered directory (call on periodic
    /// reconciliation): catches new or removed `.gitignore` files anywhere in
    /// the registered tree.
    pub fn refresh_dir_rules(&mut self) {
        let candidates = self.root_rule_candidates();
        let stale = {
            let mut st = self.state.borrow_mut();
            let mut stale = false;
            for path in candidates {
                if st.check_rule_file(&path) {
                    stale = true;
                }
            }
            let dirs = st.known_dirs.clone();
            for dir in dirs.iter() {
                let gi_path = dir.join(".gitignore");
                // `check_rule_file` is the authoritative change detector: it
                // reports a `.gitignore` appearing (present now, never
                // registered), an mtime change, and removal (registered mtime
                // -> absent). Deriving staleness from the matcher cache instead
                // would flag every registered directory that simply has no
                // `.gitignore` — `ensure_dir` caches an empty matcher for it —
                // falsely invalidating the rules on every sweep, which schedules
                // a full reconciliation at the wrong time.
                if st.check_rule_file(&gi_path) {
                    stale = true;
                }
            }
            stale
        };
        if stale {
            self.state.borrow_mut().invalidate(&self.root, &self.rules_root);
            self.invalidated = true;
        }
    }

    /// Classify an absolute path. `is_dir` must reflect the entry's type
    /// (directory-only gitignore patterns depend on it).
    pub fn classify(&self, abs: &Path, is_dir: bool) -> PathClass {
        let rel = match abs.strip_prefix(&self.root) {
            Ok(r) => r,
            // Not under the root: nothing git says applies; treat as
            // hard-ignored rather than guessing.
            Err(_) => return PathClass::HardIgnored,
        };
        if hard_ignored_rel(rel) {
            return PathClass::HardIgnored;
        }
        if self.git_ignored(abs, is_dir) {
            return PathClass::Volatile;
        }
        if let Some(name) = rel.file_name() {
            let name = name.to_string_lossy();
            if LITTER_PATTERNS.iter().any(|p| glob_match(p, &name)) {
                return PathClass::Litter;
            }
        }
        PathClass::Tracked
    }

    /// Whether git (any honored rule source) ignores this absolute path.
    pub fn git_ignored(&self, abs: &Path, is_dir: bool) -> bool {
        let rel = match abs.strip_prefix(&self.root) {
            Ok(r) => r,
            Err(_) => return false,
        };
        if rel.as_os_str().is_empty() {
            return self.chain_match(abs, is_dir).is_ignore();
        }
        // An excluded ancestor directory is absolute: git never descends into
        // excluded directories, so no deeper whitelist can re-include files
        // beneath one. Check shallowest ancestor first so excluded subtrees
        // (e.g. `target/...`) short-circuit at the top directory without
        // probing or registering nested directories beneath them.
        let mut cur = self.root.clone();
        let mut comps = rel.components().peekable();
        while let Some(comp) = comps.next() {
            let is_last = comps.peek().is_none();
            if let Component::Normal(c) = comp {
                cur.push(c);
                let check_is_dir = if is_last { is_dir } else { true };
                if self.chain_match(&cur, check_is_dir).is_ignore() {
                    return true;
                }
            }
        }
        false
    }

    /// Whether a repo-relative path falls under a configured `volatile.exclude`
    /// heavy tree (matched at any depth, component-wise).
    pub fn ring_excluded(&self, rel: &Path) -> bool {
        for pat in &self.options.volatile_exclude {
            let pat = pat.strip_suffix('/').unwrap_or(pat);
            if pat.is_empty() {
                continue;
            }
            if rel == Path::new(pat) {
                return true;
            }
            for comp in rel.components() {
                if let Component::Normal(c) = comp {
                    if c.to_string_lossy() == pat {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Litter check for a bare file name (built-in patterns only).
    pub fn is_litter_name(&self, name: &str) -> bool {
        LITTER_PATTERNS.iter().any(|p| glob_match(p, name))
    }

    /// Build a reusable per-directory context for top-down tree walks where
    /// `dir_abs` (and all of its ancestors) are already known to be
    /// non-ignored. Ensures `.gitignore` matchers for `dir_abs` and its
    /// ancestors once so classifying thousands of direct children avoids
    /// repeated ancestor walks and allocations.
    pub fn dir_context(&self, dir_abs: &Path) -> DirClassifyCtx<'_> {
        let mut ancestors = self.ancestor_dirs(dir_abs);
        if dir_abs != self.root && dir_abs.starts_with(&self.root) {
            ancestors.push(dir_abs.to_path_buf());
        }
        {
            let mut st = self.state.borrow_mut();
            st.ensure_dir(&self.root);
            for dir in &ancestors {
                st.ensure_dir(dir);
            }
        }
        DirClassifyCtx {
            classifier: self,
            dir_abs: dir_abs.to_path_buf(),
            ancestors,
        }
    }

    /// Evaluate the full rule chain for one absolute path (git precedence:
    /// last match wins; deeper `.gitignore` files override shallower ones;
    /// `.sheaf/ignore` wins over everything). Lazily registers directories
    /// it encounters.
    fn chain_match(&self, abs: &Path, is_dir: bool) -> MatchState {
        let ancestors = self.ancestor_dirs(abs);
        // Pass 1: ensure matchers exist for the root and every ancestor
        // directory of `abs`.
        {
            let mut st = self.state.borrow_mut();
            st.ensure_dir(&self.root);
            for dir in &ancestors {
                st.ensure_dir(dir);
            }
        }
        // Pass 2: fold matches, shallowest source first, last match wins.
        self.chain_match_with_ancestors(abs, is_dir, &ancestors)
    }

    fn chain_match_with_ancestors(&self, abs: &Path, is_dir: bool, ancestors: &[PathBuf]) -> MatchState {
        let st = self.state.borrow();
        let mut state = MatchState::None;
        state = fold(state, st.global.matched(abs, is_dir));
        state = fold(state, st.repo_exclude.matched(abs, is_dir));
        for dir in ancestors {
            if let Some(gi) = st.dir_gitignores.get(dir) {
                state = fold(state, gi.matched(abs, is_dir));
            }
        }
        state = fold(state, st.sheaf_ignore.matched(abs, is_dir));
        state
    }

    /// Absolute root + every ancestor directory of `abs` (excluding `abs`
    /// itself: an entry is never matched by its own directory's `.gitignore`).
    fn ancestor_dirs(&self, abs: &Path) -> Vec<PathBuf> {
        let mut out = vec![self.root.clone()];
        let rel = match abs.strip_prefix(&self.root) {
            Ok(r) => r,
            Err(_) => return out,
        };
        let mut cur = PathBuf::new();
        let comps: Vec<_> = rel.components().collect();
        let dir_comps = if comps.is_empty() {
            &comps[..]
        } else {
            &comps[..comps.len() - 1]
        };
        for comp in dir_comps {
            if let Component::Normal(c) = comp {
                cur.push(c);
                out.push(self.root.join(&cur));
            }
        }
        out
    }

    fn root_rule_candidates(&self) -> Vec<PathBuf> {
        let mut candidates = vec![
            self.rules_root.join(".git").join("info").join("exclude"),
            self.rules_root.join(".sheaf").join("ignore"),
            self.root.join(".gitignore"),
        ];
        let st = self.state.borrow();
        if let Some(p) = &st.global_path {
            candidates.push(p.clone());
        }
        candidates
    }
}

/// Pre-computed ancestor context for classifying direct children of a known
/// non-ignored directory during top-down tree walks.
pub struct DirClassifyCtx<'a> {
    classifier: &'a Classifier,
    dir_abs: PathBuf,
    ancestors: Vec<PathBuf>,
}

impl<'a> DirClassifyCtx<'a> {
    /// Classify direct child `name` under `self.dir_abs` without re-checking
    /// already-verified non-ignored ancestors or allocating `ancestor_dirs`.
    pub fn classify_child(&self, name: &std::ffi::OsStr, is_dir: bool) -> PathClass {
        let name_str = name.to_string_lossy();
        if HARD_IGNORED_DIRS.contains(&name_str.as_ref())
            || name_str.starts_with(HARD_IGNORED_PREFIX)
        {
            return PathClass::HardIgnored;
        }
        let child_abs = self.dir_abs.join(name);
        if self
            .classifier
            .chain_match_with_ancestors(&child_abs, is_dir, &self.ancestors)
            .is_ignore()
        {
            return PathClass::Volatile;
        }
        if LITTER_PATTERNS.iter().any(|p| glob_match(p, &name_str)) {
            return PathClass::Litter;
        }
        PathClass::Tracked
    }
}

fn mtime_of(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

/// Build a matcher for `file` with patterns resolved against `root` (git
/// semantics: a `.gitignore` resolves against its own directory;
/// `.git/info/exclude`, `.sheaf/ignore`, and global excludes resolve against
/// the repo root). Missing file → empty matcher. Parse problems are logged,
/// never swallowed: the source degrades to empty and the runtime keeps
/// running.
fn build_matcher(root: &Path, file: &Path) -> Gitignore {
    if !file.is_file() {
        return Gitignore::empty();
    }
    let mut builder = GitignoreBuilder::new(root);
    if let Some(err) = builder.add(file) {
        tracing::warn!(
            path = %file.display(),
            error = %err,
            "gitignore rule file entry failed; source degraded to empty"
        );
        return Gitignore::empty();
    }
    match builder.build() {
        Ok(gi) => gi,
        Err(err) => {
            tracing::warn!(
                path = %file.display(),
                error = %err,
                "gitignore rule file invalid; source degraded to empty"
            );
            Gitignore::empty()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_basics() {
        assert!(glob_match("4913", "4913"));
        assert!(!glob_match("4913", "49135"));
        assert!(glob_match("*~", "main.rs~"));
        assert!(glob_match(".*.sw?", ".main.rs.swp"));
        assert!(!glob_match(".*.sw?", ".swp"));
        assert!(glob_match(".#*", ".#main.rs"));
        assert!(glob_match("#*#", "#main.rs#"));
        assert!(glob_match("*___jb_tmp___", "main___jb_tmp___"));
        assert!(glob_match("*___jb_old___", "x___jb_old___"));
        assert!(!glob_match("*___jb_tmp___", "main___jb_old___"));
    }

    #[test]
    fn hard_ignore_components() {
        assert!(hard_ignored_rel(Path::new(".git")));
        assert!(hard_ignored_rel(Path::new("a/.git/config")));
        assert!(hard_ignored_rel(Path::new(".sheaf")));
        assert!(hard_ignored_rel(Path::new(".sheaf-v1")));
        assert!(hard_ignored_rel(Path::new(".sheaf-txn-42")));
        assert!(hard_ignored_rel(Path::new("sub/.sheaf-txn-7/x")));
        assert!(!hard_ignored_rel(Path::new("src/main.rs")));
        assert!(!hard_ignored_rel(Path::new(".github/workflows/ci.yml")));
        assert!(!hard_ignored_rel(Path::new(".sheafx")));
    }
}