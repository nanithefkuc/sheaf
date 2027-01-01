//! Classifier tests (design §4.3). Deterministic: no global git excludes
//! (`without_global`) unless a test installs an explicit file; all fixtures
//! live in temp dirs.

use std::{fs, path::PathBuf};

use sheaf_capture::{
    CaptureOptions,
    classifier::{Classifier, PathClass, hard_ignored_rel, litter_patterns},
};

fn opts() -> CaptureOptions {
    CaptureOptions::default()
}

/// Temp tree + classifier over its canonicalized root.
fn setup(files: &[(&str, &str)]) -> (tempfile::TempDir, Classifier, PathBuf) {
    let dir = tempfile::TempDir::new().unwrap();
    for (rel, content) in files {
        let p = dir.path().join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(p, content).unwrap();
    }
    let root = dir.path().canonicalize().unwrap();
    let classifier = Classifier::without_global(&root, &opts());
    (dir, classifier, root)
}

fn class(c: &Classifier, root: &PathBuf, rel: &str, is_dir: bool) -> PathClass {
    c.classify(&root.join(rel), is_dir)
}

#[test]
fn basic_tracked_volatile() {
    let (_d, c, root) = setup(&[(".gitignore", "*.log\n"), ("a.log", "x"), ("a.txt", "y")]);
    assert_eq!(class(&c, &root, "a.log", false), PathClass::Volatile);
    assert_eq!(class(&c, &root, "a.txt", false), PathClass::Tracked);
}

#[test]
fn deeper_gitignore_overrides_shallower() {
    // git semantics: last match wins, deeper rule files override shallower.
    let (_d, c, root) = setup(&[
        (".gitignore", "*.txt\n"),
        ("sub/.gitignore", "!keep.txt\n"),
        ("sub/keep.txt", "a"),
        ("sub/other.txt", "b"),
    ]);
    assert_eq!(class(&c, &root, "sub/keep.txt", false), PathClass::Tracked);
    assert_eq!(class(&c, &root, "sub/other.txt", false), PathClass::Volatile);
}

#[test]
fn negation_within_same_file() {
    let (_d, c, root) = setup(&[(".gitignore", "*.log\n!keep.log\n")]);
    assert_eq!(class(&c, &root, "keep.log", false), PathClass::Tracked);
    assert_eq!(class(&c, &root, "other.log", false), PathClass::Volatile);
}

#[test]
fn excluded_parent_dir_is_absolute() {
    // git does not descend into excluded directories: a nested whitelist
    // cannot re-include files beneath an excluded directory.
    let (_d, c, root) = setup(&[
        (".gitignore", "excl/\n"),
        ("excl/.gitignore", "!*.txt\n"),
        ("excl/a.txt", "x"),
    ]);
    assert_eq!(class(&c, &root, "excl", true), PathClass::Volatile);
    assert_eq!(class(&c, &root, "excl/a.txt", false), PathClass::Volatile);
}

#[test]
fn anchored_pattern_matches_root_only() {
    let (_d, c, root) = setup(&[(".gitignore", "/root-only.txt\n")]);
    assert_eq!(class(&c, &root, "root-only.txt", false), PathClass::Volatile);
    fs::create_dir(root.join("sub")).unwrap();
    assert_eq!(
        class(&c, &root, "sub/root-only.txt", false),
        PathClass::Tracked
    );
}

#[test]
fn dir_only_pattern_respects_kind() {
    let (_d, c, root) = setup(&[(".gitignore", "logs/\n")]);
    fs::create_dir(root.join("logs")).unwrap();
    assert_eq!(class(&c, &root, "logs", true), PathClass::Volatile);
    fs::remove_dir(root.join("logs")).unwrap();
    fs::write(root.join("logs"), b"x").unwrap();
    assert_eq!(class(&c, &root, "logs", false), PathClass::Tracked);
}

#[test]
fn info_exclude_honored() {
    let (_d, c, root) = setup(&[(".git/info/exclude", "secret.txt\n")]);
    assert_eq!(class(&c, &root, "secret.txt", false), PathClass::Volatile);
    assert_eq!(class(&c, &root, "other.txt", false), PathClass::Tracked);
}

#[test]
fn sheaf_ignore_has_highest_precedence() {
    let (_d, c, root) = setup(&[(".gitignore", "*.txt\n"), (".sheaf/ignore", "!*.txt\n")]);
    assert_eq!(class(&c, &root, "a.txt", false), PathClass::Tracked);
}

#[test]
fn global_excludes_explicit_file() {
    let (dir, mut c, root) = setup(&[]);
    let global = dir.path().join("global-ignore");
    fs::write(&global, "*.bak\n").unwrap();
    c.set_global_excludes(Some(&global));
    assert_eq!(class(&c, &root, "x.bak", false), PathClass::Volatile);
    assert_eq!(class(&c, &root, "x.txt", false), PathClass::Tracked);
    c.set_global_excludes(None);
    assert_eq!(class(&c, &root, "x.bak", false), PathClass::Tracked);
}

#[test]
fn litter_patterns_class() {
    let (_d, c, root) = setup(&[]);
    for name in [
        "foo~",
        ".main.rs.swp",
        "4913",
        ".#main.rs",
        "#main.rs#",
        "a___jb_tmp___",
        "a___jb_old___",
    ] {
        assert_eq!(
            class(&c, &root, name, false),
            PathClass::Litter,
            "{name} must be litter"
        );
    }
    assert_eq!(class(&c, &root, "main.rs", false), PathClass::Tracked);
    assert_eq!(class(&c, &root, "foo.txt~x", false), PathClass::Tracked);
    // The built-in list matches the design §4.3 set.
    assert_eq!(
        litter_patterns(),
        &[
            ".*.sw?",
            "4913",
            "*~",
            ".#*",
            "#*#",
            "*___jb_tmp___",
            "*___jb_old___"
        ]
    );
}

#[test]
fn hard_ignore_wins_over_everything() {
    let (_d, c, root) = setup(&[
        (".git/config", "x"),
        (".sheaf/state", "y"),
        (".sheaf-v1/z", "z"),
        (".sheaf-txn-9/t", "t"),
    ]);
    assert_eq!(
        class(&c, &root, ".git/config", false),
        PathClass::HardIgnored
    );
    assert_eq!(
        class(&c, &root, ".sheaf/state", false),
        PathClass::HardIgnored
    );
    assert_eq!(
        class(&c, &root, ".sheaf-v1/z", false),
        PathClass::HardIgnored
    );
    assert_eq!(
        class(&c, &root, ".sheaf-txn-9/t", false),
        PathClass::HardIgnored
    );
    assert!(hard_ignored_rel(PathBuf::from("deep/.git/x").as_path()));
    assert!(!hard_ignored_rel(PathBuf::from("deep/x").as_path()));
}

#[test]
fn volatile_beats_litter() {
    // A git-ignored litter-named file is Volatile (ring candidate), not
    // Litter: §3.2 rule 1 applies the path class before litter.
    let (_d, c, root) = setup(&[(".gitignore", "*.swp\n")]);
    assert_eq!(class(&c, &root, "a.swp", false), PathClass::Volatile);
}

#[test]
fn ring_exclusion_heavy_trees() {
    let (_d, c, _root) = setup(&[]);
    assert!(c.ring_excluded(PathBuf::from("target/debug/x").as_path()));
    assert!(c.ring_excluded(PathBuf::from("node_modules").as_path()));
    assert!(c.ring_excluded(PathBuf::from("packages/app/node_modules/y").as_path()));
    assert!(c.ring_excluded(PathBuf::from("dist/a.js").as_path()));
    assert!(!c.ring_excluded(PathBuf::from("src/main.rs").as_path()));
    // Component-wise, not a name-prefix match.
    assert!(!c.ring_excluded(PathBuf::from("targeting/x").as_path()));
}

#[test]
fn live_rule_reload_root_gitignore() {
    let (_d, mut c, root) = setup(&[(".gitignore", "*.tmp\n")]);
    assert_eq!(class(&c, &root, "x.tmp", false), PathClass::Volatile);
    // Rewrite the rule file (mtime changes) and refresh.
    std::thread::sleep(std::time::Duration::from_millis(5));
    fs::write(root.join(".gitignore"), b"").unwrap();
    c.refresh_root_rules();
    assert!(c.take_rules_invalidated(), "rule change must be reported");
    assert_eq!(class(&c, &root, "x.tmp", false), PathClass::Tracked);
}

#[test]
fn nested_rule_file_registered_and_live() {
    let (_d, mut c, root) = setup(&[("sub/.gitignore", "*.tmp\n")]);
    assert_eq!(class(&c, &root, "sub/x.tmp", false), PathClass::Volatile);
    std::thread::sleep(std::time::Duration::from_millis(5));
    fs::write(root.join("sub/.gitignore"), b"").unwrap();
    c.refresh_dir_rules();
    assert!(c.take_rules_invalidated());
    assert_eq!(class(&c, &root, "sub/x.tmp", false), PathClass::Tracked);
}

#[test]
fn ignored_top_dir_short_circuits_deep_nested_paths() {
    let (_d, c, root) = setup(&[(".gitignore", "/target\n")]);
    assert_eq!(
        class(&c, &root, "target/llvm-cov-target/debug/deps/a.profraw", false),
        PathClass::Volatile
    );
    assert_eq!(
        class(&c, &root, "src/target/file.rs", false),
        PathClass::Tracked
    );
}