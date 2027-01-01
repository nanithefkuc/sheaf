//! CaptureOptions config-parsing tests (design §6.2): missing file, partial
//! sections, other sections ignored, and explicit `InvalidData` for
//! malformed TOML/types/ranges. A typo'd safety knob must never be silently
//! discarded. Deterministic; fixtures live in temp dirs.

use std::{fs, path::Path};

use sheaf_capture::CaptureOptions;

fn parse(dir: &Path, text: &str) -> std::io::Result<CaptureOptions> {
    let path = dir.join("config.toml");
    fs::write(&path, text).unwrap();
    CaptureOptions::from_config(&path)
}

/// `CaptureOptions` is a frozen type without `PartialEq`; compare field-wise.
fn assert_all_defaults(opts: &CaptureOptions) {
    let d = CaptureOptions::default();
    assert_eq!(opts.settle_ms, d.settle_ms);
    assert_eq!(opts.reconcile_interval_s, d.reconcile_interval_s);
    assert_eq!(opts.max_open_ms, d.max_open_ms);
    assert_eq!(opts.litter_grace_ms, d.litter_grace_ms);
    assert_eq!(opts.max_text_bytes, d.max_text_bytes);
    assert_eq!(opts.ring_bytes, d.ring_bytes);
    assert_eq!(opts.max_volatile_file_bytes, d.max_volatile_file_bytes);
    assert_eq!(opts.volatile_exclude, d.volatile_exclude);
    assert_eq!(opts.opgroup_min_files, d.opgroup_min_files);
    assert_eq!(opts.opgroup_window_ms, d.opgroup_window_ms);
}

#[test]
fn missing_file_yields_defaults() {
    let dir = tempfile::TempDir::new().unwrap();
    let opts = CaptureOptions::from_config(&dir.path().join("nope.toml")).unwrap();
    assert_all_defaults(&opts);
}

#[test]
fn full_config_parses_exact_values() {
    let dir = tempfile::TempDir::new().unwrap();
    let opts = parse(
        dir.path(),
        r#"
[capture]
backend = "watcher"
settle_ms = 120
max_open_ms = 9000
max_text_bytes = 4194304
litter_grace_ms = 3000
reconcile_interval_s = 30

[volatile]
ring_bytes = 134217728
max_file_bytes = 2097152
exclude = ["target/", "node_modules/"]

[opgroup]
min_files = 8
window_ms = 1000
"#,
    )
    .unwrap();
    assert_eq!(opts.settle_ms, 120);
    assert_eq!(opts.max_open_ms, 9000);
    assert_eq!(opts.max_text_bytes, 4194304);
    assert_eq!(opts.litter_grace_ms, 3000);
    assert_eq!(opts.reconcile_interval_s, 30);
    assert_eq!(opts.ring_bytes, 134217728);
    assert_eq!(opts.max_volatile_file_bytes, 2097152);
    assert_eq!(opts.volatile_exclude, ["target/", "node_modules/"]);
    assert_eq!(opts.opgroup_min_files, 8);
    assert_eq!(opts.opgroup_window_ms, 1000);
}

#[test]
fn partial_sections_inherit_defaults() {
    let dir = tempfile::TempDir::new().unwrap();
    let opts = parse(dir.path(), "[capture]\nsettle_ms = 10\n").unwrap();
    assert_eq!(opts.settle_ms, 10);
    let defaults = CaptureOptions::default();
    assert_eq!(opts.reconcile_interval_s, defaults.reconcile_interval_s);
    assert_eq!(opts.ring_bytes, defaults.ring_bytes);
    assert_eq!(opts.volatile_exclude, defaults.volatile_exclude);
    assert_eq!(opts.opgroup_window_ms, defaults.opgroup_window_ms);
}

#[test]
fn other_sections_are_ignored() {
    let dir = tempfile::TempDir::new().unwrap();
    let opts = parse(
        dir.path(),
        r#"
[storage]
snapshot_every = 512

[conflict]
policy = "manual"

[capture]
settle_ms = 42
"#,
    )
    .unwrap();
    assert_eq!(opts.settle_ms, 42);
    let defaults = CaptureOptions::default();
    assert_eq!(opts.ring_bytes, defaults.ring_bytes);
}

#[test]
fn malformed_toml_is_invalid_data() {
    let dir = tempfile::TempDir::new().unwrap();
    let err = parse(dir.path(), "this is not [ toml").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn wrong_type_is_invalid_data() {
    let dir = tempfile::TempDir::new().unwrap();
    let err = parse(dir.path(), "[capture]\nsettle_ms = \"fast\"\n").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn float_for_integer_is_invalid_data() {
    let dir = tempfile::TempDir::new().unwrap();
    let err = parse(dir.path(), "[capture]\nsettle_ms = 1.5\n").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn negative_is_invalid_data() {
    let dir = tempfile::TempDir::new().unwrap();
    let err = parse(dir.path(), "[capture]\nsettle_ms = -1\n").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn unknown_key_in_known_section_is_invalid_data() {
    let dir = tempfile::TempDir::new().unwrap();
    // A typo'd safety knob must never be silently discarded.
    let err = parse(dir.path(), "[capture]\nsettel_ms = 5\n").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    let err = parse(dir.path(), "[volatile]\nrign_bytes = 5\n").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    // Wrong type for a known key is likewise explicit.
    let err = parse(dir.path(), "[capture]\nbackend = 5\n").unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn unknown_top_level_section_is_ignored() {
    let dir = tempfile::TempDir::new().unwrap();
    let opts = parse(dir.path(), "[mystery]\nx = 1\n").unwrap();
    assert_all_defaults(&opts);
}

#[test]
fn backend_key_accepted_but_not_mapped() {
    let dir = tempfile::TempDir::new().unwrap();
    // `backend` is parsed as a known section key (so unknown values inside
    // [capture] are still config errors) but is not part of CaptureOptions:
    // backend selection is the runtime's decision.
    let opts = parse(dir.path(), "[capture]\nbackend = \"fuse\"\nsettle_ms = 7\n").unwrap();
    assert_eq!(opts.settle_ms, 7);
}

#[test]
fn empty_file_and_comments_yield_defaults() {
    let dir = tempfile::TempDir::new().unwrap();
    assert_all_defaults(&parse(dir.path(), "").unwrap());
    assert_all_defaults(&parse(dir.path(), "# just a comment\n\n# another\n").unwrap());
}