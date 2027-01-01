//! Classification for every §3.2 rule (2–5) and their precedence.

use proptest::prelude::*;

use sheaf_core::blob::MemBlobs;
use sheaf_core::classify::{ClassifyRules, Pattern, classify};
use sheaf_core::diff::payload_for_capture;
use sheaf_core::dirop::RelPath;
use sheaf_core::sheet::{ContentKind, SheetPayload};

fn p(path: &str) -> RelPath {
    RelPath::new(path).unwrap()
}

fn rules_with(lww: &[&str], binary: &[&str], text: &[&str], max_text_bytes: u64) -> ClassifyRules {
    ClassifyRules {
        lww: lww.iter().map(|s| Pattern::new(*s)).collect(),
        binary: binary.iter().map(|s| Pattern::new(*s)).collect(),
        text: text.iter().map(|s| Pattern::new(*s)).collect(),
        max_text_bytes,
    }
}

#[test]
fn default_lww_patterns_each_match() {
    let rules = ClassifyRules::default();
    let cases = [
        "Cargo.lock",
        "package-lock.json",
        "pnpm-lock.yaml",
        "yarn.lock",
        "go.sum",
        "app.min.js",
        "bundle.js.map",
    ];
    for case in cases {
        assert_eq!(
            classify(&p(case), b"plain text", false, &rules),
            ContentKind::TextLww,
            "{case}"
        );
        assert_eq!(
            classify(
                &p(&format!("nested/dir/{case}")),
                b"plain text",
                false,
                &rules
            ),
            ContentKind::TextLww,
            "nested/{case}"
        );
    }
    assert_eq!(
        classify(&p("src/Cargo.tomlx"), b"plain text", false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("src/app.min.jsx"), b"plain text", false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("src/readme.md"), b"plain text", false, &rules),
        ContentKind::Text
    );
}

#[test]
fn lww_pattern_wins_over_content_and_binary_text_patterns() {
    let rules = rules_with(&["*.dat"], &["*.dat"], &["*.dat"], 1024);
    // Binary bytes would be Binary, but lww is first.
    assert_eq!(
        classify(&p("x.dat"), b"\xff\xfe", false, &rules),
        ContentKind::TextLww
    );
}

#[test]
fn binary_pattern_wins_over_text_pattern() {
    let rules = rules_with(&[], &["*.dat"], &["*.dat"], 1024);
    assert_eq!(
        classify(&p("x.dat"), b"valid utf-8", false, &rules),
        ContentKind::Binary
    );
}

#[test]
fn binary_pattern_forces_binary_on_valid_text() {
    let rules = rules_with(&[], &["*.bin"], &[], 1024);
    assert_eq!(
        classify(&p("x.bin"), "é漢😀".as_bytes(), false, &rules),
        ContentKind::Binary
    );
}

#[test]
fn text_pattern_only_forces_valid_utf8() {
    let rules = rules_with(&[], &[], &["*.txt"], 1024);
    // Latin-1 is not UTF-8: forcing text must not violate `Text ⇒ UTF-8`.
    assert_eq!(
        classify(&p("notes.txt"), b"caf\xe9 latin-1", false, &rules),
        ContentKind::Binary
    );
    // NUL is valid UTF-8 and stays Text when the user forces text.
    assert_eq!(
        classify(&p("x.txt"), b"nul \0 byte", false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("x.txt"), "é漢😀".as_bytes(), false, &rules),
        ContentKind::Text
    );
}

#[test]
fn latin1_forced_text_flows_through_payload_bridge() {
    let rules = rules_with(&[], &[], &["*.txt"], 1024);
    let bytes = b"caf\xe9 latin-1";
    let kind = classify(&p("notes.txt"), bytes, false, &rules);
    assert_eq!(kind, ContentKind::Binary);

    let mut blobs = MemBlobs::default();
    let first = payload_for_capture(None, kind, bytes, &mut blobs);
    assert!(matches!(
        first,
        Some(SheetPayload::Whole {
            kind: ContentKind::Binary,
            ..
        })
    ));
    // Recapture with different bytes must not panic either.
    payload_for_capture(Some((kind, bytes)), kind, b"other \xff", &mut blobs);
}

#[test]
fn text_pattern_wins_over_size() {
    // Rule 2 precedes rule 3: forcing text is not undone by the size cap.
    let rules = rules_with(&[], &[], &["*.txt"], 4);
    assert_eq!(
        classify(&p("x.txt"), b"longer than four bytes", false, &rules),
        ContentKind::Text
    );
}

#[test]
fn lww_pattern_wins_over_size() {
    let rules = rules_with(&["*.lock"], &[], &[], 4);
    assert_eq!(
        classify(&p("x.lock"), b"longer than four bytes", false, &rules),
        ContentKind::TextLww
    );
}

#[test]
fn binary_pattern_wins_over_size() {
    let rules = rules_with(&[], &["*.bin"], &[], 4);
    assert_eq!(
        classify(&p("x.bin"), b"longer than four bytes", false, &rules),
        ContentKind::Binary
    );
}

#[test]
fn size_threshold_is_strictly_greater_than() {
    let rules = rules_with(&[], &[], &[], 8);
    assert_eq!(
        classify(&p("exact.txt"), b"12345678", false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("over.txt"), b"123456789", false, &rules),
        ContentKind::TextLww
    );
}

#[test]
fn oversize_binary_stays_binary() {
    let rules = rules_with(&[], &[], &[], 4);
    // Invalid UTF-8, so rule 4 (content) decides before size can matter.
    assert_eq!(
        classify(&p("blob"), b"\xff\xfe\xfd\xfc\xfb", false, &rules),
        ContentKind::Binary
    );
    // Valid UTF-8 but containing NUL: also Binary, not TextLww.
    assert_eq!(
        classify(&p("blob2"), b"abcdef\0g", false, &rules),
        ContentKind::Binary
    );
}

#[test]
fn content_rules() {
    let rules = ClassifyRules::default();
    assert_eq!(classify(&p("empty"), b"", false, &rules), ContentKind::Text);
    assert_eq!(
        classify(&p("utf8"), "é漢😀".as_bytes(), false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("utf8"), b"abc\r\ndef", false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("nul"), b"abc\0def", false, &rules),
        ContentKind::Binary
    );
    assert_eq!(
        classify(&p("invalid"), b"\xff\xfe", false, &rules),
        ContentKind::Binary
    );
    // Latin-1 bytes are not valid UTF-8.
    assert_eq!(
        classify(&p("latin1"), b"caf\xe9", false, &rules),
        ContentKind::Binary
    );
}

#[test]
fn symlinks_are_always_symlink() {
    let rules = ClassifyRules::default();
    assert_eq!(
        classify(&p("link"), b"target", true, &rules),
        ContentKind::Symlink
    );
    assert_eq!(
        classify(&p("link"), b"\xff\xfe", true, &rules),
        ContentKind::Symlink
    );
    assert_eq!(
        classify(&p("link"), b"", true, &rules),
        ContentKind::Symlink
    );
    // Structural rule wins even for a name on the lww list. See the report.
    assert_eq!(
        classify(&p("Cargo.lock"), b"target", true, &rules),
        ContentKind::Symlink
    );
    // Not a symlink: the same bytes and name fall through to lww.
    assert_eq!(
        classify(&p("Cargo.lock"), b"target", false, &rules),
        ContentKind::TextLww
    );
}

#[test]
fn empty_rule_lists_fall_through_to_content() {
    let rules = ClassifyRules::empty();
    assert_eq!(
        classify(&p("Cargo.lock"), b"x", false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("x.bin"), b"\xff", false, &rules),
        ContentKind::Binary
    );
    assert_eq!(
        classify(&p("x.txt"), b"\xff", false, &rules),
        ContentKind::Binary
    );
}

#[test]
fn basename_patterns_match_at_any_depth() {
    let rules = rules_with(&[], &[], &["*.log"], 1024);
    assert_eq!(
        classify(&p("var/log/app.log"), b"text", false, &rules),
        ContentKind::Text
    );
    // Forced text on NUL bytes proves the basename matched at depth (default
    // content classification would be Binary).
    assert_eq!(
        classify(&p("other/var/log/app.log"), b"nul \0 byte", false, &rules),
        ContentKind::Text
    );
    assert_eq!(
        classify(&p("other/var/log/app.log.bak"), b"\xff", false, &rules),
        ContentKind::Binary
    );
}

#[test]
fn slash_patterns_match_the_whole_path() {
    let rules = rules_with(&[], &["target/**"], &[], 1024);
    assert_eq!(
        classify(&p("target/debug/app"), b"text", false, &rules),
        ContentKind::Binary
    );
    assert_eq!(
        classify(&p("src/target/debug/app"), b"text", false, &rules),
        ContentKind::Text
    );
}

#[test]
fn question_mark_matches_one_scalar() {
    let rules = rules_with(&[], &["file?.bin"], &[], 1024);
    assert_eq!(
        classify(&p("fileé.bin"), b"text", false, &rules),
        ContentKind::Binary
    );
    assert_eq!(
        classify(&p("file12.bin"), b"text", false, &rules),
        ContentKind::Text
    );
}

const PATH_COMPONENTS: &[&str] = &["a", "b", "notes.txt", "é", "dir", "x.min.js"];
const PATTERN_FRAGMENTS: &[&str] = &[
    "*", "?", "**", "/", ".", "txt", "notes", "a", "Cargo", ".lock", ".min.js", "é",
];

fn path_strategy() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(PATH_COMPONENTS), 1..4)
        .prop_map(|parts| parts.join("/"))
}

fn pattern_strategy() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(PATTERN_FRAGMENTS), 0..5)
        .prop_map(|parts| parts.concat())
}

fn rules_strategy() -> impl Strategy<Value = ClassifyRules> {
    (
        prop::collection::vec(pattern_strategy(), 0..3),
        prop::collection::vec(pattern_strategy(), 0..3),
        prop::collection::vec(pattern_strategy(), 0..3),
        0u64..64,
    )
        .prop_map(|(lww, binary, text, max_text_bytes)| ClassifyRules {
            lww: lww.into_iter().map(Pattern::new).collect(),
            binary: binary.into_iter().map(Pattern::new).collect(),
            text: text.into_iter().map(Pattern::new).collect(),
            max_text_bytes,
        })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Every kind `classify` emits must be safe to hand to the capture bridge,
    /// both as a first capture and as a recapture with different bytes.
    #[test]
    fn classify_output_flows_through_payload_bridge(
        path in path_strategy(),
        bytes1 in prop::collection::vec(any::<u8>(), 0..64),
        bytes2 in prop::collection::vec(any::<u8>(), 0..64),
        symlink1 in any::<bool>(),
        symlink2 in any::<bool>(),
        rules in rules_strategy(),
    ) {
        let path = RelPath::new(path).expect("generated path is valid");
        let mut blobs = MemBlobs::default();

        let kind1 = classify(&path, &bytes1, symlink1, &rules);
        let first = payload_for_capture(None, kind1, &bytes1, &mut blobs);
        prop_assert!(first.is_some());

        let kind2 = classify(&path, &bytes2, symlink2, &rules);
        let _recapture = payload_for_capture(Some((kind1, &bytes1)), kind2, &bytes2, &mut blobs);
    }
}
