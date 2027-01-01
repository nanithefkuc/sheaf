//! §10.1 #9: `apply(diff(a, b), a) == b` with multi-byte UTF-8, CRLF, and
//! missing trailing newlines, plus the §3.3 locality and char-boundary
//! properties.

use proptest::prelude::*;

use sheaf_core::diff::{apply, diff};
use sheaf_core::sheet::PosOp;

/// Fragments chosen to exercise 1-, 2-, 3-, and 4-byte UTF-8 code points,
/// CRLF, bare CR, and every newline/trailing-newline shape.
const FRAGMENTS: &[&str] = &[
    "a", "b", "hello", " ", "\t", "\n", "\r\n", "\r", "é", "ß", "漢", "字", "😀", "🦀", "\u{0301}",
    "0", "_", "=", "//",
];

fn text_strategy() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(FRAGMENTS), 0..72).prop_map(|parts| parts.concat())
}

/// Characters that can appear inside a line (no CR/LF).
const LINE_FRAGMENTS: &[&str] = &[
    "a", "b", "foo", " ", "\t", "é", "ß", "漢", "😀", "🦀", "\u{0301}", "0", "_", "=", ";",
];

fn line_strategy() -> impl Strategy<Value = String> {
    prop::collection::vec(prop::sample::select(LINE_FRAGMENTS), 0..10)
        .prop_map(|parts| parts.concat())
}

/// Replay ops by hand while asserting every offset lies on a char boundary of
/// the document at that point. Returns the resulting document.
fn replay_checked(base: &str, ops: &[PosOp]) -> String {
    let mut doc = base.to_string();
    for op in ops {
        match op {
            PosOp::Insert { byte_pos, bytes } => {
                assert!(
                    doc.is_char_boundary(*byte_pos),
                    "insert at {byte_pos} splits a code point; doc {doc:?}, ops {ops:?}"
                );
                let text = std::str::from_utf8(bytes)
                    .expect("diff only inserts slices of a valid UTF-8 document");
                doc.replace_range(*byte_pos..*byte_pos, text);
            }
            PosOp::Delete { byte_pos, byte_len } => {
                assert!(
                    doc.is_char_boundary(*byte_pos),
                    "delete start {byte_pos} splits a code point; ops {ops:?}"
                );
                assert!(
                    doc.is_char_boundary(byte_pos + byte_len),
                    "delete end {} splits a code point; ops {ops:?}",
                    byte_pos + byte_len
                );
                doc.replace_range(*byte_pos..byte_pos + byte_len, "");
            }
        }
    }
    doc
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn diff_round_trips(a in text_strategy(), b in text_strategy()) {
        let ops = diff(&a, &b);
        let got = apply(a.as_bytes(), &ops).expect("ops emitted by diff must replay");
        prop_assert_eq!(got, b.as_bytes());
    }

    #[test]
    fn diff_ops_are_on_char_boundaries(a in text_strategy(), b in text_strategy()) {
        let ops = diff(&a, &b);
        let got = replay_checked(&a, &ops);
        prop_assert_eq!(got.as_bytes(), b.as_bytes());
    }

    #[test]
    fn equal_inputs_diff_to_nothing(a in text_strategy()) {
        prop_assert!(diff(&a, &a).is_empty());
    }

    #[test]
    fn single_line_change_is_local(
        lines in prop::collection::vec(line_strategy(), 1..10),
        replacement in line_strategy(),
        index in 0usize..10,
        trailing_newline in prop::bool::ANY,
    ) {
        let idx = index % lines.len();
        // Prefixing by the line index makes every line unique, so the line
        // diff has exactly one possible changed line.
        let old_lines: Vec<String> = lines
            .iter()
            .enumerate()
            .map(|(i, line)| format!("{i}:{line}"))
            .collect();
        let mut new_lines = old_lines.clone();
        let mut new_line = format!("{idx}:{replacement}");
        if new_line == new_lines[idx] {
            new_line.push('!');
        }
        new_lines[idx] = new_line;

        let join = |parts: &[String]| {
            let mut s = parts.join("\n");
            if trailing_newline {
                s.push('\n');
            }
            s
        };
        let old = join(&old_lines);
        let new = join(&new_lines);

        let line_start: usize = old_lines[..idx]
            .iter()
            .map(|line| line.len() + 1)
            .sum();
        // Span of the changed line in the document as ops are replayed. Ops are
        // sequentially normalized, so insertions inside the line shift later
        // positions within it.
        let mut line_end = line_start
            + old_lines[idx].len()
            + usize::from(trailing_newline || idx + 1 < old_lines.len());

        let ops = diff(&old, &new);
        prop_assert!(!ops.is_empty());
        for op in &ops {
            match op {
                PosOp::Insert { byte_pos, bytes } => {
                    prop_assert!(
                        *byte_pos >= line_start && *byte_pos <= line_end,
                        "insert at {} escapes line {}..{}; ops {:?}",
                        byte_pos, line_start, line_end, ops
                    );
                    line_end += bytes.len();
                }
                PosOp::Delete { byte_pos, byte_len } => {
                    prop_assert!(
                        *byte_pos >= line_start
                            && byte_pos + byte_len <= line_end,
                        "delete {}..{} escapes line {}..{}; ops {:?}",
                        byte_pos, byte_pos + byte_len, line_start, line_end, ops
                    );
                    line_end -= byte_len;
                }
            }
        }
        // And the edit still round-trips.
        let got = apply(old.as_bytes(), &ops).unwrap();
        prop_assert_eq!(got, new.as_bytes());
    }
}

#[test]
fn empty_inputs_are_handled() {
    assert_eq!(apply(b"", &diff("", "")).unwrap(), b"");
    assert_eq!(apply(b"", &diff("", "x")).unwrap(), b"x");
    assert_eq!(apply(b"x", &diff("x", "")).unwrap(), b"");
    assert_eq!(apply(b"", &diff("", "\r\n")).unwrap(), b"\r\n");
}

#[test]
fn crlf_and_missing_trailing_newline_round_trip() {
    let cases = [
        ("a\r\nb\r\nc\r\n", "a\r\nB\r\nc\r\n"),
        ("a\nb\nc", "a\nb\nc\n"),
        ("a\nb\nc\n", "a\nb\nc"),
        ("one\r\ntwo\r\n", "one\r\nthree\r\n"),
        ("a\r\nb", "a\nb"),
        ("\r\n", "\n"),
        ("é漢😀\r\n", "é漢😀\r\nx"),
    ];
    for (old, new) in cases {
        let ops = diff(old, new);
        assert_eq!(
            apply(old.as_bytes(), &ops).unwrap(),
            new.as_bytes(),
            "case {old:?} -> {new:?}, ops {ops:?}"
        );
        replay_checked(old, &ops);
    }
}

#[test]
fn single_line_change_ops_are_confined() {
    let old = "first line\nsecond line\nthird line\n";
    let new = "first line\nsecond é漢😀 line\nthird line\n";
    let ops = diff(old, new);
    assert!(!ops.is_empty());
    let start = "first line\n".len();
    let end = start + "second line\n".len();
    for op in &ops {
        match op {
            PosOp::Insert { byte_pos, .. } => {
                assert!(*byte_pos >= start && *byte_pos <= end, "{ops:?}");
            }
            PosOp::Delete { byte_pos, byte_len } => {
                assert!(*byte_pos >= start && byte_pos + byte_len <= end, "{ops:?}");
            }
        }
    }
    assert_eq!(apply(old.as_bytes(), &ops).unwrap(), new.as_bytes());
}

#[test]
fn multibyte_insertion_at_eof_is_one_op() {
    let old = "a\nb\n";
    let new = "a\nb\n😀漢é\n";
    let ops = diff(old, new);
    assert_eq!(ops.len(), 1, "{ops:?}");
    let PosOp::Insert {
        byte_pos,
        ref bytes,
    } = ops[0]
    else {
        panic!("expected insert, got {ops:?}");
    };
    assert_eq!(byte_pos, 4);
    assert_eq!(bytes, "😀漢é\n".as_bytes());
}

#[test]
fn multibyte_deletion_is_one_op() {
    let old = "a\né漢😀\n";
    let new = "a\n";
    let ops = diff(old, new);
    assert_eq!(
        ops,
        vec![PosOp::Delete {
            byte_pos: 2,
            byte_len: "é漢😀\n".len()
        }]
    );
}
