//! Two-pass diff bridge between byte buffers and PosOps (design §3.3).
//!
//! [`diff`] runs a Histogram line diff (§3.3 pass 1) and refines small,
//! highly-similar changed line blocks with a word-boundary token diff (pass 2),
//! so an edit stays localized to the lines it touches. [`apply`] replays the
//! resulting sequentially-normalized ops, and [`payload_for_capture`] is the
//! capture-side bridge that chooses between `TextOps` and `Whole`.

use imara_diff::{Algorithm, Diff, InternedInput, Interner, Token, TokenSource};

use crate::blob::MemBlobs;
use crate::sheet::{ContentKind, PosOp, SheetPayload};

/// Why a [`PosOp`] could not be replayed by [`apply`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ApplyError {
    #[error("op #{op}: insert at byte {pos} is beyond document length {len}")]
    InsertOutOfRange { op: usize, pos: usize, len: usize },
    #[error("op #{op}: delete of {len} bytes at byte {pos} exceeds document length {doc_len}")]
    DeleteOutOfRange {
        op: usize,
        pos: usize,
        len: usize,
        doc_len: usize,
    },
    #[error("op #{op}: byte offset {offset} is not on a UTF-8 char boundary")]
    NotOnCharBoundary { op: usize, offset: usize },
}

fn char_boundary(bytes: &[u8], index: usize) -> bool {
    match bytes.get(index) {
        Some(&byte) => byte & 0b1100_0000 != 0b1000_0000,
        None => index == bytes.len(),
    }
}

/// Replay `ops` on `base` (§3.3 step 5).
///
/// Each op's offsets are relative to the document after the previous op.
/// When `base` is valid UTF-8, every insert position and both endpoints of
/// every deleted range must lie on a UTF-8 char boundary.
pub fn apply(base: &[u8], ops: &[PosOp]) -> Result<Vec<u8>, ApplyError> {
    let utf8 = std::str::from_utf8(base).is_ok();
    let mut out = base.to_vec();
    for (op, action) in ops.iter().enumerate() {
        match *action {
            PosOp::Insert {
                byte_pos,
                ref bytes,
            } => {
                if byte_pos > out.len() {
                    return Err(ApplyError::InsertOutOfRange {
                        op,
                        pos: byte_pos,
                        len: out.len(),
                    });
                }
                if utf8 && !char_boundary(&out, byte_pos) {
                    return Err(ApplyError::NotOnCharBoundary {
                        op,
                        offset: byte_pos,
                    });
                }
                out.splice(byte_pos..byte_pos, bytes.iter().copied());
            }
            PosOp::Delete { byte_pos, byte_len } => {
                let Some(end) = byte_pos.checked_add(byte_len) else {
                    return Err(ApplyError::DeleteOutOfRange {
                        op,
                        pos: byte_pos,
                        len: byte_len,
                        doc_len: out.len(),
                    });
                };
                if end > out.len() {
                    return Err(ApplyError::DeleteOutOfRange {
                        op,
                        pos: byte_pos,
                        len: byte_len,
                        doc_len: out.len(),
                    });
                }
                if utf8 && !char_boundary(&out, byte_pos) {
                    return Err(ApplyError::NotOnCharBoundary {
                        op,
                        offset: byte_pos,
                    });
                }
                if utf8 && !char_boundary(&out, end) {
                    return Err(ApplyError::NotOnCharBoundary { op, offset: end });
                }
                out.drain(byte_pos..end);
            }
        }
    }
    Ok(out)
}

/// Byte offsets stored in a [`SheetPayload::TextOps`] entry, one per op,
/// normalized against the document after the prior ops of the same sheet.
///
/// Pure line insertions and deletions are emitted as a single op (§3.3 pass
/// 2). A changed line block that is small and highly similar is refined with a
/// word-boundary token diff; anything else becomes one delete and one insert.
/// No op ever splits a UTF-8 code point.
pub fn diff(old: &str, new: &str) -> Vec<PosOp> {
    if old == new {
        return Vec::new();
    }

    let input = InternedInput::new(old, new);
    // Line token boundaries are byte offsets; deriving them from the interned
    // tokens avoids a second full scan of both documents.
    let old_starts = token_offsets(&input.interner, &input.before);
    let new_starts = token_offsets(&input.interner, &input.after);
    let line_diff = Diff::compute(Algorithm::Histogram, &input);

    let mut ops = Vec::new();
    // Length of the document produced so far; also the position at which the
    // next changed block begins.
    let mut cursor = 0usize;
    // End of the previous hunk in old/new byte coordinates.
    let mut old_done = 0usize;
    let mut new_done = 0usize;

    for hunk in line_diff.hunks() {
        let before_start = old_starts[hunk.before.start as usize];
        let after_start = new_starts[hunk.after.start as usize];
        debug_assert_eq!(before_start - old_done, after_start - new_done);
        cursor += before_start - old_done;

        let before = before_start..old_starts[hunk.before.end as usize];
        let after = after_start..new_starts[hunk.after.end as usize];

        if before.is_empty() {
            // Pure line insertion: one op, whatever the number of lines.
            let bytes = new[after.clone()].as_bytes().to_vec();
            cursor += bytes.len();
            ops.push(PosOp::Insert {
                byte_pos: cursor - bytes.len(),
                bytes,
            });
        } else if after.is_empty() {
            // Pure line deletion: one op.
            ops.push(PosOp::Delete {
                byte_pos: cursor,
                byte_len: before.len(),
            });
        } else {
            emit_replacement(
                &old[before.clone()],
                &new[after.clone()],
                (hunk.before.end - hunk.before.start) as usize,
                (hunk.after.end - hunk.after.start) as usize,
                &mut cursor,
                &mut ops,
            );
        }

        old_done = before.end;
        new_done = after.end;
    }

    debug_assert_eq!(cursor + (old.len() - old_done), new.len());
    ops
}

/// Capture bridge (§3.3, §3.2): choose the payload that turns the previous
/// `(kind, bytes)` into `new`, or `None` when nothing changed.
///
/// * A kind switch always emits `Whole` of the new kind, even when the bytes
///   are identical: reclassifying a file seeds its new representation (§3.2).
/// * `Text` → `Text` emits positional [`SheetPayload::TextOps`].
/// * Every other change — and every first capture — emits
///   [`SheetPayload::Whole`] with the bytes inserted into `blobs`.
///
/// `ContentKind::Text` implies valid UTF-8 (§3.1, §3.2); callers that force it
/// for non-UTF-8 bytes violate that invariant.
pub fn payload_for_capture(
    prev: Option<(ContentKind, &[u8])>,
    kind: ContentKind,
    new: &[u8],
    blobs: &mut MemBlobs,
) -> Option<SheetPayload> {
    if let Some((prev_kind, prev_bytes)) = prev {
        if prev_kind == kind && prev_bytes == new {
            return None;
        }
        if prev_kind == ContentKind::Text && kind == ContentKind::Text {
            let old = std::str::from_utf8(prev_bytes)
                .expect("Text content is valid UTF-8 by the §3.2 classification rules");
            let new = std::str::from_utf8(new)
                .expect("Text content is valid UTF-8 by the §3.2 classification rules");
            return Some(SheetPayload::TextOps(diff(old, new)));
        }
    }

    let blob = blobs.put(new);
    Some(SheetPayload::Whole {
        blob,
        size: new.len() as u64,
        kind,
    })
}

/// Emit the ops for a changed block that has lines on both sides.
fn emit_replacement(
    old: &str,
    new: &str,
    before_lines: usize,
    after_lines: usize,
    cursor: &mut usize,
    ops: &mut Vec<PosOp>,
) {
    if should_refine(old, new, before_lines, after_lines) {
        refine_tokens(old, new, cursor, ops);
    } else {
        ops.push(PosOp::Delete {
            byte_pos: *cursor,
            byte_len: old.len(),
        });
        ops.push(PosOp::Insert {
            byte_pos: *cursor,
            bytes: new.as_bytes().to_vec(),
        });
        *cursor += new.len();
    }
}

/// §3.3 pass 2: refine a 1↔1 line hunk, or a small block whose two sides share
/// a substantial prefix or suffix. Large or dissimilar blocks are cheaper (and
/// no less correct) as one replacement.
fn should_refine(old: &str, new: &str, before_lines: usize, after_lines: usize) -> bool {
    if old.is_empty() || new.is_empty() {
        return false;
    }
    if before_lines == 1 && after_lines == 1 {
        return true;
    }
    if before_lines > 4 || after_lines > 4 {
        return false;
    }
    let max_len = old.len().max(new.len());
    let prefix = common_prefix_len(old.as_bytes(), new.as_bytes());
    let suffix = common_suffix_len(&old.as_bytes()[prefix..], &new.as_bytes()[prefix..]);
    // "Highly similar": at least a quarter of the larger side is a shared
    // prefix or suffix. Small blocks below the threshold fall back to one
    // delete + insert, which is no less correct.
    (prefix + suffix) * 4 >= max_len
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

fn common_suffix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter()
        .rev()
        .zip(b.iter().rev())
        .take_while(|(x, y)| x == y)
        .count()
}

/// Refine one changed line block with a word/boundary token diff. Emits ops
/// sequentially relative to `cursor`.
fn refine_tokens(old: &str, new: &str, cursor: &mut usize, ops: &mut Vec<PosOp>) {
    let input = InternedInput::new(WordTokensSource(old), WordTokensSource(new));
    let token_diff = Diff::compute(Algorithm::Histogram, &input);
    let old_offsets = token_offsets(&input.interner, &input.before);
    let new_offsets = token_offsets(&input.interner, &input.after);

    let mut old_done = 0usize;
    let mut new_done = 0usize;
    for hunk in token_diff.hunks() {
        let before_start = old_offsets[hunk.before.start as usize];
        let after_start = new_offsets[hunk.after.start as usize];
        debug_assert_eq!(before_start - old_done, after_start - new_done);
        *cursor += before_start - old_done;

        let before = before_start..old_offsets[hunk.before.end as usize];
        let after = after_start..new_offsets[hunk.after.end as usize];
        if !before.is_empty() {
            ops.push(PosOp::Delete {
                byte_pos: *cursor,
                byte_len: before.len(),
            });
        }
        if !after.is_empty() {
            let bytes = new[after.clone()].as_bytes().to_vec();
            ops.push(PosOp::Insert {
                byte_pos: *cursor,
                bytes,
            });
            *cursor += after.len();
        }

        old_done = before.end;
        new_done = after.end;
    }
    // The tokens after the last hunk are unchanged and equal on both sides.
    *cursor += old.len() - old_done;
    debug_assert_eq!(new.len() - new_done, old.len() - old_done);
}

fn token_offsets(interner: &Interner<&str>, tokens: &[Token]) -> Vec<usize> {
    let mut offsets = Vec::with_capacity(tokens.len() + 1);
    let mut at = 0usize;
    offsets.push(at);
    for &token in tokens {
        at += interner[token].len();
        offsets.push(at);
    }
    offsets
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TokenClass {
    Word,
    Space,
    Other,
}

fn token_class(c: char) -> TokenClass {
    if c == '_' || c.is_alphanumeric() {
        TokenClass::Word
    } else if c.is_whitespace() {
        TokenClass::Space
    } else {
        TokenClass::Other
    }
}

/// Yields word runs, whitespace runs, and single punctuation characters.
/// Tokens are always slices on UTF-8 char boundaries, so a token diff can
/// never split a code point.
struct WordTokens<'a> {
    rest: &'a str,
}

struct WordTokensSource<'a>(&'a str);

impl<'a> TokenSource for WordTokensSource<'a> {
    type Token = &'a str;
    type Tokenizer = WordTokens<'a>;

    fn tokenize(&self) -> WordTokens<'a> {
        WordTokens { rest: self.0 }
    }

    fn estimate_tokens(&self) -> u32 {
        (self.0.len() / 4 + 1).min(u32::MAX as usize) as u32
    }
}

impl<'a> Iterator for WordTokens<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        let rest = self.rest;
        let first = rest.chars().next()?;
        let class = token_class(first);
        let end = if class == TokenClass::Other {
            first.len_utf8()
        } else {
            let mut end = rest.len();
            for (i, c) in rest.char_indices().skip(1) {
                if token_class(c) != class {
                    end = i;
                    break;
                }
            }
            end
        };
        let (token, tail) = rest.split_at(end);
        self.rest = tail;
        Some(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::hash_bytes;

    fn p(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[test]
    fn apply_empty_ops_is_identity() {
        assert_eq!(apply(b"abc", &[]).unwrap(), b"abc");
        assert_eq!(apply(b"", &[]).unwrap(), b"");
    }

    #[test]
    fn apply_insert_and_delete() {
        let ops = vec![
            PosOp::Insert {
                byte_pos: 1,
                bytes: p("XY"),
            },
            PosOp::Delete {
                byte_pos: 3,
                byte_len: 2,
            },
        ];
        // "aXYbc" after insert; delete at 3..5 removes "bc".
        assert_eq!(apply(b"abc", &ops).unwrap(), b"aXY");
    }

    #[test]
    fn apply_insert_at_end() {
        let ops = vec![PosOp::Insert {
            byte_pos: 3,
            bytes: p("!"),
        }];
        assert_eq!(apply(b"abc", &ops).unwrap(), b"abc!");
    }

    #[test]
    fn apply_insert_out_of_range() {
        let ops = vec![PosOp::Insert {
            byte_pos: 4,
            bytes: p("x"),
        }];
        assert_eq!(
            apply(b"abc", &ops).unwrap_err(),
            ApplyError::InsertOutOfRange {
                op: 0,
                pos: 4,
                len: 3
            }
        );
    }

    #[test]
    fn apply_delete_out_of_range() {
        let ops = vec![PosOp::Delete {
            byte_pos: 2,
            byte_len: 5,
        }];
        assert_eq!(
            apply(b"abc", &ops).unwrap_err(),
            ApplyError::DeleteOutOfRange {
                op: 0,
                pos: 2,
                len: 5,
                doc_len: 3
            }
        );
    }

    #[test]
    fn apply_delete_overflow_is_out_of_range() {
        let ops = vec![PosOp::Delete {
            byte_pos: usize::MAX,
            byte_len: 1,
        }];
        assert!(matches!(
            apply(b"abc", &ops),
            Err(ApplyError::DeleteOutOfRange { .. })
        ));
    }

    #[test]
    fn apply_rejects_split_insert_position() {
        // "é" is two bytes; offset 1 is inside the code point.
        let ops = vec![PosOp::Insert {
            byte_pos: 1,
            bytes: p("x"),
        }];
        assert_eq!(
            apply("é".as_bytes(), &ops).unwrap_err(),
            ApplyError::NotOnCharBoundary { op: 0, offset: 1 }
        );
    }

    #[test]
    fn apply_rejects_split_delete_start() {
        let ops = vec![PosOp::Delete {
            byte_pos: 1,
            byte_len: 1,
        }];
        assert_eq!(
            apply("éa".as_bytes(), &ops).unwrap_err(),
            ApplyError::NotOnCharBoundary { op: 0, offset: 1 }
        );
    }

    #[test]
    fn apply_rejects_split_delete_end() {
        let ops = vec![PosOp::Delete {
            byte_pos: 0,
            byte_len: 1,
        }];
        assert_eq!(
            apply("é".as_bytes(), &ops).unwrap_err(),
            ApplyError::NotOnCharBoundary { op: 0, offset: 1 }
        );
    }

    #[test]
    fn apply_allows_arbitrary_offsets_on_non_utf8() {
        let base = [0xff, 0xfe, 0x00];
        let ops = vec![PosOp::Delete {
            byte_pos: 1,
            byte_len: 1,
        }];
        assert_eq!(apply(&base, &ops).unwrap(), vec![0xff, 0x00]);
    }

    #[test]
    fn diff_equal_is_empty() {
        assert!(diff("", "").is_empty());
        assert!(diff("hello", "hello").is_empty());
        assert!(diff("é漢😀\r\n", "é漢😀\r\n").is_empty());
    }

    #[test]
    fn diff_empty_sides() {
        assert_eq!(
            diff("", "abc"),
            vec![PosOp::Insert {
                byte_pos: 0,
                bytes: p("abc")
            }]
        );
        assert_eq!(
            diff("abc", ""),
            vec![PosOp::Delete {
                byte_pos: 0,
                byte_len: 3
            }]
        );
    }

    #[test]
    fn diff_pure_line_insert_is_one_op() {
        let ops = diff("a\nb\n", "a\nb\nc\nd\n");
        assert_eq!(ops.len(), 1, "{ops:?}");
        assert!(matches!(ops[0], PosOp::Insert { byte_pos: 4, .. }));
        let PosOp::Insert { ref bytes, .. } = ops[0] else {
            unreachable!()
        };
        assert_eq!(bytes, b"c\nd\n");
    }

    #[test]
    fn diff_pure_line_delete_is_one_op() {
        let ops = diff("a\nb\nc\n", "a\nc\n");
        assert_eq!(
            ops,
            vec![PosOp::Delete {
                byte_pos: 2,
                byte_len: 2
            }]
        );
    }

    #[test]
    fn diff_replacement_without_refinement_is_delete_then_insert() {
        // Two dissimilar lines each: no refinement (§3.3 pass 2).
        let old = "aaa\nbbb\n";
        let new = "cc\ndd\n";
        let ops = diff(old, new);
        assert_eq!(
            ops,
            vec![
                PosOp::Delete {
                    byte_pos: 0,
                    byte_len: 8
                },
                PosOp::Insert {
                    byte_pos: 0,
                    bytes: p("cc\ndd\n")
                }
            ]
        );
    }

    #[test]
    fn diff_small_similar_block_refines() {
        let old = "let alpha = 1;\nlet beta = 2;\n";
        let new = "let alpha = 3;\nlet beta = 4;\n";
        let ops = diff(old, new);
        assert!(!ops.is_empty());
        // Every op should touch only the digits.
        for op in &ops {
            match op {
                PosOp::Insert { byte_pos, bytes } => {
                    assert!(*byte_pos >= 12, "{ops:?}");
                    assert!(bytes.iter().all(|b| b.is_ascii_digit()), "{ops:?}");
                }
                PosOp::Delete { byte_pos, byte_len } => {
                    assert!(*byte_pos >= 12, "{ops:?}");
                    assert_eq!(*byte_len, 1, "{ops:?}");
                }
            }
        }
    }

    #[test]
    fn diff_one_line_insertion_refines_within_line() {
        let ops = diff("a b\n", "a x b\n");
        assert_eq!(
            ops,
            vec![PosOp::Insert {
                byte_pos: 2,
                bytes: b"x ".to_vec()
            }]
        );
    }

    #[test]
    fn tokenizer_never_splits_chars() {
        let s = "aé漢😀 _-()\r\n";
        let source = WordTokensSource(s);
        let mut rebuilt = String::new();
        let mut count = 0;
        for token in source.tokenize() {
            rebuilt.push_str(token);
            count += 1;
        }
        assert_eq!(rebuilt, s);
        assert!(count > 0);
    }

    #[test]
    fn payload_first_capture_is_whole() {
        let mut blobs = MemBlobs::default();
        let payload = payload_for_capture(None, ContentKind::Text, b"hi", &mut blobs);
        assert_eq!(
            payload,
            Some(SheetPayload::Whole {
                blob: hash_bytes(b"hi"),
                size: 2,
                kind: ContentKind::Text
            })
        );
        assert_eq!(blobs.0.get(&hash_bytes(b"hi")).unwrap(), b"hi");
    }

    #[test]
    fn payload_unchanged_is_none() {
        let mut blobs = MemBlobs::default();
        assert_eq!(
            payload_for_capture(
                Some((ContentKind::Text, b"same")),
                ContentKind::Text,
                b"same",
                &mut blobs
            ),
            None
        );
        assert_eq!(
            payload_for_capture(
                Some((ContentKind::Binary, b"same")),
                ContentKind::Binary,
                b"same",
                &mut blobs
            ),
            None
        );
        assert!(blobs.0.is_empty());
    }

    #[test]
    fn payload_text_to_text_uses_text_ops() {
        let mut blobs = MemBlobs::default();
        let payload = payload_for_capture(
            Some((ContentKind::Text, b"one\ntwo\n")),
            ContentKind::Text,
            b"one\nthree\n",
            &mut blobs,
        );
        let Some(SheetPayload::TextOps(ops)) = payload else {
            panic!("expected TextOps, got {payload:?}");
        };
        assert_eq!(apply(b"one\ntwo\n", &ops).unwrap(), b"one\nthree\n");
        assert!(blobs.0.is_empty());
    }

    #[test]
    fn payload_kind_switch_is_whole_even_for_equal_bytes() {
        let mut blobs = MemBlobs::default();
        let payload = payload_for_capture(
            Some((ContentKind::Text, b"same")),
            ContentKind::TextLww,
            b"same",
            &mut blobs,
        );
        assert_eq!(
            payload,
            Some(SheetPayload::Whole {
                blob: hash_bytes(b"same"),
                size: 4,
                kind: ContentKind::TextLww
            })
        );
    }

    #[test]
    fn payload_non_text_change_is_whole() {
        let mut blobs = MemBlobs::default();
        let payload = payload_for_capture(
            Some((ContentKind::Binary, b"a")),
            ContentKind::Binary,
            b"b",
            &mut blobs,
        );
        assert_eq!(
            payload,
            Some(SheetPayload::Whole {
                blob: hash_bytes(b"b"),
                size: 1,
                kind: ContentKind::Binary
            })
        );
        assert_eq!(blobs.0.get(&hash_bytes(b"b")).unwrap(), b"b");
    }

    #[test]
    fn payload_text_to_binary_kind_switch() {
        let mut blobs = MemBlobs::default();
        let payload = payload_for_capture(
            Some((ContentKind::Text, b"a")),
            ContentKind::Binary,
            b"a",
            &mut blobs,
        );
        assert!(matches!(
            payload,
            Some(SheetPayload::Whole {
                kind: ContentKind::Binary,
                ..
            })
        ));
    }
}
