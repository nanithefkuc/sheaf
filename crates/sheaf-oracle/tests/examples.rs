//! The design document's worked examples, run through the reference models.
//!
//! Each expectation is derived by hand from §3.4–§3.6.1, then compared against
//! the oracle so the oracle itself is pinned.

use std::collections::BTreeSet;

use sheaf_core::blob::{BlobError, MemBlobs};
use sheaf_core::hazard::{Hazard, HazardOptions, LineRange, OrphanKind};
use sheaf_core::ids::{ActorId, FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_oracle::OracleError;
use sheaf_oracle::fugue::ReferenceDoc;
use sheaf_oracle::hazards::reference_hazards;

const FILE: FileId = 1;
const ACTOR: ActorId = 1;

fn mask(ids: &[SheetId]) -> Mask {
    ids.iter().copied().collect()
}

fn sheet(id: SheetId, parents: &[SheetId], payload: SheetPayload) -> Sheet {
    Sheet {
        id,
        file_id: FILE,
        parents: mask(parents),
        actor: ACTOR,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: id,
        payload,
    }
}

fn whole_text(id: SheetId, parents: &[SheetId], text: &str, blobs: &mut MemBlobs) -> Sheet {
    let blob = blobs.put(text.as_bytes());
    sheet(
        id,
        parents,
        SheetPayload::Whole {
            blob,
            size: text.len() as u64,
            kind: ContentKind::Text,
        },
    )
}

fn insert(id: SheetId, parents: &[SheetId], byte_pos: usize, text: &str) -> Sheet {
    sheet(
        id,
        parents,
        SheetPayload::TextOps(vec![PosOp::Insert {
            byte_pos,
            bytes: text.as_bytes().to_vec(),
        }]),
    )
}

fn delete(id: SheetId, parents: &[SheetId], byte_pos: usize, byte_len: usize) -> Sheet {
    sheet(
        id,
        parents,
        SheetPayload::TextOps(vec![PosOp::Delete { byte_pos, byte_len }]),
    )
}

fn replace(
    id: SheetId,
    parents: &[SheetId],
    byte_pos: usize,
    byte_len: usize,
    text: &str,
) -> Sheet {
    sheet(
        id,
        parents,
        SheetPayload::TextOps(vec![
            PosOp::Delete { byte_pos, byte_len },
            PosOp::Insert {
                byte_pos,
                bytes: text.as_bytes().to_vec(),
            },
        ]),
    )
}

fn hazards(doc: &ReferenceDoc, sheets: &[Sheet], old: &Mask, new: &Mask) -> BTreeSet<Hazard> {
    reference_hazards(doc, sheets, old, new, HazardOptions::default())
}

// ---------------------------------------------------------------------------
// §3.4: two concurrent inserts between A and B.
// ---------------------------------------------------------------------------

#[test]
fn fugue_xy_example() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "AB", &mut blobs);
    let s1 = insert(2, &[1], 1, "X"); // parents = {S0}
    let s2 = insert(3, &[1], 1, "Y"); // parents = {S0}
    let doc = ReferenceDoc::replay(&[s0, s1, s2], &blobs).unwrap();

    assert_eq!(doc.project(&mask(&[1])), b"AB");
    assert_eq!(doc.project(&mask(&[1, 2])), b"AXB");
    assert_eq!(doc.project(&mask(&[1, 3])), b"AYB");
    // Same-side siblings are ordered by ascending NodeKey: S1 < S2, so X
    // before Y (the paper's lexicographic-ID order, not a reversed order).
    assert_eq!(doc.project(&mask(&[1, 2, 3])), b"AXYB");
    // Mask order never matters.
    assert_eq!(doc.project(&mask(&[3, 1, 2])), b"AXYB");
}

#[test]
fn items_are_document_order_and_carry_run_metadata() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "AB", &mut blobs);
    let s1 = insert(2, &[1], 1, "XY");
    let doc = ReferenceDoc::replay(&[s0, s1], &blobs).unwrap();
    let items: Vec<_> = doc.items().collect();
    let bytes: Vec<u8> = items.iter().map(|item| item.byte).collect();
    assert_eq!(bytes, b"AXYB");

    // Both bytes of S1's run share the run and its anchors.
    let x = items.iter().find(|item| item.byte == b'X').unwrap();
    let y = items.iter().find(|item| item.byte == b'Y').unwrap();
    assert_eq!(x.run, y.run);
    assert_eq!(x.run.sheet, 2);
    assert_eq!(x.left_anchor, Some((1, b'A')));
    assert_eq!(x.right_anchor, Some((1, b'B')));
    assert_eq!(y.left_anchor, x.left_anchor);
    assert_eq!(y.right_anchor, x.right_anchor);
    assert_eq!(x.run_last_byte, b'Y');
    assert_eq!(y.run_last_byte, b'Y');
    assert_eq!(x.key.byte_offset, 0);
    assert_eq!(y.key.byte_offset, 1);
}

#[test]
fn placement_prefers_known_hidden_nodes_over_visible_neighbours() {
    // S1 hides B; S2 inserts after A. Because B is *known* (even though
    // hidden), the insert must attach to B, not to the next visible node.
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "AB", &mut blobs);
    let s1 = delete(2, &[1], 1, 1);
    let s2 = insert(3, &[1, 2], 1, "X");
    // S3 inserts at the same place and becomes a later left sibling of B.
    let s3 = insert(4, &[1, 2, 3], 1, "Y");
    let doc = ReferenceDoc::replay(&[s0, s1, s2, s3], &blobs).unwrap();
    assert_eq!(doc.project(&mask(&[1, 2, 3])), b"AX");
    // Undoing S1 resurrects B. X was attached before the *hidden* B, not at
    // the end of the visible document, so it precedes the resurrected B.
    assert_eq!(doc.project(&mask(&[1, 3])), b"AXB");
    // S3 inserts after A: the next known node is X (a left child of B).
    assert_eq!(doc.project(&mask(&[1, 2, 3, 4])), b"AYX");
    assert_eq!(doc.project(&mask(&[1, 3, 4])), b"AYXB");
}

#[test]
fn placement_skips_unknown_nodes() {
    // S1 and S2 are concurrent. S1 appends X, S2 appends Y. S2 must treat
    // S1's X as absent, so Y becomes a later right child of the same node and
    // sorts after X.
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "AB", &mut blobs);
    let s1 = insert(2, &[1], 2, "X");
    let s2 = insert(3, &[1], 2, "Y");
    let doc = ReferenceDoc::replay(&[s0, s1, s2], &blobs).unwrap();
    assert_eq!(doc.project(&mask(&[1, 2])), b"ABX");
    assert_eq!(doc.project(&mask(&[1, 3])), b"ABY");
    assert_eq!(doc.project(&mask(&[1, 2, 3])), b"ABXY");
}

#[test]
fn incremental_apply_matches_batch_replay() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "ab", &mut blobs);
    let s1 = insert(2, &[1], 1, "1");
    let s2 = delete(3, &[1, 2], 0, 1);
    let s3 = whole_text(4, &[1, 2, 3], "s", &mut blobs);
    let batch =
        ReferenceDoc::replay(&[s0.clone(), s1.clone(), s2.clone(), s3.clone()], &blobs).unwrap();
    let mut incremental = ReferenceDoc::new(FILE);
    for sheet in [&s0, &s1, &s2, &s3] {
        incremental.apply_sheet(sheet, &blobs).unwrap();
    }
    for ids in [
        &[1u64][..],
        &[1, 2][..],
        &[1, 2, 3][..],
        &[1, 2, 3, 4][..],
        &[1, 3][..],
        &[4][..],
    ] {
        assert_eq!(batch.project(&mask(ids)), incremental.project(&mask(ids)));
    }
    assert_eq!(batch.item_count(), incremental.item_count());
    assert_eq!(batch.sheet_count(), 4);
}

#[test]
fn subgraph_replay_matches_full_replay() {
    // Restriction consistency / View independence (§3.4, §10.1 #8): replaying
    // a causally closed subgraph projects identically, and a concurrent Sheet
    // never changes the order of another View's projection.
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "base", &mut blobs);
    let s1 = insert(2, &[1], 4, "!");
    let s2 = insert(3, &[1], 0, ">");
    let full = ReferenceDoc::replay(&[s0.clone(), s1.clone(), s2.clone()], &blobs).unwrap();
    let sub = ReferenceDoc::replay(&[s0, s1], &blobs).unwrap();
    assert_eq!(full.project(&mask(&[1, 2])), sub.project(&mask(&[1, 2])));
    assert_eq!(full.project(&mask(&[1, 2])), b"base!");
    assert_eq!(full.project(&mask(&[1, 3])), b">base");
    assert_eq!(full.project(&mask(&[1, 2, 3])), b">base!");
}

// ---------------------------------------------------------------------------
// §3.6 redo example: 100 → 500, undo, 100 → 200, redo.
// ---------------------------------------------------------------------------

#[test]
fn redo_example_fires_concurrent_overlap() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "100", &mut blobs);
    let s2 = replace(2, &[1], 0, 3, "500");
    let s4 = replace(4, &[1], 0, 3, "200");
    let sheets = [s0, s2, s4];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();

    let old = mask(&[1, 4]);
    let new = mask(&[1, 2, 4]);
    assert_eq!(doc.project(&old), b"200");
    assert_eq!(doc.project(&new), b"500200");
    assert_eq!(
        hazards(&doc, &sheets, &old, &new),
        BTreeSet::from([Hazard::ConcurrentOverlap {
            file: FILE,
            a: 2,
            b: 4,
            lines: LineRange { start: 1, end: 1 },
        }])
    );
}

// ---------------------------------------------------------------------------
// §3.6 merge example: x = 1 becomes x = 2 and x = 3.
// ---------------------------------------------------------------------------

#[test]
fn merge_example_projects_x_equals_23_and_fires() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "x = 1", &mut blobs);
    let a = replace(2, &[1], 4, 1, "2");
    let b = replace(3, &[1], 4, 1, "3");
    let sheets = [s0, a, b];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();

    assert_eq!(doc.project(&mask(&[1, 2])), b"x = 2");
    assert_eq!(doc.project(&mask(&[1, 3])), b"x = 3");
    assert_eq!(doc.project(&mask(&[1, 2, 3])), b"x = 23");
    assert_eq!(
        hazards(&doc, &sheets, &mask(&[1, 2]), &mask(&[1, 2, 3])),
        BTreeSet::from([Hazard::ConcurrentOverlap {
            file: FILE,
            a: 2,
            b: 3,
            lines: LineRange { start: 1, end: 1 },
        }])
    );
}

// ---------------------------------------------------------------------------
// §3.6 draft-1 orphan example: undo the Sheet that inserted a function while a
// later Sheet's edit inside it survives.
// ---------------------------------------------------------------------------

const HEADER: &str = "// header\n";
const FUNCTION: &str = "fn add(x) {\n  x + 1\n}\n";

#[test]
fn orphaned_edit_inside_undone_function_is_interior() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], HEADER, &mut blobs);
    let s1 = insert(2, &[1], HEADER.len(), FUNCTION);
    // "x + 1" starts at HEADER + 12, so the '1' is at that offset + 6.
    let one = HEADER.len() + "fn add(x) {\n  x + ".len();
    assert_eq!(
        &(HEADER.to_owned() + FUNCTION).as_bytes()[one..one + 1],
        b"1"
    );
    let s2 = replace(3, &[1, 2], one, 1, "2");
    let sheets = [s0, s1, s2];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();

    assert_eq!(
        doc.project(&mask(&[1, 2, 3])),
        format!("{HEADER}{}", FUNCTION.replacen('1', "2", 1)).into_bytes()
    );
    // Undoing S1 hides the whole function, including its line breaks, so S2's
    // surviving "2" is on line 2 (the header's newline is visible in N).
    assert_eq!(doc.project(&mask(&[1, 3])), b"// header\n2");
    assert_eq!(
        hazards(&doc, &sheets, &mask(&[1, 2, 3]), &mask(&[1, 3])),
        BTreeSet::from([Hazard::OrphanedEdit {
            file: FILE,
            sheet: 3,
            undone: 2,
            kind: OrphanKind::Interior,
            lines: LineRange { start: 2, end: 2 },
        }])
    );
}

#[test]
fn orphaned_edit_on_one_line_is_same_line_edge() {
    // Left edge: insert X after the undone "a".
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "a", &mut blobs);
    let s1 = insert(2, &[1], 1, "X");
    let sheets = [s0, s1];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();
    assert_eq!(doc.project(&mask(&[2])), b"X");
    assert_eq!(
        hazards(&doc, &sheets, &mask(&[1, 2]), &mask(&[2])),
        BTreeSet::from([Hazard::OrphanedEdit {
            file: FILE,
            sheet: 2,
            undone: 1,
            kind: OrphanKind::SameLineEdge,
            lines: LineRange { start: 1, end: 1 },
        }])
    );

    // Right edge: insert X before the undone "b".
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "b", &mut blobs);
    let s1 = insert(2, &[1], 0, "X");
    let sheets = [s0, s1];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();
    assert_eq!(
        hazards(&doc, &sheets, &mask(&[1, 2]), &mask(&[2])),
        BTreeSet::from([Hazard::OrphanedEdit {
            file: FILE,
            sheet: 2,
            undone: 1,
            kind: OrphanKind::SameLineEdge,
            lines: LineRange { start: 1, end: 1 },
        }])
    );
}

// ---------------------------------------------------------------------------
// Cross-line inserts: a run that starts after a `\n` or ends with one does not
// share a line with the undone text, so no orphan fires.
// ---------------------------------------------------------------------------

#[test]
fn cross_line_inserts_are_not_orphaned() {
    // Insert a complete new line before text that is then undone.
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "b", &mut blobs);
    let s1 = insert(2, &[1], 0, "\n");
    let sheets = [s0, s1];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();
    assert_eq!(doc.project(&mask(&[2])), b"\n");
    assert!(hazards(&doc, &sheets, &mask(&[1, 2]), &mask(&[2])).is_empty());

    // Insert at the start of a line (L is `\n`) after text that is undone.
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "a\n", &mut blobs);
    let s1 = insert(2, &[1], 2, "X");
    let sheets = [s0, s1];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();
    assert_eq!(doc.project(&mask(&[2])), b"X");
    assert!(hazards(&doc, &sheets, &mask(&[1, 2]), &mask(&[2])).is_empty());
}

#[test]
fn concurrent_deletions_are_gap_contributors() {
    // S1 deletes "b" and S2 deletes "c", concurrently. Both deletions are
    // effective in N, so both Sheets contribute to the same gap.
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "abc", &mut blobs);
    let s1 = delete(2, &[1], 1, 1);
    let s2 = delete(3, &[1], 2, 1);
    let sheets = [s0, s1, s2];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();
    assert_eq!(doc.project(&mask(&[1, 2])), b"ac");
    assert_eq!(doc.project(&mask(&[1, 3])), b"ab");
    assert_eq!(doc.project(&mask(&[1, 2, 3])), b"a");
    assert_eq!(
        hazards(&doc, &sheets, &mask(&[1, 2]), &mask(&[1, 2, 3])),
        BTreeSet::from([Hazard::ConcurrentOverlap {
            file: FILE,
            a: 2,
            b: 3,
            lines: LineRange { start: 1, end: 1 },
        }])
    );
}

// ---------------------------------------------------------------------------
// Resurrection collision: 100 → 500 → 1000, then undo 100 → 500.
// ---------------------------------------------------------------------------

#[test]
fn resurrection_collision() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "100", &mut blobs);
    let s1 = replace(2, &[1], 0, 3, "500");
    let s2 = replace(3, &[1, 2], 0, 3, "1000");
    let sheets = [s0, s1, s2];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();

    let old = mask(&[1, 2, 3]);
    let new = mask(&[1, 3]);
    // S1 is hidden, S2's replacement survives, and S0's resurrected "100"
    // follows it in tree order.
    assert_eq!(doc.project(&old), b"1000");
    assert_eq!(doc.project(&new), b"1000100");
    assert_eq!(
        hazards(&doc, &sheets, &old, &new),
        BTreeSet::from([Hazard::ResurrectionCollision {
            file: FILE,
            undone: 2,
            colliding: 3,
            lines: LineRange { start: 1, end: 1 },
        }])
    );
}

// ---------------------------------------------------------------------------
// `cross_line_boundary_safe` splits gaps at surviving newlines.
// ---------------------------------------------------------------------------

#[test]
fn cross_line_boundary_safe_option_changes_gaps() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "a", &mut blobs);
    // S1 (id 2) inserts a newline and "b"; S2 (id 3) edits line 1; S3 (id 4)
    // edits line 2. Ids 3 and 4 are concurrent with each other.
    let s1 = insert(2, &[1], 1, "\nb");
    let s2 = replace(3, &[1], 0, 1, "A");
    let s3 = replace(4, &[1, 2], 2, 1, "B");
    let sheets = [s0, s1, s2, s3];
    let doc = ReferenceDoc::replay(&sheets, &blobs).unwrap();

    let old = mask(&[1, 2, 4]);
    let new = mask(&[1, 2, 3, 4]);
    assert_eq!(doc.project(&old), b"a\nB");
    assert_eq!(doc.project(&new), b"A\nB");

    let split = reference_hazards(
        &doc,
        &sheets,
        &old,
        &new,
        HazardOptions {
            cross_line_boundary_safe: true,
        },
    );
    let unsplit = reference_hazards(
        &doc,
        &sheets,
        &old,
        &new,
        HazardOptions {
            cross_line_boundary_safe: false,
        },
    );
    // A (S2) and the surviving newline's origin (S1) share the first gap in
    // both modes. Only the unsplit mode also puts B (S3) in that gap.
    assert_eq!(
        split,
        BTreeSet::from([Hazard::ConcurrentOverlap {
            file: FILE,
            a: 2,
            b: 3,
            lines: LineRange { start: 1, end: 1 },
        }])
    );
    assert_eq!(
        unsplit,
        BTreeSet::from([
            Hazard::ConcurrentOverlap {
                file: FILE,
                a: 2,
                b: 3,
                lines: LineRange { start: 1, end: 1 },
            },
            Hazard::ConcurrentOverlap {
                file: FILE,
                a: 3,
                b: 4,
                lines: LineRange { start: 1, end: 2 },
            },
        ])
    );
}

// ---------------------------------------------------------------------------
// Non-text payloads.
// ---------------------------------------------------------------------------

#[test]
fn non_text_whole_and_meta_do_not_enter_the_tree() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "abc", &mut blobs);
    let binary_blob = blobs.put(&[0xff, 0x00, 0x80]);
    let binary = sheet(
        2,
        &[1],
        SheetPayload::Whole {
            blob: binary_blob,
            size: 3,
            kind: ContentKind::Binary,
        },
    );
    let meta = sheet(3, &[1, 2], SheetPayload::Meta { mode: 0o755 });
    let doc = ReferenceDoc::replay(&[s0, binary, meta], &blobs).unwrap();

    assert_eq!(doc.item_count(), 3);
    assert_eq!(doc.project(&mask(&[1, 2, 3])), b"abc");
    assert_eq!(doc.sheet_count(), 3);
}

#[test]
fn deletes_hide_and_undo_resurrects() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "abc", &mut blobs);
    let s1 = delete(2, &[1], 1, 1);
    let s2 = insert(3, &[1, 2], 1, "X");
    let doc = ReferenceDoc::replay(&[s0, s1, s2], &blobs).unwrap();

    assert_eq!(doc.project(&mask(&[1])), b"abc");
    assert_eq!(doc.project(&mask(&[1, 2])), b"ac");
    assert_eq!(doc.project(&mask(&[1, 2, 3])), b"aXc");
}

#[test]
fn whole_text_replays_as_delete_all_then_insert() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "abc", &mut blobs);
    let s1 = whole_text(2, &[1], "xyz", &mut blobs);
    let doc = ReferenceDoc::replay(&[s0, s1], &blobs).unwrap();
    assert_eq!(doc.project(&mask(&[1, 2])), b"xyz");
    // Undoing the reset resurrects the old content at its original place.
    assert_eq!(doc.project(&mask(&[1])), b"abc");
    assert_eq!(doc.item_count(), 6);
}

// ---------------------------------------------------------------------------
// Error paths.
// ---------------------------------------------------------------------------

#[test]
fn replay_and_apply_report_bad_input() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "a", &mut blobs);
    let s1 = insert(2, &[1], 1, "b");

    // `replay` sorts by id, so an unsorted slice is fine.
    assert_eq!(
        ReferenceDoc::replay(&[s1.clone(), s0.clone()], &blobs)
            .unwrap()
            .project(&mask(&[1, 2])),
        b"ab"
    );

    let mut doc = ReferenceDoc::new(FILE);
    assert!(matches!(
        doc.apply_sheet(&s1, &blobs),
        Err(OracleError::UnknownParent {
            sheet: 2,
            parent: 1
        })
    ));
    doc.apply_sheet(&s0, &blobs).unwrap();
    assert!(matches!(
        doc.apply_sheet(&s0, &blobs),
        Err(OracleError::SheetOrder {
            sheet: 1,
            previous: 1
        })
    ));

    let mut other_file = s1.clone();
    other_file.file_id = 2;
    assert!(matches!(
        doc.apply_sheet(&other_file, &blobs),
        Err(OracleError::MixedFiles {
            expected: 1,
            sheet: 2,
            file: 2
        })
    ));

    // Replaying a slice with mixed files fails too.
    assert!(matches!(
        ReferenceDoc::replay(&[s0.clone(), other_file], &blobs),
        Err(OracleError::MixedFiles { .. })
    ));

    // Missing blob.
    let missing = sheet(
        3,
        &[1, 2],
        SheetPayload::Whole {
            blob: [7u8; 32],
            size: 1,
            kind: ContentKind::Text,
        },
    );
    assert!(matches!(
        ReferenceDoc::replay(&[s0.clone(), s1.clone(), missing], &blobs),
        Err(OracleError::Blob(BlobError::Missing(_)))
    ));
}

#[test]
fn invalid_positions_are_errors() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "ab", &mut blobs);
    let mut doc = ReferenceDoc::new(FILE);
    doc.apply_sheet(&s0, &blobs).unwrap();

    let past_end = insert(2, &[1], 3, "X");
    assert!(matches!(
        doc.apply_sheet(&past_end, &blobs),
        Err(OracleError::InvalidOp { sheet: 2, .. })
    ));

    let past_end_delete = delete(2, &[1], 1, 2);
    assert!(matches!(
        doc.apply_sheet(&past_end_delete, &blobs),
        Err(OracleError::InvalidOp { sheet: 2, .. })
    ));

    let overflow = sheet(
        2,
        &[1],
        SheetPayload::TextOps(vec![PosOp::Delete {
            byte_pos: usize::MAX,
            byte_len: 1,
        }]),
    );
    assert!(matches!(
        doc.apply_sheet(&overflow, &blobs),
        Err(OracleError::InvalidOp { sheet: 2, .. })
    ));
}

#[test]
fn unknown_parent_is_rejected_even_with_a_valid_order() {
    let mut blobs = MemBlobs::default();
    let s0 = whole_text(1, &[], "a", &mut blobs);
    let orphan = insert(2, &[1], 0, "X");
    let mut doc = ReferenceDoc::new(FILE);
    doc.apply_sheet(&s0, &blobs).unwrap();
    // Parent 2 does not exist yet for a Sheet 3.
    let s2 = sheet(3, &[2], SheetPayload::TextOps(vec![]));
    assert!(matches!(
        doc.apply_sheet(&s2, &blobs),
        Err(OracleError::UnknownParent {
            sheet: 3,
            parent: 2
        })
    ));
    // Sanity: the orphan Sheet itself is fine once its parent exists.
    doc.apply_sheet(&orphan, &blobs).unwrap();
}
