//! Hand-worked examples for §3.6/§3.6.1 text hazard detection.
//!
//! Every assertion here is the byte-level definition: the hazard keys, kinds,
//! and unioned line spans of the design text, not an implementation artifact.

use sheaf_core::blob::MemBlobs;
use sheaf_core::dag::FileDag;
use sheaf_core::detect::{DetectError, detect_text};
use sheaf_core::hazard::{Hazard, HazardOptions, LineRange, OrphanKind};
use sheaf_core::ids::{ActorId, FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::tree::FugueTree;

const FILE: FileId = 1;

struct Fixture {
    dag: FileDag,
    blobs: MemBlobs,
    next: SheetId,
}

impl Fixture {
    fn new() -> Self {
        Fixture {
            dag: FileDag::new(FILE),
            blobs: MemBlobs::default(),
            next: 1,
        }
    }

    fn sheet(&mut self, parents: &[SheetId], payload: SheetPayload) -> SheetId {
        let id = self.next;
        self.next += 1;
        self.dag
            .insert(Sheet {
                id,
                file_id: FILE,
                parents: parents.iter().copied().collect(),
                actor: 1 as ActorId,
                op_group: None,
                flags: SheetFlags::NONE,
                stale_base: None,
                timestamp_ns: 0,
                payload,
            })
            .expect("fixture histories are valid");
        id
    }

    fn ops(&mut self, parents: &[SheetId], ops: Vec<PosOp>) -> SheetId {
        self.sheet(parents, SheetPayload::TextOps(ops))
    }

    fn whole(&mut self, parents: &[SheetId], content: &[u8], kind: ContentKind) -> SheetId {
        let blob = self.blobs.put(content);
        self.sheet(
            parents,
            SheetPayload::Whole {
                blob,
                size: content.len() as u64,
                kind,
            },
        )
    }

    fn text(&mut self, parents: &[SheetId], content: &[u8]) -> SheetId {
        self.whole(parents, content, ContentKind::Text)
    }

    fn meta(&mut self, parents: &[SheetId], mode: u32) -> SheetId {
        self.sheet(parents, SheetPayload::Meta { mode })
    }

    fn all(&self) -> Mask {
        self.dag.ids().collect()
    }

    /// A hot tree replaying the whole DAG; extra Sheets outside a mask are
    /// allowed and must not change the result (§3.4 restriction consistency).
    fn tree(&self) -> FugueTree {
        FugueTree::build(&self.dag, &self.all(), &self.blobs).expect("whole DAG is causally closed")
    }

    fn detect(&self, old: &Mask, new: &Mask, opts: HazardOptions) -> Vec<Hazard> {
        let tree = self.tree();
        detect_text(&self.dag, &tree, old, new, opts).expect("tree covers every mask")
    }
}

fn mask(ids: &[SheetId]) -> Mask {
    ids.iter().copied().collect()
}

fn opts() -> HazardOptions {
    HazardOptions::default()
}

fn insert(pos: usize, bytes: &[u8]) -> PosOp {
    PosOp::Insert {
        byte_pos: pos,
        bytes: bytes.to_vec(),
    }
}

fn delete(pos: usize, len: usize) -> PosOp {
    PosOp::Delete {
        byte_pos: pos,
        byte_len: len,
    }
}

fn orphan(sheet: SheetId, undone: SheetId, kind: OrphanKind, start: u32, end: u32) -> Hazard {
    Hazard::OrphanedEdit {
        file: FILE,
        sheet,
        undone,
        kind,
        lines: LineRange { start, end },
    }
}

fn resurrection(undone: SheetId, colliding: SheetId, start: u32, end: u32) -> Hazard {
    Hazard::ResurrectionCollision {
        file: FILE,
        undone,
        colliding,
        lines: LineRange { start, end },
    }
}

fn overlap(a: SheetId, b: SheetId, start: u32, end: u32) -> Hazard {
    Hazard::ConcurrentOverlap {
        file: FILE,
        a,
        b,
        lines: LineRange { start, end },
    }
}

/// §3.6.1 "Redo example": S2 changes `100` to `500`, S2 is undone, S4
/// changes `100` to `200`, then S2 is redone. S2 and S4 share a gap and
/// neither saw the other, so redoing S2 must not silently produce `500200`.
#[test]
fn redo_example_reports_concurrent_overlap() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"100");
    let s2 = fx.ops(&[s1], vec![delete(0, 3), insert(0, b"500")]);
    // Ids are the spec's S2/S4: S3 is an unrelated Meta capture.
    let _s3 = fx.meta(&[s2], 0o644);
    let s4 = fx.ops(&[s1], vec![delete(0, 3), insert(0, b"200")]);

    let old = mask(&[s1, s4]);
    let new = mask(&[s1, s2, s4]);
    assert_eq!(fx.detect(&old, &new, opts()), vec![overlap(s2, s4, 1, 1)]);

    let tree = fx.tree();
    assert_eq!(tree.project(&new), b"500200");
}

/// §3.6.1 "Merge example": `x = 1` becomes `x = 2` on one side and `x = 3`
/// on the other. Both replacements delete the original `1`, so the merged
/// projection is `x = 23`; the overlapping gap fires instead.
#[test]
fn merge_example_reports_concurrent_overlap() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"x = 1");
    let s2 = fx.ops(&[s1], vec![delete(4, 1), insert(4, b"2")]);
    let s3 = fx.ops(&[s1], vec![delete(4, 1), insert(4, b"3")]);

    let old = mask(&[s1, s2]);
    let new = mask(&[s1, s2, s3]);
    assert_eq!(fx.detect(&old, &new, opts()), vec![overlap(s2, s3, 1, 1)]);

    let tree = fx.tree();
    assert_eq!(tree.project(&new), b"x = 23");
}

/// §3.6.1 #1 Interior orphan: an edit inserted between two bytes of an
/// undone Sheet keeps both anchors in `Δ_off`. `fn add(x)` grew `, y`, then
/// `u64 ` was typed inside that insertion; undoing `, y` leaves `u64 `
/// without either anchor.
#[test]
fn orphaned_edit_interior_when_both_anchors_are_undone() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"fn add(x)\n");
    let s2 = fx.ops(&[s1], vec![insert(8, b", y")]);
    let s3 = fx.ops(&[s1, s2], vec![insert(9, b"u64 ")]);

    let old = mask(&[s1, s2, s3]);
    let new = mask(&[s1, s3]);
    assert_eq!(
        fx.detect(&old, &new, opts()),
        vec![orphan(s3, s2, OrphanKind::Interior, 1, 1)]
    );
}

/// §3.6.1 #1 SameLineEdge orphan: only the left anchor originates in the
/// undone Sheet, and it is not a newline.
#[test]
fn orphaned_edit_same_line_edge_when_left_anchor_is_undone() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"fn add(x)\n");
    let s2 = fx.ops(&[s1], vec![insert(8, b", y")]);
    let s3 = fx.ops(&[s1, s2], vec![insert(11, b"!")]);

    let old = mask(&[s1, s2, s3]);
    let new = mask(&[s1, s3]);
    assert_eq!(
        fx.detect(&old, &new, opts()),
        vec![orphan(s3, s2, OrphanKind::SameLineEdge, 1, 1)]
    );
}

/// §3.6.1 #1 SameLineEdge orphan from the right anchor: the surviving run
/// ends mid-line just before a byte of the undone Sheet.
#[test]
fn orphaned_edit_same_line_edge_when_right_anchor_is_undone() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"ab");
    let s2 = fx.ops(&[s1], vec![insert(1, b"Z")]);
    let s3 = fx.ops(&[s1, s2], vec![insert(1, b"Y")]);

    let old = mask(&[s1, s2, s3]);
    let new = mask(&[s1, s3]);
    assert_eq!(
        fx.detect(&old, &new, opts()),
        vec![orphan(s3, s2, OrphanKind::SameLineEdge, 1, 1)]
    );
}

/// A transition between disjoint masks has an empty stable core (`O ∩ N = ∅`);
/// no byte survives, is resurrected, or can pair into an overlap.
#[test]
fn disjoint_masks_have_an_empty_stable_core() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"a");
    let s2 = fx.ops(&[], vec![insert(0, b"b")]);

    assert_eq!(
        fx.detect(&mask(&[s1]), &mask(&[s2]), opts()),
        Vec::<Hazard>::new()
    );
}

/// §3.6.1 #2 ResurrectionCollision: `100` → `500` → `1000`; undoing the
/// `500` step resurrects `100` next to the later `1000` replacement.
#[test]
fn resurrection_collision_between_undone_delete_and_later_edit() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"100");
    let s2 = fx.ops(&[s1], vec![delete(0, 3), insert(0, b"500")]);
    let s3 = fx.ops(&[s1, s2], vec![delete(0, 3), insert(0, b"1000")]);

    let old = mask(&[s1, s2, s3]);
    let new = mask(&[s1, s3]);
    assert_eq!(
        fx.detect(&old, &new, opts()),
        vec![resurrection(s2, s3, 1, 1)]
    );
}

/// §3.6.1 #1: cross-line inserts are safe when the run ends with `\n` or the
/// undone anchor is itself a newline. Neither case may report `OrphanedEdit`.
#[test]
fn cross_line_inserts_do_not_fire() {
    // Left anchor is a newline from the undone import.
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"a\n");
    let s2 = fx.ops(&[s1], vec![insert(2, b"b\n")]);
    let old = mask(&[s1, s2]);
    let new = mask(&[s2]);
    assert_eq!(fx.detect(&old, &new, opts()), Vec::<Hazard>::new());

    // Right anchor is from the undone Sheet, but the surviving run ends with
    // a newline, so the edit already owns its whole line.
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"ab");
    let s2 = fx.ops(&[s1], vec![insert(1, b"Z")]);
    let s3 = fx.ops(&[s1, s2], vec![insert(1, b"X\n")]);
    let old = mask(&[s1, s2, s3]);
    let new = mask(&[s1, s3]);
    assert_eq!(fx.detect(&old, &new, opts()), Vec::<Hazard>::new());
}

/// `cross_line_boundary_safe` (§3.6.1 "Gaps"): a surviving newline ended by
/// one concurrent insert separates the two inserts into distinct gaps, so the
/// overlap is not reported; treating the whole line block as one gap changes
/// the outcome and unions lines 1..2.
#[test]
fn cross_line_boundary_safe_setting_changes_the_outcome() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"ab");
    let s2 = fx.ops(&[s1], vec![insert(1, b"P\n")]);
    let s3 = fx.ops(&[s1], vec![insert(1, b"R")]);

    let old = mask(&[s1, s2]);
    let new = mask(&[s1, s2, s3]);

    let safe = HazardOptions {
        cross_line_boundary_safe: true,
    };
    assert_eq!(fx.detect(&old, &new, safe), Vec::<Hazard>::new());

    let unsafe_boundary = HazardOptions {
        cross_line_boundary_safe: false,
    };
    assert_eq!(
        fx.detect(&old, &new, unsafe_boundary),
        vec![overlap(s2, s3, 1, 2)]
    );
}

/// §3.6.1 "Lines": a surviving multi-line orphan reports the union of its
/// line span, 1..2.
#[test]
fn multi_line_orphan_reports_union_span() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"a\nb\n");
    let s2 = fx.ops(&[s1], vec![insert(1, b"X\nY")]);

    let old = mask(&[s1, s2]);
    let new = mask(&[s2]);
    assert_eq!(
        fx.detect(&old, &new, opts()),
        vec![orphan(s2, s1, OrphanKind::Interior, 1, 2)]
    );
}

/// A sequential history and its undo/redo never fire a text hazard, and a
/// transition to the same mask is trivially hazard-free.
#[test]
fn hazard_free_transitions_report_nothing() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"abc");
    let s2 = fx.ops(&[s1], vec![insert(3, b"d")]);
    let s3 = fx.ops(&[s1, s2], vec![insert(4, b"e")]);

    assert_eq!(
        fx.detect(&mask(&[s1, s2, s3]), &mask(&[s1, s2]), opts()),
        Vec::<Hazard>::new()
    );
    assert_eq!(
        fx.detect(&mask(&[s1, s2]), &mask(&[s1]), opts()),
        Vec::<Hazard>::new()
    );
    assert_eq!(
        fx.detect(&mask(&[s1]), &mask(&[s1, s2]), opts()),
        Vec::<Hazard>::new()
    );
    let all = fx.all();
    assert_eq!(fx.detect(&all, &all, opts()), Vec::<Hazard>::new());
    assert_eq!(
        fx.detect(&Mask::new(), &Mask::new(), opts()),
        Vec::<Hazard>::new()
    );
}

/// The tree must cover `old ∪ new` (§3.6.1 detection precondition).
#[test]
fn tree_does_not_cover_masks() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"a");
    let s2 = fx.ops(&[s1], vec![insert(1, b"b")]);
    let tree = FugueTree::build(&fx.dag, &mask(&[s1]), &fx.blobs).expect("single Sheet is closed");

    let error = detect_text(&fx.dag, &tree, &mask(&[s1]), &mask(&[s2]), opts()).unwrap_err();
    assert_eq!(error, DetectError::TreeDoesNotCoverMasks);
}

/// A mask may not name a Sheet that is absent from the DAG.
#[test]
fn sheet_not_in_dag() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"a");
    let tree = fx.tree();

    let error = detect_text(&fx.dag, &tree, &mask(&[s1]), &mask(&[s1, 99]), opts()).unwrap_err();
    assert_eq!(error, DetectError::SheetNotInDag(99));
}
