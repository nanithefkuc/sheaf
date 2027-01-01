//! Hand-worked examples from the design document (§3.4, §3.5, §3.1, §12 Q1).

use sheaf_core::blob::{BlobSource, MemBlobs};
use sheaf_core::content::{Resolved, resolve};
use sheaf_core::dag::FileDag;
use sheaf_core::ids::{ActorId, FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::tree::{FugueTree, RunId};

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
            .unwrap();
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

    fn build(&self, mask: &Mask) -> FugueTree {
        FugueTree::build(&self.dag, mask, &self.blobs).unwrap()
    }

    fn resolve(&self, tree: &FugueTree, mask: &Mask) -> Resolved {
        resolve(&self.dag, tree, mask, &self.blobs).unwrap()
    }
}

fn mask(ids: &[SheetId]) -> Mask {
    ids.iter().copied().collect()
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

/// §3.4's worked example: S1 writes X and S2 writes Y, both with parents
/// {S0}, both between A and B. Each sees only A and B, so both become left
/// children of B, ordered by NodeKey.
#[test]
fn reviewer_case_concurrent_inserts_between_a_and_b() {
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"AB");
    let s1 = fx.ops(&[s0], vec![insert(1, b"X")]);
    let s2 = fx.ops(&[s0], vec![insert(1, b"Y")]);
    let tree = fx.build(&fx.all());

    assert_eq!(tree.project(&mask(&[s0])), b"AB");
    assert_eq!(tree.project(&mask(&[s0, s1])), b"AXB");
    assert_eq!(tree.project(&mask(&[s0, s2])), b"AYB");
    assert_eq!(tree.project(&mask(&[s0, s1, s2])), b"AXYB");

    // Both runs are the same-node split's left children: X before Y, and
    // both anchor on the visible A and B they saw at write time.
    let spans: Vec<_> = tree.spans().collect();
    assert_eq!(
        spans.iter().map(|span| span.bytes).collect::<Vec<_>>(),
        vec![b"A".as_slice(), b"X", b"Y", b"B"]
    );
    let run_x = tree.run(spans[1].run).unwrap();
    let run_y = tree.run(spans[2].run).unwrap();
    assert_eq!(run_x.sheet, s1);
    assert_eq!(run_y.sheet, s2);
    for (run, expected) in [(run_x, b"X"), (run_y, b"Y")] {
        assert_eq!(run.left, Some((s0, b'A')));
        assert_eq!(run.right, Some((s0, b'B')));
        assert_eq!(run.last_byte, Some(expected[0]));
    }
    // A and B are two splits of the one S0 run.
    assert_eq!(spans[0].run, spans[3].run);
}

/// §12 open question 1: plain Fugue (Weidner & Kleppmann, Algorithm 1 line
/// 33) inserts a delivered right child at the first index whose id is
/// greater, i.e. right children sort *ascending* by id, exactly like left
/// children. FugueMax is the variant that reverses right siblings by right
/// origin. This pins the ascending choice: X (S1) precedes Y (S2).
#[test]
fn right_children_sort_ascending_fugue_order() {
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"A");
    let s1 = fx.ops(&[s0], vec![insert(1, b"X")]);
    let s2 = fx.ops(&[s0], vec![insert(1, b"Y")]);
    let tree = fx.build(&fx.all());

    // Both X and Y are right children of the single A node; ascending
    // NodeKey gives S1 before S2.
    assert_eq!(tree.project(&mask(&[s0, s1, s2])), b"AXY");
    let spans: Vec<_> = tree.spans().collect();
    assert_eq!(
        spans.iter().map(|span| span.bytes).collect::<Vec<_>>(),
        vec![b"A".as_slice(), b"X", b"Y"]
    );
}

/// §3.5 "Undo of insert": removing S from the mask hides its spans.
#[test]
fn undo_of_insert_and_redo() {
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"AB");
    let s1 = fx.ops(&[s0], vec![insert(1, b"XYZ")]);
    let tree = fx.build(&fx.all());

    let with = mask(&[s0, s1]);
    let without = mask(&[s0]);
    assert_eq!(tree.project(&with), b"AXYZB");
    assert_eq!(tree.project(&without), b"AB");
    // Redo (re-adding S1) is bit-identical.
    assert_eq!(tree.project(&with), b"AXYZB");
}

/// §3.5 "Undo of delete (resurrection)": removing the deleting Sheet
/// resurrects spans at their original coordinates with their identities.
#[test]
fn undo_of_delete_resurrects_bytes() {
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"ABCD");
    let s1 = fx.ops(&[s0], vec![delete(1, 2)]); // remove "BC"
    let tree = fx.build(&fx.all());

    assert_eq!(tree.project(&mask(&[s0])), b"ABCD");
    assert_eq!(tree.project(&mask(&[s0, s1])), b"AD");
    // The resurrected spans are the original run, not new inserts.
    let buried: Vec<_> = tree.spans().filter(|span| span.bytes == b"BC").collect();
    assert_eq!(buried.len(), 1);
    assert_eq!(buried[0].run, RunId(0));
    assert_eq!(buried[0].deleters, &[s1]);
    assert_eq!(tree.project(&mask(&[s0])), b"ABCD");
}

/// §3.5 "Post-undo edit + redo": S2 was written with `parents = M \ {S1}`,
/// so redoing S1 projects a deterministic (if not intent-preserving) order.
#[test]
fn post_undo_edit_then_redo_is_deterministic() {
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"AB");
    let s1 = fx.ops(&[s0], vec![insert(1, b"X")]);
    let s2 = fx.ops(&[s0], vec![insert(1, b"Y")]); // written after S1 was undone
    let tree = fx.build(&fx.all());

    assert_eq!(tree.project(&mask(&[s0, s1])), b"AXB");
    assert_eq!(tree.project(&mask(&[s0, s2])), b"AYB");
    assert_eq!(tree.project(&mask(&[s0, s1, s2])), b"AXYB");

    // A second, independent replay lands on the same bytes.
    let again = fx.build(&fx.all());
    assert_eq!(
        again.project(&mask(&[s0, s1, s2])),
        tree.project(&mask(&[s0, s1, s2]))
    );
    // Undoing both concurrent inserts in either order is commutative.
    assert_eq!(tree.project(&mask(&[s0, s1])), b"AXB");
    assert_eq!(tree.project(&mask(&[s0, s2])), b"AYB");
    assert_eq!(tree.project(&mask(&[s0])), b"AB");
}

/// §3.4 placement fixes: the right origin is the next *known* node, not the
/// next visible one, and not the next node of the full tree. Inserting next
/// to a hidden known span must land between its visible neighbours, so that
/// resurrecting the hidden span keeps the insert in place.
#[test]
fn insert_adjacent_to_hidden_known_span() {
    // Delete in the middle: A [B hidden] C, insert X between A and C.
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"ABC");
    let s1 = fx.ops(&[s0], vec![delete(1, 1)]); // B hidden
    let s2 = fx.ops(&[s0, s1], vec![insert(1, b"X")]);
    let tree = fx.build(&fx.all());

    assert_eq!(tree.project(&mask(&[s0, s1, s2])), b"AXC");
    // Undo the delete: X stays between A and B, not after C.
    assert_eq!(tree.project(&mask(&[s0, s1])), b"AC");
    assert_eq!(tree.project(&mask(&[s0, s2])), b"AXBC");
    assert_eq!(tree.project(&mask(&[s0])), b"ABC");

    // Delete the tail: A [B hidden], insert X after A (end of the document).
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"AB");
    let s1 = fx.ops(&[s0], vec![delete(1, 1)]); // B hidden
    let s2 = fx.ops(&[s0, s1], vec![insert(1, b"X")]);
    let tree = fx.build(&fx.all());

    // Visible placement alone would make X a right child of A, projecting
    // "ABX" once B resurrects; known placement puts it before B.
    assert_eq!(tree.project(&mask(&[s0, s1, s2])), b"AX");
    assert_eq!(tree.project(&mask(&[s0, s2])), b"AXB");
}

/// Whole{Text} replays as delete-all-visible + insert; undoing it
/// resurrects the previous document.
#[test]
fn whole_text_reset_and_undo() {
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"AB");
    let s1 = fx.text(&[s0], b"CD");
    let s2 = fx.ops(&[s0, s1], vec![insert(2, b"Z")]);
    let tree = fx.build(&fx.all());

    assert_eq!(tree.project(&mask(&[s0, s1])), b"CD");
    assert_eq!(tree.project(&mask(&[s0])), b"AB");
    assert_eq!(tree.project(&mask(&[s0, s1, s2])), b"CDZ");
    // Undo the reset while keeping the post-reset edit: the reset's bytes
    // vanish, Z stays where the writer put it (after CD), and AB resurrects.
    assert_eq!(tree.project(&mask(&[s0, s2])), b"ZAB");
    // Redo is deterministic.
    assert_eq!(tree.project(&mask(&[s0, s1, s2])), b"CDZ");
}

/// Mixed-kind LWW resolution (§3.1 "Effective content"): the highest
/// kind-defining Sheet wins; Text resolves through the tree, LWW kinds
/// through their blob, and Mode through the highest Meta.
#[test]
fn mixed_kind_lww_resolution() {
    let mut fx = Fixture::new();
    let s1 = fx.text(&[], b"hello");
    let s2 = fx.whole(&[s1], b"lock-1", ContentKind::TextLww);
    let s3 = fx.meta(&[s1, s2], 0o755);
    let s4 = fx.whole(&[s1, s2, s3], &[0, 0xff], ContentKind::Binary);
    let s5 = fx.text(&[s1, s2, s3, s4], b"new");
    let s6 = fx.ops(&[s1, s2, s3, s4, s5], vec![insert(3, b"!")]);
    let tree = fx.build(&fx.all());

    let lww = fx.resolve(&tree, &mask(&[s1, s2]));
    assert_eq!(lww.kind, ContentKind::TextLww);
    assert_eq!(lww.bytes, b"lock-1");
    assert_eq!(lww.mode, None);

    let with_mode = fx.resolve(&tree, &mask(&[s1, s2, s3]));
    assert_eq!(with_mode.kind, ContentKind::TextLww);
    assert_eq!(with_mode.bytes, b"lock-1");
    assert_eq!(with_mode.mode, Some(0o755));

    let binary = fx.resolve(&tree, &mask(&[s1, s2, s3, s4]));
    assert_eq!(binary.kind, ContentKind::Binary);
    assert_eq!(binary.bytes, vec![0, 0xff]);

    let text = fx.resolve(&tree, &mask(&[s1, s2, s3, s4, s5, s6]));
    assert_eq!(text.kind, ContentKind::Text);
    assert_eq!(text.bytes, b"new!");
    assert_eq!(text.mode, Some(0o755));

    // Undo the binary era and the reset: the original text resurrects.
    let original = fx.resolve(&tree, &mask(&[s1]));
    assert_eq!(original.kind, ContentKind::Text);
    assert_eq!(original.bytes, b"hello");

    // A mask that omits the Meta falls back to no explicit mode.
    assert_eq!(fx.resolve(&tree, &mask(&[s1, s5])).mode, None);
}

/// A tree built only over one View's closure ignores another View's Sheets
/// (§10.1 #8, restriction consistency).
#[test]
fn other_view_sheets_do_not_change_projection() {
    let mut fx = Fixture::new();
    let s0 = fx.text(&[], b"base");
    let a = fx.ops(&[s0], vec![insert(4, b"A")]);
    let b = fx.ops(&[s0], vec![insert(4, b"B")]);
    let view_a: Mask = [s0, a].into_iter().collect();
    let view_b: Mask = [s0, b].into_iter().collect();

    let only_a = fx.build(&view_a);
    let union = fx.build(&fx.dag.closure(&view_a.union(&view_b)));
    assert_eq!(only_a.project(&view_a), b"baseA");
    assert_eq!(union.project(&view_a), b"baseA");
    assert_eq!(union.project(&view_b), b"baseB");
    assert_eq!(union.project(&view_a.union(&view_b)), b"baseAB");

    // The blob source is still reachable after building from the union.
    let blob = fx
        .blobs
        .blob(&sheaf_core::blob::hash_bytes(b"base"))
        .unwrap();
    assert_eq!(blob.as_ref(), b"base");
}
