//! §10.1 #8: replay determinism and restriction consistency, fuzzed with a
//! local history generator.
//!
//! The generator simulates two writer Views over one file. Each View has a
//! tree of snapshots `(mask, document)`; a new Sheet is diffed against a
//! snapshot's document with `parents` equal to that snapshot's mask (usually
//! the View's current state, sometimes a stale older state). Undo/redo/rewind
//! move the View's current pointer to another snapshot. Because a snapshot's
//! mask is exactly its parent's mask plus the one Sheet it added, the
//! tracked document is the spec's projection of that mask by construction, so
//! these tests do not depend on the implementation they check.
//!
//! Properties:
//! * every Text snapshot's tracked document equals the tree projection;
//! * a tree over `closure(M)` projects `M` exactly like the full tree;
//! * Sheets from the other View never change a View's projection;
//! * `checkpoint + tail == full replay` (spans, run metadata, bytes);
//! * incremental `extend` equals a fresh `build`.

use proptest::prelude::*;
use sheaf_core::blob::MemBlobs;
use sheaf_core::dag::FileDag;
use sheaf_core::ids::{ActorId, FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::tree::{FugueTree, RunId};

const FILE: FileId = 42;
const VIEWS: usize = 2;
const ALPHABET: &[&str] = &["a", "b", "c", "X", "Y", "Z", "\n", "é", "→", "0"];

#[derive(Clone)]
struct State {
    view: usize,
    parent: Option<usize>,
    children: Vec<usize>,
    mask: Mask,
    /// Exact projection of `mask` while `kind == Text` (the generator's own
    /// reference model).
    doc: Vec<u8>,
    kind: ContentKind,
    #[allow(dead_code)]
    sheet: Option<SheetId>,
}

struct World {
    states: Vec<State>,
    views: [usize; VIEWS],
    dag: FileDag,
    blobs: MemBlobs,
    next_id: SheetId,
}

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        assert!(bound > 0);
        (self.next() % bound as u64) as usize
    }

    fn chance(&mut self, numerator: usize, denominator: usize) -> bool {
        self.below(denominator) < numerator
    }
}

fn random_boundary(rng: &mut Rng, doc: &[u8]) -> usize {
    let text = std::str::from_utf8(doc).expect("the generator only produces UTF-8 text");
    let mut boundaries: Vec<usize> = text.char_indices().map(|(index, _)| index).collect();
    boundaries.push(text.len());
    boundaries[rng.below(boundaries.len())]
}

fn random_text(rng: &mut Rng, min_chars: usize, max_chars: usize) -> String {
    let count = min_chars + rng.below(max_chars - min_chars + 1);
    let mut out = String::new();
    for _ in 0..count {
        out.push_str(ALPHABET[rng.below(ALPHABET.len())]);
    }
    out
}

fn generate_ops(rng: &mut Rng, doc: &mut Vec<u8>) -> Vec<PosOp> {
    let count = 1 + rng.below(3);
    let mut ops = Vec::new();
    for _ in 0..count {
        if doc.is_empty() || rng.chance(1, 2) {
            let pos = random_boundary(rng, doc);
            let bytes = random_text(rng, 1, 4).into_bytes();
            doc.splice(pos..pos, bytes.iter().copied());
            ops.push(PosOp::Insert {
                byte_pos: pos,
                bytes,
            });
        } else {
            let first = random_boundary(rng, doc);
            let second = random_boundary(rng, doc);
            let (start, end) = if first < second {
                (first, second)
            } else {
                (second, first)
            };
            if start == end {
                continue;
            }
            doc.drain(start..end);
            ops.push(PosOp::Delete {
                byte_pos: start,
                byte_len: end - start,
            });
        }
    }
    if ops.is_empty() {
        // A Sheet always changes something in this generator.
        let pos = random_boundary(rng, doc);
        let bytes = random_text(rng, 1, 4).into_bytes();
        doc.splice(pos..pos, bytes.iter().copied());
        ops.push(PosOp::Insert {
            byte_pos: pos,
            bytes,
        });
    }
    ops
}

impl World {
    fn new() -> Self {
        let mut states = Vec::new();
        let mut views = [0; VIEWS];
        for (view, slot) in views.iter_mut().enumerate() {
            *slot = states.len();
            states.push(State {
                view,
                parent: None,
                children: Vec::new(),
                mask: Mask::new(),
                doc: Vec::new(),
                kind: ContentKind::Text,
                sheet: None,
            });
        }
        World {
            states,
            views,
            dag: FileDag::new(FILE),
            blobs: MemBlobs::default(),
            next_id: 1,
        }
    }

    fn same_view_states(&self, view: usize) -> Vec<usize> {
        (0..self.states.len())
            .filter(|&index| self.states[index].view == view)
            .collect()
    }

    fn whole_payload(&mut self, content: Vec<u8>, kind: ContentKind) -> (SheetPayload, Vec<u8>) {
        let blob = self.blobs.put(&content);
        (
            SheetPayload::Whole {
                blob,
                size: content.len() as u64,
                kind,
            },
            content,
        )
    }

    fn new_sheet(&mut self, view: usize, base: usize, rng: &mut Rng) {
        let mut doc = self.states[base].doc.clone();
        let base_kind = self.states[base].kind;
        let (payload, new_doc, new_kind) = match base_kind {
            ContentKind::Text => match rng.below(20) {
                0..=13 => {
                    let ops = generate_ops(rng, &mut doc);
                    (SheetPayload::TextOps(ops), doc, ContentKind::Text)
                }
                14..=15 => {
                    let content = random_text(rng, 0, 8).into_bytes();
                    let (payload, doc) = self.whole_payload(content, ContentKind::Text);
                    (payload, doc, ContentKind::Text)
                }
                16..=17 => {
                    let kind = match rng.below(3) {
                        0 => ContentKind::TextLww,
                        1 => ContentKind::Binary,
                        _ => ContentKind::Symlink,
                    };
                    let content = if kind == ContentKind::TextLww {
                        random_text(rng, 0, 6).into_bytes()
                    } else {
                        let length = rng.below(6);
                        (0..length).map(|_| rng.next() as u8).collect()
                    };
                    let (payload, doc) = self.whole_payload(content, kind);
                    (payload, doc, kind)
                }
                _ => {
                    let mode = rng.next() as u32;
                    (SheetPayload::Meta { mode }, doc, base_kind)
                }
            },
            _ => match rng.below(10) {
                0..=4 => {
                    // A switch back to Text always re-seeds the tree (§3.2).
                    let content = random_text(rng, 0, 8).into_bytes();
                    let (payload, doc) = self.whole_payload(content, ContentKind::Text);
                    (payload, doc, ContentKind::Text)
                }
                5..=6 => {
                    let kind = match rng.below(3) {
                        0 => ContentKind::TextLww,
                        1 => ContentKind::Binary,
                        _ => ContentKind::Symlink,
                    };
                    let content = if kind == ContentKind::TextLww {
                        random_text(rng, 0, 6).into_bytes()
                    } else {
                        let length = rng.below(6);
                        (0..length).map(|_| rng.next() as u8).collect()
                    };
                    let (payload, doc) = self.whole_payload(content, kind);
                    (payload, doc, kind)
                }
                _ => {
                    let mode = rng.next() as u32;
                    (SheetPayload::Meta { mode }, doc, base_kind)
                }
            },
        };

        let id = self.next_id;
        self.next_id += 1;
        let parents = self.states[base].mask.clone();
        self.dag
            .insert(Sheet {
                id,
                file_id: FILE,
                parents: parents.clone(),
                actor: 1 as ActorId,
                op_group: None,
                flags: SheetFlags::NONE,
                stale_base: None,
                timestamp_ns: 0,
                payload,
            })
            .unwrap();
        let mut mask = parents;
        mask.insert(id);
        let index = self.states.len();
        self.states.push(State {
            view,
            parent: Some(base),
            children: Vec::new(),
            mask,
            doc: new_doc,
            kind: new_kind,
            sheet: Some(id),
        });
        self.states[base].children.push(index);
        self.views[view] = index;
    }
}

fn generate(seed: u64, actions: usize) -> World {
    let mut world = World::new();
    let mut rng = Rng::new(seed);
    for _ in 0..actions {
        let view = rng.below(VIEWS);
        let current = world.views[view];
        match rng.below(10) {
            0 => {
                if let Some(parent) = world.states[current].parent {
                    world.views[view] = parent;
                }
            }
            1 => {
                let children = world.states[current].children.clone();
                if !children.is_empty() {
                    world.views[view] = children[rng.below(children.len())];
                }
            }
            2 => {
                let candidates = world.same_view_states(view);
                world.views[view] = candidates[rng.below(candidates.len())];
            }
            _ => {
                let candidates = world.same_view_states(view);
                let base = if rng.chance(7, 10) {
                    current
                } else {
                    candidates[rng.below(candidates.len())]
                };
                world.new_sheet(view, base, &mut rng);
            }
        }
    }
    world
}

impl World {
    fn all(&self) -> Mask {
        self.dag.ids().collect()
    }

    fn build(&self, mask: &Mask) -> FugueTree {
        FugueTree::build(&self.dag, mask, &self.blobs).unwrap()
    }
}

fn span_rows(tree: &FugueTree) -> Vec<(RunId, SheetId, Vec<SheetId>, Vec<u8>)> {
    tree.spans()
        .map(|span| {
            (
                span.run,
                span.origin,
                span.deleters.to_vec(),
                span.bytes.to_vec(),
            )
        })
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 56, ..ProptestConfig::default() })]

    #[test]
    fn projection_matches_generated_document(seed in any::<u64>()) {
        let world = generate(seed, 40);
        let tree = world.build(&world.all());
        for state in &world.states {
            if state.kind == ContentKind::Text {
                prop_assert_eq!(tree.project(&state.mask), state.doc.clone());
            }
        }
    }

    #[test]
    fn restriction_consistency_and_view_independence(seed in any::<u64>()) {
        let world = generate(seed, 40);
        let all = world.all();
        let full = world.build(&all);

        // A tree over closure(M) projects M exactly like the full tree.
        for state in &world.states {
            let closure = world.dag.closure(&state.mask);
            let subgraph = world.build(&closure);
            prop_assert_eq!(subgraph.project(&state.mask), full.project(&state.mask));
            if state.kind == ContentKind::Text {
                prop_assert_eq!(subgraph.project(&state.mask), state.doc.clone());
            }
        }

        // Adding the other View's Sheets never changes a View's projection.
        for view in 0..VIEWS {
            let own = world.states[world.views[view]].mask.clone();
            let other = world.states[world.views[1 - view]].mask.clone();
            let alone = world.build(&world.dag.closure(&own));
            let together = world.build(&world.dag.closure(&own.union(&other)));
            prop_assert_eq!(alone.project(&own), together.project(&own));
            prop_assert_eq!(full.project(&own), together.project(&own));
        }
    }

    #[test]
    fn checkpoint_plus_tail_equals_full_replay(seed in any::<u64>()) {
        let world = generate(seed, 48);
        let all = world.all();
        let full = world.build(&all);
        let ids: Vec<SheetId> = all.iter().collect();
        let cut = ids.len() / 2;

        let prefix: Mask = ids[..cut].iter().copied().collect();
        let checkpoint = world.build(&prefix).to_checkpoint();
        let mut restored = FugueTree::from_checkpoint(&checkpoint).unwrap();
        for id in &ids[cut..] {
            restored.extend(&world.dag, *id, &world.blobs).unwrap();
        }

        prop_assert_eq!(span_rows(&restored), span_rows(&full));
        prop_assert_eq!(restored.runs().collect::<Vec<_>>(), full.runs().collect::<Vec<_>>());
        for state in &world.states {
            prop_assert_eq!(restored.project(&state.mask), full.project(&state.mask));
        }

        // An empty checkpoint (cut == 0) must still restore to an empty tree.
        let empty = FugueTree::new(FILE).to_checkpoint();
        let restored_empty = FugueTree::from_checkpoint(&empty).unwrap();
        prop_assert_eq!(restored_empty.project(&all), full.project(&Mask::new()));
    }

    #[test]
    fn extend_equals_build(seed in any::<u64>()) {
        let world = generate(seed, 48);
        let own = world.states[world.views[0]].mask.clone();
        let other = world.states[world.views[1]].mask.clone();
        let replay_set = world.dag.closure(&own.union(&other));
        let ids: Vec<SheetId> = replay_set.iter().collect();
        let cut = ids.len() / 3;

        let prefix: Mask = ids[..cut].iter().copied().collect();
        let mut incremental = world.build(&prefix);
        for id in &ids[cut..] {
            incremental.extend(&world.dag, *id, &world.blobs).unwrap();
        }
        let full = world.build(&replay_set);
        prop_assert_eq!(span_rows(&incremental), span_rows(&full));
        prop_assert_eq!(
            incremental.runs().collect::<Vec<_>>(),
            full.runs().collect::<Vec<_>>()
        );
        prop_assert_eq!(incremental.project(&own), full.project(&own));
        prop_assert_eq!(incremental.project(&other), full.project(&other));
    }
}
