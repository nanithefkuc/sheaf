//! §10.3 micro benchmarks: Eg-walker replay, projection, and cold start.
//!
//! * **Typical file** — 500 lines, 200 Sheets. Budget: an undo transition
//!   including the §3.6.1 hazard check **< 1 ms warm**.
//! * **Large file** — 5,000 lines, 2,000 Sheets. Budget: **cold start <
//!   10 ms** = deserialize a checkpoint taken 256 Sheets before the tip,
//!   replay the tail, run the hazard check, and project.
//!
//! Both `warm_undo_project` and `cold_checkpoint_256_tail_project` time the
//! full `O -> N` transition: [`detect_text`] over the undo followed by the
//! projection of the new mask (§3.6, §10.3).

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use sheaf_core::blob::MemBlobs;
use sheaf_core::dag::FileDag;
use sheaf_core::detect::detect_text;
use sheaf_core::hazard::HazardOptions;
use sheaf_core::ids::{ActorId, FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};
use sheaf_core::tree::FugueTree;

const FILE: FileId = 1;
const TAIL_SHEETS: usize = 256;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound.max(1) as u64) as usize
    }
}

struct History {
    dag: FileDag,
    blobs: MemBlobs,
    /// The View mask after the last Sheet (every Sheet is ON).
    all: Mask,
}

fn line(rng: &mut Rng, line_no: usize) -> String {
    format!(
        "let value_{line_no:06} = compute_{:04}(input_{:05}); // {:x}\n",
        rng.below(10_000),
        rng.below(100_000),
        rng.next() & 0xffff
    )
}

/// A sequential single-View history: one import Sheet, then one Sheet per
/// save with `lines_per_sheet` line insertions and the occasional small
/// deletion.
fn build_history(sheets: usize, initial_lines: usize, lines_per_sheet: usize) -> History {
    let mut rng = Rng(0x5EED_5EED);
    let mut blobs = MemBlobs::default();
    let mut dag = FileDag::new(FILE);
    let mut doc = String::new();
    for line_no in 0..initial_lines {
        doc.push_str(&line(&mut rng, line_no));
    }

    let mut id: SheetId = 1;
    let blob = blobs.put(doc.as_bytes());
    dag.insert(Sheet {
        id,
        file_id: FILE,
        parents: Mask::new(),
        actor: 1 as ActorId,
        op_group: None,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns: 0,
        payload: SheetPayload::Whole {
            blob,
            size: doc.len() as u64,
            kind: ContentKind::Text,
        },
    })
    .unwrap();
    let mut mask = Mask::new();
    mask.insert(id);

    for _ in 0..sheets {
        id += 1;
        let mut ops = Vec::with_capacity(lines_per_sheet + 1);
        for _ in 0..lines_per_sheet {
            let pos = rng.below(doc.len() + 1);
            let line_no = rng.below(100_000);
            let text = line(&mut rng, line_no);
            doc.insert_str(pos, &text);
            ops.push(PosOp::Insert {
                byte_pos: pos,
                bytes: text.into_bytes(),
            });
        }
        if doc.len() > 64 && rng.below(4) == 0 {
            let pos = rng.below(doc.len() - 1);
            let len = 1 + rng.below(24).min(doc.len() - pos - 1);
            doc.replace_range(pos..pos + len, "");
            ops.push(PosOp::Delete {
                byte_pos: pos,
                byte_len: len,
            });
        }
        dag.insert(Sheet {
            id,
            file_id: FILE,
            parents: mask.clone(),
            actor: 1 as ActorId,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload: SheetPayload::TextOps(ops),
        })
        .unwrap();
        mask.insert(id);
    }

    History {
        dag,
        blobs,
        all: mask,
    }
}

fn prefix_of(mask: &Mask, count: usize) -> Mask {
    mask.iter().take(count).collect()
}

fn bench_typical(c: &mut Criterion) {
    let history = build_history(200, 100, 2);
    let tree = FugueTree::build(&history.dag, &history.all, &history.blobs).unwrap();
    assert!(tree.visible_len() > 500 * 20);

    // Undo the most recent Sheet against the full history: one Sheet in Δoff,
    // so the hazard check walks every span of the hot tree.
    let undo = history.all.iter().last().unwrap();
    let mut undone = history.all.clone();
    undone.remove(undo);
    let opts = HazardOptions::default();

    let mut group = c.benchmark_group("typical_500_lines_200_sheets");
    group.bench_function("replay_and_project", |b| {
        b.iter(|| {
            let tree = FugueTree::build(&history.dag, &history.all, &history.blobs).unwrap();
            black_box(tree.project(&history.all))
        })
    });
    group.bench_function("warm_undo_project", |b| {
        b.iter(|| {
            let hazards = detect_text(
                black_box(&history.dag),
                black_box(&tree),
                black_box(&history.all),
                black_box(&undone),
                opts,
            )
            .unwrap();
            black_box(hazards);
            black_box(tree.project(black_box(&undone)))
        })
    });
    group.finish();
}

fn bench_large(c: &mut Criterion) {
    let history = build_history(2_000, 1_000, 2);
    let ids: Vec<SheetId> = history.all.iter().collect();
    let cutoff = ids.len() - TAIL_SHEETS;
    let prefix = prefix_of(&history.all, cutoff);
    let tail: Vec<SheetId> = ids[cutoff..].to_vec();
    let checkpoint = FugueTree::build(&history.dag, &prefix, &history.blobs)
        .unwrap()
        .to_checkpoint();

    // Undo the most recent Sheet, requiring the cold tree to cover all masks.
    let undo = history.all.iter().last().unwrap();
    let mut undone = history.all.clone();
    undone.remove(undo);
    let opts = HazardOptions::default();

    let mut group = c.benchmark_group("large_5000_lines_2000_sheets");
    group.sample_size(50);
    group.bench_function("cold_checkpoint_256_tail_project", |b| {
        b.iter(|| {
            let mut tree = FugueTree::from_checkpoint(black_box(&checkpoint)).unwrap();
            for id in &tail {
                tree.extend(&history.dag, *id, &history.blobs).unwrap();
            }
            let hazards = detect_text(
                black_box(&history.dag),
                black_box(&tree),
                black_box(&history.all),
                black_box(&undone),
                opts,
            )
            .unwrap();
            black_box(hazards);
            black_box(tree.project(black_box(&undone)))
        })
    });
    group.finish();

    // Informational: a full cold rebuild with no checkpoint, for comparison.
    let mut group = c.benchmark_group("large_5000_lines_2000_sheets_full");
    group.sample_size(30);
    group.bench_function("replay_and_project", |b| {
        b.iter(|| {
            let tree = FugueTree::build(&history.dag, &history.all, &history.blobs).unwrap();
            black_box(tree.project(&history.all))
        })
    });
    group.finish();
}

fn replay(c: &mut Criterion) {
    bench_typical(c);
    bench_large(c);
}

criterion_group!(benches, replay);
criterion_main!(benches);
