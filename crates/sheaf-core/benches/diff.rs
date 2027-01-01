//! §10.3: diff of a 5,000-line file with 10 changed lines (budget < 500 µs).

use std::fmt::Write as _;
use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};

use sheaf_core::diff::diff;

const LINES: usize = 5_000;
const CHANGED: usize = 10;

fn corpus() -> String {
    let mut out = String::with_capacity(LINES * 56);
    for i in 0..LINES {
        writeln!(
            out,
            "    let item_{i} = compute_value({i}, \"label_{i}\", flags & MASK_{i});"
        )
        .unwrap();
    }
    out
}

/// Replace every `CHANGED`-th line with a slightly longer variant.
fn edited(old: &str) -> String {
    let stride = LINES / CHANGED;
    let mut out = String::with_capacity(old.len() + CHANGED * 8);
    for (i, line) in old.split_inclusive('\n').enumerate() {
        if i % stride == 0 && i / stride < CHANGED {
            out.push_str(line.trim_end_matches('\n'));
            out.push_str(" // changed");
            out.push('\n');
        } else {
            out.push_str(line);
        }
    }
    out
}

fn bench_diff(c: &mut Criterion) {
    let old = corpus();
    let new = edited(&old);
    assert_eq!(old.lines().count(), LINES);
    assert_eq!(new.lines().count(), LINES);

    c.bench_function("diff_5000_lines_10_changed", |b| {
        b.iter(|| diff(black_box(&old), black_box(&new)));
    });
}

criterion_group!(benches, bench_diff);
criterion_main!(benches);
