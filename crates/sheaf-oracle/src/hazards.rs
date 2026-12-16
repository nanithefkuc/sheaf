//! Brute-force reference implementation of the §3.6.1 text hazards #1–#3.
//!
//! Everything here is defined per byte, exactly as in §3.6.1: the stable core
//! over `saw`, gaps over non-stable bytes (with the `cross_line_boundary_safe`
//! split), lines over bytes visible in the new mask, and hazard keys whose
//! occurrences are unioned. `OrphanedEdit` uses the per-run anchors recorded by
//! [`crate::fugue`]; the other two hazards work directly on the tree order.
//!
//! The exact-state shortcut (§3.6) is the caller's concern: pass the target
//! masks and decide whether the transition really needs hazard analysis.
//! PathMap hazards (`PathCollision`, `PathDependency`) are not text hazards and
//! are not produced here.

use std::collections::{BTreeMap, BTreeSet};

use sheaf_core::hazard::{Hazard, HazardOptions, LineRange, OrphanKind};
use sheaf_core::ids::{FileId, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::Sheet;

use crate::fugue::{Item, ReferenceDoc, RunId};

/// A hazard key without its line span; equal keys are merged by unioning
/// their line spans (§3.6.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Orphan {
        sheet: SheetId,
        undone: SheetId,
        kind: OrphanKind,
    },
    Resurrection {
        undone: SheetId,
        colliding: SheetId,
    },
    Concurrent {
        a: SheetId,
        b: SheetId,
    },
}

/// Per-byte state for one transition `old → new` (§3.6.1).
#[derive(Clone, Copy, Debug, Default)]
struct ByteState {
    vis_old: bool,
    vis_new: bool,
    surviving: bool,
    resurrected: bool,
    stable: bool,
    line: u32,
}

/// Computes every §3.6.1 text hazard for the transition `old → new`.
///
/// `sheets` supplies the `parents` relation behind `saw(b, a) ⇔ a ∈ b.parents`;
/// it may contain more Sheets than `doc` was replayed from. A Sheet that is
/// absent from `sheets` simply has no `saw` edges.
///
/// The returned set is ordered (the contract's [`Hazard`] is `Ord`), so tests
/// can compare whole sets.
pub fn reference_hazards(
    doc: &ReferenceDoc,
    sheets: &[Sheet],
    old: &Mask,
    new: &Mask,
    opts: HazardOptions,
) -> BTreeSet<Hazard> {
    let file: FileId = doc.file_id();
    let parents: BTreeMap<SheetId, Mask> = sheets
        .iter()
        .map(|sheet| (sheet.id, sheet.parents.clone()))
        .collect();
    let delta_off = old.difference(new);
    let delta_on = new.difference(old);
    let core = stable_core(old, new, &parents, &delta_off, &delta_on);

    let items: Vec<&Item> = doc.items().collect();
    if items.is_empty() {
        return BTreeSet::new();
    }
    let max_id = items.iter().map(|item| item.id).max().unwrap_or(0) as usize;
    let mut states = vec![ByteState::default(); max_id + 1];

    for item in &items {
        let state = &mut states[item.id as usize];
        state.vis_old = item.visible_in(old);
        state.vis_new = item.visible_in(new);
        state.surviving = state.vis_old && state.vis_new;
        state.resurrected = !state.vis_old && state.vis_new && old.contains(item.origin);
        state.stable = state.surviving && core.contains(item.origin);
    }

    // "A byte's line is 1 + the number of `\n` bytes visible in N that precede
    // it in tree order" (§3.6.1).
    let mut line = 1u32;
    for item in &items {
        let state = &mut states[item.id as usize];
        state.line = line;
        if state.vis_new && item.byte == b'\n' {
            line = line.saturating_add(1);
        }
    }

    let gaps = split_gaps(&items, &states, opts);

    let mut acc: BTreeMap<Key, (u32, u32)> = BTreeMap::new();

    // Hazard #1: OrphanedEdit.
    let mut runs: BTreeMap<RunId, Vec<&Item>> = BTreeMap::new();
    for item in &items {
        runs.entry(item.run).or_default().push(item);
    }
    for (run, run_items) in &runs {
        let surviving: Vec<&Item> = run_items
            .iter()
            .copied()
            .filter(|item| states[item.id as usize].surviving)
            .collect();
        if surviving.is_empty() {
            continue;
        }
        let probe = run_items[0];
        let left_in = probe
            .left_anchor
            .map(|(sheet, _)| delta_off.contains(sheet))
            .unwrap_or(false);
        let right_in = probe
            .right_anchor
            .map(|(sheet, _)| delta_off.contains(sheet))
            .unwrap_or(false);
        let interior_undone = if left_in && right_in {
            probe.left_anchor.map(|(sheet, _)| sheet)
        } else {
            None
        };
        let run_span = span_lines(surviving.iter().copied(), &states);
        if let Some(undone) = interior_undone {
            record(
                &mut acc,
                Key::Orphan {
                    sheet: run.sheet,
                    undone,
                    kind: OrphanKind::Interior,
                },
                run_span,
            );
        }
        // Same-line edge orphans; Interior takes precedence for the same run
        // and undone Sheet, but an edge keyed by the other anchor's Sheet is a
        // distinct hazard.
        let mut edges: BTreeSet<(SheetId, OrphanKind)> = BTreeSet::new();
        if let Some((sheet, byte)) = probe.left_anchor {
            if delta_off.contains(sheet) && byte != b'\n' {
                edges.insert((sheet, OrphanKind::SameLineEdge));
            }
        }
        if let Some((sheet, _)) = probe.right_anchor {
            if delta_off.contains(sheet) && probe.run_last_byte != b'\n' {
                edges.insert((sheet, OrphanKind::SameLineEdge));
            }
        }
        for (undone, kind) in edges {
            if interior_undone == Some(undone) {
                continue;
            }
            record(
                &mut acc,
                Key::Orphan {
                    sheet: run.sheet,
                    undone,
                    kind,
                },
                run_span,
            );
        }
    }

    for gap in &gaps {
        // Hazard #2: ResurrectionCollision, within one gap.
        for resurrected in gap
            .iter()
            .copied()
            .filter(|item| states[item.id as usize].resurrected)
        {
            for undone in resurrected
                .deleters
                .iter()
                .copied()
                .filter(|sheet| delta_off.contains(*sheet))
            {
                for surviving in gap
                    .iter()
                    .copied()
                    .filter(|item| states[item.id as usize].surviving)
                {
                    if !saw(&parents, surviving.origin, undone) {
                        continue;
                    }
                    record(
                        &mut acc,
                        Key::Resurrection {
                            undone,
                            colliding: surviving.origin,
                        },
                        span_lines([resurrected, surviving], &states),
                    );
                }
            }
        }

        // Hazard #3: ConcurrentOverlap. Collect the gap's contributors first.
        let mut contributions: BTreeMap<SheetId, Vec<&Item>> = BTreeMap::new();
        for item in gap.iter().copied() {
            let state = states[item.id as usize];
            if state.vis_new && !core.contains(item.origin) {
                contributions.entry(item.origin).or_default().push(item);
            }
            if new.contains(item.origin) {
                for deleter in &item.deleters {
                    if new.contains(*deleter) && !core.contains(*deleter) {
                        contributions.entry(*deleter).or_default().push(item);
                    }
                }
            }
        }
        let contributors: Vec<SheetId> = contributions.keys().copied().collect();
        for (index, &a) in contributors.iter().enumerate() {
            for &b in &contributors[index + 1..] {
                if !(delta_on.contains(a) || delta_on.contains(b)) {
                    continue;
                }
                if saw(&parents, a, b) || saw(&parents, b, a) {
                    continue;
                }
                let involved = contributions[&a]
                    .iter()
                    .chain(contributions[&b].iter())
                    .copied();
                record(
                    &mut acc,
                    Key::Concurrent { a, b },
                    span_lines(involved, &states),
                );
            }
        }
    }

    acc.into_iter()
        .map(|(key, (start, end))| {
            let lines = LineRange { start, end };
            match key {
                Key::Orphan {
                    sheet,
                    undone,
                    kind,
                } => Hazard::OrphanedEdit {
                    file,
                    sheet,
                    undone,
                    kind,
                    lines,
                },
                Key::Resurrection { undone, colliding } => Hazard::ResurrectionCollision {
                    file,
                    undone,
                    colliding,
                    lines,
                },
                Key::Concurrent { a, b } => Hazard::ConcurrentOverlap { file, a, b, lines },
            }
        })
        .collect()
}

/// `C = { s ∈ O ∩ N : saw(d, s) ∀ d ∈ Δ_off ∪ Δ_on }` (§3.6.1).
fn stable_core(
    old: &Mask,
    new: &Mask,
    parents: &BTreeMap<SheetId, Mask>,
    delta_off: &Mask,
    delta_on: &Mask,
) -> Mask {
    let mut core = Mask::new();
    for sheet in old.intersection(new).iter() {
        let seen_by_all = delta_off
            .iter()
            .chain(delta_on.iter())
            .all(|delta| saw(parents, delta, sheet));
        if seen_by_all {
            core.insert(sheet);
        }
    }
    core
}

/// `saw(b, a) ⇔ a ∈ b.parents` (§3.6.1).
fn saw(parents: &BTreeMap<SheetId, Mask>, b: SheetId, a: SheetId) -> bool {
    parents.get(&b).is_some_and(|mask| mask.contains(a))
}

/// Maximal runs of non-stable bytes, bounded by stable bytes and by surviving
/// `\n` bytes when `cross_line_boundary_safe` is set (§3.6.1). The `\n` that
/// ends a gap belongs to that gap.
fn split_gaps<'a>(
    items: &[&'a Item],
    states: &[ByteState],
    opts: HazardOptions,
) -> Vec<Vec<&'a Item>> {
    let mut gaps = Vec::new();
    let mut current: Vec<&'a Item> = Vec::new();
    for item in items.iter().copied() {
        let state = states[item.id as usize];
        if state.stable {
            if !current.is_empty() {
                gaps.push(std::mem::take(&mut current));
            }
            continue;
        }
        current.push(item);
        if opts.cross_line_boundary_safe && state.vis_old && state.vis_new && item.byte == b'\n' {
            gaps.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        gaps.push(current);
    }
    gaps
}

/// The line span of a set of involved bytes.
fn span_lines<'a>(
    items: impl IntoIterator<Item = &'a Item>,
    states: &[ByteState],
) -> Option<(u32, u32)> {
    let mut start = u32::MAX;
    let mut end = 0;
    let mut seen = false;
    for item in items {
        let line = states[item.id as usize].line;
        start = start.min(line);
        end = end.max(line);
        seen = true;
    }
    seen.then_some((start, end))
}

/// Records one occurrence of `key`, unioning its span with earlier ones.
fn record(acc: &mut BTreeMap<Key, (u32, u32)>, key: Key, span: Option<(u32, u32)>) {
    if let Some((start, end)) = span {
        let entry = acc.entry(key).or_insert((start, end));
        entry.0 = entry.0.min(start);
        entry.1 = entry.1.max(end);
    }
}
