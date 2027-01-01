//! Transition hazard detection for text (design §3.6.1 #1–#3).
//!
//! [`detect_text`] reports the §3.6.1 `OrphanedEdit`,
//! `ResurrectionCollision`, and `ConcurrentOverlap` hazards of one file's
//! mask transition `old → new`. The definitions are per byte; this
//! implementation walks the tree's spans in document order and derives the
//! byte state every span carries uniformly (`origin`, `deleters`, visibility
//! under both masks). Per-byte detail is synthesized only where the
//! definitions need it:
//!
//! * the line of a byte (§3.6.1 "Lines"), accumulated as a running count of
//!   `\n` bytes visible in `new`, and
//! * the `cross_line_boundary_safe` gap split after every `\n` visible in
//!   both masks, which cuts a span into pieces that end or start a gap.
//!
//! The stable core is computed as
//! `C = (O ∩ N) ∩ ⋂_{d ∈ Δoff ∪ Δon} d.parents`; the parent masks are
//! intersected smallest-first, so the cost is bounded by the smallest parent
//! set rather than `|O ∩ N| · |Δ|`.
//!
//! The span walk is O(spans + runs) over the tree plus the §3.6.1 set work;
//! line tracking and the cross-line gap split additionally read the bytes of
//! spans visible in `new` (spans invisible in `new` cost O(1)). That byte
//! pass is what the byte-level "Lines" and "Gaps" definitions require of any
//! span-level implementation without cached newline aggregates.
//!
//! Signature contract for parallel work: `timeline` calls [`detect_text`].
//! The exact-state shortcut (§3.6), the content-kind check (only
//! `ContentKind::Text` files are analyzed), policies, and the PathMap hazards
//! (#4, #5) are the caller's concern.

use std::collections::BTreeMap;

use crate::dag::FileDag;
use crate::hazard::{Hazard, HazardOptions, LineRange, OrphanKind};
use crate::ids::SheetId;
use crate::mask::Mask;
use crate::tree::{FugueTree, RunId, Span};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum DetectError {
    /// `old ∪ new` contains sheets the tree has not replayed.
    #[error("tree does not cover the transition masks")]
    TreeDoesNotCoverMasks,
    /// A mask names a sheet that is not in the DAG.
    #[error("sheet {0} is not in the DAG")]
    SheetNotInDag(u64),
}

/// Every §3.6.1 text hazard (#1 OrphanedEdit, #2 ResurrectionCollision,
/// #3 ConcurrentOverlap) of the transition `old → new` for one file, sorted
/// ascending and deduplicated. Must equal the byte-level definitions exactly.
///
/// The tree must have replayed every sheet in `old ∪ new`; otherwise
/// [`DetectError::TreeDoesNotCoverMasks`] is returned. Sheets may be in the
/// tree without being in either mask (a hot tree carrying unrelated Sheets
/// projects identically, §3.4 restriction consistency).
pub fn detect_text(
    dag: &FileDag,
    tree: &FugueTree,
    old: &Mask,
    new: &Mask,
    opts: HazardOptions,
) -> Result<Vec<Hazard>, DetectError> {
    for id in old.union(new).iter() {
        if dag.get(id).is_none() {
            return Err(DetectError::SheetNotInDag(id));
        }
        if !tree.replayed().contains(id) {
            return Err(DetectError::TreeDoesNotCoverMasks);
        }
    }

    let delta_off = old.difference(new);
    let delta_on = new.difference(old);
    if delta_off.is_empty() && delta_on.is_empty() {
        return Ok(Vec::new());
    }
    let core = stable_core(dag, old, new, &delta_off, &delta_on);

    let mut orphans: BTreeMap<(SheetId, SheetId, OrphanKind), (u32, u32)> = BTreeMap::new();
    let mut resurrections: BTreeMap<(SheetId, SheetId), (u32, u32)> = BTreeMap::new();
    let mut overlaps: BTreeMap<(SheetId, SheetId), (u32, u32)> = BTreeMap::new();
    // The unioned line span of each run's `Surviving` bytes (§3.6.1 #1).
    let mut surviving_runs: BTreeMap<RunId, (u32, u32)> = BTreeMap::new();

    let mut gap = Gap::default();
    let mut line: u32 = 1;

    for span in tree.spans() {
        let vis_old = span.visible(old);
        let vis_new = span.visible(new);
        let surviving = vis_old && vis_new;

        if surviving && core.contains(span.origin) {
            // Stable bytes bound every gap and are never inside one.
            let newlines = visible_newlines(&span, vis_new);
            let end = span_end_line(line, newlines, span.bytes, vis_new);
            record(&mut surviving_runs, span.run, (line, end));
            flush_gap(
                &mut gap,
                dag,
                &delta_off,
                &delta_on,
                &mut resurrections,
                &mut overlaps,
            );
            line = line.saturating_add(newlines);
            continue;
        }

        let state = SpanState {
            vis_new,
            surviving,
            resurrected: !vis_old && vis_new && old.contains(span.origin),
        };

        if opts.cross_line_boundary_safe && surviving {
            // The span is non-stable but visible in both masks: each visible
            // `\n` ends the current gap and belongs to it (§3.6.1).
            let mut piece_start = line;
            let mut offset = 0usize;
            for (index, &byte) in span.bytes.iter().enumerate() {
                if byte != b'\n' {
                    continue;
                }
                let piece = (piece_start, line);
                push_piece(&mut gap, &span, state, &core, new, piece);
                record(&mut surviving_runs, span.run, piece);
                flush_gap(
                    &mut gap,
                    dag,
                    &delta_off,
                    &delta_on,
                    &mut resurrections,
                    &mut overlaps,
                );
                line = line.saturating_add(1);
                piece_start = line;
                offset = index + 1;
            }
            if offset < span.bytes.len() {
                let piece = (piece_start, line);
                push_piece(&mut gap, &span, state, &core, new, piece);
                record(&mut surviving_runs, span.run, piece);
            }
            continue;
        }

        // "A byte's line is 1 + the number of `\n` bytes visible in N that
        // precede it in tree order" (§3.6.1).
        let newlines = visible_newlines(&span, vis_new);
        let end = span_end_line(line, newlines, span.bytes, vis_new);
        let piece = (line, end);
        push_piece(&mut gap, &span, state, &core, new, piece);
        if surviving {
            record(&mut surviving_runs, span.run, piece);
        }
        line = line.saturating_add(newlines);
    }
    flush_gap(
        &mut gap,
        dag,
        &delta_off,
        &delta_on,
        &mut resurrections,
        &mut overlaps,
    );

    // Hazard #1: OrphanedEdit, keyed by (run's Sheet, undone anchor Sheet,
    // kind); occurrences over several runs of one Sheet union their spans.
    for (run, lines) in surviving_runs {
        let info = tree
            .run(run)
            .expect("span run ids always index the tree's run table");
        let left_in = info
            .left
            .is_some_and(|(sheet, _)| delta_off.contains(sheet));
        let right_in = info
            .right
            .is_some_and(|(sheet, _)| delta_off.contains(sheet));
        let interior_undone = if left_in && right_in {
            info.left.map(|(sheet, _)| sheet)
        } else {
            None
        };
        if let Some(undone) = interior_undone {
            record(
                &mut orphans,
                (info.sheet, undone, OrphanKind::Interior),
                lines,
            );
        }
        // Same-line edge orphans. Interior takes precedence for the same run
        // and undone Sheet; an edge keyed by the other anchor is distinct.
        if let Some((sheet, byte)) = info.left {
            if delta_off.contains(sheet) && byte != b'\n' && interior_undone != Some(sheet) {
                record(
                    &mut orphans,
                    (info.sheet, sheet, OrphanKind::SameLineEdge),
                    lines,
                );
            }
        }
        if let Some((sheet, _)) = info.right {
            if delta_off.contains(sheet)
                && info.last_byte != Some(b'\n')
                && interior_undone != Some(sheet)
            {
                record(
                    &mut orphans,
                    (info.sheet, sheet, OrphanKind::SameLineEdge),
                    lines,
                );
            }
        }
    }

    let file = tree.file_id();
    let mut hazards = Vec::with_capacity(orphans.len() + resurrections.len() + overlaps.len());
    for ((sheet, undone, kind), (start, end)) in orphans {
        hazards.push(Hazard::OrphanedEdit {
            file,
            sheet,
            undone,
            kind,
            lines: LineRange { start, end },
        });
    }
    for ((undone, colliding), (start, end)) in resurrections {
        hazards.push(Hazard::ResurrectionCollision {
            file,
            undone,
            colliding,
            lines: LineRange { start, end },
        });
    }
    for ((a, b), (start, end)) in overlaps {
        hazards.push(Hazard::ConcurrentOverlap {
            file,
            a,
            b,
            lines: LineRange { start, end },
        });
    }
    hazards.sort_unstable();
    hazards.dedup();
    Ok(hazards)
}

/// Per-span byte state that is uniform over the span's bytes (§3.6.1).
#[derive(Clone, Copy)]
struct SpanState {
    vis_new: bool,
    surviving: bool,
    resurrected: bool,
}

/// A maximal run of non-stable bytes between stable bytes (§3.6.1 "Gaps").
#[derive(Default)]
struct Gap<'a> {
    /// Contributor Sheet -> unioned line span of its contributing bytes.
    contributors: BTreeMap<SheetId, (u32, u32)>,
    /// `Surviving` pieces and their origin.
    surviving: Vec<(SheetId, (u32, u32))>,
    /// `Resurrected` pieces and their deleters.
    resurrected: Vec<(&'a [SheetId], (u32, u32))>,
}

impl Gap<'_> {
    fn clear(&mut self) {
        self.contributors.clear();
        self.surviving.clear();
        self.resurrected.clear();
    }
}

/// `C = { s ∈ O ∩ N : saw(d, s) ∀ d ∈ Δ_off ∪ Δ_on }` (§3.6.1).
///
/// `C` is a subset of every delta Sheet's `parents`, so intersecting those
/// parent masks smallest-first keeps every step proportional to the current
/// candidate set instead of `|O ∩ N| · |Δ|`.
fn stable_core(dag: &FileDag, old: &Mask, new: &Mask, delta_off: &Mask, delta_on: &Mask) -> Mask {
    let mut core = old.intersection(new);
    if core.is_empty() {
        return core;
    }
    let mut parents: Vec<&Mask> = Vec::with_capacity((delta_off.len() + delta_on.len()) as usize);
    for id in delta_off.iter().chain(delta_on.iter()) {
        let sheet = dag
            .get(id)
            .expect("detect_text validates every mask id against the DAG");
        parents.push(&sheet.parents);
    }
    parents.sort_unstable_by_key(|mask| mask.len());
    for mask in parents {
        core = core.intersection(mask);
        if core.is_empty() {
            break;
        }
    }
    core
}

/// Records one contribution of `lines` under `key`, unioning spans when the
/// key repeats (§3.6.1: one hazard per key with the union of its lines).
fn record<K: Ord>(map: &mut BTreeMap<K, (u32, u32)>, key: K, lines: (u32, u32)) {
    map.entry(key)
        .and_modify(|span| {
            span.0 = span.0.min(lines.0);
            span.1 = span.1.max(lines.1);
        })
        .or_insert(lines);
}

fn union(a: (u32, u32), b: (u32, u32)) -> (u32, u32) {
    (a.0.min(b.0), a.1.max(b.1))
}

/// The line of the last byte of `bytes`, given the line of its first byte and
/// the number of its `\n` bytes visible in `new`.
/// Number of `\n` bytes in a span that are visible in `new`; zero when the
/// whole span is invisible in `new` (visibility is uniform per span).
fn visible_newlines(span: &Span<'_>, vis_new: bool) -> u32 {
    if !vis_new {
        return 0;
    }
    u32::try_from(span.bytes.iter().filter(|&&byte| byte == b'\n').count()).unwrap_or(u32::MAX)
}

fn span_end_line(line: u32, visible_newlines: u32, bytes: &[u8], vis_new: bool) -> u32 {
    let trailing = u32::from(vis_new && bytes.last() == Some(&b'\n'));
    line.saturating_add(visible_newlines)
        .saturating_sub(trailing)
}

/// Adds one non-stable piece of a span to the current gap: contributor
/// origins and effective deletions for hazard #3, and the involved pieces for
/// hazards #2 and #1.
fn push_piece<'a>(
    gap: &mut Gap<'a>,
    span: &Span<'a>,
    state: SpanState,
    core: &Mask,
    new: &Mask,
    lines: (u32, u32),
) {
    // "the origin of every byte in it that is visible in N and whose origin is
    // not in C" (§3.6.1 #3).
    if state.vis_new && !core.contains(span.origin) {
        record(&mut gap.contributors, span.origin, lines);
    }
    // "every d ∈ x.deleters ∩ N, d ∉ C, for each byte x in the gap whose
    // origin is in N (an effective deletion)".
    if new.contains(span.origin) {
        for &deleter in span.deleters {
            if new.contains(deleter) && !core.contains(deleter) {
                record(&mut gap.contributors, deleter, lines);
            }
        }
    }
    if state.resurrected {
        gap.resurrected.push((span.deleters, lines));
    }
    if state.surviving {
        gap.surviving.push((span.origin, lines));
    }
}

/// Emits the gap-local hazards (#2 and #3) and starts a new gap.
fn flush_gap(
    gap: &mut Gap<'_>,
    dag: &FileDag,
    delta_off: &Mask,
    delta_on: &Mask,
    resurrections: &mut BTreeMap<(SheetId, SheetId), (u32, u32)>,
    overlaps: &mut BTreeMap<(SheetId, SheetId), (u32, u32)>,
) {
    // Hazard #2: ResurrectionCollision, within this one gap.
    for &(deleters, resurrected_lines) in &gap.resurrected {
        for &undone in deleters {
            if !delta_off.contains(undone) {
                continue;
            }
            for &(origin, surviving_lines) in &gap.surviving {
                if !dag.saw(origin, undone) {
                    continue;
                }
                record(
                    resurrections,
                    (undone, origin),
                    union(resurrected_lines, surviving_lines),
                );
            }
        }
    }

    // Hazard #3: ConcurrentOverlap, for contributor pairs in this gap.
    let contributors: Vec<SheetId> = gap.contributors.keys().copied().collect();
    for (index, &a) in contributors.iter().enumerate() {
        for &b in &contributors[index + 1..] {
            if !(delta_on.contains(a) || delta_on.contains(b)) {
                continue;
            }
            if dag.saw(a, b) || dag.saw(b, a) {
                continue;
            }
            let lines = union(gap.contributors[&a], gap.contributors[&b]);
            record(overlaps, (a, b), lines);
        }
    }

    gap.clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn span_end_line_accounts_for_a_visible_trailing_newline() {
        assert_eq!(span_end_line(1, 0, b"abc", true), 1);
        assert_eq!(span_end_line(1, 1, b"a\n", true), 1);
        assert_eq!(span_end_line(1, 1, b"a\nb", true), 2);
        assert_eq!(span_end_line(3, 2, b"\n\n", true), 4);
        // A newline invisible in `new` does not advance any line.
        assert_eq!(span_end_line(1, 0, b"a\n", false), 1);
    }

    #[test]
    fn record_unions_the_spans_of_one_key() {
        let mut spans = BTreeMap::new();
        record(&mut spans, 1u8, (5, 7));
        record(&mut spans, 1u8, (3, 6));
        record(&mut spans, 2u8, (9, 10));
        assert_eq!(spans[&1], (3, 7));
        assert_eq!(spans[&2], (9, 10));
    }
}
