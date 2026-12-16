//! §10.1 #4 Post-undo edit + redo.
//!
//! For a redo `O → O ∪ {S}` after a later edit was written without seeing
//! `S`:
//! * no byte visible in `O` disappears silently: only `S`'s own deletions may
//!   hide it (§3.5 visibility equation), and projection still equals the
//!   oracle;
//! * `ConcurrentOverlap` between the redone Sheet and each post-undo Sheet
//!   fires exactly when the two contribute to a common gap (§3.6.1 #3). The
//!   gap membership is recomputed here at byte level from the oracle's items
//!   and compared with the hazards the oracle reports.

mod support;

use std::collections::BTreeMap;

use proptest::prelude::*;

use sheaf_core::detect::detect_text;
use sheaf_core::hazard::{Hazard, HazardOptions};
use sheaf_core::ids::SheetId;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::Sheet;
use sheaf_oracle::{History, HistoryConfig, Item, ReferenceDoc, arb_history, reference_hazards};

use support::{add, base_mask, bases, replay, sheet_at, toggle};

fn saw(parents: &BTreeMap<SheetId, Mask>, b: SheetId, a: SheetId) -> bool {
    parents.get(&b).is_some_and(|mask| mask.contains(a))
}

/// `C = (O ∩ N) ∩ ⋂_{d ∈ Δ} d.parents` (§3.6.1), computed at byte level for
/// this test only.
fn stable_core(
    old: &Mask,
    new: &Mask,
    delta_off: &Mask,
    delta_on: &Mask,
    parents: &BTreeMap<SheetId, Mask>,
) -> Mask {
    let mut core = old.intersection(new);
    for delta in delta_off.iter().chain(delta_on.iter()) {
        core = match parents.get(&delta) {
            Some(parents) => core.intersection(parents),
            None => Mask::new(),
        };
    }
    core
}

/// The §3.6.1 gaps of the transition, as byte items in tree order.
fn gaps<'a>(
    doc: &'a ReferenceDoc,
    old: &Mask,
    new: &Mask,
    opts: HazardOptions,
    core: &Mask,
) -> Vec<Vec<&'a Item>> {
    let mut gaps = Vec::new();
    let mut current = Vec::new();
    for item in doc.items() {
        let vis_old = item.visible_in(old);
        let vis_new = item.visible_in(new);
        if vis_old && vis_new && core.contains(item.origin) {
            if !current.is_empty() {
                gaps.push(std::mem::take(&mut current));
            }
            continue;
        }
        current.push(item);
        if opts.cross_line_boundary_safe && vis_old && vis_new && item.byte == b'\n' {
            gaps.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        gaps.push(current);
    }
    gaps
}

/// Whether `a` and `b` both contribute to one gap (§3.6.1 #3), independent of
/// the hazard assembly.
fn share_a_gap(
    doc: &ReferenceDoc,
    sheets: &[Sheet],
    old: &Mask,
    new: &Mask,
    opts: HazardOptions,
    a: SheetId,
    b: SheetId,
) -> bool {
    let parents: BTreeMap<SheetId, Mask> = sheets
        .iter()
        .map(|sheet| (sheet.id, sheet.parents.clone()))
        .collect();
    let delta_off = old.difference(new);
    let delta_on = new.difference(old);
    let core = stable_core(old, new, &delta_off, &delta_on, &parents);
    gaps(doc, old, new, opts, &core).into_iter().any(|gap| {
        let mut has_a = false;
        let mut has_b = false;
        for item in gap {
            if item.visible_in(new) && !core.contains(item.origin) {
                has_a |= item.origin == a;
                has_b |= item.origin == b;
            }
            if new.contains(item.origin) {
                for deleter in &item.deleters {
                    if new.contains(*deleter) && !core.contains(*deleter) {
                        has_a |= *deleter == a;
                        has_b |= *deleter == b;
                    }
                }
            }
        }
        has_a && has_b
    })
}

fn check_redo(history: &History, old: &Mask, redo: SheetId) -> Result<(), TestCaseError> {
    let new = add(old, redo);
    let fixture = replay(history);
    let doc = history.doc().expect("generated histories replay");
    let parents: BTreeMap<SheetId, Mask> = history
        .sheets
        .iter()
        .map(|sheet| (sheet.id, sheet.parents.clone()))
        .collect();

    for opts in support::both_options() {
        let actual: std::collections::BTreeSet<Hazard> =
            detect_text(&fixture.dag, &fixture.tree, old, &new, opts)
                .expect("the tree replays every generated Sheet")
                .into_iter()
                .collect();
        let expected = reference_hazards(&doc, &history.sheets, old, &new, opts);
        prop_assert_eq!(&actual, &expected, "redo of {} under {:?}", redo, opts);

        // No silent byte loss: adding a Sheet can only hide bytes through its
        // own deletions; everything else visible in O stays visible in N.
        for item in doc.items() {
            if item.visible_in(old) && !item.deleters.contains(&redo) {
                prop_assert!(
                    item.visible_in(&new),
                    "byte inserted by {} silently hidden by redo {redo}",
                    item.origin
                );
            }
        }
        // Every byte that should be visible in N is in the projection, and
        // every byte written by the redone Sheet that is visible in N is too.
        let expected_bytes: Vec<u8> = doc
            .items()
            .filter(|item| item.visible_in(&new))
            .map(|item| item.byte)
            .collect();
        prop_assert_eq!(fixture.tree.project(&new), expected_bytes);

        // ConcurrentOverlap for (post-undo Sheet, redone Sheet) fires exactly
        // when they contribute to a common gap.
        for post in old.iter() {
            if post == redo {
                continue;
            }
            let pair = (post.min(redo), post.max(redo));
            let fires = expected.iter().any(|hazard| {
                matches!(
                    hazard,
                    Hazard::ConcurrentOverlap { a, b, .. } if (*a, *b) == pair
                )
            });
            let common = share_a_gap(&doc, &history.sheets, old, &new, opts, post, redo);
            let concurrent = !saw(&parents, post, redo) && !saw(&parents, redo, post);
            prop_assert_eq!(
                fires,
                common && concurrent,
                "pair {:?} common={} concurrent={}",
                pair,
                common,
                concurrent
            );
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    })]

    #[test]
    fn post_undo_redo_is_exact(
        history in arb_history(HistoryConfig::default()),
        base in 0u16..=511,
        sheet in 0u16..=511,
        toggles in prop::collection::vec(0u16..=511, 0..=3),
    ) {
        let bases = bases(&history);
        let mut old = base_mask(&bases, base);
        for index in toggles {
            if let Some(sheet) = sheet_at(&history, index) {
                old = toggle(&old, sheet.id);
            }
        }
        let Some(redo) = sheet_at(&history, sheet) else {
            return Ok(());
        };
        if old.contains(redo.id) {
            return Ok(());
        }
        check_redo(&history, &old, redo.id)?;
    }
}

/// The §3.5 worked example: `100` → `500`, undo, edit to `200`, redo. The
/// redone and post-undo edits share a gap, so `ConcurrentOverlap` fires and
/// neither side's bytes are lost.
#[test]
fn post_undo_edit_then_redo_reports_overlap_and_keeps_bytes() {
    let history = sheaf_oracle::interpret(
        &HistoryConfig::default(),
        &[
            sheaf_oracle::Action::WholeText {
                view: 0,
                text: "100".to_string(),
            },
            sheaf_oracle::Action::SpawnView { from: 0 },
            sheaf_oracle::Action::Replace {
                view: 0,
                pos: 0,
                len: 3,
                text: "500".to_string(),
            },
            sheaf_oracle::Action::Toggle { view: 0, sheet: 1 },
            sheaf_oracle::Action::Replace {
                view: 0,
                pos: 0,
                len: 3,
                text: "200".to_string(),
            },
        ],
    );
    let import = history.sheets[0].id;
    let redone = history.sheets[1].id;
    let post_undo = history.sheets[2].id;
    let old: Mask = [import, post_undo].into_iter().collect();

    check_redo(&history, &old, redone).expect("worked example");

    let fixture = replay(&history);
    let new = add(&old, redone);
    assert_eq!(fixture.tree.project(&new), b"500200");
    let hazards = detect_text(
        &fixture.dag,
        &fixture.tree,
        &old,
        &new,
        HazardOptions::default(),
    )
    .expect("tree covers the transition");
    assert!(matches!(
        hazards.as_slice(),
        [Hazard::ConcurrentOverlap { a, b, .. }] if (*a, *b) == (redone, post_undo)
    ));
}
