//! §10.1 #1 Detector conformance: `detect_text` against the brute-force
//! §3.6.1 oracle over generated mask transitions.
//!
//! Transitions are built from historical live masks, Sheet prepare versions,
//! and prepare versions advanced by their Sheet, then toggled. That covers
//! undo of a random subset, redo, mixed ON/OFF, cross-view masks, and
//! stale-write parents. Both `cross_line_boundary_safe` values are checked.

mod support;

use std::collections::BTreeSet;

use proptest::prelude::*;

use sheaf_core::detect::detect_text;
use sheaf_core::hazard::Hazard;
use sheaf_core::mask::Mask;
use sheaf_oracle::{Action, History, HistoryConfig, arb_history, interpret, reference_hazards};

use support::{base_mask, bases, replay, sheet_at, toggle};

#[derive(Clone, Debug)]
struct Plan {
    old_base: u16,
    new_base: u16,
    old_toggles: Vec<u16>,
    new_toggles: Vec<u16>,
}

fn arb_plan() -> impl Strategy<Value = Plan> {
    (
        0u16..=511,
        0u16..=511,
        prop::collection::vec(0u16..=511, 0..=4),
        prop::collection::vec(0u16..=511, 0..=4),
    )
        .prop_map(|(old_base, new_base, old_toggles, new_toggles)| Plan {
            old_base,
            new_base,
            old_toggles,
            new_toggles,
        })
}

impl Plan {
    fn build(&self, history: &History, bases: &[Mask]) -> (Mask, Mask) {
        let mut old = base_mask(bases, self.old_base);
        let mut new = base_mask(bases, self.new_base);
        for &index in &self.old_toggles {
            if let Some(sheet) = sheet_at(history, index) {
                old = toggle(&old, sheet.id);
            }
        }
        for &index in &self.new_toggles {
            if let Some(sheet) = sheet_at(history, index) {
                new = toggle(&new, sheet.id);
            }
        }
        (old, new)
    }
}

fn check(history: &History, plan: &Plan) -> Result<(), TestCaseError> {
    let bases = bases(history);
    let (old, new) = plan.build(history, &bases);
    let fixture = replay(history);
    let doc = history.doc().expect("generated histories replay");
    for opts in support::both_options() {
        let actual: BTreeSet<Hazard> = detect_text(&fixture.dag, &fixture.tree, &old, &new, opts)
            .expect("the tree replays every generated Sheet")
            .into_iter()
            .collect();
        let expected = reference_hazards(&doc, &history.sheets, &old, &new, opts);
        prop_assert_eq!(
            &actual,
            &expected,
            "transition {:?} -> {:?} under {:?}",
            &old,
            &new,
            opts
        );
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    })]

    #[test]
    fn detector_matches_oracle(
        history in arb_history(HistoryConfig::default()),
        plan in arb_plan(),
    ) {
        check(&history, &plan)?;
    }
}

/// Hand-written histories that deterministically exercise concurrent edits,
/// post-undo redo, stale writes, and newline-sensitive gaps.
fn seed_corpus() -> Vec<Vec<Action>> {
    let text = |value: &str| value.to_string();
    vec![
        // Import plus two concurrent replacements (`x = 1` -> `2` / `3`).
        vec![
            Action::WholeText {
                view: 0,
                text: text("x = 1\n"),
            },
            Action::SpawnView { from: 0 },
            Action::Replace {
                view: 0,
                pos: 4,
                len: 1,
                text: text("2"),
            },
            Action::Replace {
                view: 1,
                pos: 4,
                len: 1,
                text: text("3"),
            },
        ],
        // `100` -> `500` in one view while the other writes `200`, then a
        // post-undo edit and a redo.
        vec![
            Action::WholeText {
                view: 0,
                text: text("100"),
            },
            Action::SpawnView { from: 0 },
            Action::Replace {
                view: 0,
                pos: 0,
                len: 3,
                text: text("500"),
            },
            Action::Replace {
                view: 1,
                pos: 0,
                len: 3,
                text: text("200"),
            },
            Action::Toggle { view: 0, sheet: 1 },
            Action::Replace {
                view: 0,
                pos: 0,
                len: 0,
                text: text("!"),
            },
        ],
        // Multi-line edit with deletions, inserts, and a stale write.
        vec![
            Action::WholeText {
                view: 0,
                text: text("fn add(x) {\n    x + 1\n}\n"),
            },
            Action::SpawnView { from: 0 },
            Action::Insert {
                view: 0,
                pos: 9,
                text: text("\n    let y = 2;\n"),
            },
            Action::Delete {
                view: 1,
                pos: 3,
                len: 5,
            },
            Action::StaleWrite {
                view: 0,
                back: 1,
                pos: 0,
                len: 0,
                text: text("// stale\n"),
            },
            Action::Toggle { view: 0, sheet: 0 },
            Action::Toggle { view: 0, sheet: 1 },
            Action::WholeText {
                view: 1,
                text: text("a\nb\nc\n"),
            },
        ],
    ]
}

/// A deterministic corpus of plans, including every base pair of the small
/// seed histories and explicit mixed toggles.
fn seed_plans() -> Vec<Plan> {
    let mut plans = Vec::new();
    for old_base in 0u16..6 {
        for new_base in 0u16..6 {
            plans.push(Plan {
                old_base,
                new_base,
                old_toggles: Vec::new(),
                new_toggles: Vec::new(),
            });
        }
    }
    for (old_toggles, new_toggles) in [
        (vec![0], vec![]),
        (vec![], vec![0]),
        (vec![1, 3], vec![2]),
        (vec![0, 2, 4], vec![5]),
    ] {
        plans.push(Plan {
            old_base: 0,
            new_base: 1,
            old_toggles,
            new_toggles,
        });
    }
    plans
}

#[test]
fn detector_matches_oracle_on_seed_corpus() {
    for actions in seed_corpus() {
        let history = interpret(&HistoryConfig::default(), &actions);
        for plan in seed_plans() {
            check(&history, &plan).expect("seed transitions must match the oracle");
        }
    }
}
