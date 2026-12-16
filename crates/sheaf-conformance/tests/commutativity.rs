//! §10.1 #3 Commutativity: two hazard-free transitions whose `Δ` sets touch
//! disjoint gaps may be applied in either order; the final bytes are equal and
//! every intermediate transition stays hazard-free.
//!
//! "Disjoint gaps" is exercised structurally: a pair qualifies only when each
//! single transition and each second step (from the other state) is
//! hazard-free. A pair that shared a gap with concurrent contributors would
//! fire `ConcurrentOverlap` on the second step.

mod support;

use proptest::prelude::*;

use sheaf_core::detect::detect_text;
use sheaf_core::hazard::HazardOptions;
use sheaf_core::mask::Mask;
use sheaf_oracle::{Action, HistoryConfig, arb_history, interpret};

use support::{add, base_mask, bases, replay, sheet_at};

fn hazard_free(fixture: &support::Replay, old: &Mask, new: &Mask) -> bool {
    detect_text(
        &fixture.dag,
        &fixture.tree,
        old,
        new,
        HazardOptions::default(),
    )
    .expect("the tree replays every generated Sheet")
    .is_empty()
}

/// Both orderings of the two additions, plus the assertion that every
/// intermediate transition is hazard-free.
fn assert_commutes(
    fixture: &support::Replay,
    base: &Mask,
    a: sheaf_core::ids::SheetId,
    b: sheaf_core::ids::SheetId,
) -> Result<(), TestCaseError> {
    let after_a = add(base, a);
    let after_b = add(base, b);
    let both = add(&after_a, b);

    prop_assert!(hazard_free(fixture, base, &after_a));
    prop_assert!(hazard_free(fixture, base, &after_b));
    prop_assert!(hazard_free(fixture, &after_a, &both));
    prop_assert!(hazard_free(fixture, &after_b, &both));

    let forward = add(&after_a, b);
    let reverse = add(&after_b, a);
    prop_assert_eq!(
        fixture.tree.project(&forward),
        fixture.tree.project(&reverse)
    );
    prop_assert_eq!(fixture.tree.project(&forward), fixture.tree.project(&both));
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    })]

    #[test]
    fn hazard_free_toggles_on_disjoint_gaps_commute(
        history in arb_history(HistoryConfig::default()),
        base in 0u16..=511,
        first in 0u16..=511,
        second in 0u16..=511,
    ) {
        let bases = bases(&history);
        let base_mask = base_mask(&bases, base);
        let (Some(a), Some(b)) = (sheet_at(&history, first), sheet_at(&history, second)) else {
            return Ok(());
        };
        if a.id == b.id || base_mask.contains(a.id) || base_mask.contains(b.id) {
            return Ok(());
        }
        let fixture = replay(&history);
        let after_a = add(&base_mask, a.id);
        let after_b = add(&base_mask, b.id);
        let both = add(&after_a, b.id);
        // Qualify only when both orders' transitions are hazard-free.
        if !hazard_free(&fixture, &base_mask, &after_a)
            || !hazard_free(&fixture, &base_mask, &after_b)
            || !hazard_free(&fixture, &after_a, &both)
            || !hazard_free(&fixture, &after_b, &both)
        {
            return Ok(());
        }
        assert_commutes(&fixture, &base_mask, a.id, b.id)?;
    }
}

/// Deterministic non-vacuous case: two concurrent inserts on separate lines
/// of an imported document. Each transition is hazard-free, so both orders
/// must give the same bytes.
#[test]
fn concurrent_inserts_on_separate_lines_commute() {
    let history = interpret(
        &HistoryConfig::default(),
        &[
            Action::WholeText {
                view: 0,
                text: "a\nb\n".to_string(),
            },
            Action::SpawnView { from: 0 },
            Action::Insert {
                view: 0,
                pos: 1,
                text: "X".to_string(),
            },
            Action::Insert {
                view: 1,
                pos: 3,
                text: "Y".to_string(),
            },
        ],
    );
    let import = history.sheets[0].id;
    let x = history.sheets[1].id;
    let y = history.sheets[2].id;
    let base: Mask = [import].into_iter().collect();
    let fixture = replay(&history);

    assert_commutes(&fixture, &base, x, y).expect("separate lines commute");
    let both = add(&add(&base, x), y);
    assert_eq!(fixture.tree.project(&both), b"aX\nbY\n");
}
