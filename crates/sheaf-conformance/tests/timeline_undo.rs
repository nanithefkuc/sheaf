//! §10.1 #2: undo/redo round-trip is bit-identical, fuzzed over the oracle's
//! generated histories. The exact-state shortcut makes the redo hazard-free.

use proptest::prelude::*;
use sheaf_core::blob::{MemBlobs, hash_bytes};
use sheaf_core::content::ResolveError;
use sheaf_core::ids::Lsn;
use sheaf_core::mask::Mask;
use sheaf_core::timeline::{PlanCtx, PlanError, Planned, Target, Timeline, TimelineError};
use sheaf_oracle::{History, HistoryConfig, arb_history};

/// Build a Timeline from an oracle history: every Sheet in id order, then the
/// View-0 mask history in Lsn order.
struct Loaded {
    tl: Timeline,
    blobs: MemBlobs,
}

fn timeline_from(history: &History) -> Loaded {
    let mut tl = Timeline::new();
    let blobs = history.blobs.clone();
    for sheet in &history.sheets {
        tl.apply_sheet(sheet.clone(), &blobs)
            .expect("generated Sheet replays");
    }
    let mut previous = Mask::new();
    for (lsn, view, mask) in &history.live_masks {
        if *view != 0 {
            continue;
        }
        let on: Vec<_> = mask.difference(&previous).iter().collect();
        let off: Vec<_> = previous.difference(mask).iter().collect();
        tl.apply_mask_transition(0, history.file, &on, &off, *lsn)
            .expect("generated mask transition replays");
        previous = mask.clone();
    }
    Loaded { tl, blobs }
}

fn next_lsn(history: &History) -> Lsn {
    let mut last = 0;
    if let Some(sheet) = history.sheets.last() {
        last = last.max(sheet.id);
    }
    if let Some((lsn, _, _)) = history.live_masks.last() {
        last = last.max(*lsn);
    }
    last + 1
}

/// The View's textual projection, or `None` when the mask defines no kind
/// (an empty mask or only `Meta` Sheets).
fn bytes(tl: &Timeline, file: u64, blobs: &MemBlobs) -> Option<Vec<u8>> {
    match tl.project(0, file, blobs) {
        Ok(Some(resolved)) => Some(resolved.bytes),
        Ok(None) => None,
        Err(TimelineError::Resolve(ResolveError::NoKindDefiningSheet)) => None,
        Err(error) => panic!("projection failed: {error}"),
    }
}

fn commit(tl: &mut Timeline, planned: Planned, blobs: &MemBlobs) -> Lsn {
    let mut next = planned.plan.id + 1;
    for sheet in &planned.sheets {
        next = next.max(sheet.id + 1);
    }
    for op in &planned.dirops {
        next = next.max(op.id + 1);
    }
    tl.commit_planned(planned, blobs).expect("plan commits");
    next
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    /// Undo one ON Sheet, redo it, and the bytes are bit-identical.
    #[test]
    fn undo_redo_round_trip_is_bit_identical(
        history in arb_history(HistoryConfig {
            max_actions: 32,
            views: 1,
            max_text_bytes: 16,
            max_delete_bytes: 8,
        }),
    ) {
        let Loaded { tl, blobs } = timeline_from(&history);
        let mask = history.views.get(&0).cloned().unwrap_or_default();
        if mask.is_empty() {
            return Ok(());
        }
        let Some(before) = bytes(&tl, history.file, &blobs) else {
            return Ok(());
        };

        let mut cursor = next_lsn(&history);
        for sheet in mask.iter().rev() {
            let undo_ctx = PlanCtx::new(cursor).with_blobs(&blobs);
            let undo = match tl.plan_undo(0, &Target::sheets([sheet]), &undo_ctx) {
                Ok(planned) => planned,
                // Hazards or an emptied live mask: not a round-trip case.
                Err(PlanError::Refused(_))
                | Err(PlanError::Timeline(_))
                | Err(PlanError::Compact(_))
                | Err(PlanError::Regenesis(_)) => continue,
                Err(PlanError::Observe(err)) => panic!("unexpected observe error: {err}"),
            };
            let mut work = tl.clone();
            cursor = commit(&mut work, undo, &blobs);

            // The undo changed the live mask (bytes may be unchanged for a
            // mode-only Sheet).
            let after_undo = bytes(&work, history.file, &blobs);
            let _ = after_undo;

            let redo_ctx = PlanCtx::new(cursor).with_blobs(&blobs);
            let redo = work
                .plan_redo(0, &Target::sheets([sheet]), &redo_ctx)
                .expect("redo to a historical mask takes the exact-state shortcut");
            let _ = commit(&mut work, redo, &blobs);
            let after_redo = bytes(&work, history.file, &blobs);
            prop_assert_eq!(after_redo.as_deref(), Some(before.as_slice()));
            prop_assert_eq!(work.mask(0, history.file).unwrap(), mask.clone());
            return Ok(());
        }
    }

    /// Undo a set of Sheets in sequence (each hazard-free when planned), then
    /// redo them in reverse order. Every intermediate redo targets a mask that
    /// really was live, so the round-trip returns exactly to the start.
    #[test]
    fn multi_sheet_undo_redo_restores_the_mask_and_bytes(
        history in arb_history(HistoryConfig {
            max_actions: 24,
            views: 1,
            max_text_bytes: 12,
            max_delete_bytes: 6,
        }),
        pick in prop::collection::vec(any::<bool>(), 0..24),
    ) {
        let Loaded { tl, blobs } = timeline_from(&history);
        let mask = history.views.get(&0).cloned().unwrap_or_default();
        if mask.is_empty() {
            return Ok(());
        }
        let Some(before) = bytes(&tl, history.file, &blobs) else {
            return Ok(());
        };
        let sheets: Vec<_> = mask.iter().collect();
        let mut work = tl.clone();
        let mut cursor = next_lsn(&history);
        let mut undone = Vec::new();
        for (index, sheet) in sheets.iter().enumerate() {
            if !pick.get(index).copied().unwrap_or(false) {
                continue;
            }
            let ctx = PlanCtx::new(cursor).with_blobs(&blobs);
            let undo = match work.plan_undo(0, &Target::sheets([*sheet]), &ctx) {
                Ok(planned) => planned,
                Err(_) => continue,
            };
            cursor = commit(&mut work, undo, &blobs);
            undone.push(*sheet);
        }
        for sheet in undone.iter().rev() {
            let ctx = PlanCtx::new(cursor).with_blobs(&blobs);
            let redo = work
                .plan_redo(0, &Target::sheets([*sheet]), &ctx)
                .expect("every redo target was live");
            cursor = commit(&mut work, redo, &blobs);
        }
        prop_assert_eq!(work.mask(0, history.file).unwrap(), mask);
        let after = bytes(&work, history.file, &blobs);
        prop_assert_eq!(after.as_deref(), Some(before.as_slice()));
        // The redo wrote exactly the old bytes back.
        prop_assert_eq!(
            after.as_ref().map(|bytes| hash_bytes(bytes)),
            Some(hash_bytes(&before))
        );
    }
}

#[test]
fn undoing_an_empty_hand_built_history_is_a_no_op() {
    // A deterministic smoke test: no machines, no orderings.
    let tl = Timeline::new();
    let planned = tl
        .plan_undo(0, &Target::sheets([]), &PlanCtx::new(1))
        .expect("an empty target is a no-op");
    assert!(planned.is_empty());
    assert_eq!(planned.plan.id, 1);
}
