//! §10.1 #5 (oracle side): rewinding to a logged Lsn reproduces the mask and
//! the oracle's projection exactly, even after interleaved undos.

use proptest::prelude::*;
use sheaf_core::blob::MemBlobs;
use sheaf_core::content::ResolveError;
use sheaf_core::ids::Lsn;
use sheaf_core::mask::Mask;
use sheaf_core::timeline::{PlanCtx, Planned, Target, Timeline, TimelineError};
use sheaf_oracle::{History, HistoryConfig, arb_history};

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

    #[test]
    fn rewind_reproduces_the_mask_and_the_oracle_projection(
        history in arb_history(HistoryConfig {
            max_actions: 32,
            views: 1,
            max_text_bytes: 16,
            max_delete_bytes: 8,
        }),
        pick in 0usize..64,
        undo_pick in prop::collection::vec(any::<bool>(), 0..24),
    ) {
        let doc = history.doc().expect("generated history replays");
        let entries: Vec<(Lsn, Mask)> = history
            .live_masks
            .iter()
            .filter(|(_, view, _)| *view == 0)
            .map(|(lsn, _, mask)| (*lsn, mask.clone()))
            .collect();
        if entries.is_empty() {
            return Ok(());
        }

        // Interleave an undo of a random subset of the final ON Sheets.
        let Loaded { tl: mut work, blobs } = timeline_from(&history);
        let mut cursor = next_lsn(&history);
        let initial = history.views.get(&0).cloned().unwrap_or_default();
        for (index, sheet) in initial.iter().enumerate() {
            if !undo_pick.get(index).copied().unwrap_or(false) {
                continue;
            }
            let ctx = PlanCtx::new(cursor).with_blobs(&blobs);
            if let Ok(undo) = work.plan_undo(0, &Target::sheets([sheet]), &ctx) {
                cursor = commit(&mut work, undo, &blobs);
            }
        }

        let (lsn, mask) = &entries[pick % entries.len()];
        let ctx = PlanCtx::new(cursor).with_blobs(&blobs);
        let planned = work
            .plan_rewind(0, *lsn, &ctx)
            .expect("an exact historical state is hazard-free");
        prop_assert!(planned.sheets.is_empty());
        prop_assert!(planned.dirops.is_empty());
        {
            let current = work.mask(0, history.file).unwrap();
            let off = current.difference(mask).len() as usize;
            let on = mask.difference(&current).len() as usize;
            let expected: Vec<(usize, usize)> = if off == 0 && on == 0 {
                Vec::new()
            } else {
                vec![(off, on)]
            };
            let actual: Vec<(usize, usize)> = planned
                .plan
                .files
                .iter()
                .map(|plan| (plan.off.len(), plan.on.len()))
                .collect();
            prop_assert_eq!(actual, expected);
        }

        let mut after = work.clone();
        commit(&mut after, planned, &blobs);
        prop_assert_eq!(after.mask(0, history.file).unwrap(), mask.clone());
        let expected = doc.project(mask);
        // Compare the tree projection: `Timeline::project` returns a binary
        // blob for a non-text effective kind, while the reference document
        // always projects the tree.
        let tree_bytes = after
            .with_file_tree(history.file, &blobs, |tree| tree.project(mask))
            .unwrap()
            .unwrap_or_default();
        prop_assert_eq!(tree_bytes, expected);
        // The mask is the whole input to projection, so `project` must agree
        // with the tree whenever the effective kind is text.
        match after.project(0, history.file, &blobs) {
            Ok(Some(resolved)) => {
                prop_assert!(matches!(
                    resolved.kind,
                    sheaf_core::sheet::ContentKind::Text
                        | sheaf_core::sheet::ContentKind::TextLww
                        | sheaf_core::sheet::ContentKind::Binary
                        | sheaf_core::sheet::ContentKind::Symlink
                ));
            }
            Ok(None) => prop_assert!(mask.is_empty()),
            Err(TimelineError::Resolve(ResolveError::NoKindDefiningSheet)) => {}
            Err(error) => {
                return Err(TestCaseError::fail(format!("projection failed: {error}")));
            }
        }
    }
}

#[test]
fn rewind_to_genesis_empties_the_mask() {
    let history = sheaf_oracle::interpret(
        &HistoryConfig::default(),
        &[sheaf_oracle::Action::WholeText {
            view: 0,
            text: "hello\n".to_string(),
        }],
    );
    let Loaded { mut tl, blobs } = timeline_from(&history);
    let planned = tl
        .plan_rewind(0, 0, &PlanCtx::new(next_lsn(&history)).with_blobs(&blobs))
        .expect("rewind to genesis");
    commit(&mut tl, planned, &blobs);
    assert!(tl.mask(0, history.file).unwrap().is_empty());
    assert!(tl.project(0, history.file, &blobs).unwrap().is_none());
}
