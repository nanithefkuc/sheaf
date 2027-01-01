//! Generator sanity: every generated Sheet must be valid against its parents'
//! projection, and the reference replay must project it as authored (§10.1
//! #1/#10 inputs).

use std::collections::BTreeMap;

use proptest::prelude::*;
use sheaf_core::blob::BlobSource;
use sheaf_core::hazard::{Hazard, HazardOptions};
use sheaf_core::ids::ViewId;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, SheetFlags, SheetPayload};
use sheaf_oracle::OracleError;
use sheaf_oracle::hazards::reference_hazards;
use sheaf_oracle::{Action, History, HistoryConfig, arb_history, interpret};

fn test_config() -> HistoryConfig {
    HistoryConfig {
        max_actions: 24,
        views: 2,
        max_text_bytes: 8,
        max_delete_bytes: 8,
    }
}

/// Applies sequential `PosOp`s with the same validity rules as §3.3.
fn apply_ops(projection: &mut Vec<u8>, ops: &[PosOp]) -> Result<(), String> {
    for (index, op) in ops.iter().enumerate() {
        let text = std::str::from_utf8(projection)
            .map_err(|_| format!("op {index}: projection is not valid UTF-8"))?;
        match op {
            PosOp::Insert { byte_pos, bytes } => {
                if *byte_pos > projection.len() {
                    return Err(format!(
                        "op {index}: insert at {byte_pos} past length {}",
                        projection.len()
                    ));
                }
                if !text.is_char_boundary(*byte_pos) {
                    return Err(format!("op {index}: insert at non-boundary {byte_pos}"));
                }
                std::str::from_utf8(bytes)
                    .map_err(|_| format!("op {index}: inserted bytes are not UTF-8"))?;
                projection.splice(*byte_pos..*byte_pos, bytes.iter().copied());
            }
            PosOp::Delete { byte_pos, byte_len } => {
                let end = byte_pos
                    .checked_add(*byte_len)
                    .ok_or_else(|| format!("op {index}: delete range overflows"))?;
                if end > projection.len() {
                    return Err(format!(
                        "op {index}: delete [{byte_pos}, {end}) past length {}",
                        projection.len()
                    ));
                }
                if !text.is_char_boundary(*byte_pos) || !text.is_char_boundary(end) {
                    return Err(format!(
                        "op {index}: delete [{byte_pos}, {end}) is not on char boundaries"
                    ));
                }
                projection.drain(*byte_pos..end);
            }
        }
        std::str::from_utf8(projection)
            .map_err(|_| format!("op {index}: projection became invalid UTF-8"))?;
    }
    Ok(())
}

/// The expected bytes after applying `sheet` on top of its parents.
fn authored_projection(history: &History, sheet: &sheaf_core::sheet::Sheet) -> Vec<u8> {
    let doc = history.doc().unwrap();
    let parents = doc.project(&sheet.parents);
    match &sheet.payload {
        SheetPayload::TextOps(ops) => {
            let mut edited = parents;
            apply_ops(&mut edited, ops).expect("generated ops are valid");
            edited
        }
        SheetPayload::Whole {
            blob,
            kind: ContentKind::Text,
            ..
        } => history.blobs.blob(blob).unwrap().into_owned(),
        _ => parents,
    }
}

#[test]
fn basic_edits_are_interpreted_deterministically() {
    let config = test_config();
    let actions = [
        Action::WholeText {
            view: 0,
            text: "abc".into(),
        },
        Action::Delete {
            view: 0,
            pos: 1,
            len: 1,
        },
        Action::Insert {
            view: 0,
            pos: 1,
            text: "X".into(),
        },
        Action::Replace {
            view: 0,
            pos: 1,
            len: 1,
            text: "Y".into(),
        },
    ];
    let history = interpret(&config, &actions);
    assert_eq!(history.file, sheaf_oracle::DEFAULT_FILE);
    assert_eq!(
        history
            .sheets
            .iter()
            .map(|sheet| sheet.id)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(history.project(0).unwrap(), b"aYc");

    // Interpretation is a pure function of the actions.
    let again = interpret(&config, &actions);
    assert_eq!(
        again
            .sheets
            .iter()
            .map(|sheet| sheet.id)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(again.project(0).unwrap(), b"aYc");
}

#[test]
fn positions_are_clamped_and_snapped_to_char_boundaries() {
    let config = test_config();
    let actions = [
        Action::WholeText {
            view: 0,
            text: "aé\n".into(),
        },
        // Byte 2 is inside 'é', so the insert snaps back to byte 1.
        Action::Insert {
            view: 0,
            pos: 2,
            text: "Z".into(),
        },
        // The delete is clamped to the projection and stops on a boundary.
        Action::Delete {
            view: 0,
            pos: 4,
            len: 100,
        },
        // A one-byte delete inside 'é' snaps to zero bytes; only "E" inserts.
        Action::Replace {
            view: 0,
            pos: 2,
            len: 1,
            text: "E".into(),
        },
    ];
    let history = interpret(&config, &actions);
    assert_eq!(history.sheets.len(), 4);
    assert_eq!(history.project(0).unwrap(), "aZEé".as_bytes());
}

#[test]
fn spawn_view_copies_masks_and_edits_are_independent() {
    let config = test_config();
    let actions = [
        Action::WholeText {
            view: 0,
            text: "abc".into(),
        },
        Action::SpawnView { from: 0 },
        Action::Insert {
            view: 1,
            pos: 3,
            text: "!".into(),
        },
    ];
    let history = interpret(&config, &actions);
    assert_eq!(history.views.len(), 2);
    assert_eq!(history.project(0).unwrap(), b"abc");
    assert_eq!(history.project(1).unwrap(), b"abc!");
    assert_eq!(history.views[&0], [1u64].into_iter().collect::<Mask>());
    assert_eq!(history.views[&1], [1u64, 3].into_iter().collect::<Mask>());
    assert_eq!(
        history.sheet(3).unwrap().parents,
        [1u64].into_iter().collect()
    );
    assert!(history.sheet(99).is_none());
}

#[test]
fn spawn_view_respects_the_view_limit() {
    let config = HistoryConfig {
        views: 1,
        ..test_config()
    };
    let history = interpret(
        &config,
        &[
            Action::WholeText {
                view: 0,
                text: "abc".into(),
            },
            Action::SpawnView { from: 0 },
        ],
    );
    assert_eq!(history.views.len(), 1);
}

#[test]
fn toggles_undo_and_redo_a_sheet() {
    let config = test_config();
    let actions = [
        Action::WholeText {
            view: 0,
            text: "abc".into(),
        },
        Action::Insert {
            view: 0,
            pos: 3,
            text: "X".into(),
        },
        // Candidates are {1, 2}; hint 1 selects sheet 2 (the insert).
        Action::Toggle { view: 0, sheet: 1 },
        Action::Toggle { view: 0, sheet: 1 },
    ];
    let history = interpret(&config, &actions);
    assert_eq!(history.sheets.len(), 2);
    assert_eq!(history.project(0).unwrap(), b"abcX");

    let recorded: Vec<Vec<u64>> = history
        .live_masks
        .iter()
        .filter(|(_, view, _)| *view == 0)
        .map(|(_, _, mask)| mask.iter().collect())
        .collect();
    assert_eq!(
        recorded,
        vec![vec![], vec![1], vec![1, 2], vec![1], vec![1, 2]]
    );
}

#[test]
fn stale_write_uses_an_older_mask_and_merges() {
    let config = test_config();
    let actions = [
        Action::WholeText {
            view: 0,
            text: "abc".into(),
        },
        Action::Insert {
            view: 0,
            pos: 3,
            text: "d".into(),
        },
        // Older masks for view 0 are [{}, {1}, {1, 2}]; back = 1 picks {1}.
        Action::StaleWrite {
            view: 0,
            back: 1,
            pos: 0,
            len: 0,
            text: "Z".into(),
        },
    ];
    let history = interpret(&config, &actions);
    let stale = &history.sheets[2];
    assert_eq!(stale.parents, [1u64].into_iter().collect::<Mask>());
    assert!(stale.flags.contains(SheetFlags::STALE_WRITE));
    assert_eq!(stale.stale_base, Some([1u64].into_iter().collect()));
    assert_eq!(history.project(0).unwrap(), b"Zabcd");
    assert_eq!(
        history.live_masks.last().unwrap().2,
        [1u64, 2, 3].into_iter().collect::<Mask>()
    );
}

#[test]
fn non_text_payloads_leave_the_fugue_tree_alone() {
    let config = test_config();
    let actions = [
        Action::WholeText {
            view: 0,
            text: "abc".into(),
        },
        Action::WholeBinary {
            view: 0,
            bytes: vec![0, 1, 0xff],
        },
        Action::Meta {
            view: 0,
            mode: 0o755,
        },
    ];
    let history = interpret(&config, &actions);
    assert_eq!(history.sheets.len(), 3);
    assert!(matches!(
        history.sheets[1].payload,
        SheetPayload::Whole {
            kind: ContentKind::Binary,
            ..
        }
    ));
    assert!(matches!(
        history.sheets[2].payload,
        SheetPayload::Meta { mode: 0o755 }
    ));
    assert_eq!(history.project(0).unwrap(), b"abc");
    assert_eq!(history.doc().unwrap().item_count(), 3);
}

#[test]
fn max_actions_truncates_the_interpreted_history() {
    let config = HistoryConfig {
        max_actions: 2,
        ..test_config()
    };
    let history = interpret(
        &config,
        &[
            Action::WholeText {
                view: 0,
                text: "a".into(),
            },
            Action::Insert {
                view: 0,
                pos: 1,
                text: "b".into(),
            },
            Action::Insert {
                view: 0,
                pos: 2,
                text: "c".into(),
            },
        ],
    );
    assert_eq!(history.sheets.len(), 2);
    assert_eq!(history.project(0).unwrap(), b"ab");
}

#[test]
fn default_config_is_usable() {
    let config = HistoryConfig::default();
    assert!(config.views >= 1);
    let history = interpret(
        &config,
        &[Action::WholeText {
            view: 0,
            text: "hi".into(),
        }],
    );
    assert_eq!(history.project(0).unwrap(), b"hi");
}

#[test]
fn empty_history_projects_the_empty_mask() {
    let history = interpret(&test_config(), &[]);
    assert!(history.sheets.is_empty());
    assert_eq!(history.project(0).unwrap(), b"");
    assert!(matches!(
        history.project(7),
        Err(OracleError::UnknownView(7))
    ));
    assert_eq!(history.live_masks, vec![(0, 0, Mask::new())]);
}

#[test]
fn generated_authored_projections_match_their_parents() {
    // One deterministic generated history, checked sheet by sheet.
    let config = test_config();
    let actions = [
        Action::WholeText {
            view: 0,
            text: "one\n".into(),
        },
        Action::Insert {
            view: 0,
            pos: 100,
            text: "two\n".into(),
        },
        Action::Replace {
            view: 0,
            pos: 1,
            len: 100,
            text: "X".into(),
        },
        Action::SpawnView { from: 0 },
        Action::Insert {
            view: 1,
            pos: 0,
            text: "é".into(),
        },
        Action::StaleWrite {
            view: 1,
            back: 2,
            pos: 0,
            len: 3,
            text: "Q".into(),
        },
    ];
    let history = interpret(&config, &actions);
    for sheet in &history.sheets {
        let doc = history.doc().unwrap();
        let mut mask = sheet.parents.clone();
        mask.insert(sheet.id);
        assert_eq!(
            doc.project(&mask),
            authored_projection(&history, sheet),
            "sheet {} does not project as authored",
            sheet.id
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 96, ..ProptestConfig::default() })]

    #[test]
    fn single_actions_are_valid(action in sheaf_oracle::arb_action()) {
        let history = interpret(&test_config(), &[action]);
        history.doc().unwrap();
        if let Some(sheet) = history.sheets.first() {
            // The first action of a non-empty history is Lsn 1.
            prop_assert_eq!(sheet.id, 1);
        }
    }

    #[test]
    fn generated_sheets_are_valid_against_their_parents(history in arb_history(test_config())) {
        let doc = history.doc().unwrap();
        let mut previous = 0u64;
        for sheet in &history.sheets {
            prop_assert!(sheet.id > previous, "ids must strictly increase");
            prop_assert_eq!(sheet.file_id, history.file);
            for parent in sheet.parents.iter() {
                prop_assert!(parent < sheet.id, "parent {} is not earlier than {}", parent, sheet.id);
            }
            let parents_projection = doc.project(&sheet.parents);
            let mut expected = parents_projection.clone();
            match &sheet.payload {
                SheetPayload::TextOps(ops) => {
                    // This checks bounds and UTF-8 char boundaries, i.e. that
                    // every op applies to its parents' projection.
                    apply_ops(&mut expected, ops)
                        .map_err(TestCaseError::fail)?;
                }
                SheetPayload::Whole { blob, kind: ContentKind::Text, .. } => {
                    expected = history.blobs.blob(blob).unwrap().into_owned();
                }
                _ => {}
            }
            let mut mask = sheet.parents.clone();
            mask.insert(sheet.id);
            prop_assert_eq!(doc.project(&mask), expected);
            previous = sheet.id;
        }
    }

    #[test]
    fn generated_live_masks_are_consistent(history in arb_history(test_config())) {
        let mut latest: BTreeMap<ViewId, &Mask> = BTreeMap::new();
        for (lsn, view, mask) in &history.live_masks {
            prop_assert!(history.views.contains_key(view));
            for id in mask.iter() {
                prop_assert!(id <= *lsn, "live mask at lsn {} names future sheet {}", lsn, id);
                prop_assert!(history.sheet(id).is_some(), "live mask names unknown sheet {}", id);
            }
            latest.insert(*view, mask);
        }
        prop_assert!(!history.views.is_empty());
        prop_assert!(history.views.len() <= test_config().views.max(1));
        for (view, mask) in &history.views {
            prop_assert_eq!(latest.get(view).copied(), Some(mask), "view {} has no live-mask record", view);
        }
    }

    #[test]
    fn random_live_mask_transitions_produce_well_formed_hazards(
        history in arb_history(test_config())
    ) {
        let doc = history.doc().unwrap();
        let mut previous: BTreeMap<ViewId, Mask> = BTreeMap::new();
        for (_, view, mask) in &history.live_masks {
            if let Some(old) = previous.insert(*view, mask.clone()) {
                let found = reference_hazards(
                    &doc,
                    &history.sheets,
                    &old,
                    mask,
                    HazardOptions::default(),
                );
                for hazard in found {
                    let lines = match &hazard {
                        Hazard::OrphanedEdit { lines, .. }
                        | Hazard::ResurrectionCollision { lines, .. }
                        | Hazard::ConcurrentOverlap { lines, .. } => *lines,
                        _ => unreachable!("text hazard oracle only produces text hazards"),
                    };
                    prop_assert!(lines.start >= 1 && lines.start <= lines.end);
                }
            }
        }
    }
}
