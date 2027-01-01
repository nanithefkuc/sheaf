//! §10.1 #10 Fugue differential: `FugueTree` against the independent
//! byte-per-item `ReferenceDoc`.
//!
//! Compared on generated histories:
//! * the in-order byte/origin/deleter/run sequence,
//! * every insert run's write-time anchors and last byte, and
//! * the projection of every recorded live mask and every View's mask.

mod support;

use std::collections::BTreeMap;

use proptest::prelude::*;

use sheaf_core::blob::BlobSource;
use sheaf_core::ids::SheetId;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, SheetPayload};
use sheaf_core::tree::RunId;
use sheaf_oracle::{History, HistoryConfig, ReferenceDoc, arb_history};

/// Insert runs in replay order: a Sheet's non-empty inserts, ops in order
/// (the insert part of a `Whole{Text}` is `op_index` 0). `FugueTree` numbers
/// its runs in exactly this order.
fn expected_runs(history: &History) -> Vec<(SheetId, u32)> {
    let mut runs = Vec::new();
    for sheet in &history.sheets {
        match &sheet.payload {
            SheetPayload::TextOps(ops) => {
                for (index, op) in ops.iter().enumerate() {
                    if let PosOp::Insert { bytes, .. } = op {
                        if !bytes.is_empty() {
                            runs.push((sheet.id, index as u32));
                        }
                    }
                }
            }
            SheetPayload::Whole {
                blob,
                kind: ContentKind::Text,
                ..
            } => {
                let bytes = history
                    .blobs
                    .blob(blob)
                    .expect("generated Whole blobs are present");
                if !bytes.is_empty() {
                    runs.push((sheet.id, 0));
                }
            }
            SheetPayload::Whole { .. } | SheetPayload::Meta { .. } => {}
        }
    }
    runs
}

/// Anchors and last byte per oracle `(sheet, op_index)` run.
type OracleRun = (Option<(SheetId, u8)>, Option<(SheetId, u8)>, u8);

fn oracle_runs(doc: &ReferenceDoc) -> BTreeMap<(SheetId, u32), OracleRun> {
    let mut runs = BTreeMap::new();
    for item in doc.items() {
        runs.entry((item.run.sheet, item.run.op_index)).or_insert((
            item.left_anchor,
            item.right_anchor,
            item.run_last_byte,
        ));
    }
    runs
}

fn check(history: &History) -> Result<(), TestCaseError> {
    let fixture = support::replay(history);
    let doc = history.doc().expect("generated histories replay");
    let runs = expected_runs(history);
    let oracle = oracle_runs(&doc);

    prop_assert_eq!(fixture.tree.run_count(), runs.len());

    // In-order bytes: origin, op index, byte value, deleters, and run id.
    let mut tree_bytes = Vec::new();
    for span in fixture.tree.spans() {
        let (sheet, op_index) = runs[span.run.0 as usize];
        prop_assert_eq!(span.origin, sheet, "span origin matches its run's Sheet");
        for &byte in span.bytes {
            tree_bytes.push((span.origin, op_index, byte, span.deleters.to_vec()));
        }
    }
    let doc_bytes: Vec<_> = doc
        .items()
        .map(|item| {
            (
                item.origin,
                item.run.op_index,
                item.byte,
                item.deleters.clone(),
            )
        })
        .collect();
    prop_assert_eq!(tree_bytes, doc_bytes);

    // Write-time anchors are per run, shared by all of its bytes.
    for (index, &(sheet, op_index)) in runs.iter().enumerate() {
        let info = fixture
            .tree
            .run(RunId(index as u32))
            .expect("run ids are dense and in replay order");
        let &(left, right, last) = oracle
            .get(&(sheet, op_index))
            .expect("every tree run was inserted by a Sheet");
        prop_assert_eq!(info.sheet, sheet);
        prop_assert_eq!(info.left, left);
        prop_assert_eq!(info.right, right);
        prop_assert_eq!(info.last_byte, Some(last));
    }

    // Every projection the history ever observed.
    for (_, _, mask) in &history.live_masks {
        prop_assert_eq!(fixture.tree.project(mask), doc.project(mask));
    }
    for mask in history.views.values() {
        prop_assert_eq!(fixture.tree.project(mask), doc.project(mask));
    }
    let empty = Mask::new();
    prop_assert_eq!(fixture.tree.project(&empty), doc.project(&empty));
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    })]

    #[test]
    fn fugue_tree_matches_reference_doc(history in arb_history(HistoryConfig::default())) {
        check(&history)?;
    }
}
