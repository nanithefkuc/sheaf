//! Shared fixtures for the §10.1 conformance tests.
#![allow(dead_code)]

use sheaf_core::dag::FileDag;
use sheaf_core::hazard::HazardOptions;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::Sheet;
use sheaf_core::tree::FugueTree;
use sheaf_oracle::History;

/// Both `HazardOptions` values; every detector test runs under each.
pub fn both_options() -> [HazardOptions; 2] {
    [
        HazardOptions {
            cross_line_boundary_safe: true,
        },
        HazardOptions {
            cross_line_boundary_safe: false,
        },
    ]
}

pub struct Replay {
    pub dag: FileDag,
    pub tree: FugueTree,
}

/// Builds the DAG and a hot tree replaying every generated Sheet.
pub fn replay(history: &History) -> Replay {
    let mut dag = FileDag::new(history.file);
    for sheet in &history.sheets {
        dag.insert(sheet.clone())
            .expect("generated Sheets form a valid DAG");
    }
    let all: Mask = history.sheets.iter().map(|sheet| sheet.id).collect();
    let tree =
        FugueTree::build(&dag, &all, &history.blobs).expect("the full history is causally closed");
    Replay { dag, tree }
}

/// Candidate transition masks: every historical live mask, every Sheet's
/// exact prepare version, and every prepare version advanced by its Sheet.
/// Together they cover undo, redo, cross-view states, and stale-write parents.
pub fn bases(history: &History) -> Vec<Mask> {
    let mut bases: Vec<Mask> = history
        .live_masks
        .iter()
        .map(|(_, _, mask)| mask.clone())
        .collect();
    for sheet in &history.sheets {
        bases.push(sheet.parents.clone());
        let mut with_self = sheet.parents.clone();
        with_self.insert(sheet.id);
        bases.push(with_self);
    }
    assert!(
        !bases.is_empty(),
        "every history records its initial live mask"
    );
    bases
}

pub fn base_mask(bases: &[Mask], index: u16) -> Mask {
    bases[index as usize % bases.len()].clone()
}

pub fn sheet_at(history: &History, index: u16) -> Option<&Sheet> {
    if history.sheets.is_empty() {
        return None;
    }
    Some(&history.sheets[index as usize % history.sheets.len()])
}

pub fn add(mask: &Mask, sheet: sheaf_core::ids::SheetId) -> Mask {
    let mut out = mask.clone();
    out.insert(sheet);
    out
}

pub fn toggle(mask: &Mask, sheet: sheaf_core::ids::SheetId) -> Mask {
    let mut out = mask.clone();
    if !out.remove(sheet) {
        out.insert(sheet);
    }
    out
}
