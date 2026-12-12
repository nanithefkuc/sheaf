//! §10.1 #14: accepted dir-mask transitions leave every FileId with one
//! unbroken ON DirOp chain and unique live paths; rejected ones report the
//! matching `PathDependency` / `PathCollision` hazard.

use std::collections::{BTreeMap, BTreeSet};

use proptest::prelude::*;
use sheaf_core::dirop::{DirOp, DirOpKind, EntryKind, RelPath};
use sheaf_core::hazard::Hazard;
use sheaf_core::ids::{DirOpId, FileId};
use sheaf_core::mask::Mask;
use sheaf_core::pathmap::{DirLog, cascade_off, check_transition};

const PATHS: [&str; 8] = ["a", "b", "c", "d", "dir/x", "dir/y", "dir/z", "dir"];

fn p(index: u8) -> RelPath {
    RelPath::new(PATHS[index as usize % PATHS.len()]).expect("fixed path is valid")
}

/// One generated DirOp before its WAL id is assigned.
#[derive(Clone, Debug)]
struct RawOp {
    parent: Option<usize>,
    kind: u8,
    path: u8,
    to: u8,
    dir: bool,
}

/// A generated store plus one `old -> new` transition and a volatile set.
#[derive(Debug)]
struct Case {
    log: DirLog,
    file_ids: Vec<FileId>,
    old: Mask,
    new: Mask,
    occupied: BTreeSet<RelPath>,
    off: Vec<DirOpId>,
}

fn gen_file() -> impl Strategy<Value = Vec<RawOp>> {
    (1usize..=5).prop_flat_map(|len| {
        (
            prop::collection::vec(0usize..len, len),
            prop::collection::vec(0u8..3, len),
            prop::collection::vec(0u8..8, len),
            prop::collection::vec(0u8..8, len),
            prop::collection::vec(any::<bool>(), len),
        )
            .prop_map(move |(parents, kinds, paths, tos, dirs)| {
                (0..len)
                    .map(|i| RawOp {
                        parent: if i == 0 { None } else { Some(parents[i] % i) },
                        kind: kinds[i],
                        path: paths[i],
                        to: tos[i],
                        dir: dirs[i],
                    })
                    .collect()
            })
    })
}

fn arb_case() -> impl Strategy<Value = Case> {
    (
        prop::collection::vec(gen_file(), 2..=3),
        prop::collection::vec(any::<u8>(), 64),
        prop::collection::vec(any::<u8>(), 64),
        prop::collection::vec(any::<bool>(), PATHS.len()),
        prop::collection::vec(any::<bool>(), 16),
    )
        .prop_map(|(files, choices, toggles, occupied, off)| {
            make_case(files, choices, toggles, occupied, off)
        })
}

fn make_case(
    files: Vec<Vec<RawOp>>,
    choices: Vec<u8>,
    toggles: Vec<u8>,
    occupied_bits: Vec<bool>,
    off_bits: Vec<bool>,
) -> Case {
    let mut log = DirLog::new();
    let mut file_ids = Vec::new();
    let mut ops_per_file: Vec<Vec<DirOpId>> = Vec::new();
    let mut all_ids = Vec::new();
    let mut next_id: DirOpId = 1;

    for (file_index, raw_ops) in files.iter().enumerate() {
        let file = file_index as FileId + 1;
        file_ids.push(file);
        let mut node_paths: Vec<Option<RelPath>> = Vec::new();
        let mut ids = Vec::new();
        for (index, raw) in raw_ops.iter().enumerate() {
            let parent = raw.parent.map(|parent| ids[parent]);
            let parent_path = raw.parent.and_then(|parent| node_paths[parent].clone());
            let entry = if raw.dir {
                EntryKind::Dir
            } else {
                EntryKind::File
            };
            let (parent, kind) = if index == 0 {
                (
                    None,
                    DirOpKind::Link {
                        path: p(raw.path),
                        entry,
                    },
                )
            } else {
                match raw.kind {
                    0 => (
                        parent,
                        DirOpKind::Link {
                            path: p(raw.path),
                            entry,
                        },
                    ),
                    1 => (parent, DirOpKind::Unlink),
                    _ => match parent_path {
                        Some(from) => (
                            parent,
                            DirOpKind::Move {
                                from,
                                to: p(raw.to),
                            },
                        ),
                        // A Move cannot follow an Unlink; use a Link instead.
                        None => (
                            parent,
                            DirOpKind::Link {
                                path: p(raw.to),
                                entry,
                            },
                        ),
                    },
                }
            };
            let dir_op = DirOp {
                id: next_id,
                file_id: file,
                parent,
                kind,
            };
            let resulting = match &dir_op.kind {
                DirOpKind::Link { path, .. } => Some(path.clone()),
                DirOpKind::Move { to, .. } => Some(to.clone()),
                DirOpKind::Unlink => None,
            };
            log.append(dir_op)
                .expect("generated DirOps are structurally valid");
            node_paths.push(resulting);
            ids.push(next_id);
            all_ids.push(next_id);
            next_id += 1;
        }
        ops_per_file.push(ids);
    }

    // `old` is a root-to-node chain per file, hence structurally valid.
    let mut old = Mask::new();
    let mut choice_index = 0;
    for (file_index, ids) in ops_per_file.iter().enumerate() {
        let mut children = vec![Vec::new(); ids.len()];
        for (index, raw) in files[file_index].iter().enumerate() {
            if let Some(parent) = raw.parent {
                children[parent].push(index);
            }
        }
        let mut current = 0;
        loop {
            old.insert(ids[current]);
            if children[current].is_empty() {
                break;
            }
            let choice = choices[choice_index % choices.len()];
            choice_index += 1;
            if choice % 3 == 0 {
                break;
            }
            current = children[current][choice as usize % children[current].len()];
        }
    }

    // Arbitrary toggles make `new` anything from empty to the full history.
    let mut new = old.clone();
    for (index, &id) in all_ids.iter().enumerate() {
        if toggles[index % toggles.len()] >= 128 {
            new.insert(id);
        } else {
            new.remove(id);
        }
    }

    let occupied = PATHS
        .iter()
        .enumerate()
        .filter(|(index, _)| occupied_bits[*index % occupied_bits.len()])
        .map(|(_, path)| RelPath::new(*path).expect("fixed path is valid"))
        .collect();
    let off = all_ids
        .iter()
        .enumerate()
        .filter(|(index, _)| off_bits[*index % off_bits.len()])
        .map(|(_, &id)| id)
        .collect();

    Case {
        log,
        file_ids,
        old,
        new,
        occupied,
        off,
    }
}

#[derive(Default)]
struct RefState {
    /// Live `(FileId, path, entry kind)`, only for files with one unbroken ON
    /// chain.
    live: Vec<(FileId, RelPath, EntryKind)>,
    /// Files whose ON DirOps are not one unbroken chain.
    broken: Vec<FileId>,
}

/// Independent oracle for the chain rule and the live path (§3.7), written
/// from the definitions rather than from `DirLog`.
fn reference(log: &DirLog, mask: &Mask, files: &[FileId]) -> RefState {
    let mut state = RefState::default();
    for &file in files {
        let on: Vec<&DirOp> = log
            .ops_for(file)
            .iter()
            .filter(|op| mask.contains(op.id))
            .collect();
        if on.is_empty() {
            continue;
        }
        let mut roots = 0;
        let mut parent_off = false;
        let mut children: BTreeMap<DirOpId, usize> = BTreeMap::new();
        for op in &on {
            match op.parent {
                None => roots += 1,
                Some(parent) => {
                    if mask.contains(parent) {
                        *children.entry(parent).or_default() += 1;
                    } else {
                        parent_off = true;
                    }
                }
            }
        }
        let heads = on
            .iter()
            .filter(|op| !children.contains_key(&op.id))
            .count();
        if roots != 1 || parent_off || heads != 1 {
            state.broken.push(file);
            continue;
        }
        let head = on.iter().max_by_key(|op| op.id).expect("`on` is non-empty");
        let mut entry = None;
        for op in &on {
            if let DirOpKind::Link { entry: kind, .. } = &op.kind {
                entry = Some(*kind);
            }
        }
        if let Some(path) = resulting_path(head) {
            state.live.push((
                file,
                path.clone(),
                entry.expect("a rooted chain starts with a Link"),
            ));
        }
    }
    state
}

fn resulting_path(op: &DirOp) -> Option<&RelPath> {
    match &op.kind {
        DirOpKind::Link { path, .. } => Some(path),
        DirOpKind::Move { to, .. } => Some(to),
        DirOpKind::Unlink => None,
    }
}

fn live_paths(state: &RefState) -> BTreeMap<FileId, RelPath> {
    state
        .live
        .iter()
        .map(|(file, path, _)| (*file, path.clone()))
        .collect()
}

fn expected_collisions(
    case: &Case,
    old: &RefState,
    new: &RefState,
) -> BTreeMap<RelPath, BTreeSet<FileId>> {
    let mut expected: BTreeMap<RelPath, BTreeSet<FileId>> = BTreeMap::new();
    let mut by_path: BTreeMap<&RelPath, Vec<FileId>> = BTreeMap::new();
    for (file, path, _) in &new.live {
        by_path.entry(path).or_default().push(*file);
    }
    for (path, files) in by_path {
        if files.len() > 1 {
            expected.entry(path.clone()).or_default().extend(files);
        }
    }
    let old_paths = live_paths(old);
    for (file, path, kind) in &new.live {
        if old_paths.get(file) == Some(path) {
            continue;
        }
        // The occupied path itself, an occupied ancestor, or (for a File) an
        // occupied descendant.
        if case.occupied.contains(path) {
            expected.entry(path.clone()).or_default().insert(*file);
        }
        for occupied in &case.occupied {
            if path != occupied && path.starts_with(occupied) {
                expected.entry(occupied.clone()).or_default().insert(*file);
            }
            if *kind == EntryKind::File && occupied != path && occupied.starts_with(path) {
                expected.entry(path.clone()).or_default().insert(*file);
            }
        }
    }
    // A live File cannot be an ancestor of any other live entry.
    for (file, path, kind) in &new.live {
        if *kind != EntryKind::File {
            continue;
        }
        for (other_file, other_path, _) in &new.live {
            if other_file != file && other_path != path && other_path.starts_with(path) {
                expected
                    .entry(path.clone())
                    .or_default()
                    .extend([*file, *other_file]);
            }
        }
    }
    expected
}

/// Live `File` entries that are strict ancestors of another live entry.
fn file_ancestors(state: &RefState) -> Vec<(RelPath, FileId, FileId)> {
    let mut found = Vec::new();
    for (file, path, kind) in &state.live {
        if *kind != EntryKind::File {
            continue;
        }
        for (other_file, other_path, _) in &state.live {
            if other_file != file && other_path != path && other_path.starts_with(path) {
                found.push((path.clone(), *file, *other_file));
            }
        }
    }
    found
}

fn actual_collisions(hazards: &[Hazard]) -> BTreeMap<RelPath, BTreeSet<FileId>> {
    hazards
        .iter()
        .filter_map(|hazard| match hazard {
            Hazard::PathCollision { path, files } => Some((
                path.clone(),
                files.iter().copied().collect::<BTreeSet<FileId>>(),
            )),
            _ => None,
        })
        .collect()
}

fn dependency_count(hazards: &[Hazard]) -> usize {
    hazards
        .iter()
        .filter(|hazard| matches!(hazard, Hazard::PathDependency { .. }))
        .count()
}

/// Reference cascade: remove every ON op that is, or has an ancestor, in
/// `off` (§3.6.2 `Cascade`).
fn reference_cascade(log: &DirLog, mask: &Mask, off: &[DirOpId]) -> Mask {
    let off: BTreeSet<DirOpId> = off.iter().copied().collect();
    let mut result = mask.clone();
    for op in log.ops() {
        if !mask.contains(op.id) {
            continue;
        }
        let mut current = Some(op.id);
        while let Some(id) = current {
            if off.contains(&id) {
                result.remove(op.id);
                break;
            }
            current = log.get(id).and_then(|op| op.parent);
        }
    }
    result
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 256,
        ..ProptestConfig::default()
    })]

    #[test]
    fn accepted_transitions_keep_one_chain_and_unique_paths(case in arb_case()) {
        let hazards = check_transition(&case.log, &case.old, &case.new, &case.occupied);
        let again = check_transition(&case.log, &case.old, &case.new, &case.occupied);
        prop_assert_eq!(&hazards, &again, "check_transition must be deterministic");
        prop_assert!(
            hazards.windows(2).all(|pair| pair[0] <= pair[1]),
            "hazards must be sorted: {hazards:?}"
        );

        let old_state = reference(&case.log, &case.old, &case.file_ids);
        prop_assert!(
            old_state.broken.is_empty(),
            "generated `old` masks are chains: {:?}",
            old_state.broken
        );
        let new_state = reference(&case.log, &case.new, &case.file_ids);

        if !new_state.broken.is_empty() {
            // Every broken chain must be reported (§10.1 #14).
            prop_assert!(
                dependency_count(&hazards) > 0,
                "broken chain was accepted: {:?}",
                new_state.broken
            );
            prop_assert!(case.log.path_state(&case.new).is_err());
        } else {
            prop_assert_eq!(dependency_count(&hazards), 0);
            let state = case
                .log
                .path_state(&case.new)
                .expect("a chain-valid mask has a path state");
            let observed: BTreeMap<FileId, RelPath> = state
                .iter()
                .map(|(file, entry)| (file, entry.path.clone()))
                .collect();
            prop_assert_eq!(observed, live_paths(&new_state));

            let expected = expected_collisions(&case, &old_state, &new_state);
            prop_assert_eq!(
                actual_collisions(&hazards),
                expected.clone(),
                "collision set mismatch for hazards {:?}",
                hazards
            );
            if expected.is_empty() {
                prop_assert!(hazards.is_empty(), "unexpected hazards: {hazards:?}");
            }

            // Accepted => one unbroken chain, unique live paths, and no live
            // File that is an ancestor of another live path.
            if hazards.is_empty() {
                let mut seen = BTreeSet::new();
                for (_, path, _) in &new_state.live {
                    prop_assert!(seen.insert(path.clone()), "duplicate live path {path}");
                }
                let ancestors = file_ancestors(&new_state);
                prop_assert!(
                    ancestors.is_empty(),
                    "accepted transition leaves a live File as an ancestor: {:?}",
                    ancestors
                );
            }
        }
    }

    #[test]
    fn cascade_turns_off_exactly_the_off_descendants(case in arb_case()) {
        let cascaded = cascade_off(&case.log, &case.old, &case.off);
        prop_assert_eq!(&cascaded, &reference_cascade(&case.log, &case.old, &case.off));
        prop_assert!(cascaded.is_subset(&case.old));
        for id in &case.off {
            prop_assert!(!cascaded.contains(*id), "off DirOp {id} survived the cascade");
        }
        // A cascade of a chain-valid mask is itself chain-valid.
        prop_assert!(
            case.log.path_state(&cascaded).is_ok(),
            "cascade produced an invalid mask: {:?}",
            case.log.path_state(&cascaded)
        );
        // The cascade transition has no broken chains left to report. It can
        // still collide: turning a Move off puts the file back on its old
        // path, which another file may have taken meanwhile.
        let cascade_hazards = check_transition(&case.log, &case.old, &cascaded, &BTreeSet::new());
        prop_assert_eq!(
            dependency_count(&cascade_hazards),
            0,
            "cascade left a PathDependency: {:?}",
            cascade_hazards
        );
        // Every removed op is in `off` or hangs below it.
        for op in case.log.ops() {
            if !case.old.contains(op.id) || cascaded.contains(op.id) {
                continue;
            }
            let mut current = Some(op.id);
            let mut under_off = false;
            while let Some(id) = current {
                if case.off.contains(&id) {
                    under_off = true;
                    break;
                }
                current = case.log.get(id).and_then(|op| op.parent);
            }
            prop_assert!(under_off, "cascade removed unrelated DirOp {op:?}");
        }
    }
}
