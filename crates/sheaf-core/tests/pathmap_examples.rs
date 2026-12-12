//! Worked PathMap scenarios (design §3.7, §3.6.1 #4–#5, §10.1 #14).

use std::collections::BTreeSet;

use sheaf_core::dirop::{DirOp, EntryKind, RelPath};
use sheaf_core::hazard::{Hazard, PathDependencyKind};
use sheaf_core::ids::{DirOpId, FileId};
use sheaf_core::mask::Mask;
use sheaf_core::pathmap::{DirLog, cascade_off, check_transition};

fn p(path: &str) -> RelPath {
    RelPath::new(path).expect("test path is valid")
}

fn push(log: &mut DirLog, mask: &mut Mask, dir_op: DirOp) {
    let id = dir_op.id;
    log.append(dir_op).expect("test DirOp is valid");
    mask.insert(id);
}

fn dependency(file: FileId, dirop: DirOpId, kind: PathDependencyKind) -> Hazard {
    Hazard::PathDependency { file, dirop, kind }
}

fn collision(path: &str, files: &[FileId]) -> Hazard {
    Hazard::PathCollision {
        path: p(path),
        files: files.to_vec(),
    }
}

fn three_step_chain() -> (DirLog, Mask) {
    let mut log = DirLog::new();
    let mut mask = Mask::new();
    let link = log.link(1, 1, p("a.rs"), EntryKind::File, &mask).unwrap();
    push(&mut log, &mut mask, link);
    let move_b = log.move_file(2, 1, &p("a.rs"), p("b.rs"), &mask).unwrap();
    push(&mut log, &mut mask, move_b);
    let move_c = log.move_file(3, 1, &p("b.rs"), p("c.rs"), &mask).unwrap();
    push(&mut log, &mut mask, move_c);
    (log, mask)
}

#[test]
fn undoing_the_middle_move_fires_and_cascade_yields_the_old_path() {
    let (log, mask) = three_step_chain();
    assert_eq!(log.path_state(&mask).unwrap().path_of(1), Some(&p("c.rs")));

    let mut new = mask.clone();
    new.remove(2);
    let hazards = check_transition(&log, &mask, &new, &BTreeSet::new());
    assert!(
        hazards.contains(&dependency(1, 2, PathDependencyKind::OffWithOnDescendant)),
        "{hazards:?}"
    );

    let cascaded = cascade_off(&log, &mask, &[2]);
    assert_eq!(cascaded, Mask::from_iter([1]));
    assert_eq!(
        log.path_state(&cascaded).unwrap().path_of(1),
        Some(&p("a.rs"))
    );
    // The cascade makes the same transition hazard-free (§3.6.2).
    assert!(check_transition(&log, &mask, &cascaded, &BTreeSet::new()).is_empty());
}

#[test]
fn undoing_an_unlink_fires() {
    let mut log = DirLog::new();
    let mut mask = Mask::new();
    let link_a = log.link(1, 1, p("a.rs"), EntryKind::File, &mask).unwrap();
    push(&mut log, &mut mask, link_a);
    let unlink = log.unlink(2, 1, &mask).unwrap();
    push(&mut log, &mut mask, unlink);
    let link_b = log.link(3, 1, p("b.rs"), EntryKind::File, &mask).unwrap();
    push(&mut log, &mut mask, link_b);
    assert_eq!(log.path_state(&mask).unwrap().path_of(1), Some(&p("b.rs")));

    let mut new = mask.clone();
    new.remove(2);
    let hazards = check_transition(&log, &mask, &new, &BTreeSet::new());
    assert!(
        hazards.contains(&dependency(1, 2, PathDependencyKind::OffWithOnDescendant)),
        "{hazards:?}"
    );

    let cascaded = cascade_off(&log, &mask, &[2]);
    assert_eq!(cascaded, Mask::from_iter([1]));
    assert_eq!(
        log.path_state(&cascaded).unwrap().path_of(1),
        Some(&p("a.rs"))
    );
}

#[test]
fn directory_rename_moves_every_descendant() {
    let mut log = DirLog::new();
    let mut mask = Mask::new();
    let entries = [
        (1, 10, "src/a.rs", EntryKind::File),
        (2, 20, "src/sub/b.rs", EntryKind::File),
        (3, 30, "src/sub", EntryKind::Dir),
        (4, 40, "src", EntryKind::Dir),
        (5, 50, "other.txt", EntryKind::File),
    ];
    for (id, file, path, entry) in entries {
        let link = log.link(id, file, p(path), entry, &mask).unwrap();
        push(&mut log, &mut mask, link);
    }

    let moves = log
        .move_dir(&[6, 7, 8, 9], &p("src"), &p("lib"), &mask)
        .unwrap();
    assert_eq!(moves.len(), 4);
    let mut moved = mask.clone();
    for dir_op in moves {
        push(&mut log, &mut moved, dir_op);
    }
    let state = log.path_state(&moved).unwrap();
    assert_eq!(state.len(), 5);
    assert_eq!(state.path_of(10), Some(&p("lib/a.rs")));
    assert_eq!(state.path_of(20), Some(&p("lib/sub/b.rs")));
    assert_eq!(state.path_of(30), Some(&p("lib/sub")));
    assert_eq!(state.path_of(40), Some(&p("lib")));
    assert_eq!(state.path_of(50), Some(&p("other.txt")));
    assert_eq!(state.owner(&p("src/a.rs")), None);

    // A directory rename is one transaction with a Move per descendant, so
    // both directions are exact historical states and hazard-free.
    assert!(check_transition(&log, &mask, &moved, &BTreeSet::new()).is_empty());
    assert!(check_transition(&log, &moved, &mask, &BTreeSet::new()).is_empty());
    let rewound = log.path_state(&mask).unwrap();
    assert_eq!(rewound.path_of(10), Some(&p("src/a.rs")));
    assert_eq!(rewound.path_of(20), Some(&p("src/sub/b.rs")));
}

#[test]
fn linking_or_moving_onto_a_volatile_path_collides() {
    let mut log = DirLog::new();
    let empty = Mask::new();
    let link = log.link(1, 1, p(".env"), EntryKind::File, &empty).unwrap();
    log.append(link).unwrap();
    let mut new = Mask::new();
    new.insert(1);
    let occupied = BTreeSet::from([p(".env")]);
    assert_eq!(
        check_transition(&log, &empty, &new, &occupied),
        vec![collision(".env", &[1])]
    );

    // Once tracked there, the path is not moved onto again, so no hazard.
    assert!(check_transition(&log, &new, &new, &occupied).is_empty());

    // A Move onto an occupied volatile path collides the same way.
    let mut log = DirLog::new();
    let mut mask = Mask::new();
    let link = log.link(1, 1, p("work"), EntryKind::File, &mask).unwrap();
    push(&mut log, &mut mask, link);
    let moved = log.move_file(2, 1, &p("work"), p(".env"), &mask).unwrap();
    log.append(moved).unwrap();
    let mut after = mask.clone();
    after.insert(2);
    assert_eq!(
        check_transition(&log, &mask, &after, &occupied),
        vec![collision(".env", &[1])]
    );
}

#[test]
fn redo_that_puts_two_files_on_one_path_collides() {
    let mut log = DirLog::new();
    let mut mask = Mask::new();
    let link_two = log.link(1, 2, p("b"), EntryKind::File, &mask).unwrap();
    push(&mut log, &mut mask, link_two);
    let move_two = log.move_file(2, 2, &p("b"), p("a"), &mask).unwrap();
    push(&mut log, &mut mask, move_two);

    // Undo the Move, then create the other file at its target path.
    let mut old = mask.clone();
    old.remove(2);
    let link_one = log.link(3, 1, p("a"), EntryKind::File, &old).unwrap();
    push(&mut log, &mut old, link_one);
    assert_eq!(log.path_state(&old).unwrap().path_of(2), Some(&p("b")));
    assert_eq!(log.path_state(&old).unwrap().path_of(1), Some(&p("a")));

    // Redo the Move: both FileIds now claim `a`.
    let new = Mask::from_iter([1, 2, 3]);
    assert_eq!(
        check_transition(&log, &old, &new, &BTreeSet::new()),
        vec![collision("a", &[1, 2])]
    );
    let state = log.path_state(&new).unwrap();
    assert_eq!(state.path_of(1), Some(&p("a")));
    assert_eq!(state.path_of(2), Some(&p("a")));
    assert_eq!(state.owner(&p("a")), Some(1));
}

#[test]
fn a_live_file_cannot_be_an_ancestor_of_another_live_path() {
    let mut log = DirLog::new();
    let mut mask = Mask::new();
    let file = log.link(1, 1, p("a"), EntryKind::File, &mask).unwrap();
    push(&mut log, &mut mask, file);
    let descendant = log.link(2, 2, p("a/b"), EntryKind::File, &mask).unwrap();
    log.append(descendant).unwrap();
    // `a.txt` sorts between `a` and its descendants in byte order, but is a
    // sibling, not an ancestor: it must not hide the `a` / `a/b` collision.
    let sibling = log.link(3, 3, p("a.txt"), EntryKind::File, &mask).unwrap();
    log.append(sibling).unwrap();
    let mut new = mask.clone();
    new.insert(2);
    new.insert(3);
    assert_eq!(
        check_transition(&log, &mask, &new, &BTreeSet::new()),
        vec![collision("a", &[1, 2])]
    );

    // A directory at the same path is a legal ancestor.
    let mut log = DirLog::new();
    let mut mask = Mask::new();
    let dir = log.link(1, 1, p("a"), EntryKind::Dir, &mask).unwrap();
    push(&mut log, &mut mask, dir);
    let file = log.link(2, 2, p("a/b"), EntryKind::File, &mask).unwrap();
    log.append(file).unwrap();
    let mut new = mask.clone();
    new.insert(2);
    assert!(check_transition(&log, &mask, &new, &BTreeSet::new()).is_empty());
}

#[test]
fn an_occupied_ancestor_blocks_a_newly_live_path() {
    let mut log = DirLog::new();
    let empty = Mask::new();
    let file = log
        .link(1, 1, p("work/output.txt"), EntryKind::File, &empty)
        .unwrap();
    log.append(file).unwrap();
    let mut new = Mask::new();
    new.insert(1);
    let occupied = BTreeSet::from([p("work")]);
    assert_eq!(
        check_transition(&log, &empty, &new, &occupied),
        vec![collision("work", &[1])]
    );

    // A tracked directory under the occupied path is blocked too.
    let dir = log
        .link(2, 2, p("work/sub"), EntryKind::Dir, &empty)
        .unwrap();
    log.append(dir).unwrap();
    let mut both = new.clone();
    both.insert(2);
    assert_eq!(
        check_transition(&log, &empty, &both, &occupied),
        vec![collision("work", &[1, 2])]
    );
}

#[test]
fn a_newly_live_file_cannot_be_an_ancestor_of_an_occupied_path() {
    let mut log = DirLog::new();
    let empty = Mask::new();
    let file = log.link(1, 1, p("cache"), EntryKind::File, &empty).unwrap();
    log.append(file).unwrap();
    let mut new = Mask::new();
    new.insert(1);
    let occupied = BTreeSet::from([p("cache/blob")]);
    assert_eq!(
        check_transition(&log, &empty, &new, &occupied),
        vec![collision("cache", &[1])]
    );

    // A tracked directory at `cache` may contain the volatile path.
    let mut dir_log = DirLog::new();
    let dir = dir_log
        .link(1, 1, p("cache"), EntryKind::Dir, &empty)
        .unwrap();
    dir_log.append(dir).unwrap();
    assert!(check_transition(&dir_log, &empty, &new, &occupied).is_empty());

    // Staying on the path is not a transition, so nothing is reported.
    assert!(check_transition(&log, &new, &new, &occupied).is_empty());
}
