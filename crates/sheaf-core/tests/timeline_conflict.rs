//! §10.1 #15 / §3.6.2: conflict Sheets. A conflict is open exactly while a
//! marker byte originating from its conflict Sheet is visible — across
//! partial resolutions, undo of the resolution, and undo of the conflict
//! Sheet itself.

use std::collections::BTreeMap;

use proptest::prelude::*;

use sheaf_core::blob::MemBlobs;
use sheaf_core::dirop::RelPath;
use sheaf_core::hazard::ConflictPolicy;
use sheaf_core::ids::Lsn;
use sheaf_core::mask::Mask;
use sheaf_core::timeline::{PlanCtx, Planned, SHEAF_ACTOR, Target, Timeline};
use sheaf_core::tree::RunId;

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

const MODE: u32 = 0o644;
const MARKER_OURS: &[u8] = b"<<<<<<< ours\n";
const MARKER_SEP: &[u8] = b"=======\n";
const MARKER_THEIRS: &[u8] = b">>>>>>> theirs\n";

struct World {
    tl: Timeline,
    next_lsn: Lsn,
    blobs: MemBlobs,
}

impl World {
    fn new() -> Self {
        World {
            tl: Timeline::new(),
            next_lsn: 1,
            blobs: MemBlobs::default(),
        }
    }

    fn ctx(&self) -> PlanCtx<'_> {
        PlanCtx::new(self.next_lsn)
            .with_actor(1)
            .with_blobs(&self.blobs)
    }

    fn commit(&mut self, planned: Planned) -> Planned {
        let mut next = planned.plan.id + 1;
        for sheet in &planned.sheets {
            next = next.max(sheet.id + 1);
        }
        for op in &planned.dirops {
            next = next.max(op.id + 1);
        }
        for (_, bytes) in &planned.blobs {
            self.blobs.put(bytes);
        }
        self.next_lsn = next;
        self.tl
            .commit_planned(planned.clone(), &self.blobs)
            .expect("plan commits");
        planned
    }

    fn capture_at(&mut self, view: u32, path: &str, bytes: &[u8]) -> Planned {
        let planned = self
            .tl
            .plan_capture(
                view,
                &p(path),
                bytes,
                false,
                MODE,
                1,
                None,
                None,
                &self.ctx(),
            )
            .expect("capture plans");
        self.commit(planned)
    }

    fn file(&self, view: u32, path: &str) -> u64 {
        self.tl.path_state(view).unwrap().owner(&p(path)).unwrap()
    }

    fn disk(&self, view: u32, path: &str) -> Vec<u8> {
        let file = self.file(view, path);
        self.tl
            .project(view, file, &self.blobs)
            .unwrap()
            .unwrap()
            .bytes
    }
}

/// Build the concurrent pair, merge it with markers into view 1, and return
/// (world, conflict sheet, conflict record, resolved bytes).
fn conflict_scenario() -> (World, u64, sheaf_core::timeline::OpenConflict, Vec<u8>) {
    let mut world = World::new();
    world.capture_at(0, "f.txt", b"AB\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    world.capture_at(0, "f.txt", b"A1B\n");
    world.capture_at(1, "f.txt", b"A2B\n");

    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::ConflictMarkers);
    let planned = world
        .tl
        .plan_apply(0, 1, &[], &ctx)
        .expect("markers resolve the overlap");
    let conflict = planned
        .sheets
        .iter()
        .find(|sheet| {
            sheet
                .flags
                .contains(sheaf_core::sheet::SheetFlags::CONFLICT)
        })
        .expect("a conflict Sheet")
        .clone();
    assert_eq!(conflict.actor, SHEAF_ACTOR);
    world.commit(planned);

    let disk = world.disk(1, "f.txt");
    let resolved = between(&disk, MARKER_OURS, MARKER_SEP)
        .expect("ours region")
        .to_vec();
    assert!(!disk.is_empty());
    let open = world.tl.open_conflicts(1).unwrap();
    assert_eq!(open.len(), 1, "{open:?}");
    assert_eq!(open[0].sheet, conflict.id);
    assert_eq!(open[0].actor, SHEAF_ACTOR);
    assert_eq!(open[0].path.as_ref(), Some(&p("f.txt")));
    assert_eq!(open[0].file, world.file(1, "f.txt"));
    assert_eq!(open[0].lines.start, 1);
    assert!(open[0].lines.end >= open[0].lines.start);
    (world, conflict.id, open[0].clone(), resolved)
}

fn between<'a>(bytes: &'a [u8], start: &[u8], end: &[u8]) -> Option<&'a [u8]> {
    let from = find(bytes, start)? + start.len();
    let to = from + find(&bytes[from..], end)?;
    Some(&bytes[from..to])
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn remove_line(bytes: &[u8], line: &[u8]) -> Vec<u8> {
    match find(bytes, line) {
        Some(index) => {
            let mut out = bytes[..index].to_vec();
            out.extend_from_slice(&bytes[index + line.len()..]);
            out
        }
        None => bytes.to_vec(),
    }
}

/// The visibility definition of §3.6.2, computed from the public span API: a
/// conflict is open iff a run whose full inserted bytes are a marker literal
/// has a visible fragment. The "theirs" text is its own run, so keeping it
/// does not count.
fn marker_visible(tl: &Timeline, blobs: &MemBlobs, view: u32, file: u64, conflict: u64) -> bool {
    let mask = tl.mask(view, file).unwrap();
    tl.with_file_tree(file, blobs, |tree| {
        let mut runs: BTreeMap<RunId, (Vec<u8>, bool)> = BTreeMap::new();
        for span in tree.spans() {
            if span.origin != conflict {
                continue;
            }
            let entry = runs.entry(span.run).or_insert_with(|| (Vec::new(), false));
            entry.0.extend_from_slice(span.bytes);
            entry.1 |= span.visible(&mask);
        }
        runs.values().any(|(bytes, visible)| {
            *visible && (bytes == MARKER_OURS || bytes == MARKER_SEP || bytes == MARKER_THEIRS)
        })
    })
    .unwrap()
    .unwrap()
}

/// The two sides of the diff3 block: bytes between the opening marker and the
/// separator ("ours"), and between the separator and the closing marker
/// ("theirs"). Both scenarios end their regions with a newline, so no C-added
/// newline sits inside either side.
fn sides(disk: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let ours = between(disk, MARKER_OURS, MARKER_SEP)
        .expect("ours region")
        .to_vec();
    let theirs = between(disk, MARKER_SEP, MARKER_THEIRS)
        .expect("theirs region")
        .to_vec();
    (ours, theirs)
}

#[test]
fn conflict_is_open_exactly_while_marker_bytes_are_visible() {
    let (mut world, conflict, _record, resolved) = conflict_scenario();
    let file = world.file(1, "f.txt");
    assert!(marker_visible(&world.tl, &world.blobs, 1, file, conflict));

    // Partial resolution: drop only the opening marker line. The separator
    // and closing marker remain visible, so the conflict stays open.
    let disk = world.disk(1, "f.txt");
    let partial = remove_line(&disk, MARKER_OURS);
    world.capture_at(1, "f.txt", &partial);
    assert_eq!(world.tl.open_conflicts(1).unwrap().len(), 1);
    assert!(marker_visible(&world.tl, &world.blobs, 1, file, conflict));

    // Deleting only *part* of one marker line leaves the run's remaining
    // bytes visible and keeps the conflict open.
    let disk = world.disk(1, "f.txt");
    let mut partial = disk.clone();
    let separator = find(&partial, MARKER_SEP).expect("separator marker");
    partial.drain(separator..separator + 2);
    world.capture_at(1, "f.txt", &partial);
    let open = world.tl.open_conflicts(1).unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].sheet, conflict);
    assert!(marker_visible(&world.tl, &world.blobs, 1, file, conflict));

    // Full resolution to "ours": every marker byte is hidden.
    let resolution = world.capture_at(1, "f.txt", &resolved);
    assert_eq!(world.disk(1, "f.txt"), resolved);
    assert!(world.tl.open_conflicts(1).unwrap().is_empty());
    assert!(!marker_visible(&world.tl, &world.blobs, 1, file, conflict));

    // Undo the resolution: the markers return, so the conflict reopens.
    let undo_resolution = world
        .tl
        .plan_undo(1, &Target::sheets([resolution.sheets[0].id]), &world.ctx())
        .expect("undo of the resolution plans");
    world.commit(undo_resolution);
    assert_eq!(world.tl.open_conflicts(1).unwrap().len(), 1);
    assert!(marker_visible(&world.tl, &world.blobs, 1, file, conflict));
    assert_eq!(
        world.tl.open_conflicts(1).unwrap()[0].sheet,
        conflict,
        "the same conflict Sheet"
    );

    // Undo the conflict Sheet itself: the file returns to `project(N)`.
    let undo_conflict = world
        .tl
        .plan_undo(1, &Target::sheets([conflict]), &world.ctx())
        .expect("undo of the conflict Sheet plans");
    world.commit(undo_conflict);
    assert!(world.tl.open_conflicts(1).unwrap().is_empty());
    assert!(!marker_visible(&world.tl, &world.blobs, 1, file, conflict));
    assert_eq!(world.disk(1, "f.txt"), resolved);
}

#[test]
fn keeping_theirs_closes_the_conflict() {
    let (mut world, conflict, _record, _resolved) = conflict_scenario();
    let file = world.file(1, "f.txt");
    let (_, theirs) = sides(&world.disk(1, "f.txt"));
    assert!(marker_visible(&world.tl, &world.blobs, 1, file, conflict));
    let resolution = world.capture_at(1, "f.txt", &theirs);
    assert_eq!(world.disk(1, "f.txt"), theirs);
    assert!(world.tl.open_conflicts(1).unwrap().is_empty());
    assert!(!marker_visible(&world.tl, &world.blobs, 1, file, conflict));
    // Undo of that resolution reopens the conflict (§10.1 #15).
    let undo = world
        .tl
        .plan_undo(1, &Target::sheets([resolution.sheets[0].id]), &world.ctx())
        .expect("undo of the resolution plans");
    world.commit(undo);
    assert_eq!(world.tl.open_conflicts(1).unwrap()[0].sheet, conflict);
}

#[test]
fn keeping_both_sides_without_markers_closes_the_conflict() {
    let (mut world, conflict, _record, _resolved) = conflict_scenario();
    let file = world.file(1, "f.txt");
    let (ours, theirs) = sides(&world.disk(1, "f.txt"));
    let mut both = ours.clone();
    both.extend_from_slice(&theirs);
    world.capture_at(1, "f.txt", &both);
    assert_eq!(world.disk(1, "f.txt"), both);
    assert!(world.tl.open_conflicts(1).unwrap().is_empty());
    assert!(!marker_visible(&world.tl, &world.blobs, 1, file, conflict));
}

#[test]
fn partial_resolution_marker_lines_follow_the_surviving_bytes() {
    let (mut world, conflict, first, resolved) = conflict_scenario();
    // Remove both opening and closing marker lines but keep ours+theirs.
    let disk = world.disk(1, "f.txt");
    let without_open = remove_line(&disk, MARKER_OURS);
    let without_both = remove_line(&without_open, MARKER_THEIRS);
    world.capture_at(1, "f.txt", &without_both);
    let open = world.tl.open_conflicts(1).unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].sheet, conflict);
    // The remaining marker byte is the separator, now near the top.
    let newlines = resolved.iter().filter(|byte| **byte == b'\n').count() as u32;
    assert_eq!(open[0].lines.start, 1 + newlines);
    assert!(open[0].lines.start <= first.lines.end);
}

#[test]
fn two_conflict_sheets_are_reported_separately() {
    let (mut world, first_conflict, _record, resolved) = conflict_scenario();
    // Resolve the first conflict, then re-diverge and merge again.
    world.capture_at(1, "f.txt", &resolved);
    world.capture_at(0, "f.txt", b"zzz\n");
    world.capture_at(1, "f.txt", b"yyy\n");
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::ConflictMarkers);
    let planned = world
        .tl
        .plan_apply(0, 1, &[], &ctx)
        .expect("second conflict plans");
    let second = planned
        .sheets
        .iter()
        .filter(|sheet| {
            sheet
                .flags
                .contains(sheaf_core::sheet::SheetFlags::CONFLICT)
        })
        .map(|sheet| sheet.id)
        .find(|id| *id != first_conflict)
        .expect("a new conflict Sheet");
    world.commit(planned);
    let open = world.tl.open_conflicts(1).unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].sheet, second);
    assert_ne!(open[0].sheet, first_conflict);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 32, ..ProptestConfig::default() })]

    /// Delete a random subset of lines from the marker block. The conflict is
    /// open exactly when a marker run has a visible fragment, and its
    /// reported line range always lies inside the file.
    #[test]
    fn random_partial_resolutions_open_exactly_while_c_is_visible(
        keep in prop::collection::vec(any::<bool>(), 1..12),
    ) {
        let (mut world, conflict, _record, resolved) = conflict_scenario();
        let file = world.file(1, "f.txt");
        let disk = world.disk(1, "f.txt");
        let lines: Vec<&[u8]> = disk.split_inclusive(|byte| *byte == b'\n').collect();
        let mut next = Vec::new();
        for (line, keep) in lines.iter().zip(keep.iter().cycle()) {
            if *keep {
                next.extend_from_slice(line);
            }
        }
        // Sometimes resolve to the clean "ours" text instead.
        if keep.first().copied().unwrap_or(false) && keep.iter().all(|k| *k) {
            next = resolved.clone();
        }
        world.capture_at(1, "f.txt", &next);

        let expected = marker_visible(&world.tl, &world.blobs, 1, file, conflict);
        let open = world.tl.open_conflicts(1).unwrap();
        prop_assert_eq!(!open.is_empty(), expected);
        if let Some(record) = open.first() {
            let len = world.disk(1, "f.txt").len() as u32;
            prop_assert!(record.lines.start >= 1);
            prop_assert!(record.lines.end >= record.lines.start);
            prop_assert!(record.lines.start <= len + 1);
            prop_assert_eq!(record.sheet, conflict);
        }
        // The conflict mask is the union of C and the resolution Sheets; the
        // file always keeps a well-defined projection.
        let _ = world.tl.mask(1, file).unwrap();
        let _ = Mask::new();
    }
}

#[test]
fn theirs_is_projected_from_the_same_tree_interval() {
    let mut world = World::new();
    world.capture_at(0, "f.txt", b"p\nl01\nl02\nl03\nl04\nl05\nl06\nq\n");
    let lsn = world.next_lsn;
    world.tl.apply_view_spawn(1, 0, lsn).unwrap();
    // Branch 0 edits line 7. Branch 1 inserts a line above it (so the other
    // side's line numbers shift by one) and edits the same line.
    world.capture_at(0, "f.txt", b"p\nl01\nl02\nl03\nl04\nA1B\nl06\nq\n");
    world.capture_at(1, "f.txt", b"p\nTOP\nl01\nl02\nl03\nl04\nA2B\nl06\nq\n");
    let ctx = PlanCtx::new(world.next_lsn)
        .with_actor(1)
        .with_policy(ConflictPolicy::ConflictMarkers);
    let planned = world
        .tl
        .plan_apply(0, 1, &[], &ctx)
        .expect("markers resolve the overlap");
    world.commit(planned);

    // "Ours" is line 7 of `project(N)`. "Theirs" is the projection of the
    // *same tree-order interval* under `N - {S2}`: the interleaved bytes
    // "A1B", not line 7 of that projection ("l06"), which is what cutting
    // the other projection by line numbers would select.
    assert_eq!(
        world.disk(1, "f.txt"),
        b"p\nTOP\nl01\nl02\nl03\nl04\n<<<<<<< ours\nA1BA2B\n=======\nA1B\n>>>>>>> theirs\nl06\nq\n"
    );
    let open = world.tl.open_conflicts(1).unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(
        open[0].lines,
        sheaf_core::hazard::LineRange { start: 7, end: 11 }
    );
}
