//! §10.1 #7 / §4.6: multi-actor stale writes. Four simulated sessions read
//! the same mask; non-overlapping edits merge without loss, and overlapping
//! edits follow `stale_write` exactly.

use proptest::prelude::*;

use sheaf_core::blob::{MemBlobs, hash_bytes};
use sheaf_core::chapter::SessionKey;
use sheaf_core::dirop::RelPath;
use sheaf_core::ids::Lsn;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::SheetFlags;
use sheaf_core::timeline::{PlanCtx, Planned, ReadBase, StaleWritePolicy, Timeline};

fn p(text: &str) -> RelPath {
    RelPath::new(text).expect("test path is valid")
}

const MODE: u32 = 0o644;
const LINES: usize = 8;
const BASE: [&str; LINES] = ["l1", "l2", "l3", "l4", "l5", "l6", "l7", "l8"];

fn document(lines: &[&str; LINES]) -> Vec<u8> {
    let mut out = String::new();
    for line in lines {
        out.push_str(line);
        out.push('\n');
    }
    out.into_bytes()
}

fn with_line(base: &[u8], index: usize, value: &str) -> Vec<u8> {
    let text = std::str::from_utf8(base).expect("test document is UTF-8");
    let mut lines: Vec<&str> = text.lines().collect();
    lines.resize(LINES, "");
    lines[index] = value;
    document(&lines.try_into().expect("test line count"))
}

struct World {
    tl: Timeline,
    next_lsn: Lsn,
    file: u64,
    blobs: MemBlobs,
}

impl World {
    fn new() -> Self {
        let mut world = World {
            tl: Timeline::new(),
            next_lsn: 1,
            file: 0,
            blobs: MemBlobs::default(),
        };
        let initial = world.plan(&document(&BASE), None, StaleWritePolicy::default());
        world.commit(initial);
        world
    }

    fn plan(&self, bytes: &[u8], last_read: Option<&Mask>, stale: StaleWritePolicy) -> Planned {
        self.tl
            .plan_capture(
                0,
                &p("f.txt"),
                bytes,
                false,
                MODE,
                1,
                None,
                last_read,
                &PlanCtx::new(self.next_lsn)
                    .with_actor(1)
                    .with_stale_write(stale)
                    .with_blobs(&self.blobs),
            )
            .expect("capture plans (the stale policy never refuses)")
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
        if planned.plan.files.len() == 1 {
            self.file = planned.plan.files[0].file;
        }
        planned
    }

    fn write(
        &mut self,
        bytes: &[u8],
        last_read: Option<&Mask>,
        stale: StaleWritePolicy,
    ) -> Planned {
        let planned = self.plan(bytes, last_read, stale);
        self.commit(planned)
    }

    fn mask(&self) -> Mask {
        self.tl.mask(0, self.file).unwrap()
    }

    fn disk(&self) -> Vec<u8> {
        self.tl
            .project(0, self.file, &self.blobs)
            .unwrap()
            .expect("the file has content")
            .bytes
    }
}

#[test]
fn four_sessions_non_overlapping_stale_writes_are_all_present() {
    let mut world = World::new();
    let base = world.disk();
    let read = world.mask();

    // Session 0 writes immediately; sessions 1–3 are stale to the same read.
    let mut expected = with_line(&base, 0, "L1");
    let planned = world.write(&expected, Some(&read), StaleWritePolicy::default());
    assert_eq!(planned.sheets.len(), 1);
    assert_eq!(planned.sheets[0].flags, SheetFlags::NONE);
    assert_eq!(planned.sheets[0].parents, read);

    for (session, line) in [(1usize, 2usize), (2, 4), (3, 6)] {
        // The session writes only its own edit, based on its stale read.
        let session_bytes = with_line(&base, line, &format!("L{}", line + 1));
        expected = with_line(&expected, line, &format!("L{}", line + 1));
        let planned = world.write(&session_bytes, Some(&read), StaleWritePolicy::default());
        assert_eq!(
            planned.sheets.len(),
            1,
            "session {session} records one merged Sheet"
        );
        assert_eq!(
            planned.sheets[0].parents, read,
            "a stale Sheet keeps the session's last_read_mask as parents"
        );
        assert_eq!(
            planned.sheets[0].flags,
            SheetFlags::NONE,
            "a hazard-free merge is not flagged STALE_WRITE (§4.6 step 3)"
        );
        assert_eq!(
            planned.plan.writes[0]
                .write
                .as_ref()
                .map(|image| image.blob),
            Some(sheaf_core::blob::hash_bytes(&expected))
        );
        assert_eq!(world.disk(), expected, "session {session} edit is on disk");
    }

    // No non-overlapping edit was lost.
    assert_eq!(world.disk(), expected);
    assert!(world.tl.open_conflicts(0).unwrap().is_empty());
    let text = String::from_utf8(world.disk()).unwrap();
    for (line, value) in ["L1", "l2", "L3", "l4", "L5", "l6", "L7", "l8"]
        .into_iter()
        .enumerate()
    {
        assert!(
            text.lines().nth(line) == Some(value),
            "line {line} is {value:?}: {text:?}"
        );
    }
}

#[test]
fn overlapping_stale_write_falls_back_to_writer_wins_and_keeps_history() {
    let mut world = World::new();
    let base = world.disk();
    let read = world.mask();

    // Session A edits line 3 (0-based) normally.
    let after_a = with_line(&base, 3, "AAA");
    let a = world.write(&after_a, Some(&read), StaleWritePolicy::default());
    let a_sheet = a.sheets[0].id;

    // Session B, stale to the original read, edits the same line.
    let after_b = with_line(&base, 3, "BBB");
    let planned = world.write(&after_b, Some(&read), StaleWritePolicy::default());
    assert_eq!(planned.sheets.len(), 1);
    let sheet = &planned.sheets[0];
    assert_eq!(
        sheet.flags,
        SheetFlags::STALE_WRITE,
        "an overlapping stale write is recorded writer-wins"
    );
    assert_eq!(sheet.stale_base.as_ref(), Some(&read));
    assert_eq!(
        sheet.parents,
        read.union(&[a_sheet].into_iter().collect()),
        "the fallback diffs against the current mask"
    );
    assert_eq!(
        world.disk(),
        after_b,
        "the writer's bytes are what the writer expects"
    );

    // Nothing is lost: both Sheets are ON, so `log`/`status` can list them.
    assert!(world.mask().contains(a_sheet));
    assert!(world.mask().contains(sheet.id));
}

#[test]
fn writer_wins_never_merges_even_without_overlap() {
    let mut world = World::new();
    let base = world.disk();
    let read = world.mask();
    let after_a = with_line(&base, 1, "AAA");
    world.write(&after_a, Some(&read), StaleWritePolicy::default());

    let after_b = with_line(&base, 6, "GGG");
    let planned = world.write(&after_b, Some(&read), StaleWritePolicy::WriterWins);
    assert_eq!(planned.sheets[0].flags, SheetFlags::STALE_WRITE);
    assert_eq!(planned.sheets[0].stale_base.as_ref(), Some(&read));
    assert_eq!(
        world.disk(),
        after_b,
        "writer_wins writes the session's bytes verbatim"
    );
    // The other session's edit is still ON (recoverable), just overridden.
    assert_eq!(
        world.tl.open_conflicts(0).unwrap().len(),
        0,
        "writer_wins does not write markers"
    );
    assert_eq!(world.mask().len(), 3);
}

#[test]
fn conflict_markers_stale_write_lays_out_both_sides() {
    let mut world = World::new();
    let base = world.disk();
    let read = world.mask();
    world.write(
        &with_line(&base, 3, "AAA"),
        Some(&read),
        StaleWritePolicy::default(),
    );

    let after_b = with_line(&base, 3, "BBB");
    let planned = world.write(&after_b, Some(&read), StaleWritePolicy::ConflictMarkers);
    let conflict = planned
        .sheets
        .iter()
        .find(|sheet| sheet.flags.contains(SheetFlags::CONFLICT))
        .expect("a conflict Sheet");
    assert_eq!(conflict.actor, sheaf_core::timeline::SHEAF_ACTOR);
    let disk = world.disk();
    let text = String::from_utf8_lossy(&disk);
    assert!(text.contains("<<<<<<< ours"), "{text}");
    assert!(text.contains(">>>>>>> theirs"), "{text}");
    assert!(text.contains("AAA"), "{text}");
    assert!(text.contains("BBB"), "{text}");
    assert_eq!(world.tl.open_conflicts(0).unwrap().len(), 1);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

    /// Four sessions, four distinct non-adjacent lines, written in a random
    /// order. Every session is stale to the same read after the first write;
    /// the final document contains every edit.
    #[test]
    fn stale_writes_on_distinct_lines_never_lose_an_edit(
        order in Just(vec![0usize, 1, 2, 3]).prop_shuffle(),
        lines in prop::sample::subsequence(vec![0usize, 2, 4, 6], 4).prop_shuffle(),
    ) {
        let mut world = World::new();
        let base = world.disk();
        let read = world.mask();
        let names = ["E0", "E1", "E2", "E3"];
        let mut expected = base.clone();
        for &session in &order {
            let line = lines[session];
            let tag = names[session];
            let session_bytes = with_line(&base, line, tag);
            expected = with_line(&expected, line, tag);
            let planned =
                world.write(&session_bytes, Some(&read), StaleWritePolicy::default());
            prop_assert_eq!(planned.sheets.len(), 1);
            prop_assert!(
                !planned.sheets[0].flags.contains(SheetFlags::STALE_WRITE),
                "non-overlapping edit on line {} unexpectedly fell back: {:?}",
                line,
                planned.sheets[0]
            );
            prop_assert_eq!(
                world.disk(),
                expected.clone(),
                "session {} on line {} must be visible",
                session,
                line
            );
        }
    }
}

/// §4.6 / I1: an autosave of an unmodified stale buffer has an empty delta
/// against its prepare version, so the merge is `project(current)`. The
/// worktree holds the stale bytes; the plan must re-materialize the merge.
#[test]
fn unmodified_stale_save_rematerializes_the_merge() {
    let mut world = World::new();
    assert!(world.tl.open_conflicts(0).unwrap().is_empty());
    let read = world.mask();
    let edited = with_line(&document(&BASE), 2, "l3 edited");
    world.write(&edited, None, StaleWritePolicy::MergeOrWriterWins);
    assert_eq!(world.disk(), edited);
    let stale = document(&BASE);

    for policy in [
        StaleWritePolicy::MergeOrWriterWins,
        StaleWritePolicy::ConflictMarkers,
    ] {
        let planned = world.plan(&stale, Some(&read), policy);
        assert!(planned.sheets.is_empty(), "{policy:?}");
        assert!(planned.dirops.is_empty(), "{policy:?}");
        assert_eq!(planned.plan.writes.len(), 1, "{policy:?}");
        let step = &planned.plan.writes[0];
        let expect = step.expect.as_ref().expect("the writer's image");
        assert_eq!(expect.blob, hash_bytes(&stale), "{policy:?}");
        let write = step.write.as_ref().expect("the merge projection");
        assert_eq!(write.blob, hash_bytes(&edited), "{policy:?}");
        world.commit(planned);
        assert_eq!(world.disk(), edited, "{policy:?}");
        assert!(world.tl.open_conflicts(0).unwrap().is_empty());
    }
}

/// §4.6: `writer_wins` records the unmodified stale write as a flagged
/// sequential Sheet against the current mask, so projection equals the
/// writer's bytes.
#[test]
fn unmodified_stale_save_writer_wins_records_a_stale_sheet() {
    let mut world = World::new();
    let read = world.mask();
    let edited = with_line(&document(&BASE), 2, "l3 edited");
    world.write(&edited, None, StaleWritePolicy::MergeOrWriterWins);
    let current = world.mask();
    let stale = document(&BASE);

    let planned = world.plan(&stale, Some(&read), StaleWritePolicy::WriterWins);
    assert_eq!(planned.sheets.len(), 1);
    let sheet = planned.sheets[0].clone();
    assert!(sheet.flags.contains(SheetFlags::STALE_WRITE));
    assert_eq!(sheet.parents, current);
    assert_eq!(sheet.stale_base.as_ref(), Some(&read));
    // The writer's tool already wrote the stale bytes, so the capture
    // reports them as the observed disk state and needs no write step.
    assert!(
        planned
            .plan
            .writes
            .iter()
            .all(|step| step.path != p("f.txt")),
        "the writer's bytes are already on disk: {:?}",
        planned.plan.writes
    );
    world.commit(planned);
    assert_eq!(world.disk(), stale);
}

/// The no-op stale plan still carries the capture session, so committing it
/// registers the session->actor mapping (§4.6).
#[test]
fn unmodified_stale_save_keeps_the_capture_session() {
    let mut world = World::new();
    let read = world.mask();
    let edited = with_line(&document(&BASE), 2, "l3 edited");
    world.write(&edited, None, StaleWritePolicy::MergeOrWriterWins);
    let session = SessionKey("vscode:1".to_string());
    let planned = world
        .tl
        .plan_capture(
            0,
            &p("f.txt"),
            &document(&BASE),
            false,
            MODE,
            2,
            Some(&session),
            Some(&read),
            &PlanCtx::new(world.next_lsn)
                .with_actor(2)
                .with_stale_write(StaleWritePolicy::MergeOrWriterWins),
        )
        .expect("stale no-op plans");
    assert!(planned.sheets.is_empty());
    assert_eq!(
        planned
            .session
            .as_ref()
            .map(|(key, actor)| (key.0.as_str(), *actor)),
        Some((session.0.as_str(), 2))
    );
    world.commit(planned);
    assert_eq!(world.tl.session_actor(&session), Some(2));
    assert_eq!(world.disk(), edited);
}

/// §4.6: a hint is recorded but never auto-merged. The hint session saves
/// over an intervening write on a distinct line — hazard-free for an
/// authoritative base — yet the writer's bytes are recorded writer-wins
/// with the hint as `stale_base`.
#[test]
fn hint_read_never_auto_merges() {
    let mut world = World::new();
    let base = world.disk();
    let read = world.mask();

    // An intervening authoritative write on line 1.
    world.write(
        &with_line(&base, 1, "AAA"),
        Some(&read),
        StaleWritePolicy::default(),
    );

    let planned = world
        .tl
        .plan_capture_with_read(
            0,
            &p("f.txt"),
            &with_line(&base, 5, "GGG"),
            false,
            MODE,
            1,
            None,
            Some(ReadBase::Hint(&read)),
            &PlanCtx::new(world.next_lsn)
                .with_actor(1)
                .with_stale_write(StaleWritePolicy::default())
                .with_blobs(&world.blobs),
        )
        .expect("the hint save plans");
    assert!(
        !planned.sheets.iter().any(|sheet| sheet.parents == read),
        "a hint is never auto-merged: {:?}",
        planned.sheets
    );
    assert_eq!(planned.sheets.len(), 1, "{:?}", planned.sheets);
    let sheet = &planned.sheets[0];
    assert!(sheet.flags.contains(SheetFlags::STALE_WRITE));
    assert_eq!(sheet.stale_base.as_ref(), Some(&read));
    assert_eq!(sheet.parents, world.mask());
    world.commit(planned);
    assert_eq!(world.disk(), with_line(&base, 5, "GGG"));
}

/// §4.6: an ambiguous read supplies no authoritative base at all. The save
/// is a blind writer-wins capture against the current mask: no stale base,
/// no `STALE_WRITE` flag, and the writer's bytes are the projection.
#[test]
fn ambiguous_read_is_a_blind_write() {
    let mut world = World::new();
    let base = world.disk();
    let read = world.mask();
    world.write(
        &with_line(&base, 1, "AAA"),
        Some(&read),
        StaleWritePolicy::default(),
    );

    let planned = world
        .tl
        .plan_capture_with_read(
            0,
            &p("f.txt"),
            &with_line(&base, 5, "GGG"),
            false,
            MODE,
            1,
            None,
            Some(ReadBase::Ambiguous),
            &PlanCtx::new(world.next_lsn)
                .with_actor(1)
                .with_blobs(&world.blobs),
        )
        .expect("the ambiguous save plans");
    assert_eq!(planned.sheets.len(), 1, "{:?}", planned.sheets);
    let sheet = &planned.sheets[0];
    assert_eq!(sheet.parents, world.mask());
    assert_eq!(sheet.stale_base, None);
    assert!(!sheet.flags.contains(SheetFlags::STALE_WRITE));
    world.commit(planned);
    assert_eq!(world.disk(), with_line(&base, 5, "GGG"));
}
