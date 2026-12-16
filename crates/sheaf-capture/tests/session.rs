//! Session/provenance (§4.6) and OpGroup (§4.4) helper tests.
//! Deterministic: the registry is actor- and time-blind (revisions are
//! explicit counters); the OpGroup tracker takes explicit milliseconds.

use std::{collections::HashMap, path::Path};

use sheaf_capture::{
    Provenance,
    opgroup::OpGroupTracker,
    session::{SaveOutcome, SessionRegistry, resolve_session_key, session_from_environ},
};

fn p(s: &'static str) -> &'static Path {
    Path::new(s)
}

#[test]
fn unknown_without_reads() {
    let r = SessionRegistry::new();
    assert_eq!(r.save_outcome("s1", p("f.md")), SaveOutcome::Unknown);
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.provenance, Provenance::Unknown);
    assert!(d.read_base.is_none());
    assert!(d.base_rev.is_none());
}

#[test]
fn hinted_after_read() {
    let mut r = SessionRegistry::new();
    r.note_read("s1", p("f.md"));
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::Hinted);
    assert_eq!(d.provenance, Provenance::Hint);
    assert_eq!(d.base_rev, Some(0));
    assert_eq!(d.intervening, 0);
}

#[test]
fn any_projection_revision_makes_hint_possible_stale() {
    // Including Sheaf's own undo/redo/rewind/apply requested by the same
    // session: the counter is actor-blind (§4.6).
    let mut r = SessionRegistry::new();
    r.note_read("s1", p("f.md"));
    r.note_projection_revision(p("f.md")); // e.g. same-session undo
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::PossibleStale);
    assert_eq!(d.provenance, Provenance::Hint);
    assert_eq!(d.intervening, 1);
}

#[test]
fn integration_binding_is_authoritative_fresh() {
    let mut r = SessionRegistry::new();
    let mask = sheaf_core::mask::Mask::new();
    r.bind_integration("s1", p("f.md"), mask.clone());
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::Fresh);
    assert_eq!(d.provenance, Provenance::Authoritative);
    assert_eq!(d.read_base, Some(mask));
    assert_eq!(d.intervening, 0);
}

#[test]
fn integration_binding_with_intervening_is_stale() {
    let mut r = SessionRegistry::new();
    r.bind_integration("s1", p("f.md"), sheaf_core::mask::Mask::new());
    r.note_projection_revision(p("f.md"));
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::Stale);
    assert_eq!(d.provenance, Provenance::Authoritative);
    assert_eq!(d.intervening, 1);
}

#[test]
fn clean_handle_at_hint_is_authoritative() {
    let mut r = SessionRegistry::new();
    r.note_open("s1", p("f.md")); // read + handle open at rev 0
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::Fresh);
    assert_eq!(d.provenance, Provenance::Authoritative);
}

#[test]
fn ambiguous_handle_loses_authority() {
    let mut r = SessionRegistry::new();
    r.note_open("s1", p("f.md"));
    r.mark_handle_ambiguous("s1", p("f.md")); // a write/truncate/pending write while open
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::Hinted);
    assert_eq!(d.provenance, Provenance::Hint);
}

#[test]
fn external_change_marks_every_handles_ambiguous() {
    let mut r = SessionRegistry::new();
    r.note_open("s1", p("f.md"));
    r.note_open("s2", p("f.md"));
    r.note_external_change(p("f.md"));
    assert_eq!(r.save_outcome("s1", p("f.md")), SaveOutcome::Hinted);
    assert_eq!(r.save_outcome("s2", p("f.md")), SaveOutcome::Hinted);
}

#[test]
fn hint_survives_handle_close() {
    // An episode survives handle close: the buffer may outlive the handle.
    let mut r = SessionRegistry::new();
    r.note_open("s1", p("f.md"));
    r.close_handle("s1", p("f.md"));
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::Hinted, "hint survives, authority does not");
}

#[test]
fn newer_probe_open_does_not_retire_older_hint() {
    let mut r = SessionRegistry::new();
    r.note_read("s1", p("f.md")); // first read of the episode: hint = 0
    r.note_projection_revision(p("f.md")); // another actor saves: rev 1
    r.note_read("s1", p("f.md")); // probe reopen: must NOT retire the hint
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(
        d.outcome,
        SaveOutcome::PossibleStale,
        "older hint retained; a probe reopen says nothing about the buffer"
    );
    assert_eq!(d.base_rev, Some(0));
    assert_eq!(d.intervening, 1);
}

#[test]
fn handle_opened_later_than_hint_is_not_authoritative() {
    // Authority via handle requires the handle to have read the episode's
    // base: a handle opened after the hint reads a different generation.
    let mut r = SessionRegistry::new();
    r.note_read("s1", p("f.md")); // hint = 0
    r.note_projection_revision(p("f.md")); // rev 1
    r.note_open("s1", p("f.md")); // handle opens at rev 1; hint stays 0
    let d = r.save_decision("s1", p("f.md"));
    assert_eq!(d.outcome, SaveOutcome::PossibleStale);
    assert_eq!(d.provenance, Provenance::Hint);
}

#[test]
fn finish_save_ends_episode() {
    let mut r = SessionRegistry::new();
    r.note_read("s1", p("f.md"));
    r.finish_save("s1", p("f.md")); // buffer now equals what was saved
    assert_eq!(r.save_outcome("s1", p("f.md")), SaveOutcome::Unknown);
}

#[test]
fn end_session_ends_episode() {
    let mut r = SessionRegistry::new();
    r.note_read("s1", p("f.md"));
    r.end("s1"); // process tree exit / integration deregistration
    assert_eq!(r.save_outcome("s1", p("f.md")), SaveOutcome::Unknown);
}

#[test]
fn restart_is_unknown() {
    let mut r = SessionRegistry::new();
    r.note_read("s1", p("f.md"));
    r.note_projection_revision(p("f.md"));
    let restarted = SessionRegistry::new(); // daemon restart: nothing carried
    assert_eq!(restarted.save_outcome("s1", p("f.md")), SaveOutcome::Unknown);
    assert_eq!(restarted.revision(p("f.md")), 0);
}

#[test]
fn environ_resolution() {
    // §4.6 step 1: SHEAF_SESSION first, then SHEAF_ACTOR.
    assert_eq!(
        session_from_environ(b"SHEAF_SESSION=s1\0PATH=/bin\0"),
        Some("s1".to_string())
    );
    assert_eq!(
        session_from_environ(b"FOO=bar\0SHEAF_ACTOR=human/vscode\0"),
        Some("human/vscode".to_string())
    );
    assert_eq!(
        session_from_environ(b"SHEAF_SESSION=\0SHEAF_ACTOR=human/vscode\0"),
        Some("human/vscode".to_string()),
        "empty values do not count"
    );
    assert_eq!(session_from_environ(b"PATH=/bin\0"), None);
    assert_eq!(session_from_environ(b""), None);

    let mut env = HashMap::new();
    env.insert("SHEAF_ACTOR".to_string(), "a".to_string());
    env.insert("SHEAF_SESSION".to_string(), "b".to_string());
    assert_eq!(resolve_session_key(&env), Some("b".to_string()));
    env.remove("SHEAF_SESSION");
    assert_eq!(resolve_session_key(&env), Some("a".to_string()));
    env.remove("SHEAF_ACTOR");
    assert_eq!(resolve_session_key(&env), None);
}

// ---------------------------------------------------------------------------
// OpGroup tracker (§4.4)
// ---------------------------------------------------------------------------

#[test]
fn opgroup_confirms_above_min_files() {
    let mut t = OpGroupTracker::new(2, 100);
    let g1 = t.record("s1", p("a"), 101, 0);
    let g2 = t.record("s1", p("b"), 102, 10);
    let g3 = t.record("s1", p("c"), 103, 20);
    assert_eq!(g1, g2);
    assert_eq!(g2, g3, "one burst = one group id");

    let outcomes = t.flush_due(100);
    assert_eq!(outcomes.len(), 1);
    let o = &outcomes[0];
    assert_eq!(o.group_id, g1);
    assert!(o.confirmed, "3 files > min_files 2");
    assert_eq!(o.files, 3);
    assert_eq!(o.sheets, vec![101, 102, 103], "per-save Sheets preserved");
}

#[test]
fn opgroup_dissolves_at_exactly_min_files() {
    // The spec says *more than* min_files: 2 files with min 2 dissolves.
    let mut t = OpGroupTracker::new(2, 100);
    t.record("s1", p("a"), 101, 0);
    t.record("s1", p("b"), 102, 10);
    let outcomes = t.flush_due(100);
    assert_eq!(outcomes.len(), 1);
    assert!(!outcomes[0].confirmed);
    assert_eq!(outcomes[0].files, 2);
    assert_eq!(outcomes[0].sheets, vec![101, 102]);
}

#[test]
fn opgroup_preserves_per_save_sheets_of_same_file() {
    let mut t = OpGroupTracker::new(1, 100);
    t.record("s1", p("a"), 101, 0);
    t.record("s1", p("a"), 102, 5); // same file saved twice
    t.record("s1", p("b"), 103, 10);
    let outcomes = t.flush_due(100);
    assert_eq!(outcomes.len(), 1);
    assert!(outcomes[0].confirmed, "2 distinct files > 1");
    assert_eq!(outcomes[0].files, 2, "distinct file count");
    assert_eq!(outcomes[0].sheets, vec![101, 102, 103], "every save is a Sheet");
}

#[test]
fn opgroup_window_expiry_splits_bursts() {
    let mut t = OpGroupTracker::new(2, 100);
    let g1 = t.record("s1", p("a"), 101, 0);
    // A save after the fixed window elapsed starts a new window; the old one
    // is decided (queued), never left dangling.
    let g2 = t.record("s1", p("b"), 102, 150);
    assert_ne!(g1, g2);

    let first = t.flush_due(150);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].group_id, g1);
    assert!(!first[0].confirmed, "1 file in the old window");
    assert_eq!(first[0].sheets, vec![101]);

    let second = t.flush_due(250);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].group_id, g2);
    assert!(!second[0].confirmed);
    assert_eq!(second[0].sheets, vec![102]);
    assert!(t.flush_all().is_empty());
}

#[test]
fn opgroup_flush_all_decides_open_windows() {
    let mut t = OpGroupTracker::new(1, 10_000);
    let g = t.record("s1", p("a"), 101, 0);
    t.record("s1", p("b"), 102, 1);
    let outcomes = t.flush_all();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].group_id, g);
    assert!(outcomes[0].confirmed);
    assert_eq!(outcomes[0].sheets, vec![101, 102]);
}