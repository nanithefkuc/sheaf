//! Session and provenance helpers for the §4.6 multi-actor table.
//!
//! The registry is the bookkeeping layer the runtime drives; it decides, for
//! every save, which row of the §4.6 table applies:
//!
//! | Base | Intervening revision? | Outcome | Recorded as |
//! |---|---|---|---|
//! | authoritative | no | **fresh** | ordinary Sheet |
//! | authoritative | yes | **stale** | stale-write path (merge or `stale_write` policy) |
//! | hint | no | **hinted** | ordinary Sheet, `provenance = hint` |
//! | hint | yes | **possible stale** | writer-wins `STALE_WRITE` Sheet listing the intervening Sheets, never auto-merged |
//! | none (evicted, daemon restart, never read) | — | **unknown** | writer-wins, blind (`parents = current`), `provenance = unknown` |
//!
//! Rules honored here:
//!
//! * A session's hint for a file holds the revision it **first** read in the
//!   current episode; newer probe opens never retire an older hint.
//! * An episode survives handle close (the buffer may outlive the handle); it
//!   ends only when that session saves the file ([`SessionRegistry::finish_save`])
//!   or the session ends ([`SessionRegistry::end`]).
//! * Every committed projection revision counts as intervening — captures by
//!   any session **and** Sheaf's own undo, redo, rewind, and apply, even when
//!   requested by the same session. The runtime reports them with
//!   [`SessionRegistry::note_projection_revision`]; the counter is actor-blind.
//! * A base is authoritative only when bound to the save: an integration
//!   reported the generation its buffer was loaded from and is saving over it
//!   ([`SessionRegistry::bind_integration`]), or the bytes were written
//!   through the same handle that read them, the handle saw no change, and no
//!   pending write or truncate occurred while it was open (a clean handle
//!   opened at the episode hint's revision).
//! * Handles are marked ambiguous as soon as the backing bytes can change
//!   (a write, truncate, or pending write) — not only when a mask commits
//!   ([`SessionRegistry::mark_handle_ambiguous`],
//!   [`SessionRegistry::note_external_change`]).
//! * After eviction (`end`) or a restart (a fresh registry), provenance is
//!   unknown.
//!
//! Session key resolution (§4.6, first match wins) is provided by
//! [`resolve_session_key`] (already-resolved environment),
//! [`session_from_environ`] (a `/proc/<pid>/environ` blob), and
//! [`environ_session`] (reads `/proc/<pid>/environ` on Linux). Tier W only
//! applies (1) and (2), through integrations that announce their writes.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

/// The §4.6 table outcome for one save.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SaveOutcome {
    /// Authoritative base, no intervening revision: ordinary Sheet.
    Fresh,
    /// Authoritative base with an intervening revision: stale-write path
    /// (merge or `stale_write` policy).
    Stale,
    /// Hint base, no intervening revision: ordinary Sheet with
    /// `provenance = hint`.
    Hinted,
    /// Hint base with an intervening revision: writer-wins `STALE_WRITE`
    /// Sheet listing the intervening Sheets; never auto-merged.
    PossibleStale,
    /// No recorded base (evicted, daemon restart, never read): writer-wins,
    /// blind (`parents = current`).
    Unknown,
}

/// Full provenance decision for one save, ready to stamp a [`CaptureMeta`].
///
/// `read_base` carries the recorded mask when the base came from an
/// integration binding. Hint-based rows report `base_rev` so the runtime can
/// look up the mask it recorded for that revision (the registry tracks
/// revisions, not masks — masks live in the store). `intervening` counts
/// projection revisions after the base revision, excluding this save (the
/// runtime bumps the revision when it commits).
#[derive(Clone, Debug)]
pub struct SaveDecision {
    pub outcome: SaveOutcome,
    pub provenance: crate::Provenance,
    pub read_base: Option<sheaf_core::mask::Mask>,
    /// Revision the recorded base refers to, when a base exists.
    pub base_rev: Option<u64>,
    /// Revisions committed after the base, other than this save.
    pub intervening: u64,
}

#[derive(Clone, Debug, Default)]
struct Handle {
    /// Projection revision at handle open (the read the handle performed).
    opened_at_rev: u64,
    /// Backing bytes can change: a write, truncate, or pending write occurred
    /// while the handle was open, or another actor touched the path.
    ambiguous: bool,
}

#[derive(Clone, Debug, Default)]
struct SessionState {
    /// Episode hint per path: the revision first read in the current episode.
    hints: HashMap<PathBuf, u64>,
    /// Integration bindings per path: `(generation revision, mask)`.
    bindings: HashMap<PathBuf, (u64, sheaf_core::mask::Mask)>,
    /// Open handles per path.
    handles: HashMap<PathBuf, Handle>,
}

/// Per-session read-tracking registry (design §4.6).
///
/// The runtime owns the projection revision counters' triggers: it calls
/// [`SessionRegistry::note_projection_revision`] for every committed change to
/// a file's projection (captures by any session, undo, redo, rewind, apply —
/// including same-session ones), [`SessionRegistry::note_read`] /
/// [`SessionRegistry::note_open`] for reads and handle opens, and
/// [`SessionRegistry::finish_save`] after committing a save.
#[derive(Clone, Debug, Default)]
pub struct SessionRegistry {
    /// Projection revision per path (actor-blind; bumped by every committed
    /// change to the file's projection).
    revisions: HashMap<PathBuf, u64>,
    sessions: HashMap<String, SessionState>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Current projection revision for a path (0 if never changed).
    pub fn revision(&self, path: &Path) -> u64 {
        self.revisions.get(path).copied().unwrap_or(0)
    }

    /// Record a committed change to the path's projection (capture by any
    /// session, undo, redo, rewind, apply — same-session included). Returns
    /// the new revision.
    pub fn note_projection_revision(&mut self, path: &Path) -> u64 {
        let rev = self.revisions.entry(path.to_path_buf()).or_insert(0);
        *rev += 1;
        *rev
    }

    /// Ensure a session exists (explicit lifecycle; sessions are also created
    /// implicitly on first use).
    pub fn register(&mut self, session: &str) {
        self.sessions.entry(session.to_string()).or_default();
    }

    /// End a session (process tree exit or integration deregistration): all
    /// episodes end, hints and bindings drop, later saves are unknown.
    pub fn end(&mut self, session: &str) {
        self.sessions.remove(session);
    }

    /// Record that `session` read `path` (an open). The episode hint is the
    /// revision at the **first** read of the episode; newer opens never
    /// retire an older hint.
    pub fn note_read(&mut self, session: &str, path: &Path) {
        let rev = self.revision(path);
        let st = self
            .sessions
            .entry(session.to_string())
            .or_default();
        st.hints.entry(path.to_path_buf()).or_insert(rev);
    }

    /// Record a handle open (Tier F): episode-hint semantics plus a handle
    /// record at the current revision.
    pub fn note_open(&mut self, session: &str, path: &Path) {
        self.note_read(session, path);
        let rev = self.revision(path);
        let st = self
            .sessions
            .entry(session.to_string())
            .or_default();
        st.handles.insert(
            path.to_path_buf(),
            Handle {
                opened_at_rev: rev,
                ambiguous: false,
            },
        );
    }

    /// Mark the handle for `(session, path)` ambiguous: a write, truncate, or
    /// pending write occurred while it was open. The handle can no longer
    /// confer authority.
    pub fn mark_handle_ambiguous(&mut self, session: &str, path: &Path) {
        if let Some(st) = self.sessions.get_mut(session) {
            if let Some(h) = st.handles.get_mut(path) {
                h.ambiguous = true;
            }
        }
    }

    /// Another actor changed the path's bytes: mark every session's handle for
    /// the path ambiguous (handles are ambiguous as soon as the backing bytes
    /// can change). Hints are *not* dropped — an intervening revision turns
    /// the save into the stale/possible-stale rows instead.
    pub fn note_external_change(&mut self, path: &Path) {
        for st in self.sessions.values_mut() {
            if let Some(h) = st.handles.get_mut(path) {
                h.ambiguous = true;
            }
        }
    }

    /// Close a handle. The episode hint survives (the buffer may outlive the
    /// handle); the handle itself stops conferring authority.
    pub fn close_handle(&mut self, session: &str, path: &Path) {
        if let Some(st) = self.sessions.get_mut(session) {
            st.handles.remove(path);
        }
    }

    /// An integration reports the generation its buffer was loaded from and
    /// is saving over: bind an authoritative base (the current revision and
    /// the mask the runtime recorded for it).
    pub fn bind_integration(&mut self, session: &str, path: &Path, mask: sheaf_core::mask::Mask) {
        let rev = self.revision(path);
        let st = self
            .sessions
            .entry(session.to_string())
            .or_default();
        st.bindings.insert(path.to_path_buf(), (rev, mask));
        // The binding implies the session read at that generation: seed the
        // episode hint if absent (an existing hint is kept — episodes hold the
        // first read).
        st.hints.entry(path.to_path_buf()).or_insert(rev);
    }

    /// The save committed: the episode ends (the buffer now equals what was
    /// saved). Later saves by the session are unknown until it reads again.
    pub fn finish_save(&mut self, session: &str, path: &Path) {
        if let Some(st) = self.sessions.get_mut(session) {
            st.hints.remove(path);
            st.bindings.remove(path);
            st.handles.remove(path);
        }
    }

    /// The §4.6 table decision for the next save of `(session, path)`.
    pub fn save_decision(&self, session: &str, path: &Path) -> SaveDecision {
        let rev = self.revision(path);
        let Some(st) = self.sessions.get(session) else {
            return unknown_decision();
        };
        let Some(&hint_rev) = st.hints.get(path) else {
            return unknown_decision();
        };
        // Authoritative only when bound to this save.
        let binding = st.bindings.get(path);
        let clean_handle_at_hint = st
            .handles
            .get(path)
            .map(|h| !h.ambiguous && h.opened_at_rev == hint_rev)
            .unwrap_or(false);
        let authoritative = binding.is_some() || clean_handle_at_hint;
        let base_rev = binding.map(|(r, _)| *r).unwrap_or(hint_rev);
        let intervening = rev.saturating_sub(base_rev);
        let (outcome, provenance) = if authoritative {
            if intervening == 0 {
                (SaveOutcome::Fresh, crate::Provenance::Authoritative)
            } else {
                (SaveOutcome::Stale, crate::Provenance::Authoritative)
            }
        } else if intervening == 0 {
            (SaveOutcome::Hinted, crate::Provenance::Hint)
        } else {
            (SaveOutcome::PossibleStale, crate::Provenance::Hint)
        };
        SaveDecision {
            outcome,
            provenance,
            read_base: binding.map(|(_, m)| m.clone()),
            base_rev: Some(base_rev),
            intervening,
        }
    }

    /// Just the outcome (convenience when the runtime supplies its own base).
    pub fn save_outcome(&self, session: &str, path: &Path) -> SaveOutcome {
        self.save_decision(session, path).outcome
    }
}

fn unknown_decision() -> SaveDecision {
    SaveDecision {
        outcome: SaveOutcome::Unknown,
        provenance: crate::Provenance::Unknown,
        read_base: None,
        base_rev: None,
        intervening: 0,
    }
}

/// Session key resolution from an already-resolved environment map (§4.6
/// step 1): `SHEAF_SESSION` first, then `SHEAF_ACTOR`.
pub fn resolve_session_key(env: &HashMap<String, String>) -> Option<String> {
    env.get("SHEAF_SESSION")
        .filter(|s| !s.is_empty())
        .cloned()
        .or_else(|| {
            env.get("SHEAF_ACTOR")
                .filter(|s| !s.is_empty())
                .cloned()
        })
}

/// Parse a `/proc/<pid>/environ` blob (NUL-separated `KEY=VALUE`) and apply
/// the §4.6 step-1 resolution. Testable without touching `/proc`.
pub fn session_from_environ(environ: &[u8]) -> Option<String> {
    let mut env = HashMap::new();
    for entry in environ.split(|b| *b == 0) {
        if entry.is_empty() {
            continue;
        }
        if let Some((k, v)) = split_once(entry, b'=') {
            env.insert(
                String::from_utf8_lossy(k).into_owned(),
                String::from_utf8_lossy(v).into_owned(),
            );
        }
    }
    resolve_session_key(&env)
}

fn split_once(haystack: &[u8], needle: u8) -> Option<(&[u8], &[u8])> {
    let idx = haystack.iter().position(|b| *b == needle)?;
    Some((&haystack[..idx], &haystack[idx + 1..]))
}

/// Read the caller environment of `pid` from `/proc/<pid>/environ` and apply
/// the §4.6 step-1 resolution (same-user processes can read it on Linux).
/// Returns `None` when unavailable (non-Linux, permission, or no key set).
#[cfg(target_os = "linux")]
pub fn environ_session(pid: u32) -> Option<String> {
    let blob = std::fs::read(format!("/proc/{pid}/environ")).ok()?;
    session_from_environ(&blob)
}

/// Non-Linux stub: environment probing is `/proc`-based.
#[cfg(not(target_os = "linux"))]
pub fn environ_session(_pid: u32) -> Option<String> {
    None
}