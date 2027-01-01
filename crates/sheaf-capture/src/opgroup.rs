//! OpGroup tracker (design §4.4): when one session writes more than
//! `opgroup.min_files` distinct files within `opgroup.window_ms`, the per-save
//! Sheets join one OpGroup. Sheets stay per-file — the tracker never
//! coalesces saves — but display and undo treat a confirmed group as one unit.
//!
//! Group ids are assigned eagerly (a save that joins an open window records
//! the window's id) and confirmed or dissolved when the window flushes:
//!
//! * confirmed (`files > min_files`, strictly — the spec says *more than*
//!   `min_files`): keep the group association.
//! * dissolved: the runtime drops the group label; the Sheets behave as
//!   ordinary per-save Sheets.
//!
//! A window superseded by a later save in the same session (its fixed width
//! elapsed) is decided immediately and queued; [`OpGroupTracker::flush_due`]
//! and [`OpGroupTracker::flush_all`] drain the queue, so no Sheet is left with
//! a dangling group id.
//!
//! The tracker is time-source agnostic: callers pass monotonic milliseconds
//! (`now_ms`), which keeps grouping deterministic under test.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
};

/// What happened to one window at flush time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlushOutcome {
    /// The group id the window's Sheets were recorded with.
    pub group_id: u64,
    /// `true` when the window held more than `min_files` distinct files and
    /// the Sheets stay one unit; `false` when the group dissolved.
    pub confirmed: bool,
    /// Distinct files in the window.
    pub files: usize,
    /// Per-save Sheet ids, in save order (same file saved twice → two ids).
    pub sheets: Vec<u64>,
}

#[derive(Clone, Debug)]
struct Window {
    id: u64,
    started_ms: u64,
    files: HashSet<PathBuf>,
    sheets: Vec<u64>,
}

/// Tracks per-session save bursts and assigns OpGroup ids.
#[derive(Clone, Debug)]
pub struct OpGroupTracker {
    min_files: usize,
    window_ms: u64,
    windows: HashMap<String, Window>,
    decided: VecDeque<FlushOutcome>,
    next_id: u64,
}

impl OpGroupTracker {
    /// `min_files`/`window_ms` come from `[opgroup]` in the config (defaults
    /// 5 / 500 ms — see [`crate::CaptureOptions::default`]).
    pub fn new(min_files: usize, window_ms: u64) -> Self {
        Self {
            min_files,
            window_ms,
            windows: HashMap::new(),
            decided: VecDeque::new(),
            next_id: 1,
        }
    }

    /// Record a committed save (one Sheet for one file write). Returns the
    /// OpGroup id to stamp on the Sheet. The window opens at the session's
    /// first save in the burst and is fixed-width (`window_ms` from that
    /// first save); later saves inside the window join it. A save arriving
    /// after the window elapsed starts a new window and decides the old one
    /// (queued for the next flush).
    pub fn record(&mut self, session: &str, path: &Path, sheet_id: u64, now_ms: u64) -> u64 {
        let expired = match self.windows.get(session) {
            Some(w) => now_ms >= w.started_ms.saturating_add(self.window_ms),
            None => false,
        };
        if expired {
            let stale = self.windows.remove(session).expect("checked above");
            self.decided.push_back(self.decide(stale));
        }
        let window = self
            .windows
            .entry(session.to_string())
            .or_insert_with(|| {
                let id = self.next_id;
                self.next_id += 1;
                Window {
                    id,
                    started_ms: now_ms,
                    files: HashSet::new(),
                    sheets: Vec::new(),
                }
            });
        window.files.insert(path.to_path_buf());
        window.sheets.push(sheet_id);
        window.id
    }

    /// Flush every window whose fixed width has elapsed (`now_ms >= started +
    /// window_ms`), plus any window already decided by a superseding save.
    /// Windows are decided once and removed.
    pub fn flush_due(&mut self, now_ms: u64) -> Vec<FlushOutcome> {
        let due: Vec<String> = self
            .windows
            .iter()
            .filter(|(_, w)| now_ms >= w.started_ms.saturating_add(self.window_ms))
            .map(|(session, _)| session.clone())
            .collect();
        let mut out: Vec<FlushOutcome> = self.decided.drain(..).collect();
        for session in due {
            if let Some(w) = self.windows.remove(&session) {
                out.push(self.decide(w));
            }
        }
        out
    }

    /// Flush all open windows immediately (shutdown, or a runtime that drives
    /// grouping to completion), plus any already-decided windows.
    pub fn flush_all(&mut self) -> Vec<FlushOutcome> {
        let sessions: Vec<String> = self.windows.keys().cloned().collect();
        let mut out: Vec<FlushOutcome> = self.decided.drain(..).collect();
        for session in sessions {
            if let Some(w) = self.windows.remove(&session) {
                out.push(self.decide(w));
            }
        }
        out
    }

    fn decide(&self, w: Window) -> FlushOutcome {
        FlushOutcome {
            group_id: w.id,
            confirmed: w.files.len() > self.min_files,
            files: w.files.len(),
            sheets: w.sheets,
        }
    }
}