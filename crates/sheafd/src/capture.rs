//! Capture event processing: the store-facing side of the capture contract.
//!
//! The runtime is single-threaded: every [`CaptureEvent`] is planned against
//! the store's [`Timeline`] and committed through [`Store::commit`] before
//! the sink acknowledges it.
//!
//! # Retention (no data loss)
//!
//! A sink success acknowledges *only* a durable commit. **Every** failure —
//! transient or structural — returns `Err` and the exact event is retained
//! (in [`CapturePending`] and, per the backend contract, on the backend
//! side) until its commit succeeds or the user explicitly discards it via
//! `discard_pending`. A later overwrite can erase the only observed image,
//! so an uncommitted observation is never acknowledged, and statistics or
//! logs are reporting only — never a substitute for the durable image. The
//! daemon never claims that newer disk state protects older observed bytes.
//!
//! # Frozen rename images
//!
//! When processing reads a rename's destination image, that image is frozen
//! with the retained operation ([`RetainedCapture::frozen`]): retry
//! re-delivers the exact frozen bytes and the destination is never re-read
//! after a failed attempt — a newer write must not silently substitute the
//! observed image.
//!
//! # Fatal commit uncertainty
//!
//! A commit failure that may have left a durable WAL write without a
//! confirmed timeline application (or a WAL/blob failure mid-execute) sets
//! [`RuntimeStats::commit_uncertain`]: further commits are refused (never
//! blindly retried against a stale `next_lsn`), events are retained, and
//! reads keep being served under the lock until an operator intervenes.
//! Preflight rejections (drift, validation) wrote nothing and stay retryable.
//!
//! # FileId rules (§3.7, §4.5)
//!
//! * **Upsert** on an untracked or tracked-file path: `plan_capture_with_read`
//!   (a tracked path keeps its FileId; an untracked path gets a fresh one —
//!   unless the runtime's §3.7 rule 3 reuse table holds a fresh Unlink for
//!   it, which revives that FileId via `plan_capture_reusing`).
//! * **Upsert** where a tracked *directory* sits: the directory entry is
//!   unlinked and the file captured as a fresh FileId in one transaction.
//! * **Remove** of a tracked file: `plan_unlink`, unless the path already
//!   holds a file again (path reuse, §3.7): then the current image is
//!   captured onto the same FileId. Of a tracked empty directory: a manual
//!   `Unlink` DirOp (the content mask is untouched). A committed Unlink of
//!   a tracked file path is remembered in the runtime's bounded reuse table
//!   (§3.7 rule 3, `identity.reuse_window_ms`); a Rename onto the path, a
//!   Mkdir at the path, or a mutation clears its entry.
//! * **Mkdir**: a fresh tracked-directory DirOp; where a tracked *file*
//!   sits, its path is unlinked (content stays recoverable) and the
//!   directory linked, in one transaction.
//! * **Rename** onto a tracked destination (pattern 8): overwrite
//!   precedence wins before the rename cookie — the destination keeps its
//!   FileId and records the moved content, the source is unlinked, both in
//!   **one transaction**. Rename to an untracked destination (pattern 7):
//!   `plan_move` keeps the source FileId (cookie path).
//! * **Tracked-directory rename**: every tracked entry at `from` or beneath
//!   it moves in one atomic `plan_move_dir` transaction (descendant Move
//!   transaction, §3.7); live occupants at or under the destination are
//!   refused safely before planning.
//! * Bulk captures: `CaptureMeta::op_group` is stamped onto every per-file
//!   Sheet of the event, preserving per-file Sheets inside one OpGroup.
//!   Runtime grouping (§4.4): successful non-empty per-session capture
//!   commits are recorded into the runtime's `OpGroupTracker` via
//!   [`OpGroupDrive`]; the runtime flushes windows at the idle deadline and
//!   before mutation and persists confirmed windows through
//!   `Store::confirm_op_group` (authoritative membership; the real group id
//!   comes from the OpGroup record's Lsn). Tracker-internal window ids are
//!   never stamped on Sheets; dissolved windows need no action (their
//!   Sheets stay ordinary per-save Sheets); no-op captures never count as
//!   writes.
//!
//! # Provenance (§4.6 total table)
//!
//! Translated into the core's explicit [`ReadBase`] provenance: only
//! [`Provenance::Authoritative`] may auto-merge; a [`Provenance::Hint`] base
//! is recorded (`ReadBase::Hint` — a stale save becomes a `STALE_WRITE`
//! Sheet carrying the hint base) and never merged; [`Provenance::Unknown`]
//! is explicit `ReadBase::Ambiguous` (blind writer-wins, `parents =
//! current`). Non-authoritative bases with content are reported as
//! uncertain (counter + structured log).

use std::collections::{BTreeMap, VecDeque};
use std::io;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use sheaf_capture::opgroup::OpGroupTracker;
use sheaf_capture::{CaptureEvent, CaptureMeta, CaptureSink, Provenance};
use sheaf_core::blob::{BlobHash, hash_bytes};
use sheaf_core::chapter::SessionKey;
use sheaf_core::classify::{ClassifyRules, classify};
use sheaf_core::dirop::{EntryKind, RelPath};
use sheaf_core::ids::{ActorId, FileId, Lsn};
use sheaf_core::mask::Mask;
use sheaf_core::pathmap::{DirBuildError, PathState};
use sheaf_core::sheet::{Sheet, SheetFlags, SheetPayload};
use sheaf_core::timeline::{
    DEFAULT_FILE_MODE, PlanCtx, Planned, ReadBase, TimelineError,
};
use sheaf_core::txn::{DirPlan, FilePlan, TxnKind, TxnPlan};
use sheaf_store::exec::ExecError;
use sheaf_store::fs::PERMISSION_MASK;
use sheaf_store::record::{AnnotationRecord, AnnotationTarget, Record};
use sheaf_store::store::{Store, StoreError};

/// Hard bound on image reads during event processing: content sizes are
/// bounded safely, never read without limit.
pub const MAX_IMAGE_BYTES: u64 = 256 * 1024 * 1024;

/// Runtime capture/commit counters, reported by `status`. Counters are
/// reporting only — retention is [`CapturePending`], never these.
#[derive(Clone, Debug, Default)]
pub struct RuntimeStats {
    /// Successful store commits driven by capture events and mutations.
    pub commits: u64,
    /// The `TxnId` of the most recent commit.
    pub last_commit_lsn: Option<Lsn>,
    /// Events acknowledged (durable commit or explicit resolution).
    pub events_processed: u64,
    /// Events retained for retry (never acknowledged while uncommitted).
    pub events_deferred: u64,
    /// Captures whose non-authoritative base carried content (§4.6 report).
    pub uncertain_provenance: u64,
    /// Bytes committed through captures.
    pub bytes_captured: u64,
    /// Set when a commit may have left a durable WAL write without a
    /// confirmed timeline application (or failed mid-execute). All further
    /// commits are refused until an operator intervenes; reads keep serving
    /// under the lock.
    pub commit_uncertain: bool,
    /// Recent secret-scan warnings recorded at capture time when
    /// `[secrets].scan = true` (§8.2). Never stores secret text.
    pub secret_warnings: Vec<crate::privacy::SecretWarning>,
}

/// A frozen observed image of a rename destination, read before planning.
/// The retained operation re-delivers these exact bytes on retry; the
/// destination is never re-read after a failed attempt (a newer write must
/// not silently substitute the observed image).
#[derive(Clone, Debug)]
pub struct FrozenImage {
    pub bytes: Vec<u8>,
    pub is_symlink: bool,
    pub mode: u32,
}

/// A retained capture observation: the event plus the frozen destination
/// image (if its processing read one — renames only).
#[derive(Clone, Debug)]
pub struct RetainedCapture {
    pub event: CaptureEvent,
    pub frozen: Option<FrozenImage>,
}

/// §4.4 OpGroup orchestration inputs: the runtime's tracker plus a
/// monotonic-millisecond clock. The tracker is time-source agnostic; the
/// runtime supplies its own clock. `None` for consumers that do not group
/// (one-shot CLI import).
pub struct OpGroupDrive<'a> {
    pub tracker: &'a mut OpGroupTracker,
    pub now_ms: u64,
}

/// Cap on the §3.7 rule 3 reuse table: beyond it the oldest entries are
/// dropped (the configured window bounds their useful life anyway).
pub const REUSE_TABLE_CAP: usize = 4096;

/// A recently unlinked path awaiting possible revival (§3.7 identity rule
/// 3): the unlinked FileId and the monotonic ms of its committed Unlink.
#[derive(Clone, Debug)]
struct ReuseEntry {
    file: FileId,
    at_ms: u64,
}

/// The runtime-owned bounded table of committed Unlinks eligible for path
/// reuse: `path -> (FileId, monotonic ms)`. Entries expire on lookup against
/// the configured window, are consumed on use, and structural changes clear
/// affected entries — the table never revives across a user-visible
/// structural change. Bounded by [`REUSE_TABLE_CAP`] (oldest dropped).
#[derive(Clone, Debug, Default)]
pub struct PathReuseTable {
    entries: BTreeMap<RelPath, ReuseEntry>,
}

impl PathReuseTable {
    /// Number of live entries (reports and tests).
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` when no entry is remembered.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Remember a committed Unlink at `now_ms`. At the cap the oldest entry
    /// (by recorded time, ties broken by FileId) is dropped.
    pub fn remember(&mut self, path: RelPath, file: FileId, now_ms: u64) {
        if self.entries.len() >= REUSE_TABLE_CAP {
            let oldest = self
                .entries
                .iter()
                .map(|(path, entry)| (entry.at_ms, entry.file, path))
                .min()
                .map(|(_, _, path)| path.clone());
            if let Some(oldest) = oldest {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(path, ReuseEntry { file, at_ms: now_ms });
    }

    /// Remove the entry for `path` (a structural change touched it).
    fn remove(&mut self, path: &RelPath) -> Option<ReuseEntry> {
        self.entries.remove(path)
    }

    /// Clear every entry (the runtime's mutation barrier: no revival may
    /// cross a user-visible structural change).
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

/// §3.7 identity rule 3 orchestration inputs: the runtime's bounded reuse
/// table, the configured window (`identity.reuse_window_ms`; `0` disables
/// reuse), and the same injected monotonic-millisecond clock as
/// [`OpGroupDrive`], so tests are deterministic. `None` for consumers that
/// do not reuse (one-shot CLI import, `process_event_unretained`).
pub struct ReuseDrive<'a> {
    pub table: &'a mut PathReuseTable,
    pub window_ms: u64,
    pub now_ms: u64,
}

impl ReuseDrive<'_> {
    /// Record a committed Unlink of a tracked file path. A zero window
    /// disables reuse: nothing is recorded.
    pub fn remember(&mut self, path: RelPath, file: FileId) {
        if self.window_ms == 0 {
            return;
        }
        self.table.remember(path, file, self.now_ms);
    }

    /// Consume the entry for `path`: `Some(file)` when the entry exists and
    /// is younger than the window; `None` when absent, when expired (an
    /// expired entry is removed here), or when the window is zero.
    pub fn take(&mut self, path: &RelPath) -> Option<FileId> {
        if self.window_ms == 0 {
            return None;
        }
        let entry = self.table.remove(path)?;
        let age = self.now_ms.saturating_sub(entry.at_ms);
        (age < self.window_ms).then_some(entry.file)
    }

    /// Clear the entry for `path` (a Rename moved something onto it, a
    /// Mkdir created it).
    pub fn clear(&mut self, path: &RelPath) {
        self.table.remove(path);
    }
}

/// Minimum interval between repeated log lines when the same retained FIFO
/// head keeps failing on retry, preventing unbounded `sheafd.log` growth.
const RETAINED_FAIL_LOG_INTERVAL: Duration = Duration::from_secs(30);

/// Retained-but-uncommitted capture events, in arrival order.
///
/// The exact event is retained until its commit succeeds or the user
/// explicitly discards it ([`discard_oldest`](CapturePending::discard_oldest)
/// via the `discard_pending` protocol method). Events are processed
/// head-first in arrival order: a failure at the head stops the queue, so no
/// newer observation ever commits over an uncommitted older one. Rename
/// events carry their frozen destination image ([`RetainedCapture::frozen`]).
#[derive(Clone, Debug, Default)]
pub struct CapturePending {
    events: VecDeque<RetainedCapture>,
    last_fail_log: Option<Instant>,
    suppressed_fail_logs: u64,
}

impl CapturePending {
    /// An empty retention queue.
    pub fn new() -> Self {
        CapturePending::default()
    }

    /// The number of retained events.
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// `true` when nothing is retained.
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Explicit user rejection: discards and returns the oldest `count`
    /// retained observations. The retention guarantee ends for them here.
    pub fn discard_oldest(&mut self, count: usize) -> Vec<RetainedCapture> {
        let n = count.min(self.events.len());
        if n > 0 {
            self.last_fail_log = None;
            self.suppressed_fail_logs = 0;
        }
        (0..n).filter_map(|_| self.events.pop_front()).collect()
    }

    /// Returns `Some(suppressed_count)` when a repeated retained-head failure
    /// should be logged now, or `None` when suppressed by the rate limit.
    fn should_log_retained_failure(&mut self) -> Option<u64> {
        let now = Instant::now();
        match self.last_fail_log {
            Some(prev) if now.duration_since(prev) < RETAINED_FAIL_LOG_INTERVAL => {
                self.suppressed_fail_logs = self.suppressed_fail_logs.saturating_add(1);
                None
            }
            _ => {
                let suppressed = std::mem::take(&mut self.suppressed_fail_logs);
                self.last_fail_log = Some(now);
                Some(suppressed)
            }
        }
    }

    fn reset_failure_log(&mut self) {
        self.last_fail_log = None;
        self.suppressed_fail_logs = 0;
    }

    /// Inspection for `status`: a short description of every retained event.
    pub fn describe(&self) -> Vec<String> {
        self.events
            .iter()
            .map(|retained| {
                let frozen = if retained.frozen.is_some() {
                    " (frozen image retained)"
                } else {
                    ""
                };
                format!(
                    "{} {}{frozen}",
                    event_kind(&retained.event),
                    event_paths(&retained.event)
                )
            })
            .collect()
    }
}

/// A stable event-kind name for reports.
pub(crate) fn event_kind(event: &CaptureEvent) -> &'static str {
    match event {
        CaptureEvent::Upsert { .. } => "upsert",
        CaptureEvent::Remove { .. } => "remove",
        CaptureEvent::Rename { .. } => "rename",
        CaptureEvent::Mkdir { .. } => "mkdir",
    }
}

/// A bounded description of an event's paths (never its bytes).
pub(crate) fn event_paths(event: &CaptureEvent) -> String {
    match event {
        CaptureEvent::Upsert { path, .. }
        | CaptureEvent::Remove { path, .. }
        | CaptureEvent::Mkdir { path, .. } => path.display().to_string(),
        CaptureEvent::Rename { from, to, .. } => {
            format!("{} -> {}", from.display(), to.display())
        }
    }
}

/// A failure to process a capture event: the event is retained (never
/// acknowledged) and reported with a stable reason.
struct CaptureFailure {
    reason: &'static str,
    detail: String,
}

impl CaptureFailure {
    fn new(reason: &'static str, detail: impl Into<String>) -> Self {
        CaptureFailure {
            reason,
            detail: detail.into(),
        }
    }

    fn into_io(self) -> io::Error {
        io::Error::new(
            io::ErrorKind::Other,
            format!("{}: {}", self.reason, self.detail),
        )
    }
}

impl From<TimelineError> for CaptureFailure {
    fn from(err: TimelineError) -> Self {
        CaptureFailure::new("state_unavailable", format!("timeline state: {err}"))
    }
}

impl From<DirBuildError> for CaptureFailure {
    fn from(err: DirBuildError) -> Self {
        CaptureFailure::new("dir_build_failed", format!("dir build: {err}"))
    }
}

/// Processes one capture event: retains it, retries the retained queue
/// head-first, plans the event against the timeline, and commits it through
/// the store, synchronously. `Ok(())` means the observation is durable;
/// `Err` means it is retained (the backend keeps and retries it per the
/// capture contract) — nothing uncommitted is ever acknowledged.
///
/// `opgroups` carries the §4.4 runtime grouping drive (tracker + clock);
/// `None` disables recording (one-shot consumers do not group).
/// `reuse` carries the §3.7 rule 3 path-reuse drive (table + window +
/// clock); `None` disables reuse entirely.
pub fn process_event(
    store: &mut Store,
    stats: &mut RuntimeStats,
    pending: &mut CapturePending,
    event: CaptureEvent,
    mut opgroups: Option<&mut OpGroupDrive>,
    mut reuse: Option<&mut ReuseDrive>,
) -> io::Result<()> {
    // Fatal commit uncertainty: refuse everything, retain, and never retry
    // against a stale next_lsn.
    if stats.commit_uncertain {
        stats.events_deferred += 1;
        tracing::error!(
            "store commit state is uncertain; capture processing halted under the lock"
        );
        return Err(io::Error::new(
            io::ErrorKind::Other,
            "store commit state is uncertain; event retained",
        ));
    }
    // Retry retained events first (the backend retries the failed head while
    // it stays retained; newer events only arrive once it succeeds).
    if let Err(failure) = drain_queue(
        store,
        stats,
        pending,
        opgroups.as_deref_mut(),
        reuse.as_deref_mut(),
    ) {
        stats.events_deferred += 1;
        if let Some(suppressed) = pending.should_log_retained_failure() {
            tracing::error!(
                reason = failure.reason,
                detail = %failure.detail,
                retained = pending.len(),
                suppressed,
                "retained capture event still failing; queue blocked until committed or discarded"
            );
        }
        return Err(failure.into_io());
    }
    // The queue settled: process the incoming event, retaining it on failure.
    let mut frozen = None;
    match try_process(store, stats, &event, &mut frozen, opgroups, reuse.as_deref_mut()) {
        Ok(()) => {
            stats.events_processed += 1;
            Ok(())
        }
        Err(failure) => {
            pending.events.push_back(RetainedCapture { event, frozen });
            stats.events_deferred += 1;
            tracing::error!(
                reason = failure.reason,
                detail = %failure.detail,
                retained = pending.len(),
                "capture event retained until committed or explicitly discarded"
            );
            Err(failure.into_io())
        }
    }
}

/// Same as [`process_event`], but without the shared retention queue: a
/// failed event goes back to the caller as `Err` (the caller retains and
/// retries, per the capture contract). For one-shot consumers that own
/// their error handling (the CLI base import through the simple
/// [`CaptureBridge::new`]). Durable-commit semantics are identical: `Ok(())`
/// means the observation is durable. The caller's retention cannot carry a
/// frozen rename image: the backend re-derives it (the daemon path retains
/// images through [`process_event`]).
pub fn process_event_unretained(
    store: &mut Store,
    stats: &mut RuntimeStats,
    event: CaptureEvent,
    opgroups: Option<&mut OpGroupDrive>,
) -> io::Result<()> {
    if stats.commit_uncertain {
        stats.events_deferred += 1;
        tracing::error!(
            "store commit state is uncertain; capture processing halted under the lock"
        );
        return Err(io::Error::new(
            io::ErrorKind::Other,
            "store commit state is uncertain; event not committed",
        ));
    }
    let mut frozen = None;
    // Path reuse never runs here: the CLI one-shot import does not group
    // or reuse (§3.7 rule 3 is daemon-runtime behaviour only).
    match try_process(store, stats, &event, &mut frozen, opgroups, None) {
        Ok(()) => {
            stats.events_processed += 1;
            Ok(())
        }
        Err(failure) => {
            stats.events_deferred += 1;
            tracing::error!(
                reason = failure.reason,
                detail = %failure.detail,
                "capture event failed; the caller retains it (no daemon queue)"
            );
            Err(failure.into_io())
        }
    }
}

/// Processes the retained queue head-first; stops (and reports) at the first
/// failure so ordering is never violated. A retained rename re-delivers its
/// frozen destination image exactly (never re-read).
fn drain_queue(
    store: &mut Store,
    stats: &mut RuntimeStats,
    pending: &mut CapturePending,
    mut opgroups: Option<&mut OpGroupDrive>,
    mut reuse: Option<&mut ReuseDrive>,
) -> Result<(), CaptureFailure> {
    while let Some(head) = pending.events.front_mut() {
        match try_process(
            store,
            stats,
            &head.event,
            &mut head.frozen,
            opgroups.as_deref_mut(),
            reuse.as_deref_mut(),
        ) {
            Ok(()) => {
                pending.events.pop_front();
                pending.reset_failure_log();
                stats.events_processed += 1;
            }
            Err(failure) => return Err(failure),
        }
    }
    Ok(())
}

fn try_process(
    store: &mut Store,
    stats: &mut RuntimeStats,
    event: &CaptureEvent,
    frozen: &mut Option<FrozenImage>,
    opgroups: Option<&mut OpGroupDrive>,
    reuse: Option<&mut ReuseDrive>,
) -> Result<(), CaptureFailure> {
    // Capture events carry the raw `st_mode` (file-type bits included); the
    // timeline records permission bits only, as the store's Fs does.
    match event {
        CaptureEvent::Upsert {
            path,
            bytes,
            is_symlink,
            mode,
            meta,
        } => handle_upsert(
            store,
            stats,
            path,
            bytes,
            *is_symlink,
            *mode & PERMISSION_MASK,
            meta,
            opgroups,
            reuse,
        ),
        CaptureEvent::Remove { path, meta } => {
            handle_remove(store, stats, path, meta, opgroups, reuse)
        }
        CaptureEvent::Rename { from, to, meta } => {
            handle_rename(store, stats, from, to, meta, frozen, opgroups, reuse)
        }
        CaptureEvent::Mkdir { path, mode, meta } => {
            handle_mkdir(store, stats, path, *mode & PERMISSION_MASK, meta, reuse)
        }
    }
}

// ---------------------------------------------------------------------------
// Event handlers
// ---------------------------------------------------------------------------

fn handle_upsert(
    store: &mut Store,
    stats: &mut RuntimeStats,
    path: &Path,
    bytes: &[u8],
    is_symlink: bool,
    mode: u32,
    meta: &CaptureMeta,
    opgroups: Option<&mut OpGroupDrive>,
    mut reuse: Option<&mut ReuseDrive>,
) -> Result<(), CaptureFailure> {
    if bytes.len() as u64 > MAX_IMAGE_BYTES {
        return Err(CaptureFailure::new(
            "image_too_large",
            format!("image of {} bytes exceeds the {} byte bound", bytes.len(), MAX_IMAGE_BYTES),
        ));
    }
    let rel = rel_path(path)?;
    match path_state(store)?.owner(&rel) {
        None => {
            // §3.7 identity rule 3: a path unlinked within
            // `identity.reuse_window_ms` keeps its FileId (the runtime's
            // bounded table; the entry is consumed on use).
            if let Some(file) = reuse.as_mut().and_then(|drive| drive.take(&rel)) {
                return capture_file_reusing(
                    store,
                    stats,
                    &rel,
                    bytes,
                    is_symlink,
                    mode,
                    meta,
                    opgroups,
                    file,
                );
            }
            capture_file(store, stats, &rel, bytes, is_symlink, mode, meta, opgroups)
        }
        Some(file) => {
            let entry = entry_kind(store, file)?;
            match entry {
                EntryKind::File => {
                    capture_file(store, stats, &rel, bytes, is_symlink, mode, meta, opgroups)
                }
                EntryKind::Dir => {
                    replace_dir_with_file(store, stats, file, &rel, bytes, is_symlink, mode, meta, opgroups)
                }
            }
        }
    }
}

fn handle_remove(
    store: &mut Store,
    stats: &mut RuntimeStats,
    path: &Path,
    meta: &CaptureMeta,
    opgroups: Option<&mut OpGroupDrive>,
    mut reuse: Option<&mut ReuseDrive>,
) -> Result<(), CaptureFailure> {
    let rel = rel_path(path)?;
    match path_state(store)?.owner(&rel) {
        None => Ok(()), // untracked path: nothing tracked to update
        Some(file) => match entry_kind(store, file)? {
            EntryKind::File => {
                // Path reuse (§3.7): the path already holds a file again, so
                // this was an unlink and re-create of the same path (a
                // materialization exchange, `git checkout`, a backup-by-rename
                // save). The FileId is kept and the current image is captured
                // against its projection — a no-op when they are equal.
                if holds_file_image(store.root(), &rel)? {
                    let (bytes, is_symlink, mode) = read_disk_image(store.root(), &rel)?;
                    return capture_file(store, stats, &rel, &bytes, is_symlink, mode, meta, opgroups);
                }
                let ctx = plan_base(store);
                let planned = store
                    .timeline()
                    .plan_unlink(0, &rel, &ctx)
                    .map_err(plan_err)?;
                commit_planned_with_actor(store, stats, planned, meta.actor.as_deref())?;
                // §3.7 identity rule 3: remember the unlinked FileId for
                // the reuse window (the runtime's bounded table).
                if let Some(drive) = reuse.as_deref_mut() {
                    drive.remember(rel.clone(), file);
                }
                Ok(())
            }
            EntryKind::Dir => {
                // Path reuse / rapid replacement (e.g. `rm -rf dir && cp -r src dir`
                // or `rm -rf dir && mkdir dir`): if a directory already exists
                // at `rel` on disk, the path is still a live directory (already
                // tracked as `EntryKind::Dir`) — no-op. If a file/symlink took
                // its place, record the kind change directly.
                if holds_dir(store.root(), &rel)? {
                    return Ok(());
                }
                if holds_file_image(store.root(), &rel)? {
                    let (bytes, is_symlink, mode) = read_disk_image(store.root(), &rel)?;
                    return replace_dir_with_file(
                        store, stats, file, &rel, &bytes, is_symlink, mode, meta, opgroups,
                    );
                }
                // The directory is genuinely gone: record its Unlink in the
                // WAL. Capture transactions observe what the tool already did
                // and never materialize `DirStep`s onto the worktree.
                let txn = store.next_lsn();
                let dir_mask = store.timeline().dir_mask(0)?;
                let op = store.timeline().dir_log().unlink(txn + 1, file, &dir_mask)?;
                let planned = Planned {
                    plan: TxnPlan {
                        id: txn,
                        kind: TxnKind::Capture,
                        view: 0,
                        files: Vec::new(),
                        dir: DirPlan {
                            off: Vec::new(),
                            on: vec![op.id],
                        },
                        writes: Vec::new(),
                        dirs: Vec::new(),
                    },
                    sheets: Vec::new(),
                    dirops: vec![op],
                    blobs: Vec::new(),
                    cascade: None,
                    session: None,
                    compact: None,
                    regenesis: None,
                };
                commit_planned_with_actor(store, stats, planned, meta.actor.as_deref())
            }
        },
    }
}

fn handle_mkdir(
    store: &mut Store,
    stats: &mut RuntimeStats,
    path: &Path,
    mode: u32,
    meta: &CaptureMeta,
    mut reuse: Option<&mut ReuseDrive>,
) -> Result<(), CaptureFailure> {
    let rel = rel_path(path)?;
    // A mkdir at the path ends any pending reuse for it (§3.7 rule 3: the
    // table must never revive across a structural change).
    if let Some(drive) = reuse.as_deref_mut() {
        drive.clear(&rel);
    }
    // If the directory already vanished or was replaced by a file before this
    // Mkdir observation drained (e.g. rapid `mkdir d && rmdir d`), skip it —
    // capture never resurrects removed directories or conflicts with a file.
    if !holds_dir(store.root(), &rel)? {
        return Ok(());
    }
    match path_state(store)?.owner(&rel) {
        None => link_dir(store, stats, &rel, mode, meta),
        Some(file) => match entry_kind(store, file)? {
            EntryKind::Dir => Ok(()), // already tracked: idempotent re-observation
            EntryKind::File => unlink_and_link_dir(store, stats, file, &rel, mode, meta),
        },
    }
}

fn handle_rename(
    store: &mut Store,
    stats: &mut RuntimeStats,
    from: &Path,
    to: &Path,
    meta: &CaptureMeta,
    frozen: &mut Option<FrozenImage>,
    opgroups: Option<&mut OpGroupDrive>,
    mut reuse: Option<&mut ReuseDrive>,
) -> Result<(), CaptureFailure> {
    let from_rel = rel_path(from)?;
    let to_rel = rel_path(to)?;
    if from_rel == to_rel {
        return Ok(());
    }
    // A rename moving something ONTO the path ends any pending reuse for
    // it (§3.7 rule 3: the table must never revive across a structural
    // change).
    if let Some(drive) = reuse.as_deref_mut() {
        drive.clear(&to_rel);
    }
    let paths = path_state(store)?;
    let src = paths.owner(&from_rel);
    let dst = paths.owner(&to_rel);

    // Tracked-directory rename (spec: descendant Move transaction): every
    // tracked entry at `from` or beneath it moves in one atomic transaction,
    // preserving each FileId's identity. Live occupants at or under the
    // destination are refused safely before planning.
    let src_is_dir = match src {
        Some(file) => entry_kind(store, file)? == EntryKind::Dir,
        None => false,
    };
    let has_tracked_children = paths
        .iter()
        .any(|(_, entry)| entry.path != from_rel && entry.path.starts_with(&from_rel));
    if src_is_dir || has_tracked_children {
        let occupied = paths.owner(&to_rel).is_some()
            || paths
                .iter()
                .any(|(_, entry)| entry.path.starts_with(&to_rel) && entry.path != to_rel);
        if occupied {
            return Err(CaptureFailure::new(
                "rename_destination_occupied",
                format!("rename {from_rel} -> {to_rel}: destination has a live occupant"),
            ));
        }
        let ctx = plan_base(store);
        let mut planned = store
            .timeline()
            .plan_move_dir(0, &from_rel, &to_rel, &ctx)
            .map_err(plan_err)?;
        // Capture observes a rename the tool already completed on disk: do not
        // ask the executor to preflight-verify or rmdir/mkdir on the worktree
        // (avoids preflight drift if `from` was immediately recreated).
        planned.plan.dirs.clear();
        return commit_planned_with_actor(store, stats, planned, meta.actor.as_deref());
    }

    // File renames whose content is captured at the destination freeze the
    // observed destination image BEFORE planning (retry re-delivers it
    // exactly; a replaced destination is never re-read). Structural cases
    // (plan_move/plan_move_dir) carry no destination image.
    let dst_is_tracked_file = match dst {
        Some(file) => entry_kind(store, file)? == EntryKind::File,
        None => false,
    };
    if dst_is_tracked_file && frozen.is_none() {
        *frozen = Some(read_frozen_image(store, &to_rel)?);
    }

    match (src, dst) {
        (Some(_src_file), Some(_dst_file)) => {
            // Pattern 8 (§4.5): tracked destination overwrite wins before the
            // rename cookie. The destination keeps its FileId and records the
            // moved content; the source is unlinked. One transaction.
            rename_overwrite(store, stats, &from_rel, &to_rel, meta, frozen.as_ref(), opgroups)
        }
        (Some(_src_file), None) => {
            // Pattern 7: rename cookie — keep the source FileId, move the path.
            let ctx = plan_base(store);
            let planned = store
                .timeline()
                .plan_move(0, &from_rel, &to_rel, &ctx)
                .map_err(plan_err)?;
            commit_planned_with_actor(store, stats, planned, meta.actor.as_deref())
        }
        (None, Some(_dst_file)) => {
            // Untracked source renamed over a tracked destination: capture the
            // destination's new (untracked) content from the frozen image
            // (never re-read); the source was never tracked.
            let (bytes, is_symlink, mode) = match frozen.as_ref() {
                Some(image) => (image.bytes.clone(), image.is_symlink, image.mode),
                None => read_disk_image(store.root(), &to_rel)?,
            };
            capture_file(store, stats, &to_rel, &bytes, is_symlink, mode, meta, opgroups)
        }
        (None, None) => Ok(()), // nothing tracked at either end
    }
}

// ---------------------------------------------------------------------------
// Planning primitives
// ---------------------------------------------------------------------------

/// Captures `bytes` at `rel` through [`sheaf_core::timeline::Timeline::plan_capture_with_read`],
/// translating provenance through the §4.6 total table (see module docs).
/// Successful non-empty per-session commits are recorded into the §4.4
/// runtime grouping drive.
fn apply_persistent_redaction<'a>(
    store: &Store,
    bytes: &'a [u8],
    is_symlink: bool,
) -> std::borrow::Cow<'a, [u8]> {
    if is_symlink || !store.gen_dir().join("rules").exists() {
        return std::borrow::Cow::Borrowed(bytes);
    }
    let rules = sheaf_store::purge::RedactionRuleSet::load(store.gen_dir());
    if rules.rules.is_empty() {
        return std::borrow::Cow::Borrowed(bytes);
    }
    let mut owned = bytes.to_vec();
    if rules.apply(&mut owned) > 0 {
        std::borrow::Cow::Owned(owned)
    } else {
        std::borrow::Cow::Borrowed(bytes)
    }
}

fn scan_captured_secrets(
    store: &Store,
    stats: &mut RuntimeStats,
    rel: &RelPath,
    bytes: &[u8],
    is_symlink: bool,
    sheet_ids: &[u64],
) {
    if is_symlink || !store.config().secrets.scan || sheet_ids.is_empty() {
        return;
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return;
    };
    let sheet_id = *sheet_ids.last().unwrap();
    for (rule, line) in crate::privacy::scan_text_for_secrets(text) {
        tracing::warn!(
            path = rel.as_str(),
            sheet = sheet_id,
            rule = %rule,
            line,
            "secret detected at capture time; run `sheaf purge` to redact"
        );
        if stats.secret_warnings.len() >= 100 {
            stats.secret_warnings.remove(0);
        }
        stats.secret_warnings.push(crate::privacy::SecretWarning {
            path: rel.as_str().to_owned(),
            sheet_id,
            rule,
            line,
        });
    }
}

fn capture_file(
    store: &mut Store,
    stats: &mut RuntimeStats,
    rel: &RelPath,
    bytes: &[u8],
    is_symlink: bool,
    mode: u32,
    meta: &CaptureMeta,
    opgroups: Option<&mut OpGroupDrive>,
) -> Result<(), CaptureFailure> {
    let effective = apply_persistent_redaction(store, bytes, is_symlink);
    let actor = actor_id(store, meta)?;
    let session = meta.session.clone().map(SessionKey);
    let read = read_base_for(stats, meta);
    let ctx = plan_base(store);
    let mut planned = store
        .timeline()
        .plan_capture_with_read(
            0,
            rel,
            effective.as_ref(),
            is_symlink,
            mode,
            actor,
            session.as_ref(),
            read,
            &ctx,
        )
        .map_err(plan_err)?;
    stamp_op_group(&mut planned, meta.op_group);
    stats.bytes_captured += effective.len() as u64;
    let sheet_ids: Vec<u64> = planned.sheets.iter().map(|sheet| sheet.id).collect();
    commit_planned(store, stats, planned)?;
    scan_captured_secrets(store, stats, rel, effective.as_ref(), is_symlink, &sheet_ids);
    record_opgroup_capture(opgroups, meta, Path::new(rel.as_str()), &sheet_ids);
    Ok(())
}

/// §3.7 identity rule 3 revival: capture onto the unlinked `file`'s FileId
/// at `rel` through [`sheaf_core::timeline::Timeline::plan_capture_reusing`].
/// The reuse-table entry was consumed by the caller; provenance translation
/// and grouping recording match [`capture_file`].
#[allow(clippy::too_many_arguments)]
fn capture_file_reusing(
    store: &mut Store,
    stats: &mut RuntimeStats,
    rel: &RelPath,
    bytes: &[u8],
    is_symlink: bool,
    mode: u32,
    meta: &CaptureMeta,
    opgroups: Option<&mut OpGroupDrive>,
    file: FileId,
) -> Result<(), CaptureFailure> {
    let effective = apply_persistent_redaction(store, bytes, is_symlink);
    let actor = actor_id(store, meta)?;
    let session = meta.session.clone().map(SessionKey);
    let read = read_base_for(stats, meta);
    let ctx = plan_base(store);
    let mut planned = store
        .timeline()
        .plan_capture_reusing(
            0,
            rel,
            file,
            effective.as_ref(),
            is_symlink,
            mode,
            actor,
            session.as_ref(),
            read,
            &ctx,
        )
        .map_err(plan_err)?;
    stamp_op_group(&mut planned, meta.op_group);
    stats.bytes_captured += effective.len() as u64;
    let sheet_ids: Vec<u64> = planned.sheets.iter().map(|sheet| sheet.id).collect();
    commit_planned(store, stats, planned)?;
    scan_captured_secrets(store, stats, rel, effective.as_ref(), is_symlink, &sheet_ids);
    record_opgroup_capture(opgroups, meta, Path::new(rel.as_str()), &sheet_ids);
    Ok(())
}

/// Pattern 8 in one transaction: capture the moved content at the tracked
/// destination (destination FileId preserved), then unlink the source, with
/// Lsn ids continued across both plans. The destination image comes from
/// the frozen observation (never re-read: a newer write must not substitute
/// the observed image).
fn rename_overwrite(
    store: &mut Store,
    stats: &mut RuntimeStats,
    from_rel: &RelPath,
    to_rel: &RelPath,
    meta: &CaptureMeta,
    frozen: Option<&FrozenImage>,
    opgroups: Option<&mut OpGroupDrive>,
) -> Result<(), CaptureFailure> {
    let (bytes, is_symlink, mode) = match frozen {
        Some(image) => (image.bytes.clone(), image.is_symlink, image.mode),
        None => read_disk_image(store.root(), to_rel)?,
    };
    let actor = actor_id(store, meta)?;
    let session = meta.session.clone().map(SessionKey);
    let read = read_base_for(stats, meta);
    let txn = store.next_lsn();
    let ctx1 = plan_base(store);
    let mut planned1 = store
        .timeline()
        .plan_capture_with_read(
            0,
            to_rel,
            &bytes,
            is_symlink,
            mode,
            actor,
            session.as_ref(),
            read,
            &ctx1,
        )
        .map_err(plan_err)?;
    stamp_op_group(&mut planned1, meta.op_group);
    stats.bytes_captured += bytes.len() as u64;
    // The unlink continues the record sequence after the capture's records.
    let used = (planned1.sheets.len() + planned1.dirops.len()) as Lsn;
    let ctx2 = PlanCtx::new(txn + used)
        .with_blobs(store.blobs())
        .with_timestamp(now_ns());
    let planned2 = store
        .timeline()
        .plan_unlink(0, from_rel, &ctx2)
        .map_err(plan_err)?;
    let merged = merge_planned(planned1, planned2);
    let sheet_ids: Vec<u64> = merged.sheets.iter().map(|sheet| sheet.id).collect();
    commit_planned_with_actor(store, stats, merged, meta.actor.as_deref())?;
    record_opgroup_capture(opgroups, meta, Path::new(to_rel.as_str()), &sheet_ids);
    Ok(())
}

/// Links a fresh tracked directory (Mkdir on an untracked path).
/// Capture transactions never materialize `DirStep`s onto the worktree.
fn link_dir(
    store: &mut Store,
    stats: &mut RuntimeStats,
    rel: &RelPath,
    _mode: u32,
    meta: &CaptureMeta,
) -> Result<(), CaptureFailure> {
    let txn = store.next_lsn();
    let dir_mask = store.timeline().dir_mask(0)?;
    let file = store.timeline().last_file_id() + 1;
    let op = store
        .timeline()
        .dir_log()
        .link(txn + 1, file, rel.clone(), EntryKind::Dir, &dir_mask)?;
    let planned = Planned {
        plan: TxnPlan {
            id: txn,
            kind: TxnKind::Capture,
            view: 0,
            files: Vec::new(),
            dir: DirPlan {
                off: Vec::new(),
                on: vec![op.id],
            },
            writes: Vec::new(),
            dirs: Vec::new(),
        },
        sheets: Vec::new(),
        dirops: vec![op],
        blobs: Vec::new(),
        cascade: None,
        session: None,
        compact: None,
        regenesis: None,
    };
    commit_planned_with_actor(store, stats, planned, meta.actor.as_deref())
}

/// Kind change file -> dir (Mkdir on a tracked file path): unlink the file's
/// path (its content mask stays recoverable) and link the directory, one
/// transaction.
fn unlink_and_link_dir(
    store: &mut Store,
    stats: &mut RuntimeStats,
    file: u64,
    rel: &RelPath,
    _mode: u32,
    meta: &CaptureMeta,
) -> Result<(), CaptureFailure> {
    let txn = store.next_lsn();
    let dir_mask = store.timeline().dir_mask(0)?;
    let unlink_op = store.timeline().dir_log().unlink(txn + 1, file, &dir_mask)?;
    let dir_file = store.timeline().last_file_id() + 1;
    let link_op = store
        .timeline()
        .dir_log()
        .link(txn + 2, dir_file, rel.clone(), EntryKind::Dir, &dir_mask)?;
    let planned = Planned {
        plan: TxnPlan {
            id: txn,
            kind: TxnKind::Capture,
            view: 0,
            files: Vec::new(),
            dir: DirPlan {
                off: Vec::new(),
                on: vec![unlink_op.id, link_op.id],
            },
            writes: Vec::new(),
            dirs: Vec::new(),
        },
        sheets: Vec::new(),
        dirops: vec![unlink_op, link_op],
        blobs: Vec::new(),
        cascade: None,
        session: None,
        compact: None,
        regenesis: None,
    };
    commit_planned_with_actor(store, stats, planned, meta.actor.as_deref())
}

/// Kind change dir -> file (Upsert on a tracked directory path): unlink the
/// directory entry and capture the file as a fresh FileId, one transaction.
/// Records are assembled manually because `plan_capture_with_read` refuses
/// paths owned by a directory entry; ids stay contiguous (`TxnBegin`,
/// unlink, content, mode, link). The manual capture is blind (empty
/// parents): a kind change never auto-merges under any provenance.
#[allow(clippy::too_many_arguments)]
fn replace_dir_with_file(
    store: &mut Store,
    stats: &mut RuntimeStats,
    dir_file: u64,
    rel: &RelPath,
    bytes: &[u8],
    is_symlink: bool,
    mode: u32,
    meta: &CaptureMeta,
    opgroups: Option<&mut OpGroupDrive>,
) -> Result<(), CaptureFailure> {
    let txn = store.next_lsn();
    let dir_mask = store.timeline().dir_mask(0)?;
    let unlink_op = store
        .timeline()
        .dir_log()
        .unlink(txn + 1, dir_file, &dir_mask)?;
    let actor = actor_id(store, meta)?;
    let kind = classify(rel, bytes, is_symlink, &ClassifyRules::default());
    let blob = hash_bytes(bytes);
    let file = store.timeline().last_file_id() + 1;
    let timestamp_ns = now_ns();

    let mut next = txn + 2;
    let content = Sheet {
        id: next,
        file_id: file,
        parents: Mask::new(),
        actor,
        op_group: meta.op_group,
        flags: SheetFlags::NONE,
        stale_base: None,
        timestamp_ns,
        payload: SheetPayload::Whole {
            blob,
            size: bytes.len() as u64,
            kind,
        },
    };
    let content_id = content.id;
    let mut sheets = vec![content];
    let mut on = vec![content_id];
    next += 1;
    if mode != DEFAULT_FILE_MODE {
        let mut parents = Mask::new();
        parents.insert(content_id);
        sheets.push(Sheet {
            id: next,
            file_id: file,
            parents,
            actor,
            op_group: meta.op_group,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns,
            payload: SheetPayload::Meta { mode },
        });
        on.push(next);
        next += 1;
    }
    let link_op = store
        .timeline()
        .dir_log()
        .link(next, file, rel.clone(), EntryKind::File, &dir_mask)?;
    let planned = Planned {
        plan: TxnPlan {
            id: txn,
            kind: TxnKind::Capture,
            view: 0,
            files: vec![FilePlan {
                file,
                off: Vec::new(),
                on,
            }],
            dir: DirPlan {
                off: Vec::new(),
                on: vec![unlink_op.id, link_op.id],
            },
            writes: Vec::new(),
            dirs: Vec::new(),
        },
        sheets,
        dirops: vec![unlink_op, link_op],
        blobs: vec![(blob, bytes.to_vec())],
        cascade: None,
        session: None,
        compact: None,
        regenesis: None,
    };
    stats.bytes_captured += bytes.len() as u64;
    let sheet_ids: Vec<u64> = planned.sheets.iter().map(|sheet| sheet.id).collect();
    commit_planned(store, stats, planned)?;
    record_opgroup_capture(opgroups, meta, Path::new(rel.as_str()), &sheet_ids);
    Ok(())
}

// ---------------------------------------------------------------------------
// Composition, provenance, and helpers
// ---------------------------------------------------------------------------

/// Merges two plans of the same transaction whose Lsn sequences were already
/// continued (the second was planned with `next_lsn = first.next_lsn + first
/// record count`). Used for the one-transaction rename-overwrite.
fn merge_planned(a: Planned, b: Planned) -> Planned {
    debug_assert_eq!(a.plan.id, b.plan.id);
    debug_assert_eq!(a.plan.view, b.plan.view);
    let mut blobs: BTreeMap<BlobHash, Vec<u8>> = BTreeMap::new();
    for (hash, bytes) in a.blobs.into_iter().chain(b.blobs) {
        blobs.entry(hash).or_insert(bytes);
    }
    Planned {
        plan: TxnPlan {
            id: a.plan.id,
            kind: a.plan.kind,
            view: a.plan.view,
            files: a.plan.files.into_iter().chain(b.plan.files).collect(),
            dir: DirPlan {
                off: a.plan.dir.off.into_iter().chain(b.plan.dir.off).collect(),
                on: a.plan.dir.on.into_iter().chain(b.plan.dir.on).collect(),
            },
            writes: a.plan.writes.into_iter().chain(b.plan.writes).collect(),
            dirs: a.plan.dirs.into_iter().chain(b.plan.dirs).collect(),
        },
        sheets: a.sheets.into_iter().chain(b.sheets).collect(),
        dirops: a.dirops.into_iter().chain(b.dirops).collect(),
        blobs: blobs.into_iter().collect(),
        cascade: a.cascade.or(b.cascade),
        session: a.session.or(b.session),
        compact: None,
        regenesis: None,
    }
}

/// Stamps a bulk-capture OpGroup onto every per-file Sheet of the plan.
fn stamp_op_group(planned: &mut Planned, op_group: Option<u64>) {
    if let Some(group) = op_group {
        for sheet in &mut planned.sheets {
            sheet.op_group = Some(group);
        }
    }
}

/// §4.6 total-table translation of capture provenance into the core's
/// explicit read-base provenance:
///
/// | Base           | Recorded as                              |
/// |----------------|------------------------------------------|
/// | authoritative  | `ReadBase::Authoritative` (auto-merge allowed) |
/// | hint           | `ReadBase::Hint` (recorded, never merged; a stale save becomes a `STALE_WRITE` Sheet carrying the hint base) |
/// | unknown        | `ReadBase::Ambiguous` (blind writer-wins, `parents = current`) |
///
/// Non-authoritative bases that carry content are reported as uncertain
/// (counter + structured log). Reporting never substitutes for the durable
/// record the core makes.
fn read_base_for<'a>(stats: &mut RuntimeStats, meta: &'a CaptureMeta) -> Option<ReadBase<'a>> {
    let base = meta.read_base.as_ref();
    match meta.provenance {
        Provenance::Authoritative => base.map(ReadBase::Authoritative),
        Provenance::Hint => match base {
            Some(mask) => {
                if !mask.is_empty() {
                    stats.uncertain_provenance += 1;
                    tracing::warn!(
                        provenance = "hint",
                        "non-authoritative read base recorded; it will never auto-merge"
                    );
                }
                Some(ReadBase::Hint(mask))
            }
            None => Some(ReadBase::Ambiguous),
        },
        Provenance::Unknown => {
            if base.is_some_and(|mask| !mask.is_empty()) {
                stats.uncertain_provenance += 1;
                tracing::warn!(
                    provenance = "unknown",
                    "read base present without authoritative provenance; recorded as ambiguous (blind writer-wins)"
                );
            }
            Some(ReadBase::Ambiguous)
        }
    }
}

fn actor_id(store: &mut Store, meta: &CaptureMeta) -> Result<ActorId, CaptureFailure> {
    let name = match meta.actor.as_deref() {
        Some(name) if !name.is_empty() => name,
        _ => "unknown",
    };
    // Durable intern (the store persists the registry before the in-memory
    // intern): on failure the event is retained, never a fabricated actor.
    store.intern_actor(name).map_err(|err| {
        CaptureFailure::new(
            "actor_intern_failed",
            format!("actor registration failed: {err}"),
        )
    })
}

fn commit_planned(
    store: &mut Store,
    stats: &mut RuntimeStats,
    planned: Planned,
) -> Result<(), CaptureFailure> {
    commit_planned_with_actor(store, stats, planned, None)
}

fn commit_planned_with_actor(
    store: &mut Store,
    stats: &mut RuntimeStats,
    planned: Planned,
    actor_name: Option<&str>,
) -> Result<(), CaptureFailure> {
    if planned.is_empty() {
        return Ok(());
    }
    let dir_mask: Mask = if !planned.dirops.is_empty() && planned.sheets.is_empty() {
        planned.dirops.iter().map(|op| op.id).collect()
    } else {
        Mask::new()
    };
    let attr_actor = (!dir_mask.is_empty())
        .then(|| actor_name.filter(|n| !n.is_empty() && *n != "unknown"))
        .flatten()
        .map(str::to_owned);
    if let Some(ref name) = attr_actor {
        store.intern_actor(name).map_err(|err| {
            CaptureFailure::new(
                "actor_intern_failed",
                format!("actor registration failed: {err}"),
            )
        })?;
    }
    match store.commit(planned) {
        Ok(report) => {
            stats.commits += 1;
            stats.last_commit_lsn = Some(report.txn);
            for drift in &report.drift {
                tracing::warn!(
                    path = %drift.path,
                    "capture commit met a concurrent writer; the path was left untouched"
                );
            }
        }
        Err(err) => {
            if classify_commit_uncertain(&err) {
                stats.commit_uncertain = true;
                tracing::error!(
                    error = %err,
                    "commit left the store in an uncertain state; mutations halted under the lock"
                );
            }
            return Err(CaptureFailure::new("commit_failed", err.to_string()));
        }
    }
    if let Some(name) = attr_actor {
        let mut metadata = BTreeMap::new();
        metadata.insert("actor".to_owned(), name);
        let ann = AnnotationRecord {
            target: AnnotationTarget::DirOps(dir_mask),
            external_ref: None,
            metadata,
        };
        if let Err(err) = store.publish_metadata(Record::Annotation(ann)) {
            if classify_commit_uncertain(&err) {
                stats.commit_uncertain = true;
                tracing::error!(
                    error = %err,
                    "dirop annotation left the store in an uncertain state; mutations halted under the lock"
                );
            }
            return Err(CaptureFailure::new(
                "dirop_annotation_failed",
                err.to_string(),
            ));
        }
    }
    Ok(())
}

/// `true` when a commit failure may have left a durable WAL write without a
/// confirmed timeline application (or a WAL/blob failure mid-execute). Such
/// failures halt further commits: retrying against a possibly stale
/// `next_lsn` is never blind-safe. Preflight rejections (drift, validation)
/// wrote nothing and stay retryable.
pub(crate) fn classify_commit_uncertain(err: &StoreError) -> bool {
    match err {
        // WAL durable, timeline application failed: ids may desync.
        StoreError::Timeline(_) => true,
        // Direct WAL/blob failures: publication state unknown.
        StoreError::Wal(_) | StoreError::Blob(_) => true,
        // Mid-execute WAL/blob/materialization failures (the pre-WAL
        // validation failures — drift, missing blobs, Lsn mismatches — wrote
        // nothing; Materialize runs only after TxnBegin is durably published).
        StoreError::Exec(ExecError::Wal(_) | ExecError::Blob(_) | ExecError::Materialize(_)) => {
            true
        }
        _ => false,
    }
}

fn plan_base(store: &Store) -> PlanCtx<'_> {
    store.plan_ctx().with_timestamp(now_ns())
}

fn plan_err(err: sheaf_core::timeline::PlanError) -> CaptureFailure {
    CaptureFailure::new("plan_refused", err.to_string())
}

fn rel_path(path: &Path) -> Result<RelPath, CaptureFailure> {
    sheaf_core::path_policy::normalize_native_rel_path(path).map_err(|err| {
        if err.reason.contains("UTF-8") {
            CaptureFailure::new("path_not_utf8", err.to_string())
        } else {
            CaptureFailure::new("invalid_path", format!("invalid capture path: {err}"))
        }
    })
}

fn path_state(store: &Store) -> Result<Arc<PathState>, CaptureFailure> {
    store
        .timeline()
        .path_state_arc(0)
        .map_err(|err| CaptureFailure::from(err))
}

fn entry_kind(store: &Store, file: u64) -> Result<EntryKind, CaptureFailure> {
    path_state(store)?
        .get(file)
        .map(|entry| entry.entry)
        .ok_or_else(|| {
            CaptureFailure::new("state_unavailable", format!("file {file} is not a live path entry"))
        })
}

/// Whether `rel` currently holds a regular file or symlink (never followed).
/// Absence is `false`; any other stat failure fails the event (retained).
fn holds_file_image(root: &Path, rel: &RelPath) -> Result<bool, CaptureFailure> {
    let path = sheaf_core::path_policy::join_rel_path(root, rel);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => Ok(meta.is_file() || meta.file_type().is_symlink()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(CaptureFailure::new(
            "image_read_failed",
            format!("{}: {err}", path.display()),
        )),
    }
}

fn holds_dir(root: &Path, rel: &RelPath) -> Result<bool, CaptureFailure> {
    let path = sheaf_core::path_policy::join_rel_path(root, rel);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => Ok(meta.is_dir()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(CaptureFailure::new(
            "image_read_failed",
            format!("{}: {err}", path.display()),
        )),
    }
}

fn meta_mode_and_reparse(meta: &std::fs::Metadata) -> (u32, bool) {
    #[cfg(unix)]
    {
        (
            meta.permissions().mode() & PERMISSION_MASK,
            meta.file_type().is_symlink(),
        )
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        let is_reparse = meta.file_type().is_symlink()
            || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0;
        let mode = if is_reparse {
            0o777
        } else if meta.is_dir() {
            0o755
        } else {
            0o644
        };
        (mode, is_reparse)
    }
}

fn symlink_target_bytes(path: &Path) -> Result<Vec<u8>, CaptureFailure> {
    let target = std::fs::read_link(path)
        .map_err(|err| CaptureFailure::new("symlink_read_failed", format!("{path:?}: {err}")))?;
    #[cfg(unix)]
    let bytes = target.as_os_str().as_bytes().to_vec();
    #[cfg(windows)]
    let bytes = target
        .to_str()
        .map(|s| s.as_bytes().to_vec())
        .ok_or_else(|| {
            CaptureFailure::new(
                "symlink_read_failed",
                format!("{}: non-UTF-8 symlink target on Windows", path.display()),
            )
        })?;
    Ok(bytes)
}

/// Reads the current image at `rel` (bytes, symlink flag, permission bits).
/// Symlink "bytes" are the link target (§3.1). Bounded by [`MAX_IMAGE_BYTES`].
fn read_disk_image(root: &Path, rel: &RelPath) -> Result<(Vec<u8>, bool, u32), CaptureFailure> {
    let path = sheaf_core::path_policy::join_rel_path(root, rel);
    let meta = std::fs::symlink_metadata(&path).map_err(|err| {
        CaptureFailure::new(
            "image_read_failed",
            format!("{}: {err}", path.display()),
        )
    })?;
    let (mode, is_symlink) = meta_mode_and_reparse(&meta);
    if is_symlink {
        let bytes = symlink_target_bytes(&path)?;
        if bytes.len() as u64 > MAX_IMAGE_BYTES {
            return Err(CaptureFailure::new(
                "image_too_large",
                format!("symlink target of {} bytes exceeds the {} byte bound", bytes.len(), MAX_IMAGE_BYTES),
            ));
        }
        return Ok((bytes, true, mode));
    }
    if !meta.is_file() {
        return Err(CaptureFailure::new(
            "unsupported_file_kind",
            format!("{} is not a regular file or symlink", path.display()),
        ));
    }
    if meta.len() > MAX_IMAGE_BYTES {
        return Err(CaptureFailure::new(
            "image_too_large",
            format!("image of {} bytes exceeds the {} byte bound", meta.len(), MAX_IMAGE_BYTES),
        ));
    }
    let bytes = std::fs::read(&path)
        .map_err(|err| CaptureFailure::new("image_read_failed", format!("{}: {err}", path.display())))?;
    Ok((bytes, false, mode))
}

pub(crate) fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(0)
}

/// Monotonic-millisecond clock for the §4.4 OpGroup tracker (the tracker is
/// time-source agnostic; the runtime supplies this clock). Window
/// comparisons are relative only.
pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

/// §4.4: record a successful non-empty per-session capture into the runtime
/// grouping tracker (per-session per-file Sheet ids). The tracker's eager
/// window id is never stamped on the Sheet payload: confirmed membership is
/// authoritative via `Store::confirm_op_group` (the real group id comes from
/// the OpGroup record's Lsn), and no retroactive payload edits exist — so
/// dissolved windows leave ordinary per-save Sheets with no action.
/// No-op captures (empty sheet lists) never count as writes.
fn record_opgroup_capture(
    opgroups: Option<&mut OpGroupDrive>,
    meta: &CaptureMeta,
    path: &Path,
    sheet_ids: &[u64],
) {
    let Some(drive) = opgroups else { return };
    let Some(session) = meta.session.as_deref() else { return };
    if sheet_ids.is_empty() {
        return;
    }
    for id in sheet_ids {
        drive.tracker.record(session, path, *id, drive.now_ms);
    }
}

/// Reads and freezes the destination's observed image before planning.
/// The retained retry re-delivers these exact bytes; the destination is
/// never re-read after a failed attempt.
fn read_frozen_image(store: &Store, rel: &RelPath) -> Result<FrozenImage, CaptureFailure> {
    let (bytes, is_symlink, mode) = read_disk_image(store.root(), rel)?;
    Ok(FrozenImage {
        bytes,
        is_symlink,
        mode,
    })
}

// ---------------------------------------------------------------------------
// Sinks
// ---------------------------------------------------------------------------

/// The watcher-mode capture sink: events are processed synchronously on the
/// runtime thread and committed before the sink acknowledges them.
///
/// Constructors: [`CaptureBridge::new`] is the simple public form for
/// one-shot consumers (no shared retention queue — failures go back to the
/// caller); [`CaptureBridge::new_with_pending`] is the daemon-runtime form
/// (uncommitted events are retained in arrival order until committed or
/// explicitly discarded via `discard_pending`); [`CaptureBridge::new_tracked`]
/// additionally records successful per-session captures into the runtime's
/// §4.4 grouping tracker.
/// It can also carry the §3.7 rule 3 path-reuse table and window; a `None`
/// table disables reuse.
pub struct CaptureBridge<'a> {
    store: &'a mut Store,
    stats: &'a mut RuntimeStats,
    pending: Option<&'a mut CapturePending>,
    opgroups: Option<&'a mut OpGroupTracker>,
    reuse_table: Option<&'a mut PathReuseTable>,
    reuse_window_ms: u64,
}

impl<'a> CaptureBridge<'a> {
    /// Simple public constructor (frontend reuse, e.g. the CLI one-shot
    /// base import): no shared retention queue. A failed event is returned
    /// to the caller as `Err` — the caller's own error handling applies
    /// (the CLI import fails the command; a daemon start later completes
    /// reconciliation and re-derives anything uncommitted).
    pub fn new(store: &'a mut Store, stats: &'a mut RuntimeStats) -> Self {
        CaptureBridge {
            store,
            stats,
            pending: None,
            opgroups: None,
            reuse_table: None,
            reuse_window_ms: 0,
        }
    }

    /// Daemon-runtime constructor: shares the retention queue. Uncommitted
    /// events are retained (arrival order, FIFO) until committed or
    /// explicitly discarded via `discard_pending`.
    pub fn new_with_pending(
        store: &'a mut Store,
        stats: &'a mut RuntimeStats,
        pending: &'a mut CapturePending,
    ) -> Self {
        CaptureBridge {
            store,
            stats,
            pending: Some(pending),
            opgroups: None,
            reuse_table: None,
            reuse_window_ms: 0,
        }
    }

    /// Daemon-runtime constructor with §4.4 grouping: successful non-empty
    /// per-session capture commits are recorded into the runtime's tracker;
    /// the runtime flushes windows at the idle deadline and before mutation.
    /// `reuse_table`/`reuse_window_ms` carry the §3.7 rule 3 path-reuse
    /// state; a `None` table disables reuse.
    pub fn new_tracked(
        store: &'a mut Store,
        stats: &'a mut RuntimeStats,
        pending: &'a mut CapturePending,
        opgroups: &'a mut OpGroupTracker,
        reuse_table: Option<&'a mut PathReuseTable>,
        reuse_window_ms: u64,
    ) -> Self {
        CaptureBridge {
            store,
            stats,
            pending: Some(pending),
            opgroups: Some(opgroups),
            reuse_table,
            reuse_window_ms,
        }
    }
}

impl CaptureSink for CaptureBridge<'_> {
    fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
        let now = now_ms();
        let mut drive = self
            .opgroups
            .as_deref_mut()
            .map(|tracker| OpGroupDrive {
                tracker,
                now_ms: now,
            });
        let window_ms = self.reuse_window_ms;
        let mut reuse = self
            .reuse_table
            .as_deref_mut()
            .map(|table| ReuseDrive {
                table,
                window_ms,
                now_ms: now,
            });
        match self.pending.as_deref_mut() {
            Some(pending) => process_event(
                self.store,
                self.stats,
                pending,
                event,
                drive.as_mut(),
                reuse.as_mut(),
            ),
            None => process_event_unretained(self.store, self.stats, event, drive.as_mut()),
        }
    }
}

/// One capture event handed from the FUSE delivery loop to the store thread.
pub struct CaptureDelivery {
    pub event: CaptureEvent,
    /// Cross-module responder: the runtime (same crate, different module)
    /// completes the delivery with the durable commit result.
    pub reply: mpsc::Sender<io::Result<()>>,
}

/// The FUSE-mode capture sink: `capture` runs on the FUSE delivery loop
/// (never in a request handler), so it hands the event to the single store
/// thread over a channel and blocks until the durable commit result
/// arrives. The runtime's event loop drains the channel every iteration,
/// and the store thread's own filesystem traffic through the mount is
/// served by the FUSE dispatch thread, which never waits on deliveries.
pub struct FuseSinkBridge {
    tx: mpsc::Sender<CaptureDelivery>,
}

impl FuseSinkBridge {
    pub fn new(tx: mpsc::Sender<CaptureDelivery>) -> Self {
        FuseSinkBridge { tx }
    }
}

impl CaptureSink for FuseSinkBridge {
    fn capture(&mut self, event: CaptureEvent) -> io::Result<()> {
        let (reply_tx, reply_rx) = mpsc::channel();
        self.tx
            .send(CaptureDelivery {
                event,
                reply: reply_tx,
            })
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "daemon capture channel is closed",
                )
            })?;
        reply_rx.recv().map_err(|_| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "daemon capture reply was lost",
            )
        })?
    }
}

// ---------------------------------------------------------------------------
// Tests (§3.7 rule 3 reuse table and drive; injected clock — deterministic)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn p(text: &str) -> RelPath {
        RelPath::new(text).expect("test path is valid")
    }

    fn drive(table: &mut PathReuseTable, window_ms: u64, now_ms: u64) -> ReuseDrive<'_> {
        ReuseDrive {
            table,
            window_ms,
            now_ms,
        }
    }

    #[test]
    fn fresh_entry_revives_and_is_consumed() {
        let mut table = PathReuseTable::default();
        {
            let mut d = drive(&mut table, 2000, 1000);
            d.remember(p("a.txt"), 7);
            assert_eq!(d.take(&p("a.txt")), Some(7));
        }
        assert!(table.is_empty(), "the entry is consumed on use");
        {
            let mut d = drive(&mut table, 2000, 1000);
            assert_eq!(d.take(&p("a.txt")), None, "a consumed entry never repeats");
        }
    }

    #[test]
    fn expiry_boundary_is_inclusive_and_removes_the_entry() {
        let mut table = PathReuseTable::default();
        let mut d = drive(&mut table, 1, 1000);
        d.remember(p("fresh.txt"), 7);
        // Age 0 < window 1: still fresh.
        assert_eq!(d.take(&p("fresh.txt")), Some(7));

        d.remember(p("aged.txt"), 8);
        d.now_ms = 1001; // age 1 >= window 1: expired.
        assert_eq!(d.take(&p("aged.txt")), None);
        assert!(table.is_empty(), "expiry removes the entry on lookup");
    }

    #[test]
    fn zero_window_disables_reuse() {
        let mut table = PathReuseTable::default();
        {
            let mut d = drive(&mut table, 0, 1000);
            d.remember(p("a.txt"), 7);
        }
        assert!(table.is_empty(), "a zero window records nothing");
        // Even a directly recorded entry is refused while the window is zero.
        table.remember(p("b.txt"), 8, 1000);
        {
            let mut d = drive(&mut table, 0, 1000);
            assert_eq!(d.take(&p("b.txt")), None);
        }
    }

    #[test]
    fn clear_removes_only_the_named_path() {
        let mut table = PathReuseTable::default();
        let mut d = drive(&mut table, 2000, 1000);
        d.remember(p("a.txt"), 7);
        d.remember(p("b.txt"), 8);
        d.clear(&p("a.txt"));
        assert_eq!(d.take(&p("a.txt")), None);
        assert_eq!(d.take(&p("b.txt")), Some(8));
    }

    #[test]
    fn cap_drops_the_oldest_entry() {
        let mut table = PathReuseTable::default();
        for i in 0..REUSE_TABLE_CAP {
            table.remember(p(&format!("f{i}.txt")), i as u64, i as u64);
        }
        assert_eq!(table.len(), REUSE_TABLE_CAP);
        table.remember(p("overflow.txt"), 9999, REUSE_TABLE_CAP as u64);
        assert_eq!(table.len(), REUSE_TABLE_CAP, "the cap holds");
        let mut d = drive(&mut table, u64::MAX, REUSE_TABLE_CAP as u64 + 1);
        assert_eq!(d.take(&p("f0.txt")), None, "the oldest entry was dropped");
        assert_eq!(
            d.take(&p(&format!("f{}.txt", REUSE_TABLE_CAP - 1))),
            Some(REUSE_TABLE_CAP as u64 - 1)
        );
        assert_eq!(d.take(&p("overflow.txt")), Some(9999));
    }

    #[test]
    fn dir_remove_and_mkdir_handle_recreated_deleted_and_kind_changed_paths() {
        use std::path::PathBuf;
        use std::sync::Arc;
        use sheaf_store::fs::RealFs;

        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::create_dir_all(root.join("api/inventory")).unwrap();
        std::fs::write(root.join("api/inventory/a.txt"), b"v1").unwrap();

        Store::init(Arc::new(RealFs), &root).unwrap();
        let mut store = Store::open(Arc::new(RealFs), root.clone()).unwrap();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();

        // Track `api/inventory` as a directory.
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Mkdir {
                path: PathBuf::from("api/inventory"),
                mode: 0o755,
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("track dir");
        assert!(
            store
                .timeline()
                .path_state(0)
                .unwrap()
                .owner(&p("api/inventory"))
                .is_some()
        );

        // 1. Stale Remove while directory is non-empty on disk (rm -rf && cp -r):
        //    must succeed as a no-op without preflight drift or wedging pending.
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Remove {
                path: PathBuf::from("api/inventory"),
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("stale dir remove while recreated non-empty must not deadlock");
        assert!(pending.is_empty());
        assert!(root.join("api/inventory/a.txt").exists());

        // 2. Stale Remove while directory is empty on disk (rm -rf && mkdir):
        //    must NOT delete the recreated empty directory from disk.
        std::fs::remove_file(root.join("api/inventory/a.txt")).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Remove {
                path: PathBuf::from("api/inventory"),
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("stale dir remove while recreated empty must not rmdir");
        assert!(root.join("api/inventory").is_dir());

        // 3. Genuine Remove once absent on disk: actually unlinks from path_state.
        std::fs::remove_dir(root.join("api/inventory")).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Remove {
                path: PathBuf::from("api/inventory"),
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("genuine dir remove");
        assert!(
            store
                .timeline()
                .path_state(0)
                .unwrap()
                .owner(&p("api/inventory"))
                .is_none(),
            "dir Unlink DirOp must be turned ON so path_state clears"
        );

        // 4. Stale Mkdir for an already-removed directory: must NOT resurrect on disk.
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Mkdir {
                path: PathBuf::from("api/inventory"),
                mode: 0o755,
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("stale mkdir is no-op");
        assert!(!root.join("api/inventory").exists());

        // 5. Kind changes: dir -> file and file -> dir must cleanly update path_state.
        std::fs::create_dir(root.join("api/swap")).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Mkdir {
                path: PathBuf::from("api/swap"),
                mode: 0o755,
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("track swap dir");
        std::fs::remove_dir(root.join("api/swap")).unwrap();
        std::fs::write(root.join("api/swap"), b"now a file").unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Remove {
                path: PathBuf::from("api/swap"),
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("dir replaced by file");
        let ps = store.timeline().path_state(0).unwrap();
        let swap_id = ps.owner(&p("api/swap")).expect("swap tracked as file");
        assert_eq!(ps.get(swap_id).unwrap().entry, EntryKind::File);

        std::fs::remove_file(root.join("api/swap")).unwrap();
        std::fs::create_dir(root.join("api/swap")).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Mkdir {
                path: PathBuf::from("api/swap"),
                mode: 0o755,
                meta: CaptureMeta::default(),
            },
            None,
            None,
        )
        .expect("file replaced by dir");
        let ps = store.timeline().path_state(0).unwrap();
        let swap_id = ps.owner(&p("api/swap")).expect("swap tracked as dir");
        assert_eq!(ps.get(swap_id).unwrap().entry, EntryKind::Dir);
        assert!(pending.is_empty());
    }
}