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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::json;
use sheaf_capture::classifier::hard_ignored_rel;
use sheaf_capture::opgroup::OpGroupTracker;
use sheaf_capture::{BatchDeliveryResult, CaptureEvent, CaptureMeta, CaptureSink, Provenance};
use sheaf_core::blob::{BlobHash, hash_bytes, hash_hex};
use sheaf_core::chapter::SessionKey;
use sheaf_core::classify::{ClassifyRules, classify};
use sheaf_core::dirop::{DirOpKind, EntryKind, RelPath};
use sheaf_core::ids::{ActorId, DirOpId, FileId, Lsn, SheetId};
use sheaf_core::mask::Mask;
use sheaf_core::path_policy::join_rel_path;
use sheaf_core::pathmap::{DirBuildError, PathState};
use sheaf_core::sheet::{Sheet, SheetFlags, SheetPayload};
use sheaf_core::timeline::{
    DEFAULT_FILE_MODE, OpenConflict, PlanCtx, Planned, ReadBase, Timeline, TimelineError,
};
use sheaf_core::txn::{DirPlan, FilePlan, TxnKind, TxnPlan};
use sheaf_protocol::RpcError;
use sheaf_protocol::dto::{
    AttributionLeaseResult, ReconcileAndAttributeParams, ReconcileAndAttributeResult,
};
use sheaf_store::config::WatcherLeaseTrust;
use sheaf_store::exec::ExecError;
use sheaf_store::fs::PERMISSION_MASK;
use sheaf_store::record::{AnnotationRecord, AnnotationTarget, Record};
use sheaf_store::store::{Store, StoreError};

use crate::editor::DirtyBufferRegistry;
use crate::error::{invalid_params, io_error_to_rpc, store_error_to_rpc, store_uncertain_error};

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
        self.should_log_retained_failure_at(Instant::now())
    }

    fn should_log_retained_failure_at(&mut self, now: Instant) -> Option<u64> {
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
        if let Some(suppressed) = pending.should_log_retained_failure() {
            tracing::error!(
                retained = pending.len(),
                suppressed,
                "store commit state is uncertain; capture processing halted under the lock"
            );
        }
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
pub(crate) fn apply_persistent_redaction<'a>(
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
    actor_override: Option<String>,
    attribution_lease: Option<(&'a mut AttributionLeaseState, &'a DirtyBufferRegistry)>,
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
            actor_override: None,
            attribution_lease: None,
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
            actor_override: None,
            attribution_lease: None,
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
            actor_override: None,
            attribution_lease: None,
        }
    }

    /// Daemon-runtime constructor with §4.4 grouping and an explicit fallback
    /// attribution actor for watcher events carrying no actor.
    pub fn new_tracked_with_actor(
        store: &'a mut Store,
        stats: &'a mut RuntimeStats,
        pending: &'a mut CapturePending,
        opgroups: &'a mut OpGroupTracker,
        reuse_table: Option<&'a mut PathReuseTable>,
        reuse_window_ms: u64,
        actor: impl Into<String>,
    ) -> Self {
        Self::new_tracked(
            store,
            stats,
            pending,
            opgroups,
            reuse_table,
            reuse_window_ms,
        )
        .with_actor_override(actor)
    }

    /// Attaches a fallback actor override applied to capture events whose
    /// `CaptureMeta::actor` is unset or empty.
    pub fn with_actor_override(mut self, actor: impl Into<String>) -> Self {
        let actor = actor.into();
        if !actor.trim().is_empty() && actor != "unknown" {
            self.actor_override = Some(actor);
        }
        self
    }

    /// Attaches a Tier 2 attribution lease and dirty-buffer registry so each
    /// watcher event dynamically resolves its trusted actor or downgrades to
    /// `"unknown"` on conflicts or foreign dirty buffers.
    pub fn with_attribution_lease(
        mut self,
        lease: &'a mut AttributionLeaseState,
        dirty: &'a DirtyBufferRegistry,
    ) -> Self {
        self.attribution_lease = Some((lease, dirty));
        self
    }
}

impl CaptureSink for CaptureBridge<'_> {
    fn capture(&mut self, mut event: CaptureEvent) -> io::Result<()> {
        let mut lease_actor: Option<String> = None;
        let has_explicit_actor = event_meta(&event)
            .actor
            .as_deref()
            .is_some_and(|a| !a.is_empty() && a != "unknown");
        if !has_explicit_actor {
            if let Some((lease, dirty)) = self.attribution_lease.as_mut() {
                let trust = self.store.config().agents.watcher_lease_trust();
                let now = Instant::now();
                let timeline = self.store.timeline();
                let resolved = resolve_lease_actor_for_event(
                    *lease,
                    trust,
                    *dirty,
                    timeline,
                    &event,
                    now,
                );
                if let Some(actor) = resolved {
                    let lease_session = lease.active_lease().and_then(|l| l.session.clone());
                    let meta = event_meta_mut(&mut event);
                    meta.actor = Some(actor.clone());
                    if meta.session.is_none() {
                        meta.session = lease_session;
                    }
                    lease_actor = Some(actor);
                }
            } else if let Some(ref actor) = self.actor_override {
                let meta = event_meta_mut(&mut event);
                meta.actor = Some(actor.clone());
            }
        }

        let records_before = self.store.records().len();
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
        let result = match self.pending.as_deref_mut() {
            Some(pending) => process_event(
                self.store,
                self.stats,
                pending,
                event,
                drive.as_mut(),
                reuse.as_mut(),
            ),
            None => process_event_unretained(self.store, self.stats, event, drive.as_mut()),
        };
        if result.is_ok() {
            if let (Some(actor), Some((lease, _))) =
                (lease_actor.as_deref(), self.attribution_lease.as_mut())
            {
                let timeline = self.store.timeline();
                for entry in &self.store.records()[records_before..] {
                    if let Record::Sheet(sheet) = &entry.record {
                        if timeline.actors().name(sheet.actor) == Some(actor) {
                            lease.note_attributed_sheet(sheet.id);
                        }
                    }
                }
            }
        }
        result
    }

    fn capture_batch(&mut self, events: &[CaptureEvent]) -> BatchDeliveryResult {
        if events.len() <= 1 || self.store.config().storage.fsync == "always" {
            for (idx, event) in events.iter().enumerate() {
                if let Err(err) = self.capture(event.clone()) {
                    return BatchDeliveryResult::partial(idx, err);
                }
            }
            return BatchDeliveryResult::ok(events.len());
        }
        let records_before = self.store.records().len();
        let mut lease_actors: Vec<String> = Vec::new();
        self.store.set_capture_group_mode(true);
        for (idx, raw_event) in events.iter().enumerate() {
            let mut event = raw_event.clone();
            let has_explicit_actor = event_meta(&event)
                .actor
                .as_deref()
                .is_some_and(|a| !a.is_empty() && a != "unknown");
            if !has_explicit_actor {
                if let Some((lease, dirty)) = self.attribution_lease.as_mut() {
                    let trust = self.store.config().agents.watcher_lease_trust();
                    let now = Instant::now();
                    let timeline = self.store.timeline();
                    if let Some(actor) = resolve_lease_actor_for_event(
                        *lease, trust, *dirty, timeline, &event, now,
                    ) {
                        let lease_session =
                            lease.active_lease().and_then(|l| l.session.clone());
                        let meta = event_meta_mut(&mut event);
                        meta.actor = Some(actor.clone());
                        if meta.session.is_none() {
                            meta.session = lease_session;
                        }
                        if !lease_actors.contains(&actor) {
                            lease_actors.push(actor);
                        }
                    }
                } else if let Some(ref actor) = self.actor_override {
                    let meta = event_meta_mut(&mut event);
                    meta.actor = Some(actor.clone());
                }
            }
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
            let step_res = match self.pending.as_deref_mut() {
                Some(pending) => process_event(
                    self.store,
                    self.stats,
                    pending,
                    event,
                    drive.as_mut(),
                    reuse.as_mut(),
                ),
                None => process_event_unretained(self.store, self.stats, event, drive.as_mut()),
            };
            if let Err(err) = step_res {
                self.store.set_capture_group_mode(false);
                if let Err(flush_err) = self.store.flush_group_commit() {
                    if classify_commit_uncertain(&flush_err) {
                        self.stats.commit_uncertain = true;
                    }
                    return BatchDeliveryResult::partial(
                        0,
                        io::Error::other(format!("group commit flush failed: {flush_err}")),
                    );
                }
                if !lease_actors.is_empty() {
                    if let Some((lease, _)) = self.attribution_lease.as_mut() {
                        let timeline = self.store.timeline();
                        for entry in &self.store.records()[records_before..] {
                            if let Record::Sheet(sheet) = &entry.record {
                                if let Some(name) = timeline.actors().name(sheet.actor) {
                                    if lease_actors.iter().any(|a| a == name) {
                                        lease.note_attributed_sheet(sheet.id);
                                    }
                                }
                            }
                        }
                    }
                }
                return BatchDeliveryResult::partial(idx, err);
            }
        }
        self.store.set_capture_group_mode(false);
        if let Err(flush_err) = self.store.flush_group_commit() {
            if classify_commit_uncertain(&flush_err) {
                self.stats.commit_uncertain = true;
            }
            return BatchDeliveryResult::partial(
                0,
                io::Error::other(format!("group commit flush failed: {flush_err}")),
            );
        }
        if !lease_actors.is_empty() {
            if let Some((lease, _)) = self.attribution_lease.as_mut() {
                let timeline = self.store.timeline();
                for entry in &self.store.records()[records_before..] {
                    if let Record::Sheet(sheet) = &entry.record {
                        if let Some(name) = timeline.actors().name(sheet.actor) {
                            if lease_actors.iter().any(|a| a == name) {
                                lease.note_attributed_sheet(sheet.id);
                            }
                        }
                    }
                }
            }
        }
        BatchDeliveryResult::ok(events.len())
    }
}

fn event_meta(event: &CaptureEvent) -> &CaptureMeta {
    match event {
        CaptureEvent::Upsert { meta, .. }
        | CaptureEvent::Remove { meta, .. }
        | CaptureEvent::Rename { meta, .. }
        | CaptureEvent::Mkdir { meta, .. } => meta,
    }
}

fn event_meta_mut(event: &mut CaptureEvent) -> &mut CaptureMeta {
    match event {
        CaptureEvent::Upsert { meta, .. }
        | CaptureEvent::Remove { meta, .. }
        | CaptureEvent::Rename { meta, .. }
        | CaptureEvent::Mkdir { meta, .. } => meta,
    }
}

fn resolve_lease_actor_for_event(
    lease: &mut AttributionLeaseState,
    trust: WatcherLeaseTrust,
    dirty: &DirtyBufferRegistry,
    timeline: &Timeline,
    event: &CaptureEvent,
    now: Instant,
) -> Option<String> {
    match event {
        CaptureEvent::Upsert { path, .. }
        | CaptureEvent::Remove { path, .. }
        | CaptureEvent::Mkdir { path, .. } => {
            let rel = rel_path(path).ok();
            lease.active_actor_for_write(trust, dirty, timeline, rel.as_ref(), now)
        }
        CaptureEvent::Rename { from, to, .. } => {
            let from_rel = rel_path(from).ok();
            let to_rel = rel_path(to).ok();
            let a = lease.active_actor_for_write(trust, dirty, timeline, from_rel.as_ref(), now)?;
            let b = lease.active_actor_for_write(trust, dirty, timeline, to_rel.as_ref(), now)?;
            if a == b { Some(a) } else { None }
        }
    }
}

// ---------------------------------------------------------------------------
// Tier 1: Digest-verified attribution (`reconcile_and_attribute`)
// ---------------------------------------------------------------------------

/// Tier 1 digest-verified capture & attribution for `reconcile_and_attribute`.
///
/// Validates each expected write/delete path, checks `WatcherLeaseTrust`,
/// guards against foreign dirty buffers and open conflicts, verifies BLAKE3
/// digests against disk bytes, captures unsynced disk state directly (calling
/// `sync_observed` so `WatcherBackend` emits zero duplicate Sheets on the next
/// barrier), and retroactively annotates any matching just-captured `"unknown"`
/// Sheet or `DirOp::Unlink` via `Record::Annotation`.
#[allow(clippy::too_many_arguments)]
pub fn reconcile_expected_writes(
    store: &mut Store,
    dirty: &DirtyBufferRegistry,
    stats: &mut RuntimeStats,
    pending: &mut CapturePending,
    mut opgroups: Option<&mut OpGroupTracker>,
    mut reuse_table: Option<&mut PathReuseTable>,
    reuse_window_ms: u64,
    params: &ReconcileAndAttributeParams,
    sync_observed: &mut dyn FnMut(&Path),
) -> Result<ReconcileAndAttributeResult, RpcError> {
    if stats.commit_uncertain {
        return Err(store_uncertain_error());
    }
    if params.actor.trim().is_empty() || params.actor == "unknown" {
        return Err(invalid_params(
            "reconcile_and_attribute requires a non-empty, non-\"unknown\" actor",
            None,
        ));
    }

    let mut validated_writes: Vec<(RelPath, &str)> = Vec::with_capacity(params.expected_writes.len());
    for ew in &params.expected_writes {
        validated_writes.push((validate_store_rel_path(store, &ew.path)?, ew.blake3.as_str()));
    }
    let mut validated_deletes: Vec<RelPath> = Vec::new();
    if let Some(deletes) = &params.expected_deletes {
        validated_deletes.reserve(deletes.len());
        for raw in deletes {
            validated_deletes.push(validate_store_rel_path(store, raw)?);
        }
    }

    let now = now_ms();
    let mut op_drive = opgroups.as_deref_mut().map(|tracker| OpGroupDrive {
        tracker,
        now_ms: now,
    });
    let mut reuse_drive = reuse_table.as_deref_mut().map(|table| ReuseDrive {
        table,
        window_ms: reuse_window_ms,
        now_ms: now,
    });
    if let Err(failure) = drain_queue(
        store,
        stats,
        pending,
        op_drive.as_mut(),
        reuse_drive.as_mut(),
    ) {
        stats.events_deferred += 1;
        return Err(io_error_to_rpc("retained capture drain failed", failure.into_io()));
    }

    let trust = store.config().agents.watcher_lease_trust();
    let open_conflicts = store.timeline().open_conflicts(0).map_err(|err| RpcError {
        code: sheaf_protocol::codes::INTERNAL.to_owned(),
        message: format!("open conflicts unavailable: {err}"),
        data: None,
    })?;

    let mut acc = ReconcileAttrAcc::default();
    for (rel, expected_blake3) in validated_writes {
        reconcile_one_expected_write(
            store,
            dirty,
            stats,
            op_drive.as_mut(),
            reuse_drive.as_mut(),
            trust,
            &open_conflicts,
            params,
            &rel,
            expected_blake3,
            sync_observed,
            &mut acc,
        )?;
    }
    for rel in validated_deletes {
        reconcile_one_expected_delete(
            store,
            dirty,
            stats,
            op_drive.as_mut(),
            reuse_drive.as_mut(),
            trust,
            &open_conflicts,
            params,
            &rel,
            sync_observed,
            &mut acc,
        )?;
    }

    Ok(acc.into_result(store.root(), trust))
}

#[derive(Default)]
struct ReconcileAttrAcc {
    attributed_sheets: Vec<u64>,
    attributed_paths: Vec<String>,
    unmatched_paths: Vec<String>,
    deleted_paths: Vec<String>,
    ambiguous_paths: Vec<String>,
    unmatched_reasons: BTreeMap<String, String>,
    attributed_dirops: Vec<u64>,
    unattributed_sheets: Vec<u64>,
}

impl ReconcileAttrAcc {
    fn record_unmatched(&mut self, rel: &RelPath, reason: &str, ambiguous: bool) {
        push_unique_str(&mut self.unmatched_paths, rel.as_str());
        self.unmatched_reasons
            .insert(rel.as_str().to_owned(), reason.to_owned());
        if ambiguous {
            push_unique_str(&mut self.ambiguous_paths, rel.as_str());
        }
    }

    fn into_result(self, root: &Path, trust: WatcherLeaseTrust) -> ReconcileAndAttributeResult {
        let trust_str = match trust {
            WatcherLeaseTrust::Window => "window",
            WatcherLeaseTrust::DigestOnly => "digest_only",
            WatcherLeaseTrust::None => "none",
        };
        let mut extra = BTreeMap::new();
        extra.insert("trust_policy".to_owned(), json!(trust_str));
        if !self.ambiguous_paths.is_empty() {
            extra.insert("ambiguous_paths".to_owned(), json!(self.ambiguous_paths));
        }
        if !self.unmatched_reasons.is_empty() {
            extra.insert("unmatched_reasons".to_owned(), json!(self.unmatched_reasons));
        }
        if !self.attributed_dirops.is_empty() {
            extra.insert("attributed_dirops".to_owned(), json!(self.attributed_dirops));
        }
        if !self.unattributed_sheets.is_empty() {
            extra.insert("unattributed_sheets".to_owned(), json!(self.unattributed_sheets));
        }
        ReconcileAndAttributeResult {
            root: root.display().to_string(),
            attributed_sheets: self.attributed_sheets,
            attributed_paths: self.attributed_paths,
            unmatched_paths: self.unmatched_paths,
            deleted_paths: self.deleted_paths,
            extra,
        }
    }
}

fn unknown_capture_meta() -> CaptureMeta {
    CaptureMeta {
        actor: Some("unknown".to_owned()),
        session: None,
        read_base: None,
        op_group: None,
        provenance: Provenance::Unknown,
    }
}

fn attributed_capture_meta(params: &ReconcileAndAttributeParams) -> CaptureMeta {
    CaptureMeta {
        actor: Some(params.actor.clone()),
        session: params.session.clone(),
        read_base: None,
        op_group: None,
        provenance: Provenance::Unknown,
    }
}

#[allow(clippy::too_many_arguments)]
fn reconcile_one_expected_write(
    store: &mut Store,
    dirty: &DirtyBufferRegistry,
    stats: &mut RuntimeStats,
    mut op_drive: Option<&mut OpGroupDrive>,
    mut reuse_drive: Option<&mut ReuseDrive>,
    trust: WatcherLeaseTrust,
    open_conflicts: &[OpenConflict],
    params: &ReconcileAndAttributeParams,
    rel: &RelPath,
    expected_blake3: &str,
    sync_observed: &mut dyn FnMut(&Path),
    acc: &mut ReconcileAttrAcc,
) -> Result<(), RpcError> {
    if hard_ignored_rel(Path::new(rel.as_str())) {
        acc.record_unmatched(rel, "hard_ignored", false);
        return Ok(());
    }
    let abs = join_rel_path(store.root(), rel);
    match std::fs::symlink_metadata(&abs) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            acc.record_unmatched(rel, "not_found", false);
            return Ok(());
        }
        Err(e) => {
            return Err(io_error_to_rpc(
                "metadata probe failed during reconcile_and_attribute",
                e,
            ));
        }
        Ok(meta) if meta.is_dir() => {
            acc.record_unmatched(rel, "is_directory", false);
            return Ok(());
        }
        Ok(_) => {}
    }

    let (bytes, is_symlink, mode) = read_disk_image(store.root(), rel)
        .map_err(|f| io_error_to_rpc("disk read failed during reconcile_and_attribute", f.into_io()))?;
    let disk_hex = hash_hex(&hash_bytes(&bytes));
    let owner_fid = path_state(store)
        .map_err(|f| io_error_to_rpc("path state unavailable", f.into_io()))?
        .owner(rel);

    let refusal: Option<(&'static str, bool)> = if trust == WatcherLeaseTrust::None {
        Some(("trust_none", false))
    } else if has_foreign_dirty_buffer(store, dirty, rel, params.session.as_deref()) {
        Some(("foreign_dirty_buffer", true))
    } else if has_open_conflict(store, open_conflicts, rel, owner_fid) {
        Some(("open_conflict", true))
    } else if trust == WatcherLeaseTrust::DigestOnly && expected_blake3.is_empty() {
        Some(("missing_digest", true))
    } else if !expected_blake3.is_empty() && expected_blake3 != disk_hex {
        Some(("digest_mismatch", true))
    } else {
        None
    };

    if let Some((reason, is_ambiguous)) = refusal {
        if !view0_matches_disk(store, rel, &bytes, is_symlink, mode)? {
            let (new_sheets, _) = capture_upsert_disk(
                store,
                stats,
                rel,
                &bytes,
                is_symlink,
                mode,
                &unknown_capture_meta(),
                op_drive.as_deref_mut(),
                reuse_drive.as_deref_mut(),
            )?;
            for sid in new_sheets {
                push_unique_u64(&mut acc.unattributed_sheets, sid);
            }
            sync_observed(Path::new(rel.as_str()));
        }
        acc.record_unmatched(rel, reason, is_ambiguous);
        return Ok(());
    }

    if !view0_matches_disk(store, rel, &bytes, is_symlink, mode)? {
        let (new_sheets, new_dirops) = capture_upsert_disk(
            store,
            stats,
            rel,
            &bytes,
            is_symlink,
            mode,
            &attributed_capture_meta(params),
            op_drive,
            reuse_drive,
        )?;
        sync_observed(Path::new(rel.as_str()));
        for sid in new_sheets {
            push_unique_u64(&mut acc.attributed_sheets, sid);
        }
        for did in new_dirops {
            push_unique_u64(&mut acc.attributed_dirops, did);
        }
        push_unique_str(&mut acc.attributed_paths, rel.as_str());
        return Ok(());
    }

    attribute_existing_view0_write(store, owner_fid, rel, params, sync_observed, acc)
}

fn attribute_existing_view0_write(
    store: &mut Store,
    owner_fid: Option<FileId>,
    rel: &RelPath,
    params: &ReconcileAndAttributeParams,
    sync_observed: &mut dyn FnMut(&Path),
    acc: &mut ReconcileAttrAcc,
) -> Result<(), RpcError> {
    let Some(fid) = owner_fid else {
        acc.record_unmatched(rel, "state_unavailable", false);
        return Ok(());
    };
    let mask = store
        .timeline()
        .mask(0, fid)
        .map_err(|err| store_error_to_rpc(StoreError::Timeline(err)))?;
    let Some(latest_sid) = mask.max() else {
        acc.record_unmatched(rel, "empty_mask", false);
        return Ok(());
    };
    let Some(dag) = store.timeline().file_dag(fid) else {
        acc.record_unmatched(rel, "missing_dag", false);
        return Ok(());
    };
    let Some(latest_sheet) = dag.get(latest_sid) else {
        acc.record_unmatched(rel, "missing_sheet", false);
        return Ok(());
    };

    let eff_id = store.timeline().sheet_effective_actor(latest_sheet);
    match store.timeline().actors().name(eff_id) {
        Some(name) if name == params.actor => {
            sync_observed(Path::new(rel.as_str()));
            push_unique_u64(&mut acc.attributed_sheets, latest_sid);
            push_unique_str(&mut acc.attributed_paths, rel.as_str());
        }
        Some(name) if name != "unknown" => {
            acc.record_unmatched(rel, "foreign_actor", true);
        }
        None | Some(_) => {
            let mut to_annotate = vec![latest_sid];
            if matches!(latest_sheet.payload, SheetPayload::Meta { .. }) {
                if let Some(prev_sid) = mask.iter().filter(|&id| id < latest_sid).next_back() {
                    if let Some(prev_sheet) = dag.get(prev_sid) {
                        let prev_eff = store.timeline().sheet_effective_actor(prev_sheet);
                        let prev_is_unknown = store
                            .timeline()
                            .actors()
                            .name(prev_eff)
                            .is_none_or(|n| n == "unknown");
                        if prev_is_unknown && same_txn_records(store, prev_sid, latest_sid) {
                            to_annotate.insert(0, prev_sid);
                        }
                    }
                }
            }
            let dir_mask = same_txn_unattributed_dirops(store, &to_annotate, fid);
            store.intern_actor(&params.actor).map_err(store_error_to_rpc)?;
            let metadata = BTreeMap::from([
                ("actor".to_owned(), params.actor.clone()),
                (
                    "attribution_tier".to_owned(),
                    "reconcile_and_attribute".to_owned(),
                ),
            ]);
            let mut batch = vec![Record::Annotation(AnnotationRecord {
                target: AnnotationTarget::Sheets(to_annotate.iter().copied().collect()),
                external_ref: None,
                metadata: metadata.clone(),
            })];
            if !dir_mask.is_empty() {
                batch.push(Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::DirOps(dir_mask.clone()),
                    external_ref: None,
                    metadata,
                }));
            }
            store
                .publish_metadata_batch(&batch)
                .map_err(store_error_to_rpc)?;
            sync_observed(Path::new(rel.as_str()));
            for sid in to_annotate {
                push_unique_u64(&mut acc.attributed_sheets, sid);
            }
            for did in dir_mask.iter() {
                push_unique_u64(&mut acc.attributed_dirops, did);
            }
            push_unique_str(&mut acc.attributed_paths, rel.as_str());
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn reconcile_one_expected_delete(
    store: &mut Store,
    dirty: &DirtyBufferRegistry,
    stats: &mut RuntimeStats,
    op_drive: Option<&mut OpGroupDrive>,
    reuse_drive: Option<&mut ReuseDrive>,
    trust: WatcherLeaseTrust,
    open_conflicts: &[OpenConflict],
    params: &ReconcileAndAttributeParams,
    rel: &RelPath,
    sync_observed: &mut dyn FnMut(&Path),
    acc: &mut ReconcileAttrAcc,
) -> Result<(), RpcError> {
    if hard_ignored_rel(Path::new(rel.as_str())) {
        acc.record_unmatched(rel, "hard_ignored", false);
        return Ok(());
    }
    let abs = join_rel_path(store.root(), rel);
    match std::fs::symlink_metadata(&abs) {
        Ok(_) => {
            acc.record_unmatched(rel, "still_exists", true);
            return Ok(());
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(io_error_to_rpc(
                "metadata probe failed for delete during reconcile_and_attribute",
                e,
            ));
        }
    }

    let owner_fid = path_state(store)
        .map_err(|f| io_error_to_rpc("path state unavailable", f.into_io()))?
        .owner(rel);
    let unlinked_info = if owner_fid.is_none() {
        find_latest_unlinked_dirop(store, rel)
    } else {
        None
    };
    let relevant_fid = owner_fid.or_else(|| unlinked_info.map(|(_, fid)| fid));

    let blocked: Option<(&'static str, bool)> = if trust == WatcherLeaseTrust::None {
        Some(("trust_none", false))
    } else if has_foreign_dirty_buffer(store, dirty, rel, params.session.as_deref()) {
        Some(("foreign_dirty_buffer", true))
    } else if has_open_conflict(store, open_conflicts, rel, relevant_fid) {
        Some(("open_conflict", true))
    } else {
        None
    };
    if let Some((reason, ambiguous)) = blocked {
        if owner_fid.is_some() {
            capture_remove_disk(
                store,
                stats,
                rel,
                &unknown_capture_meta(),
                op_drive,
                reuse_drive,
            )?;
            sync_observed(Path::new(rel.as_str()));
        }
        acc.record_unmatched(rel, reason, ambiguous);
        return Ok(());
    }

    if owner_fid.is_some() {
        let new_dirops = capture_remove_disk(
            store,
            stats,
            rel,
            &attributed_capture_meta(params),
            op_drive,
            reuse_drive,
        )?;
        sync_observed(Path::new(rel.as_str()));
        for did in new_dirops {
            push_unique_u64(&mut acc.attributed_dirops, did);
        }
        push_unique_str(&mut acc.deleted_paths, rel.as_str());
        return Ok(());
    }

    let Some((unlink_id, _)) = unlinked_info else {
        acc.record_unmatched(rel, "not_tracked", false);
        return Ok(());
    };
    let existing_actor = store
        .timeline()
        .dir_op_actor(unlink_id)
        .and_then(|aid| store.timeline().actors().name(aid));
    match existing_actor {
        Some(name) if name == params.actor => {
            sync_observed(Path::new(rel.as_str()));
            push_unique_u64(&mut acc.attributed_dirops, unlink_id);
            push_unique_str(&mut acc.deleted_paths, rel.as_str());
        }
        Some(name) if name != "unknown" => {
            acc.record_unmatched(rel, "foreign_actor", true);
        }
        None | Some(_) => {
            store.intern_actor(&params.actor).map_err(store_error_to_rpc)?;
            let metadata = BTreeMap::from([
                ("actor".to_owned(), params.actor.clone()),
                (
                    "attribution_tier".to_owned(),
                    "reconcile_and_attribute".to_owned(),
                ),
            ]);
            store
                .publish_metadata(Record::Annotation(AnnotationRecord {
                    target: AnnotationTarget::DirOps([unlink_id].into_iter().collect()),
                    external_ref: None,
                    metadata,
                }))
                .map_err(store_error_to_rpc)?;
            sync_observed(Path::new(rel.as_str()));
            push_unique_u64(&mut acc.attributed_dirops, unlink_id);
            push_unique_str(&mut acc.deleted_paths, rel.as_str());
        }
    }
    Ok(())
}

fn validate_store_rel_path(store: &Store, raw: &str) -> Result<RelPath, RpcError> {
    let rel = RelPath::new(raw)
        .map_err(|err| invalid_params(format!("invalid path {raw:?}: {err}"), None))?;
    store
        .profile()
        .paths
        .validate(&rel)
        .map_err(|err| invalid_params(format!("invalid path {raw:?}: {err}"), None))?;
    Ok(rel)
}

fn has_foreign_dirty_buffer(
    store: &Store,
    dirty: &DirtyBufferRegistry,
    rel: &RelPath,
    caller_session: Option<&str>,
) -> bool {
    let policy = store.profile().paths;
    dirty.all_entries().iter().any(|entry| {
        Some(entry.session.as_str()) != caller_session
            && RelPath::new(&entry.path).is_ok_and(|ep| policy.equivalent(&ep, rel))
    })
}

fn has_open_conflict(
    store: &Store,
    conflicts: &[OpenConflict],
    rel: &RelPath,
    file_id: Option<FileId>,
) -> bool {
    let policy = store.profile().paths;
    conflicts.iter().any(|c| {
        file_id.is_some_and(|fid| c.file == fid)
            || c.path
                .as_ref()
                .is_some_and(|cp| policy.equivalent(cp, rel))
    })
}

fn view0_matches_disk(
    store: &Store,
    rel: &RelPath,
    bytes: &[u8],
    is_symlink: bool,
    mode: u32,
) -> Result<bool, RpcError> {
    let Some(fid) = path_state(store)
        .map_err(|f| io_error_to_rpc("path state unavailable", f.into_io()))?
        .owner(rel)
    else {
        return Ok(false);
    };
    let kind_entry = entry_kind(store, fid)
        .map_err(|f| io_error_to_rpc("entry kind unavailable", f.into_io()))?;
    if kind_entry != EntryKind::File {
        return Ok(false);
    }
    let mask = store
        .timeline()
        .mask(0, fid)
        .map_err(|err| store_error_to_rpc(StoreError::Timeline(err)))?;
    if mask.is_empty() {
        return Ok(false);
    }
    let resolved = store
        .timeline()
        .resolve_mask(fid, &mask, store.blobs())
        .map_err(|err| store_error_to_rpc(StoreError::Timeline(err)))?;
    let effective = apply_persistent_redaction(store, bytes, is_symlink);
    let expected_kind = classify(rel, effective.as_ref(), is_symlink, &store.config().classify_rules());
    let current_mode = resolved.mode.unwrap_or(DEFAULT_FILE_MODE);
    Ok(resolved.bytes == effective.as_ref()
        && resolved.kind == expected_kind
        && current_mode == mode)
}

#[allow(clippy::too_many_arguments)]
fn capture_upsert_disk(
    store: &mut Store,
    stats: &mut RuntimeStats,
    rel: &RelPath,
    bytes: &[u8],
    is_symlink: bool,
    mode: u32,
    meta: &CaptureMeta,
    opgroups: Option<&mut OpGroupDrive>,
    reuse: Option<&mut ReuseDrive>,
) -> Result<(Vec<SheetId>, Vec<DirOpId>), RpcError> {
    let records_before = store.records().len();
    if let Err(failure) = handle_upsert(
        store,
        stats,
        Path::new(rel.as_str()),
        bytes,
        is_symlink,
        mode,
        meta,
        opgroups,
        reuse,
    ) {
        if stats.commit_uncertain {
            return Err(store_uncertain_error());
        }
        return Err(io_error_to_rpc(
            "capture commit failed during reconcile_and_attribute",
            failure.into_io(),
        ));
    }
    Ok(collect_committed_ids(&store.records()[records_before..]))
}

fn capture_remove_disk(
    store: &mut Store,
    stats: &mut RuntimeStats,
    rel: &RelPath,
    meta: &CaptureMeta,
    opgroups: Option<&mut OpGroupDrive>,
    reuse: Option<&mut ReuseDrive>,
) -> Result<Vec<DirOpId>, RpcError> {
    let records_before = store.records().len();
    if let Err(failure) = handle_remove(
        store,
        stats,
        Path::new(rel.as_str()),
        meta,
        opgroups,
        reuse,
    ) {
        if stats.commit_uncertain {
            return Err(store_uncertain_error());
        }
        return Err(io_error_to_rpc(
            "delete capture failed during reconcile_and_attribute",
            failure.into_io(),
        ));
    }
    let (_, dirops) = collect_committed_ids(&store.records()[records_before..]);
    Ok(dirops)
}

fn collect_committed_ids(records: &[sheaf_store::wal::WalRecord]) -> (Vec<SheetId>, Vec<DirOpId>) {
    let mut sheets = Vec::new();
    let mut dirops = Vec::new();
    for entry in records {
        match &entry.record {
            Record::Sheet(s) => sheets.push(s.id),
            Record::DirOp(op) => dirops.push(op.id),
            _ => {}
        }
    }
    (sheets, dirops)
}

fn same_txn_records(store: &Store, a: SheetId, b: SheetId) -> bool {
    let mut txn_start: Option<Lsn> = None;
    for entry in store.records().iter().rev() {
        match &entry.record {
            Record::TxnBegin(plan) => {
                if let Some(end) = txn_start {
                    let lo = plan.id;
                    if a > lo && a <= end && b > lo && b <= end {
                        return true;
                    }
                    if end < a.min(b) {
                        return false;
                    }
                }
                txn_start = None;
            }
            Record::TxnCommit { .. } => {
                txn_start = Some(entry.lsn);
            }
            _ => {}
        }
    }
    false
}

fn same_txn_unattributed_dirops(store: &Store, sheets: &[SheetId], file: FileId) -> Mask {
    let Some(&first_sheet) = sheets.first() else {
        return Mask::new();
    };
    let timeline = store.timeline();
    let mut out = Mask::new();
    let mut in_matching_txn = false;
    let mut saw_first = false;
    for entry in store.records().iter().rev() {
        match &entry.record {
            Record::TxnCommit { .. } => {
                in_matching_txn = true;
                saw_first = false;
            }
            Record::Sheet(s) if in_matching_txn && s.id == first_sheet => {
                saw_first = true;
            }
            Record::DirOp(op) if in_matching_txn && op.file_id == file => {
                let is_unknown = timeline
                    .dir_op_actor(op.id)
                    .and_then(|aid| timeline.actors().name(aid))
                    .is_none_or(|n| n == "unknown");
                if is_unknown {
                    out.insert(op.id);
                }
            }
            Record::TxnBegin(_) => {
                if saw_first {
                    return out;
                }
                out = Mask::new();
                in_matching_txn = false;
                saw_first = false;
            }
            _ => {}
        }
    }
    Mask::new()
}

fn find_latest_unlinked_dirop(store: &Store, rel: &RelPath) -> Option<(DirOpId, FileId)> {
    let timeline = store.timeline();
    let dir_log = timeline.dir_log();
    let dir_mask = timeline.dir_mask(0).ok()?;
    let policy = store.profile().paths;
    for op in dir_log.ops().rev() {
        if !dir_mask.contains(op.id) {
            continue;
        }
        match &op.kind {
            DirOpKind::Unlink => {
                if let Some(parent_id) = op.parent {
                    if let Some(parent) = dir_log.get(parent_id) {
                        let parent_matches = match &parent.kind {
                            DirOpKind::Link { path, .. } | DirOpKind::Move { to: path, .. } => {
                                policy.equivalent(path, rel)
                            }
                            DirOpKind::Unlink => false,
                        };
                        if parent_matches {
                            return Some((op.id, op.file_id));
                        }
                    }
                }
            }
            DirOpKind::Link { path, .. } | DirOpKind::Move { to: path, .. } => {
                if policy.equivalent(path, rel) {
                    return None;
                }
            }
        }
    }
    None
}

fn push_unique_str(vec: &mut Vec<String>, item: &str) {
    if !vec.iter().any(|existing| existing == item) {
        vec.push(item.to_owned());
    }
}

fn push_unique_u64(vec: &mut Vec<u64>, item: u64) {
    if !vec.contains(&item) {
        vec.push(item);
    }
}

// ---------------------------------------------------------------------------
// Tier 2: Bounded fallback attribution lease (`AttributionLeaseState`)
// ---------------------------------------------------------------------------

/// Default Tier 2 attribution lease TTL in seconds.
pub const DEFAULT_ATTRIBUTION_LEASE_TTL_S: u64 = 60;
/// Maximum Tier 2 attribution lease TTL in seconds.
pub const MAX_ATTRIBUTION_LEASE_TTL_S: u64 = 600;

static NEXT_ATTRIBUTION_LEASE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Active time-bounded fallback attribution lease for watcher-mode writes.
#[derive(Clone, Debug)]
pub struct ActiveAttributionLease {
    pub lease_id: String,
    pub actor: String,
    pub session: Option<String>,
    pub conn_id: Option<u64>,
    pub started_at_lsn: Lsn,
    pub started_at: Instant,
    pub expires_at: Instant,
    pub full_scan: bool,
}

/// Manages the single active Tier 2 fallback attribution lease for one store.
#[derive(Clone, Debug, Default)]
pub struct AttributionLeaseState {
    root: String,
    active: Option<ActiveAttributionLease>,
    attributed_sheets: Vec<u64>,
    ambiguous_paths: Vec<String>,
    downgrade_reason: Option<String>,
}

impl AttributionLeaseState {
    /// Creates an empty lease state bound to `root` for status/end reporting.
    pub fn new(root: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            active: None,
            attributed_sheets: Vec::new(),
            ambiguous_paths: Vec::new(),
            downgrade_reason: None,
        }
    }

    /// Sets the reported store root path.
    pub fn set_root(&mut self, root: impl Into<String>) {
        self.root = root.into();
    }

    /// Borrows the currently stored active lease entry (may be expired; call
    /// [`Self::status`] or [`Self::active_actor_for_write`] for expiry-checked state).
    pub fn active_lease(&self) -> Option<&ActiveAttributionLease> {
        self.active.as_ref()
    }

    /// Records a Sheet attributed under the active lease.
    pub fn note_attributed_sheet(&mut self, sid: SheetId) {
        if self.active.is_some() {
            push_unique_u64(&mut self.attributed_sheets, sid);
        }
    }

    /// Records a downgrade to `"unknown"` during the active lease (e.g. `GitActive`,
    /// foreign dirty buffer, or open conflict).
    pub fn note_downgrade(&mut self, path: Option<&str>, reason: impl Into<String>) {
        if self.active.is_none() {
            return;
        }
        if let Some(p) = path {
            push_unique_str(&mut self.ambiguous_paths, p);
        }
        let reason = reason.into();
        if self.downgrade_reason.is_none() && !reason.is_empty() {
            self.downgrade_reason = Some(reason);
        }
    }

    /// Begins or idempotently renews a Tier 2 fallback attribution lease.
    #[allow(clippy::too_many_arguments)]
    pub fn begin(
        &mut self,
        actor: String,
        session: Option<String>,
        conn_id: Option<u64>,
        current_lsn: Lsn,
        ttl_s: Option<u64>,
        full_scan: bool,
        now: Instant,
    ) -> Result<AttributionLeaseResult, String> {
        if actor.trim().is_empty() || actor == "unknown" {
            return Err("attribution lease requires a non-empty, non-\"unknown\" actor".to_owned());
        }
        if ttl_s == Some(0) {
            return Err("attribution lease `ttl_s` must be at least 1 second".to_owned());
        }
        let effective_ttl_s = ttl_s
            .unwrap_or(DEFAULT_ATTRIBUTION_LEASE_TTL_S)
            .min(MAX_ATTRIBUTION_LEASE_TTL_S);
        let ttl = Duration::from_secs(effective_ttl_s);

        if let Some(existing) = &self.active {
            if now >= existing.expires_at {
                self.clear_active();
            }
        }

        if let Some(existing) = &mut self.active {
            if existing.actor != actor || existing.session != session {
                return Err(format!(
                    "an active attribution lease ({}) is already held by actor {:?} (session {:?})",
                    existing.lease_id, existing.actor, existing.session
                ));
            }
            existing.expires_at = add_lease_duration_clamped(now, ttl);
            if conn_id.is_some() {
                existing.conn_id = conn_id;
            }
            existing.full_scan = full_scan;
            let lease_id = existing.lease_id.clone();
            let lease_actor = existing.actor.clone();
            let trusted = self.downgrade_reason.is_none() && self.ambiguous_paths.is_empty();
            return Ok(AttributionLeaseResult {
                root: self.root.clone(),
                action: Some("begin".to_owned()),
                lease_id: Some(lease_id),
                active: true,
                trusted,
                actor: Some(lease_actor.clone()),
                effective_actor: Some(if trusted {
                    lease_actor
                } else {
                    "unknown".to_owned()
                }),
                attributed_sheets: self.attributed_sheets.clone(),
                ambiguous_paths: self.ambiguous_paths.clone(),
                downgrade_reason: self.downgrade_reason.clone(),
                extra: BTreeMap::from([
                    ("renewed".to_owned(), json!(true)),
                    ("ttl_s".to_owned(), json!(effective_ttl_s)),
                ]),
            });
        }

        let seq = NEXT_ATTRIBUTION_LEASE_SEQ.fetch_add(1, Ordering::Relaxed);
        let lease_id = format!("attr-{current_lsn}-{seq}");
        let lease = ActiveAttributionLease {
            lease_id: lease_id.clone(),
            actor: actor.clone(),
            session,
            conn_id,
            started_at_lsn: current_lsn,
            started_at: now,
            expires_at: add_lease_duration_clamped(now, ttl),
            full_scan,
        };
        self.clear_active();
        self.active = Some(lease);
        Ok(AttributionLeaseResult {
            root: self.root.clone(),
            action: Some("begin".to_owned()),
            lease_id: Some(lease_id),
            active: true,
            trusted: true,
            actor: Some(actor.clone()),
            effective_actor: Some(actor),
            attributed_sheets: Vec::new(),
            ambiguous_paths: Vec::new(),
            downgrade_reason: None,
            extra: BTreeMap::from([
                ("renewed".to_owned(), json!(false)),
                ("ttl_s".to_owned(), json!(effective_ttl_s)),
            ]),
        })
    }

    /// Ends the active matching attribution lease and summarizes attributed Sheets
    /// and any downgrades against `store`.
    pub fn end(
        &mut self,
        store: &Store,
        lease_id: Option<&str>,
        session: Option<&str>,
        now: Instant,
    ) -> Result<AttributionLeaseResult, String> {
        let lease = self.take_matching_lease(lease_id, session)?;
        let mut attributed_sheets = std::mem::take(&mut self.attributed_sheets);
        let ambiguous_paths = std::mem::take(&mut self.ambiguous_paths);
        let mut downgrade_reason = self.downgrade_reason.take();

        let timeline = store.timeline();
        for entry in store.records() {
            if entry.lsn <= lease.started_at_lsn {
                continue;
            }
            if let Record::Sheet(sheet) = &entry.record {
                let eff = timeline.sheet_effective_actor(sheet);
                if timeline.actors().name(eff) == Some(lease.actor.as_str()) {
                    push_unique_u64(&mut attributed_sheets, sheet.id);
                }
            }
        }
        attributed_sheets.sort_unstable();

        let expired = now >= lease.expires_at;
        let trust = store.config().agents.watcher_lease_trust();
        let trusted = if expired {
            downgrade_reason.get_or_insert_with(|| "lease_expired".to_owned());
            false
        } else if let Some(reason) = trust_downgrade_reason(trust) {
            downgrade_reason.get_or_insert_with(|| reason.to_owned());
            false
        } else if downgrade_reason.is_some() || !ambiguous_paths.is_empty() {
            downgrade_reason.get_or_insert_with(|| "ambiguous_writes".to_owned());
            false
        } else {
            true
        };

        let root = if self.root.is_empty() {
            store.root().display().to_string()
        } else {
            self.root.clone()
        };
        let effective_actor = if trusted {
            Some(lease.actor.clone())
        } else {
            Some("unknown".to_owned())
        };
        Ok(AttributionLeaseResult {
            root,
            action: Some("end".to_owned()),
            lease_id: Some(lease.lease_id),
            active: false,
            trusted,
            actor: Some(lease.actor),
            effective_actor,
            attributed_sheets,
            ambiguous_paths,
            downgrade_reason,
            extra: BTreeMap::from([
                ("started_at_lsn".to_owned(), json!(lease.started_at_lsn)),
                ("full_scan".to_owned(), json!(lease.full_scan)),
                ("expired".to_owned(), json!(expired)),
            ]),
        })
    }

    /// Cancels the active matching attribution lease cleanly without trusting it.
    pub fn cancel(
        &mut self,
        lease_id: Option<&str>,
        session: Option<&str>,
    ) -> Result<AttributionLeaseResult, String> {
        let lease = self.take_matching_lease(lease_id, session)?;
        let attributed_sheets = std::mem::take(&mut self.attributed_sheets);
        let ambiguous_paths = std::mem::take(&mut self.ambiguous_paths);
        let _ = self.downgrade_reason.take();

        Ok(AttributionLeaseResult {
            root: self.root.clone(),
            action: Some("cancel".to_owned()),
            lease_id: Some(lease.lease_id),
            active: false,
            trusted: false,
            actor: Some(lease.actor),
            effective_actor: Some("unknown".to_owned()),
            attributed_sheets,
            ambiguous_paths,
            downgrade_reason: Some("cancelled".to_owned()),
            extra: BTreeMap::new(),
        })
    }

    fn take_matching_lease(
        &mut self,
        lease_id: Option<&str>,
        session: Option<&str>,
    ) -> Result<ActiveAttributionLease, String> {
        let Some(existing) = self.active.as_ref() else {
            return Err("no active attribution lease".to_owned());
        };
        if let Some(lid) = lease_id {
            if existing.lease_id != lid {
                return Err(format!(
                    "attribution lease_id mismatch: expected {:?}, got {lid:?}",
                    existing.lease_id
                ));
            }
        }
        if let (Some(lease_sess), Some(caller_sess)) = (existing.session.as_deref(), session) {
            if lease_sess != caller_sess {
                return Err(format!(
                    "attribution lease belongs to session {lease_sess:?}, not {caller_sess:?}"
                ));
            }
        }
        Ok(self.active.take().expect("checked above"))
    }

    /// Inspects the lease state, auto-expiring any lease where `now >= expires_at`.
    pub fn status(&mut self, now: Instant) -> AttributionLeaseResult {
        if let Some(existing) = &self.active {
            if now >= existing.expires_at {
                let lease = self.active.take().expect("checked above");
                let attributed_sheets = std::mem::take(&mut self.attributed_sheets);
                let ambiguous_paths = std::mem::take(&mut self.ambiguous_paths);
                let reason = self
                    .downgrade_reason
                    .take()
                    .unwrap_or_else(|| "lease_expired".to_owned());
                return AttributionLeaseResult {
                    root: self.root.clone(),
                    action: Some("status".to_owned()),
                    lease_id: Some(lease.lease_id),
                    active: false,
                    trusted: false,
                    actor: Some(lease.actor),
                    effective_actor: Some("unknown".to_owned()),
                    attributed_sheets,
                    ambiguous_paths,
                    downgrade_reason: Some(reason),
                    extra: BTreeMap::from([("expired".to_owned(), json!(true))]),
                };
            }
            let trusted = self.downgrade_reason.is_none() && self.ambiguous_paths.is_empty();
            return AttributionLeaseResult {
                root: self.root.clone(),
                action: Some("status".to_owned()),
                lease_id: Some(existing.lease_id.clone()),
                active: true,
                trusted,
                actor: Some(existing.actor.clone()),
                effective_actor: Some(if trusted {
                    existing.actor.clone()
                } else {
                    "unknown".to_owned()
                }),
                attributed_sheets: self.attributed_sheets.clone(),
                ambiguous_paths: self.ambiguous_paths.clone(),
                downgrade_reason: self.downgrade_reason.clone(),
                extra: BTreeMap::from([
                    ("started_at_lsn".to_owned(), json!(existing.started_at_lsn)),
                    ("full_scan".to_owned(), json!(existing.full_scan)),
                    (
                        "expires_in_ms".to_owned(),
                        json!(
                            u64::try_from(
                                existing.expires_at.saturating_duration_since(now).as_millis()
                            )
                            .unwrap_or(u64::MAX)
                        ),
                    ),
                ]),
            };
        }

        AttributionLeaseResult {
            root: self.root.clone(),
            action: Some("status".to_owned()),
            lease_id: None,
            active: false,
            trusted: false,
            actor: None,
            effective_actor: None,
            attributed_sheets: Vec::new(),
            ambiguous_paths: Vec::new(),
            downgrade_reason: None,
            extra: BTreeMap::new(),
        }
    }

    /// Auto-releases a connection-bound lease when persistent client `conn_id` drops.
    pub fn on_connection_closed(&mut self, conn_id: u64) -> bool {
        if self
            .active
            .as_ref()
            .is_some_and(|lease| lease.conn_id == Some(conn_id))
        {
            self.clear_active();
            true
        } else {
            false
        }
    }

    /// Resolves the attribution actor for a watcher-observed write at `now`.
    ///
    /// Returns `None` (caller falls back to `"unknown"`) when
    /// `trust != WatcherLeaseTrust::Window`, when no active unexpired lease
    /// exists, when `path` has a foreign dirty buffer, or when `path` has open
    /// conflicts in View 0.
    pub fn active_actor_for_write(
        &mut self,
        trust: WatcherLeaseTrust,
        dirty: &DirtyBufferRegistry,
        timeline: &Timeline,
        path: Option<&RelPath>,
        now: Instant,
    ) -> Option<String> {
        let Some(existing) = &self.active else {
            return None;
        };
        if now >= existing.expires_at {
            self.clear_active();
            return None;
        }
        let lease_actor = existing.actor.clone();
        let lease_session = existing.session.clone();

        if let Some(reason) = trust_downgrade_reason(trust) {
            self.note_downgrade(path.map(RelPath::as_str), reason);
            return None;
        }

        let foreign_dirty = match path {
            Some(p) => dirty.all_entries().iter().any(|entry| {
                entry.path == p.as_str()
                    && Some(entry.session.as_str()) != lease_session.as_deref()
            }),
            None => dirty
                .all_entries()
                .iter()
                .any(|entry| Some(entry.session.as_str()) != lease_session.as_deref()),
        };
        if foreign_dirty {
            self.note_downgrade(path.map(RelPath::as_str), "foreign_dirty_buffer");
            return None;
        }

        let Ok(conflicts) = timeline.open_conflicts(0) else {
            self.note_downgrade(path.map(RelPath::as_str), "open_conflict_check_failed");
            return None;
        };
        let has_conflict = match path {
            Some(p) => conflicts.iter().any(|c| c.path.as_ref() == Some(p)),
            None => !conflicts.is_empty(),
        };
        if has_conflict {
            self.note_downgrade(path.map(RelPath::as_str), "open_conflict");
            return None;
        }

        Some(lease_actor)
    }

    fn clear_active(&mut self) {
        self.active = None;
        self.attributed_sheets.clear();
        self.ambiguous_paths.clear();
        self.downgrade_reason = None;
    }
}

fn trust_downgrade_reason(trust: WatcherLeaseTrust) -> Option<&'static str> {
    match trust {
        WatcherLeaseTrust::Window => None,
        WatcherLeaseTrust::DigestOnly => Some("trust_policy_digest_only"),
        WatcherLeaseTrust::None => Some("trust_policy_none"),
    }
}

fn add_lease_duration_clamped(base: Instant, dur: Duration) -> Instant {
    base.checked_add(dur)
        .unwrap_or_else(|| base + Duration::from_secs(MAX_ATTRIBUTION_LEASE_TTL_S))
}

/// Self-contained FIPS 180-4 SHA-256 lowercase hex digest helper.
#[allow(dead_code)]
pub(crate) fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
        0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
        0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
        0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, chunk) in block.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (slot, delta) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(delta);
        }
    }
    h.iter().map(|word| format!("{word:08x}")).collect()
}

/// One batch of capture events handed from the FUSE/WinFsp delivery loop to
/// the single store thread.
pub struct CaptureDelivery {
    pub events: Vec<CaptureEvent>,
    /// Cross-module responder: the runtime completes the delivery with the
    /// durable prefix acknowledgement result ONLY after the WAL sync barrier.
    pub reply: mpsc::Sender<BatchDeliveryResult>,
}

/// The FUSE-mode capture sink: `capture` / `capture_batch` run on the FUSE
/// delivery loop (never in a request handler), handing events to the single
/// store thread over a channel and blocking until the durable commit result
/// arrives.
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
        let res = self.capture_batch(&[event]);
        if res.acknowledged >= 1 && res.error.is_none() {
            Ok(())
        } else {
            Err(res.error.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Other,
                    "daemon capture did not acknowledge event",
                )
            }))
        }
    }

    fn capture_batch(&mut self, events: &[CaptureEvent]) -> BatchDeliveryResult {
        if events.is_empty() {
            return BatchDeliveryResult::ok(0);
        }
        let (reply_tx, reply_rx) = mpsc::channel();
        if self
            .tx
            .send(CaptureDelivery {
                events: events.to_vec(),
                reply: reply_tx,
            })
            .is_err()
        {
            return BatchDeliveryResult::partial(
                0,
                io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "daemon capture channel is closed",
                ),
            );
        }
        match reply_rx.recv() {
            Ok(res) => res,
            Err(_) => BatchDeliveryResult::partial(
                0,
                io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "daemon capture reply was lost",
                ),
            ),
        }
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

    fn init_store_with_config(config_toml: Option<&str>) -> (tempfile::TempDir, Store) {
        use sheaf_store::fs::RealFs;

        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path();
        Store::init(Arc::new(RealFs), root).unwrap();
        if let Some(cfg) = config_toml {
            std::fs::write(root.join(".sheaf").join("config.toml"), cfg).unwrap();
        }
        let store = Store::open(Arc::new(RealFs), root).unwrap();
        (dir, store)
    }

    #[test]
    fn sha256_nist_test_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn reconcile_expected_writes_happy_path_idempotent_and_watcher_sync() {
        use std::path::PathBuf;
        use sheaf_protocol::dto::{ExpectedWrite, ReconcileAndAttributeParams};

        let (dir, mut store) = init_store_with_config(None);
        let root = dir.path();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();
        let dirty = DirtyBufferRegistry::default();

        let content_a = b"pub fn alpha() -> i32 { 1 }\n";
        let content_b = b"pub fn beta() -> i32 { 2 }\n";
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(root.join("src/a.rs"), content_a).unwrap();
        std::fs::write(root.join("src/b.rs"), content_b).unwrap();

        let params = ReconcileAndAttributeParams {
            actor: "agent/codex".to_owned(),
            session: Some("sess-1".to_owned()),
            expected_writes: vec![
                ExpectedWrite::new("src/a.rs", hash_hex(&hash_bytes(content_a))),
                ExpectedWrite::new("src/b.rs", hash_hex(&hash_bytes(content_b))),
            ],
            expected_deletes: None,
        };
        let mut synced: Vec<PathBuf> = Vec::new();
        let res = reconcile_expected_writes(
            &mut store,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &params,
            &mut |p| synced.push(p.to_path_buf()),
        )
        .unwrap();

        assert_eq!(res.attributed_paths, vec!["src/a.rs", "src/b.rs"]);
        assert_eq!(res.attributed_sheets.len(), 2);
        assert!(res.unmatched_paths.is_empty());
        assert!(res.deleted_paths.is_empty());
        assert_eq!(
            synced,
            vec![PathBuf::from("src/a.rs"), PathBuf::from("src/b.rs")]
        );

        let tl = store.timeline();
        for &sid in &res.attributed_sheets {
            let fid = tl.sheet_file(sid).unwrap();
            let sheet = tl.file_dag(fid).unwrap().get(sid).unwrap();
            assert_eq!(tl.actors().name(sheet.actor), Some("agent/codex"));
        }

        // Idempotent second call: already attributed to agent/codex.
        let mut synced_again = Vec::new();
        let lsn_before = store.timeline().last_lsn();
        let res2 = reconcile_expected_writes(
            &mut store,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &params,
            &mut |p| synced_again.push(p.to_path_buf()),
        )
        .unwrap();
        assert_eq!(res2.attributed_paths, vec!["src/a.rs", "src/b.rs"]);
        assert_eq!(res2.attributed_sheets, res.attributed_sheets);
        assert_eq!(store.timeline().last_lsn(), lsn_before);
        assert_eq!(synced_again.len(), 2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reconcile_expected_writes_sync_observed_prevents_duplicate_watcher_sheets() {
        use sheaf_capture::{CaptureBackend, CaptureOptions, watcher::WatcherBackend};
        use sheaf_protocol::dto::{ExpectedWrite, ReconcileAndAttributeParams};

        let (dir, mut store) = init_store_with_config(None);
        let root = dir.path();
        let mut watcher = WatcherBackend::new(root.to_path_buf(), CaptureOptions::default()).unwrap();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();
        let dirty = DirtyBufferRegistry::default();

        // Prime initial import on empty tree.
        let mut init_bridge = CaptureBridge::new_with_pending(&mut store, &mut stats, &mut pending);
        watcher.fast_queue_barrier(&mut init_bridge).unwrap();

        let bytes = b"attributed before watcher barrier\n";
        std::fs::write(root.join("fast.rs"), bytes).unwrap();

        let params = ReconcileAndAttributeParams::new(
            "agent/codex",
            vec![ExpectedWrite::new("fast.rs", hash_hex(&hash_bytes(bytes)))],
        );
        let res = reconcile_expected_writes(
            &mut store,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &params,
            &mut |p| watcher.sync_observed_path(p).unwrap(),
        )
        .unwrap();
        assert_eq!(res.attributed_paths, vec!["fast.rs"]);
        let lsn_after_attr = store.timeline().last_lsn();

        let mut barrier_bridge =
            CaptureBridge::new_with_pending(&mut store, &mut stats, &mut pending);
        watcher.fast_queue_barrier(&mut barrier_bridge).unwrap();
        watcher.reconcile(&mut barrier_bridge).unwrap();
        assert_eq!(
            store.timeline().last_lsn(),
            lsn_after_attr,
            "sync_observed_path must prevent duplicate watcher commits"
        );
    }

    #[test]
    fn reconcile_expected_writes_digest_mismatch_reports_ambiguous() {
        use sheaf_protocol::dto::{ExpectedWrite, ReconcileAndAttributeParams};

        let (dir, mut store) = init_store_with_config(None);
        let root = dir.path();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();
        let dirty = DirtyBufferRegistry::default();

        std::fs::write(root.join("drift.txt"), b"actual disk bytes\n").unwrap();
        let wrong_hex = hash_hex(&hash_bytes(b"caller expected bytes\n"));

        let params = ReconcileAndAttributeParams::new(
            "agent/codex",
            vec![ExpectedWrite::new("drift.txt", wrong_hex)],
        );
        let res = reconcile_expected_writes(
            &mut store,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &params,
            &mut |_| {},
        )
        .unwrap();

        assert!(res.attributed_paths.is_empty());
        assert!(res.attributed_sheets.is_empty());
        assert_eq!(res.unmatched_paths, vec!["drift.txt"]);
        assert_eq!(
            res.extra.get("ambiguous_paths"),
            Some(&json!(["drift.txt"]))
        );
        assert_eq!(
            res.extra["unmatched_reasons"]["drift.txt"],
            json!("digest_mismatch")
        );

        // Disk bytes are still captured as "unknown", never falsely attributed to agent/codex.
        let tl = store.timeline();
        let fid = tl.path_state(0).unwrap().owner(&p("drift.txt")).unwrap();
        let sid = tl.mask(0, fid).unwrap().max().unwrap();
        let sheet = tl.file_dag(fid).unwrap().get(sid).unwrap();
        assert_eq!(
            tl.actors().name(tl.sheet_effective_actor(sheet)),
            Some("unknown")
        );
    }

    #[test]
    fn reconcile_expected_writes_foreign_dirty_buffer_and_open_conflict_report_ambiguous() {
        use std::collections::BTreeSet;
        use std::path::PathBuf;
        use sheaf_protocol::dto::{ExpectedWrite, ReconcileAndAttributeParams};

        let (dir, mut store) = init_store_with_config(Some("[conflict]\npolicy = \"conflict_markers\"\nstale_write = \"conflict_markers\"\n"));
        let root = dir.path();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();

        // Create a real open conflict on conflict.txt using a stale ReadBase::Authoritative.
        let base_bytes = b"line1\nshared\nline3\n";
        std::fs::write(root.join("conflict.txt"), base_bytes).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Upsert {
                path: PathBuf::from("conflict.txt"),
                bytes: base_bytes.to_vec(),
                is_symlink: false,
                mode: 0o644,
                meta: CaptureMeta {
                    actor: Some("human".to_owned()),
                    ..CaptureMeta::default()
                },
            },
            None,
            None,
        )
        .unwrap();
        let fid_c = store.timeline().path_state(0).unwrap().owner(&p("conflict.txt")).unwrap();
        let base_mask = store.timeline().mask(0, fid_c).unwrap();
        let human_bytes = b"line1\nhuman edit\nline3\n";
        std::fs::write(root.join("conflict.txt"), human_bytes).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Upsert {
                path: PathBuf::from("conflict.txt"),
                bytes: human_bytes.to_vec(),
                is_symlink: false,
                mode: 0o644,
                meta: CaptureMeta {
                    actor: Some("human".to_owned()),
                    ..CaptureMeta::default()
                },
            },
            None,
            None,
        )
        .unwrap();
        let bob_bytes = b"line1\nbob edit\nline3\n";
        std::fs::write(root.join("conflict.txt"), bob_bytes).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Upsert {
                path: PathBuf::from("conflict.txt"),
                bytes: bob_bytes.to_vec(),
                is_symlink: false,
                mode: 0o644,
                meta: CaptureMeta {
                    actor: Some("bob".to_owned()),
                    read_base: Some(base_mask),
                    provenance: Provenance::Authoritative,
                    ..CaptureMeta::default()
                },
            },
            None,
            None,
        )
        .unwrap();
        assert!(!store.timeline().open_conflicts(0).unwrap().is_empty());

        // Also verify Tier 2 AttributionLeaseState downgrades on open conflicts.
        let mut lease_c = AttributionLeaseState::new(root.display().to_string());
        lease_c
            .begin(
                "agent/codex".to_owned(),
                Some("agent-sess".to_owned()),
                None,
                store.timeline().last_lsn(),
                Some(60),
                false,
                Instant::now(),
            )
            .unwrap();
        assert_eq!(
            lease_c.active_actor_for_write(
                WatcherLeaseTrust::Window,
                &DirtyBufferRegistry::default(),
                store.timeline(),
                Some(&p("conflict.txt")),
                Instant::now(),
            ),
            None
        );
        let st_c = lease_c.status(Instant::now());
        assert!(!st_c.trusted);
        assert_eq!(st_c.ambiguous_paths, vec!["conflict.txt"]);
        assert_eq!(st_c.downgrade_reason.as_deref(), Some("open_conflict"));

        let resolved_conflict = store
            .timeline()
            .project(0, fid_c, store.blobs())
            .unwrap()
            .unwrap();
        std::fs::write(root.join("conflict.txt"), &resolved_conflict.bytes).unwrap();

        let dirty_bytes = b"dirty content\n";
        let mine_bytes = b"same session content\n";
        std::fs::write(root.join("dirty.txt"), dirty_bytes).unwrap();
        std::fs::write(root.join("mine.txt"), mine_bytes).unwrap();

        let mut dirty = DirtyBufferRegistry::default();
        dirty.set_session("vscode-1".to_owned(), BTreeSet::from([p("dirty.txt")]));
        dirty.set_session("agent-sess".to_owned(), BTreeSet::from([p("mine.txt")]));

        let params = ReconcileAndAttributeParams {
            actor: "agent/codex".to_owned(),
            session: Some("agent-sess".to_owned()),
            expected_writes: vec![
                ExpectedWrite::new("dirty.txt", hash_hex(&hash_bytes(dirty_bytes))),
                ExpectedWrite::new("mine.txt", hash_hex(&hash_bytes(mine_bytes))),
                ExpectedWrite::new(
                    "conflict.txt",
                    hash_hex(&hash_bytes(&resolved_conflict.bytes)),
                ),
            ],
            expected_deletes: None,
        };
        let res = reconcile_expected_writes(
            &mut store,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &params,
            &mut |_| {},
        )
        .unwrap();

        assert_eq!(res.attributed_paths, vec!["mine.txt"]);
        assert_eq!(res.unmatched_paths, vec!["dirty.txt", "conflict.txt"]);
        assert_eq!(
            res.extra.get("ambiguous_paths"),
            Some(&json!(["dirty.txt", "conflict.txt"]))
        );
        assert_eq!(
            res.extra["unmatched_reasons"]["dirty.txt"],
            json!("foreign_dirty_buffer")
        );
        assert_eq!(
            res.extra["unmatched_reasons"]["conflict.txt"],
            json!("open_conflict")
        );

        let fid_d = store.timeline().path_state(0).unwrap().owner(&p("dirty.txt")).unwrap();
        let sid_d = store.timeline().mask(0, fid_d).unwrap().max().unwrap();
        let sheet_d = store.timeline().file_dag(fid_d).unwrap().get(sid_d).unwrap();
        assert_eq!(
            store.timeline().actors().name(sheet_d.actor),
            Some("unknown")
        );
    }

    #[test]
    fn reconcile_expected_writes_retroactively_annotates_unknown_race_sheet() {
        use std::path::PathBuf;
        use sheaf_protocol::dto::{ExpectedWrite, ReconcileAndAttributeParams};
        use sheaf_store::fs::RealFs;

        let (dir, mut store) = init_store_with_config(None);
        let root = dir.path();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();
        let dirty = DirtyBufferRegistry::default();

        // Simulate watcher capturing race.txt with actor="unknown" right before reconcile_and_attribute.
        let race_bytes = b"written by agent, captured by watcher first\n";
        std::fs::write(root.join("race.txt"), race_bytes).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Upsert {
                path: PathBuf::from("race.txt"),
                bytes: race_bytes.to_vec(),
                is_symlink: false,
                mode: 0o644,
                meta: CaptureMeta::unknown(),
            },
            None,
            None,
        )
        .unwrap();

        // Simulate another file already owned by "human" (must NEVER be stolen).
        let human_bytes = b"owned by human\n";
        std::fs::write(root.join("human.txt"), human_bytes).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Upsert {
                path: PathBuf::from("human.txt"),
                bytes: human_bytes.to_vec(),
                is_symlink: false,
                mode: 0o644,
                meta: CaptureMeta {
                    actor: Some("human".to_owned()),
                    ..CaptureMeta::default()
                },
            },
            None,
            None,
        )
        .unwrap();

        let fid_race = store.timeline().path_state(0).unwrap().owner(&p("race.txt")).unwrap();
        let race_sid = store.timeline().mask(0, fid_race).unwrap().max().unwrap();

        let params = ReconcileAndAttributeParams::new(
            "agent/codex",
            vec![
                ExpectedWrite::new("race.txt", hash_hex(&hash_bytes(race_bytes))),
                ExpectedWrite::new("human.txt", hash_hex(&hash_bytes(human_bytes))),
            ],
        );
        let res = reconcile_expected_writes(
            &mut store,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &params,
            &mut |_| {},
        )
        .unwrap();

        assert_eq!(res.attributed_paths, vec!["race.txt"]);
        assert_eq!(res.attributed_sheets, vec![race_sid]);
        assert_eq!(res.unmatched_paths, vec!["human.txt"]);
        assert_eq!(
            res.extra["unmatched_reasons"]["human.txt"],
            json!("foreign_actor")
        );

        let verify_tl = |tl: &Timeline| {
            let sheet = tl.file_dag(fid_race).unwrap().get(race_sid).unwrap();
            // Frozen WAL Sheet.actor was NOT mutated in place.
            assert_eq!(tl.actors().name(sheet.actor), Some("unknown"));
            // Effective actor resolves via Annotation to "agent/codex".
            let eff = tl.sheet_effective_actor(sheet);
            assert_eq!(tl.actors().name(eff), Some("agent/codex"));
            // Creation Link DirOp was also annotated so undo auth works.
            let link_id = tl.dir_log().ops_for(fid_race)[0].id;
            assert_eq!(
                tl.dir_op_actor(link_id).and_then(|a| tl.actors().name(a)),
                Some("agent/codex")
            );
        };
        verify_tl(store.timeline());

        // Survives store reopen / WAL replay.
        drop(store);
        let reopened = Store::open(Arc::new(RealFs), root).unwrap();
        verify_tl(reopened.timeline());
    }

    #[test]
    fn reconcile_expected_writes_respects_watcher_lease_trust_policies() {
        use sheaf_protocol::dto::{ExpectedWrite, ReconcileAndAttributeParams};

        let bytes = b"policy test content\n";
        let digest = hash_hex(&hash_bytes(bytes));

        // 1. WatcherLeaseTrust::None refuses attribution and captures unsynced change as "unknown".
        let (dir_none, mut store_none) =
            init_store_with_config(Some("[agents]\ntrust_watcher_leases = \"none\"\n"));
        std::fs::write(dir_none.path().join("f.txt"), bytes).unwrap();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();
        let dirty = DirtyBufferRegistry::default();
        let res_none = reconcile_expected_writes(
            &mut store_none,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &ReconcileAndAttributeParams::new("agent/codex", vec![ExpectedWrite::new("f.txt", &digest)]),
            &mut |_| {},
        )
        .unwrap();
        assert!(res_none.attributed_paths.is_empty());
        assert!(res_none.attributed_sheets.is_empty());
        assert_eq!(res_none.unmatched_paths, vec!["f.txt"]);
        assert_eq!(
            res_none.extra["unmatched_reasons"]["f.txt"],
            json!("trust_none")
        );
        let fid_n = store_none.timeline().path_state(0).unwrap().owner(&p("f.txt")).unwrap();
        let sid_n = store_none.timeline().mask(0, fid_n).unwrap().max().unwrap();
        assert_eq!(
            store_none
                .timeline()
                .actors()
                .name(store_none.timeline().file_dag(fid_n).unwrap().get(sid_n).unwrap().actor),
            Some("unknown")
        );

        // 2. WatcherLeaseTrust::DigestOnly requires non-empty digest and succeeds when matching.
        let (dir_dig, mut store_dig) =
            init_store_with_config(Some("[agents]\ntrust_watcher_leases = \"digest_only\"\n"));
        std::fs::write(dir_dig.path().join("empty_dig.txt"), bytes).unwrap();
        std::fs::write(dir_dig.path().join("good_dig.txt"), bytes).unwrap();
        let res_dig = reconcile_expected_writes(
            &mut store_dig,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &ReconcileAndAttributeParams::new(
                "agent/codex",
                vec![
                    ExpectedWrite::new("empty_dig.txt", ""),
                    ExpectedWrite::new("good_dig.txt", &digest),
                ],
            ),
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(res_dig.attributed_paths, vec!["good_dig.txt"]);
        assert_eq!(res_dig.unmatched_paths, vec!["empty_dig.txt"]);
        assert_eq!(
            res_dig.extra["unmatched_reasons"]["empty_dig.txt"],
            json!("missing_digest")
        );

        // 3. WatcherLeaseTrust::Window allows empty digest if clean (no dirty buffer/conflict).
        let (dir_win, mut store_win) =
            init_store_with_config(Some("[agents]\ntrust_watcher_leases = \"window\"\n"));
        std::fs::write(dir_win.path().join("win.txt"), bytes).unwrap();
        let res_win = reconcile_expected_writes(
            &mut store_win,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &ReconcileAndAttributeParams::new("agent/codex", vec![ExpectedWrite::new("win.txt", "")]),
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(res_win.attributed_paths, vec!["win.txt"]);
        assert_eq!(res_win.attributed_sheets.len(), 1);
    }

    #[test]
    fn reconcile_expected_writes_handles_expected_deletes() {
        use std::collections::BTreeSet;
        use std::path::PathBuf;
        use sheaf_protocol::dto::ReconcileAndAttributeParams;

        let (dir, mut store) = init_store_with_config(None);
        let root = dir.path();
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();

        for name in ["unsynced_del.txt", "race_del.txt", "still_there.txt", "dirty_del.txt"] {
            let p_abs = root.join(name);
            std::fs::write(&p_abs, b"v1\n").unwrap();
            process_event(
                &mut store,
                &mut stats,
                &mut pending,
                CaptureEvent::Upsert {
                    path: PathBuf::from(name),
                    bytes: b"v1\n".to_vec(),
                    is_symlink: false,
                    mode: 0o644,
                    meta: CaptureMeta {
                        actor: Some("human".to_owned()),
                        ..CaptureMeta::default()
                    },
                },
                None,
                None,
            )
            .unwrap();
        }

        // Delete 3 files on disk; watcher already captured race_del.txt as "unknown".
        std::fs::remove_file(root.join("unsynced_del.txt")).unwrap();
        std::fs::remove_file(root.join("race_del.txt")).unwrap();
        std::fs::remove_file(root.join("dirty_del.txt")).unwrap();
        process_event(
            &mut store,
            &mut stats,
            &mut pending,
            CaptureEvent::Remove {
                path: PathBuf::from("race_del.txt"),
                meta: CaptureMeta::unknown(),
            },
            None,
            None,
        )
        .unwrap();

        let mut dirty = DirtyBufferRegistry::default();
        dirty.set_session("vscode".to_owned(), BTreeSet::from([p("dirty_del.txt")]));

        let params = ReconcileAndAttributeParams {
            actor: "agent/codex".to_owned(),
            session: Some("agent-sess".to_owned()),
            expected_writes: Vec::new(),
            expected_deletes: Some(vec![
                "unsynced_del.txt".to_owned(),
                "race_del.txt".to_owned(),
                "still_there.txt".to_owned(),
                "dirty_del.txt".to_owned(),
            ]),
        };
        let mut synced = Vec::new();
        let res = reconcile_expected_writes(
            &mut store,
            &dirty,
            &mut stats,
            &mut pending,
            None,
            None,
            0,
            &params,
            &mut |p| synced.push(p.to_path_buf()),
        )
        .unwrap();

        assert_eq!(res.deleted_paths, vec!["unsynced_del.txt", "race_del.txt"]);
        assert_eq!(res.unmatched_paths, vec!["still_there.txt", "dirty_del.txt"]);
        assert_eq!(
            res.extra["unmatched_reasons"]["still_there.txt"],
            json!("still_exists")
        );
        assert_eq!(
            res.extra["unmatched_reasons"]["dirty_del.txt"],
            json!("foreign_dirty_buffer")
        );
        assert!(synced.contains(&PathBuf::from("unsynced_del.txt")));
        assert!(synced.contains(&PathBuf::from("race_del.txt")));

        let (unlink_id, _) = find_latest_unlinked_dirop(&store, &p("race_del.txt")).unwrap();
        assert_eq!(
            store
                .timeline()
                .dir_op_actor(unlink_id)
                .and_then(|aid| store.timeline().actors().name(aid)),
            Some("agent/codex")
        );
        let (unsynced_id, _) = find_latest_unlinked_dirop(&store, &p("unsynced_del.txt")).unwrap();
        assert_eq!(
            store
                .timeline()
                .dir_op_actor(unsynced_id)
                .and_then(|aid| store.timeline().actors().name(aid)),
            Some("agent/codex")
        );
    }

    #[test]
    fn attribution_lease_lifecycle_downgrades_and_bridge_integration() {
        use std::collections::BTreeSet;
        use std::path::PathBuf;

        let (dir, mut store) = init_store_with_config(None);
        let mut stats = RuntimeStats::default();
        let mut pending = CapturePending::new();
        let mut opgroups = OpGroupTracker::new(5, 500);
        let mut lease = AttributionLeaseState::new(dir.path().display().to_string());
        let mut dirty = DirtyBufferRegistry::default();
        let t0 = Instant::now();

        // 1. Begin, foreign conflict, idempotent renewal.
        let r_begin = lease
            .begin(
                "agent/codex".to_owned(),
                Some("s1".to_owned()),
                Some(42),
                store.timeline().last_lsn(),
                Some(30),
                false,
                t0,
            )
            .unwrap();
        assert!(r_begin.active);
        assert!(r_begin.trusted);
        let lid = r_begin.lease_id.clone().unwrap();

        assert!(
            lease
                .begin(
                    "agent/other".to_owned(),
                    Some("s2".to_owned()),
                    Some(43),
                    0,
                    Some(30),
                    false,
                    t0 + Duration::from_secs(5),
                )
                .is_err()
        );
        let r_renew = lease
            .begin(
                "agent/codex".to_owned(),
                Some("s1".to_owned()),
                Some(42),
                0,
                Some(60),
                true,
                t0 + Duration::from_secs(10),
            )
            .unwrap();
        assert_eq!(r_renew.lease_id.as_deref(), Some(lid.as_str()));
        assert_eq!(r_renew.extra.get("renewed"), Some(&json!(true)));

        // 2. active_actor_for_write checks trust policy, dirty buffers, and expiry.
        assert_eq!(
            lease.active_actor_for_write(
                WatcherLeaseTrust::DigestOnly,
                &dirty,
                store.timeline(),
                Some(&p("clean.txt")),
                t0 + Duration::from_secs(11),
            ),
            None
        );
        assert_eq!(
            lease.active_actor_for_write(
                WatcherLeaseTrust::None,
                &dirty,
                store.timeline(),
                Some(&p("clean.txt")),
                t0 + Duration::from_secs(11),
            ),
            None
        );

        // Fresh lease for CaptureBridge integration test (clean vs foreign dirty).
        let mut lease2 = AttributionLeaseState::new(dir.path().display().to_string());
        let b2 = lease2
            .begin(
                "agent/codex".to_owned(),
                Some("s1".to_owned()),
                Some(77),
                store.timeline().last_lsn(),
                Some(60),
                false,
                t0,
            )
            .unwrap();
        assert!(b2.active);
        dirty.set_session("vscode".to_owned(), BTreeSet::from([p("foreign_dirty.txt")]));
        dirty.set_session("s1".to_owned(), BTreeSet::from([p("own_dirty.txt")]));

        {
            let mut bridge = CaptureBridge::new_tracked(
                &mut store,
                &mut stats,
                &mut pending,
                &mut opgroups,
                None,
                0,
            )
            .with_attribution_lease(&mut lease2, &dirty);

            bridge
                .capture(CaptureEvent::Upsert {
                    path: PathBuf::from("clean.txt"),
                    bytes: b"clean\n".to_vec(),
                    is_symlink: false,
                    mode: 0o644,
                    meta: CaptureMeta::unknown(),
                })
                .unwrap();
            bridge
                .capture(CaptureEvent::Upsert {
                    path: PathBuf::from("own_dirty.txt"),
                    bytes: b"own\n".to_vec(),
                    is_symlink: false,
                    mode: 0o644,
                    meta: CaptureMeta::unknown(),
                })
                .unwrap();
            bridge
                .capture(CaptureEvent::Upsert {
                    path: PathBuf::from("foreign_dirty.txt"),
                    bytes: b"foreign\n".to_vec(),
                    is_symlink: false,
                    mode: 0o644,
                    meta: CaptureMeta::unknown(),
                })
                .unwrap();
        }

        let end_res = lease2
            .end(&store, None, Some("s1"), Instant::now())
            .unwrap();
        assert!(!end_res.active);
        assert!(!end_res.trusted, "foreign dirty write downgraded trust");
        assert_eq!(end_res.attributed_sheets.len(), 2);
        assert_eq!(end_res.ambiguous_paths, vec!["foreign_dirty.txt"]);
        assert_eq!(
            end_res.downgrade_reason.as_deref(),
            Some("foreign_dirty_buffer")
        );

        let tl = store.timeline();
        let fid_foreign = tl.path_state(0).unwrap().owner(&p("foreign_dirty.txt")).unwrap();
        let sid_foreign = tl.mask(0, fid_foreign).unwrap().max().unwrap();
        assert_eq!(
            tl.actors().name(tl.file_dag(fid_foreign).unwrap().get(sid_foreign).unwrap().actor),
            Some("unknown")
        );

        // 3. Expiry via status, cancel, and on_connection_closed.
        let mut lease3 = AttributionLeaseState::default();
        lease3
            .begin("agent/codex".to_owned(), None, Some(99), 0, Some(5), false, t0)
            .unwrap();
        assert!(!lease3.on_connection_closed(100));
        assert!(lease3.on_connection_closed(99));
        assert!(!lease3.status(t0).active);

        lease3
            .begin("agent/codex".to_owned(), None, None, 0, Some(5), false, t0)
            .unwrap();
        let st_expired = lease3.status(t0 + Duration::from_secs(5));
        assert!(!st_expired.active);
        assert_eq!(st_expired.downgrade_reason.as_deref(), Some("lease_expired"));

        let b4 = lease3
            .begin(
                "agent/codex".to_owned(),
                Some("s".to_owned()),
                None,
                0,
                Some(60),
                false,
                t0,
            )
            .unwrap();
        let c4 = lease3
            .cancel(b4.lease_id.as_deref(), Some("s"))
            .unwrap();
        assert!(!c4.active);
        assert!(!c4.trusted);
        assert_eq!(c4.downgrade_reason.as_deref(), Some("cancelled"));

        // 4. Clean end with WatcherLeaseTrust::Window -> trusted: true.
        let (dir_clean, mut store_clean) = init_store_with_config(None);
        let mut lease4 = AttributionLeaseState::new(dir_clean.path().display().to_string());
        lease4
            .begin(
                "agent/codex".to_owned(),
                None,
                None,
                store_clean.timeline().last_lsn(),
                Some(60),
                false,
                t0,
            )
            .unwrap();
        {
            let empty_dirty = DirtyBufferRegistry::default();
            let mut bridge = CaptureBridge::new_tracked(
                &mut store_clean,
                &mut stats,
                &mut pending,
                &mut opgroups,
                None,
                0,
            )
            .with_attribution_lease(&mut lease4, &empty_dirty);
            bridge
                .capture(CaptureEvent::Upsert {
                    path: PathBuf::from("pure.txt"),
                    bytes: b"pure\n".to_vec(),
                    is_symlink: false,
                    mode: 0o644,
                    meta: CaptureMeta::unknown(),
                })
                .unwrap();
        }
        let clean_end = lease4.end(&store_clean, None, None, t0 + Duration::from_secs(1)).unwrap();
        assert!(clean_end.trusted);
        assert_eq!(clean_end.effective_actor.as_deref(), Some("agent/codex"));
        assert_eq!(clean_end.attributed_sheets.len(), 1);
        assert!(clean_end.ambiguous_paths.is_empty());
        assert!(clean_end.downgrade_reason.is_none());
    }

    #[test]
    fn commit_uncertain_rate_limits_repeated_error_logs() {
        let (_dir, mut store) = init_store_with_config(None);
        let mut stats = RuntimeStats {
            commit_uncertain: true,
            ..RuntimeStats::default()
        };
        let mut pending = CapturePending::new();

        for _ in 0..5 {
            let err = process_event(
                &mut store,
                &mut stats,
                &mut pending,
                CaptureEvent::Upsert {
                    path: std::path::PathBuf::from("a.txt"),
                    bytes: b"hello
".to_vec(),
                    is_symlink: false,
                    mode: 0o644,
                    meta: CaptureMeta::unknown(),
                },
                None,
                None,
            )
            .unwrap_err();
            assert!(err.to_string().contains("uncertain"));
        }

        assert_eq!(stats.events_deferred, 5);
        assert_eq!(pending.suppressed_fail_logs, 4);
        let last = pending.last_fail_log.expect("first failure logged");
        assert_eq!(
            pending.should_log_retained_failure_at(last + Duration::from_secs(10)),
            None
        );
        assert_eq!(pending.suppressed_fail_logs, 5);
        assert_eq!(
            pending.should_log_retained_failure_at(last + RETAINED_FAIL_LOG_INTERVAL),
            Some(5)
        );
        assert_eq!(pending.suppressed_fail_logs, 0);
    }
}