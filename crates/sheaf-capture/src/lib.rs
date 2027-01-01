//! Sheaf capture layer (design §4): the [`CaptureBackend`] abstraction, the
//! Linux [`watcher::WatcherBackend`] (Tier W), the path [`classifier`], the
//! volatile [`ring::RecoveryRing`], session/provenance helpers for the §4.6
//! table, the [`opgroup`] tracker, the shared initial walk
//! ([`initial::InitialWalk`]), and [`config`] parsing.
//!
//! The normative specification is `Sheaf Design.md` at the repository root;
//! section numbers in doc comments refer to it. The frozen public surface
//! below (`CaptureOptions`, `CaptureMeta`, `Provenance`, `CaptureEvent`,
//! [`CaptureSink`], [`CaptureBackend`]) is fixed by the Phase 1.5+2 contract;
//! change it only additively and with the host.
//!
//! Transport and filesystem failures are `std::io::Result`. Library crates
//! here never install a global tracing subscriber; the daemon binary does.

pub mod classifier;
pub mod config;
pub mod initial;
pub mod intercepted;
pub mod opgroup;
pub mod ring;
pub mod session;
#[cfg(target_os = "linux")]
pub mod watcher;
#[cfg(windows)]
#[path = "watcher_windows.rs"]
pub mod watcher;

/// Tier F in-place mount backend (design §4.2). Owned by the Fuse worker
/// (`src/fuse.rs`, `src/fuse/**`); the module declaration lives here so the
/// crate builds as one unit, per the Phase 1.5+2 contract.
#[cfg(target_os = "linux")]
pub mod fuse;

/// Opt-in Windows WinFsp Tier F mount backend (milestone W5).
#[cfg(windows)]
pub mod winfsp;

use std::path::PathBuf;

/// Frozen capture options (design §6.2 `[capture]`, `[volatile]`,
/// `[opgroup]`). Defaults match the spec defaults verbatim.
#[derive(Clone, Debug)]
pub struct CaptureOptions {
    /// Tier W settle window before a close-write / moved-to image is read
    /// (§4.4). Default 75 ms.
    pub settle_ms: u64,
    /// Periodic stat/hash reconciliation interval for Tier W; catches mmap
    /// writers and missed events (§4.1). Default 60 s.
    pub reconcile_interval_s: u64,
    /// Periodic capture interval for long-lived writers under Tier F (§4.4).
    /// Default 5000 ms.
    pub max_open_ms: u64,
    /// Litter grace: litter never receives a FileId unless it survives longer
    /// than this (§4.3). Default 2000 ms.
    pub litter_grace_ms: u64,
    /// Text files larger than this are stored `Whole{TextLww}` (§3.2 rule 3).
    /// Default 2 MiB.
    pub max_text_bytes: u64,
    /// Total byte budget of the volatile recovery ring (§4.3). Default
    /// 256 MiB.
    pub ring_bytes: u64,
    /// Volatile files larger than this are not mirrored into the ring (§4.3).
    /// Default 1 MiB.
    pub max_volatile_file_bytes: u64,
    /// Heavy trees excluded from the ring (§4.3 `volatile.exclude`). Entries
    /// are path prefixes; a trailing `/` matches the directory tree.
    pub volatile_exclude: Vec<String>,
    /// Optional per-path coalescing interval in milliseconds for repeated
    /// updates to an already-mirrored volatile file (`volatile.coalesce_ms`).
    /// `0` (default) writes every changed image immediately.
    pub volatile_coalesce_ms: u64,
    /// A session writing more than this many distinct files within the window
    /// joins one OpGroup (§4.4). Default 5.
    pub opgroup_min_files: usize,
    /// OpGroup window (§4.4). Default 500 ms.
    pub opgroup_window_ms: u64,
}

impl Default for CaptureOptions {
    fn default() -> Self {
        Self {
            settle_ms: 75,
            reconcile_interval_s: 60,
            max_open_ms: 5000,
            litter_grace_ms: 2000,
            max_text_bytes: 2 * 1024 * 1024,
            ring_bytes: 256 * 1024 * 1024,
            max_volatile_file_bytes: 1024 * 1024,
            volatile_exclude: vec![
                "target/".to_string(),
                "node_modules/".to_string(),
                ".venv/".to_string(),
                "dist/".to_string(),
                "build/".to_string(),
            ],
            volatile_coalesce_ms: 0,
            opgroup_min_files: 5,
            opgroup_window_ms: 500,
        }
    }
}

/// Where the base a save was edited from came from (§4.6). `CaptureMeta` with
/// non-`Authoritative` provenance MUST NOT be supplied to core as an
/// authoritative `last_read` base for auto-merge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Provenance {
    /// Bound to this save: an integration reported the generation its buffer
    /// was loaded from, or the bytes were written through the same handle
    /// that read them and that handle saw no change.
    Authoritative,
    /// Recorded as a per-session read hint; never upgrades to authority from
    /// a later unrelated open.
    Hint,
    /// Evicted, daemon restart, or never read. Writer-wins, blind.
    Unknown,
}

/// Per-event capture metadata (§4.6). Default is unknown provenance with no
/// read base, session, or op group.
#[derive(Clone, Debug)]
pub struct CaptureMeta {
    /// Actor label (e.g. `human/vscode`), if resolved.
    pub actor: Option<String>,
    /// Session key (§4.6 resolution order), if known.
    pub session: Option<String>,
    /// The projection mask the edit was made from, when recorded.
    pub read_base: Option<sheaf_core::mask::Mask>,
    /// OpGroup id this sheet joins (§4.4), if any.
    pub op_group: Option<u64>,
    /// Provenance of `read_base`.
    pub provenance: Provenance,
}

impl Default for CaptureMeta {
    fn default() -> Self {
        Self {
            actor: None,
            session: None,
            read_base: None,
            op_group: None,
            provenance: Provenance::Unknown,
        }
    }
}

impl CaptureMeta {
    /// Meta for an observation with no actor/session binding (reconciliation
    /// drift, initial import).
    pub fn unknown() -> Self {
        Self::default()
    }

    /// Meta for a save attributed to a session with a recorded base.
    pub fn hinted(
        actor: Option<String>,
        session: String,
        read_base: sheaf_core::mask::Mask,
    ) -> Self {
        Self {
            actor,
            session: Some(session),
            read_base: Some(read_base),
            op_group: None,
            provenance: Provenance::Hint,
        }
    }
}

/// One observed change to the worktree, ready for the store to plan (§4.1).
///
/// Paths are repo-relative. `Upsert` carries the full observed image: file
/// bytes, or for a symlink the target path bytes with `is_symlink` set.
/// `mode` is the raw `st_mode` from `lstat` (file-type bits plus permission
/// bits). A `Rename` reports the paired move exactly as the watcher observed
/// it; identity decisions (path-reuse, tracked-destination precedence) belong
/// to the runtime (§4.5 patterns 2/3/7/8).
#[derive(Clone, Debug)]
pub enum CaptureEvent {
    Upsert {
        path: PathBuf,
        bytes: Vec<u8>,
        is_symlink: bool,
        mode: u32,
        meta: CaptureMeta,
    },
    Remove {
        path: PathBuf,
        meta: CaptureMeta,
    },
    Rename {
        from: PathBuf,
        to: PathBuf,
        meta: CaptureMeta,
    },
    Mkdir {
        path: PathBuf,
        mode: u32,
        meta: CaptureMeta,
    },
}

/// Outcome of delivering a contiguous prefix of events through
/// [`CaptureSink::capture_batch`].
///
/// `acknowledged` is the count of leading events (`0..acknowledged`) that were
/// durably committed and may advance backend state. Any trailing suffix
/// (`acknowledged..`) was not acknowledged and MUST be retained in order by
/// the backend.
#[derive(Debug)]
pub struct BatchDeliveryResult {
    pub acknowledged: usize,
    pub error: Option<std::io::Error>,
}

impl BatchDeliveryResult {
    pub fn ok(acknowledged: usize) -> Self {
        Self {
            acknowledged,
            error: None,
        }
    }

    pub fn partial(acknowledged: usize, error: std::io::Error) -> Self {
        Self {
            acknowledged,
            error: Some(error),
        }
    }
}

/// Consumer of capture events. Returning `Ok(())` acknowledges the
/// observation; a backend MUST NOT drop an observed image if the sink fails —
/// failed events are retained and retried before any newer event. The sink
/// may block until the durable store commit.
pub trait CaptureSink: Send {
    fn capture(&mut self, event: CaptureEvent) -> std::io::Result<()>;

    /// Delivers a bounded ordered slice of capture events so implementations
    /// can amortize WAL publication via group commit. Backends advance state
    /// only for the acknowledged prefix `0..result.acknowledged` and retain
    /// `result.acknowledged..` verbatim on error.
    fn capture_batch(&mut self, events: &[CaptureEvent]) -> BatchDeliveryResult {
        for (idx, event) in events.iter().enumerate() {
            if let Err(err) = self.capture(event.clone()) {
                return BatchDeliveryResult::partial(idx, err);
            }
        }
        BatchDeliveryResult::ok(events.len())
    }
}

/// A capture backend drives observation of the worktree.
///
/// `reconcile` emits deltas based on the last observed stat+hash and never
/// silently drops unreadable states: I/O failures propagate as `Err` without
/// advancing observed state. `poll` drains backend events for up to `timeout`
/// and emits whatever settles.
pub trait CaptureBackend {
    fn reconcile(&mut self, sink: &mut dyn CaptureSink) -> std::io::Result<()>;
    fn poll(
        &mut self,
        timeout: std::time::Duration,
        sink: &mut dyn CaptureSink,
    ) -> std::io::Result<()>;
}