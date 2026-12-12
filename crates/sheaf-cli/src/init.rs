//! `sheaf init`: enroll a project without a daemon.
//!
//! Sequence: probe the root, optionally archive a legacy v1 store (explicit
//! `--archive-legacy` only, never clobbering), [`Store::init`] through
//! [`RealFs`] — which refuses any existing store before writing — drop that
//! facade, acquire the store's single-writer flock (the same
//! `.sheaf/run/lock` the daemon holds), reopen under the lock so the import
//! never runs on a stale [`Timeline`], load the capture options from the
//! store config, and build the watcher backend (watches installed BEFORE the
//! scan; the initial scan already mirrors volatile bytes into the ring).
//!
//! The initial tracked tree then streams through the shared
//! [`sheaf_capture::initial::InitialWalk`] into the store's atomic importer
//! ([`Store::import_entries`]): one Base batch plus the Import marker, no
//! per-file capture transactions, and no second walk convention. While still
//! under the same lock, the actual `backend.reconcile` runs through the
//! durable [`CaptureBridge`]: the initial duplicate events re-emit but no-op
//! at the consumer, changed observations commit, and everything observed is
//! durable before init succeeds.
//!
//! Every entry is committed before it counts; ignored, volatile, and litter
//! paths are classified out by the shared rules, never counted-but-unstored.
//! Failures preserve the store and artifacts; the actionable recovery is a
//! daemon start (re-running `init` can never proceed on an existing
//! skeleton).

use std::io;
use std::path::Path;
use std::sync::Arc;

use serde_json::json;
use sheaf_capture::initial::{InitialEntry, InitialWalk};
use sheaf_capture::watcher::WatcherBackend;
use sheaf_capture::{CaptureBackend, CaptureOptions};
use sheaf_store::format::{FORMAT_MAJOR, FORMAT_MINOR, StoreProbe, archive_legacy, probe};
use sheaf_store::fs::RealFs;
use sheaf_store::store::{ImportEntry, Store};
use sheafd::capture::{CaptureBridge, RuntimeStats};
use sheafd::lock::WriterLock;

use crate::error::CliError;
use crate::report;

pub fn run(root: &Path, archive: bool, json_mode: bool) -> Result<(), CliError> {
    let probe = probe(root).map_err(CliError::from)?;
    let archived = match probe {
        StoreProbe::Legacy => {
            if !archive {
                return Err(CliError::from(sheaf_store::format::FormatError::Legacy {
                    path: root.join(".sheaf"),
                }));
            }
            let archived = archive_legacy(root).map_err(CliError::from)?;
            tracing::debug!(archive = %archived.display(), "legacy_store_archived");
            Some(archived)
        }
        // Existing stores are refused by Store::init verbatim, before any
        // write; never silently reinitialized.
        StoreProbe::V2 { .. } | StoreProbe::Unrecognized { .. } => None,
        StoreProbe::Absent => None,
    };

    // Create the skeleton; this is also the refusal point for an existing
    // store (init_skeleton probes before writing). The returned facade
    // predates the single-writer lock and is dropped right here.
    Store::init(Arc::new(RealFs), root.to_path_buf()).map_err(CliError::from)?;

    // Protect the import against concurrent daemon writers with the same
    // flock the daemon holds for its lifetime.
    let lock = WriterLock::acquire(&root.join(".sheaf").join("run")).map_err(|err| {
        CliError::new(
            "lock_held",
            format!(
                "cannot import into {}: {err}; the store skeleton exists at {} and re-running `sheaf init` can never proceed on an existing skeleton. Wait for the other writer to finish, then start the daemon with `sheaf daemon start` — it completes reconciliation on start.",
                root.display(),
                root.join(".sheaf").display()
            ),
        )
    })?;

    // Reopen under the lock: a fresh Timeline, never a stale facade.
    let mut store = Store::open(Arc::new(RealFs), root.to_path_buf()).map_err(CliError::from)?;

    // Capture options load before backend construction; the shared config
    // file carries the [capture]/[volatile]/[opgroup] sections.
    let options = CaptureOptions::from_config(&root.join(".sheaf").join("config.toml"))
        .map_err(|err| {
            CliError::new(
                "config",
                format!(
                    "cannot load capture options from {}: {err}; fix the file, then start the daemon with `sheaf daemon start` — it completes reconciliation on start.",
                    root.join(".sheaf").join("config.toml").display()
                ),
            )
        })?;

    // Watches are installed BEFORE the scan (watch-then-scan); the initial
    // scan also mirrors eligible volatile bytes into the ring, so volatile
    // data is durable before the import even starts.
    let mut backend = WatcherBackend::new(root.to_path_buf(), options)
        .map_err(|err| import_error(root, &err))?;

    // Atomic import: stream the shared initial walk into the store importer,
    // moving InitialEntry fields into the Store's ImportEntry by value. The
    // import materializes nothing (the bytes are already on disk), so its
    // size is reported as the counted entries, not the executor's writes.
    let walk = InitialWalk::new(backend.root(), backend.classifier());
    let (mut files, mut dirs) = (0u64, 0u64);
    let entries = walk.map(|entry| {
        entry.map(|entry| {
            if entry.is_dir {
                dirs += 1;
            } else {
                files += 1;
            }
            map_import_entry(entry)
        })
    });
    let report = store
        .import_entries(entries)
        .map_err(|err| import_store_error(root, &err))?;

    // Reconcile the queued changes through the durable bridge under the same
    // lock: the initial duplicate events re-emit but no-op at the consumer,
    // changed observations commit, and volatile ring state is durable before
    // init succeeds.
    let mut stats = RuntimeStats::default();
    {
        let mut bridge = CaptureBridge::new(&mut store, &mut stats);
        backend
            .reconcile(&mut bridge)
            .map_err(|err| reconcile_error(root, &err))?;
    }
    drop(lock);

    let report_json = json!({
        "root": root.display().to_string(),
        "format": { "major": FORMAT_MAJOR, "minor": FORMAT_MINOR },
        "archived_legacy": archived.as_ref().map(|p| p.display().to_string()),
        "import": {
            "txn": report.txn,
            "files": files,
            "dirs": dirs,
        },
        "reconcile": {
            "commits": stats.commits,
            "events_processed": stats.events_processed,
            "events_deferred": stats.events_deferred,
            "bytes_captured": stats.bytes_captured,
        },
    });
    tracing::debug!(
        txn = report.txn,
        files,
        dirs,
        events = stats.events_processed,
        deferred = stats.events_deferred,
        "base_import_complete"
    );
    report::print_result("init", &report_json, json_mode)
}

/// Map a shared initial-walk entry into the Store's import entry, moving
/// every field by value (the shapes are the same frozen contract).
fn map_import_entry(entry: InitialEntry) -> ImportEntry {
    ImportEntry {
        path: entry.path,
        bytes: entry.bytes,
        is_symlink: entry.is_symlink,
        mode: entry.mode,
        is_dir: entry.is_dir,
    }
}

/// Failures preserve the store and artifacts; the actionable recovery is a
/// daemon start. Never advise deleting observed history, and never advise
/// re-running `init` on an existing skeleton.
fn import_error(root: &Path, err: &io::Error) -> CliError {
    CliError::new(
        "import_failed",
        format!(
            "initial watcher setup failed for {}: {err}\nThe store exists at {} and nothing observed was dropped. Start (or restart) the daemon with `sheaf daemon start`; it completes reconciliation and re-derives anything the import did not commit.",
            root.display(),
            root.join(".sheaf").display()
        ),
    )
}

fn import_store_error(root: &Path, err: &sheaf_store::store::StoreError) -> CliError {
    CliError::new(
        "import_failed",
        format!(
            "initial import failed for {}: {err}\nThe import is atomic: nothing was committed, and the store at {} preserves the skeleton, format, and staged artifacts. Start (or restart) the daemon with `sheaf daemon start`; it completes reconciliation and recovery on start.",
            root.display(),
            root.join(".sheaf").display()
        ),
    )
}

fn reconcile_error(root: &Path, err: &io::Error) -> CliError {
    CliError::new(
        "reconcile_failed",
        format!(
            "post-import reconciliation failed for {}: {err}\nThe atomic base import is committed and the store at {} preserves everything observed; queued changes were not all committed. Start (or restart) the daemon with `sheaf daemon start`; it completes reconciliation on start.",
            root.display(),
            root.join(".sheaf").display()
        ),
    )
}