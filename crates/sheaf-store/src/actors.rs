//! Durable actor registry (design §1.4, §4.6).
//!
//! A [`Sheet`] carries a numeric [`ActorId`]; for those ids to resolve to
//! names after a restart — and for *newly required* actor names to survive WAL
//! replay — the registry metadata is persisted separately from the WAL. It is
//! a side file (`.sheaf/ACTORS`), **not** a WAL record kind, so persisting it
//! never shifts the planned `Sheet`/`DirOp` Lsns (§3.9 intent batch layout is
//! untouched). The file is rewritten atomically (temp, fsync, rename,
//! directory fsync) whenever a new actor is interned, and a store snapshot
//! carries the registry too ([`crate::snapshot::SnapshotExtras`]) so a recovery
//! snapshot replays with the same id→name mapping.
//!
//! [`Store::intern_actor`](crate::store::Store::intern_actor) writes the
//! registry *before* interning in memory, so a failed durable write surfaces as
//! an error instead of being hidden by an infallible in-memory intern.

use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sheaf_core::ids::ActorId;
use sheaf_core::timeline::Timeline;

use crate::fs::{Fs, PublishMode, ensure_dir_durable, publish_file};

/// Name of the durable actor registry inside `.sheaf/`.
pub const ACTORS_FILE: &str = "ACTORS";

/// One registry entry: an interned id and its name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorRecord {
    pub id: ActorId,
    pub name: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ActorError {
    #[error("actor registry i/o: {0}")]
    Io(#[from] io::Error),
    #[error("actor registry {path:?}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
}

/// Reads the durable registry, in id order. A missing file is empty.
pub fn load(fs: &dyn Fs, sheaf: &Path) -> Result<Vec<ActorRecord>, ActorError> {
    let path = sheaf.join(ACTORS_FILE);
    let bytes = match fs.read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let records: Vec<ActorRecord> = postcard::from_bytes(&bytes).map_err(|err| {
        ActorError::Corrupt {
            path: path.clone(),
            reason: err.to_string(),
        }
    })?;
    Ok(records)
}

/// Writes the registry atomically (temp, fsync, rename, directory fsync).
pub fn save(fs: &dyn Fs, sheaf: &Path, records: &[ActorRecord]) -> Result<(), ActorError> {
    ensure_dir_durable(fs, sheaf)?;
    let bytes = postcard::to_allocvec(records)
        .map_err(|err| ActorError::Corrupt {
            path: sheaf.join(ACTORS_FILE),
            reason: err.to_string(),
        })?;
    let path = sheaf.join(ACTORS_FILE);
    let tmp = sheaf.join(format!("{ACTORS_FILE}.tmp"));
    fs.write(&tmp, &bytes)?;
    fs.sync_file(&tmp)?;
    publish_file(fs, &tmp, &path, PublishMode::ReplaceOwned)?;
    Ok(())
}

/// Collects the timeline's current registry as `(id, name)` pairs in id order.
///
/// Ids are dense from 0 (the reserved `sheaf` actor is 0), so probing until the
/// first gap recovers exactly the interned set.
pub fn collect(timeline: &Timeline) -> Vec<ActorRecord> {
    let mut out = Vec::new();
    for id in 0.. {
        match timeline.actors().name(id) {
            Some(name) => out.push(ActorRecord {
                id,
                name: name.to_owned(),
            }),
            None => break,
        }
    }
    out
}

/// Restores a persisted registry into a timeline, interning names in id order
/// so the numeric ids in replayed Sheets resolve. Returns the first
/// inconsistency (a persisted id that does not reproduce) for the caller to
/// surface.
pub fn restore(timeline: &mut Timeline, records: &[ActorRecord]) -> Result<(), ActorError> {
    for record in records {
        let id = timeline.intern_actor(&record.name);
        if id != record.id {
            return Err(ActorError::Corrupt {
                path: PathBuf::from(ACTORS_FILE),
                reason: format!(
                    "actor {} persisted as id {}, replay interns it as {id}",
                    record.name, record.id
                ),
            });
        }
    }
    Ok(())
}

/// The id the next interned actor will receive in `timeline` (the first gap in
/// the dense id sequence), used to persist the registry before interning.
pub fn next_id(timeline: &Timeline) -> ActorId {
    (0..)
        .find(|id| timeline.actors().name(*id).is_none())
        .unwrap_or(0)
}