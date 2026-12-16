//! Private transaction staging directories and slots (design §3.9).
//!
//! For each filesystem a plan touches, the executor creates a private staging
//! directory `.sheaf-txn-<txn>/` **exclusively** (`mkdir`, which fails if it
//! exists) at the topmost worktree directory on that filesystem. It holds an
//! `OWNER` file (store id, generation id, txn) and is fsynced with its parent.
//! An existing entry refuses the plan. Each step's staging entry (its *slot*)
//! is `.sheaf-txn-<txn>/<step>`; the slot is the second exchange operand for
//! the step's `RENAME_EXCHANGE` / `RENAME_NOREPLACE`.
//!
//! Staging directories are hard-ignored by capture, watcher, and Git. After
//! commit and the open-handle grace period, only entries whose complete typed
//! image or manifest is durably recoverable may be removed, after checking
//! `OWNER`. Startup conservatively inventories unmatched nonempty staging
//! directories as **recovery artifacts**, retaining them in place with their
//! ownership information; it never recursively deletes them, and repair never
//! recursively deletes unmatched staging artifacts.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sheaf_core::ids::TxnId;

use crate::blobs::BlobStore;
use crate::fs::{Fs, PublishMode, ensure_dir_durable, publish_file, write_new_durable};
use crate::record::DriftImage;
use crate::worktree::Worktree;

/// Prefix of a staging directory name.
pub const STAGING_PREFIX: &str = ".sheaf-txn-";
/// Name of the ownership file inside a staging directory.
pub const OWNER_FILE: &str = "OWNER";

/// The `OWNER` file contents (design §3.9 step 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagingOwner {
    /// Stable store identity, persisted as `.sheaf/STORE_ID`.
    pub store_id: u64,
    /// The generation the transaction belongs to.
    pub generation: u64,
    /// The transaction id (the `TxnBegin` Lsn).
    pub txn: TxnId,
}

#[derive(Debug, thiserror::Error)]
pub enum StagingError {
    #[error("staging i/o: {0}")]
    Io(#[from] io::Error),
    #[error("staging reservation for txn {txn} is already occupied")]
    Occupied { txn: TxnId },
    #[error("staging {path:?}: {reason}")]
    BadOwner { path: PathBuf, reason: String },
    #[error("worktree: {0}")]
    Worktree(#[from] crate::worktree::WorktreeError),
}

/// A staging directory retained in place as a recovery artifact (§3.9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryArtifact {
    /// The transaction the directory name carries (`.sheaf-txn-<txn>`).
    pub txn: TxnId,
    /// The `.sheaf-txn-<txn>/` directory, retained where it is.
    pub dir: PathBuf,
    /// Its `OWNER` contents, when readable.
    pub owner: Option<StagingOwner>,
    /// The slot entries inside it (never recursively deleted; empty when a
    /// crash left only the `OWNER`).
    pub entries: Vec<PathBuf>,
}

/// Name of the orphan archive directory under `.sheaf/ingress/` (§3.9).
pub const ORPHANS_DIR: &str = "orphans";
/// Name of the typed manifest inside every preserved orphan archive.
pub const ORPHAN_MANIFEST_FILE: &str = "MANIFEST";

/// The typed manifest of one preserved orphan staging directory (§3.9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanManifest {
    /// The orphan's txn: the original `.sheaf-txn-<txn>` number.
    pub txn: TxnId,
    /// The preserved `OWNER` contents, when they were readable.
    pub owner: Option<StagingOwner>,
    /// The preserved slot entries, as paths relative to the archive dir.
    pub entries: Vec<PathBuf>,
    /// Archive time, seconds since the Unix epoch.
    pub archived_at_secs: u64,
}

/// One preserved orphan staging archive (§3.9 startup): the whole original
/// directory, renamed under `.sheaf/ingress/orphans/` (no content copies),
/// retained and recoverable until explicit consumption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrphanArchive {
    /// The archive directory under `.sheaf/ingress/orphans/`.
    pub dir: PathBuf,
    /// Its typed manifest.
    pub manifest: OrphanManifest,
}

/// Staging-directory operations rooted at a worktree.
#[derive(Clone, Debug)]
pub struct Staging {
    fs: Arc<dyn Fs>,
    root: PathBuf,
}

impl Staging {
    pub fn new(fs: Arc<dyn Fs>, root: impl Into<PathBuf>) -> Self {
        Staging {
            fs,
            root: root.into(),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The staging directory name for `txn`.
    pub fn dir_name(txn: TxnId) -> String {
        format!("{STAGING_PREFIX}{txn}")
    }

    /// The staging directory path for `txn`.
    pub fn dir_path(&self, txn: TxnId) -> PathBuf {
        self.root.join(Self::dir_name(txn))
    }

    /// The slot path for step `step` of `txn`: `.sheaf-txn-<txn>/<step>`.
    pub fn slot_path(&self, txn: TxnId, step: u32) -> PathBuf {
        sheaf_core::path_policy::join_rel_path(&self.root, &self.slot_relpath(txn, step))
    }

    /// The slot as a worktree-relative path, for observation and
    /// materialization.
    pub fn slot_relpath(&self, txn: TxnId, step: u32) -> sheaf_core::dirop::RelPath {
        sheaf_core::dirop::RelPath::new(format!("{STAGING_PREFIX}{txn}/{step}"))
            .expect("a staging slot path is always a valid relative path")
    }

    /// The guarded-displacement staged post-image slot (`<step>.new`).
    pub fn slot_new_relpath(&self, txn: TxnId, step: u32) -> sheaf_core::dirop::RelPath {
        sheaf_core::dirop::RelPath::new(format!("{STAGING_PREFIX}{txn}/{step}.new"))
            .expect("a staging slot path is always a valid relative path")
    }

    /// The guarded-displacement displaced-original slot (`<step>.old`).
    pub fn slot_old_relpath(&self, txn: TxnId, step: u32) -> sheaf_core::dirop::RelPath {
        sheaf_core::dirop::RelPath::new(format!("{STAGING_PREFIX}{txn}/{step}.old"))
            .expect("a staging slot path is always a valid relative path")
    }

    /// The guarded-displacement staged post-image path (`.sheaf-txn-<txn>/<step>.new`).
    pub fn slot_new_path(&self, txn: TxnId, step: u32) -> PathBuf {
        sheaf_core::path_policy::join_rel_path(&self.root, &self.slot_new_relpath(txn, step))
    }

    /// The guarded-displacement displaced-original path (`.sheaf-txn-<txn>/<step>.old`).
    pub fn slot_old_path(&self, txn: TxnId, step: u32) -> PathBuf {
        sheaf_core::path_policy::join_rel_path(&self.root, &self.slot_old_relpath(txn, step))
    }

    /// Relatively expresses the slot under the worktree root, for logging.
    pub fn slot_rel(&self, txn: TxnId, step: u32) -> PathBuf {
        PathBuf::from(Self::dir_name(txn)).join(step.to_string())
    }

    /// Reserves the staging directory exclusively (`mkdir`, fails if it
    /// exists), writes `OWNER`, and fsyncs the file with its parent (§3.9
    /// step 2). An existing entry refuses the plan.
    pub fn reserve(&self, owner: &StagingOwner) -> Result<PathBuf, StagingError> {
        let dir = self.dir_path(owner.txn);
        match self.fs.create_dir_durable(&dir) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                return Err(StagingError::Occupied { txn: owner.txn })
            }
            Err(err) => return Err(err.into()),
        }
        self.write_owner(&dir, owner)?;
        Ok(dir)
    }

    /// Reopens an existing staging directory for a resumed (recovered)
    /// transaction, validating its `OWNER` **identity**: `(store_id, txn)`.
    ///
    /// The transaction id is the `TxnBegin` Lsn, which the durable watermark
    /// reservation never reissues, so a staging directory can only belong to
    /// one transaction of one store. The `generation` in `OWNER` records the
    /// generation that *reserved* the directory; a pending intent rolled
    /// forward across a repair generation keeps its original directory,
    /// whose OWNER carries the older generation, so a generation mismatch is
    /// expected here and accepted — it is exactly the repair case. Any other
    /// mismatch (different store, different transaction, missing or
    /// unreadable `OWNER`) refuses.
    pub fn resume(&self, owner: &StagingOwner) -> Result<PathBuf, StagingError> {
        let dir = self.dir_path(owner.txn);
        match self.fs.metadata(&dir) {
            Ok(meta) if meta.is_dir => {}
            Ok(_) => {
                return Err(StagingError::BadOwner {
                    path: dir,
                    reason: "not a directory".to_owned(),
                })
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(StagingError::BadOwner {
                    path: self.dir_path(owner.txn),
                    reason: "missing".to_owned(),
                })
            }
            Err(err) => return Err(err.into()),
        }
        let found = self.read_owner(owner.txn)?;
        match found {
            Some(existing)
                if existing.store_id == owner.store_id && existing.txn == owner.txn =>
            {
                Ok(dir)
            }
            Some(existing) => Err(StagingError::BadOwner {
                path: self.dir_path(owner.txn),
                reason: format!("OWNER mismatch: {existing:?}"),
            }),
            None => Err(StagingError::BadOwner {
                path: self.dir_path(owner.txn),
                reason: "missing OWNER".to_owned(),
            }),
        }
    }

    /// Resumes an existing staging directory, or reserves it when the crash
    /// preceded the reservation. Recovery of a pending intent uses this: a
    /// directory created before the crash is resumed under its original
    /// identity (its `OWNER` may record an older generation — exactly the
    /// repair case), a directory that never got created is reserved, and any
    /// other `OWNER` problem is an explicit error, never silently
    /// re-reserved over.
    pub fn resume_or_reserve(&self, owner: &StagingOwner) -> Result<PathBuf, StagingError> {
        let dir = self.dir_path(owner.txn);
        match self.fs.metadata(&dir) {
            Ok(meta) if meta.is_dir => self.resume(owner),
            Ok(_) => Err(StagingError::BadOwner {
                path: dir,
                reason: "not a directory".to_owned(),
            }),
            Err(err) if err.kind() == io::ErrorKind::NotFound => self.reserve(owner),
            Err(err) => Err(err.into()),
        }
    }

    fn write_owner(&self, dir: &Path, owner: &StagingOwner) -> Result<(), StagingError> {
        let path = dir.join(OWNER_FILE);
        let tmp = dir.join(format!(".{OWNER_FILE}.tmp"));
        let bytes = postcard::to_allocvec(owner)
            .map_err(|err| StagingError::BadOwner {
                path: path.clone(),
                reason: err.to_string(),
            })?;
        write_new_durable(&*self.fs, &tmp, &path, &bytes)?;
        Ok(())
    }

    /// Reads a staging directory's `OWNER`, if present.
    pub fn read_owner(&self, txn: TxnId) -> Result<Option<StagingOwner>, StagingError> {
        let path = self.dir_path(txn).join(OWNER_FILE);
        let bytes = match self.fs.read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let owner: StagingOwner = postcard::from_bytes(&bytes).map_err(|err| {
            StagingError::BadOwner {
                path,
                reason: err.to_string(),
            }
        })?;
        Ok(Some(owner))
    }

    /// Inventories every `.sheaf-txn-*` directory under the root (§3.9
    /// startup). EVERY owned directory is reported — including an OWNER-only
    /// directory a crash left between the reservation and its first slot —
    /// with its ownership information; entries are never recursively
    /// deleted. The startup pass preserves the orphans whose numbers carry
    /// no durable intent before those numbers may be reused.
    pub fn inventory(&self) -> Result<Vec<RecoveryArtifact>, StagingError> {
        let mut out = Vec::new();
        for path in self.fs.read_dir(&self.root)? {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some(txn) = name.strip_prefix(STAGING_PREFIX) else {
                continue;
            };
            let Ok(txn) = txn.parse::<TxnId>() else {
                continue;
            };
            let owner = self.read_owner(txn)?;
            let entries: Vec<PathBuf> = self
                .fs
                .read_dir(&path)?
                .into_iter()
                .filter(|entry| entry.file_name().and_then(|n| n.to_str()) != Some(OWNER_FILE))
                .collect();
            out.push(RecoveryArtifact {
                txn,
                dir: path,
                owner,
                entries,
            });
        }
        out.sort_by(|a, b| a.dir.cmp(&b.dir));
        Ok(out)
    }

    /// The `.sheaf/ingress/orphans/` directory.
    fn orphans_dir(&self) -> PathBuf {
        self.root
            .join(crate::format::SHEAF_DIR)
            .join(crate::receipts::INGRESS_DIR)
            .join(ORPHANS_DIR)
    }

    /// Preserves one orphan staging directory (§3.9 startup): the whole
    /// directory is renamed under `.sheaf/ingress/orphans/` under a uniquely
    /// reserved name (rename-no-replace; never deleted, no content copies),
    /// a typed manifest records its ownership and preserved entries, and
    /// both directories — the worktree root the orphan left and the archive
    /// directory — are fsynced. The orphan's number may be reused only
    /// after this returns; the archive is retained and recoverable until
    /// explicit consumption.
    pub fn preserve_orphan(
        &self,
        artifact: &RecoveryArtifact,
    ) -> Result<PathBuf, StagingError> {
        let orphans = self.orphans_dir();
        ensure_dir_durable(&*self.fs, &orphans)?;
        let manifest = OrphanManifest {
            txn: artifact.txn,
            owner: artifact.owner,
            entries: artifact
                .entries
                .iter()
                .map(|entry| {
                    entry
                        .strip_prefix(&artifact.dir)
                        .unwrap_or(entry.as_path())
                        .to_path_buf()
                })
                .collect(),
            archived_at_secs: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        };
        let bytes = postcard::to_allocvec(&manifest).map_err(|err| StagingError::BadOwner {
            path: orphans.clone(),
            reason: err.to_string(),
        })?;
        // Uniquely reserve the archive name: rename-no-replace refuses an
        // existing destination, so the nonce advances until the name is
        // free. The whole directory moves; no content is copied.
        let ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let mut attempt = 0u32;
        let dest = loop {
            let name = if attempt == 0 {
                format!("orphan-{}-{ns}", artifact.txn)
            } else {
                format!("orphan-{}-{ns}-{attempt}", artifact.txn)
            };
            let candidate = orphans.join(name);
            match publish_file(&*self.fs, &artifact.dir, &candidate, PublishMode::NoReplace) {
                Ok(()) => break candidate,
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists && attempt < 1000 => {
                    attempt += 1;
                }
                Err(err) => return Err(err.into()),
            }
        };
        // The typed manifest rides inside the preserved directory.
        let manifest_path = dest.join(ORPHAN_MANIFEST_FILE);
        let manifest_tmp = dest.join(format!(".{ORPHAN_MANIFEST_FILE}.tmp"));
        write_new_durable(&*self.fs, &manifest_tmp, &manifest_path, &bytes)?;
        Ok(dest)
    }

    /// The preserved orphan archives under `.sheaf/ingress/orphans/`, sorted
    /// by name: retained and recoverable until explicit consumption. An
    /// archive whose manifest is unreadable is an error, never skipped:
    /// discovery fails closed while the bytes stay intact.
    pub fn orphan_archives(&self) -> Result<Vec<OrphanArchive>, StagingError> {
        let orphans = self.orphans_dir();
        let entries = match self.fs.read_dir(&orphans) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        };
        let mut out = Vec::new();
        for path in entries {
            let manifest_path = path.join(ORPHAN_MANIFEST_FILE);
            let bytes = match self.fs.read(&manifest_path) {
                Ok(bytes) => bytes,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    return Err(StagingError::BadOwner {
                        path: manifest_path,
                        reason: "missing MANIFEST".to_owned(),
                    })
                }
                Err(err) => return Err(err.into()),
            };
            let manifest: OrphanManifest = postcard::from_bytes(&bytes).map_err(|err| {
                StagingError::BadOwner {
                    path: manifest_path,
                    reason: err.to_string(),
                }
            })?;
            out.push(OrphanArchive { dir: path, manifest });
        }
        out.sort_by(|a, b| a.dir.cmp(&b.dir));
        Ok(out)
    }

    /// Post-commit cleanup: removes only slot entries whose complete typed
    /// image or manifest is durably recoverable (per `recoverable`), after
    /// checking `OWNER`, then removes the staging directory if it is empty.
    /// Never recurses into a directory with unmatched entries. Returns the
    /// removed slot paths.
    pub fn cleanup(
        &self,
        owner: &StagingOwner,
        _blobs: &BlobStore,
        worktree: &Worktree,
        recoverable: &dyn Fn(&Path, &DriftImage) -> bool,
    ) -> Result<Vec<PathBuf>, StagingError> {
        let dir = self.dir_path(owner.txn);
        match self.fs.metadata(&dir) {
            Ok(meta) if meta.is_dir => {}
            _ => return Ok(Vec::new()),
        }
        let identity_matches = self
            .read_owner(owner.txn)?
            .is_some_and(|existing| {
                existing.store_id == owner.store_id && existing.txn == owner.txn
            });
        if !identity_matches {
            // OWNER identity does not match: this is not ours to clean;
            // retain it (never delete unknown repair-era slots).
            return Ok(Vec::new());
        }
        let mut removed = Vec::new();
        for entry in self.fs.read_dir(&dir)? {
            if entry.file_name().and_then(|n| n.to_str()) == Some(OWNER_FILE) {
                continue;
            }
            let Some(rel) = entry
                .strip_prefix(&self.root)
                .ok()
                .and_then(|r| sheaf_core::path_policy::normalize_native_rel_path(r).ok())
            else {
                continue;
            };
            let image = worktree.drift_image(&rel, _blobs)?;
            if recoverable(&entry, &image) {
                self.fs.remove_file_durable(&entry)?;
                removed.push(entry);
            }
            // Unmatched entries are retained in place (§3.9).
        }
        // Remove the staging directory (and its OWNER) only when empty.
        let leftover = self
            .fs
            .read_dir(&dir)?
            .into_iter()
            .filter(|entry| entry.file_name().and_then(|n| n.to_str()) != Some(OWNER_FILE))
            .count();
        if leftover == 0 {
            let _ = self.fs.remove_file_durable(&dir.join(OWNER_FILE));
            let _ = self.fs.remove_dir_durable(&dir);
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{FaultFs, Fs};
    use std::path::PathBuf;
    use std::sync::Arc;

    const STORE: u64 = 7;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn setup() -> (Arc<FaultFs>, Staging) {
        let fs = Arc::new(FaultFs::new());
        fs.create_dir_all(&p("/wt")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        fs.sync_dir(&p("/wt")).unwrap();
        let staging = Staging::new(fs.clone(), p("/wt"));
        (fs, staging)
    }

    fn owner(txn: TxnId) -> StagingOwner {
        StagingOwner {
            store_id: STORE,
            generation: 1,
            txn,
        }
    }

    #[test]
    fn reserve_is_exclusive_and_writes_durable_owner() {
        let (fs, staging) = setup();
        let dir = staging.reserve(&owner(10)).unwrap();
        assert_eq!(dir, p("/wt/.sheaf-txn-10"));
        assert!(fs.exists(&dir));
        assert_eq!(staging.read_owner(10).unwrap(), Some(owner(10)));
        // An existing entry refuses the plan.
        assert!(matches!(
            staging.reserve(&owner(10)),
            Err(StagingError::Occupied { txn: 10 })
        ));
    }

    #[test]
    fn resume_validates_identity_not_generation() {
        let (_fs, staging) = setup();
        staging.reserve(&owner(10)).unwrap();
        // Same store and txn, newer generation: resumes.
        let newer = StagingOwner {
            store_id: STORE,
            generation: 2,
            txn: 10,
        };
        assert_eq!(staging.resume(&newer).unwrap(), p("/wt/.sheaf-txn-10"));
        // A different store refuses.
        let foreign = StagingOwner {
            store_id: STORE + 1,
            generation: 1,
            txn: 10,
        };
        assert!(matches!(
            staging.resume(&foreign),
            Err(StagingError::BadOwner { .. })
        ));
        // A missing directory is an explicit error, never a silent reserve.
        assert!(matches!(
            staging.resume(&owner(11)),
            Err(StagingError::BadOwner { .. })
        ));
        // resume_or_reserve creates what is missing and resumes what exists.
        assert_eq!(
            staging.resume_or_reserve(&owner(11)).unwrap(),
            p("/wt/.sheaf-txn-11")
        );
        assert_eq!(staging.read_owner(11).unwrap(), Some(owner(11)));
        assert_eq!(
            staging.resume_or_reserve(&newer).unwrap(),
            p("/wt/.sheaf-txn-10")
        );
    }

    #[test]
    fn inventory_enumerates_every_owned_directory() {
        let (fs, staging) = setup();
        staging.reserve(&owner(10)).unwrap();
        fs.write(&p("/wt/.sheaf-txn-10/0"), b"parked").unwrap();
        // An OWNER-only directory — a crash between the reservation and the
        // first slot — is an orphan and MUST be enumerated: the WAL reissues
        // its number, and silently skipping it let a fresh plan collide with
        // the surviving reservation (`reserve` then refuses `Occupied`).
        staging.reserve(&owner(11)).unwrap();
        // A non-staging entry is ignored.
        fs.write(&p("/wt/notes.txt"), b"x").unwrap();

        let artifacts = staging.inventory().unwrap();
        assert_eq!(artifacts.len(), 2);
        assert_eq!(artifacts[0].txn, 10);
        assert_eq!(artifacts[0].dir, p("/wt/.sheaf-txn-10"));
        assert_eq!(artifacts[0].owner, Some(owner(10)));
        assert_eq!(artifacts[0].entries, vec![p("/wt/.sheaf-txn-10/0")]);
        assert_eq!(artifacts[1].txn, 11);
        assert_eq!(artifacts[1].dir, p("/wt/.sheaf-txn-11"));
        assert_eq!(artifacts[1].owner, Some(owner(11)));
        assert!(artifacts[1].entries.is_empty());
    }

    /// An orphan is preserved whole under `.sheaf/ingress/orphans/` (rename,
    /// typed manifest, no content copies) before its number may be reused;
    /// the archive is retained until explicit consumption.
    #[test]
    fn preserve_orphan_archives_whole_and_frees_the_number() {
        let (fs, staging) = setup();
        staging.reserve(&owner(13)).unwrap();
        fs.write(&p("/wt/.sheaf-txn-13/0"), b"parked").unwrap();
        fs.sync_file(&p("/wt/.sheaf-txn-13/0")).unwrap();
        // An OWNER-only orphan too: every orphan byte is preserved.
        staging.reserve(&owner(14)).unwrap();

        let artifacts = staging.inventory().unwrap();
        assert_eq!(artifacts.len(), 2);
        let dest = staging.preserve_orphan(&artifacts[0]).unwrap();
        assert!(!fs.exists(&p("/wt/.sheaf-txn-13")));
        assert!(fs.exists(&dest.join("OWNER")));
        assert_eq!(fs.content(&dest.join("0")).unwrap(), b"parked");
        let dest2 = staging.preserve_orphan(&artifacts[1]).unwrap();
        assert!(!fs.exists(&p("/wt/.sheaf-txn-14")));
        assert!(fs.exists(&dest2.join("OWNER")));

        // The typed manifests record ownership and preserved entries.
        let archives = staging.orphan_archives().unwrap();
        assert_eq!(archives.len(), 2);
        assert_eq!(archives[0].dir, dest);
        assert_eq!(archives[0].manifest.txn, 13);
        assert_eq!(archives[0].manifest.owner, Some(owner(13)));
        assert_eq!(archives[0].manifest.entries, vec![PathBuf::from("0")]);
        assert_eq!(archives[1].manifest.txn, 14);
        assert!(archives[1].manifest.entries.is_empty());

        // The numbers are free again: a fresh plan reserves them, and the
        // archives survive until explicit consumption.
        assert_eq!(
            staging.reserve(&owner(13)).unwrap(),
            p("/wt/.sheaf-txn-13")
        );
        assert!(fs.exists(&dest.join("OWNER")));
    }

    #[test]
    fn cleanup_retains_unmatched_and_unrecoverable_entries() {
        let (fs, staging) = setup();
        fs.create_dir_all(&p("/blobs")).unwrap();
        fs.sync_dir(&p("/blobs")).unwrap();
        let blobs = BlobStore::open(fs.clone(), p("/blobs"));
        let worktree = Worktree::new(fs.clone(), p("/wt"));

        staging.reserve(&owner(10)).unwrap();
        // A parked slot entry.
        fs.write(&p("/wt/.sheaf-txn-10/0"), b"parked").unwrap();

        // The owner declines recovery: the entry is retained in place.
        let removed = staging
            .cleanup(&owner(10), &blobs, &worktree, &|_, _| false)
            .unwrap();
        assert!(removed.is_empty());
        assert!(fs.exists(&p("/wt/.sheaf-txn-10/0")));
        assert!(fs.exists(&p("/wt/.sheaf-txn-10")));

        // A different store's cleanup never touches it.
        let foreign = StagingOwner {
            store_id: STORE + 1,
            generation: 1,
            txn: 10,
        };
        let removed = staging
            .cleanup(&foreign, &blobs, &worktree, &|_, _| true)
            .unwrap();
        assert!(removed.is_empty());
        assert!(fs.exists(&p("/wt/.sheaf-txn-10/0")));

        // The matching owner accepting recovery removes the slot and the
        // now-empty directory.
        let removed = staging
            .cleanup(&owner(10), &blobs, &worktree, &|_, _| true)
            .unwrap();
        assert_eq!(removed, vec![p("/wt/.sheaf-txn-10/0")]);
        assert!(!fs.exists(&p("/wt/.sheaf-txn-10")));
    }
}