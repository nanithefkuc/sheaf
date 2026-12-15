//! Staged step application and the bounded swap-back loop (design §3.9 step 3).
//!
//! Every step has a fixed **name tuple** `(path, slot)`, where
//! `slot = .sheaf-txn-<txn>/<step>` is recorded in the intent. The slot is the
//! second exchange operand. Step kinds:
//!
//! * **Replace** (file → file, symlink, or kind change at the same path): write
//!   and fsync the post-image at `slot`, then `renameat2(slot, path,
//!   RENAME_EXCHANGE)`. Afterwards `slot` holds the displaced entry.
//! * **Create** (`expect = None`): write the post-image at `slot`, then
//!   `renameat2(slot, path, RENAME_NOREPLACE)`. On `EEXIST` the occupant is
//!   drift: it is captured, the step stays pending, and it is reported. A
//!   create is never promoted to a replacement without a new plan.
//! * **Remove** (`write = None`): `renameat2(path, slot, RENAME_NOREPLACE)`.
//!   The slot is empty by construction, so the move cannot clobber anything.
//!
//! After every rename the destination directory is fsynced, and the source
//! directory too when they differ. The displaced entry is inspected: it is
//! deleted when it equals the expected initial typed image (a directory must
//! also match its occupancy), made durable and published as a `Drift`
//! observation when a user save raced in, and — for an unexpected subtree —
//! published as a tree manifest first and restored as a unit.
//!
//! The swap-back loop restores a parked user image with a budget of
//! `materialize.max_exchanges` attempts (default 3), including race failures.
//! A newly displaced user image is published before any next attempt; at the
//! budget limit a `Drift { exhausted: true }` record is published so recovery
//! never restarts the loop, and the path stays pending.

use std::io;
use std::path::{Path, PathBuf};

use sheaf_core::dirop::RelPath;
use sheaf_core::ids::{Lsn, TxnId};
use sheaf_core::txn::{DirStep, FileImage, MaterializeStep};

use crate::blobs::{BlobStore, BlobStoreError};
use crate::fs::{Fs, PERMISSION_MASK};
use crate::observations::{Observation, ObservationLog};
use crate::record::{DriftImage, Record};
use crate::staging::Staging;
use crate::wal::{WalError, WalWriter};
use crate::worktree::{ObservedImage, Worktree, WorktreeError, drift_image_matches_expect, matches};

/// Failure while applying a step through staging.
#[derive(Debug, thiserror::Error)]
pub enum MaterializeError {
    #[error("wal: {0}")]
    Wal(#[from] WalError),
    #[error("blob: {0}")]
    Blob(#[from] BlobStoreError),
    #[error("worktree: {0}")]
    Worktree(#[from] WorktreeError),
    #[error("io ({op} {} -> {}): {source}", .from.display(), .to.display())]
    Rename {
        op: &'static str,
        from: PathBuf,
        to: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("io: {0}")]
    Io(#[from] io::Error),
}

fn rename_err(op: &'static str, from: &Path, to: &Path, source: io::Error) -> MaterializeError {
    MaterializeError::Rename {
        op,
        from: from.to_path_buf(),
        to: to.to_path_buf(),
        source,
    }
}

/// The outcome of applying (or inspecting) one write step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StepOutcome {
    /// The step's write is now visible at the path.
    Applied,
    /// The step was already in its write state.
    Skipped,
    /// Drift was found; the observation (when published or reused) is named
    /// and the path stays pending until reconciliation settles it.
    Drift { observation: Option<Lsn> },
    /// The swap-back budget was exhausted; the `exhausted` observation is
    /// published and whatever is currently visible is reported.
    Exhausted { observation: Option<Lsn> },
}

/// The shared machinery for applying one transaction's steps through staging.
///
/// Both the executor (after the intent is published) and recovery (rolling a
/// pending intent forward) drive it, so a step is applied identically whether
/// it is first attempted or resumed after a crash.
pub struct Materializer<'a> {
    fs: &'a dyn Fs,
    blobs: &'a BlobStore,
    worktree: &'a Worktree,
    staging: &'a Staging,
    wal: &'a mut WalWriter,
    observations: &'a mut ObservationLog,
    max_exchanges: u32,
}

impl<'a> Materializer<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        fs: &'a dyn Fs,
        blobs: &'a BlobStore,
        worktree: &'a Worktree,
        staging: &'a Staging,
        wal: &'a mut WalWriter,
        observations: &'a mut ObservationLog,
        max_exchanges: u32,
    ) -> Self {
        Materializer {
            fs,
            blobs,
            worktree,
            staging,
            wal,
            observations,
            max_exchanges,
        }
    }

    /// The Lsn the next published record will receive.
    pub fn next_lsn(&self) -> Lsn {
        self.wal.next_lsn()
    }

    /// Applies one write step `(path, slot)` through staging.
    pub fn apply_write(
        &mut self,
        txn: TxnId,
        step: u32,
        mat: &MaterializeStep,
    ) -> Result<StepOutcome, MaterializeError> {
        if !self.fs.supports_rename_exchange() {
            return self.apply_write_guarded(txn, step, mat);
        }
        let path_rel = mat.path.clone();
        let path_abs = sheaf_core::path_policy::join_rel_path(self.worktree.root(), &path_rel);
        let slot_abs = self.staging.slot_path(txn, step);
        let slot_rel = self.staging.slot_relpath(txn, step);

        // Recovery first: a user image parked in the slot from an earlier
        // attempt is handled before the path is touched.
        let observed = self.worktree.image(&path_rel)?;
        if self.fs.exists(&slot_abs) {
            let slot_image = self.worktree.drift_image(&slot_rel, self.blobs)?;
            // An interrupted exchange is NOT external displacement: the slot
            // holds the plan's exact `expect` and the path the exact `write`
            // — the exchange completed before the crash. The step is done:
            // fsync the path (recovery rule), clean the displaced initial
            // image away, and report skipped — no drift, no swap-back, no
            // new Sheet. The comparison is typed (hash + kind + exec); a
            // directory image never matches a file expectation.
            if drift_image_matches_expect(&slot_image, mat.expect.as_ref())
                && matches(observed.as_ref(), mat.write.as_ref())
            {
                self.fsync_file_and_parent(&path_abs)?;
                self.remove_entry(&slot_abs)?;
                return Ok(StepOutcome::Skipped);
            }
            if !drift_image_matches_expect(&slot_image, mat.write.as_ref()) {
                // A genuine displacement (the slot is neither the plan's
                // `expect` nor its `write`): a displaced user image or an
                // unexpected subtree parked here.
                return self.handle_displaced(
                    txn,
                    step,
                    &slot_abs,
                    &slot_rel,
                    &path_abs,
                    &path_rel,
                    slot_image,
                    mat.write.as_ref(),
                );
            }
            // The slot holds our own staged post-image; fall through and reuse
            // it below (the path decides whether to exchange or drop it).
        }

        if matches(observed.as_ref(), mat.write.as_ref()) {
            // The path already holds the final image: fsync it and its parent
            // anyway (recovery rule), and drop our staged image if present.
            self.fsync_file_and_parent(&path_abs)?;
            if self.fs.exists(&slot_abs) {
                self.remove_entry(&slot_abs)?;
            }
            return Ok(StepOutcome::Skipped);
        }
        if !matches(observed.as_ref(), mat.expect.as_ref()) {
            // Anything else is drift: made durable before anything happens,
            // and never overwritten (§3.9 recovery).
            let image = self.worktree.drift_image(&path_rel, self.blobs)?;
            let observation = self.publish_deduped(txn, step, image)?;
            return Ok(StepOutcome::Drift { observation });
        }

        // The path holds the expected initial image: apply the step.
        if mat.write.is_none() {
            // Remove: move the path into the (empty) slot, then inspect the
            // parked entry (§3.9): delete it when it equals the expected
            // initial image, or handle it as displaced drift if a concurrent
            // writer raced in before the rename.
            self.fs
                .rename_noreplace(&path_abs, &slot_abs)
                .map_err(|err| rename_err("rename_noreplace", &path_abs, &slot_abs, err))?;
            self.fsync_rename_dirs(&path_abs, &slot_abs)?;
            let displaced = self.worktree.drift_image(&slot_rel, self.blobs)?;
            if drift_image_matches_expect(&displaced, mat.expect.as_ref()) {
                self.remove_entry(&slot_abs)?;
                return Ok(StepOutcome::Applied);
            }
            return self.handle_displaced(
                txn,
                step,
                &slot_abs,
                &slot_rel,
                &path_abs,
                &path_rel,
                displaced,
                None,
            );
        }

        // Write (replace or create): ensure the post-image is at the slot.
        let write = mat.write.clone().expect("checked above");
        if !self.slot_holds_post_image(&slot_rel, &slot_abs, &write)? {
            let bytes = self.blobs.get(&write.blob)?;
            self.worktree.materialize(&slot_rel, &write, &bytes)?;
        }
        if mat.expect.is_none() {
            // Create: ensure parent directories exist on disk before the
            // atomic no-replace move (e.g. `view apply` creating files in new
            // directories, or `redo`/`rewind` recreating removed subtrees).
            self.worktree.ensure_parent(&path_rel)?;
            // Create: no-replace move; an occupant is drift.
            match self.fs.rename_noreplace(&slot_abs, &path_abs) {
                Ok(()) => {
                    self.fsync_rename_dirs(&path_abs, &slot_abs)?;
                    Ok(StepOutcome::Applied)
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    // The occupant (file or subtree) is drift: capture it, the
                    // step stays pending, and it is reported. Our staged image
                    // stays in the slot as a recovery artifact.
                    let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                    let observation = self.publish_deduped(txn, step, image)?;
                    Ok(StepOutcome::Drift { observation })
                }
                Err(err) => Err(rename_err("rename_noreplace", &slot_abs, &path_abs, err)),
            }
        } else {
            // Replace: exchange, then inspect the displaced entry.
            self.fs
                .rename_exchange(&slot_abs, &path_abs)
                .map_err(|err| rename_err("rename_exchange", &slot_abs, &path_abs, err))?;
            self.fsync_rename_dirs(&path_abs, &slot_abs)?;
            let displaced = self.worktree.drift_image(&slot_rel, self.blobs)?;
            if drift_image_matches_expect(&displaced, mat.expect.as_ref()) {
                // Equals the expected initial image: delete it. A directory
                // never matches a file expectation, so this is a file/symlink.
                self.remove_entry(&slot_abs)?;
                Ok(StepOutcome::Applied)
            } else {
                self.handle_displaced(
                    txn,
                    step,
                    &slot_abs,
                    &slot_rel,
                    &path_abs,
                    &path_rel,
                    displaced,
                    Some(&write),
                )
            }
        }
    }

    /// Applies one tracked-directory step, validating occupancy.
    pub fn apply_dir(
        &mut self,
        txn: TxnId,
        step: u32,
        dir: &DirStep,
    ) -> Result<StepOutcome, MaterializeError> {
        let path_rel = dir.path.clone();
        let observed = self.worktree.image(&path_rel)?;
        if dir.create {
            match observed {
                None => {
                    self.worktree.create_dir(&path_rel, dir.mode)?;
                    Ok(StepOutcome::Applied)
                }
                Some(ObservedImage::Dir { mode })
                    if mode != (dir.mode & PERMISSION_MASK) =>
                {
                    self.worktree.create_dir(&path_rel, dir.mode)?;
                    Ok(StepOutcome::Applied)
                }
                Some(ObservedImage::Dir { .. }) => Ok(StepOutcome::Skipped),
                Some(_) => {
                    let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                    let observation = self.publish_deduped(txn, step, image)?;
                    Ok(StepOutcome::Drift { observation })
                }
            }
        } else {
            match observed {
                None => Ok(StepOutcome::Skipped),
                Some(ObservedImage::Dir { .. }) => {
                    if self.worktree.dir_is_empty(&path_rel)? {
                        self.worktree.remove_dir(&path_rel)?;
                        Ok(StepOutcome::Applied)
                    } else {
                        // Non-empty: occupancy drift; retain it.
                        let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                        let observation = self.publish_deduped(txn, step, image)?;
                        Ok(StepOutcome::Drift { observation })
                    }
                }
                Some(_) => {
                    let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                    let observation = self.publish_deduped(txn, step, image)?;
                    Ok(StepOutcome::Drift { observation })
                }
            }
        }
    }

    /// Handles a displaced entry (parked in `slot`) that is not the expected
    /// initial image: a raced-in user save or an unexpected subtree. Its blobs
    /// are already durable ( [`Worktree::drift_image`] stored them); publish
    /// the `Drift` observation (reusing an identical one) and restore it via
    /// the bounded swap-back loop.
    #[allow(clippy::too_many_arguments)]
    fn handle_displaced(
        &mut self,
        txn: TxnId,
        step: u32,
        slot_abs: &Path,
        slot_rel: &RelPath,
        path_abs: &Path,
        path_rel: &RelPath,
        image: DriftImage,
        write: Option<&FileImage>,
    ) -> Result<StepOutcome, MaterializeError> {
        // Recovery never restarts an exhausted step's loop.
        if self.observations.is_exhausted(txn, step) {
            let visible = self.worktree.drift_image(path_rel, self.blobs)?;
            let observation = self.find_or_publish_exhausted(txn, step, visible)?;
            return Ok(StepOutcome::Exhausted { observation });
        }
        let observation = self.publish_deduped(txn, step, image)?;
        match self.swap_back(txn, step, slot_abs, slot_rel, path_abs, path_rel, write)? {
            SwapBack::Restored | SwapBack::RestoredExchanged => {
                Ok(StepOutcome::Drift { observation })
            }
            SwapBack::Exhausted(obs) => Ok(StepOutcome::Exhausted { observation: obs }),
        }
    }

    /// The bounded swap-back loop (§3.9). Restores the parked image (in
    /// `slot`) to `path` with at most `max_exchanges` attempts, including race
    /// failures. A newly displaced user image is published before any next
    /// attempt.
    #[allow(clippy::too_many_arguments)]
    fn swap_back(
        &mut self,
        txn: TxnId,
        step: u32,
        slot_abs: &Path,
        slot_rel: &RelPath,
        path_abs: &Path,
        path_rel: &RelPath,
        write: Option<&FileImage>,
    ) -> Result<SwapBack, MaterializeError> {
        for _ in 0..self.max_exchanges {
            self.worktree.ensure_parent(path_rel)?;
            match self.fs.rename_noreplace(slot_abs, path_abs) {
                Ok(()) => {
                    self.fsync_rename_dirs(path_abs, slot_abs)?;
                    return Ok(SwapBack::Restored);
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    // Exchange the two existing entries; the path now holds the
                    // parked image and the slot the newly displaced one.
                    self.fs
                        .rename_exchange(slot_abs, path_abs)
                        .map_err(|err| rename_err("rename_exchange", slot_abs, path_abs, err))?;
                    self.fsync_rename_dirs(path_abs, slot_abs)?;
                    // Publish a newly displaced *user* image before returning;
                    // our own staged image is not re-published.
                    let newly = self.worktree.drift_image(slot_rel, self.blobs)?;
                    let is_ours = drift_image_matches_expect(&newly, write);
                    if !is_ours {
                        let _ = self.publish_deduped(txn, step, newly)?;
                    }
                    return Ok(SwapBack::RestoredExchanged);
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    // A concurrent deletion made the path absent: retry.
                    continue;
                }
                Err(err) => return Err(rename_err("rename_noreplace", slot_abs, path_abs, err)),
            }
        }
        // Budget exhausted: publish `Drift { exhausted: true }` with whatever
        // is currently visible, so recovery never restarts the loop.
        let visible = self.worktree.drift_image(path_rel, self.blobs)?;
        let observation = self.find_or_publish_exhausted(txn, step, visible)?;
        Ok(SwapBack::Exhausted(observation))
    }

    /// Windows/W4 guarded displacement + no-replace publication (§3.9):
    /// never overwrites an unknown occupant, preserving displaced bytes in
    /// `<step>.old` until post-image `<step>.new` is published cleanly.
    fn apply_write_guarded(
        &mut self,
        txn: TxnId,
        step: u32,
        mat: &MaterializeStep,
    ) -> Result<StepOutcome, MaterializeError> {
        let path_rel = mat.path.clone();
        let path_abs = sheaf_core::path_policy::join_rel_path(self.worktree.root(), &path_rel);
        let new_abs = self.staging.slot_new_path(txn, step);
        let new_rel = self.staging.slot_new_relpath(txn, step);
        let old_abs = self.staging.slot_old_path(txn, step);
        let old_rel = self.staging.slot_old_relpath(txn, step);

        let observed = self.worktree.image(&path_rel)?;
        if self.fs.exists(&old_abs) {
            let old_image = self.worktree.drift_image(&old_rel, self.blobs)?;
            if drift_image_matches_expect(&old_image, mat.expect.as_ref()) {
                match mat.write.as_ref() {
                    None => {
                        self.remove_entry(&old_abs)?;
                        return Ok(StepOutcome::Skipped);
                    }
                    Some(write) => {
                        if matches(observed.as_ref(), Some(write)) {
                            self.fsync_file_and_parent(&path_abs)?;
                            self.remove_entry(&old_abs)?;
                            if self.fs.exists(&new_abs) {
                                self.remove_entry(&new_abs)?;
                            }
                            return Ok(StepOutcome::Skipped);
                        }
                        if observed.is_none() {
                            if !self.slot_holds_post_image(&new_rel, &new_abs, write)? {
                                let bytes = self.blobs.get(&write.blob)?;
                                self.worktree.materialize(&new_rel, write, &bytes)?;
                            }
                            self.worktree.ensure_parent(&path_rel)?;
                            return match crate::fs::publish_file(
                                self.fs,
                                &new_abs,
                                &path_abs,
                                crate::fs::PublishMode::NoReplace,
                            ) {
                                Ok(()) => {
                                    self.remove_entry(&old_abs)?;
                                    Ok(StepOutcome::Applied)
                                }
                                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                                    let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                                    let observation = self.publish_deduped(txn, step, image)?;
                                    Ok(StepOutcome::Drift { observation })
                                }
                                Err(err) => {
                                    Err(rename_err("publish_file", &new_abs, &path_abs, err))
                                }
                            };
                        }
                        let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                        let observation = self.publish_deduped(txn, step, image)?;
                        return Ok(StepOutcome::Drift { observation });
                    }
                }
            }
            return self.restore_displaced_guarded(
                txn,
                step,
                &old_abs,
                &new_abs,
                &path_abs,
                &path_rel,
                old_image,
            );
        }

        if matches(observed.as_ref(), mat.write.as_ref()) {
            self.fsync_file_and_parent(&path_abs)?;
            if self.fs.exists(&new_abs) {
                self.remove_entry(&new_abs)?;
            }
            return Ok(StepOutcome::Skipped);
        }
        if !matches(observed.as_ref(), mat.expect.as_ref()) {
            let image = self.worktree.drift_image(&path_rel, self.blobs)?;
            let observation = self.publish_deduped(txn, step, image)?;
            return Ok(StepOutcome::Drift { observation });
        }

        if mat.write.is_none() {
            match crate::fs::publish_file(
                self.fs,
                &path_abs,
                &old_abs,
                crate::fs::PublishMode::NoReplace,
            ) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                    let observation = self.publish_deduped(txn, step, image)?;
                    return Ok(StepOutcome::Drift { observation });
                }
                Err(err) => return Err(rename_err("publish_file", &path_abs, &old_abs, err)),
            }
            let displaced = self.worktree.drift_image(&old_rel, self.blobs)?;
            if drift_image_matches_expect(&displaced, mat.expect.as_ref()) {
                self.remove_entry(&old_abs)?;
                return Ok(StepOutcome::Applied);
            }
            return self.restore_displaced_guarded(
                txn,
                step,
                &old_abs,
                &new_abs,
                &path_abs,
                &path_rel,
                displaced,
            );
        }

        let write = mat.write.clone().expect("checked above");
        if !self.slot_holds_post_image(&new_rel, &new_abs, &write)? {
            let bytes = self.blobs.get(&write.blob)?;
            self.worktree.materialize(&new_rel, &write, &bytes)?;
        }
        if mat.expect.is_none() {
            self.worktree.ensure_parent(&path_rel)?;
            return match crate::fs::publish_file(
                self.fs,
                &new_abs,
                &path_abs,
                crate::fs::PublishMode::NoReplace,
            ) {
                Ok(()) => Ok(StepOutcome::Applied),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                    let observation = self.publish_deduped(txn, step, image)?;
                    Ok(StepOutcome::Drift { observation })
                }
                Err(err) => Err(rename_err("publish_file", &new_abs, &path_abs, err)),
            };
        }

        match crate::fs::publish_file(
            self.fs,
            &path_abs,
            &old_abs,
            crate::fs::PublishMode::NoReplace,
        ) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                let observation = self.publish_deduped(txn, step, image)?;
                return Ok(StepOutcome::Drift { observation });
            }
            Err(err) => return Err(rename_err("publish_file", &path_abs, &old_abs, err)),
        }
        let displaced = self.worktree.drift_image(&old_rel, self.blobs)?;
        if drift_image_matches_expect(&displaced, mat.expect.as_ref()) {
            match crate::fs::publish_file(
                self.fs,
                &new_abs,
                &path_abs,
                crate::fs::PublishMode::NoReplace,
            ) {
                Ok(()) => {
                    self.remove_entry(&old_abs)?;
                    Ok(StepOutcome::Applied)
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    let image = self.worktree.drift_image(&path_rel, self.blobs)?;
                    let observation = self.publish_deduped(txn, step, image)?;
                    Ok(StepOutcome::Drift { observation })
                }
                Err(err) => Err(rename_err("publish_file", &new_abs, &path_abs, err)),
            }
        } else {
            self.restore_displaced_guarded(
                txn,
                step,
                &old_abs,
                &new_abs,
                &path_abs,
                &path_rel,
                displaced,
            )
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn restore_displaced_guarded(
        &mut self,
        txn: TxnId,
        step: u32,
        old_abs: &Path,
        new_abs: &Path,
        path_abs: &Path,
        path_rel: &RelPath,
        image: DriftImage,
    ) -> Result<StepOutcome, MaterializeError> {
        if self.observations.is_exhausted(txn, step) {
            let visible = self.worktree.drift_image(path_rel, self.blobs)?;
            let observation = self.find_or_publish_exhausted(txn, step, visible)?;
            return Ok(StepOutcome::Exhausted { observation });
        }
        let observation = self.publish_deduped(txn, step, image)?;
        self.worktree.ensure_parent(path_rel)?;
        match crate::fs::publish_file(
            self.fs,
            old_abs,
            path_abs,
            crate::fs::PublishMode::NoReplace,
        ) {
            Ok(()) => {
                if self.fs.exists(new_abs) {
                    self.remove_entry(new_abs)?;
                }
                Ok(StepOutcome::Drift { observation })
            }
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                let visible = self.worktree.drift_image(path_rel, self.blobs)?;
                let observation = self.find_or_publish_exhausted(txn, step, visible)?;
                Ok(StepOutcome::Exhausted { observation })
            }
            Err(err) => Err(rename_err("publish_file", old_abs, path_abs, err)),
        }
    }

    /// Finds an existing identical observation or publishes this one.
    fn publish_deduped(
        &mut self,
        txn: TxnId,
        step: u32,
        image: DriftImage,
    ) -> Result<Option<Lsn>, MaterializeError> {
        if let Some(existing) = self.observations.find_duplicate(txn, step, &image) {
            return Ok(Some(existing));
        }
        let attempt = self.observations.next_attempt(txn, step);
        Ok(Some(self.publish_drift(txn, step, attempt, image, false)?))
    }

    /// On an exhausted step, reuses an identical observation or publishes the
    /// currently visible image as `exhausted`.
    fn find_or_publish_exhausted(
        &mut self,
        txn: TxnId,
        step: u32,
        image: DriftImage,
    ) -> Result<Option<Lsn>, MaterializeError> {
        if let Some(existing) = self.observations.find_duplicate(txn, step, &image) {
            return Ok(Some(existing));
        }
        let attempt = self.observations.next_attempt(txn, step);
        Ok(Some(self.publish_drift(txn, step, attempt, image, true)?))
    }

    /// Appends and publishes one `Drift` record, recording the observation.
    fn publish_drift(
        &mut self,
        txn: TxnId,
        step: u32,
        attempt: u32,
        image: DriftImage,
        exhausted: bool,
    ) -> Result<Lsn, MaterializeError> {
        let lsn = self.wal.next_lsn();
        self.wal.append_batch(&[Record::Drift {
            txn,
            step,
            attempt,
            image: image.clone(),
            exhausted,
        }])?;
        // The observation must be durable before any dependent action (§6.1:
        // no swap-back or displaced-copy release before the batch is acked).
        self.wal.sync()?;
        self.observations.record(
            lsn,
            Observation {
                id: lsn,
                txn,
                step,
                attempt,
                image,
                exhausted,
            },
        );
        Ok(lsn)
    }

    /// Whether the slot already holds the step's post-image (a resumed step).
    fn slot_holds_post_image(
        &self,
        slot_rel: &RelPath,
        slot_abs: &Path,
        write: &FileImage,
    ) -> Result<bool, MaterializeError> {
        if !self.fs.exists(slot_abs) {
            return Ok(false);
        }
        let image = self.worktree.drift_image(slot_rel, self.blobs)?;
        Ok(drift_image_matches_expect(&image, Some(write)))
    }

    fn remove_entry(&self, path: &Path) -> Result<(), MaterializeError> {
        match self.fs.metadata(path) {
            Ok(meta) if meta.is_dir => {
                self.fs.remove_dir_durable(path)?;
            }
            _ => {
                self.fs.remove_file_durable(path)?;
            }
        }
        Ok(())
    }

    fn fsync_file_and_parent(&self, path: &Path) -> Result<(), MaterializeError> {
        match self.fs.metadata(path) {
            Ok(meta) if !meta.is_symlink => {
                self.fs.sync_file(path)?;
            }
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        if self.fs.supports_dir_sync() {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    self.fs.sync_dir(parent)?;
                }
            }
        }
        Ok(())
    }

    /// fsync the destination directory and the source directory when they
    /// differ (§3.9 durability).
    fn fsync_rename_dirs(&self, dest: &Path, source: &Path) -> Result<(), MaterializeError> {
        if !self.fs.supports_dir_sync() {
            return Ok(());
        }
        let dest_parent = dest.parent().unwrap_or(dest);
        let source_parent = source.parent().unwrap_or(source);
        if !dest_parent.as_os_str().is_empty() {
            self.fs.sync_dir(dest_parent)?;
        }
        if dest_parent != source_parent && !source_parent.as_os_str().is_empty() {
            self.fs.sync_dir(source_parent)?;
        }
        Ok(())
    }
}

/// The result of one swap-back.
enum SwapBack {
    /// The parked image was moved into an absent path.
    Restored,
    /// The path was occupied; an exchange restored the parked image and the
    /// newly displaced entry was published.
    RestoredExchanged,
    /// The budget was spent; the `exhausted` observation id (if any) is
    /// returned.
    Exhausted(Option<Lsn>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{FaultFs, Fs};
    use crate::staging::{Staging, StagingOwner};
    use crate::wal::{WalOptions, WalWriter};
    use sheaf_core::blob::hash_bytes;
    use sheaf_core::dirop::RelPath;
    use sheaf_core::sheet::ContentKind;
    use std::path::PathBuf;
    use std::sync::Arc;

    const TXN: TxnId = 10;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn rel(path: &str) -> RelPath {
        RelPath::new(path).unwrap()
    }

    fn image(kind: ContentKind, bytes: &[u8], mode: u32) -> FileImage {
        FileImage {
            kind,
            blob: hash_bytes(bytes),
            mode,
        }
    }

    struct Fixture {
        fs: Arc<FaultFs>,
        blobs: BlobStore,
        worktree: Worktree,
        staging: Staging,
        wal: WalWriter,
        observations: ObservationLog,
    }

    fn setup() -> Fixture {
        let fs = Arc::new(FaultFs::new());
        fs.create_dir_all(&p("/wt")).unwrap();
        fs.create_dir_all(&p("/wal")).unwrap();
        fs.create_dir_all(&p("/blobs")).unwrap();
        let wal = WalWriter::open(fs.clone(), p("/wal"), WalOptions::default())
            .unwrap()
            .0;
        Fixture {
            blobs: BlobStore::open(fs.clone(), p("/blobs")),
            worktree: Worktree::new(fs.clone(), p("/wt")),
            staging: Staging::new(fs.clone(), p("/wt")),
            fs,
            wal,
            observations: ObservationLog::default(),
        }
    }

    impl Fixture {
        fn reserve(&self) {
            self.staging
                .reserve(&StagingOwner {
                    store_id: 1,
                    generation: 1,
                    txn: TXN,
                })
                .unwrap();
        }

        fn materializer(&mut self, max_exchanges: u32) -> Materializer<'_> {
            Materializer::new(
                &*self.fs,
                &self.blobs,
                &self.worktree,
                &self.staging,
                &mut self.wal,
                &mut self.observations,
                max_exchanges,
            )
        }

        fn published(&mut self) -> Vec<crate::wal::WalRecord> {
            self.wal.take_published_records()
        }
    }

    #[test]
    fn replace_applies_through_the_slot() {
        let mut fx = setup();
        fx.reserve();
        fx.worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
        fx.blobs.put(b"new").unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_write(TXN, 0, &step).unwrap()
        };
        assert_eq!(outcome, StepOutcome::Applied);
        assert_eq!(
            fx.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"new"),
                mode: 0o644
            })
        );
        // The displaced expected image was deleted: the slot is gone.
        assert!(!fx.fs.exists(&fx.staging.slot_path(TXN, 0)));
        // No drift observation was published.
        assert!(fx.published().is_empty());
    }

    #[test]
    fn drifted_path_is_published_and_never_overwritten() {
        let mut fx = setup();
        fx.reserve();
        // A raced-in user image where the step expects "old".
        fx.worktree.write_file(&rel("a"), b"user", 0o644).unwrap();
        fx.blobs.put(b"new").unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_write(TXN, 0, &step).unwrap()
        };
        let observation = match outcome {
            StepOutcome::Drift { observation } => observation,
            other => panic!("{other:?}"),
        };
        assert!(observation.is_some());
        // The user image is untouched ...
        assert_eq!(
            fx.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"user"),
                mode: 0o644
            })
        );
        // ... and published as a durable Drift observation before anything
        // else happens.
        let published = fx.published();
        assert_eq!(published.len(), 1);
        match &published[0].record {
            Record::Drift {
                txn,
                step: step_no,
                attempt,
                image: drift_image,
                exhausted,
            } => {
                assert_eq!(*txn, TXN);
                assert_eq!(*step_no, 0);
                assert_eq!(*attempt, 1);
                assert!(!exhausted);
                assert_eq!(
                    drift_image,
                    &DriftImage::File {
                        blob: hash_bytes(b"user"),
                        executable: false
                    }
                );
            }
            other => panic!("{other:?}"),
        }
        // Nothing was parked in the slot: no clobber, no artifact.
        assert!(!fx.fs.exists(&fx.staging.slot_path(TXN, 0)));
    }

    #[test]
    fn create_never_clobbers_an_occupant() {
        let mut fx = setup();
        fx.reserve();
        // An occupant where the plan expects an absent path: it is drift,
        // published, and never clobbered.
        fx.worktree.write_file(&rel("a"), b"user", 0o644).unwrap();
        fx.blobs.put(b"new").unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: None,
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_write(TXN, 0, &step).unwrap()
        };
        assert!(matches!(outcome, StepOutcome::Drift { observation: Some(_) }));
        assert_eq!(
            fx.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"user"),
                mode: 0o644
            })
        );
        let published = fx.published();
        assert_eq!(published.len(), 1);
        assert!(matches!(
            &published[0].record,
            Record::Drift {
                image: DriftImage::File { blob, .. },
                ..
            } if *blob == hash_bytes(b"user")
        ));
        // An absent path: the create applies through the slot with a
        // no-replace move.
        let create = MaterializeStep {
            path: rel("b"),
            expect: None,
            write: Some(image(ContentKind::Text, b"brand new", 0o644)),
        };
        fx.blobs.put(b"brand new").unwrap();
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_write(TXN, 1, &create).unwrap()
        };
        assert_eq!(outcome, StepOutcome::Applied);
        assert_eq!(
            fx.worktree.image(&rel("b")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"brand new"),
                mode: 0o644
            })
        );
    }

    #[test]
    fn exhaustion_preserves_artifacts_and_observations() {
        let mut fx = setup();
        fx.reserve();
        // A parked user image in the slot from an earlier attempt; the path
        // still holds the step's expected image.
        fx.worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
        fx.worktree
            .write_file(&fx.staging.slot_relpath(TXN, 0), b"user", 0o644)
            .unwrap();
        fx.blobs.put(b"new").unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        // A zero exchange budget: the loop is exhausted before any attempt.
        let outcome = {
            let mut m = fx.materializer(0);
            m.apply_write(TXN, 0, &step).unwrap()
        };
        let StepOutcome::Exhausted { observation } = outcome else {
            panic!("{outcome:?}");
        };
        assert!(observation.is_some());
        // The parked image and the visible image are both durable
        // observations; the exhausted one names the step.
        let published = fx.published();
        let drifts: Vec<&Record> = published
            .iter()
            .map(|entry| &entry.record)
            .filter(|record| matches!(record, Record::Drift { .. }))
            .collect();
        assert_eq!(drifts.len(), 2);
        assert!(
            drifts
                .iter()
                .any(|record| matches!(record, Record::Drift { exhausted: true, .. })),
            "the exhausted observation must be published"
        );
        // The parked artifact survives in the slot; the path is untouched.
        assert!(fx.fs.exists(&fx.staging.slot_path(TXN, 0)));
        assert_eq!(
            fx.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"old"),
                mode: 0o644
            })
        );
        // Recovery never restarts this step's loop.
        assert!(fx.observations.is_exhausted(TXN, 0));
    }

    #[test]
    fn dir_steps_validate_occupancy() {
        let mut fx = setup();
        fx.reserve();
        // Creating an absent directory applies.
        let dir = DirStep {
            path: rel("d"),
            create: true,
            mode: 0o755,
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_dir(TXN, 0, &dir).unwrap()
        };
        assert_eq!(outcome, StepOutcome::Applied);
        assert_eq!(
            fx.worktree.image(&rel("d")).unwrap(),
            Some(ObservedImage::Dir { mode: 0o755 })
        );
        // Removing a non-empty directory is occupancy drift: retained, and
        // the observation carries the full recursive manifest.
        fx.worktree
            .write_file(&rel("d/inner"), b"x", 0o644)
            .unwrap();
        let remove = DirStep {
            path: rel("d"),
            create: false,
            mode: 0o755,
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_dir(TXN, 1, &remove).unwrap()
        };
        assert!(matches!(outcome, StepOutcome::Drift { observation: Some(_) }));
        assert_eq!(
            fx.worktree.image(&rel("d")).unwrap(),
            Some(ObservedImage::Dir { mode: 0o755 })
        );
        let published = fx.published();
        assert_eq!(published.len(), 1);
        match &published[0].record {
            Record::Drift {
                image: DriftImage::Dir { manifest },
                ..
            } => {
                assert_eq!(manifest.entries.len(), 1);
                assert_eq!(manifest.entries[0].path, rel("inner"));
            }
            other => panic!("{other:?}"),
        }
    }

    /// An interrupted exchange — the slot holds the plan's exact `expect`
    /// and the path the exact `write` — is a completed step: skipped with
    /// safe cleanup, never drift or swap-back.
    #[test]
    fn interrupted_exchange_resumes_as_skipped_not_drift() {
        let mut fx = setup();
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.blobs.put(b"new").unwrap();
        // The exchange completed before the crash: the path holds the
        // write, the slot the displaced expect image.
        fx.worktree.write_file(&rel("a"), b"new", 0o644).unwrap();
        fx.worktree
            .materialize(
                &fx.staging.slot_relpath(TXN, 0),
                &image(ContentKind::Text, b"old", 0o644),
                b"old",
            )
            .unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_write(TXN, 0, &step).unwrap()
        };
        assert_eq!(outcome, StepOutcome::Skipped);
        // The path keeps the completed write state.
        assert_eq!(
            fx.worktree.image(&rel("a")).unwrap(),
            Some(ObservedImage::File {
                blob: hash_bytes(b"new"),
                mode: 0o644
            })
        );
        // Safe cleanup: the displaced initial image is gone from the slot.
        assert!(!fx.fs.exists(&fx.staging.slot_path(TXN, 0)));
        // No drift observation, no swap-back record.
        assert!(fx.published().is_empty());
    }

    /// A remove step interrupted after its move: the slot holds the removed
    /// `expect` image and the path is absent (the `write` state). The step
    /// is complete: skipped with cleanup — the removal never reverses.
    #[test]
    fn interrupted_remove_resumes_as_skipped() {
        let mut fx = setup();
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.worktree
            .materialize(
                &fx.staging.slot_relpath(TXN, 0),
                &image(ContentKind::Text, b"old", 0o644),
                b"old",
            )
            .unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: None,
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_write(TXN, 0, &step).unwrap()
        };
        assert_eq!(outcome, StepOutcome::Skipped);
        assert_eq!(fx.worktree.image(&rel("a")).unwrap(), None);
        assert!(!fx.fs.exists(&fx.staging.slot_path(TXN, 0)));
        assert!(fx.published().is_empty());
    }

    /// A normal Remove step moves the file into the staging slot, verifies
    /// the parked entry matches `expect`, and deletes the slot so no
    /// `.sheaf-txn-*` leftovers accumulate after commit (§3.9).
    #[test]
    fn remove_cleans_up_slot_when_displaced_matches_expect() {
        let mut fx = setup();
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.worktree.write_file(&rel("a"), b"old", 0o644).unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: None,
        };
        let outcome = {
            let mut m = fx.materializer(3);
            m.apply_write(TXN, 0, &step).unwrap()
        };
        assert_eq!(outcome, StepOutcome::Applied);
        assert_eq!(fx.worktree.image(&rel("a")).unwrap(), None);
        assert!(!fx.fs.exists(&fx.staging.slot_path(TXN, 0)));
        assert!(fx.published().is_empty());
    }

    #[test]
    fn guarded_replace_create_and_remove_succeed() {
        let mut fx = setup();
        fx.fs.set_guarded_displacement(true);
        fx.reserve();
        fx.blobs.put(b"v1").unwrap();
        fx.blobs.put(b"v2").unwrap();
        fx.blobs.put(b"created").unwrap();

        fx.worktree.write_file(&rel("a"), b"v1", 0o644).unwrap();
        let replace = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"v1", 0o644)),
            write: Some(image(ContentKind::Text, b"v2", 0o644)),
        };
        assert_eq!(
            fx.materializer(3).apply_write(TXN, 0, &replace).unwrap(),
            StepOutcome::Applied
        );
        assert_eq!(fx.worktree.image(&rel("a")).unwrap(), Some(ObservedImage::File { blob: hash_bytes(b"v2"), mode: 0o644 }));
        assert!(!fx.fs.exists(&fx.staging.slot_old_path(TXN, 0)));
        assert!(!fx.fs.exists(&fx.staging.slot_new_path(TXN, 0)));

        let create = MaterializeStep {
            path: rel("sub/b"),
            expect: None,
            write: Some(image(ContentKind::Text, b"created", 0o644)),
        };
        assert_eq!(
            fx.materializer(3).apply_write(TXN, 1, &create).unwrap(),
            StepOutcome::Applied
        );
        assert_eq!(fx.worktree.image(&rel("sub/b")).unwrap(), Some(ObservedImage::File { blob: hash_bytes(b"created"), mode: 0o644 }));

        let remove = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"v2", 0o644)),
            write: None,
        };
        assert_eq!(
            fx.materializer(3).apply_write(TXN, 2, &remove).unwrap(),
            StepOutcome::Applied
        );
        assert_eq!(fx.worktree.image(&rel("a")).unwrap(), None);
        assert!(!fx.fs.exists(&fx.staging.slot_old_path(TXN, 2)));
    }

    #[test]
    fn guarded_replace_pre_displacement_race_restores_unexpected_entry() {
        let mut fx = setup();
        fx.fs.set_guarded_displacement(true);
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.blobs.put(b"new").unwrap();
        fx.worktree.write_file(&rel("a"), b"raced", 0o644).unwrap();
        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = fx.materializer(3).apply_write(TXN, 0, &step).unwrap();
        assert!(matches!(outcome, StepOutcome::Drift { observation: Some(_) }));
        assert_eq!(
            fx.fs.content(&fx.worktree.root().join("a")).unwrap(),
            b"raced"
        );
    }

    #[test]
    fn guarded_replace_mid_gap_race_preserves_new_occupant_and_both_images() {
        let mut fx = setup();
        fx.fs.set_guarded_displacement(true);
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.blobs.put(b"new").unwrap();
        // Simulate crash/gap where expected "old" sits in 0.old, "new" sits in 0.new,
        // and another writer placed "gap_user" at path a.
        fx.worktree.write_file(&rel("a"), b"gap_user", 0o644).unwrap();
        fx.worktree
            .materialize(
                &fx.staging.slot_old_relpath(TXN, 0),
                &image(ContentKind::Text, b"old", 0o644),
                b"old",
            )
            .unwrap();
        fx.worktree
            .materialize(
                &fx.staging.slot_new_relpath(TXN, 0),
                &image(ContentKind::Text, b"new", 0o644),
                b"new",
            )
            .unwrap();

        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = fx.materializer(3).apply_write(TXN, 0, &step).unwrap();
        assert!(matches!(outcome, StepOutcome::Drift { observation: Some(_) }));
        assert_eq!(fx.fs.content(&fx.worktree.root().join("a")).unwrap(), b"gap_user");
        assert!(fx.fs.exists(&fx.staging.slot_old_path(TXN, 0)));
        assert!(fx.fs.exists(&fx.staging.slot_new_path(TXN, 0)));
    }

    #[test]
    fn guarded_replace_crash_in_gap_rolls_forward_to_applied() {
        let mut fx = setup();
        fx.fs.set_guarded_displacement(true);
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.blobs.put(b"new").unwrap();
        fx.worktree
            .materialize(
                &fx.staging.slot_old_relpath(TXN, 0),
                &image(ContentKind::Text, b"old", 0o644),
                b"old",
            )
            .unwrap();
        fx.worktree
            .materialize(
                &fx.staging.slot_new_relpath(TXN, 0),
                &image(ContentKind::Text, b"new", 0o644),
                b"new",
            )
            .unwrap();

        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = fx.materializer(3).apply_write(TXN, 0, &step).unwrap();
        assert_eq!(outcome, StepOutcome::Applied);
        assert_eq!(fx.fs.content(&fx.worktree.root().join("a")).unwrap(), b"new");
        assert!(!fx.fs.exists(&fx.staging.slot_old_path(TXN, 0)));
        assert!(!fx.fs.exists(&fx.staging.slot_new_path(TXN, 0)));
    }

    #[test]
    fn guarded_replace_crash_after_publish_before_old_cleanup_skips_cleanly() {
        let mut fx = setup();
        fx.fs.set_guarded_displacement(true);
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.blobs.put(b"new").unwrap();
        fx.worktree.write_file(&rel("a"), b"new", 0o644).unwrap();
        fx.worktree
            .materialize(
                &fx.staging.slot_old_relpath(TXN, 0),
                &image(ContentKind::Text, b"old", 0o644),
                b"old",
            )
            .unwrap();

        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = fx.materializer(3).apply_write(TXN, 0, &step).unwrap();
        assert_eq!(outcome, StepOutcome::Skipped);
        assert!(!fx.fs.exists(&fx.staging.slot_old_path(TXN, 0)));
        assert!(fx.published().is_empty());
    }

    #[test]
    fn guarded_restore_double_race_marks_exhausted_and_preserves_both() {
        let mut fx = setup();
        fx.fs.set_guarded_displacement(true);
        fx.reserve();
        fx.blobs.put(b"old").unwrap();
        fx.blobs.put(b"new").unwrap();
        // Displaced user image U is parked in 0.old, while V occupies path a.
        fx.worktree
            .materialize(
                &fx.staging.slot_old_relpath(TXN, 0),
                &image(ContentKind::Text, b"user_u", 0o644),
                b"user_u",
            )
            .unwrap();
        fx.worktree.write_file(&rel("a"), b"user_v", 0o644).unwrap();

        let step = MaterializeStep {
            path: rel("a"),
            expect: Some(image(ContentKind::Text, b"old", 0o644)),
            write: Some(image(ContentKind::Text, b"new", 0o644)),
        };
        let outcome = fx.materializer(3).apply_write(TXN, 0, &step).unwrap();
        assert!(matches!(outcome, StepOutcome::Exhausted { observation: Some(_) }));
        assert_eq!(fx.fs.content(&fx.worktree.root().join("a")).unwrap(), b"user_v");
        assert_eq!(
            fx.fs.content(&fx.staging.slot_old_path(TXN, 0)).unwrap(),
            b"user_u"
        );
    }
}