//! Committed ingress consumption receipts (§8.3).
//!
//! `sheaf purge` stages redacted captures in `.sheaf/ingress/<cut_id>-<seq>`
//! during a generation switch and drains them into the new (or old) generation.
//! Each drained entry becomes a capture whose transaction carries
//! `Consume { obs: Ingress(cut_id, seq), by }`, effective at its durable
//! `TxnCommit`. The entry file is unlinked only after that commit, then
//! `ingress/` is fsynced.
//!
//! This module is the *shared storage API* for those receipts: a durable,
//! append-only log that survives generation switches and store snapshots, and
//! a retention rule — a receipt is retired only after the entry's unlink **and
//! directory fsync** have completed. GC cannot retire the last receipt sooner.
//!
//! Purge itself (matching, redaction, staging, draining) is Phase 3 and is
//! intentionally *not* implemented here; only the receipt storage and its
//! cross-switch / cross-snapshot persistence are.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sheaf_core::ids::Lsn;

use crate::fs::{Fs, PublishMode, ensure_dir_durable, publish_file, write_new_durable};

/// Name of the ingress directory under `.sheaf/` (§6.3).
pub const INGRESS_DIR: &str = "ingress";
/// Name of the durable receipt log inside `ingress/`.
pub const RECEIPTS_FILE: &str = "receipts.log";

/// One committed ingress consumption receipt (§8.3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngressReceipt {
    /// The purge cut that staged the entry.
    pub cut_id: u64,
    /// The entry's sequence within the cut.
    pub seq: u64,
    /// Lsn of the `TxnCommit` whose consumption is committed.
    pub committed_lsn: Lsn,
}

impl IngressReceipt {
    pub fn id(&self) -> (u64, u64) {
        (self.cut_id, self.seq)
    }
}

/// A durable, append-only receipt log at `.sheaf/ingress/receipts.log`.
///
/// Each line is one postcard-encoded [`IngressReceipt`] followed by a newline.
/// The log is fsynced on every append. Retiring a receipt rewrites the log
/// without it (temp file, fsync, rename, directory fsync) and is only called
/// after the corresponding entry's unlink and directory fsync completed.
#[derive(Debug)]
pub struct ReceiptLog {
    fs: Arc<dyn Fs>,
    path: PathBuf,
}

#[derive(Debug, thiserror::Error)]
pub enum ReceiptError {
    #[error("ingress receipt i/o: {0}")]
    Io(#[from] io::Error),
    #[error("ingress receipt decode: {reason}")]
    Decode { reason: String },
}

impl ReceiptLog {
    /// Opens (without creating) the receipt log under `sheaf`.
    pub fn open(fs: Arc<dyn Fs>, sheaf: &Path) -> Self {
        ReceiptLog {
            fs,
            path: sheaf.join(INGRESS_DIR).join(RECEIPTS_FILE),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends one receipt and fsyncs it (enrolling the file durably on first receipt).
    pub fn add(&self, receipt: &IngressReceipt) -> Result<(), ReceiptError> {
        let dir = self
            .path
            .parent()
            .expect("receipt log always has an ingress directory");
        ensure_dir_durable(&*self.fs, dir)?;
        let mut line = postcard::to_allocvec(receipt)
            .map_err(|err| ReceiptError::Decode { reason: err.to_string() })?;
        line.push(b'\n');
        if self.fs.exists(&self.path) {
            self.fs.append(&self.path, &line)?;
            self.fs.sync_file(&self.path)?;
        } else {
            let tmp = self.path.with_extension("log.init.tmp");
            write_new_durable(&*self.fs, &tmp, &self.path, &line)?;
        }
        Ok(())
    }

    /// Reads every receipt, in append order. A missing log is empty.
    pub fn receipts(&self) -> Result<Vec<IngressReceipt>, ReceiptError> {
        let bytes = match self.fs.read(&self.path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        };
        let mut out = Vec::new();
        for line in bytes.split(|byte| *byte == b'\n') {
            if line.is_empty() {
                continue;
            }
            let receipt: IngressReceipt = postcard::from_bytes(line).map_err(|err| {
                ReceiptError::Decode {
                    reason: err.to_string(),
                }
            })?;
            out.push(receipt);
        }
        Ok(out)
    }

    /// Whether a receipt for `(cut_id, seq)` is committed.
    pub fn committed(&self, cut_id: u64, seq: u64) -> Result<bool, ReceiptError> {
        Ok(self
            .receipts()?
            .iter()
            .any(|receipt| receipt.id() == (cut_id, seq)))
    }

    /// Retires every receipt whose id is **not** in `keep`, by rewriting the
    /// log durably (temp file, fsync, rename, directory fsync). The caller
    /// guarantees the retired entries' unlinks and directory fsyncs already
    /// completed (§8.3); this only drops the durable receipts.
    pub fn retain(&self, keep: &[(u64, u64)]) -> Result<(), ReceiptError> {
        let receipts = self.receipts()?;
        let kept: Vec<IngressReceipt> = receipts
            .into_iter()
            .filter(|receipt| keep.contains(&receipt.id()))
            .collect();
        let dir = self
            .path
            .parent()
            .expect("receipt log always has an ingress directory");
        ensure_dir_durable(&*self.fs, dir)?;
        let mut out = Vec::new();
        for receipt in &kept {
            let mut line = postcard::to_allocvec(receipt)
                .map_err(|err| ReceiptError::Decode { reason: err.to_string() })?;
            line.push(b'\n');
            out.extend_from_slice(&line);
        }
        let tmp = self.path.with_extension("log.tmp");
        self.fs.write(&tmp, &out)?;
        self.fs.sync_file(&tmp)?;
        publish_file(&*self.fs, &tmp, &self.path, PublishMode::ReplaceOwned)?;
        Ok(())
    }
}