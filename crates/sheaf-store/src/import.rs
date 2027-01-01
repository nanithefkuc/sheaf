//! Atomic initial import (design §3.3 base; § integration contract).
//!
//! [`Store::import_entries`] makes a fresh store's worktree its committed
//! base in ONE transaction: entries stream lazily (one image at a time, each
//! blob durable before the next is read, bytes dropped immediately), the
//! batch is cap-validated BEFORE any intent is published, and `TxnBegin` +
//! `Sheet`/`DirOp` records + the existing [`Record::Import`] marker +
//! `TxnCommit` publish as one atomic unit. One oversized batch refuses whole
//! (never split), leaving no partial import.
//!
//! Nothing is materialized — the bytes are already on disk — and there are
//! no counted-only entries: every file/symlink gets a classified `Whole`
//! base Sheet (plus `Meta` Sheets carrying the observed mode), every file
//! and directory gets a tracked dir `Link`, and an empty root still writes
//! the Import marker.

use std::io;

use sheaf_core::classify::classify;
use sheaf_core::dirop::{DirOp, DirOpKind, EntryKind, RelPath};
use sheaf_core::ids::Lsn;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{Sheet, SheetFlags, SheetPayload};
use sheaf_core::timeline::Planned;
use sheaf_core::txn::{DirPlan, FilePlan, TxnKind, TxnPlan};

use crate::exec::ExecReport;
use crate::record::{Record, RecordCodec};
use crate::store::{Store, StoreError};
use crate::wal::{RECORD_HEADER_LEN, WalError};

/// One entry of an atomic initial import.
///
/// The fields are the frozen shared contract: consumers (CLI `init`, daemon
/// startup) move their walk entries' fields in by value. `mode` is the full
/// `st_mode` from `lstat` (file-type bits included), matching the capture
/// backends' reporting; `bytes` is file content or, for a symlink, its raw
/// target.
#[derive(Clone, Debug)]
pub struct ImportEntry {
    pub path: RelPath,
    pub bytes: Vec<u8>,
    pub is_symlink: bool,
    pub mode: u32,
    pub is_dir: bool,
}

impl Store {
    /// Atomically imports a fresh worktree as the store's committed base.
    ///
    /// Only a fresh empty Timeline accepts import ([`StoreError::ImportNotFresh`]
    /// otherwise). The entries iterator is pulled one item at a time: each
    /// blob is written durably and its bytes dropped before the next entry
    /// is read, so memory holds one image plus record metadata only. The
    /// whole import is a single `TxnBegin`/`TxnCommit` batch whose encoded
    /// size is validated against the WAL write cap before the intent is
    /// published; a refused batch leaves no WAL records, no staging intent,
    /// and no timeline change.
    pub fn import_entries<I>(&mut self, entries: I) -> Result<ExecReport, StoreError>
    where
        I: IntoIterator<Item = io::Result<ImportEntry>>,
    {
        if self.has_history() {
            return Err(StoreError::ImportNotFresh);
        }
        let rules = self.classify_rules();
        let actor = self.timeline().actors().id("sheaf").unwrap_or(0);
        let timestamp_ns = crate::store::now_nanos();

        let mut file_id = self.timeline().last_file_id();
        let mut sheets: Vec<Sheet> = Vec::new();
        let mut dirops: Vec<DirOp> = Vec::new();
        let mut files: Vec<FilePlan> = Vec::new();
        let mut dir_on: Vec<Lsn> = Vec::new();
        // The TxnBegin lands at `next_lsn`; its records start at +1 and run
        // consecutively, so every Sheet/DirOp id is its batch position.
        let mut next = self.next_lsn() + 1;

        let blobs = self.blobs().clone();
        let mut blob_batch = blobs.batch();
        for entry in entries {
            let entry = entry?;
            if entry.is_dir {
                // A tracked (empty) directory: a fresh FileId and a dir Link;
                // directories carry no content Sheet.
                let id = next;
                next += 1;
                file_id += 1;
                dirops.push(DirOp {
                    id,
                    file_id,
                    parent: None,
                    kind: DirOpKind::Link {
                        path: entry.path.clone(),
                        entry: EntryKind::Dir,
                    },
                });
                dir_on.push(id);
                continue;
            }
            // A file or symlink: classify the real bytes into the Whole base
            // Sheet, persist the blob durably, then drop the image.
            let kind = classify(&entry.path, &entry.bytes, entry.is_symlink, &rules);
            let blob = blob_batch.put(&entry.bytes)?;
            let size = u64::try_from(entry.bytes.len()).map_err(|_| {
                StoreError::Io(std::io::Error::other("imported file exceeds u64 size"))
            })?;
            file_id += 1;
            let content_id = next;
            next += 1;
            sheets.push(Sheet {
                id: content_id,
                file_id,
                parents: Mask::new(),
                actor,
                op_group: None,
                flags: SheetFlags::NONE,
                stale_base: None,
                timestamp_ns,
                payload: SheetPayload::Whole { blob, size, kind },
            });
            let mut on = vec![content_id];
            let mut parents = Mask::new();
            parents.insert(content_id);
            // `entry.mode` is the raw `st_mode`; the timeline records
            // permission bits only.
            let mode = entry.mode & crate::fs::PERMISSION_MASK;
            if mode != sheaf_core::timeline::DEFAULT_FILE_MODE {
                // Exec-mode (and any other observed mode) metadata, exactly
                // as the live capture path records it.
                let meta_id = next;
                next += 1;
                on.push(meta_id);
                sheets.push(Sheet {
                    id: meta_id,
                    file_id,
                    parents,
                    actor,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns,
                    payload: SheetPayload::Meta { mode },
                });
            }
            let link_id = next;
            next += 1;
            dirops.push(DirOp {
                id: link_id,
                file_id,
                parent: None,
                kind: DirOpKind::Link {
                    path: entry.path.clone(),
                    entry: EntryKind::File,
                },
            });
            dir_on.push(link_id);
            files.push(FilePlan {
                file: file_id,
                off: Vec::new(),
                on,
            });
        }
        blob_batch.finish()?;

        let plan = TxnPlan {
            id: self.next_lsn(),
            kind: TxnKind::Import,
            view: 0,
            files,
            dir: DirPlan {
                off: Vec::new(),
                on: dir_on,
            },
            writes: Vec::new(),
            dirs: Vec::new(),
        };
        let planned = Planned {
            plan: plan.clone(),
            sheets,
            dirops,
            // The blobs are already durable (streamed above); the executor
            // must not rewrite them.
            blobs: Vec::new(),
            cascade: None,
            session: None,
            compact: None,
            regenesis: None,
        };

        // Atomic cap validation BEFORE the intent: encode the exact batch the
        // executor will publish and refuse an oversized batch whole, before
        // any byte, staging reservation, or timeline change.
        let txn = plan.id;
        let batch: Vec<Record> = std::iter::once(Record::TxnBegin(plan))
            .chain(planned.records().into_iter().map(crate::store::record_of))
            .chain(std::iter::once(Record::Import {
                txn,
                git_head: None,
            }))
            .collect();
        let mut codec = RecordCodec::new();
        let mut raw = 0u64;
        for (index, record) in batch.iter().enumerate() {
            let lsn = txn + index as u64;
            let encoded = codec
                .encode(record)
                .map_err(|source| WalError::Record { lsn, source })?;
            raw += RECORD_HEADER_LEN as u64 + encoded.payload.len() as u64;
        }
        let cap = self.max_batch_bytes();
        if raw > cap {
            return Err(StoreError::Wal(WalError::BatchTooLarge { raw, cap }));
        }

        let extras = vec![Record::Import {
            txn,
            git_head: None,
        }];
        self.commit_observed(planned, &[], extras)
    }
}