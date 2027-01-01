//! Lightweight atomic I/O instrumentation for WAL, `HIGHWATER`, blobs,
//! and transaction execution.
//!
//! Used by `sheaf status`, benchmarks, and tests to quantify exact sync counts
//! and write amplification without adding locks or disk overhead.

use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

/// Atomic counters shared across one open [`crate::Store`]'s WAL, watermark,
/// blob store, and executor.
#[derive(Debug, Default)]
pub struct StoreIoMetrics {
    pub wal_appends: AtomicU64,
    pub wal_raw_bytes: AtomicU64,
    pub wal_stored_bytes: AtomicU64,
    pub wal_segment_syncs: AtomicU64,
    pub highwater_reserve_syncs: AtomicU64,
    pub highwater_ack_syncs: AtomicU64,
    pub highwater_bytes_written: AtomicU64,
    pub blob_puts_new: AtomicU64,
    pub blob_puts_dedup: AtomicU64,
    pub blob_bytes_written: AtomicU64,
    pub blob_file_syncs: AtomicU64,
    pub blob_dir_syncs: AtomicU64,
    pub single_frame_txns: AtomicU64,
    pub two_frame_txns: AtomicU64,
    pub group_commit_flushes: AtomicU64,
    pub group_commit_txns: AtomicU64,
}

/// Point-in-time snapshot of [`StoreIoMetrics`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreIoSnapshot {
    pub wal_appends: u64,
    pub wal_raw_bytes: u64,
    pub wal_stored_bytes: u64,
    pub wal_segment_syncs: u64,
    pub highwater_reserve_syncs: u64,
    pub highwater_ack_syncs: u64,
    pub highwater_bytes_written: u64,
    pub blob_puts_new: u64,
    pub blob_puts_dedup: u64,
    pub blob_bytes_written: u64,
    pub blob_file_syncs: u64,
    pub blob_dir_syncs: u64,
    pub single_frame_txns: u64,
    pub two_frame_txns: u64,
    pub group_commit_flushes: u64,
    pub group_commit_txns: u64,
}

impl StoreIoMetrics {
    /// Captures a relaxed point-in-time snapshot of all counters.
    pub fn snapshot(&self) -> StoreIoSnapshot {
        StoreIoSnapshot {
            wal_appends: self.wal_appends.load(Ordering::Relaxed),
            wal_raw_bytes: self.wal_raw_bytes.load(Ordering::Relaxed),
            wal_stored_bytes: self.wal_stored_bytes.load(Ordering::Relaxed),
            wal_segment_syncs: self.wal_segment_syncs.load(Ordering::Relaxed),
            highwater_reserve_syncs: self.highwater_reserve_syncs.load(Ordering::Relaxed),
            highwater_ack_syncs: self.highwater_ack_syncs.load(Ordering::Relaxed),
            highwater_bytes_written: self.highwater_bytes_written.load(Ordering::Relaxed),
            blob_puts_new: self.blob_puts_new.load(Ordering::Relaxed),
            blob_puts_dedup: self.blob_puts_dedup.load(Ordering::Relaxed),
            blob_bytes_written: self.blob_bytes_written.load(Ordering::Relaxed),
            blob_file_syncs: self.blob_file_syncs.load(Ordering::Relaxed),
            blob_dir_syncs: self.blob_dir_syncs.load(Ordering::Relaxed),
            single_frame_txns: self.single_frame_txns.load(Ordering::Relaxed),
            two_frame_txns: self.two_frame_txns.load(Ordering::Relaxed),
            group_commit_flushes: self.group_commit_flushes.load(Ordering::Relaxed),
            group_commit_txns: self.group_commit_txns.load(Ordering::Relaxed),
        }
    }

    /// Resets all counters to zero (useful in benchmarks and targeted tests).
    pub fn reset(&self) {
        self.wal_appends.store(0, Ordering::Relaxed);
        self.wal_raw_bytes.store(0, Ordering::Relaxed);
        self.wal_stored_bytes.store(0, Ordering::Relaxed);
        self.wal_segment_syncs.store(0, Ordering::Relaxed);
        self.highwater_reserve_syncs.store(0, Ordering::Relaxed);
        self.highwater_ack_syncs.store(0, Ordering::Relaxed);
        self.highwater_bytes_written.store(0, Ordering::Relaxed);
        self.blob_puts_new.store(0, Ordering::Relaxed);
        self.blob_puts_dedup.store(0, Ordering::Relaxed);
        self.blob_bytes_written.store(0, Ordering::Relaxed);
        self.blob_file_syncs.store(0, Ordering::Relaxed);
        self.blob_dir_syncs.store(0, Ordering::Relaxed);
        self.single_frame_txns.store(0, Ordering::Relaxed);
        self.two_frame_txns.store(0, Ordering::Relaxed);
        self.group_commit_flushes.store(0, Ordering::Relaxed);
        self.group_commit_txns.store(0, Ordering::Relaxed);
    }

    pub(crate) fn record_wal_append(&self, raw_bytes: u64, stored_bytes: u64) {
        self.wal_appends.fetch_add(1, Ordering::Relaxed);
        self.wal_raw_bytes.fetch_add(raw_bytes, Ordering::Relaxed);
        self.wal_stored_bytes
            .fetch_add(stored_bytes, Ordering::Relaxed);
    }

    pub(crate) fn record_wal_segment_sync(&self) {
        self.wal_segment_syncs.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_highwater_reserve(&self, bytes: u64) {
        self.highwater_reserve_syncs.fetch_add(1, Ordering::Relaxed);
        self.highwater_bytes_written
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn record_highwater_ack(&self, bytes: u64) {
        self.highwater_ack_syncs.fetch_add(1, Ordering::Relaxed);
        self.highwater_bytes_written
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn record_blob_new(&self, compressed_bytes: u64) {
        self.blob_puts_new.fetch_add(1, Ordering::Relaxed);
        self.blob_bytes_written
            .fetch_add(compressed_bytes, Ordering::Relaxed);
    }

    pub(crate) fn record_blob_dedup(&self) {
        self.blob_puts_dedup.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_blob_file_sync(&self) {
        self.blob_file_syncs.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_blob_dir_sync(&self) {
        self.blob_dir_syncs.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_single_frame_txn(&self) {
        self.single_frame_txns.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_two_frame_txn(&self) {
        self.two_frame_txns.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_group_commit(&self, txns: u64) {
        self.group_commit_flushes.fetch_add(1, Ordering::Relaxed);
        self.group_commit_txns.fetch_add(txns, Ordering::Relaxed);
    }
}

impl StoreIoSnapshot {
    /// Total WAL segment + `HIGHWATER` fsync barriers recorded.
    pub fn total_wal_and_hw_syncs(&self) -> u64 {
        self.wal_segment_syncs + self.highwater_reserve_syncs + self.highwater_ack_syncs
    }

    /// Total filesystem sync barriers across WAL, `HIGHWATER`, and blobs.
    pub fn total_syncs(&self) -> u64 {
        self.total_wal_and_hw_syncs() + self.blob_file_syncs + self.blob_dir_syncs
    }

    /// Difference between `self` and an earlier snapshot `before`.
    pub fn delta_since(&self, before: &Self) -> Self {
        Self {
            wal_appends: self.wal_appends.saturating_sub(before.wal_appends),
            wal_raw_bytes: self.wal_raw_bytes.saturating_sub(before.wal_raw_bytes),
            wal_stored_bytes: self.wal_stored_bytes.saturating_sub(before.wal_stored_bytes),
            wal_segment_syncs: self
                .wal_segment_syncs
                .saturating_sub(before.wal_segment_syncs),
            highwater_reserve_syncs: self
                .highwater_reserve_syncs
                .saturating_sub(before.highwater_reserve_syncs),
            highwater_ack_syncs: self
                .highwater_ack_syncs
                .saturating_sub(before.highwater_ack_syncs),
            highwater_bytes_written: self
                .highwater_bytes_written
                .saturating_sub(before.highwater_bytes_written),
            blob_puts_new: self.blob_puts_new.saturating_sub(before.blob_puts_new),
            blob_puts_dedup: self.blob_puts_dedup.saturating_sub(before.blob_puts_dedup),
            blob_bytes_written: self
                .blob_bytes_written
                .saturating_sub(before.blob_bytes_written),
            blob_file_syncs: self.blob_file_syncs.saturating_sub(before.blob_file_syncs),
            blob_dir_syncs: self.blob_dir_syncs.saturating_sub(before.blob_dir_syncs),
            single_frame_txns: self
                .single_frame_txns
                .saturating_sub(before.single_frame_txns),
            two_frame_txns: self.two_frame_txns.saturating_sub(before.two_frame_txns),
            group_commit_flushes: self
                .group_commit_flushes
                .saturating_sub(before.group_commit_flushes),
            group_commit_txns: self
                .group_commit_txns
                .saturating_sub(before.group_commit_txns),
        }
    }
}
