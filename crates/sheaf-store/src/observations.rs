//! The durable `Drift` / `Consume` observation lifecycle (design §3.9).
//!
//! Each [`Record::Drift`] record's Lsn is an **observation id**: a durable
//! record of a displaced or unexpected worktree image, identified by
//! `(txn, step, attempt)`. An observation is consumed by a [`Record::Consume`]
//! record written in the same batch as whatever it references; consumption
//! takes **effect at the durable `TxnCommit`** of the consuming transaction,
//! for every form of `by`, and the observation stays a GC root until then.
//!
//! This module tracks that lifecycle across replay:
//!
//! * `Drift` records are recorded as they are replayed.
//! * `Consume` records are held *pending* for their transaction and only mark
//!   the observation consumed when the transaction's `TxnCommit` replays.
//! * Dedup is by the **full typed image**: a re-observed displacement whose
//!   image already has a `Drift` record for the same `(txn, step)` reuses that
//!   observation's id instead of publishing a new one. A payload hash alone
//!   never matches — a late executable-bit change is a new observation.
//! * A step marked `exhausted` (swap-back budget spent) is never restarted.
//!
//! Startup drains every *unconsumed* observation even when its originating
//! transaction committed; a consumed id is never drained again.

use std::collections::{BTreeMap, BTreeSet};

use sheaf_core::ids::{Lsn, TxnId};

use crate::record::{ConsumeBy, DriftImage, Record};

/// One durable observation (a [`Record::Drift`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Observation {
    /// Observation id: the `Drift` record's Lsn.
    pub id: Lsn,
    pub txn: TxnId,
    pub step: u32,
    pub attempt: u32,
    pub image: DriftImage,
    /// True when the swap-back budget is exhausted for this step.
    pub exhausted: bool,
}

impl Observation {
    /// Builds the observation a `Record::Drift` carries, given its Lsn.
    pub fn from_record(lsn: Lsn, record: &Record) -> Option<Observation> {
        match record {
            Record::Drift {
                txn,
                step,
                attempt,
                image,
                exhausted,
            } => Some(Observation {
                id: lsn,
                txn: *txn,
                step: *step,
                attempt: *attempt,
                image: image.clone(),
                exhausted: *exhausted,
            }),
            _ => None,
        }
    }
}

/// The observation lifecycle state built during replay.
#[derive(Clone, Debug, Default)]
pub struct ObservationLog {
    observations: BTreeMap<Lsn, Observation>,
    consumed: BTreeSet<Lsn>,
    /// Consume records seen inside a transaction's intent batch, held until
    /// its `TxnCommit` replays (§3.9: consumption takes effect at the commit).
    pending: BTreeMap<TxnId, Vec<(Lsn, ConsumeBy)>>,
}

impl ObservationLog {
    /// Records a replayed `Drift` observation.
    pub fn record(&mut self, lsn: Lsn, observation: Observation) {
        self.observations.insert(lsn, observation);
    }

    /// Records a `Consume` seen while `txn` is open; it takes effect only at
    /// the transaction's `TxnCommit`.
    pub fn pending_consume(&mut self, txn: TxnId, obs: Lsn, by: ConsumeBy) {
        self.pending.entry(txn).or_default().push((obs, by));
    }

    /// Applies every pending consumption of `txn` at its `TxnCommit`.
    pub fn commit(&mut self, txn: TxnId) {
        if let Some(consumes) = self.pending.remove(&txn) {
            for (obs, _by) in consumes {
                self.consumed.insert(obs);
            }
        }
    }

    /// A standalone `Consume` outside any transaction takes effect at its own
    /// (durable) Lsn.
    pub fn consume_standalone(&mut self, obs: Lsn) {
        self.consumed.insert(obs);
    }

    /// Whether the observation has been consumed (effective at a `TxnCommit`).
    pub fn is_consumed(&self, obs: Lsn) -> bool {
        self.consumed.contains(&obs)
    }

    /// The observation, if known.
    pub fn get(&self, obs: Lsn) -> Option<&Observation> {
        self.observations.get(&obs)
    }

    /// Every observation, in id order.
    pub fn observations(&self) -> impl Iterator<Item = &Observation> {
        self.observations.values()
    }

    /// Every *unconsumed* observation, in id order: the startup drain set and
    /// a GC root until consumed (§3.9).
    pub fn unconsumed(&self) -> impl Iterator<Item = &Observation> {
        self.observations
            .values()
            .filter(move |observation| !self.consumed.contains(&observation.id))
    }

    /// The consumed observation ids, in id order.
    pub fn consumed_ids(&self) -> impl Iterator<Item = Lsn> + '_ {
        self.consumed.iter().copied()
    }

    /// Dedup (§3.9): the id of an existing observation for `(txn, step)` whose
    /// **full typed image** equals `image`, if any. A re-observed displacement
    /// reuses this id instead of publishing a new observation.
    pub fn find_duplicate(&self, txn: TxnId, step: u32, image: &DriftImage) -> Option<Lsn> {
        self.observations.values().find_map(|observation| {
            (observation.txn == txn
                && observation.step == step
                && image_matches(&observation.image, image))
            .then_some(observation.id)
        })
    }

    /// Whether `(txn, step)` is marked exhausted: recovery never restarts the
    /// swap-back loop for it.
    pub fn is_exhausted(&self, txn: TxnId, step: u32) -> bool {
        self.observations
            .values()
            .any(|observation| observation.txn == txn && observation.step == step && observation.exhausted)
    }

    /// The highest attempt number published for `(txn, step)`, so the next
    /// displacement is numbered consecutively.
    pub fn next_attempt(&self, txn: TxnId, step: u32) -> u32 {
        self.observations
            .values()
            .filter(|observation| observation.txn == txn && observation.step == step)
            .map(|observation| observation.attempt)
            .max()
            .map(|attempt| attempt.saturating_add(1))
            .unwrap_or(1)
    }
}

/// Full typed-image equality for dedup (§3.9).
///
/// A payload hash alone never matches: the kind, executable bit, symlink
/// target, and (for a subtree) the manifest digest all participate. Two `Dir`
/// tags alone never establish equality — their occupancy manifests are compared
/// in full.
fn image_matches(a: &DriftImage, b: &DriftImage) -> bool {
    match (a, b) {
        (DriftImage::Absent, DriftImage::Absent) => true,
        (
            DriftImage::File {
                blob: x,
                executable: ex,
            },
            DriftImage::File {
                blob: y,
                executable: ey,
            },
        ) => x == y && ex == ey,
        (DriftImage::Symlink { target: x }, DriftImage::Symlink { target: y }) => x == y,
        (DriftImage::Dir { manifest: x }, DriftImage::Dir { manifest: y }) => x == y,
        _ => false,
    }
}

/// The `by` form a [`Record::Consume`] takes (§3.9). Re-exported for the
/// store facade's drain API.
pub type Consumption = (Lsn, ConsumeBy);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{ManifestEntry, ManifestImage, TreeManifest};
    use sheaf_core::blob::hash_bytes;
    use sheaf_core::dirop::RelPath;

    fn file(bytes: &[u8], executable: bool) -> DriftImage {
        DriftImage::File {
            blob: hash_bytes(bytes),
            executable,
        }
    }

    fn observation(id: Lsn, txn: TxnId, step: u32, attempt: u32, image: DriftImage, exhausted: bool) -> Observation {
        Observation {
            id,
            txn,
            step,
            attempt,
            image,
            exhausted,
        }
    }

    #[test]
    fn dedup_uses_the_full_typed_image() {
        let mut log = ObservationLog::default();
        log.record(100, observation(100, 5, 0, 1, file(b"user", false), false));
        // Identical typed image: the observation id is reused.
        assert_eq!(log.find_duplicate(5, 0, &file(b"user", false)), Some(100));
        // An executable-bit change is a new observation, never a match.
        assert_eq!(log.find_duplicate(5, 0, &file(b"user", true)), None);
        // Different content, step, or txn: no match.
        assert_eq!(log.find_duplicate(5, 0, &file(b"other", false)), None);
        assert_eq!(log.find_duplicate(5, 1, &file(b"user", false)), None);
        assert_eq!(log.find_duplicate(6, 0, &file(b"user", false)), None);
        // Attempts number consecutively per (txn, step).
        assert_eq!(log.next_attempt(5, 0), 2);
        assert_eq!(log.next_attempt(5, 1), 1);
    }

    #[test]
    fn directory_images_compare_full_manifests() {
        let inner = |bytes: &[u8]| TreeManifest {
            entries: vec![ManifestEntry {
                path: RelPath::new("inner").unwrap(),
                image: ManifestImage::File {
                    blob: hash_bytes(bytes),
                    executable: false,
                },
            }],
        };
        let mut log = ObservationLog::default();
        log.record(
            7,
            observation(
                7,
                1,
                0,
                1,
                DriftImage::Dir {
                    manifest: inner(b"x"),
                },
                false,
            ),
        );
        // Identical manifests match.
        assert_eq!(
            log.find_duplicate(1, 0, &DriftImage::Dir {
                manifest: inner(b"x")
            }),
            Some(7)
        );
        // Two `Dir` tags alone never establish equality: the occupancy
        // manifest is compared in full.
        assert_eq!(
            log.find_duplicate(1, 0, &DriftImage::Dir {
                manifest: inner(b"y")
            }),
            None
        );
    }

    #[test]
    fn consumption_takes_effect_only_at_the_commit() {
        let mut log = ObservationLog::default();
        log.record(10, observation(10, 3, 0, 1, file(b"user", false), false));
        // A Consume inside an open transaction is held pending.
        log.pending_consume(3, 10, ConsumeBy::Path(1));
        assert!(!log.is_consumed(10));
        assert_eq!(log.unconsumed().count(), 1);
        // It takes effect at the transaction's durable TxnCommit.
        log.commit(3);
        assert!(log.is_consumed(10));
        assert_eq!(log.unconsumed().count(), 0);
        // A consumed id is never drained again.
        log.pending_consume(3, 10, ConsumeBy::Path(1));
        log.commit(3);
        assert!(log.is_consumed(10));

        // A standalone Consume is effective at its own durable Lsn.
        log.consume_standalone(11);
        assert!(log.is_consumed(11));
        assert_eq!(log.consumed_ids().collect::<Vec<_>>(), vec![10, 11]);
    }

    #[test]
    fn exhausted_steps_are_never_restarted() {
        let mut log = ObservationLog::default();
        assert!(!log.is_exhausted(1, 0));
        log.record(
            20,
            observation(20, 1, 0, 3, file(b"parked", false), true),
        );
        assert!(log.is_exhausted(1, 0));
        assert!(!log.is_exhausted(1, 1));
    }
}