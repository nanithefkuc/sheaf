//! [`Mask`]: a set of SheetIds (design §1.4).
//!
//! Used for View masks (the ON set of a file), Sheet `parents` (the exact
//! prepare version), Known sets (§3.4), and DirOp masks (§3.7).

use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};

use crate::ids::SheetId;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Mask(pub RoaringTreemap);

impl Eq for Mask {}

impl Mask {
    pub fn new() -> Self {
        Self(RoaringTreemap::new())
    }

    pub fn contains(&self, id: SheetId) -> bool {
        self.0.contains(id)
    }

    /// Returns `true` if `id` was not already present.
    pub fn insert(&mut self, id: SheetId) -> bool {
        self.0.insert(id)
    }

    /// Returns `true` if `id` was present.
    pub fn remove(&mut self, id: SheetId) -> bool {
        self.0.remove(id)
    }

    pub fn len(&self) -> u64 {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn min(&self) -> Option<SheetId> {
        self.0.min()
    }

    pub fn max(&self) -> Option<SheetId> {
        self.0.max()
    }

    /// Ascending iteration.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = SheetId> + '_ {
        self.0.iter()
    }

    pub fn union(&self, other: &Mask) -> Mask {
        Mask(&self.0 | &other.0)
    }

    pub fn intersection(&self, other: &Mask) -> Mask {
        Mask(&self.0 & &other.0)
    }

    pub fn difference(&self, other: &Mask) -> Mask {
        Mask(&self.0 - &other.0)
    }

    pub fn symmetric_difference(&self, other: &Mask) -> Mask {
        Mask(&self.0 ^ &other.0)
    }

    pub fn is_subset(&self, other: &Mask) -> bool {
        self.0.is_subset(&other.0)
    }

    pub fn is_disjoint(&self, other: &Mask) -> bool {
        self.0.is_disjoint(&other.0)
    }

    /// Deterministic content hash of the set (BLAKE3 over ascending ids,
    /// little-endian). Equal sets always have equal fingerprints; used for the
    /// historical-mask index behind the exact-state shortcut (§3.6).
    pub fn fingerprint(&self) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        for id in self.0.iter() {
            hasher.update(&id.to_le_bytes());
        }
        *hasher.finalize().as_bytes()
    }
}

impl FromIterator<SheetId> for Mask {
    fn from_iter<I: IntoIterator<Item = SheetId>>(iter: I) -> Self {
        Mask(iter.into_iter().collect())
    }
}

impl Extend<SheetId> for Mask {
    fn extend<I: IntoIterator<Item = SheetId>>(&mut self, iter: I) {
        self.0.extend(iter);
    }
}
