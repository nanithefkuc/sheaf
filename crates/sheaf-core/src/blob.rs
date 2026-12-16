//! Content-addressed blobs (design §6.1). The store owns persistence; core
//! only reads through [`BlobSource`].

use std::borrow::Cow;
use std::collections::HashMap;

pub type BlobHash = [u8; 32];

pub fn hash_bytes(bytes: &[u8]) -> BlobHash {
    *blake3::hash(bytes).as_bytes()
}

pub fn hash_hex(hash: &BlobHash) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    #[error("blob {} is missing", hash_hex(.0))]
    Missing(BlobHash),
    #[error("blob {}: {reason}", hash_hex(.hash))]
    Corrupt { hash: BlobHash, reason: String },
    #[error("blob i/o: {0}")]
    Io(String),
}

pub trait BlobSource {
    fn blob(&self, hash: &BlobHash) -> Result<Cow<'_, [u8]>, BlobError>;
}

/// In-memory blob store for tests and pure-core use.
#[derive(Clone, Debug, Default)]
pub struct MemBlobs(pub HashMap<BlobHash, Vec<u8>>);

impl MemBlobs {
    pub fn put(&mut self, bytes: &[u8]) -> BlobHash {
        let hash = hash_bytes(bytes);
        self.0.entry(hash).or_insert_with(|| bytes.to_vec());
        hash
    }
}

impl BlobSource for MemBlobs {
    fn blob(&self, hash: &BlobHash) -> Result<Cow<'_, [u8]>, BlobError> {
        self.0
            .get(hash)
            .map(|b| Cow::Borrowed(b.as_slice()))
            .ok_or(BlobError::Missing(*hash))
    }
}
