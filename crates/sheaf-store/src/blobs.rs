//! Content-addressed blob store (design §6.1).
//!
//! Layout: `.sheaf/blobs/<b3 hex[0..2]>/<b3 hex>`, zstd-compressed. `put`
//! writes a temporary file, fsyncs it, renames it into place, and fsyncs both
//! the shard directory and the blob root before returning. A blob is therefore
//! durable before any WAL record can reference it (§3.9 step 2/3). `get`
//! decompresses and verifies the BLAKE3 hash.

use std::borrow::Cow;
use std::collections::HashSet;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use sheaf_core::blob::{BlobError, BlobHash, BlobSource, hash_bytes, hash_hex};

use crate::fs::{Fs, PublishMode, PublishMove, ensure_dir_durable, publish_file};
use crate::metrics::StoreIoMetrics;

/// Default zstd level for blob compression (`[storage].zstd_level`, §6.2).
pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

#[derive(Debug, thiserror::Error)]
pub enum BlobStoreError {
    #[error("blob i/o: {0}")]
    Io(#[from] io::Error),
    #[error("blob {} is missing", hash_hex(.0))]
    Missing(BlobHash),
    #[error("blob {} is corrupt: {reason}", hash_hex(.hash))]
    Corrupt { hash: BlobHash, reason: String },
    #[error("blob compression: {0}")]
    Compression(String),
}

impl From<BlobStoreError> for BlobError {
    fn from(err: BlobStoreError) -> Self {
        match err {
            BlobStoreError::Missing(hash) => BlobError::Missing(hash),
            BlobStoreError::Corrupt { hash, reason } => BlobError::Corrupt { hash, reason },
            BlobStoreError::Io(err) => BlobError::Io(err.to_string()),
            BlobStoreError::Compression(reason) => BlobError::Io(reason),
        }
    }
}

/// Durable, content-addressed blob store rooted at `.sheaf/blobs`.
///
/// The root is expected to exist durably (created by
/// [`crate::format::init_store`]); `put` creates and fsyncs shard directories
/// beneath it.
#[derive(Debug)]
pub struct BlobStore {
    fs: Arc<dyn Fs>,
    root: PathBuf,
    zstd_level: i32,
    nonce: AtomicU64,
    metrics: Arc<StoreIoMetrics>,
}

impl Clone for BlobStore {
    fn clone(&self) -> Self {
        BlobStore {
            fs: Arc::clone(&self.fs),
            root: self.root.clone(),
            zstd_level: self.zstd_level,
            nonce: AtomicU64::new(self.nonce.load(Ordering::Relaxed)),
            metrics: Arc::clone(&self.metrics),
        }
    }
}

impl BlobStore {
    pub fn new(fs: Arc<dyn Fs>, root: impl Into<PathBuf>, zstd_level: i32) -> Self {
        BlobStore {
            fs,
            root: root.into(),
            zstd_level,
            nonce: AtomicU64::new(0),
            metrics: Arc::new(StoreIoMetrics::default()),
        }
    }

    /// Attaches shared store I/O metrics to this blob store.
    pub fn with_metrics(mut self, metrics: Arc<StoreIoMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Default-configured store at `root`.
    pub fn open(fs: Arc<dyn Fs>, root: impl Into<PathBuf>) -> Self {
        Self::new(fs, root, DEFAULT_ZSTD_LEVEL)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Path of a blob's content-addressed file.
    pub fn path_for(&self, hash: &BlobHash) -> PathBuf {
        let hex = hash_hex(hash);
        self.root.join(&hex[..2]).join(hex)
    }

    /// Stores `bytes` and returns its BLAKE3 hash.
    ///
    /// The blob is durable when this returns. Returns immediately if the blob
    /// already exists (blobs are immutable and named by their hash). A crash
    /// may leave a `.tmp-*` file behind; later puts use a fresh name and
    /// [`BlobStore::get`] never considers temp files.
    pub fn put(&self, bytes: &[u8]) -> Result<BlobHash, BlobStoreError> {
        let hash = hash_bytes(bytes);
        let path = self.path_for(&hash);
        if self.fs.exists(&path) {
            self.metrics.record_blob_dedup();
            return Ok(hash);
        }
        let dir = path
            .parent()
            .expect("blob path always has a shard directory");
        ensure_dir_durable(&*self.fs, dir)?;
        let compressed = zstd::bulk::compress(bytes, self.store_zstd_level())
            .map_err(|err| BlobStoreError::Compression(err.to_string()))?;
        let hex = hash_hex(&hash);
        let nonce = self.nonce.fetch_add(1, Ordering::Relaxed);
        let tmp = dir.join(format!(".tmp-{hex}-{nonce}"));
        self.fs.write(&tmp, &compressed)?;
        self.fs.sync_file(&tmp)?;
        self.metrics.record_blob_file_sync();
        publish_file(&*self.fs, &tmp, &path, PublishMode::ReplaceOwned)?;
        self.metrics.record_blob_dir_sync();
        self.metrics.record_blob_new(compressed.len() as u64);
        Ok(hash)
    }

    fn store_zstd_level(&self) -> i32 {
        self.zstd_level
    }

    /// Starts a batched blob write that amortizes file/directory fsyncs across
    /// many blobs while preserving identical crash durability: every temp file
    /// is synced before being renamed into place, and every touched shard
    /// directory plus `blobs/` is synced before [`BlobBatch::finish`] returns.
    pub fn batch(&self) -> BlobBatch<'_> {
        BlobBatch {
            store: self,
            pending: Vec::new(),
            queued_hashes: HashSet::new(),
            created_shards: HashSet::new(),
            touched_shards: HashSet::new(),
        }
    }

    /// Reads and hash-verifies a blob.
    pub fn get(&self, hash: &BlobHash) -> Result<Vec<u8>, BlobStoreError> {
        let path = self.path_for(hash);
        let compressed = match self.fs.read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(BlobStoreError::Missing(*hash));
            }
            Err(err) => return Err(err.into()),
        };
        let bytes = decompress(compressed.as_slice(), hash)?;
        let actual = hash_bytes(&bytes);
        if actual != *hash {
            return Err(BlobStoreError::Corrupt {
                hash: *hash,
                reason: format!("content hashes to {}", hash_hex(&actual)),
            });
        }
        Ok(bytes)
    }

    /// Whether the blob file exists, distinguishing "missing" from an I/O
    /// failure (unlike [`BlobStore::exists`], which maps both to `false`).
    pub fn contains(&self, hash: &BlobHash) -> Result<bool, BlobStoreError> {
        match self.fs.metadata(&self.path_for(hash)) {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    pub fn exists(&self, hash: &BlobHash) -> bool {
        self.contains(hash).unwrap_or(false)
    }
}

/// Chunk size for [`BlobBatch`] temp-file flushes so memory stays bounded on
/// huge imports while letting the filesystem coalesce journal commits across
/// hundreds of temp files per fsync wave.
const BLOB_BATCH_FLUSH_THRESHOLD: usize = 512;

/// Batched durable blob writer created by [`BlobStore::batch`].
pub struct BlobBatch<'a> {
    store: &'a BlobStore,
    pending: Vec<(PathBuf, PathBuf, PathBuf)>, // (tmp, final_path, shard_dir)
    queued_hashes: HashSet<BlobHash>,
    created_shards: HashSet<PathBuf>,
    touched_shards: HashSet<PathBuf>,
}

impl<'a> BlobBatch<'a> {
    /// Queues `bytes` for durable storage and returns its BLAKE3 hash.
    /// Returns immediately if the blob already exists on disk or in this batch.
    pub fn put(&mut self, bytes: &[u8]) -> Result<BlobHash, BlobStoreError> {
        let hash = hash_bytes(bytes);
        if self.queued_hashes.contains(&hash) {
            self.store.metrics.record_blob_dedup();
            return Ok(hash);
        }
        let path = self.store.path_for(&hash);
        if self.store.fs.exists(&path) {
            self.queued_hashes.insert(hash);
            self.store.metrics.record_blob_dedup();
            return Ok(hash);
        }
        let dir = path
            .parent()
            .expect("blob path always has a shard directory")
            .to_path_buf();
        if self.created_shards.insert(dir.clone()) {
            ensure_dir_durable(&*self.store.fs, &dir)?;
        }
        let compressed = zstd::bulk::compress(bytes, self.store.zstd_level)
            .map_err(|err| BlobStoreError::Compression(err.to_string()))?;
        let hex = hash_hex(&hash);
        let nonce = self.store.nonce.fetch_add(1, Ordering::Relaxed);
        let tmp = dir.join(format!(".tmp-{hex}-{nonce}"));
        self.store.fs.write(&tmp, &compressed)?;
        self.store.metrics.record_blob_new(compressed.len() as u64);
        self.queued_hashes.insert(hash);
        self.pending.push((tmp, path, dir));
        if self.pending.len() >= BLOB_BATCH_FLUSH_THRESHOLD {
            self.flush_pending()?;
        }
        Ok(hash)
    }

    fn flush_pending(&mut self) -> Result<(), BlobStoreError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        // 1. Sync every temp file before any rename so a crash never exposes a
        //    zero-length or partially written content-addressed blob. Writing
        //    all temp files first lets the kernel coalesce dirty journal pages.
        for (tmp, _, _) in &self.pending {
            self.store.fs.sync_file(tmp)?;
            self.store.metrics.record_blob_file_sync();
        }
        // 2. Atomically publish each synced temp file into its shard dir.
        let batch: Vec<(PathBuf, PathBuf, PathBuf)> = self.pending.drain(..).collect();
        let moves: Vec<PublishMove<'_>> = batch
            .iter()
            .map(|(tmp, path, _)| PublishMove {
                from: tmp.as_path(),
                to: path.as_path(),
                mode: PublishMode::ReplaceOwned,
            })
            .collect();
        self.store.fs.publish_moves(&moves)?;
        let mut synced_dirs = HashSet::new();
        for (_, _, dir) in batch {
            if synced_dirs.insert(dir.clone()) {
                self.store.metrics.record_blob_dir_sync();
            }
            self.touched_shards.insert(dir);
        }
        Ok(())
    }

    /// Syncs any remaining temp files and publishes them durably into place.
    pub fn finish(mut self) -> Result<(), BlobStoreError> {
        self.flush_pending()?;
        Ok(())
    }
}

fn decompress(reader: impl Read, hash: &BlobHash) -> Result<Vec<u8>, BlobStoreError> {
    // Construction does not inspect the payload (zstd parses lazily), so its
    // only possible failure is an I/O/allocation error, not corruption.
    let mut decoder = zstd::stream::read::Decoder::new(reader)?;
    let mut bytes = Vec::new();
    decoder
        .by_ref()
        .take(MAX_DECOMPRESSED + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| BlobStoreError::Corrupt {
            hash: *hash,
            reason: format!("zstd decode: {err}"),
        })?;
    if bytes.len() as u64 > MAX_DECOMPRESSED {
        return Err(BlobStoreError::Corrupt {
            hash: *hash,
            reason: "decompresses beyond the size limit".to_owned(),
        });
    }
    Ok(bytes)
}

impl BlobSource for BlobStore {
    fn blob(&self, hash: &BlobHash) -> Result<Cow<'_, [u8]>, BlobError> {
        self.get(hash).map(Cow::Owned).map_err(BlobError::from)
    }
}

/// Upper bound for decompression, guarding against a corrupt size header.
const MAX_DECOMPRESSED: u64 = 2 * 1024 * 1024 * 1024;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{Fault, FaultFs, Fs};
    use sheaf_core::blob::MemBlobs;

    fn p(path: &str) -> PathBuf {
        PathBuf::from(path)
    }

    fn setup() -> (FaultFs, BlobStore) {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/sheaf/blobs")).unwrap();
        fs.sync_dir(&p("/")).unwrap();
        fs.sync_dir(&p("/sheaf")).unwrap();
        fs.sync_dir(&p("/sheaf/blobs")).unwrap();
        let store = BlobStore::new(Arc::new(fs.clone()), "/sheaf/blobs", 3);
        assert_eq!(store.root(), p("/sheaf/blobs"));
        (fs, store)
    }

    #[test]
    fn roundtrip_and_layout() {
        let (fs, store) = setup();
        let cases: [&[u8]; 4] = [
            b"",
            b"hello",
            b"\x00\xff binary",
            b"compressible compressible compressible compressible compressible",
        ];
        for bytes in cases {
            let hash = store.put(bytes).unwrap();
            assert_eq!(hash, hash_bytes(bytes));
            assert_eq!(store.get(&hash).unwrap(), bytes);
            assert_eq!(BlobSource::blob(&store, &hash).unwrap().as_ref(), bytes);
            assert!(store.exists(&hash));
            let hex = hash_hex(&hash);
            let path = store.path_for(&hash);
            assert_eq!(path, p("/sheaf/blobs").join(&hex[..2]).join(&hex));
            assert!(fs.exists(&path));
            let stored = fs.content(&path).unwrap();
            if bytes.len() > 16 {
                assert!(stored.len() < bytes.len(), "expected compression");
            }
        }
    }

    #[test]
    fn put_is_idempotent() {
        let (fs, store) = setup();
        let a = store.put(b"same").unwrap();
        let ops = fs.ops();
        let b = store.put(b"same").unwrap();
        assert_eq!(a, b);
        assert_eq!(ops, fs.ops(), "existing blob must not be rewritten");
    }

    #[test]
    fn contains_distinguishes_missing_from_io_errors() {
        let (fs, store) = setup();
        let absent = hash_bytes(b"absent");
        assert!(!store.contains(&absent).unwrap());
        assert!(!store.exists(&absent));
        let present = store.put(b"present").unwrap();
        assert!(store.contains(&present).unwrap());

        fs.set_fault(Some(Fault::CrashAfter(fs.ops() + 1)));
        fs.write(&p("/sheaf/f"), b"x").unwrap();
        assert!(matches!(
            store.contains(&absent),
            Err(BlobStoreError::Io(_))
        ));
        assert!(!store.exists(&absent));
    }

    #[test]
    fn put_dedupes_by_content() {
        let (_, store) = setup();
        let a = store.put(b"one").unwrap();
        let b = store.put(b"two").unwrap();
        assert_ne!(a, b);
        assert_eq!(store.get(&a).unwrap(), b"one");
        assert_eq!(store.get(&b).unwrap(), b"two");
    }

    #[test]
    fn missing_blob() {
        let (_, store) = setup();
        let hash = hash_bytes(b"absent");
        match store.get(&hash) {
            Err(BlobStoreError::Missing(found)) => assert_eq!(found, hash),
            other => panic!("{other:?}"),
        }
        assert!(!store.exists(&hash));
        let source = BlobSource::blob(&store, &hash).unwrap_err();
        assert!(matches!(source, BlobError::Missing(found) if found == hash));
    }

    #[test]
    fn corrupt_blob_is_detected() {
        let (fs, store) = setup();
        let hash = store.put(b"content").unwrap();
        let path = store.path_for(&hash);
        fs.write(&path, b"not zstd at all").unwrap();
        match store.get(&hash) {
            Err(BlobStoreError::Corrupt {
                hash: found,
                reason,
            }) => {
                assert_eq!(found, hash);
                assert!(reason.contains("zstd"), "{reason}");
            }
            other => panic!("{other:?}"),
        }

        // Valid zstd, wrong content.
        let wrong = zstd::bulk::compress(b"different", 3).unwrap();
        fs.write(&path, &wrong).unwrap();
        match store.get(&hash) {
            Err(BlobStoreError::Corrupt {
                hash: found,
                reason,
            }) => {
                assert_eq!(found, hash);
                assert!(reason.contains("hashes to"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
        let source = BlobSource::blob(&store, &hash).unwrap_err();
        assert!(matches!(source, BlobError::Corrupt { .. }));
    }

    #[test]
    fn decoder_construction_error_is_corruption() {
        struct Failing;
        impl Read for Failing {
            fn read(&mut self, _buf: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("reader failed"))
            }
        }
        let hash = hash_bytes(b"x");
        match decompress(Failing, &hash) {
            Err(BlobStoreError::Corrupt {
                hash: found,
                reason,
            }) => {
                assert_eq!(found, hash);
                assert!(reason.contains("zstd decode"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn read_io_error_is_reported() {
        let (fs, store) = setup();
        let hash = hash_bytes(b"directory instead");
        let path = store.path_for(&hash);
        fs.create_dir_all(&path).unwrap();
        assert!(matches!(
            store.get(&hash),
            Err(BlobStoreError::Io(err)) if err.kind() == io::ErrorKind::IsADirectory
        ));
        let source = BlobSource::blob(&store, &hash).unwrap_err();
        assert!(matches!(source, BlobError::Io(_)));
    }

    #[test]
    fn put_io_error_is_reported() {
        let fs = FaultFs::new();
        fs.create_dir_all(&p("/sheaf/blobs")).unwrap();
        fs.set_fault(Some(Fault::ErrorAt(fs.ops() + 1)));
        let store = BlobStore::new(Arc::new(fs), "/sheaf/blobs", 3);
        assert!(matches!(store.put(b"bytes"), Err(BlobStoreError::Io(_))));
    }

    #[test]
    fn io_error_on_read() {
        let fs = FaultFs::new();
        let store = BlobStore::new(Arc::new(fs), "/missing", 3);
        assert!(matches!(
            store.get(&hash_bytes(b"x")),
            Err(BlobStoreError::Missing(_))
        ));
    }

    #[test]
    fn put_is_durable_before_returning() {
        let (fs, store) = setup();
        let hash = store.put(b"durable bytes").unwrap();
        fs.crash();
        assert_eq!(store.get(&hash).unwrap(), b"durable bytes");
    }

    #[test]
    fn crash_during_put_never_leaves_a_corrupt_blob() {
        let bytes = b"blob data that must survive";
        let mut crashes_with_blob = 0;
        for n in 1..=12 {
            let fs = FaultFs::new();
            fs.create_dir_all(&p("/sheaf/blobs")).unwrap();
            fs.sync_dir(&p("/")).unwrap();
            fs.sync_dir(&p("/sheaf")).unwrap();
            fs.sync_dir(&p("/sheaf/blobs")).unwrap();
            fs.set_fault(Some(Fault::CrashAfter(n + fs.ops())));
            let store = BlobStore::new(Arc::new(fs.clone()), "/sheaf/blobs", 3);
            let result = store.put(bytes);
            fs.crash();
            match store.get(&hash_bytes(bytes)) {
                Ok(found) => {
                    assert_eq!(found, bytes);
                    crashes_with_blob += 1;
                    assert!(result.is_ok(), "durable blob implies put succeeded");
                }
                Err(BlobStoreError::Missing(_)) => assert!(result.is_err()),
                Err(err) => panic!("crash left a corrupt blob: {err}"),
            }
        }
        assert!(
            crashes_with_blob > 0,
            "some crash points are after durability"
        );
    }

    #[test]
    fn mem_blobs_contract_still_works() {
        let mut blobs = MemBlobs::default();
        let hash = blobs.put(b"x");
        assert_eq!(BlobSource::blob(&blobs, &hash).unwrap().as_ref(), b"x");
    }

    #[test]
    fn conversion_to_core_error() {
        let io = BlobStoreError::Io(io::Error::other("boom"));
        assert!(matches!(BlobError::from(io), BlobError::Io(_)));
        let compression = BlobStoreError::Compression("bad".to_owned());
        assert!(matches!(BlobError::from(compression), BlobError::Io(_)));
    }
}
