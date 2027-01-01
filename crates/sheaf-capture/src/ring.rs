//! Volatile recovery ring (design §4.3): a bounded, persistent, local LRU
//! mirror of volatile (Git-ignored but not hard-ignored) file bytes, so
//! `sheaf recover <path>` can restore what Git never tracked — `.env`
//! included.
//!
//! # On-disk format: one versioned envelope per entry
//!
//! Each entry is a single atomically-replaced file `<stem>.entry`, where
//! `stem` is the lowercase hex blake3 digest of the repo-relative path. The
//! envelope carries its own metadata — there is no sidecar `.meta` and no
//! paired `.data`. (The earlier two-file scheme had a crash hole: replacing
//! `.data` before the matching `.meta` could lose an acknowledged entry
//! across an interruption. A single renamed envelope is always either the
//! old or the new complete entry, never a pair gap.) Layout, all
//! little-endian:
//!
//! ```text
//! offset  size  field
//! 0       8     magic  b"SFRING01"    (unknown magic = explicit error)
//! 8       4     path_len: u32         (raw OS-string bytes of the repo-relative path)
//! 12      8     size: u64             (payload byte count)
//! 20      8     last_access: u64      (epoch nanos; LRU key)
//! 28      32    digest: [u8; 32]      (blake3 of the payload)
//! 60      8     reserved: [u8; 8]     (zero; headroom for future versions)
//! 68      path_len   path bytes
//! ..      size       payload bytes
//! ```
//!
//! Writes are `create_new` exclusive temp (`<stem>.entry.tmp`) → header →
//! path → borrowed payload (no duplicate content `Vec`) → `fsync` file →
//! atomic `rename` → `fsync` directory. An incomplete unpublished temp from
//! an interrupted run matches the ring's own naming scheme and is safely
//! removed when the ring next opens that stem. Files that do not match the
//! ring's scheme (`<64-hex>.entry` / `<64-hex>.entry.tmp`) are never read,
//! modified, or deleted.
//!
//! [`RecoveryRing::get`] may touch the LRU by atomically rewriting the exact
//! entry (fresh `last_access`); a failed touch degrades to a warning and the
//! bytes still return. [`RecoveryRing::peek`] is strictly read-only: no
//! directory creation, no index rebuild, no cleanup, no eviction, no
//! last-access change.
//!
//! Corruption policy: an entry whose header cannot be parsed, whose magic is
//! unknown, or whose stem disagrees with its stored path is unindexable —
//! the ring discards it with a warning and removes the ring's own file. An
//! entry whose header is sound but whose length, trailing bytes, path, or
//! digest does not verify stays indexed (the path is known) and returns an
//! explicit `InvalidData` error from `get`/`peek`: corruption is never
//! silently swallowed and never silently reported as absence.
//!
//! The ring stays local and purgeable (§8): [`RecoveryRing::purge`] and
//! [`RecoveryRing::purge_path`] erase bytes. Files larger than
//! `max_volatile_file_bytes` and paths under a configured `volatile.exclude`
//! heavy tree are refused with explicit errors.

use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Write},
    path::{Component, Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use sheaf_core::blob::{hash_bytes, hash_hex};

/// Version 1 envelope magic. Unknown magic is an explicit corruption error.
const MAGIC: [u8; 8] = *b"SFRING01";
/// Fixed header length: magic(8) + path_len(4) + size(8) + last_access(8) +
/// digest(32) + reserved(8).
const HEADER_LEN: usize = 68;
/// Sanity cap on a stored path length. Header loads are bounded; `PATH_MAX`
/// is 4096, this leaves generous headroom for deeply nested paths.
const MAX_PATH_LEN: u32 = 65_536;
/// [`RecoveryRing::peek`] is static and cannot consult configured bounds;
/// cap payload allocation at a generous sanity limit (legitimate volatile
/// files are bounded by `max_volatile_file_bytes`, default 1 MiB).
const PEEK_MAX_PAYLOAD: u64 = 4 << 30;

/// One mirrored entry's metadata (envelope header, path-stem resolved).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryMeta {
    /// Repo-relative path the bytes came from.
    pub path: PathBuf,
    /// Byte size of the mirrored image.
    pub size: u64,
    /// Last access (insert, read, or LRU touch), nanoseconds since the
    /// epoch. LRU key.
    pub last_access: u64,
}

/// Point-in-time I/O instrumentation snapshot for [`RecoveryRing`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RingIoSnapshot {
    pub inserts_written: u64,
    pub inserts_dedup: u64,
    pub bytes_written: u64,
    pub evictions: u64,
    pub syncs: u64,
}

struct Entry {
    meta: EntryMeta,
    /// Hex blake3 of the repo-relative path: the on-disk file name stem.
    stem: String,
    /// Last persisted payload digest (from the envelope header); `None` when
    /// the on-disk file length disagreed with the header at load time.
    digest: Option<[u8; 32]>,
}

/// Parsed fixed header.
struct Header {
    path_len: u32,
    size: u64,
    last_access: u64,
    digest: [u8; 32],
}

fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(unix)]
fn encode_rel_path(rel: &Path) -> io::Result<Vec<u8>> {
    use std::os::unix::ffi::OsStrExt;
    Ok(rel.as_os_str().as_bytes().to_vec())
}

#[cfg(windows)]
fn encode_rel_path(rel: &Path) -> io::Result<Vec<u8>> {
    let text = rel.as_os_str().to_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "ring path is not valid UTF-8 on Windows",
        )
    })?;
    Ok(text.replace('\\', "/").into_bytes())
}

#[cfg(unix)]
fn decode_rel_path(bytes: &[u8]) -> io::Result<PathBuf> {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    Ok(PathBuf::from(OsStr::from_bytes(bytes)))
}

#[cfg(windows)]
fn decode_rel_path(bytes: &[u8]) -> io::Result<PathBuf> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidData, "ring entry path is not valid UTF-8")
    })?;
    Ok(PathBuf::from(text))
}

fn stem_for(rel: &Path) -> String {
    #[cfg(unix)]
    {
        hash_hex(&hash_bytes(rel.as_os_str().as_encoded_bytes()))
    }
    #[cfg(windows)]
    {
        let normalized: Vec<u8> = rel
            .as_os_str()
            .as_encoded_bytes()
            .iter()
            .map(|&b| if b == b'\\' { b'/' } else { b })
            .collect();
        hash_hex(&hash_bytes(&normalized))
    }
}

/// Whether `stem` is a ring-generated entry stem: 64 lowercase hex digits.
fn is_hex_stem(stem: &str) -> bool {
    stem.len() == 64 && stem.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

#[cfg(unix)]
fn publish_replace(src: &Path, dest: &Path) -> io::Result<()> {
    fs::rename(src, dest)?;
    if let Some(dir) = dest.parent() {
        match fs::File::open(dir) {
            Ok(f) => f.sync_all()?,
            // Some filesystems refuse directory descriptors; rename itself is still atomic.
            Err(_) => {}
        }
    }
    Ok(())
}

#[cfg(windows)]
fn publish_replace(src: &Path, dest: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };

    fn to_wide_nul(path: &Path) -> io::Result<Vec<u16>> {
        let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "path contains NUL",
            ));
        }
        wide.push(0);
        Ok(wide)
    }

    let src_w = to_wide_nul(src)?;
    let dst_w = to_wide_nul(dest)?;
    let ok = unsafe {
        MoveFileExW(
            src_w.as_ptr(),
            dst_w.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn atomic_write(dest: &Path, bytes: &[u8]) -> io::Result<()> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = dest.with_extension("tmp");
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)?;
    let result = (|| -> io::Result<()> {
        f.write_all(bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(err) = result {
        drop(f);
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    drop(f);
    if let Err(err) = publish_replace(&tmp, dest) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(())
}

fn is_excluded(rel: &Path, excludes: &[String]) -> bool {
    for pat in excludes {
        let pat = pat.strip_suffix('/').unwrap_or(pat);
        if pat.is_empty() {
            continue;
        }
        if rel == Path::new(pat) {
            return true;
        }
        for comp in rel.components() {
            if let Component::Normal(c) = comp {
                if c.to_string_lossy() == pat {
                    return true;
                }
            }
        }
    }
    false
}

fn parse_header(header: &[u8; HEADER_LEN]) -> io::Result<Header> {
    if header[0..8] != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unknown ring envelope version",
        ));
    }
    let path_len = u32::from_le_bytes(header[8..12].try_into().unwrap());
    let size = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let last_access = u64::from_le_bytes(header[20..28].try_into().unwrap());
    let mut digest = [0u8; 32];
    digest.copy_from_slice(&header[28..60]);
    if path_len > MAX_PATH_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ring entry path length implausible",
        ));
    }
    Ok(Header {
        path_len,
        size,
        last_access,
        digest,
    })
}

/// Write one envelope atomically: exclusive temp → header → path bytes →
/// borrowed payload → fsync file → rename → fsync dir. On any failure before
/// the rename, the unpublished temp is removed (it is the ring's own file).
fn write_envelope(
    dir: &Path,
    stem: &str,
    rel: &Path,
    bytes: &[u8],
    last_access: u64,
) -> io::Result<()> {
    let path_bytes = encode_rel_path(rel)?;
    let path_len = u32::try_from(path_bytes.len()).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "ring path too long")
    })?;
    let digest = hash_bytes(bytes);
    let temp = dir.join(format!("{stem}.entry.tmp"));
    let final_path = dir.join(format!("{stem}.entry"));
    // Exclusive create. The name follows the ring's own scheme by
    // construction, so a pre-existing file with this exact name is an
    // incomplete unpublished temp from an interrupted run: safe cleanup.
    let mut file = match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temp)
    {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            fs::remove_file(&temp)?;
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp)?
        }
        Err(e) => return Err(e),
    };
    let result = (|file: &mut fs::File| -> io::Result<()> {
        let mut header = [0u8; HEADER_LEN];
        header[0..8].copy_from_slice(&MAGIC);
        header[8..12].copy_from_slice(&path_len.to_le_bytes());
        header[12..20].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
        header[20..28].copy_from_slice(&last_access.to_le_bytes());
        header[28..60].copy_from_slice(&digest);
        // Reserved bytes stay zero.
        file.write_all(&header)?;
        file.write_all(&path_bytes)?;
        file.write_all(bytes)?; // borrowed payload: no duplicate content Vec
        file.sync_all()?;
        Ok(())
    })(&mut file);
    if let Err(e) = result {
        let _ = fs::remove_file(&temp); // unpublished: safe cleanup of own temp
        return Err(e);
    }
    drop(file);
    publish_replace(&temp, &final_path)?;
    Ok(())
}

/// Read and fully verify one envelope: header, bounded path, payload length,
/// path agreement, trailing bytes, and payload digest. `expect_rel` pins the
/// stored path to the caller's; corruption is an explicit `InvalidData`
/// error, never `None` and never partial bytes.
fn read_verified(
    path: &Path,
    expect_rel: &Path,
    size_cap: u64,
) -> io::Result<(Vec<u8>, u64 /* last_access */)> {
    let mut file = fs::File::open(path)?;
    let mut header = [0u8; HEADER_LEN];
    match file.read_exact(&mut header) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated ring entry header",
            ));
        }
        Err(e) => return Err(e),
    }
    let h = parse_header(&header)?;
    if h.size > size_cap {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ring entry size implausible",
        ));
    }
    let mut path_bytes = vec![0u8; h.path_len as usize];
    file.read_exact(&mut path_bytes).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            io::Error::new(io::ErrorKind::InvalidData, "truncated ring entry path")
        } else {
            e
        }
    })?;
    let rel = decode_rel_path(&path_bytes)?;
    if rel.as_os_str().is_empty() || rel.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ring entry path invalid",
        ));
    }
    if rel != expect_rel {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ring entry path mismatch",
        ));
    }
    let mut payload = vec![0u8; h.size as usize];
    file.read_exact(&mut payload).map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            io::Error::new(io::ErrorKind::InvalidData, "truncated ring entry payload")
        } else {
            e
        }
    })?;
    let mut extra = [0u8; 1];
    if file.read(&mut extra)? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ring entry has trailing bytes",
        ));
    }
    if hash_bytes(&payload) != h.digest {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "ring entry digest mismatch",
        ));
    }
    Ok((payload, h.last_access))
}

/// Bounded persistent LRU ring of volatile file bytes.
/// Bounded, persistent, local LRU mirror of volatile (Git-ignored) files.
pub struct RecoveryRing {
    dir: PathBuf,
    ring_bytes: u64,
    max_file_bytes: u64,
    excludes: Vec<String>,
    coalesce: Duration,
    entries: BTreeMap<PathBuf, Entry>,
    last_write: BTreeMap<PathBuf, Instant>,
    pending_coalesced: BTreeMap<PathBuf, Vec<u8>>,
    used: u64,
    stats: RingIoSnapshot,
}

impl RecoveryRing {
    /// Open (creating if needed) the ring under `dir` and rebuild the index
    /// from what is already on disk. Bounded header load only: entry files
    /// are not read into memory here. Unindexable corrupt entries and stale
    /// unpublished temps are removed with a warning; entries whose header is
    /// sound but whose payload does not verify stay indexed so `get`/`peek`
    /// report the corruption explicitly.
    pub fn new(dir: impl Into<PathBuf>, options: &crate::CaptureOptions) -> io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        let mut ring = Self {
            dir,
            ring_bytes: options.ring_bytes,
            max_file_bytes: options.max_volatile_file_bytes,
            excludes: options.volatile_exclude.clone(),
            coalesce: Duration::from_millis(options.volatile_coalesce_ms),
            entries: BTreeMap::new(),
            last_write: BTreeMap::new(),
            pending_coalesced: BTreeMap::new(),
            used: 0,
            stats: RingIoSnapshot::default(),
        };
        ring.load()?;
        Ok(ring)
    }

    /// Point-in-time I/O counters for this ring instance.
    pub fn io_stats(&self) -> RingIoSnapshot {
        self.stats
    }

    fn load(&mut self) -> io::Result<()> {
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                // Non-UTF-8 name: not the ring's scheme; never touch.
                continue;
            };
            if let Some(stem) = name.strip_suffix(".entry") {
                if !is_hex_stem(stem) {
                    // Not the ring's naming scheme; never touch.
                    continue;
                }
                match self.load_entry(&path, stem) {
                    Ok((meta, digest)) => {
                        self.used = self.used.saturating_add(meta.size);
                        self.entries.insert(
                            meta.path.clone(),
                            Entry {
                                meta,
                                stem: stem.to_string(),
                                digest,
                            },
                        );
                    }
                    Err(e) => {
                        // Unindexable: the stored path is unknowable, so the
                        // ring cannot keep it. It is the ring's own file
                        // (name matches the scheme); safe cleanup.
                        tracing::warn!(
                            error = %e,
                            file = %path.display(),
                            "dropping unindexable ring entry"
                        );
                        let _ = fs::remove_file(&path);
                    }
                }
            } else if let Some(stem) = name.strip_suffix(".entry.tmp") {
                if is_hex_stem(stem) {
                    // Incomplete unpublished temp from an interrupted run:
                    // safe cleanup of the ring's own file.
                    fs::remove_file(&path)?;
                }
            }
            // Every other file in the directory is not the ring's scheme:
            // never touch, never delete.
        }
        Ok(())
    }

    /// Index one entry from a bounded header load. A header that parses and
    /// whose length disagrees with the file stays indexed (the path is
    /// known) so `get` reports the corruption explicitly; anything that
    /// cannot be parsed or whose stem disagrees with its path is an error
    /// (the caller discards the ring's own file).
    fn load_entry(&self, path: &Path, stem: &str) -> io::Result<(EntryMeta, Option<[u8; 32]>)> {
        let mut file = fs::File::open(path)?;
        let mut header = [0u8; HEADER_LEN];
        file.read_exact(&mut header).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::InvalidData, "truncated ring entry header")
            } else {
                e
            }
        })?;
        let h = parse_header(&header)?;
        let mut path_bytes = vec![0u8; h.path_len as usize];
        file.read_exact(&mut path_bytes).map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::InvalidData, "truncated ring entry path")
            } else {
                e
            }
        })?;
        let rel = decode_rel_path(&path_bytes)?;
        if rel.as_os_str().is_empty() || rel.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ring entry path invalid",
            ));
        }
        if stem_for(&rel) != stem {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ring entry stem disagrees with stored path",
            ));
        }
        // File length must equal header + path + payload for the entry to be
        // fully verifiable; a mismatch keeps the entry indexed (path known)
        // and surfaces as an explicit error from get/peek.
        let expected_len =
            HEADER_LEN as u64 + u64::from(h.path_len) + h.size;
        let actual_len = file.metadata()?.len();
        let digest = if actual_len != expected_len {
            tracing::warn!(
                file = %path.display(),
                header_len = expected_len,
                actual_len,
                "ring entry length mismatch; indexing path, get will report corruption"
            );
            None
        } else {
            Some(h.digest)
        };
        Ok((
            EntryMeta {
                path: rel,
                size: h.size,
                last_access: h.last_access,
            },
            digest,
        ))
    }

    /// Total bytes currently mirrored.
    pub fn used_bytes(&self) -> u64 {
        self.used
    }

    /// Configured total budget.
    pub fn ring_bytes(&self) -> u64 {
        self.ring_bytes
    }

    /// Whether `rel` currently has a mirrored image.
    pub fn contains(&self, rel: &Path) -> bool {
        self.entries.contains_key(rel)
    }

    /// Mirrored entries, ordered by repo-relative path (for `sheaf status`
    /// style listings).
    pub fn entries(&self) -> impl Iterator<Item = (&Path, &EntryMeta)> + '_ {
        self.entries
            .iter()
            .map(|(path, entry)| (path.as_path(), &entry.meta))
    }

    /// Mirror `bytes` for `rel`. Refuses oversized files and configured heavy
    /// trees with explicit errors; suppresses identical rewrites via payload
    /// digest; honors optional `volatile.coalesce_ms` for repeated updates to
    /// an already-mirrored path; and evicts least-recently-used entries until
    /// the total fits the budget.
    pub fn insert(&mut self, rel: &Path, bytes: &[u8]) -> io::Result<()> {
        if rel.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ring insert with empty path",
            ));
        }
        if is_excluded(rel, &self.excludes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "path is under a configured volatile.exclude tree",
            ));
        }
        if bytes.len() as u64 > self.max_file_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "file exceeds max_volatile_file_bytes",
            ));
        }
        if self.ring_bytes == 0 {
            // Budget disabled: avoid writing an envelope only to evict it immediately.
            self.pending_coalesced.remove(rel);
            return Ok(());
        }
        let stem = stem_for(rel);
        // A stem whose path disagrees with the index would corrupt recovery;
        // blake3 makes this effectively impossible, but refuse rather than
        // guess.
        if let Some(existing) = self.entries.get(rel) {
            if existing.stem != stem {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "ring entry stem changed for the same path",
                ));
            }
        }
        let digest = hash_bytes(bytes);
        if let Some(existing) = self.entries.get_mut(rel) {
            if existing.digest == Some(digest) && existing.meta.size == bytes.len() as u64 {
                existing.meta.last_access = now_nanos();
                self.pending_coalesced.remove(rel);
                self.stats.inserts_dedup += 1;
                return Ok(());
            }
        }
        if !self.coalesce.is_zero()
            && self.entries.contains_key(rel)
            && self
                .last_write
                .get(rel)
                .is_some_and(|prev| prev.elapsed() < self.coalesce)
        {
            self.pending_coalesced
                .insert(rel.to_path_buf(), bytes.to_vec());
            return Ok(());
        }
        self.pending_coalesced.remove(rel);
        self.write_entry_now(rel, &stem, bytes, digest)
    }

    fn write_entry_now(
        &mut self,
        rel: &Path,
        stem: &str,
        bytes: &[u8],
        digest: [u8; 32],
    ) -> io::Result<()> {
        let old_size = self.entries.get(rel).map(|e| e.meta.size).unwrap_or(0);
        let last_access = now_nanos();
        write_envelope(&self.dir, stem, rel, bytes, last_access)?;
        self.stats.inserts_written += 1;
        self.stats.bytes_written += bytes.len() as u64;
        self.stats.syncs += 2; // file fsync + directory fsync
        self.last_write.insert(rel.to_path_buf(), Instant::now());
        let meta = EntryMeta {
            path: rel.to_path_buf(),
            size: bytes.len() as u64,
            last_access,
        };
        self.entries.insert(
            rel.to_path_buf(),
            Entry {
                meta: meta.clone(),
                stem: stem.to_string(),
                digest: Some(digest),
            },
        );
        self.used = self.used.saturating_sub(old_size).saturating_add(meta.size);
        self.evict_over_budget()?;
        Ok(())
    }

    /// Flushes any coalesced entries whose per-path coalescing window has elapsed.
    pub fn flush_coalesced(&mut self) -> io::Result<usize> {
        if self.pending_coalesced.is_empty() {
            return Ok(0);
        }
        let due: Vec<PathBuf> = self
            .pending_coalesced
            .keys()
            .filter(|rel| {
                self.last_write
                    .get(*rel)
                    .is_none_or(|prev| prev.elapsed() >= self.coalesce)
            })
            .cloned()
            .collect();
        let mut flushed = 0usize;
        for rel in due {
            if let Some(bytes) = self.pending_coalesced.remove(&rel) {
                let digest = hash_bytes(&bytes);
                if let Some(existing) = self.entries.get_mut(&rel) {
                    if existing.digest == Some(digest) && existing.meta.size == bytes.len() as u64 {
                        existing.meta.last_access = now_nanos();
                        self.stats.inserts_dedup += 1;
                        continue;
                    }
                }
                let stem = stem_for(&rel);
                self.write_entry_now(&rel, &stem, &bytes, digest)?;
                flushed += 1;
            }
        }
        Ok(flushed)
    }

    /// Flushes all pending coalesced entries immediately (shutdown / barrier).
    pub fn flush_all(&mut self) -> io::Result<usize> {
        if self.pending_coalesced.is_empty() {
            return Ok(0);
        }
        let pending = std::mem::take(&mut self.pending_coalesced);
        let mut flushed = 0usize;
        for (rel, bytes) in pending {
            let digest = hash_bytes(&bytes);
            if let Some(existing) = self.entries.get_mut(&rel) {
                if existing.digest == Some(digest) && existing.meta.size == bytes.len() as u64 {
                    existing.meta.last_access = now_nanos();
                    self.stats.inserts_dedup += 1;
                    continue;
                }
            }
            let stem = stem_for(&rel);
            self.write_entry_now(&rel, &stem, &bytes, digest)?;
            flushed += 1;
        }
        Ok(flushed)
    }

    fn evict_over_budget(&mut self) -> io::Result<()> {
        while self.used > self.ring_bytes && !self.entries.is_empty() {
            // Oldest last_access first; ties broken by path for determinism.
            let victim = self
                .entries
                .iter()
                .min_by(|(a, ea), (b, eb)| {
                    ea.meta
                        .last_access
                        .cmp(&eb.meta.last_access)
                        .then_with(|| a.cmp(b))
                })
                .map(|(path, entry)| (path.clone(), entry.stem.clone(), entry.meta.size))
                .expect("non-empty checked above");
            self.remove_entry_files(&victim.1)?;
            self.entries.remove(&victim.0);
            self.used = self.used.saturating_sub(victim.2);
            self.stats.evictions += 1;
            tracing::debug!(
                evicted = %victim.0.display(),
                "ring evicted least-recently-used entry"
            );
        }
        Ok(())
    }

    fn remove_entry_files(&self, stem: &str) -> io::Result<()> {
        let entry_path = self.dir.join(format!("{stem}.entry"));
        let temp_path = self.dir.join(format!("{stem}.entry.tmp"));
        let mut err = None;
        if let Err(e) = fs::remove_file(&entry_path) {
            if e.kind() != io::ErrorKind::NotFound {
                err.get_or_insert(e);
            }
        }
        if let Err(e) = fs::remove_file(&temp_path) {
            if e.kind() != io::ErrorKind::NotFound {
                err.get_or_insert(e);
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Read the mirrored bytes for `rel` and refresh its in-memory LRU
    /// position (no redundant disk rewrite/fsync on read). Flushes any
    /// pending coalesced update for `rel` first so reads observe the latest
    /// mirrored bytes.
    pub fn get(&mut self, rel: &Path) -> io::Result<Option<Vec<u8>>> {
        if let Some(bytes) = self.pending_coalesced.remove(rel) {
            let digest = hash_bytes(&bytes);
            let stem = stem_for(rel);
            self.write_entry_now(rel, &stem, &bytes, digest)?;
        }
        let Some(entry) = self.entries.get(rel) else {
            return Ok(None);
        };
        let stem = entry.stem.clone();
        let entry_path = self.dir.join(format!("{stem}.entry"));
        let (bytes, _last_access) = read_verified(&entry_path, rel, self.max_file_bytes)?;
        // Refresh LRU position in memory only (avoid rewriting+fsyncing the
        // entire envelope on every read).
        if let Some(e) = self.entries.get_mut(rel) {
            e.meta.last_access = now_nanos();
        }
        Ok(Some(bytes))
    }

    /// Strictly read-only inventory access: verify and return one entry's
    /// bytes without creating the ring directory, rebuilding an index,
    /// cleaning up, evicting, or touching last-access. A missing ring
    /// directory or missing entry yields `None`; a corrupt entry is an
    /// explicit error.
    pub fn peek(dir: &Path, rel: &Path) -> io::Result<Option<Vec<u8>>> {
        let stem = stem_for(rel);
        let entry_path = dir.join(format!("{stem}.entry"));
        match read_verified(&entry_path, rel, PEEK_MAX_PAYLOAD) {
            Ok((bytes, _last_access)) => Ok(Some(bytes)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Restore the mirrored bytes for `rel` to `dest` (atomic write). Returns
    /// `false` when the ring holds no image for `rel`.
    pub fn restore(&mut self, rel: &Path, dest: &Path) -> io::Result<bool> {
        match self.get(rel)? {
            Some(bytes) => {
                atomic_write(dest, &bytes)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Erase every mirrored byte (§8 purge): every file matching the ring's
    /// own scheme is removed, indexed or not. Unrelated files are untouched.
    pub fn purge(&mut self) -> io::Result<()> {
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let own = name
                .strip_suffix(".entry")
                .or_else(|| name.strip_suffix(".entry.tmp"))
                .is_some_and(is_hex_stem);
            if own {
                fs::remove_file(path)?;
            }
        }
        self.entries.clear();
        self.last_write.clear();
        self.pending_coalesced.clear();
        self.used = 0;
        Ok(())
    }

    /// Erase the mirrored bytes for one path. Returns `false` when absent.
    pub fn purge_path(&mut self, rel: &Path) -> io::Result<bool> {
        self.pending_coalesced.remove(rel);
        self.last_write.remove(rel);
        let Some(entry) = self.entries.get(rel) else {
            return Ok(false);
        };
        let stem = entry.stem.clone();
        let size = entry.meta.size;
        self.remove_entry_files(&stem)?;
        self.entries.remove(rel);
        self.used = self.used.saturating_sub(size);
        Ok(true)
    }
}