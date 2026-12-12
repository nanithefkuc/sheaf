//! Store generations: `.sheaf/CURRENT` and `gen-<n>/GENERATION` (design §6.3,
//! §6.1, §8.3).
//!
//! A v2 store is a family of immutable **generations**. `.sheaf/CURRENT` names
//! the authoritative one; each `gen-<n>/` holds a checksummed `GENERATION`
//! header, its own `wal/` and `blobs/`, and (for purge) persistent redaction
//! `rules`. Purge and repair are the only operations that publish a new
//! generation, and both use the same `CURRENT` switch: temp-write, fsync,
//! rename, directory fsync. A crash before the switch leaves the old
//! generation authoritative; a crash after leaves the new one.
//!
//! The `GENERATION` header is `{ id, base_lsn, suffix_start_lsn, reserved_floor }`
//! (§6.1):
//! * `base_lsn` is the last Lsn of the carried prefix, or of the base snapshot.
//! * The reader requires the first suffix record to have exactly
//!   `suffix_start_lsn`; this is the **only** gap the reader accepts. Ordinary
//!   continuity applies everywhere else.
//! * `suffix_start_lsn` must exceed the previous generation's allocation bound,
//!   and `reserved_floor` (the new `HIGHWATER`'s initial `reserved_lsn`) is at
//!   least `suffix_start_lsn`.
//!
//! Initial enrollment has no predecessor: `base_lsn = 0`, `suffix_start_lsn = 1`.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sheaf_core::ids::Lsn;

use crate::fs::Fs;

/// Name of the authoritative-generation pointer inside `.sheaf/`.
pub const CURRENT_FILE: &str = "CURRENT";
/// Name of the checksummed generation header inside a generation directory.
pub const GENERATION_FILE: &str = "GENERATION";
/// Prefix of a generation directory name.
pub const GEN_PREFIX: &str = "gen-";
/// Generation header magic.
pub const GENERATION_MAGIC: [u8; 8] = *b"SHEAFGEN";
/// Bytes in a generation header file.
pub const GENERATION_FILE_LEN: usize = 8 + 8 + 8 + 8 + 8 + 4;

/// The checksummed `GENERATION` header (§6.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenerationHeader {
    /// Generation id; the directory name is `gen-<id>`.
    pub id: u64,
    /// Last Lsn of the carried prefix, or of the base snapshot.
    pub base_lsn: Lsn,
    /// The Lsn the first suffix record must carry (the only accepted gap).
    pub suffix_start_lsn: Lsn,
    /// The new `HIGHWATER`'s initial `reserved_lsn`; at least `suffix_start_lsn`.
    pub reserved_floor: Lsn,
}

impl GenerationHeader {
    /// Initial enrollment: no predecessor, first record at Lsn 1.
    pub fn initial() -> Self {
        GenerationHeader {
            id: 1,
            base_lsn: 0,
            suffix_start_lsn: 1,
            reserved_floor: 1,
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(GENERATION_FILE_LEN);
        out.extend_from_slice(&GENERATION_MAGIC);
        out.extend_from_slice(&self.id.to_le_bytes());
        out.extend_from_slice(&self.base_lsn.to_le_bytes());
        out.extend_from_slice(&self.suffix_start_lsn.to_le_bytes());
        out.extend_from_slice(&self.reserved_floor.to_le_bytes());
        let crc = crc32c::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    fn decode(bytes: &[u8], path: &Path) -> Result<GenerationHeader, GenerationError> {
        let bad = |reason: &str| GenerationError::Corrupt {
            path: path.to_path_buf(),
            reason: reason.to_owned(),
        };
        if bytes.len() < GENERATION_FILE_LEN {
            return Err(bad("truncated header"));
        }
        if bytes[..8] != GENERATION_MAGIC {
            return Err(bad("bad magic"));
        }
        let stored = u32::from_le_bytes(bytes[40..44].try_into().expect("4 bytes"));
        let computed = crc32c::crc32c(&bytes[..40]);
        if stored != computed {
            return Err(bad("crc mismatch"));
        }
        Ok(GenerationHeader {
            id: u64::from_le_bytes(bytes[8..16].try_into().expect("8 bytes")),
            base_lsn: u64::from_le_bytes(bytes[16..24].try_into().expect("8 bytes")),
            suffix_start_lsn: u64::from_le_bytes(bytes[24..32].try_into().expect("8 bytes")),
            reserved_floor: u64::from_le_bytes(bytes[32..40].try_into().expect("8 bytes")),
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GenerationError {
    #[error("generation i/o: {0}")]
    Io(#[from] io::Error),
    #[error("generation {path:?}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
    #[error(".sheaf/CURRENT is missing; the store has no authoritative generation")]
    NoCurrent,
    #[error("CURRENT names {name:?}, which is not a generation directory")]
    NotADirectory { name: String },
}

/// Writes the `GENERATION` header durably (temp, fsync, rename, dir fsync).
pub fn write_generation(
    fs: &Arc<dyn Fs>,
    gen_dir: &Path,
    header: &GenerationHeader,
) -> Result<(), GenerationError> {
    fs.create_dir_all(gen_dir)?;
    let path = gen_dir.join(GENERATION_FILE);
    let tmp = gen_dir.join(format!("{GENERATION_FILE}.tmp"));
    fs.write(&tmp, &header.encode())?;
    fs.sync_file(&tmp)?;
    fs.rename(&tmp, &path)?;
    fs.sync_dir(gen_dir)?;
    Ok(())
}

/// Reads and validates the `GENERATION` header of `gen_dir`.
pub fn read_generation(fs: &Arc<dyn Fs>, gen_dir: &Path) -> Result<GenerationHeader, GenerationError> {
    let path = gen_dir.join(GENERATION_FILE);
    let bytes = fs.read(&path)?;
    GenerationHeader::decode(&bytes, &path)
}

/// The name CURRENT holds, e.g. `gen-1`.
pub fn current_name(fs: &Arc<dyn Fs>, sheaf: &Path) -> Result<String, GenerationError> {
    let path = sheaf.join(CURRENT_FILE);
    let bytes = match fs.read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Err(GenerationError::NoCurrent),
        Err(err) => return Err(err.into()),
    };
    let text = String::from_utf8_lossy(&bytes).trim().to_owned();
    if text.is_empty() {
        return Err(GenerationError::NoCurrent);
    }
    Ok(text)
}

/// Resolves the authoritative generation directory from CURRENT, validating
/// that it exists and carries a `GENERATION` header.
pub fn resolve_current(
    fs: &Arc<dyn Fs>,
    sheaf: &Path,
) -> Result<(PathBuf, GenerationHeader), GenerationError> {
    let name = current_name(fs, sheaf)?;
    let gen_dir = sheaf.join(&name);
    match fs.metadata(&gen_dir) {
        Ok(meta) if meta.is_dir => {}
        Ok(_) => return Err(GenerationError::NotADirectory { name }),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Err(GenerationError::NotADirectory { name })
        }
        Err(err) => return Err(err.into()),
    }
    let header = read_generation(fs, &gen_dir)?;
    Ok((gen_dir, header))
}

/// Publishes a new authoritative generation by switching CURRENT: temp-write,
/// fsync, rename, directory fsync (§8.3 switch). A crash before the rename
/// leaves the previous generation authoritative.
pub fn switch_current(fs: &Arc<dyn Fs>, sheaf: &Path, name: &str) -> Result<(), GenerationError> {
    let path = sheaf.join(CURRENT_FILE);
    let tmp = sheaf.join(format!("{CURRENT_FILE}.tmp"));
    fs.write(&tmp, format!("{name}\n").as_bytes())?;
    fs.sync_file(&tmp)?;
    fs.rename(&tmp, &path)?;
    fs.sync_dir(sheaf)?;
    Ok(())
}

/// The id for the next generation: one above the highest existing `gen-<n>`.
pub fn next_generation_id(fs: &Arc<dyn Fs>, sheaf: &Path) -> Result<u64, GenerationError> {
    let mut max = 0u64;
    for path in fs.read_dir(sheaf)? {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if let Some(rest) = name.strip_prefix(GEN_PREFIX) {
            // Only count well-formed generation directories.
            if rest.bytes().all(|b| b.is_ascii_digit()) && !rest.is_empty() {
                if let Ok(id) = rest.parse::<u64>() {
                    max = max.max(id);
                }
            }
        }
    }
    Ok(max + 1)
}

/// Creates `gen-<id>/` with its `wal/` and `blobs/` subdirectories and writes
/// the `GENERATION` header. The caller then enrolls `HIGHWATER`, writes the base
/// snapshot, and publishes the first segment.
pub fn create_generation(
    fs: &Arc<dyn Fs>,
    sheaf: &Path,
    header: &GenerationHeader,
) -> Result<PathBuf, GenerationError> {
    let gen_dir = sheaf.join(format!("{GEN_PREFIX}{}", header.id));
    fs.create_dir_all(&gen_dir)?;
    fs.create_dir_all(&gen_dir.join("wal"))?;
    fs.create_dir_all(&gen_dir.join("blobs"))?;
    write_generation(fs, &gen_dir, header)?;
    // Make the generation's entry in `.sheaf/` durable before it is referenced.
    fs.sync_dir(sheaf)?;
    Ok(gen_dir)
}

/// Generation directories present under `sheaf` that CURRENT does not name.
/// Startup deletes a staged (incomplete) generation this way (§8.3: "A crash
/// before the switch leaves the old generation authoritative, and startup
/// deletes the staging directory"); old generations are otherwise retained
/// until Phase 3 GC/purge completion removes them.
pub fn non_current_generations(
    fs: &Arc<dyn Fs>,
    sheaf: &Path,
) -> Result<Vec<PathBuf>, GenerationError> {
    let current = current_name(fs, sheaf).ok();
    let mut out = Vec::new();
    for path in fs.read_dir(sheaf)? {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !name.starts_with(GEN_PREFIX) {
            continue;
        }
        if current.as_deref() == Some(name) {
            continue;
        }
        out.push(path);
    }
    out.sort();
    Ok(out)
}