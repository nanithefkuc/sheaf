//! Store format: the `.sheaf/FORMAT` file, v1 (legacy) detection, and the
//! store skeleton (design §6.1, §6.3, §11, §9 Phase 0).
//!
//! A v2 store root contains a `.sheaf/` directory with a `FORMAT` file whose
//! first line is the magic [`FORMAT_MAGIC`] and whose second line is the
//! `major.minor` format version (currently `1.0`). The magic never relies on a
//! number, because v1 stores recorded `format_version = 2` in `config.toml`.
//!
//! A directory is a *legacy* (v1) store when `.sheaf/` exists, has no
//! `FORMAT`, and has at least one v1 marker: a top-level `format_version` key
//! in `config.toml`, or a `store/` or `state/` directory.
//!
//! Every function here takes the *repository root* (the parent of `.sheaf/`),
//! except [`read_format`], which takes the `.sheaf/` directory itself.

use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::fs::{Fs, PublishMode, RealFs, publish_file};
use crate::profile::{PROFILE_FILE, StoreProfile};

/// Name of the store directory under the repository root.
pub const SHEAF_DIR: &str = ".sheaf";
/// Name used by `sheaf init --archive-legacy` for the archived v1 store.
pub const LEGACY_DIR: &str = ".sheaf-v1";
/// The `FORMAT` file name inside `.sheaf/`.
pub const FORMAT_FILE: &str = "FORMAT";
/// First line of `FORMAT`; identifies v2 stores without a version number.
pub const FORMAT_MAGIC: &str = "sheaf-v2-store";
/// Major format version for implicit-POSIX stores (existing Linux v2 stores).
pub const FORMAT_MAJOR: u16 = 1;
/// Major format version for profile-aware stores (`.sheaf/PROFILE` required).
pub const FORMAT_MAJOR_PROFILED: u16 = 2;
/// Minor format version this build writes.
pub const FORMAT_MINOR: u16 = 0;
/// Top-level directories created by [`init_store`] inside `.sheaf/` (§6.3).
///
/// The WAL and blobs live under each generation (`gen-<n>/wal`, `gen-<n>/blobs`),
/// created by [`crate::generation::create_generation`]; these are the
/// generation-independent directories.
pub const SKELETON_DIRS: [&str; 6] = [
    "derived",
    "views",
    "volatile",
    "volatile/ring",
    "run",
    "ingress",
];

/// A `major.minor` format version.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FormatVersion {
    pub major: u16,
    pub minor: u16,
}

impl FormatVersion {
    pub const CURRENT: FormatVersion = FormatVersion {
        major: FORMAT_MAJOR,
        minor: FORMAT_MINOR,
    };

    /// True for any major version this build understands. Minor versions are
    /// additive (§6.1); higher minors are readable, and migration is explicit.
    pub fn is_supported(self) -> bool {
        self.major == FORMAT_MAJOR || self.major == FORMAT_MAJOR_PROFILED
    }
}

/// Validated `FORMAT` version and immutable store profile returned when opening a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpenFormat {
    pub version: FormatVersion,
    pub profile: StoreProfile,
}

impl fmt::Display for FormatVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

/// Result of probing a repository root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreProbe {
    /// No `.sheaf/` directory.
    Absent,
    /// A `FORMAT` file with a valid magic and version.
    V2 { major: u16, minor: u16 },
    /// A v1 store: `.sheaf/` without `FORMAT` and with v1 markers (§11).
    Legacy,
    /// `.sheaf/` exists but is neither a v2 store nor a recognizable v1 store.
    Unrecognized { reason: String },
}

impl StoreProbe {
    pub fn version(&self) -> Option<FormatVersion> {
        match self {
            StoreProbe::V2 { major, minor } => Some(FormatVersion {
                major: *major,
                minor: *minor,
            }),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FormatError {
    #[error("store format i/o: {0}")]
    Io(#[from] io::Error),
    #[error("legacy v1 store at {path}; archive it first with `sheaf init --archive-legacy`")]
    Legacy { path: PathBuf },
    #[error("a store already exists at {path}")]
    AlreadyExists { path: PathBuf },
    #[error("no sheaf store at {path}")]
    StoreMissing { path: PathBuf },
    #[error("unrecognized store at {path}: {reason}")]
    Unrecognized { path: PathBuf, reason: String },
    #[error("invalid FORMAT file {path}: {reason}")]
    InvalidFormat { path: PathBuf, reason: String },
    #[error(
        "store format {major}.{minor} at {path} is unsupported; this build supports major {supported}"
    )]
    UnsupportedMajor {
        path: PathBuf,
        major: u16,
        minor: u16,
        supported: u16,
    },
    #[error("cannot archive legacy store at {path}: {reason}")]
    NotLegacy { path: PathBuf, reason: String },
    #[error("legacy archive target already exists: {0}")]
    ArchiveTargetExists(PathBuf),
    #[error("invalid store profile {path}: {reason}")]
    InvalidProfile { path: PathBuf, reason: String },
    #[error(
        "store at {path} targets platform {store_platform}, incompatible with host platform {host_platform}"
    )]
    IncompatiblePlatform {
        path: PathBuf,
        store_platform: String,
        host_platform: String,
    },
}

/// Probes `root` for a sheaf store without modifying anything.
pub fn probe(root: &Path) -> Result<StoreProbe, FormatError> {
    let sheaf = root.join(SHEAF_DIR);
    match fs::symlink_metadata(&sheaf) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(StoreProbe::Absent),
        Err(err) => return Err(err.into()),
        Ok(meta) if !meta.is_dir() => {
            return Ok(StoreProbe::Unrecognized {
                reason: format!("{SHEAF_DIR} exists but is not a directory"),
            });
        }
        Ok(_) => {}
    }

    let format_path = sheaf.join(FORMAT_FILE);
    match read_format_bytes(&format_path) {
        Ok(Some(version)) => {
            return Ok(StoreProbe::V2 {
                major: version.major,
                minor: version.minor,
            });
        }
        Ok(None) => {}
        Err(FormatError::InvalidFormat { reason, .. }) => {
            return Ok(StoreProbe::Unrecognized { reason });
        }
        Err(err) => return Err(err),
    }

    if is_legacy(&sheaf)? {
        Ok(StoreProbe::Legacy)
    } else {
        Ok(StoreProbe::Unrecognized {
            reason: "no FORMAT file and no v1 store markers".to_owned(),
        })
    }
}

/// Reads and validates the `FORMAT` file inside the given `.sheaf/` directory.
pub fn read_format(sheaf_dir: &Path) -> Result<FormatVersion, FormatError> {
    let path = sheaf_dir.join(FORMAT_FILE);
    read_format_bytes(&path)?.ok_or_else(|| FormatError::InvalidFormat {
        path: path.clone(),
        reason: "file is missing".to_owned(),
    })
}

/// Probes `root` and validates both `FORMAT` and (for major >= 2) `.sheaf/PROFILE`,
/// failing closed on missing/invalid profiles or incompatible host platforms.
pub fn open_format_fs(fs: &dyn Fs, root: &Path) -> Result<OpenFormat, FormatError> {
    let sheaf = root.join(SHEAF_DIR);
    let format_path = sheaf.join(FORMAT_FILE);
    let bytes = match fs.read(&format_path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return match fs.metadata(&sheaf) {
                Ok(meta) if meta.is_dir => {
                    if is_legacy_fs(fs, &sheaf)? {
                        Err(FormatError::Legacy { path: sheaf })
                    } else {
                        Err(FormatError::Unrecognized {
                            path: sheaf,
                            reason: "no FORMAT file".to_owned(),
                        })
                    }
                }
                Ok(_) => Err(FormatError::Unrecognized {
                    path: sheaf,
                    reason: format!("{SHEAF_DIR} exists but is not a directory"),
                }),
                Err(inner) if inner.kind() == io::ErrorKind::NotFound => {
                    Err(FormatError::StoreMissing { path: sheaf })
                }
                Err(inner) => Err(inner.into()),
            };
        }
        Err(err) => return Err(err.into()),
    };

    let version = parse_format_bytes(&format_path, &bytes)?;
    let profile = match version.major {
        FORMAT_MAJOR => StoreProfile::posix_v1(),
        FORMAT_MAJOR_PROFILED => {
            let profile_path = sheaf.join(PROFILE_FILE);
            let profile_bytes = match fs.read(&profile_path) {
                Ok(b) => b,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    return Err(FormatError::InvalidProfile {
                        path: profile_path,
                        reason: "PROFILE file is required for format major 2".to_owned(),
                    });
                }
                Err(err) => return Err(err.into()),
            };
            StoreProfile::from_toml_bytes(&profile_bytes).map_err(|reason| {
                FormatError::InvalidProfile {
                    path: profile_path,
                    reason,
                }
            })?
        }
        _ => {
            return Err(FormatError::UnsupportedMajor {
                path: sheaf,
                major: version.major,
                minor: version.minor,
                supported: FORMAT_MAJOR_PROFILED,
            });
        }
    };

    if !profile.is_host_compatible() {
        return Err(FormatError::IncompatiblePlatform {
            path: sheaf,
            store_platform: profile.platform.as_str().to_owned(),
            host_platform: StoreProfile::host_name().to_owned(),
        });
    }

    Ok(OpenFormat { version, profile })
}

/// Convenience wrapper over [`open_format_fs`] using [`RealFs`].
pub fn open_format(root: &Path) -> Result<OpenFormat, FormatError> {
    open_format_fs(&RealFs, root)
}

/// Probes `root` and refuses anything that is not a supported, host-compatible v2 store.
pub fn require_v2(root: &Path) -> Result<FormatVersion, FormatError> {
    open_format(root).map(|open| open.version)
}

/// Creates the v2 store skeleton under `root`, including `.sheaf/FORMAT`.
///
/// Refuses any pre-existing `.sheaf/` directory: legacy stores are refused
/// with an error naming `--archive-legacy`, supported v2 stores with
/// [`FormatError::AlreadyExists`], and unknown major versions with
/// [`FormatError::UnsupportedMajor`].
///
/// Returns the `.sheaf/` path. The `FORMAT` file is installed last, via
/// temporary file + rename, and the directory tree is fsynced.
pub fn init_store(root: &Path) -> Result<PathBuf, FormatError> {
    let sheaf = root.join(SHEAF_DIR);
    match probe(root)? {
        StoreProbe::Absent => {}
        StoreProbe::Legacy => return Err(FormatError::Legacy { path: sheaf }),
        StoreProbe::V2 { major, minor } => {
            let version = FormatVersion { major, minor };
            if !version.is_supported() {
                return Err(FormatError::UnsupportedMajor {
                    path: sheaf,
                    major,
                    minor,
                    supported: FORMAT_MAJOR_PROFILED,
                });
            }
            return Err(FormatError::AlreadyExists { path: sheaf });
        }
        StoreProbe::Unrecognized { reason } => {
            return Err(FormatError::Unrecognized {
                path: sheaf,
                reason,
            });
        }
    }

    // The generation-aware skeleton (FORMAT, STORE_ID, ACTORS, generation 1
    // with its WAL/blobs/HIGHWATER, and CURRENT) is built through the `Fs`
    // trait so the real-path and virtual-Fs paths share one implementation.
    let fs: Arc<dyn Fs> = Arc::new(RealFs);
    crate::store::init_skeleton(&fs, root).map_err(|err| match err {
        crate::store::StoreError::Format(err) => err,
        crate::store::StoreError::Io(err) => FormatError::Io(err),
        other => FormatError::InvalidFormat {
            path: sheaf,
            reason: other.to_string(),
        },
    })
}

/// Renames a legacy v1 `.sheaf/` to `.sheaf-v1/` (`sheaf init --archive-legacy`).
///
/// Refuses when the store is not Legacy or when `.sheaf-v1/` already exists.
/// Returns the archive path.
pub fn archive_legacy(root: &Path) -> Result<PathBuf, FormatError> {
    let sheaf = root.join(SHEAF_DIR);
    match probe(root)? {
        StoreProbe::Legacy => {}
        StoreProbe::Absent => {
            return Err(FormatError::NotLegacy {
                path: sheaf,
                reason: "no store exists".to_owned(),
            });
        }
        StoreProbe::V2 { major, minor } => {
            return Err(FormatError::NotLegacy {
                path: sheaf,
                reason: format!("already a v2 store (format {major}.{minor})"),
            });
        }
        StoreProbe::Unrecognized { reason } => {
            return Err(FormatError::NotLegacy {
                path: sheaf,
                reason,
            });
        }
    }

    let target = root.join(LEGACY_DIR);
    match fs::symlink_metadata(&target) {
        Ok(_) => return Err(FormatError::ArchiveTargetExists(target)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    publish_file(&RealFs, &sheaf, &target, PublishMode::NoReplace)?;
    Ok(target)
}

/// Returns `Some(version)` if `path` exists and is a valid `FORMAT` file,
/// `None` if it does not exist.
fn read_format_bytes(path: &Path) -> Result<Option<FormatVersion>, FormatError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    parse_format_bytes(path, &bytes).map(Some)
}

fn parse_format_bytes(path: &Path, bytes: &[u8]) -> Result<FormatVersion, FormatError> {
    let invalid = |reason: &str| FormatError::InvalidFormat {
        path: path.to_path_buf(),
        reason: reason.to_owned(),
    };
    let text = std::str::from_utf8(bytes).map_err(|_| invalid("not valid UTF-8"))?;
    let mut lines = text.lines();
    let magic = lines.next().unwrap_or("");
    if magic != FORMAT_MAGIC {
        return Err(invalid("first line is not the sheaf-v2-store magic"));
    }
    let version_line = lines
        .next()
        .ok_or_else(|| invalid("missing version line"))?;
    let version = parse_version(version_line).map_err(invalid)?;
    if lines.any(|line| !line.trim().is_empty()) {
        return Err(invalid("unexpected content after the version line"));
    }
    Ok(version)
}

fn parse_version(line: &str) -> Result<FormatVersion, &'static str> {
    let (major, minor) = line.split_once('.').ok_or("version is not major.minor")?;
    if minor.contains('.') {
        return Err("version is not major.minor");
    }
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if !digits(major) || !digits(minor) {
        return Err("version components are not unsigned decimal");
    }
    let major = major
        .parse::<u16>()
        .map_err(|_| "major version is not a u16")?;
    let minor = minor
        .parse::<u16>()
        .map_err(|_| "minor version is not a u16")?;
    Ok(FormatVersion { major, minor })
}

fn is_legacy(sheaf: &Path) -> Result<bool, FormatError> {
    is_legacy_fs(&RealFs, sheaf)
}

fn is_legacy_fs(fs: &dyn Fs, sheaf: &Path) -> Result<bool, FormatError> {
    let config = sheaf.join("config.toml");
    if let Ok(bytes) = fs.read(&config) {
        if let Ok(text) = std::str::from_utf8(&bytes) {
            if config_has_top_level_format_version(text) {
                return Ok(true);
            }
        }
    }
    for dir in ["store", "state"] {
        match fs.metadata(&sheaf.join(dir)) {
            Ok(meta) if meta.is_dir => return Ok(true),
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok(false)
}

/// True if `text` has an unqualified `format_version` key before the first
/// TOML table header.
///
/// This is a focused scanner, not a full TOML parser: v1 generated stores put
/// `format_version = 2` on a top-level line. Comments are ignored, quoted keys
/// are accepted, and keys inside `[tables]` do not count.
fn config_has_top_level_format_version(text: &str) -> bool {
    for raw in text.lines() {
        let line = strip_toml_comment(raw).trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') {
            // Any table header ends the top-level key namespace.
            return false;
        }
        let Some((key, _)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key == "format_version" || key == "\"format_version\"" || key == "'format_version'" {
            return true;
        }
    }
    false
}

fn strip_toml_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut basic = false;
    let mut literal = false;
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if basic {
            if byte == b'\\' {
                index += 2;
                continue;
            }
            if byte == b'"' {
                basic = false;
            }
        } else if literal {
            if byte == b'\'' {
                literal = false;
            }
        } else {
            match byte {
                b'"' => basic = true,
                b'\'' => literal = true,
                b'#' => return &line[..index],
                _ => {}
            }
        }
        index += 1;
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The real v1 layout (§11): `config.toml` with `format_version = 2`,
    /// plus `lock`, `scratch/`, `state/`, `store/`.
    fn make_v1(root: &Path) {
        let sheaf = root.join(".sheaf");
        fs::create_dir_all(sheaf.join("store/journal")).unwrap();
        fs::create_dir_all(sheaf.join("state/cache")).unwrap();
        fs::create_dir_all(sheaf.join("scratch")).unwrap();
        fs::write(
            sheaf.join("config.toml"),
            "format_version = 2\n\n[store]\nmax_segment_bytes = 67108864\n",
        )
        .unwrap();
        fs::write(sheaf.join("lock"), b"").unwrap();
    }

    fn make_v2(root: &Path) -> PathBuf {
        init_store(root).unwrap()
    }

    #[test]
    fn probe_absent_and_empty() {
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(probe(tmp.path()).unwrap(), StoreProbe::Absent);
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        assert!(matches!(
            probe(tmp.path()).unwrap(),
            StoreProbe::Unrecognized { .. }
        ));
        fs::remove_dir_all(tmp.path().join(".sheaf")).unwrap();
        fs::write(tmp.path().join(".sheaf"), b"not a dir").unwrap();
        assert!(matches!(
            probe(tmp.path()).unwrap(),
            StoreProbe::Unrecognized { .. }
        ));
    }

    #[test]
    fn probe_propagates_io_errors() {
        #[cfg(unix)]
        {
            let tmp = tempfile::tempdir().unwrap();
            let file = tmp.path().join("not-a-dir");
            fs::write(&file, b"x").unwrap();
            assert!(matches!(probe(&file), Err(FormatError::Io(_))));
        }

        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf/FORMAT")).unwrap();
        assert!(matches!(probe(tmp.path()), Err(FormatError::Io(_))));
    }

    #[test]
    fn init_creates_skeleton_and_probes_v2() {
        let tmp = tempfile::tempdir().unwrap();
        let sheaf = init_store(tmp.path()).unwrap();
        #[cfg(unix)]
        let expected_version = FormatVersion { major: 1, minor: 0 };
        #[cfg(windows)]
        let expected_version = FormatVersion { major: 2, minor: 0 };

        assert_eq!(
            probe(tmp.path()).unwrap(),
            StoreProbe::V2 {
                major: expected_version.major,
                minor: expected_version.minor,
            }
        );
        assert_eq!(read_format(&sheaf).unwrap(), expected_version);
        assert_eq!(
            fs::read_to_string(sheaf.join("FORMAT")).unwrap(),
            format!("sheaf-v2-store\n{}.{}\n", expected_version.major, expected_version.minor)
        );
        #[cfg(windows)]
        {
            let profile_bytes = fs::read(sheaf.join(crate::profile::PROFILE_FILE)).unwrap();
            let profile = crate::profile::StoreProfile::from_toml_bytes(&profile_bytes).unwrap();
            assert_eq!(profile, crate::profile::StoreProfile::windows_ntfs_v1());
        }
        for dir in ["derived", "views", "volatile/ring", "run", "ingress"] {
            assert!(sheaf.join(dir).is_dir(), "{dir} missing");
        }
        // The WAL and blobs live under the authoritative generation (§6.3),
        // selected by `.sheaf/CURRENT`; there is no top-level `.sheaf/wal`.
        assert!(sheaf.join("CURRENT").is_file(), "CURRENT missing");
        let gen1 = sheaf.join("gen-1");
        assert!(gen1.join("wal").is_dir(), "gen-1/wal missing");
        assert!(gen1.join("blobs").is_dir(), "gen-1/blobs missing");
        assert_eq!(require_v2(tmp.path()).unwrap(), expected_version);
    }

    #[test]
    fn init_refuses_existing_v2() {
        let tmp = tempfile::tempdir().unwrap();
        make_v2(tmp.path());
        let err = init_store(tmp.path()).unwrap_err();
        assert!(matches!(err, FormatError::AlreadyExists { .. }));
        assert!(err.to_string().contains("already exists"));
    }

    #[test]
    fn init_refuses_legacy_and_names_flag() {
        let tmp = tempfile::tempdir().unwrap();
        make_v1(tmp.path());
        assert_eq!(probe(tmp.path()).unwrap(), StoreProbe::Legacy);
        let err = init_store(tmp.path()).unwrap_err();
        assert!(matches!(err, FormatError::Legacy { .. }));
        assert!(err.to_string().contains("--archive-legacy"), "{err}");
        assert!(tmp.path().join(".sheaf/store").is_dir());
    }

    #[test]
    fn init_refuses_unrecognized() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        let err = init_store(tmp.path()).unwrap_err();
        assert!(matches!(err, FormatError::Unrecognized { .. }));
    }

    #[test]
    fn init_refuses_unknown_major() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        fs::write(tmp.path().join(".sheaf/FORMAT"), "sheaf-v2-store\n99.0\n").unwrap();
        assert_eq!(
            probe(tmp.path()).unwrap(),
            StoreProbe::V2 { major: 99, minor: 0 }
        );
        let err = init_store(tmp.path()).unwrap_err();
        assert!(matches!(
            err,
            FormatError::UnsupportedMajor { major: 99, .. }
        ));
        assert!(matches!(
            require_v2(tmp.path()).unwrap_err(),
            FormatError::UnsupportedMajor { major: 99, .. }
        ));
    }

    #[test]
    fn format_major_2_requires_valid_host_compatible_profile() {
        let tmp = tempfile::tempdir().unwrap();
        let sheaf = tmp.path().join(".sheaf");
        fs::create_dir_all(&sheaf).unwrap();
        fs::write(sheaf.join("FORMAT"), "sheaf-v2-store\n2.0\n").unwrap();

        // Missing PROFILE is rejected explicitly.
        assert!(matches!(
            open_format(tmp.path()).unwrap_err(),
            FormatError::InvalidProfile { .. }
        ));

        // Malformed / unknown field PROFILE is rejected explicitly.
        fs::write(sheaf.join("PROFILE"), "bogus = 1\n").unwrap();
        assert!(matches!(
            open_format(tmp.path()).unwrap_err(),
            FormatError::InvalidProfile { .. }
        ));

        // Opposite-platform PROFILE is rejected with IncompatiblePlatform.
        #[cfg(unix)]
        let foreign = StoreProfile::windows_ntfs_v1();
        #[cfg(windows)]
        let foreign = StoreProfile::posix_v1();
        fs::write(sheaf.join("PROFILE"), foreign.to_toml()).unwrap();
        assert!(matches!(
            open_format(tmp.path()).unwrap_err(),
            FormatError::IncompatiblePlatform { .. }
        ));

        // Host-matching PROFILE opens cleanly.
        let host = StoreProfile::host_default();
        fs::write(sheaf.join("PROFILE"), host.to_toml()).unwrap();
        let opened = open_format(tmp.path()).unwrap();
        assert_eq!(opened.version, FormatVersion { major: 2, minor: 0 });
        assert_eq!(opened.profile, host);
    }

    #[test]
    fn require_v2_refusals() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(matches!(
            require_v2(tmp.path()).unwrap_err(),
            FormatError::StoreMissing { .. }
        ));
        make_v1(tmp.path());
        assert!(matches!(
            require_v2(tmp.path()).unwrap_err(),
            FormatError::Legacy { .. }
        ));
        let other = tempfile::tempdir().unwrap();
        fs::create_dir_all(other.path().join(".sheaf")).unwrap();
        assert!(matches!(
            require_v2(other.path()).unwrap_err(),
            FormatError::Unrecognized { .. }
        ));
    }

    #[test]
    fn higher_minor_is_supported() {
        let tmp = tempfile::tempdir().unwrap();
        let sheaf = tmp.path().join(".sheaf");
        fs::create_dir_all(&sheaf).unwrap();
        #[cfg(unix)]
        {
            fs::write(sheaf.join("FORMAT"), "sheaf-v2-store\n1.7\n").unwrap();
            assert_eq!(
                require_v2(tmp.path()).unwrap(),
                FormatVersion { major: 1, minor: 7 }
            );
        }
        #[cfg(windows)]
        {
            fs::write(sheaf.join("FORMAT"), "sheaf-v2-store\n2.7\n").unwrap();
            fs::write(
                sheaf.join(crate::profile::PROFILE_FILE),
                crate::profile::StoreProfile::windows_ntfs_v1().to_toml(),
            )
            .unwrap();
            assert_eq!(
                require_v2(tmp.path()).unwrap(),
                FormatVersion { major: 2, minor: 7 }
            );
        }
    }

    #[test]
    fn legacy_marker_by_config_key_alone() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        fs::write(
            tmp.path().join(".sheaf/config.toml"),
            "format_version = 2\n",
        )
        .unwrap();
        assert_eq!(probe(tmp.path()).unwrap(), StoreProbe::Legacy);
    }

    #[test]
    fn legacy_marker_by_directory_alone() {
        for marker in ["store", "state"] {
            let tmp = tempfile::tempdir().unwrap();
            fs::create_dir_all(tmp.path().join(".sheaf").join(marker)).unwrap();
            assert_eq!(probe(tmp.path()).unwrap(), StoreProbe::Legacy, "{marker}");
        }
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        fs::write(tmp.path().join(".sheaf/store"), b"file, not dir").unwrap();
        assert!(matches!(
            probe(tmp.path()).unwrap(),
            StoreProbe::Unrecognized { .. }
        ));
    }

    #[test]
    fn format_version_inside_table_is_not_legacy() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        fs::write(
            tmp.path().join(".sheaf/config.toml"),
            "[store]\nformat_version = 2\n",
        )
        .unwrap();
        assert!(matches!(
            probe(tmp.path()).unwrap(),
            StoreProbe::Unrecognized { .. }
        ));
    }

    #[test]
    fn archiving_legacy_moves_it() {
        let tmp = tempfile::tempdir().unwrap();
        make_v1(tmp.path());
        let archived = archive_legacy(tmp.path()).unwrap();
        assert_eq!(archived, tmp.path().join(".sheaf-v1"));
        assert!(!tmp.path().join(".sheaf").exists());
        assert!(archived.join("config.toml").is_file());
        assert_eq!(probe(tmp.path()).unwrap(), StoreProbe::Absent);
        // Now init succeeds.
        init_store(tmp.path()).unwrap();
    }

    #[test]
    fn archive_refuses_non_legacy_and_existing_target() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(matches!(
            archive_legacy(tmp.path()).unwrap_err(),
            FormatError::NotLegacy { .. }
        ));
        make_v2(tmp.path());
        assert!(matches!(
            archive_legacy(tmp.path()).unwrap_err(),
            FormatError::NotLegacy { .. }
        ));

        let unrecognized = tempfile::tempdir().unwrap();
        fs::create_dir_all(unrecognized.path().join(".sheaf")).unwrap();
        assert!(matches!(
            archive_legacy(unrecognized.path()).unwrap_err(),
            FormatError::NotLegacy { .. }
        ));

        let legacy = tempfile::tempdir().unwrap();
        make_v1(legacy.path());
        fs::create_dir_all(legacy.path().join(".sheaf-v1")).unwrap();
        assert!(matches!(
            archive_legacy(legacy.path()).unwrap_err(),
            FormatError::ArchiveTargetExists(_)
        ));
        assert!(legacy.path().join(".sheaf/config.toml").is_file());
    }

    #[test]
    fn malformed_format_files_are_unrecognized() {
        let cases = [
            ("", "magic"),
            ("not-the-magic\n1.0\n", "magic"),
            ("sheaf-v2-store\n", "version"),
            ("sheaf-v2-store\n1\n", "major.minor"),
            ("sheaf-v2-store\n1.0.1\n", "major.minor"),
            ("sheaf-v2-store\nx.0\n", "decimal"),
            ("sheaf-v2-store\n+1.0\n", "decimal"),
            ("sheaf-v2-store\n1.0\nextra\n", "unexpected"),
            ("sheaf-v2-store\n99999.0\n", "u16"),
        ];
        for (contents, needle) in cases {
            let tmp = tempfile::tempdir().unwrap();
            fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
            fs::write(tmp.path().join(".sheaf/FORMAT"), contents).unwrap();
            match probe(tmp.path()).unwrap() {
                StoreProbe::Unrecognized { reason } => {
                    assert!(reason.contains(needle), "{contents:?}: {reason}")
                }
                other => panic!("{contents:?} -> {other:?}"),
            }
            assert!(matches!(
                read_format(&tmp.path().join(".sheaf")).unwrap_err(),
                FormatError::InvalidFormat { .. }
            ));
        }
    }

    #[test]
    fn non_utf8_format_is_unrecognized() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        fs::write(tmp.path().join(".sheaf/FORMAT"), [0xff, 0xfe, 0x00]).unwrap();
        match probe(tmp.path()).unwrap() {
            StoreProbe::Unrecognized { reason } => assert!(reason.contains("UTF-8")),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn format_tolerates_crlf_and_blank_trailing_lines() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join(".sheaf")).unwrap();
        fs::write(
            tmp.path().join(".sheaf/FORMAT"),
            "sheaf-v2-store\r\n1.0\r\n\r\n",
        )
        .unwrap();
        assert_eq!(
            probe(tmp.path()).unwrap(),
            StoreProbe::V2 { major: 1, minor: 0 }
        );
    }

    #[test]
    fn read_format_missing() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(matches!(
            read_format(tmp.path()).unwrap_err(),
            FormatError::InvalidFormat { .. }
        ));
    }

    #[test]
    fn config_scanner_rules() {
        assert!(config_has_top_level_format_version("format_version = 2\n"));
        assert!(config_has_top_level_format_version(
            "  \"format_version\"=2 # hi\n"
        ));
        assert!(config_has_top_level_format_version(
            "'format_version' = 2\n"
        ));
        assert!(!config_has_top_level_format_version(
            "# format_version = 2\n"
        ));
        assert!(!config_has_top_level_format_version(
            "other = 1\n[store]\nformat_version = 2\n"
        ));
        assert!(!config_has_top_level_format_version("url = \"x#y\"\n"));
        assert!(config_has_top_level_format_version(
            "url = \"x#y\"\nformat_version = 3\n"
        ));
        assert!(!config_has_top_level_format_version("format_version\n"));
        assert!(!config_has_top_level_format_version(
            "format_version.sub = 2\n"
        ));
        assert!(config_has_top_level_format_version(
            "format_version = \"2\"\n"
        ));
        assert!(!config_has_top_level_format_version("a = '\\'\n# c\n"));
    }

    #[test]
    fn strip_comment_cases() {
        assert_eq!(strip_toml_comment("a = 1 # c"), "a = 1 ");
        assert_eq!(strip_toml_comment("a = \"#\""), "a = \"#\"");
        assert_eq!(strip_toml_comment("a = '#' # c"), "a = '#' ");
        assert_eq!(strip_toml_comment("a = \"\\\\\" # c"), "a = \"\\\\\" ");
        assert_eq!(
            strip_toml_comment("a = \"\\\\\\\"#\" # c"),
            "a = \"\\\\\\\"#\" "
        );
        assert_eq!(strip_toml_comment("no comment"), "no comment");
    }

    #[test]
    fn version_display_and_support() {
        assert_eq!(FormatVersion { major: 1, minor: 3 }.to_string(), "1.3");
        assert!(FormatVersion { major: 1, minor: 9 }.is_supported());
        assert!(!FormatVersion { major: 0, minor: 9 }.is_supported());
        assert_eq!(StoreProbe::Absent.version(), None);
        assert_eq!(
            StoreProbe::V2 { major: 1, minor: 0 }.version(),
            Some(FormatVersion { major: 1, minor: 0 })
        );
    }
}
