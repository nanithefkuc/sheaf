//! `.sheaf/config.toml` (design §6.2).
//!
//! Only the durability-relevant settings are modelled here: the WAL write cap
//! and fsync policy (`[storage]`), zstd level, the materialization swap-back
//! budget (`[materialize]`), and the single capture knob the store planner
//! needs (`[capture].max_text_bytes`), and the path-reuse window (§3.7 rule
//! 3, `[identity].reuse_window_ms`).
//!
//! Defaults apply ONLY to a missing file or a missing key. A present but
//! malformed configuration is an explicit error — bad TOML, a non-UTF-8
//! file, or a known key with a malformed or out-of-range value is refused
//! rather than silently defaulted. Unrelated top-level sections are ignored;
//! within `[capture]` only `max_text_bytes` is modelled (the capture helper
//! validates the full section independently), so no Store→Capture dependency
//! exists.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sheaf_core::classify::ClassifyRules;

use crate::fs::Fs;
use crate::wal::{DEFAULT_MAX_BATCH_BYTES, WalOptions};

/// Failure loading `.sheaf/config.toml`: a missing file (or missing keys)
/// falls back to defaults; a present-but-malformed config is refused.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("config i/o: {0}")]
    Io(#[from] std::io::Error),
    #[error("config {path} is not UTF-8")]
    NotUtf8 { path: PathBuf },
    #[error("config {path}: {reason}")]
    Invalid { path: PathBuf, reason: String },
}

/// The parsed store configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct StoreConfig {
    #[serde(skip)]
    pub path: Option<PathBuf>,
    pub storage: StorageConfig,
    pub materialize: MaterializeConfig,
    pub capture: CaptureConfig,
    pub identity: IdentityConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageConfig {
    /// `"batch"` (group commit) or `"always"`.
    pub fsync: String,
    /// Group-commit interval in milliseconds (daemon concern; recorded here).
    pub batch_ms: u64,
    /// A valid zstd level; negative levels are valid and passed through
    /// unchanged (no silent clamp).
    pub zstd_level: i32,
    /// The WAL write cap in uncompressed bytes (§6.1).
    pub max_batch_bytes: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        StorageConfig {
            fsync: "batch".to_owned(),
            batch_ms: 10,
            zstd_level: 3,
            max_batch_bytes: DEFAULT_MAX_BATCH_BYTES,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MaterializeConfig {
    /// The swap-back budget per step (§3.9, `materialize.max_exchanges`).
    /// Any non-negative value within `u32` is a meaningful policy (zero
    /// disables swap-back); out-of-range values are refused, never clamped.
    pub max_exchanges: u32,
}

impl Default for MaterializeConfig {
    fn default() -> Self {
        MaterializeConfig { max_exchanges: 3 }
    }
}

/// §3.7 identity rule 3: the path-reuse window. An unlink and create of the
/// same path within `reuse_window_ms` keeps the FileId. `0` disables reuse.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IdentityConfig {
    /// The path-reuse window in milliseconds (§3.7 rule 3).
    pub reuse_window_ms: u64,
}

impl Default for IdentityConfig {
    fn default() -> Self {
        IdentityConfig { reuse_window_ms: 2000 }
    }
}

/// The store's view of the capture section: only the classification size
/// bound the store planner needs. The capture helper independently parses
/// and validates the full `[capture]` section; its other fields are ignored
/// here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CaptureConfig {
    /// Oversize-text bound for [`ClassifyRules::max_text_bytes`] (§3.2).
    pub max_text_bytes: u64,
}

impl Default for CaptureConfig {
    fn default() -> Self {
        CaptureConfig {
            max_text_bytes: 2 * 1024 * 1024,
        }
    }
}

impl StoreConfig {
    /// Reads `.sheaf/config.toml` through `fs`.
    ///
    /// Defaults apply ONLY to a missing file or a missing key. A present but
    /// malformed config is an explicit [`ConfigError`]: bad TOML, a
    /// non-UTF-8 file, or a known key with a malformed or out-of-range value
    /// is refused. Unrelated top-level sections are ignored; within the
    /// store-owned `[storage]`, `[materialize]`, and `[identity]` sections an unknown key is
    /// malformed, while `[capture]` tolerates fields the capture helper owns.
    pub fn load(fs: &dyn Fs, sheaf: &Path) -> Result<StoreConfig, ConfigError> {
        let path = sheaf.join("config.toml");
        let bytes = match fs.read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(StoreConfig {
                    path: Some(path),
                    ..StoreConfig::default()
                });
            }
            Err(err) => return Err(err.into()),
        };
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| ConfigError::NotUtf8 { path: path.clone() })?;
        let table: toml::Table = text.parse().map_err(|err| ConfigError::Invalid {
            path: path.clone(),
            reason: format!("malformed TOML: {err}"),
        })?;

        let mut config = StoreConfig {
            path: Some(path.clone()),
            ..StoreConfig::default()
        };
        if let Some(section) = table.get("storage") {
            let section = as_table(&path, "storage", section)?;
            config.storage.fsync = fsync_field(&path, section)?;
            config.storage.batch_ms =
                unsigned_field(&path, "storage", "batch_ms", section, config.storage.batch_ms, u64::MAX)?;
            config.storage.zstd_level = bounded_signed_field(
                &path,
                "storage",
                "zstd_level",
                section,
                config.storage.zstd_level,
                i32::MIN,
                i32::MAX,
            )?;
            config.storage.max_batch_bytes = unsigned_field(
                &path,
                "storage",
                "max_batch_bytes",
                section,
                config.storage.max_batch_bytes,
                u64::MAX,
            )?;
            reject_unknown_keys(
                &path,
                "storage",
                section,
                &["fsync", "batch_ms", "zstd_level", "max_batch_bytes"],
            )?;
        }
        if let Some(section) = table.get("materialize") {
            let section = as_table(&path, "materialize", section)?;
            config.materialize.max_exchanges = unsigned_field(
                &path,
                "materialize",
                "max_exchanges",
                section,
                u64::from(config.materialize.max_exchanges),
                u32::MAX as u64,
            )? as u32;
            reject_unknown_keys(&path, "materialize", section, &["max_exchanges"])?;
        }
        if let Some(section) = table.get("capture") {
            let section = as_table(&path, "capture", section)?;
            // Only the planner's size bound is modelled; the other `[capture]`
            // fields belong to the capture helper, which validates them.
            if let Some(value) = section.get("max_text_bytes") {
                config.capture.max_text_bytes =
                    unsigned_value(&path, "capture", "max_text_bytes", value, u64::MAX)?;
            }
        }
        if let Some(section) = table.get("identity") {
            let section = as_table(&path, "identity", section)?;
            config.identity.reuse_window_ms = unsigned_field(
                &path,
                "identity",
                "reuse_window_ms",
                section,
                config.identity.reuse_window_ms,
                u64::MAX,
            )?;
            reject_unknown_keys(&path, "identity", section, &["reuse_window_ms"])?;
        }
        Ok(config)
    }

    /// The WAL options this configuration implies.
    pub fn wal_options(&self) -> WalOptions {
        WalOptions {
            max_segment_bytes: crate::wal::DEFAULT_MAX_SEGMENT_BYTES,
            compression: crate::wal::Compression::Threshold(256),
            zstd_level: self.storage.zstd_level,
            fsync: if self.storage.fsync == "always" {
                crate::wal::FsyncPolicy::Always
            } else {
                crate::wal::FsyncPolicy::Batch
            },
            max_batch_bytes: self.storage.max_batch_bytes,
        }
    }

    /// The classification rules the store planner uses: the configured
    /// `[capture].max_text_bytes` bound over the default pattern rules (§3.2).
    pub fn classify_rules(&self) -> ClassifyRules {
        ClassifyRules {
            max_text_bytes: self.capture.max_text_bytes,
            ..ClassifyRules::default()
        }
    }
}

fn as_table<'a>(path: &Path, section: &str, value: &'a toml::Value) -> Result<&'a toml::Table, ConfigError> {
    value.as_table().ok_or_else(|| ConfigError::Invalid {
        path: path.to_owned(),
        reason: format!("[{section}] is not a table"),
    })
}

/// A known key's value as a non-negative integer within `[0, max]`. A missing
/// key keeps `default`; a malformed or out-of-range value is refused (no
/// wrapping, no silent clamp).
fn unsigned_field(
    path: &Path,
    section: &str,
    key: &str,
    table: &toml::Table,
    default: u64,
    max: u64,
) -> Result<u64, ConfigError> {
    let Some(value) = table.get(key) else {
        return Ok(default);
    };
    unsigned_value(path, section, key, value, max)
}

fn unsigned_value(
    path: &Path,
    section: &str,
    key: &str,
    value: &toml::Value,
    max: u64,
) -> Result<u64, ConfigError> {
    let integer = value
        .as_integer()
        .ok_or_else(|| invalid(path, section, key, "expected an integer"))?;
    if integer < 0 {
        return Err(invalid(path, section, key, "negative values are not allowed"));
    }
    let unsigned = u64::try_from(integer)
        .map_err(|_| invalid(path, section, key, "value is out of range"))?;
    if unsigned > max {
        return Err(invalid(
            path,
            section,
            key,
            format!("value {unsigned} exceeds the maximum of {max}"),
        ));
    }
    Ok(unsigned)
}

/// A known key's value as an integer within `[min, max]`, checked for the
/// target type's bounds (no wrapping). Negative values are valid wherever the
/// range allows (zstd levels).
fn bounded_signed_field(
    path: &Path,
    section: &str,
    key: &str,
    table: &toml::Table,
    default: i32,
    min: i32,
    max: i32,
) -> Result<i32, ConfigError> {
    let Some(value) = table.get(key) else {
        return Ok(default);
    };
    let integer = value
        .as_integer()
        .ok_or_else(|| invalid(path, section, key, "expected an integer"))?;
    let bounded = i32::try_from(integer).map_err(|_| {
        invalid(
            path,
            section,
            key,
            format!("value {integer} is out of the i32 range"),
        )
    })?;
    if bounded < min || bounded > max {
        return Err(invalid(
            path,
            section,
            key,
            format!("value {bounded} is out of the allowed range [{min}, {max}]"),
        ));
    }
    Ok(bounded)
}

fn fsync_field(path: &Path, table: &toml::Table) -> Result<String, ConfigError> {
    let Some(value) = table.get("fsync") else {
        return Ok("batch".to_owned());
    };
    let text = value
        .as_str()
        .ok_or_else(|| invalid(path, "storage", "fsync", "expected a string"))?;
    match text {
        "batch" | "always" => Ok(text.to_owned()),
        other => Err(invalid(
            path,
            "storage",
            "fsync",
            format!("unknown fsync policy {other:?}; expected \"batch\" or \"always\""),
        )),
    }
}

/// A store-owned section admits only its known keys; anything else is
/// malformed configuration, not an unrelated section.
fn reject_unknown_keys(
    path: &Path,
    section: &str,
    table: &toml::Table,
    known: &[&str],
) -> Result<(), ConfigError> {
    for key in table.keys() {
        if !known.contains(&key.as_str()) {
            return Err(invalid(
                path,
                section,
                key,
                "unknown key in a store-owned section",
            ));
        }
    }
    Ok(())
}

fn invalid(
    path: &Path,
    section: &str,
    key: &str,
    reason: impl Into<String>,
) -> ConfigError {
    ConfigError::Invalid {
        path: path.to_owned(),
        reason: format!("[{section}].{key}: {}", reason.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::FaultFs;
    use std::sync::Arc;

    fn load_with(contents: Option<&str>) -> Result<StoreConfig, ConfigError> {
        let fs = Arc::new(FaultFs::new());
        let sheaf = std::path::Path::new("/repo/.sheaf");
        fs.create_dir_all(sheaf).expect("the .sheaf directory");
        if let Some(contents) = contents {
            fs.write(&sheaf.join("config.toml"), contents.as_bytes())
                .expect("the config write");
        }
        StoreConfig::load(&*fs, sheaf)
    }

    #[test]
    fn missing_file_and_missing_keys_default() {
        let config = load_with(None).expect("a missing file defaults");
        assert_eq!(config.storage, StorageConfig::default());
        assert_eq!(config.materialize, MaterializeConfig::default());
        assert_eq!(config.capture, CaptureConfig::default());

        let config = load_with(Some("[storage]\nfsync = \"always\"\n")).expect("partial section");
        assert_eq!(config.storage.fsync, "always");
        assert_eq!(config.storage.batch_ms, 10);
        assert_eq!(config.storage.zstd_level, 3);
        assert_eq!(config.storage.max_batch_bytes, DEFAULT_MAX_BATCH_BYTES);
    }

    #[test]
    fn valid_config_parses_including_negative_zstd() {
        let config = load_with(
            Some(
                r#"
[storage]
fsync = "always"
batch_ms = 25
zstd_level = -5
max_batch_bytes = 4096

[materialize]
max_exchanges = 0

[capture]
max_text_bytes = 4194304
"#,
            ),
        )
        .expect("a valid config loads");
        assert_eq!(config.storage.fsync, "always");
        assert_eq!(config.storage.batch_ms, 25);
        assert_eq!(config.storage.zstd_level, -5);
        assert_eq!(config.storage.max_batch_bytes, 4096);
        assert_eq!(config.materialize.max_exchanges, 0);
        assert_eq!(config.capture.max_text_bytes, 4194304);
        assert_eq!(config.classify_rules().max_text_bytes, 4194304);
        assert_eq!(config.wal_options().zstd_level, -5);
    }

    #[test]
    fn unrelated_sections_are_ignored_but_capture_fields_are_not_modelled() {
        let config = load_with(
            Some(
                r#"
[capture]
settle_ms = 50
max_text_bytes = 1024

[retention]
horizon = 3
"#,
            ),
        )
        .expect("unrelated sections are ignored");
        assert_eq!(config.capture.max_text_bytes, 1024);
    }

    #[test]
    fn malformed_toml_is_refused() {
        let err = load_with(Some("this is not = toml =")).unwrap_err();
        match &err {
            ConfigError::Invalid { reason, .. } => {
                assert!(reason.contains("malformed TOML"), "{reason}");
            }
            other => panic!("expected malformed TOML refusal, got {other:?}"),
        }
    }

    #[test]
    fn non_utf8_config_is_refused() {
        let fs = Arc::new(FaultFs::new());
        let sheaf = std::path::Path::new("/repo/.sheaf");
        fs.create_dir_all(sheaf).expect("the .sheaf directory");
        fs.write(&sheaf.join("config.toml"), &[0xff, 0xfe])
            .expect("the write");
        let err = StoreConfig::load(&*fs, sheaf).unwrap_err();
        assert!(matches!(err, ConfigError::NotUtf8 { .. }), "{err:?}");
    }

    #[test]
    fn malformed_known_values_are_refused() {
        // Wrong type.
        assert!(load_with(Some("[storage]\nfsync = 42\n")).is_err());
        assert!(load_with(Some("[storage]\nbatch_ms = \"10\"\n")).is_err());
        // Negative where unsigned is required.
        assert!(load_with(Some("[storage]\nbatch_ms = -1\n")).is_err());
        assert!(load_with(Some("[storage]\nmax_batch_bytes = -5\n")).is_err());
        assert!(load_with(Some("[materialize]\nmax_exchanges = -1\n")).is_err());
        // Out of the target type's range: no wrapping, no silent clamp.
        assert!(load_with(Some("[storage]\nzstd_level = 2147483648\n")).is_err());
        assert!(load_with(Some("[materialize]\nmax_exchanges = 4294967296\n")).is_err());
        assert!(load_with(Some("[capture]\nmax_text_bytes = -1\n")).is_err());
        // Unknown fsync policy.
        assert!(load_with(Some("[storage]\nfsync = \"sometimes\"\n")).is_err());
        // Unknown keys inside store-owned sections.
        assert!(load_with(Some("[storage]\nsync = true\n")).is_err());
        assert!(load_with(Some("[materialize]\nbudget = 2\n")).is_err());
        // A section that is not a table.
        assert!(load_with(Some("storage = 3\n")).is_err());
    }

    #[test]
    fn zero_max_exchanges_is_a_valid_policy() {
        let config = load_with(Some("[materialize]\nmax_exchanges = 0\n")).unwrap();
        assert_eq!(config.materialize.max_exchanges, 0);
    }

    #[test]
    fn zstd_level_accepts_the_full_i32_range() {
        let config = load_with(Some("[storage]\nzstd_level = 2147483647\n")).unwrap();
        assert_eq!(config.storage.zstd_level, i32::MAX);
        let config = load_with(Some("[storage]\nzstd_level = -2147483648\n")).unwrap();
        assert_eq!(config.storage.zstd_level, i32::MIN);
    }

    #[test]
    fn identity_reuse_window_parses_defaults_and_is_strict() {
        // Default: 2000 ms (§3.7 rule 3).
        let config = load_with(None).expect("a missing file defaults");
        assert_eq!(config.identity.reuse_window_ms, 2000);
        let config =
            load_with(Some("[storage]\nfsync = \"always\"\n")).expect("a partial config");
        assert_eq!(config.identity.reuse_window_ms, 2000);

        // Parse.
        let config =
            load_with(Some("[identity]\nreuse_window_ms = 50\n")).expect("an identity section");
        assert_eq!(config.identity.reuse_window_ms, 50);

        // Zero is a valid policy: it disables reuse.
        let config =
            load_with(Some("[identity]\nreuse_window_ms = 0\n")).expect("a zero window");
        assert_eq!(config.identity.reuse_window_ms, 0);

        // Malformed values are refused.
        assert!(load_with(Some("[identity]\nreuse_window_ms = -1\n")).is_err());
        assert!(load_with(Some("[identity]\nreuse_window_ms = \"50\"\n")).is_err());
        // Unknown keys inside the store-owned section are refused.
        assert!(load_with(Some("[identity]\nwindow_ms = 50\n")).is_err());
        // A section that is not a table.
        assert!(load_with(Some("identity = 3\n")).is_err());
    }
}