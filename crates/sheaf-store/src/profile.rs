//! Immutable per-store platform and filesystem-semantics profile (`.sheaf/PROFILE`).
//!
//! Store format major `1` implicitly uses [`StoreProfile::posix_v1`] with no
//! `PROFILE` file on disk, keeping existing Linux v2 stores compatible without
//! migration. Store format major `2` requires an explicit `.sheaf/PROFILE`
//! alongside `STORE_ID` and fails closed if missing, malformed, or incompatible
//! with the host platform.

use std::fmt;

use serde::{Deserialize, Serialize};
use sheaf_core::path_policy::PathPolicy;

use crate::format::{FORMAT_MAJOR, FORMAT_MAJOR_PROFILED, FORMAT_MINOR, FormatVersion};

/// Name of the immutable store profile file inside `.sheaf/`.
pub const PROFILE_FILE: &str = "PROFILE";

/// Current schema version of `.sheaf/PROFILE`.
pub const PROFILE_VERSION: u32 = 1;

/// Maximum accepted `.sheaf/PROFILE` size, in bytes.
pub const MAX_PROFILE_BYTES: usize = 4096;

/// Target operating-system / storage domain that owns a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StorePlatform {
    Posix,
    WindowsNtfs,
}

impl StorePlatform {
    pub const fn as_str(self) -> &'static str {
        match self {
            StorePlatform::Posix => "posix",
            StorePlatform::WindowsNtfs => "windows-ntfs",
        }
    }
}

impl fmt::Display for StorePlatform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Worktree materialization strategy recorded for a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MaterializationPolicy {
    ExchangeV1,
    GuardedDisplacementV1,
}

impl MaterializationPolicy {
    pub const fn as_str(self) -> &'static str {
        match self {
            MaterializationPolicy::ExchangeV1 => "exchange-v1",
            MaterializationPolicy::GuardedDisplacementV1 => "guarded-displacement-v1",
        }
    }
}

/// File mode / permission representation recorded for a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ModePolicy {
    PosixV1,
    WindowsSyntheticV1,
}

impl ModePolicy {
    pub const fn as_str(self) -> &'static str {
        match self {
            ModePolicy::PosixV1 => "posix-v1",
            ModePolicy::WindowsSyntheticV1 => "windows-synthetic-v1",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum TomlPathPolicy {
    PosixSensitiveV1,
    NtfsUpcaseV1,
}

impl From<TomlPathPolicy> for PathPolicy {
    fn from(value: TomlPathPolicy) -> Self {
        match value {
            TomlPathPolicy::PosixSensitiveV1 => PathPolicy::PosixSensitiveV1,
            TomlPathPolicy::NtfsUpcaseV1 => PathPolicy::NtfsUpcaseV1,
        }
    }
}

impl From<PathPolicy> for TomlPathPolicy {
    fn from(value: PathPolicy) -> Self {
        match value {
            PathPolicy::PosixSensitiveV1 => TomlPathPolicy::PosixSensitiveV1,
            PathPolicy::NtfsUpcaseV1 => TomlPathPolicy::NtfsUpcaseV1,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawProfile {
    profile_version: u32,
    platform: StorePlatform,
    path_policy: TomlPathPolicy,
    materialization: MaterializationPolicy,
    mode_policy: ModePolicy,
}

/// Complete immutable semantics profile for an enrolled store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StoreProfile {
    pub platform: StorePlatform,
    pub paths: PathPolicy,
    pub materialization: MaterializationPolicy,
    pub modes: ModePolicy,
}

impl StoreProfile {
    /// Implicit POSIX profile for format major `1` stores.
    pub const fn posix_v1() -> Self {
        StoreProfile {
            platform: StorePlatform::Posix,
            paths: PathPolicy::PosixSensitiveV1,
            materialization: MaterializationPolicy::ExchangeV1,
            modes: ModePolicy::PosixV1,
        }
    }

    /// Native Windows 11 NTFS profile for format major `2` stores.
    pub const fn windows_ntfs_v1() -> Self {
        StoreProfile {
            platform: StorePlatform::WindowsNtfs,
            paths: PathPolicy::NtfsUpcaseV1,
            materialization: MaterializationPolicy::GuardedDisplacementV1,
            modes: ModePolicy::WindowsSyntheticV1,
        }
    }

    /// Default store profile for the current build target.
    pub const fn host_default() -> Self {
        #[cfg(windows)]
        {
            Self::windows_ntfs_v1()
        }
        #[cfg(not(windows))]
        {
            Self::posix_v1()
        }
    }

    /// Canonical name of the current host platform domain.
    pub const fn host_name() -> &'static str {
        #[cfg(windows)]
        {
            StorePlatform::WindowsNtfs.as_str()
        }
        #[cfg(unix)]
        {
            StorePlatform::Posix.as_str()
        }
        #[cfg(not(any(unix, windows)))]
        {
            "unsupported"
        }
    }

    /// True if this store profile is compatible with the current host OS.
    pub fn is_host_compatible(self) -> bool {
        #[cfg(unix)]
        {
            self.platform == StorePlatform::Posix
        }
        #[cfg(windows)]
        {
            self.platform == StorePlatform::WindowsNtfs
        }
        #[cfg(not(any(unix, windows)))]
        {
            false
        }
    }

    /// Store format version written when initializing this profile.
    pub const fn format_version(self) -> FormatVersion {
        match self.platform {
            StorePlatform::Posix => FormatVersion {
                major: FORMAT_MAJOR,
                minor: FORMAT_MINOR,
            },
            StorePlatform::WindowsNtfs => FormatVersion {
                major: FORMAT_MAJOR_PROFILED,
                minor: 0,
            },
        }
    }

    /// Whether initialization writes a `.sheaf/PROFILE` file.
    pub const fn requires_profile_file(self) -> bool {
        self.format_version().major >= FORMAT_MAJOR_PROFILED
    }

    /// Validates that all policy axes form a supported, coherent combination.
    pub fn validate(self) -> Result<(), String> {
        let expected = match self.platform {
            StorePlatform::Posix => StoreProfile::posix_v1(),
            StorePlatform::WindowsNtfs => StoreProfile::windows_ntfs_v1(),
        };
        if self != expected {
            return Err(format!(
                "unsupported policy combination for platform {}: path_policy={:?}, materialization={:?}, mode_policy={:?}",
                self.platform, self.paths, self.materialization, self.modes
            ));
        }
        Ok(())
    }

    /// Serializes this profile as canonical TOML.
    pub fn to_toml(self) -> String {
        let path_policy = match self.paths {
            PathPolicy::PosixSensitiveV1 => "posix-sensitive-v1",
            PathPolicy::NtfsUpcaseV1 => "ntfs-upcase-v1",
        };
        format!(
            "profile_version = {PROFILE_VERSION}\nplatform = \"{}\"\npath_policy = \"{path_policy}\"\nmaterialization = \"{}\"\nmode_policy = \"{}\"\n",
            self.platform.as_str(),
            self.materialization.as_str(),
            self.modes.as_str(),
        )
    }

    /// Strictly parses and validates a `.sheaf/PROFILE` payload.
    pub fn from_toml_bytes(bytes: &[u8]) -> Result<Self, String> {
        if bytes.is_empty() {
            return Err("PROFILE is empty".to_owned());
        }
        if bytes.len() > MAX_PROFILE_BYTES {
            return Err(format!(
                "PROFILE exceeds {MAX_PROFILE_BYTES} bytes ({} bytes)",
                bytes.len()
            ));
        }
        let text = std::str::from_utf8(bytes).map_err(|_| "PROFILE is not valid UTF-8".to_owned())?;
        let raw: RawProfile =
            toml::from_str(text).map_err(|err| format!("malformed PROFILE TOML: {err}"))?;
        if raw.profile_version != PROFILE_VERSION {
            return Err(format!(
                "unsupported profile_version {} (expected {PROFILE_VERSION})",
                raw.profile_version
            ));
        }
        let profile = StoreProfile {
            platform: raw.platform,
            paths: raw.path_policy.into(),
            materialization: raw.materialization,
            modes: raw.mode_policy,
        };
        profile.validate()?;
        Ok(profile)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_profile_round_trips_strictly() {
        let profile = StoreProfile::windows_ntfs_v1();
        let toml_text = profile.to_toml();
        let parsed = StoreProfile::from_toml_bytes(toml_text.as_bytes()).expect("valid profile");
        assert_eq!(parsed, profile);
    }

    #[test]
    fn posix_profile_round_trips_strictly() {
        let profile = StoreProfile::posix_v1();
        let toml_text = profile.to_toml();
        let parsed = StoreProfile::from_toml_bytes(toml_text.as_bytes()).expect("valid profile");
        assert_eq!(parsed, profile);
    }

    #[test]
    fn rejects_unknown_fields_bad_versions_and_mixed_policies() {
        let unknown = format!("{}extra = true\n", StoreProfile::windows_ntfs_v1().to_toml());
        assert!(StoreProfile::from_toml_bytes(unknown.as_bytes()).is_err());

        let bad_ver = StoreProfile::windows_ntfs_v1()
            .to_toml()
            .replace("profile_version = 1", "profile_version = 2");
        assert!(StoreProfile::from_toml_bytes(bad_ver.as_bytes()).is_err());

        let mixed = "profile_version = 1\nplatform = \"windows-ntfs\"\npath_policy = \"posix-sensitive-v1\"\nmaterialization = \"guarded-displacement-v1\"\nmode_policy = \"windows-synthetic-v1\"\n";
        assert!(StoreProfile::from_toml_bytes(mixed.as_bytes()).is_err());

        assert!(StoreProfile::from_toml_bytes(b"").is_err());
        let oversized = vec![b' '; MAX_PROFILE_BYTES + 1];
        assert!(StoreProfile::from_toml_bytes(&oversized).is_err());
    }
}
