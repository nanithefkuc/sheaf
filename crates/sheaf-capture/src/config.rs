//! [`CaptureOptions::from_config`]: parse capture tuning from a
//! `.sheaf/config.toml` (design §6.2 `[capture]`, `[volatile]`, `[opgroup]`).
//!
//! Semantics (contract: "partial sections inherit defaults"; "malformed
//! TOML/types/ranges are explicit InvalidData"; "don't silently ignore
//! mistyped safety knobs"):
//!
//! * A missing config file yields the spec defaults.
//! * Missing keys within a present section inherit the defaults; a section
//!   with only some keys is fine.
//! * Other sections (`[storage]`, `[conflict]`, `[verify]`, …) are owned
//!   elsewhere and ignored here.
//! * Malformed TOML, wrong types (including floats and negatives for `u64`
//!   fields), and unknown keys inside a known section are explicit
//!   `InvalidData` errors — a typo'd safety knob (`settel_ms`) must never be
//!   silently discarded.
//! * `[capture] backend` is parsed and validated as a known section key but
//!   is not part of [`CaptureOptions`]: backend selection (watcher vs fuse)
//!   is the runtime's decision, not a capture tuning value.

use std::{fs, io, path::Path};

use serde::Deserialize;

use crate::CaptureOptions;

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CaptureSection {
    /// Backend selection (`"watcher"` / `"fuse"`). Parsed so a mistyped or
    /// unknown value inside `[capture]` is a config error, but deliberately
    /// not mapped into [`CaptureOptions`].
    #[allow(dead_code)] // absorbed so `backend = ...` is a known key; the
    // value is the runtime's decision, never a capture tuning input.
    backend: Option<String>,
    settle_ms: Option<u64>,
    max_open_ms: Option<u64>,
    max_text_bytes: Option<u64>,
    litter_grace_ms: Option<u64>,
    reconcile_interval_s: Option<u64>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct VolatileSection {
    ring_bytes: Option<u64>,
    max_file_bytes: Option<u64>,
    exclude: Option<Vec<String>>,
    coalesce_ms: Option<u64>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct OpGroupSection {
    min_files: Option<usize>,
    window_ms: Option<u64>,
}

#[derive(Deserialize, Default)]
struct ConfigFile {
    capture: Option<CaptureSection>,
    volatile: Option<VolatileSection>,
    opgroup: Option<OpGroupSection>,
}

impl CaptureOptions {
    /// Parse capture options from the TOML at `path`. A missing file yields
    /// the spec defaults; see the module docs for the exact error policy.
    pub fn from_config(path: &Path) -> io::Result<Self> {
        let text = match fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e),
        };
        let cfg: ConfigFile = toml::from_str(&text).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("malformed capture config {}: {e}", path.display()),
            )
        })?;
        let defaults = Self::default();
        let capture = cfg.capture.unwrap_or_default();
        let volatile = cfg.volatile.unwrap_or_default();
        let opgroup = cfg.opgroup.unwrap_or_default();
        Ok(Self {
            settle_ms: capture.settle_ms.unwrap_or(defaults.settle_ms),
            reconcile_interval_s: capture
                .reconcile_interval_s
                .unwrap_or(defaults.reconcile_interval_s),
            max_open_ms: capture.max_open_ms.unwrap_or(defaults.max_open_ms),
            litter_grace_ms: capture.litter_grace_ms.unwrap_or(defaults.litter_grace_ms),
            max_text_bytes: capture.max_text_bytes.unwrap_or(defaults.max_text_bytes),
            ring_bytes: volatile.ring_bytes.unwrap_or(defaults.ring_bytes),
            max_volatile_file_bytes: volatile
                .max_file_bytes
                .unwrap_or(defaults.max_volatile_file_bytes),
            volatile_exclude: volatile.exclude.unwrap_or(defaults.volatile_exclude),
            volatile_coalesce_ms: volatile.coalesce_ms.unwrap_or(defaults.volatile_coalesce_ms),
            opgroup_min_files: opgroup.min_files.unwrap_or(defaults.opgroup_min_files),
            opgroup_window_ms: opgroup.window_ms.unwrap_or(defaults.opgroup_window_ms),
        })
    }
}