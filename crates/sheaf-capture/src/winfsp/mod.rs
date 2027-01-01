//! Opt-in Windows WinFsp Tier F mount backend (milestone W5).
//!
//! Uses the native WinFsp v2.2 C interface loaded dynamically at runtime from
//! `winfsp-x64.dll` / `winfsp-a64.dll` via [`loader`]. Ordinary Tier W capture never requires
//! WinFsp to be installed or loaded.

pub mod abi;
pub mod fs;
pub mod loader;
pub mod notify;
pub mod provenance;

pub use fs::{WinFspMountConfig, WinFspMountHandle, WinFspReconcileControl, WinFspVfsBackend};
pub use loader::{WinFspApi, WinFspError, WinFspVersion, load_winfsp, probe_winfsp};
