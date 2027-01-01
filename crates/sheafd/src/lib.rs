//! `sheafd`: the Sheaf daemon library — control server, capture runtime,
//! serialized store commits, and FUSE supervision.
//!
//! The binary ([`main`](crate)) exposes `sheafd run --root ROOT
//! --backend watcher|fuse` and `sheafd watchdog --root ROOT --pid PID`; the
//! library exposes the same entry points ([`run`], [`watchdog`]) plus the
//! [`Runtime`] and [`ControlServer`](server::ControlServer) APIs for
//! isolated tests.
//!
//! # Invariants
//!
//! * One thread owns the [`sheaf_store::store::Store`] and every commit.
//! * The strict single-writer flock is held for the daemon's lifetime;
//!   stale-socket cleanup happens only under that lock.
//! * Capture events are committed before their sink acknowledges them;
//!   every uncommitted observation is retained (backend-side and in the
//!   runtime queue) until committed or explicitly discarded — never silent,
//!   never lost, and never acknowledged on the strength of logs or counters.
//! * A commit failure that may have left a durable WAL write without a
//!   confirmed timeline application halts further commits under the lock.
//! * The control protocol is version 2 on every request; mismatches are
//!   explicit errors, with no v1/v2 fallback.

pub mod auth;
pub mod capture;
pub mod editor;
pub mod error;
pub mod git_interop;
pub mod grep;
pub mod hub;
pub mod lock;
pub mod methods;
#[cfg(windows)]
pub mod mount_windows;
pub mod overlay;
pub mod privacy;
pub mod refs;
pub mod runtime;
pub mod server;
#[cfg(target_os = "linux")]
pub mod unmount;
pub mod usage;
pub mod view_mgr;
#[cfg(target_os = "linux")]
pub mod watchdog;
pub mod views;

pub use hub::{HubConfig, HubRuntime, run_hub};
pub use runtime::{BackendChoice, Runtime, run};
#[cfg(target_os = "linux")]
pub use watchdog::watchdog;