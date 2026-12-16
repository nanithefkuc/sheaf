//! Sheaf core: data model, Eg-walker/Fugue replay, and the undo algebra.
//!
//! The normative specification is `Sheaf Design.md` at the repository root;
//! section numbers in doc comments refer to it.
//!
//! Contract modules (shared by every other module; change only additively):
//! [`ids`], [`mask`], [`sheet`], [`blob`], [`dirop`], [`hazard`], [`chapter`], [`txn`].

pub mod blob;
pub mod chapter;
pub mod dirop;
pub mod hazard;
pub mod ids;
pub mod mask;
pub mod sheet;
pub mod txn;

pub mod classify;
pub mod compact;
pub mod content;
pub mod dag;
pub mod detect;
pub mod diff;
pub mod metadata;
pub mod path_policy;
pub mod pathmap;
pub mod retention;
pub mod timeline;
pub mod tree;
