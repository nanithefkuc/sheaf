//! Reference models (brute-force Fugue, brute-force hazards) and proptest history
//! generators. Written from the design spec only, independent of `sheaf-core`'s
//! optimized implementations, so conformance tests compare two derivations.
//!
//! * [`fugue`]: byte-per-item §3.4 replay / §3.5 projection.
//! * [`hazards`]: brute-force §3.6.1 text hazards #1–#3.
//! * `gen` (module `r#gen`): abstract actions and deterministic history
//!   interpretation shared by every conformance test. `gen` is a keyword in
//!   edition 2024; its items are re-exported at the crate root.
//!
//! Where the design text leaves a detail to the implementation, the resolution
//! is documented on the relevant item; see also `fugue`'s module docs.

pub mod fugue;
// `gen` is a reserved keyword in edition 2024; the file is still `gen.rs`.
pub mod r#gen;
pub mod hazards;

pub use fugue::{Item, ItemKey, NodeId, ReferenceDoc, RunId};
pub use r#gen::{
    Action, DEFAULT_FILE, History, HistoryConfig, arb_action, arb_actions, arb_history, interpret,
};
pub use hazards::reference_hazards;

use sheaf_core::blob::BlobError;
use sheaf_core::ids::{FileId, SheetId, ViewId};

/// Errors from reinterpreting Sheets against the reference model.
#[derive(Debug, thiserror::Error)]
pub enum OracleError {
    #[error(transparent)]
    Blob(#[from] BlobError),
    #[error("sheet {sheet} belongs to file {file}, expected file {expected}")]
    MixedFiles {
        expected: FileId,
        sheet: SheetId,
        file: FileId,
    },
    #[error("sheet {sheet} is not after the previous sheet {previous}")]
    SheetOrder { sheet: SheetId, previous: SheetId },
    #[error("sheet {sheet} refers to parent {parent}, which was not replayed")]
    UnknownParent { sheet: SheetId, parent: SheetId },
    #[error("sheet {sheet}, op {op}: {reason}")]
    InvalidOp {
        sheet: SheetId,
        op: usize,
        reason: &'static str,
    },
    #[error("view {0} does not exist")]
    UnknownView(ViewId),
}
