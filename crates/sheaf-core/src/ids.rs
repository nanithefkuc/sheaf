//! Identifier types (design §1.4, §3.1).
//!
//! Every durable record has an [`Lsn`]. Sheets, DirOps, OpGroups, and
//! transactions take the Lsn of the record that created them, so ids are
//! globally unique within a store and commit-ordered. Commit order is a valid
//! topological order of the Sheet DAG.

/// WAL log sequence number.
pub type Lsn = u64;
/// Store-local file identity, from a monotonic counter; independent of paths.
pub type FileId = u64;
/// Id of a [`crate::sheet::Sheet`]: the Lsn of its WAL record.
pub type SheetId = Lsn;
/// Id of a [`crate::dirop::DirOp`]: the Lsn of its WAL record.
pub type DirOpId = Lsn;
/// Id of an OpGroup (bulk write grouping, §4.4).
pub type OpGroupId = Lsn;
/// Id of a transaction: the Lsn of its `TxnBegin` record.
pub type TxnId = Lsn;
pub type ChapterId = u64;
pub type ViewId = u32;
/// Interned actor descriptor such as `human/vscode`, `agent/claude`, `git`, `sheaf`.
pub type ActorId = u32;
