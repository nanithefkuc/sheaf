//! Sheaf store: on-disk format, WAL, blobs, transactions, recovery (design §6, §3.9).
//!
//! * [`mod@format`]: `.sheaf/FORMAT`, v2 store initialization, v1 detection and
//!   archival (§6.1, §6.3, §11).
//! * [`fs`]: the filesystem trait, a real implementation, and a fault-injecting
//!   in-memory implementation with a precise durability model.
//! * [`record`]: the versioned WAL record enum and postcard payload codec.
//! * [`wal`]: segment framing, compression, the `publish_batch` durability
//!   barrier, torn-tail / ambiguous-tail classification, and adoption (§6.1).
//! * [`highwater`]: the two-slot publication watermark and durable Lsn
//!   reservation (§6.1).
//! * [`snapshot`]: checksummed store snapshots holding complete replay-record
//!   state (§3.8.4).
//! * [`generation`]: `.sheaf/CURRENT`, `gen-<n>/GENERATION`, and the generation
//!   switch (§6.3, §6.1, §8.3).
//! * [`receipts`]: committed ingress consumption receipts (§8.3).
//! * [`blobs`]: durable content-addressed blob storage (§6.1).
//! * [`verify`]: the read-only integrity sweep behind `sheaf doctor`.
//! * [`worktree`]: worktree observation and typed images (§3.9, §4.7).
//! * [`staging`]: private transaction staging directories and slots (§3.9).
//! * [`materialize`]: staged `RENAME_EXCHANGE` / `RENAME_NOREPLACE` step
//!   application and the bounded swap-back loop (§3.9).
//! * [`observations`]: the durable `Drift` / `Consume` observation lifecycle
//!   (§3.9).
//! * [`exec`]: the transaction executor (§3.9).
//! * [`mod@recover`]: startup roll-forward of pending intents (§3.9).
//! * [`import`]: the atomic initial import — one streamed batch that makes a
//!   fresh store's worktree its committed base (§ integration contract).
//! * [`actors`]: the durable actor registry persisted outside the WAL (§1.4).
//! * [`config`]: `.sheaf/config.toml` durability settings (§6.2).

pub mod actors;
pub mod blobs;
pub mod config;
pub mod discover;
pub mod exec;
pub mod format;
pub mod fs;
pub mod generation;
pub mod highwater;
pub mod import;
pub mod materialize;
pub mod metrics;
pub mod observations;
pub mod profile;
pub mod purge;
pub mod record;
pub mod receipts;
pub mod recover;
pub mod snapshot;
pub mod staging;
pub mod store;
pub mod verify;
pub mod wal;
pub mod worktree;

pub use actors::ActorRecord;
pub use blobs::BlobStore;
pub use config::{StoreConfig, WatcherLeaseTrust};
pub use exec::{ExecError, ExecReport, Executor};
pub use format::{FormatVersion, OpenFormat, StoreProbe};
pub use fs::{Fs, RealFs};
pub use profile::{MaterializationPolicy, ModePolicy, StorePlatform, StoreProfile};
pub use generation::{GenerationError, GenerationHeader};
pub use highwater::{Highwater, WatermarkSlot};
pub use import::ImportEntry;
pub use materialize::{MaterializeError, Materializer, StepOutcome};
pub use metrics::{StoreIoMetrics, StoreIoSnapshot};
pub use observations::{Observation, ObservationLog};
pub use purge::{PurgeOptions, PurgeReport, RedactionRule, RedactionRuleSet, purge_store};
pub use record::{
    AnnotationRecord, AnnotationTarget, ConsumeBy, DriftImage, Record, RecordCodec, RecordKind,
    TreeManifest, ViewGitMode, ViewLifecycleState, ViewMetaRecord, ViewPolicy,
    ViewVerificationRecord, ViewWorkerRecord,
};
pub use receipts::{IngressReceipt, ReceiptLog};
pub use recover::{RecoveredTxn, RecoveryError, RecoveryReport, recover};
pub use store::{GcRoots, ReadOnlyStore, RepairReport, Store, StoreError};
pub use snapshot::{Snapshot, SnapshotError, SnapshotExtras};
pub use staging::{RecoveryArtifact, Staging, StagingError, StagingOwner};
pub use wal::{WalOptions, WalReader, WalWriter};
pub use worktree::{Drift, ObservedImage, Worktree, WorktreeError, matches};
