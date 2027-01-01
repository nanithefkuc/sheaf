//! WAL record payloads and their versioned on-disk encoding (design §6.1,
//! §3.1, §3.9).
//!
//! Record kinds are a versioned, additive enum. Each kind has a stable `u16`
//! code ([`RecordKind`]) and a required/skippable class. The framing layer
//! stores the code and the kind's flags; a reader skips an unknown *skippable*
//! kind and errors on an unknown *required* one. All kinds known to this
//! build are required; the skippable bit exists for forward-compatible
//! additions.
//!
//! Payloads are postcard-encoded. The per-kind payload structs are frozen for
//! a given kind code; additive evolution adds a new kind (and bumps the store
//! minor version), so an old reader can skip it when it is declared skippable.
//! A [`Sheet`]'s `parents` mask is stored as a
//! [`ParentsDelta`] against the previous Sheet of the same file in record
//! order: the base is that Sheet's `parents ∪ {its id}` (an empty mask for a
//! file's first Sheet). [`RecordCodec`] carries that per-file state, so
//! encoding and decoding must walk records in WAL order.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use sheaf_core::blob::{BlobHash, hash_bytes};
use sheaf_core::chapter::Chapter;
use sheaf_core::dirop::{DirOp, RelPath};
use sheaf_core::ids::{ActorId, DirOpId, FileId, Lsn, OpGroupId, SheetId, TxnId, ViewId};
use sheaf_core::mask::Mask;
pub use sheaf_core::metadata::{AnnotationRecord, AnnotationTarget};
use sheaf_core::metadata::Branch;
use sheaf_core::sheet::{ParentsDelta, Sheet, SheetFlags, SheetPayload};
use sheaf_core::txn::TxnPlan;

/// Stable record kind codes. Never renumber; new kinds take new codes and
/// declare their class via [`RecordKind::class`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u16)]
pub enum RecordKind {
    Sheet = 1,
    MaskTransition = 2,
    /// Mask transition for DirOps (§3.7). Added in Phase 0 because DirOp masks
    /// are not Sheet masks and need their own transactional record.
    DirMaskTransition = 3,
    DirOp = 4,
    TxnBegin = 5,
    TxnCommit = 6,
    Chapter = 7,
    Import = 8,
    Compact = 9,
    Regenesis = 10,
    /// A durable observation of a displaced or unexpected worktree image
    /// (§3.9). The record's Lsn is the observation id.
    Drift = 11,
    /// Consumes the observation at Lsn `obs`; takes effect at the durable
    /// `TxnCommit` of the consuming transaction (§3.9).
    Consume = 12,
    /// Declares the publication-uncertain interval of a repaired generation
    /// (§6.1). The record's Lsn is the generation's `suffix_start_lsn`.
    Repair = 13,
    /// A named branch snapshot (§5.1): retained state a rewind abandoned or
    /// any registered branch. Phase 1.5.
    Branch = 14,
    /// A confirmed OpGroup's authoritative explicit membership (Phase 2).
    /// The group id is the record's own Lsn, allocated before publication.
    OpGroup = 15,
    /// Removes a named branch (Phase 3, §5.1).
    BranchDelete = 16,
    /// Spawns a child View (Phase 3, §5.2).
    ViewSpawn = 17,
    /// Drops a non-primary View (Phase 3, §5.2).
    ViewDrop = 18,
    /// Records a Git commit frame pairing a commit SHA with its Lsn span (Phase 3, §5.4).
    CommitFrame = 19,
    /// Secret-free purge marker written at the start of a purged generation (Phase 3, §8.3).
    Purge = 20,
    /// Additive skippable metadata for View ownership, policy, workers, and verification.
    ViewMeta = 21,
    /// Additive skippable annotation record attached to a timeline entity or frame.
    Annotation = 22,
}

/// Whether a reader must understand a kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KindClass {
    Required,
    /// Unknown kinds of this class are skipped by a newer-minor reader.
    Skippable,
}

/// Frame flag bit: the record kind is skippable when unknown to the reader.
pub const FLAG_SKIPPABLE: u16 = 0x0001;

impl RecordKind {
    pub const ALL: [RecordKind; 22] = [
        RecordKind::Sheet,
        RecordKind::MaskTransition,
        RecordKind::DirMaskTransition,
        RecordKind::DirOp,
        RecordKind::TxnBegin,
        RecordKind::TxnCommit,
        RecordKind::Chapter,
        RecordKind::Import,
        RecordKind::Compact,
        RecordKind::Regenesis,
        RecordKind::Drift,
        RecordKind::Consume,
        RecordKind::Repair,
        RecordKind::Branch,
        RecordKind::OpGroup,
        RecordKind::BranchDelete,
        RecordKind::ViewSpawn,
        RecordKind::ViewDrop,
        RecordKind::CommitFrame,
        RecordKind::Purge,
        RecordKind::ViewMeta,
        RecordKind::Annotation,
    ];

    pub const fn code(self) -> u16 {
        self as u16
    }

    pub fn from_code(code: u16) -> Option<Self> {
        match code {
            1 => Some(RecordKind::Sheet),
            2 => Some(RecordKind::MaskTransition),
            3 => Some(RecordKind::DirMaskTransition),
            4 => Some(RecordKind::DirOp),
            5 => Some(RecordKind::TxnBegin),
            6 => Some(RecordKind::TxnCommit),
            7 => Some(RecordKind::Chapter),
            8 => Some(RecordKind::Import),
            9 => Some(RecordKind::Compact),
            10 => Some(RecordKind::Regenesis),
            11 => Some(RecordKind::Drift),
            12 => Some(RecordKind::Consume),
            13 => Some(RecordKind::Repair),
            14 => Some(RecordKind::Branch),
            15 => Some(RecordKind::OpGroup),
            16 => Some(RecordKind::BranchDelete),
            17 => Some(RecordKind::ViewSpawn),
            18 => Some(RecordKind::ViewDrop),
            19 => Some(RecordKind::CommitFrame),
            20 => Some(RecordKind::Purge),
            21 => Some(RecordKind::ViewMeta),
            22 => Some(RecordKind::Annotation),
            _ => None,
        }
    }

    /// Required/skippable classification for each WAL record kind.
    ///
    /// Kinds 1..=20 are required; additive metadata kinds like `ViewMeta`
    /// and `Annotation` are skippable by older readers.
    pub const fn class(self) -> KindClass {
        match self {
            RecordKind::ViewMeta | RecordKind::Annotation => KindClass::Skippable,
            _ => KindClass::Required,
        }
    }

    pub const fn is_skippable(self) -> bool {
        matches!(self.class(), KindClass::Skippable)
    }

    /// Flags a writer stores in every frame of this kind.
    pub const fn flags(self) -> u16 {
        match self.class() {
            KindClass::Skippable => FLAG_SKIPPABLE,
            KindClass::Required => 0,
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            RecordKind::Sheet => "sheet",
            RecordKind::MaskTransition => "mask-transition",
            RecordKind::DirMaskTransition => "dir-mask-transition",
            RecordKind::DirOp => "dir-op",
            RecordKind::TxnBegin => "txn-begin",
            RecordKind::TxnCommit => "txn-commit",
            RecordKind::Chapter => "chapter",
            RecordKind::Import => "import",
            RecordKind::Compact => "compact",
            RecordKind::Regenesis => "regenesis",
            RecordKind::Drift => "drift",
            RecordKind::Consume => "consume",
            RecordKind::Repair => "repair",
            RecordKind::Branch => "branch",
            RecordKind::OpGroup => "op-group",
            RecordKind::BranchDelete => "branch-delete",
            RecordKind::ViewSpawn => "view-spawn",
            RecordKind::ViewDrop => "view-drop",
            RecordKind::CommitFrame => "commit-frame",
            RecordKind::Purge => "purge",
            RecordKind::ViewMeta => "view-meta",
            RecordKind::Annotation => "annotation",
        }
    }
}

/// Retention/ownership policy of a View.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ViewPolicy {
    Temporary,
    Persistent,
}

impl ViewPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            ViewPolicy::Temporary => "temporary",
            ViewPolicy::Persistent => "persistent",
        }
    }
}

/// Effective Git integration mode of a View directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ViewGitMode {
    LinkedWorktree,
    StubBoundary,
}

impl ViewGitMode {
    pub fn as_str(self) -> &'static str {
        match self {
            ViewGitMode::LinkedWorktree => "linked_worktree",
            ViewGitMode::StubBoundary => "stub_boundary",
        }
    }
}

/// Lifecycle state of a View across spawn, apply, finish, and abandon.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ViewLifecycleState {
    Active,
    AppliedPartial,
    AppliedFull,
    Abandoned,
    Finished,
    /// Backing directory disappeared (e.g., `tmpfs` View cleared across reboot)
    /// while WAL history and/or View registration remains active.
    BackingMissing,
}

impl ViewLifecycleState {
    pub fn as_str(self) -> &'static str {
        match self {
            ViewLifecycleState::Active => "active",
            ViewLifecycleState::AppliedPartial => "applied_partial",
            ViewLifecycleState::AppliedFull => "applied_full",
            ViewLifecycleState::Abandoned => "abandoned",
            ViewLifecycleState::Finished => "finished",
            ViewLifecycleState::BackingMissing => "backing_missing",
        }
    }
}

/// Delegated worker session/process registered on a View (distinct from owner).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewWorkerRecord {
    pub worker_id: String,
    pub session: Option<String>,
    pub actor: Option<String>,
    pub pid: Option<u32>,
    pub role: Option<String>,
    pub attached_at_ns: u64,
    pub last_seen_ns: u64,
    pub active: bool,
}

/// Last recorded verification outcome for a View at a specific state digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewVerificationRecord {
    pub passed: bool,
    pub at_lsn: Lsn,
    pub view_digest: String,
    pub command: String,
    pub timestamp_ns: u64,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
}

/// Durable additive WAL metadata record for View ownership, policy, workers,
/// and verification state (`RecordKind::ViewMeta`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewMetaRecord {
    pub view: ViewId,
    pub view_uid: String,
    pub name: String,
    pub owner_session: Option<String>,
    pub owner_actor: Option<String>,
    pub owner_pid: Option<u32>,
    pub policy: ViewPolicy,
    pub purpose: Option<String>,
    pub git_mode: ViewGitMode,
    pub git_worktree_requested: bool,
    pub git_fallback_reason: Option<String>,
    pub created_at_ns: u64,
    pub last_activity_ns: u64,
    pub delegated_workers: Vec<ViewWorkerRecord>,
    pub last_verification: Option<ViewVerificationRecord>,
    pub lifecycle_state: ViewLifecycleState,
}

/// A typed worktree image observed during materialization or recovery (§3.9).
///
/// Comparison is by full value: a payload hash alone never matches across
/// kinds, and a late executable-bit change is a new observation. The dedup
/// identity of a displacement is `(txn, step, attempt)` plus this image's
/// full typed digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DriftImage {
    /// The path is absent.
    Absent,
    File {
        /// BLAKE3 of the exact file bytes.
        blob: BlobHash,
        /// Any executable permission bit (`st_mode & 0o111`).
        executable: bool,
    },
    Symlink {
        /// The link target bytes.
        target: Vec<u8>,
    },
    Dir {
        manifest: TreeManifest,
    },
}

/// Every entry of a displaced subtree: path (relative to the subtree root)
/// and typed image. File blobs live in the blob store (§3.9).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeManifest {
    pub entries: Vec<ManifestEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    /// Path relative to the subtree root; never empty.
    pub path: RelPath,
    pub image: ManifestImage,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManifestImage {
    File {
        blob: BlobHash,
        executable: bool,
    },
    Symlink {
        target: Vec<u8>,
    },
    /// A directory; `manifest` holds its children (empty when the directory
    /// is empty). Occupancy is part of the image: two `Dir` tags alone never
    /// establish equality (§3.9).
    Dir {
        manifest: TreeManifest,
    },
}

impl TreeManifest {
    /// BLAKE3 digest of the canonical encoding; the dedup identity of a
    /// subtree observation.
    pub fn digest(&self) -> BlobHash {
        let bytes = postcard::to_allocvec(self).expect("TreeManifest serialization cannot fail");
        hash_bytes(&bytes)
    }
}

/// What consumed a [`Record::Drift`] observation (§3.9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConsumeBy {
    /// A capture Sheet records the image.
    Sheet(SheetId),
    /// The image already equals a retained projection, so the capture is a
    /// no-op.
    Existing { file: FileId, mask: Mask },
    /// An absence or path-only observation, recorded by a DirOp or a
    /// mode-only `Meta` Sheet.
    Path(DirOpId),
}

/// One WAL record (payload only; the frame carries the Lsn).
#[derive(Clone, Debug, PartialEq)]
pub enum Record {
    Sheet(Sheet),
    MaskTransition {
        view: ViewId,
        file: FileId,
        on: Mask,
        off: Mask,
        txn: Option<TxnId>,
    },
    /// A mask transition for DirOps (§3.7): `on`/`off` hold DirOpIds.
    ///
    /// This kind is required by `sheaf-store` but not named in the §6.1
    /// Phase 0/1 list; it is added so path-map transactions log both file masks
    /// and DirOp masks atomically.
    DirMaskTransition {
        view: ViewId,
        on: Mask,
        off: Mask,
        txn: Option<TxnId>,
    },
    DirOp(DirOp),
    TxnBegin(TxnPlan),
    /// Closes a transaction. `drift` names the steps that found unexpected
    /// on-disk content (a concurrent writer won the race, or recovery found
    /// content that is neither the old nor the new projection); those paths
    /// were left untouched (§3.9, I2).
    TxnCommit {
        txn: TxnId,
        drift: Vec<RelPath>,
    },
    Chapter(Chapter),
    Import {
        txn: TxnId,
        git_head: Option<String>,
    },
    Compact {
        file: FileId,
        members: Mask,
        /// The replacement Sheet `S*`; its id is `max(members)`, not the
        /// record's Lsn (§3.8.1).
        result: Sheet,
    },
    Regenesis {
        file: FileId,
        /// The horizon set `H` replaced by `base` (§3.8.3).
        horizon: Mask,
        /// The single `Whole` Sheet at `max(H)`.
        base: Sheet,
        /// Permission bits carried by `base`; `None` means the base has no
        /// mode sheet.
        base_mode: Option<u32>,
        /// Sheets dropped by re-genesis.
        dropped: Mask,
    },
    /// A durable observation of a displaced or unexpected worktree image
    /// (§3.9). The record's Lsn is the observation id; `(txn, step, attempt)`
    /// names the displacement and `image` is its full typed image.
    Drift {
        txn: TxnId,
        step: u32,
        attempt: u32,
        image: DriftImage,
        /// True when the swap-back budget is exhausted; recovery never
        /// restarts the loop for an exhausted step.
        exhausted: bool,
    },
    /// Consumes the observation at Lsn `obs` (§3.9). Written in the same batch
    /// as whatever it references; takes effect at the durable `TxnCommit` of
    /// the consuming transaction.
    Consume { obs: Lsn, by: ConsumeBy },
    /// Declares the publication-uncertain interval of a repaired generation
    /// (§6.1). The record's Lsn is the generation's `suffix_start_lsn`;
    /// `next_lsn` is the Lsn after this record.
    Repair {
        /// First Lsn of the uncertain interval `(discarded_from, bound]`.
        discarded_from: Lsn,
        next_lsn: Lsn,
    },
    /// A named branch snapshot (§5.1). The record's Lsn is its position in
    /// the stream; the branch's own `at` names the state it snapshots. A
    /// rewind retains the abandoned state as `tip-<state_lsn>`.
    Branch { branch: Branch },
    /// A confirmed OpGroup's authoritative explicit membership (Phase 2).
    /// The publisher allocates `group` from the Lsn the WAL will assign the
    /// record; replay registers it with
    /// [`sheaf_core::timeline::Timeline::apply_op_group`].
    OpGroup { group: OpGroupId, sheets: Vec<SheetId> },
    /// Deletes a named branch (Phase 3, §5.1).
    BranchDelete { name: String },
    /// Spawns a child View from `parent` at `at_lsn` (Phase 3, §5.2).
    ViewSpawn {
        view: ViewId,
        name: String,
        parent: ViewId,
        at_lsn: Lsn,
        root: String,
    },
    /// Drops a non-primary View (Phase 3, §5.2).
    ViewDrop { view: ViewId, name: String },
    /// Pairs a Git commit SHA with the Lsn span since the previous commit frame (§5.4).
    CommitFrame {
        sha: String,
        start_lsn: Lsn,
        end_lsn: Lsn,
        branch: Option<String>,
        message: String,
        amended: bool,
    },
    /// Secret-free purge marker written as the first suffix record of a purged generation (§8.3).
    Purge {
        cut_lsn: Lsn,
        redacted_files: u64,
        redacted_sheets: u64,
        redacted_blobs: u64,
        rule_count: u64,
    },
    /// Additive skippable metadata for View ownership, policy, workers, and verification.
    ViewMeta(ViewMetaRecord),
    /// Additive skippable annotation record attached to a timeline entity or frame.
    Annotation(AnnotationRecord),
}

/// `Record`'s equality is structural, and every payload leaf is `Eq`:
/// `Mask` implements it manually in core, and `Branch`'s fields (`String`,
/// integer ids, `BTreeMap`, `Mask`) are all structural-equality types even
/// though core derives only `PartialEq` for it. The manual impl keeps
/// `Record` (and `WalRecord`) `Eq` without demanding `Eq` from core types.
impl Eq for Record {}

impl Record {
    pub fn kind(&self) -> RecordKind {
        match self {
            Record::Sheet(_) => RecordKind::Sheet,
            Record::MaskTransition { .. } => RecordKind::MaskTransition,
            Record::DirMaskTransition { .. } => RecordKind::DirMaskTransition,
            Record::DirOp(_) => RecordKind::DirOp,
            Record::TxnBegin(_) => RecordKind::TxnBegin,
            Record::TxnCommit { .. } => RecordKind::TxnCommit,
            Record::Chapter(_) => RecordKind::Chapter,
            Record::Import { .. } => RecordKind::Import,
            Record::Compact { .. } => RecordKind::Compact,
            Record::Regenesis { .. } => RecordKind::Regenesis,
            Record::Drift { .. } => RecordKind::Drift,
            Record::Consume { .. } => RecordKind::Consume,
            Record::Repair { .. } => RecordKind::Repair,
            Record::Branch { .. } => RecordKind::Branch,
            Record::OpGroup { .. } => RecordKind::OpGroup,
            Record::BranchDelete { .. } => RecordKind::BranchDelete,
            Record::ViewSpawn { .. } => RecordKind::ViewSpawn,
            Record::ViewDrop { .. } => RecordKind::ViewDrop,
            Record::CommitFrame { .. } => RecordKind::CommitFrame,
            Record::Purge { .. } => RecordKind::Purge,
            Record::ViewMeta(_) => RecordKind::ViewMeta,
            Record::Annotation(_) => RecordKind::Annotation,
        }
    }

    /// The Lsn an id-carrying record promises: a Sheet's id, a DirOp's id,
    /// and a TxnBegin's txn id all equal their record's Lsn (§1.4, §3.7,
    /// §3.9).
    ///
    /// `Compact::result` and `Regenesis::base` deliberately keep an older id
    /// and return `None`.
    ///
    /// [`Record::Branch`] and [`Record::OpGroup`] are positional: their ids
    /// are allocated from the Lsn the WAL assigns, so they declare nothing
    /// here (the writer's declared-lsn check knows only Sheets, DirOps, and
    /// TxnBegins).
    pub fn declared_lsn(&self) -> Option<Lsn> {
        match self {
            Record::Sheet(sheet) => Some(sheet.id),
            Record::DirOp(op) => Some(op.id),
            Record::TxnBegin(plan) => Some(plan.id),
            _ => None,
        }
    }
}

/// Encoded payload plus framing metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedRecord {
    pub kind: u16,
    pub flags: u16,
    pub payload: Vec<u8>,
}

#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    #[error("encode record: {0}")]
    Encode(#[source] postcard::Error),
    #[error("decode {kind} record: {reason}")]
    Decode { kind: &'static str, reason: String },
    #[error("unknown required record kind {code}")]
    UnknownRequiredKind { code: u16 },
    #[error("record for file {record_file} carries a sheet for file {sheet_file}")]
    InconsistentSheetFile {
        record_file: FileId,
        sheet_file: FileId,
    },
    #[error("payload of {len} bytes exceeds the u32 frame limit")]
    PayloadTooLarge { len: usize },
}

/// Versioned record encoder/decoder state.
///
/// Holds, per file, the base for the next Sheet's [`ParentsDelta`]:
/// `parents ∪ {id}` of the last Sheet-bearing record of that file. The
/// Sheet-bearing record kinds are `Sheet`, [`Record::Compact`]'s result and
/// [`Record::Regenesis`]'s base; the last is by record position, not by
/// `SheetId` (a compaction result intentionally reuses an older id).
#[derive(Clone, Debug, Default)]
pub struct RecordCodec {
    bases: HashMap<FileId, Mask>,
    /// Undo log for the batch being decoded, so a record failure inside a
    /// batch leaves the per-file delta state untouched. Enabled by
    /// `begin_batch` (crate-internal, used by the WAL reader/scanner).
    undo: Vec<(FileId, Option<Mask>)>,
    tracking: bool,
}

impl RecordCodec {
    pub fn new() -> Self {
        Self::default()
    }

    /// Encodes one record, advancing the per-file Sheet delta state.
    pub fn encode(&mut self, record: &Record) -> Result<EncodedRecord, RecordError> {
        let kind = record.kind();
        let flags = kind.flags();
        let payload = match record {
            Record::Sheet(sheet) => self.encode_sheet(sheet)?,
            Record::MaskTransition {
                view,
                file,
                on,
                off,
                txn,
            } => encode_value(&MaskTransitionWire {
                view: *view,
                file: *file,
                on: on.clone(),
                off: off.clone(),
                txn: *txn,
            })?,
            Record::DirMaskTransition { view, on, off, txn } => {
                encode_value(&DirMaskTransitionWire {
                    view: *view,
                    on: on.clone(),
                    off: off.clone(),
                    txn: *txn,
                })?
            }
            Record::DirOp(op) => encode_value(op)?,
            Record::TxnBegin(plan) => encode_value(plan)?,
            Record::TxnCommit { txn, drift } => encode_value(&TxnCommitWire {
                txn: *txn,
                drift: drift.clone(),
            })?,
            Record::Chapter(chapter) => encode_value(chapter)?,
            Record::Import { txn, git_head } => encode_value(&ImportWire {
                txn: *txn,
                git_head: git_head.clone(),
            })?,
            Record::Compact {
                file,
                members,
                result,
            } => {
                check_file(*file, result)?;
                encode_value(&CompactWire {
                    file: *file,
                    members: members.clone(),
                    result: self.encode_sheet_wire(result)?,
                })?
            }
            Record::Regenesis {
                file,
                horizon,
                base,
                base_mode,
                dropped,
            } => {
                check_file(*file, base)?;
                encode_value(&RegenesisWire {
                    file: *file,
                    horizon: horizon.clone(),
                    base: self.encode_sheet_wire(base)?,
                    base_mode: *base_mode,
                    dropped: dropped.clone(),
                })?
            }
            Record::Drift {
                txn,
                step,
                attempt,
                image,
                exhausted,
            } => encode_value(&DriftWire {
                txn: *txn,
                step: *step,
                attempt: *attempt,
                image: image.clone(),
                exhausted: *exhausted,
            })?,
            Record::Consume { obs, by } => {
                encode_value(&ConsumeWire { obs: *obs, by: by.clone() })?
            }
            Record::Repair {
                discarded_from,
                next_lsn,
            } => encode_value(&RepairWire {
                discarded_from: *discarded_from,
                next_lsn: *next_lsn,
            })?,
            Record::Branch { branch } => encode_value(branch)?,
            Record::OpGroup { group, sheets } => {
                encode_value(&OpGroupWire {
                    group: *group,
                    sheets: sheets.clone(),
                })?
            }
            Record::BranchDelete { name } => encode_value(&BranchDeleteWire {
                name: name.clone(),
            })?,
            Record::ViewSpawn {
                view,
                name,
                parent,
                at_lsn,
                root,
            } => encode_value(&ViewSpawnWire {
                view: *view,
                name: name.clone(),
                parent: *parent,
                at_lsn: *at_lsn,
                root: root.clone(),
            })?,
            Record::ViewDrop { view, name } => encode_value(&ViewDropWire {
                view: *view,
                name: name.clone(),
            })?,
            Record::CommitFrame {
                sha,
                start_lsn,
                end_lsn,
                branch,
                message,
                amended,
            } => encode_value(&CommitFrameWire {
                sha: sha.clone(),
                start_lsn: *start_lsn,
                end_lsn: *end_lsn,
                branch: branch.clone(),
                message: message.clone(),
                amended: *amended,
            })?,
            Record::Purge {
                cut_lsn,
                redacted_files,
                redacted_sheets,
                redacted_blobs,
                rule_count,
            } => encode_value(&PurgeWire {
                cut_lsn: *cut_lsn,
                redacted_files: *redacted_files,
                redacted_sheets: *redacted_sheets,
                redacted_blobs: *redacted_blobs,
                rule_count: *rule_count,
            })?,
            Record::ViewMeta(meta) => encode_value(meta)?,
            Record::Annotation(ann) => encode_value(ann)?,
        };
        if payload.len() > u32::MAX as usize {
            return Err(RecordError::PayloadTooLarge { len: payload.len() });
        }
        Ok(EncodedRecord {
            kind: kind.code(),
            flags,
            payload,
        })
    }

    /// Decodes one record payload.
    ///
    /// Returns `Ok(None)` for an unknown *skippable* kind and an error for an
    /// unknown required kind. Known kinds advance the per-file delta state.
    pub fn decode(
        &mut self,
        kind_code: u16,
        flags: u16,
        payload: &[u8],
    ) -> Result<Option<Record>, RecordError> {
        let Some(kind) = RecordKind::from_code(kind_code) else {
            if flags & FLAG_SKIPPABLE != 0 {
                return Ok(None);
            }
            return Err(RecordError::UnknownRequiredKind { code: kind_code });
        };
        let record = match kind {
            RecordKind::Sheet => Record::Sheet(self.decode_sheet(payload)?),
            RecordKind::MaskTransition => {
                let wire: MaskTransitionWire = decode("mask-transition", payload)?;
                Record::MaskTransition {
                    view: wire.view,
                    file: wire.file,
                    on: wire.on,
                    off: wire.off,
                    txn: wire.txn,
                }
            }
            RecordKind::DirMaskTransition => {
                let wire: DirMaskTransitionWire = decode("dir-mask-transition", payload)?;
                Record::DirMaskTransition {
                    view: wire.view,
                    on: wire.on,
                    off: wire.off,
                    txn: wire.txn,
                }
            }
            RecordKind::DirOp => Record::DirOp(decode("dir-op", payload)?),
            RecordKind::TxnBegin => Record::TxnBegin(decode("txn-begin", payload)?),
            RecordKind::TxnCommit => {
                let wire: TxnCommitWire = decode("txn-commit", payload)?;
                Record::TxnCommit {
                    txn: wire.txn,
                    drift: wire.drift,
                }
            }
            RecordKind::Chapter => Record::Chapter(decode("chapter", payload)?),
            RecordKind::Import => {
                let wire: ImportWire = decode("import", payload)?;
                Record::Import {
                    txn: wire.txn,
                    git_head: wire.git_head,
                }
            }
            RecordKind::Compact => {
                let wire: CompactWire = decode("compact", payload)?;
                let result = self.decode_sheet_wire(wire.result)?;
                check_file(wire.file, &result)?;
                Record::Compact {
                    file: wire.file,
                    members: wire.members,
                    result,
                }
            }
            RecordKind::Regenesis => {
                let wire: RegenesisWire = decode("regenesis", payload)?;
                let base = self.decode_sheet_wire(wire.base)?;
                check_file(wire.file, &base)?;
                Record::Regenesis {
                    file: wire.file,
                    horizon: wire.horizon,
                    base,
                    base_mode: wire.base_mode,
                    dropped: wire.dropped,
                }
            }
            RecordKind::Drift => {
                let wire: DriftWire = decode("drift", payload)?;
                Record::Drift {
                    txn: wire.txn,
                    step: wire.step,
                    attempt: wire.attempt,
                    image: wire.image,
                    exhausted: wire.exhausted,
                }
            }
            RecordKind::Consume => {
                let wire: ConsumeWire = decode("consume", payload)?;
                Record::Consume {
                    obs: wire.obs,
                    by: wire.by,
                }
            }
            RecordKind::Repair => {
                let wire: RepairWire = decode("repair", payload)?;
                Record::Repair {
                    discarded_from: wire.discarded_from,
                    next_lsn: wire.next_lsn,
                }
            }
            RecordKind::Branch => {
                let branch: Branch = decode("branch", payload)?;
                Record::Branch { branch }
            }
            RecordKind::OpGroup => {
                let wire: OpGroupWire = decode("op-group", payload)?;
                Record::OpGroup {
                    group: wire.group,
                    sheets: wire.sheets,
                }
            }
            RecordKind::BranchDelete => {
                let wire: BranchDeleteWire = decode("branch-delete", payload)?;
                Record::BranchDelete { name: wire.name }
            }
            RecordKind::ViewSpawn => {
                let wire: ViewSpawnWire = decode("view-spawn", payload)?;
                Record::ViewSpawn {
                    view: wire.view,
                    name: wire.name,
                    parent: wire.parent,
                    at_lsn: wire.at_lsn,
                    root: wire.root,
                }
            }
            RecordKind::ViewDrop => {
                let wire: ViewDropWire = decode("view-drop", payload)?;
                Record::ViewDrop {
                    view: wire.view,
                    name: wire.name,
                }
            }
            RecordKind::CommitFrame => {
                let wire: CommitFrameWire = decode("commit-frame", payload)?;
                Record::CommitFrame {
                    sha: wire.sha,
                    start_lsn: wire.start_lsn,
                    end_lsn: wire.end_lsn,
                    branch: wire.branch,
                    message: wire.message,
                    amended: wire.amended,
                }
            }
            RecordKind::Purge => {
                let wire: PurgeWire = decode("purge", payload)?;
                Record::Purge {
                    cut_lsn: wire.cut_lsn,
                    redacted_files: wire.redacted_files,
                    redacted_sheets: wire.redacted_sheets,
                    redacted_blobs: wire.redacted_blobs,
                    rule_count: wire.rule_count,
                }
            }
            RecordKind::ViewMeta => Record::ViewMeta(decode("view-meta", payload)?),
            RecordKind::Annotation => Record::Annotation(decode("annotation", payload)?),
        };
        Ok(Some(record))
    }

    /// The current delta base for `file`'s next Sheet.
    pub fn base_for(&self, file: FileId) -> Option<&Mask> {
        self.bases.get(&file)
    }

    /// Starts a batch decode transaction. Codec changes are rolled back on
    /// [`RecordCodec::rollback_batch`].
    pub(crate) fn begin_batch(&mut self) {
        debug_assert!(!self.tracking, "nested codec batch transactions");
        self.tracking = true;
        self.undo.clear();
    }

    pub(crate) fn commit_batch(&mut self) {
        self.tracking = false;
        self.undo.clear();
    }

    pub(crate) fn rollback_batch(&mut self) {
        for (file, previous) in self.undo.drain(..).rev() {
            match previous {
                Some(mask) => {
                    self.bases.insert(file, mask);
                }
                None => {
                    self.bases.remove(&file);
                }
            }
        }
        self.tracking = false;
    }

    fn encode_sheet(&mut self, sheet: &Sheet) -> Result<Vec<u8>, RecordError> {
        let wire = self.encode_sheet_wire(sheet)?;
        encode_value(&wire)
    }

    fn encode_sheet_wire(&mut self, sheet: &Sheet) -> Result<SheetWire, RecordError> {
        let base = self.bases.get(&sheet.file_id).cloned().unwrap_or_default();
        let delta = ParentsDelta::between(&base, &sheet.parents);
        let wire = SheetWire {
            id: sheet.id,
            file_id: sheet.file_id,
            parents: delta,
            actor: sheet.actor,
            op_group: sheet.op_group,
            flags: sheet.flags,
            stale_base: sheet.stale_base.clone(),
            timestamp_ns: sheet.timestamp_ns,
            payload: sheet.payload.clone(),
        };
        self.advance(sheet);
        Ok(wire)
    }

    fn decode_sheet(&mut self, payload: &[u8]) -> Result<Sheet, RecordError> {
        let wire: SheetWire = decode("sheet", payload)?;
        self.decode_sheet_wire(wire)
    }

    fn decode_sheet_wire(&mut self, wire: SheetWire) -> Result<Sheet, RecordError> {
        let base = self.bases.get(&wire.file_id).cloned().unwrap_or_default();
        let parents = wire.parents.apply(&base);
        let sheet = Sheet {
            id: wire.id,
            file_id: wire.file_id,
            parents,
            actor: wire.actor,
            op_group: wire.op_group,
            flags: wire.flags,
            stale_base: wire.stale_base,
            timestamp_ns: wire.timestamp_ns,
            payload: wire.payload,
        };
        self.advance(&sheet);
        Ok(sheet)
    }

    fn advance(&mut self, sheet: &Sheet) {
        let mut base = sheet.parents.clone();
        base.insert(sheet.id);
        if self.tracking {
            self.undo
                .push((sheet.file_id, self.bases.get(&sheet.file_id).cloned()));
        }
        self.bases.insert(sheet.file_id, base);
    }
}

fn check_file(file: FileId, sheet: &Sheet) -> Result<(), RecordError> {
    if sheet.file_id == file {
        Ok(())
    } else {
        Err(RecordError::InconsistentSheetFile {
            record_file: file,
            sheet_file: sheet.file_id,
        })
    }
}

fn encode_value<T: Serialize>(value: &T) -> Result<Vec<u8>, RecordError> {
    postcard::to_extend(value, Vec::new()).map_err(RecordError::Encode)
}

fn decode<T: for<'de> Deserialize<'de>>(
    kind: &'static str,
    payload: &[u8],
) -> Result<T, RecordError> {
    postcard::from_bytes(payload).map_err(|err| RecordError::Decode {
        kind,
        reason: err.to_string(),
    })
}

#[derive(Serialize, Deserialize)]
struct SheetWire {
    id: SheetId,
    file_id: FileId,
    parents: ParentsDelta,
    actor: ActorId,
    op_group: Option<OpGroupId>,
    flags: SheetFlags,
    stale_base: Option<Mask>,
    timestamp_ns: u64,
    payload: SheetPayload,
}

#[derive(Serialize, Deserialize)]
struct MaskTransitionWire {
    view: ViewId,
    file: FileId,
    on: Mask,
    off: Mask,
    txn: Option<TxnId>,
}

#[derive(Serialize, Deserialize)]
struct DirMaskTransitionWire {
    view: ViewId,
    on: Mask,
    off: Mask,
    txn: Option<TxnId>,
}

#[derive(Serialize, Deserialize)]
struct TxnCommitWire {
    txn: TxnId,
    drift: Vec<RelPath>,
}

#[derive(Serialize, Deserialize)]
struct ImportWire {
    txn: TxnId,
    git_head: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct CompactWire {
    file: FileId,
    members: Mask,
    result: SheetWire,
}

#[derive(Serialize, Deserialize)]
struct RegenesisWire {
    file: FileId,
    horizon: Mask,
    base: SheetWire,
    base_mode: Option<u32>,
    dropped: Mask,
}

#[derive(Serialize, Deserialize)]
struct DriftWire {
    txn: TxnId,
    step: u32,
    attempt: u32,
    image: DriftImage,
    exhausted: bool,
}

#[derive(Serialize, Deserialize)]
struct ConsumeWire {
    obs: Lsn,
    by: ConsumeBy,
}

#[derive(Serialize, Deserialize)]
struct RepairWire {
    discarded_from: Lsn,
    next_lsn: Lsn,
}

#[derive(Serialize, Deserialize)]
struct OpGroupWire {
    group: OpGroupId,
    sheets: Vec<SheetId>,
}

#[derive(Serialize, Deserialize)]
struct BranchDeleteWire {
    name: String,
}

#[derive(Serialize, Deserialize)]
struct ViewSpawnWire {
    view: ViewId,
    name: String,
    parent: ViewId,
    at_lsn: Lsn,
    root: String,
}

#[derive(Serialize, Deserialize)]
struct ViewDropWire {
    view: ViewId,
    name: String,
}

#[derive(Serialize, Deserialize)]
struct CommitFrameWire {
    sha: String,
    start_lsn: Lsn,
    end_lsn: Lsn,
    branch: Option<String>,
    message: String,
    amended: bool,
}

#[derive(Serialize, Deserialize)]
struct PurgeWire {
    cut_lsn: Lsn,
    redacted_files: u64,
    redacted_sheets: u64,
    redacted_blobs: u64,
    rule_count: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheaf_core::chapter::ActorScope;
    use sheaf_core::dirop::{DirOpKind, EntryKind, RelPath};
    use sheaf_core::sheet::{ContentKind, PosOp};
    use sheaf_core::txn::{DirPlan, DirStep, FilePlan, MaterializeStep, TxnKind};

    fn mask(ids: &[SheetId]) -> Mask {
        ids.iter().copied().collect()
    }

    fn sheet(id: SheetId, file: FileId, parents: &[SheetId]) -> Sheet {
        Sheet {
            id,
            file_id: file,
            parents: mask(parents),
            actor: 7,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 42,
            payload: SheetPayload::TextOps(vec![PosOp::Insert {
                byte_pos: 0,
                bytes: b"hello".to_vec(),
            }]),
        }
    }

    fn rel(path: &str) -> RelPath {
        RelPath::new(path).unwrap()
    }

    fn all_records() -> Vec<Record> {
        let mut sheet2 = sheet(2, 1, &[1]);
        sheet2.payload = SheetPayload::Whole {
            blob: [9u8; 32],
            size: 11,
            kind: ContentKind::Text,
        };
        let mut sheet3 = sheet(3, 1, &[1, 2]);
        sheet3.payload = SheetPayload::Meta { mode: 0o755 };
        sheet3.flags = SheetFlags::CONFLICT;
        sheet3.stale_base = Some(mask(&[1]));
        let plan = TxnPlan {
            id: 8,
            kind: TxnKind::Capture,
            view: 2,
            files: vec![FilePlan {
                file: 1,
                off: vec![2],
                on: vec![3],
            }],
            dir: DirPlan {
                off: vec![6],
                on: vec![7],
            },
            writes: vec![MaterializeStep {
                path: rel("a.txt"),
                expect: None,
                write: None,
            }],
            dirs: vec![DirStep {
                path: rel("empty"),
                create: true,
                mode: 0o755,
            }],
        };
        vec![
            Record::Sheet(sheet(1, 1, &[])),
            Record::Sheet(sheet2),
            Record::Sheet(sheet3),
            Record::MaskTransition {
                view: 1,
                file: 1,
                on: mask(&[3]),
                off: mask(&[2, 4]),
                txn: Some(8),
            },
            Record::DirMaskTransition {
                view: 1,
                on: mask(&[6]),
                off: mask(&[5]),
                txn: None,
            },
            Record::DirOp(DirOp {
                id: 10,
                file_id: 1,
                parent: None,
                kind: DirOpKind::Link {
                    path: rel("a.txt"),
                    entry: EntryKind::File,
                },
            }),
            Record::DirOp(DirOp {
                id: 11,
                file_id: 1,
                parent: Some(10),
                kind: DirOpKind::Move {
                    from: rel("a.txt"),
                    to: rel("b.txt"),
                },
            }),
            Record::TxnBegin(plan),
            Record::TxnCommit {
                txn: 8,
                drift: vec![rel("b.txt")],
            },
            Record::Chapter(Chapter {
                id: 3,
                view_id: 1,
                label: "before refactor".to_owned(),
                scope: ActorScope::All,
                lsn: 9,
                pinned: true,
            }),
            Record::Import {
                txn: 8,
                git_head: Some("deadbeef".to_owned()),
            },
            Record::Compact {
                file: 1,
                members: mask(&[1, 2]),
                result: sheet(2, 1, &[]),
            },
            Record::Regenesis {
                file: 1,
                horizon: mask(&[1, 2]),
                base: sheet(2, 1, &[]),
                base_mode: Some(0o644),
                dropped: mask(&[1]),
            },
            Record::Branch {
                branch: Branch {
                    name: "tip-9".to_owned(),
                    view: 1,
                    at: 9,
                    masks: [(1u64, mask(&[1, 2]))].into_iter().collect(),
                    dir: mask(&[6]),
                },
            },
            Record::OpGroup {
                group: 12,
                sheets: vec![1, 2, 3],
            },
            Record::ViewMeta(ViewMetaRecord {
                view: 3,
                view_uid: "vw-0123456789abcdef".to_owned(),
                name: "exp".to_owned(),
                owner_session: Some("agent/parent".to_owned()),
                owner_actor: Some("agent/claude".to_owned()),
                owner_pid: Some(1234),
                policy: ViewPolicy::Temporary,
                purpose: Some("refactor".to_owned()),
                git_mode: ViewGitMode::StubBoundary,
                git_worktree_requested: false,
                git_fallback_reason: None,
                created_at_ns: 100,
                last_activity_ns: 200,
                delegated_workers: vec![ViewWorkerRecord {
                    worker_id: "w-1".to_owned(),
                    session: Some("agent/worker-1".to_owned()),
                    actor: Some("agent/codex".to_owned()),
                    pid: Some(5678),
                    role: Some("implementer".to_owned()),
                    attached_at_ns: 120,
                    last_seen_ns: 180,
                    active: true,
                }],
                last_verification: Some(ViewVerificationRecord {
                    passed: true,
                    at_lsn: 12,
                    view_digest: "abc".to_owned(),
                    command: "cargo test".to_owned(),
                    timestamp_ns: 190,
                    exit_code: Some(0),
                    timed_out: false,
                }),
                lifecycle_state: ViewLifecycleState::Active,
            }),
            Record::Annotation(AnnotationRecord {
                target: AnnotationTarget::Chapter(3),
                external_ref: Some("turn-1".to_owned()),
                metadata: [("source".to_owned(), "unit-test".to_owned())]
                    .into_iter()
                    .collect(),
            }),
        ]
    }

    #[test]
    fn every_kind_code_is_stable_and_unique() {
        let mut seen = std::collections::BTreeSet::new();
        for kind in RecordKind::ALL {
            assert!(seen.insert(kind.code()), "duplicate code {}", kind.code());
            assert_eq!(RecordKind::from_code(kind.code()), Some(kind));
            match kind {
                RecordKind::ViewMeta | RecordKind::Annotation => {
                    assert_eq!(kind.flags(), FLAG_SKIPPABLE);
                    assert_eq!(kind.class(), KindClass::Skippable);
                    assert!(kind.is_skippable());
                }
                _ => {
                    assert_eq!(kind.flags(), 0);
                    assert_eq!(kind.class(), KindClass::Required);
                    assert!(!kind.is_skippable());
                }
            }
            assert!(!kind.name().is_empty());
        }
        assert_eq!(RecordKind::from_code(0), None);
        assert_eq!(RecordKind::from_code(99), None);
        assert_eq!(RecordKind::Sheet.code(), 1);
        assert_eq!(RecordKind::Regenesis.code(), 10);
        assert_eq!(RecordKind::Branch.code(), 14);
        assert_eq!(RecordKind::OpGroup.code(), 15);
        assert_eq!(RecordKind::ViewMeta.code(), 21);
        assert_eq!(RecordKind::Annotation.code(), 22);
    }

    #[test]
    fn roundtrip_every_record() {
        let records = all_records();
        let mut encoder = RecordCodec::new();
        let encoded: Vec<_> = records
            .iter()
            .map(|record| encoder.encode(record).unwrap())
            .collect();
        let mut decoder = RecordCodec::new();
        for (record, encoded) in records.iter().zip(&encoded) {
            assert_eq!(encoded.kind, record.kind().code());
            assert_eq!(encoded.flags, record.kind().flags());
            let decoded = decoder
                .decode(encoded.kind, encoded.flags, &encoded.payload)
                .unwrap()
                .unwrap();
            assert_eq!(&decoded, record);
        }
    }

    #[test]
    fn parents_delta_uses_previous_parents_plus_id_as_base() {
        let mut codec = RecordCodec::new();
        let first = codec.encode(&Record::Sheet(sheet(1, 1, &[]))).unwrap();
        let wire: SheetWire = postcard::from_bytes(&first.payload).unwrap();
        assert!(wire.parents.add.is_empty());
        assert!(wire.parents.remove.is_empty());

        // The base after Sheet 1 is {1}, so a sequential child needs no delta.
        let second = codec.encode(&Record::Sheet(sheet(2, 1, &[1]))).unwrap();
        let wire: SheetWire = postcard::from_bytes(&second.payload).unwrap();
        assert!(wire.parents.add.is_empty());
        assert!(wire.parents.remove.is_empty());

        // Dropping the parent: base {1,2} -> {2} is remove [1].
        let third = codec.encode(&Record::Sheet(sheet(3, 1, &[2]))).unwrap();
        let wire: SheetWire = postcard::from_bytes(&third.payload).unwrap();
        assert!(wire.parents.add.is_empty());
        assert_eq!(wire.parents.remove, vec![1]);

        // Base after Sheet 3 is {1,2,3}; parents {1,2} re-adds 1, removes 3.
        let fourth = codec.encode(&Record::Sheet(sheet(4, 1, &[1, 2]))).unwrap();
        let wire: SheetWire = postcard::from_bytes(&fourth.payload).unwrap();
        assert_eq!(wire.parents.add, vec![1]);
        assert_eq!(wire.parents.remove, vec![3]);

        assert_eq!(codec.base_for(1), Some(&mask(&[1, 2, 4])));
    }

    #[test]
    fn files_have_independent_codec_state() {
        let mut codec = RecordCodec::new();
        codec.encode(&Record::Sheet(sheet(1, 1, &[]))).unwrap();
        let a = codec.encode(&Record::Sheet(sheet(2, 2, &[]))).unwrap();
        let wire: SheetWire = postcard::from_bytes(&a.payload).unwrap();
        assert!(wire.parents.add.is_empty());
        let b = codec.encode(&Record::Sheet(sheet(3, 1, &[1]))).unwrap();
        let wire: SheetWire = postcard::from_bytes(&b.payload).unwrap();
        assert!(wire.parents.add.is_empty());
        assert_eq!(codec.base_for(1), Some(&mask(&[1, 3])));
        assert_eq!(codec.base_for(2), Some(&mask(&[2])));
    }

    #[test]
    fn compact_and_regenesis_advance_sheet_state() {
        let mut encoder = RecordCodec::new();
        let sheets: Vec<_> = [1u64, 2]
            .into_iter()
            .map(|id| {
                encoder
                    .encode(&Record::Sheet(sheet(id, 1, &[id - 1])))
                    .unwrap()
            })
            .collect();
        let compact = encoder
            .encode(&Record::Compact {
                file: 1,
                members: mask(&[1, 2]),
                result: sheet(2, 1, &[]),
            })
            .unwrap();
        let regenesis = encoder
            .encode(&Record::Regenesis {
                file: 1,
                horizon: mask(&[2]),
                base: sheet(2, 1, &[]),
                base_mode: Some(0o755),
                dropped: mask(&[2]),
            })
            .unwrap();
        let mut decoder = RecordCodec::new();
        for encoded in &sheets {
            decoder
                .decode(encoded.kind, encoded.flags, &encoded.payload)
                .unwrap();
        }
        let decoded = decoder
            .decode(compact.kind, compact.flags, &compact.payload)
            .unwrap()
            .unwrap();
        assert_eq!(
            decoded,
            Record::Compact {
                file: 1,
                members: mask(&[1, 2]),
                result: sheet(2, 1, &[]),
            }
        );
        assert_eq!(decoder.base_for(1), Some(&mask(&[2])));
        let decoded = decoder
            .decode(regenesis.kind, regenesis.flags, &regenesis.payload)
            .unwrap()
            .unwrap();
        assert_eq!(
            decoded,
            Record::Regenesis {
                file: 1,
                horizon: mask(&[2]),
                base: sheet(2, 1, &[]),
                base_mode: Some(0o755),
                dropped: mask(&[2]),
            }
        );
    }

    #[test]
    fn inconsistent_compact_file_is_rejected() {
        let mut codec = RecordCodec::new();
        let err = codec
            .encode(&Record::Compact {
                file: 1,
                members: mask(&[]),
                result: sheet(1, 2, &[]),
            })
            .unwrap_err();
        assert!(matches!(
            err,
            RecordError::InconsistentSheetFile {
                record_file: 1,
                sheet_file: 2
            }
        ));
        let wire = CompactWire {
            file: 1,
            members: Mask::new(),
            result: SheetWire {
                id: 1,
                file_id: 2,
                parents: ParentsDelta::default(),
                actor: 0,
                op_group: None,
                flags: SheetFlags::NONE,
                stale_base: None,
                timestamp_ns: 0,
                payload: SheetPayload::Meta { mode: 0 },
            },
        };
        let bytes = postcard::to_extend(&wire, Vec::new()).unwrap();
        let err = codec
            .decode(RecordKind::Compact.code(), 0, &bytes)
            .unwrap_err();
        assert!(matches!(
            err,
            RecordError::InconsistentSheetFile {
                record_file: 1,
                sheet_file: 2
            }
        ));
    }

    #[test]
    fn unknown_kind_classification() {
        let mut codec = RecordCodec::new();
        let skipped = codec.decode(999, FLAG_SKIPPABLE, b"junk").unwrap();
        assert!(skipped.is_none());
        let err = codec.decode(999, 0, b"junk").unwrap_err();
        assert!(matches!(
            err,
            RecordError::UnknownRequiredKind { code: 999 }
        ));
        let err = codec.decode(999, 0x8000, b"junk").unwrap_err();
        assert!(matches!(
            err,
            RecordError::UnknownRequiredKind { code: 999 }
        ));
    }

    #[test]
    fn malformed_payloads_error() {
        let mut codec = RecordCodec::new();
        let err = codec
            .decode(RecordKind::Sheet.code(), 0, b"\xff\xff")
            .unwrap_err();
        assert!(matches!(err, RecordError::Decode { kind: "sheet", .. }));
        let err = codec
            .decode(RecordKind::MaskTransition.code(), 0, b"")
            .unwrap_err();
        assert!(matches!(
            err,
            RecordError::Decode {
                kind: "mask-transition",
                ..
            }
        ));
        let err = codec
            .decode(RecordKind::Compact.code(), 0, b"\x00")
            .unwrap_err();
        assert!(matches!(
            err,
            RecordError::Decode {
                kind: "compact",
                ..
            }
        ));
        let err = codec
            .decode(RecordKind::Regenesis.code(), 0, b"\x00")
            .unwrap_err();
        assert!(matches!(
            err,
            RecordError::Decode {
                kind: "regenesis",
                ..
            }
        ));
    }

    #[test]
    fn declared_lsn_only_for_identity_records() {
        let records = all_records();
        assert_eq!(records[0].declared_lsn(), Some(1));
        assert_eq!(records[5].declared_lsn(), Some(10));
        assert_eq!(records[6].declared_lsn(), Some(11));
        assert_eq!(records[7].declared_lsn(), Some(8));
        assert_eq!(records[11].declared_lsn(), None);
        assert_eq!(records[12].declared_lsn(), None);
        assert_eq!(records[13].declared_lsn(), None);
        assert_eq!(records[14].declared_lsn(), None);
    }

    #[test]
    fn rollback_batch_restores_every_file_base() {
        let s1 = sheet(1, 1, &[]);
        let s2 = sheet(2, 1, &[1]);
        let mut codec = RecordCodec::new();
        codec.begin_batch();
        codec.encode(&Record::Sheet(s1)).unwrap();
        codec.encode(&Record::Sheet(s2.clone())).unwrap();
        // Two Sheets for one file recorded an undo entry for the second one, so
        // rollback must restore (not just drop) that file's base.
        codec.rollback_batch();

        let after_rollback = codec.encode(&Record::Sheet(s2.clone())).unwrap();
        let mut fresh = RecordCodec::new();
        let expected = fresh.encode(&Record::Sheet(s2)).unwrap();
        assert_eq!(after_rollback, expected);
    }
}
