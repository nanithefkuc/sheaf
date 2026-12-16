//! Typed control protocol request parameter and response DTOs.
//!
//! All request parameter structs use `#[serde(deny_unknown_fields)]` so schema
//! mismatches fail closed with `invalid_params`, and omit `None` optional
//! fields on serialization. Response DTOs omit `deny_unknown_fields` so
//! additive server fields remain forward-compatible.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

// ---------------------------------------------------------------------------
// Request parameter DTOs (24 schemas matching `sheafd::methods`)
// ---------------------------------------------------------------------------

/// Parameters for `log`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub follow: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<String>,
}

/// Parameters for `diff`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiffParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sheet: Option<u64>,
}

/// Parameters for `recover`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RecoverParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn: Option<u64>,
}

/// Parameters for `chapter`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChapterParams {
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pinned: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at_lsn: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, String>>,
}

impl ChapterParams {
    /// Creates `chapter` params with a required label and all optional fields unset.
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            pinned: None,
            scope: None,
            at_lsn: None,
            external_ref: None,
            metadata: None,
        }
    }
}

/// Parameters for `undo` and `redo`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ToggleParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sheets: Option<Vec<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chapter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub op_group: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub all_actors: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforce_agent_policy: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_token: Option<String>,
}

/// Parameters for `rewind`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RewindParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lsn: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replace_untracked: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforce_agent_policy: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_token: Option<String>,
}

/// Parameters for `register_session`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterSessionParams {
    pub session: String,
    pub actor: String,
}

impl RegisterSessionParams {
    /// Creates `register_session` params with required session key and actor name.
    pub fn new(session: impl Into<String>, actor: impl Into<String>) -> Self {
        Self {
            session: session.into(),
            actor: actor.into(),
        }
    }
}

/// Parameters for `dirty_buffers`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirtyBuffersParams {
    pub session: String,
    pub paths: Vec<String>,
}

impl DirtyBuffersParams {
    /// Creates `dirty_buffers` params for a session and its unsaved relative paths.
    pub fn new(session: impl Into<String>, paths: Vec<String>) -> Self {
        Self {
            session: session.into(),
            paths,
        }
    }
}

/// Parameters for `draft`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftParams {
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<usize>,
}

impl DraftParams {
    /// Creates `draft` params with a required action (`put`, `list`, `get`, or `clear`).
    pub fn new(action: impl Into<String>) -> Self {
        Self {
            action: action.into(),
            session: None,
            path: None,
            text: None,
            version: None,
            index: None,
        }
    }
}

/// Parameters for `compact`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompactParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub merge_chapters: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforce_agent_policy: Option<bool>,
}

/// Parameters for `gc`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GcParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub horizon_days: Option<u64>,
}

/// Parameters for `branch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BranchParams {
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub at: Option<Value>,
}

impl BranchParams {
    /// Creates `branch` params with a required action.
    pub fn new(action: impl Into<String>) -> Self {
        Self {
            action: action.into(),
            name: None,
            new_name: None,
            at: None,
        }
    }
}

/// Parameters for `grep`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrepParams {
    pub pattern: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fixed_strings: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ignore_case: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub undone: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub history: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chapter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub all_views: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_conflicts: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

impl GrepParams {
    /// Creates `grep` params with a required search pattern and all optional fields unset.
    pub fn new(pattern: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
            fixed_strings: None,
            ignore_case: None,
            undone: None,
            history: None,
            chapter: None,
            actor: None,
            all_views: None,
            include_conflicts: None,
            since: None,
            path: None,
            limit: None,
        }
    }
}

/// Parameters for `session_summary`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SessionSummaryParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforce_agent_policy: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_all_views: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_after_s: Option<u64>,
}

/// Parameters for `view`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewParams {
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub no_git_worktree: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paths: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enforce_agent_policy: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_foreign_owner: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stale_after_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub names: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skip_unintegrated: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_all_views: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sheets: Option<Vec<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub op_groups: Option<Vec<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hunks: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_ttl_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_connection: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disconnect_grace_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<String>,
}

impl ViewParams {
    /// Creates `view` params with a required action and all optional fields unset.
    pub fn new(action: impl Into<String>) -> Self {
        Self {
            action: action.into(),
            name: None,
            no_git_worktree: None,
            path: None,
            paths: None,
            command: None,
            timeout_s: None,
            dry_run: None,
            force: None,
            verify: None,
            caller_actor: None,
            session: None,
            enforce_agent_policy: None,
            policy: None,
            purpose: None,
            owner_pid: None,
            worker_id: None,
            worker_session: None,
            worker_actor: None,
            worker_pid: None,
            role: None,
            allow_foreign_owner: None,
            reason: None,
            stale_after_s: None,
            names: None,
            skip_unintegrated: None,
            include_all_views: None,
            sheets: None,
            op_groups: None,
            hunks: None,
            plan_token: None,
            lease_id: None,
            lease_ttl_s: None,
            bind_connection: None,
            disconnect_grace_s: None,
            external_ref: None,
        }
    }
}

/// Parameters for `verify`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct VerifyParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scratch: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
}

/// Parameters for `commit`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommitParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_args: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
}

/// Parameters for `purge`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PurgeParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sheet: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regex: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delete_undecodable_quarantine: Option<bool>,
}

/// Parameters for `discard_pending`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DiscardParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<usize>,
}

/// Parameters for `up`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mount: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_place: Option<bool>,
}

/// Parameters for `down`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DownParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lazy: Option<bool>,
}

/// Parameters for `usage`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UsageParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_views: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_history: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
}

/// Parameters for `status`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StatusParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compact: Option<bool>,
}

/// Empty parameter object (`{}`) for parameterless methods (`doctor`, `reconcile`, `shutdown`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EmptyParams {}

// ---------------------------------------------------------------------------
// Response DTOs (forward-compatible: no deny_unknown_fields)
// ---------------------------------------------------------------------------

/// Result payload returned by `reconcile`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileResult {
    pub root: String,
    pub backend: String,
    #[serde(default)]
    pub lsn_before: u64,
    #[serde(default)]
    pub last_lsn: u64,
    #[serde(default)]
    pub events: u64,
    #[serde(default)]
    pub commits: u64,
    #[serde(default)]
    pub pending_events: usize,
    #[serde(default)]
    pub committed_sheets: Vec<u64>,
    #[serde(default)]
    pub committed_op_groups: Vec<u64>,
}

/// Summary of a stamped or recorded chapter.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChapterSummary {
    pub id: u64,
    pub lsn: u64,
    pub label: String,
    pub scope: Value,
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

/// Result payload returned by `chapter`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChapterResult {
    pub root: String,
    pub chapter: ChapterSummary,
}

/// Result payload returned by `register_session`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterSessionResult {
    pub root: String,
    pub session: String,
    pub actor: String,
    pub actor_id: u32,
}

/// Structured error `data` payload emitted when a `plan_token` drifts (`codes::DRIFT`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanDriftData {
    #[serde(default)]
    pub stale_plan: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drift_side: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_plan_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provided_plan_token: Option<String>,
}

/// Open conflict entry included in `status` (`open_conflicts_detail`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenConflictSummary {
    pub file_id: u64,
    #[serde(default)]
    pub path: Option<String>,
    pub sheet_id: u64,
    pub lines: [u32; 2],
}

/// Result payload returned by `status` (tailored for `compact: true`, capturing full-status fields in `extra`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusCompactResult {
    pub root: String,
    #[serde(default)]
    pub compact: bool,
    #[serde(default)]
    pub enrolled: bool,
    pub backend: String,
    #[serde(default)]
    pub daemon_running: bool,
    #[serde(default)]
    pub watching: usize,
    #[serde(default)]
    pub last_lsn: u64,
    #[serde(default)]
    pub open_conflicts: usize,
    #[serde(default)]
    pub dirty_buffers_count: usize,
    #[serde(default)]
    pub active_views_count: usize,
    #[serde(default)]
    pub commit_uncertain: bool,
    #[serde(default)]
    pub doctor_checked: bool,
    #[serde(default)]
    pub integrity: String,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Per-file toggle summary in dry-run plan results.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedFileSummary {
    pub file_id: u64,
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub sheets_off: Vec<u64>,
    #[serde(default)]
    pub sheets_on: Vec<u64>,
}

/// Directory operation toggle summary in dry-run plan results.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedDirOps {
    #[serde(default)]
    pub off: Vec<u64>,
    #[serde(default)]
    pub on: Vec<u64>,
}

/// Materialized filesystem write summary in dry-run plan results.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedWriteSummary {
    pub path: String,
    pub action: String,
}

/// Dry-run preview payload returned by `undo` / `redo` when `dry_run: true`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToggleDryRunResult {
    pub root: String,
    pub dry_run: bool,
    pub kind: String,
    pub view: u32,
    pub empty: bool,
    #[serde(default)]
    pub files: Vec<PlannedFileSummary>,
    #[serde(default)]
    pub dir_ops: PlannedDirOps,
    #[serde(default)]
    pub writes: Vec<PlannedWriteSummary>,
    #[serde(default)]
    pub actors_involved: Vec<String>,
    #[serde(default)]
    pub hazards: Vec<Value>,
    #[serde(default)]
    pub dirty_buffer_hazards: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_token: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Commit payload returned by `undo` / `redo` (and `rewind` commits).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToggleCommitResult {
    pub root: String,
    #[serde(default)]
    pub txn: Option<u64>,
    #[serde(default)]
    pub applied: Vec<String>,
    #[serde(default)]
    pub skipped: Vec<String>,
    #[serde(default)]
    pub drift: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default)]
    pub actors_involved: Vec<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Dry-run preview payload returned by `rewind` when `dry_run: true`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RewindDryRunResult {
    pub root: String,
    pub dry_run: bool,
    pub kind: String,
    pub view: u32,
    pub empty: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_lsn: Option<u64>,
    #[serde(default)]
    pub files: Vec<PlannedFileSummary>,
    #[serde(default)]
    pub dir_ops: PlannedDirOps,
    #[serde(default)]
    pub writes: Vec<PlannedWriteSummary>,
    #[serde(default)]
    pub actors_involved: Vec<String>,
    #[serde(default)]
    pub hazards: Vec<Value>,
    #[serde(default)]
    pub dirty_buffer_hazards: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_token: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Typed outcome for `undo` / `redo`: either a dry-run preview or a committed mutation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ToggleResult {
    DryRun(ToggleDryRunResult),
    Commit(ToggleCommitResult),
}

impl ToggleResult {
    /// Returns `true` if this result is a dry-run preview.
    pub fn is_dry_run(&self) -> bool {
        matches!(self, Self::DryRun(_))
    }

    /// Borrows the dry-run result, if this is a dry-run preview.
    pub fn as_dry_run(&self) -> Option<&ToggleDryRunResult> {
        match self {
            Self::DryRun(v) => Some(v),
            Self::Commit(_) => None,
        }
    }

    /// Borrows the commit result, if this mutation committed.
    pub fn as_commit(&self) -> Option<&ToggleCommitResult> {
        match self {
            Self::Commit(v) => Some(v),
            Self::DryRun(_) => None,
        }
    }

    /// Unwraps the dry-run result, returning `None` if committed.
    pub fn into_dry_run(self) -> Option<ToggleDryRunResult> {
        match self {
            Self::DryRun(v) => Some(v),
            Self::Commit(_) => None,
        }
    }

    /// Unwraps the commit result, returning `None` if dry-run.
    pub fn into_commit(self) -> Option<ToggleCommitResult> {
        match self {
            Self::Commit(v) => Some(v),
            Self::DryRun(_) => None,
        }
    }
}

/// Typed outcome for `rewind`: either a dry-run preview or a committed mutation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RewindResult {
    DryRun(RewindDryRunResult),
    Commit(ToggleCommitResult),
}

impl RewindResult {
    /// Returns `true` if this result is a dry-run preview.
    pub fn is_dry_run(&self) -> bool {
        matches!(self, Self::DryRun(_))
    }

    /// Borrows the dry-run result, if this is a dry-run preview.
    pub fn as_dry_run(&self) -> Option<&RewindDryRunResult> {
        match self {
            Self::DryRun(v) => Some(v),
            Self::Commit(_) => None,
        }
    }

    /// Borrows the commit result, if this mutation committed.
    pub fn as_commit(&self) -> Option<&ToggleCommitResult> {
        match self {
            Self::Commit(v) => Some(v),
            Self::DryRun(_) => None,
        }
    }

    /// Unwraps the dry-run result, returning `None` if committed.
    pub fn into_dry_run(self) -> Option<RewindDryRunResult> {
        match self {
            Self::DryRun(v) => Some(v),
            Self::Commit(_) => None,
        }
    }

    /// Unwraps the commit result, returning `None` if dry-run.
    pub fn into_commit(self) -> Option<ToggleCommitResult> {
        match self {
            Self::Commit(v) => Some(v),
            Self::DryRun(_) => None,
        }
    }

    /// Returns the resolved `target_lsn` when reported by the daemon.
    pub fn target_lsn(&self) -> Option<u64> {
        match self {
            Self::DryRun(dry) => dry.target_lsn,
            Self::Commit(commit) => commit.extra.get("target_lsn").and_then(Value::as_u64),
        }
    }
}

/// Result payload returned by `view` across all actions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewActionResult {
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub views: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abandoned: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Result payload returned by `log`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogResult {
    pub root: String,
    #[serde(default)]
    pub entries: Vec<Value>,
    #[serde(default)]
    pub total: usize,
    #[serde(default)]
    pub truncated: bool,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn all_optional_request_params_deserialize_empty_and_reject_unknown() {
        fn check_empty_roundtrip<T>()
        where
            T: Default + PartialEq + std::fmt::Debug + Serialize + serde::de::DeserializeOwned,
        {
            let empty = json!({});
            let parsed: T = serde_json::from_value(empty.clone()).unwrap();
            assert_eq!(parsed, T::default());
            assert_eq!(serde_json::to_value(&parsed).unwrap(), empty);

            let extra = json!({ "unexpected_extra_field": true });
            assert!(serde_json::from_value::<T>(extra).is_err());
        }

        check_empty_roundtrip::<LogParams>();
        check_empty_roundtrip::<DiffParams>();
        check_empty_roundtrip::<RecoverParams>();
        check_empty_roundtrip::<ToggleParams>();
        check_empty_roundtrip::<RewindParams>();
        check_empty_roundtrip::<CompactParams>();
        check_empty_roundtrip::<GcParams>();
        check_empty_roundtrip::<SessionSummaryParams>();
        check_empty_roundtrip::<VerifyParams>();
        check_empty_roundtrip::<CommitParams>();
        check_empty_roundtrip::<PurgeParams>();
        check_empty_roundtrip::<DiscardParams>();
        check_empty_roundtrip::<UpParams>();
        check_empty_roundtrip::<DownParams>();
        check_empty_roundtrip::<UsageParams>();
        check_empty_roundtrip::<StatusParams>();
        check_empty_roundtrip::<EmptyParams>();
    }

    #[test]
    fn required_field_request_params_stay_strict_and_omit_none() {
        assert!(serde_json::from_value::<ChapterParams>(json!({})).is_err());
        assert!(serde_json::from_value::<RegisterSessionParams>(json!({"session": "s"})).is_err());
        assert!(serde_json::from_value::<DirtyBuffersParams>(json!({"session": "s"})).is_err());
        assert!(serde_json::from_value::<DraftParams>(json!({})).is_err());
        assert!(serde_json::from_value::<BranchParams>(json!({})).is_err());
        assert!(serde_json::from_value::<GrepParams>(json!({})).is_err());
        assert!(serde_json::from_value::<ViewParams>(json!({})).is_err());

        // Unknown fields must still be rejected even when required fields are present.
        assert!(
            serde_json::from_value::<ChapterParams>(json!({"label": "v1", "bogus": 1})).is_err()
        );
        assert!(
            serde_json::from_value::<ViewParams>(json!({"action": "list", "bogus": 1})).is_err()
        );

        let mut chapter = ChapterParams::new("before-refactor");
        chapter.at_lsn = Some(42);
        chapter.external_ref = Some("gh-123".into());
        chapter.metadata = Some(BTreeMap::from([("agent".into(), "codex".into())]));
        let val = serde_json::to_value(&chapter).unwrap();
        assert_eq!(
            val,
            json!({
                "label": "before-refactor",
                "at_lsn": 42,
                "external_ref": "gh-123",
                "metadata": { "agent": "codex" }
            })
        );
        assert_eq!(serde_json::from_value::<ChapterParams>(val).unwrap(), chapter);

        let view = ViewParams {
            name: Some("worker-a".into()),
            lease_id: Some("lease-9".into()),
            lease_ttl_s: Some(300),
            bind_connection: Some(true),
            disconnect_grace_s: Some(15),
            external_ref: Some("task-7".into()),
            ..ViewParams::new("spawn")
        };
        let view_json = serde_json::to_value(&view).unwrap();
        assert!(view_json.get("dry_run").is_none());
        assert_eq!(
            serde_json::from_value::<ViewParams>(view_json).unwrap(),
            view
        );
    }

    #[test]
    fn phase_a_param_additions_round_trip() {
        let log = LogParams {
            external_ref: Some("pr-8".into()),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(&log).unwrap(),
            json!({ "external_ref": "pr-8" })
        );

        let toggle = ToggleParams {
            sheets: Some(vec![3, 4]),
            plan_token: Some("tok-abc".into()),
            ..Default::default()
        };
        assert_eq!(
            serde_json::from_value::<ToggleParams>(serde_json::to_value(&toggle).unwrap()).unwrap(),
            toggle
        );

        let rewind = RewindParams {
            lsn: Some(10),
            plan_token: Some("tok-rew".into()),
            ..Default::default()
        };
        assert_eq!(
            serde_json::from_value::<RewindParams>(serde_json::to_value(&rewind).unwrap()).unwrap(),
            rewind
        );
    }

    #[test]
    fn response_dtos_decode_actual_daemon_fixtures_with_forward_compat() {
        let compact_fixture = json!({
            "root": "/repo",
            "compact": true,
            "enrolled": true,
            "backend": "watcher",
            "daemon_running": true,
            "watching": 12,
            "last_lsn": 45,
            "open_conflicts": 1,
            "dirty_buffers_count": 2,
            "active_views_count": 1,
            "commit_uncertain": false,
            "doctor_checked": false,
            "integrity": "unchecked",
            "future_additive_field": "kept-in-extra"
        });
        let status: StatusCompactResult = serde_json::from_value(compact_fixture).unwrap();
        assert!(status.compact);
        assert_eq!(status.last_lsn, 45);
        assert_eq!(
            status.extra.get("future_additive_field"),
            Some(&json!("kept-in-extra"))
        );

        let conflict_fixture = json!({
            "file_id": 3,
            "path": "src/lib.rs",
            "sheet_id": 19,
            "lines": [10, 24]
        });
        let conflict: OpenConflictSummary = serde_json::from_value(conflict_fixture).unwrap();
        assert_eq!(conflict.lines, [10, 24]);
        assert_eq!(conflict.path.as_deref(), Some("src/lib.rs"));

        // Existing sheafd watcher reconcile fixture (without Phase A fields).
        let reconcile_cur = json!({
            "root": "/repo",
            "backend": "watcher",
            "events": 3,
            "commits": 1,
            "pending_events": 0
        });
        let rec: ReconcileResult = serde_json::from_value(reconcile_cur).unwrap();
        assert_eq!(rec.commits, 1);
        assert!(rec.committed_sheets.is_empty());

        // Phase A reconcile fixture.
        let reconcile_phase_a = json!({
            "root": "/repo",
            "backend": "fuse",
            "lsn_before": 10,
            "last_lsn": 13,
            "events": 3,
            "commits": 2,
            "pending_events": 0,
            "committed_sheets": [11, 13],
            "committed_op_groups": [11]
        });
        let rec_a: ReconcileResult = serde_json::from_value(reconcile_phase_a).unwrap();
        assert_eq!(rec_a.lsn_before, 10);
        assert_eq!(rec_a.committed_sheets, vec![11, 13]);

        let chapter_fixture = json!({
            "root": "/repo",
            "chapter": {
                "id": 7,
                "lsn": 20,
                "label": "pre-edit",
                "scope": "all",
                "pinned": true
            }
        });
        let chap: ChapterResult = serde_json::from_value(chapter_fixture).unwrap();
        assert_eq!(chap.chapter.id, 7);
        assert!(chap.chapter.metadata.is_empty());

        let drift: PlanDriftData =
            serde_json::from_value(json!({ "stale_plan": true, "drift_side": "source" })).unwrap();
        assert!(drift.stale_plan);
        assert_eq!(drift.drift_side.as_deref(), Some("source"));

        let dry_toggle: ToggleResult = serde_json::from_value(json!({
            "root": "/repo",
            "dry_run": true,
            "kind": "undo",
            "view": 0,
            "empty": false,
            "files": [{"file_id": 1, "path": "a.txt", "sheets_off": [5], "sheets_on": []}],
            "dir_ops": {"off": [], "on": []},
            "writes": [{"path": "a.txt", "action": "modify"}],
            "actors_involved": ["human"],
            "hazards": [],
            "dirty_buffer_hazards": []
        }))
        .unwrap();
        assert!(dry_toggle.is_dry_run());

        let commit_toggle: ToggleResult = serde_json::from_value(json!({
            "root": "/repo",
            "txn": 22,
            "applied": ["a.txt"],
            "skipped": [],
            "drift": [],
            "actors_involved": ["human"]
        }))
        .unwrap();
        assert_eq!(commit_toggle.as_commit().unwrap().txn, Some(22));

        let rewind_commit: RewindResult = serde_json::from_value(json!({
            "root": "/repo",
            "txn": null,
            "applied": [],
            "skipped": [],
            "drift": [],
            "note": "already at the requested state",
            "target_lsn": 10,
            "actors_involved": []
        }))
        .unwrap();
        assert_eq!(rewind_commit.target_lsn(), Some(10));

        let view_apply: ViewActionResult = serde_json::from_value(json!({
            "root": "/repo",
            "view": "agent-1",
            "selective": true,
            "plan_token": "tok-1",
            "txn": 30,
            "applied": ["src/main.rs"]
        }))
        .unwrap();
        assert_eq!(view_apply.plan_token.as_deref(), Some("tok-1"));
        assert_eq!(view_apply.extra.get("selective"), Some(&json!(true)));
    }
}
