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
// Request parameter DTOs (matching `sheafd::methods`)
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expand: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kinds: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_unchanged: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_content: Option<bool>,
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
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChapterParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uncommitted_only: Option<bool>,
}

impl ChapterParams {
    /// Creates `chapter` stamp params with a label and all optional fields unset.
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            action: None,
            label: Some(label.into()),
            pinned: None,
            scope: None,
            at_lsn: None,
            external_ref: None,
            metadata: None,
            limit: None,
            uncommitted_only: None,
        }
    }

    /// Creates read-only `chapter` list params.
    pub fn list() -> Self {
        Self {
            action: Some("list".to_owned()),
            ..Self::default()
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
    pub actor: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reset_paths: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub keep_diverged: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child: Option<String>,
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
            from: None,
            reset_paths: None,
            keep_diverged: None,
            actor: None,
            child: None,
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

/// One explicit group of Chapters to squash into a single Git commit inside
/// [`CommitParams::chapter_groups`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommitChapterGroup {
    pub chapters: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chapters: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chapter_groups: Option<Vec<CommitChapterGroup>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub all_actors: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compact_chapters: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub squash_history: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_staged: Option<bool>,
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

/// Expected path and BLAKE3 content digest pair for `reconcile_and_attribute`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedWrite {
    pub path: String,
    pub blake3: String,
}

impl ExpectedWrite {
    /// Creates an expected write assertion with relative `path` and hex `blake3` digest.
    pub fn new(path: impl Into<String>, blake3: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            blake3: blake3.into(),
        }
    }
}

/// Parameters for `reconcile_and_attribute`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconcileAndAttributeParams {
    pub actor: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    pub expected_writes: Vec<ExpectedWrite>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_deletes: Option<Vec<String>>,
}

impl ReconcileAndAttributeParams {
    /// Creates `reconcile_and_attribute` params with required actor and expected writes.
    pub fn new(actor: impl Into<String>, expected_writes: Vec<ExpectedWrite>) -> Self {
        Self {
            actor: actor.into(),
            session: None,
            expected_writes,
            expected_deletes: None,
        }
    }
}

/// Parameters for `attribution_lease`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttributionLeaseParams {
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl_s: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_scan: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bind_connection: Option<bool>,
}

impl AttributionLeaseParams {
    /// Creates `attribution_lease` params with a required action and all optional fields unset.
    pub fn new(action: impl Into<String>) -> Self {
        Self {
            action: action.into(),
            actor: None,
            session: None,
            lease_id: None,
            ttl_s: None,
            full_scan: None,
            bind_connection: None,
        }
    }
}

/// Parameters for `subscribe`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubscribeParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub roots: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub events: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_lsn: Option<u64>,
}

/// One operation entry inside [`UndoBatchParams`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UndoBatchOperation {
    pub root: String,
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

impl UndoBatchOperation {
    /// Creates an `undo_batch` operation targeting `root` with all toggle options unset.
    pub fn new(root: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            sheets: None,
            chapter: None,
            op_group: None,
            path: None,
            all_actors: None,
            force: None,
            dry_run: None,
            caller_actor: None,
            session: None,
            enforce_agent_policy: None,
            plan_token: None,
        }
    }
}

/// Parameters for `undo_batch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UndoBatchParams {
    pub operations: Vec<UndoBatchOperation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
}

impl UndoBatchParams {
    /// Creates `undo_batch` params with required operations and `dry_run` unset.
    pub fn new(operations: Vec<UndoBatchOperation>) -> Self {
        Self {
            operations,
            dry_run: None,
        }
    }
}

/// Parameters for `hub_enroll`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubEnrollParams {
    pub root: String,
}

impl HubEnrollParams {
    /// Creates `hub_enroll` params for `root`.
    pub fn new(root: impl Into<String>) -> Self {
        Self { root: root.into() }
    }
}

/// Parameters for `hub_detach`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubDetachParams {
    pub root: String,
}

impl HubDetachParams {
    /// Creates `hub_detach` params for `root`.
    pub fn new(root: impl Into<String>) -> Self {
        Self { root: root.into() }
    }
}

/// Parameters for `hub_status`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HubStatusParams {}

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
    pub view: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collapsed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_ref: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

/// Result payload returned by `chapter`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ChapterResult {
    Stamp { root: String, chapter: ChapterSummary },
    List {
        root: String,
        chapters: Vec<ChapterSummary>,
        total: usize,
        truncated: bool,
    },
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

/// Result payload returned by `reconcile_and_attribute`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileAndAttributeResult {
    pub root: String,
    pub attributed_sheets: Vec<u64>,
    pub attributed_paths: Vec<String>,
    #[serde(default)]
    pub unmatched_paths: Vec<String>,
    #[serde(default)]
    pub deleted_paths: Vec<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Result payload returned by `attribution_lease`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributionLeaseResult {
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub trusted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_actor: Option<String>,
    #[serde(default)]
    pub attributed_sheets: Vec<u64>,
    #[serde(default)]
    pub ambiguous_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub downgrade_reason: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Result payload returned by `view` (`action: "refresh"`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewRefreshResult {
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    pub name: String,
    #[serde(default)]
    pub view_id: u32,
    #[serde(default)]
    pub dry_run: bool,
    #[serde(default)]
    pub refreshed_paths: Vec<String>,
    #[serde(default)]
    pub removed_paths: Vec<String>,
    #[serde(default)]
    pub reset_paths: Vec<String>,
    #[serde(default)]
    pub kept_diverged_paths: Vec<String>,
    #[serde(default)]
    pub unchanged_count: usize,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Streaming event frame emitted over an open `subscribe` connection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamEvent {
    pub version: u32,
    pub event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lsn: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped: Option<u64>,
    #[serde(default)]
    pub data: Value,
}

/// Result payload returned by `undo_batch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UndoBatchResult {
    pub dry_run: bool,
    pub results: Vec<Value>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Parameters for hub `lsn_snapshot`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LsnSnapshotParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub roots: Option<Vec<String>>,
}

/// Per-root snapshot entry returned by hub `lsn_snapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LsnSnapshotEntry {
    pub root: String,
    pub state: String,
    pub last_lsn: u64,
    pub backend: String,
    pub pending_events: usize,
    pub open_conflicts: usize,
    pub dirty_buffers_count: usize,
    pub commit_uncertain: bool,
}

/// Result payload returned by hub `lsn_snapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LsnSnapshotResult {
    pub roots: Vec<LsnSnapshotEntry>,
}

/// Parameters for hub `reconcile_batch`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReconcileBatchParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub roots: Option<Vec<String>>,
}

/// Per-root result entry returned by hub `reconcile_batch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileBatchEntry {
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<ReconcileResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<crate::RpcError>,
}

/// Result payload returned by hub `reconcile_batch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileBatchResult {
    pub roots: Vec<ReconcileBatchEntry>,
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
        check_empty_roundtrip::<SubscribeParams>();
        check_empty_roundtrip::<HubStatusParams>();
    }

    #[test]
    fn required_field_request_params_stay_strict_and_omit_none() {
        assert!(serde_json::from_value::<ChapterParams>(json!({"bogus": 1})).is_err());
        assert_eq!(
            serde_json::from_value::<ChapterParams>(json!({"action": "list"})).unwrap(),
            ChapterParams::list()
        );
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
        let ChapterResult::Stamp { chapter, .. } = serde_json::from_value(chapter_fixture).unwrap()
        else { panic!("expected a stamped chapter") };
        assert_eq!(chapter.id, 7);
        assert!(chapter.metadata.is_empty());
        assert!(serde_json::from_value::<ChapterResult>(json!({"root": "/repo"})).is_err());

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

    #[test]
    fn phase_b_request_and_response_dtos_round_trip_and_validate() {
        // P6: reconcile_and_attribute + attribution_lease
        assert!(serde_json::from_value::<ExpectedWrite>(json!({"path": "a.rs"})).is_err());
        assert!(
            serde_json::from_value::<ExpectedWrite>(
                json!({"path": "a.rs", "blake3": "abcd", "extra": 1})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<ReconcileAndAttributeParams>(json!({"actor": "codex"})).is_err()
        );
        assert!(
            serde_json::from_value::<ReconcileAndAttributeParams>(json!({
                "actor": "codex",
                "expected_writes": [],
                "unknown": true
            }))
            .is_err()
        );

        let mut rec_attr = ReconcileAndAttributeParams::new(
            "agent/codex",
            vec![ExpectedWrite::new("src/lib.rs", "deadbeef")],
        );
        rec_attr.session = Some("sess-1".into());
        rec_attr.expected_deletes = Some(vec!["old.rs".into()]);
        let rec_attr_json = serde_json::to_value(&rec_attr).unwrap();
        assert_eq!(
            rec_attr_json,
            json!({
                "actor": "agent/codex",
                "session": "sess-1",
                "expected_writes": [{"path": "src/lib.rs", "blake3": "deadbeef"}],
                "expected_deletes": ["old.rs"]
            })
        );
        assert_eq!(
            serde_json::from_value::<ReconcileAndAttributeParams>(rec_attr_json).unwrap(),
            rec_attr
        );

        let rec_attr_min = ReconcileAndAttributeParams::new("human", vec![]);
        let rec_attr_min_json = serde_json::to_value(&rec_attr_min).unwrap();
        assert!(rec_attr_min_json.get("session").is_none());
        assert!(rec_attr_min_json.get("expected_deletes").is_none());

        let rec_attr_res: ReconcileAndAttributeResult = serde_json::from_value(json!({
            "root": "/repo",
            "attributed_sheets": [11, 12],
            "attributed_paths": ["src/lib.rs"],
            "future_field": 99
        }))
        .unwrap();
        assert_eq!(rec_attr_res.attributed_sheets, vec![11, 12]);
        assert!(rec_attr_res.unmatched_paths.is_empty());
        assert!(rec_attr_res.deleted_paths.is_empty());
        assert_eq!(rec_attr_res.extra.get("future_field"), Some(&json!(99)));

        assert!(serde_json::from_value::<AttributionLeaseParams>(json!({})).is_err());
        assert!(
            serde_json::from_value::<AttributionLeaseParams>(
                json!({"action": "begin", "extra": 1})
            )
            .is_err()
        );
        let mut lease = AttributionLeaseParams::new("begin");
        lease.actor = Some("agent/codex".into());
        lease.session = Some("sess-2".into());
        lease.lease_id = Some("lease-1".into());
        lease.ttl_s = Some(60);
        lease.full_scan = Some(true);
        lease.bind_connection = Some(true);
        let lease_json = serde_json::to_value(&lease).unwrap();
        assert_eq!(
            serde_json::from_value::<AttributionLeaseParams>(lease_json).unwrap(),
            lease
        );

        let lease_res: AttributionLeaseResult = serde_json::from_value(json!({
            "root": "/repo",
            "action": "commit",
            "lease_id": "lease-1",
            "active": false,
            "trusted": false,
            "actor": "agent/codex",
            "effective_actor": "human",
            "attributed_sheets": [15],
            "ambiguous_paths": ["src/main.rs"],
            "downgrade_reason": "concurrent_external_write",
            "extra_metric": 3
        }))
        .unwrap();
        assert_eq!(lease_res.attributed_sheets, vec![15]);
        assert_eq!(
            lease_res.downgrade_reason.as_deref(),
            Some("concurrent_external_write")
        );
        assert_eq!(lease_res.extra.get("extra_metric"), Some(&json!(3)));

        // P7: ViewParams refresh fields + ViewRefreshResult
        let view_refresh = ViewParams {
            name: Some("worker-1".into()),
            from: Some(json!({"lsn": 42})),
            reset_paths: Some(vec!["src/a.rs".into()]),
            keep_diverged: Some(true),
            ..ViewParams::new("refresh")
        };
        let view_refresh_json = serde_json::to_value(&view_refresh).unwrap();
        assert_eq!(
            serde_json::from_value::<ViewParams>(view_refresh_json).unwrap(),
            view_refresh
        );

        let refresh_res: ViewRefreshResult = serde_json::from_value(json!({
            "root": "/repo",
            "action": "refresh",
            "name": "worker-1",
            "view_id": 2,
            "dry_run": false,
            "refreshed_paths": ["src/b.rs"],
            "removed_paths": ["src/old.rs"],
            "reset_paths": ["src/a.rs"],
            "kept_diverged_paths": ["src/c.rs"],
            "unchanged_count": 10,
            "additive": "ok"
        }))
        .unwrap();
        assert_eq!(refresh_res.view_id, 2);
        assert_eq!(refresh_res.unchanged_count, 10);
        assert_eq!(refresh_res.extra.get("additive"), Some(&json!("ok")));

        // P8: CommitParams + LogParams extensions
        let commit = CommitParams {
            chapters: Some(vec!["c1".into(), "c2".into()]),
            mode: Some("squash".into()),
            all_actors: Some(true),
            compact_chapters: Some(true),
            squash_history: Some(false),
            allow_staged: Some(true),
            ..Default::default()
        };
        let commit_json = serde_json::to_value(&commit).unwrap();
        assert_eq!(
            serde_json::from_value::<CommitParams>(commit_json).unwrap(),
            commit
        );

        let log = LogParams {
            expand: Some(true),
            ..Default::default()
        };
        let log_json = serde_json::to_value(&log).unwrap();
        assert_eq!(log_json, json!({ "expand": true }));
        assert_eq!(serde_json::from_value::<LogParams>(log_json).unwrap(), log);

        // P9: subscribe, StreamEvent, undo_batch, hub_*
        let sub = SubscribeParams {
            roots: Some(vec!["/repo-a".into()]),
            events: Some(vec!["sheet_committed".into()]),
            since_lsn: Some(12),
        };
        let sub_json = serde_json::to_value(&sub).unwrap();
        assert_eq!(
            serde_json::from_value::<SubscribeParams>(sub_json).unwrap(),
            sub
        );

        let ev: StreamEvent = serde_json::from_value(json!({
            "version": 2,
            "event": "lagged",
            "dropped": 7
        }))
        .unwrap();
        assert_eq!(ev.version, 2);
        assert_eq!(ev.event, "lagged");
        assert_eq!(ev.dropped, Some(7));
        assert_eq!(ev.data, Value::Null);

        assert!(serde_json::from_value::<UndoBatchOperation>(json!({})).is_err());
        assert!(
            serde_json::from_value::<UndoBatchOperation>(json!({"root": "/r", "bogus": 1}))
                .is_err()
        );
        assert!(serde_json::from_value::<UndoBatchParams>(json!({})).is_err());
        assert!(
            serde_json::from_value::<UndoBatchParams>(json!({"operations": [], "bogus": 1}))
                .is_err()
        );

        let op = UndoBatchOperation {
            sheets: Some(vec![1, 2]),
            plan_token: Some("tok-batch".into()),
            ..UndoBatchOperation::new("/repo-a")
        };
        let mut batch = UndoBatchParams::new(vec![op]);
        batch.dry_run = Some(true);
        let batch_json = serde_json::to_value(&batch).unwrap();
        assert_eq!(
            serde_json::from_value::<UndoBatchParams>(batch_json).unwrap(),
            batch
        );

        let batch_res: UndoBatchResult = serde_json::from_value(json!({
            "dry_run": true,
            "results": [{"root": "/repo-a", "empty": false}],
            "txn": 55
        }))
        .unwrap();
        assert!(batch_res.dry_run);
        assert_eq!(batch_res.results.len(), 1);
        assert_eq!(batch_res.extra.get("txn"), Some(&json!(55)));

        assert!(serde_json::from_value::<HubEnrollParams>(json!({})).is_err());
        assert!(
            serde_json::from_value::<HubEnrollParams>(json!({"root": "/r", "extra": 1})).is_err()
        );
        let enroll = HubEnrollParams::new("/repo-a");
        assert_eq!(
            serde_json::from_value::<HubEnrollParams>(serde_json::to_value(&enroll).unwrap())
                .unwrap(),
            enroll
        );

        assert!(serde_json::from_value::<HubDetachParams>(json!({})).is_err());
        assert!(
            serde_json::from_value::<HubDetachParams>(json!({"root": "/r", "extra": 1})).is_err()
        );
        let detach = HubDetachParams::new("/repo-a");
        assert_eq!(
            serde_json::from_value::<HubDetachParams>(serde_json::to_value(&detach).unwrap())
                .unwrap(),
            detach
        );
    }
}
