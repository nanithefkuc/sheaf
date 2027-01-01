//! MCP stdio JSON-RPC 2.0 server (design §7).
//!
//! Read tools are always enabled. Mutating tools require
//! `SHEAF_MCP_ALLOW_WRITE=1` in the server's environment; without it the
//! server exposes only the read-only tool set and rejects mutations by
//! construction.
//!
//! When write mode is enabled, the server establishes a session key
//! (`SHEAF_SESSION` or `agent/mcp-<pid>`) and actor (`SHEAF_ACTOR` or
//! `agent/mcp`), registers the session with `sheafd`, and attaches
//! `caller_actor`, `session`, and `enforce_agent_policy: true` to every
//! history-mutating request so `[agents].may_undo_actors` is enforced on the
//! final plan (never bypassed by `force`).
//!
//! Supports two root modes:
//! - **Pinned (`run(&root)`):** bound to one validated v2 repository at startup.
//! - **Dynamic (`run_dynamic()`):** resolves the nearest v2 store per tool call
//!   from an optional `root` argument (or current working directory), while
//!   still strictly refusing legacy v1 or uninitialized directories.
//!
//! stdout carries JSON-RPC messages only. All diagnostics go to stderr via
//! tracing. Notifications never receive a response; malformed input produces
//! an explicit parse error.

use std::collections::HashSet;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};
use sheaf_protocol::{PROTOCOL_VERSION, Request, Response, call, endpoint_display};
use sheaf_store::discover::{
    DEFAULT_DISCOVER_DEPTH, DEFAULT_DISCOVER_ENTRIES, DEFAULT_DISCOVER_REPOS, DiscoverOptions,
    RepoKind, discover_repos,
};
use sheaf_store::format::{StoreProbe, probe};
use sheaf_store::fs::RealFs;
use sheaf_store::store::Store;

/// MCP protocol version this server speaks.
pub const MCP_PROTOCOL_VERSION: &str = "2025-06-18";
/// Largest accepted input line; longer lines are rejected explicitly.
pub const MAX_INPUT_LINE_BYTES: usize = 1 << 20;

#[derive(Clone, Debug)]
struct ServerConfig {
    allow_write: bool,
    actor: String,
    session: String,
    dynamic_root: bool,
}

impl ServerConfig {
    fn from_env(dynamic_root: bool) -> Self {
        let allow_write = std::env::var("SHEAF_MCP_ALLOW_WRITE").as_deref() == Ok("1");
        let explicit_session = std::env::var("SHEAF_SESSION")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let per_session_actor =
            std::env::var("SHEAF_MCP_PER_SESSION_ACTOR").as_deref() == Ok("1");
        let actor = std::env::var("SHEAF_ACTOR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                if let Some(ref s) = explicit_session {
                    if s.starts_with("agent/") {
                        s.clone()
                    } else {
                        format!("agent/{s}")
                    }
                } else if per_session_actor {
                    format!("agent/mcp-{}", std::process::id())
                } else {
                    "agent/mcp".to_owned()
                }
            });
        let session = explicit_session
            .unwrap_or_else(|| format!("agent/mcp-{}", std::process::id()));
        ServerConfig {
            allow_write,
            actor,
            session,
            dynamic_root,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArgType {
    String,
    Integer,
    Boolean,
    IntegerArray,
    StringArray,
    StringMap,
    RefOrInteger,
    ChapterGroupArray,
    Enum(&'static [&'static str]),
}

struct ArgSpec {
    name: &'static str,
    kind: ArgType,
    required: bool,
    description: &'static str,
}

impl ArgSpec {
    fn schema(&self) -> Value {
        let mut s = match self.kind {
            ArgType::String => json!({ "type": "string" }),
            ArgType::Integer => json!({ "type": "integer", "minimum": 0 }),
            ArgType::Boolean => json!({ "type": "boolean" }),
            ArgType::IntegerArray => json!({
                "type": "array",
                "items": { "type": "integer", "minimum": 0 },
            }),
            ArgType::StringArray => json!({
                "type": "array",
                "items": { "type": "string" },
            }),
            ArgType::StringMap => json!({
                "type": "object",
                "additionalProperties": { "type": "string" },
            }),
            ArgType::RefOrInteger => json!({
                "oneOf": [
                    { "type": "integer", "minimum": 0 },
                    { "type": "string" }
                ]
            }),
            ArgType::ChapterGroupArray => json!({
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "chapters": { "type": "array", "items": { "type": "string" } },
                        "message": { "type": "string" }
                    },
                    "required": ["chapters"],
                    "additionalProperties": false
                }
            }),
            ArgType::Enum(values) => json!({
                "type": "string",
                "enum": values,
            }),
        };
        s["description"] = json!(self.description);
        s
    }
}

#[derive(Clone, Copy)]
struct ToolAnnotations {
    read_only: bool,
    destructive: bool,
    idempotent: bool,
    open_world: bool,
}

impl ToolAnnotations {
    const READ_ONLY: Self = Self {
        read_only: true,
        destructive: false,
        idempotent: true,
        open_world: false,
    };
    const ISSUE_LOCAL_DRAFT: Self = Self {
        read_only: false,
        destructive: false,
        idempotent: true,
        open_world: false,
    };
    const ISSUE_PUBLISH: Self = Self {
        read_only: false,
        destructive: false,
        idempotent: true,
        open_world: true,
    };
    const WRITE_SAFE: Self = Self {
        read_only: false,
        destructive: false,
        idempotent: false,
        open_world: false,
    };
    const WRITE_DESTRUCTIVE: Self = Self {
        read_only: false,
        destructive: true,
        idempotent: false,
        open_world: false,
    };

    fn to_json(self) -> Value {
        json!({
            "readOnlyHint": self.read_only,
            "destructiveHint": self.destructive,
            "idempotentHint": self.idempotent,
            "openWorldHint": self.open_world,
        })
    }
}

struct Tool {
    name: &'static str,
    method: &'static str,
    description: &'static str,
    args: Vec<ArgSpec>,
    /// Whether this tool enforces agent actor policy on the final plan.
    enforce_policy: bool,
    annotations: ToolAnnotations,
}

fn read_only_tools() -> Vec<Tool> {
    vec![
        Tool {
            name: "sheaf_v2_status",
            method: "status",
            description: "Inspect store and daemon status: active backend (watcher/fuse), last LSN, watched file count, chapters, branches, open conflicts, guarded dirty editor buffers, and pending capture queue.",
            args: vec![ArgSpec {
                name: "compact",
                kind: ArgType::Boolean,
                required: false,
                description: "When true, return a compact bounded readiness summary with `doctor_checked: false` and `integrity: \"unchecked\"`.",
            }],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_log",
            method: "log",
            description: "List recorded timeline history newest-first: Sheets (with [ON]/[OFF] state, actor, diff stats, stale/conflict flags), DirOps, Chapters, Branches, and Git commit frames.",
            args: vec![
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional repo-relative file or directory path prefix filter.",
                },
                ArgSpec {
                    name: "limit",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Maximum entries to return (default 200, max 10000).",
                },
                ArgSpec {
                    name: "follow",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "When true with `path`, follow file identity across renames.",
                },
                ArgSpec {
                    name: "git_branch",
                    kind: ArgType::String,
                    required: false,
                    description: "Filter entries to spans covered by Git commit frames on this branch.",
                },
                ArgSpec {
                    name: "external_ref",
                    kind: ArgType::String,
                    required: false,
                    description: "Filter entries by annotation `external_ref` prefix.",
                },
                ArgSpec {
                    name: "expand",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "When true, unfold Chapters collapsed under Git commit frames as top-level timeline entries.",
                },
                ArgSpec {
                    name: "kinds",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "Optional filter restricting returned entry kinds to any subset of `sheet`, `dirop`, `chapter`, `branch`, `commit_frame`.",
                },
                ArgSpec {
                    name: "actor",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional actor filter matching exact actor or dotted child actors (e.g. `agent/s1` matches `agent/s1.w1`).",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_diff",
            method: "diff",
            description: "Compute unified diffs and projected text images either between two timeline refs (`from`..`to`) or for one exact Sheet (`sheet`, comparing `sheet.parents` vs `sheet.parents ∪ {sheet}`).",
            args: vec![
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional repo-relative path prefix filter (used with `from`/`to`).",
                },
                ArgSpec {
                    name: "from",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "Start timeline ref: integer LSN, \"@\", \"@~N\", \"chapter:<label>\", \"branch:<name>\", or relative time (e.g. \"10 minutes ago\"). Defaults to 0 (genesis).",
                },
                ArgSpec {
                    name: "to",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "End timeline ref (same syntax as `from`). Defaults to latest LSN.",
                },
                ArgSpec {
                    name: "sheet",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Exact SheetId to inspect (`before` = sheet parents, `after` = parents ∪ {sheet}); works even for undone [OFF] Sheets and multi-file transactions.",
                },
                ArgSpec {
                    name: "include_unchanged",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "When true, include unchanged files in range diffs (defaults to false).",
                },
                ArgSpec {
                    name: "include_content",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "When false, omit inline `before`/`after` file text to keep large range diffs compact (defaults to true).",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_doctor",
            method: "doctor",
            description: "Run a read-only store integrity sweep verifying WAL framing, blobs, pending transactions, and preserved orphan staging archives.",
            args: vec![],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_recover",
            method: "recover",
            description: "Read/export recoverable bytes from the volatile recovery ring (by `path`) or staging/orphan archives (by `txn`). Never modifies worktree files.",
            args: vec![
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Repo-relative path to peek in the volatile recovery ring.",
                },
                ArgSpec {
                    name: "txn",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Transaction id whose staging or orphan archive artifacts to inspect.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_grep",
            method: "grep",
            description: "Time-travel full-text regex or literal search across live, historical, undone, overwritten, and overlay View states using the trigram index.",
            args: vec![
                ArgSpec {
                    name: "pattern",
                    kind: ArgType::String,
                    required: true,
                    description: "Regex pattern (or literal string when `fixed_strings: true`).",
                },
                ArgSpec {
                    name: "fixed_strings",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Treat `pattern` as a literal substring instead of a regex.",
                },
                ArgSpec {
                    name: "ignore_case",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Case-insensitive matching.",
                },
                ArgSpec {
                    name: "undone",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Return ONLY undone/overwritten historical matches (excludes live lines).",
                },
                ArgSpec {
                    name: "history",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Search both live files and all retained historical/undone states.",
                },
                ArgSpec {
                    name: "chapter",
                    kind: ArgType::String,
                    required: false,
                    description: "Restrict matches to Sheets inside the named Chapter span.",
                },
                ArgSpec {
                    name: "actor",
                    kind: ArgType::String,
                    required: false,
                    description: "Restrict matches to Sheets authored by this actor (e.g. \"human/vscode\", \"agent/claude\").",
                },
                ArgSpec {
                    name: "all_views",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Search across all active overlay Views in addition to main.",
                },
                ArgSpec {
                    name: "include_conflicts",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Include lines from conflict-flagged Sheets (excluded by default).",
                },
                ArgSpec {
                    name: "since",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "Lower-bound timeline ref (LSN, chapter:<label>, or relative time).",
                },
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Repo-relative path prefix filter.",
                },
                ArgSpec {
                    name: "limit",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Maximum matches to return (default 200, max 5000).",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_drafts",
            method: "draft",
            description: "Read-only inspection of unsaved pre-save editor buffer drafts (§4.8) streamed by VS Code / editor integrations.",
            args: vec![
                ArgSpec {
                    name: "action",
                    kind: ArgType::Enum(&["list", "get"]),
                    required: true,
                    description: "\"list\" summarizes active drafts; \"get\" returns full text for `path`.",
                },
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Repo-relative file path (optional filter for `list`, required for `get`).",
                },
                ArgSpec {
                    name: "session",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional editor session id filter.",
                },
                ArgSpec {
                    name: "index",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Snapshot index for `get` (0 = newest, 1 = previous, ...).",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_session_summary",
            method: "session_summary",
            description: "Read-only session summary showing owned Views, unintegrated work, delegated workers, OS holders, pending capture, open conflicts, and verification outcomes without mutating state.",
            args: vec![
                ArgSpec {
                    name: "session",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional session key to treat as the owner (defaults to the current MCP session).",
                },
                ArgSpec {
                    name: "include_all_views",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Include non-owned active Views in addition to owned Views (default true).",
                },
                ArgSpec {
                    name: "stale_after_s",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Optional inactivity threshold in seconds to flag expired Views.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_usage",
            method: "usage",
            description: "Read-only disk usage breakdown by active/untracked/dropped View (including out-of-store [views].root) and store history categories without double-counting shared/reflinked data or main worktree files.",
            args: vec![
                ArgSpec {
                    name: "include_views",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Include active, untracked, and dropped historical Views (default true).",
                },
                ArgSpec {
                    name: "include_history",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Include .sheaf/ history and staging categories (default true).",
                },
                ArgSpec {
                    name: "view",
                    kind: ArgType::String,
                    required: false,
                    description: "Restrict report to one View by name.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_discover",
            method: "discover",
            description: "Read-only bounded discovery of enrolled Sheaf v2, legacy v1, and unenrolled Git repositories in a workspace (excluding managed Views), with compact per-repo readiness probing. Works from an unenrolled workspace root in `--dynamic` mode.",
            args: vec![
                ArgSpec {
                    name: "workspace",
                    kind: ArgType::String,
                    required: false,
                    description: "Workspace root directory to scan (defaults to current working directory, or pinned root).",
                },
                ArgSpec {
                    name: "targets",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "Optional explicit candidate directories (including managed View paths to resolve to their owning store).",
                },
                ArgSpec {
                    name: "max_depth",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Maximum directory traversal depth (default 4, max 16).",
                },
                ArgSpec {
                    name: "max_entries",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Maximum directories scanned (default 2000, max 20000).",
                },
                ArgSpec {
                    name: "max_repos",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Maximum repositories returned (default 64, max 512).",
                },
                ArgSpec {
                    name: "run_doctor",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "When true, also verify read-only store integrity on discovered v2 repos (sets `doctor_checked: true`).",
                },
                ArgSpec {
                    name: "include_unenrolled",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Include plain non-Git unenrolled directories in results (Git repos without Sheaf are always included).",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
        Tool {
            name: "sheaf_v2_report_issue",
            method: "report_issue",
            description: "Prepare or submit a privacy-safe Sheaf bug report (works offline, outside any store, or with an unhealthy daemon). Always runs an offline privacy/secret gate first; defaults to `action: \"preview\"` returning allowlisted environment facts, sanitized markdown, fingerprint, and `approval_token`. Submitting requires `SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1` and matching `approval_token`.",
            args: vec![
                ArgSpec {
                    name: "action",
                    kind: ArgType::Enum(&["preview", "save_draft", "submit"]),
                    required: false,
                    description: "Workflow action (`preview` default, `save_draft` to private local state dir, `submit` gated by SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1).",
                },
                ArgSpec {
                    name: "title",
                    kind: ArgType::String,
                    required: true,
                    description: "Short descriptive title of the Sheaf bug (free of paths, usernames, hostnames, or secrets).",
                },
                ArgSpec {
                    name: "description",
                    kind: ArgType::String,
                    required: true,
                    description: "Sanitized summary of the Sheaf defect.",
                },
                ArgSpec {
                    name: "steps_to_reproduce",
                    kind: ArgType::String,
                    required: false,
                    description: "Sanitized reproduction steps.",
                },
                ArgSpec {
                    name: "expected",
                    kind: ArgType::String,
                    required: false,
                    description: "Expected Sheaf behavior.",
                },
                ArgSpec {
                    name: "actual",
                    kind: ArgType::String,
                    required: false,
                    description: "Observed Sheaf behavior (no raw diffs, secrets, or local paths).",
                },
                ArgSpec {
                    name: "additional_notes",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional additional sanitized context.",
                },
                ArgSpec {
                    name: "labels",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "Optional issue labels.",
                },
                ArgSpec {
                    name: "approval_token",
                    kind: ArgType::String,
                    required: false,
                    description: "Required for `submit`: exact `approval_token` produced by `action: \"preview\"`.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::READ_ONLY,
        },
    ]
}

fn write_tools() -> Vec<Tool> {
    vec![
        Tool {
            name: "sheaf_v2_chapter",
            method: "chapter",
            description: "Stamp a named Chapter boundary on the timeline (recommended at the start of every agent turn so the whole turn can be inspected or undone cleanly), or list Chapters read-only via `action: \"list\"`.",
            args: vec![
                ArgSpec {
                    name: "action",
                    kind: ArgType::Enum(&["stamp", "list"]),
                    required: false,
                    description: "Action: \"stamp\" (default, creates a Chapter) or \"list\" (read-only list of Chapters).",
                },
                ArgSpec {
                    name: "label",
                    kind: ArgType::String,
                    required: false,
                    description: "Non-empty Chapter label (required for \"stamp\", e.g. \"before-auth-refactor\").",
                },
                ArgSpec {
                    name: "limit",
                    kind: ArgType::Integer,
                    required: false,
                    description: "For `list`: maximum Chapters to return (default 200, max 10000).",
                },
                ArgSpec {
                    name: "uncommitted_only",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `list`: when true, return only open/uncommitted Chapters.",
                },
                ArgSpec {
                    name: "scope",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional scope: \"all\" (default), \"actor:<name>\", or \"session:<key>\".",
                },
                ArgSpec {
                    name: "pinned",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "When true, protects history at this boundary from retention GC.",
                },
                ArgSpec {
                    name: "at_lsn",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Optional historical LSN at which to retroactively stamp this Chapter boundary.",
                },
                ArgSpec {
                    name: "external_ref",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional external correlation reference string indexed for `sheaf_v2_log` filtering.",
                },
                ArgSpec {
                    name: "metadata",
                    kind: ArgType::StringMap,
                    required: false,
                    description: "Optional flat string key-value metadata attached to this Chapter.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_undo",
            method: "undo",
            description: "Non-linear selective undo: turn target Sheets OFF while preserving later edits. Always preview with `dry_run: true` first. Enforces `[agents].may_undo_actors` and refuses unsaved editor buffers (`DirtyBuffer`).",
            args: vec![
                ArgSpec {
                    name: "chapter",
                    kind: ArgType::String,
                    required: false,
                    description: "Undo all Sheets in this Chapter span (preferred for reverting a turn).",
                },
                ArgSpec {
                    name: "sheets",
                    kind: ArgType::IntegerArray,
                    required: false,
                    description: "Specific SheetIds to turn OFF.",
                },
                ArgSpec {
                    name: "op_group",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Undo all Sheets belonging to one multi-file OpGroup.",
                },
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Restrict undo to files under this repo-relative path prefix.",
                },
                ArgSpec {
                    name: "all_actors",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Widen chapter undo to include all actors in the span (still subject to `[agents].may_undo_actors`).",
                },
                ArgSpec {
                    name: "actor",
                    kind: ArgType::String,
                    required: false,
                    description: "Narrow undo to Sheets/DirOps authored by this actor or its dotted child actors.",
                },
                ArgSpec {
                    name: "force",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Override cascade/dirty-buffer hazards ONLY; never bypasses actor authorization.",
                },
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Preview affected files, actors involved, and hazards without modifying disk.",
                },
                ArgSpec {
                    name: "plan_token",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional `plan_token` (`tplan-...`) from a prior `dry_run: true` preview; fails with `drift` if timeline or target disk state changed.",
                },
            ],
            enforce_policy: true,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_redo",
            method: "redo",
            description: "Non-linear selective redo: turn previously undone [OFF] Sheets back ON. Preview with `dry_run: true` first; enforces `[agents].may_undo_actors`.",
            args: vec![
                ArgSpec {
                    name: "chapter",
                    kind: ArgType::String,
                    required: false,
                    description: "Redo undone Sheets in this Chapter span.",
                },
                ArgSpec {
                    name: "sheets",
                    kind: ArgType::IntegerArray,
                    required: false,
                    description: "Specific undone SheetIds to turn back ON.",
                },
                ArgSpec {
                    name: "op_group",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Redo all undone Sheets in this OpGroup.",
                },
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Restrict redo to files under this repo-relative path prefix.",
                },
                ArgSpec {
                    name: "all_actors",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Widen chapter redo to all actors (still subject to authorization).",
                },
                ArgSpec {
                    name: "actor",
                    kind: ArgType::String,
                    required: false,
                    description: "Narrow redo to Sheets/DirOps authored by this actor or its dotted child actors.",
                },
                ArgSpec {
                    name: "force",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Override cascade/dirty-buffer hazards ONLY; never bypasses authorization.",
                },
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Preview affected files and hazards without modifying disk.",
                },
                ArgSpec {
                    name: "plan_token",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional `plan_token` (`tplan-...`) from a prior `dry_run: true` preview; fails with `drift` if timeline or target disk state changed.",
                },
            ],
            enforce_policy: true,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_rewind",
            method: "rewind",
            description: "Linear non-destructive rewind to an exact historical timeline ref or LSN. Prefer `sheaf_v2_undo` for selective rollback; always check `dry_run: true` first.",
            args: vec![
                ArgSpec {
                    name: "target",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "Timeline ref: LSN, \"@~N\", \"chapter:<label>\", \"branch:<name>\", or relative timestamp.",
                },
                ArgSpec {
                    name: "lsn",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Explicit target LSN (alternative to `target`).",
                },
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Restrict rewind to files under this repo-relative path prefix.",
                },
                ArgSpec {
                    name: "replace_untracked",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Allow replacing untracked files occupying a target path.",
                },
                ArgSpec {
                    name: "force",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Override dirty-buffer hazards ONLY; never bypasses actor authorization.",
                },
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Preview affected files, actors, and hazards without modifying disk.",
                },
                ArgSpec {
                    name: "plan_token",
                    kind: ArgType::String,
                    required: false,
                    description: "Optional `plan_token` (`tplan-...`) from a prior `dry_run: true` preview; fails with `drift` if timeline or target disk state changed.",
                },
            ],
            enforce_policy: true,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_compact",
            method: "compact",
            description: "Compact (squash) historical Sheets in a range while preserving actor provenance. Supports `dry_run: true` and enforces `[agents].may_undo_actors`.",
            args: vec![
                ArgSpec {
                    name: "range",
                    kind: ArgType::String,
                    required: false,
                    description: "Range expression (e.g. \"chapter:start..@\").",
                },
                ArgSpec {
                    name: "from",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "Start timeline ref.",
                },
                ArgSpec {
                    name: "to",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "End timeline ref.",
                },
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "Restrict compaction to this repo-relative path prefix.",
                },
                ArgSpec {
                    name: "merge_chapters",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Allow compacting across Chapter boundaries.",
                },
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Preview compaction without rewriting history.",
                },
            ],
            enforce_policy: true,
            annotations: ToolAnnotations::WRITE_DESTRUCTIVE,
        },
        Tool {
            name: "sheaf_v2_gc",
            method: "gc",
            description: "Run retention garbage collection (respects pinned Chapters) or preview with `dry_run: true`.",
            args: vec![
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Preview what would be reclaimed without deleting blobs or segments.",
                },
                ArgSpec {
                    name: "horizon_days",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Override retention horizon in days.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::WRITE_DESTRUCTIVE,
        },
        Tool {
            name: "sheaf_v2_branch",
            method: "branch",
            description: "List, create, rename, or delete lightweight named timeline branch snapshots.",
            args: vec![
                ArgSpec {
                    name: "action",
                    kind: ArgType::Enum(&["list", "create", "rename", "delete"]),
                    required: true,
                    description: "Operation to perform on Sheaf branches.",
                },
                ArgSpec {
                    name: "name",
                    kind: ArgType::String,
                    required: false,
                    description: "Branch name (required for create, rename, delete).",
                },
                ArgSpec {
                    name: "new_name",
                    kind: ArgType::String,
                    required: false,
                    description: "New branch name (required for rename).",
                },
                ArgSpec {
                    name: "at",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "Optional historical ref to branch at (defaults to live state).",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_reconcile",
            method: "reconcile",
            description: "Trigger synchronous worktree reconciliation on the daemon so recent filesystem edits are guaranteed captured before reading log/diff or stamping a chapter.",
            args: vec![],
            enforce_policy: false,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_view",
            method: "view",
            description: "Manage isolated copy-on-divergence overlay Views for speculative edits or parallel agent experiments without touching the main worktree.",
            args: vec![
                ArgSpec {
                    name: "action",
                    kind: ArgType::Enum(&[
                        "list",
                        "spawn",
                        "refresh",
                        "restore",
                        "promote",
                        "discard",
                        "diff",
                        "exec",
                        "apply",
                        "drop",
                        "session_summary",
                        "attach_worker",
                        "detach_worker",
                        "finish",
                        "abandon",
                        "orphans",
                        "cleanup",
                        "renew_lease",
                    ]),
                    required: true,
                    description: "View lifecycle action.",
                },
                ArgSpec {
                    name: "name",
                    kind: ArgType::String,
                    required: false,
                    description: "View name (required for spawn, refresh, restore, promote, discard, diff, exec, apply, drop, attach_worker, detach_worker, finish, abandon, renew_lease).",
                },
                ArgSpec {
                    name: "no_git_worktree",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `spawn`: when true (default in MCP), creates an isolated directory with a stub `.git` boundary instead of registering a linked Git worktree. Pass false only when tools inside the View need a real Git checkout.",
                },
                ArgSpec {
                    name: "from",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "For `spawn`: optional timeline ref or LSN to snapshot instead of live state (e.g. integer LSN, \"@~N\", \"chapter:<label>\", \"branch:<name>\", or relative time).",
                },
                ArgSpec {
                    name: "policy",
                    kind: ArgType::Enum(&["temporary", "persistent"]),
                    required: false,
                    description: "For `spawn`: View retention policy (defaults to \"temporary\" in MCP; \"persistent\" protects from orphan cleanup).",
                },
                ArgSpec {
                    name: "purpose",
                    kind: ArgType::String,
                    required: false,
                    description: "For `spawn`: short description of the View's purpose.",
                },
                ArgSpec {
                    name: "owner_pid",
                    kind: ArgType::Integer,
                    required: false,
                    description: "For `spawn`: optional owning process PID for crash/orphan detection (defaults to the MCP server PID).",
                },
                ArgSpec {
                    name: "actor",
                    kind: ArgType::String,
                    required: false,
                    description: "For `spawn`: optional immutable actor bound to edits synced from this View (must match caller hierarchy when policy-enforced).",
                },
                ArgSpec {
                    name: "child",
                    kind: ArgType::String,
                    required: false,
                    description: "For `spawn`: optional child label deriving `<owner_actor>.<child>` as this View's immutable actor.",
                },
                ArgSpec {
                    name: "worker_id",
                    kind: ArgType::String,
                    required: false,
                    description: "For `attach_worker` / `detach_worker`: stable delegated worker identifier.",
                },
                ArgSpec {
                    name: "worker_session",
                    kind: ArgType::String,
                    required: false,
                    description: "For `attach_worker`: delegated worker session key (distinct from owner).",
                },
                ArgSpec {
                    name: "worker_actor",
                    kind: ArgType::String,
                    required: false,
                    description: "For `attach_worker`: delegated worker actor identity.",
                },
                ArgSpec {
                    name: "worker_pid",
                    kind: ArgType::Integer,
                    required: false,
                    description: "For `attach_worker`: optional delegated worker OS PID for liveness tracking.",
                },
                ArgSpec {
                    name: "role",
                    kind: ArgType::String,
                    required: false,
                    description: "For `attach_worker`: worker role description.",
                },
                ArgSpec {
                    name: "path",
                    kind: ArgType::String,
                    required: false,
                    description: "For `diff`: optional repo-relative path prefix filter.",
                },
                ArgSpec {
                    name: "paths",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "For `apply`: specific repo-relative paths to apply (defaults to all diverged paths).",
                },
                ArgSpec {
                    name: "reset_paths",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "For `refresh`: repo-relative paths to reset back to main, overwriting View edits on those paths.",
                },
                ArgSpec {
                    name: "keep_diverged",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `refresh`: keep diverged View edits on colliding paths while fast-forwarding clean paths from main.",
                },
                ArgSpec {
                    name: "sheets",
                    kind: ArgType::IntegerArray,
                    required: false,
                    description: "For `apply`: cherry-pick explicit View-only Sheet IDs (refuses missing parent dependencies cleanly; combines with `op_groups`).",
                },
                ArgSpec {
                    name: "op_groups",
                    kind: ArgType::IntegerArray,
                    required: false,
                    description: "For `apply`: cherry-pick confirmed multi-file OpGroup IDs from `view diff`.",
                },
                ArgSpec {
                    name: "hunks",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "For `apply`: cherry-pick specific diff hunk IDs (from `view diff` `hunks[].id`) while preserving concurrent edits on `main`.",
                },
                ArgSpec {
                    name: "plan_token",
                    kind: ArgType::String,
                    required: false,
                    description: "For `apply`: `plan_token` returned by `dry_run: true` preview (required for `sheets`, `op_groups`, or `hunks` on non-dry-run apply; rejects source or destination drift).",
                },
                ArgSpec {
                    name: "command",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "For `exec`: argv array to run inside the View root (e.g. [\"cargo\", \"test\"]).",
                },
                ArgSpec {
                    name: "timeout_s",
                    kind: ArgType::Integer,
                    required: false,
                    description: "For `exec`: timeout in seconds.",
                },
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `spawn`, `refresh`, `apply`, `finish`, `abandon`, `cleanup`: preview without modifying disk, main, or creating/dropping the View.",
                },
                ArgSpec {
                    name: "force",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `apply`, `finish`, `abandon`: override dirty-buffer/cascade hazards (never bypasses actor or owner authorization).",
                },
                ArgSpec {
                    name: "verify",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `apply`: override whether to run the `[verify]` hook before applying.",
                },
                ArgSpec {
                    name: "allow_foreign_owner",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `finish` / `abandon`: explicitly allow finalizing a View owned by another session.",
                },
                ArgSpec {
                    name: "reason",
                    kind: ArgType::String,
                    required: false,
                    description: "For `abandon`: optional reason recorded on the View metadata.",
                },
                ArgSpec {
                    name: "stale_after_s",
                    kind: ArgType::Integer,
                    required: false,
                    description: "For `orphans` / `cleanup` / `session_summary`: inactivity threshold in seconds.",
                },
                ArgSpec {
                    name: "names",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "For `cleanup`: restrict orphan cleanup to these View names.",
                },
                ArgSpec {
                    name: "skip_unintegrated",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `cleanup`: skip Views that still have unintegrated changes instead of capturing and abandoning them.",
                },
                ArgSpec {
                    name: "include_all_views",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `session_summary`: include non-owned Views (default true).",
                },
                ArgSpec {
                    name: "session",
                    kind: ArgType::String,
                    required: false,
                    description: "For `session_summary`: optional session key filter.",
                },
                ArgSpec {
                    name: "lease_id",
                    kind: ArgType::String,
                    required: false,
                    description: "For `spawn` / `renew_lease`: explicit owner lease identifier.",
                },
                ArgSpec {
                    name: "lease_ttl_s",
                    kind: ArgType::Integer,
                    required: false,
                    description: "For `spawn` / `renew_lease`: in-memory owner lease TTL in seconds (>= 1).",
                },
                ArgSpec {
                    name: "disconnect_grace_s",
                    kind: ArgType::Integer,
                    required: false,
                    description: "For `spawn` / `renew_lease`: grace seconds before a bound connection disconnect expires the lease (default 10; 0 expires immediately on disconnect).",
                },
                ArgSpec {
                    name: "bind_connection",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `spawn` / `renew_lease`: bind/unbind the lease to the active control connection (effective over persistent clients).",
                },
                ArgSpec {
                    name: "external_ref",
                    kind: ArgType::String,
                    required: false,
                    description: "For `spawn`: optional external correlation reference stored as a View annotation.",
                },
            ],
            enforce_policy: true,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_verify",
            method: "verify",
            description: "Run the configured `[verify]` command (or explicit `command`) in the live worktree (advisory), inside a named View, or in a fresh frozen scratch View (`scratch: true`).",
            args: vec![
                ArgSpec {
                    name: "command",
                    kind: ArgType::String,
                    required: false,
                    description: "Shell command to run (defaults to `[verify].command` in `.sheaf/config.toml`).",
                },
                ArgSpec {
                    name: "timeout_s",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Timeout in seconds.",
                },
                ArgSpec {
                    name: "scratch",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "When true, runs inside a fresh ephemeral frozen View so concurrent edits cannot taint results.",
                },
                ArgSpec {
                    name: "view",
                    kind: ArgType::String,
                    required: false,
                    description: "Run inside this named existing View.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_commit",
            method: "commit",
            description: "Record a Sheaf commit frame spanning recent Sheets (or selected `chapters` in \"stack\" or \"squash\" mode) and invoke `git commit` (supports `dry_run: true`).",
            args: vec![
                ArgSpec {
                    name: "range",
                    kind: ArgType::String,
                    required: false,
                    description: "Timeline range covered by the commit frame.",
                },
                ArgSpec {
                    name: "from",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "Start timeline ref for the commit frame.",
                },
                ArgSpec {
                    name: "to",
                    kind: ArgType::RefOrInteger,
                    required: false,
                    description: "End timeline ref for the commit frame.",
                },
                ArgSpec {
                    name: "chapters",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "Chapter labels or IDs to commit into Git in order (cannot be combined with `range`, `from`, `to`, or `chapter_groups`).",
                },
                ArgSpec {
                    name: "chapter_groups",
                    kind: ArgType::ChapterGroupArray,
                    required: false,
                    description: "Grouped multi-commit Chapter plan: each item `{ chapters: [...], message?: \"...\" }` becomes one Git commit (mutually exclusive with `chapters`, `mode`, `range`, `from`, `to`).",
                },
                ArgSpec {
                    name: "mode",
                    kind: ArgType::Enum(&["stack", "squash"]),
                    required: false,
                    description: "For `chapters`: commit mode — \"stack\" (one Git commit per Chapter, default) or \"squash\" (single combined Git commit).",
                },
                ArgSpec {
                    name: "all_actors",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `chapters`: widen Chapter delta selection to include all actors in each span.",
                },
                ArgSpec {
                    name: "compact_chapters",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `chapters`: compact each committed Chapter's Sheets in the WAL after committing (refuses intervening unselected edits).",
                },
                ArgSpec {
                    name: "squash_history",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `chapters`: squash the entire contiguous committed Chapter span into compact WAL history (refuses intervening edits or pinned chapters).",
                },
                ArgSpec {
                    name: "allow_staged",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `chapters`: allow committing even when `.git/index` already has staged changes.",
                },
                ArgSpec {
                    name: "git_args",
                    kind: ArgType::StringArray,
                    required: false,
                    description: "Arguments forwarded to `git commit` (e.g. [\"-m\", \"feat: ...\"]).",
                },
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Preview the commit frame without running `git commit`.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::WRITE_SAFE,
        },
        Tool {
            name: "sheaf_v2_purge",
            method: "purge",
            description: "Permanently redact secret bytes across all WAL generations, snapshots, blobs, recovery ring, drafts, and optionally live files via an atomic generation switch. Always run with `dry_run: true` first.",
            args: vec![
                ArgSpec {
                    name: "pattern",
                    kind: ArgType::String,
                    required: false,
                    description: "Literal or regex secret pattern to redact.",
                },
                ArgSpec {
                    name: "sheet",
                    kind: ArgType::Integer,
                    required: false,
                    description: "Specific SheetId whose inserted bytes to redact.",
                },
                ArgSpec {
                    name: "regex",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Interpret `pattern` as a regex instead of a literal string.",
                },
                ArgSpec {
                    name: "live",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Also redact matched bytes in live worktree files.",
                },
                ArgSpec {
                    name: "dry_run",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Preview matched Sheets and projections without modifying the store.",
                },
                ArgSpec {
                    name: "delete_undecodable_quarantine",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "Explicitly authorize deleting undecodable quarantined WAL tails.",
                },
            ],
            enforce_policy: false,
            annotations: ToolAnnotations::WRITE_DESTRUCTIVE,
        },
    ]
}

fn tool_definitions(config: &ServerConfig) -> Vec<Tool> {
    let mut tools = read_only_tools();
    if config.allow_write {
        tools.extend(write_tools());
    }
    let publish_enabled =
        std::env::var(crate::issue_report::ALLOW_PUBLISH_ENV).as_deref() == Ok("1");
    for tool in &mut tools {
        if tool.name == "sheaf_v2_report_issue" {
            tool.annotations = if publish_enabled {
                ToolAnnotations::ISSUE_PUBLISH
            } else if config.allow_write {
                ToolAnnotations::ISSUE_LOCAL_DRAFT
            } else {
                ToolAnnotations::READ_ONLY
            };
        }
    }
    if config.dynamic_root {
        for tool in &mut tools {
            if !tool.args.iter().any(|a| a.name == "root") {
                tool.args.push(ArgSpec {
                    name: "root",
                    kind: ArgType::String,
                    required: false,
                    description: "Path to or inside a Sheaf v2 repository (defaults to the server's current working directory; use `sheaf_v2_discover` first in multi-repo workspaces).",
                });
            }
        }
    }
    tools
}

/// Validates that `path` is a directory containing a supported Sheaf v2 store;
/// legacy v1 and unknown layouts are strictly refused.
pub fn validate_v2_root(path: &Path) -> Result<PathBuf, String> {
    if let Some(backing) = sheaf_protocol::resolve_mount_backing_root(path) {
        return validate_v2_root(&backing);
    }
    let canonical = match path.canonicalize() {
        Ok(c) => c,
        Err(err) => {
            if path.is_dir() {
                if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    std::env::current_dir()
                        .map_err(|e| format!("cannot resolve --root {}: {e}", path.display()))?
                        .join(path)
                }
            } else {
                return Err(format!("cannot resolve --root {}: {err}", path.display()));
            }
        }
    };
    if !canonical.is_dir() {
        return Err(format!("--root is not a directory: {}", canonical.display()));
    }
    match probe(&canonical) {
        Ok(StoreProbe::V2 { .. }) => {
            Ok(sheaf_protocol::resolve_mount_backing_root(&canonical).unwrap_or(canonical))
        }
        Ok(StoreProbe::Legacy) => Err(format!(
            "legacy v1 store at {}; sheaf-mcp refuses v1 stores and never falls back to the v1 protocol. Archive it with `sheaf init --archive-legacy`.",
            canonical.join(".sheaf").display()
        )),
        Ok(StoreProbe::Unrecognized { reason }) => {
            Err(format!("unrecognized store at {}: {reason}", canonical.display()))
        }
        Ok(StoreProbe::Absent) => Err(format!(
            "no sheaf store at {}; run `sheaf init` first",
            canonical.display()
        )),
        Err(err) => Err(err.to_string()),
    }
}

/// Walks upward from `start` to find the nearest Sheaf store root, strictly
/// refusing legacy v1 or unrecognized stores.
pub fn find_v2_root(start: &Path) -> Result<PathBuf, String> {
    let canonical = match start.canonicalize() {
        Ok(c) => c,
        Err(err) => {
            if start.exists() {
                if start.is_absolute() {
                    start.to_path_buf()
                } else {
                    std::env::current_dir()
                        .map_err(|e| format!("cannot resolve root {}: {e}", start.display()))?
                        .join(start)
                }
            } else {
                return Err(format!("cannot resolve root {}: {err}", start.display()));
            }
        }
    };
    let mut cur = if canonical.is_file() {
        canonical
            .parent()
            .ok_or_else(|| format!("invalid path: {}", canonical.display()))?
            .to_path_buf()
    } else {
        canonical
    };
    loop {
        match probe(&cur) {
            Ok(StoreProbe::V2 { .. }) => {
                return Ok(sheaf_protocol::resolve_mount_backing_root(&cur).unwrap_or(cur));
            }
            Ok(StoreProbe::Legacy) => {
                return Err(format!(
                    "legacy v1 store at {}; sheaf-mcp refuses v1 stores. Archive it with `sheaf init --archive-legacy`.",
                    cur.join(".sheaf").display()
                ));
            }
            Ok(StoreProbe::Unrecognized { reason }) => {
                return Err(format!("unrecognized store at {}: {reason}", cur.display()));
            }
            Ok(StoreProbe::Absent) => {
                let Some(parent) = cur.parent() else {
                    return Err(format!(
                        "no Sheaf v2 store found at or above {}; run `sheaf_v2_discover` to locate enrolled repositories or run `sheaf init` first",
                        start.display()
                    ));
                };
                if parent == cur {
                    return Err(format!(
                        "no Sheaf v2 store found at or above {}; run `sheaf_v2_discover` to locate enrolled repositories or run `sheaf init` first",
                        start.display()
                    ));
                }
                cur = parent.to_path_buf();
            }
            Err(err) => return Err(err.to_string()),
        }
    }
}

enum MessageIn {
    Line(String),
    Overflow,
    InvalidUtf8,
    Eof,
}

/// Serve stdin/stdout pinned to a single validated v2 repository root.
pub fn run(root: &Path) -> io::Result<()> {
    run_loop(Some(root), ServerConfig::from_env(false))
}

/// Serve stdin/stdout in dynamic multi-repo mode (`--dynamic`): each tool call
/// resolves the nearest v2 repository from its optional `root` argument or CWD.
pub fn run_dynamic() -> io::Result<()> {
    run_loop(None, ServerConfig::from_env(true))
}

fn run_loop(pinned_root: Option<&Path>, config: ServerConfig) -> io::Result<()> {
    let stdin = io::stdin();
    let mut reader = io::BufReader::new(stdin.lock());
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    run_loop_with_io(pinned_root, config, &mut reader, &mut stdout)
}

fn run_loop_with_io(
    pinned_root: Option<&Path>,
    config: ServerConfig,
    reader: &mut impl Read,
    stdout: &mut impl Write,
) -> io::Result<()> {
    let next_id = AtomicU64::new(0);
    let mut registered_roots: HashSet<PathBuf> = HashSet::new();
    loop {
        match read_message(reader)? {
            MessageIn::Eof => return Ok(()),
            MessageIn::Overflow => {
                send_error(
                    stdout,
                    &Value::Null,
                    -32700,
                    &format!(
                        "parse error: input line exceeds the {MAX_INPUT_LINE_BYTES}-byte limit"
                    ),
                    None,
                )?;
            }
            MessageIn::InvalidUtf8 => {
                send_error(
                    stdout,
                    &Value::Null,
                    -32700,
                    "parse error: input line is not valid UTF-8",
                    None,
                )?;
            }
            MessageIn::Line(line) => dispatch(
                stdout,
                &line,
                pinned_root,
                &config,
                &next_id,
                &mut registered_roots,
            )?,
        }
        stdout.flush()?;
    }
}

fn ensure_session_registered(
    root: &Path,
    config: &ServerConfig,
    next_id: &AtomicU64,
    registered_roots: &mut HashSet<PathBuf>,
) {
    if !config.allow_write || registered_roots.contains(root) {
        return;
    }
    let request = Request {
        version: PROTOCOL_VERSION,
        id: next_id.fetch_add(1, Ordering::Relaxed) + 1,
        method: "register_session".to_owned(),
        params: json!({
            "session": config.session,
            "actor": config.actor,
        }),
    };
    if let Ok(resp) = call(root, &request) {
        if resp.error.is_none() {
            registered_roots.insert(root.to_path_buf());
        }
    }
}

/// Read one newline-delimited message, bounded by [`MAX_INPUT_LINE_BYTES`].
fn read_message(reader: &mut impl Read) -> io::Result<MessageIn> {
    let mut buf: Vec<u8> = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let read = reader.read(&mut byte)?;
        if read == 0 {
            return Ok(if buf.is_empty() {
                MessageIn::Eof
            } else {
                match finish_line(&buf)? {
                    Some(message) => message,
                    None => MessageIn::Eof,
                }
            });
        }
        if byte[0] == b'\n' {
            if let Some(message) = finish_line(&buf)? {
                return Ok(message);
            }
            continue; // blank line: skip silently
        }
        buf.push(byte[0]);
        if buf.len() > MAX_INPUT_LINE_BYTES {
            loop {
                let read = reader.read(&mut byte)?;
                if read == 0 || byte[0] == b'\n' {
                    break;
                }
            }
            return Ok(MessageIn::Overflow);
        }
    }
}

fn finish_line(buf: &[u8]) -> io::Result<Option<MessageIn>> {
    let mut line: &[u8] = buf;
    if line.last() == Some(&b'\r') {
        line = &line[..line.len() - 1];
    }
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    Ok(Some(match std::str::from_utf8(line) {
        Ok(text) => MessageIn::Line(text.to_owned()),
        Err(_) => MessageIn::InvalidUtf8,
    }))
}

fn dispatch(
    stdout: &mut impl Write,
    line: &str,
    pinned_root: Option<&Path>,
    config: &ServerConfig,
    next_id: &AtomicU64,
    registered_roots: &mut HashSet<PathBuf>,
) -> io::Result<()> {
    let message: Value = match serde_json::from_str(line) {
        Ok(value) => value,
        Err(err) => {
            send_error(stdout, &Value::Null, -32700, &format!("parse error: {err}"), None)?;
            return Ok(());
        }
    };
    let object = match message.as_object() {
        Some(object) => object,
        None => {
            send_error(
                stdout,
                &Value::Null,
                -32600,
                "invalid Request: expected a JSON object",
                None,
            )?;
            return Ok(());
        }
    };
    let valid_id = |id: &&Value| id.is_null() || id.is_string() || id.is_number();
    let id = object.get("id").filter(valid_id);
    if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || (object.contains_key("id") && id.is_none())
    {
        return send_error(
            stdout,
            id.unwrap_or(&Value::Null),
            -32600,
            "invalid Request: expected jsonrpc 2.0 and a string, number, or null id",
            None,
        );
    }
    let method = match object.get("method").and_then(Value::as_str) {
        Some(method) => method,
        None => {
            send_error(
                stdout,
                object.get("id").unwrap_or(&Value::Null),
                -32600,
                "invalid Request: missing `method`",
                None,
            )?;
            return Ok(());
        }
    };
    let Some(id) = object.get("id").cloned() else {
        if !method.starts_with("notifications/") && method != "initialized" {
            tracing::debug!(%method, "unknown_notification_method");
        }
        return Ok(());
    };
    let params = object.get("params").cloned().unwrap_or_else(|| json!({}));
    match method {
        "initialize" => {
            if let Some(root) = pinned_root {
                ensure_session_registered(root, config, next_id, registered_roots);
            }
            send_result(stdout, &id, &initialize_result(pinned_root, config))
        }
        "ping" => send_result(stdout, &id, &json!({})),
        "tools/list" => send_result(stdout, &id, &tools_list_result(config)),
        "tools/call" => tools_call(
            stdout,
            &id,
            &params,
            pinned_root,
            config,
            next_id,
            registered_roots,
        ),
        _ => send_error(
            stdout,
            &id,
            -32601,
            &format!("method not found: {method}"),
            None,
        ),
    }
}

fn initialize_result(pinned_root: Option<&Path>, config: &ServerConfig) -> Value {
    let mut sheaf = json!({
        "protocol_version": PROTOCOL_VERSION,
        "tool_set": if config.allow_write { "v2_read_write" } else { "v2_read_only" },
        "allow_write": config.allow_write,
        "dynamic_root": config.dynamic_root,
    });
    if let Some(root) = pinned_root {
        sheaf["root"] = json!(root.display().to_string());
    }
    if config.allow_write {
        sheaf["actor"] = json!(config.actor);
        sheaf["session"] = json!(config.session);
    }
    let instructions = if config.allow_write {
        "Sheaf v2 records local worktree history beneath Git. Start every editing turn with `sheaf_v2_chapter`, check `sheaf_v2_status` for open conflicts or unsaved editor `dirty_buffers`, preview every mutation with `dry_run: true`, prefer selective `sheaf_v2_undo` (by chapter/sheets/op_group) over `sheaf_v2_rewind`, and use `sheaf_v2_view` for speculative experiments."
    } else {
        "Sheaf v2 read-only MCP server. Inspect worktree timeline (`sheaf_v2_status`, `sheaf_v2_log`, `sheaf_v2_diff`), search live and undone history (`sheaf_v2_grep`), inspect unsaved editor drafts (`sheaf_v2_drafts`), and check store integrity (`sheaf_v2_doctor`). Set SHEAF_MCP_ALLOW_WRITE=1 to enable write tools."
    };
    json!({
        "protocolVersion": MCP_PROTOCOL_VERSION,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "sheaf-mcp", "version": env!("CARGO_PKG_VERSION") },
        "instructions": instructions,
        "sheaf": sheaf,
    })
}

fn tools_list_result(config: &ServerConfig) -> Value {
    let tools: Vec<Value> = tool_definitions(config)
        .into_iter()
        .map(|tool| {
            let mut properties = serde_json::Map::new();
            let mut required = Vec::new();
            for arg in &tool.args {
                properties.insert(arg.name.to_owned(), arg.schema());
                if arg.required {
                    required.push(json!(arg.name));
                }
            }
            let mut input_schema = json!({
                "type": "object",
                "properties": Value::Object(properties),
                "additionalProperties": false,
            });
            if !required.is_empty() {
                input_schema["required"] = Value::Array(required);
            }
            json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": input_schema,
                "annotations": tool.annotations.to_json(),
            })
        })
        .collect();
    json!({ "tools": tools })
}

fn tools_call(
    stdout: &mut impl Write,
    id: &Value,
    params: &Value,
    pinned_root: Option<&Path>,
    config: &ServerConfig,
    next_id: &AtomicU64,
    registered_roots: &mut HashSet<PathBuf>,
) -> io::Result<()> {
    let name = match params.get("name").and_then(Value::as_str) {
        Some(name) => name.to_owned(),
        None => {
            return send_error(
                stdout,
                id,
                -32602,
                "invalid params: tools/call requires a string `name`",
                None,
            );
        }
    };
    let arguments = match params.get("arguments") {
        None => json!({}),
        Some(Value::Object(map)) => Value::Object(map.clone()),
        Some(_) => {
            return send_error(
                stdout,
                id,
                -32602,
                "invalid params: `arguments` must be a JSON object",
                None,
            );
        }
    };
    let definitions = tool_definitions(config);
    let tool = match definitions.iter().find(|tool| tool.name == name) {
        Some(tool) => tool,
        None => {
            let allowed: Vec<&str> = definitions.iter().map(|tool| tool.name).collect();
            let mode_note = if config.allow_write {
                "unknown tool"
            } else {
                "this server is strictly read-only (set SHEAF_MCP_ALLOW_WRITE=1 to enable write tools)"
            };
            return send_error(
                stdout,
                id,
                -32602,
                &format!("unknown tool `{name}`; {mode_note}"),
                Some(json!({ "allowed": allowed })),
            );
        }
    };
    let mut validated = match validate_arguments(tool, &arguments) {
        Ok(validated) => validated,
        Err(message) => return send_error(stdout, id, -32602, &message, None),
    };

    if tool.name == "sheaf_v2_discover" {
        return match handle_discover(&validated, pinned_root) {
            Ok(val) => send_tool_result(stdout, id, &val),
            Err(msg) => send_tool_error(stdout, id, &msg),
        };
    }
    if tool.name == "sheaf_v2_report_issue" {
        let publish_enabled =
            std::env::var(crate::issue_report::ALLOW_PUBLISH_ENV).as_deref() == Ok("1");
        if validated.get("action").and_then(Value::as_str) == Some("save_draft")
            && !config.allow_write
            && !publish_enabled
        {
            return send_tool_error(
                stdout,
                id,
                "action=\"save_draft\" creates local files and is disabled in strictly read-only MCP mode unless SHEAF_MCP_ALLOW_WRITE=1 or SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1 is set; use action=\"preview\" instead",
            );
        }
        let hint = if let Some(root) = pinned_root {
            Some(root.to_path_buf())
        } else {
            let req = validated
                .as_object_mut()
                .and_then(|map| map.remove("root"))
                .and_then(|val| val.as_str().map(PathBuf::from));
            let candidate = req.or_else(|| std::env::current_dir().ok());
            candidate.map(|p| find_v2_root(&p).unwrap_or(p))
        };
        return match crate::issue_report::handle_report_issue(&validated, hint.as_deref()) {
            Ok(val) => send_tool_result(stdout, id, &val),
            Err(msg) => send_tool_error(stdout, id, &msg),
        };
    }

    // Resolve the target v2 repository root (pinned or dynamic).
    let resolved_root: PathBuf = if let Some(root) = pinned_root {
        root.to_path_buf()
    } else {
        let requested = validated
            .as_object_mut()
            .and_then(|map| map.remove("root"))
            .and_then(|val| val.as_str().map(PathBuf::from));
        let start = match requested {
            Some(p) => p,
            None => match std::env::current_dir() {
                Ok(cwd) => cwd,
                Err(err) => {
                    return send_tool_error(
                        stdout,
                        id,
                        &format!("cannot determine current working directory: {err}"),
                    );
                }
            },
        };
        match find_v2_root(&start) {
            Ok(root) => root,
            Err(message) => return send_tool_error(stdout, id, &message),
        }
    };

    if config.allow_write {
        ensure_session_registered(&resolved_root, config, next_id, registered_roots);
    }
    let request = Request {
        version: PROTOCOL_VERSION,
        id: next_id.fetch_add(1, Ordering::Relaxed) + 1,
        method: tool.method.to_owned(),
        params: prepare_daemon_params(tool, validated, config),
    };
    let timeout = sheaf_protocol::default_deadline_for_method(tool.method);
    match sheaf_protocol::call_with_timeout(&resolved_root, &request, timeout) {
        Ok(response) if response.version == PROTOCOL_VERSION => match response.error {
            Some(err) => {
                let mut text = format!("{}: {}", err.code, err.message);
                if let Some(data) = &err.data {
                    text.push('\n');
                    text.push_str(&data.to_string());
                }
                send_tool_error(stdout, id, &text)
            }
            None => {
                let result = response.result.unwrap_or(Value::Null);
                send_tool_result(stdout, id, &result)
            }
        },
        Ok(response) => send_tool_error(
            stdout,
            id,
            &format!(
                "protocol version mismatch: daemon answered v{}, expected v{}; no fallback attempted",
                response.version, PROTOCOL_VERSION
            ),
        ),
        Err(err) => send_tool_error(stdout, id, &connection_diagnosis(&resolved_root, &err)),
    }
}

fn prepare_daemon_params(tool: &Tool, mut validated: Value, config: &ServerConfig) -> Value {
    if tool.enforce_policy {
        if let Some(map) = validated.as_object_mut() {
            map.insert("caller_actor".to_owned(), json!(config.actor));
            let allow_session_override = tool.method == "view"
                && map.get("action").and_then(Value::as_str) == Some("session_summary")
                && map.contains_key("session");
            if !allow_session_override {
                map.insert("session".to_owned(), json!(config.session));
            }
            map.insert("enforce_agent_policy".to_owned(), json!(true));
        }
    }
    if tool.method == "session_summary" {
        if let Some(map) = validated.as_object_mut() {
            if !map.contains_key("session") {
                map.insert("session".to_owned(), json!(config.session));
            }
        }
    }
    if tool.method == "view" {
        if let Some(map) = validated.as_object_mut() {
            if map.get("action").and_then(Value::as_str) == Some("spawn") {
                if !map.contains_key("no_git_worktree") {
                    map.insert("no_git_worktree".to_owned(), json!(true));
                }
                if !map.contains_key("policy") {
                    map.insert("policy".to_owned(), json!("temporary"));
                }
                if !map.contains_key("owner_pid") {
                    let owner_pid = std::env::var("SHEAF_OWNER_PID")
                        .ok()
                        .and_then(|s| s.parse::<u32>().ok())
                        .unwrap_or_else(std::process::id);
                    map.insert("owner_pid".to_owned(), json!(owner_pid));
                }
            }
        }
    }
    validated
}

fn validate_arguments(tool: &Tool, arguments: &Value) -> Result<Value, String> {
    let object = arguments
        .as_object()
        .ok_or_else(|| "invalid params: `arguments` must be a JSON object".to_owned())?;
    for spec in &tool.args {
        if spec.required && !object.contains_key(spec.name) {
            return Err(format!(
                "invalid params: missing required argument `{}` for tool `{}`",
                spec.name, tool.name
            ));
        }
    }
    let mut validated = serde_json::Map::new();
    for (key, value) in object {
        let spec = tool
            .args
            .iter()
            .find(|a| a.name == key.as_str())
            .ok_or_else(|| {
                format!(
                    "invalid params: unknown argument `{key}` for tool `{}`",
                    tool.name
                )
            })?;
        match spec.kind {
            ArgType::String => match value.as_str() {
                Some(text) => {
                    validated.insert(key.clone(), json!(text));
                }
                None => return Err(format!("invalid params: `{key}` must be a string")),
            },
            ArgType::Enum(allowed) => match value.as_str() {
                Some(text) if allowed.contains(&text) => {
                    validated.insert(key.clone(), json!(text));
                }
                Some(other) => {
                    return Err(format!(
                        "invalid params: `{key}` must be one of {:?}, got {other:?}",
                        allowed
                    ));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be a string in {:?}",
                        allowed
                    ));
                }
            },
            ArgType::Integer => match value.as_u64() {
                Some(number) => {
                    validated.insert(key.clone(), json!(number));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be a non-negative integer"
                    ));
                }
            },
            ArgType::Boolean => match value.as_bool() {
                Some(flag) => {
                    validated.insert(key.clone(), json!(flag));
                }
                None => return Err(format!("invalid params: `{key}` must be a boolean")),
            },
            ArgType::IntegerArray => match value.as_array() {
                Some(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let Some(n) = item.as_u64() else {
                            return Err(format!(
                                "invalid params: `{key}` must be an array of non-negative integers"
                            ));
                        };
                        out.push(n);
                    }
                    validated.insert(key.clone(), json!(out));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be an array of non-negative integers"
                    ));
                }
            },
            ArgType::StringArray => match value.as_array() {
                Some(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let Some(s) = item.as_str() else {
                            return Err(format!(
                                "invalid params: `{key}` must be an array of strings"
                            ));
                        };
                        out.push(s.to_owned());
                    }
                    validated.insert(key.clone(), json!(out));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be an array of strings"
                    ));
                }
            },
            ArgType::StringMap => match value.as_object() {
                Some(entries) => {
                    let mut out = serde_json::Map::new();
                    for (entry_key, entry_val) in entries {
                        let Some(s) = entry_val.as_str() else {
                            return Err(format!(
                                "invalid params: `{key}` must be a JSON object with string values (non-string value for `{entry_key}`)"
                            ));
                        };
                        out.insert(entry_key.clone(), json!(s));
                    }
                    validated.insert(key.clone(), Value::Object(out));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be a JSON object with string values"
                    ));
                }
            },
            ArgType::RefOrInteger => {
                if let Some(number) = value.as_u64() {
                    validated.insert(key.clone(), json!(number));
                } else if let Some(text) = value.as_str() {
                    validated.insert(key.clone(), json!(text));
                } else {
                    return Err(format!(
                        "invalid params: `{key}` must be a non-negative integer or timeline reference string"
                    ));
                }
            }
            ArgType::ChapterGroupArray => match value.as_array() {
                Some(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for (idx, item) in items.iter().enumerate() {
                        let Some(obj) = item.as_object() else {
                            return Err(format!(
                                "invalid params: `{key}[{idx}]` must be an object with `chapters` and optional `message`"
                            ));
                        };
                        for k in obj.keys() {
                            if k != "chapters" && k != "message" {
                                return Err(format!(
                                    "invalid params: unknown field `{k}` in `{key}[{idx}]`"
                                ));
                            }
                        }
                        let Some(chs) = obj.get("chapters").and_then(Value::as_array) else {
                            return Err(format!(
                                "invalid params: `{key}[{idx}].chapters` must be a non-empty array of strings"
                            ));
                        };
                        if chs.is_empty() {
                            return Err(format!(
                                "invalid params: `{key}[{idx}].chapters` must not be empty"
                            ));
                        }
                        let mut ch_out = Vec::with_capacity(chs.len());
                        for c in chs {
                            let Some(s) = c.as_str() else {
                                return Err(format!(
                                    "invalid params: `{key}[{idx}].chapters` entries must be strings"
                                ));
                            };
                            ch_out.push(s.to_owned());
                        }
                        let mut g_obj = serde_json::Map::new();
                        g_obj.insert("chapters".to_owned(), json!(ch_out));
                        if let Some(msg) = obj.get("message") {
                            let Some(s) = msg.as_str() else {
                                return Err(format!(
                                    "invalid params: `{key}[{idx}].message` must be a string"
                                ));
                            };
                            g_obj.insert("message".to_owned(), json!(s));
                        }
                        out.push(Value::Object(g_obj));
                    }
                    validated.insert(key.clone(), json!(out));
                }
                None => {
                    return Err(format!(
                        "invalid params: `{key}` must be an array of `{{ chapters, message? }}` objects"
                    ));
                }
            },
        }
    }
    Ok(Value::Object(validated))
}

const MAX_INLINE_TEXT_CONTENT_BYTES: usize = 64 * 1024;

fn format_tool_text_content(result: &Value) -> String {
    let compact = serde_json::to_string(result).unwrap_or_else(|_| result.to_string());
    if compact.len() <= MAX_INLINE_TEXT_CONTENT_BYTES {
        return compact;
    }
    let mut parts = vec![format!("{} bytes", compact.len())];
    if let Some(obj) = result.as_object() {
        for key in ["files", "entries", "matches", "chapters", "views", "omitted_paths"] {
            if let Some(arr) = obj.get(key).and_then(Value::as_array) {
                parts.push(format!("{key}={}", arr.len()));
            }
        }
        if let Some(omitted) = obj.get("omitted_count").and_then(Value::as_u64) {
            parts.push(format!("omitted_count={omitted}"));
        }
        if obj.get("truncated").and_then(Value::as_bool) == Some(true) {
            parts.push("truncated=true".to_owned());
        }
    }
    format!(
        "Response summary ({}); full payload is in structuredContent.",
        parts.join(", ")
    )
}

fn send_tool_result(stdout: &mut impl Write, id: &Value, result: &Value) -> io::Result<()> {
    let text = format_tool_text_content(result);
    send_result(
        stdout,
        id,
        &json!({
            "content": [{ "type": "text", "text": text }],
            "isError": false,
            "structuredContent": result,
        }),
    )
}

fn send_tool_error(stdout: &mut impl Write, id: &Value, message: &str) -> io::Result<()> {
    send_result(
        stdout,
        id,
        &json!({
            "content": [{ "type": "text", "text": message }],
            "isError": true,
        }),
    )
}

fn connection_diagnosis(root: &Path, err: &io::Error) -> String {
    let endpoint = endpoint_display(root);
    let hint = match err.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => {
            " (daemon not running; start it with `sheaf daemon start`)"
        }
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => {
            " (daemon did not answer within the protocol deadline)"
        }
        _ => "",
    };
    #[cfg(unix)]
    let label = "socket";
    #[cfg(windows)]
    let label = "endpoint";
    format!(
        "cannot reach the sheaf daemon: {err}\n{label}: {}{hint}",
        endpoint.display()
    )
}

fn send_result(stdout: &mut impl Write, id: &Value, result: &Value) -> io::Result<()> {
    write_message(stdout, &json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

fn handle_discover(args: &Value, pinned_root: Option<&Path>) -> Result<Value, String> {
    discover_with_readiness(args, pinned_root)
}

/// Read-only bounded repository discovery with per-repo readiness probing (Issue #27).
/// Enforces pinned-server isolation when `pinned_root` is `Some`.
pub fn discover_with_readiness(
    args: &Value,
    pinned_root: Option<&Path>,
) -> Result<Value, String> {
    let run_doctor = args
        .get("run_doctor")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let include_unenrolled = args
        .get("include_unenrolled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let max_depth = args
        .get("max_depth")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or(DEFAULT_DISCOVER_DEPTH);
    let max_entries = args
        .get("max_entries")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or(DEFAULT_DISCOVER_ENTRIES);
    let max_repos = args
        .get("max_repos")
        .and_then(Value::as_u64)
        .map(|n| n as usize)
        .unwrap_or(DEFAULT_DISCOVER_REPOS);

    let mut workspace = args
        .get("workspace")
        .or_else(|| args.get("root"))
        .and_then(Value::as_str)
        .map(PathBuf::from);
    let mut targets: Vec<PathBuf> = args
        .get("targets")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default();

    let pinned_canon_opt = pinned_root.map(|p| {
        p.canonicalize()
            .unwrap_or_else(|_| p.to_path_buf())
    });

    if let Some(ref pinned_canon) = pinned_canon_opt {
        if let Some(ref ws) = workspace {
            let ws_canon = ws.canonicalize().unwrap_or_else(|_| ws.clone());
            if !ws_canon.starts_with(pinned_canon) {
                return Err(format!(
                    "discovery outside pinned repository root {} is refused (--root isolation)",
                    pinned_canon.display()
                ));
            }
        } else {
            workspace = Some(pinned_canon.clone());
        }
        for t in &targets {
            let t_canon = t.canonicalize().unwrap_or_else(|_| t.clone());
            if !t_canon.starts_with(pinned_canon) {
                return Err(format!(
                    "target {} is outside pinned repository root {} (--root isolation)",
                    t.display(),
                    pinned_canon.display()
                ));
            }
        }
        if targets.is_empty() && workspace.as_ref() == Some(pinned_canon) {
            targets.push(pinned_canon.clone());
        }
    }

    let report = discover_repos(&DiscoverOptions {
        workspace,
        scope_root: pinned_canon_opt.clone(),
        targets,
        max_depth,
        max_entries,
        max_repos,
        include_unenrolled,
    })?;

    let mut repos_json = Vec::with_capacity(report.repos.len());
    for repo in &report.repos {
        if let Some(ref pinned_canon) = pinned_canon_opt {
            let rc = repo
                .root
                .canonicalize()
                .unwrap_or_else(|_| repo.root.clone());
            if !rc.starts_with(pinned_canon) {
                continue;
            }
        }
        let mut obj = serde_json::to_value(repo).map_err(|err| err.to_string())?;
        if repo.kind == RepoKind::V2 {
            let readiness = probe_v2_repo_readiness(&repo.root, run_doctor);
            if let (Some(map), Some(rmap)) = (obj.as_object_mut(), readiness.as_object()) {
                for (k, v) in rmap {
                    map.insert(k.clone(), v.clone());
                }
            }
        } else {
            if let Some(map) = obj.as_object_mut() {
                map.insert("readiness".to_owned(), json!("not_enrolled"));
                map.insert("daemon_running".to_owned(), json!(false));
                map.insert("doctor_checked".to_owned(), json!(false));
                map.insert("integrity".to_owned(), json!("unchecked"));
            }
        }
        repos_json.push(obj);
    }

    let managed_views_targeted: Vec<_> = report
        .managed_views_targeted
        .into_iter()
        .filter(|mv| {
            pinned_canon_opt.as_ref().is_none_or(|pinned_canon| {
                let sc = mv
                    .store_root
                    .canonicalize()
                    .unwrap_or_else(|_| mv.store_root.clone());
                sc.starts_with(pinned_canon)
            })
        })
        .collect();

    let resolved_targets: Vec<_> = report
        .resolved_targets
        .into_iter()
        .filter(|rt| {
            pinned_canon_opt.as_ref().is_none_or(|pinned_canon| {
                let owner = rt.store_root.as_ref().or(rt.resolved_root.as_ref());
                owner.is_some_and(|p| {
                    let c = p.canonicalize().unwrap_or_else(|_| p.clone());
                    c.starts_with(pinned_canon)
                })
            })
        })
        .collect();

    Ok(json!({
        "read_only": true,
        "workspace": report.workspace.display().to_string(),
        "max_depth": report.max_depth,
        "max_entries": report.max_entries,
        "max_repos": report.max_repos,
        "entries_scanned": report.entries_scanned,
        "truncated": report.truncated,
        "repos": repos_json,
        "managed_views_targeted": managed_views_targeted,
        "resolved_targets": resolved_targets,
        "inaccessible_paths": report.inaccessible_paths,
    }))
}

fn probe_v2_repo_readiness(root: &Path, run_doctor: bool) -> Value {
    match call(root, &Request::new(1, "status", json!({ "compact": true }))) {
        Ok(Response {
            error: None,
            result: Some(st),
            ..
        }) => {
            let open_conflicts = st
                .get("open_conflicts")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let commit_uncertain = st
                .get("commit_uncertain")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let (doctor_checked, integrity, doctor_error) = if run_doctor {
                match call(root, &Request::new(2, "doctor", json!({}))) {
                    Ok(Response {
                        error: None,
                        result: Some(doc),
                        ..
                    }) => {
                        let clean = doc
                            .get("clean")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        (true, if clean { "clean" } else { "issues" }, Value::Null)
                    }
                    Ok(Response {
                        error: Some(err), ..
                    }) => (true, "error", json!(err.message)),
                    Ok(Response {
                        result: None,
                        error: None,
                        ..
                    }) => (true, "error", json!("empty doctor response")),
                    Err(err) => (true, "error", json!(err.to_string())),
                }
            } else {
                (false, "unchecked", Value::Null)
            };
            let readiness = if integrity == "error" {
                "error"
            } else if open_conflicts > 0 || commit_uncertain || integrity == "issues" {
                "degraded"
            } else {
                "healthy"
            };
            let mut out = json!({
                "readiness": readiness,
                "daemon_running": true,
                "backend": st.get("backend").cloned().unwrap_or(json!("unknown")),
                "last_lsn": st.get("last_lsn").cloned().unwrap_or(json!(0)),
                "open_conflicts": open_conflicts,
                "dirty_buffers_count": st.get("dirty_buffers_count").cloned().unwrap_or(json!(0)),
                "commit_uncertain": commit_uncertain,
                "doctor_checked": doctor_checked,
                "integrity": integrity,
            });
            if !doctor_error.is_null() {
                out["doctor_error"] = doctor_error;
            }
            out
        }
        Ok(Response {
            error: Some(err), ..
        }) => json!({
            "readiness": "error",
            "daemon_running": true,
            "error": err.message,
            "doctor_checked": false,
            "integrity": "unknown",
        }),
        Ok(Response {
            result: None,
            error: None,
            ..
        }) => json!({
            "readiness": "error",
            "daemon_running": true,
            "error": "empty status response",
            "doctor_checked": false,
            "integrity": "unknown",
        }),
        Err(_) => match Store::open_read_only(Arc::new(RealFs), root.to_path_buf()) {
            Ok(ro) => {
                let open_conflicts = ro
                    .timeline()
                    .open_conflicts(0)
                    .map(|v| v.len() as u64)
                    .unwrap_or(0);
                let last_lsn = ro.timeline().last_lsn();
                let (doctor_checked, integrity, problem_count) = if run_doctor {
                    let rep = ro.doctor();
                    let clean = rep.is_clean() && rep.pending_transactions.is_empty();
                    (
                        true,
                        if clean { "clean" } else { "issues" },
                        Some(rep.problems.len() + rep.pending_transactions.len()),
                    )
                } else {
                    (false, "unchecked", None)
                };
                let readiness = if integrity == "error" {
                    "error"
                } else if integrity == "issues" || open_conflicts > 0 {
                    "degraded"
                } else {
                    "offline"
                };
                let mut out = json!({
                    "readiness": readiness,
                    "daemon_running": false,
                    "backend": "offline",
                    "last_lsn": last_lsn,
                    "open_conflicts": open_conflicts,
                    "commit_uncertain": false,
                    "doctor_checked": doctor_checked,
                    "integrity": integrity,
                });
                if let Some(cnt) = problem_count {
                    out["doctor_problems"] = json!(cnt);
                }
                out
            }
            Err(err) => json!({
                "readiness": "error",
                "daemon_running": false,
                "error": err.to_string(),
                "doctor_checked": false,
                "integrity": "unknown",
            }),
        },
    }
}

fn send_error(
    stdout: &mut impl Write,
    id: &Value,
    code: i64,
    message: &str,
    data: Option<Value>,
) -> io::Result<()> {
    let mut error = json!({ "code": code, "message": message });
    if let Some(data) = data {
        error["data"] = data;
    }
    write_message(
        stdout,
        &json!({ "jsonrpc": "2.0", "id": id, "error": error }),
    )
}

fn write_message(stdout: &mut impl Write, message: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut *stdout, message)?;
    stdout.write_all(b"\n")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config(allow_write: bool) -> ServerConfig {
        ServerConfig {
            allow_write,
            actor: "agent/test".to_owned(),
            session: "agent/test-1".to_owned(),
            dynamic_root: false,
        }
    }

    fn find_tool<'a>(tools: &'a [Tool], name: &str) -> &'a Tool {
        tools
            .iter()
            .find(|t| t.name == name)
            .unwrap_or_else(|| panic!("missing tool {name}"))
    }

    #[test]
    fn string_map_arg_spec_generates_expected_schema() {
        let spec = ArgSpec {
            name: "metadata",
            kind: ArgType::StringMap,
            required: false,
            description: "Key-value metadata.",
        };
        assert_eq!(
            spec.schema(),
            json!({
                "type": "object",
                "additionalProperties": { "type": "string" },
                "description": "Key-value metadata.",
            })
        );
    }

    #[test]
    fn tools_list_exposes_wave3_generic_schemas() {
        let ro_list = tools_list_result(&test_config(false));
        let ro_tools = ro_list["tools"].as_array().expect("ro tools array");
        let ro_log = ro_tools
            .iter()
            .find(|t| t["name"] == "sheaf_v2_log")
            .expect("sheaf_v2_log in read-only tools");
        assert_eq!(
            ro_log["inputSchema"]["properties"]["external_ref"]["type"],
            json!("string")
        );

        let rw_list = tools_list_result(&test_config(true));
        let rw_tools = rw_list["tools"].as_array().expect("rw tools array");

        let chapter = rw_tools
            .iter()
            .find(|t| t["name"] == "sheaf_v2_chapter")
            .expect("sheaf_v2_chapter");
        let ch_props = &chapter["inputSchema"]["properties"];
        assert_eq!(
            ch_props["at_lsn"],
            json!({
                "type": "integer",
                "minimum": 0,
                "description": "Optional historical LSN at which to retroactively stamp this Chapter boundary.",
            })
        );
        assert_eq!(
            ch_props["external_ref"],
            json!({
                "type": "string",
                "description": "Optional external correlation reference string indexed for `sheaf_v2_log` filtering.",
            })
        );
        assert_eq!(
            ch_props["metadata"],
            json!({
                "type": "object",
                "additionalProperties": { "type": "string" },
                "description": "Optional flat string key-value metadata attached to this Chapter.",
            })
        );

        for tool_name in ["sheaf_v2_undo", "sheaf_v2_redo", "sheaf_v2_rewind"] {
            let tool = rw_tools
                .iter()
                .find(|t| t["name"] == tool_name)
                .unwrap_or_else(|| panic!("missing {tool_name}"));
            assert_eq!(
                tool["inputSchema"]["properties"]["plan_token"]["type"],
                json!("string"),
                "{tool_name} should expose string plan_token"
            );
        }

        let view = rw_tools
            .iter()
            .find(|t| t["name"] == "sheaf_v2_view")
            .expect("sheaf_v2_view");
        let view_props = &view["inputSchema"]["properties"];
        let actions = view_props["action"]["enum"]
            .as_array()
            .expect("action enum array");
        assert!(actions.contains(&json!("renew_lease")));
        assert!(
            view_props["name"]["description"]
                .as_str()
                .is_some_and(|d| d.contains("renew_lease"))
        );
        assert_eq!(view_props["lease_id"]["type"], json!("string"));
        assert_eq!(view_props["lease_ttl_s"]["type"], json!("integer"));
        assert_eq!(view_props["lease_ttl_s"]["minimum"], json!(0));
        assert_eq!(view_props["disconnect_grace_s"]["type"], json!("integer"));
        assert_eq!(view_props["disconnect_grace_s"]["minimum"], json!(0));
        assert_eq!(view_props["bind_connection"]["type"], json!("boolean"));
        assert_eq!(view_props["external_ref"]["type"], json!("string"));
    }

    #[test]
    fn validate_arguments_accepts_and_rejects_chapter_wave3_fields() {
        let tools = tool_definitions(&test_config(true));
        let chapter = find_tool(&tools, "sheaf_v2_chapter");

        let valid = validate_arguments(
            chapter,
            &json!({
                "label": "wave3-ch",
                "at_lsn": 42,
                "external_ref": "ext-123",
                "metadata": { "k1": "v1", "k2": "" }
            }),
        )
        .expect("valid chapter args");
        assert_eq!(valid["at_lsn"], json!(42));
        assert_eq!(valid["external_ref"], json!("ext-123"));
        assert_eq!(valid["metadata"], json!({ "k1": "v1", "k2": "" }));

        let empty_meta = validate_arguments(
            chapter,
            &json!({ "label": "empty-meta", "metadata": {} }),
        )
        .expect("empty StringMap object allowed");
        assert_eq!(empty_meta["metadata"], json!({}));

        for bad_metadata in [
            json!("not-an-object"),
            json!(["a", "b"]),
            json!(42),
            json!(null),
            json!(true),
            json!({ "k": 123 }),
            json!({ "k": true }),
            json!({ "k": null }),
            json!({ "k": ["nested"] }),
            json!({ "k": { "nested": "v" } }),
        ] {
            let err = validate_arguments(
                chapter,
                &json!({ "label": "bad", "metadata": bad_metadata }),
            )
            .expect_err("non-string-map metadata must be rejected");
            assert!(err.contains("metadata"), "unexpected error: {err}");
        }

        for bad_at_lsn in [json!(-1), json!(1.5), json!("42"), json!(true)] {
            let err = validate_arguments(
                chapter,
                &json!({ "label": "bad-lsn", "at_lsn": bad_at_lsn }),
            )
            .expect_err("invalid at_lsn must be rejected");
            assert!(err.contains("at_lsn"), "unexpected error: {err}");
        }

        for bad_ext_ref in [json!(42), json!(false), json!({})] {
            let err = validate_arguments(
                chapter,
                &json!({ "label": "bad-ref", "external_ref": bad_ext_ref }),
            )
            .expect_err("non-string external_ref must be rejected");
            assert!(err.contains("external_ref"), "unexpected error: {err}");
        }
    }

    #[test]
    fn validate_arguments_accepts_and_rejects_log_and_plan_token_fields() {
        let tools = tool_definitions(&test_config(true));

        let log = find_tool(&tools, "sheaf_v2_log");
        let valid_log = validate_arguments(log, &json!({ "external_ref": "task/" }))
            .expect("valid log external_ref");
        assert_eq!(valid_log["external_ref"], json!("task/"));
        let bad_log = validate_arguments(log, &json!({ "external_ref": 7 }))
            .expect_err("non-string log external_ref must be rejected");
        assert!(bad_log.contains("external_ref"));

        for tool_name in ["sheaf_v2_undo", "sheaf_v2_redo", "sheaf_v2_rewind"] {
            let tool = find_tool(&tools, tool_name);
            let valid = validate_arguments(tool, &json!({ "plan_token": "tplan-abc123" }))
                .expect("valid plan_token");
            assert_eq!(valid["plan_token"], json!("tplan-abc123"));

            for bad_tok in [json!(123), json!(true), json!({})] {
                let err = validate_arguments(tool, &json!({ "plan_token": bad_tok }))
                    .expect_err("non-string plan_token must be rejected");
                assert!(err.contains("plan_token"), "unexpected error: {err}");
            }
        }
    }

    #[test]
    fn validate_arguments_accepts_and_rejects_view_lease_and_external_ref_fields() {
        let tools = tool_definitions(&test_config(true));
        let view = find_tool(&tools, "sheaf_v2_view");

        let renew = validate_arguments(
            view,
            &json!({
                "action": "renew_lease",
                "name": "exp-1",
                "lease_id": "lease-77",
                "lease_ttl_s": 120,
                "disconnect_grace_s": 0,
                "bind_connection": true,
            }),
        )
        .expect("valid renew_lease args");
        assert_eq!(renew["action"], json!("renew_lease"));
        assert_eq!(renew["name"], json!("exp-1"));
        assert_eq!(renew["lease_id"], json!("lease-77"));
        assert_eq!(renew["lease_ttl_s"], json!(120));
        assert_eq!(renew["disconnect_grace_s"], json!(0));
        assert_eq!(renew["bind_connection"], json!(true));

        let spawn = validate_arguments(
            view,
            &json!({
                "action": "spawn",
                "name": "exp-2",
                "external_ref": "view-ref-9",
                "lease_id": "lease-88",
                "lease_ttl_s": 300,
                "disconnect_grace_s": 10,
                "bind_connection": false,
            }),
        )
        .expect("valid spawn args");
        assert_eq!(spawn["external_ref"], json!("view-ref-9"));
        assert_eq!(spawn["bind_connection"], json!(false));

        let bad_action = validate_arguments(view, &json!({ "action": "unknown_lease_op" }))
            .expect_err("unknown action must be rejected");
        assert!(bad_action.contains("action"));

        for (bad_args, expected_field) in [
            (json!({ "action": "renew_lease", "lease_id": 123 }), "lease_id"),
            (json!({ "action": "renew_lease", "lease_ttl_s": -1 }), "lease_ttl_s"),
            (json!({ "action": "renew_lease", "lease_ttl_s": "60" }), "lease_ttl_s"),
            (json!({ "action": "renew_lease", "disconnect_grace_s": -5 }), "disconnect_grace_s"),
            (json!({ "action": "renew_lease", "disconnect_grace_s": 1.5 }), "disconnect_grace_s"),
            (json!({ "action": "renew_lease", "bind_connection": "true" }), "bind_connection"),
            (json!({ "action": "spawn", "external_ref": ["a"] }), "external_ref"),
        ] {
            let err = validate_arguments(view, &bad_args)
                .expect_err("invalid view lease/external_ref arg must be rejected");
            assert!(
                err.contains(expected_field),
                "expected `{expected_field}` in error: {err}"
            );
        }
    }

    #[test]
    fn tools_list_exposes_phase_b_schemas_and_preserves_exact_toolset() {
        let expected_ro_names = [
            "sheaf_v2_status",
            "sheaf_v2_log",
            "sheaf_v2_diff",
            "sheaf_v2_doctor",
            "sheaf_v2_recover",
            "sheaf_v2_grep",
            "sheaf_v2_drafts",
            "sheaf_v2_session_summary",
            "sheaf_v2_usage",
            "sheaf_v2_discover",
            "sheaf_v2_report_issue",
        ];
        let expected_rw_extra = [
            "sheaf_v2_chapter",
            "sheaf_v2_undo",
            "sheaf_v2_redo",
            "sheaf_v2_rewind",
            "sheaf_v2_compact",
            "sheaf_v2_gc",
            "sheaf_v2_branch",
            "sheaf_v2_reconcile",
            "sheaf_v2_view",
            "sheaf_v2_verify",
            "sheaf_v2_commit",
            "sheaf_v2_purge",
        ];

        let ro_list = tools_list_result(&test_config(false));
        let ro_tools = ro_list["tools"].as_array().expect("ro tools array");
        let ro_names: Vec<&str> = ro_tools
            .iter()
            .map(|t| t["name"].as_str().expect("tool name"))
            .collect();
        assert_eq!(ro_names, expected_ro_names);

        let rw_list = tools_list_result(&test_config(true));
        let rw_tools = rw_list["tools"].as_array().expect("rw tools array");
        let rw_names: Vec<&str> = rw_tools
            .iter()
            .map(|t| t["name"].as_str().expect("tool name"))
            .collect();
        let mut expected_all = expected_ro_names.to_vec();
        expected_all.extend_from_slice(&expected_rw_extra);
        assert_eq!(rw_names, expected_all);

        for forbidden_prefix_or_name in [
            "hub_",
            "subscribe",
            "reconcile_and_attribute",
            "attribution_lease",
            "undo_batch",
        ] {
            for name in &rw_names {
                assert!(
                    !name.contains(forbidden_prefix_or_name),
                    "unexpected Novelite-specific tool `{name}` exposed in sheaf-mcp"
                );
            }
        }

        // 1. sheaf_v2_log: exposes `expand` and remains strictly read-only.
        let ro_log = ro_tools
            .iter()
            .find(|t| t["name"] == "sheaf_v2_log")
            .expect("sheaf_v2_log in read-only tools");
        assert_eq!(ro_log["annotations"]["readOnlyHint"], json!(true));
        assert_eq!(ro_log["annotations"]["destructiveHint"], json!(false));
        let log_expand = &ro_log["inputSchema"]["properties"]["expand"];
        assert_eq!(log_expand["type"], json!("boolean"));
        assert!(
            log_expand["description"]
                .as_str()
                .is_some_and(|d| !d.is_empty())
        );

        // 2. sheaf_v2_view: exposes `refresh`, `from`, `reset_paths`, `keep_diverged`.
        let view = rw_tools
            .iter()
            .find(|t| t["name"] == "sheaf_v2_view")
            .expect("sheaf_v2_view");
        let view_props = &view["inputSchema"]["properties"];
        let view_actions = view_props["action"]["enum"]
            .as_array()
            .expect("view action enum");
        assert!(view_actions.contains(&json!("refresh")));
        assert!(
            view_props["name"]["description"]
                .as_str()
                .is_some_and(|d| d.contains("refresh"))
        );
        assert!(
            view_props["dry_run"]["description"]
                .as_str()
                .is_some_and(|d| d.contains("refresh"))
        );
        assert_eq!(
            view_props["from"]["oneOf"],
            json!([
                { "type": "integer", "minimum": 0 },
                { "type": "string" }
            ])
        );
        assert_eq!(view_props["reset_paths"]["type"], json!("array"));
        assert_eq!(view_props["reset_paths"]["items"]["type"], json!("string"));
        assert_eq!(view_props["keep_diverged"]["type"], json!("boolean"));
        for field in ["from", "reset_paths", "keep_diverged"] {
            assert!(
                view_props[field]["description"]
                    .as_str()
                    .is_some_and(|d| !d.is_empty()),
                "missing description for `{field}` on sheaf_v2_view"
            );
        }

        // 3. sheaf_v2_commit: exposes `chapters`, `mode`, `all_actors`, `compact_chapters`, `squash_history`, `allow_staged`.
        let commit = rw_tools
            .iter()
            .find(|t| t["name"] == "sheaf_v2_commit")
            .expect("sheaf_v2_commit");
        let commit_props = &commit["inputSchema"]["properties"];
        assert_eq!(commit_props["chapters"]["type"], json!("array"));
        assert_eq!(commit_props["chapters"]["items"]["type"], json!("string"));
        assert_eq!(commit_props["mode"]["type"], json!("string"));
        assert_eq!(commit_props["mode"]["enum"], json!(["stack", "squash"]));
        for flag in [
            "all_actors",
            "compact_chapters",
            "squash_history",
            "allow_staged",
        ] {
            assert_eq!(commit_props[flag]["type"], json!("boolean"));
        }
        for field in [
            "chapters",
            "chapter_groups",
            "mode",
            "all_actors",
            "compact_chapters",
            "squash_history",
            "allow_staged",
        ] {
            assert!(
                commit_props[field]["description"]
                    .as_str()
                    .is_some_and(|d| !d.is_empty()),
                "missing description for `{field}` on sheaf_v2_commit"
            );
        }
        assert_eq!(commit_props["chapter_groups"]["type"], json!("array"));
    }

    #[test]
    fn wave2_mcp_chapter_list_log_kinds_and_chapter_groups_validate() {
        let cfg = test_config(true);
        let tools = tool_definitions(&cfg);
        let ch_tool = tools
            .iter()
            .find(|t| t.name == "sheaf_v2_chapter")
            .unwrap();
        let ch_list = validate_arguments(
            ch_tool,
            &json!({ "action": "list", "uncommitted_only": true, "limit": 20 }),
        )
        .expect("valid chapter list");
        assert_eq!(ch_list["action"], "list");

        let log_tool = tools.iter().find(|t| t.name == "sheaf_v2_log").unwrap();
        let log_v = validate_arguments(log_tool, &json!({ "kinds": ["chapter"] }))
            .expect("valid log kinds");
        assert_eq!(log_v["kinds"], json!(["chapter"]));

        let commit_tool = tools.iter().find(|t| t.name == "sheaf_v2_commit").unwrap();
        let cg = validate_arguments(
            commit_tool,
            &json!({
                "chapter_groups": [
                    { "chapters": ["c1", "c2"], "message": "feat: one" },
                    { "chapters": ["c3"] }
                ]
            }),
        )
        .expect("valid chapter_groups");
        assert_eq!(cg["chapter_groups"].as_array().unwrap().len(), 2);
        assert!(
            validate_arguments(
                commit_tool,
                &json!({ "chapter_groups": [{ "chapters": [] }] })
            )
            .is_err()
        );
        assert!(
            validate_arguments(
                commit_tool,
                &json!({ "chapter_groups": [{ "chapters": ["c1"], "bogus": 1 }] })
            )
            .is_err()
        );
    }

    #[test]
    fn validate_and_forward_phase_b_params_match_protocol_dtos() {
        use sheaf_protocol::{CommitParams, LogParams, ViewParams};

        let cfg = test_config(true);
        let tools = tool_definitions(&cfg);

        // 1. sheaf_v2_log -> LogParams
        let log = find_tool(&tools, "sheaf_v2_log");
        assert!(!log.enforce_policy);
        let log_valid = validate_arguments(log, &json!({ "expand": true, "limit": 50 }))
            .expect("valid log expand args");
        let log_prepared = prepare_daemon_params(log, log_valid, &cfg);
        let log_dto: LogParams =
            serde_json::from_value(log_prepared).expect("LogParams accepts forwarded payload");
        assert_eq!(log_dto.expand, Some(true));
        assert_eq!(log_dto.limit, Some(50));

        for bad_expand in [json!("true"), json!(1), json!(null)] {
            let err = validate_arguments(log, &json!({ "expand": bad_expand }))
                .expect_err("non-boolean expand must be rejected");
            assert!(err.contains("expand"), "unexpected error: {err}");
        }

        // 2. sheaf_v2_view -> ViewParams (`spawn` with `from`, `refresh` with `reset_paths`/`keep_diverged`/`dry_run`)
        let view = find_tool(&tools, "sheaf_v2_view");
        for from_val in [json!("chapter:c1"), json!(42)] {
            let spawn_valid = validate_arguments(
                view,
                &json!({
                    "action": "spawn",
                    "name": "hist-view",
                    "from": from_val,
                }),
            )
            .expect("valid view spawn with from");
            let spawn_prepared = prepare_daemon_params(view, spawn_valid, &cfg);
            let spawn_dto: ViewParams = serde_json::from_value(spawn_prepared)
                .expect("ViewParams accepts forwarded spawn payload");
            assert_eq!(spawn_dto.action, "spawn");
            assert_eq!(spawn_dto.name.as_deref(), Some("hist-view"));
            assert_eq!(spawn_dto.from, Some(from_val));
            assert_eq!(spawn_dto.no_git_worktree, Some(true));
            assert_eq!(spawn_dto.policy.as_deref(), Some("temporary"));
            assert_eq!(spawn_dto.caller_actor.as_deref(), Some("agent/test"));
            assert_eq!(spawn_dto.enforce_agent_policy, Some(true));
        }

        let refresh_valid = validate_arguments(
            view,
            &json!({
                "action": "refresh",
                "name": "live-view",
                "reset_paths": ["src/a.rs", "README.md"],
                "keep_diverged": true,
                "dry_run": true,
            }),
        )
        .expect("valid view refresh args");
        let refresh_prepared = prepare_daemon_params(view, refresh_valid, &cfg);
        assert!(refresh_prepared.get("no_git_worktree").is_none());
        assert!(refresh_prepared.get("policy").is_none());
        let refresh_dto: ViewParams = serde_json::from_value(refresh_prepared)
            .expect("ViewParams accepts forwarded refresh payload");
        assert_eq!(refresh_dto.action, "refresh");
        assert_eq!(refresh_dto.name.as_deref(), Some("live-view"));
        assert_eq!(
            refresh_dto.reset_paths,
            Some(vec!["src/a.rs".to_owned(), "README.md".to_owned()])
        );
        assert_eq!(refresh_dto.keep_diverged, Some(true));
        assert_eq!(refresh_dto.dry_run, Some(true));
        assert_eq!(refresh_dto.caller_actor.as_deref(), Some("agent/test"));
        assert_eq!(refresh_dto.enforce_agent_policy, Some(true));

        for (bad_args, expected_field) in [
            (json!({ "action": "spawn", "from": -1 }), "from"),
            (json!({ "action": "spawn", "from": true }), "from"),
            (json!({ "action": "spawn", "from": {} }), "from"),
            (json!({ "action": "refresh", "reset_paths": "a.txt" }), "reset_paths"),
            (json!({ "action": "refresh", "reset_paths": [1] }), "reset_paths"),
            (json!({ "action": "refresh", "keep_diverged": "yes" }), "keep_diverged"),
        ] {
            let err = validate_arguments(view, &bad_args)
                .expect_err("invalid view Phase B arg must be rejected");
            assert!(
                err.contains(expected_field),
                "expected `{expected_field}` in error: {err}"
            );
        }

        // 3. sheaf_v2_commit -> CommitParams
        let commit = find_tool(&tools, "sheaf_v2_commit");
        assert!(!commit.enforce_policy);
        let commit_valid = validate_arguments(
            commit,
            &json!({
                "chapters": ["c1", "c2"],
                "mode": "squash",
                "all_actors": true,
                "compact_chapters": true,
                "squash_history": false,
                "allow_staged": true,
                "git_args": ["-m", "feat: commit chapters"],
                "dry_run": true,
            }),
        )
        .expect("valid commit chapters args");
        let commit_prepared = prepare_daemon_params(commit, commit_valid, &cfg);
        assert!(commit_prepared.get("caller_actor").is_none());
        let commit_dto: CommitParams = serde_json::from_value(commit_prepared)
            .expect("CommitParams accepts forwarded payload");
        assert_eq!(
            commit_dto.chapters,
            Some(vec!["c1".to_owned(), "c2".to_owned()])
        );
        assert_eq!(commit_dto.mode.as_deref(), Some("squash"));
        assert_eq!(commit_dto.all_actors, Some(true));
        assert_eq!(commit_dto.compact_chapters, Some(true));
        assert_eq!(commit_dto.squash_history, Some(false));
        assert_eq!(commit_dto.allow_staged, Some(true));
        assert_eq!(
            commit_dto.git_args,
            Some(vec!["-m".to_owned(), "feat: commit chapters".to_owned()])
        );
        assert_eq!(commit_dto.dry_run, Some(true));

        let stack_valid = validate_arguments(
            commit,
            &json!({ "chapters": ["c1"], "mode": "stack" }),
        )
        .expect("stack mode allowed");
        let stack_dto: CommitParams =
            serde_json::from_value(prepare_daemon_params(commit, stack_valid, &cfg))
                .expect("CommitParams accepts stack mode");
        assert_eq!(stack_dto.mode.as_deref(), Some("stack"));

        for (bad_args, expected_field) in [
            (json!({ "chapters": "c1" }), "chapters"),
            (json!({ "chapters": [123] }), "chapters"),
            (json!({ "mode": "rebase" }), "mode"),
            (json!({ "mode": 1 }), "mode"),
            (json!({ "all_actors": "true" }), "all_actors"),
            (json!({ "compact_chapters": 1 }), "compact_chapters"),
            (json!({ "squash_history": [] }), "squash_history"),
            (json!({ "allow_staged": {} }), "allow_staged"),
        ] {
            let err = validate_arguments(commit, &bad_args)
                .expect_err("invalid commit Phase B arg must be rejected");
            assert!(
                err.contains(expected_field),
                "expected `{expected_field}` in error: {err}"
            );
        }
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;
    use sheaf_protocol::{ENDPOINT_FILE, Response};
    use sheaf_store::fs::RealFs;
    use sheaf_store::store::Store;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    #[test]
    fn connection_diagnosis_names_windows_endpoint_file() {
        let diag = connection_diagnosis(
            Path::new(r"C:\repo"),
            &io::Error::new(io::ErrorKind::NotFound, "missing endpoint"),
        );
        assert!(diag.contains("endpoint:"));
        assert!(diag.contains(ENDPOINT_FILE));
        assert!(diag.contains("sheaf daemon start"));
    }

    #[test]
    fn mcp_stdio_roundtrip_calls_windows_control_pipe() {
        let dir = tempfile::tempdir().expect("tempdir");
        Store::init(Arc::new(RealFs), dir.path().to_path_buf()).expect("init store");

        let root = dir.path().to_path_buf();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_srv = Arc::clone(&stop);
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let handle = std::thread::spawn(move || {
            let server = sheafd::server::ControlServer::bind(&root).expect("bind pipe");
            ready_tx.send(()).unwrap();
            while !stop_srv.load(AtomicOrdering::Relaxed) {
                server
                    .serve_pending(&mut |req| match req.method.as_str() {
                        "status" => Response::ok(
                            req.id,
                            json!({ "backend": "windows", "last_lsn": 42 }),
                        ),
                        other => Response::err(
                            req.id,
                            "method_not_found",
                            format!("unknown method: {other}"),
                            None,
                        ),
                    })
                    .expect("serve_pending");
                std::thread::sleep(Duration::from_millis(5));
            }
            server.remove_socket();
        });

        ready_rx.recv().unwrap();

        let input = concat!(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#,
            "\n",
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sheaf_v2_status","arguments":{}}}"#,
            "\n",
        );
        let mut cursor = io::Cursor::new(input.as_bytes());
        let mut out = Vec::new();
        run_loop_with_io(
            Some(dir.path()),
            ServerConfig::from_env(false),
            &mut cursor,
            &mut out,
        )
        .expect("run_loop_with_io");

        stop.store(true, AtomicOrdering::Relaxed);
        handle.join().unwrap();

        let lines: Vec<Value> = String::from_utf8(out)
            .expect("utf8 output")
            .lines()
            .map(|l| serde_json::from_str(l).expect("valid json response"))
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(
            lines[0]["result"]["protocolVersion"],
            json!(MCP_PROTOCOL_VERSION)
        );
        let tools = lines[1]["result"]["tools"].as_array().expect("tools array");
        assert!(tools.iter().any(|t| t["name"] == "sheaf_v2_status"));
        assert_eq!(lines[2]["result"]["isError"], json!(false));
        let structured = &lines[2]["result"]["structuredContent"];
        assert_eq!(structured["backend"], json!("windows"));
        assert_eq!(structured["last_lsn"], json!(42));
    }

    #[test]
    fn send_tool_result_summarizes_large_payload_without_duplicating_text() {
        let large_diff = "x".repeat(80_000);
        let payload = json!({
            "root": "/repo",
            "files": [{ "path": "big.txt", "unified_diff": large_diff }],
            "truncated": true,
            "omitted_count": 3,
            "omitted_paths": ["a.txt", "b.txt", "c.txt"],
        });
        let mut out = Vec::new();
        send_tool_result(&mut out, &json!(1), &payload).expect("send_tool_result");
        let resp: Value = serde_json::from_slice(&out).expect("valid json");
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.len() < 512,
            "expected short summary for large payload, got {} bytes: {text}",
            text.len()
        );
        assert!(text.contains("files=1"));
        assert!(text.contains("truncated=true"));
        assert!(text.contains("omitted_count=3"));
        assert_eq!(
            resp["result"]["structuredContent"]["files"][0]["path"],
            json!("big.txt")
        );
        assert_eq!(
            resp["result"]["structuredContent"]["files"][0]["unified_diff"]
                .as_str()
                .unwrap()
                .len(),
            80_000
        );
    }
}
