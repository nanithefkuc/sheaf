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
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Value, json};
use sheaf_protocol::{PROTOCOL_VERSION, Request, call, endpoint_display};
use sheaf_store::format::{StoreProbe, probe};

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
        let actor = std::env::var("SHEAF_ACTOR")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "agent/mcp".to_owned());
        let session = std::env::var("SHEAF_SESSION")
            .ok()
            .filter(|s| !s.trim().is_empty())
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
    RefOrInteger,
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
            ArgType::RefOrInteger => json!({
                "oneOf": [
                    { "type": "integer", "minimum": 0 },
                    { "type": "string" }
                ]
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
}

impl ToolAnnotations {
    const READ_ONLY: Self = Self {
        read_only: true,
        destructive: false,
        idempotent: true,
    };
    const WRITE_SAFE: Self = Self {
        read_only: false,
        destructive: false,
        idempotent: false,
    };
    const WRITE_DESTRUCTIVE: Self = Self {
        read_only: false,
        destructive: true,
        idempotent: false,
    };

    fn to_json(self) -> Value {
        json!({
            "readOnlyHint": self.read_only,
            "destructiveHint": self.destructive,
            "idempotentHint": self.idempotent,
            "openWorldHint": false,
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
            args: vec![],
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
    ]
}

fn write_tools() -> Vec<Tool> {
    vec![
        Tool {
            name: "sheaf_v2_chapter",
            method: "chapter",
            description: "Stamp a named Chapter boundary on the timeline (recommended at the start of every agent turn so the whole turn can be inspected or undone cleanly).",
            args: vec![
                ArgSpec {
                    name: "label",
                    kind: ArgType::String,
                    required: true,
                    description: "Non-empty Chapter label (e.g. \"before-auth-refactor\").",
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
                    kind: ArgType::Enum(&["list", "spawn", "diff", "exec", "apply", "drop"]),
                    required: true,
                    description: "View lifecycle action.",
                },
                ArgSpec {
                    name: "name",
                    kind: ArgType::String,
                    required: false,
                    description: "View name (required for spawn, diff, exec, apply, drop).",
                },
                ArgSpec {
                    name: "no_git_worktree",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `spawn`: skip stub gitfile setup.",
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
                    description: "For `apply`: preview apply plan and verify hook without modifying main.",
                },
                ArgSpec {
                    name: "force",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `apply`: override cascade hazards (never bypasses actor authorization).",
                },
                ArgSpec {
                    name: "verify",
                    kind: ArgType::Boolean,
                    required: false,
                    description: "For `apply`: override whether to run the `[verify]` hook inside the View before applying.",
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
            description: "Record a Sheaf commit frame spanning recent Sheets and invoke `git commit` (supports `dry_run: true`).",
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
    if config.dynamic_root {
        for tool in &mut tools {
            tool.args.push(ArgSpec {
                name: "root",
                kind: ArgType::String,
                required: false,
                description: "Path to or inside a Sheaf v2 repository (defaults to the server's current working directory).",
            });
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
                        "no Sheaf v2 store found at or above {}; run `sheaf init` first",
                        start.display()
                    ));
                };
                if parent == cur {
                    return Err(format!(
                        "no Sheaf v2 store found at or above {}; run `sheaf init` first",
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
    if tool.enforce_policy {
        if let Some(map) = validated.as_object_mut() {
            map.insert("caller_actor".to_owned(), json!(config.actor));
            map.insert("session".to_owned(), json!(config.session));
            map.insert("enforce_agent_policy".to_owned(), json!(true));
        }
    }

    let request = Request {
        version: PROTOCOL_VERSION,
        id: next_id.fetch_add(1, Ordering::Relaxed) + 1,
        method: tool.method.to_owned(),
        params: validated,
    };
    match call(&resolved_root, &request) {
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
        }
    }
    Ok(Value::Object(validated))
}

fn send_tool_result(stdout: &mut impl Write, id: &Value, result: &Value) -> io::Result<()> {
    let text =
        serde_json::to_string_pretty(result).unwrap_or_else(|_| result.to_string());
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
}
