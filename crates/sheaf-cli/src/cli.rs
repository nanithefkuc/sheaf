//! Command-line surface: the Phase 1.5/2 command subset over the frozen v2
//! control protocol. Unknown subcommands error; there are no v1 aliases
//! (`checkpoint`, `restore`, ... are deliberately absent).

use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "sheaf",
    version,
    about = "Sheaf v2 command-line front end (control protocol version 2)",
    long_about = "Sheaf v2 CLI. Path arguments are repository-relative. The store root is the explicit --root/-C directory, or the nearest ancestor of the working directory containing .sheaf/FORMAT. Legacy v1 stores are refused, never used. Every command except `init` talks to the sheafd daemon over the versioned control socket; mutations require a running daemon (`sheaf daemon start`)."
)]
pub struct Cli {
    /// Repository root. Defaults to the nearest ancestor of the working
    /// directory containing .sheaf/FORMAT.
    #[arg(short = 'C', long = "root", value_name = "PATH", global = true)]
    pub root: Vec<PathBuf>,

    /// Emit machine-readable JSON on stdout (errors stay structured on stderr).
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Enroll a project: create the v2 store and import the current tree as
    /// Base. Works offline; legacy v1 stores are refused unless
    /// --archive-legacy is given.
    Init {
        /// Explicit opt-in: rename a legacy v1 .sheaf/ to .sheaf-v1/ before
        /// initializing. Never clobbers an existing archive.
        #[arg(long)]
        archive_legacy: bool,
    },

    /// Daemon and store status (read-only).
    Status {
        /// Return a compact bounded readiness summary (`doctor_checked: false`, `integrity: "unchecked"`).
        #[arg(long)]
        compact: bool,
    },

    /// Read-only bounded discovery of Sheaf-enrolled and Git repositories with per-repo readiness.
    Discover {
        /// Workspace root directory to scan (defaults to current working directory).
        workspace: Option<std::path::PathBuf>,

        /// Explicit target directories (including View roots to resolve back to their store).
        #[arg(long = "target", value_name = "PATH")]
        targets: Vec<std::path::PathBuf>,

        /// Maximum traversal depth (default 4, max 16).
        #[arg(long = "max-depth", value_name = "N")]
        max_depth: Option<usize>,

        /// Maximum directories scanned (default 2000, max 20000).
        #[arg(long = "max-entries", value_name = "N")]
        max_entries: Option<usize>,

        /// Maximum repositories returned (default 64, max 512).
        #[arg(long = "max-repos", value_name = "N")]
        max_repos: Option<usize>,

        /// Run read-only integrity verification (`doctor`) on each discovered v2 repository.
        #[arg(long)]
        doctor: bool,

        /// Include plain non-Git unenrolled directories in results.
        #[arg(long = "include-unenrolled")]
        include_unenrolled: bool,
    },

    /// Recorded history, newest first (read-only).
    Log {
        /// Restrict to this repository-relative path.
        path: Option<String>,

        /// Maximum number of entries to report.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,

        /// Follow file history across renames (by FileId).
        #[arg(long)]
        follow: bool,

        /// Filter entries by Git branch recorded on commit frames.
        #[arg(long = "git-branch", value_name = "BRANCH")]
        git_branch: Option<String>,

        /// Filter entries by external reference prefix.
        #[arg(long = "external-ref", value_name = "PREFIX")]
        external_ref: Option<String>,

        /// Unfold Chapters collapsed into Git CommitFrames instead of showing folded summaries.
        #[arg(long)]
        expand: bool,

        /// Filter entries to one or more record kinds (`sheet`, `dirop`, `chapter`, `branch`, `commit_frame`). Repeatable or comma-separated.
        #[arg(long = "kind", value_name = "KIND")]
        kind: Vec<String>,

        /// Filter sheet and dirop entries to this actor or its dotted child actors (e.g. `agent/s1` matches `agent/s1.w1`).
        #[arg(long, value_name = "ACTOR")]
        actor: Option<String>,
    },

    /// Delta between two references, or a reference and the live state
    /// (read-only). References may be Lsns, `@`, `@~N`, `chapter:<label>`,
    /// `branch:<name>`, or timestamps.
    Diff {
        /// Positional `from` reference (alternative to `--from`).
        #[arg(value_name = "FROM")]
        from_pos: Option<String>,

        /// Positional `to` reference (alternative to `--to`).
        #[arg(value_name = "TO")]
        to_pos: Option<String>,

        /// From reference (Lsn, `@~N`, `chapter:<label>`, `branch:<name>`, timestamp).
        #[arg(long, value_name = "REF")]
        from: Option<String>,

        /// To reference.
        #[arg(long, value_name = "REF")]
        to: Option<String>,

        /// Restrict to this repository-relative path.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,
    },

    /// Stamp a chapter boundary with this label (mutating; requires daemon),
    /// or list Chapters read-only with `--list` / `sheaf chapter list`.
    Chapter {
        /// Chapter label (or `list` when passed without stamp flags).
        #[arg(required_unless_present = "list")]
        label: Option<String>,

        /// List Chapters read-only instead of stamping a new Chapter.
        #[arg(long, conflicts_with_all = ["scope", "pin", "at_lsn", "external_ref"])]
        list: bool,

        /// Maximum chapters to return when listing.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,

        /// When listing, return only open/uncommitted Chapters.
        #[arg(long)]
        uncommitted: bool,

        /// Scope of the chapter: `all` (default), `actor:<name>`, or `session:<key>`.
        #[arg(long, value_name = "SCOPE")]
        scope: Option<String>,

        /// Pin this chapter so retention cannot expire it.
        #[arg(long)]
        pin: bool,

        /// Stamp the chapter at a specific historical Lsn.
        #[arg(long = "at-lsn", value_name = "LSN")]
        at_lsn: Option<u64>,

        /// Optional external reference tag attached to this chapter.
        #[arg(long = "external-ref", value_name = "REF")]
        external_ref: Option<String>,
    },

    /// Non-linear undo: turn the target Sheets OFF, preserving later edits.
    /// Provide a positional SheetId or one of --chapter, --sheets, --op-group.
    Undo {
        /// Optional positional SheetId to undo.
        #[arg(value_name = "SHEET")]
        sheet: Option<u64>,

        /// Undo the span of this chapter.
        #[arg(long, value_name = "LABEL")]
        chapter: Option<String>,

        /// Comma-separated Sheet ids.
        #[arg(long, value_name = "IDS", value_delimiter = ',')]
        sheets: Option<Vec<u64>>,

        /// Op group id.
        #[arg(long = "op-group", value_name = "ID")]
        op_group: Option<u64>,

        /// Restrict undo to this repository-relative path prefix.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,

        /// Widen chapter undo to include all actors in the span.
        #[arg(long = "all-actors")]
        all_actors: bool,

        /// Narrow undo to Sheets/DirOps authored by this actor or its dotted children.
        #[arg(long, value_name = "ACTOR")]
        actor: Option<String>,

        /// Authorize cascade replacement of untracked occupants only.
        /// --force never bypasses actor authorization.
        #[arg(long)]
        force: bool,

        /// Preview the transaction plan and hazards without modifying disk.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Review-binding plan token from an `undo --dry-run` preview.
        #[arg(long = "plan-token", value_name = "TOKEN")]
        plan_token: Option<String>,
    },

    /// Non-linear redo: turn the target Sheets back ON.
    /// Provide a positional SheetId or one of --chapter, --sheets, --op-group.
    Redo {
        /// Optional positional SheetId to redo.
        #[arg(value_name = "SHEET")]
        sheet: Option<u64>,

        /// Redo the span of this chapter.
        #[arg(long, value_name = "LABEL")]
        chapter: Option<String>,

        /// Comma-separated Sheet ids.
        #[arg(long, value_name = "IDS", value_delimiter = ',')]
        sheets: Option<Vec<u64>>,

        /// Op group id.
        #[arg(long = "op-group", value_name = "ID")]
        op_group: Option<u64>,

        /// Restrict redo to this repository-relative path prefix.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,

        /// Widen chapter redo to include all actors in the span.
        #[arg(long = "all-actors")]
        all_actors: bool,

        /// Narrow redo to Sheets/DirOps authored by this actor or its dotted children.
        #[arg(long, value_name = "ACTOR")]
        actor: Option<String>,

        /// Authorize cascade replacement of untracked occupants only.
        /// --force never bypasses actor authorization.
        #[arg(long)]
        force: bool,

        /// Preview the transaction plan and hazards without modifying disk.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Review-binding plan token from a `redo --dry-run` preview.
        #[arg(long = "plan-token", value_name = "TOKEN")]
        plan_token: Option<String>,
    },

    /// Linear rewind to an exact historical state (Lsn, `@~N`, `chapter:<label>`,
    /// `branch:<name>`, or timestamp). Requires the daemon.
    Rewind {
        /// Target timeline reference (alternative to `--lsn`).
        #[arg(value_name = "REF")]
        target: Option<String>,

        /// Target Lsn (legacy explicit flag).
        #[arg(long, value_name = "LSN")]
        lsn: Option<u64>,

        /// Restrict the rewind to this repository-relative path.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,

        /// Authorize replacing untracked/volatile occupants (preserving them first).
        #[arg(long = "replace-untracked")]
        replace_untracked: bool,

        /// Preview the rewind plan without modifying disk.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Review-binding plan token from a `rewind --dry-run` preview.
        #[arg(long = "plan-token", value_name = "TOKEN")]
        plan_token: Option<String>,
    },

    /// Export recoverable artifacts (read/export only). Never overwrites
    /// worktree files.
    Recover {
        /// Restrict to this repository-relative path.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,

        /// Export the artifacts preserved by this transaction id.
        #[arg(long, value_name = "ID")]
        txn: Option<u64>,

        /// Recover an interrupted in-place WinFsp mount back to its backing
        /// directory using the external topology ledger (offline; Windows).
        #[arg(long)]
        mount: bool,
    },

    /// Integrity sweep (read-only), or `--repair` to recover a latched store.
    Doctor {
        /// Explicitly repair a `REPAIR_REQUIRED`-latched store into a fresh
        /// generation (offline; refuses while a daemon is running).
        #[arg(long)]
        repair: bool,

        /// Inspect Windows WinFsp installation, active mount descriptor, and
        /// in-place topology ledger health without requiring a live store.
        #[arg(long)]
        mount: bool,
    },

    /// Compact (squash) historical Sheets in a range.
    Compact {
        /// Timeline range `<from>..<to>`.
        #[arg(value_name = "RANGE")]
        range: Option<String>,

        /// Range start reference.
        #[arg(long, value_name = "REF")]
        from: Option<String>,

        /// Range end reference.
        #[arg(long, value_name = "REF")]
        to: Option<String>,

        /// Restrict compaction to this repository-relative path prefix.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,

        /// Allow compacting across chapter boundaries.
        #[arg(long = "merge-chapters")]
        merge_chapters: bool,

        /// Preview compaction without mutating the store.
        #[arg(long = "dry-run")]
        dry_run: bool,
    },

    /// Retention and garbage collection.
    Gc {
        /// Report what retention would expire and which pins block it, without mutating.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Override `[retention].horizon_days` for this run.
        #[arg(long = "horizon-days", value_name = "DAYS")]
        horizon_days: Option<u64>,
    },

    /// Manage named branch snapshots.
    Branch {
        #[command(subcommand)]
        command: BranchCommand,
    },

    /// Time-travel full-text search across live, undone, overwritten, and View states.
    Grep {
        /// Regular expression (or literal with `-F`/`--fixed-strings`).
        pattern: String,

        /// Treat pattern as a literal string rather than a regex.
        #[arg(short = 'F', long = "fixed-strings")]
        fixed_strings: bool,

        /// Case-insensitive matching.
        #[arg(short = 'i', long = "ignore-case")]
        ignore_case: bool,

        /// Search only undone / overwritten historical matches.
        #[arg(long)]
        undone: bool,

        /// Search both live and all retained historical states.
        #[arg(long)]
        history: bool,

        /// Restrict to Sheets inside this Chapter span.
        #[arg(long, value_name = "LABEL")]
        chapter: Option<String>,

        /// Restrict to Sheets authored by this actor.
        #[arg(long, value_name = "ACTOR")]
        actor: Option<String>,

        /// Search across all active Views.
        #[arg(long = "all-views")]
        all_views: bool,

        /// Include conflict-marker Sheet lines (excluded by default).
        #[arg(long = "include-conflicts")]
        include_conflicts: bool,

        /// Bound historical search to states at or after this timeline ref.
        #[arg(long, value_name = "REF")]
        since: Option<String>,

        /// Restrict to this repository-relative path prefix.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,

        /// Maximum number of matches to return.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,
    },

    /// Manage isolated overlay Views.
    View {
        #[command(subcommand)]
        command: ViewCommand,
    },

    /// Show read-only disk usage by View and store history category without double-counting shared data.
    #[command(visible_alias = "du")]
    Usage {
        /// Restrict report to View usage.
        #[arg(long)]
        views: bool,

        /// Restrict report to history/store usage.
        #[arg(long)]
        history: bool,

        /// Inspect a single View by name.
        #[arg(long, value_name = "NAME")]
        view: Option<String>,
    },

    /// Run the configured `[verify]` hook (live advisory or `--scratch` frozen View).
    Verify {
        /// Override `[verify].command` for this run.
        #[arg(long, value_name = "CMD")]
        command: Option<String>,

        /// Timeout in seconds.
        #[arg(long, value_name = "SECONDS")]
        timeout: Option<u64>,

        /// Run inside a fresh frozen scratch View rather than the mutable worktree.
        #[arg(long)]
        scratch: bool,

        /// Run inside an existing named View.
        #[arg(long, value_name = "NAME")]
        view: Option<String>,
    },

    /// Record a Sheaf commit frame and invoke `git commit` (or commit selected Chapters cleanly).
    Commit {
        /// Optional timeline range `<from>..<to>` (defaults to last commit frame..@).
        #[arg(value_name = "RANGE", conflicts_with_all = ["chapters", "groups", "from", "to"])]
        range: Option<String>,

        /// Range start reference (alternative to `<RANGE>`).
        #[arg(long, value_name = "REF", conflicts_with_all = ["range", "chapters", "groups"])]
        from: Option<String>,

        /// Range end reference (alternative to `<RANGE>`).
        #[arg(long, value_name = "REF", conflicts_with_all = ["range", "chapters", "groups"])]
        to: Option<String>,

        /// Commit selected Sheaf Chapters directly from their masks without touching `.git/index` or the live worktree (repeatable).
        #[arg(long = "chapter", value_name = "LABEL", group = "chapter_plan", conflicts_with_all = ["range", "from", "to", "groups"])]
        chapters: Vec<String>,

        /// Grouped multi-commit Chapter plan: comma-separated Chapter labels/IDs per commit (repeatable).
        #[arg(long = "group", value_name = "CH1,CH2,...", group = "chapter_plan", conflicts_with_all = ["range", "from", "to", "chapters", "stack", "squash"])]
        groups: Vec<String>,

        /// Optional per-group commit message matching repeatable `--group` entries in order.
        #[arg(long = "group-message", value_name = "MSG", requires = "groups")]
        group_messages: Vec<String>,

        /// Create one Git commit per selected Chapter in order (default when `--chapter` is passed).
        #[arg(long, conflicts_with = "squash", requires = "chapters")]
        stack: bool,

        /// Squash all selected Chapters into a single Git commit.
        #[arg(long, conflicts_with = "stack", requires = "chapters")]
        squash: bool,

        /// Include edits by all actors within each selected Chapter span.
        #[arg(long = "all-actors", requires = "chapter_plan")]
        all_actors: bool,

        /// Physically compact contiguous Sheets inside each committed Chapter when safe.
        #[arg(long = "compact-chapters", requires = "chapter_plan")]
        compact_chapters: bool,

        /// Physically squash Sheet history across all selected Chapters when safe.
        #[arg(long = "squash-history", requires = "chapter_plan")]
        squash_history: bool,

        /// Allow committing selected Chapters even when `.git/index` already has staged changes.
        #[arg(long = "allow-staged", requires = "chapter_plan")]
        allow_staged: bool,

        /// Preview the commit span and changed files without running `git commit`.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Arguments passed directly to `git commit` (after `--`).
        #[arg(last = true)]
        git_args: Vec<String>,
    },

    /// Redact recorded bytes across all generations, blobs, ring, and optionally live files.
    Purge {
        /// Pattern (literal by default, or regex with `--regex`) to redact.
        pattern: Option<String>,

        /// Redact the entire payload of this SheetId.
        #[arg(long, value_name = "ID")]
        sheet: Option<u64>,

        /// Interpret pattern as a regular expression (requires `--live` if live files match).
        #[arg(long)]
        regex: bool,

        /// Also redact matching bytes in live worktree files.
        #[arg(long)]
        live: bool,

        /// Preview what would be redacted without switching generations.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Explicitly authorize deleting undecodable quarantined WAL tails.
        #[arg(long = "delete-undecodable-quarantine")]
        delete_undecodable_quarantine: bool,
    },

    /// Prepare or submit a privacy-safe Sheaf bug report (works offline or outside any store).
    #[command(name = "report-issue")]
    ReportIssue {
        /// Action: `preview` (default offline), `save-draft`, or `submit` (requires SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1).
        #[arg(long, default_value = "preview")]
        action: String,

        /// Issue title (sanitized; no secrets, paths, usernames, hostnames, or diffs).
        #[arg(long)]
        title: String,

        /// Issue description (sanitized).
        #[arg(long)]
        description: String,

        /// Optional reproduction steps.
        #[arg(long)]
        steps: Option<String>,

        /// Optional expected behavior.
        #[arg(long)]
        expected: Option<String>,

        /// Optional actual behavior.
        #[arg(long)]
        actual: Option<String>,

        /// Optional additional context notes.
        #[arg(long)]
        notes: Option<String>,

        /// Optional issue labels (repeatable or comma-separated).
        #[arg(long = "label", value_delimiter = ',')]
        labels: Vec<String>,

        /// Review-binding approval token from `preview` (required for `submit`).
        #[arg(long = "approval-token", value_name = "TOKEN")]
        approval_token: Option<String>,
    },

    /// Mount the Tier F view (FUSE on Linux; opt-in WinFsp on Windows).
    /// Requires the daemon.
    #[command(
        after_long_help = "Optional Windows Tier F uses WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos (https://github.com/winfsp/winfsp)."
    )]
    Up {
        /// Mountpoint path or Windows drive letter (Windows Tier F separate mountpoint,
        /// e.g. `X:` or `../repo.sheaf-mount`).
        #[arg(long, value_name = "PATH")]
        mount: Option<PathBuf>,

        /// Opt in to replacing the workspace directory in place via an external
        /// same-volume move-aside and recovery ledger (Windows only).
        #[arg(long = "in-place")]
        in_place: bool,

        /// Authorize cascade replacement of untracked occupants only;
        /// never bypasses authorization.
        #[arg(long)]
        force: bool,
    },

    /// Unmount the FUSE view back to watcher reconciliation.
    Down {
        /// Lazy unmount: detach now, clean up when holders release.
        #[arg(long)]
        lazy: bool,
    },

    /// Stream real-time daemon or hub events as compact NDJSON lines on stdout.
    Subscribe {
        /// Explicit control socket path (Unix) or endpoint file path (Windows).
        #[arg(long, value_name = "PATH")]
        socket: Option<PathBuf>,

        /// Filter events to these repository roots (repeatable).
        #[arg(id = "root", short = 'C', long = "root", value_name = "DIR")]
        roots: Vec<PathBuf>,

        /// Filter events by event kind (repeatable).
        #[arg(long = "event", value_name = "KIND")]
        events: Vec<String>,

        /// Only stream events after this LSN.
        #[arg(long = "since-lsn", value_name = "LSN")]
        since_lsn: Option<u64>,
    },

    /// Control the local sheafd daemon process.
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
}

#[derive(Subcommand)]
pub enum DaemonCommand {
    /// Spawn the sibling sheafd (watcher backend) and wait until it
    /// answers the v2 control protocol.
    Start {
        /// Path to the sheafd binary; defaults to the sheafd next to
        /// this sheaf binary.
        #[arg(long, value_name = "PATH")]
        sheafd: Option<PathBuf>,

        /// Seconds to wait for readiness before giving up and killing the
        /// child.
        #[arg(long, value_name = "SECONDS", default_value = "15")]
        timeout: u64,

        /// Proceed even when running inside a Linux Seccomp: 2 + NoNewPrivs: 1 sandbox.
        #[arg(long)]
        force: bool,
    },

    /// Ask the running daemon to shut down (protocol `shutdown`).
    Stop {},

    /// Report daemon status; fails when no daemon is running.
    Status {},

    /// Control the multiplexed user-level sheafd hub daemon.
    Hub {
        #[command(subcommand)]
        action: HubCommand,
    },
}

#[derive(Subcommand)]
pub enum HubCommand {
    /// Spawn the multiplexed user-level sheafd hub and wait until it answers `hub_status`.
    Start {
        /// Control socket path (Unix) or endpoint file path (Windows). Defaults to `hub_socket_path()`.
        #[arg(long, value_name = "PATH")]
        socket: Option<PathBuf>,

        /// Initial repository roots to enroll at startup (repeatable).
        #[arg(id = "root", short = 'C', long = "root", value_name = "PATH")]
        roots: Vec<PathBuf>,

        /// Idle seconds before unloading an inactive store while keeping its watcher armed.
        #[arg(long = "idle-unload-s", default_value_t = 60, value_name = "SECONDS")]
        idle_unload_s: u64,

        /// Path to the sheafd binary; defaults to the sheafd next to this sheaf binary.
        #[arg(long, value_name = "PATH")]
        sheafd: Option<PathBuf>,

        /// Milliseconds to wait for readiness before giving up and killing the child.
        #[arg(long = "timeout-ms", value_name = "MS")]
        timeout_ms: Option<u64>,

        /// Proceed even when running inside a Linux Seccomp: 2 + NoNewPrivs: 1 sandbox.
        #[arg(long)]
        force: bool,
    },

    /// Ask the running hub daemon to shut down (protocol `shutdown`).
    Stop {
        /// Control socket path (Unix) or endpoint file path (Windows). Defaults to `hub_socket_path()`.
        #[arg(long, value_name = "PATH")]
        socket: Option<PathBuf>,
    },

    /// Report hub daemon status and enrolled roots; fails when no hub is running.
    Status {
        /// Control socket path (Unix) or endpoint file path (Windows). Defaults to `hub_socket_path()`.
        #[arg(long, value_name = "PATH")]
        socket: Option<PathBuf>,
    },

    /// Enroll a Sheaf v2 repository root into the running hub daemon (`hub_enroll`).
    Enroll {
        /// Control socket path (Unix) or endpoint file path (Windows). Defaults to `hub_socket_path()`.
        #[arg(long, value_name = "PATH")]
        socket: Option<PathBuf>,

        /// Repository root to enroll (defaults to `--root/-C` or nearest `.sheaf/FORMAT` ancestor).
        #[arg(id = "target_root", value_name = "ROOT")]
        root: Option<PathBuf>,
    },

    /// Detach a repository root from the running hub daemon (`hub_detach`).
    Detach {
        /// Control socket path (Unix) or endpoint file path (Windows). Defaults to `hub_socket_path()`.
        #[arg(long, value_name = "PATH")]
        socket: Option<PathBuf>,

        /// Repository root to detach (defaults to `--root/-C` or nearest `.sheaf/FORMAT` ancestor).
        #[arg(id = "target_root", value_name = "ROOT")]
        root: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
pub enum BranchCommand {
    /// List all named branches.
    List {},

    /// Snapshot the current state (or `--at <ref>`) as a named branch.
    Create {
        /// Branch name.
        name: String,

        /// Optional timeline reference to snapshot instead of live state.
        #[arg(long, value_name = "REF")]
        at: Option<String>,
    },

    /// Rename an existing branch.
    Rename {
        /// Existing branch name.
        name: String,
        /// New branch name.
        new_name: String,
    },

    /// Delete a named branch.
    Delete {
        /// Branch name to remove.
        name: String,
    },
}

#[derive(Subcommand)]
pub enum ViewCommand {
    /// List active Views.
    List {},

    /// Spawn a new View from the current workspace state.
    Spawn {
        /// View name.
        name: String,

        /// Write a stub `.git` boundary instead of creating a linked Git worktree.
        #[arg(long = "no-git-worktree")]
        no_git_worktree: bool,

        /// Retention policy: `persistent` (CLI default) or `temporary`.
        #[arg(long, value_name = "POLICY")]
        policy: Option<String>,

        /// Short purpose note recorded on the View.
        #[arg(long, value_name = "TEXT")]
        purpose: Option<String>,

        /// Optional owning process PID for crash/orphan detection.
        #[arg(long = "owner-pid", value_name = "PID")]
        owner_pid: Option<u32>,

        /// Optional external reference tag attached to this View.
        #[arg(long = "external-ref", value_name = "REF")]
        external_ref: Option<String>,

        /// Optional explicit lease ID attached to this View.
        #[arg(long = "lease-id", value_name = "ID")]
        lease_id: Option<String>,

        /// Optional lease TTL in seconds.
        #[arg(long = "lease-ttl-s", value_name = "SECONDS")]
        lease_ttl_s: Option<u64>,

        /// Optional disconnect grace period in seconds.
        #[arg(long = "disconnect-grace-s", value_name = "SECONDS")]
        disconnect_grace_s: Option<u64>,

        /// Optional timeline reference (`chapter:<label>`, `branch:<name>`, `@~N`, numeric LSN, or timestamp) to spawn from instead of live state.
        #[arg(long, value_name = "REF")]
        from: Option<String>,

        /// Preview spawn settings (paths, git mode, backing, actor, file count) without creating the View or writing to the WAL.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Optional explicit immutable actor bound to edits synced from this View.
        #[arg(long, value_name = "ACTOR")]
        actor: Option<String>,

        /// Optional child suffix deriving `<owner_actor>.<child>` as this View's immutable actor.
        #[arg(long, value_name = "CHILD")]
        child: Option<String>,
    },

    /// Refresh an existing View in-place against the live workspace (`main`).
    Refresh {
        /// View name.
        name: String,

        /// Preview the refresh plan and diverged collisions without modifying disk or WAL.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Reset these diverged View paths back to `main`'s version (repeatable).
        #[arg(long = "reset-path", value_name = "PATH")]
        reset_paths: Vec<String>,

        /// Keep diverged View edits in place while still refreshing non-diverged paths.
        #[arg(long = "keep-diverged")]
        keep_diverged: bool,
    },

    /// Renew an active lease on a View.
    #[command(name = "renew-lease")]
    RenewLease {
        /// View name.
        name: String,

        /// Expected lease id (optional verification).
        #[arg(long = "lease-id", value_name = "ID")]
        lease_id: Option<String>,

        /// Override lease TTL in seconds.
        #[arg(long = "lease-ttl-s", value_name = "SECONDS")]
        lease_ttl_s: Option<u64>,

        /// Override disconnect grace period in seconds.
        #[arg(long = "disconnect-grace-s", value_name = "SECONDS")]
        disconnect_grace_s: Option<u64>,
    },

    /// Diff a View against the main workspace.
    Diff {
        /// View name.
        name: String,

        /// Restrict diff to this path prefix.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,
    },

    /// Run a command inside a View and sync resulting edits into its timeline.
    Exec {
        /// View name.
        name: String,

        /// Timeout in seconds.
        #[arg(long, value_name = "SECONDS")]
        timeout: Option<u64>,

        /// Command and arguments (after `--`).
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },

    /// Apply a View's changes back into the main workspace.
    Apply {
        /// View name.
        name: String,

        /// Optional subset of paths to apply (defaults to all changed paths).
        paths: Vec<String>,

        /// Cherry-pick specific View-only Sheet IDs.
        #[arg(long = "sheets", value_delimiter = ',')]
        sheets: Vec<u64>,

        /// Cherry-pick confirmed multi-file OpGroup IDs.
        #[arg(long = "op-groups", value_delimiter = ',')]
        op_groups: Vec<u64>,

        /// Cherry-pick specific diff hunk IDs (from `view diff --json`).
        #[arg(long = "hunks")]
        hunks: Vec<String>,

        /// Review-binding plan token from a `view apply --dry-run` preview.
        #[arg(long = "plan-token", value_name = "TOKEN")]
        plan_token: Option<String>,

        /// Preview the Apply transaction plan without modifying disk.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Force cascade/untracked replacement (never bypasses actor authorization).
        #[arg(long)]
        force: bool,

        /// Explicitly enable or skip `[verify]` hook before applying.
        #[arg(long)]
        verify: Option<bool>,
    },

    /// Drop a View and remove its directory.
    Drop {
        /// View name.
        name: String,

        /// Override dirty-buffer hazards only (never bypasses ownership or active writers).
        #[arg(long)]
        force: bool,

        /// Explicitly override session ownership checks on another owner's View.
        #[arg(long = "allow-foreign-owner")]
        allow_foreign_owner: bool,
    },

    /// Read-only summary of owned Views, unintegrated work, workers, and verification state.
    Summary {
        /// Filter owned Views to this session key (defaults to `SHEAF_SESSION`).
        #[arg(long, value_name = "SESSION")]
        session: Option<String>,

        /// Include Views owned by other sessions as well (default true).
        #[arg(long = "owned-only")]
        owned_only: bool,

        /// Optional inactivity threshold in seconds.
        #[arg(long = "stale-after", value_name = "SECONDS")]
        stale_after: Option<u64>,
    },

    /// Attach or detach a delegated worker on a View (distinct from owner).
    Worker {
        /// View name.
        name: String,

        /// Delegated worker id.
        #[arg(long = "worker-id", value_name = "ID")]
        worker_id: String,

        /// Detach the worker instead of attaching/updating it.
        #[arg(long)]
        detach: bool,

        /// Worker session key.
        #[arg(long = "worker-session", value_name = "SESSION")]
        worker_session: Option<String>,

        /// Worker actor name.
        #[arg(long = "worker-actor", value_name = "ACTOR")]
        worker_actor: Option<String>,

        /// Worker OS PID for liveness detection.
        #[arg(long = "worker-pid", value_name = "PID")]
        worker_pid: Option<u32>,

        /// Worker role description.
        #[arg(long, value_name = "ROLE")]
        role: Option<String>,

        /// Explicitly override session ownership checks on another owner's View.
        #[arg(long = "allow-foreign-owner")]
        allow_foreign_owner: bool,
    },

    /// Safely finish a View only once all edits are captured and integrated into main.
    Finish {
        /// View name.
        name: String,

        /// Preview finish checks without dropping the View.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Override dirty-buffer hazards only (never bypasses ownership or unintegrated work).
        #[arg(long)]
        force: bool,

        /// Allow finalizing a View owned by another session.
        #[arg(long = "allow-foreign-owner")]
        allow_foreign_owner: bool,
    },

    /// Capture unobserved edits durably and abandon a View materialization while retaining history.
    Abandon {
        /// View name.
        name: String,

        /// Preview abandon checks without mutating.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Override dirty-buffer hazards only.
        #[arg(long)]
        force: bool,

        /// Allow abandoning a View owned by another session.
        #[arg(long = "allow-foreign-owner")]
        allow_foreign_owner: bool,

        /// Optional abandonment reason.
        #[arg(long, value_name = "TEXT")]
        reason: Option<String>,
    },

    /// Rematerialize a View whose backing directory vanished (e.g. tmpfs after reboot).
    Restore {
        /// View name.
        name: String,
    },

    /// Explicitly promote a deferred RAM View's uncaptured edits into durable View Sheets.
    Promote {
        /// View name.
        name: String,
    },

    /// Explicitly discard a View without recording uncaptured RAM edits into WAL Sheets.
    Discard {
        /// View name.
        name: String,

        /// Override dirty-buffer hazards only.
        #[arg(long)]
        force: bool,

        /// Allow discarding a View owned by another session.
        #[arg(long = "allow-foreign-owner")]
        allow_foreign_owner: bool,
    },

    /// List orphan temporary Views (safe candidates vs blocked vs protected).
    Orphans {
        /// Optional inactivity threshold in seconds.
        #[arg(long = "stale-after", value_name = "SECONDS")]
        stale_after: Option<u64>,
    },

    /// Clean up safely verified orphan temporary Views (retains WAL history; protects persistent/legacy).
    Cleanup {
        /// Preview orphan cleanup without mutating.
        #[arg(long = "dry-run")]
        dry_run: bool,

        /// Optional inactivity threshold in seconds.
        #[arg(long = "stale-after", value_name = "SECONDS")]
        stale_after: Option<u64>,

        /// Skip orphan Views that still have unintegrated changes.
        #[arg(long = "skip-unintegrated")]
        skip_unintegrated: bool,

        /// Optional specific View names to clean up.
        names: Vec<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wave3_cli_flags_and_subcommands_parse() {
        let ch = Cli::try_parse_from([
            "sheaf",
            "chapter",
            "cp1",
            "--at-lsn",
            "42",
            "--external-ref",
            "gh:org/repo#1",
        ])
        .expect("parse chapter");
        match ch.command {
            Command::Chapter {
                label,
                at_lsn,
                external_ref,
                ..
            } => {
                assert_eq!(label.as_deref(), Some("cp1"));
                assert_eq!(at_lsn, Some(42));
                assert_eq!(external_ref.as_deref(), Some("gh:org/repo#1"));
            }
            _ => panic!("expected Command::Chapter"),
        }

        let lg = Cli::try_parse_from(["sheaf", "log", "--external-ref", "gh:org/repo"])
            .expect("parse log");
        match lg.command {
            Command::Log { external_ref, .. } => {
                assert_eq!(external_ref.as_deref(), Some("gh:org/repo"));
            }
            _ => panic!("expected Command::Log"),
        }

        let un = Cli::try_parse_from(["sheaf", "undo", "10", "--plan-token", "tplan-aaa-bbb"])
            .expect("parse undo");
        match un.command {
            Command::Undo {
                sheet, plan_token, ..
            } => {
                assert_eq!(sheet, Some(10));
                assert_eq!(plan_token.as_deref(), Some("tplan-aaa-bbb"));
            }
            _ => panic!("expected Command::Undo"),
        }

        let rd = Cli::try_parse_from([
            "sheaf",
            "redo",
            "--chapter",
            "cp1",
            "--plan-token",
            "tplan-ccc-ddd",
        ])
        .expect("parse redo");
        match rd.command {
            Command::Redo {
                chapter,
                plan_token,
                ..
            } => {
                assert_eq!(chapter.as_deref(), Some("cp1"));
                assert_eq!(plan_token.as_deref(), Some("tplan-ccc-ddd"));
            }
            _ => panic!("expected Command::Redo"),
        }

        let rw = Cli::try_parse_from(["sheaf", "rewind", "5", "--plan-token", "tplan-eee-fff"])
            .expect("parse rewind");
        match rw.command {
            Command::Rewind {
                target, plan_token, ..
            } => {
                assert_eq!(target.as_deref(), Some("5"));
                assert_eq!(plan_token.as_deref(), Some("tplan-eee-fff"));
            }
            _ => panic!("expected Command::Rewind"),
        }

        let sp = Cli::try_parse_from([
            "sheaf",
            "view",
            "spawn",
            "v1",
            "--external-ref",
            "task-99",
            "--lease-id",
            "lease-99",
            "--lease-ttl-s",
            "300",
            "--disconnect-grace-s",
            "15",
        ])
        .expect("parse view spawn");
        match sp.command {
            Command::View {
                command:
                    ViewCommand::Spawn {
                        name,
                        external_ref,
                        lease_id,
                        lease_ttl_s,
                        disconnect_grace_s,
                        ..
                    },
            } => {
                assert_eq!(name, "v1");
                assert_eq!(external_ref.as_deref(), Some("task-99"));
                assert_eq!(lease_id.as_deref(), Some("lease-99"));
                assert_eq!(lease_ttl_s, Some(300));
                assert_eq!(disconnect_grace_s, Some(15));
            }
            _ => panic!("expected ViewCommand::Spawn"),
        }

        let rl = Cli::try_parse_from([
            "sheaf",
            "view",
            "renew-lease",
            "v1",
            "--lease-id",
            "lease-99",
            "--lease-ttl-s",
            "60",
            "--disconnect-grace-s",
            "5",
        ])
        .expect("parse view renew-lease");
        match rl.command {
            Command::View {
                command:
                    ViewCommand::RenewLease {
                        name,
                        lease_id,
                        lease_ttl_s,
                        disconnect_grace_s,
                    },
            } => {
                assert_eq!(name, "v1");
                assert_eq!(lease_id.as_deref(), Some("lease-99"));
                assert_eq!(lease_ttl_s, Some(60));
                assert_eq!(disconnect_grace_s, Some(5));
            }
            _ => panic!("expected ViewCommand::RenewLease"),
        }
    }

    #[test]
    fn cli_command_tree_debug_assert_is_valid() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn phase_b_cli_flags_and_conflicts_parse() {
        let sp = Cli::try_parse_from([
            "sheaf",
            "view",
            "spawn",
            "hist-v",
            "--from",
            "chapter:cp1",
            "--no-git-worktree",
        ])
        .expect("parse view spawn --from");
        match sp.command {
            Command::View {
                command:
                    ViewCommand::Spawn {
                        name,
                        from,
                        no_git_worktree,
                        ..
                    },
            } => {
                assert_eq!(name, "hist-v");
                assert_eq!(from.as_deref(), Some("chapter:cp1"));
                assert!(no_git_worktree);
            }
            _ => panic!("expected ViewCommand::Spawn"),
        }

        let rf = Cli::try_parse_from([
            "sheaf",
            "view",
            "refresh",
            "worker-1",
            "--dry-run",
            "--reset-path",
            "a.txt",
            "--reset-path",
            "b/c.txt",
            "--keep-diverged",
        ])
        .expect("parse view refresh");
        match rf.command {
            Command::View {
                command:
                    ViewCommand::Refresh {
                        name,
                        dry_run,
                        reset_paths,
                        keep_diverged,
                    },
            } => {
                assert_eq!(name, "worker-1");
                assert!(dry_run);
                assert_eq!(reset_paths, vec!["a.txt", "b/c.txt"]);
                assert!(keep_diverged);
            }
            _ => panic!("expected ViewCommand::Refresh"),
        }

        let cm = Cli::try_parse_from([
            "sheaf",
            "commit",
            "--chapter",
            "c1",
            "--chapter",
            "c2",
            "--squash",
            "--all-actors",
            "--compact-chapters",
            "--squash-history",
            "--allow-staged",
            "--dry-run",
            "--",
            "-m",
            "squash work",
        ])
        .expect("parse commit --chapter");
        match cm.command {
            Command::Commit {
                range,
                from,
                to,
                chapters,
                stack,
                squash,
                all_actors,
                compact_chapters,
                squash_history,
                allow_staged,
                dry_run,
                git_args,
                ..
            } => {
                assert!(range.is_none());
                assert!(from.is_none());
                assert!(to.is_none());
                assert_eq!(chapters, vec!["c1", "c2"]);
                assert!(!stack);
                assert!(squash);
                assert!(all_actors);
                assert!(compact_chapters);
                assert!(squash_history);
                assert!(allow_staged);
                assert!(dry_run);
                assert_eq!(git_args, vec!["-m", "squash work"]);
            }
            _ => panic!("expected Command::Commit"),
        }

        assert!(
            Cli::try_parse_from(["sheaf", "commit", "--chapter", "c1", "--stack", "--squash"])
                .is_err(),
            "--stack and --squash must conflict"
        );
        assert!(
            Cli::try_parse_from(["sheaf", "commit", "1..2", "--chapter", "c1"]).is_err(),
            "range and --chapter must conflict"
        );
        assert!(
            Cli::try_parse_from(["sheaf", "commit", "--from", "1", "--chapter", "c1"]).is_err(),
            "--from and --chapter must conflict"
        );
        assert!(
            Cli::try_parse_from(["sheaf", "commit", "--to", "2", "--chapter", "c1"]).is_err(),
            "--to and --chapter must conflict"
        );
        for flag in [
            "--stack",
            "--squash",
            "--all-actors",
            "--compact-chapters",
            "--squash-history",
            "--allow-staged",
        ] {
            assert!(
                Cli::try_parse_from(["sheaf", "commit", flag]).is_err(),
                "{flag} without --chapter must be rejected"
            );
        }

        let lg = Cli::try_parse_from(["sheaf", "log", "--expand"]).expect("parse log --expand");
        match lg.command {
            Command::Log { expand, .. } => assert!(expand),
            _ => panic!("expected Command::Log"),
        }

        let hs = Cli::try_parse_from([
            "sheaf",
            "daemon",
            "hub",
            "start",
            "--socket",
            "/tmp/hub.sock",
            "--root",
            "/repo1",
            "--root",
            "/repo2",
            "--idle-unload-s",
            "30",
            "--sheafd",
            "/usr/bin/sheafd",
            "--timeout-ms",
            "2500",
        ])
        .expect("parse daemon hub start");
        match hs.command {
            Command::Daemon {
                command:
                    DaemonCommand::Hub {
                        action:
                            HubCommand::Start {
                                socket,
                                roots,
                                idle_unload_s,
                                sheafd,
                                timeout_ms,
                                ..
                            },
                    },
            } => {
                assert_eq!(socket, Some(PathBuf::from("/tmp/hub.sock")));
                assert_eq!(
                    roots,
                    vec![PathBuf::from("/repo1"), PathBuf::from("/repo2")]
                );
                assert_eq!(idle_unload_s, 30);
                assert_eq!(sheafd, Some(PathBuf::from("/usr/bin/sheafd")));
                assert_eq!(timeout_ms, Some(2500));
            }
            _ => panic!("expected HubCommand::Start"),
        }

        for sub in ["stop", "status"] {
            assert!(
                Cli::try_parse_from(["sheaf", "daemon", "hub", sub, "--socket", "/tmp/hub.sock"])
                    .is_ok()
            );
        }
        let he = Cli::try_parse_from([
            "sheaf",
            "daemon",
            "hub",
            "enroll",
            "--socket",
            "/tmp/hub.sock",
            "/repo1",
        ])
        .expect("parse hub enroll");
        match he.command {
            Command::Daemon {
                command:
                    DaemonCommand::Hub {
                        action: HubCommand::Enroll { socket, root },
                    },
            } => {
                assert_eq!(socket, Some(PathBuf::from("/tmp/hub.sock")));
                assert_eq!(root, Some(PathBuf::from("/repo1")));
            }
            _ => panic!("expected HubCommand::Enroll"),
        }

        let sub = Cli::try_parse_from([
            "sheaf",
            "subscribe",
            "--socket",
            "/tmp/hub.sock",
            "--root",
            "/repo1",
            "--root",
            "/repo2",
            "--event",
            "sheet_committed",
            "--event",
            "view_spawn",
            "--since-lsn",
            "12",
        ])
        .expect("parse subscribe");
        match sub.command {
            Command::Subscribe {
                socket,
                roots,
                events,
                since_lsn,
            } => {
                assert_eq!(socket, Some(PathBuf::from("/tmp/hub.sock")));
                assert_eq!(
                    roots,
                    vec![PathBuf::from("/repo1"), PathBuf::from("/repo2")]
                );
                assert_eq!(events, vec!["sheet_committed", "view_spawn"]);
                assert_eq!(since_lsn, Some(12));
            }
            _ => panic!("expected Command::Subscribe"),
        }

        let sub_c = Cli::try_parse_from(["sheaf", "-C", "/repo1", "subscribe"])
            .expect("parse -C before subscribe");
        match sub_c.command {
            Command::Subscribe { roots, .. } => {
                assert_eq!(roots, vec![PathBuf::from("/repo1")]);
            }
            _ => panic!("expected Command::Subscribe"),
        }

        let en_c = Cli::try_parse_from(["sheaf", "daemon", "hub", "enroll", "-C", "/repo1"])
            .expect("parse hub enroll -C");
        assert_eq!(en_c.root, vec![PathBuf::from("/repo1")]);

        let dt_pos = Cli::try_parse_from([
            "sheaf",
            "daemon",
            "hub",
            "detach",
            "--socket",
            "/tmp/hub.sock",
            "/repo2",
        ])
        .expect("parse hub detach");
        match dt_pos.command {
            Command::Daemon {
                command:
                    DaemonCommand::Hub {
                        action: HubCommand::Detach { socket, root },
                    },
            } => {
                assert_eq!(socket, Some(PathBuf::from("/tmp/hub.sock")));
                assert_eq!(root, Some(PathBuf::from("/repo2")));
            }
            _ => panic!("expected HubCommand::Detach"),
        }
    }
}