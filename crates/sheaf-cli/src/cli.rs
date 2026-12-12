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
    pub root: Option<PathBuf>,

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
    Status {},

    /// Recorded history, newest last as reported by the daemon (read-only).
    Log {
        /// Restrict to this repository-relative path.
        path: Option<String>,

        /// Maximum number of entries to report.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,
    },

    /// Delta between two references, or a reference and the live state
    /// (read-only). References are Lsn values.
    Diff {
        /// From Lsn (historical reference).
        #[arg(long, value_name = "LSN")]
        from: Option<u64>,

        /// To Lsn.
        #[arg(long, value_name = "LSN")]
        to: Option<u64>,

        /// Restrict to this repository-relative path.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,
    },

    /// Stamp a chapter boundary with this label (mutating; requires daemon).
    Chapter {
        /// Chapter label.
        label: String,
    },

    /// Non-linear undo: turn the target Sheets OFF, preserving later edits.
    /// Exactly one target is required: --chapter, --sheets, or --op-group.
    Undo {
        /// Undo the span of this chapter.
        #[arg(long, value_name = "LABEL")]
        chapter: Option<String>,

        /// Comma-separated Sheet ids.
        #[arg(long, value_name = "IDS", value_delimiter = ',')]
        sheets: Option<Vec<u64>>,

        /// Op group id.
        #[arg(long = "op-group", value_name = "ID")]
        op_group: Option<u64>,

        /// Authorize cascade replacement of untracked occupants only.
        /// --force never bypasses actor authorization.
        #[arg(long)]
        force: bool,
    },

    /// Non-linear redo: turn the target Sheets back ON. Exactly one target
    /// is required: --chapter, --sheets, or --op-group.
    Redo {
        /// Redo the span of this chapter.
        #[arg(long, value_name = "LABEL")]
        chapter: Option<String>,

        /// Comma-separated Sheet ids.
        #[arg(long, value_name = "IDS", value_delimiter = ',')]
        sheets: Option<Vec<u64>>,

        /// Op group id.
        #[arg(long = "op-group", value_name = "ID")]
        op_group: Option<u64>,

        /// Authorize cascade replacement of untracked occupants only.
        /// --force never bypasses actor authorization.
        #[arg(long)]
        force: bool,
    },

    /// Linear rewind to an exact historical state at this Lsn. Requires the
    /// daemon; path-limited rewind is passed through to the daemon as-is.
    Rewind {
        /// Target Lsn (historical reference).
        #[arg(long, value_name = "LSN")]
        lsn: u64,

        /// Restrict the rewind to this repository-relative path.
        #[arg(long, value_name = "PATH")]
        path: Option<String>,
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
    },

    /// Integrity sweep (read-only).
    Doctor {},

    /// Mount the FUSE view (tier F). Opt-in; requires the daemon.
    Up {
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

    /// Control the local sheafd daemon process.
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
}

#[derive(Subcommand)]
pub enum DaemonCommand {
    /// Spawn the staged sibling sheafd (watcher backend) and wait until it
    /// answers the v2 control protocol.
    Start {
        /// Path to the sheafd binary; defaults to the sheafd staged next to
        /// this sheaf binary.
        #[arg(long, value_name = "PATH")]
        sheafd: Option<PathBuf>,

        /// Seconds to wait for readiness before giving up and killing the
        /// child.
        #[arg(long, value_name = "SECONDS", default_value = "15")]
        timeout: u64,
    },

    /// Ask the running daemon to shut down (protocol `shutdown`).
    Stop {},

    /// Report daemon status; fails when no daemon is running.
    Status {},
}