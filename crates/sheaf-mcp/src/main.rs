//! `sheaf-mcp` binary entry: require an explicit v2 root, initialize stderr
//! logging once, then serve JSON-RPC on stdio.

use sheaf_mcp::server;

use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::Parser;
use sheaf_store::format::{StoreProbe, probe};

#[derive(Parser)]
#[command(
    name = "sheaf-mcp",
    version,
    about = "Sheaf v2 MCP stdio server: strictly read-only tools over the versioned v2 control protocol"
)]
struct Cli {
    /// Repository root to serve (required). Must contain a supported v2
    /// store; legacy v1 roots are refused.
    #[arg(short = 'C', long = "root", value_name = "PATH")]
    root: PathBuf,
}

fn main() -> ExitCode {
    init_logging();
    let cli = Cli::parse();
    let root = match validate_root(&cli.root) {
        Ok(root) => root,
        Err(message) => {
            eprintln!("sheaf-mcp: {message}");
            return ExitCode::FAILURE;
        }
    };
    match server::run(&root) {
        Ok(()) => ExitCode::SUCCESS,
        // Client disconnected: a clean end, not a failure.
        Err(err) if err.kind() == io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("sheaf-mcp: stdio failure: {err}");
            ExitCode::FAILURE
        }
    }
}

/// The served root must be a supported v2 store; v1 and unknown layouts are
/// refused at startup, never silently served.
fn validate_root(path: &Path) -> Result<PathBuf, String> {
    let canonical = path
        .canonicalize()
        .map_err(|err| format!("cannot resolve --root {}: {err}", path.display()))?;
    if !canonical.is_dir() {
        return Err(format!("--root is not a directory: {}", canonical.display()));
    }
    match probe(&canonical) {
        Ok(StoreProbe::V2 { .. }) => Ok(canonical),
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

/// stderr subscriber, initialized once per binary process. RUST_LOG controls
/// the level; the default keeps the server quiet.
fn init_logging() {
    use tracing_subscriber::filter::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}