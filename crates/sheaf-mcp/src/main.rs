//! `sheaf-mcp` binary entry: validate a v2 root (or run in `--dynamic`
//! multi-repo mode), initialize stderr logging once, then serve MCP JSON-RPC
//! on stdio.

use sheaf_mcp::server;

use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "sheaf-mcp",
    version,
    about = "Sheaf v2 MCP stdio server: read-only by default, write-gated with SHEAF_MCP_ALLOW_WRITE=1"
)]
struct Cli {
    /// Repository root to serve. Must contain a supported v2 store; legacy v1
    /// roots are refused. Required unless `--dynamic` is set.
    #[arg(short = 'C', long = "root", value_name = "PATH", conflicts_with = "dynamic")]
    root: Option<PathBuf>,

    /// Dynamic multi-repo mode: resolve the nearest Sheaf v2 repository per
    /// tool call from each tool's optional `root` argument (or current working
    /// directory). Legacy v1 stores are still strictly refused.
    #[arg(long)]
    dynamic: bool,
}

fn main() -> ExitCode {
    init_logging();
    let cli = Cli::parse();
    let result = if cli.dynamic {
        server::run_dynamic()
    } else {
        let Some(root_arg) = cli.root else {
            eprintln!("sheaf-mcp: --root <PATH> (or --dynamic) is required");
            return ExitCode::FAILURE;
        };
        let root = match server::validate_v2_root(&root_arg) {
            Ok(root) => root,
            Err(message) => {
                eprintln!("sheaf-mcp: {message}");
                return ExitCode::FAILURE;
            }
        };
        server::run(&root)
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        // Client disconnected: a clean end, not a failure.
        Err(err) if err.kind() == io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("sheaf-mcp: stdio failure: {err}");
            ExitCode::FAILURE
        }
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
