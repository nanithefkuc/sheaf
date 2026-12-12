//! `sheaf` binary entry: initialize stderr logging once, parse, dispatch.
//!
//! stdout carries data only (results or nothing); every diagnostic goes to
//! stderr. Exit status is 0 on success, nonzero on any explicit failure.

mod cli;
mod daemon;
mod error;
mod init;
mod offline;
mod protocol;
mod report;
mod root;

use std::time::Duration;

use clap::Parser;
use serde_json::{Value, json};

use cli::{Cli, Command, DaemonCommand};
use error::CliError;
use protocol::Client;

fn main() {
    init_logging();
    let cli = Cli::parse();
    if let Err(err) = run(&cli) {
        err.emit(cli.json);
    }
}

fn run(cli: &Cli) -> Result<(), CliError> {
    let client = |root: Option<&std::path::Path>| -> Result<Client, CliError> {
        Ok(Client::new(root::resolve_store_root(root)?))
    };
    match &cli.command {
        Command::Init { archive_legacy } => {
            let root = root::resolve_init_root(cli.root.as_deref())?;
            init::run(&root, *archive_legacy, cli.json)
        }
        Command::Status {} => {
            let root = root::resolve_store_root(cli.root.as_deref())?;
            let result = protocol::call_read_only(&root, "status", json!({}))?;
            report::print_result("status", &result, cli.json)
        }
        Command::Log { path, limit } => {
            let mut params = serde_json::Map::new();
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            if let Some(limit) = limit {
                params.insert("limit".to_owned(), json!(limit));
            }
            let root = root::resolve_store_root(cli.root.as_deref())?;
            let result = protocol::call_read_only(&root, "log", Value::Object(params))?;
            report::print_result("log", &result, cli.json)
        }
        Command::Diff { from, to, path } => {
            let mut params = serde_json::Map::new();
            if let Some(from) = from {
                params.insert("from".to_owned(), json!(from));
            }
            if let Some(to) = to {
                params.insert("to".to_owned(), json!(to));
            }
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            let root = root::resolve_store_root(cli.root.as_deref())?;
            let result =
                protocol::call_read_only(&root, "diff", Value::Object(params))?;
            report::print_result("diff", &result, cli.json)
        }
        Command::Chapter { label } => {
            let result =
                client(cli.root.as_deref())?.call("chapter", json!({ "label": label }))?;
            report::print_result("chapter", &result, cli.json)
        }
        Command::Undo {
            chapter,
            sheets,
            op_group,
            force,
        } => {
            validate_target(chapter, sheets, op_group)?;
            let result = client(cli.root.as_deref())?
                .call("undo", undo_redo_params(chapter, sheets, op_group, *force))?;
            report::print_result("undo", &result, cli.json)
        }
        Command::Redo {
            chapter,
            sheets,
            op_group,
            force,
        } => {
            validate_target(chapter, sheets, op_group)?;
            let result = client(cli.root.as_deref())?
                .call("redo", undo_redo_params(chapter, sheets, op_group, *force))?;
            report::print_result("redo", &result, cli.json)
        }
        Command::Rewind { lsn, path } => {
            let mut params = serde_json::Map::new();
            params.insert("lsn".to_owned(), json!(lsn));
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            let result = client(cli.root.as_deref())?.call("rewind", Value::Object(params))?;
            report::print_result("rewind", &result, cli.json)
        }
        Command::Recover { path, txn } => {
            let mut params = serde_json::Map::new();
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            if let Some(txn) = txn {
                params.insert("txn".to_owned(), json!(txn));
            }
            let root = root::resolve_store_root(cli.root.as_deref())?;
            let result =
                protocol::call_read_only(&root, "recover", Value::Object(params))?;
            report::print_result("recover", &result, cli.json)
        }
        Command::Doctor {} => {
            let root = root::resolve_store_root(cli.root.as_deref())?;
            let result = protocol::call_read_only(&root, "doctor", json!({}))?;
            report::print_result("doctor", &result, cli.json)
        }
        Command::Up { force } => {
            let mut params = serde_json::Map::new();
            if *force {
                params.insert("force".to_owned(), json!(true));
            }
            let result = client(cli.root.as_deref())?.call("up", Value::Object(params))?;
            report::print_result("up", &result, cli.json)
        }
        Command::Down { lazy } => {
            let mut params = serde_json::Map::new();
            if *lazy {
                params.insert("lazy".to_owned(), json!(true));
            }
            let result = client(cli.root.as_deref())?.call("down", Value::Object(params))?;
            report::print_result("down", &result, cli.json)
        }
        Command::Daemon { command } => match command {
            DaemonCommand::Start { sheafd, timeout } => {
                let root = root::resolve_store_root(cli.root.as_deref())?;
                daemon::start(
                    &root,
                    sheafd.as_deref(),
                    Some(Duration::from_secs(*timeout)),
                    cli.json,
                )
            }
            DaemonCommand::Stop {} => {
                let root = root::resolve_store_root(cli.root.as_deref())?;
                daemon::stop(&root, cli.json)
            }
            DaemonCommand::Status {} => {
                let root = root::resolve_store_root(cli.root.as_deref())?;
                daemon::status(&root, cli.json)
            }
        },
    }
}

fn undo_redo_params(
    chapter: &Option<String>,
    sheets: &Option<Vec<u64>>,
    op_group: &Option<u64>,
    force: bool,
) -> Value {
    let mut params = serde_json::Map::new();
    if let Some(chapter) = chapter {
        params.insert("chapter".to_owned(), json!(chapter));
    }
    if let Some(sheets) = sheets {
        params.insert("sheets".to_owned(), json!(sheets));
    }
    if let Some(op_group) = op_group {
        params.insert("op_group".to_owned(), json!(op_group));
    }
    if force {
        params.insert("force".to_owned(), json!(true));
    }
    Value::Object(params)
}

/// Exactly one undo/redo target; the protocol accepts exactly one, too.
fn validate_target(
    chapter: &Option<String>,
    sheets: &Option<Vec<u64>>,
    op_group: &Option<u64>,
) -> Result<(), CliError> {
    let count = usize::from(chapter.is_some())
        + usize::from(sheets.is_some())
        + usize::from(op_group.is_some());
    if count != 1 {
        return Err(CliError::new(
            "usage",
            "exactly one target is required: --chapter, --sheets, or --op-group",
        ));
    }
    Ok(())
}

/// stderr subscriber, initialized once per binary process. RUST_LOG controls
/// the level; the default keeps the CLI quiet.
fn init_logging() {
    use tracing_subscriber::filter::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}