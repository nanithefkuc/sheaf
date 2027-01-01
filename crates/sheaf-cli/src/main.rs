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

use std::io::Write;
use std::time::Duration;

use clap::Parser;
use serde_json::{Value, json};
use sheaf_protocol::dto::{CommitParams, SubscribeParams, ViewParams};
use sheaf_protocol::{PersistentClient, endpoint_display, hub_socket_path};

use cli::{BranchCommand, Cli, Command, DaemonCommand, HubCommand, ViewCommand};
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
    let single_root = match &cli.command {
        Command::Subscribe { .. }
        | Command::Daemon {
            command:
                DaemonCommand::Hub {
                    action: HubCommand::Start { .. },
                },
        } => None,
        _ => single_cli_root(&cli.root)?,
    };
    let client = |root: Option<&std::path::Path>| -> Result<Client, CliError> {
        Ok(Client::new(root::resolve_store_root(root)?))
    };
    match &cli.command {
        Command::Init { archive_legacy } => {
            let root = root::resolve_init_root(single_root)?;
            init::run(&root, *archive_legacy, cli.json)
        }
        Command::Status { compact } => {
            let root = root::resolve_store_root(single_root)?;
            let mut params = serde_json::Map::new();
            if *compact {
                params.insert("compact".to_owned(), json!(true));
            }
            let result = protocol::call_read_only(&root, "status", Value::Object(params))?;
            report::print_result("status", &result, cli.json)
        }
        Command::Discover {
            workspace,
            targets,
            max_depth,
            max_entries,
            max_repos,
            doctor,
            include_unenrolled,
        } => {
            let mut args = serde_json::Map::new();
            let effective_ws = workspace
                .clone()
                .or_else(|| single_root.map(std::path::Path::to_path_buf));
            if let Some(ws) = effective_ws {
                args.insert("workspace".to_owned(), json!(ws.display().to_string()));
            }
            if !targets.is_empty() {
                args.insert(
                    "targets".to_owned(),
                    json!(targets
                        .iter()
                        .map(|p| p.display().to_string())
                        .collect::<Vec<_>>()),
                );
            }
            if let Some(d) = max_depth {
                args.insert("max_depth".to_owned(), json!(d));
            }
            if let Some(e) = max_entries {
                args.insert("max_entries".to_owned(), json!(e));
            }
            if let Some(r) = max_repos {
                args.insert("max_repos".to_owned(), json!(r));
            }
            if *doctor {
                args.insert("run_doctor".to_owned(), json!(true));
            }
            if *include_unenrolled {
                args.insert("include_unenrolled".to_owned(), json!(true));
            }
            let res = sheaf_mcp::server::discover_with_readiness(&Value::Object(args), None)
                .map_err(|msg| CliError::new("discover", msg))?;
            report::print_result("discover", &res, cli.json)
        }
        Command::Log {
            path,
            limit,
            follow,
            git_branch,
            external_ref,
            expand,
            kind,
            actor,
        } => {
            let mut params = serde_json::Map::new();
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            if let Some(limit) = limit {
                params.insert("limit".to_owned(), json!(limit));
            }
            if *follow {
                params.insert("follow".to_owned(), json!(true));
            }
            if let Some(branch) = git_branch {
                params.insert("git_branch".to_owned(), json!(branch));
            }
            if let Some(ext) = external_ref {
                params.insert("external_ref".to_owned(), json!(ext));
            }
            if *expand {
                params.insert("expand".to_owned(), json!(true));
            }
            if let Some(actor) = actor {
                params.insert("actor".to_owned(), json!(actor));
            }
            if !kind.is_empty() {
                let mut kinds = Vec::new();
                for item in kind {
                    for part in item.split(',') {
                        let trimmed = part.trim();
                        if !trimmed.is_empty() {
                            kinds.push(trimmed.to_owned());
                        }
                    }
                }
                if !kinds.is_empty() {
                    params.insert("kinds".to_owned(), json!(kinds));
                }
            }
            let root = root::resolve_store_root(single_root)?;
            let result = protocol::call_read_only(&root, "log", Value::Object(params))?;
            report::print_result("log", &result, cli.json)
        }
        Command::Diff {
            from_pos,
            to_pos,
            from,
            to,
            path,
        } => {
            let mut params = serde_json::Map::new();
            if let Some(from) = from.as_ref().or(from_pos.as_ref()) {
                params.insert("from".to_owned(), ref_param_value(from));
            }
            if let Some(to) = to.as_ref().or(to_pos.as_ref()) {
                params.insert("to".to_owned(), ref_param_value(to));
            }
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            let root = root::resolve_store_root(single_root)?;
            let result =
                protocol::call_read_only(&root, "diff", Value::Object(params))?;
            report::print_result("diff", &result, cli.json)
        }
        Command::Chapter {
            label,
            list,
            limit,
            uncommitted,
            scope,
            pin,
            at_lsn,
            external_ref,
        } => {
            let is_bare_list = label.as_deref() == Some("list")
                && scope.is_none()
                && !*pin
                && at_lsn.is_none()
                && external_ref.is_none();
            if *list || is_bare_list {
                if *list && label.is_some() {
                    return Err(CliError::new(
                        "invalid_params",
                        "`sheaf chapter --list` does not accept a label",
                    ));
                }
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("list"));
                if let Some(n) = limit {
                    params.insert("limit".to_owned(), json!(n));
                }
                if *uncommitted {
                    params.insert("uncommitted_only".to_owned(), json!(true));
                }
                let root = root::resolve_store_root(single_root)?;
                let result = protocol::call_read_only(&root, "chapter", Value::Object(params))?;
                return report::print_result("chapter", &result, cli.json);
            }
            if limit.is_some() || *uncommitted {
                return Err(CliError::new(
                    "invalid_params",
                    "`--limit` and `--uncommitted` are only valid with `sheaf chapter --list`",
                ));
            }
            let Some(label) = label else {
                return Err(CliError::new(
                    "invalid_params",
                    "chapter label is required (or pass `--list`)",
                ));
            };
            let mut params = serde_json::Map::new();
            params.insert("label".to_owned(), json!(label));
            if let Some(scope) = scope {
                params.insert("scope".to_owned(), json!(scope));
            }
            if *pin {
                params.insert("pinned".to_owned(), json!(true));
            }
            if let Some(lsn) = at_lsn {
                params.insert("at_lsn".to_owned(), json!(lsn));
            }
            if let Some(ext) = external_ref {
                params.insert("external_ref".to_owned(), json!(ext));
            }
            let result = client(single_root)?.call("chapter", Value::Object(params))?;
            report::print_result("chapter", &result, cli.json)
        }
        Command::Undo {
            sheet,
            chapter,
            sheets,
            op_group,
            path,
            all_actors,
            actor,
            force,
            dry_run,
            plan_token,
        } => {
            let effective_sheets = merge_sheet_arg(*sheet, sheets)?;
            validate_target(chapter, &effective_sheets, op_group)?;
            let params = undo_redo_params(
                chapter,
                &effective_sheets,
                op_group,
                path,
                *all_actors,
                actor,
                *force,
                *dry_run,
                plan_token,
            );
            let result = client(single_root)?.call("undo", params)?;
            report::print_result("undo", &result, cli.json)
        }
        Command::Redo {
            sheet,
            chapter,
            sheets,
            op_group,
            path,
            all_actors,
            actor,
            force,
            dry_run,
            plan_token,
        } => {
            let effective_sheets = merge_sheet_arg(*sheet, sheets)?;
            validate_target(chapter, &effective_sheets, op_group)?;
            let params = undo_redo_params(
                chapter,
                &effective_sheets,
                op_group,
                path,
                *all_actors,
                actor,
                *force,
                *dry_run,
                plan_token,
            );
            let result = client(single_root)?.call("redo", params)?;
            report::print_result("redo", &result, cli.json)
        }
        Command::Rewind {
            target,
            lsn,
            path,
            replace_untracked,
            dry_run,
            plan_token,
        } => {
            let mut params = serde_json::Map::new();
            match (target, lsn) {
                (Some(t), _) => {
                    params.insert("target".to_owned(), ref_param_value(t));
                }
                (None, Some(l)) => {
                    params.insert("lsn".to_owned(), json!(l));
                }
                (None, None) => {
                    return Err(CliError::new(
                        "usage",
                        "rewind requires a target reference or `--lsn <LSN>`",
                    ));
                }
            }
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            if *replace_untracked {
                params.insert("replace_untracked".to_owned(), json!(true));
            }
            if *dry_run {
                params.insert("dry_run".to_owned(), json!(true));
            }
            if let Some(tok) = plan_token {
                params.insert("plan_token".to_owned(), json!(tok));
            }
            attach_caller_env(&mut params);
            let result = client(single_root)?.call("rewind", Value::Object(params))?;
            report::print_result("rewind", &result, cli.json)
        }
        Command::Recover { path, txn, mount } => {
            if *mount {
                if path.is_some() || txn.is_some() {
                    return Err(CliError::new(
                        "invalid_args",
                        "--mount cannot be combined with --path or --txn",
                    ));
                }
                let target_root = root::resolve_mount_target_root(single_root)?;
                let result = offline::recover_mount(&target_root)?;
                return report::print_result("mount_recover", &result, cli.json);
            }
            let mut params = serde_json::Map::new();
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            if let Some(txn) = txn {
                params.insert("txn".to_owned(), json!(txn));
            }
            let root = root::resolve_store_root(single_root)?;
            let result =
                protocol::call_read_only(&root, "recover", Value::Object(params))?;
            report::print_result("recover", &result, cli.json)
        }
        Command::Doctor { repair, mount } => {
            if *repair && *mount {
                return Err(CliError::new(
                    "invalid_args",
                    "--repair cannot be combined with --mount",
                ));
            }
            if *mount {
                let target_root = root::resolve_mount_target_root(single_root)?;
                let result = offline::doctor_mount(&target_root)?;
                return report::print_result("mount_doctor", &result, cli.json);
            }
            let root = root::resolve_store_root(single_root)?;
            if *repair {
                let result = offline::repair(&root)?;
                report::print_result("doctor_repair", &result, cli.json)
            } else {
                let result = protocol::call_read_only(&root, "doctor", json!({}))?;
                report::print_result("doctor", &result, cli.json)
            }
        }
        Command::Compact {
            range,
            from,
            to,
            path,
            merge_chapters,
            dry_run,
        } => {
            let mut params = serde_json::Map::new();
            if let Some(range) = range {
                params.insert("range".to_owned(), json!(range));
            }
            if let Some(from) = from {
                params.insert("from".to_owned(), ref_param_value(from));
            }
            if let Some(to) = to {
                params.insert("to".to_owned(), ref_param_value(to));
            }
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            if *merge_chapters {
                params.insert("merge_chapters".to_owned(), json!(true));
            }
            if *dry_run {
                params.insert("dry_run".to_owned(), json!(true));
            }
            attach_caller_env(&mut params);
            let result = client(single_root)?.call("compact", Value::Object(params))?;
            report::print_result("compact", &result, cli.json)
        }
        Command::Gc {
            dry_run,
            horizon_days,
        } => {
            let mut params = serde_json::Map::new();
            if *dry_run {
                params.insert("dry_run".to_owned(), json!(true));
            }
            if let Some(days) = horizon_days {
                params.insert("horizon_days".to_owned(), json!(days));
            }
            let result = client(single_root)?.call("gc", Value::Object(params))?;
            report::print_result("gc", &result, cli.json)
        }
        Command::Branch { command } => match command {
            BranchCommand::List {} => {
                let root = root::resolve_store_root(single_root)?;
                let result = protocol::call_read_only(
                    &root,
                    "branch",
                    json!({ "action": "list" }),
                )?;
                report::print_result("branch", &result, cli.json)
            }
            BranchCommand::Create { name, at } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("create"));
                params.insert("name".to_owned(), json!(name));
                if let Some(at) = at {
                    params.insert("at".to_owned(), ref_param_value(at));
                }
                let result = client(single_root)?.call("branch", Value::Object(params))?;
                report::print_result("branch", &result, cli.json)
            }
            BranchCommand::Rename { name, new_name } => {
                let result = client(single_root)?.call(
                    "branch",
                    json!({ "action": "rename", "name": name, "new_name": new_name }),
                )?;
                report::print_result("branch", &result, cli.json)
            }
            BranchCommand::Delete { name } => {
                let result = client(single_root)?
                    .call("branch", json!({ "action": "delete", "name": name }))?;
                report::print_result("branch", &result, cli.json)
            }
        },
        Command::Grep {
            pattern,
            fixed_strings,
            ignore_case,
            undone,
            history,
            chapter,
            actor,
            all_views,
            include_conflicts,
            since,
            path,
            limit,
        } => {
            let mut params = serde_json::Map::new();
            params.insert("pattern".to_owned(), json!(pattern));
            if *fixed_strings {
                params.insert("fixed_strings".to_owned(), json!(true));
            }
            if *ignore_case {
                params.insert("ignore_case".to_owned(), json!(true));
            }
            if *undone {
                params.insert("undone".to_owned(), json!(true));
            }
            if *history {
                params.insert("history".to_owned(), json!(true));
            }
            if let Some(chapter) = chapter {
                params.insert("chapter".to_owned(), json!(chapter));
            }
            if let Some(actor) = actor {
                params.insert("actor".to_owned(), json!(actor));
            }
            if *all_views {
                params.insert("all_views".to_owned(), json!(true));
            }
            if *include_conflicts {
                params.insert("include_conflicts".to_owned(), json!(true));
            }
            if let Some(since) = since {
                params.insert("since".to_owned(), ref_param_value(since));
            }
            if let Some(path) = path {
                params.insert("path".to_owned(), json!(path));
            }
            if let Some(limit) = limit {
                params.insert("limit".to_owned(), json!(limit));
            }
            let root = root::resolve_store_root(single_root)?;
            let result = protocol::call_read_only(&root, "grep", Value::Object(params))?;
            report::print_result("grep", &result, cli.json)
        }
        Command::View { command } => match command {
            ViewCommand::List {} => {
                let result =
                    client(single_root)?.call("view", json!({ "action": "list" }))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Spawn {
                name,
                no_git_worktree,
                policy,
                purpose,
                owner_pid,
                external_ref,
                lease_id,
                lease_ttl_s,
                disconnect_grace_s,
                from,
                dry_run,
                actor,
                child,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("spawn"));
                params.insert("name".to_owned(), json!(name));
                if *no_git_worktree {
                    params.insert("no_git_worktree".to_owned(), json!(true));
                }
                if *dry_run {
                    params.insert("dry_run".to_owned(), json!(true));
                }
                if let Some(a) = actor {
                    params.insert("actor".to_owned(), json!(a));
                }
                if let Some(c) = child {
                    params.insert("child".to_owned(), json!(c));
                }
                if let Some(p) = policy {
                    params.insert("policy".to_owned(), json!(p));
                }
                if let Some(purp) = purpose {
                    params.insert("purpose".to_owned(), json!(purp));
                }
                if let Some(pid) = owner_pid.or_else(|| {
                    std::env::var("SHEAF_OWNER_PID")
                        .ok()
                        .and_then(|s| s.parse::<u32>().ok())
                }) {
                    params.insert("owner_pid".to_owned(), json!(pid));
                }
                if let Some(ext) = external_ref {
                    params.insert("external_ref".to_owned(), json!(ext));
                }
                if let Some(lid) = lease_id {
                    params.insert("lease_id".to_owned(), json!(lid));
                }
                if let Some(ttl) = lease_ttl_s {
                    params.insert("lease_ttl_s".to_owned(), json!(ttl));
                }
                if let Some(grace) = disconnect_grace_s {
                    params.insert("disconnect_grace_s".to_owned(), json!(grace));
                }
                if let Some(from_ref) = from {
                    params.insert("from".to_owned(), ref_param_value(from_ref));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Refresh {
                name,
                dry_run,
                reset_paths,
                keep_diverged,
            } => {
                let mut params = ViewParams::new("refresh");
                params.name = Some(name.clone());
                params.dry_run = if *dry_run { Some(true) } else { None };
                params.reset_paths = if reset_paths.is_empty() {
                    None
                } else {
                    Some(reset_paths.clone())
                };
                params.keep_diverged = if *keep_diverged { Some(true) } else { None };
                let mut payload = serde_json::to_value(&params).map_err(|err| {
                    CliError::new("internal", format!("serialize view refresh params: {err}"))
                })?;
                if let Some(obj) = payload.as_object_mut() {
                    attach_caller_env(obj);
                }
                let result = client(single_root)?.call("view", payload)?;
                report::print_result("view_refresh", &result, cli.json)?;
                let aborted = result
                    .get("aborted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                if aborted && !*dry_run {
                    let diverged_val = result
                        .get("diverged")
                        .cloned()
                        .unwrap_or_else(|| json!([]));
                    let diverged_paths: Vec<&str> = diverged_val
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .collect();
                    let detail = if diverged_paths.is_empty() {
                        format!("view {name:?} refresh aborted due to diverged collisions")
                    } else {
                        format!(
                            "view {name:?} refresh aborted due to diverged path(s): {}; pass --keep-diverged or --reset-path <path>",
                            diverged_paths.join(", ")
                        )
                    };
                    return Err(CliError::with_data(
                        "view_diverged",
                        detail,
                        json!({
                            "view": name,
                            "aborted": true,
                            "diverged": diverged_val,
                        }),
                    ));
                }
                Ok(())
            }
            ViewCommand::RenewLease {
                name,
                lease_id,
                lease_ttl_s,
                disconnect_grace_s,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("renew_lease"));
                params.insert("name".to_owned(), json!(name));
                if let Some(lid) = lease_id {
                    params.insert("lease_id".to_owned(), json!(lid));
                }
                if let Some(ttl) = lease_ttl_s {
                    params.insert("lease_ttl_s".to_owned(), json!(ttl));
                }
                if let Some(grace) = disconnect_grace_s {
                    params.insert("disconnect_grace_s".to_owned(), json!(grace));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Diff { name, path } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("diff"));
                params.insert("name".to_owned(), json!(name));
                if let Some(path) = path {
                    params.insert("path".to_owned(), json!(path));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view_diff", &result, cli.json)
            }
            ViewCommand::Exec {
                name,
                timeout,
                command,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("exec"));
                params.insert("name".to_owned(), json!(name));
                params.insert("command".to_owned(), json!(command));
                if let Some(t) = timeout {
                    params.insert("timeout_s".to_owned(), json!(t));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view_exec", &result, cli.json)
            }
            ViewCommand::Apply {
                name,
                paths,
                sheets,
                op_groups,
                hunks,
                plan_token,
                dry_run,
                force,
                verify,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("apply"));
                params.insert("name".to_owned(), json!(name));
                if !paths.is_empty() {
                    params.insert("paths".to_owned(), json!(paths));
                }
                if !sheets.is_empty() {
                    params.insert("sheets".to_owned(), json!(sheets));
                }
                if !op_groups.is_empty() {
                    params.insert("op_groups".to_owned(), json!(op_groups));
                }
                if !hunks.is_empty() {
                    params.insert("hunks".to_owned(), json!(hunks));
                }
                if let Some(tok) = plan_token {
                    params.insert("plan_token".to_owned(), json!(tok));
                }
                if *dry_run {
                    params.insert("dry_run".to_owned(), json!(true));
                }
                if *force {
                    params.insert("force".to_owned(), json!(true));
                }
                if let Some(v) = verify {
                    params.insert("verify".to_owned(), json!(v));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view_apply", &result, cli.json)
            }
            ViewCommand::Drop {
                name,
                force,
                allow_foreign_owner,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("drop"));
                params.insert("name".to_owned(), json!(name));
                if *force {
                    params.insert("force".to_owned(), json!(true));
                }
                if *allow_foreign_owner {
                    params.insert("allow_foreign_owner".to_owned(), json!(true));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Summary {
                session,
                owned_only,
                stale_after,
            } => {
                let mut params = serde_json::Map::new();
                attach_caller_env(&mut params);
                if let Some(s) = session {
                    params.insert("session".to_owned(), json!(s));
                }
                if *owned_only {
                    params.insert("include_all_views".to_owned(), json!(false));
                }
                if let Some(st) = stale_after {
                    params.insert("stale_after_s".to_owned(), json!(st));
                }
                let result =
                    client(single_root)?.call("session_summary", Value::Object(params))?;
                report::print_result("session_summary", &result, cli.json)
            }
            ViewCommand::Worker {
                name,
                worker_id,
                detach,
                worker_session,
                worker_actor,
                worker_pid,
                role,
                allow_foreign_owner,
            } => {
                let mut params = serde_json::Map::new();
                params.insert(
                    "action".to_owned(),
                    json!(if *detach { "detach_worker" } else { "attach_worker" }),
                );
                params.insert("name".to_owned(), json!(name));
                params.insert("worker_id".to_owned(), json!(worker_id));
                if let Some(s) = worker_session {
                    params.insert("worker_session".to_owned(), json!(s));
                }
                if let Some(a) = worker_actor {
                    params.insert("worker_actor".to_owned(), json!(a));
                }
                if let Some(p) = worker_pid {
                    params.insert("worker_pid".to_owned(), json!(p));
                }
                if let Some(r) = role {
                    params.insert("role".to_owned(), json!(r));
                }
                if *allow_foreign_owner {
                    params.insert("allow_foreign_owner".to_owned(), json!(true));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Finish {
                name,
                dry_run,
                force,
                allow_foreign_owner,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("finish"));
                params.insert("name".to_owned(), json!(name));
                if *dry_run {
                    params.insert("dry_run".to_owned(), json!(true));
                }
                if *force {
                    params.insert("force".to_owned(), json!(true));
                }
                if *allow_foreign_owner {
                    params.insert("allow_foreign_owner".to_owned(), json!(true));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Abandon {
                name,
                dry_run,
                force,
                allow_foreign_owner,
                reason,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("abandon"));
                params.insert("name".to_owned(), json!(name));
                if *dry_run {
                    params.insert("dry_run".to_owned(), json!(true));
                }
                if *force {
                    params.insert("force".to_owned(), json!(true));
                }
                if *allow_foreign_owner {
                    params.insert("allow_foreign_owner".to_owned(), json!(true));
                }
                if let Some(r) = reason {
                    params.insert("reason".to_owned(), json!(r));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Restore { name } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("restore"));
                params.insert("name".to_owned(), json!(name));
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Promote { name } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("promote"));
                params.insert("name".to_owned(), json!(name));
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Discard {
                name,
                force,
                allow_foreign_owner,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("discard"));
                params.insert("name".to_owned(), json!(name));
                if *force {
                    params.insert("force".to_owned(), json!(true));
                }
                if *allow_foreign_owner {
                    params.insert("allow_foreign_owner".to_owned(), json!(true));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Orphans { stale_after } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("orphans"));
                if let Some(st) = stale_after {
                    params.insert("stale_after_s".to_owned(), json!(st));
                }
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
            ViewCommand::Cleanup {
                dry_run,
                stale_after,
                skip_unintegrated,
                names,
            } => {
                let mut params = serde_json::Map::new();
                params.insert("action".to_owned(), json!("cleanup"));
                if *dry_run {
                    params.insert("dry_run".to_owned(), json!(true));
                }
                if let Some(st) = stale_after {
                    params.insert("stale_after_s".to_owned(), json!(st));
                }
                if *skip_unintegrated {
                    params.insert("skip_unintegrated".to_owned(), json!(true));
                }
                if !names.is_empty() {
                    params.insert("names".to_owned(), json!(names));
                }
                attach_caller_env(&mut params);
                let result = client(single_root)?.call("view", Value::Object(params))?;
                report::print_result("view", &result, cli.json)
            }
        },
        Command::Usage {
            views,
            history,
            view,
        } => {
            let (include_views, include_history) = if *views || *history {
                (*views, *history)
            } else {
                (true, true)
            };
            let mut params = serde_json::Map::new();
            params.insert("include_views".to_owned(), json!(include_views));
            params.insert("include_history".to_owned(), json!(include_history));
            if let Some(v) = view {
                params.insert("view".to_owned(), json!(v));
            }
            let root = root::resolve_store_root(single_root)?;
            let result = protocol::call_read_only(&root, "usage", Value::Object(params))?;
            report::print_result("usage", &result, cli.json)
        }
        Command::Verify {
            command,
            timeout,
            scratch,
            view,
        } => {
            let mut params = serde_json::Map::new();
            if let Some(cmd) = command {
                params.insert("command".to_owned(), json!(cmd));
            }
            if let Some(t) = timeout {
                params.insert("timeout_s".to_owned(), json!(t));
            }
            if *scratch {
                params.insert("scratch".to_owned(), json!(true));
            }
            if let Some(v) = view {
                params.insert("view".to_owned(), json!(v));
            }
            let result = client(single_root)?.call("verify", Value::Object(params))?;
            report::print_result("verify", &result, cli.json)
        }
        Command::Commit {
            range,
            from,
            to,
            chapters,
            groups,
            group_messages,
            stack,
            squash,
            all_actors,
            compact_chapters,
            squash_history,
            allow_staged,
            dry_run,
            git_args,
        } => {
            if chapters.is_empty() && groups.is_empty() {
                if *stack
                    || *squash
                    || *all_actors
                    || *compact_chapters
                    || *squash_history
                    || *allow_staged
                    || !group_messages.is_empty()
                {
                    return Err(CliError::new(
                        "invalid_params",
                        "`--stack`, `--squash`, `--all-actors`, `--compact-chapters`, `--squash-history`, and `--allow-staged` require `--chapter` or `--group`",
                    ));
                }
                if range.is_some() && (from.is_some() || to.is_some()) {
                    return Err(CliError::new(
                        "invalid_params",
                        "commit `<RANGE>` cannot be combined with `--from` or `--to`",
                    ));
                }
            } else if !groups.is_empty() {
                if !group_messages.is_empty() && group_messages.len() != groups.len() {
                    return Err(CliError::new(
                        "invalid_params",
                        format!(
                            "`--group-message` count ({}) must match `--group` count ({})",
                            group_messages.len(),
                            groups.len()
                        ),
                    ));
                }
            } else {
                if range.is_some() || from.is_some() || to.is_some() {
                    return Err(CliError::new(
                        "invalid_params",
                        "commit `--chapter` cannot be combined with range, `--from`, or `--to`",
                    ));
                }
                if *stack && *squash {
                    return Err(CliError::new(
                        "invalid_params",
                        "commit `--stack` and `--squash` are mutually exclusive",
                    ));
                }
                if chapters.iter().any(|c| c.trim().is_empty()) {
                    return Err(CliError::new(
                        "invalid_params",
                        "commit `--chapter` label must not be empty",
                    ));
                }
            }

            let chapter_groups = if groups.is_empty() {
                None
            } else {
                let mut built = Vec::with_capacity(groups.len());
                for (idx, raw) in groups.iter().enumerate() {
                    let chs: Vec<String> = raw
                        .split(',')
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .collect();
                    if chs.is_empty() {
                        return Err(CliError::new(
                            "invalid_params",
                            format!("commit `--group` #{idx} must contain at least one chapter label or ID"),
                        ));
                    }
                    built.push(sheaf_protocol::dto::CommitChapterGroup {
                        chapters: chs,
                        message: group_messages.get(idx).cloned(),
                    });
                }
                Some(built)
            };

            let params = CommitParams {
                range: range.clone(),
                from: from.as_deref().map(ref_param_value),
                to: to.as_deref().map(ref_param_value),
                git_args: if git_args.is_empty() {
                    None
                } else {
                    Some(git_args.clone())
                },
                dry_run: if *dry_run { Some(true) } else { None },
                chapters: if chapters.is_empty() {
                    None
                } else {
                    Some(chapters.clone())
                },
                chapter_groups,
                mode: if chapters.is_empty() {
                    None
                } else if *squash {
                    Some("squash".to_owned())
                } else {
                    Some("stack".to_owned())
                },
                all_actors: if *all_actors { Some(true) } else { None },
                compact_chapters: if *compact_chapters { Some(true) } else { None },
                squash_history: if *squash_history { Some(true) } else { None },
                allow_staged: if *allow_staged { Some(true) } else { None },
            };
            let payload = serde_json::to_value(&params).map_err(|err| {
                CliError::new("internal", format!("serialize commit params: {err}"))
            })?;
            let result = client(single_root)?.call("commit", payload)?;
            report::print_result("commit", &result, cli.json)
        }
        Command::Purge {
            pattern,
            sheet,
            regex,
            live,
            dry_run,
            delete_undecodable_quarantine,
        } => {
            if pattern.is_none() && sheet.is_none() {
                return Err(CliError::new(
                    "usage",
                    "purge requires a <PATTERN> or `--sheet <ID>`",
                ));
            }
            let mut params = serde_json::Map::new();
            if let Some(p) = pattern {
                params.insert("pattern".to_owned(), json!(p));
            }
            if let Some(s) = sheet {
                params.insert("sheet".to_owned(), json!(s));
            }
            if *regex {
                params.insert("regex".to_owned(), json!(true));
            }
            if *live {
                params.insert("live".to_owned(), json!(true));
            }
            if *dry_run {
                params.insert("dry_run".to_owned(), json!(true));
            }
            if *delete_undecodable_quarantine {
                params.insert("delete_undecodable_quarantine".to_owned(), json!(true));
            }
            let result = client(single_root)?.call("purge", Value::Object(params))?;
            report::print_result("purge", &result, cli.json)
        }
        Command::ReportIssue {
            action,
            title,
            description,
            steps,
            expected,
            actual,
            notes,
            labels,
            approval_token,
        } => {
            let mapped_action = match action.as_str() {
                "save-draft" => "save_draft",
                other => other,
            };
            let mut args = serde_json::Map::new();
            args.insert("action".to_owned(), json!(mapped_action));
            args.insert("title".to_owned(), json!(title));
            args.insert("description".to_owned(), json!(description));
            if let Some(s) = steps {
                args.insert("steps_to_reproduce".to_owned(), json!(s));
            }
            if let Some(e) = expected {
                args.insert("expected".to_owned(), json!(e));
            }
            if let Some(a) = actual {
                args.insert("actual".to_owned(), json!(a));
            }
            if let Some(n) = notes {
                args.insert("additional_notes".to_owned(), json!(n));
            }
            if !labels.is_empty() {
                args.insert("labels".to_owned(), json!(labels));
            }
            if let Some(tok) = approval_token {
                args.insert("approval_token".to_owned(), json!(tok));
            }
            let repo_hint = single_root
                .map(std::path::Path::to_path_buf)
                .or_else(|| root::resolve_store_root(None).ok())
                .or_else(find_git_ancestor_from_cwd);
            let res = sheaf_mcp::issue_report::handle_report_issue(
                &Value::Object(args),
                repo_hint.as_deref(),
            )
            .map_err(|msg| CliError::new("report_issue", msg))?;
            report::print_result("report_issue", &res, cli.json)
        }
        Command::Up {
            mount,
            in_place,
            force,
        } => {
            let mut params = serde_json::Map::new();
            if *force {
                params.insert("force".to_owned(), json!(true));
            }
            if *in_place {
                params.insert("in_place".to_owned(), json!(true));
            }
            if let Some(mount) = mount {
                params.insert("mount".to_owned(), json!(mount.display().to_string()));
            }
            let result = client(single_root)?.call("up", Value::Object(params))?;
            report::print_result("up", &result, cli.json)
        }
        Command::Down { lazy } => {
            let mut params = serde_json::Map::new();
            if *lazy {
                params.insert("lazy".to_owned(), json!(true));
            }
            let result = client(single_root)?.call("down", Value::Object(params))?;
            report::print_result("down", &result, cli.json)
        }
        Command::Subscribe {
            socket,
            roots,
            events,
            since_lsn,
        } => run_subscribe(socket.as_deref(), roots, events, *since_lsn),
        Command::Daemon { command } => match command {
            DaemonCommand::Start {
                sheafd,
                timeout,
                force,
            } => {
                let root = root::resolve_store_root(single_root)?;
                daemon::start(
                    &root,
                    sheafd.as_deref(),
                    Some(Duration::from_secs(*timeout)),
                    *force,
                    cli.json,
                )
            }
            DaemonCommand::Stop {} => {
                let root = root::resolve_store_root(single_root)?;
                daemon::stop(&root, cli.json)
            }
            DaemonCommand::Status {} => {
                let root = root::resolve_store_root(single_root)?;
                daemon::status(&root, cli.json)
            }
            DaemonCommand::Hub { action } => match action {
                HubCommand::Start {
                    socket,
                    roots,
                    idle_unload_s,
                    sheafd,
                    timeout_ms,
                    force,
                } => daemon::hub_start(
                    socket.as_deref(),
                    roots,
                    *idle_unload_s,
                    sheafd.as_deref(),
                    timeout_ms.map(Duration::from_millis),
                    *force,
                    cli.json,
                ),
                HubCommand::Stop { socket } => daemon::hub_stop(socket.as_deref(), cli.json),
                HubCommand::Status { socket } => daemon::hub_status(socket.as_deref(), cli.json),
                HubCommand::Enroll { socket, root } => {
                    let explicit = resolve_hub_target_root(single_root, root.as_deref(), false)?;
                    daemon::hub_enroll(socket.as_deref(), &explicit, cli.json)
                }
                HubCommand::Detach { socket, root } => {
                    let explicit = resolve_hub_target_root(single_root, root.as_deref(), true)?;
                    daemon::hub_detach(socket.as_deref(), &explicit, cli.json)
                }
            },
        },
    }
}

fn single_cli_root(roots: &[std::path::PathBuf]) -> Result<Option<&std::path::Path>, CliError> {
    match roots {
        [] => Ok(None),
        [one] => Ok(Some(one.as_path())),
        _ => Err(CliError::new(
            "usage",
            "multiple `--root/-C` values are only supported by `daemon hub start` and `subscribe`",
        )),
    }
}

fn resolve_hub_target_root(
    global_root: Option<&std::path::Path>,
    positional_root: Option<&std::path::Path>,
    allow_missing_store: bool,
) -> Result<std::path::PathBuf, CliError> {
    if global_root.is_some() && positional_root.is_some() {
        return Err(CliError::new(
            "usage",
            "specify the repository root either positionally or via `--root/-C`, not both",
        ));
    }
    let explicit = positional_root.or(global_root);
    match root::resolve_store_root(explicit) {
        Ok(resolved) => Ok(resolved),
        Err(err)
            if allow_missing_store
                && (err.code == "no_store" || err.code == "root_missing") =>
        {
            if let Some(p) = explicit {
                Ok(p.canonicalize().unwrap_or_else(|_| p.to_path_buf()))
            } else {
                Err(err)
            }
        }
        Err(err) => Err(err),
    }
}

fn run_subscribe(
    socket: Option<&std::path::Path>,
    roots: &[std::path::PathBuf],
    events: &[String],
    since_lsn: Option<u64>,
) -> Result<(), CliError> {
    let mut effective_roots: Vec<String> = Vec::new();
    for r in roots {
        let s = r.display().to_string();
        if !effective_roots.iter().any(|existing| existing == &s) {
            effective_roots.push(s);
        }
    }

    let (client, endpoint, param_roots) = connect_for_subscribe(socket, &effective_roots)?;
    let params = SubscribeParams {
        roots: if param_roots.is_empty() {
            None
        } else {
            Some(param_roots)
        },
        events: if events.is_empty() {
            None
        } else {
            Some(events.to_vec())
        },
        since_lsn,
    };
    let (_resp, mut sub) = client.subscribe(&params).map_err(|err| {
        protocol::client_error_to_cli(
            &endpoint,
            err,
            "hint: start the daemon (`sheaf daemon start`) or hub (`sheaf daemon hub start`)",
            "inspect daemon/hub logs",
        )
    })?;

    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    loop {
        match sub.next_event(None) {
            Ok(Some(ev)) => {
                let line = serde_json::to_string(&ev).map_err(|err| {
                    CliError::new("internal", format!("serialize stream event: {err}"))
                })?;
                if let Err(err) = writeln!(out, "{line}").and_then(|()| out.flush()) {
                    if err.kind() == std::io::ErrorKind::BrokenPipe {
                        return Ok(());
                    }
                    return Err(CliError::new("io", format!("stdout write failed: {err}")));
                }
            }
            Ok(None) => return Ok(()),
            Err(err) => {
                return Err(protocol::client_error_to_cli(
                    &endpoint,
                    err,
                    "hint: start the daemon (`sheaf daemon start`) or hub (`sheaf daemon hub start`)",
                    "inspect daemon/hub logs",
                ));
            }
        }
    }
}

fn connect_for_subscribe(
    socket: Option<&std::path::Path>,
    effective_roots: &[String],
) -> Result<(PersistentClient, std::path::PathBuf, Vec<String>), CliError> {
    const ABSENT_HINT: &str =
        "hint: start a daemon with `sheaf daemon start` or hub with `sheaf daemon hub start`";
    const LOG_HINT: &str = "inspect daemon or sheafd-hub logs";

    if let Some(sock) = socket {
        let client = PersistentClient::connect_path(sock).map_err(|err| {
            protocol::diagnose_endpoint(sock, &err, ABSENT_HINT, LOG_HINT)
        })?;
        return Ok((client, sock.to_path_buf(), effective_roots.to_vec()));
    }

    if effective_roots.len() > 1 {
        let hub_sock = hub_socket_path();
        let client = PersistentClient::connect_path(&hub_sock).map_err(|err| {
            protocol::diagnose_endpoint(&hub_sock, &err, ABSENT_HINT, LOG_HINT)
        })?;
        return Ok((client, hub_sock, effective_roots.to_vec()));
    }

    if let [single] = effective_roots {
        let resolved = root::resolve_store_root(Some(std::path::Path::new(single)))?;
        match PersistentClient::connect(&resolved) {
            Ok(client) => {
                return Ok((
                    client,
                    endpoint_display(&resolved),
                    vec![resolved.display().to_string()],
                ));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) =>
            {
                let hub_sock = hub_socket_path();
                if let Ok(hub_client) = PersistentClient::connect_path(&hub_sock) {
                    return Ok((hub_client, hub_sock, vec![resolved.display().to_string()]));
                }
                return Err(protocol::diagnose(&resolved, &err));
            }
            Err(err) => return Err(protocol::diagnose(&resolved, &err)),
        }
    }

    if let Ok(cwd_root) = root::resolve_store_root(None) {
        match PersistentClient::connect(&cwd_root) {
            Ok(client) => {
                return Ok((client, endpoint_display(&cwd_root), Vec::new()));
            }
            Err(err)
                if !matches!(
                    err.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) =>
            {
                return Err(protocol::diagnose(&cwd_root, &err));
            }
            Err(_) => {}
        }
    }

    let hub_sock = hub_socket_path();
    let client = PersistentClient::connect_path(&hub_sock)
        .map_err(|err| protocol::diagnose_endpoint(&hub_sock, &err, ABSENT_HINT, LOG_HINT))?;
    Ok((client, hub_sock, Vec::new()))
}

fn ref_param_value(raw: &str) -> Value {
    if let Ok(lsn) = raw.trim().parse::<u64>() {
        json!(lsn)
    } else {
        json!(raw)
    }
}

fn merge_sheet_arg(
    sheet: Option<u64>,
    sheets: &Option<Vec<u64>>,
) -> Result<Option<Vec<u64>>, CliError> {
    match (sheet, sheets) {
        (Some(_), Some(_)) => Err(CliError::new(
            "usage",
            "cannot combine a positional SheetId with `--sheets`",
        )),
        (Some(id), None) => Ok(Some(vec![id])),
        (None, Some(ids)) => Ok(Some(ids.clone())),
        (None, None) => Ok(None),
    }
}

fn attach_caller_env(params: &mut serde_json::Map<String, Value>) {
    if let Ok(actor) = std::env::var("SHEAF_ACTOR") {
        if !actor.trim().is_empty() {
            params.insert("caller_actor".to_owned(), json!(actor));
        }
    }
    if let Ok(session) = std::env::var("SHEAF_SESSION") {
        if !session.trim().is_empty() {
            if session.starts_with("agent/") {
                params.insert("enforce_agent_policy".to_owned(), json!(true));
            }
            params.insert("session".to_owned(), json!(session));
        }
    }
    if std::env::var("SHEAF_ENFORCE_AGENT_POLICY").as_deref() == Ok("1") {
        params.insert("enforce_agent_policy".to_owned(), json!(true));
    }
}

#[allow(clippy::too_many_arguments)]
fn undo_redo_params(
    chapter: &Option<String>,
    sheets: &Option<Vec<u64>>,
    op_group: &Option<u64>,
    path: &Option<String>,
    all_actors: bool,
    actor: &Option<String>,
    force: bool,
    dry_run: bool,
    plan_token: &Option<String>,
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
    if let Some(path) = path {
        params.insert("path".to_owned(), json!(path));
    }
    if all_actors {
        params.insert("all_actors".to_owned(), json!(true));
    }
    if let Some(actor) = actor {
        params.insert("actor".to_owned(), json!(actor));
    }
    if force {
        params.insert("force".to_owned(), json!(true));
    }
    if dry_run {
        params.insert("dry_run".to_owned(), json!(true));
    }
    if let Some(tok) = plan_token {
        params.insert("plan_token".to_owned(), json!(tok));
    }
    attach_caller_env(&mut params);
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

fn find_git_ancestor_from_cwd() -> Option<std::path::PathBuf> {
    let mut cur = std::env::current_dir().ok()?;
    loop {
        if std::fs::symlink_metadata(cur.join(".git")).is_ok() {
            return Some(cur);
        }
        if !cur.pop() {
            return None;
        }
    }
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