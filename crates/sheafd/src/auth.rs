//! Agent permissions & dry-run plan reporting (design §7).
//!
//! Authorization runs on the **final plan** after alias resolution and policy
//! expansion (covering `Cascade`, `rewind`, `view apply`, and `compact`).
//! `--force` never bypasses authorization.

use std::collections::BTreeSet;
use std::path::Path;

use serde_json::{Value, json};
use sheaf_core::ids::{DirOpId, SheetId};
use sheaf_core::timeline::{Planned, Timeline};
use sheaf_protocol::{RpcError, codes};

use crate::error::root_json;
use crate::views;

/// Summary of actors touched by a planned transaction.
#[derive(Clone, Debug)]
pub struct AuthSummary {
    pub actors_involved: Vec<String>,
}

/// Checks whether `caller_actor` is permitted by `may_undo_actors` to execute
/// the final `planned` transaction.
///
/// If `enforce` is false (interactive human CLI without agent restriction),
/// returns the `actors_involved` summary without denying.
pub fn check_plan_authorization(
    timeline: &Timeline,
    planned: &Planned,
    caller_actor: Option<&str>,
    may_undo_actors: &[String],
    enforce: bool,
) -> Result<AuthSummary, RpcError> {
    check_plan_authorization_with_extra_sheets(
        timeline,
        planned,
        &[],
        caller_actor,
        may_undo_actors,
        enforce,
    )
}

/// Checks whether `caller_actor` is permitted by `may_undo_actors` to execute
/// `planned` together with any `extra_sheets` (e.g. original View-only source
/// Sheets from which hunk edits were synthesized).
pub fn check_plan_authorization_with_extra_sheets(
    timeline: &Timeline,
    planned: &Planned,
    extra_sheets: &[SheetId],
    caller_actor: Option<&str>,
    may_undo_actors: &[String],
    enforce: bool,
) -> Result<AuthSummary, RpcError> {
    let actors = timeline.actors();
    let mut involved: BTreeSet<String> = BTreeSet::new();
    let mut sheet_actors: Vec<(SheetId, String)> = Vec::new();
    let mut seen_sheets: BTreeSet<SheetId> = BTreeSet::new();

    let mut inspect_sheet = |sheet_id: SheetId| {
        if !seen_sheets.insert(sheet_id) {
            return;
        }
        if let Some(file) = timeline.sheet_file(sheet_id) {
            if let Some(dag) = timeline.file_dag(file) {
                if let Some(sheet) = dag.get(sheet_id) {
                    let name = actors
                        .name(sheet.actor)
                        .unwrap_or("unknown")
                        .to_owned();
                    involved.insert(name.clone());
                    sheet_actors.push((sheet_id, name));
                }
            }
        }
    };

    for file_plan in &planned.plan.files {
        for &sid in &file_plan.off {
            inspect_sheet(sid);
        }
        for &sid in &file_plan.on {
            inspect_sheet(sid);
        }
    }
    if let Some(ref compact) = planned.compact {
        for sid in compact.members.iter() {
            inspect_sheet(sid);
        }
    }
    for &sid in extra_sheets {
        inspect_sheet(sid);
    }

    let mut dirop_actors: Vec<(DirOpId, String)> = Vec::new();
    let mut seen_dirops: BTreeSet<DirOpId> = BTreeSet::new();
    let mut inspect_dirop = |did: DirOpId| {
        if !seen_dirops.insert(did) {
            return;
        }
        // Newly synthesized DirOps in `planned.dirops` are created by this
        // transaction itself and are not in `timeline` yet (parallel to
        // synthesized Sheets in `planned.sheets`).
        if planned.dirops.iter().any(|op| op.id == did) {
            return;
        }
        let actor_name = timeline
            .dir_op_actor(did)
            .and_then(|aid| actors.name(aid))
            .unwrap_or("unknown")
            .to_owned();
        involved.insert(actor_name.clone());
        dirop_actors.push((did, actor_name));
    };

    for &did in &planned.plan.dir.off {
        inspect_dirop(did);
    }
    for &did in &planned.plan.dir.on {
        inspect_dirop(did);
    }

    let actors_involved: Vec<String> = involved.iter().cloned().collect();
    if !enforce {
        return Ok(AuthSummary { actors_involved });
    }

    let mut unauthorized: Vec<Value> = Vec::new();
    for (sheet_id, actor_name) in &sheet_actors {
        if !actor_allowed(actor_name, caller_actor, may_undo_actors) {
            unauthorized.push(json!({
                "sheet": sheet_id,
                "actor": actor_name,
            }));
        }
    }
    let mut unauthorized_dir_ops: Vec<Value> = Vec::new();
    for (did, actor_name) in &dirop_actors {
        if !actor_allowed(actor_name, caller_actor, may_undo_actors) {
            unauthorized_dir_ops.push(json!({
                "dirop": did,
                "actor": actor_name,
            }));
        }
    }
    if !unauthorized.is_empty() || !unauthorized_dir_ops.is_empty() {
        return Err(RpcError {
            code: codes::FORBIDDEN.to_owned(),
            message: format!(
                "agent authorization refused: caller {} may not modify sheets/dir_ops belonging to actors {:?}",
                caller_actor.unwrap_or("<anonymous>"),
                actors_involved
            ),
            data: Some(json!({
                "caller_actor": caller_actor,
                "allowed_actors": may_undo_actors,
                "actors_involved": actors_involved,
                "unauthorized_sheets": unauthorized,
                "unauthorized_dir_ops": unauthorized_dir_ops,
            })),
        });
    }

    Ok(AuthSummary { actors_involved })
}

fn actor_allowed(target_actor: &str, caller_actor: Option<&str>, allowed: &[String]) -> bool {
    for rule in allowed {
        if rule == "*" || rule == "all" {
            return true;
        }
        if rule == "self" {
            if let Some(caller) = caller_actor {
                if caller == target_actor {
                    return true;
                }
            }
            continue;
        }
        if let Some(prefix) = rule.strip_suffix('*') {
            if target_actor.starts_with(prefix) {
                return true;
            }
            continue;
        }
        if rule == target_actor {
            return true;
        }
    }
    false
}

/// Serializes a dry-run preview of a final `Planned` transaction (§5.1, §7).
pub fn dry_run_plan_json(
    root: &Path,
    timeline: &Timeline,
    planned: &Planned,
    actors_involved: &[String],
) -> Value {
    let paths = timeline.path_state(planned.plan.view).ok();
    let files: Vec<Value> = planned
        .plan
        .files
        .iter()
        .map(|fp| {
            let path = paths
                .as_ref()
                .and_then(|ps| ps.path_of(fp.file))
                .map(|p| p.as_str().to_owned());
            json!({
                "file_id": fp.file,
                "path": path,
                "sheets_off": fp.off,
                "sheets_on": fp.on,
            })
        })
        .collect();
    let writes: Vec<Value> = planned
        .plan
        .writes
        .iter()
        .map(|w| {
            let action = match (&w.expect, &w.write) {
                (None, Some(_)) => "create",
                (Some(_), None) => "delete",
                (Some(_), Some(_)) => "modify",
                (None, None) => "noop",
            };
            json!({
                "path": w.path.as_str(),
                "action": action,
            })
        })
        .collect();
    json!({
        "root": root_json(root),
        "dry_run": true,
        "kind": views::txn_kind_name(planned.plan.kind),
        "view": planned.plan.view,
        "empty": planned.is_empty(),
        "files": files,
        "dir_ops": {
            "off": planned.plan.dir.off,
            "on": planned.plan.dir.on,
        },
        "writes": writes,
        "actors_involved": actors_involved,
        "hazards": [],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actor_allowed_matches_self_wildcard_and_literal() {
        assert!(actor_allowed("agent/claude", Some("agent/claude"), &["self".into()]));
        assert!(!actor_allowed("human", Some("agent/claude"), &["self".into()]));
        assert!(actor_allowed("human", Some("agent/claude"), &["self".into(), "human".into()]));
        assert!(actor_allowed("agent/codex", Some("agent/claude"), &["agent/*".into()]));
        assert!(actor_allowed("anything", None, &["*".into()]));
    }
}
