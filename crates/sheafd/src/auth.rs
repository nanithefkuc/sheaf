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
                    let effective_actor = timeline.sheet_effective_actor(sheet);
                    let name = actors
                        .name(effective_actor)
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
                if sheaf_core::chapter::actor_matches_hierarchy(caller, target_actor) {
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
    let pre_paths = timeline.path_state(planned.plan.view).ok();
    // Compute post-transaction PathState so newly created or restored files
    // (absent from pre-apply View 0) populate `files[].path` instead of `null`.
    // Keep `pre_paths` first so `undo` of a file creation still resolves its path.
    let post_paths = timeline.dir_mask(planned.plan.view).ok().and_then(|base_dir| {
        let mut post_log = timeline.dir_log().clone();
        for op in &planned.dirops {
            let _ = post_log.append(op.clone());
        }
        let mut post_mask = base_dir;
        for &did in &planned.plan.dir.off {
            post_mask.remove(did);
        }
        for &did in &planned.plan.dir.on {
            post_mask.insert(did);
        }
        post_log.path_state(&post_mask).ok()
    });
    let files: Vec<Value> = planned
        .plan
        .files
        .iter()
        .map(|fp| {
            let path = pre_paths
                .as_ref()
                .and_then(|ps| ps.path_of(fp.file))
                .or_else(|| post_paths.as_ref().and_then(|ps| ps.path_of(fp.file)))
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
    use std::collections::BTreeMap;
    use sheaf_core::blob::MemBlobs;
    use sheaf_core::dirop::RelPath;
    use sheaf_core::timeline::{PlanCtx, Target, Timeline};
    use sheaf_store::record::{AnnotationRecord, AnnotationTarget};

    #[test]
    fn actor_allowed_matches_self_wildcard_and_literal() {
        assert!(actor_allowed("agent/claude", Some("agent/claude"), &["self".into()]));
        assert!(!actor_allowed("human", Some("agent/claude"), &["self".into()]));
        assert!(actor_allowed("human", Some("agent/claude"), &["self".into(), "human".into()]));
        assert!(actor_allowed("agent/codex", Some("agent/claude"), &["agent/*".into()]));
        assert!(actor_allowed("anything", None, &["*".into()]));
    }

    #[test]
    fn check_plan_authorization_respects_annotated_effective_actor() {
        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let unknown = tl.intern_actor("unknown");
        let human = tl.intern_actor("human");

        // 1. Watcher-captured edit by "unknown" on a.txt.
        let p_a1 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_capture(0, &RelPath::new("a.txt").unwrap(), b"base\n", false, 0o644, human, None, None, &ctx)
                .unwrap()
        };
        for (h, b) in &p_a1.blobs {
            blobs.0.insert(*h, b.clone());
        }
        tl.commit_planned(p_a1.clone(), &blobs).unwrap();

        let p_a2 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_capture(0, &RelPath::new("a.txt").unwrap(), b"base\nagent\n", false, 0o644, unknown, None, None, &ctx)
                .unwrap()
        };
        for (h, b) in &p_a2.blobs {
            blobs.0.insert(*h, b.clone());
        }
        tl.commit_planned(p_a2.clone(), &blobs).unwrap();
        let s_unknown = p_a2.sheets[0].id;

        // Before annotation: agent/codex is refused under may_undo_actors = ["self"].
        let undo_a2 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_undo(0, &Target::Sheets(vec![s_unknown]), &ctx).unwrap()
        };
        let err = check_plan_authorization(
            &tl,
            &undo_a2,
            Some("agent/codex"),
            &["self".into()],
            true,
        )
        .unwrap_err();
        assert_eq!(err.code, codes::FORBIDDEN);

        // Retroactively annotate s_unknown -> agent/codex.
        tl.apply_annotation(AnnotationRecord {
            target: AnnotationTarget::Sheets([s_unknown].into_iter().collect()),
            external_ref: None,
            metadata: BTreeMap::from([("actor".to_owned(), "agent/codex".to_owned())]),
        });

        let ok = check_plan_authorization(
            &tl,
            &undo_a2,
            Some("agent/codex"),
            &["self".into()],
            true,
        )
        .unwrap();
        assert_eq!(ok.actors_involved, vec!["agent/codex"]);

        // Foreign agent is still refused.
        let err_other = check_plan_authorization(
            &tl,
            &undo_a2,
            Some("agent/other"),
            &["self".into()],
            true,
        )
        .unwrap_err();
        assert_eq!(err_other.code, codes::FORBIDDEN);

        // Attempt to override known "human" sheet via annotation must not bypass auth.
        let s_human = p_a1.sheets[0].id;
        tl.apply_annotation(AnnotationRecord {
            target: AnnotationTarget::Sheets([s_human].into_iter().collect()),
            external_ref: None,
            metadata: BTreeMap::from([("actor".to_owned(), "agent/codex".to_owned())]),
        });
        let undo_a1 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_undo(0, &Target::Sheets(vec![s_human]), &ctx).unwrap()
        };
        let err_human = check_plan_authorization(
            &tl,
            &undo_a1,
            Some("agent/codex"),
            &["self".into()],
            true,
        )
        .unwrap_err();
        assert_eq!(err_human.code, codes::FORBIDDEN);
    }
}
