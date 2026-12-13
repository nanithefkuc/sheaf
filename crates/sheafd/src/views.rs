//! Shared JSON view serializers for the protocol reports.
//!
//! The daemon (`crate::methods`) and the CLI offline read-only mode
//! (`sheaf-cli/src/offline.rs`) serve the same wire schemas: one copy of
//! each view helper lives here so both callers emit identical field names
//! and values. Existing fields are preserved for consumers (report.rs,
//! sheaf-mcp, tests); only additions are made.

use std::path::Path;

use serde_json::{json, Value};

use sheaf_core::blob::hash_hex;
use sheaf_core::chapter::ActorScope;
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{DirOp, DirOpKind};
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetPayload};
use sheaf_core::txn::TxnKind;
use sheaf_store::staging::{OrphanArchive, StagingError};
use sheaf_store::store::GcReport;
use sheaf_store::verify::{Severity, VerifyProblem, VerifyProblemKind, VerifyReport};

use crate::error::{bytes_hash, root_json};

/// Inline text bound for one projection side.
pub const TEXT_INLINE_MAX: usize = 64 * 1024;
/// Hard bound on `recover` staging artifacts.
pub const MAX_ARTIFACTS: usize = 1_000;
/// Hard bound on staging walk depth.
pub const MAX_ARTIFACT_DEPTH: usize = 8;
/// Inline bound for one staging artifact.
pub const MAX_ARTIFACT_INLINE: u64 = 8 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Content / log views
// ---------------------------------------------------------------------------

pub fn content_kind_name(payload: &SheetPayload) -> &'static str {
    match payload {
        SheetPayload::TextOps(_) => "text_ops",
        SheetPayload::Whole { kind, .. } => content_kind_value(*kind),
        SheetPayload::Meta { .. } => "meta",
    }
}

pub fn content_kind_value(kind: ContentKind) -> &'static str {
    match kind {
        ContentKind::Text => "text",
        ContentKind::TextLww => "text_lww",
        ContentKind::Binary => "binary",
        ContentKind::Symlink => "symlink",
    }
}

pub fn sheet_size(sheet: &Sheet) -> Value {
    match &sheet.payload {
        SheetPayload::Whole { size, .. } => json!(size),
        _ => Value::Null,
    }
}

/// Diff stats for a Sheet (`log` display, §5.1).
pub fn sheet_diff_stats(sheet: &Sheet) -> Value {
    match &sheet.payload {
        SheetPayload::TextOps(ops) => {
            let mut inserted_bytes = 0usize;
            let mut deleted_bytes = 0usize;
            let mut inserted_lines = 0usize;
            for op in ops {
                match op {
                    PosOp::Insert { bytes, .. } => {
                        inserted_bytes += bytes.len();
                        inserted_lines += bytes.iter().filter(|&&b| b == b'\n').count();
                    }
                    PosOp::Delete { byte_len, .. } => {
                        deleted_bytes += *byte_len;
                    }
                }
            }
            json!({
                "ops": ops.len(),
                "inserted_bytes": inserted_bytes,
                "deleted_bytes": deleted_bytes,
                "inserted_lines": inserted_lines,
            })
        }
        SheetPayload::Whole { size, .. } => json!({ "whole_bytes": size }),
        SheetPayload::Meta { mode } => json!({ "mode": mode }),
    }
}

/// Computes a unified diff (3 lines of context) for UTF-8 text projections.
/// Returns `None` if identical, binary, or exceeding `budget`.
pub fn unified_diff(
    path: &str,
    before: Option<&Resolved>,
    after: Option<&Resolved>,
    budget: &mut i64,
) -> Option<String> {
    if before == after {
        return None;
    }
    let before_text = match before {
        None => "",
        Some(img) if matches!(img.kind, ContentKind::Text | ContentKind::Symlink) => {
            std::str::from_utf8(&img.bytes).ok()?
        }
        Some(_) => return None,
    };
    let after_text = match after {
        None => "",
        Some(img) if matches!(img.kind, ContentKind::Text | ContentKind::Symlink) => {
            std::str::from_utf8(&img.bytes).ok()?
        }
        Some(_) => return None,
    };
    if before_text == after_text {
        return None;
    }

    let input = imara_diff::InternedInput::new(before_text, after_text);
    let diff = imara_diff::Diff::compute(imara_diff::Algorithm::Histogram, &input);
    let before_lines: Vec<&str> = before_text.split_inclusive('\n').collect();
    let after_lines: Vec<&str> = after_text.split_inclusive('\n').collect();

    let ctx: usize = 3;
    // Collect raw hunks and merge overlapping context windows.
    let raw_hunks: Vec<(usize, usize, usize, usize)> = diff
        .hunks()
        .map(|h| {
            (
                h.before.start as usize,
                h.before.end as usize,
                h.after.start as usize,
                h.after.end as usize,
            )
        })
        .collect();
    if raw_hunks.is_empty() {
        return None;
    }

    let mut out = String::new();
    let old_label = if before.is_none() {
        "/dev/null".to_owned()
    } else {
        format!("a/{path}")
    };
    let new_label = if after.is_none() {
        "/dev/null".to_owned()
    } else {
        format!("b/{path}")
    };
    out.push_str(&format!("--- {old_label}\n+++ {new_label}\n"));

    let mut idx = 0;
    while idx < raw_hunks.len() {
        let mut group_end = idx;
        while group_end + 1 < raw_hunks.len() {
            let cur_b_end = raw_hunks[group_end].1;
            let next_b_start = raw_hunks[group_end + 1].0;
            if cur_b_end + 2 * ctx >= next_b_start {
                group_end += 1;
            } else {
                break;
            }
        }
        let first = raw_hunks[idx];
        let last = raw_hunks[group_end];
        let b_start = first.0.saturating_sub(ctx);
        let a_start = first.2.saturating_sub(ctx);
        let b_end = (last.1 + ctx).min(before_lines.len());
        let a_end = (last.3 + ctx).min(after_lines.len());
        let b_count = b_end - b_start;
        let a_count = a_end - a_start;
        let b_disp = if b_count == 0 { b_start } else { b_start + 1 };
        let a_disp = if a_count == 0 { a_start } else { a_start + 1 };
        out.push_str(&format!(
            "@@ -{b_disp},{b_count} +{a_disp},{a_count} @@\n"
        ));

        let mut b_cur = b_start;
        for &(hb_start, hb_end, ha_start, ha_end) in &raw_hunks[idx..=group_end] {
            while b_cur < hb_start {
                push_diff_line(&mut out, ' ', before_lines[b_cur]);
                b_cur += 1;
            }
            for &line in &before_lines[hb_start..hb_end] {
                push_diff_line(&mut out, '-', line);
            }
            for &line in &after_lines[ha_start..ha_end] {
                push_diff_line(&mut out, '+', line);
            }
            b_cur = hb_end;
        }
        while b_cur < b_end {
            push_diff_line(&mut out, ' ', before_lines[b_cur]);
            b_cur += 1;
        }
        idx = group_end + 1;
    }

    if out.len() as i64 > *budget {
        return None;
    }
    *budget -= out.len() as i64;
    Some(out)
}

fn push_diff_line(out: &mut String, prefix: char, line: &str) {
    out.push(prefix);
    out.push_str(line);
    if !line.ends_with('\n') {
        out.push_str("\n\\ No newline at end of file\n");
    }
}

pub fn gc_report_json(root: &Path, report: &GcReport) -> Value {
    json!({
        "root": root_json(root),
        "dry_run": report.dry_run,
        "horizon_days": report.horizon_days,
        "horizon_lsn": report.horizon_lsn,
        "pinned_chapters": report.pinned_chapters.iter().map(|c| json!({
            "id": c.id,
            "label": c.label,
            "lsn": c.lsn,
        })).collect::<Vec<_>>(),
        "files": report.files.iter().map(|f| json!({
            "file_id": f.file_id,
            "path": f.path,
            "horizon_sheets": f.horizon_sheets,
            "dropped_sheets": f.dropped_sheets,
            "status": f.status,
            "reason": f.reason,
        })).collect::<Vec<_>>(),
        "total_horizon_sheets": report.total_horizon_sheets,
        "total_dropped_sheets": report.total_dropped_sheets,
        "regeneses_applied": report.regeneses_applied,
        "unreachable_blobs": report.unreachable_blobs,
        "blobs_removed": report.blobs_removed,
        "snapshot_lsn": report.snapshot_lsn,
        "segments_removed": report.segments_removed,
    })
}

pub fn dirop_path(op: &DirOp) -> Value {
    match &op.kind {
        DirOpKind::Link { path, .. } => json!(path.as_str()),
        DirOpKind::Move { to, .. } => json!(to.as_str()),
        DirOpKind::Unlink => Value::Null,
    }
}

pub fn dirop_kind_name(op: &DirOp) -> &'static str {
    match &op.kind {
        DirOpKind::Link { .. } => "link",
        DirOpKind::Unlink => "unlink",
        DirOpKind::Move { .. } => "move",
    }
}

pub fn scope_json(scope: &ActorScope, actors: &sheaf_core::timeline::ActorRegistry) -> Value {
    match scope {
        ActorScope::All => json!("all"),
        ActorScope::Actor(actor) => json!({"actor": actors.name(*actor).unwrap_or("?")}),
        ActorScope::Session(session) => json!({"session": session.0}),
    }
}

pub fn image_json(image: Option<&Resolved>, budget: &mut i64) -> Value {
    let Some(image) = image else {
        return json!(null);
    };
    let include_text = matches!(image.kind, ContentKind::Text | ContentKind::Symlink)
        && image.bytes.len() <= TEXT_INLINE_MAX
        && *budget >= image.bytes.len() as i64
        && std::str::from_utf8(&image.bytes).is_ok();
    let mut obj = json!({
        "kind": content_kind_value(image.kind),
        "size": image.bytes.len(),
        "hash": bytes_hash(&image.bytes),
        "mode": image.mode,
    });
    if include_text {
        *budget -= image.bytes.len() as i64;
        obj["text"] = json!(String::from_utf8_lossy(&image.bytes));
    }
    obj
}

pub fn inline_text(bytes: &[u8]) -> Value {
    if bytes.len() <= TEXT_INLINE_MAX && std::str::from_utf8(bytes).is_ok() {
        json!(String::from_utf8_lossy(bytes))
    } else {
        Value::Null
    }
}

pub fn txn_kind_name(kind: TxnKind) -> &'static str {
    match kind {
        TxnKind::Capture => "capture",
        TxnKind::Undo => "undo",
        TxnKind::Redo => "redo",
        TxnKind::Rewind => "rewind",
        TxnKind::Apply => "apply",
        TxnKind::Compact => "compact",
        TxnKind::Regenesis => "regenesis",
        TxnKind::Import => "import",
    }
}

// ---------------------------------------------------------------------------
// Doctor views
// ---------------------------------------------------------------------------

pub fn problem_json(problem: &VerifyProblem) -> Value {
    let severity = match problem.severity {
        Severity::Error => "error",
        Severity::Warning => "warning",
    };
    let mut obj = json!({"severity": severity});
    match &problem.kind {
        VerifyProblemKind::Scan { reason } => {
            obj["kind"] = json!("scan");
            obj["reason"] = json!(reason);
        }
        VerifyProblemKind::Read { reason } => {
            obj["kind"] = json!("read");
            obj["reason"] = json!(reason);
        }
        VerifyProblemKind::TornTail {
            segment,
            removed_bytes,
        } => {
            obj["kind"] = json!("torn_tail");
            obj["segment"] = json!(segment);
            obj["removed_bytes"] = json!(removed_bytes);
        }
        VerifyProblemKind::SheetIdMismatch { sheet, record_lsn } => {
            obj["kind"] = json!("sheet_id_mismatch");
            obj["sheet"] = json!(sheet);
            obj["record_lsn"] = json!(record_lsn);
        }
        VerifyProblemKind::TxnIdMismatch { txn, record_lsn } => {
            obj["kind"] = json!("txn_id_mismatch");
            obj["txn"] = json!(txn);
            obj["record_lsn"] = json!(record_lsn);
        }
        VerifyProblemKind::DirOpIdMismatch { dirop, record_lsn } => {
            obj["kind"] = json!("dirop_id_mismatch");
            obj["dirop"] = json!(dirop);
            obj["record_lsn"] = json!(record_lsn);
        }
        VerifyProblemKind::CommitWithoutBegin { txn, lsn } => {
            obj["kind"] = json!("commit_without_begin");
            obj["txn"] = json!(txn);
            obj["lsn"] = json!(lsn);
        }
        VerifyProblemKind::BlobMissing { sheet, blob } => {
            obj["kind"] = json!("blob_missing");
            obj["sheet"] = json!(sheet);
            obj["blob"] = json!(hash_hex(blob));
        }
        VerifyProblemKind::BlobCorrupt { sheet, blob, reason } => {
            obj["kind"] = json!("blob_corrupt");
            obj["sheet"] = json!(sheet);
            obj["blob"] = json!(hash_hex(blob));
            obj["reason"] = json!(reason);
        }
        VerifyProblemKind::BlobIo { sheet, blob, reason } => {
            obj["kind"] = json!("blob_io");
            obj["sheet"] = json!(sheet);
            obj["blob"] = json!(hash_hex(blob));
            obj["reason"] = json!(reason);
        }
        VerifyProblemKind::BlobSizeMismatch {
            sheet,
            blob,
            expected,
            actual,
        } => {
            obj["kind"] = json!("blob_size_mismatch");
            obj["sheet"] = json!(sheet);
            obj["blob"] = json!(hash_hex(blob));
            obj["expected"] = json!(expected);
            obj["actual"] = json!(actual);
        }
    }
    obj
}

/// The doctor wire report, identical for the daemon (Store) and the CLI
/// offline mode (ReadOnlyStore): the store's read-only sweep plus the
/// preserved orphan staging archives (§3.9). `orphans` is the archive list
/// from `orphan_archives()`; a failed scan is never hidden — the caller
/// appends [`orphan_archives_problem`] and sets `clean` false.
pub fn doctor_json(root: &Path, report: &VerifyReport, orphans: &[OrphanArchive]) -> Value {
    let mut problems: Vec<Value> = report.problems.iter().map(problem_json).collect();
    for pending in &report.pending_transactions {
        problems.push(json!({
            "severity": "warning",
            "kind": "pending_transaction",
            "txn": pending.txn,
            "begin_lsn": pending.begin_lsn,
            "txn_kind": txn_kind_name(pending.kind),
        }));
    }
    let clean = report.is_clean() && report.pending_transactions.is_empty();
    json!({
        "root": root_json(root),
        "clean": clean,
        "records": report.records,
        "last_lsn": report.last_lsn,
        "next_lsn": report.info.next_lsn,
        "segments": report.info.segments.iter().map(|segment| json!({
            "seq": segment.seq,
            "first_lsn": segment.first_lsn,
            "records": segment.records,
            "last_lsn": segment.last_lsn,
            "valid_bytes": segment.valid_bytes,
            "file_bytes": segment.file_bytes,
        })).collect::<Vec<_>>(),
        "tail": report.info.tail.as_ref().map(|tail| json!({
            "segment_seq": tail.segment_seq,
            "file_bytes": tail.file_bytes,
            "valid_bytes": tail.valid_bytes,
            "removed_bytes": tail.removed_bytes(),
        })),
        "problems": problems,
        "pending_transactions": report.pending_transactions.iter().map(|pending| json!({
            "txn": pending.txn,
            "begin_lsn": pending.begin_lsn,
            "kind": txn_kind_name(pending.kind),
        })).collect::<Vec<_>>(),
        "orphan_archives": orphans.iter().map(|archive| json!({
            "txn": archive.manifest.txn,
            "dir": archive.dir.display().to_string(),
            "entries": archive.manifest.entries.iter().map(|entry| entry.display().to_string()).collect::<Vec<_>>(),
            "archived_at_secs": archive.manifest.archived_at_secs,
        })).collect::<Vec<_>>(),
    })
}

/// The doctor `problems` entry for a failed `orphan_archives()` scan:
/// error severity, never hidden, with `clean` set false by the caller.
pub fn orphan_archives_problem(error: &StagingError) -> Value {
    json!({
        "severity": "error",
        "kind": "orphan_archives",
        "reason": error.to_string(),
    })
}

// ---------------------------------------------------------------------------
// Recover views
// ---------------------------------------------------------------------------

/// Bounded, read-only walk of a staging directory for `recover`.
pub fn walk_staging(
    dir: &Path,
    prefix: &Path,
    depth: usize,
    out: &mut Vec<Value>,
    truncated: &mut bool,
) {
    if out.len() >= MAX_ARTIFACTS || depth > MAX_ARTIFACT_DEPTH {
        *truncated = true;
        return;
    }
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) => {
            out.push(json!({
                "slot": prefix.display().to_string(),
                "kind": "unreadable",
                "reason": err.to_string(),
            }));
            return;
        }
    };
    for entry in entries {
        if out.len() >= MAX_ARTIFACTS {
            *truncated = true;
            return;
        }
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                out.push(json!({
                    "slot": prefix.display().to_string(),
                    "kind": "unreadable",
                    "reason": err.to_string(),
                }));
                continue;
            }
        };
        let path = entry.path();
        let rel = prefix.join(entry.file_name());
        let meta = match std::fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(err) => {
                out.push(json!({
                    "slot": rel.display().to_string(),
                    "kind": "unreadable",
                    "reason": err.to_string(),
                }));
                continue;
            }
        };
        if meta.file_type().is_symlink() {
            match std::fs::read_link(&path) {
                Ok(target) => out.push(json!({
                    "slot": rel.display().to_string(),
                    "kind": "symlink",
                    "target": target.display().to_string(),
                })),
                Err(err) => out.push(json!({
                    "slot": rel.display().to_string(),
                    "kind": "unreadable",
                    "reason": err.to_string(),
                })),
            }
        } else if meta.is_dir() {
            out.push(json!({
                "slot": rel.display().to_string(),
                "kind": "dir",
            }));
            walk_staging(&path, &rel, depth + 1, out, truncated);
        } else if meta.is_file() {
            let mut obj = json!({
                "slot": rel.display().to_string(),
                "kind": "file",
                "size": meta.len(),
            });
            if meta.len() <= MAX_ARTIFACT_INLINE {
                match std::fs::read(&path) {
                    Ok(bytes) => {
                        obj["hash"] = json!(bytes_hash(&bytes));
                        let text = inline_text(&bytes);
                        if !text.is_null() {
                            obj["text"] = text;
                        }
                    }
                    Err(err) => {
                        obj["kind"] = json!("unreadable");
                        obj["reason"] = json!(err.to_string());
                    }
                }
            }
            out.push(obj);
        } else {
            out.push(json!({
                "slot": rel.display().to_string(),
                "kind": "other",
            }));
        }
    }
}