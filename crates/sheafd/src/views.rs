//! Shared JSON view serializers for the protocol reports.
//!
//! The daemon (`crate::methods`) and the CLI offline read-only mode
//! (`sheaf-cli/src/offline.rs`) serve the same wire schemas: one copy of
//! each view helper lives here so both callers emit identical field names
//! and values. Existing fields are preserved for consumers (report.rs,
//! sheaf-mcp, tests); only additions are made.

use std::path::Path;

use serde_json::{json, Value};

use sheaf_core::blob::{hash_bytes, hash_hex, BlobSource};
use sheaf_core::chapter::ActorScope;
use sheaf_core::content::Resolved;
use sheaf_core::dirop::{DirOp, DirOpKind, RelPath};
use sheaf_core::ids::{FileId, Lsn};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetPayload};
use sheaf_core::timeline::{Timeline, TimelineError};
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

/// Single contiguous before->after line edit inside a unified [`DiffHunk`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HunkEdit {
    pub before_range: (usize, usize),
    pub after_range: (usize, usize),
    pub before_lines: Vec<String>,
    pub after_lines: Vec<String>,
}

/// One unified diff hunk (`ctx = 3`) with a deterministic id and structural edits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffHunk {
    pub id: String,
    pub index: usize,
    pub before_start_line: usize,
    pub before_line_count: usize,
    pub after_start_line: usize,
    pub after_line_count: usize,
    pub before_line_range: (usize, usize),
    pub after_line_range: (usize, usize),
    pub edits: Vec<HunkEdit>,
    pub header: String,
    pub diff: String,
}

const DIFF_CONTEXT_LINES: usize = 3;

struct GroupedHunkWindow {
    raw_range: (usize, usize),
    before_range: (usize, usize),
    after_range: (usize, usize),
    before_start_line: usize,
    before_line_count: usize,
    after_start_line: usize,
    after_line_count: usize,
    header: String,
}

fn collect_raw_hunks(before_text: &str, after_text: &str) -> Vec<(usize, usize, usize, usize)> {
    let input = imara_diff::InternedInput::new(before_text, after_text);
    let diff = imara_diff::Diff::compute(imara_diff::Algorithm::Histogram, &input);
    diff.hunks()
        .map(|h| {
            (
                h.before.start as usize,
                h.before.end as usize,
                h.after.start as usize,
                h.after.end as usize,
            )
        })
        .collect()
}

fn group_hunk_windows(
    raw_hunks: &[(usize, usize, usize, usize)],
    before_len: usize,
    after_len: usize,
) -> Vec<GroupedHunkWindow> {
    let mut windows = Vec::new();
    let mut idx = 0;
    while idx < raw_hunks.len() {
        let mut group_end = idx;
        while group_end + 1 < raw_hunks.len() {
            let cur_b_end = raw_hunks[group_end].1;
            let next_b_start = raw_hunks[group_end + 1].0;
            if cur_b_end + 2 * DIFF_CONTEXT_LINES >= next_b_start {
                group_end += 1;
            } else {
                break;
            }
        }
        let first = raw_hunks[idx];
        let last = raw_hunks[group_end];
        let b_start = first.0.saturating_sub(DIFF_CONTEXT_LINES);
        let a_start = first.2.saturating_sub(DIFF_CONTEXT_LINES);
        let b_end = (last.1 + DIFF_CONTEXT_LINES).min(before_len);
        let a_end = (last.3 + DIFF_CONTEXT_LINES).min(after_len);
        let b_count = b_end - b_start;
        let a_count = a_end - a_start;
        let b_disp = if b_count == 0 { b_start } else { b_start + 1 };
        let a_disp = if a_count == 0 { a_start } else { a_start + 1 };
        let header = format!("@@ -{b_disp},{b_count} +{a_disp},{a_count} @@");
        windows.push(GroupedHunkWindow {
            raw_range: (idx, group_end + 1),
            before_range: (b_start, b_end),
            after_range: (a_start, a_end),
            before_start_line: b_disp,
            before_line_count: b_count,
            after_start_line: a_disp,
            after_line_count: a_count,
            header,
        });
        idx = group_end + 1;
    }
    windows
}

fn format_grouped_hunk_body(
    window: &GroupedHunkWindow,
    raw_hunks: &[(usize, usize, usize, usize)],
    before_lines: &[&str],
    after_lines: &[&str],
) -> String {
    let mut out = String::new();
    out.push_str(&window.header);
    out.push('\n');
    let mut b_cur = window.before_range.0;
    for &(hb_start, hb_end, ha_start, ha_end) in &raw_hunks[window.raw_range.0..window.raw_range.1]
    {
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
    while b_cur < window.before_range.1 {
        push_diff_line(&mut out, ' ', before_lines[b_cur]);
        b_cur += 1;
    }
    out
}

/// Extract unified diff hunks (`ctx = 3`) between `base_text` and `view_text`.
pub fn extract_text_hunks(path: &str, base_text: &str, view_text: &str) -> Vec<DiffHunk> {
    if base_text == view_text {
        return Vec::new();
    }
    let raw_hunks = collect_raw_hunks(base_text, view_text);
    if raw_hunks.is_empty() {
        return Vec::new();
    }
    let before_lines: Vec<&str> = base_text.split_inclusive('\n').collect();
    let after_lines: Vec<&str> = view_text.split_inclusive('\n').collect();
    let windows = group_hunk_windows(&raw_hunks, before_lines.len(), after_lines.len());
    windows
        .into_iter()
        .enumerate()
        .map(|(index, window)| {
            let diff = format_grouped_hunk_body(&window, &raw_hunks, &before_lines, &after_lines);
            let id_payload = format!("{path}\0{index}\0{diff}");
            let digest = hash_hex(&hash_bytes(id_payload.as_bytes()));
            let id = format!("{path}#h{index}:{}", &digest[..8]);
            let edits = raw_hunks[window.raw_range.0..window.raw_range.1]
                .iter()
                .map(|&(hb_s, hb_e, ha_s, ha_e)| HunkEdit {
                    before_range: (hb_s, hb_e),
                    after_range: (ha_s, ha_e),
                    before_lines: before_lines[hb_s..hb_e]
                        .iter()
                        .map(|s| (*s).to_owned())
                        .collect(),
                    after_lines: after_lines[ha_s..ha_e]
                        .iter()
                        .map(|s| (*s).to_owned())
                        .collect(),
                })
                .collect();
            DiffHunk {
                id,
                index,
                before_start_line: window.before_start_line,
                before_line_count: window.before_line_count,
                after_start_line: window.after_start_line,
                after_line_count: window.after_line_count,
                before_line_range: window.before_range,
                after_line_range: window.after_range,
                edits,
                header: window.header,
                diff,
            }
        })
        .collect()
}

fn contains_contiguous_lines(haystack: &[&str], needle: &[String]) -> bool {
    if needle.is_empty() {
        return true;
    }
    if needle.len() > haystack.len() {
        return false;
    }
    haystack
        .windows(needle.len())
        .any(|win| win.iter().zip(needle.iter()).all(|(a, b)| *a == b.as_str()))
}

fn edit_already_in_main(
    edit: &HunkEdit,
    bm_hunks: &[(usize, usize, usize, usize)],
    base_len: usize,
    main_lines: &[&str],
) -> bool {
    let (hb_s, hb_e) = edit.before_range;
    if hb_s < hb_e {
        // Every base line deleted/replaced by the hunk must lie inside base->main changed regions.
        let mut overlapping = Vec::new();
        let mut uncovered_from = hb_s;
        for &(mb_s, mb_e, ma_s, ma_e) in bm_hunks {
            if mb_e <= hb_s {
                continue;
            }
            if mb_s >= hb_e {
                break;
            }
            if mb_s > uncovered_from {
                return false;
            }
            uncovered_from = uncovered_from.max(mb_e);
            overlapping.push((ma_s, ma_e));
        }
        if uncovered_from < hb_e || overlapping.is_empty() {
            return false;
        }
        let m_s = overlapping.first().map(|&(s, _)| s).unwrap_or(0);
        let m_e = overlapping.last().map(|&(_, e)| e).unwrap_or(0);
        let main_slice = &main_lines[m_s..m_e.min(main_lines.len())];
        if edit.after_lines.is_empty() {
            // Pure deletion: integrated only if main also pure-deleted without replacing.
            main_slice.is_empty()
        } else {
            contains_contiguous_lines(main_slice, &edit.after_lines)
        }
    } else {
        // Pure insertion at base anchor `hb_s`.
        let pos = hb_s.min(base_len);
        for &(mb_s, mb_e, ma_s, ma_e) in bm_hunks {
            let matches_anchor = if mb_s == mb_e {
                mb_s == pos
            } else {
                pos >= mb_s && pos <= mb_e
            };
            if matches_anchor {
                let main_slice = &main_lines[ma_s..ma_e.min(main_lines.len())];
                if contains_contiguous_lines(main_slice, &edit.after_lines) {
                    return true;
                }
            }
        }
        false
    }
}

/// Filter `hunks` (computed from `base_text -> view_text`) down to those whose
/// edits are not yet integrated into `main_text`, without treating concurrent
/// `main` additions as View deletions.
pub fn filter_unapplied_hunks(
    hunks: Vec<DiffHunk>,
    base_text: &str,
    main_text: &str,
) -> Vec<DiffHunk> {
    if hunks.is_empty() || base_text == main_text {
        return hunks;
    }
    let bm_hunks = collect_raw_hunks(base_text, main_text);
    if bm_hunks.is_empty() {
        return hunks;
    }
    let base_len = base_text.split_inclusive('\n').count();
    let main_lines: Vec<&str> = main_text.split_inclusive('\n').collect();
    hunks
        .into_iter()
        .filter(|hunk| {
            !hunk.edits.is_empty()
                && !hunk
                    .edits
                    .iter()
                    .all(|edit| edit_already_in_main(edit, &bm_hunks, base_len, &main_lines))
        })
        .collect()
}

/// Materialize `base_text` with only the edits from `selected_indices` applied.
pub fn apply_selected_hunks(
    base_text: &str,
    hunks: &[DiffHunk],
    selected_indices: &[usize],
) -> Result<String, String> {
    if selected_indices.is_empty() {
        return Err("at least one hunk must be selected".to_owned());
    }
    let mut indices = selected_indices.to_vec();
    indices.sort_unstable();
    indices.dedup();
    for &idx in &indices {
        if idx >= hunks.len() {
            return Err(format!("hunk index {idx} is out of range (count {})", hunks.len()));
        }
    }

    let before_lines: Vec<&str> = base_text.split_inclusive('\n').collect();
    let mut out = String::with_capacity(base_text.len());
    let mut cursor = 0usize;
    for idx in indices {
        let hunk = &hunks[idx];
        for edit in &hunk.edits {
            let (hb_s, hb_e) = edit.before_range;
            if hb_s < cursor {
                return Err(format!("selected hunk index {idx} overlaps earlier edit"));
            }
            if hb_e > before_lines.len() {
                return Err(format!("hunk index {idx} range exceeds base line count"));
            }
            for &line in &before_lines[cursor..hb_s] {
                out.push_str(line);
            }
            for line in &edit.after_lines {
                out.push_str(line);
            }
            cursor = hb_e;
        }
    }
    for &line in &before_lines[cursor..] {
        out.push_str(line);
    }
    Ok(out)
}

/// Why a unified diff is absent for one file.
enum UnifiedDiffState {
    /// No diff applies: identical projections, binary content, or no
    /// textual change.
    NotApplicable,
    /// A diff existed but exceeded the remaining unified budget.
    BudgetExhausted,
    /// The rendered unified diff.
    Produced(String),
}

/// Computes a unified diff (3 lines of context) for UTF-8 text projections,
/// distinguishing budget exhaustion from not-applicable so range `diff`
/// entries can report per-file omissions explicitly.
fn unified_diff_state(
    path: &str,
    before: Option<&Resolved>,
    after: Option<&Resolved>,
    budget: &mut i64,
) -> UnifiedDiffState {
    if before == after {
        return UnifiedDiffState::NotApplicable;
    }
    let before_text = match before {
        None => "",
        Some(img) if matches!(img.kind, ContentKind::Text | ContentKind::Symlink) => {
            match std::str::from_utf8(&img.bytes) {
                Ok(text) => text,
                Err(_) => return UnifiedDiffState::NotApplicable,
            }
        }
        Some(_) => return UnifiedDiffState::NotApplicable,
    };
    let after_text = match after {
        None => "",
        Some(img) if matches!(img.kind, ContentKind::Text | ContentKind::Symlink) => {
            match std::str::from_utf8(&img.bytes) {
                Ok(text) => text,
                Err(_) => return UnifiedDiffState::NotApplicable,
            }
        }
        Some(_) => return UnifiedDiffState::NotApplicable,
    };
    if before_text == after_text {
        return UnifiedDiffState::NotApplicable;
    }
    if *budget <= 0 || before_text.len().abs_diff(after_text.len()) > *budget as usize {
        return UnifiedDiffState::BudgetExhausted;
    }

    let raw_hunks = collect_raw_hunks(before_text, after_text);
    if raw_hunks.is_empty() {
        return UnifiedDiffState::NotApplicable;
    }
    let before_lines: Vec<&str> = before_text.split_inclusive('\n').collect();
    let after_lines: Vec<&str> = after_text.split_inclusive('\n').collect();
    let windows = group_hunk_windows(&raw_hunks, before_lines.len(), after_lines.len());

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
    for window in &windows {
        out.push_str(&format_grouped_hunk_body(
            window,
            &raw_hunks,
            &before_lines,
            &after_lines,
        ));
    }

    if out.len() as i64 > *budget {
        return UnifiedDiffState::BudgetExhausted;
    }
    *budget -= out.len() as i64;
    UnifiedDiffState::Produced(out)
}

/// Computes a unified diff (3 lines of context) for UTF-8 text projections.
/// Returns `None` if identical, binary, or exceeding `budget`.
pub fn unified_diff(
    path: &str,
    before: Option<&Resolved>,
    after: Option<&Resolved>,
    budget: &mut i64,
) -> Option<String> {
    match unified_diff_state(path, before, after, budget) {
        UnifiedDiffState::Produced(out) => Some(out),
        UnifiedDiffState::NotApplicable | UnifiedDiffState::BudgetExhausted => None,
    }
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
    image_json_state(image, budget).0
}

/// Why a projection side carries no inline `text`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InlineTextState {
    /// No projection at this side (`null` image).
    Absent,
    /// The text was inlined.
    Inlined,
    /// Non-textual (binary) or invalid UTF-8 content: never inlined.
    NotTextual,
    /// Textual but larger than [`TEXT_INLINE_MAX`].
    OverInlineLimit,
    /// Textual and inlineable but the cumulative text budget ran out.
    BudgetExhausted,
}

/// Serializes one projection side and reports why a requested inline text
/// may be missing, so budget exhaustion, per-side bounds, non-textual
/// content, and absent sides stay distinguishable from each other.
fn image_json_state(
    image: Option<&Resolved>,
    budget: &mut i64,
) -> (Value, InlineTextState) {
    let Some(image) = image else {
        return (json!(null), InlineTextState::Absent);
    };
    let mut obj = json!({
        "kind": content_kind_value(image.kind),
        "size": image.bytes.len(),
        "hash": bytes_hash(&image.bytes),
        "mode": image.mode,
    });
    if !matches!(image.kind, ContentKind::Text | ContentKind::Symlink)
        || std::str::from_utf8(&image.bytes).is_err()
    {
        return (obj, InlineTextState::NotTextual);
    }
    if image.bytes.len() > TEXT_INLINE_MAX {
        return (obj, InlineTextState::OverInlineLimit);
    }
    if *budget < image.bytes.len() as i64 {
        return (obj, InlineTextState::BudgetExhausted);
    }
    *budget -= image.bytes.len() as i64;
    obj["text"] = json!(String::from_utf8_lossy(&image.bytes));
    (obj, InlineTextState::Inlined)
}

// ---------------------------------------------------------------------------
// Range `diff` (daemon `diff` and offline CLI `diff` share one implementation)
// ---------------------------------------------------------------------------

/// Hard bound on range `diff` files per response.
pub const MAX_DIFF_FILES: usize = 2_000;
/// Total inline projection text across one range `diff` response.
pub const MAX_DIFF_TEXT_BYTES: i64 = 256 * 1024;
/// Total unified diff bytes across one range `diff` response.
pub const MAX_DIFF_UNIFIED_BYTES: i64 = 512 * 1024;
/// Cap on cumulative serialized `files[]` bytes in a range `diff` response.
pub const MAX_DIFF_TOTAL_BYTES: usize = 768 * 1024;
/// Maximum omitted changed paths listed when a range `diff` truncates.
pub const MAX_OMITTED_DIFF_PATHS: usize = 200;

/// Cumulative budgets for one range `diff` response, shared by the daemon
/// and the offline CLI so both serve identical truncation behavior.
struct DiffBudgets {
    text: i64,
    unified: i64,
    files_left: usize,
    /// Remaining cumulative serialized `files[]` bytes (JSON escaping
    /// included).
    total_left: usize,
}

impl DiffBudgets {
    /// Budgets for one response; `include_content` also gates inline
    /// projection text.
    fn new(include_content: bool) -> Self {
        Self {
            text: if include_content {
                MAX_DIFF_TEXT_BYTES
            } else {
                0
            },
            unified: MAX_DIFF_UNIFIED_BYTES,
            files_left: MAX_DIFF_FILES,
            total_left: MAX_DIFF_TOTAL_BYTES,
        }
    }

    /// Builds one per-file entry within the remaining budgets. Returns
    /// `None` — with every budget left untouched — when the entry cannot
    /// fit: the file cap is reached, or the entry's prospective serialized
    /// size (JSON escaping included) would push the response past
    /// [`MAX_DIFF_TOTAL_BYTES`]. Callers report rejected entries as
    /// omitted paths.
    fn build_entry(
        &mut self,
        path: Option<&str>,
        file_id: FileId,
        changed: bool,
        before: Option<&Resolved>,
        after: Option<&Resolved>,
        include_content: bool,
    ) -> Option<Value> {
        if self.files_left == 0 || self.total_left == 0 {
            return None;
        }
        let (text_start, unified_start) = (self.text, self.unified);
        let entry = self.build_entry_inner(path, file_id, changed, before, after, include_content);
        // Count escaped JSON bytes without allocating a second copy.
        let separator = usize::from(self.files_left < MAX_DIFF_FILES);
        let mut size = JsonSize(separator);
        serde_json::to_writer(&mut size, &entry).expect("serializing JSON to a counter cannot fail");
        if size.0 > self.total_left {
            self.text = text_start;
            self.unified = unified_start;
            return None;
        }
        self.total_left -= size.0;
        self.files_left -= 1;
        Some(entry)
    }

    fn build_entry_inner(
        &mut self,
        path: Option<&str>,
        file_id: FileId,
        changed: bool,
        before: Option<&Resolved>,
        after: Option<&Resolved>,
        include_content: bool,
    ) -> Value {
        let mut text_omitted = serde_json::Map::new();
        let before_json = self.image_side(before, "before", &mut text_omitted, include_content);
        let after_json = self.image_side(after, "after", &mut text_omitted, include_content);
        let (unified, diff_omitted) = if changed {
            let display_path = path.unwrap_or("<unlinked>");
            match unified_diff_state(display_path, before, after, &mut self.unified) {
                UnifiedDiffState::Produced(diff) => (json!(diff), false),
                UnifiedDiffState::NotApplicable => (Value::Null, false),
                UnifiedDiffState::BudgetExhausted => (Value::Null, true),
            }
        } else {
            (Value::Null, false)
        };
        let mut entry = json!({
            "path": path.map(|p| json!(p)).unwrap_or(Value::Null),
            "file_id": file_id,
            "changed": changed,
            "before": before_json,
            "after": after_json,
            "unified_diff": unified,
        });
        if !text_omitted.is_empty() {
            entry["text_omitted"] = Value::Object(text_omitted);
        }
        if diff_omitted {
            entry["diff_omitted"] = json!(true);
        }
        entry
    }

    /// One projection side: `null` unless inline content was requested,
    /// with the reason for a missing text reported into `text_omitted`.
    fn image_side(
        &mut self,
        image: Option<&Resolved>,
        side: &'static str,
        text_omitted: &mut serde_json::Map<String, Value>,
        include_content: bool,
    ) -> Value {
        if !include_content {
            return Value::Null;
        }
        let (value, state) = image_json_state(image, &mut self.text);
        match state {
            InlineTextState::BudgetExhausted => {
                text_omitted.insert(side.to_owned(), json!("budget"));
            }
            InlineTextState::OverInlineLimit => {
                text_omitted.insert(side.to_owned(), json!("inline_limit"));
            }
            InlineTextState::Absent | InlineTextState::Inlined | InlineTextState::NotTextual => {}
        }
        value
    }
}

struct JsonSize(usize);

impl std::io::Write for JsonSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Where a range `diff` file resolution failed, so each transport can map
/// the phase to its own error shape without losing the distinction.
#[derive(Debug)]
pub enum RangeDiffError {
    /// Historical mask state unavailable — including
    /// `TimelineError::ExpiredReference` for references removed by
    /// retention (§3.8.4).
    History(TimelineError),
    /// Content projection failed.
    Projection(TimelineError),
}

/// Shared range response for the daemon and offline CLI. Editor snapshot
/// requests use equal endpoints with a path, unless explicitly overridden.
pub fn range_diff(
    timeline: &Timeline,
    blobs: &dyn BlobSource,
    from: Lsn,
    to: Lsn,
    filter: Option<&RelPath>,
    include_unchanged: Option<bool>,
    include_content: bool,
) -> Result<Value, RangeDiffError> {
    let point = from == to;
    let include_unchanged = include_unchanged.unwrap_or(point && filter.is_some());
    let from_paths = timeline.path_state_at(0, from).map_err(RangeDiffError::History)?;
    let to_paths = if point {
        None
    } else {
        Some(timeline.path_state_at(0, to).map_err(RangeDiffError::History)?)
    };
    let to_paths = to_paths.as_ref().unwrap_or(&from_paths);
    let mut budgets = DiffBudgets::new(include_content);
    let mut files = Vec::new();
    let mut omitted_paths = Vec::new();
    let mut omitted_count = 0usize;
    let mut truncated = false;
    for file in timeline.file_ids() {
        let from_path = from_paths.path_of(file);
        let to_path = to_paths.path_of(file);
        if from_path.is_none() && to_path.is_none() {
            continue;
        }
        if let Some(prefix) = filter {
            if !from_path.is_some_and(|p| p.starts_with(prefix))
                && !to_path.is_some_and(|p| p.starts_with(prefix))
            {
                continue;
            }
        }
        let mask = |lsn| timeline.mask_at(0, file, lsn).map_err(RangeDiffError::History);
        let from_mask = from_path.map(|_| mask(from)).transpose()?;
        let to_mask = if point { None } else { to_path.map(|_| mask(to)).transpose()? };
        let to_mask = if point { from_mask.as_ref() } else { to_mask.as_ref() };
        let same_mask = from_mask.as_ref() == to_mask;
        if !include_unchanged && from_path == to_path && same_mask {
            continue;
        }
        let before = range_diff_project(timeline, blobs, file, from_mask.as_ref())?;
        let after = if same_mask { None } else { range_diff_project(timeline, blobs, file, to_mask)? };
        let after = if same_mask { before.as_ref() } else { after.as_ref() };
        let changed = from_path != to_path || before.as_ref() != after;
        if (before.is_none() && after.is_none()) || (!changed && !include_unchanged) {
            continue;
        }
        let path = to_path.or(from_path).map(RelPath::as_str);
        if let Some(entry) = budgets.build_entry(path, file, changed, before.as_ref(), after, include_content) {
            truncated |= entry.get("text_omitted").is_some() || entry.get("diff_omitted").is_some();
            files.push(entry);
        } else {
            omitted_count += 1;
            if omitted_paths.len() < MAX_OMITTED_DIFF_PATHS {
                omitted_paths.push(path);
            }
        }
    }
    let mut out = json!({"from": from, "to": to, "truncated": truncated || omitted_count != 0});
    out["files"] = Value::Array(files);
    if omitted_count != 0 {
        out["omitted_count"] = json!(omitted_count);
        out["omitted_paths"] = json!(omitted_paths);
    }
    Ok(out)
}

/// The projection of `file` at `lsn` (empty mask -> absent).
fn range_diff_project(
    timeline: &Timeline,
    blobs: &dyn BlobSource,
    file: FileId,
    mask: Option<&Mask>,
) -> Result<Option<Resolved>, RangeDiffError> {
    let Some(mask) = mask.filter(|m| !m.is_empty()) else {
        return Ok(None);
    };
    timeline
        .resolve_mask(file, mask, blobs)
        .map(Some)
        .map_err(RangeDiffError::Projection)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_and_apply_selected_hunks_isolates_distant_changes() {
        let base = "L0\nL1\nL2\nL3\nL4\nL5\nL6\nL7\nL8\nL9\nL10\nL11\n";
        let view = "L0_view\nL1\nL2\nL3\nL4\nL5\nL6\nL7\nL8\nL9\nL10\nL11_view\n";

        let hunks = extract_text_hunks("src/lib.rs", base, view);
        assert_eq!(hunks.len(), 2);
        assert!(hunks[0].id.starts_with("src/lib.rs#h0:"));
        assert!(hunks[1].id.starts_with("src/lib.rs#h1:"));
        assert_ne!(hunks[0].id, hunks[1].id);

        let only_first = apply_selected_hunks(base, &hunks, &[0]).expect("apply hunk 0");
        assert_eq!(
            only_first,
            "L0_view\nL1\nL2\nL3\nL4\nL5\nL6\nL7\nL8\nL9\nL10\nL11\n"
        );

        let only_second = apply_selected_hunks(base, &hunks, &[1]).expect("apply hunk 1");
        assert_eq!(
            only_second,
            "L0\nL1\nL2\nL3\nL4\nL5\nL6\nL7\nL8\nL9\nL10\nL11_view\n"
        );

        let both = apply_selected_hunks(base, &hunks, &[1, 0]).expect("apply both");
        assert_eq!(both, view);
    }

    #[test]
    fn filter_unapplied_hunks_drops_applied_and_ignores_concurrent_main_additions() {
        let base = "A\nB\nC\nD\nE\nF\nG\nH\nI\nJ\nK\n";
        let view = "A_view\nB\nC\nD\nE\nF\nG\nH\nI\nJ\nK_view\n";
        let main = "A_view\nB\nC\nD\nE\nF\nHUMAN_ADD\nG\nH\nI\nJ\nK\n";

        let all_hunks = extract_text_hunks("f.txt", base, view);
        assert_eq!(all_hunks.len(), 2);
        let remaining = filter_unapplied_hunks(all_hunks.clone(), base, main);
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, all_hunks[1].id);
    }

    #[test]
    fn filter_unapplied_hunks_handles_pure_insertion_and_deletion() {
        let base = "1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n";
        let view = "1\nADDED\n2\n3\n4\n5\n6\n7\n8\n10\n";
        let hunks = extract_text_hunks("f.txt", base, view);
        assert_eq!(hunks.len(), 2);

        let main_took_insert = "1\nADDED\n2\n3\n4\n5\n6\n7\n8\n9\n10\n";
        let rem1 = filter_unapplied_hunks(hunks.clone(), base, main_took_insert);
        assert_eq!(rem1.len(), 1);
        assert_eq!(rem1[0].id, hunks[1].id);

        let main_took_del = "1\n2\n3\n4\n5\n6\n7\n8\n10\n";
        let rem2 = filter_unapplied_hunks(hunks.clone(), base, main_took_del);
        assert_eq!(rem2.len(), 1);
        assert_eq!(rem2[0].id, hunks[0].id);

        let main_replaced = "1\n2\n3\n4\n5\n6\n7\n8\n9_human\n10\n";
        let rem3 = filter_unapplied_hunks(hunks.clone(), base, main_replaced);
        assert_eq!(rem3.len(), 2);
    }

    #[test]
    fn apply_selected_hunks_preserves_missing_trailing_newline() {
        let base = "a\nb\nc\nd\ne\nf\ng\nh\ni";
        let view = "a_v\nb\nc\nd\ne\nf\ng\nh\ni";
        let hunks = extract_text_hunks("x.txt", base, view);
        assert_eq!(hunks.len(), 1);
        let applied = apply_selected_hunks(base, &hunks, &[0]).expect("apply");
        assert_eq!(applied, view);
    }
}