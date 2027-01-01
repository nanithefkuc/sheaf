//! Time-travel full-text search (`sheaf grep`, design §5.3).
//!
//! Architecture:
//! * Derived, WAL-rebuildable line-delta trigram index backed by Roaring
//!   Bitmaps (`live` per View, `ever` across all historical live projections,
//!   and `inserted` per Sheet).
//! * Persisted optionally at `.sheaf/derived/index/trigrams.idx`, keyed by
//!   `(generation_id, indexed_lsn)` so it is safely invalidated on generation
//!   switches (repair/purge) and incrementally updated or scanned on lag.
//! * Phase 1 (recall): extracts required intra-line case-folded trigrams from
//!   the regex AST (or literal string) and intersects Roaring bitmaps to get
//!   candidate FileIds. Lagging/dirty files or trigram-free queries fall back
//!   to scanning, guaranteeing zero false negatives.
//! * Phase 2 (exact verification): projects candidate files, runs `regex`,
//!   excludes conflict-Sheet lines unless `--include-conflicts`, and annotates
//!   matches as `[LIVE]`, `[UNDONE · ch:"…" · s_<id>]`,
//!   `[OVERWRITTEN · deleted by s_<id>]`, or `[VIEW: <v> · s_<id>]`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use regex::RegexBuilder;
use regex_syntax::hir::{Hir, HirKind, Literal};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sheaf_core::blob::{BlobHash, BlobSource, hash_bytes};
use sheaf_core::dirop::{DirOpKind, RelPath};
use sheaf_core::ids::{FileId, Lsn, SheetId, ViewId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, SheetFlags, SheetPayload};
use sheaf_core::timeline::Timeline;
use sheaf_store::record::Record;
use sheaf_store::wal::WalRecord;

use crate::error::root_json;
use crate::refs;

/// Default maximum grep matches returned per query.
pub const DEFAULT_GREP_LIMIT: usize = 200;
/// Hard ceiling on grep matches returned per query.
pub const MAX_GREP_LIMIT: usize = 5_000;

/// Query options for `sheaf grep`.
#[derive(Clone, Debug, Default)]
pub struct GrepQuery {
    pub pattern: String,
    pub fixed_strings: bool,
    pub ignore_case: bool,
    pub undone: bool,
    pub history: bool,
    pub chapter: Option<String>,
    pub actor: Option<String>,
    pub all_views: bool,
    pub include_conflicts: bool,
    pub since: Option<Value>,
    pub path: Option<String>,
    pub limit: Option<usize>,
}

/// One annotated grep match.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrepMatch {
    pub file_id: FileId,
    pub path: Option<String>,
    pub line: usize,
    pub column: usize,
    pub text: String,
    pub status: String,
    pub annotation: String,
    pub view: ViewId,
    pub sheet: Option<SheetId>,
    pub chapter: Option<String>,
    pub actor: Option<String>,
    pub deleted_by: Option<SheetId>,
    pub lsn: Option<Lsn>,
}

/// Persistent / in-memory trigram index (derived state, I4).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TrigramIndex {
    pub generation_id: u64,
    pub indexed_lsn: Lsn,
    /// Per-View live postings: trigram -> FileIds.
    pub live: BTreeMap<ViewId, BTreeMap<u32, RoaringBitmap>>,
    /// Per-(View, FileId) set of currently indexed live trigrams for fast delta updates.
    live_file_trigrams: BTreeMap<(ViewId, FileId), Vec<u32>>,
    /// Monotonic historical postings: trigram -> FileIds that ever contained it.
    pub ever: BTreeMap<u32, RoaringBitmap>,
    /// Inserted-text postings: trigram -> FileIds where any Sheet inserted it.
    pub inserted: BTreeMap<u32, RoaringBitmap>,
}

impl TrigramIndex {
    /// Creates an empty index bound to `generation_id`.
    pub fn new(generation_id: u64) -> Self {
        TrigramIndex {
            generation_id,
            ..Self::default()
        }
    }

    /// Loads a persisted index if it exists, decodes cleanly, and matches `generation_id`.
    pub fn load(path: &Path, generation_id: u64) -> Option<Self> {
        let bytes = std::fs::read(path).ok()?;
        let index: TrigramIndex = postcard::from_bytes(&bytes).ok()?;
        if index.generation_id != generation_id {
            return None;
        }
        Some(index)
    }

    /// Persists the index atomically to `.sheaf/derived/index/trigrams.idx`.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let bytes = postcard::to_allocvec(self)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        let tmp = path.with_extension("idx.tmp");
        std::fs::write(&tmp, &bytes)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    /// Prunes live postings for a dropped View so historical Views don't
    /// accumulate unbounded trigram maps in memory. Historical `ever` and
    /// `inserted` postings remain intact for `grep --history`.
    pub fn drop_view(&mut self, view: ViewId) {
        if view == 0 {
            return;
        }
        self.live.remove(&view);
        self.live_file_trigrams.retain(|&(v, _), _| v != view);
    }

    /// Builds or incrementally refreshes the index up to `timeline.last_lsn()`.
    ///
    /// When `indexed_lsn > 0`, only WAL records newer than `indexed_lsn` are
    /// inspected to re-index changed `(view, file)` pairs (falling back to a
    /// full rebuild on generation mismatch, compaction, or re-genesis).
    pub fn sync(
        &mut self,
        generation_id: u64,
        timeline: &Timeline,
        records: &[WalRecord],
        blobs: &dyn BlobSource,
    ) {
        let target_lsn = timeline.last_lsn();
        if self.generation_id != generation_id || self.indexed_lsn > target_lsn {
            *self = TrigramIndex::new(generation_id);
        }
        if self.indexed_lsn == target_lsn
            && (self.indexed_lsn > 0 || timeline.file_ids().next().is_none())
        {
            return;
        }

        let can_incremental = self.indexed_lsn > 0
            && records.last().is_some_and(|r| r.lsn >= target_lsn);
        if can_incremental {
            let start = records.partition_point(|r| r.lsn <= self.indexed_lsn);
            let mut full_rebuild = false;
            let mut dirty_pairs: BTreeSet<(ViewId, FileId)> = BTreeSet::new();
            let mut dropped_views: BTreeSet<ViewId> = BTreeSet::new();
            let mut new_sheets: Vec<&sheaf_core::sheet::Sheet> = Vec::new();
            for entry in &records[start..] {
                match &entry.record {
                    Record::Compact { .. } | Record::Regenesis { .. } => {
                        full_rebuild = true;
                        break;
                    }
                    Record::Sheet(sheet) => {
                        new_sheets.push(sheet);
                        dirty_pairs.insert((0, sheet.file_id));
                    }
                    Record::MaskTransition { view, file, .. } => {
                        dirty_pairs.insert((*view, *file));
                    }
                    Record::ViewSpawn { view, .. } => {
                        dropped_views.remove(view);
                        for file in timeline.file_ids() {
                            dirty_pairs.insert((*view, file));
                        }
                    }
                    Record::ViewDrop { view, .. } => {
                        dropped_views.insert(*view);
                    }
                    _ => {}
                }
            }
            if !full_rebuild {
                for view in &dropped_views {
                    self.drop_view(*view);
                }
                for sheet in new_sheets {
                    self.index_sheet_inserted(sheet.file_id, sheet, blobs);
                }
                let active_views: BTreeSet<ViewId> = timeline.view_ids().collect();
                for (view, file) in dirty_pairs {
                    if dropped_views.contains(&view) || !active_views.contains(&view) {
                        continue;
                    }
                    self.reindex_live_pair(timeline, view, file, blobs);
                }
                self.indexed_lsn = target_lsn;
                return;
            }
            *self = TrigramIndex::new(generation_id);
        }

        self.sync_full(generation_id, timeline, blobs);
    }

    fn sync_full(&mut self, generation_id: u64, timeline: &Timeline, blobs: &dyn BlobSource) {
        self.generation_id = generation_id;
        let views: Vec<ViewId> = timeline.view_ids().collect();
        let files: Vec<FileId> = timeline.file_ids().collect();

        for &view in &views {
            for &file in &files {
                let Some(dag) = timeline.file_dag(file) else {
                    continue;
                };
                if view == 0 {
                    for sheet in dag.iter() {
                        if sheet.id > self.indexed_lsn {
                            self.index_sheet_inserted(file, sheet, blobs);
                        }
                    }
                }
                self.reindex_live_pair(timeline, view, file, blobs);
            }
        }
        self.indexed_lsn = timeline.last_lsn();
    }

    /// Indexes one `(view, file)` live pair during chunked cold-build warm-up.
    pub(crate) fn index_pair_for_warmup(
        &mut self,
        timeline: &Timeline,
        view: ViewId,
        file: FileId,
        blobs: &dyn BlobSource,
    ) {
        if view == 0 {
            if let Some(dag) = timeline.file_dag(file) {
                for sheet in dag.iter() {
                    self.index_sheet_inserted(file, sheet, blobs);
                }
            }
        }
        self.reindex_live_pair(timeline, view, file, blobs);
    }

    fn reindex_live_pair(
        &mut self,
        timeline: &Timeline,
        view: ViewId,
        file: FileId,
        blobs: &dyn BlobSource,
    ) {
        if timeline.file_dag(file).is_none() {
            self.update_live_file(view, file, &[]);
            return;
        }
        let mask = timeline.mask(view, file).unwrap_or_default();
        if mask.is_empty() {
            self.update_live_file(view, file, &[]);
            return;
        }
        if let Ok(resolved) = timeline.resolve_mask(file, &mask, blobs) {
            if matches!(resolved.kind, ContentKind::Text | ContentKind::Symlink) {
                let tris = extract_trigrams(&resolved.bytes);
                self.update_live_file(view, file, &tris);
            } else {
                self.update_live_file(view, file, &[]);
            }
        }
    }

    fn update_live_file(&mut self, view: ViewId, file: FileId, new_tris: &[u32]) {
        let fid = file as u32;
        let view_map = self.live.entry(view).or_default();
        if let Some(old_tris) = self.live_file_trigrams.get(&(view, file)) {
            for &tri in old_tris {
                if let Some(bm) = view_map.get_mut(&tri) {
                    bm.remove(fid);
                    if bm.is_empty() {
                        view_map.remove(&tri);
                    }
                }
            }
        }
        for &tri in new_tris {
            view_map.entry(tri).or_default().insert(fid);
            self.ever.entry(tri).or_default().insert(fid);
        }
        if new_tris.is_empty() {
            self.live_file_trigrams.remove(&(view, file));
        } else {
            self.live_file_trigrams
                .insert((view, file), new_tris.to_vec());
        }
    }

    fn index_sheet_inserted(
        &mut self,
        file: FileId,
        sheet: &sheaf_core::sheet::Sheet,
        blobs: &dyn BlobSource,
    ) {
        let fid = file as u32;
        match &sheet.payload {
            SheetPayload::TextOps(ops) => {
                for op in ops {
                    if let PosOp::Insert { bytes, .. } = op {
                        for tri in extract_trigrams(bytes) {
                            self.inserted.entry(tri).or_default().insert(fid);
                            self.ever.entry(tri).or_default().insert(fid);
                        }
                    }
                }
            }
            SheetPayload::Whole {
                blob,
                kind: ContentKind::Text | ContentKind::Symlink,
                ..
            } => {
                if let Ok(bytes) = blobs.blob(blob) {
                    for tri in extract_trigrams(bytes.as_ref()) {
                        self.inserted.entry(tri).or_default().insert(fid);
                        self.ever.entry(tri).or_default().insert(fid);
                    }
                }
            }
            _ => {}
        }
    }

    /// Phase 1: returns candidate FileIds for `query` (or `None` to scan all).
    fn candidates(
        &self,
        expr: &TrigramExpr,
        view: ViewId,
        historical: bool,
        all_views: bool,
    ) -> Option<RoaringBitmap> {
        let eval_posting = |tri: u32| -> RoaringBitmap {
            let mut bm = RoaringBitmap::new();
            if historical {
                if let Some(e) = self.ever.get(&tri) {
                    bm |= e;
                }
                if let Some(ins) = self.inserted.get(&tri) {
                    bm |= ins;
                }
            } else if all_views {
                for vmap in self.live.values() {
                    if let Some(b) = vmap.get(&tri) {
                        bm |= b;
                    }
                }
            } else if let Some(vmap) = self.live.get(&view) {
                if let Some(b) = vmap.get(&tri) {
                    bm |= b;
                }
            }
            bm
        };
        eval_trigram_expr(expr, &eval_posting)
    }
}

/// Runs a full two-phase time-travel grep over `timeline`.
pub fn execute_grep(
    root: &Path,
    timeline: &Timeline,
    records: &[WalRecord],
    blobs: &dyn BlobSource,
    index: &mut TrigramIndex,
    generation_id: u64,
    query: &GrepQuery,
    view_names: &BTreeMap<ViewId, String>,
) -> Result<Value, String> {
    if query.pattern.is_empty() {
        return Err("grep pattern must not be empty".to_owned());
    }
    let limit = query
        .limit
        .unwrap_or(DEFAULT_GREP_LIMIT)
        .min(MAX_GREP_LIMIT);

    // Compile regex (Phase 2) and extract trigram query (Phase 1).
    let regex_pattern = if query.fixed_strings {
        regex::escape(&query.pattern)
    } else {
        query.pattern.clone()
    };
    let re = RegexBuilder::new(&regex_pattern)
        .case_insensitive(query.ignore_case)
        .build()
        .map_err(|err| format!("invalid grep regex: {err}"))?;

    let trigram_expr = if query.fixed_strings {
        trigram_expr_from_literal(&query.pattern)
    } else {
        regex_syntax::Parser::new()
            .parse(&query.pattern)
            .ok()
            .map(|hir| trigram_expr_from_hir(&hir))
            .unwrap_or(TrigramExpr::Any)
    };

    let path_filter = match query.path.as_deref() {
        Some(p) => Some(
            RelPath::from_prefix_filter(p).map_err(|err| format!("invalid grep path: {err}"))?,
        ),
        None => None,
    };

    let since_lsn: Option<Lsn> = match &query.since {
        Some(val) => Some(
            refs::resolve_json_ref(val, timeline, records, refs::now_ns())
                .map_err(|err| err.to_string())?
                .lsn,
        ),
        None => None,
    };

    // Chapter filter range, if any.
    let chapter_span: Option<(Lsn, Lsn, String)> = match query.chapter.as_deref() {
        Some(label) => {
            let idx = timeline
                .chapters()
                .iter()
                .rposition(|c| c.label == label)
                .ok_or_else(|| format!("unknown chapter {label:?}"))?;
            let ch = &timeline.chapters()[idx];
            let end = timeline
                .chapters()
                .iter()
                .filter(|other| other.view_id == ch.view_id && other.lsn > ch.lsn)
                .map(|other| other.lsn)
                .min()
                .unwrap_or(u64::MAX);
            Some((ch.lsn, end, ch.label.clone()))
        }
        None => None,
    };

    // Keep index synchronized before Phase 1 recall, then check lag *after*
    // sync so a freshly synced index immediately narrows Phase 2 candidates
    // instead of scanning every file in the repo a second time.
    index.sync(generation_id, timeline, records, blobs);
    let is_lagging = index.indexed_lsn < timeline.last_lsn();

    let search_historical = query.undone
        || query.history
        || query.chapter.is_some()
        || query.actor.is_some()
        || query.since.is_some();

    let candidate_files: Vec<FileId> = match index.candidates(
        &trigram_expr,
        0,
        search_historical,
        query.all_views,
    ) {
        Some(bm) if !is_lagging => bm.iter().map(u64::from).collect(),
        _ => timeline.file_ids().collect(),
    };

    let paths_main = timeline
        .path_state(0)
        .map_err(|err| format!("path state unavailable: {err}"))?;
    let actors = timeline.actors();

    // Build ordered list of historical Lsns per file from WAL records for historical search.
    let mut file_history_lsns: BTreeMap<FileId, Vec<Lsn>> = BTreeMap::new();
    if search_historical {
        for &file in &candidate_files {
            if let Some(dag) = timeline.file_dag(file) {
                let mut lsns: Vec<Lsn> = dag.iter().map(|s| s.id).collect();
                lsns.sort_unstable();
                file_history_lsns.insert(file, lsns);
            }
        }
    }

    let mut matches: Vec<GrepMatch> = Vec::new();
    let mut truncated = false;
    let views_to_search: Vec<ViewId> = if query.all_views {
        timeline.view_ids().collect()
    } else {
        vec![0]
    };

    for file in candidate_files {
        if matches.len() >= limit {
            truncated = true;
            break;
        }
        let Some(dag) = timeline.file_dag(file) else {
            continue;
        };
        let fallback_path = if paths_main.path_of(file).is_none() {
            fallback_file_path(timeline, file)
        } else {
            None
        };
        let resolved_rel = paths_main.path_of(file).or(fallback_path.as_ref());
        let path_str = resolved_rel.map(|p| p.as_str().to_owned());
        if let Some(ref filter) = path_filter {
            let under = resolved_rel.is_some_and(|p| p.starts_with(filter));
            if !under {
                continue;
            }
        }

        // Collect live matches first (across requested views).
        let mut live_line_keys: HashSet<(ViewId, usize, String)> = HashSet::new();
        let mut seen_hashes: HashSet<BlobHash> = HashSet::new();

        for &view in &views_to_search {
            let raw_mask = timeline.mask(view, file).unwrap_or_default();
            if raw_mask.is_empty() {
                continue;
            }
            let mask = if query.include_conflicts {
                raw_mask.clone()
            } else {
                filter_out_conflict_sheets(&raw_mask, dag)
            };
            if mask.is_empty() {
                continue;
            }
            let Ok(resolved) = timeline.resolve_mask(file, &mask, blobs) else {
                continue;
            };
            if !matches!(resolved.kind, ContentKind::Text | ContentKind::Symlink) {
                continue;
            }
            let Ok(text) = std::str::from_utf8(&resolved.bytes) else {
                continue;
            };
            seen_hashes.insert(hash_bytes(&resolved.bytes));

            if query.undone && view == 0 {
                // Record live lines so undone search doesn't duplicate live hits.
                for (line_no, line_str) in text.lines().enumerate() {
                    if re.is_match(line_str) {
                        live_line_keys.insert((view, line_no + 1, line_str.to_owned()));
                    }
                }
                continue;
            }

            let view_paths = if view == 0 {
                None
            } else {
                timeline.path_state(view).ok()
            };
            let display_path = view_paths
                .as_ref()
                .and_then(|vp| vp.path_of(file).map(|p| p.as_str().to_owned()))
                .or_else(|| path_str.clone());

            let newest_sheet = mask.max();
            let sheet_actor = newest_sheet
                .and_then(|sid| dag.get(sid))
                .and_then(|s| actors.name(timeline.sheet_effective_actor(s)))
                .map(str::to_owned);

            // Apply actor / chapter filters if specified.
            if let Some(ref req_actor) = query.actor {
                let matched = sheet_actor.as_deref().is_some_and(|a| {
                    sheaf_core::chapter::actor_matches_hierarchy(req_actor, a)
                });
                if !matched {
                    continue;
                }
            }
            if let Some((ch_start, ch_end, _)) = &chapter_span {
                if !newest_sheet.is_some_and(|sid| sid > *ch_start && sid <= *ch_end) {
                    continue;
                }
            }
            if let Some(min_lsn) = since_lsn {
                if !newest_sheet.is_some_and(|sid| sid >= min_lsn) {
                    continue;
                }
            }

            let (status, annotation) = if view == 0 {
                ("live".to_owned(), "[LIVE]".to_owned())
            } else {
                let vname = view_names
                    .get(&view)
                    .cloned()
                    .unwrap_or_else(|| format!("view-{view}"));
                let sid_str = newest_sheet
                    .map(|s| format!(" · s_{s}"))
                    .unwrap_or_default();
                ("view".to_owned(), format!("[VIEW: {vname}{sid_str}]"))
            };

            for (idx, line_str) in text.lines().enumerate() {
                if let Some(m) = re.find(line_str) {
                    let line_no = idx + 1;
                    live_line_keys.insert((view, line_no, line_str.to_owned()));
                    matches.push(GrepMatch {
                        file_id: file,
                        path: display_path.clone(),
                        line: line_no,
                        column: m.start() + 1,
                        text: line_str.to_owned(),
                        status: status.clone(),
                        annotation: annotation.clone(),
                        view,
                        sheet: newest_sheet,
                        chapter: newest_sheet.and_then(|sid| enclosing_chapter(timeline, 0, sid)),
                        actor: sheet_actor.clone(),
                        deleted_by: None,
                        lsn: newest_sheet,
                    });
                    if matches.len() >= limit {
                        truncated = true;
                        break;
                    }
                }
            }
            if truncated {
                break;
            }
        }

        if truncated || !search_historical {
            continue;
        }

        // Historical / Undone / Overwritten search across retained states & sheets.
        let live_mask = timeline.mask(0, file).unwrap_or_default();
        let lsns = file_history_lsns.get(&file).cloned().unwrap_or_default();

        // Check every historical mask at each sheet Lsn (deduplicated by projection hash)
        // AND every individual sheet whose mask isn't currently live (catches undone sheets!).
        let mut candidate_masks: Vec<(Lsn, SheetId, Mask)> = Vec::new();
        for &lsn in &lsns {
            if let Some(min_lsn) = since_lsn {
                if lsn < min_lsn {
                    continue;
                }
            }
            if let Ok(hist_mask) = timeline.mask_at(0, file, lsn) {
                if !hist_mask.is_empty() {
                    candidate_masks.push((lsn, lsn, hist_mask));
                }
            }
            // Also include the sheet's own post-edit mask (`parents ∪ {id}`) so
            // undone or branch-only sheets are always verifiable.
            if let Some(sheet) = dag.get(lsn) {
                let mut post_mask = sheet.parents.clone();
                post_mask.insert(sheet.id);
                candidate_masks.push((sheet.id, sheet.id, post_mask));
            }
        }

        for (at_lsn, sheet_id, raw_mask) in candidate_masks {
            if matches.len() >= limit {
                truncated = true;
                break;
            }
            let Some(sheet) = dag.get(sheet_id) else {
                continue;
            };
            if !query.include_conflicts && sheet.flags.contains(SheetFlags::CONFLICT) {
                continue;
            }
            let sheet_actor = actors
                .name(timeline.sheet_effective_actor(sheet))
                .map(str::to_owned);
            if let Some(ref req_actor) = query.actor {
                let matched = sheet_actor.as_deref().is_some_and(|a| {
                    sheaf_core::chapter::actor_matches_hierarchy(req_actor, a)
                });
                if !matched {
                    continue;
                }
            }
            if let Some((ch_start, ch_end, _)) = &chapter_span {
                if sheet_id <= *ch_start || sheet_id > *ch_end {
                    continue;
                }
            }

            let mask = if query.include_conflicts {
                raw_mask
            } else {
                filter_out_conflict_sheets(&raw_mask, dag)
            };
            if mask.is_empty() {
                continue;
            }
            let Ok(resolved) = timeline.resolve_mask(file, &mask, blobs) else {
                continue;
            };
            if !matches!(resolved.kind, ContentKind::Text | ContentKind::Symlink) {
                continue;
            }
            let digest = hash_bytes(&resolved.bytes);
            if !seen_hashes.insert(digest) {
                continue;
            }
            let Ok(text) = std::str::from_utf8(&resolved.bytes) else {
                continue;
            };

            let is_undone = !live_mask.contains(sheet_id);
            let ch_label = enclosing_chapter(timeline, 0, sheet_id);
            let deleted_by = if !is_undone {
                // Present in live mask, so if the matched line is no longer in live
                // text, a later live sheet overwrote/deleted it.
                live_mask.iter().filter(|&id| id > sheet_id).next()
            } else {
                None
            };

            for (idx, line_str) in text.lines().enumerate() {
                let Some(m) = re.find(line_str) else {
                    continue;
                };
                let line_no = idx + 1;
                if live_line_keys.contains(&(0, line_no, line_str.to_owned())) {
                    continue;
                }
                let (status, annotation) = if is_undone {
                    let ch_part = ch_label
                        .as_deref()
                        .map(|l| format!(" · ch:{l:?}"))
                        .unwrap_or_default();
                    (
                        "undone".to_owned(),
                        format!("[UNDONE{ch_part} · s_{sheet_id}]"),
                    )
                } else {
                    let del_part = deleted_by
                        .map(|d| format!(" · deleted by s_{d}"))
                        .unwrap_or_else(|| format!(" · s_{sheet_id}"));
                    ("overwritten".to_owned(), format!("[OVERWRITTEN{del_part}]"))
                };
                if query.undone && status != "undone" && status != "overwritten" {
                    continue;
                }
                live_line_keys.insert((0, line_no, line_str.to_owned()));
                matches.push(GrepMatch {
                    file_id: file,
                    path: path_str.clone(),
                    line: line_no,
                    column: m.start() + 1,
                    text: line_str.to_owned(),
                    status,
                    annotation,
                    view: 0,
                    sheet: Some(sheet_id),
                    chapter: ch_label.clone(),
                    actor: sheet_actor.clone(),
                    deleted_by,
                    lsn: Some(at_lsn),
                });
                if matches.len() >= limit {
                    truncated = true;
                    break;
                }
            }
        }
    }

    let match_values: Vec<Value> = matches
        .iter()
        .map(|m| {
            json!({
                "file_id": m.file_id,
                "path": m.path,
                "line": m.line,
                "column": m.column,
                "text": m.text,
                "status": m.status,
                "annotation": m.annotation,
                "view": m.view,
                "sheet": m.sheet,
                "chapter": m.chapter,
                "actor": m.actor,
                "deleted_by": m.deleted_by,
                "lsn": m.lsn,
            })
        })
        .collect();

    Ok(json!({
        "root": root_json(root),
        "pattern": query.pattern,
        "matches": match_values,
        "count": match_values.len(),
        "truncated": truncated,
        "indexed_lsn": index.indexed_lsn,
    }))
}

fn filter_out_conflict_sheets(mask: &Mask, dag: &sheaf_core::dag::FileDag) -> Mask {
    mask.iter()
        .filter(|&sid| {
            dag.get(sid)
                .map(|s| !s.flags.contains(SheetFlags::CONFLICT))
                .unwrap_or(true)
        })
        .collect()
}

fn enclosing_chapter(timeline: &Timeline, view: ViewId, lsn: Lsn) -> Option<String> {
    timeline
        .chapters()
        .iter()
        .filter(|ch| ch.view_id == view && ch.lsn < lsn)
        .max_by_key(|ch| ch.lsn)
        .map(|ch| ch.label.clone())
}

fn fallback_file_path(timeline: &Timeline, file: FileId) -> Option<RelPath> {
    timeline
        .dir_log()
        .ops_for(file)
        .iter()
        .rev()
        .find_map(|op| match &op.kind {
            DirOpKind::Link { path, .. } | DirOpKind::Move { to: path, .. } => Some(path.clone()),
            DirOpKind::Unlink => None,
        })
}

// ---------------------------------------------------------------------------
// Trigram extraction & Phase-1 regex AST planner
// ---------------------------------------------------------------------------

/// Extracts deduplicated case-folded intra-line trigrams from `bytes`.
/// Trigrams never span `\n`.
pub fn extract_trigrams(bytes: &[u8]) -> Vec<u32> {
    let mut set = BTreeSet::new();
    match std::str::from_utf8(bytes) {
        Ok(text) => {
            for line in text.split('\n') {
                let folded = line.to_lowercase();
                let b = folded.as_bytes();
                for win in b.windows(3) {
                    set.insert(pack_trigram(win[0], win[1], win[2]));
                }
            }
        }
        Err(_) => {
            for line in bytes.split(|&b| b == b'\n') {
                let folded: Vec<u8> = line.iter().map(|b| b.to_ascii_lowercase()).collect();
                for win in folded.windows(3) {
                    set.insert(pack_trigram(win[0], win[1], win[2]));
                }
            }
        }
    }
    set.into_iter().collect()
}

#[inline]
fn pack_trigram(a: u8, b: u8, c: u8) -> u32 {
    (u32::from(a) << 16) | (u32::from(b) << 8) | u32::from(c)
}

#[derive(Clone, Debug)]
enum TrigramExpr {
    Any,
    All(Vec<u32>),
    And(Vec<TrigramExpr>),
    Or(Vec<TrigramExpr>),
}

fn trigram_expr_from_literal(lit: &str) -> TrigramExpr {
    let tris = extract_trigrams(lit.as_bytes());
    if tris.is_empty() {
        TrigramExpr::Any
    } else {
        TrigramExpr::All(tris)
    }
}

fn trigram_expr_from_hir(hir: &Hir) -> TrigramExpr {
    match hir.kind() {
        HirKind::Literal(Literal(bytes)) => {
            let tris = extract_trigrams(bytes);
            if tris.is_empty() {
                TrigramExpr::Any
            } else {
                TrigramExpr::All(tris)
            }
        }
        HirKind::Concat(items) => {
            // Collect consecutive literal runs first so adjacent literals combine
            // into longer trigrams, and AND all sub-expressions.
            let mut parts: Vec<TrigramExpr> = Vec::new();
            let mut lit_buf: Vec<u8> = Vec::new();
            for item in items {
                if let HirKind::Literal(Literal(bytes)) = item.kind() {
                    lit_buf.extend_from_slice(bytes);
                } else {
                    if !lit_buf.is_empty() {
                        let tris = extract_trigrams(&lit_buf);
                        if !tris.is_empty() {
                            parts.push(TrigramExpr::All(tris));
                        }
                        lit_buf.clear();
                    }
                    let sub = trigram_expr_from_hir(item);
                    if !matches!(sub, TrigramExpr::Any) {
                        parts.push(sub);
                    }
                }
            }
            if !lit_buf.is_empty() {
                let tris = extract_trigrams(&lit_buf);
                if !tris.is_empty() {
                    parts.push(TrigramExpr::All(tris));
                }
            }
            match parts.len() {
                0 => TrigramExpr::Any,
                1 => parts.into_iter().next().unwrap(),
                _ => TrigramExpr::And(parts),
            }
        }
        HirKind::Alternation(branches) => {
            let mut subs = Vec::with_capacity(branches.len());
            for branch in branches {
                let sub = trigram_expr_from_hir(branch);
                if matches!(sub, TrigramExpr::Any) {
                    return TrigramExpr::Any;
                }
                subs.push(sub);
            }
            if subs.is_empty() {
                TrigramExpr::Any
            } else {
                TrigramExpr::Or(subs)
            }
        }
        HirKind::Capture(cap) => trigram_expr_from_hir(&cap.sub),
        HirKind::Repetition(rep) if rep.min >= 1 => trigram_expr_from_hir(&rep.sub),
        _ => TrigramExpr::Any,
    }
}

fn eval_trigram_expr(
    expr: &TrigramExpr,
    posting: &impl Fn(u32) -> RoaringBitmap,
) -> Option<RoaringBitmap> {
    match expr {
        TrigramExpr::Any => None,
        TrigramExpr::All(tris) => {
            let mut iter = tris.iter();
            let first = *iter.next()?;
            let mut acc = posting(first);
            for &tri in iter {
                acc &= posting(tri);
                if acc.is_empty() {
                    break;
                }
            }
            Some(acc)
        }
        TrigramExpr::And(subs) => {
            let mut acc: Option<RoaringBitmap> = None;
            for sub in subs {
                if let Some(bm) = eval_trigram_expr(sub, posting) {
                    acc = Some(match acc {
                        None => bm,
                        Some(mut prev) => {
                            prev &= bm;
                            prev
                        }
                    });
                }
            }
            acc
        }
        TrigramExpr::Or(subs) => {
            let mut acc = RoaringBitmap::new();
            for sub in subs {
                let bm = eval_trigram_expr(sub, posting)?;
                acc |= bm;
            }
            Some(acc)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigrams_never_cross_newlines_and_fold_case() {
        let tris = extract_trigrams(b"Ab\nCdE");
        assert_eq!(tris, vec![pack_trigram(b'c', b'd', b'e')]);
    }

    #[test]
    fn regex_ast_extracts_and_and_or_trigrams() {
        let hir = regex_syntax::Parser::new().parse("foo.*bar").unwrap();
        let expr = trigram_expr_from_hir(&hir);
        let mut idx = TrigramIndex::new(1);
        idx.update_live_file(0, 1, &extract_trigrams(b"foo something bar"));
        idx.update_live_file(0, 2, &extract_trigrams(b"foo only"));
        let cand = idx.candidates(&expr, 0, false, false).unwrap();
        assert!(cand.contains(1));
        assert!(!cand.contains(2));

        let alt = regex_syntax::Parser::new().parse("(alpha|omega)").unwrap();
        let alt_expr = trigram_expr_from_hir(&alt);
        idx.update_live_file(0, 3, &extract_trigrams(b"omega value"));
        let cand_alt = idx.candidates(&alt_expr, 0, false, false).unwrap();
        assert!(cand_alt.contains(3));
        assert!(!cand_alt.contains(2));
    }

    #[test]
    fn drop_view_prunes_live_postings_and_preserves_ever() {
        let mut idx = TrigramIndex::new(1);
        idx.update_live_file(0, 1, &extract_trigrams(b"mainline"));
        idx.update_live_file(7, 2, &extract_trigrams(b"ephemeral"));
        assert!(idx.live.contains_key(&7));
        assert!(idx.live_file_trigrams.contains_key(&(7, 2)));

        idx.drop_view(7);
        assert!(!idx.live.contains_key(&7));
        assert!(!idx.live_file_trigrams.contains_key(&(7, 2)));
        assert!(idx.live.contains_key(&0));
        // Historical `ever` postings remain available for `--history`.
        assert!(idx.ever.contains_key(&pack_trigram(b'e', b'p', b'h')));
        // Dropping view 0 is a no-op.
        idx.drop_view(0);
        assert!(idx.live.contains_key(&0));
    }

    #[test]
    fn execute_grep_respects_annotated_actors_for_live_and_undone_sheets() {
        use sheaf_core::blob::MemBlobs;
        use sheaf_core::timeline::{PlanCtx, Target};
        use sheaf_store::record::{AnnotationRecord, AnnotationTarget};

        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let unknown = tl.intern_actor("unknown");
        let human = tl.intern_actor("human");
        let rel = RelPath::new("src/main.rs").unwrap();

        let p1 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_capture(0, &rel, b"fn base() {}\n", false, 0o644, human, None, None, &ctx)
                .unwrap()
        };
        for (h, b) in &p1.blobs {
            blobs.0.insert(*h, b.clone());
        }
        tl.commit_planned(p1, &blobs).unwrap();

        // Capture a second edit as "unknown", then undo it (becomes [UNDONE]).
        let p2 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_capture(
                0,
                &rel,
                b"fn base() {}\nfn undone_needle() {}\n",
                false,
                0o644,
                unknown,
                None,
                None,
                &ctx,
            )
            .unwrap()
        };
        for (h, b) in &p2.blobs {
            blobs.0.insert(*h, b.clone());
        }
        tl.commit_planned(p2.clone(), &blobs).unwrap();
        let s_undone = p2.sheets[0].id;

        let p_undo = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_undo(0, &Target::Sheets(vec![s_undone]), &ctx).unwrap()
        };
        tl.commit_planned(p_undo, &blobs).unwrap();

        // Capture a live edit as "unknown" (becomes [LIVE]).
        let p3 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_capture(
                0,
                &rel,
                b"fn base() {}\nfn live_needle() {}\n",
                false,
                0o644,
                unknown,
                None,
                None,
                &ctx,
            )
            .unwrap()
        };
        for (h, b) in &p3.blobs {
            blobs.0.insert(*h, b.clone());
        }
        tl.commit_planned(p3.clone(), &blobs).unwrap();
        let s_live = p3.sheets[0].id;

        // Retroactively attribute both unknown sheets to agent/codex.
        tl.apply_annotation(AnnotationRecord {
            target: AnnotationTarget::Sheets([s_undone, s_live].into_iter().collect()),
            external_ref: None,
            metadata: BTreeMap::from([("actor".to_owned(), "agent/codex".to_owned())]),
        });

        let mut idx = TrigramIndex::new(1);
        let view_names = BTreeMap::from([(0, "main".to_owned())]);

        let live_res = execute_grep(
            Path::new("/repo"),
            &tl,
            &[],
            &blobs,
            &mut idx,
            1,
            &GrepQuery {
                pattern: "live_needle".to_owned(),
                actor: Some("agent/codex".to_owned()),
                ..GrepQuery::default()
            },
            &view_names,
        )
        .unwrap();
        let live_matches = live_res["matches"].as_array().unwrap();
        assert_eq!(live_matches.len(), 1, "live match should be found under annotated actor: {live_res}");
        assert_eq!(live_matches[0]["actor"], "agent/codex");
        assert_eq!(live_matches[0]["status"], "live");

        let undone_res = execute_grep(
            Path::new("/repo"),
            &tl,
            &[],
            &blobs,
            &mut idx,
            1,
            &GrepQuery {
                pattern: "undone_needle".to_owned(),
                undone: true,
                actor: Some("agent/codex".to_owned()),
                ..GrepQuery::default()
            },
            &view_names,
        )
        .unwrap();
        let undone_matches = undone_res["matches"].as_array().unwrap();
        assert_eq!(undone_matches.len(), 1, "undone match should be found under annotated actor: {undone_res}");
        assert_eq!(undone_matches[0]["actor"], "agent/codex");
        assert_eq!(undone_matches[0]["status"], "undone");

        // Unannotated actor filter "unknown" must no longer match those sheets.
        let unknown_res = execute_grep(
            Path::new("/repo"),
            &tl,
            &[],
            &blobs,
            &mut idx,
            1,
            &GrepQuery {
                pattern: "needle".to_owned(),
                history: true,
                actor: Some("unknown".to_owned()),
                ..GrepQuery::default()
            },
            &view_names,
        )
        .unwrap();
        assert_eq!(unknown_res["count"], 0);
    }

    #[test]
    fn incremental_sync_and_post_sync_candidates_work_without_double_scan() {
        use sheaf_core::blob::MemBlobs;
        use sheaf_core::timeline::PlanCtx;
        use sheaf_store::wal::WalRecord;

        let mut blobs = MemBlobs::default();
        let mut tl = Timeline::new();
        let actor = tl.intern_actor("agent");
        let a = RelPath::new("a.rs").unwrap();
        let b = RelPath::new("b.rs").unwrap();

        let mut records = Vec::new();
        for (rel, body) in [
            (&a, b"fn alpha_token() {}\n".as_slice()),
            (&b, b"fn beta_token() {}\n".as_slice()),
        ] {
            let p = {
                let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
                tl.plan_capture(0, rel, body, false, 0o644, actor, None, None, &ctx)
                    .unwrap()
            };
            for (h, bytes) in &p.blobs {
                blobs.0.insert(*h, bytes.clone());
            }
            for d in &p.dirops {
                records.push(WalRecord {
                    lsn: d.id,
                    record: Record::DirOp(d.clone()),
                });
            }
            for s in &p.sheets {
                records.push(WalRecord {
                    lsn: s.id,
                    record: Record::Sheet(s.clone()),
                });
            }
            let lsn = p.plan.id;
            for fp in &p.plan.files {
                records.push(WalRecord {
                    lsn,
                    record: Record::MaskTransition {
                        view: 0,
                        file: fp.file,
                        on: fp.on.iter().copied().collect(),
                        off: fp.off.iter().copied().collect(),
                        txn: Some(lsn),
                    },
                });
            }
            tl.commit_planned(p, &blobs).unwrap();
        }
        records.sort_by_key(|r| r.lsn);

        let mut view_names = BTreeMap::new();
        view_names.insert(0, "main".to_owned());
        let mut idx = TrigramIndex::new(1);

        // Cold grep must sync and immediately return matching candidate in one pass.
        let r1 = execute_grep(
            Path::new("/repo"),
            &tl,
            &records,
            &blobs,
            &mut idx,
            1,
            &GrepQuery {
                pattern: "alpha_token".to_owned(),
                ..GrepQuery::default()
            },
            &view_names,
        )
        .unwrap();
        assert_eq!(r1["count"], 1);
        let lsn_after_initial = idx.indexed_lsn;
        assert_eq!(lsn_after_initial, tl.last_lsn());

        // Modify only b.rs; incremental sync should update b.rs while preserving a.rs.
        let p3 = {
            let ctx = PlanCtx::new(tl.last_lsn() + 1).with_blobs(&blobs);
            tl.plan_capture(0, &b, b"fn gamma_token() {}\n", false, 0o644, actor, None, None, &ctx)
                .unwrap()
        };
        for (h, bytes) in &p3.blobs {
            blobs.0.insert(*h, bytes.clone());
        }
        for s in &p3.sheets {
            records.push(WalRecord {
                lsn: s.id,
                record: Record::Sheet(s.clone()),
            });
        }
        let lsn = p3.plan.id;
        for fp in &p3.plan.files {
            records.push(WalRecord {
                lsn,
                record: Record::MaskTransition {
                    view: 0,
                    file: fp.file,
                    on: fp.on.iter().copied().collect(),
                    off: fp.off.iter().copied().collect(),
                    txn: Some(lsn),
                },
            });
        }
        tl.commit_planned(p3, &blobs).unwrap();
        records.sort_by_key(|r| r.lsn);

        let r2 = execute_grep(
            Path::new("/repo"),
            &tl,
            &records,
            &blobs,
            &mut idx,
            1,
            &GrepQuery {
                pattern: "gamma_token".to_owned(),
                ..GrepQuery::default()
            },
            &view_names,
        )
        .unwrap();
        assert_eq!(r2["count"], 1);
        assert_eq!(r2["matches"][0]["path"], "b.rs");
        assert!(idx.indexed_lsn > lsn_after_initial);

        let r3 = execute_grep(
            Path::new("/repo"),
            &tl,
            &records,
            &blobs,
            &mut idx,
            1,
            &GrepQuery {
                pattern: "beta_token".to_owned(),
                ..GrepQuery::default()
            },
            &view_names,
        )
        .unwrap();
        assert_eq!(r3["count"], 0);
    }
}
