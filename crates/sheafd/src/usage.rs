//! Strictly read-only disk usage breakdown by View and history category (§ Issue #28).
//!
//! * Scans active Views (both in-store `.sheaf/views/` and configured
//!   out-of-store `[views].root`), `untracked_view_dirs`,
//!   `dropped_views_in_history`, and `.sheaf/` history categories (`blobs`,
//!   `wal_segments`, `snapshots`, `indexes`, `recoverable_staging`,
//!   `inactive_generations`, `other_store`).
//! * Never counts the main checkout worktree as View usage.
//! * Deduplicates shared data across hardlinks `(dev, ino)` and Linux
//!   `FS_IOC_FIEMAP` physical extents `(dev, fe_physical, fe_length)` (including
//!   detecting View extents shared with the main checkout via `FIEMAP_EXTENT_SHARED`).
//! * Surfaces unreadable paths via `partial: true` + `inaccessible_paths` and
//!   labels `confidence` honestly (`"exact"`, `"estimate"`, `"unknown"`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use sheaf_core::timeline::Timeline;
use sheaf_store::config::StoreConfig;
use sheaf_store::store::{ReadOnlyStore, Store};
use sheaf_store::wal::WalRecord;

use crate::error::root_json;
use crate::view_mgr::{ViewMeta, active_views, all_views_history, resolve_view_root};

/// Caller options controlling which usage sections to compute.
#[derive(Clone, Debug)]
pub struct UsageOptions {
    pub include_views: bool,
    pub include_history: bool,
    pub view: Option<String>,
}

impl Default for UsageOptions {
    fn default() -> Self {
        Self {
            include_views: true,
            include_history: true,
            view: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum FileIdentity {
    #[cfg(unix)]
    Inode { dev: u64, ino: u64 },
    #[cfg(not(unix))]
    Path(PathBuf),
}

#[derive(Clone, Debug)]
struct ExtentSpan {
    dev: u64,
    start: u64,
    end: u64,
    shared_flag: bool,
}

#[derive(Clone, Debug)]
struct ScannedFile {
    bucket_id: usize,
    file_id: FileIdentity,
    logical_bytes: u64,
    allocated_bytes: u64,
    nlink: u64,
    spans: Vec<ExtentSpan>,
}

#[derive(Default, Debug)]
struct BucketRaw {
    path: Option<PathBuf>,
    file_count: u64,
    logical_bytes: u64,
    raw_allocated_bytes: u64,
}

#[derive(Default, Debug)]
struct BucketSummary {
    file_count: u64,
    logical_bytes: u64,
    raw_allocated_bytes: u64,
    unique_allocated_bytes: u64,
    shared_allocated_bytes: u64,
    shared_with_main_bytes: u64,
    deduped_allocated_bytes: u64,
}

#[derive(Debug)]
struct ScanContext {
    main_root: PathBuf,
    inaccessible_paths: Vec<Value>,
    fiemap_unsupported: bool,
    fiemap_unknown_extents: bool,
    block_accounting_unsupported: bool,
    any_file_scanned: bool,
    checked_main_paths: BTreeSet<PathBuf>,
    main_intervals: BTreeMap<u64, Vec<(u64, u64)>>,
    main_inodes: BTreeSet<FileIdentity>,
    files: Vec<ScannedFile>,
    buckets: Vec<BucketRaw>,
}

impl ScanContext {
    fn new(main_root: PathBuf) -> Self {
        Self {
            main_root,
            inaccessible_paths: Vec::new(),
            fiemap_unsupported: false,
            fiemap_unknown_extents: false,
            block_accounting_unsupported: false,
            any_file_scanned: false,
            checked_main_paths: BTreeSet::new(),
            main_intervals: BTreeMap::new(),
            main_inodes: BTreeSet::new(),
            files: Vec::new(),
            buckets: Vec::new(),
        }
    }

    fn alloc_bucket(&mut self, _label: impl Into<String>, path: Option<PathBuf>) -> usize {
        let id = self.buckets.len();
        self.buckets.push(BucketRaw {
            path,
            ..Default::default()
        });
        id
    }

    fn record_inaccessible(&mut self, path: &Path, err: &dyn std::fmt::Display) {
        self.inaccessible_paths.push(json!({
            "path": path.display().to_string(),
            "error": err.to_string(),
        }));
    }

    fn scan_tree(
        &mut self,
        dir: &Path,
        bucket_id: usize,
        view_root_for_main_check: Option<&Path>,
        view_renames: Option<&BTreeMap<PathBuf, PathBuf>>,
        exclude_top_entries: Option<&BTreeSet<PathBuf>>,
    ) {
        match fs::symlink_metadata(dir) {
            Ok(meta) => {
                // Never follow initial symlinked scan roots (prevents escaping into main checkout).
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return;
                }
                self.walk_recursive(
                    dir,
                    bucket_id,
                    view_root_for_main_check,
                    view_renames,
                    exclude_top_entries,
                );
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => self.record_inaccessible(dir, &err),
        }
    }

    fn walk_recursive(
        &mut self,
        dir: &Path,
        bucket_id: usize,
        view_root_for_main_check: Option<&Path>,
        view_renames: Option<&BTreeMap<PathBuf, PathBuf>>,
        exclude_paths: Option<&BTreeSet<PathBuf>>,
    ) {
        let entries = match fs::read_dir(dir) {
            Ok(rd) => rd,
            Err(err) => {
                self.record_inaccessible(dir, &err);
                return;
            }
        };
        let mut sorted: Vec<PathBuf> = Vec::new();
        for item in entries {
            match item {
                Ok(e) => sorted.push(e.path()),
                Err(err) => self.record_inaccessible(dir, &err),
            }
        }
        sorted.sort();

        for path in sorted {
            if let Some(ex) = exclude_paths {
                if ex.contains(&path) {
                    continue;
                }
            }
            let meta = match fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(err) => {
                    self.record_inaccessible(&path, &err);
                    continue;
                }
            };
            if meta.file_type().is_symlink() {
                // Symlink metadata bytes only; never follow symlink targets so we don't escape or loop.
                self.any_file_scanned = true;
                self.buckets[bucket_id].file_count += 1;
                self.buckets[bucket_id].logical_bytes += meta.len();
                let file_id = file_identity_from_meta(&path, &meta);
                self.files.push(ScannedFile {
                    bucket_id,
                    file_id,
                    logical_bytes: meta.len(),
                    allocated_bytes: 0,
                    nlink: 1,
                    spans: Vec::new(),
                });
                continue;
            }
            if meta.is_dir() {
                self.walk_recursive(
                    &path,
                    bucket_id,
                    view_root_for_main_check,
                    view_renames,
                    exclude_paths,
                );
                continue;
            }
            if !meta.is_file() {
                continue;
            }
            self.record_regular_file(
                &path,
                &meta,
                bucket_id,
                view_root_for_main_check,
                view_renames,
            );
        }
    }

    fn record_regular_file(
        &mut self,
        path: &Path,
        meta: &fs::Metadata,
        bucket_id: usize,
        view_root_for_main_check: Option<&Path>,
        view_renames: Option<&BTreeMap<PathBuf, PathBuf>>,
    ) {
        self.any_file_scanned = true;
        let logical_bytes = meta.len();
        #[cfg(unix)]
        let (allocated_bytes, dev, _ino, nlink) = {
            use std::os::unix::fs::MetadataExt;
            (meta.blocks() * 512, meta.dev(), meta.ino(), meta.nlink())
        };
        #[cfg(not(unix))]
        let (allocated_bytes, dev, _ino, nlink) = {
            self.block_accounting_unsupported = true;
            (logical_bytes, 0u64, 0u64, 1u64)
        };
        let file_id = file_identity_from_meta(path, meta);

        self.buckets[bucket_id].file_count += 1;
        self.buckets[bucket_id].logical_bytes += logical_bytes;
        self.buckets[bucket_id].raw_allocated_bytes += allocated_bytes;

        let mut spans: Vec<ExtentSpan> = Vec::new();
        if allocated_bytes > 0 {
            #[cfg(target_os = "linux")]
            {
                let probe_res = probe_fiemap_extents(path, dev);
                match probe_res {
                    FiemapProbe::Ok {
                        extents,
                        has_unknown,
                    } => {
                        if has_unknown {
                            self.fiemap_unknown_extents = true;
                        }
                        if !extents.is_empty() {
                            let any_shared_flag = extents.iter().any(|e| e.shared);
                            if any_shared_flag {
                                if let Some(v_root) = view_root_for_main_check {
                                    if let Ok(rel) = path.strip_prefix(v_root) {
                                        let same_main = self.main_root.join(rel);
                                        self.record_main_extents(&same_main);
                                        if let Some(orig_rel) =
                                            view_renames.and_then(|map| map.get(rel))
                                        {
                                            if orig_rel != rel {
                                                let orig_main = self.main_root.join(orig_rel);
                                                self.record_main_extents(&orig_main);
                                            }
                                        }
                                    }
                                }
                            }
                            for ext in &extents {
                                let end = ext.physical.saturating_add(ext.len);
                                if end > ext.physical {
                                    spans.push(ExtentSpan {
                                        dev,
                                        start: ext.physical,
                                        end,
                                        shared_flag: ext.shared,
                                    });
                                }
                            }
                        }
                    }
                    FiemapProbe::Unsupported => {
                        self.fiemap_unsupported = true;
                    }
                    FiemapProbe::Unknown => {
                        self.fiemap_unknown_extents = true;
                    }
                    FiemapProbe::Error(err) => {
                        self.record_inaccessible(path, &err);
                    }
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = dev;
                self.fiemap_unsupported = true;
            }

            #[cfg(unix)]
            if nlink > 1 {
                if let Some(v_root) = view_root_for_main_check {
                    if let Ok(rel) = path.strip_prefix(v_root) {
                        let same_main = self.main_root.join(rel);
                        self.check_main_hardlink(&same_main, &file_id, &spans);
                        if let Some(orig_rel) = view_renames.and_then(|map| map.get(rel)) {
                            if orig_rel != rel {
                                let orig_main = self.main_root.join(orig_rel);
                                self.check_main_hardlink(&orig_main, &file_id, &spans);
                            }
                        }
                    }
                }
            }
        }

        self.files.push(ScannedFile {
            bucket_id,
            file_id,
            logical_bytes,
            allocated_bytes,
            nlink,
            spans,
        });
    }

    #[cfg(unix)]
    fn check_main_hardlink(
        &mut self,
        main_file: &Path,
        expected_id: &FileIdentity,
        spans: &[ExtentSpan],
    ) {
        match fs::symlink_metadata(main_file) {
            Ok(m_meta) => {
                if !m_meta.file_type().is_symlink() && m_meta.is_file() {
                    let main_id = file_identity_from_meta(main_file, &m_meta);
                    if &main_id == expected_id {
                        self.main_inodes.insert(expected_id.clone());
                        if !spans.is_empty() {
                            let list = match expected_id {
                                FileIdentity::Inode { dev, .. } => {
                                    self.main_intervals.entry(*dev).or_default()
                                }
                            };
                            for sp in spans {
                                if sp.end > sp.start {
                                    list.push((sp.start, sp.end));
                                }
                            }
                        }
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => self.record_inaccessible(main_file, &err),
        }
    }

    #[cfg(target_os = "linux")]
    fn record_main_extents(&mut self, main_file: &Path) {
        if !self.checked_main_paths.insert(main_file.to_path_buf()) {
            return;
        }
        match fs::symlink_metadata(main_file) {
            Ok(meta) => {
                if !meta.file_type().is_symlink() && meta.is_file() {
                    use std::os::unix::fs::MetadataExt;
                    let dev = meta.dev();
                    match probe_fiemap_extents(main_file, dev) {
                        FiemapProbe::Ok {
                            extents,
                            has_unknown,
                        } => {
                            if has_unknown {
                                self.fiemap_unknown_extents = true;
                            }
                            let list = self.main_intervals.entry(dev).or_default();
                            for ext in extents {
                                let end = ext.physical.saturating_add(ext.len);
                                if end > ext.physical {
                                    list.push((ext.physical, end));
                                }
                            }
                        }
                        FiemapProbe::Unsupported => {
                            self.fiemap_unsupported = true;
                        }
                        FiemapProbe::Unknown => {
                            self.fiemap_unknown_extents = true;
                        }
                        FiemapProbe::Error(err) => {
                            self.record_inaccessible(main_file, &err);
                        }
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => self.record_inaccessible(main_file, &err),
        }
    }

    fn summarize(&self) -> (Vec<BucketSummary>, TotalsSummary) {
        let mut per_bucket: Vec<BucketSummary> = self
            .buckets
            .iter()
            .map(|b| BucketSummary {
                file_count: b.file_count,
                logical_bytes: b.logical_bytes,
                raw_allocated_bytes: b.raw_allocated_bytes,
                ..Default::default()
            })
            .collect();

        // 1. Collect coordinate breakpoints per `dev` for exact 1D extent interval overlap!
        let mut dev_coords: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        for f in &self.files {
            for sp in &f.spans {
                if sp.end > sp.start {
                    let c = dev_coords.entry(sp.dev).or_default();
                    c.push(sp.start);
                    c.push(sp.end);
                }
            }
        }
        for (&dev, ivs) in &self.main_intervals {
            let c = dev_coords.entry(dev).or_default();
            for &(s, e) in ivs {
                if e > s {
                    c.push(s);
                    c.push(e);
                }
            }
        }
        for coords in dev_coords.values_mut() {
            coords.sort_unstable();
            coords.dedup();
        }

        // Segment metadata per `dev`: `segments[dev][seg_idx] = (cover_count, in_main, flagged_shared)`.
        struct SegMeta {
            len: u64,
            cover_count: usize,
            in_main: bool,
            flagged_shared: bool,
        }
        let mut dev_segments: BTreeMap<u64, Vec<SegMeta>> = BTreeMap::new();
        for (&dev, coords) in &dev_coords {
            let mut segs = Vec::with_capacity(coords.len().saturating_sub(1));
            for w in coords.windows(2) {
                segs.push(SegMeta {
                    len: w[1] - w[0],
                    cover_count: 0,
                    in_main: false,
                    flagged_shared: false,
                });
            }
            dev_segments.insert(dev, segs);
        }

        // Mark segments present in main checkout intervals.
        for (&dev, ivs) in &self.main_intervals {
            if let (Some(coords), Some(segs)) = (dev_coords.get(&dev), dev_segments.get_mut(&dev)) {
                for &(s, e) in ivs {
                    if e <= s {
                        continue;
                    }
                    let i0 = coords.partition_point(|&c| c < s);
                    let i1 = coords.partition_point(|&c| c < e);
                    for idx in i0..i1 {
                        if let Some(seg) = segs.get_mut(idx) {
                            seg.in_main = true;
                        }
                    }
                }
            }
        }

        // Map each file's physical extents to unique elementary segments on `dev`.
        let mut file_segments: Vec<Vec<(u64, usize)>> = Vec::with_capacity(self.files.len());
        let mut fallback_counts: BTreeMap<FileIdentity, usize> = BTreeMap::new();
        let mut inode_counts: BTreeMap<FileIdentity, usize> = BTreeMap::new();
        for f in &self.files {
            if f.allocated_bytes > 0 {
                *inode_counts.entry(f.file_id.clone()).or_insert(0) += 1;
            }
            if !f.spans.is_empty() {
                let mut seen: BTreeSet<(u64, usize)> = BTreeSet::new();
                for sp in &f.spans {
                    if sp.end <= sp.start {
                        continue;
                    }
                    if let (Some(coords), Some(segs)) =
                        (dev_coords.get(&sp.dev), dev_segments.get_mut(&sp.dev))
                    {
                        let i0 = coords.partition_point(|&c| c < sp.start);
                        let i1 = coords.partition_point(|&c| c < sp.end);
                        for idx in i0..i1 {
                            if idx < segs.len() {
                                if sp.shared_flag {
                                    segs[idx].flagged_shared = true;
                                }
                                if seen.insert((sp.dev, idx)) {
                                    segs[idx].cover_count += 1;
                                }
                            }
                        }
                    }
                }
                file_segments.push(seen.into_iter().collect());
            } else {
                file_segments.push(Vec::new());
                if f.allocated_bytes > 0 {
                    *fallback_counts.entry(f.file_id.clone()).or_insert(0) += 1;
                }
            }
        }

        let mut claimed_segments: BTreeSet<(u64, usize)> = BTreeSet::new();
        let mut claimed_fallback: BTreeSet<FileIdentity> = BTreeSet::new();
        let mut seen_logical_files: BTreeSet<FileIdentity> = BTreeSet::new();
        let mut total_unique = 0u64;
        let mut total_shared = 0u64;
        let mut total_shared_main = 0u64;
        let mut total_deduped = 0u64;
        let mut total_logical_deduped = 0u64;

        for (idx, f) in self.files.iter().enumerate() {
            if seen_logical_files.insert(f.file_id.clone()) {
                total_logical_deduped += f.logical_bytes;
            }
            let bucket = &mut per_bucket[f.bucket_id];
            if !file_segments[idx].is_empty() {
                let inode_count = *inode_counts.get(&f.file_id).unwrap_or(&1);
                let external_hardlink = f.nlink > inode_count as u64;
                let in_main_inode = self.main_inodes.contains(&f.file_id);
                for &(dev, seg_idx) in &file_segments[idx] {
                    let seg = &dev_segments[&dev][seg_idx];
                    let bytes = seg.len;
                    let in_main = seg.in_main || in_main_inode;
                    let shared_any =
                        seg.cover_count > 1 || in_main || seg.flagged_shared || external_hardlink;
                    if shared_any {
                        bucket.shared_allocated_bytes += bytes;
                        if in_main {
                            bucket.shared_with_main_bytes += bytes;
                        }
                    } else {
                        bucket.unique_allocated_bytes += bytes;
                    }
                    if claimed_segments.insert((dev, seg_idx)) {
                        bucket.deduped_allocated_bytes += bytes;
                        total_deduped += bytes;
                        if in_main {
                            total_shared_main += bytes;
                        }
                        if shared_any {
                            total_shared += bytes;
                        } else {
                            total_unique += bytes;
                        }
                    }
                }
            } else if f.allocated_bytes > 0 {
                let count = *fallback_counts.get(&f.file_id).unwrap_or(&1);
                let in_main = self.main_inodes.contains(&f.file_id);
                let external_hardlink = f.nlink > count as u64;
                let shared_any = count > 1 || in_main || external_hardlink;
                if shared_any {
                    bucket.shared_allocated_bytes += f.allocated_bytes;
                    if in_main {
                        bucket.shared_with_main_bytes += f.allocated_bytes;
                    }
                } else {
                    bucket.unique_allocated_bytes += f.allocated_bytes;
                }
                if claimed_fallback.insert(f.file_id.clone()) {
                    bucket.deduped_allocated_bytes += f.allocated_bytes;
                    total_deduped += f.allocated_bytes;
                    if in_main {
                        total_shared_main += f.allocated_bytes;
                    }
                    if shared_any {
                        total_shared += f.allocated_bytes;
                    } else {
                        total_unique += f.allocated_bytes;
                    }
                }
            }
        }

        let mut total_logical_raw = 0u64;
        let mut total_allocated_raw = 0u64;
        for b in &self.buckets {
            total_logical_raw += b.logical_bytes;
            total_allocated_raw += b.raw_allocated_bytes;
        }

        let partial = !self.inaccessible_paths.is_empty();
        let confidence = if self.block_accounting_unsupported
            || (partial && !self.any_file_scanned)
        {
            "unknown"
        } else if partial || self.fiemap_unsupported || self.fiemap_unknown_extents {
            "estimate"
        } else {
            "exact"
        };

        let sharing_accounting = if self.block_accounting_unsupported {
            "logical_only_blocks_unsupported"
        } else if self.fiemap_unsupported {
            "hardlink_only_fiemap_unsupported"
        } else if self.fiemap_unknown_extents {
            "fiemap_partial_unknown_extents"
        } else {
            "fiemap_extents_and_inodes"
        };

        let totals = TotalsSummary {
            logical_bytes_raw: total_logical_raw,
            logical_bytes_deduped: total_logical_deduped,
            allocated_bytes_raw: total_allocated_raw,
            allocated_bytes_deduped: total_deduped,
            unique_allocated_bytes: total_unique,
            shared_allocated_bytes: total_shared,
            shared_with_main_bytes: total_shared_main,
            confidence,
            sharing_accounting,
            partial,
        };
        (per_bucket, totals)
    }
}

fn file_identity_from_meta(path: &Path, meta: &fs::Metadata) -> FileIdentity {
    #[cfg(unix)]
    {
        let _ = path;
        use std::os::unix::fs::MetadataExt;
        FileIdentity::Inode {
            dev: meta.dev(),
            ino: meta.ino(),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        FileIdentity::Path(canonical_or_raw(path))
    }
}

struct TotalsSummary {
    logical_bytes_raw: u64,
    logical_bytes_deduped: u64,
    allocated_bytes_raw: u64,
    allocated_bytes_deduped: u64,
    unique_allocated_bytes: u64,
    shared_allocated_bytes: u64,
    shared_with_main_bytes: u64,
    confidence: &'static str,
    sharing_accounting: &'static str,
    partial: bool,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug)]
struct ExtentPiece {
    physical: u64,
    len: u64,
    shared: bool,
}

#[cfg(target_os = "linux")]
enum FiemapProbe {
    Ok {
        extents: Vec<ExtentPiece>,
        has_unknown: bool,
    },
    Unsupported,
    Unknown,
    Error(String),
}

#[cfg(target_os = "linux")]
fn probe_fiemap_extents(path: &Path, _dev: u64) -> FiemapProbe {
    use std::os::unix::io::AsRawFd;

    const FS_IOC_FIEMAP: libc::Ioctl = 0xC020_660B as libc::Ioctl;
    const FIEMAP_EXTENT_LAST: u32 = 0x0001;
    const FIEMAP_EXTENT_UNKNOWN: u32 = 0x0002;
    const FIEMAP_EXTENT_DELALLOC: u32 = 0x0004;
    const FIEMAP_EXTENT_SHARED: u32 = 0x2000;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct FiemapExtent {
        fe_logical: u64,
        fe_physical: u64,
        fe_length: u64,
        fe_reserved64: [u64; 2],
        fe_flags: u32,
        fe_reserved: [u32; 3],
    }

    #[repr(C)]
    struct FiemapReq {
        fm_start: u64,
        fm_length: u64,
        fm_flags: u32,
        fm_mapped_extents: u32,
        fm_extent_count: u32,
        fm_reserved: u32,
        fm_extents: [FiemapExtent; 32],
    }

    let file = match fs::File::open(path) {
        Ok(f) => f,
        Err(err) => return FiemapProbe::Error(err.to_string()),
    };

    let mut start = 0u64;
    let mut extents = Vec::new();
    let mut has_unknown = false;
    let mut saw_last = false;

    for _ in 0..256 {
        let mut req = FiemapReq {
            fm_start: start,
            fm_length: u64::MAX - start,
            fm_flags: 0,
            fm_mapped_extents: 0,
            fm_extent_count: 32,
            fm_reserved: 0,
            fm_extents: [FiemapExtent::default(); 32],
        };
        let rc = unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_FIEMAP, &mut req) };
        if rc != 0 {
            let err = std::io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::EOPNOTSUPP) | Some(libc::ENOTTY) | Some(libc::ENOSYS) => {
                    FiemapProbe::Unsupported
                }
                _ if !extents.is_empty() => FiemapProbe::Unknown,
                _ => FiemapProbe::Error(err.to_string()),
            };
        }
        let mapped = (req.fm_mapped_extents as usize).min(32);
        if mapped == 0 {
            saw_last = true;
            break;
        }
        let prev_start = start;
        for ext in &req.fm_extents[..mapped] {
            if (ext.fe_flags & (FIEMAP_EXTENT_UNKNOWN | FIEMAP_EXTENT_DELALLOC)) != 0
                || ext.fe_physical == 0
            {
                has_unknown = true;
            } else {
                extents.push(ExtentPiece {
                    physical: ext.fe_physical,
                    len: ext.fe_length,
                    shared: (ext.fe_flags & FIEMAP_EXTENT_SHARED) != 0,
                });
            }
            if (ext.fe_flags & FIEMAP_EXTENT_LAST) != 0 {
                saw_last = true;
            }
            let next_start = ext.fe_logical.saturating_add(ext.fe_length);
            if next_start > start {
                start = next_start;
            }
        }
        if saw_last {
            break;
        }
        if start <= prev_start {
            has_unknown = true;
            break;
        }
    }
    if !saw_last {
        has_unknown = true;
    }

    FiemapProbe::Ok {
        extents,
        has_unknown,
    }
}

/// Computes read-only disk usage from an active daemon [`Store`].
pub fn compute_usage_from_store(store: &Store, opts: &UsageOptions) -> Result<Value, String> {
    compute_usage_core(
        store.root(),
        store.sheaf_dir(),
        store.config(),
        store.records(),
        store.timeline(),
        store.generation().id,
        opts,
    )
}

/// Computes read-only disk usage offline via [`ReadOnlyStore`].
pub fn compute_usage_read_only(store: &ReadOnlyStore, opts: &UsageOptions) -> Result<Value, String> {
    let sheaf_dir = store.root().join(".sheaf");
    compute_usage_core(
        store.root(),
        &sheaf_dir,
        store.config(),
        store.records(),
        store.timeline(),
        store.generation().id,
        opts,
    )
}

fn bucket_json(bucket: &BucketRaw, summary: &BucketSummary, extra: Option<Value>) -> Value {
    let mut obj = json!({
        "file_count": summary.file_count,
        "logical_bytes": summary.logical_bytes,
        "allocated_bytes": summary.raw_allocated_bytes,
        "unique_allocated_bytes": summary.unique_allocated_bytes,
        "shared_allocated_bytes": summary.shared_allocated_bytes,
        "shared_with_main_bytes": summary.shared_with_main_bytes,
        "deduped_allocated_bytes": summary.deduped_allocated_bytes,
        "path": bucket.path.as_ref().map(|p| p.display().to_string()),
    });
    if let (Some(map), Some(Value::Object(ex))) = (obj.as_object_mut(), extra) {
        for (k, v) in ex {
            map.insert(k, v);
        }
    }
    obj
}

fn compute_usage_core(
    repo_root: &Path,
    sheaf_dir: &Path,
    config: &StoreConfig,
    records: &[WalRecord],
    timeline: &Timeline,
    active_gen_id: u64,
    opts: &UsageOptions,
) -> Result<Value, String> {
    let active = active_views(records);
    let history_views = all_views_history(records);

    if let Some(ref view_name) = opts.view {
        let exists_active = active.contains_key(view_name);
        let exists_hist = history_views.iter().any(|v| &v.meta.name == view_name);
        if !exists_active && !exists_hist {
            return Err(format!("unknown view {view_name:?}"));
        }
    }

    let mut ctx = ScanContext::new(repo_root.to_path_buf());
    let view_renames: BTreeMap<u32, BTreeMap<PathBuf, PathBuf>> =
        if let Ok(m_paths) = timeline.path_state(0) {
            active
                .values()
                .map(|meta| {
                    let mut map = BTreeMap::new();
                    if let Ok(v_paths) = timeline.path_state(meta.id) {
                        for (fid, v_entry) in v_paths.iter() {
                            if let Some(m_rel) = m_paths.path_of(fid) {
                                if m_rel != &v_entry.path {
                                    map.insert(
                                        sheaf_core::path_policy::join_rel_path(
                                            Path::new(""),
                                            &v_entry.path,
                                        ),
                                        sheaf_core::path_policy::join_rel_path(
                                            Path::new(""),
                                            m_rel,
                                        ),
                                    );
                                }
                            }
                        }
                    }
                    (meta.id, map)
                })
                .collect()
        } else {
            BTreeMap::new()
        };

    // 1. Scan active Views (never counting main checkout files as View usage!).
    let mut active_view_entries: Vec<(ViewMeta, usize)> = Vec::new();
    let mut known_active_roots: BTreeSet<PathBuf> = BTreeSet::new();
    for meta in active.values() {
        known_active_roots.insert(canonical_or_raw(&meta.root));
        if !opts.include_views {
            continue;
        }
        if opts.view.as_ref().is_some_and(|v| v != &meta.name) {
            continue;
        }
        let bid = ctx.alloc_bucket(format!("view:{}", meta.name), Some(meta.root.clone()));
        ctx.scan_tree(
            &meta.root,
            bid,
            Some(&meta.root),
            view_renames.get(&meta.id),
            None,
        );
        active_view_entries.push((meta.clone(), bid));
    }

    // 2. Scan untracked View directories (in `.sheaf/views/` and dedicated out-of-store views parent).
    let mut untracked_view_entries: Vec<(PathBuf, usize)> = Vec::new();
    if opts.include_views && opts.view.is_none() {
        let mut candidate_parents = BTreeSet::new();
        let default_views_dir = sheaf_dir.join("views");
        match fs::symlink_metadata(&default_views_dir) {
            Ok(m) if !m.file_type().is_symlink() && m.is_dir() => {
                candidate_parents.insert(default_views_dir.clone());
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => ctx.record_inaccessible(&default_views_dir, &err),
        }
        let sample_custom = resolve_view_root(repo_root, &config.views.root, "__sheaf_probe__");
        if let Some(parent) = sample_custom.parent() {
            match fs::symlink_metadata(parent) {
                Ok(m) if !m.file_type().is_symlink() && m.is_dir() => {
                    if canonical_or_raw(parent) != canonical_or_raw(repo_root)
                        && parent
                            .parent()
                            .is_some_and(|gp| canonical_or_raw(gp) != canonical_or_raw(parent))
                        && canonical_or_raw(parent) != canonical_or_raw(&std::env::temp_dir())
                        && repo_root
                            .parent()
                            .is_none_or(|rp| canonical_or_raw(parent) != canonical_or_raw(rp))
                    {
                        candidate_parents.insert(parent.to_path_buf());
                    }
                }
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => ctx.record_inaccessible(parent, &err),
            }
        }

        let mut seen_untracked_roots = BTreeSet::new();
        for parent in candidate_parents {
            match fs::read_dir(&parent) {
                Ok(rd) => {
                    for item in rd {
                        match item {
                            Ok(entry) => {
                                let child = entry.path();
                                let cmeta = match fs::symlink_metadata(&child) {
                                    Ok(m) => m,
                                    Err(err) => {
                                        ctx.record_inaccessible(&child, &err);
                                        continue;
                                    }
                                };
                                // Never follow symlinks inside `.sheaf/views/` or custom views root!
                                if cmeta.file_type().is_symlink() || !cmeta.is_dir() {
                                    continue;
                                }
                                let canon = canonical_or_raw(&child);
                                if known_active_roots.contains(&canon)
                                    || !seen_untracked_roots.insert(canon)
                                {
                                    continue;
                                }
                                let bid = ctx.alloc_bucket(
                                    format!("untracked_view:{}", child.display()),
                                    Some(child.clone()),
                                );
                                ctx.scan_tree(&child, bid, None, None, None);
                                untracked_view_entries.push((child, bid));
                            }
                            Err(err) => ctx.record_inaccessible(&parent, &err),
                        }
                    }
                }
                Err(err) => ctx.record_inaccessible(&parent, &err),
            }
        }
    }

    // 3. Scan `.sheaf/` store & history categories with strict disjoint partitioning.
    let mut hist_buckets: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut staging_sub_buckets: BTreeMap<&'static str, usize> = BTreeMap::new();

    if opts.include_history && opts.view.is_none() {
        let active_gen_dir = sheaf_dir.join(format!("gen-{active_gen_id}"));
        let blobs_dir = active_gen_dir.join("blobs");
        let wal_dir = active_gen_dir.join("wal");
        let derived_dir = sheaf_dir.join("derived");
        let orphans_dir = sheaf_dir.join("ingress").join("orphans");
        let ring_dir = sheaf_dir.join("volatile").join("ring");
        let drafts_dir = sheaf_dir.join("volatile").join("drafts");

        let b_blobs = ctx.alloc_bucket("blobs", Some(blobs_dir.clone()));
        let b_wal = ctx.alloc_bucket("wal_segments", Some(wal_dir.clone()));
        let b_snaps = ctx.alloc_bucket("snapshots", Some(wal_dir.clone()));
        let b_idx = ctx.alloc_bucket("indexes", Some(derived_dir.clone()));
        let b_orphans = ctx.alloc_bucket("orphan_archives", Some(orphans_dir.clone()));
        let b_ring = ctx.alloc_bucket("volatile_ring", Some(ring_dir.clone()));
        let b_drafts = ctx.alloc_bucket("volatile_drafts", Some(drafts_dir.clone()));
        let b_txn = ctx.alloc_bucket("txn_staging", None);
        let b_inact = ctx.alloc_bucket("inactive_generations", None);
        let b_other = ctx.alloc_bucket("other_store", Some(sheaf_dir.to_path_buf()));

        hist_buckets.insert("blobs", b_blobs);
        hist_buckets.insert("wal_segments", b_wal);
        hist_buckets.insert("snapshots", b_snaps);
        hist_buckets.insert("indexes", b_idx);
        hist_buckets.insert("inactive_generations", b_inact);
        hist_buckets.insert("other_store", b_other);

        staging_sub_buckets.insert("orphan_archives", b_orphans);
        staging_sub_buckets.insert("volatile_ring", b_ring);
        staging_sub_buckets.insert("volatile_drafts", b_drafts);
        staging_sub_buckets.insert("txn_staging", b_txn);

        ctx.scan_tree(&blobs_dir, b_blobs, None, None, None);

        // Partition `wal_dir`: snapshot-*.bin vs wal segments/control files.
        match fs::symlink_metadata(&wal_dir) {
            Ok(wm) if !wm.file_type().is_symlink() && wm.is_dir() => match fs::read_dir(&wal_dir) {
                Ok(rd) => {
                    for item in rd {
                        match item {
                            Ok(entry) => {
                                let p = entry.path();
                                let name = entry.file_name().to_string_lossy().into_owned();
                                let target_bid = if name.starts_with("snapshot-")
                                    && name.ends_with(".bin")
                                {
                                    b_snaps
                                } else {
                                    b_wal
                                };
                                match fs::symlink_metadata(&p) {
                                    Ok(m) if m.file_type().is_symlink() => {}
                                    Ok(m) if m.is_file() => {
                                        ctx.record_regular_file(&p, &m, target_bid, None, None);
                                    }
                                    Ok(m) if m.is_dir() => {
                                        ctx.scan_tree(&p, target_bid, None, None, None);
                                    }
                                    Ok(_) => {}
                                    Err(err) => ctx.record_inaccessible(&p, &err),
                                }
                            }
                            Err(err) => ctx.record_inaccessible(&wal_dir, &err),
                        }
                    }
                }
                Err(err) => ctx.record_inaccessible(&wal_dir, &err),
            },
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => ctx.record_inaccessible(&wal_dir, &err),
        }

        ctx.scan_tree(&derived_dir, b_idx, None, None, None);
        ctx.scan_tree(&orphans_dir, b_orphans, None, None, None);
        ctx.scan_tree(&ring_dir, b_ring, None, None, None);
        ctx.scan_tree(&drafts_dir, b_drafts, None, None, None);

        // `.sheaf-txn-*` staging dirs live directly under repo_root (skip symlinks!).
        match fs::read_dir(repo_root) {
            Ok(rd) => {
                for item in rd {
                    match item {
                        Ok(entry) => {
                            let name = entry.file_name().to_string_lossy().into_owned();
                            if name.starts_with(".sheaf-txn-") {
                                ctx.scan_tree(&entry.path(), b_txn, None, None, None);
                            }
                        }
                        Err(err) => ctx.record_inaccessible(repo_root, &err),
                    }
                }
            }
            Err(err) => ctx.record_inaccessible(repo_root, &err),
        }

        // Scan inactive `gen-<id>` directories and remaining top-level entries inside `.sheaf/`
        // (excluding `.sheaf/views/` completely so View files are never counted under store history).
        let active_gen_name = format!("gen-{active_gen_id}");
        match fs::read_dir(sheaf_dir) {
            Ok(rd) => {
                for item in rd {
                    match item {
                        Ok(entry) => {
                            let name = entry.file_name().to_string_lossy().into_owned();
                            let p = entry.path();
                            if name == "views" || name == "derived" {
                                continue;
                            }
                            if name == active_gen_name {
                                // Count only non-blobs/non-wal files (e.g., GENERATION, rules).
                                let mut excl = BTreeSet::new();
                                excl.insert(blobs_dir.clone());
                                excl.insert(wal_dir.clone());
                                ctx.scan_tree(&p, b_other, None, None, Some(&excl));
                                continue;
                            }
                            if name.starts_with("gen-") {
                                ctx.scan_tree(&p, b_inact, None, None, None);
                                continue;
                            }
                            if name == "ingress" {
                                let mut excl = BTreeSet::new();
                                excl.insert(orphans_dir.clone());
                                ctx.scan_tree(&p, b_other, None, None, Some(&excl));
                                continue;
                            }
                            if name == "volatile" {
                                let mut excl = BTreeSet::new();
                                excl.insert(ring_dir.clone());
                                excl.insert(drafts_dir.clone());
                                ctx.scan_tree(&p, b_other, None, None, Some(&excl));
                                continue;
                            }
                            match fs::symlink_metadata(&p) {
                                Ok(m) if m.file_type().is_symlink() => {}
                                Ok(m) if m.is_file() => {
                                    ctx.record_regular_file(&p, &m, b_other, None, None);
                                }
                                Ok(m) if m.is_dir() => {
                                    ctx.scan_tree(&p, b_other, None, None, None);
                                }
                                Ok(_) => {}
                                Err(err) => ctx.record_inaccessible(&p, &err),
                            }
                        }
                        Err(err) => ctx.record_inaccessible(sheaf_dir, &err),
                    }
                }
            }
            Err(err) => ctx.record_inaccessible(sheaf_dir, &err),
        }
    }

    let (summaries, totals) = ctx.summarize();

    // Format Views response.
    let active_views_json: Vec<Value> = active_view_entries
        .into_iter()
        .map(|(meta, bid)| {
            let bucket = &ctx.buckets[bid];
            let sum = &summaries[bid];
            let out_of_store = !meta.root.starts_with(sheaf_dir);
            bucket_json(
                bucket,
                sum,
                Some(json!({
                    "name": meta.name,
                    "view_id": meta.id,
                    "view_uid": meta.view_uid,
                    "policy": meta.policy.as_str(),
                    "lifecycle_state": meta.lifecycle_state.as_str(),
                    "out_of_store": out_of_store,
                })),
            )
        })
        .collect();

    let untracked_views_json: Vec<Value> = untracked_view_entries
        .into_iter()
        .map(|(path, bid)| {
            let dir_name = path
                .file_name()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default();
            bucket_json(
                &ctx.buckets[bid],
                &summaries[bid],
                Some(json!({ "name": dir_name })),
            )
        })
        .collect();

    let active_uids: BTreeSet<&str> = active.values().map(|v| v.view_uid.as_str()).collect();
    let active_ids: BTreeSet<u32> = active.values().map(|v| v.id).collect();
    let dropped_views_json: Vec<Value> = history_views
        .into_iter()
        .filter(|v| {
            !v.active
                && !active_uids.contains(v.meta.view_uid.as_str())
                && !active_ids.contains(&v.meta.id)
        })
        .filter(|v| opts.view.as_ref().is_none_or(|name| name == &v.meta.name))
        .map(|v| {
            let residual = fs::symlink_metadata(&v.meta.root).is_ok();
            json!({
                "name": v.meta.name,
                "view_id": v.meta.id,
                "view_uid": v.meta.view_uid,
                "dropped_at_lsn": v.dropped_at_lsn,
                "lifecycle_state": v.meta.lifecycle_state.as_str(),
                "root": v.meta.root.display().to_string(),
                "on_disk_logical_bytes": 0,
                "on_disk_allocated_bytes": 0,
                "still_present_on_disk": residual,
                "history_retained": true,
                "note": if residual {
                    "WAL marks view dropped, but directory still exists on disk"
                } else {
                    "directory removed; Sheets and blobs remain searchable in store history"
                },
            })
        })
        .collect();

    // Format History / Store response.
    let history_json = if opts.include_history && opts.view.is_none() {
        let mut categories = serde_json::Map::new();
        for (label, &bid) in &hist_buckets {
            categories.insert(
                (*label).to_owned(),
                bucket_json(&ctx.buckets[bid], &summaries[bid], None),
            );
        }

        // Combined `recoverable_staging` with nested sub-buckets.
        let mut st_file_count = 0u64;
        let mut st_logical = 0u64;
        let mut st_raw_alloc = 0u64;
        let mut st_unique = 0u64;
        let mut st_shared = 0u64;
        let mut st_deduped = 0u64;
        let mut sub_map = serde_json::Map::new();
        for (sub_label, &bid) in &staging_sub_buckets {
            let sum = &summaries[bid];
            st_file_count += sum.file_count;
            st_logical += sum.logical_bytes;
            st_raw_alloc += sum.raw_allocated_bytes;
            st_unique += sum.unique_allocated_bytes;
            st_shared += sum.shared_allocated_bytes;
            st_deduped += sum.deduped_allocated_bytes;
            sub_map.insert(
                (*sub_label).to_owned(),
                bucket_json(&ctx.buckets[bid], sum, None),
            );
        }
        categories.insert(
            "recoverable_staging".to_owned(),
            json!({
                "file_count": st_file_count,
                "logical_bytes": st_logical,
                "allocated_bytes": st_raw_alloc,
                "unique_allocated_bytes": st_unique,
                "shared_allocated_bytes": st_shared,
                "deduped_allocated_bytes": st_deduped,
                "sub_buckets": Value::Object(sub_map),
            }),
        );
        Value::Object(categories)
    } else {
        Value::Null
    };

    Ok(json!({
        "root": root_json(repo_root),
        "read_only": true,
        "confidence": totals.confidence,
        "sharing_accounting": totals.sharing_accounting,
        "partial": totals.partial,
        "inaccessible_paths": ctx.inaccessible_paths,
        "totals": {
            "logical_bytes_raw": totals.logical_bytes_raw,
            "logical_bytes_deduped": totals.logical_bytes_deduped,
            "allocated_bytes_raw": totals.allocated_bytes_raw,
            "allocated_bytes_deduped": totals.allocated_bytes_deduped,
            "unique_allocated_bytes": totals.unique_allocated_bytes,
            "shared_allocated_bytes": totals.shared_allocated_bytes,
            "shared_with_main_bytes": totals.shared_with_main_bytes,
        },
        "views": if opts.include_views {
            json!({
                "active": active_views_json,
                "untracked_view_dirs": untracked_views_json,
                "dropped_in_history": dropped_views_json,
            })
        } else {
            Value::Null
        },
        "history": history_json,
    }))
}

fn canonical_or_raw(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Seek, SeekFrom, Write};
    use tempfile::TempDir;

    #[test]
    fn extent_and_hardlink_dedup_prevents_double_counting() {
        let mut ctx = ScanContext::new(PathBuf::from("/tmp/repo"));
        let b0 = ctx.alloc_bucket("view:a", None);
        let b1 = ctx.alloc_bucket("view:b", None);
        // Simulate two reflinked files sharing extent [1000, 5096) with main checkout.
        ctx.any_file_scanned = true;
        ctx.main_intervals.insert(1, vec![(1000, 5096)]);
        ctx.buckets[b0].file_count = 1;
        ctx.buckets[b0].logical_bytes = 4096;
        ctx.buckets[b0].raw_allocated_bytes = 4096;
        ctx.buckets[b1].file_count = 1;
        ctx.buckets[b1].logical_bytes = 4096;
        ctx.buckets[b1].raw_allocated_bytes = 4096;
        ctx.files.push(ScannedFile {
            bucket_id: b0,
            #[cfg(unix)]
            file_id: FileIdentity::Inode { dev: 1, ino: 101 },
            #[cfg(not(unix))]
            file_id: FileIdentity::Path(PathBuf::from("a/f")),
            logical_bytes: 4096,
            allocated_bytes: 4096,
            nlink: 1,
            spans: vec![ExtentSpan {
                dev: 1,
                start: 1000,
                end: 5096,
                shared_flag: true,
            }],
        });
        ctx.files.push(ScannedFile {
            bucket_id: b1,
            #[cfg(unix)]
            file_id: FileIdentity::Inode { dev: 1, ino: 102 },
            #[cfg(not(unix))]
            file_id: FileIdentity::Path(PathBuf::from("b/f")),
            logical_bytes: 4096,
            allocated_bytes: 4096,
            nlink: 1,
            spans: vec![ExtentSpan {
                dev: 1,
                start: 1000,
                end: 5096,
                shared_flag: true,
            }],
        });

        let (sums, totals) = ctx.summarize();
        assert_eq!(totals.allocated_bytes_raw, 8192);
        assert_eq!(totals.allocated_bytes_deduped, 4096);
        assert_eq!(totals.logical_bytes_deduped, 8192);
        assert_eq!(totals.shared_allocated_bytes, 4096);
        assert_eq!(totals.shared_with_main_bytes, 4096);
        assert_eq!(totals.unique_allocated_bytes, 0);
        assert_eq!(totals.confidence, "exact");
        assert_eq!(sums[b0].shared_allocated_bytes, 4096);
        assert_eq!(sums[b1].deduped_allocated_bytes, 0);
    }

    #[test]
    fn sparse_file_reports_logical_vs_smaller_allocated_bytes() {
        let dir = TempDir::new().unwrap();
        let fpath = dir.path().join("sparse.bin");
        {
            let mut f = fs::File::create(&fpath).unwrap();
            f.seek(SeekFrom::Start(4 * 1024 * 1024)).unwrap();
            f.write_all(b"end").unwrap();
        }
        let mut ctx = ScanContext::new(dir.path().to_path_buf());
        let b = ctx.alloc_bucket("sparse", Some(dir.path().to_path_buf()));
        ctx.scan_tree(dir.path(), b, None, None, None);
        let (_, totals) = ctx.summarize();
        assert_eq!(totals.logical_bytes_raw, 4 * 1024 * 1024 + 3);
        assert!(
            totals.allocated_bytes_raw < totals.logical_bytes_raw,
            "sparse file should have allocated ({}) < logical ({})",
            totals.allocated_bytes_raw,
            totals.logical_bytes_raw
        );
    }

    #[test]
    fn partial_unreadable_sets_estimate_confidence() {
        let mut ctx = ScanContext::new(PathBuf::from("/tmp/repo"));
        let b = ctx.alloc_bucket("blobs", None);
        ctx.any_file_scanned = true;
        ctx.buckets[b].file_count = 1;
        ctx.buckets[b].logical_bytes = 512;
        ctx.buckets[b].raw_allocated_bytes = 512;
        ctx.files.push(ScannedFile {
            bucket_id: b,
            #[cfg(unix)]
            file_id: FileIdentity::Inode { dev: 1, ino: 201 },
            #[cfg(not(unix))]
            file_id: FileIdentity::Path(PathBuf::from("ok")),
            logical_bytes: 512,
            allocated_bytes: 512,
            nlink: 1,
            spans: vec![ExtentSpan {
                dev: 1,
                start: 42,
                end: 554,
                shared_flag: false,
            }],
        });
        ctx.record_inaccessible(Path::new("/tmp/repo/.sheaf/secret"), &"permission denied");
        let (_, totals) = ctx.summarize();
        assert!(totals.partial);
        assert_eq!(totals.confidence, "estimate");
    }

    #[test]
    fn overlapping_partial_extents_and_shared_flags_dedup_accurately() {
        let mut ctx = ScanContext::new(PathBuf::from("/tmp/repo"));
        let b0 = ctx.alloc_bucket("view:a", None);
        let b1 = ctx.alloc_bucket("view:b", None);
        ctx.any_file_scanned = true;
        ctx.buckets[b0].file_count = 1;
        ctx.buckets[b0].logical_bytes = 8192;
        ctx.buckets[b0].raw_allocated_bytes = 8192;
        ctx.buckets[b1].file_count = 2;
        ctx.buckets[b1].logical_bytes = 12288;
        ctx.buckets[b1].raw_allocated_bytes = 12288;

        // File 1: single 8192-byte extent [1000, 9192).
        ctx.files.push(ScannedFile {
            bucket_id: b0,
            #[cfg(unix)]
            file_id: FileIdentity::Inode { dev: 1, ino: 10 },
            #[cfg(not(unix))]
            file_id: FileIdentity::Path(PathBuf::from("a/f1")),
            logical_bytes: 8192,
            allocated_bytes: 8192,
            nlink: 1,
            spans: vec![ExtentSpan {
                dev: 1,
                start: 1000,
                end: 9192,
                shared_flag: false,
            }],
        });
        // File 2 (partial reflink + private extent): overlaps [1000, 5096) + private [20000, 24096).
        ctx.files.push(ScannedFile {
            bucket_id: b1,
            #[cfg(unix)]
            file_id: FileIdentity::Inode { dev: 1, ino: 11 },
            #[cfg(not(unix))]
            file_id: FileIdentity::Path(PathBuf::from("b/f2")),
            logical_bytes: 8192,
            allocated_bytes: 8192,
            nlink: 1,
            spans: vec![
                ExtentSpan {
                    dev: 1,
                    start: 1000,
                    end: 5096,
                    shared_flag: true,
                },
                ExtentSpan {
                    dev: 1,
                    start: 20000,
                    end: 24096,
                    shared_flag: false,
                },
            ],
        });
        // File 3: FIEMAP_EXTENT_SHARED even without matching main extent path (renamed reflink).
        ctx.files.push(ScannedFile {
            bucket_id: b1,
            #[cfg(unix)]
            file_id: FileIdentity::Inode { dev: 1, ino: 12 },
            #[cfg(not(unix))]
            file_id: FileIdentity::Path(PathBuf::from("b/renamed")),
            logical_bytes: 4096,
            allocated_bytes: 4096,
            nlink: 1,
            spans: vec![ExtentSpan {
                dev: 1,
                start: 30000,
                end: 34096,
                shared_flag: true,
            }],
        });

        let (_sums, totals) = ctx.summarize();
        assert_eq!(totals.allocated_bytes_raw, 20480);
        // [1000..5096]=4096 + [5096..9192]=4096 + [20000..24096]=4096 + [30000..34096]=4096 = 16384
        assert_eq!(totals.allocated_bytes_deduped, 16384);
        assert_eq!(totals.shared_allocated_bytes, 8192);
        assert_eq!(totals.unique_allocated_bytes, 8192);
        // M13: all three inodes contribute full logical sizes.
        assert_eq!(totals.logical_bytes_deduped, 20480);
    }

    #[test]
    fn usage_skips_symlink_view_dirs_and_preserves_reused_view_drop_history() {
        use std::sync::Arc;
        use sheaf_store::fs::RealFs;
        use sheaf_store::record::Record;
        use sheaf_store::store::Store;

        let dir = TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();
        fs::write(root.join("main.txt"), "MAIN_CONTENT\n").unwrap();
        let mut store = Store::init(Arc::new(RealFs), &root).unwrap();

        // Spawn "review", then drop it.
        let r1 = root.join(".sheaf/views/review");
        fs::create_dir_all(&r1).unwrap();
        store
            .publish_metadata(Record::ViewSpawn {
                view: 1,
                name: "review".to_owned(),
                parent: 0,
                at_lsn: store.timeline().last_lsn(),
                root: r1.display().to_string(),
            })
            .unwrap();
        let _ = fs::remove_dir_all(&r1);
        store
            .publish_metadata(Record::ViewDrop {
                view: 1,
                name: "review".to_owned(),
            })
            .unwrap();

        // Spawn a new active View also named "review" (reused name).
        store
            .publish_metadata(Record::ViewSpawn {
                view: 2,
                name: "review".to_owned(),
                parent: 0,
                at_lsn: store.timeline().last_lsn(),
                root: r1.display().to_string(),
            })
            .unwrap();
        fs::create_dir_all(&r1).unwrap();
        fs::write(r1.join("new.txt"), "hi").unwrap();

        // Place a symlink under .sheaf/views/ pointing to main repo root (M10).
        #[cfg(unix)]
        std::os::unix::fs::symlink(&root, root.join(".sheaf/views/escape-link")).unwrap();

        let u = compute_usage_from_store(&store, &UsageOptions::default()).unwrap();
        let dropped = u["views"]["dropped_in_history"].as_array().unwrap();
        assert_eq!(dropped.len(), 1, "older dropped view must still appear: {u}");
        assert_eq!(dropped[0]["view_id"], json!(1));
        let untracked = u["views"]["untracked_view_dirs"].as_array().unwrap();
        assert!(
            !untracked.iter().any(|d| d["name"] == "escape-link"),
            "symlinked view dir must not be followed into main: {u}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn hardlinked_main_file_in_view_counts_as_shared_with_main() {
        use std::sync::Arc;
        use sheaf_store::fs::RealFs;
        use sheaf_store::record::Record;
        use sheaf_store::store::Store;

        let dir = TempDir::new().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let payload = vec![b'A'; 8192];
        fs::write(root.join("shared.bin"), &payload).unwrap();
        let mut store = Store::init(Arc::new(RealFs), &root).unwrap();

        let view_root = root.join(".sheaf/views/hl-view");
        fs::create_dir_all(&view_root).unwrap();
        store
            .publish_metadata(Record::ViewSpawn {
                view: 1,
                name: "hl-view".to_owned(),
                parent: 0,
                at_lsn: store.timeline().last_lsn(),
                root: view_root.display().to_string(),
            })
            .unwrap();
        fs::hard_link(root.join("shared.bin"), view_root.join("shared.bin")).unwrap();

        let u = compute_usage_from_store(
            &store,
            &UsageOptions {
                include_views: true,
                include_history: false,
                view: Some("hl-view".to_owned()),
            },
        )
        .unwrap();
        let view_entry = &u["views"]["active"][0];
        assert_eq!(view_entry["unique_allocated_bytes"], json!(0), "{u}");
        let shared = view_entry["shared_allocated_bytes"].as_u64().unwrap();
        assert!(shared > 0, "expected shared_allocated_bytes > 0: {u}");
        assert_eq!(view_entry["shared_with_main_bytes"], json!(shared), "{u}");
    }

    #[test]
    fn hardlink_only_fallback_counts_main_hardlink_as_shared_with_main() {
        let mut ctx = ScanContext::new(PathBuf::from("/tmp/repo"));
        let b0 = ctx.alloc_bucket("view:hl", None);
        ctx.any_file_scanned = true;
        ctx.fiemap_unsupported = true;
        ctx.buckets[b0].file_count = 1;
        ctx.buckets[b0].logical_bytes = 4096;
        ctx.buckets[b0].raw_allocated_bytes = 4096;
        #[cfg(unix)]
        let fid = FileIdentity::Inode { dev: 7, ino: 42 };
        #[cfg(not(unix))]
        let fid = FileIdentity::Path(PathBuf::from("hl/f"));
        ctx.main_inodes.insert(fid.clone());
        ctx.files.push(ScannedFile {
            bucket_id: b0,
            file_id: fid,
            logical_bytes: 4096,
            allocated_bytes: 4096,
            nlink: 2,
            spans: Vec::new(),
        });

        let (sums, totals) = ctx.summarize();
        assert_eq!(totals.confidence, "estimate");
        assert_eq!(totals.sharing_accounting, "hardlink_only_fiemap_unsupported");
        assert_eq!(sums[b0].unique_allocated_bytes, 0);
        assert_eq!(sums[b0].shared_allocated_bytes, 4096);
        assert_eq!(sums[b0].shared_with_main_bytes, 4096);
        assert_eq!(totals.unique_allocated_bytes, 0);
        assert_eq!(totals.shared_allocated_bytes, 4096);
        assert_eq!(totals.shared_with_main_bytes, 4096);
    }
}
