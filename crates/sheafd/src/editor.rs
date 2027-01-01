//! Editor integration state: §4.7 `DirtyBuffer` hazard registry and §4.8
//! durable pre-save `Draft` buffer capture under `.sheaf/volatile/drafts/`.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sheaf_core::blob::{hash_bytes, hash_hex};
use sheaf_core::dirop::RelPath;
use sheaf_store::fs::Fs;

/// Maximum size of one pre-save draft buffer snapshot (1 MiB).
pub const MAX_DRAFT_BYTES: usize = 1024 * 1024;
/// Maximum retained pre-save snapshots per `(session, path)`.
pub const MAX_DRAFTS_PER_FILE: usize = 20;

/// One active dirty-buffer hazard reported by an editor integration (§4.7).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DirtyHazard {
    pub kind: &'static str,
    pub path: String,
    pub session: String,
}

/// Tracks unsaved editor buffers per integration session so `undo`/`redo`/
/// `rewind` can refuse to clobber dirty buffers unless `--force` is passed.
#[derive(Clone, Debug, Default)]
pub struct DirtyBufferRegistry {
    by_session: BTreeMap<String, BTreeSet<RelPath>>,
}

impl DirtyBufferRegistry {
    /// Replaces the dirty path set for `session`. An empty set clears the
    /// session's entry cleanly.
    pub fn set_session(&mut self, session: String, paths: BTreeSet<RelPath>) -> usize {
        if paths.is_empty() {
            self.by_session.remove(&session);
            0
        } else {
            let n = paths.len();
            self.by_session.insert(session, paths);
            n
        }
    }

    /// Removes all dirty buffer entries for `session`.
    pub fn clear_session(&mut self, session: &str) {
        self.by_session.remove(session);
    }

    /// Returns all `DirtyHazard`s whose path is in `affected`.
    pub fn conflicts_for<'a>(
        &self,
        affected: impl IntoIterator<Item = &'a RelPath>,
    ) -> Vec<DirtyHazard> {
        let target: BTreeSet<&RelPath> = affected.into_iter().collect();
        if target.is_empty() || self.by_session.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for (session, paths) in &self.by_session {
            for p in paths {
                if target.contains(p) {
                    out.push(DirtyHazard {
                        kind: "dirty_buffer",
                        path: p.as_str().to_owned(),
                        session: session.clone(),
                    });
                }
            }
        }
        out
    }

    /// Snapshot of all currently registered dirty buffers (for `status`).
    pub fn all_entries(&self) -> Vec<DirtyHazard> {
        let mut out = Vec::new();
        for (session, paths) in &self.by_session {
            for p in paths {
                out.push(DirtyHazard {
                    kind: "dirty_buffer",
                    path: p.as_str().to_owned(),
                    session: session.clone(),
                });
            }
        }
        out
    }

    pub fn is_empty(&self) -> bool {
        self.by_session.is_empty()
    }

    pub fn len(&self) -> usize {
        self.by_session.values().map(BTreeSet::len).sum()
    }
}

// ---------------------------------------------------------------------------
// §4.8 Pre-save Draft persistence under `.sheaf/volatile/drafts/`
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DraftEntry {
    pub timestamp_ns: u64,
    pub version: Option<u64>,
    pub size: usize,
    pub text: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct DraftFile {
    session: String,
    path: String,
    entries: Vec<DraftEntry>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DraftSummary {
    pub session: String,
    pub path: String,
    pub count: usize,
    pub latest_timestamp_ns: u64,
    pub latest_size: usize,
    pub latest_version: Option<u64>,
    pub preview: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct DraftDetail {
    pub session: String,
    pub path: String,
    pub index: usize,
    pub count: usize,
    pub timestamp_ns: u64,
    pub version: Option<u64>,
    pub size: usize,
    pub text: String,
}

fn drafts_dir(root: &Path) -> PathBuf {
    root.join(".sheaf").join("volatile").join("drafts")
}

fn draft_file_path(root: &Path, session: &str, path: &RelPath) -> PathBuf {
    let key = format!("{session}\0{}", path.as_str());
    let hex = hash_hex(&hash_bytes(key.as_bytes()));
    drafts_dir(root).join(format!("{hex}.json"))
}

fn make_preview(text: &str) -> String {
    let first_line = text
        .lines()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("")
        .trim();
    const MAX_CHARS: usize = 80;
    if first_line.chars().count() > MAX_CHARS {
        let mut s: String = first_line.chars().take(MAX_CHARS).collect();
        s.push('…');
        s
    } else {
        first_line.to_owned()
    }
}

/// Records a pre-save buffer snapshot for `(session, path)`. Deduplicates
/// consecutive identical text snapshots so idle flushes never spam history.
pub fn put_draft(
    fs: &dyn Fs,
    root: &Path,
    session: &str,
    path: &RelPath,
    text: String,
    version: Option<u64>,
    timestamp_ns: u64,
) -> io::Result<DraftSummary> {
    if text.len() > MAX_DRAFT_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("draft exceeds {MAX_DRAFT_BYTES} byte cap"),
        ));
    }
    let dir = drafts_dir(root);
    fs.create_dir_all(&dir)?;
    let file_path = draft_file_path(root, session, path);
    let mut record = match fs.read(&file_path) {
        Ok(bytes) => serde_json::from_slice::<DraftFile>(&bytes).unwrap_or_else(|_| DraftFile {
            session: session.to_owned(),
            path: path.as_str().to_owned(),
            entries: Vec::new(),
        }),
        Err(e) if e.kind() == io::ErrorKind::NotFound => DraftFile {
            session: session.to_owned(),
            path: path.as_str().to_owned(),
            entries: Vec::new(),
        },
        Err(e) => return Err(e),
    };
    let unchanged = record
        .entries
        .last()
        .is_some_and(|last| last.text == text);
    if !unchanged {
        let size = text.len();
        record.entries.push(DraftEntry {
            timestamp_ns,
            version,
            size,
            text,
        });
        if record.entries.len() > MAX_DRAFTS_PER_FILE {
            let drain = record.entries.len() - MAX_DRAFTS_PER_FILE;
            record.entries.drain(0..drain);
        }
        let encoded = serde_json::to_vec(&record)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let tmp = file_path.with_extension("json.tmp");
        fs.write(&tmp, &encoded)?;
        fs.rename(&tmp, &file_path)?;
    }
    let latest = record.entries.last().expect("at least one draft entry");
    Ok(DraftSummary {
        session: record.session,
        path: record.path,
        count: record.entries.len(),
        latest_timestamp_ns: latest.timestamp_ns,
        latest_size: latest.size,
        latest_version: latest.version,
        preview: make_preview(&latest.text),
    })
}

/// Lists all persisted pre-save drafts, optionally filtered by path and/or
/// session, newest first.
pub fn list_drafts(
    fs: &dyn Fs,
    root: &Path,
    filter_path: Option<&RelPath>,
    filter_session: Option<&str>,
) -> io::Result<Vec<DraftSummary>> {
    let dir = drafts_dir(root);
    let entries = match fs.read_dir(&dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for p in entries {
        if p.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Ok(bytes) = fs.read(&p) else { continue };
        let Ok(file) = serde_json::from_slice::<DraftFile>(&bytes) else {
            continue;
        };
        if let Some(s) = filter_session {
            if file.session != s {
                continue;
            }
        }
        if let Some(fp) = filter_path {
            if file.path != fp.as_str() {
                continue;
            }
        }
        let Some(latest) = file.entries.last() else {
            continue;
        };
        out.push(DraftSummary {
            session: file.session,
            path: file.path,
            count: file.entries.len(),
            latest_timestamp_ns: latest.timestamp_ns,
            latest_size: latest.size,
            latest_version: latest.version,
            preview: make_preview(&latest.text),
        });
    }
    out.sort_by(|a, b| b.latest_timestamp_ns.cmp(&a.latest_timestamp_ns));
    Ok(out)
}

/// Retrieves a draft snapshot (`index = 0` is newest) for `path` (and optional
/// `session`; when omitted, selects the session with the newest draft).
pub fn get_draft(
    fs: &dyn Fs,
    root: &Path,
    path: &RelPath,
    session: Option<&str>,
    index: usize,
) -> io::Result<Option<DraftDetail>> {
    if let Some(sess) = session {
        let fp = draft_file_path(root, sess, path);
        let bytes = match fs.read(&fp) {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        let file: DraftFile = serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        return Ok(extract_detail(file, index));
    }
    let dir = drafts_dir(root);
    let entries = match fs.read_dir(&dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut best: Option<DraftFile> = None;
    for p in entries {
        if p.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Ok(bytes) = fs.read(&p) else { continue };
        let Ok(file) = serde_json::from_slice::<DraftFile>(&bytes) else {
            continue;
        };
        if file.path != path.as_str() || file.entries.is_empty() {
            continue;
        }
        let ts = file.entries.last().map(|e| e.timestamp_ns).unwrap_or(0);
        let best_ts = best
            .as_ref()
            .and_then(|b| b.entries.last())
            .map(|e| e.timestamp_ns)
            .unwrap_or(0);
        if best.is_none() || ts > best_ts {
            best = Some(file);
        }
    }
    Ok(best.and_then(|file| extract_detail(file, index)))
}

fn extract_detail(file: DraftFile, index: usize) -> Option<DraftDetail> {
    let count = file.entries.len();
    if index >= count {
        return None;
    }
    // index 0 = newest (last element).
    let entry = file.entries[count - 1 - index].clone();
    Some(DraftDetail {
        session: file.session,
        path: file.path,
        index,
        count,
        timestamp_ns: entry.timestamp_ns,
        version: entry.version,
        size: entry.size,
        text: entry.text,
    })
}

/// Clears saved drafts for `session` (optionally scoped to one `path`).
pub fn clear_drafts(
    fs: &dyn Fs,
    root: &Path,
    session: &str,
    filter_path: Option<&RelPath>,
) -> io::Result<usize> {
    if let Some(path) = filter_path {
        let fp = draft_file_path(root, session, path);
        return match fs.remove_file(&fp) {
            Ok(()) => Ok(1),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(e) => Err(e),
        };
    }
    let dir = drafts_dir(root);
    let entries = match fs.read_dir(&dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    };
    let mut removed = 0usize;
    for p in entries {
        if p.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Ok(bytes) = fs.read(&p) else { continue };
        let Ok(file) = serde_json::from_slice::<DraftFile>(&bytes) else {
            continue;
        };
        if file.session == session && fs.remove_file(&p).is_ok() {
            removed += 1;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sheaf_store::fs::RealFs;

    #[test]
    fn dirty_registry_detects_and_clears_hazards() {
        let mut reg = DirtyBufferRegistry::default();
        let a = RelPath::new("src/a.rs").unwrap();
        let b = RelPath::new("src/b.rs").unwrap();
        reg.set_session("vscode-1".into(), BTreeSet::from([a.clone()]));
        assert_eq!(reg.conflicts_for([&b]).len(), 0);
        let hits = reg.conflicts_for([&a, &b]);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].path, "src/a.rs");
        assert_eq!(hits[0].session, "vscode-1");
        reg.set_session("vscode-1".into(), BTreeSet::new());
        assert!(reg.is_empty());
    }

    #[test]
    fn draft_put_list_get_clear_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let p = RelPath::new("src/main.rs").unwrap();
        let s1 = put_draft(&RealFs, dir.path(), "vscode-1", &p, "v1".into(), Some(1), 100).unwrap();
        assert_eq!(s1.count, 1);
        // Duplicate text is deduplicated.
        let s1_dup =
            put_draft(&RealFs, dir.path(), "vscode-1", &p, "v1".into(), Some(2), 150).unwrap();
        assert_eq!(s1_dup.count, 1);
        let s2 = put_draft(&RealFs, dir.path(), "vscode-1", &p, "v2".into(), Some(3), 200).unwrap();
        assert_eq!(s2.count, 2);

        let listed = list_drafts(&RealFs, dir.path(), Some(&p), None).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].count, 2);

        let newest = get_draft(&RealFs, dir.path(), &p, None, 0).unwrap().unwrap();
        assert_eq!(newest.text, "v2");
        let older = get_draft(&RealFs, dir.path(), &p, None, 1).unwrap().unwrap();
        assert_eq!(older.text, "v1");

        assert_eq!(clear_drafts(&RealFs, dir.path(), "vscode-1", Some(&p)).unwrap(), 1);
        assert!(list_drafts(&RealFs, dir.path(), None, None).unwrap().is_empty());
    }
}
