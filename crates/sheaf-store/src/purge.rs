//! Privacy & Data Removal — same-length redaction, persistent keyed-hash
//! rules, and atomic store-generation switches (`sheaf purge`, design §8.3).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sheaf_core::blob::{BlobHash, hash_bytes};
use sheaf_core::ids::{FileId, Lsn, SheetId};
use sheaf_core::sheet::{PosOp, Sheet, SheetPayload};
use sheaf_core::timeline::Timeline;

use crate::actors;
use crate::blobs::BlobStore;
use crate::config::StoreConfig;
use crate::format::{SHEAF_DIR, require_v2};
use crate::fs::Fs;
use crate::generation::{self, GenerationHeader};
use crate::highwater::{Highwater, Watermark};
use crate::observations::ObservationLog;
use crate::receipts::ReceiptLog;
use crate::record::Record;
use crate::snapshot::{Snapshot, SnapshotExtras};
use crate::store::{Store, StoreError, replay_public};
use crate::wal::{REPAIR_REQUIRED, WalReader, WalRecord, WalWriter};

/// One secret-free persistent redaction rule (`gen-<n>/rules`, §8.3).
/// Stores only the secret's byte length and a store-local BLAKE3 keyed hash —
/// never the secret itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedactionRule {
    pub len: usize,
    pub keyed_hash: [u8; 32],
}

/// Persistent rule set stored inside `gen-<n>/rules`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedactionRuleSet {
    pub key: [u8; 32],
    pub rules: Vec<RedactionRule>,
}

impl Default for RedactionRuleSet {
    fn default() -> Self {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let key = *blake3::hash(&seed.to_le_bytes()).as_bytes();
        RedactionRuleSet {
            key,
            rules: Vec::new(),
        }
    }
}

impl RedactionRuleSet {
    pub fn load(gen_dir: &Path) -> Self {
        let path = gen_dir.join("rules");
        let Ok(bytes) = std::fs::read(&path) else {
            return Self::default();
        };
        postcard::from_bytes(&bytes).unwrap_or_default()
    }

    pub fn save(&self, gen_dir: &Path) -> std::io::Result<()> {
        use crate::fs::{PublishMode, RealFs, publish_file};
        let bytes = postcard::to_allocvec(self)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        let path = gen_dir.join("rules");
        let tmp = gen_dir.join(".rules.tmp");
        let fs = RealFs;
        fs.write(&tmp, &bytes)?;
        fs.sync_file(&tmp)?;
        publish_file(&fs, &tmp, &path, PublishMode::ReplaceOwned)?;
        Ok(())
    }

    /// Registers a literal secret without retaining its bytes.
    pub fn register_literal(&mut self, secret: &[u8]) {
        if secret.is_empty() {
            return;
        }
        let hash = *blake3::keyed_hash(&self.key, secret).as_bytes();
        let rule = RedactionRule {
            len: secret.len(),
            keyed_hash: hash,
        };
        if !self.rules.contains(&rule) {
            self.rules.push(rule);
        }
    }

    /// Applies all persistent rules to `buf` in-place (same-length `'X'`
    /// redaction). Returns number of redacted spans.
    pub fn apply(&self, buf: &mut [u8]) -> usize {
        let mut count = 0usize;
        for rule in &self.rules {
            if rule.len == 0 || buf.len() < rule.len {
                continue;
            }
            let mut i = 0;
            while i + rule.len <= buf.len() {
                let h = *blake3::keyed_hash(&self.key, &buf[i..i + rule.len]).as_bytes();
                if h == rule.keyed_hash {
                    buf[i..i + rule.len].fill(b'X');
                    count += 1;
                    i += rule.len;
                } else {
                    i += 1;
                }
            }
        }
        count
    }
}

/// Options controlling `purge_store`.
#[derive(Clone, Debug)]
pub struct PurgeOptions {
    /// Optional SheetId to redact entirely (when targeting a single sheet).
    pub target_sheet: Option<SheetId>,
    /// Literal secret bytes (if the target is a literal, eligible for a
    /// persistent keyed-hash rule when `--live` is false).
    pub literal_secret: Option<Vec<u8>>,
    /// Whether to also redact matches in live worktree files (`--live`).
    pub live: bool,
    /// Preview only; modify nothing.
    pub dry_run: bool,
    /// Explicit authorization to delete undecodable quarantined tails.
    pub delete_undecodable_quarantine: bool,
}

/// Outcome of a `sheaf purge` run (§8.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurgeReport {
    pub dry_run: bool,
    pub old_generation: u64,
    pub new_generation: Option<u64>,
    pub cut_lsn: Lsn,
    pub redacted_files: u64,
    pub redacted_sheets: u64,
    pub redacted_blobs: u64,
    pub live_files_matched: Vec<String>,
    pub live_files_redacted: u64,
    pub ring_files_redacted: u64,
    pub registered_rule: bool,
    pub rule_count: u64,
    pub old_generation_deleted: bool,
}

/// Executes `sheaf purge` under exclusive ownership (§8.3).
///
/// `redact_fn` replaces matching byte spans in-place with same-length filler
/// (`b'X'`) and returns the number of replaced spans.
pub fn purge_store<F>(
    fs: Arc<dyn Fs>,
    root: &Path,
    opts: &PurgeOptions,
    redact_fn: F,
) -> Result<PurgeReport, String>
where
    F: Fn(&mut [u8]) -> usize,
{
    require_v2(root).map_err(|err| format!("not a v2 store: {err}"))?;
    let sheaf = root.join(SHEAF_DIR);
    let config = StoreConfig::load(&*fs, &sheaf).map_err(|err| format!("config load: {err}"))?;
    let options = config.wal_options();
    let (old_gen_dir, old_header) =
        generation::resolve_current(&fs, &sheaf).map_err(|err| format!("resolve gen: {err}"))?;
    let old_wal = old_gen_dir.join("wal");

    // 1. Preconditions: store must be settled (no repair latch, no pending
    //    intents, no unconsumed observations, no undecodable quarantine).
    if fs.exists(&old_wal.join(REPAIR_REQUIRED)) {
        return Err("store is latched REPAIR_REQUIRED; run `sheaf doctor --repair` before purge".to_owned());
    }
    let quarantine_dir = old_wal.join("quarantine");
    if quarantine_dir.is_dir() {
        let has_quarantine = std::fs::read_dir(&quarantine_dir)
            .ok()
            .is_some_and(|mut it| it.next().is_some());
        if has_quarantine && !opts.delete_undecodable_quarantine {
            return Err(
                "quarantined WAL bytes exist; re-run with `--delete-undecodable-quarantine` to authorize removal"
                    .to_owned(),
            );
        }
    }

    let ro = Store::open_read_only(fs.clone(), root.to_path_buf())
        .map_err(|err| format!("read-only open failed: {err}"))?;
    let records = ro.records().to_vec();
    let mut begun: BTreeSet<u64> = BTreeSet::new();
    let mut committed: BTreeSet<u64> = BTreeSet::new();
    for entry in &records {
        match &entry.record {
            Record::TxnBegin(p) => {
                begun.insert(p.id);
            }
            Record::TxnCommit { txn, .. } => {
                committed.insert(*txn);
            }
            _ => {}
        }
    }
    if begun.difference(&committed).next().is_some() {
        return Err("store is not settled: pending transaction exists".to_owned());
    }
    if ro.observations().unconsumed().next().is_some() {
        return Err("store is not settled: unconsumed drift observations exist".to_owned());
    }

    // Check allocation bound from old HIGHWATER.
    let valid_cut = records
        .last()
        .map(|r| r.lsn)
        .unwrap_or(old_header.base_lsn);
    let bound = match Highwater::open(fs.clone(), &old_wal)
        .map_err(|err| format!("highwater open: {err}"))?
    {
        Watermark::Open(hw) => hw.bound().max(valid_cut),
        Watermark::Absent => valid_cut,
        Watermark::Damaged { .. } => {
            return Err("refusing purge: damaged HIGHWATER".to_owned());
        }
    };

    // 2. Scan live tracked worktree files for matches (§8.3).
    let live_paths = ro
        .timeline()
        .path_state(0)
        .map_err(|err| format!("path state unavailable: {err}"))?;
    let mut live_matched: Vec<String> = Vec::new();
    for (_, entry) in live_paths.iter() {
        if entry.entry != sheaf_core::dirop::EntryKind::File {
            continue;
        }
        let abs = sheaf_core::path_policy::join_rel_path(root, &entry.path);
        if let Ok(mut bytes) = std::fs::read(&abs) {
            if redact_fn(&mut bytes) > 0 {
                live_matched.push(entry.path.as_str().to_owned());
            }
        }
    }
    if !live_matched.is_empty() && !opts.live && opts.literal_secret.is_none() && opts.target_sheet.is_none() {
        return Err(format!(
            "live file(s) {:?} still contain a regex match; regex purges require `--live` because they cannot be expressed as a secret-free persistent rule (§8.3)",
            live_matched
        ));
    }

    // 3. Redact every WAL record and referenced blob in memory (same-length).
    let old_blobs = BlobStore::open(fs.clone(), old_gen_dir.join("blobs"));
    let mut blob_remap: BTreeMap<BlobHash, (BlobHash, Vec<u8>)> = BTreeMap::new();
    let mut redacted_files: BTreeSet<FileId> = BTreeSet::new();
    let mut redacted_sheets = 0u64;
    let mut redacted_blobs = 0u64;
    let mut new_records: Vec<WalRecord> = Vec::with_capacity(records.len());

    let redact_sheet = |sheet: &mut Sheet,
                        blob_remap: &mut BTreeMap<BlobHash, (BlobHash, Vec<u8>)>,
                        redacted_blobs: &mut u64|
     -> Result<bool, String> {
        let force_whole = opts.target_sheet == Some(sheet.id);
        let mut changed = false;
        match &mut sheet.payload {
            SheetPayload::TextOps(ops) => {
                for op in ops {
                    if let PosOp::Insert { bytes, .. } = op {
                        if force_whole && !bytes.is_empty() {
                            bytes.fill(b'X');
                            changed = true;
                        } else if redact_fn(bytes) > 0 {
                            changed = true;
                        }
                    }
                }
            }
            SheetPayload::Whole { blob, .. } => {
                if let Some((new_hash, _)) = blob_remap.get(blob) {
                    *blob = *new_hash;
                    changed = true;
                } else if old_blobs.contains(blob).unwrap_or(false) {
                    let mut data = old_blobs
                        .get(blob)
                        .map_err(|err| format!("read blob: {err}"))?;
                    let hit = if force_whole && !data.is_empty() {
                        data.fill(b'X');
                        true
                    } else {
                        redact_fn(&mut data) > 0
                    };
                    if hit {
                        let new_hash = hash_bytes(&data);
                        blob_remap.insert(*blob, (new_hash, data));
                        *blob = new_hash;
                        *redacted_blobs += 1;
                        changed = true;
                    }
                }
            }
            SheetPayload::Meta { .. } => {}
        }
        Ok(changed)
    };

    for entry in &records {
        let mut rec = entry.record.clone();
        match &mut rec {
            Record::Sheet(sheet) => {
                if redact_sheet(sheet, &mut blob_remap, &mut redacted_blobs)? {
                    redacted_files.insert(sheet.file_id);
                    redacted_sheets += 1;
                }
            }
            Record::Compact { file, result, .. } => {
                if redact_sheet(result, &mut blob_remap, &mut redacted_blobs)? {
                    redacted_files.insert(*file);
                    redacted_sheets += 1;
                }
            }
            Record::Regenesis { file, base, .. } => {
                if redact_sheet(base, &mut blob_remap, &mut redacted_blobs)? {
                    redacted_files.insert(*file);
                    redacted_sheets += 1;
                }
            }
            _ => {}
        }
        new_records.push(WalRecord {
            lsn: entry.lsn,
            record: rec,
        });
    }

    // Update any TxnBegin FileImage blob hashes that were remapped.
    if !blob_remap.is_empty() {
        for entry in &mut new_records {
            if let Record::TxnBegin(plan) = &mut entry.record {
                for w in &mut plan.writes {
                    if let Some(ref mut e) = w.expect {
                        if let Some((new_h, _)) = blob_remap.get(&e.blob) {
                            e.blob = *new_h;
                        }
                    }
                    if let Some(ref mut wr) = w.write {
                        if let Some((new_h, _)) = blob_remap.get(&wr.blob) {
                            wr.blob = *new_h;
                        }
                    }
                }
            }
        }
    }

    // Check volatile recovery ring entries.
    let ring_dir = sheaf.join("volatile").join("ring");
    let mut ring_matches: Vec<PathBuf> = Vec::new();
    if ring_dir.is_dir() {
        collect_matching_files(&ring_dir, &redact_fn, &mut ring_matches);
    }

    let mut rules = RedactionRuleSet::load(&old_gen_dir);
    let will_register_rule = !opts.live && !live_matched.is_empty() && opts.literal_secret.is_some();
    if will_register_rule {
        if let Some(ref lit) = opts.literal_secret {
            rules.register_literal(lit);
        }
    }

    if opts.dry_run {
        return Ok(PurgeReport {
            dry_run: true,
            old_generation: old_header.id,
            new_generation: None,
            cut_lsn: valid_cut,
            redacted_files: redacted_files.len() as u64,
            redacted_sheets,
            redacted_blobs,
            live_files_matched: live_matched,
            live_files_redacted: 0,
            ring_files_redacted: ring_matches.len() as u64,
            registered_rule: will_register_rule,
            rule_count: rules.rules.len() as u64,
            old_generation_deleted: false,
        });
    }

    // An OverlayFS lower cannot be changed under a live upper. Refuse
    // before switching generations rather than retaining a plaintext copy.
    if ro.timeline().view_ids().any(|view| {
        ro.timeline().view_annotation(view)
            .and_then(|ann| ann.metadata.get("backing"))
            .is_some_and(|backing| backing == "overlayfs")
    }) {
        return Err("restore and finalize active OverlayFS Views before purging".to_owned());
    }
    let lowers = sheaf.join("derived").join("lower-snapshots");
    if let Err(err) = std::fs::remove_dir_all(&lowers) {
        if err.kind() != std::io::ErrorKind::NotFound {
            return Err(format!("remove derived lower snapshots before purge: {err}"));
        }
    }

    // 4. Build fresh generation gen-<new_id> (§8.3).
    let actor_records = actors::load(&*fs, &sheaf).map_err(|err| format!("load actors: {err}"))?;
    let receipts = ReceiptLog::open(fs.clone(), &sheaf)
        .receipts()
        .unwrap_or_default();
    let new_id = generation::next_generation_id(&fs, &sheaf)
        .map_err(|err| format!("next gen id: {err}"))?;
    let suffix_start = bound + 1;
    let new_header = GenerationHeader {
        id: new_id,
        base_lsn: valid_cut,
        suffix_start_lsn: suffix_start,
        reserved_floor: suffix_start,
    };
    let new_gen_dir = generation::create_generation(&fs, &sheaf, &new_header)
        .map_err(|err| format!("create generation: {err}"))?;
    let new_wal = new_gen_dir.join("wal");
    let new_blobs_root = new_gen_dir.join("blobs");
    let new_blobs = BlobStore::open(fs.clone(), new_blobs_root.clone());

    // Persist secret-free redaction rules inside the new generation.
    rules
        .save(&new_gen_dir)
        .map_err(|err| format!("save redaction rules: {err}"))?;

    // Write every blob referenced by the redacted generation (new redacted bytes
    // or copied clean blobs; unredacted superseded blobs never enter gen-<new_id>).
    let new_blob_data: BTreeMap<BlobHash, &Vec<u8>> = blob_remap
        .values()
        .map(|(new_h, data)| (*new_h, data))
        .collect();
    for entry in &new_records {
        for hash in collect_record_blobs(&entry.record) {
            if new_blobs.contains(&hash).unwrap_or(false) {
                continue;
            }
            if let Some(redacted_data) = new_blob_data.get(&hash) {
                new_blobs
                    .put(redacted_data)
                    .map_err(|err| format!("put redacted blob: {err}"))?;
            } else if old_blobs.contains(&hash).unwrap_or(false) {
                let bytes = old_blobs
                    .get(&hash)
                    .map_err(|err| format!("read old blob: {err}"))?;
                new_blobs
                    .put(&bytes)
                    .map_err(|err| format!("copy blob: {err}"))?;
            }
        }
    }

    // Write redacted snapshot at `valid_cut`.
    let extras = SnapshotExtras {
        receipts,
        uncertainty: None,
        actors: actor_records,
    };
    Snapshot::write(&fs, &new_wal, valid_cut, &new_records, &extras)
        .map_err(|err| format!("write purged snapshot: {err}"))?;

    // Initialize HIGHWATER and publish secret-free Purge record at `suffix_start`.
    Highwater::initialize(fs.clone(), &new_wal, suffix_start)
        .map_err(|err| format!("init highwater: {err}"))?;
    let (mut writer, _) = WalWriter::open_at(fs.clone(), &new_wal, options.clone(), suffix_start)
        .map_err(|err| format!("open new wal: {err}"))?;
    writer
        .append_batch(&[Record::Purge {
            cut_lsn: valid_cut,
            redacted_files: redacted_files.len() as u64,
            redacted_sheets,
            redacted_blobs,
            rule_count: rules.rules.len() as u64,
        }])
        .map_err(|err| format!("append Purge record: {err}"))?;
    writer.sync().map_err(|err| format!("sync new wal: {err}"))?;

    // 5. Validate new generation before switching CURRENT (§8.3).
    let (validator, _) = WalReader::open_at(fs.clone(), &new_wal, options, suffix_start)
        .map_err(|err| format!("validate wal open: {err}"))?;
    let validated = validator.read_all();
    if let Some(err) = validated.error {
        let _ = std::fs::remove_dir_all(&new_gen_dir);
        return Err(format!("staged generation validation failed: {err}"));
    }
    let mut check_tl = Timeline::new();
    let mut check_obs = ObservationLog::default();
    if let Err(err) = replay_public(&mut check_tl, &new_records, &new_blobs, &mut check_obs) {
        let _ = std::fs::remove_dir_all(&new_gen_dir);
        return Err(format!("staged generation timeline validation failed: {err}"));
    }

    // 6. Atomic CURRENT switch.
    generation::switch_current(&fs, &sheaf, &format!("gen-{new_id}"))
        .map_err(|err| format!("switch CURRENT: {err}"))?;

    // 7. Redact live files (if `--live`), redact volatile ring entries, remove
    //    derived trigram index, and delete the old generation directory (§8.3).
    let mut live_redacted = 0u64;
    if opts.live {
        for rel in &live_matched {
            let abs = root.join(rel);
            if let Ok(mut bytes) = std::fs::read(&abs) {
                if redact_fn(&mut bytes) > 0 && std::fs::write(&abs, &bytes).is_ok() {
                    live_redacted += 1;
                }
            }
        }
    }
    let mut ring_redacted = 0u64;
    for p in &ring_matches {
        if let Ok(mut bytes) = std::fs::read(p) {
            if redact_fn(&mut bytes) > 0 && std::fs::write(p, &bytes).is_ok() {
                ring_redacted += 1;
            }
        }
    }
    let idx_path = sheaf.join("derived").join("index").join("trigrams.idx");
    if idx_path.exists() {
        let _ = std::fs::remove_file(&idx_path);
    }
    let old_deleted = std::fs::remove_dir_all(&old_gen_dir).is_ok();

    Ok(PurgeReport {
        dry_run: false,
        old_generation: old_header.id,
        new_generation: Some(new_id),
        cut_lsn: valid_cut,
        redacted_files: redacted_files.len() as u64,
        redacted_sheets,
        redacted_blobs,
        live_files_matched: live_matched,
        live_files_redacted: live_redacted,
        ring_files_redacted: ring_redacted,
        registered_rule: will_register_rule,
        rule_count: rules.rules.len() as u64,
        old_generation_deleted: old_deleted,
    })
}

fn collect_record_blobs(record: &Record) -> Vec<BlobHash> {
    let mut out = Vec::new();
    match record {
        Record::Sheet(s) => {
            if let SheetPayload::Whole { blob, .. } = s.payload {
                out.push(blob);
            }
        }
        Record::Compact { result, .. } => {
            if let SheetPayload::Whole { blob, .. } = result.payload {
                out.push(blob);
            }
        }
        Record::Regenesis { base, .. } => {
            if let SheetPayload::Whole { blob, .. } = base.payload {
                out.push(blob);
            }
        }
        Record::TxnBegin(plan) => {
            for w in &plan.writes {
                if let Some(ref e) = w.expect {
                    out.push(e.blob);
                }
                if let Some(ref wr) = w.write {
                    out.push(wr.blob);
                }
            }
        }
        _ => {}
    }
    out
}

fn collect_matching_files<F: Fn(&mut [u8]) -> usize>(
    dir: &Path,
    redact_fn: &F,
    out: &mut Vec<PathBuf>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_matching_files(&p, redact_fn, out);
        } else if p.is_file() {
            if let Ok(mut bytes) = std::fs::read(&p) {
                if redact_fn(&mut bytes) > 0 {
                    out.push(p);
                }
            }
        }
    }
}

/// Ensure unused import warning does not fire if StoreError isn't directly constructed.
#[allow(dead_code)]
fn _keep_store_error(_: StoreError) {}
