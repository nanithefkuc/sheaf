//! Timeline reference parsing and resolution (design §5.1).
//!
//! Supported forms:
//! * numeric Lsn / SheetId (`42` or `"42"`)
//! * `@` (live state, `timeline.last_lsn()`)
//! * `@~N` (`N` transactions back)
//! * `chapter:<label>` (latest chapter with that label)
//! * `branch:<name>` (snapshot Lsn of the named branch)
//! * bare branch name or chapter label (unambiguous fallback)
//! * relative timestamps (`"2 hours ago"`, `"30m ago"`, `"10s ago"`, `"1 day ago"`)
//! * clock time (`"10:30"`, `"14:25:00"`, UTC today)
//! * ISO-8601 (`"2026-12-12T10:30:00Z"`, `"2026-12-12 10:30"`, `"2026-12-12"`)

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;
use sheaf_core::ids::Lsn;
use sheaf_core::timeline::Timeline;
use sheaf_store::record::Record;
use sheaf_store::wal::WalRecord;

/// A resolved timeline reference.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedRef {
    pub lsn: Lsn,
    pub label: String,
}

/// Resolution failure.
#[derive(Clone, Debug, thiserror::Error)]
pub enum RefError {
    #[error("invalid timeline reference {input:?}: {reason}")]
    Invalid { input: String, reason: String },
    #[error("unknown chapter {0:?}")]
    UnknownChapter(String),
    #[error("unknown branch {0:?}")]
    UnknownBranch(String),
    #[error("reference {input:?} goes back {steps} transactions, but only {available} exist")]
    OutOfRange {
        input: String,
        steps: usize,
        available: usize,
    },
    #[error("no recorded state at or before timestamp {0:?}")]
    NoStateBeforeTimestamp(String),
}

/// Resolves either a JSON integer Lsn or a JSON string timeline reference.
pub fn resolve_json_ref(
    value: &Value,
    timeline: &Timeline,
    records: &[WalRecord],
    now_ns: u64,
) -> Result<ResolvedRef, RefError> {
    if let Some(lsn) = value.as_u64() {
        return Ok(ResolvedRef {
            lsn,
            label: lsn.to_string(),
        });
    }
    if let Some(text) = value.as_str() {
        return resolve_ref(text, timeline, records, now_ns);
    }
    Err(RefError::Invalid {
        input: value.to_string(),
        reason: "expected a non-negative integer Lsn or timeline reference string".to_owned(),
    })
}

/// Resolves a string timeline reference against `timeline` and `records`.
pub fn resolve_ref(
    raw: &str,
    timeline: &Timeline,
    records: &[WalRecord],
    now_ns: u64,
) -> Result<ResolvedRef, RefError> {
    let input = raw.trim();
    if input.is_empty() {
        return Err(RefError::Invalid {
            input: raw.to_owned(),
            reason: "empty reference".to_owned(),
        });
    }

    // 1. `@` and `@~N`.
    if input == "@" {
        return Ok(ResolvedRef {
            lsn: timeline.last_lsn(),
            label: "@".to_owned(),
        });
    }
    if let Some(rest) = input.strip_prefix("@~") {
        let steps: usize = rest.parse().map_err(|_| RefError::Invalid {
            input: raw.to_owned(),
            reason: "expected a non-negative integer after `@~`".to_owned(),
        })?;
        return resolve_relative_txns(raw, steps, timeline, records);
    }

    // 2. Explicit `chapter:<label>`.
    if let Some(label) = input.strip_prefix("chapter:") {
        let chapter = timeline
            .chapters()
            .iter()
            .rev()
            .find(|c| c.label == label)
            .ok_or_else(|| RefError::UnknownChapter(label.to_owned()))?;
        return Ok(ResolvedRef {
            lsn: chapter.lsn,
            label: format!("chapter:{label}"),
        });
    }

    // 3. Explicit `branch:<name>`.
    if let Some(name) = input.strip_prefix("branch:") {
        let branch = timeline
            .branches()
            .get(name)
            .ok_or_else(|| RefError::UnknownBranch(name.to_owned()))?;
        return Ok(ResolvedRef {
            lsn: branch.at,
            label: format!("branch:{name}"),
        });
    }

    // 4. Plain numeric Lsn / SheetId.
    if let Ok(lsn) = input.parse::<u64>() {
        return Ok(ResolvedRef {
            lsn,
            label: lsn.to_string(),
        });
    }

    // 5. Bare branch or chapter name.
    if let Some(branch) = timeline.branches().get(input) {
        return Ok(ResolvedRef {
            lsn: branch.at,
            label: format!("branch:{input}"),
        });
    }
    if let Some(chapter) = timeline.chapters().iter().rev().find(|c| c.label == input) {
        return Ok(ResolvedRef {
            lsn: chapter.lsn,
            label: format!("chapter:{input}"),
        });
    }

    // 6. Relative / clock / ISO-8601 timestamp.
    if let Some(target_ns) = parse_timestamp_ns(input, now_ns) {
        let lsn = lsn_at_or_before_ns(timeline, target_ns)
            .ok_or_else(|| RefError::NoStateBeforeTimestamp(input.to_owned()))?;
        return Ok(ResolvedRef {
            lsn,
            label: input.to_owned(),
        });
    }

    Err(RefError::Invalid {
        input: raw.to_owned(),
        reason: "expected Lsn, `@`, `@~N`, `chapter:<label>`, `branch:<name>`, or a timestamp"
            .to_owned(),
    })
}

/// Parses a `<from>..<to>` range string into `(from_lsn, to_lsn)`.
pub fn resolve_range(
    raw: &str,
    timeline: &Timeline,
    records: &[WalRecord],
    now_ns: u64,
) -> Result<(ResolvedRef, ResolvedRef), RefError> {
    let Some((left, right)) = raw.split_once("..") else {
        return Err(RefError::Invalid {
            input: raw.to_owned(),
            reason: "expected a range of the form `<from>..<to>`".to_owned(),
        });
    };
    let from = if left.trim().is_empty() {
        ResolvedRef {
            lsn: 0,
            label: "0".to_owned(),
        }
    } else {
        resolve_ref(left, timeline, records, now_ns)?
    };
    let to = if right.trim().is_empty() {
        ResolvedRef {
            lsn: timeline.last_lsn(),
            label: "@".to_owned(),
        }
    } else {
        resolve_ref(right, timeline, records, now_ns)?
    };
    if from.lsn > to.lsn {
        return Err(RefError::Invalid {
            input: raw.to_owned(),
            reason: format!("range start ({}) exceeds end ({})", from.lsn, to.lsn),
        });
    }
    Ok((from, to))
}

/// Current wall-clock time in nanoseconds since UNIX_EPOCH.
pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn resolve_relative_txns(
    raw: &str,
    steps: usize,
    timeline: &Timeline,
    records: &[WalRecord],
) -> Result<ResolvedRef, RefError> {
    if steps == 0 {
        return Ok(ResolvedRef {
            lsn: timeline.last_lsn(),
            label: raw.to_owned(),
        });
    }
    // Collect committed transaction boundary Lsns in ascending order.
    let mut txns: Vec<Lsn> = Vec::new();
    for entry in records {
        if let Record::TxnCommit { txn, .. } = &entry.record {
            txns.push(*txn);
        }
    }
    if txns.is_empty() {
        // Fallback: use distinct Sheet Lsns if no TxnCommit records exist.
        for file in timeline.file_ids() {
            if let Some(dag) = timeline.file_dag(file) {
                for sheet in dag.iter() {
                    txns.push(sheet.id);
                }
            }
        }
        txns.sort_unstable();
        txns.dedup();
    }
    if steps >= txns.len() {
        if steps == txns.len() && !txns.is_empty() {
            return Ok(ResolvedRef {
                lsn: 0,
                label: raw.to_owned(),
            });
        }
        return Err(RefError::OutOfRange {
            input: raw.to_owned(),
            steps,
            available: txns.len(),
        });
    }
    let idx = txns.len() - 1 - steps;
    Ok(ResolvedRef {
        lsn: txns[idx],
        label: raw.to_owned(),
    })
}

fn lsn_at_or_before_ns(timeline: &Timeline, target_ns: u64) -> Option<Lsn> {
    let mut best: Option<Lsn> = None;
    for file in timeline.file_ids() {
        if let Some(dag) = timeline.file_dag(file) {
            for sheet in dag.iter() {
                if sheet.timestamp_ns > 0 && sheet.timestamp_ns <= target_ns {
                    best = Some(best.map_or(sheet.id, |b| b.max(sheet.id)));
                }
            }
        }
    }
    best
}

/// Parses relative (`"2 hours ago"`), clock (`"10:30"`), or ISO-8601 timestamps
/// into nanoseconds since UNIX_EPOCH.
pub fn parse_timestamp_ns(input: &str, now_ns: u64) -> Option<u64> {
    let trimmed = input.trim();

    // Relative: "<N> <unit> ago" or "<N><short> ago"
    if let Some(prefix) = trimmed.strip_suffix("ago").map(str::trim) {
        let (num_str, unit_str) = split_num_unit(prefix)?;
        let n: u64 = num_str.parse().ok()?;
        let secs_per_unit: u64 = match unit_str.to_ascii_lowercase().as_str() {
            "s" | "sec" | "secs" | "second" | "seconds" => 1,
            "m" | "min" | "mins" | "minute" | "minutes" => 60,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3600,
            "d" | "day" | "days" => 86_400,
            "w" | "wk" | "wks" | "week" | "weeks" => 7 * 86_400,
            _ => return None,
        };
        let delta_ns = n.checked_mul(secs_per_unit)?.checked_mul(1_000_000_000)?;
        return Some(now_ns.saturating_sub(delta_ns));
    }

    // Time-of-day: HH:MM or HH:MM:SS (UTC today)
    if !trimmed.contains('-') && trimmed.contains(':') {
        let (h, m, s) = parse_hms(trimmed)?;
        let now_secs = now_ns / 1_000_000_000;
        let day_start = now_secs - (now_secs % 86_400);
        let secs = day_start + u64::from(h) * 3600 + u64::from(m) * 60 + u64::from(s);
        return secs.checked_mul(1_000_000_000);
    }

    // ISO-8601 date / datetime: YYYY-MM-DD[T| HH:MM[:SS]][Z]
    if trimmed.len() >= 10 && trimmed.as_bytes().get(4) == Some(&b'-') {
        let date_part = &trimmed[..10];
        let year: i64 = date_part[0..4].parse().ok()?;
        let month: u32 = date_part[5..7].parse().ok()?;
        let day: u32 = date_part[8..10].parse().ok()?;
        let days = days_from_civil(year, month, day)?;
        if days < 0 {
            return None;
        }
        let mut secs = (days as u64) * 86_400;
        let rest = trimmed[10..].trim();
        if !rest.is_empty() {
            let time_part = rest
                .strip_prefix('T')
                .or_else(|| rest.strip_prefix('t'))
                .unwrap_or(rest)
                .trim_end_matches(['Z', 'z']);
            let (h, m, s) = parse_hms(time_part)?;
            secs += u64::from(h) * 3600 + u64::from(m) * 60 + u64::from(s);
        }
        return secs.checked_mul(1_000_000_000);
    }

    None
}

fn split_num_unit(s: &str) -> Option<(&str, &str)> {
    let idx = s.find(|c: char| !c.is_ascii_digit())?;
    if idx == 0 {
        return None;
    }
    let num = &s[..idx];
    let unit = s[idx..].trim();
    if unit.is_empty() {
        return None;
    }
    Some((num, unit))
}

fn parse_hms(s: &str) -> Option<(u32, u32, u32)> {
    let parts: Vec<&str> = s.split(':').collect();
    if parts.len() != 2 && parts.len() != 3 {
        return None;
    }
    let h: u32 = parts[0].parse().ok()?;
    let m: u32 = parts[1].parse().ok()?;
    let sec: u32 = if parts.len() == 3 {
        // Strip optional fractional seconds.
        parts[2].split('.').next()?.parse().ok()?
    } else {
        0
    };
    if h >= 24 || m >= 60 || sec >= 60 {
        return None;
    }
    Some((h, m, sec))
}

/// Howard Hinnant's civil-from-date algorithm: days since 1970-01-01.
fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe as i64 - 719_468)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_relative_and_iso_timestamps() {
        let now = 1_700_000_000_000_000_000u64;
        assert_eq!(
            parse_timestamp_ns("2 hours ago", now),
            Some(now - 2 * 3600 * 1_000_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("30m ago", now),
            Some(now - 30 * 60 * 1_000_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("1970-01-01T00:00:10Z", now),
            Some(10 * 1_000_000_000)
        );
        assert_eq!(
            parse_timestamp_ns("2026-12-12 10:30", now),
            parse_timestamp_ns("2026-12-12T10:30:00Z", now)
        );
    }
}
