//! Secret scanning (§8.2) and `sheaf purge` redaction helpers (§8.3).
//!
//! Secret warnings NEVER store or log the secret bytes themselves — only the
//! file path, line number, rule name, and SheetId.

use regex::Regex;
use serde_json::{Value, json};
use sheaf_core::ids::SheetId;

/// One secret-scan warning emitted at capture time when `[secrets].scan = true`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecretWarning {
    pub path: String,
    pub sheet_id: SheetId,
    pub rule: String,
    pub line: usize,
}

impl SecretWarning {
    pub fn to_json(&self) -> Value {
        json!({
            "path": self.path,
            "sheet_id": self.sheet_id,
            "rule": self.rule,
            "line": self.line,
            "hint": "run `sheaf purge` to redact this token from history",
        })
    }
}

/// Scans UTF-8 text for known secret key formats and high-entropy assignments.
/// Returns `(rule_name, 1-based line_number)` pairs; never returns the secret text.
pub fn scan_text_for_secrets(text: &str) -> Vec<(String, usize)> {
    let patterns: &[(&str, &str)] = &[
        ("aws_access_key", r"AKIA[0-9A-Z]{16}"),
        ("github_token", r"(ghp_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{22,})"),
        ("api_secret_key", r"(sk-[A-Za-z0-9_-]{20,}|sk_live_[A-Za-z0-9]{20,})"),
        ("private_key_pem", r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    ];
    let compiled: Vec<(&str, Regex)> = patterns
        .iter()
        .filter_map(|(name, pat)| Regex::new(pat).ok().map(|r| (*name, r)))
        .collect();
    let assign_re = Regex::new(
        r#"(?i)(?:api[_-]?key|secret|token|password|passwd)\s*[:=]\s*["']?([A-Za-z0-9+/=_\-]{20,})["']?"#,
    )
    .ok();

    let mut hits: Vec<(String, usize)> = Vec::new();
    for (idx, line) in text.lines().enumerate() {
        let line_no = idx + 1;
        let mut matched_known = false;
        for (name, re) in &compiled {
            if re.is_match(line) {
                hits.push(((*name).to_owned(), line_no));
                matched_known = true;
            }
        }
        if !matched_known {
            if let Some(ref re) = assign_re {
                for cap in re.captures_iter(line) {
                    if let Some(val) = cap.get(1) {
                        if shannon_entropy(val.as_str()) >= 3.8 {
                            hits.push(("high_entropy_token".to_owned(), line_no));
                            break;
                        }
                    }
                }
            }
        }
    }
    hits
}

/// Shannon entropy in bits per character.
pub fn shannon_entropy(s: &str) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    let mut counts = [0u32; 256];
    let bytes = s.as_bytes();
    for &b in bytes {
        counts[b as usize] += 1;
    }
    let len = bytes.len() as f64;
    let mut ent = 0.0;
    for &c in &counts {
        if c > 0 {
            let p = f64::from(c) / len;
            ent -= p * p.log2();
        }
    }
    ent
}

/// Replaces every literal occurrence of `needle` in `buf` with same-length `b'X'`.
pub fn redact_literal_in_place(buf: &mut [u8], needle: &[u8]) -> usize {
    if needle.is_empty() || buf.len() < needle.len() {
        return 0;
    }
    let mut count = 0usize;
    let mut i = 0usize;
    while i + needle.len() <= buf.len() {
        if &buf[i..i + needle.len()] == needle {
            buf[i..i + needle.len()].fill(b'X');
            count += 1;
            i += needle.len();
        } else {
            i += 1;
        }
    }
    count
}

/// Replaces every regex match of `re` in UTF-8 `buf` with same-length `b'X'`.
pub fn redact_regex_in_place(buf: &mut [u8], re: &Regex) -> usize {
    let Ok(text) = std::str::from_utf8(buf) else {
        return 0;
    };
    let ranges: Vec<(usize, usize)> = re
        .find_iter(text)
        .filter(|m| m.start() < m.end())
        .map(|m| (m.start(), m.end()))
        .collect();
    for &(start, end) in &ranges {
        buf[start..end].fill(b'X');
    }
    ranges.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_known_keys_and_high_entropy_tokens() {
        let aws = "AWS_KEY=AKIAIOSFODNN7EXAMPLE\n";
        let hits = scan_text_for_secrets(aws);
        assert_eq!(hits, vec![("aws_access_key".to_owned(), 1)]);

        let pem = "-----BEGIN RSA PRIVATE KEY-----\n";
        assert_eq!(
            scan_text_for_secrets(pem),
            vec![("private_key_pem".to_owned(), 1)]
        );

        let clean = "let x = 42;\nlet name = \"hello world\";\n";
        assert!(scan_text_for_secrets(clean).is_empty());
    }

    #[test]
    fn same_length_redaction_preserves_length() {
        let mut buf = b"prefix TOP_SECRET_123 suffix TOP_SECRET_123".to_vec();
        let orig_len = buf.len();
        let n = redact_literal_in_place(&mut buf, b"TOP_SECRET_123");
        assert_eq!(n, 2);
        assert_eq!(buf.len(), orig_len);
        assert!(!buf.windows(14).any(|w| w == b"TOP_SECRET_123"));
    }
}
