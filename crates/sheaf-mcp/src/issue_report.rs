//! Privacy-safe bug reporting workflow for Sheaf (Issue #26).
//!
//! * Offline `preview` default: collects strictly allowlisted environment/store
//!   facts (never repo paths, usernames, hostnames, file contents, or diffs),
//!   scans all free-text fields through an explicit privacy/secret gate without
//!   echoing sensitive text, and binds the preview to a cryptographic
//!   `approval_token`.
//! * Independent publish gate: submitting requires `SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH=1`
//!   (independent of `SHEAF_MCP_ALLOW_WRITE`) and target URL strictly from
//!   `SHEAF_ISSUE_TRACKER_URL` (default `https://github.com/nanithefkuc/sheaf/issues`).
//! * Saves private `0600` local drafts outside the tracked project on explicit
//!   `save_draft` or automatically on `ambiguous_network_failure`.

use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use regex::Regex;
use serde_json::{Value, json};
use sheaf_protocol::{Request, Response, call};
use sheaf_store::format::{StoreProbe, probe};

pub const DEFAULT_TRACKER_URL: &str = "https://github.com/nanithefkuc/sheaf/issues";
pub const TRACKER_URL_ENV: &str = "SHEAF_ISSUE_TRACKER_URL";
pub const ALLOW_PUBLISH_ENV: &str = "SHEAF_ISSUE_TRACKER_ALLOW_PUBLISH";
pub const DRAFT_DIR_ENV: &str = "SHEAF_ISSUE_DRAFT_DIR";

/// Structured finding returned by the privacy gate without echoing sensitive bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrivacyFinding {
    pub field: String,
    pub category: &'static str,
    pub reason: String,
}

impl PrivacyFinding {
    fn to_json(&self) -> Value {
        json!({
            "field": self.field,
            "category": self.category,
            "reason": self.reason,
        })
    }
}

/// Entrypoint for `sheaf_v2_report_issue` (MCP) and `sheaf report-issue` (CLI).
pub fn handle_report_issue(args: &Value, repo_hint: Option<&Path>) -> Result<Value, String> {
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("preview");
    let title = args
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "invalid params: `title` must be a non-empty string".to_owned())?;
    let description = args
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "invalid params: `description` must be a non-empty string".to_owned())?;
    let steps = args
        .get("steps_to_reproduce")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let expected = args
        .get("expected")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let actual = args
        .get("actual")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let notes = args
        .get("additional_notes")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    let mut labels: Vec<String> = args
        .get("labels")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    labels.sort();
    labels.dedup();
    for label in &labels {
        if label.contains('\0') {
            return Err("invalid params: issue labels must not contain NUL bytes".to_owned());
        }
    }
    let approval_token = args.get("approval_token").and_then(Value::as_str);

    let canonical_repo = repo_hint
        .and_then(|p| p.canonicalize().ok())
        .or_else(|| repo_hint.map(Path::to_path_buf));

    // Step 1: Run privacy & secret gate on every free-text field.
    let mut text_fields: Vec<(&str, &str)> = vec![
        ("title", title),
        ("description", description),
        ("steps_to_reproduce", steps),
        ("expected", expected),
        ("actual", actual),
        ("additional_notes", notes),
    ];
    let labels_joined = labels.join(" ");
    if !labels_joined.is_empty() {
        text_fields.push(("labels", &labels_joined));
    }
    let findings = scan_privacy_and_secrets(&text_fields, canonical_repo.as_deref());
    if !findings.is_empty() {
        return Ok(json!({
            "status": "blocked_by_privacy_gate",
            "blocked": true,
            "findings": findings.iter().map(PrivacyFinding::to_json).collect::<Vec<_>>(),
            "message": "bug report blocked: free text appears to contain sensitive data, local paths, credentials, or raw diffs; redact before retrying",
        }));
    }

    // Step 2: Gather strictly allowlisted non-identifying facts (offline-safe).
    let facts = collect_allowlisted_facts(canonical_repo.as_deref());
    let fingerprint = compute_fingerprint(title, description, expected, actual);
    let tracker_url = configured_tracker_url()?;
    let publish_enabled = std::env::var(ALLOW_PUBLISH_ENV).as_deref() == Ok("1");
    let markdown = render_markdown(
        description,
        steps,
        expected,
        actual,
        notes,
        &facts,
        &fingerprint,
    );
    let expected_token = compute_approval_token(&tracker_url, title, &markdown, &labels);

    match action {
        "preview" => Ok(json!({
            "status": "preview",
            "blocked": false,
            "action": "preview",
            "publish_enabled": publish_enabled,
            "tracker_url": tracker_url,
            "fingerprint": fingerprint,
            "approval_token": expected_token,
            "title": title,
            "labels": labels,
            "facts": facts,
            "markdown": markdown,
        })),
        "save_draft" => {
            let draft_path = save_private_draft(
                canonical_repo.as_deref(),
                &tracker_url,
                &fingerprint,
                title,
                &labels,
                &markdown,
                Some("user_requested_draft"),
            )?;
            Ok(json!({
                "status": "draft_saved",
                "blocked": false,
                "action": "save_draft",
                "draft_path": draft_path.display().to_string(),
                "fingerprint": fingerprint,
                "approval_token": expected_token,
                "tracker_url": tracker_url,
                "facts": facts,
            }))
        }
        "submit" => {
            if !publish_enabled {
                return Err(format!(
                    "issue publishing is disabled; set {ALLOW_PUBLISH_ENV}=1 in the server environment to enable submitting to the issue tracker"
                ));
            }
            let Some(provided) = approval_token else {
                return Err(
                    "submit requires `approval_token` from an exact `action=\"preview\"` of the same payload"
                        .to_owned(),
                );
            };
            if provided != expected_token {
                return Err(
                    "approval_token mismatch: payload, labels, facts, or tracker URL changed since preview; re-run `action=\"preview\"` first"
                        .to_owned(),
                );
            }
            submit_to_tracker(
                canonical_repo.as_deref(),
                &tracker_url,
                &fingerprint,
                title,
                &labels,
                &markdown,
            )
        }
        other => Err(format!(
            "unknown report_issue action {other:?}; expected preview, save_draft, or submit"
        )),
    }
}

fn configured_tracker_url() -> Result<String, String> {
    let raw = std::env::var(TRACKER_URL_ENV).unwrap_or_else(|_| DEFAULT_TRACKER_URL.to_owned());
    validate_tracker_url(&raw)
}

fn validate_tracker_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_TRACKER_URL.to_owned());
    }
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .ok_or_else(|| {
            format!("invalid {TRACKER_URL_ENV}: must start with https:// or http://")
        })?;
    if trimmed.contains(['?', '#', '\r', '\n', '\0']) || trimmed.chars().any(char::is_whitespace) {
        return Err(format!(
            "invalid {TRACKER_URL_ENV}: URL must not contain query strings, fragments, or control characters"
        ));
    }
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return Err(format!(
            "invalid {TRACKER_URL_ENV}: URL must not contain userinfo or empty host"
        ));
    }
    Ok(trimmed.to_owned())
}

fn update_len_prefixed(h: &mut blake3::Hasher, bytes: &[u8]) {
    h.update(&(bytes.len() as u64).to_le_bytes());
    h.update(bytes);
}

fn compute_fingerprint(title: &str, description: &str, expected: &str, actual: &str) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"sheaf-fp-v2\0");
    update_len_prefixed(&mut h, title.as_bytes());
    update_len_prefixed(&mut h, description.as_bytes());
    update_len_prefixed(&mut h, expected.as_bytes());
    update_len_prefixed(&mut h, actual.as_bytes());
    let hex = h.finalize().to_hex();
    format!("sheaf-fp-{}", &hex.as_str()[..16])
}

fn compute_approval_token(
    tracker_url: &str,
    title: &str,
    markdown: &str,
    labels: &[String],
) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"sheaf-approval-v2\0");
    update_len_prefixed(&mut h, tracker_url.as_bytes());
    update_len_prefixed(&mut h, title.as_bytes());
    update_len_prefixed(&mut h, markdown.as_bytes());
    h.update(&(labels.len() as u64).to_le_bytes());
    for l in labels {
        update_len_prefixed(&mut h, l.as_bytes());
    }
    let hex = h.finalize().to_hex();
    format!("sheaf-issue-{}", &hex.as_str()[..32])
}

fn render_markdown(
    description: &str,
    steps: &str,
    expected: &str,
    actual: &str,
    notes: &str,
    facts: &Value,
    fingerprint: &str,
) -> String {
    let mut out = String::new();
    out.push_str("### Description\n\n");
    out.push_str(description);
    out.push_str("\n\n");
    if !steps.is_empty() {
        out.push_str("### Steps to Reproduce\n\n");
        out.push_str(steps);
        out.push_str("\n\n");
    }
    if !expected.is_empty() {
        out.push_str("### Expected Behavior\n\n");
        out.push_str(expected);
        out.push_str("\n\n");
    }
    if !actual.is_empty() {
        out.push_str("### Actual Behavior\n\n");
        out.push_str(actual);
        out.push_str("\n\n");
    }
    if !notes.is_empty() {
        out.push_str("### Additional Context\n\n");
        out.push_str(notes);
        out.push_str("\n\n");
    }
    out.push_str("### Environment (Allowlisted Facts)\n\n");
    out.push_str(&format!(
        "- sheaf_version: {}\n- os: {}\n- arch: {}\n- kernel_release: {}\n- filesystem_type: {}\n- store_format: {}\n- backend: {}\n- daemon_status: {}\n- open_conflicts: {}\n- commit_uncertain: {}\n",
        facts["sheaf_version"].as_str().unwrap_or("unknown"),
        facts["os"].as_str().unwrap_or("unknown"),
        facts["arch"].as_str().unwrap_or("unknown"),
        facts["kernel_release"].as_str().unwrap_or("unknown"),
        facts["filesystem_type"].as_str().unwrap_or("unknown"),
        facts["store_format"].as_str().unwrap_or("unknown"),
        facts["backend"].as_str().unwrap_or("unknown"),
        facts["daemon_status"].as_str().unwrap_or("unknown"),
        facts["open_conflicts"],
        facts["commit_uncertain"],
    ));
    out.push_str(&format!("\n<!-- sheaf-fingerprint: {fingerprint} -->\n"));
    out
}

/// Gathers strictly allowlisted facts that identify Sheaf & OS characteristics
/// without exposing repo paths, usernames, hostnames, diffs, or file names.
pub fn collect_allowlisted_facts(repo_hint: Option<&Path>) -> Value {
    let kernel_release = sanitized_kernel_release();
    let probe_path = repo_hint
        .filter(|p| p.exists())
        .map(Path::to_path_buf)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("/"));
    let filesystem_type = detect_filesystem_type(&probe_path);

    let mut store_format = "unknown".to_owned();
    let mut daemon_status = "unknown".to_owned();
    let mut backend = "unknown".to_owned();
    let mut open_conflicts = Value::String("unknown".to_owned());
    let mut commit_uncertain = Value::String("unknown".to_owned());

    if let Some(root) = repo_hint.filter(|p| p.exists()) {
        match probe(root) {
            Ok(StoreProbe::V2 { major, minor }) => {
                store_format = format!("v2.{major}.{minor}");
                match call(root, &Request::new(1, "status", json!({ "compact": true }))) {
                    Ok(Response {
                        error: None,
                        result: Some(st),
                        ..
                    }) => {
                        let conflicts = st
                            .get("open_conflicts")
                            .and_then(Value::as_u64)
                            .unwrap_or(0);
                        let uncertain = st
                            .get("commit_uncertain")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        daemon_status = if conflicts > 0 || uncertain {
                            "degraded".to_owned()
                        } else {
                            "healthy".to_owned()
                        };
                        let raw_backend = st
                            .get("backend")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown");
                        backend = match raw_backend {
                            "watcher" | "fuse" | "winfsp" | "offline" => raw_backend.to_owned(),
                            _ => "unknown".to_owned(),
                        };
                        open_conflicts = json!(conflicts);
                        commit_uncertain = json!(uncertain);
                    }
                    Ok(Response { error: Some(_), .. }) => {
                        daemon_status = "error".to_owned();
                    }
                    Ok(_) => {
                        daemon_status = "error".to_owned();
                    }
                    Err(_) => {
                        let sock = sheaf_protocol::socket_path(root);
                        daemon_status = if sock.exists() {
                            "unreachable_or_crashed".to_owned()
                        } else {
                            "offline".to_owned()
                        };
                        backend = "offline".to_owned();
                    }
                }
            }
            Ok(StoreProbe::Legacy) => store_format = "legacy_v1".to_owned(),
            Ok(StoreProbe::Unrecognized { .. }) => store_format = "unrecognized".to_owned(),
            Ok(StoreProbe::Absent) => store_format = "absent".to_owned(),
            Err(_) => store_format = "unknown".to_owned(),
        }
    }

    json!({
        "sheaf_version": env!("CARGO_PKG_VERSION"),
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "kernel_release": kernel_release,
        "filesystem_type": filesystem_type,
        "store_format": store_format,
        "backend": backend,
        "daemon_status": daemon_status,
        "open_conflicts": open_conflicts,
        "commit_uncertain": commit_uncertain,
    })
}

fn sanitized_kernel_release() -> String {
    #[cfg(target_os = "linux")]
    {
        if let Ok(raw) = fs::read_to_string("/proc/sys/kernel/osrelease") {
            let numeric: String = raw
                .trim()
                .chars()
                .take_while(|c| c.is_ascii_digit() || *c == '.')
                .collect();
            let trimmed = numeric.trim_end_matches('.');
            if !trimmed.is_empty() {
                return trimmed.to_owned();
            }
        }
    }
    "unknown".to_owned()
}

fn detect_filesystem_type(path: &Path) -> &'static str {
    #[cfg(target_os = "linux")]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        if let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) {
            let mut st: libc::statfs = unsafe { std::mem::zeroed() };
            let rc = unsafe { libc::statfs(c_path.as_ptr(), &mut st) };
            if rc == 0 {
                return match st.f_type as u64 {
                    0xEF53 => "ext4",
                    0x9123_683E => "btrfs",
                    0x5846_5342 => "xfs",
                    0x0102_1994 => "tmpfs",
                    0x794C_7630 => "overlayfs",
                    0x6573_5546 => "fuse",
                    0x2FC1_2FC1 => "zfs",
                    0xF2F5_2010 => "f2fs",
                    0x6969 => "nfs",
                    _ => "unknown",
                };
            }
        }
    }
    let _ = path;
    "unknown"
}

/// Scans free-text fields for secrets, local paths, usernames, hostnames,
/// repo identifiers, emails, private IPs, and pasted raw diffs.
/// Never echoes sensitive text in findings.
pub fn scan_privacy_and_secrets(
    fields: &[(&str, &str)],
    repo_root: Option<&Path>,
) -> Vec<PrivacyFinding> {
    let username = detect_local_username();
    let hostname = detect_local_hostname();
    scan_privacy_and_secrets_with_env(
        fields,
        repo_root,
        username.as_deref(),
        hostname.as_deref(),
    )
}

/// Deterministic privacy scanner accepting explicit local `username` and `hostname`.
pub fn scan_privacy_and_secrets_with_env(
    fields: &[(&str, &str)],
    repo_root: Option<&Path>,
    username: Option<&str>,
    hostname: Option<&str>,
) -> Vec<PrivacyFinding> {
    let secret_res = [
        Regex::new(r"(?i)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----").unwrap(),
        Regex::new(r"\b(?:ghp_[A-Za-z0-9]{10,}|github_pat_[A-Za-z0-9_]{10,}|gho_[A-Za-z0-9]{10,}|sk-[A-Za-z0-9_-]{12,}|AKIA[0-9A-Z]{16}|xox[baprs]-[A-Za-z0-9-]{10,})").unwrap(),
        Regex::new(r"\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{6,}\b").unwrap(),
        Regex::new(r"(?i)authorization\s*:\s*(?:bearer|basic)\s+\S+").unwrap(),
        Regex::new(r#"(?i)(?:^|[^A-Za-z0-9_])['"]?(?:api_?key|secret_?key|access_?token|auth_?token|bearer_?token|refresh_?token|client_?secret|private_?key|password|passwd|secret|credential)['"]?\s*[:=]\s*['"]?[A-Za-z0-9/+=._-]{6,}"#).unwrap(),
    ];
    let url_re = Regex::new(r#"https?://[^\s"'`<>)]+"#).unwrap();
    let sheaf_literal_re =
        Regex::new(r"(?:\bagent/mcp|\.agent/skills/sheaf/SKILL\.md|\bsheaf_v2_[a-z0-9_]+)\b").unwrap();
    let path_res = [
        Regex::new(r#"(?:^|[\s("'`=:,\[{;])/(?:home|Users|root|tmp|var|etc|opt|mnt|media|srv)/[^\s"'`<>),;]+"#).unwrap(),
        Regex::new(r#"(?:^|[\s("'`=:,\[{;])/[A-Za-z0-9._~+-]+(?:/[A-Za-z0-9._~+-]+)+"#).unwrap(),
        Regex::new(r#"(?:^|[\s("'`=:,\[{;])~/[^\s"'`<>),;]+"#).unwrap(),
        Regex::new(r#"(?:^|[\s("'`=:,\[{;])[A-Za-z]:\\[^\s"'`<>),;]+"#).unwrap(),
        Regex::new(r#"(?:^|[\s("'`=:,\[{;])\\\\[A-Za-z0-9._-]+\\[^\s"'`<>),;]+"#).unwrap(),
    ];
    let email_re = Regex::new(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b").unwrap();
    let private_ip_re = Regex::new(
        r"\b(?:10\.\d{1,3}\.\d{1,3}\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3}|192\.168\.\d{1,3}\.\d{1,3}|127\.\d{1,3}\.\d{1,3}\.\d{1,3})\b",
    )
    .unwrap();
    let diff_re = Regex::new(r"(?m)^(?:---\s+a/|^\+\+\+\s+b/|@@\s+-\d+(?:,\d+)?\s+\+\d+|diff --git\s+)").unwrap();

    let username_re = username.and_then(|u| {
        if u.len() >= 3 && !matches!(u.to_ascii_lowercase().as_str(), "root" | "user" | "admin") {
            Regex::new(&format!(r"(?i)\b{}\b", regex::escape(u))).ok()
        } else {
            None
        }
    });
    let hostname_re = hostname.and_then(|h| {
        if h.len() >= 3 && !matches!(h.to_ascii_lowercase().as_str(), "localhost" | "host") {
            Regex::new(&format!(r"(?i)\b{}\b", regex::escape(h))).ok()
        } else {
            None
        }
    });
    let repo_basename_re = repo_root
        .and_then(|p| p.file_name())
        .map(|s| s.to_string_lossy().into_owned())
        .filter(|n| {
            n.len() >= 5
                && !matches!(
                    n.to_ascii_lowercase().as_str(),
                    "sheaf" | "sheafd" | "sheaf-cli" | "sheaf-mcp" | "sheaf-core" | "sheaf-store"
                )
        })
        .and_then(|n| Regex::new(&format!(r"(?i)\b{}\b", regex::escape(&n))).ok());

    let mut findings = Vec::new();
    let mut seen: BTreeSet<(String, &'static str)> = BTreeSet::new();
    let mut push = |field: &str, category: &'static str, reason: &str| {
        if seen.insert((field.to_owned(), category)) {
            findings.push(PrivacyFinding {
                field: field.to_owned(),
                category,
                reason: reason.to_owned(),
            });
        }
    };

    for &(field, text) in fields {
        if text.is_empty() {
            continue;
        }
        if secret_res.iter().any(|re| re.is_match(text))
            || contains_high_entropy_token(text)
            || url_re
                .find_iter(text)
                .any(|m| url_contains_sensitive_material(m.as_str()))
        {
            push(
                field,
                "secret_token",
                "contains a token, private key, credential, or high-entropy secret string",
            );
        }
        let scan_for_paths = url_re.replace_all(text, " URL ");
        // URL paths are not filesystem paths, but can still contain local
        // machine, user or project names.
        let scan_for_ident = sheaf_literal_re.replace_all(text, " SHEAF_LITERAL ");
        let has_unsafe_path = path_res.iter().any(|re| {
            re.find_iter(&scan_for_paths).any(|m| {
                let trimmed = m
                    .as_str()
                    .trim_start_matches(|c: char| {
                        c.is_whitespace()
                            || matches!(c, '(' | '"' | '\'' | '`' | '=' | ':' | ',' | '[' | '{' | ';')
                    });
                !is_safe_os_system_path(trimmed)
            })
        });
        if has_unsafe_path
            || repo_root.is_some_and(|r| {
                let rs = r.display().to_string();
                rs.len() >= 4 && text.contains(&rs)
            })
        {
            push(
                field,
                "local_path",
                "contains a local filesystem or repository path",
            );
        }
        if let Some(ref re) = username_re {
            if re.is_match(&scan_for_ident) {
                push(field, "username", "contains the local OS username");
            }
        }
        if let Some(ref re) = hostname_re {
            if re.is_match(&scan_for_ident) {
                push(field, "hostname", "contains the local machine hostname");
            }
        }
        if let Some(ref re) = repo_basename_re {
            if re.is_match(&scan_for_ident) {
                push(
                    field,
                    "repo_identifier",
                    "mentions the local repository directory name",
                );
            }
        }
        if email_re.is_match(text) {
            push(field, "email_address", "contains an email address");
        }
        if private_ip_re.is_match(text) {
            push(
                field,
                "private_ip",
                "contains a private/loopback IPv4 address",
            );
        }
        if diff_re.is_match(text) {
            push(
                field,
                "raw_diff_or_trace",
                "contains pasted unified diff headers",
            );
        }
    }
    findings
}

fn is_safe_os_system_path(raw: &str) -> bool {
    let p = raw.trim_matches(|c: char| {
        matches!(
            c,
            '"' | '\'' | '`' | '(' | ')' | ',' | ';' | ':' | '[' | ']' | '{' | '}' | '=' | '.'
        )
    });
    if p.is_empty() || p.contains("..") || p.contains('\\') || !p.starts_with('/') {
        return false;
    }
    if matches!(
        p,
        "/dev/fuse"
            | "/dev/null"
            | "/dev/zero"
            | "/dev/urandom"
            | "/dev/random"
            | "/dev/shm"
            | "/dev/tty"
            | "/etc/fuse.conf"
            | "/proc/filesystems"
            | "/proc/mounts"
            | "/proc/version"
            | "/proc/cpuinfo"
            | "/proc/meminfo"
    ) {
        return true;
    }
    for prefix in ["/proc/self/", "/proc/sys/", "/sys/fs/", "/sys/kernel/"] {
        if let Some(rest) = p.strip_prefix(prefix) {
            return !rest.is_empty()
                && rest
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/'));
        }
    }
    for prefix in ["/usr/bin/", "/usr/local/bin/", "/bin/"] {
        if let Some(name) = p.strip_prefix(prefix) {
            return !name.is_empty()
                && !name.contains('/')
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '+' | '-'));
        }
    }
    false
}

fn url_contains_sensitive_material(url: &str) -> bool {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
        .or_else(|| {
            let lower = url.get(..8).map(|s| s.to_ascii_lowercase());
            if lower.as_deref() == Some("https://") {
                Some(&url[8..])
            } else if url
                .get(..7)
                .map(|s| s.to_ascii_lowercase())
                .as_deref()
                == Some("http://")
            {
                Some(&url[7..])
            } else {
                None
            }
        });
    let Some(rest) = rest else {
        return false;
    };

    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..auth_end];
    if authority.contains('@') {
        return true;
    }

    let after_auth = &rest[auth_end..];
    let qf_start = after_auth.find(['?', '#']).unwrap_or(after_auth.len());
    let path_part = &after_auth[..qf_start];
    let query_and_frag = &after_auth[qf_start..];

    let segments: Vec<&str> = path_part.split('/').filter(|s| !s.is_empty()).collect();
    for win in segments.windows(2) {
        let label = win[0].to_ascii_lowercase();
        let val = win[1].trim_end_matches(|c: char| ",.;:()[]{}\"'`".contains(c));
        if matches!(
            label.as_str(),
            "token" | "tokens" | "secret" | "secrets" | "hooks" | "webhook"
        ) && val.len() >= 8
        {
            return true;
        }
    }

    for param in query_and_frag.split(['?', '&', ';', '#']) {
        if param.is_empty() {
            continue;
        }
        let (key_opt, val_raw) = match param.split_once('=') {
            Some((k, v)) => (Some(k), v),
            None => (None, param),
        };
        let val = val_raw.trim_end_matches(|c: char| ",.;:()[]{}\"'`".contains(c));
        if let Some(raw_k) = key_opt {
            let k = raw_k.trim().to_ascii_lowercase();
            let sensitive_key = matches!(
                k.as_str(),
                "token"
                    | "secret"
                    | "sig"
                    | "signature"
                    | "key"
                    | "apikey"
                    | "api-key"
                    | "api_key"
                    | "auth"
                    | "jwt"
                    | "session"
                    | "session_id"
                    | "session-id"
                    | "sid"
                    | "password"
                    | "passwd"
                    | "credential"
                    | "cred"
                    | "oauth"
                    | "bearer"
                    | "sas"
                    | "nonce"
                    | "code"
                    | "x-amz-signature"
                    | "x-amz-security-token"
                    | "x-amz-credential"
                    | "x-goog-signature"
                    | "access_token"
                    | "auth_token"
                    | "refresh_token"
                    | "client_secret"
                    | "secret_key"
                    | "private_key"
            ) || k.ends_with("_token")
                || k.ends_with("-token")
                || k.ends_with("_secret")
                || k.ends_with("-secret")
                || k.ends_with("_key")
                || k.ends_with("-key")
                || k.ends_with("_sig")
                || k.ends_with("-sig");
            if sensitive_key && val.len() >= 3 {
                return true;
            }
        }
        if val.len() >= 16 {
            let has_alpha = val.chars().any(|c| c.is_ascii_alphabetic());
            let has_digit = val.chars().any(|c| c.is_ascii_digit());
            if has_alpha && has_digit && shannon_entropy(val.as_bytes()) >= 3.6 {
                return true;
            }
        }
    }

    false
}

fn contains_high_entropy_token(text: &str) -> bool {
    static PUBLIC_ID: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(concat!(
            r"^(?:sheaf-fp-[0-9a-f]{16}|sheaf-issue-[0-9a-f]{32}|",
            r"tplan-[0-9a-f]{16}-[0-9a-f]{16}|vplan-[0-9a-f]{16}-[0-9a-f]{16}-[0-9a-f]{16}|",
            r"sheaf_v2_[a-z_]+)$"
        )).unwrap()
    });
    for tok in text.split(|c: char| {
        c.is_whitespace() || matches!(c, '=' | ':' | '?' | '&' | '#' | ';')
    }) {
        let cleaned = tok.trim_matches(|c: char| ",.;:()[]{}\"'`".contains(c));
        if cleaned.len() < 24 {
            continue;
        }
        if PUBLIC_ID.is_match(cleaned) {
            continue;
        }
        if cleaned.contains('/') || cleaned.contains('\\') {
            continue;
        }
        let has_alpha = cleaned.chars().any(|c| c.is_ascii_alphabetic());
        let has_digit = cleaned.chars().any(|c| c.is_ascii_digit());
        if !(has_alpha && has_digit) {
            continue;
        }
        if shannon_entropy(cleaned.as_bytes()) >= 3.8 {
            return true;
        }
    }
    false
}

fn shannon_entropy(bytes: &[u8]) -> f64 {
    if bytes.is_empty() {
        return 0.0;
    }
    let mut counts = [0usize; 256];
    for &b in bytes {
        counts[b as usize] += 1;
    }
    let len = bytes.len() as f64;
    counts
        .iter()
        .filter(|&&c| c > 0)
        .map(|&c| {
            let p = c as f64 / len;
            -p * p.log2()
        })
        .sum()
}

fn detect_local_username() -> Option<String> {
    for key in ["USER", "LOGNAME", "USERNAME"] {
        if let Ok(v) = std::env::var(key) {
            let t = v.trim();
            if !t.is_empty() {
                return Some(t.to_owned());
            }
        }
    }
    None
}

fn detect_local_hostname() -> Option<String> {
    if let Ok(v) = std::env::var("HOSTNAME") {
        let short = v.trim().split('.').next().unwrap_or("").trim();
        if !short.is_empty() {
            return Some(short.to_owned());
        }
    }
    if let Ok(raw) = fs::read_to_string("/etc/hostname") {
        let short = raw.trim().split('.').next().unwrap_or("").trim();
        if !short.is_empty() {
            return Some(short.to_owned());
        }
    }
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
        if rc == 0 {
            let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            if let Ok(s) = std::str::from_utf8(&buf[..nul]) {
                let short = s.trim().split('.').next().unwrap_or("").trim();
                if !short.is_empty() {
                    return Some(short.to_owned());
                }
            }
        }
    }
    None
}

fn canon_with_missing_tail(path: &Path) -> Result<PathBuf, String> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|err| format!("cannot resolve working directory for draft path: {err}"))?
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for comp in abs.components() {
        match comp {
            std::path::Component::Prefix(p) => normalized.push(p.as_os_str()),
            std::path::Component::RootDir => normalized.push(comp.as_os_str()),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            std::path::Component::Normal(c) => normalized.push(c),
        }
    }
    let mut existing = normalized.as_path();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if fs::symlink_metadata(existing).is_ok() {
            let mut base = existing.canonicalize().unwrap_or_else(|_| existing.to_path_buf());
            for seg in tail.into_iter().rev() {
                base.push(seg);
            }
            return Ok(base);
        }
        let Some(name) = existing.file_name() else {
            return Ok(normalized);
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            return Ok(normalized);
        };
        existing = parent;
    }
}

fn has_project_marker_ancestor(path: &Path) -> bool {
    let mut cur = Some(path);
    while let Some(dir) = cur {
        if fs::symlink_metadata(dir.join(".sheaf")).is_ok()
            || fs::symlink_metadata(dir.join(".git")).is_ok()
        {
            return true;
        }
        cur = dir.parent();
    }
    false
}

fn resolve_private_draft_dir(repo_root: Option<&Path>) -> Result<PathBuf, String> {
    let custom = std::env::var(DRAFT_DIR_ENV).ok();
    resolve_draft_dir_from(custom.as_deref(), repo_root)
}

fn resolve_draft_dir_from(custom: Option<&str>, repo_root: Option<&Path>) -> Result<PathBuf, String> {
    let dir = match custom.map(str::trim).filter(|s| !s.is_empty()) {
        Some(t) => PathBuf::from(t),
        None => default_state_draft_dir(),
    };

    let dir_resolved = canon_with_missing_tail(&dir)?;
    if let Some(repo) = repo_root {
        let repo_canon = canon_with_missing_tail(repo)?;
        if dir_resolved.starts_with(&repo_canon) {
            return Err(
                "refusing to write private issue draft inside the tracked project directory"
                    .to_owned(),
            );
        }
    }
    if has_project_marker_ancestor(&dir_resolved) {
        return Err(
            "refusing to write private issue draft inside a repository tree (.sheaf/.git ancestor)"
                .to_owned(),
        );
    }
    Ok(dir_resolved)
}

fn default_state_draft_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME") {
        let t = xdg.trim();
        if !t.is_empty() {
            return PathBuf::from(t).join("sheaf").join("issue-drafts");
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let t = home.trim();
        if !t.is_empty() {
            return PathBuf::from(t)
                .join(".local")
                .join("state")
                .join("sheaf")
                .join("issue-drafts");
        }
    }
    std::env::temp_dir().join("sheaf-issue-drafts")
}

fn save_private_draft(
    repo_root: Option<&Path>,
    tracker_url: &str,
    fingerprint: &str,
    title: &str,
    labels: &[String],
    markdown: &str,
    reason: Option<&str>,
) -> Result<PathBuf, String> {
    let dir = resolve_private_draft_dir(repo_root)?;
    save_private_draft_in(
        &dir,
        tracker_url,
        fingerprint,
        title,
        labels,
        markdown,
        reason,
    )
}

fn save_private_draft_in(
    dir: &Path,
    tracker_url: &str,
    fingerprint: &str,
    title: &str,
    labels: &[String],
    markdown: &str,
    reason: Option<&str>,
) -> Result<PathBuf, String> {
    ensure_private_dir(dir)?;
    let ts_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let path = dir.join(format!("{fingerprint}-{ts_ns}.json"));
    let payload = json!({
        "tracker_url": tracker_url,
        "fingerprint": fingerprint,
        "title": title,
        "labels": labels,
        "markdown": markdown,
        "reason": reason,
        "saved_at_unix_ns": ts_ns as u64,
    });
    write_private_json_0600(&path, &payload, false)?;
    Ok(path)
}

fn tracker_ledger_key(tracker_url: &str, fingerprint: &str) -> String {
    let mut h = blake3::Hasher::new();
    h.update(b"sheaf-ledger-v1\0");
    update_len_prefixed(&mut h, tracker_url.as_bytes());
    update_len_prefixed(&mut h, fingerprint.as_bytes());
    h.finalize().to_hex().as_str()[..20].to_owned()
}

fn ensure_private_dir(dir: &Path) -> Result<(), String> {
    fs::create_dir_all(dir).map_err(|err| format!("create private draft dir: {err}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

fn write_private_json_0600(path: &Path, payload: &Value, allow_overwrite: bool) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(payload).map_err(|err| err.to_string())?;
    let mut opts = fs::OpenOptions::new();
    opts.write(true);
    if allow_overwrite {
        opts.create(true).truncate(true);
    } else {
        opts.create_new(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(path)
        .map_err(|err| format!("open private draft {}: {err}", path.display()))?;
    f.write_all(&bytes)
        .map_err(|err| format!("write private draft {}: {err}", path.display()))?;
    f.sync_all()
        .map_err(|err| format!("sync private draft {}: {err}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

fn write_submitted_ledger(
    dir: &Path,
    key: &str,
    tracker_url: &str,
    fingerprint: &str,
    issue_record: &Value,
) -> Result<(), String> {
    ensure_private_dir(dir)?;
    let path = dir.join(format!("submitted-{key}.json"));
    write_private_json_0600(
        &path,
        &json!({
            "tracker_url": tracker_url,
            "fingerprint": fingerprint,
            "issue": issue_record,
        }),
        true,
    )
}

fn read_submitted_ledger(dir: &Path, key: &str) -> Option<Value> {
    let path = dir.join(format!("submitted-{key}.json"));
    let raw = fs::read_to_string(path).ok()?;
    let val: Value = serde_json::from_str(&raw).ok()?;
    val.get("issue").cloned().or(Some(val))
}

#[allow(clippy::too_many_arguments)]
fn ambiguous_fallback(
    state_dir: &Path,
    tracker_url: &str,
    fingerprint: &str,
    title: &str,
    labels: &[String],
    markdown: &str,
    draft_reason: &str,
    detail: impl Into<String>,
) -> Result<Value, String> {
    let draft_path = save_private_draft_in(
        state_dir,
        tracker_url,
        fingerprint,
        title,
        labels,
        markdown,
        Some(draft_reason),
    )?;
    Ok(json!({
        "status": "ambiguous_network_failure",
        "submitted": Value::Null,
        "tracker_url": tracker_url,
        "fingerprint": fingerprint,
        "draft_path": draft_path.display().to_string(),
        "reason": detail.into(),
    }))
}

fn submit_to_tracker(
    repo_root: Option<&Path>,
    tracker_url: &str,
    fingerprint: &str,
    title: &str,
    labels: &[String],
    markdown: &str,
) -> Result<Value, String> {
    let state_dir = resolve_private_draft_dir(repo_root)?;
    let key = tracker_ledger_key(tracker_url, fingerprint);
    if let Some(existing) = read_submitted_ledger(&state_dir, &key) {
        return Ok(json!({
            "status": "duplicate_found",
            "submitted": false,
            "tracker_url": tracker_url,
            "fingerprint": fingerprint,
            "duplicate_of": existing,
            "source": "local_ledger",
        }));
    }
    if let Some(gh_repo) = parse_github_repo(tracker_url) {
        return submit_via_gh(
            &state_dir,
            &key,
            tracker_url,
            &gh_repo,
            fingerprint,
            title,
            labels,
            markdown,
        );
    }
    if tracker_url.starts_with("http://") {
        return submit_via_http_plain(
            &state_dir,
            &key,
            tracker_url,
            fingerprint,
            title,
            labels,
            markdown,
        );
    }
    ambiguous_fallback(
        &state_dir,
        tracker_url,
        fingerprint,
        title,
        labels,
        markdown,
        "unsupported_tracker_transport",
        "no supported client transport for custom https tracker URL; private local draft saved",
    )
}

fn parse_github_repo(url: &str) -> Option<String> {
    let rest = url.strip_prefix("https://github.com/")?;
    let mut parts = rest.trim_end_matches('/').split('/');
    let owner = parts.next()?;
    let repo = parts.next()?;
    if owner.is_empty() || repo.is_empty() {
        return None;
    }
    Some(format!("{owner}/{repo}"))
}

#[allow(clippy::too_many_arguments)]
fn submit_via_gh(
    state_dir: &Path,
    ledger_key: &str,
    tracker_url: &str,
    gh_repo: &str,
    fingerprint: &str,
    title: &str,
    labels: &[String],
    markdown: &str,
) -> Result<Value, String> {
    // 1. Fail-closed duplicate check via `gh issue list`.
    let search_q = format!("{fingerprint} in:body");
    match Command::new("gh")
        .args([
            "issue",
            "list",
            "--repo",
            gh_repo,
            "--state",
            "all",
            "--search",
            &search_q,
            "--limit",
            "5",
            "--json",
            "number,url,title",
        ])
        .output()
    {
        Ok(out) if out.status.success() => {
            let items: Vec<Value> = match serde_json::from_slice::<Value>(&out.stdout) {
                Ok(Value::Array(items)) => items,
                Ok(_) | Err(_) => {
                    return ambiguous_fallback(
                        state_dir,
                        tracker_url,
                        fingerprint,
                        title,
                        labels,
                        markdown,
                        "gh_duplicate_check_malformed",
                        "malformed JSON from `gh issue list`; refusing duplicate-unsafe creation",
                    );
                }
            };
            if let Some(first) = items.into_iter().next() {
                let _ = write_submitted_ledger(state_dir, ledger_key, tracker_url, fingerprint, &first);
                return Ok(json!({
                    "status": "duplicate_found",
                    "submitted": false,
                    "tracker_url": tracker_url,
                    "fingerprint": fingerprint,
                    "duplicate_of": first,
                }));
            }
        }
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return ambiguous_fallback(
                state_dir,
                tracker_url,
                fingerprint,
                title,
                labels,
                markdown,
                "gh_duplicate_check_failed",
                if stderr.is_empty() {
                    format!("`gh issue list` exited with {}; refusing issue creation", out.status)
                } else {
                    format!("`gh issue list` failed ({stderr}); refusing issue creation")
                },
            );
        }
        Err(err) => {
            return ambiguous_fallback(
                state_dir,
                tracker_url,
                fingerprint,
                title,
                labels,
                markdown,
                "gh_unavailable",
                format!("failed to invoke `gh issue list`: {err}"),
            );
        }
    }

    // Refuse blind retry if a previous `gh issue create` attempt ended ambiguously (may still be indexing).
    let pending_path = state_dir.join(format!("pending-{ledger_key}.json"));
    if pending_path.exists() {
        return ambiguous_fallback(
            state_dir,
            tracker_url,
            fingerprint,
            title,
            labels,
            markdown,
            "gh_pending_ambiguous_retry",
            "a previous `gh issue create` attempt for this payload had an ambiguous outcome and may still be indexing remotely; refusing duplicate creation",
        );
    }
    ensure_private_dir(state_dir)?;
    write_private_json_0600(
        &pending_path,
        &json!({
            "tracker_url": tracker_url,
            "fingerprint": fingerprint,
            "title": title,
        }),
        true,
    )?;

    // 2. Create issue.
    let mut cmd = Command::new("gh");
    cmd.args(["issue", "create", "--repo", gh_repo, "--title", title, "--body", markdown]);
    for label in labels {
        cmd.args(["--label", label]);
    }
    match cmd.output() {
        Ok(out) if out.status.success() => {
            let url = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            let rec = json!({ "issue_url": url });
            let _ = write_submitted_ledger(state_dir, ledger_key, tracker_url, fingerprint, &rec);
            let _ = fs::remove_file(&pending_path);
            Ok(json!({
                "status": "submitted",
                "submitted": true,
                "tracker_url": tracker_url,
                "issue_url": url,
                "fingerprint": fingerprint,
            }))
        }
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            ambiguous_fallback(
                state_dir,
                tracker_url,
                fingerprint,
                title,
                labels,
                markdown,
                "gh_submit_failed_or_ambiguous",
                if stderr.is_empty() {
                    format!("gh exited with {}", out.status)
                } else {
                    stderr
                },
            )
        }
        Err(err) => {
            if err.kind() == std::io::ErrorKind::NotFound {
                let _ = fs::remove_file(&pending_path);
            }
            ambiguous_fallback(
                state_dir,
                tracker_url,
                fingerprint,
                title,
                labels,
                markdown,
                "gh_unavailable",
                format!("failed to invoke gh CLI: {err}"),
            )
        }
    }
}

fn parse_http_url(url: &str) -> Result<(String, u16, String), String> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| format!("expected http:// URL, got {url}"))?;
    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = if let Some(idx) = host_port.rfind(':') {
        let p_str = &host_port[idx + 1..];
        if let Ok(port) = p_str.parse::<u16>() {
            (&host_port[..idx], port)
        } else {
            (host_port, 80)
        }
    } else {
        (host_port, 80)
    };
    if host.is_empty() {
        return Err("tracker URL missing host".to_owned());
    }
    Ok((host.to_owned(), port, path.to_owned()))
}

struct HttpResp {
    status_code: u16,
    body: Vec<u8>,
}

fn decode_chunked_body(raw: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let Some(rel_crlf) = raw[pos..].windows(2).position(|w| w == b"\r\n") else {
            return Err("truncated chunked HTTP response (incomplete chunk size)".to_owned());
        };
        let size_line = std::str::from_utf8(&raw[pos..pos + rel_crlf])
            .map_err(|_| "non-UTF-8 HTTP chunk size line".to_owned())?;
        let hex_part = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex_part, 16)
            .map_err(|_| format!("invalid HTTP chunk size: {hex_part:?}"))?;
        pos += rel_crlf + 2;
        if chunk_len == 0 {
            if raw[pos..].starts_with(b"\r\n") {
                return Ok(out);
            }
            if let Some(end_trailers) = raw[pos..].windows(4).position(|w| w == b"\r\n\r\n") {
                let _ = end_trailers;
                return Ok(out);
            }
            return Err("truncated chunked HTTP response (missing closing CRLF)".to_owned());
        }
        let end = pos
            .checked_add(chunk_len)
            .ok_or_else(|| "HTTP chunk size overflow".to_owned())?;
        if end + 2 > raw.len() {
            return Err("truncated chunked HTTP response body".to_owned());
        }
        if &raw[end..end + 2] != b"\r\n" {
            return Err("malformed chunked HTTP framing (missing CRLF after chunk)".to_owned());
        }
        out.extend_from_slice(&raw[pos..end]);
        pos = end + 2;
    }
}

fn http_request_plain(
    host: &str,
    port: u16,
    req_bytes: &[u8],
) -> Result<HttpResp, String> {
    let addr_str = format!("{host}:{port}");
    let addrs: Vec<SocketAddr> = addr_str
        .to_socket_addrs()
        .map_err(|err| format!("resolve {addr_str}: {err}"))?
        .collect();
    let Some(&addr) = addrs.first() else {
        return Err(format!("no socket addresses for {addr_str}"));
    };
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .map_err(|err| format!("connect {addr}: {err}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    stream
        .write_all(req_bytes)
        .map_err(|err| format!("write HTTP request: {err}"))?;
    let _ = stream.flush();

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|err| format!("read HTTP response: {err}"))?;
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed or truncated HTTP response (missing header terminator)".to_owned())?;
    let head = std::str::from_utf8(&raw[..sep])
        .map_err(|_| "non-UTF-8 HTTP response header".to_owned())?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "empty HTTP response status line".to_owned())?;
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("malformed HTTP status line: {status_line}"))?;

    let mut is_chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            let key = name.trim().to_ascii_lowercase();
            let v = val.trim();
            if key == "transfer-encoding" {
                if v.split(',').any(|tok| tok.trim().eq_ignore_ascii_case("chunked")) {
                    is_chunked = true;
                }
            } else if key == "content-length" {
                let parsed = v
                    .parse::<usize>()
                    .map_err(|_| format!("invalid Content-Length header: {v:?}"))?;
                if content_length.is_some_and(|prev| prev != parsed) {
                    return Err("conflicting Content-Length headers".to_owned());
                }
                content_length = Some(parsed);
            }
        }
    }

    let raw_body = &raw[sep + 4..];
    let body = if is_chunked {
        decode_chunked_body(raw_body)?
    } else if let Some(expected_len) = content_length {
        if raw_body.len() < expected_len {
            return Err(format!(
                "truncated HTTP response body (expected {expected_len} bytes, got {})",
                raw_body.len()
            ));
        }
        raw_body[..expected_len].to_vec()
    } else {
        raw_body.to_vec()
    };

    Ok(HttpResp { status_code, body })
}

#[allow(clippy::too_many_arguments)]
fn submit_via_http_plain(
    state_dir: &Path,
    ledger_key: &str,
    tracker_url: &str,
    fingerprint: &str,
    title: &str,
    labels: &[String],
    markdown: &str,
) -> Result<Value, String> {
    let (host, port, base_path) = parse_http_url(tracker_url)?;
    let host_hdr = format!("{host}:{port}");
    let sep = if base_path.contains('?') { '&' } else { '?' };
    let search_target = format!("{base_path}{sep}q={fingerprint}");
    let get_req = format!(
        "GET {search_target} HTTP/1.1\r\nHost: {host_hdr}\r\nAccept: application/json\r\nConnection: close\r\n\r\n"
    );

    // Fail CLOSED on duplicate lookup: network failure, non-2xx, or malformed JSON aborts before POST.
    let dup_resp = match http_request_plain(&host, port, get_req.as_bytes()) {
        Ok(resp) => resp,
        Err(err) => {
            return ambiguous_fallback(
                state_dir,
                tracker_url,
                fingerprint,
                title,
                labels,
                markdown,
                "http_duplicate_check_error",
                format!("duplicate lookup failed ({err}); refusing POST"),
            );
        }
    };
    if !(200..300).contains(&dup_resp.status_code) {
        return ambiguous_fallback(
            state_dir,
            tracker_url,
            fingerprint,
            title,
            labels,
            markdown,
            "http_duplicate_check_status",
            format!(
                "duplicate lookup returned HTTP status {}; refusing POST",
                dup_resp.status_code
            ),
        );
    }
    let dup_val: Value = match serde_json::from_slice(&dup_resp.body) {
        Ok(val) => val,
        Err(err) => {
            return ambiguous_fallback(
                state_dir,
                tracker_url,
                fingerprint,
                title,
                labels,
                markdown,
                "http_duplicate_check_malformed_json",
                format!("duplicate lookup returned invalid JSON ({err}); refusing POST"),
            );
        }
    };
    let existing = match &dup_val {
        Value::Array(arr) => arr.first().cloned(),
        Value::Object(map) => map
            .get("duplicates")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first().cloned())
            .or_else(|| map.get("duplicate").filter(|v| !v.is_null()).cloned()),
        _ => {
            return ambiguous_fallback(
                state_dir,
                tracker_url,
                fingerprint,
                title,
                labels,
                markdown,
                "http_duplicate_check_unexpected_shape",
                "duplicate lookup returned unexpected JSON type; refusing POST",
            );
        }
    };
    if let Some(existing) = existing {
        let _ = write_submitted_ledger(state_dir, ledger_key, tracker_url, fingerprint, &existing);
        return Ok(json!({
            "status": "duplicate_found",
            "submitted": false,
            "tracker_url": tracker_url,
            "fingerprint": fingerprint,
            "duplicate_of": existing,
        }));
    }

    let payload = json!({
        "title": title,
        "body": markdown,
        "labels": labels,
        "fingerprint": fingerprint,
    });
    let body_bytes = serde_json::to_vec(&payload).map_err(|err| err.to_string())?;
    let post_req_head = format!(
        "POST {base_path} HTTP/1.1\r\nHost: {host_hdr}\r\nContent-Type: application/json\r\nIdempotency-Key: {fingerprint}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body_bytes.len()
    );
    let mut full_req = Vec::with_capacity(post_req_head.len() + body_bytes.len());
    full_req.extend_from_slice(post_req_head.as_bytes());
    full_req.extend_from_slice(&body_bytes);

    match http_request_plain(&host, port, &full_req) {
        Ok(resp) if (200..300).contains(&resp.status_code) => {
            let body_json: Value = if resp.body.trim_ascii().is_empty() {
                json!({ "status": resp.status_code })
            } else {
                match serde_json::from_slice(&resp.body) {
                    Ok(val) => val,
                    Err(err) => {
                        return ambiguous_fallback(
                            state_dir,
                            tracker_url,
                            fingerprint,
                            title,
                            labels,
                            markdown,
                            "http_submit_malformed_json",
                            format!("HTTP creation response was not valid JSON ({err})"),
                        );
                    }
                }
            };
            let _ = write_submitted_ledger(state_dir, ledger_key, tracker_url, fingerprint, &body_json);
            Ok(json!({
                "status": "submitted",
                "submitted": true,
                "tracker_url": tracker_url,
                "fingerprint": fingerprint,
                "issue": body_json,
            }))
        }
        Ok(resp) if resp.status_code == 409 => {
            let body_json: Value = serde_json::from_slice(&resp.body)
                .unwrap_or_else(|_| json!({ "status": 409 }));
            let _ = write_submitted_ledger(state_dir, ledger_key, tracker_url, fingerprint, &body_json);
            Ok(json!({
                "status": "duplicate_found",
                "submitted": false,
                "tracker_url": tracker_url,
                "fingerprint": fingerprint,
                "duplicate_of": body_json,
            }))
        }
        Ok(resp) => ambiguous_fallback(
            state_dir,
            tracker_url,
            fingerprint,
            title,
            labels,
            markdown,
            "http_error_status",
            format!("tracker returned HTTP status {}", resp.status_code),
        ),
        Err(err) => ambiguous_fallback(
            state_dir,
            tracker_url,
            fingerprint,
            title,
            labels,
            markdown,
            "ambiguous_network_error",
            err,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn privacy_gate_blocks_secrets_paths_identifiers_and_diffs_without_echo() {
        let fields = [
            ("title", "Crash in sheaf"),
            ("description", "Token ghp_SuperSecretTokenValue12345 failed at /home/alice/secret/app.rs"),
            ("steps_to_reproduce", "Contact dev@example.com from 192.168.1.44"),
            ("actual", "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1,2 +1,2 @@\n"),
        ];
        let findings = scan_privacy_and_secrets(&fields, Some(Path::new("/tmp/private-client-proj")));
        let serialized = serde_json::to_string(&findings.iter().map(PrivacyFinding::to_json).collect::<Vec<_>>()).unwrap();

        assert!(findings.iter().any(|f| f.category == "secret_token"));
        assert!(findings.iter().any(|f| f.category == "local_path"));
        assert!(findings.iter().any(|f| f.category == "email_address"));
        assert!(findings.iter().any(|f| f.category == "private_ip"));
        assert!(findings.iter().any(|f| f.category == "raw_diff_or_trace"));

        // Never echo sensitive text in findings.
        assert!(!serialized.contains("ghp_SuperSecretTokenValue12345"));
        assert!(!serialized.contains("/home/alice/secret"));
        assert!(!serialized.contains("dev@example.com"));
        assert!(!serialized.contains("192.168.1.44"));
    }

    #[test]
    fn preview_works_offline_outside_repo_with_unknown_store_facts() {
        let res = handle_report_issue(
            &json!({
                "title": "FUSE unmount leaves stale socket on timeout",
                "description": "Under heavy load unmount timed out cleanly without removing run socket.",
                "steps_to_reproduce": "Run down --lazy during active workload.",
                "expected": "Socket is cleaned up.",
                "actual": "Socket remains present."
            }),
            None,
        )
        .unwrap();
        assert_eq!(res["status"], json!("preview"));
        assert_eq!(res["blocked"], json!(false));
        assert_eq!(res["facts"]["store_format"], json!("unknown"));
        assert_eq!(res["facts"]["daemon_status"], json!("unknown"));
        assert!(res["approval_token"].as_str().unwrap().starts_with("sheaf-issue-"));
        assert!(res["fingerprint"].as_str().unwrap().starts_with("sheaf-fp-"));
    }

    #[test]
    fn privacy_gate_blocks_quoted_secrets_and_arbitrary_paths_while_allowing_urls() {
        let json_secret = scan_privacy_and_secrets(
            &[("description", r#"Config payload {"password":"hunter22"}"#)],
            None,
        );
        assert!(json_secret.iter().any(|f| f.category == "secret_token"));

        let eq_path = scan_privacy_and_secrets(
            &[("actual", "failed reading path=/tmp/private.txt")],
            None,
        );
        assert!(eq_path.iter().any(|f| f.category == "local_path"));

        let arbitrary_path = scan_privacy_and_secrets(
            &[("steps_to_reproduce", "Loaded /workspace/customer/config.toml on startup")],
            None,
        );
        assert!(arbitrary_path.iter().any(|f| f.category == "local_path"));

        let public_url = scan_privacy_and_secrets(
            &[("additional_notes", "See https://github.com/nanithefkuc/sheaf for reference")],
            None,
        );
        assert!(
            public_url.is_empty(),
            "public docs URL should not trigger path leak: {public_url:?}"
        );
    }

    #[test]
    fn privacy_gate_blocks_token_bearing_and_userinfo_urls_while_allowing_safe_urls() {
        let blocked_urls = [
            "https://example.com/callback?token=test1234",
            "https://example.com/v1/items?foo=1&api_key=abc12345",
            "https://bucket.s3.amazonaws.com/obj?X-Amz-Signature=deadbeef1234",
            "https://example.com/auth#access_token=opaque9999",
            "https://example.com/dl?sig=9a8b7c6d5e4f",
            "https://example.com/search?q=a9K2mP7qR4sT8vW1zX3cB5nM",
            "https://user:s3cret@example.com/repo.git",
            "https://ghp_tokenval@example.com/repo.git",
            "https://example.com/api/token/secretval123/status",
        ];
        for url in blocked_urls {
            let findings = scan_privacy_and_secrets(&[("description", url)], None);
            assert!(
                findings.iter().any(|f| f.category == "secret_token"),
                "expected URL {url:?} to be blocked as secret_token, got {findings:?}"
            );
        }

        let allowed_urls = [
            "https://github.com/nanithefkuc/sheaf/issues/26",
            "https://github.com/nanithefkuc/sheaf/pull/29",
            "https://example.com/docs?page=2&lang=en",
            "Plan token vplan-0123456789abcdef-fedcba9876543210-1234567890abcdef failed check.",
        ];
        for text in allowed_urls {
            let findings = scan_privacy_and_secrets(&[("description", text)], None);
            assert!(
                findings.is_empty(),
                "expected clean text {text:?} to pass privacy gate, got {findings:?}"
            );
        }
    }

    #[test]
    fn tracker_url_containment_and_token_prefix_guards() {
        assert!(validate_tracker_url("http://user:pass@tracker.local/issues").is_err());
        assert!(validate_tracker_url("https://tracker.local/issues?token=secret").is_err());
        assert!(validate_tracker_url("https://github.com/nanithefkuc/sheaf/issues").is_ok());

        let t1 = compute_approval_token("http://localhost/issues", "t", "m", &["a".into(), "b".into()]);
        let t2 = compute_approval_token("http://localhost/issues", "t", "m", &["ab".into()]);
        assert_ne!(t1, t2);
        let nul_err = handle_report_issue(
            &json!({
                "title": "Valid title",
                "description": "Valid description without leaks.",
                "labels": ["a\u{0000}b"],
            }),
            None,
        )
        .unwrap_err();
        assert!(nul_err.contains("NUL"), "{nul_err}");
    }

    #[test]
    fn privacy_gate_allows_os_system_paths_and_sheaf_identifiers_while_blocking_private_data() {
        let allowed_cases = [
            "Missing /dev/fuse device inside sandbox.",
            "Checked /proc/self/status and /proc/mounts for seccomp mode.",
            "Invoked /usr/bin/fuse-overlayfs and read /etc/fuse.conf.",
            "Inspected /sys/fs/fuse/connections and /proc/sys/kernel/unprivileged_userns_clone.",
            "Tool sheaf_v2_reconcile_and_attribute failed with tplan-0123456789abcdef-fedcba9876543210.",
            "Caller actor agent/mcp read .agent/skills/sheaf/SKILL.md.",
        ];
        for text in allowed_cases {
            let findings = scan_privacy_and_secrets_with_env(
                &[("description", text)],
                Some(Path::new("/tmp/acme-secret-client-proj")),
                Some("agent"),
                Some("skills"),
            );
            assert!(
                findings.is_empty(),
                "expected safe text {text:?} to pass, got {findings:?}"
            );
        }

        let blocked_cases: &[(&str, &str)] = &[
            ("local_path", "Failed reading /tmp/private.txt"),
            ("local_path", "Loaded /workspace/customer/config.toml"),
            ("local_path", "Edited /home/bob/work/main.rs"),
            ("local_path", "Read /etc/passwd on host"),
            ("local_path", "Executed /usr/bin/../../etc/shadow"),
            ("secret_token", r#"{"password":"hunter22"}"#),
            ("secret_token", "sk-LiveSecretKey999999999"),
            ("repo_identifier", "Occurred inside acme-secret-client-proj"),
            ("repo_identifier", "https://example.org/acme-secret-client-proj"),
            ("hostname", "https://skills.example.org/diagnostics"),
            ("username", "https://example.org/agent/diagnostics"),
            ("secret_token", "tplan-a9K2mP7qR4sT8vW1zX3cB5nM"),
        ];
        for &(expected_cat, text) in blocked_cases {
            let findings = scan_privacy_and_secrets_with_env(
                &[("description", text)],
                Some(Path::new("/tmp/acme-secret-client-proj")),
                Some("agent"),
                Some("skills"),
            );
            assert!(
                findings.iter().any(|f| f.category == expected_cat),
                "expected {expected_cat} for {text:?}, got {findings:?}"
            );
        }

        let repo = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(repo.path().join(".git")).unwrap();
        let nested_in_repo = repo.path().join("private").join("new-drafts");
        assert!(
            resolve_draft_dir_from(Some(nested_in_repo.to_str().unwrap()), Some(repo.path())).is_err()
        );
        assert!(
            resolve_draft_dir_from(Some(nested_in_repo.to_str().unwrap()), None).is_err(),
            ".git ancestor check must block even without repo_hint"
        );
    }

    #[test]
    fn http_fail_closed_dup_get_chunked_and_truncated_201_body() {
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let tracker_url = format!("http://{addr}/issues");
        let post_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let post_calls_srv = std::sync::Arc::clone(&post_calls);
        let test_mode = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let test_mode_srv = std::sync::Arc::clone(&test_mode);

        let srv = std::thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.starts_with("STOP ") {
                    break;
                }
                let mode = test_mode_srv.load(std::sync::atomic::Ordering::SeqCst);
                if req.starts_with("GET ") {
                    if mode == 0 {
                        let _ = stream.write_all(
                            b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 5\r\nConnection: close\r\n\r\nerror",
                        );
                    } else {
                        let _ = stream.write_all(
                            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\n[]\r\n0\r\n\r\n",
                        );
                    }
                } else if req.starts_with("POST ") {
                    post_calls_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let _ = stream.write_all(
                        b"HTTP/1.1 201 Created\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{\"number\":1",
                    );
                }
            }
        });

        let state_dir = tempfile::tempdir().unwrap();
        let res_fail_get = submit_via_http_plain(
            state_dir.path(),
            "k_get_500",
            &tracker_url,
            "sheaf-fp-0001",
            "Title A",
            &[],
            "Body A",
        )
        .unwrap();
        assert_eq!(res_fail_get["status"], json!("ambiguous_network_failure"));
        assert!(Path::new(res_fail_get["draft_path"].as_str().unwrap()).starts_with(state_dir.path()));
        assert_eq!(post_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        // Mode 1: chunked empty GET succeeds, truncated Content-Length: 100 HTTP 201 returns ambiguous + draft.
        test_mode.store(1, std::sync::atomic::Ordering::SeqCst);
        let res_trunc_post = submit_via_http_plain(
            state_dir.path(),
            "k_trunc_201",
            &tracker_url,
            "sheaf-fp-0002",
            "Title B",
            &[],
            "Body B",
        )
        .unwrap();
        assert_eq!(res_trunc_post["status"], json!("ambiguous_network_failure"));
        assert!(res_trunc_post["reason"].as_str().unwrap().contains("truncated"));
        assert!(Path::new(res_trunc_post["draft_path"].as_str().unwrap()).starts_with(state_dir.path()));

        assert_eq!(decode_chunked_body(b"2\r\n[]\r\n0\r\n\r\n").unwrap(), b"[]");
        assert!(decode_chunked_body(b"5\r\nhel").is_err());
        assert!(decode_chunked_body(b"2\r\n[]\r\n").is_err());

        if let Ok(mut c) = TcpStream::connect(addr) {
            let _ = c.write_all(b"STOP / HTTP/1.1\r\n\r\n");
        }
        let _ = srv.join();
    }
}
