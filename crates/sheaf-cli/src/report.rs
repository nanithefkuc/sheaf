//! Human-mode reports: concise, useful views of protocol results.
//!
//! `--json` keeps the daemon's bytes verbatim and never passes through here.
//! Every formatter reads only fields the protocol/daemon actually reports;
//! missing fields are omitted and unknown shapes fall back to pretty JSON —
//! never invented text or statistics.

use serde_json::Value;

use crate::error::CliError;

/// Print a command result: compact JSON under `--json`, a concise human view
/// otherwise.
pub fn print_result(label: &str, value: &Value, json_mode: bool) -> Result<(), CliError> {
    if json_mode {
        println!("{}", value.to_string());
        return Ok(());
    }
    let text = match label {
        "init" => format_init(value),
        "status" => format_status(value),
        "discover" => format_discover(value),
        "report_issue" => format_report_issue(value),
        "log" => format_log(value),
        "diff" => format_diff(value),
        "doctor" => format_doctor(value),
        "doctor_repair" => format_doctor_repair(value),
        "mount_doctor" => format_mount_doctor(value),
        "recover" => format_recover(value),
        "mount_recover" => format_mount_recover(value),
        "chapter" => format_chapter(value),
        "undo" | "redo" | "rewind" => format_mutation(value),
        "compact" => format_compact(value),
        "gc" => format_gc(value),
        "branch" => format_branch(value),
        "grep" => format_grep(value),
        "view" => format_view(value),
        "view_apply" => format_view_apply(value),
        "view_refresh" => format_view_refresh(value),
        "usage" => format_usage(value),
        "session_summary" => format_session_summary(value),
        "view_diff" => format_diff(value),
        "view_exec" => format_view_exec(value),
        "verify" => format_verify(value),
        "commit" => format_commit(value),
        "purge" => format_purge(value),
        "up" => format_up(value),
        "down" => format_down(value),
        "shutdown" => format_shutdown(value),
        "daemon_start" => format_daemon_start(value),
        "daemon_hub_start" => format_daemon_hub_start(value),
        "hub_status" => format_hub_status(value),
        "hub_enroll" => format_hub_enroll(value),
        "hub_detach" => format_hub_detach(value),
        _ => fallback(value),
    };
    println!("{text}");
    Ok(())
}

fn get_str<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn yes_no(value: &Value) -> &'static str {
    match value.as_bool() {
        Some(true) => "yes",
        Some(false) => "no",
        None => "unknown",
    }
}

fn fallback(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

fn format_init(value: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(root) = get_str(value, "root") {
        lines.push(format!("root:    {root}"));
    }
    if let Some(format) = value.get("format") {
        let major = format.get("major").cloned().unwrap_or(Value::Null);
        let minor = format.get("minor").cloned().unwrap_or(Value::Null);
        lines.push(format!("format:  {major}.{minor}"));
    }
    if let Some(archived) = get_str(value, "archived_legacy") {
        lines.push(format!("archived legacy store to {archived}"));
    }
    if let Some(import) = value.get("import") {
        let txn = import.get("txn").cloned().unwrap_or(Value::Null);
        let files = import.get("files").cloned().unwrap_or(Value::Null);
        let dirs = import.get("dirs").cloned().unwrap_or(Value::Null);
        lines.push(format!(
            "import:  atomic base txn {txn}: {files} files, {dirs} directories"
        ));
    }
    if let Some(reconcile) = value.get("reconcile") {
        let commits = reconcile.get("commits").cloned().unwrap_or(Value::Null);
        let events = reconcile.get("events_processed").cloned().unwrap_or(Value::Null);
        let deferred = reconcile.get("events_deferred").cloned().unwrap_or(Value::Null);
        let bytes = reconcile.get("bytes_captured").cloned().unwrap_or(Value::Null);
        lines.push(format!(
            "reconcile: {commits} commits, {events} events committed, {deferred} deferred, {bytes} bytes"
        ));
    }
    lines.push("start the daemon with `sheaf daemon start`".to_owned());
    lines.join("\n")
}

fn format_status(value: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(root) = get_str(value, "root") {
        lines.push(format!("root:      {root}"));
    }
    if let Some(backend) = get_str(value, "backend") {
        lines.push(format!("backend:   {backend}"));
    }
    if let Some(enrolled) = value.get("enrolled") {
        lines.push(format!("enrolled:  {}", yes_no(enrolled)));
    }
    if let Some(watching) = value.get("watching") {
        lines.push(format!("watching:  {watching}"));
    }
    if let Some(last_lsn) = value.get("last_lsn") {
        lines.push(format!("last_lsn:  {last_lsn}"));
    }
    if let Some(chapters) = value.get("chapters") {
        lines.push(format!("chapters:  {chapters}"));
    }
    if let Some(branches) = value.get("branches") {
        lines.push(format!("branches:  {branches}"));
    }
    if let Some(conflicts) = value.get("open_conflicts") {
        lines.push(format!("conflicts: {conflicts}"));
    }
    if let Some(daemon_running) = value.get("daemon_running") {
        lines.push(format!("daemon:    {}", if daemon_running == &Value::Bool(true) { "running" } else { "offline" }));
    }
    if let Some(mode) = value
        .get("daemon")
        .and_then(|d| d.get("seccomp_mode"))
        .and_then(Value::as_u64)
        .filter(|&m| m > 0)
    {
        lines.push(format!("seccomp:   mode {mode}"));
    }
    if let Some(dirty) = value.get("dirty_buffers_count") {
        lines.push(format!("dirty:     {dirty}"));
    }
    if let Some(views_cnt) = value.get("active_views_count") {
        lines.push(format!("views:     {views_cnt}"));
    }
    if let Some(integrity) = get_str(value, "integrity") {
        let checked = value.get("doctor_checked").and_then(Value::as_bool).unwrap_or(false);
        lines.push(format!("integrity: {integrity} (doctor_checked: {checked})"));
    }
    if let Some(warnings) = value.get("secret_warnings").and_then(Value::as_array) {
        if !warnings.is_empty() {
            lines.push(format!(
                "secrets:   {} warning(s) (run `sheaf purge` to redact)",
                warnings.len()
            ));
        }
    }
    if let Some(git) = value.get("git").filter(|v| v.is_object()) {
        let branch = get_str(git, "branch").unwrap_or("detached");
        let state = get_str(git, "state").unwrap_or("?");
        let diverged = git.get("diverged_from_head").and_then(Value::as_bool) == Some(true);
        let warn = if diverged { " (worktree diverges from HEAD)" } else { "" };
        lines.push(format!("git:       {branch} [{state}]{warn}"));
    }
    match value.get("mount") {
        None | Some(Value::Null) => lines.push("mount:     none".to_owned()),
        Some(mount) => {
            let mounted = mount.get("mounted").and_then(Value::as_bool).unwrap_or(false);
            if let Some(topology) = get_str(mount, "topology") {
                let mount_root = get_str(mount, "mount_root").unwrap_or("-");
                lines.push(format!(
                    "mount:     winfsp ({topology}, mounted: {}, root: {mount_root})",
                    yes_no(&Value::Bool(mounted))
                ));
            } else {
                let unmounting = mount.get("unmounting").and_then(Value::as_bool).unwrap_or(false);
                lines.push(format!(
                    "mount:     fuse (mounted: {}, unmounting: {unmounting})",
                    yes_no(&Value::Bool(mounted))
                ));
            }
        }
    }
    if let Some(capture) = value.get("capture") {
        let commits = capture.get("commits").cloned().unwrap_or(Value::Null);
        let events = capture.get("events_processed").cloned().unwrap_or(Value::Null);
        let deferred = capture.get("events_deferred").cloned().unwrap_or(Value::Null);
        let bytes = capture.get("bytes_captured").cloned().unwrap_or(Value::Null);
        lines.push(format!(
            "capture:   {commits} commits, {events} events, {deferred} deferred, {bytes} bytes"
        ));
    }
    if let Some(daemon) = value.get("daemon") {
        if let Some(pid) = daemon.get("pid") {
            let uptime = daemon.get("uptime_s").cloned().unwrap_or(Value::Null);
            lines.push(format!("daemon:    pid {pid}, up {uptime}s"));
        }
    }
    lines.join("\n")
}

fn format_log(value: &Value) -> String {
    let Some(entries) = value.get("entries").and_then(Value::as_array) else {
        return fallback(value);
    };
    let mut lines = Vec::new();
    if entries.is_empty() {
        lines.push("no entries".to_owned());
    }
    for entry in entries {
        let lsn = entry.get("lsn").cloned().unwrap_or(Value::Null);
        let mut line = match entry.get("kind").and_then(Value::as_str) {
            Some("sheet") => {
                let path = get_str(entry, "path").unwrap_or("-");
                let actor = get_str(entry, "actor").unwrap_or("-");
                let badge = match entry.get("on").and_then(Value::as_bool) {
                    Some(true) => "[ON] ",
                    Some(false) => "[OFF]",
                    None => "",
                };
                let stats = match entry.get("diff_stats") {
                    Some(st) if st.get("inserted_bytes").is_some() => {
                        let ins = st["inserted_bytes"].as_u64().unwrap_or(0);
                        let del = st["deleted_bytes"].as_u64().unwrap_or(0);
                        format!(" +{ins}B/-{del}B")
                    }
                    Some(st) if st.get("whole_bytes").is_some() => {
                        let sz = st["whole_bytes"].as_u64().unwrap_or(0);
                        format!(" {sz}B")
                    }
                    _ => String::new(),
                };
                format!("lsn {lsn}: {badge} sheet {path} (actor {actor}{stats})")
            }
            Some("dirop") => {
                let path = get_str(entry, "path").unwrap_or("-");
                let op = get_str(entry, "op").unwrap_or("?");
                let badge = match entry.get("on").and_then(Value::as_bool) {
                    Some(true) => "[ON] ",
                    Some(false) => "[OFF]",
                    None => "",
                };
                format!("lsn {lsn}: {badge} dirop {path} ({op})")
            }
            Some("chapter") => {
                let label = get_str(entry, "label").unwrap_or("?");
                let id = entry.get("id").cloned().unwrap_or(Value::Null);
                let pinned = entry.get("pinned").and_then(Value::as_bool).unwrap_or(false);
                let pinned_suffix = if pinned { " (pinned)" } else { "" };
                let collapsed_suffix = if entry.get("collapsed").and_then(Value::as_bool) == Some(true) {
                    let sha_short: String = get_str(entry, "commit_sha")
                        .unwrap_or("?")
                        .chars()
                        .take(10)
                        .collect();
                    format!(" [collapsed in {sha_short}]")
                } else {
                    String::new()
                };
                format!("lsn {lsn}: chapter {id} {label:?}{pinned_suffix}{collapsed_suffix}")
            }
            Some("branch") => {
                let name = get_str(entry, "name").unwrap_or("?");
                let view = entry.get("view").cloned().unwrap_or(Value::Null);
                format!("lsn {lsn}: branch {name} (view {view})")
            }
            Some("commit_frame") => {
                let sha = get_str(entry, "sha").unwrap_or("?");
                let short: String = sha.chars().take(10).collect();
                let msg = get_str(entry, "message").unwrap_or("");
                let subject = msg.lines().next().unwrap_or("").trim();
                let branch = get_str(entry, "git_branch").unwrap_or("detached");
                let labels: Vec<&str> = entry
                    .get("collapsed_chapter_labels")
                    .and_then(Value::as_array)
                    .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                let id_count = entry
                    .get("collapsed_chapter_ids")
                    .and_then(Value::as_array)
                    .map(|arr| arr.len())
                    .unwrap_or(0);
                let ch_count = labels.len().max(id_count);
                if ch_count > 0 {
                    let sheet_count = commit_frame_sheet_count(entry, entries);
                    let labels_part = if labels.is_empty() {
                        String::new()
                    } else {
                        format!(": {}", labels.join(", "))
                    };
                    let sheets_part = sheet_count
                        .map(|n| format!(", {n} sheet(s)"))
                        .unwrap_or_default();
                    let folded = entry.get("folded").and_then(Value::as_bool).unwrap_or(true);
                    if folded {
                        format!(
                            "lsn {lsn}: commit {short} ({branch}) {subject} [folded {ch_count} chapter(s){labels_part}{sheets_part}; use --expand]"
                        )
                    } else {
                        format!(
                            "lsn {lsn}: commit {short} ({branch}) {subject} [expanded {ch_count} chapter(s){labels_part}{sheets_part}]"
                        )
                    }
                } else {
                    format!("lsn {lsn}: commit {short} ({branch}) {subject}")
                }
            }
            _ => {
                lines.push(entry.to_string());
                continue;
            }
        };
        if let Some(ext) = entry
            .get("external_ref")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            line.push_str(&format!(" [ref={ext}]"));
        }
        lines.push(line);
    }
    if let Some(total) = value.get("total") {
        let truncated = value.get("truncated").and_then(Value::as_bool).unwrap_or(false);
        let suffix = if truncated { " (truncated)" } else { "" };
        lines.push(format!("total: {total}{suffix}"));
    }
    lines.join("\n")
}

fn format_diff(value: &Value) -> String {
    let Some(files) = value.get("files").and_then(Value::as_array) else {
        return fallback(value);
    };
    let from = value.get("from").cloned().unwrap_or(Value::Null);
    let to = value.get("to").cloned().unwrap_or(Value::Null);
    let mut lines = vec![format!("diff {from} -> {to}:")];
    if files.is_empty() {
        lines.push("no files".to_owned());
    }
    for file in files {
        let path = get_str(file, "path").unwrap_or("<unknown>");
        let changed = file.get("changed").and_then(Value::as_bool).unwrap_or(false);
        if !changed {
            lines.push(format!("{path}: unchanged"));
            continue;
        }
        if let Some(unified) = get_str(file, "unified_diff") {
            lines.push(unified.trim_end_matches('\n').to_owned());
        } else {
            lines.push(format!("{path}:"));
            lines.push(format!(
                "  before: {}",
                describe_image(file.get("before"), "absent")
            ));
            lines.push(format!("  after:  {}", describe_image(file.get("after"), "absent")));
        }
        if let Some(sheets) = file.get("view_only_sheets").and_then(Value::as_array) {
            if !sheets.is_empty() {
                let ids: Vec<String> = sheets.iter().map(|v| v.to_string()).collect();
                lines.push(format!("  sheets: {}", ids.join(", ")));
            }
        }
        if let Some(hunks) = file.get("hunks").and_then(Value::as_array) {
            for h in hunks {
                if let Some(id) = get_str(h, "id") {
                    let hdr = get_str(h, "header").unwrap_or("");
                    lines.push(format!("  hunk:   {id} {hdr}"));
                }
            }
        }
    }
    if let Some(groups) = value.get("op_groups").and_then(Value::as_array) {
        for g in groups {
            let gid = g.get("group").cloned().unwrap_or(Value::Null);
            lines.push(format!("op_group {gid}: {}", g.get("paths").cloned().unwrap_or(Value::Null)));
        }
    }
    if value.get("truncated").and_then(Value::as_bool) == Some(true) {
        lines.push("(truncated)".to_owned());
    }
    lines.join("\n")
}

fn describe_image(image: Option<&Value>, absent: &str) -> String {
    match image {
        None | Some(Value::Null) => absent.to_owned(),
        Some(image) => {
            let kind = get_str(image, "kind").unwrap_or("?");
            let size = image.get("size").cloned().unwrap_or(Value::Null);
            let hash = get_str(image, "hash").unwrap_or("?");
            let hash_prefix: String = hash.chars().take(12).collect();
            format!("{kind}, {size} bytes, hash {hash_prefix}")
        }
    }
}

fn format_doctor(value: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(clean) = value.get("clean") {
        lines.push(format!("clean:    {}", yes_no(clean)));
    }
    if let Some(records) = value.get("records") {
        lines.push(format!("records:  {records}"));
    }
    if let Some(last_lsn) = value.get("last_lsn") {
        lines.push(format!("last_lsn: {last_lsn}"));
    }
    if let Some(segments) = value.get("segments").and_then(Value::as_array) {
        lines.push(format!("segments: {}", segments.len()));
    }
    match value.get("problems").and_then(Value::as_array) {
        None => {}
        Some(problems) if problems.is_empty() => lines.push("problems: none".to_owned()),
        Some(problems) => {
            lines.push(format!("problems: {}", problems.len()));
            for problem in problems {
                lines.push(format!("  {problem}"));
            }
        }
    }
    if let Some(pending) = value.get("pending_transactions").and_then(Value::as_array) {
        if !pending.is_empty() {
            lines.push(format!("pending txns: {}", pending.len()));
            for txn in pending {
                lines.push(format!("  {txn}"));
            }
        }
    }
    if let Some(archives) = value.get("orphan_archives").and_then(Value::as_array) {
        if !archives.is_empty() {
            let mut txns: Vec<u64> =
                archives.iter().filter_map(|archive| archive["txn"].as_u64()).collect();
            txns.sort_unstable();
            txns.dedup();
            let hint = txns
                .iter()
                .map(|txn| format!("sheaf recover --txn {txn}"))
                .collect::<Vec<_>>()
                .join(", ");
            lines.push(format!(
                "orphan archives: {} preserved ({hint})",
                archives.len()
            ));
        }
    }
    if lines.is_empty() {
        return fallback(value);
    }
    lines.join("\n")
}

fn format_recover(value: &Value) -> String {
    let mut lines = Vec::new();
    if matches!(get_str(value, "source"), Some("volatile_ring")) {
        if let Some(source) = get_str(value, "source") {
            lines.push(format!("source: {source}"));
        }
        if let Some(path) = get_str(value, "path") {
            lines.push(format!("path:   {path}"));
        }
        if let Some(size) = value.get("size") {
            lines.push(format!("size:   {size} bytes"));
        }
        if let Some(hash) = get_str(value, "hash") {
            lines.push(format!("hash:   {hash}"));
        }
        if let Some(text) = get_str(value, "text") {
            lines.push(format!("text:   {text}"));
        }
    } else if value.get("txn").is_some() {
        let txn = value.get("txn").cloned().unwrap_or(Value::Null);
        let found = value.get("found").and_then(Value::as_bool).unwrap_or(false);
        lines.push(format!(
            "txn {txn}: {}",
            if found { "artifacts found" } else { "not found" }
        ));
        if let Some(note) = get_str(value, "note") {
            lines.push(format!("note:   {note}"));
        }
        if let Some(artifacts) = value.get("artifacts").and_then(Value::as_array) {
            for artifact in artifacts {
                lines.push(format!("  artifact: {artifact}"));
            }
        }
        if let Some(archives) = value.get("archives").and_then(Value::as_array) {
            for archive in archives {
                let dir = get_str(archive, "dir").unwrap_or("?");
                lines.push(format!("  archive: {dir}"));
                if let Some(artifacts) = archive.get("artifacts").and_then(Value::as_array) {
                    for artifact in artifacts {
                        lines.push(format!("    artifact: {artifact}"));
                    }
                }
                if archive.get("truncated").and_then(Value::as_bool) == Some(true) {
                    lines.push("    (truncated)".to_owned());
                }
            }
        }
    } else {
        return fallback(value);
    }
    lines.join("\n")
}

fn format_chapter(value: &Value) -> String {
    if let Some(chapters) = value.get("chapters").and_then(Value::as_array) {
        if chapters.is_empty() {
            return "no chapters recorded".to_owned();
        }
        let mut lines = Vec::with_capacity(chapters.len() + 1);
        for ch in chapters {
            let label = get_str(ch, "label").unwrap_or("?");
            let id = ch.get("id").cloned().unwrap_or(Value::Null);
            let lsn = ch.get("lsn").cloned().unwrap_or(Value::Null);
            let scope = get_str(ch, "scope").unwrap_or("?");
            let pinned = if ch.get("pinned").and_then(Value::as_bool).unwrap_or(false) {
                " [pinned]"
            } else {
                ""
            };
            let collapsed = if ch.get("collapsed").and_then(Value::as_bool).unwrap_or(false) {
                match get_str(ch, "commit_sha") {
                    Some(sha) => format!(" [collapsed in {}]", &sha[..sha.len().min(8)]),
                    None => " [collapsed]".to_owned(),
                }
            } else {
                String::new()
            };
            let ref_suffix = match get_str(ch, "external_ref").filter(|s| !s.is_empty()) {
                Some(ext) => format!(" [ref={ext}]"),
                None => String::new(),
            };
            lines.push(format!(
                "ch_{id}  lsn {lsn}  {label:?}  scope={scope}{pinned}{collapsed}{ref_suffix}"
            ));
        }
        if value.get("truncated").and_then(Value::as_bool) == Some(true) {
            let total = value.get("total").and_then(Value::as_u64).unwrap_or(0);
            lines.push(format!("... ({} of {total} shown)", chapters.len()));
        }
        return lines.join("\n");
    }
    match value.get("chapter") {
        Some(chapter) => {
            let label = get_str(chapter, "label").unwrap_or("?");
            let id = chapter.get("id").cloned().unwrap_or(Value::Null);
            let lsn = chapter.get("lsn").cloned().unwrap_or(Value::Null);
            let scope = get_str(chapter, "scope").unwrap_or("?");
            let pinned = chapter.get("pinned").and_then(Value::as_bool).unwrap_or(false);
            let pinned_suffix = if pinned { ", pinned" } else { "" };
            let ref_suffix = match get_str(chapter, "external_ref").filter(|s| !s.is_empty()) {
                Some(ext) => format!(" [ref={ext}]"),
                None => String::new(),
            };
            format!(
                "chapter {label:?} stamped: id {id}, lsn {lsn}, scope {scope}{pinned_suffix}{ref_suffix}"
            )
        }
        None => fallback(value),
    }
}

fn format_mutation(value: &Value) -> String {
    if value.get("dry_run").and_then(Value::as_bool) == Some(true) {
        let mut lines = Vec::new();
        let kind = get_str(value, "kind").unwrap_or("mutation");
        let empty = value.get("empty").and_then(Value::as_bool).unwrap_or(false);
        lines.push(format!("dry-run ({kind}): {}", if empty { "no changes" } else { "planned" }));
        if let Some(actors) = value.get("actors_involved").and_then(Value::as_array) {
            let names: Vec<&str> = actors.iter().filter_map(Value::as_str).collect();
            if !names.is_empty() {
                lines.push(format!("actors:  {}", names.join(", ")));
            }
        }
        if let Some(writes) = value.get("writes").and_then(Value::as_array) {
            for w in writes {
                let path = get_str(w, "path").unwrap_or("?");
                let action = get_str(w, "action").unwrap_or("?");
                lines.push(format!("  {action}: {path}"));
            }
        }
        if let Some(tok) = get_str(value, "plan_token") {
            lines.push(format!("plan_token: {tok}"));
        }
        return lines.join("\n");
    }
    let mut lines = Vec::new();
    match value.get("txn") {
        Some(Value::Null) => lines.push("txn:     none".to_owned()),
        Some(txn) => lines.push(format!("txn:     {txn}")),
        None => {}
    }
    for key in ["applied", "skipped", "drift"] {
        if let Some(list) = value.get(key).and_then(Value::as_array) {
            if list.is_empty() {
                continue;
            }
            let names: Vec<&str> = list.iter().filter_map(Value::as_str).collect();
            if !names.is_empty() && names.len() <= 8 {
                lines.push(format!("{key}: {}", names.join(", ")));
            } else {
                lines.push(format!("{key}: {} entries", list.len()));
            }
        }
    }
    if let Some(note) = get_str(value, "note") {
        lines.push(format!("note:    {note}"));
    }
    if lines.is_empty() {
        return fallback(value);
    }
    lines.join("\n")
}

fn commit_frame_sheet_count(entry: &Value, entries: &[Value]) -> Option<usize> {
    if let Some(raw) = entry
        .get("metadata")
        .and_then(|m| m.get("committed_sheets"))
        .and_then(Value::as_str)
    {
        return Some(
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .count(),
        );
    }
    if let Some(count) = entry.get("sheets_count").and_then(Value::as_u64) {
        return Some(count as usize);
    }
    let start = entry.get("start_lsn").and_then(Value::as_u64)?;
    let end = entry.get("end_lsn").and_then(Value::as_u64)?;
    let count = entries
        .iter()
        .filter(|e| e.get("kind").and_then(Value::as_str) == Some("sheet"))
        .filter_map(|e| e.get("lsn").and_then(Value::as_u64))
        .filter(|&lsn| lsn > start && lsn <= end)
        .count();
    Some(count)
}

fn push_path_section(lines: &mut Vec<String>, label: &str, paths: &[&str]) {
    if paths.is_empty() {
        return;
    }
    if paths.len() <= 8 {
        lines.push(format!("  {label}: {}", paths.join(", ")));
    } else {
        lines.push(format!("  {label} ({}):", paths.len()));
        for p in paths {
            lines.push(format!("    {p}"));
        }
    }
}

fn str_list<'a>(value: &'a Value, key: &str) -> Vec<&'a str> {
    value
        .get(key)
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

fn format_view_refresh(value: &Value) -> String {
    let name = get_str(value, "name").unwrap_or("?");
    let dry = value.get("dry_run").and_then(Value::as_bool).unwrap_or(false);
    let aborted = value.get("aborted").and_then(Value::as_bool).unwrap_or(false);
    let updated = value
        .get("refreshed_paths")
        .or_else(|| value.get("updated"))
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    let removed = str_list(value, "removed_paths");
    let reset = str_list(value, "reset_paths");
    let kept = str_list(value, "kept_diverged_paths");
    let diverged = str_list(value, "diverged");
    let unchanged = value
        .get("unchanged_count")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let status_tag = match (dry, aborted) {
        (true, true) => " (dry-run, aborted)",
        (true, false) => " (dry-run)",
        (false, true) => " (aborted)",
        (false, false) => "",
    };

    let mut lines = vec![format!(
        "view {name:?} refresh{status_tag}: {} updated, {} removed, {} reset, {} kept_diverged, {} diverged, {unchanged} unchanged",
        updated.len(),
        removed.len(),
        reset.len(),
        kept.len(),
        diverged.len(),
    )];
    if aborted {
        lines.push("  aborted: true (pass --keep-diverged or --reset-path <path>)".to_owned());
    }
    if let (Some(from_lsn), Some(target_lsn)) = (
        value.get("from_lsn").and_then(Value::as_u64),
        value.get("target_lsn").and_then(Value::as_u64),
    ) {
        lines.push(format!("  lsn span: {from_lsn}..{target_lsn}"));
    }
    push_path_section(&mut lines, "diverged", &diverged);
    push_path_section(&mut lines, "updated", &updated);
    push_path_section(&mut lines, "removed", &removed);
    push_path_section(&mut lines, "reset", &reset);
    push_path_section(&mut lines, "kept_diverged", &kept);
    lines.join("\n")
}

fn format_view_apply(value: &Value) -> String {
    let mut lines = vec![format_mutation(value)];
    if value.get("dry_run").and_then(Value::as_bool) != Some(true) {
        if let Some(tok) = get_str(value, "plan_token") {
            lines.push(format!("plan_token: {tok}"));
        }
    }
    if let Some(diffs) = value.get("resulting_diff").and_then(Value::as_array) {
        if !diffs.is_empty() {
            lines.push(format!("resulting_diff: {} path(s)", diffs.len()));
            for d in diffs {
                if let Some(u) = get_str(d, "unified_diff") {
                    lines.push(u.trim_end_matches('\n').to_owned());
                }
            }
        }
    }
    if let Some(excluded) = value.get("excluded_edits").and_then(Value::as_array) {
        if !excluded.is_empty() {
            lines.push(format!("excluded_edits: {} file(s) remaining in view", excluded.len()));
        }
    }
    if let Some(rem) = value.get("remaining_unintegrated_paths").and_then(Value::as_array) {
        if !rem.is_empty() {
            let paths: Vec<&str> = rem.iter().filter_map(Value::as_str).collect();
            lines.push(format!("remaining: {}", paths.join(", ")));
        }
    }
    if let Some(v) = value.get("verify") {
        if let Some(passed) = v.get("passed").and_then(Value::as_bool) {
            lines.push(format!("verify:  {}", if passed { "passed" } else { "failed" }));
        }
    }
    lines.join("\n")
}

fn format_doctor_repair(value: &Value) -> String {
    let old_gen = value.get("old_generation").cloned().unwrap_or(Value::Null);
    let new_gen = value.get("new_generation").cloned().unwrap_or(Value::Null);
    let valid_cut = value.get("valid_cut").cloned().unwrap_or(Value::Null);
    let next_lsn = value.get("next_lsn").cloned().unwrap_or(Value::Null);
    let records = value.get("records_replayed").cloned().unwrap_or(Value::Null);
    let blobs = value.get("blobs_copied").cloned().unwrap_or(Value::Null);
    format!(
        "repaired: gen {old_gen} -> gen {new_gen}\nvalid cut: {valid_cut}, next_lsn: {next_lsn}\nreplayed: {records} records, copied: {blobs} blobs"
    )
}

fn format_compact(value: &Value) -> String {
    let dry = value.get("dry_run").and_then(Value::as_bool).unwrap_or(false);
    let from = value.get("from").cloned().unwrap_or(Value::Null);
    let to = value.get("to").cloned().unwrap_or(Value::Null);
    let compacted = value.get("compacted").and_then(Value::as_u64).unwrap_or(0);
    let mut lines = vec![format!(
        "compact {from}..{to}{}: {compacted} file(s) compacted",
        if dry { " (dry-run)" } else { "" }
    )];
    if let Some(files) = value.get("files").and_then(Value::as_array) {
        for f in files {
            let path = get_str(f, "path").unwrap_or("<unlinked>");
            let status = get_str(f, "status").unwrap_or("?");
            if let Some(reason) = get_str(f, "reason") {
                lines.push(format!("  {path}: {status} ({reason})"));
            } else {
                lines.push(format!("  {path}: {status}"));
            }
        }
    }
    lines.join("\n")
}

fn format_gc(value: &Value) -> String {
    let dry = value.get("dry_run").and_then(Value::as_bool).unwrap_or(false);
    let mut lines = vec![format!("gc{}:", if dry { " (dry-run)" } else { "" })];
    if let Some(days) = value.get("horizon_days").and_then(Value::as_u64) {
        lines.push(format!("  horizon: {days} day(s)"));
    } else {
        lines.push("  horizon: infinite (no expiry configured)".to_owned());
    }
    if let Some(pins) = value.get("pinned_chapters").and_then(Value::as_array) {
        if !pins.is_empty() {
            lines.push(format!("  pinned chapters blocking retention: {}", pins.len()));
            for pin in pins {
                let label = get_str(pin, "label").unwrap_or("?");
                let lsn = pin.get("lsn").cloned().unwrap_or(Value::Null);
                lines.push(format!("    - {label:?} (lsn {lsn})"));
            }
        }
    }
    let dropped = value.get("total_dropped_sheets").and_then(Value::as_u64).unwrap_or(0);
    let unreachable = value.get("unreachable_blobs").and_then(Value::as_u64).unwrap_or(0);
    let removed = value.get("blobs_removed").and_then(Value::as_u64).unwrap_or(0);
    lines.push(format!("  dropped sheets (non-redoable): {dropped}"));
    lines.push(format!("  blobs: {unreachable} unreachable, {removed} removed"));
    if let Some(snap) = value.get("snapshot_lsn").and_then(Value::as_u64) {
        let segs = value.get("segments_removed").and_then(Value::as_u64).unwrap_or(0);
        lines.push(format!("  snapshot: lsn {snap}, {segs} old WAL segment(s) removed"));
    }
    lines.join("\n")
}

fn format_branch(value: &Value) -> String {
    match get_str(value, "action") {
        Some("list") => {
            let Some(branches) = value.get("branches").and_then(Value::as_array) else {
                return fallback(value);
            };
            if branches.is_empty() {
                return "no branches".to_owned();
            }
            branches
                .iter()
                .map(|b| {
                    let name = get_str(b, "name").unwrap_or("?");
                    let at = b.get("at").cloned().unwrap_or(Value::Null);
                    let files = b.get("files").cloned().unwrap_or(Value::Null);
                    format!("{name}  at lsn {at} ({files} files)")
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
        Some("create") => {
            let name = value.get("branch").and_then(|b| get_str(b, "name")).unwrap_or("?");
            let at = value.get("branch").and_then(|b| b.get("at")).cloned().unwrap_or(Value::Null);
            format!("branch {name:?} created at lsn {at}")
        }
        Some("rename") => {
            let from = get_str(value, "from").unwrap_or("?");
            let to = get_str(value, "to").unwrap_or("?");
            format!("branch {from:?} renamed to {to:?}")
        }
        Some("delete") => {
            let name = get_str(value, "name").unwrap_or("?");
            format!("branch {name:?} deleted")
        }
        _ => fallback(value),
    }
}

fn format_grep(value: &Value) -> String {
    let Some(matches) = value.get("matches").and_then(Value::as_array) else {
        return fallback(value);
    };
    if matches.is_empty() {
        return "no matches".to_owned();
    }
    let mut lines = Vec::with_capacity(matches.len() + 1);
    for m in matches {
        let path = get_str(m, "path").unwrap_or("<unlinked>");
        let line = m.get("line").and_then(Value::as_u64).unwrap_or(0);
        let ann = get_str(m, "annotation").unwrap_or("");
        let text = get_str(m, "text").unwrap_or("");
        lines.push(format!("{path}:{line}: {ann} {text}"));
    }
    if value.get("truncated").and_then(Value::as_bool) == Some(true) {
        lines.push("(truncated)".to_owned());
    }
    lines.join("\n")
}

fn describe_lease(lease: &Value) -> String {
    let lid = get_str(lease, "lease_id").unwrap_or("?");
    let mut parts = vec![format!("id={lid}")];
    if let Some(ttl) = lease.get("ttl_s").and_then(Value::as_u64) {
        parts.push(format!("ttl={ttl}s"));
    }
    if let Some(rem) = lease.get("expires_in_ms").and_then(Value::as_u64) {
        parts.push(format!("expires_in={rem}ms"));
    }
    if lease.get("expired").and_then(Value::as_bool) == Some(true) {
        parts.push("expired".to_owned());
    }
    if lease.get("disconnected").and_then(Value::as_bool) == Some(true) {
        parts.push("disconnected".to_owned());
    }
    if lease.get("bound_connection").and_then(Value::as_bool) == Some(true) {
        parts.push("bound".to_owned());
    }
    parts.join(", ")
}

fn format_view(value: &Value) -> String {
    match get_str(value, "action") {
        Some("list") => {
            let Some(views) = value.get("views").and_then(Value::as_array) else {
                return fallback(value);
            };
            if views.is_empty() {
                return "no child views".to_owned();
            }
            views
                .iter()
                .map(|v| {
                    let id = v.get("id").cloned().unwrap_or(Value::Null);
                    let name = get_str(v, "name").unwrap_or("?");
                    let root = get_str(v, "root").unwrap_or("?");
                    let git_mode = get_str(v, "git_mode").unwrap_or("stub_boundary");
                    let mut line = format!("view {id} {name}  ({root}, git: {git_mode})");
                    if let Some(ext) = get_str(v, "external_ref").filter(|s| !s.is_empty()) {
                        line.push_str(&format!(" [ref={ext}]"));
                    }
                    if let Some(lease) = v.get("lease").filter(|l| l.is_object()) {
                        line.push_str(&format!(" [lease: {}]", describe_lease(lease)));
                    }
                    line
                })
                .collect::<Vec<_>>()
                .join("\n")
        }
        Some("spawn") => {
            if value.get("dry_run").and_then(Value::as_bool) == Some(true) {
                let p = value.get("preview");
                let name = p.and_then(|v| get_str(v, "name")).unwrap_or("?");
                let root = p.and_then(|v| get_str(v, "view_root")).unwrap_or("?");
                let git_mode = p
                    .and_then(|v| get_str(v, "git_mode"))
                    .unwrap_or("stub_boundary");
                let policy = p.and_then(|v| get_str(v, "policy")).unwrap_or("persistent");
                let backing = p.and_then(|v| get_str(v, "backing")).unwrap_or("copy");
                let file_count = p
                    .and_then(|v| v.get("file_count"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let mut out = format!(
                    "view {name:?} spawn (dry-run): {root} (policy: {policy}, backing: {backing}, git: {git_mode}, files: {file_count})"
                );
                if let Some(actor) = p
                    .and_then(|v| get_str(v, "actor"))
                    .filter(|s| !s.is_empty())
                {
                    out.push_str(&format!("\n  actor: {actor}"));
                }
                if let Some(from_ref) = p
                    .and_then(|v| get_str(v, "from_ref"))
                    .filter(|s| !s.is_empty())
                {
                    out.push_str(&format!("\n  from: {from_ref}"));
                }
                if let Some(reason) = p
                    .and_then(|v| get_str(v, "git_fallback_reason"))
                    .filter(|s| !s.is_empty())
                {
                    out.push_str(&format!("\n  git fallback: {reason}"));
                }
                return out;
            }
            let view = value.get("view");
            let name = view.and_then(|v| get_str(v, "name")).unwrap_or("?");
            let root = view.and_then(|v| get_str(v, "root")).unwrap_or("?");
            let git_mode = view.and_then(|v| get_str(v, "git_mode")).unwrap_or("stub_boundary");
            let policy = view.and_then(|v| get_str(v, "policy")).unwrap_or("persistent");
            let mut out = format!("view {name:?} spawned at {root} (policy: {policy}, git: {git_mode})");
            if let Some(ext) = view.and_then(|v| get_str(v, "external_ref")).filter(|s| !s.is_empty()) {
                out.push_str(&format!(" [ref={ext}]"));
            }
            if let Some(lease) = view.and_then(|v| v.get("lease")).filter(|l| l.is_object()) {
                out.push_str(&format!("\n  lease: {}", describe_lease(lease)));
            } else if let Some(lid) = get_str(value, "lease_id").filter(|s| !s.is_empty()) {
                out.push_str(&format!("\n  lease: id={lid}"));
            }
            if let Some(reason) = view.and_then(|v| get_str(v, "git_fallback_reason")) {
                out.push_str(&format!("\n  git fallback: {reason}"));
            }
            out
        }
        Some("renew_lease") => {
            let name = get_str(value, "name").unwrap_or("?");
            if let Some(lease) = value.get("lease").filter(|l| l.is_object()) {
                format!("view {name:?} lease renewed ({})", describe_lease(lease))
            } else if let Some(lid) = get_str(value, "lease_id").filter(|s| !s.is_empty()) {
                format!("view {name:?} lease renewed (id={lid})")
            } else {
                format!("view {name:?} lease renewed")
            }
        }
        Some("drop") => {
            let name = get_str(value, "name").unwrap_or("?");
            format!("view {name:?} dropped")
        }
        Some("attach_worker" | "detach_worker") => {
            let name = value.get("view").and_then(|v| get_str(v, "name")).unwrap_or("?");
            let count = value
                .get("view")
                .and_then(|v| v.get("delegated_workers"))
                .and_then(Value::as_array)
                .map(|w| w.iter().filter(|x| x.get("active").and_then(Value::as_bool) == Some(true)).count())
                .unwrap_or(0);
            format!("view {name:?} workers updated (active: {count})")
        }
        Some("finish") => {
            let name = get_str(value, "name").unwrap_or("?");
            if value.get("dry_run").and_then(Value::as_bool) == Some(true) {
                let can = value.get("can_finish").and_then(Value::as_bool).unwrap_or(false);
                format!("view {name:?} finish (dry-run): {}", if can { "ready" } else { "blocked" })
            } else {
                format!("view {name:?} finished (materialization dropped, history retained)")
            }
        }
        Some("abandon") => {
            let name = get_str(value, "name").unwrap_or("?");
            if value.get("dry_run").and_then(Value::as_bool) == Some(true) {
                format!("view {name:?} abandon (dry-run): history will be retained")
            } else {
                format!("view {name:?} abandoned (history retained)")
            }
        }
        Some("restore") => {
            let name = value
                .get("view")
                .and_then(|v| get_str(v, "name"))
                .unwrap_or("?");
            let restored = value
                .get("restored")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if restored {
                format!("view {name:?} restored from recorded WAL projection")
            } else {
                format!("view {name:?} backing directory already present")
            }
        }
        Some("promote") => {
            let name = get_str(value, "view").unwrap_or("?");
            let synced = value
                .get("synced_commits")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            format!("view {name:?} promoted ({synced} commit(s) recorded)")
        }
        Some("discard") => {
            let name = get_str(value, "name").unwrap_or("?");
            format!("view {name:?} discarded (uncaptured RAM edits dropped)")
        }
        Some("orphans") => {
            let cand = value.get("candidates").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            let blocked = value.get("blocked").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            let prot = value.get("protected").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            format!("orphans: {cand} candidate(s), {blocked} blocked, {prot} protected")
        }
        Some("cleanup") => {
            let dry = value.get("dry_run").and_then(Value::as_bool).unwrap_or(false);
            let cleaned = value.get("cleaned").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            let skipped = value.get("skipped").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            let prot = value.get("protected").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            format!(
                "cleanup{}: {cleaned} cleaned, {skipped} skipped, {prot} protected (history retained)",
                if dry { " (dry-run)" } else { "" }
            )
        }
        _ => fallback(value),
    }
}

fn format_session_summary(value: &Value) -> String {
    let owned = value.get("owned_count").and_then(Value::as_u64).unwrap_or(0);
    let other = value.get("other_views_count").and_then(Value::as_u64).unwrap_or(0);
    let orphans = value.get("orphan_candidates_count").and_then(Value::as_u64).unwrap_or(0);
    let mut lines = vec![format!(
        "session summary: {owned} owned view(s), {other} other view(s), {orphans} orphan candidate(s)"
    )];
    if let Some(views) = value.get("views").and_then(Value::as_array) {
        for v in views {
            let name = get_str(v, "name").unwrap_or("?");
            let policy = get_str(v, "policy").unwrap_or("?");
            let unint = v.get("unintegrated_paths").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            let pending = v.get("pending_capture_paths").and_then(Value::as_array).map(|a| a.len()).unwrap_or(0);
            let ver = v.get("verification").and_then(|x| get_str(x, "status")).unwrap_or("unknown");
            lines.push(format!(
                "  {name} [{policy}]: {unint} unintegrated, {pending} pending capture, verify={ver}"
            ));
        }
    }
    lines.join("\n")
}

fn format_view_exec(value: &Value) -> String {
    let view = get_str(value, "view").unwrap_or("?");
    let code = value.get("exit_code").cloned().unwrap_or(Value::Null);
    let ms = value.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
    let synced = value.get("synced_commits").and_then(Value::as_u64).unwrap_or(0);
    let mut lines = vec![format!(
        "view {view:?} exec: exit {code} ({ms} ms, {synced} synced commit(s))"
    )];
    if let Some(out) = get_str(value, "stdout") {
        if !out.is_empty() {
            lines.push(out.trim_end_matches('\n').to_owned());
        }
    }
    if let Some(err) = get_str(value, "stderr") {
        if !err.is_empty() {
            lines.push(format!("stderr:\n{}", err.trim_end_matches('\n')));
        }
    }
    lines.join("\n")
}

fn format_verify(value: &Value) -> String {
    let mode = get_str(value, "mode").unwrap_or("?");
    let res = value.get("result");
    let passed = res.and_then(|r| r.get("passed")).and_then(Value::as_bool).unwrap_or(false);
    let code = res.and_then(|r| r.get("exit_code")).cloned().unwrap_or(Value::Null);
    let ms = res.and_then(|r| r.get("duration_ms")).and_then(Value::as_u64).unwrap_or(0);
    let mut lines = vec![format!(
        "verify ({mode}): {} (exit {code}, {ms} ms)",
        if passed { "PASSED" } else { "FAILED" }
    )];
    if let Some(out) = res.and_then(|r| get_str(r, "stdout")) {
        if !out.is_empty() {
            lines.push(out.trim_end_matches('\n').to_owned());
        }
    }
    if let Some(err) = res.and_then(|r| get_str(r, "stderr")) {
        if !err.is_empty() {
            lines.push(format!("stderr:\n{}", err.trim_end_matches('\n')));
        }
    }
    lines.join("\n")
}

fn extract_trailers(message: &str) -> Vec<&str> {
    let lines: Vec<&str> = message.lines().collect();
    let mut in_trailer_block = false;
    let mut trailers = Vec::new();
    for line in lines.iter().rev() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            if in_trailer_block {
                break;
            }
            continue;
        }
        if let Some((key, _)) = trimmed.split_once(':') {
            if !key.is_empty() && !key.chars().any(char::is_whitespace) {
                in_trailer_block = true;
                trailers.push(trimmed);
                continue;
            }
        }
        if in_trailer_block {
            break;
        }
        break;
    }
    trailers.reverse();
    trailers
}

fn format_commit(value: &Value) -> String {
    if let Some(commits) = value.get("commits").and_then(Value::as_array) {
        let dry = value.get("dry_run").and_then(Value::as_bool) == Some(true);
        let mode = get_str(value, "mode").unwrap_or("stack");
        let branch = get_str(value, "branch").unwrap_or("detached");
        let mut lines = Vec::new();
        if dry {
            lines.push(format!(
                "commit dry-run ({mode} mode, branch {branch}, {} commit(s) planned):",
                commits.len()
            ));
        } else {
            let sha = get_str(value, "sha")
                .or_else(|| get_str(value, "head"))
                .unwrap_or("?");
            let short: String = sha.chars().take(10).collect();
            let frame = value.get("frame_lsn").cloned().unwrap_or(Value::Null);
            lines.push(format!(
                "committed {} commit(s) ({mode} mode) on {branch} (HEAD {short}, frame lsn {frame}):",
                commits.len()
            ));
        }

        let mut chapter_labels = std::collections::BTreeMap::new();
        for c in commits {
            let sha_part = get_str(c, "sha")
                .map(|s| s.chars().take(10).collect::<String>())
                .unwrap_or_else(|| "planned".to_owned());
            let mut ch_names = Vec::new();
            if let Some(chs) = c.get("chapters").and_then(Value::as_array) {
                for ch in chs {
                    let lbl = get_str(ch, "label").unwrap_or("?");
                    ch_names.push(lbl);
                    if let Some(id) = ch.get("id").and_then(Value::as_u64) {
                        chapter_labels.insert(id.to_string(), lbl.to_owned());
                    }
                }
            }
            let files_count = c
                .get("files")
                .and_then(Value::as_array)
                .map(|a| a.len())
                .unwrap_or(0);
            let msg = get_str(c, "message").unwrap_or("");
            let subject = msg.lines().next().unwrap_or("").trim();
            lines.push(format!(
                "  commit {sha_part} chapters=[{}] ({files_count} file(s)): {subject}",
                ch_names.join(", ")
            ));
            let trailers = extract_trailers(msg);
            if !trailers.is_empty() {
                lines.push(format!("    trailers: {}", trailers.join(", ")));
            }
        }

        if let Some(collapsed) = value.get("collapsed_chapters").and_then(Value::as_object) {
            if !collapsed.is_empty() {
                let mut pairs = Vec::with_capacity(collapsed.len());
                for (cid, sha_val) in collapsed {
                    let sha_short: String = sha_val
                        .as_str()
                        .unwrap_or("?")
                        .chars()
                        .take(10)
                        .collect();
                    if let Some(lbl) = chapter_labels.get(cid) {
                        pairs.push(format!("{lbl} (id {cid}) -> {sha_short}"));
                    } else {
                        pairs.push(format!("id {cid} -> {sha_short}"));
                    }
                }
                lines.push(format!("  collapsed chapters: {}", pairs.join(", ")));
            }
        }
        if let Some(compacted) = value.get("compacted_runs").and_then(Value::as_u64) {
            if compacted > 0 {
                lines.push(format!("  compacted runs: {compacted}"));
            }
        }
        if value.get("live_worktree_preserved").and_then(Value::as_bool) == Some(true) {
            lines.push("  live worktree: preserved".to_owned());
        }
        return lines.join("\n");
    }

    if value.get("dry_run").and_then(Value::as_bool) == Some(true) {
        let from = value.get("from_lsn").cloned().unwrap_or(Value::Null);
        let to = value.get("to_lsn").cloned().unwrap_or(Value::Null);
        let files = value
            .get("changed_files")
            .and_then(Value::as_array)
            .map(|a| a.len())
            .unwrap_or(0);
        return format!("commit dry-run ({from}..{to}): {files} changed file(s)");
    }
    let sha = get_str(value, "sha").unwrap_or("?");
    let short: String = sha.chars().take(10).collect();
    let branch = get_str(value, "branch").unwrap_or("detached");
    let frame = value.get("frame_lsn").cloned().unwrap_or(Value::Null);
    format!("committed {short} on {branch} (frame lsn {frame})")
}

fn format_purge(value: &Value) -> String {
    let dry = value.get("dry_run").and_then(Value::as_bool).unwrap_or(false);
    let old_g = value.get("old_generation").cloned().unwrap_or(Value::Null);
    let new_g = value.get("new_generation").cloned().unwrap_or(Value::Null);
    let files = value.get("redacted_files").and_then(Value::as_u64).unwrap_or(0);
    let sheets = value.get("redacted_sheets").and_then(Value::as_u64).unwrap_or(0);
    let blobs = value.get("redacted_blobs").and_then(Value::as_u64).unwrap_or(0);
    let live = value.get("live_files_redacted").and_then(Value::as_u64).unwrap_or(0);
    let ring = value.get("ring_files_redacted").and_then(Value::as_u64).unwrap_or(0);
    let rule = value.get("registered_rule").and_then(Value::as_bool).unwrap_or(false);
    let mut lines = vec![format!(
        "purge{}: gen {old_g} -> {new_g}",
        if dry { " (dry-run)" } else { "" }
    )];
    lines.push(format!(
        "  redacted: {files} file(s), {sheets} sheet(s), {blobs} blob(s), {live} live file(s), {ring} ring file(s)"
    ));
    if rule {
        lines.push("  persistent secret-free redaction rule registered".to_owned());
    }
    lines.join("\n")
}

fn format_up(value: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(mounted) = value.get("mounted") {
        lines.push(format!("mounted: {}", yes_no(mounted)));
    }
    if let Some(backend) = get_str(value, "backend") {
        lines.push(format!("backend: {backend}"));
    }
    if let Some(topology) = get_str(value, "topology") {
        lines.push(format!("topology: {topology}"));
    }
    if let Some(mount_root) = get_str(value, "mount_root") {
        lines.push(format!("mount root: {mount_root}"));
    }
    if let Some(backing_root) = get_str(value, "backing_root") {
        lines.push(format!("backing root: {backing_root}"));
    }
    if let Some(pid) = value.get("watchdog_pid") {
        lines.push(format!("watchdog pid: {pid}"));
    }
    if let Some(holders) = value.get("holders").and_then(Value::as_array) {
        lines.push(format!("holders: {}", holders.len()));
    }
    if lines.is_empty() {
        return fallback(value);
    }
    lines.join("\n")
}

fn format_down(value: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(unmounted) = value.get("unmounted") {
        lines.push(format!("unmounted: {}", yes_no(unmounted)));
    }
    if let Some(pending) = value.get("pending") {
        lines.push(format!("pending:   {}", yes_no(pending)));
    }
    if let Some(backend) = get_str(value, "backend") {
        lines.push(format!("backend:   {backend}"));
    }
    if let Some(topology) = get_str(value, "topology") {
        lines.push(format!("topology:  {topology}"));
    }
    if let Some(prev_mount) = get_str(value, "previous_mount_root") {
        lines.push(format!("mount was: {prev_mount}"));
    }
    if let Some(lazy) = value.get("lazy") {
        lines.push(format!("lazy:      {}", yes_no(lazy)));
    }
    if let Some(note) = get_str(value, "note") {
        lines.push(format!("note:      {note}"));
    }
    if lines.is_empty() {
        return fallback(value);
    }
    lines.join("\n")
}

fn format_mount_recover(value: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(root) = get_str(value, "root") {
        lines.push(format!("root:      {root}"));
    }
    if let Some(status) = get_str(value, "status") {
        lines.push(format!("status:    {status}"));
    }
    if let Some(recovered) = value.get("recovered") {
        lines.push(format!("recovered: {}", yes_no(recovered)));
    }
    if let Some(mount_id) = get_str(value, "mount_id") {
        lines.push(format!("mount id:  {mount_id}"));
    }
    if let Some(parked) = get_str(value, "parked_path") {
        lines.push(format!("parked:    {parked}"));
    }
    if let Some(note) = get_str(value, "note") {
        lines.push(format!("note:      {note}"));
    }
    if lines.is_empty() {
        fallback(value)
    } else {
        lines.join("\n")
    }
}

fn format_mount_doctor(value: &Value) -> String {
    let mut lines = Vec::new();
    if let Some(root) = get_str(value, "root") {
        lines.push(format!("root:    {root}"));
    }
    if let Some(winfsp) = value.get("winfsp") {
        let installed = yes_no(&winfsp.get("installed").cloned().unwrap_or(Value::Null));
        let ver = get_str(winfsp, "version").unwrap_or("-");
        lines.push(format!("winfsp:  installed={installed} version={ver}"));
        if let Some(err) = get_str(winfsp, "error") {
            lines.push(format!("  note:  {err}"));
        }
    }
    if let Some(ledger) = value.get("in_place_ledger") {
        let present = yes_no(&ledger.get("present").cloned().unwrap_or(Value::Null));
        lines.push(format!("ledger:  present={present}"));
        if let Some(phase) = ledger.get("phase").and_then(Value::as_str) {
            lines.push(format!("  phase: {phase}"));
        }
        if let Some(parked) = get_str(ledger, "parked_path") {
            lines.push(format!("  parked: {parked}"));
        }
    }
    if lines.is_empty() {
        fallback(value)
    } else {
        lines.join("\n")
    }
}

fn format_shutdown(value: &Value) -> String {
    if value.get("shutting_down").and_then(Value::as_bool) == Some(true) {
        "shutting down".to_owned()
    } else {
        fallback(value)
    }
}

fn format_daemon_start(value: &Value) -> String {
    let mut lines = Vec::new();
    if value.get("ready").and_then(Value::as_bool) == Some(true) {
        lines.push("sheafd ready".to_owned());
    }
    if let Some(pid) = value.get("pid") {
        lines.push(format!("pid:    {pid}"));
    }
    if let Some(socket) = get_str(value, "socket") {
        lines.push(format!("socket: {socket}"));
    }
    if let Some(warn) = get_str(value, "seccomp_warning") {
        lines.push(format!("warning: {warn}"));
    }
    if lines.is_empty() {
        return fallback(value);
    }
    lines.join("\n")
}

fn format_daemon_hub_start(value: &Value) -> String {
    let mut lines = Vec::new();
    if value.get("ready").and_then(Value::as_bool) == Some(true) {
        lines.push("sheafd hub ready".to_owned());
    }
    if let Some(pid) = value.get("pid") {
        lines.push(format!("pid:         {pid}"));
    }
    if let Some(socket) = get_str(value, "socket") {
        lines.push(format!("socket:      {socket}"));
    }
    if let Some(idle) = value.get("idle_unload_s") {
        lines.push(format!("idle_unload: {idle}s"));
    }
    if let Some(roots) = value.get("roots").and_then(Value::as_array) {
        lines.push(format!("roots:       {}", roots.len()));
        for r in roots {
            if let Some(path) = get_str(r, "root") {
                let state = get_str(r, "state").unwrap_or("?");
                lines.push(format!("  {path} [{state}]"));
            }
        }
    }
    if let Some(warn) = get_str(value, "seccomp_warning") {
        lines.push(format!("warning:     {warn}"));
    }
    if lines.is_empty() {
        return fallback(value);
    }
    lines.join("\n")
}

fn format_hub_status(value: &Value) -> String {
    let Some(roots) = value.get("roots").and_then(Value::as_array) else {
        return fallback(value);
    };
    let mut lines = Vec::new();
    if let Some(pid) = value.get("pid") {
        lines.push(format!("pid:         {pid}"));
    }
    if let Some(socket) = get_str(value, "socket") {
        lines.push(format!("socket:      {socket}"));
    }
    if let Some(idle) = value.get("idle_unload_s") {
        lines.push(format!("idle_unload: {idle}s"));
    }
    if roots.is_empty() {
        lines.push("roots:       none".to_owned());
    } else {
        lines.push(format!("roots ({}):", roots.len()));
        for r in roots {
            let root = get_str(r, "root").unwrap_or("?");
            let state = get_str(r, "state").unwrap_or("?");
            let last_lsn = r.get("last_lsn").cloned().unwrap_or(Value::Null);
            let conflicts = r.get("open_conflicts").cloned().unwrap_or(Value::Null);
            let compat = get_str(r, "compat_socket").unwrap_or("-");
            let idle_s = r.get("idle_s").and_then(Value::as_u64);
            let idle_part = idle_s.map(|s| format!(", idle: {s}s")).unwrap_or_default();
            let lease_part = if r.get("has_active_lease").and_then(Value::as_bool) == Some(true) {
                ", active_lease: yes"
            } else {
                ""
            };
            lines.push(format!(
                "  {root}  [state: {state}, last_lsn: {last_lsn}, open_conflicts: {conflicts}{idle_part}{lease_part}, compat_socket: {compat}]"
            ));
        }
    }
    lines.join("\n")
}

fn format_hub_enroll(value: &Value) -> String {
    let root = get_str(value, "root").unwrap_or("?");
    let state = get_str(value, "state").unwrap_or("?");
    let last_lsn = value.get("last_lsn").cloned().unwrap_or(Value::Null);
    let compat = get_str(value, "compat_socket").unwrap_or("-");
    format!("enrolled {root} [state: {state}, last_lsn: {last_lsn}, compat_socket: {compat}]")
}

fn format_hub_detach(value: &Value) -> String {
    let root = get_str(value, "root").unwrap_or("?");
    format!("detached {root}")
}

fn format_usage(value: &Value) -> String {
    let mut lines = Vec::new();
    let conf = get_str(value, "confidence").unwrap_or("unknown");
    let sharing = get_str(value, "sharing_accounting").unwrap_or("unknown");
    let partial = value.get("partial").and_then(Value::as_bool).unwrap_or(false);
    lines.push(format!(
        "confidence: {conf} (sharing: {sharing}{})",
        if partial { ", partial" } else { "" }
    ));
    if let Some(t) = value.get("totals") {
        let alloc_dedup = t.get("allocated_bytes_deduped").and_then(Value::as_u64).unwrap_or(0);
        let alloc_raw = t.get("allocated_bytes_raw").and_then(Value::as_u64).unwrap_or(0);
        let logical = t.get("logical_bytes_deduped").and_then(Value::as_u64).unwrap_or(0);
        let uniq = t.get("unique_allocated_bytes").and_then(Value::as_u64).unwrap_or(0);
        let shared = t.get("shared_allocated_bytes").and_then(Value::as_u64).unwrap_or(0);
        lines.push(format!(
            "totals:     {alloc_dedup} alloc deduped ({alloc_raw} raw alloc, {logical} logical; unique {uniq}, shared {shared})"
        ));
    }
    if let Some(views) = value.get("views").filter(|v| !v.is_null()) {
        if let Some(active) = views.get("active").and_then(Value::as_array) {
            lines.push(format!("active views: {}", active.len()));
            for v in active {
                let name = get_str(v, "name").unwrap_or("?");
                let alloc = v.get("allocated_bytes").and_then(Value::as_u64).unwrap_or(0);
                let uniq = v.get("unique_allocated_bytes").and_then(Value::as_u64).unwrap_or(0);
                let shared = v.get("shared_allocated_bytes").and_then(Value::as_u64).unwrap_or(0);
                let oos = if v.get("out_of_store").and_then(Value::as_bool) == Some(true) {
                    ", out-of-store"
                } else {
                    ""
                };
                lines.push(format!("  {name}: {alloc} alloc ({uniq} unique, {shared} shared{oos})"));
            }
        }
        if let Some(dropped) = views.get("dropped_in_history").and_then(Value::as_array) {
            if !dropped.is_empty() {
                lines.push(format!("dropped views in history: {} (0 on disk; history retained)", dropped.len()));
            }
        }
    }
    if let Some(hist) = value.get("history").and_then(Value::as_object) {
        lines.push("history categories:".to_owned());
        for (cat, v) in hist {
            let alloc = v.get("allocated_bytes").and_then(Value::as_u64).unwrap_or(0);
            let files = v.get("file_count").and_then(Value::as_u64).unwrap_or(0);
            lines.push(format!("  {cat}: {alloc} alloc ({files} files)"));
        }
    }
    if let Some(inacc) = value.get("inaccessible_paths").and_then(Value::as_array) {
        if !inacc.is_empty() {
            lines.push(format!("inaccessible: {} path(s)", inacc.len()));
        }
    }
    lines.join("\n")
}

fn format_discover(value: &Value) -> String {
    let mut lines = Vec::new();
    let ws = get_str(value, "workspace").unwrap_or("?");
    let scanned = value.get("entries_scanned").and_then(Value::as_u64).unwrap_or(0);
    let truncated = value.get("truncated").and_then(Value::as_bool).unwrap_or(false);
    lines.push(format!(
        "workspace: {ws} (scanned {scanned}{})",
        if truncated { ", truncated" } else { "" }
    ));
    if let Some(repos) = value.get("repos").and_then(Value::as_array) {
        if repos.is_empty() {
            lines.push("repos: none".to_owned());
        } else {
            lines.push(format!("repos: {}", repos.len()));
            for r in repos {
                let root = get_str(r, "root").unwrap_or("?");
                let kind = get_str(r, "kind").unwrap_or("?");
                let readiness = get_str(r, "readiness").unwrap_or("-");
                let integrity = get_str(r, "integrity").unwrap_or("unchecked");
                lines.push(format!("  {root}  [{kind}, readiness: {readiness}, integrity: {integrity}]"));
            }
        }
    }
    if let Some(mvs) = value.get("managed_views_targeted").and_then(Value::as_array) {
        for mv in mvs {
            let vname = get_str(mv, "view_name").unwrap_or("?");
            let sroot = get_str(mv, "store_root").unwrap_or("?");
            let vroot = get_str(mv, "view_root").unwrap_or("?");
            lines.push(format!("view target: {vname} ({vroot}) -> store_root: {sroot}"));
        }
    }
    lines.join("\n")
}

fn format_report_issue(value: &Value) -> String {
    let status = get_str(value, "status").unwrap_or("?");
    let mut lines = vec![format!("status:  {status}")];
    if value.get("blocked").and_then(Value::as_bool) == Some(true) {
        if let Some(findings) = value.get("findings").and_then(Value::as_array) {
            for f in findings {
                let field = get_str(f, "field").unwrap_or("?");
                let cat = get_str(f, "category").unwrap_or("?");
                let reason = get_str(f, "reason").unwrap_or("?");
                lines.push(format!("  blocked [{field}] ({cat}): {reason}"));
            }
        }
        return lines.join("\n");
    }
    if let Some(url) = get_str(value, "tracker_url") {
        lines.push(format!("tracker: {url}"));
    }
    if let Some(fp) = get_str(value, "fingerprint") {
        lines.push(format!("fp:      {fp}"));
    }
    if let Some(tok) = get_str(value, "approval_token") {
        lines.push(format!("token:   {tok}"));
    }
    if let Some(draft) = get_str(value, "draft_path") {
        lines.push(format!("draft:   {draft}"));
    }
    if let Some(issue_url) = get_str(value, "issue_url") {
        lines.push(format!("issue:   {issue_url}"));
    }
    if let Some(md) = get_str(value, "markdown") {
        lines.push(String::new());
        lines.push(md.to_owned());
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn format_mutation_emits_plan_token_once_on_dry_run_and_view_apply_does_not_duplicate() {
        let dry_undo = json!({
            "dry_run": true,
            "kind": "undo",
            "empty": false,
            "actors_involved": ["alice"],
            "writes": [{ "action": "write", "path": "a.txt" }],
            "plan_token": "tplan-0123456789abcdef-fedcba9876543210"
        });
        let rendered = format_mutation(&dry_undo);
        assert!(
            rendered.contains("plan_token: tplan-0123456789abcdef-fedcba9876543210"),
            "missing plan_token in format_mutation:\n{rendered}"
        );

        let dry_apply = json!({
            "dry_run": true,
            "kind": "view_apply",
            "empty": false,
            "writes": [{ "action": "write", "path": "a.txt" }],
            "plan_token": "vplan-0123456789abcdef-fedcba9876543210"
        });
        let rendered_dry_apply = format_view_apply(&dry_apply);
        assert_eq!(
            rendered_dry_apply
                .matches("plan_token: vplan-0123456789abcdef-fedcba9876543210")
                .count(),
            1,
            "expected exactly one plan_token line in dry-run view_apply:\n{rendered_dry_apply}"
        );

        let applied = json!({
            "txn": 12,
            "applied": ["a.txt"],
            "plan_token": "vplan-0123456789abcdef-fedcba9876543210"
        });
        let rendered_applied = format_view_apply(&applied);
        assert_eq!(
            rendered_applied
                .matches("plan_token: vplan-0123456789abcdef-fedcba9876543210")
                .count(),
            1,
            "expected plan_token on applied view_apply:\n{rendered_applied}"
        );
    }

    #[test]
    fn format_chapter_and_log_and_view_render_external_ref_and_leases() {
        let ch = json!({
            "chapter": {
                "id": 7,
                "lsn": 5,
                "label": "before-fix",
                "scope": "all",
                "pinned": true,
                "external_ref": "gh:org/repo#42"
            }
        });
        let ch_out = format_chapter(&ch);
        assert!(ch_out.contains("[ref=gh:org/repo#42]"), "{ch_out}");

        let ch_empty = json!({
            "chapter": {
                "id": 8,
                "lsn": 8,
                "label": "plain",
                "scope": "all",
                "pinned": false,
                "external_ref": ""
            }
        });
        assert!(!format_chapter(&ch_empty).contains("[ref="));

        let log_val = json!({
            "entries": [
                {
                    "lsn": 10,
                    "kind": "sheet",
                    "path": "a.txt",
                    "actor": "agent",
                    "on": true,
                    "external_ref": "turn-1"
                },
                {
                    "lsn": 9,
                    "kind": "chapter",
                    "id": 9,
                    "label": "cp",
                    "pinned": false,
                    "external_ref": "gh:org/repo#1"
                }
            ],
            "total": 2,
            "truncated": false
        });
        let log_out = format_log(&log_val);
        assert!(log_out.contains(") [ref=turn-1]"), "{log_out}");
        assert!(log_out.contains("\"cp\" [ref=gh:org/repo#1]"), "{log_out}");

        let spawn_out = format_view(&json!({
            "action": "spawn",
            "lease_id": "lease-77",
            "view": {
                "name": "v1",
                "root": "/tmp/v1",
                "policy": "temporary",
                "git_mode": "stub_boundary",
                "external_ref": "task-77",
                "lease": {
                    "lease_id": "lease-77",
                    "ttl_s": 120,
                    "expires_in_ms": 119500,
                    "expired": false,
                    "disconnected": false,
                    "bound_connection": true
                }
            }
        }));
        assert!(spawn_out.contains("[ref=task-77]"), "{spawn_out}");
        assert!(spawn_out.contains("lease: id=lease-77, ttl=120s"), "{spawn_out}");

        let list_out = format_view(&json!({
            "action": "list",
            "views": [{
                "id": 1,
                "name": "v1",
                "root": "/tmp/v1",
                "git_mode": "stub_boundary",
                "external_ref": "task-77",
                "lease": {
                    "lease_id": "lease-77",
                    "ttl_s": 120,
                    "expires_in_ms": 5000,
                    "expired": false,
                    "disconnected": true,
                    "bound_connection": false
                }
            }]
        }));
        assert!(list_out.contains("[ref=task-77]"), "{list_out}");
        assert!(list_out.contains("[lease: id=lease-77, ttl=120s, expires_in=5000ms, disconnected]"), "{list_out}");

        let renew_out = format_view(&json!({
            "action": "renew_lease",
            "name": "v1",
            "lease_id": "lease-77",
            "lease": {
                "lease_id": "lease-77",
                "ttl_s": 60,
                "expires_in_ms": 60000,
                "expired": false,
                "disconnected": false,
                "bound_connection": false
            }
        }));
        assert!(renew_out.contains("view \"v1\" lease renewed (id=lease-77, ttl=60s"), "{renew_out}");
    }

    #[test]
    fn phase_b_reports_render_refresh_commit_log_folding_and_hub() {
        let refresh_aborted = json!({
            "root": "/repo",
            "action": "refresh",
            "name": "worker-1",
            "view_id": 2,
            "dry_run": false,
            "aborted": true,
            "refreshed_paths": ["clean.txt"],
            "removed_paths": ["old.txt"],
            "reset_paths": [],
            "kept_diverged_paths": [],
            "diverged": ["collide.txt"],
            "unchanged_count": 5,
            "from_lsn": 10,
            "target_lsn": 14,
        });
        let refresh_out = format_view_refresh(&refresh_aborted);
        assert!(refresh_out.contains("aborted"), "{refresh_out}");
        assert!(refresh_out.contains("diverged: collide.txt"), "{refresh_out}");
        assert!(refresh_out.contains("updated: clean.txt"), "{refresh_out}");
        assert!(refresh_out.contains("removed: old.txt"), "{refresh_out}");
        assert!(refresh_out.contains("5 unchanged"), "{refresh_out}");

        let commit_out = format_commit(&json!({
            "root": "/repo",
            "committed": true,
            "dry_run": false,
            "mode": "stack",
            "head": "0123456789abcdef0123456789abcdef01234567",
            "sha": "0123456789abcdef0123456789abcdef01234567",
            "branch": "main",
            "frame_lsn": 20,
            "commits": [
                {
                    "sha": "0123456789abcdef0123456789abcdef01234567",
                    "frame_lsn": 20,
                    "message": "feat: add parser\n\nSheaf-Chapter: c1\nSheaf-External-Ref: pr-42\n",
                    "chapters": [{"id": 3, "label": "c1", "lsn": 8}],
                    "files": ["parser.rs"]
                }
            ],
            "collapsed_chapters": {"3": "0123456789abcdef0123456789abcdef01234567"},
            "live_worktree_preserved": true
        }));
        assert!(commit_out.contains("0123456789"), "{commit_out}");
        assert!(commit_out.contains("chapters=[c1]"), "{commit_out}");
        assert!(commit_out.contains("Sheaf-Chapter: c1"), "{commit_out}");
        assert!(commit_out.contains("Sheaf-External-Ref: pr-42"), "{commit_out}");
        assert!(commit_out.contains("collapsed chapters: c1 (id 3) -> 0123456789"), "{commit_out}");
        assert!(commit_out.contains("live worktree: preserved"), "{commit_out}");

        let folded_log = format_log(&json!({
            "entries": [
                {
                    "lsn": 20,
                    "kind": "commit_frame",
                    "sha": "0123456789abcdef0123456789abcdef01234567",
                    "start_lsn": 1,
                    "end_lsn": 18,
                    "git_branch": "main",
                    "message": "sheaf: squash 2 chapters\n\nSheaf-Chapter: c1\n",
                    "collapsed_chapter_ids": [1, 2],
                    "collapsed_chapter_labels": ["c1", "c2"],
                    "folded": true,
                    "metadata": { "committed_sheets": "3,4,5" }
                }
            ],
            "total": 1,
            "truncated": false
        }));
        assert!(folded_log.contains("0123456789"), "{folded_log}");
        assert!(folded_log.contains("sheaf: squash 2 chapters"), "{folded_log}");
        assert!(folded_log.contains("folded 2 chapter(s): c1, c2, 3 sheet(s)"), "{folded_log}");
        assert!(folded_log.contains("--expand"), "{folded_log}");

        let expanded_log = format_log(&json!({
            "entries": [
                {
                    "lsn": 20,
                    "kind": "commit_frame",
                    "sha": "0123456789abcdef0123456789abcdef01234567",
                    "git_branch": "main",
                    "message": "sheaf: squash 2 chapters",
                    "collapsed_chapter_ids": [1, 2],
                    "collapsed_chapter_labels": ["c1", "c2"],
                    "folded": false,
                    "metadata": { "committed_sheets": "3,4,5" }
                },
                {
                    "lsn": 8,
                    "kind": "chapter",
                    "id": 1,
                    "label": "c1",
                    "pinned": false,
                    "collapsed": true,
                    "commit_sha": "0123456789abcdef0123456789abcdef01234567"
                }
            ],
            "total": 2,
            "truncated": false
        }));
        assert!(!expanded_log.contains("--expand"), "{expanded_log}");
        assert!(expanded_log.contains("expanded 2 chapter(s): c1, c2, 3 sheet(s)"), "{expanded_log}");
        assert!(expanded_log.contains("[collapsed in 0123456789]"), "{expanded_log}");

        let hub_st = format_hub_status(&json!({
            "pid": 1234,
            "socket": "/tmp/hub-v2.sock",
            "idle_unload_s": 60,
            "roots": [{
                "root": "/repo",
                "state": "armed",
                "last_lsn": 42,
                "open_conflicts": 1,
                "idle_s": 12,
                "compat_socket": "/tmp/compat.sock",
                "has_active_lease": true
            }]
        }));
        assert!(hub_st.contains("state: armed"), "{hub_st}");
        assert!(hub_st.contains("last_lsn: 42"), "{hub_st}");
        assert!(hub_st.contains("open_conflicts: 1"), "{hub_st}");
        assert!(hub_st.contains("compat_socket: /tmp/compat.sock"), "{hub_st}");
    }
}