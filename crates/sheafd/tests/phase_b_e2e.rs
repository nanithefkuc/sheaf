//! Phase B end-to-end tests covering all four Phase B pillars over live
//! `sheafd` processes and real sockets via `sheaf_protocol::PersistentClient`:
//!
//! - P6: Watcher attribution (`reconcile_and_attribute`, `attribution_lease`,
//!   retroactive annotation, foreign dirty buffer / mismatch downgrades,
//!   self-only undo policy enforcement, and `"window"` / `"digest_only"` / `"none"`).
//! - P7: Branch-backed Views (`--from branch:<name>`, `--from @~1`) and in-place
//!   `view refresh` (fast-forward with inode preservation, collision abort,
//!   `--keep-diverged`, and `--reset-path`).
//! - P8: Chapter-to-Git commits (`stack`, `squash`, counterfactual cherry-pick,
//!   hazard rejection, scratch `[verify].command` failure, clean `.git/index`,
//!   live WIP preservation, `log` folding/expansion, post-commit `undo`).
//! - P9: Multiplexed `sheafd hub`, compat sockets, `"up"` refusal, idle unload
//!   to `"armed"` + transparent `inotify` reload, filtered `subscribe` and
//!   64-event `"lagged"` coalescing, atomic `undo_batch`, and clean detach/shutdown.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sheaf_protocol::dto::{
    AttributionLeaseParams, AttributionLeaseResult, BranchParams, ChapterParams, CommitParams,
    DirtyBuffersParams, EmptyParams, ExpectedWrite, LogParams, ReconcileAndAttributeParams,
    RegisterSessionParams, StatusParams, SubscribeParams, ToggleParams, ViewActionResult, ViewParams,
    ViewRefreshResult,
};
#[cfg(unix)]
use sheaf_protocol::dto::{
    HubDetachParams, HubEnrollParams, HubStatusParams, ReconcileAndAttributeResult,
    StatusCompactResult, UndoBatchOperation, UndoBatchParams, UndoBatchResult,
};
use sheaf_protocol::{ClientError, PersistentClient, RpcError, codes};
#[cfg(unix)]
use sheaf_protocol::{StreamEvent, Subscriber};
use sheaf_store::fs::RealFs;
use sheaf_store::record::Record;
use sheaf_store::store::Store;
use tempfile::TempDir;

const SETTLE: Duration = Duration::from_secs(20);

struct DaemonGuard {
    child: Option<Child>,
}

impl DaemonGuard {
    fn spawn_watcher(root: &Path) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_sheafd"))
            .arg("run")
            .arg("--root")
            .arg(root)
            .arg("--backend")
            .arg("watcher")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn sheafd run");
        Self { child: Some(child) }
    }

    #[cfg(unix)]
    fn spawn_hub(socket: &Path, roots: &[&Path], idle_unload_s: u64) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_sheafd"));
        cmd.arg("hub")
            .arg("--socket")
            .arg(socket)
            .arg("--idle-unload-s")
            .arg(idle_unload_s.to_string());
        for root in roots {
            cmd.arg("--root").arg(root);
        }
        let child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn sheafd hub");
        Self { child: Some(child) }
    }

    fn wait_exit(mut self) -> std::process::ExitStatus {
        let mut child = self.child.take().expect("child present");
        let deadline = Instant::now() + SETTLE;
        loop {
            match child.try_wait().expect("try_wait child") {
                Some(status) => return status,
                None if Instant::now() < deadline => thread::sleep(Duration::from_millis(25)),
                None => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("timed out waiting for sheafd child exit");
                }
            }
        }
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn wait_until<F: FnMut() -> bool>(timeout: Duration, what: &str, mut cond: F) {
    let deadline = Instant::now() + timeout;
    while !cond() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        thread::sleep(Duration::from_millis(25));
    }
}

fn connect_daemon_ready(root: &Path) -> PersistentClient {
    let mut client = None;
    wait_until(SETTLE, "daemon readiness", || {
        let Ok(mut c) = PersistentClient::connect(root) else {
            return false;
        };
        if c.status(&StatusParams { compact: Some(true) }).is_ok() {
            client = Some(c);
            true
        } else {
            false
        }
    });
    client.expect("daemon client connected")
}

#[cfg(unix)]
fn connect_hub_ready(socket: &Path) -> PersistentClient {
    let mut client = None;
    wait_until(SETTLE, "hub readiness", || {
        let Ok(mut c) = PersistentClient::connect_path(socket) else {
            return false;
        };
        if c.call_method::<_, Value>("hub_status", &HubStatusParams::default())
            .is_ok()
        {
            client = Some(c);
            true
        } else {
            false
        }
    });
    client.expect("hub client connected")
}

fn shutdown_daemon(mut client: PersistentClient, guard: DaemonGuard) {
    let resp: Value = client
        .call_method("shutdown", &EmptyParams {})
        .expect("shutdown RPC");
    assert_eq!(resp["shutting_down"], json!(true));
    drop(client);
    let status = guard.wait_exit();
    assert!(status.success(), "daemon exited abnormally: {status}");
}

fn write_files(root: &Path, files: &[(&str, &str)]) {
    for (rel, content) in files {
        let path = root.join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, content).unwrap();
    }
}

fn write_config(root: &Path, settle_ms: u64, extra_toml: &str) {
    let mut content = format!(
        "[capture]\nsettle_ms = {settle_ms}\nreconcile_interval_s = 3600\n"
    );
    if !extra_toml.is_empty() {
        content.push('\n');
        content.push_str(extra_toml);
        if !extra_toml.ends_with('\n') {
            content.push('\n');
        }
    }
    fs::write(root.join(".sheaf").join("config.toml"), content).unwrap();
}

fn init_sheaf_repo(files: &[(&str, &str)], settle_ms: u64, extra_toml: &str) -> TempDir {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    write_files(root, files);
    let store = Store::init(Arc::new(RealFs), root.to_path_buf()).expect("store init");
    drop(store);
    write_config(root, settle_ms, extra_toml);
    dir
}

fn git_output(root: &Path, args: &[&str]) -> Output {
    Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("run git")
}

fn git_stdout(root: &Path, args: &[&str]) -> String {
    let out = git_output(root, args);
    assert!(
        out.status.success(),
        "git {args:?} failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_git_sheaf_repo(files: &[(&str, &str)], settle_ms: u64, extra_toml: &str) -> TempDir {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    let _ = git_stdout(root, &["init", "-b", "main"]);
    let _ = git_stdout(root, &["config", "user.name", "Sheaf PhaseB"]);
    let _ = git_stdout(root, &["config", "user.email", "phaseb@example.test"]);
    fs::write(root.join(".git").join("info").join("exclude"), ".sheaf/\n").unwrap();
    write_files(root, files);
    if !files.is_empty() {
        let _ = git_stdout(root, &["add", "."]);
        let _ = git_stdout(root, &["commit", "-m", "initial C0"]);
    }
    let store = Store::init(Arc::new(RealFs), root.to_path_buf()).expect("store init");
    drop(store);
    write_config(root, settle_ms, extra_toml);
    dir
}

fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn wait_watching(client: &mut PersistentClient, min_watching: usize) {
    wait_until(SETTLE, "initial import watching count", || {
        client
            .status(&StatusParams { compact: Some(true) })
            .is_ok_and(|s| s.watching >= min_watching)
    });
}

fn expect_rpc_code<T: std::fmt::Debug>(res: Result<T, ClientError>, expected: &str) -> RpcError {
    match res {
        Err(ClientError::Rpc(rpc)) => {
            assert_eq!(
                rpc.code, expected,
                "expected RPC code {expected:?}, got {rpc:?}"
            );
            rpc
        }
        Err(other) => panic!("expected RPC error {expected:?}, got {other:?}"),
        Ok(val) => panic!("expected RPC error {expected:?}, unexpectedly succeeded with {val:?}"),
    }
}

fn sheets_for_path(client: &mut PersistentClient, path: &str) -> Vec<Value> {
    let log = client
        .log(&LogParams {
            path: Some(path.to_owned()),
            limit: Some(100),
            ..Default::default()
        })
        .expect("log query");
    log.entries
        .into_iter()
        .filter(|e| e["kind"] == json!("sheet"))
        .collect()
}

fn wait_for_sheet_matching<F>(
    client: &mut PersistentClient,
    path: &str,
    what: &str,
    mut pred: F,
) -> Value
where
    F: FnMut(&Value) -> bool,
{
    let mut found = None;
    wait_until(SETTLE, what, || {
        let sheets = sheets_for_path(client, path);
        if let Some(entry) = sheets.into_iter().find(|e| pred(e)) {
            found = Some(entry);
            true
        } else {
            false
        }
    });
    found.expect("matched sheet")
}

fn self_undo_sheet(
    client: &mut PersistentClient,
    sheet_lsn: u64,
    actor: &str,
) -> Result<sheaf_protocol::ToggleResult, ClientError> {
    client.undo(&ToggleParams {
        sheets: Some(vec![sheet_lsn]),
        caller_actor: Some(actor.to_owned()),
        enforce_agent_policy: Some(true),
        ..Default::default()
    })
}

#[cfg(unix)]
fn collect_events_until(
    sub: &mut Subscriber,
    timeout: Duration,
    mut done: impl FnMut(&[StreamEvent]) -> bool,
) -> Vec<StreamEvent> {
    let mut out = Vec::new();
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if done(&out) {
            break;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        match sub
            .next_event(Some(rem.min(Duration::from_millis(30))))
            .expect("read stream event")
        {
            Some(ev) => out.push(ev),
            None => continue,
        }
    }
    out
}

fn view_refresh(client: &mut PersistentClient, params: &ViewParams) -> ViewRefreshResult {
    client
        .call_method("view", params)
        .expect("view refresh RPC")
}

fn view_root_of(res: &ViewActionResult) -> PathBuf {
    PathBuf::from(
        res.view
            .as_ref()
            .and_then(|v| v["root"].as_str())
            .expect("view.root string"),
    )
}

#[cfg(unix)]
fn inode_of(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).expect("stat for inode").ino()
}

// ===========================================================================
// Pillar P6: Watcher Attribution (`reconcile_and_attribute`, `attribution_lease`)
// ===========================================================================

#[test]
fn p6_reconcile_and_attribute_and_leases_e2e() {
    // -----------------------------------------------------------------------
    // Part A: Default "window" trust policy + may_undo_actors = ["self"]
    // -----------------------------------------------------------------------
    let dir_win = init_sheaf_repo(
        &[
            ("base.txt", "base\n"),
            ("retro.txt", "retro-0\n"),
            ("alice.txt", "alice-0\n"),
            ("bob.txt", "bob-0\n"),
            ("mismatch.txt", "mismatch-0\n"),
            ("dirty.txt", "dirty-0\n"),
            ("leased_win.txt", "leased-0\n"),
        ],
        20,
        "[agents]\nmay_undo_actors = [\"self\"]\n",
    );
    let root_win = dir_win.path();
    let guard_win = DaemonGuard::spawn_watcher(root_win);
    let mut client = connect_daemon_ready(root_win);
    wait_watching(&mut client, 7);

    let initial_retro_lsn = sheets_for_path(&mut client, "retro.txt")[0]["lsn"]
        .as_u64()
        .unwrap();

    // 1. Tier 1 `reconcile_and_attribute` with matching BLAKE3 attributes cleanly,
    //    prevents duplicate sheet on subsequent `reconcile`, and enforces self-only undo.
    let alice_bytes = b"alice v1\n";
    fs::write(root_win.join("alice.txt"), alice_bytes).unwrap();
    let res_alice = client
        .reconcile_and_attribute(&ReconcileAndAttributeParams {
            session: Some("sess-alice".into()),
            ..ReconcileAndAttributeParams::new(
                "agent/alice",
                vec![ExpectedWrite::new("alice.txt", blake3_hex(alice_bytes))],
            )
        })
        .expect("reconcile_and_attribute alice");
    assert_eq!(res_alice.attributed_paths, vec!["alice.txt"]);
    assert_eq!(res_alice.attributed_sheets.len(), 1);
    assert!(res_alice.unmatched_paths.is_empty());
    assert_eq!(res_alice.extra.get("trust_policy"), Some(&json!("window")));
    let alice_sheet = res_alice.attributed_sheets[0];

    let dup_rec = client.reconcile().expect("reconcile after reconcile_and_attribute");
    assert!(
        dup_rec.committed_sheets.is_empty(),
        "sync_observed_path must prevent duplicate sheet capture: {:?}",
        dup_rec.committed_sheets
    );

    let bob_bytes = b"bob v1\n";
    fs::write(root_win.join("bob.txt"), bob_bytes).unwrap();
    let res_bob = client
        .reconcile_and_attribute(&ReconcileAndAttributeParams::new(
            "agent/bob",
            vec![ExpectedWrite::new("bob.txt", blake3_hex(bob_bytes))],
        ))
        .expect("reconcile_and_attribute bob");
    assert_eq!(res_bob.attributed_paths, vec!["bob.txt"]);
    let bob_sheet = res_bob.attributed_sheets[0];

    // Alice CANNOT undo Bob's sheet under may_undo_actors = ["self"], CAN undo her own.
    expect_rpc_code(
        self_undo_sheet(&mut client, bob_sheet, "agent/alice"),
        codes::FORBIDDEN,
    );
    let alice_undo = self_undo_sheet(&mut client, alice_sheet, "agent/alice")
        .expect("alice self-undo succeeds");
    assert!(alice_undo.as_commit().unwrap().txn.is_some());
    assert_eq!(fs::read_to_string(root_win.join("alice.txt")).unwrap(), "alice-0\n");

    // 2. Digest mismatch & foreign dirty buffer downgrade -> "unknown" / unmatched, refused undo.
    let mismatch_bytes = b"actual content\n";
    fs::write(root_win.join("mismatch.txt"), mismatch_bytes).unwrap();
    let res_mismatch = client
        .reconcile_and_attribute(&ReconcileAndAttributeParams::new(
            "agent/alice",
            vec![ExpectedWrite::new("mismatch.txt", blake3_hex(b"wrong content\n"))],
        ))
        .expect("mismatch returns unmatched result");
    assert!(res_mismatch.attributed_paths.is_empty());
    assert_eq!(res_mismatch.unmatched_paths, vec!["mismatch.txt"]);
    assert_eq!(
        res_mismatch.extra["unmatched_reasons"]["mismatch.txt"],
        json!("digest_mismatch")
    );
    let mismatch_sheets = sheets_for_path(&mut client, "mismatch.txt");
    assert_eq!(mismatch_sheets.len(), 2);
    let mismatch_sheet = mismatch_sheets[0].clone();
    assert_eq!(mismatch_sheet["actor"], json!("unknown"));
    expect_rpc_code(
        self_undo_sheet(
            &mut client,
            mismatch_sheet["lsn"].as_u64().unwrap(),
            "agent/alice",
        ),
        codes::FORBIDDEN,
    );

    // Foreign dirty editor buffer downgrades attribution even with matching BLAKE3 digest.
    client
        .register_session(&RegisterSessionParams::new("ed-foreign", "human/editor"))
        .expect("register editor session");
    let _: Value = client
        .call_method(
            "dirty_buffers",
            &DirtyBuffersParams::new("ed-foreign", vec!["dirty.txt".into()]),
        )
        .expect("report foreign dirty buffer");

    let dirty_bytes = b"written while foreign buffer dirty\n";
    fs::write(root_win.join("dirty.txt"), dirty_bytes).unwrap();
    let res_dirty = client
        .reconcile_and_attribute(&ReconcileAndAttributeParams {
            session: Some("sess-alice".into()),
            ..ReconcileAndAttributeParams::new(
                "agent/alice",
                vec![ExpectedWrite::new("dirty.txt", blake3_hex(dirty_bytes))],
            )
        })
        .expect("dirty buffer downgrade returns unmatched");
    assert!(res_dirty.attributed_paths.is_empty());
    assert_eq!(res_dirty.unmatched_paths, vec!["dirty.txt"]);
    assert_eq!(
        res_dirty.extra["unmatched_reasons"]["dirty.txt"],
        json!("foreign_dirty_buffer")
    );
    let dirty_sheets = sheets_for_path(&mut client, "dirty.txt");
    assert_eq!(dirty_sheets.len(), 2);
    let dirty_sheet = dirty_sheets[0].clone();
    assert_eq!(dirty_sheet["actor"], json!("unknown"));
    expect_rpc_code(
        self_undo_sheet(
            &mut client,
            dirty_sheet["lsn"].as_u64().unwrap(),
            "agent/alice",
        ),
        codes::FORBIDDEN,
    );
    let _: Value = client
        .call_method(
            "dirty_buffers",
            &DirtyBuffersParams::new("ed-foreign", Vec::new()),
        )
        .expect("clear dirty buffers");

    // 3. Retroactive annotation: write file, wait for watcher to capture as "unknown",
    //    then call `reconcile_and_attribute` with matching blake3 -> attributes existing Sheet
    //    without rewriting WAL or duplicating Sheets.
    let retro_bytes = b"retro-1\n";
    fs::write(root_win.join("retro.txt"), retro_bytes).unwrap();
    let unknown_retro = wait_for_sheet_matching(&mut client, "retro.txt", "watcher unknown capture", |s| {
        s["lsn"].as_u64().is_some_and(|id| id > initial_retro_lsn)
            && s["actor"] == json!("unknown")
    });
    let retro_sheet_lsn = unknown_retro["lsn"].as_u64().unwrap();
    let retro_count_before = sheets_for_path(&mut client, "retro.txt").len();

    let res_retro = client
        .reconcile_and_attribute(&ReconcileAndAttributeParams::new(
            "agent/alice",
            vec![ExpectedWrite::new("retro.txt", blake3_hex(retro_bytes))],
        ))
        .expect("retroactive reconcile_and_attribute");
    assert_eq!(res_retro.attributed_paths, vec!["retro.txt"]);
    assert_eq!(res_retro.attributed_sheets, vec![retro_sheet_lsn]);

    let retro_sheets_after = sheets_for_path(&mut client, "retro.txt");
    assert_eq!(
        retro_sheets_after.len(),
        retro_count_before,
        "retroactive annotation must not duplicate Sheets"
    );
    let retro_updated = retro_sheets_after
        .iter()
        .find(|s| s["lsn"] == json!(retro_sheet_lsn))
        .expect("retro sheet remains at same LSN");
    assert_eq!(retro_updated["actor"], json!("agent/alice"));

    // Alice can now undo the retroactively attributed Sheet under self-only policy.
    let retro_undo = self_undo_sheet(&mut client, retro_sheet_lsn, "agent/alice")
        .expect("alice can undo retroactively attributed sheet");
    assert!(retro_undo.as_commit().unwrap().txn.is_some());
    assert_eq!(fs::read_to_string(root_win.join("retro.txt")).unwrap(), "retro-0\n");

    // 4. Tier 2 `attribution_lease` begin/end under "window": edits auto-attribute to leased actor.
    let lease_begin: AttributionLeaseResult = client
        .attribution_lease(&AttributionLeaseParams {
            actor: Some("agent/leased".into()),
            session: Some("sess-leased".into()),
            ttl_s: Some(30),
            bind_connection: Some(true),
            ..AttributionLeaseParams::new("begin")
        })
        .expect("begin lease");
    assert!(lease_begin.active);
    assert!(lease_begin.trusted);
    let lease_id = lease_begin.lease_id.clone().expect("lease_id");

    fs::write(root_win.join("leased_win.txt"), "written under lease\n").unwrap();
    let leased_sheet = wait_for_sheet_matching(&mut client, "leased_win.txt", "leased watcher capture", |s| {
        s["actor"] == json!("agent/leased")
    });
    let leased_sheet_lsn = leased_sheet["lsn"].as_u64().unwrap();

    let lease_end = client
        .attribution_lease(&AttributionLeaseParams {
            lease_id: Some(lease_id),
            session: Some("sess-leased".into()),
            ..AttributionLeaseParams::new("end")
        })
        .expect("end lease");
    assert!(!lease_end.active);
    assert!(lease_end.trusted);
    assert_eq!(lease_end.effective_actor.as_deref(), Some("agent/leased"));
    assert!(lease_end.attributed_sheets.contains(&leased_sheet_lsn));

    let leased_undo = self_undo_sheet(&mut client, leased_sheet_lsn, "agent/leased")
        .expect("leased actor can undo leased sheet");
    assert!(leased_undo.as_commit().unwrap().txn.is_some());

    shutdown_daemon(client, guard_win);

    // Inspect WAL directly to confirm retroactive annotation preserved original Sheet record
    // and appended an Annotation rather than rewriting WAL.
    let reopened = Store::open(Arc::new(RealFs), root_win.to_path_buf()).expect("reopen store");
    let retro_raw_sheets: Vec<_> = reopened
        .records()
        .iter()
        .filter_map(|r| match &r.record {
            Record::Sheet(s) if s.id == retro_sheet_lsn => Some(s),
            _ => None,
        })
        .collect();
    assert_eq!(retro_raw_sheets.len(), 1);
    assert_eq!(
        reopened.timeline().actors().name(retro_raw_sheets[0].actor),
        Some("unknown")
    );
    assert_eq!(
        reopened
            .timeline()
            .actors()
            .name(reopened.timeline().sheet_effective_actor(retro_raw_sheets[0])),
        Some("agent/alice")
    );
    drop(reopened);

    // -----------------------------------------------------------------------
    // Part B: "digest_only" trust policy
    // -----------------------------------------------------------------------
    let dir_dig = init_sheaf_repo(
        &[("base.txt", "base\n")],
        20,
        "[agents]\nmay_undo_actors = [\"self\"]\ntrust_watcher_leases = \"digest_only\"\n",
    );
    let root_dig = dir_dig.path();
    let guard_dig = DaemonGuard::spawn_watcher(root_dig);
    let mut client_dig = connect_daemon_ready(root_dig);
    wait_watching(&mut client_dig, 1);

    // Time-window lease MUST NOT auto-attribute under "digest_only".
    let dig_begin = client_dig
        .attribution_lease(&AttributionLeaseParams {
            actor: Some("agent/digest".into()),
            session: Some("s-dig".into()),
            ttl_s: Some(30),
            ..AttributionLeaseParams::new("begin")
        })
        .expect("begin lease under digest_only");
    fs::write(root_dig.join("unverified.txt"), "window-only write\n").unwrap();
    let unverified_sheet =
        wait_for_sheet_matching(&mut client_dig, "unverified.txt", "digest_only unverified capture", |s| {
            s["kind"] == json!("sheet")
        });
    assert_eq!(unverified_sheet["actor"], json!("unknown"));

    let dig_end = client_dig
        .attribution_lease(&AttributionLeaseParams {
            lease_id: dig_begin.lease_id,
            session: Some("s-dig".into()),
            ..AttributionLeaseParams::new("end")
        })
        .expect("end lease under digest_only");
    assert!(!dig_end.trusted);
    assert_eq!(dig_end.effective_actor.as_deref(), Some("unknown"));
    assert_eq!(
        dig_end.downgrade_reason.as_deref(),
        Some("trust_policy_digest_only")
    );
    assert!(dig_end.attributed_sheets.is_empty());

    // Empty digest fails under "digest_only", while matching BLAKE3 digest succeeds.
    let no_digest_res = client_dig
        .reconcile_and_attribute(&ReconcileAndAttributeParams::new(
            "agent/digest",
            vec![ExpectedWrite::new("unverified.txt", "")],
        ))
        .expect("empty digest under digest_only");
    assert_eq!(no_digest_res.unmatched_paths, vec!["unverified.txt"]);
    assert_eq!(
        no_digest_res.extra["unmatched_reasons"]["unverified.txt"],
        json!("missing_digest")
    );

    let verified_bytes = b"digest verified write\n";
    fs::write(root_dig.join("verified.txt"), verified_bytes).unwrap();
    let verified_res = client_dig
        .reconcile_and_attribute(&ReconcileAndAttributeParams::new(
            "agent/digest",
            vec![ExpectedWrite::new("verified.txt", blake3_hex(verified_bytes))],
        ))
        .expect("matching digest under digest_only");
    assert_eq!(verified_res.attributed_paths, vec!["verified.txt"]);
    assert_eq!(
        sheets_for_path(&mut client_dig, "verified.txt")[0]["actor"],
        json!("agent/digest")
    );

    shutdown_daemon(client_dig, guard_dig);

    // -----------------------------------------------------------------------
    // Part C: "none" trust policy
    // -----------------------------------------------------------------------
    let dir_none = init_sheaf_repo(
        &[("base.txt", "base\n")],
        20,
        "[agents]\nmay_undo_actors = [\"self\"]\ntrust_watcher_leases = \"none\"\n",
    );
    let root_none = dir_none.path();
    let guard_none = DaemonGuard::spawn_watcher(root_none);
    let mut client_none = connect_daemon_ready(root_none);
    wait_watching(&mut client_none, 1);

    let none_begin = client_none
        .attribution_lease(&AttributionLeaseParams {
            actor: Some("agent/none".into()),
            session: Some("s-none".into()),
            ttl_s: Some(30),
            ..AttributionLeaseParams::new("begin")
        })
        .expect("begin lease under none");
    fs::write(root_none.join("none_lease.txt"), "untrusted\n").unwrap();
    let none_lease_sheet =
        wait_for_sheet_matching(&mut client_none, "none_lease.txt", "none watcher capture", |_| true);
    assert_eq!(none_lease_sheet["actor"], json!("unknown"));
    let none_end = client_none
        .attribution_lease(&AttributionLeaseParams {
            lease_id: none_begin.lease_id,
            session: Some("s-none".into()),
            ..AttributionLeaseParams::new("end")
        })
        .expect("end lease under none");
    assert!(!none_end.trusted);
    assert_eq!(none_end.downgrade_reason.as_deref(), Some("trust_policy_none"));
    assert!(none_end.attributed_sheets.is_empty());

    let none_bytes = b"even with digest\n";
    fs::write(root_none.join("none_digest.txt"), none_bytes).unwrap();
    let none_attr = client_none
        .reconcile_and_attribute(&ReconcileAndAttributeParams::new(
            "agent/none",
            vec![ExpectedWrite::new("none_digest.txt", blake3_hex(none_bytes))],
        ))
        .expect("reconcile_and_attribute under trust none");
    assert!(none_attr.attributed_paths.is_empty());
    assert_eq!(none_attr.unmatched_paths, vec!["none_digest.txt"]);
    assert_eq!(
        none_attr.extra["unmatched_reasons"]["none_digest.txt"],
        json!("trust_none")
    );
    assert_eq!(
        sheets_for_path(&mut client_none, "none_digest.txt")[0]["actor"],
        json!("unknown")
    );

    shutdown_daemon(client_none, guard_none);
}

// ===========================================================================
// Pillar P7: Branch-Backed Views & In-Place `view refresh`
// ===========================================================================

#[test]
fn p7_branch_view_spawn_and_refresh_e2e() {
    let dir = init_sheaf_repo(
        &[
            ("shared.txt", "shared-0\n"),
            ("untouched.txt", "untouched-0\n"),
            ("view_mod.txt", "vm-0\n"),
            ("collide.txt", "col-0\n"),
            ("reset_me.txt", "res-0\n"),
        ],
        20,
        "",
    );
    let root = dir.path();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 5);

    // 1. Create edits and snapshot branch `feat-x`.
    fs::write(root.join("shared.txt"), "shared-feat\n").unwrap();
    fs::write(root.join("extra_feat.txt"), "feat-only\n").unwrap();
    client.reconcile().expect("reconcile branch state");
    let br_create: Value = client
        .call_method(
            "branch",
            &BranchParams {
                name: Some("feat-x".into()),
                ..BranchParams::new("create")
            },
        )
        .expect("create branch feat-x");
    assert_eq!(br_create["branch"]["name"], json!("feat-x"));

    // 2. Advance `main` forward past `feat-x` across multiple distinct transactions
    //    so both `branch:feat-x` and `@~1` differ from live `main`.
    fs::write(root.join("shared.txt"), "shared-main-1\n").unwrap();
    fs::remove_file(root.join("extra_feat.txt")).unwrap();
    fs::write(root.join("main_new.txt"), "main-only\n").unwrap();
    client.reconcile().expect("reconcile main step 1");

    fs::write(root.join("step2.txt"), "step2\n").unwrap();
    client.reconcile().expect("reconcile main step 2");

    // 3. Spawn `v_branch` from `branch:feat-x` and delete `feat-x` right after:
    //    `v_branch` must preserve the exact `feat-x` tree despite `main` moving forward
    //    and `feat-x` being deleted.
    let v_branch_spawn = client
        .view(&ViewParams {
            name: Some("v_branch".into()),
            from: Some(json!("branch:feat-x")),
            no_git_worktree: Some(true),
            ..ViewParams::new("spawn")
        })
        .expect("spawn v_branch from branch:feat-x");
    let v_branch_root = view_root_of(&v_branch_spawn);
    assert_eq!(
        fs::read_to_string(v_branch_root.join("shared.txt")).unwrap(),
        "shared-feat\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("extra_feat.txt")).unwrap(),
        "feat-only\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("untouched.txt")).unwrap(),
        "untouched-0\n"
    );
    assert!(!v_branch_root.join("main_new.txt").exists());
    assert!(!v_branch_root.join("step2.txt").exists());

    let br_del: Value = client
        .call_method(
            "branch",
            &BranchParams {
                name: Some("feat-x".into()),
                ..BranchParams::new("delete")
            },
        )
        .expect("delete branch feat-x");
    assert_eq!(br_del["deleted"], json!(true));
    assert_eq!(
        fs::read_to_string(v_branch_root.join("extra_feat.txt")).unwrap(),
        "feat-only\n"
    );

    // Also test `--from @~1` (one transaction back, before `step2.txt`).
    let v_rel_spawn = client
        .view(&ViewParams {
            name: Some("v_rel".into()),
            from: Some(json!("@~1")),
            no_git_worktree: Some(true),
            ..ViewParams::new("spawn")
        })
        .expect("spawn v_rel from @~1");
    let v_rel_root = view_root_of(&v_rel_spawn);
    assert_eq!(
        fs::read_to_string(v_rel_root.join("main_new.txt")).unwrap(),
        "main-only\n"
    );
    assert!(!v_rel_root.join("step2.txt").exists());
    client
        .view(&ViewParams {
            name: Some("v_rel".into()),
            ..ViewParams::new("drop")
        })
        .expect("drop v_rel");

    // 4. Fast-forward `view refresh v_branch`: advance `main` on clean files while
    //    View keeps untouched files + its own disjoint edit, preserving directory/file inodes.
    #[cfg(unix)]
    let (dir_ino_before, git_ino_before, untouched_ino_before, view_mod_ino_before) = (
        inode_of(&v_branch_root),
        inode_of(&v_branch_root.join(".git")),
        inode_of(&v_branch_root.join("untouched.txt")),
        inode_of(&v_branch_root.join("view_mod.txt")),
    );

    fs::write(v_branch_root.join("view_mod.txt"), "vm-local\n").unwrap();
    fs::write(root.join("shared.txt"), "shared-main-2\n").unwrap();
    client.reconcile().expect("reconcile shared-main-2");

    let ff = view_refresh(
        &mut client,
        &ViewParams {
            name: Some("v_branch".into()),
            ..ViewParams::new("refresh")
        },
    );
    assert_eq!(ff.extra.get("aborted"), Some(&json!(false)));
    assert!(ff.refreshed_paths.contains(&"shared.txt".to_owned()));
    assert!(ff.refreshed_paths.contains(&"main_new.txt".to_owned()));
    assert!(ff.refreshed_paths.contains(&"step2.txt".to_owned()));
    assert_eq!(ff.removed_paths, vec!["extra_feat.txt"]);

    assert_eq!(
        fs::read_to_string(v_branch_root.join("shared.txt")).unwrap(),
        "shared-main-2\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("main_new.txt")).unwrap(),
        "main-only\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("step2.txt")).unwrap(),
        "step2\n"
    );
    assert!(!v_branch_root.join("extra_feat.txt").exists());
    assert_eq!(
        fs::read_to_string(v_branch_root.join("untouched.txt")).unwrap(),
        "untouched-0\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("view_mod.txt")).unwrap(),
        "vm-local\n"
    );

    #[cfg(unix)]
    {
        assert_eq!(inode_of(&v_branch_root), dir_ino_before);
        assert_eq!(inode_of(&v_branch_root.join(".git")), git_ino_before);
        assert_eq!(
            inode_of(&v_branch_root.join("untouched.txt")),
            untouched_ino_before
        );
        assert_eq!(
            inode_of(&v_branch_root.join("view_mod.txt")),
            view_mod_ino_before
        );
    }

    // View WAL was updated to match main on refreshed paths, leaving only `view_mod.txt` in diff.
    let v_diff = client
        .view(&ViewParams {
            name: Some("v_branch".into()),
            ..ViewParams::new("diff")
        })
        .expect("view diff after ff refresh");
    let diff_files = v_diff.extra["files"].as_array().unwrap();
    assert_eq!(diff_files.len(), 1);
    assert_eq!(diff_files[0]["path"], json!("view_mod.txt"));

    // 5. Collision refusal -> `--keep-diverged` -> `--reset-path`.
    fs::write(v_branch_root.join("collide.txt"), "col-view\n").unwrap();
    fs::write(v_branch_root.join("reset_me.txt"), "res-view\n").unwrap();
    fs::write(root.join("collide.txt"), "col-main\n").unwrap();
    fs::write(root.join("reset_me.txt"), "res-main\n").unwrap();
    fs::write(root.join("shared.txt"), "shared-main-3\n").unwrap();
    client.reconcile().expect("reconcile colliding main edits");

    let lsn_before_abort = client
        .status(&StatusParams { compact: Some(true) })
        .unwrap()
        .last_lsn;

    let aborted = view_refresh(
        &mut client,
        &ViewParams {
            name: Some("v_branch".into()),
            ..ViewParams::new("refresh")
        },
    );
    assert_eq!(aborted.extra.get("aborted"), Some(&json!(true)));
    let diverged = aborted.extra["diverged"].as_array().unwrap();
    assert!(diverged.iter().any(|p| p == "collide.txt"), "{diverged:?}");
    assert!(diverged.iter().any(|p| p == "reset_me.txt"), "{diverged:?}");
    assert_eq!(
        client
            .status(&StatusParams { compact: Some(true) })
            .unwrap()
            .last_lsn,
        lsn_before_abort,
        "aborted refresh must not mutate WAL"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("collide.txt")).unwrap(),
        "col-view\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("shared.txt")).unwrap(),
        "shared-main-2\n"
    );

    // `--keep-diverged`: advances clean `shared.txt` while keeping View's diverged files.
    let kept = view_refresh(
        &mut client,
        &ViewParams {
            name: Some("v_branch".into()),
            keep_diverged: Some(true),
            ..ViewParams::new("refresh")
        },
    );
    assert_eq!(kept.extra.get("aborted"), Some(&json!(false)));
    assert_eq!(kept.refreshed_paths, vec!["shared.txt"]);
    assert_eq!(kept.kept_diverged_paths, vec!["collide.txt", "reset_me.txt"]);
    assert_eq!(
        fs::read_to_string(v_branch_root.join("shared.txt")).unwrap(),
        "shared-main-3\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("collide.txt")).unwrap(),
        "col-view\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("reset_me.txt")).unwrap(),
        "res-view\n"
    );

    // `--reset-path`: resolve fresh divergence on `reset_me.txt` back to `main` while advancing `shared.txt`.
    fs::write(v_branch_root.join("reset_me.txt"), "res-view-2\n").unwrap();
    fs::write(root.join("reset_me.txt"), "res-main-2\n").unwrap();
    fs::write(root.join("shared.txt"), "shared-main-4\n").unwrap();
    client.reconcile().expect("reconcile second collision");

    let aborted_2 = view_refresh(
        &mut client,
        &ViewParams {
            name: Some("v_branch".into()),
            ..ViewParams::new("refresh")
        },
    );
    assert_eq!(aborted_2.extra.get("aborted"), Some(&json!(true)));
    assert_eq!(aborted_2.extra["diverged"], json!(["reset_me.txt"]));

    let reset = view_refresh(
        &mut client,
        &ViewParams {
            name: Some("v_branch".into()),
            reset_paths: Some(vec!["reset_me.txt".into()]),
            ..ViewParams::new("refresh")
        },
    );
    assert_eq!(reset.extra.get("aborted"), Some(&json!(false)));
    assert_eq!(reset.reset_paths, vec!["reset_me.txt"]);
    assert_eq!(reset.refreshed_paths, vec!["shared.txt"]);
    assert_eq!(
        fs::read_to_string(v_branch_root.join("reset_me.txt")).unwrap(),
        "res-main-2\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("shared.txt")).unwrap(),
        "shared-main-4\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("collide.txt")).unwrap(),
        "col-view\n"
    );
    assert_eq!(
        fs::read_to_string(v_branch_root.join("view_mod.txt")).unwrap(),
        "vm-local\n"
    );

    client
        .view(&ViewParams {
            name: Some("v_branch".into()),
            force: Some(true),
            ..ViewParams::new("drop")
        })
        .expect("drop v_branch");
    shutdown_daemon(client, guard);
}

// ===========================================================================
// Pillar P8: Chapter-to-Git Commits & Log Folding
// ===========================================================================

#[test]
fn p8_commit_chapters_and_log_folding_e2e() {
    // -----------------------------------------------------------------------
    // 1. Stacked commit, trailers, clean .git/index, WIP intact, log folding,
    //    and post-commit `undo --chapter ch1`.
    // -----------------------------------------------------------------------
    let dir_stack = init_git_sheaf_repo(
        &[("base.txt", "base\n"), ("a.txt", "a0\n"), ("b.txt", "b0\n")],
        20,
        "",
    );
    let root_stack = dir_stack.path();
    let guard_stack = DaemonGuard::spawn_watcher(root_stack);
    let mut client = connect_daemon_ready(root_stack);
    wait_watching(&mut client, 3);

    client
        .chapter(&ChapterParams {
            external_ref: Some("EXT-101".into()),
            ..ChapterParams::new("ch1")
        })
        .expect("stamp ch1");
    fs::write(root_stack.join("a.txt"), "a1\n").unwrap();
    client.reconcile().expect("reconcile ch1");

    client
        .chapter(&ChapterParams {
            external_ref: Some("EXT-102".into()),
            ..ChapterParams::new("ch2")
        })
        .expect("stamp ch2");
    fs::write(root_stack.join("b.txt"), "b1\n").unwrap();
    client.reconcile().expect("reconcile ch2");

    // Stamp `wip` chapter so `ch2` closes before unrelated live WIP on disk.
    client
        .chapter(&ChapterParams::new("wip"))
        .expect("stamp wip");
    fs::write(root_stack.join("wip.txt"), "dirty wip\n").unwrap();
    client.reconcile().expect("reconcile wip");

    let commit_res: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch1".into(), "ch2".into()]),
                ..Default::default()
            },
        )
        .expect("stacked chapter commit");
    assert_eq!(commit_res["committed"], json!(true));
    assert_eq!(commit_res["mode"], json!("stack"));
    let commits = commit_res["commits"].as_array().unwrap();
    assert_eq!(commits.len(), 2);
    let sha1 = commits[0]["sha"].as_str().unwrap();
    let sha2 = commits[1]["sha"].as_str().unwrap();
    assert_ne!(sha1, sha2);

    assert_eq!(
        git_stdout(root_stack, &["rev-list", "--count", "HEAD"]).trim(),
        "3"
    );
    let msg1 = git_stdout(root_stack, &["log", "-1", "--format=%B", sha1]);
    assert!(msg1.contains("Sheaf-Chapter: ch1"), "{msg1}");
    assert!(msg1.contains("Sheaf-External-Ref: EXT-101"), "{msg1}");
    let show1 = git_stdout(root_stack, &["show", "--stat", sha1]);
    assert!(show1.contains("a.txt") && !show1.contains("b.txt") && !show1.contains("wip.txt"));

    let msg2 = git_stdout(root_stack, &["log", "-1", "--format=%B", sha2]);
    assert!(msg2.contains("Sheaf-Chapter: ch2"), "{msg2}");
    assert!(msg2.contains("Sheaf-External-Ref: EXT-102"), "{msg2}");
    let show2 = git_stdout(root_stack, &["show", "--stat", sha2]);
    assert!(show2.contains("b.txt") && !show2.contains("wip.txt"));

    // Live WIP untouched, `.git/index` clean, `git status` shows only `wip.txt`.
    assert_eq!(
        fs::read_to_string(root_stack.join("wip.txt")).unwrap(),
        "dirty wip\n"
    );
    assert!(
        git_stdout(root_stack, &["diff", "--cached", "--name-only"])
            .trim()
            .is_empty()
    );
    assert_eq!(
        git_stdout(root_stack, &["status", "--porcelain"]).trim(),
        "?? wip.txt"
    );

    // Default `log` (`expand: None`) folds `ch1` and `ch2` under `CommitFrame`s.
    let folded = client
        .log(&LogParams {
            limit: Some(100),
            ..Default::default()
        })
        .expect("default folded log");
    let frame_entries: Vec<&Value> = folded
        .entries
        .iter()
        .filter(|e| e["kind"] == json!("commit_frame"))
        .collect();
    assert_eq!(frame_entries.len(), 2);
    assert!(frame_entries.iter().all(|f| f["folded"] == json!(true)));
    let folded_labels: Vec<&str> = frame_entries
        .iter()
        .flat_map(|f| f["collapsed_chapter_labels"].as_array().unwrap())
        .filter_map(Value::as_str)
        .collect();
    assert!(folded_labels.contains(&"ch1") && folded_labels.contains(&"ch2"));
    let top_chapters_folded: Vec<&str> = folded
        .entries
        .iter()
        .filter(|e| e["kind"] == json!("chapter"))
        .filter_map(|e| e["label"].as_str())
        .collect();
    assert!(!top_chapters_folded.contains(&"ch1"));
    assert!(!top_chapters_folded.contains(&"ch2"));
    assert!(top_chapters_folded.contains(&"wip"));

    // `log` with `expand: Some(true)` unfolds both Chapters.
    let expanded = client
        .log(&LogParams {
            limit: Some(100),
            expand: Some(true),
            ..Default::default()
        })
        .expect("expanded log");
    let top_chapters_expanded: Vec<&str> = expanded
        .entries
        .iter()
        .filter(|e| e["kind"] == json!("chapter"))
        .filter_map(|e| e["label"].as_str())
        .collect();
    assert!(top_chapters_expanded.contains(&"ch1"));
    assert!(top_chapters_expanded.contains(&"ch2"));
    assert!(top_chapters_expanded.contains(&"wip"));

    // Post-commit `undo --chapter ch1` succeeds because Chapter/Sheet history stays intact.
    let post_undo = client
        .undo(&ToggleParams {
            chapter: Some("ch1".into()),
            ..Default::default()
        })
        .expect("post-commit undo ch1");
    assert!(post_undo.as_commit().unwrap().txn.is_some());
    assert_eq!(fs::read_to_string(root_stack.join("a.txt")).unwrap(), "a0\n");

    shutdown_daemon(client, guard_stack);

    // -----------------------------------------------------------------------
    // 2. `--squash` creates 1 commit covering multiple Chapters
    // -----------------------------------------------------------------------
    let dir_squash = init_git_sheaf_repo(
        &[("base.txt", "base\n"), ("s1.txt", "0\n"), ("s2.txt", "0\n")],
        20,
        "",
    );
    let root_squash = dir_squash.path();
    let guard_squash = DaemonGuard::spawn_watcher(root_squash);
    let mut client_sq = connect_daemon_ready(root_squash);
    wait_watching(&mut client_sq, 3);

    client_sq.chapter(&ChapterParams::new("sq1")).unwrap();
    fs::write(root_squash.join("s1.txt"), "1\n").unwrap();
    client_sq.reconcile().unwrap();
    client_sq.chapter(&ChapterParams::new("sq2")).unwrap();
    fs::write(root_squash.join("s2.txt"), "2\n").unwrap();
    client_sq.reconcile().unwrap();

    let sq_res: Value = client_sq
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["sq1".into(), "sq2".into()]),
                mode: Some("squash".into()),
                ..Default::default()
            },
        )
        .expect("squash commit");
    assert_eq!(sq_res["mode"], json!("squash"));
    let sq_commits = sq_res["commits"].as_array().unwrap();
    assert_eq!(sq_commits.len(), 1);
    assert_eq!(
        git_stdout(root_squash, &["rev-list", "--count", "HEAD"]).trim(),
        "2"
    );
    let sq_sha = sq_commits[0]["sha"].as_str().unwrap();
    let sq_msg = git_stdout(root_squash, &["log", "-1", "--format=%B", sq_sha]);
    assert!(sq_msg.contains("Sheaf-Chapter: sq1") && sq_msg.contains("Sheaf-Chapter: sq2"));
    let sq_show = git_stdout(root_squash, &["show", "--stat", sq_sha]);
    assert!(sq_show.contains("s1.txt") && sq_show.contains("s2.txt"));

    shutdown_daemon(client_sq, guard_squash);

    // -----------------------------------------------------------------------
    // 3. Counterfactual cherry-pick (`commit --chapter ch2` skipping `ch1`)
    // -----------------------------------------------------------------------
    let dir_cherry = init_git_sheaf_repo(&[("base.txt", "base\n")], 20, "");
    let root_cherry = dir_cherry.path();
    let guard_cherry = DaemonGuard::spawn_watcher(root_cherry);
    let mut client_ch = connect_daemon_ready(root_cherry);
    wait_watching(&mut client_ch, 1);

    client_ch.chapter(&ChapterParams::new("ch1")).unwrap();
    fs::write(root_cherry.join("only_ch1.txt"), "from ch1\n").unwrap();
    client_ch.reconcile().unwrap();
    client_ch.chapter(&ChapterParams::new("ch2")).unwrap();
    fs::write(root_cherry.join("only_ch2.txt"), "from ch2\n").unwrap();
    client_ch.reconcile().unwrap();

    let cherry_res: Value = client_ch
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch2".into()]),
                ..Default::default()
            },
        )
        .expect("counterfactual cherry-pick ch2");
    let cherry_sha = cherry_res["sha"].as_str().unwrap();
    let tree_names = git_stdout(root_cherry, &["ls-tree", "-r", "--name-only", cherry_sha]);
    assert!(tree_names.contains("base.txt"));
    assert!(tree_names.contains("only_ch2.txt"));
    assert!(!tree_names.contains("only_ch1.txt"));
    assert_eq!(
        fs::read_to_string(root_cherry.join("only_ch1.txt")).unwrap(),
        "from ch1\n"
    );

    shutdown_daemon(client_ch, guard_cherry);

    // -----------------------------------------------------------------------
    // 4. Hazard rejection when `ch2` depends on uncommitted lines from `ch1`
    // -----------------------------------------------------------------------
    let dir_haz = init_git_sheaf_repo(&[("doc.txt", "header\nfooter\n")], 20, "");
    let root_haz = dir_haz.path();
    let guard_haz = DaemonGuard::spawn_watcher(root_haz);
    let mut client_haz = connect_daemon_ready(root_haz);
    wait_watching(&mut client_haz, 1);

    client_haz.chapter(&ChapterParams::new("ch1")).unwrap();
    fs::write(root_haz.join("doc.txt"), "header\ninserted by ch1\nfooter\n").unwrap();
    client_haz.reconcile().unwrap();
    client_haz.chapter(&ChapterParams::new("ch2")).unwrap();
    fs::write(
        root_haz.join("doc.txt"),
        "header\ninserted by ch1 edited by ch2\nfooter\n",
    )
    .unwrap();
    client_haz.reconcile().unwrap();

    let head_haz_before = git_stdout(root_haz, &["rev-parse", "HEAD"]);
    let haz_err = expect_rpc_code(
        client_haz.call_method::<_, Value>(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch2".into()]),
                ..Default::default()
            },
        ),
        codes::REJECTED,
    );
    assert!(haz_err.message.contains("hazard"), "{haz_err:?}");
    assert_eq!(git_stdout(root_haz, &["rev-parse", "HEAD"]), head_haz_before);

    shutdown_daemon(client_haz, guard_haz);

    // -----------------------------------------------------------------------
    // 5. Scratch `[verify].command` failure blocks commit without moving HEAD
    // -----------------------------------------------------------------------
    let verify_cmd = if cfg!(windows) {
        "cmd /C if not exist v2.txt exit 1"
    } else {
        "test -f v2.txt"
    };
    let dir_ver = init_git_sheaf_repo(
        &[("base.txt", "base\n")],
        20,
        &format!("[verify]\ncommand = \"{verify_cmd}\"\ntimeout_s = 15\n"),
    );
    let root_ver = dir_ver.path();
    let guard_ver = DaemonGuard::spawn_watcher(root_ver);
    let mut client_ver = connect_daemon_ready(root_ver);
    wait_watching(&mut client_ver, 1);

    client_ver.chapter(&ChapterParams::new("ch_v1")).unwrap();
    fs::write(root_ver.join("v1.txt"), "v1\n").unwrap();
    client_ver.reconcile().unwrap();
    client_ver.chapter(&ChapterParams::new("ch_v2")).unwrap();
    fs::write(root_ver.join("v2.txt"), "v2\n").unwrap();
    client_ver.reconcile().unwrap();

    // Committing `ch_v1` alone materializes a scratch tree WITHOUT `v2.txt` (even though
    // `v2.txt` exists in the live worktree), so scratch verify fails and HEAD stays put.
    let head_ver_before = git_stdout(root_ver, &["rev-parse", "HEAD"]);
    let ver_err = expect_rpc_code(
        client_ver.call_method::<_, Value>(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_v1".into()]),
                ..Default::default()
            },
        ),
        codes::REJECTED,
    );
    assert!(ver_err.message.contains("verify hook"), "{ver_err:?}");
    assert_eq!(git_stdout(root_ver, &["rev-parse", "HEAD"]), head_ver_before);

    shutdown_daemon(client_ver, guard_ver);
}

#[test]
fn wave2_gitignored_chapter_commit_grouped_plans_chapter_list_and_slash_filters() {
    use sheaf_protocol::dto::{CommitChapterGroup, LogParams};

    let repo = init_git_sheaf_repo(
        &[
            (".gitignore", "local.secret.toml\n"),
            ("src/a.rs", "pub fn a() -> i32 { 0 }\n"),
            ("local.secret.toml", "token = \"local-only\"\n"),
        ],
        20,
        "",
    );
    let root = repo.path();
    // Force Sheaf to track the gitignored file in its baseline (mirroring #36).
    fs::write(root.join(".sheaf").join("ignore"), "!local.secret.toml\n").unwrap();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 3);

    // Stamp 4 granular chapters, editing both tracked files and the gitignored local file.
    client.chapter(&ChapterParams::new("g1")).unwrap();
    fs::write(root.join("src/a.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
    fs::write(root.join("local.secret.toml"), "token = \"local-v2\"\n").unwrap();
    client.reconcile().unwrap();

    client.chapter(&ChapterParams::new("g2")).unwrap();
    fs::write(root.join("src/b.rs"), "pub fn b() -> i32 { 2 }\n").unwrap();
    client.reconcile().unwrap();

    client.chapter(&ChapterParams::new("g3")).unwrap();
    fs::write(root.join("src/c.rs"), "pub fn c() -> i32 { 3 }\n").unwrap();
    client.reconcile().unwrap();

    client.chapter(&ChapterParams::new("g4")).unwrap();
    fs::write(root.join("src/d.rs"), "pub fn d() -> i32 { 4 }\n").unwrap();
    client.reconcile().unwrap();

    // #41: lightweight chapter listing + log `kinds` filter.
    let sheaf_protocol::ChapterResult::List { chapters, total, truncated, .. } =
        client.chapter(&ChapterParams::list()).expect("chapter list")
    else { panic!("expected a chapter listing") };
    assert_eq!(chapters.len(), 4);
    assert_eq!(total, 4);
    assert!(!truncated);
    assert_eq!(chapters[0].label, "g4");
    let log_ch = client
        .log(&LogParams {
            kinds: Some(vec!["chapter".into()]),
            ..Default::default()
        })
        .expect("log kinds=chapter");
    assert_eq!(log_ch.entries.len(), 4);
    assert!(log_ch.entries.iter().all(|e| e["kind"] == "chapter"));

    // #46: trailing slash on directory prefix filters works across diff, grep, and log.
    let diff_slash: Value = client
        .call_method("diff", &json!({ "from": 0, "to": "@", "path": "src/" }))
        .expect("diff trailing slash");
    assert!(diff_slash["files"].as_array().unwrap().len() >= 4);
    let grep_slash: Value = client
        .call_method("grep", &json!({ "pattern": "pub fn a", "path": "./src/" }))
        .expect("grep trailing slash");
    assert_eq!(grep_slash["count"], 1);
    let log_slash = client
        .log(&LogParams {
            path: Some("src/".into()),
            kinds: Some(vec!["sheet".into()]),
            ..Default::default()
        })
        .expect("log trailing slash");
    assert!(!log_slash.entries.is_empty());

    // #36 & #33: grouped commit succeeds despite gitignored local file in baseline,
    // produces 2 commits with per-group messages, and never commits local.secret.toml.
    let grouped_res: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapter_groups: Some(vec![
                    CommitChapterGroup {
                        chapters: vec!["g1".into(), "g2".into()],
                        message: Some("feat: group one".into()),
                    },
                    CommitChapterGroup {
                        chapters: vec!["g3".into(), "g4".into()],
                        message: Some("feat: group two".into()),
                    },
                ]),
                ..Default::default()
            },
        )
        .expect("grouped commit succeeds with gitignored baseline file");
    assert_eq!(grouped_res["committed"], json!(true));
    let commits = grouped_res["commits"].as_array().unwrap();
    assert_eq!(commits.len(), 2);
    assert!(commits[0]["message"].as_str().unwrap().contains("feat: group one"));
    assert!(commits[1]["message"].as_str().unwrap().contains("feat: group two"));
    let committed_tree = git_stdout(root, &["ls-tree", "-r", "--name-only", "HEAD"]);
    assert!(
        !committed_tree.contains("local.secret.toml"),
        "gitignored file leaked into Git commit: {committed_tree}"
    );
    assert!(committed_tree.contains("src/a.rs"));
    assert!(committed_tree.contains("src/d.rs"));

    // #33: follow-up sequential chapter --squash advances CommitFrame cleanly.
    client.chapter(&ChapterParams::new("g5")).unwrap();
    fs::write(root.join("src/e.rs"), "pub fn e() -> i32 { 5 }\n").unwrap();
    client.reconcile().unwrap();
    let uncommitted: Value = client
        .call_method(
            "chapter",
            &ChapterParams {
                action: Some("list".into()),
                uncommitted_only: Some(true),
                ..Default::default()
            },
        )
        .expect("uncommitted chapter list");
    assert_eq!(uncommitted["chapters"].as_array().unwrap().len(), 1);
    assert_eq!(uncommitted["chapters"][0]["label"], "g5");

    let seq_res: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["g5".into()]),
                mode: Some("squash".into()),
                ..Default::default()
            },
        )
        .expect("sequential chapter squash after grouped commit");
    assert_eq!(seq_res["committed"], json!(true));

    shutdown_daemon(client, guard);
}

#[test]
fn wave5_chapter_commit_uses_committed_ignore_rules_not_live_worktree() {
    // -------------------------------------------------------------------
    // Direction 1: an UNSELECTED Chapter removes the ignore rule. The
    // selected Chapter's commit must evaluate the COMMITTED `.gitignore`
    // (still carrying the rule), not the live worktree's edited one.
    // -------------------------------------------------------------------
    let repo = init_git_sheaf_repo(
        &[(".gitignore", "x.txt\n"), ("base.txt", "base\n")],
        20,
        "",
    );
    let root = repo.path();
    fs::write(root.join(".sheaf").join("ignore"), "!x.txt\n").unwrap();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 2);

    // Unselected later: rewrites `.gitignore`, dropping the `x.txt` rule.
    client.chapter(&ChapterParams::new("ch_rule")).unwrap();
    fs::write(root.join(".gitignore"), "# no rules\n").unwrap();
    client.reconcile().unwrap();

    // Selected: creates the ignored file (captured via `.sheaf/ignore`) plus
    // a tracked edit so the commit is not empty.
    client.chapter(&ChapterParams::new("ch_env")).unwrap();
    fs::write(root.join("x.txt"), "secret\n").unwrap();
    fs::write(root.join("base.txt"), "base-v2\n").unwrap();
    client.reconcile().unwrap();

    let res: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_env".into()]),
                ..Default::default()
            },
        )
        .expect("commit ch_env with the committed ignore rule");
    assert_eq!(res["committed"], json!(true));
    let sha1 = res["sha"].as_str().unwrap();
    let tree1 = git_stdout(root, &["ls-tree", "-r", "--name-only", sha1]);
    assert!(!tree1.contains("x.txt"), "ignored file force-staged: {tree1}");
    // The commit carries the selected (old) `.gitignore` content even though
    // the live worktree's file no longer has the rule.
    assert_eq!(git_stdout(root, &["show", &format!("{sha1}:.gitignore")]), "x.txt\n");
    assert_eq!(git_stdout(root, &["show", &format!("{sha1}:base.txt")]), "base-v2\n");

    // Committing the rule removal now stages the previously ignored file.
    let res2: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_rule".into()]),
                ..Default::default()
            },
        )
        .expect("commit ch_rule stages the un-ignored file");
    let sha2 = res2["sha"].as_str().unwrap();
    let tree2 = git_stdout(root, &["ls-tree", "-r", "--name-only", sha2]);
    assert!(tree2.contains("x.txt"), "un-ignored file not staged: {tree2}");
    assert_eq!(git_stdout(root, &["show", &format!("{sha2}:x.txt")]), "secret\n");
    assert_eq!(
        git_stdout(root, &["show", &format!("{sha2}:.gitignore")]),
        "# no rules\n"
    );

    shutdown_daemon(client, guard);

    // -------------------------------------------------------------------
    // Direction 2: an UNSELECTED Chapter adds an ignore rule. The selected
    // Chapter's commit must NOT silently drop the new file: the COMMITTED
    // `.gitignore` (without the rule) decides.
    // -------------------------------------------------------------------
    let repo2 = init_git_sheaf_repo(&[(".gitignore", ""), ("base.txt", "base\n")], 20, "");
    let root2 = repo2.path();
    fs::write(root2.join(".sheaf").join("ignore"), "!y.txt\n").unwrap();
    let guard2 = DaemonGuard::spawn_watcher(root2);
    let mut client2 = connect_daemon_ready(root2);
    wait_watching(&mut client2, 2);

    // Unselected later: adds a `y.txt` ignore rule.
    client2.chapter(&ChapterParams::new("ch_add")).unwrap();
    fs::write(root2.join(".gitignore"), "y.txt\n").unwrap();
    client2.reconcile().unwrap();

    // Selected: creates the file plus a tracked edit.
    client2.chapter(&ChapterParams::new("ch_make")).unwrap();
    fs::write(root2.join("y.txt"), "data\n").unwrap();
    fs::write(root2.join("base.txt"), "base-v2\n").unwrap();
    client2.reconcile().unwrap();

    let res3: Value = client2
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_make".into()]),
                ..Default::default()
            },
        )
        .expect("commit ch_make keeps the file the committed rules allow");
    let sha3 = res3["sha"].as_str().unwrap();
    let tree3 = git_stdout(root2, &["ls-tree", "-r", "--name-only", sha3]);
    assert!(
        tree3.contains("y.txt"),
        "file silently dropped via live-worktree ignore rules: {tree3}"
    );
    assert_eq!(git_stdout(root2, &["show", &format!("{sha3}:.gitignore")]), "");
    assert_eq!(git_stdout(root2, &["show", &format!("{sha3}:y.txt")]), "data\n");

    shutdown_daemon(client2, guard2);
}

#[cfg(unix)]
#[test]
fn wave5_chapter_commit_preserves_literal_backslash_paths() {
    let repo = init_git_sheaf_repo(
        &[(".gitignore", "dir?name\n"), ("base.txt", "base\n")],
        20,
        "",
    );
    let root = repo.path();
    fs::write(root.join(".sheaf").join("ignore"), "!dir?name\n").unwrap();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 2);

    client.chapter(&ChapterParams::new("ch_bs")).unwrap();
    // `dir\name` is a single POSIX filename containing a literal backslash;
    // `dir/name` is the nested file. Git's rule matches only the first.
    fs::write(root.join("dir\\name"), "ignored\n").unwrap();
    fs::create_dir_all(root.join("dir")).unwrap();
    fs::write(root.join("dir").join("name"), "kept\n").unwrap();
    client.reconcile().unwrap();

    let res: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_bs".into()]),
                ..Default::default()
            },
        )
        .expect("commit ch_bs");
    let sha = res["sha"].as_str().unwrap();
    let tree = git_stdout(root, &["ls-tree", "-r", "--name-only", sha]);
    assert!(tree.contains("dir/name"), "nested file dropped: {tree}");
    assert!(
        !tree.contains("dir\\name"),
        "ignored literal-backslash file staged: {tree}"
    );
    assert_eq!(git_stdout(root, &["show", &format!("{sha}:dir/name")]), "kept\n");

    shutdown_daemon(client, guard);
}

#[test]
fn wave5_chapter_commit_verify_hook_sees_gitignored_projection() {
    let verify_cmd = if cfg!(windows) {
        "cmd /C if not exist generated.inc exit 1"
    } else {
        "test -f generated.inc"
    };
    let repo = init_git_sheaf_repo(
        &[(".gitignore", "generated.inc\n"), ("base.txt", "base\n")],
        20,
        &format!("[verify]\ncommand = \"{verify_cmd}\"\ntimeout_s = 15\n"),
    );
    let root = repo.path();
    fs::write(root.join(".sheaf").join("ignore"), "!generated.inc\n").unwrap();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 2);

    // The chapter creates a gitignored generated file plus a tracked file.
    client.chapter(&ChapterParams::new("ch_gen")).unwrap();
    fs::write(root.join("generated.inc"), "auto\n").unwrap();
    fs::write(root.join("required.txt"), "required\n").unwrap();
    client.reconcile().unwrap();

    // The scratch verify hook materializes the Git projection WITHOUT the
    // ignored file, so a hook requiring it must fail and block the commit.
    let head_before = git_stdout(root, &["rev-parse", "HEAD"]);
    let err = expect_rpc_code(
        client.call_method::<_, Value>(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_gen".into()]),
                ..Default::default()
            },
        ),
        codes::REJECTED,
    );
    assert!(err.message.contains("verify hook"), "{err:?}");
    assert_eq!(git_stdout(root, &["rev-parse", "HEAD"]), head_before);

    // Removing the ignore rule (and selecting the creating chapter) puts the
    // file into the synthesized tree; the hook now sees it and the commit lands.
    client.chapter(&ChapterParams::new("ch_open")).unwrap();
    fs::write(root.join(".gitignore"), "# no ignores\n").unwrap();
    client.reconcile().unwrap();

    let res: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_gen".into(), "ch_open".into()]),
                mode: Some("squash".into()),
                ..Default::default()
            },
        )
        .expect("commit after ignore-rule removal includes the file");
    let sha = res["sha"].as_str().unwrap();
    let tree = git_stdout(root, &["ls-tree", "-r", "--name-only", sha]);
    assert!(tree.contains("generated.inc"), "un-ignored file missing: {tree}");
    assert!(tree.contains("required.txt"));
    assert_eq!(
        git_stdout(root, &["show", &format!("{sha}:.gitignore")]),
        "# no ignores\n"
    );

    shutdown_daemon(client, guard);
}

#[test]
fn wave5_chapter_commit_group_edit_undo_redo_replays_net_masks() {
    use sheaf_protocol::dto::CommitChapterGroup;

    let repo = init_git_sheaf_repo(&[("a.txt", "a0\n"), ("base.txt", "b\n")], 20, "");
    let root = repo.path();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 2);

    // ch_edit: edit; ch_undo: undo it; ch_redo: redo it — the group then
    // spans the same Sheet on its on- and off-sides.
    client.chapter(&ChapterParams::new("ch_edit")).unwrap();
    fs::write(root.join("a.txt"), "a1\n").unwrap();
    client.reconcile().unwrap();
    let sheet_lsn = sheets_for_path(&mut client, "a.txt")[0]["lsn"]
        .as_u64()
        .unwrap();

    client.chapter(&ChapterParams::new("ch_undo")).unwrap();
    client
        .undo(&ToggleParams {
            sheets: Some(vec![sheet_lsn]),
            ..Default::default()
        })
        .expect("undo the edit");
    assert_eq!(fs::read_to_string(root.join("a.txt")).unwrap(), "a0\n");

    client.chapter(&ChapterParams::new("ch_redo")).unwrap();
    client
        .redo(&ToggleParams {
            sheets: Some(vec![sheet_lsn]),
            ..Default::default()
        })
        .expect("redo the edit");
    assert_eq!(fs::read_to_string(root.join("a.txt")).unwrap(), "a1\n");

    // Independent follow-up chapter.
    client.chapter(&ChapterParams::new("ch_next")).unwrap();
    fs::write(root.join("b.txt"), "b1\n").unwrap();
    client.reconcile().unwrap();

    // One grouped commit covering edit + undo + redo must persist the NET
    // mask transition (edit on), and the synthesized tree keeps the edit.
    let res: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapter_groups: Some(vec![CommitChapterGroup {
                    chapters: vec!["ch_edit".into(), "ch_undo".into(), "ch_redo".into()],
                    message: Some("feat: edit undo redo".into()),
                }]),
                ..Default::default()
            },
        )
        .expect("grouped edit/undo/redo commit");
    assert_eq!(res["committed"], json!(true));
    let sha1 = res["commits"][0]["sha"].as_str().unwrap();
    assert_eq!(git_stdout(root, &["show", &format!("{sha1}:a.txt")]), "a1\n");

    // The next independent commit must not fail HEAD drift verification
    // against a stale replayed mask.
    let res2: Value = client
        .call_method(
            "commit",
            &CommitParams {
                chapters: Some(vec!["ch_next".into()]),
                ..Default::default()
            },
        )
        .expect("follow-up commit after edit/undo/redo group");
    let sha2 = res2["sha"].as_str().unwrap();
    let tree2 = git_stdout(root, &["ls-tree", "-r", "--name-only", sha2]);
    assert!(tree2.contains("b.txt"));
    assert_eq!(git_stdout(root, &["show", &format!("{sha2}:a.txt")]), "a1\n");

    shutdown_daemon(client, guard);
}

#[test]
fn wave5_chapter_commit_group_message_conflicts_with_external_message_source() {
    use sheaf_protocol::dto::CommitChapterGroup;

    let repo = init_git_sheaf_repo(&[("base.txt", "base\n")], 20, "");
    let root = repo.path();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 1);

    client.chapter(&ChapterParams::new("ch_msg")).unwrap();
    fs::write(root.join("base.txt"), "base-v2\n").unwrap();
    client.reconcile().unwrap();

    let head_before = git_stdout(root, &["rev-parse", "HEAD"]);
    let groups = vec![CommitChapterGroup {
        chapters: vec!["ch_msg".into()],
        message: Some("feat: grouped message".into()),
    }];

    // The dry-run preview must refuse too — previously it previewed the group
    // message while the actual commit silently used `-C HEAD`'s message.
    let dry_err = expect_rpc_code(
        client.call_method::<_, Value>(
            "commit",
            &CommitParams {
                chapter_groups: Some(groups.clone()),
                git_args: Some(vec!["-C".into(), "HEAD".into()]),
                dry_run: Some(true),
                ..Default::default()
            },
        ),
        codes::INVALID_PARAMS,
    );
    assert!(dry_err.message.contains("per-group"), "{dry_err:?}");

    let err = expect_rpc_code(
        client.call_method::<_, Value>(
            "commit",
            &CommitParams {
                chapter_groups: Some(groups),
                git_args: Some(vec!["-C".into(), "HEAD".into()]),
                ..Default::default()
            },
        ),
        codes::INVALID_PARAMS,
    );
    assert!(err.message.contains("per-group"), "{err:?}");
    assert_eq!(git_stdout(root, &["rev-parse", "HEAD"]), head_before);

    shutdown_daemon(client, guard);
}

// ===========================================================================
// Pillar P9: Multiplexed `sheafd hub`, Streaming `subscribe`, & `undo_batch`
// ===========================================================================

#[cfg(unix)]
#[test]
fn p9_hub_subscribe_and_undo_batch_e2e() {
    let repo_a = init_sheaf_repo(
        &[("a.txt", "a0\n")],
        20,
        "[agents]\nmay_undo_actors = [\"self\"]\n",
    );
    let repo_b = init_sheaf_repo(
        &[("b.txt", "b0\n")],
        20,
        "[agents]\nmay_undo_actors = [\"self\"]\n",
    );
    let sock_dir = TempDir::new().unwrap();
    let hub_sock = sock_dir.path().join("hub-v2.sock");

    let canon_a = repo_a.path().canonicalize().unwrap().display().to_string();
    let canon_b = repo_b.path().canonicalize().unwrap().display().to_string();

    // Start `sheafd hub` with `--idle-unload-s 1` and initial `--root repo_a`, then enroll `repo_b`.
    let hub_guard = DaemonGuard::spawn_hub(&hub_sock, &[repo_a.path()], 1);
    let mut hub_client = connect_hub_ready(&hub_sock);

    let enrolled_b: Value = hub_client
        .call_method("hub_enroll", &HubEnrollParams::new(&canon_b))
        .expect("hub_enroll repo_b");
    assert_eq!(enrolled_b["enrolled"], json!(true));
    assert_eq!(enrolled_b["state"], json!("loaded"));

    // 1. `hub_status` reports both roots "loaded".
    let st0: Value = hub_client
        .call_method("hub_status", &HubStatusParams::default())
        .expect("hub_status");
    let roots0 = st0["roots"].as_array().unwrap();
    assert_eq!(roots0.len(), 2);
    assert!(roots0.iter().all(|r| r["state"] == json!("loaded")));

    // 2. Both compatibility endpoints answer RPCs directly, and `"up"` is refused with UNSUPPORTED
    //    on both compat sockets and central hub socket.
    let mut compat_a = connect_daemon_ready(repo_a.path());
    let mut compat_b = connect_daemon_ready(repo_b.path());
    assert!(
        compat_a
            .status(&StatusParams { compact: Some(true) })
            .unwrap()
            .watching
            >= 1
    );
    assert!(
        compat_b
            .status(&StatusParams { compact: Some(true) })
            .unwrap()
            .watching
            >= 1
    );
    expect_rpc_code(
        compat_a.call_method::<_, Value>("up", &EmptyParams {}),
        codes::UNSUPPORTED,
    );
    expect_rpc_code(
        compat_b.call_method::<_, Value>("up", &EmptyParams {}),
        codes::UNSUPPORTED,
    );
    expect_rpc_code(
        hub_client.call_method::<_, Value>("up", &json!({ "root": canon_a })),
        codes::UNSUPPORTED,
    );
    drop(compat_a);
    drop(compat_b);

    // 3. Wait for `idle_unload_s = 1`: `hub_status` reports "armed" without reloading.
    let mut armed_lsn_a = 0u64;
    wait_until(Duration::from_secs(6), "idle unload to armed", || {
        let st: Value = hub_client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        let roots = st["roots"].as_array().unwrap();
        let all_armed = roots.len() == 2 && roots.iter().all(|r| r["state"] == json!("armed"));
        if all_armed {
            armed_lsn_a = roots
                .iter()
                .find(|r| r["root"] == json!(canon_a))
                .unwrap()["last_lsn"]
                .as_u64()
                .unwrap();
        }
        all_armed
    });
    let st_still_armed: Value = hub_client
        .call_method("hub_status", &HubStatusParams::default())
        .unwrap();
    assert!(
        st_still_armed["roots"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r["state"] == json!("armed")),
        "hub_status must not reload armed stores"
    );

    // Write a new file in `repo_a` while "armed": inotify triggers transparent reload & capture.
    fs::write(repo_a.path().join("armed_new.txt"), "captured while armed\n").unwrap();
    wait_until(SETTLE, "inotify reload and capture on armed repo_a", || {
        let st: Value = hub_client
            .call_method("hub_status", &HubStatusParams::default())
            .unwrap();
        let roots = st["roots"].as_array().unwrap();
        let slot_a = roots.iter().find(|r| r["root"] == json!(canon_a)).unwrap();
        let slot_b = roots.iter().find(|r| r["root"] == json!(canon_b)).unwrap();
        slot_a["state"] == json!("loaded")
            && slot_a["last_lsn"].as_u64().unwrap() > armed_lsn_a
            && slot_b["state"] == json!("armed")
    });
    let armed_diff: Value = hub_client
        .call_method("diff", &json!({ "root": canon_a, "path": "armed_new.txt" }))
        .expect("diff armed_new.txt");
    assert_eq!(
        armed_diff["files"][0]["after"]["text"],
        json!("captured while armed\n")
    );

    // 4. Streaming `subscribe` filtered to `[repo_a]`, plus >70-event burst -> 64-cap + "lagged".
    let (_sub_ack, mut sub_a) = PersistentClient::connect_path(&hub_sock)
        .unwrap()
        .subscribe(&SubscribeParams {
            roots: Some(vec![canon_a.clone()]),
            events: None,
            since_lsn: None,
        })
        .expect("subscribe repo_a");

    let _: Value = hub_client
        .call_method("chapter", &json!({ "root": canon_a, "label": "sub-a" }))
        .unwrap();
    let _: Value = hub_client
        .call_method("chapter", &json!({ "root": canon_b, "label": "sub-b" }))
        .unwrap();
    fs::write(repo_a.path().join("sub_a.txt"), "stream-a\n").unwrap();
    fs::write(repo_b.path().join("sub_b.txt"), "stream-b\n").unwrap();
    let _: Value = hub_client
        .call_method("reconcile", &json!({ "root": canon_a }))
        .unwrap();
    let _: Value = hub_client
        .call_method("reconcile", &json!({ "root": canon_b }))
        .unwrap();

    let evs_a = collect_events_until(&mut sub_a, Duration::from_secs(4), |evs| {
        evs.iter().any(|e| e.event == "chapter_open")
            && evs.iter().any(|e| e.event == "sheet")
            && evs.iter().any(|e| e.event == "reconcile")
    });
    assert!(!evs_a.is_empty());
    assert!(
        evs_a.iter().all(|e| e.root.as_deref() == Some(canon_a.as_str())),
        "filtered subscriber received foreign events: {evs_a:?}"
    );
    // Drain briefly to ensure no delayed repo_b events arrive.
    assert_eq!(
        sub_a.next_event(Some(Duration::from_millis(80))).unwrap(),
        None
    );
    drop(sub_a);

    // Burst >70 events on a paused subscriber via a long-settle enrolled repo: all 75 sheet
    // commits happen inside one `reconcile` dispatch, testing the 64-event cap + "lagged".
    let repo_burst = init_sheaf_repo(&[], 60_000, "");
    let canon_burst = repo_burst.path().canonicalize().unwrap().display().to_string();
    let _: Value = hub_client
        .call_method("hub_enroll", &HubEnrollParams::new(&canon_burst))
        .expect("enroll repo_burst");

    let (_burst_ack, mut sub_burst) = PersistentClient::connect_path(&hub_sock)
        .unwrap()
        .subscribe(&SubscribeParams {
            roots: Some(vec![canon_burst.clone()]),
            events: Some(vec!["sheet".into()]),
            since_lsn: None,
        })
        .expect("subscribe repo_burst");

    for idx in 0..75usize {
        fs::write(
            repo_burst.path().join(format!("burst_{idx:02}.txt")),
            format!("payload-{idx}\n"),
        )
        .unwrap();
    }
    let burst_rec: sheaf_protocol::dto::ReconcileResult = hub_client
        .call_method("reconcile", &json!({ "root": canon_burst }))
        .expect("reconcile burst");
    assert_eq!(burst_rec.committed_sheets.len(), 75);

    let mut burst_evs = Vec::new();
    for _ in 0..64 {
        let ev = sub_burst
            .next_event(Some(Duration::from_secs(3)))
            .expect("read burst event")
            .expect("expected burst frame");
        burst_evs.push(ev);
    }
    assert_eq!(burst_evs.len(), 64);
    assert!(burst_evs[..63].iter().all(|e| e.event == "sheet"));
    let lagged = &burst_evs[63];
    assert_eq!(lagged.event, "lagged");
    assert_eq!(lagged.dropped, Some(75 - 63));
    assert_eq!(
        sub_burst.next_event(Some(Duration::from_millis(80))).unwrap(),
        None
    );
    drop(sub_burst);

    let _: Value = hub_client
        .call_method("hub_detach", &HubDetachParams::new(&canon_burst))
        .expect("detach repo_burst");

    // 5. Atomic `undo_batch`:
    //    Case 1 (atomic abort): `repo_a` valid, `repo_b` fails auth / invalid ref -> `repo_a` untouched.
    //    Case 2 (both valid): both commit undo cleanly in one `undo_batch` call.
    let _: Value = hub_client
        .call_method("chapter", &json!({ "root": canon_a, "label": "batch-a" }))
        .unwrap();
    let a_new = b"a-batch-new\n";
    fs::write(repo_a.path().join("a.txt"), a_new).unwrap();
    let _: ReconcileAndAttributeResult = hub_client
        .call_method(
            "reconcile_and_attribute",
            &json!({
                "root": canon_a,
                "actor": "agent/alpha",
                "expected_writes": [{ "path": "a.txt", "blake3": blake3_hex(a_new) }],
            }),
        )
        .unwrap();

    let _: Value = hub_client
        .call_method("chapter", &json!({ "root": canon_b, "label": "batch-b" }))
        .unwrap();
    let b_new = b"b-batch-new\n";
    fs::write(repo_b.path().join("b.txt"), b_new).unwrap();
    let _: ReconcileAndAttributeResult = hub_client
        .call_method(
            "reconcile_and_attribute",
            &json!({
                "root": canon_b,
                "actor": "agent/beta",
                "expected_writes": [{ "path": "b.txt", "blake3": blake3_hex(b_new) }],
            }),
        )
        .unwrap();

    let st_a_before: StatusCompactResult = hub_client
        .call_method("status", &json!({ "root": canon_a, "compact": true }))
        .unwrap();

    let op_a_valid = UndoBatchOperation {
        chapter: Some("batch-a".into()),
        caller_actor: Some("agent/alpha".into()),
        enforce_agent_policy: Some(true),
        ..UndoBatchOperation::new(&canon_a)
    };
    let op_b_forbidden = UndoBatchOperation {
        chapter: Some("batch-b".into()),
        caller_actor: Some("agent/alpha".into()),
        enforce_agent_policy: Some(true),
        ..UndoBatchOperation::new(&canon_b)
    };
    expect_rpc_code(
        hub_client.undo_batch(&UndoBatchParams::new(vec![
            op_a_valid.clone(),
            op_b_forbidden,
        ])),
        codes::FORBIDDEN,
    );
    assert_eq!(fs::read(repo_a.path().join("a.txt")).unwrap(), a_new);
    let st_a_after_forbid: StatusCompactResult = hub_client
        .call_method("status", &json!({ "root": canon_a, "compact": true }))
        .unwrap();
    assert_eq!(st_a_after_forbid.last_lsn, st_a_before.last_lsn);

    let op_b_invalid = UndoBatchOperation {
        chapter: Some("missing-chapter".into()),
        ..UndoBatchOperation::new(&canon_b)
    };
    expect_rpc_code(
        hub_client.undo_batch(&UndoBatchParams::new(vec![
            op_a_valid.clone(),
            op_b_invalid,
        ])),
        codes::INVALID_PARAMS,
    );
    assert_eq!(fs::read(repo_a.path().join("a.txt")).unwrap(), a_new);
    let st_a_after_invalid: StatusCompactResult = hub_client
        .call_method("status", &json!({ "root": canon_a, "compact": true }))
        .unwrap();
    assert_eq!(st_a_after_invalid.last_lsn, st_a_before.last_lsn);

    let op_b_valid = UndoBatchOperation {
        chapter: Some("batch-b".into()),
        caller_actor: Some("agent/beta".into()),
        enforce_agent_policy: Some(true),
        ..UndoBatchOperation::new(&canon_b)
    };
    let batch_ok: UndoBatchResult = hub_client
        .undo_batch(&UndoBatchParams::new(vec![op_a_valid, op_b_valid]))
        .expect("atomic undo_batch commit succeeds");
    assert!(!batch_ok.dry_run);
    assert_eq!(batch_ok.results.len(), 2);
    assert_eq!(fs::read_to_string(repo_a.path().join("a.txt")).unwrap(), "a0\n");
    assert_eq!(fs::read_to_string(repo_b.path().join("b.txt")).unwrap(), "b0\n");

    // 6. Clean `hub_detach` and hub shutdown remove all sockets cleanly.
    let det_a: Value = hub_client
        .call_method("hub_detach", &HubDetachParams::new(&canon_a))
        .expect("hub_detach repo_a");
    assert_eq!(det_a["detached"], json!(true));
    assert!(!sheaf_protocol::socket_path(repo_a.path()).exists());
    assert!(sheaf_protocol::probe_endpoint_absent(repo_a.path()));

    shutdown_daemon(hub_client, hub_guard);
    assert!(!hub_sock.exists());
    assert!(!sheaf_protocol::socket_path(repo_b.path()).exists());
    assert!(sheaf_protocol::probe_endpoint_absent(repo_b.path()));
}

#[test]
fn wave4_worker_leases_and_dirty_health_subscribe_events() {
    let repo = init_git_sheaf_repo(&[("a.txt", "a0\n")], 20, "");
    let root = repo.path();
    let guard = DaemonGuard::spawn_watcher(root);
    let mut client = connect_daemon_ready(root);
    wait_watching(&mut client, 1);

    // Subscribe WITH since_lsn > 0 to prove lsn: None bypasses since_lsn filtering.
    let st_before = client.status(&StatusParams::default()).unwrap();
    let sub_client = connect_daemon_ready(root);
    let (_resp, mut sub) = sub_client
        .subscribe(&SubscribeParams {
            events: Some(vec![
                "dirty_buffer_changed".into(),
                "store_health_changed".into(),
            ]),
            since_lsn: Some(st_before.last_lsn.max(1)),
            ..Default::default()
        })
        .expect("subscribe dirty+health");

    // dirty_buffers triggers dirty_buffer_changed with lsn: None.
    let _: Value = client
        .call_method(
            "dirty_buffers",
            &DirtyBuffersParams::new("ed-1", vec!["a.txt".into()]),
        )
        .expect("dirty_buffers");
    let ev1 = sub
        .next_event(Some(Duration::from_secs(3)))
        .expect("read dirty event")
        .expect("dirty_buffer_changed event received");
    assert_eq!(ev1.event, "dirty_buffer_changed", "{ev1:?}");
    assert_eq!(ev1.lsn, None, "{ev1:?}");
    assert_eq!(ev1.data["kind"], json!("dirty_buffers"));

    // draft put/clear also emit dirty_buffer_changed with lsn: None.
    let _: Value = client
        .call_method(
            "draft",
            &json!({ "action": "put", "session": "ed-1", "path": "a.txt", "text": "unsaved\n" }),
        )
        .expect("draft put");
    let ev2 = sub
        .next_event(Some(Duration::from_secs(3)))
        .expect("read draft put event")
        .expect("draft put event");
    assert_eq!(ev2.event, "dirty_buffer_changed");
    assert_eq!(ev2.lsn, None);
    assert_eq!(ev2.data["kind"], json!("draft_put"));

    let _: Value = client
        .call_method(
            "draft",
            &json!({ "action": "clear", "session": "ed-1", "path": "a.txt" }),
        )
        .expect("draft clear");
    let ev3 = sub
        .next_event(Some(Duration::from_secs(3)))
        .expect("read draft clear event")
        .expect("draft clear event");
    assert_eq!(ev3.event, "dirty_buffer_changed");
    assert_eq!(ev3.lsn, None);
    assert_eq!(ev3.data["kind"], json!("draft_clear"));

    // Clear dirty buffer so orphan inspection only evaluates worker lease.
    let _: Value = client
        .call_method("dirty_buffers", &DirtyBuffersParams::new("ed-1", vec![]))
        .expect("clear dirty_buffers");

    // Worker lease lifecycle: attach (pid: None, TTL 1s, bind_connection: true) -> renew -> disconnect-grace expire -> detach.
    let sp: Value = client
        .call_method(
            "view",
            &json!({
                "action": "spawn",
                "name": "wl-v",
                "policy": "temporary",
                "owner_pid": 999999,
                "no_git_worktree": true,
            }),
        )
        .expect("spawn temporary view");
    assert_eq!(sp["view"]["name"], json!("wl-v"));

    let mut worker_conn = connect_daemon_ready(root);
    let att: Value = worker_conn
        .call_method(
            "view",
            &json!({
                "action": "attach_worker",
                "name": "wl-v",
                "worker_id": "w1",
                "lease_id": "wl-1",
                "lease_ttl_s": 2,
                "disconnect_grace_s": 0,
                "bind_connection": true,
            }),
        )
        .expect("attach_worker with lease");
    assert_eq!(att["lease_id"], json!("wl-1"), "{att}");
    let workers = att["view"]["delegated_workers"].as_array().unwrap();
    assert_eq!(workers[0]["worker_id"], json!("w1"));
    assert_eq!(workers[0]["lease"]["lease_id"], json!("wl-1"));
    assert_eq!(workers[0]["lease"]["expired"], json!(false));

    // Active worker lease protects view from orphan reaping even when worker pid is None.
    let orphans_active: Value = client
        .call_method("view", &json!({ "action": "orphans" }))
        .expect("orphans active worker lease");
    let entry_active = orphans_active["blocked"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == "wl-v")
        .expect("wl-v in orphans.blocked");
    assert_eq!(entry_active["active_workers_count"], json!(1), "{entry_active}");
    assert!(
        entry_active["block_reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("active_delegated_workers")),
        "{entry_active}"
    );
    assert!(
        !entry_active["block_reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("worker_liveness_unknown")),
        "{entry_active}"
    );

    // Renew worker lease explicitly.
    let ren: Value = worker_conn
        .call_method(
            "view",
            &json!({
                "action": "renew_lease",
                "name": "wl-v",
                "worker_id": "w1",
                "lease_id": "wl-1",
                "lease_ttl_s": 5,
            }),
        )
        .expect("renew worker lease");
    assert_eq!(ren["worker_id"], json!("w1"));
    assert_eq!(ren["lease"]["ttl_s"], json!(5));

    // Dropping the bound connection with disconnect_grace_s=0 expires the worker lease immediately
    // without triggering `worker_liveness_unknown`.
    drop(worker_conn);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let orphans_after: Value = client
            .call_method("view", &json!({ "action": "orphans" }))
            .unwrap();
        let entry_opt = orphans_after["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == "wl-v")
            .or_else(|| {
                orphans_after["blocked"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|v| v["name"] == "wl-v")
            })
            .cloned();
        let entry = entry_opt.expect("wl-v present in orphans candidates or blocked");
        if entry["active_workers_count"] == json!(0) {
            assert_eq!(entry["safe_to_reap"], json!(cfg!(target_os = "linux")), "{entry}");
            assert_eq!(
                entry["delegated_workers"][0]["lease"]["expired"],
                json!(true),
                "{entry}"
            );
            assert!(
                !entry["block_reasons"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("worker_liveness_unknown")),
                "{entry}"
            );
            break;
        }
        assert!(Instant::now() < deadline, "worker lease did not expire: {entry}");
        thread::sleep(Duration::from_millis(25));
    }

    // Re-attach lease and detach_worker removes it cleanly.
    let _: Value = client
        .call_method(
            "view",
            &json!({
                "action": "renew_lease",
                "name": "wl-v",
                "worker_id": "w1",
                "lease_ttl_s": 30,
            }),
        )
        .expect("re-attach worker lease");
    let det: Value = client
        .call_method(
            "view",
            &json!({ "action": "detach_worker", "name": "wl-v", "worker_id": "w1" }),
        )
        .expect("detach_worker");
    assert_eq!(det["view"]["delegated_workers"][0]["active"], json!(false));
    assert!(det["view"]["delegated_workers"][0].get("lease").is_none());

    drop(sub);
    shutdown_daemon(client, guard);
}
