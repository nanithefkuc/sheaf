//! Local daemon process control: spawn a staged sibling `sheafd`, wait for a
//! deterministic protocol handshake, shut it down, or report its status.
//!
//! The CLI never writes to the store itself; `daemon start` exists so a
//! dogfood user can bring the daemon up without hand-picking a binary. The
//! spawned daemon keeps `stderr` inherited (its tracing output stays visible
//! to whoever started it) and runs in its own process group.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::json;
use sheaf_protocol::{PROTOCOL_VERSION, Request, call, endpoint_display};

use crate::error::CliError;
use crate::report;

const DEFAULT_READY_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_INTERVAL: Duration = Duration::from_millis(150);
const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(25);
const TRANSIENT_START_RETRY_TIMEOUT: Duration = Duration::from_secs(2);
const TRANSIENT_START_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub fn start(
    root: &Path,
    sheafd: Option<&Path>,
    timeout: Option<Duration>,
    json_mode: bool,
) -> Result<(), CliError> {
    // Refuse to spawn a second daemon: an existing responder is authoritative.
    // A responder answering with a protocol error, or the wrong version,
    // fails fast with its exact diagnosis; transient connection resets from a
    // daemon mid-shutdown settle within TRANSIENT_START_RETRY_TIMEOUT.
    let transient_deadline = Instant::now() + TRANSIENT_START_RETRY_TIMEOUT;
    loop {
        match handshake(root) {
            Ok(()) => {
                return Err(CliError::new(
                    "already_running",
                    format!(
                        "a sheafd daemon is already answering at {}",
                        endpoint_display(root).display()
                    ),
                ));
            }
            Err(err) if crate::protocol::is_daemon_absent_code(&err.code) => break,
            Err(err)
                if err.code == "daemon_connection" && Instant::now() < transient_deadline =>
            {
                std::thread::sleep(TRANSIENT_START_POLL_INTERVAL);
            }
            Err(err) => return Err(err),
        }
    }

    let sheafd_path = match sheafd {
        Some(path) => path.to_path_buf(),
        None => sibling_sheafd()?,
    };
    if !sheafd_path.is_file() {
        return Err(CliError::new(
            "sheafd_missing",
            format!(
                "staged sheafd binary not found at {}; stage sheafd next to this sheaf binary or pass --sheafd",
                sheafd_path.display()
            ),
        ));
    }

    let timeout = timeout.unwrap_or(DEFAULT_READY_TIMEOUT);
    let mut child = spawn_sheafd(&sheafd_path, root)?;
    tracing::debug!(pid = child.id(), backend = "watcher", "sheafd_spawned");

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return Err(CliError::new(
                    "daemon_not_ready",
                    format!(
                        "sheafd exited before becoming ready ({status}); its stderr went to this terminal"
                    ),
                ));
            }
            Ok(None) => {}
            Err(err) => return Err(CliError::new("io", format!("cannot poll sheafd: {err}"))),
        }
        match handshake(root) {
            Ok(()) => {
                #[cfg(unix)]
                let ready_report = json!({
                    "ready": true,
                    "pid": child.id(),
                    "root": root.display().to_string(),
                    "socket": endpoint_display(root).display().to_string(),
                });
                #[cfg(windows)]
                let ready_report = json!({
                    "ready": true,
                    "pid": child.id(),
                    "root": root.display().to_string(),
                    "endpoint": endpoint_display(root).display().to_string(),
                });
                report::print_result("daemon_start", &ready_report, json_mode)?;
                return Ok(());
            }
            Err(err) => {
                if !crate::protocol::is_connection_code(&err.code) {
                    // The endpoint answered — or something else is listening.
                    // Surface its exact diagnosis instead of blessing it as
                    // readiness; a version-correct error is not readiness.
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(err);
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(CliError::new(
                        "daemon_not_ready",
                        format!(
                            "sheafd (pid {}) did not answer the control protocol within {}s; killed it (see .sheaf/run/sheafd.log)",
                            child.id(),
                            timeout.as_secs()
                        ),
                    ));
                }
                std::thread::sleep(POLL_INTERVAL);
            }
        }
    }
}

pub fn stop(root: &Path, json_mode: bool) -> Result<(), CliError> {
    let result = crate::protocol::Client::new(root.to_path_buf()).call("shutdown", json!({}))?;
    let deadline = Instant::now() + STOP_WAIT_TIMEOUT;
    while !sheaf_protocol::probe_endpoint_absent(root) && Instant::now() < deadline {
        std::thread::sleep(STOP_POLL_INTERVAL);
    }
    report::print_result("shutdown", &result, json_mode)
}

pub fn status(root: &Path, json_mode: bool) -> Result<(), CliError> {
    let result = crate::protocol::Client::new(root.to_path_buf()).call("status", json!({}))?;
    report::print_result("status", &result, json_mode)
}

/// Maximum size of `.sheaf/run/sheafd.log` before rotating to `sheafd.log.1`
/// on daemon start (keeps total daemon logs bounded at ~10 MiB).
const MAX_DAEMON_LOG_BYTES: u64 = 5 * 1024 * 1024;

fn rotate_daemon_log_if_large(log_path: &Path) {
    if let Ok(meta) = std::fs::metadata(log_path) {
        if meta.len() >= MAX_DAEMON_LOG_BYTES {
            let rotated = log_path.with_extension("log.1");
            let _ = std::fs::rename(log_path, &rotated);
        }
    }
}

/// Spawn `sheafd run --root ROOT --backend watcher`, detached into its own
/// process group. Its output goes to `.sheaf/run/sheafd.log`, never to the
/// CLI's stdio: an inherited pipe would stay open for the daemon's lifetime
/// and block any caller reading the CLI's output to EOF.
fn spawn_sheafd(sheafd: &Path, root: &Path) -> Result<Child, CliError> {
    let run_dir = root.join(".sheaf").join("run");
    let log_path = run_dir.join("sheafd.log");
    let log_err = |err: std::io::Error| {
        CliError::new("io", format!("daemon log {}: {err}", log_path.display()))
    };
    std::fs::create_dir_all(&run_dir).map_err(log_err)?;
    rotate_daemon_log_if_large(&log_path);
    let mut log_opts = std::fs::OpenOptions::new();
    log_opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        log_opts.mode(0o600);
    }
    let log = log_opts.open(&log_path).map_err(log_err)?;
    let log_stderr = log.try_clone().map_err(log_err)?;
    let mut cmd = Command::new(sheafd);
    cmd.arg("run")
        .arg("--root")
        .arg(root)
        .arg("--backend")
        .arg("watcher")
        .stdin(Stdio::null())
        .stdout(log)
        .stderr(log_stderr);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // Detach from console CTRL events and suppress creating a console window.
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW);
    }
    cmd.spawn().map_err(|err| {
            CliError::new(
                "io",
                format!("failed to spawn {}: {err}", sheafd.display()),
            )
        })
}

/// Deterministic readiness: one full protocol round trip. Any well-formed
/// v2 response proves the daemon is up and speaking; store-level errors in
/// the response are the daemon's business and surface through `status`.
fn handshake(root: &Path) -> Result<(), CliError> {
    let request = Request {
        version: PROTOCOL_VERSION,
        id: 1,
        method: "status".to_owned(),
        params: json!({}),
    };
    match call(root, &request) {
        Ok(response) if response.version == PROTOCOL_VERSION => match response.error {
            None => Ok(()),
            // A version-correct response carrying an error is the daemon's
            // answer, not readiness: never bless it as successful status.
            Some(err) => Err(CliError::from_rpc(err)),
        },
        Ok(response) => Err(CliError::new(
            "protocol_version",
            format!(
                "control endpoint at {} answered protocol v{}, expected v{}",
                endpoint_display(root).display(),
                response.version,
                PROTOCOL_VERSION
            ),
        )),
        Err(err) => Err(crate::protocol::diagnose(root, &err)),
    }
}

/// The `sheafd` staged next to this `sheaf` executable.
#[cfg(unix)]
const SHEAFD_BIN: &str = "sheafd";
#[cfg(windows)]
const SHEAFD_BIN: &str = "sheafd.exe";

fn sibling_sheafd() -> Result<PathBuf, CliError> {
    let exe = std::env::current_exe()
        .map_err(|e| CliError::new("io", format!("cannot locate this binary: {e}")))?;
    let dir = exe
        .parent()
        .ok_or_else(|| CliError::new("io", "cannot locate binary directory"))?;
    Ok(dir.join(SHEAFD_BIN))
}