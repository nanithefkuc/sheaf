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

use serde_json::{Value, json};
use sheaf_protocol::dto::{EmptyParams, HubDetachParams, HubEnrollParams, HubStatusParams};
use sheaf_protocol::{
    PROTOCOL_VERSION, PersistentClient, Request, call, endpoint_display, hub_socket_path,
};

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
    force: bool,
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

    let sheafd_path = resolve_sheafd_path(sheafd)?;
    let seccomp_status = sheaf_protocol::current_seccomp_status();
    let seccomp_warning = check_seccomp_launch(seccomp_status, force)?;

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
                        "sheafd exited before becoming ready ({status}); see .sheaf/run/sheafd.log"
                    ),
                ));
            }
            Ok(None) => {}
            Err(err) => return Err(CliError::new("io", format!("cannot poll sheafd: {err}"))),
        }
        match handshake(root) {
            Ok(()) => {
                #[cfg(unix)]
                let mut ready_report = json!({
                    "ready": true,
                    "pid": child.id(),
                    "root": root.display().to_string(),
                    "socket": endpoint_display(root).display().to_string(),
                });
                #[cfg(windows)]
                let mut ready_report = json!({
                    "ready": true,
                    "pid": child.id(),
                    "root": root.display().to_string(),
                    "endpoint": endpoint_display(root).display().to_string(),
                });
                attach_seccomp_fields(&mut ready_report, seccomp_status, seccomp_warning.as_deref());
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

const HUB_ABSENT_HINT: &str =
    "hint: start the hub with `sheaf daemon hub start` (or run `sheafd hub` yourself)";
const HUB_LOG_HINT: &str = "inspect sheafd-hub.log next to the hub socket";

pub fn hub_start(
    socket: Option<&Path>,
    roots: &[PathBuf],
    idle_unload_s: u64,
    sheafd: Option<&Path>,
    timeout: Option<Duration>,
    force: bool,
    json_mode: bool,
) -> Result<(), CliError> {
    let sock = resolve_hub_socket(socket);

    let transient_deadline = Instant::now() + TRANSIENT_START_RETRY_TIMEOUT;
    let status_params = serde_json::to_value(HubStatusParams {})
        .map_err(|e| CliError::new("internal", format!("serialize hub_status params: {e}")))?;
    loop {
        match hub_call(&sock, "hub_status", status_params.clone()) {
            Ok(_) => {
                return Err(CliError::new(
                    "already_running",
                    format!("a sheafd hub is already answering at {}", sock.display()),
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

    let sheafd_path = resolve_sheafd_path(sheafd)?;
    let seccomp_status = sheaf_protocol::current_seccomp_status();
    let seccomp_warning = check_seccomp_launch(seccomp_status, force)?;
    let timeout = timeout.unwrap_or(DEFAULT_READY_TIMEOUT);
    let (mut child, log_path) = spawn_sheafd_hub(&sheafd_path, &sock, roots, idle_unload_s)?;
    tracing::debug!(pid = child.id(), socket = %sock.display(), "sheafd_hub_spawned");

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                return Err(CliError::new(
                    "daemon_not_ready",
                    format!(
                        "sheafd hub exited before becoming ready ({status}); inspect {}",
                        log_path.display()
                    ),
                ));
            }
            Ok(None) => {}
            Err(err) => return Err(CliError::new("io", format!("cannot poll sheafd hub: {err}"))),
        }
        match hub_call(&sock, "hub_status", status_params.clone()) {
            Ok(status_val) => {
                let mut ready_report = json!({
                    "ready": true,
                    "pid": child.id(),
                    "socket": sock.display().to_string(),
                    "idle_unload_s": idle_unload_s,
                    "roots": status_val.get("roots").cloned().unwrap_or_else(|| json!([])),
                });
                attach_seccomp_fields(&mut ready_report, seccomp_status, seccomp_warning.as_deref());
                report::print_result("daemon_hub_start", &ready_report, json_mode)?;
                return Ok(());
            }
            Err(err) => {
                if !crate::protocol::is_connection_code(&err.code) {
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
                            "sheafd hub (pid {}) did not answer `hub_status` within {}ms; killed it (see {})",
                            child.id(),
                            timeout.as_millis(),
                            log_path.display()
                        ),
                    ));
                }
                std::thread::sleep(POLL_INTERVAL);
            }
        }
    }
}

pub fn hub_stop(socket: Option<&Path>, json_mode: bool) -> Result<(), CliError> {
    let sock = resolve_hub_socket(socket);
    let params = serde_json::to_value(EmptyParams {})
        .map_err(|e| CliError::new("internal", format!("serialize shutdown params: {e}")))?;
    let result = hub_call(&sock, "shutdown", params)?;
    let deadline = Instant::now() + STOP_WAIT_TIMEOUT;
    while !probe_hub_absent(&sock) && Instant::now() < deadline {
        std::thread::sleep(STOP_POLL_INTERVAL);
    }
    report::print_result("shutdown", &result, json_mode)
}

pub fn hub_status(socket: Option<&Path>, json_mode: bool) -> Result<(), CliError> {
    let sock = resolve_hub_socket(socket);
    let params = serde_json::to_value(HubStatusParams {})
        .map_err(|e| CliError::new("internal", format!("serialize hub_status params: {e}")))?;
    let result = hub_call(&sock, "hub_status", params)?;
    report::print_result("hub_status", &result, json_mode)
}

pub fn hub_enroll(socket: Option<&Path>, root: &Path, json_mode: bool) -> Result<(), CliError> {
    let sock = resolve_hub_socket(socket);
    let params = serde_json::to_value(HubEnrollParams::new(root.display().to_string()))
        .map_err(|e| CliError::new("internal", format!("serialize hub_enroll params: {e}")))?;
    let result = hub_call(&sock, "hub_enroll", params)?;
    report::print_result("hub_enroll", &result, json_mode)
}

pub fn hub_detach(socket: Option<&Path>, root: &Path, json_mode: bool) -> Result<(), CliError> {
    let sock = resolve_hub_socket(socket);
    let params = serde_json::to_value(HubDetachParams::new(root.display().to_string()))
        .map_err(|e| CliError::new("internal", format!("serialize hub_detach params: {e}")))?;
    let result = hub_call(&sock, "hub_detach", params)?;
    report::print_result("hub_detach", &result, json_mode)
}

fn check_seccomp_launch(
    status: Option<sheaf_protocol::SeccompStatus>,
    force: bool,
) -> Result<Option<String>, CliError> {
    let env_allow = std::env::var("SHEAF_ALLOW_SECCOMP_DAEMON").as_deref() == Ok("1");
    match sheaf_protocol::evaluate_seccomp_daemon_launch(status, force, env_allow) {
        sheaf_protocol::SeccompLaunchPolicy::Allow => Ok(None),
        sheaf_protocol::SeccompLaunchPolicy::Warn(msg) => {
            tracing::warn!("{msg}");
            Ok(Some(msg))
        }
        sheaf_protocol::SeccompLaunchPolicy::Refuse(msg) => {
            Err(CliError::new("seccomp_sandbox", msg))
        }
    }
}

fn attach_seccomp_fields(
    report: &mut Value,
    status: Option<sheaf_protocol::SeccompStatus>,
    warning: Option<&str>,
) {
    if let Some(msg) = warning {
        if let Some(s) = status {
            report["seccomp_mode"] = json!(s.mode);
            report["no_new_privs"] = json!(s.no_new_privs);
        }
        report["seccomp_warning"] = json!(msg);
    }
}

fn resolve_hub_socket(socket: Option<&Path>) -> PathBuf {
    socket.map(Path::to_path_buf).unwrap_or_else(hub_socket_path)
}

fn hub_call(sock: &Path, method: &str, params: Value) -> Result<Value, CliError> {
    let mut client = PersistentClient::connect_path(sock).map_err(|err| {
        crate::protocol::diagnose_endpoint(sock, &err, HUB_ABSENT_HINT, HUB_LOG_HINT)
    })?;
    client.call_method::<Value, Value>(method, &params).map_err(|err| {
        crate::protocol::client_error_to_cli(sock, err, HUB_ABSENT_HINT, HUB_LOG_HINT)
    })
}

fn probe_hub_absent(sock: &Path) -> bool {
    if !sock.exists() {
        return true;
    }
    #[cfg(unix)]
    {
        match std::os::unix::net::UnixStream::connect(sock) {
            Ok(_) => false,
            Err(err) => matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ),
        }
    }
    #[cfg(windows)]
    {
        match PersistentClient::connect_path(sock) {
            Ok(_) => false,
            Err(err) => matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ),
        }
    }
}

fn resolve_sheafd_path(sheafd: Option<&Path>) -> Result<PathBuf, CliError> {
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
    Ok(sheafd_path)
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

fn open_detached_log_pair(log_dir: &Path, log_name: &str) -> Result<(PathBuf, std::fs::File, std::fs::File), CliError> {
    let log_path = log_dir.join(log_name);
    let log_err = |err: std::io::Error| {
        CliError::new("io", format!("daemon log {}: {err}", log_path.display()))
    };
    if !log_dir.exists() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(log_dir)
                .map_err(log_err)?;
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(log_dir).map_err(log_err)?;
        }
    }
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
    Ok((log_path, log, log_stderr))
}

fn spawn_detached(mut cmd: Command, sheafd: &Path, log: std::fs::File, log_stderr: std::fs::File) -> Result<Child, CliError> {
    cmd.stdin(Stdio::null())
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

/// Spawn `sheafd run --root ROOT --backend watcher`, detached into its own
/// process group. Its output goes to `.sheaf/run/sheafd.log`, never to the
/// CLI's stdio: an inherited pipe would stay open for the daemon's lifetime
/// and block any caller reading the CLI's output to EOF.
fn spawn_sheafd(sheafd: &Path, root: &Path) -> Result<Child, CliError> {
    let run_dir = root.join(".sheaf").join("run");
    let (_, log, log_stderr) = open_detached_log_pair(&run_dir, "sheafd.log")?;
    let mut cmd = Command::new(sheafd);
    cmd.arg("run")
        .arg("--root")
        .arg(root)
        .arg("--backend")
        .arg("watcher");
    spawn_detached(cmd, sheafd, log, log_stderr)
}

fn spawn_sheafd_hub(
    sheafd: &Path,
    socket: &Path,
    roots: &[PathBuf],
    idle_unload_s: u64,
) -> Result<(Child, PathBuf), CliError> {
    let log_dir = socket
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let (log_path, log, log_stderr) = open_detached_log_pair(log_dir, "sheafd-hub.log")?;
    let mut cmd = Command::new(sheafd);
    cmd.arg("hub")
        .arg("--socket")
        .arg(socket)
        .arg("--idle-unload-s")
        .arg(idle_unload_s.to_string());
    for root in roots {
        cmd.arg("--root").arg(root);
    }
    let child = spawn_detached(cmd, sheafd, log, log_stderr)?;
    Ok((child, log_path))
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