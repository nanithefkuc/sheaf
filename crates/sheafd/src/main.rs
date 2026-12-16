//! The `sheafd` binary: `run`, `hub`, `watchdog`, and `unmount` subcommands.
//!
//! Logging: the binary initializes the stderr subscriber once with an
//! EnvFilter (`RUST_LOG`); library crates never initialize global
//! subscribers. Log statements use constant messages and snake_case fields,
//! never file content.

use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "sheafd",
    version,
    about = "Sheaf daemon (v2 control protocol)",
    after_long_help = "Optional Windows Tier F uses WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos (https://github.com/winfsp/winfsp)."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the daemon in the foreground against an enrolled v2 store.
    Run {
        /// Repository root; must contain .sheaf/FORMAT (a v2 store).
        #[arg(long)]
        root: PathBuf,
        /// Capture backend. FUSE is opt-in (design §2.1, §4.2).
        #[arg(long, value_enum, default_value = "watcher")]
        backend: BackendArg,
    },
    /// Supervise a mounted daemon: lazy-unmount and restart the watcher
    /// backend when the daemon dies.
    Watchdog {
        /// Repository root.
        #[arg(long)]
        root: PathBuf,
        /// PID of the daemon to supervise (recycling-safe via pidfd or
        /// /proc start identity).
        #[arg(long)]
        pid: u32,
        /// The daemon's /proc start time, captured before the spawn: the
        /// watchdog never monitors an unrelated recycled PID.
        #[arg(long)]
        start: u64,
        /// Inherited pre-mount backing dirfd number (dup, inheritable):
        /// verifies the backing identity after the daemon dies without
        /// overmount access.
        #[arg(long)]
        backing_fd: Option<i32>,
    },
    /// Run the multiplexed user-level hub serving multiple Watcher stores.
    Hub {
        /// Control socket path (Unix) or endpoint file path (Windows).
        #[arg(long)]
        socket: Option<PathBuf>,
        /// Optional initial repository roots to enroll at startup.
        #[arg(long = "root")]
        roots: Vec<PathBuf>,
        /// Idle seconds before unloading an inactive store while keeping its watcher armed.
        #[arg(long, default_value_t = 60)]
        idle_unload_s: u64,
    },
    /// Offline FUSE detach for ExecStopPost/recovery: validates the owned
    /// marker and mount identity, then detaches without daemon protocol.
    Unmount {
        /// Repository root.
        #[arg(long)]
        root: PathBuf,
        /// Lazy detach (kernel lazy unmount semantics).
        #[arg(long)]
        lazy: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum BackendArg {
    Watcher,
    Fuse,
}

fn main() {
    tune_allocator();
    let cli = Cli::parse();
    match cli.command {
        Command::Run { root, backend } => {
            init_logging();
            let choice = match backend {
                BackendArg::Watcher => sheafd::BackendChoice::Watcher,
                BackendArg::Fuse => sheafd::BackendChoice::Fuse,
            };
            if let Err(err) = sheafd::run(root, choice) {
                tracing::error!(error = %err, "daemon exited");
                eprintln!("sheafd: {err}");
                std::process::exit(1);
            }
        }
        Command::Watchdog {
            root,
            pid,
            start,
            backing_fd,
        } => {
            init_logging();
            #[cfg(target_os = "linux")]
            {
                let backing = backing_fd.map(|fd| {
                    // SAFETY: the fd was dup'd inheritable by the daemon before
                    // the fork; the child owns its own table copy.
                    unsafe { <std::os::fd::OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(fd) }
                });
                if let Err(err) = sheafd::watchdog(&root, pid, start, backing) {
                    eprintln!("sheafd watchdog: {err}");
                    std::process::exit(1);
                }
            }
            #[cfg(windows)]
            {
                let _ = backing_fd;
                if let Err(err) = sheafd::mount_windows::watchdog_windows(&root, pid, start) {
                    eprintln!("sheafd watchdog: {err}");
                    std::process::exit(1);
                }
            }
            #[cfg(not(any(target_os = "linux", windows)))]
            {
                let _ = (root, pid, start, backing_fd);
                eprintln!("sheafd watchdog is only supported on Linux and Windows");
                std::process::exit(1);
            }
        }
        Command::Hub {
            socket,
            roots,
            idle_unload_s,
        } => {
            init_logging();
            let config = sheafd::HubConfig {
                socket_path: socket.unwrap_or_else(sheaf_protocol::hub_socket_path),
                initial_roots: roots,
                idle_unload_s,
            };
            if let Err(err) = sheafd::run_hub(config) {
                tracing::error!(error = %err, "hub daemon exited");
                eprintln!("sheafd hub: {err}");
                std::process::exit(1);
            }
        }
        Command::Unmount { root, lazy } => {
            init_logging();
            #[cfg(target_os = "linux")]
            {
                if let Err(err) = sheafd::unmount::run(&root, lazy) {
                    eprintln!("sheafd unmount: {err}");
                    std::process::exit(1);
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (root, lazy);
                eprintln!("sheafd unmount is only supported on Linux");
                std::process::exit(1);
            }
        }
    }
}

/// Bounds glibc per-thread malloc arenas and disables dynamic mmap/trim
/// threshold inflation before any worker threads spawn, preventing
/// multi-threaded FUSE workers and transient large-file reads from pinning
/// hundreds of MiB in idle arenas.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn tune_allocator() {
    // SAFETY: `mallopt` is called single-threaded at process start with valid
    // glibc constants and bounded positive byte/arena counts.
    unsafe {
        if std::env::var_os("MALLOC_ARENA_MAX").is_none() {
            libc::mallopt(libc::M_ARENA_MAX, 2);
        }
        if std::env::var_os("MALLOC_MMAP_THRESHOLD_").is_none() {
            libc::mallopt(libc::M_MMAP_THRESHOLD, 128 * 1024);
        }
        if std::env::var_os("MALLOC_TRIM_THRESHOLD_").is_none() {
            libc::mallopt(libc::M_TRIM_THRESHOLD, 128 * 1024);
        }
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn tune_allocator() {}

/// Initializes the stderr subscriber once with an EnvFilter, and installs a
/// panic hook so thread panic payloads and backtraces land in `sheafd.log`.
fn init_logging() {
    use tracing_subscriber::{fmt, EnvFilter};
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("sheafd=info,warn"));
    fmt().with_writer(std::io::stderr).with_env_filter(filter).init();
    install_panic_hook();
}

fn install_panic_hook() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let thread = std::thread::current();
        let thread_name = thread.name().unwrap_or("<unnamed>");
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "<unknown>".to_owned());
        let payload = info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic payload");
        let backtrace = std::backtrace::Backtrace::force_capture();
        tracing::error!(
            thread = %thread_name,
            location = %location,
            payload = %payload,
            backtrace = %backtrace,
            "sheafd thread panicked"
        );
        previous(info);
    }));
}