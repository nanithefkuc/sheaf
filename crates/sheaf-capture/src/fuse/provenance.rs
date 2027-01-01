//! Conservative per-handle session attribution (§4.6).
//!
//! Session keys are resolved from the calling process:
//! 1. `SHEAF_SESSION` / `SHEAF_ACTOR` in `/proc/<pid>/environ` (readable
//!    for same-user processes);
//! 2. integration registration over the control socket — not this crate's
//!    concern; the runtime layers it on top;
//! 3. the `[actors]` exe-name table over process ancestors — the table is
//!    daemon config; [`process_ancestors`] exposes the ancestor chain so
//!    the runtime can apply it;
//! 4. otherwise `unknown`.
//!
//! Everything unavailable stays `None` (provenance `Unknown`); nothing is
//! ever invented. Attribution is cached per PID with the PID-start time as
//! the identity key so PID reuse cannot serve a stale session.

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Resolved session attribution for a process.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Attribution {
    pub session: Option<String>,
    pub actor: Option<String>,
}

impl Attribution {
    pub fn is_unknown(&self) -> bool {
        self.session.is_none() && self.actor.is_none()
    }
}

/// One process in an ancestor chain.
#[derive(Clone, Debug)]
pub struct AncestorProc {
    pub pid: u32,
    /// Executable base name when readable (`/proc/<pid>/exe`), else comm.
    pub exe: Option<String>,
    /// PID-start time (field 22 of `/proc/<pid>/stat`): identity key.
    pub starttime: u64,
    pub ppid: u32,
}

const ENV_CACHE_MAX: usize = 256;
/// Within this window a live PID making FUSE syscalls cannot have exited and
/// wrapped through the Linux PID space, so we avoid re-reading `/proc/<pid>/stat`
/// on every single `open()`.
const PID_VERIFY_TTL: Duration = Duration::from_millis(500);

#[derive(Debug)]
struct CachedAttr {
    starttime: u64,
    attr: Attribution,
    session_arc: Option<Arc<str>>,
    checked_at: Instant,
}

/// PID-start-time keyed attribution cache.
#[derive(Debug, Default)]
pub struct AttributionCache {
    entries: HashMap<u32, CachedAttr>,
    order: Vec<u32>,
}

impl AttributionCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Lock-friendly read-only lookup for hot paths holding a shared `RwLock`:
    /// returns `Some(attr)` if `pid` was verified within `PID_VERIFY_TTL`.
    pub fn get_cached_fresh(&self, pid: u32) -> Option<Attribution> {
        if pid == 0 {
            return Some(Attribution::default());
        }
        let now = Instant::now();
        self.entries.get(&pid).and_then(|e| {
            if now.duration_since(e.checked_at) < PID_VERIFY_TTL {
                Some(e.attr.clone())
            } else {
                None
            }
        })
    }

    /// Zero-allocation read-only lookup of the session key (`Arc<str>`) for
    /// hot `O_RDONLY` paths holding a shared `RwLock`.
    /// Returns `Some(session_opt)` on cache hit, `None` when a `/proc` refresh
    /// is needed.
    pub fn get_session_fresh(&self, pid: u32) -> Option<Option<Arc<str>>> {
        if pid == 0 {
            return Some(None);
        }
        let now = Instant::now();
        self.entries.get(&pid).and_then(|e| {
            if now.duration_since(e.checked_at) < PID_VERIFY_TTL {
                Some(e.session_arc.clone())
            } else {
                None
            }
        })
    }

    /// Resolve and cache `pid`, returning the shared `Arc<str>` session key
    /// without cloning `Attribution` strings on hot read paths.
    pub fn session_arc(&mut self, pid: u32) -> Option<Arc<str>> {
        if pid == 0 {
            return None;
        }
        let now = Instant::now();
        if let Some(e) = self.entries.get(&pid) {
            if now.duration_since(e.checked_at) < PID_VERIFY_TTL {
                return e.session_arc.clone();
            }
        }
        let _ = self.attribute(pid);
        self.entries
            .get(&pid)
            .and_then(|e| e.session_arc.clone())
    }

    /// Attribute `pid`, reading `/proc` only when the cache cannot serve.
    /// Failures to read `/proc` degrade to `None` fields (unknown).
    pub fn attribute(&mut self, pid: u32) -> Attribution {
        if pid == 0 {
            return Attribution::default();
        }
        let now = Instant::now();
        if let Some(e) = self.entries.get(&pid) {
            if now.duration_since(e.checked_at) < PID_VERIFY_TTL {
                return e.attr.clone();
            }
        }
        let starttime = match proc_starttime(pid) {
            Some(s) => s,
            // PID vanished or unreadable: unknown, and do not cache.
            None => return Attribution::default(),
        };
        if let Some(e) = self.entries.get_mut(&pid) {
            if e.starttime == starttime {
                e.checked_at = now;
                return e.attr.clone();
            }
            // PID was reused: drop the stale entry.
            self.entries.remove(&pid);
            self.order.retain(|p| *p != pid);
        }
        let mut attr = attribution_from_environ(pid).unwrap_or_default();
        if attr.session.is_none() {
            // No env label: the actual known caller identity (PID plus
            // PID-start time — reuse-proof) is the internal session key,
            // so bulk process writes group without inventing attribution.
            // The actor stays unknown.
            attr.session = Some(format!("pid:{pid}:{starttime}"));
        }
        let session_arc = attr.session.as_deref().map(Arc::<str>::from);
        self.entries.insert(
            pid,
            CachedAttr {
                starttime,
                attr: attr.clone(),
                session_arc,
                checked_at: now,
            },
        );
        self.order.push(pid);
        while self.order.len() > ENV_CACHE_MAX {
            if let Some(old) = self.order.first().copied() {
                self.order.remove(0);
                self.entries.remove(&old);
            }
        }
        attr
    }
}

/// Read `SHEAF_SESSION` / `SHEAF_ACTOR` from `/proc/<pid>/environ`.
fn attribution_from_environ(pid: u32) -> Option<Attribution> {
    let path = format!("/proc/{pid}/environ");
    let data = std::fs::read(path).ok()?;
    let mut session = None;
    let mut actor = None;
    for entry in data.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        if let Some(rest) = entry.strip_prefix(b"SHEAF_SESSION=") {
            if session.is_none() && !rest.is_empty() {
                session = Some(String::from_utf8_lossy(rest).into_owned());
            }
        } else if let Some(rest) = entry.strip_prefix(b"SHEAF_ACTOR=") {
            if actor.is_none() && !rest.is_empty() {
                actor = Some(String::from_utf8_lossy(rest).into_owned());
            }
        }
        if session.is_some() && actor.is_some() {
            break;
        }
    }
    if session.is_none() && actor.is_none() {
        return None;
    }
    Some(Attribution { session, actor })
}

/// Read the PID-start time (field 22 of `/proc/<pid>/stat`).
pub fn proc_starttime(pid: u32) -> Option<u64> {
    let path = format!("/proc/{pid}/stat");
    let data = std::fs::read_to_string(path).ok()?;
    // comm (field 2) is parenthesised and may contain spaces/parens:
    // split after the last ')'.
    let rparen = data.rfind(')')?;
    let rest = data.get(rparen + 1..)?;
    // Fields after comm: field 3 (state) is tokens[0]; starttime is
    // field 22 => tokens[19].
    let mut tokens = rest.split_whitespace();
    for _ in 0..19 {
        tokens.next()?;
    }
    tokens.next()?.parse().ok()
}

/// Read the thread-group id (process id) of a task: `/proc/<pid>/status`
/// resolves for any task — including non-leader threads — and reports the
/// TGID directly (`Tgid:`). `None` when unreadable or absent.
pub fn proc_tgid(pid: u32) -> Option<u32> {
    let data = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    for line in data.lines() {
        if let Some(rest) = line.strip_prefix("Tgid:") {
            return rest.trim().parse().ok();
        }
    }
    None
}

/// Walk the process ancestor chain (bounded), collecting exe names.
/// Exposed for the runtime's `[actors]` exe-name → actor matching; this
/// crate never guesses an actor from an unmatched exe name.
pub fn process_ancestors(pid: u32, max_depth: usize) -> Vec<AncestorProc> {
    let mut out = Vec::new();
    let mut cur = pid;
    for _ in 0..max_depth {
        let Some(info) = read_proc_stat(cur) else { break };
        out.push(AncestorProc {
            pid: cur,
            exe: exe_basename(cur).or_else(|| Some(info.comm.clone())),
            starttime: info.starttime,
            ppid: info.ppid,
        });
        if info.ppid == 0 || info.ppid == cur {
            break;
        }
        cur = info.ppid;
    }
    out
}

struct StatInfo {
    comm: String,
    ppid: u32,
    starttime: u64,
}

fn read_proc_stat(pid: u32) -> Option<StatInfo> {
    let data = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let lparen = data.find('(')?;
    let rparen = data.rfind(')')?;
    let comm = data.get(lparen + 1..rparen)?.to_string();
    let rest = data.get(rparen + 1..)?;
    let mut it = rest.split_whitespace();
    it.next(); // state (field 3)
    let ppid: u32 = it.next().unwrap_or("0").parse().ok()?;
    for _ in 2..19 {
        it.next()?;
    }
    let starttime: u64 = it.next()?.parse().ok()?;
    Some(StatInfo {
        comm,
        ppid,
        starttime,
    })
}

fn exe_basename(pid: u32) -> Option<String> {
    let target = std::fs::read_link(format!("/proc/{pid}/exe")).ok()?;
    target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
}

/// Whether a resolved `/proc` path lies at or under `root` (component-wise,
/// so `/repo-extra` never matches `/repo`).
pub fn under_root(root: &Path, target: &Path) -> bool {
    target == root || target.starts_with(root)
}

/// Strip the ` (deleted)` suffix `/proc` magic links append.
pub fn strip_deleted(s: &str) -> &str {
    s.strip_suffix(" (deleted)").unwrap_or(s)
}

/// Read one `/proc/<pid>` link target as an owned string, tolerating
/// unreadable entries (different-user processes) by returning `None`.
pub fn proc_link(pid: u32, name: &str) -> io::Result<Option<String>> {
    let path = format!("/proc/{pid}/{name}");
    match std::fs::read_link(&path) {
        Ok(t) => Ok(Some(t.to_string_lossy().into_owned())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e)
            if matches!(
                e.raw_os_error(),
                Some(libc::EACCES) | Some(libc::EPERM) | Some(libc::ESRCH)
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}