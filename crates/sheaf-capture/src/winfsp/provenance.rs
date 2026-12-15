//! Windows process attribution and conservative read provenance for WinFsp Tier F.

use std::collections::{HashMap, VecDeque};
use std::ffi::OsString;
use std::os::windows::ffi::OsStringExt;
use std::path::Path;

use windows_sys::Win32::Foundation::{CloseHandle, FILETIME, HANDLE};
use windows_sys::Win32::System::Threading::{
    GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION, QueryFullProcessImageNameW,
};

use crate::intercepted::ReadProof;
use crate::{CaptureMeta, Provenance};
use sheaf_core::mask::Mask;

const PROCESS_CACHE_MAX: usize = 512;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ProcessKey {
    pub pid: u32,
    pub created_100ns: u64,
}

#[inline]
fn filetime_to_u64(ft: FILETIME) -> u64 {
    ((ft.dwHighDateTime as u64) << 32) | (ft.dwLowDateTime as u64)
}

/// Queries `(ProcessKey, executable_stem)` for a Win32 PID without touching foreign PEBs.
pub fn resolve_process_identity(pid: u32) -> Option<(ProcessKey, String)> {
    if pid == 0 {
        return None;
    }
    let handle: HANDLE = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if handle.is_null() {
        return None;
    }
    struct HandleCloser(HANDLE);
    impl Drop for HandleCloser {
        fn drop(&mut self) {
            unsafe {
                CloseHandle(self.0);
            }
        }
    }
    let _closer = HandleCloser(handle);

    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    let ok_times = unsafe {
        GetProcessTimes(
            handle,
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    };
    if ok_times == 0 {
        return None;
    }
    let created_100ns = filetime_to_u64(creation);

    let mut buf = vec![0u16; 1024];
    let mut len = buf.len() as u32;
    let ok_name = unsafe { QueryFullProcessImageNameW(handle, 0, buf.as_mut_ptr(), &mut len) };
    let stem = if ok_name != 0 && len > 0 {
        let full = OsString::from_wide(&buf[..len as usize]);
        Path::new(&full)
            .file_stem()
            .and_then(|s| s.to_str())
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_else(|| format!("pid-{pid}"))
    } else {
        format!("pid-{pid}")
    };
    Some((
        ProcessKey {
            pid,
            created_100ns,
        },
        stem,
    ))
}

#[derive(Default)]
pub struct AttributionCache {
    actors: HashMap<ProcessKey, String>,
    order: VecDeque<ProcessKey>,
}

impl AttributionCache {
    pub fn actor_for_pid(&mut self, pid: u32) -> Option<String> {
        let (key, stem) = resolve_process_identity(pid)?;
        if let Some(existing) = self.actors.get(&key) {
            return Some(existing.clone());
        }
        let actor = format!("human/{stem}");
        if self.actors.len() >= PROCESS_CACHE_MAX {
            if let Some(oldest) = self.order.pop_front() {
                self.actors.remove(&oldest);
            }
        }
        self.order.push_back(key);
        self.actors.insert(key, actor.clone());
        Some(actor)
    }
}

/// Converts a handle's conservative [`ReadProof`] and resolved actor into [`CaptureMeta`].
///
/// Direct filesystem-observed Windows reads never promote to `Provenance::Authoritative`
/// automatically (only `Hint` or `Unknown`), preserving I1/I2 against NT Cache Manager
/// and memory-mapped read ambiguity.
pub fn build_capture_meta(
    actor: Option<String>,
    proof: &ReadProof,
    constrained_io: bool,
) -> CaptureMeta {
    if constrained_io {
        return CaptureMeta {
            actor: None,
            session: None,
            read_base: None,
            op_group: None,
            provenance: Provenance::Unknown,
        };
    }
    let (read_base, provenance): (Option<Mask>, Provenance) = match proof {
        ReadProof::Hint { mask, .. } => (Some(mask.clone()), Provenance::Hint),
        ReadProof::Bound { projection, .. } => {
            (Some(projection.mask.clone()), Provenance::Hint)
        }
        ReadProof::Unseen | ReadProof::Ambiguous => (None, Provenance::Unknown),
    };
    CaptureMeta {
        actor,
        session: None,
        read_base,
        op_group: None,
        provenance,
    }
}
