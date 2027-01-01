//! Windows named-pipe transport client and endpoint presence probe.

use std::io::{self, Read, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::time::{Duration, Instant};

use windows_sys::Win32::Foundation::{
    ERROR_BROKEN_PIPE, ERROR_FILE_NOT_FOUND, ERROR_IO_PENDING, ERROR_NO_DATA, ERROR_PIPE_BUSY,
    ERROR_PIPE_NOT_CONNECTED, GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
    WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_FLAG_OVERLAPPED, OPEN_EXISTING, ReadFile, SECURITY_IDENTIFICATION,
    SECURITY_SQOS_PRESENT, WriteFile,
};
use windows_sys::Win32::System::IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED};
use windows_sys::Win32::System::Pipes::WaitNamedPipeW;
use windows_sys::Win32::System::Threading::{
    CreateEventW, INFINITE, ResetEvent, WaitForSingleObject,
};

use crate::{
    DEADLINE, MAX_ENDPOINT_BYTES, Request, Response, WindowsEndpoint, decode_response_line,
    encode_request_line, endpoint_file_path, read_frame_buffered_with_opt_deadline,
    read_frame_with_deadline,
};

fn to_wide_nul(text: &str) -> io::Result<Vec<u16>> {
    let mut wide: Vec<u16> = std::ffi::OsStr::new(text).encode_wide().collect();
    if wide.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "pipe name contains NUL",
        ));
    }
    wide.push(0);
    Ok(wide)
}

fn pipe_exists(pipe_name: &str) -> bool {
    let Ok(wide) = to_wide_nul(pipe_name) else {
        return false;
    };
    let ok = unsafe { WaitNamedPipeW(wide.as_ptr(), 1) };
    if ok != 0 {
        return true;
    }
    io::Error::last_os_error().raw_os_error() != Some(ERROR_FILE_NOT_FOUND as i32)
}

fn read_validated_endpoint_file(ep_path: &Path) -> io::Result<WindowsEndpoint> {
    let meta = std::fs::symlink_metadata(ep_path)?;
    if meta.len() as usize > MAX_ENDPOINT_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid control endpoint {}: exceeds {MAX_ENDPOINT_BYTES} bytes",
                ep_path.display()
            ),
        ));
    }
    let bytes = std::fs::read(ep_path)?;
    WindowsEndpoint::from_bytes(&bytes).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid control endpoint {}: {err}", ep_path.display()),
        )
    })
}

/// Returns `true` strictly when no Windows endpoint discovery file exists OR
/// the discovery file is syntactically valid and names a pipe with no listener.
///
/// Corrupt/unreadable endpoint files return `false` so CLI read-only commands
/// never misdiagnose broken control files as an offline daemon.
pub fn probe_endpoint_absent(root: &Path) -> bool {
    let ep_path = endpoint_file_path(root);
    let bytes = match std::fs::read(&ep_path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return true,
        Err(_) => return false,
    };
    let Ok(ep) = WindowsEndpoint::from_bytes(&bytes) else {
        return false;
    };
    !pipe_exists(&ep.pipe)
}

struct OverlappedPipe {
    handle: OwnedHandle,
    event: OwnedHandle,
    deadline: Option<Instant>,
}

impl OverlappedPipe {
    fn new(handle: OwnedHandle, deadline: Option<Instant>) -> io::Result<Self> {
        let raw_ev = unsafe { CreateEventW(std::ptr::null(), 1, 0, std::ptr::null()) };
        if raw_ev.is_null() {
            return Err(io::Error::last_os_error());
        }
        let event =
            unsafe { OwnedHandle::from_raw_handle(raw_ev as std::os::windows::io::RawHandle) };
        Ok(Self {
            handle,
            event,
            deadline,
        })
    }

    fn set_deadline(&mut self, deadline: Option<Instant>) {
        self.deadline = deadline;
    }

    fn remaining_ms(&self) -> io::Result<u32> {
        let Some(deadline) = self.deadline else {
            return Ok(INFINITE);
        };
        let now = Instant::now();
        if now >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "control pipe operation exceeded deadline",
            ));
        }
        let ms = deadline.saturating_duration_since(now).as_millis();
        Ok(u32::try_from(ms).unwrap_or(u32::MAX - 1).min(u32::MAX - 1))
    }

    fn cancel_or_collect(&self, ov: &mut OVERLAPPED) -> Option<u32> {
        let mut completed_bytes = 0u32;
        let completed = unsafe {
            CancelIoEx(self.handle.as_raw_handle() as HANDLE, ov);
            GetOverlappedResult(
                self.handle.as_raw_handle() as HANDLE,
                ov,
                &mut completed_bytes,
                1,
            )
        };
        (completed != 0).then_some(completed_bytes)
    }

    fn wait_and_complete(&self, ov: &mut OVERLAPPED) -> io::Result<u32> {
        let wait_ms = match self.remaining_ms() {
            Ok(ms) => ms,
            Err(err) => {
                if let Some(bytes) = self.cancel_or_collect(ov) {
                    return Ok(bytes);
                }
                return Err(err);
            }
        };
        let wait = unsafe { WaitForSingleObject(self.event.as_raw_handle() as HANDLE, wait_ms) };
        if wait != WAIT_OBJECT_0 {
            let wait_err = io::Error::last_os_error();
            let completed = self.cancel_or_collect(ov);
            if wait == WAIT_TIMEOUT {
                if let Some(bytes) = completed {
                    return Ok(bytes);
                }
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "control pipe operation exceeded deadline",
                ));
            }
            return Err(wait_err);
        }
        let mut transferred = 0u32;
        let ok = unsafe {
            GetOverlappedResult(
                self.handle.as_raw_handle() as HANDLE,
                ov,
                &mut transferred,
                0,
            )
        };
        if ok == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(transferred)
        }
    }
}

fn is_pipe_eof(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error().map(|c| c as u32),
        Some(c)
            if c == ERROR_BROKEN_PIPE || c == ERROR_NO_DATA || c == ERROR_PIPE_NOT_CONNECTED
    )
}

impl Read for OverlappedPipe {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        unsafe { ResetEvent(self.event.as_raw_handle() as HANDLE) };
        let mut ov = OVERLAPPED::default();
        ov.hEvent = self.event.as_raw_handle() as HANDLE;

        let ok = unsafe {
            ReadFile(
                self.handle.as_raw_handle() as HANDLE,
                buf.as_mut_ptr(),
                len,
                std::ptr::null_mut(),
                &mut ov,
            )
        };
        if ok != 0 {
            let mut transferred = 0u32;
            let got = unsafe {
                GetOverlappedResult(
                    self.handle.as_raw_handle() as HANDLE,
                    &ov,
                    &mut transferred,
                    0,
                )
            };
            return if got == 0 {
                let err = io::Error::last_os_error();
                if is_pipe_eof(&err) {
                    Ok(0)
                } else {
                    Err(err)
                }
            } else {
                Ok(transferred as usize)
            };
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
            match self.wait_and_complete(&mut ov) {
                Ok(n) => Ok(n as usize),
                Err(e) if is_pipe_eof(&e) => Ok(0),
                Err(e) => Err(e),
            }
        } else if is_pipe_eof(&err) {
            Ok(0)
        } else {
            Err(err)
        }
    }
}

impl Write for OverlappedPipe {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        unsafe { ResetEvent(self.event.as_raw_handle() as HANDLE) };
        let mut ov = OVERLAPPED::default();
        ov.hEvent = self.event.as_raw_handle() as HANDLE;

        let ok = unsafe {
            WriteFile(
                self.handle.as_raw_handle() as HANDLE,
                buf.as_ptr(),
                len,
                std::ptr::null_mut(),
                &mut ov,
            )
        };
        if ok != 0 {
            let mut transferred = 0u32;
            let got = unsafe {
                GetOverlappedResult(
                    self.handle.as_raw_handle() as HANDLE,
                    &ov,
                    &mut transferred,
                    0,
                )
            };
            return if got == 0 {
                let err = io::Error::last_os_error();
                if is_pipe_eof(&err) {
                    Err(io::Error::new(io::ErrorKind::BrokenPipe, err))
                } else {
                    Err(err)
                }
            } else {
                Ok(transferred as usize)
            };
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
            match self.wait_and_complete(&mut ov) {
                Ok(n) => Ok(n as usize),
                Err(e) if is_pipe_eof(&e) => Err(io::Error::new(io::ErrorKind::BrokenPipe, e)),
                Err(e) => Err(e),
            }
        } else if is_pipe_eof(&err) {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, err))
        } else {
            Err(err)
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn connect_pipe_handle(root: &Path, deadline: Instant) -> io::Result<OwnedHandle> {
    connect_pipe_handle_at(&endpoint_file_path(root), deadline)
}

fn connect_pipe_handle_at(ep_path: &Path, deadline: Instant) -> io::Result<OwnedHandle> {
    let ep = read_validated_endpoint_file(ep_path)?;
    let wide_pipe = to_wide_nul(&ep.pipe)?;

    loop {
        let raw = unsafe {
            CreateFileW(
                wide_pipe.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                0,
                std::ptr::null(),
                OPEN_EXISTING,
                FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
                std::ptr::null_mut(),
            )
        };
        if raw != INVALID_HANDLE_VALUE {
            return Ok(unsafe {
                OwnedHandle::from_raw_handle(raw as std::os::windows::io::RawHandle)
            });
        }
        let err = io::Error::last_os_error();
        match err.raw_os_error().map(|c| c as u32) {
            Some(c) if c == ERROR_FILE_NOT_FOUND => {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    format!("stale control endpoint: pipe {} has no listener", ep.pipe),
                ));
            }
            Some(c) if c == ERROR_PIPE_BUSY => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("control connect to {} timed out", ep.pipe),
                    ));
                }
                let rem_ms = deadline
                    .saturating_duration_since(now)
                    .as_millis()
                    .clamp(1, 250) as u32;
                unsafe { WaitNamedPipeW(wide_pipe.as_ptr(), rem_ms) };
            }
            _ => return Err(err),
        }
    }
}

/// Long-lived Windows named-pipe connection wrapping an [`OwnedHandle`] and a
/// reusable `OVERLAPPED` event across sequential requests.
pub struct WindowsPersistentPipe {
    pipe: OverlappedPipe,
    read_buf: Vec<u8>,
}

/// Platform-neutral alias for [`WindowsPersistentPipe`].
pub type PersistentPipe = WindowsPersistentPipe;

impl WindowsPersistentPipe {
    /// Connects to the Windows named pipe advertised at `root` under [`DEADLINE`].
    pub fn connect(root: &Path) -> io::Result<Self> {
        Self::connect_path(&endpoint_file_path(root))
    }

    /// Connects directly to the Windows named pipe advertised by `ep_path` under [`DEADLINE`].
    pub fn connect_path(ep_path: &Path) -> io::Result<Self> {
        let deadline = Instant::now() + DEADLINE;
        let handle = connect_pipe_handle_at(ep_path, deadline)?;
        let pipe = OverlappedPipe::new(handle, Some(deadline))?;
        Ok(Self {
            pipe,
            read_buf: Vec::new(),
        })
    }

    /// Sends one request and reads its response over the open pipe connection,
    /// resetting the [`DEADLINE`] budget per call.
    pub fn call(&mut self, request: &Request) -> io::Result<Response> {
        self.call_with_deadline(request, DEADLINE)
    }

    pub(crate) fn call_with_deadline(
        &mut self,
        request: &Request,
        budget: Duration,
    ) -> io::Result<Response> {
        let deadline = Instant::now() + budget;
        self.pipe.set_deadline(Some(deadline));
        let wire = encode_request_line(request)?;
        self.pipe.write_all(&wire)?;
        self.pipe.flush()?;

        let line =
            read_frame_buffered_with_opt_deadline(&mut self.pipe, &mut self.read_buf, Some(deadline))?;
        let response = decode_response_line(&line)?;
        if response.id != request.id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "response id mismatch: expected {}, got {}",
                    request.id, response.id
                ),
            ));
        }
        Ok(response)
    }

    pub(crate) fn read_frame_with_timeout(
        &mut self,
        timeout: Option<Duration>,
    ) -> io::Result<Vec<u8>> {
        let deadline = timeout.and_then(|d| Instant::now().checked_add(d));
        self.pipe.set_deadline(deadline);
        read_frame_buffered_with_opt_deadline(&mut self.pipe, &mut self.read_buf, deadline)
    }

    pub(crate) fn read_buf_is_empty(&self) -> bool {
        self.read_buf.is_empty()
    }
}

pub fn call(root: &Path, request: &Request) -> io::Result<Response> {
    call_with_deadline(root, request, DEADLINE)
}

pub(crate) fn call_with_deadline(
    root: &Path,
    request: &Request,
    budget: Duration,
) -> io::Result<Response> {
    let deadline = Instant::now() + budget;
    let handle = connect_pipe_handle(root, deadline)?;
    let mut pipe = OverlappedPipe::new(handle, Some(deadline))?;
    let wire = encode_request_line(request)?;
    pipe.write_all(&wire)?;
    pipe.flush()?;

    let line = read_frame_with_deadline(&mut pipe, deadline)?;
    decode_response_line(&line)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use windows_sys::Win32::Storage::FileSystem::{FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX};
    use windows_sys::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, PIPE_READMODE_BYTE, PIPE_REJECT_REMOTE_CLIENTS,
        PIPE_TYPE_BYTE, PIPE_WAIT,
    };

    static TEST_NONCE: AtomicU64 = AtomicU64::new(0);

    fn temp_root() -> (std::path::PathBuf, impl Drop) {
        struct Guard(std::path::PathBuf);
        impl Drop for Guard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let n = TEST_NONCE.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "sheaf-proto-win-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(dir.join(".sheaf").join("run")).unwrap();
        (dir.clone(), Guard(dir))
    }

    #[test]
    fn missing_endpoint_returns_not_found_and_absent_probe() {
        let (root, _g) = temp_root();
        assert!(probe_endpoint_absent(&root));
        let err = call(&root, &Request::new(1, "status", serde_json::json!({}))).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn corrupt_endpoint_returns_invalid_data_and_non_absent_probe() {
        let (root, _g) = temp_root();
        std::fs::write(endpoint_file_path(&root), b"{not valid endpoint json").unwrap();
        assert!(!probe_endpoint_absent(&root));
        let err = call(&root, &Request::new(1, "status", serde_json::json!({}))).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn stale_endpoint_returns_connection_refused_and_absent_probe() {
        let (root, _g) = temp_root();
        let root_id = format!("{:032x}", std::process::id() as u128);
        let instance = format!(
            "{:032x}",
            TEST_NONCE.fetch_add(1, Ordering::Relaxed) as u128 + 1
        );
        let ep = WindowsEndpoint::new(root_id, instance, std::process::id()).unwrap();
        std::fs::write(endpoint_file_path(&root), ep.to_json_bytes().unwrap()).unwrap();

        assert!(probe_endpoint_absent(&root));
        let err = call(&root, &Request::new(1, "status", serde_json::json!({}))).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
    }

    #[test]
    fn stalled_pipe_respects_custom_deadline_and_cancels_overlapped_io() {
        let (root, _g) = temp_root();
        let root_id = format!("{:032x}", (std::process::id() as u128) | 0x9000_0000);
        let instance = format!(
            "{:032x}",
            TEST_NONCE.fetch_add(1, Ordering::Relaxed) as u128 + 100
        );
        let ep = WindowsEndpoint::new(root_id, instance, std::process::id()).unwrap();
        std::fs::write(endpoint_file_path(&root), ep.to_json_bytes().unwrap()).unwrap();

        let wide = to_wide_nul(&ep.pipe).unwrap();
        let raw_pipe = unsafe {
            CreateNamedPipeW(
                wide.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                4096,
                4096,
                0,
                std::ptr::null(),
            )
        };
        assert_ne!(raw_pipe, INVALID_HANDLE_VALUE);
        let pipe_handle =
            unsafe { OwnedHandle::from_raw_handle(raw_pipe as std::os::windows::io::RawHandle) };

        let server = std::thread::spawn(move || {
            let raw = pipe_handle.as_raw_handle() as HANDLE;
            let _ = unsafe { ConnectNamedPipe(raw, std::ptr::null_mut()) };
            std::thread::sleep(Duration::from_millis(800));
            drop(pipe_handle);
        });

        let started = Instant::now();
        let err = call_with_deadline(
            &root,
            &Request::new(1, "status", serde_json::json!({})),
            Duration::from_millis(200),
        )
        .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "timed-out call should return promptly without waiting for stalled server"
        );
        server.join().unwrap();
    }
}
