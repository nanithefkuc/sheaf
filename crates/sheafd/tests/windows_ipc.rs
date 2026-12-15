//! Windows named-pipe IPC and `LockFileEx` writer-lock tests for `sheafd`.

#![cfg(windows)]

use std::io::{self, Read, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use serde_json::json;
use sheaf_protocol::{
    PROTOCOL_VERSION, Request, Response, WindowsEndpoint, call, codes, endpoint_file_path,
    probe_endpoint_absent, read_frame, write_frame,
};
use sheaf_store::fs::RealFs;
use sheaf_store::store::Store;
use sheafd::error::DaemonError;
use sheafd::lock::WriterLock;
use sheafd::server::ControlServer;

static PIPE_TEST_NONCE: AtomicU64 = AtomicU64::new(0);

fn init_store_root() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    Store::init(Arc::new(RealFs), tmp.path()).unwrap();
    tmp
}

#[test]
fn writer_lock_is_exclusive_and_releases_on_drop() {
    let tmp = tempfile::tempdir().unwrap();
    let run_dir = tmp.path().join(".sheaf").join("run");

    let first = WriterLock::acquire(&run_dir).unwrap();
    assert_eq!(first.path(), run_dir.join("lock"));

    let err = WriterLock::acquire(&run_dir)
        .expect_err("second LockFileEx writer must fail immediately");
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock);

    drop(first);
    let _third = WriterLock::acquire(&run_dir).expect("dropping first lock must release it");
}

#[test]
fn control_server_named_pipe_roundtrip_and_errors() {
    let tmp = init_store_root();
    let root = tmp.path().to_path_buf();
    let _lock = WriterLock::acquire(&root.join(".sheaf").join("run")).unwrap();
    let server = Arc::new(ControlServer::bind(&root).unwrap());
    assert!(endpoint_file_path(&root).is_file());
    assert!(!probe_endpoint_absent(&root));

    let stop = Arc::new(AtomicBool::new(false));
    let server_loop = server.clone();
    let stop_loop = stop.clone();
    let pump = thread::spawn(move || {
        while !stop_loop.load(Ordering::Acquire) {
            server_loop
                .serve_pending(&mut |req| {
                    if req.method == "status" {
                        Response::ok(req.id, json!({ "ok": true, "echo_id": req.id }))
                    } else {
                        Response::err(
                            req.id,
                            codes::METHOD_NOT_FOUND,
                            format!("unknown method: {}", req.method),
                            None,
                        )
                    }
                })
                .unwrap();
            thread::sleep(Duration::from_millis(5));
        }
    });

    // Valid v2 status request.
    let resp = call(&root, &Request::new(11, "status", json!({}))).unwrap();
    assert_eq!(resp.version, PROTOCOL_VERSION);
    assert_eq!(resp.id, 11);
    assert!(resp.error.is_none());
    assert_eq!(resp.result.unwrap()["echo_id"], json!(11));

    // Unknown method returns structured METHOD_NOT_FOUND RPC error.
    let err_resp = call(&root, &Request::new(12, "nope", json!({}))).unwrap();
    assert_eq!(err_resp.id, 12);
    assert_eq!(err_resp.error.unwrap().code, codes::METHOD_NOT_FOUND);

    // Wrong protocol version answered by server off-thread without fallback.
    let wrong_ver = Request {
        version: 1,
        id: 13,
        method: "status".to_owned(),
        params: json!({}),
    };
    let ver_resp = call(&root, &wrong_ver).unwrap();
    assert_eq!(ver_resp.id, 13);
    assert_eq!(ver_resp.error.unwrap().code, codes::PROTOCOL_VERSION);

    // Concurrent clients.
    let mut clients = Vec::new();
    for idx in 0..4u64 {
        let root_c = root.clone();
        clients.push(thread::spawn(move || {
            for iter in 0..3u64 {
                let id = 100 + idx * 10 + iter;
                let r = call(&root_c, &Request::new(id, "status", json!({}))).unwrap();
                assert_eq!(r.id, id);
                assert_eq!(r.result.unwrap()["ok"], json!(true));
            }
        }));
    }
    for c in clients {
        c.join().unwrap();
    }

    // Abrupt client disconnect leaves the pipe server healthy for subsequent calls.
    let ep_bytes = std::fs::read(endpoint_file_path(&root)).unwrap();
    let ep = WindowsEndpoint::from_bytes(&ep_bytes).unwrap();
    {
        let _drop_conn = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&ep.pipe)
            .unwrap();
    }
    let after = call(&root, &Request::new(99, "status", json!({}))).unwrap();
    assert_eq!(after.id, 99);

    stop.store(true, Ordering::Release);
    pump.join().unwrap();
    server.remove_socket();
    assert!(!endpoint_file_path(&root).exists());
    assert!(probe_endpoint_absent(&root));
    assert_eq!(
        call(&root, &Request::new(1, "status", json!({})))
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound
    );
}

#[test]
fn stale_endpoint_is_cleaned_and_live_listener_refuses_second_bind() {
    let tmp = init_store_root();
    let root = tmp.path();
    let _lock = WriterLock::acquire(&root.join(".sheaf").join("run")).unwrap();

    // Seed a stale valid endpoint pointing to a non-existent pipe.
    let ep = WindowsEndpoint::new(
        format!("{:032x}", std::process::id() as u128),
        format!(
            "{:032x}",
            PIPE_TEST_NONCE.fetch_add(1, Ordering::Relaxed) as u128 + 1
        ),
        std::process::id(),
    )
    .unwrap();
    let ep_path = endpoint_file_path(root);
    std::fs::write(&ep_path, ep.to_json_bytes().unwrap()).unwrap();
    assert!(probe_endpoint_absent(root));
    assert_eq!(
        call(root, &Request::new(1, "status", json!({})))
            .unwrap_err()
            .kind(),
        io::ErrorKind::ConnectionRefused
    );

    // Binding under the writer lock cleans the stale endpoint and binds cleanly.
    let server = ControlServer::bind(root).unwrap();
    assert!(!probe_endpoint_absent(root));

    // While live, another bind must fail closed with SocketOccupied.
    let err = match ControlServer::bind(root) {
        Ok(_) => panic!("second bind must refuse while first pipe listener is live"),
        Err(err) => err,
    };
    assert!(matches!(err, DaemonError::SocketOccupied { .. }), "{err:?}");

    server.remove_socket();
}

#[test]
fn call_rejects_foreign_protocol_version_over_named_pipe() {
    use windows_sys::Win32::Foundation::{HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_FIRST_PIPE_INSTANCE, FlushFileBuffers, PIPE_ACCESS_DUPLEX,
    };
    use windows_sys::Win32::System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, PIPE_READMODE_BYTE,
        PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_WAIT,
    };

    let tmp = init_store_root();
    let root = tmp.path();
    let n = PIPE_TEST_NONCE.fetch_add(1, Ordering::Relaxed) + 500;
    let ep = WindowsEndpoint::new(
        format!("{:032x}", (std::process::id() as u128) | 0x4200_0000),
        format!("{:032x}", n as u128),
        std::process::id(),
    )
    .unwrap();
    std::fs::write(endpoint_file_path(root), ep.to_json_bytes().unwrap()).unwrap();

    let mut wide: Vec<u16> = std::ffi::OsStr::new(&ep.pipe).encode_wide().collect();
    wide.push(0);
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
    let pipe =
        unsafe { OwnedHandle::from_raw_handle(raw_pipe as std::os::windows::io::RawHandle) };

    struct PipeStream(OwnedHandle);
    impl Read for PipeStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            use windows_sys::Win32::Foundation::{ERROR_BROKEN_PIPE, ERROR_NO_DATA};
            use windows_sys::Win32::Storage::FileSystem::ReadFile;
            let mut n = 0u32;
            let ok = unsafe {
                ReadFile(
                    self.0.as_raw_handle() as HANDLE,
                    buf.as_mut_ptr(),
                    u32::try_from(buf.len()).unwrap_or(u32::MAX),
                    &mut n,
                    std::ptr::null_mut(),
                )
            };
            if ok == 0 {
                let e = io::Error::last_os_error();
                if matches!(
                    e.raw_os_error().map(|c| c as u32),
                    Some(c) if c == ERROR_BROKEN_PIPE || c == ERROR_NO_DATA
                ) {
                    return Ok(0);
                }
                return Err(e);
            }
            Ok(n as usize)
        }
    }
    impl Write for PipeStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            use windows_sys::Win32::Storage::FileSystem::WriteFile;
            let mut n = 0u32;
            let ok = unsafe {
                WriteFile(
                    self.0.as_raw_handle() as HANDLE,
                    buf.as_ptr(),
                    u32::try_from(buf.len()).unwrap_or(u32::MAX),
                    &mut n,
                    std::ptr::null_mut(),
                )
            };
            if ok == 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let server = thread::spawn(move || {
        let raw = pipe.as_raw_handle() as HANDLE;
        unsafe { ConnectNamedPipe(raw, std::ptr::null_mut()) };
        let mut stream = PipeStream(pipe);
        let frame = read_frame(&mut stream).unwrap();
        let req: Request = serde_json::from_slice(&frame).unwrap();
        let bad_resp = Response {
            version: 1,
            id: req.id,
            result: Some(json!({})),
            error: None,
        };
        write_frame(&mut stream, &bad_resp).unwrap();
        unsafe {
            FlushFileBuffers(stream.0.as_raw_handle() as HANDLE);
            DisconnectNamedPipe(stream.0.as_raw_handle() as HANDLE);
        }
    });

    let err = call(root, &Request::new(1, "status", json!({}))).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("protocol version mismatch"),
        "unexpected error: {err}"
    );
    server.join().unwrap();
}
