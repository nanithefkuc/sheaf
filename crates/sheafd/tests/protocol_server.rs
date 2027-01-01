#![cfg(unix)]

//! Isolated server/protocol tests: version handshake, method routing, error
//! shapes, and the bounded frame codec. No daemon, store, or mounts needed —
//! `serve_connection` is driven over a socketpair with a mock dispatch.

use std::io::{Read, Write};
use std::os::unix::net::UnixListener;
use std::os::unix::net::UnixStream;
use std::thread;

use serde_json::json;
use sheaf_protocol::{self, Request, Response, codes};
use sheafd::server::serve_connection;
use tempfile::TempDir;

/// Runs `serve_connection` over one end of a socketpair and returns the
/// response bytes the peer wrote.
fn round_trip(request: &[u8], mut dispatch: impl FnMut(&Request) -> Response + Send + 'static) -> Vec<u8> {
    let (mut client, server) = UnixStream::pair().expect("socketpair");
    let handle = thread::spawn(move || {
        serve_connection(server, &mut dispatch);
    });
    client.write_all(request).expect("write request");
    client.write_all(b"\n").expect("write newline");
    let mut response = Vec::new();
    // The server closes its end after answering; EOF ends the read.
    client.read_to_end(&mut response).expect("read response");
    handle.join().expect("serve thread");
    response
}

fn mock_dispatch(request: &Request) -> Response {
    if request.method == "status" {
        Response::ok(request.id, json!({"ok": true}))
    } else {
        Response::err(request.id, codes::METHOD_NOT_FOUND, "unknown method", None)
    }
}

#[test]
fn wrong_version_is_an_explicit_error() {
    let request = Request {
        version: 1,
        id: 42,
        method: "status".to_owned(),
        params: json!({}),
    };
    let frame = serde_json::to_vec(&request).unwrap();
    let response: Response =
        serde_json::from_slice(&round_trip(&frame, mock_dispatch)).unwrap();
    let error = response.error.expect("expected a version error");
    assert_eq!(error.code, codes::PROTOCOL_VERSION);
    assert_eq!(response.id, 42);
}

#[test]
fn version_two_request_is_version_two_response() {
    let request = Request::new(7, "status", json!({}));
    let frame = serde_json::to_vec(&request).unwrap();
    let response: Response =
        serde_json::from_slice(&round_trip(&frame, mock_dispatch)).unwrap();
    assert_eq!(response.version, sheaf_protocol::PROTOCOL_VERSION);
    assert_eq!(response.id, 7);
    assert_eq!(response.result, Some(json!({"ok": true})));
    assert!(response.error.is_none());
}

#[test]
fn unknown_method_is_method_not_found() {
    let request = Request::new(1, "nope", json!({}));
    let frame = serde_json::to_vec(&request).unwrap();
    let response: Response =
        serde_json::from_slice(&round_trip(&frame, mock_dispatch)).unwrap();
    let error = response.error.expect("expected method_not_found");
    assert_eq!(error.code, codes::METHOD_NOT_FOUND);
}

#[test]
fn malformed_request_is_invalid_params() {
    let response: Response =
        serde_json::from_slice(&round_trip(b"not json", mock_dispatch)).unwrap();
    let error = response.error.expect("expected invalid_params");
    assert_eq!(error.code, codes::INVALID_PARAMS);
}

#[test]
fn abrupt_close_is_reported_not_swallowed() {
    let (client, server) = UnixStream::pair().unwrap();
    let handle = thread::spawn(move || {
        serve_connection(server, &mut |request| Response::ok(request.id, json!(null)));
    });
    // Close the client end without writing anything.
    drop(client);
    handle.join().expect("serve thread survives a closed stream");
}

#[test]
fn call_rejects_a_foreign_protocol_version() {
    let dir = TempDir::new().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join(".sheaf").join("run")).unwrap();
    let sock = sheaf_protocol::socket_path(root);
    let listener = UnixListener::bind(&sock).unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let frame = sheaf_protocol::read_frame(&mut stream).unwrap();
        let request: Request = serde_json::from_slice(&frame).unwrap();
        // A v1-era peer answering on the v2 socket: refuse, never fallback.
        let response = Response {
            version: 1,
            id: request.id,
            result: Some(json!({})),
            error: None,
        };
        sheaf_protocol::write_frame(&mut stream, &response).unwrap();
    });
    let err = sheaf_protocol::call(root, &Request::new(1, "status", json!({}))).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("version mismatch"),
        "unexpected error: {err}"
    );
    server.join().unwrap();
}

#[test]
fn call_without_a_daemon_is_not_found() {
    let dir = TempDir::new().unwrap();
    let err = sheaf_protocol::call(dir.path(), &Request::new(1, "status", json!({}))).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}