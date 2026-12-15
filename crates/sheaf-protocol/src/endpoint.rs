//! Versioned Windows named-pipe endpoint discovery (`.sheaf/run/control-v2.endpoint`).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::PROTOCOL_VERSION;

/// Versioned discovery file name inside `.sheaf/run/`.
pub const ENDPOINT_FILE: &str = "control-v2.endpoint";

/// Virtual WinFsp mount descriptor file name inside `.sheaf/run/`.
pub const MOUNT_DESCRIPTOR_FILE: &str = "mount-v1.json";

/// Maximum accepted byte length of a mount descriptor file.
pub const MAX_MOUNT_DESCRIPTOR_BYTES: usize = 4096;

/// Current schema version of `.sheaf/run/control-v2.endpoint`.
pub const ENDPOINT_SCHEMA: u32 = 1;

/// Maximum accepted byte length of a discovery file.
pub const MAX_ENDPOINT_BYTES: usize = 1024;

/// Transport tag for Windows local byte-mode named pipes.
pub const WINDOWS_PIPE_TRANSPORT: &str = "windows-pipe";

/// Discovery record written by `sheafd` on Windows into `.sheaf/run/control-v2.endpoint`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowsEndpoint {
    pub schema: u32,
    pub protocol: u32,
    pub transport: String,
    pub pipe: String,
    pub root_id: String,
    pub instance: String,
    pub pid: u32,
}

/// Errors returned when validating or parsing a [`WindowsEndpoint`].
#[derive(Debug, Error)]
pub enum EndpointError {
    #[error("endpoint file is empty")]
    Empty,
    #[error("endpoint file exceeds {MAX_ENDPOINT_BYTES} bytes")]
    TooLarge,
    #[error("endpoint file starts with a UTF-8 BOM")]
    BomPresent,
    #[error("endpoint file is not valid UTF-8")]
    InvalidUtf8,
    #[error("invalid endpoint JSON: {0}")]
    InvalidJson(String),
    #[error("unsupported endpoint schema {0} (expected {ENDPOINT_SCHEMA})")]
    UnsupportedSchema(u32),
    #[error("unsupported control protocol {0} (expected {PROTOCOL_VERSION})")]
    UnsupportedProtocol(u32),
    #[error("unsupported transport {0:?} (expected {WINDOWS_PIPE_TRANSPORT:?})")]
    UnsupportedTransport(String),
    #[error("endpoint pid must be non-zero")]
    ZeroPid,
    #[error("invalid {field}: expected 32 lowercase hex characters")]
    InvalidHexId { field: &'static str },
    #[error("invalid pipe name {0:?} (expected local pipe \\\\.\\pipe\\sheaf-v2-<root_id>-<instance>)")]
    InvalidPipe(String),
}

fn is_lower_hex_32(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl WindowsEndpoint {
    /// Constructs a validated local named-pipe discovery record.
    pub fn new(
        root_id: impl Into<String>,
        instance: impl Into<String>,
        pid: u32,
    ) -> Result<Self, EndpointError> {
        let root_id = root_id.into();
        let instance = instance.into();
        let pipe = format!(r"\\.\pipe\sheaf-v2-{root_id}-{instance}");
        let ep = Self {
            schema: ENDPOINT_SCHEMA,
            protocol: PROTOCOL_VERSION,
            transport: WINDOWS_PIPE_TRANSPORT.to_owned(),
            pipe,
            root_id,
            instance,
            pid,
        };
        ep.validate()?;
        Ok(ep)
    }

    /// Validates every field of this endpoint record strictly.
    pub fn validate(&self) -> Result<(), EndpointError> {
        if self.schema != ENDPOINT_SCHEMA {
            return Err(EndpointError::UnsupportedSchema(self.schema));
        }
        if self.protocol != PROTOCOL_VERSION {
            return Err(EndpointError::UnsupportedProtocol(self.protocol));
        }
        if self.transport != WINDOWS_PIPE_TRANSPORT {
            return Err(EndpointError::UnsupportedTransport(self.transport.clone()));
        }
        if self.pid == 0 {
            return Err(EndpointError::ZeroPid);
        }
        if !is_lower_hex_32(&self.root_id) {
            return Err(EndpointError::InvalidHexId { field: "root_id" });
        }
        if !is_lower_hex_32(&self.instance) {
            return Err(EndpointError::InvalidHexId { field: "instance" });
        }
        let expected_pipe = format!(r"\\.\pipe\sheaf-v2-{}-{}", self.root_id, self.instance);
        if self.pipe != expected_pipe {
            return Err(EndpointError::InvalidPipe(self.pipe.clone()));
        }
        Ok(())
    }

    /// Parses and validates a discovery record from raw file bytes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, EndpointError> {
        if bytes.is_empty() {
            return Err(EndpointError::Empty);
        }
        if bytes.len() > MAX_ENDPOINT_BYTES {
            return Err(EndpointError::TooLarge);
        }
        if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
            return Err(EndpointError::BomPresent);
        }
        let text = std::str::from_utf8(bytes).map_err(|_| EndpointError::InvalidUtf8)?;
        let mut de = serde_json::Deserializer::from_str(text);
        let ep = Self::deserialize(&mut de)
            .map_err(|err| EndpointError::InvalidJson(err.to_string()))?;
        de.end()
            .map_err(|err| EndpointError::InvalidJson(format!("trailing bytes: {err}")))?;
        ep.validate()?;
        Ok(ep)
    }

    /// Validates and serializes this endpoint to canonical UTF-8 JSON bytes.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, EndpointError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)
            .map_err(|err| EndpointError::InvalidJson(err.to_string()))?;
        if bytes.len() > MAX_ENDPOINT_BYTES {
            return Err(EndpointError::TooLarge);
        }
        Ok(bytes)
    }
}

/// Path to the Windows discovery endpoint file inside `root`'s `.sheaf/run/`.
pub fn endpoint_file_path(root: &Path) -> PathBuf {
    root.join(".sheaf").join("run").join(ENDPOINT_FILE)
}

/// Host-appropriate endpoint path for human diagnostics and CLI display.
pub fn endpoint_display(root: &Path) -> PathBuf {
    #[cfg(unix)]
    {
        crate::socket_path(root)
    }
    #[cfg(windows)]
    {
        endpoint_file_path(root)
    }
}

#[derive(Deserialize)]
struct MountDescriptor {
    schema: u32,
    backing_root: String,
}

/// If `candidate` is a directory containing `.sheaf/run/mount-v1.json` (exposed
/// virtually inside an active WinFsp mount), returns its physical `backing_root`
/// directory when it holds a Sheaf store skeleton; otherwise returns `None`.
pub fn resolve_mount_backing_root(candidate: &Path) -> Option<PathBuf> {
    let path = candidate.join(".sheaf").join("run").join(MOUNT_DESCRIPTOR_FILE);
    let bytes = std::fs::read(&path).ok()?;
    if bytes.is_empty() || bytes.len() > MAX_MOUNT_DESCRIPTOR_BYTES {
        return None;
    }
    let desc: MountDescriptor = serde_json::from_slice(&bytes).ok()?;
    if desc.schema != 1 || desc.backing_root.is_empty() {
        return None;
    }
    let backing = PathBuf::from(&desc.backing_root);
    if !backing.is_dir() || !backing.join(".sheaf").join("FORMAT").is_file() {
        return None;
    }
    let canon_backing = backing.canonicalize().unwrap_or(backing);
    if let Ok(canon_cand) = candidate.canonicalize() {
        if canon_backing == canon_cand {
            return None;
        }
    }
    Some(canon_backing)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT_ID: &str = "0123456789abcdef0123456789abcdef";
    const INSTANCE_ID: &str = "fedcba9876543210fedcba9876543210";

    #[test]
    fn endpoint_round_trip() {
        let ep = WindowsEndpoint::new(ROOT_ID, INSTANCE_ID, 4242).unwrap();
        let json = ep.to_json_bytes().unwrap();
        let parsed = WindowsEndpoint::from_bytes(&json).unwrap();
        assert_eq!(parsed, ep);
        assert_eq!(
            parsed.pipe,
            format!(r"\\.\pipe\sheaf-v2-{ROOT_ID}-{INSTANCE_ID}")
        );
    }

    #[test]
    fn endpoint_rejects_bom_empty_oversize_and_trailing_bytes() {
        assert!(matches!(
            WindowsEndpoint::from_bytes(b""),
            Err(EndpointError::Empty)
        ));
        let mut big = vec![b' '; MAX_ENDPOINT_BYTES + 1];
        big[0] = b'{';
        assert!(matches!(
            WindowsEndpoint::from_bytes(&big),
            Err(EndpointError::TooLarge)
        ));

        let valid = WindowsEndpoint::new(ROOT_ID, INSTANCE_ID, 1)
            .unwrap()
            .to_json_bytes()
            .unwrap();
        let mut with_bom = vec![0xEF, 0xBB, 0xBF];
        with_bom.extend_from_slice(&valid);
        assert!(matches!(
            WindowsEndpoint::from_bytes(&with_bom),
            Err(EndpointError::BomPresent)
        ));

        let mut trailing = valid;
        trailing.extend_from_slice(b" {}");
        assert!(matches!(
            WindowsEndpoint::from_bytes(&trailing),
            Err(EndpointError::InvalidJson(_))
        ));
    }

    #[test]
    fn endpoint_rejects_unknown_fields_and_invalid_values() {
        let with_extra = format!(
            r#"{{"schema":1,"protocol":2,"transport":"windows-pipe","pipe":"\\\\.\\pipe\\sheaf-v2-{ROOT_ID}-{INSTANCE_ID}","root_id":"{ROOT_ID}","instance":"{INSTANCE_ID}","pid":9,"extra":1}}"#
        );
        assert!(matches!(
            WindowsEndpoint::from_bytes(with_extra.as_bytes()),
            Err(EndpointError::InvalidJson(_))
        ));

        let remote_pipe = format!(
            r#"{{"schema":1,"protocol":2,"transport":"windows-pipe","pipe":"\\\\evil\\pipe\\sheaf-v2-{ROOT_ID}-{INSTANCE_ID}","root_id":"{ROOT_ID}","instance":"{INSTANCE_ID}","pid":9}}"#
        );
        assert!(matches!(
            WindowsEndpoint::from_bytes(remote_pipe.as_bytes()),
            Err(EndpointError::InvalidPipe(_))
        ));

        let bad_hex = WindowsEndpoint {
            schema: 1,
            protocol: 2,
            transport: WINDOWS_PIPE_TRANSPORT.to_owned(),
            pipe: format!(r"\\.\pipe\sheaf-v2-{}-{}", ROOT_ID.to_uppercase(), INSTANCE_ID),
            root_id: ROOT_ID.to_uppercase(),
            instance: INSTANCE_ID.to_owned(),
            pid: 9,
        };
        assert!(matches!(
            bad_hex.validate(),
            Err(EndpointError::InvalidHexId { field: "root_id" })
        ));

        let zero_pid = WindowsEndpoint::new(ROOT_ID, INSTANCE_ID, 0);
        assert!(matches!(zero_pid, Err(EndpointError::ZeroPid)));
    }

    #[test]
    fn endpoint_file_path_is_versioned() {
        let root = Path::new("/repo");
        assert_eq!(
            endpoint_file_path(root),
            Path::new("/repo/.sheaf/run/control-v2.endpoint")
        );
    }

    #[test]
    fn resolve_mount_backing_root_resolves_valid_and_rejects_invalid() {
        let tmp = tempfile::tempdir().unwrap();
        let backing = tmp.path().join("backing");
        let mount = tmp.path().join("mount");
        std::fs::create_dir_all(backing.join(".sheaf")).unwrap();
        std::fs::write(backing.join(".sheaf").join("FORMAT"), b"2.0\n").unwrap();
        std::fs::create_dir_all(mount.join(".sheaf").join("run")).unwrap();

        assert_eq!(resolve_mount_backing_root(&mount), None);

        let desc = serde_json::json!({
            "schema": 1,
            "topology": "separate",
            "backing_root": backing.display().to_string(),
        });
        std::fs::write(
            mount.join(".sheaf").join("run").join(MOUNT_DESCRIPTOR_FILE),
            serde_json::to_vec(&desc).unwrap(),
        )
        .unwrap();

        assert_eq!(
            resolve_mount_backing_root(&mount).unwrap(),
            backing.canonicalize().unwrap()
        );

        let bad_schema = serde_json::json!({
            "schema": 99,
            "backing_root": backing.display().to_string(),
        });
        std::fs::write(
            mount.join(".sheaf").join("run").join(MOUNT_DESCRIPTOR_FILE),
            serde_json::to_vec(&bad_schema).unwrap(),
        )
        .unwrap();
        assert_eq!(resolve_mount_backing_root(&mount), None);
    }
}
