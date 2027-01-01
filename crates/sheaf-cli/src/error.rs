//! CLI error type: every failure exits nonzero with an explicit, structured
//! diagnosis. No error is swallowed or downgraded to success.

use serde_json::{Value, json};
use sheaf_store::format::FormatError;

/// A CLI failure with a stable machine-readable `code`.
pub struct CliError {
    /// Stable code; protocol errors carry the daemon's own code verbatim.
    pub code: String,
    /// Human diagnosis, safe to print (no secrets, no store contents).
    pub message: String,
    /// Optional structured detail (e.g. the control socket path).
    pub data: Option<Value>,
}

impl CliError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            message: message.into(),
            data: None,
        }
    }

    pub fn with_data(code: &str, message: impl Into<String>, data: Value) -> Self {
        Self {
            code: code.to_owned(),
            message: message.into(),
            data: Some(data),
        }
    }

    /// Print the error (stderr) and exit 1. `json_mode` emits a structured
    /// error object instead of prose.
    pub fn emit(&self, json_mode: bool) -> ! {
        if json_mode {
            let obj = json!({
                "error": {
                    "code": self.code,
                    "message": self.message,
                    "data": self.data,
                },
            });
            eprintln!("{}", obj.to_string());
        } else {
            eprintln!("sheaf: error[{}]: {}", self.code, self.message);
        }
        std::process::exit(1);
    }
}

impl From<FormatError> for CliError {
    fn from(err: FormatError) -> Self {
        let code = match err {
            FormatError::Legacy { .. } => "legacy_store",
            FormatError::AlreadyExists { .. } => "store_exists",
            FormatError::UnsupportedMajor { .. } => "unsupported_format",
            FormatError::Unrecognized { .. } => "unrecognized_store",
            FormatError::InvalidFormat { .. } => "invalid_format",
            FormatError::NotLegacy { .. } => "not_legacy",
            FormatError::ArchiveTargetExists(_) => "archive_target_exists",
            FormatError::InvalidProfile { .. } => "invalid_profile",
            FormatError::IncompatiblePlatform { .. } => "incompatible_platform",
            FormatError::StoreMissing { .. } => "no_store",
            FormatError::Io(_) => "io",
        };
        Self {
            code: code.to_owned(),
            message: err.to_string(),
            data: None,
        }
    }
}

impl From<sheaf_store::store::StoreError> for CliError {
    fn from(err: sheaf_store::store::StoreError) -> Self {
        match err {
            sheaf_store::store::StoreError::Format(inner) => Self::from(inner),
            other => Self::new("store", other.to_string()),
        }
    }
}