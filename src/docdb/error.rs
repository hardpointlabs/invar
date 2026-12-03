//! Command errors and how they are reported to the client
//! (`mongo/papertrail/research/06-error-response-structure.md`).
//!
//! A failed command is answered with a document whose `ok` is 0:
//!
//! ```text
//! { ok: 0, errmsg: <string>, code: <int32>, codeName: <string> }
//! ```
//!
//! Drivers read `code` only as a BSON int32, so it is always written as one.

use bson::{doc, Document};

/// Server error codes, with the names drivers know them by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    BadValue,
    CommandNotFound,
}

impl ErrorCode {
    pub fn code(self) -> i32 {
        match self {
            ErrorCode::BadValue => 2,
            ErrorCode::CommandNotFound => 59,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            ErrorCode::BadValue => "BadValue",
            ErrorCode::CommandNotFound => "CommandNotFound",
        }
    }
}

/// A command that failed. Becomes an `ok: 0` reply; the connection stays
/// open.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct CommandError {
    pub code: ErrorCode,
    pub message: String,
}

impl CommandError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// The `ok: 0` reply document.
    pub fn to_document(&self) -> Document {
        doc! {
            "ok": 0,
            "errmsg": &self.message,
            "code": self.code.code(),
            "codeName": self.code.name(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::Bson;

    #[test]
    fn error_document_shape() {
        let doc =
            CommandError::new(ErrorCode::CommandNotFound, "no such command: 'nope'").to_document();
        assert_eq!(
            doc,
            doc! {
                "ok": 0,
                "errmsg": "no such command: 'nope'",
                "code": 59,
                "codeName": "CommandNotFound",
            }
        );
        assert!(matches!(doc.get("code"), Some(Bson::Int32(59))));
    }
}
