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
    /// Something went wrong that the client can't fix by changing its request.
    InternalError,
    BadValue,
    NamespaceNotFound,
    /// A sort needed more memory than it is allowed.
    QueryExceededMemoryLimitNoDiskUseAllowed,
    CursorNotFound,
    CommandNotFound,
    /// The store is closing.
    ShutdownInProgress,
    /// A write's outcome couldn't be confirmed in time; it may or may not
    /// have been applied.
    ExceededTimeLimit,
    /// Another process has become the writer for this store.
    NotWritablePrimary,
    /// A write error (not a command error): the `_id` is taken.
    DuplicateKey,
}

impl ErrorCode {
    pub fn code(self) -> i32 {
        match self {
            ErrorCode::InternalError => 1,
            ErrorCode::BadValue => 2,
            ErrorCode::NamespaceNotFound => 26,
            ErrorCode::QueryExceededMemoryLimitNoDiskUseAllowed => 292,
            ErrorCode::CursorNotFound => 43,
            ErrorCode::CommandNotFound => 59,
            ErrorCode::ShutdownInProgress => 91,
            ErrorCode::ExceededTimeLimit => 262,
            ErrorCode::NotWritablePrimary => 10107,
            ErrorCode::DuplicateKey => 11000,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            ErrorCode::InternalError => "InternalError",
            ErrorCode::BadValue => "BadValue",
            ErrorCode::NamespaceNotFound => "NamespaceNotFound",
            ErrorCode::QueryExceededMemoryLimitNoDiskUseAllowed => {
                "QueryExceededMemoryLimitNoDiskUseAllowed"
            }
            ErrorCode::CursorNotFound => "CursorNotFound",
            ErrorCode::CommandNotFound => "CommandNotFound",
            ErrorCode::ShutdownInProgress => "ShutdownInProgress",
            ErrorCode::ExceededTimeLimit => "ExceededTimeLimit",
            ErrorCode::NotWritablePrimary => "NotWritablePrimary",
            ErrorCode::DuplicateKey => "DuplicateKey",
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

impl From<kv::kv::Error> for CommandError {
    fn from(e: kv::kv::Error) -> Self {
        use kv::kv::Error as Kv;
        let code = match e {
            Kv::Fenced => ErrorCode::NotWritablePrimary,
            Kv::DbClosed => ErrorCode::ShutdownInProgress,
            Kv::Timeout => ErrorCode::ExceededTimeLimit,
            Kv::Conflict | Kv::KeyNotFound | Kv::Undefined => ErrorCode::InternalError,
        };
        CommandError::new(code, e.to_string())
    }
}

impl From<document::Error> for CommandError {
    fn from(e: document::Error) -> Self {
        match e {
            document::Error::Kv(e) => e.into(),
            other => CommandError::new(ErrorCode::InternalError, other.to_string()),
        }
    }
}

impl From<crate::filter::FilterError> for CommandError {
    fn from(e: crate::filter::FilterError) -> Self {
        CommandError::new(ErrorCode::BadValue, e.to_string())
    }
}

/// One entry of a write reply's `writeErrors`: the write at `index` in the
/// batch failed, and the rest of the reply still describes the others.
pub fn write_error(index: usize, code: ErrorCode, message: impl Into<String>) -> Document {
    doc! {
        "index": index as i32,
        "code": code.code(),
        "errmsg": message.into(),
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
