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
//! An error in a transaction may also carry `errorLabels`, an array of
//! strings, which tell the driver what it may retry (see
//! [`crate::transaction`]).

use bson::{doc, Document};

/// Server error codes, with the names drivers know them by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    /// Something went wrong that the client can't fix by changing its request.
    InternalError,
    BadValue,
    /// A command field of the wrong BSON type.
    TypeMismatch,
    /// Something this server doesn't do as it is set up.
    IllegalOperation,
    /// A transaction waited too long for a collection's gate.
    LockTimeout,
    NamespaceNotFound,
    /// A sort needed more memory than it is allowed.
    QueryExceededMemoryLimitNoDiskUseAllowed,
    CursorNotFound,
    CommandNotFound,
    /// The store is closing.
    ShutdownInProgress,
    /// A write lost a conflict to a concurrent one, and wasn't applied.
    WriteConflict,
    /// A transaction number older than the session's latest.
    TransactionTooOld,
    /// The transaction isn't open: it never started, or it was aborted.
    NoSuchTransaction,
    /// The transaction can't be aborted: it has committed.
    TransactionCommitted,
    /// A command that can't run in a transaction.
    OperationNotSupportedInTransaction,
    /// A write's outcome couldn't be confirmed in time; it may or may not
    /// have been applied.
    ExceededTimeLimit,
    /// Another process has become the writer for this store.
    NotWritablePrimary,
    /// The `_id`, or a unique index's key, is taken. A write error for the
    /// write commands; a command error otherwise.
    DuplicateKey,
}

impl ErrorCode {
    pub fn code(self) -> i32 {
        match self {
            ErrorCode::InternalError => 1,
            ErrorCode::BadValue => 2,
            ErrorCode::TypeMismatch => 14,
            ErrorCode::IllegalOperation => 20,
            ErrorCode::LockTimeout => 24,
            ErrorCode::NamespaceNotFound => 26,
            ErrorCode::QueryExceededMemoryLimitNoDiskUseAllowed => 292,
            ErrorCode::CursorNotFound => 43,
            ErrorCode::CommandNotFound => 59,
            ErrorCode::ShutdownInProgress => 91,
            ErrorCode::WriteConflict => 112,
            ErrorCode::TransactionTooOld => 225,
            ErrorCode::NoSuchTransaction => 251,
            ErrorCode::TransactionCommitted => 256,
            ErrorCode::ExceededTimeLimit => 262,
            ErrorCode::OperationNotSupportedInTransaction => 263,
            ErrorCode::NotWritablePrimary => 10107,
            ErrorCode::DuplicateKey => 11000,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            ErrorCode::InternalError => "InternalError",
            ErrorCode::BadValue => "BadValue",
            ErrorCode::TypeMismatch => "TypeMismatch",
            ErrorCode::IllegalOperation => "IllegalOperation",
            ErrorCode::LockTimeout => "LockTimeout",
            ErrorCode::NamespaceNotFound => "NamespaceNotFound",
            ErrorCode::QueryExceededMemoryLimitNoDiskUseAllowed => {
                "QueryExceededMemoryLimitNoDiskUseAllowed"
            }
            ErrorCode::CursorNotFound => "CursorNotFound",
            ErrorCode::CommandNotFound => "CommandNotFound",
            ErrorCode::ShutdownInProgress => "ShutdownInProgress",
            ErrorCode::WriteConflict => "WriteConflict",
            ErrorCode::TransactionTooOld => "TransactionTooOld",
            ErrorCode::NoSuchTransaction => "NoSuchTransaction",
            ErrorCode::TransactionCommitted => "TransactionCommitted",
            ErrorCode::OperationNotSupportedInTransaction => "OperationNotSupportedInTransaction",
            ErrorCode::ExceededTimeLimit => "ExceededTimeLimit",
            ErrorCode::NotWritablePrimary => "NotWritablePrimary",
            ErrorCode::DuplicateKey => "DuplicateKey",
        }
    }
}

/// What a driver may do about an error in a transaction
/// (`mongo/papertrail/research/06-error-response-structure.md`, 2.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorLabel {
    /// Nothing was applied: the whole transaction can be run again.
    TransientTransaction,
    /// The transaction may or may not have committed: the commit can be sent
    /// again, but the transaction must not be run again.
    UnknownCommitResult,
}

impl ErrorLabel {
    pub fn name(self) -> &'static str {
        match self {
            ErrorLabel::TransientTransaction => "TransientTransactionError",
            ErrorLabel::UnknownCommitResult => "UnknownTransactionCommitResult",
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
    pub label: Option<ErrorLabel>,
}

impl CommandError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            label: None,
        }
    }

    pub fn with_label(mut self, label: ErrorLabel) -> Self {
        self.label = Some(label);
        self
    }

    /// The `ok: 0` reply document.
    pub fn to_document(&self) -> Document {
        let mut reply = doc! {
            "ok": 0,
            "errmsg": &self.message,
            "code": self.code.code(),
            "codeName": self.code.name(),
        };
        if let Some(label) = self.label {
            reply.insert("errorLabels", [label.name()]);
        }
        reply
    }
}

impl From<kv::kv::Error> for CommandError {
    fn from(e: kv::kv::Error) -> Self {
        use kv::kv::Error as Kv;
        let code = match e {
            Kv::Fenced => ErrorCode::NotWritablePrimary,
            Kv::DbClosed => ErrorCode::ShutdownInProgress,
            Kv::Timeout => ErrorCode::ExceededTimeLimit,
            Kv::Conflict => ErrorCode::WriteConflict,
            Kv::KeyNotFound | Kv::Undefined => ErrorCode::InternalError,
        };
        CommandError::new(code, e.to_string())
    }
}

impl From<document::Error> for CommandError {
    fn from(e: document::Error) -> Self {
        match e {
            document::Error::Kv(e) => e.into(),
            document::Error::Index(e) => index_error(None, &e),
            other => CommandError::new(ErrorCode::InternalError, other.to_string()),
        }
    }
}

impl From<crate::filter::FilterError> for CommandError {
    fn from(e: crate::filter::FilterError) -> Self {
        CommandError::new(ErrorCode::BadValue, e.to_string())
    }
}

/// How an index refusing a document is reported: a unique key that is taken
/// is `DuplicateKey`, with the index and the clashing key in the message
/// (`E11000 duplicate key error collection: <ns> index: <name> dup key: {
/// <field>: <value>, ... }`); a document the index can't hold is
/// `BadValue`.
pub fn index_error(ns: Option<&str>, e: &document::IndexError) -> CommandError {
    match e {
        document::IndexError::DuplicateKey { name, values, .. } => {
            let key = values
                .iter()
                .map(|(path, value)| match value {
                    Some(v) => format!("{path}: {v}"),
                    None => format!("{path}: null"),
                })
                .collect::<Vec<_>>()
                .join(", ");
            let collection = ns
                .map(|ns| format!(" collection: {ns}"))
                .unwrap_or_default();
            CommandError::new(
                ErrorCode::DuplicateKey,
                format!(
                    "E11000 duplicate key error{collection} index: {name} dup key: {{ {key} }}"
                ),
            )
        }
        other => CommandError::new(ErrorCode::BadValue, other.to_string()),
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
