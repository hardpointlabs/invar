//! Errors returned by the document crate. Structured, so that protocol
//! adapters can map them to their own error replies exactly.

/// An error from the document crate.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Error {
    /// An error from the underlying key-value store, passed through
    /// unchanged (including [`kv::kv::Error::Conflict`]).
    #[error(transparent)]
    Kv(#[from] kv::kv::Error),
    /// The id is already taken.
    #[error("a document with this id already exists")]
    AlreadyExists,
    /// The entry under the record key belongs to something other than this
    /// collection.
    #[error("the key holds a value of another type")]
    WrongType,
    /// A stored record could not be decoded.
    #[error("corrupt record: {reason}")]
    Corrupt { reason: String },
    /// A document could not be encoded to BSON.
    #[error("encoding failed: {0}")]
    Codec(String),
}
