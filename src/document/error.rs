//! Errors returned by the document crate. Structured, so that protocol
//! adapters can map them to their own error replies exactly.

use bson::spec::ElementType;

use crate::index::IndexId;
use crate::model::{DocumentId, Value};
use crate::path::DocumentPath;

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
    /// Index bounds a scan can't serve: a range before the last bounded
    /// field, or a value the key encoding doesn't cover.
    #[error("unsupported index bounds: {0}")]
    UnsupportedBounds(String),
    /// The index isn't `Ready` (or doesn't exist) in the transaction's
    /// snapshot.
    #[error("index {0} is not ready")]
    IndexNotReady(IndexId),
    /// A write or an index build broke an index's rules. Nothing was written
    /// for the document concerned.
    #[error(transparent)]
    Index(#[from] IndexError),
}

/// Why an index rejected a document, or an index spec.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum IndexError {
    /// The document's key is already owned by another live document.
    #[error("duplicate key in unique index '{name}'")]
    DuplicateKey {
        index: IndexId,
        name: String,
        /// The conflicting key, from the document being written: one value
        /// per indexed field. `None` is a missing field (only without
        /// `missing_as_null`, which reports it as `Null`).
        values: Vec<(DocumentPath, Option<Value>)>,
        /// The document that owns the key.
        existing: DocumentId,
    },
    /// More than one of a compound index's fields holds an array in one
    /// document.
    #[error("index '{name}': more than one indexed field holds an array")]
    ParallelArrays { index: IndexId, name: String },
    /// A value the key encoding doesn't cover.
    #[error("index '{name}': can't index a value of type {element_type:?} at '{path}'")]
    UnsupportedType {
        index: IndexId,
        name: String,
        path: DocumentPath,
        element_type: ElementType,
    },
    /// An array before the last step of an indexed path. Which values such a
    /// path reaches isn't settled yet, so it is refused rather than guessed.
    #[error("index '{name}': can't index '{path}' through an array")]
    ArrayInPath {
        index: IndexId,
        name: String,
        path: DocumentPath,
    },
    /// An index spec that can't be created.
    #[error("invalid index spec: {0}")]
    InvalidSpec(String),
}
