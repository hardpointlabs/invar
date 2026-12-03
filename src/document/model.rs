//! The value model: BSON documents and values, and opaque document ids.

use bytes::Bytes;

pub use bson::{Bson as Value, Document};

/// Identifies a document within a collection. Opaque to the crate: the host
/// decides what it means (for Redis it is the key name). It is not part of
/// the document body.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DocumentId(Bytes);

impl DocumentId {
    pub fn new(id: impl Into<Bytes>) -> Self {
        Self(id.into())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl From<&[u8]> for DocumentId {
    fn from(id: &[u8]) -> Self {
        Self(Bytes::copy_from_slice(id))
    }
}

impl From<Vec<u8>> for DocumentId {
    fn from(id: Vec<u8>) -> Self {
        Self(Bytes::from(id))
    }
}

impl AsRef<[u8]> for DocumentId {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}
