//! Where a collection's data lives in the flat kv keyspace.
//!
//! The host supplies two prefixes; the crate appends fixed suffixes and never
//! writes outside them:
//!
//! ```text
//! R ++ <id>                               -> record
//! I ++ 00                                 -> collection record  (format, options, next_index_id)
//! I ++ 01 ++ <index id: u32 BE>           -> index definition
//! I ++ 02 ++ <index id: u32 BE> ++ <key>  -> index entry
//! I ++ 03 ++ <index id: u32 BE> ++ <claim> -> unique index claim
//! ```

use crate::model::DocumentId;

const COLLECTION_RECORD: u8 = 0x00;
const INDEX_DEFINITION: u8 = 0x01;
const INDEX_ENTRY: u8 = 0x02;
const INDEX_CLAIM: u8 = 0x03;

/// The pair of physical key prefixes a collection is bound to, plus the
/// metadata byte stamped on every record entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Keyspace {
    /// `R`: a record's key is this prefix followed by the document id.
    pub records: Vec<u8>,
    /// `I`: the collection record, index definitions, entries and claims.
    pub internal: Vec<u8>,
    /// Metadata byte on every record entry, so a host that shares the record
    /// prefix with other value types can tell records apart.
    pub record_meta: u8,
}

impl Keyspace {
    /// `R ++ <id>`
    pub fn record_key(&self, id: &DocumentId) -> Vec<u8> {
        let mut key = Vec::with_capacity(self.records.len() + id.as_bytes().len());
        key.extend_from_slice(&self.records);
        key.extend_from_slice(id.as_bytes());
        key
    }

    /// `I ++ 00`
    pub fn collection_key(&self) -> Vec<u8> {
        self.internal_key(COLLECTION_RECORD, &[])
    }

    /// `I ++ 01 ++ <index id>`
    pub fn index_definition_key(&self, index: u32) -> Vec<u8> {
        self.internal_key(INDEX_DEFINITION, &index.to_be_bytes())
    }

    /// `I ++ 01`: the prefix every index definition key starts with.
    pub fn index_definitions_prefix(&self) -> Vec<u8> {
        self.internal_key(INDEX_DEFINITION, &[])
    }

    /// `I ++ 02 ++ <index id>`: the prefix every entry of one index starts
    /// with. An entry key is this prefix followed by the encoded index key.
    pub fn index_entries_prefix(&self, index: u32) -> Vec<u8> {
        self.internal_key(INDEX_ENTRY, &index.to_be_bytes())
    }

    /// `I ++ 03 ++ <index id>`: the prefix every claim of one unique index
    /// starts with.
    pub fn index_claims_prefix(&self, index: u32) -> Vec<u8> {
        self.internal_key(INDEX_CLAIM, &index.to_be_bytes())
    }

    fn internal_key(&self, kind: u8, rest: &[u8]) -> Vec<u8> {
        let mut key = Vec::with_capacity(self.internal.len() + 1 + rest.len());
        key.extend_from_slice(&self.internal);
        key.push(kind);
        key.extend_from_slice(rest);
        key
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keyspace() -> Keyspace {
        Keyspace {
            records: b"0:".to_vec(),
            internal: b"+0:".to_vec(),
            record_meta: 7,
        }
    }

    #[test]
    fn record_key_is_prefix_then_id() {
        assert_eq!(
            keyspace().record_key(&DocumentId::from(&b"p1"[..])),
            b"0:p1".to_vec()
        );
    }

    #[test]
    fn internal_keys_follow_the_layout() {
        let ks = keyspace();
        assert_eq!(ks.collection_key(), b"+0:\x00".to_vec());
        assert_eq!(
            ks.index_definition_key(1),
            b"+0:\x01\x00\x00\x00\x01".to_vec()
        );
        assert_eq!(
            ks.index_entries_prefix(258),
            b"+0:\x02\x00\x00\x01\x02".to_vec()
        );
        assert_eq!(
            ks.index_claims_prefix(258),
            b"+0:\x03\x00\x00\x01\x02".to_vec()
        );
        assert!(ks
            .index_definition_key(9)
            .starts_with(&ks.index_definitions_prefix()));
    }

    #[test]
    fn index_entry_prefixes_of_different_indexes_do_not_overlap() {
        let ks = keyspace();
        let a = ks.index_entries_prefix(1);
        let b = ks.index_entries_prefix(256);
        assert!(!a.starts_with(&b) && !b.starts_with(&a));
    }
}
