//! The record codec: how one document is stored as one kv value.
//!
//! ```text
//! 01                  record format marker (a byte that cannot start JSON text)
//! <revision: u64 BE>  bumped on every write of the record; used for compare-and-set
//! <BSON document bytes>
//! ```
//!
//! The marker separates records from values written in some earlier format
//! (for Redis, JSON text): anything not starting with the marker is handed
//! back untouched as [`StoredBody::Legacy`] for the host to decode.

use crate::error::Error;
use crate::model::Document;

/// First byte of every record in the current format.
pub const RECORD_FORMAT_MARKER: u8 = 0x01;

const HEADER_LEN: usize = 1 + 8;

/// A decoded record value.
#[derive(Debug, Clone, PartialEq)]
pub enum StoredBody<'a> {
    /// A record in the current format.
    Current { revision: u64, doc: Document },
    /// A value that predates the record format, returned verbatim.
    Legacy(&'a [u8]),
}

/// Encodes `doc` at `revision` as a record value.
pub fn encode(revision: u64, doc: &Document) -> Result<Vec<u8>, Error> {
    let mut out = Vec::with_capacity(HEADER_LEN + 64);
    out.push(RECORD_FORMAT_MARKER);
    out.extend_from_slice(&revision.to_be_bytes());
    doc.to_writer(&mut out)
        .map_err(|e| Error::Codec(e.to_string()))?;
    Ok(out)
}

/// The format version stored in a collection record.
pub const COLLECTION_FORMAT: i32 = 1;

/// The value of a collection record (`I ++ 00`): a BSON document holding the
/// collection's `format`, its `options` (none yet) and the `next_index_id` to
/// hand out.
pub fn encode_collection_record() -> Result<Vec<u8>, Error> {
    encode_collection_record_with(1)
}

/// A collection record whose next index id is `next_index_id`.
pub fn encode_collection_record_with(next_index_id: u32) -> Result<Vec<u8>, Error> {
    let next = i64::from(next_index_id);
    let doc = bson::doc! {
        "format": COLLECTION_FORMAT,
        "options": {},
        // An i32 while it fits, as collection records have always had.
        "next_index_id": match i32::try_from(next) {
            Ok(n) => bson::Bson::Int32(n),
            Err(_) => bson::Bson::Int64(next),
        },
    };
    let mut out = Vec::new();
    doc.to_writer(&mut out)
        .map_err(|e| Error::Codec(e.to_string()))?;
    Ok(out)
}

/// The next index id a collection record holds.
pub fn decode_next_index_id(value: &[u8]) -> Result<u32, Error> {
    let doc = Document::from_reader(value).map_err(|e| corrupt(&e.to_string()))?;
    if doc.get_i32("format").ok() != Some(COLLECTION_FORMAT) {
        return Err(corrupt("unknown collection record format"));
    }
    let next = match doc.get("next_index_id") {
        Some(bson::Bson::Int32(n)) => i64::from(*n),
        Some(bson::Bson::Int64(n)) => *n,
        _ => return Err(corrupt("collection record has no next_index_id")),
    };
    u32::try_from(next).map_err(|_| corrupt("next_index_id out of range"))
}

/// Decodes a record value. The BSON body must account for every byte after
/// the header.
pub fn decode(value: &[u8]) -> Result<StoredBody<'_>, Error> {
    match value.first() {
        None => Err(corrupt("empty value")),
        Some(&RECORD_FORMAT_MARKER) => {
            if value.len() < HEADER_LEN {
                return Err(corrupt("truncated header"));
            }
            let revision = u64::from_be_bytes(value[1..HEADER_LEN].try_into().expect("8 bytes"));
            let body = &value[HEADER_LEN..];
            let declared = body
                .get(..4)
                .map(|b| i32::from_le_bytes(b.try_into().expect("4 bytes")))
                .ok_or_else(|| corrupt("truncated document"))?;
            if usize::try_from(declared).ok() != Some(body.len()) {
                return Err(corrupt("document length does not match the record"));
            }
            let doc = Document::from_reader(body).map_err(|e| corrupt(&e.to_string()))?;
            Ok(StoredBody::Current { revision, doc })
        }
        Some(_) => Ok(StoredBody::Legacy(value)),
    }
}

fn corrupt(reason: &str) -> Error {
    Error::Corrupt {
        reason: reason.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    #[test]
    fn round_trips_revision_and_document() {
        let doc = doc! { "name": "earbuds", "price": 25, "tags": ["audio", "usb"] };
        let bytes = encode(3, &doc).unwrap();
        assert_eq!(
            decode(&bytes).unwrap(),
            StoredBody::Current { revision: 3, doc }
        );
    }

    #[test]
    fn golden_bytes() {
        // {"x": 1} at revision 258.
        let bytes = encode(258, &doc! { "x": 1 }).unwrap();
        assert_eq!(
            bytes,
            [
                0x01, // marker
                0, 0, 0, 0, 0, 0, 1, 2, // revision, big endian
                0x0C, 0, 0, 0, // document length
                0x10, b'x', 0, 1, 0, 0, 0,    // int32 "x": 1
                0x00, // document terminator
            ]
        );
    }

    #[test]
    fn json_text_is_legacy() {
        for legacy in [&b"{\"a\":1}"[..], b"[1]", b"\"s\"", b"1", b"null", b" {}"] {
            assert_eq!(decode(legacy).unwrap(), StoredBody::Legacy(legacy));
        }
    }

    #[test]
    fn rejects_damaged_records() {
        let good = encode(1, &doc! { "a": "b" }).unwrap();
        assert!(decode(&[]).is_err());
        assert!(decode(&good[..5]).is_err());
        assert!(decode(&good[..good.len() - 1]).is_err());
        let mut trailing = good.clone();
        trailing.push(0);
        assert!(decode(&trailing).is_err());
    }
}
