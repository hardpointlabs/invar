//! Where docdb keeps documents in the key-value store.
//!
//! A namespace is a database and a collection in it, written `<db>.<coll>`
//! on the wire. Each maps to a [`Keyspace`]:
//!
//! ```text
//! base     = 'D' ++ len(db): u16 BE ++ db ++ len(coll): u16 BE ++ coll
//! records  = base ++ 'r'      record key = records ++ encoded _id
//! internal = base ++ 'i'      (reserved for the collection's indexes)
//! ```
//!
//! The leading `D` keeps docdb's keys apart from Redis's (`<db>:`, `-<db>:`,
//! `+<db>:`), and the length prefixes make one namespace's prefix never a
//! prefix of another's. A database's keys all start with
//! `'D' ++ len(db) ++ db`.
//!
//! Store-wide state lives under a key class of its own, `S`, so that
//! dropping a database or collection never touches it and the walks over `D`
//! never see it:
//!
//! ```text
//! 'S' ++ "insertion"          the insertion number counter's high-water mark
//! 'S' ++ "transaction" ++ id   the number (i64 BE) of the last transaction
//!                              that session `id` committed; expires
//! ```
//!
//! # What exists
//!
//! There is no catalog of databases: they are found from the keys.
//!
//! * A collection exists if any key sits under its base: a document under
//!   `records`, or the collection record under `internal` (the `document`
//!   crate's `I ++ 00`, written when the collection is first inserted into, so
//!   that it outlives its last document).
//! * A database exists if it has a collection. Dropping its last collection
//!   drops the database.
//!
//! [`list_databases`] and [`list_collections`] walk the keys, hopping from one
//! name to the next with a range scan that starts past the previous name's
//! whole prefix, so they read one key per name rather than every document.
//! Dropping removes everything under a collection's two prefixes, or under a
//! database's, in one transaction.
//!
//! A document's key is its `_id`, encoded so that `_id` values that compare
//! equal get the same key: numbers are keyed by value, so `1`, `1.0` and
//! `NumberLong(1)` are one id (see [`encode_id`]).

use std::ops::Bound;

use bson::{Bson, Document};
use document::{DocumentId, Keyspace};
use kv::kv::Tx;

use crate::error::{CommandError, ErrorCode};

const KEY_CLASS: u8 = b'D';
const RECORDS: u8 = b'r';
const INTERNAL: u8 = b'i';

/// The key of the store's insertion number counter (see
/// [`document::insertion::StoreInsertionNumbers`]).
pub const INSERTION_COUNTER_KEY: &[u8] = b"Sinsertion";

/// The key of a session's record of its last committed transaction (see
/// [`crate::transaction`]).
pub fn transaction_key(session: &[u8; 16]) -> Vec<u8> {
    [b"Stransaction", &session[..]].concat()
}

/// Metadata byte on every docdb record.
pub const RECORD_META: u8 = 1;

/// A database and collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Namespace {
    pub db: String,
    pub collection: String,
}

impl Namespace {
    /// Validates the names: neither may be empty or contain NUL, and the
    /// database name may not contain `.`, since `<db>.<coll>` is split at the
    /// first one.
    pub fn new(db: &str, collection: &str) -> Result<Self, CommandError> {
        let bad = |what: &str| {
            Err(CommandError::new(
                ErrorCode::BadValue,
                format!("invalid {what} name: '{db}.{collection}'"),
            ))
        };
        if db.is_empty() || db.contains(['.', '\0']) || db.len() > u16::MAX as usize {
            return bad("database");
        }
        if collection.is_empty()
            || collection.contains('\0')
            || collection.len() > u16::MAX as usize
        {
            return bad("collection");
        }
        Ok(Self {
            db: db.to_string(),
            collection: collection.to_string(),
        })
    }

    /// `<db>.<coll>`, as cursor replies report it.
    pub fn full_name(&self) -> String {
        format!("{}.{}", self.db, self.collection)
    }

    pub fn keyspace(&self) -> Keyspace {
        let base = name_prefix(&[&self.db, &self.collection]);
        Keyspace {
            records: [&base[..], &[RECORDS]].concat(),
            internal: [&base[..], &[INTERNAL]].concat(),
            record_meta: RECORD_META,
        }
    }
}

/// `'D'` followed by each name, length-prefixed: a database's prefix for one
/// name, a collection's base for two.
fn name_prefix(names: &[&str]) -> Vec<u8> {
    let mut prefix = vec![KEY_CLASS];
    for name in names {
        prefix.extend_from_slice(&(name.len() as u16).to_be_bytes());
        prefix.extend_from_slice(name.as_bytes());
    }
    prefix
}

/// The names of every database that has a collection, sorted.
pub async fn list_databases(tx: &dyn Tx) -> Result<Vec<String>, CommandError> {
    names_under(tx, &[KEY_CLASS]).await
}

/// The names of the collections in a database, sorted.
pub async fn list_collections(tx: &dyn Tx, db: &str) -> Result<Vec<String>, CommandError> {
    names_under(tx, &name_prefix(&[db])).await
}

/// The distinct length-prefixed names that follow `prefix` in the keyspace.
async fn names_under(tx: &dyn Tx, prefix: &[u8]) -> Result<Vec<String>, CommandError> {
    let corrupt =
        |what: &str| CommandError::new(ErrorCode::InternalError, format!("corrupt key: {what}"));
    let end = prefix_end(prefix);
    let end_bound = match &end {
        Some(end) => Bound::Excluded(end.as_slice()),
        None => Bound::Unbounded,
    };
    let mut names = vec![];
    let mut from = prefix.to_vec();
    loop {
        let mut iter = tx
            .new_range_iterator(Bound::Included(from.as_slice()), end_bound)
            .await?;
        let found = iter.next().await;
        let key = iter.item().map(|item| item.key().to_vec());
        let failed = iter.err().cloned();
        iter.close().await?;
        if let Some(e) = failed {
            return Err(e.into());
        }
        let Some(key) = key.filter(|_| found) else {
            // Keys order names by length first; clients get them by value.
            names.sort();
            return Ok(names);
        };
        let rest = key
            .strip_prefix(prefix)
            .ok_or_else(|| corrupt("outside prefix"))?;
        let len = rest
            .get(..2)
            .map(|b| u16::from_be_bytes([b[0], b[1]]) as usize)
            .ok_or_else(|| corrupt("truncated name length"))?;
        let name = rest
            .get(2..2 + len)
            .ok_or_else(|| corrupt("truncated name"))?;
        names.push(String::from_utf8(name.to_vec()).map_err(|_| corrupt("name is not UTF-8"))?);
        // Everything under this name is skipped: the next hop starts after it.
        from = prefix_end(&key[..prefix.len() + 2 + len])
            .ok_or_else(|| corrupt("name is all 0xFF"))?;
    }
}

/// The smallest key greater than every key starting with `prefix`.
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// Type tags of encoded `_id`s.
mod tag {
    pub const NULL: u8 = 0x05;
    pub const INTEGER: u8 = 0x10;
    pub const DOUBLE: u8 = 0x11;
    pub const STRING: u8 = 0x20;
    pub const DOCUMENT: u8 = 0x30;
    pub const BINARY: u8 = 0x40;
    pub const OBJECT_ID: u8 = 0x50;
    pub const BOOLEAN: u8 = 0x60;
    pub const DATE_TIME: u8 = 0x70;
    pub const TIMESTAMP: u8 = 0x80;
}

/// 2^63, the first double too large for an `i64`.
const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;

/// The record key for an `_id`: a type tag, then the value.
///
/// Integers, and doubles with an integral value that fits in an `i64`, are
/// keyed as that `i64`; other doubles by their bits (one key for every NaN).
/// An embedded document is keyed by its BSON bytes, so its field order and
/// number types matter. Arrays, and types that can't be compared for
/// equality without more machinery (decimal128, regular expressions,
/// JavaScript, min/max key and the deprecated types) can't be ids.
pub fn encode_id(id: &Bson) -> Result<DocumentId, CommandError> {
    let mut out = Vec::with_capacity(16);
    match id {
        Bson::Null => out.push(tag::NULL),
        Bson::Int32(i) => integer(&mut out, *i as i64),
        Bson::Int64(i) => integer(&mut out, *i),
        Bson::Double(f) => {
            if f.fract() == 0.0 && *f >= -TWO_POW_63 && *f < TWO_POW_63 {
                // Exact: the value is integral and in range. -0.0 becomes 0.
                integer(&mut out, *f as i64);
            } else {
                let bits = if f.is_nan() {
                    f64::NAN.to_bits()
                } else {
                    f.to_bits()
                };
                out.push(tag::DOUBLE);
                out.extend_from_slice(&bits.to_be_bytes());
            }
        }
        Bson::String(s) => {
            out.push(tag::STRING);
            out.extend_from_slice(s.as_bytes());
        }
        Bson::Document(d) => {
            out.push(tag::DOCUMENT);
            d.to_writer(&mut out)
                .map_err(|e| CommandError::new(ErrorCode::BadValue, format!("invalid _id: {e}")))?;
        }
        Bson::Binary(b) => {
            out.push(tag::BINARY);
            out.push(u8::from(b.subtype));
            out.extend_from_slice(&b.bytes);
        }
        Bson::ObjectId(oid) => {
            out.push(tag::OBJECT_ID);
            out.extend_from_slice(&oid.bytes());
        }
        Bson::Boolean(b) => {
            out.push(tag::BOOLEAN);
            out.push(*b as u8);
        }
        Bson::DateTime(dt) => {
            out.push(tag::DATE_TIME);
            out.extend_from_slice(&dt.timestamp_millis().to_be_bytes());
        }
        Bson::Timestamp(ts) => {
            out.push(tag::TIMESTAMP);
            out.extend_from_slice(&ts.time.to_be_bytes());
            out.extend_from_slice(&ts.increment.to_be_bytes());
        }
        other => {
            return Err(CommandError::new(
                ErrorCode::BadValue,
                format!("_id cannot be of type {:?}", other.element_type()),
            ))
        }
    }
    Ok(DocumentId::from(out))
}

fn integer(out: &mut Vec<u8>, i: i64) {
    out.push(tag::INTEGER);
    out.extend_from_slice(&i.to_be_bytes());
}

/// Whether an `_id` equality filter on this value can be answered by
/// fetching the one key [`encode_id`] gives it. True for the scalar types,
/// whose key equality is exactly filter equality. Not for documents, whose
/// keys depend on field order and number types where filter equality doesn't.
pub fn id_lookup_is_exact(id: &Bson) -> bool {
    matches!(
        id,
        Bson::Null
            | Bson::Int32(_)
            | Bson::Int64(_)
            | Bson::Double(_)
            | Bson::String(_)
            | Bson::Binary(_)
            | Bson::ObjectId(_)
            | Bson::Boolean(_)
            | Bson::DateTime(_)
            | Bson::Timestamp(_)
    )
}

/// The document to store for an insert: `_id` first, generating an ObjectId
/// when there is none. Returns the encoded id with it.
pub fn prepare_insert(doc: &Document) -> Result<(DocumentId, Document), CommandError> {
    let id = match doc.get("_id") {
        Some(id) => id.clone(),
        None => Bson::ObjectId(crate::oid::generate()),
    };
    let key = encode_id(&id)?;
    if matches!(doc.keys().next(), Some(k) if k == "_id") {
        return Ok((key, doc.clone()));
    }
    let mut out = Document::new();
    out.insert("_id", id);
    for (k, v) in doc {
        if k != "_id" {
            out.insert(k.clone(), v.clone());
        }
    }
    Ok((key, out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{doc, oid::ObjectId, spec::BinarySubtype, Binary, Timestamp};

    #[test]
    fn keyspace_layout() {
        let ks = Namespace::new("app", "users").unwrap().keyspace();
        assert_eq!(ks.records, b"D\x00\x03app\x00\x05usersr".to_vec());
        assert_eq!(ks.internal, b"D\x00\x03app\x00\x05usersi".to_vec());
        assert_eq!(ks.record_meta, RECORD_META);
    }

    #[test]
    fn namespaces_do_not_share_prefixes() {
        let names = [
            ("a", "bc"),
            ("ab", "c"),
            ("a", "b"),
            ("a", "b.c"),
            ("a", "br"),
        ];
        for (i, a) in names.iter().enumerate() {
            for (j, b) in names.iter().enumerate() {
                if i == j {
                    continue;
                }
                let (a, b) = (
                    Namespace::new(a.0, a.1).unwrap().keyspace(),
                    Namespace::new(b.0, b.1).unwrap().keyspace(),
                );
                assert!(!b.records.starts_with(&a.records), "{a:?} / {b:?}");
                assert!(!b.internal.starts_with(&a.records), "{a:?} / {b:?}");
            }
        }
    }

    async fn put(tx: &dyn Tx, db: &str, coll: &str) {
        let ks = Namespace::new(db, coll).unwrap().keyspace();
        let c = document::Collection::open(ks, std::sync::Arc::new(document::NoInsertionNumbers));
        c.create(tx).await.unwrap();
        // The same id again is fine here: only that the collection exists matters.
        let _ = c
            .insert(tx, &DocumentId::from(&b"x"[..]), Document::new())
            .await;
    }

    #[tokio::test]
    async fn lists_what_exists() {
        use kv::kv::{KeyValueStore, TxIsolation};
        let store = kv::slate::SlateDb::in_memory().await.unwrap();
        let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        assert!(list_databases(&*tx).await.unwrap().is_empty());
        for (db, coll) in [
            ("b", "z"),
            ("a", "yy"),
            ("a", "x"),
            ("a", "x.sub"),
            ("ab", "x"),
        ] {
            put(&*tx, db, coll).await;
        }
        // Two documents in one collection are still one name.
        put(&*tx, "b", "z").await;
        // A neighbouring key class is not docdb's.
        tx.set(kv::kv::Entry::new(b"E\x00\x01q".to_vec(), vec![]))
            .unwrap();
        assert_eq!(list_databases(&*tx).await.unwrap(), ["a", "ab", "b"]);
        assert_eq!(
            list_collections(&*tx, "a").await.unwrap(),
            ["x", "x.sub", "yy"]
        );
        assert_eq!(list_collections(&*tx, "ab").await.unwrap(), ["x"]);
        assert!(list_collections(&*tx, "nope").await.unwrap().is_empty());
        tx.discard();
    }

    #[test]
    fn validates_names() {
        assert!(Namespace::new("app", "a.b").is_ok());
        assert_eq!(
            Namespace::new("app", "users").unwrap().full_name(),
            "app.users"
        );
        for (db, coll) in [
            ("", "c"),
            ("a.b", "c"),
            ("a\0", "c"),
            ("a", ""),
            ("a", "c\0"),
        ] {
            assert!(Namespace::new(db, coll).is_err(), "{db:?}.{coll:?}");
        }
    }

    #[test]
    fn equal_numbers_share_a_key() {
        let one = encode_id(&Bson::Int32(1)).unwrap();
        assert_eq!(encode_id(&Bson::Int64(1)).unwrap(), one);
        assert_eq!(encode_id(&Bson::Double(1.0)).unwrap(), one);
        assert_ne!(encode_id(&Bson::Double(1.5)).unwrap(), one);
        assert_eq!(
            encode_id(&Bson::Double(-0.0)).unwrap(),
            encode_id(&Bson::Int32(0)).unwrap()
        );
        assert_eq!(
            encode_id(&Bson::Double(f64::NAN)).unwrap(),
            encode_id(&Bson::Double(-f64::NAN)).unwrap()
        );
        // 2^63 doesn't fit an i64, so it's keyed as a double.
        assert_ne!(
            encode_id(&Bson::Double(TWO_POW_63)).unwrap(),
            encode_id(&Bson::Int64(i64::MAX)).unwrap()
        );
        assert_eq!(
            encode_id(&Bson::Double(-TWO_POW_63)).unwrap(),
            encode_id(&Bson::Int64(i64::MIN)).unwrap()
        );
    }

    #[test]
    fn distinct_types_get_distinct_keys() {
        let ids = [
            Bson::Null,
            Bson::Int32(1),
            Bson::Double(1.5),
            Bson::String("1".into()),
            Bson::Document(doc! {"a": 1}),
            Bson::Binary(Binary {
                subtype: BinarySubtype::Generic,
                bytes: vec![1],
            }),
            Bson::ObjectId(ObjectId::from_bytes([1; 12])),
            Bson::Boolean(true),
            Bson::DateTime(bson::DateTime::from_millis(1)),
            Bson::Timestamp(Timestamp {
                time: 1,
                increment: 1,
            }),
        ];
        let keys: std::collections::HashSet<_> =
            ids.iter().map(|id| encode_id(id).unwrap()).collect();
        assert_eq!(keys.len(), ids.len());
    }

    #[test]
    fn rejects_unsupported_ids() {
        for id in [
            Bson::Array(vec![]),
            Bson::Decimal128(bson::Decimal128::from_bytes([0; 16])),
            Bson::MinKey,
            Bson::Undefined,
        ] {
            assert!(encode_id(&id).is_err(), "{id:?}");
        }
    }

    #[test]
    fn insert_puts_id_first() {
        let (key, doc) = prepare_insert(&doc! {"a": 1, "_id": 7, "b": 2}).unwrap();
        assert_eq!(doc, doc! {"_id": 7, "a": 1, "b": 2});
        assert_eq!(doc.keys().next().unwrap(), "_id");
        assert_eq!(key, encode_id(&Bson::Int32(7)).unwrap());

        let (_, kept) = prepare_insert(&doc! {"_id": "x", "a": 1}).unwrap();
        assert_eq!(kept, doc! {"_id": "x", "a": 1});

        let (key, generated) = prepare_insert(&doc! {"a": 1}).unwrap();
        let id = generated.get_object_id("_id").unwrap();
        assert_eq!(generated.keys().collect::<Vec<_>>(), ["_id", "a"]);
        assert_eq!(key, encode_id(&Bson::ObjectId(id)).unwrap());
    }
}
