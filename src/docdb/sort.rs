//! `find`'s `sort`: `{ <path>: 1 | -1, ... }`.
//!
//! Documents are ordered by each path in turn, ascending (`1`) or descending
//! (`-1`). Values order by BSON type first, then within the type:
//!
//! ```text
//! MinKey < null (and a missing field) < numbers < strings < documents
//!   < arrays < binary < ObjectIds < booleans < dates < timestamps
//!   < regular expressions < JavaScript < MaxKey
//! ```
//!
//! * Numbers compare by value whatever their BSON type, as in filters. NaN
//!   is below every number.
//! * Strings compare bytewise (no collation).
//! * A missing field sorts as `null`.
//! * A path that resolves to an array sorts by the array's smallest element
//!   when ascending and its largest when descending; an empty array sorts
//!   below `null`. Paths don't descend into arrays (see [`crate::filter`]).
//! * Documents compare field by field (type, then name, then value), arrays
//!   element by element; the shorter of two otherwise equal ones is first.
//! * Documents that tie keep their key order (the sort is stable).
//!
//! Not supported, and rejected: `$meta` and `$natural`, and sorting on
//! decimal128 values, which don't compare with the other numbers here.

use std::cmp::Ordering;

use bson::{Bson, Document};

use crate::error::{CommandError, ErrorCode};
use crate::filter::{compare_numbers, number, FieldPath};

/// A parsed sort specification. Never empty.
#[derive(Debug, Clone, PartialEq)]
pub struct SortSpec {
    keys: Vec<(FieldPath, bool)>,
}

fn bad(message: impl Into<String>) -> CommandError {
    CommandError::new(ErrorCode::BadValue, message)
}

impl SortSpec {
    /// Parses a sort document. `None` for an empty one, which means no sort.
    pub fn parse(spec: &Document) -> Result<Option<Self>, CommandError> {
        let mut keys = vec![];
        for (path, direction) in spec {
            let ascending = match direction {
                Bson::Int32(1) | Bson::Int64(1) => true,
                Bson::Int32(-1) | Bson::Int64(-1) => false,
                Bson::Double(f) if *f == 1.0 => true,
                Bson::Double(f) if *f == -1.0 => false,
                Bson::Document(d) if d.contains_key("$meta") => {
                    return Err(bad("sort option '$meta' is not supported"))
                }
                _ => return Err(bad("bad sort specification: directions must be 1 or -1")),
            };
            let parsed =
                FieldPath::parse(path).map_err(|e| bad(format!("bad sort specification: {e}")))?;
            keys.push((parsed, ascending));
        }
        Ok((!keys.is_empty()).then_some(Self { keys }))
    }

    /// The values `doc` is ordered by, for use with [`SortSpec::compare`].
    pub fn key(&self, doc: &Document) -> Result<SortKey, CommandError> {
        let mut values = Vec::with_capacity(self.keys.len());
        for (path, ascending) in &self.keys {
            let value = match path.resolve(doc) {
                None => Bson::Null,
                Some(Bson::Array(items)) => match extreme(items, *ascending) {
                    Some(v) => v.clone(),
                    None => Bson::Undefined,
                },
                Some(v) => v.clone(),
            };
            if contains_decimal(&value) {
                return Err(bad(format!("can't sort on decimal128 values ('{path}')")));
            }
            values.push(value);
        }
        Ok(SortKey(values))
    }

    pub fn compare(&self, a: &SortKey, b: &SortKey) -> Ordering {
        for (((_, ascending), x), y) in self.keys.iter().zip(&a.0).zip(&b.0) {
            let ord = compare_values(x, y);
            if ord != Ordering::Equal {
                return if *ascending { ord } else { ord.reverse() };
            }
        }
        Ordering::Equal
    }
}

/// A document's sort values, one per sort path.
#[derive(Debug, Clone)]
pub struct SortKey(Vec<Bson>);

/// The smallest (or largest) element, by sort order.
fn extreme(items: &[Bson], smallest: bool) -> Option<&Bson> {
    let mut best: Option<&Bson> = None;
    for item in items {
        best = match best {
            Some(b) => {
                let ord = compare_values(item, b);
                if (smallest && ord == Ordering::Less) || (!smallest && ord == Ordering::Greater) {
                    Some(item)
                } else {
                    Some(b)
                }
            }
            None => Some(item),
        };
    }
    best
}

fn contains_decimal(v: &Bson) -> bool {
    match v {
        Bson::Decimal128(_) => true,
        Bson::Array(items) => items.iter().any(contains_decimal),
        Bson::Document(d) => d.values().any(contains_decimal),
        _ => false,
    }
}

/// Position of a value's type in the sort order. `Undefined` (an empty array's
/// key here) sorts below null.
fn rank(v: &Bson) -> u8 {
    match v {
        Bson::MinKey => 0,
        Bson::Undefined => 1,
        Bson::Null => 2,
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Decimal128(_) => 3,
        Bson::String(_) | Bson::Symbol(_) => 4,
        Bson::Document(_) => 5,
        Bson::Array(_) => 6,
        Bson::Binary(_) => 7,
        Bson::ObjectId(_) => 8,
        Bson::Boolean(_) => 9,
        Bson::DateTime(_) => 10,
        Bson::Timestamp(_) => 11,
        Bson::RegularExpression(_) => 12,
        Bson::DbPointer(_) => 13,
        Bson::JavaScriptCode(_) => 14,
        Bson::JavaScriptCodeWithScope(_) => 15,
        Bson::MaxKey => 16,
    }
}

/// A total order over BSON values.
fn compare_values(a: &Bson, b: &Bson) -> Ordering {
    let (ra, rb) = (rank(a), rank(b));
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        (Bson::String(x) | Bson::Symbol(x), Bson::String(y) | Bson::Symbol(y)) => {
            x.as_bytes().cmp(y.as_bytes())
        }
        (Bson::Document(x), Bson::Document(y)) => {
            for ((kx, vx), (ky, vy)) in x.iter().zip(y.iter()) {
                let ord = rank(vx)
                    .cmp(&rank(vy))
                    .then_with(|| kx.as_bytes().cmp(ky.as_bytes()))
                    .then_with(|| compare_values(vx, vy));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        (Bson::Array(x), Bson::Array(y)) => {
            for (vx, vy) in x.iter().zip(y) {
                let ord = compare_values(vx, vy);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            x.len().cmp(&y.len())
        }
        (Bson::Binary(x), Bson::Binary(y)) => x
            .bytes
            .len()
            .cmp(&y.bytes.len())
            .then_with(|| u8::from(x.subtype).cmp(&u8::from(y.subtype)))
            .then_with(|| x.bytes.cmp(&y.bytes)),
        (Bson::ObjectId(x), Bson::ObjectId(y)) => x.bytes().cmp(&y.bytes()),
        (Bson::Boolean(x), Bson::Boolean(y)) => x.cmp(y),
        (Bson::DateTime(x), Bson::DateTime(y)) => x.timestamp_millis().cmp(&y.timestamp_millis()),
        (Bson::Timestamp(x), Bson::Timestamp(y)) => {
            (x.time, x.increment).cmp(&(y.time, y.increment))
        }
        (Bson::RegularExpression(x), Bson::RegularExpression(y)) => x
            .pattern
            .as_str()
            .as_bytes()
            .cmp(y.pattern.as_str().as_bytes())
            .then_with(|| {
                x.options
                    .as_str()
                    .as_bytes()
                    .cmp(y.options.as_str().as_bytes())
            }),
        (Bson::JavaScriptCode(x), Bson::JavaScriptCode(y)) => x.as_bytes().cmp(y.as_bytes()),
        _ => match (number(a), number(b)) {
            (Some(x), Some(y)) => compare_numbers(x, y),
            // Same rank, no further order: MinKey, null, MaxKey, and the
            // deprecated types.
            _ => Ordering::Equal,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{doc, oid::ObjectId, Decimal128};

    fn spec(d: Document) -> SortSpec {
        SortSpec::parse(&d).unwrap().unwrap()
    }

    /// The `_id`s of `docs` in sorted order.
    fn sorted(spec: &SortSpec, docs: &[Document]) -> Vec<i32> {
        let mut keyed: Vec<_> = docs
            .iter()
            .map(|d| (spec.key(d).unwrap(), d.get_i32("_id").unwrap()))
            .collect();
        keyed.sort_by(|a, b| spec.compare(&a.0, &b.0));
        keyed.into_iter().map(|(_, id)| id).collect()
    }

    #[test]
    fn parses_directions() {
        assert!(SortSpec::parse(&doc! {}).unwrap().is_none());
        assert!(SortSpec::parse(&doc! {"a": 1, "b.c": -1_i64, "d": 1.0})
            .unwrap()
            .is_some());
        for bad in [
            doc! {"a": 0},
            doc! {"a": 2},
            doc! {"a": "asc"},
            doc! {"a": true},
            doc! {"a": {"$meta": "textScore"}},
            doc! {"$natural": 1},
            doc! {"a..b": 1},
        ] {
            assert!(SortSpec::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn orders_types_then_values() {
        let docs = [
            doc! {"_id": 1, "v": true},
            doc! {"_id": 2, "v": "b"},
            doc! {"_id": 3, "v": 2},
            doc! {"_id": 4},
            doc! {"_id": 5, "v": ObjectId::from_bytes([1; 12])},
            doc! {"_id": 6, "v": 1.5},
            doc! {"_id": 7, "v": {"a": 1}},
            doc! {"_id": 8, "v": [1]},
            doc! {"_id": 9, "v": bson::DateTime::from_millis(5)},
            doc! {"_id": 10, "v": "a"},
            doc! {"_id": 11, "v": f64::NAN},
            doc! {"_id": 12, "v": Bson::Null},
            doc! {"_id": 13, "v": bson::Timestamp { time: 1, increment: 1 }},
        ];
        // null and missing tie, and keep their input order. `[1]` sorts by its
        // element, so among the numbers.
        assert_eq!(
            sorted(&spec(doc! {"v": 1}), &docs),
            [4, 12, 11, 8, 6, 3, 10, 2, 7, 5, 1, 9, 13]
        );
        assert_eq!(
            sorted(&spec(doc! {"v": -1}), &docs),
            [13, 9, 1, 5, 7, 2, 10, 3, 6, 8, 11, 4, 12]
        );
    }

    #[test]
    fn numbers_compare_across_types() {
        let docs = [
            doc! {"_id": 1, "v": 2_i64},
            doc! {"_id": 2, "v": 1.5},
            doc! {"_id": 3, "v": 1},
            doc! {"_id": 4, "v": 2.0},
        ];
        // 2 and 2.0 tie: stable.
        assert_eq!(sorted(&spec(doc! {"v": 1}), &docs), [3, 2, 1, 4]);
    }

    #[test]
    fn several_keys_and_directions() {
        let docs = [
            doc! {"_id": 1, "a": 1, "b": 1},
            doc! {"_id": 2, "a": 2, "b": 1},
            doc! {"_id": 3, "a": 1, "b": 2},
            doc! {"_id": 4, "a": 2, "b": 2},
        ];
        assert_eq!(sorted(&spec(doc! {"a": 1, "b": -1}), &docs), [3, 1, 4, 2]);
        assert_eq!(sorted(&spec(doc! {"b": 1, "a": -1}), &docs), [2, 1, 4, 3]);
    }

    #[test]
    fn dotted_paths() {
        let docs = [
            doc! {"_id": 1, "a": {"b": 2}},
            doc! {"_id": 2, "a": {"b": 1}},
            doc! {"_id": 3, "a": 7},
            doc! {"_id": 4, "a": {}},
        ];
        assert_eq!(sorted(&spec(doc! {"a.b": 1}), &docs), [3, 4, 2, 1]);
    }

    #[test]
    fn arrays_sort_by_an_element() {
        let docs = [
            doc! {"_id": 1, "v": [5, 1]},
            doc! {"_id": 2, "v": [3]},
            doc! {"_id": 3, "v": []},
            doc! {"_id": 4},
            doc! {"_id": 5, "v": [9, 0]},
        ];
        // Smallest elements 1, 3, 0; largest 5, 3, 9. Empty is below null.
        assert_eq!(sorted(&spec(doc! {"v": 1}), &docs), [3, 4, 5, 1, 2]);
        assert_eq!(sorted(&spec(doc! {"v": -1}), &docs), [5, 1, 2, 4, 3]);
    }

    #[test]
    fn documents_and_arrays_compare_structurally() {
        assert_eq!(
            compare_values(&bson::bson!({"a": 1}), &bson::bson!({"a": 2})),
            Ordering::Less
        );
        assert_eq!(
            compare_values(&bson::bson!({"a": 1}), &bson::bson!({"a": 1, "b": 0})),
            Ordering::Less
        );
        // Field name before value when the types match.
        assert_eq!(
            compare_values(&bson::bson!({"a": 9}), &bson::bson!({"b": 1})),
            Ordering::Less
        );
        assert_eq!(
            compare_values(&bson::bson!([1, 2]), &bson::bson!([1, 3])),
            Ordering::Less
        );
        assert_eq!(
            compare_values(&bson::bson!([1]), &bson::bson!([1, 0])),
            Ordering::Less
        );
    }

    #[test]
    fn decimal128_is_rejected() {
        let s = spec(doc! {"v": 1});
        let d = doc! {"v": Decimal128::from_bytes([0; 16])};
        assert!(s.key(&d).is_err());
        assert!(s
            .key(&doc! {"v": [Decimal128::from_bytes([0; 16])]})
            .is_err());
    }

    // ---- index order agrees with sort order ----
    //
    // A planner may let an index stand in for a sort only if reading the
    // index in key order, keeping each document at its first entry, gives
    // the order `SortSpec` gives. These tests hold the index key encoding
    // (`document::index::encoding`) and multikey extraction to that.

    use bson::{spec::BinarySubtype, Binary, Timestamp};
    use document::index::encoding::encode_value;
    use document::{
        Collection, CreateIndex, Direction, DocumentId, DocumentPath, IndexField, IndexOptions,
        IndexSpec, Keyspace,
    };
    use kv::kv::{KeyValueStore, TxIsolation};

    /// xorshift64*: deterministic values without a dependency.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        fn pick<T: Copy>(&mut self, items: &[T]) -> T {
            items[self.below(items.len() as u64) as usize]
        }
    }

    fn small_string(r: &mut Rng) -> String {
        (0..r.below(3))
            .map(|_| r.pick(&['\0', 'a', 'b', 'é']))
            .collect()
    }

    /// A value of a type an index can hold. Few distinct values per type,
    /// so that ties and near-ties are common.
    fn indexable(r: &mut Rng, depth: u32) -> Bson {
        let kinds = if depth >= 2 { 11 } else { 13 };
        match r.below(kinds) {
            0 => Bson::Null,
            1 => Bson::Int32(r.pick(&[-1, 0, 1, 2])),
            2 => Bson::Int64(r.pick(&[1, 2, 1 << 53, (1 << 53) + 1, i64::MIN])),
            3 => Bson::Double(r.pick(&[
                f64::NAN,
                f64::NEG_INFINITY,
                -0.0,
                0.5,
                1.0,
                9_007_199_254_740_992.0,
            ])),
            4 => Bson::String(small_string(r)),
            5 => Bson::Binary(Binary {
                subtype: r.pick(&[BinarySubtype::Generic, BinarySubtype::Uuid]),
                bytes: small_string(r).into_bytes(),
            }),
            6 => Bson::ObjectId(ObjectId::from_bytes([r.below(3) as u8; 12])),
            7 => Bson::Boolean(r.below(2) == 0),
            8 => Bson::DateTime(bson::DateTime::from_millis(r.pick(&[-5, 0, 5]))),
            9 => Bson::Timestamp(Timestamp {
                time: r.below(2) as u32,
                increment: r.below(2) as u32,
            }),
            10 => Bson::Int32(r.below(3) as i32),
            11 => {
                let mut d = Document::new();
                for _ in 0..r.below(3) {
                    d.insert(r.pick(&["a", "b"]), indexable(r, depth + 1));
                }
                Bson::Document(d)
            }
            _ => Bson::Array((0..r.below(3)).map(|_| indexable(r, depth + 1)).collect()),
        }
    }

    fn encoded(v: &Bson) -> Vec<u8> {
        let mut out = vec![];
        encode_value(v, &mut out).unwrap();
        out
    }

    #[test]
    fn index_key_order_is_value_order() {
        let mut r = Rng(0x5EED_50E7);
        let values: Vec<Bson> = (0..500).map(|_| indexable(&mut r, 0)).collect();
        for a in &values {
            for b in &values {
                assert_eq!(
                    encoded(a).cmp(&encoded(b)),
                    compare_values(a, b),
                    "{a:?} vs {b:?}"
                );
            }
        }
    }

    /// The order a multikey index gives, read in key order with each
    /// document kept at its first entry, against the order `SortSpec` gives
    /// documents read in id order (ties keep id order: the sort is stable).
    #[tokio::test]
    async fn reading_an_index_in_key_order_gives_the_sort_order() {
        let store = kv::slate::SlateDb::in_memory().await.unwrap();
        let collection = Collection::open(Keyspace {
            records: b"r:".to_vec(),
            internal: b"i:".to_vec(),
            record_meta: 1,
        });

        let mut r = Rng(0xA110_7E5E);
        let docs: Vec<(u32, Document)> = (0..300)
            .map(|i| {
                let mut d = doc! {"_id": i as i32};
                match r.below(5) {
                    0 => {}
                    1 => {
                        d.insert("v", Bson::Array(vec![]));
                    }
                    2 | 3 => {
                        let items = (0..1 + r.below(3)).map(|_| indexable(&mut r, 1));
                        d.insert("v", Bson::Array(items.collect()));
                    }
                    _ => {
                        d.insert("v", indexable(&mut r, 1));
                    }
                }
                (i, d)
            })
            .collect();
        let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        for (i, d) in &docs {
            let id = DocumentId::from(&i.to_be_bytes()[..]);
            collection.insert(&*tx, &id, d.clone()).await.unwrap();
        }
        tx.commit().await.unwrap();

        let gates = document::CatalogGates::new();
        for (direction, ascending) in [(Direction::Asc, 1), (Direction::Desc, -1)] {
            let gate = gates.write(collection.keyspace()).await;
            let created = collection
                .create_index(
                    &store,
                    &gate,
                    IndexSpec {
                        name: format!("v_{ascending}"),
                        fields: vec![IndexField::new(DocumentPath::fields(["v"]), direction)],
                        options: IndexOptions {
                            unique: false,
                            missing_as_null: true,
                        },
                    },
                )
                .await
                .unwrap();
            drop(gate);
            let CreateIndex::Created(idx) = created else {
                panic!("not created: {created:?}");
            };

            // Non-unique entry keys end with the document id: 4 bytes here.
            let prefix = collection.keyspace().index_entries_prefix(idx);
            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            let mut iter = tx.new_prefix_iterator(&prefix).await.unwrap();
            let mut from_index: Vec<u32> = vec![];
            while iter.next().await {
                let key = iter.item().unwrap().key();
                let id = u32::from_be_bytes(key[key.len() - 4..].try_into().unwrap());
                if !from_index.contains(&id) {
                    from_index.push(id);
                }
            }
            iter.close().await.unwrap();
            tx.discard();

            let s = spec(doc! {"v": ascending});
            let mut keyed: Vec<_> = docs.iter().map(|(i, d)| (s.key(d).unwrap(), *i)).collect();
            keyed.sort_by(|a, b| s.compare(&a.0, &b.0));
            let sorted: Vec<u32> = keyed.into_iter().map(|(_, i)| i).collect();

            assert_eq!(from_index, sorted, "direction {ascending}");
        }
    }
}
