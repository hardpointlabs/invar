//! Index scans: the documents an index's entries within some bounds point
//! at, in the index's order (query planning RFC, "Index scan").
//!
//! For each entry in range order the scan reads the owning document's id
//! (the key's suffix for a non-unique index, the value for a unique one),
//! fetches the document, and yields it only if the entry's key is the first
//! of the document's current keys within the bounds. That one check does
//! two jobs:
//!
//! * a **stale** entry (its key is no longer one of the document's keys) is
//!   skipped, so it can't return a document out of order or twice;
//! * a **multikey** document, which has an entry per element within the
//!   bounds, is yielded once, at its first one: no set of seen ids is kept.
//!
//! So within one snapshot every live document with a key within the bounds
//! is yielded exactly once, at its first such key, in index order.
//!
//! An index is only scanned if it is `Ready` in the scan's snapshot. A build
//! commits all of its entries before the index becomes `Ready`, and a drop
//! removes entries and definition together, so such a snapshot holds every
//! entry of the index: reads need no catalog gate.
//!
//! By the `kv` iterator contract a scan in a write transaction sees the
//! entries that transaction wrote before the scan began, and none it writes
//! while the scan is open.

use std::ops::Bound;

use kv::kv::{Error as KvError, KeyValueIterator, Tx};

use crate::collection::{Collection, Stored};
use crate::error::Error;
use crate::index::bounds::{IndexBounds, KeyRanges};
use crate::index::definition::{Direction, IndexDefinition, IndexId, IndexState};
use crate::index::encoding::encoded_len;
use crate::index::owner_of;
use crate::model::DocumentId;

/// A place in an index's order: an entry's key and its document's id.
/// Positions order as the entries do.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntryPosition {
    key: Vec<u8>,
    id: DocumentId,
}

impl EntryPosition {
    /// The position of a document's key (as [`KeyRanges::keys_in`] gives
    /// them) in the index.
    pub fn new(key: Vec<u8>, id: DocumentId) -> Self {
        Self { key, id }
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn id(&self) -> &DocumentId {
        &self.id
    }
}

/// What to scan.
#[derive(Debug, Clone)]
pub struct IndexScanSpec {
    pub index: IndexId,
    pub bounds: IndexBounds,
    /// Start just after this position (a previous [`IndexHit::position`]).
    pub resume_after: Option<EntryPosition>,
}

/// A document the scan found, and where.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexHit {
    pub stored: Stored,
    pub position: EntryPosition,
}

/// What a scan has done so far.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScanCounters {
    /// Entries read.
    pub keys_examined: u64,
    /// Documents fetched.
    pub docs_examined: u64,
    /// Entries whose document is gone or no longer has the key.
    pub stale_skipped: u64,
    /// Entries of a multikey document after its first within the bounds.
    pub duplicates_skipped: u64,
}

/// An in-progress [`Collection::index_scan`]. Call [`IndexScan::close`]
/// when done.
pub struct IndexScan<'a> {
    collection: &'a Collection,
    tx: &'a dyn Tx,
    def: IndexDefinition,
    ranges: KeyRanges,
    /// The entry key prefix of this index.
    prefix: Vec<u8>,
    /// The next range to open.
    next_range: usize,
    /// Keys before this are skipped (the resume point's successor).
    resume_from: Option<Vec<u8>>,
    iter: Option<Box<dyn KeyValueIterator>>,
    counters: ScanCounters,
}

impl Collection {
    /// Scans index `spec.index` within `spec.bounds`, in `tx`'s snapshot.
    /// [`Error::IndexNotReady`] unless the index is `Ready` there.
    pub async fn index_scan<'a>(
        &'a self,
        tx: &'a dyn Tx,
        spec: IndexScanSpec,
    ) -> Result<IndexScan<'a>, Error> {
        let def = match tx
            .get(&self.keyspace().index_definition_key(spec.index))
            .await
        {
            Ok(item) => IndexDefinition::decode(spec.index, item.value())?,
            Err(KvError::KeyNotFound) => return Err(Error::IndexNotReady(spec.index)),
            Err(e) => return Err(e.into()),
        };
        if def.state != IndexState::Ready {
            return Err(Error::IndexNotReady(spec.index));
        }
        let ranges = KeyRanges::new(&def, &spec.bounds)?;
        let prefix = self.keyspace().index_entries_prefix(def.id);
        let resume_from = spec.resume_after.map(|p| {
            let mut key = p.key;
            if !def.options.unique {
                key.extend_from_slice(p.id.as_bytes());
            }
            // The smallest key after the entry's.
            key.push(0);
            key
        });
        Ok(IndexScan {
            collection: self,
            tx,
            def,
            ranges,
            prefix,
            next_range: 0,
            resume_from,
            iter: None,
            counters: ScanCounters::default(),
        })
    }
}

impl IndexScan<'_> {
    /// The index's definition, as read in the scan's snapshot.
    pub fn definition(&self) -> &IndexDefinition {
        &self.def
    }

    pub fn counters(&self) -> ScanCounters {
        self.counters
    }

    /// The next document, or `None` once the bounds are exhausted.
    pub async fn next(&mut self) -> Result<Option<IndexHit>, Error> {
        loop {
            let Some(iter) = self.iter.as_mut() else {
                if !self.open_next_range().await? {
                    return Ok(None);
                }
                continue;
            };
            if !iter.next().await {
                let failed = iter.err().cloned();
                let iter = self.iter.take().expect("iterator is open");
                let mut iter = iter;
                iter.close().await?;
                if let Some(e) = failed {
                    return Err(e.into());
                }
                continue;
            }
            let item = iter.item().expect("iterator has an item after next()");
            self.counters.keys_examined += 1;
            let rest = &item.key()[self.prefix.len()..];
            let (key, id) = if self.def.options.unique {
                (rest.to_vec(), owner_of(item.value())?)
            } else {
                let len = key_len(&self.def, rest)?;
                (rest[..len].to_vec(), DocumentId::from(&rest[len..]))
            };
            let stored = match self.collection.get(self.tx, &id).await {
                Ok(Some(stored)) => stored,
                Ok(None) | Err(Error::WrongType) => {
                    self.counters.stale_skipped += 1;
                    continue;
                }
                Err(e) => return Err(e),
            };
            self.counters.docs_examined += 1;
            let keys = self.ranges.keys_in(&self.def, &stored.doc)?;
            match keys.first() {
                Some(first) if *first == key => {
                    return Ok(Some(IndexHit {
                        stored,
                        position: EntryPosition::new(key, id),
                    }))
                }
                _ if keys.contains(&key) => self.counters.duplicates_skipped += 1,
                _ => self.counters.stale_skipped += 1,
            }
        }
    }

    /// Opens the next range that isn't wholly before the resume point.
    /// Returns false if there are none left.
    async fn open_next_range(&mut self) -> Result<bool, Error> {
        while let Some(range) = self.ranges.ranges().get(self.next_range) {
            self.next_range += 1;
            let mut start = range.start.clone();
            if let Some(resume) = &self.resume_from {
                if range.end.as_ref().is_some_and(|end| end <= resume) {
                    continue;
                }
                if *resume > start {
                    start = resume.clone();
                }
            }
            let start = [self.prefix.as_slice(), &start].concat();
            let end = match &range.end {
                Some(end) => Some([self.prefix.as_slice(), end].concat()),
                None => prefix_end(&self.prefix),
            };
            let end_bound = match &end {
                Some(end) => Bound::Excluded(end.as_slice()),
                None => Bound::Unbounded,
            };
            let iter = self
                .tx
                .new_range_iterator(Bound::Included(start.as_slice()), end_bound)
                .await?;
            self.iter = Some(iter);
            return Ok(true);
        }
        Ok(false)
    }

    pub async fn close(mut self) -> Result<(), Error> {
        match self.iter.take() {
            Some(mut iter) => iter.close().await.map_err(Error::from),
            None => Ok(()),
        }
    }
}

/// The length of the key at the start of a non-unique entry key: its fields'
/// encodings, the rest being the document id.
fn key_len(def: &IndexDefinition, bytes: &[u8]) -> Result<usize, Error> {
    let mut len = 0;
    for field in &def.fields {
        len += encoded_len(&bytes[len..], field.direction == Direction::Desc).ok_or_else(|| {
            Error::Corrupt {
                reason: format!("index {} entry key", def.id),
            }
        })?;
    }
    Ok(len)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::bounds::{Endpoint, FieldBounds, Interval, TypeClass};
    use crate::index::definition::{IndexField, IndexOptions, IndexSpec};
    use crate::index::tests::{collection, created, id, insert, spec, stores, write};
    use crate::model::Document;
    use crate::path::DocumentPath;
    use bson::{doc, Bson};
    use kv::kv::{Entry, KeyValueStore, TxIsolation};

    /// `(_id, counters)` of what a scan of `index` within `bounds` yields.
    async fn scan(
        store: &dyn KeyValueStore,
        index: IndexId,
        bounds: Vec<FieldBounds>,
        resume_after: Option<EntryPosition>,
    ) -> (Vec<(String, EntryPosition)>, ScanCounters) {
        let c = collection();
        let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
        let mut s = c
            .index_scan(
                &*tx,
                IndexScanSpec {
                    index,
                    bounds: IndexBounds { fields: bounds },
                    resume_after,
                },
            )
            .await
            .unwrap();
        let mut out = vec![];
        while let Some(hit) = s.next().await.unwrap() {
            let name = String::from_utf8(hit.stored.id.as_bytes().to_vec()).unwrap();
            out.push((name, hit.position));
        }
        let counters = s.counters();
        s.close().await.unwrap();
        tx.discard();
        (out, counters)
    }

    fn names(hits: &[(String, EntryPosition)]) -> Vec<&str> {
        hits.iter().map(|(n, _)| n.as_str()).collect()
    }

    fn at_least(x: i32) -> FieldBounds {
        FieldBounds::new(vec![Interval {
            start: Endpoint::Value {
                value: Bson::Int32(x),
                inclusive: true,
            },
            end: Endpoint::EndOf(TypeClass::Number),
        }])
    }

    async fn seed(store: &dyn KeyValueStore, docs: &[(&str, Document)]) {
        for (k, d) in docs {
            insert(store, k, d.clone()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn yields_each_document_once_in_index_order() {
        for unique in [false, true] {
            for (name, store, _dir) in stores().await {
                let store = &*store;
                let c = collection();
                let idx = created(&c, store, spec("k", &["k"], unique)).await;
                seed(
                    store,
                    &[
                        ("a", doc! {"k": 7}),
                        ("b", doc! {"k": 2}),
                        ("c", doc! {"k": "s"}),
                        ("d", doc! {"k": 5}),
                        ("e", doc! {}),
                    ],
                )
                .await;
                let (hits, counters) = scan(store, idx, vec![at_least(3)], None).await;
                assert_eq!(names(&hits), ["d", "a"], "{name} unique={unique}");
                assert_eq!(counters.keys_examined, 2, "{name}");
                assert_eq!(counters.docs_examined, 2, "{name}");
                let (hits, _) = scan(store, idx, vec![FieldBounds::all()], None).await;
                assert_eq!(names(&hits), ["e", "b", "d", "a", "c"], "{name}");

                // Resuming after each position gives the rest.
                for (i, (_, position)) in hits.iter().enumerate() {
                    let (rest, _) =
                        scan(store, idx, vec![FieldBounds::all()], Some(position.clone())).await;
                    assert_eq!(names(&rest), names(&hits[i + 1..]), "{name} after {i}");
                }
            }
        }
    }

    #[tokio::test]
    async fn multikey_documents_come_once_at_their_first_key_within_the_bounds() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("k", &["k"], false)).await;
            seed(
                store,
                &[
                    ("a", doc! {"k": [9, 1, 4]}),
                    ("b", doc! {"k": 3}),
                    ("c", doc! {"k": []}),
                    ("d", doc! {"k": [5, 5.0, 6]}),
                ],
            )
            .await;
            let (hits, counters) = scan(store, idx, vec![FieldBounds::all()], None).await;
            // a sorts by its smallest element; c's empty array comes first.
            assert_eq!(names(&hits), ["c", "a", "b", "d"], "{name}");
            assert_eq!(counters.duplicates_skipped, 3, "{name}");
            // Within bounds, a comes at 4, its first key there.
            let (hits, _) = scan(store, idx, vec![at_least(4)], None).await;
            assert_eq!(names(&hits), ["a", "d"], "{name}");
            // Resuming after a's position doesn't return it again at 9.
            let (rest, _) = scan(store, idx, vec![at_least(4)], Some(hits[0].1.clone())).await;
            assert_eq!(names(&rest), ["d"], "{name}");
        }
    }

    #[tokio::test]
    async fn stale_entries_are_skipped() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("k", &["k"], false)).await;
            seed(store, &[("a", doc! {"k": 1}), ("b", doc! {"k": 2})]).await;
            // Entries that writes would have removed: a's old key 0, and
            // one for a document that is gone.
            let prefix = c.keyspace().index_entries_prefix(idx);
            let stale = |k: i32, owner: &str| {
                let mut key = prefix.clone();
                crate::index::encoding::encode_value(&Bson::Int32(k), &mut key).unwrap();
                key.extend_from_slice(owner.as_bytes());
                key
            };
            let (s1, s2) = (stale(0, "a"), stale(3, "gone"));
            write(store, move |tx| {
                Box::pin(async move {
                    tx.set(Entry::new(s1, vec![0]))?;
                    tx.set(Entry::new(s2, vec![0]))?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            let (hits, counters) = scan(store, idx, vec![FieldBounds::all()], None).await;
            assert_eq!(names(&hits), ["a", "b"], "{name}");
            assert_eq!(counters.stale_skipped, 2, "{name}");
            assert_eq!(counters.keys_examined, 4, "{name}");
        }
    }

    #[tokio::test]
    async fn compound_and_descending_indexes() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(
                &c,
                store,
                IndexSpec {
                    name: "gk".into(),
                    fields: vec![
                        IndexField::new(DocumentPath::fields(["g"]), Direction::Asc),
                        IndexField::new(DocumentPath::fields(["k"]), Direction::Desc),
                    ],
                    options: IndexOptions {
                        unique: false,
                        missing_as_null: true,
                    },
                },
            )
            .await;
            seed(
                store,
                &[
                    ("a", doc! {"g": "x", "k": 1}),
                    ("b", doc! {"g": "y", "k": 9}),
                    ("c", doc! {"g": "x", "k": 8}),
                    ("d", doc! {"g": "x", "k": [3, 10]}),
                    ("e", doc! {"g": "x", "k": 4}),
                ],
            )
            .await;
            let x = FieldBounds::new(vec![Interval::point(Bson::String("x".into()))]);
            let (hits, _) = scan(store, idx, vec![x.clone(), at_least(4)], None).await;
            // Descending: d first, at its largest element.
            assert_eq!(names(&hits), ["d", "c", "e"], "{name}");
            let (hits, _) = scan(store, idx, vec![x, FieldBounds::all()], None).await;
            assert_eq!(names(&hits), ["d", "c", "e", "a"], "{name}");
        }
    }

    #[tokio::test]
    async fn only_ready_indexes_are_scanned() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            let r = c
                .index_scan(
                    &*tx,
                    IndexScanSpec {
                        index: 1,
                        bounds: IndexBounds::all(1),
                        resume_after: None,
                    },
                )
                .await;
            assert!(matches!(r, Err(Error::IndexNotReady(1))), "{name}");
            tx.discard();
        }
    }

    #[tokio::test]
    async fn a_scan_sees_its_transactions_earlier_writes_only() {
        for (name, store, _dir) in stores().await {
            let store = &*store;
            let c = collection();
            let idx = created(&c, store, spec("k", &["k"], false)).await;
            seed(store, &[("a", doc! {"k": 1}), ("b", doc! {"k": 2})]).await;
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            c.put(&*tx, &id("c"), doc! {"k": 3}).await.unwrap();
            let mut s = c
                .index_scan(
                    &*tx,
                    IndexScanSpec {
                        index: idx,
                        bounds: IndexBounds::all(1),
                        resume_after: None,
                    },
                )
                .await
                .unwrap();
            let mut seen = vec![];
            while let Some(hit) = s.next().await.unwrap() {
                // Moving each document forward: the scan doesn't meet it again.
                let k = hit.stored.doc.get_i32("k").unwrap();
                c.put(&*tx, &hit.stored.id, doc! {"k": k + 10})
                    .await
                    .unwrap();
                seen.push(hit.stored.id);
            }
            s.close().await.unwrap();
            tx.discard();
            assert_eq!(seen, [id("a"), id("b"), id("c")], "{name}");
        }
    }
}
