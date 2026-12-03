//! Collections: named sets of documents in a [`Keyspace`].
//!
//! A [`Collection`] is a cheap handle that does no I/O when opened. Every
//! method takes the host's transaction and none commits: whatever the host
//! does in that transaction commits or discards with it.
//!
//! So far: point reads, inserts, deletes and ordered scans. Mutations,
//! indexes and filtered reads come later (see the RFC's phasing).

use std::ops::Bound;

use kv::kv::{Entry, Error as KvError, Item, KeyValueIterator, Tx};

use crate::error::Error;
use crate::keyspace::Keyspace;
use crate::model::{Document, DocumentId};
use crate::record::{self, StoredBody};

/// A document as stored.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub id: DocumentId,
    /// Starts at 1 and is bumped on every write of the record.
    pub revision: u64,
    pub doc: Document,
}

/// Where a scan starts.
#[derive(Debug, Clone, Default)]
pub struct ScanSpec {
    /// Start just after this id; from the first document when `None`.
    pub start_after: Option<DocumentId>,
}

/// A handle on the documents in one keyspace.
#[derive(Debug, Clone)]
pub struct Collection {
    keyspace: Keyspace,
}

impl Collection {
    pub fn open(keyspace: Keyspace) -> Self {
        Self { keyspace }
    }

    pub fn keyspace(&self) -> &Keyspace {
        &self.keyspace
    }

    /// The document with this id, if there is one. An entry under the record
    /// key that isn't a record of this collection is [`Error::WrongType`].
    pub async fn get(&self, tx: &dyn Tx, id: &DocumentId) -> Result<Option<Stored>, Error> {
        let item = match tx.get(&self.keyspace.record_key(id)).await {
            Ok(item) => item,
            Err(KvError::KeyNotFound) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if item.is_expired() {
            return Ok(None);
        }
        if item.metadata() != self.keyspace.record_meta {
            return Err(Error::WrongType);
        }
        decode(id.clone(), &item).map(Some)
    }

    /// Adds a document under a new id. [`Error::AlreadyExists`] if the id is
    /// taken, including by a write earlier in the same transaction.
    pub async fn insert(
        &self,
        tx: &dyn Tx,
        id: &DocumentId,
        doc: Document,
    ) -> Result<Stored, Error> {
        if self.get(tx, id).await?.is_some() {
            return Err(Error::AlreadyExists);
        }
        let revision = 1;
        let value = record::encode(revision, &doc)?;
        tx.set(
            Entry::new(self.keyspace.record_key(id), value).metadata(self.keyspace.record_meta),
        )?;
        Ok(Stored {
            id: id.clone(),
            revision,
            doc,
        })
    }

    /// Removes the document with this id. Returns whether there was one.
    pub async fn delete(&self, tx: &dyn Tx, id: &DocumentId) -> Result<bool, Error> {
        if self.get(tx, id).await?.is_none() {
            return Ok(false);
        }
        tx.delete(&self.keyspace.record_key(id))?;
        Ok(true)
    }

    /// The collection's documents in id byte order, read in `tx`'s snapshot.
    /// Entries under the record prefix that aren't records of this collection
    /// are skipped.
    pub async fn scan(&self, tx: &dyn Tx, spec: ScanSpec) -> Result<Scan, Error> {
        let prefix = &self.keyspace.records;
        let start_key = spec
            .start_after
            .as_ref()
            .map(|id| self.keyspace.record_key(id));
        let end_key = prefix_end(prefix);
        let start = match &start_key {
            Some(key) => Bound::Excluded(key.as_slice()),
            None => Bound::Included(prefix.as_slice()),
        };
        let end = match &end_key {
            Some(key) => Bound::Excluded(key.as_slice()),
            None => Bound::Unbounded,
        };
        let iter = tx.new_range_iterator(start, end).await?;
        Ok(Scan {
            iter,
            prefix_len: prefix.len(),
            record_meta: self.keyspace.record_meta,
        })
    }
}

/// An in-progress [`Collection::scan`]. Call [`Scan::close`] when done.
pub struct Scan {
    iter: Box<dyn KeyValueIterator>,
    prefix_len: usize,
    record_meta: u8,
}

impl Scan {
    /// The next document, or `None` at the end of the collection.
    pub async fn next(&mut self) -> Result<Option<Stored>, Error> {
        loop {
            if !self.iter.next().await {
                return match self.iter.err() {
                    Some(e) => Err(e.clone().into()),
                    None => Ok(None),
                };
            }
            let item = self.iter.item().expect("iterator has an item after next()");
            if item.is_expired() || item.metadata() != self.record_meta {
                continue;
            }
            let id = DocumentId::from(&item.key()[self.prefix_len..]);
            return decode(id, item).map(Some);
        }
    }

    pub async fn close(mut self) -> Result<(), Error> {
        self.iter.close().await.map_err(Error::from)
    }
}

fn decode(id: DocumentId, item: &Item) -> Result<Stored, Error> {
    match record::decode(item.value())? {
        StoredBody::Current { revision, doc } => Ok(Stored { id, revision, doc }),
        StoredBody::Legacy(_) => Err(Error::Corrupt {
            reason: "value is not in the record format".into(),
        }),
    }
}

/// The smallest key greater than every key starting with `prefix`, or `None`
/// if there is none (the prefix is all `0xFF`).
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
    use bson::doc;
    use kv::kv::{KeyValueStore, TxIsolation};

    const META: u8 = 9;

    fn collection(records: &[u8]) -> Collection {
        Collection::open(Keyspace {
            records: records.to_vec(),
            internal: [b"i", records].concat(),
            record_meta: META,
        })
    }

    fn id(s: &str) -> DocumentId {
        DocumentId::from(s.as_bytes())
    }

    async fn stores() -> Vec<(
        &'static str,
        Box<dyn KeyValueStore>,
        Option<tempfile::TempDir>,
    )> {
        let dir = tempfile::tempdir().unwrap();
        let fjall = kv::fjall::FjallDb::open(dir.path()).unwrap();
        vec![
            (
                "slate",
                Box::new(kv::slate::SlateDb::in_memory().await.unwrap()),
                None,
            ),
            ("fjall", Box::new(fjall), Some(dir)),
        ]
    }

    async fn ids(c: &Collection, tx: &dyn Tx, spec: ScanSpec) -> Vec<DocumentId> {
        let mut scan = c.scan(tx, spec).await.unwrap();
        let mut out = vec![];
        while let Some(s) = scan.next().await.unwrap() {
            out.push(s.id);
        }
        scan.close().await.unwrap();
        out
    }

    #[tokio::test]
    async fn insert_get_delete() {
        for (name, store, _dir) in stores().await {
            let c = collection(b"r:");
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let stored = c.insert(&*tx, &id("a"), doc! {"x": 1}).await.unwrap();
            assert_eq!(stored.revision, 1, "{name}");
            // Visible to the inserting transaction before it commits.
            assert_eq!(
                c.get(&*tx, &id("a")).await.unwrap(),
                Some(stored.clone()),
                "{name}"
            );
            assert!(
                matches!(
                    c.insert(&*tx, &id("a"), doc! {}).await,
                    Err(Error::AlreadyExists)
                ),
                "{name}"
            );
            tx.commit().await.unwrap();

            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            assert_eq!(c.get(&*tx, &id("a")).await.unwrap(), Some(stored), "{name}");
            assert!(c.delete(&*tx, &id("a")).await.unwrap(), "{name}");
            assert!(!c.delete(&*tx, &id("a")).await.unwrap(), "{name}");
            assert_eq!(c.get(&*tx, &id("missing")).await.unwrap(), None, "{name}");
            tx.commit().await.unwrap();

            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            assert_eq!(c.get(&*tx, &id("a")).await.unwrap(), None, "{name}");
            tx.discard();
        }
    }

    #[tokio::test]
    async fn scans_in_id_order_within_the_collection_only() {
        for (name, store, _dir) in stores().await {
            let c = collection(b"r:");
            let neighbour = collection(b"r;");
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            for k in ["c", "a", "b"] {
                c.insert(&*tx, &id(k), doc! {"k": k}).await.unwrap();
            }
            neighbour.insert(&*tx, &id("z"), doc! {}).await.unwrap();
            // Same prefix, different type: skipped by scans, WrongType for get.
            tx.set(Entry::new(b"r:other".to_vec(), b"x".to_vec()).metadata(META + 1))
                .unwrap();
            tx.commit().await.unwrap();

            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            assert_eq!(
                ids(&c, &*tx, ScanSpec::default()).await,
                vec![id("a"), id("b"), id("c")],
                "{name}"
            );
            assert_eq!(
                ids(
                    &c,
                    &*tx,
                    ScanSpec {
                        start_after: Some(id("a"))
                    }
                )
                .await,
                vec![id("b"), id("c")],
                "{name}"
            );
            assert_eq!(
                ids(
                    &c,
                    &*tx,
                    ScanSpec {
                        start_after: Some(id("c"))
                    }
                )
                .await,
                Vec::<DocumentId>::new(),
                "{name}"
            );
            assert!(
                matches!(c.get(&*tx, &id("other")).await, Err(Error::WrongType)),
                "{name}"
            );
            tx.discard();
        }
    }

    #[test]
    fn prefix_end_cases() {
        assert_eq!(prefix_end(b"ab"), Some(b"ac".to_vec()));
        assert_eq!(prefix_end(b"a\xFF"), Some(b"b".to_vec()));
        assert_eq!(prefix_end(b"\xFF\xFF"), None);
    }
}
