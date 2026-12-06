//! Collections: named sets of documents in a [`Keyspace`].
//!
//! A [`Collection`] is a cheap handle that does no I/O when opened. Every
//! method but [`Collection::create_index`] takes the host's transaction and
//! none commits: whatever the host does in that transaction commits or
//! discards with it.
//!
//! So far: point reads, inserts, puts, deletes and ordered scans, the
//! collection's own lifecycle ([`Collection::create`], [`Collection::exists`]
//! and [`Collection::drop_all`]), and its indexes, which every write
//! maintains ([`Collection::create_index`], [`Collection::indexes`]).
//! Mutations and filtered reads come later (see the RFC's phasing).

use std::ops::Bound;
use std::sync::Arc;

use kv::kv::{Entry, Error as KvError, Item, KeyValueIterator, KeyValueStore, Tx};

use crate::error::Error;
use crate::gate::CatalogWriteGuard;
use crate::index::{self, CreateIndex, IndexDefinition, IndexId, IndexSpec, IndexState};
use crate::insertion::InsertionNumbers;
use crate::keyspace::Keyspace;
use crate::model::{Document, DocumentId};
use crate::record::{self, StoredBody};

/// A document as stored.
#[derive(Debug, Clone, PartialEq)]
pub struct Stored {
    pub id: DocumentId,
    /// Starts at 1 and is bumped on every write of the record.
    pub revision: u64,
    /// Fixed when the record is inserted and kept by every later write of it
    /// (see [`crate::insertion`]). 0 for a record written before insertion
    /// numbers, or by a host that keeps none.
    pub insertion: u64,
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
    numbers: Arc<dyn InsertionNumbers>,
}

impl Collection {
    /// A handle on the collection in `keyspace`, whose inserts take their
    /// insertion numbers from `numbers`.
    pub fn open(keyspace: Keyspace, numbers: Arc<dyn InsertionNumbers>) -> Self {
        Self { keyspace, numbers }
    }

    pub fn keyspace(&self) -> &Keyspace {
        &self.keyspace
    }

    /// Records that the collection exists, by writing its collection record
    /// (`I ++ 00`) if it isn't there yet. Returns whether this call created
    /// it. A collection with documents but no collection record is still a
    /// collection to the host (see [`Collection::exists`]); the record is what
    /// lets one keep existing after its last document is deleted.
    pub async fn create(&self, tx: &dyn Tx) -> Result<bool, Error> {
        let key = self.keyspace.collection_key();
        match tx.get(&key).await {
            Ok(item) if !item.is_expired() => return Ok(false),
            Ok(_) | Err(KvError::KeyNotFound) => {}
            Err(e) => return Err(e.into()),
        }
        let value = record::encode_collection_record()?;
        tx.set(Entry::new(key, value))?;
        Ok(true)
    }

    /// Whether the collection exists: it has a collection record or at least
    /// one document.
    pub async fn exists(&self, tx: &dyn Tx) -> Result<bool, Error> {
        match tx.get(&self.keyspace.collection_key()).await {
            Ok(item) if !item.is_expired() => return Ok(true),
            Ok(_) | Err(KvError::KeyNotFound) => {}
            Err(e) => return Err(e.into()),
        }
        let mut scan = self.scan(tx, ScanSpec::default()).await?;
        let first = scan.next().await;
        scan.close().await?;
        Ok(first?.is_some())
    }

    /// Removes the collection: every document, and every key under the
    /// internal prefix (the collection record, and later the indexes).
    /// Returns whether anything was removed.
    ///
    /// Only entries that are records of this collection (by metadata byte)
    /// are removed from the record prefix, since a host may share that prefix
    /// with other kinds of value. The internal prefix is the crate's own.
    /// All the removals are buffered in `tx`, so a large collection makes a
    /// large transaction.
    pub async fn drop_all(&self, tx: &dyn Tx) -> Result<bool, Error> {
        let mut keys = vec![];
        let mut iter = tx.new_prefix_iterator(&self.keyspace.records).await?;
        while iter.next().await {
            let item = iter.item().expect("iterator has an item after next()");
            if item.metadata() == self.keyspace.record_meta {
                keys.push(item.key().to_vec());
            }
        }
        let failed = iter.err().cloned();
        iter.close().await?;
        if let Some(e) = failed {
            return Err(e.into());
        }

        let mut iter = tx.new_prefix_iterator(&self.keyspace.internal).await?;
        while iter.next().await {
            keys.push(iter.item().expect("item after next()").key().to_vec());
        }
        let failed = iter.err().cloned();
        iter.close().await?;
        if let Some(e) = failed {
            return Err(e.into());
        }

        for key in &keys {
            tx.delete(key)?;
        }
        Ok(!keys.is_empty())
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

    /// Adds a document under a new id, with a new insertion number.
    /// [`Error::AlreadyExists`] if the id is taken, including by a write
    /// earlier in the same transaction.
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
        let insertion = self.new_insertion_number().await?;
        let value = record::encode(revision, insertion, &doc)?;
        index::maintain(self, tx, id, None, Some(&doc)).await?;
        tx.set(
            Entry::new(self.keyspace.record_key(id), value).metadata(self.keyspace.record_meta),
        )?;
        Ok(Stored {
            id: id.clone(),
            revision,
            insertion,
            doc,
        })
    }

    /// Writes a document under this id, replacing the document already there
    /// if there is one. A replaced document's revision is bumped and its
    /// insertion number kept; a new one starts at revision 1, with a new
    /// insertion number. An expired document counts as absent.
    pub async fn put(&self, tx: &dyn Tx, id: &DocumentId, doc: Document) -> Result<Stored, Error> {
        let old = self.get(tx, id).await?;
        let (revision, insertion) = match &old {
            Some(old) => (old.revision + 1, old.insertion),
            None => (1, self.new_insertion_number().await?),
        };
        let value = record::encode(revision, insertion, &doc)?;
        index::maintain(self, tx, id, old.as_ref().map(|o| &o.doc), Some(&doc)).await?;
        tx.set(
            Entry::new(self.keyspace.record_key(id), value).metadata(self.keyspace.record_meta),
        )?;
        Ok(Stored {
            id: id.clone(),
            revision,
            insertion,
            doc,
        })
    }

    /// An insertion number for a record being created.
    async fn new_insertion_number(&self) -> Result<u64, Error> {
        let number = self.numbers.next().await?;
        kv::crash_point!("document.insertion.next.after");
        Ok(number)
    }

    /// Removes the document with this id. Returns whether there was one.
    pub async fn delete(&self, tx: &dyn Tx, id: &DocumentId) -> Result<bool, Error> {
        let Some(old) = self.get(tx, id).await? else {
            return Ok(false);
        };
        index::maintain(self, tx, id, Some(&old.doc), None).await?;
        tx.delete(&self.keyspace.record_key(id))?;
        Ok(true)
    }

    /// The collection's indexes that writes maintain (`Ready`), in id
    /// order. Indexes left `Building` or `Dropping` by a dead process are not
    /// listed; the next [`Collection::create_index`] removes them.
    pub async fn indexes(&self, tx: &dyn Tx) -> Result<Vec<IndexDefinition>, Error> {
        Ok(index::load(&self.keyspace, tx)
            .await?
            .into_iter()
            .filter(|d| d.state == IndexState::Ready)
            .collect())
    }

    /// Creates an index and builds it, creating the collection if need be.
    /// Unlike the other methods this runs its own transactions on `store`
    /// (the build is batched), and needs the collection's
    /// [`crate::gate::CatalogGates`] write guard: see [`crate::gate`].
    pub async fn create_index(
        &self,
        store: &dyn KeyValueStore,
        gate: &CatalogWriteGuard,
        spec: IndexSpec,
    ) -> Result<CreateIndex, Error> {
        index::create(self, store, gate, spec).await
    }

    /// Removes an index, its entries and its definition, in `tx`. Returns
    /// whether there was one. Needs the collection's write guard, held
    /// until `tx` commits or is discarded, so that no write maintains the
    /// index meanwhile. A large index makes a large transaction.
    pub async fn drop_index(
        &self,
        tx: &dyn Tx,
        gate: &CatalogWriteGuard,
        id: IndexId,
    ) -> Result<bool, Error> {
        assert!(
            gate.covers(&self.keyspace),
            "drop_index needs the collection's own gate"
        );
        index::delete(tx, &self.keyspace, id).await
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
        StoredBody::Current {
            revision,
            insertion,
            doc,
        } => Ok(Stored {
            id,
            revision,
            insertion,
            doc,
        }),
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
        collection_numbered(records, Arc::new(crate::insertion::NoInsertionNumbers))
    }

    fn collection_numbered(records: &[u8], numbers: Arc<dyn InsertionNumbers>) -> Collection {
        Collection::open(
            Keyspace {
                records: records.to_vec(),
                internal: [b"i", records].concat(),
                record_meta: META,
            },
            numbers,
        )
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
    async fn put_writes_or_replaces_and_bumps_the_revision() {
        for (name, store, _dir) in stores().await {
            let c = collection(b"r:");
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let first = c.put(&*tx, &id("a"), doc! {"x": 1}).await.unwrap();
            assert_eq!(first.revision, 1, "{name}");
            let second = c.put(&*tx, &id("a"), doc! {"x": 2}).await.unwrap();
            assert_eq!(second.revision, 2, "{name}");
            tx.commit().await.unwrap();

            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            assert_eq!(c.get(&*tx, &id("a")).await.unwrap(), Some(second), "{name}");
            tx.discard();
        }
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

    #[tokio::test]
    async fn create_exists_and_drop() {
        for (name, store, _dir) in stores().await {
            let c = collection(b"r:");
            let neighbour = collection(b"r;");
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            assert!(!c.exists(&*tx).await.unwrap(), "{name}");
            assert!(c.create(&*tx).await.unwrap(), "{name}");
            assert!(!c.create(&*tx).await.unwrap(), "{name}");
            c.insert(&*tx, &id("a"), doc! {}).await.unwrap();
            neighbour.insert(&*tx, &id("a"), doc! {}).await.unwrap();
            // Same prefix, different type: not this collection's to remove.
            tx.set(Entry::new(b"r:other".to_vec(), b"x".to_vec()).metadata(META + 1))
                .unwrap();
            tx.commit().await.unwrap();

            // An empty collection still exists once it has a record.
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            assert!(c.delete(&*tx, &id("a")).await.unwrap(), "{name}");
            assert!(c.exists(&*tx).await.unwrap(), "{name}");
            c.insert(&*tx, &id("b"), doc! {}).await.unwrap();
            assert!(c.drop_all(&*tx).await.unwrap(), "{name}");
            assert!(!c.exists(&*tx).await.unwrap(), "{name}");
            assert!(!c.drop_all(&*tx).await.unwrap(), "{name}");
            tx.commit().await.unwrap();

            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            assert!(!c.exists(&*tx).await.unwrap(), "{name}");
            assert!(neighbour.exists(&*tx).await.unwrap(), "{name}");
            assert!(tx.get(b"r:other").await.is_ok(), "{name}");
            tx.discard();
        }
    }

    #[tokio::test]
    async fn documents_alone_make_a_collection() {
        for (name, store, _dir) in stores().await {
            let c = collection(b"r:");
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            c.insert(&*tx, &id("a"), doc! {}).await.unwrap();
            assert!(c.exists(&*tx).await.unwrap(), "{name}");
            tx.discard();
        }
    }

    /// A collection numbering from a counter on `store`, and the counter.
    fn numbered(store: &Arc<dyn KeyValueStore>) -> Collection {
        let numbers = crate::insertion::StoreInsertionNumbers::new(store.clone(), b"n".to_vec());
        collection_numbered(b"r:", Arc::new(numbers))
    }

    #[tokio::test]
    async fn who_writes_the_insertion_number() {
        for (name, store, _dir) in stores().await {
            let store: Arc<dyn KeyValueStore> = Arc::from(store);
            let c = numbered(&store);
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            // insert: a new number.
            let a = c.insert(&*tx, &id("a"), doc! {"x": 1}).await.unwrap();
            assert!(a.insertion > 0, "{name}");
            // put of an id with no record (an upsert): a new number.
            let b = c.put(&*tx, &id("b"), doc! {"x": 1}).await.unwrap();
            assert!(b.insertion > a.insertion, "{name}");
            // put replacing a record (a replacement, or an update): the old
            // record's.
            let a2 = c.put(&*tx, &id("a"), doc! {"x": 2}).await.unwrap();
            assert_eq!((a2.revision, a2.insertion), (2, a.insertion), "{name}");
            tx.commit().await.unwrap();

            // Kept as stored, and seen by get and scan alike.
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            assert_eq!(c.get(&*tx, &id("a")).await.unwrap(), Some(a2), "{name}");
            let mut scan = c.scan(&*tx, ScanSpec::default()).await.unwrap();
            let mut seen = vec![];
            while let Some(s) = scan.next().await.unwrap() {
                seen.push((s.id, s.insertion));
            }
            scan.close().await.unwrap();
            assert_eq!(
                seen,
                vec![(id("a"), a.insertion), (id("b"), b.insertion)],
                "{name}"
            );
            // delete, then insert of the same id: a new number.
            assert!(c.delete(&*tx, &id("a")).await.unwrap(), "{name}");
            let a3 = c.insert(&*tx, &id("a"), doc! {"x": 3}).await.unwrap();
            assert!(a3.insertion > b.insertion, "{name}");
            tx.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn an_expired_record_replaced_by_put_takes_a_new_number() {
        for (name, store, _dir) in stores().await {
            let store: Arc<dyn KeyValueStore> = Arc::from(store);
            let c = numbered(&store);
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let first = c.insert(&*tx, &id("a"), doc! {}).await.unwrap();
            tx.set(
                Entry::new(
                    b"r:old".to_vec(),
                    record::encode(4, first.insertion, &doc! {}).unwrap(),
                )
                .metadata(META)
                .ttl(std::time::Duration::from_millis(1)),
            )
            .unwrap();
            tx.commit().await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;

            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let old = c.put(&*tx, &id("old"), doc! {}).await.unwrap();
            assert_eq!(old.revision, 1, "{name}");
            assert!(old.insertion > first.insertion, "{name}");
            tx.commit().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_format_01_record_rewritten_by_put_becomes_format_02_number_0() {
        for (name, store, _dir) in stores().await {
            let store: Arc<dyn KeyValueStore> = Arc::from(store);
            let c = numbered(&store);
            // {"x": 1} at revision 5, as format 01 wrote it.
            let mut v1 = vec![record::RECORD_FORMAT_V1_MARKER];
            v1.extend_from_slice(&5u64.to_be_bytes());
            doc! {"x": 1}.to_writer(&mut v1).unwrap();
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            tx.set(Entry::new(b"r:old".to_vec(), v1).metadata(META))
                .unwrap();
            tx.commit().await.unwrap();

            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let read = c.get(&*tx, &id("old")).await.unwrap().unwrap();
            assert_eq!((read.revision, read.insertion), (5, 0), "{name}");
            let new = c.insert(&*tx, &id("new"), doc! {}).await.unwrap();
            let old = c.put(&*tx, &id("old"), doc! {"x": 2}).await.unwrap();
            // Keeps its place, before every numbered record.
            assert_eq!((old.revision, old.insertion), (6, 0), "{name}");
            assert!(new.insertion > old.insertion, "{name}");
            tx.commit().await.unwrap();

            let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            let raw = tx.get(b"r:old").await.unwrap();
            assert_eq!(raw.value()[0], record::RECORD_FORMAT_MARKER, "{name}");
            assert_eq!(c.get(&*tx, &id("old")).await.unwrap(), Some(old), "{name}");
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
