//! Counting of the operations done through a transaction (RFC 0006).
//!
//! [`CountedTx`] wraps any [`Tx`] and counts what is done through it into a
//! shared [`TxCounters`]: point reads, iterators and the entries they return,
//! writes and deletes, and the bytes read and written. Several transactions
//! can count into the same counters, so a caller can total the work of every
//! transaction one command opens.
//!
//! The counts are logical: they are the calls made on the [`Tx`], not the work
//! the storage engine does to answer them (tombstones skipped, compaction,
//! blocks fetched). That is what makes them the same on every backend.
//!
//! [`Tx`] has no default methods, so a method added to it does not compile
//! until [`CountedTx`] forwards and counts it. Keep it that way.

use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;

use crate::kv::{Entry, Error, Item, KeyValueIterator, Tx, WriteHandle};

/// A snapshot of [`TxCounters`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxStats {
    /// Point reads, whether or not the key existed.
    pub keys_read: u64,
    /// Range and prefix iterators opened.
    pub iterators: u64,
    /// Entries returned by iterators.
    pub keys_scanned: u64,
    /// Entries written.
    pub keys_written: u64,
    /// Entries deleted.
    pub keys_deleted: u64,
    /// Key and value bytes of every entry a point read or an iterator returned.
    pub bytes_read: u64,
    /// Key and value bytes of every entry written, and key bytes of every
    /// entry deleted.
    pub bytes_written: u64,
}

/// Counters that [`CountedTx`]s add to. Relaxed atomics: a transaction is
/// `Send + Sync`, and only the totals matter.
#[derive(Debug, Default)]
pub struct TxCounters {
    keys_read: AtomicU64,
    iterators: AtomicU64,
    keys_scanned: AtomicU64,
    keys_written: AtomicU64,
    keys_deleted: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
}

fn add(counter: &AtomicU64, by: usize) {
    counter.fetch_add(by as u64, Ordering::Relaxed);
}

impl TxCounters {
    /// The counts so far.
    pub fn stats(&self) -> TxStats {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        TxStats {
            keys_read: get(&self.keys_read),
            iterators: get(&self.iterators),
            keys_scanned: get(&self.keys_scanned),
            keys_written: get(&self.keys_written),
            keys_deleted: get(&self.keys_deleted),
            bytes_read: get(&self.bytes_read),
            bytes_written: get(&self.bytes_written),
        }
    }

    fn read(&self, item: &Item) {
        add(&self.bytes_read, item.key().len() + item.value().len());
    }
}

/// A transaction that counts what is done through it.
pub struct CountedTx {
    inner: Box<dyn Tx>,
    counters: Arc<TxCounters>,
}

impl CountedTx {
    /// Wraps `inner`, counting into `counters`.
    pub fn new(inner: Box<dyn Tx>, counters: Arc<TxCounters>) -> CountedTx {
        CountedTx { inner, counters }
    }

    fn iterator(&self, inner: Box<dyn KeyValueIterator>) -> Box<dyn KeyValueIterator> {
        add(&self.counters.iterators, 1);
        Box::new(CountedIter {
            inner,
            counters: self.counters.clone(),
        })
    }
}

#[async_trait]
impl Tx for CountedTx {
    async fn get(&self, key: &[u8]) -> Result<Item, Error> {
        add(&self.counters.keys_read, 1);
        let item = self.inner.get(key).await?;
        self.counters.read(&item);
        Ok(item)
    }

    fn set(&self, entry: Entry) -> Result<(), Error> {
        add(&self.counters.keys_written, 1);
        add(
            &self.counters.bytes_written,
            entry.key().len() + entry.value().len(),
        );
        self.inner.set(entry)
    }

    fn delete(&self, key: &[u8]) -> Result<(), Error> {
        add(&self.counters.keys_deleted, 1);
        add(&self.counters.bytes_written, key.len());
        self.inner.delete(key)
    }

    async fn new_range_iterator(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Box<dyn KeyValueIterator>, Error> {
        let inner = self.inner.new_range_iterator(start, end).await?;
        Ok(self.iterator(inner))
    }

    async fn new_range_iterator_rev(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<Box<dyn KeyValueIterator>, Error> {
        let inner = self.inner.new_range_iterator_rev(start, end).await?;
        Ok(self.iterator(inner))
    }

    async fn new_prefix_iterator(&self, prefix: &[u8]) -> Result<Box<dyn KeyValueIterator>, Error> {
        let inner = self.inner.new_prefix_iterator(prefix).await?;
        Ok(self.iterator(inner))
    }

    async fn commit(self: Box<Self>) -> Result<Option<WriteHandle>, Error> {
        self.inner.commit().await
    }

    fn discard(self: Box<Self>) {
        self.inner.discard()
    }

    fn now_millis(&self) -> i64 {
        self.inner.now_millis()
    }
}

struct CountedIter {
    inner: Box<dyn KeyValueIterator>,
    counters: Arc<TxCounters>,
}

#[async_trait]
impl KeyValueIterator for CountedIter {
    async fn next(&mut self) -> bool {
        let more = self.inner.next().await;
        if more {
            add(&self.counters.keys_scanned, 1);
            if let Some(item) = self.inner.item() {
                self.counters.read(item);
            }
        }
        more
    }

    fn item(&self) -> Option<&Item> {
        self.inner.item()
    }

    fn err(&self) -> Option<&Error> {
        self.inner.err()
    }

    async fn close(&mut self) -> Result<(), Error> {
        self.inner.close().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fjall::FjallDb;
    use crate::kv::{KeyValueStore, TxIsolation};
    use crate::slate::SlateDb;

    /// Runs the same operations through a counted transaction and checks
    /// every counter, on one backend.
    async fn counts_every_operation<S: KeyValueStore>(store: &S) {
        let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        tx.set(Entry::new(b"a1".to_vec(), b"xyz".to_vec())).unwrap();
        tx.set(Entry::new(b"a2".to_vec(), b"q".to_vec())).unwrap();
        tx.set(Entry::new(b"b1".to_vec(), b"".to_vec())).unwrap();
        tx.commit().await.unwrap();

        let counters = Arc::new(TxCounters::default());
        let inner = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        let tx: Box<dyn Tx> = Box::new(CountedTx::new(inner, counters.clone()));
        assert_eq!(tx.get(b"a1").await.unwrap().value(), b"xyz");
        assert!(matches!(tx.get(b"zz").await, Err(Error::KeyNotFound)));
        // A write made earlier in the transaction is seen and counted by
        // the iterator, as a delete is not.
        tx.set(Entry::new(b"a3".to_vec(), b"12345".to_vec()))
            .unwrap();
        tx.delete(b"a2").unwrap();
        let mut it = tx.new_prefix_iterator(b"a").await.unwrap();
        let mut seen = Vec::new();
        while it.next().await {
            seen.push(it.item().unwrap().key().to_vec());
        }
        assert!(it.err().is_none());
        it.close().await.unwrap();
        assert_eq!(seen, vec![b"a1".to_vec(), b"a3".to_vec()]);
        let mut it = tx
            .new_range_iterator(Bound::Included(b"b"), Bound::Unbounded)
            .await
            .unwrap();
        while it.next().await {}
        it.close().await.unwrap();
        tx.commit().await.unwrap();

        assert_eq!(
            counters.stats(),
            TxStats {
                keys_read: 2,
                iterators: 2,
                keys_scanned: 3,
                keys_written: 1,
                keys_deleted: 1,
                // get a1 (2 + 3), scan a1 (2 + 3), a3 (2 + 5), b1 (2 + 0)
                bytes_read: 5 + 5 + 7 + 2,
                // set a3 (2 + 5), delete a2 (2)
                bytes_written: 7 + 2,
            }
        );
    }

    #[tokio::test]
    async fn counts_every_operation_on_slatedb() {
        let store = SlateDb::in_memory().await.unwrap();
        counts_every_operation(&store).await;
    }

    #[tokio::test]
    async fn counts_every_operation_on_fjall() {
        let dir = tempfile::tempdir().unwrap();
        let store = FjallDb::temporary(dir.path()).unwrap();
        counts_every_operation(&store).await;
    }

    #[tokio::test]
    async fn transactions_sharing_counters_add_up() {
        let store = SlateDb::in_memory().await.unwrap();
        let counters = Arc::new(TxCounters::default());
        for _ in 0..3 {
            let inner = store.begin(false, TxIsolation::Snapshot).await.unwrap();
            let tx: Box<dyn Tx> = Box::new(CountedTx::new(inner, counters.clone()));
            let _ = tx.get(b"missing").await;
            tx.discard();
        }
        assert_eq!(counters.stats().keys_read, 3);
        assert_eq!(counters.stats().bytes_read, 0);
    }
}
