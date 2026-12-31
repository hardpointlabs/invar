//! kv: vendor-neutral abstraction over a transactional LSM-tree key/value
//! store, in the spirit of the Go package `kv` (see `kv/kv.go` and
//! `kv/doc.go` in the repository root). Backed by SlateDB (`slate`) or
//! Fjall (`fjall`).
//!
//! # Guarantee model
//!
//! The abstraction makes different promises for different kinds of
//! operations. Don't assume one blanket isolation level applies to
//! everything below — which promise applies depends on which entry point
//! you use.
//!
//! | Entry point                 | Guarantee                                        |
//! |------------------------------|--------------------------------------------------|
//! | Tx (get/set/delete/commit)   | Snapshot isolation, write-write conflict detection (`Error::Conflict`) |
//! | Tx::new_range_iterator, Tx::new_prefix_iterator | Same snapshot as the enclosing Tx; lexicographic key order |
//! | Tx::new_range_iterator_rev    | As Tx::new_range_iterator, in descending key order |
//! | Tx::get                      | Observes the Tx's own uncommitted sets and deletes (read-your-writes) |
//! | Tx::new_range_iterator, Tx::new_prefix_iterator | Fixed when created: observe the Tx's own sets and deletes made before then (read-your-writes), merged in key order, and none made after |
//! | KeyValueStore::merge         | Not yet implemented. |
//!
//! All get/set/delete calls made through a Tx observe a consistent snapshot
//! fixed at the transaction's start, and a Tx's buffered writes apply as a
//! single indivisible unit on a successful commit, or not at all on error.
//! Two concurrent mutating transactions whose write sets intersect cannot
//! both commit, the loser's commit returns `Error::Conflict`.
//!
//! An iterator is a view of the Tx as it was when the iterator was created:
//! the snapshot plus the Tx's own writes up to that point. A Tx may write
//! into a range it is iterating; the open iterator doesn't see those writes
//! (so a scan that updates what it finds can't meet its own updates), and an
//! iterator created afterwards does. Both backends work this way by design:
//! SlateDB takes the transaction's in-range writes when the iterator is
//! created, and Fjall reads the transaction's own writes only up to the
//! sequence number current at creation.
//!
//! What a successful commit promises depends on the store's [`AckLevel`]
//! (RFC 0004). At [`AckLevel::Buffered`], the default, commit returning `Ok`
//! means the write is applied and visible, but NOT yet that it would survive
//! an unclean process restart. At [`AckLevel::Durable`], commit returns `Ok`
//! only once the write is durable; if durability cannot be confirmed, commit
//! returns an error and the write's outcome is unknown.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;

/// A pinned, `Send` boxed future. The closure-based entry points on
/// [`KeyValueStore`] use this type so callers can write `async` blocks
/// inside the closures.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Error returned by the kv abstraction. Mirrors the three sentinel errors
/// of the Go package (`ErrKeyNotFound`, `ErrConflict`, `ErrUndefined`).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("Key not found")]
    KeyNotFound,
    #[error("Conflict")]
    Conflict,
    #[error("Closed")]
    DbClosed,
    /// Another process has opened the store as writer, so this one can no
    /// longer commit.
    #[error("Fenced: another process is now the writer")]
    Fenced,
    /// A commit at [`AckLevel::Durable`] could not be confirmed durable in
    /// time. The write may or may not have been applied.
    #[error("Timeout: write not confirmed durable in time, outcome unknown")]
    Timeout,
    #[error("Undefined")]
    Undefined,
}

/// When a commit is acknowledged (RFC 0004). Set store-wide with
/// [`KeyValueStore::set_ack_level`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AckLevel {
    /// Commit returns once the write is applied in memory. Durability follows
    /// on the backend's next flush.
    #[default]
    Buffered,
    /// Commit returns only once the write would survive the process dying.
    Durable,
}

impl AckLevel {
    pub(crate) fn to_u8(self) -> u8 {
        match self {
            AckLevel::Buffered => 0,
            AckLevel::Durable => 1,
        }
    }

    pub(crate) fn from_u8(v: u8) -> Self {
        match v {
            1 => AckLevel::Durable,
            _ => AckLevel::Buffered,
        }
    }
}

/// Store-wide acknowledgement level, shared between a store and its open
/// transactions so that a change applies to commits already in progress.
#[derive(Debug, Default)]
pub(crate) struct AckState(std::sync::atomic::AtomicU8);

impl AckState {
    pub(crate) fn get(&self) -> AckLevel {
        AckLevel::from_u8(self.0.load(std::sync::atomic::Ordering::Acquire))
    }

    pub(crate) fn set(&self, level: AckLevel) {
        self.0
            .store(level.to_u8(), std::sync::atomic::Ordering::Release);
    }
}

/// Key-value pair, with optional TTL and metadata, to write to the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    key: Vec<u8>,
    value: Vec<u8>,
    meta: u8,
    ttl: Duration,
}

impl Entry {
    pub fn new(key: Vec<u8>, value: Vec<u8>) -> Self {
        Self {
            key,
            value,
            meta: 0,
            ttl: Duration::ZERO,
        }
    }

    pub fn key(&self) -> &[u8] {
        &self.key
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn metadata(mut self, data: u8) -> Self {
        self.meta = data;
        self
    }

    pub fn metadata_byte(&self) -> u8 {
        self.meta
    }

    pub fn ttl(mut self, duration: Duration) -> Self {
        self.ttl = duration;
        self
    }

    /// Gives this entry the remaining TTL of `item`, so rewriting a key keeps
    /// its expiry. Does nothing when `item` never expires.
    pub fn keep_ttl_of(self, item: &Item) -> Self {
        match item.ttl() {
            Some(remaining) => self.ttl(remaining),
            None => self,
        }
    }

    /// Returns the TTL set via [`Entry::ttl`], or `Duration::ZERO` if none
    /// was set.
    pub fn ttl_value(&self) -> Duration {
        self.ttl
    }
}

/// Immutable key-value pair read from the store.
#[derive(Debug, Clone)]
pub struct Item {
    key: Vec<u8>,
    value: Vec<u8>,
    meta: u8,
    /// Absolute expiry time as Unix milliseconds, or `None` if the entry
    /// never expires.
    expire_ts: Option<i64>,
    /// When the item was read, by the store's clock (Unix milliseconds): the
    /// time [`Item::ttl`] counts from.
    read_at: i64,
}

impl Item {
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Returns the remaining TTL as of when the item was read, if present. An
    /// expired key will have a present, zero duration.
    pub fn ttl(&self) -> Option<Duration> {
        self.expire_ts.map(|ts| {
            let remaining_ms = ts.saturating_sub(self.read_at).max(0);
            Duration::from_millis(remaining_ms as u64)
        })
    }

    /// Returns the absolute expiry time as Unix milliseconds, or `None` if
    /// the entry never expires.
    pub fn expires_at(&self) -> Option<i64> {
        self.expire_ts
    }

    /// Returns `true` if this item's expiry had passed when it was read. As
    /// in Redis, a key is still live at its expiry time and gone a
    /// millisecond later.
    pub fn is_expired(&self) -> bool {
        self.expire_ts.is_some_and(|ts| ts < self.read_at)
    }

    /// Returns the metadata byte set when the entry was written.
    pub fn metadata(&self) -> u8 {
        self.meta
    }

    /// Returns the value of this entry.
    pub fn value(&self) -> &[u8] {
        &self.value
    }

    /// Constructs an item from its raw parts. Used by backend
    /// implementations to translate a stored key-value pair into the
    /// vendor-neutral [`Item`] view. `read_at` is the store clock's time when
    /// it was read.
    pub(crate) fn new(
        key: Vec<u8>,
        value: Vec<u8>,
        meta: u8,
        expire_ts: Option<i64>,
        read_at: i64,
    ) -> Self {
        Self {
            key,
            value,
            meta,
            expire_ts,
            read_at,
        }
    }
}

/// A reference to a (possibly completed) write operation.
#[derive(Debug, Clone)]
pub struct WriteHandle {
    sequence_number: u64,
}

impl WriteHandle {
    pub fn sequence_number(&self) -> u64 {
        self.sequence_number
    }
}

pub fn write_handle(sequence_number: u64) -> WriteHandle {
    WriteHandle { sequence_number }
}

/// Transaction isolation level requested by the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxIsolation {
    /// Snapshot isolation with write-write conflict detection. The default for
    /// most Redis operations.
    #[default]
    Snapshot,
    /// Serializable snapshot isolation (SSI). Used when a `WATCH`-guarded
    /// `MULTI`/`EXEC` block touches a watched key, so that a concurrent write
    /// to a watched key is detected and causes `EXEC` to return nil.
    SerializableSnapshot,
}

/// Generic ordered iterator of keys in the store (not complete).
#[async_trait]
pub trait KeyValueIterator: Send + Sync + 'static {
    /// Advances the iterator and reports whether an item is available.
    /// Must be called before the first [`KeyValueIterator::item`]. Returns
    /// `false` when the prefix range is exhausted OR on error — call
    /// [`KeyValueIterator::err`] to distinguish the two.
    async fn next(&mut self) -> bool;

    /// Returns the current entry. Valid only after [`KeyValueIterator::next`]
    /// returns `true`.
    fn item(&self) -> Option<&Item>;

    /// Returns any error encountered during iteration. Always check this
    /// after a [`KeyValueIterator::next`] that returns `false`.
    fn err(&self) -> Option<&Error>;

    async fn close(&mut self) -> Result<(), Error>;
}

/// Generic transaction object.
#[async_trait]
pub trait Tx: Send + Sync + 'static {
    async fn get(&self, key: &[u8]) -> Result<Item, Error>;

    fn set(&self, entry: Entry) -> Result<(), Error>;

    fn delete(&self, key: &[u8]) -> Result<(), Error>;

    /// Create a KeyValueIterator with an arbitrary start and end key
    /// An unbounded start key means starting from the beginning of the keyspace
    /// An unbounded end key means this iterator will run through the whole keyspace (assuming
    /// caller keeps iterating).
    ///
    /// The iterator sees the Tx's own writes made before this call and none
    /// made after (see the module's guarantee model).
    async fn new_range_iterator(
        &self,
        start: std::ops::Bound<&[u8]>,
        end: std::ops::Bound<&[u8]>,
    ) -> Result<Box<dyn KeyValueIterator>, Error>;

    /// Like [`Tx::new_range_iterator`], but yields keys in descending order.
    /// The bounds keep their meaning (`start` is the low end of the range);
    /// only the order of the yielded keys changes. Like the ascending
    /// iterator, it sees the transaction's snapshot plus its own uncommitted
    /// writes and deletes made before this call, and none made after.
    async fn new_range_iterator_rev(
        &self,
        start: std::ops::Bound<&[u8]>,
        end: std::ops::Bound<&[u8]>,
    ) -> Result<Box<dyn KeyValueIterator>, Error>;

    /// Create a KeyValueIterator with an arbitrary start key prefix. Sees the
    /// Tx's own writes as [`Tx::new_range_iterator`] does.
    async fn new_prefix_iterator(&self, prefix: &[u8]) -> Result<Box<dyn KeyValueIterator>, Error>;

    async fn commit(self: Box<Self>) -> Result<Option<WriteHandle>, Error>;

    fn discard(self: Box<Self>);

    /// The current time by the store's clock, in Unix milliseconds: the time
    /// that TTLs are stamped and checked against.
    fn now_millis(&self) -> i64;
}

/// Abstraction over a transactional LSM Tree implementation.
///
/// Usable as a trait object (`Arc<dyn KeyValueStore>`), so code above the
/// store doesn't depend on which backend was chosen. The closure-based
/// [`KeyValueStore::update`] and [`KeyValueStore::read`] are generic, so they
/// are only callable on a concrete store type.
#[async_trait]
pub trait KeyValueStore: Send + Sync + 'static {
    fn new_entry(&self, key: Vec<u8>, value: Vec<u8>) -> Entry;

    /// The current time by the store's clock, in Unix milliseconds: the time
    /// that TTLs are stamped and checked against.
    fn now_millis(&self) -> i64;

    /// Create a new manually managed transaction. It's critical to call
    /// [`Tx::discard`] after use to ensure any resources are cleaned up.
    async fn begin(&self, mutating: bool, isolation: TxIsolation) -> Result<Box<dyn Tx>, Error>;

    /// Runs `f` in a mutating snapshot transaction, committing it if `f`
    /// succeeds and discarding it otherwise.
    async fn update<F>(&self, f: F) -> Result<Option<WriteHandle>, Error>
    where
        Self: Sized,
        F: for<'a> FnOnce(&'a dyn Tx) -> BoxFuture<'a, Result<(), Error>> + Send + 'static,
    {
        let tx = self.begin(true, TxIsolation::Snapshot).await?;
        match f(&*tx).await {
            Ok(()) => tx.commit().await,
            Err(e) => {
                tx.discard();
                Err(e)
            }
        }
    }

    /// Runs `f` in a read-only snapshot transaction, then discards it.
    async fn read<R, F>(&self, f: F) -> Result<R, Error>
    where
        Self: Sized,
        R: Send + 'static,
        F: for<'a> FnOnce(&'a dyn Tx) -> BoxFuture<'a, Result<R, Error>> + Send + 'static,
    {
        let tx = self.begin(false, TxIsolation::Snapshot).await?;
        let result = f(&*tx).await;
        tx.discard();
        result
    }

    /// It's critical to call this to clean up all DB resources and to ensure
    /// all data is persisted to durable storage.
    async fn close(&self) -> Result<(), Error>;

    /// Merge appends a commutative delta to key using the store's globally
    /// registered merge operator. Not yet implemented: returns `Ok(None)`.
    async fn merge(&self, key: &[u8], operand: &[u8]) -> Result<Option<WriteHandle>, Error>;

    /// Forcibly write data to underlying storage.
    /// Don't confuse this with Redis' SYNC command;
    /// Invar will likely never implement that since
    /// clustering is not a project goal
    async fn sync(&self) -> Result<(), Error>;

    /// Drop all keys in the entire key value store.
    async fn destroy(&self) -> Result<(), Error>;

    /// Drop all keys in the key value store starting with the specified
    /// prefix.
    async fn drop_prefix(&self, prefix: &[u8]) -> Result<(), Error>;

    async fn await_until(&self, handle: WriteHandle, duration: Duration) -> Result<bool, Error>;

    /// Sets when commits are acknowledged, for every transaction from now
    /// on, including transactions already open: the level is read after a
    /// commit has been applied, just before it returns.
    fn set_ack_level(&self, level: AckLevel);

    /// The current acknowledgement level.
    fn ack_level(&self) -> AckLevel;
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use super::*;
    use crate::fjall::FjallDb;
    use crate::slate::SlateDb;

    async fn keys_of(mut it: Box<dyn KeyValueIterator>) -> Vec<Vec<u8>> {
        let mut keys = Vec::new();
        while it.next().await {
            keys.push(it.item().expect("item after next").key().to_vec());
        }
        assert!(it.err().is_none(), "{:?}", it.err());
        it.close().await.expect("close");
        keys
    }

    /// A descending iterator yields exactly the keys of the ascending one
    /// over the same bounds, in reverse: committed keys, the transaction's
    /// own writes, without committed or uncommitted deletes.
    async fn descending_iterators_mirror_ascending_ones<S: KeyValueStore>(store: &S) {
        let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        for k in ["a", "b", "c", "d", "e"] {
            tx.set(Entry::new(k.as_bytes().to_vec(), k.repeat(2).into_bytes()))
                .unwrap();
        }
        tx.commit().await.unwrap();
        // A committed delete leaves a tombstone behind.
        let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        tx.delete(b"c").unwrap();
        tx.commit().await.unwrap();
        // Read back from storage, not only from memory.
        store.sync().await.unwrap();

        let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        tx.set(Entry::new(b"bb".to_vec(), b"own".to_vec())).unwrap();
        tx.set(Entry::new(b"f".to_vec(), b"ff".to_vec())).unwrap();
        tx.delete(b"d").unwrap();
        tx.set(Entry::new(b"a".to_vec(), b"rewritten".to_vec()))
            .unwrap();

        let mut it = tx
            .new_range_iterator_rev(Bound::Unbounded, Bound::Unbounded)
            .await
            .unwrap();
        let mut seen = Vec::new();
        while it.next().await {
            let item = it.item().unwrap();
            seen.push((item.key().to_vec(), item.value().to_vec()));
        }
        assert!(it.err().is_none());
        it.close().await.unwrap();
        let want: Vec<(Vec<u8>, Vec<u8>)> = [
            ("f", "ff"),
            ("e", "ee"),
            ("bb", "own"),
            ("b", "bb"),
            ("a", "rewritten"),
        ]
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect();
        assert_eq!(seen, want);

        let points: [&[u8]; 8] = [b"0", b"a", b"b", b"bb", b"c", b"d", b"e", b"z"];
        let bounds = |p: &'static [u8]| [Bound::Included(p), Bound::Excluded(p)];
        type Range<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);
        let mut cases: Vec<Range> = Vec::new();
        cases.push((Bound::Unbounded, Bound::Unbounded));
        for p in points {
            for b in bounds(p) {
                cases.push((b, Bound::Unbounded));
                cases.push((Bound::Unbounded, b));
            }
        }
        for (i, lo) in points.iter().enumerate() {
            for hi in &points[i + 1..] {
                for l in bounds(lo) {
                    for h in bounds(hi) {
                        cases.push((l, h));
                    }
                }
            }
            cases.push((Bound::Included(lo), Bound::Included(lo)));
        }
        for (lo, hi) in cases {
            let fwd = keys_of(tx.new_range_iterator(lo, hi).await.unwrap()).await;
            let mut rev = keys_of(tx.new_range_iterator_rev(lo, hi).await.unwrap()).await;
            rev.reverse();
            assert_eq!(rev, fwd, "bounds {lo:?}..{hi:?}");
        }
        tx.discard();
    }

    #[tokio::test]
    async fn descending_iterators_mirror_ascending_ones_on_slatedb() {
        let store = SlateDb::in_memory().await.unwrap();
        descending_iterators_mirror_ascending_ones(&store).await;
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn descending_iterators_mirror_ascending_ones_on_fjall() {
        let dir = tempfile::tempdir().unwrap();
        let store = FjallDb::temporary(dir.path()).unwrap();
        descending_iterators_mirror_ascending_ones(&store).await;
    }
}

/// Shared checks that every backend must pass.
#[cfg(test)]
pub(crate) mod conformance {
    use std::time::Duration;

    use super::{Entry, Error, KeyValueStore, TxIsolation};
    use crate::time::ManualClock;

    /// A key is still live at its expiry time and gone a millisecond later,
    /// as in Redis, through `get` and through iterators. `clock` must be the
    /// store's clock.
    pub(crate) async fn expiry_boundary<S: KeyValueStore>(store: &S, clock: &ManualClock) {
        let tx = store
            .begin(true, TxIsolation::Snapshot)
            .await
            .expect("begin");
        tx.set(Entry::new(b"k".to_vec(), b"v".to_vec()).ttl(Duration::from_millis(100)))
            .expect("set");
        tx.commit().await.expect("commit");

        clock.advance(Duration::from_millis(100));
        assert_eq!(
            visible(store).await,
            (true, true),
            "gone at its expiry time"
        );
        clock.advance(Duration::from_millis(1));
        assert_eq!(visible(store).await, (false, false), "still there after it");
    }

    /// Whether `k` is seen by `get`, and by a prefix iterator.
    async fn visible<S: KeyValueStore>(store: &S) -> (bool, bool) {
        let tx = store
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("begin");
        let got = match tx.get(b"k").await {
            Ok(_) => true,
            Err(Error::KeyNotFound) => false,
            Err(e) => panic!("get failed: {e:?}"),
        };
        let mut it = tx.new_prefix_iterator(b"k").await.expect("iterator");
        let iterated = it.next().await;
        it.close().await.expect("close");
        tx.discard();
        (got, iterated)
    }
}
