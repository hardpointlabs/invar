//! Insertion numbers (RFC: "Insertion order: a number on every record").
//!
//! Every record carries an insertion number: a `u64` handed out when the
//! record is inserted and kept by every later write of it. Larger means
//! inserted later. Numbers have gaps and say nothing about time, and two
//! numbers compare inserts into the same store whatever collection they
//! went to. Records written before insertion numbers existed read as 0,
//! before everything numbered.
//!
//! The crate never orders by the number. It is there for a host to compare
//! documents it already holds, where it promises no order but clients expect
//! insertion order.
//!
//! Numbers come from an [`InsertionNumbers`] the host passes to
//! [`crate::Collection::open`]. [`StoreInsertionNumbers`] is a store-wide
//! counter, persisted in blocks; [`NoInsertionNumbers`] numbers everything 0,
//! for hosts that keep no insertion order.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use kv::kv::{Entry, Error as KvError, KeyValueStore, TxIsolation};
use tokio::sync::Mutex;

use crate::error::Error;

/// Where a collection's new insertion numbers come from.
#[async_trait]
pub trait InsertionNumbers: Send + Sync + fmt::Debug {
    /// The next number: greater than every number this store has handed out
    /// before, in this process or any earlier writer.
    async fn next(&self) -> Result<u64, Error>;
}

/// Numbers every record 0: no insertion order.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoInsertionNumbers;

#[async_trait]
impl InsertionNumbers for NoInsertionNumbers {
    async fn next(&self) -> Result<u64, Error> {
        Ok(0)
    }
}

/// A store-wide counter, kept in one key the host chooses, which holds the
/// high-water mark: every number handed out so far is below it.
///
/// Numbers are handed out from blocks held in memory. When a block runs out,
/// the next one is reserved in a transaction of its own, which reads the mark
/// (1 when there is none: 0 is never handed out), writes it back plus the
/// block size and commits. Only then are the block's numbers handed out, so
/// a number is never handed out twice: not in this process, nor by a later
/// writer, which reserves from the persisted mark. A restart wastes at most
/// the rest of a block.
///
/// That holds as long as a crash loses only the most recent commits, never an
/// earlier one while keeping a later one: otherwise a reservation could be
/// lost while a record numbered from it survived. Both backends are
/// crash-tested for it (`tests/crash.rs`).
///
/// Numbers follow the order inserts ask for them, not the order they commit.
/// Use one per store and process: two would each hand out unique numbers, but
/// interleaved, out of order with the inserts.
pub struct StoreInsertionNumbers {
    store: Arc<dyn KeyValueStore>,
    key: Vec<u8>,
    block_size: u64,
    block: Mutex<Block>,
}

/// The numbers reserved and not yet handed out: `next..limit`.
#[derive(Debug, Default)]
struct Block {
    next: u64,
    limit: u64,
}

impl StoreInsertionNumbers {
    /// How many numbers one reservation takes.
    pub const BLOCK_SIZE: u64 = 4096;

    /// How many times a reservation reruns after losing a write conflict,
    /// which only another counter on the same key can cause.
    const RESERVE_RETRIES: usize = 16;

    /// A counter kept under `key` in `store`. The host must write nothing
    /// else to that key.
    pub fn new(store: Arc<dyn KeyValueStore>, key: Vec<u8>) -> Self {
        Self::with_block_size(store, key, Self::BLOCK_SIZE)
    }

    /// As [`StoreInsertionNumbers::new`], reserving `block_size` numbers at a
    /// time. For tests.
    pub fn with_block_size(store: Arc<dyn KeyValueStore>, key: Vec<u8>, block_size: u64) -> Self {
        assert!(block_size > 0, "a block holds at least one number");
        Self {
            store,
            key,
            block_size,
            block: Mutex::new(Block::default()),
        }
    }

    /// Reserves the next block: returns its first number and its limit, the
    /// new high-water mark, once the reservation has committed.
    async fn reserve(&self, block_size: u64) -> Result<(u64, u64), Error> {
        let mut attempt = 0;
        loop {
            let tx = self.store.begin(true, TxIsolation::Snapshot).await?;
            let mark = match tx.get(&self.key).await {
                Ok(item) => decode_mark(item.value()),
                Err(KvError::KeyNotFound) => Ok(1),
                Err(e) => Err(e.into()),
            };
            let limit = mark.and_then(|mark| {
                mark.checked_add(block_size)
                    .map(|limit| (mark, limit))
                    .ok_or_else(|| Error::Corrupt {
                        reason: "the insertion counter is exhausted".into(),
                    })
            });
            let (mark, limit) = match limit {
                Ok(pair) => pair,
                Err(e) => {
                    tx.discard();
                    return Err(e);
                }
            };
            if let Err(e) = tx.set(Entry::new(self.key.clone(), limit.to_be_bytes().to_vec())) {
                tx.discard();
                return Err(e.into());
            }
            match tx.commit().await {
                Ok(_) => return Ok((mark, limit)),
                Err(KvError::Conflict) if attempt < Self::RESERVE_RETRIES => attempt += 1,
                Err(e) => return Err(e.into()),
            }
        }
    }
}

#[async_trait]
impl InsertionNumbers for StoreInsertionNumbers {
    async fn next(&self) -> Result<u64, Error> {
        let mut block = self.block.lock().await;
        if block.next >= block.limit {
            let block_size = kv::failpoints::value("document.insertion.block_size")
                .and_then(|size| size.parse().ok())
                .filter(|&size| size > 0)
                .unwrap_or(self.block_size);
            let (next, limit) = self.reserve(block_size).await?;
            kv::crash_point!("document.insertion.reserve.after_commit");
            *block = Block { next, limit };
        }
        let number = block.next;
        block.next += 1;
        Ok(number)
    }
}

impl fmt::Debug for StoreInsertionNumbers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoreInsertionNumbers")
            .field("key", &self.key)
            .field("block_size", &self.block_size)
            .finish_non_exhaustive()
    }
}

/// Reads a high-water mark value: a `u64`, big endian.
pub fn decode_mark(value: &[u8]) -> Result<u64, Error> {
    let bytes: [u8; 8] = value.try_into().map_err(|_| Error::Corrupt {
        reason: "the insertion counter is not 8 bytes".into(),
    })?;
    Ok(u64::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::Path;

    use bson::doc;

    use super::*;
    use crate::{Collection, DocumentId, Keyspace};

    const KEY: &[u8] = b"counter";

    #[derive(Clone, Copy, Debug)]
    enum Backend {
        Fjall,
        Slate,
    }

    const BACKENDS: [Backend; 2] = [Backend::Fjall, Backend::Slate];

    /// A store on `dir`, which can be closed and opened again.
    async fn open(backend: Backend, dir: &Path) -> Arc<dyn KeyValueStore> {
        match backend {
            Backend::Fjall => Arc::new(kv::fjall::FjallDb::open(dir.join("fjall")).unwrap()),
            Backend::Slate => Arc::new(kv::slate::SlateDb::on_local_dir(dir).await.unwrap()),
        }
    }

    fn counter(store: &Arc<dyn KeyValueStore>, block_size: u64) -> StoreInsertionNumbers {
        StoreInsertionNumbers::with_block_size(store.clone(), KEY.to_vec(), block_size)
    }

    async fn mark(store: &Arc<dyn KeyValueStore>) -> u64 {
        let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
        let mark = decode_mark(tx.get(KEY).await.unwrap().value()).unwrap();
        tx.discard();
        mark
    }

    fn collection(numbers: Arc<dyn InsertionNumbers>) -> Collection {
        Collection::open(
            Keyspace {
                records: b"r:".to_vec(),
                internal: b"i:".to_vec(),
                record_meta: 9,
            },
            numbers,
        )
    }

    #[tokio::test]
    async fn no_insertion_numbers_is_always_0() {
        assert_eq!(NoInsertionNumbers.next().await.unwrap(), 0);
        assert_eq!(NoInsertionNumbers.next().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn numbers_increase_across_blocks_and_reopening() {
        for backend in BACKENDS {
            let dir = tempfile::tempdir().unwrap();
            let store = open(backend, dir.path()).await;
            let numbers = counter(&store, 3);
            let mut taken = vec![];
            for _ in 0..7 {
                taken.push(numbers.next().await.unwrap());
            }
            // Counting from 1, never 0; three blocks reserved.
            assert_eq!(taken, (1..=7).collect::<Vec<_>>(), "{backend:?}");
            assert_eq!(mark(&store).await, 10, "{backend:?}");
            drop(numbers);
            store.close().await.unwrap();
            drop(store);

            // The rest of the third block is wasted, never handed out again.
            let store = open(backend, dir.path()).await;
            let numbers = counter(&store, 3);
            assert_eq!(numbers.next().await.unwrap(), 10, "{backend:?}");
            assert_eq!(mark(&store).await, 13, "{backend:?}");
            drop(numbers);
            store.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn numbers_increase_across_a_drop_and_re_creation() {
        for backend in BACKENDS {
            let dir = tempfile::tempdir().unwrap();
            let store = open(backend, dir.path()).await;
            let c = collection(Arc::new(counter(&store, 2)));
            let id = DocumentId::from(&b"a"[..]);
            let mut last = 0;
            for _ in 0..3 {
                let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
                let stored = c.insert(&*tx, &id, doc! {}).await.unwrap();
                assert!(stored.insertion > last, "{backend:?}");
                last = stored.insertion;
                tx.commit().await.unwrap();
                let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
                assert!(c.drop_all(&*tx).await.unwrap(), "{backend:?}");
                tx.commit().await.unwrap();
            }
            store.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn no_number_repeats_under_concurrent_inserts() {
        for backend in BACKENDS {
            let dir = tempfile::tempdir().unwrap();
            let store = open(backend, dir.path()).await;
            let c = collection(Arc::new(counter(&store, 7)));
            let tasks: Vec<_> = (0..8)
                .map(|t| {
                    let (store, c) = (store.clone(), c.clone());
                    tokio::spawn(async move {
                        let mut numbers = vec![];
                        for i in 0..50 {
                            let id = DocumentId::from(format!("{t}-{i}").as_bytes());
                            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
                            numbers.push(c.insert(&*tx, &id, doc! {}).await.unwrap().insertion);
                            tx.commit().await.unwrap();
                        }
                        numbers
                    })
                })
                .collect();
            let mut all = BTreeSet::new();
            for task in tasks {
                for n in task.await.unwrap() {
                    assert!(all.insert(n), "{backend:?}: {n} handed out twice");
                }
            }
            assert_eq!(all.len(), 400, "{backend:?}");
            store.close().await.unwrap();
        }
    }

    /// Not a supported setup (one counter per store), but not one that can
    /// repeat a number either: reservations race, and one that keeps losing
    /// gives up with an error rather than a number.
    #[tokio::test]
    async fn two_counters_on_one_store_never_repeat_a_number() {
        for backend in BACKENDS {
            let dir = tempfile::tempdir().unwrap();
            let store = open(backend, dir.path()).await;
            let tasks: Vec<_> = (0..2)
                .map(|_| {
                    let numbers = counter(&store, 3);
                    tokio::spawn(async move {
                        let mut taken = vec![];
                        for _ in 0..60 {
                            match numbers.next().await {
                                Ok(n) => taken.push(n),
                                Err(Error::Kv(KvError::Conflict)) => {}
                                Err(e) => panic!("{e}"),
                            }
                        }
                        taken
                    })
                })
                .collect();
            let mut all = BTreeSet::new();
            for task in tasks {
                for n in task.await.unwrap() {
                    assert!(all.insert(n), "{backend:?}: {n} handed out twice");
                }
            }
            assert!(all.len() >= 60, "{backend:?}: {}", all.len());
            store.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_failed_data_transaction_leaves_a_gap() {
        for backend in BACKENDS {
            let dir = tempfile::tempdir().unwrap();
            let store = open(backend, dir.path()).await;
            let c = collection(Arc::new(counter(&store, 4096)));
            let id = DocumentId::from(&b"a"[..]);
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let lost = c.insert(&*tx, &id, doc! {}).await.unwrap().insertion;
            tx.discard();
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            let kept = c.insert(&*tx, &id, doc! {}).await.unwrap().insertion;
            tx.commit().await.unwrap();
            assert_eq!(kept, lost + 1, "{backend:?}");
            store.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_reservation_that_never_committed_is_not_reused() {
        for backend in BACKENDS {
            let dir = tempfile::tempdir().unwrap();
            let store = open(backend, dir.path()).await;
            let first = counter(&store, 4);
            let mut taken = vec![];
            for _ in 0..4 {
                taken.push(first.next().await.unwrap());
            }
            // The next reservation, cut off before its commit.
            let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
            tx.set(Entry::new(KEY.to_vec(), 9u64.to_be_bytes().to_vec()))
                .unwrap();
            tx.discard();
            drop(first);
            store.close().await.unwrap();
            drop(store);

            let store = open(backend, dir.path()).await;
            let next = counter(&store, 4).next().await.unwrap();
            assert!(
                taken.iter().all(|&n| n < next),
                "{backend:?}: {next} after {taken:?}"
            );
            store.close().await.unwrap();
        }
    }

    #[test]
    fn a_damaged_mark_is_an_error() {
        assert!(decode_mark(&[0; 7]).is_err());
        assert_eq!(decode_mark(&5u64.to_be_bytes()).unwrap(), 5);
    }

    #[tokio::test]
    async fn an_exhausted_counter_is_an_error() {
        let store: Arc<dyn KeyValueStore> =
            Arc::new(kv::slate::SlateDb::in_memory().await.unwrap());
        let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
        tx.set(Entry::new(
            KEY.to_vec(),
            (u64::MAX - 1).to_be_bytes().to_vec(),
        ))
        .unwrap();
        tx.commit().await.unwrap();
        assert!(counter(&store, 2).next().await.is_err());
    }
}
