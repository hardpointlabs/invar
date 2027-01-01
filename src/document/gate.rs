//! `CatalogGate`: keeps index DDL apart from in-flight document writes.
//!
//! A write transaction that read a collection's catalog before an index was
//! registered, and commits after, would leave its document unindexed:
//! snapshot isolation doesn't conflict the write's catalog read with the
//! DDL's catalog write. Invar has a single writer per store, so an
//! in-process lock is enough to rule that out. Per collection:
//!
//! * every transaction that writes documents holds the **read** side from
//!   before it begins until it commits or is discarded (and across reruns);
//! * index DDL ([`crate::Collection::create_index`]), and dropping the
//!   collection, hold the **write** side for their whole run.
//!
//! The host keeps one [`CatalogGates`] per store and must take the gate on
//! every document write path once any collection may have an index.
//! [`crate::Collection::create_index`] requires the write guard; the write
//! methods can't check that the read guard is held.
//!
//! # Transactions that take their gates late
//!
//! A transaction over several commands learns which collections it writes one
//! by one, after its snapshot was taken, so it can't hold their gates from
//! before it began. DDL may have run in between, which its snapshot doesn't
//! show. Such a transaction takes a [`CatalogMark`] ([`CatalogGates::mark`])
//! before it begins and, once it has a collection's read gate, asks
//! [`CatalogGates::changed_since`] whether the collection's write gate was
//! released since the mark. If it was, the transaction must not write there.
//! If not, no DDL ran since before the snapshot, and none can until the gate
//! is released: the same as having held it all along.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use crate::keyspace::Keyspace;

/// The gates of one store's collections, by the collection's internal
/// prefix. A gate lives as long as someone holds or waits on it.
#[derive(Default)]
pub struct CatalogGates {
    gates: Mutex<HashMap<Vec<u8>, Weak<RwLock<()>>>>,
    changes: Arc<Mutex<Changes>>,
}

/// Which collections' write gates were released while a mark was held.
#[derive(Default)]
struct Changes {
    /// Counts releases of write gates, over all collections.
    epoch: u64,
    /// The epochs of the marks held, with how many there are of each.
    marks: BTreeMap<u64, usize>,
    /// By internal prefix, the epoch of the last release later than the
    /// oldest mark held. Empty when no mark is held.
    released: HashMap<Vec<u8>, u64>,
}

fn lock(changes: &Mutex<Changes>) -> std::sync::MutexGuard<'_, Changes> {
    changes.lock().expect("catalog changes mutex poisoned")
}

/// A point in time to ask [`CatalogGates::changed_since`] about.
pub struct CatalogMark {
    epoch: u64,
    changes: Arc<Mutex<Changes>>,
}

impl Drop for CatalogMark {
    fn drop(&mut self) {
        let mut changes = lock(&self.changes);
        if let Some(n) = changes.marks.get_mut(&self.epoch) {
            *n -= 1;
            if *n == 0 {
                changes.marks.remove(&self.epoch);
            }
        }
        // Forget the releases no mark left is older than.
        match changes.marks.keys().next().copied() {
            Some(oldest) => changes.released.retain(|_, epoch| *epoch > oldest),
            None => changes.released.clear(),
        }
    }
}

/// Held by a document write for its whole transaction.
pub struct CatalogReadGuard {
    _guard: OwnedRwLockReadGuard<()>,
}

/// Held by index DDL, or a drop, for its whole run.
pub struct CatalogWriteGuard {
    internal: Vec<u8>,
    changes: Arc<Mutex<Changes>>,
    _guard: OwnedRwLockWriteGuard<()>,
}

/// Records the release. Runs before the guard's fields are dropped, so
/// whoever takes the gate next sees it.
impl Drop for CatalogWriteGuard {
    fn drop(&mut self) {
        let mut changes = lock(&self.changes);
        changes.epoch += 1;
        if !changes.marks.is_empty() {
            let epoch = changes.epoch;
            changes
                .released
                .insert(std::mem::take(&mut self.internal), epoch);
        }
    }
}

impl CatalogWriteGuard {
    /// Whether this guard is the gate of the collection at `keyspace`.
    pub fn covers(&self, keyspace: &Keyspace) -> bool {
        self.internal == keyspace.internal
    }
}

impl CatalogGates {
    pub fn new() -> Self {
        Self::default()
    }

    fn gate(&self, keyspace: &Keyspace) -> Arc<RwLock<()>> {
        let mut gates = self.gates.lock().expect("catalog gates mutex poisoned");
        if let Some(gate) = gates.get(&keyspace.internal).and_then(Weak::upgrade) {
            return gate;
        }
        // Forget gates nobody holds before adding one.
        gates.retain(|_, gate| gate.strong_count() > 0);
        let gate = Arc::new(RwLock::new(()));
        gates.insert(keyspace.internal.clone(), Arc::downgrade(&gate));
        gate
    }

    /// Waits for the read side of the collection's gate.
    pub async fn read(&self, keyspace: &Keyspace) -> CatalogReadGuard {
        CatalogReadGuard {
            _guard: self.gate(keyspace).read_owned().await,
        }
    }

    /// Waits for the write side of the collection's gate.
    pub async fn write(&self, keyspace: &Keyspace) -> CatalogWriteGuard {
        CatalogWriteGuard {
            internal: keyspace.internal.clone(),
            changes: self.changes.clone(),
            _guard: self.gate(keyspace).write_owned().await,
        }
    }

    /// Marks this moment. Take it before beginning the store transaction
    /// whose snapshot it stands for.
    pub fn mark(&self) -> CatalogMark {
        let mut changes = lock(&self.changes);
        let epoch = changes.epoch;
        *changes.marks.entry(epoch).or_default() += 1;
        CatalogMark {
            epoch,
            changes: self.changes.clone(),
        }
    }

    /// Whether the collection's write gate was released since `mark` was
    /// taken. Ask while holding its read gate.
    pub fn changed_since(&self, mark: &CatalogMark, keyspace: &Keyspace) -> bool {
        lock(&self.changes)
            .released
            .get(&keyspace.internal)
            .is_some_and(|epoch| *epoch > mark.epoch)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn ks(name: &[u8]) -> Keyspace {
        Keyspace {
            records: [b"r", name].concat(),
            internal: [b"i", name].concat(),
            record_meta: 1,
        }
    }

    #[tokio::test]
    async fn writers_wait_for_readers_and_collections_are_independent() {
        let gates = Arc::new(CatalogGates::new());
        let read = gates.read(&ks(b"a")).await;
        let g = gates.clone();
        let writer = tokio::spawn(async move { g.write(&ks(b"a")).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!writer.is_finished());
        // Another collection's gate is free.
        let other = gates.write(&ks(b"b")).await;
        assert!(other.covers(&ks(b"b")) && !other.covers(&ks(b"a")));
        drop(read);
        let w = writer.await.unwrap();
        assert!(w.covers(&ks(b"a")));
    }

    #[tokio::test]
    async fn a_mark_sees_the_write_gates_released_after_it() {
        let gates = CatalogGates::new();
        drop(gates.write(&ks(b"a")).await);
        let first = gates.mark();
        assert!(!gates.changed_since(&first, &ks(b"a")));
        // Held across the mark, released after it: a change.
        let held = gates.write(&ks(b"a")).await;
        let second = gates.mark();
        drop(held);
        drop(gates.write(&ks(b"b")).await);
        let third = gates.mark();
        for (mark, a, b) in [
            (&first, true, true),
            (&second, true, true),
            (&third, false, false),
        ] {
            assert_eq!(gates.changed_since(mark, &ks(b"a")), a);
            assert_eq!(gates.changed_since(mark, &ks(b"b")), b);
        }
        // Read gates change nothing.
        drop(gates.read(&ks(b"c")).await);
        assert!(!gates.changed_since(&first, &ks(b"c")));

        // Only what a mark still needs is remembered.
        drop((first, second));
        assert!(lock(&gates.changes).released.is_empty());
        drop(third);
        drop(gates.write(&ks(b"a")).await);
        let changes = lock(&gates.changes);
        assert!(changes.released.is_empty() && changes.marks.is_empty());
    }

    #[tokio::test]
    async fn unheld_gates_are_forgotten() {
        let gates = CatalogGates::new();
        for i in 0..100u8 {
            drop(gates.read(&ks(&[i])).await);
        }
        drop(gates.read(&ks(b"z")).await);
        assert!(gates.gates.lock().unwrap().len() <= 2);
    }
}
