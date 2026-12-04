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

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use crate::keyspace::Keyspace;

/// The gates of one store's collections, by the collection's internal
/// prefix. A gate lives as long as someone holds or waits on it.
#[derive(Default)]
pub struct CatalogGates {
    gates: Mutex<HashMap<Vec<u8>, Weak<RwLock<()>>>>,
}

/// Held by a document write for its whole transaction.
pub struct CatalogReadGuard {
    _guard: OwnedRwLockReadGuard<()>,
}

/// Held by index DDL, or a drop, for its whole run.
pub struct CatalogWriteGuard {
    internal: Vec<u8>,
    _guard: OwnedRwLockWriteGuard<()>,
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
            _guard: self.gate(keyspace).write_owned().await,
        }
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
    async fn unheld_gates_are_forgotten() {
        let gates = CatalogGates::new();
        for i in 0..100u8 {
            drop(gates.read(&ks(&[i])).await);
        }
        drop(gates.read(&ks(b"z")).await);
        assert!(gates.gates.lock().unwrap().len() <= 2);
    }
}
