//! Server-side cursors (`mongo/papertrail/research/07-session-cursor-state.md`).
//!
//! A `find` whose results don't fit in its first batch leaves a cursor open,
//! which the client pages through with `getMore` and may close early with
//! `killCursors`. Drivers may send those on any connection to the server, so
//! the registry is shared by all of a listener's connections.
//!
//! A cursor doesn't hold a transaction open. It records its access path
//! (see [`crate::plan`]) and where its last batch ended, and each `getMore`
//! reads the next batch from a fresh snapshot, starting just after that
//! position. Every batch is consistent in itself, but a later batch sees
//! writes committed since the earlier ones. Over the records, no document is
//! returned twice. Over an index, a document whose key moves backward past
//! the cursor between batches is missed, and one whose key moves forward
//! past it is returned again: both are accepted (query planning RFC).
//!
//! If the index a cursor reads is dropped, or becomes multikey, between
//! batches, the next `getMore` re-plans the read against the indexes there
//! are then. It skips every document the old plan would already have
//! returned, by working out each document's position in the old index from
//! the copied definition ([`Passed`]). A union (see [`crate::plan`]) resumes
//! at a branch and a position within it; if any of its branches' indexes
//! changes, everything up to there counts as returned.
//!
//! A cursor opened in a transaction (see [`crate::transaction`]) belongs to
//! it. Its batches are read in the transaction, not from fresh snapshots, so
//! only a `getMore` in the same transaction finds it, and it closes when the
//! transaction ends.
//!
//! Cursors idle for longer than the idle timeout are dropped; a `getMore` for
//! one then fails with `CursorNotFound`, like one for an id that never
//! existed.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bson::Document;
use document::{
    DocumentId, EntryPosition, IndexBounds, IndexDefinition, KeyRanges, ScanDirection, Stored,
};

use crate::filter::Filter;
use crate::namespace::Namespace;
use crate::plan::Access;
use crate::projection::Projection;
use crate::sort::SortSpec;
use crate::transaction::TransactionId;

/// How long a cursor can sit unused before it is dropped.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Where a cursor's next batch comes from.
#[derive(Debug, Clone)]
pub enum CursorSource {
    /// Read afresh for each batch.
    Read(Box<ReadCursor>),
    /// Documents already read and sorted (by a `find` with a `sort` no index
    /// provided), which have no stable position to resume from. They are a
    /// copy taken at the `find`'s snapshot and are held in memory until
    /// returned, killed or idle past the timeout. `skip` and `limit` are
    /// already applied.
    Sorted(VecDeque<Document>),
}

/// A read that resumes where its last batch ended.
#[derive(Debug, Clone)]
pub struct ReadCursor {
    pub filter: Filter,
    /// The `find`'s sort, if the access path provides it: kept to re-plan.
    pub sort: Option<SortSpec>,
    pub access: Access,
    /// Where the last batch ended; from the start if `None`.
    pub resume_after: Option<Resume>,
    /// What the read covered with the plans it used before it was
    /// re-planned: a document in one of them was returned already.
    pub passed: Vec<Passed>,
}

/// Where a read is in its access path.
#[derive(Debug, Clone, PartialEq)]
pub enum Resume {
    /// After this record.
    Record(DocumentId),
    /// After this index entry.
    Entry(EntryPosition),
    /// In a union, at branch `branch`: after `within`, or at its start.
    Union {
        branch: usize,
        within: Option<Box<Resume>>,
    },
}

/// A part of an access path that has been read: an index's bounds up to a
/// position (or all of them), or one record. Used for the plans a cursor
/// used before it was re-planned, and for the earlier branches of a union.
/// Whether a document is in it is worked out from the document alone.
#[derive(Debug, Clone)]
pub enum Passed {
    Index {
        def: IndexDefinition,
        ranges: KeyRanges,
        /// The last entry read; `None` if every entry within the bounds was.
        position: Option<EntryPosition>,
        /// Which way the index was read.
        direction: ScanDirection,
    },
    Record(DocumentId),
}

impl Passed {
    pub fn index(
        def: IndexDefinition,
        bounds: &IndexBounds,
        position: Option<EntryPosition>,
        direction: ScanDirection,
    ) -> Result<Self, document::Error> {
        let ranges = KeyRanges::new(&def, bounds)?;
        Ok(Passed::Index {
            def,
            ranges,
            position,
            direction,
        })
    }

    /// Whether reading this part yielded `stored`, so that the read had
    /// already returned it if it matched. In an index read forward: its first
    /// key within the bounds is at or before the position (as an index scan
    /// yields a document at that key); read backward, its last key is at or
    /// after it. A document with no key there, or whose keys the index can't
    /// extract, wasn't yielded.
    pub fn returned(&self, stored: &Stored) -> bool {
        match self {
            Passed::Record(id) => stored.id == *id,
            Passed::Index {
                def,
                ranges,
                position,
                direction,
            } => match ranges.keys_in(def, &stored.doc) {
                Ok(keys) => {
                    let met = match direction {
                        ScanDirection::Forward => keys.into_iter().next(),
                        ScanDirection::Backward => keys.into_iter().next_back(),
                    };
                    met.is_some_and(|key| match position {
                        Some(position) => {
                            let at = EntryPosition::new(key, stored.id.clone());
                            match direction {
                                ScanDirection::Forward => at <= *position,
                                ScanDirection::Backward => at >= *position,
                            }
                        }
                        None => true,
                    })
                }
                Err(_) => false,
            },
        }
    }
}

/// What a cursor needs to produce its next batch.
#[derive(Debug, Clone)]
pub struct CursorState {
    pub ns: Namespace,
    pub source: CursorSource,
    /// Documents still allowed by the `find`'s limit, if it had one. Not used
    /// by [`CursorSource::Sorted`], whose documents are already limited.
    pub remaining: Option<u64>,
    /// Applied to each document as it is returned.
    pub projection: Option<Projection>,
    /// The transaction the cursor belongs to, if it was opened in one.
    pub transaction: Option<TransactionId>,
}

struct Entry {
    state: CursorState,
    last_used: Instant,
}

/// The open cursors, by id.
pub struct CursorRegistry {
    cursors: Mutex<HashMap<i64, Entry>>,
    idle_timeout: Duration,
}

impl Default for CursorRegistry {
    fn default() -> Self {
        Self::new(IDLE_TIMEOUT)
    }
}

impl CursorRegistry {
    pub fn new(idle_timeout: Duration) -> Self {
        Self {
            cursors: Mutex::new(HashMap::new()),
            idle_timeout,
        }
    }

    /// Opens a cursor and returns its id: positive, and never 0, which means
    /// "no cursor" on the wire.
    pub fn open(&self, state: CursorState) -> i64 {
        let mut cursors = self.lock();
        loop {
            let mut bytes = [0u8; 8];
            rand::rand_core::Rng::fill_bytes(&mut rand::rng(), &mut bytes);
            let id = i64::from_be_bytes(bytes) & i64::MAX;
            if id != 0 && !cursors.contains_key(&id) {
                cursors.insert(
                    id,
                    Entry {
                        state,
                        last_used: Instant::now(),
                    },
                );
                return id;
            }
        }
    }

    /// Takes a cursor out of the registry to produce a batch from it. Put it
    /// back with [`CursorRegistry::restore`] if it isn't exhausted. While it's
    /// out, another `getMore` for it finds nothing. Nor does one from outside
    /// the transaction the cursor belongs to, or in a transaction it doesn't
    /// belong to.
    pub fn take(&self, id: i64, transaction: Option<TransactionId>) -> Option<CursorState> {
        let mut cursors = self.lock();
        if cursors.get(&id)?.state.transaction != transaction {
            return None;
        }
        cursors.remove(&id).map(|e| e.state)
    }

    pub fn restore(&self, id: i64, state: CursorState) {
        self.lock().insert(
            id,
            Entry {
                state,
                last_used: Instant::now(),
            },
        );
    }

    /// Closes a cursor. Returns whether it was open.
    pub fn kill(&self, id: i64) -> bool {
        self.lock().remove(&id).is_some()
    }

    /// Closes every cursor whose namespace satisfies `pred`, as dropping a
    /// collection or database does to the cursors on it. Except those of a
    /// transaction, whose snapshot still has the collection.
    pub fn kill_where(&self, pred: impl Fn(&Namespace) -> bool) {
        self.lock()
            .retain(|_, e| e.state.transaction.is_some() || !pred(&e.state.ns));
    }

    /// Closes the cursors of a transaction that has ended.
    pub fn kill_transaction(&self, id: TransactionId) {
        self.lock().retain(|_, e| e.state.transaction != Some(id));
    }

    /// Locks the registry, first dropping cursors idle past the timeout.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<i64, Entry>> {
        let mut cursors = self.cursors.lock().expect("cursor registry mutex poisoned");
        let timeout = self.idle_timeout;
        cursors.retain(|_, e| e.last_used.elapsed() < timeout);
        cursors
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> CursorState {
        CursorState {
            ns: Namespace::new("db", "c").unwrap(),
            source: CursorSource::Read(Box::new(ReadCursor {
                filter: Filter::all(),
                sort: None,
                access: Access::CollScan,
                resume_after: Some(Resume::Record(DocumentId::from(&b"k"[..]))),
                passed: vec![],
            })),
            remaining: None,
            projection: None,
            transaction: None,
        }
    }

    #[test]
    fn open_take_restore_kill() {
        let reg = CursorRegistry::default();
        let id = reg.open(state());
        assert!(id > 0);
        let s = reg.take(id, None).unwrap();
        assert!(
            reg.take(id, None).is_none(),
            "taken cursors are out of the registry"
        );
        reg.restore(id, s);
        assert!(reg.kill(id));
        assert!(!reg.kill(id));
        assert!(reg.take(id, None).is_none());
    }

    #[test]
    fn ids_are_distinct() {
        let reg = CursorRegistry::default();
        let ids: std::collections::HashSet<_> = (0..1000).map(|_| reg.open(state())).collect();
        assert_eq!(ids.len(), 1000);
    }

    #[test]
    fn idle_cursors_expire() {
        let reg = CursorRegistry::new(Duration::from_millis(20));
        let id = reg.open(state());
        std::thread::sleep(Duration::from_millis(40));
        assert!(reg.take(id, None).is_none());
    }
}
