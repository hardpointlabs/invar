//! Server-side cursors (`mongo/papertrail/research/07-session-cursor-state.md`).
//!
//! A `find` whose results don't fit in its first batch leaves a cursor open,
//! which the client pages through with `getMore` and may close early with
//! `killCursors`. Drivers may send those on any connection to the server, so
//! the registry is shared by all of a listener's connections.
//!
//! A cursor doesn't hold a transaction open. It records where its last batch
//! ended, and each `getMore` reads the next batch from a fresh snapshot,
//! starting just after that document. Every batch is consistent in itself and
//! no document is returned twice, but a later batch sees writes committed
//! since the earlier ones.
//!
//! Cursors idle for longer than the idle timeout are dropped; a `getMore` for
//! one then fails with `CursorNotFound`, like one for an id that never
//! existed.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bson::Document;
use document::DocumentId;

use crate::filter::Filter;
use crate::namespace::Namespace;
use crate::projection::Projection;

/// How long a cursor can sit unused before it is dropped.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Where a cursor's next batch comes from.
#[derive(Debug, Clone)]
pub enum CursorSource {
    /// The collection, read afresh for each batch.
    Scan {
        filter: Filter,
        /// The id of the last document returned; the next batch starts after it.
        resume_after: DocumentId,
    },
    /// Documents already read and sorted (by a `find` with `sort`), which have
    /// no stable position in the collection to resume from. They are a copy
    /// taken at the `find`'s snapshot and are held in memory until returned,
    /// killed or idle past the timeout. `skip` and `limit` are already applied.
    Sorted(VecDeque<Document>),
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
    /// out, another `getMore` for it finds nothing.
    pub fn take(&self, id: i64) -> Option<CursorState> {
        self.lock().remove(&id).map(|e| e.state)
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
    /// collection or database does to the cursors on it.
    pub fn kill_where(&self, pred: impl Fn(&Namespace) -> bool) {
        self.lock().retain(|_, e| !pred(&e.state.ns));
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
            source: CursorSource::Scan {
                filter: Filter::all(),
                resume_after: DocumentId::from(&b"k"[..]),
            },
            remaining: None,
            projection: None,
        }
    }

    #[test]
    fn open_take_restore_kill() {
        let reg = CursorRegistry::default();
        let id = reg.open(state());
        assert!(id > 0);
        let s = reg.take(id).unwrap();
        assert!(
            reg.take(id).is_none(),
            "taken cursors are out of the registry"
        );
        reg.restore(id, s);
        assert!(reg.kill(id));
        assert!(!reg.kill(id));
        assert!(reg.take(id).is_none());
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
        assert!(reg.take(id).is_none());
    }
}
