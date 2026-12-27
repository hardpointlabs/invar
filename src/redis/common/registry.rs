//! In-memory tracking of clients blocked 'watching' keys for changes, in the
//! spirit of the Go `redis/common` watcher registry.
//!
//! Go relies on the fact that each connection's goroutine is pinned to a
//! thread and can block on a plain channel. Tokio makes no such promise, so
//! here the registry hands out a `tokio` channel instead: a blocked command
//! `await`s it, and a writer that claims the waiter delivers the result
//! through the channel without ever holding the registry's mutex across an
//! await point.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kv::kv::Error as KvError;
use tokio::sync::{oneshot, Notify};
use tokio::time::Instant;

/// Value delivered to a blocked waiter once a matching write lands.
#[derive(Debug, Clone, PartialEq)]
pub struct PopResult {
    pub key: Vec<u8>,
    pub member: Vec<u8>,
    pub score: f64,
}

/// A wake signal delivered to a blocked `XREAD` waiter.
///
/// The blocker (`XADD`) has appended an entry to [`Self::public_key`] and that
/// write has committed; the blocked XREAD re-reads the streams it registered
/// for and returns the fresh entries.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamResult {
    /// The public key of the stream that gained the new entry.
    pub public_key: Vec<u8>,
}

/// The kind of blocked operation a waiter belongs to. The writer claims a
/// waiter only from a queue it shares, so a queue never mixes kinds, but the
/// registry records the kind so a writer can confirm it is serving the right
/// kind of waiter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitKind {
    /// A `BZPOPMIN` (`want_min == true`) or `BZPOPMAX` waiter.
    Pop { want_min: bool },
    /// A blocked `XREAD` waiter.
    Stream,
}

/// The single value delivered to a blocked waiter by the writer that claims
/// it. One variant per blocking command, so the registry's register/claim/wake
/// bookkeeping stays identical as more blocking commands (`BLPOP`, `BRPOP`,
/// `BRPOPLPUSH`, &c.) are added — each gains a variant carrying the result its
/// waiter needs.
#[derive(Debug, Clone, PartialEq)]
pub enum BlockResult {
    /// The element popped on a `BZPOPMIN`/`BZPOPMAX` waiter's behalf.
    Pop(PopResult),
    /// A wake signal telling a blocked `XREAD` waiter to re-read its streams.
    Stream(StreamResult),
}

/// An in-flight blocked client waiting for a result on one or more keys.
struct Waiter {
    id: u64,
    /// Every public key this waiter is registered under, so it can be found
    /// and removed in O(queues) without an ownership registry.
    keys: Vec<Vec<u8>>,
    /// What the waiter is waiting for and how the writer must serve it.
    kind: WaitKind,
    /// The delivery channel; `None` once a claim has woken the waiter.
    tx: Mutex<Option<oneshot::Sender<BlockResult>>>,
    /// Tells a registered pop waiter to read its keys again without leaving
    /// its queues: a write it was not handed a member by has committed (see
    /// [`WatchRegistry::pop_notification`]), or a claim on it was released.
    retry: Notify,
}

/// A single decision recorded inside a [`crate::common::DbOp`]: "this waiter
/// will receive this result".
///
/// The writer's DbOp calls [`Claim::set_result`] after building the result on
/// the waiter's behalf, then either:
/// - [`Claim::wake`] once the transaction has committed, delivering the
///   result to the blocked client, or
/// - [`WatchRegistry::release_front`] on any failure, returning the waiter to
///   the front of its queues so it remains the longest-waiting client.
pub struct Claim {
    waiter: Arc<Waiter>,
    result: Option<BlockResult>,
    /// Set for a notification (see [`WatchRegistry::stream_notification`] and
    /// [`WatchRegistry::pop_notification`]): there is no claimed waiter, and
    /// waking signals every waiter of that kind registered at that moment.
    notify: Option<Arc<WatchRegistry>>,
}

impl Claim {
    /// `true` = BZPOPMIN, `false` = BZPOPMAX; informs the DbOp which element
    /// to pop. Only meaningful for pop waiters.
    pub fn want_min(&self) -> bool {
        matches!(self.waiter.kind, WaitKind::Pop { want_min: true })
    }

    /// Reports whether this is a blocked `XREAD` waiter rather than a pop
    /// waiter.
    pub fn is_stream(&self) -> bool {
        matches!(self.waiter.kind, WaitKind::Stream)
    }

    /// Attaches the claimed result to the claim. Call before [`Claim::wake`].
    pub fn set_result(&mut self, result: BlockResult) {
        self.result = Some(result);
    }

    /// Sends the claimed result to the blocked client while the write
    /// transaction that produced it has committed. Removes the delivery
    /// channel from the waiter afterwards.
    pub fn wake(&self) {
        if let Some(registry) = &self.notify {
            match self.waiter.kind {
                WaitKind::Stream => registry.wake_stream_waiters(&self.waiter.keys[0]),
                WaitKind::Pop { .. } => registry.nudge_pop_waiters(&self.waiter.keys[0]),
            }
            return;
        }
        if let WaitKind::Stream = self.waiter.kind {
            tracing::debug!(waiter_id = self.waiter.id, "stream waiter woken");
        }
        let sender = self.waiter.tx.lock().unwrap().take();
        if let (Some(sender), Some(result)) = (sender, &self.result) {
            let _ = sender.send(result.clone());
        }
    }
}

/// Write bookkeeping for one public storage key.
#[derive(Default)]
struct KeyWrites {
    /// Bumped each time a write to the key finishes. `WATCH` snapshots the
    /// value; `EXEC` aborts if it has moved — even for ABA writes (write then
    /// restore the original value).
    version: u64,
    /// Commits writing the key that have started but not yet returned. Their
    /// writes may already be visible in the store while `version` is still the
    /// old one, so `EXEC` must treat a watched key with any as changed.
    in_flight: usize,
}

/// Marks keys as being written for as long as one commit is in progress. See
/// [`WatchRegistry::begin_write`].
///
/// Dropping the guard records the write by bumping each key's version. That
/// includes a commit that failed in an unknown state, or whose future was
/// dropped part-way: watchers must assume it landed.
#[must_use = "dropping the guard immediately would not cover the commit"]
pub struct PendingWrite<'a> {
    registry: &'a WatchRegistry,
    keys: Vec<String>,
    /// Cleared when the commit is known to have written nothing.
    written: bool,
}

impl PendingWrite<'_> {
    /// Ends the write with the outcome of its commit. A write conflict is the
    /// one failure that guarantees nothing was written.
    pub fn finish<T>(mut self, outcome: &Result<T, KvError>) {
        self.written = !matches!(outcome, Err(KvError::Conflict));
    }
}

impl Drop for PendingWrite<'_> {
    fn drop(&mut self) {
        let mut map = self.registry.writes.lock().unwrap();
        for key in &self.keys {
            let entry = map.entry(key.clone()).or_default();
            entry.in_flight -= 1;
            if self.written {
                entry.version += 1;
            }
        }
    }
}

/// Process-wide registry mapping a public Redis key to the FIFO queue of
/// clients currently blocked waiting for a pop on that key, plus per-key write
/// bookkeeping used by `WATCH`/`EXEC` to detect concurrent and ABA writes.
///
/// Invariants:
/// - The longest-waiting client on any key is always the front of its queue.
/// - A single waiter may appear in multiple key queues (multi-key blocking).
/// - All mutations are guarded by a short-lived [`Mutex`]; no lock is ever
///   held across an await point.
pub struct WatchRegistry {
    inner: Mutex<Inner>,
    /// Write versions and in-flight commits for each public storage key.
    writes: Mutex<HashMap<String, KeyWrites>>,
    /// Global epoch bumped on every `FLUSHDB`/`FLUSHALL`. Watching sessions
    /// record the epoch at `WATCH` time and abort if it changed by `EXEC`.
    flush_epoch: AtomicU64,
}

struct Inner {
    waiters: HashMap<Vec<u8>, VecDeque<Arc<Waiter>>>,
    next_id: u64,
}

impl WatchRegistry {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                waiters: HashMap::new(),
                next_id: 1,
            }),
            writes: Mutex::new(HashMap::new()),
            flush_epoch: AtomicU64::new(0),
        }
    }

    /// Returns the current write version of `key` (0 if never written).
    pub fn get_version(&self, key: &str) -> u64 {
        self.writes
            .lock()
            .unwrap()
            .get(key)
            .map_or(0, |w| w.version)
    }

    /// Must be called immediately before committing a transaction that writes
    /// `keys`, and the returned guard held until the commit returns.
    ///
    /// `watched` pairs each key the transaction is conditional on with the
    /// version seen at `WATCH` time. Returns `None`, marking nothing, if any of
    /// them has since been written or is being written now. The check and the
    /// marking are one atomic step, so of two transactions that each write a
    /// key the other watches, at most one gets a guard.
    pub fn begin_write<'k>(
        &self,
        watched: impl IntoIterator<Item = (&'k str, u64)>,
        keys: Vec<String>,
    ) -> Option<PendingWrite<'_>> {
        let mut map = self.writes.lock().unwrap();
        let stale = watched.into_iter().any(|(key, seen)| {
            map.get(key)
                .map_or(seen != 0, |w| w.version != seen || w.in_flight > 0)
        });
        if stale {
            return None;
        }
        for key in &keys {
            map.entry(key.clone()).or_default().in_flight += 1;
        }
        drop(map);
        Some(PendingWrite {
            registry: self,
            keys,
            written: true,
        })
    }

    /// Returns the current flush epoch.
    pub fn flush_epoch(&self) -> u64 {
        self.flush_epoch.load(Ordering::Acquire)
    }

    /// Bumps the flush epoch. Called after a successful `FLUSHDB` or
    /// `FLUSHALL`, which logically deletes every key in the store, so all
    /// in-flight `WATCH` snapshots are invalidated.
    pub fn bump_flush_epoch(&self) {
        self.flush_epoch.fetch_add(1, Ordering::Release);
    }

    /// Inspects the front of the queue for `public_key` and, if a waiter is
    /// present, removes it from ALL of its registered key queues and returns
    /// a [`Claim`] that the caller must later either [`Claim::wake`] (on
    /// commit success) or [`WatchRegistry::release_front`] (on any failure).
    ///
    /// Returns `None` when there are no waiters for the key.
    ///
    /// Must be called from inside a DbOp — i.e. while the transaction is still
    /// in progress — so the element consumed on behalf of the waiter is
    /// removed atomically with the persisted write.
    pub fn try_claim(&self, public_key: &[u8]) -> Option<Claim> {
        let mut inner = self.inner.lock().unwrap();
        let queue = inner.waiters.get_mut(public_key)?;
        let waiter = queue.pop_front()?;
        if matches!(waiter.kind, WaitKind::Stream) {
            tracing::debug!(
                waiter_id = waiter.id,
                key = %String::from_utf8_lossy(public_key),
                "stream waiter claimed by writer"
            );
        }
        if queue.is_empty() {
            inner.waiters.remove(public_key);
        }

        // Remove this waiter from every key it registered under.
        for key in &waiter.keys {
            if key == public_key {
                continue;
            }
            if let Some(queue) = inner.waiters.get_mut(key) {
                queue.retain(|w| w.id != waiter.id);
                if queue.is_empty() {
                    inner.waiters.remove(key);
                }
            }
        }

        Some(Claim {
            waiter,
            result: None,
            notify: None,
        })
    }

    /// Returns a [`Claim`] that, when woken (after the writer's transaction
    /// has committed), wakes every `XREAD` waiter registered on `public_key`
    /// at that moment.
    ///
    /// Stream waiters only need a signal, since they re-read the stream.
    /// Serving them at wake time rather than claiming them inside the DbOp
    /// matters: a reader that registers and reads after the DbOp ran but
    /// before it committed misses the entry, and must still be signalled.
    pub fn stream_notification(self: &Arc<Self>, public_key: &[u8]) -> Claim {
        Claim {
            waiter: Arc::new(Waiter {
                id: 0,
                keys: vec![public_key.to_vec()],
                kind: WaitKind::Stream,
                tx: Mutex::new(None),
                retry: Notify::new(),
            }),
            result: None,
            notify: Some(self.clone()),
        }
    }

    /// Returns a [`Claim`] that, when woken (after the writer's transaction
    /// has committed), tells every `BZPOPMIN`/`BZPOPMAX` waiter still
    /// registered on `public_key` to read its keys again.
    ///
    /// A writer hands a member to the front waiter it claims inside its DbOp
    /// ([`Self::try_claim`]), but a waiter that registered after that point,
    /// and read before the commit, saw neither the member nor a claim. Nor
    /// does a single claim serve a waiter behind the front one when the write
    /// added more than one member. The waiters stay registered, keeping their
    /// place in the queues, and pop whatever they find themselves.
    pub fn pop_notification(self: &Arc<Self>, public_key: &[u8]) -> Claim {
        Claim {
            waiter: Arc::new(Waiter {
                id: 0,
                keys: vec![public_key.to_vec()],
                kind: WaitKind::Pop { want_min: true },
                tx: Mutex::new(None),
                retry: Notify::new(),
            }),
            result: None,
            notify: Some(self.clone()),
        }
    }

    fn nudge_pop_waiters(&self, public_key: &[u8]) {
        let nudged: Vec<Arc<Waiter>> = {
            let inner = self.inner.lock().unwrap();
            let Some(queue) = inner.waiters.get(public_key) else {
                return;
            };
            queue
                .iter()
                .filter(|w| matches!(w.kind, WaitKind::Pop { .. }))
                .cloned()
                .collect()
        };
        for waiter in nudged {
            waiter.retry.notify_one();
        }
    }

    fn wake_stream_waiters(&self, public_key: &[u8]) {
        let woken: Vec<Arc<Waiter>> = {
            let mut inner = self.inner.lock().unwrap();
            let Some(queue) = inner.waiters.get_mut(public_key) else {
                return;
            };
            let woken: Vec<Arc<Waiter>> = queue
                .iter()
                .filter(|w| matches!(w.kind, WaitKind::Stream))
                .cloned()
                .collect();
            for waiter in &woken {
                for key in &waiter.keys {
                    if let Some(queue) = inner.waiters.get_mut(key) {
                        queue.retain(|w| w.id != waiter.id);
                        if queue.is_empty() {
                            inner.waiters.remove(key);
                        }
                    }
                }
            }
            woken
        };
        for waiter in woken {
            if let Some(sender) = waiter.tx.lock().unwrap().take() {
                let _ = sender.send(BlockResult::Stream(StreamResult {
                    public_key: public_key.to_vec(),
                }));
            }
        }
    }

    /// Pushes a released claim's waiter back to the FRONT of each key's queue
    /// so it remains the longest-waiting client. Call when a transaction (or a
    /// later op in the same batch) fails after [`WatchRegistry::try_claim`]
    /// already ran.
    ///
    /// A released pop waiter is also told to read its keys again: while it
    /// was claimed it may have found a member of its own and put it back
    /// (see [`Registration::wait_pop`]), so it must not sleep on it.
    pub fn release_front(&self, claim: &Claim) {
        if claim.notify.is_some() {
            return;
        }
        {
            let mut inner = self.inner.lock().unwrap();
            for key in &claim.waiter.keys {
                inner
                    .waiters
                    .entry(key.clone())
                    .or_default()
                    .push_front(claim.waiter.clone());
            }
        }
        if let WaitKind::Pop { .. } = claim.waiter.kind {
            claim.waiter.retry.notify_one();
        }
    }

    /// Registers the caller as a `BZPOPMIN`/`BZPOPMAX` waiter on all `keys`,
    /// then blocks until one of them delivers a pop result or `timeout`
    /// elapses (`None` = wait indefinitely). See [`Self::block_inner`].
    pub async fn block(
        &self,
        keys: &[Vec<u8>],
        want_min: bool,
        timeout: Option<Duration>,
    ) -> Option<PopResult> {
        match self
            .block_inner(keys, WaitKind::Pop { want_min }, timeout)
            .await
        {
            Some(BlockResult::Pop(result)) => Some(result),
            Some(BlockResult::Stream(_)) => None,
            None => None,
        }
    }

    /// Registers the caller as a blocked XREAD waiter on all `keys`, then
    /// blocks until one of them gains a new entry or `timeout` elapses
    /// (`None` = wait indefinitely). See [`Self::block_inner`].
    pub async fn block_stream(
        &self,
        keys: &[Vec<u8>],
        timeout: Option<Duration>,
    ) -> Option<BlockResult> {
        tracing::debug!(keys = ?keys, timeout = ?timeout, "xread requesting block");
        self.block_inner(keys, WaitKind::Stream, timeout).await
    }

    /// Registers the caller as an XREAD waiter on `keys` without blocking.
    ///
    /// Register *before* reading the stream, then [`Registration::wait`] only
    /// if the read found nothing: a write landing between the read and a
    /// later registration would otherwise be missed until the next write.
    pub fn register_stream(&self, keys: &[Vec<u8>]) -> Registration<'_> {
        tracing::debug!(keys = ?keys, "xread registering");
        self.register(keys, WaitKind::Stream)
    }

    /// Registers the caller as a `BZPOPMIN` (`want_min`) or `BZPOPMAX` waiter
    /// on `keys` without blocking.
    ///
    /// As with [`Self::register_stream`], register *before* reading the keys.
    /// A writer may then claim the waiter while it reads, so a waiter that
    /// pops a member itself must [`Registration::withdraw`] before committing
    /// that pop, and leave the member be if it was claimed meanwhile.
    pub fn register_pop(&self, keys: &[Vec<u8>], want_min: bool) -> Registration<'_> {
        self.register(keys, WaitKind::Pop { want_min })
    }

    fn register(&self, keys: &[Vec<u8>], kind: WaitKind) -> Registration<'_> {
        let (tx, rx) = oneshot::channel();
        let waiter = {
            let mut inner = self.inner.lock().unwrap();
            let id = inner.next_id;
            inner.next_id += 1;
            let waiter = Arc::new(Waiter {
                id,
                keys: keys.to_vec(),
                kind,
                tx: Mutex::new(Some(tx)),
                retry: Notify::new(),
            });
            for key in keys {
                inner
                    .waiters
                    .entry(key.clone())
                    .or_default()
                    .push_back(waiter.clone());
            }
            waiter
        };
        Registration {
            registry: self,
            waiter,
            rx,
        }
    }

    /// Registers `kind` as a waiter on all `keys`, then blocks until a writer
    /// claims it and delivers a result, or `timeout` elapses (`None` = wait
    /// indefinitely).
    async fn block_inner(
        &self,
        keys: &[Vec<u8>],
        kind: WaitKind,
        timeout: Option<Duration>,
    ) -> Option<BlockResult> {
        self.register(keys, kind).wait(timeout).await
    }

    /// Removes `waiter` from every queue it appears in. Returns `true` if it
    /// was still registered everywhere (a clean timeout); `false` if a claim
    /// had already removed it.
    fn remove_waiter(&self, waiter: &Arc<Waiter>) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let mut removed = false;
        for key in &waiter.keys {
            if let Some(queue) = inner.waiters.get_mut(key) {
                let before = queue.len();
                queue.retain(|w| w.id != waiter.id);
                if queue.len() != before {
                    removed = true;
                }
                if queue.is_empty() {
                    inner.waiters.remove(key);
                }
            }
        }
        removed
    }
}

/// A waiter's place in the registry's queues. Dropping it (the client
/// disconnected, or the caller found data without needing to wait) removes
/// the registration, so a later write never claims a waiter nobody can reply
/// to.
pub struct Registration<'a> {
    registry: &'a WatchRegistry,
    waiter: Arc<Waiter>,
    rx: oneshot::Receiver<BlockResult>,
}

impl Registration<'_> {
    /// Blocks until a writer claims the waiter and delivers a result, or
    /// `timeout` elapses (`None` = wait indefinitely).
    ///
    /// Returns `None` on a clean timeout. If a writer claimed this waiter
    /// concurrently, the registration is gone, so the channel is drained
    /// instead — discarding a real result that was already removed from the
    /// sorted set would lose data.
    pub async fn wait(mut self, timeout: Option<Duration>) -> Option<BlockResult> {
        let waiter = self.waiter.clone();
        match timeout {
            Some(duration) => match tokio::time::timeout(duration, &mut self.rx).await {
                Ok(result) => result.ok(),
                Err(_elapsed) => {
                    if self.registry.remove_waiter(&waiter) {
                        // Cleanly removed ourselves: a genuine timeout.
                        None
                    } else {
                        // Lost the race: a writer claimed us and is about to
                        // send (or already sent) into the channel.
                        (&mut self.rx).await.ok()
                    }
                }
            },
            None => (&mut self.rx).await.ok(),
        }
    }
}

/// What woke a pop waiter in [`Registration::wait_pop`].
#[derive(Debug, PartialEq)]
pub enum PopWait {
    /// A writer claimed the waiter and popped this member for it.
    Served(PopResult),
    /// Read the keys again: the waiter is still registered.
    Retry,
    /// The deadline passed with the waiter still registered; it no longer is.
    TimedOut,
    /// The waiter was claimed but will never be served.
    Closed,
}

impl Registration<'_> {
    /// Removes the waiter from its queues. Returns `false` if a writer had
    /// already claimed it: that writer has popped a member for it, which
    /// [`Self::wait_pop`] delivers (or, if the writer fails, it puts the
    /// waiter back and asks it to retry).
    pub fn withdraw(&self) -> bool {
        self.registry.remove_waiter(&self.waiter)
    }

    /// Waits until a writer serves this pop waiter, it is asked to read its
    /// keys again, or `deadline` passes (`None` = wait indefinitely).
    ///
    /// At the deadline a claimed waiter is not abandoned: the member popped
    /// for it has already left the sorted set, so it waits for that member
    /// (or for the claim to be released) instead.
    pub async fn wait_pop(&mut self, deadline: Option<Instant>) -> PopWait {
        let waiter = self.waiter.clone();
        let signal = async {
            tokio::select! {
                biased;
                result = &mut self.rx => Self::pop_wait(result),
                () = waiter.retry.notified() => PopWait::Retry,
            }
        };
        let Some(deadline) = deadline else {
            return signal.await;
        };
        if let Ok(woken) = tokio::time::timeout_at(deadline, signal).await {
            return woken;
        }
        loop {
            if self.registry.remove_waiter(&waiter) {
                return PopWait::TimedOut;
            }
            // Claimed: the claimer either delivers or releases us, which
            // puts us back in the queues so the next pass can remove us.
            tokio::select! {
                biased;
                result = &mut self.rx => return Self::pop_wait(result),
                () = waiter.retry.notified() => {}
            }
        }
    }

    fn pop_wait(result: Result<BlockResult, oneshot::error::RecvError>) -> PopWait {
        match result {
            Ok(BlockResult::Pop(p)) => PopWait::Served(p),
            Ok(BlockResult::Stream(_)) | Err(_) => PopWait::Closed,
        }
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.registry.remove_waiter(&self.waiter);
    }
}

impl Default for WatchRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn key() -> Vec<u8> {
        b"0:key".to_vec()
    }

    fn result(member: &[u8]) -> PopResult {
        PopResult {
            key: key(),
            member: member.to_vec(),
            score: 1.0,
        }
    }

    #[tokio::test]
    async fn try_claim_with_no_waiter_returns_none() {
        let registry = WatchRegistry::new();
        assert!(registry.try_claim(&key()).is_none());
    }

    #[tokio::test]
    async fn block_times_out_cleanly() {
        let registry = WatchRegistry::new();
        let result = registry
            .block(&[key()], true, Some(Duration::from_millis(20)))
            .await;
        assert!(result.is_none());
        // The waiter must have been deregistered.
        assert!(registry.try_claim(&key()).is_none());
    }

    #[tokio::test]
    async fn dropping_blocked_future_deregisters_waiter() {
        let registry = WatchRegistry::new();
        let keys = [key()];
        let blocked = registry.block(&keys, true, None);
        // Poll once so the waiter registers, then drop the future mid-wait.
        assert!(tokio::time::timeout(Duration::from_millis(20), blocked)
            .await
            .is_err());
        assert!(registry.try_claim(&key()).is_none());
    }

    #[tokio::test]
    async fn a_stream_notification_wakes_every_stream_waiter_registered_at_wake_time() {
        let registry = Arc::new(WatchRegistry::new());
        // The writer's DbOp ran (no waiters yet) ...
        let notification = registry.stream_notification(&key());
        // ... readers register and read before the writer commits ...
        let first = registry.register_stream(&[key()]);
        let second = registry.register_stream(&[key()]);
        // ... then the commit happens and the notification is delivered.
        notification.wake();
        for r in [first, second] {
            let woken = tokio::time::timeout(Duration::from_secs(1), r.wait(None))
                .await
                .expect("wake must not be lost");
            assert!(woken.is_some());
        }
        assert!(registry.try_claim(&key()).is_none());
    }

    #[tokio::test]
    async fn a_write_between_registering_and_waiting_is_not_missed() {
        let registry = WatchRegistry::new();
        let registration = registry.register_stream(&[key()]);

        // The writer commits after the reader's read but before it waits.
        let mut claim = registry.try_claim(&key()).expect("registered waiter");
        claim.set_result(BlockResult::Stream(StreamResult { public_key: key() }));
        claim.wake();

        let woken = tokio::time::timeout(Duration::from_secs(1), registration.wait(None))
            .await
            .expect("wake must not be lost");
        assert!(woken.is_some());
    }

    #[tokio::test]
    async fn dropping_a_registration_removes_it() {
        let registry = WatchRegistry::new();
        drop(registry.register_stream(&[key()]));
        assert!(registry.try_claim(&key()).is_none());
    }

    #[tokio::test]
    async fn block_stream_wakes_blocked_reader() {
        let registry = Arc::new(WatchRegistry::new());
        let r = registry.clone();
        let keys = vec![key()];
        let handle = tokio::spawn(async move { r.block_stream(&keys, None).await });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut claim = registry.try_claim(&key()).expect("waiter registered");
        assert!(claim.is_stream());
        claim.set_result(BlockResult::Stream(StreamResult { public_key: key() }));
        claim.wake();

        let delivered = handle.await.unwrap().expect("blocked client woke");
        match delivered {
            BlockResult::Stream(s) => assert_eq!(s.public_key, key()),
            other => panic!("expected stream result, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn claim_wakes_blocked_client() {
        let registry = Arc::new(WatchRegistry::new());
        let r = registry.clone();
        let keys = vec![key()];
        let handle = tokio::spawn(async move { r.block(&keys, true, None).await });
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut claim = registry.try_claim(&key()).expect("waiter registered");
        assert!(claim.want_min());
        claim.set_result(BlockResult::Pop(result(b"m")));
        claim.wake();

        let delivered = handle.await.unwrap().expect("blocked client woke");
        assert_eq!(delivered.member, b"m");
    }

    #[tokio::test]
    async fn release_front_preserves_waiting_order() {
        let registry: Arc<WatchRegistry> = Arc::new(WatchRegistry::new());
        let a_keys = vec![key()];
        let b_keys = a_keys.clone();
        let ra = registry.clone();
        let rb = registry.clone();
        let ha = tokio::spawn(async move { ra.block(&a_keys, true, None).await });
        tokio::time::sleep(Duration::from_millis(5)).await;
        let hb = tokio::spawn(async move { rb.block(&b_keys, false, None).await });
        tokio::time::sleep(Duration::from_millis(5)).await;

        // A registered first and must be claimed first.
        let claim = registry.try_claim(&key()).expect("waiter A");
        assert!(claim.want_min());
        // Release it back to the front: it must stay the longest-waiting
        // client, ahead of B, even though it was already claimed once.
        registry.release_front(&claim);
        drop(claim);

        let mut again = registry.try_claim(&key()).expect("waiter A again");
        assert!(again.want_min());
        again.set_result(BlockResult::Pop(result(b"a")));
        again.wake();
        let a_result = ha.await.unwrap().expect("A delivered");
        assert_eq!(a_result.member, b"a");

        let mut bclaim = registry.try_claim(&key()).expect("waiter B");
        assert!(!bclaim.want_min());
        bclaim.set_result(BlockResult::Pop(result(b"b")));
        bclaim.wake();
        let b_result = hb.await.unwrap().expect("B delivered");
        assert_eq!(b_result.member, b"b");
    }

    #[tokio::test]
    async fn a_pop_notification_asks_registered_waiters_to_read_again() {
        let registry = Arc::new(WatchRegistry::new());
        // The writer's DbOp ran (no waiters yet) ...
        let notification = registry.pop_notification(&key());
        // ... a reader registers and reads before the writer commits ...
        let mut registration = registry.register_pop(&[key()], true);
        // ... then the commit happens and the notification is delivered.
        notification.wake();
        let woken = tokio::time::timeout(Duration::from_secs(1), registration.wait_pop(None))
            .await
            .expect("notification must not be lost");
        assert_eq!(woken, PopWait::Retry);
        // The waiter keeps its place: a later writer can still claim it.
        assert!(registry.try_claim(&key()).is_some());
    }

    #[tokio::test]
    async fn a_claimed_pop_waiter_cannot_withdraw() {
        let registry = WatchRegistry::new();
        let registration = registry.register_pop(&[key()], true);
        let claim = registry.try_claim(&key()).expect("registered waiter");
        // The claimer is popping for it, so it must not commit its own pop.
        assert!(!registration.withdraw());
        // Released, the waiter is back and is asked to read again.
        registry.release_front(&claim);
        assert!(registration.withdraw());
    }

    #[tokio::test]
    async fn a_pop_waiter_claimed_at_its_deadline_waits_for_its_member() {
        let registry = WatchRegistry::new();
        let mut registration = registry.register_pop(&[key()], true);
        let mut claim = registry.try_claim(&key()).expect("registered waiter");
        let deadline = Instant::now() + Duration::from_millis(20);
        let wait = registration.wait_pop(Some(deadline));
        let deliver = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            claim.set_result(BlockResult::Pop(result(b"m")));
            claim.wake();
        };
        let (woken, ()) = tokio::join!(wait, deliver);
        assert_eq!(woken, PopWait::Served(result(b"m")));
    }

    #[tokio::test]
    async fn timeout_after_claim_drains_channel() {
        let registry: Arc<WatchRegistry> = Arc::new(WatchRegistry::new());
        let r = registry.clone();
        let keys = vec![key()];
        let handle =
            tokio::spawn(
                async move { r.block(&keys, true, Some(Duration::from_millis(30))).await },
            );
        tokio::time::sleep(Duration::from_millis(5)).await;

        // Claim removes the waiter from the registry before its timeout fires.
        let mut claim = registry.try_claim(&key()).expect("waiter registered");
        tokio::time::sleep(Duration::from_millis(50)).await;

        // The block's timeout fired and it must be draining the channel, so a
        // result sent now still gets through rather than being discarded.
        claim.set_result(BlockResult::Pop(result(b"m")));
        claim.wake();

        let delivered = handle.await.unwrap().expect("result not discarded");
        assert_eq!(delivered.member, b"m");
    }
}
