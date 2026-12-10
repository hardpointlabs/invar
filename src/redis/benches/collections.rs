//! Microbenchmarks for list, set and sorted-set commands (RFC 0005).
//!
//! Every scenario is written in Redis commands, run through the same path a
//! client connection uses ([`enqueue_command`]), so the scenarios do not
//! depend on how values are laid out in the KV store. The same scenarios run
//! before and after a layout change, and their results can be compared.
//!
//! Each scenario reports two kinds of figures for its measured commands:
//!
//! * **KV operation counts**, taken by a counting wrapper around the store:
//!   transactions, point reads, iterators opened, entries the iterators
//!   returned, writes, bytes written and deletes. They do not depend on the
//!   machine or on timing, so they can be compared with a checked-in baseline.
//! * **Wall-clock time** (median and p90). Useful on a quiet machine, and
//!   only a rough guide on a shared machine.
//!
//! # Running
//!
//! ```text
//! cargo bench -p redis --bench collections                   # every scenario, both backends
//! cargo bench -p redis --bench collections -- lrem           # only scenarios whose name contains "lrem"
//! cargo bench -p redis --bench collections -- --backend fjall --sizes 1000,100000
//! cargo bench -p redis --bench collections -- --counts-only \
//!     --check src/redis/benches/baseline.json                # compare with the baseline
//! cargo bench -p redis --bench collections -- --counts-only \
//!     --save-baseline src/redis/benches/baseline.json        # after an intended change
//! ```
//!
//! Options: `--backend memory|fjall|all` (default `all`; `--counts-only`
//! defaults to `memory`), `--sizes a,b,...` (default `1000,20000`),
//! `--iters N` (default 15), `--warmup N` (default 2), `--max-secs S` (time
//! budget per case, default 5), `--counts-only` (3 iterations, no timing
//! columns), `--check PATH`, `--tolerance F` (default 0.10),
//! `--save-baseline PATH`, `--json PATH`, `--markdown PATH`. A bare argument
//! filters scenarios by name. Relative paths are taken from the workspace
//! root, wherever cargo runs the bench from.
//!
//! `cargo test --benches` runs every scenario once at a small size, checking
//! replies only: a quick way to see that no scenario is broken.
//!
//! # Baseline
//!
//! `--check` fails when a count exceeds the baseline by more than the
//! tolerance (plus 2, so tiny counts can move by one or two), or when a
//! scenario in the baseline no longer runs. Counts below the baseline are
//! reported as improvements; save a new baseline in the same change.
//! Scenarios that are not in the baseline yet are reported as new. A
//! scenario whose command the server does not know yet (`ERR unknown
//! command`) is reported as unsupported and skipped, so scenarios for
//! planned commands can be written before the commands are.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use kv::kv::{
    AckLevel, Entry, Error as KvError, Item, KeyValueIterator, Tx, TxIsolation, WriteHandle,
};
use redis::commands::enqueue_command;
use redis::{downgrade_to_resp2, RedisStore, RespValue, Session, WatchRegistry};
use serde_json::{json, Value};

// --- Counting store ---

/// The KV operation counters, in report order.
const METRICS: [&str; 7] = [
    "txs",
    "gets",
    "iters",
    "scanned",
    "puts",
    "put_bytes",
    "deletes",
];
const TXS: usize = 0;
const GETS: usize = 1;
const ITERS: usize = 2;
const SCANNED: usize = 3;
const PUTS: usize = 4;
const PUT_BYTES: usize = 5;
const DELETES: usize = 6;

type Counts = [u64; METRICS.len()];

#[derive(Default)]
struct Counters([AtomicU64; METRICS.len()]);

impl Counters {
    fn add(&self, metric: usize, by: u64) {
        self.0[metric].fetch_add(by, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Counts {
        std::array::from_fn(|i| self.0[i].load(Ordering::Relaxed))
    }
}

/// A store that counts what the transactions it opens do.
struct CountingStore {
    inner: Arc<dyn RedisStore>,
    counters: Arc<Counters>,
}

#[async_trait]
impl RedisStore for CountingStore {
    async fn begin(&self, mutating: bool, isolation: TxIsolation) -> Result<Box<dyn Tx>, KvError> {
        self.counters.add(TXS, 1);
        let inner = self.inner.begin(mutating, isolation).await?;
        Ok(Box::new(CountingTx {
            inner,
            counters: self.counters.clone(),
        }))
    }
    async fn close(&self) -> Result<(), KvError> {
        self.inner.close().await
    }
    async fn sync(&self) -> Result<(), KvError> {
        self.inner.sync().await
    }
    async fn destroy(&self) -> Result<(), KvError> {
        self.inner.destroy().await
    }
    async fn drop_prefix(&self, prefix: &[u8]) -> Result<(), KvError> {
        self.inner.drop_prefix(prefix).await
    }
    async fn await_until(&self, handle: WriteHandle, duration: Duration) -> Result<bool, KvError> {
        self.inner.await_until(handle, duration).await
    }
    fn set_ack_level(&self, level: AckLevel) {
        self.inner.set_ack_level(level)
    }
    fn ack_level(&self) -> AckLevel {
        self.inner.ack_level()
    }
}

struct CountingTx {
    inner: Box<dyn Tx>,
    counters: Arc<Counters>,
}

#[async_trait]
impl Tx for CountingTx {
    async fn get(&self, key: &[u8]) -> Result<Item, KvError> {
        self.counters.add(GETS, 1);
        self.inner.get(key).await
    }
    fn set(&self, entry: Entry) -> Result<(), KvError> {
        self.counters.add(PUTS, 1);
        self.counters
            .add(PUT_BYTES, (entry.key().len() + entry.value().len()) as u64);
        self.inner.set(entry)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.counters.add(DELETES, 1);
        self.inner.delete(key)
    }
    async fn new_range_iterator(
        &self,
        start: std::ops::Bound<&[u8]>,
        end: std::ops::Bound<&[u8]>,
    ) -> Result<Box<dyn KeyValueIterator>, KvError> {
        self.counters.add(ITERS, 1);
        let inner = self.inner.new_range_iterator(start, end).await?;
        Ok(Box::new(CountingIter {
            inner,
            counters: self.counters.clone(),
        }))
    }
    async fn new_prefix_iterator(
        &self,
        prefix: &[u8],
    ) -> Result<Box<dyn KeyValueIterator>, KvError> {
        self.counters.add(ITERS, 1);
        let inner = self.inner.new_prefix_iterator(prefix).await?;
        Ok(Box::new(CountingIter {
            inner,
            counters: self.counters.clone(),
        }))
    }
    async fn commit(self: Box<Self>) -> Result<Option<WriteHandle>, KvError> {
        self.inner.commit().await
    }
    fn discard(self: Box<Self>) {
        self.inner.discard()
    }
}

struct CountingIter {
    inner: Box<dyn KeyValueIterator>,
    counters: Arc<Counters>,
}

#[async_trait]
impl KeyValueIterator for CountingIter {
    async fn next(&mut self) -> bool {
        let more = self.inner.next().await;
        if more {
            self.counters.add(SCANNED, 1);
        }
        more
    }
    fn item(&self) -> Option<&Item> {
        self.inner.item()
    }
    fn err(&self) -> Option<&KvError> {
        self.inner.err()
    }
    async fn close(&mut self) -> Result<(), KvError> {
        self.inner.close().await
    }
}

// --- Backends ---

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    /// SlateDB over an in-memory object store (`--backend memory`).
    Memory,
    /// Fjall in a temporary directory.
    Fjall,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Backend::Memory => "memory",
            Backend::Fjall => "fjall",
        }
    }
}

/// A fresh store with a session on it.
struct Env {
    inner: Arc<dyn RedisStore>,
    counters: Arc<Counters>,
    session: Session,
}

impl Env {
    async fn open(backend: Backend) -> Result<Env, String> {
        let inner: Arc<dyn RedisStore> = match backend {
            Backend::Memory => Arc::new(
                kv::slate::SlateDb::in_memory()
                    .await
                    .map_err(|e| format!("open slatedb: {e}"))?,
            ),
            Backend::Fjall => {
                let dir = tempfile::tempdir()
                    .map_err(|e| format!("tempdir: {e}"))?
                    .keep();
                // A temporary Fjall store removes its directory when dropped.
                Arc::new(
                    kv::fjall::FjallDb::temporary(&dir).map_err(|e| format!("open fjall: {e}"))?,
                )
            }
        };
        let counters = Arc::new(Counters::default());
        let store = Arc::new(CountingStore {
            inner: inner.clone(),
            counters: counters.clone(),
        });
        let session = Session::new(store, Arc::new(WatchRegistry::new()));
        Ok(Env {
            inner,
            counters,
            session,
        })
    }

    async fn run(&mut self, cmd: &Cmd) -> RespValue {
        let mut replies = enqueue_command(&mut self.session, cmd).await;
        let mut reply = match replies.len() {
            1 => replies.pop().expect("one reply"),
            n => RespValue::Error(Bytes::from(format!("bench: expected 1 reply, got {n}"))),
        };
        downgrade_to_resp2(&mut reply);
        reply
    }

    /// Runs an unmeasured command, which must not fail.
    async fn run_ok(&mut self, cmd: &Cmd) -> Result<(), String> {
        match self.run(cmd).await {
            RespValue::Error(e) => Err(format!(
                "{} failed: {}",
                show(cmd),
                String::from_utf8_lossy(&e)
            )),
            _ => Ok(()),
        }
    }

    async fn setup(&mut self, scenario: &Scenario, ctx: &Ctx) -> Result<(), String> {
        for cmd in (scenario.setup)(ctx.n) {
            self.run_ok(&cmd).await?;
        }
        Ok(())
    }

    async fn close(self) {
        let _ = self.inner.close().await;
    }
}

// --- Scenarios ---

type Cmd = Vec<Bytes>;

/// Facts about the case a scenario function is called for.
struct Ctx {
    /// The size of the collection under test.
    n: usize,
}

type SetupFn = fn(usize) -> Vec<Cmd>;
type CmdFn = fn(&Ctx) -> Cmd;
/// Called with the step number and the previous reply until it returns `None`.
type LoopFn = fn(&Ctx, usize, Option<&RespValue>) -> Option<Cmd>;
/// Unmeasured commands that put the data back, given the last measured reply.
type RestoreFn = fn(&Ctx, &RespValue) -> Vec<Cmd>;
type ExpectFn = fn(&Ctx, &RespValue) -> Result<(), String>;

enum Op {
    Single(CmdFn),
    Loop(LoopFn),
}

struct Scenario {
    name: &'static str,
    setup: SetupFn,
    op: Op,
    restore: Option<RestoreFn>,
    expect: Option<ExpectFn>,
    /// Sizes that replace `--sizes`, for scenarios too slow at large sizes.
    sizes: Option<&'static [usize]>,
    /// Rebuild the data before every iteration (for ops that consume it).
    fresh: bool,
}

fn one(name: &'static str, setup: SetupFn, op: CmdFn) -> Scenario {
    Scenario {
        name,
        setup,
        op: Op::Single(op),
        restore: None,
        expect: None,
        sizes: None,
        fresh: false,
    }
}

fn looped(name: &'static str, setup: SetupFn, op: LoopFn) -> Scenario {
    Scenario {
        op: Op::Loop(op),
        ..one(name, setup, |_| Vec::new())
    }
}

impl Scenario {
    fn restore(mut self, f: RestoreFn) -> Self {
        self.restore = Some(f);
        self
    }
    fn expect(mut self, f: ExpectFn) -> Self {
        self.expect = Some(f);
        self
    }
    fn sizes(mut self, sizes: &'static [usize]) -> Self {
        self.sizes = Some(sizes);
        self
    }
    fn fresh(mut self) -> Self {
        self.fresh = true;
        self
    }
}

macro_rules! cmd {
    ($($part:expr),+ $(,)?) => {
        vec![$(Bytes::from(($part).to_string())),+]
    };
}

/// The i-th element. Fixed width, so lexicographic order is numeric order.
fn el(i: usize) -> String {
    format!("job:{i:08}")
}

fn batched(prefix: &[&str], n: usize, item: impl Fn(usize) -> Vec<String>) -> Vec<Cmd> {
    (0..n)
        .step_by(1000)
        .map(|start| {
            let mut cmd: Cmd = prefix.iter().map(|p| Bytes::from(p.to_string())).collect();
            for i in start..(start + 1000).min(n) {
                cmd.extend(item(i).into_iter().map(Bytes::from));
            }
            cmd
        })
        .collect()
}

/// `l`: `el(0) .. el(n - 1)`, head to tail.
fn list_of(n: usize) -> Vec<Cmd> {
    batched(&["RPUSH", "l"], n, |i| vec![el(i)])
}

/// `s`: `el(0) .. el(n - 1)`. `s2`: `el(5)` only.
fn sets_of(n: usize) -> Vec<Cmd> {
    let mut cmds = batched(&["SADD", "s"], n, |i| vec![el(i)]);
    cmds.push(cmd!("SADD", "s2", el(5)));
    cmds
}

/// `z`: `el(i)` with score `i`. `z2`: `el(5)` with score 5.
fn zsets_of(n: usize) -> Vec<Cmd> {
    let mut cmds = batched(&["ZADD", "z"], n, |i| vec![i.to_string(), el(i)]);
    cmds.push(cmd!("ZADD", "z2", 5, el(5)));
    cmds
}

/// `zl`: `el(0) .. el(n - 1)`, all with score 0, for lex ranges.
fn lex_zset_of(n: usize) -> Vec<Cmd> {
    batched(&["ZADD", "zl"], n, |i| vec!["0".to_string(), el(i)])
}

// Reply checks.

fn want_int(v: &RespValue, want: i64) -> Result<(), String> {
    match v {
        RespValue::Integer(n) if *n == want => Ok(()),
        other => Err(format!("expected {want}, got {other:?}")),
    }
}

fn want_bulk(v: &RespValue, want: &str) -> Result<(), String> {
    match v {
        RespValue::BulkString(Some(b)) if b.as_ref() == want.as_bytes() => Ok(()),
        other => Err(format!("expected \"{want}\", got {other:?}")),
    }
}

fn want_some_bulk(v: &RespValue) -> Result<(), String> {
    match v {
        RespValue::BulkString(Some(_)) => Ok(()),
        other => Err(format!("expected a bulk string, got {other:?}")),
    }
}

fn want_ok(v: &RespValue) -> Result<(), String> {
    match v {
        RespValue::SimpleString(s) if s.as_ref() == b"OK" => Ok(()),
        other => Err(format!("expected OK, got {other:?}")),
    }
}

fn array(v: &RespValue) -> Result<&[RespValue], String> {
    match v {
        RespValue::Array(Some(items)) => Ok(items),
        other => Err(format!("expected an array, got {other:?}")),
    }
}

fn want_len(v: &RespValue, want: usize) -> Result<(), String> {
    let len = array(v)?.len();
    if len == want {
        Ok(())
    } else {
        Err(format!("expected {want} elements, got {len}"))
    }
}

fn want_items(v: &RespValue, want: &[String]) -> Result<(), String> {
    let got: Vec<String> = array(v)?
        .iter()
        .map(|item| match item {
            RespValue::BulkString(Some(b)) => String::from_utf8_lossy(b).into_owned(),
            other => format!("{other:?}"),
        })
        .collect();
    if got == want {
        Ok(())
    } else {
        Err(format!("expected {want:?}, got {got:?}"))
    }
}

fn bulk_text(v: &RespValue) -> String {
    match v {
        RespValue::BulkString(Some(b)) => String::from_utf8_lossy(b).into_owned(),
        other => format!("{other:?}"),
    }
}

/// The next cursor of a `*SCAN` reply, or `None` once the scan is done.
fn next_cursor(v: &RespValue) -> Option<String> {
    let items = array(v).ok()?;
    let cursor = bulk_text(items.first()?);
    (cursor != "0").then_some(cursor)
}

fn scenarios() -> Vec<Scenario> {
    vec![
        // --- Lists: ends ---
        one("list/lpush", list_of, |_| cmd!("LPUSH", "l", "new"))
            .expect(|c, v| want_int(v, c.n as i64 + 1))
            .restore(|_, _| vec![cmd!("LPOP", "l")]),
        one("list/rpush", list_of, |_| cmd!("RPUSH", "l", "new"))
            .expect(|c, v| want_int(v, c.n as i64 + 1))
            .restore(|_, _| vec![cmd!("RPOP", "l")]),
        one("list/lpop", list_of, |_| cmd!("LPOP", "l"))
            .expect(|_, v| want_bulk(v, &el(0)))
            .restore(|_, _| vec![cmd!("LPUSH", "l", el(0))]),
        one("list/rpop", list_of, |_| cmd!("RPOP", "l"))
            .expect(|c, v| want_bulk(v, &el(c.n - 1)))
            .restore(|c, _| vec![cmd!("RPUSH", "l", el(c.n - 1))]),
        one("list/rpoplpush-rotate", list_of, |_| {
            cmd!("RPOPLPUSH", "l", "l")
        })
        .expect(|_, v| want_some_bulk(v)),
        one("list/lmove-rotate", list_of, |_| {
            cmd!("LMOVE", "l", "l", "RIGHT", "LEFT")
        })
        .expect(|_, v| want_some_bulk(v)),
        one("list/llen", list_of, |_| cmd!("LLEN", "l")).expect(|c, v| want_int(v, c.n as i64)),
        // --- Lists: by index ---
        one("list/lindex-mid", list_of, |c| cmd!("LINDEX", "l", c.n / 2))
            .expect(|c, v| want_bulk(v, &el(c.n / 2))),
        one("list/lset-mid", list_of, |c| {
            cmd!("LSET", "l", c.n / 2, el(c.n / 2))
        })
        .expect(|_, v| want_ok(v)),
        one("list/lrange-head-10", list_of, |_| {
            cmd!("LRANGE", "l", 0, 9)
        })
        .expect(|_, v| want_len(v, 10)),
        one("list/lrange-mid-10", list_of, |c| {
            cmd!("LRANGE", "l", c.n / 2, c.n / 2 + 9)
        })
        .expect(|_, v| want_len(v, 10)),
        one("list/lrange-tail-10", list_of, |_| {
            cmd!("LRANGE", "l", -10, -1)
        })
        .expect(|_, v| want_len(v, 10)),
        one("list/ltrim-noop", list_of, |_| cmd!("LTRIM", "l", 0, -1)).expect(|_, v| want_ok(v)),
        one("list/ltrim-drop-head", list_of, |_| {
            cmd!("LTRIM", "l", 1, -1)
        })
        .expect(|_, v| want_ok(v))
        .restore(|_, _| vec![cmd!("LPUSH", "l", el(0))]),
        // --- Lists: by value ---
        one("list/lpos-last", list_of, |c| {
            cmd!("LPOS", "l", el(c.n - 1))
        })
        .expect(|c, v| want_int(v, c.n as i64 - 1)),
        one("list/lrem-miss-neg1", list_of, |_| {
            cmd!("LREM", "l", -1, "missing")
        })
        .expect(|_, v| want_int(v, 0)),
        one("list/lrem-miss-all", list_of, |_| {
            cmd!("LREM", "l", 0, "missing")
        })
        .expect(|_, v| want_int(v, 0)),
        // Found 3 nodes in from the tail, where `LREM -1` starts.
        one("list/lrem-neg1-near", list_of, |c| {
            cmd!("LREM", "l", -1, el(c.n - 3))
        })
        .expect(|_, v| want_int(v, 1))
        .restore(|c, _| vec![cmd!("LINSERT", "l", "AFTER", el(c.n - 4), el(c.n - 3))]),
        // Found 3 nodes from the head, the far end for `LREM -1`.
        one("list/lrem-neg1-far", list_of, |_| {
            cmd!("LREM", "l", -1, el(2))
        })
        .expect(|_, v| want_int(v, 1))
        .restore(|_, _| vec![cmd!("LINSERT", "l", "BEFORE", el(3), el(2))]),
        one("list/lrem-all-mid", list_of, |c| {
            cmd!("LREM", "l", 0, el(c.n / 2))
        })
        .expect(|_, v| want_int(v, 1))
        .restore(|c, _| vec![cmd!("LINSERT", "l", "AFTER", el(c.n / 2 - 1), el(c.n / 2))]),
        one("list/linsert-mid", list_of, |c| {
            cmd!("LINSERT", "l", "BEFORE", el(c.n / 2), "new")
        })
        .expect(|c, v| want_int(v, c.n as i64 + 1))
        .restore(|_, _| vec![cmd!("LREM", "l", 1, "new")]),
        // Issue #153: drain a list by removing the head element, scanning
        // from the tail, one command at a time.
        looped("list/lrem-drain-from-tail", list_of, |c, step, _| {
            (step < c.n).then(|| cmd!("LREM", "l", -1, el(step)))
        })
        .expect(|_, v| want_int(v, 1))
        .sizes(&[1000])
        .fresh(),
        one("list/del", list_of, |_| cmd!("DEL", "l"))
            .expect(|_, v| want_int(v, 1))
            .fresh(),
        // --- Sets ---
        one("set/sadd-new", sets_of, |_| cmd!("SADD", "s", "new"))
            .expect(|_, v| want_int(v, 1))
            .restore(|_, _| vec![cmd!("SREM", "s", "new")]),
        one("set/srem", sets_of, |c| cmd!("SREM", "s", el(c.n / 2)))
            .expect(|_, v| want_int(v, 1))
            .restore(|c, _| vec![cmd!("SADD", "s", el(c.n / 2))]),
        one("set/sismember", sets_of, |c| {
            cmd!("SISMEMBER", "s", el(c.n / 2))
        })
        .expect(|_, v| want_int(v, 1)),
        one("set/smismember", sets_of, |c| {
            cmd!("SMISMEMBER", "s", el(1), el(c.n / 2), "missing")
        })
        .expect(|_, v| want_len(v, 3)),
        one("set/scard", sets_of, |_| cmd!("SCARD", "s")).expect(|c, v| want_int(v, c.n as i64)),
        one("set/smembers", sets_of, |_| cmd!("SMEMBERS", "s")).expect(|c, v| want_len(v, c.n)),
        one("set/sscan-first-page", sets_of, |_| {
            cmd!("SSCAN", "s", 0, "COUNT", 10)
        })
        .expect(|_, v| want_len(v, 2)),
        looped("set/sscan-full-count-100", sets_of, |_, step, prev| {
            let cursor = match prev {
                None if step == 0 => "0".to_string(),
                Some(reply) => next_cursor(reply)?,
                None => return None,
            };
            Some(cmd!("SSCAN", "s", cursor, "COUNT", 100))
        })
        .expect(|_, v| want_len(v, 2))
        // Quadratic today (every page reads the whole set): 4M entries at 20k.
        .sizes(&[1000, 5000]),
        one("set/srandmember", sets_of, |_| cmd!("SRANDMEMBER", "s"))
            .expect(|_, v| want_some_bulk(v)),
        one("set/spop", sets_of, |_| cmd!("SPOP", "s"))
            .expect(|_, v| want_some_bulk(v))
            .restore(|_, popped| vec![cmd!("SADD", "s", bulk_text(popped))]),
        one("set/sinter-small-large", sets_of, |_| {
            cmd!("SINTER", "s2", "s")
        })
        .expect(|_, v| want_items(v, &[el(5)])),
        one("set/sintercard-small-large", sets_of, |_| {
            cmd!("SINTERCARD", 2, "s2", "s")
        })
        .expect(|_, v| want_int(v, 1)),
        one("set/sintercard-limit-10", sets_of, |_| {
            cmd!("SINTERCARD", 2, "s", "s", "LIMIT", 10)
        })
        .expect(|_, v| want_int(v, 10)),
        one("set/sdiff-small-large", sets_of, |_| {
            cmd!("SDIFF", "s2", "s")
        })
        .expect(|_, v| want_len(v, 0)),
        // --- Sorted sets: single members ---
        one("zset/zadd-new", zsets_of, |_| cmd!("ZADD", "z", -1, "new"))
            .expect(|_, v| want_int(v, 1))
            .restore(|_, _| vec![cmd!("ZREM", "z", "new")]),
        one("zset/zadd-update", zsets_of, |c| {
            cmd!("ZADD", "z", c.n + 5, el(c.n / 2))
        })
        .expect(|_, v| want_int(v, 0))
        .restore(|c, _| vec![cmd!("ZADD", "z", c.n / 2, el(c.n / 2))]),
        one("zset/zrem", zsets_of, |c| cmd!("ZREM", "z", el(c.n / 2)))
            .expect(|_, v| want_int(v, 1))
            .restore(|c, _| vec![cmd!("ZADD", "z", c.n / 2, el(c.n / 2))]),
        one("zset/zscore", zsets_of, |c| {
            cmd!("ZSCORE", "z", el(c.n / 2))
        })
        .expect(|c, v| want_bulk(v, &(c.n / 2).to_string())),
        one("zset/zcard", zsets_of, |_| cmd!("ZCARD", "z")).expect(|c, v| want_int(v, c.n as i64)),
        // --- Sorted sets: ranges ---
        one("zset/zrange-first", zsets_of, |_| {
            cmd!("ZRANGE", "z", 0, 0, "WITHSCORES")
        })
        .expect(|_, v| want_items(v, &[el(0), "0".to_string()])),
        one("zset/zrevrange-first", zsets_of, |_| {
            cmd!("ZREVRANGE", "z", 0, 0)
        })
        .expect(|c, v| want_items(v, &[el(c.n - 1)])),
        one("zset/zrange-mid-10", zsets_of, |c| {
            cmd!("ZRANGE", "z", c.n / 2, c.n / 2 + 9)
        })
        .expect(|_, v| want_len(v, 10)),
        one("zset/zrangebyscore-limit-10", zsets_of, |_| {
            cmd!("ZRANGEBYSCORE", "z", "-inf", "+inf", "LIMIT", 0, 10)
        })
        .expect(|_, v| want_len(v, 10)),
        one("zset/zrangebyscore-mid-10", zsets_of, |c| {
            cmd!("ZRANGEBYSCORE", "z", c.n / 2, c.n / 2 + 9)
        })
        .expect(|_, v| want_len(v, 10)),
        one("zset/zrevrangebyscore-limit-10", zsets_of, |_| {
            cmd!("ZREVRANGEBYSCORE", "z", "+inf", "-inf", "LIMIT", 0, 10)
        })
        .expect(|_, v| want_len(v, 10)),
        one("zset/zrangebylex-mid-10", lex_zset_of, |c| {
            cmd!(
                "ZRANGEBYLEX",
                "zl",
                format!("[{}", el(c.n / 2)),
                "+",
                "LIMIT",
                0,
                10
            )
        })
        .expect(|_, v| want_len(v, 10)),
        one("zset/zcount-mid-10", zsets_of, |c| {
            cmd!("ZCOUNT", "z", c.n / 2, c.n / 2 + 9)
        })
        .expect(|_, v| want_int(v, 10)),
        one("zset/zrank-mid", zsets_of, |c| {
            cmd!("ZRANK", "z", el(c.n / 2))
        })
        .expect(|c, v| want_int(v, (c.n / 2) as i64)),
        // Redis replies with a bulk string; Invar currently replies with a
        // one-element array. Either is accepted: this measures cost only.
        one("zset/zrandmember", zsets_of, |_| cmd!("ZRANDMEMBER", "z")).expect(|_, v| {
            want_some_bulk(v)
                .or_else(|_| array(v).and_then(|a| want_some_bulk(a.first().unwrap_or(v))))
        }),
        // --- Sorted sets: removal ---
        one("zset/zpopmin", zsets_of, |_| cmd!("ZPOPMIN", "z"))
            .expect(|_, v| want_items(v, &[el(0), "0".to_string()]))
            .restore(|_, _| vec![cmd!("ZADD", "z", 0, el(0))]),
        one("zset/zpopmax", zsets_of, |_| cmd!("ZPOPMAX", "z"))
            .expect(|c, v| want_items(v, &[el(c.n - 1), (c.n - 1).to_string()]))
            .restore(|c, _| vec![cmd!("ZADD", "z", c.n - 1, el(c.n - 1))]),
        // BullMQ's `removeOnComplete`/`removeOnFail` with a count.
        one("zset/zremrangebyrank-noop", zsets_of, |c| {
            cmd!("ZREMRANGEBYRANK", "z", 0, -(c.n as i64 + 10))
        })
        .expect(|_, v| want_int(v, 0)),
        one("zset/zremrangebyrank-first", zsets_of, |_| {
            cmd!("ZREMRANGEBYRANK", "z", 0, 0)
        })
        .expect(|_, v| want_int(v, 1))
        .restore(|_, _| vec![cmd!("ZADD", "z", 0, el(0))]),
        one("zset/zremrangebyscore-first", zsets_of, |_| {
            cmd!("ZREMRANGEBYSCORE", "z", 0, 0)
        })
        .expect(|_, v| want_int(v, 1))
        .restore(|_, _| vec![cmd!("ZADD", "z", 0, el(0))]),
        // --- Sorted sets: several keys ---
        one("zset/zinter-small-large", zsets_of, |_| {
            cmd!("ZINTER", 2, "z2", "z")
        })
        .expect(|_, v| want_items(v, &[el(5)])),
        one("zset/zintercard-small-large", zsets_of, |_| {
            cmd!("ZINTERCARD", 2, "z2", "z")
        })
        .expect(|_, v| want_int(v, 1)),
    ]
}

// --- Running ---

enum Outcome {
    Measured {
        counts: Counts,
        median: Duration,
        p90: Duration,
        iters: usize,
    },
    Unsupported,
}

struct CaseResult {
    scenario: &'static str,
    n: usize,
    backend: Backend,
    outcome: Outcome,
}

impl CaseResult {
    fn key(&self) -> String {
        format!("{}@{}", self.scenario, self.n)
    }
}

struct Options {
    filters: Vec<String>,
    /// Only some scenarios or sizes run, so the baseline check skips the
    /// cases that did not run instead of failing on them.
    partial: bool,
    backends: Vec<Backend>,
    sizes: Vec<usize>,
    iters: usize,
    warmup: usize,
    max_time: Duration,
    counts_only: bool,
    check: Option<PathBuf>,
    tolerance: f64,
    save_baseline: Option<PathBuf>,
    json: Option<PathBuf>,
    markdown: Option<PathBuf>,
}

/// Runs the measured commands of one iteration. `None` when the server does
/// not know the command.
async fn measure_once(
    env: &mut Env,
    scenario: &Scenario,
    ctx: &Ctx,
) -> Result<Option<RespValue>, String> {
    let mut last: Option<RespValue> = None;
    let mut step = 0;
    loop {
        let cmd = match &scenario.op {
            Op::Single(f) if step == 0 => f(ctx),
            Op::Single(_) => break,
            Op::Loop(f) => match f(ctx, step, last.as_ref()) {
                Some(cmd) => cmd,
                None => break,
            },
        };
        let reply = env.run(&cmd).await;
        if let RespValue::Error(e) = &reply {
            if e.starts_with(b"ERR unknown command") {
                return Ok(None);
            }
            return Err(format!(
                "{} failed: {}",
                show(&cmd),
                String::from_utf8_lossy(e)
            ));
        }
        if let Some(expect) = scenario.expect {
            expect(ctx, &reply).map_err(|e| format!("{}: {e}", show(&cmd)))?;
        }
        last = Some(reply);
        step += 1;
    }
    last.map(Some)
        .ok_or_else(|| "the scenario ran no command".to_string())
}

async fn run_case(
    scenario: &Scenario,
    n: usize,
    backend: Backend,
    opts: &Options,
) -> Result<CaseResult, String> {
    let ctx = Ctx { n };
    let mut env = Env::open(backend).await?;
    env.setup(scenario, &ctx).await?;
    let mut counts: Vec<Counts> = Vec::new();
    let mut times: Vec<Duration> = Vec::new();
    let started = Instant::now();
    for i in 0..opts.warmup + opts.iters {
        if scenario.fresh && i > 0 {
            env.close().await;
            env = Env::open(backend).await?;
            env.setup(scenario, &ctx).await?;
        }
        let before = env.counters.snapshot();
        let t0 = Instant::now();
        let Some(last) = measure_once(&mut env, scenario, &ctx).await? else {
            env.close().await;
            return Ok(CaseResult {
                scenario: scenario.name,
                n,
                backend,
                outcome: Outcome::Unsupported,
            });
        };
        let elapsed = t0.elapsed();
        let after = env.counters.snapshot();
        if let Some(restore) = scenario.restore {
            for cmd in restore(&ctx, &last) {
                env.run_ok(&cmd).await?;
            }
        }
        if i >= opts.warmup {
            counts.push(std::array::from_fn(|m| after[m] - before[m]));
            times.push(elapsed);
            if times.len() >= 3 && started.elapsed() > opts.max_time {
                break;
            }
        }
    }
    env.close().await;
    times.sort();
    Ok(CaseResult {
        scenario: scenario.name,
        n,
        backend,
        outcome: Outcome::Measured {
            counts: std::array::from_fn(|m| {
                let mut v: Vec<u64> = counts.iter().map(|c| c[m]).collect();
                v.sort_unstable();
                v[v.len() / 2]
            }),
            median: times[times.len() / 2],
            p90: times[(times.len() * 9 / 10).min(times.len() - 1)],
            iters: times.len(),
        },
    })
}

/// `path`, taken from the workspace root when relative. Cargo runs benches
/// in the package directory, which is not where people write paths from.
fn resolve(path: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    root.canonicalize().unwrap_or(root).join(path)
}

fn show(cmd: &Cmd) -> String {
    let parts: Vec<String> = cmd
        .iter()
        .take(6)
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect();
    let more = if cmd.len() > 6 { " ..." } else { "" };
    format!("`{}{more}`", parts.join(" "))
}

fn ms(d: Duration) -> String {
    format!("{:.3}", d.as_secs_f64() * 1e3)
}

fn print_table(results: &[CaseResult], counts_only: bool) {
    let mut header = format!("{:<36} {:>7} {:<7}", "scenario", "n", "backend");
    for m in METRICS {
        header.push_str(&format!(" {m:>9}"));
    }
    if !counts_only {
        header.push_str(&format!(" {:>10} {:>10}", "median ms", "p90 ms"));
    }
    println!("{header}");
    for r in results {
        let mut line = format!("{:<36} {:>7} {:<7}", r.scenario, r.n, r.backend.name());
        match &r.outcome {
            Outcome::Unsupported => line.push_str("  (command not supported yet, skipped)"),
            Outcome::Measured {
                counts,
                median,
                p90,
                ..
            } => {
                for c in counts {
                    line.push_str(&format!(" {c:>9}"));
                }
                if !counts_only {
                    line.push_str(&format!(" {:>10} {:>10}", ms(*median), ms(*p90)));
                }
            }
        }
        println!("{line}");
    }
}

fn counts_json(counts: &Counts) -> Value {
    let map: serde_json::Map<String, Value> = METRICS
        .iter()
        .zip(counts)
        .map(|(m, c)| (m.to_string(), json!(c)))
        .collect();
    Value::Object(map)
}

fn results_json(results: &[CaseResult]) -> Value {
    let cases: Vec<Value> = results
        .iter()
        .map(|r| match &r.outcome {
            Outcome::Unsupported => json!({
                "scenario": r.scenario, "n": r.n, "backend": r.backend.name(), "supported": false,
            }),
            Outcome::Measured {
                counts,
                median,
                p90,
                iters,
            } => json!({
                "scenario": r.scenario, "n": r.n, "backend": r.backend.name(), "supported": true,
                "counts": counts_json(counts),
                "median_ms": median.as_secs_f64() * 1e3,
                "p90_ms": p90.as_secs_f64() * 1e3,
                "iters": iters,
            }),
        })
        .collect();
    json!({ "cases": cases })
}

/// The results the baseline is about: those of the baseline's backend.
fn baseline_backend<'a>(results: &'a [CaseResult], wanted: &str) -> Vec<&'a CaseResult> {
    results
        .iter()
        .filter(|r| r.backend.name() == wanted)
        .collect()
}

fn save_baseline(path: &Path, results: &[CaseResult], backend: Backend) -> Result<(), String> {
    let shown = path.display();
    let mut cases = BTreeMap::new();
    for r in baseline_backend(results, backend.name()) {
        if let Outcome::Measured { counts, .. } = &r.outcome {
            cases.insert(r.key(), counts_json(counts));
        }
    }
    let doc = json!({
        "about": "KV operation counts per scenario, from src/redis/benches/collections.rs. \
                  Regenerate with --counts-only --save-baseline after an intended change.",
        "backend": backend.name(),
        "cases": cases,
    });
    let text = serde_json::to_string_pretty(&doc).map_err(|e| e.to_string())?;
    std::fs::write(path, text + "\n").map_err(|e| format!("write {shown}: {e}"))
}

/// Compares the results with the baseline at `path`. Returns report lines
/// and whether the check passed.
fn check_baseline(
    path: &Path,
    results: &[CaseResult],
    tolerance: f64,
    partial: bool,
) -> Result<(Vec<String>, bool), String> {
    let shown = path.display();
    let text = std::fs::read_to_string(path).map_err(|e| format!("read {shown}: {e}"))?;
    let doc: Value = serde_json::from_str(&text).map_err(|e| format!("parse {shown}: {e}"))?;
    let backend = doc["backend"].as_str().unwrap_or("memory").to_string();
    let base = doc["cases"]
        .as_object()
        .ok_or_else(|| format!("{shown}: no \"cases\" object"))?;
    let ours = baseline_backend(results, &backend);
    if ours.is_empty() {
        return Err(format!(
            "the baseline holds {backend} counts; run with --backend {backend}"
        ));
    }
    let mut lines = Vec::new();
    let mut ok = true;
    let mut seen = std::collections::HashSet::new();
    for r in &ours {
        let key = r.key();
        seen.insert(key.clone());
        let counts = match (&r.outcome, base.get(&key)) {
            (Outcome::Unsupported, Some(_)) => {
                ok = false;
                lines.push(format!(
                    "FAIL {key}: in the baseline but no longer supported"
                ));
                continue;
            }
            (Outcome::Unsupported, None) => continue,
            (Outcome::Measured { .. }, None) => {
                lines.push(format!("new  {key}: not in the baseline"));
                continue;
            }
            (Outcome::Measured { counts, .. }, Some(_)) => counts,
        };
        let mut worse = Vec::new();
        let mut better = Vec::new();
        for (m, name) in METRICS.iter().enumerate() {
            let Some(was) = base[&key][*name].as_u64() else {
                continue;
            };
            let now = counts[m];
            let limit = (was as f64 * (1.0 + tolerance)).floor() as u64 + 2;
            let floor = (was as f64 * (1.0 - tolerance)).ceil() as u64;
            if now > limit {
                worse.push(format!("{name} {was} -> {now}"));
            } else if now + 2 < floor {
                better.push(format!("{name} {was} -> {now}"));
            }
        }
        if !worse.is_empty() {
            ok = false;
            lines.push(format!("FAIL {key}: {}", worse.join(", ")));
        }
        if !better.is_empty() {
            lines.push(format!(
                "better {key}: {} (update the baseline)",
                better.join(", ")
            ));
        }
    }
    if !partial {
        for key in base.keys() {
            if !seen.contains(key) {
                ok = false;
                lines.push(format!("FAIL {key}: in the baseline but did not run"));
            }
        }
    }
    Ok((lines, ok))
}

fn markdown(results: &[CaseResult], check: &[String], counts_only: bool) -> String {
    let mut out = String::from("## Collection microbenchmarks\n\n");
    if !check.is_empty() {
        out.push_str("### Baseline check\n\n");
        for line in check {
            out.push_str(&format!("- {line}\n"));
        }
        out.push('\n');
    }
    out.push_str("| scenario | n | backend |");
    for m in METRICS {
        out.push_str(&format!(" {m} |"));
    }
    if !counts_only {
        out.push_str(" median ms | p90 ms |");
    }
    out.push_str("\n|---|---|---|");
    for _ in METRICS {
        out.push_str("---|");
    }
    if !counts_only {
        out.push_str("---|---|");
    }
    out.push('\n');
    for r in results {
        out.push_str(&format!(
            "| {} | {} | {} |",
            r.scenario,
            r.n,
            r.backend.name()
        ));
        match &r.outcome {
            Outcome::Unsupported => {
                out.push_str(" not supported yet |\n");
                continue;
            }
            Outcome::Measured {
                counts,
                median,
                p90,
                ..
            } => {
                for c in counts {
                    out.push_str(&format!(" {c} |"));
                }
                if !counts_only {
                    out.push_str(&format!(" {} | {} |", ms(*median), ms(*p90)));
                }
            }
        }
        out.push('\n');
    }
    out
}

fn parse_args() -> Result<Options, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // `cargo bench` passes `--bench`; `cargo test --benches` does not, and
    // then this runs as a smoke test: every scenario once, at a small size.
    let bench = args.iter().any(|a| a == "--bench");
    let mut opts = Options {
        filters: Vec::new(),
        partial: false,
        backends: vec![Backend::Memory, Backend::Fjall],
        sizes: vec![1000, 20000],
        iters: 15,
        warmup: 2,
        max_time: Duration::from_secs(5),
        counts_only: false,
        check: None,
        tolerance: 0.10,
        save_baseline: None,
        json: None,
        markdown: None,
    };
    if !bench {
        opts.backends = vec![Backend::Memory];
        opts.sizes = vec![50];
        opts.iters = 1;
        opts.warmup = 0;
        opts.counts_only = true;
    }
    let mut backend_set = false;
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--bench" => {}
            "--backend" => {
                backend_set = true;
                opts.backends = match value("--backend")?.as_str() {
                    "memory" => vec![Backend::Memory],
                    "fjall" => vec![Backend::Fjall],
                    "all" => vec![Backend::Memory, Backend::Fjall],
                    other => return Err(format!("unknown backend {other}")),
                }
            }
            "--sizes" => {
                opts.partial = true;
                opts.sizes = value("--sizes")?
                    .split(',')
                    .map(|s| s.trim().parse().map_err(|_| format!("bad size {s}")))
                    .collect::<Result<_, _>>()?;
            }
            "--iters" => {
                opts.iters = value("--iters")?
                    .parse()
                    .map_err(|_| "bad --iters".to_string())?
            }
            "--warmup" => {
                opts.warmup = value("--warmup")?
                    .parse()
                    .map_err(|_| "bad --warmup".to_string())?
            }
            "--max-secs" => {
                opts.max_time = Duration::from_secs_f64(
                    value("--max-secs")?
                        .parse()
                        .map_err(|_| "bad --max-secs".to_string())?,
                )
            }
            "--tolerance" => {
                opts.tolerance = value("--tolerance")?
                    .parse()
                    .map_err(|_| "bad --tolerance".to_string())?
            }
            "--counts-only" => {
                opts.counts_only = true;
                opts.iters = 3;
                opts.warmup = 0;
                if !backend_set {
                    opts.backends = vec![Backend::Memory];
                }
            }
            "--check" => opts.check = Some(resolve(&value("--check")?)),
            "--save-baseline" => opts.save_baseline = Some(resolve(&value("--save-baseline")?)),
            "--json" => opts.json = Some(resolve(&value("--json")?)),
            "--markdown" => opts.markdown = Some(resolve(&value("--markdown")?)),
            flag if flag.starts_with("--") => return Err(format!("unknown option {flag}")),
            filter => {
                opts.partial = true;
                opts.filters.push(filter.to_string())
            }
        }
    }
    if opts.iters == 0 || opts.sizes.iter().any(|&n| n < 20) {
        return Err("--iters must be at least 1 and every size at least 20".into());
    }
    Ok(opts)
}

async fn run_all(opts: Options) -> Result<bool, String> {
    let scenarios: Vec<Scenario> = scenarios()
        .into_iter()
        .filter(|s| opts.filters.is_empty() || opts.filters.iter().any(|f| s.name.contains(f)))
        .collect();
    if scenarios.is_empty() {
        return Err("no scenario matches the filter".into());
    }
    let mut results = Vec::new();
    let mut broken = Vec::new();
    for scenario in &scenarios {
        // A scenario with fixed sizes runs at those, unless this is a smoke run.
        let sizes: Vec<usize> = match scenario.sizes {
            Some(fixed) if opts.sizes != [50] => fixed.to_vec(),
            _ => opts.sizes.clone(),
        };
        for &n in &sizes {
            for &backend in &opts.backends {
                match run_case(scenario, n, backend, &opts).await {
                    Ok(r) => results.push(r),
                    Err(e) => broken.push(format!(
                        "{} at n={n} on {}: {e}",
                        scenario.name,
                        backend.name()
                    )),
                }
            }
        }
    }
    print_table(&results, opts.counts_only);
    let mut ok = broken.is_empty();
    for b in &broken {
        eprintln!("BROKEN {b}");
    }
    let mut check_lines = broken
        .iter()
        .map(|b| format!("BROKEN {b}"))
        .collect::<Vec<_>>();
    if let Some(path) = &opts.check {
        let shown = path.display();
        let (lines, passed) = check_baseline(path, &results, opts.tolerance, opts.partial)?;
        println!();
        if lines.is_empty() {
            println!("baseline check: every count matches {shown}");
        }
        for line in &lines {
            println!("{line}");
        }
        ok &= passed;
        check_lines.extend(lines);
    }
    if let Some(path) = &opts.save_baseline {
        let shown = path.display();
        save_baseline(path, &results, opts.backends[0])?;
        println!("saved {} counts to {shown}", opts.backends[0].name());
    }
    if let Some(path) = &opts.json {
        let shown = path.display();
        let text =
            serde_json::to_string_pretty(&results_json(&results)).map_err(|e| e.to_string())?;
        std::fs::write(path, text + "\n").map_err(|e| format!("write {shown}: {e}"))?;
    }
    if let Some(path) = &opts.markdown {
        let shown = path.display();
        std::fs::write(path, markdown(&results, &check_lines, opts.counts_only))
            .map_err(|e| format!("write {shown}: {e}"))?;
    }
    Ok(ok)
}

fn main() {
    let opts = match parse_args() {
        Ok(opts) => opts,
        Err(e) => {
            eprintln!("collections bench: {e}");
            std::process::exit(2);
        }
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    match runtime.block_on(run_all(opts)) {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(e) => {
            eprintln!("collections bench: {e}");
            std::process::exit(2);
        }
    }
}
