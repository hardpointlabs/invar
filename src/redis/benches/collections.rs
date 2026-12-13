//! Microbenchmarks for list, set and sorted-set commands (RFC 0005).
//!
//! Every scenario is written in Redis commands, run through the same path a
//! client connection uses ([`enqueue_command`]), so the scenarios do not
//! depend on how values are laid out in the KV store. The same scenarios run
//! before and after a layout change, and their results can be compared.
//!
//! Each scenario reports two kinds of figures for its measured commands:
//!
//! * **KV operation counts**, from `ANALYZE` (RFC 0006): the keys read,
//!   iterators opened, keys scanned, keys written and deleted, bytes read and
//!   written, and transaction attempts. They do not depend on the machine or
//!   on timing. For a loop, they are the sum over its commands.
//! * **Wall-clock time** (median and p90). Useful on a quiet machine, and
//!   only a rough guide on a shared machine.
//!
//! # Running
//!
//! ```text
//! cargo bench -p redis --bench collections                   # every scenario, both backends
//! cargo bench -p redis --bench collections -- lrem           # only scenarios whose name contains "lrem"
//! cargo bench -p redis --bench collections -- --backend fjall --sizes 1000,100000
//! cargo bench -p redis --bench collections -- --counts-only  # counts only, quickly
//! ```
//!
//! Options: `--backend memory|fjall|all` (default `all`; `--counts-only`
//! defaults to `memory`), `--sizes a,b,...` (default `1000,20000`),
//! `--iters N` (default 15), `--warmup N` (default 2), `--max-secs S` (time
//! budget per case, default 5), `--counts-only` (3 iterations, no timing
//! columns), `--json PATH`, `--markdown PATH`. A bare argument filters
//! scenarios by name. Relative paths are taken from the workspace root,
//! wherever cargo runs the bench from.
//!
//! `cargo test --benches` runs every scenario once at a small size, checking
//! replies only: a quick way to see that no scenario is broken.
//!
//! A scenario whose command the server does not know yet (`ERR unknown
//! command`) is reported as unsupported and skipped, so scenarios for
//! planned commands can be written before the commands are.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use redis::commands::enqueue_command;
use redis::{downgrade_to_resp2, RedisStore, RespValue, Session, WatchRegistry};
use serde_json::{json, Value};

// --- Counts ---

/// The counts `ANALYZE` reports, in its order.
const METRICS: [&str; 8] = [
    "keys_read",
    "iterators",
    "keys_scanned",
    "keys_written",
    "keys_deleted",
    "bytes_read",
    "bytes_written",
    "attempts",
];

type Counts = [u64; METRICS.len()];

/// Splits an `ANALYZE` reply into the command's reply and its counts. A plain
/// error (the command was rejected or refused) comes back as `Err`.
fn split_analyze(reply: RespValue) -> Result<(RespValue, Counts), RespValue> {
    let RespValue::Array(Some(mut parts)) = reply else {
        return Err(reply);
    };
    let (Some(RespValue::Array(Some(flat))), Some(reply), None) =
        (parts.pop(), parts.pop(), parts.pop())
    else {
        return Err(RespValue::Error(Bytes::from_static(
            b"bench: ANALYZE did not reply [reply, stats]",
        )));
    };
    let mut counts = [0; METRICS.len()];
    for (i, name) in METRICS.iter().enumerate() {
        match (flat.get(2 * i), flat.get(2 * i + 1)) {
            (Some(RespValue::BulkString(Some(k))), Some(RespValue::Integer(v)))
                if k.as_ref() == name.as_bytes() =>
            {
                counts[i] = *v as u64;
            }
            _ => {
                return Err(RespValue::Error(Bytes::from(format!(
                    "bench: ANALYZE stats lack {name}"
                ))))
            }
        }
    }
    Ok((reply, counts))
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
    store: Arc<dyn RedisStore>,
    session: Session,
}

impl Env {
    async fn open(backend: Backend) -> Result<Env, String> {
        let store: Arc<dyn RedisStore> = match backend {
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
        let session = Session::new(store.clone(), Arc::new(WatchRegistry::new()));
        Ok(Env { store, session })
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
        let _ = self.store.close().await;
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

struct Options {
    filters: Vec<String>,
    backends: Vec<Backend>,
    sizes: Vec<usize>,
    iters: usize,
    warmup: usize,
    max_time: Duration,
    counts_only: bool,
    json: Option<PathBuf>,
    markdown: Option<PathBuf>,
}

/// Runs the measured commands of one iteration, each through `ANALYZE`.
/// Returns the last reply and the summed counts, or `None` when the server
/// does not know the command.
async fn measure_once(
    env: &mut Env,
    scenario: &Scenario,
    ctx: &Ctx,
) -> Result<Option<(RespValue, Counts)>, String> {
    let mut last: Option<RespValue> = None;
    let mut counts: Counts = [0; METRICS.len()];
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
        let mut analyzed = vec![Bytes::from_static(b"ANALYZE")];
        analyzed.extend(cmd.iter().cloned());
        let (reply, step_counts) = match split_analyze(env.run(&analyzed).await) {
            Ok(split) => split,
            Err(RespValue::Error(e)) if e.starts_with(b"ERR unknown command") => return Ok(None),
            Err(other) => return Err(format!("{} failed: {other:?}", show(&cmd))),
        };
        if let RespValue::Error(e) = &reply {
            return Err(format!(
                "{} failed: {}",
                show(&cmd),
                String::from_utf8_lossy(e)
            ));
        }
        for (total, c) in counts.iter_mut().zip(step_counts) {
            *total += c;
        }
        if let Some(expect) = scenario.expect {
            expect(ctx, &reply).map_err(|e| format!("{}: {e}", show(&cmd)))?;
        }
        last = Some(reply);
        step += 1;
    }
    last.map(|reply| Some((reply, counts)))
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
        let t0 = Instant::now();
        let Some((last, measured)) = measure_once(&mut env, scenario, &ctx).await? else {
            env.close().await;
            return Ok(CaseResult {
                scenario: scenario.name,
                n,
                backend,
                outcome: Outcome::Unsupported,
            });
        };
        let elapsed = t0.elapsed();
        if let Some(restore) = scenario.restore {
            for cmd in restore(&ctx, &last) {
                env.run_ok(&cmd).await?;
            }
        }
        if i >= opts.warmup {
            counts.push(measured);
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
        header.push_str(&format!(" {m:>13}"));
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
                    line.push_str(&format!(" {c:>13}"));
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

fn markdown(results: &[CaseResult], broken: &[String], counts_only: bool) -> String {
    let mut out = String::from("## Collection microbenchmarks\n\n");
    for line in broken {
        out.push_str(&format!("- BROKEN {line}\n"));
    }
    if !broken.is_empty() {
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
        backends: vec![Backend::Memory, Backend::Fjall],
        sizes: vec![1000, 20000],
        iters: 15,
        warmup: 2,
        max_time: Duration::from_secs(5),
        counts_only: false,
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
            "--counts-only" => {
                opts.counts_only = true;
                opts.iters = 3;
                opts.warmup = 0;
                if !backend_set {
                    opts.backends = vec![Backend::Memory];
                }
            }
            "--json" => opts.json = Some(resolve(&value("--json")?)),
            "--markdown" => opts.markdown = Some(resolve(&value("--markdown")?)),
            flag if flag.starts_with("--") => return Err(format!("unknown option {flag}")),
            filter => opts.filters.push(filter.to_string()),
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
    for b in &broken {
        eprintln!("BROKEN {b}");
    }
    if let Some(path) = &opts.json {
        let shown = path.display();
        let text =
            serde_json::to_string_pretty(&results_json(&results)).map_err(|e| e.to_string())?;
        std::fs::write(path, text + "\n").map_err(|e| format!("write {shown}: {e}"))?;
    }
    if let Some(path) = &opts.markdown {
        let shown = path.display();
        std::fs::write(path, markdown(&results, &broken, opts.counts_only))
            .map_err(|e| format!("write {shown}: {e}"))?;
    }
    Ok(broken.is_empty())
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
