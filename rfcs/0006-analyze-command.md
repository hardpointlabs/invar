# ANALYZE: run a command and report the storage work it did

Status: Draft

Authors:

* Claude (draft for maintainer review)


# Summary

`ANALYZE <command> [arg ...]` runs a command exactly as if it had been sent on its own: it executes it,
commits it, and blocks if the command blocks. It then replies with a two-element array: first the
command's own reply (or error), then the storage work the command did. The work is reported as counts of
keys read, iterators opened, keys scanned, keys written and deleted, bytes read and written, and
transaction attempts. The transactions keep the counts: while `ANALYZE` runs, every transaction the
command opens is wrapped in a counting transaction from the `kv` crate. Other commands are not wrapped
and pay nothing. Apart from `attempts`, the counts are the same on every run and every backend for the
same data and command. That makes them useful to end users looking into a slow command, and to Invar's
own tests asserting how much work a command does.

# Motivation

Invar's costs are counted in KV operations, not in CPU: on the measured backends a point read costs
2.5-4.7 µs and a scanned entry 0.2-0.8 µs, while the Redis protocol work around them is small (RFC 0005).
A command that reads one entry and a command that reads 20,000 look the same to a client, apart from the
time they take. Time is a poor signal: it depends on the machine, the backend, the object store and
concurrent load.

* **Users** need a way to see why a command is slow on their data: for example, that `LREM queue -1 job`
  scans the whole list, or that `ZRANGE z 0 0` reads every member. Redis users have `SLOWLOG` and
  `LATENCY`, which say *that* a command was slow. Neither says *why*, and both measure time.
* **Invar's own validation and QA**: RFC 0005 changes the storage layout of lists, sets and sorted sets to
  cut the number of KV operations per command. The reduction has to be shown, and then kept. KV operation
  counts are deterministic, so tests can assert them exactly. Time-based benchmarks cannot be relied on in
  CI. The microbenchmark harness added for RFC 0005 (`src/redis/benches/collections.rs`) first counted
  operations with a private store wrapper, which only worked from Rust, on a store built for the
  benchmark. `ANALYZE` makes the same counts available on any running Invar, to any client, including
  the Deno integration tests and the HTTP interface.

# Guide Implementation

Send the command after `ANALYZE`, as you would send it on its own:

```
> RPUSH queue a b c
(integer) 3
> ANALYZE LPOP queue
1) "a"
2)  1) "keys_read"
    2) (integer) 5
    3) "iterators"
    4) (integer) 0
    5) "keys_scanned"
    6) (integer) 0
    7) "keys_written"
    8) (integer) 2
    9) "keys_deleted"
   10) (integer) 1
   11) "bytes_read"
   12) (integer) 342
   13) "bytes_written"
   14) (integer) 173
   15) "attempts"
   16) (integer) 1
> LLEN queue
(integer) 2
```

The `LPOP` ran: the list lost `a`. On RESP3 the second element is a map. Over the HTTP interface the reply
is the same array, in JSON.

```
> ANALYZE LREM queue -1 missing        # a 20,000-element list, in the current layout
1) (integer) 0
2) keys_read 1252, iterators 1, keys_scanned 20000, keys_written 0, keys_deleted 0, bytes_read 1700124, ...
```

The counts:

| field | meaning |
|---|---|
| `keys_read` | point reads (`get`), whether or not the key existed |
| `iterators` | range or prefix iterators opened |
| `keys_scanned` | entries returned by those iterators |
| `keys_written` | entries written (`set`) |
| `keys_deleted` | entries deleted |
| `bytes_read` | key and value bytes of every entry returned by a point read or an iterator |
| `bytes_written` | key and value bytes of every entry written, and key bytes of every entry deleted |
| `attempts` | transactions Invar started to run the command: 1, plus one per retry after a write conflict |

The first seven add up every transaction the command opened. That includes attempts that lost a write
conflict and were retried, and transactions that a command opens itself, as blocking pops do. They are
logical operations on the KV store, as Invar issues them. They do not include work the storage engine does
on its own, such as skipping tombstones, compaction, or fetching blocks from the object store.

The same command on the same data gives the same counts, on SlateDB and on Fjall, with these exceptions:

* commands that use randomness (`SPOP`, `SRANDMEMBER`, `ZRANDMEMBER`);
* keys expiring between runs;
* concurrent writers, which can force retries and change what the command sees. `attempts` shows when that
  happened, and is the one field that is not deterministic. It is reported anyway, since otherwise a retry
  would be invisible.

The first element is exactly what the command would have replied, rendered in the connection's protocol,
errors included:

```
> SET s x
OK
> ANALYZE LPUSH s y
1) (error) WRONGTYPE Operation against a key holding the wrong kind of value
2)  1) "keys_read"
    2) (integer) 2
    ...
```

A command that fails while it runs is not committed, as without `ANALYZE`. Its counts still show the work
done before it failed, and any writes counted were discarded.

A command that is rejected before it runs (unknown command, wrong number of arguments, syntax error) gets
the plain error it would get without `ANALYZE`, with no stats. So do the commands `ANALYZE` refuses:

* admin commands, which act on the store outside the command's transaction, so their counts would be
  meaningless: `FLUSHDB`, `FLUSHALL`, `SAVE`, `BGSAVE`, `SYNC`, `PSYNC`, `MODULE`;
* transaction control: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`;
* connection control: `AUTH`, `CLIENT`, `HELLO`, `MONITOR`, `QUIT`, `RESET`, `SELECT`, and the subscribe
  family;
* `ANALYZE` itself.

```
> ANALYZE NOSUCH
(error) ERR unknown command 'nosuch'
> ANALYZE FLUSHDB
(error) ERR ANALYZE does not support 'flushdb'
```

`ANALYZE` cannot be used inside `MULTI`: it is rejected like other commands not allowed there, and the
transaction is aborted at `EXEC`. Lua scripts cannot call it. `ANALYZE EVAL ...` and `ANALYZE EVALSHA ...`
work, and count every `redis.call` the script makes.

Blocking commands (`BZPOPMIN`, `BZPOPMAX`, `XREAD ... BLOCK`) block as usual, and the reply comes when
they return. Their counts include their own attempt to pop before blocking. When a writer wakes them, the
writer's transaction does the pop on their behalf, so that work is counted in the writer's command, not
here.

Over the HTTP interface, the command after `ANALYZE` is checked like a command of its own: `ANALYZE SELECT 1`
and `ANALYZE BZPOPMIN z 0` are rejected, as `SELECT` and `BZPOPMIN` are (RFC 0003).

`ANALYZE` adds no capability: it runs only what the client could have run without it. It is
Invar-specific; Redis has no command of that name.

# Reference Implementation

## Counting in the `kv` crate

The module `kv::stats` holds:

```rust
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxStats {
    pub keys_read: u64,
    pub iterators: u64,
    pub keys_scanned: u64,
    pub keys_written: u64,
    pub keys_deleted: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

/// Counters that CountedTxs add to; `stats()` reads them.
#[derive(Default)]
pub struct TxCounters { /* relaxed atomics */ }

/// A transaction that counts what is done through it.
pub struct CountedTx { inner: Box<dyn Tx>, counters: Arc<TxCounters> }

impl CountedTx {
    pub fn new(inner: Box<dyn Tx>, counters: Arc<TxCounters>) -> CountedTx;
}
```

`CountedTx` forwards every `Tx` call and counts it. It wraps iterators so that each entry `next()`
returns is counted. Several transactions can share one `TxCounters`, which is how one command's
transactions add up. Point reads count a call to `get`, whether it hits or misses, and add bytes only on
a hit. `delete` adds the key's length to `bytes_written`.

The wrapper works over any `Box<dyn Tx>`, so both backends, and any future one, are counted by the same
code. `Tx` has no default methods, so a method added to it, such as `new_range_iterator_rev` from RFC 0005,
does not compile until `CountedTx` forwards and counts it.

## Store and session

`CountingStore` (in `redis::common::store`) is a `RedisStore` that wraps every transaction it begins in a
`CountedTx` over one `TxCounters`, and forwards everything else.

`Session` has one more field, `analyze: Option<AnalyzeRun>`, holding a `CountingStore` over the session's
store, its counters, and an attempt count. `begin_analyze()` sets it, and `end_analyze()` clears it and
returns the counts. While it is set:

* `Session::store()` returns the counting store. Commands that keep the store to open their own
  transactions (blocking pops, `XREAD BLOCK`, scripts) therefore count into it, which is why the command
  is built after `begin_analyze()`;
* `dispatch_pending_ops` begins its transactions from `self.store()`, and increments the attempt count each
  time round its retry loop.

Nothing else in the dispatch loop changes. WATCH, SSI, retries, claim release and reply rendering run as
for any command. Under `WATCH`, a command whose key is watched still runs under SSI, and a conflict gives
the nil reply it would give without `ANALYZE`.

## Command

`ANALYZE` is handled in `dispatch_noscript`, as `MULTI` and `WATCH` are, because it has to dispatch the
command it wraps. Scripts call `dispatch_command` directly, so they never see it. The handler
(`redis::analyze`):

1. Inside `MULTI`: marks the transaction dirty and replies with the error for commands not allowed in a
   transaction. No arguments: the arity error. A refused command: `ERR ANALYZE does not support '<name>'`.
2. `begin_analyze()`, then builds the command with `dispatch_command(session, &args[1..])`. An error op
   (unknown command, arity, syntax; the only ops with `abort_in_tx`) ends the analysis and replies with
   the error alone.
3. Enqueues the op, runs `dispatch_pending_ops(false)`, calls `end_analyze()`, and replies `[reply, stats]`.
   The stats are a `RespValue::Map` in a fixed field order, which `downgrade_to_resp2` flattens to
   name/value pairs for RESP2.

## HTTP interface

`ANALYZE` goes through the same `enqueue_command`. Two changes make it work there:

* `http::request::check_supported` used to check only the first argument. For `ANALYZE` it now checks the
  command after it, so the commands RFC 0003 rejects over HTTP stay rejected.
* With `Upstash-Encoding: base64`, Invar left every `OK` status reply unencoded. The Upstash SDK only
  exempts a top-level `OK` and decodes every string inside an array, so an `OK` nested in an `ANALYZE`
  reply came out garbled. Only a top-level `OK` is now left unencoded.

An error inside the `ANALYZE` array is a JSON string, as JSON has no error value.

## Testing

* **`kv`**: `CountedTx` on both backends: every counter and byte count over gets (hit and miss), writes,
  deletes, both kinds of iterator, and a transaction's own earlier writes and deletes seen by its
  iterator. Also, transactions sharing counters add up.
* **Command** (`redis::analyze` and `commands` tests): reply shape and field order on RESP2 and RESP3;
  that the command commits; counting stops after `ANALYZE`; the same counts on SlateDB and Fjall for list,
  set and sorted-set commands; a runtime error with partial counts; plain errors for rejected and refused
  commands; rejection inside `MULTI` and `EXECABORT`; `EVAL` counting its calls; a blocking `BZPOPMIN`
  that blocks until a `ZADD` from another session; `attempts` and summed writes after injected conflicts.
* **HTTP**: `ANALYZE` over JSON, the wrapped command's check, and base64 encoding of a nested `OK`.
* **Integration** (`./test/redis-commands.json`): `ANALYZE` cases with exact counts for strings, lists,
  sets and sorted sets, a failing command, a refused command and an unknown one, on RESP2 and RESP3. The
  same counts were checked against Fjall by hand. These pin the cost of each command in the current
  layout. RFC 0005 updates them in the same change that lowers the counts, which makes the reduction
  visible in review and keeps it from regressing. The HTTP battery, which replays the same file, skips
  cases with an error inside an array, as it does for `EXEC`.
* **Benchmarks**: `src/redis/benches/collections.rs` sends each measured command through `ANALYZE`, so the
  benchmark and the command cannot disagree. It reports `ANALYZE`'s counts, summed over loops, with
  timings. Its checked-in baseline and CI job were removed; the integration cases take over that role.

# Drawbacks

* **An Invar-only command in the Redis command space.** If Redis later adds an `ANALYZE` command, the two
  would clash.
* **The counts are logical.** They show what Invar asks of the store, not what the store costs: scanning
  1,000 keys over tombstones or cold object-store blocks costs more than over a warm memtable. That is
  deliberate, since it is what makes them deterministic, but users may read them as I/O.
* **Integration tests become cost-sensitive.** Any change to how a command uses the store changes some
  expected counts, including harmless ones. That is the point for collections, but it would be churn for
  other commands, so the cases cover only commands whose cost matters.
* **`ANALYZE` executes.** `ANALYZE DEL key` deletes the key. Users expecting a dry run, as with `EXPLAIN`
  in SQL, may be surprised. The name follows SQL's `EXPLAIN ANALYZE`, which also executes.

# Rationale / Alternatives

* **A dry run (`EXPLAIN`, discarding the transaction).** Safer to try on production keys, but it reports
  the cost of something that did not happen, and it cannot follow a workload step by step. It could be
  added later as a mode.
* **Counting only the dispatcher's transaction.** Simpler, but blocking commands and scripts open
  transactions of their own, which would go uncounted. Counting at the store, for the duration of the
  command, catches every transaction the command opens.
* **Counting only the last attempt.** That reports the cost of the attempt that succeeded and ignores the
  ones that lost. Totals are what the command cost, and `attempts` says when retries were involved.
* **Counters on every transaction, built into each backend's `Tx`.** That would feed Prometheus metrics
  too. But it costs every command a few atomic increments, and the two backends would each need the same
  counting code. The wrapper does the same counting, in one place, only when asked. A later change can
  apply it to all transactions for metrics, if the overhead is acceptable.
* **Stats on the side** (a `CLIENT`-style setting that adds stats to every reply, or `ANALYZE LAST` reading
  the previous command's stats). A setting changes reply shapes for everything the connection sends, and
  reading the stats afterwards breaks under pipelining and over HTTP. One request with one reply holding
  both is simpler for every client.
* **Stats in `SLOWLOG`/`INFO` only.** Those aggregate, and do not answer for one command on one key.
* **Keep the benchmark baseline check in CI.** It gated on a separate harness that could drift from the
  server, ran only in Rust, and needed its own CI job and build. Exact `ANALYZE` assertions in the
  existing integration suites do the same with no new job.

# Unresolved Questions

> **Open Question:** If Invar implements `COMMAND`, should `ANALYZE` be listed there? Clients that list
> commands would then see one Redis does not have.
