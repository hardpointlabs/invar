# ANALYZE: run a command and report the storage work it did

Status: Draft

Authors:

* Claude (draft for maintainer review)


# Summary

`ANALYZE <command> [arg ...]` runs a command exactly as if it had been sent on its own: it executes it and
commits it. It then replies with a two-element array: first the command's own reply (or error), then the
storage work that the command's transaction did. That work is reported as counts of keys read, iterators
opened, keys scanned, keys written and deleted, bytes read and written, and transaction attempts. The
counts are kept by the transaction, in a counting wrapper from the `kv` crate that is only applied under
`ANALYZE`. For the same data and the same command they are the same on every run and on every backend, so
they serve end users looking into a slow command, and Invar's own tests asserting how much work a command
does.

# Motivation

Invar's costs are counted in KV operations, not in CPU: on the measured backends a point read costs
2.5-4.7 µs and a scanned entry 0.2-0.8 µs, while the Redis protocol work around them is small (RFC 0005).
A command that reads one entry and a command that reads 20,000 look the same to a client, apart from the
time they take. Time is a poor signal: it depends on the machine, the backend, the object store and
concurrent load.

* **Users** need a way to see why a command is slow on their data: for example, that `LREM queue -1 job`
  scans the whole list, or that `ZRANGEBYSCORE` reads every member. Redis users have `SLOWLOG` and
  `LATENCY`, which say *that* a command was slow. Neither says *why*, and both measure time.
* **Invar's own validation and QA**: RFC 0005 changes the storage layout of lists, sets and sorted sets to
  cut the number of KV operations per command. The reduction has to be shown, and then kept. Counts of KV
  operations are deterministic, so tests can assert them exactly. Time-based benchmarks cannot be relied
  on in CI. The microbenchmark harness added for RFC 0005 (`src/redis/benches/collections.rs`) counts them
  with a private store wrapper. That only works from Rust, and only on a store built for the benchmark.
  `ANALYZE` makes the same counts available on any running Invar, to any client, including the Deno
  integration tests.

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
   12) (integer) 196
   13) "bytes_written"
   14) (integer) 142
   15) "attempts"
   16) (integer) 1
> LLEN queue
(integer) 2
```

The `LPOP` ran: the list lost `a`. The key counts in these examples are what the current list layout does
(measured with the benchmark harness). The byte counts are illustrative. On RESP3 the second element is a
map, not a flat list.

```
> ANALYZE LREM queue -1 missing        # on a 20,000-element list, current layout
1) (integer) 0
2) keys_read 1252, iterators 1, keys_scanned 20000, keys_written 0, keys_deleted 0, ...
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
| `attempts` | transactions the command needed: 1, plus one per retry after a write conflict |

The first seven describe the transaction that produced the reply (the last attempt). They are logical
operations on the KV store, as Invar issues them. They do not include work the storage engine does on its
own, such as skipping tombstones, compaction, or fetching blocks from the object store. The same command
on the same data gives the same counts, on SlateDB and on Fjall, with three exceptions: commands that use
randomness (`SPOP`, `SRANDMEMBER`, `ZRANDMEMBER`), keys expiring between runs, and concurrent writers,
which can force retries (`attempts`) and change what the command sees.

The first element is exactly what the command would have replied, rendered in the connection's protocol,
errors included:

```
> SET s x
OK
> ANALYZE LPUSH s y
1) (error) WRONGTYPE Operation against a key holding the wrong kind of value
2) (the reads made before the type check)
> ANALYZE LPOSS queue a
1) (error) ERR unknown command 'lposs'
2) (all zero, attempts 0)
```

A command that fails is not committed, as without `ANALYZE`. Its counts still show the work done before it
failed, and any writes counted were discarded. A command rejected before it runs (unknown command, wrong
number of arguments, syntax error) reports all zeros and `attempts` 0.

`ANALYZE` refuses, with a plain error and no stats, commands it cannot run or measure as a single command:

* transaction and connection control: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `RESET`, `QUIT`,
  `HELLO`, and the subscribe family;
* `ANALYZE` itself;
* commands that act on the store outside their transaction: `FLUSHDB`, `FLUSHALL`, `SAVE`, `BGSAVE`.
  Their counts would always be zero, which would be misleading.

```
> ANALYZE FLUSHDB
(error) ERR ANALYZE cannot measure 'flushdb': it does not run in a transaction
```

`ANALYZE` cannot be used inside `MULTI`: it is rejected like other commands not allowed there, and the
transaction is aborted at `EXEC`. Lua scripts cannot call it. `ANALYZE EVAL ...` and `ANALYZE EVALSHA ...`
work, and count every `redis.call` the script makes, because a script runs in one transaction.

Blocking commands (`BZPOPMIN`, `BZPOPMAX`, `XREAD ... BLOCK`) do not block under `ANALYZE`. They behave as
they do inside `MULTI` or a script: if there is nothing to return, they return at once with the timeout
reply. Measuring a wait would only measure the wait.

`ANALYZE` adds no capability: it runs only what the client could have run without it. It is
Invar-specific; Redis has no command of that name.

# Reference Implementation

## Counting in the `kv` crate

A new module `kv::stats` holds:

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

/// A transaction that counts what is done through it.
pub struct CountedTx { inner: Box<dyn Tx>, counters: Arc<Counters> }

impl CountedTx {
    pub fn new(inner: Box<dyn Tx>) -> (CountedTx, StatsHandle);
}

impl Tx for CountedTx { /* forwards every call, counting; wraps iterators in CountedIter */ }
```

`StatsHandle::get() -> TxStats` reads the counters. The handle exists because `commit` consumes the
transaction, and the counts are needed after it. The counters are relaxed atomics, because `Tx` is
`Send + Sync`.

The wrapper is generic over `Box<dyn Tx>`, so both backends, and any future one, are counted by the same
code and cannot drift apart. It is applied only for `ANALYZE`, so other commands pay nothing.

Iterators count an entry when `next()` returns true. Point reads count a call to `get`, whether it hits or
misses, and add bytes only on a hit. `delete` adds the key's length to `bytes_written`. A new `Tx` method,
such as `new_range_iterator_rev` from RFC 0005, gets a counting override in the same change. A unit test
lists the `Tx` methods, so that a method added without one fails the test.

## Session

`Session` gets one field, `analyze: Option<AnalyzeRun>`, where `AnalyzeRun` collects the stats of the
latest attempt and counts attempts. In `dispatch_pending_ops`, when the field is set:

* the transaction from `store.begin` is wrapped in a `CountedTx`, with a new handle per attempt. A retried
  attempt replaces the previous attempt's stats and increments `attempts`;
* after the commit or the failure, the stats of the last attempt are stored in the field for the caller.

Nothing else in the dispatch loop changes. WATCH, SSI, retries, claim release and reply rendering run as
for any command. Under `WATCH`, a command whose key is watched still runs under SSI, and a conflict gives
the nil reply it would give without `ANALYZE`.

`should_block()` returns false while `analyze` is set, as it does in `MULTI` and scripts.

## Command

`ANALYZE` is handled in `enqueue_command`, before `dispatch_command`, as `MULTI` and `WATCH` are, because it
has to dispatch the command it wraps:

1. No arguments: `ERR wrong number of arguments for 'analyze' command`. Inside `MULTI`: the error for
   commands not allowed in a transaction, which aborts it. A refused inner command: the refusal error.
2. Build the inner `QueuedOp` with `dispatch_command(session, &args[1..])`. If it is an error op (unknown
   command, arity, syntax), reply `[error, zeros]` with `attempts` 0.
3. Set `session.analyze`, enqueue the op, run `dispatch_pending_ops(false)`, take the stats, clear the
   field, and reply `[reply, stats]`. The stats are a `RespValue::Map` in a fixed field order, which
   `downgrade_to_resp2` already flattens to name/value pairs for RESP2.

`ANALYZE` reaches the HTTP (Upstash) interface through the same `enqueue_command`, so it works there too.
An error element inside an array is encoded as it is for `EXEC`. `http::request::check_supported` looks
only at the first argument today. It must also check the wrapped command when the first argument is
`ANALYZE`, or `ANALYZE SELECT 1` and `ANALYZE BZPOPMIN ...` would get past the commands RFC 0003 rejects
over HTTP.

The refused commands are one list next to the handler. `FLUSHDB`, `FLUSHALL`, `SAVE` and `BGSAVE` are on it
because their `DbOp`s call the store (`drop_prefix`, `destroy`, `sync`) and ignore the transaction (see
`server.rs`).

## Testing

* **`kv`**: `CountedTx` on both backends: each counter for each method, iterators of every kind, bytes, and
  writes made earlier in the same transaction being read back.
* **Session and command**: the reply shape on RESP2 and RESP3; that the command takes effect; error
  commands (zeros for rejected ones, partial counts for runtime errors); `attempts` after injected
  conflicts, using the existing conflicting-store test double in `commands.rs`; the refused commands;
  rejection inside `MULTI`; a blocking command that returns at once; `EVAL` counting its `redis.call`s;
  WATCH interaction.
* **Integration** (`./test`): `ANALYZE` cases in the JSON suites with exact counts, for each data type's
  common commands. These pin the cost of each command in the current layout. RFC 0005 then updates them
  in the same change that lowers the counts, which makes the reduction visible in review and keeps it
  from regressing. This is how operation counts get checked in CI. The separate benchmark check has been
  removed from CI.
* **Benchmarks**: `src/redis/benches/collections.rs` drops its private `CountingStore` and sends its
  measured commands through `ANALYZE` instead, so the benchmark and the command cannot disagree. Its
  checked-in baseline and `--check`/`--save-baseline` go, since the integration suites take over that
  role. It stays a local tool for timing.

# Drawbacks

* **An Invar-only command in the Redis command space.** If Redis later adds an `ANALYZE` command, the two
  would clash. Clients that list commands (`COMMAND`) see one Redis does not have.
* **The counts are logical.** They show what Invar asks of the store, not what the store costs: a
  `keys_scanned` of 1,000 over tombstones or cold object-store blocks costs more than over a warm
  memtable. That is deliberate, since it is what makes them deterministic, but users may read them as
  I/O.
* **Integration tests become cost-sensitive.** Any change to how a command uses the store changes some
  expected counts, including harmless ones. That is the point for collections, but it is churn for other
  commands. The cases should cover only the commands whose cost matters.
* **`ANALYZE` executes.** `ANALYZE DEL key` deletes the key. Users expecting a dry run, as with `EXPLAIN`
  in SQL, may be surprised. The name was chosen to match `EXPLAIN ANALYZE`, which also executes.

# Rationale / Alternatives

* **A dry run (`EXPLAIN`, discarding the transaction).** Safer to try on production keys, but it reports
  the cost of something that did not happen, and it cannot follow a workload step by step. A dry run is
  easy to add later as a mode if wanted.
* **Counters on every transaction, built into each backend's `Tx`.** "The transaction keeps the counts"
  in the most literal sense, and it would feed Prometheus metrics. But it costs every command a few atomic
  increments, and the two backends would each need the same counting code. The wrapper does the same
  counting, in one place, only when asked. A later RFC can apply it to all transactions for metrics if the
  overhead is acceptable.
* **Stats on the side** (a `CLIENT`-style setting that adds stats to every reply, or `ANALYZE LAST` reading
  the previous command's stats). Both avoid wrapping the reply. But a setting changes reply shapes for
  everything the connection sends, and reading the stats afterwards breaks under pipelining and is racy
  over the HTTP interface. One request with one reply holding both is simpler for every client.
* **Stats in `SLOWLOG`/`INFO` only.** Those aggregate, and do not answer for one command on one key.
* **Keep the benchmark baseline check in CI.** It gates on a separate harness that drifts from the server,
  runs only in Rust, and needs its own CI job and build. Exact `ANALYZE` assertions in the existing
  integration suites do the same with no new job.

# Unresolved Questions

> **Open Question:** Refuse `FLUSHDB`/`FLUSHALL`/`SAVE`/`BGSAVE`, as proposed, or run them and report zero
> counts? Refusing avoids misleading numbers; running them is more uniform.

> **Open Question:** Should a refused or rejected command (unknown, arity, syntax) reply `[error, zeros]` as
> proposed, or a plain error like the refusals? The array keeps one reply shape for every command that
> `ANALYZE` accepts.

> **Open Question:** Should blocking commands really degrade to non-blocking, or block as usual and report
> the counts of the attempt that finally returned?

> **Open Question:** Is `attempts` wanted? It is the one field that is not deterministic under concurrent
> writers. Without it, a retry would be invisible.

> **Open Question:** Should `ANALYZE` be available over the Upstash HTTP interface at all? Upstash has no
> such command, but it is the only way to inspect costs without a long-lived connection. If Invar
> implements `COMMAND`, should `ANALYZE` be listed there?
