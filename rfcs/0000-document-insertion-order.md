# Insertion order: a number on every record

Status: Draft

Authors:

* Chris Mowforth

Addendum to: "A document storage crate" (PR #154, `rfcs/0004-document-storage-crate.md` on that branch).
Needed by: "docdb: a minimal `aggregate` and `distinct`" (`rfcs/0000-docdb-aggregate-distinct.md`), for
`$first`.


# Summary

Every record gains an **insertion number**: a `u64` handed out when the record is inserted, kept by every
later write of the record, and increasing in the order inserts happen. It is stored in the record header,
beside the revision. Numbers come from one counter per store, which the host owns. It is persisted in
reserved blocks, so a number is never handed out twice, including across restarts and writer handovers.

The number gives a host an insertion order to fall back on wherever it promises no order but clients
expect one. Its first use is docdb's `$group` `$first` without a `$sort`. Nothing reads in insertion order:
there is no index on the number, and scans and index scans are unchanged.


# Motivation

The storage RFC keys a record by its document id, so the crate knows no order but id order. MongoDB-style
servers keep a separate record id, assigned on insert, and their unsorted reads follow it. The order is not
documented as a contract, but clients rely on it. DocumentDB 1.2.0 returns the first inserted document as
`$first` of a `$group` with no `$sort`. That holds when an index narrows the read (F11), after an update
(F10), and with ids inserted out of order (F01). The cases are in
`mongo/papertrail/experiments/DocumentDB/results/2026-12-05-pg17-1.2.0-aggregate`.

Axon's dead-letter queue relies on it. Its claim pipeline takes `$first` of each sequence, with no
`$sort`, as the sequence's head, then works forward by `index`. Using id order instead would be right only
while a sequence's ids happen to increase with its `index`. That fails when two nodes enqueue letters of
one sequence within the same second, and always for clients that choose their own ids (UUIDs, strings).
The aggregate RFC has the details.

An insertion number is the least that gives the crate an insertion order. It answers "which of these came
first?" for documents already in hand, without changing how anything is stored, keyed or scanned.


# Guide Implementation

* A record's insertion number is fixed when it is inserted (`insert`, or a `put` that creates it) and kept
  by every later write: `put` replacing it, and updates.
* Deleting a record and inserting the same id again gives it a new number.
* Larger means inserted later. Numbers have gaps and say nothing about time.
* Two numbers compare inserts into the same store, whatever collection they went to.
* `Stored` carries the number, so a host can compare the documents a read returned. The crate itself never
  orders by it.
* Records written before this change read as number 0, "before everything numbered". Among themselves they
  have no insertion order.


# Reference Implementation

## Record format

A new record format, marker `02`:

```
02                         record format marker
<revision: u64 BE>         as in format 01
<insertion number: u64 BE> new
<BSON document bytes>
```

* `encode` writes `02` only. `decode` reads `01` as insertion number 0 and `02` as written. Any other first
  byte is still `StoredBody::Legacy`.
* A format `01` record rewritten by any write becomes format `02` with number 0. It keeps its place,
  before every numbered record.
* Number 0 is never handed out. Counters start at 1.
* The marker still can't start JSON text, so the storage RFC's legacy rule holds.
* The cost is 8 bytes per record.

```rust
pub enum StoredBody<'a> {
    Current { revision: u64, insertion: u64, doc: Document },
    Legacy(&'a [u8]),
}
pub struct Stored { pub id: DocumentId, pub revision: u64, pub insertion: u64, pub doc: Document }
```

## Who writes the number

| Write | Insertion number |
|---|---|
| `insert` | a new number |
| `put` of an id with no record (an upsert) | a new number |
| `put` replacing a record | the old record's |
| an update (read, change, `put`) | the old record's |
| `delete`, then `insert` of the same id | a new number |
| an expired record replaced by `put` | a new number: the expired record counts as absent |

An index entry holds no insertion number, and no index key or index scan changes.

## The counter

Insertion numbers come from an allocator the host passes to `Collection::open`:

```rust
#[async_trait]
pub trait InsertionNumbers: Send + Sync {
    /// The next number: greater than every number this store has handed out before, in this process or
    /// any earlier writer.
    async fn next(&self) -> Result<u64, Error>;
}
```

The crate calls `next` only on the paths in the table above that need a new number. A host without an
allocator passes one that always returns 0, and its records have no insertion order.

### docdb's allocator

**One counter per store, not per collection.** docdb's key prefixes come from the names of the database
and collection, and dropping a collection deletes everything under its prefixes. A per-collection counter
kept under those prefixes would be deleted by the drop. An insert that had already taken a number from the
dropped counter could then commit into the re-created collection, and after a restart the counter would
start again below that number. A single store-wide counter is never dropped, and costs nothing more: the
numbers only need to compare within a collection, and a counter that serves every collection still does
that.

It lives in one key under a key class of docdb's own: outside `'D'` (namespaces) and outside Redis's
prefixes. `list_databases`, which walks `'D'`, never sees it. The key holds the high-water mark: every
number handed out so far is below it.

As built, the key is `'S' ++ "insertion"` (`S` for store-wide state). The block logic below is the
`document` crate's `StoreInsertionNumbers`, which works on any key the host gives it: docdb owns the key
and the one counter per store, and the crate's own tests cover the allocator on both backends.

**Blocks.** The allocator keeps `next` and `limit` in memory, behind a mutex:

1. If `next < limit`, return `next` and increment it.
2. Otherwise reserve a block. In a transaction of its own, read the high-water mark (absent: 1), write it
   back plus `BLOCK` (4096), and commit. Then set `next` to the old mark and `limit` to the new one.

The first insert after the process opens the store reserves the first block.

* **Never handed out twice.** A number is handed out only after the reservation that covers it has
  committed. The reservation transaction writes nothing but the counter key, and data transactions never
  touch that key, so reservations never conflict with them.
* **A data transaction that fails** wastes its number. Gaps are allowed.
* **Restarts and writer handovers.** A new writer reserves from the persisted mark, so its numbers are
  above every number an earlier writer handed out. RFC 0004's fencing stops a fenced writer committing,
  so it can't reserve after it has been replaced. A restart loses at most the rest of a block.
* **Decision: durability ordering.** This argument assumes that a crash loses only the most recent
  commits: what survives is a prefix of commit order, never one with a hole. Otherwise a reservation
  could be lost while a document numbered from it survived. The maintainer accepts the assumption for
  both backends. Fail point crash tests check it (see Fail points), and reservations are not made
  durable before use. If the tests ever find a hole, the fallback is to wait for durability before
  handing out a block's numbers: one durable commit per block.
* **Order across concurrent transactions.** Numbers follow the order in which inserts *ask* for them, not
  the order they commit, as MongoDB's record ids do. Two inserts that race can commit in the opposite
  order to their numbers.
* **Exhaustion.** At a million inserts a second, `u64` lasts over 500,000 years.

## Existing data

* **docdb** hasn't shipped in a release (it lives on the `docdb` branch). Records written by earlier
  builds read as number 0 and keep working.
* **Downgrade.** A binary from before this change reads a format `02` record as `Legacy`, which docdb
  doesn't decode. Downgrading across this change is unsupported, which is acceptable while docdb is
  unreleased. If docdb ships before this lands, use RFC 0001's two-release pattern: one release that reads
  `02`, then one that writes it.
* **Redis** doesn't use the crate on the `docdb` branch. When it does (storage RFC, "Redis integration"),
  it passes an allocator or the zero one. Format `02` keeps the legacy JSON rule, because a record still
  starts with a byte that can't start JSON text.

## Fail points

Crash tests check the durability assumption, using fail points from
[tikv/fail-rs](https://github.com/tikv/fail-rs) (the `fail` crate, Apache 2.0).

**A `failpoints` Cargo feature.** It is off by default. With it off, `fail_point!` compiles to nothing, so
release builds carry no fail points and no cost. With it on:

* the `fail` crate's `failpoints` feature is enabled, and the daemon reads fail point settings from the
  `FAILPOINTS` environment variable at start (`fail::FailScenario::setup`);
* `fail-parallel`'s `failpoints` feature is enabled too (Apache 2.0, a fork of fail-rs that SlateDB uses
  with a registry per database). Cargo applies it to SlateDB's own dependency on the crate, which compiles
  in SlateDB's fail points. The SlateDB backend passes a registry it controls through
  `DbBuilder::with_fp_registry`, and sets it from the same variable.

**Crash points.** A crash point is a fail point whose `return` action aborts the process
(`std::process::abort`), with no unwinding and no flush. That is the nearest thing to a power cut a test
process can do. Invar's points:

| Point | Where | What a crash there tests |
|---|---|---|
| `kv.commit.before` | each backend's `Tx::commit`, before the backend's commit | a commit cut off before it reaches the store |
| `kv.commit.after` | each backend's `Tx::commit`, after the backend acknowledges | a commit acknowledged but maybe not yet durable |
| `document.insertion.reserve.after_commit` | the allocator, after a reservation commits, before its numbers are handed out | a block reserved but never used: a gap, never a repeat |
| `document.insertion.next.after` | the allocator, after handing out a number, before the data transaction commits | a number taken but never written |
| `docdb.write.after_commit` | a docdb write command, after its transaction commits, before the reply | a write applied whose client never heard back |

One more point is a setting rather than a crash: `document.insertion.block_size=return(<n>)` makes a
reservation take `n` numbers instead of 4096, so a crash test of a few dozen inserts crosses many blocks.
Without the feature it is never set.

SlateDB's `write-wal-sst-io-error` fails the writing of a WAL SST. With a count, such as `3*off->return`,
it fails the 4th WAL flush. Combined with a crash point on the next commit, it gives a WAL write that
failed mid-stream, followed by a crash.

**The test.** A Rust integration test, built only with `failpoints`, runs against each backend on a local
directory. For each crash point and a spread of hit counts (a crash on the Nth hit, via `N*off->return`),
it:

1. starts the daemon as a child process, with `FAILPOINTS` set, on a fresh store;
2. inserts documents `0, 1, 2, ...` one at a time over the wire, each with `seq: i`, and records which
   inserts were acknowledged, until the connection drops;
3. restarts the daemon without fail points on the same store, and checks:
   * **only the most recent writes were lost:** the surviving `seq`s are exactly `0..k` for some `k`, with
     no hole;
   * every insert acknowledged as durable is among them;
   * insertion numbers increase with `seq` among the survivors;
   * a new insert takes a number above every survivor's, and the counter's high-water mark is above them
     all;
4. repeats with several concurrent clients. Their commit order isn't known, so the check is the one it
   implies: if write X was acknowledged before write Y was sent, and Y survived, then X survived. No
   insertion number may repeat.

The same harness serves any later claim about what a crash can lose. The Redis listener's commands can
use it too.

## Testing

* **Codec (Rust).**
  * Formats `01` and `02` round-trip, and a `01` record decodes as number 0.
  * A `01` record rewritten through `put` comes back as `02`, number 0, with its revision bumped.
* **Collection (Rust), on both backends.** The table above, row by row: insert and upsert take new
  numbers; replace and update keep them; delete then re-insert takes a new one.
* **Allocator (Rust).**
  * Numbers increase across block boundaries, across reopening the store, and across a drop and
    re-creation of a collection.
  * Under concurrent inserts no number repeats.
  * A failed data transaction leaves a gap, not a repeat.
  * Reopening after a reservation that never committed starts above every number that was handed out.
* **Crashes.** The fail point tests above, on both backends.
* **docdb (Deno).** The aggregate RFC's `$first` cases: ids inserted out of order, an update in between,
  and an index narrowing the read. Each must give the first inserted, as DocumentDB does (F01, F10, F11).

## Not in this addendum

* **Reading in insertion order.** A `find` without a `sort`, and ties within an index, stay in id order.
  Following insertion order there needs an index on the number, or a change to index keys, so that a scan
  can go in that order. If clients turn out to need it, this number is what such a change builds on.
* **Ties of a sort.** Documents that tie on a `sort` stay in their access path's order, not insertion order.


# Drawbacks

* **8 bytes per record**, and a record format change, with the downgrade rule above.
* **A counter key and a reservation commit** once per 4096 inserts, and once per process start.
* **The assumption that crashes lose only a suffix** is checked by tests, not guaranteed by the backends'
  documentation. A backend upgrade could break it. The crash tests are to run in CI (a job built with `failpoints`), so that would show up there.
* **A `failpoints` build** and two test-only dependencies (`fail`, and `fail-parallel` with its feature
  on).
* **An order the crate keeps but never promises.** Hosts must not turn it into a promise by accident. The
  aggregate RFC uses it only where no order is promised.
* **Not a read order.** The number explains "first" among documents in hand, but `find` without a `sort`
  still differs from MongoDB-style insertion order.


# Rationale / Alternatives

* **Re-key records by insertion number, with `_id` as a unique index** (MongoDB's layout). Scans would then
  go in insertion order for free. But every `_id` lookup would need an index read, and the storage format,
  `_id` point reads and every index entry would change. That is far beyond what `$first` needs.
* **An index on the insertion number.** It would give an insertion-order scan at the cost of an entry per
  record. Nothing needs that scan yet.
* **Derive the order from ObjectIds.** That only works for ObjectId ids, and only within one process.
* **A per-collection counter.** It is unsafe under drops with name-derived prefixes (see The counter).
* **A clock-based number** (wall-clock time plus a counter). It needs a persisted floor anyway, against
  clocks that go backwards across restarts and writer hosts, so it is the same mechanism plus a clock.
* **Assign the number at commit** (from the store's sequence number). Neither backend exposes it before
  the commit returns, and MongoDB-style servers number at insert time too.


# Unresolved Questions

None at present.
