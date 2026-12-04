# Query planning: access paths in `document`, planning in `docdb`

Status: Draft

Authors:

* Chris Mowforth

Addendum to: "A document storage crate" (PR #154, `rfcs/0004-document-storage-crate.md` on that branch).
Depends on: the ordered indexes of PR #185.


# Summary

PR #185 gives docdb unique and non-unique ordered indexes that every write maintains, but nothing reads
them. Every `find`, `update`, `delete` and `findAndModify` other than an `_id` point lookup scans the
whole collection, and every `sort` sorts the matches in memory. This addendum says how indexes start
being used to answer reads, and where that logic lives:

* the **`document` crate** gains *access paths*: bounds expressed as typed values, an index scan that
  fetches each document and checks that its index entry is still current, and the facts about the key
  encoding that a planner needs;
* **docdb** gains a *planner*: it turns a `docdb::Filter` and `SortSpec` into bounds, picks an access
  path, and runs the residual filter, sort, `skip`, `limit` and cursor logic on top.

The rule that decides the split is: **bounds are derived wherever the filter evaluator lives.** Today
that is docdb.

This amends the parent RFC's "Access paths: minimal planner and explain" section and its phase 3. The
rest of the parent RFC is unchanged.

# Motivation

## The problem

With #185, Axon's event store works and its unique indexes enforce what Axon relies on, but reads are
O(collection). The query shapes Axon's MongoDB extension is expected to issue, to be confirmed by capturing
the command log of the Axon sample app before any of this is built, are:

| Purpose | Filter | Sort | Limit |
|---|---|---|---|
| load an aggregate | `{aggregateIdentifier: X, sequenceNumber: {$gte: N}}` | `{sequenceNumber: 1}` | batch size |
| last sequence number / last snapshot | `{aggregateIdentifier: X}` | `{sequenceNumber: -1}` | 1 |
| stream events to processors | `{timestamp: {$gte: T}}` (plus tie handling) | `{timestamp: 1, sequenceNumber: 1}` | batch size |
| claim a token segment (`findAndModify`) | `{processorName: P, segment: S, $or: [...owner/timestamp...]}` | none | 1 |

Each has an index that would serve it (`uniqueAggregateIndex`, `orderedEventStreamIndex`, the token
store's unique index). Each is a full scan today, and the sorted ones also read every match into memory,
up to the 100 MiB sort cap.

## Why the parent RFC's split doesn't fit

The parent RFC put a protocol-neutral `Predicate`, `find` and a minimal planner in the crate, with "richer
planning above it". What was actually built is different. docdb has its own `Filter` (`src/docdb/filter.rs`)
and `SortSpec` (`src/docdb/sort.rs`) with MongoDB semantics, and the crate has no predicates at all.

Index bounds are only correct if they return a **superset** of what the filter evaluator accepts, and an
index only provides a sort if its order **equals** the sort comparator's. Both depend on details that are
specific to MongoDB:

* `null` matches a missing field;
* range operators match only values in the operand's type class;
* a field holding an array matches if the whole array matches or any element does;
* negations (`$ne`, `$nin`, `$not`, `$nor`) are the negation of that;
* arrays sort by their smallest element ascending and largest descending, and an empty array sorts below
  `null`.

A crate-level planner would need all of these as settings on a neutral `Predicate`. Getting any one of
them wrong silently loses results. That is the worst failure available, and with a single consumer there
is nothing to check a neutral design against. Keeping bounds next to the evaluator means one change and
one test suite whenever semantics change.

The crate must still own what only it knows: the key encoding, index state and multikey flags, and the
"stale entries allowed, readers verify" invariant. If docdb could read raw index entries, it could bypass
that invariant.

# Guide Implementation

## The layers

```
  docdb      filter.rs / sort.rs   — what matches, in what order (MongoDB semantics)
             plan.rs               — filter + sort → candidate access paths → chosen plan
             exec (crud.rs)        — residual filter, sort, skip, limit, projection, cursors, explain
        │
        ▼
  document   IndexBounds           — per-field intervals over values (not bytes)
             Collection::index_scan — bounds → byte ranges → entries → fetched, checked documents
             encoding contract     — documented order, public `encode_sort_key` for contract tests
        │
        ▼
  kv         Tx::new_range_iterator, Tx::get
```

## The concepts

**Interval / FieldBounds / IndexBounds.** An interval is a range of *values*, such as "numbers ≥ 5", "the
string `"abc"`" or "every value". `FieldBounds` is a sorted list of disjoint intervals for one index field.
`IndexBounds` holds one `FieldBounds` per index field. docdb speaks only in values, and the crate turns
them into byte ranges, including the complement for descending fields.

**Index scan.** `Collection::index_scan` walks the byte ranges and fetches each entry's document. It checks
that the entry's key is still among the keys the document produces now, and yields the document with its
position in the index. Stale entries never reach the caller. A document reached through more than one
entry (multikey) is yielded more than once; de-duplication belongs to the caller, because it has to span
`getMore` batches.

**Plan.** A docdb value: an access path (`IdLookup`, `CollScan` or `IndexScan { index, bounds }`) plus
the stages above it (filter, sort, skip, limit, projection). `explain` prints it.

**Residual.** The whole filter is always re-evaluated against every fetched document, not just the parts
the bounds left over. That is the parent RFC's "readers verify". It costs a filter evaluation per document
and makes a too-wide bound harmless.

## An example

`find({aggregateIdentifier: "A1", sequenceNumber: {$gte: 10}}).sort({sequenceNumber: 1}).limit(100)` with
the unique index `{aggregateIdentifier: 1, sequenceNumber: 1}`:

```
IndexScan  uniqueAggregateIndex
           aggregateIdentifier: ["A1", "A1"]
           sequenceNumber:      [10, end of numbers]
  → Filter  (whole filter)
  → Limit   100              sort provided by the index; scan stops after 100 matches
```

Keys examined: ≤ 100 plus stale entries. Documents examined: the same. Today the plan is a scan of every
event in the collection plus an in-memory sort of one aggregate's events.

The same query with `sort({sequenceNumber: -1}).limit(1)` cannot use index order, because `kv` iterators
only go forward. It still uses the index to narrow the scan to aggregate `A1`, then sorts that aggregate's
events in memory:

```
IndexScan  uniqueAggregateIndex  aggregateIdentifier: ["A1", "A1"], sequenceNumber: all
  → Filter → Sort {sequenceNumber: -1} → Limit 1
```

# Reference Implementation

## `document`: access paths

### Bounds

```rust
pub enum TypeClass { Missing, Null, Number, String, Document, Array, Binary, ObjectId, Boolean, DateTime, Timestamp }

pub enum Endpoint {
    Value { value: Value, inclusive: bool },
    StartOf(TypeClass),          // below every value of the class
    EndOf(TypeClass),            // above every value of the class
    Min,                         // below everything, including missing
    Max,
}
pub struct Interval { pub start: Endpoint, pub end: Endpoint }
pub struct FieldBounds(Vec<Interval>);      // ascending value order, disjoint; FieldBounds::all()
pub struct IndexBounds { pub fields: Vec<FieldBounds> }   // one per index field, in index order
```

* Endpoints are in **ascending value order** whatever the field's direction. For a descending field the
  crate reverses the interval list and complements the encoded endpoints. The scan then returns that field
  in descending order, and `IndexScan` reports the order it produces (below).
* `TypeClass` endpoints map to the encoding's type tags. They are how docdb says "numbers above 5" without
  knowing that numbers are tag `10`. With `missing_as_null` (which docdb always sets) no entry has class
  `Missing`.
* **Shape limit in this version.** Fields `0..k` may hold only point intervals, field `k` may hold any
  intervals, and fields after `k` must be `all()`. The byte ranges are the cross product of the point lists
  with field `k`'s intervals, capped at `MAX_RANGES` (proposed: 1,000). Bounds outside this shape, or over
  the cap, are an `Error::UnsupportedBounds`. The planner never asks for them: it widens trailing fields
  to `all()` first.
* Values that the encoding does not support (decimal128, regex, MinKey/MaxKey, …) cannot appear in an
  index, because #185 refuses writes that would index them. A bound endpoint with such a value is
  `UnsupportedBounds`. The planner does not produce one, because filter operands of those types fall back
  to `CollScan`.

### Index scan

```rust
pub struct IndexScanSpec {
    pub index: IndexId,
    pub bounds: IndexBounds,
    pub resume_after: Option<EntryPosition>,   // opaque; from a previous IndexHit
}

pub struct IndexHit {
    pub stored: Stored,
    pub position: EntryPosition,              // this entry's full key; resume point
}

pub struct ScanCounters { pub keys_examined: u64, pub docs_examined: u64, pub stale_skipped: u64 }

impl Collection {
    async fn index_scan(&self, tx: &dyn Tx, spec: IndexScanSpec) -> Result<IndexScan, Error>;
}
impl IndexScan {
    async fn next(&mut self) -> Result<Option<IndexHit>, Error>;
    fn counters(&self) -> ScanCounters;
    async fn close(self) -> Result<(), Error>;
}
```

For each entry in range order, `next`:

1. reads the owning document id: the key's suffix for a non-unique index, the value for a unique one;
2. `tx.get`s the record, and skips it if it is absent, expired, or of another record type;
3. re-extracts the document's keys for this index and **skips the entry unless its key is among them**;
4. yields the document.

Step 3 is stronger than the parent RFC's "re-evaluate the predicate". A stale entry can point at a
document that still matches the filter but now sits elsewhere in the index. Re-evaluating the filter would
accept it, and the document would come back out of order, or twice: once from its stale entry and once
from its current one. Within one snapshot every live document has exactly its current entries, so after
step 3 each document is yielded once per current key, in index order.

`index_scan` returns `Error::IndexNotReady` unless the index is `Ready` in `tx`'s snapshot.

**Why reads need no catalog gate.** A unique build is offline: it holds the write gate, its backfill
commits, and only then does the state become `Ready`. `drop_index` removes entries and definition in one
transaction (#185). So any snapshot in which an index is `Ready` holds all of its entries, and a snapshot
that no longer sees the definition doesn't use it. A non-unique build will need the same argument made
again if it ever goes online.

**Own writes.** `kv` promises read-your-writes for `Tx::get` only, not for iterators. An index scan inside
a write transaction does not see entries that transaction added or removed. Step 2's `tx.get` does see the
document's new version, so step 3 skips an entry made stale by the transaction itself. Write paths keep
their existing `touched` handling (below) to find documents the transaction changed.

### Encoding contract

The crate publishes its ordering as a documented, versioned contract (`index/encoding.rs`'s table), and
makes `encode_sort_key(&Value) -> Result<Vec<u8>, Unsupported>` public. It does **not** decide whether
its order matches any protocol's sort. docdb makes that decision and backs it with a property test (see
Testing).

One mismatch has to be fixed first. Encoding format 1 orders an embedded document field by field as
**name, then value** (the value's type tag first). `sort.rs` and MongoDB compare **type, then name, then
value**. For example, `{a: "x"}` sorts before `{b: 1}` in the index, and after it in `sort.rs`. Because
#185 is unmerged and format 1 data exists only in tests and local development, the proposal is to change format
1 in #185 itself: emit each field's type tag before its name. That avoids a format 2 and a rebuild. (Open
question below.)

### Not in this addendum

`IndexStats`, reverse scans, covered reads (entries holding values) and `_id` range scans over the record
keys. The parent RFC's `Collection::find` and `explain` are **withdrawn**. The parent's `Predicate` stays
reserved for in-crate uses (partial filters, `ArrayOp::Pull`) and is not used for planning.

## docdb: the planner

### Inputs

The `Filter`, the `SortSpec` (if any), `skip`, `limit`, `hint`, and the collection's index definitions as
read in the command's own transaction. Only `Ready` definitions are considered.

### 1. Normalise

Flatten nested top-level `$and`s into one list of conditions and group the conditions by path. `$or`,
`$nor` and `Not` contribute no bounds in this version. They remain in the residual (which is always the
whole filter).

### 2. Bounds per path

For a path and the conditions on it, in value order. "Multikey" means the candidate index's definition
has `multikey` set for that field.

| Condition | Intervals |
|---|---|
| `$eq` scalar `v` | point `v`. For `null`, point `null` (missing folds to null) |
| `$eq` embedded document `d` | point `d` |
| `$eq` array `A` | point `A` ∪ point `A[0]` if `A` is non-empty. The index stores elements, so a document equal to `A` is found through its first element; point `A` catches an element that is itself `A` |
| `$gt`/`$gte`/`$lt`/`$lte` `v` | from `v` to the end (or start) of `v`'s type class, inclusive as the operator says. A `null` operand stays within `Null` |
| two range conditions on one path | intersect them, **unless multikey**: `{s: {$gt: 5, $lt: 10}}` matches `{s: [1, 20]}`, which has no entry in (5, 10). On a multikey field use the first condition's interval only |
| `$in [v…]` | union of the `$eq` intervals of each value |
| `$exists: false` | point `null` (missing is keyed as null) |
| `$ne`, `$nin`, `$not`, `$exists: true` | no bounds (`all()`). The complements would be correct supersets but rarely selective. Deferred |
| several conditions, one with bounds | intersect, subject to the multikey rule |

Path semantics are unchanged: in both the filter and the index, `a.b` does not descend into an array at
`a` (the filter treats `a.b` as missing, the index refuses the document), so they agree. That this differs
from MongoDB is a separate question.

### 3. Candidates

For each `Ready` index, build `IndexBounds` from its fields in order:

* **equality prefix**: leading fields whose intervals are all points;
* **range field**: the first field after it that has any bound;
* every later field is `all()` (a residual covers any condition on it);
* **provides sort** if the sort keys are exactly the index fields after the equality prefix, in order,
  with the index's directions, and none of those fields is multikey. A sort whose directions are all the
  reverse of the index's would need a reverse scan, so it doesn't count in this version.

If the cross product exceeds `MAX_RANGES`, drop the range field, then the last equality field, until it
fits.

### 4. Choose

Discard candidates with no bounded field, unless a hint forces one. Order the rest lexicographically by:

1. equality prefix length, longer first;
2. has a range field;
3. provides sort;
4. unique with every field pinned (at most one match);
5. fewer fields;
6. lower index id, for determinism.

The existing `_id` scalar equality point read comes before all of these. With no candidate, `CollScan`.
The planner is rule-based and uses no statistics. The same filter shape against the same catalog always
gets the same plan.

### 5. Execute

```
access path → Filter (whole filter) → Sort (if not provided) → Skip → Limit → Project
```

* With the sort provided, or with no sort, the scan stops after `skip + limit` matches.
* With a sort not provided, the in-memory sort and its 100 MiB cap are unchanged. The difference is that
  fewer documents reach it.
* Multikey scans de-duplicate by document id (see Cursors).

### `hint`

`hint` is currently rejected on `find`, `update`, `delete` and `findAndModify`. This addendum accepts it on
`find` first:

* `{$natural: 1}` forces `CollScan`;
* an index name or key pattern forces that index, with `all()` bounds where no condition applies;
* an unknown index is an error whose code and message follow the papertrail research, to be confirmed.

`hint: {$natural: 1}` matters beyond clients: it is how every test gets a known-correct answer to compare
the planner's against.

### `explain`

`explain` wrapping `find` returns the chosen plan and the `ScanCounters` totals (`keysExamined`,
`docsExamined`, plus `nReturned`). The exact reply shape is an open question. The same counters are logged
at debug level for every planned read, and feed metrics.

## docdb: write paths

`update`, `delete` and `findAndModify` use the same planner to find their targets, with two rules that
exist today and must survive:

* **Collect the ids, then write.** Targets are read completely before the first write. Otherwise an
  update that moves a document forward in the index it is scanning (`{score: {$gte: 10}}` with
  `{$inc: {score: 10}}`) meets it again: the Halloween problem. `find_matches` already materialises its
  targets. Its results come back in id order, and that stays.
* **`touched` stays.** Index scans don't see the transaction's own writes, so documents written by earlier
  statements of the command are point-read and re-filtered exactly as `find_matches` does now. The scan
  skips touched ids.

`findAndModify` with a sort uses the same "provides sort" rule. This phase can land after reads.

## docdb: cursors

`CursorSource` gains

```rust
Index { plan: IndexPlan, resume_after: EntryPosition, seen: Option<HashSet<DocumentId>> }
```

Each `getMore` still reads from a fresh snapshot, resuming after the last position returned. Two things
change compared with resuming by `_id`, because index positions, unlike ids, move when a document changes:

* **Duplicates.** A document whose key moves *forward* between batches would be returned again. A
  multikey document is reached once per element. `cursor.rs` promises that no document is returned twice,
  so `seen` holds every id returned, for every index cursor. Its memory grows with the results returned,
  not with the collection. (Open question: keep this promise, or keep `seen` only for multikey indexes.)
* **Misses.** A document whose key moves *backward* past the cursor between batches is not returned, even
  if it matched in both snapshots. The `_id` cursor can't do this. MongoDB without a read snapshot has the
  same behaviour. (Open question.)
* **Index gone.** If the index is no longer `Ready` (dropped, and ids are never reused, so this is
  detectable), the `getMore` fails rather than re-planning. The code and message are an open question.

Sorted (in-memory) cursors are unchanged.

## Testing

* **Differential (Rust).** Generate collections, index sets and filters with property tests. The
  generator covers arrays (empty, nested, mixed types), null and missing, every numeric type including
  values near 2^53, embedded documents and every supported BSON type. For each query, the planned result
  must equal the `CollScan` result: as a set without a sort, and as a sequence with one. Sequence equality
  holds because the in-memory sort is stable over id order, and ties in an index are ordered by id.
* **Encoding contract (Rust, docdb).** For generated non-array values, `sort.rs`'s comparison must agree
  with `encode_sort_key` byte order, in both directions. This is what licenses "provides sort". It fails
  today on embedded documents (see Encoding contract).
* **Cursor anomalies (Rust).** Interleave updates that move documents forward and backward in an index
  with `getMore` batches. Assert no duplicates, and that every document that matched throughout and did
  not move backward is returned.
* **Integration (Deno).** A `test/docdb_planner_test.ts` that runs each query with and without
  `hint: {$natural: 1}`, compares the results, and asserts the `explain` plan and `docsExamined` bounds.
  Asserting work done, not wall time, keeps performance tests deterministic.
* **Workloads.** The Axon sample app (capture its command log first and turn the shapes into integration
  cases), then Agenda (`$or` plus a mixed-direction sort in `findAndModify`), ShedLock (upsert races on
  `_id`), NodeBB's sorted-set emulation (`$in` plus sort plus `skip`/`limit`) and YCSB workload E.

## Phasing

1. **Encoding fix** in #185 before it merges (if accepted).
2. **Reads.**
   - Crate: bounds, `index_scan` with the entry check, counters, public `encode_sort_key`.
   - docdb: planner for `find` over top-level `$and` of `$eq`/range/`$in`/`$exists: false`; no index sort
     (narrow, then sort in memory); `hint` on `find`; `explain`; index cursors.

   This is what Axon's reads need.
3. **Index-provided sort and limit pushdown** (forward only), once the encoding contract test passes.
4. **Write paths** through the planner, and `hint` on the write commands.
5. **Later:** `$or` as a union of index scans with de-duplication, reverse scans in `kv`, `IndexStats` and
   cost-based choice, and complement bounds for negations.

# Drawbacks

* **Departs from the parent RFC.** The crate no longer offers `find`/`explain`, and a future `FT.*`
  consumer will write its own planner or extract a shared one from docdb's.
* **The crate's API grows** (bounds, type classes, an encoding contract) and some encoding detail becomes
  public: the type-class ranges and `encode_sort_key`.
* **The entry check costs work.** Every index hit re-extracts keys for that index, on top of the record
  read and the filter re-evaluation. A record read per hit is unavoidable until covered reads.
* **Cursors become weaker** than the `_id` cursor's (misses on backward moves), and costlier (`seen`).
* **Rule-based choice** will sometimes pick a worse index than statistics would.
* **The planner can't use an index for `$or`, negations or descending sorts** in the first version.

# Rationale / Alternatives

* **Planner in the crate, as the parent RFC wrote.** It would need either docdb's `Filter` and sort
  comparison moved into the crate behind settings (MongoDB semantics in a shared crate, large churn), or a
  second evaluator that must agree with docdb's exactly, where any disagreement loses results. Worth
  revisiting if `FT.SEARCH` and docdb are ever meant to share one matching engine.
* **Planner in docdb with raw index scans.** Simpler crate, but docdb would have to implement the
  stale-entry rules and `Ready` checks itself. The invariant belongs to the crate that maintains it.
* **Re-evaluate the filter instead of checking the entry.** Not enough once index order or de-duplication
  matters: a stale entry for a still-matching document returns it out of order or twice.
* **Cost-based choice, or racing candidate plans (MongoDB's multi-planner).** Both are possible on top of
  this. Racing needs no statistics and suits an LSM store. Neither is needed until rules are seen to choose
  badly, and both make the chosen plan depend on data, which makes tests harder to reason about.
* **Hold one snapshot across `getMore`s.** It would remove the duplicates and misses, but it pins an LSM
  snapshot for as long as a client keeps a cursor open, up to the 10-minute idle timeout.

# Unresolved Questions

> **Open Question:** Fix the embedded-document ordering in encoding format 1 inside #185 before it
> merges (type tag before field name), or merge #185 as is and introduce format 2?

> **Open Question:** Order without a `sort`. Today it is `_id` order. MongoDB promises no order, but
> clients using `skip`/`limit` without a `sort` would get different documents once an index is used. Is
> `_id` order part of the contract? If it is, the planner can use an index without a sort only by sorting
> the matches by id in memory.

> **Open Question:** Cursor guarantees. Keep "no document is returned twice" for every index cursor (a
> `seen` set), or only for multikey ones? Is missing a document that moved backward between batches
> acceptable, given that MongoDB without snapshot reads does the same?

> **Open Question:** An index dropped between a `find` and its `getMore`: which error code and message,
> or should the cursor re-plan?

> **Open Question:** `explain`'s reply shape: how much of MongoDB's `queryPlanner`/`executionStats`
> structure clients and tools need.

> **Open Question:** Errors for an unknown or unusable `hint`, and whether `hint` on the write commands
> lands with phase 2 or phase 4.

> **Open Question:** `MAX_RANGES`. 1,000 is a guess; `$in` lists from real clients should set it.

> **Open Question:** Reverse scans in `kv` (the parent RFC's open question). Axon's "last event of an
> aggregate" queries are the first concrete need. Does SlateDB offer a reverse iterator that `kv` could
> expose, or must descending order come only from descending index fields?
