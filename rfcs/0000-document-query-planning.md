# Query planning: access paths in `document`, planning in `docdb`

Status: Draft

Authors:

* Chris Mowforth

Addendum to: "A document storage crate" (PR #154, `rfcs/0004-document-storage-crate.md` on that branch).
Builds on: the ordered indexes of #185, the index key order fixes of #186, and the `kv` iterator contract
and filter/encoding agreement tests of #187.

docdb is a clean-room implementation. Everything this addendum says about wire-visible behaviour comes from
`mongo/papertrail/research`, from decisions recorded here, or from experiments against Microsoft's
MIT-licensed DocumentDB (see Sources), or is left as an open question.


# Summary

#185 gives docdb unique and non-unique ordered indexes that every write maintains, but nothing reads them.
Every `find`, `update`, `delete` and `findAndModify` other than an `_id` point lookup scans the whole
collection, and every `sort` sorts the matches in memory. This addendum says how indexes start being used
to answer reads, and where that logic lives:

* the **`document` crate** gains *access paths*: bounds expressed as typed values, an index scan that
  fetches each document and checks that its index entry is still current, and the extraction and
  bounds helpers a planner needs to reason about a document's keys;
* **docdb** gains a *planner*: it turns a `docdb::Filter` and `SortSpec` into bounds, picks an access
  path, and runs the residual filter, sort, `skip`, `limit` and cursor logic on top.

The rule that decides the split is: **bounds are derived wherever the filter evaluator lives.** Today that
is docdb.

This amends the parent RFC's "Access paths: minimal planner and explain" section and its phase 3. The rest
of the parent RFC is unchanged.

# Motivation

## The problem

With #185, Axon's event store works and its unique indexes enforce what Axon relies on, but reads are
O(collection). See Workload: Axon for the shapes its MongoDB extension sends. Each of its frequent reads has
an index that would serve it (`uniqueAggregateIndex`, `orderedEventStreamIndex`, the token store's unique
index). Each is a full scan today, and the sorted ones also read every match into memory, up to the
100 MiB sort cap.

## Workload: Axon

Captured by running Axon 4.12.0 with its MongoDB extension (axon-mongo 4.12.0), unmodified, against docdb,
and recording every command the driver sent (see Sources). The run had 5 aggregates of 65 events each, with
snapshots every 25 events, two tracking processors of two segments each and a saga per transfer; the counts
below are from it. A second run added a dead-letter queue. Every filter Axon builds with the driver's
`Filters.and` arrives as an explicit top-level `$and`, which Normalise flattens. Event timestamps are
ISO-8601 strings; token timestamps are epoch milliseconds.

| Purpose (Axon method) | Command | Filter | Sort, limit | Count | Plan |
|---|---|---|---|---|---|
| append events | `insert` | | | 325 | |
| load an aggregate (`findDomainEvents`) | `find` | `$and: [{aggregateIdentifier: X}, {sequenceNumber: {$gte: N}}]` | `{sequenceNumber: 1}`, batch 100 | 331 | `uniqueAggregateIndex`, sort provided |
| read its snapshot (`findSnapshots`) | `find` on snapshots | `{aggregateIdentifier: X}` | `{sequenceNumber: -1}` | 331 | `uniqueAggregateIndex` read backward, sort provided |
| store a snapshot (`appendSnapshot`) | `findAndModify` upsert | `{aggregateIdentifier: X}` | | 10 | `uniqueAggregateIndex` |
| prune snapshots (`deleteSnapshots`) | `delete`, many | `$and: [{aggregateIdentifier: X}, {sequenceNumber: {$lt: N}}]` | | 10 | `uniqueAggregateIndex` |
| stream to processors (`findTrackedEvents`) | `find` | `$and: [{timestamp: {$gte: T}}, {eventIdentifier: {$nin: [...]}}]` | `{timestamp: 1, sequenceNumber: 1}`, batch 100 | 456 | `orderedEventStreamIndex`, sort provided |
| stream from the tail (`findTrackedEvents`, no token) | `find` | `{}` | as above | 4 | see below |
| tail token (`createTailToken`) | `find` | `{}` | `{timestamp: 1}`, limit 1 | 1 | see below |
| last sequence number (`lastSequenceNumberFor`) | `find` | `{aggregateIdentifier: X}` | `{sequenceNumber: -1}`, limit 1 | 1 | `uniqueAggregateIndex` read backward, sort provided: one key (see Reverse scans) |
| claim a segment (`fetchToken`, `storeToken`) | `findAndModify`, `update` | `$and: [{processorName: P}, {segment: S}, {$or: [{owner: N}, {owner: null}, {timestamp: {$lt: T}}]}]` | | 355 | token index, both fields points |
| extend or release a claim | `update` | `$and: [{processorName: P}, {segment: S}, {owner: N}]` | | 346 | token index, both fields points |
| list segments (`fetchSegments`, `fetchAvailableSegments`) | `find` | `{processorName: P}`, or with the claim `$or` | `{segment: 1}` | 8 | token index, sort provided |
| find sagas by association (`findSagas`) | `find` | `{sagaType: T, associations: {key: K, value: V}}` | | 40 | `CollScan`: Axon creates no saga index |
| load, delete a saga | `find` limit 1, `findAndModify` remove | `{sagaIdentifier: I}` | | 20 | `CollScan` |
| dead letters (`MongoSequencedDeadLetterQueue`) | `aggregate` (observed), `distinct` (in its source) | | | | not implemented: a processor with the queue handles no events |

The two reads with an empty filter were full scans with an in-memory sort of the whole event store, so a
processor starting from the tail (a new processor, a replay or a reset) failed once the store's documents
exceeded the sort cap: observed with 110 MB of events, where both reads failed with
`QueryExceededMemoryLimitNoDiskUseAllowed`, and with a `hint` of the index the same read took 7 ms. An index
that only provides the sort is now a candidate (see Choose).

## Why the parent RFC's split doesn't fit

The parent RFC put a protocol-neutral `Predicate`, `find` and a minimal planner in the crate, with "richer
planning above it". What was actually built is different. docdb has its own `Filter` (`src/docdb/filter.rs`)
and `SortSpec` (`src/docdb/sort.rs`), and the crate has no predicates at all.

Index bounds are only correct if they return a **superset** of what the filter evaluator accepts, and an
index only provides a sort if its order **equals** the sort comparator's. Both depend on details that are
specific to docdb's semantics:

* `null` matches a missing field;
* range operators match only values in the operand's type class;
* a field holding an array matches if the whole array matches or any element does;
* negations (`$ne`, `$nin`, `$not`, `$nor`) are the negation of that;
* arrays sort by their smallest element ascending and largest descending, and an empty array sorts as
  `null`;
* NaN is in a range only if the range's bound is NaN.

A crate-level planner would need all of these as settings on a neutral `Predicate`. Getting any one of
them wrong silently loses results, and with a single consumer there is nothing to check a neutral design
against. Keeping bounds next to the evaluator means one change and one test suite whenever semantics
change.

The crate must still own what only it knows: the key encoding, index state and multikey flags, and the
"stale entries allowed, readers verify" invariant. If docdb could read raw index entries, it could bypass
that invariant.

## What is already in place

Three pieces this design depends on landed ahead of the planner:

* **Index order equals sort order** (#186). The encoding orders embedded documents by type, then name,
  then value; binary data by length, then subtype, then bytes; and a field holding an empty array gets
  the entry of `null`, which it sorts as. docdb tests compare the encoding with `sort.rs` over generated
  values, and read a multikey index in key order against `SortSpec`.
* **Filter comparisons equal index comparisons** (#187). Encodings are equal exactly when the filter's
  `values_equal` says so, order as `compare_scalars` does, and each type class `compare_scalars` orders is
  one unbroken run of encodings.
* **`kv` iterators** (#187). An iterator is a view of its transaction as of the iterator's creation: the
  snapshot plus the transaction's own writes up to then, and none after. This is a stated, tested
  guarantee of both backends.

# Guide Implementation

## The layers

```
  docdb      filter.rs / sort.rs   — what matches, in what order
             plan.rs               — filter + sort → candidate access paths → chosen plan
             exec (crud.rs)        — residual filter, sort, skip, limit, projection, cursors
        │
        ▼
  document   IndexBounds           — per-field intervals over values (not bytes)
             Collection::index_scan — bounds → byte ranges → entries → fetched, checked documents
             keys_in_bounds        — a document's keys for an index, restricted to bounds
        │
        ▼
  kv         Tx::new_range_iterator, Tx::get
```

## The concepts

**Interval / FieldBounds / IndexBounds.** An interval is a range of *values*, such as "numbers ≥ 5", "the
string `"abc"`" or "every value". `FieldBounds` is a sorted list of disjoint intervals for one index field.
`IndexBounds` holds one `FieldBounds` per index field. docdb speaks only in values, and the crate turns them
into byte ranges, including the complement for descending fields.

**Index scan.** `Collection::index_scan` walks the byte ranges and fetches each entry's document. It checks
that the entry's key is still among the keys the document produces now, and yields each document **once,
at its first key within the bounds**. Stale entries never reach the caller, and a multikey document is
not repeated, without any per-cursor memory (see below).

**Plan.** A docdb value: an access path (`IdLookup`, `CollScan` or `IndexScan { index, bounds }`) plus the
stages above it (filter, sort, skip, limit, projection).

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

The same query with `sort({sequenceNumber: -1}).limit(1)` reads the same bounds backward (see Reverse
scans), so it examines one key:

```
IndexScan  uniqueAggregateIndex, backward
           aggregateIdentifier: ["A1", "A1"]
           sequenceNumber:      [10, end of numbers]
  → Filter → Limit 1          sort provided by the index read backward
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
    Min,                         // below everything
    Max,
}
pub struct Interval { pub start: Endpoint, pub end: Endpoint }
pub struct FieldBounds(Vec<Interval>);      // ascending value order, disjoint; FieldBounds::all()
pub struct IndexBounds { pub fields: Vec<FieldBounds> }   // one per index field, in index order
```

* Endpoints are in **ascending value order** whatever the field's direction. For a descending field the
  crate reverses the interval list and complements the encoded endpoints. The scan then returns that field
  in descending order.
* `TypeClass` endpoints map to the encoding's type tags. They are how docdb says "numbers above 5" without
  knowing that numbers are tag `10`. #187's tests guarantee each class docdb's range operators use is one
  unbroken run. With `missing_as_null` (which docdb always sets) no entry has class `Missing`.
* **Shape in this version.** Each field's bounds are a list of intervals, not one interval. Fields `0..k`
  may hold only point intervals (several, from `$in`), field `k` may hold any intervals, and fields after
  `k` must be `all()`. The scan walks the cross product of the point lists with field `k`'s intervals, one
  byte range each. Bounds outside this shape are an `Error::UnsupportedBounds`; the planner doesn't ask for
  them.
* **Widening, never truncating.** Bounds may only ever be widened (a field replaced by `all()`, which is a
  superset), never cut short: a scan that stops early or skips ranges would miss matching documents. The
  number of ranges is therefore not capped in this version. A very large cross product (a long `$in` on
  each of two fields, say) makes a long but correct scan. Taming such queries belongs to a future cost
  model (see Pathological queries).
* Values that the encoding does not support (decimal128, regex, MinKey/MaxKey, …) cannot appear in an
  index, because #185 refuses writes that would index them. A bound endpoint with such a value is
  `UnsupportedBounds`. The planner does not produce one, because filter operands of those types fall back
  to `CollScan`.

### Keys within bounds

```rust
/// The document's entry keys for `def` (as extraction produces them), restricted to `bounds`, ascending.
pub fn keys_in_bounds(def: &IndexDefinition, bounds: &IndexBounds, doc: &Document) -> Result<Vec<EntryKey>, IndexError>;
```

This is what the scan's entry check and de-duplication use. It is public because cursors need it too:
it lets a cursor work out a document's position in an index's order from the definition alone, even
after the index has been dropped (see Cursors).

### Index scan

```rust
pub struct IndexScanSpec {
    pub index: IndexId,
    pub bounds: IndexBounds,
    pub resume_after: Option<EntryPosition>,   // opaque; from a previous IndexHit
    pub direction: ScanDirection,              // Forward (default) or Backward
}

pub struct IndexHit {
    pub stored: Stored,
    pub position: EntryPosition,              // this entry's full key (key and id); resume point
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

For each entry in range order (descending for a `Backward` scan: the ranges last first, each read with
`kv`'s reverse range iterator), `next`:

1. reads the owning document id, the entry key's suffix;
2. `tx.get`s the record, and skips it if it is absent, expired, or of another record type;
3. computes `keys_in_bounds` for the document and **skips the entry unless its key is the first of
   them** (the last, for a `Backward` scan: the first met in scan order);
4. yields the document.

Step 3 does two jobs:

* **Stale entries.** If the entry's key isn't among the document's current keys, the entry is stale and
  is skipped. Re-evaluating the filter would not be enough: a stale entry can point at a document that
  still matches but now sits elsewhere in the index, so it would come back out of order or twice.
* **Multikey de-duplication without memory.** A multikey document has one entry per distinct element
  within the bounds. Only the first is yielded, which is also the entry that gives the sort order #186
  tests: ascending, the smallest element; descending, the largest. No set of seen ids is needed.

Within one snapshot every live document is therefore yielded exactly once, at its first in-bounds key in
scan order, in index order or its reverse. Read backward, a multikey document is met at its largest
element, which is the element a descending sort orders it by. Documents with equal keys in a non-unique
index are met in ascending id order forward and descending id order backward (and so in a unique one, whose
entries may share a key where the documents don't clash: see the array paths RFC's "Unique indexes"). A backward scan resumes before `resume_after`.

`index_scan` returns `Error::IndexNotReady` unless the index is `Ready` in `tx`'s snapshot.

**Why reads need no catalog gate.** An index build is offline: it holds the write gate, its backfill
commits, and only then does the state become `Ready`. `drop_index` removes entries and definition in one
transaction. So any snapshot in which an index is `Ready` holds all of its entries, and a snapshot that no
longer sees the definition doesn't use it. If builds ever go online, this argument must be made again.

**Own writes.** By #187's contract an index scan inside a write transaction sees the entries that
transaction wrote before the scan was opened, and none that it writes while the scan is open. So a single
scan that updates what it finds cannot meet its own updates.

### Encoding contract

The crate documents its ordering in `index/encoding.rs` and exposes
`encode_value`. It does not decide whether its order matches any protocol's sort; docdb does, and
#186/#187's tests hold it to that.

### Not in this addendum

`IndexStats`, covered reads (entries holding values) and `_id` range scans over the record keys. The parent
RFC's `Collection::find` and `explain` are **withdrawn**. The parent's `Predicate` stays reserved for
in-crate uses (partial filters, `ArrayOp::Pull`) and is not used for planning.

## docdb: the planner

### Inputs

The `Filter`, the `SortSpec` (if any), `skip`, `limit`, `hint` (if any), and the collection's index
definitions as read in the command's own transaction. Only `Ready` definitions are considered. With a
`hint`, steps 3 and 4 are skipped for the hinted index (see `hint`).

### 1. Normalise

Flatten nested top-level `$and`s into one list of conditions and group the conditions by path. `$nor` and
`Not` contribute no bounds. An `$or` in the top-level conjunction contributes no bounds to a single index,
but may be planned as a union (see "`$or` as a union of index scans"). All of them remain in the residual
(which is always the whole filter).

### 2. Bounds per path

For a path and the conditions on it, in value order. "Multikey" means the candidate index's definition
has `multikey` set for that field.

| Condition | Intervals |
|---|---|
| `$eq` scalar `v` | point `v`. For `null`, point `null` (missing folds to null) |
| `$eq` embedded document `d` | point `d` |
| `$eq` empty array `[]` | point `null` (a field holding `[]`) ∪ point `[]` (an element that is `[]`, as in `[[]]`) |
| `$eq` non-empty array `A` | point `A[0]` (a field holding `A` has an entry for each element) ∪ point `A` (an element that is `A`). On a path ending in a numeric segment, also point `null` (an array taken by position) |
| `$gt`/`$gte`/`$lt`/`$lte` `v` | from `v` to the end (or start) of `v`'s type class, inclusive as the operator says. A `null` operand stays within `Null`. Number ranges leave out NaN, and a NaN bound is the point NaN if inclusive, else nothing |
| two range conditions on one path | intersect them, **unless multikey**: `{s: {$gt: 5, $lt: 10}}` matches `{s: [1, 20]}`, which has no entry in (5, 10). On a multikey field use the first condition's interval only |
| `$in [v…]` | union of the `$eq` intervals of each value |
| `$exists: false` | point `null` (missing is keyed as null) |
| `$ne`, `$nin`, `$not`, `$exists: true` | no bounds (`all()`). The complements would be correct supersets but rarely selective. Deferred |
| several conditions, one with bounds | intersect, subject to the multikey rule |

### 3. Candidates

For each `Ready` index, build `IndexBounds` from its fields in order:

* **equality prefix**: leading fields whose intervals are all points;
* **range field**: the first field after it that has any bound;
* every later field is `all()` (a residual covers any condition on it);
* **provides sort** if the sort keys are exactly the index fields after the equality prefix, in order,
  either all with the index's directions (read forward) or all with the reverse of them (read backward),
  and, for each multikey field among them, the bounds on that field are `all()`. (With a narrower bound, a
  multikey document's first in-bounds key may not be the element it sorts by: under `{a: {$gte: 5}}` the
  document `{a: [1, 10]}` is first met at 10 but sorts by 1.) A sort that mixes the two is not provided.
  See Reverse scans.

### 4. Choose

Discard candidates with no bounded field, unless they provide the sort. Order the rest lexicographically
by:

1. equality prefix length, longer first;
2. has a range field;
3. provides sort;
4. unique with every field pinned (at most one match);
5. read forward (between two that provide the sort, one forward and one backward);
6. fewer fields;
7. lower index id, for determinism.

The existing `_id` scalar equality point read comes before all of these. With no candidate, `CollScan`.
The planner is rule-based and uses no statistics. The same filter shape against the same catalog always
gets the same plan.

**Decision:** an index whose order is the sort's is used even if the filter bounds none of its fields. It
is scanned whole, with or without a `limit`, and ranks below every candidate with a bounded field (which
has an equality prefix or a range field). Without it the read is every record sorted in memory, which
reads the same documents, can't stop at a `limit`, and fails past the sort cap: Axon's reads from the tail
of its event stream (see Workload: Axon) hit exactly that. DocumentDB 1.2.0 uses such an index only with
a `limit` (S02, S05) and otherwise sorts every match (S01, S03, S04): observations in
`mongo/papertrail/experiments/DocumentDB/results/2026-12-05-pg17-1.2.0`. Invar uses it without a limit
too, because its sorts are capped in memory.

### 5. Execute

```
access path → Filter (whole filter) → Sort (if not provided) → Skip → Limit → Project
```

* With the sort provided, or with no sort, the scan stops after `skip + limit` matches.
* With a sort not provided, the in-memory sort and its 100 MiB cap are unchanged. The difference is that
  fewer documents reach it.

### Order without a sort

**Decision:** a `find` without a `sort` guarantees no order. Today it returns `_id` order; once the planner
lands it returns whatever order the access path produces, and `skip`/`limit` without a `sort` may select
different documents than before. Tests that rely on `_id` order without a `sort` must add one.

**Decision:** the same holds for writes that change one document. An `update` with `multi: false`, a
`delete` with `limit: 1`, and a `findAndModify` without a `sort` change the first match their access path
yields, which with an index need not be the match with the lowest `_id`. The read stops at that match.

### `hint`

**Decision:** `hint` forces the access path. The planner does not second-guess it. Its forms and errors
on `find` are DocumentDB's, adopted openly: the cases cited below (H.., X..) are observations of
DocumentDB 1.2.0 in `mongo/papertrail/experiments/DocumentDB/results/2026-12-04-pg17-1.2.0`.

* **Forms.** A string is an index's name. A document is an index's key, matched exactly, directions
  included (X03). This is how `dropIndexes` already names indexes (#185).
* **The hinted index** is used with whatever bounds the filter gives its fields, and `all()` for the rest,
  so a hint the filter doesn't constrain scans the whole index (H05). Results are the same as without the
  hint (R01–R04): the residual is the whole filter, so only the work done differs. A hinted index provides
  the sort only by the usual rule; otherwise the matches are sorted in memory (H10, H11).
* **`_id_`**, by name or as `{_id: 1}` (H06, H07), is the record store: Invar keeps records in `_id`
  order, so it is the `_id` index `listIndexes` reports. Bounds on `_id` narrow it.
* **`{$natural: <value>}`** forces a scan of the record store with no index. Any value is accepted
  (X12). `-1` doesn't need a reverse scan: without a sort, no order is promised (see Order without a
  sort).
* **Errors**, as DocumentDB returns them:

  | Hint | Reply | Cases |
  |---|---|---|
  | Neither a string nor a document | code 14 `TypeMismatch`, `The BSON field 'hint' has an incorrect type '<type>'; it should be of type 'string'.` | X04–X06, X09 |
  | Names no `Ready` index; the empty string; the empty document; `$natural` with other fields | code 2 `BadValue`, `index specified by index hint is not found: hint provided does not correspond to an existing index` | X01–X03, X07, X08, X14 |
  | Any valid form, on a collection that doesn't exist | not an error: no documents | X11 |

  The type is checked when the command is parsed, so a wrong type is an error even on a collection that
  doesn't exist (X13). An index that is still being built counts as not existing; DocumentDB can't show
  this, so it's Invar's own rule, following "only `Ready` definitions are considered".
* **`$natural` sort.** DocumentDB rejects a `$natural` sort with a non-`$natural` hint (X10). Invar rejects
  every `$natural` sort already (`sort.rs`), and keeps doing so. If it supports one later, it adopts X10's
  error.
* **`update`, `delete` and `findAndModify`.** **Decision:** their `hint` follows `find`'s rules: it
  forces the access path used to find the targets, and a bad hint fails with `find`'s errors. This
  departs from DocumentDB on purpose: there, `update` and `delete` accept any hint, including one naming
  no index or of the wrong type, and apply the statement anyway (W02, W03, W09, W10); `findAndModify`
  checks only the type, with its own error (code 9 `FailedToParse`), and accepts a hint naming no index
  (W04, W11). Invar fails loudly instead.
* **Phasing.** `find` gets `hint` first. Until the write-path phase, a `hint` on `update`, `delete` or
  `findAndModify` stays rejected as unsupported, as it is today. Invar has no `count`, `aggregate` or
  `distinct`; when it does, they take `find`'s errors (W05, W06).

### `explain`

**Decision:** `explain` reports what kind of scan ran and which index it used, in the shape observed on
DocumentDB 1.2.0 (cases E.., in the same results):

* **What can be explained:** `find`. Explaining `update`, `delete` or `findAndModify` fails with code 2
  `BadValue`, `Unrecognized explain command.`, as on DocumentDB (W07, W08, E10). Explaining any other
  command fails the same way; that part is Invar's own rule.
* **Verbosity:** `queryPlanner` when omitted (E13), `executionStats`, and `allPlansExecution`, which gives
  the same as `executionStats` (E08) because only one plan is considered. An unknown verbosity is accepted
  and treated as `queryPlanner` (E09).
* **Reply:** `explainVersion: 2`, `queryPlanner` with `namespace` and `winningPlan`, `executionStats` at
  those verbosities, and `ok`.
* **`winningPlan`** is a tree of stages: `{stage, inputStage}`, or `inputStages` for `OR`. From leaf up:

  | Access path | Stages | Cases |
  |---|---|---|
  | `_id` point read, or the record store narrowed by `_id` bounds or a hint of `_id_` | `FETCH <- IXSCAN(_id_)` | E01, H06 |
  | Index scan | `FETCH <- IXSCAN(<name>)` | H01, E05 |
  | Record store, not narrowed (no usable index, or a `$natural` hint) | `COLLSCAN` | see below |
  | In-memory sort above the access path | `SORT` with `sortKey` | E03, H11 |
  | A `limit` (with or without `skip`) | `LIMIT` on top; no stage for `skip` | E04, H10 |
  | `$or` as a union (phase 3) | `OR` above one `IXSCAN` per branch | E06 |

  `IXSCAN` reports `indexName`, `direction` (`"Forward"`, or `"Backward"` for an index read backward), and
  `indexUsage` with `isMultiKey` and `bounds` (one human-readable string, not meant to be parsed; its
  notation is settled in implementation).

  **Departing from DocumentDB 1.2.0:** it reports `direction: "Forward"` on an index it reads backward,
  and shows the reversal only in an internal filter field (R03). Invar reports `"Backward"`.

  **Decision, departing from DocumentDB 1.2.0:** it never reports `COLLSCAN`. A scan with no usable index,
  or with a `$natural` hint, shows as `IXSCAN(_id_)` (E02, E11, H08, H09). Invar reports `COLLSCAN`, as
  DocumentDB 0.104 did (pilot), because it is clearer: it tells the user no index helped.
* **`executionStats`:** `nReturned`, `executionTimeMillis`, `totalKeysExamined`, `totalDocsExamined`, and
  `executionStages`, the same tree with `nReturned` per stage and `totalKeysExamined` on `IXSCAN` (E07),
  from `ScanCounters`.

DocumentDB also reports `command` (as a string in its own format), `currentDateTime`, cost estimates,
filter conditions per stage and storage counters. Invar does not reproduce them.

### Observability

The `ScanCounters` totals, the chosen plan and its reason are also logged at debug level for every planned
read and feed metrics.

### Pathological queries

The planner chooses an access path but nothing bounds the total work a query may do: a long `$in` on two
fields, a filter no index helps on a large collection, or a sort over many matches. **To do later, not in
this version:** a cost function over the whole execution (ranges, keys and documents examined, sort
memory) used both to choose between plans and to refuse or limit pathological ones. Until then the only
limit is the existing sort memory cap.

## docdb: write paths

`update`, `delete` and `findAndModify` use the same planner to find their targets.

* **Within one scan**, #187's iterator contract means updates the command makes are invisible to the scan
  that found them, so a document moved forward in the index is not met again.
* **Across scans** the contract makes the transaction's earlier writes visible to later ones. A command
  that runs several statements (each with its own scan) in one transaction therefore sees its earlier
  statements' writes. `find_matches`' current workaround (point-reading the ids written so far, because
  scans weren't trusted to show them) becomes redundant and is removed when this path moves to the
  planner. Whether a later statement should match a document an earlier one changed is the existing
  behaviour and doesn't change.
* Today `find_matches` reads all targets before the first write and returns them in id order. Index-driven
  targets keep that: collected, then written in id order. A statement that changes one document takes the
  first match the access path yields (see Order without a sort).

`findAndModify` with a sort uses the same "provides sort" rule. This phase can land after reads.

## docdb: cursors

`CursorSource` gains

```rust
Index {
    plan: IndexPlan,                     // index id, its definition (copied), bounds, sort
    resume_after: EntryPosition,         // last entry returned: key and id
}
```

Each `getMore` reads from a fresh snapshot and resumes after `resume_after`. No set of returned ids is kept.

**Decision: documents that change between batches.** A document whose key in the index moves *backward*
past the cursor between batches (against the scan's direction) is not returned. One that moves *forward*
past the cursor is returned again. Both are accepted; neither needs per-cursor memory. A document that doesn't change is returned
exactly once (see the index scan's step 3).

### Index dropped between batches: re-plan

**Decision:** if a `getMore` finds that its index is no longer `Ready` (ids are never reused, so this is
detectable), it re-plans instead of failing. What makes this tractable is that the cursor's position does
not depend on the index's entries, only on its definition:

* The cursor copied the `IndexDefinition` and bounds when it was created. For any document,
  `keys_in_bounds(def, bounds, doc)` gives its first in-bounds key, computed from the document alone.
  Comparing `(that key, id)` with `resume_after` says whether the document is at or before the cursor's
  position, which is exactly whether it would have been returned already. A document with no key in the
  bounds, or one the old definition can't extract (written after the drop, say, with parallel arrays),
  can't have been returned by the old plan and counts as after the position.
* The `getMore` re-plans the original filter and sort against the current catalog and resumes from the
  start of the new plan, skipping every document at or before the old position by that comparison.

The new plan's order depends on whether the `find` had a sort:

* **No sort.** Any order is allowed, so the new plan's own order is used. The cursor now holds the new
  plan, its own resume position, and the old position as an extra skip condition. Each further drop adds
  one condition; their number is bounded by the number of drops.
* **A sort the dropped index provided.** The remaining documents must still come in sort order. If another
  index provides the sort, it is used with the old position as the skip condition. Otherwise the remaining
  matches are read, filtered by the skip condition, and sorted in memory, as a sorted `find` is today. This
  can fail with the existing 100 MiB sort cap even though the original `find` did not, because it no
  longer has an index to sort with.

This costs one extraction per examined document on re-planned cursors, plus a copy of the definition and
bounds per index cursor. It needs no state that a `getMore` does not already have.

Sorted (in-memory) cursors and `_id`-order scan cursors are unchanged: neither depends on an index.

## docdb: `$or` as a union of index scans

An `$or` can be answered by scanning one index per branch and combining the results, where no single index
narrows the read as well.

**Which `$or`.** Only an `$or` in the top-level conjunction (nested `$and`s flattened), as in
`{x: 5, $or: [{a: 1}, {b: 2}]}`. An `$or` inside a branch, or under `$nor` or `$not`, contributes no bounds.

**Branches.** Each branch is planned as if it were a filter of its own: its own conditions plus every
condition of the conjunction outside the `$or`. The bounds are a superset of what the branch matches, so
together the branches cover every document the whole filter matches. A branch with an `_id` equality on a
scalar is a point read of that record; otherwise it takes its best index by the usual ranking (with no
sort). If any branch has no index with a bounded field, the `$or` can't be a union.

**Decision: when a union is chosen.** By the fixed rules, not by cost. A branch ranks by its equality prefix,
then whether it has a range field; an `_id` point read ranks above every index. The union ranks as its
weakest branch, and providing a sort counts against it (a union never provides one). The union is used only
if it ranks strictly above the best single-index plan by (equality prefix, range field, provides sort); a
tie goes to the single index, which is one scan. If the conjunction has several `$or`s, the one whose union
ranks highest is considered. Without statistics the planner can't see that the conditions outside the `$or`
are selective and the branches aren't; that waits for the cost function (see Pathological queries). A
`hint` always forces one access path, never a union.

**Decision: each document once, with no set of seen ids.** Branches are scanned in order. A document found
by a later branch is skipped if an earlier branch would have yielded it: for an index branch, if the
document has a key within that branch's bounds (computed from the document, as `keys_in_bounds` does); for a
point read, if it is that record. Within one snapshot this returns each matching document exactly once,
because a branch's scan yields every document with a key in its bounds (see Index scan). It costs one key
extraction per earlier index branch per document found.

**Order, sort and limit.** Without a sort the order is branch by branch, each in its own index order. A union
never provides a sort: with one, the matches are sorted in memory. `limit` stops the union like any other
read.

**Cursors.** A union cursor resumes at a branch and a position within it. Between batches the same rules as
for one index apply, per branch: a document that moves may be missed or repeated. If any branch's index is
dropped or becomes multikey, the cursor re-plans. Everything the old plan returned is then skipped: all of
each finished branch (a document with a key in its bounds, or the record it read) and the current branch up
to its position.

**`explain`.** As DocumentDB 1.2.0 reports a union (E06): `FETCH` over an `OR` stage whose `inputStages` hold
one `IXSCAN` per branch, in branch order (`IXSCAN(_id_)` for a point read). With `executionStats`, each
`IXSCAN` reports its own `nReturned` (before de-duplication) and `totalKeysExamined`, and `OR` reports the
documents left after de-duplication.

**Writes.** `update`, `delete` and `findAndModify` plan their targets the same way, so they use unions too.

## Dotted paths through arrays

**Decision: not in this version.** Today, in a path `a.b` where `a` holds an array, the filter treats
`a.b` as missing, the sort does too, and index extraction refuses the document (`ArrayInPath`). These
agree, so the planner is correct for the subset it supports.

docdb will need to traverse arrays in dotted paths. When it does, the traversal rule must be **one shared
abstraction** used everywhere a path is resolved: filtering, sorting, projection, update operators, index
extraction (unique indexes included, since what counts as a duplicate depends on it), and the planner's
multikey reasoning. Changing it in some of these places and not others would make index reads disagree
with the filter, which loses results. The parent RFC's resolver with provenance (`resolve` returning
`ConcretePath`s) is the intended home.

## Reverse scans

A sort whose directions are all the reverse of an index's is provided by reading the index backward.
`kv` has `Tx::new_range_iterator_rev`: the same keys as the forward range iterator, and the same view
of the transaction's own writes (those made before it was created), in descending key order. SlateDB
offers this as a scan with `IterationOrder::Descending`, which it also applies to the transaction's
uncommitted writes; Fjall's transactional range is a double-ended iterator over the same merged view, read
from the back. Both backends test it, with and without the transaction's own writes.

The planner treats "all directions reversed" as providing the sort (see Candidates), and an index scan,
an index cursor and `explain` carry the direction. Read forward and backward, the same index yields the
same documents; a candidate ranks the same either way, except that forward is preferred when nothing else
separates two (Choose). A `$or` union's branches are read forward: a union never provides a sort.

**Decision: ties are in no promised order.** Documents that tie on the sort come back in ascending id order
from an in-memory sort or an index read forward, and in descending id order from an index read backward.
No order among ties is promised, so `skip` and `limit` over ties may select different documents depending
on the plan. The differential and integration tests compare results by tie group, and check that `skip`
and `limit` take a slice of the plan's own order.

Axon's `lastSequenceNumberFor` is such a query: `{aggregateIdentifier: X}` sorted by `{sequenceNumber: -1}`
with a limit of 1. Before reverse scans it read all of the aggregate's events to return its last; it now
examines one key and one document. Its snapshot read has the same shape. DocumentDB 1.2.0 reads an index
backwards for a reversed sort with no filter and a limit (R03), but sorts in memory for Axon's shape (R01):
Invar reads backward for both.

## Testing

* **Differential (Rust).** Generate collections, index sets and filters, using the value generator in
  `src/docdb/test_values.rs` plus arrays (empty, nested, mixed types) and null/missing. For each query,
  the planned result must equal the result of the same query planned as `CollScan` (an internal planner
  option, not a wire feature): as a set without a sort, and as a sequence with one. Sequence equality holds
  for forward reads because the in-memory sort is stable over id order, and ties in an index read forward
  are ordered by id. A plan read backward is compared by tie group, and its page by `skip` and `limit` must
  be the slice of its whole result (see Reverse scans).
* **Cursors (Rust).** Interleave updates that move documents forward and backward in an index with
  `getMore` batches. Assert that every document that matched throughout and did not move is returned
  exactly once, and that nothing is returned that never matched. Drop the index between batches, with and
  without a sort, and assert the same.
* **Integration (Deno).** Each case runs its queries with and without a `hint`, and against an unindexed
  copy of the collection, and compares results. `explain` asserts the plan and the keys and documents
  examined, not wall time.
* **Behaviour against DocumentDB.** Where semantics are unclear, an experiment in
  `mongo/papertrail/experiments/DocumentDB` runs the commands against DocumentDB and records the replies.
  The integration tests then assert the behaviour Invar adopts. Each conclusion is recorded with its
  source (see Sources).
* **Workloads.** Axon: its command log was captured (see Workload: Axon) and each family of its commands
  is an integration case in `test/docdb_axon_test.ts`, which asserts the plans and compares results with a
  scan of the records. The harness that ran Axon and captured the log is in
  `mongo/papertrail/workloads/axon`. Other candidate workloads need checking against the clean-room rule:
  run as unmodified clients, without reading code that isn't Apache-licensed.

## Phasing

1. **Reads.**
   - Crate: bounds, `keys_in_bounds`, `index_scan` with the entry check and de-duplication, counters.
   - docdb: planner for `find` over top-level `$and` of `$eq`/range/`$in`/`$exists: false`, with index
     sort and limit pushdown; `hint` and `explain` on `find`; index cursors, including
     re-planning after a drop.

   This is what Axon's reads need.
2. **Write paths** through the planner, removing `find_matches`' workaround; `hint` on `update`,
   `delete` and `findAndModify`, with `find`'s rules. `explain` of them stays an error, as on DocumentDB.
3. **Later:** `$or` as a union of index scans and reverse scans (both done), `IndexStats` and a cost
   function over the whole execution (see Pathological queries), complement bounds for negations, dotted
   paths through arrays (as a shared abstraction).

# Drawbacks

* **Departs from the parent RFC.** The crate no longer offers `find`/`explain`, and a future `FT.*`
  consumer will write its own planner or extract a shared one from docdb's.
* **The crate's API grows** (bounds, type classes, `keys_in_bounds`) and some encoding detail becomes
  public: the type-class ranges.
* **The entry check costs work.** Every index hit re-extracts keys for that index, on top of the record
  read and the filter re-evaluation. A record read per hit is unavoidable until covered reads.
* **Cursors over indexes are weaker** than today's `_id`-order cursors: documents that change between
  batches can be missed or repeated.
* **A re-planned sorted cursor can fail** with the sort memory cap where the original `find` did not.
* **Rule-based choice** will sometimes pick a worse index than statistics would.
* **An index that only provides the sort** is read whole when there is no `limit`: every key as well as
  every document, fetched in index order rather than record order. It is chosen anyway, because the
  alternative sorts in memory and fails past the cap.
* **The planner can't use an index for negations or for sorts that mix the index's directions with their
  reverse**, nor for an `$or` except as a union of index scans chosen by fixed rules.
* **Ties depend on the plan.** An index read backward returns ties in descending id order, where the
  in-memory sort returns them ascending (see Reverse scans).

# Rationale / Alternatives

* **Planner in the crate, as the parent RFC wrote.** It would need either docdb's `Filter` and sort
  comparison moved into the crate behind settings (large churn), or a second evaluator that must agree with
  docdb's exactly, where any disagreement loses results. Worth revisiting if `FT.SEARCH` and docdb are ever
  meant to share one matching engine.
* **Planner in docdb with raw index scans.** Simpler crate, but docdb would have to implement the
  stale-entry rules and `Ready` checks itself. The invariant belongs to the crate that maintains it.
* **Re-evaluate the filter instead of checking the entry.** Not enough once index order or de-duplication
  matters: a stale entry for a still-matching document returns it out of order or twice.
* **A set of returned ids per cursor.** Removes repeats, but costs memory proportional to the results
  returned. Not needed given the decisions above.
* **Fail a cursor whose index was dropped.** Simpler, but rejected in favour of re-planning.
* **Cost-based choice, or racing candidate plans for a short while and keeping the fastest.** Both are
  possible on top of this. Racing needs no statistics and suits an LSM store. Neither is needed until rules
  are seen to choose badly, and both make the chosen plan depend on data, which makes tests harder to
  reason about.
* **Hold one snapshot across `getMore`s.** It would remove the misses and repeats, but it pins an LSM
  snapshot for as long as a client keeps a cursor open, up to the 10-minute idle timeout.

# Sources

Each behavioural conclusion above comes from one of these. Documented claims and experimental
observations are kept apart.

* **Papertrail research** (`mongo/papertrail/research`), documented: the shape of `hint` on `find`
  (`05-core-command-specifications.md`, `find` command body), on update and delete statements and on
  `findAndModify`, with their wire-version requirements.
* **Decisions** by the maintainer, recorded in this addendum: order without a sort, for `find` and for
  writes that change one document; `$or` as a union chosen by fixed rules, each document once with no set of
  seen ids; documents that change
  between `getMore` batches; re-planning after an index drop; dotted paths through arrays deferred;
  `hint` forces the access path; `explain` reports the scan and index; no truncating range cap, with a cost
  function later; an index that only provides the sort is used, with or without a `limit`; no order among sort ties is
  promised, and an index read backward returns them in descending id order; `hint`'s errors and `explain`'s shape taken from DocumentDB, openly, except that `update`,
  `delete` and `findAndModify` fail on a bad hint and an unnarrowed record-store scan is reported as `COLLSCAN`.
* **DocumentDB documentation**, documented: the repository (`microsoft/documentdb`, commit `39b6e84`)
  has no user documentation of `hint` or of `explain`'s output. Its `CHANGELOG.md` lists support for index
  hints on find, aggregate, count and distinct under v0.106-0 (August 29, 2025). The project's
  documentation site was not reachable from the environment used.
* **DocumentDB experiments**, observed, in `mongo/papertrail/experiments/DocumentDB` (how they were run,
  and each case's command and reply, are recorded there):
  * **`results/2026-12-04-pg17-1.2.0`**: DocumentDB 1.2.0 (image
    `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
    `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23`), on a 5,000-document
    collection with indexes `{a: 1}`, `{a: 1, b: -1}` and a multikey `{tags: 1}`. The source of every
    case id (H.., R.., X.., W.., E..) cited in `hint` and `explain`.
  * **`results/2026-12-05-pg17-1.2.0`**: the same build, on 5,000 documents shaped like Axon's events with
    Axon's two event indexes. The source of the case ids (S.., R..) cited in Choose and Reverse scans:
    whether an index is read for a sort when the filter bounds none of its fields, and reversed sorts.
  * **`results/2026-12-04-0.104-pilot`**, superseded: DocumentDB 0.104, which predates `hint` support and
    ignored every hint. Cited only for the `COLLSCAN` stage it reported on a two-document collection.

* **Backends**, from their source (SlateDB 0.18.1, Apache 2.0; Fjall 3.1.13 and lsm-tree 3.1.10, MIT OR
  Apache 2.0; licences checked before reading): reverse iteration within a transaction, including its own
  writes. Verified by `kv`'s tests on both backends.
* **Axon workload**, observed: Axon 4.12.0 (`org.axonframework:axon-configuration` and its modules) and
  `org.axonframework.extensions.mongo:axon-mongo` 4.12.0, both Apache 2.0 (the license in their POMs and
  in every source file's header, checked before use), with the MongoDB Java driver 5.4.0 they depend on,
  run unmodified against docdb on 2026-12-05. The command log, and the 110 MB sort-cap run, came from the
  harness in `mongo/papertrail/workloads/axon`. axon-mongo's source was read, as the maintainer allowed,
  to find which of its methods sends each command; the driver's source was not.

# Unresolved Questions

None at present.
