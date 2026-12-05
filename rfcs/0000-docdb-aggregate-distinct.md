# docdb: a minimal `aggregate` and `distinct`

Status: Draft

Authors:

* Chris Mowforth

Builds on: "Query planning: access paths in `document`, planning in `docdb`"
(`rfcs/0000-document-query-planning.md`), whose planner, cursors and sort cap this reuses; and "Insertion
order: a number on every record" (`rfcs/0000-document-insertion-order.md`), which `$first` uses.

docdb is a clean-room implementation. Everything this RFC says about wire-visible behaviour comes from
`mongo/papertrail/research`, from decisions recorded here, from experiments against Microsoft's
MIT-licensed DocumentDB, or from Axon's workload (see Sources), or is left as an open question.


# Summary

docdb has no `aggregate` and no `distinct`. Two kinds of client need them:

* **every driver's `countDocuments`** sends `aggregate` with `[{$match: <filter>}, {$group: {_id: 1, n:
  {$sum: 1}}}]`, sometimes with `$skip` and `$limit` before the `$group`;
* **Axon's dead-letter queue** (`MongoSequencedDeadLetterQueue`) sends that count, a `distinct`, and a
  pipeline of `$match`, `$group` with `$first`, `$replaceRoot`, `$match`, `$sort` and `$project`. Without
  them a processing group configured with the queue handles no events on docdb.

This RFC adds:

* **`distinct`**, planned like a `find`;
* **`aggregate`** over one collection, with the stages `$match`, `$sort`, `$skip`, `$limit`, `$project`,
  `$group` (accumulators `$first` and `$sum`) and `$replaceRoot`, and a small expression language:
  field paths, literals, and documents of expressions.

Anything else (other stages, accumulators, expression operators, `explain`) is rejected with an error, not
ignored.

The leading stages a `find` could express are planned and run as that `find`, with its indexes, `hint` and
cursors. The rest of the pipeline runs in memory over what the `find` returns, under the same cap as an
in-memory sort.


# Motivation

## Workload: Axon's dead-letter queue

The Axon harness (`mongo/papertrail/workloads/axon`) was extended to enqueue dead letters and retry them
until the queue is empty, and run against DocumentDB 1.2.0. The queue's commands on its `deadletters`
collection were these (counts from one run; details in the experiment results' "Axon's dead-letter queue"):

| Axon method | Command | Count |
|---|---|---|
| `contains`, `sequenceSize`, `amountOfSequences` | `aggregate`: `$match` on processing group and sequence, then `$group: {_id: 1, n: {$sum: 1}}` (the Java driver's `countDocuments`) | 369 |
| `deadLetters`, `amountOfSequences` | `distinct` of `sequenceIdentifier`, `query: {processingGroup: G}` | 17 |
| claim the next sequence (`firstNotLockedFilter`) | `aggregate`: see below | 12 |
| everything else | `insert`, `find`, `update`, `delete`, `findAndModify` | 326 |

The claim pipeline, in full:

```
{$match: {processingGroup: G}}
{$group: {_id: "$sequenceIdentifier",
          index: {$first: {lastTouched: "$lastTouched", processingStarted: "$processingStarted", _id: "$_id"}}}}
{$replaceRoot: {newRoot: "$index"}}
{$match: {$or: [{"processingStarted.seconds": {$exists: false}},
                {"processingStarted.seconds": {$lt: T}},
                {$and: [{"processingStarted.seconds": T}, {"processingStarted.nanoseconds": {$lt: N}}]}]}}
{$sort: {"lastTouched.seconds": 1, "lastTouched.nanoseconds": 1}}
{$project: {_id: 1}}
```

It takes the first letter of each sequence in the group, keeps the sequences no one is processing (or
whose claim has expired), and returns their first letters' ids, least recently touched first. Axon then
reads that letter, claims it with an `update` on its `index`, and works forward through the sequence with
`find`s on `index: {$gt: ...}`.

Letters are stored with `processingStarted: null` until claimed, so the `$exists: false` arm matches a
path through `null`.

Axon's indexes on the collection are `{processingGroup: 1}`, `{processingGroup: 1, sequenceIdentifier: 1}`
and the unique `{processingGroup: 1, sequenceIdentifier: 1, index: 1}`.

## Every driver's `countDocuments`

The Node driver sends the same pipeline as the Java driver (N01), with `{$skip}` and `{$limit}` between
`$match` and `$group` when the caller passes them (N02). Over no documents the reply is an empty batch,
which drivers read as 0 (N03). docdb's own integration tests have had to count with `find` instead.


# Guide Implementation

## `distinct`

```
{distinct: "deadletters", key: "sequenceIdentifier", query: {processingGroup: "flaky"}}
→ {values: ["account-1"], ok: 1}
```

The `query` is planned exactly as a `find`'s filter, so here it reads `processingGroupIdentifierIndex`. Each
matching document contributes the value at `key`. An array at the end of the path contributes its elements
instead, so `tags: ["a", "b"]` contributes `"a"` and `"b"`. A missing field contributes nothing. Equal
values are kept once, and the values come back sorted.

## `aggregate`

A pipeline is split into two parts:

* the **`find` prefix**: the leading stages a `find` can express, which are `$match`es, then at most one
  `$sort`, `$skip` and `$limit`, in that order;
* the **tail**: everything after the prefix.

The prefix is planned and executed by the `find` machinery, with its access paths, `hint`, sort provided by
an index, and limit pushdown. For Axon's count:

```
$match {$and: [{processingGroup: G}, {sequenceIdentifier: S}]}    → find prefix: IXSCAN(processingGroupAndSequenceIdentifierIndex)
$group {_id: 1, n: {$sum: 1}}                                     → tail, in memory: one group
```

What happens next depends on the tail:

* **empty, or only a final `$project`** (a pipeline that *is* a `find`): it runs as that `find`, cursor and
  all. Batches are read afresh on each `getMore`, as for `find`.
* **anything else**: the prefix's documents are read to the end in one snapshot and streamed through the
  tail. The tail's output is held in the cursor and paged out, like the result of a `find`'s in-memory
  sort.

For Axon's claim pipeline, the prefix is the first `$match` (on `processingGroupIdentifierIndex`), and
`$group`, `$replaceRoot`, the second `$match`, `$sort` and `$project` run in memory over one processing
group's letters.

## What isn't supported

The rule is the same as for `find`'s options: a feature outside the subset is an error, never silently
ignored. That covers:

* any stage other than the seven above;
* any accumulator other than `$first` and `$sum`;
* any expression operator, such as `{$add: [...]}` or `{$literal: ...}`, and variables (`"$$ROOT"`);
* arrays of expressions;
* `aggregate: 1` (a database-level pipeline);
* `explain` of `aggregate` or `distinct`.

```
{aggregate: "c", pipeline: [{$unwind: "$tags"}], cursor: {}}
→ {ok: 0, code: 2, codeName: "BadValue", errmsg: "aggregation stage '$unwind' is not supported"}
```


# Reference Implementation

## `aggregate`: the command

```
{
  aggregate: <collection name>,      // a string; aggregate: 1 is rejected
  pipeline:  [<stage>, ...],         // required
  cursor:    {batchSize?: <n>},      // required
  hint?:     <name or key pattern>,  // applies to the find prefix
  allowDiskUse?, maxTimeMS?, comment?, readConcern?, ...   // accepted and ignored, as for find
  collation?, let?, bypassDocumentValidation?               // rejected: not supported
}
```

* The fields and the reply come from the research (`05-core-command-specifications.md`, `aggregate`). The
  reply is a cursor reply, as for `find`: `{cursor: {id, ns, firstBatch}, ok: 1}`, then `getMore` and
  `killCursors` (A01, A02, N05).
* `cursor` is required and must be a document (A03, A17), with a non-negative `batchSize`, where 0 means an
  empty first batch and an open cursor (A12, A13).
* `pipeline` must be an array (A04, A05), and each stage a document with exactly one field (A06, A07, A18).
* A collection that doesn't exist yields no documents (A10).
* `allowDiskUse` is accepted and changes nothing (A14): docdb never spills to disk, and its caps apply
  either way.
* Unknown fields are ignored, as `find` ignores them. DocumentDB rejects them (A19).
* `hint` has `find`'s forms and errors (A15, A16), and forces the find prefix's access path.

## Stages

| Stage | Form | Semantics |
|---|---|---|
| `$match` | a filter document | `docdb::Filter`, exactly as `find`'s `filter`, applied to each document reaching it (M01, M02, M04). Not a document: an error (M03) |
| `$sort` | `{<path>: 1 \| -1, ...}` | `SortSpec`, exactly as `find`'s `sort`, and stable: ties keep their input order (O01 to O06) |
| `$skip` | a non-negative integer | drops that many documents (L07 to L09) |
| `$limit` | a positive integer | passes at most that many (L01 to L06, L11) |
| `$project` | a projection document | `Projection`, exactly as `find`'s `projection`: top-level inclusion or exclusion, with `_id` (P01 to P03, P08 to P10). Dotted paths and computed fields are rejected, as in `find` |
| `$group` | `{_id: <expr>, <name>: {<accumulator>: <expr>}, ...}` | see Group |
| `$replaceRoot` | `{newRoot: <expr>}` | each document becomes the value of `newRoot`, which must be a document (R01 to R07, R09, R10) |

* **Integers.** `$skip` and `$limit` take an int32, an int64, or a double with no fractional part
  (L04, L11), as `find`'s `skip` and `limit` do. `$limit: 0` is an error (L02).
* **Stages in any order and any number.** For example, `$skip 1, $limit 3, $skip 1` leaves the 3rd and 4th
  documents (L10).
* **`$project` doesn't add computed fields**, although DocumentDB does (P05, P06). It is `find`'s
  projection, and Axon sends only `{_id: 1}`.
* **`$project: {}`** returns whole documents, as an empty `find` projection does (P07).

## Expressions

`$group`'s key and accumulators, and `$replaceRoot`'s `newRoot`, take an expression:

| Form | Value |
|---|---|
| a string starting with `$`, followed by a path (`"$a"`, `"$a.b"`) | the value at that path, or *missing* |
| any other string, or a number, boolean, null, date, ObjectId, ... | that literal (F06, G17) |
| a document whose field names don't start with `$` | a document with each field's expression evaluated, and fields whose value is *missing* left out (F05, F08, F09, F12, R05) |
| `"$"`, `"$$..."` (variables), a document with a `$`-prefixed field (an operator), an array | rejected: not supported |

* **Paths follow docdb's filter rules.** Dotted names descend into embedded documents. An array, `null` or
  any other non-document along the way makes the value *missing* (F12). Paths don't descend into arrays
  (see the filter module), so `$group` and `$match` agree on what `a.b` is.

  **Departing from DocumentDB 1.2.0:** it descends into arrays, collecting the values of `w` in
  `u: [{w: 1}, {w: 2}]` into `[1, 2]` (G09, D05).
* **Missing at the top.** Where the expression is a whole key, accumulator operand or `newRoot`, *missing*
  becomes `null` for a key and `$first` (F04, G05), is skipped by `$sum` (S06), and is an error for
  `newRoot` (R02).

## Group

`$group` reads its whole input, then emits one document per group: `{_id: <key>, <name>: <accumulated>,
...}`.

* **Parsing.** `_id` is required (G10). An output name may not contain `.` (G11) or start with `$` (G12).
  Each output is a document with exactly one accumulator (G14, G15). An unknown accumulator is an error
  (G13), as is any accumulator other than `$first` and `$sum`, though DocumentDB supports more (G21).
* **Keys.** The `_id` expression is evaluated per document, with *missing* as `null` (G05). Two keys are
  the same group if they are equal by the filter's `$eq`. So numbers compare by value whatever their type
  (int32 1, double 1.0 and int64 1 are one group, G06), and documents and arrays compare field by field in
  order (G07). A group's `_id` is the key of its first document, as `$first` chooses it.
* **No input, no groups.** `$group` over no documents emits nothing, even with `_id: null` (G04, S11).
  This is what drivers' `countDocuments` relies on to read 0 (N03).
* **Output order: none promised.** docdb emits groups in the order their first documents arrived.
  DocumentDB's order varies (G01, F11).
* **Memory.** The groups held count against the in-memory cap (see Memory).

### `$first`

The operand evaluated on the group's first document, with *missing* as `null` (F04).

**Decision: `$first` with no `$sort` before it promises no order.** As with a `find` without a `sort` (see
the query planning RFC's "Order without a sort"), which document is a group's first is not promised. A
client that needs a particular document must `$sort` before `$group`.

**What docdb does: the first inserted.** MongoDB-style servers give the first document inserted. It isn't a
documented contract, but clients rely on it, and DocumentDB does the same even when an index narrows the
read or a document has been updated (F01, F02, F10, F11). docdb matches it using the insertion number
every record carries (see the insertion order addendum):

* **No `$sort` before it.** With no `$sort` anywhere earlier in the pipeline, find prefix included, a
  group's first document is the one with the **lowest insertion number** among its documents, whatever
  order they arrive in. `$group` keeps one candidate per group, so this needs no sort and no extra memory,
  and doesn't depend on the access path. Records that predate insertion numbers (number 0) are ordered
  among themselves by `_id`.
* **After a `$sort`.** The first document in sorted order. Ties keep their input order, as `$sort`'s ties
  always do, not insertion order.
* **Where the number comes from.** A document keeps the insertion number of the record it was read from
  through `$match`, `$sort`, `$skip`, `$limit`, `$project` and `$replaceRoot`. A document that `$group`
  emits has none. A second `$group` over the first one's output takes its documents in the order they
  arrive, which promises nothing, as the first `$group`'s output order promises nothing.

**Why Axon needs this.** Axon's claim pipeline has no `$sort`, yet `process` treats the `$first` letter as
the head of its sequence. It processes that letter, then works forward with `index: {$gt: <its index>}`
sorted by `index` (`MongoSequencedDeadLetterQueue.process` and `processLetterAndFollowing`). If `$first`
yielded a later letter, that letter and those after it would be processed before the earlier ones: the
sequence would run out of order.

Letters of a sequence are enqueued in `index` order, so the first inserted is the head, whichever node
enqueued them. Id order would not do: ObjectIds made by different processes within the same second order
by a random per-process field, and clients that choose their own ids (UUIDs, strings) get no useful order
from them at all.

### `$sum`

The operand is evaluated per document, and numeric values are added. Non-numbers are skipped: strings,
arrays, documents, `null` and *missing* (S06, S07, S12). The result over a group:

* int32 while every input is int32 and the sum fits (S01, S02);
* int64 once an input is int64 or the int32 sum overflows (S03, S05);
* double once an input is a double (S04, S13), or once the int64 sum overflows (S09);
* int32 0 if nothing was numeric (S06, S07).

`$sum: 1` counts the group's documents.

**Departing from DocumentDB 1.2.0:** a double literal is added like any other double, so `$sum: 1.5` over
7 documents is `Double(10.5)`. DocumentDB returned int32 7 (S08, S14 to S16), although `$sum: 0.5` and
`$sum: 2.0` gave the arithmetic (S13).

**Decimal128.** A decimal input is an error ("decimal128 values are not supported"), as it is for
`find`'s sort. DocumentDB adds decimals (S10). The same holds for a decimal group key, which can't be
compared with docdb's numbers.

## `$replaceRoot`

`newRoot` is an expression that must evaluate to a document. If it is *missing*, `null` or any other
value, the stage fails with BadValue, naming the value's type (R02 to R04). The new document has an `_id`
only if `newRoot`'s value holds one (R09). `newRoot` is the only field allowed (R06, R07).

`$replaceWith` is not supported. Axon doesn't send it, though it is the same stage (R08).

## Execution

1. **Parse** the whole pipeline before reading anything. Any error in any stage fails the command.
2. **Split** it into the find prefix: the longest leading run of
   `$match* $sort? $skip? $limit?`. Consecutive `$match`es are joined with `$and`. A trailing `$project`
   joins the prefix only if nothing follows it.
3. **Plan** the prefix as the `find` it is (filter, sort, skip, limit, `hint`), with the query planning
   RFC's planner.
4. **With an empty tail**, run the `find`, and reply with its cursor. The query planning RFC's cursor
   rules apply unchanged.
5. **Otherwise**, in one read transaction:
   1. read the prefix's documents to the end;
   2. stream each through the tail's stages up to the first `$group` or `$sort`;
   3. buffer at that stage, emit its output into the stages after it, and so on;
   4. hold the tail's output in the cursor (`CursorSource::Sorted`, which already holds documents
      computed in advance), and page it out by `batchSize` and the batch byte limit.

   A `$limit` early in the tail stops reading the prefix once it is reached.

## Memory

Each `$group` (its groups) and each in-memory `$sort` (its documents), and the tail's buffered output, are
capped at `MAX_SORT_BYTES` (100 MiB) of BSON, as `find`'s in-memory sort is. Past the cap the command fails
with `QueryExceededMemoryLimitNoDiskUseAllowed`, whether or not `allowDiskUse` is set.

A count's `$group` holds one small group, however many documents it counts.

## `distinct`

```
{
  distinct: <collection name>,
  key:      <non-empty string>,     // a path
  query?:   <filter> | null,
  hint?:    <name or key pattern>,
  collation?                        // rejected: not supported
  readConcern?, maxTimeMS?, comment?, ...   // accepted and ignored
}
→ {values: [...], ok: 1}
```

* **Parsing.** `key` is required, a string and not empty (D08 to D10), and must be a valid path. `query`
  must be a document or `null` (D06, D11). `hint` has `find`'s forms and errors (D15).
* **Planning.** The `query` is planned as a `find` filter. All matching documents are read in one snapshot.
* **Values.** Each document contributes its value at `key`, under the expression path rules: *missing*
  contributes nothing (D03). An array at the end of the path contributes its elements, one level deep: a
  nested array is a value, and `[]` contributes nothing (D02). `null` is a value (D03).
* **Distinct.** Values are kept once by the filter's `$eq`: numbers by value, the first seen kept (D02);
  documents field by field in order, so `{p: 1, q: 2}` and `{q: 2, p: 1}` are two values (D04).
* **Order.** Values are sorted in `find`'s sort order (`SortSpec`'s comparison), as DocumentDB returns
  them (D02 to D04). Decimal values are an error, as in `$sum`.
* **Decision: size.** The reply must fit in one BSON document (16 MiB). If it doesn't, the command fails
  with `BadValue`, rather than send an oversized reply as DocumentDB did (D17). The storage layer could
  hold more, but docdb keeps BSON's hard limit everywhere.
* A collection that doesn't exist gives `values: []` (D07).

## Errors

Every error a stage, accumulator, expression or option raises is a command error. Two codes are used:

* `TypeMismatch` for a field of the wrong BSON type: `pipeline` not an array, a stage not a document,
  `cursor` not a document, `key` not a string, `query` not a document;
* `BadValue` for everything else, including "not supported".

**Decision:** these two codes, as docdb's `find` uses today. DocumentDB returns a different, specific code
for most of these (listed by case in the results). They are not adopted, unlike `hint`'s errors: drivers
don't branch on them.

## Code layout

* `src/docdb/aggregate.rs`: parsing the command and stages, splitting off the find prefix, and running the
  tail.
* `src/docdb/expr.rs`: expressions, and the group key's equality.
* `distinct` beside `find` in `src/docdb/crud.rs`.
* `crud.rs`'s `find` execution is reused for the prefix: `plan_find` and `execute_find` with a
  `FindCommand` built from the prefix.

## Testing

* **Integration (Deno), `test/docdb_aggregate_test.ts`.** One case per experiment case adopted above,
  asserting docdb's behaviour, and the decided departures as departures. Each pipeline also runs with a
  `$natural` hint, and against an unindexed copy of the collection, comparing results: in order where the
  pipeline sorts, by group otherwise.
* **The drivers.** `countDocuments`, with and without `skip` and `limit`, and `distinct` through the Node
  driver. The existing tests that count with `find` keep doing so.
* **Axon.**
  * `test/docdb_axon_test.ts` gains the dead-letter cases: the count, the `distinct`, and the claim
    pipeline over letters with `processingStarted` missing, `null`, locked and expired.
  * The claim case asserts the head of each sequence, the letter with the lowest `index`. Its letters'
    ObjectIds are deliberately out of `index` order, as in the experiment's `letters` (F11, X01).
  * The harness, run against docdb with `-DdeadLetters=true`, must empty the queue: all 56 letters
    handled, as against DocumentDB.
* **Rust units.** `$sum`'s typing and overflow, group key equality across numeric types, expression
  evaluation through *missing*, `null` and arrays, the prefix split, and `$first` choosing by insertion
  number whatever the arrival order, with number-0 records falling back to `_id`.
* **`$first` against DocumentDB.** F01, F02, F10 and F11 give the first inserted on docdb as they do on
  DocumentDB.

## Phasing

1. The insertion order addendum, then `distinct` and `aggregate` with the subset above. This is what Axon
   and `countDocuments` need. `countDocuments` and `distinct` don't depend on the addendum, and can land
   first if it is held up.
2. **Later, each on demand:**
   * counting from index keys alone, for a `countDocuments` whose filter an index covers;
   * `explain` of `aggregate` and `distinct`;
   * more stages (`$unwind`, `$count`, `$addFields`, `$replaceWith`), accumulators and expression
     operators;
   * a `$group` that streams when its input is already ordered by its key.


# Drawbacks

* **`$first` depends on the insertion order addendum**, which changes the record format and adds a counter
  (see that addendum's Drawbacks). Without it, `$first` with no `$sort` could only follow the access path,
  and Axon's dead-letter queue would retry sequences out of order whenever their letters' ids aren't in
  `index` order.
* **Insertion order where nothing promises it.** docdb gives the first inserted document as `$first`, but
  promises no order. Clients will come to rely on that behaviour too, as they do on MongoDB.
* **The tail runs in memory**, capped at 100 MiB per buffering stage. `countDocuments` over many documents
  reads every matching document to count them, until counting from index keys lands.
* **Two cursor behaviours.** A pipeline that is a `find` reads a fresh snapshot per batch. One with a tail
  is computed once, at one snapshot, and held in memory until the cursor is exhausted, killed or idle.
* **A narrow subset.** Pipelines outside it fail. Each new client may need more stages.
* **Paths and decimals differ from DocumentDB**: paths don't descend into arrays, and decimals are
  rejected. Data that relies on either gives different answers, or errors.


# Rationale / Alternatives

* **Plan the prefix with `find`'s planner, not a new one.** Indexes, `hint`, cursors, re-planning and the
  sort cap are already settled there. A pipeline that is a `find` behaves exactly like one.
* **Run `aggregate` by translating it to `find` only for `countDocuments`.** That is simpler, but Axon's
  claim pipeline needs `$group`, `$first` and `$replaceRoot` anyway, and the general split costs little
  more.
* **Implement `count` (the command) instead of `$group`.** Drivers send `count` only for
  `estimatedDocumentCount` (N06). `countDocuments` is `aggregate` in both drivers observed.
* **Expressions in full.** The operator set is large, and Axon needs none of it. Rejecting operators keeps
  every accepted pipeline's meaning defined here.
* **Follow DocumentDB on paths through arrays.** `$match` would then disagree with `$group` and `distinct`
  in the same pipeline. Changing the filter's rule was deferred by the query planning RFC ("Dotted paths
  through arrays"), and should change everywhere at once.


# Sources

Each behavioural conclusion above comes from one of these. Documented claims and experimental
observations are kept apart.

* **Papertrail research** (`mongo/papertrail/research`), documented: the `aggregate` command's fields and
  its cursor reply (`05-core-command-specifications.md`, `aggregate`). The research has no `distinct`
  command shape and says nothing about what any stage does.
* **DocumentDB experiments**, observed, in
  `mongo/papertrail/experiments/DocumentDB/results/2026-12-05-pg17-1.2.0-aggregate`: DocumentDB 1.2.0
  (image `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23`), driven by
  `aggregate.ts`. This is the source of every case id cited (A.., M.., G.., F.., S.., R.., O.., P.., L..,
  D.., X.., N..), the `distinct` command shape included (N04, D01).
* **Axon workload**, observed: Axon 4.12.0 and `axon-mongo` 4.12.0 (Apache 2.0, checked before use; see
  the query planning RFC's Sources) with the MongoDB Java driver 5.4.0, run unmodified against DocumentDB
  1.2.0 on 2026-12-05. The harness in `mongo/papertrail/workloads/axon` was extended to retry dead
  letters. axon-mongo's source (`MongoSequencedDeadLetterQueue`, `DeadLetterEntry`) was read to see which
  method sends each command and what its pipeline means; the driver's source was not.
* **Decisions** by the maintainer, recorded here: `$first` without a `$sort` promises no order, but gives
  the first inserted document, as clients expect; errors use
  `TypeMismatch` and `BadValue`, not DocumentDB's codes; a `distinct` reply over 16 MiB fails.
* **Proposed departures from DocumentDB**, for review with this RFC: paths don't descend into arrays,
  `$sum` of a double literal is arithmetic, decimals are rejected, `$project` has no computed fields, and
  unknown fields are ignored.


# Unresolved Questions

None at present.
