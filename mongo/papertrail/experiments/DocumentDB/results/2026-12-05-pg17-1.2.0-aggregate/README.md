# `aggregate` and `distinct`, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23` (the same build as
  `../2026-12-04-pg17-1.2.0` and `../2026-12-05-pg17-1.2.0`).
* Run on 2026-12-05, started as in `../../README.md` (telemetry off, `UseLocalHost`, `--skip-init-data`),
  with the MongoDB Node driver from `test/deno.json`.
* Script: `../../aggregate.ts`. Its output, `aggregate.json`, holds each case's command and the full reply
  or error as canonical Extended JSON, so numbers keep their BSON type. The case ids below are the ones in
  that file. D17's reply is recorded as a summary (its length and size), because the reply is 17 MB.
* Data, created by the script:
  * `c`: seven small documents, inserted with `_id` 5, 3, 9, 1, 7, 2, 8 in that order, so `_id` order and
    insertion order differ. Their fields mix types: `n` is int32, double, int64, a string, an array, or
    int32's maximum.
  * `letters`: five documents shaped like Axon's dead letters, with Axon's three indexes on them
    (`processingGroupIdentifierIndex`, `processingGroupAndSequenceIdentifierIndex` and the unique
    `uniqueDeadLetterEntryIndex`). `_id`s are ObjectIds chosen so that, within sequence `s1`, the letter
    with `index: 0` has a higher `_id` than the one with `index: 1` but was inserted first.
  * `d`, `nums`, `big`, `wide`: values for `distinct`, numeric keys and sums, and a large `distinct`.

Everything below is **observed** on this build alone. "Invar" is never the subject here: what Invar adopts
is decided in the RFC that cites these cases.

Values are written in shell-like notation: `NumberLong(10)` is an int64, `Double(2.5)` a double, a plain
integer an int32.

## Axon's dead-letter queue, as it runs

Not a case in `aggregate.json`. The Axon harness (`mongo/papertrail/workloads/axon`, `harness.Main` with
`-DdeadLetters=true`) was run against this DocumentDB, and its command log read for the `deadletters`
collection. The harness enqueues 56 letters in one sequence, then retries them until the queue is empty.
Commands, with the number sent:

| Axon method | Command | Count |
|---|---|---|
| `contains`, `sequenceSize`, `amountOfSequences` (the Java driver's `countDocuments`) | `aggregate`, `pipeline: [{$match: {$and: [{processingGroup: G}, {sequenceIdentifier: S}]}}, {$group: {_id: 1, n: {$sum: 1}}}]`, `cursor: {}` | 369 |
| `deadLetters`, `amountOfSequences` | `distinct`, `key: "sequenceIdentifier"`, `query: {processingGroup: G}` | 17 |
| first letter not being processed (`firstNotLockedFilter`) | `aggregate`, `pipeline: [{$match: {processingGroup: G}}, {$group: {_id: "$sequenceIdentifier", index: {$first: {lastTouched: "$lastTouched", processingStarted: "$processingStarted", _id: "$_id"}}}}, {$replaceRoot: {newRoot: "$index"}}, {$match: {$or: [{"processingStarted.seconds": {$exists: false}}, {"processingStarted.seconds": {$lt: T}}, {$and: [{"processingStarted.seconds": T}, {"processingStarted.nanoseconds": {$lt: N}}]}]}}, {$sort: {"lastTouched.seconds": 1, "lastTouched.nanoseconds": 1}}, {$project: {_id: 1}}]`, `cursor: {}` | 12 |
| everything else | `insert`, `find` (with `sort` and `limit`), `update`, `delete`, `findAndModify` (a replacement) | 326 |

* Letters are stored with `processingStarted: null` until one is claimed; the claim `$set`s it to
  `{seconds, nanoseconds}`. So the `$exists: false` arm of the `$match` matches the dotted path through
  `null`.
* No command sets `batchSize`, `hint`, `allowDiskUse` or `collation`. The pipeline has no `$sort` before
  `$group`, so which letter of a sequence `$first` takes depends on the order its input arrives in.

## The command envelope and cursor

| Case | Command | Result |
|---|---|---|
| A01 | `$match`, `cursor: {}` | `{cursor: {id: NumberLong(0), ns: "aggregate_exp.c", firstBatch: [...]}, ok: Double(1)}` |
| A02 | `cursor: {batchSize: 2}`, 7 documents | 2 documents and a non-zero cursor id |
| A02b | `getMore` on A02's id, `batchSize: 3` | the next 3, in `nextBatch` |
| A03 | no `cursor` | error 9 `FailedToParse`, "The 'cursor' option is required, except for aggregate with explain" |
| A04 | no `pipeline` | error 2 `BadValue` |
| A05 | `pipeline` a document | error 14 `TypeMismatch` |
| A06 | a stage that isn't a document | error 14 `TypeMismatch` |
| A07, A18 | a stage with two fields; `{}` | error 40323, "required to have one and only one field" |
| A08 | `$bogus` | error 40324 `UnrecognizedCommand`, "Pipeline stage name not recognized" |
| A09 | `pipeline: []` | every document, in `_id` order |
| A10 | a collection that doesn't exist | an empty batch, `ok: 1` |
| A11 | `aggregate: 1` with `$match` | error 73 `InvalidNamespace` |
| A12 | `batchSize: 0` | an empty first batch and a cursor id |
| A13 | `batchSize: -1` | error 2 `BadValue` |
| A14 | `allowDiskUse: true` | accepted |
| A15, A16 | `hint` by name; a name that isn't an index | the hint is accepted; error 2 `BadValue`, as for `find` |
| A17 | `cursor: 1` | error 14 `TypeMismatch` |
| A19 | an unknown top-level field | error 2 `BadValue`, "bogus is not a recognized field" |

## `$match`

* M01: dotted paths and `$or` behave as in `find`.
* M02: `$match` after `$group` filters the grouped documents by their new fields.
* M03: a `$match` that isn't a document is error 15959.
* M04: two `$match` stages in a row are applied in turn.

## `$group`

| Case | `_id` | Result |
|---|---|---|
| G01 | `"$k"` | one document per distinct value, `_id` only when there are no accumulators |
| G02 | `null` | one group, `_id: null` |
| G03 | `1` (what drivers' `countDocuments` sends) | one group, `_id: 1` |
| G04, S11 | `null`, over no documents | **no documents**, not a group with a zero count |
| G05 | `"$k"`, one document with `k: null` and one without `k` | one group, `_id: null` |
| G06 | `"$x"` over int32 1, double 1.0, int64 1, decimal 1.0 and string "1" | the four numbers form one group, whose `_id` is int32 1 (the first document's); the string is a group of its own |
| G07 | `"$arr"`, arrays | the whole array is the key: `[1, 2]`, `[2, 3]` and `[]` are three groups; missing is `null` |
| G08 | a document of field paths | a group per distinct document. A missing field is sometimes left out of the key and sometimes `null` |
| G09 | `"$s.u.w"`, through an array of documents | `[1, 2]` from `u: [{w: 1}, {w: 2}]`: the path descends into the array |
| G17 | `"k"` (no `$`) | the string literal |
| G18, G19 | `{}`; `{$literal: 1}` | literals |
| G20 | `"$"` | the string `"$"` |

Errors: no `_id` (G10, 15955); an output name with a dot (G11, 40235) or starting with `$` (G12, 40236); an
unknown accumulator (G13, 15952, "Unrecognized group operator"); two operators in one accumulator (G14,
40238); an output that isn't an accumulator (G15, 40234); `$group` not a document (G16, 15947). `$push`
works (G21).

The order groups come out in is not sorted: G01 and F02 came out in key order, F11 in descending key
order.

## `$first`

| Case | What | Result |
|---|---|---|
| F01 | `$first: "$_id"` with no `$sort`, `_id`s inserted 5, 3, 9, 1, ... | 5: the first **inserted**, not the lowest `_id` (A09 scans in `_id` order) |
| F02 | per group, no `$sort` | the first inserted in each group |
| F03 | after `$sort: {_id: 1}` | 1 |
| F10 | F01 after an update to `_id` 5 | still 5 |
| F11 | `letters`, `$match` on the indexed `processingGroup`, no `$sort` | in `s1`, the letter inserted first (`index: 0`), though another has a lower `_id` |
| F04 | a field the first document lacks | `null` |
| F05 | a document of field paths, two missing in the input | the missing ones are left out: `{v: 4}` |
| F09 | `{k: "$k"}` where `k` is `null`, and where it is missing | `{k: null}`, and `{}` |
| F12 | `{a: "$sub.a", ...}` where `sub` is missing, `null`, or the number 5 | `a` left out in all three. The same path as the accumulator's whole operand gives `null` |
| F06 | `7`; `"abc"` | the literals |
| F07 | `["$v", 1]` | an array of the two values |
| F08 | a nested document of expressions | evaluated at every level |

## `$sum`

| Case | Inputs | Result |
|---|---|---|
| S01 | `$sum: 1` over 7 documents | 7 (int32) |
| S02 | int32 1 + int32 2 | int32 3 |
| S03 | int32 2147483647 + int32 2 | `NumberLong(2147483649)`: widened, not wrapped |
| S04 | int32 1 + double 1.5 | `Double(2.5)` |
| S05 | int32 1 + int64 10 | `NumberLong(11)` |
| S06 | numbers, a string, an array and missing fields | the numbers' sum; the rest ignored. Over a field no document has: int32 0 |
| S07 | only a string and an array | int32 0 |
| S09 | int64 max + int64 1 | `Double(9223372036854775808)`: widened to double |
| S10 | int64 1 + decimal 0.1 | decimal 1.1 |
| S12 | `$sum: ["$v", 1]` | int32 0: an array operand is not summed |
| S13 | `$sum: Double(2)`, `$sum: 0.5` over 7 documents | `Double(14)`, `Double(3.5)` |
| S08, S14 to S16 | `$sum: 1.5` over 7 documents, alone or beside `$sum: "abc"` and `$sum: null` | **int32 7**, where 10.5 is the arithmetic. `"abc"` and `null` give int32 0 |

S08 and S14 disagree with S13 and with arithmetic. They are recorded as observed, not as behaviour to
reproduce.

## `$replaceRoot`

* R01, R08: `newRoot: "$sub"`, and `$replaceWith: "$sub"`, make the embedded document the document.
* R02 to R04: a missing field, `null` or a number is error 40228 ("must result in an object" / "must
  produce an object value").
* R05: a document of field paths is evaluated, and a missing field left out.
* R06: no `newRoot` is error 40414; R07: another field beside it is error 40415; R10: `$replaceRoot` not a
  document is error 40272.
* R09: the new root has no `_id` unless it holds one: `$project: {_id: 1}` after it gives `{}`.

## `$sort`, `$project`, `$skip`, `$limit`

* O01: missing and `null` sort first; their order among themselves is neither `_id` nor insertion order.
  O02: `$sort` works after `$group`.
* O03: an empty `$sort` is error 15976; O04, O05: a direction of 0 or `"asc"` is error 15975 / 15974; O06:
  not a document is error 2.
* P01 to P03, P08, P09: inclusion (with `_id` unless excluded), exclusion, and `true`/`false`, as in
  `find`. P04: mixing them is error 31254. P05: a dotted inclusion keeps the embedded field. P06: a field
  path value computes a new field. P07: `$project: {}` returns whole documents. P10: not a document is
  error 40272.
* L01, L04, L11: `$limit` takes an int32, a whole double or an int64. L02: 0 is error 15958; L03: -1 is
  error 5107201 (its message names `$skip`); L05: 2.5 and L06: a string are error 5107201.
* L07, L08: `$skip`; L09: -1 is error 5107200. L10: stages apply in order (`$skip 1, $limit 3, $skip 1`
  leaves the 3rd and 4th).

## `distinct`

| Case | What | Result |
|---|---|---|
| D01 | a string field, with a query | `{values: ["x", "y"], ok: Double(1)}` |
| D02 | `t` holding `[1, 2, [3]]`, 2, 1.0, `NumberLong(1)`, `[]`, `[null, 4]` | `[null, 1, 2, 4, [3]]`: arrays contribute their elements (one level: `[3]` stays an array), `[]` contributes nothing, the three 1s are one value |
| D03 | some documents lack `a` or hold `null` | `null` once; missing contributes nothing |
| D04 | `{p: 1, q: 2}` and `{q: 2, p: 1}` | two values: field order matters |
| D05 | `"s.u.w"` through an array of documents | `[1, 2, 3]`: the path descends into the array |
| D06 | `query: null` | as no query |
| D07 | a collection that doesn't exist | `values: []` |
| D12 | `_id` | every `_id` |
| D14 | Axon's `distinct` | `["s1", "s2", "s3"]` |
| D16 | `key: "$a"` | `values: []` |
| D17 | 17,000 distinct 1 KiB strings | all 17,000, in a reply of 17,600,920 bytes: larger than a BSON document may be (16 MiB) |

Values come back sorted by type, then value (D02, D03, D04).

Errors: no `key` and an empty `key` (D08, D10) are error 2, "A distinct key value must not be left empty";
a numeric `key` (D09) and a `query` that isn't a document (D11) are error 14; an unknown field (D13) is
error 2; a `hint` naming no index (D15) is error 2, as for `find`.

## Plans

* X01 to X03: Axon's first-not-locked pipeline on `letters` returns `s3` then `s1` with the lock at 50,
  and `s3`, `s2`, `s1` once `s2`'s lock has expired. X03 shows the `$first` documents: `s3`'s has no
  `processingStarted` (its letter lacks the field), `s1`'s has `processingStarted: null`.
* X04: the Java driver's `countDocuments` counts 2.
* X05, X06: `explain` of an `aggregate` replies `{explainVersion, currentDateTime, command, stages, ok}`,
  with `stages` `[{$cursor: {queryPlanner: ...}}, {$root: ...}]`. Both chose `COLLSCAN` on this
  five-document collection, so they say nothing about index use.
* X07: `explain` of `distinct` replies with `queryPlanner.winningPlan` `DISTINCT_SCAN <- UNIQUE <- SORT
  <- DISTINCT_UNWIND <- COLLSCAN`.

## What the Node driver sends

| Case | Helper | Command |
|---|---|---|
| N01 | `countDocuments(filter)` | `aggregate`, `[{$match: filter}, {$group: {_id: 1, n: {$sum: 1}}}]`, `cursor: {}`; the count is `n` |
| N02 | `countDocuments({}, {skip: 1, limit: 3})` | `[{$match: {}}, {$skip: 1}, {$limit: 3}, {$group: {_id: 1, n: {$sum: 1}}}]` |
| N03 | `countDocuments` matching nothing | the same shape; the empty batch is read as 0 |
| N04 | `distinct(key, filter)` | `{distinct, key, query}` |
| N05 | `aggregate(pipeline, {batchSize: 3})` | `cursor: {batchSize: 3}`, then `getMore`s with `batchSize: 3` |
| N06 | `estimatedDocumentCount()` | `{count: "c"}`: a different command |

The Java driver's `countDocuments`, from the Axon log above, sends the same pipeline as N01.
