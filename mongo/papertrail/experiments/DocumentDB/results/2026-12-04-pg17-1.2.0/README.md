# `hint` and `explain`, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23`.
* `documentdb_api.binary_extended_version()`: `1.2.0 gitref: HEAD sha:965b6e7ad1 buildId:0`.
* Run on 2026-12-04, started as in `../../README.md` (telemetry off, `UseLocalHost`, `--skip-init-data`),
  with the MongoDB Node driver from `test/deno.json`.
* Script: `../../hint_explain.ts`. Its output, `hint_explain.json`, holds each case's command and the full
  reply or error. The case ids below are the ones in that file.
* Data: collection `c` with 5,000 documents `{_id: i, a: i % 100, b: i % 7, tags: [i % 3, i % 5]}`, and
  indexes `a_1` (`{a: 1}`), `a_1_b_-1` (`{a: 1, b: -1}`) and `tags_1` (`{tags: 1}`, multikey). Collection
  `small` with two documents and no secondary index. Unless stated, the filter is `{a: 5, b: 3}`.

Everything below is **observed** on this build alone. Plan choices made with no hint come from
DocumentDB's own cost model, and say nothing about what Invar must choose.

Plans are written leaf last: `FETCH <- IXSCAN(a_1)` is a `FETCH` stage whose input is an index scan of
`a_1`.

## `hint` on `find`

| Case | Hint | Plan or result |
|---|---|---|
| H01 | none | `FETCH <- IXSCAN(a_1_b_-1)` |
| H02, H03 | `"a_1"`, `{a: 1}` | `FETCH <- IXSCAN(a_1)` |
| H04 | `"a_1_b_-1"` | `FETCH <- IXSCAN(a_1_b_-1)` |
| H05 | `"a_1"`, filter `{b: 3}` (index not constrained) | `FETCH <- IXSCAN(a_1)` |
| H06, H07 | `"_id_"`, `{_id: 1}` | `FETCH <- IXSCAN(_id_)` |
| H08, H09 | `{$natural: 1}`, `{$natural: -1}` | `FETCH <- IXSCAN(_id_)`, both. No `COLLSCAN` stage |
| H10 | `"a_1"`, filter `{a: {$gte: 90}}`, sort `{a: 1}`, limit 3 | `LIMIT <- FETCH <- IXSCAN(a_1)`: the index provides the sort |
| H11 | as H10, sort `{b: 1}` | `LIMIT <- SORT <- FETCH <- IXSCAN(a_1)` |
| R01–R04 | none, `"a_1"`, `"tags_1"`, `{$natural: 1}` (sorted by `_id`) | The same 7 documents each time |
| X12 | `{$natural: 2}` | Accepted: the same 7 documents |

So a hint naming an existing index forces that index, whether or not the filter constrains it, and doesn't
change the results.

## `hint` errors on `find`

| Case | Hint | Reply |
|---|---|---|
| X01 | `"nope"` | code 2 `BadValue`, A |
| X02 | `{z: 1}` | code 2 `BadValue`, A |
| X03 | `{a: -1}` (only `{a: 1}` exists) | code 2 `BadValue`, A |
| X07 | `{}` | code 2 `BadValue`, A |
| X08 | `""` | code 2 `BadValue`, A |
| X14 | `{$natural: 1, a: 1}` | code 2 `BadValue`, A |
| X04, X05, X06, X09 | `5`, `true`, `["a_1"]`, `null` | code 14 `TypeMismatch`, B with `<type>` = `int`, `bool`, `array`, `null` |
| X10 | `"a_1"` with sort `{$natural: 1}` | code 2 `BadValue`, C |
| X11 | `"nope"` on a collection that doesn't exist | No error: an empty first batch |
| X13 | `5` on a collection that doesn't exist | code 14 `TypeMismatch`, B with `int` |
| X15–X25 | a long, a double, an ObjectId, a date, a timestamp, binary data, a regex, a decimal, `MinKey`, `MaxKey`, JavaScript code | code 14 `TypeMismatch`, B with `<type>` = `long`, `double`, `objectId`, `date`, `timestamp`, `binData`, `regex`, `decimal`, `minKey`, `maxKey`, `javascript` |
| X26 | `{a: "hashed"}` (only `{a: 1}` exists) | code 2 `BadValue`, A |
| X27 | `{a: 1.0}`, the direction a double | Accepted: the same 7 documents |

Messages:

* A: `index specified by index hint is not found: hint provided does not correspond to an existing index`
* B: `The BSON field 'hint' has an incorrect type '<type>'; it should be of type 'string'.`
* C: `Cannot provide natural sort with a non-natural index hint`

A hint's key must match an index's key exactly, directions included (X03, X26), though a direction
given as a double matches an integer one (X27). The type is checked before
the collection is looked up (X13); whether the index exists is not checked when the collection doesn't
(X11).

## `hint` on other commands

| Case | Command | Reply |
|---|---|---|
| W01 | `update`, `multi`, hint `"a_1"` | ok, `n: 7` |
| W02 | `update`, hint `"nope"` | ok, `n: 1`: the update was applied |
| W09 | `update`, hint `5` | ok, `n: 0` (nothing matched the filter) |
| W03 | `delete`, hint `"nope"` | ok, `n: 0` (nothing matched the filter) |
| W10 | `delete`, hint `5` | ok, `n: 0` (nothing matched the filter) |
| W04 | `findAndModify`, hint `"nope"` | ok: a document was updated |
| W11 | `findAndModify`, hint `5` | code 9 `FailedToParse`, `The BSON field 'findAndModify.hint' has an incorrect type 'int'; it should be one of the following valid types: [object, string]` |
| W05 | `count`, hint `"nope"` | code 2 `BadValue`, A |
| W06 | `aggregate`, hint `"nope"` | code 2 `BadValue`, A |

`update` and `delete` don't validate a hint at all; `findAndModify` checks its type but not that the index
exists. Whether a valid hint changes their access path can't be seen, because they can't be explained
(W07, W08, E10 below). This matches the documented changelog entry that introduced hints (v0.106-0), which
names find, aggregate, count and distinct only.

## `explain`

| Case | Command | Plan or reply |
|---|---|---|
| E01 | `find`, filter `{_id: 7}` | `FETCH <- IXSCAN(_id_)` |
| E02 | `find`, filter `{b: 3}` (no index on `b`) | `FETCH <- IXSCAN(_id_)` |
| E03 | `find`, no filter, sort `{b: 1}`, limit 2 | `LIMIT <- SORT <- FETCH <- IXSCAN(_id_)`; `SORT` reports `sortKey: [{b: 1}]` |
| E04 | `find`, filter `{a: 5}`, skip 2, limit 3 | `LIMIT <- FETCH <- IXSCAN(a_1)`: no stage for the skip |
| E05 | `find`, filter `{tags: 2}` | `FETCH <- IXSCAN(tags_1)`, `isMultiKey: true` |
| E06 | `find`, filter `{$or: [{a: 5}, {tags: 4}]}` | `FETCH <- OR <- [IXSCAN(a_1), IXSCAN(tags_1)]`: `OR` has `inputStages` |
| E11, E12 | `small`, filter `{a: 1}`, without and with hint `{$natural: 1}` | `FETCH <- IXSCAN(_id_)` |
| W07, W08, E10 | `update`, `delete`, `findAndModify` | code 2 `BadValue`, `Unrecognized explain command.` |

No case produced a `COLLSCAN` stage: a scan with no usable index, or with a `$natural` hint, is reported as
an index scan of `_id_`. (The 0.104 pilot did report `COLLSCAN` on a two-document collection; see
`../2026-12-04-0.104-pilot`.)

Shape of a reply (H01, E07–E09, E13):

* Top level: `explainVersion: 2`, `currentDateTime`, `command` (the explained command as a string),
  `queryPlanner`, `ok`. With execution, also `explainCommandPlanningTimeMillis`,
  `explainCommandExecTimeMillis` and `executionStats`.
* `queryPlanner`: `namespace`, `winningPlan` (a tree of stages through `inputStage`, or `inputStages` for
  `OR`), and `indexCosts`.
* An `IXSCAN` stage: `indexName`; usually `direction: "Forward"`; `indexUsage` with `indexKeyString`,
  `isMultiKey` and `bounds` (strings such as `["a": [5, 5], "b": DESC[3, 3]]`); the conditions applied to
  the index as `indexFilterSet`. Conditions applied after the fetch appear as `runtimeFilterSet`. Stages
  also carry cost estimates.
* `executionStats` (E07): `nReturned`, `executionTimeMillis`, `totalDocsExamined`, `totalKeysExamined`,
  and `executionStages`, a tree of stages each with its own `nReturned` and timings, `totalKeysExamined`
  on the scan, and storage counters (`numBlocksFromCache`, `scanLoops`).

Verbosities:

| Case | Verbosity | Reply |
|---|---|---|
| E13 | omitted | `queryPlanner` only |
| H01 | `queryPlanner` | `queryPlanner` only |
| E07 | `executionStats` | adds `executionStats` |
| E08 | `allPlansExecution` | the same fields as `executionStats` |
| E09 | `loud` (not a verbosity) | Accepted. Execution timings, but no `executionStats` |
