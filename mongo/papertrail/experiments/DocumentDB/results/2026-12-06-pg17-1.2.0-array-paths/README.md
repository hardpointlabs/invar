# Dotted paths through arrays, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23` (the same build as the
  2026-12-04, 2026-12-05 and earlier 2026-12-06 runs).
* Run on 2026-12-06 and, for the last cases added, 2026-12-07 (UTC); every run replays the whole script
  and the earlier cases' replies didn't change. Started as in `../../README.md` (telemetry off, `UseLocalHost`, `--skip-init-data`),
  with the MongoDB Node driver from `test/deno.json`.
* Script: `../../array_paths.ts`. Its output, `array_paths.json`, holds each case's command and the full
  reply or error as canonical Extended JSON. The case ids below are the ones in that file. A case `X-after`
  is the document case `X` updated, read back; `X-explain` is the `queryPlanner` explain of case `X`.

Everything in the tables is **observed** on this build alone. The section "Patterns" at the end is a
reading of those observations, not something DocumentDB documents; where a case doesn't fit it, it says
so. What Invar adopts is decided in the RFC that cites these cases.

## The data

Collection `p` (no indexes) holds one document per shape a path `a.b` can meet:

| `_id` | Document | | `_id` | Document |
|---|---|---|---|---|
| 1 | `{a: [{b: 1}, {b: 2}]}` | | 11 | `{}` |
| 2 | `{a: {b: 1}}` | | 12 | `{a: null}` |
| 3 | `{a: [{b: [1, 3]}, {b: 5}]}` | | 13 | `{a: [{b: 1}, {b: 1}]}` |
| 4 | `{a: [1, 2]}` | | 14 | `{a: [{b: "x"}, {b: 2}]}` |
| 5 | `{a: [{c: 1}]}` | | 15 | `{a: {"0": {b: 9}}}` |
| 6 | `{a: [{b: null}]}` | | 16 | `{a: [{b: 1, c: 2}, {b: 2, c: 1}]}` |
| 7 | `{a: []}` | | 17 | `{a: [{b: 1}, 5, null]}` |
| 8 | `{a: [[{b: 7}]]}` | | 18 | `{a: 5}` |
| 9 | `{a: {b: [4, 6]}}` | | 19 | `{a: [{b: [[8]]}]}` |
| 10 | `{a: [{b: {c: 1}}, {b: {c: 2}}]}` | | | |

`pi` holds the same documents with indexes; `s`, `e`, `dm`, `pn`, `u`, `u2`, `par`, `par2` and `w` are
described where they're used. Every `find` on `p` projects `_id` and sorts by `_id`, so a result below is the list of
matching `_id`s.

## Filters on `a.b`

| Case | Filter | Matches |
|---|---|---|
| F01 | `{"a.b": 1}` | 1, 2, 3, 13, 16, 17 |
| F02 | `{"a.b": 2}` | 1, 14, 16 |
| F03 | `{"a.b": 5}` | 3 |
| F04 | `{"a.b": 3}` (inside `[1, 3]`, inside the array `a`) | 3 |
| F05 | `{"a.b": [1, 3]}` (the whole array) | 3 |
| F06 | `{"a.b": 7}` (`a` is an array of arrays) | none |
| F07 | `{"a.b": 4}` (`a` is a document, `b` an array) | 9 |
| F27 | `{"a.b": 8}` (`b` is `[[8]]`) | none |
| F28 | `{"a.b": [8]}` | 19 |
| F08 | `{"a.b": null}` | 5, 6, 11, 12, 15, 18 |
| F09 | `{"a.b": {$exists: true}}` | 1, 2, 3, 6, 9, 10, 13, 14, 16, 17, 19 |
| F10 | `{"a.b": {$exists: false}}` | 4, 5, 7, 8, 11, 12, 15, 18 |
| F11 | `{"a.b": {$ne: 1}}` | 4–12, 14, 15, 18, 19: the complement of F01 |
| F12 | `{"a.b": {$nin: [1, 2]}}` | 4–12, 15, 18, 19: the complement of F01 ∪ F02 |
| F13 | `{"a.b": {$not: {$gt: 1}}}` | 2, 4–8, 10–13, 15, 17, 18, 19: the complement of F14 |
| F14 | `{"a.b": {$gt: 1}}` | 1, 3, 9, 14, 16 |
| F15 | `{"a.b": {$gt: 1, $lt: 3}}` | 1, 3, 14, 16. Document 3's values are 1, 3 and 5: none is in (1, 3), but 3 > 1 and 1 < 3 |
| F26 | `{"a.b": {$gte: 1, $lte: 1}}` | 1, 2, 3, 13, 16, 17: as F01 |
| F16 | `{"a.b": {$in: [5, null]}}` | 3, 5, 6, 11, 12, 15, 18: F03 ∪ F08 |
| F17 | `{"a.b": {$ne: null}}` | the complement of F08 (4, 7 and 8 included) |
| F24 | `{"a.b": {$exists: true, $ne: null}}` | 1, 2, 3, 9, 10, 13, 14, 16, 17, 19 |
| F18 | `{"a.b.c": 1}` | 10 |
| F19 | `{"a.b": {c: 1}}` | 10 |
| F20 | `{"a.b": 1, "a.c": 1}` | 16 (the conditions hold in different elements) |
| F21 | `{"a.b": 1, "a.c": 2}` | 16 (the same element) |
| F22, F23 | `{"a.b": "x"}`; `{"a.b": {$lt: "z"}}` | 14; 14 |
| F25 | `{a: {b: 1}}` | 1, 2, 13, 17: an element of `a` equal to the document |

Collection `e`, for paths through two levels of arrays: `{_id: 1, a: [{b: [{c: 1}, {c: 2}]}, {b: {c: 3}},
{b: 4}]}`, `{_id: 2, a: {b: [{c: 1}, 5]}}`, `{_id: 3, a: [[{b: 7}], {b: 8}]}`.

| Case | Filter on `e` | Matches |
|---|---|---|
| F29 | `{"a.b.c": 1}` | 1, 2 |
| F30 | `{"a.b.c": 3}` | 1 |
| F31 | `{"a.b.c": null}` | 1 (through `{b: 4}`), 3 (through `{b: 8}`) |
| F32 | `{"a.b.c": {$exists: false}}` | 3 |

## Numeric segments

| Case | Filter | Matches |
|---|---|---|
| N01 | `{"a.0": {b: 1}}` | 1, 13, 17 |
| N02 | `{"a.0.b": 1}` | 1, 3, 13, 16, 17 (3 through `a[0].b = [1, 3]`) |
| N03 | `{"a.1.b": 2}` | 1, 14, 16 |
| N04 | `{"a.5.b": {$exists: true}}` | none |
| N05 | `{"a.0": 1}` | 4 |
| N06 | `{"a.0.b": 9}` (`a` is a document with a field `"0"`) | 15 |
| N07 | `{"a.0.b": {$exists: false}}` | 2, 4, 5, 7, 9, 11, 12, 18. Not 8: `a[0]` is `[{b: 7}]`, and `b` is found in its element |
| N08 | `{"a.0.b": 3}` | 3 |
| N09 | `{"a.0.0.b": 7}` | 8 |
| N10 | `{"a.00.b": 1}` | none: `00` isn't read as index 0 |
| N11 | `{"a.-1.b": 1}` | none |
| N12 | `{"a.0.b": null}` | every document but 4, 7, 8 and 15, including 1, 3, 10, 13, 14, 16, 17 and 19, whose `a[0].b` isn't null |
| N14 | `{"a.5.b": null}` | every document but 4, 7 and 8 |
| N15 | `{"a.0": {$exists: true}}` | 1, 3, 4, 5, 6, 8, 10, 13, 14, 15, 16, 17, 19 |
| N13 | `{"a.b.0": 1}` | 3 |

## Sort

| Case | Sort | Order of `_id`s |
|---|---|---|
| O01 | `{"a.b": 1, _id: 1}` | 4, 5, 6, 7, 8, 11, 12, 15, 17, 18, then 1, 2, 3, 13, 16, then 14, 9, 10, 19 |
| O02 | `{"a.b": -1, _id: 1}` | 19, 10, 14, 9, 3, 1, 16, then 2, 13, 17, then 4, 5, 6, 7, 8, 11, 12, 15, 18 |
| O03 | `{"a.0.b": 1, _id: 1}` | 2, 3, 4, 5, 6, 7, 9, 11, 12, 18, 19, then 1, 13, 16, 17, then 8, 15, 14, 10 |
| O04 | `{"a.b": 1, _id: 1}` with filter `{"a.b": {$gt: 1}}` | 1, 3, 16, 14, 9 |

In O01 the first ten documents tie (they're in `_id` order), and 17, whose `a.b` values are only `1`,
sorts among them. In O02 the same document sorts with the 1s.

Collection `s`, for sort keys under a numeric segment whose value is an array: `{_id: 1, a: [{b: [5, 6]}]}`,
`{_id: 2, a: [{b: 4}]}`, `{_id: 3, a: [{b: 7}]}`, `{_id: 4, a: {b: [1, 9]}}`, `{_id: 5, a: [{b: 3}, {b: 8}]}`.

| Case | Sort | Order |
|---|---|---|
| O05 | `{"a.0.b": 1, _id: 1}` | 1, 4, 5, 2, 3 |
| O06 | `{"a.0.b": -1, _id: 1}` | 3, 1, 2, 5, 4 |
| O07 | `{"a.b": 1, _id: 1}` | 4, 5, 2, 1, 3 |
| O08 | `{"a.b": -1, _id: 1}` | 4, 5, 3, 1, 2 |

O07 and O08 sort by each document's least and greatest `a.b` value. In O05, document 1 ties with
document 4 (no `a.0`) ahead of 5 (key 3), though its `a.0.b` values are 5 and 6; in O06 it sorts as 6.

## Projection

| Case | Projection | Result |
|---|---|---|
| P01 | `{"a.b": 1}` on 1, 3, 4, 5, 17 | `a: [{b: 1}, {b: 2}]`; `a: [{b: [1, 3]}, {b: 5}]`; `a: []` (the scalars dropped); `a: [{}]`; `a: [{b: 1}]` (5 and `null` dropped) |
| P02 | `{"a.b": 0}` on 1, 17 | `a: [{}, {}]`; `a: [{}, 5, null]` |
| P03 | `{"a.0.b": 1}` on 1, 15 | `a: [{}, {}]` (`0` is a field name here, not an index); `a: {"0": {b: 9}}` |
| P04 | `{"a.b": 1}` on 2, 8, 9, 12, 15, 18 | `a: {b: 1}`; `a: [[{b: 7}]]` (into the inner array); `a: {b: [4, 6]}`; no `a` (`a: null`); `a: {}`; no `a` (`a: 5`) |
| P05 | `{"a.b": 0}` on 2, 8, 12, 18 | `a: {}`; `a: [[{}]]`; `a: null`; `a: 5` |
| P06 | `{"a.b.c": 1}` on `e` | 1: `a: [{b: [{c: 1}, {c: 2}]}, {b: {c: 3}}, {}]`; 2: `a: {b: [{c: 1}]}`; 3: `a: [[{}], {}]` |
| P07 | `{"a.b.c": 0}` on `e` | 1: `a: [{b: [{}, {}]}, {b: {}}, {b: 4}]`; 2: `a: {b: [{}, 5]}`; 3: unchanged |
| P08 | `{a: 1, "a.b": 1}` | error 31249, "Collision detected in specified path a.b ..." |
| P09 | `{"a.b": 1, "a.c": 1}` on 16 | `a: [{b: 1, c: 2}, {b: 2, c: 1}]` |

## `distinct` and aggregation expressions

| Case | Command | Result |
|---|---|---|
| D01 | `distinct` `a.b` on `p` | `[null, 1, 2, 3, 4, 5, 6, "x", {c: 1}, {c: 2}, [8]]`: 1 and 3 from `[1, 3]`, `[8]` from `[[8]]`, no 7 |
| D02 | `distinct` `a.0.b` | `[null, 1, 3, 7, 9, "x", {c: 1}, [8]]` |
| D03 | `distinct` `a.b.c` | `[1, 2]` |
| D04 | `distinct` `a.b` on `dm`: `{a: [{c: 1}]}`, `{}`, `{a: []}` | `[]` |
| D05 | `distinct` `a.b.c` on `e` | `[1, 2, 3]` |
| G01 | `$group` by `"$a.b"`, `$push` of `_id` | Groups: `[1, 2]` (1, 16); `1` (2); `[[1, 3], 5]` (3); `[]` (4, 5, 7, 8); `[null]` (6); `[4, 6]` (9); `[{c: 1}, {c: 2}]` (10); `null` (11, 15); `_id` absent (12, 18); `[1, 1]` (13); `["x", 2]` (14); `[1]` (17); `[[[8]]]` (19) |
| G02 | `$project` of `x: "$a.b"`, `y: "$a.0.b"` | `x` as G01's keys (absent where G01's is absent or `null`). `y` is `[]` wherever `a` is an array, `9` for 15, absent otherwise |
| G03 | `$sum` of `"$a.b"` for 1, 2, 3 | 0, 1, 0 |
| G04 | `$replaceRoot` with `newRoot: "$a.0"` on 1 | error 40228: `newRoot` yielded `[]` |
| G05 | `$project` of `x: "$a.b.c"` on `e` | 1: `[[1, 2], 3]`; 2: `[1]`; 3: `[]` |

## Indexes

`pi` is `p` with `createIndexes` of `{"a.b": 1}` named `ab` (I01, accepted). Each of I02–I08 runs the
filter with `hint: "ab"`; the matches are the same as the unindexed filter's in every case.

| Case | Filter | Matches | Index bounds in `X-explain` (all report `isMultiKey: true`) |
|---|---|---|---|
| I02 | `{"a.b": 1}` | as F01 | `[1, 1]` |
| I03 | `{"a.b": {$gt: 1, $lt: 3}}` | as F15 | two separate bounds, `(1, Infinity]` and `[-Infinity, 3)` |
| I04 | `{"a.b": null}` | as F08 | `(MinKey, null]` |
| I05 | `{"a.b": 7}` | none, as F06 | `[7, 7]` |
| I06 | `{"a.b": [1, 3]}` | 3, as F05 | `[[1, 3], [1, 3]]` and `[1, 1]` |
| I07 | `{"a.b": {$exists: false}}` | as F10 | `(MinKey, null]` |
| I08 | `{"a.b.c": 1}` | 10, as F18 | a full scan of the index, with `a.b.c` filtered after the fetch |

| Case | Command | Result |
|---|---|---|
| I09 | `sort: {"a.b": 1}`, `hint: "ab"` | 4, 5, 7, 8, 11, 12, 15, 18, 17, 6, 1, 2, 3, 13, 16, 14, 9, 10, 19: O01's order, with ties in another order |
| I10, I11 | index `{"a.0.b": 1}`, then `{"a.0.b": 1}` hinted to it | accepted; 1, 3, 13, 16, 17, as N02 |
| I12, I13 | index `{"a.b": 1, "a.c": 1}`, then `{"a.b": 1, "a.c": 1}` hinted to it | accepted; 16, as F20 |
| I14 | index `{"a.b": 1, x: 1}` on `par`, holding `{a: [{b: 1}], x: [1, 2]}` | accepted |
| I15 | the same index on an empty `par2`, then an insert of that document | both accepted |
| I16 | `{"a.0.b": null}` hinted to `a0b` | as N12 but without 19: the index read and the scan disagree |
| I17 | `sort: {"a.0.b": 1}`, `hint: "a0b"` | 2, 4, 5, 7, 9, 11, 12, 18, then 1, 3, 10, 13, 14, 16, 17 (in `_id` order), then 6, 8, 15, 19: not O03's order |
| I18–I20 | `pn` holds `{_id: 1, a: [{"0": {b: 5}}]}` and `{_id: 2, a: [{b: 5}]}`, indexed on `a.0.b`; `{"a.0.b": 5}` scanned and hinted to the index | both 1 and 2 |

Unique index `{"a.b": 1}` on `u` (U01), then each insert in turn:

| Case | Insert | Result |
|---|---|---|
| U02 | `{_id: 1, a: [{b: 1}, {b: 1}]}` | inserted: one document repeating a value doesn't collide with itself |
| U03 | `{_id: 2, a: {b: 1}}` | error 11000: collides with 1 through the array |
| U04 | `{_id: 3, a: [{b: 2}, {b: 3}]}` | inserted |
| U05 | `{_id: 4, a: [{c: 1}]}` | inserted |
| U06 | `{_id: 5, a: []}` | error 11000: collides with 4 |
| U07 | `{_id: 6}` | error 11000 |
| U08 | `{_id: 7, a: [{c: 2}]}` | error 11000 |

A second unique index `{"a.b": 1}` on `u2` (U10), then each insert in turn:

| Case | Insert | Result |
|---|---|---|
| U11 | `{_id: 1}` | inserted |
| U12 | `{_id: 2, a: [1, 2]}` | error 11000: collides with 1 |
| U13 | `{_id: 3, a: [{b: 1}, 5]}` | inserted |
| U14 | `{_id: 4, a: [[{b: 2}]]}` | error 11000 |
| U15 | `{_id: 5, a: [{b: null}]}` | error 11000 |
| U16 | `{_id: 6, a: 5}` | error 11000 |

## Updates

Collection `w` is reset before each case to `{_id: 1, a: [{b: 1}, {b: 2}]}`, `{_id: 2, a: [1, 2]}`,
`{_id: 3, a: {b: 1}}`, `{_id: 4, a: []}`, `{_id: 5, a: 5}` and `{_id: 6, a: [{b: 1}, null]}`.

| Case | Update | Result | Document after |
|---|---|---|---|
| W01 | 1: `$set "a.b": 9` | write error 28, "Invalid array index path b" | unchanged |
| W02 | 1: `$set "a.0.b": 9` | modified | `a: [{b: 9}, {b: 2}]` |
| W03 | 1: `$set "a.1": 9` | modified | `a: [{b: 1}, 9]` |
| W04 | 2: `$set "a.4": 9` | modified | `a: [1, 2, null, null, 9]` |
| W05 | 2: `$set "a.0.b": 9` (`a[0]` is `1`) | write error 28, "Failed to create the field '0' ..." | unchanged |
| W06 | 3: `$set "a.0": 9` (`a` is a document) | modified | `a: {b: 1, "0": 9}` |
| W07 | 1: `$unset "a.0.b"` | modified | `a: [{}, {b: 2}]` |
| W08 | 1: `$unset "a.0"` | modified | `a: [null, {b: 2}]`: the element becomes `null` |
| W09 | 1: `$unset "a.b"` | write error 28, "Invalid array index path b" | unchanged |
| W10 | 1: `$set "a.5.b": 9` | modified | `a: [{b: 1}, {b: 2}, null, null, null, {b: 9}]` |
| W11 | 1: `$set "a.-1": 9` | write error 28, "Invalid array index path -1" | unchanged |
| W12 | 1: `$set "a.01": 9` | modified | `a: [{b: 1}, 9]`: `01` read as index 1 (compare N10) |
| W13 | 1: `$set` of `"a.0.b"` and `"a.0"` | write error 40, conflict at `a.0` | unchanged |
| W14 | 4: `$set "a.b": 9` (`a` is `[]`) | write error 9, "The destination field is an invalid array element" | unchanged |
| W15 | 4: `$unset "a.b"` | matched, not modified | unchanged |
| W16 | 1: `$unset "a.5"` | matched, not modified | unchanged |
| W17 | 5: `$set "a.b": 9` (`a` is `5`) | write error 28 | unchanged |
| W18 | 5: `$unset "a.b"` | matched, not modified | unchanged |
| W19 | 4: `$set "a.0": 9` | modified | `a: [9]` |
| W20 | 6: `$set "a.1.b": 9` (`a[1]` is `null`) | write error 28 | unchanged |
| W21 | 2: `$set "a.6000000": 9` | write error 34, "Backfilling is not possible for more than 1500000 elements." | unchanged |
| W22 | 1: `$set "a.0.c": 9` | modified | `a: [{b: 1, c: 9}, {b: 2}]` |

## Patterns

A reading of the cases above. It is inference, not documented behaviour.

* **Filters, sort, `distinct` and index keys** read `a.b` the same way: a field step that meets an array
  applies to each element that is a document; elements that are scalars, `null` or arrays give nothing
  (F06, F27, document 17). Arrays reached by a field step are traversed again by the next one (F29, F30,
  D05). Where the path ends on an array, its elements count as values as well as the
  array itself (F04, F05, F28), one level deep. The multikey index answers every filter exactly as the
  collection scan does (I02–I08), with one exception: I16, where the index on `a.0.b` misses a document
  the scan returns.
* **Null and missing**: `{"a.b": null}` matches where `a.b` is `null`, where nothing on the path exists
  (11, 12, 18, 15), and where an element of `a` is a document without `b` (5). It doesn't match where `a`
  is an array that has no document elements (4, 7, 8). `$exists: false` matches those too (F10). A unique
  index treats an element without `b`, `[]`, `[1, 2]`, `[[...]]`, `a: 5` and a missing `a` as one key
  (U05–U08, U11–U16), but not `[{b: 1}, 5]` (U13).
* **Conditions on one path** are each satisfied by any value, not one value together (F15, I03); two
  paths through the same array aren't tied to one element (F20).
* **Numeric segments** in filters, sort, `distinct` and index keys index into an array (N01–N03, N05, I11)
  and also act as a field name on the array's document elements, so a missing `"0"` field in an element
  makes `{"a.0.b": null}` match (N12, N14). `00` and `-1` are field names only (N10, N11). O03 and O05
  don't fit cleanly: there a document whose `a.0.b` is an array sorts as missing in ascending order. The
  same sort read from the index on `a.0.b` (I17) gives another order, in which documents with an element
  lacking a `"0"` field sort as missing.
* **Aggregation expressions** (`"$a.b"` in `$group`, `$project`, `$sum`, `$replaceRoot`) differ: the path
  maps over the array and returns an array of the results, keeping inner arrays whole and dropping elements
  without the field, and elements that are arrays (G01, G02, G05); a numeric segment is a field name only
  (G02, G04). G01 groups `{}` and
  `{a: {"0": ...}}` under `null` but `{a: null}` and `{a: 5}` under an absent `_id`.
* **Projection** applies `a.b` to each document element and into arrays nested in arrays, drops scalar
  elements (and a scalar or `null` in place of a document) on inclusion and keeps them on exclusion (P01,
  P02, P04–P07); a numeric segment is a field name only (P03). A path and its prefix together are an error
  (P08).
* **Updates** don't map a field step over an array: `$set` and `$unset` of `a.b` where `a` is a non-empty
  array are errors (W01, W09), while `$unset` on `[]` or a scalar does nothing (W15, W18). A numeric
  segment indexes the array, `$set` past the end pads with `null` (W04, W10), and `$unset` of an element
  leaves `null` in its place (W08). A `$set` through an element that is `null` or a scalar is an error
  (W05, W20), as is padding by more than 1,500,000 elements (W21).
* **Compound indexes** over two array-valued paths are accepted (I14, I15).
