# `$inc`, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23` (the same build as the
  December 2026 runs).
* Run on 2027-01-01, started as in `../../README.md` (telemetry off, `UseLocalHost`, `--skip-init-data`),
  with the MongoDB Node driver from `test/deno.json`.
* Script: `../../inc.ts`. Its output, `inc.json`, holds each case's starting documents, command, full reply
  or error, and the documents afterwards, as canonical Extended JSON. The case ids below are the ones in
  that file.

Everything in the tables is **observed** on this build alone. The same script was run against docdb, whose
`$inc` was written before this run; the last section compares the two.

Errors are write errors for `update`, and command errors for `findAndModify`. In every case with an error
the documents were left as they were.

## The type of the sum, and overflow

| Case | What | Result |
|---|---|---|
| T01, T10 | int32 + int32 | int32 |
| T02, T03, T04 | int64 with int32 or int64 | int64 |
| T05 to T09 | a double with any of the three | double, also when the sum is whole (T09) |
| T11 | int64 9007199254740993 + double 1 | double 9007199254740992: the precision is lost |
| T12, T13 | decimal128 with int32, either way round | decimal128 |
| O01, O02 | int32 + int32, past either int32 limit | int64, exact |
| O03, O07 | int32 max + int64 1; int64 max - 1 + 1 | int64, exact |
| O04, O05, O06 | an int64 sum past either int64 limit | error 2 |
| O08 | int64 max + double 1 | double |
| O09, O10 | double max + double max; 1 + NaN | `Infinity`; `NaN` |

## Missing fields, and values that aren't numbers

| Case | What | Result |
|---|---|---|
| M01 to M04 | the field is missing | set to the amount, in the amount's type, after the other fields; also for 0 |
| V01, V02, V04 to V06 | the field holds null, a string, a document, an array or a date | error 14 |
| V03 | the field holds `true` | **int32 2**: the bool counts as 1 |
| V07 | the field holds a string, the amount is 0 | error 14 |
| A01 to A04 | the amount is null, a string, a bool or a document | error 14, "Increment should be numeric" |
| A05 | the amount is a string, and nothing matches | no error, `n: 0` |
| A06 | `$inc: {}` | no error, `n: 1`, `nModified: 0` |
| A07 | `$inc: 1` | error 9 |

## When a document counts as modified

| Case | What | Result |
|---|---|---|
| N01, N04, C05 | adding 0 where the value and its type stay the same | `nModified: 1` |
| N02, N03 | adding an int64 or double 0 to an int32 | the field changes type; `nModified: 1` |

## Paths, conflicts and `_id`

| Case | What | Result |
|---|---|---|
| P01, P02 | `a.b` present; `a.b.c` with `a` missing | added; the documents are created |
| P03, P04 | `a.b` where `a` is a scalar, or null | error 28 |
| P05 | `a.0` where `a` is `[5]` | the element is incremented: `[6]` |
| P06 | `a.b` where `a` is an array of documents | error 28 |
| P07 | `{z: 1, a: 1}`, both missing | appended in the update's order |
| P08 | an existing field | changed in place |
| C01, C02 | `$inc` and `$set` of `a`; `$inc` of `a` and `a.b` | error 40 |
| C03 | `$inc` of `a`, `$set` of `b` | both applied |
| C04 | `$inc` of `_id` by 1 | error 66 |

## Many documents, and `findAndModify`

| Case | What | Result |
|---|---|---|
| U01 | a multi update whose second document holds a string | error 14, and none of the three documents changes |
| F01, F02 | `findAndModify`, without and with `new: true` | the document before, and after |
| F03, F04, F05 | the field isn't a number; the amount isn't; int64 overflow | errors 14, 14 and 2 |
| F06 | nothing matches | `value: null`, `updatedExisting: false` |
| F07 | nothing matches, with `upsert: true` | inserts `{_id: 1, a: 1}` |

## docdb compared

docdb stores the same values and types in every case that both accept. It differs in these:

| Cases | docdb | Why |
|---|---|---|
| T12, T13 | decimal128 is an error | docdb has no decimal128 arithmetic; `$sum` rejects it too |
| V03 | a bool is an error, as any other non-number | DocumentDB rejects a bool as the amount (A03); replacing a stored bool with a number is more likely a mistake than a request |
| A05, A06 | a bad amount is an error even if nothing matches, and so is `$inc: {}` | docdb checks an update before running it; `$set: {}` is an error too |
| N01, N04, C05 | `nModified: 0` | docdb counts a document as modified only if its bytes change, whatever the operator |
| P05 | an error | updates by array position are phase 3 of the array paths RFC |
| F07 | an error | docdb doesn't support upserts with update operators |
| A01 to A04, A07, C01, C02, C04, F03, F04, P03, P04, P06, U01, V01, V02, V04 to V07 | error 2 (`BadValue`) where DocumentDB has 9, 14, 28, 40 or 66 | the array paths and aggregate RFCs keep `BadValue` for invalid updates |
