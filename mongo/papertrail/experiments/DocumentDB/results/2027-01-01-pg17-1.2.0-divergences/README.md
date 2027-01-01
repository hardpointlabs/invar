# Empty arrays, NaN and numeric segments, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23` (the same build as the
  earlier 1.2.0 runs).
* Run on 2027-01-01 (UTC). Started as in `../../README.md` (telemetry off, `UseLocalHost`,
  `--skip-init-data`), with the MongoDB Node driver from `test/deno.json`.
* Script: `../../divergences.ts`. Its output, `divergences.json`, holds each case's command and reply, or a
  matrix for the unique index cases.

Everything in the tables is **observed** on this build alone. "Patterns" is a reading of it, not something
DocumentDB documents.

## Sort

Collection `s`: `{_id: 1, x: []}`, `{_id: 2}`, `{_id: 3, x: null}`, `{_id: 4, x: []}`, `{_id: 5, x: 1}`,
`{_id: 6, x: [[]]}`, `{_id: 7, x: NaN}`, `{_id: 8, x: -Infinity}`, `{_id: 9, x: [[], null]}`.

| Case | Sort | Order of `_id`s |
|---|---|---|
| S01 | `{x: 1, _id: 1}` | 1, 2, 3, 4, 9, 7, 8, 5, 6: 1, 2, 3, 4 and 9 tie |
| S02 | `{x: -1, _id: 1}` | 6, 9, 5, 8, 7, 1, 2, 3, 4: 1, 2, 3 and 4 tie |

## Ranges and NaN

Collection `r`: `{_id: 1, x: NaN}`, `{_id: 2, x: 1}`, `{_id: 3, x: -Infinity}`, `{_id: 4, x: [NaN, 1]}`,
`{_id: 5}`.

| Case | Condition on `x` | Matches |
|---|---|---|
| R01 | `{"$lt": 5}` | 2, 3, 4 |
| R02 | `{"$lte": Infinity}` | 2, 3, 4 |
| R03 | `{"$gt": -Infinity}` | 2, 4 |
| R04 | `{"$gte": -Infinity}` | 2, 3, 4 |
| R05 | `{"$gte": NaN}` | 1, 4 |
| R06 | `{"$lte": NaN}` | 1, 4 |
| R07 | `{"$gt": NaN}` | none |
| R08 | `{"$lt": NaN}` | none |
| R09 | `{"$eq": NaN}` | 1, 4 |
| R10 | `{"$gte": NaN, "$lt": 5}` | 4 |
| R11 | `{"$not": {"$lt": 5}}` | 1, 5 |
| R12 | `{"$ne": NaN}` | 2, 3, 5 |

## A numeric segment that lands on an array

Collection `w`: `{_id: 1, a: [[1, 2], 3]}`, `{_id: 2, a: [1, 2]}`, `{_id: 3, a: {"0": [1, 2]}}`,
`{_id: 4, a: [[null]]}`, `{_id: 5, a: [[{b: 1}]]}`, `{_id: 6, a: [[]]}`, `{_id: 7}`.

| Case | Read | Result |
|---|---|---|
| W01 | `{"a.0": 1}` | 2, 3 |
| W02 | `{"a.0": {"$gt": 0}}` | 2, 3 |
| W03 | `{"a.0": [1, 2]}` | 1, 3 |
| W04 | `{"a.0": {"$in": [[1, 2], 2]}}` | 1, 3 |
| W05 | `{"a.0": []}` | 6 |
| W06 | `{"a.0": null}` | 7 |
| W07 | `{"a.0": {"$ne": 1}}` | 1, 4, 5, 6, 7 |
| W08 | `{"a.0": {"$exists": true}}` | 1, 2, 3, 4, 5, 6 |
| W09 | `{"a.0.b": 1}` | 5 |
| W10 | `{"a.0.1": 2}` | 1, 3 |
| W11 | `distinct` of `a.0` | values [1, 2] |
| W12 | sort `{"a.0": 1, _id: 1}` | 1, 4, 5, 6, 7, 2, 3 |
| W13 | sort `{"a.0": -1, _id: 1}` | 3, 2, 1, 4, 5, 6, 7 |

## Unique indexes

Each matrix is every ordered pair of its documents: the row's document is inserted first, the column's
(in the same order) second. `X` is error 11000, `.` is accepted. Every pair has a collection of its own,
except in U10.

`U01`, unique `{a: 1}`:

```text
{}               X X . . . X X .
{a: null}        X X . . . X X .
{a: []}          . . X . . X . .
{a: [[]]}        . . . X X X . .
{a: [1, []]}     . . . X X X X .
{a: [null, []]}  X X X X X X X .
{a: [null, 1]}   X X . . X X X .
{a: [[null]]}    . . . . . . . X
```

`U02`, unique `{"a.0": 1}`:

```text
{}                  X X X X . . . . . . . . . . X .
{a: [null]}         X X X X . . . . X . . . . . X .
{a: {"0": null}}    X X X X . . . . X . . . . . X .
{a: {"0": [null]}}  X X X X . . . . X . . . . X X .
{a: [1]}            . . . . X X . . . . . . X . . .
{a: [1, 2]}         X X X X X X X . X . . . X . X X
{a: [3, 5]}         X X X X . X X . X . . . . . X X
{a: [[]]}           . . . . . . . X X X . . . . . .
{a: [[], 5]}        X X X X . X X X X X . . . . X X
{a: {"0": []}}      . . . . . . . X X X . . . . . .
{a: [[1, 2]]}       . . . . . . . . . . X . X . . .
{a: [[2, 1]]}       . . . . . . . . . . . X . . . .
{a: {"0": [1, 2]}}  . . . . X X . . . . X . X . . .
{a: [[null]]}       . . . X . . . . . . . . . X X .
{a: [[null], 5]}    X X X X . X X . X . . . . X X X
{a: [[[]], 5]}      X X X X . X X . X . . . . . X X
```

`U03`, unique `{"a.1": 1}`:

```text
{}                 X X X . . . . . X
{a: 0}             X X X . . . . . X
{a: [1]}           X X X . . . . . X
{a: [0, 1]}        X X X X X . . X X
{a: [0, [2]]}      X X X X X X . X X
{a: {"1": [2]}}    . . . . X X . . .
{a: {"1": [[2]]}}  . . . . . . X . .
{a: [0, []]}       X X X X X . . X X
{a: [0, [null]]}   X X X X X . . X X
```

`U04`, unique `{"a.b": 1}`:

```text
{}                           X X X X . . . . . X
{a: {b: null}}               X X X X . . . . X X
{a: []}                      X X X X . . . . . X
{a: [{}]}                    X X X X . . . . . X
{a: [{b: 1}]}                . . . . X X X . . .
{a: [{b: 1}, 5]}             X X X X X X X . X X
{a: [{b: 1}, {}]}            X X X X X X X . X X
{a: [{b: []}]}               . . . . . . . X X X
{a: [{b: []}, 5]}            X X X X . X X X X X
{a: [{b: [[]]}, {b: null}]}  X X X X . . . X X X
```

`U05`, unique `{"a.0.b": 1}`:

```text
{}                               X . . . . . .
{a: [{b: 1}]}                    . X X X . X X
{a: [{"0": 5, b: 1}]}            . X X X . X X
{a: [{b: 1}, {"0": 5}]}          X X X X . X X
{a: [{"0": {b: 2}}]}             . . . . X . .
{a: [{"0": [{b: 1}, 5], b: 1}]}  X X X X . X X
{a: [[{b: 1}, 5]]}               X X X X . X X
```

`U06`, unique `{"a.0": 1, x: 1}`:

```text
{}                     X X . . X X . . . . . .
{a: [null]}            X X X X X X X X . . . .
{a: [7, 5]}            X X X X X X X X . . . .
{a: [[], 5]}           X X X X X X X X . . . .
{x: null}              X X . . X X . . . . . .
{x: null, a: [null]}   X X X X X X X X . . . .
{x: null, a: [7, 5]}   X X X X X X X X . . . .
{x: null, a: [[], 5]}  X X X X X X X X . . . .
{x: 1}                 . . . . . . . . X X . .
{x: 1, a: [null]}      . . . . . . . . X X . X
{x: 1, a: [7, 5]}      . . . . . . . . X X X X
{x: 1, a: [[], 5]}     . . . . . . . . X X X X
```

`U07`, unique `{x: 1, "a.0": 1}`:

```text
{}                     X X X X X X X X . . . .
{a: [null]}            X X X X X X X X . . . .
{a: [7, 5]}            X X X X X X X X . . . .
{a: [[], 5]}           X X X X X X X X . . . .
{x: null}              X X X X X X X X . . . .
{x: null, a: [null]}   X X X X X X X X . . . .
{x: null, a: [7, 5]}   X X X X X X X X . . . .
{x: null, a: [[], 5]}  X X X X X X X X . . . .
{x: 1}                 . . . . . . . . X X . .
{x: 1, a: [null]}      . . . . . . . . X X . X
{x: 1, a: [7, 5]}      . . . . . . . . X X X X
{x: 1, a: [[], 5]}     . . . . . . . . X X X X
```

`U08`, unique `{"a.0": -1, x: 1}`:

```text
{}                     X X X X X X X X . . . .
{a: [null]}            X X . X X X . X . . . .
{a: [7, 5]}            X X X X X X X X . . . .
{a: [[], 5]}           X X X X X X X X . . . .
{x: null}              X X X X X X X X . . . .
{x: null, a: [null]}   X X . X X X . X . . . .
{x: null, a: [7, 5]}   X X X X X X X X . . . .
{x: null, a: [[], 5]}  X X X X X X X X . . . .
{x: 1}                 . . . . . . . . X X . .
{x: 1, a: [null]}      . . . . . . . . X X . X
{x: 1, a: [7, 5]}      . . . . . . . . X X X X
{x: 1, a: [[], 5]}     . . . . . . . . X X X X
```

`U09`, unique `{x: -1, "a.0": 1}`:

```text
{}                     X X X X X X X X . . . .
{a: [null]}            X X X X X X X X . . . .
{a: [7, 5]}            X X X X X X X X . . . .
{a: [[], 5]}           X X X X X X X X . . . .
{x: null}              X X . . X X . . . . . .
{x: null, a: [null]}   X X X X X X X X . . . .
{x: null, a: [7, 5]}   X X X X X X X X . . . .
{x: null, a: [[], 5]}  X X X X X X X X . . . .
{x: 1}                 . . . . . . . . X X . .
{x: 1, a: [null]}      . . . . . . . . X X . X
{x: 1, a: [7, 5]}      . . . . . . . . X X X X
{x: 1, a: [[], 5]}     . . . . . . . . X X X X
```

`U10`, unique `{"a.0": 1, x: 1}`:

```text
{}                     X X . . X X . . . . . .
{a: [null]}            X X . X X X . X . . . .
{a: [7, 5]}            X X X X X X X X . . . .
{a: [[], 5]}           X X X X X X X X . . . .
{x: null}              X X . . X X . . . . . .
{x: null, a: [null]}   X X . X X X . X . . . .
{x: null, a: [7, 5]}   X X X X X X X X . . . .
{x: null, a: [[], 5]}  X X X X X X X X . . . .
{x: 1}                 . . . . . . . . X X . .
{x: 1, a: [null]}      . . . . . . . . X X . X
{x: 1, a: [7, 5]}      . . . . . . . . X X X X
{x: 1, a: [[], 5]}     . . . . . . . . X X X X
```

`U11`, unique `{"a.0": 1}`:

```text
{a: {"0": [0, null]}}   X X X X . X X . . .
{a: {"0": [[], null]}}  X X X . . . . . . X
{a: {"0": [7, null]}}   X X X . . . . . . .
{a: {"0": [0]}}         X . . X X X . . . .
{a: [[0]]}              . . . X X X . . . .
{a: [[0], 5]}           X X X X X X X X X X
{a: [[1, 0], 5]}        X X X . . X X X X X
{a: [[1, 2], 5]}        X X X . . X X X X X
{a: [[[0]], 5]}         X X X . . X X X X X
{a: [[1, []], 5]}       X X X . . X X X X X
```

`U12`, unique `{"a.0": 1}`:

```text
{a: [[]]}                         X X . .
{a: [[3, null], {"0": [[], 1]}]}  X X X .
{a: [[3], {"0": [[], 1]}]}        . X X .
{a: [[[], null], {"0": [2]}]}     . . . X
```

U10 is U06 with every pair in one collection, emptied in between. `{a: [null]}` then `{a: [7, 5]}` is
accepted there and refused in U06. What makes the difference wasn't found.

| Case | Command | Result |
|---|---|---|
| B01, B02 | build unique `{"a.0": 1}` over `{}` and `{a: [1, 5]}`, in either order | error 11000 |
| B03 | the same over `{a: [1]}` and `{}` | built |
| T01, T02 | insert `{_id: 1}`, then `{_id: 2, a: [1, 5]}`, under unique `{"a.0": 1}` | both inserted |
| T03 | `$set` of `y` on 1 | error 11000, though neither document's `a` changed |
| T04 | `$set` of `y` on 2 | modified |

## Patterns

A reading of the cases above.

* **An empty array sorts as `null`** (S01, S02), and so does an array taken by its position (W12, W13). An
  empty array that is an element sorts as an array (document 6).
* **NaN is in a range only if the bound is NaN** (R01 to R08). Conditions can still hold for different
  elements (R10), and `$not` is the negation (R11).
* **An array that the last step took by its position stands for itself only**: its elements don't match, and
  `distinct` gives nothing for it (W01 to W08, W11). One held by a field named like the position counts by
  its elements too (document 3). On the way to the end, it is stepped through (W09, W10).
* **Unique indexes compare something else than what the index is read by.**
  * An empty array isn't `null` (U01), though it sorts with it. It clashes with `[null, []]`, and
    with an element `[]` beside a whole array that holds `null` (U12).
  * An array taken by position clashes with an equal one, not with its elements (U02, U03).
  * Where nothing is found, the document is `null`. Where a value is found but some element on the way gives
    nothing (`{a: [1, 5]}` under `a.0`, `{a: [{b: 1}, 5]}` under `a.b`), it is *partly* so. That clashes
    with another such document and with a `null` that comes after it, but is accepted after a `null`
    (U02 to U05). A build refuses the pair either way (B01, B02), and so does a later write of the document
    that came first (T03).
  * After a `null` value, rather than a missing field, one with an empty array among its values is refused
    too (`{a: [null]}` then `{a: [[], 5]}` in U02). So is one with an array taken by position that holds any
    value beside that `null` (`{a: {"0": [0, null]}}` then `{a: [[1, 0], 5]}` in U11).
  * An element reached both by position and by a field of that name is only judged by the reading that finds
    something (U05).
* **Compound unique indexes** follow the same rules where one field is `null` or partly so (the last four
  rows of U06 to U09). Where two are, the answers depend on the order and direction of the fields, and on
  what the collection held before (U06 and U10), and no one rule was found.
