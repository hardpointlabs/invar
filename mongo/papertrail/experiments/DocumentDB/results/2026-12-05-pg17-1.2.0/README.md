# Sort-only and reverse-order reads, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23` (the same build as
  `../2026-12-04-pg17-1.2.0`).
* Run on 2026-12-05, started as in `../../README.md` (telemetry off, `UseLocalHost`, `--skip-init-data`),
  with the MongoDB Node driver from `test/deno.json`.
* Script: `../../sort_only.ts`. Its output, `sort_only.json`, holds each case's command and the full reply
  or error. The case ids below are the ones in that file.
* Data: collection `events` with 5,000 documents shaped like the events Axon's MongoDB extension stores:
  `{_id: i, aggregateIdentifier: "agg-" + i % 50, sequenceNumber: floor(i / 50), timestamp: <ISO-8601
  string, i ms after 2026-01-01>, payloadType: "type-" + i % 4, tags: [i % 3, i % 5]}`. Indexes are Axon's
  `uniqueAggregateIndex` (`{aggregateIdentifier: 1, sequenceNumber: 1}`, unique) and
  `orderedEventStreamIndex` (`{timestamp: 1, sequenceNumber: 1}`), plus `tags_1` (multikey).

Everything below is **observed** on this build alone. Plan choices come from DocumentDB's own cost model,
and say nothing about what Invar must choose.

Plans are written leaf last. The counts are `executionStats`' `nReturned`, `totalKeysExamined` and
`totalDocsExamined`.

## A sort whose fields the filter doesn't bound

| Case | Read | Plan | Counts |
|---|---|---|---|
| S01 | `{}`, sort `{timestamp: 1, sequenceNumber: 1}`, `batchSize: 100` (Axon's tail stream) | `SORT <- FETCH <- IXSCAN(_id_)` | 5000, 5000, 5000 |
| S02 | `{}`, sort `{timestamp: 1}`, `limit: 1` (Axon's tail token) | `LIMIT <- FETCH <- IXSCAN(orderedEventStreamIndex)` | 1, 1, 1 |
| S03 | `{}`, sort `{timestamp: 1}` | `SORT <- FETCH <- IXSCAN(_id_)` | 5000, 5000, 5000 |
| S04 | `{payloadType: "type-1"}` (unindexed), sort `{timestamp: 1, sequenceNumber: 1}` | `SORT <- FETCH <- IXSCAN(_id_)` | 1250, 1250, 1250 |
| S05 | as S04, `limit: 1` | `LIMIT <- FETCH <- IXSCAN(orderedEventStreamIndex)` | 1, 1, 1 |
| S06 | `{}`, sort `{tags: 1}` (multikey index) | `SORT <- FETCH <- IXSCAN(_id_)` | 5000, 5000, 5000 |
| S07 | `{}`, sort `{sequenceNumber: 1}` (an index's second field) | `SORT <- FETCH <- IXSCAN(_id_)` | 5000, 5000, 5000 |
| S08 | `{}`, sort `{_id: 1}`, `limit: 1` | `LIMIT <- COLLSCAN` | 1, 1, 1 |

* With a `limit`, an index whose order is the sort's is scanned unbounded and the scan stops at the
  limit (S02, S05). Its `IXSCAN` stage has `hasOrderBy: true`, and `indexFilterSet` holds
  `{timestamp: {$range: {orderByScan: 1}}}`.
* Without a `limit`, the same reads sort every matching document (S01, S03, S04), including Axon's
  tail stream, whose `batchSize` doesn't bound the read.
* A sort on a multikey index's field (S06) or on a field that isn't an index's first (S07) is never
  read from the index.

## A sort in the reverse of an index's order

| Case | Read | Plan | Counts |
|---|---|---|---|
| R01 | `{aggregateIdentifier: "agg-7"}`, sort `{sequenceNumber: -1}`, `limit: 1` (Axon's `lastSequenceNumberFor`) | `LIMIT <- SORT <- FETCH <- IXSCAN(uniqueAggregateIndex)` | 1, 1, 1 |
| R02 | as R01, no `limit` (Axon's snapshot read) | `SORT <- FETCH <- IXSCAN(uniqueAggregateIndex)` | 100, 100, 100 |
| R03 | `{}`, sort `{timestamp: -1, sequenceNumber: -1}`, `limit: 1` | `LIMIT <- FETCH <- IXSCAN(orderedEventStreamIndex)` | 1, 1, 1 |
| R04 | `{}`, sort `{timestamp: 1, sequenceNumber: -1}`, `limit: 1` | `LIMIT <- SORT <- FETCH <- IXSCAN(orderedEventStreamIndex)` | 1, 1, 1 |

* R03 reads the index backwards: `indexFilterSet` has `orderByScan: -1` for both fields, though the
  stage's `direction` is still `"Forward"`.
* R01 scans `uniqueAggregateIndex` with the equality bound (`isBitmap: true`) and sorts what it read.
  Its counts say one key and one document, which doesn't fit a bitmap scan of the aggregate's 100
  entries followed by a sort. The counts in these replies were not checked further.
* R04's directions match neither the index's order nor its reverse: the index's first field is read in
  order and the documents are then sorted.

## Results

| Case | Read | Result |
|---|---|---|
| D01 | S02's read | `_id: 0`, the earliest timestamp |
| D02 | R01's read | `_id: 4957`, `agg-7`'s highest `sequenceNumber` (99) |
