# Pilot, DocumentDB 0.104 (superseded)

Superseded by `../2026-12-04-pg17-1.2.0`. Kept because an earlier draft of the query planning RFC cited
it.

* Image: `ghcr.io/microsoft/documentdb/documentdb-local:latest`, digest
  `sha256:0fcf634531c1917ad0855ff9f4354aca0a5c5d8e435f08250568deb37eeb0ad5`. DocumentDB 0.104-0;
  `buildInfo` reports version 7.0.0.
* Run on 2026-12-04 with the MongoDB Node driver, via the scripts here. Their output was not written as
  JSON: `pilot_hint_explain.out` is the console output; `probe.ts`'s was not kept.

## What was observed

* `probe.ts`, two documents, index `{a: 1}`, `find({a: 1}).explain()`: the winning plan was a single
  `COLLSCAN` stage with the filter as `runtimeFilterSet`.
* `pilot_hint_explain.ts`, 5,000 documents, indexes `{a: 1}`, `{a: 1, b: -1}`, `{tags: 1}`: `hint` had no
  visible effect. Hinting `{a: 1}` by name or by key, an index the filter doesn't constrain, or
  `{$natural: 1}` all still used `{a: 1, b: -1}`. A hint naming no index, or of type int, returned results
  without an error.

## Why it's superseded

This build predates `hint` support. DocumentDB's changelog (documented, `microsoft/documentdb` at commit
`39b6e84`, `CHANGELOG.md`) lists "Support for index hints for find/aggregate/count/distinct" under
v0.106-0, of August 29, 2025. The `ghcr.io/microsoft/...` image stops at 0.104; later releases are
published under `ghcr.io/documentdb/documentdb/documentdb-local`.
