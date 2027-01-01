# `writeConcern`, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23` (the same build as the
  earlier 1.2.0 runs).
* Run on 2026-12-31, started as in `../../README.md` (telemetry off, `UseLocalHost`, `--skip-init-data`),
  with the MongoDB Node driver from `test/deno.json`.
* Script: `../../write_concern.ts`. Its output, `write_concern.json`, holds each case's command and the full
  reply as canonical Extended JSON. A case `X-there` counts the document that case `X` inserted.

Everything below is **observed** on this build alone.

## What it does

No case shows `writeConcern` having any effect. None is refused, none gets a `writeConcernError`, and every
insert is there afterwards.

| Cases | Write concern | Result |
|---|---|---|
| W01, W03 to W12 | `{}`; `w` of 1, `"majority"`, 2, 50, 51, -1, `"someTag"`, `{dc: 1}`, `true`, `null` | `{n: 1, ok: 1}` |
| W02, J06 | `w: 0`, alone and with `j: true` | inserted (the `{ok: 1}` is the driver's, which doesn't wait for a reply) |
| J01 to J05 | `j` of `true`, `false`, 1, `"yes"`; `"majority"` with `j: false` | `{n: 1, ok: 1}` |
| T01 to T06 | `wtimeout` of 5000, 0, -1, `"soon"`, 1.5; `w: 2` with `wtimeout: 100` | `{n: 1, ok: 1}` |
| X01 to X03 | `"majority"` instead of a document; `null`; an unknown field | `{n: 1, ok: 1}` |
| C01 to C04 | `{w: "someTag", j: "yes"}` on `update`, `delete`, `findAndModify`, `create` | as without it |
| C05 | `{w: 1}` on `find` | as without it |
| C06 | `{w: "majority", j: true}` on a duplicate insert | the duplicate's `writeErrors`, and no `writeConcernError` |
| TX1 to TX4 | none; `"majority"` with `j: true` on the commit; `j: true` on the insert; `w: 2` with `wtimeout` on the commit | committed |

Whether a write is durable when DocumentDB acknowledges it can't be seen from replies, and wasn't tested.

The Node driver adds to a transaction's write concern: for `{w: "majority", j: true}` it sent
`{w: "majority", wtimeout: 10000, j: true}` with the commit (TX2).

## What docdb does with this

See `src/docdb/write_concern.rs`. Like DocumentDB, docdb accepts a `w` above 1 or a tag set on its one node.
It departs in two ways, on purpose: it waits for durability when asked to, and a malformed write concern is an
error (W08, W10, W11, J03, J04, T03, T04, X01, C01 to C04), rather than a request for durability that is
silently dropped.
