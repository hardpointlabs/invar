# `create` and `buildInfo`, DocumentDB 1.2.0

## Build and environment

* Image: `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23` (the same build as the
  2026-12-04 and 2026-12-05 runs).
* Run on 2026-12-06, started as in `../../README.md` (telemetry off, `UseLocalHost`, `--skip-init-data`),
  with the MongoDB Node driver from `test/deno.json`.
* Script: `../../create_buildinfo.ts`. Its output, `create_buildinfo.json`, holds each case's command and
  the full reply or error as canonical Extended JSON. The case ids below are the ones in that file. A case
  `X-list` is the `listCollections` entry for the collection case `X` tried to create.

Everything below is **observed** on this build alone. What Invar adopts is decided in the RFC that cites
these cases.

## `create`: the basics

| Case | Command | Result |
|---|---|---|
| C01 | `{create: "a"}` | `{ok: Double(1)}`. `listCollections` lists `a` with `type: "collection"`, `options: {}`, `info: {readOnly: false, uuid}` and the `_id_` index; `find` returns nothing; `listIndexes` gives `_id_` alone |
| C02 | `create` of `a` again | `{ok: 1}`: no error |
| C03 | `create` of `b`, which an insert created | `{ok: 1}` |
| C04 | `create` of `c`, which `createIndexes` created | `{ok: 1}` |
| C05 | `create` in a database that doesn't exist | `{ok: 1}`; `listDatabases` then lists the database |
| C06 | insert into `a` after C01 | inserted; `find` returns it |
| C07 | `drop` of `a`, then `create` of `a` | `{ok: 1}`; `find` returns nothing |

## `create`: names

| Case | Name | Result |
|---|---|---|
| N01, N10 | `1`; `null` | error 14 `TypeMismatch`, "The BSON field 'create.create' has an incorrect type ..." |
| N02 | `""` | error 73 `InvalidNamespace` |
| N03 | `"x$y"` | error 73, "Collection name provided is invalid" |
| N04 | `"system.foo"` | error 73, "System namespace provided is invalid" |
| N05 | `"x.y"` | `{ok: 1}` |
| N06 | `".x"` | error 73, "Collection names must not begin with the '.' character" |
| N07 | a name with a NUL byte | error 73, "namespaces cannot have embedded null characters" |
| N08 | 200 characters | `{ok: 1}` |
| N09 | 300 characters | error 73, "Full namespace must not exceed 235 bytes." |
| N11 | `"a b é"` | `{ok: 1}`, listed under that name |

## `create`: options

Accepted (`{ok: 1}`), and what `listCollections` then shows as the collection's `options`:

| Case | Options | `options` listed |
|---|---|---|
| O03 | `capped: false` | `{}` |
| O04 | `size: 4096` without `capped` | `{}` |
| O06 | `validator: {x: {$type: "int"}}` | the validator, with `validationLevel: "strict"` and `validationAction: "error"` added. An insert the validator refuses fails with write error 121, "Document failed validation" (O06-insert) |
| O07 | `validator: {}` | `{validator: {}, validationLevel: "strict", validationAction: "error"}` |
| O08 | `validationLevel: "strict"`, `validationAction: "error"`, no validator | those two |
| O09 | `validationLevel: "off"` | `{validationLevel: "off", validationAction: "error"}` |
| O10, O11 | `storageEngine: {}`; `indexOptionDefaults: {}` | `{}` |
| O12 | `viewOn: "b"`, `pipeline: [{$match: {}}]` | a view: `type: "view"`, `info: {readOnly: true}`, `idIndex: null`. `find` on it reads `b` (O12-find); an insert into it is error 166 `CommandNotSupportedOnView` (O12-insert) |
| O13 | `viewOn` without `pipeline` | a view |
| O18 | `expireAfterSeconds: 60` alone | `{}` |
| O22, O23, O30 | `writeConcern`; `comment`; `maxTimeMS` | `{}` |
| O27 | `idIndex: {key: {_id: 1}, name: "_id_"}` | `{}` |
| O29 | `flags: 1` | `{}` |

Rejected, and the collection not created (each `X-list` is empty):

| Case | Options | Error |
|---|---|---|
| O01, O02, O05 | `capped: true`, with or without `size` and `max` | 115 `CommandNotSupported`, "Capped collections not supported yet" |
| O14 | `pipeline` without `viewOn` | 72 `InvalidOptions`, "'viewOn' needs to be specified." |
| O15, O16 | `collation`, including `{locale: "simple"}` | 115, "Collation is currently not supported" |
| O17 | `timeseries` | 115, "Time series data collections are currently not supported" |
| O19 | `clusteredIndex` | 115, "clusteredIndex not supported yet" |
| O20 | `changeStreamPreAndPostImages` | 115, "changeStreamPreAndPostImages is currently unsupported" |
| O21 | `encryptedFields` | 115, "encryptedFields not supported yet" |
| O24 | an unknown field, `bogus: 1` | 40415 `UnknownBsonField`, "BSON field 'create.bogus' is an unknown field" |
| O25 | `capped: "yes"` | 14 `TypeMismatch`; the valid types listed are bool, long, int, decimal and double |
| O26 | `validator: 1` | 14 `TypeMismatch`, "should be of type 'object'" |
| O28 | `autoIndexId: false` | 72 `InvalidOptions`, "'autoIndexId' must be true" |

## `create` of a collection that exists, with options

| Case | What | Result |
|---|---|---|
| E01 | `a` exists (no options); `create` it with `capped: true` | 115, the capped error: the option is checked first |
| E02 | the same for a name with no collection (O01 failed) | 115 |
| E03 | `create` of that name again without options | `{ok: 1}`: O01 left nothing behind, so this creates it |
| E04 | `a` exists (no options); `create` it with `validator: {}` | 48 `NamespaceExists`, "Namespace create_exp.a already exists but with different configuration options: { }" |
| E05 | `create` over the view `o12`, without options | 48 `NamespaceExists`, naming the view's options |

So a `create` of a name that exists succeeds when its options match the existing collection's, and fails
with 48 when they differ (E04, E05; and C02 to C04, where both have none).

## What the Node driver sends

| Case | Helper | Command | Result |
|---|---|---|---|
| D01 | `db.createCollection("d1")` | `{create: "d1"}` | resolves to the collection |
| D02 | the same again | `{create: "d1"}` | resolves again: no error, as C02 |
| D03 | `createCollection("d3", {capped: true, size: 4096})` | `{create: "d3", capped: true, size: 4096}` | rejects with 115 |

## `buildInfo`

| Case | Command | Result |
|---|---|---|
| B01 | `{buildInfo: 1}` on `admin` | `{version: "7.0.0", versionArray: [7, 0, 0, 0], bits: 64, maxBsonObjectSize: 16777216, ok: Double(1)}`, every number an int32. No other fields |
| B02 | on another database | the same |
| B03 | `{buildinfo: 1}`, lower case | the same |
| B04, B06 | `buildInfo: 0`; `buildInfo: "x"` | the same: the value isn't checked |
| B05 | with an unknown field | the same |
| B07 | `hello`, for comparison | `minWireVersion: 0`, `maxWireVersion: 21`, `msg: "isdbgrid"`, `internal: {documentdb_versions: ["1.2-0", "1.2.0"]}` |
| B08, B09 | the driver's `admin().buildInfo()` and `admin().serverInfo()` | both send `{buildinfo: 1}`, **lower case**, and resolve to B01's reply |
