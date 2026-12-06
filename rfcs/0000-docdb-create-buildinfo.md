# docdb: `create` and `buildInfo`

Status: Draft

Authors:

* Chris Mowforth

docdb is a clean-room implementation. Everything this RFC says about wire-visible behaviour comes from
`mongo/papertrail/research`, from decisions recorded here, or from an experiment against Microsoft's
MIT-licensed DocumentDB (see Sources).


# Summary

`mongo/papertrail/research/05-core-command-specifications.md` specifies two commands docdb doesn't
dispatch: `create`, which drivers send for `createCollection`, and `buildInfo`, which drivers and tools
send to find out what server they are talking to. Today both fail as unknown commands.

This RFC adds:

* **`create`**: makes an empty collection, which `listCollections` lists from then on. A `create` of a
  collection that exists succeeds and changes nothing, as DocumentDB does when the options match.
  Options that would make the collection behave differently from any other docdb collection (capped,
  validated, a view, a time series, ...) are rejected. Options that change nothing are accepted.
* **`buildInfo`** (and `buildinfo`, which the Node driver sends): reports version `7.0.0`, as DocumentDB
  does, with the fields DocumentDB returns.


# Motivation

* **Drivers' `createCollection` fails on docdb.** Applications and frameworks that create their
  collections up front, rather than letting the first insert create them, can't start. The command's
  shape is in the research; only its behaviour around existing collections and options is left open,
  which the experiment settles.
* **`buildInfo` fails on docdb.** The research says the driver treats the reply as opaque and needs only
  `ok: 1` and `version` (05, `buildInfo`). Tools and test suites call it to show or check the server's
  version, and the Node driver's `admin().buildInfo()` and `admin().serverInfo()` send it.


# Guide Implementation

## `create`

```
{create: "jobs"}
→ {ok: 1}

{listCollections: 1, filter: {name: "jobs"}}
→ {cursor: {firstBatch: [{name: "jobs", type: "collection", options: {}, ...}], ...}, ok: 1}
```

The new collection is empty, has only the `_id` index, and is the same as one an insert or
`createIndexes` made: inserts, reads, indexes and `drop` work on it as on any other. A `create` in a
database that doesn't exist creates the database.

**A collection that exists.** `create` succeeds and changes nothing, whether `create`, an insert or
`createIndexes` made the collection:

```
{create: "jobs"}   // again
→ {ok: 1}
```

So does the driver's `createCollection` called twice. DocumentDB does the same when the options match
(C02 to C04, D02), and a docdb collection never has options to differ.

**Options.** An option that would change how the collection behaves is rejected with `BadValue`, never
ignored, and nothing is created:

```
{create: "jobs", capped: true, size: 4096}
→ {ok: 0, code: 2, codeName: "BadValue", errmsg: "create option 'capped' is not supported"}
```

## `buildInfo`

```
{buildInfo: 1}
→ {version: "7.0.0", versionArray: [7, 0, 0, 0], bits: 64, maxBsonObjectSize: 16777216, ok: 1}
```

on any database, spelled `buildInfo` or `buildinfo`.


# Reference Implementation

## `create`: the command

```
{
  create:  <collection name>,      // a string
  <options>...                     // see Options
  writeConcern?, comment?, maxTimeMS?, ...   // accepted and ignored
}
→ {ok: 1}
```

The reply is `{ok: 1}` alone. The research says the driver doesn't read the body (05, `create`).

* **Name.** A string, else `TypeMismatch` (N01, N10). Validated as every command validates a collection
  name (`Namespace::new`): not empty and no NUL, else `BadValue`.

  **Departing from DocumentDB 1.2.0,** which also rejects names with `$`, names starting with `.` or
  `system.`, and namespaces over 235 bytes, with 73 `InvalidNamespace` (N02 to N04, N06, N09). docdb's
  insert and `createIndexes` create such collections today. `create` follows them, so that whatever an
  insert can create, `create` can create. Tightening names would change every command, and is left out
  (see Rationale).
* **Creating.** In one write transaction, under the collection's read gate as insert, update and delete
  are: the `document` crate's `Collection::create` writes the collection record if it isn't there. That
  record is the one an insert writes, so the collection outlives its last document and is listed, as one
  an insert made is. A write conflict reruns the transaction, up to the configured retry count.
* **Existing collections.** `{ok: 1}`. Nothing visible changes: a collection that has a collection record
  keeps it, and one that has documents but no record gains the record, which every insert would have
  written. The option checks come first, so a `create`
  with an unsupported option fails even when the collection exists, as on DocumentDB (E01).

## Options

The rule is `find`'s: an option that would change behaviour is an error, never silently ignored. An
option counts as set if `find`'s rule (`is_set`) says so: present and not `null`, `false` or `{}`.

**Rejected** with `BadValue` "create option '<name>' is not supported", when set:

| Option | Why | DocumentDB 1.2.0 |
|---|---|---|
| `capped` (true), and `max` with it | docdb has no capped collections | rejects (O01, O02, O05) |
| `validator` (non-empty) | docdb validates no documents | supports (O06) |
| `viewOn`, `pipeline` | docdb has no views | supports views (O12, O13) |
| `timeseries` | no time series collections | rejects (O17) |
| `collation` | no collations | rejects (O15, O16) |
| `clusteredIndex` | no clustered indexes | rejects (O19) |
| `encryptedFields` | no queryable encryption | rejects (O21) |
| `changeStreamPreAndPostImages` | no change streams | rejects (O20) |
| `autoIndexId` (false) | every docdb collection has the `_id` index | rejects (O28) |
| `idIndex`, unless its `key` is `{_id: 1}` | the same | accepts the default (O27) |

`capped` must be a boolean or a number, and `validator` and `idIndex` documents, else `TypeMismatch`
(O25, O26). Those are the options whose value is read.

**Accepted, and changing nothing:**

* `capped: false`; `size` and `max` without `capped: true` (O03, O04);
* `validator: {}`, and `validationLevel` and `validationAction`: with no validator there is nothing for
  them to govern. DocumentDB keeps them in the collection's `options` (O07 to O09); docdb lists every
  collection with `options: {}`, and keeps none;
* `storageEngine`, `indexOptionDefaults`, `expireAfterSeconds` (which only a time series or a clustered
  index would use, both rejected), `flags` (O10, O11, O18, O29);
* `writeConcern`, `comment`, `maxTimeMS`, and the other fields every command may carry (O22, O23, O30).

**Unknown fields are ignored**, as `find` and `aggregate` ignore them. **Departing from DocumentDB,**
which rejects them with 40415 `UnknownBsonField` (O24).

**Codes.** `BadValue` for "not supported", `TypeMismatch` for a field of the wrong type, as in `find` and
`aggregate`. DocumentDB uses 115 `CommandNotSupported` and 72 `InvalidOptions` for these. They are not
adopted: drivers don't branch on them.

## `buildInfo`

```
{buildInfo: <any>, ...}    // or buildinfo
→ {
    version: "7.0.0",
    versionArray: [7, 0, 0, 0],      // int32s
    bits: 64,                        // int32
    maxBsonObjectSize: 16777216,     // int32: the wire module's MAX_BSON_OBJECT_SIZE
    ok: 1
  }
```

* **Dispatched as `buildInfo` and `buildinfo`.** The Node driver's helpers send the lower-case spelling
  (B08, B09). DocumentDB answers both (B01, B03).
* **On any database, with any value and any other fields** (B02, B04 to B06).
* **Decision: version `7.0.0`, as DocumentDB reports** (B01). The research gives only an example version
  and says drivers treat the reply as opaque (05, `buildInfo`). A version reported by a deployed
  MongoDB-compatible server, rather than one made up, keeps tools that check the major version treating
  docdb as a current server.
* **`hello` keeps `maxWireVersion: 25`**, the newest wire version the research's driver supports
  (`04-connection-handshake.md`). DocumentDB pairs `7.0.0` with `maxWireVersion: 21` (B07). The two
  answer different questions: the wire version decides what drivers send, and docdb implements what
  version 25 drivers send for the commands it supports. `buildInfo` doesn't take part in that
  negotiation.
* **The fields are DocumentDB's** (B01), not the research's longer list (`gitVersion`, `sysInfo`,
  `allocator`, `openssl`, ...). The research says `ok` and `version` are enough, and the others would
  describe a build docdb isn't.

## Code layout

* `src/docdb/admin.rs`: `create` beside `drop`, and `build_info`.
* `src/docdb/command.rs`: dispatch of `create`, `buildInfo` and `buildinfo`.

## Testing

* **Integration (Deno), `test/docdb_create_test.ts`.** The experiment's cases by id, asserting docdb's
  behaviour, and its departures as departures:
  * a created collection is listed, empty, has the `_id` index alone, takes inserts and indexes, and can
    be dropped and created again (C01, C05 to C07);
  * `create` of an existing collection, made by each of `create`, insert and `createIndexes`, succeeds
    and leaves its documents and indexes alone (C02 to C04);
  * each option in Options, accepted or rejected, and a rejected `create` leaves nothing behind, even on
    an existing collection (E01);
  * names (N01 to N11);
  * the Node driver's `createCollection`, twice and with `capped` (D01 to D03);
  * `buildInfo` and `buildinfo` on `admin` and another database, and the driver's `buildInfo()` and
    `serverInfo()` (B01 to B06, B08, B09).
* **Rust units.** Option parsing: each option set and unset, and the type errors.


# Drawbacks

* **A version docdb isn't.** `buildInfo` says `7.0.0`. A tool that keys behaviour on that version, beyond
  what docdb supports, will find out from the commands it then sends failing.
* **Lax names stay lax.** `create` accepts the names DocumentDB rejects (`$`, a leading `.`, `system.`,
  long namespaces), because insert does.
* **Options are not kept.** `validationLevel` and `validationAction` are accepted and forgotten, where
  DocumentDB keeps them. Nothing in docdb reads them, and `listCollections` reports `options: {}` as it
  does for every collection.


# Rationale / Alternatives

* **`NamespaceExists` on any existing collection.** Stricter, but it departs from DocumentDB, and a
  second `createCollection` from a driver would throw. docdb collections have no options to differ, so
  DocumentDB's "same options, no error" always applies.
* **Rejecting unknown fields, as DocumentDB.** Safer against typos, but inconsistent with docdb's other
  commands, whose RFCs chose to ignore them.
* **Accepting and ignoring `validator`, or views.** Silently ignoring a validator would let documents in
  that the client expects refused. That breaks the rule every docdb command follows.
* **Tightening collection names here.** Applying DocumentDB's name rules to `create` alone would make
  `create` refuse names an insert accepts. Applying them everywhere changes existing commands and stored
  data's reachability, and needs its own decision.
* **Invar's own version in `buildInfo`.** Honest, but tools that parse the major version would take
  docdb for an old server.
* **The research's full field list.** It describes a build (git version, allocator, OpenSSL) that docdb
  doesn't have, and the research says the driver doesn't read it.


# Sources

* `mongo/papertrail/research/05-core-command-specifications.md`: `create` and `buildInfo`, request and
  reply.
* `mongo/papertrail/research/04-connection-handshake.md`: wire versions.
* `mongo/papertrail/experiments/DocumentDB/results/2026-12-06-pg17-1.2.0-create/README.md`: the
  experiment, DocumentDB 1.2.0, cases C, N, O, E, D and B. Every behaviour of DocumentDB's cited here is
  observed there, on that build.


# Unresolved Questions

None at present.
