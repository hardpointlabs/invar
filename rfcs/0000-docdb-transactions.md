# docdb: transactions over several commands

Status: Draft

Authors:

* Chris Mowforth

Builds on: "Query planning: access paths in `document`, planning in `docdb`"
(`rfcs/0000-document-query-planning.md`), whose cursors this extends, and RFC 0004 (writer handover), whose
acknowledgement levels it relies on.

docdb is a clean-room implementation. What this RFC says about wire-visible behaviour comes from
`mongo/papertrail/research`, from the Apache-licensed Go driver (v2.11.0), or from decisions recorded here.
See Sources for the few error codes that come from none of these.


# Summary

Every docdb command runs in a store transaction of its own. A client can't make several commands apply
together, or read twice from one snapshot.

This RFC adds MongoDB's client transactions: sessions in the handshake, commands that carry a session id and
a transaction number and run in one store transaction, `commitTransaction`, `abortTransaction` and
`endSessions`. The store's snapshots, read-your-writes and conflict detection are used as they are.

A commit records itself in the store together with the data it commits. A client that lost the reply and
asks again gets the right answer, even from another process.


# Motivation

plume, a mail server with a database per mailbox, keeps a mailbox's counters, folders and messages in
separate documents that must change together. Each of its transactions starts by raising a counter with
`findAndModify`, which serializes the writers of one mailbox: of two that overlap, one fails and is retried.

On docdb it fails before its first command: the handshake doesn't offer sessions, and the Go driver refuses
to start one.


# Guide Implementation

```
{hello: 1}
→ {..., logicalSessionTimeoutMinutes: 30, ok: 1}

{findAndModify: "account", ..., lsid: {id: UUID}, txnNumber: 1, autocommit: false, startTransaction: true}
{insert: "emails", ..., lsid: {id: UUID}, txnNumber: 1, autocommit: false}
{commitTransaction: 1, lsid: {id: UUID}, txnNumber: 1, autocommit: false}
→ {ok: 1}
```

* The first command fixes the snapshot. The transaction reads it, and its own writes; nobody else sees those
  until the commit applies them all.
* Any error aborts the transaction. That includes a write error, which comes in an `ok: 1` reply.
* Two transactions that wrote the same document can't both commit. The second to commit gets:

  ```
  {ok: 0, code: 112, codeName: "WriteConflict", errorLabels: ["TransientTransactionError"], errmsg: ...}
  ```

  The label tells the driver that nothing was applied and the whole transaction can run again. Drivers'
  `withTransaction` does so.
* A transaction can stay open for 60 seconds.

Commands that can run in a transaction: `find`, `aggregate`, `distinct`, `getMore`, `killCursors`, `insert`,
`update`, `delete` and `findAndModify`. Others fail with `OperationNotSupportedInTransaction`. An insert may
create its collection.


# Reference Implementation

## Sessions

`hello` advertises `logicalSessionTimeoutMinutes: 30`. Drivers then send an `lsid` with every command, which
is ignored outside a transaction, and `endSessions` when they close.

Drivers send retryable writes (a `txnNumber` without `autocommit: false`) only to replica sets and sharded
clusters, and docdb describes itself as a standalone. One that arrives anyway fails with `IllegalOperation`:
running it as a plain write would apply it twice if it were sent twice.

`readConcern: {level: "snapshot"}` outside a transaction, and `atClusterTime` anywhere, are now rejected.
They used to be ignored, but with sessions a driver can offer snapshot reads across several commands, and
docdb would silently not provide them. Other read concerns are still ignored.

## The registry

`Transactions` maps a session id to the session's latest transaction number and its state:

| State | Meaning | `commitTransaction` | another command |
|---|---|---|---|
| Open | holds the store transaction | commits | runs in it |
| Committed | | `ok` | `TransactionCommitted` |
| Unknown | the store didn't say if the commit was applied | asks the store | `TransactionCommitted` |
| Aborted | by the client, an error, a conflict or expiry | the error that aborted it | the same |

A session's commands take turns on its entry, so a repeated commit waits for the first and gets its outcome.
A number below the latest is `TransactionTooOld`. A higher one with `startTransaction` aborts what is open and
starts another; without, it is `NoSuchTransaction`.

A transaction is taken out of the registry while a command runs in it, and counts as aborted until it is put
back. A command cut off part-way can't leave half its writes in an open transaction.

## Commands

A command gets its store transaction from `CommandTx`, which is either one of its own or the client's.
Committing or discarding the client's does nothing. The commands are otherwise unchanged, with two
exceptions: nothing reruns after a conflict, since conflicts only show at the commit, and a multi-document
update that fails part-way, which otherwise reruns without the failed statement, reports the error and
aborts.

## Remembering commits

If the connection breaks during `commitTransaction`, the driver sends it again. The answer matters: told
that the transaction isn't there, the driver runs it again, and an `$inc` applies twice. Remembering outcomes
in memory isn't enough. If the process dies after the store has the commit, or a new writer takes over, the
retry reaches a process that has never heard of it.

So the commit adds one key to its store transaction:

```
'S' ++ "transaction" ++ session id (16 bytes)   →   transaction number, i64 BE; expires after 30 minutes
```

The key is there if and only if the data is. A process that doesn't know a transaction, or doesn't know what
became of its commit, flushes the store, then reads the key:

* the same number: it committed;
* a lower number, or no key: it didn't, and can't any more, since only one process can write to the store;
  the reply is `NoSuchTransaction` with `TransientTransactionError`;
* the store fails or doesn't answer in 5 seconds: the reply has the label `UnknownTransactionCommitResult`,
  on which drivers send the commit again rather than the transaction.

A commit gets that last label too when the store fails in any way but a conflict, including the timeout at
`AckLevel::Durable`.

At `AckLevel::Buffered` a crash can lose a commit that was acknowledged, as for any docdb write, unless its write
concern asked for more (see *Write concern*). The key is
lost with the data, so a client still asking about it is told the truth.

Each session has one key, rewritten by every commit, and drivers reuse sessions. A transaction that wrote
nothing writes no key.

## Write concern

`writeConcern` on a command that writes chooses when it is acknowledged, and on `commitTransaction` it covers the
whole transaction:

* `{j: true}`, `{w: "majority"}` or any other `w` above 1: once the write would survive a crash. There is one node, so
  this is the most any of them can be given.
* nothing, `{w: 1}` or `{j: false}`: once it is applied, as before.

If that can't be confirmed, or not within `wtimeout`, the reply is `ok: 1` with a `writeConcernError`, as the write
has been applied. On a commit it carries `UnknownTransactionCommitResult`, and a repeated commit waits again.
See `src/docdb/write_concern.rs`.

## Collection gates

A write holds its collection's read gate from before its snapshot until it commits, which keeps index builds
and drops from running under it (`src/document/gate.rs`). A transaction doesn't know in advance which
collections it will write, so it takes a gate at the first write to a collection, after the snapshot. An
index built in between wouldn't be in the snapshot, and the write would leave its document out of the index.

`CatalogGates` therefore counts releases of write gates. A transaction takes a mark before its snapshot, and
once it has a gate, checks that the collection's write gate wasn't released since. If it was, the write fails
with `WriteConflict`, and the retry has a newer snapshot. What is remembered is limited to releases newer
than the oldest open transaction.

Transactions hold several gates, and so does `dropDatabase`, so they can wait for each other. A transaction
gives up on a gate after one second, with `LockTimeout` and `TransientTransactionError`.

## Cursors

A cursor opened in a transaction reads its later batches in that transaction. Only the transaction's own
`getMore` finds it, and it closes when the transaction ends.

## Expiry

The listener looks once a second for transactions open for more than 60 seconds and aborts them, releasing
their gates and snapshots. A transaction past its time is also refused if a command gets there first. One
running a command is left until the command is done.

The limit must stay below the 300 seconds after which SlateDB's garbage collector may delete files that a
snapshot still reads (`min_age`, its default).

## Errors

| Code | When | Label |
|---|---|---|
| `WriteConflict` (112) | a conflict at the commit, or a changed catalog | `TransientTransactionError` |
| `LockTimeout` (24) | a gate took too long | `TransientTransactionError` |
| `NoSuchTransaction` (251) | not open: never started, aborted or expired | `TransientTransactionError`, except from `abortTransaction` |
| `TransactionTooOld` (225) | the session has a later one | |
| `TransactionCommitted` (256) | a command or an abort after the commit | |
| `OperationNotSupportedInTransaction` (263) | a command that can't run in a transaction | |
| `IllegalOperation` (20) | a retryable write | |

Outside transactions, a write that runs out of reruns now fails with `WriteConflict` too. It was
`InternalError`.

## Testing

* `src/docdb/transaction.rs`: every rule above, on SlateDB and Fjall.
* `test/docdb_transaction_test.ts`: through the Node driver.
* `tests/crash.rs`: a server killed around a commit, at both acknowledgement levels, then restarted and sent
  the commit again. Its answer must match the data.
* plume's own store tests, through the Go driver, with `$inc` merged in. Not part of this repository.


# Drawbacks

* Conflicts show at the commit, not at the write. A transaction bound to fail does all its work first, and
  many writers of one document waste more work than they would waiting for a lock.
* Every transaction that writes has one more key to write.
* An open transaction that has written to a collection holds up `createIndexes` and `drop` on it, and other
  writers queue behind those, for up to a minute.
* `createIndexes` counts as a change even if the index exists already. A transaction that began before one
  and writes after it is retried for nothing.
* A transaction's writes stay in memory until it commits. Their size isn't limited.


# Rationale / Alternatives

**Remember outcomes in memory only.** Simpler, and right as long as the process lives. A crash or a handover
in the wrong moment would apply a transaction twice, silently.

**Fail at the write if another open transaction has written the document.** It would find conflicts early. It
needs a lock table over keys, and the store's check at the commit is still needed against everything else.
It can be added later without changing the protocol.

**Compare a collection's indexes with a fresh snapshot, rather than counting gate releases.** It has no
false alarms, but misses a collection that was dropped and created again without indexes.

**Serializable isolation.** SlateDB can provide it. Snapshot isolation is what docdb's own commands use and
the store's default. On Fjall transactions are serializable either way, so they conflict more often: a
transaction that has read a whole collection conflicts with any concurrent insert into it.


# Sources

* `mongo/papertrail/research`: 04 (handshake), 06 (error labels; code 20), 07 (sessions, transaction fields).
* mongo-go-driver v2.11.0, Apache 2.0: `mongo/session.go`, `x/mongo/driver/operation.go` (what is retried,
  and on which labels), `LockTimeout`'s code in its tests.
* `WriteConflict`'s code and the limits on what plume needs: the request for this work.
* The codes and names of `NoSuchTransaction`, `TransactionTooOld`, `TransactionCommitted` and
  `OperationNotSupportedInTransaction` are in neither. They were written from general knowledge of the
  protocol, without consulting documentation. Drivers act on the labels, not on these codes.


# Unresolved Questions

> **Open Question:** should the 60 second limit, or a limit on a transaction's size, be configurable?
