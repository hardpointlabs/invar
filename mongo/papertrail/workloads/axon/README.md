# Axon workload harness

Runs Axon Framework with its MongoDB extension, unmodified, against docdb (or any server that speaks the
MongoDB wire protocol), and records every command the MongoDB Java driver sends. This is how the shapes in
the query planning RFC's "Workload: Axon" were captured. The integration cases built from them are in
`test/docdb_axon_test.ts`.

## What it uses, and the licence check

| Artifact | Version | Licence |
|---|---|---|
| `org.axonframework:axon-configuration`, and the Axon modules it pulls in (`axon-messaging`, `axon-modelling`, `axon-eventsourcing`, `axon-disruptor`) | 4.12.0 | Apache 2.0: the `axon` parent POM's `<licenses>`, and each module POM's header |
| `org.axonframework.extensions.mongo:axon-mongo` | 4.12.0 | Apache 2.0: its POM, its parent POM, and the header of every source file in its sources jar |
| `org.mongodb:mongodb-driver-sync` | 5.4.0 (axon-mongo's dependency) | Apache 2.0. Used as a client only; its source was not read |
| Jackson (`jackson-databind`, `jackson-datatype-jsr310`) | 2.17.2 | Apache 2.0 |

Axon's enterprise products (Axon Server, the AxonIQ event store) are not used and not consulted: they are
different technology from the MongoDB extension.

## The run

`harness.Main` is a small bank: `Account` aggregates take deposits, and a `TransferSaga` moves money
between them. It wires Axon up with `MongoEventStorageEngine` (snapshots every 25 events),
`MongoTokenStore`, two tracking processors of two segments each (a projection and the saga's) and
`MongoSagaStore`, all with Jackson serialization. It then:

1. opens 5 accounts and makes 60 deposits into each;
2. starts 10 transfers, each a saga that withdraws, credits the other account and ends;
3. waits for both processors to catch up;
4. calls the storage engine directly: `lastSequenceNumberFor`, `readEvents` from a sequence number,
   `readSnapshot`, `createTailToken` and `createHeadToken`.

With `-DdeadLetters=true` it adds a third processing group, `flaky`, with a
`MongoSequencedDeadLetterQueue`. Its handler fails the first time it sees every fifth deposit into
`account-1`, so that event and the rest of the account's events are enqueued. After the processors catch
up, the harness asks the queue for its sizes, reads every letter, and retries letters until the queue is
empty: each retry runs until the next event the handler hasn't seen yet fails.

The log has one JSON line per command: the command without `lsid`, `$db`, `$clusterTime`,
`$readPreference` and `apiVersion`, and a summary of the reply (`ok`, `n`, `nModified`, errors, the batch
length of a cursor) or the failure. Handshakes are left out.

`harness.Explain` reads a log and runs `explain` (`executionStats`) on one command of each shape, as a
`find`: a `find` as sent, and the filter (and sort) of an `update`, `delete` or `findAndModify`. It prints
the plan and the keys and documents examined.

`harness.SortCap` writes 110 MB of event-shaped documents into the database `sortcap` and sends Axon's
two reads from the tail of the stream, then the first one again with a `hint` of the stream's index.

## Running it

Needs Java 21 and Maven, and the daemon running with `--docdb-addr`. From this directory:

```sh
mvn -q dependency:copy-dependencies -DoutputDirectory=lib
javac -d out -cp 'lib/*' src/main/java/harness/*.java

../../../../target/debug/invar --backend fjall --path "$(mktemp -d)" --docdb-addr 127.0.0.1:27017 &

java -Ddisable-axoniq-console-message=true -cp 'out:lib/*' harness.Main mongodb://127.0.0.1:27017 commands.jsonl
java -cp 'out:lib/*' harness.Explain commands.jsonl mongodb://127.0.0.1:27017
java -cp 'out:lib/*' harness.SortCap mongodb://127.0.0.1:27017
```

Start each `harness.Main` run on an empty database: the account identifiers are fixed, and a second run
fails on the event store's unique index, as Axon should.

## Results: the dead-letter queue against docdb

Run on 2026-12-06 against docdb at `d9ae3b7` (the `docdb` branch with `aggregate` and `distinct`), Fjall
backend, a fresh data directory, `-DdeadLetters=true`. Everything here is observed in that one run.

* **The queue emptied.** The harness printed `dead letters: attempts=12 succeeded=1 flaky handled=300
  sequences left=0`, and `projected=300 sagaEnds=10`. All 56 letters of `account-1`'s sequence were
  evicted, by `delete`s naming `index` 0, 1, ..., 55 in that order: the sequence ran in order.
* **No command failed.** Every command the driver sent to `deadletters` replied `ok: 1`.
* **What was sent to `deadletters`**, by command:

  | Command | Count |
  |---|---|
  | `aggregate`, the count (`$match`, `$group` with `$sum: 1`) | 357 |
  | `aggregate`, the claim (`$match`, `$group` with `$first`, `$replaceRoot`, `$match`, `$sort`, `$project`) | 12 |
  | `distinct` of `sequenceIdentifier` | 17 |
  | `createIndexes`, `find`, `insert`, `update`, `delete`, `findAndModify` | 3, 136, 56, 67, 56, 11 |

  The same shapes as against DocumentDB (see the `aggregate` experiment's README). The counts differ
  slightly from that run's (369 counts there): the processors poll the queue, so how often depends on
  timing.

This run doesn't exercise `$first` choosing among letters whose ids are out of `index` order: the harness's
letters are enqueued by one process, with ObjectIds in `index` order. `test/docdb_axon_test.ts` covers that.
