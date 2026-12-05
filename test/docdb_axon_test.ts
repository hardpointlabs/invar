// The commands Axon's MongoDB extension (axon-mongo 4.12.0, Apache 2.0) sends,
// as captured by running Axon 4.12.0 unmodified against docdb, through the
// official MongoDB driver, against the docdb daemon run-tests.sh starts on
// :27017 (query planning RFC, "Workload: Axon").
//
// Each test seeds Axon's collections, with the indexes Axon creates, then sends
// one family of Axon's commands in the shapes captured: filters are an explicit
// top-level `$and`, timestamps of events are ISO-8601 strings, and those of
// tokens are epoch milliseconds. Reads assert the plan `explain` reports and
// compare their results with a scan of the records.
//
// Each test uses a database of its own, so tests don't see each other's data.
import { Db, Long, MongoClient, MongoServerError } from "mongodb";
import { assert, assertEquals, assertRejects } from "@std/assert";

const URI = "mongodb://localhost:27017/?directConnection=true&serverSelectionTimeoutMS=5000";

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

// deno-lint-ignore no-explicit-any
type Doc = any;

let dbCounter = 0;

function test(name: string, fn: (db: Db) => Promise<void>) {
  Deno.test({
    name: `docdb axon: ${name}`,
    ...opts,
    fn: async () => {
      const client = new MongoClient(URI);
      try {
        await client.connect();
        const db = `ax${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
        await fn(client.db(db));
      } finally {
        await client.close();
      }
    },
  });
}

const AGGREGATES = 5;
const EVENTS_PER_AGGREGATE = 40;
const START = Date.UTC(2026, 0, 1);

/** Event `i`: aggregates take turns, so each one's events are spread over the
 * stream. Every tenth timestamp repeats the one before it, as events appended
 * together can share a millisecond. */
function event(i: number): Doc {
  const ms = START + i - Math.floor(i / 10);
  return {
    aggregateIdentifier: `agg-${i % AGGREGATES}`,
    type: "Account",
    sequenceNumber: Long.fromNumber(Math.floor(i / AGGREGATES)),
    serializedPayload: `{"amount":${i}}`,
    timestamp: new Date(ms).toISOString(),
    payloadType: i % 3 === 0 ? "Opened" : "Deposited",
    payloadRevision: null,
    serializedMetaData: "{}",
    eventIdentifier: `event-${i}`,
  };
}

const EVENTS = AGGREGATES * EVENTS_PER_AGGREGATE;

/** Axon's event store: its two collections and three indexes, created as Axon
 * creates them, and the events appended one by one. */
async function eventStore(db: Db) {
  const events = db.collection<Doc>("domainevents");
  await db.command({
    createIndexes: "domainevents",
    indexes: [{ key: { aggregateIdentifier: 1, sequenceNumber: 1 }, name: "uniqueAggregateIndex", unique: true }],
  });
  await db.command({
    createIndexes: "domainevents",
    indexes: [{ key: { timestamp: 1, sequenceNumber: 1 }, name: "orderedEventStreamIndex" }],
  });
  await db.command({
    createIndexes: "snapshotevents",
    indexes: [{ key: { aggregateIdentifier: 1, sequenceNumber: 1 }, name: "uniqueAggregateIndex", unique: true }],
  });
  for (let i = 0; i < EVENTS; i++) await events.insertOne(event(i));
}

/** A `find`'s results, paging as Axon does, and the same read as a scan of
 * the records. */
async function bothWays(db: Db, collection: string, find: Doc): Promise<[Doc[], Doc[]]> {
  const run = (hint?: Doc) =>
    db.collection<Doc>(collection).find(find.filter, {
      sort: find.sort,
      limit: find.limit,
      projection: find.projection,
      batchSize: find.batchSize ?? 100,
      hint,
    }).toArray();
  return [await run(), await run({ $natural: 1 })];
}

/** `explain` of a `find`: the winning plan and the execution stats. */
async function explain(db: Db, collection: string, find: Doc): Promise<[Doc, Doc]> {
  const reply = await db.command({ explain: { find: collection, ...find }, verbosity: "executionStats" });
  return [reply.queryPlanner.winningPlan, reply.executionStats];
}

/** The plan as one line, leaf last: `LIMIT <- FETCH <- IXSCAN(name)`. */
function stages(plan: Doc): string {
  const out = [];
  for (let s = plan; s; s = s.inputStage) out.push(s.indexName ? `${s.stage}(${s.indexName})` : s.stage);
  return out.join(" <- ");
}

function ixscan(plan: Doc): Doc {
  let s = plan;
  while (s.stage !== "IXSCAN") s = s.inputStage;
  return s;
}

/** How many documents a collection holds. Not `countDocuments`: the driver
 * sends that as an `aggregate`, which docdb doesn't implement. */
async function count(db: Db, collection: string): Promise<number> {
  return (await db.collection<Doc>(collection).find({}).toArray()).length;
}

const seqs = (docs: Doc[]) => docs.map((d) => Number(d.sequenceNumber));
const eventIds = (docs: Doc[]) => docs.map((d) => d.eventIdentifier);

test("loading an aggregate reads its events from the unique index, in order", async (db) => {
  await eventStore(db);
  // AbstractMongoEventStorageStrategy.findDomainEvents, from a snapshot's
  // sequence number.
  const find = {
    filter: { $and: [{ aggregateIdentifier: "agg-2" }, { sequenceNumber: { $gte: 25 } }] },
    sort: { sequenceNumber: 1 },
    batchSize: 4,
  };
  const [planned, scanned] = await bothWays(db, "domainevents", find);
  assertEquals(seqs(planned), Array.from({ length: EVENTS_PER_AGGREGATE - 25 }, (_, i) => 25 + i));
  assertEquals(eventIds(planned), eventIds(scanned));

  const [plan, stats] = await explain(db, "domainevents", find);
  assertEquals(stages(plan), "FETCH <- IXSCAN(uniqueAggregateIndex)");
  assertEquals(ixscan(plan).indexUsage.bounds, [
    'aggregateIdentifier: ["agg-2", "agg-2"]; sequenceNumber: [25, end of numbers]',
  ]);
  assertEquals(stats.totalKeysExamined, EVENTS_PER_AGGREGATE - 25);
  assertEquals(stats.totalDocsExamined, EVENTS_PER_AGGREGATE - 25);
});

test("a processor starting at the tail streams the whole store from the index", async (db) => {
  await eventStore(db);
  // findTrackedEvents with no token: no filter, the stream's sort, Axon's
  // batch size and no limit.
  const find = { filter: {}, sort: { timestamp: 1, sequenceNumber: 1 }, batchSize: 100 };
  const [planned, scanned] = await bothWays(db, "domainevents", find);
  assertEquals(planned.length, EVENTS);
  assertEquals(eventIds(planned), eventIds(scanned));

  const [plan, stats] = await explain(db, "domainevents", find);
  // Sorted by the index, not in memory: a store larger than the sort cap can
  // still be streamed.
  assertEquals(stages(plan), "FETCH <- IXSCAN(orderedEventStreamIndex)");
  assertEquals(ixscan(plan).indexUsage.bounds, [
    "timestamp: [MinKey, MaxKey]; sequenceNumber: [MinKey, MaxKey]",
  ]);
  assertEquals(stats.totalKeysExamined, EVENTS);
});

test("the tail token reads one index key", async (db) => {
  await eventStore(db);
  // createTailToken: the earliest event.
  const find = { filter: {}, sort: { timestamp: 1 }, limit: 1 };
  const [planned, scanned] = await bothWays(db, "domainevents", find);
  assertEquals(eventIds(planned), ["event-0"]);
  assertEquals(eventIds(planned), eventIds(scanned));

  const [plan, stats] = await explain(db, "domainevents", find);
  assertEquals(stages(plan), "LIMIT <- FETCH <- IXSCAN(orderedEventStreamIndex)");
  assertEquals(stats.totalKeysExamined, 1);
  assertEquals(stats.totalDocsExamined, 1);
});

test("a processor resuming from a token reads from its timestamp, skipping events it has seen", async (db) => {
  await eventStore(db);
  // findTrackedEvents with a token: from the token's timestamp less the
  // look-back, without the events the token already tracks.
  const from = new Date(START + 120).toISOString();
  const seen = ["event-140", "event-141", "event-143"];
  const find = {
    filter: { $and: [{ timestamp: { $gte: from } }, { eventIdentifier: { $nin: seen } }] },
    sort: { timestamp: 1, sequenceNumber: 1 },
    batchSize: 100,
  };
  const [planned, scanned] = await bothWays(db, "domainevents", find);
  const inRange = Array.from({ length: EVENTS }, (_, i) => event(i)).filter((e) => e.timestamp >= from);
  const expected = inRange.filter((e) => !seen.includes(e.eventIdentifier));
  assertEquals(expected.length, inRange.length - seen.length);
  assertEquals(planned.length, expected.length);
  assertEquals(eventIds(planned), eventIds(scanned));

  const [plan, stats] = await explain(db, "domainevents", find);
  assertEquals(stages(plan), "FETCH <- IXSCAN(orderedEventStreamIndex)");
  assertEquals(ixscan(plan).indexUsage.bounds, [
    `timestamp: ["${from}", end of strings]; sequenceNumber: [MinKey, MaxKey]`,
  ]);
  // Only the events from the timestamp are read; the seen ones are read and
  // dropped by the filter.
  assertEquals(stats.totalKeysExamined, inRange.length);
});

test("an aggregate's last sequence number reads one key, scanning the index backward", async (db) => {
  await eventStore(db);
  // lastSequenceNumberFor.
  const find = { filter: { aggregateIdentifier: "agg-3" }, sort: { sequenceNumber: -1 }, limit: 1 };
  const [planned, scanned] = await bothWays(db, "domainevents", find);
  assertEquals(seqs(planned), [EVENTS_PER_AGGREGATE - 1]);
  assertEquals(eventIds(planned), eventIds(scanned));

  const [plan, stats] = await explain(db, "domainevents", find);
  assertEquals(stages(plan), "LIMIT <- FETCH <- IXSCAN(uniqueAggregateIndex)");
  assertEquals(ixscan(plan).direction, "Backward");
  assertEquals(ixscan(plan).indexUsage.bounds, [
    'aggregateIdentifier: ["agg-3", "agg-3"]; sequenceNumber: [MinKey, MaxKey]',
  ]);
  assertEquals(stats.totalKeysExamined, 1);
  assertEquals(stats.totalDocsExamined, 1);

  // Every event, newest first, paging backward through the index.
  const all = { filter: { aggregateIdentifier: "agg-3" }, sort: { sequenceNumber: -1 }, batchSize: 7 };
  const [newestFirst, scannedAll] = await bothWays(db, "domainevents", all);
  assertEquals(seqs(newestFirst), Array.from({ length: EVENTS_PER_AGGREGATE }, (_, i) => EVENTS_PER_AGGREGATE - 1 - i));
  assertEquals(eventIds(newestFirst), eventIds(scannedAll));
});

test("snapshots are replaced, pruned and read by aggregate", async (db) => {
  await eventStore(db);
  const snapshots = db.collection<Doc>("snapshotevents");
  const snapshot = (agg: string, seq: number) => ({
    aggregateIdentifier: agg,
    type: "Account",
    sequenceNumber: Long.fromNumber(seq),
    serializedPayload: `{"balance":${seq}}`,
    timestamp: new Date(START + seq).toISOString(),
    payloadType: "Account",
    payloadRevision: null,
    serializedMetaData: "{}",
    eventIdentifier: `snapshot-${agg}-${seq}`,
  });
  // appendSnapshot: one snapshot per aggregate, replaced in place.
  for (const seq of [9, 19, 29]) {
    for (let a = 0; a < AGGREGATES; a++) {
      const agg = `agg-${a}`;
      const before = await snapshots.findOneAndReplace({ aggregateIdentifier: agg }, snapshot(agg, seq), {
        upsert: true,
        returnDocument: "before",
      });
      assertEquals(before === null, seq === 9);
    }
  }
  assertEquals(await count(db, "snapshotevents"), AGGREGATES);

  // deleteSnapshots: those older than the one just stored.
  const pruned = await snapshots.deleteMany({
    $and: [{ aggregateIdentifier: "agg-1" }, { sequenceNumber: { $lt: 29 } }],
  });
  assertEquals(pruned.deletedCount, 0);
  const plan = (await explain(db, "snapshotevents", {
    filter: { $and: [{ aggregateIdentifier: "agg-1" }, { sequenceNumber: { $lt: 29 } }] },
  }))[0];
  assertEquals(stages(plan), "FETCH <- IXSCAN(uniqueAggregateIndex)");
  assertEquals(ixscan(plan).indexUsage.bounds, [
    'aggregateIdentifier: ["agg-1", "agg-1"]; sequenceNumber: [start of numbers, 29)',
  ]);

  // findSnapshots: newest first.
  const find = { filter: { aggregateIdentifier: "agg-1" }, sort: { sequenceNumber: -1 } };
  const [planned, scanned] = await bothWays(db, "snapshotevents", find);
  assertEquals(seqs(planned), [29]);
  assertEquals(eventIds(planned), eventIds(scanned));
  const snapshotPlan = (await explain(db, "snapshotevents", find))[0];
  assertEquals(stages(snapshotPlan), "FETCH <- IXSCAN(uniqueAggregateIndex)");
  assertEquals(ixscan(snapshotPlan).direction, "Backward");
});

test("appending an event that already exists fails with a duplicate key", async (db) => {
  await eventStore(db);
  // Concurrent writers to one aggregate: the second append of a sequence
  // number is how Axon detects the conflict.
  const err = await assertRejects(
    () =>
      db.collection<Doc>("domainevents").insertMany([event(EVENTS), {
        ...event(EVENTS - AGGREGATES),
        eventIdentifier: "again",
      }]),
    MongoServerError,
  );
  assertEquals(err.code, 11000);
  assert(err.message.includes("uniqueAggregateIndex"), err.message);
  // The batch is ordered: the event before the duplicate was appended.
  assertEquals(await count(db, "domainevents"), EVENTS + 1);
});

const NODE = "1099@node-a";
const OTHER = "2042@node-b";
const CLAIM_TIMEOUT = 10_000;

/** The token store's collection, its index, and a processor's two segments
 * as `initializeTokenSegments` inserts them. */
async function tokenStore(db: Db, now: number) {
  const tokens = db.collection<Doc>("trackingtokens");
  await tokens.createIndex({ processorName: 1, segment: 1 }, { unique: true });
  await tokens.insertMany(
    [0, 1].map((segment) => ({
      processorName: "projection",
      segment,
      owner: null,
      timestamp: Long.fromNumber(now - 60_000),
      token: null,
      tokenType: null,
    })),
    { ordered: false },
  );
  return tokens;
}

/** `claimableTokenEntryFilter`: unowned, owned by `node`, or with a claim
 * older than the timeout. */
const claimable = (segment: number, node: string, now: number) => ({
  $and: [
    { processorName: "projection" },
    { segment },
    { $or: [{ owner: node }, { owner: null }, { timestamp: { $lt: Long.fromNumber(now - CLAIM_TIMEOUT) } }] },
  ],
});

test("token segments are claimed, extended, stolen once expired, and released", async (db) => {
  const now = START + 1_000_000;
  const tokens = await tokenStore(db, now);

  // loadToken: claim segment 0.
  const claimed = await tokens.findOneAndUpdate(
    claimable(0, NODE, now),
    { $set: { owner: NODE, timestamp: Long.fromNumber(now) } },
    { returnDocument: "after" },
  );
  assertEquals(claimed?.owner, NODE);
  const plan = (await explain(db, "trackingtokens", { filter: claimable(0, NODE, now) }))[0];
  assertEquals(stages(plan), "FETCH <- IXSCAN(processorName_1_segment_1)");
  assertEquals(ixscan(plan).indexUsage.bounds, ['processorName: ["projection", "projection"]; segment: [0, 0]']);

  // Another node can't claim it while the claim is fresh.
  const refused = await tokens.findOneAndUpdate(
    claimable(0, OTHER, now + 1_000),
    { $set: { owner: OTHER, timestamp: Long.fromNumber(now + 1_000) } },
    { returnDocument: "after" },
  );
  assertEquals(refused, null);

  // updateToken: store progress under the claim.
  const stored = await tokens.updateOne(claimable(0, NODE, now + 2_000), {
    $set: { owner: NODE, timestamp: Long.fromNumber(now + 2_000), token: "progress", tokenType: "MongoTrackingToken" },
  });
  assertEquals(stored.modifiedCount, 1);

  // extendClaim.
  const extended = await tokens.updateOne(
    { $and: [{ processorName: "projection" }, { segment: 0 }, { owner: NODE }] },
    { $set: { timestamp: Long.fromNumber(now + 3_000) } },
  );
  assertEquals(extended.matchedCount, 1);

  // Once the claim is older than the timeout, another node takes it over.
  const later = now + 3_000 + CLAIM_TIMEOUT + 1;
  const stolen = await tokens.findOneAndUpdate(
    claimable(0, OTHER, later),
    { $set: { owner: OTHER, timestamp: Long.fromNumber(later) } },
    { returnDocument: "after" },
  );
  assertEquals(stolen?.owner, OTHER);
  assertEquals(stolen?.token, "progress");

  // releaseClaim by the node that lost it matches nothing.
  const released = await tokens.updateOne(
    { $and: [{ processorName: "projection" }, { segment: 0 }, { owner: NODE }] },
    { $set: { owner: null } },
  );
  assertEquals(released.matchedCount, 0);
});

test("segments are listed in order, all of them and the available ones", async (db) => {
  const now = START + 1_000_000;
  const tokens = await tokenStore(db, now);
  await tokens.updateOne({ processorName: "projection", segment: 1 }, {
    $set: { owner: OTHER, timestamp: Long.fromNumber(now) },
  });
  const projection = { segment: 1, _id: 0 };

  // fetchSegments.
  const all = { filter: { processorName: "projection" }, sort: { segment: 1 }, projection };
  const [planned, scanned] = await bothWays(db, "trackingtokens", all);
  assertEquals(planned, [{ segment: 0 }, { segment: 1 }]);
  assertEquals(planned, scanned);
  const plan = (await explain(db, "trackingtokens", all))[0];
  assertEquals(stages(plan), "FETCH <- IXSCAN(processorName_1_segment_1)");

  // fetchAvailableSegments: segment 1 is claimed by another node.
  const available = {
    filter: {
      $and: [
        { processorName: "projection" },
        { $or: [{ owner: NODE }, { owner: null }, { timestamp: { $lt: Long.fromNumber(now - CLAIM_TIMEOUT) } }] },
      ],
    },
    sort: { segment: 1 },
    projection,
  };
  const [free, freeScanned] = await bothWays(db, "trackingtokens", available);
  assertEquals(free, [{ segment: 0 }]);
  assertEquals(free, freeScanned);
  assertEquals(
    stages((await explain(db, "trackingtokens", available))[0]),
    "FETCH <- IXSCAN(processorName_1_segment_1)",
  );

  // initializeSegment of a segment that exists fails on the unique index.
  const err = await assertRejects(
    () => tokens.insertOne({ processorName: "projection", segment: 0, owner: null }),
    MongoServerError,
  );
  assertEquals(err.code, 11000);
});

test("sagas are found by an association, an element of their associations array", async (db) => {
  // Axon creates no index on the saga collection.
  const sagas = db.collection<Doc>("sagas");
  for (let i = 0; i < 6; i++) {
    await sagas.insertOne({
      sagaType: i % 2 === 0 ? "TransferSaga" : "OtherSaga",
      sagaIdentifier: `saga-${i}`,
      serializedSaga: "{}",
      associations: [
        { key: "transferId", value: `transfer-${i}` },
        { key: "account", value: `account-${i % 3}` },
      ],
    });
  }
  // findSagas: equality of a whole embedded document, matched against each
  // element, with the saga's identifier projected.
  const find = {
    filter: { sagaType: "TransferSaga", associations: { key: "account", value: "account-1" } },
    projection: { sagaIdentifier: 1 },
  };
  const [planned, scanned] = await bothWays(db, "sagas", find);
  assertEquals(planned.map((d) => d.sagaIdentifier).sort(), ["saga-4"]);
  assertEquals(planned, scanned);
  assertEquals(stages((await explain(db, "sagas", find))[0]), "COLLSCAN");

  // loadSaga, then deleteSaga.
  const loaded = await sagas.find({ sagaIdentifier: "saga-4" }).limit(1).toArray();
  assertEquals(loaded.length, 1);
  const deleted = await sagas.findOneAndDelete({ sagaIdentifier: "saga-4" });
  assertEquals(deleted?.sagaIdentifier, "saga-4");
  assertEquals(await count(db, "sagas"), 5);
});
