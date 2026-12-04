// docdb createIndexes / listIndexes and unique index enforcement, through the
// official MongoDB driver, against the docdb daemon run-tests.sh starts on
// :27017.
//
// Each test uses a database of its own, so tests don't see each other's data.
import { Db, MongoClient, MongoServerError } from "mongodb";
import { assertEquals, assertRejects } from "@std/assert";

const URI = "mongodb://localhost:27017/?directConnection=true&serverSelectionTimeoutMS=5000";

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

// deno-lint-ignore no-explicit-any
type Doc = any;

let dbCounter = 0;

function test(name: string, fn: (db: Db) => Promise<void>) {
  Deno.test({
    name: `docdb indexes: ${name}`,
    ...opts,
    fn: async () => {
      const client = new MongoClient(URI);
      try {
        await client.connect();
        const db = `ix${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
        await fn(client.db(db));
      } finally {
        await client.close();
      }
    },
  });
}

/** Runs `fn`, which must fail with a duplicate key error. */
async function duplicate(fn: () => Promise<unknown>, what: string) {
  const err = await assertRejects(fn, MongoServerError, undefined, what);
  assertEquals(err.code, 11000, what);
}

test("createIndex is idempotent and listed", async (db) => {
  const events = db.collection<Doc>("domainevents");
  // As Axon's Mongo event store creates them.
  const unique = { aggregateIdentifier: 1, sequenceNumber: 1 } as const;
  const name = await events.createIndex(unique, { unique: true, name: "uniqueAggregateIndex" });
  assertEquals(name, "uniqueAggregateIndex");
  await events.createIndex(unique, { unique: true, name: "uniqueAggregateIndex" });
  await events.createIndex({ timestamp: 1, sequenceNumber: 1 }, {
    name: "orderedEventStreamIndex",
  });
  assertEquals(await events.indexes(), [
    { v: 2, key: { _id: 1 }, name: "_id_" },
    { v: 2, key: unique, name: "uniqueAggregateIndex", unique: true },
    { v: 2, key: { timestamp: 1, sequenceNumber: 1 }, name: "orderedEventStreamIndex" },
  ]);
  // The same key under another name is refused.
  await assertRejects(() => events.createIndex(unique, { name: "other" }), MongoServerError);
  assertEquals((await events.indexes()).length, 3);
});

test("unique index refuses duplicates from every write", async (db) => {
  const c = db.collection<Doc>("c");
  await c.createIndex({ k: 1 }, { unique: true });
  await c.insertOne({ _id: 1, k: 1 });
  await duplicate(() => c.insertOne({ _id: 2, k: 1 }), "insert");
  await duplicate(() => c.insertOne({ _id: 2, k: 1.0 }), "insert of an equal number");
  await c.insertOne({ _id: 2, k: 2 });
  await duplicate(() => c.updateOne({ _id: 2 }, { $set: { k: 1 } }), "update");
  await duplicate(
    () => c.findOneAndUpdate({ _id: 2 }, { $set: { k: 1 } }),
    "findAndModify",
  );
  await duplicate(
    () => c.replaceOne({ _id: 3 }, { k: 1 }, { upsert: true }),
    "upsert",
  );
  // A missing field is null: only one document may lack it.
  await c.insertOne({ _id: 4 });
  await duplicate(() => c.insertOne({ _id: 5, k: null }), "missing vs null");
  // Moving or deleting frees a key.
  await c.updateOne({ _id: 1 }, { $set: { k: 10 } });
  await c.insertOne({ _id: 6, k: 1 });
  await c.deleteOne({ _id: 6 });
  await c.insertOne({ _id: 7, k: 1 });
  assertEquals(
    (await c.find({}).toArray()).map((d) => [d._id, d.k]),
    [[1, 10], [2, 2], [4, undefined], [7, 1]],
  );
});

test("concurrent inserts of one key: exactly one wins", async (db) => {
  const c = db.collection<Doc>("c");
  await c.createIndex({ k: 1 }, { unique: true });
  for (let round = 0; round < 5; round++) {
    const results = await Promise.allSettled(
      Array.from({ length: 10 }, (_, i) => c.insertOne({ _id: `${round}-${i}`, k: round })),
    );
    const won = results.filter((r) => r.status === "fulfilled");
    assertEquals(won.length, 1, `round ${round}`);
    for (const r of results) {
      if (r.status === "rejected") assertEquals(r.reason.code, 11000, `round ${round}`);
    }
    assertEquals((await c.find({ k: round }).toArray()).length, 1);
  }
});

test("building over existing duplicates fails and leaves no index", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertMany([{ _id: 1, k: "x" }, { _id: 2, k: "y" }, { _id: 3, k: "x" }]);
  await duplicate(() => c.createIndex({ k: 1 }, { unique: true }), "build");
  assertEquals((await c.indexes()).map((i) => i.name), ["_id_"]);
  await c.insertOne({ _id: 4, k: "x" });
  await c.deleteMany({ k: "x" });
  await c.insertOne({ _id: 5, k: "x" });
  await c.createIndex({ k: 1 }, { unique: true });
  await duplicate(() => c.insertOne({ _id: 6, k: "x" }), "after the build");
});

test("listIndexes on a missing collection fails; drop counts indexes", async (db) => {
  const err = await assertRejects(() => db.collection("none").indexes(), MongoServerError);
  assertEquals(err.code, 26);
  const c = db.collection<Doc>("c");
  await c.createIndex({ a: 1 }, { unique: true });
  await c.createIndex({ b: -1 });
  assertEquals((await db.command({ drop: "c" })).nIndexesWas, 3);
});

test("dropIndex by name, by key, and dropIndexes", async (db) => {
  const c = db.collection<Doc>("c");
  await c.createIndex({ a: 1 }, { unique: true, name: "a_1" });
  await c.createIndex({ b: -1 }, { name: "b_-1" });
  await c.createIndex({ c: 1 }, { name: "c_1" });
  await c.insertOne({ _id: 1, a: 1 });

  await c.dropIndex("a_1");
  await c.insertOne({ _id: 2, a: 1 }); // no longer unique
  await c.dropIndex({ b: -1 } as Doc);
  assertEquals((await c.indexes()).map((i) => i.name), ["_id_", "c_1"]);

  for (const index of ["_id_", "missing"]) {
    const err = await assertRejects(() => c.dropIndex(index), MongoServerError);
    assertEquals(err.code, 2, index);
  }
  await c.dropIndexes();
  assertEquals((await c.indexes()).map((i) => i.name), ["_id_"]);
  // Recreating builds afresh over what's there now.
  await duplicate(() => c.createIndex({ a: 1 }, { unique: true }), "rebuild");
});
