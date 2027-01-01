// docdb find / insert / delete, filters and cursors, through the official
// MongoDB driver, against the docdb daemon run-tests.sh starts on :27017.
//
// Each test uses a database of its own, so tests don't see each other's data.
import {
  Db,
  Double,
  Int32,
  Long,
  MongoBulkWriteError,
  MongoClient,
  MongoServerError,
  ObjectId,
} from "mongodb";
import { assert, assertEquals, assertRejects } from "@std/assert";

const URI = "mongodb://localhost:27017/?directConnection=true&serverSelectionTimeoutMS=5000";

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

// Documents with any `_id`, rather than the driver's default ObjectId.
// deno-lint-ignore no-explicit-any
type Doc = any;

let dbCounter = 0;

async function withDb(
  fn: (db: Db, client: MongoClient) => Promise<void>,
  options: ConstructorParameters<typeof MongoClient>[1] = {},
) {
  const client = new MongoClient(URI, options);
  try {
    await client.connect();
    const name = `t${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
    await fn(client.db(name), client);
  } finally {
    await client.close();
  }
}

function test(name: string, fn: (db: Db, client: MongoClient) => Promise<void>) {
  Deno.test({ name: `docdb: ${name}`, ...opts, fn: () => withDb(fn) });
}

/** The `_id`s a filter matches, in the order returned. */
async function ids(db: Db, filter: object): Promise<unknown[]> {
  return (await db.collection<Doc>("people").find(filter).toArray()).map((d) => d._id);
}

async function seedPeople(db: Db) {
  await db.collection<Doc>("people").insertMany([
    { _id: 1, name: "ann", age: 31, tags: ["a", "b"], addr: { city: "leeds", zip: 1 } },
    { _id: 2, name: "bob", age: new Double(25), tags: ["b"], addr: { city: "york" } },
    { _id: 3, name: "cy", age: Long.fromNumber(40), tags: [], addr: null },
    { _id: 4, name: "di", age: "31", nick: null },
    { _id: 5, name: "ed" },
  ]);
}

test("insertOne then find returns the document", async (db) => {
  const coll = db.collection<Doc>("things");
  const { insertedId } = await coll.insertOne({ a: 1, nested: { b: "x" } });
  assert(insertedId instanceof ObjectId);
  const docs = await coll.find({}).toArray();
  assertEquals(docs, [{ _id: insertedId, a: 1, nested: { b: "x" } }]);
  assertEquals(await coll.findOne({ _id: insertedId }), docs[0]);
  assertEquals(await coll.findOne({ a: 2 }), null);
  // Other collections and databases are separate.
  assertEquals(await db.collection<Doc>("other").find({}).toArray(), []);
});

test("the server generates an _id when there is none, and puts _id first", async (db) => {
  await db.command({ insert: "raw", documents: [{ a: 1 }, { b: 2, _id: "k" }] });
  const docs = await db.collection<Doc>("raw").find({}).toArray();
  assertEquals(docs.length, 2);
  for (const d of docs) {
    assertEquals(Object.keys(d)[0], "_id");
  }
  const generated = docs.find((d) => d.a === 1)!;
  assert(generated._id instanceof ObjectId);
  assertEquals(docs.find((d) => d.b === 2), { _id: "k", b: 2 });
});

test("equality compares numbers by value across types", async (db) => {
  await seedPeople(db);
  assertEquals(await ids(db, { age: 31 }), [1]);
  assertEquals(await ids(db, { age: 25 }), [2]);
  assertEquals(await ids(db, { age: new Double(40) }), [3]);
  assertEquals(await ids(db, { age: Long.fromNumber(31) }), [1]);
  assertEquals(await ids(db, { age: "31" }), [4]);
});

test("range operators stay within a type class", async (db) => {
  await seedPeople(db);
  assertEquals(await ids(db, { age: { $gt: 30 } }), [1, 3]);
  assertEquals(await ids(db, { age: { $gte: 25, $lt: 40 } }), [1, 2]);
  assertEquals(await ids(db, { age: { $lte: new Double(31.5) } }), [1, 2]);
  assertEquals(await ids(db, { age: { $gt: "30" } }), [4]);
  assertEquals(await ids(db, { name: { $lt: "c" } }), [1, 2]);
});

test("null matches missing; $exists tells them apart", async (db) => {
  await seedPeople(db);
  assertEquals(await ids(db, { nick: null }), [1, 2, 3, 4, 5]);
  assertEquals(await ids(db, { age: null }), [5]);
  assertEquals(await ids(db, { age: { $ne: null } }), [1, 2, 3, 4]);
  assertEquals(await ids(db, { nick: { $exists: true } }), [4]);
  assertEquals(await ids(db, { age: { $exists: false } }), [5]);
});

test("array fields match by any element or as a whole", async (db) => {
  await seedPeople(db);
  assertEquals(await ids(db, { tags: "b" }), [1, 2]);
  assertEquals(await ids(db, { tags: ["a", "b"] }), [1]);
  assertEquals(await ids(db, { tags: [] }), [3]);
  assertEquals(await ids(db, { tags: { $ne: "a" } }), [2, 3, 4, 5]);
  assertEquals(await ids(db, { tags: { $in: ["a", "z"] } }), [1]);
});

test("dotted paths and embedded document equality", async (db) => {
  await seedPeople(db);
  assertEquals(await ids(db, { "addr.city": "york" }), [2]);
  assertEquals(await ids(db, { "addr.zip": { $gte: 1 } }), [1]);
  assertEquals(await ids(db, { addr: { city: "york" } }), [2]);
  assertEquals(await ids(db, { addr: { zip: 1, city: "leeds" } }), []);
});

test("$in, $nin, $not, $and, $or, $nor", async (db) => {
  await seedPeople(db);
  assertEquals(await ids(db, { age: { $in: [25, "31", 99] } }), [2, 4]);
  assertEquals(await ids(db, { age: { $nin: [25, 31] } }), [3, 4, 5]);
  assertEquals(await ids(db, { age: { $not: { $gt: 30 } } }), [2, 4, 5]);
  assertEquals(await ids(db, { $or: [{ name: "ann" }, { age: { $lt: 30 } }] }), [1, 2]);
  assertEquals(await ids(db, { $and: [{ age: { $gt: 20 } }, { tags: "b" }] }), [1, 2]);
  assertEquals(await ids(db, { $nor: [{ name: "ann" }, { name: "bob" }] }), [3, 4, 5]);
  assertEquals(
    await ids(db, { name: { $ne: "ed" }, $or: [{ age: 31 }, { nick: { $exists: true } }] }),
    [1, 4],
  );
});

test("unsupported filters and options are rejected, not ignored", async (db) => {
  await seedPeople(db);
  const people = db.collection<Doc>("people");
  for (
    const filter of [
      { name: /a/ },
      { name: { $regex: "a" } },
      { tags: { $elemMatch: { $eq: "a" } } },
      { $where: "true" },
      { age: { $gt: 1, other: 2 } },
    ]
  ) {
    const err = await assertRejects(() => people.find(filter).toArray(), MongoServerError);
    assertEquals(err.code, 2, JSON.stringify(filter));
  }
  const projected = await assertRejects(
    () => people.find({}, { projection: { "addr.city": 1 } }).toArray(),
    MongoServerError,
  );
  assertEquals(projected.code, 2);
});

test("_id lookups treat equal numbers as the same id", async (db) => {
  const coll = db.collection<Doc>("nums");
  await coll.insertOne({ _id: 1, v: "one" });
  for (const dup of [new Double(1), Long.fromNumber(1), new Int32(1)]) {
    const err = await assertRejects(
      () => coll.insertOne({ _id: dup, v: "dup" }),
      MongoServerError,
    );
    assertEquals(err.code, 11000);
  }
  assertEquals(await coll.findOne({ _id: Long.fromNumber(1) }), { _id: 1, v: "one" });
  assertEquals(await coll.findOne({ _id: new Double(1) }), { _id: 1, v: "one" });
  assertEquals(await coll.findOne({ _id: 2 }), null);
});

test("ordered and unordered inserts report duplicate keys", async (db) => {
  const coll = db.collection<Doc>("dups");
  await coll.insertOne({ _id: 2 });
  const docs = [{ _id: 1 }, { _id: 2 }, { _id: 3 }];

  const ordered = await assertRejects(() => coll.insertMany(docs), MongoBulkWriteError);
  assertEquals(ordered.code, 11000);
  assertEquals(ordered.insertedCount, 1);
  assertEquals((await coll.find({}).toArray()).map((d) => d._id), [1, 2]);

  await coll.deleteMany({});
  await coll.insertOne({ _id: 2 });
  const unordered = await assertRejects(
    () => coll.insertMany(docs, { ordered: false }),
    MongoBulkWriteError,
  );
  assertEquals(unordered.insertedCount, 2);
  assertEquals([unordered.writeErrors].flat().length, 1);
  assertEquals((await coll.find({}).toArray()).map((d) => d._id), [1, 2, 3]);

  // A duplicate within one batch.
  await coll.deleteMany({});
  const inBatch = await assertRejects(
    () => coll.insertMany([{ _id: 9 }, { _id: 9 }]),
    MongoBulkWriteError,
  );
  assertEquals(inBatch.insertedCount, 1);
});

test("deleteOne and deleteMany", async (db) => {
  await seedPeople(db);
  const people = db.collection<Doc>("people");
  assertEquals((await people.deleteOne({ tags: "b" })).deletedCount, 1);
  assertEquals(await ids(db, {}), [2, 3, 4, 5]);
  assertEquals((await people.deleteOne({ _id: 4 })).deletedCount, 1);
  assertEquals((await people.deleteOne({ _id: 4 })).deletedCount, 0);
  assertEquals((await people.deleteMany({ age: { $exists: true } })).deletedCount, 2);
  assertEquals(await ids(db, {}), [5]);
  assertEquals((await people.deleteMany({})).deletedCount, 1);
  assertEquals((await people.deleteMany({})).deletedCount, 0);
  assertEquals(await ids(db, {}), []);
});

test("cursors page through results with getMore", async (db) => {
  const coll = db.collection<Doc>("many");
  const docs = Array.from({ length: 250 }, (_, i) => ({ _id: i, even: i % 2 === 0 }));
  await coll.insertMany(docs);

  const all = await coll.find({}).batchSize(20).toArray();
  assertEquals(all.map((d) => d._id), docs.map((d) => d._id));

  const evens = await coll.find({ even: true }).batchSize(7).toArray();
  assertEquals(evens.length, 125);

  const limited = await coll.find({ even: false }).limit(55).batchSize(20).toArray();
  assertEquals(limited.map((d) => d._id), docs.filter((d) => !d.even).slice(0, 55).map((d) => d._id));

  const skipped = await coll.find({}).skip(240).batchSize(3).toArray();
  assertEquals(skipped.map((d) => d._id), [240, 241, 242, 243, 244, 245, 246, 247, 248, 249]);

  // A negative limit is one batch, with no cursor left open.
  const single = await db.command({ find: "many", filter: {}, limit: -5 });
  assertEquals(single.cursor.firstBatch.length, 5);
  assertEquals(Number(single.cursor.id), 0);
});

test("cursors can be closed early, and unknown cursors are reported", async (db) => {
  const coll = db.collection<Doc>("many");
  await coll.insertMany(Array.from({ length: 30 }, (_, i) => ({ _id: i })));

  const cursor = coll.find({}).batchSize(5);
  for (let i = 0; i < 7; i++) {
    assertEquals((await cursor.next())!._id, i);
  }
  await cursor.close(); // killCursors

  const first = await db.command({ find: "many", batchSize: 5 });
  const id = first.cursor.id as Long;
  assert(!id.isZero());
  assertEquals(first.cursor.ns, `${db.databaseName}.many`);
  const killed = await db.command({ killCursors: "many", cursors: [id] });
  assertEquals(killed.cursorsKilled, [id]);
  const err = await assertRejects(
    () => db.command({ getMore: id, collection: "many" }),
    MongoServerError,
  );
  assertEquals(err.code, 43);
});

test("cursors see documents written between batches", async (db) => {
  const coll = db.collection<Doc>("live");
  await coll.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }]);
  const cursor = coll.find({}).batchSize(2);
  assertEquals((await cursor.next())!._id, 1);
  assertEquals((await cursor.next())!._id, 2);
  // After the first batch: a later document and a removal.
  await coll.insertOne({ _id: 4 });
  await coll.deleteOne({ _id: 3 });
  const rest = [];
  for await (const d of cursor) rest.push(d._id);
  assertEquals(rest, [4]);
});

test("batches stop at 16 MiB of documents", async (db) => {
  const coll = db.collection<Doc>("big");
  const blob = "x".repeat(7 * 1024 * 1024);
  await coll.insertMany([{ _id: 1, blob }, { _id: 2, blob }, { _id: 3, blob }]);
  const first = await db.command({ find: "big" });
  assertEquals(first.cursor.firstBatch.length, 2);
  const all = await coll.find({}).toArray();
  assertEquals(all.map((d) => d._id), [1, 2, 3]);
  assert(all.every((d) => d.blob.length === blob.length));
});

test("concurrent inserts of one _id: exactly one wins", async (db) => {
  const coll = db.collection<Doc>("race");
  for (let round = 0; round < 5; round++) {
    const results = await Promise.allSettled(
      Array.from({ length: 10 }, (_, i) => coll.insertOne({ _id: round, writer: i })),
    );
    const won = results.filter((r) => r.status === "fulfilled").length;
    assertEquals(won, 1, `round ${round}`);
    for (const r of results) {
      if (r.status === "rejected") {
        assertEquals((r.reason as MongoServerError).code, 11000);
      }
    }
  }
  assertEquals((await coll.find({}).toArray()).length, 5);
});

Deno.test({
  name: "docdb: zstd-compressed connections",
  ...opts,
  fn: () =>
    withDb(async (db) => {
      const coll = db.collection<Doc>("z");
      const text = "compressible ".repeat(10_000);
      await coll.insertMany(Array.from({ length: 20 }, (_, i) => ({ _id: i, text })));
      const docs = await coll.find({ _id: { $gte: 10 } }).batchSize(4).toArray();
      assertEquals(docs.map((d) => d._id), [10, 11, 12, 13, 14, 15, 16, 17, 18, 19]);
      assert(docs.every((d) => d.text === text));
      assertEquals((await coll.deleteMany({ _id: { $lt: 10 } })).deletedCount, 10);
    }, { compressors: ["zstd"] }),
});

// ---- databases and collections ----

test("listCollections, drop and recreate", async (db) => {
  assertEquals(await db.listCollections().toArray(), []);
  await db.collection<Doc>("a").insertOne({ _id: 1 });
  await db.collection<Doc>("b").insertOne({ _id: 1 });
  const named = await db.listCollections({}, { nameOnly: true }).toArray();
  assertEquals(named.map((c) => c.name), ["a", "b"]);
  assertEquals(named[0].type, "collection");
  const one = await db.listCollections({ name: "b" }).toArray();
  assertEquals(one.map((c) => c.name), ["b"]);

  assertEquals(await db.dropCollection("a"), true);
  assertEquals((await db.listCollections().toArray()).map((c) => c.name), ["b"]);
  assertEquals(await db.collection<Doc>("a").find().toArray(), []);

  // Dropping what isn't there is a NamespaceNotFound server error.
  const err = await assertRejects(() => db.command({ drop: "a" }), MongoServerError);
  assertEquals(err.codeName, "NamespaceNotFound");
  assertEquals(err.code, 26);

  // A dropped collection comes back empty.
  await db.collection<Doc>("a").insertOne({ _id: 2 });
  assertEquals(await ids2(db, "a"), [2]);
});

test("an emptied collection still exists", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertOne({ _id: 1 });
  await c.deleteMany({});
  assertEquals((await db.listCollections().toArray()).map((x) => x.name), ["c"]);
});

test("listDatabases, dropDatabase", async (db, client) => {
  const other = client.db(`${db.databaseName}_other`);
  await db.collection<Doc>("a").insertOne({ _id: 1 });
  await db.collection<Doc>("b").insertOne({ _id: 1 });
  await other.collection<Doc>("a").insertOne({ _id: 1 });

  const names = async () =>
    (await client.db().admin().listDatabases({ nameOnly: true })).databases.map((d) => d.name);
  assert((await names()).includes(db.databaseName));
  assert((await names()).includes(other.databaseName));
  const full = await client.db().admin().listDatabases({
    filter: { name: db.databaseName },
  });
  assertEquals(full.databases.map((d) => d.name), [db.databaseName]);
  assertEquals(typeof full.totalSize, "number");

  assertEquals(await db.dropDatabase(), true);
  assert(!(await names()).includes(db.databaseName));
  assert((await names()).includes(other.databaseName));
  assertEquals(await db.listCollections().toArray(), []);
  assertEquals((await other.collection<Doc>("a").find().toArray()).length, 1);
  // Dropping a database that's gone isn't an error.
  assertEquals(await db.dropDatabase(), true);
  await other.dropDatabase();
});

test("dropping a collection closes its cursors", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertMany([{ _id: 1 }, { _id: 2 }, { _id: 3 }]);
  const cursor = c.find({}, { batchSize: 1 });
  assertEquals((await cursor.next())?._id, 1);
  await db.dropCollection("c");
  await assertRejects(() => cursor.next(), MongoServerError);
  await cursor.close();
});

async function ids2(db: Db, coll: string): Promise<unknown[]> {
  return (await db.collection<Doc>(coll).find().toArray()).map((d) => d._id);
}

// ---- sort ----

async function sorted(db: Db, sort: object, filter: object = {}, opts: object = {}) {
  const found = db.collection<Doc>("people").find(filter, { sort: sort as never, ...opts });
  return (await found.toArray()).map((d) => d._id);
}

test("find sort", async (db) => {
  await seedPeople(db);
  // age: ann 31, bob 25.0, cy 40 (Long), di "31" (string), ed missing.
  assertEquals(await sorted(db, { age: 1 }), [5, 2, 1, 3, 4]);
  assertEquals(await sorted(db, { age: -1 }), [4, 3, 1, 2, 5]);
  assertEquals(await sorted(db, { name: -1 }), [5, 4, 3, 2, 1]);
  assertEquals(await sorted(db, { "addr.city": 1, _id: -1 }), [5, 4, 3, 1, 2]);
  assertEquals(await sorted(db, { age: 1 }, { age: { $gt: 0 } }), [2, 1, 3]);
  // Skip and limit apply after the sort.
  assertEquals(await sorted(db, { age: -1 }, {}, { skip: 1, limit: 2 }), [3, 1]);
  // Arrays sort by their smallest element ascending, largest descending. An empty
  // one (cy's) sorts as null, like a missing field.
  assertEquals(await sorted(db, { tags: 1, _id: 1 }), [3, 4, 5, 1, 2]);
  assertEquals(await sorted(db, { tags: -1, _id: 1 }), [1, 2, 3, 4, 5]);
});

test("find sort pages through a cursor", async (db) => {
  const c = db.collection<Doc>("n");
  await c.insertMany(Array.from({ length: 25 }, (_, i) => ({ _id: i, v: (i * 7) % 25 })));
  const got = await c.find({}, { sort: { v: -1 }, batchSize: 4 }).toArray();
  assertEquals(got.map((d) => d.v), Array.from({ length: 25 }, (_, i) => 24 - i));
  const limited = await c.find({}, { sort: { v: 1 }, batchSize: 3, limit: 7 }).toArray();
  assertEquals(limited.map((d) => d.v), [0, 1, 2, 3, 4, 5, 6]);
});

test("find sort rejects what it can't do", async (db) => {
  await seedPeople(db);
  // Raw commands: the driver rejects some of these before sending them.
  for (const sort of [{ age: 0 }, { age: "asc" }, { $natural: 1 }, { age: { $meta: "x" } }, "age"]) {
    const err = await assertRejects(
      () => db.command({ find: "people", filter: {}, sort }),
      MongoServerError,
    );
    assertEquals(err.codeName, "BadValue", JSON.stringify(sort));
  }
});

// ---- projection ----

test("find projections include or exclude top-level fields", async (db) => {
  await seedPeople(db);
  const people = db.collection<Doc>("people");
  const find = (projection: object, filter: object = { _id: { $lte: 2 } }) =>
    people.find(filter, { projection }).toArray();
  assertEquals(await find({ name: 1 }), [{ _id: 1, name: "ann" }, { _id: 2, name: "bob" }]);
  // Included fields come back in the document's own order.
  assertEquals(await find({ age: 1, name: 1, _id: 0 }), [
    { name: "ann", age: 31 },
    { name: "bob", age: 25 },
  ]);
  assertEquals(await find({ tags: 0, addr: 0, age: 0 }), [
    { _id: 1, name: "ann" },
    { _id: 2, name: "bob" },
  ]);
  assertEquals(await find({ _id: 0, name: 0, tags: 0, addr: 0 }), [{ age: 31 }, { age: 25 }]);
  // A missing included field is left out.
  assertEquals(await find({ nick: 1 }, { _id: { $in: [1, 4] } }), [{ _id: 1 }, { _id: 4, nick: null }]);
  // Projections apply to every batch, sorted or not.
  const paged = await people.find({}, { projection: { _id: 1 }, batchSize: 2 }).toArray();
  assertEquals(paged, [{ _id: 1 }, { _id: 2 }, { _id: 3 }, { _id: 4 }, { _id: 5 }]);
  const sorted = await people.find({}, { projection: { name: 1, _id: 0 }, sort: { name: -1 }, batchSize: 2 })
    .toArray();
  assertEquals(sorted.map((d) => Object.keys(d)), [["name"], ["name"], ["name"], ["name"], ["name"]]);
  assertEquals(sorted.map((d) => d.name), ["ed", "di", "cy", "bob", "ann"]);

  for (const projection of [{ name: 1, age: 0 }, { "addr.city": 1 }, { tags: { $slice: 1 } }, { name: "yes" }]) {
    const err = await assertRejects(
      () => db.command({ find: "people", projection }),
      MongoServerError,
    );
    assertEquals(err.codeName, "BadValue", JSON.stringify(projection));
  }
});

// ---- update ----

test("updateOne and updateMany with $set and $unset", async (db) => {
  await seedPeople(db);
  const people = db.collection<Doc>("people");
  const one = await people.updateOne({ name: "ann" }, { $set: { age: 32, "addr.zip": 2, "x.y": true } });
  assertEquals([one.matchedCount, one.modifiedCount, one.upsertedCount], [1, 1, 0]);
  // Existing fields change in place, new ones are appended, embedded documents are created.
  assertEquals(await people.findOne({ _id: 1 }), {
    _id: 1,
    name: "ann",
    age: 32,
    tags: ["a", "b"],
    addr: { city: "leeds", zip: 2 },
    x: { y: true },
  });

  const many = await people.updateMany({ age: { $gte: 30 } }, { $unset: { tags: "", nope: "" } });
  assertEquals([many.matchedCount, many.modifiedCount], [2, 2]);
  assertEquals((await people.findOne({ _id: 3 }))!.tags, undefined);

  // A match that ends up unchanged counts as matched, not modified.
  const same = await people.updateOne({ _id: 2 }, { $set: { name: "bob" } });
  assertEquals([same.matchedCount, same.modifiedCount], [1, 0]);
  const none = await people.updateMany({ name: "zed" }, { $set: { a: 1 } });
  assertEquals([none.matchedCount, none.modifiedCount], [0, 0]);
  // Only the first match, in _id order, without multi.
  const first = await people.updateOne({}, { $set: { first: true } });
  assertEquals(first.modifiedCount, 1);
  assertEquals(await ids(db, { first: true }), [1]);
});

test("replaceOne keeps the _id, and upserts", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertOne({ _id: 1, a: 1, b: 2 });
  const replaced = await c.replaceOne({ a: 1 }, { z: 9 });
  assertEquals([replaced.matchedCount, replaced.modifiedCount], [1, 1]);
  assertEquals(await c.findOne({ _id: 1 }), { _id: 1, z: 9 });

  const err = await assertRejects(() => c.replaceOne({ _id: 1 }, { _id: 2, z: 1 }), MongoServerError);
  assertEquals(err.code, 2);
  assertEquals(await c.findOne({ _id: 1 }), { _id: 1, z: 9 });

  // Nothing matches: the replacement is inserted, with the filter's _id if it has none of its own.
  const byId = await c.replaceOne({ _id: 5 }, { k: "v" }, { upsert: true });
  assertEquals([byId.matchedCount, byId.modifiedCount, byId.upsertedCount], [0, 0, 1]);
  assertEquals(byId.upsertedId as unknown, 5);
  assertEquals(await c.findOne({ _id: 5 }), { _id: 5, k: "v" });
  const generated = await c.replaceOne({ k: "nope" }, { k: "new" }, { upsert: true });
  assert(generated.upsertedId instanceof ObjectId);
  assertEquals(await c.findOne({ _id: generated.upsertedId }), { _id: generated.upsertedId, k: "new" });
  // A match is replaced, not upserted.
  const matched = await c.replaceOne({ k: "new" }, { k: "newer" }, { upsert: true });
  assertEquals([matched.matchedCount, matched.upsertedCount], [1, 0]);
  assertEquals((await c.find({}).toArray()).length, 3);
});

test("a failed update statement writes nothing", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertMany([{ _id: 1, a: { b: 1 } }, { _id: 2, a: 5 }, { _id: 3, a: { b: 3 } }]);
  // Doc 2 can't take a.b, so the multi update changes none of them.
  const err = await assertRejects(
    () => c.updateMany({}, { $set: { "a.b": 0 } }),
    MongoServerError,
  );
  assertEquals(err.code, 2);
  assertEquals((await c.find({}).toArray()).map((d) => d.a), [{ b: 1 }, 5, { b: 3 }]);

  // Ordered statements after a failed one don't run; unordered ones do.
  const ordered = await db.command({
    update: "c",
    updates: [
      { q: { _id: 1 }, u: { $set: { x: 1 } } },
      { q: { _id: 2 }, u: { $set: { "a.b": 1 } } },
      { q: { _id: 3 }, u: { $set: { x: 1 } } },
    ],
  });
  assertEquals([ordered.n, ordered.nModified, ordered.writeErrors.length, ordered.writeErrors[0].index], [1, 1, 1, 1]);
  const unordered = await db.command({
    update: "c",
    ordered: false,
    updates: [
      { q: { _id: 2 }, u: { $set: { "a.b": 1 } } },
      { q: { _id: 3 }, u: { $set: { x: 1 } } },
    ],
  });
  assertEquals([unordered.n, unordered.writeErrors.length], [1, 1]);
  assertEquals(await ids2(db, "c"), [1, 2, 3]);
  assertEquals((await c.find({ x: 1 }).toArray()).map((d) => d._id), [1, 3]);
});

test("later update statements see earlier ones", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertMany([{ _id: 1, s: "a" }, { _id: 2, s: "a" }]);
  const reply = await db.command({
    update: "c",
    updates: [
      { q: { s: "a" }, u: { $set: { s: "b" } }, multi: true },
      { q: { s: "b" }, u: { $set: { s: "c" } }, multi: true },
      { q: { k: 1 }, u: { k: 1, s: "c" }, upsert: true },
      { q: { s: "c" }, u: { $set: { s: "d" } }, multi: true },
    ],
  });
  // 2 + 2 matched, 1 upserted, then all 3.
  assertEquals([reply.n, reply.nModified], [8, 7]);
  assertEquals(reply.upserted.map((u: Doc) => u.index), [2]);
  assertEquals((await c.find({}).toArray()).map((d) => d.s), ["d", "d", "d"]);
});

test("unsupported updates are rejected, not ignored", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertOne({ _id: 1, n: 1 });
  for (
    const u of [
      { $mul: { n: 1 } },
      { $inc: { n: "1" } },
      { $inc: { n: 1 }, $set: { n: 2 } },
      { $inc: { _id: 1 } },
      { $set: { n: 2 }, other: 1 },
      [{ $set: { n: 2 } }],
      { $set: { n: 2, "n.x": 1 } },
      { $unset: { _id: 1 } },
    ]
  ) {
    const reply = await db.command({ update: "c", updates: [{ q: {}, u }] });
    assertEquals(reply.writeErrors?.[0]?.code, 2, JSON.stringify(u));
  }
  // Upserting with update operators isn't supported yet, even when something matches.
  const upsert = await db.command({ update: "c", updates: [{ q: { _id: 1 }, u: { $set: { n: 2 } }, upsert: true }] });
  assertEquals(upsert.writeErrors?.[0]?.code, 2);
  for (const option of [{ collation: { locale: "en" } }, { arrayFilters: [{ x: 1 }] }]) {
    const reply = await db.command({ update: "c", updates: [{ q: {}, u: { $set: { n: 2 } }, ...option }] });
    assertEquals(reply.writeErrors?.[0]?.code, 2, JSON.stringify(option));
  }
  assertEquals(await c.findOne({}), { _id: 1, n: 1 });
});

test("updateOne and updateMany with $inc", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertMany([{ _id: 1, n: 1 }, { _id: 2, n: Long.fromNumber(5) }, { _id: 3 }, { _id: 4, n: "x" }]);
  const many = await c.updateMany({ _id: { $lte: 3 } }, { $inc: { n: 2, "a.b": -1 } });
  assertEquals([many.matchedCount, many.modifiedCount], [3, 3]);
  // Adding nothing changes nothing.
  const zero = await c.updateOne({ _id: 1 }, { $inc: { n: 0 } });
  assertEquals([zero.matchedCount, zero.modifiedCount], [1, 0]);
  // One document that can't be incremented fails the statement, changing none.
  const reply = await db.command({ update: "c", updates: [{ q: {}, u: { $inc: { n: 1 } }, multi: true }] });
  assertEquals([reply.n, reply.writeErrors?.[0]?.code], [0, 2]);
  assertEquals(await c.find({}, { sort: { _id: 1 } }).toArray(), [
    { _id: 1, n: 3, a: { b: -1 } },
    { _id: 2, n: 7, a: { b: -1 } },
    { _id: 3, n: 2, a: { b: -1 } },
    { _id: 4, n: "x" },
  ]);
});

// ---- findAndModify ----

test("findOneAndUpdate, findOneAndReplace and findOneAndDelete", async (db) => {
  const c = db.collection<Doc>("c");
  await c.insertMany([{ _id: 1, v: 3, s: "x" }, { _id: 2, v: 1, s: "x" }, { _id: 3, v: 2, s: "y" }]);

  // The document before the change, by default; the first match in sort order.
  const before = await c.findOneAndUpdate({ s: "x" }, { $set: { v: 10 } }, { sort: { v: 1 } });
  assertEquals(before, { _id: 2, v: 1, s: "x" });
  const after = await c.findOneAndUpdate(
    { s: "x" },
    { $set: { t: true } },
    { returnDocument: "after", projection: { t: 1, _id: 0 } },
  );
  assertEquals(after, { t: true });
  assertEquals(await c.findOne({ _id: 1 }), { _id: 1, v: 3, s: "x", t: true });
  assertEquals(await c.findOneAndUpdate({ s: "zzz" }, { $set: { a: 1 } }), null);

  const meta = await c.findOneAndUpdate({ _id: 3 }, { $set: { v: 2 } }, { includeResultMetadata: true });
  assertEquals(meta.lastErrorObject, { n: 1, updatedExisting: true });

  const replaced = await c.findOneAndReplace({ _id: 3 }, { r: 1 }, { returnDocument: "after" });
  assertEquals(replaced, { _id: 3, r: 1 });

  // Upsert, as Axon's snapshot store does.
  const upserted = await c.findOneAndReplace({ agg: "a1" }, { agg: "a1", seq: 5 }, {
    upsert: true,
    includeResultMetadata: true,
  });
  assertEquals(upserted.value, null);
  assertEquals(upserted.lastErrorObject?.updatedExisting, false);
  assert(upserted.lastErrorObject?.upserted instanceof ObjectId);
  const again = await c.findOneAndReplace({ agg: "a1" }, { agg: "a1", seq: 6 }, {
    upsert: true,
    returnDocument: "after",
  });
  assertEquals(again, { _id: upserted.lastErrorObject?.upserted, agg: "a1", seq: 6 });
  assertEquals((await c.find({ agg: "a1" }).toArray()).length, 1);
  const created = await c.findOneAndReplace({ _id: 9 }, { n: 1 }, { upsert: true, returnDocument: "after" });
  assertEquals(created, { _id: 9, n: 1 });

  const deleted = await c.findOneAndDelete({ s: "x" }, { sort: { _id: -1 } });
  assertEquals(deleted, { _id: 2, v: 10, s: "x" });
  assertEquals(await c.findOneAndDelete({ s: "nope" }), null);
  assertEquals(await ids2(db, "c"), [1, 3, 9, upserted.lastErrorObject?.upserted]);
});

test("findAndModify rejects what it can't do", async (db) => {
  await db.collection<Doc>("c").insertOne({ _id: 1 });
  for (
    const cmd of [
      { query: {} },
      { query: {}, remove: true, update: { a: 1 } },
      { query: {}, remove: true, new: true },
      { query: {}, update: { $mul: { a: 1 } } },
      { query: {}, update: { $inc: { a: "1" } } },
      { query: {}, update: { $inc: { a: 1 } }, upsert: true },
      { query: {}, update: { $set: { a: 1 } }, upsert: true },
      { query: {}, update: [{ $set: { a: 1 } }] },
      { query: {}, update: { a: 1 }, collation: { locale: "en" } },
      { query: {}, update: { a: 1 }, fields: { "a.b": 1 } },
    ]
  ) {
    const err = await assertRejects(
      () => db.command({ findAndModify: "c", ...cmd }),
      MongoServerError,
    );
    assertEquals(err.codeName, "BadValue", JSON.stringify(cmd));
  }
  assertEquals(await db.collection<Doc>("c").findOne({}), { _id: 1 });
});

test("concurrent token claims with findOneAndUpdate: exactly one wins", async (db) => {
  // Axon's token store claims a segment by setting the owner only where it's unowned.
  const tokens = db.collection<Doc>("tokens");
  for (let round = 0; round < 5; round++) {
    await tokens.insertOne({ processorName: "p", segment: round, owner: null });
    const results = await Promise.all(
      Array.from({ length: 10 }, (_, i) =>
        tokens.findOneAndUpdate(
          { processorName: "p", segment: round, $or: [{ owner: null }, { owner: `node${i}` }] },
          { $set: { owner: `node${i}` } },
          { returnDocument: "after" },
        )),
    );
    const winners = results.filter((r) => r !== null);
    assertEquals(winners.length, 1, `round ${round}`);
    assertEquals((await tokens.findOne({ segment: round }))!.owner, winners[0]!.owner);
  }
});

test("concurrent $inc with findOneAndUpdate: every increment counts once", async (db) => {
  // A counter bumped as plume bumps its own: by an int64, reading the new document back.
  const counters = db.collection<Doc>("counters");
  await counters.insertOne({ _id: "counters", transactions: Long.fromNumber(0) });
  const seen: number[] = [];
  for (let round = 0; round < 10; round++) {
    const results = await Promise.all(
      Array.from({ length: 5 }, () =>
        counters.findOneAndUpdate(
          { _id: "counters" },
          { $inc: { transactions: Long.fromNumber(1) } },
          { returnDocument: "after" },
        )),
    );
    seen.push(...results.map((r) => Number(r!.transactions)));
  }
  assertEquals(seen.sort((a, b) => a - b), Array.from({ length: 50 }, (_, i) => i + 1));
  const stored = await counters.findOne({ _id: "counters" }, { promoteLongs: false });
  assertEquals(stored!.transactions, Long.fromNumber(50));
});
