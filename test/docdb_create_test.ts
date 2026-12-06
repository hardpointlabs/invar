// docdb `create` and `buildInfo`, through the official MongoDB driver, against
// the docdb daemon run-tests.sh starts on :27017 (create/buildInfo RFC,
// "Testing").
//
// The cases are the experiment's (mongo/papertrail/experiments/DocumentDB,
// results/2026-12-06-pg17-1.2.0-create), by id. Where docdb departs from what
// DocumentDB 1.2.0 did, as the RFC decides, the case says so.
//
// Each test uses a database of its own, so tests don't see each other's data.
import { Db, MongoClient, MongoServerError } from "mongodb";
import { assert, assertEquals, assertRejects } from "@std/assert";

const URI = "mongodb://localhost:27017/?directConnection=true&serverSelectionTimeoutMS=5000";

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

// deno-lint-ignore no-explicit-any
type Doc = any;

const BAD_VALUE = 2;
const TYPE_MISMATCH = 14;

let dbCounter = 0;

function test(name: string, fn: (db: Db, client: MongoClient) => Promise<void>) {
  Deno.test({
    name: `docdb create: ${name}`,
    ...opts,
    fn: async () => {
      const client = new MongoClient(URI);
      try {
        await client.connect();
        const db = `cr${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
        await fn(client.db(db), client);
      } finally {
        await client.close();
      }
    },
  });
}

async function fails(db: Db, body: Doc, code: number) {
  const e = await assertRejects(() => db.command(body), MongoServerError);
  assertEquals(e.code, code, `${JSON.stringify(body)}: ${e.message}`);
}

/** The collections `listCollections` lists, by name. */
async function names(db: Db): Promise<string[]> {
  return (await db.listCollections({}, { nameOnly: true }).toArray()).map((c) => c.name).sort();
}

/** `listCollections`' entry for one collection, or undefined. */
async function entry(db: Db, name: string): Promise<Doc> {
  return (await db.listCollections({ name }).toArray())[0];
}

test("a created collection is empty, listed and usable (C01, C05 to C07)", async (db, client) => {
  assertEquals(await db.command({ create: "a" }), { ok: 1 });
  const a = await entry(db, "a");
  assertEquals(a.type, "collection");
  assertEquals(a.options, {});
  assertEquals(await db.collection<Doc>("a").find({}).toArray(), []);
  assertEquals((await db.collection<Doc>("a").listIndexes().toArray()).map((i) => i.name), ["_id_"]);

  // C05: the database exists now.
  const databases = await client.db("admin").command({ listDatabases: 1, nameOnly: true });
  assert(databases.databases.some((d: Doc) => d.name === db.databaseName));

  // C06: inserts and indexes, as on any collection.
  await db.collection<Doc>("a").insertOne({ _id: 1, v: 1 });
  await db.collection<Doc>("a").createIndex({ v: 1 });
  assertEquals(await db.collection<Doc>("a").find({}).toArray(), [{ _id: 1, v: 1 }]);
  assertEquals((await db.collection<Doc>("a").listIndexes().toArray()).map((i) => i.name), ["_id_", "v_1"]);

  // C07: dropped, and created again, empty.
  await db.collection<Doc>("a").drop();
  assertEquals(await names(db), []);
  assertEquals(await db.command({ create: "a" }), { ok: 1 });
  assertEquals(await names(db), ["a"]);
  assertEquals(await db.collection<Doc>("a").find({}).toArray(), []);
  assertEquals((await db.collection<Doc>("a").listIndexes().toArray()).map((i) => i.name), ["_id_"]);

  // An emptied collection stays, as one an insert made does.
  await db.collection<Doc>("a").insertOne({ _id: 2 });
  await db.collection<Doc>("a").deleteOne({ _id: 2 });
  assertEquals(await names(db), ["a"]);
});

test("creating a collection that exists changes nothing (C02 to C04, E01)", async (db) => {
  await db.command({ create: "a" });
  await db.collection<Doc>("b").insertMany([{ _id: 1 }, { _id: 2 }]);
  await db.collection<Doc>("c").createIndex({ x: 1 });
  await db.collection<Doc>("c").insertOne({ _id: 1, x: 1 });
  for (const name of ["a", "b", "c"]) {
    assertEquals(await db.command({ create: name }), { ok: 1 }, name);
  }
  assertEquals(await names(db), ["a", "b", "c"]);
  assertEquals((await db.collection<Doc>("b").find({}).toArray()).length, 2);
  assertEquals((await db.collection<Doc>("c").listIndexes().toArray()).map((i) => i.name), ["_id_", "x_1"]);

  // E01: an unsupported option fails even on a collection that exists, and
  // leaves it alone.
  await fails(db, { create: "b", capped: true, size: 4096 }, BAD_VALUE);
  assertEquals((await db.collection<Doc>("b").find({}).toArray()).length, 2);
});

test("options that change nothing are accepted (O03 to O30)", async (db) => {
  const accepted: [string, Doc][] = [
    ["O03", { capped: false }],
    ["O04", { size: 4096 }],
    ["O07", { validator: {} }],
    ["O08", { validationLevel: "strict", validationAction: "error" }],
    ["O09", { validationLevel: "off" }],
    ["O10", { storageEngine: {} }],
    ["O11", { indexOptionDefaults: {} }],
    ["O18", { expireAfterSeconds: 60 }],
    ["O22", { writeConcern: { w: 1 } }],
    ["O23", { comment: "hello" }],
    ["O27", { idIndex: { key: { _id: 1 }, name: "_id_" } }],
    ["O29", { flags: 1 }],
    ["O30", { maxTimeMS: 1000 }],
    // O24. Departing from DocumentDB, which rejects unknown fields: ignored,
    // as find ignores them.
    ["O24", { bogus: 1 }],
  ];
  for (const [id, options] of accepted) {
    const name = id.toLowerCase();
    assertEquals(await db.command({ create: name, ...options }), { ok: 1 }, id);
    // docdb keeps no options: every collection lists `options: {}`.
    assertEquals((await entry(db, name))?.options, {}, id);
  }
});

test("options that would change the collection are rejected (O01 to O28)", async (db) => {
  const rejected: [string, Doc][] = [
    ["O01", { capped: true, size: 4096 }],
    ["O02", { capped: true }],
    ["O05", { capped: true, size: 4096, max: 10 }],
    // O06, O12, O13. Departing from DocumentDB, which supports them: docdb
    // has no validation and no views.
    ["O06", { validator: { x: { $type: "int" } } }],
    ["O12", { viewOn: "b", pipeline: [{ $match: {} }] }],
    ["O13", { viewOn: "b" }],
    ["O14", { pipeline: [] }],
    ["O15", { collation: { locale: "en" } }],
    ["O16", { collation: { locale: "simple" } }],
    ["O17", { timeseries: { timeField: "t" } }],
    ["O19", { clusteredIndex: { key: { _id: 1 }, unique: true } }],
    ["O20", { changeStreamPreAndPostImages: { enabled: true } }],
    ["O21", { encryptedFields: { fields: [] } }],
    ["O28", { autoIndexId: false }],
    ["idIndex", { idIndex: { key: { a: 1 }, name: "a_1" } }],
  ];
  for (const [id, options] of rejected) {
    await fails(db, { create: id.toLowerCase(), ...options }, BAD_VALUE);
  }
  await fails(db, { create: "o25", capped: "yes" }, TYPE_MISMATCH); // O25
  await fails(db, { create: "o26", validator: 1 }, TYPE_MISMATCH); // O26
  // Nothing was created.
  assertEquals(await names(db), []);
});

test("names (N01 to N11)", async (db) => {
  await fails(db, { create: 1 }, TYPE_MISMATCH); // N01
  await fails(db, { create: null }, TYPE_MISMATCH); // N10
  await fails(db, { create: "" }, BAD_VALUE); // N02
  await fails(db, { create: "x\u0000y" }, BAD_VALUE); // N07
  // N03, N04, N06, N09. Departing from DocumentDB, which rejects them:
  // create takes the names an insert takes.
  const accepted = ["x.y", "n".repeat(200), "a b é", "x$y", "system.foo", ".x", "n".repeat(300)];
  for (const name of accepted) {
    assertEquals(await db.command({ create: name }), { ok: 1 }, name);
  }
  assertEquals(await names(db), [...accepted].sort());
});

test("the Node driver's createCollection (D01 to D03)", async (db) => {
  const d1 = await db.createCollection("d1"); // D01
  assertEquals(d1.collectionName, "d1");
  await db.createCollection("d1"); // D02: again, no error
  await assertRejects(() => db.createCollection("d3", { capped: true, size: 4096 }), MongoServerError); // D03
  assertEquals(await names(db), ["d1"]);
});

test("buildInfo (B01 to B09)", async (db, client) => {
  const admin = client.db("admin");
  const expected = { version: "7.0.0", versionArray: [7, 0, 0, 0], bits: 64, maxBsonObjectSize: 16777216, ok: 1 };
  assertEquals(await admin.command({ buildInfo: 1 }), expected); // B01
  assertEquals(await db.command({ buildInfo: 1 }), expected); // B02
  assertEquals(await admin.command({ buildinfo: 1 }), expected); // B03
  assertEquals(await admin.command({ buildInfo: 0 }), expected); // B04
  assertEquals(await admin.command({ buildInfo: 1, bogus: 1 }), expected); // B05
  assertEquals(await admin.command({ buildInfo: "x" }), expected); // B06
  // B08, B09: the driver's helpers, which send `buildinfo`.
  assertEquals(await admin.admin().buildInfo(), expected);
  assertEquals(await admin.admin().serverInfo(), expected);
  // hello keeps its wire versions.
  const hello = await admin.command({ hello: 1 });
  assertEquals([hello.minWireVersion, hello.maxWireVersion], [8, 25]);
});
