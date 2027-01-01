// docdb dotted paths through arrays: filters, sort, `distinct` and index
// keys, through the official MongoDB driver, against the docdb daemon
// run-tests.sh starts on :27017 (array paths RFC, "Testing").
//
// The cases are the experiment's (mongo/papertrail/experiments/DocumentDB,
// results/2026-12-06-pg17-1.2.0-array-paths), by id, over the same data, with
// DocumentDB 1.2.0's answers. Where docdb departs from them, as the RFC
// decides, the case says so and asserts docdb's answer. Every filter runs
// three ways, which must agree: on a collection without indexes, scanned with
// a `$natural` hint, and through each multikey index of an indexed copy.
// Every sort runs in memory and, where an index provides it, from the index.
//
// Each test uses a database of its own, so tests don't see each other's data.
import { Db, MongoClient, MongoServerError } from "mongodb";
import { assert, assertEquals } from "@std/assert";

const URI = "mongodb://localhost:27017/?directConnection=true&serverSelectionTimeoutMS=5000";

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

// deno-lint-ignore no-explicit-any
type Doc = any;

const BAD_VALUE = 2;
const DUPLICATE_KEY = 11000;

let dbCounter = 0;

function test(name: string, fn: (db: Db) => Promise<void>) {
  Deno.test({
    name: `docdb array paths: ${name}`,
    ...opts,
    fn: async () => {
      const client = new MongoClient(URI);
      try {
        await client.connect();
        const db = `ap${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
        await fn(client.db(db));
      } finally {
        await client.close();
      }
    },
  });
}

/** The experiment's `p`: one document per shape a path `a.b` can meet. */
function pDocs(): Doc[] {
  return [
    { _id: 1, a: [{ b: 1 }, { b: 2 }] },
    { _id: 2, a: { b: 1 } },
    { _id: 3, a: [{ b: [1, 3] }, { b: 5 }] },
    { _id: 4, a: [1, 2] },
    { _id: 5, a: [{ c: 1 }] },
    { _id: 6, a: [{ b: null }] },
    { _id: 7, a: [] },
    { _id: 8, a: [[{ b: 7 }]] },
    { _id: 9, a: { b: [4, 6] } },
    { _id: 10, a: [{ b: { c: 1 } }, { b: { c: 2 } }] },
    { _id: 11 },
    { _id: 12, a: null },
    { _id: 13, a: [{ b: 1 }, { b: 1 }] },
    { _id: 14, a: [{ b: "x" }, { b: 2 }] },
    { _id: 15, a: { "0": { b: 9 } } },
    { _id: 16, a: [{ b: 1, c: 2 }, { b: 2, c: 1 }] },
    { _id: 17, a: [{ b: 1 }, 5, null] },
    { _id: 18, a: 5 },
    { _id: 19, a: [{ b: [[8]] }] },
  ];
}

/** The experiment's `e`: paths through two levels of arrays. */
function eDocs(): Doc[] {
  return [
    { _id: 1, a: [{ b: [{ c: 1 }, { c: 2 }] }, { b: { c: 3 } }, { b: 4 }] },
    { _id: 2, a: { b: [{ c: 1 }, 5] } },
    { _id: 3, a: [[{ b: 7 }], { b: 8 }] },
  ];
}

/** `p` unindexed, and `pi`: the same documents under the experiment's
 * indexes (I01, I10, I12). */
async function seed(db: Db) {
  await db.collection<Doc>("p").insertMany(pDocs());
  await db.collection<Doc>("pi").insertMany(pDocs());
  const created = await db.command({
    createIndexes: "pi",
    indexes: [
      { key: { "a.b": 1 }, name: "ab" },
      { key: { "a.0.b": 1 }, name: "a0b" },
      { key: { "a.b": 1, "a.c": 1 }, name: "ab_ac" },
    ],
  });
  assertEquals(created.ok, 1);
  await db.collection<Doc>("e").insertMany(eDocs());
  await db.collection<Doc>("ei").insertMany(eDocs());
  await db.command({ createIndexes: "ei", indexes: [{ key: { "a.b.c": 1 }, name: "abc" }] });
}

const INDEXES: Record<string, string[]> = { pi: ["ab", "a0b", "ab_ac"], ei: ["abc"] };

async function ids(db: Db, body: Doc): Promise<number[]> {
  const reply = await db.command({ ...body, projection: { _id: 1 } });
  return reply.cursor.firstBatch.map((d: Doc) => d._id);
}

/** `filter` over `plain` and its indexed copy, every way, all giving
 * `expected` (in `_id` order). */
async function check(db: Db, id: string, filter: Doc, expected: number[], plain = "p") {
  const indexed = `${plain}i`;
  const sort = { _id: 1 };
  assertEquals(await ids(db, { find: plain, filter, sort }), expected, `${id} unindexed`);
  assertEquals(await ids(db, { find: indexed, filter, sort, hint: { $natural: 1 } }), expected, `${id} $natural`);
  assertEquals(await ids(db, { find: indexed, filter, sort }), expected, `${id} planned`);
  for (const hint of INDEXES[indexed]) {
    assertEquals(await ids(db, { find: indexed, filter, sort, hint }), expected, `${id} via ${hint}`);
  }
}

test("filters through arrays (F)", async (db) => {
  await seed(db);
  const cases: [string, Doc, number[]][] = [
    ["F01", { "a.b": 1 }, [1, 2, 3, 13, 16, 17]],
    ["F02", { "a.b": 2 }, [1, 14, 16]],
    ["F03", { "a.b": 5 }, [3]],
    ["F04", { "a.b": 3 }, [3]],
    ["F05", { "a.b": [1, 3] }, [3]],
    ["F06", { "a.b": 7 }, []],
    ["F07", { "a.b": 4 }, [9]],
    ["F08", { "a.b": null }, [5, 6, 11, 12, 15, 18]],
    ["F09", { "a.b": { $exists: true } }, [1, 2, 3, 6, 9, 10, 13, 14, 16, 17, 19]],
    ["F10", { "a.b": { $exists: false } }, [4, 5, 7, 8, 11, 12, 15, 18]],
    ["F11", { "a.b": { $ne: 1 } }, [4, 5, 6, 7, 8, 9, 10, 11, 12, 14, 15, 18, 19]],
    ["F12", { "a.b": { $nin: [1, 2] } }, [4, 5, 6, 7, 8, 9, 10, 11, 12, 15, 18, 19]],
    ["F13", { "a.b": { $not: { $gt: 1 } } }, [2, 4, 5, 6, 7, 8, 10, 11, 12, 13, 15, 17, 18, 19]],
    ["F14", { "a.b": { $gt: 1 } }, [1, 3, 9, 14, 16]],
    ["F15", { "a.b": { $gt: 1, $lt: 3 } }, [1, 3, 14, 16]],
    ["F16", { "a.b": { $in: [5, null] } }, [3, 5, 6, 11, 12, 15, 18]],
    ["F17", { "a.b": { $ne: null } }, [1, 2, 3, 4, 7, 8, 9, 10, 13, 14, 16, 17, 19]],
    ["F18", { "a.b.c": 1 }, [10]],
    ["F19", { "a.b": { c: 1 } }, [10]],
    ["F20", { "a.b": 1, "a.c": 1 }, [16]],
    ["F21", { "a.b": 1, "a.c": 2 }, [16]],
    ["F22", { "a.b": "x" }, [14]],
    ["F23", { "a.b": { $lt: "z" } }, [14]],
    ["F24", { "a.b": { $exists: true, $ne: null } }, [1, 2, 3, 9, 10, 13, 14, 16, 17, 19]],
    ["F25", { a: { b: 1 } }, [1, 2, 13, 17]],
    ["F26", { "a.b": { $gte: 1, $lte: 1 } }, [1, 2, 3, 13, 16, 17]],
    ["F27", { "a.b": 8 }, []],
    ["F28", { "a.b": [8] }, [19]],
  ];
  for (const [id, filter, expected] of cases) await check(db, id, filter, expected);
});

test("filters through two levels of arrays (F29-F32)", async (db) => {
  await seed(db);
  await check(db, "F29", { "a.b.c": 1 }, [1, 2], "e");
  await check(db, "F30", { "a.b.c": 3 }, [1], "e");
  await check(db, "F31", { "a.b.c": null }, [1, 3], "e");
  await check(db, "F32", { "a.b.c": { $exists: false } }, [3], "e");
});

test("numeric segments (N)", async (db) => {
  await seed(db);
  const cases: [string, Doc, number[]][] = [
    ["N01", { "a.0": { b: 1 } }, [1, 13, 17]],
    ["N02", { "a.0.b": 1 }, [1, 3, 13, 16, 17]],
    ["N03", { "a.1.b": 2 }, [1, 14, 16]],
    ["N04", { "a.5.b": { $exists: true } }, []],
    ["N05", { "a.0": 1 }, [4]],
    ["N06", { "a.0.b": 9 }, [15]],
    ["N07", { "a.0.b": { $exists: false } }, [2, 4, 5, 7, 9, 11, 12, 18]],
    ["N08", { "a.0.b": 3 }, [3]],
    ["N09", { "a.0.0.b": 7 }, [8]],
    ["N10", { "a.00.b": 1 }, []],
    ["N11", { "a.-1.b": 1 }, []],
    // Elements without a field "0" are missing there, so null matches.
    ["N12", { "a.0.b": null }, [1, 2, 3, 5, 6, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19]],
    ["N13", { "a.b.0": 1 }, [3]],
    ["N14", { "a.5.b": null }, [1, 2, 3, 5, 6, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19]],
    ["N15", { "a.0": { $exists: true } }, [1, 3, 4, 5, 6, 8, 10, 13, 14, 15, 16, 17, 19]],
  ];
  for (const [id, filter, expected] of cases) await check(db, id, filter, expected);
});

test("indexes answer as scans do (I)", async (db) => {
  await seed(db);
  // I02-I08 are F01, F15, F08, F06, F05, F10 and F18 through ab, which
  // check() covers. I11 is N02 through a0b.
  await check(db, "I02", { "a.b": 1 }, [1, 2, 3, 13, 16, 17]);
  await check(db, "I11", { "a.0.b": 1 }, [1, 3, 13, 16, 17]);
  // I13: through the compound index over one array, which keys every pair.
  await check(db, "I13", { "a.b": 1, "a.c": 1 }, [16]);
  const ab_ac = await db.command({
    explain: { find: "pi", filter: { "a.b": 1, "a.c": 1 }, hint: "ab_ac" },
    verbosity: "queryPlanner",
  });
  const usage = ab_ac.queryPlanner.winningPlan.inputStage.indexUsage;
  assertEquals(usage.isMultiKey, true);
  assertEquals(usage.bounds, ["a.b: [1, 1]; a.c: [1, 1]"]);
  // I16. Departing from DocumentDB, whose index on a.0.b misses document 19
  // that its scan returns: docdb's index read matches the scan (N12).
  await check(db, "I16", { "a.0.b": null }, [1, 2, 3, 5, 6, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19]);
  // I19, I20: an element with a field named "0".
  await db.collection<Doc>("pn").insertMany([{ _id: 1, a: [{ "0": { b: 5 } }] }, { _id: 2, a: [{ b: 5 }] }]);
  await db.collection<Doc>("pni").insertMany([{ _id: 1, a: [{ "0": { b: 5 } }] }, { _id: 2, a: [{ b: 5 }] }]);
  await db.command({ createIndexes: "pni", indexes: [{ key: { "a.0.b": 1 }, name: "a0b" }] });
  INDEXES.pni = ["a0b"];
  await check(db, "I19/I20", { "a.0.b": 5 }, [1, 2], "pn");
});

test("compound indexes over two arrays are refused (I14, I15)", async (db) => {
  // Departing from DocumentDB, which accepts both: two fields meeting
  // different arrays in one document can't be keyed (RFC 0004).
  await db.collection<Doc>("par").insertOne({ _id: 1, a: [{ b: 1 }], x: [1, 2] });
  const err = await db.command({
    createIndexes: "par",
    indexes: [{ key: { "a.b": 1, x: 1 }, name: "ab_x" }],
  }).catch((e) => e);
  assert(err instanceof MongoServerError, `I14: ${JSON.stringify(err)}`);
  assertEquals(err.code, BAD_VALUE, "I14");
  await db.command({ createIndexes: "par2", indexes: [{ key: { "a.b": 1, x: 1 }, name: "ab_x" }] });
  const reply = await db.command({ insert: "par2", documents: [{ _id: 1, a: [{ b: 1 }], x: [1, 2] }] });
  assertEquals(reply.n, 0, "I15");
  assertEquals(reply.writeErrors[0].code, BAD_VALUE, "I15");
  // One field meeting an array is accepted; two meeting different ones,
  // wherever they are on the paths, aren't.
  const one = await db.command({
    insert: "par2",
    documents: [{ _id: 2, a: [{ b: 1 }], x: 1 }, { _id: 3, a: { b: 1 }, x: [3] }],
  });
  assertEquals(one.n, 2);
  const two = await db.command({ insert: "par2", documents: [{ _id: 4, a: { b: [1, 2] }, x: [3] }] });
  assertEquals(two.writeErrors[0].code, BAD_VALUE);
  // Through one array, with an extra array on one field only, is accepted.
  await db.command({ createIndexes: "same", indexes: [{ key: { "a.b": 1, "a.c": 1 }, name: "ab_ac" }] });
  const same = await db.command({
    insert: "same",
    documents: [{ _id: 1, a: [{ b: [1, 2], c: 1 }, { b: 3, c: 2 }] }, { _id: 2, a: [{ b: [1], c: [2] }] }],
  });
  assertEquals(same.n, 1, "a.b and a.c meeting arrays of their own");
  assertEquals(same.writeErrors[0].index, 1);
  assertEquals(same.writeErrors[0].code, BAD_VALUE);
});

test("unique indexes through arrays (U)", async (db) => {
  const insert = async (coll: string, doc: Doc) => {
    const reply = await db.command({ insert: coll, documents: [doc] });
    return reply.writeErrors?.[0]?.code ?? null;
  };
  await db.command({ createIndexes: "u", indexes: [{ key: { "a.b": 1 }, name: "ab", unique: true }] });
  assertEquals(await insert("u", { _id: 1, a: [{ b: 1 }, { b: 1 }] }), null, "U02");
  assertEquals(await insert("u", { _id: 2, a: { b: 1 } }), DUPLICATE_KEY, "U03");
  assertEquals(await insert("u", { _id: 3, a: [{ b: 2 }, { b: 3 }] }), null, "U04");
  assertEquals(await insert("u", { _id: 4, a: [{ c: 1 }] }), null, "U05");
  // The empty array, {} and another missing b all have the null key.
  assertEquals(await insert("u", { _id: 5, a: [] }), DUPLICATE_KEY, "U06");
  assertEquals(await insert("u", { _id: 6 }), DUPLICATE_KEY, "U07");
  assertEquals(await insert("u", { _id: 7, a: [{ c: 2 }] }), DUPLICATE_KEY, "U08");

  await db.command({ createIndexes: "u2", indexes: [{ key: { "a.b": 1 }, name: "ab", unique: true }] });
  assertEquals(await insert("u2", { _id: 1 }), null, "U11");
  assertEquals(await insert("u2", { _id: 2, a: [1, 2] }), DUPLICATE_KEY, "U12");
  assertEquals(await insert("u2", { _id: 3, a: [{ b: 1 }, 5] }), null, "U13");
  assertEquals(await insert("u2", { _id: 4, a: [[{ b: 2 }]] }), DUPLICATE_KEY, "U14");
  assertEquals(await insert("u2", { _id: 5, a: [{ b: null }] }), DUPLICATE_KEY, "U15");
  assertEquals(await insert("u2", { _id: 6, a: 5 }), DUPLICATE_KEY, "U16");
});

test("unique indexes on positions (U)", async (db) => {
  // DocumentDB 1.2.0's answers to each pair, inserted in this order into an
  // empty collection (results/2027-01-01-pg17-1.2.0-divergences).
  const cases: [Doc, Doc, Doc, boolean][] = [
    // An array taken by position is a value of its own, not its elements.
    [{ "a.0": 1 }, { a: [[1, 2]] }, { a: [[2, 1]] }, true],
    [{ "a.0": 1 }, { a: [[1, 2]] }, { a: [1] }, true],
    [{ "a.0": 1 }, { a: [[1, 2]] }, { a: [[1.0, 2]] }, false],
    [{ "a.1": 1 }, { a: [0, [2]] }, { a: { "1": [2] } }, false],
    // No element there: null.
    [{ "a.1": 1 }, { a: 0 }, { a: 0 }, false],
    [{ "a.1": 1 }, {}, { a: [1] }, false],
    // Elements that give the path nothing are null only to what comes later.
    [{ "a.0": 1 }, {}, { a: [1, 5] }, true],
    [{ "a.0": 1 }, { a: [1, 5] }, {}, false],
    [{ "a.0": 1 }, { a: [1, 5] }, { a: [2, 5] }, false],
    [{ "a.0": 1 }, { a: [1] }, {}, true],
    [{ "a.0.b": 1 }, {}, { a: [{ b: 1 }] }, true],
    [{ "a.0.b": 1 }, { a: [{ b: 1 }] }, {}, true],
    [{ "x": 1, "a.0": 1 }, { x: 1 }, { x: 1, a: [1, 5] }, true],
    [{ "x": 1, "a.0": 1 }, { x: 1, a: [1, 5] }, { x: 1 }, false],
    // ...unless they come after a null value and hold an array with a value
    // beside that null, or an empty one (U11).
    [{ "a.0": 1 }, { a: { "0": [0, null] } }, { a: [[0], null] }, false],
    [{ "a.0": 1 }, { a: { "0": [0, null] } }, { a: [[1, 0], 5] }, false],
    [{ "a.0": 1 }, { a: { "0": [0, null] } }, { a: [[1, 2], 5] }, true],
    [{ "a.0": 1 }, { a: { "0": [0, null] } }, { a: [[0]] }, true],
    [{ "x": 1, "a.0": 1 }, { x: 1, a: { "0": [0, null] } }, { x: 1, a: [[0], 5] }, false],
    // An empty array isn't null.
    [{ a: 1 }, {}, { a: [] }, true],
    [{ a: 1 }, { a: [] }, { a: [] }, false],
    [{ a: 1 }, { a: [] }, { a: [[]] }, true],
  ];
  for (const [i, [key, first, second, accepted]] of cases.entries()) {
    const coll = `u${i}`;
    const what = `${JSON.stringify(key)}: ${JSON.stringify(first)}, ${JSON.stringify(second)}`;
    await db.command({ createIndexes: coll, indexes: [{ key, name: "k", unique: true }] });
    const documents = [{ _id: 1, ...first }, { _id: 2, ...second }];
    const reply = await db.command({ insert: coll, documents });
    assertEquals(reply.writeErrors?.[0]?.code ?? null, accepted ? null : DUPLICATE_KEY, what);
    // Either way the first document can be rewritten.
    const q = { _id: 1 };
    const update = await db.command({ update: coll, updates: [{ q, u: { $set: { y: 1 } } }] });
    assertEquals([update.n, update.writeErrors], [1, undefined], what);
    await db.command({ delete: coll, deletes: [{ q, limit: 1 }] });
    const freed = await db.command({ insert: coll, documents: [{ _id: 3, ...first }] });
    if (!accepted) assertEquals(freed.n, 1, `${what}: the first's keys are free again`);
  }

  // A build refuses what either order of inserts would.
  await db.collection<Doc>("built").insertMany([{ _id: 1 }, { _id: 2, a: [1, 5] }]);
  const err = await db.command({
    createIndexes: "built",
    indexes: [{ key: { "a.0": 1 }, name: "a0", unique: true }],
  }).catch((e) => e);
  assertEquals(err.code, DUPLICATE_KEY);
});

test("arrays taken by position match and count whole", async (db) => {
  const docs = [
    { _id: 1, a: [[1, 2], 3] },
    { _id: 2, a: [1, 2] },
    { _id: 3, a: { "0": [1, 2] } },
    { _id: 4, a: [[null]] },
    { _id: 5, a: [[{ b: 1 }]] },
    { _id: 6, a: [[]] },
    { _id: 7 },
  ];
  await db.collection<Doc>("w").insertMany(docs);
  await db.collection<Doc>("wi").insertMany(docs);
  await db.command({ createIndexes: "wi", indexes: [{ key: { "a.0": 1 }, name: "a0" }] });
  INDEXES.wi = ["a0"];
  const cases: [Doc, number[]][] = [
    [{ "a.0": 1 }, [2, 3]],
    [{ "a.0": { $gt: 0 } }, [2, 3]],
    [{ "a.0": [1, 2] }, [1, 3]],
    [{ "a.0": { $in: [[1, 2], 2] } }, [1, 3]],
    [{ "a.0": [] }, [6]],
    [{ "a.0": null }, [7]],
    [{ "a.0": { $ne: 1 } }, [1, 4, 5, 6, 7]],
    [{ "a.0": { $exists: true } }, [1, 2, 3, 4, 5, 6]],
    [{ "a.0.b": 1 }, [5]],
  ];
  for (const [filter, expected] of cases) await check(db, JSON.stringify(filter), filter, expected, "w");
  const { values } = await db.command({ distinct: "w", key: "a.0" });
  assertEquals(values, [1, 2]);
  // They sort with the nulls.
  for (const coll of ["w", "wi"]) {
    assertEquals(await ids(db, { find: coll, sort: { "a.0": 1, _id: 1 } }), [1, 4, 5, 6, 7, 2, 3], coll);
    assertEquals(await ids(db, { find: coll, sort: { "a.0": -1, _id: 1 } }), [3, 2, 1, 4, 5, 6, 7], coll);
  }
});

test("an empty array sorts as null", async (db) => {
  const docs = [{ _id: 1, x: [] }, { _id: 2 }, { _id: 3, x: null }, { _id: 4, x: [] }, { _id: 5, x: 1 }, {
    _id: 6,
    x: [[]],
  }];
  await db.collection<Doc>("n").insertMany(docs);
  const sorts = async () => {
    assertEquals(await ids(db, { find: "n", sort: { x: 1, _id: 1 } }), [1, 2, 3, 4, 5, 6]);
    assertEquals(await ids(db, { find: "n", sort: { x: -1, _id: 1 } }), [6, 5, 1, 2, 3, 4]);
    assertEquals(await ids(db, { find: "n", filter: { x: [] }, sort: { _id: 1 } }), [1, 4, 6]);
    assertEquals(await ids(db, { find: "n", filter: { x: null }, sort: { _id: 1 } }), [2, 3]);
  };
  await sorts();
  await db.command({ createIndexes: "n", indexes: [{ key: { x: 1 }, name: "x" }] });
  await sorts();
  assertEquals(await ids(db, { find: "n", sort: { x: 1 }, hint: "x" }), [1, 2, 3, 4, 5, 6]);
});

test("NaN is only in ranges bound by NaN", async (db) => {
  const docs = [{ _id: 1, x: NaN }, { _id: 2, x: 1 }, { _id: 3, x: -Infinity }, { _id: 4, x: [NaN, 1] }, { _id: 5 }];
  await db.collection<Doc>("f").insertMany(docs);
  await db.collection<Doc>("fi").insertMany(docs);
  await db.command({ createIndexes: "fi", indexes: [{ key: { x: 1 }, name: "x" }] });
  INDEXES.fi = ["x"];
  const cases: [Doc, number[]][] = [
    [{ $lt: 5 }, [2, 3, 4]],
    [{ $lte: Infinity }, [2, 3, 4]],
    [{ $gt: -Infinity }, [2, 4]],
    [{ $gte: NaN }, [1, 4]],
    [{ $lte: NaN }, [1, 4]],
    [{ $gt: NaN }, []],
    [{ $lt: NaN }, []],
    [{ $eq: NaN }, [1, 4]],
    [{ $gte: NaN, $lt: 5 }, [4]],
    [{ $not: { $lt: 5 } }, [1, 5]],
  ];
  for (const [x, expected] of cases) await check(db, `x: ${Object.keys(x)}`, { x }, expected, "f");
});

test("sort through arrays (O, I09, I17)", async (db) => {
  await seed(db);
  const sorted = (coll: string, sort: Doc, hint?: Doc) =>
    ids(db, { find: coll, filter: {}, sort, ...(hint ? { hint } : {}) });
  // O01. Departing from DocumentDB, which sorts 17 ([{b: 1}, 5, null]) with
  // the null keys: its scalar elements contribute nothing, so it sorts as 1.
  // O01 ties sort by _id.
  const o01 = [4, 5, 6, 7, 8, 11, 12, 15, 18, 1, 2, 3, 13, 16, 17, 14, 9, 10, 19];
  assertEquals(await sorted("p", { "a.b": 1, _id: 1 }), o01, "O01");
  assertEquals(await sorted("pi", { "a.b": 1, _id: 1 }), o01, "O01 indexed");
  // I09: from the index, ties in _id order.
  assertEquals(await sorted("pi", { "a.b": 1 }, "ab"), o01, "I09");
  const o02 = [19, 10, 14, 9, 3, 1, 16, 2, 13, 17, 4, 5, 6, 7, 8, 11, 12, 15, 18];
  assertEquals(await sorted("p", { "a.b": -1, _id: 1 }), o02, "O02");
  // From the index read backward, ties come in descending _id order.
  assertEquals(
    await sorted("pi", { "a.b": -1 }, "ab"),
    [19, 10, 14, 9, 3, 16, 1, 17, 13, 2, 18, 15, 12, 11, 8, 7, 6, 5, 4],
    "O02 from the index",
  );
  // O03. Departing from DocumentDB's in-memory sort, as its index sort
  // (I17) does: the null key of elements without a field "0" is the least,
  // so every array of documents (1, 3, 10, 13, 14, 16, 17, 19) sorts with
  // the nulls.
  const o03 = [1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 8, 15];
  assertEquals(await sorted("p", { "a.0.b": 1, _id: 1 }), o03, "O03");
  assertEquals(await sorted("pi", { "a.0.b": 1 }, "a0b"), o03, "I17");
  // O04.
  assertEquals(
    await ids(db, { find: "p", filter: { "a.b": { $gt: 1 } }, sort: { "a.b": 1, _id: 1 } }),
    [1, 3, 16, 14, 9],
    "O04",
  );

  await db.collection<Doc>("s").insertMany([
    { _id: 1, a: [{ b: [5, 6] }] },
    { _id: 2, a: [{ b: 4 }] },
    { _id: 3, a: [{ b: 7 }] },
    { _id: 4, a: { b: [1, 9] } },
    { _id: 5, a: [{ b: 3 }, { b: 8 }] },
  ]);
  // O05. Departing from DocumentDB: every document has the null key for
  // a.0.b (an element without a field "0", or `a` a document without one),
  // so all five tie on null and sort by _id.
  assertEquals(await sorted("s", { "a.0.b": 1, _id: 1 }), [1, 2, 3, 4, 5], "O05");
  assertEquals(await sorted("s", { "a.0.b": -1, _id: 1 }), [3, 1, 2, 5, 4], "O06");
  assertEquals(await sorted("s", { "a.b": 1, _id: 1 }), [4, 5, 2, 1, 3], "O07");
  assertEquals(await sorted("s", { "a.b": -1, _id: 1 }), [4, 5, 3, 1, 2], "O08");
});

test("distinct through arrays (D)", async (db) => {
  await seed(db);
  const values = async (coll: string, key: string, hint?: string) =>
    (await db.command({ distinct: coll, key, ...(hint ? { hint } : {}) })).values;
  const d01 = [null, 1, 2, 3, 4, 5, 6, "x", { c: 1 }, { c: 2 }, [8]];
  assertEquals(await values("p", "a.b"), d01, "D01");
  assertEquals(await values("pi", "a.b", "ab"), d01, "D01 via ab");
  assertEquals(await values("p", "a.0.b"), [null, 1, 3, 7, 9, "x", { c: 1 }, [8]], "D02");
  assertEquals(await values("p", "a.b.c"), [1, 2], "D03");
  await db.collection<Doc>("dm").insertMany([{ _id: 1, a: [{ c: 1 }] }, { _id: 2 }, { _id: 3, a: [] }]);
  assertEquals(await values("dm", "a.b"), [], "D04");
  assertEquals(await values("e", "a.b.c"), [1, 2, 3], "D05");
  assertEquals(await values("ei", "a.b.c", "abc"), [1, 2, 3], "D05 via abc");
});
