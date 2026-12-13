// docdb `aggregate` and `distinct`, through the official MongoDB driver,
// against the docdb daemon run-tests.sh starts on :27017 (aggregate/distinct
// RFC, "Testing").
//
// The cases are the experiment's (mongo/papertrail/experiments/DocumentDB,
// results/2026-12-05-pg17-1.2.0-aggregate), by id, over the same data. Where
// docdb departs from what DocumentDB 1.2.0 did, as the RFC decides, the case
// says so. Every successful pipeline over `c` and `letters` runs three ways:
// as written, with a `$natural` hint, and over an unindexed copy of the
// collection; the three must agree, in order where the pipeline's output is
// sorted, as a set of documents otherwise.
//
// Each test uses a database of its own, so tests don't see each other's data.
import { BSON, Db, Decimal128, Double, Int32, Long, MongoClient, MongoServerError, ObjectId } from "mongodb";
import { assert, assertEquals, assertNotEquals, assertRejects } from "@std/assert";

const { EJSON } = BSON;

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
    name: `docdb aggregate: ${name}`,
    ...opts,
    fn: async () => {
      const client = new MongoClient(URI);
      try {
        await client.connect();
        const db = `ag${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
        await fn(client.db(db), client);
      } finally {
        await client.close();
      }
    },
  });
}

const oid = (n: number) => new ObjectId(n.toString(16).padStart(24, "0"));

/** The experiment's `c`: `_id` order and insertion order differ. */
function cDocs(): Doc[] {
  return [
    { _id: 5, k: "x", v: 1, n: 1, sub: { a: 1, b: 2 }, arr: [1, 2] },
    { _id: 3, k: "y", v: 2, n: 2, sub: { a: 3 }, arr: [2, 3] },
    { _id: 9, k: "x", v: 3, n: new Double(1.5), sub: null },
    { _id: 1, k: "x", v: 4, n: new Long(10), arr: [] },
    { _id: 7, k: null, v: 5, n: "text" },
    { _id: 2, v: 6, n: new Int32(2147483647), sub: { a: 4, c: [1, 2] } },
    { _id: 8, k: "y", v: 7, n: [1, 2], sub: 5 },
  ];
}

/** The experiment's `letters`, shaped like Axon's dead letters. Within `s1`,
 * the letter inserted first (`index: 0`) has the higher `_id`. */
function letterDocs(): Doc[] {
  return [
    {
      _id: oid(3),
      processingGroup: "g",
      sequenceIdentifier: "s1",
      index: 0,
      lastTouched: { seconds: 30, nanoseconds: 0 },
      processingStarted: null,
    },
    {
      _id: oid(1),
      processingGroup: "g",
      sequenceIdentifier: "s1",
      index: 1,
      lastTouched: { seconds: 10, nanoseconds: 0 },
      processingStarted: null,
    },
    {
      _id: oid(2),
      processingGroup: "g",
      sequenceIdentifier: "s2",
      index: 0,
      lastTouched: { seconds: 20, nanoseconds: 5 },
      processingStarted: { seconds: 100, nanoseconds: 0 },
    },
    {
      _id: oid(4),
      processingGroup: "g",
      sequenceIdentifier: "s3",
      index: 0,
      lastTouched: { seconds: 20, nanoseconds: 1 },
    },
    {
      _id: oid(5),
      processingGroup: "h",
      sequenceIdentifier: "s1",
      index: 0,
      lastTouched: { seconds: 1, nanoseconds: 0 },
      processingStarted: null,
    },
  ];
}

/** `c` and `letters` with indexes, `cPlain` and `lettersPlain` without, and
 * the experiment's `d`, `nums` and `big`. */
async function seed(db: Db) {
  await db.collection<Doc>("c").createIndex({ k: 1 });
  await db.collection<Doc>("c").createIndex({ "sub.a": 1 });
  await db.collection<Doc>("c").createIndex({ v: -1 });
  await db.collection<Doc>("c").insertMany(cDocs());
  await db.collection<Doc>("cPlain").insertMany(cDocs());
  await db.command({
    createIndexes: "letters",
    indexes: [
      { key: { processingGroup: 1 }, name: "processingGroupIdentifierIndex" },
      { key: { processingGroup: 1, sequenceIdentifier: 1 }, name: "processingGroupAndSequenceIdentifierIndex" },
      {
        key: { processingGroup: 1, sequenceIdentifier: 1, index: 1 },
        name: "uniqueDeadLetterEntryIndex",
        unique: true,
      },
    ],
  });
  await db.collection<Doc>("letters").insertMany(letterDocs());
  await db.collection<Doc>("lettersPlain").insertMany(letterDocs());
  await db.collection<Doc>("d").insertMany([
    { _id: 1, a: "x", t: [1, 2, [3]], o: { p: 1, q: 2 }, s: { u: [{ w: 1 }, { w: 2 }] } },
    { _id: 2, a: "y", t: 2, o: { q: 2, p: 1 }, s: { u: { w: 3 } } },
    { _id: 3, a: "x", t: new Double(1), o: { p: 1, q: 2 } },
    { _id: 4, a: null, t: new Long(1), o: null },
    { _id: 5, t: [], s: { u: [] } },
    { _id: 6, a: 1, t: [null, 4] },
  ]);
  await db.collection<Doc>("nums").insertMany([
    { _id: 1, x: new Int32(1) },
    { _id: 2, x: new Double(1) },
    { _id: 3, x: new Long(1) },
    { _id: 5, x: "1" },
  ]);
  await db.collection<Doc>("big").insertMany([
    { _id: 1, x: Long.fromString("9223372036854775807") },
    { _id: 2, x: new Long(1) },
    { _id: 3, x: new Decimal128("0.1") },
  ]);
}

/** Sends a raw command, with numbers left as their BSON types. */
async function command(db: Db, body: Doc): Promise<Doc> {
  return await db.command(body, { promoteValues: false, promoteLongs: false });
}

/** Every document an `aggregate` returns, paging through its cursor. */
async function aggregate(db: Db, collection: string, pipeline: Doc[], extra: Doc = {}): Promise<Doc[]> {
  const reply = await command(db, { aggregate: collection, pipeline, cursor: {}, ...extra });
  const docs = [...reply.cursor.firstBatch];
  let id = reply.cursor.id;
  while (!id.isZero()) {
    const more = await command(db, { getMore: id, collection });
    docs.push(...more.cursor.nextBatch);
    id = more.cursor.id;
  }
  return docs;
}

/** Canonical Extended JSON: equal exactly when the values and their BSON
 * types are. */
const canon = (v: unknown) => EJSON.stringify(v, { relaxed: false });
const sorted = (docs: Doc[]) => docs.map(canon).sort();

function assertDocs(actual: Doc[], expected: Doc[], ordered: boolean, what: string) {
  if (ordered) {
    assertEquals(actual.map(canon), expected.map(canon), what);
  } else {
    assertEquals(sorted(actual), sorted(expected), what);
  }
}

async function fails(db: Db, body: Doc, code: number) {
  const e = await assertRejects(() => command(db, body), MongoServerError);
  assertEquals(Number(e.code), code, `${canon(body)}: ${e.message}`);
}

/** A pipeline case: its expected output, compared in order if `ordered`. */
interface Case {
  id: string;
  collection?: "c" | "letters";
  pipeline: Doc[];
  expect: Doc[];
  ordered?: boolean;
}

/** Runs each case as written, with a `$natural` hint, and over the unindexed
 * copy. */
async function runCases(db: Db, cases: Case[]) {
  for (const { id, collection = "c", pipeline, expect, ordered = false } of cases) {
    assertDocs(await aggregate(db, collection, pipeline), expect, ordered, id);
    assertDocs(
      await aggregate(db, collection, pipeline, { hint: { $natural: 1 } }),
      expect,
      ordered,
      `${id} with a $natural hint`,
    );
    assertDocs(await aggregate(db, `${collection}Plain`, pipeline), expect, ordered, `${id} unindexed`);
  }
}

const agg = (collection: string, pipeline: Doc[], extra: Doc = {}) => ({
  aggregate: collection,
  pipeline,
  cursor: {},
  ...extra,
});

const i32 = (n: number) => new Int32(n);
const i64 = (n: number | string) => typeof n === "string" ? Long.fromString(n) : new Long(n);
const dbl = (n: number) => new Double(n);

test("the command envelope and cursor (A01 to A19)", async (db) => {
  await seed(db);
  await runCases(db, [
    {
      id: "A01",
      pipeline: [{ $match: { k: "x" } }, { $project: { _id: 1 } }],
      expect: [{ _id: 5 }, { _id: 9 }, { _id: 1 }],
    },
    { id: "A09", pipeline: [], expect: cDocs() },
  ]);

  // A02: batchSize, then getMore's.
  const a02 = await command(db, agg("c", [], { cursor: { batchSize: 2 } }));
  assertEquals(a02.cursor.firstBatch.length, 2);
  assert(!a02.cursor.id.isZero());
  assertEquals(a02.cursor.ns, `${db.databaseName}.c`);
  const a02b = await command(db, { getMore: a02.cursor.id, collection: "c", batchSize: 3 });
  assertEquals(a02b.cursor.nextBatch.length, 3);

  // A12: batchSize 0 is an empty first batch and an open cursor, also for a
  // pipeline that is a find.
  for (const pipeline of [[], [{ $group: { _id: "$k" } }]]) {
    const a12 = await command(db, agg("c", pipeline, { cursor: { batchSize: 0 } }));
    assertEquals(a12.cursor.firstBatch, []);
    assert(!a12.cursor.id.isZero());
    const rest = await command(db, { getMore: a12.cursor.id, collection: "c" });
    assertEquals(rest.cursor.nextBatch.length, pipeline.length ? 3 : 7);
  }

  // A10: a collection that doesn't exist yields nothing.
  assertEquals(await aggregate(db, "nothing", [{ $match: {} }]), []);
  assertEquals(await aggregate(db, "nothing", [{ $group: { _id: 1, n: { $sum: 1 } } }]), []);
  // A14: allowDiskUse is accepted.
  assertEquals((await aggregate(db, "c", [{ $limit: 1 }], { allowDiskUse: true })).length, 1);
  // A15: hint by name.
  assertEquals(
    (await aggregate(db, "letters", [{ $match: { processingGroup: "g" } }], {
      hint: "processingGroupIdentifierIndex",
    })).length,
    4,
  );
  // A19. Departing from DocumentDB, which rejects them: unknown fields are
  // ignored, as find ignores them.
  assertEquals((await aggregate(db, "c", [], { bogus: 1 })).length, 7);

  // A03. Departing from DocumentDB's FailedToParse: BadValue.
  await fails(db, { aggregate: "c", pipeline: [] }, BAD_VALUE);
  await fails(db, { aggregate: "c", cursor: {} }, BAD_VALUE); // A04
  await fails(db, { aggregate: "c", pipeline: { $match: {} }, cursor: {} }, TYPE_MISMATCH); // A05
  await fails(db, agg("c", [1]), TYPE_MISMATCH); // A06
  await fails(db, agg("c", [{ $match: {}, $limit: 1 }]), BAD_VALUE); // A07
  await fails(db, agg("c", [{ $bogus: {} }]), BAD_VALUE); // A08
  await fails(db, { aggregate: 1, pipeline: [{ $match: {} }], cursor: {} }, BAD_VALUE); // A11
  await fails(db, agg("c", [], { cursor: { batchSize: -1 } }), BAD_VALUE); // A13
  await fails(db, agg("letters", [{ $match: { processingGroup: "g" } }], { hint: "nope" }), BAD_VALUE); // A16
  await fails(db, { aggregate: "c", pipeline: [], cursor: 1 }, TYPE_MISMATCH); // A17
  await fails(db, agg("c", [{}]), BAD_VALUE); // A18
  // Options that would change the result.
  for (const option of [{ collation: { locale: "en" } }, { let: { x: 1 } }, { explain: true }]) {
    await fails(db, agg("c", [], option), BAD_VALUE);
  }
});

test("$match (M01 to M04)", async (db) => {
  await seed(db);
  await runCases(db, [
    {
      id: "M01",
      pipeline: [{ $match: { $or: [{ "sub.a": { $gte: 3 } }, { k: null }] } }, { $project: { _id: 1 } }],
      expect: [{ _id: 3 }, { _id: 2 }, { _id: 7 }],
    },
    {
      id: "M02",
      pipeline: [{ $group: { _id: "$k", n: { $sum: 1 } } }, { $match: { n: { $gte: 2 } } }, { $sort: { _id: 1 } }],
      expect: [{ _id: null, n: i32(2) }, { _id: "x", n: i32(3) }, { _id: "y", n: i32(2) }],
      ordered: true,
    },
    {
      id: "M04",
      pipeline: [{ $match: { k: "x" } }, { $match: { v: { $gt: 1 } } }, { $project: { _id: 1 } }],
      expect: [{ _id: 9 }, { _id: 1 }],
    },
    // A $match after other stages.
    {
      id: "M05",
      pipeline: [{ $sort: { v: -1 } }, { $limit: 4 }, { $match: { k: "y" } }, {
        $group: { _id: "$k", n: { $sum: 1 } },
      }],
      expect: [{ _id: "y", n: i32(1) }],
    },
  ]);
  await fails(db, agg("c", [{ $match: 1 }]), BAD_VALUE); // M03
});

test("$group keys (G01 to G21)", async (db) => {
  await seed(db);
  await runCases(db, [
    { id: "G01", pipeline: [{ $group: { _id: "$k" } }], expect: [{ _id: "x" }, { _id: "y" }, { _id: null }] },
    { id: "G02", pipeline: [{ $group: { _id: null, n: { $sum: 1 } } }], expect: [{ _id: null, n: i32(7) }] },
    { id: "G03", pipeline: [{ $group: { _id: 1, n: { $sum: 1 } } }], expect: [{ _id: i32(1), n: i32(7) }] },
    { id: "G04", pipeline: [{ $match: { k: "none" } }, { $group: { _id: null, n: { $sum: 1 } } }], expect: [] },
    {
      id: "G05",
      pipeline: [{ $match: { _id: { $in: [2, 7] } } }, { $group: { _id: "$k", ids: { $first: "$_id" } } }],
      expect: [{ _id: null, ids: i32(7) }],
    },
    {
      id: "G07",
      pipeline: [{ $group: { _id: "$arr", n: { $sum: 1 } } }],
      expect: [
        { _id: [1, 2], n: i32(1) },
        { _id: [2, 3], n: i32(1) },
        { _id: [], n: i32(1) },
        { _id: null, n: i32(4) },
      ],
    },
    {
      id: "G08",
      pipeline: [{ $group: { _id: { k: "$k", a: "$sub.a" }, n: { $sum: 1 } } }],
      expect: [
        { _id: { k: "x", a: 1 }, n: i32(1) },
        { _id: { k: "y", a: 3 }, n: i32(1) },
        { _id: { k: "x" }, n: i32(2) },
        { _id: { k: null }, n: i32(1) },
        { _id: { a: 4 }, n: i32(1) },
        { _id: { k: "y" }, n: i32(1) },
      ],
    },
    { id: "G17", pipeline: [{ $group: { _id: "k", n: { $sum: 1 } } }], expect: [{ _id: "k", n: i32(7) }] },
    { id: "G18", pipeline: [{ $group: { _id: {}, n: { $sum: 1 } } }], expect: [{ _id: {}, n: i32(7) }] },
  ]);

  // G06: numbers group by value, under the first document's key; the string
  // apart.
  assertDocs(
    await aggregate(db, "nums", [{ $group: { _id: "$x", first: { $first: "$_id" }, n: { $sum: 1 } } }]),
    [{ _id: i32(1), first: i32(1), n: i32(3) }, { _id: "1", first: i32(5), n: i32(1) }],
    false,
    "G06",
  );
  // G06's decimal. Departing from DocumentDB: decimal keys are an error.
  await db.collection<Doc>("nums").insertOne({ _id: 4, x: new Decimal128("1.0") });
  await fails(db, agg("nums", [{ $group: { _id: "$x" } }]), BAD_VALUE);

  // G09. Departing from DocumentDB, which collects [1, 2]: expression paths
  // don't descend into arrays yet (phase 2 of the array paths RFC), so
  // s.u.w through an array is missing.
  assertDocs(
    await aggregate(db, "d", [{ $group: { _id: "$s.u.w" } }]),
    [{ _id: null }, { _id: i32(3) }],
    false,
    "G09",
  );

  for (
    const group of [
      { n: { $sum: 1 } }, // G10: no _id
      { _id: null, "a.b": { $sum: 1 } }, // G11
      { _id: null, $n: { $sum: 1 } }, // G12
      { _id: null, n: { $bogus: 1 } }, // G13
      { _id: null, n: { $sum: 1, $first: "$v" } }, // G14
      { _id: null, n: 1 }, // G15
      { _id: { $literal: 1 } }, // G19. Departing from DocumentDB: operators aren't supported
      { _id: "$" }, // G20. Departing from DocumentDB, which takes the literal "$"
      { _id: null, v: { $push: "$v" } }, // G21: only $first and $sum
      { _id: "$$ROOT" },
      { _id: ["$k"] },
    ]
  ) {
    await fails(db, agg("c", [{ $group: group }]), BAD_VALUE);
  }
  await fails(db, agg("c", [{ $group: 1 }]), BAD_VALUE); // G16
});

test("$first (F01 to F12)", async (db) => {
  await seed(db);
  await runCases(db, [
    // The first inserted, though `_id` 1 is lowest and scans come in `_id`
    // or index order.
    { id: "F01", pipeline: [{ $group: { _id: null, first: { $first: "$_id" } } }], expect: [{ _id: null, first: 5 }] },
    {
      id: "F02",
      pipeline: [{ $group: { _id: "$k", first: { $first: "$_id" } } }],
      expect: [{ _id: "x", first: 5 }, { _id: "y", first: 3 }, { _id: null, first: 7 }],
    },
    // Read through the index on `v`, in descending order.
    {
      id: "F02v",
      pipeline: [{ $match: { v: { $gte: 2 } } }, { $group: { _id: "$k", first: { $first: "$_id" } } }],
      expect: [{ _id: "x", first: 9 }, { _id: "y", first: 3 }, { _id: null, first: 7 }],
    },
    {
      id: "F03",
      pipeline: [{ $sort: { _id: 1 } }, { $group: { _id: null, first: { $first: "$_id" } } }],
      expect: [{ _id: null, first: 1 }],
    },
    // After a $sort, the first in sorted order, even one a $sort in the tail.
    {
      id: "F03b",
      pipeline: [{ $match: { k: "x" } }, { $project: { k: 1 } }, { $sort: { _id: -1 } }, {
        $group: { _id: "$k", first: { $first: "$_id" } },
      }],
      expect: [{ _id: "x", first: 9 }],
    },
    {
      id: "F04",
      pipeline: [{ $sort: { _id: 1 } }, { $group: { _id: "$k", first: { $first: "$arr" } } }],
      expect: [{ _id: "x", first: [] }, { _id: "y", first: [2, 3] }, { _id: null, first: null }],
    },
    {
      id: "F05",
      pipeline: [{ $match: { _id: 1 } }, {
        $group: { _id: null, f: { $first: { sub: "$sub", v: "$v", none: "$none" } } },
      }],
      expect: [{ _id: null, f: { v: 4 } }],
    },
    {
      id: "F06",
      pipeline: [{ $group: { _id: null, n: { $first: 7 }, s: { $first: "abc" } } }],
      expect: [{ _id: null, n: 7, s: "abc" }],
    },
    {
      id: "F08",
      pipeline: [{ $match: { _id: 5 } }, { $group: { _id: null, f: { $first: { x: { y: "$sub.a", z: 2 } } } } }],
      expect: [{ _id: null, f: { x: { y: 1, z: 2 } } }],
    },
    {
      id: "F09",
      pipeline: [
        { $match: { _id: { $in: [2, 7] } } },
        { $group: { _id: "$_id", k: { $first: "$k" }, d: { $first: { k: "$k" } } } },
        { $sort: { _id: 1 } },
      ],
      expect: [{ _id: 2, k: null, d: {} }, { _id: 7, k: null, d: { k: null } }],
      ordered: true,
    },
    {
      id: "F12",
      pipeline: [
        { $match: { _id: { $in: [1, 2, 8, 9] } } },
        { $sort: { _id: 1 } },
        {
          $group: {
            _id: "$_id",
            f: { $first: { a: "$sub.a", c: "$sub.c", whole: "$sub" } },
            top: { $first: "$sub.a" },
          },
        },
        { $sort: { _id: 1 } },
      ],
      expect: [
        { _id: 1, f: {}, top: null },
        { _id: 2, f: { a: 4, c: [1, 2], whole: { a: 4, c: [1, 2] } }, top: 4 },
        { _id: 8, f: { whole: 5 }, top: null },
        { _id: 9, f: { whole: null }, top: null },
      ],
      ordered: true,
    },
    // F11: narrowed by an index, the first inserted letter of each sequence.
    {
      id: "F11",
      collection: "letters",
      pipeline: [
        { $match: { processingGroup: "g" } },
        { $group: { _id: "$sequenceIdentifier", first: { $first: "$_id" }, index: { $first: "$index" } } },
      ],
      expect: [
        { _id: "s1", first: oid(3), index: 0 },
        { _id: "s2", first: oid(2), index: 0 },
        { _id: "s3", first: oid(4), index: 0 },
      ],
    },
  ]);

  // F10: updating the first inserted document leaves it first.
  for (const coll of ["c", "cPlain"]) {
    await db.collection<Doc>(coll).updateOne({ _id: 5 }, { $set: { touched: true, v: 100 } });
  }
  await runCases(db, [
    { id: "F10", pipeline: [{ $group: { _id: null, first: { $first: "$_id" } } }], expect: [{ _id: null, first: 5 }] },
  ]);
  // A document deleted and inserted again is inserted last.
  for (const coll of ["c", "cPlain"]) {
    await db.collection<Doc>(coll).deleteOne({ _id: 5 });
    await db.collection<Doc>(coll).insertOne({ _id: 5, k: "x" });
  }
  await runCases(db, [
    {
      id: "F10b",
      pipeline: [{ $group: { _id: "$k", first: { $first: "$_id" } } }],
      expect: [
        { _id: "x", first: 9 },
        { _id: "y", first: 3 },
        { _id: null, first: 7 },
      ],
    },
  ]);

  // F07. Departing from DocumentDB: arrays of expressions aren't supported.
  await fails(db, agg("c", [{ $group: { _id: null, f: { $first: ["$v", 1] } } }]), BAD_VALUE);
});

test("$sum (S01 to S16)", async (db) => {
  await seed(db);
  const sum = (ids: number[] | null, field: Doc) => [
    ...(ids ? [{ $match: { _id: { $in: ids } } }] : []),
    { $group: { _id: null, n: { $sum: field } } },
  ];
  await runCases(db, [
    { id: "S01", pipeline: sum(null, 1), expect: [{ _id: null, n: i32(7) }] },
    { id: "S02", pipeline: sum([5, 3], "$n"), expect: [{ _id: null, n: i32(3) }] },
    { id: "S03", pipeline: sum([2, 3], "$n"), expect: [{ _id: null, n: i64(2147483649) }] },
    { id: "S04", pipeline: sum([5, 9], "$n"), expect: [{ _id: null, n: dbl(2.5) }] },
    { id: "S05", pipeline: sum([5, 1], "$n"), expect: [{ _id: null, n: i64(11) }] },
    {
      id: "S06",
      pipeline: [{ $group: { _id: null, n: { $sum: "$n" }, none: { $sum: "$none" } } }],
      expect: [{ _id: null, n: dbl(1 + 2 + 1.5 + 10 + 2147483647), none: i32(0) }],
    },
    { id: "S07", pipeline: sum([7, 8], "$n"), expect: [{ _id: null, n: i32(0) }] },
    // S08, S14 to S16. Departing from DocumentDB, which gave int32 7: a
    // double literal adds as a double.
    {
      id: "S08",
      pipeline: [{ $group: { _id: null, d: { $sum: 1.5 }, s: { $sum: "abc" }, z: { $sum: null } } }],
      expect: [{ _id: null, d: dbl(10.5), s: i32(0), z: i32(0) }],
    },
    { id: "S11", pipeline: sum([-1], "$n"), expect: [] },
    {
      id: "S13",
      pipeline: [{ $group: { _id: null, two: { $sum: dbl(2) }, half: { $sum: 0.5 } } }],
      expect: [{ _id: null, two: dbl(14), half: dbl(3.5) }],
    },
    // Back in int32's range after overflowing, still an int64.
    {
      id: "S17",
      pipeline: [{ $match: { _id: { $in: [2, 3, 5] } } }, {
        $group: {
          _id: null,
          n: { $sum: "$n" },
        },
      }],
      expect: [{ _id: null, n: i64(2147483650) }],
    },
  ]);
  // S09: int64 overflow becomes a double.
  assertDocs(
    await aggregate(db, "big", sum([1, 2], "$x")),
    [{ _id: null, n: dbl(9223372036854775808) }],
    true,
    "S09",
  );
  // S10. Departing from DocumentDB: decimals are an error.
  await fails(db, agg("big", sum([2, 3], "$x")), BAD_VALUE);
  // S12. Departing from DocumentDB, which gave 0: arrays of expressions
  // aren't supported.
  await fails(db, agg("c", [{ $group: { _id: null, n: { $sum: ["$v", 1] } } }]), BAD_VALUE);
});

test("$replaceRoot (R01 to R10)", async (db) => {
  await seed(db);
  await runCases(db, [
    { id: "R01", pipeline: [{ $match: { _id: 5 } }, { $replaceRoot: { newRoot: "$sub" } }], expect: [{ a: 1, b: 2 }] },
    {
      id: "R05",
      pipeline: [{ $match: { _id: 5 } }, { $replaceRoot: { newRoot: { x: "$v", y: "$none" } } }],
      expect: [{ x: 1 }],
    },
    {
      id: "R09",
      pipeline: [{ $match: { _id: 5 } }, { $replaceRoot: { newRoot: "$sub" } }, { $project: { _id: 1 } }],
      expect: [{}],
    },
  ]);
  for (const id of [7, 9, 8]) { // R02 to R04: missing, null, a number
    await fails(db, agg("c", [{ $match: { _id: id } }, { $replaceRoot: { newRoot: "$sub" } }]), BAD_VALUE);
  }
  await fails(db, agg("c", [{ $replaceRoot: {} }]), BAD_VALUE); // R06
  await fails(db, agg("c", [{ $replaceRoot: { newRoot: "$sub", other: 1 } }]), BAD_VALUE); // R07
  await fails(db, agg("c", [{ $match: { _id: 5 } }, { $replaceWith: "$sub" }]), BAD_VALUE); // R08
  await fails(db, agg("c", [{ $replaceRoot: "$sub" }]), BAD_VALUE); // R10
});

test("$sort, $project, $skip and $limit (O, P, L)", async (db) => {
  await seed(db);
  const ids = (...ids: number[]) => ids.map((_id) => ({ _id }));
  await runCases(db, [
    // O01: missing and null first; ties in `_id` order.
    {
      id: "O01",
      pipeline: [{ $sort: { "sub.a": 1 } }, { $project: { _id: 1 } }],
      expect: ids(1, 7, 8, 9, 5, 3, 2),
      ordered: true,
    },
    {
      id: "O02",
      pipeline: [{ $group: { _id: "$k", n: { $sum: 1 } } }, { $sort: { n: -1, _id: 1 } }],
      expect: [{ _id: "x", n: i32(3) }, { _id: null, n: i32(2) }, { _id: "y", n: i32(2) }],
      ordered: true,
    },
    // A $sort in the tail keeps ties in their input order.
    {
      id: "O07",
      pipeline: [{ $sort: { _id: -1 } }, { $project: { k: 1 } }, { $sort: { k: 1 } }, { $project: { _id: 1 } }],
      expect: ids(7, 2, 9, 5, 1, 8, 3),
      ordered: true,
    },
    { id: "P01", pipeline: [{ $match: { _id: 5 } }, { $project: { _id: 1 } }], expect: ids(5) },
    { id: "P02", pipeline: [{ $match: { _id: 5 } }, { $project: { _id: 0, v: 1 } }], expect: [{ v: 1 }] },
    {
      id: "P03",
      pipeline: [{ $match: { _id: 5 } }, { $project: { sub: 0, arr: 0 } }],
      expect: [{ _id: 5, k: "x", v: 1, n: 1 }],
    },
    { id: "P07", pipeline: [{ $project: {} }], expect: cDocs() },
    {
      id: "P08",
      pipeline: [{ $match: { _id: 5 } }, { $project: { _id: 0 } }],
      expect: [{ k: "x", v: 1, n: 1, sub: { a: 1, b: 2 }, arr: [1, 2] }],
    },
    { id: "P09", pipeline: [{ $match: { _id: 5 } }, { $project: { v: true } }], expect: [{ _id: 5, v: 1 }] },
    // A $project before other stages.
    {
      id: "P11",
      pipeline: [{ $project: { k: 1 } }, { $group: { _id: "$k", n: { $sum: 1 } } }, { $sort: { _id: 1 } }],
      expect: [{ _id: null, n: i32(2) }, { _id: "x", n: i32(3) }, { _id: "y", n: i32(2) }],
      ordered: true,
    },
    {
      id: "L01",
      pipeline: [{ $sort: { _id: 1 } }, { $limit: 2 }],
      expect: cDocs().filter((d) => d._id <= 2),
      ordered: true,
    },
    {
      id: "L04",
      pipeline: [{ $sort: { _id: 1 } }, { $limit: dbl(2) }, { $project: { _id: 1 } }],
      expect: ids(1, 2),
      ordered: true,
    },
    {
      id: "L07",
      pipeline: [{ $sort: { _id: 1 } }, { $skip: 5 }, { $project: { _id: 1 } }],
      expect: ids(8, 9),
      ordered: true,
    },
    {
      id: "L08",
      pipeline: [{ $sort: { _id: 1 } }, { $skip: 0 }, { $limit: 1 }, { $project: { _id: 1 } }],
      expect: ids(1),
      ordered: true,
    },
    {
      id: "L10",
      pipeline: [{ $sort: { _id: 1 } }, { $skip: 1 }, { $limit: 3 }, { $skip: 1 }, { $project: { _id: 1 } }],
      expect: ids(3, 5),
      ordered: true,
    },
    {
      id: "L11",
      pipeline: [{ $sort: { _id: 1 } }, { $limit: i64(1) }, { $project: { _id: 1 } }],
      expect: ids(1),
      ordered: true,
    },
    // $limit and $skip after other stages.
    {
      id: "L12",
      pipeline: [{ $group: { _id: "$k" } }, { $sort: { _id: -1 } }, { $skip: 1 }, { $limit: 1 }],
      expect: [{ _id: "x" }],
      ordered: true,
    },
  ]);

  await fails(db, agg("c", [{ $sort: {} }]), BAD_VALUE); // O03
  await fails(db, agg("c", [{ $sort: { v: 0 } }]), BAD_VALUE); // O04
  await fails(db, agg("c", [{ $sort: { v: "asc" } }]), BAD_VALUE); // O05
  await fails(db, agg("c", [{ $sort: 1 }]), BAD_VALUE); // O06
  await fails(db, agg("c", [{ $project: { v: 1, k: 0 } }]), BAD_VALUE); // P04
  // P05, P06. Departing from DocumentDB: find's projection, without dotted
  // paths or computed fields.
  await fails(db, agg("c", [{ $match: { _id: 5 } }, { $project: { "sub.a": 1 } }]), BAD_VALUE);
  await fails(db, agg("c", [{ $match: { _id: 5 } }, { $project: { x: "$v" } }]), BAD_VALUE);
  await fails(db, agg("c", [{ $project: 1 }]), BAD_VALUE); // P10
  for (const limit of [0, -1, 2.5, "2"]) { // L02, L03, L05, L06
    await fails(db, agg("c", [{ $limit: limit }]), BAD_VALUE);
  }
  await fails(db, agg("c", [{ $skip: -1 }]), BAD_VALUE); // L09
});

test("Axon's pipelines (X01 to X04)", async (db) => {
  await seed(db);
  const firstNotLocked = (limitSeconds: number, limitNanos: number) => [
    { $match: { processingGroup: "g" } },
    {
      $group: {
        _id: "$sequenceIdentifier",
        index: { $first: { lastTouched: "$lastTouched", processingStarted: "$processingStarted", _id: "$_id" } },
      },
    },
    { $replaceRoot: { newRoot: "$index" } },
    {
      $match: {
        $or: [
          { "processingStarted.seconds": { $exists: false } },
          { "processingStarted.seconds": { $lt: limitSeconds } },
          {
            $and: [{ "processingStarted.seconds": limitSeconds }, {
              "processingStarted.nanoseconds": { $lt: limitNanos },
            }],
          },
        ],
      },
    },
    { $sort: { "lastTouched.seconds": 1, "lastTouched.nanoseconds": 1 } },
    { $project: { _id: 1 } },
  ];
  await runCases(db, [
    {
      id: "X01",
      collection: "letters",
      pipeline: firstNotLocked(50, 0),
      expect: [{ _id: oid(4) }, { _id: oid(3) }],
      ordered: true,
    },
    {
      id: "X02",
      collection: "letters",
      pipeline: firstNotLocked(200, 0),
      expect: [{ _id: oid(4) }, { _id: oid(2) }, { _id: oid(3) }],
      ordered: true,
    },
    {
      id: "X03",
      collection: "letters",
      pipeline: [...firstNotLocked(50, 0).slice(0, 3), { $sort: { _id: 1 } }],
      expect: [
        {
          lastTouched: { seconds: 20, nanoseconds: 5 },
          processingStarted: { seconds: 100, nanoseconds: 0 },
          _id: oid(2),
        },
        { lastTouched: { seconds: 30, nanoseconds: 0 }, processingStarted: null, _id: oid(3) },
        { lastTouched: { seconds: 20, nanoseconds: 1 }, _id: oid(4) },
      ],
      ordered: true,
    },
    {
      id: "X04",
      collection: "letters",
      pipeline: [
        { $match: { $and: [{ processingGroup: "g" }, { sequenceIdentifier: "s1" }] } },
        { $group: { _id: 1, n: { $sum: 1 } } },
      ],
      expect: [{ _id: i32(1), n: i32(2) }],
    },
  ]);
  // X05 to X07: explain of aggregate and distinct isn't supported.
  await fails(db, { explain: agg("letters", firstNotLocked(50, 0)) }, BAD_VALUE);
  await fails(db, { explain: { distinct: "letters", key: "sequenceIdentifier" } }, BAD_VALUE);
});

test("distinct (D01 to D16)", async (db) => {
  await seed(db);
  const values = async (body: Doc) => (await command(db, { distinct: "d", ...body })).values;
  const check = async (id: string, body: Doc, expected: Doc[]) =>
    assertEquals((await values(body)).map(canon), expected.map(canon), id);

  await check("D01", { key: "a", query: { _id: { $lte: 3 } } }, ["x", "y"]);
  // Elements one level deep, [] nothing, numbers by value with the first
  // seen kept, sorted by type then value.
  await check("D02", { key: "t" }, [null, i32(1), i32(2), i32(4), [i32(3)]]);
  await check("D03", { key: "a" }, [null, i32(1), "x", "y"]);
  await check("D04", { key: "o" }, [null, { p: i32(1), q: i32(2) }, { q: i32(2), p: i32(1) }]);
  // D05: the path descends into the array.
  await check("D05", { key: "s.u.w" }, [i32(1), i32(2), i32(3)]);
  await check("D06", { key: "a", query: null }, [null, i32(1), "x", "y"]);
  await check("D07", { distinct: "nothing", key: "a" }, []);
  await check("D12", { key: "_id" }, [1, 2, 3, 4, 5, 6].map(i32));
  // D13. Departing from DocumentDB: unknown fields are ignored.
  await check("D13", { key: "a", bogus: 1 }, [null, i32(1), "x", "y"]);
  // D14, through each index and none.
  for (
    const [collection, hint] of [
      ["letters", undefined],
      ["letters", "processingGroupIdentifierIndex"],
      ["letters", { $natural: 1 }],
      ["lettersPlain", undefined],
    ]
  ) {
    await check(
      "D14",
      { distinct: collection, key: "sequenceIdentifier", query: { processingGroup: "g" }, ...(hint && { hint }) },
      ["s1", "s2", "s3"],
    );
  }

  await fails(db, { distinct: "d" }, BAD_VALUE); // D08
  await fails(db, { distinct: "d", key: 1 }, TYPE_MISMATCH); // D09
  await fails(db, { distinct: "d", key: "" }, BAD_VALUE); // D10
  await fails(db, { distinct: "d", key: "a", query: 1 }, TYPE_MISMATCH); // D11
  await fails(db, { distinct: "letters", key: "sequenceIdentifier", hint: "nope" }, BAD_VALUE); // D15
  // D16. Departing from DocumentDB, which gave []: a key must be a valid path.
  await fails(db, { distinct: "d", key: "$a" }, BAD_VALUE);
  await fails(db, { distinct: "d", key: "a", collation: { locale: "en" } }, BAD_VALUE);
  // Decimals can't be compared with the other numbers.
  await fails(db, { distinct: "big", key: "x" }, BAD_VALUE);
});

test("distinct: a reply over 16 MiB fails (D17)", async (db) => {
  // Departing from DocumentDB, which sent a 17 MB reply.
  const wide = db.collection<Doc>("wide");
  for (let i = 0; i < 17000; i += 1000) {
    const docs = [];
    for (let j = i; j < i + 1000; j++) docs.push({ _id: j, s: String(j).padStart(1024, "x") });
    await wide.insertMany(docs);
  }
  await fails(db, { distinct: "wide", key: "s" }, BAD_VALUE);
  // Under the limit, every value.
  const reply = await command(db, { distinct: "wide", key: "s", query: { _id: { $lt: 15000 } } });
  assertEquals(reply.values.length, 15000);
});

test("the Node driver's helpers (N01 to N05)", async (db) => {
  await seed(db);
  const c = db.collection<Doc>("c");
  assertEquals(await c.countDocuments({ k: "x" }), 3); // N01
  assertEquals(await c.countDocuments({}, { skip: 1, limit: 3 }), 3); // N02
  assertEquals(await c.countDocuments({}, { skip: 5, limit: 3 }), 2);
  assertEquals(await c.countDocuments({ k: "none" }), 0); // N03
  assertEquals(await db.collection<Doc>("nothing").countDocuments({}), 0);
  assertEquals(await c.distinct("k"), [null, "x", "y"]); // N04
  assertEquals(await c.distinct("k", { v: { $gt: 1 } }), [null, "x", "y"]);
  assertEquals(await c.distinct("k", { v: { $gt: 6 } }), ["y"]);
  // N05: a cursor paged by the driver, three at a time.
  const grouped = await c.aggregate([{ $group: { _id: "$v" } }, { $sort: { _id: 1 } }], { batchSize: 3 }).toArray();
  assertEquals(grouped.map((d) => d._id), [1, 2, 3, 4, 5, 6, 7]);
  const found = await c.aggregate([{ $match: { v: { $gte: 2 } } }, { $sort: { v: 1 } }], { batchSize: 2 }).toArray();
  assertEquals(found.map((d) => d.v), [2, 3, 4, 5, 6, 7]);
  // A cursor closed before it is used up.
  const cursor = c.aggregate([{ $group: { _id: "$v" } }], { batchSize: 2 });
  assertNotEquals(await cursor.next(), null);
  await cursor.close();
});
