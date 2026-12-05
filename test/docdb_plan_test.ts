// docdb query planning: `find` over indexes, `hint` and `explain`, through
// the official MongoDB driver, against the docdb daemon run-tests.sh starts on
// :27017 (query planning RFC, "Testing").
//
// Each test uses a database of its own, so tests don't see each other's data.
import { Db, MongoClient, MongoServerError } from "mongodb";
import { assert, assertEquals, assertRejects } from "@std/assert";

const URI = "mongodb://localhost:27017/?directConnection=true&serverSelectionTimeoutMS=5000";

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

// deno-lint-ignore no-explicit-any
type Doc = any;

let dbCounter = 0;

function test(name: string, fn: (db: Db) => Promise<void>) {
  Deno.test({
    name: `docdb plan: ${name}`,
    ...opts,
    fn: async () => {
      const client = new MongoClient(URI);
      try {
        await client.connect();
        const db = `pl${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
        await fn(client.db(db));
      } finally {
        await client.close();
      }
    },
  });
}

/** 60 documents: `a` in 0..9, `b` in 0..2, `tags` an array for some. */
function documents(): Doc[] {
  const docs = [];
  for (let i = 0; i < 60; i++) {
    const doc: Doc = { _id: i, a: (i * 7) % 10, b: i % 3 };
    if (i % 4 === 0) doc.tags = [i % 5, (i + 2) % 5];
    if (i % 9 === 0) delete doc.a;
    if (i % 11 === 0) doc.a = null;
    docs.push(doc);
  }
  return docs;
}

/** `c` with indexes on `a`, `tags` and `{a: 1, b: -1}`, and `plain`, an
 * unindexed copy. */
async function seed(db: Db) {
  const c = db.collection<Doc>("c");
  await c.createIndex({ a: 1 });
  await c.createIndex({ tags: 1 });
  await c.createIndex({ a: 1, b: -1 });
  await c.insertMany(documents());
  await db.collection<Doc>("plain").insertMany(documents());
}

async function command(db: Db, body: Doc): Promise<Doc> {
  return await db.command(body);
}

/** The ids a `find` returns, paging in small batches. */
async function ids(db: Db, collection: string, query: Doc): Promise<unknown[]> {
  const cursor = db.collection<Doc>(collection).find(query.filter ?? {}, {
    sort: query.sort,
    skip: query.skip,
    limit: query.limit,
    hint: query.hint,
    batchSize: 4,
  });
  return (await cursor.toArray()).map((d) => d._id);
}

const byNumber = (a: unknown, b: unknown) => (a as number) - (b as number);

test("results agree with and without a hint, and without indexes", async (db) => {
  await seed(db);
  const queries: Doc[] = [
    { filter: { a: 5 } },
    { filter: { a: { $gte: 3, $lt: 6 } } },
    { filter: { a: { $in: [1, 4, null] } } },
    { filter: { a: { $exists: false } } },
    { filter: { a: null } },
    { filter: { tags: 2 } },
    { filter: { tags: { $gt: 1, $lt: 3 } } },
    { filter: { tags: [] } },
    { filter: { a: 3, b: { $lte: 1 } } },
    { filter: { a: { $gt: 2 }, b: 1 }, sort: { a: 1 } },
    { filter: { a: { $gte: 1 } }, sort: { a: 1, b: -1 }, limit: 7 },
    { filter: { a: { $gte: 1 } }, sort: { a: 1, b: -1 }, skip: 3, limit: 5 },
    { filter: { b: 2 }, sort: { a: -1 } },
    { filter: { a: 4 }, sort: { b: -1 } },
    { filter: { tags: { $gte: 0 } }, sort: { tags: 1 } },
    { filter: { $or: [{ a: 1 }, { b: 2 }] } },
    { filter: { $or: [{ a: 5 }, { tags: 4 }] } },
    { filter: { $or: [{ a: { $gte: 8 } }, { tags: 2 }, { _id: 3 }] } },
    { filter: { b: 1, $or: [{ a: 2 }, { tags: { $lt: 2 } }] }, sort: { a: -1, _id: 1 } },
    { filter: { $or: [{ a: { $lte: 3 } }, { tags: 3 }] }, sort: { b: 1, _id: -1 }, skip: 2, limit: 9 },
  ];
  const hints = [undefined, "a_1", "tags_1", "a_1_b_-1", "_id_", { $natural: 1 }, { a: 1 }];
  for (const query of queries) {
    const expected = await ids(db, "plain", query);
    const whole = { filter: query.filter, sort: query.sort };
    const expectedWhole = query.sort && tieGroups(await found(db, "plain", whole), query.sort);
    for (const hint of hints) {
      const got = await ids(db, "c", { ...query, hint });
      const what = `${JSON.stringify(query)} hint ${JSON.stringify(hint)}`;
      if (query.sort) {
        // An index read backward returns documents that tie on the sort in
        // descending id order: compare every match by tie group, and check
        // that skip and limit took that order's slice.
        const gotWhole = await found(db, "c", { ...whole, hint });
        assertEquals(tieGroups(gotWhole, query.sort), expectedWhole, what);
        const skip = query.skip ?? 0;
        const slice = gotWhole.slice(skip, skip + (query.limit ?? gotWhole.length)).map((d) => d._id);
        assertEquals(got, slice, what);
      } else {
        assertEquals(got.sort(byNumber), [...expected].sort(byNumber), what);
      }
    }
  }
});

test("a hint that names no index fails", async (db) => {
  await seed(db);
  // Sent as commands: the driver leaves out an empty hint.
  for (const hint of ["nope", { b: 1 }, { a: -1 }, {}, "", { $natural: 1, a: 1 }]) {
    const err = await assertRejects(
      () => command(db, { find: "c", filter: { a: 5 }, hint }),
      MongoServerError,
      undefined,
      JSON.stringify(hint),
    );
    assertEquals(err.code, 2);
    assertEquals(
      err.message,
      "index specified by index hint is not found: hint provided does not correspond to an existing index",
    );
  }
});

test("a hint of the wrong type fails", async (db) => {
  await seed(db);
  for (const [hint, type] of [[1, "int"], [true, "bool"], [[1], "array"], [null, "null"]]) {
    const err = await assertRejects(
      () => command(db, { find: "c", filter: {}, hint }),
      MongoServerError,
    );
    assertEquals(err.code, 14);
    assertEquals(
      err.message,
      `The BSON field 'hint' has an incorrect type '${type}'; it should be of type 'string'.`,
    );
  }
});

test("a hint on a missing collection", async (db) => {
  const reply = await command(db, { find: "missing", filter: {}, hint: "nope" });
  assertEquals(reply.cursor.firstBatch, []);
  const err = await assertRejects(
    () => command(db, { find: "missing", filter: {}, hint: 1 }),
    MongoServerError,
  );
  assertEquals(err.code, 14);
});

/** The `winningPlan` of a `find`, as `explain` gives it. */
async function plan(db: Db, find: Doc): Promise<Doc> {
  const reply = await command(db, { explain: { find: "c", ...find } });
  assertEquals(reply.explainVersion, 2);
  assertEquals(reply.queryPlanner.namespace, `${db.databaseName}.c`);
  assertEquals(reply.executionStats, undefined);
  return reply.queryPlanner.winningPlan;
}

test("explain names the access path", async (db) => {
  await seed(db);
  assertEquals(await plan(db, { filter: { b: 1 } }), { stage: "COLLSCAN" });
  assertEquals(await plan(db, { filter: { a: 5 }, hint: { $natural: 1 } }), { stage: "COLLSCAN" });
  assertEquals(await plan(db, { filter: { _id: 7 } }), {
    stage: "FETCH",
    inputStage: {
      stage: "IXSCAN",
      indexName: "_id_",
      direction: "Forward",
      indexUsage: { isMultiKey: false, bounds: ["_id: [7, 7]"] },
    },
  });
  assertEquals((await plan(db, { filter: { b: 1 }, hint: "_id_" })).inputStage.indexName, "_id_");
  assertEquals(await plan(db, { filter: { a: 5 } }), {
    stage: "FETCH",
    inputStage: {
      stage: "IXSCAN",
      indexName: "a_1",
      direction: "Forward",
      indexUsage: { isMultiKey: false, bounds: ["a: [5, 5]"] },
    },
  });
  const tags = await plan(db, { filter: { tags: 2 } });
  assertEquals(tags.inputStage.indexName, "tags_1");
  assertEquals(tags.inputStage.indexUsage.isMultiKey, true);
  // The longer equality prefix wins.
  const compound = await plan(db, { filter: { a: 5, b: 1 } });
  assertEquals(compound.inputStage.indexName, "a_1_b_-1");
  assertEquals(compound.inputStage.indexUsage.bounds, ["a: [5, 5]; b (descending): [1, 1]"]);
});

test("explain shows sorts and limits", async (db) => {
  await seed(db);
  // An index that provides the sort: no SORT stage.
  assertEquals(await plan(db, { filter: { a: { $gt: 2 } }, sort: { a: 1 } }), {
    stage: "FETCH",
    inputStage: {
      stage: "IXSCAN",
      indexName: "a_1",
      direction: "Forward",
      indexUsage: { isMultiKey: false, bounds: ["a: (2, end of numbers]"] },
    },
  });
  const sorted = await plan(db, { filter: { a: 5 }, sort: { tags: 1 }, skip: 1, limit: 2 });
  assertEquals(sorted.stage, "LIMIT");
  assertEquals(sorted.inputStage.stage, "SORT");
  assertEquals(sorted.inputStage.sortKey, [{ tags: 1 }]);
  assertEquals(sorted.inputStage.inputStage.stage, "FETCH");
  // A sort the reverse of an index's order: the index is read backward.
  assertEquals(await plan(db, { filter: { a: { $gt: 2 } }, sort: { a: -1 } }), {
    stage: "FETCH",
    inputStage: {
      stage: "IXSCAN",
      indexName: "a_1",
      direction: "Backward",
      indexUsage: { isMultiKey: false, bounds: ["a: (2, end of numbers]"] },
    },
  });
  const reversed = await plan(db, { filter: { a: 5 }, sort: { b: 1 }, limit: 2 });
  assertEquals(reversed.stage, "LIMIT");
  assertEquals(reversed.inputStage.inputStage.indexName, "a_1_b_-1");
  assertEquals(reversed.inputStage.inputStage.direction, "Backward");
  // Mixed directions are neither order.
  assertEquals((await plan(db, { filter: { a: 5 }, sort: { a: 1, b: 1 } })).stage, "SORT");
});

/** The documents a `find` returns, paging in small batches. */
async function found(db: Db, collection: string, query: Doc): Promise<Doc[]> {
  return await db.collection<Doc>(collection).find(query.filter ?? {}, {
    sort: query.sort,
    skip: query.skip,
    limit: query.limit,
    hint: query.hint,
    batchSize: 4,
  }).toArray();
}

/** The ids of sorted documents in groups that tie on `sort`, each group's
 * ids ascending. The seed's values are numbers, null, missing or arrays of
 * numbers: an array sorts by its smallest element ascending and its largest
 * descending, and missing sorts as null. */
function tieGroups(docs: Doc[], sort: Doc): unknown[][] {
  const key = (d: Doc) =>
    JSON.stringify(
      Object.entries(sort).map(([path, dir]) => {
        const v = d[path];
        if (Array.isArray(v)) return v.length ? (dir === 1 ? Math.min(...v) : Math.max(...v)) : "[]";
        return v ?? null;
      }),
    );
  const groups: { key: string; ids: number[] }[] = [];
  for (const d of docs) {
    const k = key(d);
    if (groups.length && groups[groups.length - 1].key === k) groups[groups.length - 1].ids.push(d._id);
    else groups.push({ key: k, ids: [d._id] });
  }
  return groups.map((g) => g.ids.sort((x, y) => x - y));
}

test("a reversed sort read backward returns what a scan of the records returns", async (db) => {
  await seed(db);
  const queries: Doc[] = [
    { filter: { a: { $gt: 2 } }, sort: { a: -1 } },
    { filter: { a: { $gte: 1, $lte: 7 } }, sort: { a: -1 }, skip: 3, limit: 9 },
    { filter: { a: 5 }, sort: { b: 1 } },
    { filter: {}, sort: { a: -1, b: 1 } },
    { filter: {}, sort: { tags: -1 } },
  ];
  for (const query of queries) {
    const about = JSON.stringify(query);
    const backward = await plan(db, { filter: query.filter, sort: query.sort });
    assertEquals(JSON.stringify(backward).includes('"direction":"Backward"'), true, about);
    const whole = await found(db, "c", { filter: query.filter, sort: query.sort });
    const scanned = await found(db, "plain", { filter: query.filter, sort: query.sort });
    // Documents that tie on the sort come in descending id order when the
    // index is read backward, and ascending from a sort in memory.
    assertEquals(tieGroups(whole, query.sort), tieGroups(scanned, query.sort), about);
    const skip = query.skip ?? 0;
    const page = await found(db, "c", query);
    assertEquals(
      page.map((d) => d._id),
      whole.slice(skip, skip + (query.limit ?? whole.length)).map((d) => d._id),
      about,
    );
  }
});

test("explain executionStats counts what the read examined", async (db) => {
  await seed(db);
  const matching = documents().filter((d) => d.a === 5).length;
  for (const verbosity of ["executionStats", "allPlansExecution"]) {
    const reply = await command(db, { explain: { find: "c", filter: { a: 5 } }, verbosity });
    const stats = reply.executionStats;
    assertEquals(stats.nReturned, matching, verbosity);
    assertEquals(stats.totalKeysExamined, matching);
    assertEquals(stats.totalDocsExamined, matching);
    assertEquals(stats.executionStages.stage, "FETCH");
    assertEquals(stats.executionStages.nReturned, matching);
    assertEquals(stats.executionStages.inputStage.totalKeysExamined, matching);
    assert(typeof stats.executionTimeMillis === "number");
  }
  // A sort the index provides stops at the limit.
  const limited = await command(db, {
    explain: { find: "c", filter: { a: { $gte: 0 } }, sort: { a: 1 }, limit: 3 },
    verbosity: "executionStats",
  });
  assertEquals(limited.executionStats.nReturned, 3);
  assertEquals(limited.executionStats.totalDocsExamined, 3);
  assertEquals(limited.executionStats.executionStages.stage, "LIMIT");
  // A scan of the records examines every document and no keys.
  const scan = await command(db, {
    explain: { find: "c", filter: { b: 1 } },
    verbosity: "executionStats",
  });
  assertEquals(scan.executionStats.totalDocsExamined, 60);
  assertEquals(scan.executionStats.totalKeysExamined, 0);
  assertEquals(scan.executionStats.nReturned, 20);
});

test("explain verbosity and what can be explained", async (db) => {
  await seed(db);
  const unknown = await command(db, { explain: { find: "c", filter: {} }, verbosity: "loud" });
  assertEquals(unknown.queryPlanner.winningPlan, { stage: "COLLSCAN" });
  assertEquals(unknown.executionStats, undefined);
  for (
    const explained of [
      { update: "c", updates: [{ q: { a: 1 }, u: { $set: { b: 1 } } }] },
      { delete: "c", deletes: [{ q: { a: 1 }, limit: 0 }] },
      { findAndModify: "c", query: { a: 1 }, remove: true },
    ]
  ) {
    const err = await assertRejects(
      () => command(db, { explain: explained }),
      MongoServerError,
    );
    assertEquals(err.code, 2);
    assertEquals(err.message, "Unrecognized explain command.");
  }
  // Nothing was changed or removed.
  assertEquals(
    await db.collection<Doc>("c").find({ a: 1 }).toArray(),
    documents().filter((d) => d.a === 1),
  );
});

test("the driver's explain", async (db) => {
  await seed(db);
  const reply = await db.collection<Doc>("c").find({ a: 5 }).explain("executionStats");
  assertEquals(reply.queryPlanner.winningPlan.inputStage.indexName, "a_1");
  assert(reply.executionStats.nReturned > 0);
});

// ---- hint on update, delete and findAndModify ----

const NOT_FOUND = "index specified by index hint is not found: hint provided does not correspond to an existing index";

test("write hints force the access path, not the result", async (db) => {
  await seed(db);
  const c = db.collection<Doc>("c");
  const fives = documents().filter((d) => d.a === 5).map((d) => d._id);
  const hints = [undefined, "a_1", "a_1_b_-1", "_id_", { $natural: 1 }, { a: 1 }];
  for (const [k, hint] of hints.entries()) {
    const updated = await c.updateMany({ a: 5 }, { $set: { k } }, { hint });
    assertEquals(updated.matchedCount, fives.length, JSON.stringify(hint));
    assertEquals(updated.modifiedCount, fives.length);
    // As a command: the driver's findOneAndUpdate takes only a key as a hint.
    const one = (await command(db, {
      findAndModify: "c",
      query: { a: 5 },
      update: { $set: { one: k } },
      sort: { b: -1, _id: 1 },
      new: true,
      ...(hint === undefined ? {} : { hint }),
    })).value;
    const expected = documents().filter((d) => d.a === 5).sort((x, y) => y.b - x.b || x._id - y._id)[0];
    assertEquals(one._id, expected._id, JSON.stringify(hint));
    assertEquals(one.one, k);
  }
  assertEquals((await c.find({ k: hints.length - 1 }).toArray()).map((d) => d._id).sort(byNumber), fives);

  const deleted = await c.deleteMany({ a: { $gte: 8 }, b: 2 }, { hint: "a_1_b_-1" });
  const gone = (d: Doc) => d.a >= 8 && d.b === 2;
  assertEquals(deleted.deletedCount, documents().filter(gone).length);
  const left = (await c.find({}).toArray()).map((d) => d._id).sort(byNumber);
  assertEquals(left, documents().filter((d) => !gone(d)).map((d) => d._id));
});

test("a bad hint fails the write statement", async (db) => {
  await seed(db);
  const before = await db.collection<Doc>("c").find({}).toArray();
  for (
    const [hint, code, message] of [
      ["nope", 2, NOT_FOUND],
      [{ a: -1 }, 2, NOT_FOUND],
      [5, 14, "The BSON field 'hint' has an incorrect type 'int'; it should be of type 'string'."],
    ] as const
  ) {
    const update = await command(db, {
      update: "c",
      updates: [{ q: { a: 5 }, u: { $set: { x: 1 } }, multi: true, hint }],
    });
    assertEquals(update.n, 0);
    assertEquals(update.writeErrors.length, 1);
    assertEquals(update.writeErrors[0].index, 0);
    assertEquals(update.writeErrors[0].code, code, JSON.stringify(hint));
    assertEquals(update.writeErrors[0].errmsg, message);

    // Upserting doesn't get round it.
    const upsert = await command(db, {
      update: "c",
      updates: [{ q: { _id: 1000 }, u: { x: 1 }, upsert: true, hint }],
    });
    assertEquals(upsert.writeErrors[0].code, code);

    const del = await command(db, { delete: "c", deletes: [{ q: { a: 5 }, limit: 0, hint }] });
    assertEquals(del.n, 0);
    assertEquals(del.writeErrors[0].code, code);
    assertEquals(del.writeErrors[0].errmsg, message);

    const err = await assertRejects(
      () => command(db, { findAndModify: "c", query: { a: 5 }, remove: true, hint }),
      MongoServerError,
    );
    assertEquals(err.code, code);
    assertEquals(err.message, message);
  }
  assertEquals(await db.collection<Doc>("c").find({}).toArray(), before);
});

test("a bad hint stops an ordered write, not an unordered one", async (db) => {
  await seed(db);
  const statements = [
    { q: { a: 5 }, u: { $set: { x: 1 } }, multi: true, hint: "nope" },
    { q: { a: 6 }, u: { $set: { x: 2 } }, multi: true, hint: "a_1" },
  ];
  const ordered = await command(db, { update: "c", updates: statements });
  assertEquals(ordered.n, 0);
  assertEquals(ordered.writeErrors.map((e: Doc) => e.index), [0]);
  const unordered = await command(db, { update: "c", updates: statements, ordered: false });
  assertEquals(unordered.n, documents().filter((d) => d.a === 6).length);
  assertEquals(unordered.writeErrors.map((e: Doc) => e.index), [0]);
});

test("a write hint on a missing collection", async (db) => {
  const upserted = await command(db, {
    update: "missing",
    updates: [{ q: { _id: 1 }, u: { v: 1 }, upsert: true, hint: "nope" }],
  });
  assertEquals(upserted.n, 1);
  assertEquals(upserted.upserted, [{ index: 0, _id: 1 }]);
  const deleted = await command(db, {
    delete: "missing2",
    deletes: [{ q: {}, limit: 0, hint: "nope" }],
  });
  assertEquals(deleted.n, 0);
  assertEquals(deleted.writeErrors, undefined);
  const modified = await command(db, {
    findAndModify: "missing3",
    query: { _id: 1 },
    update: { v: 1 },
    upsert: true,
    hint: { a: 1 },
  });
  assertEquals(modified.lastErrorObject, { n: 1, updatedExisting: false, upserted: 1 });
  // The type is still checked.
  const typed = await command(db, { delete: "missing4", deletes: [{ q: {}, limit: 0, hint: 5 }] });
  assertEquals(typed.writeErrors[0].code, 14);
});

// ---- $or as a union of index scans ----

test("explain shows an $or as a union", async (db) => {
  await seed(db);
  assertEquals(await plan(db, { filter: { $or: [{ a: 5 }, { tags: 4 }] } }), {
    stage: "FETCH",
    inputStage: {
      stage: "OR",
      inputStages: [
        {
          stage: "IXSCAN",
          indexName: "a_1",
          direction: "Forward",
          indexUsage: { isMultiKey: false, bounds: ["a: [5, 5]"] },
        },
        {
          stage: "IXSCAN",
          indexName: "tags_1",
          direction: "Forward",
          indexUsage: { isMultiKey: true, bounds: ["tags: [4, 4]"] },
        },
      ],
    },
  });
  const withId = await plan(db, { filter: { $or: [{ _id: 3 }, { a: 5 }] } });
  assertEquals(withId.inputStage.inputStages.map((s: Doc) => s.indexName), ["_id_", "a_1"]);
  // A branch with no index: no union.
  assertEquals(await plan(db, { filter: { $or: [{ a: 5 }, { b: 1 }] } }), { stage: "COLLSCAN" });
  // A hint forces one index.
  assertEquals(
    (await plan(db, { filter: { $or: [{ a: 5 }, { tags: 4 }] }, hint: "a_1" })).inputStage.stage,
    "IXSCAN",
  );
  // A union is sorted in memory.
  const sorted = await plan(db, { filter: { $or: [{ a: 5 }, { tags: 4 }] }, sort: { a: 1 } });
  assertEquals(sorted.stage, "SORT");
  assertEquals(sorted.inputStage.inputStage.stage, "OR");
});

test("a union returns each document once, and counts per branch", async (db) => {
  await seed(db);
  const docs = documents();
  const inA = docs.filter((d) => d.a === 0);
  const inTags = docs.filter((d) => d.tags?.includes(2));
  const both = docs.filter((d) => d.a === 0 || d.tags?.includes(2));
  assert(inA.some((d) => inTags.includes(d)), "some documents match both branches");
  const reply = await command(db, {
    explain: { find: "c", filter: { $or: [{ a: 0 }, { tags: 2 }] } },
    verbosity: "executionStats",
  });
  const stats = reply.executionStats;
  assertEquals(stats.nReturned, both.length);
  const or = stats.executionStages.inputStage;
  assertEquals(or.stage, "OR");
  assertEquals(or.nReturned, both.length);
  assertEquals(or.inputStages.map((s: Doc) => s.nReturned), [inA.length, inTags.length]);
  assertEquals(
    or.inputStages.map((s: Doc) => s.totalKeysExamined),
    [inA.length, inTags.length],
  );
  assertEquals(stats.totalKeysExamined, inA.length + inTags.length);
  const found = await db.collection<Doc>("c").find({ $or: [{ a: 0 }, { tags: 2 }] }, { batchSize: 2 })
    .toArray();
  assertEquals(found.map((d) => d._id).sort(byNumber), both.map((d) => d._id));
});

test("writes use a union too", async (db) => {
  await seed(db);
  const c = db.collection<Doc>("c");
  const filter = { $or: [{ a: 5 }, { tags: 4 }] };
  const matching = documents().filter((d) => d.a === 5 || d.tags?.includes(4));
  const updated = await c.updateMany(filter, { $set: { hit: true } });
  assertEquals(updated.matchedCount, matching.length);
  assertEquals(updated.modifiedCount, matching.length);
  const deleted = await c.deleteMany(filter);
  assertEquals(deleted.deletedCount, matching.length);
  assertEquals(await c.find({ hit: true }).toArray(), []);
});
