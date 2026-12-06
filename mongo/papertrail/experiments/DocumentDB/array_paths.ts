// Experiment: what a dotted path does when it meets an array, everywhere a
// path is resolved: filters (equality, ranges, `$exists`, negations, null and
// missing, `$in`), numeric path segments (`a.0.b`), nested arrays, conditions
// on two paths through the same array, `sort`, index extraction (multikey,
// unique, compound), `$set` and `$unset`, projection, `distinct`, and
// aggregation expressions (`$group`, `$first`, `$sum`, `$replaceRoot`).
//
// Sends raw commands and records each reply, or each error's code, codeName and
// message, as canonical Extended JSON. See README.md for how to run DocumentDB
// and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     array_paths.ts results/<run>/array_paths.json

import { BSON, MongoClient, MongoServerError } from "mongodb";

const { EJSON } = BSON;

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "array_paths.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
await client.connect();
const db = client.db("array_paths_exp");
await db.dropDatabase();
const results: Record<string, unknown>[] = [];

// deno-lint-ignore no-explicit-any
type Doc = any;

async function run(id: string, about: string, command: Doc): Promise<Doc> {
  let reply: unknown;
  try {
    reply = await db.command(command, { promoteValues: false, promoteLongs: false });
  } catch (e) {
    const err = e as MongoServerError;
    reply = { error: { code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
  results.push({ id, about, command, reply });
  console.log(`${id}: ${summarise(reply)}`);
  return reply;
}

function summarise(reply: Doc): string {
  if (reply?.error) return `ERROR ${reply.error.code} ${reply.error.codeName}: ${reply.error.errmsg}`;
  if (reply?.cursor) {
    const batch = reply.cursor.firstBatch ?? reply.cursor.nextBatch;
    const ids = batch.every((d: Doc) => d && "_id" in d && typeof d._id !== "object");
    return ids && batch.length && Object.keys(batch[0]).length === 1
      ? `ids=${JSON.stringify(batch.map((d: Doc) => Number(d._id)))}`
      : EJSON.stringify(batch, { relaxed: true });
  }
  if (reply?.values) return `values=${EJSON.stringify(reply.values, { relaxed: true })}`;
  return EJSON.stringify(reply, { relaxed: true }).slice(0, 400);
}

// ---- data ----
// `p`: one document per shape a path `a.b` can meet. No indexes.
const docs: Doc[] = [
  { _id: 1, a: [{ b: 1 }, { b: 2 }] }, // array of documents
  { _id: 2, a: { b: 1 } }, // embedded document
  { _id: 3, a: [{ b: [1, 3] }, { b: 5 }] }, // an array at the end, inside an array
  { _id: 4, a: [1, 2] }, // array of scalars: no `b`
  { _id: 5, a: [{ c: 1 }] }, // an element without `b`
  { _id: 6, a: [{ b: null }] }, // an element with `b: null`
  { _id: 7, a: [] }, // empty array
  { _id: 8, a: [[{ b: 7 }]] }, // array of arrays
  { _id: 9, a: { b: [4, 6] } }, // an array at the end, no array on the way
  { _id: 10, a: [{ b: { c: 1 } }, { b: { c: 2 } }] }, // a.b.c through the array
  { _id: 11 }, // no `a`
  { _id: 12, a: null }, // `a` null
  { _id: 13, a: [{ b: 1 }, { b: 1 }] }, // the same value twice
  { _id: 14, a: [{ b: "x" }, { b: 2 }] }, // mixed types
  { _id: 15, a: { "0": { b: 9 } } }, // a field named "0"
  { _id: 16, a: [{ b: 1, c: 2 }, { b: 2, c: 1 }] }, // for correlation across elements
  { _id: 17, a: [{ b: 1 }, 5, null] }, // documents and scalars mixed
  { _id: 18, a: 5 }, // a scalar where the path wants a document
  { _id: 19, a: [{ b: [[8]] }] }, // an array of arrays at the end, inside an array
];
await db.collection<Doc>("p").insertMany(docs);

const find = (id: string, about: string, filter: Doc, extra: Doc = {}) =>
  run(id, about, { find: "p", filter, projection: { _id: 1 }, sort: { _id: 1 }, ...extra });

// ---- filters on a.b ----
await find("F01", "a.b: 1", { "a.b": 1 });
await find("F02", "a.b: 2", { "a.b": 2 });
await find("F03", "a.b: 5", { "a.b": 5 });
await find("F04", "a.b: 3 (inside an array inside an array)", { "a.b": 3 });
await find("F05", "a.b: [1, 3] (a whole array, found through an array)", { "a.b": [1, 3] });
await find("F06", "a.b: 7 (through an array of arrays)", { "a.b": 7 });
await find("F07", "a.b: 4 (an array at the end, no array on the way)", { "a.b": 4 });
await find("F08", "a.b: null", { "a.b": null });
await find("F09", "a.b: {$exists: true}", { "a.b": { $exists: true } });
await find("F10", "a.b: {$exists: false}", { "a.b": { $exists: false } });
await find("F11", "a.b: {$ne: 1}", { "a.b": { $ne: 1 } });
await find("F12", "a.b: {$nin: [1, 2]}", { "a.b": { $nin: [1, 2] } });
await find("F13", "a.b: {$not: {$gt: 1}}", { "a.b": { $not: { $gt: 1 } } });
await find("F14", "a.b: {$gt: 1}", { "a.b": { $gt: 1 } });
await find("F15", "a.b: {$gt: 1, $lt: 3} (no single element in range)", { "a.b": { $gt: 1, $lt: 3 } });
await find("F16", "a.b: {$in: [5, null]}", { "a.b": { $in: [5, null] } });
await find("F17", "a.b: {$ne: null}", { "a.b": { $ne: null } });
await find("F18", "a.b.c: 1", { "a.b.c": 1 });
await find("F19", "a.b: {c: 1} (a document element)", { "a.b": { c: 1 } });
await find("F20", "a.b: 1 and a.c: 1 (two paths, different elements)", { "a.b": 1, "a.c": 1 });
await find("F21", "a.b: 1 and a.c: 2 (the same element)", { "a.b": 1, "a.c": 2 });
await find("F22", "a.b: 'x'", { "a.b": "x" });
await find("F23", "a.b: {$lt: 'z'} (strings only)", { "a.b": { $lt: "z" } });
await find("F24", "a.b: {$exists: true, $ne: null}", { "a.b": { $exists: true, $ne: null } });
await find("F25", "a: {b: 1} (an element equal to a document)", { a: { b: 1 } });
await find("F27", "a.b: 8 (two array levels below the implicit step)", { "a.b": 8 });
await find("F28", "a.b: [8]", { "a.b": [8] });
await find("F26", "a.b: {$gte: 1, $lte: 1}", { "a.b": { $gte: 1, $lte: 1 } });

// ---- numeric segments ----
await find("N01", "a.0: {b: 1}", { "a.0": { b: 1 } });
await find("N02", "a.0.b: 1", { "a.0.b": 1 });
await find("N03", "a.1.b: 2", { "a.1.b": 2 });
await find("N04", "a.5.b: {$exists: true}", { "a.5.b": { $exists: true } });
await find("N05", "a.0: 1 (array of scalars)", { "a.0": 1 });
await find("N06", "a.0.b: 9 (a field named '0')", { "a.0.b": 9 });
await find("N07", "a.0.b: {$exists: false}", { "a.0.b": { $exists: false } });
await find("N08", "a.0.b: 3 (array inside the element)", { "a.0.b": 3 });
await find("N09", "a.0.0.b: 7 (array of arrays)", { "a.0.0.b": 7 });
await find("N10", "a.00.b: 1 (a leading zero)", { "a.00.b": 1 });
await find("N11", "a.-1.b: 1", { "a.-1.b": 1 });
await find("N12", "a.0.b: null", { "a.0.b": null });
await find("N14", "a.5.b: null (an index past the end)", { "a.5.b": null });
await find("N15", "a.0: {$exists: true}", { "a.0": { $exists: true } });
await find("N13", "a.b.0: 1 (a numeric segment after the implicit step)", { "a.b.0": 1 });

// ---- sort ----
await find("O01", "sort a.b ascending", {}, { sort: { "a.b": 1, _id: 1 } });
await find("O02", "sort a.b descending", {}, { sort: { "a.b": -1, _id: 1 } });
await find("O03", "sort a.0.b ascending", {}, { sort: { "a.0.b": 1, _id: 1 } });
await find("O04", "sort a.b ascending, with a.b: {$gt: 1}", { "a.b": { $gt: 1 } }, { sort: { "a.b": 1, _id: 1 } });

// `s`: sort keys where the value under a numeric segment is itself an array.
await db.collection<Doc>("s").insertMany([
  { _id: 1, a: [{ b: [5, 6] }] },
  { _id: 2, a: [{ b: 4 }] },
  { _id: 3, a: [{ b: 7 }] },
  { _id: 4, a: { b: [1, 9] } },
  { _id: 5, a: [{ b: 3 }, { b: 8 }] },
]);
for (
  const [id, sort] of [
    ["O05", { "a.0.b": 1, _id: 1 }],
    ["O06", { "a.0.b": -1, _id: 1 }],
    ["O07", { "a.b": 1, _id: 1 }],
    ["O08", { "a.b": -1, _id: 1 }],
  ] as [string, Doc][]
) {
  await run(id, `collection s, sort ${JSON.stringify(sort)}`, { find: "s", filter: {}, projection: { _id: 1 }, sort });
}

// ---- projection ----
await run("P01", "projection a.b: 1", {
  find: "p",
  filter: { _id: { $in: [1, 3, 4, 5, 17] } },
  projection: { "a.b": 1 },
});
await run("P02", "projection a.b: 0", { find: "p", filter: { _id: { $in: [1, 17] } }, projection: { "a.b": 0 } });
await run("P03", "projection a.0.b: 1", { find: "p", filter: { _id: { $in: [1, 15] } }, projection: { "a.0.b": 1 } });

// ---- distinct and aggregation expressions ----
await run("D01", "distinct a.b", { distinct: "p", key: "a.b" });
await run("D02", "distinct a.0.b", { distinct: "p", key: "a.0.b" });
await run("D03", "distinct a.b.c", { distinct: "p", key: "a.b.c" });
await db.collection<Doc>("dm").insertMany([{ _id: 1, a: [{ c: 1 }] }, { _id: 2 }, { _id: 3, a: [] }]);
await run("D04", "distinct a.b where no document has a.b", { distinct: "dm", key: "a.b" });
await run("G01", "$group _id: $a.b", {
  aggregate: "p",
  pipeline: [{ $group: { _id: "$a.b", ids: { $push: "$_id" } } }, { $sort: { _id: 1 } }],
  cursor: {},
});
await run("G02", "$project x: $a.b, y: $a.0.b (expression values)", {
  aggregate: "p",
  pipeline: [{ $sort: { _id: 1 } }, { $project: { x: "$a.b", y: "$a.0.b" } }],
  cursor: {},
});
await run("G03", "$sum of $a.b", {
  aggregate: "p",
  pipeline: [{ $match: { _id: { $in: [1, 2, 3] } } }, { $group: { _id: "$_id", s: { $sum: "$a.b" } } }, {
    $sort: { _id: 1 },
  }],
  cursor: {},
});
await run("G04", "$replaceRoot newRoot $a.0 (a numeric segment in an expression)", {
  aggregate: "p",
  pipeline: [{ $match: { _id: 1 } }, { $replaceRoot: { newRoot: "$a.0" } }],
  cursor: {},
});

// `e`: expressions and projections through two levels of arrays.
await db.collection<Doc>("e").insertMany([
  { _id: 1, a: [{ b: [{ c: 1 }, { c: 2 }] }, { b: { c: 3 } }, { b: 4 }] },
  { _id: 2, a: { b: [{ c: 1 }, 5] } },
  { _id: 3, a: [[{ b: 7 }], { b: 8 }] },
]);
for (
  const [id, filter] of [
    ["F29", { "a.b.c": 1 }],
    ["F30", { "a.b.c": 3 }],
    ["F31", { "a.b.c": null }],
    ["F32", { "a.b.c": { $exists: false } }],
  ] as [string, Doc][]
) {
  await run(id, `collection e, ${JSON.stringify(filter)}`, {
    find: "e",
    filter,
    projection: { _id: 1 },
    sort: { _id: 1 },
  });
}
await run("D05", "distinct a.b.c on e", { distinct: "e", key: "a.b.c" });
await run("G05", "$project x: $a.b.c through two arrays", {
  aggregate: "e",
  pipeline: [{ $sort: { _id: 1 } }, { $project: { x: "$a.b.c" } }],
  cursor: {},
});
await run("P04", "projection a.b: 1 on p's 2, 8, 9, 12, 15, 18", {
  find: "p",
  filter: { _id: { $in: [2, 8, 9, 12, 15, 18] } },
  projection: { "a.b": 1 },
  sort: { _id: 1 },
});
await run("P05", "projection a.b: 0 on p's 2, 8, 12, 18", {
  find: "p",
  filter: { _id: { $in: [2, 8, 12, 18] } },
  projection: { "a.b": 0 },
  sort: { _id: 1 },
});
await run("P06", "projection a.b.c: 1 on e", { find: "e", filter: {}, projection: { "a.b.c": 1 }, sort: { _id: 1 } });
await run("P07", "projection a.b.c: 0 on e", { find: "e", filter: {}, projection: { "a.b.c": 0 }, sort: { _id: 1 } });
await run("P08", "projection a: 1, a.b: 1 (a path and its prefix)", {
  find: "p",
  filter: { _id: 1 },
  projection: { a: 1, "a.b": 1 },
});
await run("P09", "projection a.b: 1, a.c: 1", {
  find: "p",
  filter: { _id: 16 },
  projection: { "a.b": 1, "a.c": 1 },
});

// ---- indexes ----
// `pi`: the same documents, then an index on a.b.
await db.collection<Doc>("pi").insertMany(docs);
await run("I01", "createIndex a.b over the documents", {
  createIndexes: "pi",
  indexes: [{ key: { "a.b": 1 }, name: "ab" }],
});
for (
  const [id, filter] of [
    ["I02", { "a.b": 1 }],
    ["I03", { "a.b": { $gt: 1, $lt: 3 } }],
    ["I04", { "a.b": null }],
    ["I05", { "a.b": 7 }],
    ["I06", { "a.b": [1, 3] }],
    ["I07", { "a.b": { $exists: false } }],
    ["I08", { "a.b.c": 1 }],
  ] as [string, Doc][]
) {
  await run(id, `find ${JSON.stringify(filter)} hinted to ab`, {
    find: "pi",
    filter,
    projection: { _id: 1 },
    sort: { _id: 1 },
    hint: "ab",
  });
  await run(`${id}-explain`, `explain of ${id}`, {
    explain: { find: "pi", filter, hint: "ab" },
    verbosity: "queryPlanner",
  });
}
await run("I09", "sort by a.b with the index", {
  find: "pi",
  filter: {},
  projection: { _id: 1 },
  sort: { "a.b": 1 },
  hint: "ab",
});
await run("I10", "createIndex a.0.b", { createIndexes: "pi", indexes: [{ key: { "a.0.b": 1 }, name: "a0b" }] });
await run("I11", "find a.0.b: 1 hinted to a0b", {
  find: "pi",
  filter: { "a.0.b": 1 },
  projection: { _id: 1 },
  sort: { _id: 1 },
  hint: "a0b",
});
await run("I12", "compound a.b, a.c (one array)", {
  createIndexes: "pi",
  indexes: [{ key: { "a.b": 1, "a.c": 1 }, name: "ab_ac" }],
});
await run("I13", "find a.b: 1, a.c: 1 hinted to ab_ac", {
  find: "pi",
  filter: { "a.b": 1, "a.c": 1 },
  projection: { _id: 1 },
  hint: "ab_ac",
});
await db.collection<Doc>("par").insertOne({ _id: 1, a: [{ b: 1 }], x: [1, 2] });
await run("I14", "compound a.b, x where both are arrays (parallel arrays)", {
  createIndexes: "par",
  indexes: [{ key: { "a.b": 1, x: 1 }, name: "ab_x" }],
});
await run("I15", "insert parallel arrays under an existing compound index", {
  createIndexes: "par2",
  indexes: [{ key: { "a.b": 1, x: 1 }, name: "ab_x" }],
});
await run("I15-insert", "insert {a: [{b: 1}], x: [1, 2]} into par2", {
  insert: "par2",
  documents: [{ _id: 1, a: [{ b: 1 }], x: [1, 2] }],
});
await run("I16", "find a.0.b: null hinted to a0b", {
  find: "pi",
  filter: { "a.0.b": null },
  projection: { _id: 1 },
  sort: { _id: 1 },
  hint: "a0b",
});
await run("I17", "sort by a.0.b with the index a0b", {
  find: "pi",
  filter: {},
  projection: { _id: 1 },
  sort: { "a.0.b": 1 },
  hint: "a0b",
});
// `pn`: an element with a field named "0", and an index on a.0.b.
await db.collection<Doc>("pn").insertMany([{ _id: 1, a: [{ "0": { b: 5 } }] }, { _id: 2, a: [{ b: 5 }] }]);
await run("I18", "createIndex a.0.b on pn", { createIndexes: "pn", indexes: [{ key: { "a.0.b": 1 }, name: "a0b" }] });
await run("I19", "find a.0.b: 5 on pn, a scan of the records", {
  find: "pn",
  filter: { "a.0.b": 5 },
  projection: { _id: 1 },
  sort: { _id: 1 },
  hint: { $natural: 1 },
});
await run("I20", "find a.0.b: 5 on pn hinted to a0b", {
  find: "pn",
  filter: { "a.0.b": 5 },
  projection: { _id: 1 },
  sort: { _id: 1 },
  hint: "a0b",
});
// Unique.
await run("U01", "unique index on a.b", {
  createIndexes: "u",
  indexes: [{ key: { "a.b": 1 }, name: "ab", unique: true }],
});
await run("U02", "insert a: [{b: 1}, {b: 1}]: the same value twice in one document", {
  insert: "u",
  documents: [{ _id: 1, a: [{ b: 1 }, { b: 1 }] }],
});
await run("U03", "insert a: {b: 1}: the value another document has through an array", {
  insert: "u",
  documents: [{ _id: 2, a: { b: 1 } }],
});
await run("U04", "insert a: [{b: 2}, {b: 3}]", { insert: "u", documents: [{ _id: 3, a: [{ b: 2 }, { b: 3 }] }] });
await run("U05", "insert a: [{c: 1}] (b missing in the element)", {
  insert: "u",
  documents: [{ _id: 4, a: [{ c: 1 }] }],
});
await run("U06", "insert a: [] (empty)", { insert: "u", documents: [{ _id: 5, a: [] }] });
await run("U07", "insert {} (a missing)", { insert: "u", documents: [{ _id: 6 }] });
await run("U08", "insert a: [{c: 2}] (b missing again)", { insert: "u", documents: [{ _id: 7, a: [{ c: 2 }] }] });

// `u2`: what a unique index on a.b keys for arrays without documents.
await run("U10", "unique index on a.b in u2", {
  createIndexes: "u2",
  indexes: [{ key: { "a.b": 1 }, name: "ab", unique: true }],
});
await run("U11", "insert {} into u2", { insert: "u2", documents: [{ _id: 1 }] });
await run("U12", "insert a: [1, 2]", { insert: "u2", documents: [{ _id: 2, a: [1, 2] }] });
await run("U13", "insert a: [{b: 1}, 5]", { insert: "u2", documents: [{ _id: 3, a: [{ b: 1 }, 5] }] });
await run("U14", "insert a: [[{b: 2}]]", { insert: "u2", documents: [{ _id: 4, a: [[{ b: 2 }]] }] });
await run("U15", "insert a: [{b: null}]", { insert: "u2", documents: [{ _id: 5, a: [{ b: null }] }] });
await run("U16", "insert a: 5", { insert: "u2", documents: [{ _id: 6, a: 5 }] });

// ---- updates ----
const reset = async () => {
  await db.collection<Doc>("w").deleteMany({});
  await db.collection<Doc>("w").insertMany([
    { _id: 1, a: [{ b: 1 }, { b: 2 }] },
    { _id: 2, a: [1, 2] },
    { _id: 3, a: { b: 1 } },
    { _id: 4, a: [] },
    { _id: 5, a: 5 },
    { _id: 6, a: [{ b: 1 }, null] },
  ]);
};
const update = async (id: string, about: string, q: Doc, u: Doc) => {
  await reset();
  await run(id, about, { update: "w", updates: [{ q, u }] });
  await run(`${id}-after`, `the document after ${id}`, { find: "w", filter: q });
};
await update("W01", "$set a.b: 9 where a is an array of documents", { _id: 1 }, { $set: { "a.b": 9 } });
await update("W02", "$set a.0.b: 9", { _id: 1 }, { $set: { "a.0.b": 9 } });
await update("W03", "$set a.1: 9 (replace an element)", { _id: 1 }, { $set: { "a.1": 9 } });
await update("W04", "$set a.4: 9 (past the end)", { _id: 2 }, { $set: { "a.4": 9 } });
await update("W05", "$set a.0.b: 9 where a.0 is a scalar", { _id: 2 }, { $set: { "a.0.b": 9 } });
await update("W06", "$set a.0: 9 where a is a document (a field named '0')", { _id: 3 }, { $set: { "a.0": 9 } });
await update("W07", "$unset a.0.b", { _id: 1 }, { $unset: { "a.0.b": "" } });
await update("W08", "$unset a.0 (an element)", { _id: 1 }, { $unset: { "a.0": "" } });
await update("W09", "$unset a.b where a is an array", { _id: 1 }, { $unset: { "a.b": "" } });
await update("W10", "$set a.5.b: 9 (past the end, then a field)", { _id: 1 }, { $set: { "a.5.b": 9 } });
await update("W11", "$set a.-1: 9", { _id: 1 }, { $set: { "a.-1": 9 } });
await update("W12", "$set a.01: 9 (leading zero)", { _id: 1 }, { $set: { "a.01": 9 } });
await update("W14", "$set a.b: 9 where a is []", { _id: 4 }, { $set: { "a.b": 9 } });
await update("W15", "$unset a.b where a is []", { _id: 4 }, { $unset: { "a.b": "" } });
await update("W16", "$unset a.5 (past the end)", { _id: 1 }, { $unset: { "a.5": "" } });
await update("W17", "$set a.b: 9 where a is a scalar", { _id: 5 }, { $set: { "a.b": 9 } });
await update("W18", "$unset a.b where a is a scalar", { _id: 5 }, { $unset: { "a.b": "" } });
await update("W19", "$set a.0: 9 where a is []", { _id: 4 }, { $set: { "a.0": 9 } });
await update("W20", "$set a.1.b: 9 where a.1 is null", { _id: 6 }, { $set: { "a.1.b": 9 } });
await update("W21", "$set a.6000000: 9 (padding past the document size limit)", { _id: 2 }, {
  $set: { "a.6000000": 9 },
});
await update("W22", "$set a.0.c: 9 (adding a field to an element)", { _id: 1 }, { $set: { "a.0.c": 9 } });
await update("W13", "$set a.0.b and a.0 together (conflict)", { _id: 1 }, { $set: { "a.0.b": 9, "a.0": 1 } });

await Deno.writeTextFile(out, EJSON.stringify(results, undefined, 2, { relaxed: false }) + "\n");
await client.close();
console.log(`wrote ${results.length} cases to ${out}`);
