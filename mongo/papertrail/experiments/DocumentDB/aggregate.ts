// Experiment: what `aggregate` and `distinct` do, for the subset Axon's MongoDB
// extension and the drivers' `countDocuments` send: the command envelope and
// cursor, `$match`, `$group` with `$first` and `$sum`, `$replaceRoot`, `$sort`,
// `$project`, `$skip`, `$limit`, and `distinct`. Also records the commands the
// Node driver's helpers send, and the plans DocumentDB picks for Axon's shapes.
//
// Sends raw commands and records each reply, or each error's code, codeName and
// message, as canonical Extended JSON, so that numbers keep their BSON types
// (`$numberInt`, `$numberLong`, `$numberDouble`). See README.md for how to run
// DocumentDB and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     aggregate.ts results/<run>/aggregate.json

import { BSON, Decimal128, Double, Int32, Long, MongoClient, MongoServerError, ObjectId } from "mongodb";

const { EJSON } = BSON;

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "aggregate.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000, monitorCommands: true });
await client.connect();
const db = client.db("aggregate_exp");
await db.dropDatabase();
const results: Record<string, unknown>[] = [];

async function run(id: string, about: string, command: Record<string, unknown>) {
  let reply: unknown;
  try {
    reply = await db.command(command, { promoteValues: false, promoteLongs: false });
  } catch (e) {
    const err = e as MongoServerError;
    reply = { error: { code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
  results.push({ id, about, command, reply });
  console.log(`${id}: ${summarise(reply)}`);
  return reply as any;
}

/** One line: the documents of a cursor's batch, a distinct's values, a plan, or an error. */
function summarise(reply: any): string {
  if (reply?.error) return `ERROR ${reply.error.code} ${reply.error.codeName}: ${reply.error.errmsg}`;
  const show = (v: unknown) => EJSON.stringify(v, { relaxed: false });
  if (reply?.cursor) {
    const batch = reply.cursor.firstBatch ?? reply.cursor.nextBatch;
    return `id=${reply.cursor.id} ${show(batch)}`;
  }
  if (reply?.values) return `values=${show(reply.values)}`;
  const plan = reply?.queryPlanner?.winningPlan ?? reply?.stages;
  if (plan) return show(plan).slice(0, 400);
  return show(reply).slice(0, 400);
}

/** The commands the driver sends while `f` runs, without the fields it adds to every command. */
async function sent(id: string, about: string, f: () => Promise<unknown>) {
  const commands: unknown[] = [];
  const listener = (ev: any) => {
    if (ev.commandName === "endSessions") return;
    const c = { ...ev.command };
    for (const k of ["lsid", "$db", "$clusterTime", "$readPreference", "apiVersion"]) delete c[k];
    commands.push(c);
  };
  client.on("commandStarted", listener);
  let value: unknown;
  try {
    value = await f();
  } catch (e) {
    value = { error: String(e) };
  }
  client.off("commandStarted", listener);
  results.push({ id, about, sent: commands, value });
  console.log(`${id}: ${JSON.stringify(commands)} => ${JSON.stringify(value)}`);
}

const agg = (collection: string, pipeline: unknown[], extra: Record<string, unknown> = {}) => ({
  aggregate: collection,
  pipeline,
  cursor: {},
  ...extra,
});

// ---- data ----
// `c`: small documents for stage semantics. _id order differs from insertion
// order, so `$first` without a sort can show which order its input came in.
await db.collection("c").insertMany([
  { _id: 5, k: "x", v: 1, n: 1, sub: { a: 1, b: 2 }, arr: [1, 2] },
  { _id: 3, k: "y", v: 2, n: 2, sub: { a: 3 }, arr: [2, 3] },
  { _id: 9, k: "x", v: 3, n: new Double(1.5), sub: null },
  { _id: 1, k: "x", v: 4, n: new Long(10), arr: [] },
  { _id: 7, k: null, v: 5, n: "text" },
  { _id: 2, v: 6, n: new Int32(2147483647), sub: { a: 4, c: [1, 2] } },
  { _id: 8, k: "y", v: 7, n: [1, 2], sub: 5 },
]);

// `letters`: shaped like Axon's dead letters, with its three indexes.
await db.collection("letters").insertMany([
  {
    _id: new ObjectId("000000000000000000000003"),
    processingGroup: "g",
    sequenceIdentifier: "s1",
    index: 0,
    lastTouched: { seconds: 30, nanoseconds: 0 },
    processingStarted: null,
  },
  {
    _id: new ObjectId("000000000000000000000001"),
    processingGroup: "g",
    sequenceIdentifier: "s1",
    index: 1,
    lastTouched: { seconds: 10, nanoseconds: 0 },
    processingStarted: null,
  },
  {
    _id: new ObjectId("000000000000000000000002"),
    processingGroup: "g",
    sequenceIdentifier: "s2",
    index: 0,
    lastTouched: { seconds: 20, nanoseconds: 5 },
    processingStarted: { seconds: 100, nanoseconds: 0 },
  },
  {
    _id: new ObjectId("000000000000000000000004"),
    processingGroup: "g",
    sequenceIdentifier: "s3",
    index: 0,
    lastTouched: { seconds: 20, nanoseconds: 1 },
  },
  {
    _id: new ObjectId("000000000000000000000005"),
    processingGroup: "h",
    sequenceIdentifier: "s1",
    index: 0,
    lastTouched: { seconds: 1, nanoseconds: 0 },
    processingStarted: null,
  },
]);
await db.command({
  createIndexes: "letters",
  indexes: [
    { key: { processingGroup: 1 }, name: "processingGroupIdentifierIndex" },
    { key: { processingGroup: 1, sequenceIdentifier: 1 }, name: "processingGroupAndSequenceIdentifierIndex" },
    { key: { processingGroup: 1, sequenceIdentifier: 1, index: 1 }, name: "uniqueDeadLetterEntryIndex", unique: true },
  ],
});

// `d`: values for distinct.
await db.collection("d").insertMany([
  { _id: 1, a: "x", t: [1, 2, [3]], o: { p: 1, q: 2 }, s: { u: [{ w: 1 }, { w: 2 }] } },
  { _id: 2, a: "y", t: 2, o: { q: 2, p: 1 }, s: { u: { w: 3 } } },
  { _id: 3, a: "x", t: new Double(1), o: { p: 1, q: 2 } },
  { _id: 4, a: null, t: new Long(1), o: null },
  { _id: 5, t: [], s: { u: [] } },
  { _id: 6, a: 1, t: [null, 4] },
]);

// ---- the command envelope and cursor ----
await run("A01", "a $match, cursor {}", agg("c", [{ $match: { k: "x" } }]));
const a02 = await run("A02", "batchSize 2 of 7 documents", agg("c", [], { cursor: { batchSize: 2 } }));
if (a02?.cursor?.id && !a02.cursor.id.isZero()) {
  await run("A02b", "getMore on A02's cursor, batchSize 3", {
    getMore: a02.cursor.id,
    collection: "c",
    batchSize: 3,
  });
}
await run("A03", "no cursor field", { aggregate: "c", pipeline: [] });
await run("A04", "no pipeline field", { aggregate: "c", cursor: {} });
await run("A05", "pipeline is a document", { aggregate: "c", pipeline: { $match: {} }, cursor: {} });
await run("A06", "a stage that isn't a document", agg("c", [1]));
await run("A07", "a stage with two fields", agg("c", [{ $match: {}, $limit: 1 }]));
await run("A08", "an unknown stage", agg("c", [{ $bogus: {} }]));
await run("A09", "an empty pipeline", agg("c", []));
await run("A10", "a collection that doesn't exist", agg("nothing", [{ $match: {} }]));
await run("A11", "database-level aggregate (aggregate: 1) with $match", {
  aggregate: 1,
  pipeline: [{ $match: {} }],
  cursor: {},
});
await run("A12", "cursor batchSize 0", agg("c", [], { cursor: { batchSize: 0 } }));
await run("A13", "cursor batchSize -1", agg("c", [], { cursor: { batchSize: -1 } }));
await run("A14", "allowDiskUse true", agg("c", [{ $limit: 1 }], { allowDiskUse: true }));
await run(
  "A15",
  "hint by index name",
  agg("letters", [{ $match: { processingGroup: "g" } }], {
    hint: "processingGroupIdentifierIndex",
  }),
);
await run("A16", "hint naming no index", agg("letters", [{ $match: { processingGroup: "g" } }], { hint: "nope" }));
await run("A17", "cursor is not a document", { aggregate: "c", pipeline: [], cursor: 1 });
await run("A18", "an empty stage document", agg("c", [{}]));
await run("A19", "an unknown top-level field", agg("c", [], { bogus: 1 }));

// ---- $match ----
await run(
  "M01",
  "$match on a dotted path and $or",
  agg("c", [
    { $match: { $or: [{ "sub.a": { $gte: 3 } }, { k: null }] } },
  ]),
);
await run(
  "M02",
  "$match after $group, on the group key and an accumulated field",
  agg("c", [
    { $group: { _id: "$k", n: { $sum: 1 } } },
    { $match: { n: { $gte: 2 } } },
    { $sort: { _id: 1 } },
  ]),
);
await run("M03", "$match value isn't a document", agg("c", [{ $match: 1 }]));
await run("M04", "two $match stages", agg("c", [{ $match: { k: "x" } }, { $match: { v: { $gt: 1 } } }]));

// ---- $group: keys ----
await run("G01", "_id a field path; the order groups come out in", agg("c", [{ $group: { _id: "$k" } }]));
await run("G02", "_id null", agg("c", [{ $group: { _id: null, n: { $sum: 1 } } }]));
await run("G03", "_id a constant 1 (drivers' countDocuments)", agg("c", [{ $group: { _id: 1, n: { $sum: 1 } } }]));
await run(
  "G04",
  "_id null over no documents",
  agg("c", [
    { $match: { k: "none" } },
    { $group: { _id: null, n: { $sum: 1 } } },
  ]),
);
await run(
  "G05",
  "missing and null keys: one group or two",
  agg("c", [
    { $match: { _id: { $in: [2, 7] } } },
    { $group: { _id: "$k", ids: { $first: "$_id" } } },
  ]),
);
await db.collection("nums").insertMany([
  { _id: 1, x: new Int32(1) },
  { _id: 2, x: new Double(1) },
  { _id: 3, x: new Long(1) },
  { _id: 4, x: new Decimal128("1.0") },
  { _id: 5, x: "1" },
]);
await run(
  "G06",
  "int 1, double 1.0, long 1, decimal 1.0 and string '1' as keys",
  agg("nums", [
    { $group: { _id: "$x", first: { $first: "$_id" }, n: { $sum: 1 } } },
  ]),
);
await run("G07", "an array value as the key", agg("c", [{ $group: { _id: "$arr", n: { $sum: 1 } } }]));
await run(
  "G08",
  "_id a document of field paths, one of them missing",
  agg("c", [
    { $group: { _id: { k: "$k", a: "$sub.a" }, n: { $sum: 1 } } },
  ]),
);
await run("G09", "_id a dotted path through an array", agg("d", [{ $group: { _id: "$s.u.w" } }]));
await run("G10", "no _id", agg("c", [{ $group: { n: { $sum: 1 } } }]));
await run("G11", "an output field name with a dot", agg("c", [{ $group: { _id: null, "a.b": { $sum: 1 } } }]));
await run("G12", "an output field name starting with $", agg("c", [{ $group: { _id: null, $n: { $sum: 1 } } }]));
await run("G13", "an unknown accumulator", agg("c", [{ $group: { _id: null, n: { $bogus: 1 } } }]));
await run(
  "G14",
  "an accumulator document with two operators",
  agg("c", [
    { $group: { _id: null, n: { $sum: 1, $first: "$v" } } },
  ]),
);
await run("G15", "an output field that isn't an accumulator", agg("c", [{ $group: { _id: null, n: 1 } }]));
await run("G16", "$group value isn't a document", agg("c", [{ $group: 1 }]));
await run("G17", "_id a string literal, not a path", agg("c", [{ $group: { _id: "k", n: { $sum: 1 } } }]));
await run("G18", "_id an empty document", agg("c", [{ $group: { _id: {}, n: { $sum: 1 } } }]));
await run(
  "G19",
  "_id a document with a $-operator (an expression)",
  agg("c", [
    { $group: { _id: { $literal: 1 }, n: { $sum: 1 } } },
  ]),
);
await run("G20", "the field path '$' alone", agg("c", [{ $group: { _id: "$" } }]));
await run("G21", "another accumulator: $push", agg("c", [{ $group: { _id: null, v: { $push: "$v" } } }]));

// ---- $first ----
await run(
  "F01",
  "$first without a sort: _id inserted as 5, 3, 9, 1, 7, 2, 8",
  agg("c", [
    { $group: { _id: null, first: { $first: "$_id" } } },
  ]),
);
await run(
  "F02",
  "$first per group without a sort",
  agg("c", [
    { $group: { _id: "$k", first: { $first: "$_id" } } },
  ]),
);
await run(
  "F03",
  "$first after $sort by _id",
  agg("c", [
    { $sort: { _id: 1 } },
    { $group: { _id: null, first: { $first: "$_id" } } },
  ]),
);
await run(
  "F04",
  "$first of a field some documents lack",
  agg("c", [
    { $sort: { _id: 1 } },
    { $group: { _id: "$k", first: { $first: "$arr" } } },
  ]),
);
await run(
  "F05",
  "$first of a document of field paths, one missing in the first document",
  agg("c", [
    { $match: { _id: 1 } },
    { $group: { _id: null, f: { $first: { sub: "$sub", v: "$v", none: "$none" } } } },
  ]),
);
await run(
  "F06",
  "$first of a literal number and a string without $",
  agg("c", [
    { $group: { _id: null, n: { $first: 7 }, s: { $first: "abc" } } },
  ]),
);
await run(
  "F07",
  "$first of an array of expressions",
  agg("c", [
    { $match: { _id: 5 } },
    { $group: { _id: null, f: { $first: ["$v", 1] } } },
  ]),
);
await run(
  "F08",
  "$first of a nested document expression",
  agg("c", [
    { $match: { _id: 5 } },
    { $group: { _id: null, f: { $first: { x: { y: "$sub.a", z: 2 } } } } },
  ]),
);
await run(
  "F09",
  "$first of a field that is null vs missing (_id 7 has k null, 2 lacks k)",
  agg("c", [
    { $match: { _id: { $in: [2, 7] } } },
    { $group: { _id: "$_id", k: { $first: "$k" }, d: { $first: { k: "$k" } } } },
    { $sort: { _id: 1 } },
  ]),
);
// Natural order after an update: change the document inserted first.
await db.collection("c").updateOne({ _id: 5 }, { $set: { touched: true } });
await run(
  "F12",
  "field paths through null, a number, an array, and missing, in a document expression",
  agg("c", [
    { $match: { _id: { $in: [1, 2, 8, 9] } } },
    { $sort: { _id: 1 } },
    { $group: { _id: "$_id", f: { $first: { a: "$sub.a", c: "$sub.c", whole: "$sub" } }, top: { $first: "$sub.a" } } },
    { $sort: { _id: 1 } },
  ]),
);
await run(
  "F10",
  "$first without a sort after updating _id 5 (inserted first)",
  agg("c", [
    { $group: { _id: null, first: { $first: "$_id" } } },
  ]),
);
await run(
  "F11",
  "$first without a sort, input narrowed by an index",
  agg("letters", [
    { $match: { processingGroup: "g" } },
    { $group: { _id: "$sequenceIdentifier", first: { $first: "$_id" }, index: { $first: "$index" } } },
  ]),
);

// ---- $sum ----
await run("S01", "$sum 1", agg("c", [{ $group: { _id: null, n: { $sum: 1 } } }]));
await run(
  "S02",
  "$sum of int32 fields",
  agg("c", [
    { $match: { _id: { $in: [5, 3] } } },
    { $group: { _id: null, n: { $sum: "$n" } } },
  ]),
);
await run(
  "S03",
  "$sum of int32 fields that overflows int32",
  agg("c", [
    { $match: { _id: { $in: [2, 3] } } },
    { $group: { _id: null, n: { $sum: "$n" } } },
  ]),
);
await run(
  "S04",
  "$sum of int and double",
  agg("c", [
    { $match: { _id: { $in: [5, 9] } } },
    { $group: { _id: null, n: { $sum: "$n" } } },
  ]),
);
await run(
  "S05",
  "$sum of int and long",
  agg("c", [
    { $match: { _id: { $in: [5, 1] } } },
    { $group: { _id: null, n: { $sum: "$n" } } },
  ]),
);
await run(
  "S06",
  "$sum skipping a string, an array and missing",
  agg("c", [
    { $group: { _id: null, n: { $sum: "$n" }, none: { $sum: "$none" } } },
  ]),
);
await run(
  "S07",
  "$sum of only non-numbers",
  agg("c", [
    { $match: { _id: { $in: [7, 8] } } },
    { $group: { _id: null, n: { $sum: "$n" } } },
  ]),
);
await run(
  "S08",
  "$sum of a double literal, a string literal, null",
  agg("c", [
    { $group: { _id: null, d: { $sum: 1.5 }, s: { $sum: "abc" }, z: { $sum: null } } },
  ]),
);
await db.collection("big").insertMany([
  { _id: 1, x: Long.fromString("9223372036854775807") },
  { _id: 2, x: new Long(1) },
  { _id: 3, x: new Decimal128("0.1") },
]);
await run(
  "S09",
  "$sum of longs that overflows int64",
  agg("big", [
    { $match: { _id: { $in: [1, 2] } } },
    { $group: { _id: null, n: { $sum: "$x" } } },
  ]),
);
await run(
  "S10",
  "$sum with a decimal",
  agg("big", [
    { $match: { _id: { $in: [2, 3] } } },
    { $group: { _id: null, n: { $sum: "$x" } } },
  ]),
);
await run(
  "S11",
  "$sum over no documents with _id null",
  agg("c", [
    { $match: { _id: -1 } },
    { $group: { _id: null, n: { $sum: "$n" } } },
  ]),
);
await run(
  "S13",
  "$sum of a double literal 2.0 and 0.5",
  agg("c", [
    { $group: { _id: null, two: { $sum: new Double(2) }, half: { $sum: 0.5 } } },
  ]),
);
await run("S14", "$sum of a double literal 1.5 alone", agg("c", [{ $group: { _id: null, d: { $sum: 1.5 } } }]));
await run(
  "S15",
  "$sum of 1.5 beside a $sum of a string literal",
  agg("c", [
    { $group: { _id: null, d: { $sum: 1.5 }, s: { $sum: "abc" } } },
  ]),
);
await run(
  "S16",
  "$sum of 1.5 beside a $sum of null",
  agg("c", [
    { $group: { _id: null, d: { $sum: 1.5 }, z: { $sum: null } } },
  ]),
);
await run("S12", "$sum of an array of expressions", agg("c", [{ $group: { _id: null, n: { $sum: ["$v", 1] } } }]));

// ---- $replaceRoot ----
await run(
  "R01",
  "newRoot a field path to a document",
  agg("c", [
    { $match: { _id: 5 } },
    { $replaceRoot: { newRoot: "$sub" } },
  ]),
);
await run(
  "R02",
  "newRoot a field some documents lack",
  agg("c", [
    { $match: { _id: 7 } },
    { $replaceRoot: { newRoot: "$sub" } },
  ]),
);
await run(
  "R03",
  "newRoot a field that is null",
  agg("c", [
    { $match: { _id: 9 } },
    { $replaceRoot: { newRoot: "$sub" } },
  ]),
);
await run(
  "R04",
  "newRoot a field that is a number",
  agg("c", [
    { $match: { _id: 8 } },
    { $replaceRoot: { newRoot: "$sub" } },
  ]),
);
await run(
  "R05",
  "newRoot a document of field paths",
  agg("c", [
    { $match: { _id: 5 } },
    { $replaceRoot: { newRoot: { x: "$v", y: "$none" } } },
  ]),
);
await run("R06", "no newRoot", agg("c", [{ $replaceRoot: {} }]));
await run("R07", "an extra field beside newRoot", agg("c", [{ $replaceRoot: { newRoot: "$sub", other: 1 } }]));
await run("R08", "$replaceWith", agg("c", [{ $match: { _id: 5 } }, { $replaceWith: "$sub" }]));
await run(
  "R09",
  "newRoot a document without _id, then $project _id",
  agg("c", [
    { $match: { _id: 5 } },
    { $replaceRoot: { newRoot: "$sub" } },
    { $project: { _id: 1 } },
  ]),
);
await run("R10", "$replaceRoot value isn't a document", agg("c", [{ $replaceRoot: "$sub" }]));

// ---- $sort ----
await run(
  "O01",
  "$sort by a dotted path, missing sorts first, ties",
  agg("c", [
    { $sort: { "sub.a": 1 } },
    { $project: { _id: 1 } },
  ]),
);
await run(
  "O02",
  "$sort descending after $group",
  agg("c", [
    { $group: { _id: "$k", n: { $sum: 1 } } },
    { $sort: { n: -1, _id: 1 } },
  ]),
);
await run("O03", "$sort empty", agg("c", [{ $sort: {} }]));
await run("O04", "$sort direction 0", agg("c", [{ $sort: { v: 0 } }]));
await run("O05", "$sort direction 'asc'", agg("c", [{ $sort: { v: "asc" } }]));
await run("O06", "$sort value isn't a document", agg("c", [{ $sort: 1 }]));

// ---- $project ----
await run("P01", "$project {_id: 1}", agg("c", [{ $match: { _id: 5 } }, { $project: { _id: 1 } }]));
await run("P02", "$project {_id: 0, v: 1}", agg("c", [{ $match: { _id: 5 } }, { $project: { _id: 0, v: 1 } }]));
await run(
  "P03",
  "$project exclusion {sub: 0, arr: 0}",
  agg("c", [
    { $match: { _id: 5 } },
    { $project: { sub: 0, arr: 0 } },
  ]),
);
await run("P04", "$project mixing inclusion and exclusion", agg("c", [{ $project: { v: 1, k: 0 } }]));
await run("P05", "$project a dotted path", agg("c", [{ $match: { _id: 5 } }, { $project: { "sub.a": 1 } }]));
await run("P06", "$project a computed field", agg("c", [{ $match: { _id: 5 } }, { $project: { x: "$v" } }]));
await run("P07", "$project empty", agg("c", [{ $project: {} }]));
await run("P08", "$project {_id: 0} alone", agg("c", [{ $match: { _id: 5 } }, { $project: { _id: 0 } }]));
await run("P09", "$project true/false values", agg("c", [{ $match: { _id: 5 } }, { $project: { v: true } }]));
await run("P10", "$project value isn't a document", agg("c", [{ $project: 1 }]));

// ---- $skip and $limit ----
await run("L01", "$limit 2", agg("c", [{ $sort: { _id: 1 } }, { $limit: 2 }]));
await run("L02", "$limit 0", agg("c", [{ $limit: 0 }]));
await run("L03", "$limit -1", agg("c", [{ $limit: -1 }]));
await run("L04", "$limit 2.0 (a double)", agg("c", [{ $sort: { _id: 1 } }, { $limit: new Double(2) }]));
await run("L05", "$limit 2.5", agg("c", [{ $limit: 2.5 }]));
await run("L06", "$limit '2'", agg("c", [{ $limit: "2" }]));
await run("L07", "$skip 5", agg("c", [{ $sort: { _id: 1 } }, { $skip: 5 }]));
await run("L08", "$skip 0", agg("c", [{ $sort: { _id: 1 } }, { $skip: 0 }, { $limit: 1 }]));
await run("L09", "$skip -1", agg("c", [{ $skip: -1 }]));
await run(
  "L10",
  "$skip then $limit, then $limit then $skip",
  agg("c", [
    { $sort: { _id: 1 } },
    { $skip: 1 },
    { $limit: 3 },
    { $skip: 1 },
  ]),
);
await run("L11", "$limit as a long", agg("c", [{ $sort: { _id: 1 } }, { $limit: new Long(1) }]));

// ---- distinct ----
await run("D01", "distinct a string field with a query", { distinct: "d", key: "a", query: { _id: { $lte: 3 } } });
await run("D02", "distinct a field holding arrays, nested arrays, numbers of each type", { distinct: "d", key: "t" });
await run("D03", "distinct where some documents lack the field or hold null", { distinct: "d", key: "a" });
await run("D04", "distinct documents that differ only in field order", { distinct: "d", key: "o" });
await run("D05", "distinct a dotted path through an array", { distinct: "d", key: "s.u.w" });
await run("D06", "distinct with query null", { distinct: "d", key: "a", query: null });
await run("D07", "distinct on a collection that doesn't exist", { distinct: "nothing", key: "a" });
await run("D08", "distinct with no key", { distinct: "d" });
await run("D09", "distinct with a numeric key", { distinct: "d", key: 1 });
await run("D10", "distinct with an empty key", { distinct: "d", key: "" });
await run("D11", "distinct with a query that isn't a document", { distinct: "d", key: "a", query: 1 });
await run("D12", "distinct _id", { distinct: "d", key: "_id" });
await run("D13", "distinct with an unknown field", { distinct: "d", key: "a", bogus: 1 });
await run("D14", "distinct on letters as Axon sends it", {
  distinct: "letters",
  key: "sequenceIdentifier",
  query: { processingGroup: "g" },
});
await run("D15", "distinct with a hint", { distinct: "letters", key: "sequenceIdentifier", hint: "nope" });
await run("D16", "distinct of a key starting with $", { distinct: "d", key: "$a" });

// A reply bigger than a BSON document may be: 17,000 distinct 1 KiB strings.
const wide = [];
for (let i = 0; i < 17000; i++) wide.push({ _id: i, s: String(i).padStart(1024, "x") });
for (let i = 0; i < wide.length; i += 1000) await db.collection("wide").insertMany(wide.slice(i, i + 1000));
const d17 = await run("D17", "distinct whose values add up to more than 16 MiB", { distinct: "wide", key: "s" });
if (d17?.values) {
  // Recorded as a summary: the reply itself is 17 MB.
  results[results.length - 1].reply = {
    summary: true,
    valuesLength: d17.values.length,
    replyBytes: BSON.calculateObjectSize(d17),
    ok: d17.ok,
  };
}

// ---- Axon's dead-letter pipeline ----
const axonFirstNotLocked = (limitSeconds: number, limitNanos: number) => [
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
await run("X01", "Axon's first-not-locked pipeline, s2 locked", agg("letters", axonFirstNotLocked(50, 0)));
await run("X02", "Axon's first-not-locked pipeline, s2's lock expired", agg("letters", axonFirstNotLocked(200, 0)));
await run(
  "X03",
  "X01 without $project and $match: the $first documents",
  agg("letters", [
    ...axonFirstNotLocked(50, 0).slice(0, 3),
    { $sort: { _id: 1 } },
  ]),
);
await run(
  "X04",
  "the Java driver's countDocuments, as Axon sends it",
  agg("letters", [
    { $match: { $and: [{ processingGroup: "g" }, { sequenceIdentifier: "s1" }] } },
    { $group: { _id: 1, n: { $sum: 1 } } },
  ]),
);
await run("X05", "explain of X04", {
  explain: agg("letters", [
    { $match: { $and: [{ processingGroup: "g" }, { sequenceIdentifier: "s1" }] } },
    { $group: { _id: 1, n: { $sum: 1 } } },
  ]),
  verbosity: "queryPlanner",
});
await run("X06", "explain of X01", { explain: agg("letters", axonFirstNotLocked(50, 0)), verbosity: "queryPlanner" });
await run("X07", "explain of distinct D14", {
  explain: { distinct: "letters", key: "sequenceIdentifier", query: { processingGroup: "g" } },
  verbosity: "queryPlanner",
});

// ---- what the Node driver's helpers send ----
const c = db.collection("c");
await sent("N01", "countDocuments(filter)", () => c.countDocuments({ k: "x" }));
await sent("N02", "countDocuments(filter, {skip, limit})", () => c.countDocuments({}, { skip: 1, limit: 3 }));
await sent("N03", "countDocuments() on no documents", () => db.collection("nothing").countDocuments({}));
await sent("N04", "distinct(key, filter)", () => c.distinct("k", { v: { $gt: 1 } }));
await sent(
  "N05",
  "aggregate(pipeline, {batchSize}).toArray()",
  () => c.aggregate([{ $sort: { _id: 1 } }], { batchSize: 3 }).toArray(),
);
await sent("N06", "estimatedDocumentCount()", () => c.estimatedDocumentCount());

await Deno.writeTextFile(out, EJSON.stringify(results, undefined, 2, { relaxed: false }) + "\n");
await client.close();
