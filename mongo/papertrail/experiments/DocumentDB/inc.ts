// Experiment: what the `$inc` update operator does, which nothing in
// mongo/papertrail/research covers: the type of the sum for each pair of
// numeric types, overflow, a missing field, values and amounts that aren't
// numbers, dotted paths, `_id`, conflicts with other operators, when a
// document counts as modified, and `$inc` in `findAndModify` and upserts.
//
// Sends raw commands and records each reply, or each error's code, codeName and
// message, as canonical Extended JSON, with the document afterwards. See
// README.md for how to run DocumentDB and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     inc.ts results/<run>/inc.json

import { BSON, Decimal128, Double, Int32, Long, MongoClient, MongoServerError } from "mongodb";

const { EJSON } = BSON;

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "inc.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
await client.connect();
const db = client.db("inc_exp");
await db.dropDatabase();
const results: Record<string, unknown>[] = [];
const raw = { promoteValues: false, promoteLongs: false };

type Fields = Record<string, unknown>;

async function send(command: Fields): Promise<unknown> {
  try {
    return await db.command(command, raw);
  } catch (e) {
    const err = e as MongoServerError;
    return { error: { code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
}

/** Runs `command` on a collection holding only `docs`, and records what it holds afterwards. */
async function run(id: string, about: string, docs: Fields[], command: Fields) {
  const coll = "c";
  await db.command({ delete: coll, deletes: [{ q: {}, limit: 0 }] });
  if (docs.length > 0) await db.command({ insert: coll, documents: docs });
  const reply = await send(command);
  const after = await db.collection(coll).find({}, { ...raw, sort: { _id: 1 } }).toArray();
  results.push({ id, about, before: docs, command, reply, after });
  console.log(`${id} ${about}\n   ${EJSON.stringify(reply, { relaxed: false }).slice(0, 330)}`);
  console.log(`   after: ${EJSON.stringify(after, { relaxed: false }).slice(0, 300)}`);
}

const _id = new Int32(1);
const update = (u: unknown, options: Fields = {}) => ({ update: "c", updates: [{ q: { _id }, u, ...options }] });
/** `{$inc: {a: amount}}` on `{_id: 1, a: current}`. */
const inc = (id: string, about: string, current: unknown, amount: unknown) =>
  run(id, about, [{ _id, a: current }], update({ $inc: { a: amount } }));

const int = (n: number) => new Int32(n);
const long = (s: string) => Long.fromString(s);
const dbl = (n: number) => new Double(n);
const dec = (s: string) => Decimal128.fromString(s);
const MAX32 = 2147483647;
const MAX64 = "9223372036854775807";
const MIN64 = "-9223372036854775808";

// ---- T: the type of the sum ----
await inc("T01", "int32 + int32", int(1), int(2));
await inc("T02", "int32 + int64", int(1), long("2"));
await inc("T03", "int64 + int32", long("1"), int(2));
await inc("T04", "int64 + int64", long("1"), long("2"));
await inc("T05", "int32 + double", int(1), dbl(0.5));
await inc("T06", "double + int32", dbl(0.5), int(1));
await inc("T07", "int64 + double", long("1"), dbl(0.5));
await inc("T08", "double + int64", dbl(0.5), long("1"));
await inc("T09", "double + double, a whole sum", dbl(0.5), dbl(0.5));
await inc("T10", "int32 + a negative int32", int(1), int(-3));
await inc("T11", "int64 beyond 2^53 + double", long("9007199254740993"), dbl(1));
await inc("T12", "int32 + decimal128", int(1), dec("0.1"));
await inc("T13", "decimal128 + int32", dec("0.1"), int(1));

// ---- O: overflow ----
await inc("O01", "int32 max + int32 1", int(MAX32), int(1));
await inc("O02", "int32 min + int32 -1", int(-MAX32 - 1), int(-1));
await inc("O03", "int32 max + int64 1", int(MAX32), long("1"));
await inc("O04", "int64 max + int32 1", long(MAX64), int(1));
await inc("O05", "int64 max + int64 1", long(MAX64), long("1"));
await inc("O06", "int64 min + int64 -1", long(MIN64), long("-1"));
await inc("O07", "int64 max - 1 + int32 1", long("9223372036854775806"), int(1));
await inc("O08", "int64 max + double 1", long(MAX64), dbl(1));
await inc("O09", "double max + double max", dbl(Number.MAX_VALUE), dbl(Number.MAX_VALUE));
await inc("O10", "int32 1 + NaN", int(1), dbl(NaN));

// ---- M: a missing field ----
const missing = (id: string, about: string, amount: unknown) =>
  run(id, about, [{ _id, z: int(0) }], update({ $inc: { a: amount } }));
await missing("M01", "missing + int32", int(2));
await missing("M02", "missing + int64", long("2"));
await missing("M03", "missing + double", dbl(2));
await missing("M04", "missing + int32 0", int(0));

// ---- V: fields that aren't numbers ----
await inc("V01", "null + 1", null, int(1));
await inc("V02", "string + 1", "1", int(1));
await inc("V03", "bool + 1", true, int(1));
await inc("V04", "document + 1", { b: int(1) }, int(1));
await inc("V05", "array + 1", [int(1)], int(1));
await inc("V06", "date + 1", new Date(0), int(1));
await inc("V07", "string + 0", "1", int(0));

// ---- A: amounts that aren't numbers ----
await inc("A01", "amount null", int(1), null);
await inc("A02", "amount string", int(1), "1");
await inc("A03", "amount bool", int(1), true);
await inc("A04", "amount document", int(1), { b: int(1) });
await run("A05", "amount string, no document matches", [], update({ $inc: { a: "1" } }));
await run("A06", "$inc: {}", [{ _id, a: int(1) }], update({ $inc: {} }));
await run("A07", "$inc: 1", [{ _id, a: int(1) }], update({ $inc: int(1) }));

// ---- N: when a document counts as modified ----
await inc("N01", "int32 5 + int32 0", int(5), int(0));
await inc("N02", "int32 5 + int64 0", int(5), long("0"));
await inc("N03", "int32 5 + double 0", int(5), dbl(0));
await inc("N04", "double 5 + int32 0", dbl(5), int(0));

// ---- P: paths ----
const one = int(1);
await run("P01", "a.b, present", [{ _id, a: { b: int(1), c: int(9) } }], update({ $inc: { "a.b": one } }));
await run("P02", "a.b.c, a missing", [{ _id }], update({ $inc: { "a.b.c": one } }));
await run("P03", "a.b, a a scalar", [{ _id, a: int(5) }], update({ $inc: { "a.b": one } }));
await run("P04", "a.b, a null", [{ _id, a: null }], update({ $inc: { "a.b": one } }));
await run("P05", "a.0, a an array", [{ _id, a: [int(5)] }], update({ $inc: { "a.0": one } }));
await run("P06", "a.b, a an array of documents", [{ _id, a: [{ b: int(1) }] }], update({ $inc: { "a.b": one } }));
await run("P07", "two fields, z then a", [{ _id }], update({ $inc: { z: one, a: one } }));
await run("P08", "an existing field keeps its place", [{ _id, a: one, b: one }], update({ $inc: { a: one } }));

// ---- C: conflicts and _id ----
await run("C01", "$inc and $set of a", [{ _id, a: one }], update({ $inc: { a: one }, $set: { a: one } }));
await run("C02", "$inc of a and a.b", [{ _id }], update({ $inc: { a: one, "a.b": one } }));
await run("C03", "$inc of a, $set of b", [{ _id, a: one }], update({ $inc: { a: one }, $set: { b: one } }));
await run("C04", "$inc _id by 1", [{ _id }], update({ $inc: { _id: one } }));
await run("C05", "$inc _id by 0", [{ _id }], update({ $inc: { _id: int(0) } }));

// ---- U: many documents ----
await run(
  "U01",
  "multi, the second document not a number",
  [{ _id: int(1), a: one }, { _id: int(2), a: "x" }, { _id: int(3), a: one }],
  { update: "c", updates: [{ q: {}, u: { $inc: { a: one } }, multi: true }] },
);

// ---- F: findAndModify ----
const fam = (options: Fields) => ({ findAndModify: "c", query: { _id }, ...options });
await run("F01", "returns the old document", [{ _id, a: one }], fam({ update: { $inc: { a: long("1") } } }));
await run("F02", "new: true", [{ _id, a: one }], fam({ update: { $inc: { a: long("1") } }, new: true }));
await run("F03", "a field that isn't a number", [{ _id, a: "x" }], fam({ update: { $inc: { a: one } } }));
await run("F04", "an amount that isn't a number", [{ _id, a: one }], fam({ update: { $inc: { a: "1" } } }));
await run("F05", "int64 overflow", [{ _id, a: long(MAX64) }], fam({ update: { $inc: { a: one } } }));
await run("F06", "nothing matches", [], fam({ update: { $inc: { a: one } } }));
await run("F07", "upsert", [], fam({ update: { $inc: { a: one } }, upsert: true, new: true }));

await Deno.writeTextFile(out, EJSON.stringify(results, undefined, 2, { relaxed: false }) + "\n");
await client.close();
console.log(`wrote ${results.length} cases to ${out}`);
