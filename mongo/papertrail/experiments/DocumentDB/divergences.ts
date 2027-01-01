// Experiment: the four places where generated tests found docdb reading paths
// through arrays differently from DocumentDB (tests/docdb_differential.rs):
// where an empty array sorts, which ranges NaN is in, what a numeric segment
// that lands on an array stands for, and which documents a unique index on
// such a path refuses.
//
// Sends raw commands and records each reply, or each error's code, codeName and
// message, as canonical Extended JSON. The unique index cases (U..) record a
// matrix instead: for each pair of documents, whether the second is accepted
// after the first. See README.md for how to run DocumentDB and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     divergences.ts results/<run>/divergences.json

import { BSON, MongoClient, MongoServerError } from "mongodb";

const { EJSON } = BSON;

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "divergences.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
await client.connect();
const db = client.db("divergences_exp");
await db.dropDatabase();
const results: Record<string, unknown>[] = [];

// deno-lint-ignore no-explicit-any
type Doc = any;

async function send(command: Doc): Promise<Doc> {
  try {
    return await db.command(command, { promoteValues: false, promoteLongs: false });
  } catch (e) {
    const err = e as MongoServerError;
    return { error: { code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
}

async function run(id: string, about: string, command: Doc): Promise<void> {
  const reply = await send(command);
  results.push({ id, about, command, reply });
  const batch = reply?.cursor?.firstBatch;
  const shown = batch ? batch.map((d: Doc) => Number(d._id)) : reply?.values ?? reply;
  console.log(`${id}: ${about}: ${EJSON.stringify(shown, { relaxed: true })}`);
}

const find = (coll: string, filter: Doc, sort: Doc = { _id: 1 }) => ({
  find: coll,
  filter,
  sort,
  projection: { _id: 1 },
});

// ---- S: sort ----
await db.collection<Doc>("s").insertMany([
  { _id: 1, x: [] },
  { _id: 2 },
  { _id: 3, x: null },
  { _id: 4, x: [] },
  { _id: 5, x: 1 },
  { _id: 6, x: [[]] },
  { _id: 7, x: NaN },
  { _id: 8, x: -Infinity },
  { _id: 9, x: [[], null] },
]);
await run("S01", "x ascending", find("s", {}, { x: 1, _id: 1 }));
await run("S02", "x descending", find("s", {}, { x: -1, _id: 1 }));

// ---- R: ranges and NaN ----
await db.collection<Doc>("r").insertMany([
  { _id: 1, x: NaN },
  { _id: 2, x: 1 },
  { _id: 3, x: -Infinity },
  { _id: 4, x: [NaN, 1] },
  { _id: 5 },
]);
const ranges: [string, Doc][] = [
  ["R01", { $lt: 5 }],
  ["R02", { $lte: Infinity }],
  ["R03", { $gt: -Infinity }],
  ["R04", { $gte: -Infinity }],
  ["R05", { $gte: NaN }],
  ["R06", { $lte: NaN }],
  ["R07", { $gt: NaN }],
  ["R08", { $lt: NaN }],
  ["R09", { $eq: NaN }],
  ["R10", { $gte: NaN, $lt: 5 }],
  ["R11", { $not: { $lt: 5 } }],
  ["R12", { $ne: NaN }],
];
for (const [id, x] of ranges) await run(id, `x: ${EJSON.stringify(x)}`, find("r", { x }));

// ---- W: a numeric segment that lands on an array ----
await db.collection<Doc>("w").insertMany([
  { _id: 1, a: [[1, 2], 3] },
  { _id: 2, a: [1, 2] },
  { _id: 3, a: { "0": [1, 2] } },
  { _id: 4, a: [[null]] },
  { _id: 5, a: [[{ b: 1 }]] },
  { _id: 6, a: [[]] },
  { _id: 7 },
]);
const filters: [string, Doc][] = [
  ["W01", { "a.0": 1 }],
  ["W02", { "a.0": { $gt: 0 } }],
  ["W03", { "a.0": [1, 2] }],
  ["W04", { "a.0": { $in: [[1, 2], 2] } }],
  ["W05", { "a.0": [] }],
  ["W06", { "a.0": null }],
  ["W07", { "a.0": { $ne: 1 } }],
  ["W08", { "a.0": { $exists: true } }],
  ["W09", { "a.0.b": 1 }],
  ["W10", { "a.0.1": 2 }],
];
for (const [id, filter] of filters) await run(id, EJSON.stringify(filter), find("w", filter));
await run("W11", "distinct a.0", { distinct: "w", key: "a.0" });
await run("W12", "a.0 ascending", find("w", {}, { "a.0": 1, _id: 1 }));
await run("W13", "a.0 descending", find("w", {}, { "a.0": -1, _id: 1 }));

// ---- U: unique indexes ----
/** For every ordered pair of `docs`: whether the second is accepted once the
 * first is in, each pair in a collection of its own. Rows are the first,
 * columns the second. */
async function matrix(id: string, key: Doc, docs: Doc[]): Promise<void> {
  const indexes = [{ key, name: "k", unique: true }];
  const accepted: string[] = [];
  for (const [i, first] of docs.entries()) {
    const row = await Promise.all(docs.map(async (second, j) => {
      const coll = `${id}_${i}_${j}`;
      const documents = [{ _id: 1, ...first }, { _id: 2, ...second }];
      for (const command of [{ createIndexes: coll, indexes }, { insert: coll, documents: [documents[0]] }]) {
        const reply = await send(command);
        if (reply.error || reply.writeErrors) throw new Error(`${id}: ${EJSON.stringify(reply)}`);
      }
      const reply = await send({ insert: coll, documents: [documents[1]] });
      await send({ drop: coll });
      const code = reply.writeErrors?.[0]?.code;
      if (code !== undefined && Number(code) !== 11000) throw new Error(`${id}: ${EJSON.stringify(reply)}`);
      return code === undefined ? "." : "X";
    }));
    accepted.push(row.join(""));
  }
  results.push({ id, about: "unique: '.' accepted, 'X' 11000", key, documents: docs, accepted });
  console.log(`${id}: ${JSON.stringify(key)}`);
  docs.forEach((d, i) => console.log(`  ${accepted[i]}  ${EJSON.stringify(d)}`));
}

await matrix("U01", { a: 1 }, [
  {}, { a: null }, { a: [] }, { a: [[]] }, { a: [1, []] }, { a: [null, []] }, { a: [null, 1] }, { a: [[null]] },
]);
await matrix("U02", { "a.0": 1 }, [
  {}, { a: [null] }, { a: { "0": null } }, { a: { "0": [null] } }, { a: [1] }, { a: [1, 2] }, { a: [3, 5] },
  { a: [[]] }, { a: [[], 5] }, { a: { "0": [] } }, { a: [[1, 2]] }, { a: [[2, 1]] }, { a: { "0": [1, 2] } },
  { a: [[null]] }, { a: [[null], 5] }, { a: [[[]], 5] },
]);
await matrix("U03", { "a.1": 1 }, [
  {}, { a: 0 }, { a: [1] }, { a: [0, 1] }, { a: [0, [2]] }, { a: { "1": [2] } }, { a: { "1": [[2]] } },
  { a: [0, []] }, { a: [0, [null]] },
]);
await matrix("U04", { "a.b": 1 }, [
  {}, { a: { b: null } }, { a: [] }, { a: [{}] }, { a: [{ b: 1 }] }, { a: [{ b: 1 }, 5] }, { a: [{ b: 1 }, {}] },
  { a: [{ b: [] }] }, { a: [{ b: [] }, 5] }, { a: [{ b: [[]] }, { b: null }] },
]);
await matrix("U05", { "a.0.b": 1 }, [
  {}, { a: [{ b: 1 }] }, { a: [{ b: 1, "0": 5 }] }, { a: [{ b: 1 }, { "0": 5 }] }, { a: [{ "0": { b: 2 } }] },
  { a: [{ b: 1, "0": [{ b: 1 }, 5] }] }, { a: [[{ b: 1 }, 5]] },
]);
const compound = [{}, { x: null }, { x: 1 }].flatMap((x) =>
  [{}, { a: [null] }, { a: [7, 5] }, { a: [[], 5] }].map((a) => ({ ...x, ...a }))
);
await matrix("U06", { "a.0": 1, x: 1 }, compound);
await matrix("U07", { x: 1, "a.0": 1 }, compound);
await matrix("U08", { "a.0": -1, x: 1 }, compound);
await matrix("U09", { x: -1, "a.0": 1 }, compound);

// U06 again, with every pair in the one collection, emptied in between.
{
  const indexes = [{ key: { "a.0": 1, x: 1 }, name: "k", unique: true }];
  await send({ createIndexes: "U10", indexes });
  const accepted: string[] = [];
  for (const first of compound) {
    let row = "";
    for (const second of compound) {
      await send({ delete: "U10", deletes: [{ q: {}, limit: 0 }] });
      await send({ insert: "U10", documents: [{ _id: 1, ...first }] });
      const reply = await send({ insert: "U10", documents: [{ _id: 2, ...second }] });
      row += reply.writeErrors ? "X" : ".";
    }
    accepted.push(row);
  }
  results.push({ id: "U10", about: "U06 in one collection", key: indexes[0].key, documents: compound, accepted });
  console.log(`U10: as U06, in one collection`);
  compound.forEach((d, i) => console.log(`  ${accepted[i]}  ${EJSON.stringify(d)}`));
}

// A null beside other values, against arrays taken by position.
await matrix("U11", { "a.0": 1 }, [
  { a: { "0": [0, null] } }, { a: { "0": [[], null] } }, { a: { "0": [7, null] } }, { a: { "0": [0] } },
  { a: [[0]] }, { a: [[0], 5] }, { a: [[1, 0], 5] }, { a: [[1, 2], 5] }, { a: [[[0]], 5] }, { a: [[1, []], 5] },
]);
// A null in an array taken by position, and an empty array beside it.
await matrix("U12", { "a.0": 1 }, [
  { a: [[]] }, { a: [[3, null], { "0": [[], 1] }] }, { a: [[3], { "0": [[], 1] }] }, { a: [[[], null], { "0": [2] }] },
]);

// Building over documents one order of inserts accepts.
const pairs: [string, Doc[]][] = [
  ["B01", [{ _id: 1 }, { _id: 2, a: [1, 5] }]],
  ["B02", [{ _id: 1, a: [1, 5] }, { _id: 2 }]],
  ["B03", [{ _id: 1, a: [1] }, { _id: 2 }]],
];
for (const [id, docs] of pairs) {
  await db.collection<Doc>(id).insertMany(docs);
  await run(id, `build a.0 over ${EJSON.stringify(docs)}`, {
    createIndexes: id,
    indexes: [{ key: { "a.0": 1 }, name: "k", unique: true }],
  });
}

// Updating a field the index doesn't cover, once both are in.
await send({ createIndexes: "t", indexes: [{ key: { "a.0": 1 }, name: "k", unique: true }] });
await run("T01", "insert {}", { insert: "t", documents: [{ _id: 1 }] });
await run("T02", "insert {a: [1, 5]}", { insert: "t", documents: [{ _id: 2, a: [1, 5] }] });
await run("T03", "$set y on {}", { update: "t", updates: [{ q: { _id: 1 }, u: { $set: { y: 1 } } }] });
await run("T04", "$set y on {a: [1, 5]}", { update: "t", updates: [{ q: { _id: 2 }, u: { $set: { y: 1 } } }] });

await Deno.writeTextFile(out, EJSON.stringify(results, undefined, 2, { relaxed: false }) + "\n");
await db.dropDatabase();
await client.close();
console.log(`\nwrote ${results.length} results to ${out}`);
