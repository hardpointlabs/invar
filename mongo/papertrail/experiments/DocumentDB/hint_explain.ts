// Experiment: how `hint` and `explain` behave on DocumentDB.
//
// Sends raw commands (so the driver can't validate or rewrite them) and records
// each reply, or each error's code, codeName and message, as JSON. See README.md
// for how to run DocumentDB and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     hint_explain.ts results/<run>/hint_explain.json

import {
  Binary, BSONRegExp, Code, Decimal128, Double, Long, MaxKey, MinKey, MongoClient, MongoServerError, ObjectId, Timestamp,
} from "mongodb";

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "hint_explain.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
await client.connect();
const db = client.db("hint_explain");
const results: Record<string, unknown>[] = [];

async function run(id: string, about: string, command: Record<string, unknown>) {
  let reply: unknown;
  try {
    reply = await db.command(command);
  } catch (e) {
    const err = e as MongoServerError;
    reply = { error: { code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
  results.push({ id, about, command, reply });
  console.log(`${id}: ${summarise(reply)}`);
}

/** One line: the winning plan's stages, an error, or the number of documents returned. */
function summarise(reply: any): string {
  if (reply?.error) return `ERROR ${reply.error.code} ${reply.error.codeName}: ${reply.error.errmsg}`;
  const plan = reply?.queryPlanner?.winningPlan;
  if (plan) return stages(plan).join(" <- ");
  const batch = reply?.cursor?.firstBatch;
  if (batch) return `${batch.length} documents: ${JSON.stringify(batch.map((d: any) => d._id))}`;
  return JSON.stringify(reply);
}

function stages(plan: any, acc: string[] = []): string[] {
  if (!plan || typeof plan !== "object") return acc;
  if (plan.stage) acc.push(plan.stage + (plan.indexName ? `(${plan.indexName})` : ""));
  if (plan.inputStage) stages(plan.inputStage, acc);
  for (const s of plan.inputStages ?? []) stages(s, acc);
  return acc;
}

// ---- data: 5,000 documents, two single-field indexes (one multikey) and a compound one ----
await db.collection("c").drop().catch(() => {});
const docs = [];
for (let i = 0; i < 5000; i++) docs.push({ _id: i, a: i % 100, b: i % 7, tags: [i % 3, i % 5] });
await db.collection("c").insertMany(docs);
await db.command({
  createIndexes: "c",
  indexes: [
    { key: { a: 1 }, name: "a_1" },
    { key: { a: 1, b: -1 }, name: "a_1_b_-1" },
    { key: { tags: 1 }, name: "tags_1" },
  ],
});

const find = (extra: Record<string, unknown>) => ({ find: "c", filter: { a: 5, b: 3 }, ...extra });
const explain = (cmd: Record<string, unknown>, verbosity = "queryPlanner") => ({ explain: cmd, verbosity });

// ---- hint on find: which index is used ----
await run("H01", "no hint", explain(find({})));
await run("H02", "hint by name, single-field index", explain(find({ hint: "a_1" })));
await run("H03", "hint by key, single-field index", explain(find({ hint: { a: 1 } })));
await run("H04", "hint by name, compound index", explain(find({ hint: "a_1_b_-1" })));
await run("H05", "hint an index the filter doesn't constrain", explain({ find: "c", filter: { b: 3 }, hint: "a_1" }));
await run("H06", "hint the _id index by name", explain(find({ hint: "_id_" })));
await run("H07", "hint the _id index by key", explain(find({ hint: { _id: 1 } })));
await run("H08", "hint $natural: 1", explain(find({ hint: { $natural: 1 } })));
await run("H09", "hint $natural: -1", explain(find({ hint: { $natural: -1 } })));
await run("H10", "hint with a sort the hinted index provides", explain({ find: "c", filter: { a: { $gte: 90 } }, sort: { a: 1 }, limit: 3, hint: "a_1" }));
await run("H11", "hint with a sort the hinted index doesn't provide", explain({ find: "c", filter: { a: { $gte: 90 } }, sort: { b: 1 }, limit: 3, hint: "a_1" }));

// ---- hint on find: results are the same as without it ----
await run("R01", "results, no hint", { find: "c", filter: { a: 5, b: 3 }, sort: { _id: 1 } });
await run("R02", "results, hint a_1", { find: "c", filter: { a: 5, b: 3 }, sort: { _id: 1 }, hint: "a_1" });
await run("R03", "results, hint unconstrained tags_1", { find: "c", filter: { a: 5, b: 3 }, sort: { _id: 1 }, hint: "tags_1" });
await run("R04", "results, hint $natural", { find: "c", filter: { a: 5, b: 3 }, sort: { _id: 1 }, hint: { $natural: 1 } });

// ---- hint on find: errors ----
await run("X01", "unknown index name", find({ hint: "nope" }));
await run("X02", "unknown index key", find({ hint: { z: 1 } }));
await run("X03", "known key, other direction", find({ hint: { a: -1 } }));
await run("X04", "hint of type int", find({ hint: 5 }));
await run("X05", "hint of type bool", find({ hint: true }));
await run("X06", "hint of type array", find({ hint: ["a_1"] }));
await run("X07", "hint empty document", find({ hint: {} }));
await run("X08", "hint empty string", find({ hint: "" }));
await run("X09", "hint null", find({ hint: null }));
await run("X10", "non-natural hint with a $natural sort", { find: "c", filter: {}, sort: { $natural: 1 }, hint: "a_1" });
await run("X11", "unknown index name on a missing collection", { find: "missing", filter: {}, hint: "nope" });
await run("X12", "$natural with a value other than 1 or -1", find({ hint: { $natural: 2 } }));
await run("X13", "hint of type int on a missing collection", { find: "missing", filter: {}, hint: 5 });
await run("X14", "hint mixing $natural and a field", find({ hint: { $natural: 1, a: 1 } }));
await run("X15", "hint of type long", find({ hint: Long.fromNumber(5) }));
await run("X16", "hint of type double", find({ hint: 5.5 }));
await run("X17", "hint of type objectId", find({ hint: new ObjectId("000000000000000000000000") }));
await run("X18", "hint of type date", find({ hint: new Date(0) }));
await run("X19", "hint of type timestamp", find({ hint: new Timestamp({ t: 1, i: 1 }) }));
await run("X20", "hint of type binData", find({ hint: new Binary(new Uint8Array([1])) }));
await run("X21", "hint of type regex", find({ hint: new BSONRegExp("a", "") }));
await run("X22", "hint of type decimal", find({ hint: Decimal128.fromString("1") }));
await run("X23", "hint of type minKey", find({ hint: new MinKey() }));
await run("X24", "hint of type maxKey", find({ hint: new MaxKey() }));
await run("X25", "hint of type javascript", find({ hint: new Code("1") }));
await run("X26", "hint key with a non-numeric direction", find({ hint: { a: "hashed" } }));
await run("X27", "hint key with direction 1.0 as a double", find({ hint: { a: new Double(1) } }));

// ---- hint on other commands ----
await run("W01", "update, known hint", { update: "c", updates: [{ q: { a: 5, b: 3 }, u: { $set: { touched: 1 } }, multi: true, hint: "a_1" }] });
await run("W02", "update, unknown hint", { update: "c", updates: [{ q: { a: 5 }, u: { $set: { touched: 2 } }, hint: "nope" }] });
await run("W03", "delete, unknown hint", { delete: "c", deletes: [{ q: { a: -1 }, limit: 0, hint: "nope" }] });
await run("W04", "findAndModify, unknown hint", { findAndModify: "c", query: { a: 5 }, update: { $set: { touched: 3 } }, hint: "nope" });
await run("W05", "count, unknown hint", { count: "c", query: { a: 5 }, hint: "nope" });
await run("W06", "aggregate, unknown hint", { aggregate: "c", pipeline: [{ $match: { a: 5 } }], cursor: {}, hint: "nope" });
await run("W09", "update, hint of type int", { update: "c", updates: [{ q: { a: -1 }, u: { $set: { touched: 6 } }, hint: 5 }] });
await run("W10", "delete, hint of type int", { delete: "c", deletes: [{ q: { a: -1 }, limit: 0, hint: 5 }] });
await run("W11", "findAndModify, hint of type int", { findAndModify: "c", query: { a: -1 }, update: { $set: { touched: 7 } }, hint: 5 });
await run("W07", "explain update with a hint", explain({ update: "c", updates: [{ q: { a: 5, b: 3 }, u: { $set: { touched: 4 } }, hint: "a_1" }] }));
await run("W08", "explain delete with a hint", explain({ delete: "c", deletes: [{ q: { a: 5, b: 3 }, limit: 1, hint: "a_1" }] }));

// ---- explain: shapes and verbosities ----
await run("E01", "explain, _id point read", explain({ find: "c", filter: { _id: 7 } }));
await run("E02", "explain, no usable index", explain({ find: "c", filter: { b: 3 } }));
await run("E03", "explain, in-memory sort", explain({ find: "c", filter: {}, sort: { b: 1 }, limit: 2 }));
await run("E04", "explain, skip and limit", explain({ find: "c", filter: { a: 5 }, skip: 2, limit: 3 }));
await run("E05", "explain, multikey index", explain({ find: "c", filter: { tags: 2 } }));
await run("E06", "explain, $or", explain({ find: "c", filter: { $or: [{ a: 5 }, { tags: 4 }] } }));
await run("E07", "explain, executionStats", explain(find({}), "executionStats"));
await run("E08", "explain, allPlansExecution", explain(find({}), "allPlansExecution"));
await run("E09", "explain, unknown verbosity", explain(find({}), "loud"));
await run("E13", "explain, verbosity omitted", { explain: find({}) });
await run("E10", "explain findAndModify", explain({ findAndModify: "c", query: { a: 5 }, update: { $set: { touched: 5 } } }));

// ---- explain: a two-document collection with no index on the filtered field ----
await db.collection("small").drop().catch(() => {});
await db.collection("small").insertMany([{ _id: 1, a: 1 }, { _id: 2, a: 2 }]);
await run("E11", "explain, two documents, no index on the field", explain({ find: "small", filter: { a: 1 } }));
await run("E12", "explain, two documents, hint $natural", explain({ find: "small", filter: { a: 1 }, hint: { $natural: 1 } }));

await client.close();
await Deno.writeTextFile(out, JSON.stringify(results, null, 2) + "\n");
console.log(`wrote ${results.length} results to ${out}`);
