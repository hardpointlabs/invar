// Experiment: what the server does with `writeConcern`, beyond its fields and
// the shape of `writeConcernError` in mongo/papertrail/research (05, "Write
// concern field"; 06, 3.3): which values of `w`, `j` and `wtimeout` it
// accepts, whether a refused one leaves the write undone, and what it does on
// commands in a transaction and on `commitTransaction`.
//
// Sends raw commands and records each reply, or each error's code, codeName and
// message, as canonical Extended JSON. See README.md for how to run DocumentDB
// and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     write_concern.ts results/<run>/write_concern.json

import { BSON, MongoClient, MongoServerError, WriteConcernSettings } from "mongodb";

const { EJSON } = BSON;

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "write_concern.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000, monitorCommands: true });
await client.connect();
const db = client.db("write_concern_exp");
await db.dropDatabase();
await db.command({ create: "c" });
const results: Record<string, unknown>[] = [];

async function run(id: string, command: Record<string, unknown>, on = db) {
  let reply: unknown;
  try {
    reply = await on.command(command, { promoteValues: false, promoteLongs: false });
  } catch (e) {
    // A writeConcernError in an `ok: 1` reply is thrown by the driver too.
    const err = e as MongoServerError;
    reply = {
      error: {
        name: err.name,
        code: err.code,
        codeName: err.codeName,
        errmsg: err.message,
        errorLabels: err.errorLabels,
      },
      response: err.errorResponse,
    };
  }
  results.push({ id, command, reply });
  console.log(`${id}: ${EJSON.stringify(command.writeConcern)} => ${EJSON.stringify(reply).slice(0, 330)}`);
}

// ---- each value, on an insert; then whether the document is there ----
const CONCERNS: [string, unknown][] = [
  ["W01", {}],
  ["W02", { w: 0 }],
  ["W03", { w: 1 }],
  ["W04", { w: "majority" }],
  ["W05", { w: 2 }],
  ["W06", { w: 50 }],
  ["W07", { w: 51 }],
  ["W08", { w: -1 }],
  ["W09", { w: "someTag" }],
  ["W10", { w: { dc: 1 } }],
  ["W11", { w: true }],
  ["W12", { w: null }],
  ["J01", { j: true }],
  ["J02", { j: false }],
  ["J03", { j: 1 }],
  ["J04", { j: "yes" }],
  ["J05", { w: "majority", j: false }],
  ["J06", { w: 0, j: true }],
  ["T01", { w: "majority", wtimeout: 5000 }],
  ["T02", { w: 1, wtimeout: 0 }],
  ["T03", { w: 1, wtimeout: -1 }],
  ["T04", { w: 1, wtimeout: "soon" }],
  ["T05", { w: 2, wtimeout: 100 }],
  ["T06", { w: 1, wtimeout: 1.5 }],
  ["X01", "majority"],
  ["X02", null],
  ["X03", { w: 1, bogus: 1 }],
];
for (const [id, writeConcern] of CONCERNS) {
  await run(id, { insert: "c", documents: [{ _id: id }], writeConcern });
  await run(`${id}-there`, { count: "c", query: { _id: id } });
}

// ---- other commands ----
const bad = { w: "someTag", j: "yes" };
await run("C01", { update: "c", updates: [{ q: { _id: "W03" }, u: { $set: { v: 1 } } }], writeConcern: bad });
await run("C02", { delete: "c", deletes: [{ q: { _id: "none" }, limit: 1 }], writeConcern: bad });
await run("C03", { findAndModify: "c", query: { _id: "W03" }, update: { $set: { v: 2 } }, writeConcern: bad });
await run("C04", { create: "made", writeConcern: bad });
await run("C05", { find: "c", filter: { _id: "W03" }, writeConcern: { w: 1 } });
await run("C06", { insert: "c", documents: [{ _id: "W03" }], writeConcern: { w: "majority", j: true } });

// ---- transactions ----
// The driver replaces transaction fields it finds in a raw command, so these
// go through its sessions. What it sent for the commit is recorded.
async function transaction(id: string, onWrite: unknown, onCommit?: WriteConcernSettings) {
  let sent: unknown;
  // deno-lint-ignore no-explicit-any
  const listener = (ev: any) => {
    if (ev.commandName === "commitTransaction") sent = ev.command.writeConcern ?? null;
  };
  client.on("commandStarted", listener);
  const session = client.startSession();
  let reply: unknown = "committed";
  try {
    session.startTransaction(onCommit ? { writeConcern: onCommit } : {});
    const insert: Record<string, unknown> = { insert: "c", documents: [{ _id: id }] };
    if (onWrite !== undefined) insert.writeConcern = onWrite;
    await db.command(insert, { session });
    await session.commitTransaction();
  } catch (e) {
    const err = e as MongoServerError;
    reply = { error: { name: err.name, code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
  await session.endSession();
  client.off("commandStarted", listener);
  results.push({ id, insertWriteConcern: onWrite ?? null, commitWriteConcern: sent, reply });
  console.log(`${id}: commit sent ${EJSON.stringify(sent)} => ${EJSON.stringify(reply)}`);
  await run(`${id}-there`, { count: "c", query: { _id: id } });
}
await transaction("TX1", undefined);
await transaction("TX2", undefined, { w: "majority", j: true });
await transaction("TX3", { j: true });
await transaction("TX4", undefined, { w: 2, wtimeoutMS: 100 });

await Deno.writeTextFile(out, EJSON.stringify(results, undefined, 2, { relaxed: false }) + "\n");
await client.close();
