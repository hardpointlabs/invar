// Experiment: what `create` and `buildInfo` do, beyond the request and reply
// shapes in mongo/papertrail/research/05-core-command-specifications.md: a
// collection that exists already (made by `create`, by an insert, or by
// `createIndexes`), invalid names, each option the research lists, what a
// created collection looks like afterwards, and `buildInfo`'s reply. Also
// records what the Node driver's `createCollection`, `buildInfo` and
// `serverInfo` helpers send.
//
// Sends raw commands and records each reply, or each error's code, codeName and
// message, as canonical Extended JSON. See README.md for how to run DocumentDB
// and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     create_buildinfo.ts results/<run>/create_buildinfo.json

import { BSON, MongoClient, MongoServerError } from "mongodb";

const { EJSON } = BSON;

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "create_buildinfo.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000, monitorCommands: true });
await client.connect();
const DB = "create_exp";
const db = client.db(DB);
await db.dropDatabase();
await client.db("create_exp_new").dropDatabase();
const results: Record<string, unknown>[] = [];

// deno-lint-ignore no-explicit-any
async function run(id: string, about: string, command: Record<string, unknown>, on = db): Promise<any> {
  let reply: unknown;
  try {
    reply = await on.command(command, { promoteValues: false, promoteLongs: false });
  } catch (e) {
    const err = e as MongoServerError;
    reply = { error: { code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
  results.push({ id, about, command, reply });
  console.log(`${id}: ${EJSON.stringify(reply, { relaxed: false }).slice(0, 300)}`);
  return reply;
}

/** The commands the driver sends while `f` runs, without the fields it adds to every command. */
async function sent(id: string, about: string, f: () => Promise<unknown>) {
  const commands: unknown[] = [];
  // deno-lint-ignore no-explicit-any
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
    const err = e as MongoServerError;
    value = { error: { code: err.code, codeName: err.codeName, errmsg: err.message } };
  }
  client.off("commandStarted", listener);
  results.push({ id, about, sent: commands, value });
  console.log(`${id}: ${JSON.stringify(commands)} => ${EJSON.stringify(value, { relaxed: false }).slice(0, 300)}`);
}

/** The collection's entry in `listCollections`, or null. */
async function listed(id: string, name: string) {
  return await run(`${id}-list`, `listCollections entry for ${name}`, {
    listCollections: 1,
    filter: { name },
  });
}

// ---- create: the basics ----
await run("C01", "create a new collection", { create: "a" });
await listed("C01", "a");
await run("C01-find", "find on the new, empty collection", { find: "a", filter: {} });
await run("C01-indexes", "listIndexes on the new collection", { listIndexes: "a" });
await run("C02", "create the same collection again", { create: "a" });
await run("C03-insert", "insert into b, creating it", { insert: "b", documents: [{ _id: 1 }] });
await run("C03", "create a collection an insert made", { create: "b" });
await run("C04-createIndexes", "createIndexes on c, creating it", {
  createIndexes: "c",
  indexes: [{ key: { x: 1 }, name: "x_1" }],
});
await run("C04", "create a collection createIndexes made", { create: "c" });
await run("C05", "create in a database that doesn't exist", { create: "n" }, client.db("create_exp_new"));
await run("C05-listDatabases", "listDatabases after C05", { listDatabases: 1, nameOnly: true }, client.db("admin"));
await run("C06-insert", "insert into a after create", { insert: "a", documents: [{ _id: 1, v: 1 }] });
await run("C06-find", "find on a after the insert", { find: "a", filter: {} });
await run("C07-drop", "drop a", { drop: "a" });
await run("C07", "create a again after dropping it", { create: "a" });
await run("C07-find", "find on the recreated a", { find: "a", filter: {} });

// ---- create: names ----
await run("N01", "create: 1 (not a string)", { create: 1 });
await run("N02", "create: an empty name", { create: "" });
await run("N03", "a name with $", { create: "x$y" });
await run("N04", "a name starting with system.", { create: "system.foo" });
await run("N05", "a name with a dot", { create: "x.y" });
await run("N06", "a name starting with a dot", { create: ".x" });
await run("N07", "a name with a null byte", { create: "x\u0000y" });
await run("N08", "a 200-character name", { create: "n".repeat(200) });
await run("N09", "a 300-character name", { create: "n".repeat(300) });
await run("N10", "create: null", { create: null });
await run("N11", "a name with a space and unicode", { create: "a b é" });
await listed("N11", "a b é");

// ---- create: options ----
const opt = async (id: string, about: string, name: string, options: Record<string, unknown>) => {
  await run(id, about, { create: name, ...options });
  await listed(id, name);
};
await opt("O01", "capped with size", "o01", { capped: true, size: 4096 });
await opt("O02", "capped without size", "o02", { capped: true });
await opt("O03", "capped: false", "o03", { capped: false });
await opt("O04", "size without capped", "o04", { size: 4096 });
await opt("O05", "max with capped and size", "o05", { capped: true, size: 4096, max: 10 });
await opt("O06", "validator", "o06", { validator: { x: { $type: "int" } } });
await run("O06-insert", "insert a document the validator refuses", { insert: "o06", documents: [{ x: "s" }] });
await opt("O07", "validator {}", "o07", { validator: {} });
await opt("O08", "validationLevel and validationAction alone", "o08", {
  validationLevel: "strict",
  validationAction: "error",
});
await opt("O09", "validationLevel off", "o09", { validationLevel: "off" });
await opt("O10", "storageEngine {}", "o10", { storageEngine: {} });
await opt("O11", "indexOptionDefaults {}", "o11", { indexOptionDefaults: {} });
await opt("O12", "a view: viewOn and pipeline", "o12", { viewOn: "b", pipeline: [{ $match: {} }] });
await run("O12-find", "find on the view", { find: "o12", filter: {} });
await run("O12-insert", "insert into the view", { insert: "o12", documents: [{ _id: 2 }] });
await opt("O13", "viewOn without pipeline", "o13", { viewOn: "b" });
await opt("O14", "pipeline without viewOn", "o14", { pipeline: [] });
await opt("O15", "collation", "o15", { collation: { locale: "en" } });
await opt("O16", "collation simple", "o16", { collation: { locale: "simple" } });
await opt("O17", "timeseries", "o17", { timeseries: { timeField: "t" } });
await opt("O18", "expireAfterSeconds alone", "o18", { expireAfterSeconds: 60 });
await opt("O19", "clusteredIndex", "o19", { clusteredIndex: { key: { _id: 1 }, unique: true } });
await opt("O20", "changeStreamPreAndPostImages", "o20", { changeStreamPreAndPostImages: { enabled: true } });
await opt("O21", "encryptedFields", "o21", { encryptedFields: { fields: [] } });
await opt("O22", "writeConcern", "o22", { writeConcern: { w: 1 } });
await opt("O23", "comment", "o23", { comment: "hello" });
await opt("O24", "an unknown field", "o24", { bogus: 1 });
await opt("O25", "capped: 'yes' (wrong type)", "o25", { capped: "yes" });
await opt("O26", "validator: 1 (wrong type)", "o26", { validator: 1 });
await opt("O27", "idIndex", "o27", { idIndex: { key: { _id: 1 }, name: "_id_" } });
await opt("O28", "autoIndexId false", "o28", { autoIndexId: false });
await opt("O29", "flags", "o29", { flags: 1 });
await opt("O30", "maxTimeMS", "o30", { maxTimeMS: 1000 });

// ---- create: a collection that exists, with options ----
await run("E01", "create the existing a with capped", { create: "a", capped: true, size: 4096 });
await run("E02", "create the existing o01 (capped) with the same options", {
  create: "o01",
  capped: true,
  size: 4096,
});
await run("E03", "create the existing o01 (capped) without options", { create: "o01" });
await run("E04", "create the existing a with a validator", { create: "a", validator: {} });
await run("E05", "create over the view o12", { create: "o12" });

// ---- the driver ----
// The helper resolves to a Collection object: record its name.
const named = (c: { collectionName: string }) => ({ collectionName: c.collectionName });
await sent("D01", "createCollection('d1')", () => db.createCollection("d1").then(named));
await sent("D02", "createCollection('d1') again", () => db.createCollection("d1").then(named));
await sent(
  "D03",
  "createCollection('d3', {capped: true, size: 4096})",
  () => db.createCollection("d3", { capped: true, size: 4096 }).then(named),
);

// ---- buildInfo ----
const admin = client.db("admin");
await run("B01", "buildInfo on admin", { buildInfo: 1 }, admin);
await run("B02", "buildInfo on another database", { buildInfo: 1 });
await run("B03", "buildinfo, lower case", { buildinfo: 1 }, admin);
await run("B04", "buildInfo: 0", { buildInfo: 0 }, admin);
await run("B05", "buildInfo with an unknown field", { buildInfo: 1, bogus: 1 }, admin);
await run("B06", "buildInfo: 'x'", { buildInfo: "x" }, admin);
await run("B07", "hello, for its version fields", { hello: 1 }, admin);
await sent("B08", "admin().buildInfo()", () => admin.admin().buildInfo());
await sent("B09", "admin().serverInfo()", () => admin.admin().serverInfo());

await Deno.writeTextFile(out, EJSON.stringify(results, undefined, 2, { relaxed: false }) + "\n");
await client.close();
console.log(`wrote ${results.length} cases to ${out}`);
