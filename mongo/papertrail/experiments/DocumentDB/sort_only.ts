// Experiment: does DocumentDB read an index for a sort when the filter bounds
// none of its fields, and what does it do with a sort in the reverse of an
// index's order? The shapes are the reads Axon's MongoDB extension sends (see
// the query planning RFC, "Workload: Axon").
//
// Sends raw commands and records each reply, or each error's code, codeName and
// message, as JSON. See README.md for how to run DocumentDB and this script.
//
//   deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
//     sort_only.ts results/<run>/sort_only.json

import { MongoClient, MongoServerError } from "mongodb";

const uri = Deno.env.get("DOCUMENTDB_URI") ??
  "mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false";
const out = Deno.args[0] ?? "sort_only.json";

const client = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
await client.connect();
const db = client.db("sort_only");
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

/** One line: the winning plan's stages, with each index scan's direction, or an error. */
function summarise(reply: any): string {
  if (reply?.error) return `ERROR ${reply.error.code} ${reply.error.codeName}: ${reply.error.errmsg}`;
  const plan = reply?.queryPlanner?.winningPlan;
  if (plan) {
    const stats = reply.executionStats;
    const counts = stats
      ? ` [returned ${stats.nReturned}, keys ${stats.totalKeysExamined}, docs ${stats.totalDocsExamined}]`
      : "";
    return stages(plan).join(" <- ") + counts;
  }
  return JSON.stringify(reply);
}

function stages(plan: any, acc: string[] = []): string[] {
  if (!plan || typeof plan !== "object") return acc;
  if (plan.stage) {
    const detail = plan.indexName ? `(${plan.indexName}${plan.direction ? ", " + plan.direction : ""})` : "";
    acc.push(plan.stage + detail);
  }
  if (plan.inputStage) stages(plan.inputStage, acc);
  for (const s of plan.inputStages ?? []) stages(s, acc);
  return acc;
}

// ---- data: 5,000 events shaped like Axon's, and its two event indexes ----
// 50 aggregates of 100 events each; timestamps are ISO-8601 strings, as Axon
// stores them, one millisecond apart. `tags` is an array so that one index is
// multikey.
await db.collection("events").drop().catch(() => {});
const docs = [];
for (let i = 0; i < 5000; i++) {
  const ts = new Date(Date.UTC(2026, 0, 1) + i).toISOString();
  docs.push({
    _id: i,
    aggregateIdentifier: `agg-${i % 50}`,
    sequenceNumber: Math.floor(i / 50),
    timestamp: ts,
    payloadType: `type-${i % 4}`,
    tags: [i % 3, i % 5],
  });
}
await db.collection("events").insertMany(docs);
await db.command({
  createIndexes: "events",
  indexes: [
    { key: { aggregateIdentifier: 1, sequenceNumber: 1 }, name: "uniqueAggregateIndex", unique: true },
    { key: { timestamp: 1, sequenceNumber: 1 }, name: "orderedEventStreamIndex" },
    { key: { tags: 1 }, name: "tags_1" },
  ],
});

const explain = (find: Record<string, unknown>) => ({
  explain: { find: "events", ...find },
  verbosity: "executionStats",
});

// ---- a sort whose fields no filter condition bounds ----
await run(
  "S01",
  "Axon's tail stream: no filter, sort equals orderedEventStreamIndex, batch size",
  explain({ filter: {}, sort: { timestamp: 1, sequenceNumber: 1 }, batchSize: 100 }),
);
await run(
  "S02",
  "Axon's tail token: no filter, sort by the index's first field, limit 1",
  explain({ filter: {}, sort: { timestamp: 1 }, limit: 1 }),
);
await run(
  "S03",
  "no filter, sort by the index's first field, no limit",
  explain({ filter: {}, sort: { timestamp: 1 } }),
);
await run(
  "S04",
  "filter on an unindexed field, sort equals orderedEventStreamIndex",
  explain({ filter: { payloadType: "type-1" }, sort: { timestamp: 1, sequenceNumber: 1 } }),
);
await run(
  "S05",
  "filter on an unindexed field, sort equals orderedEventStreamIndex, limit 1",
  explain({ filter: { payloadType: "type-1" }, sort: { timestamp: 1, sequenceNumber: 1 }, limit: 1 }),
);
await run("S06", "no filter, sort by a multikey index's field", explain({ filter: {}, sort: { tags: 1 } }));
await run(
  "S07",
  "no filter, sort by the index's second field only",
  explain({ filter: {}, sort: { sequenceNumber: 1 } }),
);
await run("S08", "no filter, sort by _id", explain({ filter: {}, sort: { _id: 1 }, limit: 1 }));

// ---- a sort in the reverse of an index's order ----
await run(
  "R01",
  "Axon's lastSequenceNumberFor: equality on the prefix, sort the next field descending, limit 1",
  explain({ filter: { aggregateIdentifier: "agg-7" }, sort: { sequenceNumber: -1 }, limit: 1 }),
);
await run(
  "R02",
  "Axon's snapshot read: as R01, no limit",
  explain({ filter: { aggregateIdentifier: "agg-7" }, sort: { sequenceNumber: -1 } }),
);
await run(
  "R03",
  "no filter, sort the reverse of orderedEventStreamIndex, limit 1",
  explain({ filter: {}, sort: { timestamp: -1, sequenceNumber: -1 }, limit: 1 }),
);
await run(
  "R04",
  "no filter, sort mixing directions, limit 1",
  explain({ filter: {}, sort: { timestamp: 1, sequenceNumber: -1 }, limit: 1 }),
);

// ---- the results themselves, so the order can be checked ----
await run("D01", "S02's read", { find: "events", filter: {}, sort: { timestamp: 1 }, limit: 1 });
await run("D02", "R01's read", {
  find: "events",
  filter: { aggregateIdentifier: "agg-7" },
  sort: { sequenceNumber: -1 },
  limit: 1,
});

await Deno.writeTextFile(out, JSON.stringify(results, null, 2) + "\n");
await client.close();
