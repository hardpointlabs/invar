// Pilot: hint and explain against DocumentDB local. Observations only.
import { MongoClient, MongoServerError } from "mongodb";
const client = new MongoClient("mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false&serverSelectionTimeoutMS=5000");
await client.connect();
const db = client.db("pilot");
const c = db.collection("c");
await c.drop().catch(() => {});
const docs = [];
for (let i = 0; i < 5000; i++) docs.push({ _id: i, a: i % 100, b: i % 7, tags: [i % 3, i % 5] });
await c.insertMany(docs);
await c.createIndex({ a: 1 }, { name: "a_1" });
await c.createIndex({ a: 1, b: -1 }, { name: "a_1_b_-1" });
await c.createIndex({ tags: 1 }, { name: "tags_1" });

function stages(plan: any, out: string[] = []): string[] {
  if (!plan || typeof plan !== "object") return out;
  if (plan.stage) out.push(plan.stage + (plan.indexName ? `(${plan.indexName})` : ""));
  for (const k of ["inputStage", "winningPlan"]) if (plan[k]) stages(plan[k], out);
  for (const k of ["inputStages"]) if (Array.isArray(plan[k])) plan[k].forEach((p: any) => stages(p, out));
  return out;
}
async function run(label: string, f: () => Promise<any>) {
  try {
    const r = await f();
    const wp = r?.queryPlanner?.winningPlan;
    console.log(`${label}: ${wp ? stages(wp).join(" <- ") : JSON.stringify(r)}`);
    return r;
  } catch (e) {
    const err = e as MongoServerError;
    console.log(`${label}: ERROR code=${err.code} codeName=${err.codeName} msg=${JSON.stringify(err.message)}`);
  }
}
await run("eq a, no hint", () => c.find({ a: 5 }).explain("queryPlanner"));
await run("eq a+b, no hint", () => c.find({ a: 5, b: 3 }).explain("queryPlanner"));
await run("hint by name a_1", () => c.find({ a: 5, b: 3 }).hint("a_1").explain("queryPlanner"));
await run("hint by key {a:1}", () => c.find({ a: 5, b: 3 }).hint({ a: 1 }).explain("queryPlanner"));
await run("hint index unrelated to filter", () => c.find({ b: 3 }).hint("a_1").explain("queryPlanner"));
await run("hint $natural", () => c.find({ a: 5 }).hint({ $natural: 1 }).explain("queryPlanner"));
await run("hint unknown name", () => c.find({ a: 5 }).hint("nope").toArray());
await run("hint unknown key", () => c.find({ a: 5 }).hint({ z: 1 }).toArray());
await run("hint wrong type", () => db.command({ find: "c", filter: { a: 5 }, hint: 5 }));
await run("multikey eq", () => c.find({ tags: 2 }).explain("queryPlanner"));
await run("sort a with range", () => c.find({ a: { $gte: 90 } }).sort({ a: 1 }).limit(3).explain("queryPlanner"));
console.log("--- full explain, hinted a_1, executionStats:");
console.log(JSON.stringify(await c.find({ a: 5, b: 3 }).hint("a_1").explain("executionStats"), null, 1));
await client.close();
