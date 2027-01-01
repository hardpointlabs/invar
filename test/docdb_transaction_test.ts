// docdb transactions, through the official MongoDB driver, against the docdb
// daemon run-tests.sh starts on :27017 (transactions RFC, "Testing").
//
// Each test uses a database of its own, so tests don't see each other's data.
import { ClientSession, Db, Long, MongoClient, MongoServerError } from "mongodb";
import { assert, assertEquals, assertRejects } from "@std/assert";

const URI = "mongodb://localhost:27017/?directConnection=true&serverSelectionTimeoutMS=5000";

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

// deno-lint-ignore no-explicit-any
type Doc = any;

const DUPLICATE_KEY = 11000;
const NO_SUCH_TRANSACTION = 251;
const NOT_SUPPORTED = 263;
const WRITE_CONFLICT = 112;

let dbCounter = 0;

function test(name: string, fn: (db: Db, client: MongoClient) => Promise<void>) {
  Deno.test({
    name: `docdb transactions: ${name}`,
    ...opts,
    fn: async () => {
      const client = new MongoClient(URI);
      try {
        await client.connect();
        const db = `tx${Date.now()}_${Math.floor(Math.random() * 1e9)}_${dbCounter++}`;
        await fn(client.db(db), client);
      } finally {
        await client.close();
      }
    },
  });
}

/** Runs `fn`, which must fail with `code` and carry `label`, if one is given. */
async function fails(fn: () => Promise<unknown>, code: number, label?: string) {
  const e = await assertRejects(fn, MongoServerError);
  assertEquals(e.code, code, e.message);
  assertEquals(e.hasErrorLabel("TransientTransactionError"), label === "TransientTransactionError", e.message);
}

const TRANSIENT = "TransientTransactionError";

async function balances(db: Db, session?: ClientSession): Promise<number[]> {
  return (await db.collection<Doc>("accounts").find({}, { session, sort: { _id: 1 } }).toArray())
    .map((d) => d.balance);
}

test("commits every write at once, across collections", async (db, client) => {
  const accounts = db.collection<Doc>("accounts");
  await accounts.createIndex({ balance: 1 });
  await accounts.insertMany([{ _id: "a", balance: 100 }, { _id: "b", balance: 0 }]);
  await client.withSession(async (session) => {
    session.startTransaction();
    await accounts.updateOne({ _id: "a" }, { $set: { balance: 70 } }, { session });
    const after = await accounts.findOneAndUpdate({ _id: "b" }, { $set: { balance: 30 } }, {
      session,
      returnDocument: "after",
    });
    assertEquals(after, { _id: "b", balance: 30 });
    await db.collection<Doc>("log").insertOne({ _id: 1, moved: 30 }, { session });
    await accounts.deleteOne({ _id: "nobody" }, { session });

    // It sees its writes, through indexes too; nobody else does.
    assertEquals(await balances(db, session), [70, 30]);
    assertEquals(await accounts.countDocuments({ balance: { $lt: 50 } }, { session }), 1);
    assertEquals(await accounts.distinct("balance", {}, { session }), [30, 70]);
    assertEquals(await balances(db), [100, 0]);
    assertEquals(await db.collection("log").countDocuments(), 0);

    await session.commitTransaction();
    assertEquals(await balances(db), [70, 30]);
    assertEquals(await db.collection("log").countDocuments(), 1);
    // The driver sends a commit again if asked to.
    await session.commitTransaction();
  });
});

test("an aborted transaction leaves nothing", async (db, client) => {
  const accounts = db.collection<Doc>("accounts");
  await accounts.insertOne({ _id: "a", balance: 1 });
  await client.withSession(async (session) => {
    session.startTransaction();
    await accounts.updateOne({ _id: "a" }, { $set: { balance: 2 } }, { session });
    await db.collection<Doc>("new").insertOne({ _id: 1 }, { session });
    await session.abortTransaction();
    assertEquals(await balances(db), [1]);
    assertEquals((await db.listCollections().toArray()).map((c) => c.name), ["accounts"]);

    // The session can go on with another.
    session.startTransaction();
    await accounts.updateOne({ _id: "a" }, { $set: { balance: 3 } }, { session });
    await session.commitTransaction();
    assertEquals(await balances(db), [3]);
  });
});

test("a cursor pages in the transaction's snapshot", async (db, client) => {
  const items = db.collection<Doc>("items");
  const docs = Array.from({ length: 25 }, (_, _id) => ({ _id, v: 0 }));
  await items.insertMany(docs);
  await client.withSession(async (session) => {
    session.startTransaction();
    const cursor = items.find({}, { session, batchSize: 10 });
    const seen = [await cursor.next()];
    await items.updateMany({}, { $set: { v: 1 } });
    for await (const d of cursor) seen.push(d);
    assertEquals(seen, docs);
    await session.abortTransaction();
  });
});

test("a conflict fails the commit, with what the driver retries on", async (db, client) => {
  const accounts = db.collection<Doc>("accounts");
  await accounts.insertOne({ _id: "a", balance: 0 });
  const [one, two] = [client.startSession(), client.startSession()];
  for (const [session, balance] of [[one, 1], [two, 2]] as const) {
    session.startTransaction();
    await accounts.updateOne({ _id: "a" }, { $set: { balance } }, { session });
  }
  await two.commitTransaction();
  await fails(() => one.commitTransaction(), WRITE_CONFLICT, TRANSIENT);
  assertEquals(await balances(db), [2]);
  await one.endSession();
  await two.endSession();
});

test("withTransaction retries until every change is in", async (db, client) => {
  const accounts = db.collection<Doc>("accounts");
  await accounts.insertOne({ _id: "a", balance: 0 });
  let runs = 0;
  await Promise.all(Array.from({ length: 6 }, () =>
    client.withSession(async (session) => {
      for (let i = 0; i < 5; i++) {
        await session.withTransaction(async () => {
          runs++;
          const { balance } = (await accounts.findOne({ _id: "a" }, { session }))!;
          await accounts.updateOne({ _id: "a" }, { $set: { balance: balance + 1 } }, { session });
        });
      }
    })));
  assertEquals(await balances(db), [30]);
  assert(runs > 30, "nothing ever conflicted");
});

test("an error aborts the transaction", async (db, client) => {
  const accounts = db.collection<Doc>("accounts");
  await accounts.insertOne({ _id: "a", balance: 0 });
  await client.withSession(async (session) => {
    session.startTransaction();
    await accounts.insertOne({ _id: "b", balance: 0 }, { session });
    await fails(() => accounts.insertOne({ _id: "a" }, { session }), DUPLICATE_KEY);
    await fails(() => accounts.findOne({}, { session }), NO_SUCH_TRANSACTION, TRANSIENT);
    await session.abortTransaction();

    session.startTransaction();
    await accounts.insertOne({ _id: "b", balance: 0 }, { session });
    await fails(() => accounts.createIndex({ balance: 1 }, { session }), NOT_SUPPORTED);
    await fails(() => session.commitTransaction(), NO_SUCH_TRANSACTION, TRANSIENT);
    assertEquals(await balances(db), [0]);
  });
});

test("accepts a write concern on writes and commits", async (db, client) => {
  const log = db.collection<Doc>("log");
  await log.insertOne({ _id: 1 }, { writeConcern: { j: true } });
  await log.updateOne({ _id: 1 }, { $set: { v: 1 } }, { writeConcern: { w: "majority", wtimeoutMS: 5000 } });
  await client.withSession(async (session) => {
    session.startTransaction({ writeConcern: { w: "majority" } });
    await log.insertOne({ _id: 2 }, { session });
    await session.commitTransaction();
  });
  assertEquals(await log.countDocuments(), 2);
});

test("$inc on a counter orders concurrent transactions", async (db, client) => {
  // As plume does: each transaction first bumps a counter, and then uses what it read.
  const counters = db.collection<Doc>("counters");
  const log = db.collection<Doc>("log");
  await counters.insertOne({ _id: "account", transactions: Long.fromNumber(0) });
  const bump = (session: ClientSession) =>
    counters.findOneAndUpdate({ _id: "account" }, { $inc: { transactions: Long.fromNumber(1) } }, {
      session,
      returnDocument: "after",
    });

  await Promise.all(Array.from({ length: 5 }, () =>
    client.withSession(async (session) => {
      for (let i = 0; i < 4; i++) {
        await session.withTransaction(async () => {
          const counter = await bump(session);
          // A number used twice would be a duplicate key.
          await log.insertOne({ _id: counter!.transactions }, { session });
        });
      }
    })));
  assertEquals((await counters.findOne({}))!.transactions, 20);
  assertEquals(
    (await log.find({}, { sort: { _id: 1 } }).toArray()).map((d) => d._id),
    Array.from({ length: 20 }, (_, i) => i + 1),
  );

  // Within one transaction it adds to its own writes, and an abort undoes it.
  await client.withSession(async (session) => {
    session.startTransaction();
    await bump(session);
    assertEquals((await bump(session))!.transactions, 22);
    await session.abortTransaction();
  });
  assertEquals((await counters.findOne({}))!.transactions, 20);
});
