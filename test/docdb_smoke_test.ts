// docdb smoke test: the official MongoDB driver connects to an Invar process
// started with --docdb-addr (run-tests.sh starts one on port 27017).
//
// Only the handshake and `ping` are implemented so far, so this checks that a
// driver can connect, that the server describes itself as a writable
// standalone, and that errors come back in the shape the driver expects.
import { MongoClient, MongoServerError } from "mongodb";
import { assert, assertEquals, assertRejects } from "@std/assert";

const HOST = "localhost";
const PORT = 27017;
const URI = `mongodb://${HOST}:${PORT}/?directConnection=true&serverSelectionTimeoutMS=5000`;

async function withClient(
  options: ConstructorParameters<typeof MongoClient>[1],
  fn: (client: MongoClient) => Promise<void>,
) {
  const client = new MongoClient(URI, options);
  try {
    await client.connect();
    await fn(client);
  } finally {
    await client.close();
  }
}

async function checkServer(client: MongoClient) {
  const admin = client.db("admin");

  assertEquals(await admin.command({ ping: 1 }), { ok: 1 });
  // Commands run against any database.
  assertEquals(await client.db("app").command({ ping: 1 }), { ok: 1 });

  const hello = await admin.command({ hello: 1 });
  assertEquals(hello.ok, 1);
  assertEquals(hello.isWritablePrimary, true);
  assert(hello.maxWireVersion >= 8, `maxWireVersion ${hello.maxWireVersion}`);
  assertEquals(hello.maxBsonObjectSize, 16 * 1024 * 1024);
  assertEquals(hello.maxMessageSizeBytes, 48_000_000);
  assertEquals(hello.maxWriteBatchSize, 100_000);
  assert(hello.localTime instanceof Date);
  assertEquals(typeof hello.connectionId, "number");

  const isMaster = await admin.command({ isMaster: 1 });
  assertEquals(isMaster.ismaster, true);

  const err = await assertRejects(
    () => admin.command({ noSuchCommand: 1 }),
    MongoServerError,
  );
  assertEquals(err.code, 59);
  assertEquals(err.codeName, "CommandNotFound");
  assertEquals(err.errmsg, "no such command: 'noSuchCommand'");

  // The connection is still usable after a command error.
  assertEquals(await admin.command({ ping: 1 }), { ok: 1 });
}

// The driver's monitor keeps timers and sockets alive across the test body.
const opts = { sanitizeOps: false, sanitizeResources: false };

Deno.test({
  name: "docdb: driver connects with the legacy (OP_QUERY) handshake",
  ...opts,
  fn: () => withClient({}, checkServer),
});

Deno.test({
  name: "docdb: driver connects with the OP_MSG hello handshake",
  ...opts,
  // Declaring a server API version makes the driver send its first `hello`
  // as OP_MSG instead of OP_QUERY.
  fn: () => withClient({ serverApi: { version: "1" } }, checkServer),
});

Deno.test({
  name: "docdb: many concurrent connections",
  ...opts,
  fn: () =>
    withClient({ maxPoolSize: 20, minPoolSize: 20 }, async (client) => {
      const admin = client.db("admin");
      const replies = await Promise.all(
        Array.from({ length: 200 }, () => admin.command({ ping: 1 })),
      );
      assertEquals(replies.length, 200);
      assert(replies.every((r) => r.ok === 1));
    }),
});
