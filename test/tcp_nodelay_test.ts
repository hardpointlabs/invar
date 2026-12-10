// Replies must not be held back by Nagle's algorithm (#209).
//
// The listener writes and flushes each reply on its own. Without TCP_NODELAY
// on the accepted socket, a second reply written while the first is still
// unacknowledged sits in the kernel until the client ACKs, and clients delay
// that ACK (40 ms on Linux). Two pipelined commands then take ~40 ms instead
// of well under a millisecond, which stalls any client that shares one
// connection between callers (BullMQ's Queue and Worker do, by default).
import { assert } from "@std/assert";

const HOST = "localhost";
const PORT = 6379;

// Far above a loopback round trip, far below a delayed-ACK stall.
const MAX_ROUND_TRIP_MS = 20;
const ROUNDS = 10;

/** Sends `PING` twice in one write and waits for both `+PONG` replies. */
async function pipelinedPings(conn: Deno.TcpConn): Promise<number> {
  const request = new TextEncoder().encode(
    "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n",
  );
  const expected = "+PONG\r\n+PONG\r\n";
  const start = performance.now();
  await conn.write(request);
  let received = "";
  const buf = new Uint8Array(64);
  while (received.length < expected.length) {
    const n = await conn.read(buf);
    if (n === null) throw new Error("connection closed");
    received += new TextDecoder().decode(buf.subarray(0, n));
  }
  const elapsed = performance.now() - start;
  assert(
    received === expected,
    `unexpected replies: ${JSON.stringify(received)}`,
  );
  return elapsed;
}

Deno.test("pipelined replies are not delayed by Nagle's algorithm", async () => {
  const conn = await Deno.connect({ hostname: HOST, port: PORT });
  try {
    const timings: number[] = [];
    for (let i = 0; i < ROUNDS; i++) {
      timings.push(await pipelinedPings(conn));
    }
    const slowest = Math.max(...timings);
    assert(
      slowest < MAX_ROUND_TRIP_MS,
      `two pipelined PINGs took up to ${slowest.toFixed(1)} ms ` +
        `(rounds: ${timings.map((t) => t.toFixed(1)).join(", ")} ms)`,
    );
  } finally {
    conn.close();
  }
});
