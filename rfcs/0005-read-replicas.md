# Read replicas

Status: Draft

Authors:

* Chris Mowforth


# Summary

RFC 0004 introduced followers: Invar processes that open a store read-only, serve no clients and wait to be
promoted to writer. This RFC turns every follower into a read replica. A follower starts the listeners configured
with `--redis-addr` and `--http-addr`, serves reads, rejects writes, and reports ready as soon as its reader is open.
Any follower can still be promoted. While a promotion is in progress, its clients' requests are held rather than
failed, and they continue against the new writer as soon as it is open. Connections waiting in a blocking command are
the exception: they are told to reconnect. The result is that one process can serve reads for its whole life and
become the writer with a pause, not an outage, for the clients already connected to it.

Replicas need a consistent view of the store for any command that reads more than one physical key, which is most
commands. SlateDB 0.18 does not offer that to readers. An open upstream pull request adds it, and until a release
includes it, Invar builds against a fork of SlateDB with that change applied (see *Consistent reads*).

This RFC changes some rules set by RFC 0004; see *Changes to RFC 0004*.

# Motivation

* **Read capacity.** One writer serves every read today. Replicas add read capacity without changing the
  single-writer model, and without copying data: every replica reads the same object storage.
* **Promotion without dropping clients.** Under RFC 0004 a follower serves no one, so promoting it moves clients from
  the old writer to the new one by disconnecting them. If the process being promoted already holds client
  connections, they only need to wait while the store is reopened as writer.
* **One kind of standby process.** A process that can serve reads now and take writes later is simpler to run than
  separate standby and replica roles.

## Out of scope

* **What happens if promotion fails or hangs.** Requests held during a promotion wait for it to finish. If the writer
  never opens, the process fails loudly or hangs, and detecting that and replacing the process is the orchestrator's
  job.
* **Routing reads and writes.** Invar reports its role; sending writes only to the writer and reads to replicas is the
  deployment's job (see *Routing*).
* **Read-your-writes across processes.** A replica sees a write only once the writer has made it durable and the
  replica has next refreshed. A client that writes to the writer and then reads from a replica may not see its write.
* **Automatic failover.** Nothing here detects a failed writer or chooses a follower to promote.

# Guide Implementation

## Roles

| Role | Store opened as | Clients | `/readyz` |
|---|---|---|---|
| **Starting** | not yet | none | 503 |
| **Follower** | `DbReader` | reads served; writes rejected | 200 |
| **Promoting** | `DbReader` closing, then `Db` opening | connections held; requests paused | 503 |
| **Writer** | `Db` | served normally | 200 |
| **Stopping** | `Db`, closing | as today | 503 |
| **Fenced** | `Db`, fenced | as today | 503 |

`/readyz` means "ready to serve clients in the role this process is currently in", so a follower is ready once its
reader is open, and a process that is being promoted is not. `GET /role` reports the role, now including `promoting`.

## What a follower serves

A follower starts the same listeners a writer would (`--redis-addr`, and `--http-addr` when set), once its reader is
open. On those listeners:

* **Reads** are served from the replica's view of the store.
* **Writes** fail with `-READONLY You can't write against a read only replica.`, the error Redis replicas return. This
  includes Lua scripts (`EVAL`, `EVALSHA`), which Invar treats as writes, and blocking commands that write, such as
  `BZPOPMIN`.
* **`WATCH`** fails with an error. On a replica it could never detect a change made by the writer, so a transaction
  guarded by it would be unsafe after a promotion, and the only reason to use it is to make a later write
  conditional.
* **`WAIT` and `WAITAOF`** fail with an error: a replica has no writes of its own to wait for.
* **Blocking reads** (`XREAD` with `BLOCK`) fail with an error. A writer wakes blocked readers when it writes; a
  replica learns about new data only when it refreshes, and has no way to be woken.
* **Pub/Sub** is unchanged and local to the process, as it is on a writer. Messages published on the writer do not
  reach subscribers on a replica (see *Unresolved Questions*).

Session state (`SELECT`, `HELLO`, `CLIENT SETNAME`, subscriptions) belongs to the connection and is unaffected by
the role.

## Promotion

`POST /promote` on a follower, as in RFC 0004, but the follower's clients stay connected:

1. The role becomes Promoting and `/readyz` turns 503.
2. Commands already running finish against the reader. New commands from any connection wait; they are not rejected.
   Connections stay open and keep being read, so pipelined requests queue behind the first one waiting.
3. Any connection blocked in a command gets an error reply and is closed (see *Blocking connections*).
4. Once nothing is running against it, the reader closes and the store opens as writer.
5. The role becomes Writer and `/readyz` turns 200. Waiting commands run, in order per connection, against the
   writer, which now accepts writes.

Clients see a pause as long as steps 2 to 5, typically the time to open the writer. Nothing is replayed: every command
runs exactly once, either before the switch against the reader or after it against the writer. Waiting commands
include writes that would have been rejected a moment earlier; they now succeed, which is the point of holding them.

RFC 0004's rules for the orchestrator still apply: promote only once the previous writer has exited, and do not restart
it afterwards. Promotion fences any process still writing.

Other followers are not affected by a promotion. They read the store, not a particular writer, and keep serving reads
throughout.

## Blocking connections

A connection waiting in a blocking command cannot be paused: the command has already started, and could wait far
longer than any promotion. At step 3 such a connection gets an error reply for the blocked command and is closed, and
the client reconnects. With the rules above, a follower has no blocking commands to run (blocking writes are rejected,
and so is `XREAD` with `BLOCK`), so in practice this rule only applies if a later change lets followers block.

## Routing

Because a follower is ready, a deployment that sends all traffic to every ready process would send writes to replicas,
which reject them. Writes have to go only to the writer. To let a load balancer or service discovery tell the two
apart with a probe, the probe listener adds `GET /readyz?role=writer`, which returns 200 only while the process is the
writer. `/readyz` with no parameter keeps its meaning.

## Example: one writer and two replicas

Start three processes with `--follower` and the same store. All three become ready and serve reads. The orchestrator
promotes one; for a moment its clients pause, then it accepts writes. Writes are routed to whichever process passes
`/readyz?role=writer`, reads to all three. For a rolling update, start a new follower on the new release, stop the old
writer gracefully (RFC 0004), and promote a follower; then replace the remaining followers one at a time.

# Reference Implementation

## Consistent reads

Every Invar command reads through a transaction, and today every transaction sees a single snapshot of the store.
Most commands read several physical keys: a hash's sentinel and its fields, a list's nodes, a namespace lookup from RFC
0001, everything inside `MULTI` or Lua. A command that read some keys before a change and some after could return
data that never existed together, or follow a list link to a node that has since been removed.

A `DbReader` refreshes its view in the background, and in SlateDB 0.18.1 it offers only `get` and `scan`: there is no
snapshot, and `ReadOptions` cannot pin a read to a sequence number. A replica's reads would therefore not be
consistent. This RFC requires a consistent snapshot on `DbReader`, with the same guarantee `Db::snapshot` gives a
writer: every read through it sees the store as of one point, regardless of refreshes that happen meanwhile. Replicas
must not serve reads without it.

### `DbReader::snapshot`

An open SlateDB pull request, [slatedb#2162](https://github.com/slatedb/slatedb/pull/2162), adds exactly this:

* `DbReader::snapshot()` returns an `Arc<DbReaderSnapshot>`, which implements `DbReadOps` (`get`, `scan` and their
  variants).
* A snapshot holds the reader's state as it was when taken (manifest and replayed WAL), so reads through it are
  unaffected by later polls and refreshes.
* In `ManagedCheckpoint` mode, the reader keeps the checkpoint a live snapshot reads from until the snapshot is
  dropped, so the writer's garbage collector cannot delete objects the snapshot still needs.

Invar uses only that public API: one reader snapshot per transaction, taken in `begin` and dropped when the
transaction ends. A command's snapshot lives for the length of the command, so the checkpoints it keeps alive are
short-lived.

### Vendoring until it is released

The pull request has no release date. Until a SlateDB release includes it, Invar builds against a fork:

* **Branch:** SlateDB's `v0.18.1` tag with the pull request's two commits applied. They apply to the tag without
  conflicts, and SlateDB's reader tests (including the pull request's seven snapshot tests) pass on the result.
* **Dependency:** a `[patch.crates-io]` section in the workspace `Cargo.toml`, pinned to a commit of the fork, covering
  every SlateDB crate Invar resolves (`slatedb`, `slatedb-common`, `slatedb-txn-obj`). They must all come from the same
  tree: Invar passes `slatedb-common` types to `slatedb`, so mixing a patched `slatedb` with the published
  `slatedb-common` would not compile. Invar is not published to crates.io, so a patch section is allowed.
* **Upgrades:** moving to a newer SlateDB release while the pull request is still open means re-applying its commits
  to the new tag.
* **Exit:** once a release includes `DbReader::snapshot`, the patch section is removed and the dependency points at
  that release. If the API changes before merging, only the reader store's `begin` is affected, because nothing else
  in Invar uses it.

The pull request duplicates some of the existing snapshot manager's logic in its new reader snapshot manager. That
is a matter for its review upstream; the fork carries it unchanged so that Invar's dependency matches what upstream
merges as closely as possible.

## Store indirection

Clients hold a `RedisStore` for the life of the listener. A follower's listener is given a store handle whose
backing store can be replaced during promotion:

* Its backing store is first a reader store, then the writer `SlateDb`.
* Each transaction holds a shared lock on the handle from `begin` until it commits or is dropped. Promotion takes the
  lock exclusively, which waits for running transactions to finish and makes new `begin` calls wait until it is
  released. A fair lock (as `tokio::sync::RwLock` is) stops a steady stream of reads from delaying promotion forever.
* A writer started without `--follower` gets the same handle with a writer behind it and is never swapped, so
  everything above the `kv` crate sees one store type.

## The reader store

The reader store implements `KeyValueStore` over `DbReader`. `begin` takes a reader snapshot (see *Consistent reads*)
for the transaction's reads. `begin` with `mutating = true` returns `Error::ReadOnly`, and so do `set` and `delete` on
its transactions, as a backstop for transactions opened as non-mutating. `destroy` and `drop_prefix` (`FLUSHALL`,
`FLUSHDB`) return `Error::ReadOnly`. `await_until` returns an error. `Error::ReadOnly` is a new `kv` error variant,
which the RESP and HTTP layers map to `-READONLY`.

`WATCH`, `WAIT`, `WAITAOF` and blocking reads are refused in the command layer on followers, before they reach the
store.

## Promotion

`POST /promote` (RFC 0004) sets the role to Promoting, then:

1. closes every connection blocked in a command, after replying with an error;
2. takes the store handle's exclusive lock, which waits for running transactions;
3. closes the reader, opens the writer, and puts it behind the handle;
4. sets the role to Writer and releases the lock.

If opening the writer fails, the process logs the error and stays in Promoting with requests waiting. Per *Out of
scope*, recovering from that is left to the orchestrator.

## Readiness

* A follower sets its role to Follower, and `/readyz` to 200, once its reader is open and its listeners are bound.
* `GET /readyz?role=writer` returns 200 only in Writer.

## Reader refresh interval

How stale a replica can be is roughly the writer's `SLATEDB_FLUSH_INTERVAL` plus the reader's
`DbReaderOptions::manifest_poll_interval`. A new flag, `--follower-poll-interval` (env `INVAR_FOLLOWER_POLL_INTERVAL`),
sets the latter, defaulting to SlateDB's default.

## Changes to RFC 0004

This RFC changes these rules from RFC 0004:

* A follower serves reads on the configured listeners. Under RFC 0004 it served no clients.
* A follower reports ready once its reader is open. Under RFC 0004 it was never ready, and readiness meant the role
  the process was started for rather than the role it is currently in.
* The separate, never-promoted replica role that RFC 0004 reserved is dropped: every follower is both a replica and a
  promotion candidate.
* `GET /role` gains `promoting`, and `/readyz` gains the `role=writer` parameter.

An orchestrator built on RFC 0004 that waited for `GET /role` to report `follower` keeps working. One that relied on a
follower being not ready, so that it received no traffic, has to route writes with `/readyz?role=writer` instead.

# Drawbacks

* **Depends on a change to SlateDB.** Until a release includes `DbReader::snapshot`, Invar builds against a fork,
  which has to be kept in step with any SlateDB upgrade.
* **Stale reads.** Replica reads lag the writer by up to a flush interval plus a poll interval, and a client cannot
  read its own writes from a replica.
* **Routing gets harder.** Deployments have to separate writes from reads; a single readiness-routed endpoint is no
  longer enough once replicas exist.
* **Promotion pauses can be long.** They last as long as opening the writer, and a command waiting behind one can hit
  a client-side timeout.
* **Fewer features on replicas.** `WATCH`, `WAIT`, blocking reads and scripts are unavailable on them.

# Rationale / Alternatives

* **Keep followers idle and add a separate replica role** (as RFC 0004 anticipated). Two kinds of read-only process,
  one promotable and one not, with no clear benefit over one kind that can do both.
* **Drop connections at promotion, as RFC 0004 does.** Simpler, but turns every promotion into errors for the
  promoted process's clients, when they only need to wait.
* **Replay in-flight commands after the switch.** Unnecessary: holding commands at `begin` means none is ever in
  flight across the switch, so nothing has an uncertain outcome.
* **Pinned checkpoint readers rotated periodically** (`DbReaderMode::Checkpoint`), as a way to get consistent reads
  without changing SlateDB. Each reader would be consistent, but staleness grows to the rotation interval, and it is
  not clear that a checkpoint covers writes still in the WAL, which could make staleness unbounded on a store with
  few writes.
* **Restrict replicas to single-key commands.** Almost no command reads a single physical key, so this would leave
  little more than `GET` on strings.
* **Accept inconsistent reads.** Correctness comes first; a list walk across a refresh can follow a link to a node
  that no longer exists.

# Unresolved Questions

> **Open Question:** Should Pub/Sub on a follower be refused, given that messages published on the writer never
> reach it? Refusing avoids surprising subscribers; allowing keeps Pub/Sub working for clients that publish and
> subscribe on the same process.

> **Open Question:** Should `EVAL_RO`/`EVALSHA_RO` be added so that read-only scripts can run on replicas?

> **Open Question:** Should blocking reads be supported on followers later, for example by re-checking blocked
> `XREAD` calls after each refresh?
