# Ordered, paged storage for lists, and what it means for sets and sorted sets

Status: Accepted

Authors:

* Claude (draft for maintainer review)


# Summary

A list is stored today as a doubly-linked chain with one KV entry per element under a random key. Every
operation that is not at an end follows links with dependent point reads, and every element pays the full
per-entry cost of the LSM tree. This RFC proposes storing a list as a sequence of **pages**: each page is
one KV entry holding a run of consecutive elements, and page keys sort in list order. Push and pop
rewrite one end page. Index, range and search operations become one ordered iteration (forward from the
head or backward from the tail) over about N/E entries, where E is the number of elements per page, in
place of N dependent point reads. Following the latest work on #153, this RFC also looks at whether the
same change suits sets and sorted sets. Their measured gaps turn out to be mostly algorithmic: they read
the whole collection to answer for one element. For sets, the RFC proposes a small key change
(hash-prefixed member keys) that makes random sampling and `SSCAN` cheap. For sorted sets it proposes
no layout change for now: bounded and reverse iteration over the existing score index (#215) closes most
of the gap. The one primitive the KV layer needs for both lists and sorted sets is a **descending
iterator**.

Out of scope, as agreed with the maintainer: streams, and forward or backward compatibility of key
layouts. Values written in the current layouts are not readable after this change, and that is handled
elsewhere.

The parts are implemented one at a time, each in its own change: the descending iterator and the list
layout first, then sorted sets, then sets.

# Motivation

## Where list time goes

Issue #153 measured list commands against Redis while running the BullMQ test suite. Work since then
(84e42d5, af44437) made push and pop write only dirty nodes and walk lazily from the nearer end. That left a
full `LREM` about 60x slower than Redis at N = 2,000, and the cost grew by about 5-6 µs per element. A
prototype, not merged, replaced the walk in `LREM` with one prefix scan of the list's namespace. On a
release build at N = 20,000, an `LREM` of a missing value went:

| backend | today (node-by-node walk) | prototype (one prefix scan) |
|---|---|---|
| memory (SlateDB, in-memory object store) | 99 ms | 48-55 ms |
| fjall | 32-35 ms | 20-26 ms |

That is about 2x, and it is near the ceiling for any layout with one entry per element. It was dropped in
favour of this RFC, which would delete it. Measured inside one transaction:

| per-entry cost (µs) | value size | 48 B | 512 B | 2 KiB | 4 KiB | 16 KiB |
|---|---|---|---|---|---|---|
| SlateDB (memory) | point read | 4.7 | 3.6 | 2.8 | 3.0 | 4.2 |
| | scanned entry | 0.79 | 0.88 | 1.15 | 1.19 | 2.36 |
| | read, modify, write, commit | 56 | 56 | 63 | 55 | 67 |
| Fjall | point read | 2.5 | 1.9 | 1.0 | 1.1 | 1.6 |
| | scanned entry | 0.21 | 0.33 | 0.54 | 0.57 | 0.98 |
| | read, modify, write, commit | 3.6 | 5.0 | 7.9 | 7.8 | 19.8 |

Two things follow:

* **The cost is per entry, not per byte.** A 2 KiB entry costs roughly what a 48-byte entry does to read or
  scan. A list of small elements in one entry each pays the full per-entry cost for every element.
* **Dependent point reads are the worst case.** Each costs between 2x and 12x a scanned entry, depending
  on backend and size, and cannot be pipelined, because the key of the next node is in the value of the
  current one.

The prototype's scan also ran into tombstones. Each removed node leaves a tombstone under the list's prefix
until compaction, and a scan steps over all of them. That is the most likely reason the pipelined repro
in #153 (2,000 `LREM wait -1 <id>` against a 2,000-element list) did not improve with the prototype:
halfway through, the scan passes as many tombstones as live nodes, and more after that. Point-read walks
never see tombstones.

Other limits of the chain layout:

* `LINDEX`, `LSET` and `LRANGE` deep inside a list take `distance` dependent point reads.
* `LPOS`, `LINSERT` and `LREM` cannot use an ordered scan, because node keys are random and give no order.
  The prototype worked around this by loading every node into a map and following links in memory.
* `DEL` and `MOVE` need a list-specific chain walk (`delete_nodes`, `move_nodes`) when every other type uses
  a prefix scan.

## Expected outcome

With pages of up to 2 KiB, a list of elements a few dozen bytes long holds about 50 elements per entry.
Elements as short as BullMQ job ids hold several hundred, up to the per-page element cap. Estimated from
the per-entry costs above (these are estimates, to be checked by a prototype; see *Testing*):

| N = 20,000, elements ~40 B | today | paged, estimated |
|---|---|---|
| `LREM` (miss), memory backend | ~99 ms (20,000 point reads) | ~1 ms (400 scanned entries + decoding 20,000 elements) |
| `LINDEX` middle, memory backend | ~22 ms (10,000 point reads) | ~0.3 ms (one iterator, ~200 entries) |
| `LPUSH`/`RPOP` | sentinel + 1-2 node reads, 3 writes | sentinel + 1 page read, 2 writes |
| tombstones left by removing k elements | k | about k/E (one per emptied page) |

Push and pop stay O(1). Commands that Redis documents as O(N) (`LINDEX`, `LSET`, `LRANGE` offsets,
`LREM`, `LPOS`, `LINSERT`) stay O(N) but with a much smaller constant. That matches Redis, whose
quicklist also hops node by node.

**Measured.** `src/redis/benches/collections.rs` on a release build, before and after the list layout
change, N = 20,000 elements of about 12 bytes (about 156 per page, 128 pages). Point reads and scanned
entries are from `ANALYZE` and the same on both backends; times are medians on a shared machine, so
only a rough guide:

| N = 20,000 | point reads (before → after) | entries scanned | memory, ms | fjall, ms |
|---|---|---|---|---|
| `LPUSH`, `RPUSH` | 4 → 2 | 0 | 0.022 → 0.016 | 0.010 → 0.009 |
| `LPOP`, `RPOP` | 5 → 2 | 0 | 0.024 → 0.016 | 0.010 → 0.010 |
| `RPOPLPUSH` (rotate) | 9 → 4 | 0 | 0.041 → 0.023 | 0.018 → 0.013 |
| `LINDEX` middle | 10,002 → 1 | 0 → 65 | 38.9 → 0.10 | 12.7 → 0.04 |
| `LSET` middle | 10,003 → 1 | 0 → 65 | 41.4 → 0.11 | 13.8 → 0.05 |
| `LRANGE` middle, 10 elements | 10,002 → 1 | 0 → 65 | 40.6 → 0.10 | 12.6 → 0.04 |
| `LINSERT` middle | 10,005 → 1 | 0 → 64 | 42.5 → 0.57 | 12.1 → 0.45 |
| `LPOS` (last element) | 20,003 → 1 | 0 → 128 | 81.8 → 0.90 | 26.5 → 0.88 |
| `LREM` (miss) | 20,002 → 1 | 0 → 128 | 93.3 → 1.06 | 34.4 → 0.97 |
| `LREM` (one match, far end) | 20,002 → 1 | 0 → 128 | 95.4 → 1.27 | 43.7 → 1.09 |
| `DEL` | 20,002 → 1 | 0 → 128 | 126.7 → 0.26 | 101.4 → 0.23 |

The full scans now cost about 1 ms, mostly in decoding and comparing 20,000 elements, as estimated.

## Sets and sorted sets

Release build, sets and sorted sets with 20,000 members, sequential calls (ms):

| command | memory | fjall | note |
|---|---|---|---|
| `SISMEMBER`, `SADD` (new member) | 0.08 | 0.06 | round-trip floor (`LLEN` is 0.07) |
| `SSCAN 0 COUNT 10` | 21 | 4.8 | loads the whole set on every call |
| full `SSCAN` walk, `COUNT 100` | 3,986 | 1,182 | 200 calls, 4,000,000 entries scanned (quadratic) |
| `SRANDMEMBER` | 24 | 7.0 | loads the whole set |
| `SPOP` | 20 | 3.8 | iterates the whole set, even after the pick |
| `SINTER s2 s` (s2 has 1 member) | 23 | 6.4 | loads every input in full |
| `ZSCORE`, `ZADD` (new member) | 0.06-0.08 | 0.05-0.07 | round-trip floor |
| `ZRANGE z 0 0` | 24 | 5.4 | `load_all_members` |
| `ZREVRANGE z 0 0` | 26 | 4.6 | `load_all_members` |
| `ZRANGEBYSCORE z 0 100 LIMIT 0 10` | 26 | 4.6 | `load_all_members` |
| `ZPOPMIN` | 21 | 4.9 | `load_all_members` |
| `ZREMRANGEBYRANK z 0 0` | 22 | 4.8 | `load_all_members` |
| `ZRANK` (middle), `ZCOUNT 0 100` | 24-25 | 4.5-4.6 | `load_all_members` |

Point operations are already at the round-trip floor. Every slow command reads the whole collection to
answer about a handful of elements. That is a different problem from the list problem: the order and
addressing these commands need already exist in the key layout (or nearly do), and they are not being used.
Paging would cut the per-member cost of the full reads, but it would not remove the full reads, which are
the dominant cost. See *Sets* and *Sorted sets* below.

# Guide Implementation

## Lists are pages

Think of a list as Redis's quicklist laid out in the KV store. The sentinel at the public key records the
list's length and the keys of its first and last page. The elements live in pages under the list's
namespace (RFC 0001), and the page keys sort in list order:

```
RPUSH q a b c d e f          sentinel "0:q"            → size 6, head page K1, tail page K2, namespace +0:7f3a…
                             page    "+0:7f3a…:" ++ K1 → [a b c d]
                             page    "+0:7f3a…:" ++ K2 → [e f]          (K1 < K2)
LPUSH q z                    page K1 is full, so a new page K0 < K1 → [z]; sentinel head = K0
LPOP q                       page K0 empties and is deleted; sentinel head = K1 (the next page in key order)
LRANGE q 1 3                 iterate pages from the head, skip by page count, decode only what is needed → b c d
LRANGE q -2 -1               iterate pages backward from the tail → e f
LREM q 0 c                   one forward scan; only the page holding c is rewritten
```

Pages are a storage detail; every command still has the semantics Redis documents. Engineers working on list
commands use a small set of primitives: read the sentinel, read an end page, iterate pages forward or
backward from an end, rewrite or delete a page, and get a key between two pages. No command follows links,
and no command reads one KV entry per element.

## The KV layer can iterate backward

`Tx` gains a descending range iterator. It is needed to read a list from its tail (`RPOP` across a page
boundary, negative indexes, `LPOS` with a negative `RANK`, `LREM` with a negative count), and the sorted-set
work in #215 needs it for `ZREVRANGE`, `ZPOPMAX` and `ZREVRANGEBYSCORE`. Both backends support it within a
transaction: SlateDB 0.18 through `ScanOptions::with_order(IterationOrder::Descending)` (including over the
transaction's own write batch), and Fjall because its `Iter` is a `DoubleEndedIterator`.

# Reference Implementation

## KV: descending iteration

```rust
/// Like `new_range_iterator`, but yields keys in descending order.
async fn new_range_iterator_rev(
    &self,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
) -> Result<Box<dyn KeyValueIterator>, Error>;
```

The bounds keep their meaning (`start` is the low end), and only the order of the yielded keys changes.
Like the ascending iterator, it reads the transaction's snapshot and its own uncommitted writes and deletes. The
SlateDB `DbIterator::seek` is ascending-only, so no command may rely on seeking a descending iterator; open
a new one at the desired bound instead. In SlateDB's SSI mode, a scan records its whole requested range for
conflict detection. Every list or sorted-set mutation rewrites the sentinel, which every such command
already reads, so scanning the namespace adds no conflicts that would not otherwise occur.

## List layout

**Namespace.** Every list has a generated namespace `+<db>:<16 random bytes>` (RFC 0001) holding nothing
but its pages. Name-derived prefixes are not supported for lists any more. A list whose sentinel records
no namespace, or a prefix that is not a generated namespace (a legacy list that was renamed), is in an
unsupported layout: list commands fail with an internal error and leave it untouched, and `DEL` removes
only its sentinel, because a prefix scan of a name-derived prefix would also match other keys' entries.

**Sentinel** (public key, type byte `List | NAMESPACE_FLAG`):

```
size (u64, big endian) || head_len (u8) || head page key || tail page key || namespace trailer (RFC 0001)
```

The tail key is the rest of the payload. With one page, head and tail are the same key.

**Page entry**: key `<namespace> ':' <position key>`, value:

```
count (u16, big endian) || count × ( len (LEB128 varint) || element bytes )
```

A page always holds at least one element; an emptied page is deleted, never stored. A page holds at most
`PAGE_MAX_ELEMENTS` (512) elements, and is not grown past `PAGE_TARGET_BYTES` (2 KiB) by adding an
element. An element larger than the target gets a page to itself. Its size is otherwise bounded only
as today. The 2 KiB target comes from the table above. On SlateDB, scanning a 2 KiB entry costs 1.5x a
48-byte one, and a rewrite costs the same, so 2 KiB captures most of the per-entry saving. On Fjall, a
rewrite grows from 3.6 µs to 7.9 µs at 2 KiB and to 12 µs at 8 KiB.

**Position keys** are order-preserving byte strings with room between any two of them (fractional
indexing):

```
position key = integer part || fraction
integer part = order-preserving variable-length signed integer: one header byte (0x80 + n for a
               non-negative value of n magnitude bytes, 0x80 - n for a negative one, whose magnitude
               bytes are stored complemented), then the n big-endian magnitude bytes without leading zeros
               (the FoundationDB tuple-layer integer encoding)
fraction     = zero or more bytes, never ending in 0x00
```

Keys compare bytewise, so they compare in list order. An empty fraction sorts before any non-empty one with
the same integer part, as `n` sorts before `n.x`.

* The first page of a new list gets integer 0 (`0x80`).
* `key_before(k)` is `int(k)` when `k` has a fraction, otherwise `int(k) - 1`. `key_after(k)` is
  `int(k) + 1`. So push-only growth uses integers only, and an i64 never runs out: a queue that creates
  a million pages per second takes about 290,000 years.
* `key_between(a, b)` (needed only when a page splits in the middle of the list) takes an integer between
  `int(a)` and `int(b)` if one exists. Otherwise it extends the fraction with the midpoint byte, adding
  one byte when there is no room.
* **Re-keying fallback.** Repeated splits at one spot lengthen fractions by about one byte per 8 splits, and a
  split needs about E/2 inserts there. If a new key would exceed `MAX_POSITION_KEY` (32 bytes), the run of
  pages from the split point to the nearer end of the list (the new page included) is re-keyed to
  consecutive integers. Toward the head they end at `int(b) - 1`, where `b` is the first page after the
  run. Toward the tail they start at `int(a) + 1`, where `a` is the last page before it. A key whose
  integer part is below `int(b)` sorts before `b` whatever `b`'s fraction, and one above `int(a)` sorts
  after `a`, so no page outside the run moves. The sentinel's end key is updated with the run. Cost:
  O(pages to the nearer end), the same bound Redis documents for `LINSERT`, and it is reached only after
  thousands of inserts at a single spot.

## List commands

Below, *iterate from the head* means an ascending range iterator over `<namespace>:` and *from the tail* a
descending one. An *end page* is read with a point read of the key in the sentinel. Every command first reads
the sentinel (type check, size, namespace), as today.

* **`LPUSH`/`RPUSH`/`LPUSHX`/`RPUSHX`**: read the end page and add elements to it while it stays within the
  limits. Overflow goes to new pages at `key_before(head)` / `key_after(tail)`. Write the changed pages and
  the sentinel. Multiple values are pushed one at a time, so `LPUSH k a b c` leaves `c b a` as today.
  Reads: sentinel plus one page. No iterator.
* **`LPOP`/`RPOP` [count]**: take elements from the end page. When it empties, delete it and continue with an
  iterator from that end, which also yields the new end key for the sentinel. If the list empties, delete
  the sentinel too. Reads: sentinel, the end page, and one iterator only when a page boundary is crossed.
* **`RPOPLPUSH`/`LMOVE`**: pop, then push, in one transaction. When source and destination are the same
  list, the push re-reads the sentinel written by the pop, as `RPopLPushOp` does today.
* **`LLEN`**: sentinel.
* **`LINDEX`/`LSET`**: iterate from the nearer end, skipping whole pages by `count` without decoding their
  elements, and decode the page holding the index. `LSET` rewrites it, splitting it if it outgrows the
  target.
* **`LRANGE`**: iterate from whichever end skips fewer elements (the head when `start` is closer to the
  head than `stop` is to the tail), and stop after the range. When iterating from the tail, reverse the output.
* **`LPOS`**: iterate from the head (from the tail for a negative `RANK`), decoding and comparing, and stop at
  the match, after `COUNT` matches, or at `MAXLEN`. The index is known from the direction and the size.
  Invar accepts but ignores `RANK`/`COUNT`/`MAXLEN` today. The paged layout makes them simple, but
  implementing them is a separate change.
* **`LREM`**: iterate in the direction given by the sign of `count` (count 0 reads from the head). Rewrite
  each page that loses elements, or delete it if it empties, and stop once `|count|` are removed. When end
  pages are deleted, the new end key is the first surviving page met, or the iterator's next entry. A miss
  writes nothing.
* **`LINSERT`**: iterate from the head to the first page holding the pivot and insert into that page. If the
  page outgrows the target, split it: the first half keeps the key, and the second half gets
  `key_between(page, next)`, where `next` is the iterator's next entry (or `key_after` at the tail, which
  then moves the sentinel's tail).
* **`LTRIM`**: delete whole pages outside the kept range from each end, rewrite at most two boundary
  pages, and update head and tail. An empty kept range deletes the list.
* **`DEL`/`UNLINK`, overwrite, `*STORE` destination**: delete everything under `<namespace>:` with a prefix
  scan, as for other compound types. `list::delete_nodes` and `list::move_nodes` are removed, together with
  the list special case in `keys.rs` (`move_elements`, `clear_compound_entries`).
* **`RENAME`**: O(1) (RFC 0001). **`MOVE`**: generic prefix re-key.
* **Blocking variants and scripts**: no change. They use the same pop and push primitives in the same
  transaction.

**Page merging.** Pops and removals shrink pages, and a list that is emptied mostly in the middle (many
`LREM`s) would otherwise end up as many small pages, losing the per-entry saving. When an operation leaves
a page below `PAGE_TARGET_BYTES / 4` and an adjacent page it has already read in the same operation has
room, the two are merged and the emptied key deleted. Merging never adds a read. End pages are not merged
on pop, because they drain on their own. In practice this applies to `LREM`: `LTRIM` deletes the pages
next to the ones it rewrites, and `LSET` and `LINSERT` rewrite a page without merging it.

**Invariants**, checked by tests after every operation of the model tests:

* pages in key order, concatenated, equal the list
* the sum of page counts equals the sentinel size
* the sentinel's head and tail are the first and last page keys
* no page is empty, and no page key has a fraction ending in 0x00
* no entry under the namespace is anything but a page

## Sets

**Layout change (proposed).** The member key becomes

```
<namespace> 0x00 || h(member) (8 bytes, big endian) || member        value: empty
```

`h` is SipHash-1-3 keyed with a 16-byte random key that is generated once per store and kept in a reserved
internal entry outside every db's keyspace. It must be stable across releases and platforms, so not Rust's
`DefaultHasher`. The value no longer duplicates the member. The key still contains the full member, so hash
collisions affect only key order, never correctness. `SISMEMBER`, `SADD`, `SREM` and `SMOVE` still compute
one key and do one point read or write.

Every set in the store hashes with the same key, so **all sets share one member order**. That is what lets
intersections and differences merge two sets in one pass (see *Intersections, differences and
`SINTERCARD`* below), and it means `RENAME`, `MOVE`, `SMOVE` and `*STORE` never re-hash. The key is random,
so clients cannot predict the order offline. A client that watches `SMEMBERS` order can still learn it and
pick members that cluster, but it could equally do that with a per-set key, by probing the set it targets.
Clustering only skews `SPOP`/`SRANDMEMBER` and the size of `SSCAN` pages. It never affects correctness.

What the hash ordering buys:

* **`SPOP`/`SRANDMEMBER` without reading the set**: draw a random 64-bit point and take the first member at
  or after it, wrapping to the first member. That costs O(1) entries, or O(count) with a count. Choices
  are biased by the gaps between hashes. Redis's own sampling is not exactly uniform either.
  Distinct-member counts are drawn as successive points. With today's raw member keys this is not
  possible: members such as `job:1 … job:20000` cluster, and almost every random point would land on the
  same member.
* **`SSCAN` in O(COUNT) with the Redis contract**: the cursor is the 64-bit hash to resume from, which
  keeps the integer cursor clients expect. A call returns members whose hash is at or after the cursor,
  in key order, and the next cursor is the hash of the first member not returned (0 when done). Members
  present for the whole iteration are returned at least once, even when the set changes in between. When
  members share a hash at a boundary, some can come back twice, which the `SCAN` contract allows. Today
  each call loads the whole set and the cursor is an offset, so removing a member between calls can make
  the iteration skip another.

**Algorithmic fixes (no layout dependency).**

* **`SPOP`** stops iterating once it has its member (today it reads the rest of the set).
* **`SINTER`/`SINTERSTORE`/`SDIFF`/`SDIFFSTORE`**: see the next section. Today every input is loaded in
  full.

**Intersections, differences and `SINTERCARD`.** `SINTERCARD numkeys key [key ...] [LIMIT limit]` and
`ZINTERCARD` are not implemented yet, but they are expected, and they set the requirement here: answer a
count without loading the inputs, and stop early at `LIMIT`. Neither needs anything that `SINTER` and
`ZINTER` do not, so the three share one evaluation with two strategies, chosen per call from the
cardinalities in the sentinels:

* **Probe**: iterate the smallest input and do one point read per member in each other input. Costs
  about |smallest| × (k - 1) point reads. Best when one input is much smaller than the rest, as in
  Redis.
* **Merge**: open one iterator per input and advance them in step through the shared member order,
  emitting a member when every iterator holds it (for a difference, when only the first does). Costs
  about the sum of the input sizes in scanned entries and no point reads.

A point read costs about as much as 4-12 scanned entries on the measured backends (*Motivation*), so
merging wins when the inputs are within roughly that factor of each other in size. Both strategies
stream: `SINTERCARD` never builds the intersection, and with `LIMIT` both stop at the limit-th match.
`SINTERCARD` with one key is `SCARD`, which is one sentinel read. Merging relies on the shared order of
the store-wide hash key.

Sorted sets need no change for this. Their member index (`<namespace>:member:<member>`) is ordered by raw
member bytes in every sorted set, so `ZINTER`, `ZINTERSTORE`, `ZINTERCARD`, `ZDIFF` and `ZDIFFSTORE` can
use either strategy over member indexes. Redis also accepts plain sets as inputs to these commands. A set
is in hash order and a member index is not, so mixed inputs cannot be merged and are probed from the
smallest.

**Why not pages for sets.** Paging would make each full read (`SMEMBERS`, `SUNION`) cheaper by the page
factor. But a set's dominant operations are point operations: with pages each would become a page
read-modify-write, and each intersection probe a page read. Finding a member's page by hash also needs
bucket splitting as the set grows (extendible or linear hashing). The measured gaps above are full reads
that answer about one element, and those go away without pages. Revisit if a workload made of full
reads shows up.

## Sorted sets

**No layout change proposed.** The score index (`<namespace>:score:<8-byte order-preserving score>:<member>`)
is already ordered by (score, member). The member index (`<namespace>:member:<member>` → score) already
answers `ZSCORE` with one point read. #215 can be done on this layout with bounded ascending iterators,
which exist today, and the descending iterator proposed above. Twelve command ops and the two pop helpers
call `load_all_members`, and each gets a bounded read:

* **`ZRANGE`/`ZREVRANGE` by rank**: iterate from the nearer end (rank from the far end is
  `card - 1 - rank`, and the cardinality is in the sentinel), and stop after the range.
  O(offset + M) entries in place of O(N).
* **`ZRANGEBYSCORE`/`ZREVRANGEBYSCORE` (with `LIMIT`), `ZCOUNT`, `ZREMRANGEBYSCORE`**: open the iterator
  at the encoded bound and stop at the other bound or after `offset + count`.
* **`ZPOPMIN`/`ZPOPMAX` (with count), `BZPOPMIN`/`BZPOPMAX`, `ZADD`'s wake-up path**: the first or last
  `count` entries of the score index, ascending or descending.
* **`ZREMRANGEBYRANK`**: iterate only the affected ranks, from the nearer end. A range that removes nothing
  (BullMQ's `ZREMRANGEBYRANK <set> 0 -(count+1)` on a set under the limit) reads only the sentinel.
* **`ZRANGEBYLEX`/`ZREVRANGEBYLEX`/`ZLEXCOUNT`/`ZREMRANGEBYLEX`**: lex ranges are defined only when all
  scores are equal. Read the score of the first entry and open the iterator at `encode(score) ':' min`.
  See *Unresolved Questions* for sets with mixed scores.
* **`ZRANGESTORE`**: as `ZRANGE`.
* **`ZINTER`/`ZINTERSTORE`/`ZDIFF`/`ZDIFFSTORE`** (through `load_zset_map`), and `ZINTERCARD` when it is
  added: probe or merge over the member indexes, as described for sets in *Intersections, differences and
  `SINTERCARD`*. `ZUNION` has to read every input.

This takes the BullMQ hot paths in #215 (`ZRANGE delayed 0 0`, `ZRANGEBYSCORE delayed 0 <ts> LIMIT 0 1000`,
the `removeOnComplete` pair) from ~20-26 ms at 20,000 members (memory backend) to a few entries each.

**What remains O(N).** With one entry per member and no counts, some operations stay linear:

* `ZRANK` costs O(rank) and `ZREVRANK` O(card - rank).
* `ZCOUNT` costs O(M) in the matching range.
* A deep-offset `ZRANGE` costs O(offset) from the nearer end.
* `ZRANDMEMBER` costs O(N), because scores cluster, so a random seek over them is not fair.

Redis does all but the last in O(log N) using skip-list spans. Matching that needs counts stored
in the index, either a counted page tree or pages of (score, member) under fence keys plus summary nodes. That
adds a page read-modify-write and a descending seek to every `ZADD`/`ZREM`, while the member index has to
stay for `ZSCORE`. Pages alone, like the list layout, would make these operations about E times cheaper
but still linear. Neither is proposed until a rank-heavy workload shows the need.

## Hashes

Not in scope. Hashes use the same one-entry-per-field layout as sets, so the set findings probably apply to
`HSCAN` and `HRANDFIELD`. They need their own measurements.

## Testing

* **KV**: on both backends, descending iterators: order, every bound combination, the transaction's own
  writes and deletes, and tombstones.
* **Lists**:
  * Unit tests on position keys: ordering, length growth, never a trailing 0x00, and the re-key trigger.
  * Randomised model tests (as `bounded_scan_ops_match_model`) of every list command against a `Vec`.
    These run with a test-only page target of a few dozen bytes, so splits, merges and multi-page
    operations are exercised, and check the invariants after each step.
  * Read counts, through the `ANALYZE` cases below: push and pop read the sentinel and one page, and no
    command does one point read per element.
* **Sets**:
  * `SSCAN` keeps the Redis guarantee under concurrent `SADD`/`SREM` between calls.
  * Cursors are decimal integers.
  * A coarse distribution check on `SRANDMEMBER`.
* **Sorted sets**: during the change, `load_all_members` is kept in tests as an oracle, and every
  bounded op is compared with the old full-read result on random sets with duplicate scores.
* **Intersections**: model tests of probe and merge against each other and against a `HashSet` oracle,
  over inputs of mixed sizes, including `LIMIT` and inputs that are missing or of the wrong type.
* **Operation counts**: the `ANALYZE` cases in `./test/redis-commands.json` (RFC 0006) pin the KV
  operations of list, set and sorted-set commands in the current layout. Each part of this RFC updates
  the cases it lowers, in the same change, which makes the reduction visible in review.
* **Benchmarks**: `src/redis/benches/collections.rs` runs about 55 scenarios over lists, sets and sorted
  sets, written as Redis commands and so independent of the layout. They report `ANALYZE`'s counts and
  wall-clock time, at sizes the integration cases do not reach. They are run by hand before and after
  each part of this RFC, not in CI. The `SINTERCARD`, `ZINTERCARD`, `SMISMEMBER` and `LMOVE` scenarios
  are skipped as unsupported until those commands exist. The *Expected outcome* estimates are confirmed
  or corrected against the timings these benchmarks report.
* The integration suites (`./test`) must pass unchanged apart from the `ANALYZE` counts, since behaviour
  does not change. The BullMQ suite is re-run before merge.

# Drawbacks

* **Write amplification.** A push or pop rewrites its end page, up to 2 KiB, where today it writes three
  small entries. On SlateDB the cost is in WAL and compaction bytes, not latency (measured commit cost
  is flat up to 16 KiB), but the object store sees more bytes per command. A smaller page target trades
  this against scan cost. An append merge operator would remove most of it, but `KeyValueStore::merge`
  is not implemented yet.
* **One hot entry per list end.** Every push to an end rewrites the same key. That adds LSM version churn
  on one key, which compaction must collect. The sentinel already behaves this way today.
* **More code than a linked list**: page encoding, splitting and merging, position keys with a re-key
  fallback, and a descending iterator in both backends.
* **Access inside a long list is still linear** (now in pages, not elements). Lists do not get O(log N)
  `LINDEX`. Redis does not have it either.
* **Sets: the hash key is critical data.** Without it no member can be found by point read, so it must be
  written durably, in the same store, before the first set, and never regenerated.
* **Sets: the keyed hash is part of the format.** It can never change without rewriting every set, and set
  order (`SMEMBERS`) becomes pseudo-random. Redis gives no order either.
* **Sorted sets keep their O(N) rank operations**, and the RFC knowingly leaves that gap.

# Rationale / Alternatives

**Why pages.** The measured cost is per KV entry, and a list's elements are only ever accessed in order or
at the ends, so packing runs of them into one entry removes most entries. That is what quicklist does for
Redis. Ordered page keys let a scan read the list in order, in either direction, without links.

* **Keep the chain, scan the namespace** (prototyped, not merged). About 2x, limited by the per-entry cost
  and by tombstones, and it needs the whole list in a map. All of its code is specific to the chain
  layout, so this RFC would delete it.
* **One entry per element with order-preserving positional keys.** Dense integer positions would give O(1)
  `LINDEX` for lists that only change at the ends, and ordered scans without links. But every element
  still pays the per-entry cost. A middle `LREM` or `LINSERT` either renumbers the shorter side (O(N)
  writes) or needs per-element fractional keys.
* **Linked pages** (pages with random keys and prev/next links). These avoid position keys, but reading
  in order needs either dependent reads per page or a full scan resolved in memory. Ordered keys with a
  descending iterator are simpler for every reader.
* **Integer page keys with gaps and no fractions.** Simpler, but every split in the middle eventually
  forces re-keying. Fractions make re-keying a rare fallback, not a regular cost.
* **A counted B+-tree (order-statistic tree) of pages.** This gives O(log N) `LINDEX`/`LSET`, but every
  push updates interior nodes as well as a leaf, and it is the most complex option. Redis documents
  these commands as O(N), so the constant-factor win from pages is the one that matters here.
* **The whole list in one value.** Unbounded value sizes, and every change rewrites everything.
* **A hash key per set** (the set's namespace id). No store-wide entry to keep, but no two sets share an
  order, so intersections and differences of sets of similar size could only be probed, at several times
  the cost of a merge.
* **Sets as hash-bucketed pages, sorted sets as pages.** See the sections above: both would slow the point
  operations that are already at the floor, to speed up full reads that algorithmic fixes avoid.

# Unresolved Questions

Resolved for the list layout:

* **Page limits** are fixed constants (2 KiB, 512 elements), not configurable. They can be re-measured on
  S3-backed SlateDB, where WAL bytes cost more than in memory, if write volume becomes a concern.
* **Merge policy**: "below a quarter of the target, merge into an already-read neighbour", as proposed.
  A periodic compaction of pages is only considered if fragmentation shows up under `LREM`-heavy
  workloads.
* **`LPOS` options**: `RANK`, `COUNT` and `MAXLEN` are implemented separately. The list layout change does
  not change what any list command returns.

> **Open Question:** Sorted-set lex ranges when scores differ. Redis leaves the result undefined, and the
> proposal seeks within the first entry's score. Is matching what Redis's skip-list walk happens to
> return worth a full read?

> **Open Question:** At what point should sorted sets get a counted index for O(log N) `ZRANK`/`ZCOUNT`? A
> concrete workload would settle it.

> **Open Question:** Is SipHash-1-3 the right set hash, or is a faster stable keyed hash (xxHash3 with the
> same store-wide key) preferable, given that the key protects only against clustering?

> **Open Question:** Should the KV layer expose a forward `seek` on iterators? Merging could then skip
> ahead in the larger input (leapfrog intersection) and cost about |smallest| seeks, not the sum of the
> sizes. SlateDB's `DbIterator::seek` supports this; the Fjall side would reopen a range.
