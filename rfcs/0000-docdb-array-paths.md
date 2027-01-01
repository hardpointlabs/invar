# docdb: dotted paths through arrays

Status: Draft

Authors:

* Chris Mowforth

Builds on: "Query planning: access paths in `document`, planning in `docdb`"
(`rfcs/0000-document-query-planning.md`), whose section "Dotted paths through arrays" deferred this work
and set its one constraint; and "A document storage crate" (RFC 0007, `rfcs/0007-document-storage-crate.md`),
whose path resolver, `Implicit` array traversal and multikey extraction this fills in.
Amends: "docdb: a minimal `aggregate` and `distinct`" (`rfcs/0000-docdb-aggregate-distinct.md`), whose
expressions and `distinct` stop departing from DocumentDB on paths through arrays (G09, D05 there).

docdb is a clean-room implementation. Everything this RFC says about wire-visible behaviour comes from
`mongo/papertrail/research`, from decisions recorded here, or from an experiment against Microsoft's
MIT-licensed DocumentDB (see Sources), or is left as an open question.


# Summary

In docdb today a dotted path stops at an array: in `a.b`, an array at `a` makes `a.b` missing. Filters,
sorts, `distinct` and `$group` act on that quietly, so they give different answers from DocumentDB. Index
creation, inserts under an index, `$set` and dotted projections refuse such paths with an error.

This RFC makes docdb read paths through arrays as DocumentDB does:

* **Filters, sort, `distinct` and index keys** share one resolver. A field step that meets an array applies
  to each element that is a document. A numeric segment (`a.0.b`) also indexes into the array. On the
  experiment's data this resolver gives DocumentDB's answer for every filter and `distinct` case. The sort
  follows the index keys, so an index-provided sort always agrees with the in-memory one.
* **Indexes** accept paths through arrays and become multikey. A compound index may have several fields
  through the same array (`{"a.b": 1, "a.c": 1}`), keyed as the cross product of their values. A compound
  index whose fields resolve through two different arrays in one document is still rejected, as RFC 0007
  decided.
* **Projection** accepts dotted paths, applied to each document element.
* **`$set` and `$unset`** accept numeric segments as array positions.
* **Aggregation expressions** (`"$a.b"`) map over arrays, as DocumentDB's do.

There is no new command and no change to the record format. The index format changes: indexes created before
have to be created again (see "Existing data").


# Motivation

* **Wrong answers today, with no error.** The experiment's data holds documents like `{a: [{b: 1}, {b:
  2}]}`. Replayed against docdb, `{"a.b": 1}` matches 1 document where DocumentDB matches 6.
  `{"a.b": null}` matches 17 where DocumentDB matches 6, and `$ne` turns that around. `distinct` of
  `a.b` returns 3 values instead of 11. Nothing tells the client the answer is different. Correctness
  comes first, and this is the largest known gap between docdb's reads and DocumentDB's.
* **Arrays of documents are an ordinary data shape**: order lines, addresses, tags with metadata, event
  lists. Queries on `lines.sku` and indexes on it are what such data is for. Today docdb can neither
  index nor query them.
* **The query planning RFC deferred this deliberately**, on one condition: the traversal rule must be one
  abstraction, shared by everything whose answers have to agree with an index read. This RFC is that
  phase.


# Guide Implementation

## Reading a path: filters, sort, `distinct` and index keys

A dotted path is read one step at a time:

* On a **document**, a field step takes that field. If the field isn't there, the path finds *missing*.
* On an **array**, a field step applies to each element that is a **document**, as above. Elements that
  aren't documents (numbers, strings, `null`, arrays) contribute nothing.
* On anything else (a number, a string, `null`), the path finds *missing*.
* The last step's value is what the path finds. If that value is an array, conditions see both the whole
  array and each of its elements, one level deep, as they do today. If the last step took that array by its
  position in another (`a.0` in `{a: [[1, 2]]}`), they see only the whole array (W01 to W08 of the
  divergences experiment, see Sources).

So a path can find several values, and *missing* several times, or nothing at all:

| Document | `a.b` finds |
|---|---|
| `{a: [{b: 1}, {b: 2}]}` | 1, 2 |
| `{a: [{b: [1, 3]}, {b: 5}]}` | `[1, 3]` (so also 1 and 3), 5 |
| `{a: [{c: 1}]}` | *missing* |
| `{a: [{b: 1}, 5, null]}` | 1 |
| `{a: [1, 2]}`, `{a: []}`, `{a: [[{b: 7}]]}` | nothing |
| `{a: 5}`, `{a: null}`, `{}` | *missing* |

A condition holds if **any** value the path found satisfies it. *Missing* counts as `null`, as it does
today:

* `{"a.b": 1}` matches `{a: [{b: 1}, {b: 2}]}`.
* `{"a.b": null}` matches `{a: [{c: 1}]}`, but not `{a: [1, 2]}` or `{a: []}`, where the path finds
  nothing.
* `$exists: true` means some value was found; `$exists: false` means none was. `{a: [{c: 1}]}` and
  `{a: [1, 2]}` both have no `a.b`.
* `$ne`, `$nin` and `$not` are the negation of the whole: `{"a.b": {$ne: 1}}` doesn't match `{a: [{b: 1},
  {b: 2}]}`.
* Two conditions on one path needn't hold for the same value: `{"a.b": {$gt: 1, $lt: 3}}` matches `{a:
  [{b: [1, 3]}]}`. Two paths through one array needn't hold in the same element: `{"a.b": 1, "a.c": 1}`
  matches `{a: [{b: 1, c: 2}, {b: 2, c: 1}]}`. Tying conditions to one element is `$elemMatch`, which stays
  unsupported.
* NaN is in a range only if the range's bound is NaN: `{$lt: 5}` doesn't match it, and `{$gte: NaN}` matches
  nothing else.

**Numeric segments.** A segment that is a canonical array index (`0`, or digits with no leading zero) does
two things when it meets an array. It takes the element at that position, if there is one. It also acts as
a field name on the array's document elements, like any other field step. So `{"a.0.b": 1}` matches
`{a: [{b: 1}, {b: 2}]}`. `{"a.0.b": null}` matches it too, because its elements have no field named `"0"`.
That second match surprises people, but it is DocumentDB's behaviour (N12) and follows from the rule. An
element taken by position that is neither a document nor an array contributes nothing to later steps.
`00` and `-1` are field names only. On a document, `0` is always a field name.

**Sort** orders by the same values the index would hold for the document. In ascending order that is the
least of them, and in descending order the greatest. *Missing*, a path that finds nothing, an empty
array, and an array taken by its position all sort as `null`. So `{a: [{b: 2}, {b: 1}]}` sorts as 1 ascending
and as 2 descending.

**`distinct`** returns each distinct value the path found, with arrays at the end of the path expanded one
level. *Missing*, and an array taken by its position, contribute nothing.

**Indexes** on `a.b` are now accepted when `a` holds arrays. A document's keys are the values its path
found, with arrays at the end expanded. An array that sorts as `null` is keyed as `null`. The document also
gets a `null` key if the path found *missing* anywhere, or found nothing at all. Meeting an array anywhere on
the path makes the field multikey.

**Unique indexes** refuse two documents with a value in common, as DocumentDB does. What counts as in common
is close to sharing a key, but not the same:

* `{}`, `{a: [{c: 1}]}`, `{a: []}` and `{a: [1, 2]}` all find no `a.b`, so they are duplicates of one another
  (U05–U08, U11–U16).
* An empty array at the end of the path isn't `null`, although it sorts as `null`: under `{a: 1}`, `{a: []}`
  and `{}` can both be there. Two empty arrays can't.
* An array taken by position counts as a whole: under `{"a.0": 1}`, `{a: [[1, 2]]}` clashes with itself and not
  with `{a: [1]}`.
* A document with a value, but where some elements on the way have none (`{a: [{b: 1}, 5]}` under `a.b`, `{a:
  [1, 5]}` under `a.0`), is *partly missing*. It clashes with any other partly missing document. With a
  document that is `null` or lacks the field, **the order matters**: it is accepted if that one is already
  there, but that one is refused if the partly missing one came first. Building an index refuses the pair
  either way.

A compound index may have **several fields through the same array**. `{"a.b": 1, "a.c": 1}` over `{a: [{b:
1, c: 2}, {b: 2, c: 1}]}` holds every pair of a `b` and a `c` from the document: `(1, 2)`, `(1, 1)`, `(2,
2)` and `(2, 1)`. It holds the pairs from different elements too, because filters don't tie the two paths
to one element (F20), and DocumentDB's index answers that filter the same way (I13). A compound index fails
a write if **two of its fields meet different arrays**, such as `{"a.b": 1, x: 1}` over `{a: [{b: 1}], x:
[1, 2]}`. That rule is RFC 0007's. DocumentDB accepts these indexes too (I14, I15).

## Projection

Dotted paths are accepted in `projection` (and `findAndModify`'s `fields`):

* **Inclusion** `{"a.b": 1}` keeps `b` inside `a`. Where `a` is an array, it keeps each element that is a
  document (projected) or an array (projected element by element), and drops the other elements. A
  document lacking `b` is kept as `{}`. Where `a` is a scalar or `null`, `a` is left out.
  `{a: [{b: 1, c: 2}, 5]}` becomes `{a: [{b: 1}]}`.
* **Exclusion** `{"a.b": 0}` removes `b` inside `a`, in every document element; other elements stay.
  `{a: [{b: 1, c: 2}, 5]}` becomes `{a: [{c: 2}, 5]}`.
* Several paths merge: `{"a.b": 1, "a.c": 1}` keeps both fields of each element. A path together with one
  of its prefixes (`{a: 1, "a.b": 1}`) is an error.
* Numeric segments are field names here, never positions (P03), as in DocumentDB.

## Updates: `$set` and `$unset` by position

A numeric segment that meets an array in an update path is a position:

* `{$set: {"a.0.b": 9}}` on `{a: [{b: 1}, {b: 2}]}` gives `{a: [{b: 9}, {b: 2}]}`.
* Setting past the end pads with `null`: `{$set: {"a.4": 9}}` on `{a: [1, 2]}` gives `{a: [1, 2, null,
  null, 9]}`.
* `{$unset: {"a.0": ""}}` leaves `null` in the element's place, so positions don't shift.

A field step on a non-empty array (`$set` or `$unset` of `"a.b"` where `a` is `[{b: 1}]`) remains an error,
as in DocumentDB. Which elements to change would be ambiguous. The positional operators (`$`, `$[]`,
`$[<id>]`) that resolve it are not part of this RFC.

## Aggregation expressions

`"$a.b"` in `$group`, `$replaceRoot` and the other expression places maps over arrays. It gives an array
with `b` of each document element that has one: `[1, 2]` for `{a: [{b: 1}, {b: 2}]}`. Arrays found along
the way are kept whole, not expanded. This is DocumentDB's rule for expressions (G01, G02, G05). It
differs from the filter's, so `$group` by `"$a.b"` groups `{a: [{b: 1}, {b: 2}]}` under the key `[1, 2]`.
A numeric segment is a field name here: `"$a.0"` on an array is `[]`.

## What stays unsupported

`$elemMatch` and any other way to tie conditions to one array element; positional update operators; array
update operators (`$push`, `$pull`, ...); `$slice` and `$elemMatch` projections; compound indexes over two
arrays in one document. Each is rejected with an error, as today.


# Reference Implementation

## The resolver

`document::path` gains the resolver that RFC 0007 placed there, for the `Implicit` traversal that dotted
notation needs. Paths stay field steps only: `Segment::Field` holds every dotted segment, numeric ones
included. The resolver gives canonical-index names their second meaning when they meet an array.
`Segment::Index`, `Wildcard` and `Descend` (explicit positions, JSONPath) are still for later.

```text
walk(value, steps):
  no steps left           → found(value), or positional(value) if value is an array the last step took
                              by its position
  document                → its field steps[0]: walk(field, rest); if absent, found(missing)
  array                   → if steps[0] is a canonical index i < len and element i is a document or array
                              (or rest is empty): walk(element i, rest)
                            for each element that is a document: as for a document above
  anything else           → found(missing)
```

The resolver calls a visitor with each `Found::Value(&Bson)`, `Found::Positional(&Bson)` (an array that
stands for itself only, not its elements) or `Found::Missing`, and reports whether it
met an array (including an array value at the end), and which arrays, by their place in the document, for
the compound index rule below. A visitor means no allocation on the common path. A
canonical index is `0` or digits without a leading zero that fit in `usize`. Longer digit strings are field
names only.

The resolver doesn't yet record provenance (RFC 0007's `ConcretePath` per match). Nothing in this RFC
needs it: it is for tying conditions to one element (`$elemMatch`), positional updates and correlated
compound keys. It is added with the first of those.

Everything whose answers must agree with an index read uses this resolver and nothing else: filter
evaluation, sort keys, `distinct`, index extraction, and through extraction the planner's multikey flags and
union de-duplication. That is the query planning RFC's constraint. Projection, updates and expressions
don't decide which documents a read returns, so an index read can't disagree with them. They follow
DocumentDB's own, different rules (below), and share only the path parsing and the definition of a
canonical index.

## Filters

`Condition::holds` takes the values found, not one optional value:

* `$eq v`: some `Value(x)` equals `v` as a whole or by an element of an array `x`; or `v` is `null` and
  something was `Missing`.
* `$gt`, `$gte`, `$lt`, `$lte`: as `$eq`, per value; `Missing` counts as `null` (today's rule). If either
  side is NaN, both must be, and the operator inclusive.
* A `Positional` array counts as a whole only, in all of these.
* `$in`: any operand's `$eq`. `$exists: b`: whether any `Value` was found, equals `b`.
* `$ne`, `$nin`, `$not`: the negation of `$eq`, `$in` and the inner conditions, over the same values.

A path that finds nothing satisfies no positive condition but `$exists: false`. `Filter::id_equality` is
unchanged: `_id` can't be an array.

## Sort

`SortSpec::key` takes the keys extraction would build for the path (below), as values. Ascending takes the
least and descending the greatest, by `compare_values`, with `null` for the `null` key, which
arrays with no element to key them by have too. Extraction and sort share one function that lists a path's key
values, so they can't drift. The planner's sort rule (an index provides a sort only with its multikey
fields unbounded, and a multikey document is met at its least key going forward and its greatest going
backward) stays correct unchanged: it now holds for paths through arrays as well.

## `distinct`

Each `Value(x)`: the elements of `x` if it is a non-empty array, nothing for `[]`, else `x`. This is
today's rule, applied to every value found. `Missing` contributes nothing (D04),
nor does `Positional`.

## Index extraction

`extract.rs` keeps its shape and uses the resolver:

* A field's keys are each `Value` (arrays expanded, `[]` and a `Positional` array as `null`), plus one
  `null` key if anything was `Missing` or nothing was found (`missing_as_null`, which docdb always sets; without it, the
  missing key). They are de-duplicated per document, as today.
* `multikey[field]` is set if the resolver met an array, as today for an array at the end.
* A document's keys are the cross product of its fields' keys, as today. If more than one field met an
  array, the cross product is allowed when the fields meet the **same arrays**. Take the arrays that every
  such field met. At most one field may have met an array outside them. Otherwise the write fails with
  `IndexError::ParallelArrays`. So `a.b` with `a.c` is accepted where `a` is the only array on either path.
  It is also accepted where `b` is an array too, because only `a.b` met an extra array. It is rejected
  where both `b` and `c` are arrays, or for `a.b` with `x`. RFC 0007 rejected every document in which
  two fields met arrays; this relaxes that rule for fields that share their arrays.
* `IndexError::ArrayInPath` goes away.

These keys are a superset of what any filter on the path needs. A document matching `$eq v` has a key `v`
(or `v`'s first element, or the whole array `v`, which the planner's bounds already cover). A document
matching `null` or `$exists: false` has the `null` key. Ranges over values are covered as before. The
filter is evaluated on every document an index yields, so the extra `null` keys (from `{a: [1, 2]}`, say)
only cost a fetch.

The cross product is what keeps a compound index over one array correct. The planner bounds every field
of a compound index (an equality prefix, then a range). For `{"a.b": 1, "a.c": 1}` it reads the key
`(1, 1)`, which a document matches with `b` from one element and `c` from another (F20). Keying only the
pairs that share an element (correlated keys) would lose such documents. Correlated keys need conditions
tied to one element, which `$elemMatch` would add.

### Claims: what a unique index compares

Keys can't decide what a unique index refuses, because `[]` shares a key with `null` and doesn't clash with it.
So a unique index stores two sets of entries:

```text
I ++ 02 ++ <idx> ++ <key> ++ <doc id>  → 00             what reads scan, as for any index
I ++ 03 ++ <idx> ++ <claim>            → 01 ++ <doc id>  unique only: what is refused twice
```

A document's claims for a field come from the same walk as its keys, which also records what was missing per
element:

* each value, arrays at the end expanded; `[]` and positional arrays as themselves, whole;
* `null` if there is no value;
* *partly missing* if there is one but something was missing. An element that a numeric segment reads both
  by position and by field name counts as missing only by a reading that finds something;
* if the values include an element `[]`, and `null` or a whole array holding it, the empty array, whole;
* if they include a whole array holding `null`, and something was missing, `null` too.

A write that adds `null` also checks that no other document claims *partly missing*. A write that adds *partly
missing* doesn't check for `null`, which gives the order above, except when building, and except for a `null`
that is a value where the partly missing one has an empty array, or a whole array holding a value that is
beside the `null`: `{a: [[0], 5]}` after `{a: {"0": [0, null]}}`, under `a.0`.

A compound index's claims are the cross product of its fields'. Only the first `null` or partly missing field
makes the distinction; in later ones partly missing is `null`.

**Existing data.** Before this RFC, a write that put an array in the middle of an indexed path failed, so its
first version needed no change of format. Keying `[]` as `null` and claims do: index entries are now format 3,
recorded in each index's definition. (Format 2 lacked the claims for values beside a `null`.) An index of an
earlier format isn't read, and writes to its collection fail with
an error that names it, rather than leave it wrong. Creating the same index again rebuilds it, and dropping it
also works. Documents aren't affected. There is no automatic rebuild, as docdb is so far
only on its development branch.

## The planner

No change in rules. Its bounds for `$eq`, `$in`, ranges, `null` and `$exists: false` already assume
keys as above. Several conditions on a path intersect only if the field isn't multikey, and the multikey
flag now covers arrays anywhere on the path. `explain` reports `isMultiKey` from the same flags.

## Projection

`Projection` holds a tree of paths instead of a set of names. It is parsed with today's rules (`_id`, mixing
inclusion and exclusion, value types), plus:

* A path that is a prefix of another (`a` with `a.b`, or a repeat) is `BadValue` (DocumentDB: 31249, P08).
  Paths under `_id` (`"_id.x"`) are `BadValue`: not supported.
* Inclusion, per tree node over a value: a document keeps, in its own field order, each child field that
  is present and whose projection isn't dropped. A leaf keeps the whole value. An array maps over its
  elements: documents and arrays are projected, and other elements are dropped. Anything else is dropped
  (a top-level field so dropped is left out). An empty document stays.
* Exclusion: a document loses each leaf field and recurses into each inner node's field. An array recurses
  into its document and array elements and keeps the rest. Anything else is unchanged.

Cases P01–P09 are the reference.

## Updates

`Operation::Set` and `Operation::Unset` walk the document mutably, one step at a time:

* **Document**: as today (`$set` creates missing documents along the way).
* **Array, with a segment of digits** (any number of them, so `01` is 1, W12): position `i`.
  * `$set` with `i` past the end pads with `null` up to `i`, then continues. Padding more than 1,500,000
    elements is `BadValue` (DocumentDB: 34, W21).
  * `$unset` of a final position sets that element to `null` (W08). A position past the end does nothing
    (W16).
  * An intermediate element that is a scalar or `null` is a `$set` error (W05, W20). `$unset` then does
    nothing, as through a scalar field (W18); the experiment has no case for this.
* **Array, any other segment**: if the array is non-empty, `$set` and `$unset` are both `BadValue` (W01,
  W09). On `[]`, `$set` is `BadValue` (W14) and `$unset` does nothing (W15).
* **Scalar or `null` along the way**: `$set` is `BadValue`, and `$unset` does nothing (W17, W18, as today).

Errors stay `BadValue`, following the aggregate RFC's decision not to adopt DocumentDB's codes (here 28,
9 and 34). The conflict check between paths (W13) is unchanged: it compares segments, so `a.0` and
`a.0.b` conflict. The 16 MiB document limit is checked after the update, as today. Index maintenance
extracts from the whole new document, so updates by position need nothing more.

## Expressions

`Expr::Path` evaluates with its own walk:

```text
eval(value, steps):
  no steps left → value
  document      → its field steps[0]: eval(field, rest), or missing
  array         → [eval(e, steps) for each document element e, leaving out missing results]
  anything else → missing
```

Arrays nested in arrays are left out, and numeric segments are field names (G02, G04, G05). The aggregate
RFC's "missing at the top" rules are unchanged. That RFC's departure G09/D05 goes away.

## Errors

Nothing new: `BadValue` for unsupported or invalid paths and updates, and the existing `ParallelArrays`
message (`BadValue`) for compound indexes. Inserts and updates that a unique index refuses are
`DuplicateKey` (11000), as today.

## Code layout

| File | Change |
|---|---|
| `src/document/path.rs` | the resolver, `Found`, canonical index parsing, key values for a path |
| `src/document/index/extract.rs` | keys from the resolver; `ArrayInPath` removed from `src/document/error.rs` |
| `src/docdb/filter.rs` | `FieldPath` wraps a `DocumentPath`; conditions over every value found |
| `src/docdb/sort.rs` | sort keys from the shared key values |
| `src/docdb/crud.rs` | `distinct` over every value found |
| `src/docdb/projection.rs` | path trees, inclusion and exclusion through arrays |
| `src/docdb/update.rs` | positional `$set` and `$unset` |
| `src/docdb/expr.rs` | expression paths map over arrays |
| module docs | `filter`, `sort`, `projection`, `update`, `expr`, `plan`, `document::path` |

## Testing

* **Differential**, `tests/docdb_differential.rs`: generated reads, and unique indexes over generated
  documents, compared with DocumentDB.
* **Deno**, `test/docdb_array_paths_test.ts`: the experiment's data and cases, with DocumentDB's answers,
  except the departures below, which assert docdb's answer and name the case. Each filter runs three ways:
  scanned (`$natural`), through a multikey index, and on a collection without indexes. Each sort runs both
  in memory and from an index.
* **Rust units**: the resolver on each row of the guide's table; extraction (multikey through arrays, the
  `null` key, the cross product through one array, `ParallelArrays` through two); sort keys equal to the
  least and greatest extracted keys; projection trees; positional updates and their errors.
* **Agreement**: a test that generates small documents of nested arrays, documents and scalars, and
  filters over them, and checks that every index read returns exactly what a scan returns. This is the
  property the shared resolver exists for, and the one DocumentDB fails in I16.

## Phasing

1. **The resolver, filters, sort, `distinct` and index extraction**, in one PR. They must change together,
   or an index read loses documents a scan finds.
2. **Projection and expressions.** They shape what a read returns, and don't affect which documents it
   returns.
3. **Positional `$set` and `$unset`.**


# Drawbacks

* **More index entries, and more `null` keys.** A multikey document has one entry per distinct value, and
  every document whose path finds *missing* or nothing gets a `null` key. Reads for `null` fetch documents
  the filter then rejects, such as `{a: [1, 2]}`.
* **Surprising `null` matches with numeric segments.** `{"a.0.b": null}` matches `{a: [{b: 1}]}` (N12),
  and an ascending sort on `a.0.b` puts such documents first. This is DocumentDB's filter behaviour, kept
  for compatibility.
* **Unique indexes cost a second entry per value**, and whether they accept a partly missing document next to
  a `null` one depends on which came first. That is DocumentDB's behaviour, kept for compatibility.
* **Compound indexes over one array grow quadratically.** `{"lines.sku": 1, "lines.qty": 1}` holds up to
  one entry per pair of distinct values, so a document with 1,000 lines can have up to a million entries.
  Most of them pair values from different elements. They're needed because filters match that way, but
  they cost writes and storage.
* **Three rules, not one.** The filter, projection and expression readings of `a.b` differ, as they do in
  DocumentDB. Only the filter's reading is shared with indexes.
* **Behaviour changes for existing data.** Filters, sorts, `distinct` and `$group` over documents with
  arrays mid-path return different (DocumentDB's) results after this change. `$unset` through a non-empty
  array becomes an error instead of doing nothing.


# Rationale / Alternatives

* **One resolver for everything an index answers.** The query planning RFC requires it: if extraction and
  the filter disagree, an index read silently loses documents. DocumentDB shows the failure: its index on
  `a.0.b` misses a document its scan returns (I16). Sharing the key-value function between extraction and
  sort gives the same guarantee for sorts.
* **Follow DocumentDB's filter semantics exactly**, including numeric segments' second meaning (the
  maintainer's decision). A prototype of the resolver above reproduces every filter and `distinct` case in
  the experiment, including through two levels of arrays (F29–F32, D05).
* **Numeric segments as positions only.** Simpler, but `{"a.0.b": null}` and fields named `"0"` would
  then differ from DocumentDB (N12, N14, I18–I20).
* **Sort as DocumentDB's in-memory sort.** DocumentDB's own index-provided sort disagrees with it (O03 vs
  I17), so no single rule matches both. Taking the index keys keeps docdb's two paths identical.
* **Compound indexes through one array: the cross product** (the maintainer's decision, as DocumentDB
  does). Rejecting them, as RFC 0007 did, makes a common index shape unusable on array data. Correlated keys
  would be smaller, but would lose documents the filter matches (see Index extraction).
* **Compound indexes through two arrays: rejected.** DocumentDB accepts them. A document's entries would
  grow with the product of unrelated arrays' lengths. RFC 0007 rejected them, and the maintainer
  confirmed that.
* **Keep refusing paths through arrays everywhere.** Correct, but filters today don't refuse; they answer
  differently. Making them refuse would break any client whose data has such arrays, and leave the shape
  unqueryable.


# Sources

Each behavioural conclusion above comes from one of these. Documented claims and experimental
observations are kept apart.

* **Papertrail research** (`mongo/papertrail/research`), documented: nothing on paths through arrays. The
  research specifies command shapes, not filter, projection or update semantics.
* **DocumentDB experiment**, observed, in
  `mongo/papertrail/experiments/DocumentDB/results/2026-12-06-pg17-1.2.0-array-paths`: DocumentDB 1.2.0
  (image `ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0`, digest
  `sha256:1d40546ccf53a0229f98a0848b7c3d6d74dc35a9fa535a1d1c8f70e3bed10d23`), driven by
  `array_paths.ts`. It is the source of every case id cited here (F.., N.., O.., P.., D.., G.., I.., U..,
  W..). The resolver's rule is a reading of those cases, checked with a prototype against all of them;
  DocumentDB doesn't document it.
* **DocumentDB experiment**, observed, in
  `mongo/papertrail/experiments/DocumentDB/results/2027-01-01-pg17-1.2.0-divergences`: the same build, driven
  by `divergences.ts`. It is the source of the rules for empty arrays, NaN, arrays taken by position, and
  unique indexes. Its case ids are its own (its U01 isn't the other experiment's).
* **Generated comparison**, observed: `tests/docdb_differential.rs` runs generated reads and unique indexes
  against both servers.
* **Decisions** by the maintainer: where docdb first differed from DocumentDB, it follows it in how an empty
  array sorts, which ranges NaN is in, what a numeric segment landing on an array stands for, and what unique
  indexes on such paths refuse. This RFC covers projection, positional updates and aggregation
  expressions as well as filters; numeric segments follow DocumentDB; compound indexes over two arrays
  are rejected, and over one array are allowed; the resolver is shared only by what an index read must
  agree with (filters, sort, `distinct`, extraction); the behaviour changes for existing data are
  accepted. Error codes stay `BadValue`, by the aggregate RFC's decision.
* **Prior RFCs**: RFC 0007 (the resolver's place, `Implicit` traversal, `ParallelArrays`); the query
  planning RFC (one shared rule for everything an index answers).
* **Departures from DocumentDB**, for review with this RFC:
  * **Sort**: a `null` or scalar element beside documents doesn't make the document sort as `null`
    (O01, document 17). An ascending sort on a numeric segment follows the index keys, so a document
    whose elements lack the field `"0"` sorts as `null` (O03, O05). DocumentDB's index-provided sort does
    the same (I17); its in-memory sort doesn't.
  * **Index reads match scans**: docdb's index on `a.0.b` returns document 19 for `null`, as DocumentDB's
    scan does and its index doesn't (I16).
  * **Compound indexes over two arrays**: two fields that meet different arrays in one document are
    rejected (I14, I15). Through one array they're accepted, as in DocumentDB (I12, I13).
  * **Unique indexes, later writes**: with `{_id: 1}` and then `{_id: 2, a: [1, 5]}` under unique `a.0`,
    DocumentDB refuses any later update of the first, even of another field (T03 of the divergences
    experiment). docdb checks only claims a write adds, so it accepts it.
  * **Compound unique indexes** where more than one field is `null` or partly missing: DocumentDB's answers
    depend on the fields' order and directions, and on what the collection held before (U06 to U10 there), so
    docdb has one rule of its own. The same goes for two paths that start with the same field.
  * **Error codes**: `BadValue` where DocumentDB uses 28, 9, 34 (updates) and 31249 (projection).
  * **`$group` keys**: unchanged from the aggregate RFC. `{a: null}` and `{a: 5}` group under `null` by
    `"$a.b"`, where DocumentDB gives them a group with no `_id` (G01).


# Unresolved Questions

None at present. The one open question (compound indexes through the same array) was settled after
review: they're allowed, with cross-product keys (see Index extraction).
