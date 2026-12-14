# Invar

Invar is a lightweight document DB which supports the Redis wire protocol and a small but growing subset of Redis
commands. It uses LSM-trees for persistence and supports multiple implementations to facilitate local development (with
Fjall and real production deployment with SlateDB).

Invar's focus is on operational simplicity and durability, not outright performance. The choice of SlateDB was
deliberate: offer a document DB that Redis clients can speak to, but has well-defined transactional guarantees without
the operational complexity of managing a normal stateful workload.

Invar only supports single-writers per key-value store; it's designed to be light enough to be scaled horizontally,
with many instances + key-value stores running in parallel as discrete datasets.

## Global requirements

* Correctness comes before everything: this is not an in-memory data store; the loss of unintended modification of data is never acceptable
* Minimise code churn: avoid refactorings unrelated to the task at hand, and if significant amount of adjacent code is being churned, ask the user what to do
* Do not speculate on public API behavior: if some functionality is not clear, ask the user rather than guessing.

Be sure to understand the thoughts and motivations in any approved RFCs, which live in the `./rfcs` folder, and 
be careful not to violate any prior functional decisions that were made there.

## Tech stack

The project is a Cargo-based Rust project.

## Overall structure

Directory layout follows Cargo packaging norms, save for the integration tests, which use Deno/TypeScript and some shell
scripting.

- `./src`: implementation source
- `./src/kv`: vendor-neutral abstraction over LSM-tree-based key-value stores. Gives a single interface to build upon with common minimum consistency and isolation guarantees
- `./src/redis` package: main implementation code for the Redis listener. This includes RESP protocol parsing and the command implementations themselves
- `./src/document`: protocol-neutral embedded document storage engine (BSON documents, collections, indexes) over `kv`, per the document storage crate RFC
- `./src/docdb`: MongoDB wire protocol listener (framing, command dispatch, ObjectIds). A clean-room implementation built only from the specs in `./mongo/papertrail/research`: do not consult MongoDB's own documentation or any non-Apache-licensed code when working on it
- `test`: a test suite where Deno boots a test script containing a Redis client (or, for docdb, the MongoDB driver), and runs through a set of commands with known expected responses, and evaluates the correctness of what comes back to the client. `run-tests.sh` starts one Redis daemon and one docdb daemon for it

## Development

This is a normal Rust project. To build:

`cargo build`

To run, the storage backend is a mandatory flag. For example, invoke the resulting executable as `./target/debug/invar --backend fjall` to spin up a daemon with Fjall whose Redis listener binds to `0.0.0.0:6379`. Use `--redis-addr` to bind elsewhere (`host:port`, or a Unix socket path). Pass `--docdb-addr <host:port>` to serve the MongoDB wire protocol instead: a process serves either Redis (with its optional HTTP listener) or docdb, never both, so `--docdb-addr` can't be combined with `--redis-addr` or `--http-addr`. Run `invar --help` for the other options.

## Branching strategy

Create a new branch based on latest master for new feature development. Create a PR with a clear description of changes made once you're ready and wait for the checks to pass before merging. Direct pushes to master are blocked.

Commit subjects must follow Conventional Commits (`type(scope): description`), because git-cliff builds the changelog from
them. Allowed types: feat, fix, perf, revert, docs, test, ci, build, chore, style, refactor, rfc. Only `feat`, `fix`,
`perf`, `revert` and `rfc` appear in the changelog. Hidden types are still valid in commit messages. Enforced locally by `.githooks/commit-msg` (enable in a fresh
clone with `git config core.hooksPath .githooks`) and in CI by the `commit_messages` job on PRs; GitHub merge commits are exempt.

### Exception: `docdb` (MongoDB wire compatibility) work

MongoDB wire-protocol compatibility (internally called `docdb`, e.g. the `docdb` crate and related names) is a
long-running feature developed on the long-lived `docdb` branch, deliberately kept away from `master` for now. The
maintainer periodically merges `master` *into* `docdb`; `docdb` is never merged into `master` as part of regular work.

For any task that touches `docdb`/MongoDB-related work:

* Branch from the latest `docdb` branch, **not** `master`
* Open PRs targeting `docdb`, **never** `master`
* Before submitting the PR, check whether `docdb` is behind `master`; if so, rebase your branch onto the latest `master`
  changes first (i.e. bring master's new commits into your branch), then open the PR against `docdb`
* Everything else in this document (Conventional Commits, tests, clippy, etc.) still applies

## Test

As a general rule, prefer the highest level of test abstraction available- this means the repertoire of integration tests
in various JSON files in `./test`. Where it's not possible to reliably reproduce a bug without direct interaction with the KeyValueStore,
Tokio or other Invar internals, Rust-based unit tests are OK.

* To run all Rust-based unit tests, run `cargo test --workspace`
* To run al the unit tests + the integration tests, run `./run-tests.sh` from the project root
* Ensure `cargo clippy` doesn't emit any warnings caused by your modifications
* Differential tests in `./tests/*_differential.rs` send generated command sequences to Invar and to stock Valkey
  and compare every reply. They're skipped unless `valkey-server` is on `PATH` or `INVAR_VALKEY_SERVER` names one,
  e.g. `INVAR_VALKEY_SERVER=/path/to/valkey-server PROPTEST_CASES=2000 cargo test --test list_differential`. See
  `./tests/common/mod.rs` for `INVAR_DIFF_SURVEY` and `INVAR_DIFF_MATCH`, which help triage what they find
* `./tests/docdb_differential.rs` does the same for docdb against Microsoft's DocumentDB. It's skipped unless
  `INVAR_DOCUMENTDB_URI` names a running DocumentDB (see its module docs, and
  `./mongo/papertrail/experiments/DocumentDB/README.md` for running the container)
* `ANALYZE` cases in `./test/redis-commands.json` assert exact KV operation counts (RFC 0006). If a change alters
  how a command uses the store on purpose, update their expected counts in the same change

## Redis key structure

Redis has a couple of concepts that don't map naturally to an LSM tree's flat keyspace, such as:

* What redis calls a `db`, which to all intents and purposes is a namespace
* Compound data structures: lists, sets, e.t.c which under the hood will be represented by multiple keys which contain a combination of user-provided data as well as internal references to other keys

The layout for keys is as follows:

For public keys (i.e. user-accessible keys):

`<current DB>:<keyname>`

For internal (i.e. non-user-accessible keys):

`-<current DB>:<keyname>:<rest...>`

The semantics of how internal keys reference each other is specific to each data structure. See inline comments
(e.g. for the paged list implementation in `./src/redis/list.rs`) for more details relating to a particular key layout
