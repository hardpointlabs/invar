# Experiments against DocumentDB

Where behaviour docdb must reproduce is ambiguous, and `mongo/papertrail/research` doesn't settle it, we
run experiments against Microsoft's MIT-licensed [DocumentDB](https://github.com/microsoft/documentdb)
and record what it does. This folder holds those experiments and their results.

## Rules of engagement

* DocumentDB and its public documentation are a reference for externally observable behaviour only:
  replies, errors, plan choices, `explain` output.
* Invar implements that behaviour independently, in its own architecture. No DocumentDB source code is
  copied or adapted, and no documentation prose or diagrams are reproduced.
* Every conclusion records its source, and documented claims are kept apart from observations:
  * **documented**: the project's documentation says so;
  * **observed**: an experiment here showed it, on a named build.
* Where Invar adopts DocumentDB's behaviour (error codes and messages, for example), the RFC or code that
  adopts it says so and points at the observation.

The clean-room rule for docdb still applies: no MongoDB documentation, and no code that isn't
Apache-licensed. The experiments only drive DocumentDB through the MongoDB Node driver that the
integration tests already use.

## Layout

| Path | What |
|---|---|
| `<experiment>.ts` | A Deno script. It creates its own data, sends raw commands, and writes every reply (or error code, name and message) as JSON. |
| `results/<date>-<build>/` | One run: the JSON each script wrote, and a `README.md` giving the build, the environment and what was observed, case by case. |

Experiments:

| Script | Question |
|---|---|
| `hint_explain.ts` | What `hint` does on `find` and other commands, its errors, and the shape of `explain`. |
| `sort_only.ts` | Whether an index is read for a sort when the filter bounds none of its fields, and what happens to a sort in the reverse of an index's order. |
| `aggregate.ts` | What `aggregate` and `distinct` do for the subset Axon and the drivers' `countDocuments` send: the envelope and cursor, `$match`, `$group` with `$first` and `$sum`, `$replaceRoot`, `$sort`, `$project`, `$skip`, `$limit`, and what the Node driver's helpers send. |
| `create_buildinfo.ts` | What `create` does with a collection that exists, invalid names and each option, and what `buildInfo` replies and the driver sends for it. |
| `array_paths.ts` | What a dotted path does where it meets an array, in filters, numeric segments, sort, projection, `distinct`, aggregation expressions, multikey and unique indexes, and `$set`/`$unset`. |
| `divergences.ts` | Four places where generated tests found docdb differing: where an empty array sorts, which ranges NaN is in, what a numeric segment that lands on an array stands for, and which documents a unique index on a path through an array refuses. |
| `inc.ts` | What the `$inc` update operator does: the sum's type, overflow, missing and non-numeric fields, amounts that aren't numbers, paths, conflicts, and `findAndModify`. |
| `write_concern.ts` | Which `writeConcern` values are accepted or refused, on writes, on other commands and on `commitTransaction`, and whether any gets a `writeConcernError`. |

## Running DocumentDB

Use a released `documentdb-local` image and record its tag and digest in the run's `README.md`. Images
under `ghcr.io/microsoft/documentdb/documentdb-local` stopped at 0.104, which predates `hint` support;
current releases are under `ghcr.io/documentdb/documentdb/documentdb-local`.

```sh
docker pull ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0
```

Turn off usage telemetry: pass `--disable-usage-telemetry` and set `NO_ANALYTICS=1` and `DO_NOT_TRACK=1`.

The gateway listens on IPv6 by default and fails to start where IPv6 is unavailable ("Address family not
supported"). If so, copy its configuration out of the image, set `UseLocalHost` to `true`, and mount the
copy over the original:

```sh
IMAGE=ghcr.io/documentdb/documentdb/documentdb-local:pg17-1.2.0
CONF=/home/documentdb/gateway/pg_documentdb_gw/SetupConfiguration.json
docker run --rm --entrypoint cat "$IMAGE" "$CONF" \
  | sed 's/"UseLocalHost": false/"UseLocalHost": true/' > SetupConfiguration.json

docker run -d --name documentdb --network host \
  -e NO_ANALYTICS=1 -e DO_NOT_TRACK=1 \
  -v "$PWD/SetupConfiguration.json:$CONF:ro" \
  "$IMAGE" --disable-usage-telemetry --skip-init-data --username tester --password tester-pw
```

The gateway listens on port 10260 and accepts connections without TLS.

## Running an experiment

From this folder, with Deno 2 (the integration tests' import map provides the driver):

```sh
deno run --allow-net --allow-env --allow-write --allow-read --config ../../../../test/deno.json \
  hint_explain.ts results/<date>-<build>/hint_explain.json
```

The connection string defaults to the credentials above. Set `DOCUMENTDB_URI` to use another. Each script
drops and recreates its own database, so a run is repeatable.
