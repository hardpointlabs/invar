//! `explain`: which access path a `find` uses, and, at the `executionStats`
//! verbosity, what running it examined (query planning RFC, "`explain`").
//!
//! The reply has `explainVersion: 2`, `queryPlanner` with `namespace` and
//! `winningPlan`, `executionStats` if asked for, and `ok`. `winningPlan` is a
//! tree of stages, `{stage, ..., inputStage}`, from the access path up:
//!
//! * `COLLSCAN` for a scan of the records no index narrowed (no usable
//!   index, or a `$natural` hint);
//! * `FETCH` over `IXSCAN` for an index scan, and for the records read as
//!   the `_id` index (an `_id` lookup, or a hint of `_id_`). `IXSCAN` names
//!   the index, its `direction` (`Forward`, or `Backward` when reading the
//!   index in reverse provides the sort), and `indexUsage` with `isMultiKey`
//!   and `bounds`, one string meant for people;
//! * `FETCH` over `OR` for a union of an `$or`'s branches, with one `IXSCAN`
//!   per branch in `inputStages`, in branch order;
//! * `SORT`, with `sortKey`, if the documents are sorted in memory;
//! * `LIMIT` on top if there is a `limit`. `skip` has no stage.
//!
//! With `executionStats` the read runs to the end, in one snapshot, and each
//! stage reports `nReturned`: for `IXSCAN` the documents it yielded, for
//! `OR` those left once documents an earlier branch yielded are skipped, for
//! `FETCH` and `COLLSCAN` those that matched the filter (skipped ones
//! included), for `SORT` the same, and for `LIMIT` those returned.
//! `IXSCAN` adds `totalKeysExamined`.

use std::time::Instant;

use bson::{doc, Bson, Document};
use document::{Direction, IndexBounds, IndexDefinition, Interval, ScanDirection};
use kv::kv::TxIsolation;

use crate::command::{Command, Context};
use crate::crud::{bad_value, execute_find, plan_find, BranchStats, FindCommand, ReadStats};
use crate::error::CommandError;
use crate::plan::{Access, Branch, IndexPlan, Plan, ID_INDEX};

/// How much `explain` reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verbosity {
    QueryPlanner,
    /// `executionStats`, or `allPlansExecution`, which is the same: only one
    /// plan is ever considered.
    ExecutionStats,
}

pub async fn explain(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let Some(Bson::Document(inner)) = body.get("explain") else {
        return Err(bad_value("explain needs a command document"));
    };
    let verbosity = match body.get("verbosity") {
        Some(Bson::String(v)) if v == "executionStats" || v == "allPlansExecution" => {
            Verbosity::ExecutionStats
        }
        // An unknown verbosity is taken as the default, as on DocumentDB.
        None | Some(Bson::String(_)) => Verbosity::QueryPlanner,
        Some(_) => return Err(bad_value("'verbosity' must be a string")),
    };
    if inner.keys().next().map(String::as_str) != Some("find") {
        return Err(bad_value("Unrecognized explain command."));
    }
    let find = FindCommand::parse(Command {
        db: cmd.db,
        body: inner,
        sequences: &[],
        transaction: None,
    })?;

    let collection = ctx.collection(&find.ns);
    let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
    let explained = async {
        // A hint that names no index, on a collection that doesn't exist,
        // gives an empty read: there is nothing to scan.
        let plan = plan_find(&*tx, &collection, &find).await?.unwrap_or(Plan {
            access: Access::CollScan,
            sort_provided: false,
        });
        let execution = match verbosity {
            Verbosity::QueryPlanner => None,
            Verbosity::ExecutionStats => {
                let started = Instant::now();
                let (stats, returned) = execute_find(&*tx, &collection, &find, &plan).await?;
                Some((stats, returned, started.elapsed().as_millis()))
            }
        };
        Ok::<_, CommandError>((plan, execution))
    }
    .await;
    tx.discard();
    let (plan, execution) = explained?;

    let mut reply = doc! {
        "explainVersion": 2,
        "queryPlanner": {
            "namespace": find.ns.full_name(),
            "winningPlan": stages(&find, &plan, None),
        },
    };
    if let Some((stats, returned, millis)) = execution {
        reply.insert(
            "executionStats",
            doc! {
                "nReturned": returned as i64,
                "executionTimeMillis": i64::try_from(millis).unwrap_or(i64::MAX),
                "totalKeysExamined": stats.keys_examined as i64,
                "totalDocsExamined": stats.docs_examined as i64,
                "executionStages": stages(&find, &plan, Some((&stats, returned))),
            },
        );
    }
    reply.insert("ok", 1);
    Ok(reply)
}

/// The plan's stage tree, with each stage's counts if the read ran.
fn stages(find: &FindCommand, plan: &Plan, ran: Option<(&ReadStats, u64)>) -> Document {
    let counted = |mut stage: Document, n: fn(&ReadStats, u64) -> u64| {
        if let Some((stats, returned)) = ran {
            stage.insert("nReturned", n(stats, returned) as i64);
        }
        stage
    };
    // An index scan, with what it yielded and the keys it read if it ran.
    let ixscan = |name: &str,
                  direction: ScanDirection,
                  multikey: bool,
                  bounds: String,
                  counts: Option<BranchStats>| {
        let direction = match direction {
            ScanDirection::Forward => "Forward",
            ScanDirection::Backward => "Backward",
        };
        let mut stage = doc! {
            "stage": "IXSCAN",
            "indexName": name,
            "direction": direction,
            "indexUsage": { "isMultiKey": multikey, "bounds": [bounds] },
        };
        if let Some(counts) = counts {
            stage.insert("nReturned", counts.yielded as i64);
            stage.insert("totalKeysExamined", counts.keys_examined as i64);
        }
        stage
    };
    let id_lookup = |id: &Bson, counts| {
        ixscan(
            ID_INDEX,
            ScanDirection::Forward,
            false,
            format!("_id: {}", Interval::point(id.clone())),
            counts,
        )
    };
    let index_scan = |index: &IndexPlan, counts| {
        ixscan(
            &index.def.name,
            index.direction,
            index.def.multikey.iter().any(|m| *m),
            describe_bounds(&index.def, &index.bounds),
            counts,
        )
    };
    let totals = ran.map(|(stats, _)| BranchStats {
        keys_examined: stats.keys_examined,
        yielded: stats.yielded,
    });
    let index = match &plan.access {
        Access::CollScan => None,
        Access::IdLookup(id) => Some(id_lookup(id, totals)),
        Access::IdIndexScan => Some(ixscan(
            ID_INDEX,
            ScanDirection::Forward,
            false,
            format!("_id: {}", Interval::all()),
            totals,
        )),
        Access::Index(index) => Some(index_scan(index, totals)),
        Access::Union(branches) => {
            let inputs: Vec<Bson> = branches
                .iter()
                .enumerate()
                .map(|(i, branch)| {
                    let counts =
                        ran.map(|(stats, _)| stats.branches.get(i).copied().unwrap_or_default());
                    Bson::Document(match branch {
                        Branch::IdLookup(id) => id_lookup(id, counts),
                        Branch::Index(index) => index_scan(index, counts),
                    })
                })
                .collect();
            Some(counted(
                doc! { "stage": "OR", "inputStages": inputs },
                |stats, _| stats.yielded,
            ))
        }
    };
    let mut stage = match index {
        None => counted(doc! { "stage": "COLLSCAN" }, |stats, _| stats.matched),
        Some(ixscan) => counted(
            doc! { "stage": "FETCH", "inputStage": ixscan },
            |stats, _| stats.matched,
        ),
    };
    if let Some(sort) = find.sort.as_ref().filter(|_| find.sorts_in_memory(plan)) {
        let sort_key: Vec<Bson> = sort
            .keys()
            .iter()
            .map(|(path, ascending)| {
                let mut key = Document::new();
                key.insert(path.to_string(), if *ascending { 1 } else { -1 });
                Bson::Document(key)
            })
            .collect();
        stage = counted(
            doc! { "stage": "SORT", "sortKey": sort_key, "inputStage": stage },
            |stats, _| stats.matched,
        );
    }
    if find.limit.is_some() {
        stage = counted(
            doc! { "stage": "LIMIT", "inputStage": stage },
            |_, returned| returned,
        );
    }
    stage
}

/// An index scan's bounds, for people: each field's intervals, such as
/// `a: [5, 5]; b (descending): [MinKey, MaxKey]`.
fn describe_bounds(def: &IndexDefinition, bounds: &IndexBounds) -> String {
    def.fields
        .iter()
        .zip(&bounds.fields)
        .map(|(field, bounds)| {
            let intervals: Vec<String> = bounds.intervals().iter().map(|i| i.to_string()).collect();
            let direction = match field.direction {
                Direction::Asc => "",
                Direction::Desc => " (descending)",
            };
            format!("{}{direction}: {}", field.path, intervals.join(", "))
        })
        .collect::<Vec<_>>()
        .join("; ")
}
