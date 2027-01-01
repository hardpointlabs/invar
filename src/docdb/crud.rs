//! `find`, `distinct`, `getMore`, `killCursors`, `insert`, `update`,
//! `delete` and `findAndModify`
//! (`mongo/papertrail/research/05-core-command-specifications.md`; `distinct`
//! per the aggregate/distinct RFC).
//!
//! # Reads
//!
//! `find` reads its first batch from one snapshot. If more documents may
//! follow, it opens a cursor (see [`crate::cursor`]) that `getMore` pages
//! through. A batch ends at `batchSize` documents, at the `find`'s `limit`, or
//! once it holds [`MAX_BATCH_BYTES`] of documents (always at least one).
//!
//! Where the documents come from is planned (see [`crate::plan`]): an `_id`
//! equality on a scalar reads that one record, a filter an index can narrow
//! scans that index within bounds, an `$or` may scan one index per branch,
//! and anything else scans the records in key order. Whatever the access path, every document it yields is checked
//! against the whole filter. Without a `sort` the order is the access path's
//! and nothing more is promised. A `hint` forces the access path.
//!
//! With a `sort` the chosen index may provide the order; then the read pages
//! like an unsorted one, and stops at the `limit`. Otherwise (see
//! [`crate::sort`]) the matching documents are all read, sorted (ties in id
//! order), and cut down by `skip` and `limit` before the first batch is cut.
//! They can't be paged by position, so what's left after the first batch is
//! kept in the cursor, in memory. The documents read are capped at
//! [`MAX_SORT_BYTES`]; a `find` that matches more fails rather than use the
//! memory.
//!
//! Write commands find their targets through the planner too (with a
//! `hint`, if a statement has one), reading every target before writing
//! any. Without a `sort`, a statement that changes one document changes the
//! first match its access path yields.
//!
//! # Writes
//!
//! A write command's statements all run in one transaction, which commits
//! once they're done: with `ordered: true` (the default) the statements up to
//! the first failed one, with `ordered: false` every statement that didn't
//! fail. Failed statements are reported in `writeErrors`. If the commit loses
//! a write conflict to a concurrent writer, the whole command reruns, up to
//! the configured retry count.
//!
//! A failed statement leaves nothing written. A write to one document that
//! a unique index refuses writes nothing, but a multi-document update can be
//! refused at its second document, after writing the first; the transaction
//! can't undo just that, so the command is rerun from the start with that
//! statement failed.
//!
//! Every write command holds its collection's read gate
//! ([`Context::gates`]) for its whole run, reruns included, so no index is
//! built or dropped under it.
//!
//! # In a client's transaction
//!
//! The same commands run in a transaction the client opened (see
//! [`crate::transaction`]) by way of [`CommandTx`], whose `commit` and
//! `discard` then do nothing: the transaction ends when the client, or an
//! error, ends it. The gates are the transaction's to hold, and nothing is
//! rerun.

use std::collections::{HashSet, VecDeque};

use bson::{doc, Bson, Document};
use document::path::{resolve, Found};
use document::{
    Collection, DocumentId, EntryPosition, IndexScan, IndexScanSpec, Scan, ScanSpec, Stored,
};
use kv::kv::Tx;

use crate::command::{Command, Context, MAX_WRITE_BATCH_SIZE};
use crate::cursor::{CursorSource, CursorState, Passed, ReadCursor, Resume};
use crate::error::{index_error, write_error, CommandError, ErrorCode};
use crate::expr::group_key;
use crate::filter::{FieldPath, Filter};
use crate::namespace::{encode_id, prepare_insert, Namespace};
use crate::plan::{self, Access, Branch, Hint, IndexPlan, Plan};
use crate::projection::{project_all, Projection};
use crate::sort::{compare_values, SortSpec};
use crate::transaction::{write_gate, CommandTx, Transaction};
use crate::update::Update;
use crate::wire::MAX_BSON_OBJECT_SIZE;

/// A batch stops growing once its documents add up to this many bytes.
pub const MAX_BATCH_BYTES: usize = MAX_BSON_OBJECT_SIZE;

/// The most document bytes a sorting `find` reads. Matches the 100 MiB
/// MongoDB allows a sort without disk use.
pub const MAX_SORT_BYTES: usize = 100 * 1024 * 1024;

/// `find` options that would change which documents come back, or in what
/// order, and aren't implemented. Rejected rather than ignored.
const UNSUPPORTED_FIND_OPTIONS: &[&str] = &[
    "collation",
    "min",
    "max",
    "let",
    "returnKey",
    "showRecordId",
    "tailable",
    "awaitData",
    "oplogReplay",
];

/// A parsed `find` (also what `explain` explains).
#[derive(Debug, Clone)]
pub(crate) struct FindCommand {
    pub ns: Namespace,
    pub filter: Filter,
    pub skip: u64,
    pub limit: Option<u64>,
    /// Return one batch and close the cursor (`singleBatch`, or a negative
    /// `limit`).
    pub single_batch: bool,
    pub batch_size: Option<u64>,
    pub sort: Option<SortSpec>,
    pub projection: Option<Projection>,
    pub hint: Option<Hint>,
}

impl FindCommand {
    pub fn parse(cmd: Command<'_>) -> Result<Self, CommandError> {
        let body = cmd.body;
        let ns = Namespace::new(cmd.db, string_field(body, "find")?)?;
        let filter = parse_filter(body.get("filter"))?;
        for option in UNSUPPORTED_FIND_OPTIONS {
            if is_set(body.get(*option)) {
                return Err(bad_value(format!(
                    "find option '{option}' is not supported"
                )));
            }
        }
        let skip = non_negative(body, "skip")?.unwrap_or(0);
        // A negative limit means "this many, in one batch".
        let (limit, negative_limit) = match integer(body, "limit")? {
            Some(l) if l < 0 => (Some(l.unsigned_abs()), true),
            Some(0) | None => (None, false),
            Some(l) => (Some(l as u64), false),
        };
        let single_batch = negative_limit || bool_field(body, "singleBatch", false)?;
        let batch_size = non_negative(body, "batchSize")?.filter(|n| *n > 0);

        let sort = match body.get("sort") {
            None | Some(Bson::Null) => None,
            Some(Bson::Document(d)) => SortSpec::parse(d)?,
            Some(_) => return Err(bad_value("'sort' must be a document")),
        };
        let projection = parse_projection(body.get("projection"), "projection")?;
        let hint = body.get("hint").map(Hint::parse).transpose()?;
        Ok(Self {
            ns,
            filter,
            skip,
            limit,
            single_batch,
            batch_size,
            sort,
            projection,
            hint,
        })
    }

    /// Whether the documents are read and sorted in memory, rather than in
    /// the access path's order.
    pub fn sorts_in_memory(&self, plan: &Plan) -> bool {
        self.sort.is_some() && !plan.sort_provided
    }
}

/// Plans `find`'s read in `tx`'s snapshot. `None` if the read can only be
/// empty (see [`plan_read`]).
pub(crate) async fn plan_find(
    tx: &dyn Tx,
    collection: &Collection,
    find: &FindCommand,
) -> Result<Option<Plan>, CommandError> {
    plan_read(
        tx,
        collection,
        &find.filter,
        find.sort.as_ref(),
        find.hint.as_ref(),
    )
    .await
}

/// Plans a read in `tx`'s snapshot, against the collection's `Ready`
/// indexes. `None` if the read can only be empty: a hint that names no
/// index, on a collection that doesn't exist, isn't an error (as on
/// DocumentDB). On a collection that does, it is [`plan::hint_not_found`].
pub(crate) async fn plan_read(
    tx: &dyn Tx,
    collection: &Collection,
    filter: &Filter,
    sort: Option<&SortSpec>,
    hint: Option<&Hint>,
) -> Result<Option<Plan>, CommandError> {
    let indexes = collection.indexes(tx).await?;
    match plan::plan(filter, sort, &indexes, hint) {
        Ok(plan) => Ok(Some(plan)),
        Err(_) if hint.is_some() && !collection.exists(tx).await? => Ok(None),
        Err(e) => Err(e),
    }
}

pub async fn find(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    run_find(ctx, cmd.transaction, FindCommand::parse(cmd)?).await
}

/// Runs a parsed `find` (or an `aggregate` that is one): its first batch,
/// and a cursor if more may follow.
pub(crate) async fn run_find(
    ctx: &Context,
    transaction: Option<&Transaction>,
    find: FindCommand,
) -> Result<Document, CommandError> {
    let ns = find.ns.clone();
    let collection = ctx.collection(&ns);
    let tx = CommandTx::begin(ctx, transaction, false).await?;
    let read = async {
        let Some(plan) = plan_find(&*tx, &collection, &find).await? else {
            return Ok(None);
        };
        let mut stats = ReadStats::default();
        let read = if find.sorts_in_memory(&plan) {
            let sort = find.sort.as_ref().expect("sorts in memory");
            let sorted = read_sorted(
                &*tx,
                &collection,
                &plan.access,
                &find.filter,
                &[],
                sort,
                find.skip,
                find.limit,
                &mut stats,
            )
            .await?;
            FirstRead::Sorted(sorted)
        } else {
            let batch = read_batch(
                &*tx,
                &collection,
                &plan.access,
                &find.filter,
                &[],
                None,
                find.skip,
                min_some(find.batch_size, find.limit),
                &mut stats,
            )
            .await?;
            FirstRead::Batch(batch)
        };
        log_read(&ns, &plan.access, &stats, "find");
        Ok::<_, CommandError>(Some((plan, read)))
    };
    let read = read.await;
    tx.discard();
    let Some((plan, read)) = read? else {
        return Ok(cursor_reply(0, &ns, "firstBatch", vec![]));
    };

    let FindCommand {
        filter,
        limit,
        single_batch,
        batch_size,
        sort,
        projection,
        ..
    } = find;
    let batch = match read {
        FirstRead::Sorted(mut buffer) => {
            let docs = take_batch(&mut buffer, min_some(batch_size, limit));
            let docs = project_all(projection.as_ref(), docs);
            let id = if buffer.is_empty() || single_batch {
                0
            } else {
                ctx.cursors.open(CursorState {
                    ns: ns.clone(),
                    source: CursorSource::Sorted(buffer),
                    remaining: None,
                    projection,
                    transaction: transaction.map(Transaction::id),
                })
            };
            return Ok(cursor_reply(id, &ns, "firstBatch", docs));
        }
        FirstRead::Batch(batch) => batch,
    };

    let remaining = limit.map(|l| l - batch.docs.len() as u64);
    let docs = project_all(projection.as_ref(), batch.docs);
    let id = match batch.resume_after {
        Some(resume_after) if !single_batch && remaining != Some(0) => {
            ctx.cursors.open(CursorState {
                ns: ns.clone(),
                source: CursorSource::Read(Box::new(ReadCursor {
                    filter,
                    sort,
                    access: plan.access,
                    resume_after: Some(resume_after),
                    passed: vec![],
                })),
                remaining,
                projection,
                transaction: transaction.map(Transaction::id),
            })
        }
        _ => 0,
    };
    Ok(cursor_reply(id, &ns, "firstBatch", docs))
}

/// `distinct`: the values at `key` in the documents `query` matches, each
/// once by `$eq` (the first seen kept), in sort order. `key` is read
/// through arrays as a filter reads it, and an array it finds contributes
/// its elements. The reply must fit in one BSON document.
pub async fn distinct(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "distinct")?)?;
    if is_set(body.get("collation")) {
        return Err(bad_value("distinct option 'collation' is not supported"));
    }
    let key = match body.get("key") {
        None => return Err(bad_value("'key' is required")),
        Some(Bson::String(k)) if k.is_empty() => return Err(bad_value("'key' must not be empty")),
        Some(Bson::String(k)) => {
            FieldPath::parse(k).map_err(|e| bad_value(format!("'key' {k}: {e}")))?
        }
        Some(_) => return Err(type_mismatch("'key' must be a string")),
    };
    let filter = match body.get("query") {
        None | Some(Bson::Null) => Filter::all(),
        Some(Bson::Document(d)) => Filter::parse(d)?,
        Some(_) => return Err(type_mismatch("'query' must be a document")),
    };
    let hint = body.get("hint").map(Hint::parse).transpose()?;

    let collection = ctx.collection(&ns);
    let tx = CommandTx::begin(ctx, cmd.transaction, false).await?;
    let read = async {
        let mut values = vec![];
        let Some(plan) = plan_read(&*tx, &collection, &filter, None, hint.as_ref()).await? else {
            return Ok(values);
        };
        let mut seen = HashSet::new();
        // A lower bound on the reply's `values` array: each element takes
        // at least its type byte and a two-byte name besides its value.
        let mut bytes = 0;
        let mut stats = ReadStats::default();
        read_matches(
            &*tx,
            &collection,
            &plan.access,
            &filter,
            &[],
            None,
            &mut stats,
            |stored, _| {
                let mut add = |value: &Bson| {
                    if seen.insert(group_key(value)?) {
                        bytes += value_len(value) - 4;
                        if bytes > MAX_BSON_OBJECT_SIZE {
                            return Err(distinct_too_large());
                        }
                        values.push(value.clone());
                    }
                    Ok(())
                };
                // Each value the key finds, through arrays as a filter reads
                // it, with an array there counted by its elements; missing
                // contributes nothing, nor does an array taken by position.
                let mut found = vec![];
                resolve(&stored.doc, key.segments(), &mut |f| {
                    if let Found::Value(v) = f {
                        found.push(v);
                    }
                });
                for value in found {
                    match value {
                        Bson::Array(items) => items.iter().try_for_each(&mut add)?,
                        value => add(value)?,
                    }
                }
                Ok(true)
            },
        )
        .await?;
        log_read(&ns, &plan.access, &stats, "distinct");
        Ok::<_, CommandError>(values)
    };
    let read = read.await;
    tx.discard();
    let mut values = read?;
    values.sort_by(compare_values);
    let reply = doc! { "values": values, "ok": 1 };
    if encoded_len(&reply) > MAX_BSON_OBJECT_SIZE {
        return Err(distinct_too_large());
    }
    Ok(reply)
}

fn distinct_too_large() -> CommandError {
    bad_value(format!(
        "distinct's values add up to more than the {MAX_BSON_OBJECT_SIZE} bytes a reply can hold"
    ))
}

/// A `find`'s first read: a batch, or every match sorted in memory.
enum FirstRead {
    Batch(Batch),
    Sorted(VecDeque<Document>),
}

pub async fn get_more(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let id = match body.get("getMore") {
        Some(Bson::Int64(id)) => *id,
        Some(Bson::Int32(id)) => *id as i64,
        _ => return Err(bad_value("getMore needs a cursor id")),
    };
    let collection_name = string_field(body, "collection")?;
    let batch_size = non_negative(body, "batchSize")?.filter(|n| *n > 0);

    let mut state = ctx
        .cursors
        .take(id, cmd.transaction.map(Transaction::id))
        .ok_or_else(|| {
            CommandError::new(
                ErrorCode::CursorNotFound,
                format!("cursor id {id} not found"),
            )
        })?;
    if state.ns.db != cmd.db || state.ns.collection != collection_name {
        let ns = state.ns.full_name();
        ctx.cursors.restore(id, state);
        return Err(bad_value(format!(
            "cursor id {id} belongs to namespace {ns}"
        )));
    }

    let cursor = match &state.source {
        CursorSource::Sorted(_) => None,
        CursorSource::Read(cursor) => Some(cursor.clone()),
    };
    if let Some(cursor) = cursor {
        let collection = ctx.collection(&state.ns);
        let read = async {
            let tx = CommandTx::begin(ctx, cmd.transaction, false).await?;
            let next = read_next(&*tx, &collection, &state, cursor, batch_size).await;
            tx.discard();
            next
        };
        match read.await {
            Ok(Next::Batch(mut cursor, batch)) => {
                state.remaining = state.remaining.map(|r| r - batch.docs.len() as u64);
                let docs = project_all(state.projection.as_ref(), batch.docs);
                return match batch.resume_after {
                    Some(next) if state.remaining != Some(0) => {
                        cursor.resume_after = Some(next);
                        state.source = CursorSource::Read(cursor);
                        let reply = cursor_reply(id, &state.ns, "nextBatch", docs);
                        ctx.cursors.restore(id, state);
                        Ok(reply)
                    }
                    // Exhausted: the cursor stays closed.
                    _ => Ok(cursor_reply(0, &state.ns, "nextBatch", docs)),
                };
            }
            // Re-planned to a sort in memory: served below.
            Ok(Next::Sorted(buffer)) => state.source = CursorSource::Sorted(buffer),
            Err(e) => {
                // Nothing was returned, so the client may try again.
                ctx.cursors.restore(id, state);
                return Err(e);
            }
        }
    }

    let CursorSource::Sorted(buffer) = &mut state.source else {
        unreachable!("a read cursor was served above");
    };
    // Nothing to read: the documents were taken already.
    let docs = project_all(state.projection.as_ref(), take_batch(buffer, batch_size));
    if buffer.is_empty() {
        // Exhausted: the cursor stays closed.
        return Ok(cursor_reply(0, &state.ns, "nextBatch", docs));
    }
    let reply = cursor_reply(id, &state.ns, "nextBatch", docs);
    ctx.cursors.restore(id, state);
    Ok(reply)
}

/// The index plans an access path scans.
fn index_plans(access: &Access) -> Vec<&IndexPlan> {
    match access {
        Access::Index(plan) => vec![plan],
        Access::Union(branches) => branches
            .iter()
            .filter_map(|b| match b {
                Branch::Index(plan) => Some(plan),
                Branch::IdLookup(_) => None,
            })
            .collect(),
        Access::IdLookup(_) | Access::CollScan | Access::IdIndexScan => vec![],
    }
}

/// What a read of `access` had covered when it stopped after
/// `resume_after`: the documents it would not yield again.
fn covered(access: &Access, resume_after: Option<&Resume>) -> Result<Vec<Passed>, CommandError> {
    let within =
        |branch: &Branch, within: Option<&Resume>| -> Result<Option<Passed>, CommandError> {
            Ok(match (branch, within) {
                (_, None) => None,
                (Branch::Index(_), Some(Resume::Entry(position))) => {
                    Some(branch_passed(branch, Some(position.clone()))?)
                }
                (Branch::IdLookup(_), Some(_)) => Some(branch_passed(branch, None)?),
                (Branch::Index(_), Some(_)) => return Err(wrong_resume()),
            })
        };
    Ok(match (access, resume_after) {
        (Access::Index(plan), resume) => within(&Branch::Index(plan.clone()), resume)?
            .into_iter()
            .collect(),
        (
            Access::Union(branches),
            Some(Resume::Union {
                branch,
                within: inner,
            }),
        ) => {
            let mut covered = branches[..*branch]
                .iter()
                .map(|b| branch_passed(b, None))
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(current) = branches.get(*branch) {
                covered.extend(within(current, inner.as_deref())?);
            }
            covered
        }
        _ => vec![],
    })
}

/// What a `getMore` of a [`ReadCursor`] read.
enum Next {
    /// A batch, and the cursor (re-planned, maybe) to resume.
    Batch(Box<ReadCursor>, Batch),
    /// The cursor was re-planned to a sort in memory: every remaining match,
    /// sorted and limited.
    Sorted(VecDeque<Document>),
}

/// Reads a [`ReadCursor`]'s next batch in `tx`'s snapshot, re-planning
/// first if its index has been dropped or has become multikey since it was
/// planned (query planning RFC, "Index dropped between batches: re-plan").
async fn read_next(
    tx: &dyn Tx,
    collection: &Collection,
    state: &CursorState,
    mut cursor: Box<ReadCursor>,
    batch_size: Option<u64>,
) -> Result<Next, CommandError> {
    let planned = index_plans(&cursor.access);
    if !planned.is_empty() {
        let indexes = collection.indexes(tx).await?;
        // Ids are never reused, so the same id is the same index. One that
        // has become multikey may no longer give the bounds or the order it
        // was planned for.
        let changed = planned
            .iter()
            .find(|old| {
                !indexes
                    .iter()
                    .any(|d| d.id == old.def.id && d.multikey == old.def.multikey)
            })
            .map(|old| old.def.name.clone());
        if let Some(changed) = changed {
            let covered = covered(&cursor.access, cursor.resume_after.as_ref())?;
            cursor.passed.extend(covered);
            // A hint named the old index: the new plan isn't hinted.
            let plan = plan::plan(&cursor.filter, cursor.sort.as_ref(), &indexes, None)?;
            tracing::debug!(
                ns = %state.ns.full_name(),
                changed = %changed,
                access = %describe(&plan.access),
                "index changed under a cursor, re-planned"
            );
            cursor.access = plan.access;
            cursor.resume_after = None;
            if let (Some(sort), false) = (&cursor.sort, plan.sort_provided) {
                let mut stats = ReadStats::default();
                let sorted = read_sorted(
                    tx,
                    collection,
                    &cursor.access,
                    &cursor.filter,
                    &cursor.passed,
                    sort,
                    0,
                    state.remaining,
                    &mut stats,
                )
                .await?;
                log_read(&state.ns, &cursor.access, &stats, "getMore");
                return Ok(Next::Sorted(sorted));
            }
        }
    }
    let mut stats = ReadStats::default();
    let batch = read_batch(
        tx,
        collection,
        &cursor.access,
        &cursor.filter,
        &cursor.passed,
        cursor.resume_after.as_ref(),
        0,
        min_some(batch_size, state.remaining),
        &mut stats,
    )
    .await?;
    log_read(&state.ns, &cursor.access, &stats, "getMore");
    Ok(Next::Batch(cursor, batch))
}

pub async fn kill_cursors(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    string_field(body, "killCursors")?;
    let Some(Bson::Array(ids)) = body.get("cursors") else {
        return Err(bad_value("killCursors needs an array of cursor ids"));
    };
    let mut killed = vec![];
    let mut not_found = vec![];
    for id in ids {
        let id = match id {
            Bson::Int64(id) => *id,
            Bson::Int32(id) => *id as i64,
            _ => return Err(bad_value("cursor ids must be integers")),
        };
        if ctx.cursors.kill(id) {
            killed.push(Bson::Int64(id));
        } else {
            not_found.push(Bson::Int64(id));
        }
    }
    Ok(doc! {
        "cursorsKilled": killed,
        "cursorsNotFound": not_found,
        "cursorsAlive": [],
        "cursorsUnknown": [],
        "ok": 1,
    })
}

pub async fn insert(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "insert")?)?;
    let ordered = bool_field(body, "ordered", true)?;
    let docs = statements(cmd, "documents")?;

    // Checks that don't need the store; a failure is that document's write
    // error.
    let prepared: Vec<Result<(DocumentId, Document), Document>> = docs
        .iter()
        .enumerate()
        .map(|(i, doc)| {
            let (id, doc) = prepare_insert(doc).map_err(|e| write_error(i, e.code, e.message))?;
            if encoded_len(&doc) > MAX_BSON_OBJECT_SIZE {
                return Err(write_error(
                    i,
                    ErrorCode::BadValue,
                    format!("document is larger than {MAX_BSON_OBJECT_SIZE} bytes"),
                ));
            }
            Ok((id, doc))
        })
        .collect();

    let collection = ctx.collection(&ns);
    let _gate = write_gate(ctx, cmd.transaction, collection.keyspace()).await?;
    let mut attempt = 0;
    loop {
        let tx = CommandTx::begin(ctx, cmd.transaction, true).await?;
        // Inserting creates the collection, so it exists even once emptied.
        let written = match collection.create(&*tx).await {
            Ok(_) => insert_all(&*tx, &collection, &ns, &prepared, ordered).await,
            Err(e) => Err(e.into()),
        };
        let (n, errors) = match written {
            Ok(written) => written,
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(_) => {
                kv::crash_point!("docdb.write.after_commit");
                return Ok(write_reply(n, errors));
            }
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(ns = %ns.full_name(), attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Inserts the prepared documents in order. Returns how many were inserted
/// and the write errors.
async fn insert_all(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    prepared: &[Result<(DocumentId, Document), Document>],
    ordered: bool,
) -> Result<(usize, Vec<Document>), CommandError> {
    let mut n = 0;
    let mut errors = vec![];
    for (i, doc) in prepared.iter().enumerate() {
        let failure = match doc {
            Err(write_error) => write_error.clone(),
            Ok((id, doc)) => match collection.insert(tx, id, doc.clone()).await {
                Ok(_) => {
                    n += 1;
                    continue;
                }
                Err(e) => {
                    let e = statement_error(ns, doc, e)?;
                    write_error(i, e.code, e.message)
                }
            },
        };
        errors.push(failure);
        if ordered {
            break;
        }
    }
    Ok((n, errors))
}

pub async fn delete(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "delete")?)?;
    let ordered = bool_field(body, "ordered", true)?;
    if is_set(body.get("let")) {
        return Err(bad_value("delete option 'let' is not supported"));
    }
    let statements: Vec<Result<DeleteStatement, Document>> = statements(cmd, "deletes")?
        .iter()
        .enumerate()
        .map(|(i, s)| parse_delete(s).map_err(|e| write_error(i, e.code, e.message)))
        .collect();

    let collection = ctx.collection(&ns);
    let _gate = write_gate(ctx, cmd.transaction, collection.keyspace()).await?;
    let mut attempt = 0;
    loop {
        let tx = CommandTx::begin(ctx, cmd.transaction, true).await?;
        let deleted = delete_all(&*tx, &collection, &ns, &statements, ordered).await;
        let (n, errors) = match deleted {
            Ok(deleted) => deleted,
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(_) => {
                kv::crash_point!("docdb.write.after_commit");
                return Ok(write_reply(n, errors));
            }
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(ns = %ns.full_name(), attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// A delete statement: `{q: <filter>, limit: 0 | 1, hint}`.
#[derive(Debug)]
struct DeleteStatement {
    filter: Filter,
    /// Delete only the first match.
    one: bool,
    hint: Option<Hint>,
}

fn parse_delete(statement: &Document) -> Result<DeleteStatement, CommandError> {
    let filter = match statement.get("q") {
        Some(Bson::Document(q)) => Filter::parse(q)?,
        _ => return Err(bad_value("delete statement needs a 'q' document")),
    };
    let one = match integer(statement, "limit")? {
        Some(0) => false,
        Some(1) => true,
        _ => return Err(bad_value("delete statement 'limit' must be 0 or 1")),
    };
    if is_set(statement.get("collation")) {
        return Err(bad_value("delete option 'collation' is not supported"));
    }
    let hint = statement.get("hint").map(Hint::parse).transpose()?;
    Ok(DeleteStatement { filter, one, hint })
}

async fn delete_all(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    statements: &[Result<DeleteStatement, Document>],
    ordered: bool,
) -> Result<(usize, Vec<Document>), CommandError> {
    let mut n = 0;
    let mut errors = vec![];
    for (i, statement) in statements.iter().enumerate() {
        let failure = match statement {
            Err(write_error) => write_error.clone(),
            Ok(s) => {
                match find_matches(tx, collection, ns, &s.filter, s.hint.as_ref(), s.one).await? {
                    Ok(matches) => {
                        for (id, _) in matches {
                            if collection.delete(tx, &id).await? {
                                n += 1;
                            }
                        }
                        continue;
                    }
                    Err(e) => write_error(i, e.code, e.message),
                }
            }
        };
        errors.push(failure);
        if ordered {
            break;
        }
    }
    Ok((n, errors))
}

/// An update statement: `{q: <filter>, u: <update>, multi, upsert, hint}`.
#[derive(Debug)]
struct UpdateStatement {
    filter: Filter,
    update: Update,
    multi: bool,
    upsert: bool,
    hint: Option<Hint>,
}

fn parse_update(statement: &Document) -> Result<UpdateStatement, CommandError> {
    let filter = match statement.get("q") {
        Some(Bson::Document(q)) => Filter::parse(q)?,
        _ => return Err(bad_value("update statement needs a 'q' document")),
    };
    let update = match statement.get("u") {
        Some(u) => Update::parse(u)?,
        None => return Err(bad_value("update statement needs a 'u'")),
    };
    let multi = bool_field(statement, "multi", false)?;
    let upsert = bool_field(statement, "upsert", false)?;
    for option in ["collation", "arrayFilters", "sort"] {
        if is_set(statement.get(option)) {
            return Err(bad_value(format!(
                "update option '{option}' is not supported"
            )));
        }
    }
    let hint = statement.get("hint").map(Hint::parse).transpose()?;
    if multi && matches!(update, Update::Replacement(_)) {
        return Err(bad_value(
            "a multi update must use update operators, not a replacement",
        ));
    }
    if upsert {
        // Fails now, rather than only once nothing matches.
        update.upsert_document(&filter)?;
    }
    Ok(UpdateStatement {
        filter,
        update,
        multi,
        upsert,
        hint,
    })
}

pub async fn update(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "update")?)?;
    let ordered = bool_field(body, "ordered", true)?;
    if is_set(body.get("let")) {
        return Err(bad_value("update option 'let' is not supported"));
    }
    let mut statements: Vec<Result<UpdateStatement, Document>> = statements(cmd, "updates")?
        .iter()
        .enumerate()
        .map(|(i, s)| parse_update(s).map_err(|e| write_error(i, e.code, e.message)))
        .collect();

    let collection = ctx.collection(&ns);
    let _gate = write_gate(ctx, cmd.transaction, collection.keyspace()).await?;
    let mut attempt = 0;
    loop {
        let tx = CommandTx::begin(ctx, cmd.transaction, true).await?;
        let outcome = match update_all(&*tx, &collection, &ns, &statements, ordered).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(Partial { index, error })) => {
                // Statement `index` failed part-way: rerun without it. Each
                // rerun fails one more statement, so this ends.
                tx.discard();
                if cmd.transaction.is_some() {
                    // A client's transaction can't be rerun from here, nor
                    // the part undone: the error aborts it, so nothing of
                    // the command stays.
                    return Ok(doc! {
                        "n": 0,
                        "nModified": 0,
                        "writeErrors": [error],
                        "ok": 1,
                    });
                }
                statements[index] = Err(error);
                continue;
            }
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(_) => {
                kv::crash_point!("docdb.write.after_commit");
                let mut reply = doc! {
                    "n": outcome.matched as i32,
                    "nModified": outcome.modified as i32,
                };
                if !outcome.upserted.is_empty() {
                    reply.insert("upserted", outcome.upserted);
                }
                if !outcome.errors.is_empty() {
                    reply.insert("writeErrors", outcome.errors);
                }
                reply.insert("ok", 1);
                return Ok(reply);
            }
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(ns = %ns.full_name(), attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

#[derive(Default)]
struct UpdateOutcome {
    /// Documents matched, plus documents upserted.
    matched: usize,
    modified: usize,
    /// `{index, _id}` for each upsert that inserted.
    upserted: Vec<Document>,
    errors: Vec<Document>,
}

/// An update statement that failed after writing part of its change: the
/// command must rerun with it failed with `error`.
struct Partial {
    index: usize,
    error: Document,
}

async fn update_all(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    statements: &[Result<UpdateStatement, Document>],
    ordered: bool,
) -> Result<Result<UpdateOutcome, Partial>, CommandError> {
    let mut outcome = UpdateOutcome::default();
    for (i, statement) in statements.iter().enumerate() {
        let failure = match statement {
            Err(write_error) => write_error.clone(),
            Ok(s) => match update_one(tx, collection, ns, s).await? {
                Ok(UpdateResult::Updated { matched, modified }) => {
                    outcome.matched += matched;
                    outcome.modified += modified;
                    continue;
                }
                Ok(UpdateResult::Upserted(id)) => {
                    outcome.matched += 1;
                    outcome.upserted.push(doc! { "index": i as i32, "_id": id });
                    continue;
                }
                Err(StatementError { error, partial }) => {
                    let error = write_error(i, error.code, error.message);
                    if partial {
                        return Ok(Err(Partial { index: i, error }));
                    }
                    error
                }
            },
        };
        outcome.errors.push(failure);
        if ordered {
            break;
        }
    }
    Ok(Ok(outcome))
}

/// An update statement's write error. `partial` if the statement had
/// already written part of its change.
struct StatementError {
    error: CommandError,
    partial: bool,
}

impl From<CommandError> for StatementError {
    fn from(error: CommandError) -> Self {
        Self {
            error,
            partial: false,
        }
    }
}

enum UpdateResult {
    Updated {
        matched: usize,
        modified: usize,
    },
    /// Nothing matched, so the upsert inserted a document with this `_id`.
    Upserted(Bson),
}

/// Runs one update statement. The outer error fails the command; the inner
/// one is the statement's write error, which leaves nothing written unless
/// it says it is `partial`.
async fn update_one(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    s: &UpdateStatement,
) -> Result<Result<UpdateResult, StatementError>, CommandError> {
    let matches =
        match find_matches(tx, collection, ns, &s.filter, s.hint.as_ref(), !s.multi).await? {
            Ok(matches) => matches,
            Err(e) => return Ok(Err(e.into())),
        };
    if matches.is_empty() {
        if !s.upsert {
            return Ok(Ok(UpdateResult::Updated {
                matched: 0,
                modified: 0,
            }));
        }
        return Ok(
            match upsert(tx, collection, ns, &s.update, &s.filter).await? {
                Ok((_, doc)) => Ok(UpdateResult::Upserted(
                    doc.get("_id").cloned().unwrap_or(Bson::Null),
                )),
                Err(e) => Err(e.into()),
            },
        );
    }
    // Work out every new document before writing any.
    let mut writes = vec![];
    for (id, old) in &matches {
        let new = match apply_update(&s.update, old) {
            Ok(new) => new,
            Err(e) => return Ok(Err(e.into())),
        };
        if let Some(new) = new {
            writes.push((id, new));
        }
    }
    let modified = writes.len();
    for (written, (id, new)) in writes.into_iter().enumerate() {
        if let Err(e) = collection.put(tx, id, new.clone()).await {
            return Ok(Err(StatementError {
                error: statement_error(ns, &new, e)?,
                partial: written > 0,
            }));
        }
    }
    Ok(Ok(UpdateResult::Updated {
        matched: matches.len(),
        modified,
    }))
}

/// The document `update` turns `old` into, or `None` if it leaves it as it
/// is (byte for byte, field order included).
fn apply_update(update: &Update, old: &Document) -> Result<Option<Document>, CommandError> {
    let new = update.apply(old)?;
    let bytes = |doc: &Document| {
        let mut out = Vec::new();
        doc.to_writer(&mut out).map(|()| out)
    };
    let (old_bytes, new_bytes) = (bytes(old), bytes(&new));
    if matches!((&old_bytes, &new_bytes), (Ok(a), Ok(b)) if a == b) {
        return Ok(None);
    }
    if new_bytes.map_or(usize::MAX, |b| b.len()) > MAX_BSON_OBJECT_SIZE {
        return Err(bad_value(format!(
            "document is larger than {MAX_BSON_OBJECT_SIZE} bytes after the update"
        )));
    }
    Ok(Some(new))
}

/// Inserts the document an upsert makes when `filter` matched nothing. The
/// outer error fails the command; the inner one is the statement's.
async fn upsert(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    update: &Update,
    filter: &Filter,
) -> Result<Result<(DocumentId, Document), CommandError>, CommandError> {
    let prepared = update
        .upsert_document(filter)
        .and_then(|doc| prepare_insert(&doc));
    let (id, doc) = match prepared {
        Ok(prepared) => prepared,
        Err(e) => return Ok(Err(e)),
    };
    if encoded_len(&doc) > MAX_BSON_OBJECT_SIZE {
        return Ok(Err(bad_value(format!(
            "document is larger than {MAX_BSON_OBJECT_SIZE} bytes"
        ))));
    }
    collection.create(tx).await?;
    match collection.insert(tx, &id, doc.clone()).await {
        Ok(_) => Ok(Ok((id, doc))),
        Err(e) => Ok(Err(statement_error(ns, &doc, e)?)),
    }
}

/// Sorts a failed write of `doc`: a taken `_id`, or a document an index
/// refuses, is the statement's error (`Ok`); anything else fails the
/// command (`Err`).
pub(crate) fn statement_error(
    ns: &Namespace,
    doc: &Document,
    e: document::Error,
) -> Result<CommandError, CommandError> {
    match e {
        document::Error::AlreadyExists => Ok(CommandError::new(
            ErrorCode::DuplicateKey,
            format!(
                "E11000 duplicate key error collection: {} dup key: {{ _id: {} }}",
                ns.full_name(),
                doc.get("_id").unwrap_or(&Bson::Null)
            ),
        )),
        document::Error::Index(e) => Ok(index_error(Some(&ns.full_name()), &e)),
        e => Err(e.into()),
    }
}

/// The documents a write statement's `filter` matches as `tx` sees them,
/// read through the planner (`hint` forcing the access path): all of them,
/// in id order, or the first the access path yields. In a write transaction
/// a scan sees what the transaction wrote before it began, so a statement
/// sees the writes of the statements before it.
///
/// The outer error fails the command; the inner one, a hint that names no
/// index, is the statement's.
async fn find_matches(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    filter: &Filter,
    hint: Option<&Hint>,
    one: bool,
) -> Result<Result<Vec<(DocumentId, Document)>, CommandError>, CommandError> {
    let indexes = collection.indexes(tx).await?;
    // Planning fails only for a hint that names no index.
    let plan = match plan::plan(filter, None, &indexes, hint) {
        Ok(plan) => plan,
        // Not an error on a collection that doesn't exist (see `plan_read`).
        Err(_) if !collection.exists(tx).await? => return Ok(Ok(vec![])),
        Err(e) => return Ok(Err(e)),
    };
    let mut found = vec![];
    let mut stats = ReadStats::default();
    read_matches(
        tx,
        collection,
        &plan.access,
        filter,
        &[],
        None,
        &mut stats,
        |stored, _| {
            found.push((stored.id, stored.doc));
            Ok(!one)
        },
    )
    .await?;
    log_read(ns, &plan.access, &stats, "write");
    // Written in id order.
    found.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(Ok(found))
}

/// `findAndModify` options that aren't implemented. Rejected rather than
/// ignored.
const UNSUPPORTED_FIND_AND_MODIFY_OPTIONS: &[&str] = &["arrayFilters", "collation", "let"];

/// `findAndModify`: updates or removes one document and returns it, before
/// or after the change. With a `sort`, the first match in that order is the
/// one changed; otherwise the first the access path yields. A `hint`
/// forces the access path, with `find`'s rules and errors.
pub async fn find_and_modify(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "findAndModify")?)?;
    let filter = parse_filter(body.get("query"))?;
    let sort = match body.get("sort") {
        None | Some(Bson::Null) => None,
        Some(Bson::Document(d)) => SortSpec::parse(d)?,
        Some(_) => return Err(bad_value("'sort' must be a document")),
    };
    let remove = bool_field(body, "remove", false)?;
    let return_new = bool_field(body, "new", false)?;
    let upsert_requested = bool_field(body, "upsert", false)?;
    let projection = parse_projection(body.get("fields"), "fields")?;
    let hint = body.get("hint").map(Hint::parse).transpose()?;
    let update = match body.get("update") {
        None | Some(Bson::Null) => None,
        Some(u) => Some(Update::parse(u)?),
    };
    for option in UNSUPPORTED_FIND_AND_MODIFY_OPTIONS {
        if is_set(body.get(*option)) {
            return Err(bad_value(format!(
                "findAndModify option '{option}' is not supported"
            )));
        }
    }
    let change = match (remove, update) {
        (true, Some(_)) => return Err(bad_value("findAndModify can't both remove and update")),
        (false, None) => return Err(bad_value("findAndModify needs 'remove' or 'update'")),
        (true, None) if return_new || upsert_requested => {
            return Err(bad_value(
                "findAndModify can't remove with 'new' or 'upsert'",
            ))
        }
        (true, None) => None,
        (false, Some(update)) => {
            if upsert_requested {
                update.upsert_document(&filter)?;
            }
            Some(update)
        }
    };

    let collection = ctx.collection(&ns);
    let _gate = write_gate(ctx, cmd.transaction, collection.keyspace()).await?;
    let mut attempt = 0;
    loop {
        let tx = CommandTx::begin(ctx, cmd.transaction, true).await?;
        let modified = modify_one(
            &*tx,
            &collection,
            &ns,
            &filter,
            sort.as_ref(),
            hint.as_ref(),
            change.as_ref(),
            upsert_requested,
            return_new,
        )
        .await;
        let (value, last_error) = match modified {
            Ok(modified) => modified,
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(_) => {
                kv::crash_point!("docdb.write.after_commit");
                let value = match value {
                    Some(doc) => Bson::Document(match &projection {
                        Some(p) => p.apply(doc),
                        None => doc,
                    }),
                    None => Bson::Null,
                };
                return Ok(doc! { "lastErrorObject": last_error, "value": value, "ok": 1 });
            }
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(ns = %ns.full_name(), attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Makes `findAndModify`'s change in `tx`. Returns the document to reply
/// with (unprojected) and the `lastErrorObject`.
#[allow(clippy::too_many_arguments)]
async fn modify_one(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    filter: &Filter,
    sort: Option<&SortSpec>,
    hint: Option<&Hint>,
    update: Option<&Update>,
    upsert_requested: bool,
    return_new: bool,
) -> Result<(Option<Document>, Document), CommandError> {
    let target = match sort {
        Some(sort) => first_sorted(tx, collection, ns, filter, sort, hint).await?,
        None => find_matches(tx, collection, ns, filter, hint, true)
            .await??
            .pop(),
    };

    let Some(update) = update else {
        // Remove.
        return Ok(match target {
            Some((id, old)) => {
                collection.delete(tx, &id).await?;
                (Some(old), doc! { "n": 1 })
            }
            None => (None, doc! { "n": 0 }),
        });
    };
    match target {
        Some((id, old)) => {
            let new = match apply_update(update, &old)? {
                Some(new) => {
                    if let Err(e) = collection.put(tx, &id, new.clone()).await {
                        return Err(statement_error(ns, &new, e)?);
                    }
                    new
                }
                None => old.clone(),
            };
            let value = if return_new { new } else { old };
            Ok((Some(value), doc! { "n": 1, "updatedExisting": true }))
        }
        None if upsert_requested => {
            let (_, doc) = upsert(tx, collection, ns, update, filter).await??;
            let id = doc.get("_id").cloned().unwrap_or(Bson::Null);
            let value = return_new.then_some(doc);
            Ok((
                value,
                doc! { "n": 1, "updatedExisting": false, "upserted": id },
            ))
        }
        None => Ok((None, doc! { "n": 0, "updatedExisting": false })),
    }
}

/// The first document `filter` matches in `sort` order, read through the
/// planner. Ties are broken by id, as for a sorted `find`.
async fn first_sorted(
    tx: &dyn Tx,
    collection: &Collection,
    ns: &Namespace,
    filter: &Filter,
    sort: &SortSpec,
    hint: Option<&Hint>,
) -> Result<Option<(DocumentId, Document)>, CommandError> {
    let Some(plan) = plan_read(tx, collection, filter, Some(sort), hint).await? else {
        return Ok(None);
    };
    let mut stats = ReadStats::default();
    if plan.sort_provided {
        // The access path's first match is the first in order.
        let mut first = None;
        read_matches(
            tx,
            collection,
            &plan.access,
            filter,
            &[],
            None,
            &mut stats,
            |stored, _| {
                first = Some((stored.id, stored.doc));
                Ok(false)
            },
        )
        .await?;
        log_read(ns, &plan.access, &stats, "write");
        return Ok(first);
    }
    let first = read_sorted(
        tx,
        collection,
        &plan.access,
        filter,
        &[],
        sort,
        0,
        Some(1),
        &mut stats,
    )
    .await?
    .pop_front();
    log_read(ns, &plan.access, &stats, "write");
    match first {
        Some(doc) => {
            let id = doc.get("_id").ok_or_else(|| {
                CommandError::new(ErrorCode::InternalError, "stored document has no _id")
            })?;
            Ok(Some((encode_id(id)?, doc)))
        }
        None => Ok(None),
    }
}

/// One batch of a read.
struct Batch {
    docs: Vec<Document>,
    /// Where the next batch starts; `None` if there are no more documents.
    resume_after: Option<Resume>,
}

/// What a read did, for `explain` and the debug log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ReadStats {
    /// Index entries read (an `_id` lookup, or a record read as the `_id`
    /// index, counts as one).
    pub keys_examined: u64,
    /// Documents fetched.
    pub docs_examined: u64,
    /// Documents the access path yielded (an index scan yields a document
    /// once, however many of its entries it reads).
    pub yielded: u64,
    /// Documents that matched the filter and hadn't been returned before a
    /// re-plan, `skip` included.
    pub matched: u64,
    /// For a union, each branch's share, in branch order.
    pub branches: Vec<BranchStats>,
}

/// What one branch of a union read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct BranchStats {
    pub keys_examined: u64,
    /// Documents the branch yielded, before those an earlier branch had
    /// yielded were skipped.
    pub yielded: u64,
}

/// An open access path.
enum Source<'a> {
    One(Leaf<'a>),
    Union(UnionSource<'a>),
}

impl<'a> Source<'a> {
    async fn open(
        tx: &'a dyn Tx,
        collection: &'a Collection,
        access: &Access,
        resume_after: Option<&Resume>,
        stats: &mut ReadStats,
    ) -> Result<Source<'a>, CommandError> {
        Ok(match access {
            Access::Union(branches) => Source::Union(
                UnionSource::open(tx, collection, branches, resume_after, stats).await?,
            ),
            _ => Source::One(Leaf::open(tx, collection, access, resume_after, stats).await?),
        })
    }

    /// The next document and its position.
    async fn next(
        &mut self,
        stats: &mut ReadStats,
    ) -> Result<Option<(Stored, Resume)>, CommandError> {
        let next = match self {
            Source::One(leaf) => leaf.next(stats).await?,
            Source::Union(union) => union.next(stats).await?,
        };
        stats.yielded += u64::from(next.is_some());
        Ok(next)
    }

    async fn close(self) -> Result<(), CommandError> {
        match self {
            Source::One(leaf) => leaf.close().await,
            Source::Union(union) => union.leaf.close().await,
        }
    }
}

/// An open union: the current branch, and what the branches before it
/// covered.
struct UnionSource<'a> {
    tx: &'a dyn Tx,
    collection: &'a Collection,
    branches: Vec<Branch>,
    current: usize,
    leaf: Leaf<'a>,
    /// The branches before the current one, whose documents are skipped.
    earlier: Vec<Passed>,
}

impl<'a> UnionSource<'a> {
    async fn open(
        tx: &'a dyn Tx,
        collection: &'a Collection,
        branches: &[Branch],
        resume_after: Option<&Resume>,
        stats: &mut ReadStats,
    ) -> Result<UnionSource<'a>, CommandError> {
        let (current, within) = match resume_after {
            None => (0, None),
            Some(Resume::Union { branch, within }) if *branch < branches.len() => {
                (*branch, within.as_deref())
            }
            Some(_) => return Err(wrong_resume()),
        };
        if stats.branches.len() < branches.len() {
            stats
                .branches
                .resize(branches.len(), BranchStats::default());
        }
        let earlier = branches[..current]
            .iter()
            .map(|b| branch_passed(b, None))
            .collect::<Result<_, _>>()?;
        let before = stats.keys_examined;
        let leaf = Leaf::open(tx, collection, &branches[current].access(), within, stats).await?;
        stats.branches[current].keys_examined += stats.keys_examined - before;
        Ok(UnionSource {
            tx,
            collection,
            branches: branches.to_vec(),
            current,
            leaf,
            earlier,
        })
    }

    async fn next(
        &mut self,
        stats: &mut ReadStats,
    ) -> Result<Option<(Stored, Resume)>, CommandError> {
        loop {
            let before = stats.keys_examined;
            let next = self.leaf.next(stats).await?;
            let branch = &mut stats.branches[self.current];
            branch.keys_examined += stats.keys_examined - before;
            if let Some((stored, position)) = next {
                branch.yielded += 1;
                if self.earlier.iter().any(|p| p.returned(&stored)) {
                    // An earlier branch yielded it.
                    continue;
                }
                let position = Resume::Union {
                    branch: self.current,
                    within: Some(Box::new(position)),
                };
                return Ok(Some((stored, position)));
            }
            // This branch is done: on to the next, if any.
            if self.current + 1 == self.branches.len() {
                return Ok(None);
            }
            self.earlier
                .push(branch_passed(&self.branches[self.current], None)?);
            self.current += 1;
            let before = stats.keys_examined;
            let access = self.branches[self.current].access();
            let leaf = Leaf::open(self.tx, self.collection, &access, None, stats).await?;
            stats.branches[self.current].keys_examined += stats.keys_examined - before;
            std::mem::replace(&mut self.leaf, leaf).close().await?;
        }
    }
}

impl Branch {
    fn access(&self) -> Access {
        match self {
            Branch::IdLookup(id) => Access::IdLookup(id.clone()),
            Branch::Index(plan) => Access::Index(plan.clone()),
        }
    }
}

/// What reading `branch` covered: up to `position` in its index, or all of
/// it.
fn branch_passed(branch: &Branch, position: Option<EntryPosition>) -> Result<Passed, CommandError> {
    Ok(match branch {
        Branch::IdLookup(id) => Passed::Record(encode_id(id)?),
        Branch::Index(plan) => {
            Passed::index(plan.def.clone(), &plan.bounds, position, plan.direction)?
        }
    })
}

fn wrong_resume() -> CommandError {
    CommandError::new(
        ErrorCode::InternalError,
        "cursor position doesn't fit its plan",
    )
}

/// An open access path that isn't a union.
enum Leaf<'a> {
    /// The record an `_id` lookup found, until it is taken.
    One(Option<Stored>),
    /// Records in id order. `as_id_index`: each counts as an `_id` key read.
    Records {
        scan: Scan,
        as_id_index: bool,
    },
    Index(IndexScan<'a>),
}

impl<'a> Leaf<'a> {
    async fn open(
        tx: &'a dyn Tx,
        collection: &'a Collection,
        access: &Access,
        resume_after: Option<&Resume>,
        stats: &mut ReadStats,
    ) -> Result<Leaf<'a>, CommandError> {
        Ok(match access {
            Access::IdLookup(id) => {
                if resume_after.is_some() {
                    // The one record was read already.
                    return Ok(Leaf::One(None));
                }
                stats.keys_examined += 1;
                let stored = collection.get(tx, &encode_id(id)?).await?;
                stats.docs_examined += u64::from(stored.is_some());
                Leaf::One(stored)
            }
            Access::CollScan | Access::IdIndexScan => {
                let start_after = match resume_after {
                    None => None,
                    Some(Resume::Record(id)) => Some(id.clone()),
                    Some(_) => return Err(wrong_resume()),
                };
                Leaf::Records {
                    scan: collection.scan(tx, ScanSpec { start_after }).await?,
                    as_id_index: matches!(access, Access::IdIndexScan),
                }
            }
            Access::Index(plan) => {
                let resume_after = match resume_after {
                    None => None,
                    Some(Resume::Entry(position)) => Some(position.clone()),
                    Some(_) => return Err(wrong_resume()),
                };
                let spec = IndexScanSpec {
                    index: plan.def.id,
                    bounds: plan.bounds.clone(),
                    resume_after,
                    direction: plan.direction,
                };
                Leaf::Index(collection.index_scan(tx, spec).await?)
            }
            Access::Union(_) => unreachable!("a union is opened as a UnionSource"),
        })
    }

    /// The next document and its position.
    async fn next(
        &mut self,
        stats: &mut ReadStats,
    ) -> Result<Option<(Stored, Resume)>, CommandError> {
        Ok(match self {
            Leaf::One(stored) => stored.take().map(|s| {
                let id = s.id.clone();
                (s, Resume::Record(id))
            }),
            Leaf::Records { scan, as_id_index } => {
                let next = scan.next().await?;
                if next.is_some() {
                    stats.docs_examined += 1;
                    stats.keys_examined += u64::from(*as_id_index);
                }
                next.map(|s| {
                    let id = s.id.clone();
                    (s, Resume::Record(id))
                })
            }
            Leaf::Index(scan) => {
                let before = scan.counters();
                let next = scan.next().await?;
                let after = scan.counters();
                stats.keys_examined += after.keys_examined - before.keys_examined;
                stats.docs_examined += after.docs_examined - before.docs_examined;
                next.map(|hit| (hit.stored, Resume::Entry(hit.position)))
            }
        })
    }

    async fn close(self) -> Result<(), CommandError> {
        match self {
            Leaf::One(_) => Ok(()),
            Leaf::Records { scan, .. } => Ok(scan.close().await?),
            Leaf::Index(scan) => Ok(scan.close().await?),
        }
    }
}

/// Reads documents from `access` that match `filter` and that no read in
/// `passed` returned already, calling `each` with each and its position
/// until it returns false.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_matches(
    tx: &dyn Tx,
    collection: &Collection,
    access: &Access,
    filter: &Filter,
    passed: &[Passed],
    resume_after: Option<&Resume>,
    stats: &mut ReadStats,
    mut each: impl FnMut(Stored, Resume) -> Result<bool, CommandError>,
) -> Result<(), CommandError> {
    let mut source = Source::open(tx, collection, access, resume_after, stats).await?;
    let read = async {
        while let Some((stored, position)) = source.next(stats).await? {
            if !filter.matches(&stored.doc) || passed.iter().any(|p| p.returned(&stored)) {
                continue;
            }
            stats.matched += 1;
            if !each(stored, position)? {
                break;
            }
        }
        Ok::<_, CommandError>(())
    }
    .await;
    source.close().await?;
    read
}

/// Reads up to `max_docs` (unbounded if `None`) documents matching `filter`
/// from `access`, starting after `resume_after`, having first passed over
/// `skip` matches.
#[allow(clippy::too_many_arguments)]
async fn read_batch(
    tx: &dyn Tx,
    collection: &Collection,
    access: &Access,
    filter: &Filter,
    passed: &[Passed],
    resume_after: Option<&Resume>,
    mut skip: u64,
    max_docs: Option<u64>,
    stats: &mut ReadStats,
) -> Result<Batch, CommandError> {
    let mut docs = vec![];
    let mut bytes = 0;
    let mut last = None;
    // Whether the batch ended before the access path did.
    let mut cut = false;
    read_matches(
        tx,
        collection,
        access,
        filter,
        passed,
        resume_after,
        stats,
        |stored, position| {
            if skip > 0 {
                skip -= 1;
                return Ok(true);
            }
            let len = encoded_len(&stored.doc);
            if !docs.is_empty() && bytes + len > MAX_BATCH_BYTES {
                // Full. The next batch starts after the last document returned,
                // so it reads this one again.
                cut = true;
                return Ok(false);
            }
            bytes += len;
            docs.push(stored.doc);
            last = Some(position);
            cut = max_docs.is_some_and(|max| docs.len() as u64 >= max);
            Ok(!cut)
        },
    )
    .await?;
    // An `_id` lookup has nothing after its one document.
    let more = cut && !matches!(access, Access::IdLookup(_));
    Ok(Batch {
        docs,
        resume_after: if more { last } else { None },
    })
}

/// Reads every document `filter` matches from `access`, less those a read
/// in `passed` returned already, sorted, with `skip` and then `limit`
/// applied. Documents that tie in the sort stay in id order. Fails if the
/// matches add up to more than [`MAX_SORT_BYTES`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_sorted(
    tx: &dyn Tx,
    collection: &Collection,
    access: &Access,
    filter: &Filter,
    passed: &[Passed],
    sort: &SortSpec,
    skip: u64,
    limit: Option<u64>,
    stats: &mut ReadStats,
) -> Result<VecDeque<Document>, CommandError> {
    let mut keyed = vec![];
    let mut bytes = 0;
    read_matches(
        tx,
        collection,
        access,
        filter,
        passed,
        None,
        stats,
        |stored, _| {
            bytes += encoded_len(&stored.doc);
            if bytes > MAX_SORT_BYTES {
                return Err(CommandError::new(
                    ErrorCode::QueryExceededMemoryLimitNoDiskUseAllowed,
                    format!("sort exceeded the memory limit of {MAX_SORT_BYTES} bytes"),
                ));
            }
            keyed.push((sort.key(&stored.doc)?, stored.id, stored.doc));
            Ok(true)
        },
    )
    .await?;

    keyed.sort_by(|a, b| sort.compare(&a.0, &b.0).then_with(|| a.1.cmp(&b.1)));
    let skip = usize::try_from(skip).unwrap_or(usize::MAX);
    let limit = limit.map_or(usize::MAX, |l| usize::try_from(l).unwrap_or(usize::MAX));
    Ok(keyed
        .into_iter()
        .skip(skip)
        .take(limit)
        .map(|(_, _, doc)| doc)
        .collect())
}

/// Runs `find`'s read to the end, as `explain` with `executionStats` does:
/// what it examined and how many documents it returns.
pub(crate) async fn execute_find(
    tx: &dyn Tx,
    collection: &Collection,
    find: &FindCommand,
    plan: &Plan,
) -> Result<(ReadStats, u64), CommandError> {
    let mut stats = ReadStats::default();
    let returned = match find.sort.as_ref().filter(|_| find.sorts_in_memory(plan)) {
        Some(sort) => {
            let sorted = read_sorted(
                tx,
                collection,
                &plan.access,
                &find.filter,
                &[],
                sort,
                find.skip,
                find.limit,
                &mut stats,
            )
            .await?;
            sorted.len() as u64
        }
        None => {
            let mut skip = find.skip;
            let mut returned = 0;
            read_matches(
                tx,
                collection,
                &plan.access,
                &find.filter,
                &[],
                None,
                &mut stats,
                |_, _| {
                    if skip > 0 {
                        skip -= 1;
                    } else {
                        returned += 1;
                    }
                    Ok(find.limit.is_none_or(|l| returned < l))
                },
            )
            .await?;
            returned
        }
    };
    log_read(&find.ns, &plan.access, &stats, "explain");
    Ok((stats, returned))
}

/// A short description of an access path, for logs.
pub(crate) fn describe(access: &Access) -> String {
    match access {
        Access::IdLookup(_) => "_id lookup".into(),
        Access::CollScan => "collection scan".into(),
        Access::IdIndexScan => format!("{} (records)", plan::ID_INDEX),
        Access::Index(plan) => format!("index {}", plan.def.name),
        Access::Union(branches) => {
            let names: Vec<&str> = branches
                .iter()
                .map(|b| match b {
                    Branch::IdLookup(_) => plan::ID_INDEX,
                    Branch::Index(plan) => &plan.def.name,
                })
                .collect();
            format!("union of {}", names.join(", "))
        }
    }
}

/// Logs a planned read and what it did (query planning RFC,
/// "Observability").
pub(crate) fn log_read(ns: &Namespace, access: &Access, stats: &ReadStats, command: &str) {
    tracing::debug!(
        ns = %ns.full_name(),
        command,
        access = %describe(access),
        keys_examined = stats.keys_examined,
        docs_examined = stats.docs_examined,
        matched = stats.matched,
        "read"
    );
}

/// Takes up to `max_docs` (unbounded if `None`) documents off the front of
/// `buffer`, stopping before the batch would pass [`MAX_BATCH_BYTES`] (but
/// always taking at least one).
pub(crate) fn take_batch(buffer: &mut VecDeque<Document>, max_docs: Option<u64>) -> Vec<Document> {
    let mut docs = vec![];
    let mut bytes = 0;
    while let Some(doc) = buffer.front() {
        if max_docs.is_some_and(|max| docs.len() as u64 >= max) {
            break;
        }
        let len = encoded_len(doc);
        if !docs.is_empty() && bytes + len > MAX_BATCH_BYTES {
            break;
        }
        bytes += len;
        docs.push(buffer.pop_front().expect("front exists"));
    }
    docs
}

pub(crate) fn cursor_reply(
    id: i64,
    ns: &Namespace,
    batch_field: &str,
    docs: Vec<Document>,
) -> Document {
    let mut cursor = doc! { "id": id, "ns": ns.full_name() };
    cursor.insert(batch_field, docs);
    doc! { "cursor": cursor, "ok": 1 }
}

fn write_reply(n: usize, errors: Vec<Document>) -> Document {
    let mut reply = doc! { "n": n as i32 };
    if !errors.is_empty() {
        reply.insert("writeErrors", errors);
    }
    reply.insert("ok", 1);
    reply
}

/// A write command's statements: an `OP_MSG` document sequence named
/// `field`, or an array of documents in the command body.
fn statements<'a>(cmd: Command<'a>, field: &str) -> Result<Vec<&'a Document>, CommandError> {
    let sequence = cmd.sequences.iter().find(|s| s.identifier == field);
    let docs: Vec<&Document> = match (sequence, cmd.body.get(field)) {
        (Some(_), Some(_)) => {
            return Err(bad_value(format!(
                "'{field}' is both a document sequence and a command field"
            )))
        }
        (Some(seq), None) => seq.documents.iter().collect(),
        (None, Some(Bson::Array(items))) => items
            .iter()
            .map(|item| match item {
                Bson::Document(d) => Ok(d),
                _ => Err(bad_value(format!("'{field}' must contain documents"))),
            })
            .collect::<Result<_, _>>()?,
        (None, _) => return Err(bad_value(format!("missing '{field}'"))),
    };
    if docs.is_empty() {
        return Err(bad_value(format!("'{field}' must not be empty")));
    }
    if docs.len() > MAX_WRITE_BATCH_SIZE as usize {
        return Err(bad_value(format!(
            "'{field}' has more than {MAX_WRITE_BATCH_SIZE} entries"
        )));
    }
    Ok(docs)
}

/// A projection option (`find`'s `projection`, `findAndModify`'s `fields`).
pub(crate) fn parse_projection(
    value: Option<&Bson>,
    field: &str,
) -> Result<Option<Projection>, CommandError> {
    match value {
        None | Some(Bson::Null) => Ok(None),
        Some(Bson::Document(d)) => Projection::parse(d),
        Some(_) => Err(bad_value(format!("'{field}' must be a document"))),
    }
}

fn parse_filter(filter: Option<&Bson>) -> Result<Filter, CommandError> {
    match filter {
        None | Some(Bson::Null) => Ok(Filter::all()),
        Some(Bson::Document(d)) => Ok(Filter::parse(d)?),
        Some(_) => Err(bad_value("'filter' must be a document")),
    }
}

pub(crate) fn string_field<'a>(body: &'a Document, field: &str) -> Result<&'a str, CommandError> {
    match body.get(field) {
        Some(Bson::String(s)) => Ok(s),
        _ => Err(bad_value(format!("'{field}' must be a string"))),
    }
}

pub(crate) fn bool_field(
    body: &Document,
    field: &str,
    default: bool,
) -> Result<bool, CommandError> {
    match body.get(field) {
        None => Ok(default),
        Some(Bson::Boolean(b)) => Ok(*b),
        Some(_) => Err(bad_value(format!("'{field}' must be a boolean"))),
    }
}

/// An integral number field (any numeric type with an integral value).
pub(crate) fn integer(body: &Document, field: &str) -> Result<Option<i64>, CommandError> {
    match body.get(field) {
        None => Ok(None),
        Some(Bson::Int32(i)) => Ok(Some(*i as i64)),
        Some(Bson::Int64(i)) => Ok(Some(*i)),
        Some(Bson::Double(f)) if f.fract() == 0.0 && f.abs() < 9.0e18 => Ok(Some(*f as i64)),
        Some(_) => Err(bad_value(format!("'{field}' must be an integer"))),
    }
}

fn non_negative(body: &Document, field: &str) -> Result<Option<u64>, CommandError> {
    match integer(body, field)? {
        Some(n) if n < 0 => Err(bad_value(format!("'{field}' must not be negative"))),
        n => Ok(n.map(|n| n as u64)),
    }
}

/// Whether an option is present with an effect: not null, false or empty.
pub(crate) fn is_set(value: Option<&Bson>) -> bool {
    match value {
        None | Some(Bson::Null) | Some(Bson::Boolean(false)) => false,
        Some(Bson::Document(d)) => !d.is_empty(),
        Some(_) => true,
    }
}

fn min_some(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// A value's encoded size as the one field of a document with an empty
/// name: its own size, plus 7.
pub(crate) fn value_len(value: &Bson) -> usize {
    encoded_len(&doc! { "": value.clone() })
}

pub(crate) fn encoded_len(doc: &Document) -> usize {
    let mut out = Vec::new();
    doc.to_writer(&mut out)
        .map(|()| out.len())
        .unwrap_or(usize::MAX)
}

pub(crate) fn bad_value(message: impl Into<String>) -> CommandError {
    CommandError::new(ErrorCode::BadValue, message)
}

pub(crate) fn type_mismatch(message: impl Into<String>) -> CommandError {
    CommandError::new(ErrorCode::TypeMismatch, message)
}

#[cfg(test)]
mod sort_tests {
    use std::sync::Arc;

    use super::*;
    use crate::command::{self, Connection};

    async fn run(ctx: &Context, body: Document) -> Document {
        let mut conn = Connection::new(1);
        let cmd = Command {
            db: "d",
            body: &body,
            sequences: &[],
            transaction: None,
        };
        command::run(ctx, &mut conn, cmd).await
    }

    async fn seeded() -> Context {
        let ctx = Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0);
        let docs = [
            doc! { "_id": 1, "n": 3, "s": "b" },
            doc! { "_id": 2, "n": 1, "s": "a" },
            doc! { "_id": 3, "n": 2, "s": "a" },
            doc! { "_id": 4, "s": "b" },
            doc! { "_id": 5, "n": 2, "s": "b" },
        ];
        let reply = run(&ctx, doc! { "insert": "c", "documents": docs.to_vec() }).await;
        assert_eq!(reply.get_i32("n").ok(), Some(5));
        ctx
    }

    fn ids(reply: &Document, batch: &str) -> Vec<i32> {
        reply
            .get_document("cursor")
            .unwrap_or_else(|_| panic!("{reply}"))
            .get_array(batch)
            .unwrap()
            .iter()
            .map(|d| d.as_document().unwrap().get_i32("_id").unwrap())
            .collect()
    }

    fn cursor_id(reply: &Document) -> i64 {
        reply.get_document("cursor").unwrap().get_i64("id").unwrap()
    }

    #[tokio::test]
    async fn sorts_with_filter_skip_and_limit() {
        let ctx = seeded().await;
        let find = |extra: Document| {
            let mut body = doc! { "find": "c" };
            body.extend(extra);
            body
        };
        let reply = run(&ctx, find(doc! { "sort": { "n": 1 } })).await;
        assert_eq!(ids(&reply, "firstBatch"), [4, 2, 3, 5, 1]);
        let reply = run(&ctx, find(doc! { "sort": { "n": -1, "_id": -1 } })).await;
        assert_eq!(ids(&reply, "firstBatch"), [1, 5, 3, 2, 4]);
        let reply = run(&ctx, find(doc! { "sort": { "s": 1, "n": -1 } })).await;
        assert_eq!(ids(&reply, "firstBatch"), [3, 2, 1, 5, 4]);
        let reply = run(
            &ctx,
            find(doc! { "filter": { "s": "b" }, "sort": { "n": 1 }, "skip": 1, "limit": 2 }),
        )
        .await;
        assert_eq!(ids(&reply, "firstBatch"), [5, 1]);
        assert_eq!(cursor_id(&reply), 0);
        // An empty sort is no sort.
        let reply = run(&ctx, find(doc! { "sort": {} })).await;
        assert_eq!(ids(&reply, "firstBatch"), [1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn pages_a_sorted_find_with_get_more() {
        let ctx = seeded().await;
        let reply = run(
            &ctx,
            doc! { "find": "c", "sort": { "n": 1 }, "batchSize": 2, "limit": 4 },
        )
        .await;
        assert_eq!(ids(&reply, "firstBatch"), [4, 2]);
        let id = cursor_id(&reply);
        assert_ne!(id, 0);
        // The cursor holds a copy: later writes don't change what it returns.
        run(
            &ctx,
            doc! { "delete": "c", "deletes": [{ "q": {}, "limit": 0 }] },
        )
        .await;
        let reply = run(
            &ctx,
            doc! { "getMore": id, "collection": "c", "batchSize": 1 },
        )
        .await;
        assert_eq!(ids(&reply, "nextBatch"), [3]);
        assert_eq!(cursor_id(&reply), id);
        let reply = run(&ctx, doc! { "getMore": id, "collection": "c" }).await;
        assert_eq!(ids(&reply, "nextBatch"), [5]);
        assert_eq!(cursor_id(&reply), 0, "limit 4 reached");
        let reply = run(&ctx, doc! { "getMore": id, "collection": "c" }).await;
        assert_eq!(reply.get_str("codeName").ok(), Some("CursorNotFound"));
    }

    #[tokio::test]
    async fn rejects_bad_sorts() {
        let ctx = seeded().await;
        for sort in [
            bson::bson!({ "n": 0 }),
            bson::bson!({ "n": "asc" }),
            bson::bson!({ "$natural": 1 }),
            bson::bson!({ "n": { "$meta": "textScore" } }),
            bson::bson!("n"),
        ] {
            let reply = run(&ctx, doc! { "find": "c", "sort": sort.clone() }).await;
            assert_eq!(reply.get_str("codeName").ok(), Some("BadValue"), "{sort}");
        }
    }
}

/// Planned reads (query planning RFC, "Testing"): the same results as a
/// scan of the records, and cursors that survive index changes.
#[cfg(test)]
mod plan_tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use super::*;
    use crate::command::{self, Connection};
    use crate::test_values::{indexable, Rng};

    async fn run(ctx: &Context, body: Document) -> Document {
        let mut conn = Connection::new(1);
        let cmd = Command {
            db: "d",
            body: &body,
            sequences: &[],
            transaction: None,
        };
        command::run(ctx, &mut conn, cmd).await
    }

    async fn ok(ctx: &Context, body: Document) -> Document {
        let reply = run(ctx, body.clone()).await;
        assert_eq!(
            reply
                .get_f64("ok")
                .ok()
                .or(reply.get_i32("ok").ok().map(f64::from)),
            Some(1.0),
            "{body} -> {reply}"
        );
        reply
    }

    async fn context() -> Context {
        Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0)
    }

    fn cursor(reply: &Document) -> (i64, Vec<Document>) {
        let cursor = reply
            .get_document("cursor")
            .unwrap_or_else(|_| panic!("{reply}"));
        let batch = cursor
            .get_array("firstBatch")
            .or_else(|_| cursor.get_array("nextBatch"))
            .unwrap();
        let docs = batch
            .iter()
            .map(|d| d.as_document().unwrap().clone())
            .collect();
        (cursor.get_i64("id").unwrap(), docs)
    }

    async fn get_more(ctx: &Context, id: i64, batch_size: i64) -> (i64, Vec<Document>) {
        cursor(
            &ok(
                ctx,
                doc! { "getMore": id, "collection": "c", "batchSize": batch_size },
            )
            .await,
        )
    }

    /// Every document a `find` returns, paging with `getMore`, or its
    /// error.
    async fn try_all(ctx: &Context, find: Document) -> Result<Vec<Document>, String> {
        let reply = run(ctx, find).await;
        if reply.get_document("cursor").is_err() {
            return Err(reply.get_str("errmsg").unwrap_or_default().to_string());
        }
        let (mut id, mut docs) = cursor(&reply);
        while id != 0 {
            let (next, more) = get_more(ctx, id, 3).await;
            docs.extend(more);
            id = next;
        }
        Ok(docs)
    }

    fn ids(docs: &[Document]) -> Vec<Bson> {
        docs.iter().map(|d| d.get("_id").unwrap().clone()).collect()
    }

    fn sorted_ids(docs: &[Document]) -> Vec<String> {
        let mut ids: Vec<String> = docs
            .iter()
            .map(|d| d.get("_id").unwrap().to_string())
            .collect();
        ids.sort();
        ids
    }

    /// The ids of `docs`, sorted by `sort`, in groups of documents that tie,
    /// each group's ids sorted: the order sorted reads must agree on.
    fn tie_groups(sort: &Document, docs: &[Document]) -> Vec<Vec<String>> {
        let spec = SortSpec::parse(sort).unwrap().unwrap();
        let mut groups: Vec<Vec<String>> = vec![];
        let mut last = None;
        for d in docs {
            let key = spec.key(d).unwrap();
            let id = d.get("_id").unwrap().to_string();
            match (&last, groups.last_mut()) {
                (Some(last), Some(group)) if spec.compare(last, &key).is_eq() => group.push(id),
                _ => groups.push(vec![id]),
            }
            last = Some(key);
        }
        for group in &mut groups {
            group.sort();
        }
        groups
    }

    /// Whether the plan reads an index backward.
    fn reads_backward(stage: &Document) -> bool {
        let mut stage = stage;
        loop {
            if stage.get_str("direction").ok() == Some("Backward") {
                return true;
            }
            match stage.get_document("inputStage") {
                Ok(input) => stage = input,
                Err(_) => return false,
            }
        }
    }

    async fn winning_stage(ctx: &Context, find: Document) -> Document {
        let reply = ok(ctx, doc! { "explain": find }).await;
        reply
            .get_document("queryPlanner")
            .unwrap()
            .get_document("winningPlan")
            .unwrap()
            .clone()
    }

    /// The `IXSCAN` stage's index, if the plan has one.
    fn index_used(stage: &Document) -> Option<String> {
        let mut stage = stage;
        loop {
            match stage.get_str("stage").ok() {
                Some("IXSCAN") => return stage.get_str("indexName").ok().map(str::to_string),
                Some("OR") => return Some("OR".into()),
                _ => stage = stage.get_document("inputStage").ok()?,
            }
        }
    }

    fn random_value(r: &mut Rng) -> Bson {
        // Mostly small numbers, so that ranges and equalities hit.
        match r.below(4) {
            0 | 1 => Bson::Int32(r.below(6) as i32),
            _ => indexable(r, 0),
        }
    }

    fn random_condition(r: &mut Rng) -> Bson {
        let v = random_value(r);
        match r.below(9) {
            0 => v,
            1 => Bson::Document(doc! { "$gt": v }),
            2 => Bson::Document(doc! { "$gte": v }),
            3 => Bson::Document(doc! { "$lt": v }),
            4 => Bson::Document(doc! { "$lte": v, "$gt": random_value(r) }),
            5 => Bson::Document(doc! { "$in": [v, random_value(r), random_value(r)] }),
            6 => Bson::Document(doc! { "$exists": false }),
            7 => Bson::Document(doc! { "$ne": v }),
            _ => Bson::Document(doc! { "$eq": v }),
        }
    }

    /// Planned reads return what a scan of the records returns: the same
    /// set without a sort, and the same sequence with one.
    #[tokio::test]
    async fn planned_reads_match_a_record_scan() {
        let ctx = context().await;
        let mut r = Rng(0x5eed_1234_abcd_0001);
        let mut docs = vec![];
        for i in 0..150 {
            let mut d = doc! { "_id": i, "u": i % 50 * 2 + i / 50 };
            for field in ["a", "b", "c"] {
                if r.below(5) > 0 {
                    d.insert(field, random_value(&mut r));
                }
            }
            docs.push(d);
        }
        // Parallel arrays on a compound index are refused: those documents
        // just aren't inserted.
        let specs = [
            doc! { "key": { "a": 1 }, "name": "a_1" },
            doc! { "key": { "b": -1 }, "name": "b_-1" },
            doc! { "key": { "a": 1, "b": 1 }, "name": "a_1_b_1" },
            doc! { "key": { "c": 1, "a": -1 }, "name": "c_1_a_-1" },
            doc! { "key": { "u": 1 }, "name": "u_1", "unique": true },
        ];
        ok(
            &ctx,
            doc! { "createIndexes": "c", "indexes": specs.to_vec() },
        )
        .await;
        run(
            &ctx,
            doc! { "insert": "c", "documents": docs, "ordered": false },
        )
        .await;

        let sorts = [
            doc! { "a": 1 },
            doc! { "b": -1 },
            doc! { "a": 1, "b": 1 },
            doc! { "c": 1, "a": -1 },
            doc! { "u": 1 },
            doc! { "a": -1 },
            doc! { "b": 1, "_id": -1 },
            doc! { "c": -1, "a": 1 },
        ];
        let mut by_index: BTreeMap<String, usize> = BTreeMap::new();
        let mut refused = 0;
        // Reads with no filter whose sort an index provided.
        let mut sort_only = 0;
        // Sorted reads that read an index backward.
        let mut backward = 0;
        for _ in 0..400 {
            let mut filter = Document::new();
            for _ in 0..r.below(3) {
                let field = r.pick(&["a", "b", "c", "u", "_id"]);
                let condition = random_condition(&mut r);
                if filter.contains_key(field) {
                    filter = doc! { "$and": [filter, { field: condition }] };
                } else {
                    filter.insert(field, condition);
                }
            }
            // Often an `$or`, which may be planned as a union. The filters
            // left empty can only be planned by their sort.
            if r.below(2) == 0 {
                let branches: Vec<Document> = (0..2 + r.below(2))
                    .map(|_| {
                        let mut branch = Document::new();
                        for _ in 0..=r.below(2) {
                            let field = r.pick(&["a", "b", "c", "u", "_id"]);
                            branch.insert(field, random_condition(&mut r));
                        }
                        branch
                    })
                    .collect();
                filter.insert("$or", branches);
            }
            let mut find = doc! { "find": "c", "filter": filter.clone(), "batchSize": 2 };
            let sort = (r.below(2) == 0)
                .then(|| r.pick(&[0, 1, 2, 3, 4, 5, 6, 7]))
                .map(|i| sorts[i].clone());
            if let Some(sort) = &sort {
                find.insert("sort", sort.clone());
                if r.below(2) == 0 {
                    find.insert("limit", r.below(10) as i64 + 1);
                }
                if r.below(3) == 0 {
                    find.insert("skip", r.below(5) as i64);
                }
            }
            let mut natural = find.clone();
            natural.insert("hint", doc! { "$natural": 1 });

            let planned = try_all(&ctx, find.clone()).await;
            let scanned = try_all(&ctx, natural).await;
            let (planned, scanned) = match (planned, scanned) {
                (Ok(planned), Ok(scanned)) => (planned, scanned),
                // A filter the matcher refuses fails whatever the plan.
                (planned, scanned) => {
                    assert_eq!(planned.err(), scanned.err(), "{find}");
                    refused += 1;
                    continue;
                }
            };
            let mut explain = find.clone();
            explain.remove("batchSize");
            let stage = winning_stage(&ctx, explain).await;
            match &sort {
                // Read backward, documents that tie come in the reverse of
                // their id order, so `skip` and `limit` may pick other ones
                // among them: compare every match by tie group, then check
                // that `skip` and `limit` took the planned order's slice.
                Some(sort) if reads_backward(&stage) => {
                    backward += 1;
                    let mut whole = find.clone();
                    whole.remove("skip");
                    whole.remove("limit");
                    let mut whole_natural = whole.clone();
                    whole_natural.insert("hint", doc! { "$natural": 1 });
                    let all_planned = try_all(&ctx, whole).await.unwrap();
                    let all_scanned = try_all(&ctx, whole_natural).await.unwrap();
                    assert_eq!(
                        tie_groups(sort, &all_planned),
                        tie_groups(sort, &all_scanned),
                        "{find}"
                    );
                    let skip = find.get_i64("skip").unwrap_or(0) as usize;
                    let limit = find.get_i64("limit").map_or(usize::MAX, |l| l as usize);
                    let slice: Vec<Document> =
                        all_planned.into_iter().skip(skip).take(limit).collect();
                    assert_eq!(ids(&planned), ids(&slice), "{find}");
                }
                Some(_) => assert_eq!(ids(&planned), ids(&scanned), "{find}"),
                None => assert_eq!(sorted_ids(&planned), sorted_ids(&scanned), "{find}"),
            }
            let used = index_used(&stage).unwrap_or_default();
            if filter.is_empty() && sort.is_some() && !used.is_empty() {
                sort_only += 1;
            }
            *by_index.entry(used).or_default() += 1;
        }
        eprintln!(
            "plans: {by_index:?}, refused: {refused}, sort only: {sort_only}, backward: {backward}"
        );
        assert!(backward > 5, "{backward} reads read an index backward");
        assert!(
            sort_only > 5,
            "{sort_only} reads planned by their sort alone"
        );
        assert!(refused < 150, "{refused} of the filters were refused");
        // The queries exercised the indexes, not only scans of the records.
        for name in ["a_1", "b_-1", "u_1", "_id_", "OR"] {
            assert!(by_index.get(name).is_some_and(|n| *n > 5), "{by_index:?}");
        }
    }

    /// Every document in `collection`, by `_id`.
    async fn contents(ctx: &Context, collection: &str) -> Vec<Document> {
        let reply = ok(ctx, doc! { "find": collection, "batchSize": 1000 }).await;
        let (id, mut docs) = cursor(&reply);
        assert_eq!(id, 0);
        docs.sort_by_key(|d| d.get("_id").unwrap().to_string());
        docs
    }

    /// Documents as bytes, so that NaN equals itself.
    fn encoded(docs: &[Document]) -> Vec<Vec<u8>> {
        docs.iter()
            .map(|d| {
                let mut out = vec![];
                d.to_writer(&mut out).unwrap();
                out
            })
            .collect()
    }

    /// Writes find their targets through the planner: multi-document writes
    /// leave the same documents as on an unindexed copy, and single-document
    /// writes change as many.
    #[tokio::test]
    async fn planned_writes_match_an_unindexed_copy() {
        let ctx = context().await;
        let mut r = Rng(0x5eed_1234_abcd_0002);
        let mut docs = vec![];
        for i in 0..80 {
            let mut d = doc! { "_id": i };
            for field in ["a", "b"] {
                if r.below(5) > 0 {
                    d.insert(field, random_value(&mut r));
                }
            }
            docs.push(d);
        }
        ok(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [
                { "key": { "a": 1 }, "name": "a_1" },
                { "key": { "b": -1, "a": 1 }, "name": "b_-1_a_1" },
            ] },
        )
        .await;
        run(
            &ctx,
            doc! { "insert": "c", "documents": docs.clone(), "ordered": false },
        )
        .await;
        // The same documents: the compound index refuses none of them, or
        // the comparison below would fail at once.
        run(
            &ctx,
            doc! { "insert": "p", "documents": docs, "ordered": false },
        )
        .await;
        assert_eq!(
            encoded(&contents(&ctx, "c").await),
            encoded(&contents(&ctx, "p").await)
        );

        let mut planned = 0;
        for round in 0..300 {
            let field = r.pick(&["a", "b"]);
            let filter = if r.below(3) == 0 {
                doc! { "$or": [{ "a": random_condition(&mut r) }, { "b": random_condition(&mut r) }] }
            } else {
                doc! { field: random_condition(&mut r) }
            };
            let multi = r.below(3) > 0;
            let command = |collection: &str| {
                if round % 3 == 0 {
                    doc! {
                        "delete": collection,
                        "deletes": [{ "q": filter.clone(), "limit": if multi { 0 } else { 1 } }],
                    }
                } else {
                    doc! {
                        "update": collection,
                        "updates": [{
                            "q": filter.clone(),
                            "u": { "$set": { field: round } },
                            "multi": multi,
                        }],
                    }
                }
            };
            let (on_c, on_p) = (command("c"), command("p"));
            // Through an index, unless the filter is refused.
            let explained = run(
                &ctx,
                doc! { "explain": { "find": "c", "filter": filter.clone() } },
            )
            .await;
            if explained
                .get_document("queryPlanner")
                .is_ok_and(|q| index_used(q.get_document("winningPlan").unwrap()).is_some())
            {
                planned += 1;
            }
            let (c, p) = (run(&ctx, on_c.clone()).await, run(&ctx, on_p).await);
            assert_eq!(c.get("n"), p.get("n"), "{on_c}: {c} vs {p}");
            assert_eq!(c.get("writeErrors"), p.get("writeErrors"), "{on_c}");
            if multi {
                assert_eq!(
                    encoded(&contents(&ctx, "c").await),
                    encoded(&contents(&ctx, "p").await),
                    "{on_c}"
                );
            } else {
                // A different document may have been chosen: start again
                // from the same contents.
                let now: Vec<Document> = contents(&ctx, "c").await;
                ok(
                    &ctx,
                    doc! { "delete": "p", "deletes": [{ "q": {}, "limit": 0 }] },
                )
                .await;
                if !now.is_empty() {
                    ok(&ctx, doc! { "insert": "p", "documents": now }).await;
                }
            }
        }
        assert!(planned > 50, "{planned} writes used an index");
    }

    /// A later statement of one command sees what earlier ones wrote, through
    /// an index too.
    #[tokio::test]
    async fn later_statements_see_earlier_ones_through_an_index() {
        let ctx = context().await;
        ok(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [{ "key": { "a": 1 }, "name": "a_1" }] },
        )
        .await;
        seed_numbers(&ctx, 20).await;
        for hint in [
            Bson::String("a_1".into()),
            Bson::Document(doc! { "$natural": 1 }),
        ] {
            let reply = ok(&ctx, doc! { "update": "c", "updates": [
                { "q": { "a": 3 }, "u": { "$set": { "a": 103 } }, "hint": hint.clone() },
                { "q": { "a": 103 }, "u": { "$set": { "a": 3, "seen": true } }, "hint": hint.clone() },
                { "q": { "a": { "$gte": 100 } }, "u": { "$set": { "a": -1 } }, "multi": true, "hint": hint.clone() },
            ] })
            .await;
            assert_eq!(reply.get_i32("n").ok(), Some(2), "{hint}: {reply}");
            let reply = ok(
                &ctx,
                doc! { "delete": "c", "deletes": [
                    { "q": { "a": 4 }, "limit": 1, "hint": hint.clone() },
                    { "q": { "a": 4 }, "limit": 1, "hint": hint.clone() },
                ] },
            )
            .await;
            assert_eq!(reply.get_i32("n").ok(), Some(1), "{hint}: {reply}");
            ok(
                &ctx,
                doc! { "insert": "c", "documents": [{ "_id": 1000, "a": 4 }] },
            )
            .await;
            ok(&ctx, doc! { "update": "c", "updates": [{ "q": { "seen": true }, "u": { "$unset": { "seen": 1 } } }] }).await;
        }
        let docs = contents(&ctx, "c").await;
        assert!(
            docs.iter().all(|d| d.get_i32("a").unwrap() != -1),
            "{docs:?}"
        );
    }

    async fn seed_numbers(ctx: &Context, n: i32) {
        let docs: Vec<Document> = (0..n)
            .map(|i| doc! { "_id": i, "a": (i * 7) % n, "b": i % 3 })
            .collect();
        ok(ctx, doc! { "insert": "c", "documents": docs }).await;
    }

    async fn drop_index(ctx: &Context, name: &str) {
        ok(ctx, doc! { "dropIndexes": "c", "index": name }).await;
    }

    /// Dropping the index a cursor reads re-plans it: nothing returned twice
    /// and nothing missed, with no sort.
    #[tokio::test]
    async fn cursor_replans_after_its_index_is_dropped() {
        let ctx = context().await;
        ok(&ctx, doc! { "createIndexes": "c", "indexes": [{ "key": { "a": 1 }, "name": "a_1" }, { "key": { "b": 1 }, "name": "b_1" }] }).await;
        seed_numbers(&ctx, 20).await;
        let find = doc! { "find": "c", "filter": { "a": { "$gte": 3 }, "b": { "$lte": 1 } }, "batchSize": 4 };
        assert_eq!(
            index_used(
                &winning_stage(
                    &ctx,
                    doc! { "find": "c", "filter": { "a": { "$gte": 3 }, "b": { "$lte": 1 } } }
                )
                .await
            )
            .as_deref(),
            Some("a_1")
        );
        let (id, mut docs) = cursor(&run(&ctx, find).await);
        assert_eq!(docs.len(), 4);
        drop_index(&ctx, "a_1").await;
        let (id, more) = get_more(&ctx, id, 3).await;
        docs.extend(more);
        // Now on b_1; drop that too, so the read ends on the records.
        drop_index(&ctx, "b_1").await;
        let mut id = id;
        while id != 0 {
            let (next, more) = get_more(&ctx, id, 3).await;
            docs.extend(more);
            id = next;
        }
        let expected: Vec<String> = (0..20)
            .filter(|i| (i * 7) % 20 >= 3 && i % 3 <= 1)
            .map(|i| Bson::Int32(i).to_string())
            .collect();
        let mut expected = expected;
        expected.sort();
        assert_eq!(sorted_ids(&docs), expected);
    }

    /// A union cursor whose branch's index is dropped re-plans: each
    /// document comes back once, wherever the read had got to.
    #[tokio::test]
    async fn union_cursor_replans_after_a_branch_index_is_dropped() {
        // Drop each index after each number of batches.
        for dropped in ["a_1", "b_1"] {
            for batches in 1..5 {
                let ctx = context().await;
                ok(
                    &ctx,
                    doc! { "createIndexes": "c", "indexes": [
                        { "key": { "a": 1 }, "name": "a_1" },
                        { "key": { "b": 1 }, "name": "b_1" },
                    ] },
                )
                .await;
                seed_numbers(&ctx, 30).await;
                // Documents with a >= 20 and b == 0 match both branches.
                let filter = doc! { "$or": [{ "a": { "$gte": 20 } }, { "b": 0 }] };
                let plan =
                    winning_stage(&ctx, doc! { "find": "c", "filter": filter.clone() }).await;
                assert_eq!(index_used(&plan).as_deref(), Some("OR"));
                let (mut id, mut docs) = cursor(
                    &run(&ctx, doc! { "find": "c", "filter": filter, "batchSize": 3 }).await,
                );
                for _ in 1..batches {
                    if id == 0 {
                        break;
                    }
                    let (next, more) = get_more(&ctx, id, 3).await;
                    docs.extend(more);
                    id = next;
                }
                drop_index(&ctx, dropped).await;
                while id != 0 {
                    let (next, more) = get_more(&ctx, id, 3).await;
                    docs.extend(more);
                    id = next;
                }
                let returned: Vec<i32> = docs.iter().map(|d| d.get_i32("_id").unwrap()).collect();
                let mut expected: Vec<i32> = (0..30)
                    .filter(|i| (i * 7) % 30 >= 20 || i % 3 == 0)
                    .collect();
                let mut sorted = returned.clone();
                sorted.sort();
                expected.sort();
                assert_eq!(sorted, expected, "{dropped} after {batches}: {returned:?}");
            }
        }
    }

    /// A sorted cursor whose index is dropped keeps its order: on another
    /// index that provides the sort (read either way), or sorted in memory.
    /// Ascending and descending, so the first index is read forward or
    /// backward.
    #[tokio::test]
    async fn sorted_cursor_keeps_its_order_after_a_drop() {
        for direction in [1, -1] {
            for other in [
                Some(doc! { "a": 1, "b": 1 }),
                Some(doc! { "a": -1, "b": 1 }),
                None,
            ] {
                let ctx = context().await;
                let mut indexes = vec![doc! { "key": { "a": 1 }, "name": "a_1" }];
                if let Some(key) = &other {
                    indexes.push(doc! { "key": key.clone(), "name": "other" });
                }
                ok(&ctx, doc! { "createIndexes": "c", "indexes": indexes }).await;
                seed_numbers(&ctx, 30).await;
                let filter = doc! { "a": { "$gte": 2 } };
                let sort = doc! { "a": direction };
                let find = doc! { "find": "c", "filter": filter.clone(), "sort": sort.clone(), "limit": 20, "batchSize": 5 };
                let plan = winning_stage(
                    &ctx,
                    doc! { "find": "c", "filter": filter.clone(), "sort": sort.clone() },
                )
                .await;
                // `{a: -1, b: 1}` is read forward for a descending sort.
                let first = match (direction, &other) {
                    (-1, Some(key)) if key.get_i32("a").ok() == Some(-1) => "other",
                    _ => "a_1",
                };
                assert_eq!(index_used(&plan).as_deref(), Some(first), "{other:?}");
                assert_eq!(
                    plan.get_str("stage").ok(),
                    Some("FETCH"),
                    "no sort stage: {plan}"
                );
                let (id, mut docs) = cursor(&run(&ctx, find).await);
                drop_index(&ctx, first).await;
                let mut id = id;
                while id != 0 {
                    let (next, more) = get_more(&ctx, id, 4).await;
                    docs.extend(more);
                    id = next;
                }
                let a: Vec<i32> = docs.iter().map(|d| d.get_i32("a").unwrap()).collect();
                let expected: Vec<i32> = if direction == 1 {
                    (2..22).collect()
                } else {
                    (10..30).rev().collect()
                };
                assert_eq!(a, expected, "{direction} {other:?}");
            }
        }
    }

    /// An index that becomes multikey under a cursor re-plans it: the
    /// documents that didn't change are each returned once.
    #[tokio::test]
    async fn cursor_replans_when_its_index_becomes_multikey() {
        let ctx = context().await;
        ok(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [{ "key": { "a": 1 }, "name": "a_1" }] },
        )
        .await;
        seed_numbers(&ctx, 20).await;
        let filter = doc! { "a": { "$gt": 4, "$lt": 15 } };
        let (id, mut docs) =
            cursor(&run(&ctx, doc! { "find": "c", "filter": filter, "batchSize": 3 }).await);
        // Matches the filter (1 < 4, 20 > 15... no: 20 is in neither, but
        // 1 < 15 and 20 > 4) without a key in (4, 15).
        ok(
            &ctx,
            doc! { "insert": "c", "documents": [{ "_id": 100, "a": [1, 20] }] },
        )
        .await;
        let mut id = id;
        while id != 0 {
            let (next, more) = get_more(&ctx, id, 3).await;
            docs.extend(more);
            id = next;
        }
        let mut expected: Vec<String> = (0..20)
            .filter(|i| (5..15).contains(&((i * 7) % 20)))
            .map(|i| Bson::Int32(i).to_string())
            .collect();
        expected.push(Bson::Int32(100).to_string());
        expected.sort();
        assert_eq!(sorted_ids(&docs), expected);
    }

    /// Documents that move in the index between batches may be missed or
    /// repeated; the ones that don't move are returned exactly once. Without
    /// a sort, and with a descending one, which reads the index backward.
    #[tokio::test]
    async fn unmoved_documents_are_returned_once() {
        for sort in [None, Some(doc! { "a": -1 })] {
            let ctx = context().await;
            ok(
                &ctx,
                doc! { "createIndexes": "c", "indexes": [{ "key": { "a": 1 }, "name": "a_1" }] },
            )
            .await;
            seed_numbers(&ctx, 40).await;
            let mut find = doc! { "find": "c", "filter": { "a": { "$gte": 0 } }, "batchSize": 5 };
            if let Some(sort) = &sort {
                find.insert("sort", sort.clone());
                let mut explain = find.clone();
                explain.remove("batchSize");
                let plan = winning_stage(&ctx, explain).await;
                assert!(reads_backward(&plan), "{plan}");
            }
            let (mut id, mut docs) = cursor(&run(&ctx, find).await);
            let mut moved = BTreeSet::new();
            let mut round = 0;
            while id != 0 {
                // Move one document backward and one forward past the cursor.
                for (target, a) in [(round * 7 % 40, -1 - round), (round * 11 % 40, 100 + round)] {
                    moved.insert(target);
                    ok(&ctx, doc! { "update": "c", "updates": [{ "q": { "_id": target }, "u": { "$set": { "a": a } } }] }).await;
                }
                round += 1;
                let (next, more) = get_more(&ctx, id, 5).await;
                docs.extend(more);
                id = next;
            }
            check_unmoved(&docs, &moved);
        }
    }

    fn check_unmoved(docs: &[Document], moved: &BTreeSet<i32>) {
        let returned: Vec<i32> = docs.iter().map(|d| d.get_i32("_id").unwrap()).collect();
        for i in 0..40 {
            if !moved.contains(&i) {
                assert_eq!(
                    returned.iter().filter(|r| **r == i).count(),
                    1,
                    "{i} in {returned:?}"
                );
            }
        }
    }
}
