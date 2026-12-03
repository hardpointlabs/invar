//! `find`, `getMore`, `killCursors`, `insert` and `delete`
//! (`mongo/papertrail/research/05-core-command-specifications.md`).
//!
//! # Reads
//!
//! `find` reads its first batch from one snapshot. If more documents may
//! follow, it opens a cursor (see [`crate::cursor`]) that `getMore` pages
//! through. A batch ends at `batchSize` documents, at the `find`'s `limit`, or
//! once it holds [`MAX_BATCH_BYTES`] of documents (always at least one). An
//! `_id` equality filter on a scalar is answered by reading that one record;
//! anything else scans the collection in key order and filters each document.
//! Without a `sort` documents come back in key order.
//!
//! With a `sort` (see [`crate::sort`]) the matching documents are all read,
//! sorted, and cut down by `skip` and `limit` before the first batch is cut.
//! They can't be paged by position in the collection, so what's left after
//! the first batch is kept in the cursor, in memory. The documents read are
//! capped at [`MAX_SORT_BYTES`]; a `find` that matches more fails rather
//! than use the memory.
//!
//! # Writes
//!
//! A write command's statements all run in one transaction, which commits
//! once they're done: with `ordered: true` (the default) the statements up to
//! the first failed one, with `ordered: false` every statement that didn't
//! fail. Failed statements are reported in `writeErrors`. If the commit loses
//! a write conflict to a concurrent writer, the whole command reruns, up to
//! the configured retry count.

use std::collections::{HashSet, VecDeque};

use bson::{doc, Bson, Document};
use document::{Collection, DocumentId, Scan, ScanSpec};
use kv::kv::{Tx, TxIsolation};

use crate::command::{Command, Context, MAX_WRITE_BATCH_SIZE};
use crate::cursor::{CursorSource, CursorState};
use crate::error::{write_error, CommandError, ErrorCode};
use crate::filter::Filter;
use crate::namespace::{encode_id, id_lookup_is_exact, prepare_insert, Namespace};
use crate::sort::SortSpec;
use crate::wire::MAX_BSON_OBJECT_SIZE;

/// A batch stops growing once its documents add up to this many bytes.
pub const MAX_BATCH_BYTES: usize = MAX_BSON_OBJECT_SIZE;

/// The most document bytes a sorting `find` reads. Matches the 100 MiB
/// MongoDB allows a sort without disk use.
pub const MAX_SORT_BYTES: usize = 100 * 1024 * 1024;

/// `find` options that would change which documents come back, or in what
/// order, and aren't implemented. Rejected rather than ignored.
const UNSUPPORTED_FIND_OPTIONS: &[&str] = &[
    "projection",
    "hint",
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

pub async fn find(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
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

    let collection = Collection::open(ns.keyspace());
    let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
    if let Some(sort) = sort {
        let sorted = read_sorted(&*tx, &collection, &filter, &sort, skip, limit).await;
        tx.discard();
        let mut buffer = sorted?;
        let docs = take_batch(&mut buffer, min_some(batch_size, limit));
        let id = if buffer.is_empty() || single_batch {
            0
        } else {
            ctx.cursors.open(CursorState {
                ns: ns.clone(),
                source: CursorSource::Sorted(buffer),
                remaining: None,
            })
        };
        return Ok(cursor_reply(id, &ns, "firstBatch", docs));
    }
    let batch = read_batch(
        &*tx,
        &collection,
        &filter,
        None,
        skip,
        min_some(batch_size, limit),
    )
    .await;
    tx.discard();
    let batch = batch?;

    let remaining = limit.map(|l| l - batch.docs.len() as u64);
    let id = match batch.resume_after {
        Some(resume_after) if !single_batch && remaining != Some(0) => {
            ctx.cursors.open(CursorState {
                ns: ns.clone(),
                source: CursorSource::Scan {
                    filter,
                    resume_after,
                },
                remaining,
            })
        }
        _ => 0,
    };
    Ok(cursor_reply(id, &ns, "firstBatch", batch.docs))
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

    let mut state = ctx.cursors.take(id).ok_or_else(|| {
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

    let max_docs = min_some(batch_size, state.remaining);
    let (filter, resume_after) = match &mut state.source {
        CursorSource::Sorted(buffer) => {
            // Nothing to read: the documents were taken at the `find`.
            let docs = take_batch(buffer, batch_size);
            if buffer.is_empty() {
                // Exhausted: the cursor stays closed.
                return Ok(cursor_reply(0, &state.ns, "nextBatch", docs));
            }
            let reply = cursor_reply(id, &state.ns, "nextBatch", docs);
            ctx.cursors.restore(id, state);
            return Ok(reply);
        }
        CursorSource::Scan {
            filter,
            resume_after,
        } => (filter.clone(), resume_after.clone()),
    };

    let collection = Collection::open(state.ns.keyspace());
    let read = async {
        let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
        let batch = read_batch(&*tx, &collection, &filter, Some(resume_after), 0, max_docs).await;
        tx.discard();
        batch
    };
    let batch = match read.await {
        Ok(batch) => batch,
        Err(e) => {
            // Nothing was returned, so the client may try again.
            ctx.cursors.restore(id, state);
            return Err(e);
        }
    };

    state.remaining = state.remaining.map(|r| r - batch.docs.len() as u64);
    match batch.resume_after {
        Some(next) if state.remaining != Some(0) => {
            state.source = CursorSource::Scan {
                filter,
                resume_after: next,
            };
            let reply = cursor_reply(id, &state.ns, "nextBatch", batch.docs);
            ctx.cursors.restore(id, state);
            Ok(reply)
        }
        // Exhausted: the cursor stays closed.
        _ => Ok(cursor_reply(0, &state.ns, "nextBatch", batch.docs)),
    }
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

    let collection = Collection::open(ns.keyspace());
    let mut attempt = 0;
    loop {
        let tx = ctx.store.begin(true, TxIsolation::Snapshot).await?;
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
            Ok(_) => return Ok(write_reply(n, errors)),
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
                Err(document::Error::AlreadyExists) => write_error(
                    i,
                    ErrorCode::DuplicateKey,
                    format!(
                        "E11000 duplicate key error collection: {} dup key: {{ _id: {} }}",
                        ns.full_name(),
                        doc.get("_id").expect("prepared documents have an _id")
                    ),
                ),
                Err(e) => return Err(e.into()),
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
    let statements: Vec<Result<(Filter, bool), Document>> = statements(cmd, "deletes")?
        .iter()
        .enumerate()
        .map(|(i, s)| parse_delete(s).map_err(|e| write_error(i, e.code, e.message)))
        .collect();

    let collection = Collection::open(ns.keyspace());
    let mut attempt = 0;
    loop {
        let tx = ctx.store.begin(true, TxIsolation::Snapshot).await?;
        let deleted = delete_all(&*tx, &collection, &statements, ordered).await;
        let (n, errors) = match deleted {
            Ok(deleted) => deleted,
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(_) => return Ok(write_reply(n, errors)),
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(ns = %ns.full_name(), attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// A delete statement: `{q: <filter>, limit: 0 | 1}`. Returns the filter
/// and whether to delete only the first match.
fn parse_delete(statement: &Document) -> Result<(Filter, bool), CommandError> {
    let filter = match statement.get("q") {
        Some(Bson::Document(q)) => Filter::parse(q)?,
        _ => return Err(bad_value("delete statement needs a 'q' document")),
    };
    let one = match integer(statement, "limit")? {
        Some(0) => false,
        Some(1) => true,
        _ => return Err(bad_value("delete statement 'limit' must be 0 or 1")),
    };
    for option in ["collation", "hint"] {
        if is_set(statement.get(option)) {
            return Err(bad_value(format!(
                "delete option '{option}' is not supported"
            )));
        }
    }
    Ok((filter, one))
}

async fn delete_all(
    tx: &dyn Tx,
    collection: &Collection,
    statements: &[Result<(Filter, bool), Document>],
    ordered: bool,
) -> Result<(usize, Vec<Document>), CommandError> {
    let mut n = 0;
    let mut errors = vec![];
    // Documents deleted by earlier statements, which a scan in this
    // transaction may still return.
    let mut deleted = HashSet::new();
    for statement in statements {
        match statement {
            Err(write_error) => {
                errors.push(write_error.clone());
                if ordered {
                    break;
                }
            }
            Ok((filter, one)) => {
                for id in matching_ids(tx, collection, filter, *one, &deleted).await? {
                    if collection.delete(tx, &id).await? {
                        n += 1;
                        deleted.insert(id);
                    }
                }
            }
        }
    }
    Ok((n, errors))
}

/// The ids of the documents `filter` matches, leaving out `excluded`: all of
/// them, or only the first.
async fn matching_ids(
    tx: &dyn Tx,
    collection: &Collection,
    filter: &Filter,
    one: bool,
    excluded: &HashSet<DocumentId>,
) -> Result<Vec<DocumentId>, CommandError> {
    if let Some(id) = filter.id_equality().filter(|id| id_lookup_is_exact(id)) {
        let id = encode_id(id)?;
        let found = collection.get(tx, &id).await?;
        return Ok(match found {
            Some(stored) if !excluded.contains(&id) && filter.matches(&stored.doc) => vec![id],
            _ => vec![],
        });
    }
    let mut scan = collection.scan(tx, ScanSpec::default()).await?;
    let mut ids = vec![];
    let result = async {
        while let Some(stored) = scan.next().await? {
            if !excluded.contains(&stored.id) && filter.matches(&stored.doc) {
                ids.push(stored.id);
                if one {
                    break;
                }
            }
        }
        Ok::<_, CommandError>(())
    }
    .await;
    scan.close().await?;
    result.map(|()| ids)
}

/// One batch of a read.
struct Batch {
    docs: Vec<Document>,
    /// Where the next batch starts; `None` if there are no more documents.
    resume_after: Option<DocumentId>,
}

/// Reads up to `max_docs` (unbounded if `None`) documents matching `filter`,
/// starting after `start_after`, having first passed over `skip` matches.
async fn read_batch(
    tx: &dyn Tx,
    collection: &Collection,
    filter: &Filter,
    start_after: Option<DocumentId>,
    skip: u64,
    max_docs: Option<u64>,
) -> Result<Batch, CommandError> {
    if let Some(id) = filter.id_equality().filter(|id| id_lookup_is_exact(id)) {
        // At most one document can match, so it all fits in the first batch.
        let mut docs = vec![];
        if start_after.is_none() && skip == 0 {
            if let Some(stored) = collection.get(tx, &encode_id(id)?).await? {
                if filter.matches(&stored.doc) {
                    docs.push(stored.doc);
                }
            }
        }
        return Ok(Batch {
            docs,
            resume_after: None,
        });
    }

    let mut scan = collection.scan(tx, ScanSpec { start_after }).await?;
    let batch = fill_batch(&mut scan, filter, skip, max_docs).await;
    scan.close().await?;
    batch
}

/// Reads every document `filter` matches, sorted, with `skip` and then
/// `limit` applied. Fails if the matches add up to more than
/// [`MAX_SORT_BYTES`].
async fn read_sorted(
    tx: &dyn Tx,
    collection: &Collection,
    filter: &Filter,
    sort: &SortSpec,
    skip: u64,
    limit: Option<u64>,
) -> Result<VecDeque<Document>, CommandError> {
    let mut scan = collection.scan(tx, ScanSpec::default()).await?;
    let mut keyed = vec![];
    let mut bytes = 0;
    let read = async {
        while let Some(stored) = scan.next().await? {
            if !filter.matches(&stored.doc) {
                continue;
            }
            bytes += encoded_len(&stored.doc);
            if bytes > MAX_SORT_BYTES {
                return Err(CommandError::new(
                    ErrorCode::QueryExceededMemoryLimitNoDiskUseAllowed,
                    format!("sort exceeded the memory limit of {MAX_SORT_BYTES} bytes"),
                ));
            }
            keyed.push((sort.key(&stored.doc)?, stored.doc));
        }
        Ok::<_, CommandError>(())
    }
    .await;
    scan.close().await?;
    read?;

    // Stable, so documents that tie stay in key order.
    keyed.sort_by(|a, b| sort.compare(&a.0, &b.0));
    let skip = usize::try_from(skip).unwrap_or(usize::MAX);
    let limit = limit.map_or(usize::MAX, |l| usize::try_from(l).unwrap_or(usize::MAX));
    Ok(keyed
        .into_iter()
        .skip(skip)
        .take(limit)
        .map(|(_, doc)| doc)
        .collect())
}

/// Takes up to `max_docs` (unbounded if `None`) documents off the front of
/// `buffer`, stopping before the batch would pass [`MAX_BATCH_BYTES`] (but
/// always taking at least one).
fn take_batch(buffer: &mut VecDeque<Document>, max_docs: Option<u64>) -> Vec<Document> {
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

async fn fill_batch(
    scan: &mut Scan,
    filter: &Filter,
    mut skip: u64,
    max_docs: Option<u64>,
) -> Result<Batch, CommandError> {
    let mut docs = vec![];
    let mut bytes = 0;
    let mut last_id = None;
    while let Some(stored) = scan.next().await? {
        if !filter.matches(&stored.doc) {
            continue;
        }
        if skip > 0 {
            skip -= 1;
            continue;
        }
        let len = encoded_len(&stored.doc);
        if !docs.is_empty() && bytes + len > MAX_BATCH_BYTES {
            // Full. The next batch starts after the last document returned,
            // so it reads this one again.
            return Ok(Batch {
                docs,
                resume_after: last_id,
            });
        }
        bytes += len;
        docs.push(stored.doc);
        last_id = Some(stored.id);
        if max_docs.is_some_and(|max| docs.len() as u64 >= max) {
            return Ok(Batch {
                docs,
                resume_after: last_id,
            });
        }
    }
    Ok(Batch {
        docs,
        resume_after: None,
    })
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
fn integer(body: &Document, field: &str) -> Result<Option<i64>, CommandError> {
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
fn is_set(value: Option<&Bson>) -> bool {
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

fn encoded_len(doc: &Document) -> usize {
    let mut out = Vec::new();
    doc.to_writer(&mut out)
        .map(|()| out.len())
        .unwrap_or(usize::MAX)
}

pub(crate) fn bad_value(message: impl Into<String>) -> CommandError {
    CommandError::new(ErrorCode::BadValue, message)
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
