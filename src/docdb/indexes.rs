//! `createIndexes`, `listIndexes` and `dropIndexes`
//! (`mongo/papertrail/research/05-core-command-specifications.md`).
//!
//! Indexes are the document crate's ([`document::index`]): ordered, on one
//! or more fields, optionally unique. A missing field is keyed as `null`,
//! as filters treat it. Every collection also has the `_id` index, named
//! `_id_`, which is the record key itself and is never in the crate's
//! catalog: it is listed and counted here.
//!
//! An index is built over the collection's documents before
//! `createIndexes` replies, while writes to the collection wait (see
//! [`document::gate`]). The command is all or nothing: if one of its
//! indexes can't be created (it clashes with an existing index, or the
//! documents already break its uniqueness) the ones it created before are
//! removed again and the command fails.

use bson::{doc, Bson, Document};
use document::{
    CatalogWriteGuard, Collection, CreateIndex, Direction, DocumentPath, IndexDefinition,
    IndexField, IndexId, IndexOptions, IndexSpec,
};
use kv::kv::TxIsolation;

use crate::command::{Command, Context};
use crate::crud::{bad_value, bool_field, string_field};
use crate::error::{index_error, CommandError, ErrorCode};
use crate::namespace::Namespace;

/// The `_id` index's name.
const ID_INDEX: &str = "_id_";
/// The index version reported as `v`.
const INDEX_VERSION: i32 = 2;

/// Index spec options that are accepted when they ask for the default, and
/// rejected otherwise.
const DEFAULT_ONLY_OPTIONS: &[&str] = &["sparse", "hidden"];

/// Index spec options accepted and ignored: `background` only says how a
/// build may share the collection with writes, and builds here always run
/// with writes waiting.
const IGNORED_OPTIONS: &[&str] = &["background"];

/// One requested index.
enum Requested {
    /// `{_id: 1}` named `_id_`: always there.
    Id,
    Index(IndexSpec),
}

/// `createIndexes`: creates each index in `indexes` that doesn't exist yet.
/// One that exists already, with the same name, key and options, is left
/// as it is. `commitQuorum` and `writeConcern` are ignored: there is one
/// node.
pub async fn create_indexes(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "createIndexes")?)?;
    let requested = match body.get("indexes") {
        Some(Bson::Array(specs)) if !specs.is_empty() => specs
            .iter()
            .map(|spec| match spec {
                Bson::Document(spec) => parse_spec(spec),
                _ => Err(bad_value("each of 'indexes' must be a document")),
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err(bad_value("'indexes' must be a non-empty array")),
    };

    let collection = Collection::open(ns.keyspace());
    let gate = ctx.gates.write(collection.keyspace()).await;
    let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
    let existing = async {
        let existed = collection.exists(&*tx).await?;
        Ok::<_, document::Error>((existed, collection.indexes(&*tx).await?.len()))
    }
    .await;
    tx.discard();
    let (existed, before) = existing?;

    let mut created: Vec<IndexId> = vec![];
    let mut failure = None;
    for request in requested {
        let Requested::Index(spec) = request else {
            continue;
        };
        let name = spec.name.clone();
        match collection.create_index(&*ctx.store, &gate, spec).await {
            Ok(CreateIndex::Created(id)) => created.push(id),
            Ok(CreateIndex::AlreadyExists(_)) => {}
            Ok(CreateIndex::Clash { by_name, by_key }) => {
                failure = Some(clash(&name, by_name.as_deref(), by_key.as_deref()));
                break;
            }
            Err(document::Error::Index(e)) => {
                failure = Some(index_error(Some(&ns.full_name()), &e));
                break;
            }
            Err(e) => {
                failure = Some(e.into());
                break;
            }
        }
    }
    if let Some(failure) = failure {
        undo(ctx, &collection, &gate, existed, &created).await?;
        return Err(failure);
    }
    // Plus the `_id` index.
    Ok(doc! {
        "createdCollectionAutomatically": !existed,
        "indexesBefore": (before + 1) as i32,
        "indexesAfter": (before + created.len() + 1) as i32,
        "ok": 1,
    })
}

/// Removes what a failed `createIndexes` made: the indexes it created, and
/// the collection if it made that too (it can hold no documents, since
/// writes wait for the command).
async fn undo(
    ctx: &Context,
    collection: &Collection,
    gate: &CatalogWriteGuard,
    existed: bool,
    created: &[IndexId],
) -> Result<(), CommandError> {
    if created.is_empty() && existed {
        return Ok(());
    }
    let tx = ctx.store.begin(true, TxIsolation::Snapshot).await?;
    let undone = async {
        if existed {
            for id in created {
                collection.drop_index(&*tx, gate, *id).await?;
            }
        } else {
            collection.drop_all(&*tx).await?;
        }
        Ok::<_, document::Error>(())
    }
    .await;
    match undone {
        Ok(()) => Ok(tx.commit().await.map(|_| ())?),
        Err(e) => {
            tx.discard();
            Err(e.into())
        }
    }
}

fn clash(
    name: &str,
    by_name: Option<&IndexDefinition>,
    by_key: Option<&IndexDefinition>,
) -> CommandError {
    let message = match (by_name, by_key) {
        (Some(_), _) => {
            format!("an index named '{name}' already exists with a different key or options")
        }
        (None, Some(other)) => format!(
            "index '{name}' has the same key as existing index '{}'",
            other.name
        ),
        (None, None) => format!("index '{name}' clashes with an existing index"),
    };
    CommandError::new(ErrorCode::BadValue, message)
}

fn parse_spec(spec: &Document) -> Result<Requested, CommandError> {
    let key = match spec.get("key") {
        Some(Bson::Document(key)) => key,
        _ => return Err(bad_value("index 'key' must be a non-empty document")),
    };
    let name = match spec.get("name") {
        Some(Bson::String(name)) if !name.is_empty() => name.clone(),
        _ => return Err(bad_value("index 'name' must be a non-empty string")),
    };
    let unique = bool_field(spec, "unique", false)?;
    for option in spec.keys() {
        match option.as_str() {
            "key" | "name" | "unique" => {}
            o if IGNORED_OPTIONS.contains(&o) => {}
            o if DEFAULT_ONLY_OPTIONS.contains(&o) => {
                if bool_field(spec, o, false)? {
                    return Err(bad_value(format!("index option '{o}' is not supported")));
                }
            }
            o => return Err(bad_value(format!("index option '{o}' is not supported"))),
        }
    }

    let fields = parse_key(key)?;
    let id_key = is_id_key(&fields);
    match (id_key, name == ID_INDEX) {
        (true, true) => return Ok(Requested::Id),
        (true, false) => {
            return Err(bad_value(format!(
                "index '{name}' has the same key as the '{ID_INDEX}' index"
            )))
        }
        (false, true) => {
            return Err(bad_value(format!(
                "the name '{ID_INDEX}' is the _id index's"
            )))
        }
        (false, false) => {}
    }
    Ok(Requested::Index(IndexSpec {
        name,
        fields,
        options: IndexOptions {
            unique,
            // Filters match a missing field to null; keys follow them.
            missing_as_null: true,
        },
    }))
}

/// An index key document's fields: `{<path>: 1 | -1, ...}`.
fn parse_key(key: &Document) -> Result<Vec<IndexField>, CommandError> {
    if key.is_empty() {
        return Err(bad_value("index 'key' must be a non-empty document"));
    }
    let mut fields = vec![];
    for (path, direction) in key {
        let direction = match direction {
            Bson::Int32(1) | Bson::Int64(1) => Direction::Asc,
            Bson::Int32(-1) | Bson::Int64(-1) => Direction::Desc,
            Bson::Double(d) if *d == 1.0 => Direction::Asc,
            Bson::Double(d) if *d == -1.0 => Direction::Desc,
            other => {
                return Err(bad_value(format!(
                    "index key '{path}': only 1 and -1 are supported, not {other}"
                )))
            }
        };
        if path.split('.').any(|s| s.is_empty() || s.starts_with('$')) {
            return Err(bad_value(format!("index key '{path}' is not a field path")));
        }
        fields.push(IndexField::new(
            DocumentPath::fields(path.split('.')),
            direction,
        ));
    }
    Ok(fields)
}

/// Whether `fields` is the `_id` index's key, `{_id: 1}`.
fn is_id_key(fields: &[IndexField]) -> bool {
    fields.len() == 1
        && fields[0].direction == Direction::Asc
        && fields[0].path == DocumentPath::fields(["_id"])
}

/// What `dropIndexes` removes.
enum DropTarget {
    /// `"*"`: every index but `_id_`.
    All,
    Name(String),
    Key(Vec<IndexField>),
}

/// `dropIndexes`: removes one index, by name or by key document, or with
/// `"*"` every index but `_id_`. Replies with how many indexes the
/// collection had before, `_id_` included. `NamespaceNotFound` if there is
/// no such collection; the `_id_` index, or an index that doesn't exist, is
/// `BadValue`. The indexes are removed in one transaction, holding the
/// collection's write gate, so writes to the collection wait for it.
/// `writeConcern` is ignored: there is one node.
pub async fn drop_indexes(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "dropIndexes")?)?;
    let target = match body.get("index") {
        Some(Bson::String(name)) if name == "*" => DropTarget::All,
        Some(Bson::String(name)) if !name.is_empty() => DropTarget::Name(name.clone()),
        Some(Bson::Document(key)) => DropTarget::Key(parse_key(key)?),
        _ => {
            return Err(bad_value(
                "'index' must be an index name, \"*\" or an index key document",
            ))
        }
    };
    match &target {
        DropTarget::Name(name) if name == ID_INDEX => {
            return Err(bad_value(format!(
                "the '{ID_INDEX}' index can't be dropped"
            )))
        }
        DropTarget::Key(fields) if is_id_key(fields) => {
            return Err(bad_value(format!(
                "the '{ID_INDEX}' index can't be dropped"
            )))
        }
        _ => {}
    }

    let collection = Collection::open(ns.keyspace());
    let gate = ctx.gates.write(collection.keyspace()).await;
    let tx = ctx.store.begin(true, TxIsolation::Snapshot).await?;
    let dropped = async {
        if !collection.exists(&*tx).await? {
            return Err(CommandError::new(
                ErrorCode::NamespaceNotFound,
                "ns not found",
            ));
        }
        let indexes = collection.indexes(&*tx).await?;
        let doomed: Vec<&IndexDefinition> = match &target {
            DropTarget::All => indexes.iter().collect(),
            DropTarget::Name(name) => match indexes.iter().find(|i| &i.name == name) {
                Some(index) => vec![index],
                None => return Err(bad_value(format!("index not found with name [{name}]"))),
            },
            DropTarget::Key(fields) => match indexes.iter().find(|i| &i.fields == fields) {
                Some(index) => vec![index],
                None => return Err(bad_value("no index with that key")),
            },
        };
        for index in doomed {
            collection.drop_index(&*tx, &gate, index.id).await?;
        }
        // Plus the `_id` index.
        Ok(indexes.len() + 1)
    }
    .await;
    let was = match dropped {
        Ok(was) => was,
        Err(e) => {
            tx.discard();
            return Err(e);
        }
    };
    tx.commit().await?;
    Ok(doc! { "nIndexesWas": was as i32, "ok": 1 })
}

/// `listIndexes`: the `_id` index, then the collection's other indexes in
/// the order they were created. The whole list is the first batch.
/// `NamespaceNotFound` if there is no such collection.
pub async fn list_indexes(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let ns = Namespace::new(cmd.db, string_field(body, "listIndexes")?)?;
    if !matches!(body.get("cursor"), None | Some(Bson::Document(_))) {
        return Err(bad_value("'cursor' must be a document"));
    }
    let collection = Collection::open(ns.keyspace());
    let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
    let listed = async {
        if !collection.exists(&*tx).await? {
            return Ok(None);
        }
        Ok::<_, document::Error>(Some(collection.indexes(&*tx).await?))
    }
    .await;
    tx.discard();
    let Some(indexes) = listed? else {
        return Err(CommandError::new(
            ErrorCode::NamespaceNotFound,
            format!("ns does not exist: {}", ns.full_name()),
        ));
    };

    let mut batch = vec![Bson::Document(
        doc! { "v": INDEX_VERSION, "key": { "_id": 1 }, "name": ID_INDEX },
    )];
    for index in indexes {
        let mut key = Document::new();
        for field in &index.fields {
            let direction = match field.direction {
                Direction::Asc => 1,
                Direction::Desc => -1,
            };
            key.insert(field.path.to_string(), direction);
        }
        let mut entry = doc! { "v": INDEX_VERSION, "key": key, "name": index.name };
        if index.options.unique {
            entry.insert("unique", true);
        }
        batch.push(Bson::Document(entry));
    }
    Ok(doc! {
        "cursor": {
            "id": 0_i64,
            "ns": format!("{}.$cmd.listIndexes.{}", ns.db, ns.collection),
            "firstBatch": batch,
        },
        "ok": 1,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::command::{self, Connection};

    async fn ctx() -> Context {
        Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0)
    }

    async fn run(ctx: &Context, body: Document) -> Document {
        let mut conn = Connection::new(1);
        let cmd = Command {
            db: "db",
            body: &body,
            sequences: &[],
        };
        command::run(ctx, &mut conn, cmd).await
    }

    fn code(reply: &Document) -> Option<i32> {
        reply.get_i32("code").ok()
    }

    fn write_codes(reply: &Document) -> Vec<i32> {
        reply
            .get_array("writeErrors")
            .map(|errors| {
                errors
                    .iter()
                    .map(|e| e.as_document().unwrap().get_i32("code").unwrap())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn unique(name: &str, key: Document) -> Document {
        doc! { "key": key, "name": name, "unique": true }
    }

    fn names(reply: &Document) -> Vec<String> {
        reply
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap()
            .iter()
            .map(|d| {
                d.as_document()
                    .unwrap()
                    .get_str("name")
                    .unwrap()
                    .to_string()
            })
            .collect()
    }

    #[tokio::test]
    async fn creates_lists_and_is_idempotent() {
        let ctx = ctx().await;
        let spec = unique(
            "agg",
            doc! { "aggregateIdentifier": 1, "sequenceNumber": 1 },
        );
        let reply = run(
            &ctx,
            doc! { "createIndexes": "events", "indexes": [spec.clone()] },
        )
        .await;
        assert_eq!(
            reply,
            doc! {
                "createdCollectionAutomatically": true,
                "indexesBefore": 1,
                "indexesAfter": 2,
                "ok": 1,
            }
        );
        // Again, with the `_id` index and a new non-unique one.
        let reply = run(
            &ctx,
            doc! { "createIndexes": "events", "indexes": [
                spec,
                { "key": { "_id": 1 }, "name": "_id_" },
                { "key": { "ts": -1 }, "name": "ts", "background": false },
            ] },
        )
        .await;
        assert_eq!(
            reply.get_bool("createdCollectionAutomatically").ok(),
            Some(false)
        );
        assert_eq!(reply.get_i32("indexesBefore").ok(), Some(2));
        assert_eq!(reply.get_i32("indexesAfter").ok(), Some(3));

        let reply = run(&ctx, doc! { "listIndexes": "events", "cursor": {} }).await;
        assert_eq!(
            reply.get_document("cursor").unwrap().get_str("ns").ok(),
            Some("db.$cmd.listIndexes.events")
        );
        let batch = reply
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap();
        assert_eq!(
            batch,
            &vec![
                Bson::Document(doc! { "v": 2, "key": { "_id": 1 }, "name": "_id_" }),
                Bson::Document(doc! {
                    "v": 2,
                    "key": { "aggregateIdentifier": 1, "sequenceNumber": 1 },
                    "name": "agg",
                    "unique": true,
                }),
                Bson::Document(doc! { "v": 2, "key": { "ts": -1 }, "name": "ts" }),
            ]
        );

        let reply = run(&ctx, doc! { "drop": "events" }).await;
        assert_eq!(reply.get_i32("nIndexesWas").ok(), Some(3));
        let reply = run(&ctx, doc! { "listIndexes": "events", "cursor": {} }).await;
        assert_eq!(code(&reply), Some(26));
    }

    #[tokio::test]
    async fn unique_indexes_refuse_duplicates_on_every_write_path() {
        let ctx = ctx().await;
        run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [unique("k_1", doc! { "k": 1 })] },
        )
        .await;
        let reply = run(
            &ctx,
            doc! { "insert": "c", "documents": [{ "_id": 1, "k": 1 }, { "_id": 2, "k": 1.0 }] },
        )
        .await;
        assert_eq!(reply.get_i32("n").ok(), Some(1));
        assert_eq!(write_codes(&reply), vec![11000]);
        let message = reply.get_array("writeErrors").unwrap()[0]
            .as_document()
            .unwrap()
            .get_str("errmsg")
            .unwrap()
            .to_string();
        assert_eq!(
            message,
            "E11000 duplicate key error collection: db.c index: k_1 dup key: { k: 1 }"
        );

        // Unordered: the rest still go in.
        let reply = run(
            &ctx,
            doc! { "insert": "c", "ordered": false, "documents": [
                { "_id": 3, "k": 1 }, { "_id": 4, "k": 4 }, { "_id": 5 }, { "_id": 6, "k": null },
            ] },
        )
        .await;
        assert_eq!(reply.get_i32("n").ok(), Some(2));
        assert_eq!(write_codes(&reply), vec![11000, 11000]);

        // update and findAndModify.
        let reply = run(
            &ctx,
            doc! { "update": "c", "updates": [{ "q": { "_id": 4 }, "u": { "$set": { "k": 1 } } }] },
        )
        .await;
        assert_eq!(write_codes(&reply), vec![11000]);
        let reply = run(
            &ctx,
            doc! { "findAndModify": "c", "query": { "_id": 4 }, "update": { "$set": { "k": 1 } } },
        )
        .await;
        assert_eq!(code(&reply), Some(11000));
        // Moving a key frees it.
        let reply = run(
            &ctx,
            doc! { "update": "c", "updates": [{ "q": { "_id": 1 }, "u": { "$set": { "k": 9 } } }] },
        )
        .await;
        assert_eq!(reply.get_i32("nModified").ok(), Some(1), "{reply}");
        let reply = run(
            &ctx,
            doc! { "insert": "c", "documents": [{ "_id": 7, "k": 1 }] },
        )
        .await;
        assert_eq!(reply.get_i32("n").ok(), Some(1), "{reply}");
    }

    #[tokio::test]
    async fn a_multi_update_refused_part_way_writes_nothing() {
        let ctx = ctx().await;
        run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [unique("k_1", doc! { "k": 1 })] },
        )
        .await;
        run(
            &ctx,
            doc! { "insert": "c", "documents": [
                { "_id": 1, "k": 1, "g": 1 }, { "_id": 2, "k": 2, "g": 1 },
            ] },
        )
        .await;
        // Both documents to k: 5: the second collides with the first.
        let reply = run(
            &ctx,
            doc! { "update": "c", "ordered": false, "updates": [
                { "q": { "g": 1 }, "u": { "$set": { "k": 5 } }, "multi": true },
                { "q": { "_id": 2 }, "u": { "$set": { "x": 1 } } },
            ] },
        )
        .await;
        assert_eq!(write_codes(&reply), vec![11000], "{reply}");
        assert_eq!(reply.get_i32("nModified").ok(), Some(1), "{reply}");
        let reply = run(&ctx, doc! { "find": "c", "filter": {} }).await;
        let docs = reply
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap();
        assert_eq!(
            docs,
            &vec![
                Bson::Document(doc! { "_id": 1, "k": 1, "g": 1 }),
                Bson::Document(doc! { "_id": 2, "k": 2, "g": 1, "x": 1 }),
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_command_creates_nothing() {
        let ctx = ctx().await;
        run(
            &ctx,
            doc! { "insert": "c", "documents": [{ "_id": 1, "k": 1 }, { "_id": 2, "k": 1 }] },
        )
        .await;
        // The second can't be built; the first is removed again.
        let reply = run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [
                unique("j_1", doc! { "j": 1 }),
                unique("k_1", doc! { "k": 1 }),
            ] },
        )
        .await;
        assert_eq!(code(&reply), Some(11000), "{reply}");
        let reply = run(&ctx, doc! { "listIndexes": "c", "cursor": {} }).await;
        assert_eq!(names(&reply), ["_id_"]);

        // A clash within one command, on a new collection: no collection.
        let reply = run(
            &ctx,
            doc! { "createIndexes": "d", "indexes": [
                unique("a", doc! { "a": 1 }),
                unique("a", doc! { "b": 1 }),
            ] },
        )
        .await;
        assert_eq!(code(&reply), Some(2), "{reply}");
        let reply = run(&ctx, doc! { "listIndexes": "d", "cursor": {} }).await;
        assert_eq!(code(&reply), Some(26), "{reply}");
    }

    #[tokio::test]
    async fn rejects_what_it_cannot_do() {
        let ctx = ctx().await;
        for spec in [
            doc! { "key": { "a": "text" }, "name": "t" },
            doc! { "key": { "a": 2 }, "name": "t" },
            doc! { "key": {}, "name": "t" },
            doc! { "key": { "a": 1 } },
            doc! { "key": { "a..b": 1 }, "name": "t" },
            doc! { "key": { "a": 1 }, "name": "t", "sparse": true },
            doc! { "key": { "a": 1 }, "name": "t", "expireAfterSeconds": 5 },
            doc! { "key": { "a": 1 }, "name": "t", "partialFilterExpression": {} },
            doc! { "key": { "_id": 1 }, "name": "other" },
            doc! { "key": { "a": 1 }, "name": "_id_" },
        ] {
            let reply = run(
                &ctx,
                doc! { "createIndexes": "c", "indexes": [spec.clone()] },
            )
            .await;
            assert_eq!(code(&reply), Some(2), "{spec}: {reply}");
        }
        // A clash with an existing index.
        run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [unique("a", doc! { "a": 1 })] },
        )
        .await;
        for spec in [
            doc! { "key": { "a": 1 }, "name": "a" },
            doc! { "key": { "a": 1 }, "name": "b" },
            doc! { "key": { "b": 1 }, "name": "a", "unique": true },
        ] {
            let reply = run(
                &ctx,
                doc! { "createIndexes": "c", "indexes": [spec.clone()] },
            )
            .await;
            assert_eq!(code(&reply), Some(2), "{spec}: {reply}");
        }
        // A document the index can't hold.
        let reply = run(
            &ctx,
            doc! { "insert": "c", "documents": [{ "_id": 1, "a": Bson::MinKey }] },
        )
        .await;
        assert_eq!(write_codes(&reply), vec![2], "{reply}");
    }

    #[tokio::test]
    async fn drops_by_name_key_or_all() {
        let ctx = ctx().await;
        run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [
                unique("a_1", doc! { "a": 1 }),
                { "key": { "b": -1 }, "name": "b_-1" },
                { "key": { "c": 1, "d": 1 }, "name": "cd" },
            ] },
        )
        .await;
        run(
            &ctx,
            doc! { "insert": "c", "documents": [{ "_id": 1, "a": 1 }] },
        )
        .await;

        let reply = run(&ctx, doc! { "dropIndexes": "c", "index": "a_1" }).await;
        assert_eq!(reply, doc! { "nIndexesWas": 4, "ok": 1 });
        // No longer enforced.
        let reply = run(
            &ctx,
            doc! { "insert": "c", "documents": [{ "_id": 2, "a": 1 }] },
        )
        .await;
        assert_eq!(reply.get_i32("n").ok(), Some(1), "{reply}");

        let reply = run(&ctx, doc! { "dropIndexes": "c", "index": { "b": -1 } }).await;
        assert_eq!(reply.get_i32("nIndexesWas").ok(), Some(3), "{reply}");
        let reply = run(&ctx, doc! { "listIndexes": "c", "cursor": {} }).await;
        assert_eq!(names(&reply), ["_id_", "cd"]);

        // Recreating a dropped index builds it afresh: the duplicates are
        // now there, so it fails.
        let reply = run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [unique("a_1", doc! { "a": 1 })] },
        )
        .await;
        assert_eq!(code(&reply), Some(11000), "{reply}");

        let reply = run(&ctx, doc! { "dropIndexes": "c", "index": "*" }).await;
        assert_eq!(reply.get_i32("nIndexesWas").ok(), Some(2), "{reply}");
        let reply = run(&ctx, doc! { "dropIndexes": "c", "index": "*" }).await;
        assert_eq!(reply.get_i32("nIndexesWas").ok(), Some(1), "{reply}");
        let reply = run(&ctx, doc! { "listIndexes": "c", "cursor": {} }).await;
        assert_eq!(names(&reply), ["_id_"]);
    }

    #[tokio::test]
    async fn drop_refusals() {
        let ctx = ctx().await;
        let reply = run(&ctx, doc! { "dropIndexes": "none", "index": "*" }).await;
        assert_eq!(code(&reply), Some(26), "{reply}");
        run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": [unique("a_1", doc! { "a": 1 })] },
        )
        .await;
        for index in [
            Bson::String("_id_".into()),
            Bson::Document(doc! { "_id": 1 }),
            Bson::String("nope".into()),
            Bson::Document(doc! { "a": -1 }),
            Bson::Document(doc! {}),
            Bson::Int32(1),
            Bson::String("".into()),
        ] {
            let reply = run(&ctx, doc! { "dropIndexes": "c", "index": index.clone() }).await;
            assert_eq!(code(&reply), Some(2), "{index}: {reply}");
        }
        let reply = run(&ctx, doc! { "dropIndexes": "c" }).await;
        assert_eq!(code(&reply), Some(2), "{reply}");
        let reply = run(&ctx, doc! { "listIndexes": "c", "cursor": {} }).await;
        assert_eq!(names(&reply), ["_id_", "a_1"]);
    }
}
