//! `listDatabases`, `listCollections`, `drop` and `dropDatabase`
//! (`mongo/papertrail/research/05-core-command-specifications.md`).
//!
//! What exists, and where it lives in the key-value store, is described in
//! [`crate::namespace`]: databases and collections are found from the keys
//! rather than from a catalog.
//!
//! The two drops run in one transaction each, which commits once everything
//! under the collection (or database) is deleted, and reruns if it loses a
//! write conflict. Each first takes the write gate ([`Context::gates`]) of
//! every collection it drops, so it waits for the writes in flight there,
//! and no write that loaded a collection's indexes commits entries for them
//! after they're gone. `dropDatabase` drops the collections there were when
//! it started: one created meanwhile is left, as if created after the drop.

use bson::{doc, Bson, Document};
use document::Collection;
use kv::kv::{Tx, TxIsolation};

use crate::command::{Command, Context};
use crate::crud::{bad_value, bool_field, string_field};
use crate::error::{CommandError, ErrorCode};
use crate::filter::Filter;
use crate::namespace::{self, Namespace};

/// `listDatabases`. Replies with every database that has a collection.
///
/// `filter` is matched against `{name, sizeOnDisk, empty}`; `nameOnly` leaves
/// out the sizes. Sizes aren't tracked: `sizeOnDisk` and `totalSize` are 0.
/// `authorizedDatabases` is accepted and ignored, since there is no
/// authentication.
pub async fn list_databases(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let name_only = bool_field(body, "nameOnly", false)?;
    let filter = filter_field(body)?;

    let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
    let names = namespace::list_databases(&*tx).await;
    tx.discard();

    let mut databases = vec![];
    for name in names? {
        let entry = doc! { "name": name, "sizeOnDisk": 0_i64, "empty": false };
        if filter.matches(&entry) {
            databases.push(Bson::Document(if name_only {
                doc! { "name": entry.get_str("name").expect("set above") }
            } else {
                entry
            }));
        }
    }
    Ok(doc! { "databases": databases, "totalSize": 0_i64, "ok": 1 })
}

/// `listCollections` for the command's database. The whole list is the first
/// batch and no cursor is left open, whatever `cursor.batchSize` says.
///
/// `filter` is matched against each collection's full entry; `nameOnly`
/// leaves out everything but `name` and `type`. Every collection is of type
/// `collection` with no options and just the `_id` index.
pub async fn list_collections(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let db = Namespace::new(cmd.db, "x")?.db;
    let name_only = bool_field(body, "nameOnly", false)?;
    let filter = filter_field(body)?;
    if !matches!(body.get("cursor"), None | Some(Bson::Document(_))) {
        return Err(bad_value("'cursor' must be a document"));
    }

    let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
    let names = namespace::list_collections(&*tx, &db).await;
    tx.discard();

    let mut batch = vec![];
    for name in names? {
        let entry = doc! {
            "name": name,
            "type": "collection",
            "options": {},
            "info": { "readOnly": false },
            "idIndex": { "v": 2, "key": { "_id": 1 }, "name": "_id_" },
        };
        if filter.matches(&entry) {
            batch.push(Bson::Document(if name_only {
                doc! {
                    "name": entry.get_str("name").expect("set above"),
                    "type": "collection",
                }
            } else {
                entry
            }));
        }
    }
    Ok(doc! {
        "cursor": { "id": 0_i64, "ns": format!("{db}.$cmd.listCollections"), "firstBatch": batch },
        "ok": 1,
    })
}

/// `drop`: removes a collection and its documents. `NamespaceNotFound` if
/// there is no such collection.
pub async fn drop_collection(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let ns = Namespace::new(cmd.db, string_field(cmd.body, "drop")?)?;
    let collection = ctx.collection(&ns);
    let _gate = ctx.gates.write(collection.keyspace()).await;
    let mut attempt = 0;
    loop {
        let tx = ctx.store.begin(true, TxIsolation::Snapshot).await?;
        let dropped = async {
            if !collection.exists(&*tx).await? {
                return Err(CommandError::new(
                    ErrorCode::NamespaceNotFound,
                    "ns not found",
                ));
            }
            let indexes = collection.indexes(&*tx).await?.len();
            collection.drop_all(&*tx).await?;
            Ok::<_, CommandError>(indexes)
        }
        .await;
        let indexes = match dropped {
            Ok(indexes) => indexes,
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(_) => {
                ctx.cursors.kill_where(|c| *c == ns);
                // Plus the `_id` index.
                let was = (indexes + 1) as i32;
                return Ok(doc! { "nIndexesWas": was, "ns": ns.full_name(), "ok": 1 });
            }
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(ns = %ns.full_name(), attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// `dropDatabase`: removes every collection in the command's database. A
/// database that doesn't exist is not an error.
pub async fn drop_database(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let db = Namespace::new(cmd.db, "x")?.db;
    // The gates of the collections there are now, taken in name order (as
    // no other command takes more than one). A collection created after this
    // has no index yet, as making one needs its gate.
    let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
    let names = namespace::list_collections(&*tx, &db).await;
    tx.discard();
    let names = names?;
    let mut gates = vec![];
    for name in &names {
        gates.push(
            ctx.gates
                .write(&Namespace::new(&db, name)?.keyspace())
                .await,
        );
    }
    let mut attempt = 0;
    loop {
        let tx = ctx.store.begin(true, TxIsolation::Snapshot).await?;
        let dropped = drop_all_collections(&*tx, &db, &names).await;
        let existed = match dropped {
            Ok(existed) => existed,
            Err(e) => {
                tx.discard();
                return Err(e);
            }
        };
        match tx.commit().await {
            Ok(_) => {
                ctx.cursors.kill_where(|c| c.db == db);
                let mut reply = Document::new();
                if existed {
                    reply.insert("dropped", db);
                }
                reply.insert("ok", 1);
                return Ok(reply);
            }
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(db, attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Deletes the collections `names` of `db` in `tx`. Returns whether any of
/// them was there to delete.
async fn drop_all_collections(
    tx: &dyn Tx,
    db: &str,
    names: &[String],
) -> Result<bool, CommandError> {
    let mut existed = false;
    for name in names {
        // Dropping inserts nothing, so takes no insertion numbers.
        existed |= Collection::open(
            Namespace::new(db, name)?.keyspace(),
            std::sync::Arc::new(document::NoInsertionNumbers),
        )
        .drop_all(tx)
        .await?;
    }
    Ok(existed)
}

fn filter_field(body: &Document) -> Result<Filter, CommandError> {
    match body.get("filter") {
        None | Some(Bson::Null) => Ok(Filter::all()),
        Some(Bson::Document(d)) => Ok(Filter::parse(d)?),
        Some(_) => Err(bad_value("'filter' must be a document")),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::command::{self, Connection};

    async fn ctx() -> Context {
        Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0)
    }

    async fn run(ctx: &Context, db: &str, body: Document) -> Document {
        let mut conn = Connection::new(1);
        let cmd = Command {
            db,
            body: &body,
            sequences: &[],
        };
        command::run(ctx, &mut conn, cmd).await
    }

    async fn insert(ctx: &Context, db: &str, coll: &str, id: i32) {
        let reply = run(
            ctx,
            db,
            doc! { "insert": coll, "documents": [{ "_id": id }] },
        )
        .await;
        assert_eq!(reply.get_i32("n").ok(), Some(1), "{reply}");
    }

    fn names(reply: &Document, field: &str) -> Vec<String> {
        let list = match field {
            "databases" => reply.get_array("databases").unwrap(),
            _ => reply
                .get_document("cursor")
                .unwrap()
                .get_array("firstBatch")
                .unwrap(),
        };
        list.iter()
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
    async fn lists_databases_and_collections() {
        let ctx = ctx().await;
        let reply = run(&ctx, "admin", doc! { "listDatabases": 1 }).await;
        assert_eq!(names(&reply, "databases"), Vec::<String>::new());
        assert_eq!(reply.get_i64("totalSize").ok(), Some(0));

        insert(&ctx, "b", "x", 1).await;
        insert(&ctx, "a", "y", 1).await;
        insert(&ctx, "a", "x", 1).await;

        let reply = run(&ctx, "admin", doc! { "listDatabases": 1 }).await;
        assert_eq!(names(&reply, "databases"), ["a", "b"]);
        let first = reply.get_array("databases").unwrap()[0]
            .as_document()
            .unwrap();
        assert_eq!(first.get_i64("sizeOnDisk").ok(), Some(0));
        assert_eq!(first.get_bool("empty").ok(), Some(false));

        let reply = run(&ctx, "admin", doc! { "listDatabases": 1, "nameOnly": true }).await;
        assert_eq!(
            reply.get_array("databases").unwrap()[0],
            Bson::Document(doc! { "name": "a" })
        );
        let reply = run(
            &ctx,
            "admin",
            doc! { "listDatabases": 1, "filter": { "name": "b" } },
        )
        .await;
        assert_eq!(names(&reply, "databases"), ["b"]);

        let reply = run(&ctx, "a", doc! { "listCollections": 1, "cursor": {} }).await;
        let cursor = reply.get_document("cursor").unwrap();
        assert_eq!(cursor.get_i64("id").ok(), Some(0));
        assert_eq!(cursor.get_str("ns").ok(), Some("a.$cmd.listCollections"));
        assert_eq!(names(&reply, "cursor"), ["x", "y"]);
        let entry = cursor.get_array("firstBatch").unwrap()[0]
            .as_document()
            .unwrap();
        assert_eq!(entry.get_str("type").ok(), Some("collection"));
        assert_eq!(
            entry.get_document("idIndex").unwrap().get_str("name").ok(),
            Some("_id_")
        );

        let reply = run(&ctx, "a", doc! { "listCollections": 1, "nameOnly": true }).await;
        assert_eq!(
            reply
                .get_document("cursor")
                .unwrap()
                .get_array("firstBatch")
                .unwrap()[1],
            Bson::Document(doc! { "name": "y", "type": "collection" })
        );
        let reply = run(
            &ctx,
            "a",
            doc! { "listCollections": 1, "filter": { "name": "y" } },
        )
        .await;
        assert_eq!(names(&reply, "cursor"), ["y"]);

        let reply = run(&ctx, "nope", doc! { "listCollections": 1 }).await;
        assert!(names(&reply, "cursor").is_empty());
        assert_eq!(reply.get_i32("ok").ok(), Some(1));
    }

    #[tokio::test]
    async fn an_emptied_collection_still_exists() {
        let ctx = ctx().await;
        insert(&ctx, "d", "c", 1).await;
        let reply = run(
            &ctx,
            "d",
            doc! { "delete": "c", "deletes": [{ "q": {}, "limit": 0 }] },
        )
        .await;
        assert_eq!(reply.get_i32("n").ok(), Some(1));
        let reply = run(&ctx, "d", doc! { "listCollections": 1 }).await;
        assert_eq!(names(&reply, "cursor"), ["c"]);
    }

    #[tokio::test]
    async fn drops_a_collection() {
        let ctx = ctx().await;
        insert(&ctx, "d", "c", 1).await;
        insert(&ctx, "d", "keep", 1).await;
        insert(&ctx, "e", "c", 1).await;

        let reply = run(&ctx, "d", doc! { "drop": "c" }).await;
        assert_eq!(reply, doc! { "nIndexesWas": 1, "ns": "d.c", "ok": 1 });
        let reply = run(&ctx, "d", doc! { "listCollections": 1 }).await;
        assert_eq!(names(&reply, "cursor"), ["keep"]);
        let reply = run(&ctx, "d", doc! { "find": "c" }).await;
        assert!(reply
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap()
            .is_empty());
        // Other databases' collections of the same name are untouched.
        let reply = run(&ctx, "e", doc! { "find": "c" }).await;
        assert_eq!(
            reply
                .get_document("cursor")
                .unwrap()
                .get_array("firstBatch")
                .unwrap()
                .len(),
            1
        );

        let reply = run(&ctx, "d", doc! { "drop": "c" }).await;
        assert_eq!(reply.get_i32("code").ok(), Some(26));
        assert_eq!(reply.get_str("codeName").ok(), Some("NamespaceNotFound"));

        // Re-creating starts from nothing.
        insert(&ctx, "d", "c", 1).await;
        // Dropping the last collection drops the database.
        run(&ctx, "d", doc! { "drop": "c" }).await;
        run(&ctx, "d", doc! { "drop": "keep" }).await;
        let reply = run(&ctx, "admin", doc! { "listDatabases": 1 }).await;
        assert_eq!(names(&reply, "databases"), ["e"]);
    }

    #[tokio::test]
    async fn drops_a_database() {
        let ctx = ctx().await;
        insert(&ctx, "d", "a", 1).await;
        insert(&ctx, "d", "b", 1).await;
        insert(&ctx, "dd", "a", 1).await;
        insert(&ctx, "e", "a", 1).await;

        let reply = run(&ctx, "d", doc! { "dropDatabase": 1 }).await;
        assert_eq!(reply, doc! { "dropped": "d", "ok": 1 });
        let reply = run(&ctx, "admin", doc! { "listDatabases": 1 }).await;
        assert_eq!(names(&reply, "databases"), ["dd", "e"]);
        let reply = run(&ctx, "dd", doc! { "find": "a" }).await;
        assert_eq!(
            reply
                .get_document("cursor")
                .unwrap()
                .get_array("firstBatch")
                .unwrap()
                .len(),
            1
        );

        // Not an error when it's already gone.
        let reply = run(&ctx, "d", doc! { "dropDatabase": 1 }).await;
        assert_eq!(reply, doc! { "ok": 1 });
    }

    #[tokio::test]
    async fn dropping_closes_cursors_on_it() {
        let ctx = ctx().await;
        for id in 0..3 {
            insert(&ctx, "d", "c", id).await;
        }
        let reply = run(&ctx, "d", doc! { "find": "c", "batchSize": 1 }).await;
        let id = reply.get_document("cursor").unwrap().get_i64("id").unwrap();
        assert_ne!(id, 0);
        run(&ctx, "d", doc! { "drop": "c" }).await;
        let reply = run(&ctx, "d", doc! { "getMore": id, "collection": "c" }).await;
        assert_eq!(reply.get_str("codeName").ok(), Some("CursorNotFound"));
    }
}
