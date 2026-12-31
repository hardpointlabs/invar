//! `listDatabases`, `listCollections`, `create`, `drop`, `dropDatabase` and
//! `buildInfo` (`mongo/papertrail/research/05-core-command-specifications.md`;
//! `create` and `buildInfo` per the create/buildInfo RFC).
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
use crate::crud::{bad_value, bool_field, is_set, string_field, type_mismatch};
use crate::error::{CommandError, ErrorCode};
use crate::filter::Filter;
use crate::namespace::{self, Namespace};
use crate::wire::MAX_BSON_OBJECT_SIZE;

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

/// `create`: makes an empty collection, the same as one an insert makes.
/// A collection that exists already is left as it is, and the reply is
/// `ok` all the same: docdb collections have no options that could differ.
///
/// Options that would make the collection behave differently from any other
/// docdb collection are rejected (see [`check_create_options`]); the rest,
/// and unknown fields, are accepted and change nothing. The name is
/// validated as every command validates it.
///
/// Holds the collection's read gate, as the write commands do, and reruns
/// if its transaction loses a write conflict.
pub async fn create(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let body = cmd.body;
    let name = match body.get("create") {
        Some(Bson::String(name)) => name,
        _ => return Err(type_mismatch("'create' must be a collection name")),
    };
    let ns = Namespace::new(cmd.db, name)?;
    check_create_options(body)?;

    let collection = ctx.collection(&ns);
    let _gate = ctx.gates.read(collection.keyspace()).await;
    let mut attempt = 0;
    loop {
        let tx = ctx.store.begin(true, TxIsolation::Snapshot).await?;
        match collection.create(&*tx).await {
            Ok(true) => {}
            Ok(false) => {
                tx.discard();
                return Ok(doc! { "ok": 1 });
            }
            Err(e) => {
                tx.discard();
                return Err(e.into());
            }
        }
        match tx.commit().await {
            Ok(_) => return Ok(doc! { "ok": 1 }),
            Err(kv::kv::Error::Conflict) if attempt < ctx.conflict_retry_count => {
                attempt += 1;
                tracing::debug!(ns = %ns.full_name(), attempt, "write conflict, rerunning");
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// `create` options for a kind of collection docdb doesn't have: rejected
/// whenever set.
const UNSUPPORTED_CREATE_OPTIONS: &[&str] = &[
    "viewOn",
    "pipeline",
    "timeseries",
    "collation",
    "clusteredIndex",
    "encryptedFields",
    "changeStreamPreAndPostImages",
];

/// Fails on a `create` option that would make the collection behave
/// differently from any other docdb collection: `capped: true`, a non-empty
/// `validator`, `autoIndexId: false`, an `idIndex` on anything but `_id`, or
/// any of [`UNSUPPORTED_CREATE_OPTIONS`]. `capped`, `validator` and `idIndex`
/// must be of the right type.
///
/// Accepted, changing nothing: `capped: false`; `size` and `max` (which only
/// a capped collection would use); `validationLevel` and `validationAction`
/// (with no validator there is nothing for them to govern); and the like.
fn check_create_options(body: &Document) -> Result<(), CommandError> {
    let unsupported =
        |option: &str| bad_value(format!("create option '{option}' is not supported"));
    let capped = match body.get("capped") {
        None | Some(Bson::Null) => false,
        Some(Bson::Boolean(b)) => *b,
        Some(Bson::Int32(n)) => *n != 0,
        Some(Bson::Int64(n)) => *n != 0,
        Some(Bson::Double(n)) => *n != 0.0,
        // A number, but one docdb doesn't compare: whatever its value, not
        // one this can tell is false.
        Some(Bson::Decimal128(_)) => true,
        Some(_) => return Err(type_mismatch("'capped' must be a boolean or a number")),
    };
    if capped {
        return Err(unsupported("capped"));
    }
    match body.get("validator") {
        None | Some(Bson::Null) => {}
        Some(Bson::Document(v)) if v.is_empty() => {}
        Some(Bson::Document(_)) => return Err(unsupported("validator")),
        Some(_) => return Err(type_mismatch("'validator' must be a document")),
    }
    if matches!(
        body.get("autoIndexId"),
        Some(Bson::Boolean(false)) | Some(Bson::Int32(0)) | Some(Bson::Int64(0))
    ) || matches!(body.get("autoIndexId"), Some(Bson::Double(n)) if *n == 0.0)
    {
        return Err(unsupported("autoIndexId"));
    }
    match body.get("idIndex") {
        None | Some(Bson::Null) => {}
        Some(Bson::Document(spec)) if spec.is_empty() || is_id_key(spec.get("key")) => {}
        Some(Bson::Document(_)) => return Err(unsupported("idIndex")),
        Some(_) => return Err(type_mismatch("'idIndex' must be a document")),
    }
    for option in UNSUPPORTED_CREATE_OPTIONS {
        if is_set(body.get(*option)) {
            return Err(unsupported(option));
        }
    }
    Ok(())
}

/// Whether an index key is the `_id` index's: `{_id: 1}`, the 1 of any
/// numeric type.
fn is_id_key(key: Option<&Bson>) -> bool {
    let Some(Bson::Document(key)) = key else {
        return false;
    };
    let mut fields = key.iter();
    match (fields.next(), fields.next()) {
        (Some((name, value)), None) if name == "_id" => {
            matches!(value, Bson::Int32(1) | Bson::Int64(1))
                || matches!(value, Bson::Double(n) if *n == 1.0)
        }
        _ => false,
    }
}

/// The version `buildInfo` reports: DocumentDB 1.2.0's (create/buildInfo RFC,
/// "buildInfo"). `hello`'s wire versions are what drivers negotiate with.
const BUILD_INFO_VERSION: (&str, [i32; 4]) = ("7.0.0", [7, 0, 0, 0]);

/// `buildInfo` (or `buildinfo`), on any database, whatever its value.
pub fn build_info() -> Document {
    let (version, array) = BUILD_INFO_VERSION;
    doc! {
        "version": version,
        "versionArray": array.to_vec(),
        "bits": 64,
        "maxBsonObjectSize": MAX_BSON_OBJECT_SIZE as i32,
        "ok": 1,
    }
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
            transaction: None,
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

    #[test]
    fn create_options() {
        let check = |options: Document| {
            let mut body = doc! { "create": "c" };
            body.extend(options);
            check_create_options(&body).map_err(|e| e.code.name().to_string())
        };
        // Accepted: nothing set, options that change nothing, unknown fields.
        for ok in [
            doc! {},
            doc! { "capped": false, "size": 4096, "max": 10 },
            doc! { "capped": 0, "autoIndexId": true },
            doc! { "capped": null, "validator": null, "viewOn": null },
            doc! { "validator": {}, "validationLevel": "strict", "validationAction": "error" },
            doc! { "storageEngine": {}, "indexOptionDefaults": {}, "expireAfterSeconds": 60 },
            doc! { "collation": {}, "timeseries": {}, "flags": 1 },
            doc! { "idIndex": { "key": { "_id": 1 }, "name": "_id_" } },
            doc! { "idIndex": { "key": { "_id": 1.0 } } },
            doc! { "writeConcern": { "w": 1 }, "comment": "x", "maxTimeMS": 5, "bogus": 1 },
        ] {
            assert_eq!(check(ok.clone()), Ok(()), "{ok}");
        }
        // Rejected: what would make the collection behave differently.
        for bad in [
            doc! { "capped": true, "size": 4096 },
            doc! { "capped": 1 },
            doc! { "capped": 0.5 },
            doc! { "validator": { "x": { "$type": "int" } } },
            doc! { "viewOn": "b", "pipeline": [] },
            doc! { "viewOn": "b" },
            doc! { "pipeline": [] },
            doc! { "timeseries": { "timeField": "t" } },
            doc! { "collation": { "locale": "simple" } },
            doc! { "clusteredIndex": { "key": { "_id": 1 }, "unique": true } },
            doc! { "encryptedFields": { "fields": [] } },
            doc! { "changeStreamPreAndPostImages": { "enabled": true } },
            doc! { "autoIndexId": false },
            doc! { "idIndex": { "key": { "a": 1 } } },
            doc! { "idIndex": { "key": { "_id": -1 } } },
            doc! { "idIndex": { "name": "_id_" } },
        ] {
            assert_eq!(check(bad.clone()), Err("BadValue".into()), "{bad}");
        }
        for wrong in [
            doc! { "capped": "yes" },
            doc! { "validator": 1 },
            doc! { "idIndex": 1 },
        ] {
            assert_eq!(check(wrong.clone()), Err("TypeMismatch".into()), "{wrong}");
        }
    }

    #[tokio::test]
    async fn create_makes_an_empty_collection_and_leaves_one_alone() {
        let ctx = ctx().await;
        assert_eq!(
            run(&ctx, "d", doc! { "create": "a" }).await,
            doc! { "ok": 1 }
        );
        let listed = run(&ctx, "d", doc! { "listCollections": 1 }).await;
        assert_eq!(names(&listed, "cursor"), ["a"]);
        let listed = run(&ctx, "admin", doc! { "listDatabases": 1 }).await;
        assert_eq!(names(&listed, "databases"), ["d"]);

        // Again, and over a collection an insert made: ok, and nothing lost.
        insert(&ctx, "d", "b", 1).await;
        for name in ["a", "b"] {
            assert_eq!(
                run(&ctx, "d", doc! { "create": name }).await,
                doc! { "ok": 1 }
            );
        }
        let found = run(&ctx, "d", doc! { "find": "b" }).await;
        assert_eq!(
            found
                .get_document("cursor")
                .unwrap()
                .get_array("firstBatch")
                .unwrap()
                .len(),
            1
        );

        // A rejected option creates nothing, even where nothing exists.
        let reply = run(&ctx, "d", doc! { "create": "c", "capped": true }).await;
        assert_eq!(reply.get_str("codeName").ok(), Some("BadValue"), "{reply}");
        let listed = run(&ctx, "d", doc! { "listCollections": 1 }).await;
        assert_eq!(names(&listed, "cursor"), ["a", "b"]);

        for bad in [doc! { "create": 1 }, doc! { "create": null }] {
            let reply = run(&ctx, "d", bad).await;
            assert_eq!(
                reply.get_str("codeName").ok(),
                Some("TypeMismatch"),
                "{reply}"
            );
        }
        let reply = run(&ctx, "d", doc! { "create": "" }).await;
        assert_eq!(reply.get_str("codeName").ok(), Some("BadValue"), "{reply}");
    }

    #[tokio::test]
    async fn build_info_in_either_spelling() {
        let ctx = ctx().await;
        let expected = doc! {
            "version": "7.0.0",
            "versionArray": [7, 0, 0, 0],
            "bits": 64,
            "maxBsonObjectSize": 16 * 1024 * 1024,
            "ok": 1,
        };
        for (db, body) in [
            ("admin", doc! { "buildInfo": 1 }),
            ("admin", doc! { "buildinfo": 1 }),
            ("d", doc! { "buildInfo": "x", "bogus": 1 }),
        ] {
            assert_eq!(run(&ctx, db, body).await, expected);
        }
    }
}
