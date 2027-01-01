//! Command dispatch. A command is a document whose first key names it; the
//! reply is a document with `ok: 1` on success, or the error document from
//! [`CommandError::to_document`].
//!
//! Supported so far: the handshake (`hello`, and its legacy names `isMaster`
//! and `ismaster`), `ping`, and `find`, `distinct`, `getMore`, `killCursors`,
//! `insert`, `update`, `delete` and `findAndModify` (see [`crate::crud`]),
//! `aggregate` (see [`crate::aggregate`]), `explain` of a `find` (see
//! [`crate::explain`]), `listDatabases`, `listCollections`, `create`,
//! `drop`, `dropDatabase` and `buildInfo` (see [`crate::admin`]), and
//! `createIndexes`, `listIndexes` and `dropIndexes` (see
//! [`crate::indexes`]), and `commitTransaction`, `abortTransaction` and
//! `endSessions` (see [`crate::transaction`]). Anything else is `CommandNotFound`.

use std::sync::Arc;

use bson::{doc, Bson, Document};
use document::{CatalogGates, Collection, InsertionNumbers, StoreInsertionNumbers};
use kv::kv::KeyValueStore;

use crate::admin;
use crate::aggregate;
use crate::crud;
use crate::cursor::CursorRegistry;
use crate::error::{CommandError, ErrorCode};
use crate::explain;
use crate::indexes;
use crate::transaction::{self, Transaction, TransactionFields, Transactions};
use crate::wire::{DocumentSequence, MAX_BSON_OBJECT_SIZE, MAX_MESSAGE_SIZE, ZSTD};
use crate::write_concern::{GroupSync, WriteConcern};

/// The oldest wire version we advertise. Drivers refuse servers whose
/// `maxWireVersion` is below their own minimum (8 for current drivers), and
/// servers whose `minWireVersion` is above their own maximum.
pub const MIN_WIRE_VERSION: i32 = 8;
/// The newest wire version we advertise.
pub const MAX_WIRE_VERSION: i32 = 25;
/// Advertised as `maxWriteBatchSize`.
pub const MAX_WRITE_BATCH_SIZE: i32 = 100_000;

/// State shared by every connection of a listener.
pub struct Context {
    pub store: Arc<dyn KeyValueStore>,
    pub cursors: CursorRegistry,
    /// How many times a write command reruns after losing a write conflict.
    pub conflict_retry_count: usize,
    /// Keeps index builds and collection drops apart from document writes
    /// (see [`document::gate`]): every document write holds its
    /// collection's read side.
    pub gates: CatalogGates,
    /// The store's insertion number counter, which every collection's
    /// inserts number from (see [`document::insertion`]). One per store.
    pub insertion: Arc<dyn InsertionNumbers>,
    pub transactions: Transactions,
    /// Makes writes durable for the clients that ask for it.
    pub syncs: GroupSync,
}

impl Context {
    pub fn new(store: Arc<dyn KeyValueStore>, conflict_retry_count: usize) -> Self {
        let insertion = Arc::new(StoreInsertionNumbers::new(
            store.clone(),
            crate::namespace::INSERTION_COUNTER_KEY.to_vec(),
        ));
        Self {
            store,
            cursors: CursorRegistry::default(),
            conflict_retry_count,
            gates: CatalogGates::new(),
            insertion,
            transactions: Transactions::default(),
            syncs: GroupSync::default(),
        }
    }

    /// The collection `ns`, numbering its inserts from the store's counter.
    pub fn collection(&self, ns: &crate::namespace::Namespace) -> Collection {
        Collection::open(ns.keyspace(), self.insertion.clone())
    }
}

/// Per-connection state commands can see.
#[derive(Debug)]
pub struct Connection {
    /// Reported to the client as `connectionId`.
    pub id: i32,
    handshake_seen: bool,
}

impl Connection {
    pub fn new(id: i32) -> Self {
        Self {
            id,
            handshake_seen: false,
        }
    }
}

/// One command to run.
#[derive(Clone, Copy)]
pub struct Command<'a> {
    /// The database the command runs against: `$db` for `OP_MSG`, or the
    /// namespace's database for `OP_QUERY`.
    pub db: &'a str,
    pub body: &'a Document,
    /// `OP_MSG` document sequences, by identifier.
    pub sequences: &'a [DocumentSequence],
    /// The client's transaction, if the command runs in one. Set by
    /// [`crate::transaction::run`].
    pub transaction: Option<&'a Transaction>,
}

/// Runs a command and returns the reply document, which carries any error.
pub async fn run(ctx: &Context, conn: &mut Connection, cmd: Command<'_>) -> Document {
    match execute(ctx, conn, cmd).await {
        Ok(reply) => reply,
        Err(e) => {
            tracing::debug!(connection_id = conn.id, error = %e, "command failed");
            e.to_document()
        }
    }
}

async fn execute(
    ctx: &Context,
    conn: &mut Connection,
    cmd: Command<'_>,
) -> Result<Document, CommandError> {
    let name = cmd.body.keys().next().map(String::as_str).unwrap_or("");
    if matches!(name, "hello" | "isMaster" | "ismaster") {
        return Ok(hello(conn, name, cmd.body));
    }
    let fields = TransactionFields::parse(cmd.body)?;
    transaction::check_read_concern(cmd.body, fields.is_some())?;
    let concern = WriteConcern::parse(name, cmd.body, fields.is_some())?;
    let mut reply = match fields {
        Some(fields) => transaction::run(ctx, fields, name, cmd).await,
        None => dispatch(ctx, name, cmd).await,
    }?;
    concern
        .fulfil(&*ctx.store, &ctx.syncs, name, &mut reply)
        .await;
    Ok(reply)
}

/// Runs a command that isn't about the connection.
pub(crate) async fn dispatch(
    ctx: &Context,
    name: &str,
    cmd: Command<'_>,
) -> Result<Document, CommandError> {
    match name {
        "ping" => Ok(doc! { "ok": 1 }),
        // The Node driver's helpers send the lower-case spelling.
        "buildInfo" | "buildinfo" => Ok(admin::build_info()),
        "aggregate" => aggregate::aggregate(ctx, cmd).await,
        "distinct" => crud::distinct(ctx, cmd).await,
        "find" => crud::find(ctx, cmd).await,
        "getMore" => crud::get_more(ctx, cmd).await,
        "killCursors" => crud::kill_cursors(ctx, cmd).await,
        "insert" => crud::insert(ctx, cmd).await,
        "update" => crud::update(ctx, cmd).await,
        "delete" => crud::delete(ctx, cmd).await,
        "findAndModify" => crud::find_and_modify(ctx, cmd).await,
        "explain" => explain::explain(ctx, cmd).await,
        "listDatabases" => admin::list_databases(ctx, cmd).await,
        "listCollections" => admin::list_collections(ctx, cmd).await,
        "create" => admin::create(ctx, cmd).await,
        "drop" => admin::drop_collection(ctx, cmd).await,
        "dropDatabase" => admin::drop_database(ctx, cmd).await,
        "createIndexes" => indexes::create_indexes(ctx, cmd).await,
        "listIndexes" => indexes::list_indexes(ctx, cmd).await,
        "dropIndexes" => indexes::drop_indexes(ctx, cmd).await,
        "endSessions" => transaction::end_sessions(ctx, cmd.body).await,
        "commitTransaction" | "abortTransaction" => Err(CommandError::new(
            ErrorCode::BadValue,
            format!("{name} needs 'lsid', 'txnNumber' and 'autocommit: false'"),
        )),
        _ => Err(CommandError::new(
            ErrorCode::CommandNotFound,
            format!("no such command: '{name}'"),
        )),
    }
}

/// The handshake reply (`mongo/papertrail/research/04-connection-handshake.md`).
/// Describes a standalone, writable server. Offers zstd compression if the
/// client listed it. Advertises sessions, which transactions need. Drivers
/// don't send retryable writes to a standalone. Authentication and streaming
/// monitoring (`topologyVersion`) are not advertised, so drivers don't use
/// them.
fn hello(conn: &mut Connection, name: &str, body: &Document) -> Document {
    if !conn.handshake_seen {
        conn.handshake_seen = true;
        if let Ok(client) = body.get_document("client") {
            tracing::debug!(connection_id = conn.id, %client, "client handshake");
        }
    }
    let mut reply = Document::new();
    if name == "hello" {
        reply.insert("isWritablePrimary", true);
    } else {
        reply.insert("ismaster", true);
    }
    if matches!(body.get_bool("helloOk"), Ok(true)) {
        // The driver may use `hello` instead of `isMaster` from now on.
        reply.insert("helloOk", true);
    }
    reply.insert("maxBsonObjectSize", MAX_BSON_OBJECT_SIZE as i32);
    reply.insert("maxMessageSizeBytes", MAX_MESSAGE_SIZE as i32);
    reply.insert("maxWriteBatchSize", MAX_WRITE_BATCH_SIZE);
    reply.insert("localTime", bson::DateTime::now());
    reply.insert(
        "logicalSessionTimeoutMinutes",
        transaction::SESSION_TIMEOUT_MINUTES,
    );
    reply.insert("connectionId", conn.id);
    reply.insert("minWireVersion", MIN_WIRE_VERSION);
    reply.insert("maxWireVersion", MAX_WIRE_VERSION);
    reply.insert("readOnly", false);
    let offered = match body.get("compression") {
        Some(Bson::Array(names)) => names.iter().any(|n| n.as_str() == Some(ZSTD)),
        _ => false,
    };
    if offered {
        reply.insert("compression", [ZSTD]);
    }
    reply.insert("ok", 1);
    reply
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::Bson;

    async fn run_body(body: Document) -> Document {
        let ctx = Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0);
        let mut conn = Connection::new(42);
        run(
            &ctx,
            &mut conn,
            Command {
                db: "admin",
                body: &body,
                sequences: &[],
                transaction: None,
            },
        )
        .await
    }

    #[tokio::test]
    async fn hello_describes_a_writable_standalone() {
        let reply = run_body(doc! { "hello": 1, "$db": "admin" }).await;
        assert_eq!(reply.get_bool("isWritablePrimary").ok(), Some(true));
        assert!(reply.get("ismaster").is_none());
        assert!(reply.get("helloOk").is_none());
        assert_eq!(
            reply.get("maxBsonObjectSize"),
            Some(&Bson::Int32(16_777_216))
        );
        assert_eq!(
            reply.get("maxMessageSizeBytes"),
            Some(&Bson::Int32(48_000_000))
        );
        assert_eq!(reply.get("maxWriteBatchSize"), Some(&Bson::Int32(100_000)));
        assert_eq!(reply.get("minWireVersion"), Some(&Bson::Int32(8)));
        assert_eq!(reply.get("maxWireVersion"), Some(&Bson::Int32(25)));
        assert_eq!(
            reply.get("logicalSessionTimeoutMinutes"),
            Some(&Bson::Int32(30))
        );
        assert_eq!(reply.get("connectionId"), Some(&Bson::Int32(42)));
        assert!(matches!(reply.get("localTime"), Some(Bson::DateTime(_))));
        assert_eq!(reply.get("ok"), Some(&Bson::Int32(1)));
        // Not advertised until they're implemented.
        for absent in ["compression", "topologyVersion", "setName", "msg"] {
            assert!(reply.get(absent).is_none(), "{absent} advertised");
        }
    }

    #[tokio::test]
    async fn legacy_handshake_names() {
        for name in ["isMaster", "ismaster"] {
            let reply =
                run_body(doc! { name: 1, "helloOk": true, "compression": [], "client": {} }).await;
            assert_eq!(reply.get_bool("ismaster").ok(), Some(true), "{name}");
            assert_eq!(reply.get_bool("helloOk").ok(), Some(true), "{name}");
            assert!(reply.get("isWritablePrimary").is_none());
        }
    }

    #[tokio::test]
    async fn offers_zstd_only_when_the_client_does() {
        let reply = run_body(doc! { "hello": 1, "compression": ["snappy", "zstd"] }).await;
        assert_eq!(
            reply.get("compression"),
            Some(&Bson::Array(vec![Bson::String("zstd".into())]))
        );
        for offered in [bson::bson!(["snappy", "zlib"]), bson::bson!([])] {
            let reply = run_body(doc! { "hello": 1, "compression": offered }).await;
            assert!(reply.get("compression").is_none());
        }
    }

    #[tokio::test]
    async fn ping() {
        assert_eq!(
            run_body(doc! { "ping": 1, "$db": "x" }).await,
            doc! { "ok": 1 }
        );
    }

    #[tokio::test]
    async fn unknown_and_empty_commands() {
        assert_eq!(
            run_body(doc! { "frobnicate": 1 }).await,
            doc! {
                "ok": 0,
                "errmsg": "no such command: 'frobnicate'",
                "code": 59,
                "codeName": "CommandNotFound",
            }
        );
        // Names are case-sensitive, apart from the legacy handshake aliases.
        assert_eq!(
            run_body(doc! { "PING": 1 }).await.get_i32("code").ok(),
            Some(59)
        );
        assert_eq!(
            run_body(doc! {}).await.get_str("errmsg").ok(),
            Some("no such command: ''")
        );
    }
}
