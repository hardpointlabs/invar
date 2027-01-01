//! Tokio TCP listener speaking the MongoDB wire protocol.
//!
//! Each connection reads one message at a time, runs the command it carries
//! and writes the reply before reading the next, so replies go out in
//! request order. A protocol error closes the connection: after one, the
//! byte stream can't be trusted to be in sync.
//!
//! ## Shutdown
//!
//! Cancelling [`DocDbListener::shutdown_token`] stops accepting connections.
//! Each open connection finishes the command it is running, if any, sends
//! its reply and closes; idle connections close straight away. The listener
//! waits a bounded time for connections to finish, then returns. Clients'
//! open transactions are aborted.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use kv::kv::KeyValueStore;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

use crate::command::{self, Command, Connection, Context};
use crate::error::{CommandError, ErrorCode};
use crate::transaction::{self, Transactions};
use crate::wire::{Body, Message, Reply, ReplyKind, WireCodec, WireError};

/// How long shutdown waits for connections to finish their current command.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// How often transactions past their lifetime are looked for.
const EXPIRE_INTERVAL: Duration = Duration::from_secs(1);

static NEXT_REQUEST_ID: AtomicI32 = AtomicI32::new(1);
static NEXT_CONNECTION_ID: AtomicI32 = AtomicI32::new(1);

/// The `requestID` of a message this server sends.
fn next_request_id() -> i32 {
    NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed)
}

/// Accepts MongoDB wire protocol connections on a TCP address.
pub struct DocDbListener {
    addr: SocketAddr,
    store: Arc<dyn KeyValueStore>,
    conflict_retry_count: usize,
    transaction_lifetime: Duration,
    shutdown: CancellationToken,
}

impl DocDbListener {
    /// How many times a write command reruns after losing a write conflict,
    /// unless set with [`DocDbListener::with_conflict_retry_count`]. The same
    /// as the Redis listener's default.
    pub const DEFAULT_CONFLICT_RETRY_COUNT: usize = 16;

    /// A listener on `addr` serving `store`, which may be any backend.
    pub fn new(addr: SocketAddr, store: Arc<dyn KeyValueStore>) -> Self {
        Self {
            addr,
            store,
            conflict_retry_count: Self::DEFAULT_CONFLICT_RETRY_COUNT,
            transaction_lifetime: transaction::DEFAULT_LIFETIME,
            shutdown: CancellationToken::new(),
        }
    }

    /// Sets how many times a write command reruns after losing a write
    /// conflict before the client gets an error.
    pub fn with_conflict_retry_count(mut self, count: usize) -> Self {
        self.conflict_retry_count = count;
        self
    }

    /// Sets how long a client's transaction may stay open before it is
    /// aborted, [`transaction::DEFAULT_LIFETIME`] unless set.
    pub fn with_transaction_lifetime(mut self, lifetime: Duration) -> Self {
        self.transaction_lifetime = lifetime;
        self
    }

    /// A token that stops the listener (see the module docs).
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Binds the configured address and serves until the shutdown token fires.
    pub async fn serve(self) -> std::io::Result<()> {
        let listener = TcpListener::bind(self.addr).await?;
        tracing::info!("docdb listener on {}", listener.local_addr()?);
        self.serve_on(listener).await
    }

    /// Serves on an already-bound listener until the shutdown token fires.
    pub async fn serve_on(self, listener: TcpListener) -> std::io::Result<()> {
        let mut ctx = Context::new(self.store.clone(), self.conflict_retry_count);
        ctx.transactions = Transactions::new(self.transaction_lifetime);
        let ctx = Arc::new(ctx);
        let mut conns = JoinSet::new();
        let mut expire = tokio::time::interval(EXPIRE_INTERVAL);
        expire.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => break,
                accepted = listener.accept() => match accepted {
                    Ok((sock, peer)) => {
                        let id = NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
                        let ctx = ctx.clone();
                        let shutdown = self.shutdown.clone();
                        conns.spawn(async move {
                            match handle_connection(sock, id, ctx, shutdown).await {
                                Ok(()) => {}
                                Err(WireError::Io(e)) => {
                                    tracing::debug!(%peer, connection_id = id, error = %e, "docdb connection error");
                                }
                                Err(e) => {
                                    tracing::warn!(%peer, connection_id = id, error = %e, "docdb protocol error, closing connection");
                                }
                            }
                        });
                    }
                    Err(e) => tracing::warn!(error = %e, "docdb accept failed"),
                },
                Some(_) = conns.join_next(), if !conns.is_empty() => {}
                _ = expire.tick() => ctx.transactions.expire(&ctx.cursors),
            }
        }
        drop(listener);
        let drain = async { while conns.join_next().await.is_some() {} };
        if tokio::time::timeout(DRAIN_TIMEOUT, drain).await.is_err() {
            tracing::warn!("docdb connections did not drain in time, dropping them");
        }
        tracing::info!("docdb listener stopped");
        Ok(())
    }
}

async fn handle_connection(
    sock: TcpStream,
    id: i32,
    ctx: Arc<Context>,
    shutdown: CancellationToken,
) -> Result<(), WireError> {
    let _ = sock.set_nodelay(true);
    let mut framed = Framed::new(sock, WireCodec);
    let mut conn = Connection::new(id);
    loop {
        // Reading is cancel-safe: a partly read message stays buffered in
        // `framed`, and is dropped with the connection.
        let msg = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            next = framed.next() => match next {
                None => return Ok(()),
                Some(msg) => msg?,
            },
        };
        tracing::trace!(
            connection_id = id,
            op_code = msg.header.op_code,
            request_id = msg.header.request_id,
            compressor = ?msg.compressor,
            "docdb message"
        );
        if let Some(reply) = respond(&ctx, &mut conn, msg).await? {
            framed.send(reply).await?;
        }
    }
}

/// Runs the command a message carries. Returns the reply to send, if the
/// client wants one, compressed the way the request was.
async fn respond(
    ctx: &Context,
    conn: &mut Connection,
    msg: Message,
) -> Result<Option<Reply>, WireError> {
    let response_to = msg.header.request_id;
    let reply = |kind, doc| Reply {
        kind,
        request_id: next_request_id(),
        response_to,
        doc,
        compressor: msg.compressor,
    };
    match msg.body {
        Body::Msg(op) => {
            let doc = match op.body.get_str("$db") {
                Ok(db) => {
                    let cmd = Command {
                        db,
                        body: &op.body,
                        sequences: &op.sequences,
                        transaction: None,
                    };
                    command::run(ctx, conn, cmd).await
                }
                Err(_) => CommandError::new(
                    ErrorCode::BadValue,
                    "OP_MSG command must have a string '$db' field",
                )
                .to_document(),
            };
            if op.more_to_come() {
                return Ok(None);
            }
            Ok(Some(reply(ReplyKind::Msg, doc)))
        }
        Body::Query(query) => {
            // OP_QUERY is only used to run commands, by addressing the
            // pseudo-collection `<db>.$cmd`. Queries against collections are
            // legacy reads that no current driver sends.
            let db = query
                .full_collection_name
                .strip_suffix(".$cmd")
                .filter(|db| !db.is_empty())
                .ok_or_else(|| {
                    WireError::Malformed(format!(
                        "OP_QUERY on '{}': only commands ('<db>.$cmd') are supported",
                        query.full_collection_name
                    ))
                })?;
            let cmd = Command {
                db,
                body: &query.query,
                sequences: &[],
                transaction: None,
            };
            let doc = command::run(ctx, conn, cmd).await;
            Ok(Some(reply(ReplyKind::Reply, doc)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{msg_flags, op_code, HEADER_LEN};
    use bson::{doc, Document};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::task::JoinHandle;

    async fn start() -> (
        SocketAddr,
        CancellationToken,
        JoinHandle<std::io::Result<()>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store = Arc::new(kv::slate::SlateDb::in_memory().await.unwrap());
        let docdb = DocDbListener::new(addr, store);
        let token = docdb.shutdown_token();
        (addr, token, tokio::spawn(docdb.serve_on(listener)))
    }

    fn doc_bytes(doc: &Document) -> Vec<u8> {
        let mut out = Vec::new();
        doc.to_writer(&mut out).unwrap();
        out
    }

    fn frame(request_id: i32, op: i32, body: &[u8]) -> Vec<u8> {
        let mut out = ((HEADER_LEN + body.len()) as i32).to_le_bytes().to_vec();
        out.extend_from_slice(&request_id.to_le_bytes());
        out.extend_from_slice(&0i32.to_le_bytes());
        out.extend_from_slice(&op.to_le_bytes());
        out.extend_from_slice(body);
        out
    }

    fn op_msg(request_id: i32, flags: u32, cmd: &Document) -> Vec<u8> {
        let mut body = flags.to_le_bytes().to_vec();
        body.push(0);
        body.extend(doc_bytes(cmd));
        frame(request_id, op_code::MSG, &body)
    }

    fn op_query(request_id: i32, ns: &str, cmd: &Document) -> Vec<u8> {
        let mut body = 0i32.to_le_bytes().to_vec();
        body.extend_from_slice(ns.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_le_bytes());
        body.extend_from_slice(&(-1i32).to_le_bytes());
        body.extend(doc_bytes(cmd));
        frame(request_id, op_code::QUERY, &body)
    }

    /// Reads one reply: (opcode, responseTo, document).
    async fn read_reply(sock: &mut TcpStream) -> (i32, i32, Document) {
        let mut len = [0u8; 4];
        sock.read_exact(&mut len).await.unwrap();
        let len = i32::from_le_bytes(len) as usize;
        let mut rest = vec![0u8; len - 4];
        sock.read_exact(&mut rest).await.unwrap();
        let response_to = i32::from_le_bytes(rest[4..8].try_into().unwrap());
        let op = i32::from_le_bytes(rest[8..12].try_into().unwrap());
        let doc_at = match op {
            op_code::MSG => {
                assert_eq!(&rest[12..17], &[0, 0, 0, 0, 0], "flags and section kind");
                17
            }
            op_code::REPLY => {
                assert_eq!(i32::from_le_bytes(rest[28..32].try_into().unwrap()), 1);
                32
            }
            other => panic!("unexpected opcode {other}"),
        };
        (
            op,
            response_to,
            Document::from_reader(&rest[doc_at..]).unwrap(),
        )
    }

    #[tokio::test]
    async fn replies_are_compressed_like_their_requests() {
        let (addr, token, server) = start().await;
        let mut sock = TcpStream::connect(addr).await.unwrap();

        // An uncompressed request gets an uncompressed reply.
        sock.write_all(&op_msg(1, 0, &doc! { "ping": 1, "$db": "admin" }))
            .await
            .unwrap();
        assert_eq!(read_reply(&mut sock).await.0, op_code::MSG);

        // A zstd-compressed one gets a zstd-compressed reply.
        let plain = op_msg(2, 0, &doc! { "ping": 1, "$db": "admin" });
        let mut body = op_code::MSG.to_le_bytes().to_vec();
        body.extend_from_slice(&((plain.len() - HEADER_LEN) as i32).to_le_bytes());
        body.push(3);
        body.extend(zstd::bulk::compress(&plain[HEADER_LEN..], 0).unwrap());
        sock.write_all(&frame(2, op_code::COMPRESSED, &body))
            .await
            .unwrap();

        let mut len = [0u8; 4];
        sock.read_exact(&mut len).await.unwrap();
        let mut rest = vec![0u8; i32::from_le_bytes(len) as usize - 4];
        sock.read_exact(&mut rest).await.unwrap();
        assert_eq!(i32::from_le_bytes(rest[4..8].try_into().unwrap()), 2);
        assert_eq!(
            i32::from_le_bytes(rest[8..12].try_into().unwrap()),
            op_code::COMPRESSED
        );
        assert_eq!(
            i32::from_le_bytes(rest[12..16].try_into().unwrap()),
            op_code::MSG
        );
        let size = i32::from_le_bytes(rest[16..20].try_into().unwrap()) as usize;
        assert_eq!(rest[20], 3, "zstd");
        let inner = zstd::bulk::decompress(&rest[21..], size).unwrap();
        assert_eq!(&inner[..5], &[0, 0, 0, 0, 0], "flags and section kind");
        assert_eq!(
            Document::from_reader(&inner[5..]).unwrap(),
            doc! { "ok": 1 }
        );

        token.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn legacy_handshake_then_op_msg() {
        let (addr, token, server) = start().await;
        let mut sock = TcpStream::connect(addr).await.unwrap();

        let hello = doc! { "isMaster": 1, "helloOk": true, "compression": [], "client": { "driver": { "name": "test" } } };
        sock.write_all(&op_query(11, "admin.$cmd", &hello))
            .await
            .unwrap();
        let (op, response_to, reply) = read_reply(&mut sock).await;
        assert_eq!((op, response_to), (op_code::REPLY, 11));
        assert_eq!(reply.get_bool("ismaster").ok(), Some(true));
        assert_eq!(reply.get_bool("helloOk").ok(), Some(true));
        assert_eq!(reply.get_i32("ok").ok(), Some(1));
        let connection_id = reply.get_i32("connectionId").unwrap();

        sock.write_all(&op_msg(12, 0, &doc! { "hello": 1, "$db": "admin" }))
            .await
            .unwrap();
        let (op, response_to, reply) = read_reply(&mut sock).await;
        assert_eq!((op, response_to), (op_code::MSG, 12));
        assert_eq!(reply.get_bool("isWritablePrimary").ok(), Some(true));
        assert_eq!(reply.get_i32("connectionId").ok(), Some(connection_id));

        sock.write_all(&op_msg(13, 0, &doc! { "ping": 1, "$db": "admin" }))
            .await
            .unwrap();
        assert_eq!(
            read_reply(&mut sock).await,
            (op_code::MSG, 13, doc! { "ok": 1 })
        );

        token.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn command_errors_keep_the_connection_open() {
        let (addr, token, server) = start().await;
        let mut sock = TcpStream::connect(addr).await.unwrap();

        sock.write_all(&op_msg(1, 0, &doc! { "nope": 1, "$db": "admin" }))
            .await
            .unwrap();
        let (_, _, reply) = read_reply(&mut sock).await;
        assert_eq!(reply.get_i32("code").ok(), Some(59));

        sock.write_all(&op_msg(2, 0, &doc! { "ping": 1 }))
            .await
            .unwrap();
        let (_, _, reply) = read_reply(&mut sock).await;
        assert_eq!(reply.get_i32("ok").ok(), Some(0));
        assert_eq!(reply.get_str("codeName").ok(), Some("BadValue"));

        sock.write_all(&op_msg(3, 0, &doc! { "ping": 1, "$db": "admin" }))
            .await
            .unwrap();
        assert_eq!(read_reply(&mut sock).await.2, doc! { "ok": 1 });

        token.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn more_to_come_gets_no_reply() {
        let (addr, token, server) = start().await;
        let mut sock = TcpStream::connect(addr).await.unwrap();
        let mut both = op_msg(
            1,
            msg_flags::MORE_TO_COME,
            &doc! { "ping": 1, "$db": "admin" },
        );
        both.extend(op_msg(2, 0, &doc! { "ping": 1, "$db": "admin" }));
        sock.write_all(&both).await.unwrap();
        // The first reply on the wire answers the second request.
        assert_eq!(read_reply(&mut sock).await.1, 2);
        token.cancel();
        server.await.unwrap().unwrap();
    }

    async fn assert_closed(sock: &mut TcpStream) {
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(5), sock.read(&mut buf))
            .await
            .expect("connection was not closed")
            .unwrap_or(0);
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn protocol_errors_close_the_connection() {
        let (addr, token, server) = start().await;
        let bad: Vec<Vec<u8>> = vec![
            frame(1, op_code::INSERT, &[0; 16]),
            op_query(1, "test.users", &doc! { "name": "x" }),
            frame(1, op_code::MSG, &[0, 0, 0, 0]),
            (-5i32).to_le_bytes().to_vec(),
        ];
        for msg in bad {
            let mut sock = TcpStream::connect(addr).await.unwrap();
            sock.write_all(&msg).await.unwrap();
            assert_closed(&mut sock).await;
        }
        token.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn shutdown_closes_idle_connections_and_stops_accepting() {
        let (addr, token, server) = start().await;
        let mut sock = TcpStream::connect(addr).await.unwrap();
        sock.write_all(&op_msg(1, 0, &doc! { "ping": 1, "$db": "admin" }))
            .await
            .unwrap();
        read_reply(&mut sock).await;

        token.cancel();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("listener did not stop")
            .unwrap()
            .unwrap();
        assert_closed(&mut sock).await;
        assert!(TcpStream::connect(addr).await.is_err());
    }
}
