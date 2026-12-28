//! Tokio TCP server speaking RESP, the Rust counterpart of the Go
//! `redis.RedisListener`.
//!
//! Each accepted connection builds a per-connection [`Session`] (holding the
//! current DB, `MULTI` state and the op queue) and frames incoming bytes with
//! [`RespDecoder`]. Commands are routed through [`dispatch_command`], which
//! enqueues ops on the session and flushes them through a transaction against
//! the shared store.
//!
//! ## Pub/Sub loop
//!
//! When a connection has active pub/sub subscriptions it enters a special
//! `select!` loop that multiplexes two sources onto the same socket:
//!
//! 1. Incoming commands from the client (`framed.next()`).
//! 2. Broadcast messages pushed by `PUBLISH` on any subscribed channel or
//!    pattern (`subs.channel_streams.next()` / `subs.pattern_streams.next()`).
//!
//! ### Cancellation safety
//!
//! We use `biased` select! to give message-push branches priority and avoid
//! the scenario where a partially-polled `StreamMap::next()` future is
//! dropped on the floor when the command branch fires first.  In practice,
//! the `biased` annotation means that if a pushed message is already in the
//! `StreamMap` buffer it is sent before we read the next command — this is the
//! correct observable ordering for a well-behaved pub/sub client anyway.
//!
//! References:
//! - <https://smallcultfollowing.com/babysteps/blog/2022/06/13/async-cancellation-a-case-study-of-pub-sub-in-mini-redis/>

use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use bytes::Bytes;
use futures::SinkExt;
use tokio::io::{AsyncRead, AsyncWrite, Interest};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio_stream::StreamExt as TokioStreamExt;
use tokio_util::codec::Framed;

use crate::commands::enqueue_command;
use crate::common::session::DEFAULT_CONFLICT_RETRY_COUNT;
use crate::common::{RedisStore, Session, WatchRegistry};
use crate::pubsub::{
    message_resp, pmessage_resp, psubscribe_resp, punsubscribe_resp, ssubscribe_resp,
    subscribe_resp, sunsubscribe_resp, unsubscribe_resp, ConnectionSubs, PubSubRegistry,
};
use crate::resp::{Protocol, RespDecoder, RespError, RespValue};

// ---------------------------------------------------------------------------
// Listener
// ---------------------------------------------------------------------------

/// Where the Redis listener accepts connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListenAddr {
    Tcp(SocketAddr),
    Unix(PathBuf),
}

impl From<SocketAddr> for ListenAddr {
    fn from(addr: SocketAddr) -> Self {
        ListenAddr::Tcp(addr)
    }
}

impl FromStr for ListenAddr {
    type Err = String;

    /// A value containing a `/` is a Unix socket path. Anything else is a TCP
    /// `host:port`, where `host` may be an IP address or a hostname. A hostname
    /// that does not resolve is an error rather than a fallback.
    fn from_str(s: &str) -> Result<Self, String> {
        if s.is_empty() {
            return Err("address must not be empty".into());
        }
        if s.contains('/') {
            return Ok(ListenAddr::Unix(PathBuf::from(s)));
        }
        if let Ok(addr) = s.parse::<SocketAddr>() {
            return Ok(ListenAddr::Tcp(addr));
        }
        let mut addrs = s.to_socket_addrs().map_err(|e| {
            format!(
                "couldn't resolve '{s}' (expected host:port or a socket path containing '/'): {e}"
            )
        })?;
        addrs
            .next()
            .map(ListenAddr::Tcp)
            .ok_or_else(|| format!("'{s}' resolved to no addresses"))
    }
}

impl std::fmt::Display for ListenAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ListenAddr::Tcp(a) => write!(f, "{a}"),
            ListenAddr::Unix(p) => write!(f, "{}", p.display()),
        }
    }
}

/// A client connection transport (TCP or Unix socket).
trait ClientStream: AsyncRead + AsyncWrite + Unpin + Send + Sync + 'static {
    fn peer(&self) -> Option<SocketAddr> {
        None
    }

    /// The server-side address of the connection, reported as `laddr`.
    fn local(&self) -> Option<SocketAddr> {
        None
    }

    /// Resolves when the client has closed (or reset) its end, without
    /// consuming any bytes the connection still has to parse.
    ///
    /// Unread bytes (a pipelined request) sit in front of any EOF and keep the
    /// socket readable, so in that case we poll gently instead of spinning; a
    /// pipelining client that disconnects mid-block is noticed once its backlog
    /// is read, as before.
    fn peer_closed(&self) -> impl std::future::Future<Output = ()> + Send;
}

impl ClientStream for TcpStream {
    fn peer(&self) -> Option<SocketAddr> {
        self.peer_addr().ok()
    }

    fn local(&self) -> Option<SocketAddr> {
        self.local_addr().ok()
    }

    async fn peer_closed(&self) {
        let mut probe = [0u8; 1];
        loop {
            match self.peek(&mut probe).await {
                Ok(0) | Err(_) => return,
                Ok(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            }
        }
    }
}

impl ClientStream for UnixStream {
    // tokio's UnixStream has no `peek`, so rely on the read-closed readiness
    // bit, which doesn't consume data.
    async fn peer_closed(&self) {
        loop {
            match self.ready(Interest::READABLE).await {
                Ok(ready) if !ready.is_read_closed() => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await
                }
                _ => return,
            }
        }
    }
}

/// Accepts RESP connections on a TCP or Unix socket address.
pub struct RedisListener {
    addr: ListenAddr,
    store: Arc<dyn RedisStore>,
    registry: Arc<WatchRegistry>,
    pubsub: Arc<PubSubRegistry>,
    conflict_retry_count: usize,
}

impl RedisListener {
    pub fn new(addr: impl Into<ListenAddr>, store: Arc<dyn RedisStore>) -> Self {
        Self {
            addr: addr.into(),
            store,
            registry: Arc::new(WatchRegistry::new()),
            pubsub: Arc::new(PubSubRegistry::new()),
            conflict_retry_count: DEFAULT_CONFLICT_RETRY_COUNT,
        }
    }

    /// Sets how many times a connection retries a batch that lost a write
    /// conflict before replying with an error.
    pub fn with_conflict_retry_count(mut self, count: usize) -> Self {
        self.conflict_retry_count = count;
        self
    }

    /// Builds an HTTP listener (RFC 0003) over this listener's store, watch
    /// registry, pub/sub registry and conflict retry count, so both front ends
    /// operate on the same state.
    pub fn http_listener(&self, addr: std::net::SocketAddr) -> crate::http::HttpListener {
        crate::http::HttpListener::new(
            addr,
            self.store.clone(),
            self.registry.clone(),
            self.pubsub.clone(),
        )
        .with_conflict_retry_count(self.conflict_retry_count)
    }

    /// Binds and accepts connections forever. Each connection is handled on
    /// its own Tokio task.
    pub async fn serve(self) -> std::io::Result<()> {
        match self.addr.clone() {
            ListenAddr::Tcp(addr) => {
                let listener = TcpListener::bind(addr).await?;
                self.serve_on(listener).await
            }
            ListenAddr::Unix(path) => {
                remove_stale_socket(&path).await?;
                let listener = UnixListener::bind(&path)?;
                crate::server::set_tcp_port(0);
                tracing::info!("Redis RESP listener on unix socket {}", path.display());
                loop {
                    let (socket, _peer) = listener.accept().await?;
                    self.spawn_conn(socket);
                }
            }
        }
    }

    /// Accepts connections forever on an already-bound TCP listener. Each
    /// connection is handled on its own Tokio task.
    async fn serve_on(self, listener: TcpListener) -> std::io::Result<()> {
        let actual = listener.local_addr()?;
        crate::server::set_addr(actual);
        tracing::info!("Redis RESP listener on {actual}");
        loop {
            let (socket, peer) = listener.accept().await?;
            // Replies are flushed one at a time. With Nagle's algorithm on, a
            // reply written while an earlier one is unacknowledged waits for
            // the client's delayed ACK (~40 ms), stalling pipelined clients.
            if let Err(e) = socket.set_nodelay(true) {
                tracing::warn!(%peer, error = %e, "couldn't set TCP_NODELAY");
            }
            self.spawn_conn(socket);
        }
    }

    fn spawn_conn<S: ClientStream>(&self, socket: S) {
        crate::server::conn_opened();
        let store = self.store.clone();
        let registry = self.registry.clone();
        let pubsub = self.pubsub.clone();
        let conflict_retry_count = self.conflict_retry_count;
        tokio::spawn(async move {
            let result =
                handle_connection(socket, store, registry, pubsub, conflict_retry_count).await;
            crate::server::conn_closed();
            if let Err(e) = result {
                tracing::error!("invar: connection error: {e}");
            }
        });
    }
}

/// Removes a socket file left behind by a previous run so the path can be
/// rebound. Refuses to touch anything that isn't a socket, or a socket that
/// something is still listening on.
async fn remove_stale_socket(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::FileTypeExt;
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if !meta.file_type().is_socket() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("{} exists and is not a socket", path.display()),
        ));
    }
    match UnixStream::connect(path).await {
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::AddrInUse,
            format!("{} is in use by another process", path.display()),
        )),
        Err(_) => std::fs::remove_file(path),
    }
}

// ---------------------------------------------------------------------------
// Connection handler
// ---------------------------------------------------------------------------

/// Serves a single connection until it closes. A protocol violation is
/// answered with an error and the connection is dropped, as a real Redis
/// server would.
async fn handle_connection<S: ClientStream>(
    socket: S,
    store: Arc<dyn RedisStore>,
    registry: Arc<WatchRegistry>,
    pubsub: Arc<PubSubRegistry>,
    conflict_retry_count: usize,
) -> Result<(), RespError> {
    let mut session = Session::new_with_pubsub(store, registry, pubsub.clone());
    session.set_conflict_retry_count(conflict_retry_count);
    if let Some(peer) = socket.peer() {
        session.set_peer_addr(peer);
    }
    if let Some(local) = socket.local() {
        session.set_local_addr(local);
    }
    let client = session.client_state();
    let _registry_guard = crate::server::register_session(&session);
    let mut framed = Framed::new(socket, RespDecoder::for_requests());
    let mut subs = ConnectionSubs::new(pubsub.clone());

    loop {
        client.set_subscribed(subs.is_subscribed());
        if subs.is_subscribed() {
            // ----------------------------------------------------------------
            // Subscribe mode: biased select! gives push-messages priority.
            // Using `biased` prevents the StreamMap future from being cancelled
            // mid-poll when a command arrives at the same time.
            // ----------------------------------------------------------------
            tokio::select! {
                biased;

                // `CLIENT KILL` from another connection.
                () = client.killed() => {
                    subs.unsubscribe_all_channels();
                    subs.unsubscribe_all_patterns();
                    return Ok(());
                }

                // Branch 1: pushed message from an exact-channel subscription.
                Some((key, result)) = TokioStreamExt::next(&mut subs.channel_streams) => {
                    match result {
                        Ok(msg) => {
                            framed.send(message_resp(msg.channel, msg.payload)).await?;
                        }
                        Err(_lagged) => {
                            // Client fell behind; we skip the gap silently
                            // (matching Redis's behaviour for slow subscribers).
                        }
                    }
                    let _ = key; // consumed by StreamMap
                }

                // Branch 2: pushed message from a pattern subscription.
                Some((pattern_key, result)) = TokioStreamExt::next(&mut subs.pattern_streams) => {
                    match result {
                        Ok(msg) => {
                            framed.send(pmessage_resp(pattern_key, msg.channel, msg.payload)).await?;
                        }
                        Err(_lagged) => {}
                    }
                }

                // Branch 3: incoming command from the client.
                frame = TokioStreamExt::next(&mut framed) => {
                    match frame {
                        None => {
                            // Connection closed — clean up all subscriptions.
                            subs.unsubscribe_all_channels();
                            subs.unsubscribe_all_patterns();
                            return Ok(());
                        }
                        Some(Err(e)) => {
                            let _ = framed.send(RespValue::Error(Bytes::from_static(b"ERR protocol error"))).await;
                            subs.unsubscribe_all_channels();
                            subs.unsubscribe_all_patterns();
                            return Err(e);
                        }
                        Some(Ok(RespValue::Array(Some(elements)))) => {
                            let args = match extract_args(elements) {
                                Some(a) => a,
                                None => {
                                    framed.send(RespValue::Error(Bytes::from_static(
                                        b"ERR command arguments must be bulk strings",
                                    ))).await?;
                                    continue;
                                }
                            };
                            client.record_command(&args);
                            let should_close = handle_subscribe_mode_command(
                                &mut framed, &mut session, &mut subs, &args,
                            ).await?;
                            if should_close {
                                subs.unsubscribe_all_channels();
                                subs.unsubscribe_all_patterns();
                                return Ok(());
                            }
                        }
                        Some(Ok(_other)) => {
                            framed.send(RespValue::Error(Bytes::from_static(
                                b"ERR expected a request array",
                            ))).await?;
                        }
                    }
                }
            }
        } else {
            // ----------------------------------------------------------------
            // Normal (non-subscribed) mode: just process commands.
            // ----------------------------------------------------------------
            // Reading a frame is cancel-safe: a partly received one stays
            // buffered in the codec. `biased` so that a connection killed by
            // its own `CLIENT KILL` doesn't go on to serve a pipelined command.
            let frame = tokio::select! {
                biased;
                () = client.killed() => return Ok(()),
                frame = TokioStreamExt::next(&mut framed) => frame,
            };
            match frame {
                None => return Ok(()),
                Some(Err(e)) => {
                    let _ = framed
                        .send(RespValue::Error(Bytes::from_static(b"ERR protocol error")))
                        .await;
                    return Err(e);
                }
                Some(Ok(RespValue::Array(Some(elements)))) => {
                    let args = match extract_args(elements) {
                        Some(a) => a,
                        None => {
                            framed
                                .send(RespValue::Error(Bytes::from_static(
                                    b"ERR command arguments must be bulk strings",
                                )))
                                .await?;
                            continue;
                        }
                    };
                    client.record_command(&args);

                    // Handle subscribe-family commands that initiate subscribe mode.
                    // If we are inside a MULTI block, all subscribe-family commands
                    // must be rejected immediately (dirtying the transaction), so
                    // we route them through dispatch_command which handles that case.
                    let name_lower: Vec<u8> = args
                        .first()
                        .map(|b| b.iter().map(u8::to_ascii_lowercase).collect())
                        .unwrap_or_default();

                    let is_sub_cmd = matches!(
                        name_lower.as_slice(),
                        b"subscribe"
                            | b"psubscribe"
                            | b"ssubscribe"
                            | b"unsubscribe"
                            | b"punsubscribe"
                            | b"sunsubscribe"
                    );

                    if is_sub_cmd && session.in_multi() {
                        // Inside MULTI: route through dispatch_command which will
                        // dirty the transaction and return an error.
                        let replies = enqueue_command(&mut session, &args).await;
                        sync_protocol(&mut framed, &session);
                        for reply in replies {
                            framed.send(reply).await?;
                        }
                    } else {
                        match name_lower.as_slice() {
                            b"subscribe" => {
                                handle_subscribe(&mut framed, &mut subs, &args[1..], false, false)
                                    .await?;
                            }
                            b"psubscribe" => {
                                handle_psubscribe(&mut framed, &mut subs, &args[1..]).await?;
                            }
                            b"ssubscribe" => {
                                // SSUBSCRIBE is treated the same as SUBSCRIBE in
                                // single-node mode.
                                handle_subscribe(&mut framed, &mut subs, &args[1..], false, true)
                                    .await?;
                            }
                            b"unsubscribe" | b"punsubscribe" | b"sunsubscribe" => {
                                // Called outside subscribe mode with no subscriptions;
                                // real Redis replies with a null-unsubscribe frame.
                                let kind_byte = if name_lower.as_slice() == b"punsubscribe" {
                                    b"punsubscribe".as_ref()
                                } else if name_lower.as_slice() == b"sunsubscribe" {
                                    b"sunsubscribe".as_ref()
                                } else {
                                    b"unsubscribe".as_ref()
                                };
                                framed
                                    .send(RespValue::Push(vec![
                                        RespValue::BulkString(Some(Bytes::copy_from_slice(
                                            kind_byte,
                                        ))),
                                        RespValue::BulkString(None),
                                        RespValue::Integer(0),
                                    ]))
                                    .await?;
                            }
                            _ => {
                                // Normal command dispatch. Once a command
                                // reports it is parked waiting on a writer
                                // (see `BlockingSignal`) it is raced against
                                // the client hanging up; dropping it
                                // deregisters its waiter, so a later write
                                // can't be handed to a dead connection. A
                                // command that never blocks is never
                                // cancelled, least of all mid-write. `CLIENT
                                // KILL` releases a blocked command the same
                                // way; any other is closed once it finishes.
                                // A command that wakes to write (a blocked
                                // pop committing what it found) leaves the
                                // blocked state first, and is not cancelled
                                // until it parks again.
                                let mut blocked = session.blocking_signal().arm();
                                let replies = tokio::select! {
                                    replies = enqueue_command(&mut session, &args) => replies,
                                    () = async {
                                        loop {
                                            if blocked.wait_for(|b| *b).await.is_err() {
                                                std::future::pending::<()>().await;
                                            }
                                            tokio::select! {
                                                biased;
                                                closed = async {
                                                    blocked.wait_for(|b| !*b).await.is_err()
                                                } => {
                                                    if closed {
                                                        std::future::pending::<()>().await;
                                                    }
                                                }
                                                () = framed.get_ref().peer_closed() => return,
                                                () = client.killed() => return,
                                            }
                                        }
                                    } => return Ok(()),
                                };
                                session.blocking_signal().disarm();
                                // HELLO/RESET may have changed the protocol;
                                // apply it before sending so that this very
                                // batch (e.g. the reply to HELLO 3) uses it.
                                sync_protocol(&mut framed, &session);
                                for reply in replies {
                                    framed.send(reply).await?;
                                }
                                if session.should_close() {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                Some(Ok(_other)) => {
                    framed
                        .send(RespValue::Error(Bytes::from_static(
                            b"ERR expected a request array",
                        )))
                        .await?;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Subscribe-mode command handler
// ---------------------------------------------------------------------------

/// Handles commands received while the connection is in subscribe mode.
///
/// Only `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE`, `UNSUBSCRIBE`,
/// `PUNSUBSCRIBE`, `SUNSUBSCRIBE`, `PING`, and `QUIT` are allowed.
///
/// Returns `true` if the connection should be closed.
async fn handle_subscribe_mode_command<S: ClientStream>(
    framed: &mut Framed<S, RespDecoder>,
    session: &mut Session,
    subs: &mut ConnectionSubs,
    args: &[Bytes],
) -> Result<bool, RespError> {
    let name_lower: Vec<u8> = args
        .first()
        .map(|b| b.iter().map(u8::to_ascii_lowercase).collect())
        .unwrap_or_default();

    match name_lower.as_slice() {
        b"subscribe" => {
            handle_subscribe(framed, subs, &args[1..], false, false).await?;
        }
        b"ssubscribe" => {
            handle_subscribe(framed, subs, &args[1..], false, true).await?;
        }
        b"psubscribe" => {
            handle_psubscribe(framed, subs, &args[1..]).await?;
        }
        b"unsubscribe" => {
            handle_unsubscribe(framed, subs, &args[1..], false).await?;
        }
        b"sunsubscribe" => {
            handle_unsubscribe(framed, subs, &args[1..], true).await?;
        }
        b"punsubscribe" => {
            handle_punsubscribe(framed, subs, &args[1..]).await?;
        }
        b"ping" => {
            // RESP2: PING in subscribe mode replies with a push-style array,
            // not the plain +PONG, whether or not a message is given. This
            // matches real Redis RESP2 subscribe-mode PING.
            let payload = args
                .get(1)
                .cloned()
                .unwrap_or_else(|| Bytes::from_static(b""));
            let reply = match session.protocol() {
                Protocol::Resp2 => RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(Bytes::from_static(b"pong"))),
                    RespValue::BulkString(Some(payload)),
                ])),
                // RESP3 clients get the ordinary PING reply: pushes are
                // reserved for out-of-band messages.
                Protocol::Resp3 if args.len() > 1 => RespValue::BulkString(Some(payload)),
                Protocol::Resp3 => RespValue::SimpleString(Bytes::from_static(b"PONG")),
            };
            framed.send(reply).await?;
        }
        b"quit" => {
            framed
                .send(RespValue::SimpleString(Bytes::from_static(b"OK")))
                .await?;
            return Ok(true);
        }
        b"reset" => {
            // Drop every subscription (leaving subscribe mode) and reset the
            // session, as RESET does outside subscribe mode. The connection
            // stays open.
            subs.unsubscribe_all_channels();
            subs.unsubscribe_all_patterns();
            session.reset();
            crate::server::sync_client_entry(session);
            sync_protocol(framed, session);
            framed
                .send(RespValue::SimpleString(Bytes::from_static(b"RESET")))
                .await?;
        }
        _ => {
            framed
                .send(RespValue::Error(Bytes::from_static(
                    b"ERR only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT are allowed in this context",
                )))
                .await?;
        }
    }
    Ok(false)
}

// ---------------------------------------------------------------------------
// SUBSCRIBE / PSUBSCRIBE helpers
// ---------------------------------------------------------------------------

/// Processes a `SUBSCRIBE` or `SSUBSCRIBE` command.  Emits one reply frame
/// per channel, as Redis specifies.
async fn handle_subscribe<S: ClientStream>(
    framed: &mut Framed<S, RespDecoder>,
    subs: &mut ConnectionSubs,
    channels: &[Bytes],
    _is_pattern: bool,
    use_ssubscribe_frame: bool,
) -> Result<(), RespError> {
    for ch in channels {
        subs.subscribe_channel(ch.clone());
        let total = subs.total();
        let frame = if use_ssubscribe_frame {
            ssubscribe_resp(ch.clone(), total)
        } else {
            subscribe_resp(ch.clone(), total)
        };
        framed.send(frame).await?;
    }
    Ok(())
}

/// Processes a `PSUBSCRIBE` command.  Emits one reply frame per pattern.
async fn handle_psubscribe<S: ClientStream>(
    framed: &mut Framed<S, RespDecoder>,
    subs: &mut ConnectionSubs,
    patterns: &[Bytes],
) -> Result<(), RespError> {
    for pat in patterns {
        subs.subscribe_pattern(pat.clone());
        let total = subs.total();
        framed.send(psubscribe_resp(pat.clone(), total)).await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// UNSUBSCRIBE / PUNSUBSCRIBE helpers
// ---------------------------------------------------------------------------

/// Processes an `UNSUBSCRIBE` or `SUNSUBSCRIBE` command.
///
/// With explicit channel names: emits one frame per channel.
/// With no arguments: unsubscribes from all, emits one frame per channel, or
/// a single null-channel frame if there were none.
async fn handle_unsubscribe<S: ClientStream>(
    framed: &mut Framed<S, RespDecoder>,
    subs: &mut ConnectionSubs,
    channels: &[Bytes],
    use_sunsubscribe_frame: bool,
) -> Result<(), RespError> {
    if channels.is_empty() {
        // Unsubscribe-all.
        let all: Vec<Bytes> = subs.channel_streams.keys().cloned().collect();
        if all.is_empty() {
            // Real Redis sends a null-channel frame with count 0.
            let frame = if use_sunsubscribe_frame {
                sunsubscribe_resp(Bytes::from_static(b""), 0)
            } else {
                unsubscribe_resp(Bytes::from_static(b""), 0)
            };
            // Match real Redis: BulkString(None) for the channel field.
            framed
                .send(RespValue::Push(vec![
                    RespValue::BulkString(Some(if use_sunsubscribe_frame {
                        Bytes::from_static(b"sunsubscribe")
                    } else {
                        Bytes::from_static(b"unsubscribe")
                    })),
                    RespValue::BulkString(None),
                    RespValue::Integer(0),
                ]))
                .await?;
            let _ = frame; // silence unused warning
        } else {
            for ch in &all {
                subs.unsubscribe_channel(ch);
                let total = subs.total();
                let frame = if use_sunsubscribe_frame {
                    sunsubscribe_resp(ch.clone(), total)
                } else {
                    unsubscribe_resp(ch.clone(), total)
                };
                framed.send(frame).await?;
            }
        }
    } else {
        // Explicit channels.
        for ch in channels {
            subs.unsubscribe_channel(ch);
            let total = subs.total();
            let frame = if use_sunsubscribe_frame {
                sunsubscribe_resp(ch.clone(), total)
            } else {
                unsubscribe_resp(ch.clone(), total)
            };
            framed.send(frame).await?;
        }
    }
    Ok(())
}

/// Processes a `PUNSUBSCRIBE` command.
///
/// With explicit patterns: emits one frame per pattern.
/// With no arguments: unsubscribes from all patterns.
async fn handle_punsubscribe<S: ClientStream>(
    framed: &mut Framed<S, RespDecoder>,
    subs: &mut ConnectionSubs,
    patterns: &[Bytes],
) -> Result<(), RespError> {
    if patterns.is_empty() {
        let all: Vec<Bytes> = subs.pattern_streams.keys().cloned().collect();
        if all.is_empty() {
            framed
                .send(RespValue::Push(vec![
                    RespValue::BulkString(Some(Bytes::from_static(b"punsubscribe"))),
                    RespValue::BulkString(None),
                    RespValue::Integer(0),
                ]))
                .await?;
        } else {
            for pat in &all {
                subs.unsubscribe_pattern(pat);
                let total = subs.total();
                framed.send(punsubscribe_resp(pat.clone(), total)).await?;
            }
        }
    } else {
        for pat in patterns {
            subs.unsubscribe_pattern(pat);
            let total = subs.total();
            framed.send(punsubscribe_resp(pat.clone(), total)).await?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Copies the session's negotiated protocol onto the codec. Replies already
/// sent are never re-encoded; the protocol is only read when a reply is sent.
fn sync_protocol<S>(framed: &mut Framed<S, RespDecoder>, session: &Session) {
    framed.codec_mut().set_protocol(session.protocol());
}

/// Extracts a `Vec<Bytes>` of bulk strings from a RESP array's elements.
/// Returns `None` if any element is not a bulk/simple string.
fn extract_args(elements: Vec<RespValue>) -> Option<Vec<Bytes>> {
    let mut args = Vec::with_capacity(elements.len());
    for element in elements {
        match element {
            RespValue::BulkString(Some(bytes)) | RespValue::SimpleString(bytes) => {
                args.push(bytes);
            }
            _ => return None,
        }
    }
    Some(args)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use futures::{SinkExt, StreamExt as FuturesStreamExt};
    use tokio::io::AsyncWriteExt;
    use tokio_util::codec::Framed;

    use super::*;

    /// Connects to `addr`, retrying until the listener accepts.
    async fn connect_retry(addr: std::net::SocketAddr) -> tokio::net::TcpStream {
        for _ in 0..100 {
            if let Ok(stream) = tokio::net::TcpStream::connect(addr).await {
                return stream;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("listener never came up on {addr}");
    }

    /// Binds a free port and keeps it bound, for `serve_on`. Binding,
    /// dropping and rebinding a port lets a test running alongside take it
    /// in between, and then talk to the wrong listener.
    async fn bind_free_port() -> (TcpListener, std::net::SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        (listener, addr)
    }

    fn test_store() -> Arc<dyn RedisStore> {
        crate::testutil::test_store()
    }

    /// Sends a raw RESP array command.
    async fn send_cmd(w: &mut tokio::net::TcpStream, parts: &[&[u8]]) {
        let mut buf = format!("*{}\r\n", parts.len()).into_bytes();
        for p in parts {
            buf.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
            buf.extend_from_slice(p);
            buf.extend_from_slice(b"\r\n");
        }
        w.write_all(&buf).await.unwrap();
    }

    /// Reads the next decoded RESP value from a framed stream.
    async fn next_reply(framed: &mut Framed<tokio::net::TcpStream, RespDecoder>) -> RespValue {
        tokio::time::timeout(Duration::from_secs(5), FuturesStreamExt::next(framed))
            .await
            .expect("timeout waiting for reply")
            .expect("stream ended")
            .expect("decode error")
    }

    #[tokio::test]
    async fn serves_ping_set_get_and_multi() {
        let (listener, addr) = bind_free_port().await;
        let handle = tokio::spawn(RedisListener::new(addr, test_store()).serve_on(listener));

        let mut client = connect_retry(addr).await;
        client
            .write_all(
                b"*1\r\n$4\r\nPING\r\n\
                  *3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n\
                  *2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n\
                  *1\r\n$5\r\nMULTI\r\n\
                  *3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n\
                  *1\r\n$4\r\nEXEC\r\n",
            )
            .await
            .unwrap();

        let mut framed = Framed::new(client, RespDecoder::new());
        let mut replies = Vec::new();
        for _ in 0..6 {
            replies.push(FuturesStreamExt::next(&mut framed).await.unwrap().unwrap());
        }

        assert_eq!(
            replies[0],
            RespValue::SimpleString(Bytes::from_static(b"PONG"))
        );
        assert_eq!(
            replies[1],
            RespValue::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            replies[2],
            RespValue::BulkString(Some(Bytes::from_static(b"bar")))
        );
        assert_eq!(
            replies[3],
            RespValue::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            replies[4],
            RespValue::SimpleString(Bytes::from_static(b"QUEUED"))
        );
        assert_eq!(
            replies[5],
            RespValue::Array(Some(vec![RespValue::SimpleString(Bytes::from_static(
                b"OK"
            ))]))
        );

        handle.abort();
    }

    #[test]
    fn listen_addr_parsing() {
        assert_eq!(
            "0.0.0.0:6379".parse::<ListenAddr>().unwrap(),
            ListenAddr::Tcp("0.0.0.0:6379".parse().unwrap())
        );
        assert_eq!(
            "[::1]:6380".parse::<ListenAddr>().unwrap(),
            ListenAddr::Tcp("[::1]:6380".parse().unwrap())
        );
        assert!(matches!(
            "localhost:6379".parse::<ListenAddr>().unwrap(),
            ListenAddr::Tcp(a) if a.port() == 6379
        ));
        assert_eq!(
            "/foo/my.sock".parse::<ListenAddr>().unwrap(),
            ListenAddr::Unix("/foo/my.sock".into())
        );
        assert_eq!(
            "./my.sock".parse::<ListenAddr>().unwrap(),
            ListenAddr::Unix("./my.sock".into())
        );
    }

    #[test]
    fn listen_addr_rejects_unresolvable_or_malformed() {
        assert!("no-such-host.invalid:6379".parse::<ListenAddr>().is_err());
        assert!("localhost".parse::<ListenAddr>().is_err());
        assert!("".parse::<ListenAddr>().is_err());
    }

    #[tokio::test]
    async fn serves_over_unix_socket_and_reclaims_stale_socket() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invar.sock");

        // A dead socket file from a previous run must not block startup.
        drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
        assert!(path.exists());

        let handle =
            tokio::spawn(RedisListener::new(ListenAddr::Unix(path.clone()), test_store()).serve());
        let mut client = loop {
            match tokio::net::UnixStream::connect(&path).await {
                Ok(c) => break c,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        client
            .write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
            .await
            .unwrap();
        let mut framed = Framed::new(client, RespDecoder::new());
        assert_eq!(
            FuturesStreamExt::next(&mut framed).await.unwrap().unwrap(),
            RespValue::SimpleString(Bytes::from_static(b"OK"))
        );
        assert_eq!(
            FuturesStreamExt::next(&mut framed).await.unwrap().unwrap(),
            RespValue::BulkString(Some(Bytes::from_static(b"v")))
        );

        // A second listener must refuse a path that is live.
        let err = RedisListener::new(ListenAddr::Unix(path.clone()), test_store())
            .serve()
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);

        handle.abort();
    }

    // ----------------------------------------------------------------
    // Pub/Sub integration tests
    // ----------------------------------------------------------------

    async fn spawn_listener() -> (
        std::net::SocketAddr,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        let (listener, addr) = bind_free_port().await;
        let handle = tokio::spawn(RedisListener::new(addr, test_store()).serve_on(listener));
        (addr, handle)
    }

    /// A client that disconnects while blocked in `BZPOPMIN` must not leave a
    /// live waiter behind: a later `ZADD` has to keep its element rather than
    /// hand it to a connection that can never read the reply.
    #[tokio::test]
    async fn disconnected_bzpopmin_waiter_does_not_consume_element() {
        let (addr, handle) = spawn_listener().await;

        let mut blocked = connect_retry(addr).await;
        send_cmd(&mut blocked, &[b"BZPOPMIN", b"dead-waiter", b"5"]).await;
        // Let the server register the waiter, then hang up without waiting for a reply.
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(blocked);
        tokio::time::sleep(Duration::from_millis(100)).await;

        let writer = connect_retry(addr).await;
        let mut writer = Framed::new(writer, RespDecoder::new());
        for cmd in [
            RespValue::Array(Some(
                [&b"ZADD"[..], b"dead-waiter", b"1", b"precious"]
                    .iter()
                    .map(|p| RespValue::BulkString(Some(Bytes::copy_from_slice(p))))
                    .collect(),
            )),
            RespValue::Array(Some(
                [&b"ZCARD"[..], b"dead-waiter"]
                    .iter()
                    .map(|p| RespValue::BulkString(Some(Bytes::copy_from_slice(p))))
                    .collect(),
            )),
        ] {
            writer.send(cmd).await.unwrap();
        }
        assert_eq!(next_reply(&mut writer).await, RespValue::Integer(1));
        assert_eq!(
            next_reply(&mut writer).await,
            RespValue::Integer(1),
            "element was popped by a waiter whose client had disconnected"
        );

        handle.abort();
    }

    /// Asks `CLIENT LIST` whether a connection from `addr` is still registered.
    async fn client_listed(
        conn: &mut Framed<tokio::net::TcpStream, RespDecoder>,
        addr: std::net::SocketAddr,
    ) -> bool {
        let parts: [&[u8]; 2] = [b"CLIENT", b"LIST"];
        conn.send(RespValue::Array(Some(
            parts
                .iter()
                .map(|p| RespValue::BulkString(Some(Bytes::copy_from_slice(p))))
                .collect(),
        )))
        .await
        .unwrap();
        match next_reply(conn).await {
            RespValue::BulkString(Some(body)) => {
                String::from_utf8_lossy(&body).contains(&format!("addr={addr} "))
            }
            other => panic!("unexpected CLIENT LIST reply: {other:?}"),
        }
    }

    /// Polls until `client_listed` equals `want`, or panics after `within`.
    async fn wait_until_listed(
        conn: &mut Framed<tokio::net::TcpStream, RespDecoder>,
        addr: std::net::SocketAddr,
        want: bool,
        within: Duration,
        what: &str,
    ) {
        let deadline = tokio::time::Instant::now() + within;
        while client_listed(conn, addr).await != want {
            assert!(tokio::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// A client that disconnects while blocked in `XREAD BLOCK` must be torn
    /// down promptly rather than lingering (with its stream waiter) until the
    /// block times out.
    #[tokio::test]
    async fn disconnected_xread_block_waiter_is_released() {
        let (addr, handle) = spawn_listener().await;

        let observer = connect_retry(addr).await;
        let mut observer = Framed::new(observer, RespDecoder::new());

        let mut blocked = connect_retry(addr).await;
        let blocked_addr = blocked.local_addr().unwrap();
        // Blocks for up to 5s; the assertions below allow far less.
        send_cmd(
            &mut blocked,
            &[b"XREAD", b"BLOCK", b"5000", b"STREAMS", b"dead-xread", b"$"],
        )
        .await;
        wait_until_listed(
            &mut observer,
            blocked_addr,
            true,
            Duration::from_secs(2),
            "blocked client never appeared in CLIENT LIST",
        )
        .await;
        // Let the server reach the blocking read and register its waiter.
        tokio::time::sleep(Duration::from_millis(100)).await;

        drop(blocked);
        wait_until_listed(
            &mut observer,
            blocked_addr,
            false,
            Duration::from_secs(2),
            "connection stayed open after the client disconnected mid-XREAD BLOCK",
        )
        .await;

        handle.abort();
    }

    #[tokio::test]
    async fn publish_with_no_subscribers_returns_zero() {
        let (addr, handle) = spawn_listener().await;
        let mut pub_conn = connect_retry(addr).await;
        send_cmd(&mut pub_conn, &[b"PUBLISH", b"ch", b"msg"]).await;
        let mut framed = Framed::new(pub_conn, RespDecoder::new());
        let reply = next_reply(&mut framed).await;
        assert_eq!(reply, RespValue::Integer(0));
        handle.abort();
    }

    #[tokio::test]
    async fn subscribe_and_receive_message() {
        let (addr, handle) = spawn_listener().await;

        // Subscriber.
        let sub_sock = connect_retry(addr).await;
        let mut sub = Framed::new(sub_sock, RespDecoder::new());

        // Publisher (separate connection).
        let mut pub_conn = connect_retry(addr).await;

        // Subscribe to "news".
        sub.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"news"))),
        ])))
        .await
        .unwrap();

        // Expect subscribe confirmation.
        let confirm = next_reply(&mut sub).await;
        match &confirm {
            RespValue::Array(Some(v)) => {
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"subscribe")))
                );
                assert_eq!(
                    v[1],
                    RespValue::BulkString(Some(Bytes::from_static(b"news")))
                );
                assert_eq!(v[2], RespValue::Integer(1));
            }
            _ => panic!("unexpected reply: {confirm:?}"),
        }

        // Publish.
        send_cmd(&mut pub_conn, &[b"PUBLISH", b"news", b"breaking"]).await;
        let mut pub_framed = Framed::new(pub_conn, RespDecoder::new());
        let pub_reply = next_reply(&mut pub_framed).await;
        assert_eq!(pub_reply, RespValue::Integer(1));

        // Subscriber receives the message.
        let msg = next_reply(&mut sub).await;
        match &msg {
            RespValue::Array(Some(v)) => {
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"message")))
                );
                assert_eq!(
                    v[1],
                    RespValue::BulkString(Some(Bytes::from_static(b"news")))
                );
                assert_eq!(
                    v[2],
                    RespValue::BulkString(Some(Bytes::from_static(b"breaking")))
                );
            }
            _ => panic!("unexpected message push: {msg:?}"),
        }

        handle.abort();
    }

    #[tokio::test]
    async fn psubscribe_receives_matching_message() {
        let (addr, handle) = spawn_listener().await;

        let sub_sock = connect_retry(addr).await;
        let mut sub = Framed::new(sub_sock, RespDecoder::new());
        let mut pub_conn = connect_retry(addr).await;

        // PSUBSCRIBE to "news.*".
        sub.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"PSUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"news.*"))),
        ])))
        .await
        .unwrap();

        let confirm = next_reply(&mut sub).await;
        match &confirm {
            RespValue::Array(Some(v)) => {
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"psubscribe")))
                );
                assert_eq!(
                    v[1],
                    RespValue::BulkString(Some(Bytes::from_static(b"news.*")))
                );
                assert_eq!(v[2], RespValue::Integer(1));
            }
            _ => panic!("unexpected: {confirm:?}"),
        }

        // Publish to "news.sports".
        send_cmd(&mut pub_conn, &[b"PUBLISH", b"news.sports", b"goal"]).await;
        let mut pf = Framed::new(pub_conn, RespDecoder::new());
        let pub_reply = next_reply(&mut pf).await;
        assert_eq!(pub_reply, RespValue::Integer(1));

        // Subscriber receives pmessage.
        let msg = next_reply(&mut sub).await;
        match &msg {
            RespValue::Array(Some(v)) => {
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"pmessage")))
                );
                assert_eq!(
                    v[1],
                    RespValue::BulkString(Some(Bytes::from_static(b"news.*")))
                );
                assert_eq!(
                    v[2],
                    RespValue::BulkString(Some(Bytes::from_static(b"news.sports")))
                );
                assert_eq!(
                    v[3],
                    RespValue::BulkString(Some(Bytes::from_static(b"goal")))
                );
            }
            _ => panic!("unexpected: {msg:?}"),
        }

        handle.abort();
    }

    #[tokio::test]
    async fn non_allowed_command_in_subscribe_mode_is_rejected() {
        let (addr, handle) = spawn_listener().await;
        let sub_sock = connect_retry(addr).await;
        let mut sub = Framed::new(sub_sock, RespDecoder::new());

        // Subscribe first.
        sub.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"ch"))),
        ])))
        .await
        .unwrap();
        next_reply(&mut sub).await; // consume subscribe confirmation

        // Try a disallowed command.
        sub.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"GET"))),
            RespValue::BulkString(Some(Bytes::from_static(b"key"))),
        ])))
        .await
        .unwrap();

        let reply = next_reply(&mut sub).await;
        match &reply {
            RespValue::Error(msg) => {
                assert!(
                    msg.as_ref().starts_with(b"ERR only"),
                    "got: {}",
                    String::from_utf8_lossy(msg)
                );
            }
            _ => panic!("expected error, got: {reply:?}"),
        }

        handle.abort();
    }

    #[tokio::test]
    async fn unsubscribe_no_args_removes_all_and_sends_frames() {
        let (addr, handle) = spawn_listener().await;
        let sub_sock = connect_retry(addr).await;
        let mut sub = Framed::new(sub_sock, RespDecoder::new());

        // Subscribe to two channels.
        sub.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"ch1"))),
            RespValue::BulkString(Some(Bytes::from_static(b"ch2"))),
        ])))
        .await
        .unwrap();
        next_reply(&mut sub).await; // ch1 confirm
        next_reply(&mut sub).await; // ch2 confirm

        // Unsubscribe with no args.
        sub.send(RespValue::Array(Some(vec![RespValue::BulkString(Some(
            Bytes::from_static(b"UNSUBSCRIBE"),
        ))])))
        .await
        .unwrap();

        // Should get two unsubscribe frames (order may vary, but counts must
        // be 1 then 0, or similar decrement pattern).
        let r1 = next_reply(&mut sub).await;
        let r2 = next_reply(&mut sub).await;

        let counts: Vec<i64> = [&r1, &r2]
            .iter()
            .map(|r| match r {
                RespValue::Array(Some(v)) => match &v[2] {
                    RespValue::Integer(n) => *n,
                    _ => panic!("expected integer"),
                },
                _ => panic!("expected array"),
            })
            .collect();
        // One frame with count 1, one with count 0.
        let mut sorted = counts.clone();
        sorted.sort();
        assert_eq!(sorted, vec![0, 1]);

        handle.abort();
    }

    #[tokio::test]
    async fn subscribe_mode_ping_works() {
        let (addr, handle) = spawn_listener().await;
        let sub_sock = connect_retry(addr).await;
        let mut sub = Framed::new(sub_sock, RespDecoder::new());

        sub.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"ch"))),
        ])))
        .await
        .unwrap();
        next_reply(&mut sub).await;

        // PING in subscribe mode.
        sub.send(RespValue::Array(Some(vec![RespValue::BulkString(Some(
            Bytes::from_static(b"PING"),
        ))])))
        .await
        .unwrap();

        let pong = next_reply(&mut sub).await;
        match &pong {
            RespValue::Array(Some(v)) => {
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"pong")))
                );
                // payload is empty
                assert_eq!(v[1], RespValue::BulkString(Some(Bytes::from_static(b""))));
            }
            _ => panic!("expected pong array, got {pong:?}"),
        }

        handle.abort();
    }

    #[tokio::test]
    async fn pubsub_channels_numsub_numpat_via_commands() {
        let (addr, handle) = spawn_listener().await;

        // Two subscribers.
        let sub1_sock = connect_retry(addr).await;
        let mut sub1 = Framed::new(sub1_sock, RespDecoder::new());
        let sub2_sock = connect_retry(addr).await;
        let mut sub2 = Framed::new(sub2_sock, RespDecoder::new());

        // A publisher/introspection connection.
        let mut ctrl = connect_retry(addr).await;

        // sub1 subscribes to "sports" and pattern "n*".
        sub1.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"sports"))),
        ])))
        .await
        .unwrap();
        next_reply(&mut sub1).await;

        sub1.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"PSUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"n*"))),
        ])))
        .await
        .unwrap();
        next_reply(&mut sub1).await;

        // sub2 subscribes to "sports".
        sub2.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"sports"))),
        ])))
        .await
        .unwrap();
        next_reply(&mut sub2).await;

        // Give the subscriptions a moment to propagate.
        tokio::time::sleep(Duration::from_millis(20)).await;

        // PUBSUB CHANNELS
        send_cmd(&mut ctrl, &[b"PUBSUB", b"CHANNELS"]).await;
        let mut cf = Framed::new(ctrl, RespDecoder::new());
        let ch_reply = next_reply(&mut cf).await;
        let ch_names: Vec<Bytes> = match &ch_reply {
            RespValue::Array(Some(v)) => v
                .iter()
                .filter_map(|r| match r {
                    RespValue::BulkString(Some(b)) => Some(b.clone()),
                    _ => None,
                })
                .collect(),
            _ => panic!("expected array, got {ch_reply:?}"),
        };
        assert!(ch_names.contains(&Bytes::from_static(b"sports")));

        // PUBSUB NUMSUB sports
        send_cmd(cf.get_mut(), &[b"PUBSUB", b"NUMSUB", b"sports"]).await;
        let ns_reply = next_reply(&mut cf).await;
        match &ns_reply {
            RespValue::Array(Some(v)) => {
                // [channel, count]
                assert_eq!(v.len(), 2);
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"sports")))
                );
                assert_eq!(v[1], RespValue::Integer(2));
            }
            _ => panic!("expected array, got {ns_reply:?}"),
        }

        // PUBSUB NUMPAT
        send_cmd(cf.get_mut(), &[b"PUBSUB", b"NUMPAT"]).await;
        let np_reply = next_reply(&mut cf).await;
        assert_eq!(np_reply, RespValue::Integer(1));

        handle.abort();
    }

    #[tokio::test]
    async fn multi_with_subscribe_command_aborts_transaction() {
        let (addr, handle) = spawn_listener().await;
        let conn_sock = connect_retry(addr).await;
        let mut conn = Framed::new(conn_sock, RespDecoder::new());

        // MULTI
        conn.send(RespValue::Array(Some(vec![RespValue::BulkString(Some(
            Bytes::from_static(b"MULTI"),
        ))])))
        .await
        .unwrap();
        let r = next_reply(&mut conn).await;
        assert_eq!(r, RespValue::SimpleString(Bytes::from_static(b"OK")));

        // Queue a SET (observable side-effect).
        conn.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SET"))),
            RespValue::BulkString(Some(Bytes::from_static(b"txkey"))),
            RespValue::BulkString(Some(Bytes::from_static(b"val"))),
        ])))
        .await
        .unwrap();
        let queued = next_reply(&mut conn).await;
        assert_eq!(
            queued,
            RespValue::SimpleString(Bytes::from_static(b"QUEUED"))
        );

        // Queue a SUBSCRIBE — must be rejected and dirty the tx.
        conn.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"ch"))),
        ])))
        .await
        .unwrap();
        let sub_err = next_reply(&mut conn).await;
        assert!(
            matches!(&sub_err, RespValue::Error(_)),
            "expected error, got {sub_err:?}"
        );

        // EXEC must return EXECABORT.
        conn.send(RespValue::Array(Some(vec![RespValue::BulkString(Some(
            Bytes::from_static(b"EXEC"),
        ))])))
        .await
        .unwrap();
        let exec_reply = next_reply(&mut conn).await;
        assert!(
            matches!(&exec_reply, RespValue::Error(msg) if msg.starts_with(b"EXECABORT")),
            "got {exec_reply:?}"
        );

        // Confirm SET did NOT execute.
        conn.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"GET"))),
            RespValue::BulkString(Some(Bytes::from_static(b"txkey"))),
        ])))
        .await
        .unwrap();
        let get = next_reply(&mut conn).await;
        assert_eq!(get, RespValue::BulkString(None));

        handle.abort();
    }

    #[tokio::test]
    async fn publish_counts_multiple_subscribers() {
        let (addr, handle) = spawn_listener().await;

        let sub1_sock = connect_retry(addr).await;
        let mut sub1 = Framed::new(sub1_sock, RespDecoder::new());
        let sub2_sock = connect_retry(addr).await;
        let mut sub2 = Framed::new(sub2_sock, RespDecoder::new());
        let mut pub_conn = connect_retry(addr).await;

        for sub in [&mut sub1, &mut sub2] {
            sub.send(RespValue::Array(Some(vec![
                RespValue::BulkString(Some(Bytes::from_static(b"SUBSCRIBE"))),
                RespValue::BulkString(Some(Bytes::from_static(b"shared"))),
            ])))
            .await
            .unwrap();
            next_reply(sub).await; // consume confirmation
        }

        tokio::time::sleep(Duration::from_millis(10)).await;

        send_cmd(&mut pub_conn, &[b"PUBLISH", b"shared", b"hi"]).await;
        let mut pf = Framed::new(pub_conn, RespDecoder::new());
        let pub_reply = next_reply(&mut pf).await;
        assert_eq!(pub_reply, RespValue::Integer(2));

        // Both subscribers receive the message.
        for sub in [&mut sub1, &mut sub2] {
            let msg = tokio::time::timeout(Duration::from_secs(2), FuturesStreamExt::next(sub))
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match &msg {
                RespValue::Array(Some(v)) => {
                    assert_eq!(
                        v[0],
                        RespValue::BulkString(Some(Bytes::from_static(b"message")))
                    );
                }
                _ => panic!("expected message push, got {msg:?}"),
            }
        }

        handle.abort();
    }

    #[tokio::test]
    async fn ssubscribe_and_spublish() {
        let (addr, handle) = spawn_listener().await;

        let sub_sock = connect_retry(addr).await;
        let mut sub = Framed::new(sub_sock, RespDecoder::new());
        let mut pub_conn = connect_retry(addr).await;

        // SSUBSCRIBE — treated as SUBSCRIBE for single-node invar.
        sub.send(RespValue::Array(Some(vec![
            RespValue::BulkString(Some(Bytes::from_static(b"SSUBSCRIBE"))),
            RespValue::BulkString(Some(Bytes::from_static(b"shardch"))),
        ])))
        .await
        .unwrap();

        let confirm = next_reply(&mut sub).await;
        match &confirm {
            RespValue::Array(Some(v)) => {
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"ssubscribe")))
                );
            }
            _ => panic!("expected ssubscribe frame, got {confirm:?}"),
        }

        // SPUBLISH — same path as PUBLISH for single-node.
        send_cmd(&mut pub_conn, &[b"SPUBLISH", b"shardch", b"payload"]).await;
        let mut pf = Framed::new(pub_conn, RespDecoder::new());
        let pub_reply = next_reply(&mut pf).await;
        assert_eq!(pub_reply, RespValue::Integer(1));

        let msg = next_reply(&mut sub).await;
        match &msg {
            RespValue::Array(Some(v)) => {
                assert_eq!(
                    v[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"message")))
                );
                assert_eq!(
                    v[1],
                    RespValue::BulkString(Some(Bytes::from_static(b"shardch")))
                );
            }
            _ => panic!("expected message, got {msg:?}"),
        }

        handle.abort();
    }

    // --- RESP3 negotiation (RFC 0002, step 2) ---

    /// Starts a listener on a free port and returns a raw client socket.
    async fn raw_client() -> tokio::net::TcpStream {
        let (listener, addr) = bind_free_port().await;
        tokio::spawn(RedisListener::new(addr, test_store()).serve_on(listener));
        connect_retry(addr).await
    }

    /// Sends `parts` and asserts the server's next bytes are exactly
    /// `expected`.
    async fn expect_bytes(c: &mut tokio::net::TcpStream, parts: &[&[u8]], expected: &[u8]) {
        use tokio::io::AsyncReadExt;
        send_cmd(c, parts).await;
        let mut got = vec![0u8; expected.len()];
        tokio::time::timeout(Duration::from_secs(5), c.read_exact(&mut got))
            .await
            .expect("timeout waiting for reply")
            .expect("read failed");
        assert_eq!(
            String::from_utf8_lossy(&got),
            String::from_utf8_lossy(expected)
        );
    }

    #[tokio::test]
    async fn connection_defaults_to_resp2() {
        let mut c = raw_client().await;
        expect_bytes(&mut c, &[b"GET", b"missing"], b"$-1\r\n").await;
    }

    #[tokio::test]
    async fn hello_3_reply_is_a_map_and_nulls_become_underscore() {
        use tokio::io::AsyncReadExt;
        let mut c = raw_client().await;
        send_cmd(&mut c, &[b"HELLO", b"3"]).await;
        let mut head = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(5), c.read_exact(&mut head))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&head, b"%7\r\n", "the reply to HELLO 3 is itself a map");
        // Drain the remainder of the map, then check a null.
        let mut rest = vec![0u8; 8192];
        let _ = tokio::time::timeout(Duration::from_millis(200), c.read(&mut rest)).await;
        expect_bytes(&mut c, &[b"GET", b"missing"], b"_\r\n").await;
    }

    #[tokio::test]
    async fn hello_2_after_hello_3_returns_to_resp2() {
        let c = raw_client().await;
        let mut framed = Framed::new(c, RespDecoder::new());
        framed.send(array_cmd(&[b"HELLO", b"3"])).await.unwrap();
        assert!(matches!(next_reply(&mut framed).await, RespValue::Map(_)));
        framed.send(array_cmd(&[b"GET", b"k"])).await.unwrap();
        assert_eq!(next_reply(&mut framed).await, RespValue::Null);

        framed.send(array_cmd(&[b"HELLO", b"2"])).await.unwrap();
        match next_reply(&mut framed).await {
            RespValue::Array(Some(items)) => {
                assert_eq!(items.len(), 14, "HELLO 2 replies with the flat array");
                assert_eq!(items[5], RespValue::Integer(2));
            }
            other => panic!("expected array, got {other:?}"),
        }
        framed.send(array_cmd(&[b"GET", b"k"])).await.unwrap();
        assert_eq!(next_reply(&mut framed).await, RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn hello_inside_multi_is_rejected_in_both_protocols() {
        for proto in [&b"2"[..], b"3"] {
            let mut c = raw_client().await;
            if proto == b"3" {
                let mut framed = Framed::new(c, RespDecoder::new());
                framed.send(array_cmd(&[b"HELLO", b"3"])).await.unwrap();
                next_reply(&mut framed).await;
                c = framed.into_inner();
            }
            let mut framed = Framed::new(c, RespDecoder::new());
            framed.send(array_cmd(&[b"MULTI"])).await.unwrap();
            next_reply(&mut framed).await;
            framed
                .send(array_cmd(&[b"HELLO", b"3", b"SETNAME", b"x"]))
                .await
                .unwrap();
            assert!(matches!(
                next_reply(&mut framed).await,
                RespValue::Error(e) if e.starts_with(b"Command not allowed inside a transaction")
            ));
            // The rejection dirties the transaction, like any refused command.
            framed.send(array_cmd(&[b"EXEC"])).await.unwrap();
            assert!(matches!(next_reply(&mut framed).await, RespValue::Error(_)));
            framed
                .send(array_cmd(&[b"CLIENT", b"GETNAME"]))
                .await
                .unwrap();
            let name = next_reply(&mut framed).await;
            assert!(
                matches!(name, RespValue::BulkString(None) | RespValue::Null),
                "HELLO inside MULTI must not apply SETNAME, got {name:?}"
            );
        }
    }

    #[tokio::test]
    async fn reset_returns_connection_to_resp2() {
        let c = raw_client().await;
        let mut framed = Framed::new(c, RespDecoder::new());
        framed.send(array_cmd(&[b"HELLO", b"3"])).await.unwrap();
        next_reply(&mut framed).await;
        framed.send(array_cmd(&[b"RESET"])).await.unwrap();
        assert_eq!(
            next_reply(&mut framed).await,
            RespValue::SimpleString(Bytes::from_static(b"RESET"))
        );
        framed.send(array_cmd(&[b"GET", b"k"])).await.unwrap();
        assert_eq!(next_reply(&mut framed).await, RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn subscribe_mode_restrictions_are_identical_under_resp3() {
        let mut errors = Vec::new();
        for resp3 in [false, true] {
            let c = raw_client().await;
            let mut framed = Framed::new(c, RespDecoder::new());
            if resp3 {
                framed.send(array_cmd(&[b"HELLO", b"3"])).await.unwrap();
                next_reply(&mut framed).await;
            }
            framed
                .send(array_cmd(&[b"SUBSCRIBE", b"ch"]))
                .await
                .unwrap();
            next_reply(&mut framed).await;
            framed.send(array_cmd(&[b"SET", b"a", b"b"])).await.unwrap();
            errors.push(next_reply(&mut framed).await);
            // RESET is allowed while subscribed and drops back to RESP2.
            framed.send(array_cmd(&[b"RESET"])).await.unwrap();
            assert_eq!(
                next_reply(&mut framed).await,
                RespValue::SimpleString(Bytes::from_static(b"RESET"))
            );
        }
        assert!(matches!(errors[0], RespValue::Error(_)));
        assert_eq!(errors[0], errors[1]);
    }

    /// `RESET` from subscribe mode must leave a usable, fully reset
    /// connection: no subscriptions left and no pending close.
    #[tokio::test]
    async fn reset_in_subscribe_mode_keeps_connection_open() {
        let (listener, addr) = bind_free_port().await;
        tokio::spawn(RedisListener::new(addr, test_store()).serve_on(listener));

        let mut sub = Framed::new(connect_retry(addr).await, RespDecoder::new());
        sub.send(array_cmd(&[b"SUBSCRIBE", b"ch"])).await.unwrap();
        next_reply(&mut sub).await;
        sub.send(array_cmd(&[b"RESET"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::SimpleString(Bytes::from_static(b"RESET"))
        );

        // Several ordinary commands in a row: the connection must survive all
        // of them, not just the first.
        for _ in 0..3 {
            sub.send(array_cmd(&[b"PING"])).await.unwrap();
            assert_eq!(
                next_reply(&mut sub).await,
                RespValue::SimpleString(Bytes::from_static(b"PONG")),
                "connection closed or misbehaving after RESET"
            );
        }

        // The subscription really is gone.
        let mut publisher = Framed::new(connect_retry(addr).await, RespDecoder::new());
        publisher
            .send(array_cmd(&[b"PUBLISH", b"ch", b"hi"]))
            .await
            .unwrap();
        assert_eq!(next_reply(&mut publisher).await, RespValue::Integer(0));
    }

    async fn resp3_pair() -> (
        Framed<tokio::net::TcpStream, RespDecoder>,
        Framed<tokio::net::TcpStream, RespDecoder>,
    ) {
        let (listener, addr) = bind_free_port().await;
        tokio::spawn(RedisListener::new(addr, test_store()).serve_on(listener));
        let mut sub = Framed::new(connect_retry(addr).await, RespDecoder::new());
        sub.send(array_cmd(&[b"HELLO", b"3"])).await.unwrap();
        next_reply(&mut sub).await;
        let publisher = Framed::new(connect_retry(addr).await, RespDecoder::new());
        (sub, publisher)
    }

    fn bulk(s: &'static [u8]) -> RespValue {
        RespValue::BulkString(Some(Bytes::from_static(s)))
    }

    #[tokio::test]
    async fn resp3_pubsub_frames_are_pushes() {
        let (mut sub, mut publisher) = resp3_pair().await;
        sub.send(array_cmd(&[b"SUBSCRIBE", b"ch"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::Push(vec![bulk(b"subscribe"), bulk(b"ch"), RespValue::Integer(1)])
        );
        sub.send(array_cmd(&[b"PSUBSCRIBE", b"p*"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::Push(vec![
                bulk(b"psubscribe"),
                bulk(b"p*"),
                RespValue::Integer(2)
            ])
        );

        publisher
            .send(array_cmd(&[b"PUBLISH", b"ch", b"hi"]))
            .await
            .unwrap();
        next_reply(&mut publisher).await;
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::Push(vec![bulk(b"message"), bulk(b"ch"), bulk(b"hi")])
        );
        publisher
            .send(array_cmd(&[b"PUBLISH", b"px", b"yo"]))
            .await
            .unwrap();
        next_reply(&mut publisher).await;
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::Push(vec![
                bulk(b"pmessage"),
                bulk(b"p*"),
                bulk(b"px"),
                bulk(b"yo")
            ])
        );

        sub.send(array_cmd(&[b"UNSUBSCRIBE", b"ch"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::Push(vec![
                bulk(b"unsubscribe"),
                bulk(b"ch"),
                RespValue::Integer(1)
            ])
        );
        sub.send(array_cmd(&[b"PUNSUBSCRIBE"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::Push(vec![
                bulk(b"punsubscribe"),
                bulk(b"p*"),
                RespValue::Integer(0)
            ])
        );
    }

    #[tokio::test]
    async fn resp3_unsubscribe_with_nothing_subscribed_is_a_null_push() {
        let (mut sub, _publisher) = resp3_pair().await;
        sub.send(array_cmd(&[b"UNSUBSCRIBE"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::Push(vec![
                bulk(b"unsubscribe"),
                RespValue::Null,
                RespValue::Integer(0)
            ])
        );
    }

    #[tokio::test]
    async fn subscribed_ping_differs_by_protocol() {
        let (mut sub, _publisher) = resp3_pair().await;
        sub.send(array_cmd(&[b"SUBSCRIBE", b"ch"])).await.unwrap();
        next_reply(&mut sub).await;
        sub.send(array_cmd(&[b"PING"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub).await,
            RespValue::SimpleString(Bytes::from_static(b"PONG"))
        );
        sub.send(array_cmd(&[b"PING", b"x"])).await.unwrap();
        assert_eq!(next_reply(&mut sub).await, bulk(b"x"));

        // RESP2 is unchanged.
        let c = raw_client().await;
        let mut sub2 = Framed::new(c, RespDecoder::new());
        sub2.send(array_cmd(&[b"SUBSCRIBE", b"ch"])).await.unwrap();
        next_reply(&mut sub2).await;
        sub2.send(array_cmd(&[b"PING"])).await.unwrap();
        assert_eq!(
            next_reply(&mut sub2).await,
            RespValue::Array(Some(vec![bulk(b"pong"), bulk(b"")]))
        );
    }

    #[tokio::test]
    async fn pubsub_numsub_is_a_map_in_resp3_and_flat_in_resp2() {
        let (mut c3, _p) = resp3_pair().await;
        c3.send(array_cmd(&[b"PUBSUB", b"NUMSUB", b"a", b"b"]))
            .await
            .unwrap();
        assert_eq!(
            next_reply(&mut c3).await,
            RespValue::Map(vec![
                (bulk(b"a"), RespValue::Integer(0)),
                (bulk(b"b"), RespValue::Integer(0)),
            ])
        );
        let mut c2 = Framed::new(raw_client().await, RespDecoder::new());
        c2.send(array_cmd(&[b"PUBSUB", b"NUMSUB", b"a"]))
            .await
            .unwrap();
        assert_eq!(
            next_reply(&mut c2).await,
            RespValue::Array(Some(vec![bulk(b"a"), RespValue::Integer(0)]))
        );
    }

    fn array_cmd(parts: &[&[u8]]) -> RespValue {
        RespValue::Array(Some(
            parts
                .iter()
                .map(|p| RespValue::BulkString(Some(Bytes::copy_from_slice(p))))
                .collect(),
        ))
    }
}
