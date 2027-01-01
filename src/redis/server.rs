//! Server-level commands that answer "server level" queries without touching
//! the key-value store: `INFO`, `HELLO`, `CLIENT` and friends.
//!
//! Port of the Go `redis/server` package. Their purpose is to let third-party
//! clients (and libraries such as BullMQ) probe this daemon's capabilities, so
//! the responses favour compatibility over exhaustiveness.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Instant;

use crate::common::op::{DbError, DbResult, DefaultWire, NoOp, QueuedOp, WireOp};
use crate::common::session::{ClientState, Session};
use crate::common::DbOp;
use crate::resp::{Protocol, RespValue};
use crate::{conn, RedisStore};
use bytes::Bytes;
use kv::kv::{BoxFuture, Tx};

/// The Redis wire-protocol version Invar claims compatibility with. Reported
/// in INFO so client libraries gate their behaviour on it; must be a valid
/// semver string.
pub const REDIS_VERSION: &str = "6.2.0";

/// Default TCP port reported by INFO until the listener records its real
/// bind address.
const DEFAULT_TCP_PORT: i64 = 6379;

static SERVER_START: LazyLock<Instant> = LazyLock::new(Instant::now);

/// 20 random bytes, hex-encoded, generated once at startup.
static RUN_ID: LazyLock<String> = LazyLock::new(|| {
    let mut b = [0u8; 20];
    rand::rand_core::Rng::fill_bytes(&mut rand::rng(), &mut b);
    hex_encode(&b)
});

static TCP_PORT: AtomicI64 = AtomicI64::new(DEFAULT_TCP_PORT);
static CONNECTED_CLIENTS: AtomicI64 = AtomicI64::new(0);
static TOTAL_CONNECTIONS_RECEIVED: AtomicI64 = AtomicI64::new(0);

/// Records the listen address so INFO can report the real TCP port.
pub fn set_addr(addr: SocketAddr) {
    TCP_PORT.store(addr.port() as i64, Ordering::Relaxed);
}

/// Sets the port reported by INFO; 0 when not listening on TCP.
pub fn set_tcp_port(port: i64) {
    TCP_PORT.store(port, Ordering::Relaxed);
}

/// Must be called for every accepted connection.
pub fn conn_opened() {
    TOTAL_CONNECTIONS_RECEIVED.fetch_add(1, Ordering::Relaxed);
    CONNECTED_CLIENTS.fetch_add(1, Ordering::Relaxed);
}

/// Must be called for every closed connection.
pub fn conn_closed() {
    CONNECTED_CLIENTS.fetch_sub(1, Ordering::Relaxed);
}

/// A snapshot of a live client connection, kept in the process-wide registry
/// so `CLIENT LIST` can enumerate every connected peer (BullMQ uses this to
/// discover workers / queue-event clients by `CLIENT SETNAME` name).
#[derive(Clone)]
struct ClientEntry {
    id: u64,
    name: String,
    lib_name: String,
    lib_ver: String,
    db: i32,
    addr: String,
    laddr: String,
    resp: i64,
    /// Shared with the connection's session, so it survives the entry being
    /// replaced by [`sync_client_entry`].
    state: Arc<ClientState>,
}

static CLIENT_REGISTRY: LazyLock<Mutex<Vec<ClientEntry>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

fn snapshot_entry(session: &Session) -> ClientEntry {
    let addr = session
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|| "127.0.0.1:0".to_string());
    // Without a known local address (a Unix socket, or a session built
    // without a socket) `laddr` repeats `addr`, as it always used to.
    let laddr = session
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|| addr.clone());
    ClientEntry {
        id: session.id(),
        name: session.client_name().to_string(),
        lib_name: session.lib_name().to_string(),
        lib_ver: session.lib_ver().to_string(),
        db: session.current_db(),
        addr,
        laddr,
        resp: resp_version(session.protocol()),
        state: session.client_state(),
    }
}

/// The RESP version number for `protocol`, as `HELLO` and `CLIENT LIST` report it.
fn resp_version(protocol: Protocol) -> i64 {
    match protocol {
        Protocol::Resp2 => 2,
        Protocol::Resp3 => 3,
    }
}

/// RAII handle whose destructor removes the session from the registry when the
/// connection closes.
pub struct ClientGuard {
    id: u64,
}

/// Registers a live connection in the process-wide client registry.
pub fn register_session(session: &Session) -> ClientGuard {
    let entry = snapshot_entry(session);
    {
        let mut reg = CLIENT_REGISTRY.lock().unwrap();
        match reg.iter_mut().find(|e| e.id == entry.id) {
            Some(slot) => *slot = entry,
            None => reg.push(entry),
        }
    }
    ClientGuard { id: session.id() }
}

fn unregister_session(id: u64) {
    CLIENT_REGISTRY.lock().unwrap().retain(|e| e.id != id);
}

impl Drop for ClientGuard {
    fn drop(&mut self) {
        unregister_session(self.id);
    }
}

/// Refreshes a registered session's registry entry from the session. Call it
/// after any command that changes what `CLIENT LIST` reports (`HELLO`,
/// `CLIENT SETNAME`, `CLIENT SETINFO`, `RESET`). A session that was never
/// registered (no live connection) is left out.
pub fn sync_client_entry(session: &Session) {
    let entry = snapshot_entry(session);
    if let Some(slot) = CLIENT_REGISTRY
        .lock()
        .unwrap()
        .iter_mut()
        .find(|e| e.id == entry.id)
    {
        *slot = entry;
    }
}

/// Answers the `INFO` command. Values that would require global
/// instrumentation are reported as plausible constants; the fields that
/// third-party libraries actually rely on (redis_version, maxmemory_policy,
/// loading) are accurate.
pub fn info() -> QueuedOp {
    QueuedOp {
        db_op: Box::new(NoOp),
        wire_op: Box::new(FixedReply {
            reply: RespValue::BulkString(Some(Bytes::from(info_string()))),
        }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: None,
    }
}

struct SaveOp {
    store: Arc<dyn RedisStore>,
}

impl DbOp for SaveOp {
    fn run<'a>(&'a self, _tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            self.store.sync().await?;
            Ok(Box::new(()) as DbResult)
        })
    }
}

pub fn save(session: &Session) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(SaveOp {
            store: session.store(),
        }),
        wire_op: Box::new(DefaultWire),
        is_mutating: false,
        allowed_in_tx: false,
        abort_in_tx: false,
        keys: None,
    }
}

struct FlushAllOp {
    store: Arc<dyn RedisStore>,
}

impl DbOp for FlushAllOp {
    fn run<'a>(&'a self, _tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            self.store.destroy().await?;
            Ok(Box::new(()) as DbResult)
        })
    }
}

pub fn flushall(session: &Session) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(FlushAllOp {
            store: session.store(),
        }),
        wire_op: Box::new(DefaultWire),
        is_mutating: false,
        allowed_in_tx: false,
        abort_in_tx: false,
        keys: None,
    }
}

struct FlushDbOp {
    store: Arc<dyn RedisStore>,
    prefix: Bytes,
    private_prefix: Bytes,
    /// Elements of values that record a namespace live under `+<db>:`.
    namespace_prefix: Bytes,
}

impl DbOp for FlushDbOp {
    fn run<'a>(&'a self, _tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            self.store.drop_prefix(self.prefix.as_ref()).await?;
            self.store.drop_prefix(self.private_prefix.as_ref()).await?;
            self.store
                .drop_prefix(self.namespace_prefix.as_ref())
                .await?;
            Ok(Box::new(()) as DbResult)
        })
    }
}

pub fn flushdb(session: &Session) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(FlushDbOp {
            store: session.store(),
            prefix: Bytes::from(session.prefix()),
            private_prefix: Bytes::from(session.private_prefix()),
            namespace_prefix: Bytes::from([b"+".as_slice(), &session.prefix()].concat()),
        }),
        wire_op: Box::new(DefaultWire),
        is_mutating: false,
        allowed_in_tx: false,
        abort_in_tx: false,
        keys: None,
    }
}

/// Builds the raw INFO payload.
fn info_string() -> String {
    let mut b = String::new();

    b.push_str("# Server\r\n");
    b.push_str(&format!("redis_version:{REDIS_VERSION}\r\n"));
    b.push_str(&format!("invar_version:{}\r\n", conn::VERSION));
    b.push_str("redis_git_sha1:00000000\r\n");
    b.push_str("redis_git_dirty:0\r\n");
    b.push_str("redis_build_id:0000000000000000\r\n");
    b.push_str("redis_mode:standalone\r\n");
    b.push_str(&format!(
        "os:{} {}\r\n",
        std::env::consts::OS,
        std::env::consts::ARCH
    ));
    b.push_str("arch_bits:64\r\n");
    b.push_str("multiplexing_api:epoll\r\n");
    b.push_str(&format!("process_id:{}\r\n", std::process::id()));
    b.push_str(&format!("run_id:{}\r\n", RUN_ID.as_str()));
    b.push_str(&format!(
        "tcp_port:{}\r\n",
        TCP_PORT.load(Ordering::Relaxed)
    ));
    b.push_str(&format!(
        "uptime_in_seconds:{}\r\n",
        SERVER_START.elapsed().as_secs()
    ));
    b.push_str(&format!(
        "uptime_in_days:{}\r\n",
        SERVER_START.elapsed().as_secs() / 86400
    ));
    b.push_str("hz:10\r\n");
    b.push_str("configured_hz:10\r\n");
    b.push_str("lru_clock:0\r\n");
    b.push_str("executable:invar\r\n");
    b.push_str("config_file:\r\n");
    b.push_str("io_threads_active:0\r\n");

    b.push_str("\r\n# Clients\r\n");
    b.push_str(&format!(
        "connected_clients:{}\r\n",
        CONNECTED_CLIENTS.load(Ordering::Relaxed)
    ));
    b.push_str("cluster_connections:0\r\n");
    b.push_str("maxclients:10000\r\n");
    b.push_str("client_recent_max_input_buffer:0\r\n");
    b.push_str("client_recent_max_output_buffer:0\r\n");
    b.push_str("blocked_clients:0\r\n");
    b.push_str("tracking_clients:0\r\n");
    b.push_str("pubsub_clients:0\r\n");
    b.push_str("watching_clients:0\r\n");
    b.push_str("clients_in_timeout_table:0\r\n");
    b.push_str("total_watched_keys:0\r\n");
    b.push_str("total_blocking_keys:0\r\n");
    b.push_str("total_blocking_keys_on_nokey:0\r\n");

    b.push_str("\r\n# Memory\r\n");
    b.push_str("used_memory:0\r\n");
    b.push_str("used_memory_human:0B\r\n");
    b.push_str("used_memory_rss:0\r\n");
    b.push_str("used_memory_peak:0\r\n");
    b.push_str("used_memory_peak_human:0B\r\n");
    b.push_str("used_memory_lua:0\r\n");
    b.push_str("maxmemory:0\r\n");
    b.push_str("maxmemory_human:0B\r\n");
    b.push_str("maxmemory_policy:noeviction\r\n");
    b.push_str("mem_fragmentation_ratio:1.00\r\n");
    b.push_str("mem_allocator:libc\r\n");

    b.push_str("\r\n# Persistence\r\n");
    b.push_str("loading:0\r\n");
    b.push_str("async_loading:0\r\n");
    b.push_str("rdb_changes_since_last_save:0\r\n");
    b.push_str("rdb_bgsave_in_progress:0\r\n");
    b.push_str(&format!(
        "rdb_last_save_time:{}\r\n",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    ));
    b.push_str("rdb_last_bgsave_status:ok\r\n");
    b.push_str("rdb_last_bgsave_time_sec:0\r\n");
    b.push_str("rdb_current_bgsave_time_sec:-1\r\n");
    b.push_str("rdb_saves:0\r\n");
    b.push_str("aof_enabled:0\r\n");
    b.push_str("aof_rewrite_in_progress:0\r\n");
    b.push_str("aof_rewrite_scheduled:0\r\n");
    b.push_str("aof_last_rewrite_time_sec:-1\r\n");
    b.push_str("aof_current_rewrite_time_sec:-1\r\n");
    b.push_str("aof_last_bgrewrite_status:ok\r\n");
    b.push_str("aof_rewrites:0\r\n");

    b.push_str("\r\n# Stats\r\n");
    b.push_str(&format!(
        "total_connections_received:{}\r\n",
        TOTAL_CONNECTIONS_RECEIVED.load(Ordering::Relaxed)
    ));
    b.push_str("total_commands_processed:0\r\n");
    b.push_str("instantaneous_ops_per_sec:0\r\n");
    b.push_str("total_net_input_bytes:0\r\n");
    b.push_str("total_net_output_bytes:0\r\n");
    b.push_str("rejected_connections:0\r\n");
    b.push_str("sync_full:0\r\n");
    b.push_str("sync_partial_ok:0\r\n");
    b.push_str("sync_partial_err:0\r\n");
    b.push_str("expired_keys:0\r\n");
    b.push_str("evicted_keys:0\r\n");
    b.push_str("keyspace_hits:0\r\n");
    b.push_str("keyspace_misses:0\r\n");
    b.push_str("pubsub_channels:0\r\n");
    b.push_str("pubsub_patterns:0\r\n");
    b.push_str("latest_fork_usec:0\r\n");
    b.push_str("total_forks:0\r\n");

    b.push_str("\r\n# Replication\r\n");
    b.push_str("role:master\r\n");
    b.push_str("connected_slaves:0\r\n");
    b.push_str("master_failover_state:no-failover\r\n");
    b.push_str(&format!("master_replid:{}\r\n", RUN_ID.as_str()));
    b.push_str("master_replid2:0000000000000000000000000000000000000000\r\n");
    b.push_str("master_repl_offset:0\r\n");
    b.push_str("second_repl_offset:-1\r\n");
    b.push_str("repl_backlog_active:0\r\n");
    b.push_str("repl_backlog_size:1048576\r\n");
    b.push_str("repl_backlog_first_byte_offset:0\r\n");
    b.push_str("repl_backlog_histlen:0\r\n");

    b.push_str("\r\n# CPU\r\n");
    b.push_str("used_cpu_sys:0.000000\r\n");
    b.push_str("used_cpu_user:0.000000\r\n");
    b.push_str("used_cpu_sys_children:0.000000\r\n");
    b.push_str("used_cpu_user_children:0.000000\r\n");
    b.push_str("used_cpu_sys_main_thread:0.000000\r\n");
    b.push_str("used_cpu_user_main_thread:0.000000\r\n");

    b.push_str("\r\n# Modules\r\n");

    b.push_str("\r\n# Cluster\r\n");
    b.push_str("cluster_enabled:0\r\n");

    b.push_str("\r\n# Keyspace\r\n");

    b
}

/// Negotiates the RESP protocol version: `HELLO 2` selects RESP2 and `HELLO 3`
/// selects RESP3. Any other version is refused with a NOPROTO error. A bare
/// `HELLO` replies in the current protocol without changing it. The new
/// protocol takes effect for the reply to this very command: the listener
/// syncs it onto the codec before sending.
pub fn hello(session: &mut Session, args: &[Bytes]) -> QueuedOp {
    // `HELLO` changes session state, so it is refused inside `MULTI` (in
    // either protocol) before it can touch anything. The transaction guard in
    // `enqueue_command` turns `allowed_in_tx: false` into the error reply and
    // dirties the transaction.
    let allowed_in_tx = !session.in_multi();
    let reply = if allowed_in_tx {
        hello_reply(session, args)
    } else {
        RespValue::Null
    };
    QueuedOp {
        db_op: Box::new(NoOp),
        wire_op: Box::new(FixedReply { reply }),
        is_mutating: false,
        allowed_in_tx,
        abort_in_tx: false,
        keys: None,
    }
}

fn hello_reply(session: &mut Session, args: &[Bytes]) -> RespValue {
    // A bare `HELLO` reports the current protocol without changing it.
    let mut proto = resp_version(session.protocol());
    let mut setname = None;
    let mut rest = &args[1..];
    while let Some(token) = rest.first() {
        let token_upper: Vec<u8> = token.iter().map(u8::to_ascii_uppercase).collect();
        match token_upper.as_slice() {
            b"AUTH" => {
                // Invar has no authentication configured; accept and ignore
                // the supplied credentials so client handshakes do not fail.
                if rest.len() < 3 {
                    return err("ERR wrong number of arguments for 'hello' command");
                }
                rest = &rest[3..];
            }
            b"SETNAME" => {
                if rest.len() < 2 {
                    return err("ERR wrong number of arguments for 'hello' command");
                }
                setname = Some(String::from_utf8_lossy(&rest[1]).into_owned());
                rest = &rest[2..];
            }
            _ => {
                let Ok(v) = std::str::from_utf8(token).unwrap_or("").parse::<i64>() else {
                    return err("ERR syntax error in 'hello' command");
                };
                proto = v;
                rest = &rest[1..];
            }
        }
    }
    let protocol = match proto {
        2 => Protocol::Resp2,
        3 => Protocol::Resp3,
        _ => {
            return RespValue::Error(Bytes::from_static(b"NOPROTO unsupported protocol version"));
        }
    };
    // Only apply anything once the whole command has validated, so a refused
    // `HELLO` leaves the session untouched.
    if let Some(name) = setname {
        session.set_client_name(name);
    }
    session.set_protocol(protocol);
    sync_client_entry(session);

    let bulk = |s: &'static [u8]| RespValue::BulkString(Some(Bytes::from_static(s)));
    let id = session.id().to_string();
    RespValue::Map(vec![
        (bulk(b"server"), bulk(b"redis")),
        (
            bulk(b"version"),
            RespValue::BulkString(Some(Bytes::from(conn::VERSION))),
        ),
        (bulk(b"proto"), RespValue::Integer(proto)),
        (bulk(b"id"), RespValue::BulkString(Some(Bytes::from(id)))),
        (bulk(b"mode"), bulk(b"standalone")),
        (bulk(b"role"), bulk(b"master")),
        (bulk(b"modules"), RespValue::Array(Some(Vec::new()))),
    ])
}

/// Implements the `CLIENT` subcommand family: per-connection bookkeeping that
/// does not touch the key-value store.
pub fn client(session: &mut Session, args: &[Bytes]) -> QueuedOp {
    let wire_op: Box<dyn WireOp> = match args.get(1) {
        Some(sub) if sub.eq_ignore_ascii_case(b"kill") => Box::new(KillWire {
            filter: parse_kill(&args[2..]),
            self_id: session.id(),
        }),
        _ => Box::new(FixedReply {
            reply: client_reply(session, args),
        }),
    };
    QueuedOp {
        db_op: Box::new(NoOp),
        wire_op,
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: None,
    }
}

fn client_reply(session: &mut Session, args: &[Bytes]) -> RespValue {
    if args.len() < 2 {
        return err("ERR wrong number of arguments for 'client' command");
    }
    let sub: Vec<u8> = args[1].iter().map(u8::to_ascii_lowercase).collect();
    match sub.as_slice() {
        b"id" => RespValue::Integer(session.id() as i64),
        b"info" => RespValue::BulkString(Some(Bytes::from(client_info_string(session)))),
        b"list" => RespValue::BulkString(Some(Bytes::from(client_list_string()))),
        b"setname" => {
            if args.len() != 3 {
                return err("ERR wrong number of arguments for 'client|setname' command");
            }
            let name = String::from_utf8_lossy(&args[2]).into_owned();
            if name.contains([' ', '\n', '\r']) {
                return RespValue::Error(Bytes::from_static(
                    b"ERR Client names cannot contain spaces, newlines or special characters.",
                ));
            }
            session.set_client_name(name);
            sync_client_entry(session);
            RespValue::SimpleString(Bytes::from_static(b"OK"))
        }
        b"getname" => {
            let name = session.client_name();
            if name.is_empty() {
                RespValue::BulkString(None)
            } else {
                RespValue::BulkString(Some(Bytes::copy_from_slice(name.as_bytes())))
            }
        }
        b"setinfo" => {
            if args.len() != 4 {
                return err("ERR wrong number of arguments for 'client|setinfo' command");
            }
            let attr: Vec<u8> = args[2].iter().map(u8::to_ascii_uppercase).collect();
            match attr.as_slice() {
                b"LIB-NAME" => {
                    session.set_lib_name(String::from_utf8_lossy(&args[3]).into_owned());
                    sync_client_entry(session);
                    RespValue::SimpleString(Bytes::from_static(b"OK"))
                }
                b"LIB-VER" => {
                    session.set_lib_ver(String::from_utf8_lossy(&args[3]).into_owned());
                    sync_client_entry(session);
                    RespValue::SimpleString(Bytes::from_static(b"OK"))
                }
                _ => RespValue::Error(Bytes::from(format!(
                    "ERR Unrecognized option '{}'",
                    String::from_utf8_lossy(&args[2])
                ))),
            }
        }
        b"getinfo" => {
            if args.len() != 3 {
                return err("ERR wrong number of arguments for 'client|getinfo' command");
            }
            let attr: Vec<u8> = args[2].iter().map(u8::to_ascii_uppercase).collect();
            match attr.as_slice() {
                b"LIB-NAME" => RespValue::BulkString(Some(Bytes::copy_from_slice(
                    session.lib_name().as_bytes(),
                ))),
                b"LIB-VER" => RespValue::BulkString(Some(Bytes::copy_from_slice(
                    session.lib_ver().as_bytes(),
                ))),
                _ => RespValue::Error(Bytes::from(format!(
                    "ERR Unrecognized option '{}'",
                    String::from_utf8_lossy(&args[2])
                ))),
            }
        }
        _ => RespValue::Error(Bytes::from(format!(
            "ERR unknown subcommand '{}'. Try CLIENT HELP.",
            String::from_utf8_lossy(&args[1])
        ))),
    }
}

/// Builds the `CLIENT INFO`/`CLIENT LIST` payload for the current connection.
fn client_info_string(session: &Session) -> String {
    render_client_info(&snapshot_entry(session))
}

/// Builds the `CLIENT LIST` payload: one newline-terminated info line per live
/// connection (matching Redis, where `CLIENT LIST` enumerates every client).
fn client_list_string() -> String {
    let entries = CLIENT_REGISTRY.lock().unwrap().clone();
    let mut out = String::new();
    for entry in entries {
        out.push_str(&render_client_info(&entry));
        out.push('\n');
    }
    out
}

fn render_client_info(entry: &ClientEntry) -> String {
    let ClientEntry {
        id,
        name,
        lib_name,
        lib_ver,
        db,
        addr,
        laddr,
        resp,
        state,
    } = entry;
    let age = state.age_secs();
    let idle = state.idle_secs();
    let flags = if state.is_subscribed() {
        "P"
    } else if state.is_blocked() {
        "b"
    } else {
        "N"
    };
    let cmd = state.last_cmd();
    format!(
        "id={id} addr={addr} laddr={laddr} fd=-1 name={name} \
         age={age} idle={idle} flags={flags} db={db} sub=0 psub=0 ssub=0 multi=-1 watch=0 \
         qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 tot-mem=0 redir=-1 resp={resp} user=default \
         lib-name={lib_name} lib-ver={lib_ver} tot-net-in=0 tot-net-out=0 events=r cmd={cmd}",
    )
}

/// Which connections a `CLIENT KILL` closes. Every filter given must match.
#[derive(Debug, Default, PartialEq)]
struct KillFilter {
    id: Option<u64>,
    addr: Option<String>,
    laddr: Option<String>,
    /// `Some(true)` for `TYPE pubsub`, `Some(false)` for `TYPE normal`.
    pubsub: Option<bool>,
    /// Set by `TYPE master`/`slave`/`replica`: Invar has no replication
    /// links, so nothing matches.
    match_none: bool,
    /// Leave the calling connection alone.
    skip_me: bool,
    /// The old `CLIENT KILL addr:port` form, which replies `OK` or an error
    /// rather than a count.
    legacy: bool,
}

/// Parses the arguments after `CLIENT KILL`, with the error replies of Redis
/// 7.0.
fn parse_kill(args: &[Bytes]) -> Result<KillFilter, RespValue> {
    match args {
        [] => {
            return Err(err(
                "ERR wrong number of arguments for 'client|kill' command",
            ))
        }
        [addr] => {
            return Ok(KillFilter {
                addr: Some(String::from_utf8_lossy(addr).into_owned()),
                legacy: true,
                ..KillFilter::default()
            })
        }
        _ => {}
    }
    let mut filter = KillFilter {
        skip_me: true,
        ..KillFilter::default()
    };
    let mut rest = args;
    while let [option, value, tail @ ..] = rest {
        let value_str = String::from_utf8_lossy(value);
        match option.to_ascii_lowercase().as_slice() {
            b"id" => match value_str.parse::<i64>() {
                Ok(id) if id > 0 => filter.id = Some(id as u64),
                _ => return Err(err("ERR client-id should be greater than 0")),
            },
            b"type" => match value.to_ascii_lowercase().as_slice() {
                b"normal" => filter.pubsub = Some(false),
                b"pubsub" => filter.pubsub = Some(true),
                b"master" | b"slave" | b"replica" => filter.match_none = true,
                _ => {
                    return Err(RespValue::Error(Bytes::from(format!(
                        "ERR Unknown client type '{value_str}'"
                    ))))
                }
            },
            b"addr" => filter.addr = Some(value_str.into_owned()),
            b"laddr" => filter.laddr = Some(value_str.into_owned()),
            // Invar has no ACL users besides `default`, which every
            // connection is.
            b"user" => {
                if value_str != "default" {
                    return Err(RespValue::Error(Bytes::from(format!(
                        "ERR No such user '{value_str}'"
                    ))));
                }
            }
            b"skipme" => match value.to_ascii_lowercase().as_slice() {
                b"yes" => filter.skip_me = true,
                b"no" => filter.skip_me = false,
                _ => return Err(err("ERR syntax error")),
            },
            _ => return Err(err("ERR syntax error")),
        }
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(err("ERR syntax error"));
    }
    Ok(filter)
}

/// Asks every connection matching `filter` to close, and returns how many
/// matched. A connection closes once any command it is running finishes, or
/// straight away if it is idle, subscribed or blocked waiting on a writer.
fn kill_clients(filter: &KillFilter, self_id: u64) -> i64 {
    if filter.match_none {
        return 0;
    }
    let entries = CLIENT_REGISTRY.lock().unwrap().clone();
    let mut killed = 0;
    for entry in entries {
        let matches = filter.id.is_none_or(|id| id == entry.id)
            && filter.addr.as_ref().is_none_or(|a| *a == entry.addr)
            && filter.laddr.as_ref().is_none_or(|a| *a == entry.laddr)
            && filter
                .pubsub
                .is_none_or(|pubsub| pubsub == entry.state.is_subscribed())
            && !(filter.skip_me && entry.id == self_id)
            // A connection already on its way out isn't counted again.
            && !entry.state.is_killed();
        if matches && entry.state.kill() {
            killed += 1;
        }
    }
    killed
}

/// `CLIENT KILL`. The connections are closed when the reply is built, which
/// inside `MULTI` is at `EXEC`, after the transaction has committed.
struct KillWire {
    filter: Result<KillFilter, RespValue>,
    self_id: u64,
}

impl WireOp for KillWire {
    fn reply(&self, _result: Result<DbResult, DbError>) -> RespValue {
        let filter = match &self.filter {
            Ok(filter) => filter,
            Err(reply) => return reply.clone(),
        };
        let killed = kill_clients(filter, self.self_id);
        if !filter.legacy {
            RespValue::Integer(killed)
        } else if killed > 0 {
            RespValue::SimpleString(Bytes::from_static(b"OK"))
        } else {
            err("ERR No such client")
        }
    }
}

/// A wire-only op that replies a value computed at enqueue time.
struct FixedReply {
    reply: RespValue,
}

impl WireOp for FixedReply {
    fn reply(&self, _result: Result<DbResult, DbError>) -> RespValue {
        self.reply.clone()
    }
}

fn err(msg: &str) -> RespValue {
    RespValue::Error(Bytes::copy_from_slice(msg.as_bytes()))
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::test_session;

    fn cmd(args: &[&'static [u8]]) -> Vec<Bytes> {
        args.iter().map(|a| Bytes::from_static(a)).collect()
    }

    fn exec(op: QueuedOp) -> RespValue {
        let result: Result<DbResult, DbError> = Ok(Box::new(()));
        op.wire_op.reply(result)
    }

    #[test]
    fn info_reports_key_fields() {
        let reply = info_string();
        for want in [
            "# Server",
            "redis_version:6.2.0",
            "redis_mode:standalone",
            "maxmemory_policy:noeviction",
            "loading:0",
            "role:master",
            "# Keyspace",
        ] {
            assert!(reply.contains(want), "INFO output missing {want:?}");
        }
        assert!(reply.contains("invar_version:"), "missing invar_version");
        assert!(reply.starts_with("# Server\r\n"));
    }

    #[test]
    fn hello_no_args_replies_resp2_map() {
        let mut session = test_session();
        let reply = exec(hello(&mut session, &cmd(&[b"HELLO"])));
        let mut reply = reply;
        crate::resp::downgrade_to_resp2(&mut reply);
        match &reply {
            RespValue::Array(Some(items)) => {
                assert_eq!(items.len(), 14);
                assert_eq!(
                    items[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"server")))
                );
                assert_eq!(
                    items[1],
                    RespValue::BulkString(Some(Bytes::from_static(b"redis")))
                );
                assert_eq!(
                    items[4],
                    RespValue::BulkString(Some(Bytes::from_static(b"proto")))
                );
                assert_eq!(items[5], RespValue::Integer(2));
                assert_eq!(
                    items[6],
                    RespValue::BulkString(Some(Bytes::from_static(b"id")))
                );
                assert_eq!(
                    items[7],
                    RespValue::BulkString(Some(Bytes::from(session.id().to_string())))
                );
                assert_eq!(
                    items[12],
                    RespValue::BulkString(Some(Bytes::from_static(b"modules")))
                );
                assert_eq!(items[13], RespValue::Array(Some(Vec::new())));
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[test]
    fn refused_hello_applies_nothing() {
        let mut session = test_session();
        session.set_client_name("keep".into());
        let reply = exec(hello(
            &mut session,
            &cmd(&[b"HELLO", b"4", b"SETNAME", b"new"]),
        ));
        assert_eq!(
            reply,
            RespValue::Error(Bytes::from_static(b"NOPROTO unsupported protocol version"))
        );
        assert_eq!(session.protocol(), Protocol::Resp2);
        assert_eq!(
            session.client_name(),
            "keep",
            "refused HELLO must not apply SETNAME"
        );
    }

    #[test]
    fn hello_3_replies_map_and_sets_protocol() {
        let mut session = test_session();
        let reply = exec(hello(&mut session, &cmd(&[b"HELLO", b"3"])));
        assert_eq!(session.protocol(), Protocol::Resp3);
        match &reply {
            RespValue::Map(pairs) => {
                assert_eq!(pairs.len(), 7);
                let get = |k: &'static [u8]| {
                    pairs
                        .iter()
                        .find(|(key, _)| *key == RespValue::BulkString(Some(Bytes::from_static(k))))
                        .map(|(_, v)| v.clone())
                        .unwrap()
                };
                assert_eq!(get(b"proto"), RespValue::Integer(3));
                assert_eq!(get(b"modules"), RespValue::Array(Some(Vec::new())));
            }
            other => panic!("expected map, got {other:?}"),
        }
    }

    #[test]
    fn hello_2_returns_to_resp2_and_bare_hello_keeps_protocol() {
        let mut session = test_session();
        exec(hello(&mut session, &cmd(&[b"HELLO", b"3"])));

        let reply = exec(hello(&mut session, &cmd(&[b"HELLO"])));
        assert_eq!(session.protocol(), Protocol::Resp3);
        assert!(matches!(&reply, RespValue::Map(p) if p[2].1 == RespValue::Integer(3)));

        let reply = exec(hello(&mut session, &cmd(&[b"HELLO", b"2"])));
        assert_eq!(session.protocol(), Protocol::Resp2);
        assert!(matches!(&reply, RespValue::Map(p) if p[2].1 == RespValue::Integer(2)));
    }

    #[test]
    fn hello_unknown_version_is_noproto() {
        let mut session = test_session();
        for v in [&b"4"[..], b"1", b"0"] {
            let reply = exec(hello(&mut session, &cmd(&[b"HELLO", v])));
            assert!(matches!(&reply, RespValue::Error(e) if e.starts_with(b"NOPROTO")));
        }
        assert_eq!(session.protocol(), Protocol::Resp2);
    }

    #[test]
    fn hello_in_multi_is_not_allowed_and_does_not_mutate() {
        let mut session = test_session();
        session.enter_multi();
        let op = hello(&mut session, &cmd(&[b"HELLO", b"3", b"SETNAME", b"queued"]));
        assert!(!op.allowed_in_tx);
        assert_eq!(session.protocol(), Protocol::Resp2);
        assert_eq!(session.client_name(), "");
    }

    #[test]
    fn hello_sets_name_and_ignores_auth() {
        let mut session = test_session();
        let reply = exec(hello(
            &mut session,
            &cmd(&[
                b"HELLO",
                b"2",
                b"AUTH",
                b"default",
                b"pw",
                b"SETNAME",
                b"bull:conn",
            ]),
        ));
        assert_eq!(session.client_name(), "bull:conn");
        match &reply {
            RespValue::Map(pairs) => assert_eq!(pairs[2].1, RespValue::Integer(2)),
            other => panic!("expected map, got {other:?}"),
        }
    }

    /// `CLIENT LIST` must show what `HELLO` set: the name and the protocol.
    #[test]
    fn hello_updates_client_list_entry() {
        let mut session = test_session();
        let _guard = register_session(&session);
        exec(hello(
            &mut session,
            &cmd(&[b"HELLO", b"3", b"SETNAME", b"via-hello"]),
        ));
        let list = client_list_string();
        let line = list
            .lines()
            .find(|l| l.starts_with(&format!("id={} ", session.id())))
            .unwrap_or_else(|| panic!("no entry for this session in {list:?}"));
        assert!(line.contains(" name=via-hello "), "got {line:?}");
        assert!(line.contains(" resp=3 "), "got {line:?}");
    }

    #[test]
    fn client_setname_getname() {
        let mut session = test_session();
        let reply = exec(client(
            &mut session,
            &cmd(&[b"CLIENT", b"SETNAME", b"worker-1"]),
        ));
        assert_eq!(reply, RespValue::SimpleString(Bytes::from_static(b"OK")));

        let reply = exec(client(&mut session, &cmd(&[b"CLIENT", b"GETNAME"])));
        assert_eq!(
            reply,
            RespValue::BulkString(Some(Bytes::from_static(b"worker-1")))
        );
    }

    #[test]
    fn client_getname_unset_is_null() {
        let mut session = test_session();
        let reply = exec(client(&mut session, &cmd(&[b"CLIENT", b"GETNAME"])));
        assert_eq!(reply, RespValue::BulkString(None));
    }

    #[test]
    fn client_setinfo_getinfo() {
        let mut session = test_session();
        let reply = exec(client(
            &mut session,
            &cmd(&[b"CLIENT", b"SETINFO", b"LIB-NAME", b"ioredis"]),
        ));
        assert_eq!(reply, RespValue::SimpleString(Bytes::from_static(b"OK")));
        let reply = exec(client(
            &mut session,
            &cmd(&[b"CLIENT", b"SETINFO", b"LIB-VER", b"6.0.0"]),
        ));
        assert_eq!(reply, RespValue::SimpleString(Bytes::from_static(b"OK")));
        assert_eq!(session.lib_name(), "ioredis");
        assert_eq!(session.lib_ver(), "6.0.0");

        let reply = exec(client(
            &mut session,
            &cmd(&[b"CLIENT", b"GETINFO", b"LIB-VER"]),
        ));
        assert_eq!(
            reply,
            RespValue::BulkString(Some(Bytes::from_static(b"6.0.0")))
        );
    }

    #[test]
    fn client_id() {
        let mut session = test_session();
        let reply = exec(client(&mut session, &cmd(&[b"CLIENT", b"ID"])));
        assert_eq!(reply, RespValue::Integer(session.id() as i64));
    }

    #[test]
    fn client_info_contains_bookkeeping_fields() {
        let mut session = test_session();
        session.set_client_name("conn-1".into());
        session.set_lib_name("ioredis".into());
        session.set_lib_ver("6.0.0".into());
        let reply = exec(client(&mut session, &cmd(&[b"CLIENT", b"INFO"])));
        match &reply {
            RespValue::BulkString(Some(info)) => {
                let info = String::from_utf8_lossy(info).to_string();
                assert!(info.starts_with("id="), "got {info:?}");
                for want in ["name=conn-1", "lib-name=ioredis", "lib-ver=6.0.0", "db=0"] {
                    assert!(
                        info.contains(want),
                        "CLIENT INFO missing {want:?} in {info:?}"
                    );
                }
            }
            other => panic!("expected bulk, got {other:?}"),
        }
    }

    #[test]
    fn client_setname_rejects_spaces() {
        let mut session = test_session();
        let reply = exec(client(
            &mut session,
            &cmd(&[b"CLIENT", b"SETNAME", b"bad name"]),
        ));
        assert!(
            matches!(&reply, RespValue::Error(_)),
            "SETNAME with spaces should error, got {reply:?}"
        );
    }

    #[test]
    fn client_wrong_arity_and_unknown_subcommand() {
        let mut session = test_session();
        let reply = exec(client(&mut session, &cmd(&[b"CLIENT"])));
        assert_eq!(
            reply,
            RespValue::Error(Bytes::from_static(
                b"ERR wrong number of arguments for 'client' command"
            ))
        );

        let reply = exec(client(&mut session, &cmd(&[b"CLIENT", b"bogus"])));
        assert!(
            matches!(&reply, RespValue::Error(e) if e.starts_with(b"ERR unknown subcommand 'bogus'")),
            "got {reply:?}"
        );
    }
}
