//! `ANALYZE command [arg ...]` (RFC 0006): runs a command as if it had been
//! sent on its own, and replies `[reply, stats]`, where `stats` counts the
//! KV operations of every transaction the command opened.

use bytes::Bytes;

use crate::commands::dispatch_command;
use crate::common::session::AnalyzeStats;
use crate::common::Session;
use crate::resp::RespValue;

/// Commands `ANALYZE` refuses: transaction and connection control, which act
/// on the connection rather than run as one command, and admin commands,
/// which act on the store outside the command's transaction.
const REFUSED: &[&[u8]] = &[
    b"analyze",
    // Transactions.
    b"multi",
    b"exec",
    b"discard",
    b"watch",
    b"unwatch",
    // The connection.
    b"auth",
    b"client",
    b"hello",
    b"monitor",
    b"quit",
    b"reset",
    b"select",
    b"subscribe",
    b"psubscribe",
    b"ssubscribe",
    b"unsubscribe",
    b"punsubscribe",
    b"sunsubscribe",
    // Admin.
    b"bgsave",
    b"flushall",
    b"flushdb",
    b"module",
    b"psync",
    b"save",
    b"sync",
];

/// Runs `ANALYZE`. `args` includes the `ANALYZE` itself.
pub async fn analyze(session: &mut Session, args: &[Bytes]) -> Vec<RespValue> {
    if session.in_multi() {
        session.mark_dirty();
        return vec![error("Command not allowed inside a transaction".into())];
    }
    let Some(name) = args.get(1) else {
        return vec![error(
            "ERR wrong number of arguments for 'analyze' command".into(),
        )];
    };
    let name = name.to_ascii_lowercase();
    if REFUSED.contains(&name.as_slice()) {
        return vec![error(format!(
            "ERR ANALYZE does not support '{}'",
            String::from_utf8_lossy(&name)
        ))];
    }

    // Counting starts before the command is built: some commands (blocking
    // pops, scripts) keep the store to open transactions of their own.
    session.begin_analyze();
    let op = dispatch_command(session, &args[1..]);
    if op.abort_in_tx {
        // Rejected before running (unknown command, arity, syntax): the
        // plain error, as without ANALYZE.
        session.end_analyze();
        return vec![op.wire_op.reply(Ok(Box::new(())))];
    }
    session.enqueue_op(op);
    let replies = session.dispatch_pending_ops(false).await;
    let stats = session.end_analyze();
    let reply = replies
        .into_iter()
        .next()
        .unwrap_or_else(|| error("ERR ANALYZE: the command gave no reply".into()));
    vec![RespValue::Array(Some(vec![reply, stats_reply(&stats)]))]
}

fn error(message: String) -> RespValue {
    RespValue::Error(Bytes::from(message))
}

/// The stats as a map, in a fixed order. RESP2 gets name/value pairs.
fn stats_reply(stats: &AnalyzeStats) -> RespValue {
    let tx = &stats.tx;
    let fields = [
        ("keys_read", tx.keys_read),
        ("iterators", tx.iterators),
        ("keys_scanned", tx.keys_scanned),
        ("keys_written", tx.keys_written),
        ("keys_deleted", tx.keys_deleted),
        ("bytes_read", tx.bytes_read),
        ("bytes_written", tx.bytes_written),
        ("attempts", stats.attempts),
    ];
    RespValue::Map(
        fields
            .into_iter()
            .map(|(name, value)| {
                (
                    RespValue::BulkString(Some(Bytes::from_static(name.as_bytes()))),
                    RespValue::Integer(value as i64),
                )
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::commands::enqueue_command;
    use crate::common::{RedisStore, WatchRegistry};
    use crate::resp::Protocol;
    use crate::testutil::{resp2, test_session, test_store, wire};

    async fn run(session: &mut Session, args: &[&str]) -> RespValue {
        let args: Vec<Bytes> = args.iter().map(|a| Bytes::from(a.to_string())).collect();
        let mut replies = enqueue_command(session, &args).await;
        assert_eq!(replies.len(), 1, "{args:?}");
        replies.remove(0)
    }

    /// Runs `ANALYZE args`, and splits the reply into the command's reply and
    /// the stats by name.
    async fn analyze(session: &mut Session, args: &[&str]) -> (RespValue, Vec<(String, i64)>) {
        let mut full = vec!["ANALYZE"];
        full.extend_from_slice(args);
        match resp2(run(session, &full).await) {
            RespValue::Array(Some(mut parts)) if parts.len() == 2 => {
                let stats = match parts.pop() {
                    Some(RespValue::Array(Some(flat))) => flat
                        .chunks(2)
                        .map(|pair| match pair {
                            [RespValue::BulkString(Some(k)), RespValue::Integer(v)] => {
                                (String::from_utf8_lossy(k).into_owned(), *v)
                            }
                            other => panic!("bad stats pair {other:?}"),
                        })
                        .collect(),
                    other => panic!("bad stats {other:?}"),
                };
                (parts.pop().expect("reply"), stats)
            }
            other => panic!("expected [reply, stats] for {args:?}, got {other:?}"),
        }
    }

    fn stat(stats: &[(String, i64)], name: &str) -> i64 {
        stats
            .iter()
            .find(|(k, _)| k == name)
            .unwrap_or_else(|| panic!("no {name} in {stats:?}"))
            .1
    }

    fn bulk(s: &str) -> RespValue {
        RespValue::BulkString(Some(Bytes::from(s.to_string())))
    }

    #[tokio::test]
    async fn runs_the_command_and_reports_its_operations() {
        let mut s = test_session();
        run(&mut s, &["RPUSH", "l", "a", "b", "c"]).await;
        let (reply, stats) = analyze(&mut s, &["LPOP", "l"]).await;
        assert_eq!(reply, bulk("a"));
        let names: Vec<&str> = stats.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            names,
            [
                "keys_read",
                "iterators",
                "keys_scanned",
                "keys_written",
                "keys_deleted",
                "bytes_read",
                "bytes_written",
                "attempts"
            ]
        );
        assert!(stat(&stats, "keys_read") > 0);
        assert!(stat(&stats, "keys_written") > 0);
        assert!(stat(&stats, "bytes_written") > 0);
        assert_eq!(stat(&stats, "attempts"), 1);
        // The pop committed.
        assert_eq!(run(&mut s, &["LLEN", "l"]).await, RespValue::Integer(2));
        // Counting stops with ANALYZE: a read-only command reports no writes.
        let (reply, stats) = analyze(&mut s, &["LLEN", "l"]).await;
        assert_eq!(reply, RespValue::Integer(2));
        assert_eq!(stat(&stats, "keys_read"), 1);
        assert_eq!(stat(&stats, "keys_written"), 0);
    }

    #[tokio::test]
    async fn reply_shapes_on_each_protocol() {
        let mut s = test_session();
        run(&mut s, &["SET", "k", "v"]).await;
        let reply = run(&mut s, &["ANALYZE", "GET", "k"]).await;
        let resp2 = wire(Protocol::Resp2, reply.clone());
        let resp3 = wire(Protocol::Resp3, reply);
        assert!(
            resp2.starts_with("*2\r\n$1\r\nv\r\n*16\r\n$9\r\nkeys_read\r\n:1\r\n"),
            "{resp2:?}"
        );
        assert!(
            resp3.starts_with("*2\r\n$1\r\nv\r\n%8\r\n$9\r\nkeys_read\r\n:1\r\n"),
            "{resp3:?}"
        );
        assert!(resp3.ends_with("$8\r\nattempts\r\n:1\r\n"), "{resp3:?}");
    }

    #[tokio::test]
    async fn the_same_command_counts_the_same_on_both_backends() {
        let slate: Arc<dyn RedisStore> = Arc::new(kv::slate::SlateDb::in_memory().await.unwrap());
        let mut results = Vec::new();
        for store in [slate, test_store()] {
            let mut s = Session::new(store, Arc::new(WatchRegistry::new()));
            run(&mut s, &["RPUSH", "l", "a", "b", "c", "d"]).await;
            run(&mut s, &["SADD", "s", "a", "b", "c"]).await;
            run(&mut s, &["ZADD", "z", "1", "a", "2", "b"]).await;
            let mut stats = Vec::new();
            for cmd in [
                &["LREM", "l", "0", "b"][..],
                &["LRANGE", "l", "0", "-1"],
                &["SMEMBERS", "s"],
                &["ZRANGE", "z", "0", "0"],
                &["DEL", "l"],
            ] {
                stats.push(analyze(&mut s, cmd).await.1);
            }
            results.push(stats);
        }
        assert_eq!(results[0], results[1]);
    }

    #[tokio::test]
    async fn a_failing_command_reports_its_error_and_what_it_read() {
        let mut s = test_session();
        run(&mut s, &["SET", "k", "v"]).await;
        let (reply, stats) = analyze(&mut s, &["LPUSH", "k", "x"]).await;
        assert!(
            matches!(&reply, RespValue::Error(e) if e.starts_with(b"WRONGTYPE")),
            "{reply:?}"
        );
        assert!(stat(&stats, "keys_read") > 0);
        assert_eq!(run(&mut s, &["GET", "k"]).await, bulk("v"));
    }

    #[tokio::test]
    async fn rejected_and_refused_commands_get_a_plain_error() {
        let mut s = test_session();
        run(&mut s, &["SET", "k", "v"]).await;
        for (args, expected) in [
            (
                &["ANALYZE"][..],
                "ERR wrong number of arguments for 'analyze' command",
            ),
            (&["ANALYZE", "NOSUCH", "x"], "ERR unknown command 'nosuch'"),
            (
                &["ANALYZE", "GET"],
                "ERR wrong number of arguments for 'get' command",
            ),
            (
                &["ANALYZE", "FLUSHDB"],
                "ERR ANALYZE does not support 'flushdb'",
            ),
            (
                &["ANALYZE", "flushall"],
                "ERR ANALYZE does not support 'flushall'",
            ),
            (
                &["ANALYZE", "MULTI"],
                "ERR ANALYZE does not support 'multi'",
            ),
            (
                &["ANALYZE", "SELECT", "1"],
                "ERR ANALYZE does not support 'select'",
            ),
            (
                &["ANALYZE", "ANALYZE", "GET", "k"],
                "ERR ANALYZE does not support 'analyze'",
            ),
        ] {
            assert_eq!(
                run(&mut s, args).await,
                RespValue::Error(Bytes::from(expected)),
                "{args:?}"
            );
        }
        // Nothing ran.
        assert_eq!(run(&mut s, &["GET", "k"]).await, bulk("v"));
    }

    #[tokio::test]
    async fn analyze_inside_multi_aborts_the_transaction() {
        let mut s = test_session();
        run(&mut s, &["MULTI"]).await;
        assert!(matches!(
            run(&mut s, &["ANALYZE", "SET", "k", "v"]).await,
            RespValue::Error(_)
        ));
        assert!(matches!(
            run(&mut s, &["EXEC"]).await,
            RespValue::Error(e) if e.starts_with(b"EXECABORT")
        ));
        assert_eq!(
            run(&mut s, &["GET", "k"]).await,
            RespValue::BulkString(None)
        );
    }

    // Scripts call commands through `block_in_place`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_script_counts_every_call_it_makes() {
        let mut s = test_session();
        let (reply, stats) = analyze(
            &mut s,
            &[
                "EVAL",
                "redis.call('SET', KEYS[1], 'x'); redis.call('SET', KEYS[2], 'y'); \
                 return redis.call('GET', KEYS[1])",
                "2",
                "a",
                "b",
            ],
        )
        .await;
        assert_eq!(reply, bulk("x"));
        assert!(stat(&stats, "keys_written") >= 2, "{stats:?}");
        assert_eq!(run(&mut s, &["GET", "b"]).await, bulk("y"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_blocking_command_blocks_as_usual() {
        let store = test_store();
        let registry = Arc::new(WatchRegistry::new());
        let mut waiter = Session::new(store.clone(), registry.clone());
        let mut writer = Session::new(store, registry);
        let blocked =
            tokio::spawn(async move { analyze(&mut waiter, &["BZPOPMIN", "z", "5"]).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!blocked.is_finished(), "BZPOPMIN returned without blocking");
        run(&mut writer, &["ZADD", "z", "1", "m"]).await;
        let (reply, stats) = tokio::time::timeout(Duration::from_secs(5), blocked)
            .await
            .expect("woken")
            .expect("task");
        assert_eq!(
            reply,
            RespValue::Array(Some(vec![bulk("z"), bulk("m"), bulk("1")]))
        );
        // Its own attempt to pop, before blocking, read the empty key.
        assert!(stat(&stats, "keys_read") > 0, "{stats:?}");
        assert_eq!(stat(&stats, "attempts"), 1);
    }
}
