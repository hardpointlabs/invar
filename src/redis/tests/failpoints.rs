//! Failpoints in the Redis layer and at the store boundary, driven end to end
//! over RESP. Built only with the `failpoints` feature. Failpoints are global
//! to the process, so this is its own test binary and every test holds the
//! `fail` scenario lock while it runs.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use kv::failpoints::{configure, setup_from_env, FailpointStore};
use kv::fjall::FjallDb;
use redis::{RedisListener, RedisStore, RespDecoder, RespValue};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

type Client = Framed<TcpStream, RespDecoder>;

/// Starts a listener over a fresh Fjall store behind the failpoint layer.
async fn start() -> (Client, tokio::task::JoinHandle<std::io::Result<()>>) {
    let dir = tempfile::tempdir().expect("tempdir").keep();
    let store: Arc<dyn RedisStore> =
        Arc::new(FailpointStore::new(FjallDb::temporary(&dir).expect("fjall")));
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let handle = tokio::spawn(RedisListener::new(addr, store).serve());
    for _ in 0..100 {
        if let Ok(stream) = TcpStream::connect(addr).await {
            return (Framed::new(stream, RespDecoder::new()), handle);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("listener never came up on {addr}");
}

async fn cmd(client: &mut Client, parts: &[&str]) -> RespValue {
    let args = parts
        .iter()
        .map(|p| RespValue::BulkString(Some(Bytes::copy_from_slice(p.as_bytes()))))
        .collect();
    client.send(RespValue::Array(Some(args))).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), client.next())
        .await
        .expect("timed out waiting for a reply")
        .expect("connection closed")
        .expect("decode error")
}

fn error_text(reply: &RespValue) -> String {
    match reply {
        RespValue::Error(msg) => String::from_utf8_lossy(msg).into_owned(),
        other => panic!("expected an error reply, got {other:?}"),
    }
}

fn bulk(value: &str) -> RespValue {
    RespValue::BulkString(Some(Bytes::copy_from_slice(value.as_bytes())))
}

fn ok() -> RespValue {
    RespValue::SimpleString(Bytes::from_static(b"OK"))
}

#[tokio::test(flavor = "multi_thread")]
async fn command_failpoint_rejects_the_command_without_running_it() {
    let _scenario = setup_from_env();
    let (mut c, server) = start().await;
    configure("redis.command", "1*return(test)").unwrap();

    let reply = cmd(&mut c, &["SET", "k", "v"]).await;
    assert_eq!(error_text(&reply), "ERR injected failure at redis.command: test");
    assert_eq!(cmd(&mut c, &["GET", "k"]).await, RespValue::BulkString(None));
    server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_before_failpoint_discards_the_write() {
    let _scenario = setup_from_env();
    let (mut c, server) = start().await;
    configure("redis.commit.before", "1*return").unwrap();

    let reply = cmd(&mut c, &["SET", "k", "v"]).await;
    assert_eq!(error_text(&reply), "ERR injected failure at redis.commit.before");
    assert_eq!(cmd(&mut c, &["GET", "k"]).await, RespValue::BulkString(None));
    server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_after_failpoint_reports_an_error_for_a_committed_write() {
    let _scenario = setup_from_env();
    let (mut c, server) = start().await;
    configure("redis.commit.after", "1*return").unwrap();

    let reply = cmd(&mut c, &["SET", "k", "v"]).await;
    assert_eq!(error_text(&reply), "ERR injected failure at redis.commit.after");
    assert_eq!(cmd(&mut c, &["GET", "k"]).await, bulk("v"));
    server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn script_call_failpoint_fails_the_call_before_its_command_runs() {
    let _scenario = setup_from_env();
    let (mut c, server) = start().await;
    configure("redis.script.call", "1*return").unwrap();

    let reply = cmd(&mut c, &["EVAL", "return redis.call('SET', 's', 'x')", "0"]).await;
    let text = error_text(&reply);
    assert!(text.contains("injected failure at redis.script.call"), "{text}");
    assert_eq!(cmd(&mut c, &["GET", "s"]).await, RespValue::BulkString(None));
    server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn injected_commit_conflict_is_retried() {
    let _scenario = setup_from_env();
    let (mut c, server) = start().await;
    configure("kv.tx.commit.before", "2*return(conflict)").unwrap();

    assert_eq!(cmd(&mut c, &["SET", "k", "v"]).await, ok());
    assert_eq!(cmd(&mut c, &["GET", "k"]).await, bulk("v"));
    server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_timeout_after_apply_leaves_the_write_in_place() {
    let _scenario = setup_from_env();
    let (mut c, server) = start().await;
    configure("kv.tx.commit.after", "1*return(timeout)").unwrap();

    let reply = cmd(&mut c, &["SET", "k", "v"]).await;
    assert!(error_text(&reply).contains("Timeout"), "{reply:?}");
    assert_eq!(cmd(&mut c, &["GET", "k"]).await, bulk("v"));
    server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn begin_failure_is_an_error_reply() {
    let _scenario = setup_from_env();
    let (mut c, server) = start().await;
    configure("kv.begin", "1*return(closed)").unwrap();

    let reply = cmd(&mut c, &["SET", "k", "v"]).await;
    assert_eq!(error_text(&reply), "ERR Closed");
    assert_eq!(cmd(&mut c, &["SET", "k", "v"]).await, ok());
    server.abort();
}
