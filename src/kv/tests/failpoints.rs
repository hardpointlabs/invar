//! Store and SlateDB failpoints. Built only with the `failpoints` feature.
//! Failpoints are global to the process, so this is its own test binary and
//! every test holds the `fail` scenario lock while it runs.

use kv::failpoints::{configure, error_for, setup_from_env, FailpointStore};
use kv::kv::{AckLevel, Entry, Error, KeyValueStore, TxIsolation};
use kv::slate::SlateDb;

async fn put(store: &impl KeyValueStore, key: &[u8], value: &[u8]) -> Result<(), Error> {
    let tx = store.begin(true, TxIsolation::Snapshot).await?;
    tx.set(Entry::new(key.to_vec(), value.to_vec()))?;
    tx.commit().await.map(|_| ())
}

async fn get(store: &impl KeyValueStore, key: &[u8]) -> Option<Vec<u8>> {
    let tx = store.begin(false, TxIsolation::Snapshot).await.expect("begin");
    let value = tx.get(key).await.ok().map(|item| item.value().to_vec());
    tx.discard();
    value
}

#[test]
fn return_arguments_name_the_injected_error() {
    assert_eq!(error_for(Some("conflict")), Error::Conflict);
    assert_eq!(error_for(Some("timeout")), Error::Timeout);
    assert_eq!(error_for(Some("closed")), Error::DbClosed);
    assert_eq!(error_for(Some("fenced")), Error::Fenced);
    assert_eq!(error_for(Some("anything")), Error::Undefined);
    assert_eq!(error_for(None), Error::Undefined);
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_before_discards_and_commit_after_keeps_the_write() {
    let _scenario = setup_from_env();
    let store = FailpointStore::new(SlateDb::in_memory().await.expect("open"));

    configure("kv.tx.commit.before", "1*return(conflict)").unwrap();
    assert_eq!(put(&store, b"a", b"1").await, Err(Error::Conflict));
    assert_eq!(get(&store, b"a").await, None);

    configure("kv.tx.commit.after", "1*return(timeout)").unwrap();
    assert_eq!(put(&store, b"b", b"2").await, Err(Error::Timeout));
    assert_eq!(get(&store, b"b").await, Some(b"2".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn slate_commit_applied_fails_after_the_write_is_applied() {
    let _scenario = setup_from_env();
    let store = SlateDb::in_memory().await.expect("open");

    configure("slate.commit.applied", "1*return(timeout)").unwrap();
    assert_eq!(put(&store, b"k", b"v").await, Err(Error::Timeout));
    assert_eq!(get(&store, b"k").await, Some(b"v".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn slate_wait_durable_timeout_fails_a_durable_commit() {
    let _scenario = setup_from_env();
    let store = SlateDb::in_memory().await.expect("open");
    store.set_ack_level(AckLevel::Durable);

    configure("slate.wait_durable", "1*return(timeout)").unwrap();
    assert_eq!(put(&store, b"k", b"v").await, Err(Error::Timeout));
    // The outcome of a timed-out durable commit is unknown, but here the write
    // was applied before the wait failed.
    assert_eq!(get(&store, b"k").await, Some(b"v".to_vec()));
    assert_eq!(put(&store, b"k2", b"v2").await, Ok(()));
}
