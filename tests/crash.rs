//! Crash tests: a crash loses only the most recent writes.
//!
//! Each case starts a docdb server in a child process, on a store kept in a
//! temporary directory, with a crash point armed through `FAILPOINTS` (see
//! `src/kv/failpoints.rs`). The parent inserts documents over the wire until
//! the child dies, at the crash point or, if it never gets there, by a kill.
//! Then it reopens the store and checks what survived:
//!
//! * nothing survives that wasn't sent;
//! * if write X was acknowledged before write Y was sent, and Y survived,
//!   then X survived: the survivors are a prefix of the writes, in every
//!   order the client could observe, with no hole;
//! * at `AckLevel::Durable`, or if the client asked for it with its write
//!   concern, every acknowledged write survived;
//! * insertion numbers: none is 0 or repeats, each client's increase with
//!   the order it inserted in, the counter's high-water mark is above them
//!   all, and a new insert takes a number above them all.
//!
//! With one client that means the survivors are exactly writes `0..k`.
//!
//! Transactions are crashed too: a client that lost the reply to its commit
//! sends it again to the next process, whose answer must say whether the
//! transaction's writes are there, all of them or none.
//!
//! Every case sets `document.insertion.block_size` small, so that the
//! insertion number counter reserves a block every few inserts.
//!
//! The child is this test binary run again, with `INVAR_CRASH_CHILD` set,
//! running only `crash_child`. Built only with the `failpoints` feature:
//!
//! ```sh
//! cargo test --features failpoints --test crash
//! ```
#![cfg(feature = "failpoints")]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bson::{doc, Bson, Document};
use docdb::namespace::Namespace;
use document::{Collection, NoInsertionNumbers, ScanSpec, StoreInsertionNumbers};
use kv::fjall::FjallDb;
use kv::kv::{AckLevel, KeyValueStore, TxIsolation};
use kv::slate::SlateDb;

/// Set in the child: `<backend> <ack level> <directory>`.
const CHILD: &str = "INVAR_CRASH_CHILD";
const DB: &str = "crash";
const COLLECTION: &str = "c";
/// Reserve insertion numbers 5 at a time, rather than 4096.
const BLOCK_SIZE: &str = "document.insertion.block_size=return(5)";
/// Each client's `_id`s start at `client * ID_STRIDE`.
const ID_STRIDE: i64 = 1_000_000;
/// What acknowledges a write: the store's level, or for "journaled" a
/// buffered store and `writeConcern: {j: true}`.
const ACK_LEVELS: [&str; 3] = ["buffered", "durable", "journaled"];

#[derive(Clone, Copy, Debug)]
enum Backend {
    Fjall,
    Slate,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Backend::Fjall => "fjall",
            Backend::Slate => "slate",
        }
    }

    fn parse(s: &str) -> Self {
        match s {
            "fjall" => Backend::Fjall,
            "slate" => Backend::Slate,
            other => panic!("unknown backend {other}"),
        }
    }
}

async fn open(backend: Backend, dir: &Path) -> Arc<dyn KeyValueStore> {
    match backend {
        Backend::Fjall => Arc::new(FjallDb::open(dir.join("fjall")).expect("open fjall")),
        Backend::Slate => Arc::new(
            SlateDb::on_local_dir(dir)
                .await
                .expect("open slatedb on a local directory"),
        ),
    }
}

/// The child: serves docdb on the store until a crash point kills it. Does
/// nothing in an ordinary test run.
#[test]
fn crash_child() {
    let Ok(spec) = std::env::var(CHILD) else {
        return;
    };
    let mut parts = spec.splitn(3, ' ');
    let backend = Backend::parse(parts.next().unwrap());
    let ack = match parts.next().unwrap() {
        "durable" => AckLevel::Durable,
        _ => AckLevel::Buffered,
    };
    let dir = std::path::PathBuf::from(parts.next().unwrap());

    let _failpoints = kv::failpoints::fail::FailScenario::setup();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let store = open(backend, &dir).await;
        store.set_ack_level(ack);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        println!("PORT {}", addr.port());
        docdb::DocDbListener::new(addr, store)
            .serve_on(listener)
            .await
            .unwrap();
    });
}

/// Starts the child and returns it with the port it listens on.
fn start_child(backend: Backend, ack: &str, dir: &Path, failpoints: &str) -> (Child, u16) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["crash_child", "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, format!("{} {ack} {}", backend.name(), dir.display()))
        .env("FAILPOINTS", failpoints)
        // Durable acknowledgements wait for a WAL flush; keep them short.
        // Those a write concern asks for must not depend on it.
        .env(
            "SLATEDB_FLUSH_INTERVAL",
            if ack == "journaled" { "60s" } else { "5ms" },
        )
        .env("RUST_LOG", "error")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();
    let port = loop {
        let line = lines
            .next()
            .expect("child exited before listening")
            .unwrap();
        // libtest's "test crash_child ... " comes first on the same line.
        if let Some((_, port)) = line.split_once("PORT ") {
            break port.trim().parse().unwrap();
        }
    };
    // Keep draining stdout so the child never blocks on a full pipe.
    std::thread::spawn(move || for _ in lines {});
    (child, port)
}

/// A MongoDB wire protocol client that sends `OP_MSG`s, one at a time.
struct Client {
    stream: TcpStream,
    next_id: i32,
}

impl Client {
    fn connect(port: u16) -> Self {
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        Client { stream, next_id: 1 }
    }

    /// Sends `body` and reads the reply, or fails if the connection drops.
    fn command(&mut self, body: &Document) -> std::io::Result<Document> {
        let mut bytes = Vec::new();
        body.to_writer(&mut bytes).unwrap();
        let mut msg = Vec::with_capacity(21 + bytes.len());
        msg.extend_from_slice(&((21 + bytes.len()) as i32).to_le_bytes());
        msg.extend_from_slice(&self.next_id.to_le_bytes());
        msg.extend_from_slice(&0i32.to_le_bytes()); // responseTo
        msg.extend_from_slice(&2013i32.to_le_bytes()); // OP_MSG
        msg.extend_from_slice(&0u32.to_le_bytes()); // flagBits
        msg.push(0); // a body section
        msg.extend_from_slice(&bytes);
        self.next_id += 1;
        self.stream.write_all(&msg)?;

        let mut len = [0u8; 4];
        self.stream.read_exact(&mut len)?;
        let mut rest = vec![0u8; i32::from_le_bytes(len) as usize - 4];
        self.stream.read_exact(&mut rest)?;
        // header (12 left), flagBits (4), section kind (1), then the body
        Document::from_reader(&rest[17..]).map_err(std::io::Error::other)
    }
}

/// One write, as the client saw it.
#[derive(Debug, Clone, Copy)]
struct Write_ {
    sent_at: u64,
    acked_at: Option<u64>,
}

/// Runs `clients` writers, each inserting up to `per_client` documents one at
/// a time, until the connection drops. Returns every write sent, by `_id`.
/// `acks` counts the acknowledgements, across clients.
fn write_until_crash(
    port: u16,
    ack: &str,
    clients: i64,
    per_client: i64,
    acks: Arc<AtomicU64>,
) -> BTreeMap<i64, Write_> {
    let journaled = ack == "journaled";
    let clock = Arc::new(AtomicU64::new(0));
    // Every client connects before any writes, so none finds the child gone.
    let connected: Vec<_> = (0..clients).map(|_| Client::connect(port)).collect();
    let handles: Vec<_> = connected
        .into_iter()
        .zip(0..)
        .map(|(mut client, c)| {
            let clock = clock.clone();
            let acks = acks.clone();
            std::thread::spawn(move || {
                let mut writes = BTreeMap::new();
                for seq in 0..per_client {
                    let id = c * ID_STRIDE + seq;
                    let sent_at = clock.fetch_add(1, Ordering::SeqCst);
                    writes.insert(
                        id,
                        Write_ {
                            sent_at,
                            acked_at: None,
                        },
                    );
                    let reply = client.command(&doc! {
                        "insert": COLLECTION,
                        "documents": [{ "_id": id, "seq": seq }],
                        "writeConcern": { "j": journaled },
                        "$db": DB,
                    });
                    match reply {
                        Ok(r)
                            if matches!(r.get_i32("n"), Ok(1))
                                && !r.contains_key("writeConcernError") =>
                        {
                            let acked_at = clock.fetch_add(1, Ordering::SeqCst);
                            writes.get_mut(&id).unwrap().acked_at = Some(acked_at);
                            acks.fetch_add(1, Ordering::SeqCst);
                        }
                        // Refused (the store failed): not acknowledged; go on.
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
                writes
            })
        })
        .collect();
    handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect()
}

/// What a reopened store holds.
struct Recovered {
    /// The insertion number of every document in the collection, by `_id`.
    survivors: BTreeMap<i64, u64>,
    /// The insertion number counter's high-water mark, if it has one.
    mark: Option<u64>,
    /// The insertion number a new insert takes, after reopening.
    next_insert: u64,
}

async fn recover(backend: Backend, dir: &Path) -> Recovered {
    let store = open(backend, dir).await;
    let keyspace = Namespace::new(DB, COLLECTION).unwrap().keyspace();
    let tx = store.begin(false, TxIsolation::Snapshot).await.unwrap();
    let collection = Collection::open(keyspace.clone(), Arc::new(NoInsertionNumbers));
    let mut scan = collection
        .scan(&*tx, ScanSpec { start_after: None })
        .await
        .unwrap();
    let mut survivors = BTreeMap::new();
    while let Some(stored) = scan.next().await.unwrap() {
        match stored.doc.get("_id") {
            Some(Bson::Int64(id)) => survivors.insert(*id, stored.insertion),
            other => panic!("unexpected _id {other:?}"),
        };
    }
    scan.close().await.unwrap();
    let mark = match tx.get(docdb::namespace::INSERTION_COUNTER_KEY).await {
        Ok(item) => Some(document::insertion::decode_mark(item.value()).unwrap()),
        Err(kv::kv::Error::KeyNotFound) => None,
        Err(e) => panic!("{e}"),
    };
    tx.discard();

    // As docdb numbers inserts.
    let numbers = StoreInsertionNumbers::new(
        store.clone(),
        docdb::namespace::INSERTION_COUNTER_KEY.to_vec(),
    );
    let collection = Collection::open(keyspace, Arc::new(numbers));
    let tx = store.begin(true, TxIsolation::Snapshot).await.unwrap();
    let id = document::DocumentId::from(&b"after the crash"[..]);
    let next_insert = collection
        .insert(&*tx, &id, doc! {})
        .await
        .unwrap()
        .insertion;
    tx.commit().await.unwrap();
    store.close().await.unwrap();
    Recovered {
        survivors,
        mark,
        next_insert,
    }
}

/// How a case crashes the child.
#[derive(Clone, Debug)]
enum Crash {
    /// At the fail points armed by this `FAILPOINTS`.
    At(String),
    /// By SIGKILL, from outside, once this many writes have been acknowledged,
    /// while the clients go on writing.
    KillAfterAcks(u64),
}

/// One crash: starts the child, writes until it dies, and checks what
/// survived.
fn crash_once(backend: Backend, ack: &str, crash: &Crash, clients: i64, per_client: i64) {
    let what = format!("{} ack={ack} {crash:?} clients={clients}", backend.name());
    let dir = tempfile::tempdir().unwrap();
    let failpoints = match crash {
        Crash::At(failpoints) => format!("{BLOCK_SIZE};{failpoints}"),
        Crash::KillAfterAcks(_) => BLOCK_SIZE.to_string(),
    };
    let (child, port) = start_child(backend, ack, dir.path(), &failpoints);
    let child = Arc::new(Mutex::new(child));
    let acks = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let killer = match *crash {
        Crash::KillAfterAcks(n) => {
            let (child, acks, done) = (child.clone(), acks.clone(), done.clone());
            Some(std::thread::spawn(move || {
                while acks.load(Ordering::SeqCst) < n && !done.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_micros(200));
                }
                let _ = child.lock().unwrap().kill();
            }))
        }
        Crash::At(_) => None,
    };
    let writes = write_until_crash(port, ack, clients, per_client, acks);
    done.store(true, Ordering::SeqCst);
    if let Some(killer) = killer {
        killer.join().unwrap();
    }
    let status = {
        let mut child = child.lock().unwrap();
        // A crash point that was never reached: crash it here, once every
        // write has been sent.
        let _ = child.kill();
        child.wait().unwrap()
    };
    assert!(!status.success(), "{what}: the child exited cleanly");

    let rt = tokio::runtime::Runtime::new().unwrap();
    let recovered = rt.block_on(recover(backend, dir.path()));
    let survived: BTreeSet<i64> = recovered.survivors.keys().copied().collect();

    // Shown only if the case fails.
    let acked = writes.values().filter(|w| w.acked_at.is_some()).count();
    eprintln!(
        "{what}: sent {}, acknowledged {acked}, survived {}, high-water mark {:?}, next insert {}",
        writes.len(),
        survived.len(),
        recovered.mark,
        recovered.next_insert
    );
    for id in &survived {
        assert!(
            writes.contains_key(id),
            "{what}: {id} survived but was never sent"
        );
    }
    for (id, y) in &writes {
        if !survived.contains(id) {
            continue;
        }
        for (x_id, x) in &writes {
            if x.acked_at.is_some_and(|a| a < y.sent_at) {
                assert!(
                    survived.contains(x_id),
                    "{what}: {id} survived, but {x_id}, acknowledged before {id} was sent, \
                     was lost: a hole"
                );
            }
        }
    }
    if ack != "buffered" {
        for (id, w) in &writes {
            if w.acked_at.is_some() {
                assert!(
                    survived.contains(id),
                    "{what}: {id} was acknowledged as durable but lost"
                );
            }
        }
    }
    if clients == 1 {
        let n = survived.len() as i64;
        assert_eq!(
            survived,
            (0..n).collect::<BTreeSet<_>>(),
            "{what}: survivors aren't a prefix"
        );
    }

    // Insertion numbers.
    let numbers = &recovered.survivors;
    let mut seen = BTreeSet::new();
    for (id, &n) in numbers {
        assert!(n > 0, "{what}: {id} has insertion number 0");
        assert!(seen.insert(n), "{what}: insertion number {n} repeats");
    }
    // Each client inserts one document at a time, so asks for its numbers
    // in `_id` order.
    for client in 0..clients {
        let ids = client * ID_STRIDE..(client + 1) * ID_STRIDE;
        let in_id_order: Vec<u64> = numbers.range(ids).map(|(_, &n)| n).collect();
        assert!(
            in_id_order.windows(2).all(|w| w[0] < w[1]),
            "{what}: client {client}'s insertion numbers don't increase: {in_id_order:?}"
        );
    }
    if let Some(&max) = seen.last() {
        let mark = recovered.mark.unwrap_or(0);
        assert!(
            mark > max,
            "{what}: the counter's high-water mark {mark} isn't above {max}"
        );
    }
    let highest = seen.last().copied().unwrap_or(0);
    assert!(
        recovered.next_insert > highest,
        "{what}: a new insert took {}, not above {highest}",
        recovered.next_insert
    );
}

/// Crash points, each on its Nth hit for a few values of N, and kills from
/// outside.
fn cases() -> Vec<Crash> {
    let mut cases = vec![];
    for point in [
        "kv.commit.before",
        "kv.commit.after",
        "docdb.write.after_commit",
        "document.insertion.next.after",
    ] {
        for hits in [0, 7, 40] {
            cases.push(Crash::At(format!("{point}={hits}*off->return")));
        }
    }
    // A reservation every 5 inserts: the first, the 4th and the 9th.
    for hits in [0, 3, 8] {
        cases.push(Crash::At(format!(
            "document.insertion.reserve.after_commit={hits}*off->return"
        )));
    }
    for acks in [1, 25] {
        cases.push(Crash::KillAfterAcks(acks));
    }
    cases
}

fn run(backend: Backend, extra: &[Crash]) {
    for ack in ACK_LEVELS {
        for crash in cases().iter().chain(extra) {
            crash_once(backend, ack, crash, 1, 60);
            crash_once(backend, ack, crash, 4, 30);
        }
    }
}

#[test]
fn fjall_loses_only_the_most_recent_writes() {
    if std::env::var(CHILD).is_ok() {
        return;
    }
    run(Backend::Fjall, &[]);
}

#[test]
fn slatedb_loses_only_the_most_recent_writes() {
    if std::env::var(CHILD).is_ok() {
        return;
    }
    // A WAL write that fails partway through the run, then a crash: on the
    // 3rd WAL SST, and on the next commit after a few more writes.
    let wal = [
        Crash::At("write-wal-sst-io-error=2*off->return".to_string()),
        Crash::At(
            "write-wal-sst-io-error=2*off->return;kv.commit.before=20*off->return".to_string(),
        ),
    ];
    run(Backend::Slate, &wal);
}

/// Adds the fields of transaction `number` to a command.
fn in_transaction(mut body: Document, number: i64) -> Document {
    let id = bson::Binary {
        subtype: bson::spec::BinarySubtype::Uuid,
        bytes: vec![7; 16],
    };
    body.insert("lsid", doc! { "id": id });
    body.insert("txnNumber", number);
    body.insert("autocommit", false);
    body
}

/// The `_id`s in one of the transactions' collections.
fn ids(client: &mut Client, collection: &str) -> BTreeSet<i64> {
    let reply = client
        .command(&doc! { "find": collection, "$db": DB })
        .unwrap();
    let cursor = reply.get_document("cursor").unwrap();
    assert_eq!(cursor.get_i64("id").unwrap(), 0, "one batch holds them all");
    let docs = cursor.get_array("firstBatch").unwrap();
    docs.iter()
        .map(|d| d.as_document().unwrap().get_i64("_id").unwrap())
        .collect()
}

/// One crash of a client that runs transactions, each inserting one document
/// into each of two collections. Then the commit without a reply is sent
/// again to a new process on the same store.
fn crash_transactions(backend: Backend, ack: &str, crash: &str) {
    let what = format!("{} ack={ack} {crash}", backend.name());
    let dir = tempfile::tempdir().unwrap();
    let (mut child, port) = start_child(backend, ack, dir.path(), &format!("{BLOCK_SIZE};{crash}"));
    let mut client = Client::connect(port);
    let mut acked = BTreeSet::new();
    let mut pending = None;
    'transactions: for number in 1..=40i64 {
        for (collection, start) in [("a", true), ("b", false)] {
            let mut insert = in_transaction(
                doc! { "insert": collection, "documents": [{ "_id": number }], "$db": DB },
                number,
            );
            if start {
                insert.insert("startTransaction", true);
            }
            match client.command(&insert) {
                Ok(reply) => assert_eq!(reply.get_i32("n").ok(), Some(1), "{what}: {reply}"),
                Err(_) => break 'transactions,
            }
        }
        let commit = in_transaction(
            doc! { "commitTransaction": 1, "writeConcern": { "j": ack == "journaled" }, "$db": "admin" },
            number,
        );
        match client.command(&commit) {
            Ok(reply) => {
                assert_eq!(reply.get_i32("ok").ok(), Some(1), "{what}: {reply}");
                acked.insert(number);
            }
            Err(_) => {
                pending = Some((number, commit));
                break;
            }
        }
    }
    let _ = child.kill();
    child.wait().unwrap();

    let (mut child, port) = start_child(backend, ack, dir.path(), BLOCK_SIZE);
    let mut client = Client::connect(port);
    let answer = pending.map(|(number, commit)| {
        // Asked twice, it says the same.
        let replies = [(); 2].map(|()| client.command(&commit).unwrap());
        assert_eq!(replies[0].get("code"), replies[1].get("code"), "{what}");
        let reply = &replies[0];
        let committed = reply.get_i32("ok").unwrap() == 1;
        if !committed {
            assert_eq!(reply.get_i32("code").ok(), Some(251), "{what}: {reply}");
            let labels = reply.get_array("errorLabels").unwrap();
            assert_eq!(labels[0].as_str(), Some("TransientTransactionError"));
        }
        (number, committed)
    });
    let (a, b) = (ids(&mut client, "a"), ids(&mut client, "b"));
    let _ = child.kill();
    child.wait().unwrap();

    eprintln!("{what}: acknowledged {}, last {answer:?}", acked.len());
    assert_eq!(a, b, "{what}: a transaction was applied in part");
    if let Some((number, committed)) = answer {
        assert_eq!(a.contains(&number), committed, "{what}: a wrong answer");
        if crash.starts_with("docdb.transaction.after_commit") && ack == "durable" {
            assert!(committed, "{what}: a durable commit was lost");
        }
    }
    let last = a.last().copied().unwrap_or(0);
    assert_eq!(a, (1..=last).collect(), "{what}: a hole");
    if ack != "buffered" {
        assert!(acked.is_subset(&a), "{what}: a durable commit was lost");
    }
}

fn run_transactions(backend: Backend) {
    if std::env::var(CHILD).is_ok() {
        return;
    }
    for ack in ACK_LEVELS {
        for point in [
            "kv.commit.before",
            "kv.commit.after",
            "docdb.transaction.after_commit",
        ] {
            for hits in [0, 3, 20] {
                crash_transactions(backend, ack, &format!("{point}={hits}*off->return"));
            }
        }
    }
}

#[test]
fn fjall_answers_a_repeated_commit_after_a_crash() {
    run_transactions(Backend::Fjall);
}

#[test]
fn slatedb_answers_a_repeated_commit_after_a_crash() {
    run_transactions(Backend::Slate);
}
