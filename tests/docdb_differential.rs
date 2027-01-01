//! Differential tests for docdb's reads: Invar's MongoDB wire protocol listener is compared with
//! Microsoft's DocumentDB on generated collections, indexes and queries (array paths RFC phase 1:
//! filters, sort, `distinct` and index keys through arrays).
//!
//! A case is a collection's indexes and documents, then a sequence of reads. Both servers get the
//! same `createIndexes` and `insert` commands, whose replies are compared, then every read. Documents
//! hold a few fields of nested arrays, documents and scalars, drawn from small alphabets so that paths
//! through arrays, numeric segments, ties and missing fields are common. The reads are `find` (filter,
//! sort, `limit`, `skip`), `distinct`, and the count drivers send as `aggregate` (`$match`, then
//! `$group` with `$sum: 1`).
//!
//! DocumentDB is read only through `{$natural: 1}`: its record scan is its reference semantics, and
//! its index reads differ from it (I16). Invar is read every way it can answer: planned, with
//! `$natural`, and with each of the collection's indexes as the hint. Each must give DocumentDB's
//! answer. So only unique indexes, which decide which writes succeed, are created on DocumentDB
//! too; a non-unique one would change nothing compared there, and each takes DocumentDB seconds to
//! create. Invar is expected to create every non-unique index it is given.
//!
//! A second test looks at unique indexes alone: a case is one unique index, and many small groups of
//! documents, each inserted into the emptied collection, comparing which are refused.
//!
//! # What is compared
//!
//! * Documents exactly, as canonical extended JSON (so types, field order, `-0.0` and NaN count).
//!   A `find` with a sort is compared in order; `_id` is always the last sort key, so ties are
//!   ordered. Without a sort, documents are compared in `_id` order.
//! * `distinct` values in sort order, with numbers compared by value: which of `1` and `1.0` is kept
//!   depends on the order the values are met in, which an index read changes.
//! * Write replies by `n` and by each write error's position and kind.
//! * Errors by kind only: `11000` (duplicate key), or any other error. docdb uses `BadValue` where
//!   DocumentDB has codes of its own (array paths RFC, "Departures").
//!
//! # Departures from DocumentDB, avoided or allowed for
//!
//! Where docdb departs from DocumentDB on purpose, as an RFC decides, the case is kept away from it
//! or the comparison allows for it, and says which:
//!
//! * O01, O03, O05 (array paths RFC): sorts don't use numeric segments, and a sort whose path meets
//!   an array holding both documents and other values on the way is compared as a set.
//! * I14, I15: an index or document docdb refuses because two indexed fields meet different arrays,
//!   where DocumentDB accepts it, is undone on DocumentDB (the index dropped, the documents deleted)
//!   and the case carries on.
//! * Compound unique indexes are compared only by the second test, which keeps to where DocumentDB's
//!   answers are settled (`document`'s `index::extract`): one field on a path into `a`, and one on
//!   `x`, which no document leaves out or sets to null.
//! * Range operands are scalars: docdb refuses documents and arrays there (`docdb::filter`).
//! * No decimal128 values: docdb refuses to sort or group on them (aggregate RFC).
//!
//! # Running
//!
//! The test runs only if `INVAR_DOCUMENTDB_URI` names a DocumentDB to compare against, such as
//! `mongodb://tester:tester-pw@127.0.0.1:10260/?directConnection=true&authMechanism=SCRAM-SHA-256&tls=false`
//! for the container in `mongo/papertrail/experiments/DocumentDB/README.md`. Once it is set, an
//! unreachable server is a failure, so CI can't silently skip the test. It uses (and drops) the
//! databases `invar_differential` and `invar_differential_unique` there. Invar is this package's binary, started with the memory
//! backend.
//!
//! The number of cases is controlled by `PROPTEST_CASES`. A failing case is shrunk and saved as
//! `docdb_differential.proptest-regressions`. As for the Redis differential tests (see
//! `tests/common`), `INVAR_DIFF_SURVEY=1` prints each kind of divergence once instead of failing,
//! and `INVAR_DIFF_MATCH=<text>` fails only on divergences whose summary contains `<text>`.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt;
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bson::{doc, Bson, Document};
use mongodb::options::ClientOptions;
use mongodb::{Client, Database};
use proptest::prelude::*;
use proptest::sample::select;
use proptest::test_runner::{FileFailurePersistence, TestCaseError, TestRunner};

const DB: &str = "invar_differential";
const UNIQUE_DB: &str = "invar_differential_unique";
const COLLECTION: &str = "c";

/// Top-level fields of the generated documents.
const FIELDS: &[&str] = &["a", "x"];
/// Names inside embedded documents: some field names, and numbers that are also array positions.
const NAMES: &[&str] = &["b", "c", "0", "1"];
/// Paths for filters, `distinct` and indexes.
const PATHS: &[&str] = &[
    "a", "x", "a.b", "a.c", "a.b.c", "a.b.b", "x.b", "a.0", "a.1", "a.0.b", "a.b.0", "a.00",
];
/// Paths for sorts: no numeric segments (O03, O05).
const SORT_PATHS: &[&str] = &["a", "x", "a.b", "a.c", "a.b.c", "x.b"];

// ---- generated cases ----

fn scalar() -> impl Strategy<Value = Bson> {
    prop_oneof![
        3 => Just(Bson::Null),
        6 => select(vec![-1, 0, 1, 2]).prop_map(Bson::Int32),
        2 => select(vec![1i64, 2, 1 << 40]).prop_map(Bson::Int64),
        3 => select(vec![1.0, 1.5, -0.0, 2.5]).prop_map(Bson::Double),
        1 => Just(Bson::Double(f64::NAN)),
        4 => select(vec!["", "x", "y"]).prop_map(|s| Bson::String(s.to_owned())),
        2 => any::<bool>().prop_map(Bson::Boolean),
    ]
}

/// A value of nested arrays and documents over [`NAMES`], at most three levels deep.
fn value() -> impl Strategy<Value = Bson> {
    scalar().prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Bson::Array),
            prop::collection::vec((select(NAMES), inner), 0..4).prop_map(|fields| {
                let mut d = Document::new();
                for (name, v) in fields {
                    d.insert(name, v);
                }
                Bson::Document(d)
            }),
        ]
    })
}

/// Up to ten documents with ascending `_id`s, so that both servers' record order is `_id` order.
fn documents() -> impl Strategy<Value = Vec<Document>> {
    prop::collection::vec(
        prop::collection::vec((select(FIELDS), value()), 0..3),
        1..10,
    )
    .prop_map(|docs| {
        docs.into_iter()
            .enumerate()
            .map(|(i, fields)| {
                let mut d = doc! { "_id": i as i32 };
                for (name, v) in fields {
                    d.insert(name, v);
                }
                d
            })
            .collect()
    })
}

#[derive(Clone, Debug)]
struct Index {
    fields: Vec<(&'static str, i32)>,
    unique: bool,
}

fn index() -> impl Strategy<Value = Index> {
    (
        prop::collection::vec((select(PATHS), select(vec![1, -1])), 1..3),
        prop::bool::weighted(0.15),
    )
        .prop_map(|(mut fields, unique)| {
            let mut seen = BTreeSet::new();
            fields.retain(|(path, _)| seen.insert(*path));
            let unique = unique && fields.len() == 1;
            Index { fields, unique }
        })
}

/// A unique index and groups of documents to insert, each into the emptied collection.
#[derive(Clone, Debug)]
struct UniqueCase {
    index: Index,
    groups: Vec<Vec<Document>>,
}

fn unique_cases() -> impl Strategy<Value = UniqueCase> {
    let direction = || select(vec![1, -1]);
    let document = (prop::option::weighted(0.9, value()), 1..3);
    (
        select(PATHS).prop_filter("a path into a", |p| !p.starts_with('x')),
        direction(),
        // `x`'s direction, and whether it comes first.
        prop::option::weighted(0.4, (direction(), any::<bool>())),
        prop::collection::vec(prop::collection::vec(document, 2..4), 1..40),
    )
        .prop_map(|(path, direction, x, groups)| {
            let mut fields = vec![(path, direction)];
            if let Some((direction, first)) = x {
                fields.insert(if first { 0 } else { 1 }, ("x", direction));
            }
            let groups = groups
                .into_iter()
                .map(|group| {
                    let document = |(i, (a, n)): (usize, (Option<Bson>, i32))| {
                        let mut d = doc! { "_id": i as i32, "x": n };
                        d.extend(a.map(|a| ("a".to_owned(), a)));
                        d
                    };
                    group.into_iter().enumerate().map(document).collect()
                })
                .collect();
            UniqueCase {
                index: Index {
                    fields,
                    unique: true,
                },
                groups,
            }
        })
}

/// An operand for equality and `$in`: a scalar, or a small array or document.
fn operand() -> impl Strategy<Value = Bson> {
    prop_oneof![
        6 => scalar(),
        1 => prop::collection::vec(scalar(), 0..3).prop_map(Bson::Array),
        1 => (select(NAMES), scalar()).prop_map(|(n, v)| Bson::Document(doc! { n: v })),
    ]
}

/// A field condition: a value, or a document of operators.
fn condition() -> impl Strategy<Value = Bson> {
    let op = prop_oneof![
        2 => operand().prop_map(|v| ("$eq", v)),
        2 => operand().prop_map(|v| ("$ne", v)),
        4 => (select(vec!["$gt", "$gte", "$lt", "$lte"]), scalar()),
        2 => prop::collection::vec(operand(), 0..3).prop_map(|vs| ("$in", Bson::Array(vs))),
        1 => prop::collection::vec(operand(), 0..3).prop_map(|vs| ("$nin", Bson::Array(vs))),
        2 => any::<bool>().prop_map(|b| ("$exists", Bson::Boolean(b))),
        1 => (select(vec!["$gt", "$lte", "$eq"]), scalar())
            .prop_map(|(o, v)| ("$not", Bson::Document(doc! { o: v }))),
    ];
    prop_oneof![
        2 => operand(),
        3 => prop::collection::vec(op, 1..3).prop_map(|ops| {
            let mut d = Document::new();
            for (o, v) in ops {
                d.insert(o, v);
            }
            Bson::Document(d)
        }),
    ]
}

fn filter() -> impl Strategy<Value = Document> {
    let fields = prop::collection::vec((select(PATHS), condition()), 0..3).prop_map(|cs| {
        let mut d = Document::new();
        for (path, c) in cs {
            d.insert(path, c);
        }
        d
    });
    fields.prop_recursive(2, 8, 3, |inner| {
        prop_oneof![
            3 => inner.clone(),
            1 => (select(vec!["$and", "$or", "$nor"]), prop::collection::vec(inner, 1..3))
                .prop_map(|(op, subs)| doc! { op: subs.into_iter().map(Bson::Document).collect::<Vec<_>>() }),
        ]
    })
}

#[derive(Clone, Debug)]
enum Read {
    Find {
        filter: Document,
        sort: Vec<(&'static str, i32)>,
        skip: Option<i64>,
        limit: Option<i64>,
    },
    Distinct {
        key: &'static str,
        filter: Document,
    },
    Count {
        filter: Document,
    },
}

fn read() -> impl Strategy<Value = Read> {
    let sort = prop::collection::vec((select(SORT_PATHS), select(vec![1, -1])), 0..3);
    prop_oneof![
        6 => (filter(), sort, prop::option::weighted(0.2, 0i64..4), prop::option::weighted(0.2, 0i64..4))
            .prop_map(|(filter, mut sort, skip, limit)| {
                let mut seen = BTreeSet::new();
                sort.retain(|(path, _)| seen.insert(*path));
                // Without a sort the order is unspecified, so `skip` and `limit` would pick any
                // documents.
                let (skip, limit) = if sort.is_empty() { (None, None) } else { (skip, limit) };
                Read::Find { filter, sort, skip, limit }
            }),
        2 => (select(PATHS), filter()).prop_map(|(key, filter)| Read::Distinct { key, filter }),
        1 => filter().prop_map(|filter| Read::Count { filter }),
    ]
}

#[derive(Clone)]
struct Case {
    /// Indexes created before the documents are inserted, and after.
    indexes_before: Vec<Index>,
    indexes_after: Vec<Index>,
    /// The documents, inserted in batches: each with whether it is ordered.
    batches: Vec<(bool, Vec<Document>)>,
    reads: Vec<Read>,
}

impl fmt::Debug for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f)?;
        for (i, ix) in self.indexes_before.iter().enumerate() {
            writeln!(
                f,
                "    createIndexes {}",
                ejson(&Bson::Document(index_spec(ix, i)))
            )?;
        }
        for (ordered, docs) in &self.batches {
            writeln!(f, "    insert (ordered: {ordered}) {}", ejson_list(docs))?;
        }
        let n = self.indexes_before.len();
        for (i, ix) in self.indexes_after.iter().enumerate() {
            writeln!(
                f,
                "    createIndexes {}",
                ejson(&Bson::Document(index_spec(ix, n + i)))
            )?;
        }
        for read in &self.reads {
            writeln!(
                f,
                "    {}",
                ejson(&Bson::Document(read_command(read, None)))
            )?;
        }
        Ok(())
    }
}

fn cases() -> impl Strategy<Value = Case> {
    (
        prop::collection::vec(index(), 0..3),
        prop::collection::vec(index(), 0..2),
        documents(),
        prop::collection::vec(1usize..5, 1..10),
        any::<bool>(),
        prop::collection::vec(read(), 1..20),
    )
        .prop_map(
            |(mut indexes_before, mut indexes_after, docs, sizes, ordered, reads)| {
                // One index per key: a second name for a key is an error docdb and DocumentDB
                // needn't agree on, and non-unique indexes aren't created on DocumentDB.
                let mut keys = BTreeSet::new();
                indexes_before.retain(|ix| keys.insert(ix.fields.clone()));
                indexes_after.retain(|ix| keys.insert(ix.fields.clone()));
                let mut batches = vec![];
                let mut docs = docs.into_iter().peekable();
                for size in sizes.into_iter().cycle() {
                    if docs.peek().is_none() {
                        break;
                    }
                    batches.push((ordered, docs.by_ref().take(size).collect()));
                }
                Case {
                    indexes_before,
                    indexes_after,
                    batches,
                    reads,
                }
            },
        )
}

// ---- commands ----

fn index_spec(ix: &Index, n: usize) -> Document {
    let mut key = Document::new();
    for (path, direction) in &ix.fields {
        key.insert(*path, *direction);
    }
    let mut spec = doc! { "key": key, "name": format!("i{n}") };
    if ix.unique {
        spec.insert("unique", true);
    }
    spec
}

fn index_names(case: &Case) -> Vec<String> {
    (0..case.indexes_before.len() + case.indexes_after.len())
        .map(|n| format!("i{n}"))
        .collect()
}

/// The command for a read, with `hint` if given. A sort always ends with `_id`, so that ties come in
/// one order.
fn read_command(read: &Read, hint: Option<&Bson>) -> Document {
    let mut cmd = match read {
        Read::Find {
            filter,
            sort,
            skip,
            limit,
        } => {
            let mut cmd = doc! { "find": COLLECTION, "filter": filter.clone(), "batchSize": 1000 };
            if !sort.is_empty() {
                let mut s = Document::new();
                for (path, direction) in sort {
                    s.insert(*path, *direction);
                }
                s.insert("_id", 1);
                cmd.insert("sort", s);
            }
            if let Some(skip) = skip {
                cmd.insert("skip", *skip);
            }
            if let Some(limit) = limit {
                cmd.insert("limit", *limit);
            }
            cmd
        }
        Read::Distinct { key, filter } => {
            doc! { "distinct": COLLECTION, "key": *key, "query": filter.clone() }
        }
        Read::Count { filter } => doc! {
            "aggregate": COLLECTION,
            "pipeline": [
                { "$match": filter.clone() },
                { "$group": { "_id": 1, "n": { "$sum": 1 } } },
            ],
            "cursor": {},
        },
    };
    if let Some(hint) = hint {
        cmd.insert("hint", hint.clone());
    }
    cmd
}

/// A value as compared and shown: fields in their order, and every number with its type
/// (`1`, `1L`, `1.0`, `-0.0`, `NaN`), so that only identical values look alike.
fn ejson(v: &Bson) -> String {
    match v {
        Bson::Document(d) => {
            let fields: Vec<String> = d
                .iter()
                .map(|(k, v)| format!("{k:?}: {}", ejson(v)))
                .collect();
            format!("{{{}}}", fields.join(", "))
        }
        Bson::Array(items) => {
            let items: Vec<String> = items.iter().map(ejson).collect();
            format!("[{}]", items.join(", "))
        }
        Bson::Int32(n) => n.to_string(),
        Bson::Int64(n) => format!("{n}L"),
        Bson::Double(f) if f.is_nan() => "NaN".to_owned(),
        Bson::Double(f) => format!("{f:?}"),
        Bson::String(s) => format!("{s:?}"),
        Bson::Null => "null".to_owned(),
        Bson::Boolean(b) => b.to_string(),
        other => format!("{other:?}"),
    }
}

fn ejson_list(docs: &[Document]) -> String {
    let items: Vec<String> = docs
        .iter()
        .map(|d| ejson(&Bson::Document(d.clone())))
        .collect();
    format!("[{}]", items.join(", "))
}

// ---- replies ----

/// A reply, reduced to what is compared.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Reply {
    /// `11000`, or any other error.
    Error(&'static str),
    /// A write: `n`, and each write error's position and kind.
    Write {
        n: i64,
        errors: Vec<(i64, &'static str)>,
    },
    /// `createIndexes`: it succeeded.
    Ok,
    /// Documents, or `distinct` values, as canonical extended JSON.
    Values(Vec<String>),
}

impl Reply {
    fn shape(&self) -> String {
        match self {
            Reply::Error(kind) => format!("error {kind}"),
            Reply::Write { errors, .. } if errors.is_empty() => "written".to_owned(),
            Reply::Write { errors, .. } => {
                let kinds: BTreeSet<&str> = errors.iter().map(|(_, k)| *k).collect();
                format!("write errors {kinds:?}")
            }
            Reply::Ok => "ok".to_owned(),
            Reply::Values(v) if v.is_empty() => "nothing".to_owned(),
            Reply::Values(_) => "values".to_owned(),
        }
    }
}

fn error_kind(code: i32) -> &'static str {
    if code == 11000 {
        "11000"
    } else {
        "other"
    }
}

fn number(v: &Bson) -> Option<i64> {
    match v {
        Bson::Int32(n) => Some(*n as i64),
        Bson::Int64(n) => Some(*n),
        Bson::Double(f) => Some(*f as i64),
        _ => None,
    }
}

/// Runs `cmd`, giving the reply document, or the error's code (`-1` if it has none) and message.
async fn run(db: &Database, cmd: Document) -> Result<Document, (i32, String)> {
    db.run_command(cmd).await.map_err(|e| match *e.kind {
        mongodb::error::ErrorKind::Command(ref c) => (c.code, c.message.clone()),
        _ => (-1, e.to_string()),
    })
}

fn write_reply(reply: &Document) -> Reply {
    let errors = reply
        .get_array("writeErrors")
        .map(|errors| {
            errors
                .iter()
                .filter_map(Bson::as_document)
                .map(|e| {
                    let index = e.get("index").and_then(number).unwrap_or(-1);
                    let code = e.get("code").and_then(number).unwrap_or(-1) as i32;
                    (index, error_kind(code))
                })
                .collect()
        })
        .unwrap_or_default();
    Reply::Write {
        n: reply.get("n").and_then(number).unwrap_or(-1),
        errors,
    }
}

fn batch(reply: &Document) -> Vec<Document> {
    reply
        .get_document("cursor")
        .and_then(|c| c.get_array("firstBatch"))
        .map(|b| b.iter().filter_map(Bson::as_document).cloned().collect())
        .unwrap_or_default()
}

/// A number's value, for comparing `distinct` values: integral doubles and integers alike.
fn by_value(v: &Bson) -> String {
    match v {
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) => {
            let f = match v {
                Bson::Int32(n) => *n as f64,
                Bson::Int64(n) => *n as f64,
                Bson::Double(f) => *f,
                _ => unreachable!(),
            };
            if f.is_nan() {
                "number NaN".to_owned()
            } else if f == 0.0 {
                "number 0".to_owned()
            } else {
                format!("number {f}")
            }
        }
        other => ejson(other),
    }
}

/// A read's reply as compared. `as_set` compares a sorted `find` without its order (O01).
fn read_reply(read: &Read, reply: Result<Document, (i32, String)>, as_set: bool) -> Reply {
    let reply = match reply {
        Ok(r) => r,
        Err((code, _)) => return Reply::Error(error_kind(code)),
    };
    match read {
        Read::Find { sort, .. } => {
            let mut docs = batch(&reply);
            if sort.is_empty() || as_set {
                docs.sort_by_key(|d| d.get("_id").and_then(number));
            }
            Reply::Values(
                docs.into_iter()
                    .map(|d| ejson(&Bson::Document(d)))
                    .collect(),
            )
        }
        Read::Distinct { .. } => {
            let mut values: Vec<String> = reply
                .get_array("values")
                .map(|vs| vs.iter().map(by_value).collect())
                .unwrap_or_default();
            values.sort();
            Reply::Values(values)
        }
        Read::Count { .. } => Reply::Values(
            batch(&reply)
                .iter()
                .map(|d| d.get("n").and_then(number).unwrap_or(-1).to_string())
                .collect(),
        ),
    }
}

/// Whether `path` meets, before its last step, an array holding both documents and other values:
/// where docdb's sort departs from DocumentDB's (O01).
fn meets_mixed_array(doc: &Document, path: &str) -> bool {
    fn walk(v: &Bson, steps: &[&str]) -> bool {
        let Some((first, rest)) = steps.split_first() else {
            return false;
        };
        match v {
            Bson::Document(d) => d.get(*first).is_some_and(|v| walk(v, rest)),
            Bson::Array(items) => {
                let docs = items
                    .iter()
                    .filter(|e| matches!(e, Bson::Document(_)))
                    .count();
                (docs > 0 && docs < items.len())
                    || items
                        .iter()
                        .filter(|e| matches!(e, Bson::Document(_)))
                        .any(|e| walk(e, steps))
            }
            _ => false,
        }
    }
    let steps: Vec<&str> = path.split('.').collect();
    walk(&Bson::Document(doc.clone()), &steps)
}

// ---- servers ----

/// Invar, started with the memory backend and the docdb listener, and stopped when dropped.
struct Invar {
    child: Child,
    log: std::path::PathBuf,
}

impl Drop for Invar {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("a free port")
        .port()
}

fn start_invar() -> (Invar, u16) {
    let port = free_port();
    let log = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("docdb_differential-invar-{port}.log"));
    let output = std::fs::File::create(&log).expect("a log file");
    let child = Command::new(env!("CARGO_BIN_EXE_invar"))
        .args(["--backend", "memory", "--docdb-addr"])
        .arg(format!("127.0.0.1:{port}"))
        .stdin(Stdio::null())
        .stdout(output.try_clone().expect("a log file"))
        .stderr(output)
        .spawn()
        .expect("invar starts");
    let deadline = Instant::now() + Duration::from_secs(20);
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(
            Instant::now() < deadline,
            "invar did not start, see {}",
            log.display()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    (Invar { child, log }, port)
}

async fn client(uri: &str) -> Client {
    let mut options = ClientOptions::parse(uri).await.expect("a valid URI");
    options.server_selection_timeout = Some(Duration::from_secs(10));
    options.app_name = Some("invar-differential".to_owned());
    Client::with_options(options).expect("a client")
}

struct Pair {
    invar: Database,
    documentdb: Database,
    _process: Invar,
    log: std::path::PathBuf,
}

// ---- one case ----

/// One step of a transcript: what was sent, and both replies.
struct Step {
    /// The command's name, and how Invar was asked (`planned`, `$natural`, `index`, or empty).
    name: String,
    via: &'static str,
    what: String,
    invar: Reply,
    documentdb: Reply,
    /// Error messages, for reports: Invar's, then DocumentDB's.
    messages: Vec<String>,
}

/// Each error message in a reply: the command's, or its write errors'.
fn messages(reply: &Result<Document, (i32, String)>) -> Vec<String> {
    match reply {
        Err((code, message)) => vec![format!("{code}: {message}")],
        Ok(r) => r
            .get_array("writeErrors")
            .map(|errors| {
                errors
                    .iter()
                    .filter_map(Bson::as_document)
                    .map(|e| {
                        format!(
                            "{}: {}",
                            e.get("code").and_then(number).unwrap_or(-1),
                            e.get_str("errmsg").unwrap_or("")
                        )
                    })
                    .collect()
            })
            .unwrap_or_default(),
    }
}

/// Runs `case` on both servers and returns every step compared, stopping at the first that
/// differs. Errors are failures to talk to a server.
async fn run_case(pair: &Pair, case: &Case) -> Result<Vec<Step>, String> {
    let (invar, documentdb) = (&pair.invar, &pair.documentdb);
    for db in [invar, documentdb] {
        run(db, doc! { "drop": COLLECTION }).await.ok();
        run(db, doc! { "create": COLLECTION })
            .await
            .map_err(|e| format!("create failed: {e:?}"))?;
    }
    let mut steps = vec![];
    let mut push = |steps: &mut Vec<Step>,
                    via: &'static str,
                    what: String,
                    ours: Reply,
                    theirs: Reply,
                    messages: Vec<String>| {
        let same = ours == theirs;
        let name = what
            .trim_start_matches('{')
            .split(':')
            .next()
            .unwrap_or("?")
            .trim_matches('"')
            .to_owned();
        steps.push(Step {
            name,
            via,
            what,
            invar: ours,
            documentdb: theirs,
            messages,
        });
        same
    };

    let n = case.indexes_before.len();
    for (i, ix) in case.indexes_before.iter().enumerate() {
        if !create_index(invar, documentdb, ix, i, &mut steps, &mut push).await {
            return Ok(steps);
        }
    }
    for (ordered, docs) in &case.batches {
        let cmd = doc! { "insert": COLLECTION, "documents": docs.clone(), "ordered": *ordered };
        let ours = run(invar, cmd.clone()).await;
        let theirs = run(documentdb, cmd.clone()).await;
        let what = ejson(&Bson::Document(cmd));
        if parallel_arrays(&ours) {
            // I15: undo on DocumentDB what docdb refused.
            let ids: Vec<Bson> = docs.iter().filter_map(|d| d.get("_id").cloned()).collect();
            let kept = run(
                invar,
                doc! { "find": COLLECTION, "filter": { "_id": { "$in": ids.clone() } }, "batchSize": 1000 },
            )
            .await
            .map(|r| batch(&r))
            .unwrap_or_default();
            let kept: Vec<Bson> = kept.iter().filter_map(|d| d.get("_id").cloned()).collect();
            let refused: Vec<Bson> = ids.into_iter().filter(|id| !kept.contains(id)).collect();
            run(
                documentdb,
                doc! { "delete": COLLECTION, "deletes": [{ "q": { "_id": { "$in": refused } }, "limit": 0 }] },
            )
            .await
            .map_err(|e| format!("delete on DocumentDB failed: {e:?}"))?;
            continue;
        }
        let reduce = |r: Result<Document, (i32, String)>| match r {
            Ok(r) => write_reply(&r),
            Err((code, _)) => Reply::Error(error_kind(code)),
        };
        let notes = [messages(&ours), messages(&theirs)].concat();
        if !push(&mut steps, "", what, reduce(ours), reduce(theirs), notes) {
            return Ok(steps);
        }
    }
    for (i, ix) in case.indexes_after.iter().enumerate() {
        if !create_index(invar, documentdb, ix, n + i, &mut steps, &mut push).await {
            return Ok(steps);
        }
    }

    // The indexes both servers have, as hints for Invar's reads.
    let listed = run(invar, doc! { "listIndexes": COLLECTION })
        .await
        .map(|r| batch(&r))
        .unwrap_or_default();
    let names: Vec<String> = index_names(case)
        .into_iter()
        .filter(|name| {
            listed
                .iter()
                .any(|d| d.get_str("name").is_ok_and(|n| n == name.as_str()))
        })
        .collect();
    let docs: Vec<Document> = run(
        documentdb,
        doc! { "find": COLLECTION, "filter": {}, "batchSize": 1000 },
    )
    .await
    .map(|r| batch(&r))
    .unwrap_or_default();

    let natural = Bson::Document(doc! { "$natural": 1 });
    for read in &case.reads {
        // O01: a sort that meets a mixed array is compared as a set, without skip and limit.
        let as_set = match read {
            Read::Find { sort, .. } => sort
                .iter()
                .any(|(path, _)| docs.iter().any(|d| meets_mixed_array(d, path))),
            _ => false,
        };
        let read = match read {
            Read::Find { filter, sort, .. } if as_set => Read::Find {
                filter: filter.clone(),
                sort: sort.clone(),
                skip: None,
                limit: None,
            },
            other => other.clone(),
        };
        let raw = run(documentdb, read_command(&read, Some(&natural))).await;
        let their_messages = messages(&raw);
        let theirs = read_reply(&read, raw, as_set);
        let mut hints = vec![None, Some(natural.clone())];
        hints.extend(names.iter().map(|n| Some(Bson::String(n.clone()))));
        for hint in hints {
            let cmd = read_command(&read, hint.as_ref());
            let raw = run(invar, cmd.clone()).await;
            let notes = [messages(&raw), their_messages.clone()].concat();
            let ours = read_reply(&read, raw, as_set);
            let via = match &hint {
                None => "planned",
                Some(Bson::String(_)) => "index",
                Some(_) => "$natural",
            };
            let what = ejson(&Bson::Document(cmd));
            if !push(&mut steps, via, what, ours, theirs.clone(), notes) {
                return Ok(steps);
            }
        }
    }
    Ok(steps)
}

/// Runs `case` on both servers. The first group they don't agree on is an error, as is a failure to
/// talk to a server.
async fn run_unique_case(pair: &Pair, case: &UniqueCase) -> Result<(), String> {
    let index = index_spec(&case.index, 0);
    for db in [&pair.invar, &pair.documentdb] {
        run(db, doc! { "drop": COLLECTION }).await.ok();
        run(
            db,
            doc! { "createIndexes": COLLECTION, "indexes": [index.clone()] },
        )
        .await
        .map_err(|e| format!("createIndexes failed: {e:?}"))?;
    }
    for group in &case.groups {
        for db in [&pair.invar, &pair.documentdb] {
            run(
                db,
                doc! { "delete": COLLECTION, "deletes": [{ "q": {}, "limit": 0 }] },
            )
            .await
            .map_err(|e| format!("delete failed: {e:?}"))?;
        }
        let cmd = doc! { "insert": COLLECTION, "documents": group.clone(), "ordered": false };
        let ours = run(&pair.invar, cmd.clone()).await;
        if parallel_arrays(&ours) {
            continue; // I15
        }
        let theirs = run(&pair.documentdb, cmd).await;
        let notes = [messages(&ours), messages(&theirs)].concat();
        let [ours, theirs] = [ours, theirs].map(|r| r.map(|r| write_reply(&r)));
        if ours != theirs {
            return Err(format!(
                "Invar and DocumentDB disagree, with the unique index {}:\n    insert {}\n        \
                 invar:      {ours:?}\n        documentdb: {theirs:?}\n        errors:     {notes:?}\n",
                ejson(&Bson::Document(index)),
                ejson_list(group),
            ));
        }
    }
    Ok(())
}

/// Whether docdb refused a write or index because two indexed fields meet different arrays.
fn parallel_arrays(reply: &Result<Document, (i32, String)>) -> bool {
    const MESSAGE: &str = "meet different arrays";
    match reply {
        Err((_, message)) => message.contains(MESSAGE),
        Ok(r) => r.get_array("writeErrors").is_ok_and(|errors| {
            errors
                .iter()
                .filter_map(Bson::as_document)
                .any(|e| e.get_str("errmsg").is_ok_and(|m| m.contains(MESSAGE)))
        }),
    }
}

/// Creates one index on both servers and compares the replies. False if they differ.
async fn create_index(
    invar: &Database,
    documentdb: &Database,
    ix: &Index,
    n: usize,
    steps: &mut Vec<Step>,
    push: &mut impl FnMut(&mut Vec<Step>, &'static str, String, Reply, Reply, Vec<String>) -> bool,
) -> bool {
    let spec = index_spec(ix, n);
    let cmd = doc! { "createIndexes": COLLECTION, "indexes": [spec.clone()] };
    let ours = run(invar, cmd.clone()).await;
    // DocumentDB is only scanned, so only a unique index changes anything compared there (and its
    // `createIndexes` takes seconds). A valid non-unique index is expected to be created.
    let theirs = if ix.unique {
        run(documentdb, cmd).await
    } else {
        Ok(doc! { "ok": 1 })
    };
    if parallel_arrays(&ours) {
        // I14: undo on DocumentDB the index docdb refused, if DocumentDB created it.
        if theirs.is_ok() {
            run(
                documentdb,
                doc! { "dropIndexes": COLLECTION, "index": format!("i{n}") },
            )
            .await
            .ok();
        }
        return true;
    }
    let reduce = |r: &Result<Document, (i32, String)>| match r {
        Ok(_) => Reply::Ok,
        Err((code, _)) => Reply::Error(error_kind(*code)),
    };
    push(
        steps,
        "",
        ejson(&Bson::Document(doc! { "createIndexes": spec })),
        reduce(&ours),
        reduce(&theirs),
        [messages(&ours), messages(&theirs)].concat(),
    )
}

// ---- the test ----

/// A summary of the first step that differs: the command, how Invar read it, the filter's
/// operators, and both replies' shapes. Divergences of one kind share a summary.
fn summary(step: &Step) -> String {
    let ops: BTreeSet<&str> = step
        .what
        .split('"')
        .filter(|w| w.starts_with('$') && *w != "$natural")
        .collect();
    format!(
        "{} {} {ops:?}: invar {} / documentdb {}",
        step.name,
        step.via,
        step.invar.shape(),
        step.documentdb.shape()
    )
}

fn survey(summary: &str, case: &Case, step: &Step) {
    static SEEN: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    if SEEN.lock().unwrap().insert(summary.to_owned()) {
        eprintln!(
            "DIVERGENCE {summary}{case:?}  >>> [{}] {}\n        invar:      {:?}\n        documentdb: {:?}\n        errors:     {:?}\n",
            step.via, step.what, step.invar, step.documentdb, step.messages
        );
    }
}

fn check(rt: &tokio::runtime::Runtime, pair: &Pair, case: &Case) -> Result<(), TestCaseError> {
    let steps = rt
        .block_on(run_case(pair, case))
        .map_err(|e| TestCaseError::fail(format!("{e}; see {}", pair.log.display())))?;
    let Some(last) = steps.last().filter(|s| s.invar != s.documentdb) else {
        return Ok(());
    };
    let summary = summary(last);
    if std::env::var_os("INVAR_DIFF_SURVEY").is_some() {
        survey(&summary, case, last);
        return Ok(());
    }
    if let Ok(text) = std::env::var("INVAR_DIFF_MATCH") {
        if !summary.contains(&text) {
            return Ok(());
        }
    }
    let mut report = format!("Invar and DocumentDB disagree ({summary}):\n");
    for step in &steps[..steps.len() - 1] {
        report.push_str(&format!(
            "    [{}] {}\n        -> {:?}\n",
            step.via, step.what, step.invar
        ));
    }
    report.push_str(&format!(
        ">>> [{}] {}\n        invar:      {:?}\n        documentdb: {:?}\n        errors:     {:?}\n",
        last.via, last.what, last.invar, last.documentdb, last.messages
    ));
    Err(TestCaseError::fail(report))
}

/// Every generated read gives DocumentDB's answer, however Invar answers it.
#[test]
fn reads_match_documentdb() {
    run_cases(DB, cases(), check);
}

/// A unique index refuses the documents DocumentDB's does.
#[test]
fn unique_indexes_match_documentdb() {
    run_cases(UNIQUE_DB, unique_cases(), |rt, pair, case| {
        rt.block_on(run_unique_case(pair, case))
            .map_err(|e| TestCaseError::fail(format!("{e}; see {}", pair.log.display())))
    });
}

/// Runs `check` on generated cases, with both servers' database `db` (dropped afterwards). Does
/// nothing without a DocumentDB to compare with.
fn run_cases<C: fmt::Debug>(
    db: &str,
    cases: impl Strategy<Value = C>,
    check: impl Fn(&tokio::runtime::Runtime, &Pair, &C) -> Result<(), TestCaseError>,
) {
    let Ok(uri) = std::env::var("INVAR_DOCUMENTDB_URI") else {
        eprintln!("skipping: set INVAR_DOCUMENTDB_URI to compare with DocumentDB");
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let (process, port) = start_invar();
    let log = process.log.clone();
    let pair = rt.block_on(async {
        let documentdb = client(&uri).await.database(db);
        // A container that has just started may accept connections before it can authenticate.
        let deadline = Instant::now() + Duration::from_secs(120);
        while let Err(e) = documentdb.run_command(doc! { "ping": 1 }).await {
            assert!(
                Instant::now() < deadline,
                "DocumentDB at INVAR_DOCUMENTDB_URI: {e}"
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        documentdb.drop().await.ok();
        let invar = client(&format!(
            "mongodb://127.0.0.1:{port}/?directConnection=true"
        ))
        .await
        .database(db);
        Pair {
            invar,
            documentdb,
            _process: process,
            log,
        }
    });
    let pair = RefCell::new(pair);
    let mut runner = TestRunner::new(ProptestConfig {
        source_file: Some(file!()),
        failure_persistence: Some(Box::new(FileFailurePersistence::WithSource(
            "proptest-regressions",
        ))),
        ..ProptestConfig::default()
    });
    let result = runner.run(&cases, |case| check(&rt, &pair.borrow(), &case));
    let documentdb = pair.borrow().documentdb.clone();
    rt.block_on(async { documentdb.drop().await.ok() });
    if let Err(e) = result {
        panic!("{e}\n{runner}");
    }
}
