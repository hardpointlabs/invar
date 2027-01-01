//! Agreement through arrays (the array paths RFC, "Testing"): over generated
//! documents of nested arrays, documents and scalars, every index read
//! returns exactly the documents a scan returns, and a sort an index
//! provides orders them as the in-memory sort does.

use std::sync::Arc;

use bson::{doc, Bson, Document};

use crate::command::{self, Command, Connection, Context};
use crate::sort::SortSpec;
use crate::test_values::Rng;

const PATHS: &[&str] = &["a", "a.b", "a.0", "a.b.c", "a.0.b", "a.b.0", "a.1", "a.c"];

/// A small value: scalars with ties, arrays and documents over `b`, `c`
/// and `0`.
fn value(r: &mut Rng, depth: u32) -> Bson {
    // Mostly arrays and documents near the top, so deep paths find things.
    let kinds = match depth {
        0 | 1 => 9 + r.below(2) * 3,
        2 => 9,
        _ => 6,
    };
    match r.below(kinds).min(8) {
        0 => Bson::Null,
        1..=3 => Bson::Int32(r.pick(&[0, 1, 2])),
        4 => Bson::Double(r.pick(&[1.0, 1.5, f64::NAN])),
        5 => Bson::String(r.pick(&["x", "y"]).into()),
        6 | 7 => Bson::Array((0..r.below(4)).map(|_| value(r, depth + 1)).collect()),
        _ => {
            let mut d = Document::new();
            for name in ["b", "c", "0"] {
                if r.below(3) != 0 {
                    d.insert(name, value(r, depth + 1));
                }
            }
            Bson::Document(d)
        }
    }
}

fn operand(r: &mut Rng) -> Bson {
    match r.below(7) {
        6 => Bson::Double(f64::NAN),
        0 => Bson::Null,
        1 => Bson::Array(vec![]),
        2 => Bson::Array(vec![Bson::Int32(1)]),
        3 => Bson::String("x".into()),
        _ => Bson::Int32(r.pick(&[0, 1, 2])),
    }
}

fn condition(r: &mut Rng) -> Bson {
    let v = operand(r);
    match r.below(13) {
        12 => {
            let op = r.pick(&["$gt", "$gte", "$lt", "$lte"]);
            Bson::Document(doc! { op: f64::NAN })
        }
        // Bounds no one key can meet, which different values can.
        10 => Bson::Document(doc! { "$gt": 1, "$lt": 1 }),
        11 => Bson::Document(doc! { "$gte": 2, "$lte": 0 }),
        0 => Bson::Document(doc! { "$gt": Bson::Int32(r.pick(&[0, 1])) }),
        1 => Bson::Document(doc! { "$lte": Bson::Int32(r.pick(&[0, 1])) }),
        2 => Bson::Document(doc! { "$gte": 0, "$lt": 2 }),
        3 => Bson::Document(doc! { "$in": [v, Bson::Null] }),
        4 => Bson::Document(doc! { "$exists": r.below(2) == 0 }),
        5 => Bson::Document(doc! { "$ne": v }),
        6 => Bson::Document(doc! { "$lte": Bson::Null }),
        _ => v,
    }
}

async fn run(ctx: &Context, body: Document) -> Document {
    let mut conn = Connection::new(1);
    let cmd = Command {
        db: "db",
        body: &body,
        sequences: &[],
        transaction: None,
    };
    command::run(ctx, &mut conn, cmd).await
}

fn ok(reply: &Document) -> bool {
    matches!(
        reply.get("ok"),
        Some(Bson::Int32(1)) | Some(Bson::Double(1.0))
    )
}

async fn find(ctx: &Context, body: Document) -> Vec<Document> {
    let reply = run(ctx, body.clone()).await;
    assert!(ok(&reply), "{body}: {reply}");
    reply
        .get_document("cursor")
        .unwrap()
        .get_array("firstBatch")
        .unwrap()
        .iter()
        .map(|d| d.as_document().unwrap().clone())
        .collect()
}

fn ids(docs: &[Document]) -> Vec<i32> {
    let mut ids: Vec<i32> = docs.iter().map(|d| d.get_i32("_id").unwrap()).collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn index_reads_agree_with_scans() {
    let mut r = Rng(0x0A44_A9A7_4500_0001);
    for case in 0..60 {
        let ctx = Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0);
        // One single-field index, and one compound index over two paths
        // (which may share arrays, or be refused as parallel).
        let single = r.pick(PATHS);
        let (x, y) = (r.pick(PATHS), r.pick(PATHS));
        let mut indexes = vec![doc! { "key": { single: 1 }, "name": "single" }];
        if x != y {
            indexes.push(doc! { "key": { x: 1, y: -1 }, "name": "compound" });
        }
        let created = run(
            &ctx,
            doc! { "createIndexes": "c", "indexes": indexes.clone() },
        )
        .await;
        assert!(ok(&created), "{created}");
        // One at a time, so that a document refused as parallel arrays
        // leaves the others stored.
        for id in 0..8 {
            let d = doc! { "_id": id, "a": value(&mut r, 0) };
            run(&ctx, doc! { "insert": "c", "documents": [d] }).await;
        }
        let names: Vec<&str> = indexes.iter().map(|i| i.get_str("name").unwrap()).collect();

        for _ in 0..30 {
            // Mostly on indexed paths, so that bounds are used.
            let path = |r: &mut Rng| match r.below(4) {
                0 => single,
                1 => x,
                2 => y,
                _ => r.pick(PATHS),
            };
            let mut filter = Document::new();
            filter.insert(path(&mut r), condition(&mut r));
            if r.below(3) == 0 {
                filter.insert(path(&mut r), condition(&mut r));
            }
            let scan = find(
                &ctx,
                doc! { "find": "c", "filter": filter.clone(), "hint": { "$natural": 1 } },
            )
            .await;
            for name in &names {
                let read = find(
                    &ctx,
                    doc! { "find": "c", "filter": filter.clone(), "hint": *name },
                )
                .await;
                assert_eq!(ids(&read), ids(&scan), "case {case}: {filter} via {name}");
            }
            let planned = find(&ctx, doc! { "find": "c", "filter": filter.clone() }).await;
            assert_eq!(ids(&planned), ids(&scan), "case {case}: {filter}");
        }

        // Sorts the indexes provide, read whole forward and backward.
        for (path, direction) in [(single, 1), (single, -1), (x, 1), (x, -1)] {
            let sort = doc! { path: direction };
            let spec = SortSpec::parse(&sort).unwrap().unwrap();
            let scan = find(&ctx, doc! { "find": "c", "hint": { "$natural": 1 } }).await;
            for name in &names {
                let read = find(
                    &ctx,
                    doc! { "find": "c", "sort": sort.clone(), "hint": *name },
                )
                .await;
                assert_eq!(
                    ids(&read),
                    ids(&scan),
                    "case {case}: sort {sort} via {name}"
                );
                let keys: Vec<_> = read.iter().map(|d| spec.key(d).unwrap()).collect();
                for pair in keys.windows(2) {
                    assert_ne!(
                        spec.compare(&pair[0], &pair[1]),
                        std::cmp::Ordering::Greater,
                        "case {case}: sort {sort} via {name}: {read:?}"
                    );
                }
            }
        }
    }
}
