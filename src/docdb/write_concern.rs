//! Write concern: when a write is acknowledged, chosen by the client
//! (`mongo/papertrail/research/05-core-command-specifications.md`, "Write
//! concern field"; the errors are in `06-error-response-structure.md`, 3.3).
//!
//! By default a write is acknowledged once it is applied, and a crash before
//! the store's next flush loses it. A client that needs more asks for it with
//! `writeConcern`:
//!
//! | `writeConcern` | Acknowledged once the write |
//! |---|---|
//! | none, `{w: 0}`, `{w: 1}`, `{j: false}` | is applied |
//! | `{j: true}`, or any other `w`, such as `"majority"` | would survive a crash |
//!
//! There is one node, so a `w` that asks for more than one can only be given
//! the strongest promise there is. When `w` and `j` ask for different things,
//! the stronger wins.
//!
//! DocumentDB accepts any write concern, malformed ones too, and never reports
//! one as unmet (`mongo/papertrail/experiments/DocumentDB`, `write_concern.ts`).
//! Here a malformed one is an error: the client may have been asking for
//! durability.
//!
//! # Waiting
//!
//! The write has been applied by the time the wait starts, and other clients
//! can see it. If the wait fails, the reply is still `ok: 1` and says what was
//! written, with a `writeConcernError` besides: the write is there, but a
//! crash could lose it. `wtimeout` limits the wait, in milliseconds. Without
//! one, or with 0, there is no limit.
//!
//! The wait is for everything applied so far, not only for the command's own
//! writes. A write that changed nothing because of what it found, such as the
//! retry of an insert whose first reply was lost, then isn't acknowledged on
//! the strength of something that a crash could still undo.
//!
//! # Transactions
//!
//! A transaction is acknowledged by `commitTransaction`, whose write concern
//! covers all of it. Its other commands promise nothing that a crash could
//! break, and theirs is ignored.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bson::{doc, Bson, Document};
use kv::kv::{Error as KvError, KeyValueStore};

use crate::crud::{bad_value, type_mismatch};
use crate::error::{CommandError, ErrorLabel};

/// The commands that write, and so take a write concern.
const WRITES: &[&str] = &[
    "commitTransaction",
    "create",
    "createIndexes",
    "delete",
    "drop",
    "dropDatabase",
    "dropIndexes",
    "findAndModify",
    "insert",
    "update",
];

/// The code of a `writeConcernError` for a wait that ran out of time.
const TIMED_OUT: i32 = 64;

/// A command's write concern.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WriteConcern {
    /// Whether the write must be durable before it is acknowledged.
    durable: bool,
    /// How long to wait for that.
    timeout: Option<Duration>,
}

impl WriteConcern {
    /// The write concern the command `name` is acknowledged at. The default
    /// for one that doesn't write.
    pub fn parse(name: &str, body: &Document, in_transaction: bool) -> Result<Self, CommandError> {
        if !WRITES.contains(&name) || (in_transaction && name != "commitTransaction") {
            return Ok(Self::default());
        }
        let concern = match body.get("writeConcern") {
            None | Some(Bson::Null) => return Ok(Self::default()),
            Some(Bson::Document(d)) => d,
            Some(_) => return Err(type_mismatch("'writeConcern' must be a document")),
        };
        let more_than_one = match concern.get("w") {
            None | Some(Bson::Null) => false,
            Some(Bson::String(_)) => true,
            Some(w) => number(w, "w")? > 1.0,
        };
        let journaled = match concern.get("j") {
            None | Some(Bson::Null) => false,
            Some(Bson::Boolean(j)) => *j,
            Some(_) => return Err(type_mismatch("writeConcern 'j' must be a boolean")),
        };
        let timeout = match concern.get("wtimeout") {
            None | Some(Bson::Null) => None,
            Some(t) => Some(number(t, "wtimeout")? as u64)
                .filter(|&ms| ms > 0)
                .map(Duration::from_millis),
        };
        Ok(Self {
            durable: more_than_one || journaled,
            timeout,
        })
    }

    /// Waits until what the command `name` did is as durable as asked, and
    /// adds a `writeConcernError` to its reply if that fails.
    pub async fn fulfil(
        self,
        store: &dyn KeyValueStore,
        syncs: &GroupSync,
        name: &str,
        reply: &mut Document,
    ) {
        if !self.durable {
            return;
        }
        let synced = match self.timeout {
            None => syncs.sync(store).await.map_err(Some),
            Some(limit) => match tokio::time::timeout(limit, syncs.sync(store)).await {
                Ok(synced) => synced.map_err(Some),
                Err(_) => Err(None),
            },
        };
        let mut error = match synced {
            Ok(()) => return,
            Err(None) => doc! {
                "code": TIMED_OUT,
                "errmsg": "the write was applied, but not confirmed durable within 'wtimeout'",
            },
            Err(Some(e)) => {
                let e = CommandError::from(e);
                doc! {
                    "code": e.code.code(),
                    "codeName": e.code.name(),
                    "errmsg": format!(
                        "the write was applied, but couldn't be made durable: {}", e.message
                    ),
                }
            }
        };
        if name == "commitTransaction" {
            // A crash may still undo the commit. The driver can ask again,
            // and mustn't run the transaction again.
            error.insert("errorLabels", [ErrorLabel::UnknownCommitResult.name()]);
        }
        tracing::warn!(command = name, %error, "write concern not met");
        reply.insert("writeConcernError", error);
    }
}

/// A non-negative number, of any type the client may have written it in.
fn number(value: &Bson, field: &str) -> Result<f64, CommandError> {
    let n = match value {
        Bson::Int32(n) => f64::from(*n),
        Bson::Int64(n) => *n as f64,
        Bson::Double(n) => *n,
        _ => {
            return Err(type_mismatch(format!(
                "writeConcern '{field}' has the wrong type"
            )))
        }
    };
    if n >= 0.0 {
        Ok(n)
    } else {
        Err(bad_value(format!(
            "writeConcern '{field}' must not be negative"
        )))
    }
}

/// Makes writes durable, many clients' at a time: while one sync runs, those
/// who come wait for it, and then share the next.
#[derive(Default)]
pub struct GroupSync {
    /// How many have asked.
    asked: AtomicU64,
    /// Of those, how many the finished syncs cover. Locked while one runs.
    covered: tokio::sync::Mutex<u64>,
}

impl GroupSync {
    /// Returns once everything applied to `store` before the call is durable.
    pub async fn sync(&self, store: &dyn KeyValueStore) -> Result<(), KvError> {
        let ticket = self.asked.fetch_add(1, Ordering::AcqRel) + 1;
        let mut covered = self.covered.lock().await;
        if *covered >= ticket {
            return Ok(());
        }
        // Their writes were applied before they asked, so before this sync.
        let asked = self.asked.load(Ordering::Acquire);
        store.sync().await?;
        *covered = asked;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{run, Command, Connection, Context};
    use std::sync::Arc;

    fn parse(concern: Bson) -> Result<WriteConcern, i32> {
        let body = doc! { "insert": "c", "writeConcern": concern };
        WriteConcern::parse("insert", &body, false).map_err(|e| e.code.code())
    }

    #[test]
    fn what_waits_for_durability() {
        for (concern, durable) in [
            (doc! {}, false),
            (doc! { "w": 0 }, false),
            (doc! { "w": 1 }, false),
            (doc! { "w": 1.0, "j": false }, false),
            (doc! { "wtimeout": 5 }, false),
            (doc! { "j": true }, true),
            (doc! { "w": 1, "j": true }, true),
            (doc! { "w": "majority" }, true),
            (doc! { "w": 2_i64 }, true),
            // The stronger wins.
            (doc! { "w": "majority", "j": false }, true),
        ] {
            let parsed = parse(concern.clone().into()).unwrap();
            assert_eq!(parsed.durable, durable, "{concern}");
        }
        assert_eq!(parse(Bson::Null), Ok(WriteConcern::default()));
    }

    #[test]
    fn the_timeout_is_in_milliseconds_and_0_is_none() {
        let timeout = |t: Bson| parse(doc! { "wtimeout": t }.into()).unwrap().timeout;
        assert_eq!(timeout(1500_i64.into()), Some(Duration::from_millis(1500)));
        assert_eq!(timeout(1500.into()), Some(Duration::from_millis(1500)));
        assert_eq!(timeout(0.into()), None);
    }

    #[test]
    fn malformed_concerns_are_errors() {
        assert_eq!(parse("majority".into()), Err(14));
        assert_eq!(parse(doc! { "w": true }.into()), Err(14));
        assert_eq!(parse(doc! { "j": "yes" }.into()), Err(14));
        assert_eq!(parse(doc! { "w": -1 }.into()), Err(2));
        assert_eq!(parse(doc! { "wtimeout": -1 }.into()), Err(2));
        assert_eq!(parse(doc! { "wtimeout": f64::NAN }.into()), Err(2));
    }

    #[test]
    fn only_what_acknowledges_a_write_takes_one() {
        let body = doc! { "writeConcern": { "j": true } };
        let durable = |name, in_transaction| {
            WriteConcern::parse(name, &body, in_transaction)
                .unwrap()
                .durable
        };
        assert!(!durable("find", false));
        assert!(durable("insert", false));
        assert!(!durable("insert", true));
        assert!(durable("commitTransaction", true));
    }

    async fn send(ctx: &Context, body: Document) -> Document {
        let cmd = Command {
            db: "db",
            body: &body,
            sequences: &[],
            transaction: None,
        };
        run(ctx, &mut Connection::new(1), cmd).await
    }

    async fn context() -> Context {
        Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0)
    }

    fn insert(id: i32, concern: Document) -> Document {
        doc! { "insert": "c", "documents": [{ "_id": id }], "writeConcern": concern }
    }

    #[tokio::test]
    async fn a_wait_that_times_out_still_reports_the_write() {
        let ctx = context().await;
        // A sync that never ends.
        let stuck = ctx.syncs.covered.lock().await;
        let reply = send(&ctx, insert(1, doc! { "j": true, "wtimeout": 20 })).await;
        assert_eq!(reply.get_i32("ok").ok(), Some(1), "{reply}");
        assert_eq!(reply.get_i32("n").ok(), Some(1), "{reply}");
        let error = reply.get_document("writeConcernError").unwrap();
        assert_eq!(error.get_i32("code").ok(), Some(64));
        assert!(!error.contains_key("errorLabels"));

        // Others don't wait for it.
        let reply = send(&ctx, insert(2, doc! { "w": 1 })).await;
        assert_eq!(reply, doc! { "n": 1, "ok": 1 });

        drop(stuck);
        let reply = send(&ctx, insert(3, doc! { "j": true, "wtimeout": 5000 })).await;
        assert_eq!(reply, doc! { "n": 1, "ok": 1 });
        // A write error doesn't hide that the wait was needed.
        let _stuck = ctx.syncs.covered.lock().await;
        let reply = send(&ctx, insert(3, doc! { "j": true, "wtimeout": 20 })).await;
        assert!(reply.contains_key("writeErrors"), "{reply}");
        assert!(reply.contains_key("writeConcernError"), "{reply}");
    }

    #[tokio::test]
    async fn a_commit_waits_and_can_be_sent_again() {
        let ctx = context().await;
        let id = bson::Binary {
            subtype: bson::spec::BinarySubtype::Uuid,
            bytes: vec![1; 16],
        };
        let fields = doc! { "lsid": { "id": id }, "txnNumber": 1_i64, "autocommit": false };
        let stuck = ctx.syncs.covered.lock().await;
        let mut body = insert(1, doc! { "j": true, "wtimeout": 20 });
        body.insert("startTransaction", true);
        body.extend(fields.clone());
        assert_eq!(send(&ctx, body).await, doc! { "n": 1, "ok": 1 });

        let mut commit =
            doc! { "commitTransaction": 1, "writeConcern": { "w": "majority", "wtimeout": 20 } };
        commit.extend(fields);
        let reply = send(&ctx, commit.clone()).await;
        assert_eq!(reply.get_i32("ok").ok(), Some(1), "{reply}");
        let error = reply.get_document("writeConcernError").unwrap();
        assert_eq!(
            error.get_array("errorLabels").unwrap(),
            &vec![Bson::from("UnknownTransactionCommitResult")]
        );
        // Asked again, it waits again.
        let reply = send(&ctx, commit.clone()).await;
        assert!(reply.contains_key("writeConcernError"), "{reply}");
        drop(stuck);
        assert_eq!(send(&ctx, commit).await, doc! { "ok": 1 });
    }

    #[tokio::test]
    async fn a_store_that_fails_is_reported() {
        let ctx = context().await;
        ctx.store.close().await.unwrap();
        let concern = parse(doc! { "j": true }.into()).unwrap();
        let mut reply = doc! { "ok": 1 };
        concern
            .fulfil(&*ctx.store, &ctx.syncs, "insert", &mut reply)
            .await;
        let error = reply.get_document("writeConcernError").unwrap();
        assert!(error.get_i32("code").unwrap() > 0, "{error}");
        // The failure isn't remembered as a success.
        assert_eq!(*ctx.syncs.covered.lock().await, 0);
    }

    #[tokio::test]
    async fn those_who_wait_together_share_a_sync() {
        let ctx = context().await;
        let running = ctx.syncs.covered.lock().await;
        let waiting = futures::future::join_all((0..10).map(|_| ctx.syncs.sync(&*ctx.store)));
        let release = async move {
            tokio::task::yield_now().await;
            drop(running);
        };
        let (results, ()) = tokio::join!(waiting, release);
        assert!(results.iter().all(Result::is_ok));
        // The first in line covered all ten.
        assert_eq!(*ctx.syncs.covered.lock().await, 10);
    }
}
