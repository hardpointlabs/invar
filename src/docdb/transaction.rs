//! Client transactions: several commands in one store transaction
//! (`rfcs/0000-docdb-transactions.md`; the fields are in
//! `mongo/papertrail/research/07-session-cursor-state.md`, 2.8).
//!
//! A transaction is named by its session (`lsid`) and a number the client
//! increases with each one (`txnNumber`). Its commands carry both, and
//! `autocommit: false`; the first also has `startTransaction: true`. It ends
//! with `commitTransaction` or `abortTransaction`. [`Transactions`] holds
//! each session's latest transaction. A session's commands run one at a time,
//! whichever connections they come over.
//!
//! # One snapshot, one commit
//!
//! The first command begins a store transaction, and every later one runs in
//! it: they read its snapshot and each other's writes, and nothing is visible
//! outside until the commit applies all of it. Isolation is the store's:
//! snapshot isolation, with write conflicts found at the commit.
//!
//! # Errors abort
//!
//! Any error, a write error in an `ok: 1` reply included, aborts the
//! transaction at once: a command that failed part-way can't be undone on its
//! own. Later commands get `NoSuchTransaction`. Nothing is rerun here, since
//! only the client knows what led to its writes. Errors after which it can
//! run the whole transaction again are labelled
//! [`ErrorLabel::TransientTransaction`].
//!
//! # Commits are remembered
//!
//! A client that loses its connection during `commitTransaction` sends it
//! again, and must be told what happened: if it took a commit for lost and
//! ran the transaction again, its writes would apply twice. So the commit
//! writes a record of itself, under the session's key
//! ([`crate::namespace::transaction_key`]), in the same store transaction as
//! the data. The record is there if and only if the data is, after a crash or
//! a change of writer too. It expires with the session.
//!
//! When the store can't say whether a commit was applied, the client gets
//! [`ErrorLabel::UnknownCommitResult`], and the commit it sends next is
//! answered from the record.
//!
//! # Gates and expiry
//!
//! A write takes its collection's read gate (see [`document::gate`]), which
//! the transaction holds until it ends. As the gate comes after the
//! snapshot, a collection whose catalog changed in between fails the
//! transaction. Waiting for a gate is cut off after [`GATE_TIMEOUT`]: DDL
//! holding it may itself wait for a gate this transaction holds.
//!
//! A transaction open for longer than its lifetime is aborted, which
//! releases its gates and its snapshot ([`Transactions::expire`]).

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bson::spec::BinarySubtype;
use bson::{doc, Bson, Document};
use document::{CatalogMark, CatalogReadGuard, Keyspace};
use kv::kv::{Entry, Error as KvError, Tx, TxIsolation};
use tokio::time::Instant;

use crate::command::{dispatch, Command, Context};
use crate::crud::{bad_value, type_mismatch};
use crate::cursor::CursorRegistry;
use crate::error::{CommandError, ErrorCode, ErrorLabel};
use crate::namespace::transaction_key;

/// Advertised as `logicalSessionTimeoutMinutes`: a client stops using a
/// session idle for this long.
pub const SESSION_TIMEOUT_MINUTES: i32 = 30;
const SESSION_TIMEOUT: Duration = Duration::from_secs(SESSION_TIMEOUT_MINUTES as u64 * 60);

/// How long a transaction may stay open.
pub const DEFAULT_LIFETIME: Duration = Duration::from_secs(60);

/// How long a write in a transaction waits for its collection's gate.
const GATE_TIMEOUT: Duration = Duration::from_secs(1);

/// How long a repeated commit waits for the store to confirm that the first
/// one is durable.
const CONFIRM_TIMEOUT: Duration = Duration::from_secs(5);

/// The commands that can run in a transaction, besides the two that end it.
const SUPPORTED: &[&str] = &[
    "aggregate",
    "delete",
    "distinct",
    "find",
    "findAndModify",
    "getMore",
    "insert",
    "killCursors",
    "update",
];

/// A session's id: the UUID in `lsid`.
pub type SessionId = [u8; 16];

/// Names a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionId {
    pub session: SessionId,
    pub number: i64,
}

/// The transaction fields of a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionFields {
    pub id: TransactionId,
    /// Whether this is the transaction's first command.
    pub start: bool,
}

impl TransactionFields {
    /// `None` for a command outside any transaction.
    pub fn parse(body: &Document) -> Result<Option<Self>, CommandError> {
        let start = match body.get("startTransaction") {
            None => false,
            Some(Bson::Boolean(true)) => true,
            Some(_) => return Err(bad_value("'startTransaction' must be true")),
        };
        match body.get("autocommit") {
            None if start => return Err(bad_value("'startTransaction' needs 'autocommit: false'")),
            // A retryable write. Running it as a plain write would apply it
            // twice if the client sent it twice.
            None if body.contains_key("txnNumber") => {
                return Err(CommandError::new(
                    ErrorCode::IllegalOperation,
                    "Transaction numbers are only allowed in a transaction: \
                     retryable writes are not supported",
                ))
            }
            None => return Ok(None),
            Some(Bson::Boolean(false)) => {}
            Some(_) => return Err(bad_value("'autocommit' must be false")),
        }
        let number = match body.get("txnNumber") {
            Some(Bson::Int64(n)) if *n >= 0 => *n,
            Some(Bson::Int64(_)) => return Err(bad_value("'txnNumber' must not be negative")),
            Some(_) => return Err(type_mismatch("'txnNumber' must be an int64")),
            None => return Err(bad_value("a transaction needs a 'txnNumber'")),
        };
        let session = match body.get("lsid") {
            Some(lsid) => session_id(lsid)?,
            None => return Err(bad_value("a transaction needs an 'lsid'")),
        };
        Ok(Some(Self {
            id: TransactionId { session, number },
            start,
        }))
    }
}

/// Parses `{id: <UUID>}`.
fn session_id(lsid: &Bson) -> Result<SessionId, CommandError> {
    let id = match lsid {
        Bson::Document(d) => d.get("id"),
        _ => None,
    };
    match id {
        Some(Bson::Binary(b)) if b.subtype == BinarySubtype::Uuid => b.bytes.as_slice().try_into(),
        _ => return Err(type_mismatch("a session id must be {id: <UUID>}")),
    }
    .map_err(|_| bad_value("a session id's UUID must be 16 bytes"))
}

/// An open transaction. Dropping it aborts it.
pub struct Transaction {
    id: TransactionId,
    /// `None` only once it has been taken to commit.
    tx: Option<Box<dyn Tx>>,
    /// The read gates of the collections written, by internal prefix.
    gates: Mutex<HashMap<Vec<u8>, CatalogReadGuard>>,
    /// Taken before the snapshot.
    mark: CatalogMark,
    expires_at: Instant,
}

impl Transaction {
    pub fn id(&self) -> TransactionId {
        self.id
    }

    fn tx(&self) -> &dyn Tx {
        &**self.tx.as_ref().expect("taken only to commit")
    }

    /// Takes a collection's read gate, unless the transaction has it.
    async fn hold_gate(&self, ctx: &Context, keyspace: &Keyspace) -> Result<(), CommandError> {
        if self.gates().contains_key(&keyspace.internal) {
            return Ok(());
        }
        let Ok(gate) = tokio::time::timeout(GATE_TIMEOUT, ctx.gates.read(keyspace)).await else {
            return Err(CommandError::new(
                ErrorCode::LockTimeout,
                "the collection is being indexed or dropped",
            ));
        };
        if ctx.gates.changed_since(&self.mark, keyspace) {
            return Err(CommandError::new(
                ErrorCode::WriteConflict,
                "the collection was indexed or dropped after the transaction started",
            ));
        }
        self.gates().insert(keyspace.internal.clone(), gate);
        Ok(())
    }

    fn gates(&self) -> std::sync::MutexGuard<'_, HashMap<Vec<u8>, CatalogReadGuard>> {
        self.gates.lock().expect("transaction gates mutex poisoned")
    }

    /// Whether it may have written something: every write takes a gate.
    fn wrote(&self) -> bool {
        !self.gates().is_empty()
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            tx.discard();
        }
    }
}

/// The store transaction a command runs in: one of its own, or the client's
/// transaction, which outlives the command, so that committing or discarding
/// does nothing.
pub enum CommandTx<'a> {
    Own(Box<dyn Tx>),
    Client(&'a dyn Tx),
}

impl<'a> CommandTx<'a> {
    pub async fn begin(
        ctx: &Context,
        transaction: Option<&'a Transaction>,
        mutating: bool,
    ) -> Result<CommandTx<'a>, KvError> {
        Ok(match transaction {
            Some(t) => CommandTx::Client(t.tx()),
            None => CommandTx::Own(ctx.store.begin(mutating, TxIsolation::Snapshot).await?),
        })
    }

    pub async fn commit(self) -> Result<(), KvError> {
        match self {
            CommandTx::Own(tx) => tx.commit().await.map(|_| ()),
            CommandTx::Client(_) => Ok(()),
        }
    }

    pub fn discard(self) {
        if let CommandTx::Own(tx) = self {
            tx.discard();
        }
    }
}

impl Deref for CommandTx<'_> {
    type Target = dyn Tx;

    fn deref(&self) -> &Self::Target {
        match self {
            CommandTx::Own(tx) => &**tx,
            CommandTx::Client(tx) => *tx,
        }
    }
}

/// Takes the read gate a write to a collection needs. Outside a transaction
/// the caller holds it; in one, the transaction does.
pub async fn write_gate(
    ctx: &Context,
    transaction: Option<&Transaction>,
    keyspace: &Keyspace,
) -> Result<Option<CatalogReadGuard>, CommandError> {
    match transaction {
        Some(t) => t.hold_gate(ctx, keyspace).await.map(|()| None),
        None => Ok(Some(ctx.gates.read(keyspace).await)),
    }
}

/// Where a session's latest transaction is.
enum State {
    Open(Transaction),
    Committed,
    /// A commit was sent to the store, which didn't say whether it was
    /// applied.
    Unknown,
    /// Aborted, with what a later command or commit is told.
    Aborted(CommandError),
}

struct Session {
    /// The latest transaction's number and state.
    latest: Option<(i64, State)>,
    last_used: Instant,
}

/// Every session that has used a transaction.
pub struct Transactions {
    sessions: Mutex<HashMap<SessionId, Arc<tokio::sync::Mutex<Session>>>>,
    lifetime: Duration,
}

impl Default for Transactions {
    fn default() -> Self {
        Self::new(DEFAULT_LIFETIME)
    }
}

impl Transactions {
    pub fn new(lifetime: Duration) -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            lifetime,
        }
    }

    fn sessions(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<SessionId, Arc<tokio::sync::Mutex<Session>>>> {
        self.sessions.lock().expect("sessions mutex poisoned")
    }

    /// The session's entry, for the caller to lock while it runs a command.
    fn session(&self, id: SessionId) -> Arc<tokio::sync::Mutex<Session>> {
        self.sessions()
            .entry(id)
            .or_insert_with(|| {
                Arc::new(tokio::sync::Mutex::new(Session {
                    latest: None,
                    last_used: Instant::now(),
                }))
            })
            .clone()
    }

    /// Aborts the transactions open for longer than their lifetime, and
    /// forgets the sessions that have timed out. A transaction with a command
    /// running is left for the next call.
    pub fn expire(&self, cursors: &CursorRegistry) {
        self.sessions().retain(|_, entry| {
            // Whoever is about to lock the entry holds a reference, and a new
            // one can't be taken while the map is locked.
            let unused = Arc::strong_count(entry) == 1;
            let Ok(mut session) = entry.try_lock() else {
                return true;
            };
            session.expire(cursors);
            let open = matches!(session.latest, Some((_, State::Open(_))));
            open || !unused || session.last_used.elapsed() < SESSION_TIMEOUT
        });
    }
}

impl Session {
    /// Aborts the open transaction if it is past its lifetime.
    fn expire(&mut self, cursors: &CursorRegistry) {
        if let Some((_, State::Open(t))) = &self.latest {
            if t.expires_at <= Instant::now() {
                tracing::debug!(number = t.id.number, "transaction expired");
                self.abort("it was open for too long", cursors);
            }
        }
    }

    /// Aborts the open transaction, if there is one.
    fn abort(&mut self, why: &str, cursors: &CursorRegistry) {
        if let Some((number, State::Open(t))) = &self.latest {
            cursors.kill_transaction(t.id);
            let error = aborted(*number, why);
            self.latest = Some((*number, State::Aborted(error)));
        }
    }

    /// Takes the transaction `id` out to run a command in it. Until it is put
    /// back it counts as aborted, so a command cut off part-way can't leave
    /// it open.
    fn take(&mut self, id: TransactionId) -> Result<Transaction, CommandError> {
        let Some((number, state)) = &mut self.latest else {
            return Err(not_open(id.number));
        };
        if id.number < *number {
            return Err(too_old(id.number, *number));
        }
        if id.number > *number {
            return Err(not_open(id.number));
        }
        let interrupted = State::Aborted(aborted(*number, "a command in it was interrupted"));
        match std::mem::replace(state, interrupted) {
            State::Open(t) => Ok(t),
            other => {
                let error = match &other {
                    State::Aborted(e) => e.clone(),
                    _ => CommandError::new(
                        ErrorCode::TransactionCommitted,
                        format!("transaction {number} has been committed"),
                    ),
                };
                *state = other;
                Err(error)
            }
        }
    }
}

fn transient(code: ErrorCode, message: String) -> CommandError {
    CommandError::new(code, message).with_label(ErrorLabel::TransientTransaction)
}

fn aborted(number: i64, why: &str) -> CommandError {
    transient(
        ErrorCode::NoSuchTransaction,
        format!("transaction {number} was aborted: {why}"),
    )
}

fn not_open(number: i64) -> CommandError {
    transient(
        ErrorCode::NoSuchTransaction,
        format!("transaction {number} is not open on this session"),
    )
}

fn too_old(number: i64, latest: i64) -> CommandError {
    CommandError::new(
        ErrorCode::TransactionTooOld,
        format!("transaction {number} is older than the session's latest, {latest}"),
    )
}

/// Labels an error of a command in a transaction, if running the whole
/// transaction again may succeed. It has been aborted, so nothing of it was
/// applied.
fn label_error(e: CommandError) -> CommandError {
    match e.code {
        ErrorCode::WriteConflict
        | ErrorCode::LockTimeout
        | ErrorCode::NoSuchTransaction
        | ErrorCode::ShutdownInProgress
        | ErrorCode::NotWritablePrimary => e.with_label(ErrorLabel::TransientTransaction),
        _ => e,
    }
}

/// Runs a command that belongs to a transaction, starting or ending the
/// transaction if that's what it does.
pub async fn run(
    ctx: &Context,
    fields: TransactionFields,
    name: &str,
    cmd: Command<'_>,
) -> Result<Document, CommandError> {
    let ends = matches!(name, "commitTransaction" | "abortTransaction");
    if ends && fields.start {
        return Err(bad_value(format!("{name} can't start a transaction")));
    }
    let entry = ctx.transactions.session(fields.id.session);
    let mut session = entry.lock().await;
    session.last_used = Instant::now();
    session.expire(&ctx.cursors);
    match name {
        "commitTransaction" => return commit(ctx, &mut session, fields.id).await,
        "abortTransaction" => return abort(ctx, &mut session, fields.id),
        _ => {}
    }

    if fields.start {
        start(ctx, &mut session, fields.id)
            .await
            .map_err(label_error)?;
    }
    let transaction = session.take(fields.id)?;
    let result = if SUPPORTED.contains(&name) {
        let cmd = Command {
            transaction: Some(&transaction),
            ..cmd
        };
        dispatch(ctx, name, cmd).await
    } else {
        Err(CommandError::new(
            ErrorCode::OperationNotSupportedInTransaction,
            format!("'{name}' can't run in a transaction"),
        ))
    };
    let failed = match &result {
        Ok(reply) => reply.contains_key("writeErrors"),
        Err(_) => true,
    };
    session.latest = Some((fields.id.number, State::Open(transaction)));
    session.last_used = Instant::now();
    if failed {
        session.abort("a command in it failed", &ctx.cursors);
    }
    result.map_err(label_error)
}

/// Opens transaction `id`, aborting an older one still open.
async fn start(
    ctx: &Context,
    session: &mut Session,
    id: TransactionId,
) -> Result<(), CommandError> {
    match &session.latest {
        Some((latest, _)) if id.number < *latest => return Err(too_old(id.number, *latest)),
        Some((latest, _)) if id.number == *latest => {
            return Err(bad_value(format!(
                "transaction {} was already started on this session",
                id.number
            )))
        }
        _ => {}
    }
    session.abort("the session started another", &ctx.cursors);

    let mark = ctx.gates.mark();
    let transaction = Transaction {
        id,
        tx: Some(ctx.store.begin(true, TxIsolation::Snapshot).await?),
        gates: Mutex::new(HashMap::new()),
        mark,
        expires_at: Instant::now() + ctx.transactions.lifetime,
    };
    if session.latest.is_none() {
        // Not a session this process knows: an earlier one may have.
        if let Some(latest) = committed_number(transaction.tx(), id.session).await? {
            if id.number <= latest {
                return Err(too_old(id.number, latest));
            }
        }
    }
    session.latest = Some((id.number, State::Open(transaction)));
    Ok(())
}

/// The number of the last transaction the session committed that wrote
/// something, from its record.
async fn committed_number(tx: &dyn Tx, session: SessionId) -> Result<Option<i64>, CommandError> {
    match tx.get(&transaction_key(&session)).await {
        Ok(item) => match item.value().try_into() {
            Ok(bytes) => Ok(Some(i64::from_be_bytes(bytes))),
            Err(_) => Err(CommandError::new(
                ErrorCode::InternalError,
                "corrupt transaction record",
            )),
        },
        Err(KvError::KeyNotFound) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// `commitTransaction`: commits an open transaction, or answers for one that
/// has ended.
async fn commit(
    ctx: &Context,
    session: &mut Session,
    id: TransactionId,
) -> Result<Document, CommandError> {
    match &session.latest {
        Some((latest, _)) if id.number < *latest => return Err(too_old(id.number, *latest)),
        Some((latest, state)) if id.number == *latest => match state {
            State::Open(_) => {}
            State::Committed => return Ok(doc! { "ok": 1 }),
            State::Unknown => return settle(ctx, session, id).await,
            State::Aborted(e) => return Err(e.clone()),
        },
        // Not one this process knows, or no longer.
        _ => return settle(ctx, session, id).await,
    }

    let mut transaction = session.take(id)?;
    ctx.cursors.kill_transaction(id);
    if !transaction.wrote() {
        // Nothing to apply, and nothing to remember: if this is asked again
        // of a process that doesn't know, running it again is harmless.
        session.latest = Some((id.number, State::Committed));
        return Ok(doc! { "ok": 1 });
    }
    let tx = transaction.tx.take().expect("open");
    let record = Entry::new(
        transaction_key(&id.session),
        id.number.to_be_bytes().to_vec(),
    )
    .ttl(SESSION_TIMEOUT);
    if let Err(e) = tx.set(record) {
        tx.discard();
        return Err(e.into());
    }
    // From here until the store answers, the commit may have been applied.
    session.latest = Some((id.number, State::Unknown));
    let committed = tx.commit().await;
    // Its gates are held until here.
    drop(transaction);
    let (state, result) = match committed {
        Ok(_) => {
            kv::crash_point!("docdb.transaction.after_commit");
            (State::Committed, Ok(doc! { "ok": 1 }))
        }
        Err(KvError::Conflict) => {
            let e = transient(
                ErrorCode::WriteConflict,
                format!(
                    "transaction {} was aborted: it conflicts with another write",
                    id.number
                ),
            );
            (State::Aborted(e.clone()), Err(e))
        }
        Err(e) => (State::Unknown, Err(unknown(e.into()))),
    };
    session.latest = Some((id.number, state));
    result
}

fn unknown(e: CommandError) -> CommandError {
    e.with_label(ErrorLabel::UnknownCommitResult)
}

/// Finds out from the store whether transaction `id` committed, when this
/// process can't tell.
async fn settle(
    ctx: &Context,
    session: &mut Session,
    id: TransactionId,
) -> Result<Document, CommandError> {
    // A commit the store has applied but not confirmed durable is flushed
    // before it is reported. Flushing first also shows that the store still
    // works, so that a record that isn't there won't appear later.
    let confirm = async {
        ctx.store.sync().await?;
        let tx = ctx.store.begin(false, TxIsolation::Snapshot).await?;
        let number = committed_number(&*tx, id.session).await;
        tx.discard();
        number
    };
    let committed = match tokio::time::timeout(CONFIRM_TIMEOUT, confirm).await {
        Ok(Ok(number)) => number,
        Ok(Err(e)) => return Err(unknown(e)),
        Err(_) => return Err(unknown(KvError::Timeout.into())),
    };
    let known = matches!(&session.latest, Some((latest, _)) if *latest == id.number);
    let (state, result) = match committed {
        Some(n) if n == id.number => (State::Committed, Ok(doc! { "ok": 1 })),
        Some(n) if n > id.number => return Err(too_old(id.number, n)),
        _ => {
            let e = not_open(id.number);
            (State::Aborted(e.clone()), Err(e))
        }
    };
    if known {
        session.latest = Some((id.number, state));
    }
    result
}

/// `abortTransaction`.
fn abort(
    ctx: &Context,
    session: &mut Session,
    id: TransactionId,
) -> Result<Document, CommandError> {
    match session.take(id) {
        Ok(transaction) => {
            ctx.cursors.kill_transaction(id);
            drop(transaction);
            let error = aborted(id.number, "the client aborted it");
            session.latest = Some((id.number, State::Aborted(error)));
            Ok(doc! { "ok": 1 })
        }
        // There's nothing to run again.
        Err(e) => Err(CommandError { label: None, ..e }),
    }
}

/// `endSessions`: the client is done with these sessions. Aborts what they
/// have open and forgets them.
pub async fn end_sessions(ctx: &Context, body: &Document) -> Result<Document, CommandError> {
    let Some(Bson::Array(ids)) = body.get("endSessions") else {
        return Err(type_mismatch("'endSessions' must be an array of sessions"));
    };
    let ids = ids
        .iter()
        .map(session_id)
        .collect::<Result<Vec<_>, CommandError>>()?;
    for id in ids {
        let Some(entry) = ctx.transactions.sessions().get(&id).cloned() else {
            continue;
        };
        entry.lock().await.abort("its session ended", &ctx.cursors);
        let mut sessions = ctx.transactions.sessions();
        // The map's reference and ours: no command is waiting for it.
        if Arc::strong_count(&entry) == 2 {
            sessions.remove(&id);
        }
    }
    Ok(doc! { "ok": 1 })
}

/// Rejects a read concern that promises what a read can't keep. Outside a
/// transaction each batch of a cursor is read from a snapshot of its own (see
/// [`crate::cursor`]), and no read can choose the time of its snapshot. Other
/// read concerns are met by any read, and ignored.
pub fn check_read_concern(body: &Document, in_transaction: bool) -> Result<(), CommandError> {
    let Some(Bson::Document(concern)) = body.get("readConcern") else {
        return Ok(());
    };
    if concern.contains_key("atClusterTime") {
        return Err(bad_value("readConcern 'atClusterTime' is not supported"));
    }
    if !in_transaction && matches!(concern.get_str("level"), Ok("snapshot")) {
        return Err(bad_value(
            "readConcern level 'snapshot' is only supported in a transaction",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{run as run_command, Connection};
    use kv::kv::KeyValueStore;

    /// A store of each backend, with what keeps it on disk.
    async fn stores() -> Vec<(
        &'static str,
        Arc<dyn KeyValueStore>,
        Option<tempfile::TempDir>,
    )> {
        let dir = tempfile::tempdir().unwrap();
        let fjall = kv::fjall::FjallDb::temporary(dir.path()).unwrap();
        vec![
            (
                "slate",
                Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()),
                None,
            ),
            ("fjall", Arc::new(fjall), Some(dir)),
        ]
    }

    async fn send(ctx: &Context, body: Document) -> Document {
        let cmd = Command {
            db: "db",
            body: &body,
            sequences: &[],
            transaction: None,
        };
        run_command(ctx, &mut Connection::new(1), cmd).await
    }

    async fn ok(ctx: &Context, body: Document) -> Document {
        let reply = send(ctx, body.clone()).await;
        assert_eq!(reply.get_i32("ok").ok(), Some(1), "{body}: {reply}");
        assert!(!reply.contains_key("writeErrors"), "{body}: {reply}");
        reply
    }

    /// The code and label of a command that must fail.
    async fn fails(ctx: &Context, body: Document) -> (i32, Option<String>) {
        let reply = send(ctx, body.clone()).await;
        assert_eq!(reply.get_i32("ok").ok(), Some(0), "{body}: {reply}");
        let label = reply
            .get_array("errorLabels")
            .ok()
            .map(|l| l[0].as_str().unwrap().to_string());
        (reply.get_i32("code").unwrap(), label)
    }

    fn transient(code: i32) -> (i32, Option<String>) {
        (code, Some("TransientTransactionError".into()))
    }

    /// A client's transaction: adds its fields to commands.
    struct Txn(u8, i64);

    impl Txn {
        fn next(&self, mut body: Document) -> Document {
            body.insert(
                "lsid",
                doc! { "id": bson::Binary { subtype: BinarySubtype::Uuid, bytes: vec![self.0; 16] } },
            );
            body.insert("txnNumber", self.1);
            body.insert("autocommit", false);
            body
        }

        fn first(&self, body: Document) -> Document {
            let mut body = self.next(body);
            body.insert("startTransaction", true);
            body
        }

        fn commit(&self) -> Document {
            self.next(doc! { "commitTransaction": 1 })
        }

        fn abort(&self) -> Document {
            self.next(doc! { "abortTransaction": 1 })
        }
    }

    fn insert(id: i32) -> Document {
        doc! { "insert": "c", "documents": [{ "_id": id, "v": id }] }
    }

    fn set(id: i32, v: i32) -> Document {
        doc! { "update": "c", "updates": [{ "q": { "_id": id }, "u": { "$set": { "v": v } } }] }
    }

    fn docs(reply: &Document) -> Vec<(i32, i32)> {
        reply
            .get_document("cursor")
            .unwrap()
            .get_array("firstBatch")
            .unwrap()
            .iter()
            .map(|d| {
                let d = d.as_document().unwrap();
                (d.get_i32("_id").unwrap(), d.get_i32("v").unwrap())
            })
            .collect()
    }

    async fn all(ctx: &Context) -> Vec<(i32, i32)> {
        docs(&ok(ctx, doc! { "find": "c" }).await)
    }

    #[tokio::test]
    async fn a_transaction_is_isolated_and_commits_at_once() {
        for (name, store, _dir) in stores().await {
            let ctx = Context::new(store, 16);
            ok(&ctx, insert(1)).await;
            let t = Txn(1, 1);
            ok(&ctx, t.first(set(1, 10))).await;
            ok(&ctx, t.next(insert(2))).await;
            // Fjall's transactions are serializable: having read the whole
            // collection, this one would conflict with an insert into it.
            let mut others = vec![];
            if name == "slate" {
                ok(&ctx, insert(3)).await;
                others.push((3, 3));
            }
            // Its own writes and its snapshot, by scan and by _id.
            let seen = ok(&ctx, t.next(doc! { "find": "c" })).await;
            assert_eq!(docs(&seen), [(1, 10), (2, 2)], "{name}");
            let seen = ok(&ctx, t.next(doc! { "find": "c", "filter": { "_id": 3 } })).await;
            assert_eq!(docs(&seen), [], "{name}");
            let outside = [&[(1, 1)], &others[..]].concat();
            assert_eq!(all(&ctx).await, outside, "{name}");

            // Sent twice, a commit is answered twice.
            ok(&ctx, t.commit()).await;
            ok(&ctx, t.commit()).await;
            let applied = [&[(1, 10), (2, 2)], &others[..]].concat();
            assert_eq!(all(&ctx).await, applied, "{name}");
            assert_eq!(fails(&ctx, t.abort()).await, (256, None), "{name}");
            assert_eq!(fails(&ctx, t.next(insert(4))).await.0, 256, "{name}");

            // The session goes on with its next number, and not back.
            let t2 = Txn(1, 2);
            ok(&ctx, t2.first(insert(5))).await;
            ok(&ctx, t2.abort()).await;
            assert_eq!(all(&ctx).await, applied, "{name}");
            assert_eq!(fails(&ctx, t2.commit()).await, transient(251), "{name}");
            assert_eq!(fails(&ctx, t2.abort()).await, (251, None), "{name}");
            assert_eq!(fails(&ctx, t.first(insert(5))).await, (225, None), "{name}");
            assert_eq!(fails(&ctx, t.commit()).await, (225, None), "{name}");
        }
    }

    #[tokio::test]
    async fn the_second_of_two_conflicting_commits_fails() {
        for (name, store, _dir) in stores().await {
            let ctx = Context::new(store, 16);
            ok(&ctx, insert(1)).await;
            let (a, b) = (Txn(1, 1), Txn(2, 1));
            for t in [&a, &b] {
                ok(&ctx, t.first(set(1, t.0 as i32 * 100))).await;
                ok(&ctx, t.next(insert(t.0 as i32 * 10))).await;
            }
            ok(&ctx, a.commit()).await;
            // The same answer each time, and nothing applied.
            assert_eq!(fails(&ctx, b.commit()).await, transient(112), "{name}");
            assert_eq!(fails(&ctx, b.commit()).await, transient(112), "{name}");
            assert_eq!(all(&ctx).await, [(1, 100), (10, 10)], "{name}");

            // Against a write outside any transaction too, which isn't held up.
            let c = Txn(2, 2);
            ok(&ctx, c.first(set(1, 7))).await;
            ok(&ctx, set(1, 8)).await;
            assert_eq!(fails(&ctx, c.commit()).await, transient(112), "{name}");
            assert_eq!(all(&ctx).await, [(1, 8), (10, 10)], "{name}");
        }
    }

    /// A process that didn't see the commit answers a repeated one from the
    /// store: a client told otherwise would apply its writes twice.
    #[tokio::test]
    async fn another_process_knows_what_committed() {
        for (name, store, _dir) in stores().await {
            let (t, lost) = (Txn(1, 5), Txn(2, 5));
            {
                let ctx = Context::new(store.clone(), 16);
                ok(&ctx, t.first(insert(1))).await;
                ok(&ctx, t.commit()).await;
                ok(&ctx, lost.first(insert(2))).await;
            }
            let ctx = Context::new(store, 16);
            ok(&ctx, t.commit()).await;
            ok(&ctx, t.commit()).await;
            assert_eq!(fails(&ctx, lost.commit()).await, transient(251), "{name}");
            assert_eq!(fails(&ctx, lost.next(insert(3))).await, transient(251));
            // Nor does it start one again, or an earlier one.
            for number in [4, 5] {
                let again = Txn(1, number).first(insert(9));
                assert_eq!(fails(&ctx, again).await, (225, None), "{name}");
            }
            assert_eq!(fails(&ctx, Txn(1, 4).commit()).await, (225, None));
            assert_eq!(all(&ctx).await, [(1, 1)], "{name}");
            // The record is no collection of anybody's.
            let listed = ok(&ctx, doc! { "listDatabases": 1 }).await;
            assert_eq!(listed.get_array("databases").unwrap().len(), 1, "{name}");
        }
    }

    #[tokio::test]
    async fn any_error_aborts() {
        for (name, store, _dir) in stores().await {
            let ctx = Context::new(store, 16);
            let index = doc! { "createIndexes": "c", "indexes": [{ "key": { "u": 1 }, "name": "u", "unique": true }] };
            ok(&ctx, index).await;
            let seed = doc! { "insert": "c", "documents": [{ "_id": 1, "v": 1 }, { "_id": 2, "v": 2, "u": 0 }] };
            ok(&ctx, seed).await;
            let bad: [(Document, Option<i32>); 5] = [
                (insert(1), None),
                // Fails at its second document, having written the first.
                (
                    doc! { "update": "c", "updates": [{ "q": {}, "u": { "$set": { "u": 5 } }, "multi": true }] },
                    None,
                ),
                (doc! { "find": "c", "filter": { "$bogus": 1 } }, Some(2)),
                (doc! { "create": "d" }, Some(263)),
                (doc! { "nope": 1 }, Some(263)),
            ];
            for (n, (body, code)) in (1i64..).zip(bad) {
                let t = Txn(1, n);
                let other = doc! { "insert": "other", "documents": [{ "_id": n }] };
                ok(&ctx, t.first(other)).await;
                match code {
                    Some(code) => {
                        assert_eq!(fails(&ctx, t.next(body)).await, (code, None), "{name}")
                    }
                    None => {
                        let reply = send(&ctx, t.next(body)).await;
                        let errors = reply.get_array("writeErrors").unwrap();
                        let error = errors[0].as_document().unwrap();
                        assert_eq!(error.get_i32("code").unwrap(), 11000, "{name}");
                    }
                }
                assert_eq!(fails(&ctx, t.next(insert(3))).await, transient(251));
                assert_eq!(fails(&ctx, t.commit()).await, transient(251), "{name}");
                let left = ok(&ctx, doc! { "find": "c", "projection": { "u": 0 } }).await;
                assert_eq!(docs(&left), [(1, 1), (2, 2)], "{name}");
                assert_eq!(docs(&ok(&ctx, doc! { "find": "other" }).await), []);
            }
        }
    }

    #[tokio::test]
    async fn abandoned_transactions_expire_and_release_their_gates() {
        for (name, store, _dir) in stores().await {
            let mut ctx = Context::new(store, 16);
            ctx.transactions = Transactions::new(Duration::from_millis(200));
            ok(&ctx, insert(1)).await;
            let t = Txn(1, 1);
            ok(&ctx, t.first(set(1, 5))).await;
            let index =
                doc! { "createIndexes": "c", "indexes": [{ "key": { "v": 1 }, "name": "v" }] };
            let build = ok(&ctx, index);
            tokio::pin!(build);
            // The transaction wrote to the collection, so the build waits.
            assert!(tokio::time::timeout(Duration::from_millis(50), &mut build)
                .await
                .is_err());
            ctx.transactions.expire(&ctx.cursors);
            tokio::time::sleep(Duration::from_millis(200)).await;
            ctx.transactions.expire(&ctx.cursors);
            build.await;
            assert_eq!(fails(&ctx, t.commit()).await, transient(251), "{name}");
            assert_eq!(all(&ctx).await, [(1, 1)], "{name}");

            // Past its lifetime a transaction is gone even if nothing swept.
            let t = Txn(1, 2);
            ok(&ctx, t.first(set(1, 5))).await;
            tokio::time::sleep(Duration::from_millis(210)).await;
            assert_eq!(fails(&ctx, t.commit()).await, transient(251), "{name}");
        }
    }

    /// A transaction whose snapshot is older than an index would write
    /// documents the index doesn't have.
    #[tokio::test]
    async fn an_index_built_after_the_snapshot_fails_a_write() {
        for (name, store, _dir) in stores().await {
            let ctx = Context::new(store, 16);
            ok(&ctx, insert(1)).await;
            ok(
                &ctx,
                doc! { "insert": "other", "documents": [{ "_id": 1 }] },
            )
            .await;
            let index =
                doc! { "createIndexes": "c", "indexes": [{ "key": { "v": 1 }, "name": "v" }] };
            let t = Txn(1, 1);
            ok(&ctx, t.first(doc! { "find": "c" })).await;
            ok(&ctx, index).await;
            // Reads go on in the snapshot, and other collections are free.
            assert_eq!(
                docs(&ok(&ctx, t.next(doc! { "find": "c" })).await),
                [(1, 1)]
            );
            let other = doc! { "delete": "other", "deletes": [{ "q": {}, "limit": 0 }] };
            ok(&ctx, t.next(other)).await;
            assert_eq!(
                fails(&ctx, t.next(insert(2))).await,
                transient(112),
                "{name}"
            );

            // Run again, it maintains the index.
            let t = Txn(1, 2);
            ok(&ctx, t.first(insert(2))).await;
            ok(&ctx, t.commit()).await;
            let found = ok(
                &ctx,
                doc! { "find": "c", "filter": { "v": 2 }, "hint": "v" },
            )
            .await;
            assert_eq!(docs(&found), [(2, 2)], "{name}");
        }
    }

    /// `dropDatabase` holds one gate and waits for the transaction's, which
    /// waits for the first.
    #[tokio::test]
    async fn waiting_for_a_gate_gives_up() {
        for (name, store, _dir) in stores().await {
            let ctx = Context::new(store, 16);
            for c in ["a", "b"] {
                ok(&ctx, doc! { "insert": c, "documents": [{ "_id": 1 }] }).await;
            }
            let t = Txn(1, 1);
            ok(
                &ctx,
                t.first(doc! { "insert": "b", "documents": [{ "_id": 2 }] }),
            )
            .await;
            let blocked = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                fails(
                    &ctx,
                    t.next(doc! { "insert": "a", "documents": [{ "_id": 2 }] }),
                )
                .await
            };
            let (_, failed) = tokio::join!(ok(&ctx, doc! { "dropDatabase": 1 }), blocked);
            assert_eq!(failed, transient(24), "{name}");
        }
    }

    #[tokio::test]
    async fn cursors_belong_to_their_transaction() {
        for (name, store, _dir) in stores().await {
            let ctx = Context::new(store, 16);
            for id in 1..=4 {
                ok(&ctx, insert(id)).await;
            }
            for sort in [doc! {}, doc! { "v": 1 }] {
                let find = doc! { "find": "c", "batchSize": 1, "sort": sort };
                let cursor = |reply: &Document| {
                    let id = reply.get_document("cursor").unwrap().get_i64("id").unwrap();
                    assert_ne!(id, 0);
                    doc! { "getMore": id, "collection": "c", "batchSize": 1 }
                };
                let number = ctx.transactions.sessions().len() as i64 * 10 + 1;
                let (t, u) = (Txn(1, number), Txn(2, number));
                let inside = cursor(&ok(&ctx, t.first(find.clone())).await);
                let outside = cursor(&ok(&ctx, find).await);

                // The second document changes outside; the snapshot's stays.
                ok(&ctx, set(2, 2 + number as i32 * 100)).await;
                assert_eq!(fails(&ctx, inside.clone()).await, (43, None), "{name}");
                let more = ok(&ctx, t.next(inside.clone())).await;
                let batch = more.get_document("cursor").unwrap().get_array("nextBatch");
                let doc = batch.unwrap()[0].as_document().unwrap();
                assert_eq!(doc, &doc! { "_id": 2, "v": 2 }, "{name}");

                assert_eq!(fails(&ctx, u.first(outside)).await, (43, None), "{name}");
                ok(&ctx, t.commit()).await;
                assert_eq!(fails(&ctx, inside).await, (43, None), "{name}");
                ok(&ctx, set(2, 2)).await;
            }
        }
    }

    #[tokio::test]
    async fn ending_a_session_aborts_its_transaction() {
        let ctx = Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 16);
        let t = Txn(1, 1);
        ok(&ctx, t.first(insert(1))).await;
        let lsid = t.next(doc! {}).get("lsid").unwrap().clone();
        ok(&ctx, doc! { "endSessions": [lsid] }).await;
        assert!(ctx.transactions.sessions().is_empty());
        assert_eq!(fails(&ctx, t.commit()).await, transient(251));
        assert_eq!(all(&ctx).await, []);
    }

    #[tokio::test]
    async fn malformed_fields_are_rejected() {
        let ctx = Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 16);
        let t = Txn(1, 1);
        let with = |field: &str, value: Bson| {
            let mut body = t.first(doc! { "find": "c" });
            body.insert(field, value);
            body
        };
        let without = |field: &str| {
            let mut body = t.first(doc! { "find": "c" });
            body.remove(field);
            body
        };
        let mut retryable = insert(1);
        retryable.insert("txnNumber", 1i64);
        for (body, code) in [
            (retryable, 20),
            (without("autocommit"), 2),
            (without("txnNumber"), 2),
            (without("lsid"), 2),
            (with("autocommit", true.into()), 2),
            (with("startTransaction", false.into()), 2),
            (with("txnNumber", 1i32.into()), 14),
            (with("txnNumber", (-1i64).into()), 2),
            (with("lsid", doc! { "id": 1 }.into()), 14),
            (with("readConcern", doc! { "atClusterTime": 1 }.into()), 2),
            (doc! { "commitTransaction": 1 }, 2),
            (
                doc! { "find": "c", "readConcern": { "level": "snapshot" } },
                2,
            ),
        ] {
            assert_eq!(fails(&ctx, body).await, (code, None));
        }
        ok(
            &ctx,
            with("readConcern", doc! { "level": "snapshot" }.into()),
        )
        .await;
    }
}
