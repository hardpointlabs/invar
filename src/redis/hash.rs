//! Redis hash commands: `HSET`, `HGET`, `HDEL`, `HEXISTS`, `HLEN`,
//! `HKEYS`, `HVALS`, `HGETALL`, `HMGET`, `HMSET`, `HINCRBY`,
//! `HINCRBYFLOAT`, `HRANDFIELD`, `HSETNX`, `HSTRLEN` and `HSCAN`.
//!
//! Port of the Go `redis/hash` package. A hash is a flat family of field
//! entries under private keys fronted by a small sentinel entry under the
//! public key, matching Go's on-disk layout exactly:
//!
//! * The **sentinel** (public key, metadata `ValueType::Hash`) holds the
//!   field count as a 4-byte big-endian uint32. When a hash becomes empty
//!   (all fields deleted) the sentinel is removed. See
//!   [`read_sentinel`]/[`write_sentinel`].
//! * Each **field** lives under the private key
//!   `-<db>:<hashname>\x00<fieldname>` (compounded from the captured session
//!   prefix by [`field_key`]); its stored value is the field value. Fields
//!   are enumerated with a prefix iterator over `-<db>:<hashname>\x00`
//!   (see [`fields_prefix`]).
//!
//! # Where the entries live (RFC 0001)
//!
//! The `-<db>:<name>` prefix in the layout above is the *legacy* one, derived
//! from the key's name, which is how values written by earlier releases are
//! stored. A value created by this release records a **namespace** instead
//! (see [`crate::common::namespace`]): its sentinel carries the prefix its
//! entries live under (`+<db>:` and a random id), so the name plays no part in
//! where the data is stored and the value can be renamed without moving it.
//! The suffixes appended to the prefix are the same either way.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use kv::kv::{BoxFuture, Entry, Error as KvError, Tx};

use crate::common::namespace::{
    self, base_type, resolve_prefix, resolve_prefix_for_write, ElementPrefix,
};
use crate::common::op::{err_resp, DbError, DbOp, DbResult, QueuedOp, WireOp};
use crate::common::session::Session;
use crate::common::ValueType;
use crate::pattern::{GlobPattern, PatternMatcher};
use crate::resp::RespValue;

/// Metadata type byte stamped on every hash entry (sentinel and fields).
const TYPE_HASH: u8 = ValueType::Hash as u8;

fn internal_error() -> RespValue {
    RespValue::Error(Bytes::from_static(b"ERR internal error"))
}

// --- Storage layout helpers ---

/// Builds the private key for a specific field:
/// `-<db>:<hashname>\x00<fieldname>` (mirroring Go's `internalKey`).
fn field_key(node_prefix: &[u8], field: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(node_prefix.len() + 1 + field.len());
    key.extend_from_slice(node_prefix);
    key.push(0);
    key.extend_from_slice(field);
    key
}

/// Builds the prefix for iterating every field of a hash:
/// `-<db>:<hashname>\x00` (mirroring Go's `fieldPrefix`).
fn fields_prefix(node_prefix: &[u8]) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(node_prefix.len() + 1);
    prefix.extend_from_slice(node_prefix);
    prefix.push(0);
    prefix
}

/// Extracts the field name from an internal storage key: everything after
/// the last null separator byte (mirroring Go's `MemberFromInternalKey`).
fn field_from_internal_key(key: &[u8]) -> Vec<u8> {
    match key.iter().rposition(|&b| b == 0) {
        Some(idx) => key[idx + 1..].to_vec(),
        None => Vec::new(),
    }
}

fn no_op_result() -> Result<DbResult, DbError> {
    #[allow(clippy::box_default)]
    let result: DbResult = Box::new(Vec::<Vec<u8>>::new());
    Ok(result)
}

/// Reads the hash sentinel, verifying the entry is a hash. A missing key
/// maps to `Err(KvError::KeyNotFound)`; a key holding another type is
/// `Err(DbError::WrongType)`.
async fn read_sentinel(tx: &dyn Tx, public_key: &[u8]) -> Result<u32, DbError> {
    let item = tx.get(public_key).await?;
    if base_type(item.metadata()) != TYPE_HASH {
        return Err(DbError::WrongType);
    }
    let val = namespace::payload(&item)?;
    if val.len() < 4 {
        return Err(DbError::Kv(KvError::KeyNotFound));
    }
    Ok(u32::from_be_bytes(
        val[0..4].try_into().expect("slice in range"),
    ))
}

/// Reads the hash sentinel and returns the prefix its fields live under, or
/// `None` if the key does not exist. A key holding another type is
/// `Err(DbError::WrongType)`. Read commands use it in place of
/// [`resolve_prefix`] so they reply `WRONGTYPE` rather than reading the key as
/// an empty hash.
async fn resolve_hash_prefix(
    tx: &dyn Tx,
    public_key: &[u8],
    legacy: &[u8],
) -> Result<Option<ElementPrefix>, DbError> {
    match tx.get(public_key).await {
        Ok(item) if base_type(item.metadata()) != TYPE_HASH => Err(DbError::WrongType),
        Ok(item) => Ok(Some(namespace::prefix_of(&item, legacy)?)),
        Err(KvError::KeyNotFound) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Writes the hash sentinel entry with hash metadata. `prefix` is the prefix
/// the hash's fields are stored under; the sentinel records it when it is a
/// namespace and keeps the key's TTL.
async fn write_sentinel(
    tx: &dyn Tx,
    public_key: &[u8],
    count: u32,
    prefix: &ElementPrefix,
) -> Result<(), DbError> {
    namespace::write_sentinel(
        tx,
        public_key,
        count.to_be_bytes().to_vec(),
        TYPE_HASH,
        prefix,
    )
    .await
}

/// Formats a float the way Go's `redis/common.FormatFloat` does.
fn format_float(v: f64) -> String {
    if v > 0.0 && v.is_infinite() {
        return "inf".to_string();
    }
    if v < 0.0 && v.is_infinite() {
        return "-inf".to_string();
    }
    format!("{v}")
}

// --- Random helpers (same xorshift pattern as set.rs) ---

static RAND_COUNTER: AtomicU64 = AtomicU64::new(0);

fn rand_index(n: u32) -> usize {
    if n == 0 {
        return 0;
    }
    let epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let count = RAND_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut state = epoch ^ count.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    state ^= state >> 12;
    state ^= state << 25;
    state ^= state >> 27;
    (state.wrapping_mul(0x2545_f491_bf4d_2d2d) % (n as u64)) as usize
}

fn rand_perm(n: usize) -> Vec<usize> {
    let mut perm: Vec<usize> = (0..n).collect();
    for i in (1..n).rev() {
        let j = rand_index((i + 1) as u32);
        perm.swap(i, j);
    }
    perm
}

// --- Command factory functions ---

/// `HSET key field value [field value ...]` — sets fields, returning the
/// number of new fields added.
pub fn hset(session: &Session, key: &[u8], field_values: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HSetOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            field_values: field_values.iter().map(|b| b.to_vec()).collect(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HSETNX key field value` — sets a field only if it does not already exist.
/// Returns 1 if set, 0 if the field was already present.
pub fn hsetnx(session: &Session, key: &[u8], field: &[u8], value: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HSetNxOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            field: field.to_vec(),
            value: value.to_vec(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HGET key field` — returns the value of a field, or null if missing.
pub fn hget(session: &Session, key: &[u8], field: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HGetOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            field: field.to_vec(),
        }),
        wire_op: Box::new(NullableBulkWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HMGET key field [field ...]` — returns values for multiple fields; missing
/// fields map to null bulk strings.
pub fn hmget(session: &Session, key: &[u8], fields: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HMGetOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            fields: fields.iter().map(|b| b.to_vec()).collect(),
        }),
        wire_op: Box::new(NullableArrayWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HDEL key field [field ...]` — removes fields, returning how many were
/// actually present and removed.
pub fn hdel(session: &Session, key: &[u8], fields: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HDelOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            fields: fields.iter().map(|b| b.to_vec()).collect(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HEXISTS key field` — returns 1 if the field exists, 0 otherwise.
pub fn hexists(session: &Session, key: &[u8], field: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HExistsOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            field: field.to_vec(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HLEN key` — returns the number of fields, 0 if the key is missing.
pub fn hlen(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HLenOp {
            public_key: session.public_key(key),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HKEYS key` — returns all field names, empty array if the key is missing.
pub fn hkeys(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HKeysOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
        }),
        wire_op: Box::new(BulkArrayWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HVALS key` — returns all field values, empty array if the key is missing.
pub fn hvals(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HValsOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
        }),
        wire_op: Box::new(BulkArrayWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HGETALL key` — returns all field-value pairs (a map on RESP3, a flat
/// array on RESP2), empty if the key is missing.
pub fn hgetall(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HGetAllOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
        }),
        wire_op: Box::new(HGetAllWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HMSET key field value [field value ...]` — identical to `HSET` but
/// replies `+OK` instead of an integer (deprecated in Redis 4.0).
pub fn hmset(session: &Session, key: &[u8], field_values: &[Bytes]) -> QueuedOp {
    let inner = hset(session, key, field_values);
    QueuedOp {
        db_op: inner.db_op,
        wire_op: Box::new(OkWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HINCRBY key field increment` — increments the integer value of a field by
/// `amount`, creating it (at 0) if absent.
pub fn hincrby(session: &Session, key: &[u8], field: &[u8], amount: i64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HIncrByOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            field: field.to_vec(),
            amount,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HINCRBYFLOAT key field increment` — increments the float value of a field
/// by `amount`, creating it (at 0) if absent.
pub fn hincrbyfloat(session: &Session, key: &[u8], field: &[u8], amount: f64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HIncrByFloatOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            field: field.to_vec(),
            amount,
        }),
        wire_op: Box::new(NullableBulkWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HRANDFIELD key [count [WITHVALUES]]` — returns random fields (and
/// optionally their values). Without a `count`, one field as a bulk string
/// (null when the key is missing). `count > 0` → at most `count` distinct
/// fields without replacement; `count < 0` → `-count` fields with
/// replacement; missing key → empty array.
pub fn hrandfield(
    session: &Session,
    key: &[u8],
    count: Option<i64>,
    with_values: bool,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HRandFieldOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            count,
            with_values,
        }),
        wire_op: Box::new(HRandFieldWire {
            single: count.is_none(),
            with_values,
        }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HSTRLEN key field` — returns the length of the field's string value, 0 if
/// the field is absent.
pub fn hstrlen(session: &Session, key: &[u8], field: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HStrLenOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            field: field.to_vec(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `HSCAN key cursor [MATCH pattern] [COUNT count]` — iterates fields. The
/// cursor is an index into the sorted field list; returns "0" when exhausted.
pub fn hscan(
    session: &Session,
    key: &[u8],
    cursor: Vec<u8>,
    pattern: Vec<u8>,
    count: i64,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(HScanOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            cursor,
            pattern,
            count,
        }),
        wire_op: Box::new(HScanWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

// --- DbOp structs and impls ---

struct HSetOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    field_values: Vec<Vec<u8>>,
}

impl DbOp for HSetOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let field_values = self.field_values.clone();
        Box::pin(async move {
            let node_prefix = resolve_prefix_for_write(tx, &public_key, &node_prefix).await?;
            let mut count = match read_sentinel(tx, &public_key).await {
                Ok(c) => c,
                Err(DbError::Kv(KvError::KeyNotFound)) => 0,
                Err(e) => return Err(e),
            };

            let mut added = 0i64;
            let mut i = 0;
            while i + 1 < field_values.len() {
                let field = &field_values[i];
                let value = &field_values[i + 1];
                let fk = field_key(&node_prefix, field);
                match tx.get(&fk).await {
                    Ok(_) => {}
                    Err(KvError::KeyNotFound) => {
                        added += 1;
                        count += 1;
                    }
                    Err(e) => return Err(e.into()),
                }
                tx.set(Entry::new(fk, value.clone()).metadata(TYPE_HASH))?;
                i += 2;
            }

            write_sentinel(tx, &public_key, count, &node_prefix).await?;
            let result: DbResult = Box::new(added);
            Ok(result)
        })
    }
}

struct HSetNxOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    field: Vec<u8>,
    value: Vec<u8>,
}

impl DbOp for HSetNxOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let field = self.field.clone();
        let value = self.value.clone();
        Box::pin(async move {
            let node_prefix = resolve_prefix_for_write(tx, &public_key, &node_prefix).await?;
            let fk = field_key(&node_prefix, &field);
            match tx.get(&fk).await {
                Ok(_) => {
                    // Field already exists — do nothing.
                    let result: DbResult = Box::new(0i64);
                    return Ok(result);
                }
                Err(KvError::KeyNotFound) => {}
                Err(e) => return Err(e.into()),
            }

            tx.set(Entry::new(fk, value).metadata(TYPE_HASH))?;

            let mut count = match read_sentinel(tx, &public_key).await {
                Ok(c) => c,
                Err(DbError::Kv(KvError::KeyNotFound)) => 0,
                Err(e) => return Err(e),
            };
            count += 1;
            write_sentinel(tx, &public_key, count, &node_prefix).await?;

            let result: DbResult = Box::new(1i64);
            Ok(result)
        })
    }
}

struct HGetOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    field: Vec<u8>,
}

impl DbOp for HGetOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let field = self.field.clone();
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                let result: DbResult = Box::new(None::<Vec<u8>>);
                return Ok(result);
            };
            let fk = field_key(&node_prefix, &field);
            match tx.get(&fk).await {
                Ok(item) => {
                    let result: DbResult = Box::new(Some(item.value().to_vec()));
                    Ok(result)
                }
                Err(KvError::KeyNotFound) => {
                    let result: DbResult = Box::new(None::<Vec<u8>>);
                    Ok(result)
                }
                Err(e) => Err(e.into()),
            }
        })
    }
}

struct HMGetOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    fields: Vec<Vec<u8>>,
}

impl DbOp for HMGetOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let fields = self.fields.clone();
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                let result: DbResult = Box::new(vec![None::<Vec<u8>>; fields.len()]);
                return Ok(result);
            };
            let mut results: Vec<Option<Vec<u8>>> = Vec::with_capacity(fields.len());
            for field in &fields {
                let fk = field_key(&node_prefix, field);
                match tx.get(&fk).await {
                    Ok(item) => results.push(Some(item.value().to_vec())),
                    Err(KvError::KeyNotFound) => results.push(None),
                    Err(e) => return Err(e.into()),
                }
            }
            let result: DbResult = Box::new(results);
            Ok(result)
        })
    }
}

struct HDelOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    fields: Vec<Vec<u8>>,
}

impl DbOp for HDelOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let fields = self.fields.clone();
        Box::pin(async move {
            let node_prefix = resolve_prefix(tx, &public_key, &node_prefix).await?;
            let mut count = match read_sentinel(tx, &public_key).await {
                Ok(c) => c,
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    let result: DbResult = Box::new(0i64);
                    return Ok(result);
                }
                Err(e) => return Err(e),
            };

            let mut removed = 0i64;
            for field in &fields {
                let fk = field_key(&node_prefix, field);
                match tx.get(&fk).await {
                    Ok(_) => {
                        tx.delete(&fk)?;
                        removed += 1;
                        count -= 1;
                    }
                    Err(KvError::KeyNotFound) => {}
                    Err(e) => return Err(e.into()),
                }
            }

            if count == 0 {
                tx.delete(&public_key)?;
            } else {
                write_sentinel(tx, &public_key, count, &node_prefix).await?;
            }

            let result: DbResult = Box::new(removed);
            Ok(result)
        })
    }
}

struct HExistsOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    field: Vec<u8>,
}

impl DbOp for HExistsOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let field = self.field.clone();
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                let result: DbResult = Box::new(0i64);
                return Ok(result);
            };
            let fk = field_key(&node_prefix, &field);
            let exists = tx.get(&fk).await.is_ok();
            let result: DbResult = Box::new(if exists { 1i64 } else { 0i64 });
            Ok(result)
        })
    }
}

struct HLenOp {
    public_key: Vec<u8>,
}

impl DbOp for HLenOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        Box::pin(async move {
            let count = match read_sentinel(tx, &public_key).await {
                Ok(c) => c,
                Err(DbError::Kv(KvError::KeyNotFound)) => 0,
                Err(e) => return Err(e),
            };
            let result: DbResult = Box::new(count as i64);
            Ok(result)
        })
    }
}

struct HKeysOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
}

impl DbOp for HKeysOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                return no_op_result();
            };

            let mut it = tx.new_prefix_iterator(&fields_prefix(&node_prefix)).await?;
            let mut keys: Vec<Vec<u8>> = Vec::new();
            while it.next().await {
                if let Some(item) = it.item() {
                    keys.push(field_from_internal_key(item.key()));
                }
            }
            let err = it.err().cloned();
            if let Some(e) = err {
                it.close().await?;
                return Err(DbError::Kv(e));
            }
            it.close().await?;

            let result: DbResult = Box::new(keys);
            Ok(result)
        })
    }
}

struct HValsOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
}

impl DbOp for HValsOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                return no_op_result();
            };

            let mut it = tx.new_prefix_iterator(&fields_prefix(&node_prefix)).await?;
            let mut vals: Vec<Vec<u8>> = Vec::new();
            while it.next().await {
                if let Some(item) = it.item() {
                    vals.push(item.value().to_vec());
                }
            }
            let err = it.err().cloned();
            if let Some(e) = err {
                it.close().await?;
                return Err(DbError::Kv(e));
            }
            it.close().await?;

            let result: DbResult = Box::new(vals);
            Ok(result)
        })
    }
}

struct HGetAllOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
}

impl DbOp for HGetAllOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                return no_op_result();
            };

            let mut it = tx.new_prefix_iterator(&fields_prefix(&node_prefix)).await?;
            let mut pairs: Vec<Vec<u8>> = Vec::new();
            while it.next().await {
                if let Some(item) = it.item() {
                    pairs.push(field_from_internal_key(item.key()));
                    pairs.push(item.value().to_vec());
                }
            }
            let err = it.err().cloned();
            if let Some(e) = err {
                it.close().await?;
                return Err(DbError::Kv(e));
            }
            it.close().await?;

            let result: DbResult = Box::new(pairs);
            Ok(result)
        })
    }
}

struct HIncrByOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    field: Vec<u8>,
    amount: i64,
}

impl DbOp for HIncrByOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let field = self.field.clone();
        let amount = self.amount;
        Box::pin(async move {
            let node_prefix = resolve_prefix_for_write(tx, &public_key, &node_prefix).await?;
            let fk = field_key(&node_prefix, &field);
            let (current, field_existed) = match tx.get(&fk).await {
                Ok(item) => {
                    let val = item.value().to_vec();
                    let n = std::str::from_utf8(&val)
                        .ok()
                        .and_then(|s| s.parse::<i64>().ok())
                        .ok_or_else(|| {
                            DbError::Redis("hash value is not an integer".to_string())
                        })?;
                    (n, true)
                }
                Err(KvError::KeyNotFound) => (0i64, false),
                Err(e) => return Err(e.into()),
            };

            let new_val = current + amount;
            tx.set(Entry::new(fk, new_val.to_string().into_bytes()).metadata(TYPE_HASH))?;

            if !field_existed {
                let mut count = match read_sentinel(tx, &public_key).await {
                    Ok(c) => c,
                    Err(DbError::Kv(KvError::KeyNotFound)) => 0,
                    Err(e) => return Err(e),
                };
                count += 1;
                write_sentinel(tx, &public_key, count, &node_prefix).await?;
            }

            let result: DbResult = Box::new(new_val);
            Ok(result)
        })
    }
}

struct HIncrByFloatOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    field: Vec<u8>,
    amount: f64,
}

impl DbOp for HIncrByFloatOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let field = self.field.clone();
        let amount = self.amount;
        Box::pin(async move {
            let node_prefix = resolve_prefix_for_write(tx, &public_key, &node_prefix).await?;
            if amount.is_nan() {
                return Err(DbError::Redis("value is not a valid float".to_string()));
            }

            let fk = field_key(&node_prefix, &field);
            let (current, field_existed) = match tx.get(&fk).await {
                Ok(item) => {
                    let val = item.value().to_vec();
                    let f = std::str::from_utf8(&val)
                        .ok()
                        .and_then(|s| s.parse::<f64>().ok())
                        .ok_or_else(|| DbError::Redis("hash value is not a float".to_string()))?;
                    (f, true)
                }
                Err(KvError::KeyNotFound) => (0.0f64, false),
                Err(e) => return Err(e.into()),
            };

            let new_val = current + amount;
            let new_str = format_float(new_val);
            tx.set(Entry::new(fk, new_str.clone().into_bytes()).metadata(TYPE_HASH))?;

            if !field_existed {
                let mut count = match read_sentinel(tx, &public_key).await {
                    Ok(c) => c,
                    Err(DbError::Kv(KvError::KeyNotFound)) => 0,
                    Err(e) => return Err(e),
                };
                count += 1;
                write_sentinel(tx, &public_key, count, &node_prefix).await?;
            }

            let result: DbResult = Box::new(Some(new_str.into_bytes()));
            Ok(result)
        })
    }
}

struct HRandFieldOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    /// `None` when the command had no count: sample one field.
    count: Option<i64>,
    with_values: bool,
}

impl DbOp for HRandFieldOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let count = self.count.unwrap_or(1);
        let with_values = self.with_values;
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                let result: DbResult = Box::new(None::<Vec<Vec<u8>>>);
                return Ok(result);
            };

            let mut it = tx.new_prefix_iterator(&fields_prefix(&node_prefix)).await?;
            let mut field_list: Vec<Vec<u8>> = Vec::new();
            let mut val_list: Vec<Vec<u8>> = Vec::new();
            while it.next().await {
                if let Some(item) = it.item() {
                    field_list.push(field_from_internal_key(item.key()));
                    val_list.push(item.value().to_vec());
                }
            }
            let err = it.err().cloned();
            if let Some(e) = err {
                it.close().await?;
                return Err(DbError::Kv(e));
            }
            it.close().await?;

            if count == 0 || field_list.is_empty() {
                let result: DbResult = Box::new(Some(Vec::<Vec<u8>>::new()));
                return Ok(result);
            }

            let out: Vec<Vec<u8>> = if count > 0 {
                let n = count as usize;
                if n >= field_list.len() {
                    // Return all fields (possibly with values).
                    if with_values {
                        let mut r = Vec::with_capacity(field_list.len() * 2);
                        for i in 0..field_list.len() {
                            r.push(field_list[i].clone());
                            r.push(val_list[i].clone());
                        }
                        r
                    } else {
                        field_list
                    }
                } else {
                    // Sample without replacement.
                    let perm = rand_perm(field_list.len());
                    if with_values {
                        let mut r = Vec::with_capacity(n * 2);
                        for &idx in perm.iter().take(n) {
                            r.push(field_list[idx].clone());
                            r.push(val_list[idx].clone());
                        }
                        r
                    } else {
                        perm.iter()
                            .take(n)
                            .map(|&idx| field_list[idx].clone())
                            .collect()
                    }
                }
            } else {
                // Negative count: sample with replacement.
                let n = count.unsigned_abs() as usize;
                if with_values {
                    let mut r = Vec::with_capacity(n * 2);
                    for _ in 0..n {
                        let idx = rand_index(field_list.len() as u32);
                        r.push(field_list[idx].clone());
                        r.push(val_list[idx].clone());
                    }
                    r
                } else {
                    (0..n)
                        .map(|_| field_list[rand_index(field_list.len() as u32)].clone())
                        .collect()
                }
            };

            let result: DbResult = Box::new(Some(out));
            Ok(result)
        })
    }
}

struct HStrLenOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    field: Vec<u8>,
}

impl DbOp for HStrLenOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let field = self.field.clone();
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                let result: DbResult = Box::new(0i64);
                return Ok(result);
            };
            let fk = field_key(&node_prefix, &field);
            match tx.get(&fk).await {
                Ok(item) => {
                    let result: DbResult = Box::new(item.value().len() as i64);
                    Ok(result)
                }
                Err(KvError::KeyNotFound) => {
                    let result: DbResult = Box::new(0i64);
                    Ok(result)
                }
                Err(e) => Err(e.into()),
            }
        })
    }
}

struct HScanResult {
    cursor: Vec<u8>,
    pairs: Vec<Vec<u8>>,
}

struct HScanOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    cursor: Vec<u8>,
    pattern: Vec<u8>,
    count: i64,
}

impl DbOp for HScanOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let pattern = self.pattern.clone();
        let cursor = self.cursor.clone();
        let count = self.count.max(0) as usize;
        Box::pin(async move {
            let Some(node_prefix) = resolve_hash_prefix(tx, &public_key, &node_prefix).await?
            else {
                let result: DbResult = Box::new(HScanResult {
                    cursor: Vec::new(),
                    pairs: Vec::new(),
                });
                return Ok(result);
            };

            let start_offset = std::str::from_utf8(&cursor)
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(0);

            let matcher = (!pattern.is_empty()).then(|| GlobPattern::keyspace(pattern));
            let mut it = tx.new_prefix_iterator(&fields_prefix(&node_prefix)).await?;
            let mut pairs: Vec<Vec<u8>> = Vec::new();
            while it.next().await {
                if let Some(item) = it.item() {
                    let field = field_from_internal_key(item.key());

                    if matcher.as_ref().is_some_and(|m| !m.is_match(&field)) {
                        continue;
                    }

                    pairs.push(field);
                    pairs.push(item.value().to_vec());
                }
            }
            let err = it.err().cloned();
            if let Some(e) = err {
                it.close().await?;
                return Err(DbError::Kv(e));
            }
            it.close().await?;

            // Slice the sorted field list by the cursor index. A count <= 0
            // means "return everything". The next cursor is the first index
            // of remaining fields, or empty ("0") when exhausted.
            let n_fields = pairs.len() / 2;
            let end = if count > 0 {
                (start_offset + count).min(n_fields)
            } else {
                n_fields
            };
            let page = pairs[start_offset * 2..end * 2].to_vec();
            let next_cursor = if end < n_fields {
                end.to_string().into_bytes()
            } else {
                Vec::new()
            };

            let result: DbResult = Box::new(HScanResult {
                cursor: next_cursor,
                pairs: page,
            });
            Ok(result)
        })
    }
}

// --- WireOp halves ---

struct IntWire;

impl WireOp for IntWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<i64>() {
                Ok(value) => RespValue::Integer(*value),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies a null bulk string for `None`, a bulk string otherwise.
struct NullableBulkWire;

impl WireOp for NullableBulkWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Option<Vec<u8>>>() {
                Ok(boxed) => match *boxed {
                    Some(value) => RespValue::BulkString(Some(Bytes::from(value))),
                    None => RespValue::BulkString(None),
                },
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies an array where each element is either a bulk string or null.
struct NullableArrayWire;

impl WireOp for NullableArrayWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Vec<Option<Vec<u8>>>>() {
                Ok(boxed) => RespValue::Array(Some(
                    boxed
                        .iter()
                        .map(|v| match v {
                            Some(val) => RespValue::BulkString(Some(Bytes::copy_from_slice(val))),
                            None => RespValue::BulkString(None),
                        })
                        .collect(),
                )),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `HGETALL`: the flat `[field, value, ...]` list as a map (flat
/// array on RESP2, via the encoder's downgrade).
struct HGetAllWire;

impl WireOp for HGetAllWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Vec<Vec<u8>>>() {
                Ok(boxed) => RespValue::Map(bulk_pairs(&boxed)),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Pairs up a flat `[a, b, a, b, ...]` list of bulk strings.
fn bulk_pairs(flat: &[Vec<u8>]) -> Vec<(RespValue, RespValue)> {
    flat.as_chunks::<2>()
        .0
        .iter()
        .map(|kv| {
            (
                RespValue::BulkString(Some(Bytes::copy_from_slice(&kv[0]))),
                RespValue::BulkString(Some(Bytes::copy_from_slice(&kv[1]))),
            )
        })
        .collect()
}

/// Replies an array of non-null bulk strings.
struct BulkArrayWire;

impl WireOp for BulkArrayWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Vec<Vec<u8>>>() {
                Ok(boxed) => RespValue::Array(Some(
                    boxed
                        .iter()
                        .map(|v| RespValue::BulkString(Some(Bytes::copy_from_slice(v))))
                        .collect(),
                )),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `+OK`.
struct OkWire;

impl WireOp for OkWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(_) => RespValue::SimpleString(Bytes::from_static(b"OK")),
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `HRANDFIELD`. Without a count (`single`), one field as a bulk
/// string, or a null bulk string when the key is missing; with one, an array
/// of fields (empty when the key is missing), paired with values on RESP3
/// with `WITHVALUES`.
struct HRandFieldWire {
    single: bool,
    with_values: bool,
}

impl WireOp for HRandFieldWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Option<Vec<Vec<u8>>>>() {
                Ok(boxed) => match *boxed {
                    None if self.single => RespValue::BulkString(None),
                    None => RespValue::Array(Some(Vec::new())),
                    Some(items) => {
                        if self.single {
                            RespValue::BulkString(items.first().map(|f| Bytes::copy_from_slice(f)))
                        } else if self.with_values {
                            // Pairs on RESP3, the flat list on RESP2.
                            RespValue::Pairs(bulk_pairs(&items))
                        } else {
                            RespValue::Array(Some(
                                items
                                    .iter()
                                    .map(|v| RespValue::BulkString(Some(Bytes::copy_from_slice(v))))
                                    .collect(),
                            ))
                        }
                    }
                },
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `HSCAN`: `[cursor, [field, val, ...]]` where cursor is always "0".
struct HScanWire;

impl WireOp for HScanWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<HScanResult>() {
                Ok(boxed) => {
                    let cursor = if boxed.cursor.is_empty() {
                        Bytes::from_static(b"0")
                    } else {
                        Bytes::copy_from_slice(&boxed.cursor)
                    };
                    RespValue::Array(Some(vec![
                        RespValue::BulkString(Some(cursor)),
                        RespValue::Array(Some(
                            boxed
                                .pairs
                                .iter()
                                .map(|v| RespValue::BulkString(Some(Bytes::copy_from_slice(v))))
                                .collect(),
                        )),
                    ]))
                }
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::test_session;
    use kv::kv::TxIsolation;

    async fn exec(session: &Session, op: QueuedOp) -> RespValue {
        let store = session.store();
        let tx = store
            .begin(op.is_mutating, TxIsolation::Snapshot)
            .await
            .expect("tx");
        let outcome = op.db_op.run(&*tx).await;
        if op.is_mutating {
            tx.commit().await.expect("commit");
        }
        op.wire_op.reply(outcome)
    }

    fn expect_int(reply: &RespValue) -> i64 {
        match reply {
            RespValue::Integer(n) => *n,
            other => panic!("expected integer, got {other:?}"),
        }
    }

    fn expect_bulk(reply: &RespValue) -> Option<Bytes> {
        match reply {
            RespValue::BulkString(b) => b.clone(),
            other => panic!("expected bulk string, got {other:?}"),
        }
    }

    fn expect_bulk_array(reply: &RespValue) -> Vec<Vec<u8>> {
        // Assert the RESP2 shape: the RESP3 types downgrade to it.
        let mut reply = reply.clone();
        crate::resp::downgrade_to_resp2(&mut reply);
        match &reply {
            RespValue::Array(Some(items)) => items
                .iter()
                .map(|r| match r {
                    RespValue::BulkString(Some(b)) => b.to_vec(),
                    other => panic!("expected non-null bulk, got {other:?}"),
                })
                .collect(),
            other => panic!("expected array, got {other:?}"),
        }
    }

    // --- namespaced layout (RFC 0001) ---

    /// Runs the same op on a hash in the legacy layout and on its namespaced
    /// twin and demands identical replies.
    async fn both(
        legacy: &Session,
        namespaced: &Session,
        build: impl Fn(&Session) -> QueuedOp,
    ) -> RespValue {
        let a = crate::testutil::exec(legacy, build(legacy)).await;
        let b = crate::testutil::exec(namespaced, build(namespaced)).await;
        assert_eq!(
            a, b,
            "a namespaced hash must answer exactly like a legacy one"
        );
        a
    }

    fn bs(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
    }

    #[tokio::test]
    async fn a_namespaced_hash_behaves_like_a_legacy_one() {
        let (legacy, namespaced) = (test_session(), test_session());
        for s in [&legacy, &namespaced] {
            exec(s, hset(s, b"h", &bs(&["a", "1", "b", "2", "c", "3"]))).await;
        }
        // New hashes are born namespaced; the twin is put back into the layout
        // earlier releases wrote.
        crate::testutil::legacy_key(&legacy, b"h").await;
        let ns = crate::testutil::namespace_of(&namespaced, b"h").await;

        // Reads.
        both(&legacy, &namespaced, |s| hget(s, b"h", b"b")).await;
        both(&legacy, &namespaced, |s| hget(s, b"h", b"missing")).await;
        both(&legacy, &namespaced, |s| {
            hmget(s, b"h", &bs(&["a", "x", "c"]))
        })
        .await;
        both(&legacy, &namespaced, |s| hexists(s, b"h", b"a")).await;
        both(&legacy, &namespaced, |s| hlen(s, b"h")).await;
        both(&legacy, &namespaced, |s| hkeys(s, b"h")).await;
        both(&legacy, &namespaced, |s| hvals(s, b"h")).await;
        both(&legacy, &namespaced, |s| hgetall(s, b"h")).await;
        both(&legacy, &namespaced, |s| hstrlen(s, b"h", b"a")).await;

        // Writes, each followed by a read of everything.
        both(&legacy, &namespaced, |s| {
            hset(s, b"h", &bs(&["d", "4", "a", "10"]))
        })
        .await;
        both(&legacy, &namespaced, |s| hsetnx(s, b"h", b"e", b"5")).await;
        both(&legacy, &namespaced, |s| hsetnx(s, b"h", b"e", b"ignored")).await;
        both(&legacy, &namespaced, |s| hincrby(s, b"h", b"n", 7)).await;
        both(&legacy, &namespaced, |s| hincrbyfloat(s, b"h", b"f", 1.5)).await;
        both(&legacy, &namespaced, |s| hdel(s, b"h", &bs(&["b", "nope"]))).await;
        both(&legacy, &namespaced, |s| hgetall(s, b"h")).await;
        both(&legacy, &namespaced, |s| hlen(s, b"h")).await;

        // Nothing may have been written under the name-derived prefix, the
        // sentinel must still record the namespace, and the elements live there.
        assert_eq!(
            crate::testutil::entries_under(&namespaced, &namespaced.private_key(b"h")).await,
            0
        );
        assert!(crate::testutil::entries_under(&namespaced, &ns).await > 0);
        let meta = crate::testutil::stored_type_byte(&namespaced, &namespaced.public_key(b"h"))
            .await
            .unwrap();
        assert_eq!(meta, TYPE_HASH | crate::common::namespace::NAMESPACE_FLAG);

        // Emptying it removes the sentinel and every element.
        let all = bs(&["a", "d", "e", "n", "f", "c"]);
        both(&legacy, &namespaced, |s| hdel(s, b"h", &all)).await;
        both(&legacy, &namespaced, |s| hlen(s, b"h")).await;
        assert_eq!(
            crate::testutil::stored_type_byte(&namespaced, &namespaced.public_key(b"h")).await,
            None
        );
        assert_eq!(crate::testutil::entries_under(&namespaced, &ns).await, 0);
    }

    /// Every command that can create a hash gives it a namespace of its own and
    /// stores the fields there, none under the prefix derived from the name.
    #[tokio::test]
    async fn every_command_that_creates_a_hash_gives_it_a_namespace() {
        let s = test_session();
        exec(&s, hset(&s, b"by_hset", &bs(&["f", "v"]))).await;
        exec(&s, hsetnx(&s, b"by_hsetnx", b"f", b"v")).await;
        exec(&s, hincrby(&s, b"by_hincrby", b"f", 3)).await;
        exec(&s, hincrbyfloat(&s, b"by_hincrbyfloat", b"f", 1.5)).await;
        exec(&s, hset(&s, b"by_hmset", &bs(&["a", "1", "b", "2"]))).await;

        let mut seen = std::collections::HashSet::new();
        for key in [
            "by_hset",
            "by_hsetnx",
            "by_hincrby",
            "by_hincrbyfloat",
            "by_hmset",
        ] {
            let ns = crate::testutil::namespace_of(&s, key.as_bytes()).await;
            assert!(
                ns.starts_with(b"+0:"),
                "{key}: {}",
                String::from_utf8_lossy(&ns)
            );
            assert!(
                crate::testutil::entries_under(&s, &ns).await > 0,
                "{key}: fields live in the namespace"
            );
            assert_eq!(
                crate::testutil::entries_under(&s, &s.private_key(key.as_bytes())).await,
                0,
                "{key}: nothing under the name"
            );
            assert!(seen.insert(ns), "{key}: namespaces must be unique");
        }
    }

    /// The elements of a hash that expired or was deleted can never reappear
    /// in a hash created later under the same name.
    #[tokio::test]
    async fn recreating_a_hash_does_not_resurrect_old_fields() {
        let (s, clock) = crate::testutil::test_session_with_clock();
        exec(&s, hset(&s, b"h", &bs(&["old", "1"]))).await;
        exec(&s, crate::keys::pexpire(&s, b"h", 5)).await;
        clock.advance(std::time::Duration::from_millis(10));

        exec(&s, hset(&s, b"h", &bs(&["new", "2"]))).await;

        let got = expect_bulk_array(&exec(&s, hgetall(&s, b"h")).await);
        assert_eq!(
            got,
            vec![b"new".to_vec(), b"2".to_vec()],
            "the expired hash's field came back"
        );
    }

    /// Two commands creating and then extending the same new hash inside one
    /// transaction must agree on its namespace.
    #[tokio::test]
    async fn creating_then_extending_a_hash_in_one_transaction_uses_one_namespace() {
        use crate::commands::enqueue_command;
        let mut s = test_session();
        let run = |args: &[&str]| {
            args.iter()
                .map(|a| Bytes::copy_from_slice(a.as_bytes()))
                .collect::<Vec<_>>()
        };
        for cmd in [
            vec!["multi"],
            vec!["hset", "h", "a", "1"],
            vec!["hset", "h", "b", "2"],
            vec!["hincrby", "h", "n", "5"],
            vec!["exec"],
        ] {
            enqueue_command(&mut s, &run(&cmd)).await;
        }
        let ns = crate::testutil::namespace_of(&s, b"h").await;
        assert_eq!(
            crate::testutil::entries_under(&s, &ns).await,
            3,
            "all three fields share the namespace"
        );
        assert_eq!(expect_int(&exec(&s, hlen(&s, b"h")).await), 3);
    }

    #[tokio::test]
    async fn a_namespaced_hash_keeps_its_ttl_and_rejects_other_types() {
        let s = test_session();
        exec(&s, hset(&s, b"h", &bs(&["a", "1"]))).await;
        exec(&s, crate::keys::expire(&s, b"h", 100)).await;

        exec(&s, hset(&s, b"h", &bs(&["b", "2"]))).await; // rewrites the sentinel
        let ttl = crate::testutil::exec(&s, crate::keys::ttl(&s, b"h")).await;
        assert!(
            matches!(ttl, RespValue::Integer(n) if (90..=100).contains(&n)),
            "ttl was {ttl:?}"
        );

        // A string command on a namespaced hash is a WRONGTYPE, as for a legacy one.
        let reply = crate::testutil::exec(&s, crate::strings::append(&s, b"h", b"x")).await;
        assert!(
            matches!(&reply, RespValue::Error(e) if e.starts_with(b"WRONGTYPE")),
            "got {reply:?}"
        );
        assert_eq!(expect_int(&exec(&s, hlen(&s, b"h")).await), 2);
    }

    #[tokio::test]
    async fn rewriting_a_namespaced_sentinel_without_its_namespace_is_refused() {
        use crate::common::namespace::ElementPrefix;
        let s = test_session();
        exec(&s, hset(&s, b"h", &bs(&["a", "1"]))).await;

        let store = s.store();
        let tx = store
            .begin(true, kv::kv::TxIsolation::Snapshot)
            .await
            .unwrap();
        let err = write_sentinel(
            &*tx,
            &s.public_key(b"h"),
            9,
            &ElementPrefix::legacy(s.private_key(b"h")),
        )
        .await;
        assert!(
            err.is_err(),
            "dropping a namespace would strand the elements"
        );
    }

    #[tokio::test]
    async fn hset_new_and_update() {
        let session = test_session();
        // New field: returns 1.
        let r = exec(
            &session,
            hset(
                &session,
                b"h",
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        assert_eq!(expect_int(&r), 1);
        // Update: returns 0.
        let r = exec(
            &session,
            hset(
                &session,
                b"h",
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v2")],
            ),
        )
        .await;
        assert_eq!(expect_int(&r), 0);
    }

    #[tokio::test]
    async fn hset_multiple_fields() {
        let session = test_session();
        let r = exec(
            &session,
            hset(
                &session,
                b"h",
                &[
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"1"),
                    Bytes::from_static(b"b"),
                    Bytes::from_static(b"2"),
                    Bytes::from_static(b"c"),
                    Bytes::from_static(b"3"),
                ],
            ),
        )
        .await;
        assert_eq!(expect_int(&r), 3);
        assert_eq!(expect_int(&exec(&session, hlen(&session, b"h")).await), 3);
    }

    #[tokio::test]
    async fn hget_existing_and_missing() {
        let session = test_session();
        exec(
            &session,
            hset(
                &session,
                b"h",
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        let r = exec(&session, hget(&session, b"h", b"f")).await;
        assert_eq!(expect_bulk(&r), Some(Bytes::from_static(b"v")));
        let r = exec(&session, hget(&session, b"h", b"missing")).await;
        assert_eq!(expect_bulk(&r), None);
        let r = exec(&session, hget(&session, b"no_key", b"f")).await;
        assert_eq!(expect_bulk(&r), None);
    }

    #[tokio::test]
    async fn hdel_removes_and_cleans_sentinel() {
        let session = test_session();
        exec(
            &session,
            hset(
                &session,
                b"h",
                &[
                    Bytes::from_static(b"f1"),
                    Bytes::from_static(b"v1"),
                    Bytes::from_static(b"f2"),
                    Bytes::from_static(b"v2"),
                ],
            ),
        )
        .await;
        let r = exec(&session, hdel(&session, b"h", &[Bytes::from_static(b"f1")])).await;
        assert_eq!(expect_int(&r), 1);
        assert_eq!(expect_int(&exec(&session, hlen(&session, b"h")).await), 1);

        // Delete last field: sentinel should also go away.
        let r = exec(&session, hdel(&session, b"h", &[Bytes::from_static(b"f2")])).await;
        assert_eq!(expect_int(&r), 1);
        assert_eq!(expect_int(&exec(&session, hlen(&session, b"h")).await), 0);
    }

    #[tokio::test]
    async fn hexists_and_hsetnx() {
        let session = test_session();
        exec(
            &session,
            hset(
                &session,
                b"h",
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        assert_eq!(
            expect_int(&exec(&session, hexists(&session, b"h", b"f")).await),
            1
        );
        assert_eq!(
            expect_int(&exec(&session, hexists(&session, b"h", b"x")).await),
            0
        );

        // HSETNX on existing → 0.
        assert_eq!(
            expect_int(&exec(&session, hsetnx(&session, b"h", b"f", b"new")).await),
            0
        );
        // HSETNX on new field → 1.
        assert_eq!(
            expect_int(&exec(&session, hsetnx(&session, b"h", b"g", b"new")).await),
            1
        );
        assert_eq!(expect_int(&exec(&session, hlen(&session, b"h")).await), 2);
    }

    #[tokio::test]
    async fn hmget_nullable_array() {
        let session = test_session();
        exec(
            &session,
            hset(
                &session,
                b"h",
                &[
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"1"),
                    Bytes::from_static(b"b"),
                    Bytes::from_static(b"2"),
                ],
            ),
        )
        .await;
        let r = exec(
            &session,
            hmget(
                &session,
                b"h",
                &[
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"x"),
                    Bytes::from_static(b"b"),
                ],
            ),
        )
        .await;
        match r {
            RespValue::Array(Some(items)) => {
                assert_eq!(items.len(), 3);
                assert_eq!(
                    items[0],
                    RespValue::BulkString(Some(Bytes::from_static(b"1")))
                );
                assert_eq!(items[1], RespValue::BulkString(None));
                assert_eq!(
                    items[2],
                    RespValue::BulkString(Some(Bytes::from_static(b"2")))
                );
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn hkeys_hvals_hgetall() {
        let session = test_session();
        exec(
            &session,
            hset(
                &session,
                b"h",
                &[
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"1"),
                    Bytes::from_static(b"b"),
                    Bytes::from_static(b"2"),
                ],
            ),
        )
        .await;

        let mut keys = expect_bulk_array(&exec(&session, hkeys(&session, b"h")).await);
        keys.sort();
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);

        let mut vals = expect_bulk_array(&exec(&session, hvals(&session, b"h")).await);
        vals.sort();
        assert_eq!(vals, vec![b"1".to_vec(), b"2".to_vec()]);

        let all = expect_bulk_array(&exec(&session, hgetall(&session, b"h")).await);
        assert_eq!(all.len(), 4);

        // Missing key → empty.
        assert_eq!(
            expect_bulk_array(&exec(&session, hkeys(&session, b"missing")).await).len(),
            0
        );
    }

    #[tokio::test]
    async fn hincrby_and_hincrbyfloat() {
        let session = test_session();
        // HINCRBY on new field.
        let r = exec(&session, hincrby(&session, b"h", b"c", 5)).await;
        assert_eq!(expect_int(&r), 5);
        let r = exec(&session, hincrby(&session, b"h", b"c", 3)).await;
        assert_eq!(expect_int(&r), 8);

        // HINCRBYFLOAT on new field.
        let r = exec(&session, hincrbyfloat(&session, b"h", b"s", 1.5)).await;
        assert_eq!(expect_bulk(&r), Some(Bytes::from_static(b"1.5")));
        let r = exec(&session, hincrbyfloat(&session, b"h", b"s", 2.5)).await;
        assert_eq!(expect_bulk(&r), Some(Bytes::from_static(b"4")));
    }

    #[tokio::test]
    async fn hstrlen_existing_and_missing() {
        let session = test_session();
        exec(
            &session,
            hset(
                &session,
                b"h",
                &[Bytes::from_static(b"f"), Bytes::from_static(b"hello!")],
            ),
        )
        .await;
        assert_eq!(
            expect_int(&exec(&session, hstrlen(&session, b"h", b"f")).await),
            6
        );
        assert_eq!(
            expect_int(&exec(&session, hstrlen(&session, b"h", b"missing")).await),
            0
        );
    }

    #[tokio::test]
    async fn hrandfield_missing_key_is_null() {
        let session = test_session();
        let r = exec(&session, hrandfield(&session, b"missing", None, false)).await;
        assert_eq!(expect_bulk(&r), None);
    }

    #[tokio::test]
    async fn hrandfield_missing_key_with_count_is_empty_array() {
        let session = test_session();
        let r = exec(&session, hrandfield(&session, b"missing", Some(1), false)).await;
        assert_eq!(r, RespValue::Array(Some(Vec::new())));
    }
}
