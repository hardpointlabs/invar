//! Redis stream commands: `XADD`, `XLEN`, `XRANGE`, `XREVRANGE`, `XREAD`,
//! `XDEL`, `XTRIM`, `XSETID`, and `XINFO`.
//!
//! A stream is a family of entry sub-entries under private keys, fronted by a
//! sentinel entry under the public key:
//!
//! * The **sentinel** (public key, metadata `ValueType::Stream`) stores a
//!   fixed 72-byte payload encoding the version counter, entry count, last
//!   generated entry ID, first live entry ID, max-deleted entry ID, and
//!   lifetime entries-added counter. See [`StreamMeta`].
//! * Each **entry** lives under the private key
//!   `-<db>:<keyname>\x00<version>:<ms_padded>-<seq_padded>` where the
//!   version counter starts at 1 and is bumped on `XTRIM` (orphaning old
//!   entries for LSM compaction), and `ms`/`seq` are 20-digit zero-padded
//!   decimals so lexicographic ordering matches numeric ordering. The stored
//!   value is the serialized field-value pairs (see [`encode_entry_value`]).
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

use std::ops::Bound;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use kv::kv::{BoxFuture, Entry, Error as KvError, Tx, TxIsolation};

use crate::common::namespace::{
    self, base_type, resolve_prefix, resolve_prefix_for_write, ElementPrefix,
};
use crate::common::op::{err_resp, DbError, DbOp, DbResult, QueuedOp, WireOp};
use crate::common::session::Session;
use crate::common::{BlockingSignal, Claim, RedisStore, ValueType, WatchRegistry};
use crate::resp::RespValue;

/// Metadata type byte stamped on the sentinel entry.
const TYPE_STREAM: u8 = ValueType::Stream as u8;

/// Sentinel payload size: 9 × u64 = 72 bytes.
const SENTINEL_SIZE: usize = 9 * 8;

/// Width of the zero-padded decimal representation of a `u64` in entry keys.
const ENTRY_ID_WIDTH: usize = 20;

fn internal_error() -> RespValue {
    RespValue::Error(Bytes::from_static(b"ERR internal error"))
}

// ---------------------------------------------------------------------------
// StreamEntryId
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamEntryId {
    ms: u64,
    seq: u64,
}

/// The reply to a stream ID argument that does not parse, as Redis words it.
pub const INVALID_STREAM_ID: &str = "ERR Invalid stream ID specified as stream command argument";

impl StreamEntryId {
    const ZERO: Self = Self { ms: 0, seq: 0 };
    /// The largest possible ID, which `+` stands for at the start of a range.
    const MAX: Self = Self {
        ms: u64::MAX,
        seq: u64::MAX,
    };

    fn new(ms: u64, seq: u64) -> Self {
        Self { ms, seq }
    }

    fn pad(v: u64) -> String {
        format!("{:0width$}", v, width = ENTRY_ID_WIDTH)
    }

    /// The key suffix used in storage: `<ms_padded>-<seq_padded>`.
    fn key_part(&self) -> String {
        format!("{}-{}", Self::pad(self.ms), Self::pad(self.seq))
    }

    fn display(&self) -> String {
        format!("{}-{}", self.ms, self.seq)
    }

    /// Parses `<ms>-<seq>`, or a bare `<ms>`, which stands for
    /// `<ms>-<missing_seq>` as in Redis. `None` for anything else, including
    /// `-` and `+`.
    fn parse(s: &[u8], missing_seq: u64) -> Option<Self> {
        let s = std::str::from_utf8(s).ok()?;
        let (ms, seq) = match s.split_once('-') {
            Some((ms, seq)) => (ms.parse::<u64>().ok()?, seq.parse::<u64>().ok()?),
            None => (s.parse::<u64>().ok()?, missing_seq),
        };
        Some(Self { ms, seq })
    }

    /// Parses a stream ID argument: `<ms>-<seq>`, or a bare `<ms>`, which
    /// stands for `<ms>-0`. `None` if it is not a valid ID.
    pub fn from_str_bytes(s: &[u8]) -> Option<Self> {
        Self::parse(s, 0)
    }
}

/// Parses the start of an `XRANGE`/`XREVRANGE` range. `Some(None)` is `-`,
/// an open start; `+` is the largest possible ID; a bare `<ms>` stands for
/// `<ms>-0`. `None` if it is not a valid ID.
pub fn parse_range_start(s: &[u8]) -> Option<Option<StreamEntryId>> {
    match s {
        b"-" => Some(None),
        b"+" => Some(Some(StreamEntryId::MAX)),
        _ => Some(Some(StreamEntryId::parse(s, 0)?)),
    }
}

/// Parses the end of an `XRANGE`/`XREVRANGE` range. `Some(None)` is `+`, an
/// open end; `-` is the smallest ID, `0-0`; a bare `<ms>` stands for the last
/// ID of that millisecond, `<ms>-18446744073709551615`. `None` if it is not a
/// valid ID.
pub fn parse_range_end(s: &[u8]) -> Option<Option<StreamEntryId>> {
    match s {
        b"+" => Some(None),
        b"-" => Some(Some(StreamEntryId::ZERO)),
        _ => Some(Some(StreamEntryId::parse(s, u64::MAX)?)),
    }
}

/// Parses a stream ID that may be a bare `ms-seq` or the special `$` marker.
/// `None` is returned for the bare `$` (meaning "last entry" for XREAD).
pub fn parse_stream_id_arg(s: &[u8]) -> Option<Option<StreamEntryId>> {
    if s == b"$" {
        Some(None)
    } else {
        Some(Some(StreamEntryId::from_str_bytes(s)?))
    }
}

// ---------------------------------------------------------------------------
// StreamMeta  (72-byte sentinel payload)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct StreamMeta {
    version: u64,
    count: u64,
    last_id: StreamEntryId,
    first_id: StreamEntryId,
    max_deleted_id: StreamEntryId,
    entries_added: u64,
}

impl StreamMeta {
    fn new() -> Self {
        Self {
            version: 1,
            count: 0,
            last_id: StreamEntryId::ZERO,
            first_id: StreamEntryId::ZERO,
            max_deleted_id: StreamEntryId::ZERO,
            entries_added: 0,
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(SENTINEL_SIZE);
        buf.extend_from_slice(&self.version.to_be_bytes());
        buf.extend_from_slice(&self.count.to_be_bytes());
        buf.extend_from_slice(&self.last_id.ms.to_be_bytes());
        buf.extend_from_slice(&self.last_id.seq.to_be_bytes());
        buf.extend_from_slice(&self.first_id.ms.to_be_bytes());
        buf.extend_from_slice(&self.first_id.seq.to_be_bytes());
        buf.extend_from_slice(&self.max_deleted_id.ms.to_be_bytes());
        buf.extend_from_slice(&self.max_deleted_id.seq.to_be_bytes());
        buf.extend_from_slice(&self.entries_added.to_be_bytes());
        buf
    }

    fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < SENTINEL_SIZE {
            return None;
        }
        let mut o = 0;
        let mut ru = || -> u64 {
            let v = u64::from_be_bytes(data[o..o + 8].try_into().unwrap());
            o += 8;
            v
        };
        Some(Self {
            version: ru(),
            count: ru(),
            last_id: StreamEntryId::new(ru(), ru()),
            first_id: StreamEntryId::new(ru(), ru()),
            max_deleted_id: StreamEntryId::new(ru(), ru()),
            entries_added: ru(),
        })
    }
}

// ---------------------------------------------------------------------------
// Key helpers
// ---------------------------------------------------------------------------

/// Builds the full private key for an entry:
/// `-<db>:<key>\x00<version>:<ms_padded>-<seq_padded>`
fn entry_key(node_prefix: &[u8], version: u64, id: &StreamEntryId) -> Vec<u8> {
    let version_str = version.to_string();
    let id_part = id.key_part();
    let mut key = Vec::with_capacity(node_prefix.len() + 1 + version_str.len() + 1 + id_part.len());
    key.extend_from_slice(node_prefix);
    key.push(0);
    key.extend_from_slice(version_str.as_bytes());
    key.push(b':');
    key.extend_from_slice(id_part.as_bytes());
    key
}

/// Builds the prefix that enumerates all entries for a given version:
/// `-<db>:<key>\x00<version>:`
fn entry_prefix(node_prefix: &[u8], version: u64) -> Vec<u8> {
    let version_str = version.to_string();
    let mut prefix = Vec::with_capacity(node_prefix.len() + 1 + version_str.len() + 1);
    prefix.extend_from_slice(node_prefix);
    prefix.push(0);
    prefix.extend_from_slice(version_str.as_bytes());
    prefix.push(b':');
    prefix
}

/// Extracts the [`StreamEntryId`] from the key suffix after the version
/// prefix. `prefix_len` is the byte length of the prefix up to and including
/// the `:` separator.
fn entry_id_from_key(key: &[u8], prefix_len: usize) -> Option<StreamEntryId> {
    let suffix = key.get(prefix_len..)?;
    let s = std::str::from_utf8(suffix).ok()?;
    let parts = s.split_once('-')?;
    let ms_s = parts.0;
    let seq_s = parts.1;
    let ms = ms_s.trim_start_matches('0').parse::<u64>().unwrap_or(0);
    let seq = seq_s.trim_start_matches('0').parse::<u64>().unwrap_or(0);
    Some(StreamEntryId::new(ms, seq))
}

/// Returns the `Bound` for the start of an entry range. If `id` is `None`,
/// the range starts at the beginning of the version prefix.
fn range_start_bound(
    node_prefix: &[u8],
    version: u64,
    id: Option<&StreamEntryId>,
) -> Bound<Vec<u8>> {
    match id {
        Some(id) => Bound::Included(entry_key(node_prefix, version, id)),
        None => Bound::Included(entry_prefix(node_prefix, version)),
    }
}

/// Returns the `Bound` for the end of an entry range. If `id` is `None`,
/// the range extends to the end of the version prefix: it excludes the
/// prefix with its trailing `:` replaced by `;`, the next byte, which sorts
/// after every entry key of this version and before any other key. A
/// descending scan starts at this bound, so it must not run past the stream.
fn range_end_bound(node_prefix: &[u8], version: u64, id: Option<&StreamEntryId>) -> Bound<Vec<u8>> {
    match id {
        Some(id) => Bound::Included(entry_key(node_prefix, version, id)),
        None => {
            let mut end = entry_prefix(node_prefix, version);
            if let Some(last) = end.last_mut() {
                *last = b':' + 1;
            }
            Bound::Excluded(end)
        }
    }
}

// ---------------------------------------------------------------------------
// Sentinel read/write
// ---------------------------------------------------------------------------

async fn read_sentinel(tx: &dyn Tx, public_key: &[u8]) -> Result<StreamMeta, DbError> {
    let item = tx.get(public_key).await?;
    if base_type(item.metadata()) != TYPE_STREAM {
        return Err(DbError::WrongType);
    }
    StreamMeta::decode(namespace::payload(&item)?).ok_or(DbError::Kv(KvError::KeyNotFound))
}

/// Writes the stream sentinel. `prefix` is the prefix the stream's entries are
/// stored under; the sentinel records it when it is a namespace and keeps the
/// key's TTL.
async fn write_sentinel(
    tx: &dyn Tx,
    public_key: &[u8],
    meta: &StreamMeta,
    prefix: &ElementPrefix,
) -> Result<(), DbError> {
    namespace::write_sentinel(tx, public_key, meta.encode(), TYPE_STREAM, prefix).await
}

// ---------------------------------------------------------------------------
// Entry value encoding / decoding  (4-byte length-prefixed field-value pairs)
// ---------------------------------------------------------------------------

fn encode_entry_value(fields: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut buf = Vec::new();
    for (field, value) in fields {
        buf.extend_from_slice(&(field.len() as u32).to_be_bytes());
        buf.extend_from_slice(field);
        buf.extend_from_slice(&(value.len() as u32).to_be_bytes());
        buf.extend_from_slice(value);
    }
    buf
}

fn decode_entry_value(data: &[u8]) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut pairs = Vec::new();
    let mut o = 0;
    while o + 4 <= data.len() {
        let fl = u32::from_be_bytes(data[o..o + 4].try_into().unwrap()) as usize;
        o += 4;
        if o + fl + 4 > data.len() {
            return None;
        }
        let field = data[o..o + fl].to_vec();
        o += fl;
        let vl = u32::from_be_bytes(data[o..o + 4].try_into().unwrap()) as usize;
        o += 4;
        if o + vl > data.len() {
            return None;
        }
        let value = data[o..o + vl].to_vec();
        o += vl;
        pairs.push((field, value));
    }
    Some(pairs)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn current_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn entry_id_resp(id: &StreamEntryId) -> RespValue {
    RespValue::BulkString(Some(Bytes::from(id.display())))
}

/// Renders a single stream entry for RESP: `["<id>", ["f1", "v1", ...]]`.
fn entry_resp(id: &StreamEntryId, fields: &[(Vec<u8>, Vec<u8>)]) -> RespValue {
    let mut items = Vec::with_capacity(2);
    items.push(entry_id_resp(id));
    let flat: Vec<RespValue> = fields
        .iter()
        .flat_map(|(f, v)| {
            [
                RespValue::BulkString(Some(Bytes::copy_from_slice(f))),
                RespValue::BulkString(Some(Bytes::copy_from_slice(v))),
            ]
        })
        .collect();
    items.push(RespValue::Array(Some(flat)));
    RespValue::Array(Some(items))
}

/// Where a read of a stream's entries starts: at `start`, but never below the
/// stream's `first_id`. Every entry below `first_id` has been deleted, so
/// starting there skips only the tombstones trims and deletes left behind.
fn scan_floor(start: Option<StreamEntryId>, meta: &StreamMeta) -> StreamEntryId {
    start.unwrap_or(StreamEntryId::ZERO).max(meta.first_id)
}

/// Shared range-scan logic used by XRANGE, XREVRANGE, and XREAD.
/// Returns at most `count` entries in ascending ID order, or, with
/// `descending`, the last `count` entries of the range in descending order.
async fn scan_entries(
    tx: &dyn Tx,
    node_prefix: &[u8],
    version: u64,
    start: Option<&StreamEntryId>,
    end: Option<&StreamEntryId>,
    count: usize,
    descending: bool,
) -> Result<Vec<(StreamEntryId, Vec<(Vec<u8>, Vec<u8>)>)>, DbError> {
    if let (Some(start), Some(end)) = (start, end) {
        if start > end {
            return Ok(Vec::new());
        }
    }
    let prefix = entry_prefix(node_prefix, version);
    let prefix_len = prefix.len();
    let s = range_start_bound(node_prefix, version, start);
    let e = range_end_bound(node_prefix, version, end);
    let s_ref = s.as_ref().map(|v| v.as_slice());
    let e_ref = e.as_ref().map(|v| v.as_slice());
    let mut it = if descending {
        tx.new_range_iterator_rev(s_ref, e_ref).await?
    } else {
        tx.new_range_iterator(s_ref, e_ref).await?
    };
    let mut results = Vec::new();
    while it.next().await {
        if let Some(item) = it.item() {
            if !item.key().starts_with(&prefix) {
                break;
            }
            if let Some(id) = entry_id_from_key(item.key(), prefix_len) {
                let fields = decode_entry_value(item.value()).unwrap_or_default();
                results.push((id, fields));
                if results.len() >= count {
                    break;
                }
            }
        }
    }
    let err = it.err().cloned();
    if let Some(e) = err {
        it.close().await?;
        return Err(DbError::Kv(e));
    }
    it.close().await?;
    Ok(results)
}

// ===========================================================================
// Command factory functions
// ===========================================================================

/// `XADD key [NOMKSTREAM] [MAXLEN [~] count | MINID [~] ms-seq] *|id field
/// value [field value ...]`
pub fn xadd(
    session: &Session,
    key: &[u8],
    nomkstream: bool,
    max_len: Option<u64>,
    min_id: Option<StreamEntryId>,
    id: Option<StreamEntryId>,
    field_values: &[Bytes],
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XAddOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            nomkstream,
            max_len,
            min_id,
            explicit_id: id,
            field_values: field_values.iter().map(|b| b.to_vec()).collect(),
            registry: session.registry(),
        }),
        wire_op: Box::new(XAddWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XLEN key`
pub fn xlen(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XLenOp {
            public_key: session.public_key(key),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XRANGE key start end [COUNT count]`
pub fn xrange(
    session: &Session,
    key: &[u8],
    start: Option<StreamEntryId>,
    end: Option<StreamEntryId>,
    count: usize,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XRangeOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            start,
            end,
            count,
            reverse: false,
        }),
        wire_op: Box::new(XRangeWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XREVRANGE key end start [COUNT count]`
pub fn xrevrange(
    session: &Session,
    key: &[u8],
    start: Option<StreamEntryId>,
    end: Option<StreamEntryId>,
    count: usize,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XRangeOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            start,
            end,
            count,
            reverse: true,
        }),
        wire_op: Box::new(XRangeWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]`
///
/// `block_ms` is `None` for a non-blocking read, `Some(0)` to block until an
/// entry arrives, or `Some(n)` to block for at most `n` milliseconds. Inside a
/// `MULTI`/`EXEC` or Lua script a `BLOCK` request degrades to a non-blocking
/// read.
pub fn xread(
    session: &Session,
    keys: &[Bytes],
    ids: Vec<Option<StreamEntryId>>,
    count: usize,
    block_ms: Option<i64>,
) -> QueuedOp {
    let can_block = session.should_block() && block_ms.is_some();
    let timeout = block_ms.unwrap_or(0) as f64 / 1000.0;
    QueuedOp {
        db_op: Box::new(XReadOp {
            store: session.store(),
            registry: session.registry(),
            streams: keys
                .iter()
                .map(|k| XReadStream {
                    public_key: session.public_key(k),
                    node_prefix: session.private_key(k),
                    name: Bytes::copy_from_slice(k),
                })
                .collect(),
            ids,
            count,
            timeout,
            can_block,
            blocking: session.blocking_signal(),
        }),
        wire_op: Box::new(XReadWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.keys_sv(keys)),
    }
}

/// `XDEL key id [id ...]`
///
/// `ids` is `None` when an ID argument did not parse. As in Redis, the key is
/// checked first: a missing key replies 0 and another type WRONGTYPE, before
/// the invalid ID error.
pub fn xdel(session: &Session, key: &[u8], ids: Option<&[StreamEntryId]>) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XDelOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            ids: ids.map(<[StreamEntryId]>::to_vec),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XTRIM key MAXLEN [~] count | MINID [~] ms-seq`
pub fn xtrim_maxlen(session: &Session, key: &[u8], max_len: u64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XTrimOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            max_len: Some(max_len),
            min_id: None,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XTRIM key MINID [~] ms-seq`
pub fn xtrim_minid(session: &Session, key: &[u8], min_id: StreamEntryId) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XTrimOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            max_len: None,
            min_id: Some(min_id),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XSETID key last-entry-id`
pub fn xsetid(session: &Session, key: &[u8], last_id: StreamEntryId) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XSetIdOp {
            public_key: session.public_key(key),
            node_prefix: session.private_key(key),
            last_id,
        }),
        wire_op: Box::new(OkWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `XINFO STREAM key`
pub fn xinfo_stream(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(XInfoStreamOp {
            public_key: session.public_key(key),
        }),
        wire_op: Box::new(XInfoStreamWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

// ===========================================================================
// DbOp implementations
// ===========================================================================

// --- XADD ---

/// The result of an `XADD` DbOp: the generated entry ID plus a
/// notification to wake blocked `XREAD` clients, delivered by the wire side
/// after the transaction commits.
struct XAddResult {
    id: String,
    claim: Claim,
}

/// The result of an `XADD NOMKSTREAM` on a missing key: nothing was added,
/// so there is no ID to reply with and no reader to wake.
struct XAddNoStream;

struct XAddOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    nomkstream: bool,
    max_len: Option<u64>,
    min_id: Option<StreamEntryId>,
    explicit_id: Option<StreamEntryId>,
    field_values: Vec<Vec<u8>>,
    registry: Arc<WatchRegistry>,
}

impl XAddOp {
    fn release_claims_impl(&self, result: &DbResult) {
        if let Some(xadd) = result.downcast_ref::<XAddResult>() {
            self.registry.release_front(&xadd.claim);
        }
    }
}

impl DbOp for XAddOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let nomkstream = self.nomkstream;
        let max_len = self.max_len;
        let min_id = self.min_id;
        let explicit_id = self.explicit_id;
        let field_values = self.field_values.clone();
        let registry = self.registry.clone();
        Box::pin(async move {
            // 0-0 is checked before the key, as Redis does: it is never a
            // valid ID, whatever the key holds or whether it exists. An
            // emptied stream keeps its last ID, so 0-0 would otherwise get
            // the "equal or smaller" error instead.
            if explicit_id == Some(StreamEntryId::ZERO) {
                return Err(DbError::Redis(
                    "The ID specified in XADD must be greater than 0-0".to_string(),
                ));
            }
            let node_prefix = resolve_prefix_for_write(tx, &public_key, &node_prefix).await?;
            let mut meta = match read_sentinel(tx, &public_key).await {
                Ok(m) => m,
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    // NOMKSTREAM on a missing key adds nothing and replies
                    // nil, as in Redis.
                    if nomkstream {
                        let result: DbResult = Box::new(XAddNoStream);
                        return Ok(result);
                    }
                    StreamMeta::new()
                }
                Err(e) => return Err(e),
            };

            // No ID is left above the largest possible one, whether given or
            // generated.
            if meta.last_id == StreamEntryId::MAX {
                return Err(DbError::Redis(
                    "The stream has exhausted the last possible ID, unable to add more items"
                        .to_string(),
                ));
            }

            // Resolve entry ID.
            let id = match explicit_id {
                Some(id) => {
                    // Compare whole IDs, in (ms, seq) order: 4-9 is below 5-3.
                    if id <= meta.last_id {
                        return Err(DbError::Redis(
                            "The ID specified in XADD is equal or smaller than the target stream top item"
                                .to_string(),
                        ));
                    }
                    id
                }
                None => {
                    let now = current_time_ms();
                    if now > meta.last_id.ms {
                        StreamEntryId::new(now, 0)
                    } else {
                        // Carries into the millisecond part when the
                        // sequence is used up; the last ID is below MAX here.
                        bump_seq(meta.last_id)
                    }
                }
            };

            // Parse field-value pairs.
            if !field_values.len().is_multiple_of(2) {
                return Err(DbError::Redis(
                    "wrong number of arguments for XADD".to_string(),
                ));
            }
            let fields: Vec<(Vec<u8>, Vec<u8>)> = field_values
                .chunks(2)
                .map(|c| (c[0].clone(), c[1].clone()))
                .collect();

            if let Some(event_field) = fields.iter().find(|(k, _)| k.as_slice() == b"event") {
                if event_field.1 == b"delayed" {
                    let job_id = fields
                        .iter()
                        .find(|(k, _)| k.as_slice() == b"jobId")
                        .map(|(_, v)| String::from_utf8_lossy(v).into_owned());
                    let delay = fields
                        .iter()
                        .find(|(k, _)| k.as_slice() == b"delay")
                        .map(|(_, v)| String::from_utf8_lossy(v).into_owned());
                    tracing::debug!(
                        key = %String::from_utf8_lossy(&public_key),
                        jobId = %job_id.unwrap_or_default(),
                        delay = %delay.unwrap_or_default(),
                        "delayed event xadd"
                    );
                }
            }

            // Write entry.
            let key = entry_key(&node_prefix, meta.version, &id);
            let value = encode_entry_value(&fields);
            tx.set(Entry::new(key, value).metadata(TYPE_STREAM))?;

            // Update sentinel.
            let is_first = meta.count == 0;
            meta.count += 1;
            meta.entries_added += 1;
            meta.last_id = id;
            // `first_id` must never be above a live entry: scans and trims
            // start there. An ID below it is possible after XSETID lowered
            // the last ID.
            if is_first || id < meta.first_id {
                meta.first_id = id;
            }
            write_sentinel(tx, &public_key, &meta, &node_prefix).await?;

            // Trim if requested.
            if max_len.is_some() || min_id.is_some() {
                do_trim(tx, &public_key, &node_prefix, &mut meta, max_len, min_id).await?;
                write_sentinel(tx, &public_key, &meta, &node_prefix).await?;
            }

            // Every XREAD client parked on this key is woken once this
            // transaction commits (see `stream_notification`).
            let claim = registry.stream_notification(&public_key);

            let result: DbResult = Box::new(XAddResult {
                id: id.display(),
                claim,
            });
            Ok(result)
        })
    }

    fn release_claims(&self, result: &DbResult) {
        self.release_claims_impl(result);
    }

    /// The script path may not wake a claim until its transaction commits, so
    /// strip it out here and hand it to the script for deferred delivery.
    fn defer_claims(&self, result: &mut DbResult, into: &Mutex<Vec<Claim>>) {
        if let Some(xadd) = result.downcast_mut::<XAddResult>() {
            // Placeholder left behind; the real claim is delivered by the script.
            let claim = std::mem::replace(
                &mut xadd.claim,
                self.registry.stream_notification(&self.public_key),
            );
            into.lock()
                .expect("deferred claims mutex poisoned")
                .push(claim);
        }
    }
}

// --- XLEN ---

struct XLenOp {
    public_key: Vec<u8>,
}

impl DbOp for XLenOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        Box::pin(async move {
            let count = match read_sentinel(tx, &public_key).await {
                Ok(m) => m.count,
                Err(DbError::Kv(KvError::KeyNotFound)) => 0,
                Err(e) => return Err(e),
            };
            let result: DbResult = Box::new(count as i64);
            Ok(result)
        })
    }
}

// --- XRANGE / XREVRANGE ---

struct XRangeOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    start: Option<StreamEntryId>,
    end: Option<StreamEntryId>,
    /// `COUNT 0` (or a negative COUNT) is 0 and replies with a null array.
    count: usize,
    reverse: bool,
}

/// The result of an `XRANGE`/`XREVRANGE` with `COUNT 0` on a stream: Redis
/// replies with a null array rather than an empty one.
struct XRangeNoCount;

impl DbOp for XRangeOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let start = self.start;
        let end = self.end;
        let count = self.count;
        let reverse = self.reverse;
        Box::pin(async move {
            let node_prefix = resolve_prefix(tx, &public_key, &node_prefix).await?;
            let meta = match read_sentinel(tx, &public_key).await {
                Ok(m) => m,
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    #[allow(clippy::box_default)]
                    let result: DbResult =
                        Box::new(Vec::<(StreamEntryId, Vec<(Vec<u8>, Vec<u8>)>)>::new());
                    return Ok(result);
                }
                Err(e) => return Err(e),
            };
            // Only after the key and its type, as Redis does.
            if count == 0 {
                let result: DbResult = Box::new(XRangeNoCount);
                return Ok(result);
            }
            // An empty stream has no entries to scan for, only tombstones.
            if meta.count == 0 {
                #[allow(clippy::box_default)]
                let result: DbResult =
                    Box::new(Vec::<(StreamEntryId, Vec<(Vec<u8>, Vec<u8>)>)>::new());
                return Ok(result);
            }
            let start = scan_floor(start, &meta);
            // XREVRANGE scans backward from the end of the range, so COUNT
            // keeps the newest entries.
            let entries = scan_entries(
                tx,
                &node_prefix,
                meta.version,
                Some(&start),
                end.as_ref(),
                count,
                reverse,
            )
            .await?;
            let result: DbResult = Box::new(entries);
            Ok(result)
        })
    }
}

// --- XREAD ---

#[derive(Clone)]
struct XReadStream {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    name: Bytes,
}

struct XReadOp {
    store: Arc<dyn RedisStore>,
    registry: Arc<WatchRegistry>,
    streams: Vec<XReadStream>,
    ids: Vec<Option<StreamEntryId>>,
    count: usize,
    /// Block timeout in seconds; only consulted when `can_block`.
    timeout: f64,
    can_block: bool,
    blocking: BlockingSignal,
}

// TODO we should properly type this list of read results,
// e.g:
//
// struct StreamEntry {
//     id: StreamEntryId,
//     fields: Vec<(Vec<u8>, Vec<u8>)>,
// }
//
// struct StreamReadResult {
//     name: Bytes,
//     entries: Vec<StreamEntry>,
// }
type StreamList = Vec<(Bytes, Vec<(StreamEntryId, Vec<(Vec<u8>, Vec<u8>)>)>)>;

/// Resolves each `$` (represented as `None`) to the stream's current last
/// entry ID, so the resolved IDs stay stable across re-reads after a block.
/// Non-`$` IDs are returned unchanged.
async fn resolve_read_ids(
    tx: &dyn Tx,
    streams: &[XReadStream],
    ids: &[Option<StreamEntryId>],
) -> Result<Vec<Option<StreamEntryId>>, DbError> {
    let mut resolved = Vec::with_capacity(ids.len());
    for (stream, id_arg) in streams.iter().zip(ids.iter()) {
        match id_arg {
            None => {
                // `$`: pin to the current last_id (exclusive).
                let last = match read_sentinel(tx, &stream.public_key).await {
                    Ok(m) => Some(m.last_id),
                    Err(DbError::Kv(KvError::KeyNotFound)) => None,
                    Err(e) => return Err(e),
                };
                resolved.push(last);
            }
            Some(id) => resolved.push(Some(*id)),
        }
    }
    Ok(resolved)
}

/// Bumps `id` by one sequence number, carrying into the millisecond part when
/// the sequence overflows, so an exclusive scan land on the next possible ID.
/// `id` must be below `StreamEntryId::MAX`, which has no next ID.
fn bump_seq(id: StreamEntryId) -> StreamEntryId {
    if id.seq < u64::MAX {
        StreamEntryId::new(id.ms, id.seq + 1)
    } else {
        StreamEntryId::new(id.ms + 1, 0)
    }
}

/// Reads each stream strictly after its (already-resolved) ID, up to `count`
/// entries per stream. A stream with no entries after its ID yields an empty
/// list, which the reply leaves out.
async fn read_streams(
    tx: &dyn Tx,
    streams: &[XReadStream],
    ids: &[Option<StreamEntryId>],
    count: usize,
) -> Result<StreamList, DbError> {
    let mut results: StreamList = Vec::new();
    for (stream, id_arg) in streams.iter().zip(ids.iter()) {
        let meta = match read_sentinel(tx, &stream.public_key).await {
            Ok(m) => m,
            Err(DbError::Kv(KvError::KeyNotFound)) => {
                results.push((stream.name.clone(), Vec::new()));
                continue;
            }
            Err(e) => return Err(e),
        };
        // An empty stream has no entries to scan for, only tombstones.
        if meta.count == 0 {
            results.push((stream.name.clone(), Vec::new()));
            continue;
        }
        // Nothing can come after the largest possible ID, which `bump_seq`
        // could not step past (#242).
        if *id_arg == Some(StreamEntryId::MAX) {
            results.push((stream.name.clone(), Vec::new()));
            continue;
        }
        // scan_entries is inclusive on the start bound, so bump seq by 1 to
        // start from the next possible entry after `id_arg`, and never below
        // the first live entry.
        let scan_start = Some(scan_floor(id_arg.map(bump_seq), &meta));
        let node_prefix = resolve_prefix(tx, &stream.public_key, &stream.node_prefix).await?;
        let entries = scan_entries(
            tx,
            &node_prefix,
            meta.version,
            scan_start.as_ref(),
            None,
            count,
            false,
        )
        .await?;
        results.push((stream.name.clone(), entries));
    }
    Ok(results)
}

impl DbOp for XReadOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        if !self.can_block {
            tracing::debug!(
                blockers = 0,
                streams = self.streams.len(),
                "xread op non-blocking"
            );
            // Non-blocking, and the MULTI/script degrade path: use the
            // dispatcher's batch transaction.
            let streams = self.streams.clone();
            let ids = self.ids.clone();
            let count = self.count;
            return Box::pin(async move {
                let resolved = resolve_read_ids(tx, &streams, &ids).await?;
                let results = read_streams(tx, &streams, &resolved, count).await?;
                let result: DbResult = Box::new(results);
                Ok(result)
            });
        }

        // Blocking mode: open our own transaction, resolve `$`, and try a read.
        // If anything is available, return it. Otherwise wait on the watch
        // registry; once woken, re-read in a fresh transaction (so we see the
        // entry the writer committed) and return the new entries.
        //
        // The waiter registers *before* each read. A write that commits
        // between the read and the wait then still wakes us; registering
        // after the read would leave a window in which that write is missed
        // and the client sleeps until the next one.
        let store = self.store.clone();
        let registry = self.registry.clone();
        let streams = self.streams.clone();
        let ids = self.ids.clone();
        let count = self.count;
        let timeout = self.timeout;
        let blocking = self.blocking.clone();
        Box::pin(async move {
            let public_keys: Vec<Vec<u8>> = streams.iter().map(|s| s.public_key.clone()).collect();
            let deadline = if timeout.is_finite() && timeout > 0.0 {
                Some(tokio::time::Instant::now() + Duration::from_secs_f64(timeout))
            } else {
                None
            };
            let mut resolved: Option<Vec<Option<StreamEntryId>>> = None;
            let mut announced = false;
            loop {
                let registration = registry.register_stream(&public_keys);
                let own_tx = store
                    .begin(false, TxIsolation::Snapshot)
                    .await
                    .map_err(DbError::Kv)?;
                let ids_now = match &resolved {
                    Some(r) => r.clone(),
                    None => match resolve_read_ids(&*own_tx, &streams, &ids).await {
                        Ok(r) => r,
                        Err(e) => {
                            own_tx.discard();
                            return Err(e);
                        }
                    },
                };
                let read = read_streams(&*own_tx, &streams, &ids_now, count).await;
                own_tx.discard();
                let current = read?;
                tracing::debug!(
                    resolved = ?ids_now.iter().map(|o| o.map(|i| i.display())).collect::<Vec<_>>(),
                    counts = ?current.iter().map(|(_, e)| e.len()).collect::<Vec<_>>(),
                    "xread blocking read"
                );
                if current.iter().any(|(_, e)| !e.is_empty()) {
                    let result: DbResult = Box::new(current);
                    return Ok(result);
                }
                resolved = Some(ids_now);

                let remaining = match deadline {
                    Some(d) => {
                        let now = tokio::time::Instant::now();
                        if now >= d {
                            let result: DbResult = Box::new(current);
                            return Ok(result);
                        }
                        Some(d - now)
                    }
                    None => None,
                };
                if !announced {
                    blocking.entering_block();
                    announced = true;
                }
                registration.wait(remaining).await;
            }
        })
    }
}

// --- XDEL ---

struct XDelOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    /// `None` when an ID argument is invalid.
    ids: Option<Vec<StreamEntryId>>,
}

impl DbOp for XDelOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let ids = self.ids.clone();
        Box::pin(async move {
            let node_prefix = resolve_prefix(tx, &public_key, &node_prefix).await?;
            let mut meta = match read_sentinel(tx, &public_key).await {
                Ok(m) => m,
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    let result: DbResult = Box::new(0i64);
                    return Ok(result);
                }
                Err(e) => return Err(e),
            };
            // Every ID is checked before any is deleted.
            let Some(ids) = ids else {
                // `DbError::Redis` adds the "ERR " prefix back.
                return Err(DbError::Redis(
                    INVALID_STREAM_ID["ERR ".len()..].to_string(),
                ));
            };
            let mut deleted = 0i64;
            let mut deleted_first = false;
            for id in &ids {
                let key = entry_key(&node_prefix, meta.version, id);
                match tx.get(&key).await {
                    Ok(_) => {
                        tx.delete(&key)?;
                        deleted += 1;
                        deleted_first |= *id == meta.first_id;
                        meta.count = meta.count.saturating_sub(1);
                        if *id > meta.max_deleted_id {
                            meta.max_deleted_id = *id;
                        }
                    }
                    Err(KvError::KeyNotFound) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            // An emptied stream has no first entry, but keeps its last
            // generated ID so that new IDs stay above every ID it issued.
            if meta.count == 0 {
                meta.first_id = StreamEntryId::ZERO;
            } else if deleted_first {
                // The first entry is gone: the next live one takes its place.
                // The scan sees this transaction's deletes, so it skips the
                // entries just deleted.
                let next = scan_entries(
                    tx,
                    &node_prefix,
                    meta.version,
                    Some(&bump_seq(meta.first_id)),
                    None,
                    1,
                    false,
                )
                .await?;
                if let Some((id, _)) = next.first() {
                    meta.first_id = *id;
                }
            }
            write_sentinel(tx, &public_key, &meta, &node_prefix).await?;
            let result: DbResult = Box::new(deleted);
            Ok(result)
        })
    }
}

// --- XTRIM ---

struct XTrimOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    max_len: Option<u64>,
    min_id: Option<StreamEntryId>,
}

impl DbOp for XTrimOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let max_len = self.max_len;
        let min_id = self.min_id;
        Box::pin(async move {
            let node_prefix = resolve_prefix(tx, &public_key, &node_prefix).await?;
            let mut meta = match read_sentinel(tx, &public_key).await {
                Ok(m) => m,
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    let result: DbResult = Box::new(0i64);
                    return Ok(result);
                }
                Err(e) => return Err(e),
            };
            let before = meta.count;
            do_trim(tx, &public_key, &node_prefix, &mut meta, max_len, min_id).await?;
            write_sentinel(tx, &public_key, &meta, &node_prefix).await?;
            let result: DbResult = Box::new((before - meta.count) as i64);
            Ok(result)
        })
    }
}

/// Core trim logic shared by XADD's inline trim and XTRIM's DbOp.
/// Updates `meta` in-place and writes/deletes entries in the store.
async fn do_trim(
    tx: &dyn Tx,
    _public_key: &[u8],
    node_prefix: &[u8],
    meta: &mut StreamMeta,
    max_len: Option<u64>,
    min_id: Option<StreamEntryId>,
) -> Result<(), DbError> {
    if meta.count == 0 {
        return Ok(());
    }

    if let Some(limit) = max_len {
        if meta.count <= limit {
            return Ok(());
        }
        // Delete the oldest (count - limit) entries. The scan starts at
        // `first_id`, so it does not step over the tombstones earlier trims
        // left below it, and stops at the first entry kept.
        let to_remove = meta.count - limit;
        let prefix = entry_prefix(node_prefix, meta.version);
        let prefix_len = prefix.len();
        let start = range_start_bound(node_prefix, meta.version, Some(&meta.first_id));
        let end = range_end_bound(node_prefix, meta.version, None);
        let mut it = tx
            .new_range_iterator(
                start.as_ref().map(|v| v.as_slice()),
                end.as_ref().map(|v| v.as_slice()),
            )
            .await?;
        let mut keys_to_delete: Vec<Vec<u8>> = Vec::new();
        let mut first_kept: Option<StreamEntryId> = None;
        let mut seen = 0u64;
        while it.next().await {
            if let Some(item) = it.item() {
                if !item.key().starts_with(&prefix) {
                    break;
                }
                seen += 1;
                if seen <= to_remove {
                    keys_to_delete.push(item.key().to_vec());
                } else {
                    first_kept = entry_id_from_key(item.key(), prefix_len);
                    break;
                }
            }
        }
        let err = it.err().cloned();
        if let Some(e) = err {
            it.close().await?;
            return Err(DbError::Kv(e));
        }
        it.close().await?;
        for key in &keys_to_delete {
            tx.delete(key)?;
        }
        meta.count = meta.count.saturating_sub(to_remove);
        if let Some(id) = first_kept {
            meta.first_id = id;
        }
        // Emptied: no first entry, but the last generated ID is kept.
        if meta.count == 0 {
            meta.first_id = StreamEntryId::ZERO;
        }
    }

    if let Some(min) = min_id {
        if meta.count == 0 {
            return Ok(());
        }
        // Delete all entries with ID < min_id. They all lie in
        // [first_id, min_id), so the scan starts at `first_id` and skips the
        // tombstones earlier trims left below it; when min_id <= first_id
        // there is nothing to delete. The scan goes on to the first entry
        // kept, which becomes the stream's first entry.
        let mut keys_to_delete: Vec<Vec<u8>> = Vec::new();
        let mut first_kept: Option<StreamEntryId> = None;
        if min > meta.first_id {
            let prefix_len = entry_prefix(node_prefix, meta.version).len();
            let start = range_start_bound(node_prefix, meta.version, Some(&meta.first_id));
            let end = range_end_bound(node_prefix, meta.version, None);
            let min_key = entry_key(node_prefix, meta.version, &min);
            let mut it = tx
                .new_range_iterator(
                    start.as_ref().map(|v| v.as_slice()),
                    end.as_ref().map(|v| v.as_slice()),
                )
                .await?;
            while it.next().await {
                if let Some(item) = it.item() {
                    if item.key() >= min_key.as_slice() {
                        first_kept = entry_id_from_key(item.key(), prefix_len);
                        break;
                    }
                    keys_to_delete.push(item.key().to_vec());
                }
            }
            let err = it.err().cloned();
            if let Some(e) = err {
                it.close().await?;
                return Err(DbError::Kv(e));
            }
            it.close().await?;
        }
        let removed = keys_to_delete.len() as u64;
        for key in &keys_to_delete {
            tx.delete(key)?;
        }
        meta.count = meta.count.saturating_sub(removed);
        // Emptied: no first entry, but the last generated ID is kept.
        if meta.count == 0 {
            meta.first_id = StreamEntryId::ZERO;
        } else if let Some(id) = first_kept {
            meta.first_id = id;
        }
        // Unlike XDEL, a trim leaves `max_deleted_id` alone, as in Redis.
    }

    Ok(())
}

// --- XSETID ---

struct XSetIdOp {
    public_key: Vec<u8>,
    node_prefix: Vec<u8>,
    last_id: StreamEntryId,
}

impl DbOp for XSetIdOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        let node_prefix = self.node_prefix.clone();
        let last_id = self.last_id;
        Box::pin(async move {
            // As in Redis, XSETID needs an existing stream: it never creates
            // one.
            let mut meta = match read_sentinel(tx, &public_key).await {
                Ok(m) => m,
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    return Err(DbError::Redis("no such key".to_string()));
                }
                Err(e) => return Err(e),
            };
            let node_prefix = resolve_prefix_for_write(tx, &public_key, &node_prefix).await?;
            // Nor below the largest ID XDEL removed, or XADD could hand that
            // ID out again. Checked before the newest entry, as in Redis.
            if last_id < meta.max_deleted_id {
                return Err(DbError::Redis(
                    "The ID specified in XSETID is smaller than current max_deleted_entry_id"
                        .to_string(),
                ));
            }
            // The last ID may not go below the newest entry, or XADD could
            // then add entries out of order. It may go below the last ID
            // when trims, which leave `max_deleted_id` alone, removed the
            // newest entries.
            if meta.count > 0 {
                let newest =
                    scan_entries(tx, &node_prefix, meta.version, None, None, 1, true).await?;
                if let Some((top, _)) = newest.first() {
                    if last_id < *top {
                        return Err(DbError::Redis(
                            "The ID specified in XSETID is smaller than the target stream top item"
                                .to_string(),
                        ));
                    }
                }
            }
            meta.last_id = last_id;
            write_sentinel(tx, &public_key, &meta, &node_prefix).await?;
            let result: DbResult = Box::new(());
            Ok(result)
        })
    }
}

// --- XINFO STREAM ---

struct XInfoStreamOp {
    public_key: Vec<u8>,
}

impl DbOp for XInfoStreamOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let public_key = self.public_key.clone();
        Box::pin(async move {
            let meta = match read_sentinel(tx, &public_key).await {
                Ok(m) => m,
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    return Err(DbError::Redis("no such key".to_string()));
                }
                Err(e) => return Err(e),
            };
            let result: DbResult = Box::new(meta);
            Ok(result)
        })
    }
}

// ===========================================================================
// WireOp implementations
// ===========================================================================

struct IntWire;

impl WireOp for IntWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<i64>() {
                Ok(v) => RespValue::Integer(*v),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

struct OkWire;

impl WireOp for OkWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(_) => RespValue::SimpleString(Bytes::from_static(b"OK")),
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `XADD`: the generated entry ID, then wakes any blocked XREAD waiter
/// the DbOp claimed (only after the transaction has committed).
struct XAddWire;

impl WireOp for XAddWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) if res.is::<XAddNoStream>() => RespValue::BulkString(None),
            Ok(res) => match res.downcast::<XAddResult>() {
                Ok(xadd) => {
                    xadd.claim.wake();
                    RespValue::BulkString(Some(Bytes::from(xadd.id.clone())))
                }
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

struct XRangeWire;

impl WireOp for XRangeWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) if res.is::<XRangeNoCount>() => RespValue::Array(None),
            Ok(res) => {
                let Ok(entries) = res.downcast::<Vec<(StreamEntryId, Vec<(Vec<u8>, Vec<u8>)>)>>()
                else {
                    return internal_error();
                };
                let items: Vec<RespValue> = entries
                    .iter()
                    .map(|(id, fields)| entry_resp(id, fields))
                    .collect();
                RespValue::Array(Some(items))
            }
            Err(e) => err_resp(&e),
        }
    }
}

struct XReadWire;

impl WireOp for XReadWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => {
                let Ok(streams) =
                    res.downcast::<Vec<(Bytes, Vec<(StreamEntryId, Vec<(Vec<u8>, Vec<u8>)>)>)>>()
                else {
                    return internal_error();
                };
                // As in Redis, only the streams with new entries are listed,
                // and the reply is nil when none have any.
                let with_entries: Vec<_> = streams.iter().filter(|(_, e)| !e.is_empty()).collect();
                if with_entries.is_empty() {
                    return RespValue::Array(None);
                }
                // A map keyed by stream name on RESP3; on RESP2 an array of
                // `[name, entries]` arrays.
                RespValue::NestedMap(
                    with_entries
                        .into_iter()
                        .map(|(name, entries)| {
                            let entry_items: Vec<RespValue> = entries
                                .iter()
                                .map(|(id, fields)| entry_resp(id, fields))
                                .collect();
                            (
                                RespValue::BulkString(Some(name.clone())),
                                RespValue::Array(Some(entry_items)),
                            )
                        })
                        .collect(),
                )
            }
            Err(e) => err_resp(&e),
        }
    }
}

struct XInfoStreamWire;

impl WireOp for XInfoStreamWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => {
                let Ok(meta) = res.downcast::<StreamMeta>() else {
                    return internal_error();
                };
                let items = vec![
                    RespValue::BulkString(Some(Bytes::from_static(b"length"))),
                    RespValue::Integer(meta.count as i64),
                    RespValue::BulkString(Some(Bytes::from_static(b"radix-tree-keys"))),
                    RespValue::Integer(0),
                    RespValue::BulkString(Some(Bytes::from_static(b"radix-tree-nodes"))),
                    RespValue::Integer(0),
                    RespValue::BulkString(Some(Bytes::from_static(b"groups"))),
                    RespValue::Integer(0),
                    RespValue::BulkString(Some(Bytes::from_static(b"last-generated-id"))),
                    RespValue::BulkString(Some(Bytes::from(meta.last_id.display()))),
                    RespValue::BulkString(Some(Bytes::from_static(b"max-deleted-entry-id"))),
                    RespValue::BulkString(Some(Bytes::from(meta.max_deleted_id.display()))),
                    RespValue::BulkString(Some(Bytes::from_static(b"entries-added"))),
                    RespValue::Integer(meta.entries_added as i64),
                    RespValue::BulkString(Some(Bytes::from_static(b"recorded-first-entry-id"))),
                    RespValue::BulkString(Some(Bytes::from(meta.first_id.display()))),
                    RespValue::BulkString(Some(Bytes::from_static(b"first-entry-id"))),
                    RespValue::BulkString(Some(Bytes::from(meta.first_id.display()))),
                    RespValue::BulkString(Some(Bytes::from_static(b"last-accessed-entry-id"))),
                    RespValue::BulkString(Some(Bytes::from(meta.last_id.display()))),
                ];
                // Alternating name/value: a map on RESP3, the same flat array
                // on RESP2.
                RespValue::Map(
                    items
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|kv| (kv[0].clone(), kv[1].clone()))
                        .collect(),
                )
            }
            Err(e) => err_resp(&e),
        }
    }
}

// ===========================================================================
// Unit tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{test_session, test_store};
    use std::time::Duration;

    async fn exec(session: &Session, op: QueuedOp) -> RespValue {
        crate::testutil::resp2(exec_raw(session, op).await)
    }

    /// Like [`exec`], but leaves the RESP3 types in the reply.
    async fn exec_raw(session: &Session, op: QueuedOp) -> RespValue {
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

    /// Like [`exec`] but takes owned data so it can be spawned as a `'static`
    /// task (needed for blocking-read tests).
    async fn exec_owned(op: QueuedOp, store: Arc<dyn RedisStore>) -> RespValue {
        crate::testutil::resp2(exec_owned_raw(op, store).await)
    }

    async fn exec_owned_raw(op: QueuedOp, store: Arc<dyn RedisStore>) -> RespValue {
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

    fn expect_array(reply: &RespValue) -> Vec<RespValue> {
        match reply {
            RespValue::Array(Some(items)) => items.clone(),
            other => panic!("expected array, got {other:?}"),
        }
    }

    fn expect_error(reply: &RespValue) -> Bytes {
        match reply {
            RespValue::Error(e) => e.clone(),
            other => panic!("expected error, got {other:?}"),
        }
    }

    fn entry_id(reply: &RespValue) -> String {
        match reply {
            RespValue::BulkString(Some(b)) => String::from_utf8(b.to_vec()).unwrap(),
            RespValue::Array(Some(items)) if !items.is_empty() => match &items[0] {
                RespValue::BulkString(Some(b)) => String::from_utf8(b.to_vec()).unwrap(),
                other => panic!("expected bulk string for entry id, got {other:?}"),
            },
            other => panic!("expected bulk string or array, got {other:?}"),
        }
    }

    // --- XADD ---

    // --- namespaced layout (RFC 0001) ---

    fn id(s: &str) -> StreamEntryId {
        parse_stream_id_arg(s.as_bytes())
            .expect("valid")
            .expect("not $")
    }

    fn fv(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
    }

    fn add(s: &Session, at: &str, v: &str) -> QueuedOp {
        xadd(s, b"st", false, None, None, Some(id(at)), &fv(&["f", v]))
    }

    /// Runs the op on a legacy twin and on the namespaced one; replies must match.
    async fn both(
        legacy: &Session,
        ns: &Session,
        build: impl Fn(&Session) -> QueuedOp,
    ) -> RespValue {
        let a = crate::testutil::exec(legacy, build(legacy)).await;
        let b = crate::testutil::exec(ns, build(ns)).await;
        assert_eq!(
            a, b,
            "a namespaced stream must answer exactly like a legacy one"
        );
        a
    }

    #[tokio::test]
    async fn namespaced_streams_behave_like_legacy_ones() {
        let (legacy, ns) = (test_session(), test_session());
        for s in [&legacy, &ns] {
            for (at, v) in [("1-1", "a"), ("2-1", "b"), ("3-1", "c"), ("4-1", "d")] {
                crate::testutil::exec(s, add(s, at, v)).await;
            }
        }
        // New streams are born namespaced; the twin is put back into the layout earlier releases wrote.
        crate::testutil::legacy_key(&legacy, b"st").await;
        let ns_s = crate::testutil::namespace_of(&ns, b"st").await;

        // Reads.
        both(&legacy, &ns, |s| xlen(s, b"st")).await;
        both(&legacy, &ns, |s| xrange(s, b"st", None, None, 100)).await;
        both(&legacy, &ns, |s| {
            xrange(s, b"st", Some(id("2-1")), Some(id("3-1")), 100)
        })
        .await;
        both(&legacy, &ns, |s| xrevrange(s, b"st", None, None, 2)).await;
        both(&legacy, &ns, |s| xinfo_stream(s, b"st")).await;
        both(&legacy, &ns, |s| {
            xread(s, &fv(&["st"]), vec![Some(id("2-1"))], 10, None)
        })
        .await;

        // Writes.
        both(&legacy, &ns, |s| add(s, "5-1", "e")).await;
        both(&legacy, &ns, |s| xdel(s, b"st", Some(&[id("2-1")]))).await;
        both(&legacy, &ns, |s| xsetid(s, b"st", id("99-0"))).await;
        both(&legacy, &ns, |s| xtrim_maxlen(s, b"st", 3)).await;
        both(&legacy, &ns, |s| xtrim_minid(s, b"st", id("4-1"))).await;
        both(&legacy, &ns, |s| xlen(s, b"st")).await;
        both(&legacy, &ns, |s| xinfo_stream(s, b"st")).await;

        // Nothing under the name-derived prefix; sentinel still records the namespace.
        assert_eq!(
            crate::testutil::entries_under(&ns, &ns.private_key(b"st")).await,
            0
        );
        assert!(crate::testutil::entries_under(&ns, &ns_s).await > 0);
        let meta = crate::testutil::stored_type_byte(&ns, &ns.public_key(b"st"))
            .await
            .unwrap();
        assert_eq!(meta, TYPE_STREAM | crate::common::namespace::NAMESPACE_FLAG);
    }

    /// Every command that can create a stream gives it a namespace of its own.
    #[tokio::test]
    async fn every_command_that_creates_a_stream_gives_it_a_namespace() {
        let s = test_session();
        crate::testutil::exec(&s, add(&s, "1-1", "a")).await;
        crate::testutil::exec(
            &s,
            xadd(
                &s,
                b"by_xadd",
                false,
                None,
                None,
                Some(id("2-1")),
                &fv(&["f", "v"]),
            ),
        )
        .await;
        // NOMKSTREAM never creates one.
        crate::testutil::exec(
            &s,
            xadd(
                &s,
                b"never_created",
                true,
                None,
                None,
                Some(id("1-1")),
                &fv(&["f", "v"]),
            ),
        )
        .await;
        assert_eq!(
            crate::testutil::stored_type_byte(&s, &s.public_key(b"never_created")).await,
            None
        );

        let mut seen = std::collections::HashSet::new();
        for key in ["st", "by_xadd"] {
            let ns = crate::testutil::namespace_of(&s, key.as_bytes()).await;
            assert!(crate::testutil::entries_under(&s, &ns).await > 0, "{key}");
            assert_eq!(
                crate::testutil::entries_under(&s, &s.private_key(key.as_bytes())).await,
                0,
                "{key}: nothing under the name"
            );
            assert!(seen.insert(ns), "{key}: namespaces must be unique");
        }
    }

    #[tokio::test]
    async fn recreating_a_stream_does_not_resurrect_old_entries() {
        let (s, clock) = crate::testutil::test_session_with_clock();
        crate::testutil::exec(
            &s,
            xadd(
                &s,
                b"st",
                false,
                None,
                None,
                Some(id("1-1")),
                &fv(&["f", "old"]),
            ),
        )
        .await;
        crate::testutil::exec(&s, crate::keys::pexpire(&s, b"st", 5)).await;
        clock.advance(std::time::Duration::from_millis(10));
        crate::testutil::exec(
            &s,
            xadd(
                &s,
                b"st",
                false,
                None,
                None,
                Some(id("2-1")),
                &fv(&["f", "new"]),
            ),
        )
        .await;
        let RespValue::Array(Some(entries)) =
            crate::testutil::exec(&s, xrange(&s, b"st", None, None, 100)).await
        else {
            panic!("XRANGE must reply an array")
        };
        assert_eq!(
            entries.len(),
            1,
            "the expired stream's entry came back: {entries:?}"
        );
    }

    #[tokio::test]
    async fn a_namespaced_stream_keeps_its_ttl() {
        let s = test_session();
        crate::testutil::exec(&s, add(&s, "1-1", "a")).await;
        crate::testutil::exec(&s, crate::keys::expire(&s, b"st", 100)).await;
        crate::testutil::exec(&s, add(&s, "2-1", "b")).await;
        let ttl = crate::testutil::exec(&s, crate::keys::ttl(&s, b"st")).await;
        assert!(
            matches!(ttl, RespValue::Integer(n) if (90..=100).contains(&n)),
            "ttl was {ttl:?}"
        );
    }

    #[tokio::test]
    async fn xadd_auto_id() {
        let session = test_session();
        let r = exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                None,
                &[Bytes::from_static(b"f1"), Bytes::from_static(b"v1")],
            ),
        )
        .await;
        let id_str = expect_bulk(&r).expect("id");
        let id = StreamEntryId::from_str_bytes(&id_str).expect("parse");
        assert!(id.ms > 0);
        assert_eq!(id.seq, 0);
    }

    #[tokio::test]
    async fn xadd_explicit_id() {
        let session = test_session();
        let r = exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(100, 1)),
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        assert_eq!(expect_bulk(&r).unwrap().as_ref(), b"100-1");
    }

    #[tokio::test]
    async fn xadd_duplicate_id_errors() {
        let session = test_session();
        let id = Some(StreamEntryId::new(100, 0));
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(&session, xadd(&session, b"s", false, None, None, id, fv)).await;
        let r = exec(&session, xadd(&session, b"s", false, None, None, id, fv)).await;
        let err = expect_error(&r);
        assert_eq!(
            err.as_ref(),
            b"ERR The ID specified in XADD is equal or smaller than the target stream top item"
        );
    }

    #[tokio::test]
    async fn xadd_zero_id_errors() {
        let session = test_session();
        let r = exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(0, 0)),
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        let err = expect_error(&r);
        assert_eq!(
            err.as_ref(),
            b"ERR The ID specified in XADD must be greater than 0-0"
        );
    }

    #[tokio::test]
    async fn xadd_nomkstream_missing_key() {
        let session = test_session();
        let r = exec(
            &session,
            xadd(
                &session,
                b"s",
                true,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        // Nil, as in Redis (#246), and no stream is created.
        assert_eq!(r, RespValue::BulkString(None));
        assert_eq!(
            exec(&session, xlen(&session, b"s")).await,
            RespValue::Integer(0)
        );
        assert_eq!(
            exec(
                &session,
                crate::keys::exists(&session, &[Bytes::from_static(b"s")])
            )
            .await,
            RespValue::Integer(0)
        );
    }

    #[tokio::test]
    async fn xadd_nomkstream_existing_key() {
        let session = test_session();
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        let r = exec(
            &session,
            xadd(
                &session,
                b"s",
                true,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v2")],
            ),
        )
        .await;
        assert_eq!(expect_bulk(&r).unwrap().as_ref(), b"2-0");
    }

    // --- XLEN ---

    #[tokio::test]
    async fn xlen_missing_key() {
        let session = test_session();
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 0);
    }

    #[tokio::test]
    async fn xlen_after_adds() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 2);
    }

    // --- XRANGE ---

    #[tokio::test]
    async fn xrange_missing_key() {
        let session = test_session();
        let r = exec(&session, xrange(&session, b"s", None, None, 100)).await;
        assert_eq!(expect_array(&r).len(), 0);
    }

    #[tokio::test]
    async fn xrange_returns_all_entries() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(3, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(&session, xrange(&session, b"s", None, None, 100)).await;
        let items = expect_array(&r);
        assert_eq!(items.len(), 3);
        assert_eq!(entry_id(&items[0]), "1-0");
        assert_eq!(entry_id(&items[2]), "3-0");
    }

    #[tokio::test]
    async fn xrange_with_count() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(3, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(&session, xrange(&session, b"s", None, None, 2)).await;
        assert_eq!(expect_array(&r).len(), 2);
    }

    #[tokio::test]
    async fn xrange_filtered_range() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(3, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(
            &session,
            xrange(
                &session,
                b"s",
                Some(StreamEntryId::new(2, 0)),
                Some(StreamEntryId::new(2, 0)),
                100,
            ),
        )
        .await;
        let items = expect_array(&r);
        assert_eq!(items.len(), 1);
        assert_eq!(entry_id(&items[0]), "2-0");
    }

    // --- XREVRANGE ---

    #[tokio::test]
    async fn xrevrange_returns_reversed() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(3, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(
            &session,
            xrevrange(
                &session,
                b"s",
                Some(StreamEntryId::new(1, 0)),
                Some(StreamEntryId::new(3, 0)),
                100,
            ),
        )
        .await;
        let items = expect_array(&r);
        assert_eq!(items.len(), 3);
        assert_eq!(entry_id(&items[0]), "3-0");
        assert_eq!(entry_id(&items[2]), "1-0");
    }

    // --- XDEL ---

    #[tokio::test]
    async fn xdel_removes_entries() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(3, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(
            &session,
            xdel(&session, b"s", Some(&[StreamEntryId::new(2, 0)])),
        )
        .await;
        assert_eq!(expect_int(&r), 1);
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 2);
        let r = exec(&session, xrange(&session, b"s", None, None, 100)).await;
        let items = expect_array(&r);
        assert_eq!(items.len(), 2);
        assert_eq!(entry_id(&items[0]), "1-0");
        assert_eq!(entry_id(&items[1]), "3-0");
    }

    #[tokio::test]
    async fn xdel_missing_entry() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(
            &session,
            xdel(&session, b"s", Some(&[StreamEntryId::new(99, 0)])),
        )
        .await;
        assert_eq!(expect_int(&r), 0);
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 1);
    }

    #[tokio::test]
    async fn xdel_all_entries_removes_stream() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xdel(&session, b"s", Some(&[StreamEntryId::new(1, 0)])),
        )
        .await;
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 0);
    }

    // --- XTRIM ---

    #[tokio::test]
    async fn xtrim_maxlen_basic() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        for i in 1..=5u64 {
            exec(
                &session,
                xadd(
                    &session,
                    b"s",
                    false,
                    None,
                    None,
                    Some(StreamEntryId::new(i, 0)),
                    fv,
                ),
            )
            .await;
        }
        let r = exec(&session, xtrim_maxlen(&session, b"s", 3)).await;
        assert_eq!(expect_int(&r), 2);
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 3);
        let r = exec(&session, xrange(&session, b"s", None, None, 100)).await;
        let items = expect_array(&r);
        assert_eq!(items.len(), 3);
        assert_eq!(entry_id(&items[0]), "3-0");
        assert_eq!(entry_id(&items[2]), "5-0");
    }

    #[tokio::test]
    async fn xtrim_minid_basic() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(3, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(
            &session,
            xtrim_minid(&session, b"s", StreamEntryId::new(2, 0)),
        )
        .await;
        assert_eq!(expect_int(&r), 1);
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 2);
        let r = exec(&session, xrange(&session, b"s", None, None, 100)).await;
        let items = expect_array(&r);
        assert_eq!(items.len(), 2);
        assert_eq!(entry_id(&items[0]), "2-0");
        assert_eq!(entry_id(&items[1]), "3-0");
    }

    #[tokio::test]
    async fn xtrim_maxlen_in_xadd() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        // Fill to 5 entries.
        for i in 1..=5u64 {
            exec(
                &session,
                xadd(
                    &session,
                    b"s",
                    false,
                    None,
                    None,
                    Some(StreamEntryId::new(i, 0)),
                    fv,
                ),
            )
            .await;
        }
        // XADD with MAXLEN 3 should trim old entries.
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                Some(3),
                None,
                Some(StreamEntryId::new(6, 0)),
                fv,
            ),
        )
        .await;
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 3);
        let r = exec(&session, xrange(&session, b"s", None, None, 100)).await;
        let items = expect_array(&r);
        assert_eq!(entry_id(&items[0]), "4-0");
        assert_eq!(entry_id(&items[2]), "6-0");
    }

    // --- XSETID ---

    #[tokio::test]
    async fn xsetid_on_a_missing_key_errors() {
        let session = test_session();
        let r = exec(&session, xsetid(&session, b"s", StreamEntryId::new(100, 5))).await;
        assert_eq!(expect_error(&r).as_ref(), b"ERR no such key");
        assert_eq!(
            crate::testutil::stored_type_byte(&session, &session.public_key(b"s")).await,
            None,
            "XSETID must not create a stream"
        );
    }

    #[tokio::test]
    async fn xsetid_on_an_empty_stream_sets_the_base_for_xadd() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        let one = Some(StreamEntryId::new(1, 0));
        exec(&session, xadd(&session, b"s", false, None, None, one, fv)).await;
        exec(
            &session,
            xdel(&session, b"s", Some(&[StreamEntryId::new(1, 0)])),
        )
        .await;
        let r = exec(&session, xsetid(&session, b"s", StreamEntryId::new(100, 5))).await;
        assert_eq!(r, RespValue::SimpleString(Bytes::from_static(b"OK")));
        assert_eq!(expect_int(&exec(&session, xlen(&session, b"s")).await), 0);
        // XADD after XSETID should use the set ID as the base.
        let r = exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                None,
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        let id_str = expect_bulk(&r).unwrap();
        let id = StreamEntryId::from_str_bytes(&id_str).unwrap();
        assert!(id.ms >= 100);
    }

    #[tokio::test]
    async fn xsetid_updates_existing() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(&session, xsetid(&session, b"s", StreamEntryId::new(500, 0))).await;
        // Auto-ID should now be after 500-0.
        let r = exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                None,
                &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
            ),
        )
        .await;
        let id_str = expect_bulk(&r).unwrap();
        let id = StreamEntryId::from_str_bytes(&id_str).unwrap();
        assert!(id.ms >= 500);
    }

    // --- XINFO STREAM ---

    #[tokio::test]
    async fn xinfo_stream_missing_key() {
        let session = test_session();
        let r = exec(&session, xinfo_stream(&session, b"s")).await;
        expect_error(&r); // should error
    }

    #[tokio::test]
    async fn xinfo_stream_with_entries() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(10, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(20, 1)),
                fv,
            ),
        )
        .await;
        let r = exec(&session, xinfo_stream(&session, b"s")).await;
        let items = expect_array(&r);
        // Verify some key-value pairs.
        // length
        assert_eq!(
            items[0],
            RespValue::BulkString(Some(Bytes::from_static(b"length")))
        );
        assert_eq!(items[1], RespValue::Integer(2));
        // last-generated-id
        assert_eq!(
            items[8],
            RespValue::BulkString(Some(Bytes::from_static(b"last-generated-id")))
        );
        assert_eq!(
            items[9],
            RespValue::BulkString(Some(Bytes::from_static(b"20-1")))
        );
    }

    // --- Entry value encoding round-trip ---

    #[test]
    fn encode_decode_roundtrip() {
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (b"name".to_vec(), b"Alice".to_vec()),
            (b"age".to_vec(), b"30".to_vec()),
            (b"empty".to_vec(), b"".to_vec()),
        ];
        let encoded = encode_entry_value(&pairs);
        let decoded = decode_entry_value(&encoded).expect("decode");
        assert_eq!(pairs, decoded);
    }

    #[test]
    fn encode_empty() {
        let encoded = encode_entry_value(&[]);
        let decoded = decode_entry_value(&encoded).expect("decode");
        assert!(decoded.is_empty());
    }

    // --- StreamMeta round-trip ---

    #[test]
    fn meta_encode_decode_roundtrip() {
        let meta = StreamMeta {
            version: 42,
            count: 100,
            last_id: StreamEntryId::new(1692590000, 5),
            first_id: StreamEntryId::new(1692590000, 0),
            max_deleted_id: StreamEntryId::new(1692589999, 99),
            entries_added: 200,
        };
        let encoded = meta.encode();
        assert_eq!(encoded.len(), SENTINEL_SIZE);
        let decoded = StreamMeta::decode(&encoded).expect("decode");
        assert_eq!(meta.version, decoded.version);
        assert_eq!(meta.count, decoded.count);
        assert_eq!(meta.last_id, decoded.last_id);
        assert_eq!(meta.first_id, decoded.first_id);
        assert_eq!(meta.max_deleted_id, decoded.max_deleted_id);
        assert_eq!(meta.entries_added, decoded.entries_added);
    }

    // --- WRONGTYPE ---

    #[tokio::test]
    async fn wrong_type_xlen() {
        let session = test_session();
        exec(
            &session,
            crate::strings::set(&session, b"key", b"val", None),
        )
        .await;
        let r = exec(&session, xlen(&session, b"key")).await;
        assert_eq!(
            expect_error(&r),
            Bytes::from_static(
                b"WRONGTYPE Operation against a key holding the wrong kind of value"
            )
        );
    }

    #[tokio::test]
    async fn wrong_type_xrange() {
        let session = test_session();
        exec(
            &session,
            crate::strings::set(&session, b"key", b"val", None),
        )
        .await;
        let r = exec(&session, xrange(&session, b"key", None, None, 10)).await;
        assert_eq!(
            expect_error(&r),
            Bytes::from_static(
                b"WRONGTYPE Operation against a key holding the wrong kind of value"
            )
        );
    }

    // --- XREAD ---

    #[tokio::test]
    async fn xread_missing_stream() {
        let session = test_session();
        let r = exec(
            &session,
            xread(
                &session,
                &[Bytes::from_static(b"s")],
                vec![Some(StreamEntryId::new(0, 0))],
                10,
                None,
            ),
        )
        .await;
        assert_eq!(r, RespValue::Array(None));
    }

    #[tokio::test]
    async fn xread_after_specific_id() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(2, 0)),
                fv,
            ),
        )
        .await;
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(3, 0)),
                fv,
            ),
        )
        .await;
        let r = exec(
            &session,
            xread(
                &session,
                &[Bytes::from_static(b"s")],
                vec![Some(StreamEntryId::new(1, 0))],
                10,
                None,
            ),
        )
        .await;
        // Should return entries AFTER 1-0, i.e. 2-0 and 3-0.
        match &r {
            RespValue::Array(Some(streams)) => {
                assert_eq!(streams.len(), 1);
                match &streams[0] {
                    RespValue::Array(Some(items)) => {
                        assert_eq!(items.len(), 2);
                    }
                    other => panic!("expected inner array, got {other:?}"),
                }
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn xread_dollar_id() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(1, 0)),
                fv,
            ),
        )
        .await;
        // $ means "after last entry" → should return nil.
        let r = exec(
            &session,
            xread(
                &session,
                &[Bytes::from_static(b"s")],
                vec![None], // None = $
                10,
                None,
            ),
        )
        .await;
        assert_eq!(r, RespValue::Array(None));
    }

    // --- Blocking XREAD ---

    /// Runs a `BLOCK` XREAD on one connection and an `XADD` on another, both
    /// over the same store+registry, verifying the write claims and serves the
    /// blocked reader through the real async path.
    async fn serve_blocked_xread_with_xadd(block_ms: Option<i64>) {
        let store = test_store();
        let registry = Arc::new(WatchRegistry::new());
        let waiter = Session::new(store.clone(), registry.clone());
        let writer = Session::new(store, registry);

        let op = xread(
            &waiter,
            &[Bytes::from_static(b"bk")],
            vec![None], // $ = "from the last entry onwards"
            10,
            block_ms,
        );
        let store_clone = waiter.store();
        let handle = tokio::spawn(exec_owned(op, store_clone));

        // Give the reader time to park on the key before writing.
        tokio::time::sleep(Duration::from_millis(30)).await;

        // XADD on the same key claims the blocked reader inside its DbOp and
        // wakes it once the write commits.
        let add = xadd(
            &writer,
            b"bk",
            false,
            None,
            None,
            Some(StreamEntryId::new(1, 0)),
            &[Bytes::from_static(b"f"), Bytes::from_static(b"v")],
        );
        let store2 = writer.store();
        let tx = store2.begin(true, TxIsolation::Snapshot).await.expect("tx");
        let outcome = add.db_op.run(&*tx).await.expect("XADD ok");
        tx.commit().await.expect("commit");
        add.wire_op.reply(Ok(outcome));

        let reply = handle.await.expect("task completed");
        match &reply {
            RespValue::Array(Some(streams)) => {
                assert_eq!(streams.len(), 1);
                match &streams[0] {
                    RespValue::Array(Some(items)) => {
                        assert_eq!(items.len(), 2);
                        assert_eq!(
                            items[0],
                            RespValue::BulkString(Some(Bytes::from_static(b"bk")))
                        );
                        // One entry, id 1-0.
                        match &items[1] {
                            RespValue::Array(Some(entries)) => {
                                assert_eq!(entries.len(), 1);
                                assert_eq!(entry_id(&entries[0]), "1-0");
                            }
                            other => panic!("expected entries array, got {other:?}"),
                        }
                    }
                    other => panic!("expected inner array, got {other:?}"),
                }
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn xread_block_served_by_xadd() {
        serve_blocked_xread_with_xadd(Some(2000)).await;
    }

    #[tokio::test]
    async fn xread_block_zero_served_by_xadd() {
        // BLOCK 0 = wait indefinitely; still served by a subsequent XADD.
        serve_blocked_xread_with_xadd(Some(0)).await;
    }

    #[tokio::test]
    async fn xread_block_timeout_returns_nil() {
        let session = test_session();
        let r = exec(
            &session,
            xread(
                &session,
                &[Bytes::from_static(b"nothing")],
                vec![None],
                10,
                Some(50), // 50 ms, then give up
            ),
        )
        .await;
        assert_eq!(r, RespValue::Array(None));
    }

    #[tokio::test]
    async fn xread_block_returns_existing_immediately() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        exec(
            &session,
            xadd(
                &session,
                b"s",
                false,
                None,
                None,
                Some(StreamEntryId::new(5, 0)),
                fv,
            ),
        )
        .await;
        // Data already exists after 0-0, so BLOCK must not wait.
        let r = exec(
            &session,
            xread(
                &session,
                &[Bytes::from_static(b"s")],
                vec![Some(StreamEntryId::new(0, 0))],
                10,
                Some(2000),
            ),
        )
        .await;
        match &r {
            RespValue::Array(Some(streams)) => {
                assert_eq!(streams.len(), 1);
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn xread_block_in_multi_degrades_to_immediate() {
        let mut session = test_session();
        session.enter_multi();
        // should_block() is false, so BLOCK must not block; with no data it
        // returns nil immediately.
        let r = exec(
            &session,
            xread(
                &session,
                &[Bytes::from_static(b"nothing")],
                vec![None],
                10,
                Some(2000),
            ),
        )
        .await;
        session.exit_multi(true).unwrap();
        assert_eq!(r, RespValue::Array(None));
    }

    // --- Multiple entries with sequence numbers ---

    #[tokio::test]
    async fn xadd_multiple_same_ms() {
        let session = test_session();
        let fv = &[Bytes::from_static(b"f"), Bytes::from_static(b"v")];
        let id1 = Some(StreamEntryId::new(100, 0));
        let id2 = Some(StreamEntryId::new(100, 1));
        let id3 = Some(StreamEntryId::new(100, 5));
        exec(&session, xadd(&session, b"s", false, None, None, id1, fv)).await;
        exec(&session, xadd(&session, b"s", false, None, None, id2, fv)).await;
        exec(&session, xadd(&session, b"s", false, None, None, id3, fv)).await;
        let r = exec(&session, xrange(&session, b"s", None, None, 100)).await;
        let items = expect_array(&r);
        assert_eq!(items.len(), 3);
        assert_eq!(entry_id(&items[0]), "100-0");
        assert_eq!(entry_id(&items[1]), "100-1");
        assert_eq!(entry_id(&items[2]), "100-5");
    }
}
