//! Redis sorted-set commands: `ZADD`, `ZREM`, `ZSCORE`, all `ZRANGE`/
//! `ZRANK`/`ZCOUNT`/`ZPOP`/`Z*STORE`/`ZINTER`/`ZUNION`/`ZDIFF` variants, and
//! `ZSCAN`, and the blocking `BZPOPMIN`/`BZPOPMAX`.
//!
//! Port of the Go `redis/zset` package. A sorted set is an ordered family of
//! index entries under private keys, fronted by a small sentinel entry under
//! the public key, matching Go's on-disk layout exactly (see
//! `redis/zset/zset.go` for the canonical description):
//!
//! * The **sentinel** (public key, metadata `ValueType::SortedSet`) holds the
//!   set cardinality as a 4-byte big-endian uint32. See
//!   [`read_sentinel`]/[`write_sentinel`].
//! * The **score index** lives under the private keys
//!   `-<db>:<key>:score:<8B encScore>:<member>` with an empty value, where
//!   `encScore` is the 8-byte order-preserving encoding of [`encode_score`],
//!   so an ascending key scan visits members in ascending (score, member)
//!   order — see [`NodeRef::score_key`] and [`NodeRef::score_prefix`].
//! * The **member index** lives under `-<db>:<key>:member:<member>` with an
//!   8-byte big-endian float bits value, used for O(1) score lookups by
//!   member — see [`NodeRef::member_key`].
//!
//! As with the Go list/set/strings ports, the sentinel is verified to carry
//! `ValueType::SortedSet` metadata before any member is touched, so a command
//! aimed at a key holding another value type replies `WRONGTYPE`.
//!
//! Blocking pops (`BZPOPMIN`/`BZPOPMAX`) are regular [`QueuedOp`]s.  When
//! `should_block()` is `true` (outside `MULTI` and scripts) the op registers a
//! waiter on the [`WatchRegistry`], then tries a pop in a writable transaction
//! of its own and, if all keys are empty, blocks.  Inside `MULTI` or a Lua
//! script, `should_block()` is `false` so the op degrades to a non-blocking
//! pop using the dispatcher's batch transaction — matching Redis semantics.
//! Writers that add to a sorted set (`ZADD`) claim and serve the
//! longest-waiting blocked client inside their DbOp, exactly like Go, via the
//! [`WatchRegistry`]. Once the write commits they also tell every waiter still
//! registered on the key to try its pop again (see `BzpopOp::run_blocking`).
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

use std::collections::HashMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use kv::kv::{BoxFuture, Entry, Error as KvError, Tx, TxIsolation};

use crate::common::namespace::{
    self, base_type, new_namespace, resolve_prefix, resolve_prefix_for_write, ElementPrefix,
};
use crate::common::op::{err_resp, DbError, DbOp, DbResult, QueuedOp, WireOp};
use crate::common::session::Session;
use crate::common::{
    BlockResult, BlockingSignal, Claim, PopResult, PopWait, RedisStore, ValueType, WatchRegistry,
};
use crate::pattern::{GlobPattern, PatternMatcher};
use crate::resp::{format_f64, RespValue};
use smallvec::{smallvec, SmallVec};

/// Metadata type byte stamped on every zset sentinel, matching
/// `ValueType::SortedSet`.
const TYPE_SORTED_SET: u8 = ValueType::SortedSet as u8;

/// Anything the wire side of a crashed `DbOp` is allowed to claim if the
/// result shape is unexpected (a "can't happen" guard).
fn internal_error() -> RespValue {
    RespValue::Error(Bytes::from_static(b"ERR internal error"))
}

// --- Score encoding ---

/// `encodeScore`: the 8-byte big-endian encoding that preserves float order
/// under a bytewise ascending scan. Negative floats (sign bit set) are fully
/// inverted; positive floats only have their sign bit flipped.
fn encode_score(score: f64) -> Vec<u8> {
    let mut bits = score.to_bits();
    if bits >> 63 == 1 {
        bits ^= u64::MAX;
    } else {
        bits ^= 0x8000_0000_0000_0000;
    }
    bits.to_be_bytes().to_vec()
}

/// The inverse of [`encode_score`].
fn decode_score(bytes: &[u8]) -> f64 {
    let mut bits = u64::from_be_bytes(bytes.try_into().expect("8-byte encoded score"));
    if bits >> 63 == 1 {
        bits ^= 0x8000_0000_0000_0000;
    } else {
        bits ^= u64::MAX;
    }
    f64::from_bits(bits)
}

/// `scoreBytes`: the raw 8-byte big-endian float bits, stored as the value of
/// the member index entries.
fn score_bytes(score: f64) -> Vec<u8> {
    score.to_bits().to_be_bytes().to_vec()
}

// --- Storage layout ---

/// Identifies a sorted set on disk: the public sentinel key plus the private
/// prefix under which the score/member index entries live.
#[derive(Clone)]
struct NodeRef {
    public_key: Vec<u8>,
    node_prefix: ElementPrefix,
}

impl NodeRef {
    /// A handle whose prefix is the one derived from the key's name. Use
    /// [`NodeRef::resolved`] before touching the index entries of an existing
    /// sorted set: its sentinel may record a different prefix.
    fn new(session: &Session, key: &[u8]) -> Self {
        Self {
            public_key: session.public_key(key),
            node_prefix: ElementPrefix::legacy(session.private_key(key)),
        }
    }

    /// The same sorted set with the prefix its sentinel records (or the
    /// name-derived one when it records none). Idempotent.
    async fn resolved(&self, tx: &dyn Tx) -> Result<NodeRef, DbError> {
        if self.node_prefix.is_explicit() {
            return Ok(self.clone());
        }
        Ok(NodeRef {
            public_key: self.public_key.clone(),
            node_prefix: resolve_prefix(tx, &self.public_key, &self.node_prefix).await?,
        })
    }

    /// Like [`NodeRef::resolved`] for a command that may create the sorted
    /// set: a key with no live sentinel gets a new namespace, which the
    /// command must record by writing the sentinel with it.
    async fn resolved_for_write(&self, tx: &dyn Tx) -> Result<NodeRef, DbError> {
        if self.node_prefix.is_explicit() {
            return Ok(self.clone());
        }
        Ok(NodeRef {
            public_key: self.public_key.clone(),
            node_prefix: resolve_prefix_for_write(tx, &self.public_key, &self.node_prefix).await?,
        })
    }

    /// `-<db>:<key>:score:<8B encScore>:<member>` (mirroring Go's
    /// `scoreCompound` private-keyed).
    fn score_key(&self, score: f64, member: &[u8]) -> Vec<u8> {
        let mut key = Vec::with_capacity(self.node_prefix.len() + 8 + 1 + 8 + member.len());
        key.extend_from_slice(&self.node_prefix);
        key.extend_from_slice(b":score:");
        key.extend_from_slice(&encode_score(score));
        key.push(b':');
        key.extend_from_slice(member);
        key
    }

    /// `-<db>:<key>:member:<member>` (mirroring Go's `memberCompound`
    /// private-keyed).
    fn member_key(&self, member: &[u8]) -> Vec<u8> {
        let mut key = Vec::with_capacity(self.node_prefix.len() + 9 + member.len());
        key.extend_from_slice(&self.node_prefix);
        key.extend_from_slice(b":member:");
        key.extend_from_slice(member);
        key
    }

    /// Prefix enumerating the score index in ascending score order.
    fn score_prefix(&self) -> Vec<u8> {
        let mut prefix = Vec::with_capacity(self.node_prefix.len() + 7);
        prefix.extend_from_slice(&self.node_prefix);
        prefix.extend_from_slice(b":score:");
        prefix
    }

    /// Prefix enumerating the member index.
    fn member_prefix(&self) -> Vec<u8> {
        let mut prefix = Vec::with_capacity(self.node_prefix.len() + 9);
        prefix.extend_from_slice(&self.node_prefix);
        prefix.extend_from_slice(b":member:");
        prefix
    }
}

/// A member and its score.
struct MemberScore {
    member: Vec<u8>,
    score: f64,
}

/// Reads the sentinel, verifying the entry is a sorted set. A missing key
/// maps to [`KvError::KeyNotFound`]; a key holding any other type is
/// [`DbError::WrongType`]; a value too short to hold a count is treated as a
/// missing key.
async fn read_sentinel(tx: &dyn Tx, public_key: &[u8]) -> Result<u32, DbError> {
    let item = tx.get(public_key).await?;
    if base_type(item.metadata()) != TYPE_SORTED_SET {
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

/// Like [`read_sentinel`], but a missing key yields `None` instead of an
/// error.
async fn zset_count(tx: &dyn Tx, public_key: &[u8]) -> Result<Option<u32>, DbError> {
    match read_sentinel(tx, public_key).await {
        Ok(count) => Ok(Some(count)),
        Err(DbError::Kv(KvError::KeyNotFound)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Writes the zset sentinel entry with sorted-set metadata. `prefix` is the
/// prefix the index entries are stored under; the sentinel records it when it
/// is a namespace and keeps the key's TTL.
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
        TYPE_SORTED_SET,
        prefix,
    )
    .await
}

/// Loads every member in score order (ascending, with member bytes as the
/// tie-break). An absent key yields an empty list; a key holding another
/// value type is an error.
async fn load_all_members(tx: &dyn Tx, node: &NodeRef) -> Result<Vec<MemberScore>, DbError> {
    let node = &node.resolved(tx).await?;
    if zset_count(tx, &node.public_key).await?.is_none() {
        return Ok(Vec::new());
    }
    let prefix = node.score_prefix();
    let mut it = tx.new_prefix_iterator(&prefix).await?;
    let mut result = Vec::new();
    while it.next().await {
        if let Some(item) = it.item() {
            let key = item.key();
            let enc = &key[prefix.len()..prefix.len() + 8];
            let member = key[prefix.len() + 8 + 1..].to_vec();
            result.push(MemberScore {
                member,
                score: decode_score(enc),
            });
        }
    }
    let err = it.err().cloned();
    if let Some(e) = err {
        it.close().await?;
        return Err(DbError::Kv(e));
    }
    it.close().await?;
    Ok(result)
}

/// What [`read_score_range`] does with the entry it was just shown.
enum Visit {
    /// Leave it out and keep reading.
    Skip,
    /// Keep it and keep reading.
    Take,
    /// Keep it and stop reading.
    TakeLast,
    /// Leave it out and stop reading.
    Stop,
}

/// Reads the score index in ascending (`forward`) or descending score order,
/// showing each entry to `visit`, and returns the entries it took, in the
/// order they were read. Unlike [`load_all_members`] it neither resolves the
/// node nor reads the sentinel: callers do both first.
///
/// `scores`, when given, bounds the read to the entries whose score lies in
/// `[low, high]` (inclusive, compared as floats), so the iterator is opened
/// at the encoded bound and not at the start of the set. Both bounds must be
/// numbers (not NaN). `visit` still sees every entry the iterator yields,
/// and decides itself which are in range.
async fn read_score_range(
    tx: &dyn Tx,
    node: &NodeRef,
    scores: Option<(f64, f64)>,
    forward: bool,
    mut visit: impl FnMut(&MemberScore) -> Visit,
) -> Result<Vec<MemberScore>, DbError> {
    let prefix = node.score_prefix();
    // `-0.0` and `0.0` compare equal but encode apart (`-0.0` first), so the
    // low seek starts at `-0.0` and the high one ends after `0.0`.
    let (low, high) = match scores {
        Some((low, high)) => {
            debug_assert!(!low.is_nan() && !high.is_nan());
            let low = if low == 0.0 { -0.0 } else { low };
            let high = if high == 0.0 { 0.0 } else { high };
            let mut low_key = prefix.clone();
            low_key.extend_from_slice(&encode_score(low));
            // Every key whose encoded score is at most `high` sorts before
            // the next 8-byte encoding.
            let high_enc =
                u64::from_be_bytes(encode_score(high).try_into().expect("8-byte encoded score"));
            let high_key = high_enc.checked_add(1).map(|next| {
                let mut key = prefix.clone();
                key.extend_from_slice(&next.to_be_bytes());
                key
            });
            (Some(low_key), high_key)
        }
        None => (None, None),
    };
    let start = low.unwrap_or_else(|| prefix.clone());
    // The score prefix ends in ':'; every key under it sorts before ';'.
    let end = high.unwrap_or_else(|| {
        let mut end = prefix.clone();
        *end.last_mut().expect("non-empty prefix") += 1;
        end
    });
    // Bounds with `low > high` select nothing, and some backends refuse an
    // empty key range outright.
    if start >= end {
        return Ok(Vec::new());
    }
    let mut it = if forward {
        tx.new_range_iterator(Bound::Included(&start), Bound::Excluded(&end))
            .await?
    } else {
        tx.new_range_iterator_rev(Bound::Included(&start), Bound::Excluded(&end))
            .await?
    };
    let mut result = Vec::new();
    while it.next().await {
        let Some(item) = it.item() else { continue };
        let key = item.key();
        let entry = MemberScore {
            member: key[prefix.len() + 8 + 1..].to_vec(),
            score: decode_score(&key[prefix.len()..prefix.len() + 8]),
        };
        match visit(&entry) {
            Visit::Skip => {}
            Visit::Take => result.push(entry),
            Visit::TakeLast => {
                result.push(entry);
                break;
            }
            Visit::Stop => break,
        }
    }
    let err = it.err().cloned();
    it.close().await?;
    if let Some(e) = err {
        return Err(DbError::Kv(e));
    }
    Ok(result)
}

/// The entries at ascending ranks `lo..=hi` of a sorted set holding `card`
/// members, in ascending order. Reads from whichever end of the score index
/// is nearer the range, and only as far as its far edge.
async fn read_rank_range(
    tx: &dyn Tx,
    node: &NodeRef,
    card: usize,
    lo: usize,
    hi: usize,
) -> Result<Vec<MemberScore>, DbError> {
    debug_assert!(lo <= hi && hi < card);
    let from_end = card - 1 - hi;
    let forward = lo <= from_end;
    let mut skip = if forward { lo } else { from_end };
    let mut want = hi - lo + 1;
    let mut entries = read_score_range(tx, node, None, forward, |_| {
        if skip > 0 {
            skip -= 1;
            return Visit::Skip;
        }
        want -= 1;
        if want == 0 {
            Visit::TakeLast
        } else {
            Visit::Take
        }
    })
    .await?;
    if !forward {
        entries.reverse();
    }
    Ok(entries)
}

/// Whether `score` lies within the parsed `ZRANGEBYSCORE`-style bounds.
fn score_in_range(score: f64, min: (f64, bool), max: (f64, bool)) -> bool {
    let (min_val, min_excl) = min;
    let (max_val, max_excl) = max;
    !((min_excl && score <= min_val)
        || (!min_excl && score < min_val)
        || (max_excl && score >= max_val)
        || (!max_excl && score > max_val))
}

/// Reads the entries whose score lies within the parsed bounds, ascending or
/// (`forward == false`) descending. Of those, the first `offset` are skipped
/// and at most `limit` returned (`None`: all of them). The iterator is
/// opened at the near bound and stops at the far one, or once `limit`
/// entries are taken.
async fn read_score_bounds(
    tx: &dyn Tx,
    node: &NodeRef,
    min: (f64, bool),
    max: (f64, bool),
    forward: bool,
    offset: usize,
    limit: Option<usize>,
) -> Result<Vec<MemberScore>, DbError> {
    if limit == Some(0) {
        return Ok(Vec::new());
    }
    // `parse_float_bound` rejects a NaN bound, but one would compare false
    // with every score and so could not bound the read: read everything and
    // let `score_in_range` decide.
    let seekable = !min.0.is_nan() && !max.0.is_nan();
    let scores = seekable.then_some((min.0, max.0));
    let mut skip = offset;
    let mut want = limit;
    read_score_range(tx, node, scores, forward, |e| {
        if !score_in_range(e.score, min, max) {
            // Scores only grow (shrink, descending) along the read, so once
            // past the far bound nothing further can be in range.
            let past_far_bound = if forward {
                e.score > max.0 || (max.1 && e.score >= max.0)
            } else {
                e.score < min.0 || (min.1 && e.score <= min.0)
            };
            return if seekable && past_far_bound {
                Visit::Stop
            } else {
                Visit::Skip
            };
        }
        if skip > 0 {
            skip -= 1;
            return Visit::Skip;
        }
        match &mut want {
            None => Visit::Take,
            Some(n) => {
                *n -= 1;
                if *n == 0 {
                    Visit::TakeLast
                } else {
                    Visit::Take
                }
            }
        }
    })
    .await
}

/// Deletes the index entries of `entries` from the sorted set, then updates
/// the sentinel from `card` (the cardinality before) or deletes it when no
/// member is left. Returns how many were removed.
async fn remove_entries(
    tx: &dyn Tx,
    node: &NodeRef,
    card: u32,
    entries: &[MemberScore],
) -> Result<i64, DbError> {
    for e in entries {
        tx.delete(&node.member_key(&e.member))?;
        tx.delete(&node.score_key(e.score, &e.member))?;
    }
    let new_count = card.saturating_sub(entries.len() as u32);
    if new_count == 0 {
        tx.delete(&node.public_key)?;
    } else {
        write_sentinel(tx, &node.public_key, new_count, &node.node_prefix).await?;
    }
    Ok(entries.len() as i64)
}

/// Deletes every score and member index key plus the sentinel (mirroring Go's
/// `clearInternalKeys`).
async fn clear_internal_keys(tx: &dyn Tx, node: &NodeRef) -> Result<(), DbError> {
    let node = &node.resolved(tx).await?;
    let mut score_keys = Vec::new();
    {
        let mut it = tx.new_prefix_iterator(&node.score_prefix()).await?;
        while it.next().await {
            if let Some(item) = it.item() {
                score_keys.push(item.key().to_vec());
            }
        }
        let err = it.err().cloned();
        if let Some(e) = err {
            it.close().await?;
            return Err(DbError::Kv(e));
        }
        it.close().await?;
    }
    let mut member_keys = Vec::new();
    {
        let mut it = tx.new_prefix_iterator(&node.member_prefix()).await?;
        while it.next().await {
            if let Some(item) = it.item() {
                member_keys.push(item.key().to_vec());
            }
        }
        let err = it.err().cloned();
        if let Some(e) = err {
            it.close().await?;
            return Err(DbError::Kv(e));
        }
        it.close().await?;
    }
    for key in score_keys {
        tx.delete(&key)?;
    }
    for key in member_keys {
        tx.delete(&key)?;
    }
    tx.delete(&node.public_key)?;
    Ok(())
}

/// Removes and returns the single element with the lowest score, or `None` if
/// empty. The shared primitive used by `ZPOPMIN`, the `BZPOPMIN` claim side
/// and the `ZADD` wake-up path. Mirrors Go's `popOneMin`.
async fn pop_one_min(tx: &dyn Tx, node: &NodeRef) -> Result<Option<MemberScore>, DbError> {
    pop_one(tx, node, true).await
}

/// Removes and returns the single element at the low (`min`) or high end of
/// the score index, reading only that entry.
async fn pop_one(tx: &dyn Tx, node: &NodeRef, min: bool) -> Result<Option<MemberScore>, DbError> {
    let node = &node.resolved(tx).await?;
    let Some(card) = zset_count(tx, &node.public_key).await? else {
        return Ok(None);
    };
    let mut entries = read_score_range(tx, node, None, min, |_| Visit::TakeLast).await?;
    let Some(e) = entries.pop() else {
        return Ok(None);
    };
    remove_entries(tx, node, card, std::slice::from_ref(&e)).await?;
    Ok(Some(e))
}

/// Removes and returns the single element with the highest score, or `None`
/// if empty. Mirrors Go's `popOneMax`.
async fn pop_one_max(tx: &dyn Tx, node: &NodeRef) -> Result<Option<MemberScore>, DbError> {
    pop_one(tx, node, false).await
}

// --- Parsing helpers ---

/// Normalizes start/stop (supporting negative indices) to `[lo, hi]`. Returns
/// `None` when the range is empty. Mirrors Go's `rangeIndexes`.
fn range_indexes(n: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    let mut start = start;
    let mut stop = stop;
    if start < 0 {
        start += n as i64;
    }
    if stop < 0 {
        stop += n as i64;
    }
    if start < 0 {
        start = 0;
    }
    if stop >= n as i64 {
        stop = n as i64 - 1;
    }
    if start > stop || start >= n as i64 {
        return None;
    }
    Some((start as usize, stop as usize))
}

/// Parses a score bound: `+inf`/`-inf` or `(val` for exclusive. Mirrors Go's
/// `parseFloatBound`. A NaN bound is rejected, as in Redis: it would compare
/// false with every score, and matching every member on `nan nan` would let
/// `ZREMRANGEBYSCORE` empty the set.
fn parse_float_bound(s: &str) -> Result<(f64, bool), DbError> {
    if s == "+inf" || s == "inf" {
        return Ok((f64::INFINITY, false));
    }
    if s == "-inf" {
        return Ok((f64::NEG_INFINITY, false));
    }
    let (num, exclusive) = match s.strip_prefix('(') {
        Some(rest) => (rest, true),
        None => (s, false),
    };
    match num.parse::<f64>() {
        Ok(val) if !val.is_nan() => Ok((val, exclusive)),
        _ => Err(DbError::Redis("min or max is not a float".into())),
    }
}

/// Parses a lexicographic bound: `+`/`-` for unbounded, `(val` for exclusive,
/// `[val` for inclusive. Mirrors Go's `parseLexBound`.
fn parse_lex_bound(s: &str) -> Result<(Option<Vec<u8>>, bool), DbError> {
    if s == "+" || s == "-" {
        return Ok((None, false));
    }
    if let Some(rest) = s.strip_prefix('(') {
        return Ok((Some(rest.as_bytes().to_vec()), true));
    }
    if let Some(rest) = s.strip_prefix('[') {
        return Ok((Some(rest.as_bytes().to_vec()), false));
    }
    Err(DbError::Redis(
        "min or max not valid string range item".into(),
    ))
}

/// Filters members by the lexicographic range `[min, max]`/`(min, max)`,
/// using Redis lex notation. Mirrors Go's `filterLexRange`.
fn filter_lex_range(
    members: &[Vec<u8>],
    min_str: &str,
    max_str: &str,
) -> Result<Vec<Vec<u8>>, DbError> {
    let (min_val, min_excl) = parse_lex_bound(min_str)?;
    let (max_val, max_excl) = parse_lex_bound(max_str)?;

    let mut result = Vec::new();
    for m in members {
        if let Some(min_val) = &min_val {
            let cmp = m.as_slice().cmp(min_val.as_slice());
            if min_excl && cmp != std::cmp::Ordering::Greater {
                continue;
            }
            if !min_excl && cmp == std::cmp::Ordering::Less {
                continue;
            }
        }
        if let Some(max_val) = &max_val {
            let cmp = m.as_slice().cmp(max_val.as_slice());
            if max_excl && cmp != std::cmp::Ordering::Less {
                continue;
            }
            if !max_excl && cmp == std::cmp::Ordering::Greater {
                continue;
            }
        }
        result.push(m.clone());
    }
    Ok(result)
}

// --- Set algebra (multi-key commands) ---

/// Loads a zset as a member→score map (mirroring Go's `loadZSetMap`).
async fn load_zset_map(tx: &dyn Tx, node: &NodeRef) -> Result<HashMap<Vec<u8>, f64>, DbError> {
    let node = &node.resolved(tx).await?;
    let mut map = HashMap::new();
    for e in load_all_members(tx, node).await? {
        map.insert(e.member, e.score);
    }
    Ok(map)
}

/// Sorts a member→score map into ascending (score, member) order, mirroring
/// Go's `zsetToSlice`.
fn zset_to_slice(map: &HashMap<Vec<u8>, f64>) -> Vec<MemberScore> {
    let mut result: Vec<MemberScore> = map
        .iter()
        .map(|(member, score)| MemberScore {
            member: member.clone(),
            score: *score,
        })
        .collect();
    result.sort_by(|a, b| {
        a.score
            .partial_cmp(&b.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.member.cmp(&b.member))
    });
    result
}

/// Aggregates a member's scores across sources by the aggregate mode
/// (`SUM`/`MIN`/`MAX`, case-insensitive; anything else keeps the first).
fn aggregate_scores(aggregate: &str, scores: &[f64]) -> f64 {
    match aggregate.to_ascii_lowercase().as_str() {
        "sum" => scores.iter().sum(),
        "min" => scores.iter().cloned().fold(f64::INFINITY, f64::min),
        "max" => scores.iter().cloned().fold(f64::NEG_INFINITY, f64::max),
        _ => scores.first().copied().unwrap_or(0.0),
    }
}

/// Multiplies every score by the first weight when any were supplied
/// (mirroring Go's `applyWeights`).
fn apply_weights(map: &mut HashMap<Vec<u8>, f64>, weights: &[f64]) {
    if let Some(weight) = weights.first() {
        for score in map.values_mut() {
            *score *= *weight;
        }
    }
}

/// Members present in the first zset and none of the others (mirroring Go's
/// `zdiff`).
async fn zdiff_map(tx: &dyn Tx, nodes: &[NodeRef]) -> Result<HashMap<Vec<u8>, f64>, DbError> {
    let result = HashMap::new();
    let Some(first) = nodes.first() else {
        return Ok(result);
    };
    let mut diff = load_zset_map(tx, first).await?;
    for node in &nodes[1..] {
        let other = load_zset_map(tx, node).await?;
        for member in other.keys() {
            diff.remove(member);
        }
    }
    Ok(diff)
}

/// Members present in every zset, scores aggregated (mirroring Go's `zinter`).
async fn zinter_map(
    tx: &dyn Tx,
    aggregate: &str,
    weights: &[f64],
    nodes: &[NodeRef],
) -> Result<HashMap<Vec<u8>, f64>, DbError> {
    let mut maps = Vec::new();
    for node in nodes {
        maps.push(load_zset_map(tx, node).await?);
    }
    let mut result = intersect_scores(aggregate, &maps);
    apply_weights(&mut result, weights);
    Ok(result)
}

fn intersect_scores(aggregate: &str, maps: &[HashMap<Vec<u8>, f64>]) -> HashMap<Vec<u8>, f64> {
    let mut result = HashMap::new();
    let Some(first) = maps.first() else {
        return result;
    };
    for member in first.keys() {
        let mut present = true;
        let mut scores = Vec::new();
        for map in maps {
            match map.get(member) {
                Some(score) => scores.push(*score),
                None => {
                    present = false;
                    break;
                }
            }
        }
        if !present {
            continue;
        }
        result.insert(member.clone(), aggregate_scores(aggregate, &scores));
    }
    result
}

/// The union of every zset, with per-member scores aggregated across sources
/// (mirroring Go's `zunion`).
async fn zunion_map(
    tx: &dyn Tx,
    aggregate: &str,
    weights: &[f64],
    nodes: &[NodeRef],
) -> Result<HashMap<Vec<u8>, f64>, DbError> {
    let mut maps = Vec::new();
    for node in nodes {
        maps.push(load_zset_map(tx, node).await?);
    }
    let mut sources: HashMap<Vec<u8>, Vec<f64>> = HashMap::new();
    for map in &maps {
        for (member, score) in map {
            sources.entry(member.clone()).or_default().push(*score);
        }
    }
    let mut union = HashMap::new();
    for (member, scores) in sources {
        if scores.len() == 1 {
            union.insert(member, scores[0]);
        } else {
            union.insert(member, aggregate_scores(aggregate, &scores));
        }
    }
    apply_weights(&mut union, weights);
    Ok(union)
}

/// Stores `members` as a fresh zset under `dest`, replacing anything already
/// there, and returns the number of members stored (mirroring Go's
/// `storeZSetResult`). An empty slice leaves an empty sentinel in place.
async fn store_zset_result(
    tx: &dyn Tx,
    dest: &NodeRef,
    members: &[MemberScore],
) -> Result<i64, DbError> {
    clear_internal_keys(tx, dest).await?;
    // The destination was just cleared, so it is a new sorted set with a namespace of its own.
    let dest = &NodeRef {
        public_key: dest.public_key.clone(),
        node_prefix: new_namespace(&dest.node_prefix)?,
    };
    for e in members {
        tx.set(Entry::new(dest.score_key(e.score, &e.member), Vec::new()))?;
        tx.set(Entry::new(dest.member_key(&e.member), score_bytes(e.score)))?;
    }
    write_sentinel(
        tx,
        &dest.public_key,
        members.len() as u32,
        &dest.node_prefix,
    )
    .await?;
    Ok(members.len() as i64)
}

/// Flattens members into the `[member, score, ...]` array shape used by the
/// bulk-array replies (mirroring Go's `flattenMembers`).
fn flatten_members(members: &[MemberScore], with_scores: bool) -> Vec<Vec<u8>> {
    if with_scores {
        let mut result = Vec::with_capacity(members.len() * 2);
        for e in members {
            result.push(e.member.clone());
            result.push(format_f64(e.score).into_bytes());
        }
        return result;
    }
    members.iter().map(|e| e.member.clone()).collect()
}

// --- Command functions ---

/// `ZADD key [NX|XX] [CH] [GT|LT] [INCR] score member [score member ...]` —
/// adds or updates members, returning how many were added (or changed, with
/// `CH`). Claims and serves the longest-waiting `BZPOP*` client when this add
/// makes the set non-empty, exactly like Go.
pub fn zadd(session: &Session, key: &[u8], args: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZAddOp {
            node: NodeRef::new(session, key),
            raw_key: key.to_vec(),
            args: args.to_vec(),
            registry: session.registry(),
        }),
        wire_op: Box::new(ZAddWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZCARD key` — returns the set cardinality, 0 if missing.
pub fn zcard(session: &Session, key: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZCardOp {
            node: NodeRef::new(session, key),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZSCORE key member` — returns the member's score, or null if missing.
pub fn zscore(session: &Session, key: &[u8], member: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZScoreOp {
            node: NodeRef::new(session, key),
            member: member.to_vec(),
        }),
        wire_op: Box::new(ScoreWire::Nullable),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREM key member [member ...]` — removes members, returning how many were
/// removed.
pub fn zrem(session: &Session, key: &[u8], members: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZRemOp {
            node: NodeRef::new(session, key),
            members: members.iter().map(|m| m.to_vec()).collect(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZRANGE key start stop [WITHSCORES]` — members in `[start, stop]` by rank.
pub fn zrange(session: &Session, key: &[u8], start: i64, stop: i64, with_scores: bool) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RangeByRankOp {
            node: NodeRef::new(session, key),
            start,
            stop,
            with_scores,
            reverse: false,
        }),
        wire_op: Box::new(ScoredArrayWire { with_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREVRANGE key start stop [WITHSCORES]` — `ZRANGE` in descending rank.
pub fn zrevrange(
    session: &Session,
    key: &[u8],
    start: i64,
    stop: i64,
    with_scores: bool,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RangeByRankOp {
            node: NodeRef::new(session, key),
            start,
            stop,
            with_scores,
            reverse: true,
        }),
        wire_op: Box::new(ScoredArrayWire { with_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZRANK key member` — the member's ascending rank, or null if missing.
pub fn zrank(session: &Session, key: &[u8], member: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RankOp {
            node: NodeRef::new(session, key),
            member: member.to_vec(),
            reverse: false,
        }),
        wire_op: Box::new(NullableIntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREVRANK key member` — the member's descending rank, or null.
pub fn zrevrank(session: &Session, key: &[u8], member: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RankOp {
            node: NodeRef::new(session, key),
            member: member.to_vec(),
            reverse: true,
        }),
        wire_op: Box::new(NullableIntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZCOUNT key min max` — members whose score falls in `[min, max]`.
pub fn zcount(session: &Session, key: &[u8], min_str: &str, max_str: &str) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ScoreRangeCountOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZINCRBY key increment member` — increments a member's score, returning
/// the new score.
pub fn zincrby(session: &Session, key: &[u8], increment: f64, member: &[u8]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZIncrByOp {
            node: NodeRef::new(session, key),
            increment,
            member: member.to_vec(),
        }),
        wire_op: Box::new(ScoreWire::Plain),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]` — members
/// whose score falls in `[min, max]`, ascending.
pub fn zrangebyscore(
    session: &Session,
    key: &[u8],
    min_str: &str,
    max_str: &str,
    with_scores: bool,
    limit: Option<(i64, i64)>,
) -> QueuedOp {
    let (limit_offset, limit_count, has_limit) = match limit {
        Some((offset, count)) => (offset, count, true),
        None => (0, 0, false),
    };
    QueuedOp {
        db_op: Box::new(RangeByScoreOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
            with_scores,
            limit_offset,
            limit_count,
            has_limit,
            reverse: false,
        }),
        wire_op: Box::new(ScoredArrayWire { with_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]` — note the
/// reversed argument order; result is descending.
pub fn zrevrangebyscore(
    session: &Session,
    key: &[u8],
    max_str: &str,
    min_str: &str,
    with_scores: bool,
    limit: Option<(i64, i64)>,
) -> QueuedOp {
    let (limit_offset, limit_count, has_limit) = match limit {
        Some((offset, count)) => (offset, count, true),
        None => (0, 0, false),
    };
    QueuedOp {
        db_op: Box::new(RangeByScoreOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
            with_scores,
            limit_offset,
            limit_count,
            has_limit,
            reverse: true,
        }),
        wire_op: Box::new(ScoredArrayWire { with_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZRANGEBYLEX key min max [LIMIT offset count]` — members in a
/// lexicographic range, ascending.
pub fn zrangebylex(
    session: &Session,
    key: &[u8],
    min_str: &str,
    max_str: &str,
    limit_offset: i64,
    limit_count: i64,
    has_limit: bool,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RangeByLexOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
            limit_offset,
            limit_count,
            has_limit,
            reverse: false,
        }),
        wire_op: Box::new(BulkArrayWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREVRANGEBYLEX key max min [LIMIT offset count]` — lexicographic range,
/// descending, with the bounds reversed.
pub fn zrevrangebylex(
    session: &Session,
    key: &[u8],
    max_str: &str,
    min_str: &str,
    limit_offset: i64,
    limit_count: i64,
    has_limit: bool,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RangeByLexOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
            limit_offset,
            limit_count,
            has_limit,
            reverse: true,
        }),
        wire_op: Box::new(BulkArrayWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZLEXCOUNT key min max` — members in a lexicographic range.
pub fn zlexcount(session: &Session, key: &[u8], min_str: &str, max_str: &str) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(LexCountOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREMRANGEBYRANK key start stop` — removes members by rank.
pub fn zremrangebyrank(session: &Session, key: &[u8], start: i64, stop: i64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RemRangeByRankOp {
            node: NodeRef::new(session, key),
            start,
            stop,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREMRANGEBYSCORE key min max` — removes members whose score is in range.
pub fn zremrangebyscore(session: &Session, key: &[u8], min_str: &str, max_str: &str) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RemRangeByScoreOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZREMRANGEBYLEX key min max` — removes members in a lexicographic range.
pub fn zremrangebylex(session: &Session, key: &[u8], min_str: &str, max_str: &str) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(RemRangeByLexOp {
            node: NodeRef::new(session, key),
            min_str: min_str.to_string(),
            max_str: max_str.to_string(),
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZPOPMIN key [count]` — removes and returns the lowest-score members.
/// Without a `count` the reply is a flat `[member, score]`; with one it is
/// pairs on RESP3 (all flat on RESP2).
pub fn zpopmin(session: &Session, key: &[u8], count: Option<usize>) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZPopOp {
            node: NodeRef::new(session, key),
            count: count.unwrap_or(1),
            want_min: true,
        }),
        wire_op: Box::new(MemberScoreArrayWire {
            with_scores: true,
            paired: count.is_some(),
        }),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZPOPMAX key [count]` — removes and returns the highest-score members.
pub fn zpopmax(session: &Session, key: &[u8], count: Option<usize>) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZPopOp {
            node: NodeRef::new(session, key),
            count: count.unwrap_or(1),
            want_min: false,
        }),
        wire_op: Box::new(MemberScoreArrayWire {
            with_scores: true,
            paired: count.is_some(),
        }),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZMSCORE key member [member ...]` — scores for the given members, null for
/// absent ones.
pub fn zmscore(session: &Session, key: &[u8], members: &[Bytes]) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZMScoreOp {
            node: NodeRef::new(session, key),
            members: members.iter().map(|m| m.to_vec()).collect(),
        }),
        wire_op: Box::new(ZMScoreWire),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZRANDMEMBER key [count [WITHSCORES]]` — random members. Without a
/// `count`, one member as a bulk string (null when the key is missing).
/// `count > 0` → at most `count` distinct members, without replacement;
/// `count < 0` → exactly `-count` members, with replacement, so the caller
/// must bound a negative `count`.
pub fn zrandmember(
    session: &Session,
    key: &[u8],
    count: Option<i64>,
    with_scores: bool,
) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZRandMemberOp {
            node: NodeRef::new(session, key),
            count,
        }),
        wire_op: Box::new(ZRandMemberWire {
            single: count.is_none(),
            array: MemberScoreArrayWire {
                with_scores,
                paired: true,
            },
        }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// `ZSCAN key cursor [MATCH pattern] [COUNT count] [NOSCORES]` — iterates
/// the members of a sorted set, replying `[next cursor, [member, score, ...]]`
/// (members only with `NOSCORES`), and cursor `0` once the iteration is done.
///
/// The cursor follows the `SSCAN`/`HSCAN` convention: it is a decimal offset
/// into the members that match `MATCH`, in member byte order (the order of
/// the member index), so it parses as the unsigned integer clients expect.
/// Member order does not change when a score does. `COUNT` is the page size.
/// Scores are bulk strings on both protocols, as in Redis.
///
/// Errors surface in the order Redis reports them: a malformed cursor first,
/// then a missing key (an empty reply) or `WRONGTYPE`, and only then a bad
/// option. They are runtime errors, so inside `MULTI` they do not abort the
/// transaction.
pub fn zscan(session: &Session, key: &[u8], cursor: &[u8], options: &[Bytes]) -> QueuedOp {
    let options = parse_zscan_options(options);
    let no_scores = options.as_ref().is_ok_and(|o| o.no_scores);
    QueuedOp {
        db_op: Box::new(ZScanOp {
            node: NodeRef::new(session, key),
            cursor: parse_scan_cursor(cursor),
            options,
        }),
        wire_op: Box::new(ZScanWire { no_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.key_sv(key)),
    }
}

/// A `ZSCAN` cursor: an unsigned 64-bit decimal, as Redis's `string2ull`
/// accepts it. The error is the message Redis replies (without `ERR `).
fn parse_scan_cursor(cursor: &[u8]) -> Result<usize, String> {
    std::str::from_utf8(cursor)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map(|c| usize::try_from(c).unwrap_or(usize::MAX))
        .ok_or_else(|| "invalid cursor".to_string())
}

/// The `ZSCAN` options after the cursor.
#[derive(Clone)]
struct ZScanOptions {
    pattern: Option<Vec<u8>>,
    count: usize,
    no_scores: bool,
}

/// Parses `[MATCH pattern] [COUNT count] [NOSCORES]` the way Redis's
/// `scanGenericCommand` does: options in any order, a repeated option wins
/// last, and the first bad option is the error reported (without `ERR `).
fn parse_zscan_options(args: &[Bytes]) -> Result<ZScanOptions, String> {
    let mut options = ZScanOptions {
        pattern: None,
        count: 10,
        no_scores: false,
    };
    let mut i = 0;
    while i < args.len() {
        let has_value = i + 1 < args.len();
        if args[i].eq_ignore_ascii_case(b"count") && has_value {
            let count = std::str::from_utf8(&args[i + 1])
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or_else(|| "value is not an integer or out of range".to_string())?;
            if count < 1 {
                return Err("syntax error".to_string());
            }
            options.count = usize::try_from(count).unwrap_or(usize::MAX);
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"match") && has_value {
            options.pattern = Some(args[i + 1].to_vec());
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"noscores") {
            options.no_scores = true;
            i += 1;
        } else if args[i].eq_ignore_ascii_case(b"novalues") {
            return Err("NOVALUES option can only be used in HSCAN".to_string());
        } else {
            return Err("syntax error".to_string());
        }
    }
    Ok(options)
}

/// `ZDIFF numkeys key [key ...] [WITHSCORES]` — members in the first zset but
/// none of the others.
pub fn zdiff(session: &Session, with_scores: bool, keys: &[Bytes]) -> QueuedOp {
    let nodes: Vec<NodeRef> = keys.iter().map(|k| NodeRef::new(session, k)).collect();
    QueuedOp {
        db_op: Box::new(SetOp::new(
            nodes,
            String::new(),
            Vec::new(),
            with_scores,
            SetOpKind::Diff,
        )),
        wire_op: Box::new(ScoredArrayWire { with_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.keys_sv(keys)),
    }
}

/// `ZDIFFSTORE destination numkeys key [key ...]` — stores the set
/// difference, returning the stored cardinality.
pub fn zdiffstore(session: &Session, dest: &[u8], keys: &[Bytes]) -> QueuedOp {
    let nodes: Vec<NodeRef> = keys.iter().map(|k| NodeRef::new(session, k)).collect();
    QueuedOp {
        db_op: Box::new(StoreSetOp {
            dest: NodeRef::new(session, dest),
            nodes,
            aggregate: String::new(),
            weights: Vec::new(),
            kind: SetOpKind::Diff,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some({
            let mut ks = SmallVec::<[String; 2]>::new();
            ks.push(String::from_utf8_lossy(&session.public_key(dest)).into_owned());
            ks.extend(
                keys.iter()
                    .map(|k| String::from_utf8_lossy(&session.public_key(k)).into_owned()),
            );
            ks
        }),
    }
}

/// `ZINTER numkeys key [key ...] [WEIGHTS w...] [AGGREGATE sum|min|max]
/// [WITHSCORES]` — members present in every zset.
pub fn zinter(
    session: &Session,
    aggregate: &str,
    weights: &[f64],
    with_scores: bool,
    keys: &[Bytes],
) -> QueuedOp {
    let nodes: Vec<NodeRef> = keys.iter().map(|k| NodeRef::new(session, k)).collect();
    QueuedOp {
        db_op: Box::new(SetOp::new(
            nodes,
            aggregate.to_string(),
            weights.to_vec(),
            with_scores,
            SetOpKind::Inter,
        )),
        wire_op: Box::new(ScoredArrayWire { with_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.keys_sv(keys)),
    }
}

/// `ZINTERSTORE destination numkeys key [key ...] [WEIGHTS w...]
/// [AGGREGATE sum|min|max]` — stores the intersection.
pub fn zinterstore(
    session: &Session,
    dest: &[u8],
    aggregate: &str,
    weights: &[f64],
    keys: &[Bytes],
) -> QueuedOp {
    let nodes: Vec<NodeRef> = keys.iter().map(|k| NodeRef::new(session, k)).collect();
    QueuedOp {
        db_op: Box::new(StoreSetOp {
            dest: NodeRef::new(session, dest),
            nodes,
            aggregate: aggregate.to_string(),
            weights: weights.to_vec(),
            kind: SetOpKind::Inter,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some({
            let mut ks = SmallVec::<[String; 2]>::new();
            ks.push(String::from_utf8_lossy(&session.public_key(dest)).into_owned());
            ks.extend(
                keys.iter()
                    .map(|k| String::from_utf8_lossy(&session.public_key(k)).into_owned()),
            );
            ks
        }),
    }
}

/// `ZUNION numkeys key [key ...] [WEIGHTS w...] [AGGREGATE sum|min|max]
/// [WITHSCORES]` — the union of the given zsets.
pub fn zunion(
    session: &Session,
    aggregate: &str,
    weights: &[f64],
    with_scores: bool,
    keys: &[Bytes],
) -> QueuedOp {
    let nodes: Vec<NodeRef> = keys.iter().map(|k| NodeRef::new(session, k)).collect();
    QueuedOp {
        db_op: Box::new(SetOp::new(
            nodes,
            aggregate.to_string(),
            weights.to_vec(),
            with_scores,
            SetOpKind::Union,
        )),
        wire_op: Box::new(ScoredArrayWire { with_scores }),
        is_mutating: false,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(session.keys_sv(keys)),
    }
}

/// `ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS w...]
/// [AGGREGATE sum|min|max]` — stores the union.
pub fn zunionstore(
    session: &Session,
    dest: &[u8],
    aggregate: &str,
    weights: &[f64],
    keys: &[Bytes],
) -> QueuedOp {
    let nodes: Vec<NodeRef> = keys.iter().map(|k| NodeRef::new(session, k)).collect();
    QueuedOp {
        db_op: Box::new(StoreSetOp {
            dest: NodeRef::new(session, dest),
            nodes,
            aggregate: aggregate.to_string(),
            weights: weights.to_vec(),
            kind: SetOpKind::Union,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some({
            let mut ks = SmallVec::<[String; 2]>::new();
            ks.push(String::from_utf8_lossy(&session.public_key(dest)).into_owned());
            ks.extend(
                keys.iter()
                    .map(|k| String::from_utf8_lossy(&session.public_key(k)).into_owned()),
            );
            ks
        }),
    }
}

/// `ZRANGESTORE destination source start stop` — stores the rank range of
/// `source` into `destination`, returning the stored cardinality.
pub fn zrangestore(session: &Session, dest: &[u8], src: &[u8], start: i64, stop: i64) -> QueuedOp {
    QueuedOp {
        db_op: Box::new(ZRangeStoreOp {
            dest: NodeRef::new(session, dest),
            src: NodeRef::new(session, src),
            start,
            stop,
        }),
        wire_op: Box::new(IntWire),
        is_mutating: true,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some(smallvec![
            String::from_utf8_lossy(&session.public_key(dest)).into_owned(),
            String::from_utf8_lossy(&session.public_key(src)).into_owned()
        ]),
    }
}

// --- DbOp halves ---

/// The integer-returning read families shared by several commands.
struct ZCardOp {
    node: NodeRef,
}

impl DbOp for ZCardOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        Box::pin(async move {
            let count = zset_count(tx, &node.public_key).await?.unwrap_or(0);
            let result: DbResult = Box::new(count as i64);
            Ok(result)
        })
    }
}

struct ZScoreOp {
    node: NodeRef,
    member: Vec<u8>,
}

impl DbOp for ZScoreOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let member = self.member.clone();
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            if zset_count(tx, &node.public_key).await?.is_none() {
                let result: DbResult = Box::new(None::<f64>);
                return Ok(result);
            }
            let key = node.member_key(&member);
            let score = match tx.get(&key).await {
                Ok(item) => {
                    let val = item.value();
                    if val.len() < 8 {
                        return Err(DbError::Kv(KvError::KeyNotFound));
                    }
                    Some(f64::from_bits(u64::from_be_bytes(
                        val[0..8].try_into().expect("slice in range"),
                    )))
                }
                Err(KvError::KeyNotFound) => None,
                Err(e) => return Err(e.into()),
            };
            let result: DbResult = Box::new(score);
            Ok(result)
        })
    }
}

struct ZRemOp {
    node: NodeRef,
    members: Vec<Vec<u8>>,
}

impl DbOp for ZRemOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let members = self.members.clone();
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let mut count = match zset_count(tx, &node.public_key).await? {
                Some(count) => count,
                None => {
                    let result: DbResult = Box::new(0i64);
                    return Ok(result);
                }
            };
            let mut removed = 0i64;
            for member in &members {
                let member_key = node.member_key(member);
                let score = match tx.get(&member_key).await {
                    Ok(item) => {
                        let val = item.value();
                        if val.len() < 8 {
                            return Err(DbError::Kv(KvError::KeyNotFound));
                        }
                        f64::from_bits(u64::from_be_bytes(
                            val[0..8].try_into().expect("slice in range"),
                        ))
                    }
                    Err(KvError::KeyNotFound) => continue,
                    Err(e) => return Err(e.into()),
                };
                tx.delete(&member_key)?;
                tx.delete(&node.score_key(score, member))?;
                count -= 1;
                removed += 1;
            }
            if count == 0 {
                tx.delete(&node.public_key)?;
            } else {
                write_sentinel(tx, &node.public_key, count, &node.node_prefix).await?;
            }
            let result: DbResult = Box::new(removed);
            Ok(result)
        })
    }
}

/// `ZRANGE`/`ZREVRANGE`.
struct RangeByRankOp {
    node: NodeRef,
    start: i64,
    stop: i64,
    with_scores: bool,
    reverse: bool,
}

impl DbOp for RangeByRankOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let (start, stop, with_scores, reverse) =
            (self.start, self.stop, self.with_scores, self.reverse);
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let n = zset_count(tx, &node.public_key).await?.unwrap_or(0) as usize;
            let Some((lo, hi)) = range_indexes(n, start, stop) else {
                let empty: Vec<Vec<u8>> = Vec::new();
                let result: DbResult = Box::new(empty);
                return Ok(result);
            };
            let result = if reverse {
                // Descending ranks lo..=hi are ascending ranks
                // (n-1-hi)..=(n-1-lo), replied highest first.
                let mut entries = read_rank_range(tx, &node, n, n - 1 - hi, n - 1 - lo).await?;
                entries.reverse();
                flatten_members(&entries, with_scores)
            } else {
                flatten_members(&read_rank_range(tx, &node, n, lo, hi).await?, with_scores)
            };
            let result: DbResult = Box::new(result);
            Ok(result)
        })
    }
}

/// `ZRANK`/`ZREVRANK`.
struct RankOp {
    node: NodeRef,
    member: Vec<u8>,
    reverse: bool,
}

impl DbOp for RankOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let member = self.member.clone();
        let reverse = self.reverse;
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let entries = load_all_members(tx, &node).await?;
            let mut rank = None;
            for (i, e) in entries.iter().enumerate() {
                if e.member == member {
                    rank = Some(if reverse {
                        (entries.len() - 1 - i) as i64
                    } else {
                        i as i64
                    });
                    break;
                }
            }
            let result: DbResult = Box::new(rank);
            Ok(result)
        })
    }
}

/// `ZCOUNT`.
struct ScoreRangeCountOp {
    node: NodeRef,
    min_str: String,
    max_str: String,
}

impl DbOp for ScoreRangeCountOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let min_str = self.min_str.clone();
        let max_str = self.max_str.clone();
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let card = zset_count(tx, &node.public_key).await?;
            let min = parse_float_bound(&min_str)?;
            let max = parse_float_bound(&max_str)?;
            let count = if card.is_some() {
                read_score_bounds(tx, &node, min, max, true, 0, None)
                    .await?
                    .len() as i64
            } else {
                0
            };
            let result: DbResult = Box::new(count);
            Ok(result)
        })
    }
}

/// The `ZADD` op. Runs the option/pair parsing inside the transaction (so
/// option errors surface at `EXEC`, like Go) and claims a blocked `BZPOP*`
/// waiter when the write adds members.
struct ZAddOp {
    node: NodeRef,
    raw_key: Vec<u8>,
    args: Vec<Bytes>,
    registry: Arc<WatchRegistry>,
}

impl ZAddOp {
    /// Returns any claim held by a committed [`ZAddResult`] back to the front
    /// of its queues so the waiter stays the longest-waiting client.
    fn release_claims_impl(&self, result: &DbResult) {
        if let Some(zadd) = result.downcast_ref::<ZAddResult>() {
            if let Some(claim) = &zadd.claim {
                self.registry.release_front(claim);
            }
        }
    }
}

struct ZAddResult {
    count: i64,
    claim: Option<Claim>,
    /// Set when the write added members: once it commits, every pop waiter
    /// still registered on the key reads it again (see
    /// [`WatchRegistry::pop_notification`]).
    notification: Option<Claim>,
}

impl DbOp for ZAddOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let raw_key = self.raw_key.clone();
        let args = self.args.clone();
        let registry = self.registry.clone();
        Box::pin(async move {
            let node = node.resolved_for_write(tx).await?;
            if args.is_empty() {
                return Err(DbError::Redis(
                    "wrong number of arguments for 'zadd' command".into(),
                ));
            }

            let mut nx = false;
            let mut xx = false;
            let mut ch = false;
            let mut gt = false;
            let mut lt = false;
            let mut idx = 0;
            while idx < args.len() {
                let arg = args[idx].to_ascii_lowercase();
                if arg.eq_ignore_ascii_case(b"nx") {
                    nx = true;
                    idx += 1;
                } else if arg.eq_ignore_ascii_case(b"xx") {
                    xx = true;
                    idx += 1;
                } else if arg.eq_ignore_ascii_case(b"ch") {
                    ch = true;
                    idx += 1;
                } else if arg.eq_ignore_ascii_case(b"gt") {
                    gt = true;
                    idx += 1;
                } else if arg.eq_ignore_ascii_case(b"lt") {
                    lt = true;
                    idx += 1;
                } else {
                    break;
                }
            }

            if nx && xx {
                return Err(DbError::Redis(
                    "XX and NX, XX and GT/LT, NX and GT/LT options are not compatible".into(),
                ));
            }
            if nx && (gt || lt) {
                return Err(DbError::Redis(
                    "XX and NX, XX and GT/LT, NX and GT/LT options are not compatible".into(),
                ));
            }
            if xx && (gt || lt) {
                return Err(DbError::Redis(
                    "XX and NX, XX and GT/LT, NX and GT/LT options are not compatible".into(),
                ));
            }
            if gt && lt {
                return Err(DbError::Redis(
                    "GT and LT options are not compatible".into(),
                ));
            }

            let remaining = &args[idx..];
            if remaining.is_empty() || !remaining.len().is_multiple_of(2) {
                return Err(DbError::Redis(
                    "wrong number of arguments for 'zadd' command".into(),
                ));
            }

            let (mut count, is_new_key) = match read_sentinel(tx, &node.public_key).await {
                Ok(count) => (count, false),
                Err(DbError::Kv(KvError::KeyNotFound)) => {
                    if xx {
                        let result: DbResult = Box::new(ZAddResult {
                            count: 0,
                            claim: None,
                            notification: None,
                        });
                        return Ok(result);
                    }
                    (0, true)
                }
                Err(e) => return Err(e),
            };

            let mut changed = 0i64;
            let mut added = 0i64;
            for i in (0..remaining.len()).step_by(2) {
                let score_str = std::str::from_utf8(&remaining[i])
                    .map_err(|_| DbError::Redis("value is not a valid float".into()))?;
                let score: f64 = score_str
                    .parse()
                    .map_err(|_| DbError::Redis("value is not a valid float".into()))?;
                if score.is_nan() {
                    return Err(DbError::Redis("value is not a valid float".into()));
                }
                let member = remaining[i + 1].to_vec();
                let member_key = node.member_key(&member);
                match tx.get(&member_key).await {
                    Err(KvError::KeyNotFound) => {
                        // New member.
                        if !xx {
                            tx.set(Entry::new(node.score_key(score, &member), Vec::new()))?;
                            tx.set(Entry::new(member_key, score_bytes(score)))?;
                            count += 1;
                            added += 1;
                        }
                        // XX skips non-existing members.
                    }
                    Err(e) => return Err(e.into()),
                    Ok(item) => {
                        // Member key exists. If the sentinel was missing (is_new_key), this is an
                        // orphaned private key left behind by a DEL that only removed the sentinel.
                        // Treat it as a new member: delete the stale score index entry and re-add.
                        if is_new_key {
                            let val = item.value();
                            if val.len() >= 8 {
                                let stale_score = f64::from_bits(u64::from_be_bytes(
                                    val[0..8].try_into().expect("slice in range"),
                                ));
                                let _ = tx.delete(&node.score_key(stale_score, &member));
                            }
                            if !xx {
                                tx.set(Entry::new(node.score_key(score, &member), Vec::new()))?;
                                tx.set(Entry::new(member_key, score_bytes(score)))?;
                                count += 1;
                                added += 1;
                            }
                            continue;
                        }
                        // Normal case: member exists in a live set.
                        if nx {
                            continue;
                        }
                        let val = item.value();
                        if val.len() < 8 {
                            return Err(DbError::Kv(KvError::KeyNotFound));
                        }
                        let old_score = f64::from_bits(u64::from_be_bytes(
                            val[0..8].try_into().expect("slice in range"),
                        ));
                        if gt && score.partial_cmp(&old_score) != Some(std::cmp::Ordering::Greater)
                        {
                            continue;
                        }
                        if lt && score.partial_cmp(&old_score) != Some(std::cmp::Ordering::Less) {
                            continue;
                        }
                        if old_score != score {
                            tx.delete(&node.score_key(old_score, &member))?;
                            tx.set(Entry::new(node.score_key(score, &member), Vec::new()))?;
                            tx.set(Entry::new(member_key, score_bytes(score)))?;
                            changed += 1;
                        }
                    }
                }
            }

            if added > 0 || changed > 0 {
                write_sentinel(tx, &node.public_key, count, &node.node_prefix).await?;
            }

            // After persisting the write, claim the front waiter (if any) and
            // pop one element on its behalf, atomically within this
            // transaction. The claim is returned so the wire side can wake
            // the waiter once the transaction commits.
            let mut claim: Option<Claim> = None;
            if added > 0 {
                claim = registry.try_claim(&node.public_key);
                if let Some(claim_ref) = &mut claim {
                    let popped = if claim_ref.want_min() {
                        pop_one_min(tx, &node).await
                    } else {
                        pop_one_max(tx, &node).await
                    };
                    match popped {
                        Err(e) => {
                            registry.release_front(claim_ref);
                            return Err(e);
                        }
                        Ok(Some(p)) => {
                            claim_ref.set_result(BlockResult::Pop(PopResult {
                                key: raw_key,
                                member: p.member,
                                score: p.score,
                            }));
                        }
                        Ok(None) => {}
                    }
                }
            }

            let notification = (added > 0).then(|| registry.pop_notification(&node.public_key));
            let n = changed + added;
            let result: DbResult = Box::new(ZAddResult {
                count: if ch { n } else { added },
                claim,
                notification,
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
        if let Some(zadd) = result.downcast_mut::<ZAddResult>() {
            let mut deferred = into.lock().expect("deferred claims mutex poisoned");
            // The claim first, so the waiter it serves is out of the queues
            // before the notification asks the rest to read again.
            deferred.extend(zadd.claim.take());
            deferred.extend(zadd.notification.take());
        }
    }
}

/// `ZINCRBY`.
struct ZIncrByOp {
    node: NodeRef,
    increment: f64,
    member: Vec<u8>,
}

impl DbOp for ZIncrByOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let increment = self.increment;
        let member = self.member.clone();
        Box::pin(async move {
            let node = node.resolved_for_write(tx).await?;
            let existing_count = zset_count(tx, &node.public_key).await?;
            let member_key = node.member_key(&member);
            let score = match tx.get(&member_key).await {
                Err(KvError::KeyNotFound) => {
                    // New member with the increment as its score.
                    if increment.is_nan() {
                        return Err(DbError::Redis(
                            "resulting score is not a valid float".into(),
                        ));
                    }
                    tx.set(Entry::new(node.score_key(increment, &member), Vec::new()))?;
                    tx.set(Entry::new(member_key, score_bytes(increment)))?;
                    let new_count = existing_count.map_or(1, |c| c + 1);
                    write_sentinel(tx, &node.public_key, new_count, &node.node_prefix).await?;
                    let result: DbResult = Box::new(increment);
                    return Ok(result);
                }
                Ok(item) => {
                    let val = item.value();
                    if val.len() < 8 {
                        return Err(DbError::Kv(KvError::KeyNotFound));
                    }
                    f64::from_bits(u64::from_be_bytes(
                        val[0..8].try_into().expect("slice in range"),
                    ))
                }
                Err(e) => return Err(e.into()),
            };

            let new_score = score + increment;
            if new_score.is_nan() {
                return Err(DbError::Redis(
                    "resulting score is not a valid float".into(),
                ));
            }
            tx.delete(&node.score_key(score, &member))?;
            tx.set(Entry::new(node.score_key(new_score, &member), Vec::new()))?;
            tx.set(Entry::new(member_key, score_bytes(new_score)))?;
            let result: DbResult = Box::new(new_score);
            Ok(result)
        })
    }
}

/// `ZRANGEBYSCORE`/`ZREVRANGEBYSCORE`.
struct RangeByScoreOp {
    node: NodeRef,
    min_str: String,
    max_str: String,
    with_scores: bool,
    limit_offset: i64,
    limit_count: i64,
    has_limit: bool,
    reverse: bool,
}

impl DbOp for RangeByScoreOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let (min_str, max_str, with_scores) =
            (self.min_str.clone(), self.max_str.clone(), self.with_scores);
        let (limit_offset, limit_count, has_limit, reverse) = (
            self.limit_offset,
            self.limit_count,
            self.has_limit,
            self.reverse,
        );
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let card = zset_count(tx, &node.public_key).await?;
            let min = parse_float_bound(&min_str)?;
            let max = parse_float_bound(&max_str)?;

            // Redis applies `LIMIT offset count` to the result in reply
            // order, so a descending read skips from the high end. A
            // negative offset selects nothing, and a negative count means
            // no limit.
            let (offset, limit) = if has_limit {
                (
                    usize::try_from(limit_offset).ok(),
                    usize::try_from(limit_count).ok(),
                )
            } else {
                (Some(0), None)
            };
            let filtered = match (card, offset) {
                (Some(_), Some(offset)) => {
                    read_score_bounds(tx, &node, min, max, !reverse, offset, limit).await?
                }
                _ => Vec::new(),
            };

            let flat = flatten_members(&filtered, with_scores);
            let result: DbResult = Box::new(flat);
            Ok(result)
        })
    }
}

/// `ZRANGEBYLEX`/`ZREVRANGEBYLEX`.
struct RangeByLexOp {
    node: NodeRef,
    min_str: String,
    max_str: String,
    limit_offset: i64,
    limit_count: i64,
    has_limit: bool,
    reverse: bool,
}

impl DbOp for RangeByLexOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let (min_str, max_str) = (self.min_str.clone(), self.max_str.clone());
        let (limit_offset, limit_count, has_limit, reverse) = (
            self.limit_offset,
            self.limit_count,
            self.has_limit,
            self.reverse,
        );
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let entries = load_all_members(tx, &node).await?;
            let members: Vec<Vec<u8>> = entries.iter().map(|e| e.member.clone()).collect();
            let mut result = filter_lex_range(&members, &min_str, &max_str)?;

            // Reverse the whole filtered range before applying `LIMIT`: Redis
            // takes the offset against the descending result.
            if reverse {
                result.reverse();
            }

            if has_limit {
                let offset = limit_offset;
                let mut count = limit_count;
                // A negative offset selects nothing, as in Redis.
                if offset < 0 || offset >= result.len() as i64 {
                    let empty: Vec<Vec<u8>> = Vec::new();
                    let result: DbResult = Box::new(empty);
                    return Ok(result);
                }
                if count < 0 {
                    count = result.len() as i64 - offset;
                }
                result = result.split_off(offset as usize);
                if (count as usize) < result.len() {
                    result.truncate(count as usize);
                }
            }

            let result: DbResult = Box::new(result);
            Ok(result)
        })
    }
}

/// `ZLEXCOUNT`.
struct LexCountOp {
    node: NodeRef,
    min_str: String,
    max_str: String,
}

impl DbOp for LexCountOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let min_str = self.min_str.clone();
        let max_str = self.max_str.clone();
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let entries = load_all_members(tx, &node).await?;
            let members: Vec<Vec<u8>> = entries.iter().map(|e| e.member.clone()).collect();
            let result = filter_lex_range(&members, &min_str, &max_str)?;
            let result: DbResult = Box::new(result.len() as i64);
            Ok(result)
        })
    }
}

/// `ZREMRANGEBYRANK`.
struct RemRangeByRankOp {
    node: NodeRef,
    start: i64,
    stop: i64,
}

impl DbOp for RemRangeByRankOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let (start, stop) = (self.start, self.stop);
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let card = zset_count(tx, &node.public_key).await?.unwrap_or(0);
            // A range that removes nothing reads only the sentinel.
            let Some((lo, hi)) = range_indexes(card as usize, start, stop) else {
                let result: DbResult = Box::new(0i64);
                return Ok(result);
            };
            let entries = read_rank_range(tx, &node, card as usize, lo, hi).await?;
            let removed = if entries.is_empty() {
                0
            } else {
                remove_entries(tx, &node, card, &entries).await?
            };
            let result: DbResult = Box::new(removed);
            Ok(result)
        })
    }
}

/// `ZREMRANGEBYSCORE`.
struct RemRangeByScoreOp {
    node: NodeRef,
    min_str: String,
    max_str: String,
}

impl DbOp for RemRangeByScoreOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let min_str = self.min_str.clone();
        let max_str = self.max_str.clone();
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let card = zset_count(tx, &node.public_key).await?;
            let min = parse_float_bound(&min_str)?;
            let max = parse_float_bound(&max_str)?;
            let removed = match card {
                Some(card) => {
                    let entries = read_score_bounds(tx, &node, min, max, true, 0, None).await?;
                    if entries.is_empty() {
                        0
                    } else {
                        remove_entries(tx, &node, card, &entries).await?
                    }
                }
                None => 0,
            };
            let result: DbResult = Box::new(removed);
            Ok(result)
        })
    }
}

/// `ZREMRANGEBYLEX`.
struct RemRangeByLexOp {
    node: NodeRef,
    min_str: String,
    max_str: String,
}

impl DbOp for RemRangeByLexOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let min_str = self.min_str.clone();
        let max_str = self.max_str.clone();
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let entries = load_all_members(tx, &node).await?;
            let members: Vec<Vec<u8>> = entries.iter().map(|e| e.member.clone()).collect();
            let to_remove = filter_lex_range(&members, &min_str, &max_str)?;
            let remove_map: HashMap<Vec<u8>, bool> =
                to_remove.into_iter().map(|m| (m, true)).collect();

            let mut removed = 0i64;
            for e in &entries {
                if !remove_map.contains_key(&e.member) {
                    continue;
                }
                tx.delete(&node.member_key(&e.member))?;
                tx.delete(&node.score_key(e.score, &e.member))?;
                removed += 1;
            }

            if removed == 0 {
                let result: DbResult = Box::new(0i64);
                return Ok(result);
            }
            let new_count = match zset_count(tx, &node.public_key).await? {
                Some(c) => c as i64 - removed,
                None => return Err(DbError::Kv(KvError::KeyNotFound)),
            };
            if new_count == 0 {
                tx.delete(&node.public_key)?;
            } else {
                write_sentinel(tx, &node.public_key, new_count as u32, &node.node_prefix).await?;
            }
            let result: DbResult = Box::new(removed);
            Ok(result)
        })
    }
}

/// `ZPOPMIN`/`ZPOPMAX`.
struct ZPopOp {
    node: NodeRef,
    count: usize,
    want_min: bool,
}

impl DbOp for ZPopOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let count = self.count;
        let want_min = self.want_min;
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let card = zset_count(tx, &node.public_key).await?.unwrap_or(0);
            let mut want = count.min(card as usize);
            let popped = if want == 0 {
                Vec::new()
            } else {
                read_score_range(tx, &node, None, want_min, |_| {
                    want -= 1;
                    if want == 0 {
                        Visit::TakeLast
                    } else {
                        Visit::Take
                    }
                })
                .await?
            };
            // Replied in pop order: ascending for ZPOPMIN, descending for
            // ZPOPMAX, as in Redis.
            // Rewrites (or, when empty, deletes) the sentinel even when
            // nothing was popped, as the full-read version did.
            remove_entries(tx, &node, card, &popped).await?;
            let result: DbResult = Box::new(popped);
            Ok(result)
        })
    }
}

/// `ZMSCORE`.
struct ZMScoreOp {
    node: NodeRef,
    members: Vec<Vec<u8>>,
}

struct ZMScoreResult {
    scores: Vec<Option<f64>>,
}

impl DbOp for ZMScoreOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let members = self.members.clone();
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            if zset_count(tx, &node.public_key).await?.is_none() {
                let result = ZMScoreResult {
                    scores: vec![None; members.len()],
                };
                let result: DbResult = Box::new(result);
                return Ok(result);
            }
            let mut scores = Vec::with_capacity(members.len());
            for member in &members {
                let score = match tx.get(&node.member_key(member)).await {
                    Ok(item) => {
                        let val = item.value();
                        if val.len() < 8 {
                            return Err(DbError::Kv(KvError::KeyNotFound));
                        }
                        Some(f64::from_bits(u64::from_be_bytes(
                            val[0..8].try_into().expect("slice in range"),
                        )))
                    }
                    Err(KvError::KeyNotFound) => None,
                    Err(e) => return Err(e.into()),
                };
                scores.push(score);
            }
            let result: DbResult = Box::new(ZMScoreResult { scores });
            Ok(result)
        })
    }
}

/// `ZRANDMEMBER`.
struct ZRandMemberOp {
    node: NodeRef,
    /// `None` when the command had no count: sample one member.
    count: Option<i64>,
}

impl DbOp for ZRandMemberOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        let count = self.count.unwrap_or(1);
        Box::pin(async move {
            let node = node.resolved(tx).await?;
            let entries = load_all_members(tx, &node).await?;
            let n = entries.len();
            if count == 0 || n == 0 {
                let empty: Vec<MemberScore> = Vec::new();
                let result: DbResult = Box::new(empty);
                return Ok(result);
            }
            let pick = |i: usize| MemberScore {
                member: entries[i].member.clone(),
                score: entries[i].score,
            };
            let result: Vec<MemberScore> = if count > 0 {
                // Distinct members, without replacement, capped at the set size.
                random_perm(n)
                    .into_iter()
                    .take(count as usize)
                    .map(pick)
                    .collect()
            } else {
                // Exactly `-count` members, with replacement.
                (0..count.unsigned_abs())
                    .map(|_| pick(rand_index(n as u32)))
                    .collect()
            };
            let result: DbResult = Box::new(result);
            Ok(result)
        })
    }
}

/// `ZSCAN`.
struct ZScanOp {
    node: NodeRef,
    cursor: Result<usize, String>,
    options: Result<ZScanOptions, String>,
}

/// One `ZSCAN` page: the next cursor (`0` when the iteration is complete) and
/// the members returned.
struct ZScanResult {
    cursor: usize,
    entries: Vec<MemberScore>,
}

impl DbOp for ZScanOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let node = self.node.clone();
        Box::pin(async move {
            let cursor = self.cursor.clone().map_err(DbError::Redis)?;
            let node = node.resolved(tx).await?;
            if zset_count(tx, &node.public_key).await?.is_none() {
                let result: DbResult = Box::new(ZScanResult {
                    cursor: 0,
                    entries: Vec::new(),
                });
                return Ok(result);
            }
            let options = self.options.clone().map_err(DbError::Redis)?;
            let matcher = options.pattern.map(GlobPattern::keyspace);

            // Walk the member index in byte order, skipping the `cursor`
            // matches earlier pages returned, and stop at the first match
            // past this page so the next cursor is `0` exactly when nothing
            // is left.
            let prefix = node.member_prefix();
            let mut it = tx.new_prefix_iterator(&prefix).await?;
            let mut skipped = 0usize;
            let mut entries = Vec::new();
            let mut more = false;
            let mut malformed = false;
            while it.next().await {
                let Some(item) = it.item() else {
                    continue;
                };
                let member = &item.key()[prefix.len()..];
                if matcher.as_ref().is_some_and(|m| !m.is_match(member)) {
                    continue;
                }
                if skipped < cursor {
                    skipped += 1;
                    continue;
                }
                if entries.len() == options.count {
                    more = true;
                    break;
                }
                let val = item.value();
                if val.len() < 8 {
                    malformed = true;
                    break;
                }
                entries.push(MemberScore {
                    member: member.to_vec(),
                    score: f64::from_bits(u64::from_be_bytes(
                        val[0..8].try_into().expect("slice in range"),
                    )),
                });
            }
            let err = it.err().cloned();
            it.close().await?;
            if let Some(e) = err {
                return Err(DbError::Kv(e));
            }
            if malformed {
                // As `ZSCORE` treats a member entry too short to hold a score.
                return Err(DbError::Kv(KvError::KeyNotFound));
            }
            let result: DbResult = Box::new(ZScanResult {
                cursor: if more { cursor + entries.len() } else { 0 },
                entries,
            });
            Ok(result)
        })
    }
}

/// Monotonic counter mixed into [`random_perm`] so successive calls in the
/// same nanosecond still differ.
static RAND_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Returns a pseudo-random index in `[0, n)`, or 0 when `n == 0`.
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

/// A random permutation of `[0, n)`, mirroring Go's `rand.Perm`.
fn random_perm(n: usize) -> Vec<usize> {
    let mut perm: Vec<usize> = (0..n).collect();
    for i in (1..n).rev() {
        let j = rand_index((i + 1) as u32);
        perm.swap(i, j);
    }
    perm
}

/// The read side of `ZDIFF`/`ZINTER`/`ZUNION`.
#[derive(Clone, Copy)]
enum SetOpKind {
    Diff,
    Inter,
    Union,
}

struct SetOp {
    nodes: Vec<NodeRef>,
    aggregate: String,
    weights: Vec<f64>,
    with_scores: bool,
    kind: SetOpKind,
}

impl SetOp {
    fn new(
        nodes: Vec<NodeRef>,
        aggregate: String,
        weights: Vec<f64>,
        with_scores: bool,
        kind: SetOpKind,
    ) -> Self {
        Self {
            nodes,
            aggregate,
            weights,
            with_scores,
            kind,
        }
    }
}

impl DbOp for SetOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let nodes = self.nodes.clone();
        let aggregate = self.aggregate.clone();
        let weights = self.weights.clone();
        let with_scores = self.with_scores;
        let kind = self.kind;
        Box::pin(async move {
            let map = match kind {
                SetOpKind::Diff => zdiff_map(tx, &nodes).await?,
                SetOpKind::Inter => zinter_map(tx, &aggregate, &weights, &nodes).await?,
                SetOpKind::Union => zunion_map(tx, &aggregate, &weights, &nodes).await?,
            };
            let result = flatten_members(&zset_to_slice(&map), with_scores);
            let result: DbResult = Box::new(result);
            Ok(result)
        })
    }
}

/// The store side of `ZDIFFSTORE`/`ZINTERSTORE`/`ZUNIONSTORE`.
struct StoreSetOp {
    dest: NodeRef,
    nodes: Vec<NodeRef>,
    aggregate: String,
    weights: Vec<f64>,
    kind: SetOpKind,
}

impl DbOp for StoreSetOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let dest = self.dest.clone();
        let nodes = self.nodes.clone();
        let aggregate = self.aggregate.clone();
        let weights = self.weights.clone();
        let kind = self.kind;
        Box::pin(async move {
            let map = match kind {
                SetOpKind::Diff => zdiff_map(tx, &nodes).await?,
                SetOpKind::Inter => zinter_map(tx, &aggregate, &weights, &nodes).await?,
                SetOpKind::Union => zunion_map(tx, &aggregate, &weights, &nodes).await?,
            };
            let n = store_zset_result(tx, &dest, &zset_to_slice(&map)).await?;
            let result: DbResult = Box::new(n);
            Ok(result)
        })
    }
}

/// `ZRANGESTORE`.
struct ZRangeStoreOp {
    dest: NodeRef,
    src: NodeRef,
    start: i64,
    stop: i64,
}

impl DbOp for ZRangeStoreOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        let dest = self.dest.clone();
        let src = self.src.clone();
        let (start, stop) = (self.start, self.stop);
        Box::pin(async move {
            let src = src.resolved(tx).await?;
            let card = zset_count(tx, &src.public_key).await?.unwrap_or(0) as usize;
            let n = match range_indexes(card, start, stop) {
                Some((lo, hi)) => {
                    let entries = read_rank_range(tx, &src, card, lo, hi).await?;
                    store_zset_result(tx, &dest, &entries).await?
                }
                None => store_zset_result(tx, &dest, &[]).await?,
            };
            let result: DbResult = Box::new(n);
            Ok(result)
        })
    }
}

// --- WireOp halves ---

/// Replies an integer result.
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

/// Replies a null bulk for `None`, an integer otherwise.
struct NullableIntWire;

impl WireOp for NullableIntWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Option<i64>>() {
                Ok(boxed) => match *boxed {
                    Some(value) => RespValue::Integer(value),
                    None => RespValue::BulkString(None),
                },
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `ZSCORE`/`ZINCRBY`: a double (a bulk serialized float on RESP2),
/// or null for a missing member.
enum ScoreWire {
    Nullable,
    Plain,
}

impl WireOp for ScoreWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Option<f64>>() {
                Ok(boxed) => match *boxed {
                    Some(score) => RespValue::Double(score),
                    None => RespValue::BulkString(None),
                },
                Err(res) => match res.downcast::<f64>() {
                    Ok(score) => RespValue::Double(*score),
                    Err(_) => internal_error(),
                },
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies an array of bulk strings.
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

/// A score as the double it was formatted from by [`flatten_members`]. The
/// text round-trips exactly; should it ever not parse, the bulk string is
/// kept rather than losing the value.
fn score_value(text: &[u8]) -> RespValue {
    match std::str::from_utf8(text)
        .ok()
        .and_then(|t| t.parse::<f64>().ok())
    {
        Some(score) => RespValue::Double(score),
        None => RespValue::BulkString(Some(Bytes::copy_from_slice(text))),
    }
}

/// Replies a range-style result from [`flatten_members`]: plain members, or
/// with scores `[member, score]` pairs (flat on RESP2).
struct ScoredArrayWire {
    with_scores: bool,
}

impl WireOp for ScoredArrayWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        if !self.with_scores {
            return BulkArrayWire.reply(result);
        }
        match result {
            Ok(res) => match res.downcast::<Vec<Vec<u8>>>() {
                Ok(flat) => RespValue::Pairs(
                    flat.as_chunks::<2>()
                        .0
                        .iter()
                        .map(|p| {
                            (
                                RespValue::BulkString(Some(Bytes::copy_from_slice(&p[0]))),
                                score_value(&p[1]),
                            )
                        })
                        .collect(),
                ),
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies an array of member [/ score] from a `Vec<MemberScore>`. Scores
/// are doubles. With `paired` they come as `[member, score]` pairs (flat on
/// RESP2); otherwise as one flat array.
struct MemberScoreArrayWire {
    with_scores: bool,
    paired: bool,
}

impl WireOp for MemberScoreArrayWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<Vec<MemberScore>>() {
                Ok(boxed) => {
                    let member = |e: &MemberScore| {
                        RespValue::BulkString(Some(Bytes::copy_from_slice(&e.member)))
                    };
                    if self.with_scores && self.paired {
                        RespValue::Pairs(
                            boxed
                                .iter()
                                .map(|e| (member(e), RespValue::Double(e.score)))
                                .collect(),
                        )
                    } else {
                        let mut items = Vec::with_capacity(boxed.len() * 2);
                        for e in boxed.iter() {
                            items.push(member(e));
                            if self.with_scores {
                                items.push(RespValue::Double(e.score));
                            }
                        }
                        RespValue::Array(Some(items))
                    }
                }
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `ZRANDMEMBER`. Without a count (`single`), one member as a bulk
/// string, or a null bulk string when the key is missing or empty; with one,
/// an array of members, scored with `WITHSCORES`, as `array` replies it.
struct ZRandMemberWire {
    single: bool,
    array: MemberScoreArrayWire,
}

impl WireOp for ZRandMemberWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        if !self.single {
            return self.array.reply(result);
        }
        match result {
            Ok(res) => match res.downcast::<Vec<MemberScore>>() {
                Ok(boxed) => {
                    RespValue::BulkString(boxed.first().map(|e| Bytes::copy_from_slice(&e.member)))
                }
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `ZSCAN`: `[cursor, [member, score, ...]]`, or members only with
/// `NOSCORES`. Every element is a bulk string on both protocols, as in Redis.
struct ZScanWire {
    no_scores: bool,
}

impl WireOp for ZScanWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<ZScanResult>() {
                Ok(page) => {
                    let bulk = |b: &[u8]| RespValue::BulkString(Some(Bytes::copy_from_slice(b)));
                    let mut items = Vec::with_capacity(page.entries.len() * 2);
                    for e in &page.entries {
                        items.push(bulk(&e.member));
                        if !self.no_scores {
                            items.push(bulk(format_f64(e.score).as_bytes()));
                        }
                    }
                    RespValue::Array(Some(vec![
                        bulk(page.cursor.to_string().as_bytes()),
                        RespValue::Array(Some(items)),
                    ]))
                }
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

/// Replies `ZMSCORE`: an array of doubles or nulls, in member order.
struct ZMScoreWire;

impl WireOp for ZMScoreWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<ZMScoreResult>() {
                Ok(boxed) => RespValue::Array(Some(
                    boxed
                        .scores
                        .iter()
                        .map(|s| match s {
                            Some(score) => RespValue::Double(*score),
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

/// Replies `ZADD`: the added/changed count, then wakes any blocked waiter the
/// DbOp claimed (only after the transaction has committed).
struct ZAddWire;

impl WireOp for ZAddWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(res) => match res.downcast::<ZAddResult>() {
                Ok(boxed) => {
                    if let Some(claim) = &boxed.claim {
                        claim.wake();
                    }
                    if let Some(notification) = &boxed.notification {
                        notification.wake();
                    }
                    RespValue::Integer(boxed.count)
                }
                Err(_) => internal_error(),
            },
            Err(e) => err_resp(&e),
        }
    }
}

// --- Blocking pops ---

/// The reply for a successful `BZPOPMIN`/`BZPOPMAX`: a 3-element array of
/// `[key, member, score]`, the score being a double.
fn bzpop_reply_value(p: PopResult) -> RespValue {
    RespValue::Array(Some(vec![
        RespValue::BulkString(Some(Bytes::from(p.key))),
        RespValue::BulkString(Some(Bytes::from(p.member))),
        RespValue::Double(p.score),
    ]))
}

/// Attempts a non-blocking pop across the given keys (first non-empty wins).
async fn try_pop(
    tx: &dyn Tx,
    nodes: &[(NodeRef, Vec<u8>)],
    want_min: bool,
) -> Result<Option<PopResult>, DbError> {
    for (node, raw_key) in nodes {
        let popped = if want_min {
            pop_one_min(tx, node).await
        } else {
            pop_one_max(tx, node).await
        };
        match popped {
            Err(e) => return Err(e),
            Ok(Some(p)) => {
                return Ok(Some(PopResult {
                    key: raw_key.clone(),
                    member: p.member,
                    score: p.score,
                }));
            }
            Ok(None) => {}
        }
    }
    Ok(None)
}

struct BzpopOp {
    store: Arc<dyn RedisStore>,
    registry: Arc<WatchRegistry>,
    nodes: Vec<(NodeRef, Vec<u8>)>,
    timeout: f64,
    want_min: bool,
    can_block: bool,
    blocking: BlockingSignal,
}

impl BzpopOp {
    /// Blocks until one of the keys yields a member, or the timeout passes.
    ///
    /// The waiter registers *before* every read, so a write that commits
    /// after the read is never missed: either its DbOp claims the waiter and
    /// pops a member for it, or its post-commit notification asks the waiter
    /// to read again. A waiter whose own read finds a member must withdraw
    /// before committing that pop; if a writer claimed it in the meantime,
    /// the pop is discarded and the claimer's member is the reply, so no
    /// member is ever popped for a waiter twice.
    async fn run_blocking(&self) -> Result<DbResult, DbError> {
        let public_keys: Vec<Vec<u8>> = self
            .nodes
            .iter()
            .map(|(n, _)| n.public_key.clone())
            .collect();
        let deadline = if self.timeout.is_finite() && self.timeout > 0.0 {
            Some(tokio::time::Instant::now() + Duration::from_secs_f64(self.timeout))
        } else {
            None
        };
        let mut registration = self.registry.register_pop(&public_keys, self.want_min);
        loop {
            let own_tx = self.store.begin(true, TxIsolation::Snapshot).await?;
            match try_pop(&*own_tx, &self.nodes, self.want_min).await {
                Ok(Some(result)) if registration.withdraw() => {
                    // This commit is outside the dispatcher's, so it
                    // records its own write for `WATCH`.
                    let popped = self
                        .nodes
                        .iter()
                        .filter(|(_, raw_key)| *raw_key == result.key)
                        .map(|(n, _)| String::from_utf8_lossy(&n.public_key).into_owned())
                        .collect();
                    let write = self
                        .registry
                        .begin_write([], popped)
                        .expect("a write with no watched keys is never refused");
                    let committed = own_tx.commit().await;
                    write.finish(&committed);
                    // A conflict goes to the dispatcher, which retries the
                    // command or, under `WATCH`, replies nil.
                    committed.map_err(DbError::Kv)?;
                    return Ok(Box::new(Some(result)) as DbResult);
                }
                // Claimed while reading: a writer has popped a member for
                // us, so leave this one in the set.
                Ok(Some(_)) | Ok(None) => own_tx.discard(),
                Err(e) => {
                    own_tx.discard();
                    return Err(e);
                }
            }
            self.blocking.entering_block();
            match registration.wait_pop(deadline).await {
                PopWait::Served(result) => return Ok(Box::new(Some(result)) as DbResult),
                // About to read and maybe commit a pop: the connection must
                // not cancel us until we park again.
                PopWait::Retry => self.blocking.leaving_block(),
                PopWait::TimedOut | PopWait::Closed => {
                    return Ok(Box::new(None::<PopResult>) as DbResult)
                }
            }
        }
    }
}

impl DbOp for BzpopOp {
    fn run<'a>(&'a self, tx: &'a dyn Tx) -> BoxFuture<'a, Result<DbResult, DbError>> {
        Box::pin(async move {
            if self.can_block {
                self.run_blocking().await
            } else {
                // MULTI / script mode: use the dispatcher's batch tx,
                // non-blocking only.
                let result = try_pop(tx, &self.nodes, self.want_min).await?;
                Ok(Box::new(result) as DbResult)
            }
        })
    }
}

struct BzpopWire;

impl WireOp for BzpopWire {
    fn reply(&self, result: Result<DbResult, DbError>) -> RespValue {
        match result {
            Ok(result) => match result.downcast::<Option<PopResult>>() {
                Ok(p) => match *p {
                    Some(p) => bzpop_reply_value(p),
                    None => RespValue::BulkString(None),
                },
                Err(_) => internal_error(),
            },
            Err(err) => err_resp(&err),
        }
    }
}

/// `BZPOPMIN key [key ...] timeout` / `BZPOPMAX key [key ...] timeout`.
pub fn bzpop(session: &Session, keys: &[&[u8]], timeout: f64, want_min: bool) -> QueuedOp {
    let can_block = session.should_block();
    let store = session.store();
    let registry = session.registry();
    let nodes: Vec<(NodeRef, Vec<u8>)> = keys
        .iter()
        .map(|k| (NodeRef::new(session, k), k.to_vec()))
        .collect();

    QueuedOp {
        db_op: Box::new(BzpopOp {
            store,
            registry,
            nodes,
            timeout,
            want_min,
            can_block,
            blocking: session.blocking_signal(),
        }),
        wire_op: Box::new(BzpopWire),
        is_mutating: !can_block,
        allowed_in_tx: true,
        abort_in_tx: false,
        keys: Some({
            let mut ks = SmallVec::<[String; 2]>::new();
            ks.extend(
                keys.iter()
                    .map(|k| String::from_utf8_lossy(&session.public_key(k)).into_owned()),
            );
            ks
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{test_session, test_store};
    use std::collections::HashSet;

    /// Runs one op through its own transaction and commits if it mutates, then
    /// renders the reply (the unit-test equivalent of Go's `kvs.Update`/`Read`).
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
    /// task (needed for blocking-pop tests).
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

    /// Adds `score member` pairs via `ZADD`.
    async fn zadd_pairs(session: &Session, key: &[u8], pairs: &[(&str, f64)]) {
        let mut args: Vec<Bytes> = Vec::new();
        for (member, score) in pairs {
            args.push(Bytes::from(format!("{score}")));
            args.push(Bytes::from(member.to_string()));
        }
        exec(session, zadd(session, key, &args)).await;
    }

    fn expect_bulk(reply: &RespValue) -> &[u8] {
        match reply {
            RespValue::BulkString(Some(b)) => b,
            other => panic!("expected bulk, got {other:?}"),
        }
    }

    fn expect_array(reply: &RespValue) -> Vec<Vec<u8>> {
        match reply {
            RespValue::Array(Some(v)) => v
                .iter()
                .map(|e| match e {
                    RespValue::BulkString(Some(b)) => b.to_vec(),
                    other => panic!("expected bulk element, got {other:?}"),
                })
                .collect(),
            other => panic!("expected array, got {other:?}"),
        }
    }

    fn expect_error(reply: &RespValue) -> Vec<u8> {
        match reply {
            RespValue::Error(b) => b.to_vec(),
            other => panic!("expected error, got {other:?}"),
        }
    }

    // --- namespaced layout (RFC 0001) ---

    fn bs(parts: &[&str]) -> Vec<Bytes> {
        parts
            .iter()
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect()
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
            "a namespaced sorted set must answer exactly like a legacy one"
        );
        a
    }

    #[tokio::test]
    async fn namespaced_sorted_sets_behave_like_legacy_ones() {
        let (legacy, ns) = (test_session(), test_session());
        for s in [&legacy, &ns] {
            crate::testutil::exec(
                s,
                zadd(s, b"a", &bs(&["1", "a", "2", "b", "3", "c", "4", "d"])),
            )
            .await;
            crate::testutil::exec(s, zadd(s, b"b", &bs(&["10", "b", "20", "c", "30", "x"]))).await;
            crate::testutil::exec(s, zadd(s, b"d", &bs(&["5", "old"]))).await;
        }
        // New sorted sets are born namespaced; the twin is put back into the layout earlier releases wrote.
        for k in [&b"a"[..], b"b", b"d"] {
            crate::testutil::legacy_key(&legacy, k).await;
        }
        let (ns_b, ns_d) = (
            crate::testutil::namespace_of(&ns, b"b").await,
            crate::testutil::namespace_of(&ns, b"d").await,
        );

        // Reads.
        both(&legacy, &ns, |s| zcard(s, b"a")).await;
        both(&legacy, &ns, |s| zscore(s, b"a", b"c")).await;
        both(&legacy, &ns, |s| zscore(s, b"a", b"nope")).await;
        both(&legacy, &ns, |s| zmscore(s, b"a", &bs(&["a", "x", "d"]))).await;
        both(&legacy, &ns, |s| zrank(s, b"a", b"c")).await;
        both(&legacy, &ns, |s| zrevrank(s, b"a", b"c")).await;
        both(&legacy, &ns, |s| zrange(s, b"a", 0, -1, true)).await;
        both(&legacy, &ns, |s| zrevrange(s, b"a", 0, 1, true)).await;
        both(&legacy, &ns, |s| {
            zrangebyscore(s, b"a", "(1", "3", true, None)
        })
        .await;
        both(&legacy, &ns, |s| {
            zrevrangebyscore(s, b"a", "+inf", "-inf", false, Some((1, 2)))
        })
        .await;
        both(&legacy, &ns, |s| zcount(s, b"a", "2", "4")).await;
        both(&legacy, &ns, |s| zlexcount(s, b"a", "-", "+")).await;
        both(&legacy, &ns, |s| {
            zrangebylex(s, b"a", "-", "+", 0, 0, false)
        })
        .await;

        // Writes.
        both(&legacy, &ns, |s| {
            zadd(s, b"a", &bs(&["2.5", "bb", "9", "z"]))
        })
        .await;
        both(&legacy, &ns, |s| zadd(s, b"a", &bs(&["7", "a"]))).await; // update an existing score
        both(&legacy, &ns, |s| zincrby(s, b"a", 5.0, b"c")).await;
        both(&legacy, &ns, |s| zincrby(s, b"a", 1.0, b"brand-new")).await;
        both(&legacy, &ns, |s| zrem(s, b"a", &bs(&["d", "nope"]))).await;
        both(&legacy, &ns, |s| zrange(s, b"a", 0, -1, true)).await;
        both(&legacy, &ns, |s| zpopmin(s, b"a", Some(1))).await;
        both(&legacy, &ns, |s| zpopmax(s, b"a", Some(1))).await;
        both(&legacy, &ns, |s| zremrangebyscore(s, b"a", "-inf", "3")).await;
        both(&legacy, &ns, |s| zremrangebyrank(s, b"a", 0, 0)).await;
        both(&legacy, &ns, |s| zrange(s, b"a", 0, -1, true)).await;

        // Multi-key reads and stores, mixing namespaced and legacy operands.
        for s in [&legacy, &ns] {
            crate::testutil::exec(s, zadd(s, b"c", &bs(&["1", "x", "2", "y"]))).await;
            // stays legacy
        }
        both(&legacy, &ns, |s| {
            zunion(s, "SUM", &[], true, &bs(&["a", "b", "c"]))
        })
        .await;
        both(&legacy, &ns, |s| {
            zinter(s, "MAX", &[], true, &bs(&["b", "c"]))
        })
        .await;
        both(&legacy, &ns, |s| zdiff(s, true, &bs(&["b", "a"]))).await;
        both(&legacy, &ns, |s| {
            zunionstore(s, b"d", "SUM", &[], &bs(&["b", "c"]))
        })
        .await; // replaces a namespaced dest
        both(&legacy, &ns, |s| zrange(s, b"d", 0, -1, true)).await;
        assert_eq!(
            crate::testutil::entries_under(&ns, &ns_d).await,
            0,
            "the old destination's entries must be cleared"
        );
        assert_ne!(
            crate::testutil::namespace_of(&ns, b"d").await,
            ns_d,
            "a stored result is a new sorted set"
        );
        both(&legacy, &ns, |s| {
            zinterstore(s, b"d", "SUM", &[], &bs(&["b", "c"]))
        })
        .await;
        both(&legacy, &ns, |s| zdiffstore(s, b"d", &bs(&["b", "c"]))).await;
        both(&legacy, &ns, |s| zrangestore(s, b"d", b"b", 0, 1)).await;
        both(&legacy, &ns, |s| zrange(s, b"d", 0, -1, true)).await;

        // Nothing under the name-derived prefixes of namespaced sets; sentinels still flagged.
        for k in [&b"a"[..], b"b"] {
            assert_eq!(
                crate::testutil::entries_under(&ns, &ns.private_key(k)).await,
                0,
                "{}",
                String::from_utf8_lossy(k)
            );
            let meta = crate::testutil::stored_type_byte(&ns, &ns.public_key(k))
                .await
                .unwrap();
            assert_eq!(
                meta,
                TYPE_SORTED_SET | crate::common::namespace::NAMESPACE_FLAG
            );
        }

        // Emptying a namespaced set removes the sentinel and every entry.
        both(&legacy, &ns, |s| zremrangebyrank(s, b"b", 0, -1)).await;
        assert_eq!(
            crate::testutil::stored_type_byte(&ns, &ns.public_key(b"b")).await,
            None
        );
        assert_eq!(crate::testutil::entries_under(&ns, &ns_b).await, 0);
    }

    /// Every command that can create a sorted set gives it a namespace of its own.
    #[tokio::test]
    async fn every_command_that_creates_a_sorted_set_gives_it_a_namespace() {
        let s = test_session();
        crate::testutil::exec(&s, zadd(&s, b"src", &bs(&["1", "a", "2", "b"]))).await;
        crate::testutil::exec(&s, zincrby(&s, b"by_zincrby", 2.0, b"m")).await;
        crate::testutil::exec(&s, zunionstore(&s, b"by_union", "SUM", &[], &bs(&["src"]))).await;
        crate::testutil::exec(&s, zinterstore(&s, b"by_inter", "SUM", &[], &bs(&["src"]))).await;
        crate::testutil::exec(&s, zdiffstore(&s, b"by_diff", &bs(&["src"]))).await;
        crate::testutil::exec(&s, zrangestore(&s, b"by_rangestore", b"src", 0, -1)).await;

        let mut seen = std::collections::HashSet::new();
        for key in [
            "src",
            "by_zincrby",
            "by_union",
            "by_inter",
            "by_diff",
            "by_rangestore",
        ] {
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
    async fn recreating_a_sorted_set_does_not_resurrect_old_members() {
        let (s, clock) = crate::testutil::test_session_with_clock();
        crate::testutil::exec(&s, zadd(&s, b"z", &bs(&["1", "old"]))).await;
        crate::testutil::exec(&s, crate::keys::pexpire(&s, b"z", 5)).await;
        clock.advance(std::time::Duration::from_millis(10));
        crate::testutil::exec(&s, zadd(&s, b"z", &bs(&["2", "new"]))).await;
        assert_eq!(
            crate::testutil::exec(&s, zrange(&s, b"z", 0, -1, false)).await,
            RespValue::Array(Some(vec![RespValue::BulkString(Some(Bytes::from_static(
                b"new"
            )))]))
        );
    }

    #[tokio::test]
    async fn a_namespaced_sorted_set_keeps_its_ttl_and_serves_blocked_pops() {
        let s = test_session();
        crate::testutil::exec(&s, zadd(&s, b"a", &bs(&["1", "a"]))).await;
        crate::testutil::exec(&s, crate::keys::expire(&s, b"a", 100)).await;
        let ns_a = crate::testutil::namespace_of(&s, b"a").await;
        crate::testutil::exec(&s, zadd(&s, b"a", &bs(&["2", "b"]))).await;
        let ttl = crate::testutil::exec(&s, crate::keys::ttl(&s, b"a")).await;
        assert!(
            matches!(ttl, RespValue::Integer(n) if (90..=100).contains(&n)),
            "ttl was {ttl:?}"
        );

        // BZPOPMIN on a namespaced set pops from it.
        let reply = crate::testutil::exec(&s, bzpop(&s, &[&b"a"[..]], 1.0, true)).await;
        assert!(
            matches!(&reply, RespValue::Array(Some(v)) if v.len() == 3),
            "got {reply:?}"
        );
        assert_eq!(
            crate::testutil::entries_under(&s, &ns_a).await,
            2,
            "one member left: a score and a member entry"
        );
    }

    #[tokio::test]
    async fn score_priority_encoding_roundtrips_include_negatives_and_inf() {
        let vals = [
            0.0,
            -1.5,
            1.5,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e300,
            -1e-300,
        ];
        for v in vals {
            assert_eq!(decode_score(&encode_score(v)), v, "value {v}");
        }
        // Ascending encoded order matches ascending numeric order.
        let mut encoded: Vec<Vec<u8>> = vals.iter().map(|v| encode_score(*v)).collect();
        let mut sorted = vals.to_vec();
        encoded.sort();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        for (e, s) in encoded.iter().zip(&sorted) {
            assert_eq!(decode_score(e), *s);
        }
    }

    #[tokio::test]
    async fn zadd_new_key() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        assert_eq!(
            exec(&session, zcard(&session, b"z")).await,
            RespValue::Integer(3)
        );
        assert_eq!(
            expect_array(&exec(&session, zrange(&session, b"z", 0, -1, false)).await),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
        );
    }

    #[tokio::test]
    async fn zadd_updates_existing() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0)]).await;
        // Update b to a higher score; card unchanged.
        zadd_pairs(&session, b"z", &[("b", 5.0)]).await;
        assert_eq!(
            exec(&session, zcard(&session, b"z")).await,
            RespValue::Integer(2)
        );
        let all = expect_array(&exec(&session, zrange(&session, b"z", 0, -1, true)).await);
        assert_eq!(
            all,
            vec![b"a".to_vec(), b"1".to_vec(), b"b".to_vec(), b"5".to_vec()]
        );
    }

    #[tokio::test]
    async fn zadd_nx_does_not_update_existing() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0)]).await;
        let args = vec![
            Bytes::from_static(b"NX"),
            Bytes::from_static(b"10"),
            Bytes::from_static(b"a"),
            Bytes::from_static(b"7"),
            Bytes::from_static(b"c"),
        ];
        assert_eq!(
            exec(&session, zadd(&session, b"z", &args)).await,
            RespValue::Integer(1)
        );
        // a unchanged at 1.
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"a")).await),
            b"1"
        );
        // c added at 7.
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"c")).await),
            b"7"
        );
    }

    #[tokio::test]
    async fn zadd_xx_only_updates_existing() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0)]).await;
        let args = vec![
            Bytes::from_static(b"XX"),
            Bytes::from_static(b"10"),
            Bytes::from_static(b"a"),
            Bytes::from_static(b"7"),
            Bytes::from_static(b"new"),
        ];
        assert_eq!(
            exec(&session, zadd(&session, b"z", &args)).await,
            RespValue::Integer(0)
        );
        // a updated to 10.
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"a")).await),
            b"10"
        );
        // new not added.
        assert!(
            exec(&session, zscore(&session, b"z", b"new")).await == RespValue::BulkString(None)
        );
    }

    #[tokio::test]
    async fn zadd_ch_counts_changed() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0)]).await;
        let args = vec![
            Bytes::from_static(b"CH"),
            Bytes::from_static(b"10"),
            Bytes::from_static(b"a"),
            Bytes::from_static(b"11"),
            Bytes::from_static(b"d"),
        ];
        // Both a (changed) and d (added) -> 2 with CH, vs 1 without.
        assert_eq!(
            exec(&session, zadd(&session, b"z", &args)).await,
            RespValue::Integer(2)
        );
    }

    #[tokio::test]
    async fn zadd_gt_lt_take_effect() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 5.0)]).await;
        // GT: only applies when new score strictly greater.
        let gt_lower = vec![
            Bytes::from_static(b"GT"),
            Bytes::from_static(b"1"),
            Bytes::from_static(b"a"),
        ];
        assert_eq!(
            exec(&session, zadd(&session, b"z", &gt_lower)).await,
            RespValue::Integer(0)
        );
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"a")).await),
            b"5"
        );
        let gt_higher = vec![
            Bytes::from_static(b"GT"),
            Bytes::from_static(b"6"),
            Bytes::from_static(b"a"),
        ];
        assert_eq!(
            exec(&session, zadd(&session, b"z", &gt_higher)).await,
            RespValue::Integer(0)
        );
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"a")).await),
            b"6"
        );
        // LT: only applies when new score strictly lower.
        let lt_higher = vec![
            Bytes::from_static(b"LT"),
            Bytes::from_static(b"10"),
            Bytes::from_static(b"a"),
        ];
        assert_eq!(
            exec(&session, zadd(&session, b"z", &lt_higher)).await,
            RespValue::Integer(0)
        );
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"a")).await),
            b"6"
        );
        let lt_lower = vec![
            Bytes::from_static(b"LT"),
            Bytes::from_static(b"2"),
            Bytes::from_static(b"a"),
        ];
        exec(&session, zadd(&session, b"z", &lt_lower)).await;
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"a")).await),
            b"2"
        );
    }

    #[tokio::test]
    async fn zcard_missing_key_is_zero() {
        let session = test_session();
        assert_eq!(
            exec(&session, zcard(&session, b"nope")).await,
            RespValue::Integer(0)
        );
    }

    #[tokio::test]
    async fn zscore_missing_member_is_null() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0)]).await;
        assert!(exec(&session, zscore(&session, b"z", b"zz")).await == RespValue::BulkString(None));
        // Missing key entirely.
        assert!(
            exec(&session, zscore(&session, b"nope", b"a")).await == RespValue::BulkString(None)
        );
    }

    #[tokio::test]
    async fn zrem_removes_members() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        let removed = exec(
            &session,
            zrem(
                &session,
                b"z",
                &[
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"c"),
                    Bytes::from_static(b"missing"),
                ],
            ),
        )
        .await;
        assert_eq!(removed, RespValue::Integer(2));
        assert_eq!(
            exec(&session, zcard(&session, b"z")).await,
            RespValue::Integer(1)
        );
        assert_eq!(
            expect_array(&exec(&session, zrange(&session, b"z", 0, -1, false)).await),
            vec![b"b".to_vec()]
        );
    }

    #[tokio::test]
    async fn zrem_all_members_deletes_the_set() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0)]).await;
        let removed = exec(
            &session,
            zrem(
                &session,
                b"z",
                &[Bytes::from_static(b"a"), Bytes::from_static(b"b")],
            ),
        )
        .await;
        assert_eq!(removed, RespValue::Integer(2));
        assert_eq!(
            exec(&session, zcard(&session, b"z")).await,
            RespValue::Integer(0)
        );
        // Key should be fully gone.
        assert!(exec(&session, zscore(&session, b"z", b"a")).await == RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn zrange_by_rank_with_negative_indexes() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        assert_eq!(
            expect_array(&exec(&session, zrange(&session, b"z", 1, 2, false)).await),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(
            expect_array(&exec(&session, zrange(&session, b"z", -2, -1, false)).await),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        // Empty range.
        assert!(
            exec(&session, zrange(&session, b"z", 5, 10, false)).await
                == RespValue::Array(Some(vec![]))
        );
    }

    #[tokio::test]
    async fn zrange_with_scores() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0)]).await;
        assert_eq!(
            expect_array(&exec(&session, zrange(&session, b"z", 0, -1, true)).await),
            vec![b"a".to_vec(), b"1".to_vec(), b"b".to_vec(), b"2".to_vec()]
        );
    }

    #[tokio::test]
    async fn zrevrange_descending() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        assert_eq!(
            expect_array(&exec(&session, zrevrange(&session, b"z", 0, -1, false)).await),
            vec![b"c".to_vec(), b"b".to_vec(), b"a".to_vec()]
        );
    }

    #[tokio::test]
    async fn zrank_and_zrevrank() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        assert_eq!(
            exec(&session, zrank(&session, b"z", b"b")).await,
            RespValue::Integer(1)
        );
        assert_eq!(
            exec(&session, zrevrank(&session, b"z", b"b")).await,
            RespValue::Integer(1)
        );
        assert_eq!(
            exec(&session, zrank(&session, b"z", b"c")).await,
            RespValue::Integer(2)
        );
        assert_eq!(
            exec(&session, zrevrank(&session, b"z", b"c")).await,
            RespValue::Integer(0)
        );
        // Missing member -> null.
        assert!(exec(&session, zrank(&session, b"z", b"zz")).await == RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn test_zcount() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        assert_eq!(
            exec(&session, zcount(&session, b"z", "-inf", "+inf")).await,
            RespValue::Integer(3)
        );
        assert_eq!(
            exec(&session, zcount(&session, b"z", "2", "3")).await,
            RespValue::Integer(2)
        );
        assert_eq!(
            exec(&session, zcount(&session, b"z", "(2", "3")).await,
            RespValue::Integer(1)
        );
    }

    #[tokio::test]
    async fn zincrby_adds_and_increments() {
        let session = test_session();
        assert_eq!(
            expect_bulk(&exec(&session, zincrby(&session, b"z", 5.0, b"a")).await),
            b"5"
        );
        assert_eq!(
            expect_bulk(&exec(&session, zincrby(&session, b"z", 3.0, b"a")).await),
            b"8"
        );
        assert_eq!(
            exec(&session, zcard(&session, b"z")).await,
            RespValue::Integer(1)
        );
    }

    #[tokio::test]
    async fn test_zrangebyscore() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        let reply = exec(
            &session,
            zrangebyscore(&session, b"z", "2", "3", true, None),
        )
        .await;
        assert_eq!(
            expect_array(&reply),
            vec![b"b".to_vec(), b"2".to_vec(), b"c".to_vec(), b"3".to_vec()]
        );
        let reply = exec(
            &session,
            zrangebyscore(&session, b"z", "(2", "+inf", false, Some((0, 1))),
        )
        .await;
        assert_eq!(expect_array(&reply), vec![b"c".to_vec()]);
    }

    #[tokio::test]
    async fn zrangebylex_and_zlexcount() {
        let session = test_session();
        zadd_pairs(
            &session,
            b"z",
            &[("a", 1.0), ("b", 2.0), ("c", 3.0), ("d", 4.0)],
        )
        .await;
        assert_eq!(
            expect_array(&exec(&session, zrangebylex(&session, b"z", "-", "+", 0, 0, false)).await),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
        );
        assert_eq!(
            expect_array(
                &exec(
                    &session,
                    zrangebylex(&session, b"z", "[b", "(d", 0, 0, false)
                )
                .await
            ),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(
            exec(&session, zlexcount(&session, b"z", "-", "+")).await,
            RespValue::Integer(4)
        );
        assert_eq!(
            exec(&session, zlexcount(&session, b"z", "[b", "(d")).await,
            RespValue::Integer(2)
        );
    }

    #[tokio::test]
    async fn zremrange_by_rank_score_lex() {
        let session = test_session();
        zadd_pairs(
            &session,
            b"z",
            &[("a", 1.0), ("b", 2.0), ("c", 3.0), ("d", 4.0)],
        )
        .await;
        assert_eq!(
            exec(&session, zremrangebyrank(&session, b"z", 1, 2)).await,
            RespValue::Integer(2)
        );
        assert_eq!(
            expect_array(&exec(&session, zrange(&session, b"z", 0, -1, false)).await),
            vec![b"a".to_vec(), b"d".to_vec()]
        );
    }

    #[tokio::test]
    async fn zpopmin_and_max() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        let reply = exec(&session, zpopmin(&session, b"z", Some(2))).await;
        assert_eq!(
            expect_array(&reply),
            vec![b"a".to_vec(), b"1".to_vec(), b"b".to_vec(), b"2".to_vec()]
        );
        let reply = exec(&session, zpopmax(&session, b"z", Some(1))).await;
        assert_eq!(expect_array(&reply), vec![b"c".to_vec(), b"3".to_vec()]);
        assert_eq!(
            exec(&session, zcard(&session, b"z")).await,
            RespValue::Integer(0)
        );
    }

    #[tokio::test]
    async fn zmscore_returns_null_for_missing() {
        let session = test_session();
        zadd_pairs(&session, b"z", &[("a", 1.0), ("b", 2.0)]).await;
        let reply = exec(
            &session,
            zmscore(
                &session,
                b"z",
                &[
                    Bytes::from_static(b"a"),
                    Bytes::from_static(b"missing"),
                    Bytes::from_static(b"b"),
                ],
            ),
        )
        .await;
        match reply {
            RespValue::Array(Some(v)) => {
                assert_eq!(v.len(), 3);
                assert_eq!(
                    &v[0],
                    &RespValue::BulkString(Some(Bytes::from_static(b"1")))
                );
                assert_eq!(v[1], RespValue::BulkString(None));
                assert_eq!(
                    &v[2],
                    &RespValue::BulkString(Some(Bytes::from_static(b"2")))
                );
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn zunion_computes_union() {
        let session = test_session();
        zadd_pairs(&session, b"z1", &[("a", 1.0), ("b", 2.0)]).await;
        zadd_pairs(&session, b"z2", &[("b", 3.0), ("c", 4.0)]).await;
        let reply = exec(
            &session,
            zunion(
                &session,
                "sum",
                &[],
                false,
                &[Bytes::from_static(b"z1"), Bytes::from_static(b"z2")],
            ),
        )
        .await;
        let list = expect_array(&reply);
        let members: HashSet<Vec<u8>> = list.into_iter().collect();
        let expected: HashSet<Vec<u8>> = [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].into();
        assert_eq!(members, expected);
    }

    #[tokio::test]
    async fn zunionstore_writes_destination() {
        let session = test_session();
        zadd_pairs(&session, b"z1", &[("a", 1.0)]).await;
        zadd_pairs(&session, b"z2", &[("b", 2.0)]).await;
        assert_eq!(
            exec(
                &session,
                zunionstore(
                    &session,
                    b"dst",
                    "sum",
                    &[],
                    &[Bytes::from_static(b"z1"), Bytes::from_static(b"z2"),]
                ),
            )
            .await,
            RespValue::Integer(2)
        );
        assert_eq!(
            exec(&session, zcard(&session, b"dst")).await,
            RespValue::Integer(2)
        );
    }

    #[tokio::test]
    async fn zinter_computes_intersection() {
        let session = test_session();
        zadd_pairs(&session, b"z1", &[("a", 1.0), ("b", 2.0)]).await;
        zadd_pairs(&session, b"z2", &[("b", 3.0), ("c", 4.0)]).await;
        let reply = exec(
            &session,
            zinter(
                &session,
                "sum",
                &[],
                false,
                &[Bytes::from_static(b"z1"), Bytes::from_static(b"z2")],
            ),
        )
        .await;
        assert_eq!(expect_array(&reply), vec![b"b".to_vec()]);
    }

    #[tokio::test]
    async fn zdiff_computes_difference() {
        let session = test_session();
        zadd_pairs(&session, b"z1", &[("a", 1.0), ("b", 2.0)]).await;
        zadd_pairs(&session, b"z2", &[("b", 3.0)]).await;
        let reply = exec(
            &session,
            zdiff(
                &session,
                false,
                &[Bytes::from_static(b"z1"), Bytes::from_static(b"z2")],
            ),
        )
        .await;
        assert_eq!(expect_array(&reply), vec![b"a".to_vec()]);
    }

    #[tokio::test]
    async fn negative_and_inf_scores() {
        let session = test_session();
        zadd_pairs(
            &session,
            b"z",
            &[
                ("neg", -5.0),
                ("pos", 5.0),
                ("inf", f64::INFINITY),
                ("ninf", f64::NEG_INFINITY),
            ],
        )
        .await;
        let all = expect_array(&exec(&session, zrange(&session, b"z", 0, -1, false)).await);
        assert_eq!(
            all,
            vec![
                b"ninf".to_vec(),
                b"neg".to_vec(),
                b"pos".to_vec(),
                b"inf".to_vec()
            ]
        );
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"inf")).await),
            b"inf"
        );
        assert_eq!(
            expect_bulk(&exec(&session, zscore(&session, b"z", b"ninf")).await),
            b"-inf"
        );
    }

    #[tokio::test]
    async fn zrangestore_writes_range() {
        let session = test_session();
        zadd_pairs(&session, b"src", &[("a", 1.0), ("b", 2.0), ("c", 3.0)]).await;
        assert_eq!(
            exec(&session, zrangestore(&session, b"dst", b"src", 0, 1)).await,
            RespValue::Integer(2)
        );
        assert_eq!(
            expect_array(&exec(&session, zrange(&session, b"dst", 0, -1, false)).await),
            vec![b"a".to_vec(), b"b".to_vec()]
        );
    }

    #[tokio::test]
    async fn wrong_type_on_non_zset_key() {
        let session = test_session();
        // A plain string key set through the raw store, then touched by zset
        // reads/writes, should produce WRONGTYPE.
        crate::strings::set(&session, b"strkey", b"plainstring", None);
        let _ = exec(
            &session,
            crate::strings::set(&session, b"strkey", b"plainstring", None),
        )
        .await;

        for op in [
            zadd(
                &session,
                b"strkey",
                &[Bytes::from_static(b"1"), Bytes::from_static(b"m")],
            ),
            zcard(&session, b"strkey"),
            zrange(&session, b"strkey", 0, -1, false),
            zpopmin(&session, b"strkey", Some(1)),
        ] {
            let err = expect_error(&exec(&session, op).await);
            assert_eq!(
                err,
                b"WRONGTYPE Operation against a key holding the wrong kind of value"
            );
        }
    }

    #[tokio::test]
    async fn zadd_option_compat_errors() {
        let session = test_session();
        let incompatible = vec![
            Bytes::from_static(b"NX"),
            Bytes::from_static(b"XX"),
            Bytes::from_static(b"1"),
            Bytes::from_static(b"a"),
        ];
        let err = expect_error(&exec(&session, zadd(&session, b"z", &incompatible)).await);
        assert_eq!(
            err,
            b"ERR XX and NX, XX and GT/LT, NX and GT/LT options are not compatible"
        );
    }

    /// Runs a `BZPOPMIN`/`BZPOPMAX` reply and a subsequent `ZADD` on the same
    /// store+registry, verifying the write claims and serves the blocked
    /// waiter through the real async path (mirrors Go `TestBZPopMinServedBy*`).
    async fn serve_blocked_with_zadd(want_min: bool) {
        let store = test_store();
        let registry = Arc::new(WatchRegistry::new());
        let waiter = Session::new(store.clone(), registry.clone());
        let writer = Session::new(store, registry);

        let keys: Vec<&[u8]> = vec![b"bk"];
        let op = bzpop(&waiter, &keys, 2.0, want_min);
        let store_clone = waiter.store();
        let handle = tokio::spawn(exec_owned(op, store_clone));

        // Give the waiter time to register on the key before writing.
        tokio::time::sleep(Duration::from_millis(30)).await;

        // ZADD on the same key claims the blocked waiter inside its DbOp.
        let add = zadd(
            &writer,
            b"bk",
            &[Bytes::from_static(b"1"), Bytes::from_static(b"m")],
        );
        let store2 = writer.store();
        let tx = store2.begin(true, TxIsolation::Snapshot).await.expect("tx");
        let outcome = add.db_op.run(&*tx).await.expect("ZADD ok");
        tx.commit().await.expect("commit");
        add.wire_op.reply(Ok(outcome));

        let reply = handle.await.expect("task completed");
        match reply {
            RespValue::Array(Some(v)) => {
                assert_eq!(v.len(), 3);
                assert_eq!(
                    &v[0],
                    &RespValue::BulkString(Some(Bytes::from_static(b"bk")))
                );
                assert_eq!(
                    &v[1],
                    &RespValue::BulkString(Some(Bytes::from_static(b"m")))
                );
                assert_eq!(
                    &v[2],
                    &RespValue::BulkString(Some(Bytes::from_static(b"1")))
                );
            }
            other => panic!("expected array, got {other:?}"),
        }

        // The popped member must be gone from the set.
        assert_eq!(
            exec(&waiter, zcard(&waiter, b"bk")).await,
            RespValue::Integer(0)
        );
    }

    #[tokio::test]
    async fn bzpopmin_served_by_zadd() {
        serve_blocked_with_zadd(true).await;
    }

    #[tokio::test]
    async fn bzpopmax_served_by_zadd() {
        serve_blocked_with_zadd(false).await;
    }

    /// The member a `BZPOP*` reply carries, or `None` for a nil reply.
    fn bzpop_member(reply: &RespValue) -> Option<Vec<u8>> {
        match reply {
            RespValue::Array(Some(v)) => Some(expect_bulk(&v[1]).to_vec()),
            RespValue::BulkString(None) => None,
            other => panic!("expected a BZPOP reply, got {other:?}"),
        }
    }

    /// Waits for a blocked pop well within its own timeout, so a waiter that
    /// slept through a write fails the test instead of returning nil late.
    async fn served_promptly(handle: tokio::task::JoinHandle<RespValue>) -> RespValue {
        tokio::time::timeout(Duration::from_millis(1500), handle)
            .await
            .expect("blocked pop slept through a committed write")
            .expect("task completed")
    }

    /// Issue #290: a `ZADD` whose DbOp ran before the `BZPOPMIN` registered,
    /// but whose commit landed after the `BZPOPMIN` read the empty key. The
    /// `ZADD` claimed nobody, so only its post-commit notification can wake
    /// the waiter.
    #[tokio::test]
    async fn bzpop_served_by_zadd_committing_after_it_blocked() {
        let store = test_store();
        let registry = Arc::new(WatchRegistry::new());
        let waiter = Session::new(store.clone(), registry.clone());
        let writer = Session::new(store.clone(), registry);

        let add = zadd(
            &writer,
            b"bk",
            &[Bytes::from_static(b"1"), Bytes::from_static(b"m")],
        );
        let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
        let outcome = add.db_op.run(&*tx).await.expect("ZADD ok");

        let keys: Vec<&[u8]> = vec![b"bk"];
        let handle = tokio::spawn(exec_owned(bzpop(&waiter, &keys, 5.0, true), store.clone()));
        // Let the waiter read the (still empty) key and park.
        tokio::time::sleep(Duration::from_millis(30)).await;

        tx.commit().await.expect("commit");
        add.wire_op.reply(Ok(outcome));

        let reply = served_promptly(handle).await;
        assert_eq!(bzpop_member(&reply), Some(b"m".to_vec()));
        assert_eq!(
            exec(&waiter, zcard(&waiter, b"bk")).await,
            RespValue::Integer(0)
        );
    }

    /// A `ZADD` of two members serves two blocked clients: the first by its
    /// claim, the second through the notification.
    #[tokio::test]
    async fn zadd_of_two_members_serves_two_blocked_pops() {
        let store = test_store();
        let registry = Arc::new(WatchRegistry::new());
        let first = Session::new(store.clone(), registry.clone());
        let second = Session::new(store.clone(), registry.clone());
        let writer = Session::new(store.clone(), registry);

        let keys: Vec<&[u8]> = vec![b"bk"];
        let h1 = tokio::spawn(exec_owned(bzpop(&first, &keys, 5.0, true), store.clone()));
        tokio::time::sleep(Duration::from_millis(30)).await;
        let h2 = tokio::spawn(exec_owned(bzpop(&second, &keys, 5.0, true), store.clone()));
        tokio::time::sleep(Duration::from_millis(30)).await;

        zadd_pairs(&writer, b"bk", &[("a", 1.0), ("b", 2.0)]).await;

        // The longest-waiting client gets the lowest score.
        let r1 = served_promptly(h1).await;
        let r2 = served_promptly(h2).await;
        assert_eq!(bzpop_member(&r1), Some(b"a".to_vec()));
        assert_eq!(bzpop_member(&r2), Some(b"b".to_vec()));
        assert_eq!(
            exec(&writer, zcard(&writer, b"bk")).await,
            RespValue::Integer(0)
        );
    }

    /// A `ZADD` claims the waiter and then fails to commit, while another
    /// `ZADD` commits a member in between. Released, the waiter must pop that
    /// member rather than sleep on it.
    #[tokio::test]
    async fn released_claim_makes_blocked_pop_read_again() {
        let store = test_store();
        let registry = Arc::new(WatchRegistry::new());
        let waiter = Session::new(store.clone(), registry.clone());
        let writer = Session::new(store.clone(), registry);

        let keys: Vec<&[u8]> = vec![b"bk"];
        let handle = tokio::spawn(exec_owned(bzpop(&waiter, &keys, 5.0, true), store.clone()));
        tokio::time::sleep(Duration::from_millis(30)).await;

        // The failing writer claims the waiter inside its DbOp ...
        let failing = zadd(
            &writer,
            b"bk",
            &[Bytes::from_static(b"1"), Bytes::from_static(b"lost")],
        );
        let failing_tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
        let failing_outcome = failing.db_op.run(&*failing_tx).await.expect("ZADD ok");

        // ... another commits a member, finding no waiter to claim ...
        zadd_pairs(&writer, b"bk", &[("kept", 2.0)]).await;

        // ... and the first never commits.
        failing_tx.discard();
        failing.db_op.release_claims(&failing_outcome);

        let reply = served_promptly(handle).await;
        assert_eq!(bzpop_member(&reply), Some(b"kept".to_vec()));
        assert_eq!(
            exec(&waiter, zcard(&waiter, b"bk")).await,
            RespValue::Integer(0)
        );
    }

    #[tokio::test]
    async fn bzpop_immediate_pop_when_data_exists() {
        let session = test_session();
        zadd_pairs(&session, b"bk", &[("a", 1.0), ("b", 2.0)]).await;
        let key: Vec<&[u8]> = vec![b"bk"];
        let reply = exec(&session, bzpop(&session, &key, 1.0, false)).await;
        match reply {
            RespValue::Array(Some(v)) => {
                assert_eq!(v.len(), 3);
                assert_eq!(
                    &v[0],
                    &RespValue::BulkString(Some(Bytes::from_static(b"bk")))
                );
                // BZPOPMAX pops the highest score member.
                assert_eq!(
                    &v[1],
                    &RespValue::BulkString(Some(Bytes::from_static(b"b")))
                );
                assert_eq!(
                    &v[2],
                    &RespValue::BulkString(Some(Bytes::from_static(b"2")))
                );
            }
            other => panic!("expected array, got {other:?}"),
        }
        assert_eq!(
            exec(&session, zcard(&session, b"bk")).await,
            RespValue::Integer(1)
        );
    }

    #[tokio::test]
    async fn bzpop_timeout_returns_null() {
        let session = test_session();
        let key: Vec<&[u8]> = vec![b"nothing"];
        let reply = exec(&session, bzpop(&session, &key, 0.05, true)).await;
        assert_eq!(reply, RespValue::BulkString(None));
    }

    #[tokio::test]
    async fn bzpop_non_blocking_degrades_to_immediate_in_multi() {
        // In a MULTI/script context should_block() is false, so BZPOP* must not
        // block; it replies null immediately.
        let mut session = test_session();
        session.enter_multi();
        let key: Vec<&[u8]> = vec![b"bk"];
        let reply = exec(&session, bzpop(&session, &key, 0.0, true)).await;
        assert_eq!(reply, RespValue::BulkString(None));
    }

    // --- bounded range reads (#215) ---

    /// Every member in score order, read the old way: the oracle for the
    /// bounded reads.
    async fn oracle(session: &Session, key: &[u8]) -> Vec<(Vec<u8>, f64)> {
        let tx = session
            .store()
            .begin(false, TxIsolation::Snapshot)
            .await
            .expect("tx");
        load_all_members(&*tx, &NodeRef::new(session, key))
            .await
            .expect("load")
            .into_iter()
            .map(|e| (e.member, e.score))
            .collect()
    }

    fn flat(entries: &[(Vec<u8>, f64)], with_scores: bool) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for (m, s) in entries {
            out.push(m.clone());
            if with_scores {
                out.push(format_f64(*s).into_bytes());
            }
        }
        out
    }

    fn model_rank(model: &[(Vec<u8>, f64)], start: i64, stop: i64) -> Vec<(Vec<u8>, f64)> {
        match range_indexes(model.len(), start, stop) {
            Some((lo, hi)) => model[lo..=hi].to_vec(),
            None => Vec::new(),
        }
    }

    /// The old `ZRANGEBYSCORE` semantics: filter everything, reverse, then
    /// apply `LIMIT`.
    fn model_score(
        model: &[(Vec<u8>, f64)],
        min: &str,
        max: &str,
        reverse: bool,
        limit: Option<(i64, i64)>,
    ) -> Vec<(Vec<u8>, f64)> {
        let min = parse_float_bound(min).unwrap();
        let max = parse_float_bound(max).unwrap();
        let mut out: Vec<_> = model
            .iter()
            .filter(|(_, s)| score_in_range(*s, min, max))
            .cloned()
            .collect();
        if reverse {
            out.reverse();
        }
        if let Some((offset, count)) = limit {
            if offset < 0 || offset >= out.len() as i64 {
                return Vec::new();
            }
            out = out.split_off(offset as usize);
            if count >= 0 && (count as usize) < out.len() {
                out.truncate(count as usize);
            }
        }
        out
    }

    /// A small deterministic generator, so a failure replays exactly.
    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, n: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((self.0 >> 33) % n as u64) as usize
        }
        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len())]
        }
    }

    #[tokio::test]
    async fn bounded_range_ops_match_a_full_read_on_fjall() {
        bounded_range_ops_match_a_full_read(test_session).await;
    }

    #[tokio::test]
    async fn bounded_range_ops_match_a_full_read_on_slatedb() {
        let mut stores = Vec::new();
        for _ in 0..40 {
            let store: Arc<dyn RedisStore> =
                Arc::new(kv::slate::SlateDb::in_memory().await.expect("slate"));
            stores.push(store);
        }
        bounded_range_ops_match_a_full_read(move || {
            Session::new(
                stores.pop().expect("one store per round"),
                Arc::new(WatchRegistry::new()),
            )
        })
        .await;
    }

    /// Every bounded read and removal answers exactly as the full read did,
    /// on random sets with duplicate scores, signed zeros and infinities.
    /// SlateDB, unlike Fjall, refuses an empty key range, so both run.
    async fn bounded_range_ops_match_a_full_read(mut new_session: impl FnMut() -> Session) {
        const SCORES: &[&str] = &[
            "-inf", "-2.5", "-1", "-0", "0", "1", "1", "2", "3.5", "+inf",
        ];
        const BOUNDS: &[&str] = &[
            "-inf", "+inf", "-2.5", "(-2.5", "-1", "(-1", "-0", "(-0", "0", "(0", "1", "(1", "1.5",
            "2", "(2", "3.5", "(3.5",
        ];
        const INDEXES: &[i64] = &[0, 1, 2, 3, 5, 8, 20, -1, -2, -3, -5, -20];
        const LIMITS: &[i64] = &[-1, 0, 1, 2, 3, 7, 30];
        let mut rng = Lcg(215);
        for round in 0..40 {
            let session = new_session();
            let key = b"z";
            for _ in 0..rng.below(25) {
                let member = format!("m{}", rng.below(18));
                let score = *rng.pick(SCORES);
                exec(&session, zadd(&session, key, &bs(&[score, &member]))).await;
            }
            for step in 0..60 {
                let model = oracle(&session, key).await;
                let ctx = format!("round {round} step {step}, set {model:?}");
                match rng.below(8) {
                    0 | 1 => {
                        let (start, stop) = (*rng.pick(INDEXES), *rng.pick(INDEXES));
                        let ws = rng.below(2) == 0;
                        let want = model_rank(&model, start, stop);
                        let got = expect_array(
                            &exec(&session, zrange(&session, key, start, stop, ws)).await,
                        );
                        assert_eq!(got, flat(&want, ws), "ZRANGE {start} {stop}, {ctx}");
                        let mut rev = model.clone();
                        rev.reverse();
                        let want = model_rank(&rev, start, stop);
                        let got = expect_array(
                            &exec(&session, zrevrange(&session, key, start, stop, ws)).await,
                        );
                        assert_eq!(got, flat(&want, ws), "ZREVRANGE {start} {stop}, {ctx}");
                    }
                    2 | 3 => {
                        let (min, max) = (*rng.pick(BOUNDS), *rng.pick(BOUNDS));
                        let ws = rng.below(2) == 0;
                        let limit =
                            (rng.below(2) == 0).then(|| (*rng.pick(LIMITS), *rng.pick(LIMITS)));
                        let want = model_score(&model, min, max, false, limit);
                        let got = expect_array(
                            &exec(&session, zrangebyscore(&session, key, min, max, ws, limit))
                                .await,
                        );
                        assert_eq!(
                            got,
                            flat(&want, ws),
                            "ZRANGEBYSCORE {min} {max} {limit:?}, {ctx}"
                        );
                        let want = model_score(&model, min, max, true, limit);
                        let got = expect_array(
                            &exec(
                                &session,
                                zrevrangebyscore(&session, key, max, min, ws, limit),
                            )
                            .await,
                        );
                        assert_eq!(
                            got,
                            flat(&want, ws),
                            "ZREVRANGEBYSCORE {max} {min} {limit:?}, {ctx}"
                        );
                        let want = model_score(&model, min, max, false, None).len() as i64;
                        let got = exec(&session, zcount(&session, key, min, max)).await;
                        assert_eq!(got, RespValue::Integer(want), "ZCOUNT {min} {max}, {ctx}");
                    }
                    4 => {
                        let (start, stop) = (*rng.pick(INDEXES), *rng.pick(INDEXES));
                        let gone = model_rank(&model, start, stop);
                        let got = exec(&session, zremrangebyrank(&session, key, start, stop)).await;
                        assert_eq!(
                            got,
                            RespValue::Integer(gone.len() as i64),
                            "ZREMRANGEBYRANK {start} {stop}, {ctx}"
                        );
                        let left: Vec<_> = model
                            .iter()
                            .filter(|e| !gone.contains(e))
                            .cloned()
                            .collect();
                        assert_eq!(
                            oracle(&session, key).await,
                            left,
                            "after ZREMRANGEBYRANK, {ctx}"
                        );
                    }
                    5 => {
                        let (min, max) = (*rng.pick(BOUNDS), *rng.pick(BOUNDS));
                        let gone = model_score(&model, min, max, false, None);
                        let got = exec(&session, zremrangebyscore(&session, key, min, max)).await;
                        assert_eq!(
                            got,
                            RespValue::Integer(gone.len() as i64),
                            "ZREMRANGEBYSCORE {min} {max}, {ctx}"
                        );
                        let left: Vec<_> = model
                            .iter()
                            .filter(|e| !gone.contains(e))
                            .cloned()
                            .collect();
                        assert_eq!(
                            oracle(&session, key).await,
                            left,
                            "after ZREMRANGEBYSCORE, {ctx}"
                        );
                    }
                    6 => {
                        let count = rng.below(4);
                        let min = rng.below(2) == 0;
                        let n = count.min(model.len());
                        let (gone, left) = if min {
                            (model[..n].to_vec(), model[n..].to_vec())
                        } else {
                            // Highest score first, the order ZPOPMAX pops in.
                            let mut gone = model[model.len() - n..].to_vec();
                            gone.reverse();
                            (gone, model[..model.len() - n].to_vec())
                        };
                        let op = if min {
                            zpopmin(&session, key, Some(count))
                        } else {
                            zpopmax(&session, key, Some(count))
                        };
                        let got = expect_array(&exec(&session, op).await);
                        assert_eq!(
                            got,
                            flat(&gone, true),
                            "ZPOP{} {count}, {ctx}",
                            if min { "MIN" } else { "MAX" }
                        );
                        assert_eq!(oracle(&session, key).await, left, "after ZPOP, {ctx}");
                    }
                    _ => {
                        let (start, stop) = (*rng.pick(INDEXES), *rng.pick(INDEXES));
                        let want = model_rank(&model, start, stop);
                        let got =
                            exec(&session, zrangestore(&session, b"dst", key, start, stop)).await;
                        assert_eq!(
                            got,
                            RespValue::Integer(want.len() as i64),
                            "ZRANGESTORE {start} {stop}, {ctx}"
                        );
                        assert_eq!(
                            oracle(&session, b"dst").await,
                            want,
                            "ZRANGESTORE dst, {ctx}"
                        );
                    }
                }
                let card = exec(&session, zcard(&session, key)).await;
                assert_eq!(
                    card,
                    RespValue::Integer(oracle(&session, key).await.len() as i64),
                    "ZCARD, {ctx}"
                );
                if rng.below(4) == 0 {
                    let member = format!("m{}", rng.below(18));
                    let score = *rng.pick(SCORES);
                    exec(&session, zadd(&session, key, &bs(&[score, &member]))).await;
                }
            }
        }
    }

    /// `pop_one_min`/`pop_one_max` (the `BZPOP*` and `ZADD` wake-up paths)
    /// take the lowest and highest entries.
    #[tokio::test]
    async fn pop_one_takes_the_ends() {
        let session = test_session();
        zadd_pairs(
            &session,
            b"z",
            &[("a", 1.0), ("b", 1.0), ("c", 2.0), ("d", 3.0)],
        )
        .await;
        let store = session.store();
        let tx = store.begin(true, TxIsolation::Snapshot).await.expect("tx");
        let node = NodeRef::new(&session, b"z");
        let min = pop_one_min(&*tx, &node).await.unwrap().unwrap();
        let max = pop_one_max(&*tx, &node).await.unwrap().unwrap();
        tx.commit().await.expect("commit");
        assert_eq!((min.member.as_slice(), min.score), (&b"a"[..], 1.0));
        assert_eq!((max.member.as_slice(), max.score), (&b"d"[..], 3.0));
        assert_eq!(
            oracle(&session, b"z").await,
            vec![(b"b".to_vec(), 1.0), (b"c".to_vec(), 2.0)]
        );
        assert_eq!(
            exec(&session, zcard(&session, b"z")).await,
            RespValue::Integer(2)
        );
    }
}
