//! RESP (REdis Serialization Protocol) wire-format decoding.
//!
//! Implements [`Decoder`] so that a Tokio [`FramedRead`] can turn a raw
//! stream of bytes from a client socket into a stream of [`RespValue`]s.
//!
//! Design notes, in contrast to typical tutorial implementations:
//!
//! * Bulk strings are **binary-safe**: they are carried as [`Bytes`], not
//!   `String`, so payloads that are not valid UTF-8 (protobuf blobs, digests,
//!   serialized objects) round-trip byte-for-byte.
//! * **Client-declared lengths are bounded** the moment they are parsed:
//!   [`RespDecoder::max_bulk_len`] and [`RespDecoder::max_array_len`] reject
//!   absurd declared sizes before any allocation or waiting happens (the
//!   proto-max-bulk-len equivalent of Redis's `PROTO_MAX_BULK_LEN` and
//!   `PROTO_MAX_MULTIBULK_LEN`).
//! * The decoder is **stateful** (a stack of in-progress aggregates) and never
//!   clones the input buffer to peek: lines are located with an immutable
//!   slice scan and consumed with `split_to`, and bulk-string payloads are
//!   zero-copy views over the receive buffer (`split_to(...).truncate(...)
//!   .freeze()`).
//!
//! A command arrives as an array of bulk strings, e.g. `*3\r\n$3\r\nSET\r\n
//! $3\r\nfoo\r\n$3\r\nbar\r\n` decodes to
//! `RespValue::Array(Some([BulkString(SET), BulkString(foo),
//! BulkString(bar)]))`.
//!
//! A decoder built with [`RespDecoder::for_requests`] also accepts Redis's
//! **inline** commands, the plain-text form `PING\r\n` that `redis-cli
//! --pipe` and `redis-benchmark` send (see [`split_inline_args`]).

use bytes::{Buf, Bytes, BytesMut};
use thiserror::Error;
use tokio_util::codec::{Decoder, Encoder};

/// Default maximum length of a bulk string (128 MiB, matching Redis's
/// `PROTO_MAX_BULK_LEN`).
pub const DEFAULT_MAX_BULK_LEN: usize = 128 * 1024 * 1024;
/// Default maximum number of elements in an array (matching Redis's
/// `PROTO_MAX_MULTIBULK_LEN`).
pub const DEFAULT_MAX_ARRAY_LEN: usize = 1024 * 1024;
/// Default maximum nesting depth for arrays.
pub const DEFAULT_MAX_DEPTH: usize = 64;
/// Longest inline command line accepted, matching Valkey's
/// `PROTO_INLINE_MAX_SIZE` (64 KiB).
pub const MAX_INLINE_LEN: usize = 64 * 1024;

/// Error produced while decoding RESP data. Used as the [`Decoder::Error`]
/// type; a protocol violation aborts the connection, matching how a real
/// Redis server responds to malformed input.
#[derive(Debug, Error)]
pub enum RespError {
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
}

impl RespError {
    fn protocol(msg: impl Into<String>) -> Self {
        RespError::Protocol(msg.into())
    }
}

/// A decoded RESP value. Bulk strings and simple strings are binary-safe
/// ([`Bytes`]).
#[derive(Debug, Clone, PartialEq)]
pub enum RespValue {
    SimpleString(Bytes),
    Error(Bytes),
    Integer(i64),
    /// `None` represents the null bulk string (`$-1\r\n`).
    BulkString(Option<Bytes>),
    /// `None` represents the null array (`*-1\r\n`).
    Array(Option<Vec<RespValue>>),
    /// RESP3 null (`_\r\n`). Renders as `$-1` on a RESP2 connection.
    Null,
    /// RESP3 boolean. Renders as `:1` / `:0` on a RESP2 connection.
    Boolean(bool),
    /// RESP3 double. Renders as a bulk string (via [`format_f64`]) on a RESP2
    /// connection.
    Double(f64),
    /// RESP3 map. Renders as a flat array of `2n` elements on a RESP2
    /// connection.
    Map(Vec<(RespValue, RespValue)>),
    /// RESP3 set. Renders as an array on a RESP2 connection.
    Set(Vec<RespValue>),
    /// RESP3 out-of-band push. Renders as an array on a RESP2 connection.
    Push(Vec<RespValue>),
    /// An array of two-element arrays in RESP3 (`ZRANGE ... WITHSCORES`,
    /// `HRANDFIELD ... WITHVALUES`), which RESP2 flattens to `2n` elements.
    /// Encode-only: a decoder sees it as an array of arrays.
    Pairs(Vec<(RespValue, RespValue)>),
    /// A RESP3 map whose RESP2 form is an array of `[key, value]` arrays
    /// rather than a flat list (`XREAD`). Encode-only, like [`Pairs`].
    ///
    /// [`Pairs`]: RespValue::Pairs
    NestedMap(Vec<(RespValue, RespValue)>),
}

/// The wire protocol a connection speaks. RESP2 is the default; a connection
/// opts into RESP3 with `HELLO 3`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Protocol {
    #[default]
    Resp2,
    Resp3,
}

/// The kind of aggregate a [`AggFrame`] is collecting elements for.
#[derive(Clone, Copy)]
enum AggKind {
    Array,
    Map,
    Set,
    Push,
}

/// A frame currently being assembled: an aggregate waiting for its remaining
/// elements. Maps count `2n` children (key, value, key, value, ...) and pair
/// them up on completion.
struct AggFrame {
    kind: AggKind,
    remaining: usize,
    elements: Vec<RespValue>,
}

impl AggFrame {
    fn finish(self) -> RespValue {
        match self.kind {
            AggKind::Array => RespValue::Array(Some(self.elements)),
            AggKind::Set => RespValue::Set(self.elements),
            AggKind::Push => RespValue::Push(self.elements),
            AggKind::Map => {
                let mut pairs = Vec::with_capacity(self.elements.len() / 2);
                let mut it = self.elements.into_iter();
                while let (Some(k), Some(v)) = (it.next(), it.next()) {
                    pairs.push((k, v));
                }
                RespValue::Map(pairs)
            }
        }
    }
}

/// A Tokio codec that frames incoming bytes into [`RespValue`]s.
///
/// The decoder is stateful across calls: once it has seen a bulk-string
/// header or an aggregate header it remembers it, so a frame split across
/// many socket reads is assembled without re-scanning the header.
///
/// As an [`Encoder`] it renders replies for the connection's [`Protocol`].
pub struct RespDecoder {
    max_bulk_len: usize,
    max_array_len: usize,
    max_depth: usize,
    /// In-progress aggregates; the last entry is the innermost one being
    /// filled with elements.
    stack: Vec<AggFrame>,
    /// Length of the bulk-string payload currently awaited, if any.
    pending_bulk_len: Option<usize>,
    /// Protocol used when encoding replies.
    protocol: Protocol,
    /// Whether a top-level frame that doesn't start with `*` is read as an
    /// inline command. Only a server reading requests wants this.
    inline_requests: bool,
}

impl RespDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a decoder with explicit limits. Declared bulk-string and
    /// array lengths above these are rejected with a protocol error.
    pub fn with_limits(max_bulk_len: usize, max_array_len: usize, max_depth: usize) -> Self {
        Self {
            max_bulk_len,
            max_array_len,
            max_depth,
            stack: Vec::new(),
            pending_bulk_len: None,
            protocol: Protocol::Resp2,
            inline_requests: false,
        }
    }

    /// A decoder for a server reading client requests. As in Valkey, a
    /// request that doesn't start with `*` is an inline command: one line,
    /// split into arguments by [`split_inline_args`], and decoded as the
    /// array of bulk strings the same command would have been sent as.
    pub fn for_requests() -> Self {
        Self {
            inline_requests: true,
            ..Self::default()
        }
    }

    /// Sets the protocol replies are encoded for. Only affects values encoded
    /// after this call; bytes already written are never re-encoded.
    pub fn set_protocol(&mut self, protocol: Protocol) {
        self.protocol = protocol;
    }

    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    pub fn max_bulk_len(&self) -> usize {
        self.max_bulk_len
    }

    pub fn max_array_len(&self) -> usize {
        self.max_array_len
    }

    pub fn max_depth(&self) -> usize {
        self.max_depth
    }

    /// Routes a completed value to the innermost open aggregate, or returns
    /// it directly when it is a top-level value. When a completed aggregate
    /// closes its parent, the cascade continues.
    fn deliver(&mut self, value: RespValue) -> Option<RespValue> {
        if self.stack.is_empty() {
            return Some(value);
        }
        let top = self.stack.last_mut().expect("stack is not empty");
        top.elements.push(value);
        top.remaining -= 1;
        while self.stack.last().is_some_and(|f| f.remaining == 0) {
            let frame = self.stack.pop().expect("stack is not empty");
            let done = frame.finish();
            if self.stack.is_empty() {
                return Some(done);
            }
            let top = self.stack.last_mut().expect("stack is not empty");
            top.elements.push(done);
            top.remaining -= 1;
        }
        None
    }
}

impl RespDecoder {
    /// Starts an aggregate of `len` elements (`len` pairs for a map). Empty
    /// aggregates complete immediately and are delivered; otherwise a frame
    /// is pushed and `None` is returned. The declared length and nesting
    /// depth are checked against the configured limits first.
    fn open_aggregate(
        &mut self,
        kind: AggKind,
        len: usize,
    ) -> Result<Option<RespValue>, RespError> {
        if len > self.max_array_len {
            return Err(RespError::protocol(format!(
                "array length {len} exceeds configured maximum {}",
                self.max_array_len
            )));
        }
        let children = match kind {
            AggKind::Map => len * 2,
            _ => len,
        };
        if children == 0 {
            let empty = AggFrame {
                kind,
                remaining: 0,
                elements: Vec::new(),
            };
            return Ok(self.deliver(empty.finish()));
        }
        if self.stack.len() >= self.max_depth {
            return Err(RespError::protocol("maximum array nesting depth exceeded"));
        }
        self.stack.push(AggFrame {
            kind,
            remaining: children,
            elements: Vec::new(),
        });
        Ok(None)
    }
}

impl Default for RespDecoder {
    fn default() -> Self {
        Self::with_limits(
            DEFAULT_MAX_BULK_LEN,
            DEFAULT_MAX_ARRAY_LEN,
            DEFAULT_MAX_DEPTH,
        )
    }
}

impl Decoder for RespDecoder {
    type Item = RespValue;
    type Error = RespError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        loop {
            // Finish a bulk string whose header was already consumed.
            if let Some(len) = self.pending_bulk_len.take() {
                if src.len() < len + 2 {
                    self.pending_bulk_len = Some(len);
                    return Ok(None);
                }
                if !src[len..len + 2].starts_with(b"\r\n") {
                    return Err(RespError::protocol(
                        "bulk string payload not followed by CRLF",
                    ));
                }
                let mut payload = src.split_to(len + 2);
                payload.truncate(len);
                if let Some(v) = self.deliver(RespValue::BulkString(Some(payload.freeze()))) {
                    return Ok(Some(v));
                }
                continue;
            }

            if src.is_empty() {
                return Ok(None);
            }

            if self.inline_requests && self.stack.is_empty() && src[0] != b'*' {
                let Some(nl) = src.iter().position(|&b| b == b'\n') else {
                    if src.len() > MAX_INLINE_LEN {
                        return Err(RespError::protocol("too big inline request"));
                    }
                    return Ok(None);
                };
                if nl > MAX_INLINE_LEN {
                    return Err(RespError::protocol("too big inline request"));
                }
                let line = src.split_to(nl + 1);
                let line = &line[..nl];
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                let args = split_inline_args(line)
                    .ok_or_else(|| RespError::protocol("unbalanced quotes in request"))?;
                // Valkey skips a blank line without replying.
                if args.is_empty() {
                    continue;
                }
                let args = args
                    .into_iter()
                    .map(|a| RespValue::BulkString(Some(Bytes::from(a))))
                    .collect();
                return Ok(Some(RespValue::Array(Some(args))));
            }

            match src[0] {
                b'+' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let value = RespValue::SimpleString(Bytes::copy_from_slice(&src[1..1 + clen]));
                    src.advance(consumed);
                    if let Some(v) = self.deliver(value) {
                        return Ok(Some(v));
                    }
                }
                b'-' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let value = RespValue::Error(Bytes::copy_from_slice(&src[1..1 + clen]));
                    src.advance(consumed);
                    if let Some(v) = self.deliver(value) {
                        return Ok(Some(v));
                    }
                }
                b':' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let integer = parse_int(&src[1..1 + clen])?;
                    src.advance(consumed);
                    if let Some(v) = self.deliver(RespValue::Integer(integer)) {
                        return Ok(Some(v));
                    }
                }
                b'$' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let declared = parse_int(&src[1..1 + clen])?;
                    src.advance(consumed);
                    if declared < -1 {
                        return Err(RespError::protocol(format!(
                            "invalid bulk string length {declared}"
                        )));
                    }
                    if declared == -1 {
                        if let Some(v) = self.deliver(RespValue::BulkString(None)) {
                            return Ok(Some(v));
                        }
                        continue;
                    }
                    let len = declared as usize;
                    if len > self.max_bulk_len {
                        return Err(RespError::protocol(format!(
                            "bulk string length {len} exceeds configured maximum {}",
                            self.max_bulk_len
                        )));
                    }
                    self.pending_bulk_len = Some(len);
                    continue;
                }
                b'*' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let declared = parse_int(&src[1..1 + clen])?;
                    src.advance(consumed);
                    if declared < -1 {
                        return Err(RespError::protocol(format!(
                            "invalid array length {declared}"
                        )));
                    }
                    if declared == -1 {
                        if let Some(v) = self.deliver(RespValue::Array(None)) {
                            return Ok(Some(v));
                        }
                        continue;
                    }
                    if let Some(v) = self.open_aggregate(AggKind::Array, declared as usize)? {
                        return Ok(Some(v));
                    }
                }
                b @ (b'%' | b'~' | b'>') => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let declared = parse_int(&src[1..1 + clen])?;
                    src.advance(consumed);
                    // Only arrays have a null form; RESP3 nulls are `_`.
                    if declared < 0 {
                        return Err(RespError::protocol(format!(
                            "invalid aggregate length {declared}"
                        )));
                    }
                    let kind = match b {
                        b'%' => AggKind::Map,
                        b'~' => AggKind::Set,
                        _ => AggKind::Push,
                    };
                    if let Some(v) = self.open_aggregate(kind, declared as usize)? {
                        return Ok(Some(v));
                    }
                }
                b'_' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    if clen != 0 {
                        return Err(RespError::protocol("invalid null: unexpected payload"));
                    }
                    src.advance(consumed);
                    if let Some(v) = self.deliver(RespValue::Null) {
                        return Ok(Some(v));
                    }
                }
                b'#' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let value = match &src[1..1 + clen] {
                        b"t" => true,
                        b"f" => false,
                        _ => return Err(RespError::protocol("invalid boolean")),
                    };
                    src.advance(consumed);
                    if let Some(v) = self.deliver(RespValue::Boolean(value)) {
                        return Ok(Some(v));
                    }
                }
                b',' => {
                    let Some((clen, consumed)) = read_line(src, self.max_bulk_len)? else {
                        return Ok(None);
                    };
                    let double = parse_double(&src[1..1 + clen])?;
                    src.advance(consumed);
                    if let Some(v) = self.deliver(RespValue::Double(double)) {
                        return Ok(Some(v));
                    }
                }
                b => {
                    return Err(RespError::protocol(format!(
                        "unexpected type byte {b:#04x}"
                    )));
                }
            }
        }
    }
}

/// Encodes a [`RespValue`] to the wire format so a [`Framed`] can use
/// [`RespDecoder`] for both directions. Bulk strings stay binary-safe: the
/// payload length is written in bytes, never via string length semantics.
///
/// Values are rendered for the codec's [`Protocol`]. On RESP2 the RESP3-only
/// types are first downgraded with [`downgrade_to_resp2`], so the RESP2 bytes
/// for a value are defined in exactly one place.
impl Encoder<RespValue> for RespDecoder {
    type Error = RespError;

    fn encode(&mut self, mut item: RespValue, dst: &mut BytesMut) -> Result<(), Self::Error> {
        if self.protocol == Protocol::Resp2 {
            downgrade_to_resp2(&mut item);
        }
        encode_value(&item, self.protocol, dst);
        Ok(())
    }
}

/// Rewrites RESP3-only types in place into their RESP2 shapes: `Null` to the
/// null bulk string, `Boolean` to `0`/`1`, `Double` to a bulk string, `Map`
/// to a flat key/value array, and `Set`/`Push` to arrays. Recurses through
/// every aggregate. Used by the encoder for RESP2 connections and by the Lua
/// bridge, which follows RESP2 conversion rules.
pub fn downgrade_to_resp2(value: &mut RespValue) {
    match value {
        RespValue::SimpleString(_)
        | RespValue::Error(_)
        | RespValue::Integer(_)
        | RespValue::BulkString(_)
        | RespValue::Array(None) => {}
        RespValue::Array(Some(items)) => items.iter_mut().for_each(downgrade_to_resp2),
        RespValue::Null => *value = RespValue::BulkString(None),
        RespValue::Boolean(b) => *value = RespValue::Integer(i64::from(*b)),
        RespValue::Double(d) => {
            *value = RespValue::BulkString(Some(Bytes::from(format_f64(*d))));
        }
        RespValue::NestedMap(pairs) => {
            let nested = std::mem::take(pairs)
                .into_iter()
                .map(|(mut k, mut v)| {
                    downgrade_to_resp2(&mut k);
                    downgrade_to_resp2(&mut v);
                    RespValue::Array(Some(vec![k, v]))
                })
                .collect();
            *value = RespValue::Array(Some(nested));
        }
        RespValue::Map(pairs) | RespValue::Pairs(pairs) => {
            let mut flat = Vec::with_capacity(pairs.len() * 2);
            for (mut k, mut v) in std::mem::take(pairs) {
                downgrade_to_resp2(&mut k);
                downgrade_to_resp2(&mut v);
                flat.push(k);
                flat.push(v);
            }
            *value = RespValue::Array(Some(flat));
        }
        RespValue::Set(items) | RespValue::Push(items) => {
            let mut items = std::mem::take(items);
            items.iter_mut().for_each(downgrade_to_resp2);
            *value = RespValue::Array(Some(items));
        }
    }
}

/// Formats a float the way Go's `redis/common.FormatFloat` does (which the
/// zset wire replies use): shortest round-trip decimal digits, no exponent,
/// and `inf`/`-inf` (not `+Inf`/`-Inf`, matching Redis's literal scores) for
/// the infinities. NaN is kept as `NaN`.
pub fn format_f64(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v > 0.0 && v.is_infinite() {
        return "inf".to_string();
    }
    if v < 0.0 && v.is_infinite() {
        return "-inf".to_string();
    }
    format!("{v}")
}

/// Encodes `value` into `dst` as RESP for `protocol`. On RESP2 the value must
/// already have been through [`downgrade_to_resp2`]; only the null forms
/// differ between protocols for the original five types.
fn encode_value(value: &RespValue, protocol: Protocol, dst: &mut BytesMut) {
    let resp3 = protocol == Protocol::Resp3;
    match value {
        RespValue::SimpleString(s) => {
            dst.extend_from_slice(b"+");
            dst.extend_from_slice(s);
            dst.extend_from_slice(b"\r\n");
        }
        RespValue::Error(e) => {
            dst.extend_from_slice(b"-");
            dst.extend_from_slice(e);
            dst.extend_from_slice(b"\r\n");
        }
        RespValue::Integer(n) => {
            dst.extend_from_slice(b":");
            dst.extend_from_slice(n.to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
        }
        RespValue::BulkString(Some(b)) => {
            dst.extend_from_slice(b"$");
            dst.extend_from_slice(b.len().to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
            dst.extend_from_slice(b);
            dst.extend_from_slice(b"\r\n");
        }
        RespValue::BulkString(None) | RespValue::Null if resp3 => dst.extend_from_slice(b"_\r\n"),
        RespValue::BulkString(None) | RespValue::Null => dst.extend_from_slice(b"$-1\r\n"),
        RespValue::Array(Some(items)) => encode_aggregate(b'*', items, protocol, dst),
        RespValue::Array(None) if resp3 => dst.extend_from_slice(b"_\r\n"),
        RespValue::Array(None) => dst.extend_from_slice(b"*-1\r\n"),
        RespValue::Boolean(b) => dst.extend_from_slice(if *b { b"#t\r\n" } else { b"#f\r\n" }),
        RespValue::Double(d) => {
            dst.extend_from_slice(b",");
            if d.is_nan() {
                dst.extend_from_slice(b"nan");
            } else {
                dst.extend_from_slice(format_f64(*d).as_bytes());
            }
            dst.extend_from_slice(b"\r\n");
        }
        RespValue::Map(pairs) | RespValue::NestedMap(pairs) => {
            dst.extend_from_slice(b"%");
            dst.extend_from_slice(pairs.len().to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
            for (k, v) in pairs {
                encode_value(k, protocol, dst);
                encode_value(v, protocol, dst);
            }
        }
        RespValue::Pairs(pairs) => {
            dst.extend_from_slice(b"*");
            dst.extend_from_slice(pairs.len().to_string().as_bytes());
            dst.extend_from_slice(b"\r\n");
            for (a, b) in pairs {
                dst.extend_from_slice(b"*2\r\n");
                encode_value(a, protocol, dst);
                encode_value(b, protocol, dst);
            }
        }
        RespValue::Set(items) => encode_aggregate(b'~', items, protocol, dst),
        RespValue::Push(items) => encode_aggregate(b'>', items, protocol, dst),
    }
}

fn encode_aggregate(prefix: u8, items: &[RespValue], protocol: Protocol, dst: &mut BytesMut) {
    dst.extend_from_slice(&[prefix]);
    dst.extend_from_slice(items.len().to_string().as_bytes());
    dst.extend_from_slice(b"\r\n");
    for item in items {
        encode_value(item, protocol, dst);
    }
}

/// Splits an inline command line into arguments the way Valkey's
/// `sdssplitargs` does, or returns `None` for unbalanced quotes.
///
/// Arguments are separated by whitespace. Inside double quotes `\n`, `\r`,
/// `\t`, `\b`, `\a` and `\xHH` are escapes and a backslash takes the next
/// byte literally; inside single quotes only `\'` is an escape. A closing
/// quote must be followed by whitespace or the end of the line. A quote in
/// the middle of an unquoted argument opens a quoted part of the same
/// argument. A NUL byte ends the line, as it ends Valkey's C string.
pub fn split_inline_args(line: &[u8]) -> Option<Vec<Vec<u8>>> {
    let line = match line.iter().position(|&b| b == 0) {
        Some(nul) => &line[..nul],
        None => line,
    };
    let at = |i: usize| line.get(i).copied();
    let mut args = Vec::new();
    let mut i = 0;
    loop {
        while at(i).is_some_and(is_c_space) {
            i += 1;
        }
        if i >= line.len() {
            return Some(args);
        }
        let mut current = Vec::new();
        let (mut in_double, mut in_single) = (false, false);
        loop {
            let Some(c) = at(i) else {
                if in_double || in_single {
                    return None;
                }
                break;
            };
            if in_double {
                if c == b'\\' && at(i + 1) == Some(b'x') {
                    if let (Some(h), Some(l)) =
                        (at(i + 2).and_then(hex_value), at(i + 3).and_then(hex_value))
                    {
                        current.push(h * 16 + l);
                        i += 4;
                        continue;
                    }
                }
                if c == b'\\' && i + 1 < line.len() {
                    i += 1;
                    current.push(match line[i] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 0x08,
                        b'a' => 0x07,
                        other => other,
                    });
                } else if c == b'"' {
                    if at(i + 1).is_some_and(|n| !is_c_space(n)) {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    current.push(c);
                }
            } else if in_single {
                if c == b'\\' && at(i + 1) == Some(b'\'') {
                    i += 1;
                    current.push(b'\'');
                } else if c == b'\'' {
                    if at(i + 1).is_some_and(|n| !is_c_space(n)) {
                        return None;
                    }
                    i += 1;
                    break;
                } else {
                    current.push(c);
                }
            } else if matches!(c, b' ' | b'\n' | b'\r' | b'\t') {
                // Unlike the gaps between arguments, `\v` and `\f` don't end
                // an unquoted argument in `sdssplitargs`.
                break;
            } else if c == b'"' {
                in_double = true;
            } else if c == b'\'' {
                in_single = true;
            } else {
                current.push(c);
            }
            i += 1;
        }
        args.push(current);
    }
}

/// C's `isspace` in the "C" locale.
fn is_c_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

fn hex_value(b: u8) -> Option<u8> {
    (b as char).to_digit(16).map(|d| d as u8)
}

/// Locates the `\r\n` terminator, returning the index of the `\r`.
fn find_crlf(src: &[u8]) -> Option<usize> {
    src.windows(2).position(|w| w == b"\r\n")
}

/// Reads a CRLF-terminated line whose first byte is the type prefix already
/// consumed by the caller's match. Returns `(content_len, total_consumed)`
/// where the content is `src[1..1 + content_len]` and `total_consumed` is
/// the number of bytes to advance past (type byte + content + CRLF).
///
/// Returns `Ok(None)` when the line is incomplete. Declared lengths that
/// exceed `max_len` (or buffers with no CRLF that already exceed it) are
/// rejected so a hostile client cannot grow the receive buffer unboundedly.
fn read_line(src: &[u8], max_len: usize) -> Result<Option<(usize, usize)>, RespError> {
    let crlf = match find_crlf(src) {
        Some(i) => i,
        None => {
            if src.len() >= max_len {
                return Err(RespError::protocol("line exceeds maximum length"));
            }
            return Ok(None);
        }
    };
    let content_len = crlf - 1;
    if content_len > max_len {
        return Err(RespError::protocol("line exceeds maximum length"));
    }
    Ok(Some((content_len, crlf + 2)))
}

/// Parses a base-10 signed integer, the only shape RESP allows for integer
/// and length fields. Overflow and non-digit bytes are protocol errors.
fn parse_int(buf: &[u8]) -> Result<i64, RespError> {
    let mut value: i64 = 0;
    let mut idx = 0;
    let negative = match buf.first() {
        Some(b'-') => {
            idx = 1;
            true
        }
        _ => false,
    };
    if idx >= buf.len() {
        return Err(RespError::protocol("invalid integer: no digits"));
    }
    for &b in &buf[idx..] {
        if !b.is_ascii_digit() {
            return Err(RespError::protocol(format!(
                "invalid integer: unexpected byte {b:#04x}"
            )));
        }
        value = value
            .checked_mul(10)
            .and_then(|v| v.checked_add(i64::from(b - b'0')))
            .ok_or_else(|| RespError::protocol("integer out of range"))?;
    }
    Ok(if negative { -value } else { value })
}

/// Parses a RESP3 double: a decimal float, `inf`, `-inf` or `nan`.
fn parse_double(buf: &[u8]) -> Result<f64, RespError> {
    let text = std::str::from_utf8(buf).map_err(|_| RespError::protocol("invalid double"))?;
    match text {
        "inf" => Ok(f64::INFINITY),
        "-inf" => Ok(f64::NEG_INFINITY),
        "nan" => Ok(f64::NAN),
        _ => text
            .parse::<f64>()
            .ok()
            .filter(|d| d.is_finite())
            .ok_or_else(|| RespError::protocol("invalid double")),
    }
}

pub fn ok_resp() -> RespValue {
    RespValue::SimpleString(Bytes::from_static(b"OK"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(input: &[u8]) -> Result<Option<RespValue>, RespError> {
        let mut buf = BytesMut::from(input);
        RespDecoder::new().decode(&mut buf)
    }

    fn bulk(bytes: &[u8]) -> RespValue {
        RespValue::BulkString(Some(Bytes::copy_from_slice(bytes)))
    }

    fn array(elements: Vec<RespValue>) -> RespValue {
        RespValue::Array(Some(elements))
    }

    // --- scalar types ---

    #[test]
    fn simple_string() {
        assert_eq!(
            decode(b"+OK\r\n").unwrap(),
            Some(RespValue::SimpleString(Bytes::from_static(b"OK")))
        );
    }

    #[test]
    fn error_value() {
        assert_eq!(
            decode(b"-ERR wrong number of arguments\r\n").unwrap(),
            Some(RespValue::Error(Bytes::from_static(
                b"ERR wrong number of arguments"
            )))
        );
    }

    #[test]
    fn integer() {
        assert_eq!(
            decode(b":1000\r\n").unwrap(),
            Some(RespValue::Integer(1000))
        );
        assert_eq!(decode(b":-1\r\n").unwrap(), Some(RespValue::Integer(-1)));
        assert_eq!(decode(b":0\r\n").unwrap(), Some(RespValue::Integer(0)));
    }

    #[test]
    fn bulk_string() {
        assert_eq!(decode(b"$5\r\nhello\r\n").unwrap(), Some(bulk(b"hello")));
    }

    #[test]
    fn bulk_string_is_binary_safe() {
        // 8 bytes that are not valid UTF-8, including NUL and 0x80+ bytes.
        let payload = [0x00, 0x01, 0x02, 0xff, 0xfe, 0xfd, 0xfc, 0x7f];
        let mut wire = b"$8\r\n".to_vec();
        wire.extend_from_slice(&payload);
        wire.extend_from_slice(b"\r\n");
        assert_eq!(
            decode(&wire).unwrap(),
            Some(RespValue::BulkString(Some(Bytes::copy_from_slice(
                &payload
            ))))
        );
    }

    #[test]
    fn empty_bulk_string() {
        assert_eq!(
            decode(b"$0\r\n\r\n").unwrap(),
            Some(RespValue::BulkString(Some(Bytes::new())))
        );
    }

    #[test]
    fn null_bulk_string() {
        assert_eq!(
            decode(b"$-1\r\n").unwrap(),
            Some(RespValue::BulkString(None))
        );
    }

    // --- arrays ---

    #[test]
    fn array_of_bulk_strings() {
        let wire = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        assert_eq!(
            decode(wire).unwrap(),
            Some(array(vec![bulk(b"SET"), bulk(b"foo"), bulk(b"bar")]))
        );
    }

    #[test]
    fn empty_array() {
        assert_eq!(decode(b"*0\r\n").unwrap(), Some(array(vec![])));
    }

    #[test]
    fn null_array() {
        assert_eq!(decode(b"*-1\r\n").unwrap(), Some(RespValue::Array(None)));
    }

    #[test]
    fn nested_arrays() {
        let wire = b"*2\r\n*1\r\n$1\r\na\r\n$1\r\nb\r\n";
        assert_eq!(
            decode(wire).unwrap(),
            Some(array(vec![array(vec![bulk(b"a")]), bulk(b"b"),]))
        );
    }

    #[test]
    fn array_of_mixed_types() {
        let wire = b"*3\r\n:1\r\n+OK\r\n-FINE\r\n";
        assert_eq!(
            decode(wire).unwrap(),
            Some(array(vec![
                RespValue::Integer(1),
                RespValue::SimpleString(Bytes::from_static(b"OK")),
                RespValue::Error(Bytes::from_static(b"FINE")),
            ]))
        );
    }

    #[test]
    fn array_elements_may_be_null() {
        let wire = b"*2\r\n$-1\r\n*-1\r\n";
        assert_eq!(
            decode(wire).unwrap(),
            Some(array(vec![
                RespValue::BulkString(None),
                RespValue::Array(None),
            ]))
        );
    }

    // --- incomplete frames ---

    #[test]
    fn empty_input_is_not_a_frame() {
        assert_eq!(decode(b"").unwrap(), None);
    }

    #[test]
    fn incomplete_bulk_string_header() {
        assert_eq!(decode(b"$5\r").unwrap(), None);
        assert_eq!(decode(b"$").unwrap(), None);
    }

    #[test]
    fn incomplete_bulk_string_payload_accumulates_across_calls() {
        let mut decoder = RespDecoder::new();
        let mut buf = BytesMut::from(&b"$5\r\nhel"[..]);
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);
        assert_eq!(buf.len(), 3, "incomplete payload must not be consumed");

        buf.extend_from_slice(b"lo\r\n");
        assert_eq!(decoder.decode(&mut buf).unwrap(), Some(bulk(b"hello")));
        assert!(buf.is_empty());
    }

    #[test]
    fn bulk_string_requires_trailing_crlf() {
        // Payload present but terminated by LF only: never a complete frame.
        let mut buf = BytesMut::from(&b"$3\r\nabc\n"[..]);
        let mut decoder = RespDecoder::new();
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);

        // Payload terminated by garbage: protocol error.
        let mut buf = BytesMut::from(&b"$3\r\nabcXX\r\n"[..]);
        let mut decoder = RespDecoder::new();
        assert!(matches!(
            decoder.decode(&mut buf).unwrap_err(),
            RespError::Protocol(_)
        ));
    }

    #[test]
    fn incomplete_array() {
        let mut decoder = RespDecoder::new();
        let mut buf = BytesMut::from(&b"*2\r\n$1\r\na\r\n"[..]);
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);

        buf.extend_from_slice(b"$1\r\nb\r\n");
        assert_eq!(
            decoder.decode(&mut buf).unwrap(),
            Some(array(vec![bulk(b"a"), bulk(b"b")]))
        );
    }

    #[test]
    fn declared_large_bulk_waits_without_allocating() {
        let mut decoder = RespDecoder::new();
        let mut buf = BytesMut::from(&b"$100\r\n"[..]);
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);
    }

    #[test]
    fn byte_at_a_time_accumulation() {
        let cmd = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        let mut decoder = RespDecoder::new();
        let mut buf = BytesMut::new();
        let mut completed = None;
        for (i, &b) in cmd.iter().enumerate() {
            buf.extend_from_slice(&[b]);
            if let Some(v) = decoder.decode(&mut buf).unwrap() {
                assert_eq!(
                    i,
                    cmd.len() - 1,
                    "frame must not complete before the final byte"
                );
                completed = Some(v);
            }
        }
        assert_eq!(
            completed,
            Some(array(vec![bulk(b"SET"), bulk(b"foo"), bulk(b"bar")]))
        );
    }

    // --- pipelining ---

    #[test]
    fn pipelined_frames_decode_individually() {
        let mut decoder = RespDecoder::new();
        let mut buf = BytesMut::from(&b"+OK\r\n:42\r\n"[..]);

        assert_eq!(
            decoder.decode(&mut buf).unwrap(),
            Some(RespValue::SimpleString(Bytes::from_static(b"OK")))
        );
        assert_eq!(
            decoder.decode(&mut buf).unwrap(),
            Some(RespValue::Integer(42))
        );
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);
        assert!(buf.is_empty());
    }

    // --- length bounds (the proto-max-bulk-len guard) ---

    #[test]
    fn oversize_bulk_string_rejected() {
        let mut decoder = RespDecoder::with_limits(4, DEFAULT_MAX_ARRAY_LEN, DEFAULT_MAX_DEPTH);
        let mut buf = BytesMut::from(&b"$5\r\nhello\r\n"[..]);
        assert!(matches!(
            decoder.decode(&mut buf).unwrap_err(),
            RespError::Protocol(_)
        ));
    }

    #[test]
    fn absurd_declared_bulk_length_rejected_before_payload() {
        // No payload is present at all; the declared length alone must fail.
        let mut decoder = RespDecoder::new();
        let mut buf = BytesMut::from(&b"$99999999999\r\n"[..]);
        assert!(matches!(
            decoder.decode(&mut buf).unwrap_err(),
            RespError::Protocol(_)
        ));
    }

    #[test]
    fn oversize_array_rejected() {
        let mut decoder = RespDecoder::with_limits(DEFAULT_MAX_BULK_LEN, 2, DEFAULT_MAX_DEPTH);
        let mut buf = BytesMut::from(&b"*3\r\n$1\r\na\r\n"[..]);
        assert!(matches!(
            decoder.decode(&mut buf).unwrap_err(),
            RespError::Protocol(_)
        ));
    }

    #[test]
    fn line_without_crlf_capped() {
        let mut decoder = RespDecoder::with_limits(8, DEFAULT_MAX_ARRAY_LEN, DEFAULT_MAX_DEPTH);
        // Fewer bytes than the cap, no CRLF: just incomplete.
        let mut buf = BytesMut::from(&b"+abcdef"[..]);
        assert_eq!(decoder.decode(&mut buf).unwrap(), None);

        // At the cap with no CRLF: protocol error, buffer cannot grow unbounded.
        let mut buf = BytesMut::from(&b"+abcdefg"[..]);
        assert!(matches!(
            decoder.decode(&mut buf).unwrap_err(),
            RespError::Protocol(_)
        ));
    }

    #[test]
    fn oversized_line_content_rejected() {
        let mut decoder = RespDecoder::with_limits(4, DEFAULT_MAX_ARRAY_LEN, DEFAULT_MAX_DEPTH);
        let mut buf = BytesMut::from(&b"+hello\r\n"[..]);
        assert!(matches!(
            decoder.decode(&mut buf).unwrap_err(),
            RespError::Protocol(_)
        ));
    }

    #[test]
    fn nesting_depth_is_bounded() {
        let mut decoder = RespDecoder::with_limits(DEFAULT_MAX_BULK_LEN, DEFAULT_MAX_ARRAY_LEN, 2);

        // 2 levels is within the limit.
        let mut buf = BytesMut::from(&b"*1\r\n*1\r\n$1\r\na\r\n"[..]);
        assert_eq!(
            decoder.decode(&mut buf).unwrap(),
            Some(array(vec![array(vec![bulk(b"a")])]))
        );

        // 3 levels exceeds it.
        let mut buf = BytesMut::from(&b"*1\r\n*1\r\n*1\r\n$1\r\na\r\n"[..]);
        assert!(matches!(
            decoder.decode(&mut buf).unwrap_err(),
            RespError::Protocol(_)
        ));
    }

    // --- malformed input ---

    #[test]
    fn negative_length_below_minus_one_rejected() {
        assert!(decode(b"$-2\r\n").is_err());
        assert!(decode(b"*-2\r\n").is_err());
    }

    #[test]
    fn non_numeric_length_rejected() {
        assert!(decode(b"$abc\r\n").is_err());
        assert!(decode(b"$+5\r\n").is_err());
        assert!(decode(b"$ 5\r\n").is_err());
        assert!(decode(b"*x\r\n").is_err());
    }

    #[test]
    fn malformed_integer_rejected() {
        assert!(decode(b":12a3\r\n").is_err());
        assert!(decode(b":\r\n").is_err());
        assert!(decode(b":+5\r\n").is_err());
    }

    #[test]
    fn integer_overflow_rejected() {
        assert!(decode(b":99999999999999999999999999\r\n").is_err());
        assert!(decode(b"$99999999999999999999999999\r\n").is_err());
    }

    #[test]
    fn unknown_type_byte_rejected() {
        assert!(decode(b"|foo\r\n").is_err());
        assert!(decode(b"\r\n").is_err());
        assert!(decode(b"(123\r\n").is_err());
    }

    // --- encoding (Encoder side of the codec) ---

    #[test]
    fn encode_simple_string() {
        let mut dst = BytesMut::new();
        RespDecoder::new()
            .encode(RespValue::SimpleString(Bytes::from_static(b"OK")), &mut dst)
            .unwrap();
        assert_eq!(&dst[..], b"+OK\r\n");
    }

    #[test]
    fn encode_integer() {
        let mut dst = BytesMut::new();
        let mut codec = RespDecoder::new();
        codec.encode(RespValue::Integer(42), &mut dst).unwrap();
        codec.encode(RespValue::Integer(-7), &mut dst).unwrap();
        assert_eq!(&dst[..], b":42\r\n:-7\r\n");
    }

    #[test]
    fn encode_bulk_string_is_binary_safe() {
        let payload = [0x00, 0x01, 0xff, 0xfe];
        let mut dst = BytesMut::new();
        RespDecoder::new().encode(bulk(&payload), &mut dst).unwrap();

        let mut expected = b"$4\r\n".to_vec();
        expected.extend_from_slice(&payload);
        expected.extend_from_slice(b"\r\n");
        assert_eq!(&dst[..], &expected[..]);
    }

    #[test]
    fn encode_null_and_empty() {
        let mut dst = BytesMut::new();
        let mut codec = RespDecoder::new();
        codec.encode(RespValue::BulkString(None), &mut dst).unwrap();
        codec.encode(RespValue::Array(None), &mut dst).unwrap();
        codec
            .encode(RespValue::BulkString(Some(Bytes::new())), &mut dst)
            .unwrap();
        assert_eq!(&dst[..], b"$-1\r\n*-1\r\n$0\r\n\r\n");
    }

    #[test]
    fn encode_array_round_trips_through_decode() {
        let value = array(vec![bulk(b"SET"), bulk(b"foo"), bulk(b"bar")]);
        let mut dst = BytesMut::new();
        RespDecoder::new().encode(value.clone(), &mut dst).unwrap();
        assert_eq!(RespDecoder::new().decode(&mut dst).unwrap(), Some(value));
    }

    // --- RESP3 decoding ---

    #[test]
    fn resp3_scalars() {
        assert_eq!(decode(b"_\r\n").unwrap(), Some(RespValue::Null));
        assert_eq!(decode(b"#t\r\n").unwrap(), Some(RespValue::Boolean(true)));
        assert_eq!(decode(b"#f\r\n").unwrap(), Some(RespValue::Boolean(false)));
        assert_eq!(decode(b",1.5\r\n").unwrap(), Some(RespValue::Double(1.5)));
        assert_eq!(
            decode(b",-inf\r\n").unwrap(),
            Some(RespValue::Double(f64::NEG_INFINITY))
        );
        assert!(matches!(
            decode(b",nan\r\n").unwrap(),
            Some(RespValue::Double(d)) if d.is_nan()
        ));
    }

    #[test]
    fn resp3_malformed_scalars_rejected() {
        assert!(decode(b"_x\r\n").is_err());
        assert!(decode(b"#x\r\n").is_err());
        assert!(decode(b"#\r\n").is_err());
        assert!(decode(b",abc\r\n").is_err());
        assert!(decode(b",\r\n").is_err());
    }

    #[test]
    fn resp3_map_pairs_children() {
        let wire = b"%2\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n_\r\n";
        assert_eq!(
            decode(wire).unwrap(),
            Some(RespValue::Map(vec![
                (bulk(b"a"), RespValue::Integer(1)),
                (bulk(b"b"), RespValue::Null),
            ]))
        );
    }

    #[test]
    fn resp3_set_push_and_empty_aggregates() {
        assert_eq!(
            decode(b"~2\r\n:1\r\n:2\r\n").unwrap(),
            Some(RespValue::Set(vec![
                RespValue::Integer(1),
                RespValue::Integer(2)
            ]))
        );
        assert_eq!(
            decode(b">2\r\n$7\r\nmessage\r\n$1\r\nc\r\n").unwrap(),
            Some(RespValue::Push(vec![bulk(b"message"), bulk(b"c")]))
        );
        assert_eq!(decode(b"%0\r\n").unwrap(), Some(RespValue::Map(vec![])));
        assert_eq!(decode(b"~0\r\n").unwrap(), Some(RespValue::Set(vec![])));
        assert_eq!(decode(b">0\r\n").unwrap(), Some(RespValue::Push(vec![])));
    }

    #[test]
    fn resp3_negative_aggregate_length_rejected() {
        assert!(decode(b"%-1\r\n").is_err());
        assert!(decode(b"~-1\r\n").is_err());
        assert!(decode(b">-1\r\n").is_err());
    }

    #[test]
    fn resp3_nested_and_incremental() {
        let wire = b"%1\r\n$1\r\nk\r\n~1\r\n*1\r\n#t\r\n";
        let expected = RespValue::Map(vec![(
            bulk(b"k"),
            RespValue::Set(vec![array(vec![RespValue::Boolean(true)])]),
        )]);
        let mut decoder = RespDecoder::new();
        let mut buf = BytesMut::new();
        let mut completed = None;
        for &b in wire.iter() {
            buf.extend_from_slice(&[b]);
            if let Some(v) = decoder.decode(&mut buf).unwrap() {
                completed = Some(v);
            }
        }
        assert_eq!(completed, Some(expected));
    }

    #[test]
    fn resp3_limits_apply_to_new_aggregates() {
        let mut decoder = RespDecoder::with_limits(DEFAULT_MAX_BULK_LEN, 2, DEFAULT_MAX_DEPTH);
        assert!(decoder.decode(&mut BytesMut::from(&b"%3\r\n"[..])).is_err());
        let mut decoder = RespDecoder::with_limits(DEFAULT_MAX_BULK_LEN, 2, DEFAULT_MAX_DEPTH);
        assert!(decoder.decode(&mut BytesMut::from(&b"~3\r\n"[..])).is_err());

        let mut decoder = RespDecoder::with_limits(DEFAULT_MAX_BULK_LEN, DEFAULT_MAX_ARRAY_LEN, 2);
        let mut buf = BytesMut::from(&b"%1\r\n$1\r\nk\r\n~1\r\n~1\r\n:1\r\n"[..]);
        assert!(decoder.decode(&mut buf).is_err());
    }

    // --- protocol-aware encoding ---

    fn encode_as(protocol: Protocol, value: RespValue) -> Vec<u8> {
        let mut codec = RespDecoder::new();
        codec.set_protocol(protocol);
        let mut dst = BytesMut::new();
        codec.encode(value, &mut dst).unwrap();
        dst.to_vec()
    }

    /// Every variant, rendered for both protocols.
    #[test]
    fn encode_every_variant_under_both_protocols() {
        use Protocol::{Resp2, Resp3};
        let cases: Vec<(RespValue, &[u8], &[u8])> = vec![
            (RespValue::BulkString(None), b"$-1\r\n", b"_\r\n"),
            (RespValue::Array(None), b"*-1\r\n", b"_\r\n"),
            (RespValue::Null, b"$-1\r\n", b"_\r\n"),
            (RespValue::Boolean(true), b":1\r\n", b"#t\r\n"),
            (RespValue::Boolean(false), b":0\r\n", b"#f\r\n"),
            (RespValue::Double(1.5), b"$3\r\n1.5\r\n", b",1.5\r\n"),
            (RespValue::Double(3.0), b"$1\r\n3\r\n", b",3\r\n"),
            (
                RespValue::Double(f64::INFINITY),
                b"$3\r\ninf\r\n",
                b",inf\r\n",
            ),
            (
                RespValue::Double(f64::NEG_INFINITY),
                b"$4\r\n-inf\r\n",
                b",-inf\r\n",
            ),
            (RespValue::Double(f64::NAN), b"$3\r\nNaN\r\n", b",nan\r\n"),
            (
                RespValue::Map(vec![(bulk(b"a"), RespValue::Integer(1))]),
                b"*2\r\n$1\r\na\r\n:1\r\n",
                b"%1\r\n$1\r\na\r\n:1\r\n",
            ),
            (
                RespValue::Pairs(vec![(bulk(b"a"), RespValue::Double(1.5))]),
                b"*2\r\n$1\r\na\r\n$3\r\n1.5\r\n",
                b"*1\r\n*2\r\n$1\r\na\r\n,1.5\r\n",
            ),
            (RespValue::Pairs(vec![]), b"*0\r\n", b"*0\r\n"),
            (
                RespValue::NestedMap(vec![(bulk(b"k"), RespValue::Integer(1))]),
                b"*1\r\n*2\r\n$1\r\nk\r\n:1\r\n",
                b"%1\r\n$1\r\nk\r\n:1\r\n",
            ),
            (
                RespValue::Set(vec![bulk(b"a")]),
                b"*1\r\n$1\r\na\r\n",
                b"~1\r\n$1\r\na\r\n",
            ),
            (
                RespValue::Push(vec![bulk(b"a")]),
                b"*1\r\n$1\r\na\r\n",
                b">1\r\n$1\r\na\r\n",
            ),
        ];
        for (value, resp2, resp3) in cases {
            assert_eq!(encode_as(Resp2, value.clone()), resp2, "resp2 {value:?}");
            assert_eq!(encode_as(Resp3, value.clone()), resp3, "resp3 {value:?}");
        }
    }

    #[test]
    fn encode_nested_values_downgrade_recursively() {
        let value = array(vec![
            RespValue::Map(vec![(bulk(b"k"), RespValue::Set(vec![RespValue::Null]))]),
            RespValue::BulkString(None),
        ]);
        assert_eq!(
            encode_as(Protocol::Resp2, value.clone()),
            b"*2\r\n*2\r\n$1\r\nk\r\n*1\r\n$-1\r\n$-1\r\n"
        );
        assert_eq!(
            encode_as(Protocol::Resp3, value),
            b"*2\r\n%1\r\n$1\r\nk\r\n~1\r\n_\r\n_\r\n"
        );
    }

    #[test]
    fn resp3_encoding_round_trips_through_decode() {
        let value = RespValue::Map(vec![
            (bulk(b"s"), RespValue::Set(vec![RespValue::Integer(1)])),
            (bulk(b"d"), RespValue::Double(-2.25)),
            (bulk(b"n"), RespValue::Null),
            (bulk(b"b"), RespValue::Boolean(true)),
            (bulk(b"p"), RespValue::Push(vec![bulk(b"x")])),
        ]);
        let mut dst = BytesMut::from(&encode_as(Protocol::Resp3, value.clone())[..]);
        assert_eq!(RespDecoder::new().decode(&mut dst).unwrap(), Some(value));
    }

    #[test]
    fn protocol_defaults_to_resp2_and_only_affects_later_encodes() {
        let mut codec = RespDecoder::new();
        assert_eq!(codec.protocol(), Protocol::Resp2);
        let mut dst = BytesMut::new();
        codec.encode(RespValue::Null, &mut dst).unwrap();
        codec.set_protocol(Protocol::Resp3);
        codec.encode(RespValue::Null, &mut dst).unwrap();
        codec.set_protocol(Protocol::Resp2);
        codec.encode(RespValue::Null, &mut dst).unwrap();
        assert_eq!(&dst[..], b"$-1\r\n_\r\n$-1\r\n");
    }

    /// Pins the RESP2 bytes of the original five types so the protocol work
    /// can never change what existing clients see.
    #[test]
    fn resp2_golden_output_is_unchanged() {
        let value = array(vec![
            RespValue::SimpleString(Bytes::from_static(b"OK")),
            RespValue::Error(Bytes::from_static(b"ERR boom")),
            RespValue::Integer(-42),
            bulk(b"hello"),
            RespValue::BulkString(Some(Bytes::new())),
            RespValue::BulkString(None),
            RespValue::Array(None),
            array(vec![]),
            array(vec![bulk(b"x"), RespValue::Integer(1)]),
        ]);
        assert_eq!(
            encode_as(Protocol::Resp2, value),
            b"*9\r\n+OK\r\n-ERR boom\r\n:-42\r\n$5\r\nhello\r\n$0\r\n\r\n$-1\r\n*-1\r\n*0\r\n*2\r\n$1\r\nx\r\n:1\r\n"
                .to_vec()
        );
    }

    #[test]
    fn downgrade_matches_resp2_encoding() {
        let mut value = RespValue::Map(vec![(bulk(b"k"), RespValue::Double(0.5))]);
        downgrade_to_resp2(&mut value);
        assert_eq!(value, array(vec![bulk(b"k"), bulk(b"0.5")]),);
    }

    // --- Decoder over an actual byte stream (FramedRead) ---

    #[tokio::test]
    async fn framed_read_decodes_pipelined_commands() {
        use futures::StreamExt;
        use tokio::io::{duplex, AsyncWriteExt};
        use tokio_util::codec::FramedRead;

        let (mut tx, rx) = duplex(64);
        let mut framed = FramedRead::new(rx, RespDecoder::new());

        tokio::spawn(async move {
            tx.write_all(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n*1\r\n$4\r\nPING\r\n")
                .await
                .unwrap();
        });

        let first = framed.next().await.expect("first frame").unwrap();
        assert_eq!(first, array(vec![bulk(b"SET"), bulk(b"foo"), bulk(b"bar")]));

        let second = framed.next().await.expect("second frame").unwrap();
        assert_eq!(second, array(vec![bulk(b"PING")]));

        assert!(
            framed.next().await.is_none(),
            "stream must end after the bytes"
        );
    }

    fn decode_requests(input: &[u8]) -> (Vec<RespValue>, BytesMut) {
        let mut buf = BytesMut::from(input);
        let mut codec = RespDecoder::for_requests();
        let mut frames = Vec::new();
        while let Some(v) = codec.decode(&mut buf).unwrap() {
            frames.push(v);
        }
        (frames, buf)
    }

    fn args(line: &[u8]) -> Option<Vec<Vec<u8>>> {
        split_inline_args(line)
    }

    #[test]
    fn inline_commands_decode_as_arrays_of_bulk_strings() {
        // `redis-benchmark`'s PING_INLINE, pipelined, mixed with RESP, with a
        // bare `\n` terminator, a blank line, and a partial line left over.
        let (frames, rest) =
            decode_requests(b"PING\r\nPING\r\n*1\r\n$4\r\nPING\r\nSET  k  v\n\r\n\nGET k");
        assert_eq!(
            frames,
            vec![
                array(vec![bulk(b"PING")]),
                array(vec![bulk(b"PING")]),
                array(vec![bulk(b"PING")]),
                array(vec![bulk(b"SET"), bulk(b"k"), bulk(b"v")]),
            ]
        );
        assert_eq!(&rest[..], b"GET k", "an unterminated line waits for more");
    }

    #[test]
    fn inline_commands_are_only_read_by_a_request_decoder() {
        assert!(
            decode(b"PING\r\n").is_err(),
            "a reply decoder still refuses them"
        );
        // A request that isn't `*` is inline even if it looks like RESP, as
        // in Valkey: this is the command `+OK`.
        let (frames, _) = decode_requests(b"+OK\r\n");
        assert_eq!(frames, vec![array(vec![bulk(b"+OK")])]);
    }

    #[test]
    fn inline_request_size_is_bounded() {
        let long = vec![b'a'; MAX_INLINE_LEN + 1];
        let mut buf = BytesMut::from(&long[..]);
        assert!(RespDecoder::for_requests().decode(&mut buf).is_err());
        let mut line = long.clone();
        line.extend_from_slice(b"\r\n");
        let mut buf = BytesMut::from(&line[..]);
        assert!(RespDecoder::for_requests().decode(&mut buf).is_err());
    }

    #[test]
    fn inline_unbalanced_quotes_are_a_protocol_error() {
        let mut buf = BytesMut::from(&b"SET k \"v\r\n"[..]);
        let err = RespDecoder::for_requests().decode(&mut buf).unwrap_err();
        assert!(err.to_string().contains("unbalanced quotes"), "{err}");
    }

    #[test]
    fn inline_args_split_like_sdssplitargs() {
        let v = |xs: &[&[u8]]| Some(xs.iter().map(|x| x.to_vec()).collect::<Vec<_>>());
        assert_eq!(args(b""), v(&[]));
        assert_eq!(args(b" \t "), v(&[]));
        assert_eq!(args(b"set  k\tv "), v(&[b"set", b"k", b"v"]));
        assert_eq!(args(br#"set k "a b""#), v(&[b"set", b"k", b"a b"]));
        assert_eq!(args(br#"set k """#), v(&[b"set", b"k", b""]));
        assert_eq!(
            args(br#""\n\r\t\b\a\\\"\q\x41\x4""#),
            v(&[b"\n\r\t\x08\x07\\\"qAx4"])
        );
        assert_eq!(args(br"'a\'b\n'"), v(&[br"a'b\n"]));
        assert_eq!(
            args(br#"ab"c d"e"#),
            None,
            "closing quote needs a space after it"
        );
        assert_eq!(args(br#"ab"c d" e"#), v(&[b"abc d", b"e"]));
        assert_eq!(args(br#"'a'b"#), None);
        assert_eq!(args(br#""abc"#), None);
        assert_eq!(args(b"'abc"), None);
        assert_eq!(
            args(b"a\x0bb"),
            v(&[b"a\x0bb"]),
            "\\v inside a word is kept"
        );
        assert_eq!(args(b"a\x0b"), v(&[b"a\x0b"]));
        assert_eq!(args(b"\x0ba"), v(&[b"a"]), "but skipped between words");
        assert_eq!(args(b"a\0b c"), v(&[b"a"]), "NUL ends the line");
    }
}
