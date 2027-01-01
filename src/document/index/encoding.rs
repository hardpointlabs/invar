//! Index key encoding, format version 2: order-preserving bytes for values.
//!
//! Each value is `tag ++ payload`, self-delimiting (no encoding is a proper
//! prefix of another), so the encodings of a compound key's fields can be
//! concatenated and a document id can follow them raw. Comparing two
//! encodings bytewise orders the values:
//!
//! ```text
//! missing < null < numbers < strings < documents
//!   < arrays < binary < ObjectIds < booleans < datetimes < timestamps
//! ```
//!
//! | Type | Tag | Payload |
//! |---|---|---|
//! | missing | `02` | none |
//! | null | `03` | none |
//! | number (`Int32`, `Int64`, `Double`) | `10` | 8 bytes: the value as a double, order-preserving (sign bit flipped for positives, every bit for negatives); then 8 bytes: the exact integer minus that double, as a sign-flipped `i64`. `-0` is `0`; NaN is 16 zero bytes and sorts first |
//! | string | `20` | UTF-8, `00` escaped as `00 FF`, terminated `00 01` |
//! | document | `30` | per field: the value's tag, the name as for a string, the value's payload; then `00` |
//! | array | `40` | each element's encoding, then `00` |
//! | binary | `50` | the length as a `u32`, the subtype byte, then the bytes |
//! | ObjectId | `60` | its 12 bytes |
//! | boolean | `70` | `00` or `01` |
//! | datetime | `80` | milliseconds, sign-flipped `i64` |
//! | timestamp | `90` | time then increment, each `u32` |
//!
//! Numbers are encoded by value, so `Int32` 1, `Int64` 1 and `Double` 1.0
//! share an encoding. The second 8 bytes keep integers that the same double
//! rounds to apart (above 2^53), and order them: two numbers whose doubles
//! differ order by those, and ones whose doubles are equal differ by exactly
//! the difference of their remainders.
//!
//! Documents order field by field: the value's type, then the name, then the
//! value. Arrays order element by element. Of two documents or arrays where
//! one is a prefix of the other, the shorter is first. Binary data orders by
//! length, then subtype, then bytes.
//!
//! A field holding an empty array is keyed as `null` (see `extract`), so it
//! has no encoding here. An empty array *inside* a value (an element of an
//! array, a field of a document) is encoded as an array: `40 00`.
//!
//! # Claims
//!
//! The claims of a unique index (see the [index module](crate::index)) are
//! looked up, never read in order. They use the encodings above, never
//! complemented, and three of their own:
//!
//! | Claim | Tag | Payload |
//! |---|---|---|
//! | an empty array, whole | `01` | none |
//! | any other array, whole | `04` | as for an array |
//! | partly missing | `05` | none |
//! | a `null` value, or partly missing | `06` | none |
//!
//! `extract` says what the last two are for.
//!
//! Format 1 kept no claims apart from the entries, and had an entry of its
//! own (`01`) for a field holding an empty array.
//!
//! Other types (decimal128, regular expressions, JavaScript, min and max key,
//! the deprecated types) are [`Unsupported`]: writing them to an index fails
//! rather than skipping the value, since a skipped value is a missing entry.
//!
//! A descending field is the bitwise complement of its encoding, which
//! reverses the order because the encodings are prefix-free.

use bson::spec::ElementType;
use bson::Bson;

/// The entry encoding version recorded in each index definition.
pub const FORMAT: u16 = 3;

pub(crate) mod tag {
    /// Ends a document or array. Lower than every tag.
    pub const END: u8 = 0x00;
    /// Claims only.
    pub const EMPTY_ARRAY: u8 = 0x01;
    pub const MISSING: u8 = 0x02;
    pub const NULL: u8 = 0x03;
    /// Claims only.
    pub const WHOLE_ARRAY: u8 = 0x04;
    /// Claims only.
    pub const PARTLY_MISSING: u8 = 0x05;
    /// Claims only.
    pub const NULL_OR_PARTLY_MISSING: u8 = 0x06;
    /// Claims only. A value's encoding follows.
    pub const NULL_BESIDE: u8 = 0x07;
    pub const NUMBER: u8 = 0x10;
    pub const STRING: u8 = 0x20;
    pub const DOCUMENT: u8 = 0x30;
    pub const ARRAY: u8 = 0x40;
    pub const BINARY: u8 = 0x50;
    pub const OBJECT_ID: u8 = 0x60;
    pub const BOOLEAN: u8 = 0x70;
    pub const DATE_TIME: u8 = 0x80;
    pub const TIMESTAMP: u8 = 0x90;
}

/// A value of a type the encoding doesn't cover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unsupported(pub ElementType);

/// Appends the claim of the array `v`, whole.
pub(crate) fn encode_whole_array(v: &Bson, out: &mut Vec<u8>) -> Result<(), Unsupported> {
    if matches!(v, Bson::Array(items) if items.is_empty()) {
        out.push(tag::EMPTY_ARRAY);
        return Ok(());
    }
    out.push(tag::WHOLE_ARRAY);
    encode_payload(v, out)
}

/// Appends the encoding of a missing value.
pub fn encode_missing(out: &mut Vec<u8>) {
    out.push(tag::MISSING);
}

/// Appends the encoding of `v`.
pub fn encode_value(v: &Bson, out: &mut Vec<u8>) -> Result<(), Unsupported> {
    out.push(tag_of(v)?);
    encode_payload(v, out)
}

fn tag_of(v: &Bson) -> Result<u8, Unsupported> {
    Ok(match v {
        Bson::Null => tag::NULL,
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) => tag::NUMBER,
        Bson::String(_) => tag::STRING,
        Bson::Document(_) => tag::DOCUMENT,
        Bson::Array(_) => tag::ARRAY,
        Bson::Binary(_) => tag::BINARY,
        Bson::ObjectId(_) => tag::OBJECT_ID,
        Bson::Boolean(_) => tag::BOOLEAN,
        Bson::DateTime(_) => tag::DATE_TIME,
        Bson::Timestamp(_) => tag::TIMESTAMP,
        other => return Err(Unsupported(other.element_type())),
    })
}

/// Appends `v`'s encoding without its tag.
fn encode_payload(v: &Bson, out: &mut Vec<u8>) -> Result<(), Unsupported> {
    match v {
        Bson::Null => {}
        Bson::Int32(i) => integer(*i as i64, out),
        Bson::Int64(i) => integer(*i, out),
        Bson::Double(d) => double(*d, out),
        Bson::String(s) => escaped(s.as_bytes(), out),
        Bson::Document(d) => {
            // Type, then name, then value: the tag goes before the name.
            for (name, value) in d {
                out.push(tag_of(value)?);
                escaped(name.as_bytes(), out);
                encode_payload(value, out)?;
            }
            out.push(tag::END);
        }
        Bson::Array(items) => {
            for item in items {
                encode_value(item, out)?;
            }
            out.push(tag::END);
        }
        Bson::Binary(b) => {
            // BSON caps a binary value's length at i32::MAX.
            let len = u32::try_from(b.bytes.len()).expect("binary longer than BSON allows");
            out.extend_from_slice(&len.to_be_bytes());
            out.push(u8::from(b.subtype));
            out.extend_from_slice(&b.bytes);
        }
        Bson::ObjectId(oid) => out.extend_from_slice(&oid.bytes()),
        Bson::Boolean(b) => out.push(*b as u8),
        Bson::DateTime(dt) => out.extend_from_slice(&flip_i64(dt.timestamp_millis())),
        Bson::Timestamp(ts) => {
            out.extend_from_slice(&ts.time.to_be_bytes());
            out.extend_from_slice(&ts.increment.to_be_bytes());
        }
        other => return Err(Unsupported(other.element_type())),
    }
    Ok(())
}

/// The length of the encoding at the start of `bytes` (its bitwise
/// complement if `complemented`: a descending field), or `None` if `bytes`
/// doesn't start with a whole encoding. Covers missing too, but no claims of
/// their own.
pub fn encoded_len(bytes: &[u8], complemented: bool) -> Option<usize> {
    let mut r = Reader {
        bytes,
        pos: 0,
        flip: if complemented { 0xFF } else { 0 },
    };
    let t = r.byte()?;
    match t {
        tag::MISSING => Some(1),
        _ => {
            r.payload(t)?;
            Some(r.pos)
        }
    }
}

/// Walks encodings without decoding them.
struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
    flip: u8,
}

impl Reader<'_> {
    fn byte(&mut self) -> Option<u8> {
        let b = *self.bytes.get(self.pos)? ^ self.flip;
        self.pos += 1;
        Some(b)
    }

    fn skip(&mut self, n: usize) -> Option<()> {
        let end = self.pos.checked_add(n)?;
        (end <= self.bytes.len()).then(|| self.pos = end)
    }

    /// An escaped string, through its `00 01` terminator.
    fn escaped(&mut self) -> Option<()> {
        loop {
            if self.byte()? == 0 {
                match self.byte()? {
                    0x01 => return Some(()),
                    0xFF => {}
                    _ => return None,
                }
            }
        }
    }

    fn payload(&mut self, t: u8) -> Option<()> {
        match t {
            tag::NULL => Some(()),
            tag::NUMBER => self.skip(16),
            tag::STRING => self.escaped(),
            tag::DOCUMENT => loop {
                let t = self.byte()?;
                if t == tag::END {
                    return Some(());
                }
                self.escaped()?;
                self.payload(t)?;
            },
            tag::ARRAY => loop {
                let t = self.byte()?;
                if t == tag::END {
                    return Some(());
                }
                self.payload(t)?;
            },
            tag::BINARY => {
                let mut len = [0; 4];
                for b in &mut len {
                    *b = self.byte()?;
                }
                self.skip(1 + u32::from_be_bytes(len) as usize)
            }
            tag::OBJECT_ID => self.skip(12),
            tag::BOOLEAN => self.skip(1),
            tag::DATE_TIME | tag::TIMESTAMP => self.skip(8),
            _ => None,
        }
    }
}

/// Complements the bytes from `start` on: a descending field.
pub fn complement_from(out: &mut [u8], start: usize) {
    for b in &mut out[start..] {
        *b = !*b;
    }
}

fn integer(i: i64, out: &mut Vec<u8>) {
    let d = i as f64;
    // `d` is at most 2^63, which fits an i128 exactly; the remainder is small.
    let remainder = (i as i128 - d as i128) as i64;
    out.extend_from_slice(&double_bits(d));
    out.extend_from_slice(&flip_i64(remainder));
}

fn double(d: f64, out: &mut Vec<u8>) {
    if d.is_nan() {
        // No other double encodes to all zeros (that would be a NaN), so
        // NaN sorts below -inf.
        out.extend_from_slice(&[0; 8]);
    } else {
        // `+ 0.0` turns -0 into 0.
        out.extend_from_slice(&double_bits(d + 0.0));
    }
    out.extend_from_slice(&flip_i64(0));
}

/// Order-preserving bytes of a non-NaN double.
fn double_bits(d: f64) -> [u8; 8] {
    let bits = d.to_bits();
    let ordered = if bits >> 63 == 1 {
        !bits
    } else {
        bits | (1 << 63)
    };
    ordered.to_be_bytes()
}

fn flip_i64(i: i64) -> [u8; 8] {
    ((i as u64) ^ (1 << 63)).to_be_bytes()
}

fn escaped(bytes: &[u8], out: &mut Vec<u8>) {
    for &b in bytes {
        out.push(b);
        if b == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0x00, 0x01]);
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;
    use bson::{doc, oid::ObjectId, spec::BinarySubtype, Binary, Document, Timestamp};

    fn enc(v: &Bson) -> Vec<u8> {
        let mut out = vec![];
        encode_value(v, &mut out).unwrap();
        out
    }

    // ---- a reference order, written independently of the encoding ----

    fn rank(v: &Bson) -> u8 {
        match v {
            Bson::Null => 1,
            Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) => 2,
            Bson::String(_) => 3,
            Bson::Document(_) => 4,
            Bson::Array(_) => 5,
            Bson::Binary(_) => 6,
            Bson::ObjectId(_) => 7,
            Bson::Boolean(_) => 8,
            Bson::DateTime(_) => 9,
            Bson::Timestamp(_) => 10,
            _ => unreachable!(),
        }
    }

    enum Num {
        Int(i64),
        Dbl(f64),
    }

    fn num(v: &Bson) -> Num {
        match v {
            Bson::Int32(i) => Num::Int(*i as i64),
            Bson::Int64(i) => Num::Int(*i),
            Bson::Double(d) => Num::Dbl(*d),
            _ => unreachable!(),
        }
    }

    /// Exact comparison of a double and an integer.
    fn cmp_dbl_int(d: f64, i: i64) -> Ordering {
        const TWO_63: f64 = 9_223_372_036_854_775_808.0;
        if d.is_nan() {
            return Ordering::Less;
        }
        if d < -TWO_63 {
            return Ordering::Less;
        }
        if d >= TWO_63 {
            return Ordering::Greater;
        }
        let t = d.trunc() as i64;
        t.cmp(&i).then(if d.fract() > 0.0 {
            Ordering::Greater
        } else if d.fract() < 0.0 {
            Ordering::Less
        } else {
            Ordering::Equal
        })
    }

    fn cmp_num(a: Num, b: Num) -> Ordering {
        match (a, b) {
            (Num::Int(a), Num::Int(b)) => a.cmp(&b),
            (Num::Dbl(a), Num::Int(b)) => cmp_dbl_int(a, b),
            (Num::Int(a), Num::Dbl(b)) => cmp_dbl_int(b, a).reverse(),
            (Num::Dbl(a), Num::Dbl(b)) => match (a.is_nan(), b.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                _ => a.partial_cmp(&b).unwrap(),
            },
        }
    }

    fn reference(a: &Bson, b: &Bson) -> Ordering {
        let by_rank = rank(a).cmp(&rank(b));
        if by_rank != Ordering::Equal {
            return by_rank;
        }
        match (a, b) {
            (Bson::Null, Bson::Null) => Ordering::Equal,
            (Bson::String(x), Bson::String(y)) => x.as_bytes().cmp(y.as_bytes()),
            (Bson::Document(x), Bson::Document(y)) => {
                for ((nx, vx), (ny, vy)) in x.iter().zip(y.iter()) {
                    let o = rank(vx)
                        .cmp(&rank(vy))
                        .then(nx.as_bytes().cmp(ny.as_bytes()))
                        .then(reference(vx, vy));
                    if o != Ordering::Equal {
                        return o;
                    }
                }
                x.len().cmp(&y.len())
            }
            (Bson::Array(x), Bson::Array(y)) => {
                for (vx, vy) in x.iter().zip(y.iter()) {
                    let o = reference(vx, vy);
                    if o != Ordering::Equal {
                        return o;
                    }
                }
                x.len().cmp(&y.len())
            }
            (Bson::Binary(x), Bson::Binary(y)) => x
                .bytes
                .len()
                .cmp(&y.bytes.len())
                .then(u8::from(x.subtype).cmp(&u8::from(y.subtype)))
                .then(x.bytes.cmp(&y.bytes)),
            (Bson::ObjectId(x), Bson::ObjectId(y)) => x.bytes().cmp(&y.bytes()),
            (Bson::Boolean(x), Bson::Boolean(y)) => x.cmp(y),
            (Bson::DateTime(x), Bson::DateTime(y)) => x.cmp(y),
            (Bson::Timestamp(x), Bson::Timestamp(y)) => {
                (x.time, x.increment).cmp(&(y.time, y.increment))
            }
            _ => cmp_num(num(a), num(b)),
        }
    }

    // ---- generated values ----

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            // xorshift64*
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn interesting_i64(r: &mut Rng) -> i64 {
        const EDGES: &[i64] = &[
            0,
            1,
            -1,
            2,
            i64::MAX,
            i64::MIN,
            i64::MAX - 1,
            i64::MIN + 1,
            1 << 53,
            (1 << 53) + 1,
            (1 << 53) + 2,
            (1 << 53) + 3,
            -(1 << 53) - 1,
            -(1 << 53) - 3,
            (1 << 62) + 511,
        ];
        match r.below(3) {
            0 => EDGES[r.below(EDGES.len() as u64) as usize],
            1 => r.below(7) as i64 - 3,
            _ => r.next() as i64,
        }
    }

    fn interesting_f64(r: &mut Rng) -> f64 {
        const EDGES: &[f64] = &[
            0.0,
            -0.0,
            0.5,
            -0.5,
            1.0,
            2.5,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::MIN_POSITIVE,
            -f64::MIN_POSITIVE,
            9_007_199_254_740_992.0,
            9_223_372_036_854_775_808.0,
            -9_223_372_036_854_775_808.0,
            1e300,
            -1e300,
        ];
        match r.below(3) {
            0 => EDGES[r.below(EDGES.len() as u64) as usize],
            1 => interesting_i64(r) as f64,
            _ => f64::from_bits(r.next()),
        }
    }

    fn string(r: &mut Rng) -> String {
        const ALPHABET: &[char] = &['\0', 'a', 'b', '\u{1}', 'ÿ', '€'];
        (0..r.below(4))
            .map(|_| ALPHABET[r.below(ALPHABET.len() as u64) as usize])
            .collect()
    }

    fn value(r: &mut Rng, depth: u32) -> Bson {
        let kinds = if depth > 2 { 11 } else { 13 };
        match r.below(kinds) {
            0 => Bson::Null,
            1 => Bson::Int32(interesting_i64(r) as i32),
            2 => Bson::Int64(interesting_i64(r)),
            3 => Bson::Double(interesting_f64(r)),
            4 => Bson::String(string(r)),
            5 => Bson::Binary(Binary {
                subtype: if r.below(2) == 0 {
                    BinarySubtype::Generic
                } else {
                    BinarySubtype::Uuid
                },
                bytes: string(r).into_bytes(),
            }),
            6 => Bson::ObjectId(ObjectId::from_bytes([r.below(3) as u8; 12])),
            7 => Bson::Boolean(r.below(2) == 0),
            8 => Bson::DateTime(bson::DateTime::from_millis(interesting_i64(r))),
            9 => Bson::Timestamp(Timestamp {
                time: r.below(3) as u32,
                increment: r.next() as u32,
            }),
            10 => Bson::Int32(r.below(3) as i32),
            11 => {
                let mut d = Document::new();
                for _ in 0..r.below(3) {
                    d.insert(string(r), value(r, depth + 1));
                }
                Bson::Document(d)
            }
            _ => Bson::Array((0..r.below(3)).map(|_| value(r, depth + 1)).collect()),
        }
    }

    #[test]
    fn byte_order_is_value_order() {
        let mut r = Rng(0x9E37_79B9_7F4A_7C15);
        let values: Vec<Bson> = (0..600).map(|_| value(&mut r, 0)).collect();
        for a in &values {
            let ea = enc(a);
            for b in &values {
                assert_eq!(
                    ea.cmp(&enc(b)),
                    reference(a, b),
                    "{a:?} vs {b:?}: {ea:?} vs {:?}",
                    enc(b)
                );
            }
        }
    }

    #[test]
    fn equal_numbers_share_an_encoding() {
        assert_eq!(enc(&Bson::Int32(1)), enc(&Bson::Int64(1)));
        assert_eq!(enc(&Bson::Int32(1)), enc(&Bson::Double(1.0)));
        assert_eq!(enc(&Bson::Double(0.0)), enc(&Bson::Double(-0.0)));
        assert_eq!(enc(&Bson::Double(f64::NAN)), enc(&Bson::Double(-f64::NAN)));
        assert_eq!(
            enc(&Bson::Int64(1 << 53)),
            enc(&Bson::Double(9_007_199_254_740_992.0))
        );
        // Above 2^53, integers that round to the same double stay apart.
        assert_ne!(
            enc(&Bson::Int64((1 << 53) + 1)),
            enc(&Bson::Double(9_007_199_254_740_992.0))
        );
        assert_ne!(enc(&Bson::Int64(i64::MAX)), enc(&Bson::Int64(i64::MAX - 1)));
        // Equal embedded values too, field order still mattering.
        assert_eq!(
            enc(&Bson::Document(doc! { "a": 1, "b": [2] })),
            enc(&Bson::Document(doc! { "a": 1.0, "b": [2_i64] }))
        );
        assert_ne!(
            enc(&Bson::Document(doc! { "a": 1, "b": 2 })),
            enc(&Bson::Document(doc! { "b": 2, "a": 1 }))
        );
    }

    #[test]
    fn encoded_len_measures_one_encoding() {
        let mut r = Rng(11);
        for _ in 0..400 {
            let v = value(&mut r, 0);
            let mut bytes = enc(&v);
            let len = bytes.len();
            bytes.extend_from_slice(b"\x00\x01tail");
            assert_eq!(encoded_len(&bytes, false), Some(len), "{v:?}");
            complement_from(&mut bytes, 0);
            assert_eq!(encoded_len(&bytes, true), Some(len), "{v:?}");
            assert_eq!(encoded_len(&enc(&v)[..len - 1], false), None, "{v:?}");
        }
        let mut entry = vec![];
        encode_missing(&mut entry);
        entry.extend_from_slice(&enc(&Bson::Null));
        assert_eq!(encoded_len(&entry, false), Some(1));
        assert_eq!(encoded_len(&entry[1..], false), Some(1));
    }

    #[test]
    fn encodings_are_prefix_free() {
        let mut r = Rng(7);
        let values: Vec<Vec<u8>> = (0..400).map(|_| enc(&value(&mut r, 0))).collect();
        for a in &values {
            for b in &values {
                if a != b {
                    assert!(!b.starts_with(a), "{a:?} is a prefix of {b:?}");
                }
            }
        }
    }

    #[test]
    fn complement_reverses_order() {
        let mut r = Rng(11);
        let values: Vec<Bson> = (0..200).map(|_| value(&mut r, 0)).collect();
        let desc = |v: &Bson| {
            let mut out = enc(v);
            complement_from(&mut out, 0);
            out
        };
        for a in &values {
            for b in &values {
                assert_eq!(desc(a).cmp(&desc(b)), reference(a, b).reverse());
            }
        }
    }

    #[test]
    fn embedded_documents_order_by_type_then_name() {
        // A number is below a string whatever the field names.
        assert!(enc(&Bson::Document(doc! { "b": 1 })) < enc(&Bson::Document(doc! { "a": "x" })));
        // Names decide between values of one type.
        assert!(enc(&Bson::Document(doc! { "a": 9 })) < enc(&Bson::Document(doc! { "b": 1 })));
        // Numbers are one type.
        assert!(
            enc(&Bson::Document(doc! { "a": 2_i64 })) < enc(&Bson::Document(doc! { "b": 1.5 }))
        );
    }

    #[test]
    fn binary_orders_by_length_then_subtype_then_bytes() {
        let bin = |subtype: BinarySubtype, bytes: &[u8]| {
            enc(&Bson::Binary(Binary {
                subtype,
                bytes: bytes.to_vec(),
            }))
        };
        assert!(bin(BinarySubtype::Uuid, &[]) < bin(BinarySubtype::Generic, &[0]));
        assert!(bin(BinarySubtype::Generic, &[9]) < bin(BinarySubtype::Uuid, &[0]));
        assert!(bin(BinarySubtype::Generic, &[0, 9]) < bin(BinarySubtype::Generic, &[1, 0]));
    }

    #[test]
    fn missing_sorts_first_whole_arrays_are_distinct_and_unsupported_types_fail() {
        let mut missing = vec![];
        encode_missing(&mut missing);
        assert!(missing < enc(&Bson::Null));
        assert!(missing < enc(&Bson::Double(f64::NAN)));
        // An array claimed whole isn't an array that is an element.
        for v in [Bson::Array(vec![]), Bson::Array(vec![Bson::Null])] {
            let mut whole = vec![];
            encode_whole_array(&v, &mut whole).unwrap();
            assert_ne!(whole, enc(&v));
        }
        assert!(enc(&Bson::String("".into())) < enc(&Bson::Array(vec![])));
        for v in [
            Bson::MinKey,
            Bson::MaxKey,
            Bson::Undefined,
            Bson::JavaScriptCode("x".into()),
            Bson::Decimal128(bson::Decimal128::from_bytes([0; 16])),
        ] {
            assert!(encode_value(&v, &mut vec![]).is_err(), "{v:?}");
        }
        // Nested too.
        assert!(encode_value(&Bson::Array(vec![Bson::MinKey]), &mut vec![]).is_err());
    }
}
