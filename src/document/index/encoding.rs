//! Index key encoding, format version 1: order-preserving bytes for values.
//!
//! Each value is `tag ++ payload`, self-delimiting (no encoding is a proper
//! prefix of another), so the encodings of a compound key's fields can be
//! concatenated and a document id can follow them raw. Comparing two
//! encodings bytewise orders the values:
//!
//! ```text
//! missing < null < numbers < strings < documents < arrays < binary
//!         < ObjectIds < booleans < datetimes < timestamps
//! ```
//!
//! | Type | Tag | Payload |
//! |---|---|---|
//! | missing | `01` | none |
//! | null | `02` | none |
//! | number (`Int32`, `Int64`, `Double`) | `10` | 8 bytes: the value as a double, order-preserving (sign bit flipped for positives, every bit for negatives); then 8 bytes: the exact integer minus that double, as a sign-flipped `i64`. `-0` is `0`; NaN is 16 zero bytes and sorts first |
//! | string | `20` | UTF-8, `00` escaped as `00 FF`, terminated `00 01` |
//! | document | `30` | per field: `01`, the name as for a string, the value's encoding; then `00` |
//! | array | `40` | each element's encoding, then `00` |
//! | binary | `50` | the subtype byte, then the bytes as for a string |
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
//! Documents order field by field (name, then value), arrays element by
//! element, and a shorter one first when one is a prefix of the other.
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
pub const FORMAT: u16 = 1;

mod tag {
    /// Ends a document or array. Lower than every tag.
    pub const END: u8 = 0x00;
    /// Starts each field of a document.
    pub const FIELD: u8 = 0x01;
    pub const MISSING: u8 = 0x01;
    pub const NULL: u8 = 0x02;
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

/// Appends the encoding of a missing value.
pub fn encode_missing(out: &mut Vec<u8>) {
    out.push(tag::MISSING);
}

/// Appends the encoding of `v`.
pub fn encode_value(v: &Bson, out: &mut Vec<u8>) -> Result<(), Unsupported> {
    match v {
        Bson::Null => out.push(tag::NULL),
        Bson::Int32(i) => integer(*i as i64, out),
        Bson::Int64(i) => integer(*i, out),
        Bson::Double(d) => double(*d, out),
        Bson::String(s) => {
            out.push(tag::STRING);
            escaped(s.as_bytes(), out);
        }
        Bson::Document(d) => {
            out.push(tag::DOCUMENT);
            for (name, value) in d {
                out.push(tag::FIELD);
                escaped(name.as_bytes(), out);
                encode_value(value, out)?;
            }
            out.push(tag::END);
        }
        Bson::Array(items) => {
            out.push(tag::ARRAY);
            for item in items {
                encode_value(item, out)?;
            }
            out.push(tag::END);
        }
        Bson::Binary(b) => {
            out.push(tag::BINARY);
            out.push(u8::from(b.subtype));
            escaped(&b.bytes, out);
        }
        Bson::ObjectId(oid) => {
            out.push(tag::OBJECT_ID);
            out.extend_from_slice(&oid.bytes());
        }
        Bson::Boolean(b) => {
            out.push(tag::BOOLEAN);
            out.push(*b as u8);
        }
        Bson::DateTime(dt) => {
            out.push(tag::DATE_TIME);
            out.extend_from_slice(&flip_i64(dt.timestamp_millis()));
        }
        Bson::Timestamp(ts) => {
            out.push(tag::TIMESTAMP);
            out.extend_from_slice(&ts.time.to_be_bytes());
            out.extend_from_slice(&ts.increment.to_be_bytes());
        }
        other => return Err(Unsupported(other.element_type())),
    }
    Ok(())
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
    out.push(tag::NUMBER);
    out.extend_from_slice(&double_bits(d));
    out.extend_from_slice(&flip_i64(remainder));
}

fn double(d: f64, out: &mut Vec<u8>) {
    out.push(tag::NUMBER);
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
                    let o = nx.as_bytes().cmp(ny.as_bytes()).then(reference(vx, vy));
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
            (Bson::Binary(x), Bson::Binary(y)) => u8::from(x.subtype)
                .cmp(&u8::from(y.subtype))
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
    fn missing_sorts_first_and_unsupported_types_fail() {
        let mut missing = vec![];
        encode_missing(&mut missing);
        assert!(missing < enc(&Bson::Null));
        assert!(missing < enc(&Bson::Double(f64::NAN)));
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
