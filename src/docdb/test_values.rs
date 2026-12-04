//! Generated BSON values for tests that hold docdb's comparisons (filter,
//! sort) to the `document` crate's index key encoding.

use bson::{oid::ObjectId, spec::BinarySubtype, Binary, Bson, Document, Timestamp};
use document::index::encoding::encode_value;

/// xorshift64*: deterministic values without a dependency.
pub(crate) struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    pub fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize]
    }
}

fn small_string(r: &mut Rng) -> String {
    (0..r.below(3))
        .map(|_| r.pick(&['\0', 'a', 'b', 'é']))
        .collect()
}

/// A value of a type an index can hold. Few distinct values per type,
/// so that ties and near-ties are common.
pub(crate) fn indexable(r: &mut Rng, depth: u32) -> Bson {
    let kinds = if depth >= 2 { 11 } else { 13 };
    match r.below(kinds) {
        0 => Bson::Null,
        1 => Bson::Int32(r.pick(&[-1, 0, 1, 2])),
        2 => Bson::Int64(r.pick(&[1, 2, 1 << 53, (1 << 53) + 1, i64::MIN])),
        3 => Bson::Double(r.pick(&[
            f64::NAN,
            f64::NEG_INFINITY,
            -0.0,
            0.5,
            1.0,
            9_007_199_254_740_992.0,
        ])),
        4 => Bson::String(small_string(r)),
        5 => Bson::Binary(Binary {
            subtype: r.pick(&[BinarySubtype::Generic, BinarySubtype::Uuid]),
            bytes: small_string(r).into_bytes(),
        }),
        6 => Bson::ObjectId(ObjectId::from_bytes([r.below(3) as u8; 12])),
        7 => Bson::Boolean(r.below(2) == 0),
        8 => Bson::DateTime(bson::DateTime::from_millis(r.pick(&[-5, 0, 5]))),
        9 => Bson::Timestamp(Timestamp {
            time: r.below(2) as u32,
            increment: r.below(2) as u32,
        }),
        10 => Bson::Int32(r.below(3) as i32),
        11 => {
            let mut d = Document::new();
            for _ in 0..r.below(3) {
                d.insert(r.pick(&["a", "b"]), indexable(r, depth + 1));
            }
            Bson::Document(d)
        }
        _ => Bson::Array((0..r.below(3)).map(|_| indexable(r, depth + 1)).collect()),
    }
}

pub(crate) fn encoded(v: &Bson) -> Vec<u8> {
    let mut out = vec![];
    encode_value(v, &mut out).unwrap();
    out
}
