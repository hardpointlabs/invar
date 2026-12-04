//! Index bounds: which keys of an index a read wants, as ranges of values
//! (query planning RFC, "Bounds").
//!
//! A host speaks in values, never bytes. An [`IndexBounds`] holds one
//! [`FieldBounds`] per index field: a list of [`Interval`]s of values, each
//! running from a start [`Endpoint`] to an end one in ascending value order,
//! whatever the field's direction. [`KeyRanges`] turns them into the byte
//! ranges of the index's keys, complementing descending fields.
//!
//! # Shape
//!
//! Fields before the last bounded one must hold only points (one value
//! each, or the empty array entry), and fields after it must be
//! [`FieldBounds::all`]. The key ranges are then the cross product of the
//! leading fields' points with the last bounded field's intervals. Other
//! bounds are [`Error::UnsupportedBounds`].
//!
//! Bounds are only ever a superset of what a read needs: a host that can't
//! bound a field precisely leaves it `all()`. Nothing here cuts a range
//! short.
//!
//! # Positions
//!
//! Every endpoint is a position in byte space: just before, or just after,
//! every key that starts with some bytes (a value's encoding, or a type
//! class's tag, or nothing at all). Comparing positions is how intervals
//! intersect ([`FieldBounds::intersect`]) and how they become key ranges.

use std::cmp::Ordering;

use crate::error::Error;
use crate::index::definition::{Direction, IndexDefinition};
use crate::index::encoding::{encode_value, tag};
use crate::index::extract::extract;
use crate::model::{Document, Value};

/// A group of values that sort together in an index, below or above every
/// value of another class. Ranges in a host's filters usually stay within
/// one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeClass {
    /// A missing field, when an index doesn't key it as null.
    Missing,
    Null,
    Number,
    String,
    Document,
    Array,
    Binary,
    ObjectId,
    Boolean,
    DateTime,
    Timestamp,
}

impl TypeClass {
    /// The class of `v`, or `None` for a type indexes don't hold.
    pub fn of(v: &Value) -> Option<TypeClass> {
        Some(match v {
            Value::Null => TypeClass::Null,
            Value::Int32(_) | Value::Int64(_) | Value::Double(_) => TypeClass::Number,
            Value::String(_) => TypeClass::String,
            Value::Document(_) => TypeClass::Document,
            Value::Array(_) => TypeClass::Array,
            Value::Binary(_) => TypeClass::Binary,
            Value::ObjectId(_) => TypeClass::ObjectId,
            Value::Boolean(_) => TypeClass::Boolean,
            Value::DateTime(_) => TypeClass::DateTime,
            Value::Timestamp(_) => TypeClass::Timestamp,
            _ => return None,
        })
    }

    fn tag(self) -> u8 {
        match self {
            TypeClass::Missing => tag::MISSING,
            TypeClass::Null => tag::NULL,
            TypeClass::Number => tag::NUMBER,
            TypeClass::String => tag::STRING,
            TypeClass::Document => tag::DOCUMENT,
            TypeClass::Array => tag::ARRAY,
            TypeClass::Binary => tag::BINARY,
            TypeClass::ObjectId => tag::OBJECT_ID,
            TypeClass::Boolean => tag::BOOLEAN,
            TypeClass::DateTime => tag::DATE_TIME,
            TypeClass::Timestamp => tag::TIMESTAMP,
        }
    }

    fn name(self) -> &'static str {
        match self {
            TypeClass::Missing => "missing",
            TypeClass::Null => "null",
            TypeClass::Number => "numbers",
            TypeClass::String => "strings",
            TypeClass::Document => "documents",
            TypeClass::Array => "arrays",
            TypeClass::Binary => "binary",
            TypeClass::ObjectId => "ObjectIds",
            TypeClass::Boolean => "booleans",
            TypeClass::DateTime => "dates",
            TypeClass::Timestamp => "timestamps",
        }
    }
}

/// One end of an [`Interval`], in ascending value order.
#[derive(Debug, Clone, PartialEq)]
pub enum Endpoint {
    Value {
        value: Value,
        inclusive: bool,
    },
    /// Below every value of the class.
    StartOf(TypeClass),
    /// Above every value of the class.
    EndOf(TypeClass),
    /// The entry of a field holding an empty array (which sorts below every
    /// value). Inclusive.
    EmptyArray,
    /// Below everything.
    Min,
    /// Above everything.
    Max,
}

/// The values from `start` to `end`, in ascending value order.
#[derive(Debug, Clone, PartialEq)]
pub struct Interval {
    pub start: Endpoint,
    pub end: Endpoint,
}

impl Interval {
    /// Just `value`.
    pub fn point(value: Value) -> Self {
        Self {
            start: Endpoint::Value {
                value: value.clone(),
                inclusive: true,
            },
            end: Endpoint::Value {
                value,
                inclusive: true,
            },
        }
    }

    /// Just the entry of a field holding an empty array.
    pub fn empty_array() -> Self {
        Self {
            start: Endpoint::EmptyArray,
            end: Endpoint::EmptyArray,
        }
    }

    /// Every key.
    pub fn all() -> Self {
        Self {
            start: Endpoint::Min,
            end: Endpoint::Max,
        }
    }

    /// Whether this is one value, or the empty array entry.
    pub fn is_point(&self) -> Result<bool, Error> {
        Ok(match (&self.start, &self.end) {
            (Endpoint::EmptyArray, Endpoint::EmptyArray) => true,
            (
                Endpoint::Value {
                    value: a,
                    inclusive: true,
                },
                Endpoint::Value {
                    value: b,
                    inclusive: true,
                },
            ) => encode(a)? == encode(b)?,
            _ => false,
        })
    }

    fn positions(&self) -> Result<(Position, Position), Error> {
        Ok((
            Position::of(&self.start, true)?,
            Position::of(&self.end, false)?,
        ))
    }
}

/// The intervals of one index field: a union.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldBounds(Vec<Interval>);

impl FieldBounds {
    pub fn new(intervals: Vec<Interval>) -> Self {
        Self(intervals)
    }

    /// Every key: the field isn't bounded.
    pub fn all() -> Self {
        Self(vec![Interval::all()])
    }

    pub fn intervals(&self) -> &[Interval] {
        &self.0
    }

    /// Whether this is [`FieldBounds::all`].
    pub fn is_all(&self) -> bool {
        self.0.iter().any(|i| i == &Interval::all())
    }

    /// Whether every interval is a point (true of no intervals at all).
    pub fn is_points(&self) -> Result<bool, Error> {
        for interval in &self.0 {
            if !interval.is_point()? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The values in both: each interval of one intersected with each of
    /// the other, empty results left out.
    pub fn intersect(&self, other: &FieldBounds) -> Result<FieldBounds, Error> {
        let mut out = vec![];
        for a in &self.0 {
            let (a_start, a_end) = a.positions()?;
            for b in &other.0 {
                let (b_start, b_end) = b.positions()?;
                let (start, start_pos) = if a_start >= b_start {
                    (&a.start, &a_start)
                } else {
                    (&b.start, &b_start)
                };
                let (end, end_pos) = if a_end <= b_end {
                    (&a.end, &a_end)
                } else {
                    (&b.end, &b_end)
                };
                if start_pos < end_pos {
                    out.push(Interval {
                        start: start.clone(),
                        end: end.clone(),
                    });
                }
            }
        }
        Ok(FieldBounds(out))
    }
}

/// What part of an index a read wants: one [`FieldBounds`] per index field,
/// in the index's field order.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexBounds {
    pub fields: Vec<FieldBounds>,
}

impl IndexBounds {
    /// Every key of an index with `n` fields.
    pub fn all(n: usize) -> Self {
        Self {
            fields: vec![FieldBounds::all(); n],
        }
    }
}

fn encode(v: &Value) -> Result<Vec<u8>, Error> {
    let mut out = vec![];
    encode_value(v, &mut out).map_err(|u| {
        Error::UnsupportedBounds(format!("can't bound an index by a value of type {:?}", u.0))
    })?;
    Ok(out)
}

/// Where a position is relative to the keys starting with its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Before,
    After,
}

/// A position in byte space: just before, or just after, every key that
/// starts with `bytes`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Position {
    bytes: Vec<u8>,
    side: Side,
}

impl Position {
    /// Where an endpoint is, as the start (`lower`) or end of an interval.
    fn of(endpoint: &Endpoint, lower: bool) -> Result<Position, Error> {
        let (bytes, side) = match endpoint {
            Endpoint::Value { value, inclusive } => {
                let side = if *inclusive == lower {
                    Side::Before
                } else {
                    Side::After
                };
                (encode(value)?, side)
            }
            Endpoint::StartOf(class) => (vec![class.tag()], Side::Before),
            Endpoint::EndOf(class) => (vec![class.tag()], Side::After),
            Endpoint::EmptyArray if lower => (vec![tag::EMPTY_ARRAY], Side::Before),
            Endpoint::EmptyArray => (vec![tag::EMPTY_ARRAY], Side::After),
            Endpoint::Min => (vec![], Side::Before),
            Endpoint::Max => (vec![], Side::After),
        };
        Ok(Position { bytes, side })
    }

    /// The same position in a descending field's complemented bytes, where
    /// before and after swap.
    fn complemented(&self) -> Position {
        Position {
            bytes: self.bytes.iter().map(|b| !b).collect(),
            side: match self.side {
                Side::Before => Side::After,
                Side::After => Side::Before,
            },
        }
    }

    /// The smallest key at or after this position, under `prefix`; `None`
    /// if no key is (the position is after everything).
    fn key_after(&self, prefix: &[u8]) -> Option<Vec<u8>> {
        let mut key = [prefix, &self.bytes].concat();
        match self.side {
            Side::Before => Some(key),
            Side::After => {
                while let Some(last) = key.pop() {
                    if last < 0xFF {
                        key.push(last + 1);
                        return Some(key);
                    }
                }
                None
            }
        }
    }
}

impl Ord for Position {
    fn cmp(&self, other: &Self) -> Ordering {
        let common = self.bytes.len().min(other.bytes.len());
        match self.bytes[..common].cmp(&other.bytes[..common]) {
            Ordering::Equal => {}
            ord => return ord,
        }
        match self.bytes.len().cmp(&other.bytes.len()) {
            Ordering::Equal => self.side.cmp(&other.side),
            // `self` is a prefix of `other`: before it, or after all of it.
            Ordering::Less => match self.side {
                Side::Before => Ordering::Less,
                Side::After => Ordering::Greater,
            },
            Ordering::Greater => match other.side {
                Side::Before => Ordering::Greater,
                Side::After => Ordering::Less,
            },
        }
    }
}

impl PartialOrd for Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A half-open range of keys: from `start`, up to `end` (to the end of the
/// index if `None`). Keys are without the index's entry prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && self.end.as_deref().is_none_or(|end| key < end)
    }
}

/// [`IndexBounds`] as sorted, disjoint ranges of one index's keys.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyRanges {
    ranges: Vec<KeyRange>,
}

impl KeyRanges {
    pub fn new(def: &IndexDefinition, bounds: &IndexBounds) -> Result<Self, Error> {
        if bounds.fields.len() != def.fields.len() {
            return Err(Error::UnsupportedBounds(format!(
                "{} field bounds for an index of {} fields",
                bounds.fields.len(),
                def.fields.len()
            )));
        }
        // The last bounded field: the leading fields are points, the rest all.
        let last = bounds.fields.iter().rposition(|f| !f.is_all()).unwrap_or(0);
        let mut prefixes = vec![vec![]];
        for (field, def_field) in bounds.fields[..last].iter().zip(&def.fields) {
            if !field.is_points()? {
                return Err(Error::UnsupportedBounds(
                    "only the last bounded field may hold ranges".into(),
                ));
            }
            let mut next = vec![];
            for prefix in &prefixes {
                for interval in field.intervals() {
                    let (start, _) = interval.positions()?;
                    let mut bytes = start.bytes;
                    if def_field.direction == Direction::Desc {
                        bytes.iter_mut().for_each(|b| *b = !*b);
                    }
                    next.push([prefix.as_slice(), &bytes].concat());
                }
            }
            prefixes = next;
        }

        let desc = def.fields[last].direction == Direction::Desc;
        let mut ranges = vec![];
        for prefix in &prefixes {
            for interval in bounds.fields[last].intervals() {
                let (start, end) = interval.positions()?;
                let (start, end) = if desc {
                    (end.complemented(), start.complemented())
                } else {
                    (start, end)
                };
                let Some(start) = start.key_after(prefix) else {
                    continue;
                };
                let end = end.key_after(prefix);
                if end.as_ref().is_some_and(|end| *end <= start) {
                    continue;
                }
                ranges.push(KeyRange { start, end });
            }
        }

        // Sorted and merged, so that no key is in two ranges.
        ranges.sort_by(|a, b| a.start.cmp(&b.start));
        let mut merged: Vec<KeyRange> = vec![];
        for range in ranges {
            match merged.last_mut() {
                Some(prev) if prev.end.as_ref().is_none_or(|end| *end >= range.start) => {
                    prev.end = match (prev.end.take(), range.end) {
                        (Some(a), Some(b)) => Some(a.max(b)),
                        _ => None,
                    };
                }
                _ => merged.push(range),
            }
        }
        Ok(Self { ranges: merged })
    }

    pub(crate) fn ranges(&self) -> &[KeyRange] {
        &self.ranges
    }

    /// Whether the key (without the entry prefix) is within the bounds.
    pub fn contains(&self, key: &[u8]) -> bool {
        let i = self.ranges.partition_point(|r| r.start.as_slice() <= key);
        i > 0 && self.ranges[i - 1].contains(key)
    }

    /// `doc`'s keys for `def` (as writes produce them) that are within the
    /// bounds, ascending: the order of the index.
    pub fn keys_in(&self, def: &IndexDefinition, doc: &Document) -> Result<Vec<Vec<u8>>, Error> {
        Ok(extract(def, doc)?
            .keys
            .into_keys()
            .filter(|k| self.contains(k))
            .collect())
    }
}

/// `doc`'s keys for `def`, restricted to `bounds`, ascending. A document
/// whose keys `def` can't extract is an error (an index never holds one).
pub fn keys_in_bounds(
    def: &IndexDefinition,
    bounds: &IndexBounds,
    doc: &Document,
) -> Result<Vec<Vec<u8>>, Error> {
    KeyRanges::new(def, bounds)?.keys_in(def, doc)
}

impl std::fmt::Display for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Endpoint::Value { value, .. } => write!(f, "{value}"),
            Endpoint::StartOf(c) => write!(f, "start of {}", c.name()),
            Endpoint::EndOf(c) => write!(f, "end of {}", c.name()),
            Endpoint::EmptyArray => f.write_str("empty array"),
            Endpoint::Min => f.write_str("MinKey"),
            Endpoint::Max => f.write_str("MaxKey"),
        }
    }
}

impl std::fmt::Display for Interval {
    /// `[a, b]`, with `(` or `)` for an exclusive end.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let open = match &self.start {
            Endpoint::Value {
                inclusive: false, ..
            }
            | Endpoint::EndOf(_) => '(',
            _ => '[',
        };
        let close = match &self.end {
            Endpoint::Value {
                inclusive: false, ..
            }
            | Endpoint::StartOf(_) => ')',
            _ => ']',
        };
        write!(f, "{open}{}, {}{close}", self.start, self.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::definition::{IndexField, IndexOptions, IndexState};
    use crate::path::DocumentPath;
    use bson::{doc, Bson};

    fn def(fields: &[(&str, Direction)]) -> IndexDefinition {
        IndexDefinition {
            id: 1,
            name: "i".into(),
            kind: "ordered".into(),
            fields: fields
                .iter()
                .map(|(p, d)| IndexField::new(DocumentPath::fields(p.split('.')), *d))
                .collect(),
            options: IndexOptions {
                unique: false,
                missing_as_null: true,
            },
            multikey: vec![false; fields.len()],
            state: IndexState::Ready,
            format: 1,
        }
    }

    fn v(value: Bson, inclusive: bool) -> Endpoint {
        Endpoint::Value { value, inclusive }
    }

    fn range(start: Endpoint, end: Endpoint) -> Interval {
        Interval { start, end }
    }

    fn gt(x: i32) -> Interval {
        range(v(Bson::Int32(x), false), Endpoint::EndOf(TypeClass::Number))
    }

    fn lte(x: i32) -> Interval {
        range(
            Endpoint::StartOf(TypeClass::Number),
            v(Bson::Int32(x), true),
        )
    }

    /// Which of `docs` have a key within `bounds` for `def`.
    fn matching(def: &IndexDefinition, bounds: Vec<FieldBounds>, docs: &[Document]) -> Vec<i32> {
        let ranges = KeyRanges::new(def, &IndexBounds { fields: bounds }).unwrap();
        docs.iter()
            .filter(|d| !ranges.keys_in(def, d).unwrap().is_empty())
            .map(|d| d.get_i32("_id").unwrap())
            .collect()
    }

    fn docs() -> Vec<Document> {
        vec![
            doc! {"_id": 1, "a": 1, "b": "x"},
            doc! {"_id": 2, "a": 5, "b": "y"},
            doc! {"_id": 3, "a": 5.5, "b": "x"},
            doc! {"_id": 4, "a": 10, "b": "z"},
            doc! {"_id": 5, "a": "5", "b": "x"},
            doc! {"_id": 6, "b": "y"},
            doc! {"_id": 7, "a": null, "b": "x"},
            doc! {"_id": 8, "a": [], "b": "x"},
            doc! {"_id": 9, "a": [3, 20], "b": "y"},
            doc! {"_id": 10, "a": [[]], "b": "y"},
        ]
    }

    #[test]
    fn ranges_within_a_class_points_and_the_empty_array_entry() {
        for dir in [Direction::Asc, Direction::Desc] {
            let d = def(&[("a", dir)]);
            let one = |i: Interval| matching(&d, vec![FieldBounds::new(vec![i])], &docs());
            assert_eq!(one(gt(5)), [3, 4, 9], "{dir:?}");
            assert_eq!(one(lte(5)), [1, 2, 9], "{dir:?}");
            assert_eq!(one(Interval::point(Bson::Double(5.0))), [2], "{dir:?}");
            // Missing is keyed as null.
            assert_eq!(one(Interval::point(Bson::Null)), [6, 7], "{dir:?}");
            assert_eq!(one(Interval::empty_array()), [8], "{dir:?}");
            assert_eq!(
                one(Interval::point(Bson::Array(vec![]))),
                [10],
                "an element that is [] is not the empty array entry ({dir:?})"
            );
            assert_eq!(
                one(range(
                    Endpoint::StartOf(TypeClass::String),
                    Endpoint::EndOf(TypeClass::String)
                )),
                [5],
                "{dir:?}"
            );
            assert_eq!(one(Interval::all()).len(), docs().len(), "{dir:?}");
            assert_eq!(
                one(range(v(Bson::Int32(5), false), v(Bson::Int32(5), false))),
                Vec::<i32>::new(),
                "{dir:?}"
            );
            // Several intervals are a union.
            assert_eq!(
                matching(
                    &d,
                    vec![FieldBounds::new(vec![gt(9), Interval::point(Bson::Null)])],
                    &docs()
                ),
                [4, 6, 7, 9],
                "{dir:?}"
            );
            assert_eq!(
                matching(&d, vec![FieldBounds::new(vec![])], &docs()),
                Vec::<i32>::new()
            );
        }
    }

    #[test]
    fn compound_bounds_are_a_cross_product() {
        for (da, db) in [
            (Direction::Asc, Direction::Asc),
            (Direction::Asc, Direction::Desc),
            (Direction::Desc, Direction::Asc),
            (Direction::Desc, Direction::Desc),
        ] {
            let d = def(&[("b", da), ("a", db)]);
            let points = FieldBounds::new(vec![
                Interval::point(Bson::String("x".into())),
                Interval::point(Bson::String("y".into())),
            ]);
            assert_eq!(
                matching(
                    &d,
                    vec![points.clone(), FieldBounds::new(vec![gt(4)])],
                    &docs()
                ),
                [2, 3, 9],
                "{da:?} {db:?}"
            );
            assert_eq!(
                matching(&d, vec![points.clone(), FieldBounds::all()], &docs()),
                [1, 2, 3, 5, 6, 7, 8, 9, 10],
                "{da:?} {db:?}"
            );
            // A range before the last bounded field is refused.
            assert!(matches!(
                KeyRanges::new(
                    &d,
                    &IndexBounds {
                        fields: vec![FieldBounds::new(vec![gt(1)]), points.clone()]
                    }
                ),
                Err(Error::UnsupportedBounds(_))
            ));
        }
    }

    #[test]
    fn ranges_are_sorted_and_disjoint() {
        let d = def(&[("a", Direction::Asc)]);
        let ranges = KeyRanges::new(
            &d,
            &IndexBounds {
                fields: vec![FieldBounds::new(vec![
                    gt(5),
                    Interval::point(Bson::Int32(1)),
                    gt(7),
                    lte(0),
                ])],
            },
        )
        .unwrap();
        let r = ranges.ranges();
        assert_eq!(r.len(), 3);
        for pair in r.windows(2) {
            assert!(pair[0].end.as_ref().unwrap() < &pair[1].start);
        }
    }

    #[test]
    fn intersections() {
        let both = FieldBounds::new(vec![gt(2)])
            .intersect(&FieldBounds::new(vec![lte(5)]))
            .unwrap();
        assert_eq!(
            both.intervals(),
            [range(v(Bson::Int32(2), false), v(Bson::Int32(5), true))]
        );
        let d = def(&[("a", Direction::Asc)]);
        assert_eq!(matching(&d, vec![both], &docs()), [2, 9]);
        // A point within a range stays a point.
        let point = FieldBounds::new(vec![Interval::point(Bson::Int32(5))])
            .intersect(&FieldBounds::new(vec![gt(1)]))
            .unwrap();
        assert!(point.is_points().unwrap());
        assert_eq!(point.intervals().len(), 1);
        // Disjoint: nothing.
        let none = FieldBounds::new(vec![gt(5)])
            .intersect(&FieldBounds::new(vec![lte(5)]))
            .unwrap();
        assert!(none.intervals().is_empty());
        // Classes don't overlap.
        let strings = FieldBounds::new(vec![range(
            Endpoint::StartOf(TypeClass::String),
            Endpoint::EndOf(TypeClass::String),
        )]);
        assert!(strings
            .intersect(&FieldBounds::new(vec![gt(1)]))
            .unwrap()
            .intervals()
            .is_empty());
        assert_eq!(
            FieldBounds::all().intersect(&strings).unwrap(),
            strings,
            "all() is the identity"
        );
    }

    #[test]
    fn positions_order_prefixes_around_their_extensions() {
        let p = |bytes: &[u8], side| Position {
            bytes: bytes.to_vec(),
            side,
        };
        assert!(p(&[1], Side::Before) < p(&[1, 0], Side::Before));
        assert!(p(&[1], Side::After) > p(&[1, 0xFF], Side::After));
        assert!(p(&[1, 5], Side::After) < p(&[2], Side::Before));
        assert!(p(&[], Side::Before) < p(&[0], Side::Before));
        assert!(p(&[], Side::After) > p(&[0xFF, 0xFF], Side::After));
        assert_eq!(p(&[], Side::After).key_after(&[]), None);
        assert_eq!(p(&[1, 0xFF], Side::After).key_after(&[7]), Some(vec![7, 2]));
    }

    #[test]
    fn display() {
        assert_eq!(gt(5).to_string(), "(5, end of numbers]");
        assert_eq!(lte(5).to_string(), "[start of numbers, 5]");
        assert_eq!(Interval::all().to_string(), "[MinKey, MaxKey]");
    }
}
