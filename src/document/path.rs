//! Paths into a document, and the resolver that follows them.
//!
//! Only field steps exist so far. A field step whose name is a
//! [`canonical_index`] is also an array position when it meets an array, as
//! dotted notation reads it (the array paths RFC). The document storage RFC's
//! other segments (explicit index, wildcard, descend) and its provenance
//! (`ConcretePath`) come when something needs them.
//!
//! [`resolve`] is the one reading of a path that everything an index read
//! must agree with uses: a host's filters and sorts, and index extraction
//! ([`key_values`]). What a unique index refuses follows a reading of its own
//! ([`claims`]).

use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::model::{Document, Value};

/// One step of a [`DocumentPath`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Segment {
    /// The named field of a document (on an array, of each document in it,
    /// and also a position if the name is a [`canonical_index`]).
    Field(String),
}

impl AsRef<str> for Segment {
    fn as_ref(&self) -> &str {
        let Segment::Field(name) = self;
        name
    }
}

/// A path from a document's root to a value in it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DocumentPath(Vec<Segment>);

impl DocumentPath {
    pub fn new(segments: Vec<Segment>) -> Self {
        Self(segments)
    }

    /// A path of field steps, one per name.
    pub fn fields<S: Into<String>>(names: impl IntoIterator<Item = S>) -> Self {
        Self(
            names
                .into_iter()
                .map(|n| Segment::Field(n.into()))
                .collect(),
        )
    }

    pub fn segments(&self) -> &[Segment] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for DocumentPath {
    /// Field names joined by `.`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, Segment::Field(name)) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(".")?;
            }
            f.write_str(name)?;
        }
        Ok(())
    }
}

/// What a path found at one place in a document.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Found<'a> {
    /// A value at the end of the path. An array there stands for itself and
    /// for each of its elements.
    Value(&'a Value),
    /// An array (always a [`Value::Array`]) the last step took by its
    /// position in another. It stands for itself only: its elements aren't
    /// looked at.
    Positional(&'a Value),
    /// A document on the way didn't have the next field, or a value on the
    /// way was neither a document nor an array.
    Missing,
}

/// Receives what [`resolve`] finds.
pub trait Visitor<'a> {
    fn found(&mut self, found: Found<'a>);

    /// An array the path met, stepping through it or finding it at the end
    /// as a [`Found::Value`] (always a [`Value::Array`]). Its address tells it apart from any
    /// other array in the document.
    fn array(&mut self, _array: &'a Value) {}
}

impl<'a, F: FnMut(Found<'a>)> Visitor<'a> for F {
    fn found(&mut self, found: Found<'a>) {
        self(found)
    }
}

/// A step name that is also an array position: `0`, or digits without a
/// leading zero, that fit in `usize`.
pub fn canonical_index(name: &str) -> Option<usize> {
    let bytes = name.as_bytes();
    match bytes {
        [b'0'] => Some(0),
        [b'1'..=b'9', rest @ ..] if rest.iter().all(u8::is_ascii_digit) => name.parse().ok(),
        _ => None,
    }
}

/// Follows `path`, a list of field names, through `doc` with implicit array
/// traversal (the array paths RFC, "The resolver"), and calls `visitor` with
/// everything it finds:
///
/// * on a document, a step takes the named field, or finds
///   [`Found::Missing`] if there is none;
/// * on an array, a step applies to each element that is a document, as on a
///   document; other elements contribute nothing. If the step's name is a
///   [`canonical_index`] it also takes the element at that position, if
///   there is one and it is a document or an array (or the step is the
///   last);
/// * on any other value, the path finds [`Found::Missing`];
/// * after the last step, the value is found whole: as
///   [`Found::Positional`] if it is an array taken by position, else as
///   [`Found::Value`].
///
/// The path may find several values, [`Found::Missing`] several times, or
/// nothing. With a numeric step, the two readings of it can meet the same
/// value at the same step; it is followed from there once, so the work stays
/// bounded by the document's size times the path's length.
pub fn resolve<'a, S: AsRef<str>>(doc: &'a Document, path: &[S], visitor: &mut impl Visitor<'a>) {
    let seen = path
        .iter()
        .any(|s| canonical_index(s.as_ref()).is_some())
        .then(HashSet::new);
    Walk { visitor, seen }.document(doc, path);
}

struct Walk<'v, V> {
    visitor: &'v mut V,
    /// With a numeric step: each (value address, steps left) followed.
    seen: Option<HashSet<(usize, usize)>>,
}

impl<'a, V: Visitor<'a>> Walk<'_, V> {
    fn document<S: AsRef<str>>(&mut self, doc: &'a Document, steps: &[S]) {
        // An empty path names nothing to step into, so finds nothing.
        let Some((first, rest)) = steps.split_first() else {
            return;
        };
        match doc.get(first.as_ref()) {
            Some(v) => self.value(v, rest, false),
            None => self.visitor.found(Found::Missing),
        }
    }

    /// `positional`: `v` was taken by its position in an array.
    fn value<S: AsRef<str>>(&mut self, v: &'a Value, steps: &[S], positional: bool) {
        if let Some(seen) = &mut self.seen {
            if !seen.insert((v as *const Value as usize, steps.len())) {
                return;
            }
        }
        let Some((first, rest)) = steps.split_first() else {
            let array = matches!(v, Value::Array(_));
            if array && positional {
                self.visitor.found(Found::Positional(v));
                return;
            }
            if array {
                self.visitor.array(v);
            }
            self.visitor.found(Found::Value(v));
            return;
        };
        match v {
            Value::Document(d) => self.document(d, steps),
            Value::Array(items) => {
                self.visitor.array(v);
                if let Some(e) = canonical_index(first.as_ref()).and_then(|i| items.get(i)) {
                    if rest.is_empty() || matches!(e, Value::Document(_) | Value::Array(_)) {
                        self.value(e, rest, true);
                    }
                }
                for e in items {
                    if let Value::Document(d) = e {
                        self.document(d, steps);
                    }
                }
            }
            _ => self.visitor.found(Found::Missing),
        }
    }
}

/// One value an index keys a path by (and a sort orders it by).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum KeyValue<'a> {
    Value(&'a Value),
    /// An array at the end of the path with no elements to key it by: an
    /// empty one, or a [`Found::Positional`] one. Keyed as null.
    Null,
    /// The path found [`Found::Missing`], or found nothing at all.
    Missing,
}

/// The values an index keys `path` by in `doc`, which a sort orders it by
/// too: each value [`resolve`] finds, with an array at the end expanded to
/// its elements (one level), and [`KeyValue::Null`] for an empty one or one
/// taken by position, and [`KeyValue::Missing`] if the path found [`Found::Missing`] anywhere
/// or found nothing. Values may repeat. `array` is called with every array
/// the path met.
pub fn key_values<'a, S: AsRef<str>>(
    doc: &'a Document,
    path: &[S],
    key: impl FnMut(KeyValue<'a>),
    array: impl FnMut(&'a Value),
) {
    struct Keys<K, A> {
        key: K,
        array: A,
        any: bool,
    }
    impl<'a, K: FnMut(KeyValue<'a>), A: FnMut(&'a Value)> Visitor<'a> for Keys<K, A> {
        fn found(&mut self, found: Found<'a>) {
            self.any = true;
            match found {
                Found::Positional(_) => (self.key)(KeyValue::Null),
                Found::Value(Value::Array(items)) if items.is_empty() => (self.key)(KeyValue::Null),
                Found::Value(Value::Array(items)) => {
                    items.iter().for_each(|v| (self.key)(KeyValue::Value(v)))
                }
                Found::Value(v) => (self.key)(KeyValue::Value(v)),
                Found::Missing => (self.key)(KeyValue::Missing),
            }
        }

        fn array(&mut self, array: &'a Value) {
            (self.array)(array)
        }
    }
    let mut keys = Keys {
        key,
        array,
        any: false,
    };
    resolve(doc, path, &mut keys);
    if !keys.any {
        (keys.key)(KeyValue::Missing);
    }
}

/// One value a document claims in a unique index (see [`claims`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ClaimValue<'a> {
    /// A value, or an element of an array a field holds.
    Value(&'a Value),
    /// A whole array (always a non-empty [`Value::Array`]), which an equal
    /// array that is an element of another ([`ClaimValue::Value`]) doesn't
    /// clash with.
    Whole(&'a Value),
    /// A whole array that is empty.
    EmptyArray,
}

/// What `path` claims in `doc` (see [`claims`]).
#[derive(Debug, Default, PartialEq)]
pub struct Claims<'a> {
    /// May repeat.
    pub values: Vec<ClaimValue<'a>>,
    /// Something on the way lacked the next step: a document without the
    /// field, a value that is neither a document nor an array, or an empty
    /// array.
    pub missing: bool,
    /// An element of an array on the way, other than a document, gave the
    /// path nothing.
    pub skipped: bool,
}

/// What `doc` claims of a unique index on `path`. Two documents clash if they
/// claim the same value; how the two kinds of missing count is the index's
/// business (`index::extract`).
///
/// The path is followed as [`resolve`] follows it, but every element of an
/// array on the way is accounted for, and the value at the end counts
/// differently:
///
/// * an array a field holds claims each of its elements, and itself if the
///   path ends in a position (where an array taken by position, which claims
///   only itself, can equal it);
/// * an empty array claims itself;
/// * an element the path reads both by position and as a document with a
///   field of that name is only missing what a reading that finds something
///   misses, or both if neither does.
pub fn claims<'a, S: AsRef<str>>(doc: &'a Document, path: &[S]) -> Claims<'a> {
    let positions = path.iter().any(|s| canonical_index(s.as_ref()).is_some());
    let mut walk = ClaimWalk {
        values: vec![],
        whole: path
            .last()
            .is_some_and(|s| canonical_index(s.as_ref()).is_some()),
        seen: positions.then(HashMap::new),
    };
    let reading = walk.document(doc, path);
    Claims {
        values: walk.values,
        missing: reading.missing,
        skipped: reading.skipped,
    }
}

struct ClaimWalk<'a> {
    values: Vec<ClaimValue<'a>>,
    /// Whether an array a field holds claims itself too.
    whole: bool,
    /// As in [`Walk`], with what following the value gave.
    seen: Option<HashMap<(usize, usize), Reading>>,
}

/// What following some of a path from one value gave.
#[derive(Debug, Clone, Copy, Default)]
struct Reading {
    /// It found a value.
    found: bool,
    /// As in [`Claims`].
    missing: bool,
    skipped: bool,
}

impl Reading {
    const MISSING: Reading = Reading {
        found: false,
        missing: true,
        skipped: false,
    };

    fn and(self, other: Reading) -> Reading {
        Reading {
            found: self.found || other.found,
            missing: self.missing || other.missing,
            skipped: self.skipped || other.skipped,
        }
    }

    /// Of two readings of one element: what the one that found something
    /// gave, or both.
    fn or(self, other: Reading) -> Reading {
        match (self.found, other.found) {
            (true, false) => self,
            (false, true) => other,
            _ => self.and(other),
        }
    }
}

impl<'a> ClaimWalk<'a> {
    /// Takes the next field of `doc`.
    fn document<S: AsRef<str>>(&mut self, doc: &'a Document, steps: &[S]) -> Reading {
        let Some((first, rest)) = steps.split_first() else {
            return Reading::default();
        };
        match doc.get(first.as_ref()) {
            Some(v) => self.value(v, rest, false),
            None => Reading::MISSING,
        }
    }

    fn value<S: AsRef<str>>(&mut self, v: &'a Value, steps: &[S], positional: bool) -> Reading {
        let key = (v as *const Value as usize, steps.len());
        if let Some(reading) = self.seen.as_ref().and_then(|seen| seen.get(&key)) {
            return *reading;
        }
        let reading = match (steps.split_first(), v) {
            (None, _) => {
                self.end(v, positional);
                Reading {
                    found: true,
                    ..Reading::default()
                }
            }
            (Some(_), Value::Document(d)) => self.document(d, steps),
            (Some(_), Value::Array(items)) if items.is_empty() => Reading::MISSING,
            (Some((first, rest)), Value::Array(items)) => {
                let position = canonical_index(first.as_ref());
                items
                    .iter()
                    .enumerate()
                    .map(|(i, e)| {
                        let takes =
                            rest.is_empty() || matches!(e, Value::Document(_) | Value::Array(_));
                        let taken =
                            (position == Some(i) && takes).then(|| self.value(e, rest, true));
                        let as_document = match e {
                            Value::Document(d) => self.document(d, steps),
                            _ => Reading {
                                skipped: true,
                                ..Reading::default()
                            },
                        };
                        match taken {
                            Some(taken) => taken.or(as_document),
                            None => as_document,
                        }
                    })
                    .fold(Reading::default(), Reading::and)
            }
            _ => Reading::MISSING,
        };
        if let Some(seen) = &mut self.seen {
            seen.insert(key, reading);
        }
        reading
    }

    fn end(&mut self, v: &'a Value, positional: bool) {
        let values = &mut self.values;
        match v {
            Value::Array(items) if items.is_empty() => values.push(ClaimValue::EmptyArray),
            Value::Array(_) if positional => values.push(ClaimValue::Whole(v)),
            Value::Array(items) => {
                values.extend(items.iter().map(ClaimValue::Value));
                if self.whole {
                    values.push(ClaimValue::Whole(v));
                }
            }
            _ => values.push(ClaimValue::Value(v)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{bson, doc};

    /// What `path` finds in `doc`: `None` for missing.
    fn finds(doc: &Document, path: &str) -> Vec<Option<Value>> {
        let steps: Vec<&str> = path.split('.').collect();
        let mut out = vec![];
        resolve(doc, &steps, &mut |f: Found<'_>| {
            out.push(match f {
                Found::Value(v) => Some(v.clone()),
                Found::Positional(v) => Some(bson!({ "positional": v.clone() })),
                Found::Missing => None,
            })
        });
        out
    }

    fn v(b: Value) -> Option<Value> {
        Some(b)
    }

    #[test]
    fn the_guides_table() {
        let cases: Vec<(Document, Vec<Option<Value>>)> = vec![
            (
                doc! { "a": [{ "b": 1 }, { "b": 2 }] },
                vec![v(bson!(1)), v(bson!(2))],
            ),
            (
                doc! { "a": [{ "b": [1, 3] }, { "b": 5 }] },
                vec![v(bson!([1, 3])), v(bson!(5))],
            ),
            (doc! { "a": [{ "c": 1 }] }, vec![None]),
            (doc! { "a": [{ "b": 1 }, 5, null] }, vec![v(bson!(1))]),
            (doc! { "a": [1, 2] }, vec![]),
            (doc! { "a": [] }, vec![]),
            (doc! { "a": [[{ "b": 7 }]] }, vec![]),
            (doc! { "a": 5 }, vec![None]),
            (doc! { "a": null }, vec![None]),
            (doc! {}, vec![None]),
            (doc! { "a": { "b": [1] } }, vec![v(bson!([1]))]),
        ];
        for (doc, want) in cases {
            assert_eq!(finds(&doc, "a.b"), want, "{doc}");
        }
    }

    #[test]
    fn numeric_steps_are_positions_and_field_names() {
        let d = doc! { "a": [{ "b": 1 }, { "b": 2 }] };
        // Element 0's b, and the elements' (absent) field "0".
        assert_eq!(finds(&d, "a.0.b"), vec![v(bson!(1)), None, None]);
        assert_eq!(finds(&d, "a.1"), vec![v(bson!({ "b": 2 })), None, None]);
        assert_eq!(finds(&d, "a.2.b"), vec![None, None]);
        // A scalar taken by position ends the path there unless it's last.
        let d = doc! { "a": [5, { "0": 6 }] };
        assert_eq!(finds(&d, "a.0"), vec![v(bson!(5)), v(bson!(6))]);
        assert_eq!(finds(&d, "a.0.b"), vec![None]);
        // An array taken by position is stepped through.
        let d = doc! { "a": [[{ "b": 1 }, 2]] };
        assert_eq!(finds(&d, "a.0.b"), vec![v(bson!(1))]);
        // ...and its document elements' field "1" is missing.
        assert_eq!(finds(&d, "a.0.1"), vec![v(bson!(2)), None]);
        // ...but one the last step takes by position is found as such, and one
        // a field named like it holds isn't.
        let positional = |a| v(bson!({ "positional": a }));
        assert_eq!(finds(&d, "a.0"), vec![positional(bson!([{ "b": 1 }, 2]))]);
        assert_eq!(finds(&doc! { "a": { "0": [1] } }, "a.0"), [v(bson!([1]))]);
        let nested = doc! { "a": { "b": [3, []] } };
        assert_eq!(finds(&nested, "a.b.1"), vec![positional(bson!([]))]);
        // On a document, a number is a field name; non-canonical numbers are
        // field names only.
        assert_eq!(finds(&doc! { "a": { "0": 3 } }, "a.0"), vec![v(bson!(3))]);
        let d = doc! { "a": [7, { "00": 8, "-1": 9 }] };
        assert_eq!(finds(&d, "a.00"), vec![v(bson!(8))]);
        assert_eq!(finds(&d, "a.-1"), vec![v(bson!(9))]);
    }

    #[test]
    fn canonical_indexes() {
        assert_eq!(canonical_index("0"), Some(0));
        assert_eq!(canonical_index("17"), Some(17));
        for name in [
            "",
            "00",
            "01",
            "-1",
            "+1",
            "1a",
            "1.0",
            "99999999999999999999999",
        ] {
            assert_eq!(canonical_index(name), None, "{name}");
        }
    }

    #[test]
    fn a_value_reached_by_both_readings_is_followed_once() {
        // In [{"0": x}], a step "0" reaches the document by position and x
        // as the elements' field, so two "0" steps reach x both ways. Down a
        // chain of these the routes would multiply like Fibonacci numbers;
        // each value is followed once per step instead.
        let mut d = bson!(1);
        for _ in 0..60 {
            d = Value::Array(vec![Value::Document(doc! { "0": d })]);
        }
        let doc = doc! { "a": d };
        let path = format!("a{}", ".0".repeat(90));
        let steps: Vec<&str> = path.split('.').collect();
        let mut calls = 0usize;
        resolve(&doc, &steps, &mut |_: Found<'_>| calls += 1);
        assert!(calls > 0);
        assert!(calls < 10_000, "{calls}");
        // So are claims: this returns at all.
        assert!(!claims(&doc, &steps).values.is_empty());
    }

    #[test]
    fn key_values_expand_leaf_arrays_and_report_arrays_met() {
        let d = doc! { "a": [{ "b": [1, []] }, { "b": [] }, { "c": 1 }, 4] };
        let mut keys = vec![];
        let mut arrays = 0;
        key_values(&d, &["a", "b"], |k| keys.push(k), |_| arrays += 1);
        let (one, empty) = (bson!(1), bson!([]));
        assert_eq!(
            keys,
            vec![
                KeyValue::Value(&one),
                KeyValue::Value(&empty),
                KeyValue::Null,
                KeyValue::Missing,
            ]
        );
        assert_eq!(arrays, 3);
        let mut keys = vec![];
        let d = doc! { "a": [1] };
        key_values(&d, &["a", "b"], |k| keys.push(k), |_| {});
        assert_eq!(keys, vec![KeyValue::Missing]);
        // An array taken by position is null, and not among the arrays met.
        let mut keys = vec![];
        let mut arrays = 0;
        let d = doc! { "a": [[1, 2]] };
        key_values(&d, &["a", "0"], |k| keys.push(k), |_| arrays += 1);
        assert_eq!(keys, vec![KeyValue::Null]);
        assert_eq!(arrays, 1);
    }

    #[test]
    fn claims_count_elements_and_whole_arrays() {
        // (document, path, values, missing, skipped). `w` is a whole array.
        fn w(b: Value) -> Value {
            bson!({ "whole": b })
        }
        let none: Vec<Value> = vec![];
        let cases = vec![
            (
                doc! { "a": [1, [2]] },
                "a",
                vec![bson!(1), bson!([2])],
                false,
                false,
            ),
            (doc! { "a": [] }, "a", vec![w(bson!([]))], false, false),
            (doc! {}, "a", none.clone(), true, false),
            (
                doc! { "a": [{ "b": 1 }, 5] },
                "a.b",
                vec![bson!(1)],
                false,
                true,
            ),
            (
                doc! { "a": [{ "b": 1 }, {}] },
                "a.b",
                vec![bson!(1)],
                true,
                false,
            ),
            (doc! { "a": [] }, "a.b", none.clone(), true, false),
            (doc! { "a": 5 }, "a.b", none.clone(), true, false),
            // Element 1 by position; element 0 gives nothing.
            (
                doc! { "a": [0, [2, 3]] },
                "a.1",
                vec![w(bson!([2, 3]))],
                false,
                true,
            ),
            (
                doc! { "a": [0, []] },
                "a.1",
                vec![w(bson!([]))],
                false,
                true,
            ),
            (doc! { "a": [0, 1] }, "a.1", vec![bson!(1)], false, true),
            (doc! { "a": [0] }, "a.1", none.clone(), false, true),
            // A field of that name claims its elements and the whole.
            (
                doc! { "a": { "1": [2, 3] } },
                "a.1",
                vec![bson!(2), bson!(3), w(bson!([2, 3]))],
                false,
                false,
            ),
            // Taken by position, so not missing a field "0"; and both, if it
            // has one.
            (
                doc! { "a": [{ "b": 1 }] },
                "a.0.b",
                vec![bson!(1)],
                false,
                false,
            ),
            (
                doc! { "a": [{ "0": 7 }] },
                "a.0",
                vec![bson!({ "0": 7 }), bson!(7)],
                false,
                false,
            ),
            // What one reading of an element misses doesn't count if the other
            // finds something, but what is missed within that one does.
            (
                doc! { "a": [{ "0": 5, "b": 1 }] },
                "a.0.b",
                vec![bson!(1)],
                false,
                false,
            ),
            (
                doc! { "a": [{ "0": { "b": 1 } }] },
                "a.0.b",
                vec![bson!(1)],
                false,
                false,
            ),
            (
                doc! { "a": [{ "0": [{ "b": 2 }, {}], "b": 1 }] },
                "a.0.b",
                vec![bson!(1), bson!(2)],
                true,
                false,
            ),
            (
                doc! { "a": [{ "0": 5 }] },
                "a.0.b",
                none.clone(),
                true,
                false,
            ),
            // A scalar isn't taken by position on the way.
            (doc! { "a": [5] }, "a.0.b", none.clone(), false, true),
        ];
        for (doc, path, want, missing, skipped) in cases {
            let steps: Vec<&str> = path.split('.').collect();
            let got = claims(&doc, &steps);
            let values: Vec<Value> = got
                .values
                .iter()
                .map(|c| match c {
                    ClaimValue::Value(v) => (*v).clone(),
                    ClaimValue::Whole(v) => w((*v).clone()),
                    ClaimValue::EmptyArray => w(bson!([])),
                })
                .collect();
            assert_eq!(values, want, "{doc} {path}");
            assert_eq!(
                (got.missing, got.skipped),
                (missing, skipped),
                "{doc} {path}"
            );
        }
    }
}
