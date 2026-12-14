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
//! ([`key_values`]).

use std::collections::HashSet;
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
    /// A value at the end of the path (an array there is found whole).
    Value(&'a Value),
    /// A document on the way didn't have the next field, or a value on the
    /// way was neither a document nor an array.
    Missing,
}

/// Receives what [`resolve`] finds.
pub trait Visitor<'a> {
    fn found(&mut self, found: Found<'a>);

    /// An array the path met, stepping through it or finding it at the end
    /// (always a [`Value::Array`]). Its address tells it apart from any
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
/// * after the last step, the value is found whole.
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
            Some(v) => self.value(v, rest),
            None => self.visitor.found(Found::Missing),
        }
    }

    fn value<S: AsRef<str>>(&mut self, v: &'a Value, steps: &[S]) {
        if let Some(seen) = &mut self.seen {
            if !seen.insert((v as *const Value as usize, steps.len())) {
                return;
            }
        }
        let Some((first, rest)) = steps.split_first() else {
            if matches!(v, Value::Array(_)) {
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
                        self.value(e, rest);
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
    /// An empty array at the end of the path.
    EmptyArray,
    /// The path found [`Found::Missing`], or found nothing at all.
    Missing,
}

/// The values an index keys `path` by in `doc`, which a sort orders it by
/// too: each value [`resolve`] finds, with an array at the end expanded to
/// its elements (one level) and an empty one as [`KeyValue::EmptyArray`],
/// and [`KeyValue::Missing`] if the path found [`Found::Missing`] anywhere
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
                Found::Value(Value::Array(items)) if items.is_empty() => {
                    (self.key)(KeyValue::EmptyArray)
                }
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
                KeyValue::EmptyArray,
                KeyValue::Missing,
            ]
        );
        assert_eq!(arrays, 3);
        let mut keys = vec![];
        let d = doc! { "a": [1] };
        key_values(&d, &["a", "b"], |k| keys.push(k), |_| {});
        assert_eq!(keys, vec![KeyValue::Missing]);
    }
}
