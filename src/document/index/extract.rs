//! Extraction: the keys a document contributes to an index.
//!
//! Each indexed field's path is read by [`key_values`], the reading filters
//! and sorts share (the array paths RFC): every value the path finds, through
//! arrays, with an array at the end counted by its elements. An empty array
//! there, or one taken by its position in another, has the `null` key: there
//! is no element to key it by. If the path found nothing, or was missing anywhere, the field
//! also has the missing key (`null` with `missing_as_null`). A field is
//! multikey if its path met an array.
//!
//! A compound key is the cross product of its fields' keys. More than one
//! field may meet arrays only if they meet the same ones: of the arrays every
//! such field met, at most one field may have met any other
//! ([`IndexError::ParallelArrays`] otherwise). A key's bytes are its fields'
//! encodings concatenated, each complemented if the field is descending.
//!
//! # Claims
//!
//! A unique index doesn't compare those keys but the document's *claims*:
//! two documents clash if they share one. [`claims`] gives a path's values
//! and what was missing on the way, and a field's claims are those values
//! and, as DocumentDB has it:
//!
//! * `null` if there are none;
//! * *partly missing* if something was missing but a value was found
//!   elsewhere, and `null` too if one of those values is a whole array holding
//!   `null`;
//! * an empty array, whole, if the values include an empty array that is an
//!   element, and `null` or a whole array holding it.
//!
//! How partly missing clashes depends on which document comes first. A
//! document that claims `null` clashes with an existing one that is partly
//! missing. But a partly missing one is accepted next to an existing `null`,
//! except while the index is being built, or if that `null` is a value and
//! among the partly missing one's is an array that is empty, or a whole one
//! that holds a value of the other.
//!
//! So that documents clash exactly if one holds a claim the other makes, or
//! one in the other's [`Extracted::also_clashes`], the last two cases share a
//! claim each (`tag::NULL_OR_PARTLY_MISSING`, and `tag::NULL_BESIDE` with the
//! element).
//!
//! A compound index's claims are the cross product of its fields'. Only the
//! first `null` or partly missing field of each makes these distinctions:
//! after it, partly missing is `null`. DocumentDB does this where one field is
//! `null` or partly missing. Where more are, its answers vary with the
//! fields' directions and what the index held before, so there is no one rule
//! to follow. Nor is what it does settled for a compound index with two paths
//! that start with the same field. There, an array's elements that aren't
//! documents don't count as missing for a dotted path if an earlier path, or
//! a later dotted one, starts with its field.

use std::collections::{BTreeMap, BTreeSet};

use bson::{Bson, Document};

use crate::error::IndexError;
use crate::index::definition::{Direction, IndexDefinition, IndexField, IndexState};
use crate::index::encoding::{
    complement_from, encode_missing, encode_value, encode_whole_array, tag, Unsupported,
};
use crate::model::Value;
use crate::path::{canonical_index, claims, key_values, ClaimValue, KeyValue, Segment};

/// A key's (or claim's) bytes, and the values it was built from: one per
/// field, `None` for missing.
type Keys = BTreeMap<Vec<u8>, Vec<Option<Value>>>;

/// A claim's bytes, and those of another it clashes with.
type Clashes = BTreeMap<Vec<u8>, Vec<u8>>;

/// A document's contribution to one index.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Extracted {
    /// Each distinct key (without the document id).
    pub keys: Keys,
    /// Each distinct claim. Empty unless the index is unique.
    pub claims: Keys,
    /// Claims the document doesn't make but clashes with: when it newly
    /// makes the claim that is the key here, no other document may hold the
    /// one that is the value.
    pub also_clashes: Clashes,
    /// Per field: whether its path met an array.
    pub multikey: Vec<bool>,
}

pub(crate) fn extract(def: &IndexDefinition, doc: &Document) -> Result<Extracted, IndexError> {
    // Per field: its distinct encoded values.
    let mut per_field: Vec<Vec<(Vec<u8>, Option<Value>)>> = vec![];
    // Per field: the arrays its path met, by address.
    let mut met: Vec<BTreeSet<usize>> = vec![];
    for field in &def.fields {
        let mut values = vec![];
        let mut arrays = BTreeSet::new();
        key_values(
            doc,
            field.path.segments(),
            |k| values.push(k),
            |a| {
                arrays.insert(a as *const Value as usize);
            },
        );
        let mut encoded: BTreeMap<Vec<u8>, Option<Value>> = BTreeMap::new();
        for key in values {
            let mut bytes = vec![];
            let value = match key {
                KeyValue::Null => {
                    encode_value(&Bson::Null, &mut bytes).expect("null is encodable");
                    Some(Bson::Null)
                }
                KeyValue::Missing => encode_absent(def, &mut bytes),
                KeyValue::Value(v) => {
                    encode_value(v, &mut bytes).map_err(|e| unsupported(def, field, e))?;
                    Some(v.clone())
                }
            };
            if field.direction == Direction::Desc {
                complement_from(&mut bytes, 0);
            }
            encoded.entry(bytes).or_insert(value);
        }
        per_field.push(encoded.into_iter().collect());
        met.push(arrays);
    }
    if !share_arrays(&met) {
        return Err(IndexError::ParallelArrays {
            index: def.id,
            name: def.name.clone(),
        });
    }

    let (claims, also_clashes) = if def.options.unique {
        extract_claims(def, doc)?
    } else {
        Default::default()
    };
    Ok(Extracted {
        keys: cross_product(per_field),
        claims,
        also_clashes,
        multikey: met.iter().map(|m| !m.is_empty()).collect(),
    })
}

/// Every way to take one value per field.
fn cross_product(per_field: Vec<Vec<(Vec<u8>, Option<Value>)>>) -> Keys {
    let mut keys: Vec<(Vec<u8>, Vec<Option<Value>>)> = vec![(vec![], vec![])];
    for values in per_field {
        keys = keys
            .into_iter()
            .flat_map(|(prefix, prefix_values)| {
                values.iter().map(move |(bytes, value)| {
                    let mut key = prefix.clone();
                    key.extend_from_slice(bytes);
                    let mut key_values = prefix_values.clone();
                    key_values.push(value.clone());
                    (key, key_values)
                })
            })
            .collect();
    }
    keys.into_iter().collect()
}

/// Appends the encoding of a missing field, and gives its value.
fn encode_absent(def: &IndexDefinition, out: &mut Vec<u8>) -> Option<Value> {
    if def.options.missing_as_null {
        encode_value(&Bson::Null, out).expect("null is encodable");
        Some(Bson::Null)
    } else {
        encode_missing(out);
        None
    }
}

fn unsupported(def: &IndexDefinition, field: &IndexField, e: Unsupported) -> IndexError {
    IndexError::UnsupportedType {
        index: def.id,
        name: def.name.clone(),
        path: field.path.clone(),
        element_type: e.0,
    }
}

/// What one field of a unique index claims.
struct FieldClaims {
    /// Every value but `null`, encoded.
    values: BTreeMap<Vec<u8>, Option<Value>>,
    /// It claims `null`.
    null: bool,
    /// ...because of a `null` value, not because nothing was found.
    null_value: bool,
    /// Something was missing, but a value was found.
    partly_missing: bool,
    /// An empty array is among the values.
    empty_array: bool,
    /// Encoded: the values beside a `null` value, or what the whole arrays
    /// of a partly missing field hold.
    null_beside: BTreeSet<Vec<u8>>,
}

fn field_claims(
    def: &IndexDefinition,
    i: usize,
    doc: &Document,
    absent: &[u8],
) -> Result<FieldClaims, IndexError> {
    let field = &def.fields[i];
    let found = claims(doc, field.path.segments());
    let empty = Bson::Array(vec![]);
    let mut values: BTreeMap<Vec<u8>, Option<Value>> = BTreeMap::new();
    let mut add = |value: &Value, whole: bool| {
        let mut bytes = vec![];
        let encode = if whole {
            encode_whole_array
        } else {
            encode_value
        };
        encode(value, &mut bytes).map_err(|e| unsupported(def, field, e))?;
        values.entry(bytes).or_insert_with(|| Some(value.clone()));
        Ok(())
    };
    let mut whole_holds_null = false;
    let mut held = BTreeSet::new();
    for value in &found.values {
        match value {
            ClaimValue::Value(v) => add(v, false)?,
            ClaimValue::Whole(v) => {
                add(v, true)?;
                if let Bson::Array(items) = v {
                    whole_holds_null |= items.contains(&Bson::Null);
                    for item in items {
                        let mut bytes = vec![];
                        encode_value(item, &mut bytes).map_err(|e| unsupported(def, field, e))?;
                        held.insert(bytes);
                    }
                }
            }
            ClaimValue::EmptyArray => add(&empty, true)?,
        }
    }
    let shares_field = def.fields.iter().enumerate().any(|(j, other)| {
        let (a, b) = (field.path.segments(), other.path.segments());
        a[0] == b[0] && a.len() > 1 && (j < i || (j > i && b.len() > 1))
    });
    let missing = found.missing || (found.skipped && !shares_field);
    let partly_missing = missing && !found.values.is_empty();
    let holds = |v| found.values.contains(&ClaimValue::Value(v));
    if (holds(&Bson::Null) || whole_holds_null) && holds(&empty) {
        add(&empty, true)?;
    }
    // Without `missing_as_null`, a null is a value like any other.
    let null_value = values.remove(absent).is_some()
        || (partly_missing && whole_holds_null && def.options.missing_as_null);
    // Only a path ending in a position finds whole arrays with elements.
    let finds_whole = matches!(
        field.path.segments().last(),
        Some(Segment::Field(name)) if canonical_index(name).is_some()
    );
    let mut null_beside = BTreeSet::new();
    if null_value && finds_whole {
        let whole = [tag::WHOLE_ARRAY, tag::EMPTY_ARRAY];
        null_beside.extend(values.keys().filter(|v| !whole.contains(&v[0])).cloned());
    }
    if partly_missing {
        null_beside.extend(held);
    }
    Ok(FieldClaims {
        null_beside,
        null: null_value || found.values.is_empty(),
        null_value,
        partly_missing,
        empty_array: found.values.contains(&ClaimValue::EmptyArray),
        values,
    })
}

/// The claims `doc` makes in the unique index `def`, and those it also
/// clashes with (see the module docs).
fn extract_claims(def: &IndexDefinition, doc: &Document) -> Result<(Keys, Clashes), IndexError> {
    /// A claim of the fields so far.
    #[derive(Clone, Default)]
    struct Partial {
        claim: Vec<u8>,
        values: Vec<Option<Value>>,
        also_clashes: Option<Vec<u8>>,
        null_seen: bool,
    }
    impl Partial {
        fn with(&self, bytes: &[u8], value: &Option<Value>) -> Partial {
            let mut out = self.clone();
            out.claim.extend_from_slice(bytes);
            out.values.push(value.clone());
            if let Some(other) = &mut out.also_clashes {
                other.extend_from_slice(bytes);
            }
            out
        }
    }

    let mut absent = vec![];
    let absent_value = encode_absent(def, &mut absent);
    let partly_missing = [tag::PARTLY_MISSING];
    let building = def.state == IndexState::Building;

    let mut partials = vec![Partial::default()];
    for i in 0..def.fields.len() {
        let field = field_claims(def, i, doc, &absent)?;
        let mut next = vec![];
        for partial in &partials {
            next.extend(field.values.iter().map(|(b, v)| partial.with(b, v)));
            if partial.null_seen {
                if field.null || field.partly_missing {
                    next.push(partial.with(&absent, &absent_value));
                }
                continue;
            }
            // The first null of this claim: `other` is what it also clashes
            // with.
            let mut push = |bytes: &[u8], other: Option<&[u8]>| {
                let mut first = partial.with(bytes, &absent_value);
                first.null_seen = true;
                first.also_clashes = other.map(|other| [&partial.claim, other].concat());
                next.push(first);
            };
            if field.null {
                push(&absent, Some(&partly_missing));
            }
            if field.partly_missing {
                let other = (building && !field.null).then_some(absent.as_slice());
                push(&partly_missing, other);
            }
            if field.null_value || (field.partly_missing && field.empty_array) {
                push(&[tag::NULL_OR_PARTLY_MISSING], None);
            }
            for value in &field.null_beside {
                push(&[&[tag::NULL_BESIDE], value.as_slice()].concat(), None);
            }
        }
        partials = next;
    }

    let mut claims = Keys::new();
    let mut also_clashes = Clashes::new();
    for partial in partials {
        if let Some(other) = partial.also_clashes {
            also_clashes.insert(partial.claim.clone(), other);
        }
        claims.insert(partial.claim, partial.values);
    }
    Ok((claims, also_clashes))
}

/// Whether fields that met these arrays may be keyed together: of the arrays
/// every field that met one met, at most one field met others.
fn share_arrays(met: &[BTreeSet<usize>]) -> bool {
    let multikey = met.iter().filter(|m| !m.is_empty());
    let Some(first) = multikey.clone().next() else {
        return true;
    };
    let shared: BTreeSet<usize> = multikey.clone().fold(first.clone(), |acc, m| {
        acc.intersection(m).copied().collect()
    });
    multikey.filter(|m| **m != shared).count() <= 1
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::definition::{IndexField, IndexOptions, IndexState};
    use crate::path::DocumentPath;
    use bson::doc;

    fn def(fields: &[(&str, Direction)], missing_as_null: bool) -> IndexDefinition {
        IndexDefinition {
            id: 1,
            name: "i".into(),
            kind: "ordered".into(),
            fields: fields
                .iter()
                .map(|(p, d)| IndexField::new(DocumentPath::fields(p.split('.')), *d))
                .collect(),
            options: IndexOptions {
                unique: true,
                missing_as_null,
            },
            multikey: vec![false; fields.len()],
            state: IndexState::Ready,
            format: crate::index::encoding::FORMAT,
        }
    }

    fn values(x: &Extracted) -> Vec<Vec<Option<Value>>> {
        x.keys.values().cloned().collect()
    }

    #[test]
    fn single_compound_and_nested_fields() {
        let d = def(&[("a", Direction::Asc), ("b.c", Direction::Asc)], false);
        let x = extract(&d, &doc! { "a": 1, "b": { "c": "x" } }).unwrap();
        assert_eq!(
            values(&x),
            vec![vec![Some(Bson::Int32(1)), Some(Bson::String("x".into()))]]
        );
        assert_eq!(x.multikey, vec![false, false]);
        // Equal numbers give equal keys.
        let y = extract(&d, &doc! { "a": 1.0, "b": { "c": "x" } }).unwrap();
        assert_eq!(
            x.keys.keys().collect::<Vec<_>>(),
            y.keys.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn missing_and_null() {
        let plain = def(&[("a", Direction::Asc)], false);
        let folded = def(&[("a", Direction::Asc)], true);
        let missing = doc! { "b": 1 };
        let null = doc! { "a": null };
        let through_scalar = doc! { "a": 5 };
        assert_ne!(
            extract(&plain, &missing).unwrap().keys,
            extract(&plain, &null).unwrap().keys
        );
        assert_eq!(
            values(&extract(&plain, &missing).unwrap()),
            vec![vec![None]]
        );
        assert_eq!(
            extract(&folded, &missing).unwrap().keys,
            extract(&folded, &null).unwrap().keys
        );
        assert_eq!(
            values(&extract(&folded, &missing).unwrap()),
            vec![vec![Some(Bson::Null)]]
        );
        // A path through a scalar is missing.
        let nested = def(&[("a.b", Direction::Asc)], true);
        assert_eq!(
            values(&extract(&nested, &through_scalar).unwrap()),
            vec![vec![Some(Bson::Null)]]
        );
    }

    #[test]
    fn arrays_at_the_end_of_a_path_are_multikey() {
        let d = def(&[("a", Direction::Asc), ("b", Direction::Asc)], true);
        let x = extract(&d, &doc! { "a": [1, 2, 1.0, [3]], "b": "k" }).unwrap();
        assert_eq!(x.multikey, vec![true, false]);
        // De-duplicated per document: 1 and 1.0 are one key.
        assert_eq!(x.keys.len(), 3);
        let empty = extract(&d, &doc! { "a": [], "b": "k" }).unwrap();
        assert_eq!(
            values(&empty),
            vec![vec![Some(Bson::Null), Some(Bson::String("k".into()))]]
        );
        assert_eq!(empty.multikey, vec![true, false]);
        // An empty array has a null's key, and not that of an array holding
        // an empty array; but it doesn't clash with either.
        let null = extract(&d, &doc! { "a": null, "b": "k" }).unwrap();
        let nested = extract(&d, &doc! { "a": [[]], "b": "k" }).unwrap();
        assert_eq!(empty.keys.keys().next(), null.keys.keys().next());
        for other in [&null, &nested] {
            assert!(!other.claims.keys().any(|k| empty.claims.contains_key(k)));
        }
        assert_ne!(
            empty.keys.keys().collect::<Vec<_>>(),
            nested.keys.keys().collect::<Vec<_>>()
        );
        assert_eq!(
            extract(&d, &doc! { "a": [1], "b": [2] }),
            Err(IndexError::ParallelArrays {
                index: 1,
                name: "i".into()
            })
        );
        // A one-element array and its element share a key.
        let single = def(&[("a", Direction::Asc)], true);
        assert_eq!(
            extract(&single, &doc! { "a": [7] })
                .unwrap()
                .keys
                .keys()
                .collect::<Vec<_>>(),
            extract(&single, &doc! { "a": 7 })
                .unwrap()
                .keys
                .keys()
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn unsupported_types_are_refused() {
        let d = def(&[("a", Direction::Asc)], true);
        assert!(matches!(
            extract(&d, &doc! { "a": Bson::MinKey }),
            Err(IndexError::UnsupportedType { .. })
        ));
        let d = def(&[("a.b", Direction::Asc)], true);
        assert!(matches!(
            extract(&d, &doc! { "a": [{ "b": 1 }, { "b": Bson::MinKey }] }),
            Err(IndexError::UnsupportedType { .. })
        ));
    }

    fn one(x: &Extracted) -> Vec<Option<Value>> {
        x.keys.values().map(|v| v[0].clone()).collect()
    }

    fn sorted(mut v: Vec<Option<Value>>) -> Vec<Option<Value>> {
        v.sort_by_key(|v| format!("{v:?}"));
        v
    }

    #[test]
    fn paths_through_arrays_are_multikey() {
        let d = def(&[("a.b", Direction::Asc)], true);
        let x = extract(
            &d,
            &doc! { "a": [{ "b": 1 }, { "b": [2, 3] }, 4, { "b": 1.0 }] },
        )
        .unwrap();
        assert_eq!(x.multikey, vec![true]);
        assert_eq!(
            sorted(one(&x)),
            sorted(vec![
                Some(Bson::Int32(1)),
                Some(Bson::Int32(2)),
                Some(Bson::Int32(3))
            ])
        );
        // An element without the field adds the null key; a scalar element
        // adds nothing.
        let x = extract(&d, &doc! { "a": [{ "b": 1 }, { "c": 1 }] }).unwrap();
        assert_eq!(
            sorted(one(&x)),
            sorted(vec![Some(Bson::Int32(1)), Some(Bson::Null)])
        );
        let x = extract(&d, &doc! { "a": [1, 2] }).unwrap();
        assert_eq!(one(&x), vec![Some(Bson::Null)]);
        assert_eq!(x.multikey, vec![true]);
        let x = extract(&d, &doc! { "a": [] }).unwrap();
        assert_eq!(one(&x), vec![Some(Bson::Null)]);
        // Without missing_as_null, the missing key.
        let plain = def(&[("a.b", Direction::Asc)], false);
        assert_eq!(
            one(&extract(&plain, &doc! { "a": [{ "c": 1 }] }).unwrap()),
            vec![None]
        );
        // A numeric step reads a position and a field.
        let d = def(&[("a.0", Direction::Asc)], true);
        let x = extract(&d, &doc! { "a": [5, { "0": 6 }] }).unwrap();
        assert_eq!(
            sorted(one(&x)),
            sorted(vec![Some(Bson::Int32(5)), Some(Bson::Int32(6))])
        );
        assert_eq!(x.multikey, vec![true]);
    }

    #[test]
    fn compound_keys_through_one_array_are_its_cross_product() {
        let d = def(&[("a.b", Direction::Asc), ("a.c", Direction::Asc)], true);
        let x = extract(&d, &doc! { "a": [{ "b": 1, "c": 1 }, { "b": 2, "c": 2 }] }).unwrap();
        assert_eq!(x.multikey, vec![true, true]);
        let pairs = |b: i32, c: i32| vec![Some(Bson::Int32(b)), Some(Bson::Int32(c))];
        assert_eq!(
            sorted_pairs(values(&x)),
            sorted_pairs(vec![pairs(1, 1), pairs(1, 2), pairs(2, 1), pairs(2, 2)])
        );
        // One field may meet an array the other doesn't.
        assert!(extract(&d, &doc! { "a": [{ "b": [1, 2], "c": 1 }] }).is_ok());
        assert!(extract(&d, &doc! { "a": { "b": [1, 2], "c": 1 } }).is_ok());
        // Two fields meeting arrays of their own are parallel.
        let parallel = Err(IndexError::ParallelArrays {
            index: 1,
            name: "i".into(),
        });
        assert_eq!(
            extract(&d, &doc! { "a": [{ "b": [1], "c": [2] }] }),
            parallel
        );
        assert_eq!(extract(&d, &doc! { "a": { "b": [1], "c": [2] } }), parallel);
        let d = def(&[("a.b", Direction::Asc), ("x", Direction::Asc)], true);
        assert_eq!(extract(&d, &doc! { "a": [{ "b": 1 }], "x": [1] }), parallel);
        assert!(extract(&d, &doc! { "a": [{ "b": 1 }], "x": 1 }).is_ok());
    }

    /// Whether a unique index on `paths` refuses `new` next to `held`:
    /// while ready, and while building.
    fn clash(paths: &[&str], held: Document, new: Document) -> (bool, bool) {
        let fields: Vec<_> = paths.iter().map(|p| (*p, Direction::Asc)).collect();
        let mut d = def(&fields, true);
        let refused = |d: &IndexDefinition| {
            let held = extract(d, &held).unwrap().claims;
            let new = extract(d, &new).unwrap();
            new.claims.keys().any(|k| held.contains_key(k))
                || new.also_clashes.iter().any(|(making, with)| {
                    assert!(new.claims.contains_key(making));
                    held.contains_key(with)
                })
        };
        let ready = refused(&d);
        d.state = IndexState::Building;
        (ready, refused(&d))
    }

    #[test]
    fn claims_of_one_path() {
        const NO: (bool, bool) = (false, false);
        const YES: (bool, bool) = (true, true);
        // Partly missing after null: accepted, but not by a build.
        const BUILD: (bool, bool) = (false, true);
        let cases = vec![
            // (path, a, b, b after a, a after b)
            ("a", doc! {}, doc! { "a": [] }, NO, NO),
            ("a", doc! { "a": [] }, doc! { "a": [] }, YES, YES),
            ("a", doc! { "a": [] }, doc! { "a": [[]] }, NO, NO),
            ("a", doc! {}, doc! { "a": [1, null] }, YES, YES),
            ("a", doc! { "a": [] }, doc! { "a": [null, []] }, YES, YES),
            ("a", doc! { "a": [] }, doc! { "a": [1, []] }, NO, NO),
            ("a.b", doc! {}, doc! { "a": [{ "b": 1 }, 5] }, BUILD, YES),
            ("a.b", doc! {}, doc! { "a": [{ "b": 1 }, {}] }, BUILD, YES),
            ("a.b", doc! {}, doc! { "a": [] }, YES, YES),
            (
                "a.b",
                doc! { "a": [{ "b": 1 }, 5] },
                doc! { "a": [{ "b": 2 }, {}] },
                YES,
                YES,
            ),
            // Arrays by position: whole only.
            ("a.0", doc! { "a": [[1, 2]] }, doc! { "a": [1] }, NO, NO),
            (
                "a.0",
                doc! { "a": [[1, 2]] },
                doc! { "a": [[2, 1]] },
                NO,
                NO,
            ),
            (
                "a.0",
                doc! { "a": [[1, 2]] },
                doc! { "a": [[1.0, 2]] },
                YES,
                YES,
            ),
            (
                "a.1",
                doc! { "a": [0, [2]] },
                doc! { "a": { "1": [2] } },
                YES,
                YES,
            ),
            (
                "a.1",
                doc! { "a": [0, [2]] },
                doc! { "a": { "1": [[2]] } },
                NO,
                NO,
            ),
            (
                "a.1",
                doc! { "a": [0, []] },
                doc! { "a": { "1": [] } },
                YES,
                YES,
            ),
            // ...and null for an array holding one, if something is missing.
            ("a.0", doc! {}, doc! { "a": [[null]] }, NO, NO),
            ("a.0", doc! {}, doc! { "a": [[1, null], 1] }, YES, YES),
            ("a.0", doc! {}, doc! { "a": [[1], 1] }, BUILD, YES),
            ("a.0", doc! {}, doc! { "a": [[[null]], 1] }, BUILD, YES),
            // An empty array beside something missing clashes with a null
            // value, not with a missing field.
            ("a.0", doc! { "a": [null] }, doc! { "a": [[], 1] }, YES, YES),
            ("a.0", doc! {}, doc! { "a": [[], 1] }, BUILD, YES),
            ("a.0", doc! { "a": [null] }, doc! { "a": [[]] }, NO, NO),
            // So does a whole array there that holds a value beside the
            // null.
            (
                "a.0",
                doc! { "a": { "0": [0, null] } },
                doc! { "a": [[0, 1], null] },
                YES,
                YES,
            ),
            (
                "a.0",
                doc! { "a": { "0": [0, null] } },
                doc! { "a": [[1, 2], null] },
                BUILD,
                YES,
            ),
            (
                "a.0",
                doc! { "a": { "0": [0, null] } },
                doc! { "a": [[1, 0], 5] },
                YES,
                YES,
            ),
            // ...and null there counts as one for an empty array beside it.
            (
                "a.0",
                doc! { "a": [[]] },
                doc! { "a": [[3, null], { "0": [[], 1] }] },
                YES,
                YES,
            ),
            (
                "a.0",
                doc! { "a": [[]] },
                doc! { "a": [[3], { "0": [[], 1] }] },
                NO,
                NO,
            ),
            (
                "a.0",
                doc! { "a": { "0": [0, null] } },
                doc! { "a": [[0]] },
                NO,
                NO,
            ),
            (
                "a.0",
                doc! { "a": { "0": [[], null] } },
                doc! { "a": [[[]], 5] },
                YES,
                YES,
            ),
            (
                "a.b",
                doc! { "a": [{ "b": null }] },
                doc! { "a": [{ "b": [] }, 5] },
                YES,
                YES,
            ),
            // Both null and partly missing.
            (
                "a.0",
                doc! { "a": [null, 1] },
                doc! { "a": [1, 1] },
                YES,
                YES,
            ),
            (
                "a.0",
                doc! { "a": [null] },
                doc! { "a": [1, 1] },
                BUILD,
                YES,
            ),
            // An element taken by position needn't have the field too.
            ("a.0.b", doc! {}, doc! { "a": [{ "b": 1 }] }, NO, NO),
            ("a.1", doc! { "a": 0 }, doc! { "a": 0 }, YES, YES),
        ];
        for (path, a, b, ab, ba) in cases {
            assert_eq!(clash(&[path], a.clone(), b.clone()), ab, "{path}: {a}, {b}");
            assert_eq!(clash(&[path], b.clone(), a.clone()), ba, "{path}: {b}, {a}");
        }
    }

    #[test]
    fn claims_of_compound_indexes() {
        const YES: (bool, bool) = (true, true);
        const BUILD: (bool, bool) = (false, true);
        let partly = doc! { "a": [{ "b": 1 }, 5] };
        let lacking = doc! { "a": [{ "b": 1 }, {}] };
        for p in [&partly, &lacking] {
            // In the first field, as in a single-field index.
            for paths in [["a.b", "x"], ["a.b", "z.b"]] {
                assert_eq!(clash(&paths, doc! {}, p.clone()), BUILD, "{paths:?}");
                assert_eq!(clash(&paths, p.clone(), doc! {}), YES, "{paths:?}");
            }
            // The same in another field after a value, but after a null it
            // is null, whichever comes first.
            for paths in [["x", "a.b"], ["z.b", "a.b"]] {
                assert_eq!(clash(&paths, doc! {}, p.clone()), YES, "{paths:?}");
                assert_eq!(clash(&paths, p.clone(), doc! {}), YES, "{paths:?}");
            }
            let mut after = p.clone();
            after.insert("x", 1);
            let paths = ["x", "a.b"];
            assert_eq!(clash(&paths, doc! { "x": 1 }, after.clone()), BUILD);
            assert_eq!(clash(&paths, after, doc! { "x": 1 }), YES);
            // The other fields must clash too.
            let mut other = p.clone();
            other.insert("x", 1);
            assert_eq!(clash(&["a.b", "x"], doc! {}, other.clone()), (false, false));
            assert_eq!(clash(&["a.b", "x"], other, doc! {}), (false, false));
        }
        // With two paths into `a`, an element that isn't a document isn't
        // missing anything.
        assert_eq!(clash(&["a.c", "a.b"], doc! {}, partly), (false, false));
        assert_eq!(clash(&["a.c", "a.b"], doc! {}, lacking), YES);
    }

    fn sorted_pairs(mut v: Vec<Vec<Option<Value>>>) -> Vec<Vec<Option<Value>>> {
        v.sort_by_key(|v| format!("{v:?}"));
        v
    }

    #[test]
    fn descending_fields_are_complemented() {
        let asc = def(&[("a", Direction::Asc)], true);
        let desc = def(&[("a", Direction::Desc)], true);
        let key = |d: &IndexDefinition, v: i32| {
            extract(d, &doc! { "a": v })
                .unwrap()
                .keys
                .into_keys()
                .next()
                .unwrap()
        };
        assert!(key(&asc, 1) < key(&asc, 2));
        assert!(key(&desc, 1) > key(&desc, 2));
    }
}
