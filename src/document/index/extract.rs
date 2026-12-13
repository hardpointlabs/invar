//! Extraction: the keys a document contributes to an index.
//!
//! Each indexed field's path is read by [`key_values`], the reading filters
//! and sorts share (the array paths RFC): every value the path finds, through
//! arrays, with an array at the end counted by its elements. An empty array
//! there is the empty array entry ([`encode_empty_array`]), which sorts below
//! every value. If the path found nothing, or was missing anywhere, the field
//! also has the missing key (`null` with `missing_as_null`). A field is
//! multikey if its path met an array.
//!
//! A compound key is the cross product of its fields' keys. More than one
//! field may meet arrays only if they meet the same ones: of the arrays every
//! such field met, at most one field may have met any other
//! ([`IndexError::ParallelArrays`] otherwise). A key's bytes are its fields'
//! encodings concatenated, each complemented if the field is descending.

use std::collections::{BTreeMap, BTreeSet};

use bson::{Bson, Document};

use crate::error::IndexError;
use crate::index::definition::{Direction, IndexDefinition};
use crate::index::encoding::{complement_from, encode_empty_array, encode_missing, encode_value};
use crate::model::Value;
use crate::path::{key_values, KeyValue};

/// A document's contribution to one index.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Extracted {
    /// Each distinct key (without the document id), with the values it was
    /// built from: one per field, `None` for missing.
    pub keys: BTreeMap<Vec<u8>, Vec<Option<Value>>>,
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
                KeyValue::EmptyArray => {
                    encode_empty_array(&mut bytes);
                    Some(Bson::Array(vec![]))
                }
                KeyValue::Missing if def.options.missing_as_null => {
                    encode_value(&Bson::Null, &mut bytes).expect("null is encodable");
                    Some(Bson::Null)
                }
                KeyValue::Missing => {
                    encode_missing(&mut bytes);
                    None
                }
                KeyValue::Value(v) => {
                    encode_value(v, &mut bytes).map_err(|unsupported| {
                        IndexError::UnsupportedType {
                            index: def.id,
                            name: def.name.clone(),
                            path: field.path.clone(),
                            element_type: unsupported.0,
                        }
                    })?;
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
    Ok(Extracted {
        keys: keys.into_iter().collect(),
        multikey: met.iter().map(|m| !m.is_empty()).collect(),
    })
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
            format: 1,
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
            vec![vec![
                Some(Bson::Array(vec![])),
                Some(Bson::String("k".into()))
            ]]
        );
        assert_eq!(empty.multikey, vec![true, false]);
        // The empty array's entry is below a null's, and not the entry of an
        // array holding an empty array.
        let null = extract(&d, &doc! { "a": null, "b": "k" }).unwrap();
        let nested = extract(&d, &doc! { "a": [[]], "b": "k" }).unwrap();
        assert!(empty.keys.keys().next() < null.keys.keys().next());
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
