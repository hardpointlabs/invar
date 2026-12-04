//! Extraction: the keys a document contributes to an index.
//!
//! For each indexed field the path is followed through embedded documents.
//! A missing step makes the field missing (`null` with `missing_as_null`).
//! An array at the end of the path contributes one value per distinct
//! element and makes the field multikey; an empty array contributes the
//! empty array entry ([`encode_empty_array`]), which sorts below every value,
//! and makes the field multikey too. An array before the end is
//! [`IndexError::ArrayInPath`].
//!
//! A compound key is the cross product of its fields' values, allowed only
//! when at most one of the fields is multikey in the document
//! ([`IndexError::ParallelArrays`] otherwise). A key's bytes are its fields'
//! encodings concatenated, each complemented if the field is descending.

use std::collections::BTreeMap;

use bson::{Bson, Document};

use crate::error::IndexError;
use crate::index::definition::{Direction, IndexDefinition};
use crate::index::encoding::{complement_from, encode_empty_array, encode_missing, encode_value};
use crate::model::Value;
use crate::path::Segment;

/// A document's contribution to one index.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Extracted {
    /// Each distinct key (without the document id), with the values it was
    /// built from: one per field, `None` for missing.
    pub keys: BTreeMap<Vec<u8>, Vec<Option<Value>>>,
    /// Per field: whether it held an array.
    pub multikey: Vec<bool>,
}

pub(crate) fn extract(def: &IndexDefinition, doc: &Document) -> Result<Extracted, IndexError> {
    // Per field: its distinct encoded values.
    let mut per_field: Vec<Vec<(Vec<u8>, Option<Value>)>> = vec![];
    let mut multikey = vec![];
    for field in &def.fields {
        let (values, shape) = resolve(def, field.path.segments(), doc)?;
        let mut encoded: BTreeMap<Vec<u8>, Option<Value>> = BTreeMap::new();
        for value in values {
            let value = match value {
                None if def.options.missing_as_null => Some(Bson::Null),
                other => other,
            };
            let mut bytes = vec![];
            match &value {
                _ if shape == Shape::EmptyArray => encode_empty_array(&mut bytes),
                None => encode_missing(&mut bytes),
                Some(v) => encode_value(v, &mut bytes).map_err(|unsupported| {
                    IndexError::UnsupportedType {
                        index: def.id,
                        name: def.name.clone(),
                        path: field.path.clone(),
                        element_type: unsupported.0,
                    }
                })?,
            }
            if field.direction == Direction::Desc {
                complement_from(&mut bytes, 0);
            }
            encoded.entry(bytes).or_insert(value);
        }
        per_field.push(encoded.into_iter().collect());
        multikey.push(shape != Shape::Scalar);
    }
    if multikey.iter().filter(|m| **m).count() > 1 {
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
        multikey,
    })
}

/// What the last step of a path found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// A single value, or nothing.
    Scalar,
    /// A non-empty array.
    Array,
    /// An empty array.
    EmptyArray,
}

/// The values at `path`: `[None]` if it's missing, the elements of an array,
/// or `[[]]` for an empty array, with what the last step found.
fn resolve(
    def: &IndexDefinition,
    path: &[Segment],
    doc: &Document,
) -> Result<(Vec<Option<Value>>, Shape), IndexError> {
    let (last, parents) = path.split_last().expect("index paths are never empty");
    let mut cur = doc;
    for (depth, Segment::Field(name)) in parents.iter().enumerate() {
        match cur.get(name) {
            Some(Bson::Document(d)) => cur = d,
            Some(Bson::Array(_)) => {
                return Err(IndexError::ArrayInPath {
                    index: def.id,
                    name: def.name.clone(),
                    path: crate::path::DocumentPath::new(path[..=depth].to_vec()),
                })
            }
            _ => return Ok((vec![None], Shape::Scalar)),
        }
    }
    let Segment::Field(last) = last;
    Ok(match cur.get(last) {
        None => (vec![None], Shape::Scalar),
        Some(Bson::Array(items)) if items.is_empty() => {
            (vec![Some(Bson::Array(vec![]))], Shape::EmptyArray)
        }
        Some(Bson::Array(items)) => (items.iter().cloned().map(Some).collect(), Shape::Array),
        Some(v) => (vec![Some(v.clone())], Shape::Scalar),
    })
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
    fn arrays_inside_a_path_and_unsupported_types_are_refused() {
        let d = def(&[("a.b", Direction::Asc)], true);
        assert!(matches!(
            extract(&d, &doc! { "a": [{ "b": 1 }] }),
            Err(IndexError::ArrayInPath { .. })
        ));
        let d = def(&[("a", Direction::Asc)], true);
        assert!(matches!(
            extract(&d, &doc! { "a": Bson::MinKey }),
            Err(IndexError::UnsupportedType { .. })
        ));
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
