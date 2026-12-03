//! Update documents: how `update` and `findAndModify` change a matched
//! document.
//!
//! # Syntax
//!
//! ```text
//! { <field>: <value>, ... }                          replacement
//! { $set: { <path>: <value>, ... },                  update operators
//!   $unset: { <path>: <ignored>, ... } }
//! ```
//!
//! An update is a replacement if its first field doesn't start with `$`, and
//! update operators if it does; the two can't be mixed. Update pipelines
//! (arrays) and operators other than `$set` and `$unset` are rejected rather
//! than ignored.
//!
//! # Semantics
//!
//! * A replacement becomes the whole document, keeping the matched
//!   document's `_id`. It may repeat that `_id`, but not change it.
//! * `$set` writes the value at a path, replacing the field if present (in
//!   place) or appending it if not, and creating missing embedded documents
//!   along a dotted path. A path through a field that holds anything other
//!   than a document (including an array) is an error.
//! * `$unset` removes the field at a path. A missing field, or a path through
//!   a non-document, is left alone.
//! * Paths are field names, or dotted names into embedded documents. Two
//!   paths in one update can't be the same, or one a prefix of the other.
//! * The `_id` can't be unset, or set to a different value.
//!
//! # Upserts
//!
//! When nothing matches an upsert, a replacement is inserted as is. Its
//! `_id` is the replacement's own, else the filter's `_id` equality (see
//! [`Filter::id_equality`]), else a new ObjectId. Upserts with update
//! operators aren't supported yet: which of the filter's conditions seed
//! the new document is left to be specified.

use bson::{Bson, Document};

use crate::crud::bad_value;
use crate::error::CommandError;
use crate::filter::{FieldPath, Filter};
use crate::namespace::encode_id;

/// A parsed update.
#[derive(Debug, Clone, PartialEq)]
pub enum Update {
    Replacement(Document),
    Operators(Vec<Operation>),
}

/// One field change made by an update operator.
#[derive(Debug, Clone, PartialEq)]
pub enum Operation {
    Set(FieldPath, Bson),
    Unset(FieldPath),
}

impl Operation {
    fn path(&self) -> &FieldPath {
        match self {
            Operation::Set(path, _) | Operation::Unset(path) => path,
        }
    }
}

impl Update {
    /// Parses a statement's `u`, or `findAndModify`'s `update`.
    pub fn parse(update: &Bson) -> Result<Self, CommandError> {
        let update = match update {
            Bson::Document(d) => d,
            Bson::Array(_) => return Err(bad_value("update pipelines are not supported")),
            _ => return Err(bad_value("an update must be a document")),
        };
        let is_operator = |name: &str| name.starts_with('$');
        let operators = update.keys().next().is_some_and(|k| is_operator(k));
        if update.keys().any(|k| is_operator(k) != operators) {
            return Err(bad_value(
                "an update can't mix update operators and replacement fields",
            ));
        }
        if !operators {
            return Ok(Update::Replacement(update.clone()));
        }

        let mut ops = vec![];
        for (name, fields) in update {
            let Bson::Document(fields) = fields else {
                return Err(bad_value(format!("'{name}' must be a document")));
            };
            if fields.is_empty() {
                return Err(bad_value(format!("'{name}' must not be empty")));
            }
            for (path, value) in fields {
                let path = FieldPath::parse(path)?;
                ops.push(match name.as_str() {
                    "$set" => Operation::Set(path, value.clone()),
                    "$unset" => Operation::Unset(path),
                    other => {
                        return Err(bad_value(format!(
                            "update operator '{other}' is not supported"
                        )))
                    }
                });
            }
        }
        // No two operations may touch the same field, or one inside another.
        for (i, a) in ops.iter().enumerate() {
            for b in &ops[i + 1..] {
                let (a, b) = (a.path().segments(), b.path().segments());
                let shorter = a.len().min(b.len());
                if a[..shorter] == b[..shorter] {
                    return Err(bad_value(format!(
                        "updating the path '{}' would conflict with updating '{}'",
                        a.join("."),
                        b.join(".")
                    )));
                }
            }
        }
        Ok(Update::Operators(ops))
    }

    /// The document `old` becomes.
    pub fn apply(&self, old: &Document) -> Result<Document, CommandError> {
        let new = match self {
            Update::Replacement(replacement) => {
                let mut new = Document::new();
                if let Some(id) = old.get("_id") {
                    new.insert("_id", id.clone());
                }
                for (name, value) in replacement {
                    if name != "_id" {
                        new.insert(name.clone(), value.clone());
                    }
                }
                if let Some(id) = replacement.get("_id") {
                    check_same_id(old.get("_id"), Some(id))?;
                }
                new
            }
            Update::Operators(ops) => {
                let mut new = old.clone();
                for op in ops {
                    match op {
                        Operation::Set(path, value) => set(&mut new, path, value.clone())?,
                        Operation::Unset(path) => unset(&mut new, path),
                    }
                }
                check_same_id(old.get("_id"), new.get("_id"))?;
                new
            }
        };
        Ok(new)
    }

    /// The document an upsert inserts when `filter` matched nothing. It has
    /// no `_id` if a new one is to be generated.
    pub fn upsert_document(&self, filter: &Filter) -> Result<Document, CommandError> {
        match self {
            Update::Replacement(replacement) => {
                let mut doc = replacement.clone();
                if !doc.contains_key("_id") {
                    if let Some(id) = filter.id_equality() {
                        let mut with_id = Document::new();
                        with_id.insert("_id", id.clone());
                        with_id.extend(doc);
                        doc = with_id;
                    }
                }
                Ok(doc)
            }
            Update::Operators(_) => Err(bad_value(
                "upsert with update operators is not supported; use a replacement document",
            )),
        }
    }
}

/// Fails unless `new` is the same `_id` as `old`.
fn check_same_id(old: Option<&Bson>, new: Option<&Bson>) -> Result<(), CommandError> {
    let same = match (old, new) {
        (None, None) => true,
        // Ids that compare equal share a key (`1` and `1.0`, say).
        (Some(old), Some(new)) => match (encode_id(old), encode_id(new)) {
            (Ok(old), Ok(new)) => old == new,
            _ => false,
        },
        _ => false,
    };
    if same {
        Ok(())
    } else {
        Err(bad_value(
            "an update can't change or remove the '_id' field",
        ))
    }
}

fn set(doc: &mut Document, path: &FieldPath, value: Bson) -> Result<(), CommandError> {
    let (last, parents) = path.segments().split_last().expect("paths are never empty");
    let mut cur = doc;
    for (depth, name) in parents.iter().enumerate() {
        if !cur.contains_key(name) {
            cur.insert(name.clone(), Document::new());
        }
        cur = match cur.get_mut(name) {
            Some(Bson::Document(d)) => d,
            _ => {
                return Err(bad_value(format!(
                    "can't set '{path}': '{}' is not a document",
                    path.segments()[..=depth].join(".")
                )))
            }
        };
    }
    // `insert` replaces an existing field in place, or appends a new one.
    cur.insert(last.clone(), value);
    Ok(())
}

fn unset(doc: &mut Document, path: &FieldPath) {
    let (last, parents) = path.segments().split_last().expect("paths are never empty");
    let mut cur = doc;
    for name in parents {
        cur = match cur.get_mut(name) {
            Some(Bson::Document(d)) => d,
            _ => return,
        };
    }
    // Keeps the other fields in order.
    cur.remove(last);
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn apply(update: Document, old: Document) -> Result<Document, CommandError> {
        Update::parse(&Bson::Document(update))?.apply(&old)
    }

    #[test]
    fn replacement_keeps_the_id_first() {
        assert_eq!(
            apply(doc! { "b": 2, "a": 1 }, doc! { "_id": 1, "x": 0 }).unwrap(),
            doc! { "_id": 1, "b": 2, "a": 1 }
        );
        // Repeating the id (by value) is fine; changing it isn't.
        assert_eq!(
            apply(doc! { "a": 1, "_id": 1.0 }, doc! { "_id": 1 }).unwrap(),
            doc! { "_id": 1, "a": 1 }
        );
        assert!(apply(doc! { "_id": 2 }, doc! { "_id": 1 }).is_err());
        // An empty replacement leaves only the id.
        assert_eq!(
            apply(doc! {}, doc! { "_id": 1, "a": 1 }).unwrap(),
            doc! { "_id": 1 }
        );
    }

    #[test]
    fn set_replaces_in_place_and_appends() {
        assert_eq!(
            apply(
                doc! { "$set": { "a": 10, "z": true } },
                doc! { "_id": 1, "a": 1, "b": 2 }
            )
            .unwrap(),
            doc! { "_id": 1, "a": 10, "b": 2, "z": true }
        );
    }

    #[test]
    fn set_creates_embedded_documents() {
        assert_eq!(
            apply(
                doc! { "$set": { "a.b.c": 1, "x.y": 2 } },
                doc! { "_id": 1, "x": { "w": 0 } }
            )
            .unwrap(),
            doc! { "_id": 1, "x": { "w": 0, "y": 2 }, "a": { "b": { "c": 1 } } }
        );
        // Through a non-document (arrays included) is an error.
        assert!(apply(doc! { "$set": { "a.b": 1 } }, doc! { "_id": 1, "a": 5 }).is_err());
        assert!(apply(doc! { "$set": { "a.0": 1 } }, doc! { "_id": 1, "a": [5] }).is_err());
    }

    #[test]
    fn unset_removes_and_ignores_missing() {
        assert_eq!(
            apply(
                doc! { "$unset": { "a": "", "b.c": 1, "nope": 1, "d.e": 1 } },
                doc! { "_id": 1, "a": 1, "b": { "c": 1, "k": 2 }, "d": 3, "z": 0 }
            )
            .unwrap(),
            doc! { "_id": 1, "b": { "k": 2 }, "d": 3, "z": 0 }
        );
    }

    #[test]
    fn id_is_immutable() {
        assert!(apply(doc! { "$unset": { "_id": 1 } }, doc! { "_id": 1 }).is_err());
        assert!(apply(doc! { "$set": { "_id": 2 } }, doc! { "_id": 1 }).is_err());
        assert!(apply(doc! { "$set": { "_id": 1 } }, doc! { "_id": 1 }).is_ok());
    }

    #[test]
    fn rejects_what_is_not_supported() {
        for update in [
            bson::bson!({ "$inc": { "a": 1 } }),
            bson::bson!({ "$set": { "a": 1 }, "b": 2 }),
            bson::bson!({ "b": 2, "$set": { "a": 1 } }),
            bson::bson!([{ "$set": { "a": 1 } }]),
            bson::bson!({ "$set": { "a": 1, "a.b": 2 } }),
            bson::bson!({ "$set": { "a": 1 }, "$unset": { "a": 1 } }),
            bson::bson!({ "$set": {} }),
            bson::bson!({ "$set": 1 }),
            bson::bson!({ "$set": { "$a": 1 } }),
            bson::bson!(5),
        ] {
            assert!(Update::parse(&update).is_err(), "{update}");
        }
        // Sibling paths are fine.
        assert!(Update::parse(&bson::bson!({ "$set": { "a.b": 1, "a.c": 2 } })).is_ok());
    }

    #[test]
    fn upsert_documents() {
        let filter = Filter::parse(&doc! { "_id": 9, "k": 1 }).unwrap();
        let replacement = Update::parse(&bson::bson!({ "a": 1 })).unwrap();
        assert_eq!(
            replacement.upsert_document(&filter).unwrap(),
            doc! { "_id": 9, "a": 1 }
        );
        let own_id = Update::parse(&bson::bson!({ "a": 1, "_id": 3 })).unwrap();
        assert_eq!(
            own_id.upsert_document(&filter).unwrap(),
            doc! { "a": 1, "_id": 3 }
        );
        let no_id = Filter::parse(&doc! { "k": 1 }).unwrap();
        assert_eq!(
            replacement.upsert_document(&no_id).unwrap(),
            doc! { "a": 1 }
        );
        let ops = Update::parse(&bson::bson!({ "$set": { "a": 1 } })).unwrap();
        assert!(ops.upsert_document(&filter).is_err());
    }
}
