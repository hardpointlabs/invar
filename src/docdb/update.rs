//! Update documents: how `update` and `findAndModify` change a matched
//! document.
//!
//! # Syntax
//!
//! ```text
//! { <field>: <value>, ... }                          replacement
//! { $set: { <path>: <value>, ... },                  update operators
//!   $unset: { <path>: <ignored>, ... },
//!   $inc: { <path>: <number>, ... } }
//! ```
//!
//! An update is a replacement if its first field doesn't start with `$`, and
//! update operators if it does; the two can't be mixed. Update pipelines
//! (arrays) and operators other than `$set`, `$unset` and `$inc` are rejected
//! rather than ignored.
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
//! * `$inc` adds a number (negative to subtract) to the field at a path. A
//!   missing field is set to that number, created as `$set` would. A field
//!   that holds anything other than a number, `null` included, is an error.
//!   Int32 and int64 add to the wider of the two types, and an int32 sum that
//!   doesn't fit becomes an int64. An int64 sum that doesn't fit is an error,
//!   never rounded or wrapped. With a double, the sum is a double. Decimal128
//!   isn't supported.
//!   These rules, and where they depart from DocumentDB's, are in
//!   `mongo/papertrail/experiments/DocumentDB/results/2027-01-01-pg17-1.2.0-inc`.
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
    /// The amount is an int32, int64 or double.
    Inc(FieldPath, Bson),
}

impl Operation {
    fn path(&self) -> &FieldPath {
        match self {
            Operation::Set(path, _) | Operation::Unset(path) | Operation::Inc(path, _) => path,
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
                    "$inc" => {
                        check_number(&path, value)?;
                        Operation::Inc(path, value.clone())
                    }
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
                        Operation::Inc(path, amount) => inc(&mut new, path, amount)?,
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

fn inc(doc: &mut Document, path: &FieldPath, amount: &Bson) -> Result<(), CommandError> {
    let sum = match path.resolve(doc) {
        Some(current) => {
            check_number(path, current)?;
            add(current, amount).ok_or_else(|| {
                bad_value(format!(
                    "can't increment '{path}': {current} + {amount} doesn't fit in an int64"
                ))
            })?
        }
        // Missing, or behind a non-document, which `set` refuses.
        None => amount.clone(),
    };
    set(doc, path, sum)
}

/// Fails unless `value`, which `$inc` finds at `path` or adds to it, is a
/// number it can add.
fn check_number(path: &FieldPath, value: &Bson) -> Result<(), CommandError> {
    match value {
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) => Ok(()),
        Bson::Decimal128(_) => Err(bad_value(format!(
            "can't increment '{path}': decimal128 values are not supported"
        ))),
        other => Err(bad_value(format!(
            "can't increment '{path}': a value of type {:?} is not a number",
            other.element_type()
        ))),
    }
}

/// `a + b`, or `None` if it overflows an int64. Both are numbers that
/// [`check_number`] accepts.
fn add(a: &Bson, b: &Bson) -> Option<Bson> {
    let int = |v: &Bson| match v {
        Bson::Int32(i) => Some(i64::from(*i)),
        Bson::Int64(i) => Some(*i),
        _ => None,
    };
    let double = |v: &Bson| match v {
        Bson::Double(f) => *f,
        v => int(v).map_or(f64::NAN, |i| i as f64),
    };
    let (Some(x), Some(y)) = (int(a), int(b)) else {
        return Some(Bson::Double(double(a) + double(b)));
    };
    let sum = x.checked_add(y)?;
    Some(match (a, b, i32::try_from(sum)) {
        (Bson::Int32(_), Bson::Int32(_), Ok(sum)) => Bson::Int32(sum),
        _ => Bson::Int64(sum),
    })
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
    fn inc_adds_in_place_and_creates() {
        assert_eq!(
            apply(
                doc! { "$inc": { "a": 2, "b.c": -1, "x.y": 5_i64 }, "$set": { "z": 1 } },
                doc! { "_id": 1, "a": 1, "b": { "c": 1, "k": 2 }, "m": 0 }
            )
            .unwrap(),
            doc! {
                "_id": 1, "a": 3, "b": { "c": 0, "k": 2 }, "m": 0,
                "x": { "y": 5_i64 }, "z": 1,
            }
        );
    }

    #[test]
    fn inc_result_types() {
        let max = i64::from(i32::MAX);
        for (current, amount, sum) in [
            (Bson::Int32(1), Bson::Int32(2), Bson::Int32(3)),
            (Bson::Int32(1), Bson::Int64(2), Bson::Int64(3)),
            (Bson::Int64(1), Bson::Int32(2), Bson::Int64(3)),
            (Bson::Int32(1), Bson::Double(0.5), Bson::Double(1.5)),
            (Bson::Double(0.5), Bson::Int64(1), Bson::Double(1.5)),
            // An int32 sum widens rather than wraps.
            (Bson::Int32(i32::MAX), Bson::Int32(1), Bson::Int64(max + 1)),
            (
                Bson::Int32(i32::MIN),
                Bson::Int32(-1),
                Bson::Int64(-max - 2),
            ),
            (
                Bson::Int64(i64::MAX - 1),
                Bson::Int32(1),
                Bson::Int64(i64::MAX),
            ),
        ] {
            let new = apply(
                doc! { "$inc": { "a": amount.clone() } },
                doc! { "a": current.clone() },
            );
            assert_eq!(new.unwrap(), doc! { "a": sum }, "{current} + {amount}");
        }
        // An int64 sum has nothing wider to go to.
        for (current, amount) in [(i64::MAX, 1), (i64::MIN, -1)] {
            assert!(apply(doc! { "$inc": { "a": amount } }, doc! { "a": current }).is_err());
        }
    }

    #[test]
    fn inc_rejects_what_is_not_a_number() {
        let decimal = Bson::Decimal128(bson::Decimal128::from_bytes([0; 16]));
        for value in [Bson::Null, "1".into(), true.into(), doc! {}.into(), decimal] {
            let update = bson::bson!({ "$inc": { "a": value.clone() } });
            assert!(Update::parse(&update).is_err(), "{update}");
            assert!(
                apply(doc! { "$inc": { "a": 1 } }, doc! { "a": value.clone() }).is_err(),
                "{value}"
            );
        }
        // Nor does it reach through one.
        assert!(apply(doc! { "$inc": { "a.b": 1 } }, doc! { "a": 5 }).is_err());
        assert!(apply(doc! { "$inc": { "a.0": 1 } }, doc! { "a": [5] }).is_err());
    }

    #[test]
    fn id_is_immutable() {
        assert!(apply(doc! { "$inc": { "_id": 1 } }, doc! { "_id": 1 }).is_err());
        assert!(apply(doc! { "$unset": { "_id": 1 } }, doc! { "_id": 1 }).is_err());
        assert!(apply(doc! { "$set": { "_id": 2 } }, doc! { "_id": 1 }).is_err());
        assert!(apply(doc! { "$set": { "_id": 1 } }, doc! { "_id": 1 }).is_ok());
    }

    #[test]
    fn rejects_what_is_not_supported() {
        for update in [
            bson::bson!({ "$mul": { "a": 1 } }),
            bson::bson!({ "$inc": { "a": 1 }, "$set": { "a": 1 } }),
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
