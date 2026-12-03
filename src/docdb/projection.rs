//! Projections: which fields of a matched document a read returns (`find`'s
//! `projection`, `findAndModify`'s `fields`).
//!
//! # Syntax
//!
//! ```text
//! { <field>: 1, ... }    inclusion: only these fields, plus _id
//! { <field>: 0, ... }    exclusion: every field but these
//! ```
//!
//! A value is a number or a boolean: non-zero or `true` includes, zero or
//! `false` excludes. Inclusions and exclusions can't be mixed, except for
//! `_id`, which is returned unless excluded in either form. An empty
//! projection returns whole documents.
//!
//! Only top-level field names are supported. Dotted paths, `$`-prefixed
//! names and operator values (`$slice`, `$elemMatch`, expressions, ...) are
//! rejected rather than ignored.
//!
//! An inclusion projection returns the included fields in the document's own
//! field order. Fields the document doesn't have are left out.

use std::collections::HashSet;

use bson::{Bson, Document};

use crate::crud::bad_value;
use crate::error::CommandError;

/// A parsed, non-empty projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Projection {
    mode: Mode,
    /// The fields listed, other than `_id`.
    fields: HashSet<String>,
    include_id: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Include,
    Exclude,
}

impl Projection {
    /// Parses a projection document. `None` if it returns whole documents.
    pub fn parse(spec: &Document) -> Result<Option<Self>, CommandError> {
        let mut mode = None;
        let mut fields = HashSet::new();
        let mut include_id = true;
        for (name, value) in spec {
            if name.is_empty() || name.starts_with('$') || name.contains('.') {
                return Err(bad_value(format!(
                    "projection field '{name}' is not supported: only top-level field names are"
                )));
            }
            let include = match value {
                Bson::Boolean(b) => *b,
                Bson::Int32(i) => *i != 0,
                Bson::Int64(i) => *i != 0,
                Bson::Double(f) => *f != 0.0,
                _ => {
                    return Err(bad_value(format!(
                    "projection value for '{name}' is not supported: only numbers and booleans are"
                )))
                }
            };
            if name == "_id" {
                include_id = include;
                continue;
            }
            let this = if include {
                Mode::Include
            } else {
                Mode::Exclude
            };
            match mode {
                Some(m) if m != this => {
                    return Err(bad_value(format!(
                        "projection can't mix inclusion and exclusion (at '{name}')"
                    )))
                }
                _ => mode = Some(this),
            }
            fields.insert(name.clone());
        }
        let mode = match mode {
            Some(mode) => mode,
            // Only `_id`: `{_id: 1}` returns just the id, `{_id: 0}` all but.
            None if spec.is_empty() => return Ok(None),
            None if include_id => Mode::Include,
            None => Mode::Exclude,
        };
        Ok(Some(Self {
            mode,
            fields,
            include_id,
        }))
    }

    /// The projected copy of `doc`.
    pub fn apply(&self, doc: Document) -> Document {
        doc.into_iter()
            .filter(|(name, _)| {
                if name == "_id" {
                    return self.include_id;
                }
                let listed = self.fields.contains(name);
                match self.mode {
                    Mode::Include => listed,
                    Mode::Exclude => !listed,
                }
            })
            .collect()
    }
}

/// Applies an optional projection to each document.
pub fn project_all(projection: Option<&Projection>, docs: Vec<Document>) -> Vec<Document> {
    match projection {
        None => docs,
        Some(p) => docs.into_iter().map(|d| p.apply(d)).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;

    fn project(spec: Document, d: Document) -> Document {
        match Projection::parse(&spec).unwrap() {
            Some(p) => p.apply(d),
            None => d,
        }
    }

    fn sample() -> Document {
        doc! { "_id": 7, "a": 1, "b": { "c": 2 }, "d": "x" }
    }

    #[test]
    fn inclusion_keeps_listed_fields_and_id_in_document_order() {
        assert_eq!(
            project(doc! { "d": 1, "a": true }, sample()),
            doc! { "_id": 7, "a": 1, "d": "x" }
        );
        assert_eq!(
            project(doc! { "a": 1, "_id": 0 }, sample()),
            doc! { "a": 1 }
        );
        // A listed field the document lacks is left out.
        assert_eq!(project(doc! { "zz": 1 }, sample()), doc! { "_id": 7 });
        assert_eq!(project(doc! { "_id": 1 }, sample()), doc! { "_id": 7 });
    }

    #[test]
    fn exclusion_drops_listed_fields() {
        assert_eq!(
            project(doc! { "b": 0, "d": false }, sample()),
            doc! { "_id": 7, "a": 1 }
        );
        assert_eq!(
            project(doc! { "_id": 0 }, sample()),
            doc! { "a": 1, "b": { "c": 2 }, "d": "x" }
        );
        assert_eq!(
            project(doc! { "_id": 0, "a": 0 }, sample()),
            doc! { "b": { "c": 2 }, "d": "x" }
        );
    }

    #[test]
    fn empty_projection_returns_whole_documents() {
        assert_eq!(Projection::parse(&doc! {}).unwrap(), None);
    }

    #[test]
    fn rejects_what_is_not_supported() {
        for spec in [
            doc! { "a": 1, "b": 0 },
            doc! { "a.b": 1 },
            doc! { "$a": 1 },
            doc! { "a": "x" },
            doc! { "a": { "$slice": 1 } },
            doc! { "": 1 },
        ] {
            assert!(Projection::parse(&spec).is_err(), "{spec}");
        }
    }
}
