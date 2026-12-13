//! Aggregation expressions: what `$group`'s key and accumulators, and
//! `$replaceRoot`'s `newRoot`, are written in (aggregate/distinct RFC,
//! "Expressions").
//!
//! ```text
//! "$a", "$a.b"          the value at that path, or missing
//! any other string,     that literal
//!   number, null, ...
//! {name: <expr>, ...}   a document of the fields' values, missing ones left out
//! ```
//!
//! Dotted names descend into embedded documents, and anything else on the
//! way (an array, `null`, a number) makes the value missing
//! ([`FieldPath::resolve`]). Unlike filters, expressions don't read paths
//! through arrays yet: that is the array paths RFC's second phase.
//!
//! Not supported, and rejected: `"$"`, variables (`"$$ROOT"`), operators
//! (a document with a `$`-prefixed field, such as `{$literal: 1}`), and
//! arrays of expressions.
//!
//! [`group_key`] gives a value's identity under the filter's `$eq`, for
//! grouping and for `distinct`.

use bson::{Bson, Document};
use document::index::encoding::encode_value;

use crate::crud::bad_value;
use crate::error::CommandError;
use crate::filter::FieldPath;

/// A parsed expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// `"$a.b"`
    Path(FieldPath),
    /// Any value that isn't a path, a document or an array.
    Literal(Bson),
    /// `{name: <expr>, ...}`, in field order.
    Document(Vec<(String, Expr)>),
}

impl Expr {
    pub fn parse(value: &Bson) -> Result<Self, CommandError> {
        match value {
            Bson::String(s) if s.starts_with("$$") => Err(bad_value(format!(
                "expression '{s}': variables are not supported"
            ))),
            Bson::String(s) if s == "$" => Err(bad_value(
                "expression '$' is not supported: a field path needs a name after '$'",
            )),
            Bson::String(s) if s.starts_with('$') => FieldPath::parse(&s[1..])
                .map(Expr::Path)
                .map_err(|e| bad_value(format!("expression '{s}': {e}"))),
            Bson::Document(d) => {
                let mut fields = Vec::with_capacity(d.len());
                for (name, value) in d {
                    if name.starts_with('$') {
                        return Err(bad_value(format!(
                            "expression operator '{name}' is not supported"
                        )));
                    }
                    fields.push((name.clone(), Expr::parse(value)?));
                }
                Ok(Expr::Document(fields))
            }
            Bson::Array(_) => Err(bad_value("array expressions are not supported")),
            other => Ok(Expr::Literal(other.clone())),
        }
    }

    /// The expression's value in `doc`, or `None` if it is missing.
    pub fn eval(&self, doc: &Document) -> Option<Bson> {
        match self {
            Expr::Path(path) => path.resolve(doc).cloned(),
            Expr::Literal(value) => Some(value.clone()),
            Expr::Document(fields) => {
                let mut out = Document::new();
                for (name, expr) in fields {
                    if let Some(value) = expr.eval(doc) {
                        out.insert(name.clone(), value);
                    }
                }
                Some(Bson::Document(out))
            }
        }
    }
}

/// Bytes that are equal for two values exactly when the filter's `$eq` holds
/// between them: numbers by value whatever their type, documents field by
/// field in order, arrays element by element. Fails on decimal128 values,
/// which don't compare with the other numbers here.
pub fn group_key(value: &Bson) -> Result<Vec<u8>, CommandError> {
    let mut out = vec![];
    key_bytes(value, &mut out)?;
    Ok(out)
}

/// Tags of the encodings [`key_bytes`] adds to the index key encoding's.
/// Neither is a tag of that encoding (see `document::index::encoding`), and
/// neither is 0, which ends a document or an array.
const DOCUMENT: u8 = 0xE0;
const ARRAY: u8 = 0xE1;
/// A value of a type the index key encoding doesn't cover: compared by type
/// and exact value, as `$eq` compares them.
const OTHER: u8 = 0xEF;
/// Starts each field of a document, so that the end (0) can't be mistaken
/// for an empty field name.
const FIELD: u8 = 0x01;

fn key_bytes(value: &Bson, out: &mut Vec<u8>) -> Result<(), CommandError> {
    match value {
        Bson::Decimal128(_) => Err(bad_value("decimal128 values are not supported")),
        Bson::Document(d) => {
            out.push(DOCUMENT);
            for (name, value) in d {
                out.push(FIELD);
                out.extend_from_slice(name.as_bytes());
                // Field names can't hold 0, so it ends the name.
                out.push(0);
                key_bytes(value, out)?;
            }
            out.push(0);
            Ok(())
        }
        Bson::Array(items) => {
            out.push(ARRAY);
            for item in items {
                key_bytes(item, out)?;
            }
            out.push(0);
            Ok(())
        }
        other => {
            if encode_value(other, out).is_err() {
                // Raw BSON is self-delimiting given its type: the length of a
                // string or code is in it, a regex ends at its second 0.
                let mut raw = Vec::new();
                bson::doc! { "": other.clone() }
                    .to_writer(&mut raw)
                    .map_err(|e| bad_value(e.to_string()))?;
                out.push(OTHER);
                out.extend_from_slice(&(raw.len() as u32).to_be_bytes());
                out.extend_from_slice(&raw);
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{doc, oid::ObjectId, Decimal128, Regex};

    fn expr(v: Bson) -> Expr {
        Expr::parse(&v).unwrap()
    }

    #[test]
    fn paths_literals_and_documents() {
        let d = doc! {"a": 1, "sub": {"x": "y"}, "arr": [{"w": 1}], "n": null};
        assert_eq!(expr("$a".into()).eval(&d), Some(Bson::Int32(1)));
        assert_eq!(expr("$sub.x".into()).eval(&d), Some("y".into()));
        assert_eq!(expr("$missing".into()).eval(&d), None);
        // Paths don't descend into arrays, null or scalars.
        assert_eq!(expr("$arr.w".into()).eval(&d), None);
        assert_eq!(expr("$n.x".into()).eval(&d), None);
        assert_eq!(expr("$a.x".into()).eval(&d), None);
        // Literals.
        assert_eq!(expr("k".into()).eval(&d), Some("k".into()));
        assert_eq!(expr(Bson::Int64(7)).eval(&d), Some(Bson::Int64(7)));
        assert_eq!(expr(Bson::Null).eval(&d), Some(Bson::Null));
        // Documents: evaluated at every level, missing fields left out.
        assert_eq!(
            expr(doc! {"a": "$a", "m": "$missing", "in": {"x": "$sub.x", "lit": 2}}.into())
                .eval(&d),
            Some(doc! {"a": 1, "in": {"x": "y", "lit": 2}}.into())
        );
        assert_eq!(expr(doc! {}.into()).eval(&d), Some(doc! {}.into()));
    }

    #[test]
    fn rejects_what_isnt_supported() {
        for bad in [
            Bson::from("$"),
            "$$ROOT".into(),
            "$a..b".into(),
            "$a.$b".into(),
            doc! {"$literal": 1}.into(),
            doc! {"x": {"$add": [1, 2]}}.into(),
            Bson::Array(vec!["$a".into(), 1.into()]),
        ] {
            assert!(Expr::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn group_keys_follow_eq() {
        let key = |v: Bson| group_key(&v).unwrap();
        // Numbers by value.
        assert_eq!(key(Bson::Int32(1)), key(Bson::Double(1.0)));
        assert_eq!(key(Bson::Int32(1)), key(Bson::Int64(1)));
        assert_ne!(key(Bson::Int32(1)), key("1".into()));
        assert_eq!(key(Bson::Double(f64::NAN)), key(Bson::Double(f64::NAN)));
        assert_eq!(key(Bson::Double(-0.0)), key(Bson::Int32(0)));
        // Documents field by field, in order, with numbers by value inside.
        assert_eq!(
            key(doc! {"p": 1, "q": [2]}.into()),
            key(doc! {"p": 1.0, "q": [2_i64]}.into())
        );
        assert_ne!(
            key(doc! {"p": 1, "q": 2}.into()),
            key(doc! {"q": 2, "p": 1}.into())
        );
        // An empty name, and nesting, stay apart from neighbouring values.
        assert_ne!(key(doc! {"": {}}.into()), key(doc! {}.into()));
        assert_ne!(
            key(Bson::Array(vec![doc! {}.into(), doc! {}.into()])),
            key(Bson::Array(vec![doc! {"": {}}.into()]))
        );
        assert_ne!(key(Bson::Array(vec![])), key(Bson::Null));
        assert_ne!(key(Bson::Array(vec![1.into()])), key(Bson::Int32(1)));
        // Types the index encoding doesn't cover: by type and exact value.
        let re = |p: &str| {
            Bson::RegularExpression(Regex {
                pattern: p.try_into().unwrap(),
                options: "".try_into().unwrap(),
            })
        };
        assert_eq!(key(re("a")), key(re("a")));
        assert_ne!(key(re("a")), key(re("b")));
        assert_eq!(
            key(doc! {"r": re("a"), "n": 1}.into()),
            key(doc! {"r": re("a"), "n": 1.0}.into())
        );
        assert_ne!(key(Bson::MinKey), key(Bson::MaxKey));
        assert_ne!(
            key(ObjectId::from_bytes([1; 12]).into()),
            key(ObjectId::from_bytes([2; 12]).into())
        );
        // Decimals don't compare with the other numbers.
        assert!(group_key(&Bson::Decimal128(Decimal128::from_bytes([0; 16]))).is_err());
        assert!(group_key(&doc! {"d": Decimal128::from_bytes([0; 16])}.into()).is_err());
    }

    /// The property the keys exist for, over random values: equal keys
    /// exactly when `$eq` holds.
    #[test]
    fn group_keys_agree_with_values_equal() {
        use crate::test_values::{indexable, Rng};
        let mut r = Rng(0x6A0_0B5EED);
        let values: Vec<Bson> = (0..400).map(|_| indexable(&mut r, 0)).collect();
        for a in &values {
            for b in &values {
                assert_eq!(
                    crate::filter::values_equal(a, b),
                    group_key(a).unwrap() == group_key(b).unwrap(),
                    "{a:?} vs {b:?}"
                );
            }
        }
    }
}
