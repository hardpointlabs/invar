//! Query filters: the documents a `find` or `delete` applies to.
//!
//! A filter document is parsed into a [`Filter`] tree, then evaluated against
//! each candidate document. The tree keeps every field condition as its own
//! node, with its path and operand, so that a planner can later look at which
//! fields a filter constrains and how, to pick an index. (The only use of
//! that today is answering `_id` equality with a point read; see
//! [`Filter::id_equality`].)
//!
//! # Syntax
//!
//! ```text
//! { <path>: <value>, ... }                 every field condition holds
//! { <path>: { <op>: <operand>, ... } }     every operator holds
//! { $and: [<filter>, ...] }  { $or: [...] }  { $nor: [...] }
//! ```
//!
//! A path is a field name, or dotted names into embedded documents and
//! arrays (`a.b`).
//! A plain value means `$eq`. Field operators: `$eq`, `$ne`, `$gt`, `$gte`,
//! `$lt`, `$lte`, `$in`, `$nin`, `$exists`, and `$not` around other
//! operators. Anything else (regular expressions, `$elemMatch`, `$expr`,
//! ...) is rejected rather than ignored.
//!
//! # Semantics
//!
//! * Numbers compare by value whatever their BSON type: `1`, `1.0` and
//!   `NumberLong(1)` are equal. NaN equals NaN, and is in a range only if the
//!   range's bound is NaN too: `{$lt: 5}` doesn't match it, `{$lte: NaN}`
//!   matches nothing else.
//! * Range operators only match values in the operand's type class
//!   (numbers, strings, ObjectIds, booleans, dates, timestamps, null):
//!   `{a: {$gt: 5}}` never matches a string. Range operands can't be
//!   documents, arrays or binary data.
//! * Strings compare bytewise (no collation).
//! * A path is read by [`document::path::resolve`] (the array paths RFC):
//!   on an array, a step applies to each element that is a document, and a
//!   numeric step also takes the element at that position. So a path can
//!   find several values, be missing at several places, or find nothing:
//!   `a.b` finds 1 and 2 in `{a: [{b: 1}, {b: 2}]}`, is missing in
//!   `{a: [{c: 1}]}` and finds nothing in `{a: [1, 2]}`.
//! * A condition holds if it holds for any value found. Negated operators
//!   (`$ne`, `$nin`, `$not`) are the negation of that, so
//!   `{"a.b": {$ne: 1}}` doesn't match `{a: [{b: 1}, {b: 2}]}`.
//! * `null` matches a missing field: `{a: null}` matches documents without
//!   `a`, `{a: {$ne: null}}` only ones where `a` is present and not null.
//!   Use `$exists` to tell the two apart. A path that finds nothing matches
//!   no condition but `$exists: false` and the negated ones.
//! * A value that is an array matches a condition if the whole array does,
//!   or any of its elements does: `{tags: "audio"}` matches
//!   `{tags: ["audio", "usb"]}`. But an array the path's last step took by
//!   its position in another only matches whole: `{"a.0": 1}` doesn't match
//!   `{a: [[1, 2]]}`, `{"a.0": [1, 2]}` does.
//! * Documents and arrays are equal when they have the same fields (or
//!   elements) in the same order with equal values.

use std::cmp::Ordering;
use std::fmt;

use bson::{Bson, Document};
use document::path::{resolve, Found};

/// Why a filter document was rejected.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct FilterError(String);

fn err<T>(msg: impl Into<String>) -> Result<T, FilterError> {
    Err(FilterError(msg.into()))
}

/// A dotted path to a field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldPath(Vec<String>);

impl FieldPath {
    pub fn parse(path: &str) -> Result<Self, FilterError> {
        let segments: Vec<String> = path.split('.').map(str::to_string).collect();
        if segments.iter().any(|s| s.is_empty()) {
            return err(format!("invalid field path '{path}'"));
        }
        if segments.iter().any(|s| s.starts_with('$')) {
            return err(format!(
                "field path '{path}' can't contain names starting with '$'"
            ));
        }
        Ok(Self(segments))
    }

    pub fn segments(&self) -> &[String] {
        &self.0
    }

    /// The value at this path, or `None` if it's missing, without reading
    /// through arrays: an array before the last step makes the path missing.
    /// Only expressions read paths this way, until the array paths RFC's
    /// expression phase; filters, sorts and `distinct` use
    /// [`document::path::resolve`].
    pub fn resolve<'a>(&self, doc: &'a Document) -> Option<&'a Bson> {
        let (last, parents) = self.0.split_last().expect("paths are never empty");
        let mut cur = doc;
        for name in parents {
            match cur.get(name) {
                Some(Bson::Document(d)) => cur = d,
                _ => return None,
            }
        }
        cur.get(last)
    }
}

impl fmt::Display for FieldPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.join("."))
    }
}

/// A comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Gt,
    Gte,
    Lt,
    Lte,
}

/// A condition on one field's value.
#[derive(Debug, Clone, PartialEq)]
pub enum Condition {
    Cmp(CmpOp, Bson),
    In(Vec<Bson>),
    Nin(Vec<Bson>),
    Exists(bool),
    /// None of: the conditions don't all hold.
    Not(Vec<Condition>),
}

/// A parsed filter.
#[derive(Debug, Clone, PartialEq)]
pub enum Filter {
    /// Every sub-filter matches. An empty `And` matches everything.
    And(Vec<Filter>),
    /// At least one sub-filter matches.
    Or(Vec<Filter>),
    /// No sub-filter matches.
    Nor(Vec<Filter>),
    /// A condition on one field.
    Field {
        path: FieldPath,
        condition: Condition,
    },
}

impl Filter {
    /// The filter that matches every document.
    pub fn all() -> Self {
        Filter::And(vec![])
    }

    pub fn parse(doc: &Document) -> Result<Self, FilterError> {
        let mut parts = Vec::with_capacity(doc.len());
        for (key, value) in doc {
            match key.as_str() {
                "$and" | "$or" | "$nor" => {
                    let subs = parse_filter_list(key, value)?;
                    parts.push(match key.as_str() {
                        "$and" => Filter::And(subs),
                        "$or" => Filter::Or(subs),
                        _ => Filter::Nor(subs),
                    });
                }
                op if op.starts_with('$') => {
                    return err(format!("unsupported top-level operator: {op}"));
                }
                path => parse_field(FieldPath::parse(path)?, value, &mut parts)?,
            }
        }
        Ok(Filter::And(parts))
    }

    pub fn matches(&self, doc: &Document) -> bool {
        match self {
            Filter::And(subs) => subs.iter().all(|f| f.matches(doc)),
            Filter::Or(subs) => subs.iter().any(|f| f.matches(doc)),
            Filter::Nor(subs) => !subs.iter().any(|f| f.matches(doc)),
            Filter::Field { path, condition } => condition.holds(doc, path.segments()),
        }
    }

    /// If every match must have `_id` equal to one value, that value: the
    /// filter is, or is a conjunction including, `{_id: {$eq: v}}`.
    pub fn id_equality(&self) -> Option<&Bson> {
        match self {
            Filter::Field {
                path,
                condition: Condition::Cmp(CmpOp::Eq, v),
            } if path.segments() == ["_id"] => Some(v),
            Filter::And(subs) => subs.iter().find_map(Filter::id_equality),
            _ => None,
        }
    }
}

fn parse_filter_list(op: &str, value: &Bson) -> Result<Vec<Filter>, FilterError> {
    let Bson::Array(items) = value else {
        return err(format!("{op} needs an array"));
    };
    if items.is_empty() {
        return err(format!("{op} needs a non-empty array"));
    }
    items
        .iter()
        .map(|item| match item {
            Bson::Document(d) => Filter::parse(d),
            _ => err(format!("{op} entries must be documents")),
        })
        .collect()
}

/// Parses one `<path>: <value>` entry into one or more field conditions.
fn parse_field(path: FieldPath, value: &Bson, out: &mut Vec<Filter>) -> Result<(), FilterError> {
    match value {
        Bson::Document(d) if is_operator_document(d)? => {
            for condition in parse_operators(d)? {
                out.push(Filter::Field {
                    path: path.clone(),
                    condition,
                });
            }
        }
        _ => {
            check_operand(CmpOp::Eq, value)?;
            out.push(Filter::Field {
                path,
                condition: Condition::Cmp(CmpOp::Eq, value.clone()),
            });
        }
    }
    Ok(())
}

/// A document of operators (`{$gt: 1}`) rather than a value to compare with
/// (`{a: 1}`). Mixing the two is an error.
fn is_operator_document(d: &Document) -> Result<bool, FilterError> {
    let operators = d.keys().filter(|k| k.starts_with('$')).count();
    match operators {
        0 => Ok(false),
        n if n == d.len() => Ok(true),
        _ => err("can't mix operators and field names in one condition"),
    }
}

fn parse_operators(d: &Document) -> Result<Vec<Condition>, FilterError> {
    let mut out = Vec::with_capacity(d.len());
    for (op, operand) in d {
        let cmp = |op| -> Result<Condition, FilterError> {
            check_operand(op, operand)?;
            Ok(Condition::Cmp(op, operand.clone()))
        };
        out.push(match op.as_str() {
            "$eq" => cmp(CmpOp::Eq)?,
            "$ne" => cmp(CmpOp::Ne)?,
            "$gt" => cmp(CmpOp::Gt)?,
            "$gte" => cmp(CmpOp::Gte)?,
            "$lt" => cmp(CmpOp::Lt)?,
            "$lte" => cmp(CmpOp::Lte)?,
            "$in" | "$nin" => {
                let Bson::Array(items) = operand else {
                    return err(format!("{op} needs an array"));
                };
                for item in items {
                    check_operand(CmpOp::Eq, item)?;
                }
                if op == "$in" {
                    Condition::In(items.clone())
                } else {
                    Condition::Nin(items.clone())
                }
            }
            "$exists" => Condition::Exists(match operand {
                Bson::Boolean(b) => *b,
                Bson::Int32(i) => *i != 0,
                Bson::Int64(i) => *i != 0,
                Bson::Double(f) => *f != 0.0,
                _ => return err("$exists needs a boolean"),
            }),
            "$not" => match operand {
                Bson::Document(inner) if !inner.is_empty() && is_operator_document(inner)? => {
                    Condition::Not(parse_operators(inner)?)
                }
                _ => return err("$not needs a document of operators"),
            },
            other => return err(format!("unsupported filter operator: {other}")),
        });
    }
    Ok(out)
}

/// Rejects operands this filter can't compare with.
fn check_operand(op: CmpOp, operand: &Bson) -> Result<(), FilterError> {
    match operand {
        Bson::RegularExpression(_) => err("regular expressions are not supported in filters"),
        Bson::Decimal128(_)
        | Bson::JavaScriptCode(_)
        | Bson::JavaScriptCodeWithScope(_)
        | Bson::Symbol(_)
        | Bson::Undefined
        | Bson::DbPointer(_)
        | Bson::MinKey
        | Bson::MaxKey => err(format!(
            "values of type {:?} are not supported in filters",
            operand.element_type()
        )),
        Bson::Document(_) | Bson::Array(_) | Bson::Binary(_)
            if !matches!(op, CmpOp::Eq | CmpOp::Ne) =>
        {
            err(format!(
                "range comparisons with values of type {:?} are not supported",
                operand.element_type()
            ))
        }
        _ => Ok(()),
    }
}

impl Condition {
    /// Whether the condition holds for what `path` finds in `doc`.
    fn holds(&self, doc: &Document, path: &[String]) -> bool {
        let any = |test: &dyn Fn(Found<'_>) -> bool| any_found(doc, path, test);
        match self {
            Condition::Cmp(CmpOp::Eq, operand) => any(&|v| equals(v, operand)),
            Condition::Cmp(CmpOp::Ne, operand) => !any(&|v| equals(v, operand)),
            Condition::Cmp(op, operand) => any(&|v| in_range(*op, v, operand)),
            Condition::In(operands) => any(&|v| operands.iter().any(|o| equals(v, o))),
            Condition::Nin(operands) => !any(&|v| operands.iter().any(|o| equals(v, o))),
            Condition::Exists(exists) => any(&|v| v != Found::Missing) == *exists,
            Condition::Not(conditions) => !conditions.iter().all(|c| c.holds(doc, path)),
        }
    }
}

/// Whether `test` holds for anything `path` finds in `doc`. False if it finds
/// nothing.
fn any_found(doc: &Document, path: &[String], test: &dyn Fn(Found<'_>) -> bool) -> bool {
    let mut hit = false;
    resolve(doc, path, &mut |found: Found<'_>| hit = hit || test(found));
    hit
}

/// Whether `test` holds for a value found: null where it is missing, and an
/// array as a whole or any of its elements, unless it was taken by position.
fn any_value(found: Found<'_>, test: impl Fn(&Bson) -> bool) -> bool {
    match found {
        Found::Missing => test(&Bson::Null),
        Found::Positional(v) => test(v),
        Found::Value(v) => test(v) || matches!(v, Bson::Array(items) if items.iter().any(test)),
    }
}

/// `$eq` on one value found.
fn equals(found: Found<'_>, operand: &Bson) -> bool {
    any_value(found, |v| values_equal(v, operand))
}

/// `$gt`, `$gte`, `$lt`, `$lte`: only within the operand's type class, and
/// NaN only with NaN.
fn in_range(op: CmpOp, found: Found<'_>, operand: &Bson) -> bool {
    any_value(found, |v| {
        is_nan(v) == is_nan(operand)
            && compare_scalars(v, operand).is_some_and(|ord| match op {
                CmpOp::Gt => ord == Ordering::Greater,
                CmpOp::Gte => ord != Ordering::Less,
                CmpOp::Lt => ord == Ordering::Less,
                CmpOp::Lte => ord != Ordering::Greater,
                CmpOp::Eq | CmpOp::Ne => unreachable!("not a range operator"),
            })
    })
}

pub(crate) fn is_nan(v: &Bson) -> bool {
    matches!(v, Bson::Double(d) if d.is_nan())
}

/// Equality of two values, recursing into documents and arrays.
pub(crate) fn values_equal(a: &Bson, b: &Bson) -> bool {
    match (a, b) {
        (Bson::Document(x), Bson::Document(y)) => {
            x.len() == y.len()
                && x.iter()
                    .zip(y.iter())
                    .all(|((kx, vx), (ky, vy))| kx == ky && values_equal(vx, vy))
        }
        (Bson::Array(x), Bson::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(vx, vy)| values_equal(vx, vy))
        }
        _ => match compare_scalars(a, b) {
            Some(ord) => ord == Ordering::Equal,
            // Same type outside the comparable classes (binary, ...).
            None => std::mem::discriminant(a) == std::mem::discriminant(b) && a == b,
        },
    }
}

/// Orders two values of the same type class, or `None` when they aren't in
/// one (or the class has no order here).
fn compare_scalars(a: &Bson, b: &Bson) -> Option<Ordering> {
    match (a, b) {
        (Bson::Null, Bson::Null) => Some(Ordering::Equal),
        (Bson::String(x), Bson::String(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        (Bson::ObjectId(x), Bson::ObjectId(y)) => Some(x.bytes().cmp(&y.bytes())),
        (Bson::Boolean(x), Bson::Boolean(y)) => Some(x.cmp(y)),
        (Bson::DateTime(x), Bson::DateTime(y)) => {
            Some(x.timestamp_millis().cmp(&y.timestamp_millis()))
        }
        (Bson::Timestamp(x), Bson::Timestamp(y)) => {
            Some((x.time, x.increment).cmp(&(y.time, y.increment)))
        }
        _ => Some(compare_numbers(number(a)?, number(b)?)),
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Number {
    Int(i64),
    Float(f64),
}

pub(crate) fn number(v: &Bson) -> Option<Number> {
    match v {
        Bson::Int32(i) => Some(Number::Int(*i as i64)),
        Bson::Int64(i) => Some(Number::Int(*i)),
        Bson::Double(f) => Some(Number::Float(*f)),
        _ => None,
    }
}

pub(crate) fn compare_numbers(a: Number, b: Number) -> Ordering {
    match (a, b) {
        (Number::Int(x), Number::Int(y)) => x.cmp(&y),
        (Number::Float(x), Number::Float(y)) => compare_floats(x, y),
        (Number::Int(x), Number::Float(y)) => compare_int_float(x, y),
        (Number::Float(x), Number::Int(y)) => compare_int_float(y, x).reverse(),
    }
}

/// NaN equals NaN and is below every other number; -0 equals 0.
fn compare_floats(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => x.partial_cmp(&y).expect("neither is NaN"),
    }
}

/// Exact comparison of an integer with a double, without rounding the
/// integer to the nearest double.
fn compare_int_float(i: i64, f: f64) -> Ordering {
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    if f.is_nan() {
        return Ordering::Greater;
    }
    if f >= TWO_POW_63 {
        return Ordering::Less;
    }
    if f < -TWO_POW_63 {
        return Ordering::Greater;
    }
    let whole = f.trunc();
    // Exact: `whole` is integral and within the i64 range.
    match i.cmp(&(whole as i64)) {
        Ordering::Equal if f > whole => Ordering::Less,
        Ordering::Equal if f < whole => Ordering::Greater,
        ord => ord,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{doc, oid::ObjectId};

    fn parse(filter: Document) -> Filter {
        Filter::parse(&filter).unwrap_or_else(|e| panic!("{filter}: {e}"))
    }

    /// Which of `docs` (by their `_id`) the filter matches.
    fn matching(filter: Document, docs: &[Document]) -> Vec<i32> {
        let f = parse(filter);
        docs.iter()
            .filter(|d| f.matches(d))
            .map(|d| d.get_i32("_id").unwrap())
            .collect()
    }

    fn people() -> Vec<Document> {
        vec![
            doc! {"_id": 1, "name": "ann", "age": 31, "tags": ["a", "b"], "addr": {"city": "leeds", "zip": 1}},
            doc! {"_id": 2, "name": "bob", "age": 25.0, "tags": ["b"], "addr": {"city": "york"}},
            doc! {"_id": 3, "name": "cy", "age": 40_i64, "tags": [], "addr": null},
            doc! {"_id": 4, "name": "di", "age": "31", "nick": null},
            doc! {"_id": 5, "name": "ed"},
        ]
    }

    #[test]
    fn empty_filter_matches_everything() {
        assert_eq!(matching(doc! {}, &people()), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn equality_across_number_types() {
        assert_eq!(matching(doc! {"age": 31}, &people()), [1]);
        assert_eq!(matching(doc! {"age": 25}, &people()), [2]);
        assert_eq!(matching(doc! {"age": 40.0}, &people()), [3]);
        assert_eq!(matching(doc! {"age": {"$eq": 31_i64}}, &people()), [1]);
        assert_eq!(matching(doc! {"age": "31"}, &people()), [4]);
    }

    #[test]
    fn nan_is_only_in_ranges_bound_by_nan() {
        let nan = f64::NAN;
        let docs = [
            doc! {"_id": 1, "x": nan},
            doc! {"_id": 2, "x": 1},
            doc! {"_id": 3, "x": f64::NEG_INFINITY},
            doc! {"_id": 4, "x": [nan, 1]},
            doc! {"_id": 5},
        ];
        let ids = |f: Document| matching(f, &docs);
        for v in [Bson::Int32(5), Bson::Double(f64::INFINITY)] {
            assert_eq!(ids(doc! {"x": {"$lt": v.clone()}}), [2, 3, 4]);
            assert_eq!(ids(doc! {"x": {"$lte": v}}), [2, 3, 4]);
        }
        assert_eq!(ids(doc! {"x": {"$gt": f64::NEG_INFINITY}}), [2, 4]);
        assert_eq!(ids(doc! {"x": {"$gte": nan}}), [1, 4]);
        assert_eq!(ids(doc! {"x": {"$lte": nan}}), [1, 4]);
        assert!(ids(doc! {"x": {"$gt": nan}}).is_empty());
        assert!(ids(doc! {"x": {"$lt": nan}}).is_empty());
        assert_eq!(ids(doc! {"x": nan}), [1, 4]);
        // Conditions may hold for different elements; $not negates.
        assert_eq!(ids(doc! {"x": {"$gte": nan, "$lt": 5}}), [4]);
        assert_eq!(ids(doc! {"x": {"$not": {"$lt": 5}}}), [1, 5]);
    }

    #[test]
    fn arrays_taken_by_position_match_whole_only() {
        let docs = [
            doc! {"_id": 1, "a": [[1, 2], 3]},
            doc! {"_id": 2, "a": [1, 2]},
            doc! {"_id": 3, "a": {"0": [1, 2]}},
            doc! {"_id": 4, "a": [[null]]},
            doc! {"_id": 5, "a": [[{"b": 1}]]},
        ];
        let ids = |f: Document| matching(f, &docs);
        assert_eq!(ids(doc! {"a.0": 1}), [2, 3]);
        assert_eq!(ids(doc! {"a.0": {"$gt": 0}}), [2, 3]);
        assert_eq!(ids(doc! {"a.0": [1, 2]}), [1, 3]);
        assert_eq!(ids(doc! {"a.0": {"$in": [[1, 2], 2]}}), [1, 3]);
        assert_eq!(ids(doc! {"a.0": {"$ne": 1}}), [1, 4, 5]);
        assert!(ids(doc! {"a.0": null}).is_empty());
        assert_eq!(ids(doc! {"a.0": {"$exists": true}}), [1, 2, 3, 4, 5]);
        // On the way to the end, it is stepped through.
        assert_eq!(ids(doc! {"a.0.b": 1}), [5]);
        assert_eq!(ids(doc! {"a.0.1": 2}), [1, 3]);
    }

    #[test]
    fn ranges_stay_within_a_type_class() {
        assert_eq!(matching(doc! {"age": {"$gt": 30}}, &people()), [1, 3]);
        assert_eq!(
            matching(doc! {"age": {"$gte": 25, "$lt": 40}}, &people()),
            [1, 2]
        );
        assert_eq!(matching(doc! {"age": {"$lte": 31.5}}, &people()), [1, 2]);
        assert_eq!(matching(doc! {"age": {"$gt": "30"}}, &people()), [4]);
        assert_eq!(matching(doc! {"name": {"$lt": "c"}}, &people()), [1, 2]);
    }

    #[test]
    fn null_matches_missing() {
        assert_eq!(matching(doc! {"nick": null}, &people()), [1, 2, 3, 4, 5]);
        assert_eq!(matching(doc! {"age": null}, &people()), [5]);
        assert_eq!(matching(doc! {"addr": null}, &people()), [3, 4, 5]);
        assert_eq!(
            matching(doc! {"age": {"$ne": null}}, &people()),
            [1, 2, 3, 4]
        );
        assert_eq!(matching(doc! {"age": {"$gte": null}}, &people()), [5]);
        assert_eq!(
            matching(doc! {"age": {"$gt": null}}, &people()),
            Vec::<i32>::new()
        );
        assert_eq!(matching(doc! {"nick": {"$exists": true}}, &people()), [4]);
        assert_eq!(matching(doc! {"age": {"$exists": false}}, &people()), [5]);
        assert_eq!(
            matching(doc! {"age": {"$exists": 1}}, &people()),
            [1, 2, 3, 4]
        );
    }

    #[test]
    fn arrays_match_by_element_or_as_a_whole() {
        assert_eq!(matching(doc! {"tags": "b"}, &people()), [1, 2]);
        assert_eq!(matching(doc! {"tags": ["a", "b"]}, &people()), [1]);
        assert_eq!(
            matching(doc! {"tags": ["b", "a"]}, &people()),
            Vec::<i32>::new()
        );
        assert_eq!(matching(doc! {"tags": []}, &people()), [3]);
        assert_eq!(
            matching(doc! {"tags": {"$ne": "a"}}, &people()),
            [2, 3, 4, 5]
        );
        assert_eq!(matching(doc! {"tags": {"$in": ["a", "z"]}}, &people()), [1]);
        assert_eq!(matching(doc! {"tags": {"$gt": "a"}}, &people()), [1, 2]);
        let scores = [doc! {"_id": 1, "s": [1, 10]}, doc! {"_id": 2, "s": [5]}];
        // Different elements may satisfy different bounds.
        assert_eq!(matching(doc! {"s": {"$gt": 6, "$lt": 4}}, &scores), [1]);
    }

    #[test]
    fn dotted_paths() {
        assert_eq!(matching(doc! {"addr.city": "york"}, &people()), [2]);
        assert_eq!(matching(doc! {"addr.zip": {"$gte": 1}}, &people()), [1]);
        assert_eq!(matching(doc! {"addr.zip": null}, &people()), [2, 3, 4, 5]);
    }

    #[test]
    fn paths_through_arrays() {
        let docs = [
            doc! {"_id": 1, "a": [{"b": 1}, {"b": 2}]},
            doc! {"_id": 2, "a": [{"c": 1}]},
            doc! {"_id": 3, "a": [1, 2]},
            doc! {"_id": 4, "a": []},
            doc! {"_id": 5, "a": [{"b": [1, 3]}, {"b": 5}]},
            doc! {"_id": 6, "a": 5},
            doc! {"_id": 7, "a": [{"b": 1, "c": 2}, {"b": 2, "c": 1}]},
        ];
        let none = Vec::<i32>::new();
        assert_eq!(matching(doc! {"a.b": 1}, &docs), [1, 5, 7]);
        assert_eq!(matching(doc! {"a.b": 3}, &docs), [5]);
        assert_eq!(matching(doc! {"a.b": [1, 3]}, &docs), [5]);
        // Missing is null; finding nothing matches no positive condition.
        assert_eq!(matching(doc! {"a.b": null}, &docs), [2, 6]);
        assert_eq!(
            matching(doc! {"a.b": {"$exists": false}}, &docs),
            [2, 3, 4, 6]
        );
        assert_eq!(matching(doc! {"a.b": {"$exists": true}}, &docs), [1, 5, 7]);
        assert_eq!(matching(doc! {"a.b": {"$lte": null}}, &docs), [2, 6]);
        // Negations are of the whole.
        assert_eq!(matching(doc! {"a.b": {"$ne": 1}}, &docs), [2, 3, 4, 6]);
        assert_eq!(
            matching(doc! {"a.b": {"$nin": [2, 5]}}, &docs),
            [2, 3, 4, 6]
        );
        assert_eq!(
            matching(doc! {"a.b": {"$not": {"$gt": 1}}}, &docs),
            [2, 3, 4, 6]
        );
        // Conditions and paths aren't tied to one value or element.
        assert_eq!(
            matching(doc! {"a.b": {"$gt": 1, "$lt": 3}}, &docs),
            [1, 5, 7]
        );
        assert_eq!(matching(doc! {"a.b": 1, "a.c": 1}, &docs), [7]);
        // A numeric step is a position, and a field of the elements.
        assert_eq!(matching(doc! {"a.0.b": 1}, &docs), [1, 5, 7]);
        assert_eq!(matching(doc! {"a.0": 1}, &docs), [3]);
        assert_eq!(matching(doc! {"a.0.b": null}, &docs), [1, 2, 5, 6, 7]);
        assert_eq!(matching(doc! {"a.00": {"$exists": true}}, &docs), none);
    }

    #[test]
    fn embedded_document_equality_is_ordered_and_numeric() {
        assert_eq!(matching(doc! {"addr": {"city": "york"}}, &people()), [2]);
        assert_eq!(
            matching(doc! {"addr": {"city": "leeds", "zip": 1.0}}, &people()),
            [1]
        );
        assert_eq!(
            matching(doc! {"addr": {"zip": 1, "city": "leeds"}}, &people()),
            Vec::<i32>::new()
        );
    }

    #[test]
    fn in_nin_and_not() {
        assert_eq!(
            matching(doc! {"age": {"$in": [25, "31", 99]}}, &people()),
            [2, 4]
        );
        assert_eq!(matching(doc! {"age": {"$in": [null]}}, &people()), [5]);
        assert_eq!(
            matching(doc! {"age": {"$nin": [25, 31]}}, &people()),
            [3, 4, 5]
        );
        assert_eq!(
            matching(doc! {"age": {"$in": []}}, &people()),
            Vec::<i32>::new()
        );
        assert_eq!(
            matching(doc! {"age": {"$not": {"$gt": 30}}}, &people()),
            [2, 4, 5]
        );
        assert_eq!(
            matching(doc! {"age": {"$not": {"$gt": 20, "$lt": 35}}}, &people()),
            [3, 4, 5]
        );
    }

    #[test]
    fn logical_operators() {
        assert_eq!(
            matching(
                doc! {"$or": [{"name": "ann"}, {"age": {"$lt": 30}}]},
                &people()
            ),
            [1, 2]
        );
        assert_eq!(
            matching(
                doc! {"$and": [{"age": {"$gt": 20}}, {"tags": "b"}]},
                &people()
            ),
            [1, 2]
        );
        assert_eq!(
            matching(doc! {"$nor": [{"name": "ann"}, {"name": "bob"}]}, &people()),
            [3, 4, 5]
        );
        assert_eq!(
            matching(
                doc! {"name": {"$ne": "ed"}, "$or": [{"age": 31}, {"nick": {"$exists": true}}]},
                &people()
            ),
            [1, 4]
        );
    }

    #[test]
    fn other_types() {
        let oid = ObjectId::from_bytes([7; 12]);
        let docs = [
            doc! {"_id": 1, "o": oid, "t": true, "d": bson::DateTime::from_millis(10)},
            doc! {"_id": 2, "o": ObjectId::from_bytes([1; 12]), "t": false, "d": bson::DateTime::from_millis(20)},
        ];
        assert_eq!(matching(doc! {"o": oid}, &docs), [1]);
        assert_eq!(matching(doc! {"o": {"$lt": oid}}, &docs), [2]);
        assert_eq!(matching(doc! {"t": {"$gt": false}}, &docs), [1]);
        assert_eq!(
            matching(doc! {"d": {"$gte": bson::DateTime::from_millis(15)}}, &docs),
            [2]
        );
        // A date isn't a number.
        assert_eq!(matching(doc! {"d": {"$gte": 15}}, &docs), Vec::<i32>::new());
    }

    #[test]
    fn number_comparisons_are_exact() {
        use Ordering::*;
        let big = (1_i64 << 53) + 1; // not representable as a double
        assert_eq!(compare_int_float(big, (1_i64 << 53) as f64), Greater);
        assert_eq!(compare_int_float(3, 3.0), Equal);
        assert_eq!(compare_int_float(3, 3.5), Less);
        assert_eq!(compare_int_float(-3, -3.5), Greater);
        assert_eq!(
            compare_int_float(i64::MAX, 9_223_372_036_854_775_808.0),
            Less
        );
        assert_eq!(
            compare_int_float(i64::MIN, -9_223_372_036_854_775_808.0),
            Equal
        );
        assert_eq!(compare_int_float(0, f64::NAN), Greater);
        assert_eq!(compare_floats(f64::NAN, f64::NAN), Equal);
        assert_eq!(compare_floats(-0.0, 0.0), Equal);
        assert_eq!(compare_floats(f64::NAN, f64::NEG_INFINITY), Less);
    }

    #[test]
    fn id_equality() {
        assert_eq!(parse(doc! {"_id": 5}).id_equality(), Some(&Bson::Int32(5)));
        assert_eq!(
            parse(doc! {"a": 1, "_id": {"$eq": "x"}}).id_equality(),
            Some(&Bson::String("x".into()))
        );
        assert_eq!(
            parse(doc! {"$and": [{"_id": 5}]}).id_equality(),
            Some(&Bson::Int32(5))
        );
        assert_eq!(parse(doc! {"_id": {"$gt": 5}}).id_equality(), None);
        assert_eq!(parse(doc! {"$or": [{"_id": 5}]}).id_equality(), None);
        assert_eq!(parse(doc! {"a._id": 5}).id_equality(), None);
    }

    #[test]
    fn rejects_unsupported_filters() {
        // {"r": /a/}: a regular expression element is type 0x0B, then the
        // pattern and options as C strings.
        let raw = [11, 0, 0, 0, 0x0B, b'r', 0, b'a', 0, 0, 0];
        let re = Document::from_reader(&raw[..])
            .unwrap()
            .get("r")
            .unwrap()
            .clone();
        assert!(matches!(re, Bson::RegularExpression(_)));
        for bad in [
            doc! {"$where": "1"},
            doc! {"$expr": {}},
            doc! {"$and": []},
            doc! {"$or": {"a": 1}},
            doc! {"$and": [1]},
            doc! {"a": {"$regex": "x"}},
            doc! {"a": {"$elemMatch": {}}},
            doc! {"a": {"$gt": 1, "b": 2}},
            doc! {"a": {"$in": 1}},
            doc! {"a": {"$in": [re.clone()]}},
            doc! {"a": re},
            doc! {"a": {"$gt": {"b": 1}}},
            doc! {"a": {"$lt": [1]}},
            doc! {"a": {"$exists": "yes"}},
            doc! {"a": {"$not": 1}},
            doc! {"a": {"$not": {}}},
            doc! {"a..b": 1},
            doc! {"a.$b": 1},
            doc! {"": 1},
        ] {
            assert!(Filter::parse(&bad).is_err(), "accepted {bad}");
        }
    }

    // ---- filter comparisons agree with the index key encoding ----
    //
    // Index bounds will be points for `$eq` and `$in`, and intervals within
    // the operand's type class for range operators. They select exactly the
    // values this module matches only if encodings are equal exactly when
    // `values_equal` says the values are, order as `compare_scalars` orders
    // them, and each type class `compare_scalars` orders is one unbroken run
    // of encodings.

    use crate::test_values::{encoded, indexable, Rng};

    #[test]
    fn equal_values_have_equal_index_keys() {
        let mut r = Rng(0xE0A1_5EED);
        let values: Vec<Bson> = (0..500).map(|_| indexable(&mut r, 0)).collect();
        for a in &values {
            for b in &values {
                assert_eq!(
                    values_equal(a, b),
                    encoded(a) == encoded(b),
                    "{a:?} vs {b:?}"
                );
            }
        }
    }

    #[test]
    fn range_comparisons_follow_index_key_order_within_a_type_class() {
        let mut r = Rng(0x2A4E_5EED);
        let mut values: Vec<Bson> = (0..500).map(|_| indexable(&mut r, 0)).collect();
        for a in &values {
            for b in &values {
                if let Some(ord) = compare_scalars(a, b) {
                    assert_eq!(encoded(a).cmp(&encoded(b)), ord, "{a:?} vs {b:?}");
                }
            }
        }

        // One value of each class `compare_scalars` orders.
        let classes = [
            Bson::Null,
            Bson::Int32(0),
            Bson::String(String::new()),
            Bson::ObjectId(ObjectId::from_bytes([0; 12])),
            Bson::Boolean(false),
            Bson::DateTime(bson::DateTime::from_millis(0)),
            Bson::Timestamp(bson::Timestamp {
                time: 0,
                increment: 0,
            }),
        ];
        let class_of = |v: &Bson| classes.iter().position(|c| compare_scalars(v, c).is_some());
        values.sort_by_key(encoded);
        let mut finished = vec![];
        let mut current = None;
        for v in &values {
            let class = class_of(v);
            if class != current {
                if let Some(c) = current {
                    finished.push(c);
                }
                if let Some(c) = class {
                    assert!(
                        !finished.contains(&c),
                        "{:?} values don't form one run of encodings",
                        classes[c]
                    );
                }
                current = class;
            }
        }
        // Every class turned up, so each was checked.
        finished.extend(current);
        assert_eq!(finished.len(), classes.len());
    }
}
