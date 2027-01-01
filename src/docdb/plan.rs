//! Query planning: which access path a read uses (query planning RFC,
//! `rfcs/0000-document-query-planning.md`, "docdb: the planner").
//!
//! The planner turns a [`Filter`] and an optional [`SortSpec`] into bounds
//! on each `Ready` index, and picks one access path:
//!
//! * an `_id` equality on a scalar is a point read of that record;
//! * otherwise the best index with a bounded field, or that provides the
//!   sort, by fixed rules (no statistics): the longest equality prefix, then
//!   having a range field, then providing the sort, then being unique with
//!   every field pinned, then being read forward, then fewer fields, then
//!   the lower index id. An
//!   index that only provides the sort is scanned whole, which beats reading
//!   every record into an in-memory sort, and stops at any limit;
//! * or, for an `$or` in the top-level conjunction, a union of one index (or
//!   `_id` point read) per branch, if even its weakest branch ranks strictly
//!   above that best index by equality prefix, then range field, then
//!   providing the sort (which a union never does);
//! * otherwise a scan of every record.
//!
//! Whatever the path, the whole filter is evaluated against every document
//! it yields, so bounds only ever need to be a superset of the matches.
//!
//! # Unions
//!
//! Each branch of the `$or` is planned with its own conditions and those of
//! the conjunction outside the `$or`, so the branches' bounds together cover
//! every match. A union is scanned branch by branch; a document a branch
//! yields is skipped if an earlier branch would have yielded it (it has a
//! key within that branch's bounds, or is the record it read), so each
//! comes back once with no set of seen ids. A `hint` never gives a union.
//!
//! # Bounds
//!
//! Only the conditions of the top-level conjunction are used. Per path:
//!
//! * `$eq v`: the point `v`. A non-empty array `A` also matches documents
//!   holding `A` (keyed by its elements, so the point `A[0]`) or holding `A`
//!   as an element (the point `A`). An array with no element to key it by is
//!   keyed as `null`, so an empty array adds that point, and so does any
//!   array if the path ends in a position (an array taken by position matches
//!   whole only);
//! * `$gt`, `$gte`, `$lt`, `$lte`: from the operand to the end (or start) of
//!   its type class, which is all a range matches. NaN is in no range but its
//!   own: `$gte` and `$lte` NaN are that point, `$gt` and `$lt` NaN nothing;
//! * `$in`: the union of its values' `$eq` bounds; `$exists: false`: the
//!   point `null`, as a missing field is keyed;
//! * `$ne`, `$nin`, `$not`, `$exists: true`, `$or` and `$nor`: no bounds.
//!
//! Several conditions on a path intersect, except on a multikey field (one
//! whose path met an array, at its end or on the way, in some document):
//! there `{s: {$gt: 5, $lt: 10}}` matches `{s: [1, 20]}`, which has no key in
//! (5, 10), so only one condition is used (the first one that is a set of
//! points, else the first).
//!
//! These bounds rely on index keys being read as filters read paths (the
//! array paths RFC): a document has a key for each value its path finds
//! through arrays, and the `null` key if the path is missing anywhere or
//! finds nothing. Several fields through one array are keyed by the cross
//! product of their values, so each field's bounds hold on their own.
//!
//! # Sorts
//!
//! An index provides a sort if, after some leading fields each bound to one
//! value, its fields in order are the sort's paths with the sort's
//! directions, and every multikey field among them is unbounded (a
//! multikey document is met at its first key within the bounds, which with
//! narrower bounds may not be the element it sorts by). A sort whose
//! directions are all the reverse of those fields' is provided by reading
//! the index backward: a multikey document is then met at its last key in
//! the index's order, the element the reversed sort orders it by (the
//! largest for a descending sort of an ascending field). Documents that tie
//! on the sort come in the reverse of their order in the index, ids
//! descending.
//!
//! # `hint`
//!
//! A hint forces the access path. A string names an index, a document gives
//! its key (directions included), `{$natural: <any>}` is a scan of the
//! records, and `_id_` (or `{_id: 1}`) is the records too: they are kept in
//! `_id` order. The forms and errors are DocumentDB's (see the RFC).

use bson::{Bson, Document};
use document::index::encoding::{encode_value, FORMAT};
use document::path::canonical_index;
use document::{
    Direction, Endpoint, FieldBounds, IndexBounds, IndexDefinition, Interval, ScanDirection,
    TypeClass,
};

use crate::error::{CommandError, ErrorCode};
use crate::filter::{is_nan, CmpOp, Condition, FieldPath, Filter};
use crate::namespace::id_lookup_is_exact;
use crate::sort::SortSpec;

/// The `_id` index's name.
pub const ID_INDEX: &str = "_id_";

/// A parsed `hint`.
#[derive(Debug, Clone, PartialEq)]
pub enum Hint {
    /// An index's name.
    Name(String),
    /// An index's key document.
    Key(Document),
    /// `{$natural: <any>}`: the records, no index.
    Natural,
}

impl Hint {
    /// Parses a `hint` value: a string or a document. Any other type is
    /// `TypeMismatch`, as on DocumentDB.
    pub fn parse(value: &Bson) -> Result<Hint, CommandError> {
        match value {
            Bson::String(name) => Ok(Hint::Name(name.clone())),
            Bson::Document(d) if d.len() == 1 && d.contains_key("$natural") => Ok(Hint::Natural),
            Bson::Document(d) => Ok(Hint::Key(d.clone())),
            other => Err(CommandError::new(
                ErrorCode::TypeMismatch,
                format!(
                    "The BSON field 'hint' has an incorrect type '{}'; it should be of type 'string'.",
                    type_name(other)
                ),
            )),
        }
    }
}

/// The type names DocumentDB's hint errors use (observed for all but the
/// deprecated types).
fn type_name(v: &Bson) -> &'static str {
    match v {
        Bson::Double(_) => "double",
        Bson::String(_) => "string",
        Bson::Document(_) => "object",
        Bson::Array(_) => "array",
        Bson::Binary(_) => "binData",
        Bson::Undefined => "undefined",
        Bson::ObjectId(_) => "objectId",
        Bson::Boolean(_) => "bool",
        Bson::DateTime(_) => "date",
        Bson::Null => "null",
        Bson::RegularExpression(_) => "regex",
        Bson::DbPointer(_) => "dbPointer",
        Bson::JavaScriptCode(_) => "javascript",
        Bson::Symbol(_) => "symbol",
        Bson::JavaScriptCodeWithScope(_) => "javascriptWithScope",
        Bson::Int32(_) => "int",
        Bson::Timestamp(_) => "timestamp",
        Bson::Int64(_) => "long",
        Bson::Decimal128(_) => "decimal",
        Bson::MinKey => "minKey",
        Bson::MaxKey => "maxKey",
    }
}

/// A hint that names no index. DocumentDB's error.
pub fn hint_not_found() -> CommandError {
    CommandError::new(
        ErrorCode::BadValue,
        "index specified by index hint is not found: hint provided does not correspond to an existing index",
    )
}

/// How a read finds its documents.
#[derive(Debug, Clone, PartialEq)]
pub enum Access {
    /// Read the one record with this `_id`.
    IdLookup(Bson),
    /// Every record.
    CollScan,
    /// Every record, because `_id_` was hinted: the same work as
    /// [`Access::CollScan`], reported as the `_id` index.
    IdIndexScan,
    /// An index, within bounds.
    Index(IndexPlan),
    /// The union of an `$or`'s branches, scanned in order. A document a
    /// branch finds is skipped if an earlier branch would have found it.
    Union(Vec<Branch>),
}

/// One branch of an [`Access::Union`].
#[derive(Debug, Clone, PartialEq)]
pub enum Branch {
    /// Read the one record with this `_id`.
    IdLookup(Bson),
    /// An index, within bounds.
    Index(IndexPlan),
}

/// An index and the part of it to scan.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexPlan {
    /// The definition as planned with (it is kept by cursors, to re-plan if
    /// the index is dropped).
    pub def: IndexDefinition,
    pub bounds: IndexBounds,
    /// Which way the index is read: backward when that provides the sort.
    pub direction: ScanDirection,
}

/// A chosen access path.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    pub access: Access,
    /// Whether the access path returns documents in the sort's order.
    pub sort_provided: bool,
}

/// Plans a read. `indexes` are the collection's `Ready` indexes. Fails only
/// for a hint that names no index ([`hint_not_found`]).
pub fn plan(
    filter: &Filter,
    sort: Option<&SortSpec>,
    indexes: &[IndexDefinition],
    hint: Option<&Hint>,
) -> Result<Plan, CommandError> {
    let id = filter.id_equality().filter(|id| id_lookup_is_exact(id));
    let records = |hinted: bool| Plan {
        access: match id {
            Some(id) => Access::IdLookup(id.clone()),
            None if hinted => Access::IdIndexScan,
            None => Access::CollScan,
        },
        sort_provided: false,
    };
    let conditions = conditions(filter);
    match hint {
        Some(Hint::Natural) => {
            return Ok(Plan {
                access: Access::CollScan,
                sort_provided: false,
            })
        }
        Some(Hint::Name(name)) if name == ID_INDEX => return Ok(records(true)),
        Some(Hint::Key(key)) if is_id_key(key) => return Ok(records(true)),
        Some(hint) => {
            let def = indexes
                .iter()
                .find(|d| match hint {
                    Hint::Name(name) => &d.name == name,
                    Hint::Key(key) => key_matches(key, d),
                    Hint::Natural => false,
                })
                .ok_or_else(hint_not_found)?;
            let c = candidate(def, &conditions, sort);
            return Ok(Plan {
                sort_provided: c.provides_sort,
                access: Access::Index(c.plan),
            });
        }
        None => {}
    }
    if id.is_some() {
        return Ok(records(false));
    }
    let best = best_candidate(indexes, &conditions, sort);
    // A union never provides the sort, so that counts against it.
    let single = best
        .as_ref()
        .map(|c| (c.eq_prefix, c.has_range, c.provides_sort));
    if let Some((weakest, branches)) = best_union(filter, &conditions, indexes) {
        if single.is_none_or(|single| (weakest.0, weakest.1, false) > single) {
            return Ok(Plan {
                access: Access::Union(branches),
                sort_provided: false,
            });
        }
    }
    Ok(match best {
        Some(c) => Plan {
            sort_provided: c.provides_sort,
            access: Access::Index(c.plan),
        },
        None => records(false),
    })
}

/// The best index for `conditions` that bounds at least one field or
/// provides `sort`.
fn best_candidate(
    indexes: &[IndexDefinition],
    conditions: &[(&FieldPath, &Condition)],
    sort: Option<&SortSpec>,
) -> Option<Candidate> {
    indexes
        .iter()
        .filter(|d| d.options.missing_as_null && d.format == FORMAT)
        .map(|d| candidate(d, conditions, sort))
        .filter(|c| c.eq_prefix > 0 || c.has_range || c.provides_sort)
        .max_by(|a, b| a.rank().cmp(&b.rank()))
}

/// The best union of an `$or` in the filter's top-level conjunction, with
/// the rank of its weakest branch: (equality prefix, range field), an `_id`
/// point read ranking above any index. `None` if no `$or` has an index or a
/// point read for every branch.
fn best_union(
    filter: &Filter,
    outer: &[(&FieldPath, &Condition)],
    indexes: &[IndexDefinition],
) -> Option<((usize, bool), Vec<Branch>)> {
    ors(filter)
        .into_iter()
        .filter_map(|branches| {
            let mut weakest = (usize::MAX, true);
            let planned = branches
                .iter()
                .map(|branch| {
                    if let Some(id) = branch.id_equality().filter(|id| id_lookup_is_exact(id)) {
                        return Some(Branch::IdLookup(id.clone()));
                    }
                    // The branch's own conditions and those outside the `$or`.
                    let mut conditions = outer.to_vec();
                    conditions.extend(self::conditions(branch));
                    let c = best_candidate(indexes, &conditions, None)?;
                    weakest = weakest.min((c.eq_prefix, c.has_range));
                    Some(Branch::Index(c.plan))
                })
                .collect::<Option<Vec<_>>>()?;
            Some((weakest, planned))
        })
        .max_by(|a, b| a.0.cmp(&b.0))
}

/// The `$or`s of the filter's top-level conjunction, nested `$and`s
/// included: each one's branches.
fn ors(filter: &Filter) -> Vec<&[Filter]> {
    let mut out = vec![];
    let mut stack = vec![filter];
    while let Some(f) = stack.pop() {
        match f {
            Filter::And(subs) => stack.extend(subs.iter().rev()),
            Filter::Or(branches) => out.push(branches.as_slice()),
            Filter::Field { .. } | Filter::Nor(_) => {}
        }
    }
    out
}

/// One index, as it would serve a read.
struct Candidate {
    plan: IndexPlan,
    /// Leading fields bound to points.
    eq_prefix: usize,
    /// The field after them is bounded by ranges.
    has_range: bool,
    provides_sort: bool,
}

impl Candidate {
    /// Orders candidates: greater is better.
    fn rank(&self) -> impl Ord {
        let def = &self.plan.def;
        let pinned = def.options.unique
            && self.eq_prefix == def.fields.len()
            && self
                .plan
                .bounds
                .fields
                .iter()
                .all(|f| f.intervals().len() == 1);
        (
            self.eq_prefix,
            self.has_range,
            self.provides_sort,
            pinned,
            // Of two that provide the sort, the one read forward: it keeps
            // documents that tie in id order.
            self.plan.direction == ScanDirection::Forward,
            std::cmp::Reverse(def.fields.len()),
            std::cmp::Reverse(def.id),
        )
    }
}

/// The bounds `conditions` give `def`'s fields, and how well they serve.
fn candidate(
    def: &IndexDefinition,
    conditions: &[(&FieldPath, &Condition)],
    sort: Option<&SortSpec>,
) -> Candidate {
    let by_field: Vec<Option<FieldBounds>> = if def.options.missing_as_null {
        def.fields
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let path: Vec<&str> = field
                    .path
                    .segments()
                    .iter()
                    .map(|document::path::Segment::Field(name)| name.as_str())
                    .collect();
                let on_path = conditions
                    .iter()
                    .filter(|(p, _)| {
                        p.segments()
                            .iter()
                            .map(String::as_str)
                            .eq(path.iter().copied())
                    })
                    .filter_map(|(p, c)| condition_bounds(p, c));
                field_bounds(on_path, def.multikey.get(i).copied().unwrap_or(true))
            })
            .collect()
    } else {
        // Missing isn't keyed as null, which the bounds here assume.
        vec![None; def.fields.len()]
    };

    let mut fields = vec![];
    let mut eq_prefix = 0;
    while let Some(Some(bounds)) = by_field.get(eq_prefix) {
        if !is_points(bounds) {
            break;
        }
        fields.push(bounds.clone());
        eq_prefix += 1;
    }
    let mut has_range = false;
    if let Some(Some(bounds)) = by_field.get(eq_prefix) {
        fields.push(bounds.clone());
        has_range = true;
    }
    fields.resize(def.fields.len(), FieldBounds::all());
    let bounds = IndexBounds { fields };
    let provided = sort.and_then(|sort| provides(def, &bounds, eq_prefix, sort));
    Candidate {
        plan: IndexPlan {
            def: def.clone(),
            bounds,
            direction: provided.unwrap_or_default(),
        },
        eq_prefix,
        has_range,
        provides_sort: provided.is_some(),
    }
}

/// Which way scanning `def` within `bounds` returns documents in `sort`'s
/// order, if either does. `eq_prefix` leading fields are bound to points.
fn provides(
    def: &IndexDefinition,
    bounds: &IndexBounds,
    eq_prefix: usize,
    sort: &SortSpec,
) -> Option<ScanDirection> {
    let keys = sort.keys();
    // Leading fields each bound to one value can come before the sort's.
    let single = bounds.fields[..eq_prefix]
        .iter()
        .take_while(|f| f.intervals().len() == 1)
        .count();
    // Read backward, the index's order is reversed in every field.
    let in_order = |direction: ScanDirection| {
        (0..=single).any(|start| {
            let Some(fields) = def.fields.get(start..start + keys.len()) else {
                return false;
            };
            fields
                .iter()
                .zip(keys)
                .enumerate()
                .all(|(i, (field, (path, ascending)))| {
                    let same_path = field
                        .path
                        .segments()
                        .iter()
                        .map(|document::path::Segment::Field(name)| name.as_str())
                        .eq(path.segments().iter().map(String::as_str));
                    let wanted = match (*ascending, direction) {
                        (true, ScanDirection::Forward) | (false, ScanDirection::Backward) => {
                            Direction::Asc
                        }
                        (false, ScanDirection::Forward) | (true, ScanDirection::Backward) => {
                            Direction::Desc
                        }
                    };
                    let multikey = def.multikey.get(start + i).copied().unwrap_or(true);
                    same_path
                        && field.direction == wanted
                        && (!multikey || bounds.fields[start + i].is_all())
                })
        })
    };
    [ScanDirection::Forward, ScanDirection::Backward]
        .into_iter()
        .find(|d| in_order(*d))
}

/// Combines the bounds of a path's conditions. `None` if none bounds it.
fn field_bounds(on_path: impl Iterator<Item = FieldBounds>, multikey: bool) -> Option<FieldBounds> {
    let all: Vec<FieldBounds> = on_path.collect();
    if multikey {
        // Conditions may hold for different elements: use one of them.
        return all
            .iter()
            .find(|b| is_points(b))
            .or_else(|| all.first())
            .cloned();
    }
    let mut it = all.into_iter();
    let first = it.next()?;
    it.try_fold(first, |acc, b| acc.intersect(&b).ok())
}

fn is_points(bounds: &FieldBounds) -> bool {
    bounds.is_points().unwrap_or(false)
}

/// The conditions of the filter's top-level conjunction, nested `$and`s
/// included.
fn conditions(filter: &Filter) -> Vec<(&FieldPath, &Condition)> {
    let mut out = vec![];
    let mut stack = vec![filter];
    while let Some(f) = stack.pop() {
        match f {
            Filter::And(subs) => stack.extend(subs.iter().rev()),
            Filter::Field { path, condition } => out.push((path, condition)),
            Filter::Or(_) | Filter::Nor(_) => {}
        }
    }
    out
}

/// The values one condition can match, as index bounds, if it narrows them
/// at all and every value can be encoded.
fn condition_bounds(path: &FieldPath, condition: &Condition) -> Option<FieldBounds> {
    let last = path.segments().last();
    let positional = last.is_some_and(|name| canonical_index(name).is_some());
    let intervals = match condition {
        Condition::Cmp(CmpOp::Eq, v) => eq_intervals(v, positional),
        Condition::Cmp(CmpOp::Gt | CmpOp::Lt, v) if is_nan(v) => vec![],
        Condition::Cmp(CmpOp::Gte | CmpOp::Lte, v) if is_nan(v) => {
            vec![Interval::point(v.clone())]
        }
        Condition::Cmp(op @ (CmpOp::Gt | CmpOp::Gte | CmpOp::Lt | CmpOp::Lte), v) => {
            let class = TypeClass::of(v)?;
            let value = Endpoint::Value {
                value: v.clone(),
                inclusive: matches!(op, CmpOp::Gte | CmpOp::Lte),
            };
            vec![match op {
                CmpOp::Gt | CmpOp::Gte => Interval {
                    start: value,
                    end: Endpoint::EndOf(class),
                },
                _ => Interval {
                    start: Endpoint::StartOf(class),
                    end: value,
                },
            }]
        }
        Condition::In(values) => values
            .iter()
            .flat_map(|v| eq_intervals(v, positional))
            .collect(),
        Condition::Exists(false) => vec![Interval::point(Bson::Null)],
        Condition::Cmp(CmpOp::Ne, _)
        | Condition::Nin(_)
        | Condition::Exists(true)
        | Condition::Not(_) => return None,
    };
    let encodable = |e: &Endpoint| match e {
        Endpoint::Value { value, .. } => encode_value(value, &mut vec![]).is_ok(),
        _ => true,
    };
    intervals
        .iter()
        .all(|i| encodable(&i.start) && encodable(&i.end))
        .then(|| FieldBounds::new(intervals))
}

/// The keys of documents `$eq v` can match. `positional`: on a path whose
/// last step can take an array by position.
fn eq_intervals(v: &Bson, positional: bool) -> Vec<Interval> {
    let mut intervals = vec![];
    if let Bson::Array(items) = v {
        // A field holding A is keyed by each element, so by A[0]; an empty
        // one, and an array taken by position, as null.
        intervals.extend(items.first().cloned().map(Interval::point));
        if items.is_empty() || positional {
            intervals.push(Interval::point(Bson::Null));
        }
    }
    // A field holding A as an element is keyed by A.
    intervals.push(Interval::point(v.clone()));
    intervals
}

/// Whether a hint's key document is `{_id: 1}`.
fn is_id_key(key: &Document) -> bool {
    key.len() == 1 && key.get("_id").and_then(direction) == Some(Direction::Asc)
}

/// Whether a hint's key document is exactly `def`'s key.
fn key_matches(key: &Document, def: &IndexDefinition) -> bool {
    key.len() == def.fields.len()
        && key.iter().zip(&def.fields).all(|((path, dir), field)| {
            field.path.to_string() == *path && direction(dir) == Some(field.direction)
        })
}

fn direction(v: &Bson) -> Option<Direction> {
    match v {
        Bson::Int32(1) | Bson::Int64(1) => Some(Direction::Asc),
        Bson::Int32(-1) | Bson::Int64(-1) => Some(Direction::Desc),
        Bson::Double(d) if *d == 1.0 => Some(Direction::Asc),
        Bson::Double(d) if *d == -1.0 => Some(Direction::Desc),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use document::{IndexField, IndexOptions, IndexState};

    fn index(
        id: u32,
        name: &str,
        key: Document,
        unique: bool,
        multikey: &[&str],
    ) -> IndexDefinition {
        let fields: Vec<IndexField> = key
            .iter()
            .map(|(p, d)| {
                IndexField::new(
                    document::DocumentPath::fields(p.split('.')),
                    direction(d).unwrap(),
                )
            })
            .collect();
        IndexDefinition {
            id,
            name: name.into(),
            kind: "ordered".into(),
            multikey: key.keys().map(|k| multikey.contains(&k.as_str())).collect(),
            fields,
            options: IndexOptions {
                unique,
                missing_as_null: true,
            },
            state: IndexState::Ready,
            format: FORMAT,
        }
    }

    fn indexes() -> Vec<IndexDefinition> {
        vec![
            index(1, "a_1", doc! {"a": 1}, false, &[]),
            index(2, "a_1_b_1", doc! {"a": 1, "b": 1}, false, &[]),
            index(3, "b_1", doc! {"b": 1}, false, &[]),
            index(4, "tags_1", doc! {"tags": 1}, false, &["tags"]),
            index(5, "u_1", doc! {"u": 1}, true, &[]),
            index(6, "c_-1_d_1", doc! {"c": -1, "d": 1}, false, &[]),
        ]
    }

    fn planned(filter: Document, sort: Option<Document>, hint: Option<Bson>) -> Plan {
        let filter = Filter::parse(&filter).unwrap();
        let sort = sort.and_then(|s| SortSpec::parse(&s).unwrap());
        let hint = hint.map(|h| Hint::parse(&h).unwrap());
        plan(&filter, sort.as_ref(), &indexes(), hint.as_ref()).unwrap()
    }

    /// The chosen index's name (`COLLSCAN`, `IDLOOKUP` or `_id_` otherwise)
    /// and whether it provides the sort.
    fn chosen(filter: Document, sort: Option<Document>) -> (String, bool) {
        describe(planned(filter, sort, None))
    }

    fn describe(p: Plan) -> (String, bool) {
        let name = match p.access {
            Access::Index(i) => i.def.name,
            Access::CollScan => "COLLSCAN".into(),
            Access::IdLookup(_) => "IDLOOKUP".into(),
            Access::IdIndexScan => ID_INDEX.into(),
            Access::Union(branches) => {
                let names: Vec<String> = branches
                    .into_iter()
                    .map(|b| match b {
                        Branch::IdLookup(_) => "IDLOOKUP".into(),
                        Branch::Index(i) => i.def.name,
                    })
                    .collect();
                format!("OR({})", names.join(","))
            }
        };
        (name, p.sort_provided)
    }

    fn bounds(filter: Document) -> Vec<String> {
        match planned(filter, None, None).access {
            Access::Index(i) => i
                .bounds
                .fields
                .iter()
                .map(|f| {
                    f.intervals()
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect(),
            other => panic!("not an index: {other:?}"),
        }
    }

    #[test]
    fn chooses_by_equality_prefix_then_range_then_sort() {
        assert_eq!(chosen(doc! {}, None), ("COLLSCAN".into(), false));
        assert_eq!(chosen(doc! {"z": 1}, None), ("COLLSCAN".into(), false));
        assert_eq!(
            chosen(doc! {"_id": 3, "a": 1}, None),
            ("IDLOOKUP".into(), false)
        );
        assert_eq!(
            chosen(doc! {"a": 1}, None),
            ("a_1".into(), false),
            "fewer fields"
        );
        assert_eq!(
            chosen(doc! {"a": 1, "b": 2}, None),
            ("a_1_b_1".into(), false)
        );
        assert_eq!(
            chosen(doc! {"a": 1, "b": {"$gt": 2}}, None),
            ("a_1_b_1".into(), false)
        );
        assert_eq!(
            chosen(doc! {"a": {"$gt": 1}, "b": 2}, None),
            ("b_1".into(), false),
            "an equality beats a range"
        );
        assert_eq!(
            chosen(doc! {"a": 1}, Some(doc! {"b": 1})),
            ("a_1_b_1".into(), true),
            "providing the sort beats fewer fields"
        );
        assert_eq!(
            chosen(doc! {"a": 1}, Some(doc! {"b": -1})),
            ("a_1_b_1".into(), true),
            "read backward"
        );
        assert_eq!(
            chosen(doc! {"u": 1, "a": 2}, None),
            ("u_1".into(), false),
            "pinned unique"
        );
        assert_eq!(
            chosen(doc! {"a": {"$ne": 1}}, None),
            ("COLLSCAN".into(), false)
        );
        assert_eq!(
            chosen(doc! {"$or": [{"a": 1}, {"z": 1}]}, None),
            ("COLLSCAN".into(), false)
        );
        assert_eq!(
            chosen(doc! {"$and": [{"$and": [{"a": 1}]}, {"b": 2}]}, None),
            ("a_1_b_1".into(), false),
            "nested $and"
        );
    }

    #[test]
    fn sorts_an_index_provides() {
        assert_eq!(
            chosen(doc! {"a": {"$gt": 1}}, Some(doc! {"a": 1})),
            ("a_1".into(), true)
        );
        assert!(chosen(doc! {"a": 1, "b": {"$gt": 1}}, Some(doc! {"b": 1})).1);
        assert!(chosen(doc! {"a": 1, "b": {"$gt": 1}}, Some(doc! {"a": 1, "b": 1})).1);
        // Two values for a: b isn't in order across them.
        assert_eq!(
            chosen(doc! {"a": {"$in": [1, 2]}}, Some(doc! {"b": 1})),
            ("a_1".into(), false)
        );
        assert!(chosen(doc! {"a": {"$in": [1, 2]}}, Some(doc! {"a": 1, "b": 1})).1);
        assert_eq!(
            chosen(doc! {"c": 1}, Some(doc! {"c": -1, "d": 1})),
            ("c_-1_d_1".into(), true)
        );
        assert_eq!(
            chosen(doc! {"c": 1}, Some(doc! {"c": 1})),
            ("c_-1_d_1".into(), true),
            "read backward"
        );
        // Multikey: only with the field unbounded.
        assert!(!chosen(doc! {"tags": {"$gt": 1}}, Some(doc! {"tags": 1})).1);
    }

    /// The direction the chosen index is read in, if one is.
    fn read(filter: Document, sort: Document, hint: Option<Bson>) -> Option<ScanDirection> {
        match planned(filter, Some(sort), hint).access {
            Access::Index(i) => Some(i.direction),
            _ => None,
        }
    }

    #[test]
    fn reversed_sorts_read_the_index_backward() {
        use ScanDirection::{Backward, Forward};
        assert_eq!(read(doc! {"a": 1}, doc! {"b": 1}, None), Some(Forward));
        assert_eq!(read(doc! {"a": 1}, doc! {"b": -1}, None), Some(Backward));
        assert_eq!(
            read(doc! {"a": {"$gt": 1}}, doc! {"a": -1, "b": -1}, None),
            Some(Backward)
        );
        // Every direction reversed, or none.
        assert_eq!(read(doc! {}, doc! {"c": 1, "d": -1}, None), Some(Backward));
        assert_eq!(read(doc! {}, doc! {"c": -1, "d": 1}, None), Some(Forward));
        assert!(!chosen(doc! {}, Some(doc! {"c": 1, "d": 1})).1);
        // A multikey field only unbounded, as forward.
        assert_eq!(read(doc! {}, doc! {"tags": -1}, None), Some(Backward));
        assert!(!chosen(doc! {"tags": {"$gt": 1}}, Some(doc! {"tags": -1})).1);
        // A hinted index is read backward if that provides the sort.
        assert_eq!(
            read(
                doc! {"b": 2},
                doc! {"a": -1},
                Some(Bson::String("a_1_b_1".into()))
            ),
            Some(Backward)
        );
        assert_eq!(
            read(doc! {}, doc! {"b": 1}, Some(Bson::String("a_1_b_1".into()))),
            Some(Forward),
            "not provided: read forward and sorted"
        );
        // Of two indexes that provide the sort, the one read forward.
        let both = [
            index(1, "a_1", doc! {"a": 1}, false, &[]),
            index(2, "a_-1", doc! {"a": -1}, false, &[]),
        ];
        for (sort, name) in [(doc! {"a": 1}, "a_1"), (doc! {"a": -1}, "a_-1")] {
            let sort = SortSpec::parse(&sort).unwrap().unwrap();
            let filter = Filter::parse(&doc! {}).unwrap();
            match plan(&filter, Some(&sort), &both, None).unwrap().access {
                Access::Index(i) => {
                    assert_eq!((i.def.name.as_str(), i.direction), (name, Forward))
                }
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn an_index_that_only_provides_the_sort() {
        assert_eq!(chosen(doc! {}, Some(doc! {"a": 1})), ("a_1".into(), true));
        assert_eq!(
            chosen(doc! {}, Some(doc! {"a": 1, "b": 1})),
            ("a_1_b_1".into(), true)
        );
        assert_eq!(
            chosen(doc! {"z": 1}, Some(doc! {"b": 1})),
            ("b_1".into(), true),
            "the filter is evaluated on what the scan yields"
        );
        assert_eq!(
            chosen(doc! {"a": {"$ne": 1}}, Some(doc! {"a": 1})),
            ("a_1".into(), true),
            "a condition with no bounds"
        );
        assert_eq!(
            chosen(doc! {}, Some(doc! {"c": -1})),
            ("c_-1_d_1".into(), true)
        );
        assert_eq!(
            chosen(doc! {}, Some(doc! {"tags": 1})),
            ("tags_1".into(), true),
            "a multikey field, unbounded"
        );
        assert_eq!(
            chosen(doc! {}, Some(doc! {"a": -1})),
            ("a_1".into(), true),
            "read backward"
        );
        assert_eq!(
            chosen(doc! {}, Some(doc! {"d": 1})),
            ("COLLSCAN".into(), false),
            "not the index's first field"
        );
        assert_eq!(
            chosen(doc! {"b": 1}, Some(doc! {"a": 1})),
            ("b_1".into(), false),
            "a bounded field beats providing the sort"
        );
        assert_eq!(
            chosen(doc! {"$or": [{"a": 1}, {"b": 2}]}, Some(doc! {"u": 1})).0,
            "OR(a_1,b_1)",
            "a union beats providing the sort"
        );
    }

    #[test]
    fn bounds_per_operator() {
        assert_eq!(bounds(doc! {"a": 5}), ["[5, 5]"]);
        assert_eq!(bounds(doc! {"a": {"$gte": 5}}), ["[5, end of numbers]"]);
        assert_eq!(
            bounds(doc! {"a": {"$lt": "m"}}),
            ["[start of strings, \"m\")"]
        );
        assert_eq!(bounds(doc! {"a": {"$gt": 5, "$lte": 9}}), ["(5, 9]"]);
        assert_eq!(bounds(doc! {"a": {"$gt": 5, "$lt": 1}}), [""], "nothing");
        assert_eq!(
            bounds(doc! {"a": {"$in": [1, null]}}),
            ["[1, 1] [null, null]"]
        );
        assert_eq!(bounds(doc! {"a": {"$exists": false}}), ["[null, null]"]);
        assert_eq!(bounds(doc! {"a": []}), ["[null, null] [[], []]"]);
        assert_eq!(bounds(doc! {"a": [3, 4]}), ["[3, 3] [[3, 4], [3, 4]]"]);
        // NaN is in no range but its own.
        let nan = f64::NAN;
        assert_eq!(bounds(doc! {"a": {"$gte": nan}}), ["[NaN, NaN]"]);
        assert_eq!(bounds(doc! {"a": {"$lte": nan}}), ["[NaN, NaN]"]);
        assert_eq!(bounds(doc! {"a": {"$lt": nan}}), [""], "nothing");
        assert_eq!(
            bounds(doc! {"a": 1, "b": {"$gt": 2}}),
            ["[1, 1]", "(2, end of numbers]"]
        );
        // a's range ends the bounded fields: b is left unbounded.
        assert_eq!(bounds(doc! {"a": {"$gt": 1}, "u": 3})[0], "[3, 3]");
        // Multikey: one condition, not the intersection.
        assert_eq!(
            bounds(doc! {"tags": {"$gt": 5, "$lt": 10}}),
            ["(5, end of numbers]"]
        );
        assert_eq!(bounds(doc! {"tags": {"$gt": 5, "$eq": 7}}), ["[7, 7]"]);
    }

    #[test]
    fn arrays_taken_by_position_are_bounded_as_null() {
        let indexes = [index(1, "a", doc! {"a.0": 1}, false, &["a.0"])];
        let bounds = |filter: Document| {
            let filter = Filter::parse(&filter).unwrap();
            match plan(&filter, None, &indexes, None).unwrap().access {
                Access::Index(i) => i.bounds.fields[0]
                    .intervals()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" "),
                other => panic!("not an index: {other:?}"),
            }
        };
        assert_eq!(bounds(doc! {"a.0": 3}), "[3, 3]");
        assert_eq!(bounds(doc! {"a.0": [3]}), "[3, 3] [null, null] [[3], [3]]");
        assert_eq!(bounds(doc! {"a.0": []}), "[null, null] [[], []]");
    }

    #[test]
    fn hints_force_the_access_path() {
        let hinted = |filter: Document, hint: Bson| describe(planned(filter, None, Some(hint)));
        assert_eq!(
            hinted(doc! {"a": 1}, Bson::from("b_1")),
            ("b_1".into(), false)
        );
        assert_eq!(
            hinted(doc! {"a": 1}, bson::bson!({"b": 1})),
            ("b_1".into(), false)
        );
        assert_eq!(
            hinted(doc! {"a": 1}, bson::bson!({"b": 1.0})),
            ("b_1".into(), false)
        );
        assert_eq!(
            hinted(doc! {"a": 1}, bson::bson!({"$natural": -1})),
            ("COLLSCAN".into(), false)
        );
        assert_eq!(
            hinted(doc! {"_id": 1}, bson::bson!({"$natural": 1})),
            ("COLLSCAN".into(), false)
        );
        assert_eq!(
            hinted(doc! {"a": 1}, Bson::from("_id_")),
            ("_id_".into(), false)
        );
        assert_eq!(
            hinted(doc! {"_id": 1}, bson::bson!({"_id": 1})),
            ("IDLOOKUP".into(), false)
        );
        assert_eq!(
            hinted(doc! {"_id": 1}, Bson::from("a_1")),
            ("a_1".into(), false)
        );

        let filter = Filter::all();
        for missing in [
            Bson::from("nope"),
            Bson::from(""),
            bson::bson!({}),
            bson::bson!({"a": -1}),
            bson::bson!({"a": "hashed"}),
            bson::bson!({"$natural": 1, "a": 1}),
            bson::bson!({"_id": -1}),
        ] {
            let hint = Hint::parse(&missing).unwrap();
            let e = plan(&filter, None, &indexes(), Some(&hint)).unwrap_err();
            assert_eq!(e, hint_not_found(), "{missing}");
        }
        for (wrong, name) in [
            (Bson::Int32(5), "int"),
            (Bson::Boolean(true), "bool"),
            (bson::bson!(["a_1"]), "array"),
            (Bson::Null, "null"),
            (Bson::Int64(5), "long"),
        ] {
            let e = Hint::parse(&wrong).unwrap_err();
            assert_eq!(e.code, ErrorCode::TypeMismatch);
            assert_eq!(
                e.message,
                format!("The BSON field 'hint' has an incorrect type '{name}'; it should be of type 'string'.")
            );
        }
    }

    #[test]
    fn unions_an_or_when_every_branch_beats_one_index() {
        // Nothing outside the `$or`: a union if every branch has an index.
        assert_eq!(
            chosen(doc! {"$or": [{"a": 1}, {"b": 2}]}, None),
            ("OR(a_1,b_1)".into(), false)
        );
        assert_eq!(
            chosen(doc! {"$or": [{"_id": 1}, {"a": 2}]}, None),
            ("OR(IDLOOKUP,a_1)".into(), false)
        );
        // Each branch also has the conditions outside the `$or`.
        assert_eq!(
            chosen(doc! {"a": 1, "$or": [{"b": 1}, {"b": 2}]}, None),
            ("OR(a_1_b_1,a_1_b_1)".into(), false)
        );
        assert_eq!(
            chosen(doc! {"a": {"$gt": 1}, "$or": [{"b": 1}, {"c": 2}]}, None),
            ("OR(b_1,c_-1_d_1)".into(), false)
        );
        // A tie goes to the single index.
        assert_eq!(
            chosen(doc! {"a": 1, "$or": [{"b": 1}, {"z": 2}]}, None),
            ("a_1".into(), false)
        );
        // As does a single index that provides the sort.
        assert_eq!(
            chosen(
                doc! {"a": {"$gt": 1}, "$or": [{"a": {"$lt": 9}}, {"a": 20}]},
                Some(doc! {"a": 1})
            ),
            ("a_1".into(), true)
        );
        // A union never provides the sort.
        assert_eq!(
            chosen(doc! {"$or": [{"a": 1}, {"b": 2}]}, Some(doc! {"a": 1})),
            ("OR(a_1,b_1)".into(), false)
        );
        // Of two `$or`s, the one whose weakest branch is stronger.
        assert_eq!(
            chosen(
                doc! {"$and": [
                    {"$or": [{"a": {"$gt": 1}}, {"b": 2}]},
                    {"$or": [{"a": 1}, {"b": 2}]},
                ]},
                None
            ),
            ("OR(a_1,b_1)".into(), false)
        );
        let union = planned(
            doc! {"$and": [{"$or": [{"a": {"$gt": 1}}, {"b": 2}]}, {"$or": [{"a": 1}, {"b": 2}]}]},
            None,
            None,
        );
        let Access::Union(branches) = union.access else {
            panic!("not a union");
        };
        let Branch::Index(first) = &branches[0] else {
            panic!("not an index");
        };
        assert!(first.bounds.fields[0].is_points().unwrap());
        // No union under a hint, an `$or` in a branch, or one branch with no
        // index.
        assert_eq!(
            describe(planned(
                doc! {"$or": [{"a": 1}, {"b": 2}]},
                None,
                Some(Bson::String("a_1".into()))
            )),
            ("a_1".into(), false)
        );
        assert_eq!(
            chosen(
                doc! {"$or": [{"a": 1}, {"$or": [{"b": 2}, {"c": 1}]}]},
                None
            ),
            ("COLLSCAN".into(), false)
        );
        assert_eq!(
            chosen(doc! {"$nor": [{"a": 1}, {"b": 2}]}, None),
            ("COLLSCAN".into(), false)
        );
    }
}
