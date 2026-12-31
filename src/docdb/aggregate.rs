//! `aggregate` over one collection (aggregate/distinct RFC).
//!
//! Stages: `$match`, `$sort`, `$skip`, `$limit`, `$project`, `$group` (with
//! `$first` and `$sum`) and `$replaceRoot`, with expressions as in
//! [`crate::expr`]. Any other stage, accumulator, expression operator or
//! option that would change the result is rejected, never ignored.
//!
//! # Execution
//!
//! The whole pipeline is parsed before anything is read. Its leading stages
//! that a `find` can express, `$match* $sort? $skip? $limit?`, are the **find
//! prefix**: planned and read by `find`'s machinery, with its indexes and
//! `hint`. The rest is the **tail**.
//!
//! * A pipeline whose tail is empty, or only a `$project`, *is* a `find`, and
//!   runs as one, cursor and all.
//! * Otherwise the prefix is read to the end in one snapshot, each document
//!   pushed through the tail as it is read. `$group` and `$sort` hold what
//!   reaches them, then emit it into the stages after them once the read is
//!   done. A `$limit` reached before either stops the read. The tail's output
//!   is held in the cursor and paged out, like a `find`'s in-memory sort.
//!
//! Each `$group` (its groups), each `$sort` (its documents) and the tail's
//! output are capped at [`MAX_SORT_BYTES`] of BSON.
//!
//! # `$first`
//!
//! With no `$sort` anywhere before it, prefix included, a group's first
//! document is the one inserted first: the lowest insertion number (see
//! `document::insertion`), whatever order the documents arrive in. Records
//! from before insertion numbers (number 0) come first, in `_id` order. After
//! a `$sort`, or over the output of an earlier `$group`, it is the first to
//! arrive. Which document is first is not a promise either way: a client
//! that needs one must `$sort`.

use std::collections::{HashMap, VecDeque};

use bson::{Bson, Document};
use document::DocumentId;

use crate::command::{Command, Context};
use crate::crud::{
    bad_value, cursor_reply, encoded_len, integer, is_set, log_read, plan_read, read_matches,
    read_sorted, run_find, take_batch, type_mismatch, value_len, FindCommand, ReadStats,
    MAX_SORT_BYTES,
};
use crate::cursor::{CursorSource, CursorState};
use crate::error::{CommandError, ErrorCode};
use crate::expr::{group_key, Expr};
use crate::filter::Filter;
use crate::namespace::Namespace;
use crate::plan::Hint;
use crate::projection::Projection;
use crate::sort::{SortKey, SortSpec};
use crate::transaction::{CommandTx, Transaction};

/// Options that would change the result and aren't implemented.
const UNSUPPORTED_OPTIONS: &[&str] = &["collation", "let", "bypassDocumentValidation", "explain"];

pub async fn aggregate(ctx: &Context, cmd: Command<'_>) -> Result<Document, CommandError> {
    let agg = Aggregate::parse(cmd)?;
    let (prefix, tail) = split(agg.stages);

    // A pipeline that is a `find` runs as one. A batch size of 0 needs the
    // result held, to page it out from the start.
    let projection = match tail.as_slice() {
        [] => Some(None),
        [Stage::Project(p)] => Some(p.clone()),
        _ => None,
    };
    if let (Some(projection), false) = (projection, agg.batch_size == Some(0)) {
        return run_find(
            ctx,
            cmd.transaction,
            FindCommand {
                ns: agg.ns,
                filter: prefix.filter,
                skip: prefix.skip,
                limit: prefix.limit,
                single_batch: false,
                batch_size: agg.batch_size,
                sort: prefix.sort,
                projection,
                hint: agg.hint,
            },
        )
        .await;
    }

    let collection = ctx.collection(&agg.ns);
    let tx = CommandTx::begin(ctx, cmd.transaction, false).await?;
    let read = async {
        let mut pipeline = Pipeline::new(tail, prefix.sort.is_some());
        let Some(plan) = plan_read(
            &*tx,
            &collection,
            &prefix.filter,
            prefix.sort.as_ref(),
            agg.hint.as_ref(),
        )
        .await?
        else {
            return pipeline.finish();
        };
        let mut stats = ReadStats::default();
        match prefix.sort.as_ref().filter(|_| !plan.sort_provided) {
            Some(sort) => {
                let sorted = read_sorted(
                    &*tx,
                    &collection,
                    &plan.access,
                    &prefix.filter,
                    &[],
                    sort,
                    prefix.skip,
                    prefix.limit,
                    &mut stats,
                )
                .await?;
                for doc in sorted {
                    if !pipeline.push(0, Item { doc, origin: None })? {
                        break;
                    }
                }
            }
            None => {
                let mut skip = prefix.skip;
                let mut left = prefix.limit;
                read_matches(
                    &*tx,
                    &collection,
                    &plan.access,
                    &prefix.filter,
                    &[],
                    None,
                    &mut stats,
                    |stored, _| {
                        if skip > 0 {
                            skip -= 1;
                            return Ok(true);
                        }
                        left = left.map(|l| l - 1);
                        let item = Item {
                            doc: stored.doc,
                            origin: Some((stored.insertion, stored.id)),
                        };
                        Ok(pipeline.push(0, item)? && left != Some(0))
                    },
                )
                .await?;
            }
        }
        log_read(&agg.ns, &plan.access, &stats, "aggregate");
        pipeline.finish()
    };
    let read = read.await;
    tx.discard();

    let mut buffer: VecDeque<Document> = read?.into();
    let docs = take_batch(&mut buffer, agg.batch_size);
    let id = if buffer.is_empty() {
        0
    } else {
        ctx.cursors.open(CursorState {
            ns: agg.ns.clone(),
            source: CursorSource::Sorted(buffer),
            remaining: None,
            projection: None,
            transaction: cmd.transaction.map(Transaction::id),
        })
    };
    Ok(cursor_reply(id, &agg.ns, "firstBatch", docs))
}

/// A parsed `aggregate` command.
#[derive(Debug)]
struct Aggregate {
    ns: Namespace,
    stages: Vec<Stage>,
    /// `cursor.batchSize`: 0 is an empty first batch.
    batch_size: Option<u64>,
    hint: Option<Hint>,
}

impl Aggregate {
    fn parse(cmd: Command<'_>) -> Result<Self, CommandError> {
        let body = cmd.body;
        let collection = match body.get("aggregate") {
            Some(Bson::String(name)) => name,
            Some(Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_)) => {
                return Err(bad_value(
                    "aggregate on a database (aggregate: 1) is not supported",
                ))
            }
            _ => return Err(bad_value("'aggregate' must be a collection name")),
        };
        let ns = Namespace::new(cmd.db, collection)?;
        for option in UNSUPPORTED_OPTIONS {
            if is_set(body.get(*option)) {
                return Err(bad_value(format!(
                    "aggregate option '{option}' is not supported"
                )));
            }
        }
        let stages = match body.get("pipeline") {
            None => return Err(bad_value("'pipeline' is required")),
            Some(Bson::Array(stages)) => stages
                .iter()
                .map(parse_stage)
                .collect::<Result<Vec<_>, _>>()?,
            Some(_) => return Err(type_mismatch("'pipeline' must be an array")),
        };
        let batch_size = match body.get("cursor") {
            None => {
                return Err(bad_value(
                    "the 'cursor' option is required: aggregate replies with a cursor",
                ))
            }
            Some(Bson::Document(cursor)) => match integer(cursor, "batchSize")? {
                Some(n) if n < 0 => return Err(bad_value("'batchSize' must not be negative")),
                n => n.map(|n| n as u64),
            },
            Some(_) => return Err(type_mismatch("'cursor' must be a document")),
        };
        let hint = body.get("hint").map(Hint::parse).transpose()?;
        Ok(Self {
            ns,
            stages,
            batch_size,
            hint,
        })
    }
}

/// A parsed stage.
#[derive(Debug, Clone)]
enum Stage {
    Match(Filter),
    Sort(SortSpec),
    Skip(u64),
    Limit(u64),
    /// `None`: `$project: {}`, whole documents.
    Project(Option<Projection>),
    Group(GroupSpec),
    ReplaceRoot(Expr),
}

/// The part of a pipeline a `find` runs.
#[derive(Debug, Clone)]
struct Prefix {
    filter: Filter,
    sort: Option<SortSpec>,
    skip: u64,
    limit: Option<u64>,
}

/// Splits off the find prefix: the longest leading run of
/// `$match* $sort? $skip? $limit?`, its `$match`es joined with `$and`.
fn split(stages: Vec<Stage>) -> (Prefix, Vec<Stage>) {
    let mut stages = stages.into_iter().peekable();
    let mut filters = vec![];
    while let Some(Stage::Match(_)) = stages.peek() {
        let Some(Stage::Match(f)) = stages.next() else {
            unreachable!("peeked a $match")
        };
        filters.push(f);
    }
    let mut prefix = Prefix {
        filter: match filters.len() {
            0 => Filter::all(),
            1 => filters.pop().expect("one filter"),
            _ => Filter::And(filters),
        },
        sort: None,
        skip: 0,
        limit: None,
    };
    if let Some(Stage::Sort(_)) = stages.peek() {
        let Some(Stage::Sort(s)) = stages.next() else {
            unreachable!("peeked a $sort")
        };
        prefix.sort = Some(s);
    }
    if let Some(Stage::Skip(n)) = stages.peek() {
        prefix.skip = *n;
        stages.next();
    }
    if let Some(Stage::Limit(n)) = stages.peek() {
        prefix.limit = Some(*n);
        stages.next();
    }
    (prefix, stages.collect())
}

fn parse_stage(stage: &Bson) -> Result<Stage, CommandError> {
    let Bson::Document(stage) = stage else {
        return Err(type_mismatch("each pipeline stage must be a document"));
    };
    let mut fields = stage.iter();
    let (Some((name, value)), None) = (fields.next(), fields.next()) else {
        return Err(bad_value(
            "a pipeline stage must be a document with exactly one field",
        ));
    };
    let document = |what: &str| match value {
        Bson::Document(d) => Ok(d),
        _ => Err(bad_value(format!("{what} must be a document"))),
    };
    Ok(match name.as_str() {
        "$match" => Stage::Match(Filter::parse(document("$match")?)?),
        "$sort" => Stage::Sort(
            SortSpec::parse(document("$sort")?)?
                .ok_or_else(|| bad_value("$sort must have at least one field"))?,
        ),
        "$skip" => Stage::Skip(count(value, "$skip", 0)?),
        "$limit" => Stage::Limit(count(value, "$limit", 1)?),
        "$project" => Stage::Project(Projection::parse(document("$project")?)?),
        "$group" => Stage::Group(GroupSpec::parse(document("$group")?)?),
        "$replaceRoot" => {
            let spec = document("$replaceRoot")?;
            if let Some(other) = spec.keys().find(|k| *k != "newRoot") {
                return Err(bad_value(format!(
                    "$replaceRoot doesn't take '{other}': only 'newRoot'"
                )));
            }
            let new_root = spec
                .get("newRoot")
                .ok_or_else(|| bad_value("$replaceRoot needs 'newRoot'"))?;
            Stage::ReplaceRoot(Expr::parse(new_root)?)
        }
        other => {
            return Err(bad_value(format!(
                "aggregation stage '{other}' is not supported"
            )))
        }
    })
}

/// `$skip`'s or `$limit`'s operand: an integer, of any numeric type, no
/// smaller than `min`.
fn count(value: &Bson, stage: &str, min: i64) -> Result<u64, CommandError> {
    let n = integer(&bson::doc! { stage: value.clone() }, stage)
        .map_err(|_| bad_value(format!("{stage} must be an integer")))?
        .expect("present");
    if n < min {
        return Err(bad_value(match min {
            0 => format!("{stage} must not be negative"),
            _ => format!("{stage} must be positive"),
        }));
    }
    Ok(n as u64)
}

/// A parsed `$group`.
#[derive(Debug, Clone)]
struct GroupSpec {
    id: Expr,
    outputs: Vec<(String, Accumulator)>,
}

#[derive(Debug, Clone)]
enum Accumulator {
    First(Expr),
    Sum(Expr),
}

impl GroupSpec {
    fn parse(spec: &Document) -> Result<Self, CommandError> {
        let id = Expr::parse(
            spec.get("_id")
                .ok_or_else(|| bad_value("$group needs an '_id'"))?,
        )?;
        let mut outputs = vec![];
        for (name, value) in spec {
            if name == "_id" {
                continue;
            }
            if name.contains('.') {
                return Err(bad_value(format!(
                    "$group field '{name}' can't contain '.'"
                )));
            }
            if name.starts_with('$') {
                return Err(bad_value(format!(
                    "$group field '{name}' can't start with '$'"
                )));
            }
            let not_accumulator = || {
                bad_value(format!(
                    "$group field '{name}' must be an accumulator: {{<accumulator>: <expression>}}"
                ))
            };
            let Bson::Document(acc) = value else {
                return Err(not_accumulator());
            };
            let mut fields = acc.iter();
            let (Some((op, operand)), None) = (fields.next(), fields.next()) else {
                return Err(not_accumulator());
            };
            let accumulator = match op.as_str() {
                "$first" => Accumulator::First(Expr::parse(operand)?),
                "$sum" => Accumulator::Sum(Expr::parse(operand)?),
                op if op.starts_with('$') => {
                    return Err(bad_value(format!("accumulator '{op}' is not supported")))
                }
                _ => return Err(not_accumulator()),
            };
            outputs.push((name.clone(), accumulator));
        }
        Ok(Self { id, outputs })
    }
}

/// Where a document came from: its record's insertion number and id, while
/// it is one (or derives from one: through `$match`, `$project`, ...).
/// `None` for a document `$group` made, or one read in an order that a sort
/// decided (which `$first` follows instead).
type Origin = Option<(u64, DocumentId)>;

/// A document going through the tail.
#[derive(Debug)]
struct Item {
    doc: Document,
    origin: Origin,
}

/// The tail, with each stage's state.
struct Pipeline {
    stages: Vec<StageState>,
    out: Vec<Document>,
    out_bytes: usize,
}

enum StageState {
    Match(Filter),
    Project(Option<Projection>),
    ReplaceRoot(Expr),
    Skip(u64),
    /// How many more documents may pass.
    Limit(u64),
    Group(GroupState),
    Sort(SortState),
}

impl Pipeline {
    /// `sorted` if the documents arrive in an order a sort decided.
    fn new(tail: Vec<Stage>, mut sorted: bool) -> Self {
        let stages = tail
            .into_iter()
            .map(|stage| match stage {
                Stage::Match(f) => StageState::Match(f),
                Stage::Project(p) => StageState::Project(p),
                Stage::ReplaceRoot(e) => StageState::ReplaceRoot(e),
                Stage::Skip(n) => StageState::Skip(n),
                Stage::Limit(n) => StageState::Limit(n),
                Stage::Sort(spec) => {
                    sorted = true;
                    StageState::Sort(SortState {
                        spec,
                        items: vec![],
                        bytes: 0,
                    })
                }
                Stage::Group(spec) => StageState::Group(GroupState {
                    spec,
                    by_insertion: !sorted,
                    index: HashMap::new(),
                    groups: vec![],
                    bytes: 0,
                }),
            })
            .collect();
        Self {
            stages,
            out: vec![],
            out_bytes: 0,
        }
    }

    /// Pushes `item` through the stages from `from` on. Returns whether any
    /// more documents can reach the output: false once a `$limit` has passed
    /// its last.
    fn push(&mut self, from: usize, mut item: Item) -> Result<bool, CommandError> {
        let mut more = true;
        for stage in &mut self.stages[from..] {
            match stage {
                StageState::Match(filter) => {
                    if !filter.matches(&item.doc) {
                        return Ok(more);
                    }
                }
                StageState::Project(projection) => {
                    if let Some(p) = projection {
                        item.doc = p.apply(std::mem::take(&mut item.doc));
                    }
                }
                StageState::ReplaceRoot(new_root) => {
                    item.doc = match new_root.eval(&item.doc) {
                        Some(Bson::Document(d)) => d,
                        Some(other) => {
                            return Err(bad_value(format!(
                                "$replaceRoot's 'newRoot' must be a document, not {:?}",
                                other.element_type()
                            )))
                        }
                        None => {
                            return Err(bad_value(
                                "$replaceRoot's 'newRoot' must be a document, not missing",
                            ))
                        }
                    };
                }
                StageState::Skip(n) => {
                    if *n > 0 {
                        *n -= 1;
                        return Ok(more);
                    }
                }
                StageState::Limit(n) => {
                    if *n == 0 {
                        return Ok(false);
                    }
                    *n -= 1;
                    more &= *n > 0;
                }
                StageState::Group(group) => {
                    group.add(item)?;
                    return Ok(more);
                }
                StageState::Sort(sort) => {
                    sort.add(item)?;
                    return Ok(more);
                }
            }
        }
        self.out_bytes += encoded_len(&item.doc);
        check_memory(self.out_bytes, "aggregate")?;
        self.out.push(item.doc);
        Ok(more)
    }

    /// Ends the input: each `$group` and `$sort` in turn emits what it holds
    /// into the stages after it. Returns the tail's output.
    fn finish(mut self) -> Result<Vec<Document>, CommandError> {
        for i in 0..self.stages.len() {
            let held = match &mut self.stages[i] {
                StageState::Group(group) => group.drain(),
                StageState::Sort(sort) => sort.drain(),
                _ => continue,
            };
            for item in held {
                if !self.push(i + 1, item)? {
                    break;
                }
            }
        }
        Ok(self.out)
    }
}

fn check_memory(bytes: usize, what: &str) -> Result<(), CommandError> {
    if bytes > MAX_SORT_BYTES {
        return Err(CommandError::new(
            ErrorCode::QueryExceededMemoryLimitNoDiskUseAllowed,
            format!("{what} exceeded the memory limit of {MAX_SORT_BYTES} bytes"),
        ));
    }
    Ok(())
}

struct SortState {
    spec: SortSpec,
    items: Vec<(SortKey, Item)>,
    bytes: usize,
}

impl SortState {
    fn add(&mut self, item: Item) -> Result<(), CommandError> {
        self.bytes += encoded_len(&item.doc);
        check_memory(self.bytes, "$sort")?;
        self.items.push((self.spec.key(&item.doc)?, item));
        Ok(())
    }

    /// The documents in order; ties keep their input order.
    fn drain(&mut self) -> Vec<Item> {
        let mut items = std::mem::take(&mut self.items);
        items.sort_by(|a, b| self.spec.compare(&a.0, &b.0));
        items.into_iter().map(|(_, item)| item).collect()
    }
}

struct GroupState {
    spec: GroupSpec,
    /// Whether `$first` takes the first inserted document, rather than the
    /// first to arrive: no sort came before.
    by_insertion: bool,
    /// Each group's index in `groups`, by its key's identity.
    index: HashMap<Vec<u8>, usize>,
    /// In the order their first documents arrived.
    groups: Vec<Group>,
    bytes: usize,
}

struct Group {
    /// The `_id`: the key of the group's first document.
    key: Bson,
    /// The origin of the document `key` and the `$first`s came from.
    first: Origin,
    /// One per output, in the spec's order.
    values: Vec<Accumulated>,
}

enum Accumulated {
    First(Bson),
    Sum(Sum),
}

impl GroupState {
    fn add(&mut self, item: Item) -> Result<(), CommandError> {
        let key = self.spec.id.eval(&item.doc).unwrap_or(Bson::Null);
        let identity = group_key(&key)?;
        let firsts = |doc: &Document| -> Vec<Option<Bson>> {
            self.spec
                .outputs
                .iter()
                .map(|(_, acc)| match acc {
                    Accumulator::First(e) => Some(e.eval(doc).unwrap_or(Bson::Null)),
                    Accumulator::Sum(_) => None,
                })
                .collect()
        };
        let group = match self.index.get(&identity) {
            Some(&i) => {
                let group = &mut self.groups[i];
                let earlier = self.by_insertion
                    && matches!((&item.origin, &group.first), (Some(new), Some(old)) if new < old);
                if earlier {
                    let new = firsts(&item.doc);
                    for (value, new) in group.values.iter_mut().zip(new) {
                        if let (Accumulated::First(v), Some(new)) = (value, new) {
                            self.bytes = self.bytes + value_len(&new) - value_len(v);
                            *v = new;
                        }
                    }
                    self.bytes = self.bytes + value_len(&key) - value_len(&group.key);
                    group.key = key;
                    group.first = item.origin;
                }
                group
            }
            None => {
                self.bytes += identity.len() + value_len(&key);
                let values = firsts(&item.doc)
                    .into_iter()
                    .map(|first| match first {
                        Some(v) => {
                            self.bytes += value_len(&v);
                            Accumulated::First(v)
                        }
                        None => Accumulated::Sum(Sum::default()),
                    })
                    .collect();
                self.index.insert(identity, self.groups.len());
                self.groups.push(Group {
                    key,
                    first: item.origin,
                    values,
                });
                self.groups.last_mut().expect("just pushed")
            }
        };
        check_memory(self.bytes, "$group")?;
        for ((_, acc), value) in self.spec.outputs.iter().zip(&mut group.values) {
            if let (Accumulator::Sum(e), Accumulated::Sum(sum)) = (acc, value) {
                if let Some(v) = e.eval(&item.doc) {
                    sum.add(&v)?;
                }
            }
        }
        Ok(())
    }

    /// One document per group: `{_id: <key>, <name>: <value>, ...}`.
    fn drain(&mut self) -> Vec<Item> {
        self.index.clear();
        std::mem::take(&mut self.groups)
            .into_iter()
            .map(|group| {
                let mut doc = bson::doc! { "_id": group.key };
                for ((name, _), value) in self.spec.outputs.iter().zip(group.values) {
                    doc.insert(
                        name.clone(),
                        match value {
                            Accumulated::First(v) => v,
                            Accumulated::Sum(sum) => sum.value(),
                        },
                    );
                }
                Item { doc, origin: None }
            })
            .collect()
    }
}

/// A `$sum` in progress: int32 while every input is int32 and the sum fits,
/// int64 once an input is int64 or the int32 sum overflows, double once an
/// input is a double or the int64 sum overflows.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
struct Sum {
    int: i64,
    /// The integer sum is an int64.
    long: bool,
    /// The sum has become a double.
    double: Option<f64>,
}

impl Sum {
    fn add(&mut self, value: &Bson) -> Result<(), CommandError> {
        match value {
            Bson::Int32(i) => self.add_int(i64::from(*i), false),
            Bson::Int64(i) => self.add_int(*i, true),
            Bson::Double(f) => self.double = Some(self.as_f64() + f),
            Bson::Decimal128(_) => return Err(bad_value("decimal128 values are not supported")),
            // Not a number: skipped.
            _ => {}
        }
        Ok(())
    }

    fn add_int(&mut self, i: i64, long: bool) {
        if let Some(d) = self.double {
            self.double = Some(d + i as f64);
            return;
        }
        self.long |= long;
        match self.int.checked_add(i) {
            Some(sum) => {
                self.int = sum;
                self.long |= i32::try_from(sum).is_err();
            }
            None => self.double = Some(self.int as f64 + i as f64),
        }
    }

    fn as_f64(&self) -> f64 {
        self.double.unwrap_or(self.int as f64)
    }

    fn value(&self) -> Bson {
        match self.double {
            Some(d) => Bson::Double(d),
            None if self.long => Bson::Int64(self.int),
            None => Bson::Int32(self.int as i32),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bson::{doc, Bson};

    use super::*;
    use crate::command::{self, Connection};
    use crate::namespace::encode_id;

    fn sum(values: &[Bson]) -> Bson {
        let mut s = Sum::default();
        for v in values {
            s.add(v).unwrap();
        }
        s.value()
    }

    #[test]
    fn sum_types_and_overflow() {
        let i = Bson::Int32;
        let l = Bson::Int64;
        assert_eq!(sum(&[]), i(0));
        assert_eq!(sum(&["x".into(), Bson::Null, doc! {}.into()]), i(0));
        assert_eq!(sum(&[i(1), i(2), "x".into()]), i(3));
        // An int64 input makes the sum an int64 for good, even if it fits.
        assert_eq!(sum(&[i(1), l(2)]), l(3));
        assert_eq!(sum(&[l(2), i(-2)]), l(0));
        // int32 overflow: int64, which stays even once back in range.
        assert_eq!(sum(&[i(i32::MAX), i(1)]), l(i64::from(i32::MAX) + 1));
        assert_eq!(sum(&[i(i32::MAX), i(1), i(-1)]), l(i64::from(i32::MAX)));
        assert_eq!(sum(&[i(i32::MIN), i(-1)]), l(i64::from(i32::MIN) - 1));
        // A double makes it a double, before or after the integers.
        assert_eq!(sum(&[i(1), Bson::Double(0.5), i(1)]), Bson::Double(2.5));
        assert_eq!(sum(&vec![Bson::Double(1.5); 7]), Bson::Double(10.5));
        // int64 overflow: a double.
        assert_eq!(
            sum(&[l(i64::MAX), l(1)]),
            Bson::Double(i64::MAX as f64 + 1.0)
        );
        assert!(Sum::default()
            .add(&Bson::Decimal128(bson::Decimal128::from_bytes([0; 16])))
            .is_err());
    }

    fn stages(pipeline: Vec<Document>) -> Vec<Stage> {
        pipeline
            .into_iter()
            .map(|s| parse_stage(&s.into()).unwrap())
            .collect()
    }

    fn names(stages: &[Stage]) -> Vec<&'static str> {
        stages
            .iter()
            .map(|s| match s {
                Stage::Match(_) => "match",
                Stage::Sort(_) => "sort",
                Stage::Skip(_) => "skip",
                Stage::Limit(_) => "limit",
                Stage::Project(_) => "project",
                Stage::Group(_) => "group",
                Stage::ReplaceRoot(_) => "replaceRoot",
            })
            .collect()
    }

    #[test]
    fn splits_off_the_find_prefix() {
        let group = doc! {"$group": {"_id": 1}};
        let (p, tail) = split(stages(vec![
            doc! {"$match": {"a": 1}},
            doc! {"$match": {"b": 2}},
            doc! {"$sort": {"a": 1}},
            doc! {"$skip": 2},
            doc! {"$limit": 3},
            group.clone(),
        ]));
        assert_eq!(names(&tail), ["group"]);
        assert!(p.sort.is_some());
        assert_eq!((p.skip, p.limit), (2, Some(3)));
        assert!(p.filter.matches(&doc! {"a": 1, "b": 2}));
        assert!(!p.filter.matches(&doc! {"a": 1}));
        assert!(!p.filter.matches(&doc! {"b": 2}));

        // Out of order: the prefix stops at the first stage it can't take.
        let (p, tail) = split(stages(vec![
            doc! {"$limit": 3},
            doc! {"$skip": 2},
            doc! {"$match": {"a": 1}},
        ]));
        assert_eq!((p.skip, p.limit), (0, Some(3)));
        assert_eq!(names(&tail), ["skip", "match"]);
        let (p, tail) = split(stages(vec![
            doc! {"$sort": {"a": 1}},
            doc! {"$match": {"a": 1}},
        ]));
        assert!(p.sort.is_some());
        assert_eq!(names(&tail), ["match"]);
        let (p, tail) = split(stages(vec![group.clone(), doc! {"$match": {"a": 1}}]));
        assert!(p.filter.matches(&doc! {}));
        assert_eq!(names(&tail), ["group", "match"]);
        let (_, tail) = split(stages(vec![
            doc! {"$match": {"a": 1}},
            doc! {"$project": {"a": 1}},
        ]));
        assert_eq!(names(&tail), ["project"]);
        let (_, tail) = split(vec![]);
        assert!(tail.is_empty());
    }

    fn item(n: i32, insertion: u64, id: i32) -> Item {
        Item {
            doc: doc! {"_id": id, "k": "g", "n": n},
            origin: Some((insertion, encode_id(&Bson::Int32(id)).unwrap())),
        }
    }

    fn firsts(sorted: bool, items: Vec<Item>) -> Vec<Document> {
        let tail = stages(vec![
            doc! {"$group": {"_id": "$k", "first": {"$first": "$n"}, "id": {"$first": "$_id"}}},
        ]);
        let mut pipeline = Pipeline::new(tail, sorted);
        for i in items {
            assert!(pipeline.push(0, i).unwrap());
        }
        pipeline.finish().unwrap()
    }

    #[test]
    fn first_is_the_lowest_insertion_number() {
        let arrivals = || {
            vec![
                item(1, 5, 30),
                item(2, 2, 90),
                item(3, 7, 10),
                item(4, 3, 20),
            ]
        };
        assert_eq!(
            firsts(false, arrivals()),
            [doc! {"_id": "g", "first": 2, "id": 90}]
        );
        // After a sort: the first to arrive.
        assert_eq!(
            firsts(true, arrivals()),
            [doc! {"_id": "g", "first": 1, "id": 30}]
        );
        // Records numbered 0 come first, by `_id`.
        let mut with_zeros = arrivals();
        with_zeros.extend([item(5, 0, 8), item(6, 0, 4), item(7, 0, 6)]);
        assert_eq!(
            firsts(false, with_zeros),
            [doc! {"_id": "g", "first": 6, "id": 4}]
        );
        // A document with no origin doesn't displace one with an origin, or
        // the other way round: the first to arrive stays.
        let mut no_origin = item(8, 0, 1);
        no_origin.origin = None;
        let mut items = vec![no_origin];
        items.extend(arrivals());
        assert_eq!(
            firsts(false, items),
            [doc! {"_id": "g", "first": 8, "id": 1}]
        );
    }

    #[test]
    fn group_id_is_the_first_documents_key() {
        let tail = stages(vec![doc! {"$group": {"_id": "$k", "n": {"$sum": 1}}}]);
        let mut pipeline = Pipeline::new(tail, false);
        let docs = [
            (doc! {"k": 1.0}, 4),
            (doc! {"k": 1_i64}, 2),
            (doc! {"k": 1}, 9),
            (doc! {}, 3),
            (doc! {"k": null}, 1),
        ];
        for (i, (doc, insertion)) in docs.into_iter().enumerate() {
            let id = encode_id(&Bson::Int32(i as i32)).unwrap();
            pipeline
                .push(
                    0,
                    Item {
                        doc,
                        origin: Some((insertion, id)),
                    },
                )
                .unwrap();
        }
        assert_eq!(
            pipeline.finish().unwrap(),
            [doc! {"_id": 1_i64, "n": 3}, doc! {"_id": null, "n": 2},]
        );
    }

    async fn run(ctx: &Context, body: Document) -> Document {
        let mut conn = Connection::new(1);
        let cmd = Command {
            db: "d",
            body: &body,
            sequences: &[],
            transaction: None,
        };
        command::run(ctx, &mut conn, cmd).await
    }

    fn batch(reply: &Document) -> Vec<Document> {
        reply
            .get_document("cursor")
            .unwrap_or_else(|_| panic!("{reply}"))
            .get_array("firstBatch")
            .unwrap()
            .iter()
            .map(|d| d.as_document().unwrap().clone())
            .collect()
    }

    /// `$first` takes the first inserted, whatever order the index reads in.
    #[tokio::test]
    async fn first_follows_insertion_through_an_index() {
        let ctx = Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0);
        let reply = run(
            &ctx,
            doc! {"createIndexes": "c", "indexes": [{"key": {"g": 1, "i": -1}, "name": "gi"}]},
        )
        .await;
        assert_eq!(
            reply
                .get_f64("ok")
                .ok()
                .or(reply.get_i32("ok").ok().map(f64::from)),
            Some(1.0),
            "{reply}"
        );
        for (id, i) in [(9, 1), (3, 2), (7, 3)] {
            let reply = run(
                &ctx,
                doc! {"insert": "c", "documents": [{"_id": id, "g": "a", "i": i}]},
            )
            .await;
            assert_eq!(reply.get_i32("n").ok(), Some(1), "{reply}");
        }
        // An update keeps the record's number.
        run(
            &ctx,
            doc! {"update": "c", "updates": [{"q": {"_id": 9}, "u": {"$set": {"x": 1}}}]},
        )
        .await;
        let pipeline = |hint: Bson| {
            doc! {
                "aggregate": "c",
                "pipeline": [
                    {"$match": {"g": "a"}},
                    {"$group": {"_id": "$g", "first": {"$first": "$_id"}, "n": {"$sum": 1}}},
                ],
                "cursor": {},
                "hint": hint,
            }
        };
        for hint in [Bson::from("gi"), doc! {"$natural": 1}.into()] {
            let reply = run(&ctx, pipeline(hint)).await;
            assert_eq!(batch(&reply), [doc! {"_id": "a", "first": 9, "n": 3}]);
        }
    }

    #[tokio::test]
    async fn counts_pages_and_distinct() {
        let ctx = Context::new(Arc::new(kv::slate::SlateDb::in_memory().await.unwrap()), 0);
        let count = doc! {
            "aggregate": "c",
            "pipeline": [{"$group": {"_id": 1, "n": {"$sum": 1}}}],
            "cursor": {},
        };
        // No collection, no documents: no group.
        assert_eq!(
            batch(&run(&ctx, count.clone()).await),
            Vec::<Document>::new()
        );
        let docs: Vec<Document> = (0..10)
            .map(|i| doc! {"_id": i, "t": if i % 2 == 0 { Bson::from(vec![Bson::from(i % 3), Bson::from("x")]) } else { Bson::from(i % 3) }})
            .collect();
        run(&ctx, doc! {"insert": "c", "documents": docs}).await;
        assert_eq!(batch(&run(&ctx, count).await), [doc! {"_id": 1, "n": 10}]);

        // batchSize 0: an empty first batch, the rest through getMore.
        let reply = run(
            &ctx,
            doc! {"aggregate": "c", "pipeline": [{"$sort": {"_id": -1}}, {"$limit": 3}], "cursor": {"batchSize": 0}},
        )
        .await;
        assert!(batch(&reply).is_empty());
        let id = reply.get_document("cursor").unwrap().get_i64("id").unwrap();
        assert_ne!(id, 0);
        let more = run(&ctx, doc! {"getMore": id, "collection": "c"}).await;
        let ids: Vec<i32> = more
            .get_document("cursor")
            .unwrap()
            .get_array("nextBatch")
            .unwrap()
            .iter()
            .map(|d| d.as_document().unwrap().get_i32("_id").unwrap())
            .collect();
        assert_eq!(ids, [9, 8, 7]);

        // An early $limit stops the read.
        let reply = run(
            &ctx,
            doc! {"aggregate": "c", "pipeline": [{"$skip": 1}, {"$limit": 2}, {"$skip": 1}, {"$group": {"_id": null, "n": {"$sum": 1}}}], "cursor": {}},
        )
        .await;
        assert_eq!(batch(&reply), [doc! {"_id": null, "n": 1}]);

        let reply = run(&ctx, doc! {"distinct": "c", "key": "t"}).await;
        assert_eq!(
            reply.get_array("values").unwrap(),
            &vec![Bson::from(0), Bson::from(1), Bson::from(2), Bson::from("x")],
            "{reply}"
        );
        let reply = run(
            &ctx,
            doc! {"distinct": "c", "key": "t", "query": {"_id": {"$gt": 6}}},
        )
        .await;
        assert_eq!(
            reply.get_array("values").unwrap(),
            &vec![Bson::from(0), Bson::from(1), Bson::from(2), Bson::from("x")],
            "{reply}"
        );
        let reply = run(&ctx, doc! {"distinct": "nothing", "key": "t"}).await;
        assert_eq!(reply.get_array("values").unwrap(), &Vec::<Bson>::new());
    }
}
