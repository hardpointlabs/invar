//! Differential tests for the stream commands: Invar is compared with stock Valkey on generated
//! sequences of commands over two stream keys and a string key.
//!
//! Entry IDs are drawn from a small grid so that `XADD` often collides with or falls below the
//! stream's top entry, and ranges, trims, deletes and reads hit existing entries. Some steps run
//! inside `MULTI`/`EXEC`. After each case, the type, entries and `XINFO STREAM` of every key are
//! compared too.
//!
//! Only forms Invar supports, and that are deterministic, are generated:
//!
//! - no `*` IDs, since they depend on the clock, and no `<ms>-*`, which Invar doesn't support
//! - no `~` on `MAXLEN`/`MINID`, which Invar treats as exact, and no `LIMIT`
//! - no `(` exclusive range bounds
//! - no `BLOCK` on `XREAD`
//! - `XSETID` without `ENTRIESADDED`/`MAXDELETEDID`
//!
//! `XINFO STREAM` is compared on the fields both servers report: `length`, `last-generated-id`,
//! `max-deleted-entry-id`, `entries-added`, `recorded-first-entry-id` and `groups`.
//!
//! The servers are found and started as described in `common`. The number of cases is controlled
//! by `PROPTEST_CASES`.

mod common;

use common::{cases, check_case, Cmd, Value};
use proptest::prelude::*;
use proptest::sample::select;

const STREAMS: &[&str] = &["x1", "x2"];
const STRING: &str = "str";

fn key() -> impl Strategy<Value = &'static str> {
    prop_oneof![9 => select(STREAMS), 1 => Just(STRING)]
}

/// `<ms>-<seq>` on a small grid.
fn full_id() -> impl Strategy<Value = String> {
    (0u64..6, 0u64..4).prop_map(|(ms, seq)| format!("{ms}-{seq}"))
}

/// An ID argument for commands that take a single ID: mostly on the grid, sometimes a bare
/// `<ms>`, an ID at either end of the range or a malformed one.
fn id() -> impl Strategy<Value = String> {
    prop_oneof![
        12 => full_id(),
        2 => (0u64..6).prop_map(|ms| ms.to_string()),
        1 => select(vec!["0-0", "18446744073709551615-18446744073709551615", "18446744073709551615"])
            .prop_map(str::to_owned),
        1 => select(vec!["abc", "1-", "-1", "1-2-3", ""]).prop_map(str::to_owned),
    ]
}

/// A start or end of a range.
fn bound() -> impl Strategy<Value = String> {
    prop_oneof![
        2 => select(vec!["-", "+"]).prop_map(str::to_owned),
        5 => id(),
    ]
}

fn count() -> impl Strategy<Value = i64> {
    prop_oneof![8 => 0i64..5, 1 => select(vec![-1i64, i64::MAX])]
}

fn field_values() -> impl Strategy<Value = Vec<Vec<u8>>> {
    let field = select(vec!["f", "g", ""]);
    let value = select(vec!["v", "w", ""]);
    prop::collection::vec((field, value), 1..3).prop_map(|pairs| {
        pairs
            .into_iter()
            .flat_map(|(f, v)| [f.as_bytes().to_vec(), v.as_bytes().to_vec()])
            .collect()
    })
}

fn xadd() -> impl Strategy<Value = Cmd> {
    let trim = prop_oneof![
        3 => Just(vec![]),
        1 => (0i64..6).prop_map(|n| cmd!["MAXLEN", n.to_string()]),
        1 => id().prop_map(|id| cmd!["MINID", id]),
    ];
    (
        key(),
        prop::bool::weighted(0.15),
        trim,
        id(),
        field_values(),
    )
        .prop_map(|(k, nomkstream, trim, id, fv)| {
            let mut out = cmd!["XADD", k];
            if nomkstream {
                out.push(b"NOMKSTREAM".to_vec());
            }
            out.extend(trim);
            out.push(id.into_bytes());
            out.extend(fv);
            out
        })
}

fn xread() -> impl Strategy<Value = Cmd> {
    let read_id = prop_oneof![
        4 => id(),
        1 => Just("$".to_owned()),
    ];
    (
        prop::option::weighted(0.5, count()),
        prop::collection::vec((select(STREAMS), read_id), 1..3),
    )
        .prop_map(|(count, streams)| {
            let mut out = cmd!["XREAD"];
            if let Some(n) = count {
                out.extend(cmd!["COUNT", n.to_string()]);
            }
            out.push(b"STREAMS".to_vec());
            out.extend(streams.iter().map(|(k, _)| k.as_bytes().to_vec()));
            out.extend(streams.iter().map(|(_, id)| id.as_bytes().to_vec()));
            out
        })
}

fn range(name: &'static str) -> impl Strategy<Value = Cmd> {
    (
        key(),
        bound(),
        bound(),
        prop::option::weighted(0.4, count()),
    )
        .prop_map(move |(k, a, b, count)| {
            let mut out = cmd![name, k, a, b];
            if let Some(n) = count {
                out.extend(cmd!["COUNT", n.to_string()]);
            }
            out
        })
}

fn command() -> BoxedStrategy<Cmd> {
    prop_oneof![
        8 => xadd(),
        1 => key().prop_map(|k| cmd!["XLEN", k]),
        3 => range("XRANGE"),
        2 => range("XREVRANGE"),
        2 => xread(),
        2 => (key(), prop::collection::vec(id(), 1..4))
            .prop_map(|(k, ids)| [cmd!["XDEL", k], ids.into_iter().map(String::into_bytes).collect()].concat()),
        1 => (key(), 0i64..6).prop_map(|(k, n)| cmd!["XTRIM", k, "MAXLEN", n.to_string()]),
        1 => (key(), id()).prop_map(|(k, id)| cmd!["XTRIM", k, "MINID", id]),
        1 => (key(), id()).prop_map(|(k, id)| cmd!["XSETID", k, id]),
        1 => key().prop_map(|k| cmd!["XINFO", "STREAM", k]),
        1 => Just(cmd!["SET", STRING, "v"]),
        1 => key().prop_map(|k| cmd!["DEL", k]),
    ]
    .boxed()
}

/// Reads back every key a case can touch.
fn dump() -> Vec<Cmd> {
    STREAMS
        .iter()
        .chain([&STRING])
        .flat_map(|k| {
            [
                cmd!["TYPE", k],
                cmd!["XRANGE", k, "-", "+"],
                cmd!["XINFO", "STREAM", k],
            ]
        })
        .collect()
}

/// The `XINFO STREAM` fields both servers report, in a fixed order.
const XINFO_FIELDS: &[&str] = &[
    "length",
    "last-generated-id",
    "max-deleted-entry-id",
    "entries-added",
    "recorded-first-entry-id",
    "groups",
];

/// Reduces an `XINFO STREAM` reply to [`XINFO_FIELDS`]; other replies are left as they are.
fn normalize(cmd: &[Vec<u8>], reply: Value) -> Value {
    if !cmd[0].eq_ignore_ascii_case(b"XINFO") {
        return reply;
    }
    let Some(pairs) = reply.pairs() else {
        return reply;
    };
    let fields = XINFO_FIELDS
        .iter()
        .flat_map(|name| {
            let value = pairs
                .iter()
                .find(|(k, _)| *k == Value::Bulk(Some(name.as_bytes().to_vec())))
                .map(|(_, v)| v.clone())
                .unwrap_or(Value::Simple(b"(missing)".to_vec()));
            [Value::Simple(name.as_bytes().to_vec()), value]
        })
        .collect();
    Value::Array(Some(fields))
}

proptest! {
    #![proptest_config(common::config())]

    /// Every stream command gives the same reply as Valkey, and leaves the same keys.
    #[test]
    fn stream_commands_match_valkey(case in cases(command())) {
        check_case(&case, &dump(), normalize)?;
    }
}
