//! Differential tests for the list commands: Invar is compared with stock Valkey on generated
//! sequences of commands over two list keys and a string key.
//!
//! Elements are drawn from a small alphabet so that `LREM`, `LPOS` and `LINSERT` find matches, and
//! are sometimes long, or pushed hundreds at a time, so that lists span several pages (RFC 0005).
//! Indexes are mostly near the ends of the list, with a few at the ends of the integer range. Some
//! steps run inside `MULTI`/`EXEC`. After each case, the type and contents of every key are
//! compared too.
//!
//! Only the forms Invar supports are generated: `LPOP`/`RPOP` without a count, `LPUSHX`/`RPUSHX`
//! with one element and `LPOS` without options.
//!
//! The servers are found and started as described in `common`. The number of cases is controlled
//! by `PROPTEST_CASES`.

mod common;

use common::{cases, check_case, Cmd, Value};
use proptest::prelude::*;
use proptest::sample::select;

const LISTS: &[&str] = &["l1", "l2"];
const STRING: &str = "str";

fn key() -> impl Strategy<Value = &'static str> {
    prop_oneof![9 => select(LISTS), 1 => Just(STRING)]
}

/// An element: a letter repeated, so that equal elements are common and long ones fill pages.
fn element() -> impl Strategy<Value = Vec<u8>> {
    let letter = select(vec![b'a', b'b', b'c']);
    let len = prop_oneof![
        12 => Just(1usize),
        1 => Just(0),
        2 => Just(300),
        1 => Just(1500),
    ];
    (letter, len).prop_map(|(letter, len)| vec![letter; len])
}

fn index() -> impl Strategy<Value = i64> {
    prop_oneof![
        12 => -12i64..=12,
        1 => select(vec![i64::MIN, i64::MIN + 1, -1000, 1000, i64::MAX - 1, i64::MAX]),
    ]
}

fn command() -> BoxedStrategy<Cmd> {
    prop_oneof![
        4 => (key(), prop::collection::vec(element(), 1..6))
            .prop_map(|(k, vs)| [cmd!["LPUSH", k], vs].concat()),
        4 => (key(), prop::collection::vec(element(), 1..6))
            .prop_map(|(k, vs)| [cmd!["RPUSH", k], vs].concat()),
        // Hundreds of elements at once, so that a list spans pages by element count.
        1 => (key(), prop::bool::ANY, 1usize..700).prop_map(|(k, left, n)| {
            let name = if left { "LPUSH" } else { "RPUSH" };
            let values = (0..n).map(|i| vec![b"abc"[i % 3]]).collect::<Vec<_>>();
            [cmd![name, k], values].concat()
        }),
        1 => (key(), element()).prop_map(|(k, v)| cmd!["LPUSHX", k, v]),
        1 => (key(), element()).prop_map(|(k, v)| cmd!["RPUSHX", k, v]),
        3 => key().prop_map(|k| cmd!["LPOP", k]),
        3 => key().prop_map(|k| cmd!["RPOP", k]),
        2 => (key(), key()).prop_map(|(s, d)| cmd!["RPOPLPUSH", s, d]),
        2 => (key(), element()).prop_map(|(k, v)| cmd!["LPOS", k, v]),
        1 => key().prop_map(|k| cmd!["LLEN", k]),
        3 => (key(), index(), index())
            .prop_map(|(k, a, b)| cmd!["LRANGE", k, a.to_string(), b.to_string()]),
        2 => (key(), index()).prop_map(|(k, i)| cmd!["LINDEX", k, i.to_string()]),
        2 => (key(), index(), element())
            .prop_map(|(k, i, v)| cmd!["LSET", k, i.to_string(), v]),
        3 => (key(), index(), element())
            .prop_map(|(k, n, v)| cmd!["LREM", k, n.to_string(), v]),
        2 => (key(), index(), index())
            .prop_map(|(k, a, b)| cmd!["LTRIM", k, a.to_string(), b.to_string()]),
        2 => (
            key(),
            prop_oneof![
                4 => select(vec!["BEFORE", "AFTER", "before", "after"]),
                1 => Just("MIDDLE"),
            ],
            element(),
            element()
        )
            .prop_map(|(k, w, p, v)| cmd!["LINSERT", k, w, p, v]),
        1 => element().prop_map(|v| cmd!["SET", STRING, v]),
        1 => key().prop_map(|k| cmd!["DEL", k]),
    ]
    .boxed()
}

/// Reads back every key a case can touch.
fn dump() -> Vec<Cmd> {
    LISTS
        .iter()
        .chain([&STRING])
        .flat_map(|k| [cmd!["TYPE", k], cmd!["LRANGE", k, "0", "-1"]])
        .collect()
}

fn same(_: &[Vec<u8>], v: Value) -> Value {
    v
}

proptest! {
    #![proptest_config(common::config())]

    /// Every list command gives the same reply as Valkey, and leaves the same keys.
    #[test]
    fn list_commands_match_valkey(case in cases(command())) {
        check_case(&case, &dump(), same)?;
    }
}
