//! Fail points, for tests that crash the process at chosen places.
//!
//! Built on [fail-rs](https://github.com/tikv/fail-rs). Without the
//! `failpoints` feature every fail point compiles to nothing. With it, fail
//! points are configured at runtime, normally from the `FAILPOINTS`
//! environment variable (`name=actions;name=actions`, see
//! [`fail::cfg`]), which a process reads with [`fail::FailScenario::setup`].
//!
//! The same variable configures SlateDB's own fail points: a SlateDB store
//! opened with the feature on is given a registry filled from it (see
//! [`slatedb_registry`]). SlateDB's points have names of their own, such as
//! `write-wal-sst-io-error`, so the two sets never clash.
//!
//! # Crash points
//!
//! [`crash_point!`](crate::crash_point) marks a place where a test may kill
//! the process: configured to `return`, it aborts there, with no unwinding,
//! no destructors and no flush. Crashing on the Nth hit is `N*off->return`
//! (with `N` the number of hits to let pass). The points:
//!
//! | Point | Where |
//! |---|---|
//! | `kv.commit.before` | a transaction's commit, before the backend commits |
//! | `kv.commit.after` | a transaction's commit, once the backend has acknowledged it at the store's [`AckLevel`](crate::kv::AckLevel) |
//! | `docdb.write.after_commit` | a docdb write command, after its transaction commits, before the reply |
//! | `docdb.transaction.after_commit` | `commitTransaction`, after the transaction commits, before the reply |
//! | `document.insertion.reserve.after_commit` | the insertion number counter, after a block's reservation commits, before its numbers are handed out |
//! | `document.insertion.next.after` | a record's creation, after it takes an insertion number, before its transaction commits |
//!
//! # Settings
//!
//! A few fail points instead set a value, read with [`value`] from a
//! `return(<value>)` action. Without the feature they are never set.
//!
//! | Point | What it sets |
//! |---|---|
//! | `document.insertion.block_size` | how many insertion numbers a reservation takes, so that a short test crosses many blocks |

pub use fail;

/// A place where a test may crash the process. Does nothing unless the
/// `failpoints` feature is on and the point is configured to `return`; then it
/// aborts the process.
#[macro_export]
macro_rules! crash_point {
    ($name:literal) => {
        $crate::failpoints::fail::fail_point!($name, |_| ::std::process::abort())
    };
}

/// The value of a setting point configured to `return(<value>)`, or `None`
/// when it isn't set (always, without the `failpoints` feature).
pub fn value(name: &str) -> Option<String> {
    #[cfg(feature = "failpoints")]
    {
        fail::eval(name, |value| value).flatten()
    }
    #[cfg(not(feature = "failpoints"))]
    {
        let _ = name;
        None
    }
}

/// A registry for SlateDB's fail points, filled from `FAILPOINTS`. Entries
/// that aren't SlateDB's are set too, and never evaluated.
///
/// # Panics
///
/// If `FAILPOINTS` holds an entry that isn't `name=actions`, or whose actions
/// don't parse, as [`fail::FailScenario::setup`] does.
#[cfg(feature = "failpoints")]
pub fn slatedb_registry() -> std::sync::Arc<fail_parallel::FailPointRegistry> {
    let registry = std::sync::Arc::new(fail_parallel::FailPointRegistry::new());
    if let Ok(spec) = std::env::var("FAILPOINTS") {
        for entry in spec.split(';').filter(|e| !e.trim().is_empty()) {
            let (name, actions) = entry
                .split_once('=')
                .unwrap_or_else(|| panic!("FAILPOINTS entry '{entry}' isn't name=actions"));
            fail_parallel::cfg(registry.clone(), name.trim(), actions.trim())
                .unwrap_or_else(|e| panic!("FAILPOINTS entry '{entry}': {e}"));
        }
    }
    registry
}
