//! Failpoints for fault-injection testing, built on the `fail` crate.
//!
//! Everything here is inert unless the `failpoints` cargo feature is enabled:
//! [`hit`] is then a constant `None` and [`check`] a constant `Ok(())`, so
//! call sites cost nothing in a normal build.
//!
//! With the feature, a failpoint is configured by name with `fail` actions,
//! either at startup through the `FAILPOINTS` environment variable
//! (`name=actions;name2=actions`) or at runtime (see [`configure`]). Invar
//! gives `return(...)` its own meaning:
//!
//! | Action              | Effect                                                         |
//! |---------------------|----------------------------------------------------------------|
//! | `return(abort)`     | Aborts the process on the spot, like `SIGKILL` at that line.    |
//! | `return(conflict)`  | Injects [`Error::Conflict`] (store failpoints).                 |
//! | `return(timeout)`   | Injects [`Error::Timeout`]: outcome unknown.                    |
//! | `return(closed)`    | Injects [`Error::DbClosed`].                                    |
//! | `return(fenced)`    | Injects [`Error::Fenced`].                                      |
//! | `return` / other    | Injects [`Error::Undefined`] (store failpoints) or an `ERR` reply. |
//!
//! `fail`'s other actions (`sleep`, `pause`, `panic`, `print`, `delay`,
//! probabilities like `20%return`, counts like `3*return`) behave as the
//! crate documents. `sleep`, `pause` and `delay` block the calling thread,
//! which here is a Tokio worker. `panic` only unwinds the current task:
//! use `return(abort)` to take the process down.
//!
//! The failpoints:
//!
//! * Store boundary, evaluated by [`FailpointStore`] around any backend:
//!   `kv.begin`, `kv.tx.get`, `kv.tx.set`, `kv.tx.delete`, `kv.tx.iter`,
//!   `kv.tx.commit.before` (nothing applied), `kv.tx.commit.after` (the commit
//!   succeeded, the caller sees the injected error or the process aborts),
//!   `kv.update`, `kv.read`, `kv.sync`, `kv.close`.
//! * SlateDB: `slate.commit.applied` (applied in memory, not yet acknowledged or
//!   durable), `slate.durable_flush` (the durable-ack flusher's WAL flush),
//!   `slate.wait_durable` (`return(timeout)` means "not durable in time").
//! * Redis layer, where a `return` becomes an `ERR injected failure at ...`
//!   reply: `redis.command` (top of command dispatch on a connection, before
//!   the command runs), `redis.commit.before` (every queued op has run, nothing
//!   committed), `redis.commit.after` (committed and side effects run, reply
//!   not sent), `redis.script.call` (a Lua `redis.call`/`redis.pcall`, before
//!   its command runs).

use crate::kv::Error;

/// Evaluates failpoint `name`. Returns `Some(arg)` when it fires with
/// `return(arg)` (`None` for a bare `return`), and `None` when it is off or
/// fires with any other action. `return(abort)` never returns.
#[inline(always)]
pub fn hit(name: &str) -> Option<Option<String>> {
    #[cfg(feature = "failpoints")]
    {
        fail::eval(name, |arg| {
            if arg.as_deref() == Some("abort") {
                abort(name);
            }
            arg
        })
    }
    #[cfg(not(feature = "failpoints"))]
    {
        let _ = name;
        None
    }
}

/// Evaluates store failpoint `name`, mapping a `return(...)` to the [`Error`]
/// it names (see the module docs).
#[inline(always)]
pub fn check(name: &str) -> Result<(), Error> {
    match hit(name) {
        Some(arg) => Err(error_for(arg.as_deref())),
        None => Ok(()),
    }
}

/// The store error a `return(arg)` injects.
pub fn error_for(arg: Option<&str>) -> Error {
    match arg {
        Some("conflict") => Error::Conflict,
        Some("timeout") => Error::Timeout,
        Some("closed") => Error::DbClosed,
        Some("fenced") => Error::Fenced,
        _ => Error::Undefined,
    }
}

/// The message for an error reply injected at `name`.
pub fn describe(name: &str, arg: Option<&str>) -> String {
    match arg {
        Some(arg) => format!("injected failure at {name}: {arg}"),
        None => format!("injected failure at {name}"),
    }
}

#[cfg(feature = "failpoints")]
fn abort(name: &str) -> ! {
    // stderr is unbuffered, so this line survives the abort.
    eprintln!("invar: failpoint {name} fired return(abort), aborting");
    std::process::abort()
}

#[cfg(feature = "failpoints")]
pub use control::*;

#[cfg(feature = "failpoints")]
mod control {
    /// Configures failpoints from the `FAILPOINTS` environment variable. Keep
    /// the returned scenario alive for as long as they should apply.
    /// Panics on a malformed `FAILPOINTS`, as `fail` does.
    pub fn setup_from_env() -> fail::FailScenario<'static> {
        fail::FailScenario::setup()
    }

    /// Sets failpoint `name` to `actions` (for example `return(abort)` or
    /// `50%return(conflict)`).
    pub fn configure(name: &str, actions: &str) -> Result<(), String> {
        fail::cfg(name, actions)
    }

    /// Turns failpoint `name` off.
    pub fn remove(name: &str) {
        fail::remove(name)
    }

    /// Every configured failpoint and its actions.
    pub fn list() -> Vec<(String, String)> {
        fail::list()
    }
}

#[cfg(feature = "failpoints")]
pub use store::FailpointStore;

#[cfg(feature = "failpoints")]
mod store {
    use std::ops::Bound;
    use std::time::Duration;

    use async_trait::async_trait;

    use super::check;
    use crate::kv::{
        AckLevel, BoxFuture, Entry, Error, Item, KeyValueIterator, KeyValueStore, Tx,
        TxIsolation, WriteHandle,
    };

    /// Wraps any [`KeyValueStore`] and evaluates the `kv.*` failpoints at its
    /// boundary (see the module docs). Transactions opened with `begin` are
    /// wrapped too. `update` and `read` evaluate `kv.update`/`kv.read` on
    /// entry and then run on the backend's own transaction, so the `kv.tx.*`
    /// failpoints don't apply inside them.
    pub struct FailpointStore<S> {
        inner: S,
    }

    impl<S> FailpointStore<S> {
        pub fn new(inner: S) -> Self {
            Self { inner }
        }
    }

    #[async_trait]
    impl<S: KeyValueStore> KeyValueStore for FailpointStore<S> {
        fn new_entry(&self, key: Vec<u8>, value: Vec<u8>) -> Entry {
            self.inner.new_entry(key, value)
        }

        async fn begin(
            &self,
            mutating: bool,
            isolation: TxIsolation,
        ) -> Result<Box<dyn Tx>, Error> {
            check("kv.begin")?;
            let tx = self.inner.begin(mutating, isolation).await?;
            Ok(Box::new(FailpointTx { inner: tx }))
        }

        async fn update<F>(&self, f: F) -> Result<Option<WriteHandle>, Error>
        where
            F: for<'a> FnOnce(&'a dyn Tx) -> BoxFuture<'a, Result<(), Error>> + Send + 'static,
        {
            check("kv.update")?;
            self.inner.update(f).await
        }

        async fn read<R, F>(&self, f: F) -> Result<R, Error>
        where
            R: Send + 'static,
            F: for<'a> FnOnce(&'a dyn Tx) -> BoxFuture<'a, Result<R, Error>> + Send + 'static,
        {
            check("kv.read")?;
            self.inner.read(f).await
        }

        async fn close(&self) -> Result<(), Error> {
            check("kv.close")?;
            self.inner.close().await
        }

        async fn merge(&self, key: &[u8], operand: &[u8]) -> Result<Option<WriteHandle>, Error> {
            self.inner.merge(key, operand).await
        }

        async fn sync(&self) -> Result<(), Error> {
            check("kv.sync")?;
            self.inner.sync().await
        }

        async fn destroy(&self) -> Result<(), Error> {
            self.inner.destroy().await
        }

        async fn drop_prefix(&self, prefix: &[u8]) -> Result<(), Error> {
            self.inner.drop_prefix(prefix).await
        }

        async fn await_until(&self, handle: WriteHandle, duration: Duration) -> Result<bool, Error> {
            self.inner.await_until(handle, duration).await
        }

        fn set_ack_level(&self, level: AckLevel) {
            self.inner.set_ack_level(level)
        }

        fn ack_level(&self) -> AckLevel {
            self.inner.ack_level()
        }
    }

    struct FailpointTx {
        inner: Box<dyn Tx>,
    }

    #[async_trait]
    impl Tx for FailpointTx {
        async fn get(&self, key: &[u8]) -> Result<Item, Error> {
            check("kv.tx.get")?;
            self.inner.get(key).await
        }

        fn set(&self, entry: Entry) -> Result<(), Error> {
            check("kv.tx.set")?;
            self.inner.set(entry)
        }

        fn delete(&self, key: &[u8]) -> Result<(), Error> {
            check("kv.tx.delete")?;
            self.inner.delete(key)
        }

        async fn new_range_iterator(
            &self,
            start: Bound<&[u8]>,
            end: Bound<&[u8]>,
        ) -> Result<Box<dyn KeyValueIterator>, Error> {
            check("kv.tx.iter")?;
            self.inner.new_range_iterator(start, end).await
        }

        async fn new_prefix_iterator(
            &self,
            prefix: &[u8],
        ) -> Result<Box<dyn KeyValueIterator>, Error> {
            check("kv.tx.iter")?;
            self.inner.new_prefix_iterator(prefix).await
        }

        async fn commit(self: Box<Self>) -> Result<Option<WriteHandle>, Error> {
            if let Err(e) = check("kv.tx.commit.before") {
                self.inner.discard();
                return Err(e);
            }
            let handle = self.inner.commit().await?;
            check("kv.tx.commit.after")?;
            Ok(handle)
        }

        fn discard(self: Box<Self>) {
            self.inner.discard()
        }
    }
}
