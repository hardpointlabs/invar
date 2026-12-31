//! docdb: a MongoDB wire protocol front end for Invar.
//!
//! A clean-room implementation, built only from the specifications in
//! `mongo/papertrail/research`. An Invar process serves either Redis or
//! docdb, never both.
//!
//! * [`wire`]: message framing, parsing and encoding.
//! * [`command`]: command dispatch: the handshake, `ping`, and the commands
//!   in [`crud`] and [`aggregate`].
//! * [`crud`]: `find`, `distinct`, `getMore`, `killCursors`, `insert`,
//!   `update`, `delete` and `findAndModify`.
//! * [`aggregate`]: `aggregate` pipelines.
//! * [`expr`]: the expressions pipeline stages take.
//! * [`admin`]: listing, creating and dropping databases and collections,
//!   and `buildInfo`.
//! * [`indexes`]: creating, listing and dropping indexes.
//! * [`filter`]: query filters.
//! * [`plan`]: which access path (index or not) a read uses.
//! * [`explain`]: reporting a `find`'s access path.
//! * [`projection`]: which fields a read returns.
//! * [`update`]: how an update changes a document.
//! * [`cursor`]: server-side cursors.
//! * [`transaction`]: transactions over several commands.
//! * [`write_concern`]: when a write is acknowledged.
//! * [`namespace`]: how databases, collections and `_id`s map to keys.
//! * [`listener`]: the Tokio TCP listener and its shutdown handling.
//! * [`oid`]: generating and parsing ObjectIds.
//! * [`error`]: command errors as the client sees them.

pub mod admin;
pub mod aggregate;
#[cfg(test)]
mod array_paths_tests;
pub mod command;
pub mod crud;
pub mod cursor;
pub mod error;
pub mod explain;
pub mod expr;
pub mod filter;
pub mod indexes;
pub mod listener;
pub mod namespace;
pub mod oid;
pub mod plan;
pub mod projection;
pub mod sort;
#[cfg(test)]
mod test_values;
pub mod transaction;
pub mod update;
pub mod wire;
pub mod write_concern;

pub use listener::DocDbListener;
