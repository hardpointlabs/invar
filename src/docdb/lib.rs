//! docdb: a MongoDB wire protocol front end for Invar.
//!
//! A clean-room implementation, built only from the specifications in
//! `mongo/papertrail/research`. An Invar process serves either Redis or
//! docdb, never both.
//!
//! * [`wire`]: message framing, parsing and encoding.
//! * [`command`]: command dispatch: the handshake, `ping`, and the commands
//!   in [`crud`].
//! * [`crud`]: `find`, `getMore`, `killCursors`, `insert` and `delete`.
//! * [`filter`]: query filters.
//! * [`cursor`]: server-side cursors.
//! * [`namespace`]: how databases, collections and `_id`s map to keys.
//! * [`listener`]: the Tokio TCP listener and its shutdown handling.
//! * [`oid`]: generating and parsing ObjectIds.
//! * [`error`]: command errors as the client sees them.

pub mod command;
pub mod crud;
pub mod cursor;
pub mod error;
pub mod filter;
pub mod listener;
pub mod namespace;
pub mod oid;
pub mod wire;

pub use listener::DocDbListener;
