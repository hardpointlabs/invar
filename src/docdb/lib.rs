//! docdb: a MongoDB wire protocol front end for Invar.
//!
//! A clean-room implementation, built only from the specifications in
//! `mongo/papertrail/research`. An Invar process serves either Redis or
//! docdb, never both.
//!
//! * [`wire`]: message framing, parsing and encoding.
//! * [`command`]: command dispatch (so far, the handshake and `ping`).
//! * [`listener`]: the Tokio TCP listener and its shutdown handling.
//! * [`oid`]: generating and parsing ObjectIds.
//! * [`error`]: command errors as the client sees them.

pub mod command;
pub mod error;
pub mod listener;
pub mod oid;
pub mod wire;

pub use listener::DocDbListener;
