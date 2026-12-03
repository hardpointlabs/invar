//! document: an embedded document storage engine over [`kv`] (RFC: "A
//! document storage crate").
//!
//! Documents are BSON ([`Document`], with [`Value`] as the field value type),
//! held in memory as such and persisted as BSON bytes inside the host's
//! [`kv::kv::Tx`]. The crate never commits: the host owns the transaction.
//!
//! The crate is protocol-neutral. It knows nothing about RESP, the MongoDB
//! wire protocol, or any particular path or query syntax; protocol adapters
//! translate their own syntax into the crate's model.
//!
//! What exists so far is the foundation the rest builds on:
//!
//! * the value model ([`Value`], [`Document`], [`DocumentId`]);
//! * the physical key layout ([`keyspace::Keyspace`]);
//! * the record codec ([`record`]): format marker, revision and BSON body.
//!
//! Still to come, per the RFC's phasing: paths and resolution, mutations,
//! collection CRUD, then indexes, predicates and cursors.

pub mod error;
pub mod keyspace;
pub mod model;
pub mod record;

pub use error::Error;
pub use keyspace::Keyspace;
pub use model::{Document, DocumentId, Value};
