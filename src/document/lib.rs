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
//! * the record codec ([`record`]): format marker, revision, insertion number
//!   and BSON body;
//! * insertion numbers ([`insertion`]), an insertion order kept on every
//!   record but never read in;
//! * collections ([`Collection`]): point reads, inserts, deletes and scans;
//! * secondary indexes ([`index`]): unique and non-unique ordered indexes,
//!   maintained by every write and built offline under a [`gate`], and
//!   scanned within value bounds ([`Collection::index_scan`]). Choosing an
//!   index is the host's job (query planning RFC).
//!
//! Still to come, per the RFC's phasing: mutations, predicates and cursors.

pub mod collection;
pub mod error;
pub mod gate;
pub mod index;
pub mod insertion;
pub mod keyspace;
pub mod model;
pub mod path;
pub mod record;

pub use collection::{Collection, Scan, ScanSpec, Stored};
pub use error::{Error, IndexError};
pub use gate::{CatalogGates, CatalogMark, CatalogReadGuard, CatalogWriteGuard};
pub use index::{
    keys_in_bounds, CreateIndex, Direction, Endpoint, EntryPosition, FieldBounds, IndexBounds,
    IndexDefinition, IndexField, IndexHit, IndexId, IndexOptions, IndexScan, IndexScanSpec,
    IndexSpec, IndexState, Interval, KeyRanges, ScanCounters, ScanDirection, TypeClass,
};
pub use insertion::{InsertionNumbers, NoInsertionNumbers, StoreInsertionNumbers};
pub use keyspace::Keyspace;
pub use model::{Document, DocumentId, Value};
pub use path::DocumentPath;
