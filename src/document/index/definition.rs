//! Index definitions: what an index covers, and its lifecycle state.
//!
//! A definition is stored under `I ++ 01 ++ <index id>` as a BSON document:
//!
//! ```text
//! { name: <string>, kind: "ordered",
//!   fields: [ { path: [<field name>, ...], direction: 1 | -1 }, ... ],
//!   options: { unique: <bool>, missing_as_null: <bool> },
//!   multikey: [<bool>, ...],              // one per field
//!   state: "building" | "ready" | "dropping",
//!   format: <int32> }                     // entry encoding version
//! ```

use bson::{doc, Bson, Document};

use crate::error::Error;
use crate::path::{DocumentPath, Segment};

/// Identifies an index within its collection. Allocated from the collection
/// record; never reused while the collection exists.
pub type IndexId = u32;

/// The only kind of index so far.
pub const ORDERED: &str = "ordered";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Asc,
    Desc,
}

/// One field of an index key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexField {
    pub path: DocumentPath,
    pub direction: Direction,
}

impl IndexField {
    pub fn new(path: DocumentPath, direction: Direction) -> Self {
        Self { path, direction }
    }
}

/// Options fixed when an index is created.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexOptions {
    /// At most one document per key.
    pub unique: bool,
    /// A missing field is keyed as `null`, so that the index's keys follow a
    /// host whose filters treat missing as null.
    pub missing_as_null: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexState {
    /// Being built. Builds are offline (writes to the collection wait for
    /// them), so a `Building` index seen by a writer belongs to a build that
    /// died with its process: writers leave it alone, and the next
    /// `create_index` removes it.
    Building,
    /// Maintained by every write.
    Ready,
    /// Being removed. Writers leave it alone.
    Dropping,
}

impl IndexState {
    fn as_str(self) -> &'static str {
        match self {
            IndexState::Building => "building",
            IndexState::Ready => "ready",
            IndexState::Dropping => "dropping",
        }
    }
}

/// What to create: [`crate::Collection::create_index`]'s request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSpec {
    pub name: String,
    pub fields: Vec<IndexField>,
    pub options: IndexOptions,
}

/// An index as recorded in the collection's catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDefinition {
    pub id: IndexId,
    pub name: String,
    pub kind: String,
    pub fields: Vec<IndexField>,
    pub options: IndexOptions,
    /// Per field: whether an array has been indexed at it. Only ever set.
    pub multikey: Vec<bool>,
    pub state: IndexState,
    /// The entry encoding version.
    pub format: u16,
}

/// What [`crate::Collection::create_index`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateIndex {
    Created(IndexId),
    /// Same name, same key, same options: nothing written.
    AlreadyExists(IndexId),
    /// An existing index has the requested name, or the requested key, but
    /// not both with identical options. Nothing written; the host decides
    /// whether that is an error.
    Clash {
        by_name: Option<Box<IndexDefinition>>,
        by_key: Option<Box<IndexDefinition>>,
    },
}

impl IndexDefinition {
    pub(crate) fn to_document(&self) -> Document {
        let fields: Vec<Bson> = self
            .fields
            .iter()
            .map(|f| {
                let path: Vec<Bson> = f
                    .path
                    .segments()
                    .iter()
                    .map(|Segment::Field(name)| Bson::String(name.clone()))
                    .collect();
                let direction = match f.direction {
                    Direction::Asc => 1,
                    Direction::Desc => -1,
                };
                Bson::Document(doc! { "path": path, "direction": direction })
            })
            .collect();
        doc! {
            "name": &self.name,
            "kind": &self.kind,
            "fields": fields,
            "options": {
                "unique": self.options.unique,
                "missing_as_null": self.options.missing_as_null,
            },
            "multikey": self.multikey.iter().map(|m| Bson::Boolean(*m)).collect::<Vec<_>>(),
            "state": self.state.as_str(),
            "format": self.format as i32,
        }
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        self.to_document()
            .to_writer(&mut out)
            .map_err(|e| Error::Codec(e.to_string()))?;
        Ok(out)
    }

    pub(crate) fn decode(id: IndexId, value: &[u8]) -> Result<Self, Error> {
        let corrupt = |what: &str| Error::Corrupt {
            reason: format!("index definition {id}: {what}"),
        };
        let doc = Document::from_reader(value).map_err(|e| corrupt(&e.to_string()))?;
        let name = doc
            .get_str("name")
            .map_err(|_| corrupt("name"))?
            .to_string();
        let kind = doc
            .get_str("kind")
            .map_err(|_| corrupt("kind"))?
            .to_string();
        let mut fields = vec![];
        for f in doc.get_array("fields").map_err(|_| corrupt("fields"))? {
            let f = f.as_document().ok_or_else(|| corrupt("field"))?;
            let mut path = vec![];
            for segment in f.get_array("path").map_err(|_| corrupt("field path"))? {
                let name = segment.as_str().ok_or_else(|| corrupt("field path"))?;
                path.push(Segment::Field(name.to_string()));
            }
            let direction = match f.get_i32("direction") {
                Ok(1) => Direction::Asc,
                Ok(-1) => Direction::Desc,
                _ => return Err(corrupt("field direction")),
            };
            fields.push(IndexField::new(DocumentPath::new(path), direction));
        }
        let options = doc
            .get_document("options")
            .map_err(|_| corrupt("options"))?;
        let options = IndexOptions {
            unique: options.get_bool("unique").map_err(|_| corrupt("unique"))?,
            missing_as_null: options
                .get_bool("missing_as_null")
                .map_err(|_| corrupt("missing_as_null"))?,
        };
        let multikey = doc
            .get_array("multikey")
            .map_err(|_| corrupt("multikey"))?
            .iter()
            .map(|m| m.as_bool().ok_or_else(|| corrupt("multikey")))
            .collect::<Result<Vec<_>, _>>()?;
        if multikey.len() != fields.len() {
            return Err(corrupt("multikey length"));
        }
        let state = match doc.get_str("state") {
            Ok("building") => IndexState::Building,
            Ok("ready") => IndexState::Ready,
            Ok("dropping") => IndexState::Dropping,
            _ => return Err(corrupt("state")),
        };
        let format = doc
            .get_i32("format")
            .ok()
            .and_then(|f| u16::try_from(f).ok())
            .ok_or_else(|| corrupt("format"))?;
        Ok(Self {
            id,
            name,
            kind,
            fields,
            options,
            multikey,
            state,
            format,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let def = IndexDefinition {
            id: 7,
            name: "by_ab".into(),
            kind: ORDERED.into(),
            fields: vec![
                IndexField::new(DocumentPath::fields(["a"]), Direction::Asc),
                IndexField::new(DocumentPath::fields(["b", "c"]), Direction::Desc),
            ],
            options: IndexOptions {
                unique: true,
                missing_as_null: true,
            },
            multikey: vec![false, true],
            state: IndexState::Building,
            format: crate::index::encoding::FORMAT,
        };
        assert_eq!(
            IndexDefinition::decode(7, &def.encode().unwrap()).unwrap(),
            def
        );
        assert!(IndexDefinition::decode(7, b"junk").is_err());
    }
}
