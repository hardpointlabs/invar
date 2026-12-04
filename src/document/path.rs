//! Paths into a document.
//!
//! Only field steps exist so far: what index definitions need. The RFC's
//! other segments (array index, wildcard, descend) and its resolver come with
//! the path phase.

use std::fmt;

/// One step of a [`DocumentPath`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Segment {
    /// The named field of a document.
    Field(String),
}

/// A path from a document's root to a value in it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DocumentPath(Vec<Segment>);

impl DocumentPath {
    pub fn new(segments: Vec<Segment>) -> Self {
        Self(segments)
    }

    /// A path of field steps, one per name.
    pub fn fields<S: Into<String>>(names: impl IntoIterator<Item = S>) -> Self {
        Self(
            names
                .into_iter()
                .map(|n| Segment::Field(n.into()))
                .collect(),
        )
    }

    pub fn segments(&self) -> &[Segment] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for DocumentPath {
    /// Field names joined by `.`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, Segment::Field(name)) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(".")?;
            }
            f.write_str(name)?;
        }
        Ok(())
    }
}
