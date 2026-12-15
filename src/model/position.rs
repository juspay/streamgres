//! Where a write or a storage read sits in the source's history; the runtime compares these, never the engine.

use std::fmt;

use super::frame::{DataFrameKey, DataFrameRow};

/// A point in the source's history, ordered as the source orders commits; for Postgres, a WAL location.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Position(pub u128);

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The result of one storage read: its rows, and the position its snapshot reflects every commit up to.
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub rows: Vec<(DataFrameKey, DataFrameRow)>,
    pub at: Position,
}
