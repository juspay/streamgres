//! Storage held in process, for tests: always at the stream position, since it holds the current rows.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use super::storage::{Storage, StorageError};
use crate::ivm::{complete_image, evaluate, order_rows};
use crate::model::{
    DataFrameKey, DataFrameRow, Position, SingleTableReadQuery, Snapshot, TableName, WriteQuery,
};

/// In-process storage: plain tables of rows, kept in insertion order so
/// selects (and therefore the operations they lead to) are deterministic.
/// Reads answer immediately and are positioned at the stream position the
/// store was last advanced to: the store holds exactly the rows the
/// engine's position implies, so nothing needs bringing up.
///
/// Interior mutability lets tests hold a shared handle and mirror every
/// write into storage *before* routing it, the same order of events a
/// real database produces (commit first, change feed second).
#[derive(Default)]
pub struct MemoryStorage {
    tables: RefCell<HashMap<TableName, Vec<(DataFrameKey, DataFrameRow)>>>,
    position: Cell<Position>,
}

impl MemoryStorage {
    /// An empty store at location zero.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mirror one write into the store: insert/update upsert the row by
    /// primary key (full-row-image semantics, like the engine), delete
    /// removes it. A partial image (columns the feed left out as
    /// unchanged) keeps the stored values of the columns it lacks, as
    /// PostgreSQL does.
    pub fn apply(&self, write: &WriteQuery) {
        let mut tables = self.tables.borrow_mut();
        let rows = tables.entry(write.table().clone()).or_default();
        let position = rows.iter().position(|(key, _)| key == write.pkey_value());
        match write.new_row_image() {
            Some(image) => {
                let stored = position
                    .filter(|_| image.data.is_partial())
                    .map(|index| &rows[index].1);
                let image = complete_image(Some(image), stored).unwrap_or_else(|| image.clone());
                let entry = (write.pkey_value().clone(), image);
                match position {
                    Some(index) => rows[index] = entry,
                    None => rows.push(entry),
                }
            }
            None => {
                if let Some(index) = position {
                    rows.remove(index);
                }
            }
        }
    }

    /// Put a table's rows in place (a warm-up from another source),
    /// upserting by primary key.
    pub fn load(&self, table: &TableName, rows: Vec<(DataFrameKey, DataFrameRow)>) {
        let mut tables = self.tables.borrow_mut();
        let held = tables.entry(table.clone()).or_default();
        for (key, row) in rows {
            match held.iter().position(|(existing, _)| *existing == key) {
                Some(index) => held[index] = (key, row),
                None => held.push((key, row)),
            }
        }
    }

    /// The location the store was last advanced to.
        pub fn position(&self) -> Position {
        self.position.get()
    }

    /// The rows `query` selects right now: a linear scan of the table,
    /// filtering by the query's `Where` via the same predicate evaluation
    /// the engine routes with. A finite `limit` sorts by the `order_by`
    /// columns in turn (via the window module's total order) and
    /// truncates; an unlimited query keeps insertion order.
    pub fn rows(&self, query: &SingleTableReadQuery) -> Vec<(DataFrameKey, DataFrameRow)> {
        let tables = self.tables.borrow();
        let Some(rows) = tables.get(&query.table) else {
            return Vec::new();
        };
        let mut selected: Vec<(DataFrameKey, DataFrameRow)> = rows
            .iter()
            .filter(|(_, row)| evaluate(&query.filter, &row.data, &mut 0))
            .cloned()
            .collect();
        if query.limit != u32::MAX {
            selected.sort_by(|(_, a), (_, b)| order_rows(&query.order_by, a, b));
            selected.truncate(query.limit as usize);
        }
        selected
    }
}

impl Storage for MemoryStorage {
    /// [`MemoryStorage::rows`], positioned at the store's position; ready
    /// immediately.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Snapshot, StorageError> {
        Ok(Snapshot {
            rows: self.rows(query),
            at: self.position.get(),
        })
    }

    /// The store is current at `feed`.
    fn advance(&self, feed: Position) {
        if feed > self.position.get() {
            self.position.set(feed);
        }
    }

    /// Reads are never behind the position.
    fn floor(&self) -> Position {
        self.position.get()
    }

    /// Apply the write and move the position to it.
    fn absorb(&self, write: &WriteQuery, at: Position) {
        self.apply(write);
        self.advance(at);
    }

}
