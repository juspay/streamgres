//! Storage held in process, for tests: always at the stream position, since it holds the current rows.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use super::storage::{Storage, StorageError};
use crate::ivm::{complete_image, evaluate, order_rows};
use crate::model::{
    DataFrameKey, DataFrameRow, Position, SingleTableReadQuery, Snapshot, TableName, WriteQuery,
};

/// In-process storage of plain tables in insertion order, whose reads answer at once at the position it was last advanced to.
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

    /// Mirrors one write into the store, upserting or deleting by key, a partial image keeping the stored values it lacks.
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

    /// Puts a table's rows in place, upserting by primary key.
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

    /// The rows `query` selects now, by a linear scan; a finite limit sorts by its order and truncates.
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
    /// [`MemoryStorage::rows`] at the store's position, ready at once.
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
