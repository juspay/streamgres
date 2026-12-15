//! Row identities, row images, the changes made to them, and the one shared frame per table that holds each row once for every query.

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use super::ids::{IdMap, IdSet};
use super::query::SubId;
use super::row::RowData;
use super::row::RowSchema;
use super::schema::ColumnName;
use super::value::{Value, unordered_pairs_hash};

/// A row's identity, its primary key values alone, so one shared row is never split into many and hashing it is hashing one integer.
#[derive(Clone)]
pub struct DataFrameKey {
    pub pkey_value: Arc<RowData>,
    hash: u64,
}

impl DataFrameKey {
    /// A key laid out on `schema`, the table's shared key columns, with `values` in that order.
    pub fn with_schema(schema: Arc<RowSchema>, values: Vec<Value>) -> Self {
        let pkey_value = RowData::with_schema(schema, values);
        DataFrameKey {
            hash: unordered_pairs_hash(pkey_value.iter()),
            pkey_value: Arc::new(pkey_value),
        }
    }
}

impl PartialEq for DataFrameKey {
    /// Equal primary keys, with the carried hash rejecting most unequal pairs before the maps are compared.
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pkey_value, &other.pkey_value)
            || (self.hash == other.hash && self.pkey_value == other.pkey_value)
    }
}

impl Eq for DataFrameKey {}

impl Hash for DataFrameKey {
    /// The hash computed at construction.
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

impl fmt::Debug for DataFrameKey {
    /// The primary-key map alone.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataFrameKey")
            .field("pkey_value", &*self.pkey_value)
            .finish()
    }
}

impl From<HashMap<ColumnName, Value>> for DataFrameKey {
    /// A key over a finished primary-key map (a layout of its own).
    fn from(pkey_value: HashMap<ColumnName, Value>) -> Self {
        let pkey_value = RowData::from(pkey_value);
        DataFrameKey {
            hash: unordered_pairs_hash(pkey_value.iter()),
            pkey_value: Arc::new(pkey_value),
        }
    }
}

/// One whole row image, built once and shared by reference count with every query that holds the row.
#[derive(Clone, PartialEq)]
pub struct DataFrameRow {
    pub data: Arc<RowData>,
}

impl DataFrameRow {
    /// Builds a row image from `(column, value)` pairs.
    #[cfg(feature = "internals")]
    pub fn new(pairs: impl IntoIterator<Item = (impl Into<ColumnName>, Value)>) -> Self {
        DataFrameRow::from(
            pairs
                .into_iter()
                .map(|(column, value)| (column.into(), value))
                .collect::<HashMap<_, _>>(),
        )
    }

    /// An image of only the columns the change feed carried, the rest left out as unchanged.
    #[cfg(feature = "internals")]
    pub fn partial(pairs: impl IntoIterator<Item = (impl Into<ColumnName>, Value)>) -> Self {
        DataFrameRow::from(RowData::partial(
            pairs
                .into_iter()
                .map(|(column, value)| (column.into(), value))
                .collect(),
        ))
    }
}

impl From<HashMap<ColumnName, Value>> for DataFrameRow {
    /// An image over a finished column map (a schema of its own).
    fn from(data: HashMap<ColumnName, Value>) -> Self {
        DataFrameRow {
            data: Arc::new(RowData::from(data)),
        }
    }
}

impl From<RowData> for DataFrameRow {
    /// An image over a row already laid out on its table's shared schema.
    fn from(data: RowData) -> Self {
        DataFrameRow {
            data: Arc::new(data),
        }
    }
}

impl fmt::Debug for DataFrameRow {
    /// The column map alone.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataFrameRow")
            .field("data", &*self.data)
            .finish()
    }
}

/// One change to a query's rows, where a removal carries the removed image because consumers need the values that left.
#[derive(Debug, Clone, PartialEq)]
pub enum DataFrameOperation {
    Delete(DataFrameKey, DataFrameRow),
    Add(DataFrameKey, DataFrameRow),
}

/// The engine's id for one row of one table's frame, retired and never reused once its last holder leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RowId(pub u64);

/// One held row: its identity, its current image for every holder, and the queries holding it.
pub struct SharedRow {
    pub key: DataFrameKey,
    pub data: DataFrameRow,
    pub subscribers: Holders,
}

/// The queries holding one row, as a sorted vector, since most rows have only a few.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Holders(Vec<SubId>);

impl Holders {
    /// No holders.
    pub fn new() -> Self {
        Holders(Vec::new())
    }

    /// Add `sub`; whether it was new.
    pub fn insert(&mut self, sub: SubId) -> bool {
        match self.0.binary_search(&sub) {
            Ok(_) => false,
            Err(at) => {
                self.0.insert(at, sub);
                true
            }
        }
    }

    /// Remove `sub`; whether it was there.
    pub fn remove(&mut self, sub: &SubId) -> bool {
        match self.0.binary_search(sub) {
            Ok(at) => {
                self.0.remove(at);
                true
            }
            Err(_) => false,
        }
    }

    /// Whether `sub` holds the row.
    pub fn contains(&self, sub: &SubId) -> bool {
        self.0.binary_search(sub).is_ok()
    }

    /// Whether nobody holds the row.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// How many hold the row.
    #[cfg(feature = "internals")]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The holders, ascending.
    pub fn iter(&self) -> std::slice::Iter<'_, SubId> {
        self.0.iter()
    }
}

impl SharedRow {
    /// Whether `sub` holds this row.
    pub fn held_by(&self, sub: SubId) -> bool {
        self.subscribers.contains(&sub)
    }
}

/// The one shared frame of a table, each row stored once and tagged with its holders, with join columns indexed by value.
#[derive(Default)]
pub struct TableFrame {
    ids: IdMap<DataFrameKey, RowId>,
    rows: IdMap<RowId, SharedRow>,
    indexes: HashMap<ColumnName, HashMap<Value, IdSet<RowId>>>,
    next_id: u64,
}

impl TableFrame {
    /// The row id of `key`, if the frame holds the row.
    pub fn id_of(&self, key: &DataFrameKey) -> Option<RowId> {
        self.ids.get(key).copied()
    }

    /// The shared row of `key`.
    pub fn get(&self, key: &DataFrameKey) -> Option<&SharedRow> {
        self.rows.get(self.ids.get(key)?)
    }

    /// The shared row under `id`.
    pub fn row(&self, id: RowId) -> Option<&SharedRow> {
        self.rows.get(&id)
    }

    /// Every row the frame holds, with its id, in no particular order.
    #[cfg(feature = "internals")]
    pub fn rows(&self) -> impl Iterator<Item = (RowId, &SharedRow)> {
        self.rows.iter().map(|(id, row)| (*id, row))
    }

    /// The row under `id`, mutably, for its holder tags; its image changes only through [`TableFrame::replace_image`].
    pub fn row_mut(&mut self, id: RowId) -> Option<&mut SharedRow> {
        self.rows.get_mut(&id)
    }

    /// The row for `key`, added with `data` and no holders if the frame did not hold it yet.
    pub fn entry(
        &mut self,
        key: &DataFrameKey,
        data: impl FnOnce() -> DataFrameRow,
    ) -> (RowId, &mut SharedRow) {
        let id = match self.ids.get(key) {
            Some(id) => *id,
            None => {
                let id = RowId(self.next_id);
                self.next_id += 1;
                let data = data();
                self.ids.insert(key.clone(), id);
                self.index_row(id, &data);
                self.rows.insert(
                    id,
                    SharedRow {
                        key: key.clone(),
                        data,
                        subscribers: Holders::new(),
                    },
                );
                id
            }
        };
        (id, self.rows.get_mut(&id).expect("inserted or found above"))
    }

    /// Gives the row under `id` the image `data`, moving it between value buckets, and reports whether the row exists.
    pub fn replace_image(&mut self, id: RowId, data: DataFrameRow) -> bool {
        let Some(row) = self.rows.get(&id) else {
            return false;
        };
        if Arc::ptr_eq(&row.data.data, &data.data) {
            return true;
        }
        let old = row.data.clone();
        self.unindex_row(id, &old);
        self.index_row(id, &data);
        if let Some(row) = self.rows.get_mut(&id) {
            row.data = data;
        }
        true
    }

    /// Drops the row under `id` if nothing holds it, retiring its id, and reports whether it did.
    pub fn drop_if_unheld(&mut self, id: RowId) -> bool {
        self.take_if_unheld(id).is_some()
    }

    /// Untags `sub` from the row and hands the row back once unheld, so a caller can free many rows off the engine thread.
    pub fn release(&mut self, id: RowId, sub: SubId) -> Option<SharedRow> {
        let row = self.rows.get_mut(&id)?;
        row.subscribers.remove(&sub);
        if !row.subscribers.is_empty() {
            return None;
        }
        let row = self.rows.remove(&id)?;
        self.ids.remove(&row.key);
        self.unindex_row(id, &row.data);
        Some(row)
    }

    /// Takes the row out once unheld instead of freeing it here, so it can be freed off the engine thread.
    pub fn take_if_unheld(&mut self, id: RowId) -> Option<SharedRow> {
        let unheld = self
            .rows
            .get(&id)
            .is_some_and(|row| row.subscribers.is_empty());
        if !unheld {
            return None;
        }
        let row = self.rows.remove(&id)?;
        self.ids.remove(&row.key);
        self.unindex_row(id, &row.data);
        Some(row)
    }

    /// Indexes `column` by value from now on, over the rows already held too.
    pub fn index_column(&mut self, column: &ColumnName) {
        if self.indexes.contains_key(column) {
            return;
        }
        let mut by_value: HashMap<Value, IdSet<RowId>> = HashMap::new();
        for (id, row) in &self.rows {
            if let Some(value) = column.of(&row.data.data) {
                by_value.entry(value.into_owned()).or_default().insert(*id);
            }
        }
        self.indexes.insert(column.clone(), by_value);
    }

    /// The rows whose `column` is `value`, or `None` when the column is not indexed and the caller must scan.
    pub fn rows_with(&self, column: &str, value: &Value) -> Option<Vec<RowId>> {
        let by_value = self.indexes.get(column)?;
        Some(
            by_value
                .get(value)
                .map(|ids| ids.iter().copied().collect())
                .unwrap_or_default(),
        )
    }

    /// Files `id` under its value in every indexed column, a composite key's value computed from the row.
    fn index_row(&mut self, id: RowId, data: &DataFrameRow) {
        for (column, by_value) in self.indexes.iter_mut() {
            if let Some(value) = column.of(&data.data) {
                by_value.entry(value.into_owned()).or_default().insert(id);
            }
        }
    }

    /// Unfile `id` from `data`'s value in every indexed column.
    fn unindex_row(&mut self, id: RowId, data: &DataFrameRow) {
        for (column, by_value) in self.indexes.iter_mut() {
            let Some(value) = column.of(&data.data) else {
                continue;
            };
            if let Some(ids) = by_value.get_mut(&*value) {
                ids.remove(&id);
                if ids.is_empty() {
                    by_value.remove(&*value);
                }
            }
        }
    }

    /// Whether the frame holds no rows.
    #[cfg(feature = "internals")]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// How many rows the frame holds.
    #[cfg(feature = "internals")]
    pub fn len(&self) -> usize {
        self.rows.len()
    }
}

impl DataFrameKey {
    /// Builds a row identity from `(primary-key column, value)` pairs.
    #[cfg(feature = "internals")]
    pub fn new(pkey_value: impl IntoIterator<Item = (impl Into<ColumnName>, Value)>) -> Self {
        DataFrameKey::from(
            pkey_value
                .into_iter()
                .map(|(column, value)| (column.into(), value))
                .collect::<HashMap<_, _>>(),
        )
    }
}

impl DataFrameOperation {
    /// The identity of the row this operation touches.
    pub fn key(&self) -> &DataFrameKey {
        match self {
            DataFrameOperation::Add(key, _) => key,
            DataFrameOperation::Delete(key, _) => key,
        }
    }

    /// The image this operation carries, the new one for an add and the removed one for a delete.
    pub fn row(&self) -> &DataFrameRow {
        match self {
            DataFrameOperation::Add(_, row) => row,
            DataFrameOperation::Delete(_, row) => row,
        }
    }
}
