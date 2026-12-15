//! One exact version of a watched query's rows by key, and the changes between two versions.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use super::key::Key;
use super::merge::Net;
use crate::cache::rows::CachedColumn;
use crate::compose::Values;
use crate::model::{Position, Value};

/// One row of a view, shared with the version it came from rather than copied.
#[derive(Debug, Clone)]
pub(crate) struct RowRef {
    rows: Values,
    index: usize,
}

impl RowRef {
    /// The row's values in the statement's column order.
    pub(crate) fn values(&self) -> &[Value] {
        self.rows.get(self.index).map_or(&[], |row| row)
    }

    #[cfg(test)]
    pub(crate) fn test(rows: Values, index: usize) -> RowRef {
        RowRef { rows, index }
    }

    /// Whether two rows hold the same values.
    pub(crate) fn same(&self, other: &RowRef) -> bool {
        (Arc::ptr_eq(&self.rows, &other.rows) && self.index == other.index)
            || self.values() == other.values()
    }
}

/// A watched query's rows at one position, by key and in the statement's order.
#[derive(Debug, Clone)]
pub(crate) struct View {
    pub columns: Arc<[CachedColumn]>,
    rows: Values,
    window: Range<usize>,
    /// The key of each row of `window`, in order.
    keys: Box<[Key]>,
    index: HashMap<Key, usize>,
    /// What the rows, keys and index weigh.
    bytes: usize,
}

impl View {
    /// The view of `window` of `rows` weighing `rows_bytes`, keyed by `keys`, refused when two rows share a key.
    pub(crate) fn new(
        columns: Arc<[CachedColumn]>,
        rows: Values,
        window: Range<usize>,
        keys: Vec<Key>,
        rows_bytes: usize,
    ) -> Result<View, String> {
        assert!(window.end <= rows.len(), "the window lies inside the rows");
        assert_eq!(keys.len(), window.len(), "one key per row of the window");
        let mut index = HashMap::with_capacity(keys.len());
        for (offset, key) in keys.iter().enumerate() {
            if index.insert(key.clone(), window.start + offset).is_some() {
                return Err(format!("two rows of the view share the key {key}"));
            }
        }
        // Each key is held twice, in order and in the index, behind one shared allocation.
        let key_bytes = keys
            .iter()
            .map(|key| key.as_bytes().len() + 2 * std::mem::size_of::<Key>() + 16)
            .fold(0, usize::saturating_add);
        Ok(View {
            columns,
            rows,
            window,
            keys: keys.into_boxed_slice(),
            index,
            bytes: rows_bytes.saturating_add(key_bytes),
        })
    }

    /// What the view weighs in the memory budget.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// How many rows the view holds.
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    /// The row under `key`.
    pub(crate) fn get(&self, key: &Key) -> Option<RowRef> {
        self.index.get(key).map(|&index| RowRef {
            rows: self.rows.clone(),
            index,
        })
    }

    /// Every row with its key, in the statement's order.
    pub(crate) fn ordered(&self) -> impl Iterator<Item = (Key, RowRef)> + '_ {
        self.keys
            .iter()
            .zip(self.window.clone())
            .map(|(key, index)| {
                let row = RowRef {
                    rows: self.rows.clone(),
                    index,
                };
                (key.clone(), row)
            })
    }

    /// What changed from this view to `newer`, every change taking effect `at`.
    pub(crate) fn diff(&self, newer: &View, at: Position) -> Vec<(Key, Net)> {
        let mut changes = Vec::new();
        for (key, new) in newer.ordered() {
            match self.get(&key) {
                None => changes.push((key, Net::Entered { at, new })),
                Some(old) if !old.same(&new) => changes.push((key, Net::Changed { at, old, new })),
                Some(_) => {}
            }
        }
        for (key, old) in self.ordered() {
            if newer.get(&key).is_none() {
                changes.push((key, Net::Left { at, old }));
            }
        }
        debug_assert!(changes.len() <= self.len() + newer.len());
        changes
    }
}

#[cfg(test)]
#[path = "view_tests.rs"]
mod tests;
