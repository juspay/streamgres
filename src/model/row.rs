//! A row as one allocation of values over its table's shared column layout, about a tenth of a map per row.

use std::collections::HashMap;
use std::fmt;
use std::ops::Index;
use std::sync::Arc;


use super::ids::IdMap;
use super::schema::ColumnName;
use super::value::Value;

/// A table's column layout, built once and shared by every row, with `partial` marking an image the feed left columns out of.
#[derive(Debug)]
pub struct RowSchema {
    names: Box<[ColumnName]>,
    positions: IdMap<ColumnName, u16>,
    partial: bool,
}

impl RowSchema {
    /// A layout over `names` in that order, a repeated name keeping its first position.
    pub fn new(names: impl IntoIterator<Item = ColumnName>) -> Arc<Self> {
        Self::build(names, false)
    }

    /// [`RowSchema::new`], marked partial or not.
    fn build(names: impl IntoIterator<Item = ColumnName>, partial: bool) -> Arc<Self> {
        let names: Box<[ColumnName]> = names.into_iter().collect();
        let mut positions = IdMap::with_capacity_and_hasher(names.len(), Default::default());
        for (index, name) in names.iter().enumerate() {
            positions.entry(name.clone()).or_insert(index as u16);
        }
        Arc::new(RowSchema {
            names,
            positions,
            partial,
        })
    }

    /// The position of `column`, if the schema has it.
    pub fn position(&self, column: &str) -> Option<usize> {
        self.positions.get(column).map(|index| *index as usize)
    }

    /// The column names in storage order.
    pub fn names(&self) -> &[ColumnName] {
        &self.names
    }

    /// How many columns.
    pub fn len(&self) -> usize {
        self.names.len()
    }

    /// Whether the schema has no columns.
    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }
}

/// One row's values under a shared schema.
#[derive(Clone)]
pub struct RowData {
    schema: Arc<RowSchema>,
    values: Box<[Value]>,
}

impl PartialEq for RowSchema {
    /// The same columns in the same order.
    fn eq(&self, other: &Self) -> bool {
        self.names == other.names
    }
}

impl Eq for RowSchema {}

impl RowData {
    /// A row over `schema`, missing trailing values `NULL` and extra ones dropped.
    pub fn with_schema(schema: Arc<RowSchema>, values: Vec<Value>) -> Self {
        let mut values = values;
        values.resize(schema.len(), Value::Null);
        RowData {
            schema,
            values: values.into_boxed_slice(),
        }
    }

    /// A row the feed left large unchanged columns out of, marked so its holder knows it is not whole.
    pub fn partial(map: HashMap<ColumnName, Value>) -> Self {
        Self::laid_out(map, true)
    }

    /// Whether the row lacks columns its table has, because the feed left them out.
    pub fn is_partial(&self) -> bool {
        self.schema.partial
    }

    /// Lays `map` out over a schema of its own in name order.
    fn laid_out(map: HashMap<ColumnName, Value>, partial: bool) -> Self {
        let mut pairs: Vec<(ColumnName, Value)> = map.into_iter().collect();
        pairs.sort_by(|a, b| a.0.as_str().cmp(b.0.as_str()));
        let schema = RowSchema::build(pairs.iter().map(|(column, _)| column.clone()), partial);
        RowData {
            schema,
            values: pairs.into_iter().map(|(_, value)| value).collect(),
        }
    }

    /// The row's schema.
    pub fn schema(&self) -> &Arc<RowSchema> {
        &self.schema
    }

    /// The value of `column`, if the row has the column.
    pub fn get<Q: AsRef<str> + ?Sized>(&self, column: &Q) -> Option<&Value> {
        self.schema
            .position(column.as_ref())
            .map(|index| &self.values[index])
    }

    /// Whether the row has `column`.
    pub fn contains_key<Q: AsRef<str> + ?Sized>(&self, column: &Q) -> bool {
        self.schema.position(column.as_ref()).is_some()
    }

    /// The columns and values, in schema order.
    pub fn iter(&self) -> impl Iterator<Item = (&ColumnName, &Value)> {
        self.schema.names.iter().zip(self.values.iter())
    }

    /// The column names, in schema order.
    pub fn keys(&self) -> impl Iterator<Item = &ColumnName> {
        self.schema.names.iter()
    }

    /// The values, in schema order.
    pub fn values(&self) -> impl Iterator<Item = &Value> {
        self.values.iter()
    }

    /// How many columns.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the row has no columns.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }


    /// The row as an owned map, for the few places that build a new row from an old one.
    pub fn to_map(&self) -> HashMap<ColumnName, Value> {
        self.iter()
            .map(|(column, value)| (column.clone(), value.clone()))
            .collect()
    }
}

impl From<HashMap<ColumnName, Value>> for RowData {
    /// A row over a schema of its own in name order, so equal maps make equal rows.
    fn from(map: HashMap<ColumnName, Value>) -> Self {
        Self::laid_out(map, false)
    }
}

impl PartialEq for RowData {
    /// Equal as maps, whatever order the two schemas keep.
    fn eq(&self, other: &Self) -> bool {
        if Arc::ptr_eq(&self.schema, &other.schema) {
            return self.values == other.values;
        }
        self.len() == other.len()
            && self
                .iter()
                .all(|(column, value)| other.get(column) == Some(value))
    }
}

impl<Q: AsRef<str> + ?Sized> Index<&Q> for RowData {
    type Output = Value;

    /// The value of a column the row has.
    fn index(&self, column: &Q) -> &Value {
        self.get(column)
            .unwrap_or_else(|| panic!("no column `{}` in the row", column.as_ref()))
    }
}

impl fmt::Debug for RowData {
    /// As a map.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}
