//! The catalog of tables and columns, the one place schema lives, so no two parts of the engine can disagree about a table.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use super::row::{RowData, RowSchema};

use super::value::{Value, ValueType};

/// A table's name as its own type, shared by reference count.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableName(Arc<str>);

impl TableName {
    /// The name as a borrowed string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for TableName {
    /// Wraps a borrowed name.
    fn from(name: &str) -> Self {
        TableName(Arc::from(name))
    }
}

impl From<String> for TableName {
    /// Wraps an owned name.
    fn from(name: String) -> Self {
        TableName(Arc::from(name))
    }
}

impl std::borrow::Borrow<str> for TableName {
    /// Lets maps keyed by [`TableName`] be queried with a plain `&str`.
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl PartialEq<str> for TableName {
    /// Compares against a bare string name.
    fn eq(&self, other: &str) -> bool {
        &*self.0 == other
    }
}

impl PartialEq<&str> for TableName {
    /// Compares against a bare string name.
    fn eq(&self, other: &&str) -> bool {
        &*self.0 == *other
    }
}

impl std::fmt::Display for TableName {
    /// Renders as the bare name, honoring width/alignment format flags.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(&self.0)
    }
}

/// A column's name as its own type, shared by reference count; a composite name stands for the several columns of one join key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ColumnName(Arc<str>);

/// The byte that joins a composite name's parts, which no identifier holds.
const PART_SEPARATOR: char = '\0';

impl ColumnName {
    /// The name as a borrowed string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The name standing for `parts`, or the one part's own name when there is only one.
    pub fn composite<I>(parts: I) -> ColumnName
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let parts: Vec<I::Item> = parts.into_iter().collect();
        debug_assert!(
            !parts.is_empty(),
            "a composite key needs at least one column"
        );
        if parts.len() == 1 {
            return ColumnName::from(parts[0].as_ref());
        }
        let mut name = String::new();
        for part in &parts {
            name.push(PART_SEPARATOR);
            name.push_str(part.as_ref());
        }
        ColumnName(Arc::from(name))
    }

    /// Whether the name stands for several columns.
    pub fn is_composite(&self) -> bool {
        self.0.starts_with(PART_SEPARATOR)
    }

    /// The columns the name stands for, one for a plain name.
    pub fn parts(&self) -> impl Iterator<Item = &str> {
        self.0
            .strip_prefix(PART_SEPARATOR)
            .unwrap_or(&self.0)
            .split(PART_SEPARATOR)
    }

    /// The row's value under this name; a composite is a list of equality keys, and `None` when any part is `NULL`, which joins nothing.
    pub fn of<'r>(&self, row: &'r RowData) -> Option<Cow<'r, Value>> {
        if !self.is_composite() {
            return row.get(self).map(Cow::Borrowed);
        }
        let mut components = Vec::with_capacity(2);
        for part in self.parts() {
            components.push(row.get(part)?.equality_key()?);
        }
        Some(Cow::Owned(Value::List(components)))
    }
}

impl From<&str> for ColumnName {
    /// Wraps a borrowed name.
    fn from(name: &str) -> Self {
        ColumnName(Arc::from(name))
    }
}

impl From<String> for ColumnName {
    /// Wraps an owned name.
    fn from(name: String) -> Self {
        ColumnName(Arc::from(name))
    }
}

impl AsRef<str> for ColumnName {
    /// The name as a string slice.
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::borrow::Borrow<str> for ColumnName {
    /// Lets maps keyed by [`ColumnName`] be queried with a plain `&str`.
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl PartialEq<str> for ColumnName {
    /// Compares against a bare string name.
    fn eq(&self, other: &str) -> bool {
        &*self.0 == other
    }
}

impl PartialEq<&str> for ColumnName {
    /// Compares against a bare string name.
    fn eq(&self, other: &&str) -> bool {
        &*self.0 == *other
    }
}

impl std::fmt::Display for ColumnName {
    /// Renders the bare name, or a composite's parts in parentheses.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.is_composite() {
            let parts: Vec<&str> = self.parts().collect();
            return f.pad(&format!("({})", parts.join(",")));
        }
        f.pad(&self.0)
    }
}

/// A column, its owning table stamped by [`DbTable::new`] so the two never disagree.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DbColumn {
    pub table: TableName,
    pub name: ColumnName,
    pub r#type: ValueType,
    /// The OID of the column's type at the source, its base type for a domain, and zero when declared by hand.
    pub type_oid: u32,
    /// The OID of an array column's element type, zero otherwise or when unknown.
    pub element_oid: u32,
    /// How the source compares the column's text, for a collatable type.
    pub collation: Option<Collation>,
    /// Whether the column's type is an enum, whose values are its labels in text and binary alike.
    pub enum_type: bool,
}

/// A text column's collation as the source resolves it, and whether differently spelled texts can compare equal under it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Collation {
    pub name: String,
    pub deterministic: bool,
}

impl Collation {
    /// Whether texts order by their bytes as the engine orders them.
    pub fn orders_bytewise(&self) -> bool {
        self.deterministic
            && matches!(
                self.name.as_str(),
                "C" | "POSIX" | "ucs_basic" | "pg_c_utf8" | "C.UTF-8" | "C.utf8"
            )
    }
}

/// A table: its columns by name and its primary key, kept consistent by [`DbTable::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbTable {
    pub name: TableName,
    pub pkey: Vec<ColumnName>,
    pub columns: HashMap<ColumnName, DbColumn>,
    /// The column names in declared order, the order of `SELECT *`.
    declared: Vec<ColumnName>,
    /// The layout every row of this table shares, key columns first and the rest by name.
    row_schema: Arc<RowSchema>,
    /// The layout of the table's keys: the key columns, in order.
    key_schema: Arc<RowSchema>,
}


/// The table schemas by name, which everything resolves against instead of keeping copies.
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    tables: HashMap<TableName, DbTable>,
}

impl Catalog {
    /// Build a catalog from table definitions, indexed by table name.
    pub fn new(tables: impl IntoIterator<Item = DbTable>) -> Self {
        Catalog {
            tables: tables
                .into_iter()
                .map(|table| (table.name.clone(), table))
                .collect(),
        }
    }

    /// The schema of table `name`, if the catalog contains it.
    pub fn table(&self, name: &str) -> Option<&DbTable> {
        self.tables.get(name)
    }

    /// Every table, in no particular order.
    pub fn tables(&self) -> impl Iterator<Item = &DbTable> {
        self.tables.values()
    }
}

impl DbColumn {
    /// An unqualified column definition; [`DbTable::new`] fills in `table`.
    pub fn new(name: impl Into<ColumnName>, r#type: ValueType) -> Self {
        DbColumn {
            table: TableName::from(""),
            name: name.into(),
            r#type,
            type_oid: 0,
            element_oid: 0,
            collation: None,
            enum_type: false,
        }
    }

    /// This column with its array element type's OID.
    pub fn with_element_oid(mut self, element_oid: u32) -> Self {
        self.element_oid = element_oid;
        self
    }

    /// This column with the collation its text compares under.
    pub fn with_collation(mut self, collation: Collation) -> Self {
        self.collation = Some(collation);
        self
    }

    /// This column as one of an enum type.
    pub fn with_enum_type(mut self) -> Self {
        self.enum_type = true;
        self
    }

    /// This column with its source type's OID.
    pub fn with_type_oid(mut self, type_oid: u32) -> Self {
        self.type_oid = type_oid;
        self
    }
}

impl std::fmt::Display for DbTable {
    /// One log line: the table, its key, and every column with its type.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let key: Vec<&str> = self.pkey.iter().map(ColumnName::as_str).collect();
        write!(
            f,
            "`{}` key ({}), {} columns:",
            self.name,
            key.join(", "),
            self.columns.len()
        )?;
        for name in self.row_schema.names() {
            match self.columns.get(name) {
                Some(column) => write!(f, " {name} {:?}", column.r#type)?,
                None => write!(f, " {name}")?,
            }
        }
        Ok(())
    }
}

impl DbTable {
    /// The layout every row of this table shares, key columns first and the rest by name.
    pub fn row_schema(&self) -> &Arc<RowSchema> {
        &self.row_schema
    }

    /// The layout of this table's keys: the key columns, in order.
    pub fn key_schema(&self) -> &Arc<RowSchema> {
        &self.key_schema
    }

    /// Builds a table, panicking on a duplicate or unknown key column, since a broken schema is a programming error.
    pub fn new(
        name: impl Into<TableName>,
        pkey: impl IntoIterator<Item = impl Into<ColumnName>>,
        columns: Vec<DbColumn>,
    ) -> Self {
        let name = name.into();
        let pkey: Vec<ColumnName> = pkey.into_iter().map(Into::into).collect();

        let mut by_name: HashMap<ColumnName, DbColumn> = HashMap::with_capacity(columns.len());
        let declared: Vec<ColumnName> = columns.iter().map(|column| column.name.clone()).collect();
        for mut column in columns {
            column.table = name.clone();
            let column_name = column.name.clone();
            assert!(
                by_name.insert(column_name.clone(), column).is_none(),
                "table `{name}`: column `{column_name}` declared twice"
            );
        }
        for (index, key) in pkey.iter().enumerate() {
            assert!(
                by_name.contains_key(key),
                "table `{name}`: pkey column `{key}` is not in the column list"
            );
            assert!(
                !pkey[..index].contains(key),
                "table `{name}`: pkey column `{key}` declared twice"
            );
        }

        let mut rest: Vec<ColumnName> = by_name
            .keys()
            .filter(|column| !pkey.contains(column))
            .cloned()
            .collect();
        rest.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        let row_schema = RowSchema::new(pkey.iter().cloned().chain(rest));
        let key_schema = RowSchema::new(pkey.iter().cloned());
        DbTable {
            name,
            pkey,
            columns: by_name,
            declared,
            row_schema,
            key_schema,
        }
    }

    /// The column names in the order the table declares them.
    pub fn declared(&self) -> &[ColumnName] {
        &self.declared
    }

    /// The definition of column `name`, if the table declares it.
    pub fn column(&self, name: &str) -> Option<&DbColumn> {
        self.columns.get(name)
    }

    /// Is `name` one of the primary-key columns?
    #[cfg(feature = "internals")]
    pub fn is_pkey(&self, name: &str) -> bool {
        self.pkey.iter().any(|key| key == name)
    }

    /// The primary-key columns' definitions, in declaration order.
    pub fn pkey_columns(&self) -> impl Iterator<Item = &DbColumn> {
        self.pkey.iter().filter_map(|key| self.column(key.as_str()))
    }
}
