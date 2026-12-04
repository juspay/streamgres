//! The catalog as the running server holds it: one handle, read by every
//! thread, whose content is replaced whole when a migration adds a table
//! or a column. A reader loads a snapshot for the duration of one
//! operation (one translation, one read, one flush of pokes) and never
//! sees a half-written catalog; the writer builds the next catalog from
//! the current one and swaps it in. The [`Catalog`] itself stays what it
//! is in the model, an immutable set of tables: the next one is one table
//! more or one column wider.

use std::sync::Arc;

use arc_swap::ArcSwap;

use crate::model::{Catalog, DbColumn, DbTable};

/// The catalog every thread reads through, replaced whole by the feed
/// when the schema grows.
pub struct CatalogHandle {
    current: ArcSwap<Catalog>,
}

impl CatalogHandle {
    /// A handle holding `catalog`.
    pub fn new(catalog: Catalog) -> Self {
        CatalogHandle {
            current: ArcSwap::from_pointee(catalog),
        }
    }

    /// A handle holding a catalog already shared.
    pub fn from_arc(catalog: Arc<Catalog>) -> Self {
        CatalogHandle {
            current: ArcSwap::new(catalog),
        }
    }

    /// The catalog as of now, to keep for one operation.
    pub fn load(&self) -> Arc<Catalog> {
        self.current.load_full()
    }

    /// Whether `catalog` is the one held right now (the same allocation).
    pub fn holds(&self, catalog: &Arc<Catalog>) -> bool {
        Arc::ptr_eq(&self.current.load(), catalog)
    }

    /// Invalidate library admission even when DDL leaves the row shape unchanged.
    pub(crate) fn invalidate_admission(&self) {
        self.current.rcu(|catalog| Arc::new((**catalog).clone()));
    }

    /// Make `catalog` the one every reader loads from now on.
    pub fn swap(&self, catalog: Arc<Catalog>) {
        self.current.store(catalog);
    }
}

/// `catalog` with `table` in it, replacing a table of the same name.
pub fn with_table(catalog: &Catalog, table: DbTable) -> Catalog {
    let name = table.name.clone();
    Catalog::new(
        catalog
            .tables()
            .filter(|held| held.name != name)
            .cloned()
            .chain(std::iter::once(table)),
    )
}

/// `table` with `column` added: the same name and key, one column more.
/// The columns it had keep everything known of them (their source types,
/// collations) and their declared order.
pub fn with_column(table: &DbTable, column: DbColumn) -> DbTable {
    let mut columns: Vec<DbColumn> = table
        .declared()
        .iter()
        .filter_map(|name| table.column(name.as_str()).cloned())
        .collect();
    columns.push(DbColumn::new(column.name, column.r#type));
    DbTable::new(table.name.clone(), table.pkey.iter().cloned(), columns)
}
