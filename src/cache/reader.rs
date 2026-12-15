//! Who is reading, as far as it changes an answer: tables a reader's connection resolves or may read otherwise than the engine are refused, and tables with row-level security are never kept.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Covers authorization changes that have no database-local DDL event.
const AUTHORIZATION_TTL: Duration = Duration::from_secs(5);

use crate::model::{Catalog, TableName};
use crate::sync::pg::sql::{quote_ident, quote_table};

/// The query that checks a reader's connection, run with its three arrays and handed to [`Reader::new`].
#[derive(Debug, Clone)]
pub struct ReaderCheck {
    pub sql: &'static str,
    /// Each table's catalog name.
    pub names: Vec<String>,
    /// Each table as a statement names it: bare in `public`.
    pub as_written: Vec<String>,
    /// Each table by its schema and name.
    pub qualified: Vec<String>,
    /// The catalog the check was made against.
    pub version: CatalogVersion,
}

/// One catalog the engine served by, held so no later catalog can take its place in memory.
#[derive(Debug, Clone)]
pub struct CatalogVersion(Arc<Catalog>);

impl CatalogVersion {
    pub(super) fn of(catalog: &Arc<Catalog>) -> Self {
        CatalogVersion(catalog.clone())
    }
}

impl PartialEq for CatalogVersion {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for CatalogVersion {}

impl std::hash::Hash for CatalogVersion {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

/// The tables whose name resolves elsewhere for the reader or that it may not read, with every function named in `pg_catalog` so the reader cannot shadow them.
const CHECK_SQL: &str =
    "SELECT COALESCE(pg_catalog.json_agg(t.name) FILTER (WHERE
           (pg_catalog.to_regclass(t.as_written) OPERATOR(pg_catalog.=) pg_catalog.to_regclass(t.qualified)) IS NOT TRUE
           OR NOT COALESCE(pg_catalog.has_table_privilege(pg_catalog.to_regclass(t.qualified), 'SELECT'), false)
           OR EXISTS (SELECT 1 FROM pg_catalog.pg_class AS r WHERE r.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass(t.qualified) AND r.relrowsecurity)), '[]'::pg_catalog.json)::pg_catalog.text AS excluded
FROM ROWS FROM (
    pg_catalog.unnest($1::pg_catalog.text[]),
    pg_catalog.unnest($2::pg_catalog.text[]),
    pg_catalog.unnest($3::pg_catalog.text[])
) AS t(name, as_written, qualified)";

impl ReaderCheck {
    pub(super) fn of(catalog: &Arc<Catalog>) -> Self {
        let mut names = Vec::new();
        let mut as_written = Vec::new();
        let mut qualified = Vec::new();
        for table in catalog.tables() {
            let name = table.name.as_str();
            let full = match name.split_once('.') {
                Some(_) => quote_table(name),
                None => format!("{}.{}", quote_ident("public"), quote_ident(name)),
            };
            names.push(name.to_owned());
            as_written.push(quote_table(name));
            qualified.push(full);
        }
        ReaderCheck {
            sql: CHECK_SQL,
            names,
            as_written,
            qualified,
            version: CatalogVersion::of(catalog),
        }
    }
}

/// A reader's connection as checked: the tables it would read otherwise than the engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reader {
    excluded: Option<HashSet<TableName>>,
    version: CatalogVersion,
    checked: Instant,
}

impl Reader {
    /// The reader described by the check's `excluded` column, where invalid input refuses every table rather than granting any.
    #[cfg(test)]
    pub fn new(excluded: &str, version: CatalogVersion) -> Self {
        Self::checked_at(excluded, version, Instant::now())
    }

    pub fn checked_at(excluded: &str, version: CatalogVersion, checked: Instant) -> Self {
        Reader {
            excluded: serde_json::from_str::<Vec<String>>(excluded)
                .ok()
                .map(|names| names.into_iter().map(TableName::from).collect()),
            version,
            checked,
        }
    }

    /// Whether this reader was checked against `version`.
    pub fn is_current(&self, version: &CatalogVersion) -> bool {
        self.version == *version && self.is_fresh()
    }

    pub(super) fn is_fresh(&self) -> bool {
        self.checked.elapsed() < AUTHORIZATION_TTL
    }

    /// Why this reader cannot be answered for `table`, if it cannot.
    pub(super) fn refuses(&self, table: &TableName) -> Option<String> {
        match &self.excluded {
            None => Some("the reader check returned an invalid table exclusion list".to_owned()),
            Some(excluded) => excluded.contains(table).then(|| {
                format!("`{table}` names another table for this reader, one it may not read, or has row-level security enabled")
            }),
        }
    }
}

#[cfg(test)]
#[path = "reader_tests.rs"]
mod tests;
