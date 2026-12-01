//! The client's schema judged against the server's catalog, as zero-cache
//! judges it (`checkClientSchema`): a client is served only when every
//! table it names is one the server carries, every column it names exists
//! there, each of those columns reaches it as the type it declares, and
//! the primary key it declares is the one the server identifies rows by.
//! Anything else is a client built for another database, and it is told
//! so with `SchemaVersionNotSupported`, on which a Zero client reloads for
//! a build that fits. What the server has beyond the client's schema is no
//! mismatch: rows go out whole and a client ignores a column it does not
//! know, as with zero-cache.
//!
//! Two places differ from zero-cache, both because the judgment is about
//! what this server can serve. zero-cache accepts any non-null unique
//! index as the client's primary key and keys its row patches by it; this
//! server keys every `del` by the table's own primary key, so that is the
//! only key it accepts. And a column of a type zero-cache cannot carry but
//! this server sends as text (`interval`, `xml`) is served to a client
//! that declares it a string.

use serde_json::Value as Json;

use super::protocol::ClientSchema;
use crate::model::{Catalog, ValueType};

/// The error kind of the Zero protocol for a client schema the server
/// cannot serve.
pub const KIND: &str = "SchemaVersionNotSupported";

/// The type a Zero client sees for a column the catalog declares so:
/// times travel as epoch milliseconds, lists and maps as JSON.
pub fn client_type(declared: &ValueType) -> &'static str {
    match declared {
        ValueType::String => "string",
        ValueType::Int
        | ValueType::Float
        | ValueType::Date
        | ValueType::Datetime
        | ValueType::Timestamp => "number",
        ValueType::Bool => "boolean",
        ValueType::Json | ValueType::List(_) | ValueType::Map(_, _) => "json",
    }
}

/// Everything in `schema` this server cannot serve as the client expects,
/// one line each, tables and columns in name order; empty when the client
/// can be served.
pub fn mismatches(catalog: &Catalog, schema: &ClientSchema) -> Vec<String> {
    let mut found = Vec::new();
    let mut tables: Vec<_> = schema.tables.iter().collect();
    tables.sort_by_key(|(name, _)| *name);
    for (name, spec) in tables {
        let Some(table) = catalog.table(name) else {
            found.push(format!(
                "The \"{name}\" table does not exist on the server, or has no primary key \
                 and cannot be synced."
            ));
            continue;
        };
        let mut columns: Vec<_> = spec.columns.iter().collect();
        columns.sort_by_key(|(name, _)| *name);
        for (column, declared) in columns {
            let Some(known) = table.column(column) else {
                found.push(format!(
                    "The \"{name}\".\"{column}\" column does not exist on the server, or is \
                     of a type that cannot be synced."
                ));
                continue;
            };
            let wanted = declared.get("type").and_then(Json::as_str).unwrap_or("");
            let served = client_type(&known.r#type);
            if wanted != served {
                found.push(format!(
                    "The \"{name}\".\"{column}\" column's upstream type \"{served}\" does \
                     not match the client type \"{wanted}\"."
                ));
            }
        }
        if spec.primary_key.is_empty() {
            found.push(format!(
                "The \"{name}\" table's client schema does not specify a primary key."
            ));
            continue;
        }
        let mut wanted: Vec<&str> = spec.primary_key.iter().map(String::as_str).collect();
        let mut served: Vec<&str> = table.pkey.iter().map(|column| column.as_str()).collect();
        wanted.sort_unstable();
        wanted.dedup();
        served.sort_unstable();
        if wanted != served {
            found.push(format!(
                "The \"{name}\" table's primaryKey <{}> is not the key the server \
                 identifies its rows by, <{}>.",
                spec.primary_key.join(","),
                served.join(",")
            ));
        }
    }
    found
}
