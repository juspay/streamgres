//! The catalog read from the database: every table of the chosen schemas with a primary key, `public` tables bare and others as `schema.table`.

use std::collections::BTreeMap;

use super::connections::{self, RawRows, Session};

use super::StorageError;
use crate::model::{Catalog, Collation, DbColumn, DbTable, ValueType};

/// What the load left out and why, one line per table or column.
pub type Notes = Vec<String>;

/// Each table's column names, type OIDs and type modifiers as the change feed describes them, by schema and name.
pub type Shapes = std::collections::HashMap<(String, String), Vec<(String, i32, i32)>>;

/// Read column names, type OIDs and type modifiers of every table in `schemas`, in feed order.
pub async fn load_shapes<C: Session + ?Sized>(
    client: &mut C,
    schemas: &[String],
) -> Result<Shapes, StorageError> {
    let rows = client
        .query(
            "SELECT n.nspname::text, c.relname::text, a.attname::text, a.atttypid::int8, a.atttypmod::int8
             FROM pg_catalog.pg_attribute a
             JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = ANY($1) AND c.relkind IN ('r', 'p') AND c.relpersistence = 'p'
               AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
             ORDER BY n.nspname, c.relname, a.attnum",
            &[connections::text_array(schemas)],
        )
        .await
        .map_err(StorageError::from)?;
    let mut shapes = Shapes::new();
    for row in 0..rows.rows.len() {
        let text = |column: usize| -> Result<String, StorageError> {
            rows.text(row, column)
                .map_err(StorageError)?
                .ok_or_else(|| StorageError(format!("a shape row has no column {column}")))
        };
        let oid = rows
            .int(row, 3)
            .map_err(StorageError)?
            // The feed sends an OID as a signed 32-bit number, so keep the same bits.
            .map_or(0, |oid| oid as u32 as i32);
        let type_modifier = rows.int(row, 4).map_err(StorageError)?.unwrap_or(-1) as i32;
        shapes
            .entry((text(0)?, text(1)?))
            .or_default()
            .push((text(2)?, oid, type_modifier));
    }
    Ok(shapes)
}

/// Read the catalog of `schemas` through `client`.
#[allow(clippy::too_many_lines)]
pub async fn load_catalog<C: Session + ?Sized>(
    client: &mut C,
    schemas: &[String],
) -> Result<(Catalog, Notes), StorageError> {
    let schemas_bind = [connections::text_array(schemas)];
    let columns = client
        .query(
            "SELECT c.table_schema, c.table_name, c.column_name, c.data_type, c.udt_name,
                    COALESCE(NULLIF(ty.typbasetype, 0), ty.oid)::int8 AS type_oid,
                    base.typtype::text AS type_class,
                    coll.collname::text AS collation,
                    COALESCE(coll.collisdeterministic, true) AS deterministic,
                    base.typelem::int8 AS element_oid,
                    rel.relpersistence::text AS persistence
             FROM information_schema.columns c
             JOIN information_schema.tables t
               ON t.table_schema = c.table_schema AND t.table_name = c.table_name
             JOIN pg_namespace ns ON ns.nspname = c.table_schema
             JOIN pg_class rel ON rel.relnamespace = ns.oid AND rel.relname = c.table_name
             JOIN pg_attribute att ON att.attrelid = rel.oid AND att.attname = c.column_name
             JOIN pg_type ty ON ty.oid = att.atttypid
             JOIN pg_type base ON base.oid = COALESCE(NULLIF(ty.typbasetype, 0), ty.oid)
             LEFT JOIN pg_collation coll ON coll.oid = att.attcollation
             WHERE t.table_type = 'BASE TABLE' AND c.table_schema = ANY($1)
             ORDER BY c.table_schema, c.table_name, c.ordinal_position",
            &schemas_bind,
        )
        .await
        .map_err(StorageError::from)?;
    let keys = client
        .query(
            "SELECT tc.table_schema, tc.table_name, kcu.column_name
             FROM information_schema.table_constraints tc
             JOIN information_schema.key_column_usage kcu
               ON kcu.constraint_name = tc.constraint_name
              AND kcu.constraint_schema = tc.constraint_schema
              AND kcu.table_name = tc.table_name
             JOIN pg_catalog.pg_namespace n ON n.nspname = tc.table_schema
             JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = tc.table_name
             JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary
             WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = ANY($1)
               AND (i.indimmediate OR c.relreplident <> 'd')
             ORDER BY tc.table_schema, tc.table_name, kcu.ordinal_position",
            &schemas_bind,
        )
        .await
        .map_err(StorageError::from)?;
    let identities = client
        .query(
            "SELECT n.nspname::text, c.relname::text, a.attname::text
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisreplident
             JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
             WHERE n.nspname = ANY($1) AND c.relreplident = 'i'",
            &schemas_bind,
        )
        .await
        .map_err(StorageError::from)?;
    let text = |rows: &RawRows, row: usize, column: usize| -> Result<String, StorageError> {
        rows.text(row, column)
            .map_err(StorageError)?
            .ok_or_else(|| StorageError(format!("a catalog row has no column {column}")))
    };
    let mut pkeys: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for row in 0..keys.rows.len() {
        let schema = text(&keys, row, 0)?;
        let table = text(&keys, row, 1)?;
        let column = text(&keys, row, 2)?;
        pkeys.entry((schema, table)).or_default().push(column);
    }
    let mut identity_columns: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    for row in 0..identities.rows.len() {
        identity_columns
            .entry((text(&identities, row, 0)?, text(&identities, row, 1)?))
            .or_default()
            .push(text(&identities, row, 2)?);
    }
    let mut incomplete_identities = std::collections::BTreeSet::new();
    for (table, pkey) in &pkeys {
        if identity_columns.get(table).is_some_and(|identity| {
            pkey.iter().any(|column| !identity.contains(column))
        }) {
            incomplete_identities.insert(table.clone());
        }
    }
    let default_collation = database_collation(client).await?;
    let mut declared: BTreeMap<(String, String), Vec<DbColumn>> = BTreeMap::new();
    let mut notes = Vec::new();
    let mut unlogged = std::collections::BTreeSet::new();
    for row in 0..columns.rows.len() {
        let schema = text(&columns, row, 0)?;
        let table = text(&columns, row, 1)?;
        // Postgres never publishes an unlogged table, so the feed could never keep it current.
        if text(&columns, row, 10)? != "p" {
            unlogged.insert(format!("{schema}.{table}: unlogged, so never published; left out"));
            continue;
        }
        if incomplete_identities.contains(&(schema.clone(), table.clone())) {
            continue;
        }
        let column = text(&columns, row, 2)?;
        let data_type = text(&columns, row, 3)?;
        let udt_name = text(&columns, row, 4)?;
        let int = |index: usize| -> Result<u32, StorageError> {
            Ok(columns
                .int(row, index)
                .map_err(StorageError)?
                .and_then(|oid| u32::try_from(oid).ok())
                .unwrap_or(0))
        };
        match value_type(&data_type, &udt_name) {
            Some(r#type) => {
                let type_oid = int(5)?;
                let class = text(&columns, row, 6)?;
                let element_oid = int(9)?;
                let mut column = DbColumn::new(column, r#type)
                    .with_type_oid(type_oid)
                    .with_element_oid(element_oid);
                if class == "e" {
                    column = column.with_enum_type();
                }
                if let Some(name) = columns.text(row, 7).map_err(StorageError)? {
                    let name = if name == "default" {
                        default_collation.clone()
                    } else {
                        name
                    };
                    column = column.with_collation(Collation {
                        name,
                        deterministic: columns.bool(row, 8).map_err(StorageError)?.unwrap_or(true),
                    });
                }
                declared.entry((schema, table)).or_default().push(column)
            }
            None => notes.push(format!(
                "{}.{}.{}: {} is not carried",
                schema, table, column, data_type
            )),
        }
    }
    notes.extend(unlogged);
    notes.extend(incomplete_identities.into_iter().map(|(schema, table)| {
        format!("{schema}.{table}: REPLICA IDENTITY index does not contain every primary key column; left out")
    }));
    let mut tables = Vec::new();
    for ((schema, table), columns) in declared {
        let Some(pkey) = pkeys.get(&(schema.clone(), table.clone())) else {
            notes.push(format!("{schema}.{table}: no primary key, left out"));
            continue;
        };
        if pkey
            .iter()
            .any(|key| !columns.iter().any(|column| column.name == key.as_str()))
        {
            notes.push(format!(
                "{schema}.{table}: a key column has an uncarried type, left out"
            ));
            continue;
        }
        tables.push(DbTable::new(
            table_name(&schema, &table),
            pkey.iter().map(String::as_str),
            columns,
        ));
    }
    Ok((Catalog::new(tables), notes))
}

/// The collation `default` stands for in this database, prefixed `icu:` for an ICU locale.
async fn database_collation<C: Session + ?Sized>(client: &mut C) -> Result<String, StorageError> {
    let version = client
        .query("SELECT current_setting('server_version_num')::int4", &[])
        .await
        .map_err(StorageError::from)?
        .int(0, 0)
        .map_err(StorageError)?
        .unwrap_or(0);
    let sql = match version {
        170_000.. => {
            "SELECT datcollate::text, datlocprovider::text, COALESCE(datlocale, '')::text
             FROM pg_database WHERE datname = current_database()"
        }
        150_000.. => {
            "SELECT datcollate::text, datlocprovider::text, COALESCE(daticulocale, '')::text
             FROM pg_database WHERE datname = current_database()"
        }
        _ => {
            "SELECT datcollate::text, 'c'::text, ''::text
             FROM pg_database WHERE datname = current_database()"
        }
    };
    let row = client.query(sql, &[]).await.map_err(StorageError::from)?;
    let field = |column: usize| -> Result<String, StorageError> {
        Ok(row.text(0, column).map_err(StorageError)?.unwrap_or_default())
    };
    let (libc, provider, locale) = (field(0)?, field(1)?, field(2)?);
    Ok(match provider.as_str() {
        "i" => format!("icu:{locale}"),
        "b" => locale,
        _ => libc,
    })
}

/// A table's catalog name, bare in `public` and schema-qualified elsewhere.
pub fn table_name(schema: &str, table: &str) -> String {
    if schema == "public" {
        table.to_owned()
    } else {
        format!("{schema}.{table}")
    }
}

/// The engine's type for a Postgres column, or `None` for one it cannot carry.
pub fn value_type(data_type: &str, udt_name: &str) -> Option<ValueType> {
    match data_type {
        "ARRAY" => {
            let element = udt_name.strip_prefix('_').unwrap_or(udt_name);
            Some(ValueType::List(Box::new(
                scalar_type(element).unwrap_or(ValueType::String),
            )))
        }
        "USER-DEFINED" => Some(scalar_type(udt_name).unwrap_or(ValueType::String)),
        other => scalar_type(other).or_else(|| scalar_type(udt_name)),
    }
}

/// The engine's type for a scalar Postgres type name, or `None` for one it cannot carry.
pub fn scalar_type(name: &str) -> Option<ValueType> {
    let name = name.to_ascii_lowercase();
    let name = name.split('(').next().unwrap_or("").trim();
    Some(match name {
        "smallint" | "integer" | "bigint" | "int2" | "int4" | "int8" | "serial" | "bigserial"
        | "smallserial" | "oid" => ValueType::Int,
        "numeric" | "decimal" => ValueType::Numeric,
        "real" | "double precision" | "float4" | "float8" | "money" => ValueType::Float,
        "boolean" | "bool" => ValueType::Bool,
        "json" | "jsonb" => ValueType::Json,
        "timestamp without time zone" | "timestamp with time zone" | "timestamp" | "timestamptz" => {
            ValueType::Timestamp
        }
        "date" => ValueType::Day,
        "time without time zone" | "time" => ValueType::Time,
        "text"
        | "character varying"
        | "character"
        | "varchar"
        | "bpchar"
        | "char"
        | "uuid"
        | "citext"
        | "name"
        | "time with time zone"
        | "timetz"
        | "interval"
        | "inet"
        | "cidr"
        | "macaddr"
        | "xml"
        | "tsvector" => ValueType::String,
        "bytea" => return None,
        _ => return None,
    })
}
