//! Diesel queries answered by an embedded [`Streamgres`], behind the `diesel` feature.
//!
//! [`LoadLive::load_live`] goes where `.load(&mut conn)` would on a
//! query an application wants kept in memory:
//!
//! ```ignore
//! use streamgres::diesel::LoadLive;
//!
//! let configs: Vec<MerchantConfig> = merchant_config::table
//!     .filter(merchant_config::merchant_id.eq(&merchant_id))
//!     .select(MerchantConfig::as_select())
//!     .load_live(&sg)
//!     .ttl(Duration::from_secs(300))
//!     .await?;
//! ```
//!
//! The query is rendered and its binds collected exactly as Diesel would
//! send them, and handed to [`Streamgres::load_live`]. The rows come
//! back in Postgres's binary format, from memory or, when allowed, from the
//! fallback's read of Postgres, and are read through the same `FromSql`
//! as a row from Postgres. It needs no connection of the application's:
//! the same call serves Diesel and `diesel-async` code alike.
//!
//! Synchronous Diesel code ends the same read with [`Load::wait`]
//! instead of `.await`: `query.load_live(&sg).wait()`. The thread
//! sleeps until the rows are here, as it would on `libpq`.
//!
//! What stays on Diesel: every write, every read inside a transaction
//! (the transaction's own writes and snapshot are on its connection, not
//! in Streamgres), and locking reads. A read here does not see a write
//! the application just made until the change feed brings it.
//!
//! Read errors keep their Diesel `QueryResult` shape. Streamgres maps
//! known SQLSTATE values to Diesel's corresponding database error kinds.
//! Other Streamgres failures, including timeouts and cancellations, are
//! boxed in `diesel::result::Error::QueryBuilderError` and can be
//! downcast to [`crate::Error`].

mod row;

use std::borrow::Cow;
use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::num::NonZeroU32;
use std::panic::Location;
use std::pin::Pin;

use ::diesel::deserialize::FromSqlRow;
use ::diesel::pg::{
    FailedToLookupTypeError, Pg, PgMetadataCacheKey, PgMetadataLookup, PgQueryBuilder,
    PgTypeMetadata,
};
use ::diesel::query_builder::bind_collector::RawBytesBindCollector;
use ::diesel::query_builder::{AsQuery, QueryBuilder, QueryFragment, QueryId};
use ::diesel::query_dsl::CompatibleType;
use ::diesel::result::{DatabaseErrorKind, Error, QueryResult};

use crate::cache::block_on;
use crate::{Error as StreamgresError, Rows, SessionError, Sql, Streamgres, Trace, Ttl};
use row::CachedRow;

/// Reading a Diesel query through Streamgres.
pub trait LoadLive: AsQuery + Sized {
    /// The rows `.load(conn)` would return, from memory once Streamgres keeps the query, and an `Error::Unsupported` for a query it never can.
    #[track_caller]
    fn load_live<'a, U>(self, lib: &'a Streamgres) -> Load<'a, Self::SqlType, U>
    where
        Self::Query: QueryFragment<Pg> + QueryId + Send + 'a,
        Self::SqlType: CompatibleType<U, Pg>,
        U: FromSqlRow<<Self::SqlType as CompatibleType<U, Pg>>::SqlType, Pg>,
    {
        let query = self.as_query();
        Load {
            lib,
            sql: prepare(query, lib),
            ttl: None,
            at: Location::caller(),
            types: PhantomData,
        }
    }

    /// Watches the query: await it for a [`crate::Changes`] stream of `U` rows, or [`spawn`](crate::OnChange::spawn) a handler on it; a row that no longer reads as `U` ends the subscription with [`crate::Error::SchemaChanged`].
    #[track_caller]
    fn on_change<'a, U>(self, lib: &'a Streamgres) -> crate::OnChange<'a, U>
    where
        Self::Query: QueryFragment<Pg> + QueryId + Send + 'a,
        Self::SqlType: CompatibleType<U, Pg>,
        U: FromSqlRow<<Self::SqlType as CompatibleType<U, Pg>>::SqlType, Pg> + 'static,
    {
        let sql = prepare(self.as_query(), lib);
        let sql = Box::pin(async move { sql.await.map_err(into_streamgres) });
        let read = std::sync::Arc::new(|row: crate::OwnedRow| {
            decode_one::<<Self::SqlType as CompatibleType<U, Pg>>::SqlType, U>(&row)
                .map_err(|error| error.to_string())
        });
        crate::OnChange::new(lib, sql, read, Location::caller())
    }
}

impl<T: AsQuery> LoadLive for T {}

/// A read of [`LoadLive::load_live`], awaited for its rows or finished with [`Load::wait`] in synchronous code.
#[must_use = "a read does nothing until it is awaited"]
pub struct Load<'a, ST, U> {
    lib: &'a Streamgres,
    sql: Pin<Box<dyn Future<Output = QueryResult<Sql>> + Send + 'a>>,
    ttl: Option<Ttl>,
    at: &'static Location<'static>,
    types: PhantomData<fn() -> (ST, U)>,
}

impl<'a, ST, U> Load<'a, ST, U> {
    /// Keeps the query this long after its last read instead of the default ttl.
    pub fn ttl(mut self, ttl: impl Into<Ttl>) -> Self {
        self.ttl = Some(ttl.into());
        self
    }

    /// The read with its [`Trace`]: who answered it, why memory did not if it did not, and how long it took; the trace comes back whether the read succeeded or not.
    pub fn with_trace(self) -> LoadWithTrace<'a, ST, U> {
        LoadWithTrace(self)
    }

    /// Blocks this thread for the rows, decoding them here so `U` need not be `Send`; async code, a `LocalSet` included, must `.await` instead.
    pub fn wait(self) -> QueryResult<Vec<U>>
    where
        ST: CompatibleType<U, Pg>,
        U: FromSqlRow<<ST as CompatibleType<U, Pg>>::SqlType, Pg>,
    {
        let Load {
            lib, sql, ttl, at, ..
        } = self;
        let rows = Self::core(lib, block_on(sql)?, ttl, at)
            .wait()
            .map_err(streamgres_error)?;
        decode::<<ST as CompatibleType<U, Pg>>::SqlType, U>(&rows)
    }

    /// The core read this one is.
    fn core(
        lib: &'a Streamgres,
        sql: Sql,
        ttl: Option<Ttl>,
        at: &'static Location<'static>,
    ) -> crate::LoadLive<'a> {
        let read = lib.load_live(sql).called_at(at);
        match ttl {
            Some(ttl) => read.ttl(ttl),
            None => read,
        }
    }
}

impl<'a, ST, U> IntoFuture for Load<'a, ST, U>
where
    ST: CompatibleType<U, Pg> + 'a,
    U: FromSqlRow<<ST as CompatibleType<U, Pg>>::SqlType, Pg> + Send + 'a,
{
    type Output = QueryResult<Vec<U>>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        let Load {
            lib, sql, ttl, at, ..
        } = self;
        Box::pin(async move {
            let rows = Self::core(lib, sql.await?, ttl, at)
                .await
                .map_err(streamgres_error)?;
            decode::<<ST as CompatibleType<U, Pg>>::SqlType, U>(&rows)
        })
    }
}

/// A read with its trace ([`Load::with_trace`]): await it, or [`LoadWithTrace::wait`], for both.
#[must_use = "a read does nothing until it is awaited"]
pub struct LoadWithTrace<'a, ST, U>(Load<'a, ST, U>);

impl<'a, ST, U> LoadWithTrace<'a, ST, U>
where
    ST: CompatibleType<U, Pg>,
    U: FromSqlRow<<ST as CompatibleType<U, Pg>>::SqlType, Pg>,
{
    /// The read and its trace for synchronous code, decoded on this thread like [`Load::wait`].
    pub fn wait(self) -> (QueryResult<Vec<U>>, Option<Trace>) {
        let Load {
            lib, sql, ttl, at, ..
        } = self.0;
        let sql = match block_on(sql) {
            Ok(sql) => sql,
            Err(error) => return (Err(error), None),
        };
        let (rows, trace) = Load::<ST, U>::core(lib, sql, ttl, at).with_trace().wait();
        let rows = rows
            .map_err(streamgres_error)
            .and_then(|rows| decode::<<ST as CompatibleType<U, Pg>>::SqlType, U>(&rows));
        (rows, Some(trace))
    }
}

impl<'a, ST, U> IntoFuture for LoadWithTrace<'a, ST, U>
where
    ST: CompatibleType<U, Pg> + 'a,
    U: FromSqlRow<<ST as CompatibleType<U, Pg>>::SqlType, Pg> + Send + 'a,
{
    type Output = (QueryResult<Vec<U>>, Option<Trace>);
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        let Load {
            lib, sql, ttl, at, ..
        } = self.0;
        Box::pin(async move {
            let sql = match sql.await {
                Ok(sql) => sql,
                Err(error) => return (Err(error), None),
            };
            let (rows, trace) = Load::<ST, U>::core(lib, sql, ttl, at).with_trace().await;
            let rows = rows
                .map_err(streamgres_error)
                .and_then(|rows| decode::<<ST as CompatibleType<U, Pg>>::SqlType, U>(&rows));
            (rows, Some(trace))
        })
    }
}

/// Decodes `rows` the way Diesel reads a result, each row through `U`'s `FromSqlRow`.
fn decode<ST, U>(rows: &Rows) -> QueryResult<Vec<U>>
where
    U: FromSqlRow<ST, Pg>,
{
    let names: Vec<&str> = rows.columns().iter().map(|column| column.name()).collect();
    let oids = rows
        .columns()
        .iter()
        .map(|column| {
            // A column of no known type is `NULL` in every row, so any type can stand in for it.
            Ok(NonZeroU32::new(column.type_oid()).unwrap_or(NonZeroU32::MIN))
        })
        .collect::<QueryResult<Vec<_>>>()?;
    let (buffer, _) = rows.raw();
    rows.iter()
        .map(|row| {
            let row = CachedRow::new(&names, &oids, buffer, row.cells());
            U::build_from_row(&row).map_err(Error::DeserializationError)
        })
        .collect()
}

/// Decodes one row of an event the way Diesel reads a row, through `U`'s `FromSqlRow`.
fn decode_one<ST, U>(row: &crate::OwnedRow) -> QueryResult<U>
where
    U: FromSqlRow<ST, Pg>,
{
    let (rows, index) = row.parts();
    let names: Vec<&str> = rows.columns().iter().map(|column| column.name()).collect();
    let oids: Vec<NonZeroU32> = rows
        .columns()
        .iter()
        .map(|column| NonZeroU32::new(column.type_oid()).unwrap_or(NonZeroU32::MIN))
        .collect();
    let (buffer, _) = rows.raw();
    let cells = rows.row(index).ok_or_else(|| {
        Error::DeserializationError("the event's row is missing from its rows".into())
    })?;
    let row = CachedRow::new(&names, &oids, buffer, cells.cells());
    U::build_from_row(&row).map_err(Error::DeserializationError)
}

/// A Diesel error from rendering a query as Streamgres reports it: the Streamgres error inside, or the statement as unsupported.
fn into_streamgres(error: Error) -> StreamgresError {
    match error {
        Error::QueryBuilderError(inner) => match inner.downcast::<StreamgresError>() {
            Ok(error) => *error,
            Err(inner) => StreamgresError::Unsupported(inner.to_string()),
        },
        other => StreamgresError::Unsupported(other.to_string()),
    }
}

/// Renders `query` to SQL and binds at await time, so an unknown custom type can be refreshed without blocking Diesel's synchronous lookup.
fn prepare<'a, Q>(
    query: Q,
    lib: &'a Streamgres,
) -> Pin<Box<dyn Future<Output = QueryResult<Sql>> + Send + 'a>>
where
    Q: QueryFragment<Pg> + QueryId + Send + 'a,
{
    Box::pin(async move {
        let (first, missing) = {
            let mut types = Types {
                lib: lib.clone(),
                missing: false,
            };
            let first = render(&query, &mut types);
            (first, types.missing)
        };
        if !missing {
            return first;
        }
        lib.refresh_types().await.map_err(streamgres_error)?;
        rendered(&query, lib)
    })
}

fn rendered<Q>(query: &Q, lib: &Streamgres) -> QueryResult<Sql>
where
    Q: QueryFragment<Pg> + QueryId,
{
    render(
        query,
        &mut Types {
            lib: lib.clone(),
            missing: false,
        },
    )
}

fn render<Q>(query: &Q, types: &mut Types) -> QueryResult<Sql>
where
    Q: QueryFragment<Pg> + QueryId,
{
    let mut builder = PgQueryBuilder::default();
    query.to_sql(&mut builder, &Pg)?;
    let mut sql = Sql::new(builder.finish());
    let mut collector = RawBytesBindCollector::<Pg>::new();
    query.collect_binds(&mut collector, types, &Pg)?;
    for (metadata, bytes) in collector.metadata.iter().zip(collector.binds) {
        let type_oid = metadata
            .oid()
            .map_err(|error| Error::SerializationError(Box::new(error)))?;
        sql = sql.bind_raw(type_oid, bytes);
    }
    Ok(sql)
}

struct Types {
    lib: Streamgres,
    missing: bool,
}

impl PgMetadataLookup for Types {
    fn lookup_type(&mut self, type_name: &str, schema: Option<&str>) -> PgTypeMetadata {
        let found = self.lib.type_oids(type_name, schema);
        self.missing |= found.is_none();
        PgTypeMetadata::from_result(found.ok_or_else(|| {
            FailedToLookupTypeError::new(
                PgMetadataCacheKey::new(
                    schema.map(|schema| Cow::Owned(schema.to_owned())),
                    Cow::Owned(type_name.to_owned()),
                )
                .into_owned(),
            )
        }))
    }
}

/// A Streamgres error as Diesel reports a failed query.
fn streamgres_error(error: StreamgresError) -> Error {
    use DatabaseErrorKind as Kind;
    if let StreamgresError::Origin(SessionError::Database {
        code: Some(code),
        message,
    }) = &error
    {
        let kind = match code.as_str() {
            "23505" => Kind::UniqueViolation,
            "23503" => Kind::ForeignKeyViolation,
            "23502" => Kind::NotNullViolation,
            "23514" => Kind::CheckViolation,
            "23P01" => Kind::ExclusionViolation,
            "23001" => Kind::RestrictViolation,
            "40001" => Kind::SerializationFailure,
            "25006" => Kind::ReadOnlyTransaction,
            _ => return Error::QueryBuilderError(Box::new(error)),
        };
        return Error::DatabaseError(kind, Box::new(message.clone()));
    }
    Error::QueryBuilderError(Box::new(error))
}

#[cfg(test)]
#[path = "diesel_error_tests.rs"]
mod error_tests;
