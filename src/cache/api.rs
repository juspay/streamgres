//! The library's API: [`Config`], [`Streamgres::start`], and its one read ([`Streamgres::load_live`]).

use std::collections::HashMap;
use std::future::{Future, IntoFuture};
use std::panic::Location;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

use super::config::{CacheConfig, Ttl};
use super::inspect::{QueryId, Served, Trace};
use super::metrics::Status;
use super::reader::Reader;
use super::rows::Rows;
use super::{Cache, Refusal};
use crate::parser::Bind;
use crate::sync::embed::{PgConfig, PgEngine};
use crate::sync::pg::binary::oid;
use crate::sync::pg::connections::{Io, OnRuntime, OwnPool, SessionError, Task};

/// How many fallback reads run on Postgres at once.
const FALLBACK_CONCURRENCY: usize = 8;
/// How long a fallback read waits for its turn.
const FALLBACK_WAIT: Duration = Duration::from_secs(1);
/// How long one fallback read may take.
const FALLBACK_TIMEOUT: Duration = Duration::from_secs(10);
/// A practical stand-in for a duration too large for the platform clock.
const FAR_FUTURE: Duration = Duration::from_secs(365 * 24 * 60 * 60);

pub(crate) fn deadline(after: Duration) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now.checked_add(after).unwrap_or_else(|| now + FAR_FUTURE)
}

/// Why a read or a start failed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// Streamgres can never answer this statement: its SQL, a table or column, or a type it does not hold exactly.
    Unsupported(String),
    /// The fallback had no free turn within its wait.
    Busy,
    /// The fallback's read of Postgres failed: a Postgres error with its SQLSTATE, a timeout or cancellation, or the connection.
    Origin(SessionError),
    /// Memory could not answer in time: the engine was not ready, or the query's rows were still loading.
    NotReady(String),
    /// Memory will not answer this statement as it stands: a budget was exceeded, the engine refused its query, or a value would not encode; the message says which.
    Unavailable(String),
    /// The publication is missing or does not cover the schemas; the message names the SQL to run.
    Setup(String),
    /// Streamgres could not start, or has stopped.
    Stopped(String),
    /// A listener's handler panicked; the message is the panic's.
    Panicked(String),
    /// A watched query no longer works on the new schema: a table or column it reads was dropped or changed; the message names it.
    SchemaChanged(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Unsupported(reason) => write!(f, "unsupported: {reason}"),
            Error::Busy => write!(f, "the fallback is busy"),
            Error::Origin(reason) => write!(f, "the fallback read failed: {reason}"),
            Error::NotReady(reason) => write!(f, "not ready: {reason}"),
            Error::Unavailable(reason) => write!(f, "not answered from memory: {reason}"),
            Error::Setup(reason) => write!(f, "not set up: {reason}"),
            Error::Stopped(reason) => write!(f, "stopped: {reason}"),
            Error::Panicked(reason) => write!(f, "the handler panicked: {reason}"),
            Error::SchemaChanged(reason) => write!(f, "the schema changed: {reason}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Origin(error) => Some(error),
            _ => None,
        }
    }
}

/// A statement and its bind values, each sent in Postgres's binary
/// format with its type.
///
/// ```
/// use streamgres::Sql;
///
/// let sql = Sql::new("SELECT id, title FROM tickets WHERE org_id = $1 AND status = $2")
///     .bind(7i64)
///     .bind("open");
/// assert_eq!(sql.text(), "SELECT id, title FROM tickets WHERE org_id = $1 AND status = $2");
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Sql {
    text: String,
    binds: Vec<Bind>,
}

impl std::fmt::Debug for Sql {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sql")
            .field("statement_bytes", &self.text.len())
            .field("bind_count", &self.binds.len())
            .finish()
    }
}

impl Sql {
    /// `text`, a `SELECT` with `$1`, `$2`, … for its parameters.
    pub fn new(text: impl Into<String>) -> Self {
        Sql {
            text: text.into(),
            binds: Vec::new(),
        }
    }

    /// Binds the next parameter to `value`.
    #[must_use]
    pub fn bind(mut self, value: impl Param) -> Self {
        let (type_oid, bytes) = value.encode();
        self.binds.push(Bind { type_oid, bytes });
        self
    }

    /// Binds the next parameter to `bytes` already in Postgres's binary format for type `type_oid`; for the Diesel adapter.
    #[cfg_attr(not(feature = "diesel"), allow(dead_code))]
    #[must_use]
    pub(crate) fn bind_raw(mut self, type_oid: u32, bytes: Option<Vec<u8>>) -> Self {
        self.binds.push(Bind { type_oid, bytes });
        self
    }

    /// The statement's text.
    pub fn text(&self) -> &str {
        &self.text
    }

    pub(crate) fn binds(&self) -> &[Bind] {
        &self.binds
    }
}

/// A value [`Sql::bind`] takes, as its type's OID and binary form; implemented for the integers, floats, `bool`, `&str` and `String`.
pub trait Param {
    /// The OID of the value's Postgres type, and the value in that type's binary format; `None` is `NULL`.
    fn encode(self) -> (u32, Option<Vec<u8>>);
}

macro_rules! param {
    ($type:ty, $oid:expr) => {
        impl Param for $type {
            fn encode(self) -> (u32, Option<Vec<u8>>) {
                ($oid, Some(self.to_be_bytes().to_vec()))
            }
        }
    };
}

param!(i16, oid::INT2);
param!(i32, oid::INT4);
param!(i64, oid::INT8);
param!(f32, oid::FLOAT4);
param!(f64, oid::FLOAT8);

impl Param for bool {
    fn encode(self) -> (u32, Option<Vec<u8>>) {
        (oid::BOOL, Some(vec![u8::from(self)]))
    }
}

impl Param for &str {
    fn encode(self) -> (u32, Option<Vec<u8>>) {
        (oid::TEXT, Some(self.as_bytes().to_vec()))
    }
}

impl Param for String {
    fn encode(self) -> (u32, Option<Vec<u8>>) {
        (oid::TEXT, Some(self.into_bytes()))
    }
}

impl<T: Param + Default> Param for Option<T> {
    fn encode(self) -> (u32, Option<Vec<u8>>) {
        match self {
            Some(value) => value.encode(),
            None => (T::default().encode().0, None),
        }
    }
}

/// How often Streamgres checks whether the engine's catalog changed, to read the database's types again.
const TYPES_EVERY: Duration = Duration::from_millis(250);
const TYPES_TIMEOUT: Duration = Duration::from_secs(10);

/// Streamgres's settings: plain values, nothing connects until [`Streamgres::start`].
///
/// Only the database URL is required; every other setting has a default.
///
/// ```
/// use std::time::Duration;
/// use streamgres::Config;
///
/// let config = Config::new("postgres://app@localhost/app")
///     .schemas(["public", "billing"])
///     .max_connections(8)
///     .max_memory(256 << 20)
///     .default_ttl(Duration::from_secs(300))
///     .read_wait(Duration::from_secs(5))
///     .max_lag(Duration::from_secs(2))
///     .start_timeout(Duration::from_secs(30));
/// ```
#[derive(Clone)]
#[must_use]
pub struct Config {
    pg: PgConfig,
    cache: CacheConfig,
    max_connections: usize,
    fallback: bool,
    shutdown_wait: Duration,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("pg", &self.pg)
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// The settings for the database at `database_url`, every other setting at its default.
    pub fn new(database_url: impl Into<String>) -> Self {
        Config {
            pg: PgConfig::new(database_url),
            cache: CacheConfig::default(),
            max_connections: 8,
            fallback: false,
            shutdown_wait: Duration::from_secs(10),
        }
    }

    /// Whether a read memory cannot answer goes to Postgres instead of failing (default false); its answer may then be newer than the next one from memory.
    pub fn fallback_to_postgres(mut self, allowed: bool) -> Self {
        self.fallback = allowed;
        self
    }

    /// How many connections Streamgres's own pool opens at most for loads, fallback reads and catalog queries (default 8); replication and lag sampling use a few more.
    pub fn max_connections(mut self, connections: usize) -> Self {
        self.max_connections = connections;
        self
    }

    /// The schemas whose tables Streamgres keeps (default `public`); the `streamgres` publication must cover them.
    pub fn schemas<S: Into<String>>(mut self, schemas: impl IntoIterator<Item = S>) -> Self {
        self.pg.schemas = schemas.into_iter().map(Into::into).collect();
        self
    }

    /// What the kept queries' rows may weigh together, in bytes (default 256 MiB).
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.cache.max_bytes = bytes;
        self
    }

    /// How long a query stays kept after its last read, for a read that names no ttl (default 5 minutes).
    pub fn default_ttl(mut self, ttl: impl Into<Ttl>) -> Self {
        self.cache.default_ttl = ttl.into();
        self
    }

    /// How long a read waits for memory, for a query still loading or an engine not ready, before [`Error::NotReady`] (default 5 seconds).
    pub fn read_wait(mut self, wait: Duration) -> Self {
        self.cache.read_wait = wait;
        self
    }

    /// How far behind Postgres memory may be and still answer (default 2 seconds); also how old a settling query's last exact rows may be.
    pub fn max_lag(mut self, lag: Duration) -> Self {
        self.cache.max_lag = lag;
        self
    }

    /// How long [`Streamgres::start`] waits for the engine to be ready before it returns anyway (default 30 seconds).
    pub fn start_timeout(mut self, timeout: Duration) -> Self {
        self.cache.start_timeout = timeout;
        self
    }

    /// How long `shutdown()` lets each listener finish the event it is on before aborting it (default 10 s).
    pub fn shutdown_wait(mut self, wait: Duration) -> Self {
        self.shutdown_wait = wait;
        self
    }
}

/// Streamgres inside an application: an engine keeping the queries it is
/// asked for current from Postgres's change feed, and the reads answered
/// from them. Cheap to clone; every clone shares one engine. Dropping the last handle
/// requests shutdown without waiting. Call [`Self::shutdown`] to await cleanup.
///
/// ```no_run
/// use streamgres::{Config, Sql, Streamgres};
///
/// # async fn run() -> Result<(), streamgres::Error> {
/// let sg = Streamgres::start(Config::new("postgres://app@localhost/app")).await?;
/// let rows = sg.load_live(Sql::new("SELECT id FROM tickets WHERE org_id = $1").bind(7i64)).await?;
/// println!("{} tickets", rows.len());
/// sg.shutdown().await;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Streamgres {
    inner: Arc<Inner>,
}

struct Inner {
    cache: Arc<Cache>,
    /// Whether a read memory cannot answer goes to Postgres.
    fallback: bool,
    /// The fallback's turns on Postgres.
    permits: Arc<Semaphore>,
    /// Streamgres's own connection as checked against the catalog served by now.
    reader: Mutex<Option<Reader>>,
    /// The origin's own types by schema and name: their OIDs and their array types' OIDs.
    types: RwLock<TypeRegistry>,
    type_refresh: AsyncMutex<()>,
    type_generation: AtomicU64,
    reader_refresh: AsyncMutex<()>,
    admission: AsyncMutex<Option<Admission>>,
    /// The handlers `on_change` spawned, stopped at shutdown.
    listeners: Arc<super::watch::Listeners>,
    shutdown_wait: Duration,
    /// Streamgres's runtime; last, so it outlives what runs on it.
    io: Arc<Io>,
}

struct Admission {
    catalog: Arc<crate::model::Catalog>,
    reader: Reader,
    checked: Instant,
}

#[derive(Default)]
struct TypeRegistry {
    qualified: HashMap<(String, String), (u32, u32)>,
    visible: HashMap<String, (u32, u32)>,
}

impl Streamgres {
    /// Starts Streamgres with `config`, waiting up to its start timeout for the engine; an unready engine still starts, its reads waiting for it, a missing or partial publication is [`Error::Setup`], and a wrong password or a missing role or database is [`Error::Stopped`].
    pub fn start(config: Config) -> Op<'static, Result<Streamgres, Error>> {
        Op::new(async move {
            let io = Arc::new(Io::new().map_err(Error::Stopped)?);
            let runtime = io.handle().clone();
            Task::new(runtime.spawn(Self::start_on(config, io)))
                .join()
                .await
                .unwrap_or_else(|error| {
                    Err(Error::Stopped(format!("starting Streamgres: {error}")))
                })
        })
    }

    /// Starts Streamgres on `io`, which it then runs on, its own pool included.
    async fn start_on(config: Config, io: Arc<Io>) -> Result<Streamgres, Error> {
        let fallback = config.fallback;
        let deadline = deadline(config.cache.start_timeout);
        let pool = OwnPool::new(&config.pg.dsn, config.max_connections).map_err(Error::Stopped)?;
        // A configuration that can never connect fails the start; a database that is only not up yet does not.
        if let Ok(Some(reason)) = tokio::time::timeout_at(deadline, pool.refused_for_good()).await {
            return Err(Error::Stopped(format!(
                "cannot connect to Postgres: {reason}"
            )));
        }
        let connections = Arc::new(OnRuntime {
            connections: Arc::new(pool),
            runtime: io.handle().clone(),
            io: io.clone(),
        });
        let shutdown_wait = config.shutdown_wait;
        let engine = PgEngine::new(config.pg, connections, io.handle().clone());
        let cache = Arc::new(Cache::start(config.cache, Arc::new(engine)));
        let waiting = cache.clone();
        let ready = tokio::task::spawn_blocking(move || waiting.wait_ready(deadline.into_std()))
            .await
            .map_err(|error| Error::Stopped(error.to_string()))?;
        match ready {
            Ok(()) => {}
            Err(reason @ Error::NotReady(_)) => {
                log::warn!(
                    "Streamgres started before its engine was ready, reads wait for it: {reason}"
                );
            }
            Err(reason) => return Err(reason),
        }
        let lib = Streamgres {
            inner: Arc::new(Inner {
                cache,
                fallback,
                permits: Arc::new(Semaphore::new(FALLBACK_CONCURRENCY)),
                reader: Mutex::new(None),
                types: RwLock::new(TypeRegistry::default()),
                type_refresh: AsyncMutex::new(()),
                type_generation: AtomicU64::new(0),
                reader_refresh: AsyncMutex::new(()),
                admission: AsyncMutex::new(None),
                listeners: Arc::default(),
                shutdown_wait,
                io,
            }),
        };
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if !left.is_zero()
            && let Ok(Err(reason)) =
                tokio::time::timeout(left, lib.load_types(left.min(TYPES_TIMEOUT))).await
        {
            log::warn!("initial type discovery: {reason}");
        }
        lib.watch_types();
        Ok(lib)
    }

    /// The rows of `sql` from memory, waiting up to [`Config::read_wait`] for a query still loading; a statement it can never answer is [`Error::Unsupported`] and never reaches Postgres.
    #[track_caller]
    pub fn load_live(&self, sql: Sql) -> LoadLive<'_> {
        LoadLive {
            lib: self,
            sql,
            ttl: None,
            at: Location::caller(),
        }
    }

    /// Watches `sql`: await it for a [`Changes`](super::Changes) stream that yields its rows once as a snapshot, then only the rows that entered, changed or left, each at the commit it took effect; or [`spawn`](super::OnChange::spawn) a handler on it.
    #[track_caller]
    pub fn on_change(&self, sql: Sql) -> super::OnChange<'_> {
        super::OnChange::raw(self, sql, Location::caller())
    }

    /// A new subscriber of `sql`'s Watch, waiting up to the read wait for its rows to load; a watch has no fallback, as Postgres cannot say what changed.
    pub(crate) async fn watch_subscriber(
        &self,
        sql: &Sql,
        label: &Arc<str>,
    ) -> Result<Arc<super::watch::Subscriber>, Error> {
        let deadline = deadline(self.inner.cache.read_wait());
        let mut changes = self.inner.cache.changes();
        loop {
            changes.borrow_and_update();
            let refusal = match self.subscribe(sql, label).await {
                Ok(subscriber) => return Ok(subscriber),
                Err(refusal @ (Refusal::Filling | Refusal::NotReady(_))) => refusal,
                Err(refusal) => return Err(self.watch_error(refusal)),
            };
            if self.inner.cache.stopped() {
                return Err(Error::Stopped("Streamgres has stopped".into()));
            }
            let Some(left) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
                return Err(self.watch_error(refusal));
            };
            match tokio::time::timeout(left, changes.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => return Err(self.watch_error(refusal)),
            }
        }
    }

    async fn subscribe(
        &self,
        sql: &Sql,
        label: &Arc<str>,
    ) -> Result<Arc<super::watch::Subscriber>, Refusal> {
        let reader = self.reader().await?;
        self.inner
            .cache
            .watch(&sql.text, &sql.binds, &reader, label)
    }

    /// The error a watch that could not start returns.
    fn watch_error(&self, refusal: Refusal) -> Error {
        match refusal {
            Refusal::Unavailable(why) => Error::Unavailable(why),
            Refusal::NotReady(why) => Error::NotReady(why),
            Refusal::Filling => Error::NotReady(format!(
                "the query's rows were not ready within the read wait, {:?}",
                self.inner.cache.read_wait()
            )),
            Refusal::Unsupported(why) => Error::Unsupported(why),
        }
    }

    /// The OIDs of a database type and of its array type, as Streamgres last read them; for the Diesel adapter.
    #[cfg_attr(not(feature = "diesel"), allow(dead_code))]
    pub(crate) fn type_oids(&self, name: &str, schema: Option<&str>) -> Option<(u32, u32)> {
        let types = self
            .inner
            .types
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match schema {
            Some(schema) => types
                .qualified
                .get(&(schema.to_owned(), name.to_owned()))
                .copied(),
            None => types.visible.get(name).copied(),
        }
    }

    /// Reads the database's types again, when the Diesel adapter meets a type created since.
    #[cfg_attr(not(feature = "diesel"), allow(dead_code))]
    pub(crate) fn refresh_types(&self) -> Op<'static, Result<(), Error>> {
        let lib = self.clone();
        Op::new(async move {
            let runtime = lib.inner.io.handle().clone();
            Task::new(runtime.spawn(async move { lib.load_types(TYPES_TIMEOUT).await }))
                .join()
                .await
                .unwrap_or_else(|error| Err(Error::Stopped(error.to_string())))
        })
    }

    /// Reads the database's types again whenever the engine's catalog changes, checked every [`TYPES_EVERY`].
    fn watch_types(&self) {
        let inner = Arc::downgrade(&self.inner);
        self.inner.io.handle().spawn(async move {
            let mut seen = None;
            loop {
                tokio::time::sleep(TYPES_EVERY).await;
                let Some(inner) = inner.upgrade() else { break };
                let version = inner.cache.catalog_version();
                if version.is_some() && version != seen {
                    match (Streamgres { inner }).load_types(TYPES_TIMEOUT).await {
                        Ok(()) => seen = version,
                        Err(reason) => log::warn!("refreshing types: {reason}"),
                    }
                }
            }
        });
    }

    /// Reads the origin's types again ([`Streamgres::type_oids`]).
    async fn load_types(&self, timeout: Duration) -> Result<(), Error> {
        let observed = self.inner.type_generation.load(Ordering::Acquire);
        let _refresh = self.inner.type_refresh.lock().await;
        if self.inner.type_generation.load(Ordering::Acquire) != observed {
            return Ok(());
        }
        let found = self
            .inner
            .cache
            .engine()
            .origin_types(timeout)
            .await
            .map_err(|reason| {
                Error::Origin(SessionError::Other(format!(
                    "refreshing custom types: {reason}"
                )))
            })?;
        let mut registry = TypeRegistry::default();
        for found in found {
            let oids = (found.oid, found.array_oid);
            if found.visible {
                registry.visible.insert(found.name.clone(), oids);
            }
            registry.qualified.insert((found.schema, found.name), oids);
        }
        *self
            .inner
            .types
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = registry;
        self.inner.type_generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// Streamgres's health in one call: whether it runs, its lag, the queries and memory it holds, and its read counts.
    pub fn status(&self) -> Status {
        let mut status = self.inner.cache.status();
        status.stopped_listeners = self.inner.listeners.ended();
        status
    }

    /// Stops every listener, each finishing its event within [`Config::shutdown_wait`], then the engine, and waits until it has cleaned up, its replication slot dropped.
    pub fn shutdown(&self) -> Op<'static, ()> {
        let cache = self.inner.cache.clone();
        let runtime = self.inner.io.handle().clone();
        let (listeners, wait) = (self.inner.listeners.clone(), self.inner.shutdown_wait);
        Op::new(async move {
            // The stop runs on Streamgres's runtime, whose timer the wait needs.
            let _ = runtime
                .spawn(async move { listeners.stop_all(wait).await })
                .await;
            stop(&runtime, cache).await;
        })
    }

    pub(crate) fn runtime(&self) -> &tokio::runtime::Handle {
        self.inner.io.handle()
    }

    pub(crate) fn listeners(&self) -> &Arc<super::watch::Listeners> {
        &self.inner.listeners
    }

    /// Streamgres's own connection, checked again whenever the catalog the engine serves has changed.
    async fn reader(&self) -> Result<Reader, Refusal> {
        if let Some(reader) = self.current_reader()? {
            return Ok(reader);
        }
        let _refresh = self.inner.reader_refresh.lock().await;
        if let Some(reader) = self.current_reader()? {
            return Ok(reader);
        }
        let cache = &self.inner.cache;
        let check = cache.reader_check()?;
        let checked = Instant::now();
        let row = cache
            .engine()
            .check_origin(check.sql, [check.names, check.as_written, check.qualified])
            .await
            .map_err(Refusal::NotReady)?;
        let excluded = row.first().map(String::as_str).unwrap_or("");
        let reader = Reader::checked_at(excluded, check.version, checked);
        *self
            .inner
            .reader
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(reader.clone());
        Ok(reader)
    }

    /// The reader checked against the catalog the engine serves now, or `None` when it must be checked first.
    fn current_reader(&self) -> Result<Option<Reader>, Refusal> {
        let version = self
            .inner
            .cache
            .catalog_version()
            .ok_or_else(|| Refusal::NotReady("the engine is not running".to_owned()))?;
        Ok(self
            .inner
            .reader
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .filter(|reader| reader.is_current(&version))
            .cloned())
    }

    /// As far as a read gets on the caller's thread without I/O, leaving the rest for Streamgres's runtime.
    fn begin(&self, sql: &Sql, ttl: Option<Ttl>) -> Begun {
        let reader = match self.current_reader() {
            Ok(Some(reader)) => reader,
            Ok(None) => return Begun::Unchecked,
            Err(refusal) => return Begun::Refused(refusal),
        };
        let read = self
            .inner
            .cache
            .encoded(&sql.text, &sql.binds, &reader, ttl);
        match read {
            Ok(rows) => Begun::Done((Ok(rows), Served::Memory, None)),
            Err(refusal) => match self.unsupported(refusal) {
                Ok(outcome) => Begun::Done(outcome),
                Err(refusal) => Begun::Refused(refusal),
            },
        }
    }

    /// The outcome of an unsupported statement, which is an error; the refusal back otherwise, for the fallback.
    fn unsupported(&self, refusal: Refusal) -> Result<Outcome, Refusal> {
        match &refusal {
            Refusal::Unsupported(_) => {
                let reason = refusal.to_string();
                Ok((
                    Err(Error::Unsupported(reason.clone())),
                    Served::Unsupported,
                    Some(reason),
                ))
            }
            _ => Err(refusal),
        }
    }

    /// A degraded engine never turns an unsupported statement into a Postgres read; the check runs once at a time and is briefly remembered.
    async fn validate_degraded(&self, sql: &Sql) -> Result<(), Refusal> {
        let mut admission = self.inner.admission.lock().await;
        if admission
            .as_ref()
            .is_none_or(|snapshot| snapshot.checked.elapsed() >= Duration::from_millis(250))
        {
            let engine = self.inner.cache.engine();
            let catalog = engine.origin_catalog().await.map_err(Refusal::NotReady)?;
            let check = super::ReaderCheck::of(&catalog);
            let checked = Instant::now();
            let row = engine
                .check_origin(check.sql, [check.names, check.as_written, check.qualified])
                .await
                .map_err(Refusal::NotReady)?;
            let excluded = row
                .first()
                .ok_or_else(|| Refusal::NotReady("admission check returned no row".into()))?;
            let reader = Reader::checked_at(excluded, check.version, checked);
            *admission = Some(Admission {
                catalog,
                reader,
                checked: Instant::now(),
            });
        }
        if let Some(snapshot) = admission.as_ref() {
            self.inner
                .cache
                .validate(&sql.text, &sql.binds, &snapshot.catalog, &snapshot.reader)
        } else {
            Err(Refusal::NotReady("admission is unavailable".into()))
        }
    }

    /// Turns a failed degraded admission into its final read outcome, when it must not wait.
    async fn degraded_outcome(
        &self,
        sql: &Sql,
        refusal: &Refusal,
        deadline: tokio::time::Instant,
    ) -> Option<Outcome> {
        if !matches!(refusal, Refusal::NotReady(_)) {
            return None;
        }
        let admission = tokio::time::timeout_at(deadline, self.validate_degraded(sql))
            .await
            .unwrap_or_else(|_| {
                Err(Refusal::NotReady(
                    "the read wait expired during the admission check".into(),
                ))
            });
        if let Err(admission) = admission
            && (!self.waits(refusal) || matches!(&admission, Refusal::Unsupported(_)))
        {
            return Some(match self.unsupported(admission) {
                Ok(outcome) => outcome,
                Err(reason) => (
                    Err(Error::NotReady(reason.to_string())),
                    Served::Failed,
                    Some(reason.to_string()),
                ),
            });
        }
        None
    }

    /// The rest of a read, on Streamgres's runtime: the reader checked, then the wait or the fallback.
    async fn finish(self, sql: Arc<Sql>, ttl: Option<Ttl>, begun: Begun) -> Outcome {
        let deadline = deadline(self.inner.cache.read_wait());
        let refusal = match begun {
            Begun::Done(outcome) => return outcome,
            Begun::Refused(refusal) => refusal,
            Begun::Unchecked if self.inner.cache.stopped() => {
                Refusal::NotReady("the engine is not running".into())
            }
            Begun::Unchecked => match self.read_cache(&sql, ttl).await {
                Ok(rows) => return (Ok(rows), Served::Memory, None),
                Err(refusal) => match self.unsupported(refusal) {
                    Ok(outcome) => return outcome,
                    Err(refusal) => refusal,
                },
            },
        };
        // Nothing will answer from memory again, so only the fallback is worth asking the database for.
        if self.inner.cache.stopped() && !self.inner.fallback {
            let reason = refusal.to_string();
            return (
                Err(Error::NotReady(reason.clone())),
                Served::Failed,
                Some(reason),
            );
        }
        // An engine not ready cannot classify the statement, so the database's catalog does first.
        if let Some(outcome) = self.degraded_outcome(&sql, &refusal, deadline).await {
            return outcome;
        }
        let refusal = if self.waits(&refusal) {
            match self.await_rows(&sql, ttl, refusal, deadline).await {
                Ok(rows) => return (Ok(rows), Served::Memory, None),
                Err(refusal) => match self.unsupported(refusal) {
                    Ok(outcome) => return outcome,
                    Err(refusal) => refusal,
                },
            }
        } else {
            refusal
        };
        if !self.inner.fallback || matches!(refusal, Refusal::Filling) {
            let reason = refusal.to_string();
            let error = match refusal {
                Refusal::Unavailable(why) => Error::Unavailable(why),
                Refusal::NotReady(why) => Error::NotReady(why),
                Refusal::Filling => Error::NotReady(format!(
                    "the query's rows were not ready within the read wait, {:?}",
                    self.inner.cache.read_wait()
                )),
                Refusal::Unsupported(why) => Error::Unsupported(why),
            };
            return (Err(error), Served::Failed, Some(reason));
        }
        let reason = refusal.to_string();
        let read = self.fall_back(sql).await;
        let served = if read.is_ok() {
            Served::Postgres
        } else {
            Served::Failed
        };
        (read, served, Some(reason))
    }

    /// One awaited read, a memory hit answered on the caller's thread and anything else on Streamgres's runtime.
    async fn traced(
        &self,
        sql: Sql,
        ttl: Option<Ttl>,
        at: &'static Location<'static>,
        traced: bool,
    ) -> (Result<Rows, Error>, Option<Trace>) {
        let started = Instant::now();
        let begun = self.begin(&sql, ttl);
        if let Begun::Done(outcome) = begun {
            return self.record(&sql, at, started, outcome, traced);
        }
        let sql = Arc::new(sql);
        let lib = self.clone();
        let request = sql.clone();
        let outcome = Task::new(
            self.inner
                .io
                .handle()
                .spawn(lib.finish(request, ttl, begun)),
        )
        .join()
        .await
        .unwrap_or_else(|error| ended(&error.to_string()));
        self.record(&sql, at, started, outcome, traced)
    }

    /// Logs a read memory did not answer, and returns its rows with, when `traced`, its trace.
    fn record(
        &self,
        sql: &Sql,
        at: &'static Location<'static>,
        started: Instant,
        (read, served, reason): Outcome,
        traced: bool,
    ) -> (Result<Rows, Error>, Option<Trace>) {
        let took = started.elapsed();
        if served != Served::Memory && log::log_enabled!(log::Level::Debug) {
            log::debug!(
                "query {} at {at}: {served} in {took:?}: {}",
                QueryId::of(&sql.text, &sql.binds),
                reason.as_deref().unwrap_or("")
            );
        }
        if !traced {
            return (read, None);
        }
        let trace = Trace {
            served,
            reason: reason.or_else(|| read.as_ref().err().map(ToString::to_string)),
            rows: read.as_ref().map_or(0, Rows::len),
            took,
            lag: self.inner.cache.status().lag,
        };
        (read, Some(trace))
    }

    /// Whether a read refused for `refusal` waits for memory: always for a loading query, and for an engine not ready unless Postgres may answer.
    fn waits(&self, refusal: &Refusal) -> bool {
        match refusal {
            Refusal::Filling => true,
            Refusal::NotReady(_) => !self.inner.fallback,
            Refusal::Unsupported(_) | Refusal::Unavailable(_) => false,
        }
    }

    /// Reads from memory, waiting up to the read wait while it cannot answer yet; the last refusal when it never could.
    async fn await_rows(
        &self,
        sql: &Sql,
        ttl: Option<Ttl>,
        mut last: Refusal,
        deadline: tokio::time::Instant,
    ) -> Result<Rows, Refusal> {
        let mut changes = self.inner.cache.changes();
        loop {
            changes.borrow_and_update();
            last = match tokio::time::timeout_at(deadline, self.read_cache(sql, ttl)).await {
                Err(_) => return Err(last),
                Ok(Err(refusal)) if self.waits(&refusal) => refusal,
                Ok(read) => return read,
            };
            if self.inner.cache.stopped() {
                return Err(last);
            }
            let Some(left) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
                return Err(last);
            };
            match tokio::time::timeout(left, changes.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) | Err(_) => return Err(last),
            }
        }
    }

    /// The rows from memory, or why not.
    async fn read_cache(&self, sql: &Sql, ttl: Option<Ttl>) -> Result<Rows, Refusal> {
        let reader = self.reader().await?;
        self.inner
            .cache
            .encoded(&sql.text, &sql.binds, &reader, ttl)
    }

    /// The rows from the fallback, for a read the cache refused.
    async fn fall_back(&self, sql: Arc<Sql>) -> Result<Rows, Error> {
        let cache = &self.inner.cache;
        let permits = self.inner.permits.clone();
        let Ok(Ok(permit)) = tokio::time::timeout(FALLBACK_WAIT, permits.acquire_owned()).await
        else {
            cache.count_fallback(false);
            return Err(Error::Busy);
        };
        let read = cache
            .engine()
            .read_origin(sql, FALLBACK_TIMEOUT, true, permit)
            .await;
        cache.count_fallback(read.is_ok());
        read.map_err(Error::Origin)
    }
}

/// A read of [`Streamgres::load_live`]: await it for the rows, or [`LoadLive::wait`] for them in synchronous code.
#[must_use = "a read does nothing until it is awaited"]
pub struct LoadLive<'a> {
    lib: &'a Streamgres,
    sql: Sql,
    ttl: Option<Ttl>,
    at: &'static Location<'static>,
}

impl<'a> LoadLive<'a> {
    /// Keeps the query this long after its last read; of several reads of one query, the longest ttl stands.
    pub fn ttl(mut self, ttl: impl Into<Ttl>) -> Self {
        self.ttl = Some(ttl.into());
        self
    }

    /// The place in the application the read is made from, passed on by the Diesel adapter from its own caller.
    #[cfg_attr(not(feature = "diesel"), allow(dead_code))]
    pub(crate) fn called_at(mut self, at: &'static Location<'static>) -> Self {
        self.at = at;
        self
    }

    /// The read with its [`Trace`]: who answered it, why memory did not if it did not, and how long it took; the trace comes back whether the read succeeded or not.
    ///
    /// ```no_run
    /// # async fn run(sg: streamgres::Streamgres) {
    /// use streamgres::{Served, Sql};
    ///
    /// let (rows, trace) = sg.load_live(Sql::new("SELECT id FROM tickets")).with_trace().await;
    /// if trace.served != Served::Memory {
    ///     println!("{trace}");
    /// }
    /// # let _ = rows;
    /// # }
    /// ```
    pub fn with_trace(self) -> WithTrace<'a> {
        WithTrace(self)
    }

    /// The read for synchronous code: the rows, this thread blocked until
    /// they are here. A memory hit returns at once; any other read is
    /// made on Streamgres's runtime. Needs no runtime of the caller's.
    ///
    /// For synchronous code only: in async code, a `LocalSet` included, use
    /// `.await`. Tokio panics when a read that must wait blocks inside a
    /// `LocalSet` on a multi-thread runtime.
    ///
    /// ```no_run
    /// use streamgres::{Config, Sql, Streamgres};
    ///
    /// # fn run() -> Result<(), streamgres::Error> {
    /// let sg = Streamgres::start(Config::new("postgres://app@localhost/app")).wait()?;
    /// let rows = sg.load_live(Sql::new("SELECT id FROM tickets")).wait()?;
    /// # let _ = rows;
    /// sg.shutdown().wait();
    /// # Ok(())
    /// # }
    /// ```
    pub fn wait(self) -> Result<Rows, Error> {
        block_on(self.into_future())
    }
}

impl<'a> IntoFuture for LoadLive<'a> {
    type Output = Result<Rows, Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.lib.traced(self.sql, self.ttl, self.at, false).await.0 })
    }
}

/// A read with its trace ([`LoadLive::with_trace`]): await it for both.
#[must_use = "a read does nothing until it is awaited"]
pub struct WithTrace<'a>(LoadLive<'a>);

impl WithTrace<'_> {
    /// The read and its trace for synchronous code, like [`LoadLive::wait`].
    pub fn wait(self) -> (Result<Rows, Error>, Trace) {
        block_on(self.into_future())
    }
}

impl<'a> IntoFuture for WithTrace<'a> {
    type Output = (Result<Rows, Error>, Trace);
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        let LoadLive { lib, sql, ttl, at } = self.0;
        Box::pin(async move {
            let (read, trace) = lib.traced(sql, ttl, at, true).await;
            (read, trace.expect("a traced read has a trace"))
        })
    }
}

/// Stops `cache` on `runtime`'s blocking threads, off the caller's.
async fn stop(runtime: &tokio::runtime::Handle, cache: Arc<Cache>) {
    let _ = runtime.spawn_blocking(move || cache.stop()).await;
}

/// The rows, who answered, and why the engine did not when it did not.
type Outcome = (Result<Rows, Error>, Served, Option<String>);

/// A read as far as [`Streamgres::begin`] took it.
enum Begun {
    Done(Outcome),
    /// Refused, for the fallback.
    Refused(Refusal),
    /// The reader must be checked before the engine is asked.
    Unchecked,
}

/// A read whose task on Streamgres's runtime ended without an answer.
fn ended(reason: &str) -> Outcome {
    (
        Err(Error::Origin(SessionError::Other(format!(
            "the read ended: {reason}"
        )))),
        Served::Failed,
        None,
    )
}

/// An operation whose I/O runs on Streamgres's own runtime, awaited or finished with [`Op::wait`].
#[must_use = "an operation does nothing until it is awaited or waited for"]
pub struct Op<'a, T>(Pin<Box<dyn Future<Output = T> + Send + 'a>>);

impl<'a, T> Op<'a, T> {
    pub(crate) fn new(work: impl Future<Output = T> + Send + 'a) -> Self {
        Op(Box::pin(work))
    }

    /// Blocks this thread until the operation is done; async code, a `LocalSet` included, must `.await` instead.
    pub fn wait(self) -> T {
        block_on(self.0)
    }
}

impl<T> Future for Op<'_, T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<T> {
        self.0.as_mut().poll(cx)
    }
}

/// Runs `work` on this thread, a ready answer returning at once and a Tokio worker handing its other tasks off before it sleeps.
pub(crate) fn block_on<F: Future>(work: F) -> F::Output {
    let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut context = std::task::Context::from_waker(&waker);
    let mut work = std::pin::pin!(work);
    if let std::task::Poll::Ready(output) = work.as_mut().poll(&mut context) {
        return output;
    }
    let mut run = || loop {
        std::thread::park();
        if let std::task::Poll::Ready(output) = work.as_mut().poll(&mut context) {
            return output;
        }
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(run)
        }
        _ => run(),
    }
}

/// A waker that unparks the thread that made it.
struct Unpark(std::thread::Thread);

impl std::task::Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}
