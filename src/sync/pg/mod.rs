//! Postgres as a source, each read on an exported snapshot that becomes current only once the feed has passed it; see docs/design.md under Reading from Postgres.

pub mod binary;
pub mod catalog;
pub mod connections;
pub mod estimate;
pub mod estimate_cache;
pub mod lsn;
pub mod replication;
pub mod sql;
pub mod stream;
pub mod text;
pub mod threads;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::{Notify, Semaphore};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};

use self::connections::TextRow;

use super::storage::{Storage, StorageError};
use crate::model::{
    Catalog, DataFrameKey, DataFrameRow, Day, DbTable, MultiTableReadQuery, Numeric, Position, RowData,
    SingleTableReadQuery, Fetched, Time, Timestamp, Value, ValueType,
};
use replication::ReplicationConnection;

pub use catalog::{Shapes, load_catalog, load_shapes};
pub use lsn::Lsn;
pub use stream::{Feed, Transport};
#[cfg(feature = "internals")]
pub use stream::{Batch, PgStream};
pub use threads::Settings;
#[cfg(feature = "internals")]
pub use threads::Started;

/// How many minted aliases may wait for the feed before the minter pauses, since each holds a slot and a connection.
const WAITING_ALIASES: usize = 2;

/// How many reads may hold a connection at once by default, the rest waiting their turn.
const DEFAULT_READ_CONNECTIONS: usize = 16;
const DEFAULT_READ_IDLE_CONNECTIONS: usize = 16;

/// How the kernel probes a silent connection so nothing between drops it, `idle` zero turning probing off and other zeros keeping the kernel's defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Keepalive {
    pub idle: Duration,
    pub interval: Duration,
    pub retries: u32,
}

impl Keepalive {
    /// Puts these settings on `config` for every connection opened from it.
    pub fn apply(self, config: &mut Config) {
        if self.idle.is_zero() {
            config.keepalives(false);
            return;
        }
        config.keepalives(true).keepalives_idle(self.idle);
        if !self.interval.is_zero() {
            config.keepalives_interval(self.interval);
        }
        if self.retries > 0 {
            config.keepalives_retries(self.retries);
        }
    }
}

/// One minted alias: an exported snapshot and its consistent point, alive as long as the replication connection that made it.
pub struct Alias {
    pub snapshot: String,
    pub lsn: Position,
    _minter: ReplicationConnection,
}

/// Aliases minted by this process, for unique slot names.
static MINTED: AtomicU64 = AtomicU64::new(0);

/// A counter in compact base 36, at most 13 digits for a `u64`.
fn base36(mut number: u64) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut text = [b'0'; 13];
    let mut at = text.len();
    loop {
        at -= 1;
        text[at] = DIGITS[(number % 36) as usize];
        number /= 36;
        if number == 0 {
            return std::str::from_utf8(&text[at..])
                .expect("base-36 digits are ASCII")
                .to_owned();
        }
    }
}

/// A snapshot slot name of this attempt's count and a fresh UUID, always within Postgres's 63-byte limit.
fn snapshot_slot_name() -> String {
    let count = MINTED.fetch_add(1, Ordering::Relaxed);
    format!(
        "streamgres_snap_{}_{}",
        base36(count),
        uuid::Uuid::new_v4().simple()
    )
}

/// Mints one alias on a temporary slot exporting its snapshot, which waits for transactions open at that moment, never delaying reads.
pub async fn mint(config: &Config) -> Result<Alias, StorageError> {
    let mut minter = ReplicationConnection::open(config).await?;
    let slot = snapshot_slot_name();
    let rows = minter
        .simple_query(&format!(
            "CREATE_REPLICATION_SLOT \"{slot}\" TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT"
        ))
        .await?;
    let unreadable = || StorageError("CREATE_REPLICATION_SLOT returned no usable row".to_owned());
    let row = rows.first().ok_or_else(unreadable)?;
    let lsn = parse_lsn(
        row.get(1)
            .and_then(|column| column.as_deref())
            .ok_or_else(unreadable)?,
    )?;
    let snapshot = row
        .get(2)
        .and_then(|column| column.clone())
        .ok_or_else(unreadable)?;
    Ok(Alias {
        snapshot,
        lsn,
        _minter: minter,
    })
}

impl From<tokio_postgres::Error> for StorageError {
    /// The driver's message with its causes; an error no retry can cure is refused with a reason quoting no data, while a vanished snapshot stays retryable.
    fn from(error: tokio_postgres::Error) -> Self {
        let mut text = error.to_string();
        let mut source = std::error::Error::source(&error);
        while let Some(inner) = source {
            text.push_str(": ");
            text.push_str(&inner.to_string());
            source = inner.source();
        }
        match error.as_db_error() {
            Some(db) if permanent(db.code().code()) && !snapshot_gone(db.message()) => {
                log::warn!("a read the database will not run as written: {text}");
                StorageError::refused(format!(
                    "the database will not run this query as written (SQLSTATE {})",
                    db.code().code()
                ))
            }
            None if text.contains("embedded null") => StorageError::refused(
                "a text value contains a NUL byte, which the database's text cannot hold",
            ),
            _ => StorageError(text),
        }
    }
}

/// Whether a SQLSTATE names an error no retry can cure, class 22 and class 42 except what a schema change or grant can fix.
fn permanent(code: &str) -> bool {
    const CURABLE: [&str; 6] = ["42501", "42P01", "42703", "42883", "42704", "42P02"];
    code.len() >= 2 && matches!(&code[..2], "22" | "42") && !CURABLE.contains(&code)
}

/// Whether a message says the exported snapshot a read asked for no longer exists.
fn snapshot_gone(message: &str) -> bool {
    message.starts_with("invalid snapshot identifier")
}

/// The refusal of `what`, which did not finish within `limit`.
fn timed_out(what: &str, limit: Duration) -> StorageError {
    log::warn!("{what} took longer than {} ms; refused", limit.as_millis());
    StorageError::refused(format!("{what} took longer than {} ms", limit.as_millis()))
}

/// The current alias and the newer ones waiting for the feed, with the catalog reads on the current one decode by.
struct Aliases {
    current: Option<Arc<Alias>>,
    waiting: VecDeque<Arc<Alias>>,
    catalog: Arc<Catalog>,
}

impl Aliases {
    /// No alias yet, reads to describe their tables by `catalog`.
    fn new(catalog: Arc<Catalog>) -> Self {
        Aliases {
            current: None,
            waiting: VecDeque::new(),
            catalog,
        }
    }

    /// Everything, moved out; what stays behind holds no alias.
    fn take(&mut self) -> Self {
        Aliases {
            current: self.current.take(),
            waiting: std::mem::take(&mut self.waiting),
            catalog: self.catalog.clone(),
        }
    }

    /// Make the newest waiting alias at or below `feed` current, dropping the older ones it supersedes.
    fn advance(&mut self, feed: Position) {
        while self.waiting.front().is_some_and(|alias| alias.lsn <= feed) {
            self.current = self.waiting.pop_front();
        }
    }
}

/// What every read shares: connection settings, idle connections, permits, aliases and the runtime the work runs on.
struct Pool {
    config: Config,
    read_config: Config,
    idle: Mutex<Vec<Client>>,
    permits: Arc<Semaphore>,
    idle_limit: AtomicUsize,
    /// The most rows one read may return before it is refused.
    row_limit: AtomicUsize,
    aliases: Mutex<Aliases>,
    rotation: AtomicU64,
    wake: Notify,
    first: AtomicU64,
    timeout: AtomicU64,
    alive: AtomicBool,
    runtime: Handle,
}

/// Read access to a Postgres database, with the estimates the planner has already asked.
pub struct PgStorage {
    pool: Arc<Pool>,
    delay: Option<Duration>,
    estimates: Arc<estimate_cache::EstimateCache>,
}

impl Drop for PgStorage {
    /// End the minting task.
    fn drop(&mut self) {
        self.pool.alive.store(false, Ordering::Relaxed);
    }
}

impl PgStorage {
    /// Connect on the current runtime; see [`PgStorage::connect_on`].
    #[cfg(feature = "internals")]
    pub async fn connect(dsn: &str, catalog: Arc<Catalog>) -> Result<Self, StorageError> {
        Self::connect_on(dsn, catalog, Handle::current()).await
    }

    /// Connects, mints the first alias, and keeps minting one every rotation interval on `runtime`.
    #[cfg(feature = "internals")]
    pub async fn connect_on(
        dsn: &str,
        catalog: Arc<Catalog>,
        runtime: Handle,
    ) -> Result<Self, StorageError> {
        Self::connect_configured(dsn.parse()?, catalog, runtime).await
    }

    /// Connects as [`PgStorage::connect_on`] does, from a parsed `config`.
    #[cfg(feature = "internals")]
    pub async fn connect_configured(
        config: Config,
        catalog: Arc<Catalog>,
        runtime: Handle,
    ) -> Result<Self, StorageError> {
        Self::connect_configured_with_read_config(config.clone(), config, catalog, runtime).await
    }

    /// Connects reads through `read_config`, which may be a pooler, while snapshots are minted through the direct `config`.
    pub async fn connect_configured_with_read_config(
        config: Config,
        read_config: Config,
        catalog: Arc<Catalog>,
        runtime: Handle,
    ) -> Result<Self, StorageError> {
        let idle = vec![open(&read_config, &runtime).await?];
        let pool = Arc::new(Pool {
            config,
            read_config,
            idle: Mutex::new(idle),
            permits: Arc::new(Semaphore::new(DEFAULT_READ_CONNECTIONS)),
            idle_limit: AtomicUsize::new(DEFAULT_READ_IDLE_CONNECTIONS),
            row_limit: AtomicUsize::new(crate::ivm::DEFAULT_ROW_LIMIT),
            aliases: Mutex::new(Aliases::new(catalog)),
            rotation: AtomicU64::new(250),
            wake: Notify::new(),
            first: AtomicU64::new(0),
            timeout: AtomicU64::new(0),
            alive: AtomicBool::new(true),
            runtime,
        });
        let first = Arc::new(mint(&pool.config).await?);
        pool.first
            .store(crate::sync::pg::lsn::wal(first.lsn), Ordering::Relaxed);
        pool.lock_aliases().waiting.push_back(first);
        rotate(pool.clone());
        Ok(PgStorage {
            pool,
            delay: None,
            estimates: Arc::new(estimate_cache::EstimateCache::standard()),
        })
    }

    /// The most rows one read may return before it is refused.
    pub fn read_row_limit(&self) -> usize {
        self.pool.row_limit.load(Ordering::Relaxed)
    }

    /// Refuse a read past `limit` rows instead of the default (tests; at least one).
    #[cfg(feature = "internals")]
    pub fn with_read_row_limit(self, limit: usize) -> Self {
        self.pool.row_limit.store(limit.max(1), Ordering::Relaxed);
        self
    }

    /// Hold every snapshot open for `delay` before reading (tests).
    #[cfg(feature = "internals")]
    pub fn with_read_delay(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    /// Let at most `limit` reads hold a connection at once (at least one).
    pub fn with_read_connections(self, limit: usize) -> Self {
        let pool = Arc::new(Pool {
            config: self.pool.config.clone(),
            read_config: self.pool.read_config.clone(),
            idle: Mutex::new(std::mem::take(&mut *self.pool.lock_idle())),
            permits: Arc::new(Semaphore::new(limit.max(1))),
            idle_limit: AtomicUsize::new(self.pool.idle_limit.load(Ordering::Relaxed)),
            row_limit: AtomicUsize::new(self.pool.row_limit.load(Ordering::Relaxed)),
            aliases: Mutex::new(self.pool.lock_aliases().take()),
            rotation: AtomicU64::new(self.pool.rotation.load(Ordering::Relaxed)),
            wake: Notify::new(),
            first: AtomicU64::new(self.pool.first.load(Ordering::Relaxed)),
            timeout: AtomicU64::new(self.pool.timeout.load(Ordering::Relaxed)),
            alive: AtomicBool::new(true),
            runtime: self.pool.runtime.clone(),
        });
        rotate(pool.clone());
        let delay = self.delay;
        let estimates = self.estimates.clone();
        drop(self);
        PgStorage {
            pool,
            delay,
            estimates,
        }
    }

    /// Keeps at most `limit` read connections idle for reuse, zero closing each after its read.
    pub fn with_read_idle_connections(self, limit: usize) -> Self {
        self.pool.idle_limit.store(limit, Ordering::Relaxed);
        self.pool.lock_idle().truncate(limit);
        self
    }

    /// Gives a read `timeout` before it is refused, zero for none, set in each read's own transaction.
    pub fn with_read_timeout(self, timeout: Duration) -> Self {
        let millis = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self.pool.timeout.store(millis, Ordering::Relaxed);
        self
    }

    /// Keeps the planner's estimates as `cache` says instead of the defaults.
    #[cfg(feature = "internals")]
    pub fn with_estimate_cache(mut self, cache: estimate_cache::EstimateCache) -> Self {
        self.estimates = Arc::new(cache);
        self
    }

    /// The planner's estimates already answered.
    #[cfg(feature = "internals")]
    pub fn estimate_cache(&self) -> &estimate_cache::EstimateCache {
        &self.estimates
    }

    /// Mint a fresh alias every `every`.
    pub fn with_rotation(self, every: Duration) -> Self {
        self.pool
            .rotation
            .store(every.as_millis().max(1) as u64, Ordering::Relaxed);
        self
    }

    /// The first alias's consistent point, where the feed starts.
    pub fn first_position(&self) -> Position {
        Position(u128::from(self.pool.first.load(Ordering::Relaxed)))
    }

    /// The current alias's consistent point, `None` until the feed passes the first.
    pub fn alias_position(&self) -> Option<Position> {
        self.pool
            .lock_aliases()
            .current
            .as_ref()
            .map(|alias| alias.lsn)
    }

    /// Runs one plain read with no snapshot on a pooled connection, inside a transaction when there is a timeout.
    #[cfg(feature = "internals")]
    pub async fn simple_query(&self, sql: &str) -> Result<Vec<TextRow>, StorageError> {
        let pool = self.pool.clone();
        let sql = sql.to_owned();
        run_on(&self.pool.runtime, async move {
            let (before, after) = match pool.timeout() {
                Some(limit) => (
                    vec![
                        "BEGIN READ ONLY".to_owned(),
                        format!("SET LOCAL statement_timeout = {}", limit.as_millis()),
                    ],
                    vec!["COMMIT".to_owned()],
                ),
                None => (Vec::new(), Vec::new()),
            };
            pool.run("a statement", &before, &[sql], &after)
                .await
                .map(only)
        })
        .await
    }
}

impl Storage for PgStorage {
    /// One read-only `REPEATABLE READ` transaction on the current alias's snapshot, positioned at its consistent point.
    async fn select(&self, query: &SingleTableReadQuery) -> Result<Fetched, StorageError> {
        self.select_shared(Arc::new(query.clone())).await
    }

    /// The read as a task of the pool, the shared query moved into it.
    async fn select_shared(
        &self,
        query: Arc<SingleTableReadQuery>,
    ) -> Result<Fetched, StorageError> {
        let pool = self.pool.clone();
        let delay = self.delay;
        run_on(&self.pool.runtime, async move {
            let (alias, catalog) = pool.current_alias()?;
            let table = table_of(&catalog, &query)?;
            let row_limit = pool.row_limit.load(Ordering::Relaxed);
            let mut sql = sql::select_sql(&query, table);
            if query.limit == u32::MAX {
                sql.push_str(&format!(" LIMIT {}", row_limit + 1));
            }
            let what = format!("a read on `{}`", query.table);
            let rows = pool.read(&alias, &what, &sql, delay).await?;
            if rows.len() > row_limit {
                log::warn!(
                    "read on `{}` returned more than {} rows; refused",
                    query.table,
                    row_limit
                );
                return Err(StorageError::refused(format!(
                    "a read on `{}` returned more than {} rows",
                    query.table, row_limit
                )));
            }
            if rows.len() >= row_limit / 5 {
                log::info!("read on `{}` returned {} rows", query.table, rows.len());
            }
            let rows = rows
                .iter()
                .map(|row| decode_row(row, table))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Fetched {
                rows,
                at: alias.lsn,
            })
        })
        .await
    }

    /// Counts at most `cap` matching rows, inner edges as `EXISTS`, on the snapshot a read would use.
    async fn count(&self, query: &MultiTableReadQuery, cap: u64) -> Result<u64, StorageError> {
        let pool = self.pool.clone();
        let query = query.clone();
        run_on(&self.pool.runtime, async move {
            let (alias, catalog) = pool.current_alias()?;
            let sql = sql::count_sql(&query, &catalog, cap).map_err(StorageError)?;
            let what = format!("counting the rows of `{}`", query.main_table.table);
            let rows = pool.read(&alias, &what, &sql, None).await?;
            let text = rows
                .first()
                .and_then(|row| row.get(0))
                .ok_or_else(|| StorageError("the count returned no row".to_owned()))?;
            let count: i64 = text
                .parse()
                .map_err(|_| StorageError(format!("`{text}` is not a count")))?;
            Ok(count.max(0) as u64)
        })
        .await
    }

    /// Postgres's estimate of the count, from the estimate cache where it can be and one batch for the rest, tables' sizes read first when due.
    async fn estimate(&self, query: &MultiTableReadQuery, cap: u64) -> Result<u64, StorageError> {
        let pool = self.pool.clone();
        let cache = self.estimates.clone();
        let query = query.clone();
        run_on(&self.pool.runtime, async move {
            let catalog = pool.lock_aliases().catalog.clone();
            let estimation = estimate::Estimation::new(&query, &catalog).map_err(StorageError)?;
            if cache.sizes_due() {
                match pool
                    .run(
                        "reading the tables' sizes",
                        &[],
                        &[estimate_cache::SIZES_SQL.to_owned()],
                        &[],
                    )
                    .await
                    .map(only)
                {
                    Ok(rows) => cache.sizes(rows.iter().map(|row| {
                        let field = |index: usize| row.get(index).unwrap_or_default().to_owned();
                        (field(0), field(1), field(2))
                    })),
                    Err(error) => log::warn!("reading the tables' sizes failed: {error}"),
                }
            }
            let what = format!("estimating the rows of `{}`", query.main_table.table);
            let rows = estimated(&pool, &cache, &estimation, &what).await?;
            Ok(estimate::capped(rows, cap))
        })
        .await
    }

    /// Flip to the newest minted alias the stream has passed.
    fn advance(&self, feed: Position) {
        self.pool.lock_aliases().advance(feed);
    }


    /// The current alias's consistent point; zero while there is none.
    fn floor(&self) -> Position {
        self.alias_position().unwrap_or_default()
    }
}

/// The rows `estimation` puts its tree at, answered from `cache`, from another batch's ask, or asked in one batch, a lost ask retried once.
async fn estimated(
    pool: &Pool,
    cache: &estimate_cache::EstimateCache,
    estimation: &estimate::Estimation,
    what: &str,
) -> Result<f64, StorageError> {
    use estimate_cache::{Answer, EstimateKey, Lookup};
    let statements = estimation.statements();
    let columns = estimation.columns();
    let keys: Vec<(&str, EstimateKey)> = statements
        .iter()
        .map(|(table, sql)| (table.as_str(), EstimateKey::statement(sql)))
        .chain(
            columns
                .iter()
                .map(|(table, column)| (table.as_str(), EstimateKey::column(table, column))),
        )
        .collect();
    let mut answers: Vec<Option<Answer>> = vec![None; keys.len()];
    let mut failure = None;
    for _ in 0..2 {
        let missing: Vec<usize> = (0..keys.len())
            .filter(|&at| answers[at].is_none())
            .collect();
        if missing.is_empty() {
            break;
        }
        let wanted: Vec<(&str, EstimateKey)> = missing.iter().map(|&at| keys[at]).collect();
        let mut asking = Vec::new();
        let mut waiting = Vec::new();
        for (&at, found) in missing.iter().zip(cache.lookup(&wanted)) {
            match found {
                Lookup::Known(answer) => answers[at] = Some(answer),
                Lookup::Wait(answer) => waiting.push((at, answer)),
                Lookup::Ask(ask) => asking.push((at, ask)),
            }
        }
        if !asking.is_empty() {
            ask(pool, cache, estimation, what, asking, &mut answers).await?;
        }
        for (at, mut answer) in waiting {
            let seen = match answer.wait_for(Option::is_some).await {
                Ok(seen) => seen.clone(),
                Err(_) => None,
            };
            match seen {
                Some(Ok(seen)) => answers[at] = Some(seen),
                Some(Err(error)) => failure = Some(error),
                None => {}
            }
        }
    }
    let mut explained = Vec::with_capacity(statements.len());
    let mut stats = std::collections::HashMap::new();
    for (at, answer) in answers.into_iter().enumerate() {
        match answer {
            Some(Answer::Rows(rows)) => explained.push(rows),
            Some(Answer::Stats(Some(found))) => {
                stats.insert(columns[at - statements.len()].clone(), found);
            }
            Some(Answer::Stats(None)) => {}
            None => {
                return Err(StorageError(failure.unwrap_or_else(|| {
                    format!("{what}: an estimate was not answered")
                })));
            }
        }
    }
    estimation
        .evaluate(&explained, &stats)
        .map_err(StorageError)
}

/// Asks `asking` of `pool` in one batch, handing each answer to `cache`, or the failure to every ask.
async fn ask(
    pool: &Pool,
    cache: &estimate_cache::EstimateCache,
    estimation: &estimate::Estimation,
    what: &str,
    asking: Vec<(usize, estimate_cache::Asking)>,
    answers: &mut [Option<estimate_cache::Answer>],
) -> Result<(), StorageError> {
    let statements = estimation.statements();
    let columns = estimation.columns();
    let asked: Vec<&str> = asking
        .iter()
        .filter(|(at, _)| *at < statements.len())
        .map(|(at, _)| statements[*at].1.as_str())
        .collect();
    let stats_of: Vec<(&str, &str)> = asking
        .iter()
        .filter(|(at, _)| *at >= statements.len())
        .map(|(at, _)| {
            let (table, column) = &columns[at - statements.len()];
            (table.as_str(), column.as_str())
        })
        .collect();
    let batch = estimate::batch(&asked, &stats_of);
    let parsed = match pool.run(what, &[], &batch, &[]).await {
        Ok(results) => {
            estimate::parse(results, asked.len(), !stats_of.is_empty()).map_err(StorageError)
        }
        Err(error) => Err(error),
    };
    let (rows, stats) = match parsed {
        Ok(parsed) => parsed,
        Err(error) => {
            for (_, ask) in asking {
                cache.answer(ask, Err(error.to_string()));
            }
            return Err(error);
        }
    };
    let mut rows = rows.into_iter();
    for (at, ask) in asking {
        let answer = match at.checked_sub(statements.len()) {
            None => estimate_cache::Answer::Rows(rows.next().unwrap_or_default()),
            Some(column) => estimate_cache::Answer::Stats(stats.get(&columns[column]).copied()),
        };
        answers[at] = Some(answer);
        cache.answer(ask, Ok(answer));
    }
    Ok(())
}

impl Pool {
    /// The aliases, read through a poisoned lock since they are only ever changed whole.
    fn lock_aliases(&self) -> std::sync::MutexGuard<'_, Aliases> {
        self.aliases
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The idle connections, likewise.
    fn lock_idle(&self) -> std::sync::MutexGuard<'_, Vec<Client>> {
        self.idle
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The current alias and its catalog, or an error until the feed has passed the first one.
    fn current_alias(&self) -> Result<(Arc<Alias>, Arc<Catalog>), StorageError> {
        let aliases = self.lock_aliases();
        let alias = aliases.current.clone().ok_or_else(|| {
            StorageError("no snapshot at or below the stream's position yet".to_owned())
        })?;
        Ok((alias, aliases.catalog.clone()))
    }

    /// A permit to hold a connection.
    async fn permit(&self) -> Result<tokio::sync::OwnedSemaphorePermit, StorageError> {
        self.permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| StorageError("the read pool is closed".to_owned()))
    }

    /// An idle connection still open, or a new one, letting go of any that ended while idle.
    async fn acquire(&self) -> Result<Client, StorageError> {
        loop {
            let idle = self.lock_idle().pop();
            match idle {
                Some(client) if client.is_closed() => continue,
                Some(client) => return Ok(client),
                None => return open(&self.read_config(), &self.runtime).await,
            }
        }
    }

    /// How long a read may take, when a limit is set.
    fn timeout(&self) -> Option<Duration> {
        match self.timeout.load(Ordering::Relaxed) {
            0 => None,
            millis => Some(Duration::from_millis(millis)),
        }
    }

    /// How a read's connection opens, with the keepalive and the read timeout as its connect limit.
    fn read_config(&self) -> Config {
        let mut config = self.read_config.clone();
        if let Some(limit) = self.timeout() {
            config.connect_timeout(limit);
        }
        config
    }

    /// Runs `statements` between `before` and `after` on a pooled connection, in one round trip within the read timeout.
    async fn run(
        &self,
        what: &str,
        before: &[String],
        statements: &[String],
        after: &[String],
    ) -> Result<Vec<Vec<TextRow>>, StorageError> {
        let _permit = self.permit().await?;
        let limit = self.timeout();
        let work = async {
            let client = self.acquire().await?;
            let batch = before
                .iter()
                .chain(statements)
                .chain(after)
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join("; ");
            match client.simple_query(&batch).await {
                Ok(messages) => {
                    self.release(client);
                    let results = per_statement(messages);
                    let wanted = before.len()..before.len() + statements.len();
                    results.get(wanted).map(<[_]>::to_vec).ok_or_else(|| {
                        StorageError(format!(
                            "{} results for a batch of {} statements",
                            results.len(),
                            before.len() + statements.len() + after.len()
                        ))
                    })
                }
                Err(error) => match limit {
                    Some(limit) if error.code() == Some(&SqlState::QUERY_CANCELED) => {
                        Err(timed_out(what, limit))
                    }
                    _ => Err(error.into()),
                },
            }
        };
        match limit {
            None => work.await,
            Some(limit) => match tokio::time::timeout(limit, work).await {
                Ok(outcome) => outcome,
                Err(_) => Err(timed_out(what, limit)),
            },
        }
    }

    /// Keeps the connection for the next read after a successful batch, dropping it after a failed one.
    fn release(&self, client: Client) {
        let mut idle = self.lock_idle();
        if idle.len() < self.idle_limit.load(Ordering::Relaxed) {
            idle.push(client);
        }
    }

    /// Runs `sql` in a read-only transaction on the alias's snapshot, its rows as text.
    async fn read(
        &self,
        alias: &Alias,
        what: &str,
        sql: &str,
        delay: Option<Duration>,
    ) -> Result<Vec<TextRow>, StorageError> {
        let mut before = vec![
            "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY".to_owned(),
            format!(
                "SET TRANSACTION SNAPSHOT '{}'",
                alias.snapshot.replace('\'', "''")
            ),
        ];
        if let Some(limit) = self.timeout() {
            before.push(format!(
                "SET LOCAL statement_timeout = {}",
                limit.as_millis()
            ));
        }
        if let Some(delay) = delay {
            before.push(format!("SELECT pg_sleep({})", delay.as_secs_f64()));
        }
        self.run(what, &before, &[sql.to_owned()], &["COMMIT".to_owned()])
            .await
            .map(only)
    }
}

/// Run `work` as a task of `runtime` and wait for its result here.
async fn run_on<T: Send + 'static>(
    runtime: &Handle,
    work: impl std::future::Future<Output = Result<T, StorageError>> + Send + 'static,
) -> Result<T, StorageError> {
    match runtime.spawn(work).await {
        Ok(outcome) => outcome,
        Err(error) => Err(StorageError(format!("the read task ended: {error}"))),
    }
}

/// Each statement's rows of a simple-query batch, split at every `CommandComplete`.
fn per_statement(messages: Vec<SimpleQueryMessage>) -> Vec<Vec<TextRow>> {
    let mut results = Vec::new();
    let mut rows = Vec::new();
    for message in messages {
        match message {
            SimpleQueryMessage::Row(row) => rows.push(TextRow::from(&row)),
            SimpleQueryMessage::CommandComplete(_) => results.push(std::mem::take(&mut rows)),
            _ => {}
        }
    }
    results
}

/// The rows of a batch's only statement.
fn only(mut results: Vec<Vec<TextRow>>) -> Vec<TextRow> {
    results.pop().unwrap_or_default()
}

/// The table of `query` in `catalog`.
fn table_of<'a>(
    catalog: &'a Catalog,
    query: &SingleTableReadQuery,
) -> Result<&'a DbTable, StorageError> {
    catalog
        .table(query.table.as_str())
        .ok_or_else(|| StorageError(format!("table `{}` is not in the catalog", query.table)))
}

/// Mints aliases every rotation until the storage drops, pausing while enough wait and minting at once when rung.
fn rotate(pool: Arc<Pool>) {
    let runtime = pool.runtime.clone();
    runtime.spawn(async move {
        while pool.alive.load(Ordering::Relaxed) {
            let every = Duration::from_millis(pool.rotation.load(Ordering::Relaxed));
            let rung = tokio::select! {
                _ = tokio::time::sleep(every) => false,
                _ = pool.wake.notified() => true,
            };
            if !pool.alive.load(Ordering::Relaxed) {
                break;
            }
            if !rung && pool.lock_aliases().waiting.len() >= WAITING_ALIASES {
                continue;
            }
            match mint(&pool.config).await {
                Ok(fresh) => pool.lock_aliases().waiting.push_back(Arc::new(fresh)),
                Err(error) => {
                    log::warn!("snapshot minting failed, keeping the current alias: {error}")
                }
            }
        }
    });
}

/// Open one connection and drive it as a task of `runtime`.
async fn open(config: &Config, runtime: &Handle) -> Result<Client, StorageError> {
    let (client, connection) = config.connect(NoTls).await?;
    runtime.spawn(async move {
        if let Err(error) = connection.await {
            log::warn!("postgres connection ended: {error}");
        }
    });
    Ok(client)
}

/// Parse Postgres's `X/Y`.
pub fn parse_lsn(text: &str) -> Result<Position, StorageError> {
    crate::sync::pg::lsn::parse(text)
        .ok_or_else(|| StorageError(format!("unreadable WAL location `{text}`")))
}

/// One result row as the engine's key and image, names taken from the catalog.
fn decode_row(
    row: &TextRow,
    table: &DbTable,
) -> Result<(DataFrameKey, DataFrameRow), StorageError> {
    let schema = table.row_schema().clone();
    let mut values = Vec::with_capacity(schema.len());
    for (index, column) in schema.names().iter().enumerate() {
        let declared = &table.columns[column].r#type;
        let value = match row.get(index) {
            Some(text) => decode_text(text, declared)?,
            None => Value::Null,
        };
        values.push(value);
    }
    let data = RowData::with_schema(schema, values);
    let key = DataFrameKey::with_schema(
        table.key_schema().clone(),
        table
            .pkey
            .iter()
            .map(|column| data[column].clone())
            .collect(),
    );
    Ok((key, DataFrameRow::from(data)))
}

/// One column of a result row in its text form, decoded by the cast its declared type was read with ([`sql::select_expr`]): a time column as Postgres's own integer, a JSON column as Postgres's own text of it, a list or map column as JSON text, the rest in Postgres's text form for the cast type.
fn decode_text(text: &str, declared: &ValueType) -> Result<Value, StorageError> {
    let unreadable = || StorageError(format!("`{text}` is not a {declared:?}"));
    Ok(match declared {
        ValueType::Int => Value::Int(text.parse().map_err(|_| unreadable())?),
        ValueType::Timestamp => Value::Timestamp(Timestamp(text.parse().map_err(|_| unreadable())?)),
        ValueType::Day => Value::Day(Day(text.parse().map_err(|_| unreadable())?)),
        ValueType::Time => Value::Time(Time(text.parse().map_err(|_| unreadable())?)),
        ValueType::Float => Value::Float(text.parse().map_err(|_| unreadable())?),
        ValueType::Numeric => Value::Numeric(Numeric::parse(text).map_err(|_| unreadable())?),
        ValueType::String | ValueType::Json => Value::String(text.to_owned()),
        ValueType::List(inner) => text::json_list(text, inner),
        ValueType::Bool => Value::Bool(match text {
            "t" | "true" => true,
            "f" | "false" => false,
            _ => return Err(unreadable()),
        }),
    })
}

#[cfg(test)]
mod tests;
