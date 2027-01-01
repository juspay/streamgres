//! The change feed, each write positioned at the end of its commit record; how the position moves and how a silent feed is detected are in docs/design.md under The feed.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use pgoutput::events::base::event::BaseEvent;
use pgoutput::events::base::tuple_data::{
    OldDataOrPrimaryKeyTupleData, TupleData, TupleDataColumn,
};
use pgoutput::events::event::{Event, EventType};
use pgoutput::options::{BinaryValueTraitOff, StreamingValueTraitOff};
use pgwire_replication::{ReplicationClient, ReplicationConfig, ReplicationEvent, TlsConfig};
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tokio_postgres::Client;
use tokio_postgres::config::Host;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::PgLsn;

use crate::model::{
    Catalog, ColumnName, DataFrameKey, DataFrameRow, DbTable, DeleteQuery, InsertQuery, Numeric, Position,
    RowData, TableName, UpdateQuery, Value, ValueType, WriteQuery,
};
use crate::sync::service::Transaction as Committed;
#[cfg(feature = "internals")]
use crate::sync::service::Command;
use crate::sync::storage::StorageError;

/// The message set the feed asks for: text values and whole transactions.
type Decoded = Event<BinaryValueTraitOff, StreamingValueTraitOff>;

/// One decoded tuple, per column a value, `NULL` or an unchanged marker.
type Columns = TupleData<BinaryValueTraitOff>;


/// How long a poll waits for the feed to reach the server's position.
#[cfg(feature = "internals")]
const POLL_WAIT: Duration = Duration::from_secs(10);

/// How long the feed may hear nothing before the server is asked whether the slot is still held.
const SILENCE: Duration = Duration::from_secs(10);

/// How long the server is given to say whether the slot is held.
const ASK_WAIT: Duration = Duration::from_secs(5);

/// One poll's writes in commit order with their positions, and the position delivered up to.
#[derive(Debug)]
#[cfg(feature = "internals")]
pub struct Batch {
    pub writes: Vec<(WriteQuery, Position)>,
    pub progress: Position,
}

/// One decoded transaction: its commit position, its catalog writes and when it committed.
#[derive(Debug)]
pub struct Transaction {
    pub at: Position,
    pub writes: Vec<WriteQuery>,
    pub committed_at_micros: i64,
}

/// One published table as the feed described it, mapped to its catalog table when there is one.
struct Relation {
    table: Option<TableName>,
    columns: Vec<Described>,
}

/// One column of a published table as the feed described it.
struct Described {
    name: ColumnName,
}

/// Maps decoded messages onto catalog writes, tracking announced relations and the open transaction.
pub struct Decoder {
    catalog: Arc<Catalog>,
    relations: HashMap<i32, Relation>,
    pending: Vec<WriteQuery>,
    /// The table shapes the engine started with: a changed shape stops the feed, and the engine restarts on the new schema.
    shape_watch: Option<ShapeWatch>,
}

/// The shapes a library feed compares each announced table against, and the schemas they cover.
struct ShapeWatch {
    shapes: Arc<super::Shapes>,
    schemas: Vec<String>,
}

impl Decoder {
    /// A decoder over `catalog` that hears of no schema change.
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Decoder {
            catalog,
            relations: HashMap::new(),
            pending: Vec::new(),
            shape_watch: None,
        }
    }

    /// A decoder over `catalog` that stops with an error when a table of `schemas` is announced with a shape other than `shapes`.
    pub fn watching(catalog: Arc<Catalog>, shapes: Arc<super::Shapes>, schemas: Vec<String>) -> Self {
        Decoder {
            shape_watch: Some(ShapeWatch { shapes, schemas }),
            ..Self::new(catalog)
        }
    }

    /// The catalog as the feed has it.
    #[cfg(feature = "internals")]
    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Absorb one event; a `Commit` yields the finished transaction.
    pub fn absorb(&mut self, event: ReplicationEvent) -> Result<Option<Transaction>, StorageError> {
        match event {
            ReplicationEvent::Begin { .. } => {
                self.pending.clear();
                Ok(None)
            }
            ReplicationEvent::Commit {
                end_lsn,
                commit_time_micros,
                ..
            } => Ok(Some(Transaction {
                at: position(end_lsn),
                writes: std::mem::take(&mut self.pending),
                committed_at_micros: commit_time_micros,
            })),
            ReplicationEvent::XLogData { data, .. } => {
                self.decode(&data)?;
                Ok(None)
            }
            ReplicationEvent::Message { .. }
            | ReplicationEvent::KeepAlive { .. }
            | ReplicationEvent::StoppedAt { .. } => Ok(None),
        }
    }

    /// Map one `pgoutput` row message onto the pending transaction.
    fn decode(&mut self, data: &Bytes) -> Result<(), StorageError> {
        let Some((&tag, body)) = data.split_first() else {
            return Err(StorageError("empty pgoutput message".to_owned()));
        };
        let kind = EventType::from_char(tag)
            .ok_or_else(|| StorageError(format!("unknown pgoutput message `{}`", tag as char)))?;
        let event = Decoded::parse(&kind, body).map_err(StorageError)?;
        let Event::Base(event) = event else {
            return Ok(());
        };
        if let BaseEvent::Relation(relation) = &event {
            if let Some(watch) = &self.shape_watch {
                watch.check(&relation.relation_namespace, &relation.name, relation.columns.iter().map(|column| (column.name.as_str(), column.oid, column.type_modifier)))?;
            }
            let qualified = format!("{}.{}", relation.relation_namespace, relation.name);
            let declared = self.catalog.table(&qualified).or_else(|| {
                (relation.relation_namespace == "public")
                    .then(|| self.catalog.table(&relation.name))
                    .flatten()
            });
            if self.shape_watch.is_some()
                && let Some(table) = declared
            {
                check_relation_key(
                    &relation.relation_namespace,
                    &relation.name,
                    table,
                    relation.replica_identity,
                    relation.columns.iter().map(|column| (column.name.as_str(), column.flags)),
                )?;
            }
            self.relations.insert(
                relation.oid,
                Relation {
                    table: declared.map(|table| table.name.clone()),
                    columns: relation
                        .columns
                        .iter()
                        .map(|column| Described {
                            name: ColumnName::from(column.name.as_str()),
                        })
                        .collect(),
                },
            );
            return Ok(());
        }
        let writes = self.writes_of(&event)?;
        self.pending.extend(writes);
        Ok(())
    }

    /// The writes one row message stands for: none for an unknown table, two for a key change.
    #[allow(clippy::too_many_lines)]
    fn writes_of(
        &self,
        event: &BaseEvent<BinaryValueTraitOff, StreamingValueTraitOff>,
    ) -> Result<Vec<WriteQuery>, StorageError> {
        match event {
            BaseEvent::Insert(insert) => {
                let Some((table, columns)) = self.declared(insert.oid) else {
                    return Ok(Vec::new());
                };
                let row = image(table, columns, &insert.data)?;
                Ok(vec![WriteQuery::Insert(InsertQuery {
                    table: table.name.clone(),
                    pkey_value: key_of(&row, table),
                    record: row,
                })])
            }
            BaseEvent::Update(update) => {
                let Some((table, columns)) = self.declared(update.oid) else {
                    return Ok(Vec::new());
                };
                let new = image(table, columns, &update.data)?;
                let new_key = key_of(&new, table);
                let old_key = match &update.old_data_or_primary_key {
                    Some(OldDataOrPrimaryKeyTupleData::PrimaryKeyTupleData(old))
                    | Some(OldDataOrPrimaryKeyTupleData::OldTupleData(old)) => {
                        Some(old_key(table, columns, old)?)
                    }
                    None => None,
                };
                match old_key.filter(|old_key| *old_key != new_key) {
                    Some(old_key) => Ok(vec![
                        WriteQuery::Delete(DeleteQuery {
                            table: table.name.clone(),
                            pkey_value: old_key,
                        }),
                        WriteQuery::Insert(InsertQuery {
                            table: table.name.clone(),
                            pkey_value: new_key,
                            record: new,
                        }),
                    ]),
                    None => Ok(vec![WriteQuery::Update(UpdateQuery {
                        table: table.name.clone(),
                        pkey_value: new_key,
                        record: new,
                    })]),
                }
            }
            BaseEvent::Delete(delete) => {
                let Some((table, columns)) = self.declared(delete.oid) else {
                    return Ok(Vec::new());
                };
                let old = match &delete.old_data_or_primary_key {
                    Some(OldDataOrPrimaryKeyTupleData::PrimaryKeyTupleData(old))
                    | Some(OldDataOrPrimaryKeyTupleData::OldTupleData(old)) => old,
                    None => {
                        return Err(StorageError(format!(
                            "a DELETE on `{}` arrived without its key; the table needs a primary key or REPLICA IDENTITY",
                            table.name
                        )));
                    }
                };
                Ok(vec![WriteQuery::Delete(DeleteQuery {
                    table: table.name.clone(),
                    pkey_value: old_key(table, columns, old)?,
                })])
            }
            BaseEvent::Truncate(truncate) => {
                if truncate.oids.iter().any(|oid| self.declared(*oid).is_some()) {
                    Err(StorageError(
                        "TRUNCATE on a published table is not supported: the frames cannot follow it"
                            .to_owned(),
                    ))
                } else {
                    Ok(Vec::new())
                }
            }
            BaseEvent::Relation(_)
            | BaseEvent::Begin(_)
            | BaseEvent::Commit(_)
            | BaseEvent::Type(_) => Ok(Vec::new()),
        }
    }

    /// The catalog table and column order of relation `oid`, when both are known.
    fn declared(&self, oid: i32) -> Option<(&DbTable, &[Described])> {
        let relation = self.relations.get(&oid)?;
        let table = self.catalog.table(relation.table.as_ref()?.as_str())?;
        Some((table, &relation.columns))
    }
}

/// The change feed over one slot, either polled on one thread or split so transport and decoding run apart.
#[cfg(feature = "internals")]
pub struct PgStream {
    transport: Transport,
    feed: Feed,
    client: Client,
}

/// The replication connection of a feed, with how to reach the same server to ask about the slot.
pub struct Transport {
    feed: ReplicationClient,
    config: tokio_postgres::Config,
    slot: String,
}

/// A feed's silence: when it was last heard and when the server was last asked.
struct Silence {
    heard: Instant,
    asked: Instant,
}

impl Silence {
    /// A feed heard just now.
    fn new() -> Self {
        let now = Instant::now();
        Silence {
            heard: now,
            asked: now,
        }
    }

    /// The feed was heard.
    fn heard(&mut self) {
        self.heard = Instant::now();
    }

    /// Whether to ask about the slot now, noting the ask so the next is due half a silence later.
    fn due(&mut self, now: Instant) -> bool {
        let due = now.duration_since(self.heard) >= SILENCE
            && now.duration_since(self.asked) >= SILENCE / 2;
        if due {
            self.asked = now;
        }
        due
    }
}

/// The decoding half of a feed: raw events in, catalog writes and the delivered position out.
pub struct Feed {
    decoder: Decoder,
    progress: Position,
}

impl Transport {
    /// Opens the replication connection on an existing `slot`, a missing slot being an error since recreating it would skip changes.
    pub async fn open(dsn: &str, slot: &str, publication: &str) -> Result<Self, StorageError> {
        let config: tokio_postgres::Config = dsn.parse()?;
        require_slot(&config, slot).await?;
        Self::connect(config, slot, publication).await
    }

    /// Opens the feed with the slot first moved up to `start`, so nothing the first snapshot holds is streamed again.
    pub async fn open_from(
        dsn: &str,
        slot: &str,
        publication: &str,
        start: Position,
    ) -> Result<Self, StorageError> {
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = require_slot(&config, slot).await?;
        advance_slot(&client, slot, start).await?;
        Self::connect(config, slot, publication).await
    }

    /// Checks `publication` exists and creates this process's slot before the first snapshot, never creating publications.
    pub async fn prepare(dsn: &str, slot: &str, publication: &str) -> Result<(), StorageError> {
        let config: tokio_postgres::Config = dsn.parse()?;
        prepare_slot(&config, slot, publication).await.map(drop)
    }

    /// Drops our own slots inactive for at least `age`, on Postgres 17 and later only; zero disables it.
    pub async fn cleanup_inactive_slots(dsn: &str, age: Duration) -> Result<(), StorageError> {
        if age.is_zero() {
            return Ok(());
        }
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = super::open(&config, &tokio::runtime::Handle::current()).await?;
        let version: i32 = client
            .query_one("SELECT current_setting('server_version_num')::int", &[])
            .await?
            .get(0);
        if version < 170_000 {
            return Err(StorageError(format!(
                "cleaning up inactive slots requires PostgreSQL 17 or later (server is {version}); earlier versions have no inactive_since timestamp, so safe age-bounded cleanup is impossible"
            )));
        }
        let age_ms = i64::try_from(age.as_millis()).unwrap_or(i64::MAX);
        let prefix = "streamgres_slot_";
        let slots = client
            .query(
                "SELECT slot_name FROM pg_replication_slots \
                 WHERE left(slot_name, length($1)) = $1 \
                   AND NOT temporary AND NOT active \
                 AND inactive_since <= clock_timestamp() - $2::bigint * interval '1 millisecond'",
                &[&prefix, &age_ms],
            )
            .await?;
        for row in slots {
            let slot: String = row.get(0);
            match client
                .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
                .await
            {
                Ok(_) => log::info!("dropped inactive replication slot {slot} after {age:?}"),
                // A feed may have claimed the slot since the query, and Postgres refuses to drop an active one.
                Err(error) if error.code() == Some(&SqlState::OBJECT_IN_USE) => {
                    log::info!(
                        "inactive replication slot {slot} became active during cleanup; keeping it"
                    )
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Whether `slot` exists at `dsn`.
    pub async fn slot_exists(dsn: &str, slot: &str) -> Result<bool, StorageError> {
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = super::open(&config, &tokio::runtime::Handle::current()).await?;
        Ok(client
            .query_opt(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await?
            .is_some())
    }

    /// Drops `slot`, ending the walsender holding it first.
    pub async fn drop_slot_only(dsn: &str, slot: &str) -> Result<(), StorageError> {
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = super::open(&config, &tokio::runtime::Handle::current()).await?;
        client
            .execute(
                "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = $1 AND active_pid IS NOT NULL",
                &[&slot],
            )
            .await?;
        let mut attempts = 0;
        loop {
            let dropped = client
                .execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
                    &[&slot],
                )
                .await;
            match dropped {
                Ok(_) => break,
                Err(_) if attempts < 40 => {
                    attempts += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// The replication connection on `slot`, streaming `publication`.
    async fn connect(
        config: tokio_postgres::Config,
        slot: &str,
        publication: &str,
    ) -> Result<Self, StorageError> {
        let feed = ReplicationClient::connect(replication_config(&config, slot, publication))
            .await
            .map_err(|error| StorageError(format!("replication connection: {error}")))?;
        Ok(Transport {
            feed,
            config,
            slot: slot.to_owned(),
        })
    }

    /// Whether a walsender still holds the slot, asked on a fresh connection, no answer counting as yes.
    async fn slot_is_held(&self) -> bool {
        let asked = tokio::time::timeout(ASK_WAIT, async {
            let client = super::open(&self.config, &tokio::runtime::Handle::current()).await?;
            let row = client
                .query_opt(
                    "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                    &[&self.slot],
                )
                .await?;
            Ok::<bool, StorageError>(row.is_some_and(|row| row.get(0)))
        })
        .await;
        match asked {
            Ok(Ok(held)) => held,
            Ok(Err(error)) => {
                log::warn!("asking whether slot {} is held failed: {error}", self.slot);
                true
            }
            Err(_) => {
                log::warn!(
                    "the server did not say whether slot {} is held within {ASK_WAIT:?}",
                    self.slot
                );
                true
            }
        }
    }

    /// Tell the slot that everything up to `at` has been received.
    fn acknowledge(&mut self, at: Position) {
        self.feed
            .update_applied_lsn(pgwire_replication::Lsn(crate::sync::pg::lsn::wal(at)));
    }

    /// Streams until `out` closes or the connection ends, confirming positions and sending a position mark every `every`.
    #[cfg(feature = "internals")]
    pub async fn stream(
        self,
        every: Duration,
        feed: &mut Feed,
        out: mpsc::Sender<Committed>,
    ) -> Result<(), StorageError> {
        let (_stop, stop_rx) = watch::channel(false);
        self.stream_with_shutdown(every, feed, out, stop_rx)
            .await
    }

    /// [`Transport::stream`], also returning when `shutdown` is set so the connection closes before the slot is removed.
    pub async fn stream_with_shutdown(
        mut self,
        every: Duration,
        feed: &mut Feed,
        out: mpsc::Sender<Committed>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), StorageError> {
        let mut ticker = tokio::time::interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut watch = Silence::new();
        loop {
            let event = tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_ok() && *shutdown.borrow() {
                        return Ok(());
                    }
                    continue;
                }
                _ = ticker.tick() => {
                    let position = feed.progress();
                    if position > Position(0) && out.send(Committed::mark(position)).await.is_err() {
                        return Ok(());
                    }
                    if watch.due(Instant::now()) && !self.slot_is_held().await {
                        log::warn!(
                            "the change feed has been silent for {:.0} s at {position} and no walsender holds slot {}; giving the connection up",
                            watch.heard.elapsed().as_secs_f64(),
                            self.slot
                        );
                        return Ok(());
                    }
                    continue;
                }
                event = self.feed.recv() => event,
            };
            let event = match event {
                Ok(Some(event)) => event,
                Ok(None) => return Ok(()),
                Err(error) => {
                    log::warn!("change feed ended: {error}");
                    return Ok(());
                }
            };
            watch.heard();
            let transaction = feed.absorb(event)?;
            self.acknowledge(feed.progress());
            let Some(transaction) = transaction else {
                continue;
            };
            let committed = Committed {
                writes: transaction.writes,
                at: transaction.at,
                progress: feed.progress(),
                received: Instant::now(),
                committed_at_micros: transaction.committed_at_micros,
            };
            if out.send(committed).await.is_err() {
                return Ok(());
            }
        }
    }
}

/// Requires `publication` and creates `slot`, returning the connection used.
async fn prepare_slot(
    config: &tokio_postgres::Config,
    slot: &str,
    publication: &str,
) -> Result<Client, StorageError> {
    let client = super::open(config, &tokio::runtime::Handle::current()).await?;
    let published = client
        .query_opt(
            "SELECT 1 FROM pg_publication WHERE pubname = $1",
            &[&publication],
        )
        .await?
        .is_some();
    if !published {
        return Err(StorageError(format!(
            "publication `{publication}` does not exist; create it before starting streamgres (for example, on the primary: CREATE PUBLICATION \"{publication}\" FOR ALL TABLES)"
        )));
    }
    let exists = client
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await?
        .is_some();
    if !exists {
        client
            .execute(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&slot],
            )
            .await?;
    }
    Ok(client)
}

/// An ordinary connection once `slot` is known to exist, or an error naming it.
async fn require_slot(config: &tokio_postgres::Config, slot: &str) -> Result<Client, StorageError> {
    let client = super::open(config, &tokio::runtime::Handle::current()).await?;
    let exists = client
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await?
        .is_some();
    if exists {
        Ok(client)
    } else {
        Err(StorageError(format!("slot `{slot}` does not exist")))
    }
}

/// Moves `slot` up to `to` when behind it, ending any walsender an earlier process left holding it.
async fn advance_slot(client: &Client, slot: &str, to: Position) -> Result<(), StorageError> {
    let mut attempts = 0;
    loop {
        let row = client
            .query_opt(
                "SELECT confirmed_flush_lsn, active_pid FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await?
            .ok_or_else(|| StorageError(format!("slot `{slot}` does not exist")))?;
        let confirmed: Option<PgLsn> = row.get(0);
        let holder: Option<i32> = row.get(1);
        let confirmed = confirmed.map(|lsn| Position::from(super::lsn::Lsn(u64::from(lsn))));
        if confirmed.is_some_and(|confirmed| confirmed >= to) {
            return Ok(());
        }
        match holder {
            Some(pid) if attempts < 40 => {
                attempts += 1;
                log::warn!(
                    "slot {slot} is held by backend {pid}; ending it to move the slot to {to}"
                );
                client
                    .execute("SELECT pg_terminate_backend($1)", &[&pid])
                    .await?;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Some(pid) => {
                return Err(StorageError(format!(
                    "slot `{slot}` stays held by backend {pid}; it cannot be moved to {to}"
                )));
            }
            None => {
                client
                    .execute(
                        "SELECT pg_replication_slot_advance($1, $2)",
                        &[&slot, &PgLsn::from(super::lsn::wal(to))],
                    )
                    .await?;
                log::info!(
                    "slot {slot} moved from {} to {to}, the first read snapshot's point",
                    confirmed.map_or_else(|| "nowhere".to_owned(), |lsn| lsn.to_string())
                );
                return Ok(());
            }
        }
    }
}

impl ShapeWatch {
    /// An error when table `schema.name` of a watched schema is announced with columns other than the ones it started with.
    fn check<'c>(
        &'c self,
        schema: &str,
        name: &str,
        columns: impl Iterator<Item = (&'c str, i32, i32)>,
    ) -> Result<(), StorageError> {
        if !self.schemas.iter().any(|watched| watched == schema) {
            return Ok(());
        }
        let started = self.shapes.get(&(schema.to_owned(), name.to_owned()));
        let same = started.is_some_and(|started| {
            started
                .iter()
                .map(|(column, oid, modifier)| (column.as_str(), *oid, *modifier))
                .eq(columns)
        });
        if same {
            Ok(())
        } else {
            Err(schema_changed(schema, name))
        }
    }
}

/// A feed key that differs from its catalog table means the decoder must restart before decoding row images.
fn check_relation_key<'c>(
    schema: &str,
    name: &str,
    table: &DbTable,
    replica_identity: i8,
    columns: impl Iterator<Item = (&'c str, i8)>,
) -> Result<(), StorageError> {
    let flagged: Vec<&str> = columns
        .filter_map(|(column, flags)| (flags & 1 != 0).then_some(column))
        .collect();
    let has_key = |key: &crate::model::ColumnName| flagged.contains(&key.as_str());
    let same = match replica_identity as u8 {
        b'd' => flagged.len() == table.pkey.len() && table.pkey.iter().all(has_key),
        b'i' => table.pkey.iter().all(has_key),
        _ => true,
    };
    if same { Ok(()) } else { Err(schema_changed(schema, name)) }
}

/// The restart error shared by shape and key changes.
fn schema_changed(schema: &str, name: &str) -> StorageError {
    StorageError(format!(
        "the schema of {schema}.{name} changed since the engine started; restarting to load it again"
    ))
}

impl Feed {
    /// A feed whose decoder stops when a watched table's shape changes ([`Decoder::watching`]).
    pub fn watching(catalog: Arc<Catalog>, shapes: Arc<super::Shapes>, schemas: Vec<String>) -> Self {
        Feed {
            decoder: Decoder::watching(catalog, shapes, schemas),
            progress: Position(0),
        }
    }

    /// A decoder for `catalog`, at position zero until the first event.
    #[cfg(feature = "internals")]
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Feed {
            decoder: Decoder::new(catalog),
            progress: Position(0),
        }
    }

    /// The catalog as the feed has it.
    #[cfg(feature = "internals")]
    pub fn catalog(&self) -> &Arc<Catalog> {
        self.decoder.catalog()
    }

    /// Takes one raw event, a keepalive or commit moving the position and a commit yielding its transaction.
    pub fn absorb(&mut self, event: ReplicationEvent) -> Result<Option<Transaction>, StorageError> {
        if let ReplicationEvent::KeepAlive { wal_end, .. } = &event {
            self.progress = self.progress.max(position(*wal_end));
        }
        let transaction = self.decoder.absorb(event)?;
        if let Some(transaction) = &transaction {
            self.progress = self.progress.max(transaction.at);
        }
        Ok(transaction)
    }

    /// The position every commit has been delivered up to.
    pub fn progress(&self) -> Position {
        self.progress
    }
}

#[cfg(feature = "internals")]
impl PgStream {
    /// Opens the feed of `slot`, creating the slot first when missing.
    #[cfg(feature = "internals")]
    pub async fn open(
        dsn: &str,
        slot: &str,
        publication: &str,
        catalog: Arc<Catalog>,
    ) -> Result<Self, StorageError> {
        Transport::prepare(dsn, slot, publication).await?;
        let transport = Transport::open(dsn, slot, publication).await?;
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = super::open(&config, &tokio::runtime::Handle::current()).await?;
        Ok(PgStream {
            transport,
            feed: Feed::new(catalog),
            client,
        })
    }

    /// The two halves, to run on separate threads.
    #[cfg(feature = "internals")]
    pub fn split(self) -> (Transport, Feed) {
        (self.transport, self.feed)
    }

    /// Drop `slot` and `publication`.
    #[cfg(feature = "internals")]
    pub async fn drop_slot(dsn: &str, slot: &str, publication: &str) -> Result<(), StorageError> {
        Transport::drop_slot_only(dsn, slot).await?;
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = super::open(&config, &tokio::runtime::Handle::current()).await?;
        client
            .batch_execute(&format!("DROP PUBLICATION IF EXISTS \"{publication}\""))
            .await?;
        Ok(())
    }

    /// Collects every write up to where the server's log ends now, within [`POLL_WAIT`], for tests and the benchmark.
    #[cfg(feature = "internals")]
    pub async fn poll(&mut self) -> Result<Batch, StorageError> {
        let target = server_position(&self.client).await?;
        let deadline = Instant::now() + POLL_WAIT;
        let mut writes = Vec::new();
        while self.feed.progress() < target {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let event = tokio::time::timeout(remaining, self.transport.feed.recv())
                .await
                .map_err(|_| {
                    StorageError(format!(
                        "the feed did not reach {target} within {POLL_WAIT:?}; it is at {}",
                        self.feed.progress()
                    ))
                })?;
            let event = event
                .map_err(|error| StorageError(format!("replication stream: {error}")))?
                .ok_or_else(|| StorageError("the replication stream ended".to_owned()))?;
            let transaction = self.feed.absorb(event)?;
            self.transport.acknowledge(self.feed.progress());
            if let Some(transaction) = transaction {
                let at = transaction.at;
                writes.extend(transaction.writes.into_iter().map(|write| (write, at)));
            }
        }
        Ok(Batch {
            writes,
            progress: self.feed.progress(),
        })
    }

    /// Streams on one thread, each transaction and position mark sent as a [`Command::Transaction`].
    #[cfg(feature = "internals")]
    pub async fn run<Q>(self, every: Duration, commands: mpsc::Sender<Command<Q>>) {
        let (transport, mut feed) = self.split();
        let (out, mut transactions) = mpsc::channel(64);
        let forward = async move {
            while let Some(transaction) = transactions.recv().await {
                if commands
                    .send(Command::Transaction(transaction))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        };
        tokio::select! {
            outcome = transport.stream(every, &mut feed, out) => {
                if let Err(error) = outcome {
                    eprintln!("change feed decoding failed: {error}");
                }
            }
            _ = forward => {}
        }
    }
}

/// Where the server's log ends now: the flushed end on a primary, the replayed end on a standby.
#[cfg(feature = "internals")]
async fn server_position(client: &Client) -> Result<Position, StorageError> {
    let row = client
        .query_one(
            "SELECT CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_flush_lsn() END",
            &[],
        )
        .await?;
    let end: PgLsn = row.get(0);
    Ok(Position::from(super::lsn::Lsn(u64::from(end))))
}

/// The feed's position for a location the transport reports.
fn position(lsn: pgwire_replication::Lsn) -> Position {
    Position(u128::from(lsn.as_u64()))
}

/// The replication settings taken from the SQL connection's, with ISO UTC dates and exact floats since the feed reads text.
fn replication_config(
    config: &tokio_postgres::Config,
    slot: &str,
    publication: &str,
) -> ReplicationConfig {
    let host = match config.get_hosts().first() {
        Some(Host::Tcp(host)) => host.clone(),
        Some(Host::Unix(path)) => path.to_string_lossy().into_owned(),
        None => "localhost".to_owned(),
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let user = config.get_user().unwrap_or("postgres");
    let password = config
        .get_password()
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .unwrap_or_default();
    let database = config.get_dbname().unwrap_or(user);
    ReplicationConfig::new(host, user, password, database, slot, publication)
        .with_port(port)
        .with_tls(TlsConfig::disabled())
        .with_status_interval(Duration::from_secs(1))
        .with_options(FEED_SESSION)
}

/// The settings the feed's text forms are read under ([`super::text::timestamp`]).
const FEED_SESSION: &str = "-c datestyle=ISO -c timezone=UTC -c extra_float_digits=1";

/// The primary key of a decoded image on the table's shared key schema.
fn key_of(row: &DataFrameRow, table: &DbTable) -> DataFrameKey {
    DataFrameKey::with_schema(
        table.key_schema().clone(),
        table
            .pkey
            .iter()
            .map(|column| row.data.get(column).cloned().unwrap_or(Value::Null))
            .collect(),
    )
}

/// The primary key of a row the feed says is gone. A partition's own replica identity may leave it out, and a delete of no row would go unnoticed.
fn old_key(table: &DbTable, columns: &[Described], old: &Columns) -> Result<DataFrameKey, StorageError> {
    let row = image(table, columns, old)?;
    if table.pkey.iter().any(|key| row.data.get(key).is_none_or(|value| *value == Value::Null)) {
        return Err(StorageError(format!("a change to `{}` arrived without its old key", table.name)));
    }
    Ok(key_of(&row, table))
}

/// Row images decoded with a column left out as unchanged, counted only on that branch.
static PARTIAL_IMAGES: AtomicU64 = AtomicU64::new(0);

/// How many row images the feed decoded with a column left out as unchanged.
#[cfg(feature = "internals")]
pub fn partial_images() -> u64 {
    PARTIAL_IMAGES.load(Ordering::Relaxed)
}

/// A decoded tuple as a whole row image of `table`, marked partial when Postgres left a large unchanged value out.
fn image(
    table: &DbTable,
    columns: &[Described],
    tuple: &Columns,
) -> Result<DataFrameRow, StorageError> {
    let mut data = HashMap::new();
    let mut unchanged: Vec<ColumnName> = Vec::new();
    for (described, column) in columns.iter().zip(tuple) {
        let Some(declared) = table.column(described.name.as_str()) else {
            continue;
        };
        let value = match column {
            TupleDataColumn::PGNull => Value::Null,
            // Shortest text names a float4 exactly, but not the float8 nearest to it.
            TupleDataColumn::Value(text) if declared.type_oid == super::binary::oid::FLOAT4 => {
                let narrow: f32 = text
                    .parse()
                    .map_err(|_| StorageError(format!("`{text}` is not a float4")))?;
                Value::Float(f64::from(narrow))
            }
            TupleDataColumn::Value(text) => convert(text, &declared.r#type)?,
            TupleDataColumn::PGUnchangedToastedValue => {
                unchanged.push(declared.name.clone());
                continue;
            }
        };
        data.insert(declared.name.clone(), value);
    }
    if unchanged.is_empty() {
        let schema = table.row_schema().clone();
        let values = schema
            .names()
            .iter()
            .map(|name| data.remove(name.as_str()).unwrap_or(Value::Null))
            .collect();
        return Ok(DataFrameRow::from(RowData::with_schema(schema, values)));
    }
    for name in table.columns.keys() {
        if unchanged.contains(name) {
            continue;
        }
        data.entry(name.clone()).or_insert(Value::Null);
    }
    PARTIAL_IMAGES.fetch_add(1, Ordering::Relaxed);
    Ok(DataFrameRow::from(RowData::partial(data)))
}

/// Convert one text value by its declared type; a JSON cell is kept as Postgres wrote it.
fn convert(raw: &str, declared: &ValueType) -> Result<Value, StorageError> {
    let unreadable = || StorageError(format!("`{raw}` is not a {declared:?}"));
    Ok(match declared {
        ValueType::Int => Value::Int(raw.parse().map_err(|_| unreadable())?),
        ValueType::Float => Value::Float(raw.parse().map_err(|_| unreadable())?),
        ValueType::Numeric => Value::Numeric(Numeric::parse(raw).map_err(|_| unreadable())?),
        ValueType::String | ValueType::Json => Value::String(raw.to_owned()),
        ValueType::List(inner) => super::text::array_literal(raw, inner),
        ValueType::Timestamp => Value::Timestamp(super::text::timestamp(raw).ok_or_else(unreadable)?),
        ValueType::Day => Value::Day(super::text::day(raw).ok_or_else(unreadable)?),
        ValueType::Time => Value::Time(super::text::time(raw).ok_or_else(unreadable)?),
        ValueType::Bool => Value::Bool(match raw {
            "true" | "t" => true,
            "false" | "f" => false,
            _ => return Err(unreadable()),
        }),
    })
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
