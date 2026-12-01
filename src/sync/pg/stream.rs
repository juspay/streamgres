//! The change feed: a logical replication connection on a permanent slot,
//! streaming the `pgoutput` plugin's messages, turned into [`WriteQuery`]s
//! positioned at the **end of their transaction's commit record**. A
//! snapshot taken at a consistent point `X` holds exactly the writes
//! positioned at or below `X`, so that is the position every read is
//! compared against.
//!
//! The transport is `pgwire-replication` (startup, authentication,
//! `START_REPLICATION`, standby feedback; it decodes the transaction
//! boundaries) and the row messages are decoded by the `pgoutput` crate;
//! this module only maps decoded tuples onto the catalog's tables and
//! types.
//!
//! # Where the feed is
//!
//! The feed writes nothing to the database, so it follows a primary, a
//! logical replica and a physical standby alike. Its position comes from
//! what the server sends anyway. A **commit** carries the end of its
//! record, and decoding emits whole transactions in commit order, so
//! every transaction committed before it has been delivered. A
//! **keepalive** carries the location the server has decoded up to: the
//! server sends one whenever it has gone through log that held nothing
//! for this slot (another database's writes, a vacuum, a checkpoint, the
//! record a snapshot's slot is built from) and is about to wait for more,
//! as long as that location is past what the feed has confirmed; every
//! transaction that committed at or below it was sent before it on the
//! same connection. Both are confirmed back to the slot, so the server
//! keeps no log for a feed that is only idle. While the log stands still
//! the position does too, and nothing is owed: a snapshot cannot be
//! ahead of a log that has not moved.
//!
//! # A feed that has gone silent
//!
//! A connection can die without either end being told (a network that
//! drops its state, a machine that slept): nothing arrives, nothing
//! fails, and a server that went on serving would be serving what it
//! last knew. Silence alone does not say so: an idle database is silent,
//! and so is a server working through a long stretch of log that holds
//! nothing for this slot. What does say so is the slot: while this
//! connection lives, PostgreSQL shows the slot as held by its walsender,
//! and when the walsender has given up on a peer it no longer hears
//! (`wal_sender_timeout`), the slot is free. So once nothing has been
//! heard for [`SILENCE`] the server is asked, on a fresh ordinary
//! connection, whether the slot is still held (a read), and asked again
//! every half of that while the silence lasts. A slot nobody holds means
//! this connection is dead: it is given up and the caller reopens the
//! slot, which resumes after the last position the server had confirmed.
//! A server that cannot be asked proves nothing, and the feed waits.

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

use super::ddl::{self, DdlSource};
use crate::ivm::SchemaChange;
use crate::log::{log_info, log_warn};
use crate::model::{
    Catalog, ColumnName, DataFrameKey, DataFrameRow, DbTable, DeleteQuery, InsertQuery, Position,
    RowData, TableName, UpdateQuery, Value, ValueType, WriteQuery,
};
use crate::sync::service::{Command, Transaction as Committed};
use crate::sync::storage::StorageError;

/// The message set the feed asks for: text values, whole transactions
/// (no streaming of in-progress ones).
type Decoded = Event<BinaryValueTraitOff, StreamingValueTraitOff>;

/// One tuple as decoded: a value, `NULL`, or an unchanged TOAST marker per
/// column, in the relation's column order.
type Columns = TupleData<BinaryValueTraitOff>;

/// The type of a `json` column as a relation message names it. Its cells
/// arrive as the text that was stored, where a `jsonb` column's arrive as
/// the one text `jsonb` writes.
const JSON_OID: i32 = 114;

/// How long a poll waits for the feed to reach the server's position
/// before failing.
const POLL_WAIT: Duration = Duration::from_secs(10);

/// How long the feed may hear nothing before the server is asked whether
/// the slot is still held, and asked again every half of this while the
/// silence lasts.
const SILENCE: Duration = Duration::from_secs(10);

/// How long the server is given to say whether the slot is held; no
/// answer proves nothing.
const ASK_WAIT: Duration = Duration::from_secs(5);

/// One poll's yield: the writes delivered since the last poll, in commit
/// order, each at its position; and the position the feed is known to
/// have delivered everything up to.
#[derive(Debug)]
pub struct Batch {
    pub writes: Vec<(WriteQuery, Position)>,
    pub progress: Position,
}

/// One decoded transaction: the end of its commit record (the position of
/// its writes), its writes on catalog tables (none when it touched no
/// table the catalog declares), the schema changes it carried with the
/// catalog they make (`None` when it carried none), when it committed and
/// how long decoding it took.
#[derive(Debug)]
pub struct Transaction {
    pub at: Position,
    pub writes: Vec<WriteQuery>,
    pub schema: Vec<SchemaChange>,
    pub catalog: Option<Arc<Catalog>>,
    pub committed_at_micros: i64,
    pub decode: Duration,
}

/// One published table as the feed described it: the catalog table it
/// maps to (`None` for a table the catalog does not declare) and its
/// columns in message order.
struct Relation {
    table: Option<TableName>,
    columns: Vec<Described>,
}

/// One column of a published table as the feed described it: its name,
/// and whether it is a `json` column, whose cells are rewritten into the
/// standard form as they are decoded.
struct Described {
    name: ColumnName,
    plain_json: bool,
}

/// The mapping of decoded messages onto catalog writes: the catalog as
/// the feed has it (it grows as the trigger's messages arrive, so a row
/// after a change is decoded on the shape it was written in), the
/// relations announced so far and the transaction being collected.
pub struct Decoder {
    catalog: Arc<Catalog>,
    relations: HashMap<i32, Relation>,
    pending: Vec<WriteQuery>,
    /// Where schema changes are heard, when they are heard at all.
    ddl: Option<DdlSource>,
    /// The schema changes absorbed since a transaction was last yielded,
    /// for the next one to carry. They outlive a lost connection on
    /// purpose: a transaction cut off before its commit is streamed again
    /// from its start, its messages then mean nothing against a catalog
    /// that already has them, and the engine must still be told.
    changes: Vec<SchemaChange>,
    decode: Duration,
    admission: Option<Arc<crate::sync::CatalogHandle>>,
    ddl_seen: bool,
    /// The table shapes the engine started with, when a changed shape stops the feed instead of a DDL trigger.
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
            ddl: None,
            changes: Vec::new(),
            decode: Duration::ZERO,
            admission: None,
            ddl_seen: false,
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

    /// A decoder over `catalog` that follows the schema changes `ddl`
    /// announces.
    pub fn with_ddl(catalog: Arc<Catalog>, ddl: DdlSource) -> Self {
        Decoder {
            ddl: Some(ddl),
            ..Self::new(catalog)
        }
    }

    /// The catalog as the feed has it.
    pub fn catalog(&self) -> &Arc<Catalog> {
        &self.catalog
    }

    /// Absorb one event; a `Commit` yields the finished transaction, which
    /// carries the time the feed thread spent decoding it.
    pub fn absorb(&mut self, event: ReplicationEvent) -> Result<Option<Transaction>, StorageError> {
        let started = Instant::now();
        let mut outcome = self.absorb_event(event);
        self.decode += started.elapsed();
        if let Ok(Some(transaction)) = &mut outcome {
            transaction.decode = std::mem::take(&mut self.decode);
        }
        outcome
    }

    /// Absorb one event.
    fn absorb_event(
        &mut self,
        event: ReplicationEvent,
    ) -> Result<Option<Transaction>, StorageError> {
        match event {
            ReplicationEvent::Begin { .. } => {
                self.pending.clear();
                self.ddl_seen = false;
                Ok(None)
            }
            ReplicationEvent::Commit {
                end_lsn,
                commit_time_micros,
                ..
            } => {
                if std::mem::take(&mut self.ddl_seen)
                    && let Some(admission) = &self.admission
                {
                    admission.invalidate_admission();
                }
                let schema = std::mem::take(&mut self.changes);
                Ok(Some(Transaction {
                    at: position(end_lsn),
                    writes: std::mem::take(&mut self.pending),
                    catalog: (!schema.is_empty()).then(|| self.catalog.clone()),
                    schema,
                    committed_at_micros: commit_time_micros,
                    decode: Duration::ZERO,
                }))
            }
            ReplicationEvent::XLogData { data, .. } => {
                self.decode(&data)?;
                Ok(None)
            }
            ReplicationEvent::Message {
                prefix,
                content,
                lsn,
                ..
            } => {
                if self.ddl.as_ref().is_some_and(|ddl| ddl.prefix == prefix) {
                    self.migrate(position(lsn), &content)?;
                }
                Ok(None)
            }
            ReplicationEvent::KeepAlive { .. } | ReplicationEvent::StoppedAt { .. } => Ok(None),
        }
    }

    /// Absorb one message of the trigger, written at `at`: the catalog
    /// becomes what the message makes of it, every row decoded from here
    /// on is laid out on that, and the changes wait for the commit that
    /// carries them. A message that changes nothing the catalog carries
    /// leaves everything as it was. A change the server cannot follow, or
    /// a message it cannot read, is the error that stops the feed, and
    /// with it the server; restarted, it loads the catalog as it is then.
    fn migrate(&mut self, at: Position, content: &Bytes) -> Result<(), StorageError> {
        let Some(source) = &self.ddl else {
            return Ok(());
        };
        let text = std::str::from_utf8(content).map_err(|_| {
            StorageError(format!(
                "the DDL message at {} is not UTF-8",
                super::lsn::text(at)
            ))
        })?;
        let message = ddl::DdlMessage::parse(text).map_err(|reason| {
            StorageError(format!(
                "the DDL message at {}: {reason}",
                super::lsn::text(at)
            ))
        })?;
        self.ddl_seen = true;
        if !message.is_update() {
            return Ok(());
        }
        let classified =
            ddl::classify(&self.catalog, &source.schemas, &message).map_err(|reason| {
                StorageError(format!(
                    "schema change at {} ({}) the server cannot follow: {reason}; the server stops here and, restarted, serves the schema as it is now",
                    super::lsn::text(at),
                    message.tag()
                ))
            })?;
        if classified.changes.is_empty() {
            return Ok(());
        }
        for change in &classified.changes {
            log_info!(
                "schema change at {} ({}): {change}",
                super::lsn::text(at),
                message.tag()
            );
        }
        self.catalog = Arc::new(classified.catalog);
        self.changes.extend(classified.changes);
        Ok(())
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
                watch.check(&relation.relation_namespace, &relation.name, relation.columns.iter().map(|column| (column.name.as_str(), column.oid)))?;
            }
            let qualified = format!("{}.{}", relation.relation_namespace, relation.name);
            let declared = self.catalog.table(&qualified).or_else(|| {
                (relation.relation_namespace == "public")
                    .then(|| self.catalog.table(&relation.name))
                    .flatten()
            });
            self.relations.insert(
                relation.oid,
                Relation {
                    table: declared.map(|table| table.name.clone()),
                    columns: relation
                        .columns
                        .iter()
                        .map(|column| Described {
                            name: ColumnName::from(column.name.as_str()),
                            plain_json: column.oid == JSON_OID,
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

    /// The catalog writes one row message stands for: none for a table
    /// the catalog does not declare, two for a primary-key change.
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
                Ok(vec![WriteQuery::INSERT(InsertQuery {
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
                        Some(key_of(&image(table, columns, old)?, table))
                    }
                    None => None,
                };
                match old_key.filter(|old_key| *old_key != new_key) {
                    Some(old_key) => Ok(vec![
                        WriteQuery::DELETE(DeleteQuery {
                            table: table.name.clone(),
                            pkey_value: old_key,
                        }),
                        WriteQuery::INSERT(InsertQuery {
                            table: table.name.clone(),
                            pkey_value: new_key,
                            record: new,
                        }),
                    ]),
                    None => Ok(vec![WriteQuery::UPDATE(UpdateQuery {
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
                Ok(vec![WriteQuery::DELETE(DeleteQuery {
                    table: table.name.clone(),
                    pkey_value: key_of(&image(table, columns, old)?, table),
                })])
            }
            BaseEvent::Truncate(_) => Err(StorageError(
                "TRUNCATE on a published table is not supported: the frames cannot follow it"
                    .to_owned(),
            )),
            BaseEvent::Relation(_)
            | BaseEvent::Begin(_)
            | BaseEvent::Commit(_)
            | BaseEvent::Type(_) => Ok(Vec::new()),
        }
    }

    /// The catalog table and column order of relation `oid`, if the feed
    /// announced it and the catalog declares it.
    fn declared(&self, oid: i32) -> Option<(&DbTable, &[Described])> {
        let relation = self.relations.get(&oid)?;
        let table = self.catalog.table(relation.table.as_ref()?.as_str())?;
        Some((table, &relation.columns))
    }
}

/// The change feed over one replication slot: the transport half (the
/// replication connection) and the decoding half (the catalog-driven
/// decoder and the delivered position), together with an ordinary
/// connection for a single-threaded driver that polls, or split
/// ([`PgStream::split`]) so both halves run on a thread of their own
/// ([`Transport::stream`]) and hand decoded transactions to the engine
/// over a channel.
pub struct PgStream {
    transport: Transport,
    feed: Feed,
    client: Client,
}

/// The replication connection of a change feed on `slot`, and how to
/// reach the same server on an ordinary connection to ask about the slot.
/// Nothing in it is tied to a thread: it receives raw replication events
/// and confirms positions back to the slot.
pub struct Transport {
    feed: ReplicationClient,
    config: tokio_postgres::Config,
    slot: String,
}

/// A feed's silence, watched: when it was last heard, and when the server
/// was last asked about the slot.
struct Watch {
    heard: Instant,
    asked: Instant,
}

impl Watch {
    /// A feed heard just now.
    fn new() -> Self {
        let now = Instant::now();
        Watch {
            heard: now,
            asked: now,
        }
    }

    /// The feed was heard.
    fn heard(&mut self) {
        self.heard = Instant::now();
    }

    /// Whether it is time to ask the server about the slot as of `now`:
    /// nothing heard for [`SILENCE`], and not asked within half of it.
    /// Asking is noted, so the next is due half a silence later.
    fn due(&mut self, now: Instant) -> bool {
        let due = now.duration_since(self.heard) >= SILENCE
            && now.duration_since(self.asked) >= SILENCE / 2;
        if due {
            self.asked = now;
        }
        due
    }
}

/// The decoding half of a change feed: raw events in, catalog writes and
/// the delivered position out.
pub struct Feed {
    decoder: Decoder,
    progress: Position,
}

impl Transport {
    /// Open the replication connection to `dsn` on `slot`, streaming
    /// `publication`, after [`Transport::prepare`]. The slot is never
    /// created here: one that has gone missing since it was prepared
    /// would come back at the server's current position and skip every
    /// change in between, so its absence is an error
    /// ([`Transport::slot_exists`] tells it apart).
    pub async fn open(dsn: &str, slot: &str, publication: &str) -> Result<Self, StorageError> {
        let config: tokio_postgres::Config = dsn.parse()?;
        require_slot(&config, slot).await?;
        Self::connect(config, slot, publication).await
    }

    /// [`Transport::open`], the slot first moved up to `start` when it is
    /// behind it: the point the first read snapshot was taken at, so that
    /// nothing the snapshot already holds is streamed, and, after a stop
    /// on a schema change, the change is not met again. A slot at or past
    /// `start` is left where it is.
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

    /// Check that the deployment-provided `publication` exists and create
    /// this process's fresh feed `slot`. Done before the first read snapshot
    /// is minted, so that the slot holds the log from before that snapshot's
    /// point. The server never creates publications: that DDL belongs to
    /// deployment setup and must not race among pods at startup.
    pub async fn prepare(dsn: &str, slot: &str, publication: &str) -> Result<(), StorageError> {
        let config: tokio_postgres::Config = dsn.parse()?;
        prepare_slot(&config, slot, publication).await.map(drop)
    }

    /// Drop only our own permanent slots that PostgreSQL has reported
    /// inactive for at least `age`. A zero age disables cleanup. PostgreSQL
    /// added `inactive_since` in version 17; refusing to guess on older
    /// versions is safer than deleting a slot during a live reconnect.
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
                Ok(_) => log_info!("dropped inactive replication slot {slot} after {age:?}"),
                // A feed may have claimed the slot after the candidate query.
                // PostgreSQL refuses to drop an active slot; leave it alone.
                Err(error) if error.code() == Some(&SqlState::OBJECT_IN_USE) => {
                    log_info!(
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

    /// Drop `slot`, ending the walsender holding it first (the drop is
    /// retried while it lets go).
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

    /// Whether a walsender still holds the slot, asked on a fresh
    /// connection (one kept from before could be as dead as the feed).
    /// While this replication connection lives the answer is yes; no
    /// answer within [`ASK_WAIT`], or a server that cannot be reached,
    /// counts as yes too, since it proves nothing.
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
                log_warn!("asking whether slot {} is held failed: {error}", self.slot);
                true
            }
            Err(_) => {
                log_warn!(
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

    /// Run until `out` has no receiver or the connection ends: decode
    /// every event as it arrives through `feed`, confirm the position it
    /// brought to the slot, and send each transaction on (its writes, its
    /// position, the feed's progress and the writes on the `watched`
    /// tables, once per commit). Once every `every` the engine is told
    /// the feed's position without a transaction to carry it
    /// ([`Committed::mark`]): that is how it learns of a keepalive, and
    /// what lets a snapshot minted while nothing was being written become
    /// current. A dropped connection ends the run quietly (the caller
    /// reopens the slot), and so does one that has gone silent while the
    /// server no longer holds the slot for it (see the module docs); a
    /// decoding failure ends it with the error.
    pub async fn stream(
        self,
        every: Duration,
        feed: &mut Feed,
        watched: &[TableName],
        out: mpsc::Sender<Committed>,
    ) -> Result<(), StorageError> {
        let (_stop, stop_rx) = watch::channel(false);
        self.stream_with_shutdown(every, feed, watched, out, stop_rx)
            .await
    }

    /// Like [`Transport::stream`], but also returns when `shutdown` is set.
    /// This lets graceful shutdown stop the replication connection before
    /// the permanent slot is removed.
    pub async fn stream_with_shutdown(
        mut self,
        every: Duration,
        feed: &mut Feed,
        watched: &[TableName],
        out: mpsc::Sender<Committed>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), StorageError> {
        let mut ticker = tokio::time::interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut watch = Watch::new();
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
                        log_warn!(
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
                    eprintln!("change feed ended: {error}");
                    return Ok(());
                }
            };
            heard();
            watch.heard();
            let transaction = feed.absorb(event)?;
            self.acknowledge(feed.progress());
            let Some(transaction) = transaction else {
                continue;
            };
            let watched_writes: Vec<WriteQuery> = transaction
                .writes
                .iter()
                .filter(|write| watched.contains(write.table()))
                .cloned()
                .collect();
            let committed = Committed {
                writes: transaction.writes,
                at: transaction.at,
                progress: feed.progress(),
                watched: watched_writes,
                schema: transaction.schema,
                catalog: transaction.catalog,
                received: Instant::now(),
                committed_at_micros: transaction.committed_at_micros,
                decode: transaction.decode,
            };
            if out.send(committed).await.is_err() {
                return Ok(());
            }
        }
    }
}

/// Require `publication` and create this process's new `slot` (see
/// [`Transport::prepare`]); the ordinary connection used.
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

/// An ordinary connection at `config`, once `slot` is known to exist
/// there; an error naming it when it does not.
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

/// Move `slot` up to `to` when its confirmed position is behind it,
/// first ending a walsender still holding it (one left by an earlier
/// process; the server itself holds the slot on no other connection
/// while it opens the feed). A slot at or past `to` is left alone.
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
                log_warn!(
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
                log_info!(
                    "slot {slot} moved from {} to {to}, the first read snapshot's point",
                    confirmed.map_or_else(|| "nowhere".to_owned(), |lsn| lsn.to_string())
                );
                return Ok(());
            }
        }
    }
}

/// Note that PostgreSQL was heard from on the replication connection just
/// now, for the process that publishes how long the feed has been silent.
fn heard() {
    if let Some(stats) = crate::stats::Stats::global() {
        stats
            .feed_last_message_ms
            .store(crate::stats::now_ms(), Ordering::Relaxed);
    }
}

impl ShapeWatch {
    /// An error when table `schema.name` of a watched schema is announced with columns other than the ones it started with.
    fn check<'c>(
        &'c self,
        schema: &str,
        name: &str,
        columns: impl Iterator<Item = (&'c str, i32)>,
    ) -> Result<(), StorageError> {
        if !self.schemas.iter().any(|watched| watched == schema) {
            return Ok(());
        }
        let started = self.shapes.get(&(schema.to_owned(), name.to_owned()));
        let same = started.is_some_and(|started| {
            started
                .iter()
                .map(|(column, oid)| (column.as_str(), *oid))
                .eq(columns)
        });
        if same {
            Ok(())
        } else {
            Err(StorageError(format!(
                "the schema of {schema}.{name} changed since the engine started; restarting to load it again"
            )))
        }
    }
}

impl Feed {
    /// A feed whose decoder stops when a watched table's shape changes ([`Decoder::watching`]).
    pub fn watching(catalog: Arc<Catalog>, shapes: Arc<super::Shapes>, schemas: Vec<String>) -> Self {
        Feed {
            decoder: Decoder::watching(catalog, shapes, schemas),
            progress: Position(0),
        }
    }

    /// A decoder for `catalog`, at position zero until the first event,
    /// hearing of no schema change.
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Feed {
            decoder: Decoder::new(catalog),
            progress: Position(0),
        }
    }

    /// A decoder for `catalog` that follows the schema changes `ddl`
    /// announces; a feed kept across the connections of one slot, so the
    /// catalog it grows is never lost with a connection.
    pub fn with_ddl(catalog: Arc<Catalog>, ddl: DdlSource) -> Self {
        Feed {
            decoder: Decoder::with_ddl(catalog, ddl),
            progress: Position(0),
        }
    }

    pub(crate) fn with_admission(
        mut self,
        admission: Option<Arc<crate::sync::CatalogHandle>>,
    ) -> Self {
        self.decoder.admission = admission;
        self
    }

    /// The catalog as the feed has it.
    pub fn catalog(&self) -> &Arc<Catalog> {
        self.decoder.catalog()
    }

    /// Absorb one raw event: a keepalive or a commit moves the position,
    /// and a commit also yields the transaction it closes. A keepalive
    /// that arrives inside a transaction names a location below that
    /// transaction's commit record, so the position never runs ahead of a
    /// commit still to come.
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

impl PgStream {
    /// Open the feed of `slot` at `dsn`, streaming `publication` and
    /// decoding with `catalog`; the slot and the publication are created
    /// first when missing ([`Transport::prepare`]).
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

    /// [`PgStream::open`], the feed following the schema changes `ddl`
    /// announces.
    pub async fn open_with(
        dsn: &str,
        slot: &str,
        publication: &str,
        catalog: Arc<Catalog>,
        ddl: DdlSource,
    ) -> Result<Self, StorageError> {
        Transport::prepare(dsn, slot, publication).await?;
        let transport = Transport::open(dsn, slot, publication).await?;
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = super::open(&config, &tokio::runtime::Handle::current()).await?;
        Ok(PgStream {
            transport,
            feed: Feed::with_ddl(catalog, ddl),
            client,
        })
    }

    /// The two halves, to run on separate threads.
    pub fn split(self) -> (Transport, Feed) {
        (self.transport, self.feed)
    }

    /// Drop `slot` and `publication`.
    pub async fn drop_slot(dsn: &str, slot: &str, publication: &str) -> Result<(), StorageError> {
        Transport::drop_slot_only(dsn, slot).await?;
        let config: tokio_postgres::Config = dsn.parse()?;
        let client = super::open(&config, &tokio::runtime::Handle::current()).await?;
        client
            .batch_execute(&format!("DROP PUBLICATION IF EXISTS \"{publication}\""))
            .await?;
        Ok(())
    }

    /// Collect every write the feed delivers up to where the server's log
    /// is right now, with the position the feed reached: every
    /// transaction whose commit had been acknowledged before the call is
    /// in the batch. The server is asked where its log ends (the flushed
    /// end on a primary, the replayed end on a standby; a read, nothing is
    /// written) and the feed is consumed until a commit or a keepalive
    /// says it has been delivered that far; fails if that takes longer
    /// than [`POLL_WAIT`]. A batch carries writes only: a poller is a
    /// tool for tests and the bench over a feed that hears of no schema
    /// change ([`PgStream::open`]); the schema changes a feed opened with
    /// [`PgStream::open_with`] hears travel with its transactions
    /// ([`Transport::stream`]), not with a batch.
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

    /// Run on one thread until `commands` has no receiver or the
    /// connection ends: [`Transport::stream`], each transaction and each
    /// position mark going out as one [`Command::Transaction`].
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
            outcome = transport.stream(every, &mut feed, &[], out) => {
                if let Err(error) = outcome {
                    eprintln!("change feed decoding failed: {error}");
                }
            }
            _ = forward => {}
        }
    }
}

/// Where the server's log ends right now, on the scale the feed's
/// positions are on: the flushed end on a primary (a transaction is
/// acknowledged once its commit record is flushed, and the feed is sent
/// flushed log only), the replayed end on a standby.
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

/// The replication connection's settings, taken from the SQL connection's
/// (`tokio-postgres` cannot open a replication connection itself). Plain
/// TCP or a Unix socket, no TLS; standby feedback once a second.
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
}

/// The primary key of a decoded row image, laid out on the table's
/// shared key schema.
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

/// Row images decoded with a column PostgreSQL sent as unchanged, left
/// out ([`image`]); counted on that branch alone, so a whole image costs
/// nothing.
static PARTIAL_IMAGES: AtomicU64 = AtomicU64::new(0);

/// How many row images the feed has decoded with a column left out as
/// unchanged ([`RowData::partial`]).
pub fn partial_images() -> u64 {
    PARTIAL_IMAGES.load(Ordering::Relaxed)
}

/// A decoded tuple as a row image of `table`: each value converted by the
/// column's declared type (a `json` column's stored text rewritten into
/// the standard form first), columns the catalog does not declare
/// skipped, declared columns the relation lacks `NULL`, so every image
/// carries every column. The one exception is a column PostgreSQL sent
/// as unchanged (a large value an update did not touch): it is left out,
/// and the image is marked partial ([`RowData::partial`]) so that the
/// engine never holds or sends it as the whole row.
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
            TupleDataColumn::Value(text) if described.plain_json => {
                Value::String(super::text::json_as_jsonb(text))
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

/// Convert one text value by its declared type; a `jsonb` cell is kept in
/// the standard form, as a read keeps it.
fn convert(raw: &str, declared: &ValueType) -> Result<Value, StorageError> {
    let unreadable = || StorageError(format!("`{raw}` is not a {declared:?}"));
    Ok(match declared {
        ValueType::Int => Value::Int(raw.parse().map_err(|_| unreadable())?),
        ValueType::Float => Value::Float(raw.parse().map_err(|_| unreadable())?),
        ValueType::Json => Value::String(super::text::standard_json(raw).into_owned()),
        ValueType::String | ValueType::Map(_, _) => Value::String(raw.to_owned()),
        ValueType::List(inner) => super::text::array_literal(raw, inner),
        ValueType::Timestamp => Value::Int(super::text::epoch_millis(raw).ok_or_else(unreadable)?),
        ValueType::Bool => Value::Bool(match raw {
            "true" | "t" => true,
            "false" | "f" => false,
            _ => return Err(unreadable()),
        }),
        ValueType::Date => Value::Date(
            chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d").map_err(|_| unreadable())?,
        ),
        ValueType::Datetime => Value::Datetime(
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f")
                .or_else(|_| chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S"))
                .map_err(|_| unreadable())?,
        ),
    })
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
