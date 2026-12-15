//! The engine wired over Postgres: a feed thread decoding one transaction per commit, and the storage and service on the engine thread; the start order is in docs/design.md under The feed.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::task::spawn_local;

use super::{Feed, Keepalive, PgStorage, Transport};
use crate::ivm::MultiTableIVM;
use crate::model::{Catalog, MultiTableReadQuery, Position};
use crate::shutdown::Shutdown;
use crate::sync::{Command, Notice, Runtime, Service, Transaction, plan};

/// How the engine reaches its database: the slot, publication, schemas, snapshot rotation, read pool and keepalive.
#[derive(Debug, Clone)]
pub struct Settings {
    pub dsn: String,
    /// Where ordinary reads connect, which may be a pooler; minting and replication always use `dsn`.
    pub read_dsn: String,
    pub slot: String,
    pub slot_cleanup_age: Duration,
    pub publication: String,
    pub schemas: Vec<String>,
    pub snapshot_rotation: Duration,
    pub read_connections: usize,
    pub read_idle_connections: usize,
    pub read_timeout: Duration,
    pub keepalive: Keepalive,
    /// The table shapes the engine started with; the feed stops when one changes.
    pub shapes: Arc<super::Shapes>,
    /// Whether the service reports when a subscription's rows become incomplete and complete again.
    pub settle_reports: bool,
}

/// What every slot a server names for itself starts with.
pub const SLOT_PREFIX: &str = "streamgres_slot_";

/// A slot name of this process's own: [`SLOT_PREFIX`] and a fresh UUID.
pub fn slot_name() -> String {
    format!("{SLOT_PREFIX}{}", uuid::Uuid::new_v4().simple())
}

/// How often the feed reports its position with no transaction, bounding how long a quiet database delays a fresh snapshot.
const POSITION_EVERY: Duration = Duration::from_millis(200);

/// The feed's share of the application's shutdown budget.
const FEED_STOP_GRACE: Duration = Duration::from_secs(4);

/// The running engine side: commands in, events out, and the storage handle.
pub struct Started {
    pub commands: mpsc::Sender<Command<MultiTableReadQuery>>,
    pub events: mpsc::UnboundedReceiver<Notice>,
    pub feed: FeedHandle,
}

/// The feed's stop signal and thread, so shutdown closes the connection before removing the slot.
pub struct FeedHandle {
    stop: watch::Sender<bool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// The service's task, which resolves only when the service stops or panics.
pub type ServiceTask = tokio::task::JoinHandle<Runtime<MultiTableIVM>>;

/// Starts the feed thread, which reopens the slot with backoff after a dropped connection and stops on a table's shape change.
#[allow(clippy::too_many_lines)]
fn spawn_feed(
    settings: Settings,
    catalog: Arc<Catalog>,
    start: Position,
    shutdown: Shutdown,
) -> Result<(mpsc::Receiver<Transaction>, FeedHandle), String> {
    let (out, transactions) = mpsc::channel(1024);
    let (stop, mut stop_rx) = watch::channel(false);
    let thread = std::thread::Builder::new()
        .name("streamgres-feed".to_owned())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("feed runtime");
            let running_shutdown = shutdown.clone();
            let stopped = runtime.block_on(async move {
                let mut feed =
                    Feed::watching(catalog, settings.shapes.clone(), settings.schemas.clone());
                let mut start = Some(start);
                let mut failures = 0u32;
                loop {
                    let opened = match start {
                        Some(from) => Transport::open_from(
                            &settings.dsn,
                            &settings.slot,
                            &settings.publication,
                            from,
                        )
                        .await,
                        None => Transport::open(
                            &settings.dsn,
                            &settings.slot,
                            &settings.publication,
                        )
                        .await,
                    };
                    match opened {
                        Ok(transport) => {
                            log::info!("change feed open on slot {}", settings.slot);
                            start = None;
                            failures = 0;
                            let outcome = transport
                                .stream_with_shutdown(
                                    POSITION_EVERY,
                                    &mut feed,
                                    out.clone(),
                                    stop_rx.clone(),
                                )
                                .await;
                            if *stop_rx.borrow() {
                                return true;
                            }
                            if out.is_closed() {
                                return false;
                            }
                            match outcome {
                                Ok(()) => log::warn!("change feed dropped; reopening the slot"),
                                Err(error) => {
                                    log::error!("change feed failed: {error}");
                                    running_shutdown.fail(format!("change feed failed: {error}"));
                                    return true;
                                }
                            }
                        }
                        Err(error) => {
                            failures += 1;
                            log::error!("opening the change feed (attempt {failures}): {error}");
                            if let Ok(false) =
                                Transport::slot_exists(&settings.dsn, &settings.slot).await
                            {
                                log::error!(
                                    "slot {} is gone, and a slot made again would skip the changes since; stopping so a restart begins on a fresh slot and snapshot",
                                    settings.slot
                                );
                                running_shutdown.fail(format!(
                                    "change-feed slot {} disappeared",
                                    settings.slot
                                ));
                                return true;
                            }
                        }
                    }
                    let backoff = Duration::from_secs(1 << failures.min(4));
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        changed = stop_rx.changed() => {
                            if changed.is_ok() && *stop_rx.borrow() {
                                return true;
                            }
                        }
                    }
                }
            });
            if stopped {
                log::info!("change feed thread stopped gracefully");
            } else {
                log::error!("change feed thread stopped: the engine is gone");
                if !shutdown.requested() {
                    shutdown.fail("change feed thread stopped: the engine is gone");
                }
            }
        })
        .map_err(|error| format!("feed thread: {error}"))?;
    Ok((
        transactions,
        FeedHandle {
            stop,
            thread: Some(thread),
        },
    ))
}

/// Stop the feed thread and wait until its replication connection is closed.
pub async fn stop_feed(mut feed: FeedHandle) -> Result<(), String> {
    feed.stop.send_replace(true);
    let Some(thread) = feed.thread.take() else {
        return Ok(());
    };
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("streamgres-feed-join".to_owned())
        .spawn(move || {
            let outcome = thread
                .join()
                .map_err(|_| "change feed thread panicked while stopping".to_owned());
            let _ = done_tx.send(outcome);
        })
        .map_err(|error| format!("joining change feed thread: {error}"))?;
    match tokio::time::timeout(FEED_STOP_GRACE, done_rx).await {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) => Err("change feed join worker stopped unexpectedly".to_owned()),
        Err(_) => Err(format!(
            "change feed did not stop within {FEED_STOP_GRACE:?}"
        )),
    }
}

/// Brings the engine up inside a `LocalSet`: slot, storage with its first snapshot, feed from that snapshot's point, then the service.
pub async fn start(
    settings: &Settings,
    catalog: Arc<Catalog>,
    reads: tokio::runtime::Handle,
    shutdown: Shutdown,
) -> Result<(Started, ServiceTask), String> {
    Transport::cleanup_inactive_slots(&settings.dsn, settings.slot_cleanup_age)
        .await
        .map_err(|error| format!("cleaning up inactive replication slots: {error}"))?;
    Transport::prepare(&settings.dsn, &settings.slot, &settings.publication)
        .await
        .map_err(|error| format!("preparing the change feed: {error}"))?;
    let mut config: tokio_postgres::Config = settings
        .dsn
        .parse()
        .map_err(|error| format!("connecting the storage: {error}"))?;
    settings.keepalive.apply(&mut config);
    let mut read_config: tokio_postgres::Config = settings
        .read_dsn
        .parse()
        .map_err(|error| format!("connecting the read pool: {error}"))?;
    settings.keepalive.apply(&mut read_config);
    let pg =
        PgStorage::connect_configured_with_read_config(config, read_config, catalog.clone(), reads)
            .await
            .map_err(|error| format!("connecting the storage: {error}"))?
            .with_rotation(settings.snapshot_rotation)
            .with_read_connections(settings.read_connections)
            .with_read_idle_connections(settings.read_idle_connections)
            .with_read_timeout(settings.read_timeout);
    let (feed, feed_handle) =
        spawn_feed(settings.clone(), catalog.clone(), pg.first_position(), shutdown)?;
    let limit = pg.read_row_limit() as u64;
    let storage = Rc::new(pg);
    // Unbounded because the cache also sends commands to the service, and two bounded channels could each wait on the other.
    let (sink, events) = mpsc::unbounded_channel();
    let engine = MultiTableIVM::new();
    let (service, planned) = Service::new(engine, storage.clone(), sink.clone());
    let (commands, unplanned) = mpsc::channel(1024);
    spawn_local(plan::serve(unplanned, planned, sink, storage, limit));
    let service = if settings.settle_reports {
        service.with_settle_reports()
    } else {
        service
    };
    let service = spawn_local(service.with_feed(feed).run());
    Ok((
        Started {
            commands,
            events,
            feed: feed_handle,
        },
        service,
    ))
}
