//! The seam between the cache and its engine, and the supervisor that restarts a failed instance after a wait that doubles while failures keep coming.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::CatalogVersion;
use super::Sql;
use super::rows::Rows;
use super::state::{Carried, Phase, Running, Shared};
use crate::model::{Catalog, MultiTableReadQuery, Position, SubId};
use crate::shutdown::Shutdown;
use crate::sync::pg::connections::SessionError;
use crate::sync::{Command, Notice};

/// A future the supervisor's thread polls; it need not be `Send`.
pub(crate) type LocalFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// A future any runtime may poll.
pub(crate) type SendFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What the cache drives a running instance by.
pub(crate) struct Instance {
    /// Where the cache sends subscriptions and their ends.
    pub commands: mpsc::Sender<Command<MultiTableReadQuery>>,
    /// What the engine reports: rows, positions, refusals.
    pub events: mpsc::UnboundedReceiver<Notice>,
    /// The catalog the instance reads by, as it follows schema changes.
    pub catalog: Arc<Catalog>,
    /// Where the source is, sampled apart from the change feed, with the instant just before each sample was asked.
    pub source: mpsc::Receiver<(Position, Instant)>,
    /// Ends when the instance fails, with why.
    pub failed: LocalFuture<'static, String>,
    /// What logs and metrics call this instance (a replication slot).
    pub name: String,
}

/// The cache's part of an instance's life, serving until the instance fails or the cache stops.
pub(crate) type Serve<'a> = Box<dyn FnOnce(Instance) -> LocalFuture<'a, Result<(), String>> + 'a>;

/// The failure of one engine instance.
#[derive(Debug)]
pub(crate) enum EngineError {
    Setup(String),
    Retry(String),
}

impl EngineError {
    pub(super) fn reason(&self) -> &str {
        match self {
            Self::Setup(reason) | Self::Retry(reason) => reason,
        }
    }
}

impl From<String> for EngineError {
    fn from(reason: String) -> Self {
        Self::Retry(reason)
    }
}

/// An engine the cache can run and read the origin of.
pub(crate) trait Engine: Send + Sync + 'static {
    /// Runs one instance on this thread, tearing down whatever it left behind once `serve` returns, and says why it ended.
    fn run(
        &self,
        stopping: &Shutdown,
        start_timeout: Duration,
        serve: Serve<'_>,
    ) -> Result<(), EngineError>;

    /// Reads the statement from Postgres itself within `timeout`, for a read the engine cannot answer.
    fn read_origin<'a>(
        &'a self,
        sql: Arc<Sql>,
        timeout: Duration,
        reuse_session: bool,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> SendFuture<'a, Result<Rows, SessionError>>;

    /// Catalog admission must not depend on an engine instance being ready.
    fn origin_catalog(&self) -> SendFuture<'_, Result<Arc<crate::model::Catalog>, String>> {
        Box::pin(async { Err("origin catalog discovery is not available".to_owned()) })
    }

    /// Every type of the origin's own schemas with its OID and its array type's OID, which an adapter names custom binds by.
    fn origin_types(&self, timeout: Duration) -> SendFuture<'_, Result<Vec<TypeOid>, String>>;

    /// Runs the reader check `sql` on the origin and returns its row, telling which tables Streamgres's connection reads otherwise than the engine.
    fn check_origin<'a>(
        &'a self,
        sql: &'a str,
        params: [Vec<String>; 3],
    ) -> SendFuture<'a, Result<Vec<String>, String>>;
}

/// A type of the origin: its schema, name, OID and array type's OID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TypeOid {
    pub schema: String,
    pub name: String,
    pub oid: u32,
    pub array_oid: u32,
    pub visible: bool,
}

/// The first wait after a failure.
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
/// The longest wait between instances.
const LAST_BACKOFF: Duration = Duration::from_secs(30);
/// How long an instance must have run for its failure to start the backoff over.
const STEADY: Duration = Duration::from_secs(60);
/// How often the kept queries are swept ([`super::state::State::sweep`]).
const SWEEP_EVERY: Duration = Duration::from_secs(1);
/// The most notices absorbed before Watches move, so a long burst still lets them move, and readers in, along the way.
const ABSORB_BATCH_MAX: usize = 256;

/// Starts the supervisor thread, or leaves the cache down with the reason when the thread cannot start.
pub(super) fn spawn(shared: Arc<Shared>) -> Option<std::thread::JoinHandle<()>> {
    let supervised = shared.clone();
    let spawned = std::thread::Builder::new()
        .name("streamgres-supervisor".to_owned())
        .spawn(move || supervise(&supervised));
    match spawned {
        Ok(handle) => Some(handle),
        Err(error) => {
            shared.write().phase =
                Phase::Down(format!("the engine thread did not start: {error}").into());
            shared.notify();
            None
        }
    }
}

/// Runs instances until the cache is stopped.
fn supervise(shared: &Shared) {
    supervise_with(shared, |shared| {
        let serve: Serve<'_> = Box::new(move |instance| Box::pin(serve(shared, instance)));
        shared
            .engine
            .run(&shared.stopping, shared.config.start_timeout, serve)
    });
}

fn supervise_with(shared: &Shared, mut run: impl FnMut(&Shared) -> Result<(), EngineError>) {
    let mut backoff = FIRST_BACKOFF;
    let mut instances = 0u64;
    while !shared.stopping.requested() {
        if instances > 0 {
            shared.counters.restarts.fetch_add(1, Ordering::Relaxed);
        }
        instances += 1;
        let started = Instant::now();
        let outcome =
            std::panic::catch_unwind(AssertUnwindSafe(|| run(shared))).unwrap_or_else(|panic| {
                Err(EngineError::Retry(format!(
                    "the engine panicked: {}",
                    panic_text(panic.as_ref())
                )))
            });
        {
            let mut state = shared.write();
            if matches!(state.phase, Phase::Stopped) {
                return;
            }
            let error = outcome
                .err()
                .unwrap_or_else(|| EngineError::Retry("the engine stopped".to_owned()));
            log::warn!(
                "embedded engine down: {}; starting another in {backoff:?}",
                error.reason()
            );
            state.phase = Phase::Down(error);
        }
        shared.notify();
        if started.elapsed() >= STEADY {
            backoff = FIRST_BACKOFF;
        }
        let deadline = Instant::now() + backoff;
        while Instant::now() < deadline {
            if shared.stopping.requested() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        backoff = (backoff * 2).min(LAST_BACKOFF);
    }
}

/// What a panic carried, when it was text.
pub(super) fn panic_text(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

/// Registers again on this engine each query the one before kept, parsed against this engine's catalog; a statement that no longer parses is dropped.
async fn rehydrate(
    shared: &Shared,
    carried: Vec<Carried>,
    catalog: &Arc<Catalog>,
    commands: &mpsc::Sender<Command<MultiTableReadQuery>>,
    unsubscribe: &mpsc::UnboundedSender<SubId>,
) -> Result<(), String> {
    if carried.is_empty() {
        return Ok(());
    }
    let version = CatalogVersion::of(catalog);
    let config = &shared.config;
    let mut dropped = 0usize;
    let mut registers = Vec::new();
    for kept in carried {
        let select = match shared
            .parsed
            .get_or_parse(&kept.sql, &kept.binds, &version, catalog)
        {
            Ok(select) => select,
            Err(reason) => {
                log::warn!("a kept query is not loaded again: {reason}");
                dropped += 1;
                continue;
            }
        };
        let id = {
            let mut state = shared.write();
            if let Some(kept_entry) = state.entry_of(&select.query) {
                if let Some(entry) = state.entries.get_mut(&kept_entry) {
                    entry.watched |= kept.watched;
                    entry.touch(shared.now(), kept.usage.ttl());
                }
                continue;
            }
            let (id, evicted) = state.add_entry(
                select.query.clone(),
                config.max_entries,
                shared.now(),
                kept.usage.ttl(),
                kept.sql,
                kept.binds,
            );
            if let Some(entry) = state.entries.get_mut(&id) {
                // The query keeps its last read and ttl, so a restart does not extend its life.
                entry.usage = kept.usage;
                entry.watched = kept.watched;
            }
            for sub in evicted
                .into_iter()
                .chain(state.keep_within(config, &shared.counters))
            {
                let _ = unsubscribe.send(sub);
            }
            id
        };
        registers.push((
            id,
            Command::Register {
                query: select.query.clone(),
                token: id,
            },
        ));
    }
    let loaded = register_carried(shared, registers, commands).await?;
    shared.notify();
    log::info!("loading {loaded} kept queries again after a restart ({dropped} no longer parse)");
    Ok(())
}

async fn register_carried(
    shared: &Shared,
    registers: Vec<(u64, Command<MultiTableReadQuery>)>,
    commands: &mpsc::Sender<Command<MultiTableReadQuery>>,
) -> Result<usize, String> {
    let mut loaded = 0;
    for (id, register) in registers {
        if !shared.read().entries.contains_key(&id) {
            continue;
        }
        commands
            .send(register)
            .await
            .map_err(|_| "the engine's command channel closed".to_owned())?;
        loaded += 1;
    }
    Ok(loaded)
}

/// Marks the cache running on `instance` and applies its events until it fails or the cache stops.
async fn serve(shared: &Shared, instance: Instance) -> Result<(), String> {
    let Instance {
        commands,
        mut events,
        catalog,
        mut source,
        mut failed,
        name,
    } = instance;
    // Unbounded because a reader holding the state's lock cannot wait, and each id is an entry it dropped, of at most `max_entries`.
    let (unsubscribe, mut unsubscribed) = mpsc::unbounded_channel();
    let carried = {
        let mut state = shared.write();
        if matches!(state.phase, Phase::Stopped) {
            return Ok(());
        }
        let carried = state.carry(shared.now());
        state.started(Running {
            commands: commands.clone(),
            unsubscribe: unsubscribe.clone(),
            catalog: catalog.clone(),
            name: name.clone(),
        });
        carried
    };
    shared.watches().restarted();
    shared.notify();
    log::info!("embedded engine running on {name}");
    rehydrate(shared, carried, &catalog, &commands, &unsubscribe).await?;
    let config = &shared.config;
    let mut sweep = tokio::time::interval(SWEEP_EVERY);
    loop {
        let ended: Vec<SubId> = tokio::select! {
            event = events.recv() => {
                let Some(event) = event else {
                    return Err("the engine's events ended".to_owned());
                };
                let ended = absorb(shared, event, &mut events);
                shared.notify();
                super::watch::advance(shared);
                ended
            }
            sample = source.recv() => {
                let Some((position, sampled)) = sample else {
                    return Err("the source's samples ended".to_owned());
                };
                shared.write().observe_source(position, sampled);
                shared.notify();
                Vec::new()
            }
            sub = unsubscribed.recv() => sub.into_iter().collect(),
            _ = sweep.tick() => {
                let ended = shared.write().sweep(shared.now(), config);
                // A Watch also moves on a quiet database: a dropped query is registered again, and an ended one let go.
                super::watch::advance(shared);
                ended
            }
            () = shared.stopping.wait() => return Ok(()),
            reason = &mut failed => return Err(reason),
        };
        // An unsubscribe waits for room, since a lost one would keep a query nobody reads.
        for sub in ended {
            tokio::select! {
                sent = commands.send(Command::Unregister(sub)) => {
                    sent.map_err(|_| "the engine's command channel closed".to_owned())?;
                }
                () = shared.stopping.wait() => return Ok(()),
                reason = &mut failed => return Err(reason),
            }
        }
    }
}

/// Absorbs `first` and the notices already queued behind it, at most [`ABSORB_BATCH_MAX`], so a burst of commits costs a Watch one new view, not one per commit.
fn absorb(
    shared: &Shared,
    first: Notice,
    events: &mut mpsc::UnboundedReceiver<Notice>,
) -> Vec<SubId> {
    let (config, counters) = (&shared.config, &shared.counters);
    let mut ended = shared.write().absorb(first, config, counters);
    for _ in 1..ABSORB_BATCH_MAX {
        let Ok(event) = events.try_recv() else {
            break;
        };
        ended.extend(shared.write().absorb(event, config, counters));
    }
    ended
}

#[cfg(test)]
#[path = "engine_tests.rs"]
pub(super) mod tests;
