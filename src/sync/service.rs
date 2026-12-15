//! The asynchronous driver: one task owns the runtime, routes the feed and commands, runs every read as its own task, and tells its consumer everything on one event stream.

use std::rc::Rc;
use std::time::{Duration, Instant};

/// PostgreSQL's epoch (2000-01-01) in microseconds since the Unix epoch.
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

use tokio::sync::mpsc;
use tokio::task::spawn_local;

use super::runtime::{Runtime, Step};
use super::storage::{Storage, StorageError};
use crate::ivm::{Delta, Engine, Fetch, FetchId};
use crate::model::frame::SharedRow;
use crate::model::{
    DataFrameKey, DataFrameRow, IdMap, Position, Fetched, SubId, WriteQuery,
};

/// How many finished reads may wait for the loop to land them.
const READ_RESULTS_MAX: usize = 1024;

/// What a client of the service can ask: register, unregister, or hand in a transaction when there is no feed.
pub enum Command<Q> {
    Register { query: Q, token: u64 },
    Unregister(SubId),
    #[cfg(feature = "internals")]
    Transaction(Transaction),
}

/// One committed transaction, applied as one step so no read lands inside it and no consumer sees half of it.
#[derive(Debug)]
pub struct Transaction {
    pub writes: Vec<WriteQuery>,
    pub at: Position,
    pub progress: Position,
    pub received: Instant,
    pub committed_at_micros: i64,
}

impl Transaction {
    /// The feed's position with no transaction, the step that moves the engine and waiting snapshots while nobody writes.
    pub fn mark(position: Position) -> Self {
        Self::new(Vec::new(), position)
    }

    /// Whether the feed is sending this transaction again after a reconnect, since it committed at or below `position`.
    pub fn repeats(&self, position: Position) -> bool {
        !self.is_mark() && self.at <= position
    }

    /// Whether this is a position mark rather than a transaction Postgres committed.
    pub fn is_mark(&self) -> bool {
        self.writes.is_empty() && self.committed_at_micros == 0
    }

    /// A transaction of `writes` committed at `at` and received now.
    pub fn new(writes: Vec<WriteQuery>, at: Position) -> Self {
        Transaction {
            writes,
            at,
            progress: at,
            received: Instant::now(),
            committed_at_micros: 0,
        }
    }

}

/// What the service tells its consumer, each step's changes travelling inside the event that ends it; a subscription is always named before anything about it.
#[derive(Debug)]
pub enum Notice {
    Registered {
        token: u64,
        sub: SubId,
        updates: Vec<Delta>,
    },
    Landed {
        updates: Vec<Delta>,
    },
    Refused {
        sub: SubId,
        reason: String,
    },
    Unplanned {
        token: u64,
        reason: String,
        lasting: bool,
    },
    Committed {
        updates: Vec<Delta>,
        position: Position,
        received: Instant,
    },
    Hydrated(Vec<SubId>),
    Unsettled(Vec<SubId>),
    Capped {
        sub: SubId,
    },
}

/// How a step ended: what its deltas travel inside of.
enum Outcome {
    Registered {
        token: u64,
        sub: SubId,
    },
    Landed,
    Committed {
        position: Position,
        received: Instant,
    },
    Nothing,
}

/// The loop's handles: the command inlet, the feed inlet when there is one, and the event outlet.
pub struct Service<E: Engine, S: Storage> {
    runtime: Runtime<E>,
    storage: Rc<S>,
    commands: mpsc::Receiver<Command<E::Query>>,
    feed: Option<mpsc::Receiver<Transaction>>,
    events: mpsc::UnboundedSender<Notice>,
    /// The live subscriptions: nothing is said about one once it is gone.
    live: IdMap<SubId, ()>,
    /// Subscriptions registered but not yet reported hydrated.
    awaiting: IdMap<SubId, ()>,
    /// When every awaited subscription was last checked for completion.
    swept: Instant,
    /// The thread that frees dropped rows and landed batches, so the engine pays only for its bookkeeping.
    reaper: std::sync::mpsc::Sender<Dead>,
    lag_warned: Option<Instant>,
    /// Whether consumers are told when a subscription's rows become incomplete and complete again.
    settle_reports: bool,
    results: mpsc::Receiver<(FetchId, Result<Fetched, StorageError>)>,
    report: mpsc::Sender<(FetchId, Result<Fetched, StorageError>)>,
}

impl<E, S> Service<E, S>
where
    E: Engine + 'static,
    E::Query: 'static,
    S: Storage + 'static,
{
    /// A service over `engine` and `storage`, delivering to `events`, with the command sender that drives it.
    pub fn new(
        engine: E,
        storage: Rc<S>,
        events: mpsc::UnboundedSender<Notice>,
    ) -> (Self, mpsc::Sender<Command<E::Query>>) {
        let (commands_tx, commands) = mpsc::channel(1024);
        let (report, results) = mpsc::channel(READ_RESULTS_MAX);
        let service = Service {
            runtime: Runtime::new(engine),
            storage,
            commands,
            feed: None,
            events,
            live: IdMap::default(),
            awaiting: IdMap::default(),
            swept: Instant::now(),
            reaper: spawn_reaper(),
            lag_warned: None,
            settle_reports: false,
            results,
            report,
        };
        (service, commands_tx)
    }

    /// Take the committed transactions from `feed` as well.
    pub fn with_feed(mut self, feed: mpsc::Receiver<Transaction>) -> Self {
        self.feed = Some(feed);
        self
    }

    /// Reports each time a subscription's rows become incomplete and complete again, for a consumer that must never answer from partial rows.
    pub fn with_settle_reports(mut self) -> Self {
        self.settle_reports = true;
        self
    }

    /// Runs until every command sender is dropped or the feed ends, returning the runtime.
    pub async fn run(mut self) -> Runtime<E> {
        let mut commands = Vec::with_capacity(64);
        let mut transactions = Vec::with_capacity(64);
        loop {
            tokio::select! {
                taken = self.commands.recv_many(&mut commands, 64) => {
                    if taken == 0 {
                        break;
                    }
                    for command in commands.drain(..) {
                        self.handle(command);
                    }
                }
                taken = recv_transactions(&mut self.feed, &mut transactions) => {
                    if taken == 0 {
                        break;
                    }
                    for transaction in transactions.drain(..) {
                        if transaction.repeats(self.runtime.position()) {
                            continue;
                        }
                        self.commit(transaction);
                    }
                }
                result = self.results.recv() => match result {
                    Some((id, Ok(fetched))) => {
                        let waiting = self.runtime.waiting_on(id);
                        let step = self.runtime.fetched(id, fetched);
                        self.dispatch(step, Outcome::Landed);
                        self.settle(&waiting);
                        self.reap();
                    }
                    Some((id, Err(error))) => {
                        if let Some(reason) = error.refusal() {
                            log::warn!("storage read {} refused: {reason}", id.0);
                            for sub in self.runtime.refused(id) {
                                self.awaiting.remove(&sub);
                                if self.live.remove(&sub).is_some() {
                                    self.send(Notice::Refused {
                                        sub,
                                        reason: reason.to_owned(),
                                    });
                                }
                            }
                        } else {
                            log::warn!("storage read {} failed, parked: {error}", id.0);
                            let step = self.runtime.failed(id);
                            self.dispatch(step, Outcome::Nothing);
                        }
                    }
                    None => break,
                },
            }
        }
        self.runtime
    }

    /// Apply one command to the runtime and dispatch what it produced.
    fn handle(&mut self, command: Command<E::Query>) {
        match command {
            Command::Register { query, token } => {
                let (sub, step) = self.runtime.register(query);
                self.live.insert(sub, ());
                self.awaiting.insert(sub, ());
                self.dispatch(step, Outcome::Registered { token, sub });
                self.settle(&[sub]);
            }
            Command::Unregister(sub) => self.unregister(sub),
            #[cfg(feature = "internals")]
            Command::Transaction(transaction) => self.commit(transaction),
        }
    }

    /// Unsubscribe `sub`.
    fn unregister(&mut self, sub: SubId) {
        self.runtime.unregister(sub);
        self.awaiting.remove(&sub);
        self.live.remove(&sub);
        self.reap();
    }

    /// Applies one transaction as one step, routing its writes, delivering its changes together and saying where the engine is.
    fn commit(&mut self, transaction: Transaction) {
        let mark = transaction.is_mark();
        let Transaction {
            writes,
            at,
            progress,
            received,
            committed_at_micros,
        } = transaction;
        let started = Instant::now();
        let mut step = Step::default();
        for write in &writes {
            self.storage.absorb(write, at);
            let routed = self.runtime.write(write, at);
            step.updates.extend(routed.updates);
            step.selects.extend(routed.selects);
        }
        let moved = self.runtime.progress(progress);
        step.updates.extend(moved.updates);
        step.selects.extend(moved.selects);
        self.moved();
        let position = self.runtime.position();
        let routed = Instant::now();
        if !mark {
            if committed_at_micros > 0 {
                let committed_unix = committed_at_micros.saturating_add(PG_EPOCH_UNIX_MICROS);
                let now_unix = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|since| i64::try_from(since.as_micros()).unwrap_or(i64::MAX))
                    .unwrap_or(0);
                let lag = u64::try_from(now_unix - committed_unix).unwrap_or(0);
                if lag >= 5_000_000
                    && self
                        .lag_warned
                        .is_none_or(|warned| warned.elapsed() >= Duration::from_secs(60))
                {
                    self.lag_warned = Some(Instant::now());
                    log::warn!(
                        "the feed is {:.1} s behind PostgreSQL's commits at position {}",
                        lag as f64 / 1_000_000.0,
                        at.0
                    );
                }
            }
            log::debug!(
                "transaction routed: position {}, {} writes, {} updates, {} reads, {:.2} ms",
                at.0,
                writes.len(),
                step.updates.len(),
                step.selects.len(),
                routed.duration_since(started).as_secs_f64() * 1000.0
            );
        }
        self.dispatch(
            step,
            Outcome::Committed { position, received },
        );
        self.reap();
    }

    /// Hands the rows the engine dropped and the batches it landed to the reaper thread.
    fn reap(&mut self) {
        let dead = self.runtime.take_dead();
        if !dead.is_empty() {
            let _ = self.reaper.send(Dead::Rows(dead));
        }
        for batch in self.runtime.take_landed() {
            if !batch.is_empty() {
                let _ = self.reaper.send(Dead::Landed(batch));
            }
        }
    }

    fn send(&self, event: Notice) {
        let _ = self.events.send(event);
    }

    /// The stream moved: tell the storage, and learn its floor.
    fn moved(&mut self) {
        self.storage.advance(self.runtime.position());
        self.runtime.set_floor(self.storage.floor());
    }

    /// Delivers a step's changes in the event its outcome calls for, starts its reads as tasks, and names the subscriptions now hydrated.
    fn dispatch(&mut self, step: Step, outcome: Outcome) {
        let Step { updates, selects } = step;
        if self.settle_reports {
            self.unsettle(&selects);
        }
        match outcome {
            Outcome::Registered { token, sub } => self.send(Notice::Registered {
                token,
                sub,
                updates,
            }),
            Outcome::Landed => {
                if !updates.is_empty() {
                    self.send(Notice::Landed { updates });
                }
            }
            Outcome::Committed { position, received } => self.send(Notice::Committed {
                updates,
                position,
                received,
            }),
            Outcome::Nothing => {
                debug_assert!(updates.is_empty(), "a parked read has no deltas");
            }
        }
        for fetch in selects {
            self.spawn(fetch);
        }
        for sub in self.runtime.take_capped() {
            if self.live.contains_key(&sub) {
                self.send(Notice::Capped { sub });
            }
        }
        if self.swept.elapsed() >= Duration::from_secs(1) {
            self.swept = Instant::now();
            let all: Vec<SubId> = self.awaiting.keys().copied().collect();
            self.settle(&all);
        }
    }

    /// Name the settled subscriptions `reads` were issued for, and await them again.
    fn unsettle(&mut self, reads: &[Fetch]) {
        let mut unsettled = Vec::new();
        for read in reads {
            for sub in self.runtime.engine().waiting_on(read) {
                if self.awaiting.contains_key(&sub) || !self.live.contains_key(&sub) {
                    continue;
                }
                self.awaiting.insert(sub, ());
                unsettled.push(sub);
            }
        }
        if !unsettled.is_empty() {
            self.send(Notice::Unsettled(unsettled));
        }
    }

    /// Names the awaited `candidates` whose first rows have all arrived, sweeping every awaited one at most once a second besides.
    fn settle(&mut self, candidates: &[SubId]) {
        let hydrated: Vec<SubId> = candidates
            .iter()
            .copied()
            .filter(|sub| {
                self.awaiting.contains_key(sub)
                    && self.live.contains_key(sub)
                    && self.runtime.engine().hydrated(*sub)
            })
            .collect();
        if hydrated.is_empty() {
            return;
        }
        for sub in &hydrated {
            self.awaiting.remove(sub);
        }
        self.send(Notice::Hydrated(hydrated));
    }

    /// Run one read as its own task, reporting the result into the loop.
    fn spawn(&mut self, fetch: Fetch) {
        let storage = self.storage.clone();
        let report = self.report.clone();
        spawn_local(async move {
            let result = storage.select_shared(fetch.query.clone()).await;
            // A full channel makes the read wait its turn; the loop drains it on every turn.
            let _ = report.send((fetch.id, result)).await;
        });
    }
}

/// Takes up to a batch of transactions from the feed, waiting forever when there is none.
async fn recv_transactions(
    feed: &mut Option<mpsc::Receiver<Transaction>>,
    buffer: &mut Vec<Transaction>,
) -> usize {
    match feed {
        Some(feed) => feed.recv_many(buffer, 64).await,
        None => std::future::pending().await,
    }
}

/// What the reaper frees: rows whose last holder let go, and landed reads' batches.
enum Dead {
    Rows(Vec<SharedRow>),
    Landed(Vec<(DataFrameKey, DataFrameRow)>),
}

/// Starts the thread that frees dropped rows, which ends when its last sender is gone.
fn spawn_reaper() -> std::sync::mpsc::Sender<Dead> {
    // Unbounded so the engine thread never waits on the allocator; it carries only rows the engine already let go.
    let (sender, receiver) = std::sync::mpsc::channel::<Dead>();
    let spawned = std::thread::Builder::new()
        .name("streamgres-reaper".to_owned())
        .spawn(move || {
            while let Ok(batch) = receiver.recv() {
                match batch {
                    Dead::Rows(rows) => drop(rows),
                    Dead::Landed(rows) => drop(rows),
                }
            }
        });
    if let Err(error) = spawned {
        log::warn!(
            "the reaper thread could not start ({error}); rows are freed on the engine thread"
        );
    }
    sender
}
