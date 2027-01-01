//! What the cache holds, shared between the engine's thread and readers, where a read of a kept query takes the lock shared and touches only an atomic.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};

use super::config::Ttl;
use super::engine::Engine;
use super::metrics::Counters;
use super::rows::Projected;
use super::{CacheConfig, CatalogVersion, Refusal};
use crate::compose::Joined;
use crate::ivm::{Delta, QueryPart};
use crate::model::{
    Catalog, DataFrameKey, DataFrameOperation, DataFrameRow, MultiTableReadQuery, Position, SubId,
};
use crate::parser::{Bind, Projection, ResultPlan, Select};
use crate::shutdown::Shutdown;
use crate::sync::{Command, Notice};

/// Where the engine is in its life.
pub(super) enum Phase {
    Starting,
    Running(Running),
    /// It failed, and a fresh one will be started; why it failed.
    Down(super::EngineError),
    Stopped,
}

/// A running engine: how to talk to it and the catalog it reads by.
pub(super) struct Running {
    pub commands: mpsc::Sender<Command<MultiTableReadQuery>>,
    /// Subscriptions to end, on an unbounded channel since a reader cannot wait and an unsubscribe must not be lost.
    pub unsubscribe: mpsc::UnboundedSender<SubId>,
    pub catalog: Arc<Catalog>,
    /// What the engine calls this instance (its replication slot).
    pub name: String,
}

/// How far a query's rows are.
pub(super) enum Fill {
    /// Its first rows have not all arrived; since when.
    Pending(Instant),
    Ready,
    /// A change left its rows incomplete until a storage read lands; since when, and the changes held back so reads see the rows as they last were exact (`None` once they are applied early).
    Settling(Instant, Option<Vec<(QueryPart, DataFrameOperation)>>),
}

/// One statement shape's projection of a query's ordered rows.
pub(super) struct Kept {
    pub projection: Projection,
    pub plan: ResultPlan,
    pub version: CatalogVersion,
    pub rows: Arc<Projected>,
}
impl Kept {
    fn bytes(&self) -> usize {
        self.rows
            .bytes()
            .saturating_add(super::parse::plan_bytes(&self.plan))
    }
}

/// One query kept current.
pub(super) struct Entry {
    pub query: MultiTableReadQuery,
    /// The statement that first loaded it, for inspection and to load it again after a restart.
    pub sql: Arc<str>,
    /// That statement's bind values.
    pub binds: Arc<[Bind]>,
    pub sub: Option<SubId>,
    pub fill: Fill,
    /// The rows of each part of the query's tree.
    pub parts: HashMap<QueryPart, HashMap<DataFrameKey, Arc<DataFrameRow>>>,
    /// The joined rows in the statement's order, kept until the rows next change.
    pub ordered: Option<Arc<[Joined]>>,
    pub ordered_by: Option<ResultPlan>,
    /// Each statement shape's projection of `ordered`, dropped with it.
    pub projected: Vec<Kept>,
    /// Bumped by every change of the rows, so an ordering built from an older snapshot is not kept.
    pub generation: u64,
    /// What the changes held back while it settles weigh, counted in `bytes` too.
    pub held_back: usize,
    /// Its last read and longest requested ttl, also updated by local hits.
    pub usage: Arc<Usage>,
    /// Whether a Watch reads it, which keeps it from expiring or being evicted.
    pub watched: bool,
    /// What `parts` and `projected` weigh, as [`row_bytes`] counts.
    bytes: usize,
}

impl Entry {
    fn ordered_bytes(&self) -> usize {
        self.ordered
            .as_ref()
            .map_or(0, |rows| crate::compose::ordered_bytes(rows))
            .saturating_add(self.ordered_by.as_ref().map_or(0, super::parse::plan_bytes))
    }
    /// Its ttl.
    pub fn ttl(&self) -> Ttl {
        self.usage.ttl()
    }
    pub fn idle(&self, now: u64) -> u64 {
        self.usage.idle(now)
    }
    pub fn touch(&self, now: u64, ttl: Ttl) {
        self.usage.touch(now, ttl);
    }
}

/// A query kept by an engine that stopped: its statement, and its last read and ttl, which carry over.
pub(super) struct Carried {
    pub sql: Arc<str>,
    pub binds: Arc<[Bind]>,
    pub usage: Arc<Usage>,
    /// Whether a Watch reads it, so the next engine keeps it from eviction while it loads.
    pub watched: bool,
}

/// Retention shared with answers kept on threads, so a hit counts even when it takes no lock.
pub(super) struct Usage {
    last_read: AtomicU64,
    ttl: AtomicU64,
}
impl Usage {
    pub fn new(now: u64, ttl: Ttl) -> Self {
        Self {
            last_read: AtomicU64::new(now),
            ttl: AtomicU64::new(ttl.millis()),
        }
    }
    pub fn ttl(&self) -> Ttl {
        match self.ttl.load(Ordering::Relaxed) {
            0 => Ttl::Immediate,
            u64::MAX => Ttl::Forever,
            millis => Ttl::After(Duration::from_millis(millis)),
        }
    }
    pub fn idle(&self, now: u64) -> u64 {
        now.saturating_sub(self.last_read.load(Ordering::Relaxed))
    }
    pub fn touch(&self, now: u64, ttl: Ttl) {
        self.ttl.fetch_max(ttl.millis(), Ordering::Relaxed);
        self.last_read.fetch_max(now, Ordering::Relaxed);
    }
}

/// Everything behind the state's lock.
pub(super) struct State {
    pub phase: Phase,
    pub entries: HashMap<u64, Entry>,
    by_query: HashMap<MultiTableReadQuery, u64>,
    by_sub: HashMap<SubId, u64>,
    next_id: u64,
    /// Every transaction committed at or below this has been applied.
    pub position: Position,
    /// When the engine last told where the feed is.
    heard: Option<Instant>,
    /// How long the last event waited in this process before it was applied.
    queued: Duration,
    /// How far behind its commit the source sent the last transaction, and when that was heard.
    behind: Option<(Duration, Instant)>,
    /// Source samples waiting for the engine to apply their WAL position.
    samples: VecDeque<(Position, Instant)>,
    /// When the freshest applied source position was sampled.
    confirmed: Option<Instant>,
    refused: HashMap<MultiTableReadQuery, (Arc<str>, Instant)>,
    refused_bytes: usize,
    /// What every entry weighs together.
    bytes: usize,
    /// What the Watches' last views weigh, kept outside the entries but within the same budget.
    watched_bytes: usize,
    /// Entries a change left weighing more than one query may.
    overweight: Vec<u64>,
}

/// How long the source's reported lag is believed without another transaction, after which a quiet stream means the source is not behind.
const BEHIND_STANDS: Duration = Duration::from_secs(1);

/// How long an answer kept on a thread stands without touching its entry.
const LOCAL_TOUCH: Duration = Duration::from_secs(1);

pub(super) use super::parse::ParseMemo;

/// The state behind its lock, the condition readers wait on, and what needs no lock.
pub(super) struct Shared {
    state: RwLock<State>,
    /// This cache's own allocation, which tells its thread-kept answers from another cache's.
    pub identity: Arc<()>,
    /// Bumped by every change of the state, before its lock is let go.
    pub revision: AtomicU64,
    /// Counts the state's changes; a reader waits for it to move.
    epoch: AtomicU64,
    wait_gate: Mutex<()>,
    changed: Condvar,
    /// Wakes the reads waiting on Streamgres's runtime at every change of the state.
    wakes: watch::Sender<()>,
    pub parsed: ParseMemo,
    pub counters: Counters,
    pub config: CacheConfig,
    /// The engine the cache runs and reads the origin of.
    pub engine: Arc<dyn Engine>,
    /// Asked once, when the cache is stopped.
    pub stopping: Shutdown,
    started: Instant,
    /// The queries watched for `on_change`; taken before the state's lock when both are held.
    watches: Mutex<super::watch::Registry>,
}

/// The state's write lock, which bumps the revision as it is released so no reader keeps an answer from before the change.
pub(super) struct StateWrite<'a> {
    shared: &'a Shared,
    guard: RwLockWriteGuard<'a, State>,
}
impl std::ops::Deref for StateWrite<'_> {
    type Target = State;
    fn deref(&self) -> &State {
        &self.guard
    }
}
impl std::ops::DerefMut for StateWrite<'_> {
    fn deref_mut(&mut self) -> &mut State {
        &mut self.guard
    }
}
impl Drop for StateWrite<'_> {
    fn drop(&mut self) {
        self.shared.revision.fetch_add(1, Ordering::Release);
    }
}

impl Shared {
    pub fn new(config: CacheConfig, engine: Arc<dyn Engine>) -> Self {
        Shared {
            identity: Arc::new(()),
            revision: AtomicU64::new(0),
            state: RwLock::new(State {
                phase: Phase::Starting,
                entries: HashMap::new(),
                by_query: HashMap::new(),
                by_sub: HashMap::new(),
                next_id: 1,
                position: Position(0),
                heard: None,
                queued: Duration::ZERO,
                behind: None,
                samples: VecDeque::new(),
                confirmed: None,
                refused: HashMap::new(),
                refused_bytes: 0,
                bytes: 0,
                watched_bytes: 0,
                overweight: Vec::new(),
            }),
            epoch: AtomicU64::new(0),
            wait_gate: Mutex::new(()),
            changed: Condvar::new(),
            wakes: watch::channel(()).0,
            parsed: ParseMemo::new(),
            counters: Counters::default(),
            config,
            engine,
            stopping: Shutdown::new(),
            started: Instant::now(),
            watches: Mutex::new(super::watch::Registry::default()),
        }
    }

    /// The watched queries, read through a poisoned lock since each change to them completes before release.
    pub fn watches(&self) -> std::sync::MutexGuard<'_, super::watch::Registry> {
        self.watches
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The catalog of the running engine.
    pub fn catalog(&self) -> Option<Arc<Catalog>> {
        self.read()
            .running()
            .ok()
            .map(|running| running.catalog.clone())
    }

    /// The state shared with other readers, read through a poisoned lock since every change completes before release.
    pub fn read(&self) -> RwLockReadGuard<'_, State> {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The state to change, followed by [`Shared::notify`] once released to wake waiting readers.
    pub fn write(&self) -> StateWrite<'_> {
        StateWrite {
            shared: self,
            guard: self
                .state
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        }
    }

    /// How many times the state has changed, so [`Shared::wait`] can tell a change made since.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Waits without losing a notification between the state read and sleep.
    pub fn wait(&self, seen: u64, timeout: Duration) {
        let gate = self
            .wait_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = self
            .changed
            .wait_timeout_while(gate, timeout, |_| self.epoch() == seen);
    }

    /// Wakes waiters. Cache hits only read the atomic epoch.
    pub fn notify(&self) {
        let _gate = self
            .wait_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.epoch.fetch_add(1, Ordering::Release);
        self.changed.notify_all();
        self.wakes.send_replace(());
    }

    /// A receiver that sees every change of the state from now on, for a read awaiting one.
    pub fn changes(&self) -> watch::Receiver<()> {
        self.wakes.subscribe()
    }

    /// Milliseconds since the cache started, the clock of [`Entry::touch`].
    pub fn now(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Marks the cache stopped and asks any starting or running engine to stop.
    pub fn stop(&self) {
        self.watches().close();
        self.write().phase = Phase::Stopped;
        self.stopping.request();
        self.notify();
    }
}

/// The bytes of a query's two copies and its bookkeeping, counted even when its result is empty.
pub(super) fn entry_metadata_bytes(query: &MultiTableReadQuery) -> usize {
    super::parse::query_bytes(query)
        .saturating_mul(2)
        .saturating_add(std::mem::size_of::<Entry>() + 128)
}

/// A row's weight in the budget, estimated from the lengths of its values.
pub(super) fn row_bytes(row: &DataFrameRow) -> usize {
    128 + row
        .data
        .iter()
        .map(|(name, value)| 32 + name.as_str().len() + value_bytes(value))
        .sum::<usize>()
}

pub(super) use crate::compose::value_bytes;

impl State {
    /// How stale an answer given now may be, from the newest applied sample and the last event's wait and reported lag.
    pub fn lag(&self) -> Duration {
        let behind = match self.behind {
            Some((behind, at)) if at.elapsed() < BEHIND_STANDS => behind,
            _ => Duration::ZERO,
        };
        self.queued
            .saturating_add(behind)
            .max(self.confirmed.map_or(Duration::ZERO, |at| at.elapsed()))
    }

    /// Whether reads can be answered now: the engine running, recently heard, and within `max_lag` of a fresh sample.
    pub fn readiness(&self, config: &CacheConfig) -> Result<(), Refusal> {
        match &self.phase {
            Phase::Running(_)
                if self
                    .confirmed
                    .is_none_or(|at| at.elapsed() > config.max_lag) =>
            {
                Err(Refusal::NotReady(
                    "no recently sampled source position has been applied".to_owned(),
                ))
            }
            Phase::Running(_) => match self.heard {
                Some(heard) if heard.elapsed() > config.max_lag => Err(Refusal::NotReady(format!(
                    "the engine has not heard the database for {:?}",
                    heard.elapsed()
                ))),
                Some(_) if self.lag() > config.max_lag => Err(Refusal::NotReady(format!(
                    "the engine is {:?} behind the database",
                    self.lag()
                ))),
                Some(_) => Ok(()),
                None => Err(Refusal::NotReady("the engine is catching up".to_owned())),
            },
            Phase::Starting => Err(Refusal::NotReady("the engine is starting".to_owned())),
            Phase::Down(error) => Err(Refusal::NotReady(format!(
                "the engine is restarting after: {}",
                error.reason()
            ))),
            Phase::Stopped => Err(Refusal::NotReady("the cache is stopped".to_owned())),
        }
    }

    /// Until when a thread-kept answer may stand, the sooner of freshness lapsing and the next touch the sweep needs.
    pub fn answer_deadline(&self, config: &CacheConfig) -> Option<Instant> {
        self.readiness(config).ok()?;
        let confirmed = self.confirmed?.checked_add(config.max_lag)?;
        let heard = self.heard?.checked_add(config.max_lag)?;
        Some(
            confirmed
                .min(heard)
                .min(Instant::now().checked_add(LOCAL_TOUCH)?),
        )
    }

    /// Whether the running engine has heard the database yet.
    pub fn heard_once(&self) -> bool {
        self.heard.is_some()
    }

    /// The running engine.
    pub fn running(&self) -> Result<&Running, Refusal> {
        match &self.phase {
            Phase::Running(running) => Ok(running),
            _ => Err(Refusal::NotReady("the engine is not running".to_owned())),
        }
    }

    /// The catalog the running engine reads by.
    pub fn catalog(&self) -> Result<Arc<Catalog>, Refusal> {
        Ok(self.running()?.catalog.clone())
    }

    /// The reason `query` was refused, if it was within `ttl`.
    pub fn refused(&self, query: &MultiTableReadQuery, ttl: Duration) -> Option<Arc<str>> {
        match self.refused.get(query) {
            Some((reason, at)) if at.elapsed() < ttl => Some(reason.clone()),
            _ => None,
        }
    }

    /// The entry kept for `query`.
    pub fn entry_of(&self, query: &MultiTableReadQuery) -> Option<u64> {
        self.by_query.get(query).copied()
    }

    /// How many queries are kept, and what they weigh.
    pub fn held(&self) -> (usize, usize) {
        (self.entries.len(), self.weight())
    }

    /// What the entries and the Watches' views weigh together, as the memory limit counts them.
    fn weight(&self) -> usize {
        self.bytes.saturating_add(self.watched_bytes)
    }

    /// Records what the Watches' views weigh now.
    pub fn set_watched_bytes(&mut self, bytes: usize) {
        self.watched_bytes = bytes;
    }

    /// A new pending entry for `query`, and the subscriptions of entries evicted to stay within `max_entries`.
    pub fn add_entry(
        &mut self,
        query: MultiTableReadQuery,
        max_entries: usize,
        now: u64,
        ttl: Ttl,
        sql: Arc<str>,
        binds: Arc<[Bind]>,
    ) -> (u64, Vec<SubId>) {
        let mut evicted = Vec::new();
        if self.entries.len() >= max_entries.max(1) {
            let room = (max_entries / 100).max(1);
            evicted.extend(self.evict_oldest(room));
        }
        let id = self.next_id;
        self.next_id += 1;
        let metadata_bytes = entry_metadata_bytes(&query);
        self.bytes = self.bytes.saturating_add(metadata_bytes);
        self.by_query.insert(query.clone(), id);
        self.entries.insert(
            id,
            Entry {
                query,
                sql,
                binds,
                sub: None,
                fill: Fill::Pending(Instant::now()),
                parts: HashMap::new(),
                ordered: None,
                ordered_by: None,
                projected: Vec::new(),
                generation: 0,
                held_back: 0,
                usage: Arc::new(Usage::new(now, ttl)),
                watched: false,
                bytes: metadata_bytes,
            },
        );
        (id, evicted)
    }

    /// Drops the `count` entries read longest ago, keeping [`Ttl::Forever`] ones until last.
    fn evict_oldest(&mut self, count: usize) -> Vec<SubId> {
        let mut by_age: Vec<(bool, u64, u64)> = self
            .entries
            .iter()
            // A watched query stays while it has subscribers, whatever it weighs.
            .filter(|(_, entry)| !entry.watched)
            .map(|(id, entry)| {
                (
                    entry.usage.ttl.load(Ordering::Relaxed) == u64::MAX,
                    entry.usage.last_read.load(Ordering::Relaxed),
                    *id,
                )
            })
            .collect();
        let count = count.min(by_age.len());
        if count == 0 {
            return Vec::new();
        }
        by_age.select_nth_unstable(count - 1);
        by_age
            .into_iter()
            .take(count)
            .filter_map(|(_, _, id)| self.remove_entry(id))
            .collect()
    }

    /// Drops entry `id`; its subscription, if it has one, to unsubscribe.
    pub fn remove_entry(&mut self, id: u64) -> Option<SubId> {
        let entry = self.entries.remove(&id)?;
        self.bytes = self.bytes.saturating_sub(entry.bytes);
        if self.by_query.get(&entry.query) == Some(&id) {
            self.by_query.remove(&entry.query);
        }
        let sub = entry.sub?;
        self.by_sub.remove(&sub);
        Some(sub)
    }

    /// The held rows of each table of `select`'s `FROM`, shared rather than copied.
    pub fn tables_of(&self, entry: &Entry, select: &Select) -> crate::compose::Tables {
        select
            .nodes
            .iter()
            .map(|node| {
                entry
                    .parts
                    .get(&node.part)
                    .map(|rows| rows.values().cloned().collect())
                    .unwrap_or_default()
            })
            .collect()
    }

    /// Marks the entry of `query` watched, so it neither expires nor is evicted.
    pub fn watch(&mut self, query: &MultiTableReadQuery) {
        if let Some(entry) = self
            .by_query
            .get(query)
            .and_then(|id| self.entries.get_mut(id))
        {
            entry.watched = true;
        }
    }

    /// The last Watch of `query` ended, so its ttl counts from `now`.
    pub fn unwatch(&mut self, query: &MultiTableReadQuery, now: u64) {
        if let Some(entry) = self
            .by_query
            .get(query)
            .and_then(|id| self.entries.get_mut(id))
        {
            entry.watched = false;
            entry.usage.touch(now, Ttl::Immediate);
        }
    }

    /// Keeps `kept` and its ordering for entry `id` while its rows are still those of `generation` and the budget allows.
    pub fn keep_projection(
        &mut self,
        id: u64,
        generation: u64,
        ordered: Arc<[Joined]>,
        kept: Kept,
        config: &CacheConfig,
    ) {
        let old_ordered = self.entries.get(&id).map_or(0, Entry::ordered_bytes);
        let ordered_weight = crate::compose::ordered_bytes(&ordered)
            .saturating_add(super::parse::plan_bytes(&kept.plan));
        let bytes = kept.bytes().saturating_add(ordered_weight);
        if self
            .weight()
            .saturating_sub(old_ordered)
            .saturating_add(bytes)
            > config.max_bytes
        {
            return;
        }
        let Some(entry) = self.entries.get_mut(&id) else {
            return;
        };
        if entry.generation != generation
            || entry.projected.iter().any(|other| {
                other.version == kept.version
                    && other.projection == kept.projection
                    && other.plan == kept.plan
            })
        {
            return;
        }
        if entry
            .bytes
            .saturating_sub(old_ordered)
            .saturating_add(bytes)
            > config.max_entry_bytes
        {
            return;
        }
        entry.ordered = Some(ordered);
        entry.ordered_by = Some(kept.plan.clone());
        let stale: usize = entry
            .projected
            .iter()
            .filter(|other| other.version != kept.version)
            .map(Kept::bytes)
            .sum();
        entry
            .projected
            .retain(|other| other.version == kept.version);
        entry.projected.push(kept);
        entry.bytes = entry
            .bytes
            .saturating_sub(stale)
            .saturating_sub(old_ordered)
            .saturating_add(bytes);
        self.bytes = self
            .bytes
            .saturating_sub(stale)
            .saturating_sub(old_ordered)
            .saturating_add(bytes);
    }

    /// One tick of housekeeping: unread, stuck and expired entries dropped and old refusals forgotten.
    pub fn sweep(&mut self, now: u64, config: &CacheConfig) -> Vec<SubId> {
        let stuck = config.stuck_after;
        let gone: Vec<u64> = self
            .entries
            .iter()
            .filter(|(_, entry)| match &entry.fill {
                // Keep a live fill until it completes; drop one that has become stuck.
                Fill::Pending(since) | Fill::Settling(since, _) => since.elapsed() > stuck,
                Fill::Ready => {
                    !entry.watched
                        && now.saturating_sub(entry.usage.last_read.load(Ordering::Relaxed))
                            > entry.usage.ttl.load(Ordering::Relaxed)
                }
            })
            .map(|(id, _)| *id)
            .collect();
        self.refused
            .retain(|_, (_, at)| at.elapsed() < config.refusal_ttl);
        self.refused_bytes = self
            .refused
            .iter()
            .map(|(query, (reason, _))| super::parse::query_bytes(query) + reason.len())
            .sum();
        gone.into_iter()
            .filter_map(|id| self.remove_entry(id))
            .collect()
    }

    /// The statements of every query kept and not yet expired at `now`, to load again on the next engine.
    pub fn carry(&self, now: u64) -> Vec<Carried> {
        self.entries
            .values()
            .filter(|entry| match entry.ttl() {
                _ if entry.watched => true,
                Ttl::Immediate => false,
                Ttl::Forever => true,
                Ttl::After(ttl) => u128::from(entry.idle(now)) < ttl.as_millis(),
            })
            .map(|entry| Carried {
                sql: entry.sql.clone(),
                binds: entry.binds.clone(),
                usage: entry.usage.clone(),
                watched: entry.watched,
            })
            .collect()
    }

    /// A fresh engine is running, and everything kept for the one before is gone.
    pub fn started(&mut self, running: Running) {
        self.entries.clear();
        self.by_query.clear();
        self.by_sub.clear();
        self.bytes = 0;
        self.position = Position(0);
        self.heard = None;
        self.queued = Duration::ZERO;
        self.behind = None;
        self.samples.clear();
        self.confirmed = None;
        self.refused.clear();
        self.refused_bytes = 0;
        self.overweight.clear();
        self.phase = Phase::Running(running);
    }

    /// Records a WAL position sampled apart from the feed, which old transactions and position marks can never refresh.
    pub fn observe_source(&mut self, position: Position, sampled: Instant) {
        self.samples.push_back((position, sampled));
        self.confirm_samples();
        // At five samples a second this keeps over 25 seconds, and dropping an unconfirmed sample can only make a read wait.
        while self.samples.len() > 128 {
            self.samples.pop_front();
        }
    }

    /// Confirms the samples whose position the engine has applied.
    fn confirm_samples(&mut self) {
        while self
            .samples
            .front()
            .is_some_and(|(position, _)| *position <= self.position)
        {
            if let Some((_, at)) = self.samples.pop_front() {
                self.confirmed = Some(self.confirmed.map_or(at, |old| old.max(at)));
            }
        }
    }

    /// Takes in one engine event, returning the subscriptions it leaves without an entry.
    pub fn absorb(
        &mut self,
        event: Notice,
        config: &CacheConfig,
        counters: &Counters,
    ) -> Vec<SubId> {
        let mut orphans = Vec::new();
        match event {
            Notice::Registered {
                token,
                sub,
                updates,
                ..
            } => match self.entries.get_mut(&token) {
                Some(entry) => {
                    entry.sub = Some(sub);
                    self.by_sub.insert(sub, token);
                    orphans.extend(self.apply(&updates, config, counters));
                }
                None => orphans.push(sub),
            },
            Notice::Landed { updates } => orphans.extend(self.apply(&updates, config, counters)),
            Notice::Committed {
                updates,
                position,
                received,
                ..
            } => {
                orphans.extend(self.apply(&updates, config, counters));
                self.position = self.position.max(position);
                self.confirm_samples();
                self.heard = Some(Instant::now());
                self.queued = received.elapsed();
            }
            Notice::Hydrated(subs) => self.hydrated(&subs, config),
            Notice::Unsettled(subs) => {
                for sub in subs {
                    if let Some(entry) = self.entry_mut(sub)
                        && matches!(entry.fill, Fill::Ready)
                    {
                        entry.fill = Fill::Settling(Instant::now(), Some(Vec::new()));
                    }
                }
            }
            Notice::Refused { sub, reason } => {
                self.refuse(sub, reason.into(), config.max_entries, config.max_bytes / 8);
                orphans.push(sub);
            }
            Notice::Unplanned {
                token,
                reason,
                lasting,
            } => self.unplanned(token, reason, lasting, config),
            Notice::Capped { sub } => {
                self.refuse(
                    sub,
                    "the query matches more rows than the engine follows".into(),
                    config.max_entries,
                    config.max_bytes / 8,
                );
                orphans.push(sub);
            }
        }
        orphans.extend(self.keep_within(config, counters));
        orphans
    }

    /// Marks the entries of `subs` ready now that every row of theirs has arrived.
    fn hydrated(&mut self, subs: &[SubId], config: &CacheConfig) {
        for sub in subs {
            if let Some(&id) = self.by_sub.get(sub) {
                self.release(id, config);
                if let Some(entry) = self.entries.get_mut(&id) {
                    entry.fill = Fill::Ready;
                }
            }
        }
    }

    /// Ends the entry of a query whose join was not planned, remembering why when the refusal lasts.
    fn unplanned(&mut self, token: u64, reason: String, lasting: bool, config: &CacheConfig) {
        if lasting {
            let (capacity, budget) = (config.max_entries, config.max_bytes / 8);
            self.refuse_entry(token, reason.into(), capacity, budget);
        } else {
            self.remove_entry(token);
        }
    }

    fn entry_mut(&mut self, sub: SubId) -> Option<&mut Entry> {
        self.by_sub
            .get(&sub)
            .and_then(|id| self.entries.get_mut(id))
    }

    /// Holds the cache to its budgets, refusing an overweight query and evicting the least recently read, and returns the subscriptions to end.
    pub fn keep_within(&mut self, config: &CacheConfig, counters: &Counters) -> Vec<SubId> {
        let mut ended = Vec::new();
        let heavy: Vec<SubId> = std::mem::take(&mut self.overweight)
            .into_iter()
            .filter_map(|id| self.entries.get(&id))
            .filter(|entry| entry.bytes > config.max_entry_bytes)
            .filter_map(|entry| entry.sub)
            .collect();
        for sub in heavy {
            self.refuse(
                sub,
                format!(
                    "the query's rows weigh more than the {} bytes one query may hold",
                    config.max_entry_bytes
                )
                .into(),
                config.max_entries,
                config.max_bytes / 8,
            );
            ended.push(sub);
        }
        while self.weight() > config.max_bytes {
            let before = self.entries.len();
            let evicted = self.evict_oldest((self.entries.len() / 16).max(1));
            if self.entries.len() == before {
                break;
            }
            counters
                .evicted
                .fetch_add(u64::try_from(evicted.len()).unwrap_or(0), Ordering::Relaxed);
            ended.extend(evicted);
        }
        ended
    }

    /// Remembers that `sub`'s query is refused and empties its entry, so waiting readers see the reason.
    fn refuse(&mut self, sub: SubId, reason: Arc<str>, capacity: usize, byte_budget: usize) {
        if let Some(id) = self.by_sub.get(&sub).copied() {
            self.refuse_entry(id, reason, capacity, byte_budget);
        }
    }

    /// Remembers that entry `id`'s query is refused and empties the entry, so readers waiting on it see the reason.
    fn refuse_entry(&mut self, id: u64, reason: Arc<str>, capacity: usize, byte_budget: usize) {
        let Some(query) = self.entries.get(&id).map(|entry| entry.query.clone()) else {
            return;
        };
        self.remove_entry(id);
        let bytes = super::parse::query_bytes(&query).saturating_add(reason.len());
        let budget = byte_budget.min(8 << 20);
        if bytes > budget {
            return;
        }
        while self.refused.len() >= capacity.max(1)
            || self.refused_bytes.saturating_add(bytes) > budget
        {
            let gone: Vec<_> = self
                .refused
                .keys()
                .take((capacity / 8).max(1))
                .cloned()
                .collect();
            if gone.is_empty() {
                break;
            }
            for query in gone {
                if let Some((reason, _)) = self.refused.remove(&query) {
                    self.refused_bytes = self
                        .refused_bytes
                        .saturating_sub(super::parse::query_bytes(&query) + reason.len());
                }
            }
        }
        if let Some((old, _)) = self.refused.remove(&query) {
            self.refused_bytes = self
                .refused_bytes
                .saturating_sub(super::parse::query_bytes(&query) + old.len());
        }
        self.refused_bytes = self.refused_bytes.saturating_add(bytes);
        self.refused.insert(query, (reason, Instant::now()));
    }

    /// Applies the engine's row changes to their entries, noting those left over `max_entry_bytes`.
    fn apply(
        &mut self,
        updates: &[Delta],
        config: &CacheConfig,
        counters: &Counters,
    ) -> Vec<SubId> {
        let mut ended = Vec::new();
        for delta in updates {
            let added = added(&delta.op);
            for target in delta.targets() {
                let Some(id) = self.by_sub.get(&target.sub).copied() else {
                    continue;
                };
                let Some(entry) = self.entries.get_mut(&id) else {
                    continue;
                };
                if let Fill::Settling(_, Some(staged)) = &mut entry.fill {
                    let (DataFrameOperation::Add(_, row) | DataFrameOperation::Delete(_, row)) =
                        &delta.op;
                    let bytes = row_bytes(row);
                    staged.push((target.part, delta.op.clone()));
                    entry.held_back = entry.held_back.saturating_add(bytes);
                    entry.bytes = entry.bytes.saturating_add(bytes);
                    self.bytes = self.bytes.saturating_add(bytes);
                    // Many changes of one row weigh as one once applied, so an entry over its budget applies them before it is refused.
                    if staged.len() > config.max_rows_per_query
                        || entry.bytes > config.max_entry_bytes
                    {
                        self.release(id, config);
                    }
                    continue;
                }
                self.change(id, target.part, &delta.op, added.as_ref(), config);
            }
            ended.extend(self.keep_within(config, counters));
        }
        ended
    }

    /// Applies the changes a settling entry held back, in order; its reads then wait for it to settle.
    fn release(&mut self, id: u64, config: &CacheConfig) {
        let Some(entry) = self.entries.get_mut(&id) else {
            return;
        };
        let Fill::Settling(_, staged) = &mut entry.fill else {
            return;
        };
        let staged = staged.take().unwrap_or_default();
        let held_back = std::mem::take(&mut entry.held_back);
        entry.bytes = entry.bytes.saturating_sub(held_back);
        self.bytes = self.bytes.saturating_sub(held_back);
        for (part, op) in staged {
            self.change(id, part, &op, added(&op).as_ref(), config);
        }
    }

    /// Applies one change to one part of an entry, keeping the byte counts.
    fn change(
        &mut self,
        id: u64,
        part: QueryPart,
        op: &DataFrameOperation,
        added: Option<&(Arc<DataFrameRow>, usize)>,
        config: &CacheConfig,
    ) {
        let Some(entry) = self.entries.get_mut(&id) else {
            return;
        };
        let before = entry.bytes;
        let replaced = match (op, added) {
            (DataFrameOperation::Add(key, _), Some((row, bytes))) => {
                entry.bytes = entry.bytes.saturating_add(*bytes);
                entry
                    .parts
                    .entry(part)
                    .or_default()
                    .insert(key.clone(), row.clone())
            }
            (DataFrameOperation::Delete(key, _), _) => {
                entry.parts.get_mut(&part).and_then(|rows| rows.remove(key))
            }
            (DataFrameOperation::Add(..), None) => return,
        };
        if let Some(old) = replaced {
            entry.bytes = entry.bytes.saturating_sub(row_bytes(&old));
        }
        let projected: usize = entry
            .projected
            .iter()
            .map(Kept::bytes)
            .sum::<usize>()
            .saturating_add(entry.ordered_bytes());
        entry.bytes = entry.bytes.saturating_sub(projected);
        entry.ordered = None;
        entry.ordered_by = None;
        entry.projected.clear();
        entry.generation += 1;
        if entry.bytes > config.max_entry_bytes {
            self.overweight.push(id);
        }
        self.bytes = self
            .bytes
            .saturating_sub(before)
            .saturating_add(entry.bytes);
    }
}

/// The row an `Add` brings, shared by every entry it reaches, and what it weighs.
fn added(op: &DataFrameOperation) -> Option<(Arc<DataFrameRow>, usize)> {
    match op {
        DataFrameOperation::Add(_, row) => Some((Arc::new(row.clone()), row_bytes(row))),
        DataFrameOperation::Delete(..) => None,
    }
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod tests;
