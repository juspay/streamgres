//! Postgres's estimates remembered per statement and join column, asked once at a time and dropped when a table's size moves; see docs/design.md under Sizing a join.

use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::estimate::ColumnStats;

/// How long an answer is kept.
pub const TTL: Duration = Duration::from_secs(86_400);

/// How many answers are kept at most.
pub const CAPACITY: usize = 300_000;

/// How often the tables' sizes are read to find those whose statistics moved.
pub const SIZES_EVERY: Duration = Duration::from_secs(300);

/// The tables' sizes as [`EstimateCache::sizes`] takes them: name, `reltuples` and `relpages`.
pub const SIZES_SQL: &str = "SELECT c.relname, c.reltuples::text, c.relpages::text \
     FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
     WHERE n.nspname = ANY (current_schemas(false)) AND c.relkind IN ('r', 'p')";

/// One answer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Answer {
    /// The rows an `EXPLAIN` put its statement at.
    Rows(f64),
    /// A join column's statistics, `None` while its table was never analyzed.
    Stats(Option<ColumnStats>),
}

/// What is asked, an `EXPLAIN` or a column's statistics, as a 64-bit hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EstimateKey(u64);

impl EstimateKey {
    /// The `EXPLAIN` `sql`.
    pub fn statement(sql: &str) -> EstimateKey {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (0u8, sql).hash(&mut hasher);
        EstimateKey(hasher.finish())
    }

    /// The statistics of `table`.`column`.
    pub fn column(table: &str, column: &str) -> EstimateKey {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        (1u8, table, column).hash(&mut hasher);
        EstimateKey(hasher.finish())
    }
}

/// What those waiting on an asker see: nothing yet, then its answer or why there is none.
type Shared = Option<Result<Answer, String>>;

/// A key's state: answered at some second, or being asked by batch `id`.
enum Slot {
    Known {
        answer: Answer,
        at: u32,
    },
    Asked {
        id: u64,
        answer: watch::Receiver<Shared>,
    },
}

/// What [`EstimateCache::lookup`] found for a key.
pub enum Lookup {
    /// Its answer.
    Known(Answer),
    /// Another batch is asking it: its answer, when there is one.
    Wait(watch::Receiver<Shared>),
    /// No one has the key, so the caller asks and hands the answer to [`EstimateCache::answer`].
    Ask(Asking),
}

/// A key the holder asks for everyone; dropped unanswered, those waiting ask again.
pub struct Asking {
    table: u32,
    key: EstimateKey,
    id: u64,
    answer: watch::Sender<Shared>,
}

/// The answers by table, and their order of arrival.
#[derive(Default)]
struct State {
    names: HashMap<String, u32>,
    tables: Vec<HashMap<EstimateKey, Slot>>,
    order: VecDeque<(u32, EstimateKey, u32)>,
    known: usize,
    sizes: HashMap<String, (String, String)>,
    next: u64,
}

impl State {
    /// The index of `table`, new the first time.
    fn table(&mut self, table: &str) -> u32 {
        if let Some(&index) = self.names.get(table) {
            return index;
        }
        let index = self.tables.len() as u32;
        self.names.insert(table.to_owned(), index);
        self.tables.push(HashMap::new());
        index
    }

    /// Drops every answer about `table`, letting asks under way finish without being kept.
    fn forget(&mut self, table: &str) {
        if let Some(&index) = self.names.get(table) {
            let slots = std::mem::take(&mut self.tables[index as usize]);
            self.known -= slots
                .values()
                .filter(|slot| matches!(slot, Slot::Known { .. }))
                .count();
        }
    }
}

/// Postgres's estimates by statement and column.
pub struct EstimateCache {
    state: Mutex<State>,
    ttl: Duration,
    capacity: usize,
    born: Instant,
    sized: Mutex<Option<Instant>>,
    sizes_every: Duration,
}

impl EstimateCache {
    /// Answers kept for `ttl`, at most `capacity` of them; a zero ttl keeps none but still shares asks.
    pub fn new(ttl: Duration, capacity: usize) -> Self {
        EstimateCache {
            state: Mutex::new(State::default()),
            ttl,
            capacity: capacity.max(1),
            born: Instant::now(),
            sized: Mutex::new(None),
            sizes_every: SIZES_EVERY,
        }
    }

    /// Reads the tables' sizes every `every` instead of [`SIZES_EVERY`], zero meaning before every estimate.
    #[cfg(feature = "internals")]
    pub fn with_sizes_every(mut self, every: Duration) -> Self {
        self.sizes_every = every;
        self
    }

    /// The cache the storage keeps: [`TTL`] and [`CAPACITY`].
    pub fn standard() -> Self {
        EstimateCache::new(TTL, CAPACITY)
    }

    /// For each wanted `(table, key)`: its answer, the ask to wait on, or the ask the caller makes.
    pub fn lookup(&self, wanted: &[(&str, EstimateKey)]) -> Vec<Lookup> {
        let now = self.now();
        let ttl = self.ttl_secs();
        let mut state = self.lock();
        let found = wanted
            .iter()
            .map(|&(table, key)| {
                let table = state.table(table);
                let slots = &state.tables[table as usize];
                match slots.get(&key) {
                    Some(Slot::Known { answer, at }) if now.saturating_sub(*at) < ttl => {
                        return Lookup::Known(*answer);
                    }
                    Some(Slot::Asked { answer, .. }) if answer.has_changed().is_ok() => {
                        return Lookup::Wait(answer.clone());
                    }
                    _ => {}
                }
                let (sender, receiver) = watch::channel(None);
                let id = state.next;
                state.next += 1;
                let old = state.tables[table as usize].insert(
                    key,
                    Slot::Asked {
                        id,
                        answer: receiver,
                    },
                );
                if matches!(old, Some(Slot::Known { .. })) {
                    state.known -= 1;
                }
                Lookup::Ask(Asking {
                    table,
                    key,
                    id,
                    answer: sender,
                })
            })
            .collect();
        drop(state);
        found
    }

    /// Hands `asking`'s result to those waiting, keeping it when it is an answer and the table was not forgotten meanwhile.
    pub fn answer(&self, asking: Asking, result: Result<Answer, String>) {
        let now = self.now();
        let mut state = self.lock();
        asking.answer.send_replace(Some(result.clone()));
        let table = asking.table as usize;
        let ours = matches!(
            state.tables[table].get(&asking.key),
            Some(Slot::Asked { id, .. }) if *id == asking.id
        );
        if !ours {
            return;
        }
        match result {
            Ok(answer) if !self.ttl.is_zero() => {
                state.tables[table].insert(asking.key, Slot::Known { answer, at: now });
                state.known += 1;
                state.order.push_back((asking.table, asking.key, now));
                self.trim(&mut state, now);
            }
            _ => {
                state.tables[table].remove(&asking.key);
            }
        }
    }

    /// Whether the tables' sizes are due a read, true for exactly one caller, who reads [`SIZES_SQL`] and hands back the rows.
    pub fn sizes_due(&self) -> bool {
        let mut sized = self
            .sized
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match *sized {
            Some(at) if at.elapsed() < self.sizes_every => false,
            _ => {
                *sized = Some(Instant::now());
                true
            }
        }
    }

    /// Forgets every table whose size moved since the last read, or that is gone.
    pub fn sizes(&self, sizes: impl IntoIterator<Item = (String, String, String)>) {
        let mut state = self.lock();
        let now: HashMap<String, (String, String)> = sizes
            .into_iter()
            .map(|(name, tuples, pages)| (name, (tuples, pages)))
            .collect();
        let before = std::mem::take(&mut state.sizes);
        let mut moved: Vec<&String> = before
            .iter()
            .filter(|(name, size)| now.get(*name) != Some(size))
            .map(|(name, _)| name)
            .collect();
        if !before.is_empty() {
            moved.extend(now.keys().filter(|name| !before.contains_key(*name)));
        }
        for name in moved {
            state.forget(name);
        }
        state.sizes = now;
    }

    /// Forget every answer: the tables may have changed shape.
    #[cfg(feature = "internals")]
    pub fn clear(&self) {
        let mut state = self.lock();
        for slots in &mut state.tables {
            slots.clear();
        }
        state.order.clear();
        state.known = 0;
    }

    /// How many answers are kept.
    #[cfg(feature = "internals")]
    pub fn len(&self) -> usize {
        self.lock().known
    }

    /// Whether no answer is kept.
    #[cfg(feature = "internals")]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Drops expired answers, then the oldest past `capacity`, rebuilding the order when stale entries outnumber answers.
    fn trim(&self, state: &mut State, now: u32) {
        let ttl = self.ttl_secs();
        while let Some(&(table, key, at)) = state.order.front() {
            let expired = now.saturating_sub(at) >= ttl;
            if !expired && state.known <= self.capacity {
                break;
            }
            state.order.pop_front();
            let slots = &mut state.tables[table as usize];
            if matches!(slots.get(&key), Some(Slot::Known { at: kept, .. }) if *kept == at) {
                slots.remove(&key);
                state.known -= 1;
            }
        }
        if state.order.len() > 2 * state.known + 1024 {
            let State { order, tables, .. } = state;
            order.retain(|(table, key, at)| {
                matches!(tables[*table as usize].get(key), Some(Slot::Known { at: kept, .. }) if kept == at)
            });
        }
    }

    /// Seconds since the cache began.
    fn now(&self) -> u32 {
        u32::try_from(self.born.elapsed().as_secs()).unwrap_or(u32::MAX)
    }

    /// The TTL in whole seconds, at least one (zero keeps nothing anyway).
    fn ttl_secs(&self) -> u32 {
        u32::try_from(self.ttl.as_secs()).unwrap_or(u32::MAX).max(1)
    }

    /// The state, read through a poisoned lock.
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
#[path = "estimate_cache_tests.rs"]
mod tests;
