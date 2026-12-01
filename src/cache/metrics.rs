//! What a cache has done and what it holds, for the application's own
//! metrics: counters since the cache started, and gauges read now.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

const SHARDS: usize = 16;
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! { static SHARD: usize = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS; }
#[repr(align(128))]
struct Cell(AtomicU64);
/// Per-cache counters spread updates across cache lines. The thread-local
/// index is only a placement hint; no measurements are process-global.
pub(super) struct Counter([Cell; SHARDS]);
impl Default for Counter {
    fn default() -> Self {
        Self(std::array::from_fn(|_| Cell(AtomicU64::new(0))))
    }
}
impl Counter {
    pub fn fetch_add(&self, value: u64, order: Ordering) {
        SHARD.with(|slot| {
            self.0[*slot].0.fetch_add(value, order);
        });
    }
    pub fn load(&self, order: Ordering) -> u64 {
        self.0
            .iter()
            .map(|cell| cell.0.load(order))
            .fold(0, u64::saturating_add)
    }
}

/// The counters, bumped where the things they count happen.
#[derive(Default)]
pub(super) struct Counters {
    pub answered: Counter,
    pub filled: Counter,
    pub unsupported: Counter,
    pub not_ready: Counter,
    pub fallbacks: Counter,
    pub fallback_errors: Counter,
    pub evicted: Counter,
    pub restarts: Counter,
}

impl Counters {
    pub fn bump(counter: &Counter) {
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// Streamgres's health in one call ([`super::Streamgres::status`]): counters since it started, and its state now.
///
/// ```no_run
/// # fn report(sg: &streamgres::Streamgres) {
/// let status = sg.status();
/// if !status.running || status.lag.is_some_and(|lag| lag.as_secs() > 2) {
///     eprintln!("reads are going to Postgres: {status:?}");
/// }
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Status {
    /// Whether an engine is up.
    pub running: bool,
    /// The running engine's replication slot.
    pub slot: Option<String>,
    /// How stale an answer from memory may be; `None` while no engine is up or it has not heard the database.
    pub lag: Option<Duration>,
    /// Queries kept in memory now.
    pub queries: usize,
    /// What their rows weigh, as the memory limit counts them.
    pub memory_bytes: usize,
    /// Reads answered from memory.
    pub memory_hits: u64,
    /// Reads Postgres answered because memory could not.
    pub fallbacks: u64,
    /// Reads that failed: the fallback was busy, timed out or failed.
    pub fallback_errors: u64,
    /// Reads of statements Streamgres cannot answer, which are errors.
    pub unsupported: u64,
    /// Queries dropped to stay within the memory limit.
    pub evicted: u64,
    /// Engines started after the first.
    pub restarts: u64,
}

impl Status {
    pub(super) fn of(
        counters: &Counters,
        running: bool,
        slot: Option<String>,
        held: (usize, usize),
        lag: Option<Duration>,
    ) -> Self {
        let read = |counter: &Counter| counter.load(Ordering::Relaxed);
        Status {
            running,
            slot,
            lag,
            queries: held.0,
            memory_bytes: held.1,
            memory_hits: read(&counters.answered),
            fallbacks: read(&counters.fallbacks),
            fallback_errors: read(&counters.fallback_errors),
            unsupported: read(&counters.unsupported),
            evicted: read(&counters.evicted),
            restarts: read(&counters.restarts),
        }
    }
}
