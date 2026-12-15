//! The pure state machine that owns the engine, bringing each read up to the engine's position before it lands; the idea is in docs/design.md under One position.

use std::collections::{HashMap, VecDeque};
use std::fmt;

use crate::ivm::{
    Delta, Engine, Fetch, FetchId, complete_image, evaluate, order_rows,
};
use crate::model::frame::SharedRow;
use crate::model::{
    DataFrameKey, DataFrameRow, IdMap, Position, Snapshot, SubId, TableName, WriteQuery,
};

/// What one step produced: changes to deliver, and reads for the driver to run and report back.
#[derive(Debug, Default)]
pub struct Step {
    pub updates: Vec<Delta>,
    pub selects: Vec<Fetch>,
}

/// A read the driver is running: its request, the floor it was issued under, and whether it is parked.
struct InFlight {
    fetch: Fetch,
    floor: Position,
    parked: bool,
}

/// One delivered write, kept while a read may still be positioned below it.
struct Delivered {
    at: Position,
    write: WriteQuery,
}

/// Counters of the runtime's own work: reads issued, landed and retried, and rows dropped, refreshed and completed while bringing reads up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub reads_issued: u64,
    pub reads_landed: u64,
    pub reads_retried: u64,
    pub reads_refused: u64,
    pub rows_dropped: u64,
    pub rows_refreshed: u64,
    pub rows_completed: u64,
    pub rows_added: u64,
    pub writes_buffered: u64,
}

impl fmt::Display for SyncStats {
    /// Multi-line, dot-aligned rendering of every counter.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "reads issued / landed ...... {} / {}",
            self.reads_issued, self.reads_landed
        )?;
        writeln!(f, "reads retried .............. {}", self.reads_retried)?;
        writeln!(f, "reads refused .............. {}", self.reads_refused)?;
        writeln!(
            f,
            "rows dropped / refreshed ... {} / {}",
            self.rows_dropped, self.rows_refreshed
        )?;
        writeln!(f, "rows completed ............. {}", self.rows_completed)?;
        writeln!(f, "rows added late ............ {}", self.rows_added)?;
        write!(f, "writes buffered ............ {}", self.writes_buffered)
    }
}

/// The single owner of an engine, with the reads in flight and the writes delivered above the floor.
pub struct Runtime<E: Engine> {
    engine: E,
    in_flight: IdMap<FetchId, InFlight>,
    /// The rows of landed reads, kept until [`Runtime::take_landed`] so they are freed off the engine's thread.
    landed: Vec<Vec<(DataFrameKey, DataFrameRow)>>,
    recent: VecDeque<Delivered>,
    position: Position,
    floor: Position,
    stats: SyncStats,
}

impl<E: Engine> Runtime<E> {
    /// A runtime owning `engine`, at location zero.
    pub fn new(engine: E) -> Self {
        Runtime {
            engine,
            in_flight: IdMap::default(),
            landed: Vec::new(),
            recent: VecDeque::new(),
            position: Position(0),
            floor: Position(0),
            stats: SyncStats::default(),
        }
    }

    /// The engine, for inspection.
    pub fn engine(&self) -> &E {
        &self.engine
    }

    /// The engine, for direct maintenance calls followed by [`Runtime::pump`].
    #[cfg(feature = "internals")]
    pub fn engine_mut(&mut self) -> &mut E {
        &mut self.engine
    }

    /// The runtime's counters.
    #[cfg(feature = "internals")]
    pub fn stats(&self) -> &SyncStats {
        &self.stats
    }

    /// Where the engine is: the last write routed or progress mark seen.
    pub fn position(&self) -> Position {
        self.position
    }

    /// The lowest position a read issued from now on can be at, as the driver last said.
    #[cfg(feature = "internals")]
    pub fn floor(&self) -> Position {
        self.floor
    }

    /// How many delivered writes are kept for bringing reads up.
    #[cfg(feature = "internals")]
    pub fn buffered(&self) -> usize {
        self.recent.len()
    }

    /// How many reads are out (parked ones included).
    #[cfg(feature = "internals")]
    pub fn outstanding(&self) -> usize {
        self.in_flight.len()
    }

    /// Registers a subscription: its id, what of its snapshot the engine had at hand, and the reads the rest needs.
    pub fn register(&mut self, query: E::Query) -> (SubId, Step) {
        let (sub, updates) = self.engine.subscribe(query);
        let mut step = Step {
            updates,
            selects: Vec::new(),
        };
        self.collect(&mut step);
        (sub, step)
    }

    /// Remove a subscription; its reads still out land as no-ops.
    pub fn unregister(&mut self, sub: SubId) {
        self.engine.unsubscribe(sub);
    }

    /// Routes one write committed at `at` and keeps it for reads positioned below; `at` never goes backwards.
    pub fn write(&mut self, write: &WriteQuery, at: Position) -> Step {
        debug_assert!(at >= self.position, "the stream delivers in commit order");
        self.position = self.position.max(at);
        self.stats.writes_buffered += 1;
        self.recent.push_back(Delivered {
            at,
            write: write.clone(),
        });
        let mut step = Step {
            updates: self.engine.route(write),
            selects: Vec::new(),
        };
        self.collect(&mut step);
        self.wake(&mut step);
        self.trim();
        step
    }

    /// The feed has delivered everything up to `lsn` without a write to say so.
    pub fn progress(&mut self, lsn: Position) -> Step {
        self.position = self.position.max(lsn);
        let mut step = Step::default();
        self.wake(&mut step);
        step
    }

    /// No read issued from now on is positioned below `floor`, which never moves backwards.
    pub fn set_floor(&mut self, floor: Position) {
        if floor > self.floor {
            self.floor = floor;
            self.trim();
        }
    }

    /// Brings read `id` up to the engine and lands it, ignoring an id the runtime is not waiting for.
    pub fn fetched(&mut self, id: FetchId, snapshot: Snapshot) -> Step {
        let mut step = Step::default();
        let Some(flight) = self.in_flight.remove(&id) else {
            return step;
        };
        debug_assert!(
            snapshot.at <= self.position,
            "a read is never positioned ahead of the engine ({} > {})",
            snapshot.at,
            self.position
        );
        let (rows, worst_read) = self.bring_up(&flight.fetch, snapshot.rows, snapshot.at);
        self.stats.reads_landed += 1;
        step.updates = self.engine.land(&flight.fetch, &rows, worst_read.as_ref());
        self.landed.push(rows);
        self.collect(&mut step);
        self.trim();
        step
    }

    /// The subscriptions one of whose pages stopped reaching past its rejected rows since the last call.
    pub fn take_capped(&mut self) -> Vec<SubId> {
        self.engine.take_capped()
    }

    /// [`Engine::take_dead`]: the rows dropped since the last call.
    pub fn take_dead(&mut self) -> Vec<SharedRow> {
        self.engine.take_dead()
    }

    /// The rows of reads landed since the last call, to be freed elsewhere.
    pub fn take_landed(&mut self) -> Vec<Vec<(DataFrameKey, DataFrameRow)>> {
        std::mem::take(&mut self.landed)
    }

    /// The subscriptions whose hydration may complete when read `id` lands.
    pub fn waiting_on(&self, id: FetchId) -> Vec<SubId> {
        self.in_flight
            .get(&id)
            .map(|flight| self.engine.waiting_on(&flight.fetch))
            .unwrap_or_default()
    }

    /// Forgets read `id`, which will never succeed, and unsubscribes everything waiting on it, named so each owner can be told.
    pub fn refused(&mut self, id: FetchId) -> Vec<SubId> {
        let Some(flight) = self.in_flight.remove(&id) else {
            return Vec::new();
        };
        self.stats.reads_refused += 1;
        let gone = self.engine.refuse(&flight.fetch);
        self.trim();
        gone
    }

    /// Parks read `id`, which could not run, to hand it out again when the stream next moves.
    pub fn failed(&mut self, id: FetchId) -> Step {
        if let Some(flight) = self.in_flight.get_mut(&id) {
            flight.parked = true;
        }
        Step::default()
    }

    /// Picks up reads the engine asked for outside a runtime call.
    #[cfg(feature = "internals")]
    pub fn pump(&mut self) -> Step {
        let mut step = Step::default();
        self.collect(&mut step);
        step
    }

    /// Takes the engine's new reads into flight under the current floor and hands them to the driver.
    fn collect(&mut self, step: &mut Step) {
        for fetch in self.engine.requests() {
            self.stats.reads_issued += 1;
            self.in_flight.insert(
                fetch.id,
                InFlight {
                    fetch: fetch.clone(),
                    floor: self.floor,
                    parked: false,
                },
            );
            step.selects.push(fetch);
        }
    }

    /// Hand every parked read out again, under the current floor.
    fn wake(&mut self, step: &mut Step) {
        for flight in self.in_flight.values_mut() {
            if flight.parked {
                flight.parked = false;
                flight.floor = self.floor;
                self.stats.reads_retried += 1;
                self.stats.reads_issued += 1;
                step.selects.push(flight.fetch.clone());
            }
        }
    }

    /// Applies every write delivered past a read's snapshot to its rows, leaving to a refill any row a full window cannot place honestly.
    fn bring_up(
        &mut self,
        fetch: &Fetch,
        rows: Vec<(DataFrameKey, DataFrameRow)>,
        at: Position,
    ) -> (Vec<(DataFrameKey, DataFrameRow)>, Option<DataFrameRow>) {
        let table: &TableName = &fetch.query.table;
        let query = &fetch.query;
        let worst_read = (query.limit != u32::MAX && rows.len() >= query.limit as usize)
            .then(|| {
                rows.iter()
                    .map(|(_, row)| row.clone())
                    .max_by(|a, b| order_rows(&query.order_by, a, b))
            })
            .flatten();
        let mut index: HashMap<DataFrameKey, usize> = rows
            .iter()
            .enumerate()
            .map(|(position, (key, _))| (key.clone(), position))
            .collect();
        let mut rows: Vec<Option<(DataFrameKey, DataFrameRow)>> =
            rows.into_iter().map(Some).collect();
        let beyond = |image: &DataFrameRow| {
            worst_read.as_ref().is_some_and(|worst| {
                order_rows(&query.order_by, image, worst) == std::cmp::Ordering::Greater
            })
        };
        for delivered in &self.recent {
            if delivered.at <= at || delivered.write.table() != table {
                continue;
            }
            let key = delivered.write.pkey_value();
            let position = index.get(key).copied();
            let Some(image) = delivered.write.new_row_image() else {
                if let Some(position) = position {
                    if rows[position].take().is_some() {
                        self.stats.rows_dropped += 1;
                    }
                    index.remove(key);
                }
                continue;
            };
            let completed = if image.data.is_partial() {
                let before = position.and_then(|position| rows[position].as_ref());
                complete_image(Some(image), before.map(|(_, row)| row))
            } else {
                None
            };
            if completed.is_some() {
                self.stats.rows_completed += 1;
            }
            let image = completed.as_ref().unwrap_or(image);
            let admitted = evaluate(&query.filter, &image.data, &mut 0) && !beyond(image);
            match position {
                Some(position) if admitted => {
                    if let Some((_, row)) = rows[position].as_mut() {
                        *row = image.clone();
                        self.stats.rows_refreshed += 1;
                    }
                }
                Some(position) => {
                    if rows[position].take().is_some() {
                        self.stats.rows_dropped += 1;
                    }
                    index.remove(key);
                }
                None if admitted => {
                    index.insert(key.clone(), rows.len());
                    rows.push(Some((key.clone(), image.clone())));
                    self.stats.rows_added += 1;
                }
                None => {}
            }
        }
        (rows.into_iter().flatten().collect(), worst_read)
    }

    /// Forgets delivered writes no read can still be positioned below.
    fn trim(&mut self) {
        let keep_above = self
            .in_flight
            .values()
            .map(|flight| flight.floor)
            .fold(self.floor, Position::min);
        while self
            .recent
            .front()
            .is_some_and(|delivered| delivered.at <= keep_above)
        {
            self.recent.pop_front();
        }
    }
}
