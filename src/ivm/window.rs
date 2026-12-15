//! Keeps a finite `LIMIT` as a doubled buffer with a frontier that anchors both admission and refills; the rules, pages under a gate included, are in docs/design.md under Windows.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use super::{FetchKind, SingleTableIVM, SingleTableUpdate};
use crate::model::{
    ComparisonOperator, Condition, DataFrameKey, DataFrameOperation, DataFrameRow, Order, OrderBy,
    SingleTableReadQuery, SubId, TableName, Value, Where,
};

/// The fewest rows a page under a gate reads at first, ten times its limit when that is more.
pub const PAGE_FIRST_BATCH: u32 = 100;

/// How many rounds a short page reaches further before it is capped.
pub const PAGE_ROUNDS: u32 = 10;

/// How a page under a gate is read, whole or in batches from the frontier, and its first batch's size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageSpec {
    pub whole: bool,
    pub first_batch: u32,
}

impl PageSpec {
    /// The spec for a page of `limit` rows, its first batch ten times the limit and at least [`PAGE_FIRST_BATCH`].
    pub fn new(whole: bool, limit: u32) -> Self {
        PageSpec {
            whole,
            first_batch: limit.saturating_mul(10).max(PAGE_FIRST_BATCH),
        }
    }
}

/// A page's next round: a read from the frontier, rows promoted from memory, the cap, or nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Round {
    Read(u32),
    Promoted(usize),
    Capped,
    Nothing,
}

/// The rows a page holds by the gate's verdict, and its rounds, for audits and descriptions.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg(feature = "internals")]
pub(super) struct PageState {
    pub whole: bool,
    pub candidates: HashSet<DataFrameKey>,
    pub admitted: HashSet<DataFrameKey>,
    pub rejected: HashSet<DataFrameKey>,
    pub rounds: u32,
    pub batch: usize,
    pub capped: bool,
}

/// A page's state: how it is read, its next batch, its rounds and cap, and its rows as candidates, admitted or rejected.
struct Page {
    whole: bool,
    batch: usize,
    row_limit: usize,
    rounds: u32,
    capped: bool,
    candidates: HashSet<DataFrameKey>,
    admitted: HashSet<DataFrameKey>,
    rejected: HashSet<DataFrameKey>,
}

/// A held row's order value, shared between the sorted entries and the index by key.
type OrderValue = Rc<[Value]>;

/// How few rows a landing may bring to be inserted one by one rather than sorted and merged.
const MERGE_FROM: usize = 32;

/// One subscription's ordered held rows and their frontier, the prefix last shown, and for a page its state.
pub(super) struct Window {
    order: Vec<OrderBy>,
    user_limit: usize,
    entries: Vec<(OrderValue, DataFrameKey)>,
    held: HashMap<DataFrameKey, OrderValue>,
    frontier: Option<Vec<Value>>,
    inclusive: bool,
    shown: Vec<DataFrameKey>,
    stalled: bool,
    unique: bool,
    page: Option<Page>,
    version: u64,
}

impl Window {
    /// An empty window for `query`, or `None` without a finite positive limit.
    pub(super) fn for_query(query: &SingleTableReadQuery) -> Option<Self> {
        if !windowed(query) {
            return None;
        }
        Some(Window {
            order: query.order_by.clone(),
            user_limit: query.limit as usize,
            entries: Vec::new(),
            held: HashMap::new(),
            frontier: None,
            inclusive: false,
            shown: Vec::new(),
            stalled: false,
            unique: false,
            page: None,
            version: 0,
        })
    }

    /// How many times what the window holds or admits has changed, so the layer above skips an unchanged window.
    pub(super) fn version(&self) -> u64 {
        self.version
    }

    /// Note a change to the held rows or the page's verdicts.
    fn touched(&mut self) {
        self.version = self.version.wrapping_add(1);
    }

    /// Learns from the first key whether the order ends in the row key, so no row can tie the frontier.
    fn learn(&mut self, key: &DataFrameKey) {
        if self.entries.is_empty() {
            self.unique = key
                .pkey_value
                .keys()
                .all(|column| self.order.iter().any(|clause| clause.column == *column));
        }
    }

    /// An empty page window for `query`, read as `spec` says, batches capped at `row_limit`.
    pub(super) fn for_page(
        query: &SingleTableReadQuery,
        spec: PageSpec,
        row_limit: usize,
    ) -> Option<Self> {
        let mut window = Self::for_query(query)?;
        window.page = Some(Page {
            whole: spec.whole,
            batch: (spec.first_batch as usize).clamp(1, row_limit.max(1)),
            row_limit: row_limit.max(1),
            rounds: 0,
            capped: false,
            candidates: HashSet::new(),
            admitted: HashSet::new(),
            rejected: HashSet::new(),
        });
        Some(window)
    }

    /// The page spec this window was built with, which a rebuild carries over.
    fn page_spec(&self) -> Option<(PageSpec, usize)> {
        self.page.as_ref().map(|page| {
            (
                PageSpec {
                    whole: page.whole,
                    first_batch: page.batch as u32,
                },
                page.row_limit,
            )
        })
    }

    /// Whether the window is a page under a gate.
    pub(super) fn is_page(&self) -> bool {
        self.page.is_some()
    }

    /// Whether the window is a page read whole.
    pub(super) fn is_whole(&self) -> bool {
        self.page.as_ref().is_some_and(|page| page.whole)
    }

    /// The limit of the first read: a page's first batch, the row limit for a page read whole, else twice the limit.
    pub(super) fn read_limit(&self) -> u32 {
        match &self.page {
            Some(page) if page.whole => page.row_limit as u32,
            Some(page) => page.batch as u32,
            None => (self.user_limit as u32).saturating_mul(2),
        }
    }

    /// How many held rows count toward capacity: a page's admitted ones, else all.
    fn settled(&self) -> usize {
        match &self.page {
            Some(page) => page.admitted.len(),
            None => self.entries.len(),
        }
    }

    /// The buffer capacity in settled rows: twice the user's limit.
    fn capacity(&self) -> usize {
        self.user_limit * 2
    }

    /// A row's order value, `NULL` where a column is absent.
    pub(super) fn order_value(&self, row: &DataFrameRow) -> Vec<Value> {
        self.order
            .iter()
            .map(|clause| row.data.get(&clause.column).cloned().unwrap_or(Value::Null))
            .collect()
    }

    /// Inserts one row's order value in best-first order, moving a key already held rather than duplicating it.
    pub(super) fn insert(&mut self, value: Vec<Value>, key: DataFrameKey) {
        self.learn(&key);
        self.detach(&key);
        self.place(Rc::from(value), key);
        self.stalled = false;
    }

    /// Places a row that is not held after every entry at least as good, by binary search.
    fn place(&mut self, value: OrderValue, key: DataFrameKey) {
        let order = &self.order;
        let position = self
            .entries
            .partition_point(|(existing, _)| !is_worse(existing, &value, order));
        self.held.insert(key.clone(), value.clone());
        self.entries.insert(position, (value, key));
        self.touched();
    }

    /// Inserts many rows at once, placing a few singly and sorting and merging more.
    pub(super) fn insert_many(&mut self, rows: Vec<(Vec<Value>, DataFrameKey)>) {
        let Some((_, first)) = rows.first() else {
            return;
        };
        self.learn(first);
        let mut fresh: Vec<(OrderValue, DataFrameKey)> = rows
            .into_iter()
            .filter(|(_, key)| !self.held.contains_key(key))
            .map(|(value, key)| (Rc::from(value), key))
            .collect();
        if fresh.is_empty() {
            return;
        }
        self.stalled = false;
        if fresh.len() < MERGE_FROM {
            for (value, key) in fresh {
                self.place(value, key);
            }
            return;
        }
        fresh.sort_by(|(a, _), (b, _)| order_values(a, b, &self.order));
        for (value, key) in &fresh {
            self.held.insert(key.clone(), value.clone());
        }
        let existing = std::mem::take(&mut self.entries);
        let mut merged = Vec::with_capacity(existing.len() + fresh.len());
        let mut fresh = fresh.into_iter().peekable();
        for entry in existing {
            while let Some(next) = fresh.peek() {
                if is_worse(&entry.0, &next.0, &self.order) {
                    merged.push(fresh.next().expect("peeked"));
                } else {
                    break;
                }
            }
            merged.push(entry);
        }
        merged.extend(fresh);
        self.entries = merged;
        self.touched();
    }

    /// Where `key` sits among the entries, by binary search to its ties.
    fn position_of(&self, key: &DataFrameKey) -> Option<usize> {
        let value = self.held.get(key)?;
        let order = &self.order;
        let from = self
            .entries
            .partition_point(|(existing, _)| is_worse(value, existing, order));
        self.entries[from..]
            .iter()
            .take_while(|(existing, _)| !is_worse(existing, value, order))
            .position(|(_, existing)| existing == key)
            .map(|offset| from + offset)
    }

    /// Whether `key` is held.
    fn holds(&self, key: &DataFrameKey) -> bool {
        self.held.contains_key(key)
    }

    /// Takes one key out of the entries, keeping its page state for re-insertion.
    fn detach(&mut self, key: &DataFrameKey) {
        if let Some(index) = self.position_of(key) {
            self.entries.remove(index);
            self.held.remove(key);
            self.touched();
        }
    }

    /// Carries over the prefix `previous` last showed and the gate's verdicts, so the next gate ships only the difference.
    pub(super) fn adopt_page(&mut self, previous: Window) {
        self.shown = previous.shown;
        if let (Some(page), Some(before)) = (&mut self.page, previous.page) {
            let held = &self.held;
            let kept = |keys: HashSet<DataFrameKey>| -> HashSet<DataFrameKey> {
                keys.into_iter()
                    .filter(|key| held.contains_key(key))
                    .collect()
            };
            page.candidates = kept(before.candidates);
            page.admitted = kept(before.admitted);
            page.rejected = kept(before.rejected);
            page.rounds = before.rounds;
            page.capped = before.capped;
        }
        self.touched();
    }

    /// The keys the layer above sees: a page's candidates and admitted rows, else the best `L`.
    pub(super) fn shown_prefix(&self) -> Vec<DataFrameKey> {
        match &self.page {
            Some(page) => self
                .entries
                .iter()
                .map(|(_, key)| key)
                .filter(|key| page.candidates.contains(key) || page.admitted.contains(key))
                .cloned()
                .collect(),
            None => self
                .entries
                .iter()
                .take(self.user_limit)
                .map(|(_, key)| key.clone())
                .collect(),
        }
    }

    /// Whether `key` is in the prefix the layer above sees.
    pub(super) fn in_span(&self, key: &DataFrameKey) -> bool {
        match &self.page {
            Some(page) => page.candidates.contains(key) || page.admitted.contains(key),
            None => self
                .position_of(key)
                .is_some_and(|position| position < self.user_limit),
        }
    }

    /// The keys a client is sent: a page's first `L` admitted rows, else the prefix.
    pub(super) fn client_prefix(&self) -> Vec<DataFrameKey> {
        match &self.page {
            Some(page) => self
                .entries
                .iter()
                .map(|(_, key)| key)
                .filter(|key| page.admitted.contains(key))
                .take(self.user_limit)
                .cloned()
                .collect(),
            None => self.shown_prefix(),
        }
    }

    /// Makes a held row a candidate for the gate to decide.
    pub(super) fn enroll(&mut self, key: &DataFrameKey) {
        let held = self.holds(key);
        let Some(page) = &mut self.page else {
            return;
        };
        if !held || page.admitted.contains(key) {
            return;
        }
        page.rejected.remove(key);
        page.candidates.insert(key.clone());
        self.touched();
    }

    /// The candidates, best first.
    pub(super) fn candidates(&self) -> Vec<DataFrameKey> {
        let Some(page) = &self.page else {
            return Vec::new();
        };
        if page.candidates.len() * 8 < self.entries.len() {
            let mut placed: Vec<(usize, &DataFrameKey)> = page
                .candidates
                .iter()
                .filter_map(|key| self.position_of(key).map(|position| (position, key)))
                .collect();
            placed.sort_unstable_by_key(|(position, _)| *position);
            return placed.into_iter().map(|(_, key)| key.clone()).collect();
        }
        self.entries
            .iter()
            .map(|(_, key)| key)
            .filter(|key| page.candidates.contains(key))
            .cloned()
            .collect()
    }

    /// The gate let `key` through, so it now counts toward the page; reports any change.
    pub(super) fn admit(&mut self, key: &DataFrameKey) -> bool {
        let held = self.holds(key);
        let Some(page) = &mut self.page else {
            return false;
        };
        if !held || !page.admitted.insert(key.clone()) {
            return false;
        }
        page.candidates.remove(key);
        page.rejected.remove(key);
        self.touched();
        true
    }

    /// The gate closed on an admitted row, which becomes a candidate and restarts the rounds; reports any change.
    pub(super) fn unadmit(&mut self, key: &DataFrameKey) -> bool {
        let Some(page) = &mut self.page else {
            return false;
        };
        if !page.admitted.remove(key) {
            return false;
        }
        page.candidates.insert(key.clone());
        page.rounds = 0;
        page.capped = false;
        self.touched();
        true
    }

    /// The gate closed on a candidate: a page read whole keeps it apart, one read in batches drops it.
    fn reject(&mut self, key: &DataFrameKey) {
        if let Some(page) = &mut self.page {
            page.candidates.remove(key);
            if page.whole {
                page.rejected.insert(key.clone());
            }
            self.touched();
        }
    }

    /// Drops one row without touching the frontier, an admitted row restarting a page's rounds; reports whether it was held.
    pub(super) fn remove(&mut self, key: &DataFrameKey) -> bool {
        match self.position_of(key) {
            Some(index) => {
                self.entries.remove(index);
                self.held.remove(key);
                self.forget(key);
                self.stalled = false;
                self.touched();
                true
            }
            None => false,
        }
    }

    /// Drop many rows at once (a round's rejected rows): one pass.
    pub(super) fn remove_many(&mut self, keys: &HashSet<DataFrameKey>) {
        if keys.is_empty() {
            return;
        }
        self.entries.retain(|(_, key)| !keys.contains(key));
        for key in keys {
            self.held.remove(key);
            self.forget(key);
        }
        self.stalled = false;
        self.touched();
    }

    /// Takes `key` out of every page set.
    fn forget(&mut self, key: &DataFrameKey) {
        if let Some(page) = &mut self.page {
            page.candidates.remove(key);
            page.rejected.remove(key);
            if page.admitted.remove(key) {
                page.rounds = 0;
                page.capped = false;
            }
        }
    }

    /// The worst held row past capacity, removed and recorded as the frontier, never for a page read whole.
    pub(super) fn pop_overflow(&mut self) -> Option<DataFrameKey> {
        if self.is_whole() || self.settled() <= self.capacity() {
            return None;
        }
        let (value, key) = self.entries.pop()?;
        self.held.remove(&key);
        self.forget(&key);
        self.cover(value.to_vec(), true);
        self.touched();
        Some(key)
    }

    /// Sends a page read whole's admitted rows past `2·L` back to waiting in memory.
    pub(super) fn demote_overflow(&mut self) -> Vec<DataFrameKey> {
        let capacity = self.capacity();
        let Some(page) = &mut self.page else {
            return Vec::new();
        };
        if !page.whole || page.admitted.len() <= capacity {
            return Vec::new();
        }
        let mut kept = 0usize;
        let mut demoted = Vec::new();
        for (_, key) in &self.entries {
            if !page.admitted.contains(key) {
                continue;
            }
            if kept < capacity {
                kept += 1;
            } else {
                demoted.push(key.clone());
            }
        }
        for key in &demoted {
            page.admitted.remove(key);
        }
        if !demoted.is_empty() {
            self.touched();
        }
        demoted
    }

    /// Pulls the frontier in to `value`, never widening it; `inclusive` says whether the row there is still to be read.
    fn cover(&mut self, value: Vec<Value>, inclusive: bool) {
        let standing = self.frontier.as_ref().map(|frontier| {
            if is_worse(frontier, &value, &self.order) {
                Ordering::Greater
            } else if is_worse(&value, frontier, &self.order) {
                Ordering::Less
            } else {
                Ordering::Equal
            }
        });
        match standing {
            None | Some(Ordering::Greater) => {
                self.frontier = Some(value);
                self.inclusive = inclusive;
            }
            Some(Ordering::Equal) => self.inclusive |= inclusive,
            Some(Ordering::Less) => {}
        }
    }

    /// Whether a row of `value` may be held: better than the frontier, or anything once storage is exhausted.
    pub(super) fn admits(&self, value: &[Value]) -> bool {
        match &self.frontier {
            None => true,
            Some(frontier) => is_worse(frontier, value, &self.order),
        }
    }

    /// Records a landed read, a full one pulling the frontier in to its worst row as storage returned it.
    pub(super) fn note_fetch(&mut self, worst_read: Option<&DataFrameRow>) {
        if let Some(worst) = worst_read {
            let value = self.order_value(worst);
            self.cover(value, false);
        }
    }

    /// The current frontier — what a twin registration inherits.
    pub(super) fn frontier(&self) -> Option<Vec<Value>> {
        self.frontier.clone()
    }

    /// Adopts a twin's frontier, the rows having just been rebuilt from it.
    pub(super) fn set_frontier(&mut self, frontier: Option<Vec<Value>>) {
        self.frontier = frontier;
        self.inclusive = true;
    }

    /// The admission boundary, strictly better than the frontier column by column, absent when exhausted or unenforceable.
    pub(super) fn boundary_condition(&self) -> Option<Where> {
        let frontier = self.frontier.as_ref()?;
        if !enforceable(frontier) {
            return None;
        }
        Some(lexicographic(
            &self.order,
            frontier,
            |direction, _| match direction {
                Order::Asc => ComparisonOperator::Lt,
                Order::Desc => ComparisonOperator::Gt,
            },
        ))
    }

    /// The refill read for `wanted` rows as its limit and its threshold at or past the frontier, or `None` when storage is exhausted.
    pub(super) fn refill_plan(&self, wanted: u32) -> Option<(u32, Option<Where>)> {
        let frontier = self.frontier.as_ref()?;
        if !enforceable(frontier) {
            return Some((self.capacity().max(wanted as usize) as u32, None));
        }
        let strict = self.unique && !self.inclusive;
        let order = &self.order;
        let within = if strict {
            self.entries
                .partition_point(|(value, _)| !is_worse(value, frontier, order))
        } else {
            self.entries
                .partition_point(|(value, _)| is_worse(frontier, value, order))
        };
        let held_beyond = self.entries.len() - within;
        let limit = (wanted as usize + held_beyond) as u32;
        let threshold = lexicographic(&self.order, frontier, |direction, last| {
            match (direction, last && !strict) {
                (Order::Asc, false) => ComparisonOperator::Gt,
                (Order::Asc, true) => ComparisonOperator::Gte,
                (Order::Desc, false) => ComparisonOperator::Lt,
                (Order::Desc, true) => ComparisonOperator::Lte,
            }
        });
        Some((limit, Some(threshold)))
    }

    /// Whether at least `wanted` settled rows lie at or inside the frontier.
    fn covers(&self, wanted: usize) -> bool {
        let Some(frontier) = &self.frontier else {
            return self.settled() >= wanted;
        };
        let order = &self.order;
        let inside = self
            .entries
            .partition_point(|(value, _)| !is_worse(value, frontier, order));
        match &self.page {
            None => inside >= wanted,
            Some(page) => {
                self.entries[..inside]
                    .iter()
                    .filter(|(_, key)| page.admitted.contains(key))
                    .nth(wanted.saturating_sub(1))
                    .is_some()
                    || wanted == 0
            }
        }
    }

    /// Whether the window should refill: its settled rows drained to the limit or fewer than that inside the frontier.
    pub(super) fn needs_refill(&self) -> bool {
        if self.stalled {
            return false;
        }
        match &self.page {
            Some(page) => {
                !page.capped
                    && page.candidates.is_empty()
                    && (page.admitted.len() < self.user_limit || !self.covers(self.user_limit))
            }
            None => self.settled() <= self.user_limit || !self.covers(self.user_limit),
        }
    }

    /// Whether the best `L` held rows are a best `L` of storage, for a window that is not a page with no read out.
    pub(super) fn exact(&self) -> bool {
        self.frontier.is_none() || self.covers(self.user_limit)
    }

    /// Records how many new rows a refill brought, none meaning asking again is pointless.
    pub(super) fn note_refill(&mut self, added: usize) {
        if added == 0 {
            self.stalled = true;
        }
    }

    /// Starts the next round, doubling a page's batch up to the row limit and capping it after [`PAGE_ROUNDS`].
    pub(super) fn next_round(&mut self) -> Round {
        let capacity = self.capacity();
        let exhausted = self.frontier.is_none();
        let Some(page) = &mut self.page else {
            let missing = capacity.saturating_sub(self.entries.len()) as u32;
            return Round::Read(missing);
        };
        if page.capped || (!page.whole && exhausted) {
            return Round::Nothing;
        }
        let waiting: Vec<DataFrameKey> = if page.whole {
            self.entries
                .iter()
                .map(|(_, key)| key)
                .filter(|key| {
                    !page.candidates.contains(key)
                        && !page.admitted.contains(key)
                        && !page.rejected.contains(key)
                })
                .take(page.batch)
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        if page.whole && waiting.is_empty() {
            self.stalled = true;
            return Round::Nothing;
        }
        if page.rounds >= PAGE_ROUNDS {
            page.capped = true;
            return Round::Capped;
        }
        page.rounds += 1;
        let batch = page.batch;
        page.batch = batch.saturating_mul(2).min(page.row_limit);
        if !page.whole {
            return Round::Read(batch as u32);
        }
        let promoted = waiting.len();
        page.candidates.extend(waiting);
        self.touched();
        Round::Promoted(promoted)
    }

    /// Makes candidates of a page read whole's waiting rows that now rank inside its first `L`; returns how many.
    pub(super) fn promote_due(&mut self) -> usize {
        let limit = self.user_limit;
        let Some(page) = &mut self.page else {
            return 0;
        };
        if !page.whole || page.admitted.len() < limit {
            return 0;
        }
        let mut admitted = 0usize;
        let mut promoted = 0usize;
        for (_, key) in &self.entries {
            if page.admitted.contains(key) {
                admitted += 1;
                if admitted == limit {
                    break;
                }
                continue;
            }
            if page.candidates.contains(key) || page.rejected.contains(key) {
                continue;
            }
            page.candidates.insert(key.clone());
            promoted += 1;
        }
        if promoted > 0 {
            self.touched();
        }
        promoted
    }

    /// Ends a page's round, setting aside the rows the gate closed on, and returns those the caller removes.
    pub(super) fn finish_round(
        &mut self,
        rejected: &HashSet<DataFrameKey>,
    ) -> HashSet<DataFrameKey> {
        let limit = self.user_limit;
        let whole = self.is_whole();
        for key in rejected {
            self.reject(key);
        }
        let dropped: HashSet<DataFrameKey> = if whole {
            HashSet::new()
        } else {
            rejected.clone()
        };
        if let Some(page) = &mut self.page
            && page.admitted.len() >= limit
        {
            page.rounds = 0;
        }
        dropped
    }

    /// Whether a round of the page would do nothing.
    pub(super) fn round_idle(&self) -> bool {
        match &self.page {
            None => true,
            Some(page) => {
                page.candidates.is_empty()
                    && !page.whole
                    && !self.needs_refill()
                    && self.settled() <= self.capacity()
            }
        }
    }

    /// Whether the page is capped.
    pub(super) fn capped(&self) -> bool {
        self.page.as_ref().is_some_and(|page| page.capped)
    }

    /// The page's state, or `None` for a window that is not a page.
    #[cfg(feature = "internals")]
    pub(super) fn page_state(&self) -> Option<PageState> {
        self.page.as_ref().map(|page| PageState {
            whole: page.whole,
            candidates: page.candidates.clone(),
            admitted: page.admitted.clone(),
            rejected: page.rejected.clone(),
            rounds: page.rounds,
            batch: page.batch,
            capped: page.capped,
        })
    }
}

/// Whether a query is windowed: a finite, positive limit.
pub(super) fn windowed(query: &SingleTableReadQuery) -> bool {
    query.limit > 0 && query.limit < u32::MAX
}

/// The limit a storage read carries for a subscription with `window`.
pub(super) fn storage_limit(query: &SingleTableReadQuery, window: Option<&Window>) -> u32 {
    match window {
        Some(window) => window.read_limit(),
        None if windowed(query) => query.limit.saturating_mul(2),
        None => query.limit,
    }
}

/// Whether a frontier can be a predicate, which one holding `NULL` or `NaN` cannot.
fn enforceable(values: &[Value]) -> bool {
    values
        .iter()
        .all(|value| !value.is_null() && !matches!(value, Value::Float(f) if f.is_nan()))
}

/// Whether `existing` sorts strictly worse than `candidate` under `order`.
fn is_worse(existing: &[Value], candidate: &[Value], order: &[OrderBy]) -> bool {
    for (index, clause) in order.iter().enumerate() {
        let ordering = order_cmp(
            existing.get(index).unwrap_or(&Value::Null),
            candidate.get(index).unwrap_or(&Value::Null),
        );
        if ordering == Ordering::Equal {
            continue;
        }
        return match clause.direction {
            Order::Asc => ordering == Ordering::Greater,
            Order::Desc => ordering == Ordering::Less,
        };
    }
    false
}

/// The total order of two order values under `order`.
fn order_values(a: &[Value], b: &[Value], order: &[OrderBy]) -> Ordering {
    if is_worse(a, b, order) {
        Ordering::Greater
    } else if is_worse(b, a, order) {
        Ordering::Less
    } else {
        Ordering::Equal
    }
}

/// The lexicographic comparison with `frontier` as a predicate, one branch per column with the earlier columns tied.
fn lexicographic(
    order: &[OrderBy],
    frontier: &[Value],
    operator_for: impl Fn(Order, bool) -> ComparisonOperator,
) -> Where {
    let branches: Vec<Where> = order
        .iter()
        .enumerate()
        .map(|(index, clause)| {
            let mut conjuncts: Vec<Where> = order[..index]
                .iter()
                .zip(frontier)
                .map(|(tied, value)| {
                    Where::Condition(Condition::new(
                        tied.column.clone(),
                        ComparisonOperator::Eq,
                        value.clone(),
                    ))
                })
                .collect();
            conjuncts.push(Where::Condition(Condition::new(
                clause.column.clone(),
                operator_for(clause.direction, index + 1 == order.len()),
                frontier.get(index).cloned().unwrap_or(Value::Null),
            )));
            if conjuncts.len() == 1 {
                conjuncts.pop().expect("one conjunct")
            } else {
                Where::And(conjuncts)
            }
        })
        .collect();
    if branches.len() == 1 {
        branches.into_iter().next().expect("one branch")
    } else {
        Where::Or(branches)
    }
}

/// The order of two rows under `order`, which in-memory storage sorts by.
pub fn order_rows(order: &[OrderBy], a: &DataFrameRow, b: &DataFrameRow) -> Ordering {
    for clause in order {
        let ordering = order_cmp(
            a.data.get(&clause.column).unwrap_or(&Value::Null),
            b.data.get(&clause.column).unwrap_or(&Value::Null),
        );
        if ordering == Ordering::Equal {
            continue;
        }
        return match clause.direction {
            Order::Asc => ordering,
            Order::Desc => ordering.reverse(),
        };
    }
    Ordering::Equal
}

/// A total order over values extending [`Value::compare`], `NaN` above numbers and `NULL` above everything as in Postgres.
pub fn order_cmp(a: &Value, b: &Value) -> Ordering {
    if let Some(ordering) = a.compare(b) {
        return ordering;
    }
    let a_nan = matches!(a, Value::Float(f) if f.is_nan());
    let b_nan = matches!(b, Value::Float(f) if f.is_nan());
    let a_numeric = matches!(a, Value::Int(_) | Value::Float(_));
    let b_numeric = matches!(b, Value::Int(_) | Value::Float(_));
    if a_nan && b_numeric && !b_nan {
        return Ordering::Greater;
    }
    if b_nan && a_numeric && !a_nan {
        return Ordering::Less;
    }
    rank(a).cmp(&rank(b))
}

/// The variant rank behind [`order_cmp`]'s fallback across types.
fn rank(value: &Value) -> u8 {
    match value {
        Value::Bool(_) => 0,
        Value::Int(_) | Value::Float(_) | Value::Numeric(_) => 1,
        Value::String(_) => 2,
        Value::Timestamp(_) => 3,
        Value::Day(_) => 4,
        Value::Time(_) => 4,
        Value::List(_) => 5,
        Value::Set(_) => 6,
        Value::Null => 7,
    }
}

impl SingleTableIVM {
    /// Publishes the subscription's boundary into its routing index, none while a read is out and always false for `LIMIT 0`.
    pub(super) fn sync_boundary(&mut self, sub: SubId) {
        let Some(query) = self.select_queries.get(&sub) else {
            return;
        };
        let table = query.table.clone();
        let boundary = if query.limit == 0 {
            Some(Where::Or(Vec::new()))
        } else if self.is_pending(sub) {
            None
        } else {
            self.windows
                .get(&sub)
                .and_then(|window| window.boundary_condition())
        };
        self.tables
            .entry(table)
            .or_default()
            .set_boundary(sub, boundary);
    }

    /// Rebuilds a window from the rows the subscription holds, with no frontier yet, keeping the shown prefix and page state.
    pub(super) fn rebuild_window(&mut self, sub: SubId) {
        let previous = self.windows.remove(&sub);
        let Some(query) = self.select_queries.get(&sub) else {
            return;
        };
        let built = match previous.as_ref().and_then(Window::page_spec) {
            Some((spec, row_limit)) => Window::for_page(query, spec, row_limit),
            None => Window::for_query(query),
        };
        let Some(mut window) = built else {
            return;
        };
        if let Some(ids) = self.held.get(&sub)
            && let Some(frame) = self.frames.get(&query.table)
        {
            let rows: Vec<(Vec<Value>, DataFrameKey)> = ids
                .iter()
                .filter_map(|id| frame.row(*id))
                .map(|row| (window.order_value(&row.data), row.key.clone()))
                .collect();
            window.insert_many(rows);
        }
        if let Some(previous) = previous {
            window.adopt_page(previous);
        }
        self.windows.insert(sub, window);
    }

    /// The change count of `sub`'s window.
    pub(super) fn window_version(&self, sub: SubId) -> Option<u64> {
        self.windows.get(&sub).map(Window::version)
    }

    /// Whether a round of `sub`'s page would do nothing.
    pub(super) fn page_round_idle(&self, sub: SubId) -> bool {
        self.windows.get(&sub).is_none_or(Window::round_idle)
    }

    /// Whether `sub`'s page has stopped reaching further.
    pub(super) fn page_capped(&self, sub: SubId) -> bool {
        self.windows.get(&sub).is_some_and(Window::capped)
    }

    /// The state of `sub`'s page with its window described, for audits of the join layer.
    #[cfg(feature = "internals")]
    pub(super) fn page_state(&self, sub: SubId) -> Option<(PageState, String)> {
        let window = self.windows.get(&sub)?;
        Some((
            window.page_state()?,
            format!(
                "{} held, frontier {:?}, stalled {}, read out {}",
                window.entries.len(),
                window.frontier,
                window.stalled,
                self.is_pending(sub)
            ),
        ))
    }

    /// The candidates of `sub`'s page, best first.
    pub(super) fn page_candidates(&self, sub: SubId) -> Vec<DataFrameKey> {
        self.windows
            .get(&sub)
            .map(Window::candidates)
            .unwrap_or_default()
    }

    /// The gate of `sub`'s page let `key` through; reports any change.
    pub(super) fn admit(&mut self, sub: SubId, key: &DataFrameKey) -> bool {
        self.windows
            .get_mut(&sub)
            .is_some_and(|window| window.admit(key))
    }

    /// The gate of `sub`'s page closed on an admitted row; reports any change.
    pub(super) fn unadmit(&mut self, sub: SubId, key: &DataFrameKey) -> bool {
        self.windows
            .get_mut(&sub)
            .is_some_and(|window| window.unadmit(key))
    }

    /// Makes rejected rows of `sub`'s page candidates again because a write concerns them, returning the operations.
    pub(super) fn enroll_rows(
        &mut self,
        sub: SubId,
        keys: &[DataFrameKey],
    ) -> Vec<SingleTableUpdate> {
        let Some(window) = self.windows.get_mut(&sub) else {
            return Vec::new();
        };
        for key in keys {
            window.enroll(key);
        }
        let ops = self.gate_window(sub, Vec::new());
        self.tagged(sub, ops)
    }

    /// The keys a client of `sub` is sent, in order.
    pub(super) fn client_prefix(&self, sub: SubId) -> Vec<DataFrameKey> {
        match self.windows.get(&sub) {
            Some(window) => window.client_prefix(),
            None => self
                .rows_for(sub)
                .map(|rows| rows.into_keys().collect())
                .unwrap_or_default(),
        }
    }

    /// Ends a round of `sub`'s page, setting aside `rejected`, trimming past `2·L`, starting the next round if still short, and returning the shown difference.
    pub fn finish_round(
        &mut self,
        sub: SubId,
        rejected: HashSet<DataFrameKey>,
    ) -> Vec<SingleTableUpdate> {
        let Some(window) = self.windows.get_mut(&sub) else {
            return Vec::new();
        };
        if !window.is_page() {
            return Vec::new();
        }
        self.stats.window_rejections += rejected.len() as u64;
        let dropped = window.finish_round(&rejected);
        window.remove_many(&dropped);
        window.promote_due();
        let mut ops = Vec::new();
        for key in &dropped {
            if let Some(op) = self.untag_row(sub, key) {
                ops.push(op);
            }
        }
        ops.extend(self.evict_overflow(sub));
        if self.windows.get(&sub).is_some_and(Window::needs_refill) {
            self.refill(sub);
        }
        self.sync_boundary(sub);
        let ops = self.gate_window(sub, ops);
        self.tagged(sub, ops)
    }

    /// Evicts the worst rows back to capacity, each pulling the frontier in; a page read whole demotes instead.
    pub(super) fn evict_overflow(&mut self, sub: SubId) -> Vec<DataFrameOperation> {
        if let Some(window) = self.windows.get_mut(&sub) {
            let demoted = window.demote_overflow();
            self.stats.window_evictions += demoted.len() as u64;
        }
        let mut ops = Vec::new();
        while let Some(evicted) = self
            .windows
            .get_mut(&sub)
            .and_then(|window| window.pop_overflow())
        {
            self.stats.window_evictions += 1;
            if let Some(op) = self.untag_row(sub, &evicted) {
                ops.push(op);
            }
        }
        ops
    }

    /// Asks for a refill or a page's next round from the frontier, clearing the frontier until the read lands.
    pub(super) fn refill(&mut self, sub: SubId) {
        if self.is_pending(sub) {
            return;
        }
        let Some(query) = self.select_queries.get(&sub).cloned() else {
            return;
        };
        let Some(window) = self.windows.get_mut(&sub) else {
            return;
        };
        let paged = window.is_page();
        let wanted = match window.next_round() {
            Round::Read(wanted) => wanted,
            Round::Promoted(_) => {
                self.stats.page_rounds += 1;
                return;
            }
            Round::Capped => {
                self.stats.window_capped += 1;
                return;
            }
            Round::Nothing => return,
        };
        let Some((limit, threshold)) = window.refill_plan(wanted) else {
            return;
        };
        if limit == 0 {
            return;
        }
        let mut parts = vec![query.filter.clone()];
        parts.extend(threshold);
        let refill_query = SingleTableReadQuery {
            table: query.table.clone(),
            filter: Where::And(parts),
            order_by: query.order_by.clone(),
            limit,
        };
        window.set_frontier(None);
        self.stats.window_refills += 1;
        if paged {
            self.stats.page_rounds += 1;
        }
        self.issue(sub, refill_query, FetchKind::Refill);
    }

    /// Keeps the window after a routed write: tracks the row, evicts, refills when drained, and republishes the boundary.
    pub(super) fn maintain_window(
        &mut self,
        sub: SubId,
        key: &DataFrameKey,
        row_image: Option<&DataFrameRow>,
        matches_after: bool,
        present_before: bool,
    ) -> Vec<SingleTableUpdate> {
        let Some(window) = self.windows.get_mut(&sub) else {
            return Vec::new();
        };
        if present_before {
            window.remove(key);
        }
        if matches_after {
            let row = row_image.expect("matches_after implies a row image");
            let value = window.order_value(row);
            window.insert(value, key.clone());
            window.enroll(key);
        }
        let table = match self.select_queries.get(&sub) {
            Some(query) => query.table.clone(),
            None => return Vec::new(),
        };
        let ops = self.evict_overflow(sub);
        if self.windows.get(&sub).is_some_and(Window::needs_refill) {
            self.refill(sub);
        }
        self.sync_boundary(sub);
        ops.into_iter()
            .map(|op| SingleTableUpdate {
                query: sub,
                table: table.clone(),
                op,
            })
            .collect()
    }

    /// Narrows a windowed subscription's operations to the change in its shown prefix, a leaving row carrying the image last shown.
    pub(super) fn gate_window(
        &mut self,
        sub: SubId,
        raw: Vec<DataFrameOperation>,
    ) -> Vec<DataFrameOperation> {
        let (previous, current) = match self.windows.get_mut(&sub) {
            Some(window) => {
                assert!(
                    window.is_page()
                        || window.exact()
                        || self.pending.get(&sub).is_some_and(|count| *count > 0),
                    "a window shows a top L that is not storage's"
                );
                let current = window.shown_prefix();
                let previous = std::mem::replace(&mut window.shown, current.clone());
                (previous, current)
            }
            None => return raw,
        };
        let frame = self
            .select_queries
            .get(&sub)
            .and_then(|query| self.frames.get(&query.table));
        let held = |key: &DataFrameKey| -> Option<DataFrameRow> {
            frame
                .and_then(|frame| frame.get(key))
                .map(|row| row.data.clone())
        };
        let mut by_key: HashMap<&DataFrameKey, Vec<&DataFrameOperation>> = HashMap::new();
        for op in &raw {
            by_key.entry(op.key()).or_default().push(op);
        }
        let entering = |key: &DataFrameKey| -> Option<DataFrameRow> {
            by_key
                .get(key)
                .and_then(|ops| {
                    ops.iter().rev().find_map(|op| match op {
                        DataFrameOperation::Add(_, row) => Some(row.clone()),
                        _ => None,
                    })
                })
                .or_else(|| held(key))
        };
        let leaving = |key: &DataFrameKey| -> Option<DataFrameRow> {
            by_key
                .get(key)
                .and_then(|ops| {
                    ops.iter().find_map(|op| match op {
                        DataFrameOperation::Delete(_, row) => Some(row.clone()),
                        _ => None,
                    })
                })
                .or_else(|| held(key))
        };
        let was: HashSet<&DataFrameKey> = previous.iter().collect();
        let now: HashSet<&DataFrameKey> = current.iter().collect();
        let mut out = Vec::new();
        for key in previous.iter().filter(|key| !now.contains(key)) {
            if let Some(image) = leaving(key) {
                out.push(DataFrameOperation::Delete(key.clone(), image));
            }
        }
        for key in &current {
            if !was.contains(key) {
                if let Some(image) = entering(key) {
                    out.push(DataFrameOperation::Add(key.clone(), image));
                }
            } else if let Some(ops) = by_key.get(key) {
                out.extend(ops.iter().map(|op| (*op).clone()));
            }
        }
        out
    }

    /// Gates the windowed subscriptions among `subs` in `updates`, passing the rest through.
    pub(super) fn gate_updates(
        &mut self,
        subs: &[SubId],
        updates: Vec<SingleTableUpdate>,
    ) -> Vec<SingleTableUpdate> {
        let mut windowed: Vec<SubId> = subs
            .iter()
            .copied()
            .filter(|sub| self.windows.contains_key(sub))
            .collect();
        windowed.sort_unstable();
        windowed.dedup();
        if windowed.is_empty() {
            return updates;
        }
        let mut out = Vec::new();
        let mut raw: Vec<(SubId, TableName, Vec<DataFrameOperation>)> = windowed
            .iter()
            .filter_map(|sub| {
                self.select_queries
                    .get(sub)
                    .map(|query| (*sub, query.table.clone(), Vec::new()))
            })
            .collect();
        let slots: HashMap<SubId, usize> = raw
            .iter()
            .enumerate()
            .map(|(slot, (sub, _, _))| (*sub, slot))
            .collect();
        for update in updates {
            match slots.get(&update.query) {
                Some(&slot) => raw[slot].2.push(update.op),
                None => out.push(update),
            }
        }
        for (sub, table, ops) in raw {
            for op in self.gate_window(sub, ops) {
                out.push(SingleTableUpdate {
                    query: sub,
                    table: table.clone(),
                    op,
                });
            }
        }
        out
    }
}
