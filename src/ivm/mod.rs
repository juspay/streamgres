//! Incremental view maintenance for single-table queries over shared per-table frames; how a write is routed is in docs/design.md under Routing a write.

mod columns;
mod engine;
mod frames;
mod index;
mod multi;
mod predicate;
mod registry;
mod stats;
mod update;
mod window;

pub use crate::model::SubId;
pub use engine::{Engine, Fetch, FetchId, FetchKind};
pub use multi::MultiTableIVM;
pub use predicate::evaluate;
pub use stats::IvmStats;
pub use update::{Audience, Delta, QueryPart, Subs};
pub use window::{order_cmp, order_rows};
#[cfg(feature = "internals")]
pub use multi::MultiTableUpdate;
#[cfg(feature = "internals")]
pub use predicate::eval_condition;
pub use predicate::evaluate_with;
#[cfg(feature = "internals")]
pub use update::Target;
#[cfg(feature = "internals")]
pub use window::{PAGE_FIRST_BATCH, PAGE_ROUNDS, PageSpec};

/// The most rows one storage read may bring back before it is refused, and one batch of a page reads: a query without a `LIMIT` over a large table would otherwise be held whole.
pub const DEFAULT_ROW_LIMIT: usize = 100_000;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use crate::model::frame::{RowId, SharedRow, TableFrame};
use crate::model::{
    DataFrameKey, DataFrameOperation, DataFrameRow, IdMap, IdSet, RowData, SingleTableReadQuery,
    TableName, WriteQuery,
};
use index::TableIndex;
use update::{Raw, fold};
use window::Window;

/// One operation for one single-table subscription, which the join layer consumes for its parts.
#[derive(Debug, Clone, PartialEq)]
pub struct SingleTableUpdate {
    pub query: SubId,
    pub table: TableName,
    pub op: DataFrameOperation,
}

/// The engine for single-table subscriptions: queries and twins, shared frames with each subscription's held index, windows, routing indexes and reads in flight.
pub struct SingleTableIVM {
    select_queries: IdMap<SubId, SingleTableReadQuery>,
    by_query: HashMap<SingleTableReadQuery, BTreeSet<SubId>>,
    frames: HashMap<TableName, TableFrame>,
    held: IdMap<SubId, IdSet<RowId>>,
    windows: IdMap<SubId, Window>,
    tables: HashMap<TableName, TableIndex>,
    pending: IdMap<SubId, u32>,
    readers: IdMap<FetchId, Vec<SubId>>,
    requests: Vec<Fetch>,
    rows_out: HashMap<(TableName, DataFrameKey), FetchId>,
    write_epoch: u64,
    next_sub: u64,
    next_fetch: u64,
    graveyard: Vec<SharedRow>,
    row_limit: usize,
    stats: IvmStats,
}

/// Whether a write's new image matches a subscription and whether it held the row before, which decide the operation.
struct Impact {
    sub: SubId,
    matches_after: bool,
    present_before: bool,
}

impl Default for SingleTableIVM {
    /// [`SingleTableIVM::new`].
    fn default() -> Self {
        Self::new()
    }
}

impl SingleTableIVM {
    /// An empty engine.
    pub fn new() -> Self {
        SingleTableIVM {
            select_queries: IdMap::default(),
            by_query: HashMap::new(),
            frames: HashMap::new(),
            held: IdMap::default(),
            windows: IdMap::default(),
            tables: HashMap::new(),
            pending: IdMap::default(),
            readers: IdMap::default(),
            requests: Vec::new(),
            rows_out: HashMap::new(),
            write_epoch: 0,
            next_sub: 0,
            next_fetch: 0,
            graveyard: Vec::new(),
            row_limit: DEFAULT_ROW_LIMIT,
            stats: IvmStats::default(),
        }
    }

    /// The engine with `limit` as the most rows one batch of a page reads.
    #[cfg(feature = "internals")]
    pub fn with_row_limit(mut self, limit: usize) -> Self {
        self.row_limit = limit.max(1);
        self
    }

    /// The most rows one batch of a page reads.
    pub fn row_limit(&self) -> usize {
        self.row_limit
    }

    /// Take the storage reads recorded since the last call, oldest first.
    pub fn take_requests(&mut self) -> Vec<Fetch> {
        std::mem::take(&mut self.requests)
    }

    /// Whether a storage read `sub` is waiting on is still out.
    pub fn is_pending(&self, sub: SubId) -> bool {
        self.pending.get(&sub).is_some_and(|count| *count > 0)
    }

    /// The subscriptions a read will land into, the asker and its twins.
    pub fn readers_of(&self, fetch: &Fetch) -> Vec<SubId> {
        self.readers
            .get(&fetch.id)
            .cloned()
            .unwrap_or_else(|| vec![fetch.sub])
    }

    /// The subscriptions a write affects, sorted.
    #[cfg(feature = "internals")]
    pub fn search_impacted_queries(&mut self, write_query: &WriteQuery) -> Vec<SubId> {
        self.analyze(
            write_query.table(),
            write_query.pkey_value(),
            write_query.new_row_image(),
        )
        .into_iter()
        .map(|impact| impact.sub)
        .collect()
    }

    /// Routes a write, emitting adds, deletes or an in-place pair per impacted subscription, completing a partial image from the frame or reading the row again.
    #[allow(clippy::too_many_lines)]
    pub fn incremental_update(&mut self, write_query: &WriteQuery) -> Vec<SingleTableUpdate> {
        self.stats.writes_processed += 1;
        let table = write_query.table().clone();
        let key = write_query.pkey_value().clone();
        let old_data = self
            .frames
            .get(&table)
            .and_then(|frame| frame.get(&key))
            .map(|row| row.data.clone());
        let completed = complete_image(write_query.new_row_image(), old_data.as_ref());
        let row_image = completed.as_ref().or(write_query.new_row_image());
        let impacts = self.analyze(&table, &key, row_image);
        if old_data.is_none()
            && !impacts.is_empty()
            && row_image.is_some_and(|image| image.data.is_partial())
        {
            let entering: Vec<SubId> = impacts.iter().map(|impact| impact.sub).collect();
            self.read_row(&table, &key, &entering);
            return Vec::new();
        }

        let mut ops: Vec<SingleTableUpdate> = Vec::new();
        for impact in &impacts {
            if impact.present_before {
                let data = old_data
                    .clone()
                    .expect("present_before is only true when the shared row is materialized");
                self.stats.ops_delete += 1;
                ops.push(SingleTableUpdate {
                    query: impact.sub,
                    table: table.clone(),
                    op: DataFrameOperation::Delete(key.clone(), data),
                });
            }
            if impact.matches_after {
                let row = row_image
                    .expect("matches_after is only true when the write has a row image")
                    .clone();
                self.stats.ops_add += 1;
                ops.push(SingleTableUpdate {
                    query: impact.sub,
                    table: table.clone(),
                    op: DataFrameOperation::Add(key.clone(), row),
                });
            }
        }

        if !impacts.is_empty() {
            let frame = self.frames.entry(table).or_default();
            let matched_any = impacts.iter().any(|impact| impact.matches_after);
            if let Some(image) = row_image.filter(|_| matched_any) {
                let (id, _) = frame.entry(&key, || image.clone());
                frame.replace_image(id, image.clone());
            }
            for impact in &impacts {
                if impact.matches_after {
                    let id = frame.id_of(&key).expect("materialized just above");
                    if let Some(row) = frame.row_mut(id) {
                        row.subscribers.insert(impact.sub);
                    }
                    self.held.entry(impact.sub).or_default().insert(id);
                } else if let Some(id) = frame.id_of(&key) {
                    if let Some(row) = frame.row_mut(id) {
                        row.subscribers.remove(&impact.sub);
                    }
                    if let Some(ids) = self.held.get_mut(&impact.sub) {
                        ids.remove(&id);
                    }
                }
            }
            if let Some(id) = frame.id_of(&key)
                && let Some(dead) = frame.take_if_unheld(id)
            {
                self.graveyard.push(dead);
            }
        }

        let mut window_ops = Vec::new();
        for impact in &impacts {
            window_ops.extend(self.maintain_window(
                impact.sub,
                &key,
                row_image,
                impact.matches_after,
                impact.present_before,
            ));
        }
        ops.append(&mut window_ops);

        let impacted: Vec<SubId> = impacts.iter().map(|impact| impact.sub).collect();
        self.gate_updates(&impacted, ops)
    }

    /// Tags `sub` onto a held row with its add, nothing when it already holds it.
    pub(super) fn tag_row(
        &mut self,
        sub: SubId,
        table: &TableName,
        key: &DataFrameKey,
        image: &DataFrameRow,
    ) -> Option<SingleTableUpdate> {
        let frame = self.frames.get_mut(table)?;
        let id = frame.id_of(key)?;
        let row = frame.row_mut(id)?;
        if !row.subscribers.insert(sub) {
            return None;
        }
        self.held.entry(sub).or_default().insert(id);
        self.stats.ops_add += 1;
        Some(SingleTableUpdate {
            query: sub,
            table: table.clone(),
            op: DataFrameOperation::Add(key.clone(), image.clone()),
        })
    }

    /// Wrap bare operations of `sub` into updates, for the runtime seam.
    fn tagged(&self, sub: SubId, ops: Vec<DataFrameOperation>) -> Vec<SingleTableUpdate> {
        let Some(query) = self.select_queries.get(&sub) else {
            return Vec::new();
        };
        let table = query.table.clone();
        ops.into_iter()
            .map(|op| SingleTableUpdate {
                query: sub,
                table: table.clone(),
                op,
            })
            .collect()
    }

    /// One step's updates folded per row.
    fn folded(&self, updates: Vec<SingleTableUpdate>) -> Vec<Delta> {
        fold(
            updates
                .into_iter()
                .map(|update| Raw {
                    table: update.table,
                    audience: Audience {
                        part: QueryPart::main(),
                        subs: Subs::One(update.query),
                    },
                    op: update.op,
                })
                .collect(),
        )
    }

    /// The engine's counters since creation or the last reset.
    #[cfg(feature = "internals")]
    pub fn stats(&self) -> &IvmStats {
        &self.stats
    }

    /// Whether and how each subscription is impacted by a row taking `row_image`, by DNF counting for the new image and holder tags for the old.
    fn analyze(
        &mut self,
        table_name: &TableName,
        key: &DataFrameKey,
        row_image: Option<&DataFrameRow>,
    ) -> Vec<Impact> {
        let holding: Vec<SubId> = self
            .frames
            .get(table_name)
            .and_then(|frame| frame.get(key))
            .map(|row| {
                row.subscribers
                    .iter()
                    .copied()
                    .filter(|sub| self.select_queries.contains_key(sub))
                    .collect()
            })
            .unwrap_or_default();
        self.stats.membership_probes += holding.len() as u64;
        self.stats.membership_hits += holding.len() as u64;

        let mut matched: Vec<SubId> = Vec::new();
        if let Some(row) = row_image {
            debug_assert!(
                key.pkey_value
                    .iter()
                    .all(|(column, value)| row.data.get(column) == Some(value)),
                "a write's record must carry its own primary-key values"
            );
            self.write_epoch += 1;
            if let Some(table_index) = self.tables.get(table_name) {
                matched =
                    table_index.matched(&row.data, self.write_epoch, &holding, &mut self.stats);
            }
        }

        let mut impacts = Vec::with_capacity(matched.len() + holding.len());
        let (mut m, mut h) = (0usize, 0usize);
        while m < matched.len() || h < holding.len() {
            let (sub, matches_after, present_before) = match (matched.get(m), holding.get(h)) {
                (Some(a), Some(b)) if a == b => {
                    m += 1;
                    h += 1;
                    (*a, true, true)
                }
                (Some(a), Some(b)) if a < b => {
                    m += 1;
                    (*a, true, false)
                }
                (Some(_), Some(b)) => {
                    h += 1;
                    (*b, false, true)
                }
                (Some(a), None) => {
                    m += 1;
                    (*a, true, false)
                }
                (None, Some(b)) => {
                    h += 1;
                    (*b, false, true)
                }
                (None, None) => break,
            };
            self.stats.queries_impacted += 1;
            impacts.push(Impact {
                sub,
                matches_after,
                present_before,
            });
        }
        impacts
    }
}

/// A write's image with columns the feed left out filled from an earlier image, or `None` when nothing was missing or no earlier image exists.
pub fn complete_image(
    new: Option<&DataFrameRow>,
    old: Option<&DataFrameRow>,
) -> Option<DataFrameRow> {
    let (new, old) = (new?, old?);
    if Arc::ptr_eq(new.data.schema(), old.data.schema())
        || old.data.keys().all(|column| new.data.contains_key(column))
    {
        return None;
    }
    if new.data.keys().all(|column| old.data.contains_key(column)) {
        let values = old
            .data
            .iter()
            .map(|(column, value)| new.data.get(column).unwrap_or(value).clone())
            .collect();
        return Some(DataFrameRow::from(RowData::with_schema(
            old.data.schema().clone(),
            values,
        )));
    }
    let mut data = old.data.to_map();
    for (column, value) in new.data.iter() {
        data.insert(column.clone(), value.clone());
    }
    Some(DataFrameRow::from(if old.data.is_partial() {
        RowData::partial(data)
    } else {
        RowData::from(data)
    }))
}

impl Engine for SingleTableIVM {
    type Query = SingleTableReadQuery;

    /// [`SingleTableIVM::register_query`], its snapshot as deltas.
    fn subscribe(&mut self, query: SingleTableReadQuery) -> (SubId, Vec<Delta>) {
        let (sub, ops) = self.register_query(query);
        let updates = self.tagged(sub, ops);
        (sub, self.folded(updates))
    }

    /// [`SingleTableIVM::unregister_query`].
    fn unsubscribe(&mut self, sub: SubId) {
        self.unregister_query(sub);
    }

    /// [`SingleTableIVM::readers_of`].
    fn waiting_on(&self, fetch: &Fetch) -> Vec<SubId> {
        self.readers_of(fetch)
    }

    /// The rows dropped since the last call, to be freed elsewhere.
    fn take_dead(&mut self) -> Vec<SharedRow> {
        std::mem::take(&mut self.graveyard)
    }

    /// Every reader of the refused fetch, unsubscribed.
    fn refuse(&mut self, fetch: &Fetch) -> Vec<SubId> {
        self.forget_read(fetch);
        let gone = self.readers_of(fetch);
        for sub in &gone {
            self.unregister_query(*sub);
        }
        gone
    }

    /// [`SingleTableIVM::incremental_update`], folded per row.
    fn route(&mut self, write: &WriteQuery) -> Vec<Delta> {
        let updates = self.incremental_update(write);
        self.folded(updates)
    }

    /// [`SingleTableIVM::land_read`], folded per row.
    fn land(
        &mut self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
        worst_read: Option<&DataFrameRow>,
    ) -> Vec<Delta> {
        let updates = self.land_read(fetch, rows, worst_read);
        self.folded(updates)
    }

    /// [`SingleTableIVM::take_requests`].
    fn requests(&mut self) -> Vec<Fetch> {
        self.take_requests()
    }

    /// Registered, with no read out.
    fn hydrated(&self, sub: SubId) -> bool {
        self.select_queries.contains_key(&sub) && !self.is_pending(sub)
    }

    /// [`SingleTableIVM::stats`].
    #[cfg(feature = "internals")]
    fn stats(&self) -> &IvmStats {
        &self.stats
    }
}
