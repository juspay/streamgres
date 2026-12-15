//! Registering, sharing between twins, editing and removing subscriptions.

use super::index::TableIndex;
use super::window::{PageSpec, Window};
use super::{FetchKind, SingleTableIVM, SingleTableUpdate, window};
use crate::model::frame::RowId;
use crate::model::{Condition, DataFrameOperation, SingleTableReadQuery, SubId, TableName, Value};

impl SingleTableIVM {
    /// Registers a subscription and indexes its DNF at once; a twin's rows serve it with no read, otherwise one snapshot read is recorded.
    pub fn register_query(
        &mut self,
        select_query: SingleTableReadQuery,
    ) -> (SubId, Vec<DataFrameOperation>) {
        self.register_with(select_query, None)
    }

    /// Registers a page under a gate, which in batches reads for itself instead of sharing a twin's rows.
    pub fn register_page(
        &mut self,
        select_query: SingleTableReadQuery,
        spec: PageSpec,
    ) -> (SubId, Vec<DataFrameOperation>) {
        self.register_with(select_query, Some(spec))
    }

    /// Registers a subscription that reads nothing now, its rows coming from narrowed reads and routed writes; never a twin.
    pub fn register_driven(&mut self, select_query: SingleTableReadQuery) -> SubId {
        let sub = SubId(self.next_sub);
        self.next_sub += 1;
        self.stats.queries_registered += 1;
        let dnf = select_query.filter.to_dnf();
        if !dnf.is_empty() {
            self.tables
                .entry(select_query.table.clone())
                .or_default()
                .register(sub, dnf, &mut self.stats);
        }
        self.select_queries.insert(sub, select_query);
        sub
    }

    /// [`SingleTableIVM::register_query`] and [`SingleTableIVM::register_page`] in one.
    fn register_with(
        &mut self,
        select_query: SingleTableReadQuery,
        page: Option<PageSpec>,
    ) -> (SubId, Vec<DataFrameOperation>) {
        let sub = SubId(self.next_sub);
        self.next_sub += 1;
        self.stats.queries_registered += 1;

        let dnf = select_query.filter.to_dnf();
        if !dnf.is_empty() {
            self.tables
                .entry(select_query.table.clone())
                .or_default()
                .register(sub, dnf, &mut self.stats);
        }
        let shares = page.is_none_or(|spec| spec.whole);
        let twin = shares
            .then(|| self.identical_subscription(&select_query, sub))
            .flatten();
        if shares {
            self.by_query
                .entry(select_query.clone())
                .or_default()
                .insert(sub);
        }
        if let Some(spec) = page
            && let Some(window) = Window::for_page(&select_query, spec, self.row_limit)
        {
            self.windows.insert(sub, window);
        }
        self.select_queries.insert(sub, select_query);

        let mut ops = Vec::new();
        match twin {
            Some(twin) => {
                self.stats.snapshots_shared += 1;
                let table = self.select_queries[&sub].table.clone();
                ops.extend(
                    self.share_rows(sub, twin, &table)
                        .into_iter()
                        .map(|update| update.op),
                );
                self.rebuild_window(sub);
                let inherited = self.windows.get(&twin).and_then(Window::frontier);
                if let Some(window) = self.windows.get_mut(&sub) {
                    window.set_frontier(inherited);
                }
                self.join_reads(sub, twin);
            }
            None => {
                self.rebuild_window(sub);
                let storage_query = self.storage_query(sub);
                self.issue(sub, storage_query, FetchKind::Snapshot);
            }
        }
        ops.extend(self.evict_overflow(sub));
        self.sync_boundary(sub);
        let ops = self.gate_window(sub, ops);
        (sub, ops)
    }

    /// Adds `value` to a set `IN` leaf and files it, the constant-time form of a join edge gaining a value; reports whether the set changed.
    pub fn set_insert(&mut self, sub: SubId, condition: &Condition, value: &Value) -> bool {
        let Value::Set(set) = &condition.value else {
            return false;
        };
        let Some(query) = self.select_queries.get(&sub) else {
            return false;
        };
        if !set.insert(value) {
            return false;
        }
        let table = query.table.clone();
        if let Some(table_index) = self.tables.get_mut(&table) {
            table_index.set_insert(condition, value);
        }
        self.stats.conditions_replaced += 1;
        true
    }

    /// Removes `value` from a set `IN` leaf and unfiles it; reports whether the set changed.
    pub fn set_remove(&mut self, sub: SubId, condition: &Condition, value: &Value) -> bool {
        let Value::Set(set) = &condition.value else {
            return false;
        };
        let Some(query) = self.select_queries.get(&sub) else {
            return false;
        };
        if !set.remove(value) {
            return false;
        }
        let table = query.table.clone();
        if let Some(table_index) = self.tables.get_mut(&table) {
            table_index.set_remove(condition, value);
        }
        self.stats.conditions_replaced += 1;
        true
    }

    /// Counts snapshots an outer layer served from rows already held, so one counter covers every registration that read nothing.
    pub(super) fn note_shared_snapshots(&mut self, count: u64) {
        self.stats.snapshots_shared += count;
    }

    /// A subscription's query as storage reads it, its limit being what the window's first read takes.
    fn storage_query(&self, sub: SubId) -> SingleTableReadQuery {
        let query = &self.select_queries[&sub];
        SingleTableReadQuery {
            limit: window::storage_limit(query, self.windows.get(&sub)),
            ..query.clone()
        }
    }

    /// Removes a subscription, untagging its rows by its held index and handing any read it owned to a waiting twin.
    pub fn unregister_query(&mut self, sub: SubId) {
        let Some(query) = self.select_queries.remove(&sub) else {
            return;
        };
        if self.pending.remove(&sub).is_some() {
            self.readers.retain(|_, readers| {
                readers.retain(|reader| *reader != sub);
                !readers.is_empty()
            });
        }
        let readers = &self.readers;
        let mut withdrawn = Vec::new();
        self.requests.retain_mut(|fetch| {
            if fetch.sub != sub {
                return true;
            }
            match readers.get(&fetch.id).and_then(|readers| readers.first()) {
                Some(&next) => {
                    fetch.sub = next;
                    true
                }
                None => {
                    withdrawn.push(fetch.clone());
                    false
                }
            }
        });
        for fetch in &withdrawn {
            self.forget_read(fetch);
        }
        if let Some(twins) = self.by_query.get_mut(&query) {
            twins.remove(&sub);
            if twins.is_empty() {
                self.by_query.remove(&query);
            }
        }
        if let Some(table_index) = self.tables.get_mut(&query.table) {
            table_index.unregister(sub);
        }
        if self
            .tables
            .get(&query.table)
            .is_some_and(TableIndex::is_empty)
        {
            self.tables.remove(&query.table);
        }
        self.windows.remove(&sub);
        let ids = self.held.remove(&sub).unwrap_or_default();
        if let Some(frame) = self.frames.get_mut(&query.table) {
            for id in ids {
                if let Some(dead) = frame.release(id, sub) {
                    self.graveyard.push(dead);
                }
            }
        }
    }

    /// Makes `sub` a reader of every read `twin` waits on.
    fn join_reads(&mut self, sub: SubId, twin: SubId) {
        let mut joined = 0u32;
        for readers in self.readers.values_mut() {
            if readers.contains(&twin) && !readers.contains(&sub) {
                readers.push(sub);
                joined += 1;
            }
        }
        if joined > 0 {
            *self.pending.entry(sub).or_default() += joined;
        }
    }

    /// Another subscription with an identical query, found in one lookup.
    fn identical_subscription(
        &self,
        select_query: &SingleTableReadQuery,
        exclude: SubId,
    ) -> Option<SubId> {
        self.by_query
            .get(select_query)?
            .iter()
            .find(|twin| **twin != exclude)
            .copied()
    }

    /// Tags `sub` onto every row `from` holds and returns the adds.
    fn share_rows(&mut self, sub: SubId, from: SubId, table: &TableName) -> Vec<SingleTableUpdate> {
        let ids: Vec<RowId> = self
            .held
            .get(&from)
            .map(|ids| ids.iter().copied().collect())
            .unwrap_or_default();
        let Some(frame) = self.frames.get_mut(table) else {
            return Vec::new();
        };
        let held = self.held.entry(sub).or_default();
        let mut updates = Vec::with_capacity(ids.len());
        for id in ids {
            let Some(row) = frame.row_mut(id) else {
                continue;
            };
            if !row.subscribers.insert(sub) {
                continue;
            }
            held.insert(id);
            self.stats.ops_add += 1;
            updates.push(SingleTableUpdate {
                query: sub,
                table: table.clone(),
                op: DataFrameOperation::Add(row.key.clone(), row.data.clone()),
            });
        }
        updates
    }
}
