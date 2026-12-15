//! Tagging rows into and out of the shared frames one subscription at a time, recording and landing reads, and views for tests.

use std::collections::HashMap;
use std::sync::Arc;

use super::predicate::evaluate;
use super::window::Window;
use super::{Fetch, FetchId, FetchKind, SingleTableIVM, SingleTableUpdate, window};
use crate::model::{
    ColumnName, ComparisonOperator, Condition, DataFrameKey, DataFrameOperation, DataFrameRow,
    SingleTableReadQuery, SubId, TableName, Value, Where,
};

impl SingleTableIVM {
    /// Asks for `sub`'s rows narrowed to `column IN values`, rendered as those literals instead of the whole set.
    pub fn fetch(&mut self, sub: SubId, column: &str, values: &[Value]) -> Option<FetchId> {
        self.read_narrowed(sub, column, values, FetchKind::Narrowed)
    }

    /// Asks a page for the rows of `values` it dropped earlier, held only as candidates better than its frontier.
    pub fn lookup(&mut self, sub: SubId, column: &str, values: &[Value]) {
        self.stats.page_lookups += 1;
        self.read_narrowed(sub, column, values, FetchKind::Lookup);
    }

    /// Asks for `query` as a lookup across the windows of a node with one per parent row, sorted into them when it lands.
    pub fn lookup_query(&mut self, sub: SubId, query: SingleTableReadQuery) -> Option<FetchId> {
        if !self.select_queries.contains_key(&sub) {
            return None;
        }
        self.stats.page_lookups += 1;
        let id = self.issue(sub, query, FetchKind::Lookup);
        self.sync_boundary(sub);
        id
    }

    /// Records `sub`'s read narrowed to `column IN values`.
    fn read_narrowed(
        &mut self,
        sub: SubId,
        column: &str,
        values: &[Value],
        kind: FetchKind,
    ) -> Option<FetchId> {
        let query = self.select_queries.get(&sub)?;
        let narrowed = Where::Condition(Condition::new(
            column,
            ComparisonOperator::In,
            Value::List(values.to_vec()),
        ));
        let narrowed = SingleTableReadQuery {
            filter: Where::And(vec![
                narrow_set_leaves(&query.filter, column, &narrowed),
                narrowed,
            ]),
            limit: window::storage_limit(query, self.windows.get(&sub)),
            ..query.clone()
        };
        let id = self.issue(sub, narrowed, kind);
        self.sync_boundary(sub);
        id
    }

    /// Reads row `key` again by primary key for `subs` and their twins, since the only image at hand is partial; one read per row.
    pub(super) fn read_row(&mut self, table: &TableName, key: &DataFrameKey, subs: &[SubId]) {
        let mut readers: Vec<SubId> = Vec::new();
        for sub in subs {
            for reader in self.query_group(*sub) {
                if !readers.contains(&reader) {
                    readers.push(reader);
                }
            }
        }
        let Some(&first) = readers.first() else {
            return;
        };
        match self.rows_out.get(&(table.clone(), key.clone())) {
            Some(&id) => {
                let waiting = self.readers.entry(id).or_default();
                readers.retain(|reader| !waiting.contains(reader));
                waiting.extend(readers.iter().copied());
            }
            None => {
                let id = FetchId(self.next_fetch);
                self.next_fetch += 1;
                self.stats.storage_reads += 1;
                self.stats.row_reads += 1;
                self.readers.insert(id, readers.clone());
                self.rows_out.insert((table.clone(), key.clone()), id);
                self.requests.push(Fetch {
                    id,
                    sub: first,
                    kind: FetchKind::Row,
                    query: Arc::new(SingleTableReadQuery {
                        table: table.clone(),
                        filter: key_filter(key),
                        order_by: Vec::new(),
                        limit: u32::MAX,
                    }),
                });
            }
        }
        for reader in readers {
            *self.pending.entry(reader).or_default() += 1;
            self.sync_boundary(reader);
        }
    }

    /// Forgets that `fetch` stands for its row, so the next subscription that needs the row asks again.
    pub(super) fn forget_read(&mut self, fetch: &Fetch) {
        if fetch.kind == FetchKind::Row {
            self.rows_out.retain(|_, id| *id != fetch.id);
        }
    }

    /// Records one read for `sub` and every subscription of its query, dropping a `LIMIT 0` read.
    pub(super) fn issue(
        &mut self,
        sub: SubId,
        query: SingleTableReadQuery,
        kind: FetchKind,
    ) -> Option<FetchId> {
        if query.limit == 0 {
            return None;
        }
        let id = FetchId(self.next_fetch);
        self.next_fetch += 1;
        let readers = self.query_group(sub);
        for reader in &readers {
            *self.pending.entry(*reader).or_default() += 1;
        }
        self.readers.insert(id, readers);
        self.stats.storage_reads += 1;
        self.requests.push(Fetch {
            id,
            sub,
            kind,
            query: std::sync::Arc::new(query),
        });
        Some(id)
    }

    /// `sub` and every other subscription with its query, in id order.
    fn query_group(&self, sub: SubId) -> Vec<SubId> {
        self.select_queries
            .get(&sub)
            .and_then(|query| self.by_query.get(query))
            .filter(|group| group.contains(&sub))
            .map(|group| group.iter().copied().collect())
            .unwrap_or_else(|| vec![sub])
    }

    /// Lands a read into every subscription it serves, sizing each window's frontier from the whole result and refilling one that drained meanwhile.
    #[cfg(feature = "internals")]
    pub fn land_fetch(
        &mut self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
    ) -> Vec<SingleTableUpdate> {
        let worst = worst_of_full(fetch, rows);
        self.land_read(fetch, rows, worst.as_ref())
    }

    /// [`SingleTableIVM::land_fetch`] with `worst_read`, so a full read some rows of which a later write removed is not taken for storage running dry.
    pub fn land_read(
        &mut self,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
        worst_read: Option<&DataFrameRow>,
    ) -> Vec<SingleTableUpdate> {
        self.forget_read(fetch);
        let readers = self
            .readers
            .remove(&fetch.id)
            .unwrap_or_else(|| vec![fetch.sub]);
        let mut updates = Vec::new();
        for sub in readers {
            updates.extend(self.land_for(sub, fetch, rows, worst_read));
        }
        updates
    }

    /// [`SingleTableIVM::land_fetch`] for one of the read's subscriptions.
    fn land_for(
        &mut self,
        sub: SubId,
        fetch: &Fetch,
        rows: &[(DataFrameKey, DataFrameRow)],
        worst_read: Option<&DataFrameRow>,
    ) -> Vec<SingleTableUpdate> {
        if !self.select_queries.contains_key(&sub) {
            return Vec::new();
        }
        let mut updates = self.land_rows(sub, fetch.kind, rows, worst_read);
        let outstanding = match self.pending.get_mut(&sub) {
            Some(count) => {
                *count = count.saturating_sub(1);
                *count
            }
            None => 0,
        };
        if outstanding == 0 {
            self.pending.remove(&sub);
        }
        let evictions = self.evict_overflow(sub);
        updates.extend(self.tagged(sub, evictions));
        if outstanding == 0
            && self
                .windows
                .get(&sub)
                .is_some_and(super::window::Window::needs_refill)
        {
            self.refill(sub);
        }
        self.sync_boundary(sub);
        self.gate_updates(&[sub], updates)
    }

    /// Lands a read of `kind` into `sub`, a lookup or row read only where the window admits it, and returns the adds.
    fn land_rows(
        &mut self,
        sub: SubId,
        kind: FetchKind,
        rows: &[(DataFrameKey, DataFrameRow)],
        worst_read: Option<&DataFrameRow>,
    ) -> Vec<SingleTableUpdate> {
        let Some(query) = self.select_queries.get(&sub).cloned() else {
            return Vec::new();
        };
        let table = query.table.clone();
        let lookup = matches!(kind, FetchKind::Lookup | FetchKind::Row);
        let mut updates = Vec::new();
        let mut landed: Vec<(Vec<Value>, DataFrameKey)> = Vec::new();
        for (key, row) in rows {
            let beyond = lookup
                && self
                    .windows
                    .get(&sub)
                    .is_some_and(|window| !window.admits(&window.order_value(row)));
            if beyond {
                continue;
            }
            let Some((update, image)) = self.land_row(sub, &table, &query.filter, key, row) else {
                continue;
            };
            if let Some(window) = self.windows.get(&sub) {
                landed.push((window.order_value(&image), key.clone()));
            }
            updates.push(update);
        }
        if let Some(window) = self.windows.get_mut(&sub) {
            let candidates = kind != FetchKind::Snapshot || !window.is_whole();
            let keys: Vec<DataFrameKey> = landed.iter().map(|(_, key)| key.clone()).collect();
            window.insert_many(landed);
            if candidates {
                for key in &keys {
                    window.enroll(key);
                }
            }
            if !lookup {
                window.note_fetch(worst_read);
            }
            if kind == FetchKind::Refill {
                window.note_refill(updates.len());
            }
        }
        updates
    }

    /// Lands the rows of one window that the join layer sorted out of a node's shared lookup.
    pub fn land_lookup(
        &mut self,
        sub: SubId,
        rows: &[(DataFrameKey, DataFrameRow)],
    ) -> Vec<SingleTableUpdate> {
        if !self.select_queries.contains_key(&sub) {
            return Vec::new();
        }
        let mut updates = self.land_rows(sub, FetchKind::Lookup, rows, None);
        let evictions = self.evict_overflow(sub);
        updates.extend(self.tagged(sub, evictions));
        self.sync_boundary(sub);
        self.gate_updates(&[sub], updates)
    }

    /// Adopts one landed row for `sub` and tags it when its filter holds, never adopting a partial row.
    fn land_row(
        &mut self,
        sub: SubId,
        table: &TableName,
        filter: &Where,
        key: &DataFrameKey,
        row: &DataFrameRow,
    ) -> Option<(SingleTableUpdate, DataFrameRow)> {
        let partial = row.data.is_partial();
        if partial
            && self
                .frames
                .get(table)
                .is_none_or(|frame| frame.get(key).is_none())
        {
            if evaluate(filter, &row.data, &mut 0) {
                self.read_row(table, key, &[sub]);
            }
            return None;
        }
        let frame = self.frames.entry(table.clone()).or_default();
        let (id, shared) = frame.entry(key, || row.clone());
        debug_assert!(
            partial || shared.data == *row,
            "a read brought up to the engine's position agrees with the frame"
        );
        if shared.held_by(sub) {
            return None;
        }
        let image = shared.data.clone();
        if !evaluate(filter, &image.data, &mut 0) {
            frame.drop_if_unheld(id);
            return None;
        }
        let update = self.tag_row(sub, table, key, &image)?;
        Some((update, image))
    }

    /// The image of a row `sub` holds, `None` when it does not hold it.
    pub(super) fn row_image(&self, sub: SubId, key: &DataFrameKey) -> Option<DataFrameRow> {
        let query = self.select_queries.get(&sub)?;
        let frame = self.frames.get(&query.table)?;
        let row = frame.get(key)?;
        row.held_by(sub).then(|| row.data.clone())
    }

    /// Untags one row from `sub` and takes it out of the window, returning the delete with the image `sub` held.
    pub fn remove_row(&mut self, sub: SubId, key: &DataFrameKey) -> Option<DataFrameOperation> {
        let op = self.untag_row(sub, key)?;
        if let Some(window) = self.windows.get_mut(&sub) {
            window.remove(key);
        }
        Some(op)
    }

    /// Untags one row from `sub`, leaving the window to the caller.
    pub(super) fn untag_row(
        &mut self,
        sub: SubId,
        key: &DataFrameKey,
    ) -> Option<DataFrameOperation> {
        let table = self.select_queries.get(&sub)?.table.clone();
        let frame = self.frames.get_mut(&table)?;
        let id = frame.id_of(key)?;
        let row = frame.row_mut(id)?;
        if !row.subscribers.remove(&sub) {
            return None;
        }
        let removed = row.data.clone();
        if let Some(ids) = self.held.get_mut(&sub) {
            ids.remove(&id);
        }
        frame.drop_if_unheld(id);
        Some(DataFrameOperation::Delete(key.clone(), removed))
    }

    /// Untags `sub`'s rows on `values` that its filter no longer admits, after a set leaf lost those values; a drained window asks for a refill.
    pub fn prune_rows(
        &mut self,
        sub: SubId,
        column: &str,
        values: &[Value],
    ) -> Vec<DataFrameOperation> {
        let Some(filter) = self
            .select_queries
            .get(&sub)
            .map(|query| query.filter.clone())
        else {
            return Vec::new();
        };
        self.prune_rows_unless(sub, column, values, &filter)
    }

    /// [`SingleTableIVM::prune_rows`] with `keeps` deciding, for an edge whose restriction is not in the registered filter.
    pub fn prune_rows_unless(
        &mut self,
        sub: SubId,
        column: &str,
        values: &[Value],
        keeps: &Where,
    ) -> Vec<DataFrameOperation> {
        let ops = self.remove_rows_where(sub, column, values, |row| {
            !evaluate(keeps, &row.data, &mut 0)
        });
        if !ops.is_empty() {
            if self.windows.get(&sub).is_some_and(Window::needs_refill) {
                self.refill(sub);
            }
            self.sync_boundary(sub);
        }
        self.gate_window(sub, ops)
    }

    /// Untags `sub`'s rows on `values` that `doomed` selects.
    fn remove_rows_where(
        &mut self,
        sub: SubId,
        column: &str,
        values: &[Value],
        doomed: impl Fn(&DataFrameRow) -> bool,
    ) -> Vec<DataFrameOperation> {
        let doomed: Vec<DataFrameKey> = self
            .rows_matching_any(sub, column, values)
            .into_iter()
            .filter(|(_, row)| doomed(row))
            .map(|(key, _)| key)
            .collect();
        let mut ops = Vec::new();
        for key in doomed {
            if let Some(op) = self.remove_row(sub, &key) {
                ops.push(op);
            }
        }
        ops
    }

    /// The rows on `value` that the layer above sees of `sub`, only a window's prefix and never its hidden buffer.
    pub fn visible_rows_matching(
        &self,
        sub: SubId,
        column: &str,
        value: &Value,
    ) -> Vec<(DataFrameKey, DataFrameRow)> {
        let rows = self.rows_matching(sub, column, value);
        match self.windows.get(&sub) {
            Some(window) => rows
                .into_iter()
                .filter(|(key, _)| window.in_span(key))
                .collect(),
            None => rows,
        }
    }

    /// The rows `sub` holds whose `column` equals `value`.
    pub fn rows_matching(
        &self,
        sub: SubId,
        column: &str,
        value: &Value,
    ) -> Vec<(DataFrameKey, DataFrameRow)> {
        self.rows_matching_any(sub, column, std::slice::from_ref(value))
    }

    /// Indexes `column` of `table`'s frame by value, which the join layer asks for every join column.
    pub fn index_column(&mut self, table: &TableName, column: &ColumnName) {
        self.frames
            .entry(table.clone())
            .or_default()
            .index_column(column);
    }

    /// `sub`'s rows on any of `values`, from the value index when there is one, else from its own held index, never scanning the table.
    fn rows_matching_any(
        &self,
        sub: SubId,
        column: &str,
        values: &[Value],
    ) -> Vec<(DataFrameKey, DataFrameRow)> {
        let Some(query) = self.select_queries.get(&sub) else {
            return Vec::new();
        };
        let Some(frame) = self.frames.get(&query.table) else {
            return Vec::new();
        };
        let Some(ids) = self.held.get(&sub) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for value in values {
            let Some(with_value) = frame.rows_with(column, value) else {
                let key = ColumnName::from(column);
                return ids
                    .iter()
                    .filter_map(|id| frame.row(*id))
                    .filter(|row| key.of(&row.data.data).is_some_and(|v| values.contains(&*v)))
                    .map(|row| (row.key.clone(), row.data.clone()))
                    .collect();
            };
            for id in with_value {
                if !ids.contains(&id) {
                    continue;
                }
                if let Some(row) = frame.row(id) {
                    out.push((row.key.clone(), row.data.clone()));
                }
            }
        }
        out
    }

    /// The subscription's rows by key, for tests and debugging, never a sync path.
    pub fn rows_for(&self, sub: SubId) -> Option<HashMap<DataFrameKey, DataFrameRow>> {
        let query = self.select_queries.get(&sub)?;
        let frame = self.frames.get(&query.table);
        let window = self.windows.get(&sub);
        Some(
            self.held
                .get(&sub)
                .into_iter()
                .flatten()
                .filter_map(|id| frame.and_then(|frame| frame.row(*id)))
                .filter(|row| window.is_none_or(|window| window.in_span(&row.key)))
                .map(|row| (row.key.clone(), row.data.clone()))
                .collect(),
        )
    }

    /// The subscriptions holding one shared row, sorted.
    #[cfg(feature = "internals")]
    pub fn holders_of(&self, table: &TableName, key: &DataFrameKey) -> Vec<SubId> {
        self.frames
            .get(table)
            .and_then(|frame| frame.get(key))
            .map(|row| row.subscribers.iter().copied().collect())
            .unwrap_or_default()
    }
}

/// The worst of `rows` when the read came back full.
#[cfg(feature = "internals")]
pub(super) fn worst_of_full(
    fetch: &Fetch,
    rows: &[(DataFrameKey, DataFrameRow)],
) -> Option<DataFrameRow> {
    if fetch.query.limit == u32::MAX || rows.len() < fetch.query.limit as usize {
        return None;
    }
    rows.iter()
        .map(|(_, row)| row)
        .max_by(|a, b| window::order_rows(&fetch.query.order_by, a, b))
        .cloned()
}

/// The filter selecting the one row `key` names.
fn key_filter(key: &DataFrameKey) -> Where {
    let mut conditions: Vec<Where> = key
        .pkey_value
        .iter()
        .map(|(column, value)| {
            Where::Condition(Condition::new(
                column.clone(),
                ComparisonOperator::Eq,
                value.clone(),
            ))
        })
        .collect();
    if conditions.len() == 1 {
        return conditions.remove(0);
    }
    Where::And(conditions)
}

/// `filter` with every set `IN` leaf on `column` replaced by `narrowed`.
fn narrow_set_leaves(filter: &Where, column: &str, narrowed: &Where) -> Where {
    match filter {
        Where::Condition(condition)
            if condition.column == column
                && condition.comparison_operator == ComparisonOperator::In
                && matches!(condition.value, Value::Set(_)) =>
        {
            narrowed.clone()
        }
        Where::Condition(condition) => Where::Condition(condition.clone()),
        Where::And(children) => Where::And(
            children
                .iter()
                .map(|child| narrow_set_leaves(child, column, narrowed))
                .collect(),
        ),
        Where::Or(children) => Where::Or(
            children
                .iter()
                .map(|child| narrow_set_leaves(child, column, narrowed))
                .collect(),
        ),
    }
}
