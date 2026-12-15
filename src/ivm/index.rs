//! The routing index of one table: one shared counter per distinct disjunct, reached through per-column value indexes; single-threaded, as docs/design.md explains.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use super::columns::{ColumnIndex, CondRef};
use super::predicate::evaluate;
use super::stats::IvmStats;
use crate::model::{ColumnName, Condition, Disjunct, IdMap, RowData, SubId, Value, Where};

/// One disjunct's counting state, shared under every condition key it contains.
type SharedCounter = Rc<RefCell<DisjunctCounter>>;

/// One disjunct's counter: its size, the write its count belongs to so stale counts reset lazily, and the subscriptions it fires.
struct DisjunctCounter {
    size: usize,
    epoch: u64,
    satisfied: usize,
    subscribers: Vec<SubId>,
}

/// One indexed condition: its handle in the column index and the counters containing it.
struct Linked {
    handle: CondRef,
    counters: Vec<SharedCounter>,
}

/// One table's routing: counters by condition and by disjunct, value indexes by column, unconditional subscribers, window boundaries kept apart, and each subscriber's own disjuncts.
#[derive(Default)]
pub(super) struct TableIndex {
    by_condition: HashMap<Condition, Linked>,
    columns: HashMap<ColumnName, ColumnIndex>,
    /// The composite keys among `columns`, whose values a probe computes from the row.
    composite: Vec<ColumnName>,
    by_disjunct: HashMap<Disjunct, SharedCounter>,
    unconditional: Vec<SubId>,
    boundaries: IdMap<SubId, Where>,
    by_subscriber: IdMap<SubId, Vec<Disjunct>>,
}

impl TableIndex {
    /// Indexes `subscriber`'s disjuncts, reusing an existing counter so nothing is counted twice.
    pub(super) fn register(
        &mut self,
        subscriber: SubId,
        disjuncts: Vec<Disjunct>,
        stats: &mut IvmStats,
    ) {
        for disjunct in disjuncts {
            stats.disjuncts_registered += 1;
            let links = self.attach(subscriber, disjunct);
            stats.conditions_indexed += links;
        }
    }

    /// Attaches `subscriber` to one disjunct and returns how many condition links were added.
    fn attach(&mut self, subscriber: SubId, disjunct: Disjunct) -> u64 {
        if disjunct.conditions.is_empty() {
            if !self.unconditional.contains(&subscriber) {
                self.unconditional.push(subscriber);
            }
            return 0;
        }
        if let Some(existing) = self.by_disjunct.get(&disjunct) {
            let mut counter = existing.borrow_mut();
            if !counter.subscribers.contains(&subscriber) {
                counter.subscribers.push(subscriber);
                self.by_subscriber
                    .entry(subscriber)
                    .or_default()
                    .push(disjunct);
            }
            return 0;
        }
        self.by_subscriber
            .entry(subscriber)
            .or_default()
            .push(disjunct.clone());
        let counter = Rc::new(RefCell::new(DisjunctCounter {
            size: disjunct.conditions.len(),
            epoch: 0,
            satisfied: 0,
            subscribers: vec![subscriber],
        }));
        let mut links = 0;
        for condition in &disjunct.conditions {
            if !self.by_condition.contains_key(condition) {
                let handle = CondRef(Rc::new(condition.clone()));
                self.column_index(&condition.column).file(&handle);
                self.by_condition.insert(
                    condition.clone(),
                    Linked {
                        handle,
                        counters: Vec::new(),
                    },
                );
            }
            if let Some(linked) = self.by_condition.get_mut(condition) {
                linked.counters.push(Rc::clone(&counter));
                links += 1;
            }
        }
        self.by_disjunct.insert(disjunct, counter);
        links
    }

    /// Drops `dead`'s link from `condition`, unfiling a condition nothing needs any more.
    fn unlink(&mut self, condition: &Condition, dead: &SharedCounter) {
        let Some(linked) = self.by_condition.get_mut(condition) else {
            return;
        };
        linked
            .counters
            .retain(|candidate| !Rc::ptr_eq(candidate, dead));
        if !linked.counters.is_empty() {
            return;
        }
        let Some(linked) = self.by_condition.remove(condition) else {
            return;
        };
        if let Some(column) = self.columns.get_mut(&condition.column) {
            column.unfile(&linked.handle);
            if column.is_empty() {
                self.columns.remove(&condition.column);
                self.composite.retain(|key| *key != condition.column);
            }
        }
    }

    /// The index of `column`'s conditions, made when first needed.
    fn column_index(&mut self, column: &ColumnName) -> &mut ColumnIndex {
        if column.is_composite() && !self.columns.contains_key(column) {
            self.composite.push(column.clone());
        }
        self.columns.entry(column.clone()).or_default()
    }

    /// Files a set condition under a new member, remaking the column index if the last other condition took it away.
    pub(super) fn set_insert(&mut self, condition: &Condition, value: &Value) {
        if let Some(linked) = self.by_condition.get(condition) {
            let handle = linked.handle.clone();
            self.column_index(&condition.column)
                .file_key(&handle, value);
        }
    }

    /// A set-valued condition lost `value`: unfile it from that key.
    pub(super) fn set_remove(&mut self, condition: &Condition, value: &Value) {
        if let Some(linked) = self.by_condition.get(condition)
            && let Some(column) = self.columns.get_mut(&condition.column)
        {
            column.unfile_key(&linked.handle, value);
        }
    }

    /// Publish, move, or clear `subscriber`'s admission boundary.
    pub(super) fn set_boundary(&mut self, subscriber: SubId, boundary: Option<Where>) {
        match boundary {
            Some(boundary) => {
                self.boundaries.insert(subscriber, boundary);
            }
            None => {
                self.boundaries.remove(&subscriber);
            }
        }
    }

    /// Removes every trace of `subscriber`, and each counter left with no subscribers.
    pub(super) fn unregister(&mut self, subscriber: SubId) {
        self.unconditional
            .retain(|candidate| *candidate != subscriber);
        self.boundaries.remove(&subscriber);
        let mut dead_disjuncts: Vec<Disjunct> = Vec::new();
        for disjunct in self.by_subscriber.remove(&subscriber).unwrap_or_default() {
            let Some(counter) = self.by_disjunct.get(&disjunct) else {
                continue;
            };
            let mut counter = counter.borrow_mut();
            counter
                .subscribers
                .retain(|candidate| *candidate != subscriber);
            if counter.subscribers.is_empty() {
                dead_disjuncts.push(disjunct);
            }
        }
        for disjunct in &dead_disjuncts {
            let Some(dead) = self.by_disjunct.remove(disjunct) else {
                continue;
            };
            for condition in &disjunct.conditions {
                self.unlink(condition, &dead);
            }
        }
    }

    /// Whether the index routes nothing anymore (so the engine can drop it).
    pub(super) fn is_empty(&self) -> bool {
        self.by_disjunct.is_empty() && self.unconditional.is_empty() && self.boundaries.is_empty()
    }

    /// The subscriptions the row satisfies and whose window boundary it passes, sorted, holders exempt from the boundary; `epoch` must be a fresh write number.
    pub(super) fn matched(
        &self,
        row: &RowData,
        epoch: u64,
        holders: &[SubId],
        stats: &mut IvmStats,
    ) -> Vec<SubId> {
        let mut fired: Vec<SubId> = Vec::new();
        let mut candidates: Vec<CondRef> = Vec::new();
        for (column, value) in row.iter() {
            if let Some(index) = self.columns.get(column.as_str()) {
                stats.columns_probed += 1;
                index.candidates(value, &mut candidates);
            }
        }
        for key in &self.composite {
            if let (Some(index), Some(value)) = (self.columns.get(key), key.of(row)) {
                stats.columns_probed += 1;
                index.candidates(&value, &mut candidates);
            }
        }
        for candidate in candidates {
            stats.conditions_evaluated += 1;
            stats.index_hits += 1;
            let Some(linked) = self.by_condition.get(&*candidate.0) else {
                continue;
            };
            for shared in &linked.counters {
                let mut counter = shared.borrow_mut();
                if counter.epoch != epoch {
                    counter.epoch = epoch;
                    counter.satisfied = 0;
                }
                counter.satisfied += 1;
                stats.disjunct_increments += 1;
                if counter.satisfied == counter.size {
                    stats.disjuncts_fired += 1;
                    fired.extend(counter.subscribers.iter().copied());
                }
            }
        }
        fired.extend(self.unconditional.iter().copied());
        fired.sort_unstable();
        fired.dedup();
        if !self.boundaries.is_empty() {
            fired.retain(|sub| {
                holders.binary_search(sub).is_ok()
                    || self
                        .boundaries
                        .get(sub)
                        .is_none_or(|boundary| evaluate(boundary, row, &mut 0))
            });
        }
        fired
    }
}
