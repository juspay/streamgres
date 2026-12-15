//! A per-column value index that finds the conditions a written value satisfies by lookup, each at most once, instead of evaluating every condition; the operator families are in docs/design.md under Routing a write.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::rc::Rc;

use super::window::order_cmp;
use crate::model::{ComparisonOperator, Condition, Value};

/// A shared handle to an indexed condition, compared by pointer, so filing an `IN` under many keys copies no list.
#[derive(Clone, Debug)]
pub(super) struct CondRef(pub(super) Rc<Condition>);

impl PartialEq for CondRef {
    /// Pointer identity.
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for CondRef {}

impl Hash for CondRef {
    /// Hashes the pointer, never the condition.
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Rc::as_ptr(&self.0) as usize).hash(state);
    }
}

/// A range key ordered by [`order_cmp`], so `Int(1)` and `Float(1.0)` share one key.
#[derive(Clone, Debug)]
struct OrdValue(Value);

impl PartialEq for OrdValue {
    /// Equal when the values compare equal.
    fn eq(&self, other: &Self) -> bool {
        order_cmp(&self.0, &other.0) == Ordering::Equal
    }
}

impl Eq for OrdValue {}

impl PartialOrd for OrdValue {
    /// Delegates to [`Ord`].
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdValue {
    /// The window module's total order.
    fn cmp(&self, other: &Self) -> Ordering {
        order_cmp(&self.0, &other.0)
    }
}

/// The conditions on one column, filed by operator family.
#[derive(Default)]
pub(super) struct ColumnIndex {
    equal: HashMap<Value, HashSet<CondRef>>,
    unequal: HashMap<Value, HashSet<CondRef>>,
    unequal_all: HashSet<CondRef>,
    above: HashMap<u8, BTreeMap<OrdValue, HashSet<CondRef>>>,
    below: HashMap<u8, BTreeMap<OrdValue, HashSet<CondRef>>>,
    /// Set-valued `IN` conditions past [`SET_FILING_LIMIT`] members, filed once and probed by membership on each write.
    sets: HashSet<CondRef>,
    /// Set-valued `NOT IN` conditions past the limit, probed by non-membership.
    not_sets: HashSet<CondRef>,
}

/// The most members a set condition is filed under one by one before it is probed by membership instead.
pub(super) const SET_FILING_LIMIT: usize = 1024;

impl ColumnIndex {
    /// Files one condition under every key it can match at, and nowhere when it can never be true.
    #[allow(clippy::too_many_lines)]
    pub(super) fn file(&mut self, condition: &CondRef) {
        use ComparisonOperator::*;
        let value = &condition.0.value;
        match condition.0.comparison_operator {
            Eq => {
                if let Some(key) = value.equality_key() {
                    self.equal.entry(key).or_default().insert(condition.clone());
                }
            }
            Is => {
                if value.is_null() {
                    self.equal
                        .entry(Value::Null)
                        .or_default()
                        .insert(condition.clone());
                }
            }
            IsNot => {
                if value.is_null() {
                    self.unequal
                        .entry(Value::Null)
                        .or_default()
                        .insert(condition.clone());
                    self.unequal_all.insert(condition.clone());
                }
            }
            Exists => {}
            In => {
                if probed(value) {
                    self.sets.insert(condition.clone());
                } else {
                    for key in member_keys(value) {
                        self.equal.entry(key).or_default().insert(condition.clone());
                    }
                }
            }
            Neq => {
                if let Some(key) = value.equality_key() {
                    self.unequal
                        .entry(key)
                        .or_default()
                        .insert(condition.clone());
                    self.unequal_all.insert(condition.clone());
                }
            }
            NotIn => {
                if probed(value) {
                    self.not_sets.insert(condition.clone());
                } else if negation_is_satisfiable(value) {
                    for key in member_keys(value) {
                        self.unequal
                            .entry(key)
                            .or_default()
                            .insert(condition.clone());
                    }
                    self.unequal_all.insert(condition.clone());
                }
            }
            Gt | Gte => {
                if let Some(class) = class_of(value) {
                    self.above
                        .entry(class)
                        .or_default()
                        .entry(OrdValue(value.clone()))
                        .or_default()
                        .insert(condition.clone());
                }
            }
            Lt | Lte => {
                if let Some(class) = class_of(value) {
                    self.below
                        .entry(class)
                        .or_default()
                        .entry(OrdValue(value.clone()))
                        .or_default()
                        .insert(condition.clone());
                }
            }
        }
    }

    /// Remove one condition from every key it was filed under.
    pub(super) fn unfile(&mut self, condition: &CondRef) {
        use ComparisonOperator::*;
        let value = &condition.0.value;
        match condition.0.comparison_operator {
            Eq => remove_under(&mut self.equal, value.equality_key(), condition),
            Is => remove_under(&mut self.equal, Some(Value::Null), condition),
            IsNot => {
                remove_under(&mut self.unequal, Some(Value::Null), condition);
                self.unequal_all.remove(condition);
            }
            Exists => {}
            In => {
                if !self.sets.remove(condition) {
                    for key in member_keys(value) {
                        remove_under(&mut self.equal, Some(key), condition);
                    }
                }
            }
            Neq => {
                remove_under(&mut self.unequal, value.equality_key(), condition);
                self.unequal_all.remove(condition);
            }
            NotIn => {
                if !self.not_sets.remove(condition) {
                    for key in member_keys(value) {
                        remove_under(&mut self.unequal, Some(key), condition);
                    }
                    self.unequal_all.remove(condition);
                }
            }
            Gt | Gte => remove_threshold(&mut self.above, value, condition),
            Lt | Lte => remove_threshold(&mut self.below, value, condition),
        }
    }

    /// Files a set condition under one new member, the constant-time edit of a join edge gaining a value.
    pub(super) fn file_key(&mut self, condition: &CondRef, value: &Value) {
        use ComparisonOperator::*;
        if self.sets.contains(condition) || self.not_sets.contains(condition) {
            return;
        }
        let Some(key) = value.equality_key() else {
            return;
        };
        match condition.0.comparison_operator {
            In => {
                self.equal.entry(key).or_default().insert(condition.clone());
            }
            NotIn => {
                self.unequal
                    .entry(key)
                    .or_default()
                    .insert(condition.clone());
            }
            _ => {}
        }
    }

    /// Unfiles a set condition from one member it lost.
    pub(super) fn unfile_key(&mut self, condition: &CondRef, value: &Value) {
        use ComparisonOperator::*;
        if self.sets.contains(condition) || self.not_sets.contains(condition) {
            return;
        }
        match condition.0.comparison_operator {
            In => remove_under(&mut self.equal, value.equality_key(), condition),
            NotIn => remove_under(&mut self.unequal, value.equality_key(), condition),
            _ => {}
        }
    }

    /// Whether nothing is filed on the column anymore.
    pub(super) fn is_empty(&self) -> bool {
        self.equal.is_empty()
            && self.unequal_all.is_empty()
            && self.above.is_empty()
            && self.below.is_empty()
            && self.sets.is_empty()
            && self.not_sets.is_empty()
    }

    /// Appends the conditions a written value satisfies to `out`, a `NULL` matching only the null tests.
    pub(super) fn candidates(&self, value: &Value, out: &mut Vec<CondRef>) {
        use ComparisonOperator::*;
        if value.is_null() {
            if let Some(matching) = self.equal.get(&Value::Null) {
                out.extend(matching.iter().cloned());
            }
            return;
        }
        let Some(key) = value.equality_key_ref() else {
            return;
        };
        if let Some(matching) = self.equal.get(&*key) {
            out.extend(matching.iter().cloned());
        }
        for condition in &self.sets {
            if let Value::Set(set) = &condition.0.value
                && set.contains(&key)
            {
                out.push(condition.clone());
            }
        }
        for condition in &self.not_sets {
            if let Value::Set(set) = &condition.0.value
                && !set.contains(&key)
            {
                out.push(condition.clone());
            }
        }
        if !self.unequal_all.is_empty() {
            let failing = self.unequal.get(&*key);
            out.extend(
                self.unequal_all
                    .iter()
                    .filter(|condition| !failing.is_some_and(|set| set.contains(condition)))
                    .cloned(),
            );
        }
        let Some(class) = class_of(value) else {
            return;
        };
        let above = self.above.get(&class);
        let below = self.below.get(&class);
        if above.is_none() && below.is_none() {
            return;
        }
        let probe = OrdValue(value.clone());
        if let Some(thresholds) = above {
            for (threshold, conditions) in thresholds.range(..=&probe) {
                let tying = *threshold == probe;
                out.extend(
                    conditions
                        .iter()
                        .filter(|condition| !(tying && condition.0.comparison_operator == Gt))
                        .cloned(),
                );
            }
        }
        if let Some(thresholds) = below {
            for (threshold, conditions) in thresholds.range(&probe..) {
                let tying = *threshold == probe;
                out.extend(
                    conditions
                        .iter()
                        .filter(|condition| !(tying && condition.0.comparison_operator == Lt))
                        .cloned(),
                );
            }
        }
    }
}

/// Remove `condition` from the set under `key`, dropping an emptied set.
fn remove_under(
    map: &mut HashMap<Value, HashSet<CondRef>>,
    key: Option<Value>,
    condition: &CondRef,
) {
    let Some(key) = key else {
        return;
    };
    if let Some(set) = map.get_mut(&key) {
        set.remove(condition);
        if set.is_empty() {
            map.remove(&key);
        }
    }
}

/// Removes `condition` from its class's threshold map, dropping emptied entries.
fn remove_threshold(
    maps: &mut HashMap<u8, BTreeMap<OrdValue, HashSet<CondRef>>>,
    value: &Value,
    condition: &CondRef,
) {
    let Some(class) = class_of(value) else {
        return;
    };
    let Some(thresholds) = maps.get_mut(&class) else {
        return;
    };
    let key = OrdValue(value.clone());
    if let Some(set) = thresholds.get_mut(&key) {
        set.remove(condition);
        if set.is_empty() {
            thresholds.remove(&key);
        }
    }
    if thresholds.is_empty() {
        maps.remove(&class);
    }
}

/// The equality keys of an `IN` operand: its non-null items, or a shared set's members.
fn member_keys(value: &Value) -> Vec<Value> {
    match value {
        Value::List(items) => items.iter().filter_map(Value::equality_key).collect(),
        Value::Set(set) => set.members(),
        _ => Vec::new(),
    }
}

/// Whether a set operand is probed by membership because it is past [`SET_FILING_LIMIT`].
fn probed(value: &Value) -> bool {
    matches!(value, Value::Set(set) if set.len() > SET_FILING_LIMIT)
}

/// Whether a `NOT IN` operand can ever be true, which a list holding `NULL` cannot.
fn negation_is_satisfiable(value: &Value) -> bool {
    match value {
        Value::List(items) => !items.iter().any(Value::is_null),
        Value::Set(_) => true,
        _ => false,
    }
}

/// The class a value compares under in range conditions, `None` for values no range can match.
fn class_of(value: &Value) -> Option<u8> {
    match value {
        Value::Int(_) => Some(1),
        Value::Float(f) if !f.is_nan() => Some(1),
        Value::String(_) => Some(2),
        Value::Bool(_) => Some(3),
        Value::Numeric(_) => Some(1),
        Value::Timestamp(_) => Some(4),
        Value::Day(_) => Some(5),
        Value::Time(_) => Some(6),
        _ => None,
    }
}

#[cfg(test)]
#[path = "columns_tests.rs"]
mod tests;
