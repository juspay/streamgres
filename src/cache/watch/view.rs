//! One exact version of a watched query's rows by key, and the changes to the next, paying in full only for the rows the engine replaced.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::ops::Range;
use std::sync::Arc;

use super::key::{Key, KeyRule};
use super::merge::Net;
use crate::cache::rows::CachedColumn;
use crate::compose::{Joined, Order, value_bytes};
use crate::model::{ColumnName, DbTable, Position, Value};
use crate::parser::Select;

/// One row of a view, its values shared between versions rather than copied.
#[derive(Debug, Clone)]
pub(crate) struct RowRef(Arc<[Value]>);

impl RowRef {
    pub(crate) fn new(values: impl Into<Arc<[Value]>>) -> RowRef {
        RowRef(values.into())
    }

    /// The row's values in the statement's column order.
    pub(crate) fn values(&self) -> &[Value] {
        &self.0
    }

    /// Whether a read would return the same bytes for both rows.
    pub(crate) fn same(&self, other: &RowRef) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || all_alike(&self.0, &other.0)
    }
}

fn all_alike(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| alike(a, b))
}

/// Whether two values are written the same, which is stricter than SQL's equality: `1.5` equals `1.50`, and `0` equals `-0`.
fn alike(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Numeric(a), Value::Numeric(b)) => a == b && a.to_string() == b.to_string(),
        (Value::Float(a), Value::Float(b)) => {
            a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan())
        }
        (Value::List(a), Value::List(b)) => all_alike(a, b),
        _ => a == b,
    }
}

/// One row of a view's window: its key, its values, and what it weighs.
#[derive(Debug, Clone)]
struct Held {
    key: Key,
    row: RowRef,
    bytes: usize,
}

/// How a statement's joined rows become a view: its columns, order, window and keys, and the view's byte budget.
pub(crate) struct Shape<'a> {
    pub columns: Arc<[CachedColumn]>,
    pub select: &'a Select,
    pub projected: &'a [(usize, ColumnName)],
    pub rule: &'a KeyRule,
    pub tables: &'a [&'a DbTable],
    pub max_bytes: usize,
}

/// A map keyed by fingerprints, which are hashes already.
type ByPrint = HashMap<u64, usize, BuildHasherDefault<Unhashed>>;

/// A watched query's rows at one position, in the statement's order, and the window it returns by key.
#[derive(Debug, Clone)]
pub(crate) struct View {
    pub columns: Arc<[CachedColumn]>,
    /// Every joined row of the statement in its order; holding them keeps their allocations, and so their identity, alive.
    ordered: Arc<[Joined]>,
    window: Range<usize>,
    /// The rows of `window`, in order.
    rows: Box<[Held]>,
    /// Each row's fingerprint, to its place in `ordered`; on a collision the first row keeps the place and the others take the slow path.
    by_print: ByPrint,
    bytes: usize,
}

/// The next version's rows in order, each with its place in the last version if it is the same joined row.
struct Ordered {
    rows: Vec<Joined>,
    was: Vec<Option<usize>>,
    prints: Vec<u64>,
}

impl View {
    /// A view of no rows and no columns, the one a first view is told apart from.
    pub(crate) fn empty() -> View {
        View {
            columns: Arc::from(Vec::new()),
            ordered: Arc::from(Vec::new()),
            window: 0..0,
            rows: Box::default(),
            by_print: ByPrint::default(),
            bytes: 0,
        }
    }

    /// How many rows the view returns.
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    /// What the view weighs in the memory budget.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Every returned row with its key, in the statement's order.
    pub(crate) fn ordered(&self) -> impl Iterator<Item = (Key, RowRef)> + '_ {
        self.rows
            .iter()
            .map(|held| (held.key.clone(), held.row.clone()))
    }

    /// The view of the joined rows `joined`, in any order, under `shape`, and what changed from this view to it at `at`.
    pub(crate) fn next(
        &self,
        shape: &Shape<'_>,
        joined: Vec<Joined>,
        at: Position,
    ) -> Result<(View, Vec<(Key, Net)>), String> {
        let order = Order::of(shape.select, shape.tables);
        let ordered = self.order(&order, joined);
        let window = crate::compose::window(ordered.rows.len(), shape.select);
        let mut matched = vec![false; self.rows.len()];
        let mut rows = Vec::with_capacity(window.len());
        let mut fresh = Vec::new();
        let mut bytes = crate::compose::ordered_bytes(&ordered.rows)
            .saturating_add(ordered.rows.len() * std::mem::size_of::<(u64, usize)>());
        for place in window.clone() {
            let held = match ordered.was[place].filter(|was| self.window.contains(was)) {
                Some(was) => {
                    matched[was - self.window.start] = true;
                    self.rows[was - self.window.start].clone()
                }
                None => {
                    fresh.push(rows.len());
                    held(shape, &ordered.rows[place])?
                }
            };
            bytes = bytes.saturating_add(held.bytes);
            if bytes > shape.max_bytes {
                return Err("the watched view exceeds its byte budget".to_owned());
            }
            rows.push(held);
        }
        let mut by_print =
            ByPrint::with_capacity_and_hasher(ordered.rows.len(), BuildHasherDefault::default());
        for (place, print) in ordered.prints.iter().enumerate() {
            by_print.entry(*print).or_insert(place);
        }
        let next = View {
            columns: shape.columns.clone(),
            ordered: ordered.rows.into(),
            window,
            rows: rows.into_boxed_slice(),
            by_print,
            bytes,
        };
        let changes = self.changes(&next, &fresh, &matched, at)?;
        Ok((next, changes))
    }

    /// The view of a count's one row, unless the statement's `window` skips it, and what changed from this view to it at `at`.
    pub(crate) fn counted(
        &self,
        columns: Arc<[CachedColumn]>,
        values: Box<[Value]>,
        window: Range<usize>,
        at: Position,
    ) -> Result<(View, Vec<(Key, Net)>), String> {
        assert!(window.end <= 1, "a count has one row");
        let count = Held {
            key: Key::constant(),
            bytes: values.iter().map(value_bytes).sum(),
            row: RowRef::new(values),
        };
        let rows: Box<[Held]> = window.clone().map(|_| count.clone()).collect();
        let fresh: Vec<usize> = (0..rows.len()).collect();
        let next = View {
            columns,
            ordered: Arc::from(Vec::new()),
            window,
            bytes: rows.iter().map(|held| held.bytes).sum(),
            rows,
            by_print: ByPrint::default(),
        };
        let matched = vec![false; self.rows.len()];
        let changes = self.changes(&next, &fresh, &matched, at)?;
        Ok((next, changes))
    }

    /// `joined` in the statement's order: rows of this view keep their order, and only the others are sorted and placed among them.
    fn order(&self, order: &Order<'_>, joined: Vec<Joined>) -> Ordered {
        let mut slots: Vec<Option<usize>> = vec![None; self.ordered.len()];
        let mut fresh = Vec::new();
        let prints: Vec<u64> = joined.iter().map(fingerprint).collect();
        for (at, row) in joined.iter().enumerate() {
            match self.place_of(prints[at], row) {
                Some(was) if slots[was].is_none() => slots[was] = Some(at),
                _ => fresh.push(at),
            }
        }
        let kept: Vec<usize> = slots.iter().flatten().copied().collect();
        order.sort(&joined, &mut fresh);
        let mut places = Vec::with_capacity(joined.len());
        let mut from = 0;
        for &row in &fresh {
            let before =
                kept[from..].partition_point(|&old| order.cmp(&joined[old], &joined[row]).is_lt());
            places.extend_from_slice(&kept[from..from + before]);
            places.push(row);
            from += before;
        }
        places.extend_from_slice(&kept[from..]);
        assert_eq!(places.len(), joined.len(), "each row is placed once");
        let mut was_of: Vec<Option<usize>> = vec![None; joined.len()];
        for (was, at) in slots.iter().enumerate() {
            if let Some(at) = at {
                was_of[*at] = Some(was);
            }
        }
        let mut joined: Vec<Option<Joined>> = joined.into_iter().map(Some).collect();
        Ordered {
            was: places.iter().map(|&at| was_of[at]).collect(),
            prints: places.iter().map(|&at| prints[at]).collect(),
            rows: places
                .iter()
                .map(|&at| joined[at].take().expect("each row is placed once"))
                .collect(),
        }
    }

    /// The place in this view of the same joined row as `row`, found by its fingerprint `print`.
    fn place_of(&self, print: u64, row: &Joined) -> Option<usize> {
        let &place = self.by_print.get(&print)?;
        identical(&self.ordered[place], row).then_some(place)
    }

    /// The changes to `next`: its `fresh` rows matched by key against this view's rows no reused row `matched`.
    fn changes(
        &self,
        next: &View,
        fresh: &[usize],
        matched: &[bool],
        at: Position,
    ) -> Result<Vec<(Key, Net)>, String> {
        let mut gone: HashMap<&Key, usize> = self
            .rows
            .iter()
            .enumerate()
            .filter(|(place, _)| !matched[*place])
            .map(|(place, held)| (&held.key, place))
            .collect();
        let mut changes = Vec::with_capacity(fresh.len() + gone.len());
        for &place in fresh {
            let held = &next.rows[place];
            match gone.remove(&held.key) {
                None => {
                    let new = held.row.clone();
                    changes.push((held.key.clone(), Net::Entered { at, new }));
                }
                Some(old) => {
                    let old = &self.rows[old].row;
                    if !old.same(&held.row) {
                        let (old, new) = (old.clone(), held.row.clone());
                        changes.push((held.key.clone(), Net::Changed { at, old, new }));
                    }
                }
            }
        }
        for (key, place) in gone {
            let old = self.rows[place].row.clone();
            changes.push((key.clone(), Net::Left { at, old }));
        }
        next.check_keys()?;
        assert!(changes.len() <= self.len() + next.len());
        Ok(changes)
    }

    /// Refuses two rows under one key, which the key rule never makes; walking every key, it runs in debug builds only.
    fn check_keys(&self) -> Result<(), String> {
        if cfg!(debug_assertions) {
            let mut seen = std::collections::HashSet::with_capacity(self.rows.len());
            if let Some(held) = self.rows.iter().find(|held| !seen.insert(&held.key)) {
                return Err(format!("two rows of the view share the key {}", held.key));
            }
        }
        Ok(())
    }
}

/// A row the last view did not return, projected and keyed.
fn held(shape: &Shape<'_>, row: &Joined) -> Result<Held, String> {
    let values: Box<[Value]> = shape
        .projected
        .iter()
        .map(|(node, name)| {
            row.get(*node)
                .and_then(Option::as_ref)
                .and_then(|row| row.data.get(name))
                .cloned()
                .unwrap_or(Value::Null)
        })
        .collect();
    let key = shape.rule.key_of(row, shape.tables)?;
    let bytes = values
        .iter()
        .map(value_bytes)
        .fold(std::mem::size_of::<Held>(), usize::saturating_add)
        .saturating_add(key.as_bytes().len());
    Ok(Held {
        key,
        row: RowRef::new(values),
        bytes,
    })
}

/// Whether two joined rows are the same table rows, by allocation: the engine replaces a changed row, never edits it.
fn identical(a: &Joined, b: &Joined) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(a, b)| match (a, b) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        })
}

/// A hash of a joined row's allocations, to find it again in the next version.
fn fingerprint(row: &Joined) -> u64 {
    let mut hasher = rustc_hash::FxHasher::default();
    for table_row in row.iter() {
        hasher.write_usize(table_row.as_ref().map_or(0, |row| Arc::as_ptr(row).addr()));
    }
    // Fx leaves its entropy in the high bits, which a map's buckets do not read; folding them down spreads the rows.
    let hash = hasher.finish();
    hash ^ (hash >> 32)
}

/// A hasher that passes a fingerprint through, since it is a hash already.
#[derive(Default)]
struct Unhashed(u64);

impl Hasher for Unhashed {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("only fingerprints are hashed");
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

#[cfg(test)]
#[path = "view_tests.rs"]
mod tests;
