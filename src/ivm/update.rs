//! What an engine emits: one delta per row with every audience it applies to, so a step costs the rows touched and never the number of subscribers.

use std::collections::HashMap;
use std::sync::Arc;

use crate::model::{DataFrameKey, DataFrameOperation, DataFrameRow, SubId, TableName};

/// A node of a subscription's join tree as its path from the root, kept inline in eight bytes.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub struct QueryPart {
    len: u8,
    path: [u8; QueryPart::MAX_DEPTH],
}

impl QueryPart {
    /// The deepest a tree may nest.
    pub const MAX_DEPTH: usize = 7;

    /// The root part.
    pub fn main() -> Self {
        QueryPart::default()
    }

    /// The root's `index`-th join.
    #[cfg(feature = "internals")]
    pub fn join(index: usize) -> Self {
        QueryPart::main().child(index)
    }

    /// The part at `path`, `None` when deeper than [`QueryPart::MAX_DEPTH`] or a step is past 255.
    pub fn try_new(path: &[usize]) -> Option<Self> {
        if path.len() > Self::MAX_DEPTH {
            return None;
        }
        let mut part = QueryPart::default();
        for (slot, &step) in part.path.iter_mut().zip(path) {
            *slot = u8::try_from(step).ok()?;
        }
        part.len = path.len() as u8;
        Some(part)
    }

    /// The part at `path`, panicking on a path the translation would have refused.
    #[cfg(feature = "internals")]
    pub fn new(path: &[usize]) -> Self {
        Self::try_new(path).expect("a query part within the engine's depth and width")
    }

    /// The join positions from the root.
    pub fn path(&self) -> &[u8] {
        &self.path[..self.len as usize]
    }

    /// Whether this is the root.
    #[cfg(feature = "internals")]
    pub fn is_main(&self) -> bool {
        self.len == 0
    }

    /// The join index of a first-level part.
    #[cfg(feature = "internals")]
    pub fn join_index(&self) -> Option<usize> {
        (self.len == 1).then_some(self.path[0] as usize)
    }

    /// The `index`-th child of this part.
    pub(crate) fn child(&self, index: usize) -> Self {
        let mut child = *self;
        assert!(
            (child.len as usize) < Self::MAX_DEPTH,
            "a query tree nests deeper than {} joins",
            Self::MAX_DEPTH
        );
        child.path[child.len as usize] = u8::try_from(index).expect("a node has at most 256 joins");
        child.len += 1;
        child
    }
}

impl std::hash::Hash for QueryPart {
    /// The whole path as one integer.
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        let mut bytes = [0u8; 8];
        bytes[0] = self.len;
        bytes[1..].copy_from_slice(&self.path);
        state.write_u64(u64::from_le_bytes(bytes));
    }
}

impl std::fmt::Debug for QueryPart {
    /// `QueryPart([1, 0])`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "QueryPart({:?})", self.path())
    }
}

/// One subscription's part an operation applies to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Target {
    pub sub: SubId,
    pub part: QueryPart,
}

/// The subscriptions one operation applies to: one, or a shared tree's list costing one pointer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subs {
    One(SubId),
    Many(Arc<[SubId]>),
}

impl Subs {
    /// The subscriptions of `list`: the one, or the shared list.
    pub fn of(list: &[SubId]) -> Self {
        match list {
            [only] => Subs::One(*only),
            _ => Subs::Many(Arc::from(list)),
        }
    }

    /// Every subscription, in the list's order.
    pub fn iter(&self) -> impl Iterator<Item = SubId> + '_ {
        let (one, many): (Option<SubId>, &[SubId]) = match self {
            Subs::One(sub) => (Some(*sub), &[]),
            Subs::Many(list) => (None, list),
        };
        one.into_iter().chain(many.iter().copied())
    }

    /// How many subscriptions.
    #[cfg(feature = "internals")]
    pub fn len(&self) -> usize {
        match self {
            Subs::One(_) => 1,
            Subs::Many(list) => list.len(),
        }
    }

    /// Whether there is none.
    #[cfg(feature = "internals")]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// What tells two audiences of one step apart.
    fn identity(&self) -> (u8, u64) {
        match self {
            Subs::One(sub) => (0, sub.0),
            Subs::Many(list) => (1, list.as_ptr() as usize as u64),
        }
    }
}

/// One part of one tree with all its subscribers, or a single-table subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Audience {
    pub part: QueryPart,
    pub subs: Subs,
}

/// One delta: the operation, its table and every audience it applies to.
#[derive(Debug, Clone, PartialEq)]
pub struct Delta {
    pub table: TableName,
    pub op: DataFrameOperation,
    pub audiences: Vec<Audience>,
}

impl Delta {
    /// Every subscription and part the delta applies to, flattened.
    pub fn targets(&self) -> impl Iterator<Item = Target> + '_ {
        self.audiences.iter().flat_map(|audience| {
            audience.subs.iter().map(move |sub| Target {
                sub,
                part: audience.part,
            })
        })
    }

    /// How many (subscription, part) pairs the delta applies to.
    #[cfg(feature = "internals")]
    pub fn target_count(&self) -> usize {
        self.audiences
            .iter()
            .map(|audience| audience.subs.len())
            .sum()
    }
}

/// One per-audience operation before folding.
pub(crate) struct Raw {
    pub table: TableName,
    pub audience: Audience,
    pub op: DataFrameOperation,
}

/// Where one audience stands on one row within a step: leaving, entering, or admitted and evicted.
#[derive(Default, Clone, Copy)]
struct Standing {
    leaving: bool,
    entering: bool,
    evicted: bool,
}

/// How many audiences are scanned before they are indexed.
const SCAN: usize = 16;

/// One row's operations within a step, each audience in first-appearance order.
struct Folded {
    table: TableName,
    key: DataFrameKey,
    leaving: Option<DataFrameRow>,
    entering: Option<DataFrameRow>,
    evicted: Option<DataFrameRow>,
    audiences: Vec<(Audience, Standing)>,
    index: HashMap<(QueryPart, (u8, u64)), usize>,
}

impl Folded {
    /// The position of `audience` among the row's, added when new.
    fn position(&mut self, audience: Audience) -> usize {
        let identity = (audience.part, audience.subs.identity());
        if self.audiences.len() < SCAN {
            if let Some(found) = self
                .audiences
                .iter()
                .position(|(known, _)| (known.part, known.subs.identity()) == identity)
            {
                return found;
            }
        } else {
            if self.index.is_empty() {
                self.index = self
                    .audiences
                    .iter()
                    .enumerate()
                    .map(|(at, (known, _))| ((known.part, known.subs.identity()), at))
                    .collect();
            }
            if let Some(&found) = self.index.get(&identity) {
                return found;
            }
            self.index.insert(identity, self.audiences.len());
        }
        self.audiences.push((audience, Standing::default()));
        self.audiences.len() - 1
    }

    /// Sort one operation of `audience` into its slot.
    fn fold(&mut self, audience: Audience, op: DataFrameOperation) {
        let at = self.position(audience);
        let standing = &mut self.audiences[at].1;
        match op {
            DataFrameOperation::Delete(_, image) if standing.entering => {
                standing.evicted = true;
                debug_assert!(
                    self.evicted.as_ref().is_none_or(|held| *held == image),
                    "one step gives every holder of a row the same image"
                );
                self.evicted.get_or_insert(image);
            }
            DataFrameOperation::Delete(_, image) => {
                standing.leaving = true;
                debug_assert!(
                    self.leaving.as_ref().is_none_or(|held| *held == image),
                    "one step gives every holder of a row the same image"
                );
                self.leaving.get_or_insert(image);
            }
            DataFrameOperation::Add(_, image) => {
                standing.leaving = false;
                standing.evicted = false;
                standing.entering = true;
                self.entering = Some(image);
            }
        }
    }

    /// The row's deltas, in the order they apply.
    fn into_deltas(self, out: &mut Vec<Delta>) {
        let Folded {
            table,
            key,
            leaving,
            entering,
            evicted,
            audiences,
            ..
        } = self;
        let mut left = Vec::new();
        let mut entered = Vec::new();
        let mut gone = Vec::new();
        for (audience, standing) in audiences {
            if standing.leaving {
                left.push(audience.clone());
            }
            if standing.evicted {
                gone.push(audience.clone());
            }
            if standing.entering {
                entered.push(audience);
            }
        }
        if let Some(image) = leaving.filter(|_| !left.is_empty()) {
            out.push(Delta {
                table: table.clone(),
                op: DataFrameOperation::Delete(key.clone(), image),
                audiences: left,
            });
        }
        if let Some(image) = entering.filter(|_| !entered.is_empty()) {
            out.push(Delta {
                table: table.clone(),
                op: DataFrameOperation::Add(key.clone(), image),
                audiences: entered,
            });
        }
        if let Some(image) = evicted.filter(|_| !gone.is_empty()) {
            out.push(Delta {
                table,
                op: DataFrameOperation::Delete(key, image),
                audiences: gone,
            });
        }
    }
}

/// How many rows are scanned before they are indexed, since most steps touch a handful.
const SCAN_ROWS: usize = 8;

/// Folds one step's operations per row, in first-appearance order.
pub(crate) fn fold(raw: Vec<Raw>) -> Vec<Delta> {
    let mut folded: Vec<Folded> = Vec::new();
    let mut index: HashMap<(TableName, DataFrameKey), usize> = HashMap::new();
    for Raw {
        table,
        audience,
        op,
    } in raw
    {
        let known = if folded.len() < SCAN_ROWS {
            folded
                .iter()
                .position(|row| row.key == *op.key() && row.table == table)
        } else {
            if index.is_empty() {
                index = folded
                    .iter()
                    .enumerate()
                    .map(|(at, row)| ((row.table.clone(), row.key.clone()), at))
                    .collect();
            }
            index.get(&(table.clone(), op.key().clone())).copied()
        };
        let slot = match known {
            Some(slot) => slot,
            None => {
                if folded.len() >= SCAN_ROWS {
                    index.insert((table.clone(), op.key().clone()), folded.len());
                }
                folded.push(Folded {
                    table,
                    key: op.key().clone(),
                    leaving: None,
                    entering: None,
                    evicted: None,
                    audiences: Vec::new(),
                    index: HashMap::new(),
                });
                folded.len() - 1
            }
        };
        folded[slot].fold(audience, op);
    }
    let mut out = Vec::with_capacity(folded.len());
    for row in folded {
        row.into_deltas(&mut out);
    }
    out
}

#[cfg(test)]
#[path = "update_tests.rs"]
mod tests;
