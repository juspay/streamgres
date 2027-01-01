//! What a subscriber receives: the view once as a snapshot, then only the rows that differ, each with the commit it is current as of.

use std::fmt;
use std::sync::Arc;

use super::key::Key;
use super::merge::Net;
use super::view::View;
use crate::cache::rows::{self, CachedColumn, Column, Row, Rows};
use crate::model::{self, Value};

/// A commit of the source, ordered as the source orders them; opaque, but stable enough to store.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position(u128);

impl Position {
    /// The position as 16 bytes, which [`Position::from_bytes`] reads back.
    pub fn to_bytes(self) -> [u8; 16] {
        self.0.to_be_bytes()
    }

    /// The position [`Position::to_bytes`] wrote.
    pub fn from_bytes(bytes: [u8; 16]) -> Position {
        Position(u128::from_be_bytes(bytes))
    }

    pub(crate) fn of(position: model::Position) -> Position {
        Position(position.0)
    }
}

impl fmt::Display for Position {
    /// The WAL location Postgres would show for the commit, such as `0/1A2B3C`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match u64::try_from(self.0) {
            Ok(lsn) => write!(f, "{}", crate::sync::pg::lsn::Lsn(lsn)),
            Err(_) => write!(f, "{:X}", self.0),
        }
    }
}

impl fmt::Debug for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Position({self})")
    }
}

/// Why an event was sent: the source committed, or the view was loaded again after the engine restarted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Cause {
    Commit,
    Resync,
}

/// One row of an event, each cell in Postgres's binary format.
#[derive(Debug, Clone)]
pub struct OwnedRow {
    rows: Arc<Rows>,
    index: usize,
}

impl OwnedRow {
    fn new(rows: Arc<Rows>, index: usize) -> OwnedRow {
        assert!(index < rows.len(), "a row of the event's rows");
        OwnedRow { rows, index }
    }

    /// The row, to read its cells.
    pub fn row(&self) -> Row<'_> {
        self.rows
            .row(self.index)
            .expect("the index was checked when the row was made")
    }

    /// The value of column `column` in Postgres's binary format, `None` for `NULL` or a column the row lacks.
    pub fn bytes(&self, column: usize) -> Option<&[u8]> {
        self.row().bytes(column)
    }

    /// The columns, in the statement's order.
    pub fn columns(&self) -> &[Column] {
        self.rows.columns()
    }

    /// The rows this one shares a buffer with, and its index among them; for the Diesel adapter.
    #[cfg_attr(not(feature = "diesel"), allow(dead_code))]
    pub(crate) fn parts(&self) -> (&Rows, usize) {
        (&self.rows, self.index)
    }
}

/// How one row of the view differs from the last event: it entered, changed or left the view, which says nothing of why.
#[derive(Debug, Clone)]
pub enum Change<R = OwnedRow> {
    Entered {
        key: Key,
        at: Position,
        row: R,
    },
    Changed {
        key: Key,
        at: Position,
        old: R,
        new: R,
    },
    Left {
        key: Key,
        at: Position,
        old: R,
    },
}

impl<R> Change<R> {
    /// The row's identity in the view.
    pub fn key(&self) -> &Key {
        match self {
            Change::Entered { key, .. }
            | Change::Changed { key, .. }
            | Change::Left { key, .. } => key,
        }
    }

    /// The commit this change is current as of, at or after the one that made it; across replicas, skip a change not newer than the last applied for its key.
    pub fn at(&self) -> Position {
        match self {
            Change::Entered { at, .. } | Change::Changed { at, .. } | Change::Left { at, .. } => {
                *at
            }
        }
    }

    /// The change with its rows read as `T`, failing on the first that does not read.
    fn try_map<T>(self, read: &dyn Fn(R) -> Result<T, String>) -> Result<Change<T>, String> {
        Ok(match self {
            Change::Entered { key, at, row } => Change::Entered {
                key,
                at,
                row: read(row)?,
            },
            Change::Changed { key, at, old, new } => Change::Changed {
                key,
                at,
                old: read(old)?,
                new: read(new)?,
            },
            Change::Left { key, at, old } => Change::Left {
                key,
                at,
                old: read(old)?,
            },
        })
    }
}

/// One delivery to a subscriber: the whole view first, then the rows that differ since the event before.
#[derive(Debug, Clone)]
pub struct Event<R = OwnedRow> {
    snapshot: bool,
    from: Position,
    to: Position,
    txns: u64,
    cause: Cause,
    changes: Vec<Change<R>>,
}

impl<R> Event<R> {
    /// Whether this is the first event, holding every row of the view as entered.
    pub fn is_snapshot(&self) -> bool {
        self.snapshot
    }

    /// The position of the event before, which this event continues from; a snapshot's own position.
    pub fn from(&self) -> Position {
        self.from
    }

    /// The commit the view is exact at after this event.
    pub fn to(&self) -> Position {
        self.to
    }

    /// How many times the view changed since the event before; more than one when they were merged, and commits the engine applied together count once.
    pub fn txns(&self) -> u64 {
        self.txns
    }

    pub fn cause(&self) -> Cause {
        self.cause
    }

    /// The changes, in no promised order except a snapshot's, which is the query's.
    pub fn changes(&self) -> &[Change<R>] {
        &self.changes
    }

    pub fn len(&self) -> usize {
        self.changes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    /// The event with its rows read as `T`, failing on the first row that does not read.
    pub(crate) fn try_map<T>(
        self,
        read: &dyn Fn(R) -> Result<T, String>,
    ) -> Result<Event<T>, String> {
        let changes = self
            .changes
            .into_iter()
            .map(|change| change.try_map(read))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Event {
            snapshot: self.snapshot,
            from: self.from,
            to: self.to,
            txns: self.txns,
            cause: self.cause,
            changes,
        })
    }
}

impl<R> IntoIterator for Event<R> {
    type Item = Change<R>;
    type IntoIter = std::vec::IntoIter<Change<R>>;
    fn into_iter(self) -> Self::IntoIter {
        self.changes.into_iter()
    }
}

impl<'a, R> IntoIterator for &'a Event<R> {
    type Item = &'a Change<R>;
    type IntoIter = std::slice::Iter<'a, Change<R>>;
    fn into_iter(self) -> Self::IntoIter {
        self.changes.iter()
    }
}

/// The first event of a subscriber: every row of `view` entered at `at`.
pub(crate) fn snapshot(view: &View, at: model::Position) -> Result<Event, String> {
    let nets = view
        .ordered()
        .map(|(key, new)| (key, Net::Entered { at, new }))
        .collect();
    let changes = encode(&view.columns, nets)?;
    let at = Position::of(at);
    Ok(Event {
        snapshot: true,
        from: at,
        to: at,
        txns: 0,
        cause: Cause::Commit,
        changes,
    })
}

/// What a subscriber's pending changes deliver as one event.
pub(crate) struct Delivery {
    pub from: model::Position,
    pub to: model::Position,
    pub txns: u64,
    pub resync: bool,
    pub columns: Arc<[CachedColumn]>,
    pub changes: Vec<(Key, Net)>,
}

/// The event `delivery` stands for, its rows encoded off the engine thread.
pub(crate) fn changes(delivery: Delivery) -> Result<Event, String> {
    assert!(delivery.from <= delivery.to, "an event moves forward");
    let changes = encode(&delivery.columns, delivery.changes)?;
    Ok(Event {
        snapshot: false,
        from: Position::of(delivery.from),
        to: Position::of(delivery.to),
        txns: delivery.txns,
        cause: if delivery.resync {
            Cause::Resync
        } else {
            Cause::Commit
        },
        changes,
    })
}

/// Encodes every row the changes carry into one buffer they share.
fn encode(columns: &Arc<[CachedColumn]>, nets: Vec<(Key, Net)>) -> Result<Vec<Change>, String> {
    let mut values: Vec<Box<[Value]>> = Vec::with_capacity(nets.len());
    for (_, net) in &nets {
        match net {
            Net::Entered { new, .. } => values.push(new.values().into()),
            Net::Changed { old, new, .. } => {
                values.push(old.values().into());
                values.push(new.values().into());
            }
            Net::Left { old, .. } => values.push(old.values().into()),
        }
    }
    let rows = Arc::new(rows::encode_values(columns.clone(), values).map_err(|r| r.to_string())?);
    let mut next = 0;
    let mut take = || {
        next += 1;
        OwnedRow::new(rows.clone(), next - 1)
    };
    let changes = nets
        .into_iter()
        .map(|(key, net)| match net {
            Net::Entered { at, .. } => Change::Entered {
                key,
                at: Position::of(at),
                row: take(),
            },
            Net::Changed { at, .. } => Change::Changed {
                key,
                at: Position::of(at),
                old: take(),
                new: take(),
            },
            Net::Left { at, .. } => Change::Left {
                key,
                at: Position::of(at),
                old: take(),
            },
        })
        .collect();
    Ok(changes)
}
