//! The net change per key across commits, so a subscriber that fell behind gets one event holding only what differs.

use std::collections::HashMap;

use super::key::Key;
use super::view::RowRef;
use crate::model::Position;

/// How one key's row differs from the last event a subscriber took, and the commit that matters for it.
#[derive(Debug, Clone)]
pub(crate) enum Net {
    Entered {
        at: Position,
        new: RowRef,
    },
    Changed {
        at: Position,
        old: RowRef,
        new: RowRef,
    },
    Left {
        at: Position,
        old: RowRef,
    },
}

impl Net {
    /// The commit where the change took effect.
    pub(crate) fn at(&self) -> Position {
        match self {
            Net::Entered { at, .. } | Net::Changed { at, .. } | Net::Left { at, .. } => *at,
        }
    }
}

/// `earlier` followed by `later` on one key, or `None` when together they change nothing.
pub(crate) fn merge(earlier: Net, later: Net) -> Option<Net> {
    assert!(earlier.at() <= later.at(), "changes merge in commit order");
    match (earlier, later) {
        // An entry moves to the newest row's commit, so one key and commit never name two different rows.
        (Net::Entered { .. }, Net::Changed { at, new, .. }) => Some(Net::Entered { at, new }),
        (Net::Entered { .. }, Net::Left { .. }) => None,
        (Net::Changed { old, .. }, Net::Changed { at, new, .. }) => changed(at, old, new),
        (Net::Changed { old, .. }, Net::Left { at, .. }) => Some(Net::Left { at, old }),
        (Net::Left { old, .. }, Net::Entered { at, new }) => changed(at, old, new),
        (earlier, later) => panic!("a key cannot go {earlier:?} then {later:?}"),
    }
}

/// A change from `old` to `new` at `at`, or `None` when the rows are the same.
fn changed(at: Position, old: RowRef, new: RowRef) -> Option<Net> {
    (!old.same(&new)).then_some(Net::Changed { at, old, new })
}

/// A subscriber's changes not taken yet, at most one per key.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    by_key: HashMap<Key, Net>,
}

impl Pending {
    /// Adds one later change of `key`.
    pub(crate) fn add(&mut self, key: Key, later: Net) {
        match self.by_key.remove(&key) {
            None => {
                self.by_key.insert(key, later);
            }
            Some(earlier) => {
                if let Some(net) = merge(earlier, later) {
                    self.by_key.insert(key, net);
                }
            }
        }
    }

    /// How many keys differ.
    pub(crate) fn len(&self) -> usize {
        self.by_key.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.by_key.is_empty()
    }

    /// Takes every change, leaving nothing pending.
    pub(crate) fn take(&mut self) -> Vec<(Key, Net)> {
        let taken: Vec<(Key, Net)> = self.by_key.drain().collect();
        assert!(self.by_key.is_empty());
        taken
    }
}

#[cfg(test)]
#[path = "merge_tests.rs"]
mod tests;
