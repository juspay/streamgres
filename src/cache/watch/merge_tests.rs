use super::*;
use crate::model::{Numeric, Value};

/// A row holding `value`, alone in its version.
fn row(value: i64) -> RowRef {
    RowRef::new(vec![Value::Int(value)])
}

fn at(position: u128) -> Position {
    Position(position)
}

fn entered(position: u128, value: i64) -> Net {
    Net::Entered {
        at: at(position),
        new: row(value),
    }
}

fn changed(position: u128, old: i64, new: i64) -> Net {
    Net::Changed {
        at: at(position),
        old: row(old),
        new: row(new),
    }
}

fn left(position: u128, old: i64) -> Net {
    Net::Left {
        at: at(position),
        old: row(old),
    }
}

/// The net change as `(kind, at, old, new)`, to compare.
fn shape(net: Option<Net>) -> Option<(&'static str, u128, Option<i64>, Option<i64>)> {
    let value = |row: &RowRef| match row.values() {
        [Value::Int(int)] => *int,
        other => panic!("unexpected row {other:?}"),
    };
    net.map(|net| match net {
        Net::Entered { at, new } => ("entered", at.0, None, Some(value(&new))),
        Net::Changed { at, old, new } => ("changed", at.0, Some(value(&old)), Some(value(&new))),
        Net::Left { at, old } => ("left", at.0, Some(value(&old)), None),
    })
}

#[test]
fn an_entry_then_a_change_is_an_entry_of_the_newer_row_at_its_commit() {
    let net = merge(entered(1, 10), changed(2, 10, 11));
    assert_eq!(shape(net), Some(("entered", 2, None, Some(11))));
}

#[test]
fn an_entry_then_a_leave_is_nothing() {
    assert!(merge(entered(1, 10), left(2, 10)).is_none());
}

#[test]
fn two_changes_keep_the_oldest_row_and_the_newest() {
    let net = merge(changed(1, 10, 11), changed(2, 11, 12));
    assert_eq!(shape(net), Some(("changed", 2, Some(10), Some(12))));
}

#[test]
fn a_change_back_to_the_old_row_is_nothing() {
    assert!(merge(changed(1, 10, 11), changed(2, 11, 10)).is_none());
}

#[test]
fn a_change_then_a_leave_is_a_leave_of_the_oldest_row() {
    let net = merge(changed(1, 10, 11), left(2, 11));
    assert_eq!(shape(net), Some(("left", 2, Some(10), None)));
}

#[test]
fn a_leave_then_an_entry_is_a_change_or_nothing_when_the_row_is_the_same() {
    let net = merge(left(1, 10), entered(2, 11));
    assert_eq!(shape(net), Some(("changed", 2, Some(10), Some(11))));
    assert!(merge(left(1, 10), entered(2, 10)).is_none());
}

#[test]
#[should_panic(expected = "a key cannot go")]
fn an_entry_of_a_row_already_in_the_view_is_a_bug() {
    let _ = merge(entered(1, 10), entered(2, 11));
}

#[test]
fn pending_keeps_one_net_change_per_key() {
    let key = |value: i64| super::super::key::encode(&[Value::Int(value)]).expect("key");
    let mut pending = Pending::default();
    pending.add(key(1), entered(1, 10));
    pending.add(key(2), changed(1, 20, 21));
    pending.add(key(1), left(2, 10));
    pending.add(key(2), changed(3, 21, 22));
    let taken = pending.take();
    assert!(pending.is_empty());
    assert_eq!(taken.len(), 1);
    let (taken_key, net) = taken.into_iter().next().expect("one");
    assert_eq!(taken_key, key(2));
    assert_eq!(shape(Some(net)), Some(("changed", 3, Some(20), Some(22))));
}

#[test]
fn a_number_written_with_another_scale_is_a_change() {
    let number = |text: &str| RowRef::new(vec![Value::Numeric(Numeric::parse(text).expect(text))]);
    let to = |old: &str, new: &str| Net::Changed {
        at: at(1),
        old: number(old),
        new: number(new),
    };
    assert!(merge(to("1.5", "2"), to("2", "1.50")).is_some());
    assert!(merge(to("1.5", "2"), to("2", "1.5")).is_none());
}
