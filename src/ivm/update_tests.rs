use super::*;
use crate::model::Value;

/// A row image with one `v` column.
fn image(v: i64) -> DataFrameRow {
    DataFrameRow::new([("v", Value::Int(v))])
}

/// The key of row `id`.
fn key(id: i64) -> DataFrameKey {
    DataFrameKey::new([("id", Value::Int(id))])
}

/// A raw operation of subscription `sub` (root part).
fn raw(sub: u64, op: DataFrameOperation) -> Raw {
    Raw {
        table: TableName::from("t"),
        audience: Audience {
            part: QueryPart::main(),
            subs: Subs::One(SubId(sub)),
        },
        op,
    }
}

/// The subscriptions a delta applies to.
fn subs_of(delta: &Delta) -> Vec<u64> {
    delta.targets().map(|target| target.sub.0).collect()
}

/// Two subscriptions holding one row: an in-place change (the pair
/// for each) becomes one `Add` naming both; a third subscription that
/// lost the row is one `Delete`, first.
#[test]
fn folds_per_row() {
    let out = fold(vec![
        raw(10, DataFrameOperation::Delete(key(1), image(1))),
        raw(10, DataFrameOperation::Add(key(1), image(2))),
        raw(11, DataFrameOperation::Delete(key(1), image(1))),
        raw(11, DataFrameOperation::Add(key(1), image(2))),
        raw(12, DataFrameOperation::Delete(key(1), image(1))),
    ]);
    assert_eq!(out.len(), 2, "{out:?}");
    assert!(matches!(&out[0].op, DataFrameOperation::Delete(_, img) if *img == image(1)));
    assert_eq!(subs_of(&out[0]), vec![12]);
    assert!(matches!(&out[1].op, DataFrameOperation::Add(_, img) if *img == image(2)));
    assert_eq!(subs_of(&out[1]), vec![10, 11]);
}

/// A row admitted and evicted within one step keeps its `Add` before its
/// `Delete`, and rows keep their first-appearance order.
#[test]
fn keeps_admit_then_evict_and_row_order() {
    let out = fold(vec![
        raw(10, DataFrameOperation::Add(key(5), image(5))),
        raw(10, DataFrameOperation::Add(key(9), image(9))),
        raw(10, DataFrameOperation::Delete(key(9), image(9))),
    ]);
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].op.key(), &key(5));
    assert!(matches!(out[1].op, DataFrameOperation::Add(..)));
    assert!(matches!(out[2].op, DataFrameOperation::Delete(..)));
    assert_eq!(out[2].op.key(), &key(9));
}

/// A tree's subscribers travel as one shared list: one audience, one
/// delta, however many they are, and the list is the tree's own.
#[test]
fn a_shared_list_is_one_audience() {
    let subscribers: Vec<SubId> = (0..1000).map(SubId).collect();
    let shared = Subs::of(&subscribers);
    let part = QueryPart::join(0);
    let operation = |op| Raw {
        table: TableName::from("t"),
        audience: Audience {
            part,
            subs: shared.clone(),
        },
        op,
    };
    let out = fold(vec![
        operation(DataFrameOperation::Delete(key(1), image(1))),
        operation(DataFrameOperation::Add(key(1), image(2))),
    ]);
    assert_eq!(out.len(), 1, "the in-place change is one Add");
    assert_eq!(out[0].audiences.len(), 1);
    assert_eq!(out[0].target_count(), 1000);
    let (Subs::Many(sent), Subs::Many(own)) = (&out[0].audiences[0].subs, &shared) else {
        panic!("a shared list");
    };
    assert!(Arc::ptr_eq(sent, own), "not copied");
    assert_eq!(Subs::of(&subscribers[..1]), Subs::One(SubId(0)));
}

/// Many distinct audiences on one row (a public row under a thousand
/// readers' own trees) fold through the index, each standing on its
/// own.
#[test]
fn many_audiences_on_one_row_keep_their_own_standing() {
    let mut ops = Vec::new();
    for sub in 0..200u64 {
        ops.push(raw(sub, DataFrameOperation::Delete(key(1), image(1))));
    }
    for sub in 0..100u64 {
        ops.push(raw(sub, DataFrameOperation::Add(key(1), image(2))));
    }
    let out = fold(ops);
    assert_eq!(out.len(), 2);
    assert_eq!(subs_of(&out[0]), (100..200).collect::<Vec<_>>());
    assert_eq!(subs_of(&out[1]), (0..100).collect::<Vec<_>>());
}
