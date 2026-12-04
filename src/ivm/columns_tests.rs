use super::*;
use crate::model::SharedSet;

/// A handle to a set-valued condition on `team` under `operator`.
fn handle(operator: ComparisonOperator, set: &SharedSet) -> CondRef {
    CondRef(Rc::new(Condition {
        column: "team".into(),
        comparison_operator: operator,
        value: Value::Set(set.clone()),
    }))
}

/// The conditions `value` reaches, as pointers.
fn found(index: &ColumnIndex, value: i64) -> Vec<CondRef> {
    let mut out = Vec::new();
    index.candidates(&Value::from(value), &mut out);
    out
}

#[test]
fn a_small_set_is_filed_per_member_and_a_large_one_probed() {
    let small = SharedSet::new();
    for member in 1..=3_i64 {
        small.insert(&Value::from(member));
    }
    let large = SharedSet::new();
    for member in 0..=(SET_FILING_LIMIT as i64) {
        large.insert(&Value::from(member));
    }
    let mut index = ColumnIndex::default();
    let small_in = handle(ComparisonOperator::IN, &small);
    let large_in = handle(ComparisonOperator::IN, &large);
    let small_not_in = handle(ComparisonOperator::NOT_IN, &small);
    index.file(&small_in);
    index.file(&large_in);
    index.file(&small_not_in);
    assert_eq!(
        index.equal.len(),
        3,
        "the small set is filed under its members"
    );
    assert!(index.sets.contains(&large_in), "the large set is probed");
    assert!(index.unequal_all.contains(&small_not_in));
    let at_two = found(&index, 2);
    assert!(at_two.contains(&small_in) && at_two.contains(&large_in));
    assert!(
        !at_two.contains(&small_not_in),
        "2 is in the small set, so NOT IN fails"
    );
    let at_nine = found(&index, 9);
    assert!(!at_nine.contains(&small_in) && at_nine.contains(&large_in));
    assert!(at_nine.contains(&small_not_in));
    small.insert(&Value::from(9));
    index.file_key(&small_in, &Value::from(9));
    index.file_key(&small_not_in, &Value::from(9));
    let at_nine = found(&index, 9);
    assert!(at_nine.contains(&small_in), "a member gained is filed");
    assert!(
        !at_nine.contains(&small_not_in),
        "and the NOT IN fails there now"
    );
    large.remove(&Value::from(9));
    index.unfile_key(&large_in, &Value::from(9));
    assert!(
        !found(&index, 9).contains(&large_in),
        "a probed set is asked, not filed"
    );
    index.unfile(&small_in);
    index.unfile(&large_in);
    index.unfile(&small_not_in);
    assert!(index.is_empty());
}
