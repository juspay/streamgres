use super::*;
use crate::model::{DbColumn, DbTable, ValueType};
#[test]
fn distinct_values_share_one_compiled_shape_and_keep_distinct_answers() {
    let catalog = Arc::new(Catalog::new(vec![DbTable::new(
        "t",
        ["id"],
        vec![DbColumn::new("id", ValueType::Int).with_type_oid(20)],
    )]));
    let version = CatalogVersion::of(&catalog);
    let memo = ParseMemo::new();
    for id in 0i64..100 {
        let binds = [Bind {
            type_oid: 20,
            bytes: Some(id.to_be_bytes().to_vec()),
        }];
        let select = memo
            .get_or_parse("SELECT id FROM t WHERE id = $1", &binds, &version, &catalog)
            .unwrap();
        assert!(format!("{:?}", select.query.main_table.filter).contains(&format!("Int({id})")));
    }
    let shapes: usize = memo
        .shapes
        .iter()
        .map(|shard| shard.read().unwrap().buckets.len())
        .sum();
    assert_eq!(shapes, 1);
}
#[test]
fn memo_budgets_are_enforced_before_retaining_an_entry() {
    let mut memo: Memo<u64, u64> = Memo::default();
    for id in 0..1000 {
        memo.insert(id, id, id, BYTES_PER_SHARD / 10);
        assert!(memo.bytes <= BYTES_PER_SHARD);
    }
    memo.insert(2000, 2000, 2000, BYTES_PER_SHARD + 1);
    assert!(memo.get(2000, |_| true).is_none());
}
