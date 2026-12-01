use super::*;
use crate::model::{Catalog, DbColumn, ValueType};

#[test]
fn fanout_is_stopped_before_a_cartesian_product_is_built() {
    let catalog = Catalog::new(vec![
        DbTable::new("a", ["id"], vec![DbColumn::new("id", ValueType::Int)]),
        DbTable::new(
            "b",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::Int),
                DbColumn::new("a_id", ValueType::Int),
            ],
        ),
        DbTable::new(
            "c",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::Int),
                DbColumn::new("a_id", ValueType::Int),
            ],
        ),
    ]);
    let select = crate::parser::parse_select(
        "SELECT a.id FROM a JOIN b ON b.a_id = a.id JOIN c ON c.a_id = a.id",
        &[],
        &catalog,
    )
    .unwrap();
    let row = |id, parent| {
        Arc::new(DataFrameRow::from(HashMap::from([
            ("id".into(), Value::Int(id)),
            ("a_id".into(), Value::Int(parent)),
        ])))
    };
    let snapshot = vec![
        vec![row(1, 0)],
        (0..1000).map(|n| row(n, 1)).collect(),
        (0..1000).map(|n| row(n, 1)).collect(),
    ];
    let tables: Vec<_> = select
        .nodes
        .iter()
        .map(|node| catalog.table(node.table.as_str()).unwrap())
        .collect();
    let answer = compose(snapshot, &select, &tables, 4096, 20);
    assert!(matches!(answer, Err(Error::JoinBudget)));
}
