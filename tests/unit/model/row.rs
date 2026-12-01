use std::collections::HashMap;
use streamgres::model::row::*;
use streamgres::model::schema::ColumnName;
use streamgres::model::value::Value;

/// A row built from a map and one built over a shared schema read
/// the same, compare equal, and hold every column once.
#[test]
fn a_row_reads_as_a_map_whatever_its_schema() {
    let schema = RowSchema::new(["id", "name", "points"].map(ColumnName::from));
    let shared = RowData::with_schema(
        schema.clone(),
        vec![Value::Int(1), Value::from("a"), Value::Int(3)],
    );
    let mapped = RowData::from(HashMap::from([
        (ColumnName::from("points"), Value::Int(3)),
        (ColumnName::from("id"), Value::Int(1)),
        (ColumnName::from("name"), Value::from("a")),
    ]));
    assert_eq!(shared, mapped);
    assert_eq!(shared.get("name"), Some(&Value::from("a")));
    assert_eq!(
        shared.get(&ColumnName::from("points")),
        Some(&Value::Int(3))
    );
    assert_eq!(shared["id"], Value::Int(1));
    assert!(shared.get("missing").is_none());
    assert_eq!(shared.len(), 3);
    assert_eq!(
        mapped.keys().map(ColumnName::as_str).collect::<Vec<_>>(),
        ["id", "name", "points"]
    );
    let short = RowData::with_schema(schema, vec![Value::Int(2)]);
    assert_eq!(
        short.get("points"),
        Some(&Value::Null),
        "missing trailing values are NULL"
    );
    assert_ne!(short, shared);
}
