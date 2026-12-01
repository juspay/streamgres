use super::*;
use crate::model::{DbColumn, DbTable};
use std::collections::HashMap;

/// A row on its table's layout, written from the table's plan, comes
/// out byte for byte as the same row looked up column by column:
/// every value type, text and column names that need escaping, a
/// JSON cell that is JSON and one that is not, nulls.
#[test]
fn the_plan_writes_what_the_lookup_writes() {
    use crate::model::RowData;
    use chrono::NaiveDate;
    let table = DbTable::new(
        "odd \"table\"",
        ["id", "seq"],
        vec![
            DbColumn::new("id", ValueType::String),
            DbColumn::new("seq", ValueType::Int),
            DbColumn::new("we\"ird\\name", ValueType::String),
            DbColumn::new("meta", ValueType::Json),
            DbColumn::new("broken", ValueType::Json),
            DbColumn::new("ratio", ValueType::Float),
            DbColumn::new("whole", ValueType::Float),
            DbColumn::new("nan", ValueType::Float),
            DbColumn::new("flag", ValueType::Bool),
            DbColumn::new("day", ValueType::Date),
            DbColumn::new("at", ValueType::Datetime),
            DbColumn::new("ts", ValueType::Timestamp),
            DbColumn::new("tags", ValueType::List(Box::new(ValueType::String))),
            DbColumn::new("docs", ValueType::List(Box::new(ValueType::Json))),
            DbColumn::new("gone", ValueType::String),
        ],
    );
    let day = NaiveDate::from_ymd_opt(2026, 10, 5).unwrap();
    let cells = |id: &str| -> Vec<(&'static str, Value)> {
        vec![
            ("id", Value::from(id)),
            ("seq", Value::Int(-42)),
            (
                "we\"ird\\name",
                Value::from("tab\t, quote \", é, 😀, \u{1}"),
            ),
            ("meta", Value::from(r#"{"k":[1,2],"s":"x\"y"}"#)),
            ("broken", Value::from("{not json")),
            ("ratio", Value::Float(1.5)),
            ("whole", Value::Float(3.0)),
            ("nan", Value::Float(f64::NAN)),
            ("flag", Value::Bool(true)),
            ("day", Value::Date(day)),
            (
                "at",
                Value::Datetime(day.and_hms_milli_opt(1, 2, 3, 4).unwrap()),
            ),
            ("ts", Value::Int(1_759_622_400_000)),
            ("tags", Value::List(vec![Value::from("a\"b"), Value::Null])),
            (
                "docs",
                Value::List(vec![Value::from(r#"{"n":1}"#), Value::from("x")]),
            ),
            ("gone", Value::Null),
        ]
    };
    for id in ["plain", "with \"quotes\" and \\ and \n"] {
        let by_name: HashMap<&str, Value> = cells(id).into_iter().collect();
        let layout = table.row_schema();
        let values = |schema: &crate::model::RowSchema| -> Vec<Value> {
            schema
                .names()
                .iter()
                .map(|name| by_name[name.as_str()].clone())
                .collect()
        };
        let planned = DataFrameRow::from(RowData::with_schema(layout.clone(), values(layout)));
        let copy = crate::model::RowSchema::new(layout.names().iter().cloned());
        assert!(!Arc::ptr_eq(&copy, layout));
        let looked_up = DataFrameRow::from(RowData::with_schema(copy.clone(), values(&copy)));
        let (mut fast, mut slow) = (Vec::new(), Vec::new());
        write_put(&mut fast, &table, &planned);
        write_put(&mut slow, &table, &looked_up);
        assert_eq!(
            String::from_utf8_lossy(&fast),
            String::from_utf8_lossy(&slow),
            "the plan writes the same bytes"
        );
        let written: Json = serde_json::from_slice(&fast).expect("valid JSON");
        assert_eq!(written["tableName"], "odd \"table\"");
        assert_eq!(written["value"], row_json(&planned, &table));
    }
}

/// A whole-valued float is written as an integer on both paths, a
/// fractional one as it is, and a NaN as null.
#[test]
fn whole_floats_are_written_as_integers() {
    let mut out = Vec::new();
    write_value(&mut out, &Value::Float(1.0), None);
    assert_eq!(out, b"1");
    out.clear();
    write_value(&mut out, &Value::Float(-4.0), None);
    assert_eq!(out, b"-4");
    out.clear();
    write_value(&mut out, &Value::Float(1.5), None);
    assert_eq!(out, b"1.5");
    out.clear();
    write_value(&mut out, &Value::Float(f64::NAN), None);
    assert_eq!(out, b"null");
    assert_eq!(value_json(&Value::Float(1.0), None), serde_json::json!(1));
    assert_eq!(value_json(&Value::Float(1.5), None), serde_json::json!(1.5));
    assert!(!whole(1e17), "beyond 2^53 a float is left as it is");
}

/// JSON columns are embedded, times are numbers, and the client's
/// schema filters the columns.
#[test]
fn rows_serialize_for_the_client() {
    let table = DbTable::new(
        "t",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::String),
            DbColumn::new("meta", ValueType::Json),
            DbColumn::new("at", ValueType::Timestamp),
            DbColumn::new("extra", ValueType::Int),
        ],
    );
    let row = DataFrameRow::from(HashMap::from([
        ("id".into(), Value::from("a")),
        ("meta".into(), Value::from(r#"{"k":[1,2]}"#)),
        ("at".into(), Value::Int(1_000)),
        ("extra".into(), Value::Int(7)),
    ]));
    let json = row_json(&row, &table);
    assert_eq!(json["meta"]["k"][1], 2);
    assert_eq!(json["at"], 1_000);
    assert_eq!(json["extra"], 7, "every column the row carries is written");

    let mut bytes = Vec::new();
    write_put(&mut bytes, &table, &row);
    let written: Json = serde_json::from_slice(&bytes).expect("valid JSON");
    assert_eq!(written["op"], "put");
    assert_eq!(written["tableName"], "t");
    assert_eq!(written["value"], json, "the bytes say what the tree says");
    let mut bytes = Vec::new();
    write_del(
        &mut bytes,
        "t",
        &DataFrameKey::new([("id", Value::from("a\"b"))]),
    );
    let written: Json = serde_json::from_slice(&bytes).expect("valid JSON");
    assert_eq!(written["id"]["id"], "a\"b", "keys are escaped");
}
