use std::collections::HashMap;
use streamgres::model::row::RowData;
use streamgres::model::schema::*;
use streamgres::model::value::{Value, ValueType};

/// A table's log line names its key and lists every column with its
/// type, the key first and the rest by name.
#[test]
fn a_table_displays_its_key_and_typed_columns_in_layout_order() {
    let table = DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("title", ValueType::String),
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("owner", ValueType::String),
        ],
    );
    assert_eq!(
        table.to_string(),
        "`tickets` key (id), 3 columns: id Int owner String title String"
    );
}

/// [`DbTable::new`] stamps the table name onto every column and resolves
/// columns and pkey membership by name.
#[test]
fn new_stamps_table_onto_columns_and_resolves_by_name() {
    let table = DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("status", ValueType::String),
        ],
    );
    let status = table.column("status").expect("declared");
    assert_eq!(status.table, "tickets");
    assert_eq!(status.r#type, ValueType::String);
    assert!(table.is_pkey("id"));
    assert!(!table.is_pkey("status"));
    assert!(table.column("ghost").is_none());
}

/// Declaring the same column name twice panics in [`DbTable::new`].
#[test]
#[should_panic(expected = "declared twice")]
fn duplicate_column_names_are_rejected() {
    DbTable::new(
        "t",
        ["a"],
        vec![
            DbColumn::new("a", ValueType::Int),
            DbColumn::new("a", ValueType::String),
        ],
    );
}

/// A pkey entry naming an undeclared column panics in [`DbTable::new`].
#[test]
#[should_panic(expected = "not in the column list")]
fn pkey_must_reference_a_declared_column() {
    DbTable::new("t", ["ghost"], vec![DbColumn::new("a", ValueType::Int)]);
}

/// A row image from `(column, value)` pairs.
fn row(pairs: &[(&str, Value)]) -> RowData {
    RowData::from(
        pairs
            .iter()
            .map(|(column, value)| (ColumnName::from(*column), value.clone()))
            .collect::<HashMap<ColumnName, Value>>(),
    )
}

/// A composite name is one name for its parts, never equal to a
/// column, and prints as the parts in parentheses; one part alone is
/// the column itself.
#[test]
fn a_composite_name_stands_for_its_parts() {
    let key = ColumnName::composite(["org_id", "ticket_id"]);
    assert!(key.is_composite());
    assert_eq!(key.parts().collect::<Vec<_>>(), ["org_id", "ticket_id"]);
    assert_eq!(key.to_string(), "(org_id,ticket_id)");
    assert_ne!(key, ColumnName::from("org_id"));
    assert_eq!(
        ColumnName::from(key.as_str()),
        key,
        "survives a &str round trip"
    );
    let lone = ColumnName::composite(["org_id"]);
    assert!(!lone.is_composite());
    assert_eq!(lone, ColumnName::from("org_id"));
    assert_eq!(lone.to_string(), "org_id");
}

/// A composite's value is the components as one list, each folded to
/// its equality key; a plain column's value is the column's, borrowed,
/// `NULL` included.
#[test]
fn a_composite_value_is_the_folded_components() {
    let key = ColumnName::composite(["org_id", "ticket_id"]);
    let image = row(&[
        ("org_id", Value::Float(7.0)),
        ("ticket_id", Value::Int(42)),
        ("title", Value::Null),
    ]);
    assert_eq!(
        key.of(&image).as_deref(),
        Some(&Value::List(vec![Value::Int(7), Value::Int(42)]))
    );
    assert_eq!(
        ColumnName::from("org_id").of(&image).as_deref(),
        Some(&Value::Float(7.0)),
        "a plain column is not folded: the engine folds where it compares"
    );
    assert_eq!(
        ColumnName::from("title").of(&image).as_deref(),
        Some(&Value::Null)
    );
    assert_eq!(ColumnName::from("ghost").of(&image), None);
}

/// A composite with a `NULL` or a missing component has no value at
/// all: such a key joins nothing.
#[test]
fn a_composite_with_a_null_or_missing_component_has_no_value() {
    let key = ColumnName::composite(["org_id", "ticket_id"]);
    let null_part = row(&[("org_id", Value::Int(7)), ("ticket_id", Value::Null)]);
    assert_eq!(key.of(&null_part), None);
    let missing_part = row(&[("org_id", Value::Int(7))]);
    assert_eq!(key.of(&missing_part), None);
}
