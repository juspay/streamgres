use std::sync::Arc;

use super::*;
use crate::model::{DbColumn, DbTable, ValueType};

/// A `ddlUpdate` as the trigger writes it, cut down to the fields read.
fn message(previous: &str, after: &str) -> DdlMessage {
    DdlMessage::parse(&format!(
        r#"{{"type": "ddlUpdate", "version": 1, "event": {{"tag": "ALTER TABLE"}},
                 "context": {{"query": "alter table"}},
                 "previousSchema": {{"tables": [{previous}], "indexes": []}},
                 "schema": {{"tables": [{after}], "indexes": []}}}}"#
    ))
    .expect("a message")
}

/// One table of the payload.
fn published(name: &str, columns: &[(&str, &str, Option<&str>)], key: &[&str]) -> String {
    let columns: Vec<String> = columns
        .iter()
        .map(|(column, data_type, dflt)| {
            format!(
                r#""{column}": {{"pos": 1, "dataType": "{data_type}", "pgTypeClass": "b", "typeOID": 1, "notNull": false, "dflt": {}}}"#,
                dflt.map_or("null".to_owned(), |text| format!("\"{}\"", text.replace('"', "\\\"")))
            )
        })
        .collect();
    let key: Vec<String> = key.iter().map(|k| format!("\"{k}\"")).collect();
    format!(
        r#"{{"oid": 1, "schema": "public", "name": "{name}", "columns": {{{}}}, "primaryKey": [{}], "publications": {{}}}}"#,
        columns.join(", "),
        key.join(", ")
    )
}

/// The catalog before the migration: tickets(id, status).
fn catalog() -> Catalog {
    Catalog::new(vec![DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("status", ValueType::String),
        ],
    )])
}

const TICKETS: &[(&str, &str, Option<&str>)] = &[("id", "int8", None), ("status", "text", None)];

/// The defaults PostgreSQL writes: a constant is read in the column's
/// type, no default is `NULL`, an expression is unknown.
#[test]
fn defaults_are_read_when_constant() {
    let text = |t: &str| parse_default(Some(t), &ValueType::String);
    assert_eq!(text("'PENDING'::text"), Some(Value::from("PENDING")));
    assert_eq!(
        text("'it''s'::character varying"),
        Some(Value::from("it's"))
    );
    assert_eq!(text("'x'"), Some(Value::from("x")));
    assert_eq!(parse_default(None, &ValueType::String), Some(Value::Null));
    assert_eq!(
        parse_default(Some("NULL::text"), &ValueType::Int),
        Some(Value::Null)
    );
    assert_eq!(
        parse_default(Some("false"), &ValueType::Bool),
        Some(Value::Bool(false))
    );
    assert_eq!(
        parse_default(Some("0"), &ValueType::Int),
        Some(Value::Int(0))
    );
    assert_eq!(
        parse_default(Some("'42'::bigint"), &ValueType::Int),
        Some(Value::Int(42))
    );
    assert_eq!(
        parse_default(Some("(-1)"), &ValueType::Int),
        Some(Value::Int(-1))
    );
    assert_eq!(
        parse_default(Some("1.5"), &ValueType::Float),
        Some(Value::Float(1.5))
    );
    assert_eq!(
        parse_default(Some("'{\"b\": 1, \"a\": [1.50]}'::jsonb"), &ValueType::Json),
        Some(Value::from("{\"a\": [1.5], \"b\": 1}")),
        "a JSON default in the standard form"
    );
    assert_eq!(
        parse_default(
            Some("'{a,b}'::text[]"),
            &ValueType::List(Box::new(ValueType::String))
        ),
        Some(Value::List(vec![Value::from("a"), Value::from("b")]))
    );
    assert_eq!(
        parse_default(
            Some("'2026-01-02 03:04:05+00'::timestamp with time zone"),
            &ValueType::Timestamp
        ),
        Some(Value::Int(
            text::epoch_millis("2026-01-02 03:04:05+00").unwrap()
        ))
    );
    for expression in [
        "now()",
        "CURRENT_TIMESTAMP",
        "(gen_random_uuid())::text",
        "nextval('t_id_seq'::regclass)",
        "(1 + 2)",
        "'x'::text || 'y'",
    ] {
        assert_eq!(
            parse_default(Some(expression), &ValueType::String),
            None,
            "{expression}"
        );
    }
    assert_eq!(
        parse_default(Some("'abc'"), &ValueType::Int),
        None,
        "not a number"
    );
}

/// Published types map as the startup catalog maps them.
#[test]
fn published_types_map_like_the_catalog() {
    let column = |data_type: &str, class: &str| PublishedColumn {
        data_type: data_type.to_owned(),
        pg_type_class: Some(class.to_owned()),
        dflt: None,
    };
    assert_eq!(column_type(&column("int8", "b")), Some(ValueType::Int));
    assert_eq!(
        column_type(&column("timestamptz", "b")),
        Some(ValueType::Timestamp)
    );
    assert_eq!(column_type(&column("jsonb", "b")), Some(ValueType::Json));
    assert_eq!(
        column_type(&column("TicketStatus", "e")),
        Some(ValueType::String)
    );
    assert_eq!(
        column_type(&column("text[]", "b")),
        Some(ValueType::List(Box::new(ValueType::String)))
    );
    assert_eq!(column_type(&column("bytea", "b")), None);
}

/// A column added with a constant default, a table added, both
/// together; the rest of the schema unchanged is nothing.
#[test]
fn additions_are_absorbed() {
    let wider = published(
        "tickets",
        &[
            ("id", "int8", None),
            ("status", "text", None),
            ("owner", "text", Some("'nobody'::text")),
        ],
        &["id"],
    );
    let classified = classify(
        &catalog(),
        &["public".into()],
        &message(&published("tickets", TICKETS, &["id"]), &wider),
    )
    .unwrap();
    let changes = &classified.changes;
    assert_eq!(changes.len(), 1);
    let SchemaChange::ColumnAdded {
        table,
        column,
        value,
        schema,
    } = &changes[0]
    else {
        panic!("{changes:?}");
    };
    assert_eq!(table.as_str(), "tickets");
    assert_eq!(column.name.as_str(), "owner");
    assert_eq!(*value, Value::from("nobody"));
    assert_eq!(
        schema
            .names()
            .iter()
            .map(|c| c.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "owner", "status"],
        "the layout with the column in it"
    );
    let next = &classified.catalog;
    assert!(next.table("tickets").unwrap().column("owner").is_some());
    assert!(
        Arc::ptr_eq(schema, next.table("tickets").unwrap().row_schema()),
        "the change carries the layout the new catalog's rows share"
    );

    let users = published(
        "users",
        &[("id", "text", None), ("name", "text", None)],
        &["id"],
    );
    let both = format!("{wider}, {users}");
    let classified = classify(
        &catalog(),
        &["public".into()],
        &message(&published("tickets", TICKETS, &["id"]), &both),
    )
    .unwrap();
    assert_eq!(classified.changes.len(), 2);
    assert!(
        matches!(&classified.changes[1], SchemaChange::TableAdded { table } if table.name.as_str() == "users")
    );
    assert_eq!(classified.catalog.tables().count(), 2);

    let same = message(
        &published("tickets", TICKETS, &["id"]),
        &published("tickets", TICKETS, &["id"]),
    );
    assert!(
        classify(&catalog(), &["public".into()], &same)
            .unwrap()
            .changes
            .is_empty()
    );
    let elsewhere = message("", &published("users", &[("id", "text", None)], &["id"]));
    assert!(
        classify(&catalog(), &["other".into()], &elsewhere)
            .unwrap()
            .changes
            .is_empty(),
        "a schema not served is not looked at"
    );
    let keyless = message("", &published("notes", &[("id", "text", None)], &[]));
    assert!(
        classify(&catalog(), &["public".into()], &keyless)
            .unwrap()
            .changes
            .is_empty()
    );
}

/// Everything else stops the server, with the reason.
#[test]
fn other_changes_are_refused_by_name() {
    let before = published("tickets", TICKETS, &["id"]);
    let cases: Vec<(&str, String)> = vec![
        (
            "removed or renamed",
            published("tickets", &[("id", "int8", None)], &["id"]),
        ),
        (
            "removed or renamed",
            published(
                "tickets",
                &[("id", "int8", None), ("state", "text", None)],
                &["id"],
            ),
        ),
        (
            "changed type",
            published(
                "tickets",
                &[("id", "int8", None), ("status", "jsonb", None)],
                &["id"],
            ),
        ),
        ("primary key", published("tickets", TICKETS, &["status"])),
        (
            "expression default",
            published(
                "tickets",
                &[
                    ("id", "int8", None),
                    ("status", "text", None),
                    ("at", "timestamptz", Some("now()")),
                ],
                &["id"],
            ),
        ),
    ];
    for (expected, after) in cases {
        let error =
            classify(&catalog(), &["public".into()], &message(&before, &after)).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
    let dropped = message(&before, "");
    let error = classify(&catalog(), &["public".into()], &dropped).unwrap_err();
    assert!(
        error.contains("`tickets` was removed or renamed"),
        "{error}"
    );
    let retyped_within_kind = published(
        "tickets",
        &[("id", "int4", None), ("status", "varchar", None)],
        &["id"],
    );
    assert!(
        classify(
            &catalog(),
            &["public".into()],
            &message(&before, &retyped_within_kind)
        )
        .unwrap()
        .changes
        .is_empty()
    );
}

/// A start message and a message without a schema mean nothing.
#[test]
fn only_updates_count() {
    let start = DdlMessage::parse(r#"{"type": "ddlStart", "version": 1, "event": {"tag": "ALTER TABLE"}, "context": {"query": "x"}, "previousSchema": null, "schema": {"tables": [], "indexes": []}}"#).unwrap();
    assert!(!start.is_update());
    assert_eq!(start.tag(), "ALTER TABLE");
    let update = message("", "");
    assert!(update.is_update());
}
