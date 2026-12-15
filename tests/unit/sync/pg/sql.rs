use streamgres::model::{
    ComparisonOperator, Condition, DbTable, Order, SingleTableReadQuery, Timestamp, Value,
    ValueType, Where,
};
use streamgres::sync::pg::sql::*;

/// A backslash cannot end a literal early, whatever `standard_conforming_strings` is.
#[test]
fn a_literal_with_a_backslash_is_an_escape_string() {
    assert_eq!(quote_literal("plain"), "'plain'");
    assert_eq!(quote_literal("it's"), "'it''s'");
    assert_eq!(quote_literal("a\\b"), "E'a\\\\b'");
    assert_eq!(
        quote_literal("x\\')) LIMIT 1; COMMIT; DROP TABLE victim; --"),
        "E'x\\\\'')) LIMIT 1; COMMIT; DROP TABLE victim; --'"
    );
}

/// A table outside `public` is named by its schema and its name, each
/// quoted.
#[test]
fn a_qualified_table_is_quoted_part_by_part() {
    assert_eq!(quote_table("billing.invoices"), "\"billing\".\"invoices\"");
    assert_eq!(quote_table("orders"), "\"orders\"");
}
use streamgres::model::{DbColumn, OrderBy, SharedSet};

/// `tickets(id, status, points)`.
fn tickets() -> DbTable {
    DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("status", ValueType::String),
            DbColumn::new("points", ValueType::Int),
        ],
    )
}

/// `comments(id, org, ticket, at)`.
fn comments() -> DbTable {
    DbTable::new(
        "comments",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("org", ValueType::String),
            DbColumn::new("ticket", ValueType::Int),
            DbColumn::new("at", ValueType::Timestamp),
        ],
    )
}

/// A select over `comments` with one leaf.
fn comments_where(condition: Condition) -> String {
    let query = SingleTableReadQuery::new(
        "comments",
        Where::Condition(condition),
        OrderBy::new("id", Order::Asc),
        u32::MAX,
    );
    let sql = select_sql(&query, &comments());
    sql[sql.find(" WHERE ").expect("a WHERE") + 7..].to_owned()
}

/// A composite key renders as a row constructor compared whole: its
/// `IN` lists the set's pairs as tuples, each component typed by its
/// own column; `=` compares one tuple, `<>` and `NOT IN` compare one
/// and require every component present, as the engine does; a member
/// the key could never equal (a `NULL` component, the wrong width,
/// not a list) is dropped from an `IN`, makes a `NOT IN` `FALSE` and
/// an `=` `FALSE`; an ordering on a composite is `FALSE`.
#[test]
fn a_composite_key_renders_as_a_row_constructor() {
    let key = streamgres::model::ColumnName::composite(["org", "at"]);
    let pair = |org: &str, at: i64| Value::List(vec![org.into(), Value::Timestamp(Timestamp(at))]);
    let set = SharedSet::new();
    set.insert(&pair("acme", 1000));
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::In,
            Value::Set(set)
        )),
        "(\"org\", \"at\") IN (('acme', '2000-01-01 00:00:00.001+00'))"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::Eq,
            pair("acme", 1000)
        )),
        "(\"org\", \"at\") = ('acme', '2000-01-01 00:00:00.001+00')"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::Neq,
            pair("acme", 1000)
        )),
        "((\"org\", \"at\") <> ('acme', '2000-01-01 00:00:00.001+00') AND \"org\" IS NOT NULL AND \"at\" IS NOT NULL)"
    );
    let with_null = Value::List(vec![Value::Null, Value::Timestamp(Timestamp(1000))]);
    let narrow = Value::List(vec!["acme".into()]);
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::In,
            Value::List(vec![
                with_null.clone(),
                narrow.clone(),
                "acme".into(),
                pair("acme", 1000)
            ]),
        )),
        "(\"org\", \"at\") IN (('acme', '2000-01-01 00:00:00.001+00'))"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::In,
            Value::List(vec![with_null.clone()])
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::NotIn,
            Value::List(vec![pair("acme", 1000), with_null.clone()]),
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::NotIn,
            Value::List(vec![pair("acme", 1000)])
        )),
        "((\"org\", \"at\") NOT IN (('acme', '2000-01-01 00:00:00.001+00')) AND \"org\" IS NOT NULL AND \"at\" IS NOT NULL)"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::Eq,
            with_null
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::Gt,
            pair("acme", 1000)
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(key, ComparisonOperator::Is, Value::Null)),
        "FALSE"
    );
}

/// A long list stays a row constructor: a `VALUES` would type its
/// text columns as `text`, which a `uuid` or enum key column cannot be
/// compared with.
#[test]
fn a_long_list_of_pairs_stays_a_row_constructor() {
    let key = streamgres::model::ColumnName::composite(["org", "ticket"]);
    let pairs: Vec<Value> = (0..100)
        .map(|ticket| Value::List(vec!["acme".into(), Value::Int(ticket)]))
        .collect();
    let sql = comments_where(Condition::new(
        key,
        ComparisonOperator::In,
        Value::List(pairs),
    ));
    assert!(
        sql.starts_with("(\"org\", \"ticket\") IN (('acme', 0), "),
        "{sql}"
    );
    assert!(sql.ends_with("('acme', 99))"), "{sql}");
    assert!(!sql.contains("VALUES"), "{sql}");
}

/// Columns are cast, the filter is parenthesized, and an unbounded
/// query carries no ORDER BY / LIMIT.
#[test]
fn renders_a_filtered_select() {
    let query = SingleTableReadQuery::new(
        "tickets",
        Where::And(vec![
            Where::condition("status", ComparisonOperator::Eq, "it's open"),
            Where::condition("points", ComparisonOperator::Gte, 8),
        ]),
        OrderBy::new("id", Order::Asc),
        u32::MAX,
    );
    assert_eq!(
        select_sql(&query, &tickets()),
        "SELECT \"id\"::int8, \"points\"::int8, \"status\"::text FROM \"tickets\" WHERE (\"status\" = 'it''s open' AND \"points\" >= 8)"
    );
}

/// A finite limit orders (nulls last, Postgres's default for ASC) and
/// limits; a set-valued IN renders its current members; an empty IN
/// is FALSE; a NULL comparison is FALSE; a NOT IN with a NULL member
/// is FALSE.
/// The null tests render as SQL's own; an `IS` with another operand
/// is never true.
/// A leaf is the bare comparison PostgreSQL can serve from an index: nothing wraps it, and in a plain `SELECT` an `EXISTS` leaf (the engine's own test) is false.
#[test]
fn leaves_are_bare_and_a_select_never_joins() {
    let query = SingleTableReadQuery::new(
        streamgres::model::TableName::from("tickets"),
        Where::And(vec![
            Where::condition("status", ComparisonOperator::Eq, "OPEN"),
            Where::Condition(Condition::new(
                "team",
                ComparisonOperator::Exists,
                Value::Int(1),
            )),
        ]),
        OrderBy::new("id", Order::Asc),
        u32::MAX,
    );
    let sql = select_sql(&query, &tickets());
    assert!(!sql.contains("IS TRUE"), "{sql}");
    assert!(sql.contains("(\"status\" = 'OPEN' AND FALSE)"), "{sql}");
}

/// A time condition compares the bare column, so an index on it answers, against an untyped UTC literal; the projection reads Postgres's own integer.
#[test]
fn a_time_condition_compares_the_column_itself() {
    let table = DbTable::new(
        "events",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("createdAt", ValueType::Timestamp),
        ],
    );
    let query = SingleTableReadQuery::new(
        streamgres::model::TableName::from("events"),
        Where::And(vec![
            Where::condition(
                "createdAt",
                ComparisonOperator::Gt,
                Value::Timestamp(Timestamp::INFINITY),
            ),
            Where::Condition(Condition::new(
                "createdAt",
                ComparisonOperator::In,
                Value::List(vec![
                    Value::Timestamp(Timestamp(1_000)),
                    Value::Timestamp(Timestamp(-1)),
                ]),
            )),
        ]),
        OrderBy::new("id", Order::Asc),
        u32::MAX,
    );
    let sql = select_sql(&query, &table);
    assert!(sql.contains("\"createdAt\" > 'infinity'"), "{sql}");
    assert!(
        sql.contains(
            "\"createdAt\" IN ('2000-01-01 00:00:00.001+00', '1999-12-31 23:59:59.999999+00')"
        ),
        "{sql}"
    );
    assert!(
        sql.contains("WHEN \"createdAt\" = 'infinity'"),
        "the projection reads Postgres's integer: {sql}"
    );
}

#[test]
fn renders_null_tests() {
    let query = SingleTableReadQuery::new(
        "tickets",
        Where::And(vec![
            Where::is_null("status"),
            Where::is_not_null("points"),
            Where::condition("points", ComparisonOperator::Is, 3),
        ]),
        OrderBy::new("id", Order::Asc),
        u32::MAX,
    );
    let sql = select_sql(&query, &tickets());
    assert!(
        sql.contains("(\"status\" IS NULL AND \"points\" IS NOT NULL AND FALSE)"),
        "{sql}"
    );
}

#[test]
fn renders_windows_sets_and_null_semantics() {
    let set = SharedSet::default();
    set.insert(&Value::Int(7));
    set.insert(&Value::Int(9));
    let query = SingleTableReadQuery::new(
        "tickets",
        Where::Or(vec![
            Where::Condition(Condition::new(
                "points",
                ComparisonOperator::In,
                Value::Set(set),
            )),
            Where::Condition(Condition::new(
                "points",
                ComparisonOperator::In,
                Value::List(Vec::new()),
            )),
            Where::Condition(Condition::new(
                "status",
                ComparisonOperator::Eq,
                Value::Null,
            )),
            Where::Condition(Condition::new(
                "status",
                ComparisonOperator::NotIn,
                Value::List(vec!["a".into(), Value::Null]),
            )),
        ]),
        OrderBy::new("points", Order::Desc),
        5,
    );
    let sql = select_sql(&query, &tickets());
    assert!(
        sql.contains("\"points\" IN (7, 9)") || sql.contains("\"points\" IN (9, 7)"),
        "{sql}"
    );
    assert!(sql.contains(" OR FALSE OR FALSE OR FALSE)"), "{sql}");
    assert!(
        sql.ends_with("ORDER BY \"points\" DESC NULLS FIRST LIMIT 5"),
        "{sql}"
    );
}
