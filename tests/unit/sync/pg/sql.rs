use streamgres::model::{
    Catalog, ComparisonOperator, Condition, DbTable, MultiTableReadQuery, Order,
    SingleTableReadQuery, Value, ValueType, Where,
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
use streamgres::model::{DbColumn, Join, OrderBy, SharedSet};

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
        OrderBy::new("id", Order::ASC),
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
    let pair = |org: &str, at: i64| Value::List(vec![org.into(), Value::Int(at)]);
    let set = SharedSet::new();
    set.insert(&pair("acme", 1000));
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::IN,
            Value::Set(set)
        )),
        "(\"org\", \"at\") IN (('acme', (TIMESTAMP 'epoch' + 1000 * INTERVAL '1 millisecond')))"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::EQ,
            pair("acme", 1000)
        )),
        "(\"org\", \"at\") = ('acme', (TIMESTAMP 'epoch' + 1000 * INTERVAL '1 millisecond'))"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::NEQ,
            pair("acme", 1000)
        )),
        "((\"org\", \"at\") <> ('acme', (TIMESTAMP 'epoch' + 1000 * INTERVAL '1 millisecond')) AND \"org\" IS NOT NULL AND \"at\" IS NOT NULL)"
    );
    let with_null = Value::List(vec![Value::Null, Value::Int(1000)]);
    let narrow = Value::List(vec!["acme".into()]);
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::IN,
            Value::List(vec![
                with_null.clone(),
                narrow.clone(),
                "acme".into(),
                pair("acme", 1000)
            ]),
        )),
        "(\"org\", \"at\") IN (('acme', (TIMESTAMP 'epoch' + 1000 * INTERVAL '1 millisecond')))"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::IN,
            Value::List(vec![with_null.clone()])
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::NOT_IN,
            Value::List(vec![pair("acme", 1000), with_null.clone()]),
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::NOT_IN,
            Value::List(vec![pair("acme", 1000)])
        )),
        "((\"org\", \"at\") NOT IN (('acme', (TIMESTAMP 'epoch' + 1000 * INTERVAL '1 millisecond'))) AND \"org\" IS NOT NULL AND \"at\" IS NOT NULL)"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::EQ,
            with_null
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(
            key.clone(),
            ComparisonOperator::GT,
            pair("acme", 1000)
        )),
        "FALSE"
    );
    assert_eq!(
        comments_where(Condition::new(key, ComparisonOperator::IS, Value::Null)),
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
        ComparisonOperator::IN,
        Value::List(pairs),
    ));
    assert!(
        sql.starts_with("(\"org\", \"ticket\") IN (('acme', 0), "),
        "{sql}"
    );
    assert!(sql.ends_with("('acme', 99))"), "{sql}");
    assert!(!sql.contains("VALUES"), "{sql}");
}

/// An `EXISTS` leaf on a composite key, the leaf the parser writes for
/// a compound `whereExists`, counts through the edge's semi-join like
/// a plain one: the same SQL as the unnamed edge, conjoined once.
#[test]
fn an_exists_leaf_on_a_composite_key_counts_its_semi_join() {
    let catalog = Catalog::new([tickets(), comments()]);
    let node = |table: &str, filter: Where| {
        SingleTableReadQuery::new(table, filter, OrderBy::new("id", Order::ASC), u32::MAX)
    };
    let key = streamgres::model::ColumnName::composite(["points", "id"]);
    let query = MultiTableReadQuery::new(
        node(
            "tickets",
            Where::AND(vec![
                Where::condition("status", ComparisonOperator::EQ, "OPEN"),
                Where::exists(key.clone(), 0),
            ]),
        ),
        vec![Join::inner(
            MultiTableReadQuery::single(node("comments", Where::AND(Vec::new()))),
            key,
            streamgres::model::ColumnName::composite(["ticket", "org"]),
        )],
    );
    let count = count_sql(&query, &catalog, 50).expect("known");
    assert_eq!(
        count,
        "SELECT count(*) FROM (SELECT 1 FROM \"tickets\" AS t0 WHERE (t0.\"status\" = 'OPEN' AND \
             EXISTS (SELECT 1 FROM \"comments\" AS t1 WHERE (t1.\"ticket\" = t0.\"points\" AND t1.\"org\" = t0.\"id\" AND TRUE))\
             ) LIMIT 50) AS capped"
    );
}

/// Keys of different widths, which only a caller of the model API can
/// build, join nothing rather than silently joining on a prefix.
#[test]
fn a_semi_join_on_keys_of_different_widths_is_false() {
    let catalog = Catalog::new([tickets(), comments()]);
    let node = |table: &str, filter: Where| {
        SingleTableReadQuery::new(table, filter, OrderBy::new("id", Order::ASC), u32::MAX)
    };
    let query = MultiTableReadQuery::new(
        node("tickets", Where::AND(Vec::new())),
        vec![Join::inner(
            MultiTableReadQuery::single(node("comments", Where::AND(Vec::new()))),
            streamgres::model::ColumnName::composite(["points", "id"]),
            "ticket",
        )],
    );
    let count = count_sql(&query, &catalog, 50).expect("known");
    assert_eq!(
        count,
        "SELECT count(*) FROM (SELECT 1 FROM \"tickets\" AS t0 WHERE (TRUE AND FALSE) LIMIT 50) AS capped"
    );
}

/// A count joins a composite key column by column in its semi-join,
/// the spelling PostgreSQL gives a row comparison itself.
#[test]
fn a_count_joins_a_composite_key_column_by_column() {
    let catalog = Catalog::new([tickets(), comments()]);
    let node = |table: &str, filter: Where| {
        SingleTableReadQuery::new(table, filter, OrderBy::new("id", Order::ASC), u32::MAX)
    };
    let query = MultiTableReadQuery::new(
        node(
            "tickets",
            Where::condition("status", ComparisonOperator::EQ, "OPEN"),
        ),
        vec![Join::inner(
            MultiTableReadQuery::single(node("comments", Where::AND(Vec::new()))),
            streamgres::model::ColumnName::composite(["points", "id"]),
            streamgres::model::ColumnName::composite(["ticket", "org"]),
        )],
    );
    let count = count_sql(&query, &catalog, 50).expect("known");
    assert_eq!(
        count,
        "SELECT count(*) FROM (SELECT 1 FROM \"tickets\" AS t0 WHERE (t0.\"status\" = 'OPEN' AND \
             EXISTS (SELECT 1 FROM \"comments\" AS t1 WHERE (t1.\"ticket\" = t0.\"points\" AND t1.\"org\" = t0.\"id\" AND TRUE))\
             ) LIMIT 50) AS capped"
    );
}

/// Columns are cast, the filter is parenthesized, and an unbounded
/// query carries no ORDER BY / LIMIT.
#[test]
fn renders_a_filtered_select() {
    let query = SingleTableReadQuery::new(
        "tickets",
        Where::AND(vec![
            Where::condition("status", ComparisonOperator::EQ, "it's open"),
            Where::condition("points", ComparisonOperator::GTE, 8),
        ]),
        OrderBy::new("id", Order::ASC),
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
/// A leaf is the bare comparison PostgreSQL can serve from an index:
/// nothing wraps it, and in a plain `SELECT` an `EXISTS` leaf (the
/// engine's own test) is false; a count of a node alone, its
/// `EXISTS` leaves taken as true beforehand, is the bare filter.
#[test]
fn leaves_are_bare_and_a_select_never_joins() {
    let query = SingleTableReadQuery::new(
        streamgres::model::TableName::from("tickets"),
        Where::AND(vec![
            Where::condition("status", ComparisonOperator::EQ, "OPEN"),
            Where::Condition(Condition::new(
                "team",
                ComparisonOperator::EXISTS,
                Value::Int(1),
            )),
        ]),
        OrderBy::new("id", Order::ASC),
        u32::MAX,
    );
    let sql = select_sql(&query, &tickets());
    assert!(!sql.contains("IS TRUE"), "{sql}");
    assert!(sql.contains("(\"status\" = 'OPEN' AND FALSE)"), "{sql}");
    let alone = SingleTableReadQuery {
        filter: query
            .filter
            .assuming_true(&|leaf| leaf.comparison_operator == ComparisonOperator::EXISTS),
        ..query
    };
    let catalog = Catalog::new([tickets()]);
    let count = count_sql(&MultiTableReadQuery::single(alone), &catalog, 100).expect("known");
    assert_eq!(
        count,
        "SELECT count(*) FROM (SELECT 1 FROM \"tickets\" AS t0 WHERE (t0.\"status\" = 'OPEN') LIMIT 100) AS capped"
    );
}

/// A count of a tree joins its inner edges: an `EXISTS` leaf is the
/// correlated `EXISTS` on the sub it names, where the leaf stands (an
/// `OR` branch here), the sub's own leaves nested the same way, an
/// inner edge no leaf names conjoined, a LEFT edge left out, each
/// node under an alias of its own so two nodes on one table stay
/// apart; a table the catalog lacks is the error.
#[test]
fn a_count_joins_the_tree_through_its_exists() {
    let members = DbTable::new(
        "members",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("teamId", ValueType::Int),
            DbColumn::new("userId", ValueType::String),
        ],
    );
    let teams = DbTable::new(
        "teams",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("name", ValueType::String),
        ],
    );
    let ticket_teams = DbTable::new(
        "ticket_teams",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("ticketId", ValueType::Int),
            DbColumn::new("teamId", ValueType::Int),
        ],
    );
    let catalog = Catalog::new([tickets(), teams.clone(), members, ticket_teams]);
    let node = |table: &str, filter: Where| {
        SingleTableReadQuery::new(table, filter, OrderBy::new("id", Order::ASC), u32::MAX)
    };
    let my_teams = MultiTableReadQuery::new(
        node("teams", Where::exists("id", 0)),
        vec![Join::inner(
            MultiTableReadQuery::single(node(
                "members",
                Where::condition("userId", ComparisonOperator::EQ, "me"),
            )),
            "id",
            "teamId",
        )],
    );
    let query = MultiTableReadQuery::new(
        node(
            "tickets",
            Where::OR(vec![
                Where::condition("status", ComparisonOperator::EQ, "OPEN"),
                Where::exists("id", 1),
            ]),
        ),
        vec![
            Join::left(
                MultiTableReadQuery::single(node("teams", Where::AND(Vec::new()))),
                "id",
                "id",
            ),
            Join::inner(
                MultiTableReadQuery::single(node(
                    "ticket_teams",
                    Where::condition("teamId", ComparisonOperator::GT, 0),
                )),
                "id",
                "ticketId",
            ),
            Join::inner(my_teams, "id", "id"),
        ],
    );
    let count = count_sql(&query, &catalog, 50).expect("known");
    assert_eq!(
        count,
        "SELECT count(*) FROM (SELECT 1 FROM \"tickets\" AS t0 WHERE (\
             (t0.\"status\" = 'OPEN' OR \
             EXISTS (SELECT 1 FROM \"teams\" AS t1 WHERE (t1.\"id\" = t0.\"id\" AND \
             EXISTS (SELECT 1 FROM \"members\" AS t2 WHERE (t2.\"teamId\" = t1.\"id\" AND t2.\"userId\" = 'me'))))) AND \
             EXISTS (SELECT 1 FROM \"ticket_teams\" AS t3 WHERE (t3.\"ticketId\" = t0.\"id\" AND t3.\"teamId\" > 0))\
             ) LIMIT 50) AS capped"
    );
    let unknown = MultiTableReadQuery::new(
        node("tickets", Where::exists("id", 0)),
        vec![Join::inner(
            MultiTableReadQuery::single(node("nowhere", Where::AND(Vec::new()))),
            "id",
            "ticketId",
        )],
    );
    assert_eq!(
        count_sql(&unknown, &catalog, 50).expect_err("unknown table"),
        "table `nowhere` is not in the catalog"
    );
}

/// A time condition compares the bare column against the timestamp
/// the millisecond literal names, so an index on the column answers
/// it; the projection still returns milliseconds.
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
        Where::AND(vec![
            Where::condition("createdAt", ComparisonOperator::GT, 1_750_000_000_000i64),
            Where::Condition(Condition::new(
                "createdAt",
                ComparisonOperator::IN,
                Value::List(vec![Value::Int(1_000), Value::Float(2_000.0)]),
            )),
        ]),
        OrderBy::new("id", Order::ASC),
        u32::MAX,
    );
    let sql = select_sql(&query, &table);
    assert!(
        sql.contains(
            "\"createdAt\" > (TIMESTAMP 'epoch' + 1750000000000 * INTERVAL '1 millisecond')"
        ),
        "{sql}"
    );
    assert!(
        sql.contains("\"createdAt\" IN ((TIMESTAMP 'epoch' + 1000 * INTERVAL '1 millisecond'), (TIMESTAMP 'epoch' + 2000 * INTERVAL '1 millisecond'))"),
        "{sql}"
    );
    assert!(
        sql.contains("floor(extract(epoch from \"createdAt\") * 1000)::int8"),
        "the projection still reads milliseconds: {sql}"
    );
}

#[test]
fn renders_null_tests() {
    let query = SingleTableReadQuery::new(
        "tickets",
        Where::AND(vec![
            Where::is_null("status"),
            Where::is_not_null("points"),
            Where::condition("points", ComparisonOperator::IS, 3),
        ]),
        OrderBy::new("id", Order::ASC),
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
        Where::OR(vec![
            Where::Condition(Condition::new(
                "points",
                ComparisonOperator::IN,
                Value::Set(set),
            )),
            Where::Condition(Condition::new(
                "points",
                ComparisonOperator::IN,
                Value::List(Vec::new()),
            )),
            Where::Condition(Condition::new(
                "status",
                ComparisonOperator::EQ,
                Value::Null,
            )),
            Where::Condition(Condition::new(
                "status",
                ComparisonOperator::NOT_IN,
                Value::List(vec!["a".into(), Value::Null]),
            )),
        ]),
        OrderBy::new("points", Order::DESC),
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

/// A JSON column is compared as `jsonb` with the literal cast to it,
/// in a condition, in a list and in a count, so neither a `json`
/// column (which has no equality) nor a text literal (which is not
/// JSON) makes Postgres refuse the statement.
#[test]
fn a_json_column_is_compared_as_jsonb() {
    let values = DbTable::new(
        "form_entity_values",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::String),
            DbColumn::new("fieldId", ValueType::String),
            DbColumn::new("actualFieldValue", ValueType::Json),
        ],
    );
    let query = SingleTableReadQuery::new(
        "form_entity_values",
        Where::AND(vec![
            Where::condition("fieldId", ComparisonOperator::EQ, "f1"),
            Where::OR(vec![
                Where::condition("actualFieldValue", ComparisonOperator::EQ, "\"high\""),
                Where::condition(
                    "actualFieldValue",
                    ComparisonOperator::IN,
                    Value::List(vec![Value::from("5"), Value::from("true")]),
                ),
            ]),
        ]),
        OrderBy::new("id", streamgres::model::Order::ASC),
        u32::MAX,
    );
    let sql = select_sql(&query, &values);
    assert!(
        sql.contains("\"actualFieldValue\"::jsonb = '\"high\"'::jsonb"),
        "{sql}"
    );
    assert!(
        sql.contains("\"actualFieldValue\"::jsonb IN ('5'::jsonb, 'true'::jsonb)"),
        "{sql}"
    );
    assert!(
        sql.contains("\"fieldId\" = 'f1'"),
        "a text column stays bare: {sql}"
    );
    assert!(
        sql.starts_with("SELECT \"id\"::text, \"actualFieldValue\"::jsonb::text,"),
        "the cell is read as the text of its jsonb: {sql}"
    );
    let catalog = Catalog::new([values]);
    let count = count_sql(&MultiTableReadQuery::single(query), &catalog, 100).expect("known");
    assert!(count.contains("'\"high\"'::jsonb"), "{count}");
}
