use streamgres::model::*;
use streamgres::parser::*;

use streamgres::model::{DbColumn, ValueType};

/// A one-table catalog (`tickets`, pkey `id`) shared by most tests.
fn catalog() -> Catalog {
    Catalog::new(vec![DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("status", ValueType::String),
            DbColumn::new("priority", ValueType::String),
            DbColumn::new("points", ValueType::Int),
        ],
    )])
}

/// Parse `sql` as a read against the shared catalog, panicking on error.
fn read(sql: &str) -> SingleTableReadQuery {
    parse_read(sql, &catalog()).expect("should parse")
}

/// Parse `sql` as a write against the shared catalog, panicking on error.
fn write(sql: &str) -> WriteQuery {
    parse_write(sql, &catalog()).expect("should parse")
}

/// The error from parsing `sql` as a read, panicking on success.
fn read_err(sql: &str) -> ParseError {
    parse_read(sql, &catalog()).expect_err("should fail")
}

/// The error from parsing `sql` as a write, panicking on success.
fn write_err(sql: &str) -> ParseError {
    parse_write(sql, &catalog()).expect_err("should fail")
}

/// A SELECT with WHERE, ORDER BY and LIMIT fills every [`SingleTableReadQuery`] field.
#[test]
fn select_with_all_clauses() {
    let q = read(
        "SELECT * FROM tickets WHERE status = 'OPEN' AND points >= 8 \
         ORDER BY points DESC LIMIT 10",
    );
    assert_eq!(q.table, "tickets");
    assert_eq!(
        q.filter,
        Where::AND(vec![
            Where::condition("status", ComparisonOperator::EQ, "OPEN"),
            Where::condition("points", ComparisonOperator::GTE, 8),
        ])
    );
    assert_eq!(q.order_by, vec![OrderBy::new("points", Order::DESC)]);
    assert_eq!(q.limit, 10);
}

/// Several `ORDER BY` columns parse in order, each with its own
/// direction, `ASC` the default.
#[test]
fn parses_compound_order() {
    let q = read("SELECT * FROM tickets ORDER BY points DESC, status, id ASC LIMIT 3");
    assert_eq!(
        q.order_by,
        vec![
            OrderBy::new("points", Order::DESC),
            OrderBy::new("status", Order::ASC),
            OrderBy::new("id", Order::ASC),
        ]
    );
}

/// A bare SELECT defaults to a vacuous filter, pkey-ascending order,
/// and an unbounded limit.
#[test]
fn select_defaults_no_filter_pkey_order_unbounded_limit() {
    let q = read("SELECT * FROM tickets");
    assert_eq!(q.filter, Where::AND(vec![]));
    assert_eq!(q.order_by, vec![OrderBy::new("id", Order::ASC)]);
    assert_eq!(q.limit, u32::MAX);
}

/// Pkey declaration order (`ts`, `actor`) picks the default ORDER BY —
/// not column order, not alphabetical order.
#[test]
fn default_order_uses_first_declared_pkey_column() {
    let catalog = Catalog::new(vec![DbTable::new(
        "events",
        ["ts", "actor"],
        vec![
            DbColumn::new("actor", ValueType::String),
            DbColumn::new("ts", ValueType::Int),
        ],
    )]);
    let q = parse_read("SELECT * FROM events", &catalog).expect("should parse");
    assert_eq!(q.order_by[0].column, "ts");
}

/// `AND` groups before `OR`, and parentheses override that precedence.
#[test]
fn and_binds_tighter_than_or_and_parens_override() {
    let q = read("SELECT * FROM tickets WHERE status = 'a' AND points > 1 OR status = 'b'");
    assert!(matches!(&q.filter, Where::OR(parts) if parts.len() == 2));

    let q = read("SELECT * FROM tickets WHERE status = 'a' AND (points > 1 OR status = 'b')");
    let Where::AND(parts) = &q.filter else {
        panic!("expected a top-level AND");
    };
    assert!(matches!(parts.as_slice(), [_, Where::OR(_)]));
}

/// `IN` / `NOT IN` parse to list conditions, and `<>` is the same
/// operator as `!=`.
#[test]
fn in_not_in_and_operator_spellings() {
    let q = read("SELECT * FROM tickets WHERE priority IN ('HIGH', 'URGENT')");
    assert_eq!(
        q.filter,
        Where::condition(
            "priority",
            ComparisonOperator::IN,
            Value::List(vec!["HIGH".into(), "URGENT".into()])
        )
    );

    let q = read("SELECT * FROM tickets WHERE priority NOT IN ('LOW')");
    assert!(matches!(
        &q.filter,
        Where::Condition(c) if c.comparison_operator == ComparisonOperator::NOT_IN
    ));

    assert_eq!(
        read("SELECT * FROM tickets WHERE points <> 1").filter,
        read("SELECT * FROM tickets WHERE points != 1").filter,
    );
}

/// `IS [NOT] NULL` parses to the null tests with a `NULL` operand, in
/// any case; any other operand after `IS` is refused.
#[test]
fn parses_null_tests() {
    assert_eq!(
        read("SELECT * FROM tickets WHERE status IS NULL").filter,
        Where::is_null("status")
    );
    assert_eq!(
        read("SELECT * FROM tickets WHERE status is not null").filter,
        Where::is_not_null("status")
    );
    let error = parse_read("SELECT * FROM tickets WHERE points IS 3", &catalog())
        .expect_err("IS takes NULL only");
    assert!(error.message.contains("expected NULL after IS"), "{error}");
}

/// An `INSERT` naming only some columns carries the rest as `NULL`:
/// every image has every column.
#[test]
fn insert_fills_omitted_columns_with_null() {
    let write = parse_write(
        "INSERT INTO tickets (id, status) VALUES (1, 'OPEN')",
        &catalog(),
    )
    .unwrap();
    let image = write.new_row_image().unwrap();
    assert_eq!(image.data["status"], Value::from("OPEN"));
    assert_eq!(image.data["points"], Value::Null);
    assert_eq!(
        image.data.len(),
        catalog().table("tickets").unwrap().columns.len()
    );
}

/// `TRUE` / `FALSE` filters parse to the vacuous AND / OR, and keywords
/// match in any case.
#[test]
fn true_false_filters_and_keyword_case() {
    assert_eq!(
        read("SELECT * FROM tickets WHERE TRUE").filter,
        Where::AND(vec![])
    );
    assert_eq!(
        read("SELECT * FROM tickets WHERE FALSE").filter,
        Where::OR(vec![])
    );
    assert_eq!(
        read("select * from tickets where status = 'x' limit 5"),
        read("SELECT * FROM tickets WHERE status = 'x' LIMIT 5"),
    );
}

/// Literals carry their spelled types: negative ints, exact decimals, `NULL`,
/// and `''`-escaped strings.
#[test]
fn values_parse_with_types() {
    let q = read("SELECT * FROM tickets WHERE points = -3");
    assert!(matches!(&q.filter, Where::Condition(c) if c.value == Value::Int(-3)));
    let q = read("SELECT * FROM tickets WHERE points > 1.5");
    let exact = Value::Numeric(Numeric::parse("1.5").unwrap());
    assert!(matches!(&q.filter, Where::Condition(c) if c.value == exact));
    let q = read("SELECT * FROM tickets WHERE status = NULL");
    assert!(matches!(&q.filter, Where::Condition(c) if c.value == Value::Null));
    let q = read("SELECT * FROM tickets WHERE status = 'it''s'");
    assert!(matches!(&q.filter, Where::Condition(c) if c.value == Value::String("it's".into())));
}

/// INSERT extracts the pkey identity into `pkey_value` and carries the
/// complete row image — pkey columns included — in `record`.
#[test]
fn insert_extracts_pkey_and_keeps_the_full_image() {
    let WriteQuery::INSERT(insert) =
        write("INSERT INTO tickets (id, status, points) VALUES (7, 'OPEN', 3)")
    else {
        panic!("expected an INSERT");
    };
    assert_eq!(insert.pkey_value.pkey_value["id"], Value::Int(7));
    assert_eq!(insert.record.data["id"], Value::Int(7));
    assert_eq!(insert.record.data["status"], Value::String("OPEN".into()));
    assert_eq!(insert.record.data["points"], Value::Int(3));
}

/// UPDATE carries the complete new row image (WHERE's pkey overlaid
/// onto the SET columns), addressed by the pkey.
#[test]
fn update_builds_full_row_image_addressed_by_pkey() {
    let WriteQuery::UPDATE(update) =
        write("UPDATE tickets SET status = 'DONE', priority = 'LOW', points = 3 WHERE id = 7")
    else {
        panic!("expected an UPDATE");
    };
    assert_eq!(update.pkey_value.pkey_value["id"], Value::Int(7));
    assert_eq!(update.record.data.len(), 4);
    assert_eq!(update.record.data["id"], Value::Int(7));
}

/// DELETE resolves its WHERE to the primary-key value.
#[test]
fn delete_is_pkey_addressed() {
    let WriteQuery::DELETE(delete) = write("DELETE FROM tickets WHERE id = 7") else {
        panic!("expected a DELETE");
    };
    assert_eq!(delete.pkey_value.pkey_value["id"], Value::Int(7));
}

/// Each v1 restriction is refused with its documented error message.
#[test]
fn v1_restrictions_are_rejected_loudly() {
    let cases = [
        (
            "SELECT * FROM tickets LEFT JOIN tickets",
            "joins are not supported",
        ),
        ("SELECT * FROM nope", "unknown table"),
        ("SELECT * FROM tickets WHERE ghost = 1", "unknown column"),
        (
            "INSERT INTO tickets (status) VALUES ('x')",
            "every primary-key column",
        ),
        (
            "INSERT INTO tickets (id, status) VALUES (1, 'x'), (2, 'y')",
            "multi-row INSERT",
        ),
        (
            "INSERT INTO tickets (id, id) VALUES (1, 2)",
            "appears twice",
        ),
        (
            "UPDATE tickets SET status = 'x' WHERE id = 1",
            "must SET every non-pkey column",
        ),
        (
            "UPDATE tickets SET id = 2, status = 'x', priority = 'y', points = 1 WHERE id = 1",
            "updating primary-key column",
        ),
        (
            "UPDATE tickets SET status = 'x', priority = 'y', points = 1 WHERE status = 'x'",
            "not a primary-key column",
        ),
        (
            "UPDATE tickets SET status = 'x', priority = 'y', points = 1 WHERE id > 1",
            "conjunction of `pkey_column = value`",
        ),
        ("DELETE FROM tickets WHERE id = 1 OR id = 2", "conjunction"),
        ("DELETE FROM tickets", "expected `WHERE`"),
    ];
    for (sql, expected) in cases {
        let error = parse(sql, &catalog()).expect_err(sql);
        assert!(
            error.message.contains(expected),
            "for {sql:?} expected {expected:?} in {:?}",
            error.message
        );
    }
}

/// Cross-spelled numerics coerce: `1.0` spelled as a float narrows into
/// an Int pkey column, and an Int literal into a Float column widens.
#[test]
fn write_values_coerce_to_declared_column_types() {
    let WriteQuery::INSERT(insert) = write("INSERT INTO tickets (id, status) VALUES (1.0, 'OPEN')")
    else {
        panic!("expected an INSERT");
    };
    assert_eq!(insert.pkey_value.pkey_value["id"], Value::Int(1));

    let WriteQuery::UPDATE(update) =
        write("UPDATE tickets SET status = 'DONE', priority = 'LOW', points = 3.0 WHERE id = 7.0")
    else {
        panic!("expected an UPDATE");
    };
    assert_eq!(update.pkey_value.pkey_value["id"], Value::Int(7));
    assert_eq!(update.record.data["points"], Value::Int(3));

    let float_catalog = Catalog::new(vec![DbTable::new(
        "metrics",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("score", ValueType::Float),
        ],
    )]);
    let WriteQuery::INSERT(insert) = parse_write(
        "INSERT INTO metrics (id, score) VALUES (1, 2)",
        &float_catalog,
    )
    .expect("should parse") else {
        panic!("expected an INSERT");
    };
    assert_eq!(insert.record.data["score"], Value::Float(2.0));
}

/// 64-bit integers parse and coerce: Postgres bigint-scale ids fit,
/// both as bare literals and float-spelled ones that round-trip
/// exactly.
#[test]
fn bigint_ids_parse_and_coerce() {
    let WriteQuery::INSERT(insert) =
        write("INSERT INTO tickets (id, status) VALUES (3000000000, 'x')")
    else {
        panic!("expected an INSERT");
    };
    assert_eq!(
        insert.pkey_value.pkey_value["id"],
        Value::Int(3_000_000_000)
    );

    let WriteQuery::DELETE(delete) = write("DELETE FROM tickets WHERE id = 3000000000.0") else {
        panic!("expected a DELETE");
    };
    assert_eq!(
        delete.pkey_value.pkey_value["id"],
        Value::Int(3_000_000_000)
    );
}

/// Type mismatches and NULL pkeys are rejected — a string-spelled pkey
/// would silently miss the Int-keyed row.
#[test]
fn mistyped_or_null_write_values_are_rejected() {
    let cases = [
        ("DELETE FROM tickets WHERE id = '7'", "declared Int"),
        (
            "DELETE FROM tickets WHERE id = 9223372036854775808.0",
            "declared Int",
        ),
        (
            "INSERT INTO tickets (id, points) VALUES (1, 'many')",
            "declared Int",
        ),
        (
            "INSERT INTO tickets (id, status) VALUES (1.5, 'x')",
            "declared Int",
        ),
        (
            "INSERT INTO tickets (id, status) VALUES (NULL, 'x')",
            "cannot be NULL",
        ),
        (
            "UPDATE tickets SET status = 'x', priority = 'y', points = 1 WHERE id = NULL",
            "cannot be NULL",
        ),
    ];
    for (sql, expected) in cases {
        let error = write_err(sql);
        assert!(
            error.message.contains(expected),
            "for {sql:?} expected {expected:?} in {:?}",
            error.message
        );
    }
}

/// Nesting past [`MAX_NESTING_DEPTH`] errors for both `(` and `[`,
/// while reasonable nesting still parses.
#[test]
fn deep_nesting_errors_instead_of_overflowing_the_stack() {
    let parens = format!(
        "SELECT * FROM tickets WHERE {}status = 'x'{}",
        "(".repeat(10_000),
        ")".repeat(10_000)
    );
    let error = read_err(&parens);
    assert!(error.message.contains("nesting deeper than"));

    let brackets = format!(
        "SELECT * FROM tickets WHERE status IN ({}1{})",
        "[".repeat(10_000),
        "]".repeat(10_000)
    );
    let error = read_err(&brackets);
    assert!(error.message.contains("nesting deeper than"));

    let shallow = format!(
        "SELECT * FROM tickets WHERE {}status = 'x'{}",
        "(".repeat(20),
        ")".repeat(20)
    );
    assert!(parse_read(&shallow, &catalog()).is_ok());
}

/// Lexer errors report the byte position of the offending character.
#[test]
fn lex_errors_carry_positions() {
    let error = read_err("SELECT * FROM tickets WHERE status = 'oops");
    assert!(error.message.contains("unterminated string"));
    assert_eq!(error.position, 37);

    let error = read_err("SELECT * FROM tickets WHERE points ! 1");
    assert!(error.message.contains("expected `=` after `!`"));
}

/// [`parse_read`] refuses writes and [`parse_write`] refuses reads.
#[test]
fn wrong_kind_is_an_error() {
    assert!(
        read_err("DELETE FROM tickets WHERE id = 1")
            .message
            .contains("expected a SELECT")
    );
    assert!(
        write_err("SELECT * FROM tickets")
            .message
            .contains("expected a write statement")
    );
}

/// Tokens after a complete statement error at their byte position.
#[test]
fn trailing_input_is_rejected() {
    let error = read_err("SELECT * FROM tickets LIMIT 1 garbage");
    assert!(error.message.contains("unexpected trailing input"));
    assert_eq!(error.position, 30);
}
