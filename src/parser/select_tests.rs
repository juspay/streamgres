use super::*;
use crate::model::Collation;

/// No projection kind may silently discard expressions or aliases.
#[test]
fn trailing_projection_expressions_are_refused() {
    for sql in [
        "SELECT *, 42 AS extra FROM orders",
        "SELECT COUNT(*), 42 AS extra FROM orders",
        "SELECT COUNT(*) AS total FROM orders",
        "SELECT COUNT(*) + 1 FROM orders",
    ] {
        assert!(parse_select(sql, &[], &catalog()).is_err(), "{sql}");
    }
    assert!(parse_select("SELECT * FROM orders", &[], &catalog()).is_ok());
    assert!(parse_select("SELECT COUNT(*) FROM orders", &[], &catalog()).is_ok());
}

#[test]
fn unquoted_names_are_read_in_lower_case_and_quoted_ones_as_written() {
    let written = parse("SELECT ID, A.Code FROM Orders A WHERE a.Id = 1", &[]).unwrap();
    let lower = parse("SELECT id, a.code FROM orders a WHERE a.id = 1", &[]).unwrap();
    assert_eq!(written.query, lower.query);
    for sql in [r#"SELECT "ID" FROM orders"#, r#"SELECT id FROM "Orders""#] {
        assert!(parse(sql, &[]).is_err(), "{sql}");
    }
}

#[test]
fn aliases_self_joins_composite_keys_and_post_filters_are_planned() {
    let sql = "SELECT a.id, b.id FROM orders a LEFT JOIN orders b ON b.id=a.id AND a.code=b.code WHERE b.id IS NULL ORDER BY b.id LIMIT 2 OFFSET 1";
    let select = parse(sql, &[]).unwrap();
    assert_eq!(select.nodes.len(), 2);
    assert!(select.nodes[1].edge.as_ref().unwrap().column.is_composite());
    assert_eq!(select.post_filters.len(), 1);
    assert_eq!(select.query.main_table.limit, u32::MAX);
    let select = parse(
        "SELECT * FROM orders a RIGHT JOIN users b ON a.id=b.order_id",
        &[],
    )
    .unwrap();
    assert_eq!(select.root, 1);
    assert!(select.nodes[1].part.is_main());
    assert_eq!(select.query.main_table.table.as_str(), "users");
    let select = parse("SELECT orders.id FROM orders LEFT JOIN users ON orders.id=users.order_id INNER JOIN billing.invoices ON users.id=billing.invoices.id", &[]).unwrap();
    assert!(select.nodes[1].edge.as_ref().unwrap().inner);
    for sql in [
        "SELECT id FROM orders a JOIN orders a ON a.id=a.id",
        "SELECT orders.id FROM orders a JOIN users b ON a.id=b.order_id",
        "SELECT * FROM orders JOIN users USING(id,id)",
    ] {
        assert!(parse(sql, &[]).is_err(), "{sql}");
    }
}

#[test]
fn typed_null_counts_and_extra_parameters_are_refused() {
    let catalog = catalog();
    let null_text = Bind {
        type_oid: oid::TEXT,
        bytes: None,
    };
    for sql in [
        "SELECT id FROM orders ORDER BY id LIMIT $1",
        "SELECT id FROM orders ORDER BY id OFFSET $1",
        "SELECT id FROM orders WHERE created_at = $1",
    ] {
        assert!(
            parse_select(sql, std::slice::from_ref(&null_text), &catalog).is_err(),
            "{sql}"
        );
    }
    assert!(parse_select("SELECT id FROM orders", &[null_text], &catalog).is_err());
    for sql in [
        "SELECT id FROM orders WHERE created_at = '2026-01-01 00:00:00'",
        "SELECT id FROM orders WHERE created_at = 0",
    ] {
        assert!(parse_select(sql, &[], &catalog).is_err(), "{sql}");
    }
    let null_int = Bind {
        type_oid: oid::INT8,
        bytes: None,
    };
    assert!(
        parse_select(
            "SELECT id FROM orders ORDER BY id LIMIT $1",
            &[null_int],
            &catalog
        )
        .is_ok()
    );
}

fn catalog() -> Catalog {
    let c = Collation {
        name: "C".to_owned(),
        deterministic: true,
    };
    let english = Collation {
        name: "en_US.UTF-8".to_owned(),
        deterministic: true,
    };
    Catalog::new(vec![
        DbTable::new(
            "orders",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::Int).with_type_oid(oid::INT8),
                DbColumn::new("merchant_id", ValueType::String)
                    .with_type_oid(oid::TEXT)
                    .with_collation(english),
                DbColumn::new("code", ValueType::String)
                    .with_type_oid(oid::TEXT)
                    .with_collation(c.clone()),
                DbColumn::new("amount", ValueType::Float).with_type_oid(oid::FLOAT8),
                DbColumn::new("created_at", ValueType::Timestamp).with_type_oid(oid::TIMESTAMPTZ),
                DbColumn::new("status", ValueType::String).with_type_oid(99_001),
                DbColumn::new("email", ValueType::String)
                    .with_type_oid(99_002)
                    .with_collation(c.clone()),
                DbColumn::new("country", ValueType::String)
                    .with_type_oid(oid::BPCHAR)
                    .with_collation(c),
                DbColumn::new("span", ValueType::Json).with_type_oid(oid::JSON),
            ],
        ),
        DbTable::new(
            "users",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::Int).with_type_oid(oid::INT8),
                DbColumn::new("order_id", ValueType::Int).with_type_oid(oid::INT8),
                DbColumn::new("name", ValueType::String).with_type_oid(oid::TEXT),
            ],
        ),
        DbTable::new(
            "billing.invoices",
            ["id"],
            vec![DbColumn::new("id", ValueType::Int).with_type_oid(oid::INT8)],
        ),
    ])
}

fn text(value: &str) -> Bind {
    Bind {
        type_oid: oid::TEXT,
        bytes: Some(value.as_bytes().to_vec()),
    }
}

fn int8(value: i64) -> Bind {
    Bind {
        type_oid: oid::INT8,
        bytes: Some(value.to_be_bytes().to_vec()),
    }
}

fn parse(sql: &str, binds: &[Bind]) -> Result<Select, ParseError> {
    parse_select(sql, binds, &catalog())
}

#[test]
fn reads_a_diesel_select_with_binds() {
    let select = parse(
        r#"SELECT "orders"."id", "orders"."amount" FROM "orders" WHERE (("orders"."merchant_id" = $1) AND ("orders"."id" > $2)) ORDER BY "orders"."id" DESC LIMIT $3 OFFSET $4"#,
        &[text("m1"), int8(10), int8(20), int8(5)],
    )
    .unwrap();
    assert_eq!(
        select.projection,
        Projection::Columns(vec![
            Projected {
                node: 0,
                column: ColumnName::from("id")
            },
            Projected {
                node: 0,
                column: ColumnName::from("amount")
            }
        ])
    );
    assert_eq!(select.limit, 20);
    assert_eq!(select.offset, 5);
    assert_eq!(select.query.main_table.limit, 25);
    assert_eq!(
        select.query.main_table.order_by,
        vec![OrderBy::new("id", Order::Desc)]
    );
    let unbounded = parse(
        r#"SELECT "orders"."id" FROM "orders" LIMIT $1 OFFSET $2"#,
        &[
            Bind {
                type_oid: oid::INT8,
                bytes: None,
            },
            Bind {
                type_oid: oid::INT8,
                bytes: None,
            },
        ],
    )
    .unwrap();
    assert_eq!(
        (unbounded.limit, unbounded.offset),
        (u32::MAX, 0),
        "NULL is no limit, no offset"
    );
    assert_eq!(
        select.query.main_table.filter,
        Where::And(vec![
            Where::condition("merchant_id", ComparisonOperator::Eq, "m1"),
            Where::condition("id", ComparisonOperator::Gt, 10),
        ])
    );
}

/// Postgres's binary form of a one-dimensional `int8[]`.
fn int8_array(items: &[i64]) -> Bind {
    let mut bytes = Vec::new();
    for word in [1i32, 0, oid::INT8 as i32, items.len() as i32, 1] {
        bytes.extend_from_slice(&word.to_be_bytes());
    }
    for item in items {
        bytes.extend_from_slice(&8i32.to_be_bytes());
        bytes.extend_from_slice(&item.to_be_bytes());
    }
    Bind {
        type_oid: 1016,
        bytes: Some(bytes),
    }
}

#[test]
fn reads_any_all_between_and_counts() {
    let ids = int8_array(&[1, 2]);
    let select = parse(
        r#"SELECT COUNT(*) FROM "orders" WHERE ("orders"."id" = ANY($1)) AND "orders"."id" != ALL($2) AND "orders"."id" BETWEEN $3 AND 100"#,
        &[ids.clone(), ids, int8(1)],
    )
    .unwrap();
    assert_eq!(select.projection, Projection::CountStar);
    assert_eq!(select.query.main_table.limit, u32::MAX);
    let list = Value::List(vec![Value::Int(1), Value::Int(2)]);
    assert_eq!(
        select.query.main_table.filter,
        Where::And(vec![
            Where::condition("id", ComparisonOperator::In, list.clone()),
            Where::condition("id", ComparisonOperator::NotIn, list),
            Where::condition("id", ComparisonOperator::Gte, Value::Int(1)),
            Where::condition("id", ComparisonOperator::Lte, Value::Int(100)),
        ])
    );
}

#[test]
fn reads_qualified_names_and_whole_rows() {
    let select = parse(
        r#"SELECT "billing"."invoices".* FROM "billing"."invoices""#,
        &[],
    )
    .unwrap();
    assert_eq!(select.projection, Projection::All);
    assert_eq!(select.query.main_table.table.as_str(), "billing.invoices");
    assert!(
        parse(
            r#"SELECT * FROM "public"."orders" WHERE "orders"."id" = 1"#,
            &[]
        )
        .is_ok()
    );
    assert!(parse(r#"SELECT "other"."id" FROM "orders""#, &[]).is_err());
}

#[test]
fn reads_a_join_tree_as_diesel_writes_it() {
    let select = parse(
        r#"SELECT "orders"."id", "users"."name" FROM ("orders" INNER JOIN "users" ON ("orders"."id" = "users"."order_id")) WHERE ("users"."name" = $1) ORDER BY "orders"."id" LIMIT $2"#,
        &[text("meera"), int8(3)],
    )
    .unwrap();
    assert_eq!(select.nodes.len(), 2);
    let edge = select.nodes[1].edge.as_ref().unwrap();
    assert_eq!(
        (
            edge.parent,
            edge.parent_column.as_str(),
            edge.column.as_str(),
            edge.inner
        ),
        (0, "id", "order_id", true)
    );
    assert_eq!(select.nodes[1].part, QueryPart::join(0));
    assert_eq!(select.query.main_table.limit, 3);
    let join = &select.query.joins[0];
    assert!(join.is_inner && join.main_drives());
    assert_eq!(
        join.sub.main_table.filter,
        Where::And(vec![Where::condition(
            "name",
            ComparisonOperator::Eq,
            "meera"
        )])
    );
    assert_eq!(
        select.projection,
        Projection::Columns(vec![
            Projected {
                node: 0,
                column: ColumnName::from("id")
            },
            Projected {
                node: 1,
                column: ColumnName::from("name")
            },
        ])
    );
}

#[test]
fn a_constant_condition_is_the_roots() {
    let select = parse(
        r#"SELECT "orders"."id" FROM ("orders" INNER JOIN "users" ON ("orders"."id" = "users"."order_id")) WHERE (FALSE AND "users"."name" = 'x')"#,
        &[],
    )
    .unwrap();
    assert_eq!(
        select.query.main_table.filter,
        Where::And(vec![Where::Or(Vec::new())])
    );
}

#[test]
fn a_left_join_takes_its_on_conditions_on_the_joined_table() {
    let select = parse(
        r#"SELECT * FROM ("orders" LEFT OUTER JOIN "users" ON (("orders"."id" = "users"."order_id") AND ("users"."name" = 'meera')))"#,
        &[],
    )
    .unwrap();
    let join = &select.query.joins[0];
    assert!(!join.is_inner);
    assert_eq!(
        join.sub.main_table.filter,
        Where::And(vec![Where::condition(
            "name",
            ComparisonOperator::Eq,
            "meera"
        )])
    );
    assert_eq!(select.projection, Projection::All);
}

#[test]
fn binds_take_the_column_type() {
    let select = parse(
        r#"SELECT * FROM "orders" WHERE "orders"."id" >= $1 AND "orders"."status" = $2"#,
        &[
            int8(7),
            Bind {
                type_oid: 99_001,
                bytes: Some(b"paid".to_vec()),
            },
        ],
    )
    .unwrap();
    assert_eq!(
        select.query.main_table.filter,
        Where::And(vec![
            Where::condition("id", ComparisonOperator::Gte, 7),
            Where::condition("status", ComparisonOperator::Eq, "paid"),
        ])
    );
    let at = Bind {
        type_oid: oid::TIMESTAMPTZ,
        bytes: Some(1_000_000i64.to_be_bytes().to_vec()),
    };
    let select = parse(r#"SELECT * FROM "orders" WHERE "orders"."created_at" >= $1"#, &[at]).unwrap();
    assert_eq!(
        select.query.main_table.filter,
        Where::And(vec![Where::condition(
            "created_at",
            ComparisonOperator::Gte,
            Value::Timestamp(crate::model::Timestamp(1_000_000)),
        )]),
        "a time is held as Postgres's own microseconds"
    );
}

#[test]
fn refuses_what_postgres_would_answer_otherwise() {
    for (sql, why) in [
        (
            r#"SELECT * FROM "orders" WHERE "orders"."merchant_id" > 'm'"#,
            "ordered",
        ),
        (
            r#"SELECT * FROM "orders" ORDER BY "orders"."merchant_id""#,
            "ORDER BY",
        ),
        (
            r#"SELECT * FROM "orders" ORDER BY "orders"."status""#,
            "ORDER BY",
        ),
        (
            r#"SELECT * FROM "orders" WHERE "orders"."email" = 'a@b'"#,
            "rules",
        ),
        (
            r#"SELECT * FROM "orders" WHERE "orders"."country" = 'IN'"#,
            "rules",
        ),
        (
            r#"SELECT * FROM "orders" WHERE "orders"."span" = 'x'"#,
            "rules",
        ),
        (
            r#"SELECT * FROM "orders" WHERE "orders"."id" = 'one'"#,
            "another type",
        ),
        (
            r#"SELECT * FROM "orders" ORDER BY "orders"."id" NULLS FIRST"#,
            "NULLS",
        ),
        (r#"SELECT DISTINCT "orders"."id" FROM "orders""#, "DISTINCT"),
        (
            r#"SELECT lower("orders"."code") FROM "orders""#,
            "projection",
        ),
        (r#"SELECT * FROM "orders" FOR UPDATE"#, "locking"),
        (
            r#"SELECT * FROM "orders" INNER JOIN "billing"."invoices" ON TRUE"#,
            "column",
        ),
        (
            r#"SELECT * FROM "orders" FULL JOIN "users" ON ("orders"."id" = "users"."id")"#,
            "FULL and CROSS",
        ),
        (
            r#"SELECT * FROM ("orders" INNER JOIN "orders" ON ("orders"."id" = "orders"."id"))"#,
            "ambiguous",
        ),
        (
            r#"SELECT * FROM ("orders" INNER JOIN "users" ON ("orders"."id" = "users"."order_id")) WHERE ("orders"."id" = 1 OR "users"."name" = 'x')"#,
            "several tables",
        ),
        (
            r#"SELECT "orders"."id" FROM ("orders" INNER JOIN "users" ON ("orders"."id" = "users"."order_id")) ORDER BY "users"."name" LIMIT 5"#,
            "ORDER BY",
        ),
        (
            r#"SELECT * FROM "orders" WHERE "orders"."id" = $1"#,
            "no value",
        ),
    ] {
        let error = parse(sql, &[]).expect_err(sql);
        assert!(error.message.contains(why), "{sql}: {}", error.message);
    }
    assert!(
        parse(
            r#"SELECT * FROM "orders" WHERE "orders"."code" > 'a' ORDER BY "orders"."code""#,
            &[]
        )
        .is_ok()
    );
    assert!(
        parse(
            r#"SELECT * FROM "orders" WHERE "orders"."merchant_id" IN ('a', 'b')"#,
            &[]
        )
        .is_ok()
    );
    assert!(
        parse(
            r#"SELECT * FROM "orders" WHERE "orders"."email" IS NULL"#,
            &[]
        )
        .is_ok()
    );
}

/// Deep nesting is an error, not a stack overflow, while ordinary nesting parses.
#[test]
fn deep_nesting_errors_instead_of_overflowing_the_stack() {
    let nested = |depth: usize| {
        format!(
            "SELECT id FROM orders WHERE {}id = 1{}",
            "(".repeat(depth),
            ")".repeat(depth)
        )
    };
    let error = parse(&nested(10_000), &[]).unwrap_err();
    assert!(error.message.contains("nesting deeper than"), "{error}");
    assert!(parse(&nested(20), &[]).is_ok());
}
