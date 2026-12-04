use super::*;
use crate::model::{DbColumn, DbTable, Join, Order, OrderBy, SingleTableReadQuery, ValueType};

/// A catalog of `(table, columns)`, every column a string, `id` the key.
fn catalog(tables: &[(&str, &[&str])]) -> Catalog {
    Catalog::new(tables.iter().map(|(name, columns)| {
        let columns = columns
            .iter()
            .map(|column| DbColumn::new(*column, ValueType::String))
            .collect();
        DbTable::new(*name, ["id"], columns)
    }))
}

fn node(table: &str, filter: Where) -> SingleTableReadQuery {
    SingleTableReadQuery::new(table, filter, OrderBy::new("id", Order::ASC), u32::MAX)
}

fn eq(column: &str, value: &str) -> Where {
    Where::condition(column, ComparisonOperator::EQ, value)
}

fn stats(entries: &[(&str, &str, f64, f64)]) -> Statistics {
    entries
        .iter()
        .map(|(table, column, null_frac, n_distinct)| {
            (
                (table.to_string(), column.to_string()),
                ColumnStats {
                    null_frac: *null_frac,
                    n_distinct: *n_distinct,
                },
            )
        })
        .collect()
}

/// participants: `userId = me OR EXISTS channel_members(userId = me)`
/// on `channelId`.
fn participants_by_channel() -> MultiTableReadQuery {
    MultiTableReadQuery::new(
        node(
            "participants",
            Where::OR(vec![eq("userId", "me"), Where::exists("channelId", 0)]),
        ),
        vec![Join::inner(
            MultiTableReadQuery::single(node("channel_members", eq("userId", "me"))),
            "channelId",
            "channelId",
        )],
    )
}

fn probe_catalog() -> Catalog {
    catalog(&[
        ("participants", &["id", "userId", "channelId"]),
        ("channel_members", &["id", "userId", "channelId"]),
    ])
}

/// A node alone is one statement: its own filter.
#[test]
fn a_node_without_edges_is_its_filter() {
    let query = MultiTableReadQuery::single(node("participants", eq("userId", "me")));
    let estimation = Estimation::new(&query, &probe_catalog()).expect("estimation");
    assert_eq!(
        estimation.statements().len(),
        2,
        "the whole table and the filter"
    );
    assert_eq!(estimation.statements()[1].0, "participants");
    assert!(estimation.statements()[1].1.contains(r#""userId" = 'me'"#));
    let rows = estimation
        .evaluate(&[1_500_000.0, 709.0], &HashMap::new())
        .expect("rows");
    assert_eq!(rows, 709.0);
}

/// `A OR EXISTS`: the filter is `A` while the edge is false and the
/// whole table while it is true; the channel members' 549 channels,
/// of 29 572 the participants carry (half of them `NULL`), reach
/// 549/29 572 of the participants with a channel. The numbers are the
/// 2026-10-13 probe's medium user's true counts (709 participants of
/// their own, 549 memberships, 14 638 participants counted), so the
/// formula alone is under test.
#[test]
fn an_edge_under_or_weighs_the_table_by_the_rows_it_reaches() {
    let estimation =
        Estimation::new(&participants_by_channel(), &probe_catalog()).expect("estimation");
    // participants whole, participants userId = me, channel_members
    // whole, channel_members userId = me.
    assert_eq!(estimation.statements().len(), 4);
    assert_eq!(estimation.root.terms, vec![Term::Rows(1), Term::Rows(0)]);
    let explained = [1_500_000.0, 709.0, 591_039.0, 549.0];
    let stats = stats(&[
        ("participants", "channelId", 0.4994, 29_572.0),
        ("channel_members", "channelId", 0.0, 29_129.0),
    ]);
    let rows = estimation.evaluate(&explained, &stats).expect("rows");
    assert!((14_000.0..15_000.0).contains(&rows), "{rows}");
}

/// An inner edge no leaf names is required: an assignment where it is
/// false keeps nothing.
#[test]
fn an_unnamed_edge_is_required() {
    let mut query = participants_by_channel();
    query.main_table.filter = eq("userId", "me");
    let estimation = Estimation::new(&query, &probe_catalog()).expect("estimation");
    assert_eq!(estimation.root.terms, vec![Term::False, Term::Rows(1)]);
}

/// An `EXISTS` naming no inner edge is false, as the count has it.
#[test]
fn an_exists_naming_no_edge_is_false() {
    let mut query = participants_by_channel();
    query.main_table.filter = Where::OR(vec![eq("userId", "me"), Where::exists("channelId", 3)]);
    let estimation = Estimation::new(&query, &probe_catalog()).expect("estimation");
    // edge 0 unnamed (required); `EXISTS 3` false whatever edge 0 is.
    assert_eq!(estimation.root.terms, vec![Term::False, Term::Rows(1)]);
    assert!(
        estimation.statements()[1]
            .1
            .ends_with(r#"WHERE "userId" = 'me'"#)
    );
    let required = Where::AND(vec![eq("userId", "me"), Where::exists("channelId", 70)]);
    assert_eq!(substitute(&required, &|index| index < 1), Truth::False);
}

/// Yao: every row of a unique column carries its own value; a column
/// of few values is covered long before every row is taken.
#[test]
fn the_values_a_sub_carries_follow_its_column() {
    let unique = ColumnStats {
        null_frac: 0.0,
        n_distinct: -1.0,
    };
    // 300 of 1 000 sub rows, a unique sub column, against a unique main
    // column of 1 000 rows: 300 of them.
    let share = reached(300.0, 1_000.0, unique, 1_000.0, unique);
    assert!((share - 0.3).abs() < 1e-9, "{share}");
    // 300 of 1 000 sub rows over 10 values: all 10 are carried.
    let few = ColumnStats {
        null_frac: 0.0,
        n_distinct: 10.0,
    };
    let share = reached(300.0, 1_000.0, few, 10.0, few);
    assert!(share > 0.99, "{share}");
}

/// A join column with no statistics is the error: the caller counts.
#[test]
fn a_column_without_statistics_is_the_error() {
    let estimation =
        Estimation::new(&participants_by_channel(), &probe_catalog()).expect("estimation");
    let error = estimation
        .evaluate(&[1.0, 1.0, 1.0, 1.0], &HashMap::new())
        .expect_err("no stats");
    assert!(error.contains("no statistics"), "{error}");
}

/// The batch is the statements, then one statistics query naming
/// every join column.
#[test]
fn the_batch_asks_the_join_columns_statistics() {
    let estimation =
        Estimation::new(&participants_by_channel(), &probe_catalog()).expect("estimation");
    let batch = estimation.batch().join("; ");
    assert_eq!(batch.matches("EXPLAIN (FORMAT JSON)").count(), 4);
    assert!(batch.contains("('participants', 'channelId'), ('channel_members', 'channelId')"));
    assert_eq!(
        estimation.columns(),
        [
            ("participants".to_owned(), "channelId".to_owned()),
            ("channel_members".to_owned(), "channelId".to_owned())
        ]
    );
    let only_stats = super::batch(&[], &[("participants", "channelId")]);
    assert_eq!(only_stats.len(), 1);
    assert!(
        only_stats[0].starts_with("SELECT tablename"),
        "{only_stats:?}"
    );
}
