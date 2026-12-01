use super::*;
use crate::model::{DbColumn, DbTable};

/// A small catalog: messages in conversations in channels, with
/// participants.
fn catalog() -> Catalog {
    Catalog::new(vec![
        DbTable::new(
            "messages",
            ["messageId"],
            vec![
                DbColumn::new("messageId", ValueType::String),
                DbColumn::new("conversationId", ValueType::String),
                DbColumn::new("createdAt", ValueType::Timestamp),
                DbColumn::new("visibleTo", ValueType::String),
                DbColumn::new("metadata", ValueType::Json),
            ],
        ),
        DbTable::new(
            "conversations",
            ["conversationId"],
            vec![
                DbColumn::new("conversationId", ValueType::String),
                DbColumn::new("channelId", ValueType::String),
            ],
        ),
        DbTable::new(
            "channel_participants",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::String),
                DbColumn::new("channelId", ValueType::String),
                DbColumn::new("userId", ValueType::String),
            ],
        ),
        DbTable::new(
            "channels",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::String),
                DbColumn::new("scopeType", ValueType::String),
                DbColumn::new("visibility", ValueType::String),
            ],
        ),
        DbTable::new(
            "channel_stats",
            ["channelId"],
            vec![
                DbColumn::new("channelId", ValueType::String),
                DbColumn::new("lastActivityAt", ValueType::Int),
            ],
        ),
    ])
}

/// The DM list's root as the application server returns it: the
/// app's test that the channel is a DM, and the permission rule's
/// test that it is public or the reader is in it, both `EXISTS` on
/// `channels` through `channelId = id`, with `acl` wrapping the rule
/// as given (a plain sibling, or inside an `OR`).
fn dm_list(acl: &str) -> Ast {
    serde_json::from_str(&format!(r#"{{
            "table": "channel_stats",
            "where": {{"type": "and", "conditions": [
                {{"type": "correlatedSubquery", "op": "EXISTS", "related": {{
                    "correlation": {{"parentField": ["channelId"], "childField": ["id"]}},
                    "subquery": {{"table": "channels", "where": {{"type": "or", "conditions": [
                        {{"type": "simple", "op": "=", "left": {{"type": "column", "name": "scopeType"}}, "right": {{"type": "literal", "value": "DM"}}}},
                        {{"type": "simple", "op": "=", "left": {{"type": "column", "name": "scopeType"}}, "right": {{"type": "literal", "value": "GROUP_DM"}}}}
                    ]}}}}
                }}}},
                {acl}
            ]}},
            "orderBy": [["lastActivityAt", "desc"]],
            "limit": 10
        }}"#)).expect("an AST")
}

/// The permission rule's `EXISTS` on channels.
const ACL: &str = r#"{"type": "correlatedSubquery", "op": "EXISTS", "related": {
        "correlation": {"parentField": ["channelId"], "childField": ["id"]},
        "system": "permissions",
        "subquery": {"table": "channels", "where": {"type": "or", "conditions": [
            {"type": "simple", "op": "=", "left": {"type": "column", "name": "visibility"}, "right": {"type": "literal", "value": "PUBLIC"}},
            {"type": "correlatedSubquery", "op": "EXISTS", "related": {
                "correlation": {"parentField": ["id"], "childField": ["channelId"]},
                "subquery": {"table": "channel_participants", "where": {"type": "simple", "op": "=", "left": {"type": "column", "name": "userId"}, "right": {"type": "literal", "value": "me"}}}
            }}
        ]}}
    }}"#;

/// Two `EXISTS` on `channels` through `channelId = id`, the channel's
/// primary key, under the root's `AND` become one: one inner edge
/// whose filter is the `AND` of both tests and whose subtree carries
/// the rule's nested edge; the merged channels are shipped (the app's
/// test needs them), the rule's memberships stay hidden.
#[test]
fn sibling_exists_on_a_to_one_relationship_merge() {
    let translated = translate(&dm_list(ACL), &catalog()).unwrap();
    let root = &translated.query;
    assert_eq!(root.joins.len(), 1, "one edge for both tests: {root:?}");
    let channels = &root.joins[0];
    assert!(channels.is_inner);
    assert_eq!(channels.sub.main_table.table.as_str(), "channels");
    let Where::AND(both) = &channels.sub.main_table.filter else {
        panic!(
            "the AND of both tests: {:?}",
            channels.sub.main_table.filter
        );
    };
    assert_eq!(both.len(), 2, "{both:?}");
    assert!(
        matches!(&both[0], Where::OR(_)),
        "the app's scope test: {:?}",
        both[0]
    );
    assert!(
        matches!(&both[1], Where::OR(_)),
        "the rule's visibility test: {:?}",
        both[1]
    );
    assert_eq!(channels.sub.joins.len(), 1, "the rule's memberships edge");
    assert_eq!(
        channels.sub.joins[0].sub.main_table.table.as_str(),
        "channel_participants"
    );
    assert!(
        !translated.hidden.contains(&QueryPart::join(0)),
        "the merged channels are shipped"
    );
    assert!(
        translated.hidden.contains(&QueryPart::new(&[0, 0])),
        "the rule's memberships stay hidden"
    );
    let rendered = format!("{:?}", root.main_table.filter);
    assert_eq!(
        rendered.matches("EXISTS").count(),
        1,
        "one leaf: {rendered}"
    );
}

/// The same rule inside an `OR` at the root is not a sibling test and
/// is left alone: two edges, the rule's hidden whole.
#[test]
fn an_exists_inside_an_or_is_not_merged() {
    let inside_or = format!(
        r#"{{"type": "or", "conditions": [
                {{"type": "simple", "op": "=", "left": {{"type": "column", "name": "lastActivityAt"}}, "right": {{"type": "literal", "value": 0}}}},
                {ACL}
            ]}}"#
    );
    let translated = translate(&dm_list(&inside_or), &catalog()).unwrap();
    assert_eq!(translated.query.joins.len(), 2, "{:?}", translated.query);
    assert!(translated.hidden.contains(&QueryPart::join(1)));
    assert!(!translated.hidden.contains(&QueryPart::join(0)));
}

/// Two tests on a one-to-many relationship (participants through the
/// channel's id, not the participants' key) each reach many rows, so
/// they are not one test and are not merged.
#[test]
fn exists_on_a_one_to_many_relationship_are_not_merged() {
    let participant = |user: &str| {
        format!(
            r#"{{"type": "correlatedSubquery", "op": "EXISTS", "related": {{
                "correlation": {{"parentField": ["id"], "childField": ["channelId"]}},
                "subquery": {{"table": "channel_participants", "where": {{"type": "simple", "op": "=", "left": {{"type": "column", "name": "userId"}}, "right": {{"type": "literal", "value": "{user}"}}}}}}
            }}}}"#
        )
    };
    let ast: Ast = serde_json::from_str(&format!(
        r#"{{"table": "channels", "where": {{"type": "and", "conditions": [{}, {}]}}}}"#,
        participant("me"),
        participant("you")
    ))
    .unwrap();
    let translated = translate(&ast, &catalog()).unwrap();
    assert_eq!(translated.query.joins.len(), 2, "{:?}", translated.query);
}

/// A message thread with a visibility rule, a related conversation,
/// an EXISTS on participants, a compound order with a cursor and a
/// limit, translated end to end.
#[test]
fn translates_a_thread_query() {
    let ast: Ast = serde_json::from_str(r#"{
            "table": "messages",
            "where": {"type": "and", "conditions": [
                {"type": "simple", "op": "=", "left": {"type": "column", "name": "conversationId"}, "right": {"type": "literal", "value": "cv1"}},
                {"type": "or", "conditions": [
                    {"type": "simple", "op": "IS", "left": {"type": "column", "name": "visibleTo"}, "right": {"type": "literal", "value": null}},
                    {"type": "simple", "op": "=", "left": {"type": "column", "name": "visibleTo"}, "right": {"type": "literal", "value": "me"}}
                ]},
                {"type": "correlatedSubquery", "op": "EXISTS", "related": {
                    "correlation": {"parentField": ["conversationId"], "childField": ["conversationId"]},
                    "system": "permissions",
                    "subquery": {"table": "conversations", "where": {"type": "correlatedSubquery", "op": "EXISTS", "related": {
                        "correlation": {"parentField": ["channelId"], "childField": ["channelId"]},
                        "subquery": {"table": "channel_participants", "where": {"type": "simple", "op": "=", "left": {"type": "column", "name": "userId"}, "right": {"type": "literal", "value": "me"}}}
                    }}}
                }}
            ]},
            "related": [{"correlation": {"parentField": ["conversationId"], "childField": ["conversationId"]}, "subquery": {"table": "conversations", "limit": 1}}],
            "orderBy": [["createdAt", "desc"]],
            "start": {"row": {"createdAt": 1000, "messageId": "m9"}, "exclusive": true},
            "limit": 20
        }"#).unwrap();
    let translated = translate(&ast, &catalog()).unwrap();
    let root = &translated.query;
    assert_eq!(root.main_table.limit, 20);
    assert_eq!(
        root.main_table.order_by.len(),
        2,
        "the primary key is appended"
    );
    assert_eq!(root.joins.len(), 2);
    assert!(!root.joins[0].is_inner, "related is a LEFT edge");
    assert!(root.joins[1].is_inner, "EXISTS is an INNER edge");
    assert_eq!(
        root.joins[1].driver,
        crate::model::Driver::Sub,
        "as translated, the sub drives an EXISTS"
    );
    assert_eq!(
        root.joins[0].sub.main_table.limit, 1,
        "a related limit is kept, as a window per parent row"
    );
    assert_eq!(root.joins[1].sub.joins.len(), 1, "nested EXISTS");
    assert!(
        translated.hidden.contains(&QueryPart::join(1)),
        "the permission part is hidden"
    );
    assert!(
        translated.hidden.contains(&QueryPart::new(&[1, 0])),
        "and its subtree"
    );
    assert!(!translated.hidden.contains(&QueryPart::join(0)));
    let rendered = format!("{:?}", root.main_table.filter);
    assert!(
        rendered.contains("EXISTS"),
        "the EXISTS leaf sits in the filter: {rendered}"
    );
    assert!(
        rendered.contains("LT") && rendered.contains("GT"),
        "the cursor is a WHERE: {rendered}"
    );
}

/// A cursor that stops short of the appended primary key is compared
/// on the columns it has; one that names no sort column is refused.
#[test]
fn cursors_compare_on_their_prefix() {
    let ast: Ast = serde_json::from_str(r#"{"table": "messages", "orderBy": [["createdAt", "desc"]], "start": {"row": {"createdAt": 1000}, "exclusive": true}, "limit": 5}"#).unwrap();
    let translated = translate(&ast, &catalog()).unwrap();
    assert_eq!(
        translated.query.main_table.filter,
        Where::condition("createdAt", LT, Value::Int(1000))
    );
    let empty: Ast = serde_json::from_str(r#"{"table": "messages", "orderBy": [["createdAt", "desc"]], "start": {"row": {"other": 1}, "exclusive": true}}"#).unwrap();
    assert!(
        translate(&empty, &catalog())
            .unwrap_err()
            .contains("none of the sort columns")
    );
}

/// A page with a cursor carries the same tree without it, which the
/// first page is; a tree without a cursor carries none.
#[test]
fn a_cursor_is_left_out_of_the_uncursored_tree() {
    let first: Ast = serde_json::from_str(r#"{"table": "messages", "where": {"type": "simple", "op": "=", "left": {"type": "column", "name": "visibleTo"}, "right": {"type": "literal", "value": "me"}}, "orderBy": [["createdAt", "desc"]], "limit": 5}"#).unwrap();
    let mut turned = first.clone();
    turned.start = Some(Bound {
        row: serde_json::from_str(r#"{"createdAt": 1000}"#).unwrap(),
        exclusive: true,
    });
    let first = translate(&first, &catalog()).unwrap();
    assert!(first.uncursored.is_none());
    let turned = translate(&turned, &catalog()).unwrap();
    assert_ne!(turned.query, first.query, "the cursor is in the tree");
    assert_eq!(
        turned.uncursored,
        Some(first.query),
        "and not in its uncursored tree"
    );
}

/// What the engine cannot run is refused by name.
/// A text argument with a NUL byte is refused at translation: the
/// database's text cannot hold it, and a read carrying it would fail
/// on every attempt.
#[test]
fn refuses_a_nul_byte_in_a_text_argument() {
    let nul: Ast = serde_json::from_str(r#"{"table": "messages", "where": {"type": "simple", "op": "=", "left": {"type": "column", "name": "visibleTo"}, "right": {"type": "literal", "value": "a\u0000b"}}}"#).unwrap();
    assert!(
        translate(&nul, &catalog())
            .unwrap_err()
            .contains("NUL byte")
    );
}

/// `items(org, id)` keyed by both columns, with `links(org, item, kind)`
/// pointing at them.
fn compound_catalog() -> Catalog {
    Catalog::new(vec![
        DbTable::new(
            "items",
            ["org", "id"],
            vec![
                DbColumn::new("org", ValueType::String),
                DbColumn::new("id", ValueType::String),
                DbColumn::new("title", ValueType::String),
            ],
        ),
        DbTable::new(
            "links",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::String),
                DbColumn::new("org", ValueType::String),
                DbColumn::new("item", ValueType::String),
                DbColumn::new("kind", ValueType::String),
            ],
        ),
    ])
}

/// A correlation on several columns joins on a composite key, one
/// name per side: `related` becomes a LEFT edge on it, an `EXISTS`
/// an INNER edge with the leaf on the parent's key.
#[test]
fn a_compound_correlation_joins_on_a_composite_key() {
    let ast: Ast = serde_json::from_str(r#"{
            "table": "items",
            "where": {"type": "correlatedSubquery", "op": "EXISTS", "related": {
                "correlation": {"parentField": ["org", "id"], "childField": ["org", "item"]},
                "subquery": {"table": "links", "where": {"type": "simple", "op": "=", "left": {"type": "column", "name": "kind"}, "right": {"type": "literal", "value": "blocks"}}}
            }},
            "related": [{
                "correlation": {"parentField": ["org", "id"], "childField": ["org", "item"]},
                "subquery": {"table": "links"}
            }]
        }"#).unwrap();
    let translated = translate(&ast, &compound_catalog()).expect("translates");
    let query = translated.query;
    let parent_key = ColumnName::composite(["org", "id"]);
    let child_key = ColumnName::composite(["org", "item"]);
    assert_eq!(query.joins.len(), 2);
    assert_eq!(query.joins[0].main_table_column, parent_key);
    assert_eq!(query.joins[0].sub_table_column, child_key);
    assert!(!query.joins[0].is_inner);
    assert_eq!(query.joins[1].main_table_column, parent_key);
    assert_eq!(query.joins[1].sub_table_column, child_key);
    assert!(query.joins[1].is_inner);
    assert_eq!(query.main_table.filter, Where::exists(parent_key, 0));
}

/// A compound correlation must name the same number of columns on
/// both sides, every one a column of its table.
#[test]
fn a_compound_correlation_is_checked_column_by_column() {
    let related = |parent: &str, child: &str| -> Ast {
        serde_json::from_str(&format!(
            r#"{{
                "table": "items",
                "related": [{{
                    "correlation": {{"parentField": {parent}, "childField": {child}}},
                    "subquery": {{"table": "links"}}
                }}]
            }}"#
        ))
        .unwrap()
    };
    let error = |parent: &str, child: &str| {
        translate(&related(parent, child), &compound_catalog()).unwrap_err()
    };
    assert!(error(r#"["org", "id"]"#, r#"["item"]"#).contains("2 parent columns and 1 child"));
    assert!(error(r#"["org", "ghost"]"#, r#"["org", "item"]"#).contains("`items.ghost`"));
    assert!(error(r#"["org", "id"]"#, r#"["org", "ghost"]"#).contains("`links.ghost`"));
    assert!(error("[]", "[]").contains("without columns"));
    assert!(
        translate(
            &related(r#"["org", "id"]"#, r#"["org", "item"]"#),
            &compound_catalog()
        )
        .is_ok()
    );
}

/// Two `EXISTS` on the same compound to-one relationship — the
/// child's columns its composite primary key — merge into one, as
/// single-column ones do; a relationship on part of the key does not.
#[test]
fn exists_on_a_compound_key_merge_when_it_is_the_whole_key() {
    let test = |child: &str, kind: &str| {
        format!(
            r#"{{"type": "correlatedSubquery", "op": "EXISTS", "related": {{
                    "correlation": {{"parentField": ["org", "item"], "childField": {child}}},
                    "subquery": {{"table": "items", "where": {{"type": "simple", "op": "=", "left": {{"type": "column", "name": "title"}}, "right": {{"type": "literal", "value": "{kind}"}}}}}}
                }}}}"#
        )
    };
    let ast = |child: &str| -> Ast {
        serde_json::from_str(&format!(
            r#"{{"table": "links", "where": {{"type": "and", "conditions": [{}, {}]}}}}"#,
            test(child, "a"),
            test(child, "b")
        ))
        .unwrap()
    };
    let whole = translate(&ast(r#"["org", "id"]"#), &compound_catalog()).expect("translates");
    assert_eq!(whole.query.joins.len(), 1, "one edge for both tests");
    let mut pkey_reversed = compound_catalog();
    pkey_reversed = Catalog::new(
        pkey_reversed
            .tables()
            .map(|table| {
                if table.name == "items" {
                    let mut columns: Vec<DbColumn> = table.columns.values().cloned().collect();
                    columns.sort_by(|a, b| a.name.cmp(&b.name));
                    DbTable::new("items", ["id", "org"], columns)
                } else {
                    table.clone()
                }
            })
            .collect::<Vec<_>>(),
    );
    let reordered = translate(&ast(r#"["org", "id"]"#), &pkey_reversed).expect("translates");
    assert_eq!(
        reordered.query.joins.len(),
        2,
        "the key in another order is not the key"
    );
}

#[test]
fn refuses_what_it_cannot_run() {
    let like: Ast = serde_json::from_str(r#"{"table": "messages", "where": {"type": "simple", "op": "ILIKE", "left": {"type": "column", "name": "visibleTo"}, "right": {"type": "literal", "value": "%x%"}}}"#).unwrap();
    assert!(translate(&like, &catalog()).unwrap_err().contains("ILIKE"));
    let unknown: Ast = serde_json::from_str(r#"{"table": "nope"}"#).unwrap();
    assert!(
        translate(&unknown, &catalog())
            .unwrap_err()
            .contains("nope")
    );
    let not_exists: Ast = serde_json::from_str(r#"{"table": "messages", "where": {"type": "correlatedSubquery", "op": "NOT EXISTS", "related": {"correlation": {"parentField": ["conversationId"], "childField": ["conversationId"]}, "subquery": {"table": "conversations"}}}}"#).unwrap();
    assert!(
        translate(&not_exists, &catalog())
            .unwrap_err()
            .contains("NOT EXISTS")
    );
}

/// A literal compared with a JSON column is the text `jsonb` writes
/// for it, whatever its kind, because that is what the column's cells
/// hold: the support desk filters `actualFieldValue = "high"`, and the
/// cell of a matching row is `"high"` with its quotes.
#[test]
fn a_literal_against_a_json_column_is_jsonb_text() {
    let json = ValueType::Json;
    let value = |literal: Json| literal_value(&literal, &json).expect("a value");
    assert_eq!(value(serde_json::json!("high")), Value::from("\"high\""));
    assert_eq!(value(serde_json::json!(5)), Value::from("5"));
    assert_eq!(value(serde_json::json!(true)), Value::from("true"));
    assert_eq!(
        value(serde_json::json!({"b": [1, 2], "a": "x"})),
        Value::from("{\"a\": \"x\", \"b\": [1, 2]}")
    );
    assert_eq!(value(Json::Null), Value::Null);
    assert!(literal_value(&serde_json::json!("a\u{0}b"), &json).is_err());
    assert_eq!(
        literal_value(&serde_json::json!("high"), &ValueType::String).expect("a value"),
        Value::from("high"),
        "a text column still compares with the bare text"
    );
    assert_eq!(
        literal_value(&serde_json::json!(["a", 1]), &json).expect("a value"),
        Value::from("[\"a\", 1]"),
        "an array against a JSON column is one JSON value, not a list of them"
    );
}
