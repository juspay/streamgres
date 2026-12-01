use streamgres::client::protocol::ClientSchema;
use streamgres::client::schema::*;
use streamgres::model::{Catalog, ValueType};

use streamgres::model::{DbColumn, DbTable};

/// A catalog of one table with a column of every kind the wire
/// carries.
fn catalog() -> Catalog {
    Catalog::new([DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::String),
            DbColumn::new("points", ValueType::Int),
            DbColumn::new("score", ValueType::Float),
            DbColumn::new("open", ValueType::Bool),
            DbColumn::new("createdAt", ValueType::Timestamp),
            DbColumn::new("meta", ValueType::Json),
            DbColumn::new("labels", ValueType::List(Box::new(ValueType::String))),
            DbColumn::new("serverOnly", ValueType::String),
        ],
    )])
}

/// A client schema from its JSON, as `initConnection` carries it.
fn schema(json: serde_json::Value) -> ClientSchema {
    serde_json::from_value(json).expect("a client schema")
}

/// A schema that names a subset of what the server has, each column as
/// the type it travels as, is served; what the server has beyond it is
/// no mismatch.
#[test]
fn a_fitting_schema_is_served() {
    let fitting = schema(serde_json::json!({"tables": {"tickets": {
        "columns": {
            "id": {"type": "string"}, "points": {"type": "number"},
            "score": {"type": "number"}, "open": {"type": "boolean"},
            "createdAt": {"type": "number"}, "meta": {"type": "json"},
            "labels": {"type": "json"}
        },
        "primaryKey": ["id"]
    }}}));
    assert_eq!(mismatches(&catalog(), &fitting), Vec::<String>::new());
    assert_eq!(
        mismatches(&catalog(), &ClientSchema::default()),
        Vec::<String>::new()
    );
}

/// Each of zero-cache's four refusals: a table the server lacks, a
/// column it lacks, a column of another type, a primary key that is
/// not the table's (or none at all); every finding is reported, in
/// name order.
#[test]
fn every_mismatch_is_reported() {
    let ahead = schema(serde_json::json!({"tables": {
        "sdlc_repos": {"columns": {"id": {"type": "string"}}, "primaryKey": ["id"]},
        "tickets": {
            "columns": {
                "id": {"type": "string"},
                "pullRequestId": {"type": "string"},
                "createdAt": {"type": "string"},
                "open": {"type": "number"}
            },
            "primaryKey": ["points"]
        }
    }}));
    let found = mismatches(&catalog(), &ahead);
    assert_eq!(found.len(), 5, "{found:#?}");
    assert!(found[0].contains("\"sdlc_repos\" table does not exist"));
    assert!(found[1].contains("\"createdAt\" column's upstream type \"number\""));
    assert!(found[1].contains("client type \"string\""));
    assert!(found[2].contains("\"open\" column's upstream type \"boolean\""));
    assert!(found[3].contains("\"pullRequestId\" column does not exist"));
    assert!(found[4].contains("primaryKey <points>"));

    let keyless = schema(serde_json::json!({"tables": {"tickets": {
        "columns": {"id": {"type": "string"}}
    }}}));
    let found = mismatches(&catalog(), &keyless);
    assert_eq!(found.len(), 1);
    assert!(found[0].contains("does not specify a primary key"));
}

/// A compound key is compared as a set, as zero-cache compares it.
#[test]
fn a_compound_key_matches_in_any_order() {
    let catalog = Catalog::new([DbTable::new(
        "members",
        ["channelId", "userId"],
        vec![
            DbColumn::new("channelId", ValueType::String),
            DbColumn::new("userId", ValueType::String),
        ],
    )]);
    let client = schema(serde_json::json!({"tables": {"members": {
        "columns": {"userId": {"type": "string"}, "channelId": {"type": "string"}},
        "primaryKey": ["userId", "channelId"]
    }}}));
    assert_eq!(mismatches(&catalog, &client), Vec::<String>::new());
}
