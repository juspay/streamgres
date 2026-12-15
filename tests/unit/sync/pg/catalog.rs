use streamgres::model::ValueType;
use streamgres::sync::pg::catalog::*;

/// The mapping follows the protocol's: times are numbers, json and arrays are
/// json, enums are strings, bytea is left out.
#[test]
fn types_map_like_the_protocol() {
    assert_eq!(
        value_type("timestamp without time zone", "timestamp"),
        Some(ValueType::Timestamp)
    );
    assert_eq!(value_type("date", "date"), Some(ValueType::Timestamp));
    assert_eq!(value_type("jsonb", "jsonb"), Some(ValueType::Json));
    assert_eq!(
        value_type("ARRAY", "_text"),
        Some(ValueType::List(Box::new(ValueType::String)))
    );
    assert_eq!(
        value_type("USER-DEFINED", "TicketStatus"),
        Some(ValueType::String)
    );
    assert_eq!(value_type("bigint", "int8"), Some(ValueType::Int));
    assert_eq!(value_type("numeric", "numeric"), Some(ValueType::Numeric));
    assert_eq!(value_type("bytea", "bytea"), None);
    assert_eq!(table_name("public", "tickets"), "tickets");
    assert_eq!(
        table_name("streamgres_0", "clients"),
        "streamgres_0.clients"
    );
}
