use super::*;
use crate::model::{DbColumn, DbTable, ValueType};

#[test]
fn authorization_expires_even_when_catalog_is_unchanged() {
    let version = CatalogVersion::of(&Arc::new(Catalog::new(vec![])));
    let checked = Instant::now() - AUTHORIZATION_TTL;
    let reader = Reader::checked_at("[]", version.clone(), checked);
    assert!(!reader.is_current(&version));
}

#[test]
fn exclusions_preserve_every_character_and_fail_closed() {
    let version = CatalogVersion::of(&Arc::new(Catalog::new(Vec::new())));
    let name = "secret\u{1f}rows\"\\tail";
    let encoded = serde_json::to_string(&vec![name]).unwrap();
    let reader = Reader::new(&encoded, version.clone());
    assert!(reader.refuses(&TableName::from(name)).is_some());
    assert!(reader.refuses(&TableName::from("other")).is_none());
    for invalid in ["", "null", "{}", "[null]", "secret\u{1f}rows"] {
        let reader = Reader::new(invalid, version.clone());
        assert!(reader.refuses(&TableName::from("any_table")).is_some());
    }
}

#[test]
fn a_check_names_each_table_as_statements_do() {
    let catalog = Arc::new(Catalog::new(vec![
        DbTable::new("orders", ["id"], vec![DbColumn::new("id", ValueType::Int)]),
        DbTable::new(
            "billing.invoices",
            ["id"],
            vec![DbColumn::new("id", ValueType::Int)],
        ),
    ]));
    let check = ReaderCheck::of(&catalog);
    let at = check
        .names
        .iter()
        .position(|name| name == "orders")
        .unwrap();
    assert_eq!(check.as_written[at], "\"orders\"");
    assert_eq!(check.qualified[at], "\"public\".\"orders\"");
    let at = check
        .names
        .iter()
        .position(|name| name == "billing.invoices")
        .unwrap();
    assert_eq!(check.as_written[at], "\"billing\".\"invoices\"");
    assert_eq!(check.qualified[at], "\"billing\".\"invoices\"");
}

#[test]
fn a_reader_is_refused_its_excluded_tables() {
    let catalog = Arc::new(Catalog::new(Vec::new()));
    let version = CatalogVersion::of(&catalog);
    let reader = Reader::new(r#"["orders", "billing.invoices"]"#, version.clone());
    assert!(reader.refuses(&TableName::from("orders")).is_some());
    assert!(
        reader
            .refuses(&TableName::from("billing.invoices"))
            .is_some()
    );
    assert!(reader.refuses(&TableName::from("users")).is_none());
    assert!(
        Reader::new("[]", version.clone())
            .refuses(&TableName::from("orders"))
            .is_none()
    );
    assert!(reader.is_current(&version));
}
