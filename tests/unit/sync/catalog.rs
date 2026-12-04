use std::sync::Arc;
use streamgres::model::{Catalog, DbColumn, DbTable};
use streamgres::sync::catalog::*;

use streamgres::model::ValueType;

/// A widened table's columns keep their source types and their
/// declared order, the new one last.
#[test]
fn a_widened_table_keeps_what_its_columns_carry() {
    let tickets = DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int).with_type_oid(20),
            DbColumn::new("title", ValueType::String).with_type_oid(25),
            DbColumn::new("state", ValueType::String)
                .with_type_oid(99_001)
                .with_enum_type(),
        ],
    );
    let wider = with_column(&tickets, DbColumn::new("owner", ValueType::String));
    assert_eq!(wider.column("title").map(|c| c.type_oid), Some(25));
    assert!(wider.column("state").is_some_and(|c| c.enum_type));
    assert_eq!(wider.column("owner").map(|c| c.type_oid), Some(0));
    assert_eq!(
        wider
            .declared()
            .iter()
            .map(|c| c.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "title", "state", "owner"]
    );
}

/// A swap is seen by the next load and not by a snapshot already
/// taken; a table added or widened leaves the others as they were.
#[test]
fn the_handle_swaps_whole_catalogs() {
    let tickets = DbTable::new(
        "tickets",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("status", ValueType::String),
        ],
    );
    let handle = CatalogHandle::new(Catalog::new(vec![tickets.clone()]));
    let before = handle.load();
    assert!(handle.holds(&before));
    let wider = with_column(&tickets, DbColumn::new("owner", ValueType::String));
    assert_eq!(wider.pkey, tickets.pkey);
    assert!(wider.column("owner").is_some() && wider.column("status").is_some());
    assert_eq!(
        wider
            .row_schema()
            .names()
            .iter()
            .map(|c| c.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "owner", "status"],
        "the key first, then the rest by name"
    );
    let users = DbTable::new("users", ["id"], vec![DbColumn::new("id", ValueType::Int)]);
    let next = with_table(&with_table(&before, wider), users);
    handle.swap(Arc::new(next));
    assert!(!handle.holds(&before));
    let after = handle.load();
    assert!(after.table("users").is_some());
    assert!(after.table("tickets").unwrap().column("owner").is_some());
    assert!(before.table("tickets").unwrap().column("owner").is_none());
    assert_eq!(after.tables().count(), 2);
}
