use super::*;
use crate::cache::CacheConfig;
use crate::cache::engine::tests::Scripted;
use crate::cache::state::Running;
use crate::model::{Catalog, DbColumn, ValueType};

/// A cache running on a table `t (id, n)`, with no engine behind it.
fn running() -> (Arc<Shared>, Arc<Catalog>) {
    let engine = Scripted(|_: &crate::shutdown::Shutdown| Err("no engine".to_owned()));
    let shared = Arc::new(Shared::new(CacheConfig::default(), Arc::new(engine)));
    let catalog = Arc::new(Catalog::new(vec![DbTable::new(
        "t",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int).with_type_oid(20),
            DbColumn::new("n", ValueType::Int).with_type_oid(20),
        ],
    )]));
    let (commands, _) = tokio::sync::mpsc::channel(1);
    let (unsubscribe, _) = tokio::sync::mpsc::unbounded_channel();
    shared.write().started(Running {
        commands,
        unsubscribe,
        catalog: catalog.clone(),
        name: "test".into(),
    });
    (shared, catalog)
}

/// Watches `sql`, whose query is kept with no rows, and returns its entry too.
fn watch(shared: &Shared, catalog: &Arc<Catalog>, sql: &str) -> (Arc<Subscriber>, u64) {
    let select = Arc::new(crate::parser::parse_select(sql, &[], catalog).expect(sql));
    let id = {
        let mut state = shared.write();
        let kept = state.entry_of(&select.query);
        let id = kept.unwrap_or_else(|| {
            let query = select.query.clone();
            state
                .add_entry(query, 8, 0, Ttl::Immediate, sql.into(), Arc::from([]))
                .0
        });
        state.entries.get_mut(&id).expect("kept").fill = Fill::Ready;
        id
    };
    let version = CatalogVersion::of(catalog);
    let tables = [catalog.table("t").expect("t")];
    let subscriber = subscribe(shared, sql, &[], &select, &version, &tables, &"test".into());
    (subscriber.expect("watched"), id)
}

/// Two statements that return different columns of one query share its entry, which stays kept until both Watches end.
#[test]
fn a_query_stays_watched_until_its_last_watch_ends() {
    let (shared, catalog) = running();
    let (first, id) = watch(&shared, &catalog, "SELECT id FROM t");
    let (second, same) = watch(&shared, &catalog, "SELECT id, n FROM t");
    assert_eq!(id, same, "one entry answers both");
    let watched = || shared.read().entries[&id].watched;
    assert!(watched());

    drop(first);
    advance(&shared);
    assert!(watched(), "the other Watch still reads the query");
    drop(second);
    advance(&shared);
    assert!(!watched(), "nobody reads the query any more");
}

/// A Watch sends what a read returns, so a count its `OFFSET` skips has no row.
#[test]
fn a_watched_count_keeps_its_limit_and_offset() {
    let (shared, catalog) = running();
    for (sql, rows) in [
        ("SELECT COUNT(*) FROM t", 1),
        ("SELECT COUNT(*) FROM t OFFSET 1", 0),
        ("SELECT COUNT(*) FROM t LIMIT 0", 0),
    ] {
        let (subscriber, _) = watch(&shared, &catalog, sql);
        assert_eq!(shared.watches().status()[0].rows, rows, "{sql}");
        drop(subscriber);
        advance(&shared);
    }
}
