use super::*;
use crate::cache::CacheConfig;
use crate::cache::engine::tests::{Scripted, catalog};
use crate::cache::state::Running;

/// A cache running on the table `t (id, n)`, with no engine behind it.
fn running() -> Shared {
    let engine = Scripted(|_: &crate::shutdown::Shutdown| Err("no engine".to_owned()));
    let shared = Shared::new(CacheConfig::default(), Arc::new(engine));
    shared.write().started(Running {
        commands: tokio::sync::mpsc::channel(1).0,
        unsubscribe: tokio::sync::mpsc::unbounded_channel().0,
        catalog: catalog(),
        name: "test".into(),
    });
    shared
}

/// Watches `sql`, whose query is kept with no rows, and returns its entry too.
fn watch(shared: &Shared, sql: &str) -> (Arc<Subscriber>, u64) {
    let catalog = catalog();
    let select = Arc::new(crate::parser::parse_select(sql, &[], &catalog).expect(sql));
    let mut state = shared.write();
    let id = state.entry_of(&select.query).unwrap_or_else(|| {
        let query = select.query.clone();
        let added = state.add_entry(query, 8, 0, Ttl::Immediate, sql.into(), Arc::from([]));
        added.0
    });
    state.entries.get_mut(&id).expect("kept").fill = Fill::Ready;
    drop(state);
    let version = CatalogVersion::of(&catalog);
    let tables = [catalog.table("t").expect("t")];
    let subscriber = subscribe(shared, sql, &[], &select, &version, &tables, &"test".into());
    (subscriber.expect("watched"), id)
}

/// Statements that return different columns of one query share its entry, which stays kept until their last Watch ends.
#[test]
fn a_query_stays_watched_until_its_last_watch_ends() {
    let shared = running();
    let (first, id) = watch(&shared, "SELECT id FROM t");
    let (second, same) = watch(&shared, "SELECT id, n FROM t");
    assert_eq!(id, same, "one entry answers both");
    drop(first);
    advance(&shared);
    assert!(shared.read().entries[&id].watched);
    drop(second);
    advance(&shared);
    assert!(!shared.read().entries[&id].watched);
}

/// A Watch sends what a read returns, so a count its `LIMIT` or `OFFSET` skips has no row.
#[test]
fn a_watched_count_keeps_its_limit_and_offset() {
    for (window, rows) in [("", 1), (" OFFSET 1", 0), (" LIMIT 0", 0)] {
        let shared = running();
        let _watch = watch(&shared, &format!("SELECT COUNT(*) FROM t{window}"));
        assert_eq!(shared.watches().status()[0].rows, rows, "{window}");
    }
}
