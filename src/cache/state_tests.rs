use super::*;
use crate::model::Value;

/// A shared state whose engine never starts.
fn scripted() -> Arc<dyn Engine> {
    Arc::new(crate::cache::engine::tests::Scripted(|_: &Shutdown| {
        Err("no engine".to_owned())
    }))
}

fn query(value: i64) -> MultiTableReadQuery {
    use crate::model::{
        ComparisonOperator, Condition, Order, OrderBy, SingleTableReadQuery, Where,
    };
    MultiTableReadQuery::single(SingleTableReadQuery::new(
        "t",
        Where::Condition(Condition::new(
            "id",
            ComparisonOperator::EQ,
            Value::Int(value),
        )),
        vec![OrderBy::new("id", Order::ASC)],
        u32::MAX,
    ))
}

#[test]
fn busy_old_transactions_cannot_refresh_source_freshness() {
    let config = CacheConfig::default();
    let shared = Shared::new(config.clone(), scripted());
    let mut state = shared.write();
    let (commands, _rx) = mpsc::channel(1);
    let (unsubscribe, _unsubscribed) = mpsc::unbounded_channel();
    state.started(Running {
        commands,
        unsubscribe,
        catalog: Arc::new(CatalogHandle::new(Catalog::new(vec![]))),
        name: "test".into(),
    });
    state.heard = Some(Instant::now());
    state.observe_source(Position(100), Instant::now() - Duration::from_secs(10));
    state.position = Position(10);
    state.confirm_samples();
    assert!(
        state.readiness(&config).is_err(),
        "a busy feed behind the source refuses"
    );
    state.position = Position(100);
    state.confirm_samples();
    assert!(
        state.readiness(&config).is_err(),
        "an old watermark alone is still stale"
    );
    state.observe_source(Position(100), Instant::now());
    assert!(state.readiness(&config).is_ok());
}

/// A restart carries every query still within its ttl, with its statement, binds and last read; an expired or immediate one is left behind.
#[test]
fn a_restart_carries_the_queries_still_within_their_ttl() {
    let shared = Shared::new(CacheConfig::default(), scripted());
    let mut state = shared.write();
    let binds: Arc<[Bind]> = Arc::from(vec![Bind {
        type_oid: 20,
        bytes: Some(1i64.to_be_bytes().to_vec()),
    }]);
    let minute = Ttl::After(Duration::from_secs(60));
    state.add_entry(
        query(1),
        8,
        0,
        Ttl::Forever,
        "forever".into(),
        binds.clone(),
    );
    state.add_entry(query(2), 8, 0, minute, "fresh".into(), Arc::from([]));
    state.add_entry(query(3), 8, 0, minute, "stale".into(), Arc::from([]));
    state.add_entry(
        query(4),
        8,
        0,
        Ttl::Immediate,
        "immediate".into(),
        Arc::from([]),
    );
    let fresh = state
        .entries
        .values()
        .find(|entry| &*entry.sql == "fresh")
        .unwrap();
    fresh.touch(50_000, minute);
    let mut carried: Vec<String> = state
        .carry(70_000)
        .iter()
        .map(|kept| kept.sql.to_string())
        .collect();
    carried.sort();
    assert_eq!(carried, ["forever", "fresh"]);
    let forever = state
        .carry(70_000)
        .into_iter()
        .find(|kept| &*kept.sql == "forever")
        .unwrap();
    assert_eq!(forever.binds, binds);
    assert_eq!(forever.usage.ttl(), Ttl::Forever);
}

#[test]
fn refused_queries_have_a_hard_count_bound() {
    let config = CacheConfig::default();
    let shared = Shared::new(config, scripted());
    let mut state = shared.write();
    for n in 0..100 {
        let (id, _) = state.add_entry(query(n), 8, 0, Ttl::Forever, "".into(), Arc::from([]));
        let sub = SubId(id);
        state.entries.get_mut(&id).unwrap().sub = Some(sub);
        state.by_sub.insert(sub, id);
        state.refuse(sub, "unsupported".into(), 8, 4096);
        assert!(state.refused.len() <= 8);
    }
}

#[test]
fn a_hydration_stops_retaining_rows_when_it_crosses_its_budget() {
    use crate::ivm::{Audience, Subs};
    let config = CacheConfig {
        max_entry_bytes: 100,
        ..CacheConfig::default()
    };
    let shared = Shared::new(config.clone(), scripted());
    let mut state = shared.write();
    let (id, _) = state.add_entry(query(1), 8, 0, Ttl::Forever, "".into(), Arc::from([]));
    let sub = SubId(id);
    state.entries.get_mut(&id).unwrap().sub = Some(sub);
    state.by_sub.insert(sub, id);
    let updates: Vec<_> = (0..100)
        .map(|n| Delta {
            table: "t".into(),
            op: DataFrameOperation::Add(
                DataFrameKey::new(HashMap::from([(
                    crate::model::ColumnName::from("id"),
                    Value::Int(n),
                )])),
                DataFrameRow::from(HashMap::from([(
                    "payload".into(),
                    Value::from("x".repeat(1000)),
                )])),
            ),
            audiences: vec![Audience {
                part: QueryPart::main(),
                subs: Subs::One(sub),
            }],
        })
        .collect();
    let ended = state.apply(&updates, &config, &shared.counters);
    assert_eq!(ended, vec![sub]);
    assert_eq!(state.bytes, 0);
    assert!(!state.entries.contains_key(&id));
}

#[test]
fn notification_before_wait_is_not_lost() {
    let shared = Shared::new(CacheConfig::default(), scripted());
    let seen = shared.epoch();
    shared.notify();
    let at = Instant::now();
    shared.wait(seen, Duration::from_secs(1));
    assert!(at.elapsed() < Duration::from_millis(100));
}
