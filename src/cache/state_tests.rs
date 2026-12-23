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
            ComparisonOperator::Eq,
            Value::Int(value),
        )),
        vec![OrderBy::new("id", Order::Asc)],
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
        catalog: Arc::new(Catalog::new(vec![])),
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

/// A change of row `n` of the entry's main part, for `sub`.
fn change(sub: SubId, n: i64, add: bool) -> Delta {
    use crate::ivm::{Audience, Subs};
    let key = DataFrameKey::new(HashMap::from([(
        crate::model::ColumnName::from("id"),
        Value::Int(n),
    )]));
    let row = DataFrameRow::from(HashMap::from([("id".into(), Value::Int(n))]));
    Delta {
        table: "t".into(),
        op: if add {
            DataFrameOperation::Add(key, row)
        } else {
            DataFrameOperation::Delete(key, row)
        },
        audiences: vec![Audience {
            part: QueryPart::main(),
            subs: Subs::One(sub),
        }],
    }
}

/// The ids an entry's main part holds, sorted.
fn held(state: &State, id: u64) -> Vec<i64> {
    let mut ids: Vec<i64> = state.entries[&id]
        .parts
        .get(&QueryPart::main())
        .map(|rows| {
            rows.keys()
                .map(|key| match key.pkey_value["id"] {
                    Value::Int(n) => n,
                    ref other => panic!("an int id, got {other:?}"),
                })
                .collect()
        })
        .unwrap_or_default();
    ids.sort_unstable();
    ids
}

/// A settling entry keeps its rows as they last were exact, holding the changes back, and applies them in order once it settles.
#[test]
fn a_settling_entry_holds_its_changes_back_until_it_settles() {
    let config = CacheConfig::default();
    let shared = Shared::new(config.clone(), scripted());
    let mut state = shared.write();
    let (id, _) = state.add_entry(query(1), 8, 0, Ttl::Forever, "".into(), Arc::from([]));
    let sub = SubId(id);
    state.entries.get_mut(&id).unwrap().sub = Some(sub);
    state.by_sub.insert(sub, id);
    state.apply(
        &[change(sub, 1, true), change(sub, 2, true)],
        &config,
        &shared.counters,
    );
    state.absorb(Notice::Hydrated(vec![sub]), &config, &shared.counters);
    assert_eq!(held(&state, id), vec![1, 2]);

    state.absorb(Notice::Unsettled(vec![sub]), &config, &shared.counters);
    let generation = state.entries[&id].generation;
    state.apply(
        &[change(sub, 1, false), change(sub, 3, true)],
        &config,
        &shared.counters,
    );
    assert_eq!(
        held(&state, id),
        vec![1, 2],
        "reads see the rows as they last were exact"
    );
    assert_eq!(state.entries[&id].generation, generation);

    state.absorb(Notice::Hydrated(vec![sub]), &config, &shared.counters);
    assert_eq!(
        held(&state, id),
        vec![2, 3],
        "settled, the held-back changes apply in order"
    );
    assert!(matches!(state.entries[&id].fill, Fill::Ready));
}

/// Changes held back past the row limit are applied at once, and the entry's reads wait for it to settle.
#[test]
fn a_settling_entry_applies_its_changes_once_they_pass_the_row_limit() {
    let config = CacheConfig {
        max_rows_per_query: 2,
        ..CacheConfig::default()
    };
    let shared = Shared::new(config.clone(), scripted());
    let mut state = shared.write();
    let (id, _) = state.add_entry(query(1), 8, 0, Ttl::Forever, "".into(), Arc::from([]));
    let sub = SubId(id);
    state.entries.get_mut(&id).unwrap().sub = Some(sub);
    state.by_sub.insert(sub, id);
    state.absorb(Notice::Hydrated(vec![sub]), &config, &shared.counters);
    state.absorb(Notice::Unsettled(vec![sub]), &config, &shared.counters);
    let changes: Vec<Delta> = (1..=4).map(|n| change(sub, n, true)).collect();
    state.apply(&changes, &config, &shared.counters);
    assert_eq!(held(&state, id), vec![1, 2, 3, 4]);
    assert!(matches!(state.entries[&id].fill, Fill::Settling(_, None)));
}

/// Changes held back count towards the memory limits, and are applied early rather than kept past them.
#[test]
fn changes_held_back_while_settling_are_weighed() {
    let config = CacheConfig::default();
    let shared = Shared::new(config.clone(), scripted());
    let mut state = shared.write();
    let (id, _) = state.add_entry(query(1), 8, 0, Ttl::Forever, "".into(), Arc::from([]));
    let sub = SubId(id);
    state.entries.get_mut(&id).unwrap().sub = Some(sub);
    state.by_sub.insert(sub, id);
    let row = [change(sub, 1, true)];
    state.apply(&row, &config, &shared.counters);
    state.absorb(Notice::Hydrated(vec![sub]), &config, &shared.counters);
    let settled = state.bytes;
    state.absorb(Notice::Unsettled(vec![sub]), &config, &shared.counters);
    state.apply(&row, &config, &shared.counters);
    let once = state.bytes - settled;
    assert!(once > 0, "a change held back weighs something");

    let tight = CacheConfig {
        max_entry_bytes: settled + once,
        ..config
    };
    state.apply(&row, &tight, &shared.counters);
    assert!(matches!(state.entries[&id].fill, Fill::Settling(_, None)));
    assert_eq!(
        state.bytes, settled,
        "applied, the changes of one row weigh as that row"
    );
    assert_eq!(state.entries[&id].bytes, settled);
}
