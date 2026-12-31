//! Randomized check of the windowed prefix diff: many `ORDER BY … LIMIT`
//! subscriptions (ascending, descending, several columns, ties, filters)
//! under a long run of inserts, updates and deletes. After every write,
//! each client's view, built from nothing but the operations it was sent,
//! must equal the best `L` rows storage holds for its query — by order
//! value, since rows tying under an order that is not unique may stand
//! in for each other, as in SQL. Debug builds
//! also compare every diff with a whole comparison of the prefix inside
//! the engine, so this run checks the fast path step by step as well.

use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use streamgres::ivm::{SingleTableIVM, SubId, evaluate, order_cmp, order_rows};
use streamgres::model::*;
use streamgres::sync::{Local, MemoryStorage};

type Ivm = Local<SingleTableIVM, MemoryStorage>;

/// Xorshift64: a deterministic generator, so a failure replays.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x % n
    }
}

fn key(id: i64) -> DataFrameKey {
    DataFrameKey::new([("id", Value::Int(id))])
}

/// A row of `items(id, a, b)`; `a` and `b` come from small ranges, so
/// rows tie on them often.
fn row(id: i64, a: i64, b: i64) -> DataFrameRow {
    DataFrameRow::new([
        ("id", Value::Int(id)),
        ("a", Value::Int(a)),
        ("b", Value::Int(b)),
    ])
}

fn upsert(id: i64, a: i64, b: i64, insert: bool) -> WriteQuery {
    match insert {
        true => WriteQuery::INSERT(InsertQuery {
            table: TableName::from("items"),
            pkey_value: key(id),
            record: row(id, a, b),
        }),
        false => WriteQuery::UPDATE(UpdateQuery {
            table: TableName::from("items"),
            pkey_value: key(id),
            record: row(id, a, b),
        }),
    }
}

fn remove(id: i64) -> WriteQuery {
    WriteQuery::DELETE(DeleteQuery {
        table: TableName::from("items"),
        pkey_value: key(id),
    })
}

fn by(column: &str, order: Order) -> OrderBy {
    OrderBy::new(column, order)
}

/// The subscriptions under test: every order ends in the row key (a
/// unique order, which the client's queries always have), across limits
/// small and large against the table's size.
fn queries() -> Vec<SingleTableReadQuery> {
    let all = Where::AND(vec![]);
    let low_b = Where::condition("b", ComparisonOperator::LT, Value::Int(6));
    let q = |filter: &Where, order: Vec<OrderBy>, limit: u32| {
        SingleTableReadQuery::new("items", filter.clone(), order, limit)
    };
    vec![
        q(&all, vec![by("id", Order::DESC)], 1),
        q(&all, vec![by("id", Order::DESC)], 7),
        q(&all, vec![by("id", Order::ASC)], 25),
        q(&all, vec![by("a", Order::ASC), by("id", Order::ASC)], 3),
        q(&all, vec![by("a", Order::ASC), by("id", Order::ASC)], 40),
        q(&all, vec![by("a", Order::DESC), by("id", Order::ASC)], 12),
        q(
            &all,
            vec![
                by("a", Order::DESC),
                by("b", Order::ASC),
                by("id", Order::DESC),
            ],
            9,
        ),
        q(&low_b, vec![by("a", Order::ASC), by("id", Order::DESC)], 6),
        q(&low_b, vec![by("b", Order::DESC), by("id", Order::ASC)], 30),
        q(&all, vec![by("a", Order::ASC), by("id", Order::ASC)], 500),
        q(&all, vec![by("a", Order::ASC)], 3),
        q(&all, vec![by("a", Order::DESC)], 8),
        q(&low_b, vec![by("b", Order::ASC)], 5),
        q(&all, vec![by("b", Order::DESC), by("a", Order::ASC)], 20),
    ]
}

/// The keys of the best `limit` rows storage holds for `query`, in order.
fn expected(rows: &BTreeMap<i64, DataFrameRow>, query: &SingleTableReadQuery) -> Vec<DataFrameKey> {
    let mut matching: Vec<&DataFrameRow> = rows
        .values()
        .filter(|row| evaluate(&query.filter, &row.data, &mut 0))
        .collect();
    matching.sort_by(|x, y| order_rows(&query.order_by, x, y));
    matching
        .into_iter()
        .take(query.limit as usize)
        .map(|row| match row.data.get("id") {
            Some(Value::Int(id)) => key(*id),
            other => panic!("a row without an id: {other:?}"),
        })
        .collect()
}

/// One seeded run: `initial` rows, then `writes` random writes, each
/// checked against every subscription.
fn run(seed: u64, initial: i64, writes: usize) {
    let mut rng = Rng(seed);
    let storage = Rc::new(MemoryStorage::new());
    let mut rows: BTreeMap<i64, DataFrameRow> = BTreeMap::new();
    let mut next_id = 0i64;
    for _ in 0..initial {
        let (a, b) = (rng.below(10) as i64, rng.below(10) as i64);
        let write = upsert(next_id, a, b, true);
        storage.apply(&write);
        rows.insert(next_id, row(next_id, a, b));
        next_id += 1;
    }
    let mut ivm: Ivm = Local::new(SingleTableIVM::new(), storage.clone());
    let queries = queries();
    let mut views: HashMap<SubId, (usize, HashMap<DataFrameKey, DataFrameRow>)> = HashMap::new();
    for (index, query) in queries.iter().enumerate() {
        let (sub, snapshot) = ivm.register_query(query.clone());
        let mut view = HashMap::new();
        for delta in &snapshot {
            if let DataFrameOperation::Add(key, image) = &delta.op {
                view.insert(key.clone(), image.clone());
            }
        }
        views.insert(sub, (index, view));
    }

    for step in 0..writes {
        let ids: Vec<i64> = rows.keys().copied().collect();
        let write = match rng.below(10) {
            0..=3 => {
                let (a, b) = (rng.below(10) as i64, rng.below(10) as i64);
                next_id += 1;
                rows.insert(next_id, row(next_id, a, b));
                upsert(next_id, a, b, true)
            }
            4..=6 if !ids.is_empty() => {
                let id = ids[rng.below(ids.len() as u64) as usize];
                let (a, b) = (rng.below(10) as i64, rng.below(10) as i64);
                rows.insert(id, row(id, a, b));
                upsert(id, a, b, false)
            }
            _ if !ids.is_empty() => {
                let id = ids[rng.below(ids.len() as u64) as usize];
                rows.remove(&id);
                remove(id)
            }
            _ => continue,
        };
        storage.apply(&write);
        for delta in ivm.incremental_update(&write) {
            for target in delta.targets() {
                let (_, view) = views.get_mut(&target.sub).expect("a known subscription");
                match &delta.op {
                    DataFrameOperation::Add(key, image) => {
                        view.insert(key.clone(), image.clone());
                    }
                    DataFrameOperation::Delete(key, _) => {
                        view.remove(key);
                    }
                }
            }
        }
        for (index, view) in views.values() {
            let query = &queries[*index];
            let want = expected(&rows, query);
            let mut have: Vec<&DataFrameRow> = view.values().collect();
            have.sort_by(|x, y| order_rows(&query.order_by, x, y));
            let have: Vec<DataFrameKey> = have
                .into_iter()
                .map(|row| match row.data.get("id") {
                    Some(Value::Int(id)) => key(*id),
                    other => panic!("a row without an id: {other:?}"),
                })
                .collect();
            let values = |keys: &[DataFrameKey], image: &dyn Fn(i64) -> Option<DataFrameRow>| {
                keys.iter()
                    .map(|key| {
                        let id = match key.pkey_value.get("id") {
                            Some(Value::Int(id)) => *id,
                            _ => -1,
                        };
                        let image = image(id);
                        query
                            .order_by
                            .iter()
                            .map(|clause| {
                                image
                                    .as_ref()
                                    .and_then(|row| row.data.get(&clause.column).cloned())
                            })
                            .collect::<Vec<_>>()
                    })
                    .collect::<Vec<_>>()
            };
            let shown = |id: i64| view.get(&key(id)).cloned();
            let stored = |id: i64| rows.get(&id).cloned();
            if values(&have, &shown) != values(&want, &stored) {
                let show = |keys: &[DataFrameKey]| -> Vec<String> {
                    keys.iter()
                        .map(|key| {
                            let id = match key.pkey_value.get("id") {
                                Some(Value::Int(id)) => *id,
                                _ => -1,
                            };
                            let r = &rows.get(&id).map(|r| r.data.to_map());
                            format!(
                                "{id}:{:?}",
                                r.as_ref()
                                    .map(|m| (m.get("a").cloned(), m.get("b").cloned()))
                            )
                        })
                        .collect()
                };
                panic!(
                    "seed {seed:#x}, step {step} after {write:?}: query {index} ({:?} limit {}) shows the wrong rows\n have {:?}\n want {:?}",
                    query
                        .order_by
                        .iter()
                        .map(|o| format!("{} {:?}", o.column, o.direction))
                        .collect::<Vec<_>>(),
                    query.limit,
                    show(&have),
                    show(&want)
                );
            }
            for (key, image) in view {
                let id = match key.pkey_value.get("id") {
                    Some(Value::Int(id)) => *id,
                    _ => unreachable!(),
                };
                assert_eq!(
                    Some(image),
                    rows.get(&id),
                    "seed {seed:#x}, step {step}: query {index} shows a stale image of {id}"
                );
            }
        }
    }
}

/// A small table, so limits reach past it and windows run dry often.
#[test]
fn windows_stay_exact_over_a_small_table() {
    for seed in [
        0x9E37_79B9_7F4A_7C15,
        0xD1B5_4A32_D192_ED03,
        0x2545_F491_4F6C_DD1D,
    ] {
        run(seed, 30, 1_500);
    }
}

/// A larger table, so windows fill, evict and refill.
#[test]
fn windows_stay_exact_over_a_larger_table() {
    for seed in [0x1234_5678_9ABC_DEF1, 0x0FED_CBA9_8765_4321] {
        run(seed, 400, 2_000);
    }
}

/// Under an order that is not unique, a held row tying the frontier is as
/// good as any row storage holds at that value: when an update moves a
/// shown row down to tie the frontier, the page is complete, with the
/// held tie in the freed seat, and no refill is asked for (one would
/// trade tying rows in and out of the window forever, as nothing better
/// than the frontier exists to fetch).
#[test]
fn a_page_ending_in_ties_with_the_frontier_needs_no_refill() {
    let storage = Rc::new(MemoryStorage::new());
    for id in 1..=8 {
        storage.apply(&upsert(id, if id <= 3 { 1 } else { 2 }, 0, true));
    }
    let mut ivm: Ivm = Local::new(SingleTableIVM::new(), storage.clone());
    let (sub, _) = ivm.register_query(SingleTableReadQuery::new(
        "items",
        Where::AND(vec![]),
        vec![by("a", Order::ASC)],
        3,
    ));
    let refills = ivm.engine().stats().window_refills;

    let write = upsert(1, 2, 0, false);
    storage.apply(&write);
    ivm.incremental_update(&write);

    let mut shown: Vec<Value> = ivm
        .engine()
        .rows_for(sub)
        .expect("registered")
        .values()
        .map(|row| row.data["a"].clone())
        .collect();
    shown.sort_by(order_cmp);
    assert_eq!(shown, [Value::Int(1), Value::Int(1), Value::Int(2)]);
    assert_eq!(
        ivm.engine().stats().window_refills,
        refills,
        "the held ties fill the page: nothing better is left to read"
    );
}
