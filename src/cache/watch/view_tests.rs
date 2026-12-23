use super::*;
use crate::compose::{Tables, compose, join};
use crate::model::{Catalog, DataFrameRow, DbColumn, ValueType};
use std::collections::BTreeMap;

fn catalog() -> Catalog {
    Catalog::new(vec![
        DbTable::new(
            "t",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::Int).with_type_oid(20),
                DbColumn::new("v", ValueType::Int).with_type_oid(20),
                DbColumn::new("u", ValueType::Int).with_type_oid(20),
            ],
        ),
        DbTable::new(
            "u",
            ["id"],
            vec![
                DbColumn::new("id", ValueType::Int).with_type_oid(20),
                DbColumn::new("name", ValueType::Int).with_type_oid(20),
            ],
        ),
    ])
}

fn row(pairs: &[(&str, i64)]) -> Arc<DataFrameRow> {
    Arc::new(DataFrameRow::from(
        pairs
            .iter()
            .map(|(column, value)| ((*column).into(), Value::Int(*value)))
            .collect::<HashMap<_, _>>(),
    ))
}

/// A small seeded generator, so a failure repeats.
struct Seeded(u64);

impl Seeded {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// The held rows of `t` and `u`, changed one row at a time by replacing it, as the engine does.
struct Held {
    t: BTreeMap<i64, Arc<DataFrameRow>>,
    u: BTreeMap<i64, Arc<DataFrameRow>>,
}

impl Held {
    fn step(&mut self, random: &mut Seeded) {
        let id = i64::try_from(random.below(40)).unwrap();
        let v = i64::try_from(random.below(6)).unwrap();
        let u = i64::try_from(random.below(5)).unwrap();
        match random.below(10) {
            0..=1 => {
                self.t.remove(&id);
            }
            2 => {
                self.u.insert(u, row(&[("id", u), ("name", v)]));
            }
            3 => {
                self.u.remove(&u);
            }
            _ => {
                self.t.insert(id, row(&[("id", id), ("v", v), ("u", u)]));
            }
        }
    }

    /// The rows of each node of `select`, in an order that changes from call to call, as a hash map's would.
    fn tables(&self, select: &Select, random: &mut Seeded) -> Tables {
        select
            .nodes
            .iter()
            .map(|node| {
                let mut rows: Vec<_> = match node.table.as_str() {
                    "t" => self.t.values().cloned().collect(),
                    _ => self.u.values().cloned().collect(),
                };
                for at in (1..rows.len()).rev() {
                    rows.swap(at, usize::try_from(random.below(at as u64 + 1)).unwrap());
                }
                rows
            })
            .collect()
    }
}

/// Rows by key, as a subscriber that applies every change holds them.
type Copy = HashMap<Key, Vec<Value>>;

fn apply(copy: &mut Copy, changes: &[(Key, Net)], at: Position) {
    for (key, net) in changes {
        assert_eq!(net.at(), at);
        match net {
            Net::Entered { new, .. } => {
                assert!(
                    copy.insert(key.clone(), new.values().to_vec()).is_none(),
                    "entered twice"
                );
            }
            Net::Changed { old, new, .. } => {
                let held = copy
                    .insert(key.clone(), new.values().to_vec())
                    .expect("held");
                assert_eq!(held, old.values(), "the old row is the one held");
                assert_ne!(old.values(), new.values(), "a change changes the row");
            }
            Net::Left { old, .. } => {
                assert_eq!(copy.remove(key).expect("held"), old.values());
            }
        }
    }
}

/// Changes many rows over many steps and checks every view is the statement's answer and every change set takes a copy from one view to the next.
fn follow(sql: &str, seed: u64) {
    let catalog = catalog();
    let select = crate::parser::parse_select(sql, &[], &catalog).unwrap();
    let tables: Vec<&DbTable> = select
        .nodes
        .iter()
        .map(|node| catalog.table(node.table.as_str()).unwrap())
        .collect();
    let rule = KeyRule::of(&select, &tables);
    let (projected, columns) = crate::cache::rows::projected_columns(&select, &tables).unwrap();
    let shape = Shape {
        columns: columns.into(),
        select: &select,
        projected: &projected,
        rule: &rule,
        tables: &tables,
        max_bytes: usize::MAX,
    };
    let mut random = Seeded(seed);
    let mut held = Held {
        t: BTreeMap::new(),
        u: BTreeMap::new(),
    };
    let mut view = View::empty();
    let mut copy = Copy::new();
    for step in 0..400u128 {
        held.step(&mut random);
        let joined = join(
            held.tables(&select, &mut random),
            &select,
            tables.len(),
            usize::MAX,
            usize::MAX,
        )
        .unwrap();
        let (next, changes) = view.next(&shape, joined, Position(step)).unwrap();
        apply(&mut copy, &changes, Position(step));
        let answer = compose(
            held.tables(&select, &mut random),
            &select,
            &tables,
            usize::MAX,
            usize::MAX,
        )
        .unwrap();
        let window = crate::compose::window(answer.len(), &select);
        let expected: Vec<(Key, Vec<Value>)> = answer[window]
            .iter()
            .map(|joined| {
                let values = held_values(&shape, joined);
                (rule.key_of(joined, &tables).unwrap(), values)
            })
            .collect();
        let got: Vec<(Key, Vec<Value>)> = next
            .ordered()
            .map(|(key, row)| (key, row.values().to_vec()))
            .collect();
        assert_eq!(
            got, expected,
            "step {step}: the view is the statement's answer in its order"
        );
        assert_eq!(copy.len(), got.len(), "step {step}");
        for (key, values) in &got {
            assert_eq!(
                copy.get(key),
                Some(values),
                "step {step}: the copy follows the view"
            );
        }
        view = next;
    }
}

fn held_values(shape: &Shape<'_>, joined: &Joined) -> Vec<Value> {
    super::held(shape, joined).unwrap().row.values().to_vec()
}

#[test]
fn a_whole_table_is_followed() {
    follow("SELECT id, v FROM t", 0x5eed);
}

#[test]
fn an_ordered_window_is_followed_as_rows_move_in_and_out() {
    for seed in [1, 2, 3] {
        follow("SELECT id, v FROM t ORDER BY v DESC LIMIT 7 OFFSET 2", seed);
    }
}

#[test]
fn a_left_join_is_followed_as_its_other_side_comes_and_goes() {
    for seed in [4, 5] {
        follow(
            "SELECT t.id, t.v, u.name FROM t LEFT JOIN u ON u.id = t.u ORDER BY u.name, t.v LIMIT 10",
            seed,
        );
    }
}

#[test]
fn an_inner_join_is_followed() {
    follow("SELECT t.id, u.name FROM t JOIN u ON u.id = t.u", 6);
}

#[test]
fn an_unchanged_row_is_reused_not_rebuilt() {
    let catalog = catalog();
    let select = crate::parser::parse_select("SELECT id, v FROM t", &[], &catalog).unwrap();
    let tables = vec![catalog.table("t").unwrap()];
    let rule = KeyRule::of(&select, &tables);
    let (projected, columns) = crate::cache::rows::projected_columns(&select, &tables).unwrap();
    let shape = Shape {
        columns: columns.into(),
        select: &select,
        projected: &projected,
        rule: &rule,
        tables: &tables,
        max_bytes: usize::MAX,
    };
    let a = row(&[("id", 1), ("v", 1)]);
    let b = row(&[("id", 2), ("v", 2)]);
    let first = join(
        vec![vec![a.clone(), b.clone()]],
        &select,
        1,
        usize::MAX,
        usize::MAX,
    )
    .unwrap();
    let (view, _) = View::empty().next(&shape, first, Position(1)).unwrap();
    // The same values in a new allocation are a replaced row: rebuilt, and not a change.
    let b2 = row(&[("id", 2), ("v", 2)]);
    let second = join(vec![vec![b2, a]], &select, 1, usize::MAX, usize::MAX).unwrap();
    let (next, changes) = view.next(&shape, second, Position(2)).unwrap();
    assert!(changes.is_empty());
    assert!(
        Arc::ptr_eq(&view.rows[0].row.0, &next.rows[0].row.0),
        "the kept row is shared"
    );
    assert!(
        !Arc::ptr_eq(&view.rows[1].row.0, &next.rows[1].row.0),
        "the replaced row is rebuilt"
    );
}

#[test]
fn a_view_over_its_budget_is_refused() {
    let catalog = catalog();
    let select = crate::parser::parse_select("SELECT id, v FROM t", &[], &catalog).unwrap();
    let tables = vec![catalog.table("t").unwrap()];
    let rule = KeyRule::of(&select, &tables);
    let (projected, columns) = crate::cache::rows::projected_columns(&select, &tables).unwrap();
    let shape = Shape {
        columns: columns.into(),
        select: &select,
        projected: &projected,
        rule: &rule,
        tables: &tables,
        max_bytes: 100,
    };
    let rows = (0..10).map(|id| row(&[("id", id), ("v", id)])).collect();
    let joined = join(vec![rows], &select, 1, usize::MAX, usize::MAX).unwrap();
    assert!(View::empty().next(&shape, joined, Position(1)).is_err());
}

#[test]
fn a_count_changes_its_one_row() {
    let columns: Arc<[CachedColumn]> = Arc::from(Vec::new());
    let (one, entered) = View::empty()
        .counted(
            columns.clone(),
            Box::new([Value::Int(1)]),
            0..1,
            Position(1),
        )
        .unwrap();
    assert!(matches!(entered.as_slice(), [(_, Net::Entered { .. })]));
    let (_, same) = one
        .counted(
            columns.clone(),
            Box::new([Value::Int(1)]),
            0..1,
            Position(2),
        )
        .unwrap();
    assert!(same.is_empty());
    let (_, changed) = one
        .counted(
            columns.clone(),
            Box::new([Value::Int(2)]),
            0..1,
            Position(3),
        )
        .unwrap();
    assert!(matches!(changed.as_slice(), [(_, Net::Changed { .. })]));
    let (empty, _) = one
        .counted(columns, Box::new([Value::Int(2)]), 1..1, Position(4))
        .unwrap();
    assert_eq!((empty.len(), empty.bytes()), (0, 0));
    assert!(empty.ordered().next().is_none());
}
