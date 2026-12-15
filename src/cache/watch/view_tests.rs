use super::*;
use crate::cache::watch::key::encode;
use crate::model::ColumnName;

fn columns() -> Arc<[CachedColumn]> {
    Arc::from(vec![
        CachedColumn {
            name: ColumnName::from("id"),
            type_oid: 20,
            enum_type: false,
        },
        CachedColumn {
            name: ColumnName::from("v"),
            type_oid: 20,
            enum_type: false,
        },
    ])
}

/// A view of `(id, v)` rows keyed by id.
fn view(rows: &[(i64, i64)]) -> View {
    let all: Arc<[Box<[Value]>]> = rows
        .iter()
        .map(|(id, v)| vec![Value::Int(*id), Value::Int(*v)].into_boxed_slice())
        .collect();
    let keys = rows
        .iter()
        .map(|(id, _)| encode(&[Value::Int(*id)]).expect("key"))
        .collect();
    View::new(columns(), all, 0..rows.len(), keys, 0).expect("view")
}

/// The diff as `(id, kind)` pairs, sorted.
fn kinds(changes: Vec<(Key, Net)>) -> Vec<(String, &'static str)> {
    let mut kinds: Vec<_> = changes
        .into_iter()
        .map(|(key, net)| {
            let kind = match net {
                Net::Entered { .. } => "entered",
                Net::Changed { .. } => "changed",
                Net::Left { .. } => "left",
            };
            (key.to_string(), kind)
        })
        .collect();
    kinds.sort();
    kinds
}

#[test]
fn the_diff_holds_only_the_rows_that_differ() {
    let old = view(&[(1, 10), (2, 20), (3, 30)]);
    let new = view(&[(2, 20), (3, 31), (4, 40)]);
    let changes = old.diff(&new, Position(5));
    assert!(changes.iter().all(|(_, net)| net.at() == Position(5)));
    assert_eq!(
        kinds(changes),
        vec![
            ("(1)".to_owned(), "left"),
            ("(3)".to_owned(), "changed"),
            ("(4)".to_owned(), "entered"),
        ]
    );
}

#[test]
fn a_view_against_itself_has_no_changes() {
    let old = view(&[(1, 10), (2, 20)]);
    assert!(old.diff(&old.clone(), Position(1)).is_empty());
    assert!(old.diff(&view(&[(1, 10), (2, 20)]), Position(1)).is_empty());
}

#[test]
fn two_rows_with_one_key_are_refused() {
    let all: Arc<[Box<[Value]>]> = Arc::from(vec![
        vec![Value::Int(1)].into_boxed_slice(),
        vec![Value::Int(2)].into_boxed_slice(),
    ]);
    let key = encode(&[Value::Int(1)]).expect("key");
    assert!(View::new(columns(), all, 0..2, vec![key.clone(), key], 0).is_err());
}

#[test]
fn a_view_keeps_only_its_window() {
    let all: Arc<[Box<[Value]>]> = (0..4)
        .map(|id| vec![Value::Int(id), Value::Int(id)].into_boxed_slice())
        .collect();
    let keys = (1..3)
        .map(|id| encode(&[Value::Int(id)]).expect("key"))
        .collect();
    let windowed = View::new(columns(), all, 1..3, keys, 0).expect("view");
    assert_eq!(windowed.len(), 2);
    let ids: Vec<_> = windowed
        .ordered()
        .map(|(_, row)| row.values()[0].clone())
        .collect();
    assert_eq!(ids, vec![Value::Int(1), Value::Int(2)]);
}
