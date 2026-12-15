use super::*;
use crate::cache::CatalogVersion;
use crate::model::{Catalog, DbColumn, DbTable, ValueType};
#[test]
fn local_answers_require_identity_revision_reader_and_a_live_lease() {
    let catalog = Arc::new(Catalog::new(vec![DbTable::new(
        "t",
        ["id"],
        vec![DbColumn::new("id", ValueType::Int)],
    )]));
    let reader = Reader::new("[]", CatalogVersion::of(&catalog));
    let excluded = Reader::new(r#"["t"]"#, CatalogVersion::of(&catalog));
    let identity = Arc::new(());
    let other = Arc::new(());
    let select = crate::parser::parse_select("SELECT COUNT(*) FROM t", &[], &catalog).unwrap();
    let rows = crate::cache::rows::count(1, &select).unwrap();
    let usage = Arc::new(Usage::new(0, Ttl::Immediate));
    let make_key = || AnswerKey {
        identity: &identity,
        revision: 7,
        sql: "SELECT COUNT(*) FROM t",
        binds: &[],
        reader: &reader,
    };
    keep(
        make_key(),
        Instant::now() + std::time::Duration::from_secs(1),
        &rows,
        4096,
        usage.clone(),
        Ttl::Immediate,
    );
    assert!(get(&make_key(), 10, Some(Ttl::Forever)).is_some());
    assert_eq!(usage.ttl(), Ttl::Forever);
    assert_eq!(usage.idle(10), 0);
    assert!(get(&make_key(), 20, None).is_some());
    assert_eq!(usage.idle(20), 0);
    assert_eq!(usage.ttl(), Ttl::Forever);
    assert!(
        get(
            &AnswerKey {
                identity: &other,
                ..make_key()
            },
            0,
            None
        )
        .is_none()
    );
    assert!(
        get(
            &AnswerKey {
                revision: 8,
                ..make_key()
            },
            0,
            None
        )
        .is_none()
    );
    assert!(
        get(
            &AnswerKey {
                reader: &excluded,
                ..make_key()
            },
            0,
            None
        )
        .is_none()
    );
    assert!(
        get(
            &AnswerKey {
                sql: "SELECT id FROM t",
                ..make_key()
            },
            0,
            None
        )
        .is_none()
    );
    keep(
        make_key(),
        Instant::now(),
        &rows,
        4096,
        Arc::new(Usage::new(0, Ttl::Immediate)),
        Ttl::Immediate,
    );
    assert!(
        get(&make_key(), 0, None).is_none(),
        "freshness expires without another write"
    );
}
