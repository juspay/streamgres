use super::*;

#[test]
fn base36_keeps_any_snapshot_count_within_thirteen_digits() {
    assert_eq!(base36(0), "0");
    assert_eq!(base36(35), "z");
    assert_eq!(base36(36), "10");
    assert_eq!(base36(u64::MAX).len(), 13);
}

#[test]
fn snapshot_slot_names_fit_and_are_globally_unique() {
    let first = snapshot_slot_name();
    let second = snapshot_slot_name();
    assert!(first.len() <= 63, "PostgreSQL caps slot names at 63 bytes");
    assert_ne!(first, second);
    let fields: Vec<_> = first.split('_').collect();
    assert_eq!(fields.len(), 4, "streamgres, snap, count and UUID");
    assert_eq!(fields[..2], ["streamgres", "snap"]);
    assert!(u64::from_str_radix(fields[2], 36).is_ok());
    assert!(
        fields[2].len() <= 13,
        "a u64 takes at most 13 base-36 digits"
    );
    assert_eq!(fields[3].len(), 32);
}
use crate::model::DbColumn;

/// A keepalive goes onto the connection settings whole; an idle time
/// of zero turns the probing off, and a zero interval or count leaves
/// the kernel's default in place.
#[test]
fn keepalive_settings_reach_the_connection_config() {
    let mut config = Config::new();
    Keepalive {
        idle: Duration::from_secs(30),
        interval: Duration::from_secs(10),
        retries: 3,
    }
    .apply(&mut config);
    assert!(config.get_keepalives());
    assert_eq!(config.get_keepalives_idle(), Duration::from_secs(30));
    assert_eq!(
        config.get_keepalives_interval(),
        Some(Duration::from_secs(10))
    );
    assert_eq!(config.get_keepalives_retries(), Some(3));

    let mut config = Config::new();
    Keepalive {
        idle: Duration::from_secs(5),
        interval: Duration::ZERO,
        retries: 0,
    }
    .apply(&mut config);
    assert_eq!(config.get_keepalives_idle(), Duration::from_secs(5));
    assert_eq!(config.get_keepalives_interval(), None);
    assert_eq!(config.get_keepalives_retries(), None);

    let mut config = Config::new();
    Keepalive {
        idle: Duration::ZERO,
        interval: Duration::from_secs(10),
        retries: 3,
    }
    .apply(&mut config);
    assert!(!config.get_keepalives());
}

/// Data and syntax errors are permanent; the class-42 codes a schema
/// change or a grant can cure, and everything else, are not.
#[test]
fn permanent_errors_are_the_ones_no_retry_cures() {
    assert!(permanent("22P02"));
    assert!(permanent("22001"));
    assert!(permanent("42601"));
    assert!(!permanent("42P01"), "an undefined table may be created");
    assert!(!permanent("42501"), "a missing grant may be given");
    assert!(!permanent("53300"), "too many connections is transient");
    assert!(!permanent("08006"));
    assert!(!permanent(""));
}

/// A snapshot that is gone is cured by the next alias, whatever class
/// its code is in; a read past its time is a refusal naming the work.
#[test]
fn a_gone_snapshot_is_transient_and_a_timeout_is_a_refusal() {
    assert!(snapshot_gone(
        "invalid snapshot identifier: \"00000004-0000001B-1\""
    ));
    assert!(!snapshot_gone("invalid input syntax for type json"));
    let refusal = timed_out("a read on `messages`", Duration::from_secs(10));
    assert_eq!(
        refusal.refusal(),
        Some("a read on `messages` took longer than 10000 ms")
    );
}

/// A minted alias becomes current only once the feed passes its
/// point, and a newer alias the feed has passed supersedes older ones
/// in one step.
#[test]
fn aliases_flip_only_behind_the_feed() {
    let alias = |lsn: u64| {
        Arc::new(Alias {
            snapshot: format!("snap-{lsn}"),
            lsn: Position(u128::from(lsn)),
            _minter: ReplicationConnection::detached(),
        })
    };
    let mut aliases = Aliases::new(Arc::new(Catalog::default()));
    aliases.waiting.push_back(alias(10));
    aliases.waiting.push_back(alias(20));
    aliases.waiting.push_back(alias(30));
    aliases.advance(Position(5));
    assert!(aliases.current.is_none());
    aliases.advance(Position(25));
    assert_eq!(aliases.current.as_ref().map(|a| a.lsn), Some(Position(20)));
    assert_eq!(aliases.waiting.len(), 1);
    aliases.advance(Position(25));
    assert_eq!(aliases.current.as_ref().map(|a| a.lsn), Some(Position(20)));
    aliases.advance(Position(30));
    assert_eq!(aliases.current.as_ref().map(|a| a.lsn), Some(Position(30)));
    assert!(aliases.waiting.is_empty());
}

/// A catalog handed in for a position comes into force with the first
/// alias at or past that position, never with an earlier one, and the
/// alias and the catalog flip in the same step.
#[test]
fn catalogs_come_into_force_with_the_alias_that_reaches_them() {
    let alias = |lsn: u64| {
        Arc::new(Alias {
            snapshot: format!("snap-{lsn}"),
            lsn: Position(u128::from(lsn)),
            _minter: ReplicationConnection::detached(),
        })
    };
    let table = |name: &str| DbTable::new(name, ["id"], vec![DbColumn::new("id", ValueType::Int)]);
    let before = Arc::new(Catalog::new(vec![table("a")]));
    let after = Arc::new(Catalog::new(vec![table("a"), table("b")]));
    let mut aliases = Aliases::new(before.clone());
    aliases.upcoming.push_back((Position(15), after.clone()));
    aliases.waiting.push_back(alias(10));
    aliases.waiting.push_back(alias(20));
    aliases.advance(Position(12));
    assert_eq!(aliases.current.as_ref().map(|a| a.lsn), Some(Position(10)));
    assert!(
        Arc::ptr_eq(&aliases.catalog, &before),
        "10 is before the change at 15"
    );
    aliases.advance(Position(20));
    assert_eq!(aliases.current.as_ref().map(|a| a.lsn), Some(Position(20)));
    assert!(Arc::ptr_eq(&aliases.catalog, &after));
    assert!(aliases.upcoming.is_empty());
}

/// The text forms the casts produce decode to the engine's values.
#[test]
fn text_columns_decode_by_declared_type() {
    assert_eq!(decode_text("42", &ValueType::Int).unwrap(), Value::Int(42));
    assert_eq!(
        decode_text("1700000000123", &ValueType::Timestamp).unwrap(),
        Value::Int(1_700_000_000_123)
    );
    assert_eq!(
        decode_text("1.5", &ValueType::Float).unwrap(),
        Value::Float(1.5)
    );
    assert!(
        matches!(decode_text("NaN", &ValueType::Float).unwrap(), Value::Float(f) if f.is_nan())
    );
    assert_eq!(
        decode_text("t", &ValueType::Bool).unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        decode_text("[1,2]", &ValueType::List(Box::new(ValueType::Int))).unwrap(),
        Value::List(vec![Value::Int(1), Value::Int(2)])
    );
    assert_eq!(
        decode_text("2026-09-11", &ValueType::Date).unwrap(),
        Value::Date(chrono::NaiveDate::from_ymd_opt(2026, 9, 11).unwrap())
    );
    assert!(matches!(
        decode_text("2026-09-11 10:00:00.5", &ValueType::Datetime).unwrap(),
        Value::Datetime(_)
    ));
    assert_eq!(
        decode_text("{\"a\": 1.50}", &ValueType::Json).unwrap(),
        Value::String("{\"a\": 1.5}".into()),
        "a JSON cell is kept in the standard form"
    );
    assert!(decode_text("x", &ValueType::Int).is_err());
}
