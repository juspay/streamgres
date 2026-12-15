use super::*;

/// One formatter serves both the SQL literal and the client's text, so
/// end of day stays distinct from midnight in both. PostgreSQL keeps
/// `24:00:00` as its own value, ordering after `00:00:00`.
#[test]
fn a_time_keeps_its_own_hour() {
    assert_eq!(Time(0).text(), "00:00:00");
    assert_eq!(Time(86_400_000_000).text(), "24:00:00");
    assert_eq!(Time(86_399_999_999).text(), "23:59:59.999999");
    assert_eq!(Time(1_500_000).text(), "00:00:01.5");
    assert_ne!(Time(0).text(), Time(86_400_000_000).text());
}

#[test]
fn the_epochs_line_up() {
    let pg_epoch = Timestamp(0);
    assert_eq!(pg_epoch.unix_millis(), Some(946_684_800_000));
    assert_eq!(
        Timestamp::from_unix_millis(0),
        Some(Timestamp(-UNIX_TO_PG_MICROS))
    );
    assert_eq!(Day(0).unix_days(), Some(10_957));
    assert_eq!(Day(1).midnight(), Some(Timestamp(MICROS_PER_DAY)));
}

#[test]
fn milliseconds_round_down() {
    let before_unix_epoch = Timestamp::from_unix_micros(-1).unwrap();
    assert_eq!(before_unix_epoch.unix_millis(), Some(-1));
    assert_eq!(
        Timestamp::from_unix_micros(1_999).unwrap().unix_millis(),
        Some(1)
    );
}

#[test]
fn infinities_order_around_everything() {
    assert!(Timestamp::NEG_INFINITY < Timestamp(i64::MIN + 1));
    assert!(Timestamp(i64::MAX - 1) < Timestamp::INFINITY);
    assert_eq!(Timestamp::INFINITY.unix_millis(), None);
    assert_eq!(Day::INFINITY.midnight(), None);
    assert!(Day::NEG_INFINITY < Day(0));
}
