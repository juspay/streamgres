use streamgres::model::Position;
use streamgres::sync::pg::lsn::*;

/// `X/Y` parses hexadecimal halves into one ordered number and prints
/// back the same way, and orders as positions do.
#[test]
fn lsn_round_trips() {
    let lsn = Lsn::parse("1/A0").unwrap();
    assert_eq!(lsn, Lsn((1 << 32) | 0xA0));
    assert_eq!(lsn.to_string(), "1/A0");
    assert!(
        Position::from(Lsn::parse("0/FFFFFFFF").unwrap())
            < Position::from(Lsn::parse("1/0").unwrap())
    );
    assert!(Lsn::parse("nonsense").is_none());
    assert_eq!(text(Position::from(lsn)), "1/A0");
}
