use super::*;
use crate::model::{Day, Numeric, Time, Timestamp};

#[test]
fn every_value_round_trips_through_its_bytes() {
    let values = vec![
        Value::Null,
        Value::Bool(true),
        Value::Int(-7),
        Value::Float(1.5),
        Value::String("it's".to_owned()),
        Value::Timestamp(Timestamp(12)),
        Value::Day(Day(-3)),
        Value::Time(Time(99)),
        Value::List(vec![Value::Int(1), Value::Null]),
    ];
    let key = encode(&values).expect("encodes");
    let back = Key::from_bytes(key.as_bytes()).expect("decodes");
    assert_eq!(back, key);
    assert_eq!(
        key.to_string(),
        "(NULL, true, -7, 1.5, 'it''s', timestamp 12, date -3, time 99, (1, NULL))"
    );
}

#[test]
fn equal_values_make_equal_keys_and_different_values_different_ones() {
    let a = encode(&[Value::Int(1), Value::String("x".into())]).expect("a");
    let b = encode(&[Value::Int(1), Value::String("x".into())]).expect("b");
    let c = encode(&[Value::Int(1), Value::String("y".into())]).expect("c");
    // A string's length is in its bytes, so ("ab", "c") never meets ("a", "bc").
    let d = encode(&[Value::String("ab".into()), Value::String("c".into())]).expect("d");
    let e = encode(&[Value::String("a".into()), Value::String("bc".into())]).expect("e");
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_ne!(d, e);
}

#[test]
fn a_key_past_the_limit_is_refused() {
    let long = Value::String("x".repeat(KEY_BYTES_MAX));
    assert!(encode(&[long]).is_err());
}

#[test]
fn bytes_that_are_not_a_key_are_refused() {
    let key = encode(&[Value::Int(1)]).expect("encodes");
    let bytes = key.as_bytes();
    assert!(Key::from_bytes(&[]).is_none());
    assert!(Key::from_bytes(&bytes[..bytes.len() - 1]).is_none());
    let mut extra = bytes.to_vec();
    extra.push(0);
    assert!(Key::from_bytes(&extra).is_none());
    let mut version = bytes.to_vec();
    version[0] = 2;
    assert!(Key::from_bytes(&version).is_none());
    // A list claiming more items than bytes is refused before it allocates them.
    assert!(Key::from_bytes(&[VERSION, 0, 1, LIST, 0xFF, 0xFF, 0xFF, 0xFF]).is_none());
}

#[test]
fn the_constant_key_decodes_as_an_empty_row() {
    let key = Key::constant();
    assert_eq!(Key::from_bytes(key.as_bytes()), Some(key.clone()));
    assert_eq!(key.to_string(), "()");
}

#[test]
fn floats_postgres_holds_equal_make_one_key() {
    let zero = encode(&[Value::Float(0.0)]).expect("zero");
    let negative = encode(&[Value::Float(-0.0)]).expect("negative zero");
    let nan = encode(&[Value::Float(f64::NAN)]).expect("nan");
    let other_nan = encode(&[Value::Float(-f64::NAN)]).expect("other nan");
    assert_eq!(zero, negative);
    assert_eq!(nan, other_nan);
}

#[test]
fn numerics_postgres_holds_equal_make_one_key() {
    let key =
        |text: &str| encode(&[Value::Numeric(Numeric::parse(text).expect(text))]).expect(text);
    assert_eq!(key("1.5"), key("1.50"));
    assert_eq!(key("2"), key("2.00"));
    assert_eq!(key("0"), key("0.0"));
    assert_ne!(key("1"), key("10"));
    assert_ne!(key("100"), key("1"));
    assert_eq!(key("1.50").to_string(), "(1.5)");
}
