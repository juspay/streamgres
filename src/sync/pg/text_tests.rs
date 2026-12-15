use super::*;

// Each form Postgres writes reads to its own number, and writes back as the same text.
#[test]
fn times_read_and_write_as_postgres_does() {
    let cases = [
        ("2000-01-01 00:00:00+00", 0),
        ("1970-01-01 00:00:00.000001+00", -946_684_799_999_999),
        ("2026-01-02 03:04:05.123456+00", 820_638_245_123_456),
        ("0001-01-01 00:00:00+00 BC", -63_113_904_000_000_000),
        ("294276-12-31 23:59:59.999999+00", 9_223_371_331_199_999_999),
    ];
    for (text, micros) in cases {
        assert_eq!(timestamp(text), Some(Timestamp(micros)), "{text}");
        assert_eq!(timestamp_literal(Timestamp(micros)), text);
    }
    assert_eq!(timestamp("2000-01-01 05:30:00+05:30"), Some(Timestamp(0)));
    assert_eq!(timestamp("2000-01-01 00:00:00"), Some(Timestamp(0)));
    assert_eq!(timestamp("infinity"), Some(Timestamp::INFINITY));
    assert_eq!(timestamp_literal(Timestamp::NEG_INFINITY), "-infinity");
    for (text, days) in [("2000-02-29", 59), ("4713-01-01 BC", -2_451_507), ("5874897-12-31", 2_145_031_948)] {
        assert_eq!(day(text), Some(Day(days)), "{text}");
        assert_eq!(day_literal(Day(days)), text);
    }
    assert_eq!(day("-infinity"), Some(Day::NEG_INFINITY));
    assert_eq!(time("24:00:00"), Some(Time(86_400_000_000)));
    assert_eq!(time("03:04:05.5"), Some(Time(11_045_500_000)));
    assert_eq!(time("24:00:00.000001"), None);
    assert_eq!(timestamp("2026-13-01 00:00:00"), None);
}

/// Array literals split on unquoted commas, unquote, and read NULL.
#[test]
fn array_literals_become_lists() {
    assert_eq!(
        array_literal("{a,\"b, c\",NULL,\"NULL\"}", &ValueType::String),
        Value::List(vec![
            Value::from("a"),
            Value::from("b, c"),
            Value::Null,
            Value::from("NULL")
        ])
    );
    assert_eq!(
        array_literal("{1,2}", &ValueType::Int),
        Value::List(vec![Value::Int(1), Value::Int(2)])
    );
    assert_eq!(array_literal("{}", &ValueType::String), Value::List(vec![]));
}

/// JSON arrays from `to_json` become the same lists.
#[test]
fn json_arrays_become_lists() {
    assert_eq!(
        json_list("[\"x\",null]", &ValueType::String),
        Value::List(vec![Value::from("x"), Value::Null])
    );
    assert_eq!(
        json_list("[1.5,2]", &ValueType::Float),
        Value::List(vec![Value::Float(1.5), Value::Float(2.0)])
    );
}

