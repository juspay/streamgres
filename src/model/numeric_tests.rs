use super::*;

fn n(text: &str) -> Numeric {
    Numeric::parse(text).unwrap()
}

#[test]
fn decimal_weight_never_saturates_input_to_another_value() {
    assert_eq!(
        Numeric::parse(&format!("{}12345", "0".repeat(140_000))).unwrap(),
        Numeric::from_i64(12345)
    );
    assert!(Numeric::parse(&format!("1{}", "0".repeat(131_072))).is_err());
    let large = Numeric::parse("1e20000").unwrap();
    assert_eq!(large.to_string(), format!("1{}", "0".repeat(20_000)));
    assert_eq!(Numeric::from_binary(&large.to_binary()).unwrap(), large);
    assert!(Numeric::parse("1e-16384").is_err());
}

#[test]
fn text_round_trips_with_its_scale() {
    for text in [
        "0",
        "1",
        "-1",
        "1.50",
        "0.0015",
        "12345678.9",
        "10000",
        "0.00",
        "-0.5",
        "99999999999999999999999.000000000000000000001",
        "NaN",
        "Infinity",
        "-Infinity",
    ] {
        assert_eq!(n(text).to_string(), text);
    }
    assert_eq!(n("1e3").to_string(), "1000");
    assert_eq!(n("1.5e-3").to_string(), "0.0015");
    assert_eq!(n("-0").to_string(), "0");
    assert_eq!(n(".5").to_string(), "0.5");
}

#[test]
fn binary_round_trips() {
    for text in [
        "0",
        "1.50",
        "-12345.6789",
        "0.0001",
        "100000000",
        "NaN",
        "-Infinity",
    ] {
        let value = n(text);
        let back = Numeric::from_binary(&value.to_binary()).unwrap();
        assert_eq!(back.to_string(), text);
    }
}

/// The bytes `numeric_send` writes for `1.50`: one digit, weight 0,
/// positive, scale 2, then the digits 1 and 5000.
#[test]
fn reads_postgres_bytes() {
    let bytes = [0, 2, 0, 0, 0, 0, 0, 2, 0, 1, 0x13, 0x88];
    assert_eq!(Numeric::from_binary(&bytes).unwrap().to_string(), "1.50");
    assert!(Numeric::from_binary(&bytes[..10]).is_err());
    assert!(Numeric::from_binary(&[0, 0, 0, 0, 0x12, 0x34, 0, 0]).is_err());
}

#[test]
fn equality_ignores_scale() {
    assert_eq!(n("1.5"), n("1.500"));
    assert_eq!(n("0"), n("-0.00"));
    assert_ne!(n("1.5"), n("1.05"));
    let hash = |value: &Numeric| {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    };
    assert_eq!(hash(&n("1.5")), hash(&n("1.500")));
    assert_eq!(hash(&n("0")), hash(&n("-0.0")));
}

#[test]
fn orders_as_postgres_does() {
    let sorted = [
        "-Infinity",
        "-10000",
        "-9999.5",
        "-1",
        "-0.0001",
        "0",
        "0.0001",
        "0.5",
        "1",
        "9999",
        "10000",
        "10000.0001",
        "Infinity",
        "NaN",
    ];
    for pair in sorted.windows(2) {
        assert!(n(pair[0]) < n(pair[1]), "{} < {}", pair[0], pair[1]);
    }
    assert_eq!(n("NaN"), n("nan"));
}

#[test]
fn whole_numbers_convert() {
    assert_eq!(n("12345678").to_i64(), Some(12_345_678));
    assert_eq!(n("-10000.000").to_i64(), Some(-10_000));
    assert_eq!(n("1.5").to_i64(), None);
    assert_eq!(n("9223372036854775808").to_i64(), None);
    assert_eq!(
        Numeric::from_i64(i64::MIN).to_string(),
        i64::MIN.to_string()
    );
    assert_eq!(Numeric::from_i64(0), n("0"));
    assert_eq!(Numeric::from_i64(-20000), n("-20000.00"));
    assert!(n("100.000").is_integral());
    assert!(!n("100.001").is_integral());
}

#[test]
fn rejects_what_is_not_a_number() {
    for text in ["", "-", ".", "1.2.3", "1e", "abc", "1e999999"] {
        assert!(Numeric::parse(text).is_err(), "{text}");
    }
}

#[test]
fn converts_to_f64() {
    assert_eq!(n("0.1").to_f64(), 0.1);
    assert_eq!(n("-2.5").to_f64(), -2.5);
    assert!(n("NaN").to_f64().is_nan());
}

// The bytes Postgres 17 sends for the special values, scale artifact included.
#[test]
fn special_values_write_the_bytes_postgres_sends() {
    assert_eq!(Numeric::NaN.to_binary(), [0, 0, 0, 0, 0xC0, 0, 0, 0]);
    assert_eq!(Numeric::Infinity.to_binary(), [0, 0, 0, 0, 0xD0, 0, 0, 32]);
    assert_eq!(Numeric::NegInfinity.to_binary(), [0, 0, 0, 0, 0xF0, 0, 0, 32]);
}
