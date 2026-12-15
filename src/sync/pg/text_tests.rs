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

/// A JSON value is written as `jsonb` writes it: scalars as JSON, a
/// space after every `:` and `,`, keys by length and then by bytes.
#[test]
fn json_is_written_as_jsonb_writes_it() {
    use serde_json::json;
    assert_eq!(jsonb_text(&json!("high")), "\"high\"");
    assert_eq!(jsonb_text(&json!("a\"b\n")), "\"a\\\"b\\n\"");
    assert_eq!(jsonb_text(&json!(5)), "5");
    assert_eq!(jsonb_text(&json!(1.5)), "1.5");
    assert_eq!(jsonb_text(&json!(1.0)), "1");
    assert_eq!(jsonb_text(&json!(true)), "true");
    assert_eq!(jsonb_text(&json!([1, "x", null])), "[1, \"x\", null]");
    assert_eq!(
        jsonb_text(&json!({"bb": 1, "a": {"z": [], "y": {}}, "ab": false})),
        "{\"a\": {\"y\": {}, \"z\": []}, \"ab\": false, \"bb\": 1}"
    );
}

/// A literal's number is written one way however the client spelled
/// it: no padded fraction, no exponent, no signed zero; and it is the
/// text `jsonb` gives back for what a JavaScript client stored.
#[test]
fn a_literal_number_has_one_spelling() {
    let written = |text: &str| jsonb_text(&serde_json::from_str(text).unwrap());
    assert_eq!(written("1.50"), "1.5");
    assert_eq!(written("1.0"), "1");
    assert_eq!(written("1e3"), "1000");
    assert_eq!(written("1E+21"), "1000000000000000000000");
    assert_eq!(written("1.5e-7"), "0.00000015");
    assert_eq!(written("-0"), "0");
    assert_eq!(written("-0.0"), "0");
    assert_eq!(written("0.30000000000000004"), "0.30000000000000004");
    assert_eq!(written("-12.25"), "-12.25");
    assert_eq!(written("18446744073709551615"), "18446744073709551615");
    assert_eq!(written("{\"a\": [1.10, 2.00]}"), "{\"a\": [1.1, 2]}");
}

/// A `jsonb` cell is its own standard form, borrowed, unless a number
/// in it has a padded fraction; digits and dots inside strings, and an
/// integer's own zeros, are left alone.
#[test]
fn a_jsonb_cell_loses_only_padded_fractions() {
    for untouched in [
        "\"high\"",
        "5",
        "100",
        "1.5",
        "-0.25",
        "true",
        "null",
        "[1, \"x\", null]",
        "{\"v\": \"1.50\", \"w\": \"a \\\"1.0\\\" b\", \"x\": 10}",
        "\"ends with a backslash \\\\\"",
    ] {
        assert!(
            matches!(standard_json(untouched), Cow::Borrowed(_)),
            "{untouched}"
        );
    }
    assert_eq!(standard_json("1.50"), "1.5");
    assert_eq!(standard_json("1.0"), "1");
    assert_eq!(standard_json("0.0"), "0");
    assert_eq!(standard_json("-3.1400"), "-3.14");
    assert_eq!(standard_json("100.00"), "100");
    assert_eq!(
        standard_json("{\"a\": 1.50, \"b\": [2.0, \"3.0\", 4.25], \"c\": 10.010}"),
        "{\"a\": 1.5, \"b\": [2, \"3.0\", 4.25], \"c\": 10.01}"
    );
    assert_eq!(
        standard_json("\"ends with a backslash \\\\\" 1.0").as_ref(),
        "\"ends with a backslash \\\\\" 1"
    );
}

/// The plain way to say the same thing, byte by byte with the strings
/// tracked, which the searched version must agree with.
fn trimmed_byte_by_byte(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::new();
    let mut index = 0;
    let mut quoted = false;
    while index < bytes.len() {
        let byte = bytes[index];
        if quoted && byte == b'\\' {
            out.push_str(&text[index..(index + 2).min(bytes.len())]);
            index += 2;
            continue;
        }
        if byte == b'"' {
            quoted = !quoted;
        }
        if byte == b'.'
            && !quoted
            && let Some((keep_to, end)) = padding(bytes, index)
        {
            out.push_str(&text[index..keep_to.max(index)]);
            index = end;
            continue;
        }
        let width = text[index..].chars().next().map_or(1, char::len_utf8);
        out.push_str(&text[index..index + width]);
        index += width;
    }
    out
}

/// Thousands of texts put together from the pieces that matter (padded
/// and plain numbers, strings holding digits, dots, quotes and
/// backslashes, other scripts) come out of the searched version as
/// they do out of the byte-by-byte one.
#[test]
fn the_search_agrees_with_the_byte_by_byte_walk() {
    let pieces = [
        "1.50",
        "2.0",
        "0.0",
        "-3.1400",
        "100",
        "10.01",
        "7.",
        ".5",
        "1.5e3",
        "1.50e3",
        "\"1.50\"",
        "\"a \\\"2.0\\\" b\"",
        "\"back\\\\\"",
        "\"x.y\"",
        "\"\u{e9}t\u{e9} 3.0\"",
        "{",
        "}",
        "[",
        "]",
        ": ",
        ", ",
        "true",
        "null",
        "\"k\"",
        " ",
        "\"",
    ];
    let mut state = 0x2545F4914F6CDD1Du64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..20_000 {
        let text: String = (0..1 + next() % 9)
            .map(|_| pieces[(next() % pieces.len() as u64) as usize])
            .collect();
        assert_eq!(
            standard_json(&text),
            trimmed_byte_by_byte(&text),
            "for {text:?}"
        );
    }
}

/// A cell and a literal that are the same value are the same text,
/// which is what the engine's equality compares.
#[test]
fn a_cell_and_a_literal_of_one_value_are_one_text() {
    let literal = |text: &str| jsonb_text(&serde_json::from_str(text).unwrap());
    assert_eq!(standard_json("1.50"), literal("1.5"));
    assert_eq!(standard_json("2.0"), literal("2"));
    assert_eq!(standard_json("1000"), literal("1e3"));
    assert_eq!(
        standard_json("{\"a\": 1.0, \"bb\": [0.50]}"),
        literal("{\"bb\":[0.5],\"a\":1}")
    );
}

/// A `json` cell, stored with whatever spacing, key order, repeated
/// keys and number spellings, becomes the text its `jsonb` would be.
#[test]
fn a_json_cell_is_rewritten_as_its_jsonb() {
    assert_eq!(
        json_as_jsonb("{ \"bb\":1.50,\n \"a\" : [1e2,\"x\"], \"a\": {\"k\":true} }"),
        "{\"a\": {\"k\": true}, \"bb\": 1.5}"
    );
    assert_eq!(json_as_jsonb("  \"x\"  "), "\"x\"");
    assert_eq!(json_as_jsonb("not json"), "not json");
}
