use streamgres::model::{DbColumn, Value, ValueType};
use streamgres::sync::pg::binary::*;

fn column(r#type: ValueType, type_oid: u32) -> DbColumn {
    DbColumn::new("c", r#type).with_type_oid(type_oid)
}

fn round_trip(r#type: ValueType, type_oid: u32, bytes: &[u8]) {
    let value = decode(&r#type, type_oid, bytes).unwrap();
    let mut out = Vec::new();
    assert!(encode_into(&value, type_oid, false, &mut out));
    assert_eq!(out, bytes, "{value:?}");
}

/// Every scalar the codec reads encodes back to the bytes it came from.
#[test]
fn scalars_round_trip() {
    round_trip(ValueType::Bool, oid::BOOL, &[1]);
    round_trip(ValueType::Int, oid::INT2, &(-2i16).to_be_bytes());
    round_trip(ValueType::Int, oid::INT4, &7i32.to_be_bytes());
    round_trip(ValueType::Int, oid::INT8, &i64::MIN.to_be_bytes());
    round_trip(ValueType::Float, oid::FLOAT4, &1.5f32.to_be_bytes());
    round_trip(ValueType::Float, oid::FLOAT8, &0.1f64.to_be_bytes());
    round_trip(ValueType::String, oid::TEXT, b"it's");
    round_trip(ValueType::String, oid::BPCHAR, b"ab ");
    round_trip(
        ValueType::String,
        oid::UUID,
        &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    );
    assert_eq!(
        decode_scalar(
            oid::UUID,
            &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
        ),
        Ok(Value::from("00010203-0405-0607-0809-0a0b0c0d0e0f"))
    );
}

/// A one-dimensional array decodes to a list, nulls kept.
#[test]
fn arrays_decode() {
    let mut bytes = Vec::new();
    for word in [1i32, 1, oid::INT8 as i32, 2, 1, 8] {
        bytes.extend_from_slice(&word.to_be_bytes());
    }
    bytes.extend_from_slice(&5i64.to_be_bytes());
    bytes.extend_from_slice(&(-1i32).to_be_bytes());
    assert_eq!(
        decode(&ValueType::List(Box::new(ValueType::Int)), 1016, &bytes),
        Ok(Value::List(vec![Value::Int(5), Value::Null]))
    );
    assert_eq!(bound_element(1016, None), Some(oid::INT8));
}

/// Only columns whose values are Postgres's own are exact.
#[test]
fn exact_types() {
    assert!(exact(&column(ValueType::Int, oid::INT8)));
    assert!(exact(&column(ValueType::String, oid::UUID)));
    assert!(!exact(&column(ValueType::Float, oid::NUMERIC)));
    assert!(exact(&column(ValueType::Timestamp, oid::TIMESTAMPTZ)));
    assert!(exact(&column(ValueType::Day, oid::DATE)));
    assert!(!exact(&column(ValueType::Day, oid::TIMESTAMP)));
    assert!(!exact(&column(ValueType::Int, 0)));
    assert!(!exact(&column(ValueType::String, 99_001)));
    assert!(exact(&column(ValueType::String, 99_001).with_enum_type()));
}
