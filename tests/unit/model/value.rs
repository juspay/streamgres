use std::hash::{Hash, Hasher};
use streamgres::model::value::*;

use std::collections::hash_map::DefaultHasher;

/// Hashes a [`Value`] with the std `DefaultHasher`.
fn hash_of(v: &Value) -> u64 {
    let mut h = DefaultHasher::new();
    v.hash(&mut h);
    h.finish()
}

/// The `Float` special cases (`NaN == NaN`, `0.0 == -0.0`) hash
/// identically, keeping the `Eq` / `Hash` contract intact.
#[test]
fn float_nan_and_zero_equality_matches_hash() {
    let nan_a = Value::Float(f64::NAN);
    let nan_b = Value::Float(-f64::NAN);
    assert_eq!(nan_a, nan_b);
    assert_eq!(hash_of(&nan_a), hash_of(&nan_b));

    let pos_zero = Value::Float(0.0);
    let neg_zero = Value::Float(-0.0);
    assert_eq!(pos_zero, neg_zero);
    assert_eq!(hash_of(&pos_zero), hash_of(&neg_zero));
}

/// `Int` / `Float` coercion applies only to [`Value::loose_eq`]; strict
/// equality (and therefore hashing) stays variant-exact.
#[test]
fn int_float_coercion_is_loose_only() {
    assert!(Value::Int(5).loose_eq(&Value::Float(5.0)));
    assert_ne!(Value::Int(5), Value::Float(5.0));
}

/// A value, and so a row, a key, a query and a write, can cross a
/// thread boundary: the shared set is behind a lock, not an `Rc`.
#[test]
fn values_are_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Value>();
    assert_send_sync::<SharedSet>();
    assert_send_sync::<streamgres::model::DataFrameRow>();
    assert_send_sync::<streamgres::model::DataFrameKey>();
    assert_send_sync::<streamgres::model::WriteQuery>();
    assert_send_sync::<streamgres::model::MultiTableReadQuery>();
    assert_send_sync::<streamgres::ivm::Delta>();
}

/// [`Value::compare`] returns `None` for anything involving `Null`,
/// including `Null` vs `Null`.
#[test]
fn null_compares_with_nothing() {
    assert_eq!(Value::Null.compare(&Value::Null), None);
    assert_eq!(Value::Null.compare(&Value::Int(1)), None);
}
